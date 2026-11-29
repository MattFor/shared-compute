//! Tunnels: listen on a local port and carry each TCP connection across the mesh to a `host:port` the far node
//! allows (`tunnel.allow`), for peers with the `tunnel` permission. Reaching another machine's model server,
//! dev server or VM console from anywhere in the mesh.
//!
//! Flow control on top of the frame types: each side may have at most [`WINDOW`] `Data` frames of at most
//! [`CHUNK`] bytes unacknowledged; the receiver answers every `Data` it has written to its socket with an empty
//! `Data`, which grants one more. A slow reader therefore slows the writer without blocking the link for other
//! traffic. Frames of a connection must arrive in `seq` order; a gap, an overrun or an oversized `Data` drops it.

use anyhow::{Context, Result, anyhow, bail};
use sc_config::Config;
use sc_proto::{MsgId, TunnelFrame, TunnelMsg};
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Semaphore, mpsc, oneshot};
use tokio::task::JoinSet;

/// Outgoing tunnel frames: `(destination node, frame)`.
pub type FrameTx = mpsc::Sender<(String, TunnelFrame)>;

/// Largest `Data` payload.
pub const CHUNK: usize = 64 << 10;
/// `Data` frames a side may have in flight before the far side grants more.
pub const WINDOW: usize = 64;
const OPEN_TIMEOUT: Duration = Duration::from_secs(30);
const CONNECT_TIMEOUT: Duration = Duration::from_secs(15);

/// Both ends of every tunnel on this node.
pub struct Tunnels {
	inner: Arc<Inner>,
}

struct Inner {
	cfg: Arc<Config>,
	tx: FrameTx,
	/// Live connections by far node and connection id, both roles.
	conns: Mutex<HashMap<(String, MsgId), Conn>>,
}

/// A connection as `deliver` sees it.
struct Conn {
	/// Frames from the far side, for our socket.
	to_sock: mpsc::Sender<TunnelMsg>,
	/// Grants to send `Data` to the far side.
	credit: Arc<Semaphore>,
	/// The `seq` expected next from the far side.
	next_seq: u32,
}

impl Tunnels {
	/// One per daemon.
	pub fn new(cfg: Arc<Config>, tx: FrameTx) -> Self {
		Self {
			inner: Arc::new(Inner {
				cfg,
				tx,
				conns: Mutex::default(),
			}),
		}
	}

	/// Listen on `listen` and forward every accepted connection to `target` on `node` until `stop` resolves.
	pub async fn forward(
		&self,
		node: String,
		target: String,
		listen: String,
		stop: tokio::sync::oneshot::Receiver<()>,
	) -> Result<()> {
		let listener = TcpListener::bind(&listen)
			.await
			.with_context(|| format!("listening on {listen}"))?;
		self.serve(listener, node, target, stop).await
	}

	/// [`Tunnels::forward`] on a listener the caller bound (an ephemeral port, a socket handed over). When `stop`
	/// resolves or its sender is dropped, every connection of this forward is closed on both sides.
	pub async fn serve(
		&self,
		listener: TcpListener,
		node: String,
		target: String,
		mut stop: oneshot::Receiver<()>,
	) -> Result<()> {
		if node == self.inner.cfg.name {
			bail!("{node} is this node: connect to {target} directly")
		}
		let (mut live, mut ids) = (JoinSet::new(), HashSet::new());
		loop {
			tokio::select! {
				_ = &mut stop => break,
				Some(Ok(conn)) = live.join_next() => {
					ids.remove(&conn);
				}
				acc = listener.accept() => match acc {
					Ok((sock, _)) => {
						let conn = MsgId::random();
						ids.insert(conn);
						let (inner, node, target) = (self.inner.clone(), node.clone(), target.clone());
						live.spawn(async move {
							inner.client(node, target, sock, conn).await;
							conn
						});
					}
					Err(e) => {
						tracing::warn!("forward to {target} on {node}: accept failed: {e}");
						// Out of file descriptors: retrying at once would only spin.
						tokio::time::sleep(Duration::from_millis(200)).await;
					}
				},
			}
		}
		live.shutdown().await;
		// Aborted pumps cannot tell the far side, so say it here.
		for conn in ids {
			if self.inner.forget(&(node.clone(), conn)) {
				let link = Link::new(self.inner.tx.clone(), node.clone(), conn);
				let _ = link
					.send(TunnelMsg::Error {
						reason: "forward stopped".into(),
					})
					.await;
			}
		}
		Ok(())
	}

	/// A tunnel frame arrived from `from` (for `Open`, the daemon already checked `tunnel` permission; the target
	/// allow-list is checked here).
	pub fn deliver(&self, from: &str, frame: TunnelFrame) {
		let key = (from.to_string(), frame.conn);
		if let TunnelMsg::Open { target } = frame.msg {
			return self.open(key, frame.seq, target);
		}
		let mut conns = lock(&self.inner.conns);
		let Some(c) = conns.get_mut(&key) else { return };
		let ok = frame.seq == c.next_seq
			&& match frame.msg {
				TunnelMsg::Data(d) if d.is_empty() => {
					if c.credit.available_permits() < WINDOW {
						c.credit.add_permits(1);
					}
					true
				}
				TunnelMsg::Data(d) if d.len() > CHUNK => false,
				TunnelMsg::Error { reason } => {
					let _ = c.to_sock.try_send(TunnelMsg::Error { reason });
					false
				}
				// The channel holds a full window plus the closing frames, so it is only full when the far side
				// sent more than it was granted.
				msg => c.to_sock.try_send(msg).is_ok(),
			};
		c.next_seq = c.next_seq.wrapping_add(1);
		if !ok && let Some(c) = conns.remove(&key) {
			c.credit.close();
		}
	}

	/// `node` is gone: close every connection to or from it (the far side's half is gone with it).
	pub fn peer_down(&self, node: &str) {
		let mut conns = lock(&self.inner.conns);
		conns.retain(|(n, _), c| {
			if n != node {
				return true;
			}
			let _ = c.to_sock.try_send(TunnelMsg::Error {
				reason: format!("lost {node}"),
			});
			c.credit.close();
			false
		});
	}

	fn open(&self, key: (String, MsgId), seq: u32, target: String) {
		let inner = self.inner.clone();
		if seq != 0 || lock(&inner.conns).contains_key(&key) {
			return;
		}
		if !inner.cfg.tunnel.allow.contains(&target) {
			tracing::info!("refused a tunnel from {} to {target}: not in tunnel.allow", key.0);
			let link = Link::new(inner.tx.clone(), key.0, key.1);
			tokio::spawn(async move {
				let _ = link
					.send(TunnelMsg::Error {
						reason: format!("{target} is not in tunnel.allow"),
					})
					.await;
			});
			return;
		}
		let (rx, credit) = inner.register(key.clone(), 1);
		tokio::spawn(async move {
			let link = Link::new(inner.tx.clone(), key.0.clone(), key.1);
			let r = async {
				let sock = tokio::time::timeout(CONNECT_TIMEOUT, TcpStream::connect(&target))
					.await
					.map_err(|_| anyhow!("connecting to {target} timed out"))?
					.with_context(|| format!("connecting to {target}"))?;
				link.send(TunnelMsg::Opened).await?;
				pump(sock, rx, credit, &link).await
			}
			.await;
			inner.finish(&key, &link, r).await;
		});
	}
}

impl Inner {
	/// Client end: one accepted local connection.
	async fn client(self: Arc<Self>, node: String, target: String, sock: TcpStream, conn: MsgId) {
		let key = (node.clone(), conn);
		let (mut rx, credit) = self.register(key.clone(), 0);
		let link = Link::new(self.tx.clone(), node.clone(), conn);
		let r = async {
			link.send(TunnelMsg::Open { target }).await?;
			match tokio::time::timeout(OPEN_TIMEOUT, rx.recv()).await {
				Ok(Some(TunnelMsg::Opened)) => {}
				Ok(Some(TunnelMsg::Error { reason })) => bail!("{node} refused: {reason}"),
				Ok(_) => bail!("{node} dropped the connection"),
				Err(_) => bail!("no answer from {node}"),
			}
			pump(sock, rx, credit, &link).await
		}
		.await;
		self.finish(&key, &link, r).await;
	}

	fn register(&self, key: (String, MsgId), next_seq: u32) -> (mpsc::Receiver<TunnelMsg>, Arc<Semaphore>) {
		let (to_sock, rx) = mpsc::channel(WINDOW + 4);
		let credit = Arc::new(Semaphore::new(WINDOW));
		lock(&self.conns).insert(
			key,
			Conn {
				to_sock,
				credit: credit.clone(),
				next_seq,
			},
		);
		(rx, credit)
	}

	/// Drop a connection's entry; whether it was still there.
	fn forget(&self, key: &(String, MsgId)) -> bool {
		lock(&self.conns).remove(key).is_some()
	}

	async fn finish(&self, key: &(String, MsgId), link: &Link, r: Result<()>) {
		// An entry already gone means the far side ended it, so it needs no `Error` back.
		let ours = self.forget(key);
		if let Err(e) = r {
			tracing::debug!("tunnel {} with {} ended: {e:#}", key.1.short(), key.0);
			if ours {
				let _ = link
					.send(TunnelMsg::Error {
						reason: format!("{e:#}"),
					})
					.await;
			}
		}
	}
}

/// Frames of one connection to the far side, numbered in send order.
struct Link {
	tx: FrameTx,
	peer: String,
	conn: MsgId,
	seq: tokio::sync::Mutex<u32>,
}

impl Link {
	fn new(tx: FrameTx, peer: String, conn: MsgId) -> Self {
		Self {
			tx,
			peer,
			conn,
			seq: tokio::sync::Mutex::new(0),
		}
	}

	async fn send(&self, msg: TunnelMsg) -> Result<()> {
		// Held across the send so `seq` order is send order even with both directions sending.
		let mut seq = self.seq.lock().await;
		let frame = TunnelFrame {
			conn: self.conn,
			seq: *seq,
			msg,
		};
		self.tx
			.send((self.peer.clone(), frame))
			.await
			.map_err(|_| anyhow!("the daemon is shutting down"))?;
		*seq = seq.wrapping_add(1);
		Ok(())
	}
}

/// Carry bytes both ways until both sides have closed; `Err` on any failure.
async fn pump(sock: TcpStream, mut rx: mpsc::Receiver<TunnelMsg>, credit: Arc<Semaphore>, link: &Link) -> Result<()> {
	let (mut rd, mut wr) = sock.into_split();
	let up = async {
		let mut buf = vec![0u8; CHUNK];
		loop {
			let n = rd.read(&mut buf).await?;
			if n == 0 {
				return link.send(TunnelMsg::Close).await;
			}
			credit
				.acquire()
				.await
				.map_err(|_| anyhow!("connection dropped"))?
				.forget();
			link.send(TunnelMsg::Data(buf[..n].to_vec())).await?;
		}
	};
	let down = async {
		while let Some(m) = rx.recv().await {
			match m {
				TunnelMsg::Data(d) => {
					wr.write_all(&d).await?;
					link.send(TunnelMsg::Data(Vec::new())).await?;
				}
				TunnelMsg::Close => return wr.shutdown().await.map_err(Into::into),
				TunnelMsg::Error { reason } => bail!("far side: {reason}"),
				_ => {}
			}
		}
		bail!("connection dropped")
	};
	tokio::try_join!(up, down).map(|_| ())
}

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
	m.lock().unwrap_or_else(|e| e.into_inner())
}

#[cfg(test)]
mod tests {
	use super::*;

	async fn wait_for<F: std::future::Future>(f: F) -> F::Output {
		tokio::time::timeout(Duration::from_secs(10), f)
			.await
			.expect("timed out")
	}

	/// An echo server; each connection reports when it saw the client's end of stream.
	async fn echo() -> (String, mpsc::Receiver<()>) {
		let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
		let addr = l.local_addr().unwrap().to_string();
		let (tx, rx) = mpsc::channel(8);
		tokio::spawn(async move {
			while let Ok((s, _)) = l.accept().await {
				let tx = tx.clone();
				tokio::spawn(async move {
					let (mut r, mut w) = s.into_split();
					let _ = tokio::io::copy(&mut r, &mut w).await;
					let _ = tx.send(()).await;
				});
			}
		});
		(addr, rx)
	}

	fn relay(mut rx: mpsc::Receiver<(String, TunnelFrame)>, from: &'static str, to: Arc<Tunnels>) {
		tokio::spawn(async move {
			while let Some((_, f)) = rx.recv().await {
				to.deliver(from, f);
			}
		});
	}

	/// Client node `a`, server node `b` allowing `allow`; a forward on an ephemeral port to `target` on `b`.
	async fn setup(allow: &str, target: &str) -> (String, oneshot::Sender<()>, Arc<Tunnels>, Arc<Tunnels>) {
		let mk = |name: &str, allow: Vec<String>| {
			let mut c = Config {
				name: name.into(),
				..Default::default()
			};
			c.tunnel.allow = allow;
			Arc::new(c)
		};
		let (ta, ra) = mpsc::channel(16);
		let (tb, rb) = mpsc::channel(16);
		let a = Arc::new(Tunnels::new(mk("a", vec![]), ta));
		let b = Arc::new(Tunnels::new(mk("b", vec![allow.to_string()]), tb));
		relay(ra, "a", b.clone());
		relay(rb, "b", a.clone());
		let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
		let addr = l.local_addr().unwrap().to_string();
		let (stop, stop_rx) = oneshot::channel();
		let (fa, target) = (a.clone(), target.to_string());
		tokio::spawn(async move { fa.serve(l, "b".into(), target, stop_rx).await.unwrap() });
		(addr, stop, a, b)
	}

	#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
	async fn round_trip_small_and_large() {
		let (target, mut eofs) = echo().await;
		let (addr, _stop, a, b) = setup(&target, &target).await;
		let mut c = TcpStream::connect(&addr).await.unwrap();
		c.write_all(b"hello").await.unwrap();
		let mut buf = [0u8; 5];
		wait_for(c.read_exact(&mut buf)).await.unwrap();
		assert_eq!(&buf, b"hello");

		let payload: Vec<u8> = (0..(9u32 << 20)).map(|i| (i % 253) as u8).collect();
		let (mut r, mut w) = c.into_split();
		let sent = payload.clone();
		let writer = tokio::spawn(async move {
			w.write_all(&sent).await.unwrap();
			w.shutdown().await.unwrap();
		});
		let mut back = Vec::new();
		wait_for(r.read_to_end(&mut back)).await.unwrap();
		writer.await.unwrap();
		assert!(back == payload, "echoed {} of {} bytes", back.len(), payload.len());
		wait_for(eofs.recv()).await.unwrap();
		wait_for(async {
			while !lock(&a.inner.conns).is_empty() || !lock(&b.inner.conns).is_empty() {
				tokio::time::sleep(Duration::from_millis(10)).await;
			}
		})
		.await;
	}

	// Windows' loopback buffers grow with the backlog, so they take the whole payload before the bound shows.
	#[cfg(unix)]
	#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
	async fn a_slow_reader_holds_the_writer_back() {
		let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
		let target = l.local_addr().unwrap().to_string();
		// Accepts and never reads.
		let held = tokio::spawn(async move { l.accept().await.unwrap() });
		let (addr, _stop, _a, b) = setup(&target, &target).await;
		let mut c = TcpStream::connect(&addr).await.unwrap();
		let writer = tokio::spawn(async move { c.write_all(&vec![0u8; 64 << 20]).await });
		tokio::time::sleep(Duration::from_millis(500)).await;
		assert!(
			!writer.is_finished(),
			"64 MiB cannot be in flight to a reader that never reads"
		);
		assert_eq!(
			lock(&b.inner.conns).len(),
			1,
			"the connection is alive, not dropped for overrunning"
		);
		drop(held);
	}

	#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
	async fn target_not_allowed_is_refused() {
		let (target, _eofs) = echo().await;
		let (addr, _stop, a, _b) = setup("127.0.0.1:1", &target).await;
		let mut c = TcpStream::connect(&addr).await.unwrap();
		let mut buf = Vec::new();
		let n = wait_for(c.read_to_end(&mut buf)).await.unwrap_or(0);
		assert_eq!(n, 0, "closed without data");
		assert!(lock(&a.inner.conns).is_empty());
	}

	#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
	async fn peer_down_closes_its_connections() {
		let (target, mut eofs) = echo().await;
		let (addr, _stop, a, b) = setup(&target, &target).await;
		let mut c = TcpStream::connect(&addr).await.unwrap();
		c.write_all(b"ping").await.unwrap();
		let mut buf = [0u8; 4];
		wait_for(c.read_exact(&mut buf)).await.unwrap();
		a.peer_down("x");
		assert_eq!(lock(&a.inner.conns).len(), 1, "other nodes' connections stay");
		a.peer_down("b");
		b.peer_down("a");
		let mut rest = Vec::new();
		assert_eq!(wait_for(c.read_to_end(&mut rest)).await.unwrap_or(0), 0);
		wait_for(eofs.recv()).await.expect("the target connection was closed");
		assert!(lock(&a.inner.conns).is_empty() && lock(&b.inner.conns).is_empty());
	}

	#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
	async fn closing_either_way_closes_the_far_side() {
		let (target, mut eofs) = echo().await;
		let (addr, stop, _a, b) = setup(&target, &target).await;
		let mut c = TcpStream::connect(&addr).await.unwrap();
		c.write_all(b"ping").await.unwrap();
		let mut buf = [0u8; 4];
		wait_for(c.read_exact(&mut buf)).await.unwrap();
		drop(c);
		wait_for(eofs.recv()).await.expect("the target saw the client close");

		let mut c = TcpStream::connect(&addr).await.unwrap();
		c.write_all(b"ping").await.unwrap();
		wait_for(c.read_exact(&mut buf)).await.unwrap();
		stop.send(()).unwrap();
		wait_for(eofs.recv())
			.await
			.expect("stopping the forward closed the target connection");
		let mut rest = Vec::new();
		assert_eq!(wait_for(c.read_to_end(&mut rest)).await.unwrap_or(0), 0);
		wait_for(async {
			while !lock(&b.inner.conns).is_empty() {
				tokio::time::sleep(Duration::from_millis(10)).await;
			}
		})
		.await;
	}
}
