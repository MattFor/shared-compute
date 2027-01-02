//! Tunnels: listen on a local port and carry each TCP connection across the mesh to a `host:port` the far node
//! allows (`tunnel.allow`), for peers with the `tunnel` permission. Reaching another machine's model server,
//! dev server or VM console from anywhere in the mesh.
//!
//! Flow control on top of the frame types: each side may have at most [`WINDOW`] `Data` frames of at most
//! [`CHUNK`] bytes unacknowledged; the receiver answers every `Data` it has written to its socket with an empty
//! `Data`, which grants one more. A slow reader therefore slows the writer without blocking the link for other
//! traffic. Frames of a connection must arrive in `seq` order; a gap, an overrun or an oversized `Data` drops it,
//! and the side that saw it says so with an `Error`, so neither side waits on a connection the other has dropped.
//!
//! A refusal is never silent: [`Tunnels::probe`] lets `forward` fail with the far node's reason before it listens,
//! and a connection that fails later for a reason on the far side or in the mesh sends a line to [`Notes`].

use anyhow::{Context, Result, anyhow, bail};
use sc_config::Config;
use sc_proto::{JobId, MsgId, TunnelFrame, TunnelMsg};
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Semaphore, mpsc, oneshot};
use tokio::task::JoinSet;

/// Outgoing tunnel frames: `(destination node, frame)`.
pub type FrameTx = sc_proto::lanes::FrameTx<TunnelFrame>;

/// Whether the mesh has a route to a node now.
pub type Reachable = Arc<dyn Fn(&str) -> bool + Send + Sync>;

/// Lines for the person who started a forward: why a connection through it failed. Sent with `try_send`, so a full
/// channel drops lines rather than slowing the tunnel.
pub type Notes = mpsc::Sender<String>;

/// Largest `Data` payload.
pub const CHUNK: usize = 64 << 10;
/// `Data` frames a side may have in flight before the far side grants more.
pub const WINDOW: usize = 64;
/// A program waits behind it: the far side's [`CONNECT_TIMEOUT`] and some slow round trips.
const OPEN_TIMEOUT: Duration = Duration::from_secs(15);
/// The service is on the far node or near it: three lost packets in a row, no more.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(8);
/// Longest reason from the far side that is passed on.
const REASON_CHARS: usize = 200;
/// Connections one peer may have open through this node at once.
pub const MAX_SERVED: usize = 64;

/// A connection to a job's port waits this long for its program to listen: a big one takes a while to start.
const JOB_LISTENS: Duration = Duration::from_secs(60);
/// A connection made before its program ended is accepted within this.
const LATE: Duration = Duration::from_millis(50);
/// How often it looks.
const JOB_LOOK: Duration = Duration::from_millis(100);
/// How long the connections of a job may outlive its command, to deliver what it sent last.
const JOB_SENT: Duration = Duration::from_secs(if cfg!(test) { 2 } else { 30 });
/// A target with this prefix is the port that a job opened ([`Tunnels::open_job`]), never an address.
pub const JOB_TARGET: &str = "job/";

/// Both ends of every tunnel on this node.
#[derive(Clone)]
pub struct Tunnels {
	inner: Arc<Inner>,
}

struct Inner {
	cfg: Arc<Config>,
	tx: FrameTx,
	reachable: Reachable,
	/// Live connections by far node and connection id, both roles.
	conns: Mutex<HashMap<(String, MsgId), Conn>>,
	/// The ports that jobs of this node opened.
	jobs: Mutex<HashMap<JobId, JobPort>>,
}

/// A port of the loopback that a running job opened, and the nodes that may connect to it.
struct JobPort {
	port: u16,
	from: Vec<String>,
}

/// Keeps a job's port open.
pub struct JobOpen {
	inner: Arc<Inner>,
	job: JobId,
}

impl Drop for JobOpen {
	fn drop(&mut self) {
		lock(&self.inner.jobs).remove(&self.job);
		let of = |c: &Conn| c.job == Some(self.job);
		let conns = lock(&self.inner.conns);
		let open: Vec<_> = conns.iter().filter(|(_, c)| of(c)).map(|(k, _)| k.clone()).collect();
		drop(conns);
		let Ok(rt) = tokio::runtime::Handle::try_current() else {
			return;
		};
		let inner = self.inner.clone();
		rt.spawn(async move {
			tokio::time::sleep(JOB_SENT).await;
			// What the job left running may hold its end open. `pump` ends, and tells the far side.
			let conns = lock(&inner.conns);
			open.iter()
				.filter_map(|k| conns.get(k))
				.for_each(|c| c.end("the job ended"));
		});
	}
}

/// A connection as `deliver` sees it.
struct Conn {
	/// Frames from the far side, for our socket.
	to_sock: mpsc::Sender<TunnelMsg>,
	/// Grants to send `Data` to the far side.
	credit: Arc<Semaphore>,
	/// The `seq` expected next from the far side.
	next_seq: u32,
	/// Frames to the far side.
	link: Arc<Link>,
	/// Opened by the far side: this node connected for it.
	served: bool,
	/// The job here whose port it goes to.
	job: Option<JobId>,
}

impl Conn {
	fn end(&self, reason: &str) {
		let _ = self.to_sock.try_send(TunnelMsg::Error { reason: reason.into() });
		self.credit.close();
	}
}

/// A failure the far node or the mesh caused, not this side's socket: worth a line in [`Notes`].
#[derive(Debug)]
struct FarSide(String);

impl std::fmt::Display for FarSide {
	fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
		f.write_str(&self.0)
	}
}

impl std::error::Error for FarSide {}

fn far(msg: String) -> anyhow::Error {
	FarSide(msg).into()
}

/// A reason from the far side as it may be shown here: no control characters, at most [`REASON_CHARS`].
fn clean(reason: &str) -> String {
	reason.chars().filter(|c| !c.is_control()).take(REASON_CHARS).collect()
}

impl Tunnels {
	/// One per daemon.
	pub fn new(cfg: Arc<Config>, tx: impl Into<FrameTx>, reachable: Reachable) -> Self {
		Self {
			inner: Arc::new(Inner {
				cfg,
				tx: tx.into(),
				reachable,
				conns: Mutex::default(),
				jobs: Mutex::default(),
			}),
		}
	}

	/// Open one connection to `target` on `node` and close it again, so `forward` fails with the far node's reason
	/// before it listens: no `tunnel` permission there, `target` not in its `tunnel.allow`, nothing listening, no
	/// route, no answer. It uses only `Open`, `Opened` and `Error`, so a far node of any version answers it.
	pub async fn probe(&self, node: &str, target: &str) -> Result<()> {
		if node == self.inner.cfg.name {
			bail!("{node} is this node: connect to {target} directly")
		}
		if !(self.inner.reachable)(node) {
			bail!("no route to {node}: 'shared-compute status' shows this node's links")
		}
		let key = (node.to_string(), MsgId::random());
		let (mut rx, _credit, link) = self.inner.register(key.clone(), false, None);
		let r = async {
			link.send(TunnelMsg::Open { target: target.into() }).await?;
			opened(node, &mut rx, OPEN_TIMEOUT).await
		}
		.await;
		// Still ours: opened, or no answer yet; either way the far side must let go of the target.
		if self.inner.forget(&key).is_some() {
			let _ = link
				.send(TunnelMsg::Error {
					reason: "the check is done".into(),
				})
				.await;
		}
		r
	}

	/// Listen on `listen` and forward every accepted connection to `target` on `node` until `stop` resolves.
	pub async fn forward(
		&self,
		node: String,
		target: String,
		listen: String,
		stop: oneshot::Receiver<()>,
		notes: Notes,
	) -> Result<()> {
		let listener = TcpListener::bind(&listen)
			.await
			.with_context(|| format!("listening on {listen}"))?;
		self.serve(listener, node, target, stop, notes).await
	}

	/// [`Tunnels::forward`] on a listener the caller bound (an ephemeral port, a socket handed over). When `stop`
	/// resolves or its sender is dropped, every connection of this forward is closed on both sides. A connection
	/// the far node refuses, or that fails there or in the mesh, sends a line to `notes`.
	pub async fn serve(
		&self,
		listener: TcpListener,
		node: String,
		target: String,
		stop: oneshot::Receiver<()>,
		notes: Notes,
	) -> Result<()> {
		self.serve_until(listener, node, target, stop, notes, Duration::ZERO)
			.await
	}

	/// [`Tunnels::serve`], whose connections have `linger` after `stop` to deliver what was sent before it.
	async fn serve_until(
		&self,
		listener: TcpListener,
		node: String,
		target: String,
		mut stop: oneshot::Receiver<()>,
		notes: Notes,
		linger: Duration,
	) -> Result<()> {
		if node == self.inner.cfg.name {
			bail!("{node} is this node: connect to {target} directly")
		}
		let (mut live, mut ids) = (JoinSet::new(), HashSet::new());
		let mut end = None;
		loop {
			// Those that wait for the accept come within a moment.
			let last = end.is_some() && live.is_empty();
			tokio::select! {
				_ = &mut stop, if end.is_none() => end = Some(tokio::time::Instant::now() + linger),
				() = tokio::time::sleep(LATE), if last => break,
				() = until(end), if !last => break,
				Some(Ok(conn)) = live.join_next() => {
					ids.remove(&conn);
				}
				acc = listener.accept() => match acc {
					Ok((sock, _)) => {
						let conn = MsgId::random();
						ids.insert(conn);
						let (inner, node, target, notes) =
							(self.inner.clone(), node.clone(), target.clone(), notes.clone());
						live.spawn(async move {
							inner.client(node, target, sock, conn, notes).await;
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
			if let Some(c) = self.inner.forget(&(node.clone(), conn)) {
				let _ = c
					.link
					.send(TunnelMsg::Error {
						reason: "forward stopped".into(),
					})
					.await;
			}
		}
		Ok(())
	}

	/// Let the nodes `from` connect to `port` of this machine's loopback as to `job`, until the answer is dropped. They
	/// need no `tunnel` permission: whoever started the job here named them.
	pub fn open_job(&self, job: JobId, port: u16, from: &[String]) -> JobOpen {
		let from = from.to_vec();
		lock(&self.inner.jobs).insert(job, JobPort { port, from });
		let inner = self.inner.clone();
		JobOpen { inner, job }
	}

	/// Carry each connection to `port` of the loopback (0: any free one) to the port that `job` opened on `node`, until
	/// the sender is dropped. What was sent before that still arrives. Call it inside the runtime.
	pub fn reach_job(&self, job: JobId, node: &str, port: u16) -> std::io::Result<(u16, oneshot::Sender<()>)> {
		let l = std::net::TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, port))?;
		l.set_nonblocking(true)?;
		let port = l.local_addr()?.port();
		let l = TcpListener::from_std(l)?;
		let (stop, stopped) = oneshot::channel();
		let (notes, mut said) = mpsc::channel::<String>(8);
		tokio::spawn(async move {
			while let Some(n) = said.recv().await {
				tracing::info!("{n}");
			}
		});
		let (t, node, target) = (self.clone(), node.to_string(), format!("{JOB_TARGET}{job}"));
		tokio::spawn(async move {
			if let Err(e) = t.serve_until(l, node, target, stopped, notes, JOB_SENT).await {
				tracing::warn!("the way to rank 0 of job {}: {e:#}", job.short());
			}
		});
		Ok((port, stop))
	}

	/// A tunnel frame arrived from `from` (for `Open`, the daemon already checked `tunnel` permission, unless the target
	/// is a job's; the target allow-list and the members of the job are checked here).
	pub fn deliver(&self, from: &str, frame: TunnelFrame) {
		let key = (from.to_string(), frame.conn);
		if let TunnelMsg::Open { target } = frame.msg {
			return self.open(key, frame.seq, target);
		}
		let mut conns = lock(&self.inner.conns);
		let Some(c) = conns.get_mut(&key) else { return };
		// `Some(broken)` ends the connection: `true` when the far side broke the protocol.
		let end = if frame.seq != c.next_seq {
			Some(true)
		} else {
			match frame.msg {
				TunnelMsg::Data(d) if d.is_empty() => {
					if c.credit.available_permits() < WINDOW {
						c.credit.add_permits(1);
					}
					None
				}
				TunnelMsg::Data(d) if d.len() > CHUNK => Some(true),
				TunnelMsg::Error { reason } => {
					let _ = c.to_sock.try_send(TunnelMsg::Error { reason });
					Some(false)
				}
				// The channel holds a full window plus the closing frames, so it is only full when the far side
				// sent more than it was granted.
				msg => c.to_sock.try_send(msg).is_err().then_some(true),
			}
		};
		c.next_seq = c.next_seq.wrapping_add(1);
		let Some(broken) = end else { return };
		let Some(c) = conns.remove(&key) else { return };
		c.credit.close();
		if broken {
			tracing::info!(
				"dropped tunnel {} with {from}: a frame out of order or over its window",
				key.1.short()
			);
			let _ = c.to_sock.try_send(TunnelMsg::Error {
				reason: format!("{from} sent a frame out of order or over its window"),
			});
			// Tell the far side too, or it would wait on a connection that is gone here.
			tokio::spawn(async move {
				let _ = c
					.link
					.send(TunnelMsg::Error {
						reason: "a frame came out of order or over the window".into(),
					})
					.await;
			});
		}
	}

	/// `node` is gone: close every connection to or from it (the far side's half is gone with it).
	pub fn peer_down(&self, node: &str) {
		let mut conns = lock(&self.inner.conns);
		conns.retain(|(n, _), c| {
			if n != node {
				return true;
			}
			c.end(&format!("lost {node}"));
			false
		});
	}

	fn open(&self, key: (String, MsgId), seq: u32, target: String) {
		let inner = self.inner.clone();
		if seq != 0 || lock(&inner.conns).contains_key(&key) {
			return;
		}
		let served = lock(&inner.conns)
			.iter()
			.filter(|((n, _), c)| *n == key.0 && c.served)
			.count();
		let job = target.strip_prefix(JOB_TARGET).map(|id| {
			let id = id.parse::<JobId>().ok()?;
			let jobs = lock(&inner.jobs);
			jobs.get(&id).filter(|j| j.from.contains(&key.0)).map(|j| (id, j.port))
		});
		let refused = if job == Some(None) {
			// The same whether there is no such job or this node is none of its machines.
			format!("no job here has {} as one of its machines under that id", key.0)
		} else if job.is_none() && !inner.cfg.tunnel.allow.contains(&target) {
			format!("{target} is not in tunnel.allow")
		} else if served >= MAX_SERVED {
			format!(
				"too many tunnel connections: {MAX_SERVED} are open from {} already",
				key.0
			)
		} else {
			String::new()
		};
		if !refused.is_empty() {
			tracing::info!("refused a tunnel from {} to {target}: {refused}", key.0);
			let link = Link::new(inner.tx.clone(), key.0, key.1);
			tokio::spawn(async move {
				let _ = link.send(TunnelMsg::Error { reason: refused }).await;
			});
			return;
		}
		let job = job.flatten();
		let (rx, credit, link) = inner.register(key.clone(), true, job.map(|j| j.0));
		tokio::spawn(async move {
			let r = async {
				let sock = match job {
					Some((id, port)) => tokio::time::timeout(JOB_LISTENS, inner.listens(id, port))
						.await
						.map_err(|_| anyhow!("rank 0 does not listen on its port"))??,
					None => tokio::time::timeout(CONNECT_TIMEOUT, TcpStream::connect(&target))
						.await
						.map_err(|_| anyhow!("connecting to {target} timed out"))?
						.with_context(|| format!("connecting to {target}"))?,
				};
				link.send(TunnelMsg::Opened).await?;
				pump(sock, rx, credit, &link).await
			}
			.await;
			inner.finish(&key, &link, r).await;
		});
	}
}

/// The far side's answer to `Open`: `Opened`, or why not.
async fn opened(node: &str, rx: &mut mpsc::Receiver<TunnelMsg>, most: Duration) -> Result<()> {
	match tokio::time::timeout(most, rx.recv()).await {
		Ok(Some(TunnelMsg::Opened)) => Ok(()),
		Ok(Some(TunnelMsg::Error { reason })) => Err(far(format!("{node} refused: {}", clean(&reason)))),
		Ok(_) => Err(far(format!("{node} dropped the connection"))),
		Err(_) => Err(far(format!("no answer from {node} in {} s", most.as_secs()))),
	}
}

impl Inner {
	/// Connect to the `port` of `job` once its program listens there. Afterwards the port may be another program's.
	async fn listens(&self, job: JobId, port: u16) -> Result<TcpStream> {
		while lock(&self.jobs).contains_key(&job) {
			if let Ok(s) = TcpStream::connect((std::net::Ipv4Addr::LOCALHOST, port)).await {
				return Ok(s);
			}
			tokio::time::sleep(JOB_LOOK).await;
		}
		bail!("the job ended")
	}

	/// Client end: one accepted local connection.
	async fn client(self: Arc<Self>, node: String, target: String, sock: TcpStream, conn: MsgId, notes: Notes) {
		let key = (node.clone(), conn);
		let (mut rx, credit, link) = self.register(key.clone(), false, None);
		let r = async {
			if !(self.reachable)(&node) {
				return Err(far(format!("no route to {node}")));
			}
			link.send(TunnelMsg::Open { target: target.clone() }).await?;
			let most = match target.starts_with(JOB_TARGET) {
				true => OPEN_TIMEOUT + JOB_LISTENS,
				false => OPEN_TIMEOUT,
			};
			opened(&node, &mut rx, most).await?;
			pump(sock, rx, credit, &link).await
		}
		.await;
		if let Err(e) = &r
			&& let Some(f) = e.downcast_ref::<FarSide>()
		{
			let _ = notes.try_send(format!("a connection to {target} on {node} failed: {f}"));
		}
		self.finish(&key, &link, r).await;
	}

	/// Track a connection; `served` when the far side opened it (its `Open` was `seq` 0), to the port of `job` if any.
	fn register(
		&self,
		key: (String, MsgId),
		served: bool,
		job: Option<JobId>,
	) -> (mpsc::Receiver<TunnelMsg>, Arc<Semaphore>, Arc<Link>) {
		let (to_sock, rx) = mpsc::channel(WINDOW + 4);
		let credit = Arc::new(Semaphore::new(WINDOW));
		let link = Arc::new(Link::new(self.tx.clone(), key.0.clone(), key.1));
		lock(&self.conns).insert(
			key,
			Conn {
				to_sock,
				credit: credit.clone(),
				next_seq: u32::from(served),
				link: link.clone(),
				served,
				job,
			},
		);
		(rx, credit, link)
	}

	/// Drop a connection's entry, if it was still there.
	fn forget(&self, key: &(String, MsgId)) -> Option<Conn> {
		lock(&self.conns).remove(key)
	}

	async fn finish(&self, key: &(String, MsgId), link: &Link, r: Result<()>) {
		// An entry already gone means the far side ended it, so it needs no `Error` back.
		let ours = self.forget(key).is_some();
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

/// Until `end`; for ever without one.
async fn until(end: Option<tokio::time::Instant>) {
	match end {
		Some(t) => tokio::time::sleep_until(t).await,
		None => std::future::pending().await,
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
				.map_err(|_| far("the far side ended the connection".into()))?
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
				TunnelMsg::Error { reason } => return Err(far(clean(&reason))),
				_ => {}
			}
		}
		Err(far("the tunnel broke".into()))
	};
	tokio::try_join!(up, down).map(|_| ())
}

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
	m.lock().unwrap_or_else(|e| e.into_inner())
}

#[cfg(test)]
mod tests {
	use super::*;

	struct Rng(u64);

	impl Rng {
		fn next(&mut self) -> u64 {
			let mut x = self.0;
			x ^= x << 13;
			x ^= x >> 7;
			x ^= x << 17;
			self.0 = x;
			x
		}

		fn text(&mut self, n: usize) -> String {
			(0..n)
				.map(|_| char::from_u32((self.next() % 0x11_0000) as u32).unwrap_or('\u{fffd}'))
				.collect()
		}
	}

	fn no_panic<T>(f: impl FnOnce() -> T) -> T {
		std::panic::catch_unwind(std::panic::AssertUnwindSafe(f))
			.unwrap_or_else(|_| panic!("tunnel frame handler panicked"))
	}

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

	fn relay(rx: mpsc::Receiver<(String, TunnelFrame)>, from: &'static str, to: Arc<Tunnels>) {
		relay_losing(rx, from, to, usize::MAX);
	}

	/// [`relay`] that loses the `lose`th non-empty `Data` frame, as a mesh without custody may, and then notifies.
	fn relay_losing(
		mut rx: mpsc::Receiver<(String, TunnelFrame)>,
		from: &'static str,
		to: Arc<Tunnels>,
		lose: usize,
	) -> Arc<tokio::sync::Notify> {
		let lost = Arc::new(tokio::sync::Notify::new());
		let l2 = lost.clone();
		tokio::spawn(async move {
			let mut data = 0;
			while let Some((_, f)) = rx.recv().await {
				if matches!(&f.msg, TunnelMsg::Data(d) if !d.is_empty()) {
					data += 1;
					if data == lose {
						l2.notify_one();
						continue;
					}
				}
				to.deliver(from, f);
			}
		});
		lost
	}

	/// Client node `a`, server node `b` allowing `allow`, wired by relays.
	fn pair(allow: &str) -> (Arc<Tunnels>, Arc<Tunnels>) {
		let (a, b, _) = pair_losing(allow, usize::MAX);
		(a, b)
	}

	/// [`pair`] whose relay from `a` loses its `lose`th data frame; the notify fires when it has.
	fn pair_losing(allow: &str, lose: usize) -> (Arc<Tunnels>, Arc<Tunnels>, Arc<tokio::sync::Notify>) {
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
		let up: Reachable = Arc::new(|_| true);
		let a = Arc::new(Tunnels::new(mk("a", vec![]), ta, up.clone()));
		let b = Arc::new(Tunnels::new(mk("b", vec![allow.to_string()]), tb, up));
		let lost = relay_losing(ra, "a", b.clone(), lose);
		relay(rb, "b", a.clone());
		(a, b, lost)
	}

	/// A forward from `a` on an ephemeral port to `target` on `b`: its address, its stop and its notes.
	async fn serve(a: &Arc<Tunnels>, target: &str) -> (String, oneshot::Sender<()>, mpsc::Receiver<String>) {
		let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
		let addr = l.local_addr().unwrap().to_string();
		let (stop, stop_rx) = oneshot::channel();
		let (notes, notes_rx) = mpsc::channel(16);
		let (fa, target) = (a.clone(), target.to_string());
		tokio::spawn(async move { fa.serve(l, "b".into(), target, stop_rx, notes).await.unwrap() });
		(addr, stop, notes_rx)
	}

	/// [`pair`] and [`serve`] without losses.
	async fn setup(allow: &str, target: &str) -> (String, oneshot::Sender<()>, Arc<Tunnels>, Arc<Tunnels>) {
		let (a, b) = pair(allow);
		let (addr, stop, _) = serve(&a, target).await;
		(addr, stop, a, b)
	}

	async fn no_conns(a: &Tunnels, b: &Tunnels) {
		wait_for(async {
			while !lock(&a.inner.conns).is_empty() || !lock(&b.inner.conns).is_empty() {
				tokio::time::sleep(Duration::from_millis(10)).await;
			}
		})
		.await;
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
		no_conns(&a, &b).await;
	}

	#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
	async fn the_probe_gives_the_far_nodes_reason() {
		let (target, mut eofs) = echo().await;
		let (a, b) = pair(&target);
		wait_for(a.probe("b", &target)).await.unwrap();
		wait_for(eofs.recv())
			.await
			.expect("the probe closed its connection to the target");
		no_conns(&a, &b).await;

		let err = wait_for(a.probe("b", "127.0.0.1:1")).await.unwrap_err().to_string();
		assert_eq!(err, "b refused: 127.0.0.1:1 is not in tunnel.allow");
		let nothing = TcpListener::bind("127.0.0.1:0").await.unwrap();
		let closed = nothing.local_addr().unwrap().to_string();
		drop(nothing);
		let (a, b) = pair(&closed);
		let err = wait_for(a.probe("b", &closed)).await.unwrap_err().to_string();
		assert!(err.starts_with(&format!("b refused: connecting to {closed}")), "{err}");
		no_conns(&a, &b).await;

		let (tx, _rx) = mpsc::channel(1);
		let alone = Tunnels::new(Arc::new(Config::default()), tx, Arc::new(|_| false));
		let err = alone.probe("b", &target).await.unwrap_err().to_string();
		assert!(err.starts_with("no route to b"), "{err}");
	}

	#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
	async fn a_refused_connection_sends_a_note() {
		let (target, _eofs) = echo().await;
		let (a, _b) = pair("127.0.0.1:1");
		let (addr, _stop, mut notes) = serve(&a, &target).await;
		let mut c = TcpStream::connect(&addr).await.unwrap();
		let mut buf = Vec::new();
		assert_eq!(wait_for(c.read_to_end(&mut buf)).await.unwrap_or(0), 0);
		let note = wait_for(notes.recv()).await.unwrap();
		assert_eq!(
			note,
			format!("a connection to {target} on b failed: b refused: {target} is not in tunnel.allow")
		);
	}

	#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
	async fn the_far_reason_is_cleaned_before_it_is_shown() {
		// `b` never answers: a hostile far side's frames are delivered here by hand.
		let (ta, mut ra) = mpsc::channel(16);
		tokio::spawn(async move { while ra.recv().await.is_some() {} });
		let me = Config {
			name: "a".into(),
			..Default::default()
		};
		let a = Arc::new(Tunnels::new(Arc::new(me), ta, Arc::new(|_| true)));
		let (addr, _stop, mut notes) = serve(&a, "127.0.0.1:9").await;
		let _c = TcpStream::connect(&addr).await.unwrap();
		let conn = wait_for(async {
			loop {
				if let Some(k) = lock(&a.inner.conns).keys().next() {
					break k.1;
				}
				tokio::time::sleep(Duration::from_millis(5)).await;
			}
		})
		.await;
		let reason = format!("\x1b]0;evil\x07{}", "x".repeat(1000));
		a.deliver(
			"b",
			TunnelFrame {
				conn,
				seq: 0,
				msg: TunnelMsg::Error { reason },
			},
		);
		let note = wait_for(notes.recv()).await.unwrap();
		assert!(!note.chars().any(char::is_control), "{note:?}");
		assert!(
			note.ends_with(&format!("b refused: ]0;evil{}", "x".repeat(REASON_CHARS - 7))),
			"{note}"
		);
	}

	/// A peer allowed `tunnel` holds at most [`MAX_SERVED`] sockets here (A15 of the agent-surface review).
	#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
	async fn a_peer_gets_at_most_64_connections() {
		let (target, _seen) = echo().await;
		let (tb, mut rb) = mpsc::channel(256);
		let mut me = Config {
			name: "b".into(),
			..Default::default()
		};
		me.tunnel.allow = vec![target.clone()];
		let b = Tunnels::new(Arc::new(me), tb, Arc::new(|_| true));
		let open = |from: &str| {
			b.deliver(
				from,
				TunnelFrame {
					conn: MsgId::random(),
					seq: 0,
					msg: TunnelMsg::Open { target: target.clone() },
				},
			)
		};
		for _ in 0..=MAX_SERVED {
			open("a");
		}
		open("c");
		let (mut opened, mut refused) = (Vec::new(), Vec::new());
		while opened.len() + refused.len() < MAX_SERVED + 2 {
			let (to, f) = wait_for(rb.recv()).await.unwrap();
			match f.msg {
				TunnelMsg::Opened => opened.push(to),
				TunnelMsg::Error { reason } => refused.push((to, reason)),
				m => panic!("{m:?}"),
			}
		}
		assert_eq!(opened.iter().filter(|n| *n == "a").count(), MAX_SERVED);
		assert_eq!(
			opened.iter().filter(|n| *n == "c").count(),
			1,
			"another peer has its own count"
		);
		assert_eq!(refused.len(), 1, "{refused:?}");
		assert!(
			refused[0].0 == "a" && refused[0].1.contains("too many tunnel connections"),
			"{refused:?}"
		);
	}

	#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
	async fn a_target_that_closes_early_ends_the_client_cleanly() {
		let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
		let target = l.local_addr().unwrap().to_string();
		tokio::spawn(async move {
			while let Ok((mut s, _)) = l.accept().await {
				let _ = s.write_all(b"bye").await;
			}
		});
		let (a, b) = pair(&target);
		let (addr, _stop, mut notes) = serve(&a, &target).await;
		let mut c = TcpStream::connect(&addr).await.unwrap();
		let mut back = Vec::new();
		wait_for(c.read_to_end(&mut back)).await.unwrap();
		assert_eq!(back, b"bye");
		drop(c);
		no_conns(&a, &b).await;
		assert!(notes.try_recv().is_err(), "an orderly close is no failure");
	}

	#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
	async fn a_client_that_leaves_mid_transfer_frees_both_sides() {
		let (target, mut eofs) = echo().await;
		let (a, b) = pair(&target);
		let (addr, _stop, _notes) = serve(&a, &target).await;
		let mut c = TcpStream::connect(&addr).await.unwrap();
		// More than the window, never read back, then gone.
		let w = tokio::spawn(async move {
			let _ = c.write_all(&vec![7u8; 12 << 20]).await;
		});
		tokio::time::sleep(Duration::from_millis(300)).await;
		w.abort();
		let _ = w.await;
		wait_for(eofs.recv()).await.expect("the target saw the client leave");
		no_conns(&a, &b).await;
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

	/// The port of a job opens to its machines alone, also before its program listens, and only while the job runs.
	#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
	async fn only_the_machines_of_a_job_reach_its_port() {
		let free = TcpListener::bind("127.0.0.1:0").await.unwrap();
		let port = free.local_addr().unwrap().port();
		drop(free);
		let (a, b) = pair("");
		let job = JobId::random();
		let refused = async |what: &str| {
			let target = format!("{JOB_TARGET}{job}");
			let err = wait_for(a.probe("b", &target)).await.unwrap_err().to_string();
			assert!(err.contains("no job here"), "{what}: {err}");
		};
		refused("no such job").await;
		let others = b.open_job(job, port, &["c".into()]);
		refused("a is none of its machines").await;
		drop(others);
		let open = b.open_job(job, port, &["a".into(), "c".into()]);
		let (way, _stop) = a.reach_job(job, "b", 0).unwrap();
		let mut c = TcpStream::connect(("127.0.0.1", way)).await.unwrap();
		c.write_all(b"hello").await.unwrap();
		let late = TcpListener::bind(("127.0.0.1", port)).await.unwrap();
		let (mut far, _) = wait_for(late.accept()).await.unwrap();
		let mut buf = [0u8; 5];
		wait_for(far.read_exact(&mut buf)).await.unwrap();
		assert_eq!(&buf, b"hello");
		// One that waits for the program goes too, and never reaches what listens there next.
		drop(late);
		let _waits = TcpStream::connect(("127.0.0.1", way)).await.unwrap();
		wait_for(async {
			while lock(&b.inner.conns).len() < 2 {
				tokio::time::sleep(Duration::from_millis(10)).await;
			}
		})
		.await;
		drop(open);
		assert_eq!(wait_for(far.read(&mut buf)).await.unwrap_or(0), 0, "open ones end");
		no_conns(&a, &b).await;
		refused("the job ended").await;
	}

	/// What a program sends just before it ends arrives, from rank 0 and to it, as over a network.
	#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
	async fn the_last_words_of_a_job_arrive() {
		let (a, b) = pair("");
		for n in 0..20 {
			let job = JobId::random();
			let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
			let open = b.open_job(job, l.local_addr().unwrap().port(), &["a".into()]);
			let (way, held) = a.reach_job(job, "b", 0).unwrap();
			// Its program connects, sends and ends before anything was carried.
			let mut c = TcpStream::connect(("127.0.0.1", way)).await.unwrap();
			c.write_all(&vec![7; 300_000]).await.unwrap();
			drop((c, held));
			let (mut far, _) = wait_for(l.accept()).await.unwrap();
			let mut got = Vec::new();
			wait_for(far.read_to_end(&mut got)).await.unwrap();
			assert_eq!(got.len(), 300_000, "round {n}: to rank 0");
			drop(far);

			let (way, _held) = a.reach_job(job, "b", 0).unwrap();
			let mut c = TcpStream::connect(("127.0.0.1", way)).await.unwrap();
			let (mut far, _) = wait_for(l.accept()).await.unwrap();
			far.write_all(&vec![8; 300_000]).await.unwrap();
			drop((far, open));
			let mut got = Vec::new();
			wait_for(c.read_to_end(&mut got)).await.unwrap();
			assert_eq!(got.len(), 300_000, "round {n}: from rank 0");
		}
		no_conns(&a, &b).await;
	}

	#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
	async fn a_lost_frame_closes_both_sides() {
		let (target, mut eofs) = echo().await;
		let (a, b, lost) = pair_losing(&target, 2);
		let (addr, _stop, mut notes) = serve(&a, &target).await;
		let mut c = TcpStream::connect(&addr).await.unwrap();
		c.write_all(b"one").await.unwrap();
		let mut buf = [0u8; 3];
		wait_for(c.read_exact(&mut buf)).await.unwrap();
		// The second chunk never reaches b, so the third arrives out of order.
		c.write_all(b"two").await.unwrap();
		wait_for(lost.notified()).await;
		c.write_all(b"three").await.unwrap();
		let mut rest = Vec::new();
		let _ = wait_for(c.read_to_end(&mut rest)).await;
		wait_for(eofs.recv()).await.expect("the target connection was closed");
		no_conns(&a, &b).await;
		let note = wait_for(notes.recv()).await.unwrap();
		assert!(note.contains("out of order or over the window"), "{note}");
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

	#[tokio::test]
	async fn hostile_tunnel_frames_do_not_panic_or_open_unapproved_targets() {
		let cfg = Arc::new(Config {
			name: "node".into(),
			..Default::default()
		});
		let (tx, mut rx) = mpsc::channel(256);
		let tunnels = Tunnels::new(cfg, tx, Arc::new(|_| false));
		let mut rng = Rng(0x629a_292a_367c_d507);
		for _ in 0..96 {
			let len = (rng.next() % 4096) as usize;
			let reason = rng.text(len);
			let frame = TunnelFrame {
				conn: MsgId([rng.next() as u8; 16]),
				seq: rng.next() as u32,
				msg: TunnelMsg::Error { reason },
			};
			let bytes = sc_proto::codec::to_cbor(&frame).unwrap();
			let random_len = (rng.next() % 256) as usize;
			for input in [
				rng.text(random_len).into_bytes(),
				bytes[..bytes.len() / 2].to_vec(),
				{
					let mut changed = bytes.clone();
					let at = rng.next() as usize % changed.len();
					changed[at] ^= 0x80;
					changed
				},
				[bytes.as_slice(), bytes.as_slice()].concat(),
			] {
				if let Ok(frame) = no_panic(|| sc_proto::codec::from_cbor::<TunnelFrame>(&input)) {
					no_panic(|| tunnels.deliver("peer", frame));
				}
			}
			let frame = TunnelFrame {
				conn: MsgId([rng.next() as u8; 16]),
				seq: 0,
				msg: TunnelMsg::Open { target: rng.text(64) },
			};
			let bytes = sc_proto::codec::to_cbor(&frame).unwrap();
			if let Ok(frame) = no_panic(|| sc_proto::codec::from_cbor::<TunnelFrame>(&bytes)) {
				no_panic(|| tunnels.deliver("peer", frame));
			}
			for msg in [
				TunnelMsg::Opened,
				TunnelMsg::Data(rng.text(64).into_bytes()),
				TunnelMsg::Close,
			] {
				let frame = TunnelFrame {
					conn: MsgId([rng.next() as u8; 16]),
					seq: 0,
					msg,
				};
				let bytes = sc_proto::codec::to_cbor(&frame).unwrap();
				if let Ok(frame) = no_panic(|| sc_proto::codec::from_cbor::<TunnelFrame>(&bytes)) {
					no_panic(|| tunnels.deliver("peer", frame));
				}
			}
		}
		tokio::task::yield_now().await;
		while rx.try_recv().is_ok() {}
		assert!(lock(&tunnels.inner.conns).is_empty());
	}
}
