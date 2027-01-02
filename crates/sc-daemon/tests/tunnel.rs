//! Forwards through two daemons in one process: `far` holds the targets, `near` runs `forward`, linked over far's
//! link socket. Refusals come before anything listens; the data path is checked against real TCP servers.

#![allow(clippy::unwrap_used)]

use sc_client::Client;
use sc_config::{Config, DialSpec, Paths, PeerConfig, Permission};
use sc_proto::PublicKey;
use sc_proto::api::{ApiRequest, ApiResponse};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc;

const WAIT: Duration = Duration::from_secs(30);

struct Home {
	name: &'static str,
	paths: Paths,
	key: PublicKey,
	_dir: tempfile::TempDir,
}

impl Home {
	fn new(name: &'static str) -> Self {
		let dir = tempfile::tempdir().unwrap();
		let paths = Paths::from_home(dir.path());
		paths.ensure().unwrap();
		let key = sc_config::load_or_create_identity(&paths, name).unwrap().public();
		Self {
			name,
			paths,
			key,
			_dir: dir,
		}
	}

	fn peer(&self, allow: &[Permission], dial: bool) -> PeerConfig {
		PeerConfig {
			allow: allow.to_vec(),
			dial: dial.then(|| DialSpec::Unix(self.paths.link_socket().display().to_string())),
			..PeerConfig::new(self.name, self.key.clone())
		}
	}

	fn config(&self, peers: Vec<PeerConfig>) -> Config {
		let mut c = Config {
			name: self.name.into(),
			peers,
			..Default::default()
		};
		c.mesh.gossip_s = 1;
		c.jobs.probe_tools = vec![];
		c.presence.source = "none".into();
		c.network.metered = "no".into();
		c
	}

	async fn ask(&self, req: ApiRequest) -> ApiResponse {
		let mut c = Client::connect(&self.paths, false, Duration::ZERO).await.unwrap();
		tokio::time::timeout(WAIT, c.request(&req))
			.await
			.expect("the daemon answers")
			.unwrap()
	}

	async fn start(&self) {
		tokio::spawn(sc_daemon::run(self.paths.clone(), false));
		let p = self.paths.clone();
		until(&format!("{} to answer", self.name), async || {
			let Ok(mut c) = Client::connect(&p, false, Duration::ZERO).await else {
				return false;
			};
			let r = tokio::time::timeout(Duration::from_secs(1), c.request(&ApiRequest::Status)).await;
			matches!(r, Ok(Ok(ApiResponse::Status(_))))
		})
		.await;
	}

	/// Start `forward` to `target` on `far`: the open stream after its first answer, or the daemon's error.
	async fn forward(&self, far: &str, target: &str, listen: &str) -> Result<Client, String> {
		let mut c = Client::connect(&self.paths, false, Duration::ZERO).await.unwrap();
		c.start(&ApiRequest::Forward {
			node: far.into(),
			target: target.into(),
			listen: Some(listen.into()),
		})
		.await
		.unwrap();
		match tokio::time::timeout(WAIT, c.next()).await.unwrap().unwrap() {
			Some(ApiResponse::Ok) => Ok(c),
			Some(ApiResponse::Error { message }) => Err(message),
			other => panic!("neither Ok nor an error: {other:?}"),
		}
	}
}

async fn until(what: &str, mut f: impl AsyncFnMut() -> bool) {
	let deadline = tokio::time::Instant::now() + WAIT;
	while tokio::time::Instant::now() < deadline {
		if f().await {
			return;
		}
		tokio::time::sleep(Duration::from_millis(50)).await;
	}
	panic!("timed out waiting for {what}");
}

fn free_addr() -> String {
	std::net::TcpListener::bind("127.0.0.1:0")
		.unwrap()
		.local_addr()
		.unwrap()
		.to_string()
}

/// An echo server; each connection reports on the channel once the client's end of stream was echoed.
async fn echo() -> (String, mpsc::Receiver<()>) {
	let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
	let addr = l.local_addr().unwrap().to_string();
	let (tx, rx) = mpsc::channel(16);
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

fn refusal(r: Result<Client, String>) -> String {
	r.err().expect("the forward listened")
}

async fn wait<F: std::future::Future>(f: F) -> F::Output {
	tokio::time::timeout(WAIT, f).await.expect("timed out")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn forward_refuses_before_listening_and_carries_bytes_both_ways() {
	use Permission::{Message, Tunnel};
	let (far, near) = (Home::new("far"), Home::new("near"));
	let (target, mut eofs) = echo().await;
	let closed = free_addr();
	// Writes a greeting and closes at once.
	let bye = TcpListener::bind("127.0.0.1:0").await.unwrap();
	let bye_addr = bye.local_addr().unwrap().to_string();
	tokio::spawn(async move {
		while let Ok((mut s, _)) = bye.accept().await {
			let _ = s.write_all(b"bye").await;
		}
	});
	let later = TcpListener::bind("127.0.0.1:0").await.unwrap();
	let later_addr = later.local_addr().unwrap().to_string();

	let mut cf = far.config(vec![near.peer(&[Message], false)]);
	cf.tunnel.allow = vec![target.clone(), closed.clone(), bye_addr.clone(), later_addr.clone()];
	cf.save(&far.paths).unwrap();
	near.config(vec![far.peer(&[Message], true)]).save(&near.paths).unwrap();
	far.start().await;
	near.start().await;
	until("near to reach far", async || match near.ask(ApiRequest::Nodes).await {
		ApiResponse::Nodes { nodes } => nodes.iter().any(|n| n.online && n.info.name == "far"),
		_ => false,
	})
	.await;

	// Without `tunnel`, far says the same for a target it allows and one it does not: nothing about either.
	let listen = free_addr();
	for t in [target.as_str(), "127.0.0.1:1"] {
		let e = refusal(near.forward("far", t, &listen).await);
		assert!(e.starts_with("far refused: near may not open tunnels on far."), "{e}");
		assert!(e.contains(&format!("Nothing listens on {listen}")), "{e}");
		assert!(TcpStream::connect(&listen).await.is_err(), "{t}: it listened");
	}
	let e = refusal(near.forward("nobody", &target, &listen).await);
	assert!(e.starts_with("no node named nobody"), "{e}");

	cf.peers = vec![near.peer(&[Message, Tunnel], false)];
	cf.save(&far.paths).unwrap();
	assert!(matches!(far.ask(ApiRequest::Reload).await, ApiResponse::Ok));
	let e = refusal(near.forward("far", "127.0.0.1:1", &listen).await);
	assert!(e.starts_with("far refused: 127.0.0.1:1 is not in tunnel.allow."), "{e}");
	let e = refusal(near.forward("far", &closed, &listen).await);
	assert!(e.starts_with(&format!("far refused: connecting to {closed}")), "{e}");
	assert!(TcpStream::connect(&listen).await.is_err());

	// Bytes both ways, then more than the credit window in both directions at once.
	let listen = free_addr();
	let _fwd = near.forward("far", &target, &listen).await.unwrap();
	wait(eofs.recv()).await.expect("the check's connection was closed");
	let mut s = TcpStream::connect(&listen).await.unwrap();
	s.write_all(b"ping").await.unwrap();
	let mut buf = [0u8; 4];
	wait(s.read_exact(&mut buf)).await.unwrap();
	assert_eq!(&buf, b"ping");
	let payload: Vec<u8> = (0..(6u32 << 20)).map(|i| (i % 251) as u8).collect();
	let (mut r, mut w) = s.into_split();
	let sent = payload.clone();
	// The client closes its half once it has sent everything; the echo then ends the connection.
	let writer = tokio::spawn(async move {
		w.write_all(&sent).await.unwrap();
		w.shutdown().await.unwrap();
	});
	let mut back = Vec::new();
	wait(r.read_to_end(&mut back)).await.unwrap();
	writer.await.unwrap();
	assert!(back == payload, "echoed {} of {} bytes", back.len(), payload.len());
	wait(eofs.recv()).await.unwrap();

	// A client that leaves mid-transfer frees the target.
	let mut s = TcpStream::connect(&listen).await.unwrap();
	let w = tokio::spawn(async move {
		let _ = s.write_all(&vec![1u8; 8 << 20]).await;
	});
	tokio::time::sleep(Duration::from_millis(300)).await;
	w.abort();
	let _ = w.await;
	wait(eofs.recv()).await.expect("the target saw the client leave");

	// A target that writes and closes at once.
	let listen = free_addr();
	let _bye_fwd = near.forward("far", &bye_addr, &listen).await.unwrap();
	let mut s = TcpStream::connect(&listen).await.unwrap();
	let mut back = Vec::new();
	wait(s.read_to_end(&mut back)).await.unwrap();
	assert_eq!(back, b"bye");

	// A target that stops listening after the check: the next connection is refused, and the forward says so.
	let listen = free_addr();
	let mut fwd = near.forward("far", &later_addr, &listen).await.unwrap();
	drop(later);
	let mut s = TcpStream::connect(&listen).await.unwrap();
	let mut rest = Vec::new();
	assert_eq!(wait(s.read_to_end(&mut rest)).await.unwrap_or(0), 0);
	let note = wait(fwd.next()).await.unwrap();
	let Some(ApiResponse::Note { message, .. }) = note else {
		panic!("{note:?}")
	};
	assert!(
		message.starts_with(&format!(
			"a connection to {later_addr} on far failed: far refused: connecting to {later_addr}"
		)),
		"{message}"
	);
	for h in [&near, &far] {
		h.ask(ApiRequest::Shutdown).await;
	}
}
