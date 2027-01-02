//! Local API client, used by the CLI, the MCP server and hooks. Starts the daemon when its socket does not
//! answer (DESIGN.md, Starting the daemon), unless `SHARED_COMPUTE_NO_AUTOSTART=1`.

use anyhow::{Context, Result, anyhow, bail};
use sc_config::Paths;
use sc_proto::api::{ApiRequest, ApiResponse};
use sc_transport::local::{self, ClientStream};
use std::path::Path;
use std::process::Stdio;
use std::time::{Duration, Instant};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};

/// How long one liveness probe waits for the daemon to accept and answer `Status`.
pub const PROBE_WAIT: Duration = Duration::from_millis(500);

/// One connection to the local daemon.
pub struct Client {
	stream: BufReader<ClientStream>,
	/// The current stream has ended (or none was started).
	ended: bool,
}

impl Client {
	/// Connect, starting the daemon first when allowed and needed (waits up to `wait` for its socket).
	pub async fn connect(paths: &Paths, autostart: bool, wait: Duration) -> Result<Self> {
		let sock = paths.socket();
		// Whoever owns the socket answers as the daemon: only this user's.
		check_socket_owned(&sock)?;
		let first = match local::connect(&sock).await {
			Ok(s) => return Ok(Self::new(s)),
			Err(e) => e,
		};
		let startable = matches!(
			first.kind(),
			std::io::ErrorKind::NotFound | std::io::ErrorKind::ConnectionRefused
		);
		let allowed = autostart && std::env::var("SHARED_COMPUTE_NO_AUTOSTART").as_deref() != Ok("1");
		if !startable || !allowed {
			return Err(not_running(paths, first));
		}
		spawn_daemon(paths)?;
		wait_for_answering(paths, wait, first).await
	}

	/// Connect to the daemon and check that it answers `Status` within `wait`.
	pub async fn probe(paths: &Paths, wait: Duration) -> Result<Self> {
		let sock = paths.socket();
		check_socket_owned(&sock)?;
		Self::probe_socket(&sock, wait).await
	}

	async fn probe_socket(sock: &Path, wait: Duration) -> Result<Self> {
		tokio::time::timeout(wait, async {
			let mut client = Self::new(local::connect(sock).await?);
			match client.request(&ApiRequest::Status).await? {
				ApiResponse::Status(_) => Ok(client),
				other => bail!("unexpected answer to status probe: {other:?}"),
			}
		})
		.await
		.unwrap_or_else(|_| Err(anyhow!("timed out waiting for the daemon to answer")))
	}

	fn new(s: ClientStream) -> Self {
		Self {
			stream: BufReader::new(s),
			ended: true,
		}
	}

	async fn write(&mut self, req: &ApiRequest) -> Result<()> {
		let mut line = serde_json::to_vec(req)?;
		line.push(b'\n');
		let w = self.stream.get_mut();
		w.write_all(&line).await.context("writing to the daemon")?;
		w.flush().await?;
		Ok(())
	}

	async fn read(&mut self) -> Result<ApiResponse> {
		let mut line = String::new();
		if self
			.stream
			.read_line(&mut line)
			.await
			.context("reading from the daemon")?
			== 0
		{
			bail!("the daemon closed the connection")
		}
		serde_json::from_str(&line).context("the daemon sent an unreadable answer")
	}

	/// Send one request and read one response.
	pub async fn request(&mut self, req: &ApiRequest) -> Result<ApiResponse> {
		self.write(req).await?;
		self.read().await
	}

	/// Send one request whose answer is a stream; then call `next` until it returns `None` (after `End`/`Error`).
	pub async fn start(&mut self, req: &ApiRequest) -> Result<()> {
		self.write(req).await?;
		self.ended = false;
		Ok(())
	}

	/// The next response of a stream, `None` once it ended. `End` itself is not returned; an `Error` is returned
	/// once (it ends the stream) and the call after it returns `None`.
	pub async fn next(&mut self) -> Result<Option<ApiResponse>> {
		if self.ended {
			return Ok(None);
		}
		let r = self.read().await;
		self.ended = !matches!(&r, Ok(x) if !matches!(x, ApiResponse::End | ApiResponse::Error { .. }));
		match r? {
			ApiResponse::End => Ok(None),
			other => Ok(Some(other)),
		}
	}

	/// Send `AttachLink` and, after `Ok`, return the raw socket for mesh frames.
	pub async fn into_link(mut self, claimed: &str) -> Result<ClientStream> {
		if !self.stream.buffer().is_empty() {
			bail!("unread answers are pending on this connection")
		}
		self.write(&ApiRequest::AttachLink {
			claimed: claimed.to_string(),
		})
		.await?;
		// Unbuffered: the daemon's first mesh frame may follow the answer at once, and must stay in the socket.
		let mut s = self.stream.into_inner();
		let mut line = Vec::new();
		loop {
			let b = s.read_u8().await.context("reading from the daemon")?;
			if b == b'\n' {
				break;
			}
			if line.len() >= 64 << 10 {
				bail!("the daemon sent an overlong answer")
			}
			line.push(b);
		}
		match serde_json::from_slice(&line).context("the daemon sent an unreadable answer")? {
			ApiResponse::Ok => Ok(s),
			ApiResponse::Error { message } => Err(anyhow!(message)),
			other => bail!("unexpected answer to AttachLink: {other:?}"),
		}
	}
}

/// Refuse a socket that exists and is not ours (ignore one that vanished meanwhile).
fn check_socket_owned(sock: &Path) -> Result<()> {
	if std::fs::symlink_metadata(sock).is_err() {
		return Ok(());
	}
	match sc_config::check_owned(sock, None) {
		Ok(()) => Ok(()),
		Err(e)
			if e.root_cause()
				.downcast_ref::<std::io::Error>()
				.is_some_and(|i| i.kind() == std::io::ErrorKind::NotFound) =>
		{
			Ok(())
		}
		Err(e) => Err(e).context("refusing the daemon socket"),
	}
}

/// Wait up to `wait` for an answering daemon on `paths`'s socket after starting one. After `wait`, a daemon that
/// listens but has not answered yet counts as started: it is slow (a loaded machine), and the caller's request
/// waits for it.
async fn wait_for_answering(paths: &Paths, wait: Duration, first: std::io::Error) -> Result<Client> {
	let sock = paths.socket();
	let deadline = Instant::now() + wait;
	let mut last = anyhow!(first);
	loop {
		check_socket_owned(&sock)?;
		let remaining = deadline.saturating_duration_since(Instant::now());
		if remaining.is_zero() {
			break;
		}
		match Client::probe_socket(&sock, PROBE_WAIT.min(remaining)).await {
			Ok(c) => return Ok(c),
			Err(e) => last = e,
		}
		let remaining = deadline.saturating_duration_since(Instant::now());
		tokio::time::sleep(Duration::from_millis(50).min(remaining)).await;
	}
	match tokio::time::timeout(PROBE_WAIT, local::connect(&sock)).await {
		Ok(Ok(s)) => Ok(Client::new(s)),
		_ => Err(not_running(paths, last)),
	}
}

fn not_running(paths: &Paths, e: impl std::fmt::Display) -> anyhow::Error {
	if !paths.config_file().exists() {
		return anyhow!("this node is not set up: run `shared-compute init` first");
	}
	anyhow!(
		"the daemon does not answer on {} ({e}); see {}",
		paths.socket().display(),
		paths.log().display()
	)
}

/// Start the daemon detached with `daemon.spawn` (or this executable's `daemon --detach`).
pub fn spawn_daemon(paths: &Paths) -> Result<()> {
	paths.ensure()?;
	// No config yet means the default; a broken one is the daemon's to report.
	let spawn = sc_config::Config::load(paths)
		.map(|c| c.daemon.spawn)
		.unwrap_or_default();
	let mut cmd = if spawn.trim().is_empty() {
		let exe = std::env::current_exe().context("finding this executable")?;
		let mut c = std::process::Command::new(exe);
		c.args(["daemon", "--detach"]);
		c
	} else {
		sc_config::os::shell(std::path::Path::new("sh"), &spawn)
	};
	// A log that does not open (a full disk) is no reason to run nothing.
	let log = || {
		let f = std::fs::OpenOptions::new().create(true).append(true).open(paths.log());
		f.map_or_else(|_| Stdio::null(), Stdio::from)
	};
	cmd.stdin(Stdio::null()).stdout(log()).stderr(log());
	let mut child = sc_config::os::spawn_detached(&mut cmd).context("starting the daemon")?;
	// `daemon --detach` returns once the daemon answers; reap it so no zombie is left behind.
	std::thread::spawn(move || child.wait());
	Ok(())
}

#[cfg(test)]
mod tests {
	use super::*;

	#[tokio::test]
	async fn requests_streams_and_links() {
		let d = tempfile::tempdir().unwrap();
		let paths = Paths::from_home(d.path());
		paths.ensure().unwrap();
		let mut l = local::Listener::bind(&paths.socket()).unwrap();
		tokio::spawn(async move {
			let s = l.accept().await.unwrap();
			let (r, mut w) = local::split(s);
			let mut r = BufReader::new(r);
			let mut line = String::new();
			r.read_line(&mut line).await.unwrap();
			assert!(line.contains(r#""op":"status""#), "{line}");
			w.write_all(b"{\"type\":\"ok\"}\n{\"type\":\"end\"}\n").await.unwrap();
			line.clear();
			r.read_line(&mut line).await.unwrap();
			assert!(line.contains("attach_link"), "{line}");
			// The first link bytes follow the answer in the same write.
			w.write_all(b"{\"type\":\"ok\"}\nFRAME").await.unwrap();
		});
		let mut c = Client::connect(&paths, false, Duration::ZERO).await.unwrap();
		c.start(&ApiRequest::Status).await.unwrap();
		assert!(matches!(c.next().await.unwrap(), Some(ApiResponse::Ok)));
		assert!(c.next().await.unwrap().is_none());
		assert!(c.next().await.unwrap().is_none());
		let mut s = c.into_link("x").await.unwrap();
		let mut buf = [0u8; 5];
		s.read_exact(&mut buf).await.unwrap();
		assert_eq!(&buf, b"FRAME");
	}

	#[tokio::test]
	async fn no_daemon_and_no_autostart_is_an_error() {
		let d = tempfile::tempdir().unwrap();
		let paths = Paths::from_home(d.path());
		let e = Client::connect(&paths, false, Duration::ZERO).await.err().unwrap();
		assert!(e.to_string().contains("init"), "{e}");
	}

	#[tokio::test]
	async fn probe_rejects_silent_and_closing_sockets_and_accepts_status() {
		let d = tempfile::tempdir().unwrap();
		let paths = Paths::from_home(d.path());
		paths.ensure().unwrap();

		// Silent socket (accepts and never answers).
		let (stop_tx, mut stop_rx) = tokio::sync::oneshot::channel::<()>();
		let mut silent = local::Listener::bind(&paths.socket()).unwrap();
		let task = tokio::spawn(async move {
			let mut held = Vec::new();
			loop {
				tokio::select! {
					r = silent.accept() => match r {
						Ok(s) => held.push(s),
						Err(_) => break,
					},
					_ = &mut stop_rx => break,
				}
			}
			drop(held);
			drop(silent);
		});
		let err = Client::probe(&paths, Duration::from_millis(150)).await.err().unwrap();
		assert!(err.to_string().contains("timed out"), "{err}");
		let _ = stop_tx.send(());
		task.await.unwrap();

		// Closing socket (accepts and closes without answering).
		let mut closing = local::Listener::bind(&paths.socket()).unwrap();
		let task = tokio::spawn(async move {
			let s = closing.accept().await.unwrap();
			drop(s);
			drop(closing);
		});
		assert!(Client::probe(&paths, PROBE_WAIT).await.is_err());
		task.await.unwrap();

		// Answering socket replies to Status and keeps serving the returned client.
		let mut live = local::Listener::bind(&paths.socket()).unwrap();
		let task = tokio::spawn(async move {
			let s = live.accept().await.unwrap();
			let (r, mut w) = local::split(s);
			let mut r = BufReader::new(r);
			let mut line = String::new();
			r.read_line(&mut line).await.unwrap();
			assert!(line.contains(r#""op":"status""#), "{line}");
			let mut resp = serde_json::to_vec(&ApiResponse::Status(Default::default())).unwrap();
			resp.push(b'\n');
			w.write_all(&resp).await.unwrap();
			line.clear();
			r.read_line(&mut line).await.unwrap();
			assert!(line.contains(r#""op":"reload""#), "{line}");
			w.write_all(b"{\"type\":\"ok\"}\n").await.unwrap();
		});
		let mut c = Client::probe(&paths, PROBE_WAIT).await.unwrap();
		assert!(matches!(c.request(&ApiRequest::Reload).await.unwrap(), ApiResponse::Ok));
		task.await.unwrap();
	}

	/// A daemon that listens and is slow to answer is a started one once the wait is over; no listener is none.
	#[cfg(unix)]
	#[tokio::test]
	async fn wait_for_answering_takes_a_listening_daemon_after_the_wait() {
		let d = tempfile::tempdir().unwrap();
		let paths = Paths::from_home(d.path());
		paths.ensure().unwrap();
		let first = || std::io::Error::from(std::io::ErrorKind::NotFound);
		let slow = local::Listener::bind(&paths.socket()).unwrap();
		let started = Instant::now();
		let r = wait_for_answering(&paths, Duration::from_millis(300), first()).await;
		assert!(r.is_ok(), "{:?}", r.as_ref().err());
		assert!(
			started.elapsed() >= Duration::from_millis(300),
			"{:?}",
			started.elapsed()
		);
		drop(slow);
		let _ = std::fs::remove_file(paths.socket());
		assert!(
			wait_for_answering(&paths, Duration::from_millis(100), first())
				.await
				.is_err()
		);
	}

	#[tokio::test]
	async fn wait_for_answering_waits_past_a_silent_socket() {
		let d = tempfile::tempdir().unwrap();
		let paths = Paths::from_home(d.path());
		paths.ensure().unwrap();
		let (stop_tx, mut stop_rx) = tokio::sync::oneshot::channel::<()>();
		let mut silent = local::Listener::bind(&paths.socket()).unwrap();
		let silent_task = tokio::spawn(async move {
			let mut held = Vec::new();
			loop {
				tokio::select! {
					r = silent.accept() => match r {
						Ok(s) => held.push(s),
						Err(_) => break,
					},
					_ = &mut stop_rx => break,
				}
			}
			drop(held);
			drop(silent);
		});

		let p = paths.clone();
		let waiter = tokio::spawn(async move {
			wait_for_answering(
				&p,
				Duration::from_secs(4),
				std::io::Error::from(std::io::ErrorKind::NotFound),
			)
			.await
		});
		tokio::time::sleep(Duration::from_millis(700)).await;
		let early = waiter.is_finished();
		let _ = stop_tx.send(());
		silent_task.await.unwrap();
		assert!(!early, "wait_for_answering accepted a silent socket");

		let mut live = local::Listener::bind(&paths.socket()).unwrap();
		let live_task = tokio::spawn(async move {
			let s = live.accept().await.unwrap();
			let (r, mut w) = local::split(s);
			let mut r = BufReader::new(r);
			let mut line = String::new();
			r.read_line(&mut line).await.unwrap();
			assert!(line.contains(r#""op":"status""#), "{line}");
			let mut resp = serde_json::to_vec(&ApiResponse::Status(Default::default())).unwrap();
			resp.push(b'\n');
			w.write_all(&resp).await.unwrap();
			line.clear();
			r.read_line(&mut line).await.unwrap();
			assert!(line.contains(r#""op":"reload""#), "{line}");
			w.write_all(b"{\"type\":\"ok\"}\n").await.unwrap();
		});
		let mut c = tokio::time::timeout(Duration::from_secs(4), waiter)
			.await
			.unwrap()
			.unwrap()
			.unwrap();
		assert!(matches!(c.request(&ApiRequest::Reload).await.unwrap(), ApiResponse::Ok));
		live_task.await.unwrap();
	}
}
