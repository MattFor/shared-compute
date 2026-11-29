//! Local API client, used by the CLI, the MCP server and hooks. Starts the daemon when its socket does not
//! answer (DESIGN.md, Starting the daemon), unless `SHARED_COMPUTE_NO_AUTOSTART=1`.

use anyhow::{Context, Result, anyhow, bail};
use sc_config::Paths;
use sc_proto::api::{ApiRequest, ApiResponse};
use std::process::Stdio;
use std::time::{Duration, Instant};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::UnixStream;

/// One connection to the local daemon.
pub struct Client {
	stream: BufReader<UnixStream>,
	/// The current stream has ended (or none was started).
	ended: bool,
}

impl Client {
	/// Connect, starting the daemon first when allowed and needed (waits up to `wait` for its socket).
	pub async fn connect(paths: &Paths, autostart: bool, wait: Duration) -> Result<Self> {
		let sock = paths.socket();
		// Whoever owns the socket answers as the daemon: only this user's.
		if std::fs::symlink_metadata(&sock).is_ok() {
			sc_config::check_owned(&sock, None).context("refusing the daemon socket")?;
		}
		let first = match UnixStream::connect(&sock).await {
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
		let deadline = Instant::now() + wait;
		loop {
			match UnixStream::connect(&sock).await {
				Ok(s) => return Ok(Self::new(s)),
				Err(e) if Instant::now() >= deadline => return Err(not_running(paths, e)),
				Err(_) => tokio::time::sleep(Duration::from_millis(50)).await,
			}
		}
	}

	fn new(s: UnixStream) -> Self {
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
	pub async fn into_link(mut self, claimed: &str) -> Result<UnixStream> {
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

fn not_running(paths: &Paths, e: std::io::Error) -> anyhow::Error {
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
	use std::os::unix::process::CommandExt;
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
		let mut c = std::process::Command::new("sh");
		c.args(["-c", &spawn]);
		c
	};
	let log = std::fs::OpenOptions::new()
		.create(true)
		.append(true)
		.open(paths.log())
		.with_context(|| format!("opening {}", paths.log().display()))?;
	let mut child = cmd
		.stdin(Stdio::null())
		.stdout(log.try_clone()?)
		.stderr(log)
		.process_group(0)
		.spawn()
		.context("starting the daemon")?;
	// `daemon --detach` returns once the daemon answers; reap it so no zombie is left behind.
	std::thread::spawn(move || child.wait());
	Ok(())
}

#[cfg(test)]
mod tests {
	use super::*;
	use tokio::net::UnixListener;

	#[tokio::test]
	async fn requests_streams_and_links() {
		let d = tempfile::tempdir().unwrap();
		let paths = Paths::from_home(d.path());
		paths.ensure().unwrap();
		let l = UnixListener::bind(paths.socket()).unwrap();
		tokio::spawn(async move {
			let (s, _) = l.accept().await.unwrap();
			let (r, mut w) = s.into_split();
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
}
