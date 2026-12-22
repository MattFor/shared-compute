//! How links are made: a byte stream to a peer. The mesh does the handshake on top.

use sc_config::DialSpec;
use std::net::IpAddr;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite};

pub mod hub;
pub mod local;

/// Read half of a connection.
pub type BoxRead = Box<dyn AsyncRead + Send + Unpin>;
/// Write half of a connection.
pub type BoxWrite = Box<dyn AsyncWrite + Send + Unpin>;

/// Lines of transport stderr kept in `Conn::stderr_tail`.
pub const STDERR_LINES: usize = 20;
const STDERR_LINE_MAX: usize = 1024;
const CONNECT_TIMEOUT: Duration = Duration::from_secs(15);

/// Messages that mean the far side refused our credentials (with ssh's exit status 255).
const AUTH_MARKERS: &[&str] = &[
	"Permission denied",
	"Too many authentication failures",
	"Host key verification failed",
];
/// Messages that mean the far side could not be reached.
const UNREACHABLE_MARKERS: &[&str] = &[
	"Connection refused",
	"timed out",
	"No route to host",
	"Network is unreachable",
	"Could not resolve hostname",
	"Name or service not known",
	"Connection closed by",
	"Connection reset",
];

/// A connected byte stream, and the process behind it when there is one.
pub struct Conn {
	/// Incoming bytes.
	pub reader: BoxRead,
	/// Outgoing bytes.
	pub writer: BoxWrite,
	/// For logs: `ssh PEER`, `accepted`, `memory a<->b`.
	pub label: String,
	/// The transport process (ssh, exec), killed when the `Conn` is dropped.
	pub child: Option<tokio::process::Child>,
	/// Last lines the transport process wrote to stderr (filled while it runs).
	pub stderr_tail: std::sync::Arc<std::sync::Mutex<Vec<String>>>,
}

impl Conn {
	/// After the stream ended or the handshake failed: what went wrong with the transport, judged from its exit
	/// status and stderr (`Permission denied` and ssh exit 255 with an auth message mean `Auth`).
	pub async fn diagnose(&mut self) -> Option<DialError> {
		let child = self.child.as_mut()?;
		let status = tokio::time::timeout(Duration::from_secs(5), child.wait())
			.await
			.ok()?
			.ok()?;
		// The stderr reader drops its clone at end of stream; a grandchild holding the pipe must not stall us.
		for _ in 0..50 {
			if Arc::strong_count(&self.stderr_tail) == 1 {
				break;
			}
			tokio::time::sleep(Duration::from_millis(20)).await;
		}
		let tail = self.stderr_tail.lock().unwrap_or_else(|e| e.into_inner()).clone();
		classify(status.code(), &tail)
	}
}

/// Judge a finished transport process from its exit code and last stderr lines.
pub fn classify(code: Option<i32>, tail: &[String]) -> Option<DialError> {
	let find = |pats: &[&str]| tail.iter().rev().find(|l| pats.iter().any(|p| l.contains(p))).cloned();
	if code == Some(255)
		&& let Some(l) = find(AUTH_MARKERS)
	{
		return Some(DialError::Auth(l));
	}
	if let Some(l) = find(UNREACHABLE_MARKERS) {
		return Some(DialError::Unreachable(l));
	}
	let last = tail.last().cloned().unwrap_or_default();
	match code {
		Some(0) => None,
		Some(255) => Some(DialError::Unreachable(format!("exit 255: {last}"))),
		Some(c) => Some(DialError::Other(format!("exit {c}: {last}"))),
		None => Some(DialError::Other(format!("killed by a signal: {last}"))),
	}
}

/// Why a dial failed.
#[derive(Debug, thiserror::Error)]
pub enum DialError {
	/// The far side refused our credentials: stop dialing until the config changes.
	#[error("authentication refused: {0}")]
	Auth(String),
	/// Could not reach it: retry with backoff.
	#[error("unreachable: {0}")]
	Unreachable(String),
	/// Anything else.
	#[error("{0}")]
	Other(String),
}

/// Open a link's byte stream. `vars` fill the spec's template (`self`, `peer`, `config`).
/// Ssh and exec specs are split with shell rules (`shlex`) and run directly, never through a shell; the child's
/// stdin/stdout are the stream, stderr is collected into `stderr_tail`, and the child is killed on drop.
pub async fn dial(spec: &DialSpec, vars: &[(&str, &str)]) -> Result<Conn, DialError> {
	let peer = vars.iter().find(|(k, _)| *k == "peer").map_or("", |(_, v)| *v);
	match spec {
		DialSpec::Ssh(t) => spawn(t, vars, format!("ssh {peer}")),
		DialSpec::Exec(t) => spawn(t, vars, format!("exec {peer}")),
		DialSpec::Tcp(t) => {
			let addr = sc_config::fill(t.trim(), vars);
			let s = connect(&addr, tokio::net::TcpStream::connect(&addr)).await?;
			let _ = s.set_nodelay(true);
			let (r, w) = s.into_split();
			Ok(from_halves(Box::new(r), Box::new(w), &format!("tcp {peer}")))
		}
		DialSpec::Hub(t) => {
			let to: hub::HubAddr = t.trim().parse().map_err(|e| DialError::Other(format!("{e:#}")))?;
			let s = (hub::ask(&to.at, hub::To::Id(to.id)).await).map_err(|e| DialError::Unreachable(e.to_string()))?;
			let (r, w) = s.into_split();
			Ok(from_halves(Box::new(r), Box::new(w), &format!("hub {peer}")))
		}
		DialSpec::Unix(t) => {
			let path = sc_config::expand_home(&sc_config::fill(t.trim(), vars));
			let s = connect(&path.display().to_string(), local::connect(&path)).await?;
			let (r, w) = local::split(s);
			Ok(from_halves(Box::new(r), Box::new(w), &format!("unix {peer}")))
		}
	}
}

async fn connect<S>(what: &str, f: impl Future<Output = std::io::Result<S>>) -> Result<S, DialError> {
	use std::io::ErrorKind::{InvalidInput, PermissionDenied};
	match tokio::time::timeout(CONNECT_TIMEOUT, f).await {
		Err(_) => Err(DialError::Unreachable(format!("{what}: timed out"))),
		Ok(Ok(s)) => Ok(s),
		Ok(Err(e)) if matches!(e.kind(), InvalidInput | PermissionDenied) => {
			Err(DialError::Other(format!("{what}: {e}")))
		}
		Ok(Err(e)) => Err(DialError::Unreachable(format!("{what}: {e}"))),
	}
}

fn spawn(template: &str, vars: &[(&str, &str)], label: String) -> Result<Conn, DialError> {
	// Split before filling, so a `{config}` path with spaces stays one argument.
	let words: Vec<String> = shlex::split(template)
		.ok_or_else(|| DialError::Other(format!("cannot split command {template:?}")))?
		.iter()
		.map(|w| sc_config::fill(w, vars))
		.collect();
	let (prog, args) = words
		.split_first()
		.ok_or_else(|| DialError::Other("empty dial command".into()))?;
	let mut child = tokio::process::Command::new(prog)
		.args(args)
		.stdin(std::process::Stdio::piped())
		.stdout(std::process::Stdio::piped())
		.stderr(std::process::Stdio::piped())
		.kill_on_drop(true)
		.spawn()
		.map_err(|e| DialError::Other(format!("{prog}: {e}")))?;
	let (Some(stdin), Some(stdout)) = (child.stdin.take(), child.stdout.take()) else {
		return Err(DialError::Other("no pipes to the transport process".into()));
	};
	let tail: Arc<Mutex<Vec<String>>> = Arc::default();
	if let Some(err) = child.stderr.take() {
		tokio::spawn(collect_stderr(err, tail.clone(), label.clone()));
	}
	Ok(Conn {
		reader: Box::new(stdout),
		writer: Box::new(stdin),
		label,
		child: Some(child),
		stderr_tail: tail,
	})
}

/// Keep the last lines of a transport's stderr, each cut to a bounded length (the far side may write anything).
async fn collect_stderr(mut err: impl AsyncRead + Unpin, tail: Arc<Mutex<Vec<String>>>, label: String) {
	let mut buf = [0u8; 4096];
	let mut line = Vec::new();
	let push = |line: &mut Vec<u8>| {
		let text = String::from_utf8_lossy(line).trim_end().to_string();
		line.clear();
		if text.is_empty() {
			return;
		}
		tracing::trace!(transport = %label, "stderr: {text}");
		let mut t = tail.lock().unwrap_or_else(|e| e.into_inner());
		t.push(text);
		let extra = t.len().saturating_sub(STDERR_LINES);
		t.drain(..extra);
	};
	loop {
		let n = match err.read(&mut buf).await {
			Ok(0) | Err(_) => break,
			Ok(n) => n,
		};
		for &b in &buf[..n] {
			if b == b'\n' {
				push(&mut line);
			} else if line.len() < STDERR_LINE_MAX {
				line.push(b);
			}
		}
	}
	push(&mut line);
}

/// A connected pair of in-memory streams (tests).
pub fn memory_pair(label: &str) -> (Conn, Conn) {
	let (a, b) = tokio::io::duplex(256 << 10);
	let (ar, aw) = tokio::io::split(a);
	let (br, bw) = tokio::io::split(b);
	let label = format!("memory {label}");
	(
		from_halves(Box::new(ar), Box::new(aw), &label),
		from_halves(Box::new(br), Box::new(bw), &label),
	)
}

/// Wrap any stream halves (an accepted unix socket, stdin/stdout of `link`).
pub fn from_halves(reader: BoxRead, writer: BoxWrite, label: &str) -> Conn {
	Conn {
		reader,
		writer,
		label: label.into(),
		child: None,
		stderr_tail: Default::default(),
	}
}

/// What a connection from `ip` counts against: its address; for IPv6 its /64, which one host can fill.
pub fn source(ip: IpAddr) -> IpAddr {
	match ip.to_canonical() {
		IpAddr::V6(v6) => {
			let s = v6.segments();
			IpAddr::from([s[0], s[1], s[2], s[3], 0, 0, 0, 0])
		}
		v4 => v4,
	}
}

/// Exponential backoff with jitter.
#[derive(Clone, Debug)]
pub struct Backoff {
	min: Duration,
	max: Duration,
	cur: Duration,
}

impl Backoff {
	/// From `min` doubling up to `max`.
	pub fn new(min: Duration, max: Duration) -> Self {
		Self { min, max, cur: min }
	}

	/// The next wait (with up to 25% jitter), then double.
	pub fn next_delay(&mut self) -> Duration {
		let d = self.cur;
		self.cur = (self.cur * 2).min(self.max);
		// The clock's sub-second digits are random enough to spread peers that all lost a link at once.
		let nanos = std::time::SystemTime::now()
			.duration_since(std::time::UNIX_EPOCH)
			.map_or(0, |t| t.subsec_nanos());
		d + d.mul_f64(f64::from(nanos % 1000) / 4000.0)
	}

	/// After a link stayed up: start again from `min`.
	pub fn reset(&mut self) {
		self.cur = self.min;
	}
}

#[cfg(test)]
mod tests {
	use super::*;
	use tokio::io::AsyncWriteExt;

	#[cfg(unix)]
	async fn diagnose(script: &str) -> Option<DialError> {
		let spec = DialSpec::Exec(format!("sh -c {}", shlex::try_quote(script).unwrap()));
		let mut c = dial(&spec, &[("peer", "x")]).await.unwrap();
		let mut sink = Vec::new();
		let _ = c.reader.read_to_end(&mut sink).await;
		c.diagnose().await
	}

	#[cfg(unix)]
	#[tokio::test]
	async fn diagnose_judges_exit_and_stderr() {
		let auth = diagnose(r#"echo "user@host: Permission denied (publickey)." >&2; exit 255"#).await;
		assert!(
			matches!(&auth, Some(DialError::Auth(m)) if m.contains("Permission denied")),
			"{auth:?}"
		);
		let many = diagnose(r#"echo "Received disconnect: Too many authentication failures" >&2; exit 255"#).await;
		assert!(matches!(many, Some(DialError::Auth(_))), "{many:?}");
		let hostkey = diagnose(r#"echo "Host key verification failed." >&2; exit 255"#).await;
		assert!(matches!(hostkey, Some(DialError::Auth(_))), "{hostkey:?}");
		let refused = diagnose(r#"echo "ssh: connect to host h port 22: Connection refused" >&2; exit 255"#).await;
		assert!(matches!(refused, Some(DialError::Unreachable(_))), "{refused:?}");
		let timeout = diagnose(r#"echo "ssh: connect to host h port 22: Connection timed out" >&2; exit 255"#).await;
		assert!(matches!(timeout, Some(DialError::Unreachable(_))), "{timeout:?}");
		let denied_not_ssh = diagnose(r#"echo "Permission denied" >&2; exit 1"#).await;
		assert!(
			matches!(denied_not_ssh, Some(DialError::Other(_))),
			"{denied_not_ssh:?}"
		);
		assert!(diagnose("exit 0").await.is_none());
	}

	#[cfg(unix)]
	#[tokio::test]
	async fn stderr_tail_is_bounded() {
		let mut c = dial(
			&DialSpec::Exec("sh -c 'seq 1 100 >&2; head -c 5000 /dev/zero | tr \"\\0\" x >&2'".into()),
			&[],
		)
		.await
		.unwrap();
		let mut sink = Vec::new();
		let _ = c.reader.read_to_end(&mut sink).await;
		assert!(c.diagnose().await.is_none());
		let t = c.stderr_tail.lock().unwrap().clone();
		assert_eq!(t.len(), STDERR_LINES);
		assert_eq!(t[0], "82");
		assert_eq!(t.last().unwrap().len(), STDERR_LINE_MAX);
	}

	#[cfg(unix)]
	#[tokio::test]
	async fn exec_dial_is_a_stream_and_args_keep_spaces() {
		let Conn {
			mut reader,
			mut writer,
			child: _child,
			..
		} = dial(&DialSpec::Exec("cat".into()), &[]).await.unwrap();
		writer.write_all(b"hello").await.unwrap();
		drop(writer);
		let mut got = Vec::new();
		reader.read_to_end(&mut got).await.unwrap();
		assert_eq!(got, b"hello");

		let mut c = dial(
			&DialSpec::Exec("printf %s {config}".into()),
			&[("config", "/a dir/with spaces")],
		)
		.await
		.unwrap();
		let mut got = String::new();
		c.reader.read_to_string(&mut got).await.unwrap();
		assert_eq!(
			got, "/a dir/with spaces",
			"a filled value is one argument, never re-split by a shell"
		);
	}

	#[tokio::test]
	async fn tcp_and_unix_dial() {
		// Bound but not listening: the port stays ours (no parallel test can take it) and refuses connections.
		let s = tokio::net::TcpSocket::new_v4().unwrap();
		s.bind("127.0.0.1:0".parse().unwrap()).unwrap();
		let addr = s.local_addr().unwrap().to_string();
		let e = dial(&DialSpec::Tcp(addr), &[]).await.err();
		drop(s);
		assert!(matches!(e, Some(DialError::Unreachable(_))), "{e:?}");

		let d = tempfile::tempdir().unwrap();
		let sock = d.path().join("s.sock");
		let e = dial(&DialSpec::Unix(sock.display().to_string()), &[]).await.err();
		assert!(matches!(e, Some(DialError::Unreachable(_))), "{e:?}");
		let mut l = local::Listener::bind(&sock).unwrap();
		// Together: on Windows the client waits for the listener to answer its challenge.
		let spec = DialSpec::Unix(sock.display().to_string());
		let (c, s) = tokio::join!(dial(&spec, &[]), l.accept());
		let (mut c, mut s) = (c.unwrap(), s.unwrap());
		c.writer.write_all(b"x").await.unwrap();
		let mut b = [0u8; 1];
		s.read_exact(&mut b).await.unwrap();
		assert_eq!(&b, b"x");
	}

	#[cfg(windows)]
	#[tokio::test]
	async fn exec_dial_on_windows() {
		let mut c = dial(&DialSpec::Exec("cmd /D /C echo {peer}".into()), &[("peer", "x")])
			.await
			.unwrap();
		let mut got = String::new();
		c.reader.read_to_string(&mut got).await.unwrap();
		assert_eq!(got.trim(), "x");
		assert!(c.diagnose().await.is_none());
		let spec = DialSpec::Exec("cmd /D /C \"echo Permission denied (publickey).1>&2& exit 255\"".into());
		let mut c = dial(&spec, &[]).await.unwrap();
		let _ = c.reader.read_to_end(&mut Vec::new()).await;
		let e = c.diagnose().await;
		assert!(matches!(&e, Some(DialError::Auth(_))), "{e:?}");
	}

	#[tokio::test]
	async fn memory_pair_connects_both_ways() {
		let (mut a, mut b) = memory_pair("a<->b");
		a.writer.write_all(b"ping").await.unwrap();
		let mut buf = [0u8; 4];
		b.reader.read_exact(&mut buf).await.unwrap();
		assert_eq!(&buf, b"ping");
		b.writer.write_all(b"pong").await.unwrap();
		a.reader.read_exact(&mut buf).await.unwrap();
		assert_eq!(&buf, b"pong");
	}

	#[test]
	fn backoff_doubles_with_bounded_jitter() {
		let (min, max) = (Duration::from_secs(2), Duration::from_secs(300));
		let mut b = Backoff::new(min, max);
		let mut base = min;
		for _ in 0..12 {
			let d = b.next_delay();
			assert!(d >= base && d <= base.mul_f64(1.25), "{d:?} vs {base:?}");
			base = (base * 2).min(max);
		}
		b.reset();
		assert!(b.next_delay() <= min.mul_f64(1.25));
	}
}
