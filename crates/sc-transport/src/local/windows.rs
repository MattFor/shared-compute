//! Named pipes. Each listener makes a pipe with a fresh random name and writes that name into the file at the
//! socket's path; clients read it from there. The file lies in the user's own profile folder, so other users
//! cannot learn the name in advance and claim it first (`first_pipe_instance` also refuses a name already taken).
//! Pipes take no connections from other machines. Limit: the default pipe ACL lets other local users open a
//! pipe whose name they learn (by listing `\\.\pipe\`) for reading only; they can send no request, so they get no
//! answer, but each such client holds one pipe instance.

use std::io;
use std::path::Path;
use std::time::{Duration, Instant};
use tokio::net::windows::named_pipe::{ClientOptions, NamedPipeClient, NamedPipeServer, ServerOptions};

/// An accepted connection.
pub type ServerStream = NamedPipeServer;
/// A connection to a listener.
pub type ClientStream = NamedPipeClient;
/// Read half of an accepted connection.
pub type ServerRead = tokio::io::ReadHalf<NamedPipeServer>;
/// Write half of an accepted connection.
pub type ServerWrite = tokio::io::WriteHalf<NamedPipeServer>;

const PREFIX: &str = r"\\.\pipe\shared-compute-";
/// `ERROR_PIPE_BUSY`: every instance is taken; another one is on its way.
const PIPE_BUSY: i32 = 231;

/// Split a connection into halves.
pub fn split<S: tokio::io::AsyncRead + tokio::io::AsyncWrite>(
	s: S,
) -> (tokio::io::ReadHalf<S>, tokio::io::WriteHalf<S>) {
	tokio::io::split(s)
}

/// A listening pipe: one instance waits for the next client at any time.
pub struct Listener {
	name: String,
	next: NamedPipeServer,
}

fn server(name: &str, first: bool) -> io::Result<NamedPipeServer> {
	ServerOptions::new()
		.first_pipe_instance(first)
		.reject_remote_clients(true)
		.create(name)
}

impl Listener {
	/// Make a pipe with a new random name and write the name to `p` (replacing what a stopped listener left).
	pub fn bind(p: &Path) -> io::Result<Self> {
		let mut r = [0u8; 12];
		getrandom::getrandom(&mut r).map_err(|e| io::Error::other(e.to_string()))?;
		let stem = p.file_stem().and_then(|s| s.to_str()).unwrap_or("sock");
		let hex: String = r.iter().map(|b| format!("{b:02x}")).collect();
		let name = format!("{PREFIX}{stem}-{hex}");
		let next = server(&name, true)?;
		let tmp = p.with_extension("tmp");
		std::fs::write(&tmp, &name)?;
		std::fs::rename(&tmp, p)?;
		Ok(Self { name, next })
	}

	/// The next connection. A new instance is listening before the connected one is handed out, so a client
	/// never finds the pipe gone between two connections.
	pub async fn accept(&mut self) -> io::Result<ServerStream> {
		let connected = self.next.connect().await;
		let fresh = server(&self.name, false)?;
		let s = std::mem::replace(&mut self.next, fresh);
		connected.map(|()| s)
	}
}

/// The pipe name a listener wrote at `p` (or `p` itself when it is a shared-compute pipe name).
fn pipe_name(p: &Path) -> io::Result<String> {
	let s = p.to_string_lossy();
	if s.starts_with(PREFIX) {
		return Ok(s.into_owned());
	}
	let name = std::fs::read_to_string(p)?;
	let name = name.trim();
	// Never open anything but a local pipe of ours, whatever the file says.
	if !name.starts_with(PREFIX) || name.contains(['/', '\0']) || name[PREFIX.len()..].contains('\\') {
		return Err(io::Error::new(
			io::ErrorKind::InvalidData,
			format!("{} names no pipe", p.display()),
		));
	}
	Ok(name.to_string())
}

/// Connect to the pipe named at `p`, waiting up to 5 s while every instance is busy.
pub async fn connect(p: &Path) -> io::Result<ClientStream> {
	let name = pipe_name(p)?;
	let deadline = Instant::now() + Duration::from_secs(5);
	loop {
		match ClientOptions::new().open(&name) {
			Err(e) if e.raw_os_error() == Some(PIPE_BUSY) && Instant::now() < deadline => {
				tokio::time::sleep(Duration::from_millis(20)).await
			}
			r => return r,
		}
	}
}
