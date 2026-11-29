//! Unix sockets, private from birth.

use std::io;
use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use tokio::net::{UnixListener, UnixStream};

/// An accepted connection.
pub type ServerStream = UnixStream;
/// A connection to a listener.
pub type ClientStream = UnixStream;
/// Read half of an accepted connection.
pub type ServerRead = tokio::net::unix::OwnedReadHalf;
/// Write half of an accepted connection (dropping it shuts the writing side down).
pub type ServerWrite = tokio::net::unix::OwnedWriteHalf;

/// Split a connection into halves.
pub fn split(s: UnixStream) -> (ServerRead, ServerWrite) {
	s.into_split()
}

/// A listening socket.
pub struct Listener(UnixListener);

impl Listener {
	/// Listen at `p` (replacing a socket left there): made under umask 077, never reachable by another user before
	/// a chmod. The umask is the whole process's, so it is put back at once (job children must not inherit it).
	pub fn bind(p: &Path) -> io::Result<Self> {
		let _ = std::fs::remove_file(p);
		let old = rustix::process::umask(rustix::fs::Mode::from_raw_mode(0o077));
		let l = UnixListener::bind(p);
		rustix::process::umask(old);
		let l = l?;
		std::fs::set_permissions(p, std::fs::Permissions::from_mode(0o600))?;
		Ok(Self(l))
	}

	/// The next connection.
	pub async fn accept(&mut self) -> io::Result<ServerStream> {
		Ok(self.0.accept().await?.0)
	}
}

/// Connect to the socket at `p`.
pub async fn connect(p: &Path) -> io::Result<ClientStream> {
	UnixStream::connect(p).await
}
