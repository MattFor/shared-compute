//! Named pipes. Each listener makes a pipe with a fresh random name and writes that name, with a random secret, into
//! the file at the socket's path, which lies in the user's own profile folder, so other users can read neither; it
//! holds a shared lock on that file while it listens. A client goes on only while that lock is held (a daemon that
//! died leaves the file behind, and another local user could have made a pipe of its old name since), sends a random
//! challenge, and sends nothing more unless the pipe answers with a hash of the secret and that challenge. Pipes
//! take no connections from other machines, and `first_pipe_instance` refuses a name already taken. Limit: the
//! default pipe ACL lets other local users open a pipe whose name they learn (by listing `\\.\pipe\`) for reading
//! only; they can send no challenge, so they get no answer, and their instance is dropped after 5 s.

use sha2::{Digest, Sha256};
use std::io;
use std::path::Path;
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::windows::named_pipe::{ClientOptions, NamedPipeClient, NamedPipeServer, ServerOptions};
use tokio::task::JoinSet;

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
/// How long either side waits for the other's half of the challenge.
const PROOF_WAIT: Duration = Duration::from_secs(5);

/// Split a connection into halves.
pub fn split<S: tokio::io::AsyncRead + tokio::io::AsyncWrite>(
	s: S,
) -> (tokio::io::ReadHalf<S>, tokio::io::WriteHalf<S>) {
	tokio::io::split(s)
}

/// A listening pipe: one instance waits for the next client at any time.
pub struct Listener {
	name: String,
	secret: [u8; 32],
	next: NamedPipeServer,
	/// The name file, share-locked while this listens.
	_held: std::fs::File,
	/// Connected clients that have not sent their challenge yet.
	proving: JoinSet<io::Result<NamedPipeServer>>,
}

fn server(name: &str, first: bool) -> io::Result<NamedPipeServer> {
	ServerOptions::new()
		.first_pipe_instance(first)
		.reject_remote_clients(true)
		.create(name)
}

fn random<const N: usize>() -> io::Result<[u8; N]> {
	let mut r = [0u8; N];
	getrandom::getrandom(&mut r).map_err(|e| io::Error::other(e.to_string()))?;
	Ok(r)
}

fn hex(b: &[u8]) -> String {
	b.iter().map(|b| format!("{b:02x}")).collect()
}

/// What the listener answers to `challenge`.
fn proof(secret: &[u8; 32], challenge: &[u8; 32]) -> [u8; 32] {
	Sha256::new()
		.chain_update(b"shared-compute pipe v1")
		.chain_update(secret)
		.chain_update(challenge)
		.finalize()
		.into()
}

impl Listener {
	/// Make a pipe with a new random name and write the name and a new secret to `p` (replacing what a stopped
	/// listener left), held share-locked until this listener is dropped.
	pub fn bind(p: &Path) -> io::Result<Self> {
		let stem = p.file_stem().and_then(|s| s.to_str()).unwrap_or("sock");
		let name = format!("{PREFIX}{stem}-{}", hex(&random::<12>()?));
		let secret = random::<32>()?;
		let next = server(&name, true)?;
		let tmp = p.with_extension("tmp");
		std::fs::write(&tmp, format!("{name}\n{}\n", hex(&secret)))?;
		std::fs::rename(&tmp, p)?;
		let held = std::fs::File::open(p)?;
		// Blocking: a client checking the file holds its exclusive lock only for a moment.
		held.lock_shared()?;
		Ok(Self {
			name,
			secret,
			next,
			_held: held,
			proving: JoinSet::new(),
		})
	}

	/// The next connection whose client sent its challenge and got the answer. A new instance is listening before
	/// a connected one is handed on, so a client never finds the pipe gone between two connections; clients that
	/// stay silent wait apart and never hold up the others.
	pub async fn accept(&mut self) -> io::Result<ServerStream> {
		loop {
			tokio::select! {
				r = self.next.connect() => {
					let fresh = server(&self.name, false)?;
					let s = std::mem::replace(&mut self.next, fresh);
					r?;
					self.proving.spawn(answer(s, self.secret));
				}
				Some(done) = self.proving.join_next() => {
					if let Ok(Ok(s)) = done {
						return Ok(s);
					}
				}
			}
		}
	}
}

/// Read a client's challenge and answer it.
async fn answer(mut s: NamedPipeServer, secret: [u8; 32]) -> io::Result<NamedPipeServer> {
	let mut challenge = [0u8; 32];
	tokio::time::timeout(PROOF_WAIT, s.read_exact(&mut challenge))
		.await
		.map_err(|_| io::Error::from(io::ErrorKind::TimedOut))??;
	s.write_all(&proof(&secret, &challenge)).await?;
	Ok(s)
}

fn invalid(p: &Path, what: &str) -> io::Error {
	io::Error::new(io::ErrorKind::InvalidData, format!("{} {what}", p.display()))
}

/// The pipe name and secret a listener wrote at `p`, while that listener still holds the file.
fn pipe_of(p: &Path) -> io::Result<(String, [u8; 32])> {
	let f = std::fs::File::open(p)?;
	let text = io::read_to_string(&f)?;
	// A free lock means nobody listens: the file is a dead listener's, and its pipe name anyone's to take.
	match f.try_lock() {
		Ok(()) => {
			let _ = f.unlock();
			return Err(io::Error::new(
				io::ErrorKind::NotFound,
				format!("{}: no daemon is listening", p.display()),
			));
		}
		Err(std::fs::TryLockError::WouldBlock) => {}
		Err(std::fs::TryLockError::Error(e)) => return Err(e),
	}
	let mut lines = text.lines();
	let (name, secret) = (lines.next().unwrap_or("").trim(), lines.next().unwrap_or("").trim());
	// Never open anything but a local pipe of ours, whatever the file says.
	if !name.starts_with(PREFIX) || name.contains(['/', '\0']) || name[PREFIX.len()..].contains('\\') {
		return Err(invalid(p, "names no pipe"));
	}
	let mut key = [0u8; 32];
	if secret.len() != 64 || !secret.is_ascii() {
		return Err(invalid(p, "holds no secret"));
	}
	for (i, k) in key.iter_mut().enumerate() {
		*k = u8::from_str_radix(&secret[2 * i..2 * i + 2], 16).map_err(|_| invalid(p, "holds no secret"))?;
	}
	Ok((name.to_string(), key))
}

/// Connect to the pipe named at `p`, waiting up to 5 s while every instance is busy, and make sure it is the
/// listener's before anything else is sent.
pub async fn connect(p: &Path) -> io::Result<ClientStream> {
	let (name, secret) = pipe_of(p)?;
	let deadline = Instant::now() + Duration::from_secs(5);
	let mut c = loop {
		match ClientOptions::new().open(&name) {
			Err(e) if e.raw_os_error() == Some(PIPE_BUSY) && Instant::now() < deadline => {
				tokio::time::sleep(Duration::from_millis(20)).await
			}
			r => break r?,
		}
	};
	let challenge = random::<32>()?;
	c.write_all(&challenge).await?;
	let mut got = [0u8; 32];
	tokio::time::timeout(PROOF_WAIT, c.read_exact(&mut got))
		.await
		.map_err(|_| io::Error::from(io::ErrorKind::TimedOut))??;
	if got != proof(&secret, &challenge) {
		return Err(io::Error::new(
			io::ErrorKind::PermissionDenied,
			format!("{name} is not the daemon's pipe (another user may have taken its name)"),
		));
	}
	Ok(c)
}

#[cfg(test)]
mod tests {
	use super::*;

	#[tokio::test]
	async fn a_pipe_squatting_a_dead_listeners_name_hears_nothing() {
		let d = tempfile::tempdir().unwrap();
		let p = d.path().join("daemon.sock");
		// A listener dies without removing its file; someone makes a pipe under the name it held.
		let name = Listener::bind(&p).unwrap().name;
		let mut squat = ServerOptions::new().first_pipe_instance(true).create(&name).unwrap();
		let heard = tokio::spawn(async move {
			squat.connect().await.unwrap();
			let mut b = vec![0u8; 256];
			let n = squat.read(&mut b).await.unwrap_or(0);
			let _ = squat.write_all(&[0u8; 32]).await;
			let _ = squat.read(&mut [0u8; 1]).await;
			b.truncate(n);
			b
		});
		let e = connect(&p).await.unwrap_err();
		assert_eq!(e.kind(), io::ErrorKind::NotFound, "nobody holds the file: {e}");
		// Even with the file held (which another user cannot do), the squatter cannot answer the challenge.
		let f = std::fs::File::open(&p).unwrap();
		f.try_lock_shared().unwrap();
		let e = connect(&p).await.unwrap_err();
		assert_eq!(e.kind(), io::ErrorKind::PermissionDenied, "{e}");
		assert_eq!(
			heard.await.unwrap().len(),
			32,
			"it heard the random challenge and nothing else"
		);
	}
}
