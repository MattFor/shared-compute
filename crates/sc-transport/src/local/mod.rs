//! Local endpoints: the daemon's API and link sockets on this machine. Unix sockets on Unix; named pipes on
//! Windows, where the socket's path holds the pipe's name instead (see `windows.rs`).

#[cfg(unix)]
#[path = "unix.rs"]
mod imp;
#[cfg(windows)]
#[path = "windows.rs"]
mod imp;

pub use imp::{ClientStream, Listener, ServerRead, ServerStream, ServerWrite, connect, split};

#[cfg(test)]
mod tests {
	use super::*;
	use tokio::io::{AsyncReadExt, AsyncWriteExt};

	#[tokio::test]
	async fn bind_accept_connect_and_restart() {
		let d = tempfile::tempdir().unwrap();
		let p = d.path().join("daemon.sock");
		assert_eq!(
			connect(&p).await.err().map(|e| e.kind()),
			Some(std::io::ErrorKind::NotFound)
		);
		let mut l = Listener::bind(&p).unwrap();
		let server = tokio::spawn(async move {
			for _ in 0..2 {
				let s = l.accept().await.unwrap();
				let (mut r, mut w) = split(s);
				let mut b = [0u8; 4];
				r.read_exact(&mut b).await.unwrap();
				w.write_all(&b).await.unwrap();
			}
		});
		for _ in 0..2 {
			let mut c = connect(&p).await.unwrap();
			c.write_all(b"ping").await.unwrap();
			let mut b = [0u8; 4];
			c.read_exact(&mut b).await.unwrap();
			assert_eq!(&b, b"ping");
		}
		server.await.unwrap();
		// A daemon that died left its socket (or pipe name) behind: connecting says nobody is there.
		assert!(connect(&p).await.is_err());
		// The next daemon binds over it.
		let _again = Listener::bind(&p).unwrap();
	}
}
