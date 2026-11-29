//! The signals that stop the daemon: SIGTERM and SIGINT on Unix; Ctrl-C, Ctrl-Break, closing its console and
//! shutdown on Windows.

/// A future that resolves with the name of the first stop signal.
#[cfg(unix)]
pub(crate) fn stopped() -> std::io::Result<impl Future<Output = &'static str>> {
	use tokio::signal::unix::{SignalKind, signal};
	let mut term = signal(SignalKind::terminate())?;
	let mut int = signal(SignalKind::interrupt())?;
	Ok(async move {
		tokio::select! {
			_ = term.recv() => "SIGTERM",
			_ = int.recv() => "SIGINT",
		}
	})
}

/// A future that resolves with the name of the first stop signal.
#[cfg(windows)]
pub(crate) fn stopped() -> std::io::Result<impl Future<Output = &'static str>> {
	use tokio::signal::windows::{ctrl_break, ctrl_c, ctrl_close, ctrl_shutdown};
	let (mut c, mut b, mut close, mut shut) = (ctrl_c()?, ctrl_break()?, ctrl_close()?, ctrl_shutdown()?);
	Ok(async move {
		tokio::select! {
			_ = c.recv() => "Ctrl-C",
			_ = b.recv() => "Ctrl-Break",
			_ = close.recv() => "console closed",
			_ = shut.recv() => "shutdown",
		}
	})
}
