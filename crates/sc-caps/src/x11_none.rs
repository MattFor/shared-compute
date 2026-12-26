//! No X server on this OS: presence from `x11` is always unknown.

use std::path::Path;

/// Never connected.
pub(crate) struct X11;

impl X11 {
	/// Always `None`.
	pub(crate) fn open(_display: &str, _xauthority: Option<&Path>) -> Option<Self> {
		None
	}

	/// Never called: `open` gives no connection.
	pub(crate) fn query(&mut self) -> Option<Seen> {
		None
	}
}

/// Never made here.
pub(crate) struct Seen {
	pub idle_ms: Option<u64>,
	pub real_input: bool,
	pub focus: Option<String>,
}
