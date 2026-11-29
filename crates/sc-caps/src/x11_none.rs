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
	pub(crate) fn query(&self) -> Option<(u64, Option<String>)> {
		None
	}
}
