//! Presence: idle time and the focused window from the X server, or idle time from a command; finding the
//! desktop session's variables when the daemon itself has none.

use std::collections::BTreeMap;
use std::path::Path;
use std::time::Duration;
use x11rb::connection::Connection;
use x11rb::protocol::screensaver::ConnectionExt as _;
use x11rb::protocol::xproto::{AtomEnum, ConnectionExt as _};
use x11rb::reexports::x11rb_protocol::{parse_display::parse_display, xauth::Family};
use x11rb::rust_connection::{DefaultStream, RustConnection};

/// The variables `find_desktop_env` copies from a desktop process.
const DESKTOP_VARS: [&str; 5] = [
	"DISPLAY",
	"WAYLAND_DISPLAY",
	"DBUS_SESSION_BUS_ADDRESS",
	"XAUTHORITY",
	"XDG_RUNTIME_DIR",
];

/// The desktop session's `DISPLAY`, `WAYLAND_DISPLAY`, `DBUS_SESSION_BUS_ADDRESS`, `XAUTHORITY` and
/// `XDG_RUNTIME_DIR`, from the oldest process of this user that has `DISPLAY` or `WAYLAND_DISPLAY`; empty when
/// there is none.
pub fn find_desktop_env() -> BTreeMap<String, String> {
	use std::os::unix::fs::MetadataExt;
	let uid = rustix::process::getuid().as_raw();
	let mut pids: Vec<u32> = std::fs::read_dir("/proc")
		.into_iter()
		.flatten()
		.flatten()
		.filter_map(|e| e.file_name().to_str()?.parse().ok())
		.collect();
	pids.sort_unstable();
	pids.into_iter()
		.filter(|p| std::fs::metadata(format!("/proc/{p}")).is_ok_and(|m| m.uid() == uid))
		.find_map(|p| desktop_env_from(&std::fs::read(format!("/proc/{p}/environ")).ok()?))
		.unwrap_or_default()
}

/// The desktop variables in one NUL-separated environment block, when it names a display.
pub(crate) fn desktop_env_from(environ: &[u8]) -> Option<BTreeMap<String, String>> {
	let mut out = BTreeMap::new();
	for entry in environ.split(|b| *b == 0) {
		let Some((k, v)) = std::str::from_utf8(entry).ok().and_then(|e| e.split_once('=')) else {
			continue;
		};
		if DESKTOP_VARS.contains(&k) && !v.is_empty() {
			out.insert(k.to_string(), v.to_string());
		}
	}
	(out.contains_key("DISPLAY") || out.contains_key("WAYLAND_DISPLAY")).then_some(out)
}

/// The focused window is a remote-desktop client (`remote_clients` are lowercase substrings of its class).
pub(crate) fn is_remote_viewer(focus: Option<&str>, remote_clients: &[String]) -> bool {
	focus.is_some_and(|f| {
		remote_clients
			.iter()
			.any(|c| !c.trim().is_empty() && f.contains(&c.trim().to_lowercase()))
	})
}

/// Milliseconds from the first word `idle_command` prints, with a 1 s limit.
pub(crate) fn idle_from_command(cmd: &str, path_env: &str, desktop: &BTreeMap<String, String>) -> Option<u64> {
	if cmd.trim().is_empty() {
		return None;
	}
	let env: Vec<(&str, &str)> = desktop.iter().map(|(k, v)| (k.as_str(), v.as_str())).collect();
	let out = super::run_sync(
		&super::sh(path_env),
		&["-c", cmd],
		path_env,
		&env,
		Duration::from_secs(1),
	)?;
	parse_idle(&out)
}

/// `1234`, `1234.5` or `1234 ms` as whole milliseconds.
pub(crate) fn parse_idle(s: &str) -> Option<u64> {
	let w = s.split_whitespace().next()?;
	w.parse::<u64>().ok().or_else(|| {
		w.parse::<f64>()
			.ok()
			.filter(|f| f.is_finite() && *f >= 0.0)
			.map(|f| f as u64)
	})
}

/// One X connection, kept between calls.
pub(crate) struct X11 {
	conn: RustConnection,
	root: u32,
	active_window: u32,
}

impl X11 {
	/// Connect to `display`, authenticating with a cookie from `xauthority` when it has one for this display.
	pub(crate) fn open(display: &str, xauthority: Option<&Path>) -> Option<Self> {
		let parsed = parse_display(Some(display)).ok()?;
		let screen = usize::from(parsed.screen);
		let (stream, (family, address)) = parsed
			.connect_instruction()
			.find_map(|addr| DefaultStream::connect(&addr).ok())?;
		let (name, data) = xauthority
			.and_then(|f| std::fs::read(f).ok())
			.and_then(|b| xauth_cookie(&b, family, &address, parsed.display))
			.unwrap_or_default();
		let conn = RustConnection::connect_to_stream_with_auth_info(stream, screen, name, data).ok()?;
		let root = conn.setup().roots.get(screen)?.root;
		let active_window = conn.intern_atom(false, b"_NET_ACTIVE_WINDOW").ok()?.reply().ok()?.atom;
		Some(Self {
			conn,
			root,
			active_window,
		})
	}

	/// `(ms since the last input, focused window class)`; `None` when the connection failed.
	pub(crate) fn query(&self) -> Option<(u64, Option<String>)> {
		let idle = self
			.conn
			.screensaver_query_info(self.root)
			.ok()?
			.reply()
			.ok()?
			.ms_since_user_input;
		Some((u64::from(idle), self.focus()))
	}

	fn focus(&self) -> Option<String> {
		let c = &self.conn;
		let reply = c
			.get_property(false, self.root, self.active_window, AtomEnum::WINDOW, 0, 1)
			.ok()?
			.reply()
			.ok()?;
		let win = reply.value32()?.next().filter(|w| *w != 0)?;
		let class = c
			.get_property(false, win, AtomEnum::WM_CLASS, AtomEnum::STRING, 0, 256)
			.ok()?
			.reply()
			.ok()?;
		wm_class(&class.value)
	}
}

/// The class half of `WM_CLASS` (`instance\0class\0`), lowercased.
pub(crate) fn wm_class(v: &[u8]) -> Option<String> {
	let parts: Vec<&[u8]> = v.split(|b| *b == 0).filter(|p| !p.is_empty()).collect();
	let class = parts.get(1).or(parts.first())?;
	Some(String::from_utf8_lossy(class).to_lowercase())
}

/// The `MIT-MAGIC-COOKIE-1` entry of an Xauthority file for this connection, as `(name, data)`.
pub(crate) fn xauth_cookie(file: &[u8], family: Family, address: &[u8], display: u16) -> Option<(Vec<u8>, Vec<u8>)> {
	let code = [(Family::LOCAL, 256), (Family::INTERNET, 0), (Family::INTERNET6, 6)]
		.iter()
		.find(|(f, _)| *f == family)
		.map(|(_, c)| *c);
	let display = display.to_string();
	let mut r = file;
	let u16_at = |r: &mut &[u8]| -> Option<u16> {
		let (h, t) = r.split_at_checked(2)?;
		*r = t;
		Some(u16::from_be_bytes([h[0], h[1]]))
	};
	let field = |r: &mut &[u8], len: u16| -> Option<Vec<u8>> {
		let (h, t) = r.split_at_checked(len.into())?;
		*r = t;
		Some(h.to_vec())
	};
	while !r.is_empty() {
		let fam = u16_at(&mut r)?;
		let len = u16_at(&mut r)?;
		let addr = field(&mut r, len)?;
		let len = u16_at(&mut r)?;
		let number = field(&mut r, len)?;
		let len = u16_at(&mut r)?;
		let name = field(&mut r, len)?;
		let len = u16_at(&mut r)?;
		let data = field(&mut r, len)?;
		let addr_ok = fam == 65535 || (Some(fam) == code && addr == address);
		if addr_ok && (number.is_empty() || number == display.as_bytes()) && name == b"MIT-MAGIC-COOKIE-1" {
			return Some((name, data));
		}
	}
	None
}
