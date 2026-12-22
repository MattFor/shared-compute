//! Presence: idle time from a command, the remote-desktop check, and reading a desktop session's variables (the
//! X server itself is in `x11`, other OS sources in `sys`).

use std::collections::BTreeMap;
use std::time::Duration;

/// The variables `find_desktop_env` copies from a desktop process.
const DESKTOP_VARS: [&str; 5] = [
	"DISPLAY",
	"WAYLAND_DISPLAY",
	"DBUS_SESSION_BUS_ADDRESS",
	"XAUTHORITY",
	"XDG_RUNTIME_DIR",
];

/// The desktop variables in one NUL-separated environment block, when it names a display.
#[cfg_attr(any(target_os = "macos", windows), allow(dead_code))]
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

/// A D-Bus address that still reaches a bus: some `unix:path=` socket in it takes a connection (a dead bus can
/// leave its socket file behind). Other transports count as reachable.
pub(crate) fn bus_live(addr: &str) -> bool {
	addr.split(';')
		.filter(|a| !a.trim().is_empty())
		.any(|a| match a.strip_prefix("unix:") {
			Some(kvs) => kvs
				.split(',')
				.find_map(|kv| kv.strip_prefix("path="))
				.is_none_or(|p| socket_answers(std::path::Path::new(p))),
			None => true,
		})
}

#[cfg(unix)]
fn socket_answers(p: &std::path::Path) -> bool {
	rustix::net::SocketAddrUnix::new(p).is_ok_and(|a| connect_now(&a).is_ok())
}

/// Connect to a Unix socket without waiting: a server that takes no connections any more has a full queue, and a
/// plain connect waits there without end.
#[cfg(unix)]
pub(crate) fn connect_now(addr: &rustix::net::SocketAddrUnix) -> std::io::Result<std::os::unix::net::UnixStream> {
	use rustix::net::{AddressFamily, SocketType, connect, socket};
	let s = socket(AddressFamily::UNIX, SocketType::STREAM, None)?;
	rustix::io::fcntl_setfd(&s, rustix::io::FdFlags::CLOEXEC)?;
	let s = std::os::unix::net::UnixStream::from(s);
	s.set_nonblocking(true)?;
	connect(&s, addr)?;
	Ok(s)
}

#[cfg(not(unix))]
fn socket_answers(p: &std::path::Path) -> bool {
	p.exists()
}

/// The session bus named in a desktop environment is there (a new login replaces it).
pub(crate) fn has_live_bus(env: &BTreeMap<String, String>) -> bool {
	env.get("DBUS_SESSION_BUS_ADDRESS").is_some_and(|a| bus_live(a))
}

/// The first environment (in process order) on the live session bus that the most of them share, else the first
/// one. A process early in a login (gnome-keyring, dbus-launch) has the display but no bus, a game container names
/// a bus only it can see, and a test session (`dbus-run-session`) has a bus of its own that few processes share.
#[cfg_attr(any(target_os = "macos", windows), allow(dead_code))]
pub(crate) fn pick_desktop(envs: impl Iterator<Item = BTreeMap<String, String>>) -> Option<BTreeMap<String, String>> {
	const BUS: &str = "DBUS_SESSION_BUS_ADDRESS";
	let envs: Vec<_> = envs.collect();
	// Per bus address: how many environments name it, and the first that does.
	let mut buses: BTreeMap<&str, (usize, usize)> = BTreeMap::new();
	for (i, e) in envs.iter().enumerate() {
		if let Some(a) = e.get(BUS) {
			buses.entry(a.as_str()).or_insert((0, i)).0 += 1;
		}
	}
	let mut ranked: Vec<(usize, usize, &str)> = buses.into_iter().map(|(a, (n, i))| (n, i, a)).collect();
	ranked.sort_by(|x, y| y.0.cmp(&x.0).then(x.1.cmp(&y.1)));
	let pick = ranked
		.into_iter()
		.find(|(_, _, a)| bus_live(a))
		.map_or(0, |(_, i, _)| i);
	envs.into_iter().nth(pick)
}

/// The display number in `:N` or `:N.S` (`HOST:N` is a remote display, never a local test server).
#[cfg_attr(any(target_os = "macos", windows), allow(dead_code))]
pub(crate) fn display_number(display: &str) -> Option<&str> {
	let n = display.strip_prefix(':')?;
	let n = n.split_once('.').map_or(n, |(n, _)| n);
	(!n.is_empty() && n.bytes().all(|b| b.is_ascii_digit())).then_some(n)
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
	let shell = sc_config::os::shell(&super::sh(path_env), cmd);
	let out = super::run_sync_cmd(shell, path_env, &env, Duration::from_secs(1))?;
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
