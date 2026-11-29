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
