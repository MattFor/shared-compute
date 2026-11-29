//! Network: what kind of link the node's traffic leaves by (ethernet, wifi, cellular, tunnel), whether it is
//! metered, and how a peer address is reached (local, lan, remote, relayed).

use sc_config::Config;
use sc_proto::{NetInfo, PathInfo};
use std::net::{IpAddr, ToSocketAddrs};
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::time::{Duration, Instant};

const LIMIT: Duration = Duration::from_secs(5);

/// Where network facts come from: the system, or fake files and programs in tests.
pub(crate) struct NetEnv {
	/// PATH for `ip`, `nmcli`, `tailscale`.
	pub path: String,
	/// `/sys/class/net`.
	pub sys: PathBuf,
	/// `/proc/net/route`.
	pub route: PathBuf,
}

impl NetEnv {
	fn system(path: String) -> Self {
		Self {
			path,
			sys: "/sys/class/net".into(),
			route: "/proc/net/route".into(),
		}
	}
}

/// How this node is connected: the default route's interface, its kind, and whether it is metered (`[network]
/// metered` overrides the system's view). Behind a tunnel, `metered` comes from the physical link under it.
pub fn net_info(cfg: &Config) -> NetInfo {
	let path = if cfg.env.path.is_empty() {
		std::env::var("PATH").unwrap_or_default()
	} else {
		cfg.env.path.clone()
	};
	net_info_in(cfg, &NetEnv::system(path))
}

/// How `addr` (an IP, `host`, `host:port` or `[v6]:port`) is reached from here: `local`, `lan`, `remote`,
/// `relayed` or `unknown`, the kind of the physical link the traffic leaves by, and whether that link is metered
/// (by the system's view; the caller adds `[network] metered`). `peer_iface_hint` names the local interface when
/// the caller already knows it. Fills `kind`, `via` and `metered` only.
pub async fn classify_path(addr: &str, peer_iface_hint: Option<&str>) -> PathInfo {
	let (addr, hint) = (addr.to_string(), peer_iface_hint.map(String::from));
	let env = NetEnv::system(std::env::var("PATH").unwrap_or_default());
	tokio::task::spawn_blocking(move || classify_in(&addr, hint.as_deref(), &env))
		.await
		.unwrap_or_else(|_| path_info("unknown", "unknown", false))
}

#[allow(clippy::needless_update)] // NetInfo may gain fields
pub(crate) fn net_info_in(cfg: &Config, env: &NetEnv) -> NetInfo {
	let cellular = &cfg.network.cellular_ifaces;
	let kinds: Vec<(String, &'static str)> = default_ifaces(env)
		.into_iter()
		.map(|i| {
			let k = iface_kind(&env.sys, &i, cellular);
			(i, k)
		})
		.collect();
	let forced = cfg.network.metered.as_str();
	let Some((iface, uplink)) = kinds.first() else {
		return NetInfo {
			uplink: "unknown".into(),
			metered: forced == "yes",
			..Default::default()
		};
	};
	// A tunnel rides on a physical link, and that link decides whether data costs money.
	let physical = kinds.iter().find(|(_, k)| *k != "tunnel");
	let metered = match forced {
		"yes" => true,
		"no" => false,
		_ => physical.is_some_and(|(i, k)| iface_metered(env, i, k)),
	};
	NetInfo {
		uplink: uplink.to_string(),
		iface: iface.clone(),
		metered,
		..Default::default()
	}
}

#[allow(clippy::needless_update)] // PathInfo may gain fields
fn path_info(kind: &str, via: &str, metered: bool) -> PathInfo {
	PathInfo {
		kind: kind.into(),
		via: via.into(),
		metered,
		..Default::default()
	}
}

pub(crate) fn classify_in(addr: &str, hint: Option<&str>, env: &NetEnv) -> PathInfo {
	let Some(ip) = parse_ip(addr) else {
		return path_info("unknown", "unknown", false);
	};
	if ip.is_loopback() {
		return path_info("local", "loopback", false);
	}
	let Some(iface) = hint.map(String::from).or_else(|| route_iface(env, ip)) else {
		return path_info("unknown", "unknown", false);
	};
	if iface == "lo" {
		return path_info("local", "loopback", false);
	}
	let kind = iface_kind(&env.sys, &iface, &[]);
	if kind != "tunnel" {
		let reach = if is_private(ip) { "lan" } else { "remote" };
		return path_info(reach, kind, iface_metered(env, &iface, kind));
	}
	let physical = default_ifaces(env)
		.into_iter()
		.map(|i| (iface_kind(&env.sys, &i, &[]), i))
		.find(|(k, _)| *k != "tunnel");
	let (via, metered) = physical.map_or(("unknown", false), |(k, i)| (k, iface_metered(env, &i, k)));
	path_info(tunnel_reach(env, ip).unwrap_or("unknown"), via, metered)
}

/// An IP from `addr`, resolving a host name when needed.
fn parse_ip(addr: &str) -> Option<IpAddr> {
	let a = addr.trim();
	if let Ok(ip) = a.trim_start_matches('[').trim_end_matches(']').parse() {
		return Some(ip);
	}
	if let Ok(sa) = a.parse::<std::net::SocketAddr>() {
		return Some(sa.ip());
	}
	let host = a
		.rsplit_once(':')
		.filter(|(_, p)| p.chars().all(|c| c.is_ascii_digit()))
		.map_or(a, |(h, _)| h);
	(host, 0).to_socket_addrs().ok()?.next().map(|s| s.ip())
}

/// Private, unique-local or link-local: on the same local network when reached over a physical link.
fn is_private(ip: IpAddr) -> bool {
	match ip {
		IpAddr::V4(v) => v.is_private() || v.is_link_local(),
		IpAddr::V6(v) => (v.segments()[0] & 0xfe00) == 0xfc00 || (v.segments()[0] & 0xffc0) == 0xfe80,
	}
}

/// `(iface, destination, mask, metric)` of every route that is up in a `/proc/net/route` table.
fn route_table(text: &str) -> Vec<(String, u32, u32, u32)> {
	let hex = |s: &str| u32::from_str_radix(s, 16).ok();
	text.lines()
		.skip(1)
		.filter_map(|l| {
			let f: Vec<&str> = l.split_whitespace().collect();
			let (dest, flags, metric, mask) = (
				hex(f.get(1)?)?,
				hex(f.get(3)?)?,
				f.get(6)?.parse().ok()?,
				hex(f.get(7)?)?,
			);
			(flags & 1 == 1).then(|| (f[0].to_string(), dest, mask, metric))
		})
		.collect()
}

/// Interfaces with a default route, lowest metric first. With none in the main table (policy routing, as on
/// Android), the interface `ip route get` picks for an outside address.
fn default_ifaces(env: &NetEnv) -> Vec<String> {
	let mut d: Vec<(u32, String)> = route_table(&std::fs::read_to_string(&env.route).unwrap_or_default())
		.into_iter()
		.filter(|(_, dest, mask, _)| *dest == 0 && *mask == 0)
		.map(|(i, _, _, m)| (m, i))
		.collect();
	d.sort();
	let mut out: Vec<String> = Vec::new();
	for (_, i) in d {
		if !out.contains(&i) {
			out.push(i);
		}
	}
	if out.is_empty() {
		// A documentation address (RFC 5737): only the route lookup happens, nothing is sent.
		out.extend(ip_route_get(env, "192.0.2.1"));
	}
	out
}

fn ip_route_get(env: &NetEnv, addr: &str) -> Option<String> {
	let ip = super::which("ip", &env.path)?;
	let out = super::run_sync(&ip, &["-o", "route", "get", addr], &env.path, &[], LIMIT)?;
	let words: Vec<&str> = out.split_whitespace().collect();
	words
		.iter()
		.position(|w| *w == "dev")
		.and_then(|i| words.get(i + 1))
		.map(|d| d.to_string())
}

/// The interface traffic to `ip` leaves by: `ip route get`, else the longest match in `/proc/net/route` (IPv4).
fn route_iface(env: &NetEnv, ip: IpAddr) -> Option<String> {
	ip_route_get(env, &ip.to_string()).or_else(|| {
		let IpAddr::V4(v4) = ip else { return None };
		// The table stores addresses in host (little-endian) byte order.
		let n = u32::from_le_bytes(v4.octets());
		route_table(&std::fs::read_to_string(&env.route).ok()?)
			.into_iter()
			.filter(|(_, dest, mask, _)| n & mask == *dest)
			.max_by_key(|(_, _, mask, metric)| (mask.count_ones(), std::cmp::Reverse(*metric)))
			.map(|(i, ..)| i)
	})
}

/// `ethernet`, `wifi`, `cellular`, `tunnel` or `unknown`, from the interface's sysfs entry under `sys`.
pub(crate) fn iface_kind(sys: &Path, name: &str, cellular: &[String]) -> &'static str {
	let d = sys.join(name);
	let ty = std::fs::read_to_string(d.join("type")).unwrap_or_default();
	if cellular.iter().any(|c| !c.is_empty() && name.starts_with(c.as_str())) {
		"cellular"
	} else if d.join("wireless").exists() || d.join("phy80211").exists() {
		"wifi"
	} else if d.join("tun_flags").exists() || ty.trim() == "65534" {
		"tunnel"
	} else if ["wwan", "rmnet", "usb", "ccmni"].iter().any(|p| name.starts_with(p)) {
		"cellular"
	} else if ty.trim() == "1" {
		"ethernet"
	} else {
		"unknown"
	}
}

/// NetworkManager's view of `iface` when it has one, else whether it is a cellular link.
fn iface_metered(env: &NetEnv, iface: &str, kind: &str) -> bool {
	let answer = super::which("nmcli", &env.path).and_then(|nm| {
		super::run_sync(
			&nm,
			&["-t", "-g", "GENERAL.METERED", "device", "show", iface],
			&env.path,
			&[],
			LIMIT,
		)
	});
	match answer.as_deref().map(str::trim) {
		Some(a) if a.starts_with("yes") => true,
		Some(a) if a.starts_with("no") => false,
		_ => kind == "cellular",
	}
}

/// `tailscale status --json` by binary, kept 30 s.
static TAILSCALE: Mutex<Option<(PathBuf, Instant, serde_json::Value)>> = Mutex::new(None);

/// Over a tunnel: ask Tailscale, when it is installed, how it reaches the peer owning `ip`.
fn tunnel_reach(env: &NetEnv, ip: IpAddr) -> Option<&'static str> {
	let bin = super::which("tailscale", &env.path)?;
	let status = {
		let mut cache = TAILSCALE.lock().unwrap_or_else(|e| e.into_inner());
		match cache.as_ref() {
			Some((b, at, v)) if *b == bin && at.elapsed() < Duration::from_secs(30) => v.clone(),
			_ => {
				let out = super::run_sync(&bin, &["status", "--json"], &env.path, &[], LIMIT)?;
				let v: serde_json::Value = serde_json::from_str(&out).ok()?;
				*cache = Some((bin, Instant::now(), v.clone()));
				v
			}
		}
	};
	tailscale_reach(&status, ip)
}

/// From `tailscale status --json`: through a relay, direct to a private address (`lan`) or a public one.
pub(crate) fn tailscale_reach(status: &serde_json::Value, ip: IpAddr) -> Option<&'static str> {
	let peer = status.get("Peer")?.as_object()?.values().find(|p| {
		p.get("TailscaleIPs").and_then(|a| a.as_array()).is_some_and(|a| {
			a.iter()
				.any(|x| x.as_str().and_then(|s| s.parse::<IpAddr>().ok()) == Some(ip))
		})
	})?;
	let field = |k: &str| peer.get(k).and_then(|v| v.as_str()).unwrap_or("");
	let (relay, cur) = (field("Relay"), field("CurAddr"));
	if cur.is_empty() {
		return (!relay.is_empty()).then_some("relayed");
	}
	let direct = cur.parse::<std::net::SocketAddr>().ok()?.ip();
	Some(if is_private(direct) { "lan" } else { "remote" })
}
