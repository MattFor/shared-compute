//! Local network discovery (DESIGN.md, Discovery): the TCP listener advertised as `_shared-compute._tcp` with the
//! node's name and key fingerprint only, peers (and introduced group members) found that way dialed there first, and
//! open invites advertised by their slot number. mDNS failing to start is logged, never fatal.

use crate::node::Node;
use anyhow::{Context, Result};
use mdns_sd::{ScopedIp, ServiceDaemon, ServiceEvent, ServiceInfo};
use sc_mesh::fingerprint;
use sc_mesh::{LanRecord, MAX_LAN_RECORDS};
use std::collections::{BTreeMap, HashSet};
use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;
use std::time::Duration;
use tracing::{debug, warn};

/// The DNS-SD service type.
pub const SERVICE: &str = "_shared-compute._tcp.local.";

impl Node {
	/// The mDNS daemon, started on first use; `None` when it cannot run here.
	pub fn mdns(&self) -> Option<&ServiceDaemon> {
		self.mdns
			.get_or_init(|| {
				ServiceDaemon::new()
					.inspect_err(|e| warn!("mDNS cannot start: {e}"))
					.ok()
			})
			.as_ref()
	}
}

/// A record's addresses worth dialing, IPv4-mapped ones as IPv4, private IPv4 first. Never loopback (that would be
/// this machine, maybe its own listener on the same port), unspecified or multicast, nor IPv6 link-local (it needs a
/// scope a `host:port` cannot carry).
fn candidates(addrs: &HashSet<ScopedIp>) -> Vec<IpAddr> {
	let mut ips: Vec<IpAddr> = addrs
		.iter()
		.map(|ip| ip.to_ip_addr().to_canonical())
		.filter(|ip| {
			!ip.is_loopback()
				&& !ip.is_unspecified()
				&& !ip.is_multicast()
				&& !matches!(ip, IpAddr::V6(v6) if v6.is_unicast_link_local())
		})
		.collect();
	ips.sort_by_key(|ip| (!ip.is_ipv4(), !matches!(ip, IpAddr::V4(v4) if v4.is_private()), *ip));
	ips.dedup();
	ips
}

/// The address to dial among a record's [`candidates`]: the first, or with `nets` the first on a local network
/// ([`member_ip`]).
fn lan_ip(addrs: &HashSet<ScopedIp>, nets: Option<&[(IpAddr, IpAddr)]>) -> Option<IpAddr> {
	candidates(addrs)
		.into_iter()
		.find(|ip| nets.is_none_or(|n| member_ip(*ip, n)))
}

/// Whether a record of a node that is not a config peer may have this node dial `ip`: a private, shared (CGNAT),
/// IPv4 link-local or unique local address, or one on the network of an interface here (`nets`: address and mask).
/// Its name and fingerprint are public, so anyone on the network could otherwise point this node at any host.
fn member_ip(ip: IpAddr, nets: &[(IpAddr, IpAddr)]) -> bool {
	let local = match ip.to_canonical() {
		IpAddr::V4(v4) => {
			let o = v4.octets();
			v4.is_private() || v4.is_link_local() || (o[0] == 100 && o[1] & 0xc0 == 64)
		}
		IpAddr::V6(v6) => v6.segments()[0] & 0xfe00 == 0xfc00,
	};
	// A mask shorter than /16 (IPv4) or /48 (IPv6) is no local network.
	let on = |(net, mask): &(IpAddr, IpAddr)| match (ip.to_canonical(), net, mask) {
		(IpAddr::V4(a), IpAddr::V4(n), IpAddr::V4(m)) => {
			let m = u32::from(*m);
			m.leading_ones() >= 16 && u32::from(a) & m == u32::from(*n) & m
		}
		(IpAddr::V6(a), IpAddr::V6(n), IpAddr::V6(m)) => {
			let m = u128::from(*m);
			m.leading_ones() >= 48 && u128::from(a) & m == u128::from(*n) & m
		}
		_ => false,
	};
	local || nets.iter().any(on)
}

/// Each interface's address and mask.
fn local_nets() -> Vec<(IpAddr, IpAddr)> {
	if_addrs::get_if_addrs()
		.map(|v| {
			v.into_iter()
				.map(|i| match i.addr {
					if_addrs::IfAddr::V4(a) => (IpAddr::V4(a.ip), IpAddr::V4(a.netmask)),
					if_addrs::IfAddr::V6(a) => (IpAddr::V6(a.ip), IpAddr::V6(a.netmask)),
				})
				.collect()
		})
		.unwrap_or_default()
}

/// The instance name of a record of [`SERVICE`].
fn instance(fullname: &str) -> Option<&str> {
	fullname.strip_suffix(SERVICE)?.strip_suffix('.')
}

/// Whether this node looks for its peers on the local network: every one with `mdns`, else those of a group when it
/// has one.
fn wanted(cfg: &sc_config::Config) -> bool {
	let d = &cfg.discovery;
	d.mdns || (d.group_mdns && cfg.peers.iter().any(|p| p.group.is_some()))
}

/// What this node does on the local network now.
#[derive(Default)]
pub(crate) struct Lan {
	/// The record that advertises it, and the port in it.
	advertised: Option<(String, u16)>,
	browsing: bool,
}

impl Lan {
	/// Advertise the listener and look for peers as the config and the listeners say now.
	pub fn follow(&mut self, node: &Arc<Node>) {
		let on = wanted(&node.cfg());
		// A listener on loopback only is no use to others.
		let port = (node.listening().iter().find(|a| !a.ip().is_loopback()))
			.map(SocketAddr::port)
			.filter(|_| on);
		if self.advertised.as_ref().map(|(_, p)| *p) != port {
			if let (Some((name, _)), Some(d)) = (self.advertised.take(), node.mdns()) {
				let _ = d.unregister(&name);
			}
			self.advertised = port.and_then(|p| Some((advertise(node, p)?, p)));
		}
		if on && !self.browsing {
			self.browsing = true;
			tokio::spawn(crate::crash::again("local network discovery", node.clone(), browse));
		}
	}
}

/// Advertise this node's listener on `port`; returns the record's name.
fn advertise(node: &Node, port: u16) -> Option<String> {
	let fp = fingerprint(&node.key);
	let host = format!("{}.local.", node.me);
	let warned = |e: &mdns_sd::Error| warn!("cannot advertise this node on the local network: {e}");
	let info = ServiceInfo::new(SERVICE, &node.me, &host, "", port, &[("fp", fp.as_str())][..])
		.inspect_err(warned)
		.ok()?
		.enable_addr_auto();
	let name = info.get_fullname().to_string();
	node.mdns()?.register(info).inspect_err(warned).ok()?;
	Some(name)
}

/// Hand every config peer found on the local network (its name and key fingerprint matching its entry) to the mesh as
/// a LAN address, and the records of other nodes to the mesh to match against the group members it knows (now or
/// later).
async fn browse(node: Arc<Node>) {
	let Some(d) = node.mdns() else { return };
	let rx = match d.browse(SERVICE) {
		Ok(rx) => rx,
		Err(e) => return warn!("cannot look for peers on the local network: {e}"),
	};
	let mut found: BTreeMap<String, String> = BTreeMap::new();
	let mut others: BTreeMap<String, LanRecord> = BTreeMap::new();
	while let Ok(ev) = rx.recv_async().await {
		match ev {
			ServiceEvent::ServiceResolved(s) => {
				let Some(name) = instance(&s.fullname).filter(|n| sc_config::is_name(n)) else {
					continue;
				};
				let fp = s.txt_properties.get_property_val_str("fp");
				let cfg = node.cfg();
				if !wanted(&cfg) {
					continue;
				}
				match cfg.peer(name) {
					// The owner's own peers are looked for only with `mdns`.
					Some(p) if p.group.is_none() && !cfg.discovery.mdns => {}
					// A protocol 2 key never matches the v2 key's record; the handshake pins or refuses it.
					Some(p) if p.key.is_legacy() || fp == Some(fingerprint(&p.key).as_str()) => {
						// Anyone can send a record with a peer's public name and fp: a group peer's counts only on a
						// local network, as a member's does. The owner's own peers may be found at any address.
						let nets = p.group.is_some().then(local_nets);
						let Some(ip) = lan_ip(&s.addresses, nets.as_deref()) else {
							continue;
						};
						let addr = SocketAddr::new(ip, s.port).to_string();
						debug!(peer = %name, addr = %addr, "found on the local network");
						found.insert(name.to_string(), addr);
						node.mesh.set_lan_addrs(found.clone());
					}
					Some(_) => {}
					// Anyone on the network can advertise: kept up to a bound, matched by the mesh against keys only, and
					// only at an address on a local network.
					None => {
						let Some(fp) = fp.filter(|_| others.len() < MAX_LAN_RECORDS || others.contains_key(name))
						else {
							continue;
						};
						let Some(ip) = lan_ip(&s.addresses, Some(&local_nets())) else {
							continue;
						};
						let (addr, fp) = (SocketAddr::new(ip, s.port).to_string(), fp.to_string());
						others.insert(name.to_string(), LanRecord { addr, fp });
						node.mesh.set_lan_members(others.clone());
					}
				}
			}
			ServiceEvent::ServiceRemoved(_, fullname) => {
				let Some(name) = instance(&fullname) else { continue };
				if found.remove(name).is_some() {
					node.mesh.set_lan_addrs(found.clone());
				}
				if others.remove(name).is_some() {
					node.mesh.set_lan_members(others.clone());
				}
			}
			_ => continue,
		}
	}
}

/// Advertise open invite `slot` on `port`; returns the record's name, to withdraw it later.
pub(crate) fn advertise_invite(d: &ServiceDaemon, me: &str, slot: u16, port: u16) -> Option<String> {
	let name = format!("{me} invite {slot}");
	let slot = slot.to_string();
	let info = ServiceInfo::new(
		SERVICE,
		&name,
		&format!("{me}.local."),
		"",
		port,
		&[("invite", slot.as_str())][..],
	)
	.inspect_err(|e| warn!("cannot advertise the invite: {e}"))
	.ok()?
	.enable_addr_auto();
	let full = info.get_fullname().to_string();
	d.register(info)
		.inspect_err(|e| warn!("cannot advertise the invite: {e}"))
		.ok()?;
	Some(full)
}

/// The addresses of open invite `slot` on the local network (a machine has several: try each), looked for up to
/// `wait`.
pub async fn find_invite(slot: u16, wait: Duration) -> Result<Vec<SocketAddr>> {
	let d = ServiceDaemon::new().context("mDNS cannot start here: give the inviter's address with --at HOST:PORT")?;
	let rx = d.browse(SERVICE)?;
	let want = slot.to_string();
	let found = tokio::time::timeout(wait, async {
		while let Ok(ev) = rx.recv_async().await {
			if let ServiceEvent::ServiceResolved(s) = ev
				&& s.txt_properties.get_property_val_str("invite") == Some(want.as_str())
				&& !candidates(&s.addresses).is_empty()
			{
				return Some(
					candidates(&s.addresses)
						.into_iter()
						.map(|ip| SocketAddr::new(ip, s.port))
						.collect(),
				);
			}
		}
		None
	})
	.await;
	let _ = d.shutdown();
	found.ok().flatten().with_context(|| {
		format!("no invite {slot} on the local network: give the inviter's address with --at HOST:PORT")
	})
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn names_and_addresses() {
		assert_eq!(instance("laptop._shared-compute._tcp.local."), Some("laptop"));
		assert_eq!(instance("x._http._tcp.local."), None);
		let ip = |s: &str| ScopedIp::from(s.parse::<IpAddr>().unwrap_or(IpAddr::from([0, 0, 0, 0])));
		let set: HashSet<ScopedIp> = ["fe80::1", "100.64.0.9", "127.0.0.1", "2001:db8::5", "192.168.1.9"]
			.into_iter()
			.map(ip)
			.collect();
		let want: Vec<IpAddr> = ["192.168.1.9", "100.64.0.9", "2001:db8::5"]
			.iter()
			.filter_map(|s| s.parse().ok())
			.collect();
		assert_eq!(candidates(&set), want);
		let fp = fingerprint(&sc_proto::Identity::generate("x").public());
		assert_eq!(fp.len(), 16);
	}

	#[test]
	fn records_never_point_at_this_machine_or_nowhere() {
		let set = |v: &[&str]| -> HashSet<ScopedIp> {
			v.iter()
				.map(|s| ScopedIp::from(s.parse::<IpAddr>().unwrap_or(IpAddr::from([1, 1, 1, 1]))))
				.collect()
		};
		let ip = |s: &str| s.parse::<IpAddr>().ok();
		let bad = [
			"0.0.0.0",
			"::",
			"::1",
			"::ffff:127.0.0.1",
			"::ffff:0.0.0.0",
			"224.0.0.251",
			"ff02::fb",
		];
		let mut all = bad.to_vec();
		all.extend(["::ffff:192.168.1.9", "192.168.1.9", "203.0.113.5"]);
		let want: Vec<IpAddr> = ["192.168.1.9", "203.0.113.5"].iter().filter_map(|s| ip(s)).collect();
		assert_eq!(candidates(&set(&all)), want);
		assert_eq!(lan_ip(&set(&bad), None), None);
		// A group peer's record counts only on a local network; the owner's own peer may name any address.
		let public = set(&["203.0.113.5", "::ffff:203.0.113.6"]);
		assert_eq!(lan_ip(&public, Some(&[])), None);
		assert_eq!(lan_ip(&public, None), ip("203.0.113.5"));
		assert_eq!(lan_ip(&set(&all), Some(&[])), ip("192.168.1.9"));
	}

	#[test]
	fn member_records_point_only_at_local_networks() {
		let ip = |s: &str| s.parse::<IpAddr>().unwrap_or(IpAddr::from([0, 0, 0, 0]));
		let nets = [
			(ip("2001:db8:1:2::7"), ip("ffff:ffff:ffff:ffff::")),
			(ip("203.0.113.7"), ip("255.255.255.0")),
			(ip("198.51.100.1"), ip("0.0.0.0")),
		];
		for ok in [
			"192.168.1.9",
			"10.1.2.3",
			"172.16.0.5",
			"100.64.0.9",
			"169.254.3.4",
			"fd7a::5",
			"2001:db8:1:2::9",
		] {
			assert!(member_ip(ip(ok), &nets), "{ok}");
		}
		for no in [
			"8.8.8.8",
			"203.0.114.9",
			"2001:db8:1:3::9",
			"198.51.100.9",
			"100.128.0.1",
		] {
			assert!(!member_ip(ip(no), &nets), "{no}");
		}
		assert!(member_ip(ip("203.0.113.9"), &nets), "on this machine's own network");
	}
}
