//! Working with a team (DESIGN.md, Teams): the TCP listener, invites on the inviter's side, and `join`.
//!
//! The listener takes raw mesh links (handed to the mesh after the per-address rate limit and the cap on
//! unauthenticated connections) and joins, told apart by [`invite::MAGIC`]. An invite is single-use: the first
//! joiner whose code matches becomes a peer in the invite's group with that group's rights, three wrong codes
//! close it, and so does its time running out.

use crate::node::{Node, lock};
use anyhow::{Context, Result, anyhow, bail};
use sc_config::{Config, DialSpec, GroupConfig, Paths, PeerConfig, is_name};
use sc_mesh::invite::{self, Card, Msg, WrongCode};
use sc_proto::PublicKey;
use std::collections::HashMap;
use std::net::{IpAddr, SocketAddr};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, oneshot};
use tracing::{debug, info, warn};

/// The rate limit's window.
const MINUTE: Duration = Duration::from_secs(60);
/// Unauthenticated connections one source may hold at once.
const PENDING_PER_SOURCE: u32 = 4;
/// A connection must show what it is within this long.
const FIRST_BYTES: Duration = Duration::from_secs(3);
/// A joiner must prove the code (its first sealed message) within this long.
const JOIN_HELLO: Duration = Duration::from_secs(10);
/// A whole join exchange.
const JOIN_TIME: Duration = Duration::from_secs(30);
/// Failed attempts (a wrong code, or an exchange that never proved one) that close an invite.
const MAX_FAILURES: u32 = 3;
/// Shortest and longest invite.
const TTL_RANGE: (u64, u64) = (10, 24 * 3600);
/// How long `join` looks for the inviter on the local network.
const FIND_WAIT: Duration = Duration::from_secs(10);

/// How an invite ended: the joiner's name, or why nobody joined.
pub(crate) type Outcome = oneshot::Receiver<Result<String, String>>;

/// An invite waiting for its joiner.
pub(crate) struct OpenInvite {
	code: String,
	group: String,
	failures: u32,
	/// A join exchange is running: one at a time, so parallel guesses cannot outrun the failure count.
	busy: bool,
	done: Option<oneshot::Sender<Result<String, String>>>,
	/// Its mDNS record, withdrawn when it closes.
	mdns: Option<String>,
}

/// New connections per source and the slots for connections still unauthenticated, in all and per source.
pub(crate) struct Gate {
	seen: Mutex<HashMap<IpAddr, (Instant, u32)>>,
	held: Mutex<HashMap<IpAddr, u32>>,
	pending: Arc<Semaphore>,
	per_minute: u32,
}

/// One unauthenticated connection's slot, given back when dropped.
pub(crate) struct Slot {
	_all: OwnedSemaphorePermit,
	gate: Arc<Gate>,
	source: IpAddr,
}

impl Drop for Slot {
	fn drop(&mut self) {
		let mut held = lock(&self.gate.held);
		if let Some(n) = held.get_mut(&self.source) {
			*n -= 1;
			if *n == 0 {
				held.remove(&self.source);
			}
		}
	}
}

/// What a connection from `ip` counts against: its address; for IPv6 its /64, which one host can fill.
fn source(ip: IpAddr) -> IpAddr {
	match ip.to_canonical() {
		IpAddr::V6(v6) => {
			let s = v6.segments();
			IpAddr::from([s[0], s[1], s[2], s[3], 0, 0, 0, 0])
		}
		v4 => v4,
	}
}

impl Gate {
	pub fn new(cfg: &Config) -> Arc<Self> {
		Arc::new(Self {
			seen: Mutex::default(),
			held: Mutex::default(),
			pending: Arc::new(Semaphore::new(cfg.listen.max_pending.max(1) as usize)),
			per_minute: cfg.listen.handshakes_per_minute,
		})
	}

	/// A slot for a new connection from `ip`, or `None` when its source used up its minute or holds
	/// [`PENDING_PER_SOURCE`] unauthenticated connections, or every slot is taken.
	fn admit(self: &Arc<Self>, ip: IpAddr) -> Option<Slot> {
		let source = source(ip);
		{
			let mut seen = lock(&self.seen);
			if seen.len() > 4096 {
				seen.retain(|_, (t, _)| t.elapsed() < MINUTE);
			}
			let w = seen.entry(source).or_insert((Instant::now(), 0));
			if w.0.elapsed() >= MINUTE {
				*w = (Instant::now(), 0);
			}
			if w.1 >= self.per_minute {
				return None;
			}
			w.1 += 1;
		}
		let all = self.pending.clone().try_acquire_owned().ok()?;
		let mut held = lock(&self.held);
		let n = held.entry(source).or_insert(0);
		if *n >= PENDING_PER_SOURCE {
			return None;
		}
		*n += 1;
		Some(Slot {
			_all: all,
			gate: self.clone(),
			source,
		})
	}
}

/// Bind every `[listen] tcp` address.
pub(crate) async fn bind(cfg: &Config) -> Result<Vec<TcpListener>> {
	let mut out = Vec::new();
	for a in &cfg.listen.tcp {
		out.push(
			TcpListener::bind(a.trim())
				.await
				.with_context(|| format!("listening on {a}"))?,
		);
	}
	Ok(out)
}

/// Accept connections on one listener until the daemon stops.
pub(crate) async fn serve(node: Arc<Node>, l: TcpListener, gate: Arc<Gate>) {
	loop {
		let (s, from) = match l.accept().await {
			Ok(x) => x,
			Err(e) => {
				warn!("accepting a TCP connection: {e}");
				tokio::time::sleep(Duration::from_millis(200)).await;
				continue;
			}
		};
		let Some(slot) = gate.admit(from.ip()) else {
			debug!(from = %from, "closed a connection: over the rate limit or too many handshakes at once");
			continue;
		};
		let _ = s.set_nodelay(true);
		let node = node.clone();
		tokio::spawn(async move {
			match tokio::time::timeout(FIRST_BYTES, first_bytes(&s)).await {
				Ok(Some(head)) if head == invite::MAGIC => {
					if let Err(e) = tokio::time::timeout(JOIN_TIME, joiner_in(&node, s, from))
						.await
						.unwrap_or_else(|_| Err(anyhow!("timed out")))
					{
						info!(from = %from, "join refused: {e:#}");
					}
					drop(slot);
				}
				Ok(Some(_)) => {
					let (r, w) = s.into_split();
					let conn = sc_transport::from_halves(Box::new(r), Box::new(w), &format!("tcp {from}"));
					node.mesh.accept_pending(conn, slot);
				}
				_ => debug!(from = %from, "closed a connection that sent nothing"),
			}
		});
	}
}

/// The first four bytes, left in the socket for whoever reads it next.
async fn first_bytes(s: &TcpStream) -> Option<[u8; 4]> {
	let mut head = [0u8; 4];
	loop {
		match s.peek(&mut head).await {
			Ok(0) | Err(_) => return None,
			Ok(4) => return Some(head),
			// Part of it arrived: wait for the rest.
			Ok(_) => tokio::time::sleep(Duration::from_millis(10)).await,
		}
	}
}

/// An invite's one running exchange: clears `busy` when it ends, however it ends, and counts a failed attempt
/// unless the joiner proved the code, so a valid SPAKE2 message followed by silence cannot hold the invite.
struct Busy<'a> {
	node: &'a Node,
	slot: u16,
	proven: bool,
}

impl Drop for Busy<'_> {
	fn drop(&mut self) {
		if let Some(i) = lock(&self.node.invites).get_mut(&self.slot) {
			i.busy = false;
		}
		if !self.proven {
			fail(self.node, self.slot);
		}
	}
}

/// One join on the inviter's side.
async fn joiner_in(node: &Node, s: TcpStream, from: SocketAddr) -> Result<()> {
	let mut busy = None;
	let first = tokio::time::timeout(JOIN_HELLO, async {
		let mut ch = invite::accept(s, |slot| {
			let mut all = lock(&node.invites);
			let i = all.get_mut(&slot).filter(|i| !i.busy)?;
			i.busy = true;
			busy = Some(Busy {
				node,
				slot,
				proven: false,
			});
			Some(i.code.clone())
		})
		.await?;
		let msg = ch.recv().await;
		anyhow::Ok((ch, msg))
	})
	.await;
	let (mut ch, card) = match first {
		Ok(Ok((ch, Ok(Msg::Hello(card))))) => (ch, card),
		Ok(Ok((_, Ok(_)))) => bail!("unexpected message"),
		Ok(Ok((_, Err(e)))) if e.downcast_ref::<WrongCode>().is_some() => bail!("wrong code from {from}"),
		Ok(Ok((_, Err(e)))) | Ok(Err(e)) => return Err(e),
		Err(_) => bail!("no word within {} s", JOIN_HELLO.as_secs()),
	};
	let busy = busy.as_mut().context("no slot")?;
	busy.proven = true;
	let slot = busy.slot;
	let group = lock(&node.invites)
		.get(&slot)
		.map(|i| i.group.clone())
		.context("the invite closed")?;
	let key = match check_joiner(node, &card, &group) {
		Ok(k) => k,
		Err(reason) => {
			ch.send(&Msg::Refused { reason: reason.clone() }).await?;
			bail!("{reason}")
		}
	};
	let mine = Card {
		name: node.me.clone(),
		key: node.key.as_bytes().to_vec(),
		tcp: node.listen.first().map(ToString::to_string),
	};
	ch.send(&Msg::Welcome {
		card: mine,
		group: group.clone(),
	})
	.await?;
	match ch.recv().await? {
		Msg::Confirm => {}
		Msg::Refused { reason } => bail!("the joiner refused: {}", reason.chars().take(200).collect::<String>()),
		_ => bail!("unexpected message"),
	}
	let peer = member(
		&node.paths,
		&group,
		&card.name,
		key,
		card.tcp.as_deref().and_then(|t| dial_addr(t, from.ip())),
	)?;
	if let Err(e) = Config::upsert_peer(&node.paths, &peer).and_then(|()| node.reload()) {
		ch.send(&Msg::Refused {
			reason: "the inviter could not save the peer".into(),
		})
		.await?;
		return Err(e);
	}
	ch.send(&Msg::Done).await?;
	info!(peer = %card.name, group = %group, "joined through an invite");
	close(node, slot, Ok(card.name));
	Ok(())
}

/// A failed attempt: the third closes the invite.
fn fail(node: &Node, slot: u16) {
	let closing = lock(&node.invites).get_mut(&slot).is_some_and(|i| {
		i.failures += 1;
		i.failures >= MAX_FAILURES
	});
	if closing {
		close(
			node,
			slot,
			Err(format!(
				"{MAX_FAILURES} failed attempts (wrong codes or exchanges cut short): the invite is closed"
			)),
		);
	}
}

fn taken(name: &str) -> String {
	format!("the name {name} is already taken here: join again with another name (`join --name NAME` on a new node)")
}

/// Every node a mesh knows (`nodes`), by name and key: config peers, introduced nodes and itself.
fn known(nodes: Vec<sc_proto::api::NodeStatus>) -> Vec<(String, Vec<u8>)> {
	nodes.into_iter().map(|n| (n.info.name, n.info.key)).collect()
}

/// Why `name` with `key` cannot become a peer in `group` here, if it cannot. The name must be new, or already a
/// peer in that same group with that key (a repeated join): never this node, another key, a peer outside the group
/// (whose entry a join would otherwise overwrite), or a node this node knows otherwise (`known`, introduced ones
/// included); nor may the key be known under another name. Names are unique in the whole mesh.
fn clash(cfg: &Config, known: &[(String, Vec<u8>)], name: &str, key: &PublicKey, group: &str) -> Option<String> {
	if !is_name(name) || name.len() > 64 || !is_name(group) {
		return Some("names must be lowercase kebab-case".into());
	}
	let why = match cfg.peer(name) {
		_ if name == cfg.name => Some(taken(name)),
		Some(p) if p.key != *key => Some(taken(name)),
		Some(p) if p.group.as_deref() != Some(group) => Some(format!(
			"{name} is already a peer here outside group {group}: nothing to join (`join --group NAME` names its group)"
		)),
		Some(_) => None,
		None => match known.iter().find(|(n, _)| n == name) {
			Some((_, k)) if k[..] == *key.as_bytes() => Some(format!("{name} is already known here: nothing to join")),
			Some(_) => Some(taken(name)),
			None => None,
		},
	};
	why.or_else(|| {
		let elsewhere = cfg.peer_by_key(key).is_some_and(|p| p.name != name)
			|| known.iter().any(|(n, k)| k[..] == *key.as_bytes() && n != name);
		elsewhere.then(|| "this node already knows that key under another name".into())
	})
}

/// A joiner's key, unless its name or key clashes with this node's config or a node it knows.
fn check_joiner(node: &Node, card: &Card, group: &str) -> Result<PublicKey, String> {
	let key = PublicKey::from_slice(&card.key)
		.ok()
		.filter(|k| !k.is_legacy())
		.ok_or_else(|| "a malformed or protocol 2 key (update shared-compute there)".to_string())?;
	match clash(&node.cfg(), &known(node.mesh.nodes()), &card.name, &key, group) {
		Some(why) => Err(why),
		None => Ok(key),
	}
}

/// A peer entry for `name` in `group`, with the group's rights.
fn member(paths: &Paths, group: &str, name: &str, key: PublicKey, tcp: Option<String>) -> Result<PeerConfig> {
	let g = Config::load(paths)?
		.group(group)
		.cloned()
		.with_context(|| format!("there is no [[group]] {group}"))?;
	Ok(PeerConfig {
		group: Some(group.into()),
		allow: g.allow,
		send: g.send,
		dial: tcp.map(DialSpec::Tcp),
		..PeerConfig::new(name, key)
	})
}

/// Where to dial a listener the joiner announced as `tcp`, its join having come from `ip`: an unspecified host
/// becomes `ip`; any other host only on `ip`'s own network, so a joiner cannot point this node at a machine
/// elsewhere. `None`: this node does not dial; the joiner dials it.
fn dial_addr(tcp: &str, ip: IpAddr) -> Option<String> {
	let a = tcp.parse::<SocketAddr>().ok()?;
	let host = if a.ip().is_unspecified() { ip } else { a.ip() };
	same_net(host, ip).then(|| SocketAddr::new(host, a.port()).to_string())
}

/// Whether `a` and `b` share a /24 (IPv4) or a /64 (IPv6).
fn same_net(a: IpAddr, b: IpAddr) -> bool {
	match (a.to_canonical(), b.to_canonical()) {
		(IpAddr::V4(a), IpAddr::V4(b)) => a.octets()[..3] == b.octets()[..3],
		(IpAddr::V6(a), IpAddr::V6(b)) => a.segments()[..4] == b.segments()[..4],
		_ => false,
	}
}

/// Close an invite and tell whoever waits on it.
fn close(node: &Node, slot: u16, outcome: Result<String, String>) {
	let Some(mut i) = lock(&node.invites).remove(&slot) else {
		return;
	};
	if let Some(done) = i.done.take() {
		let _ = done.send(outcome);
	}
	if let (Some(name), Some(d)) = (i.mdns, node.mdns()) {
		let _ = d.unregister(&name);
	}
}

/// Open an invite into `group` (made with the defaults when missing). Returns its slot, code and outcome.
pub(crate) fn open(node: &Node, group: &str) -> Result<(u16, String, Outcome)> {
	let Some(port) = node.listen.first().map(SocketAddr::port) else {
		bail!("an invite needs a TCP listener: set `[listen] tcp` in config.toml and restart the daemon")
	};
	if !is_name(group) {
		bail!("group name {group:?} must be lowercase kebab-case")
	}
	let new = GroupConfig {
		name: group.into(),
		..Default::default()
	};
	if Config::ensure_group(&node.paths, &new)? {
		node.reload()?;
	}
	let mut all = lock(&node.invites);
	let mut slot = 0;
	for _ in 0..64 {
		let mut b = [0u8; 2];
		getrandom::getrandom(&mut b).map_err(|e| anyhow!("no randomness: {e}"))?;
		let s = 1 + u16::from_be_bytes(b) % 99;
		if !all.contains_key(&s) {
			slot = s;
			break;
		}
	}
	if slot == 0 {
		bail!("too many open invites")
	}
	let code = invite::new_code(slot)?;
	let mdns = node
		.mdns()
		.and_then(|d| crate::mdns::advertise_invite(d, &node.me, slot, port));
	let (tx, rx) = oneshot::channel();
	all.insert(
		slot,
		OpenInvite {
			code: code.clone(),
			group: group.into(),
			failures: 0,
			busy: false,
			done: Some(tx),
			mdns,
		},
	);
	Ok((slot, code, rx))
}

/// Withdraw an invite (its client went away, or it expired).
pub(crate) fn withdraw(node: &Node, slot: u16, why: &str) {
	close(node, slot, Err(why.into()));
}

/// The invite's time, clamped.
pub(crate) fn ttl(ttl_s: u64) -> Duration {
	Duration::from_secs(ttl_s.clamp(TTL_RANGE.0, TTL_RANGE.1))
}

/// What `join` did.
#[derive(Clone, Debug)]
pub struct Joined {
	/// This node's name (new nodes get one now).
	pub node: String,
	/// The inviter, now a peer here.
	pub peer: String,
	/// The group it is in here.
	pub group: String,
	/// The inviter's name for its own group.
	pub suggested: String,
}

/// Join an invite. A machine with no config yet is set up first (named `name`, else after its host name). The
/// inviter is found at `at` (`host:port`) or on the local network, the code is checked by SPAKE2, and each side adds
/// the other as a peer in a group of its own choosing, with that group's rights. Here that is `group` (an existing
/// group only when named here), else a new group named after the inviter; a new group gets the defaults. The
/// inviter's name for its group is only shown. The daemon is not touched: the caller reloads it.
pub async fn join(
	paths: &Paths,
	code: &str,
	at: Option<&str>,
	name: Option<&str>,
	group: Option<&str>,
) -> Result<Joined> {
	let (slot, code) = invite::parse_code(code)?;
	if let Some(g) = group.filter(|g| !is_name(g)) {
		bail!("group name {g:?} must be lowercase kebab-case")
	}
	let cfg = if paths.config_file().exists() {
		let c = Config::load(paths)?;
		if let Some(n) = name.filter(|n| *n != c.name) {
			bail!(
				"this node is already named {}, not {n}: --name names a new node (to rename this one, change `name` in \
				 config.toml and restart the daemon)",
				c.name
			)
		}
		c
	} else {
		sc_config::init(paths, name)?.0
	};
	let id = sc_config::load_or_create_identity(paths, &cfg.name)?;
	let addrs: Vec<String> = match at {
		Some(a) => vec![a.to_string()],
		None => crate::mdns::find_invite(slot, FIND_WAIT)
			.await?
			.iter()
			.map(ToString::to_string)
			.collect(),
	};
	let wait = Duration::from_secs(if addrs.len() == 1 { 15 } else { 3 });
	let (mut conn, mut why) = (None, String::new());
	for a in &addrs {
		match tokio::time::timeout(wait, TcpStream::connect(a)).await {
			Ok(Ok(s)) => {
				conn = Some(s);
				break;
			}
			Ok(Err(e)) => why = format!("{a}: {e}"),
			Err(_) => why = format!("{a}: timed out"),
		}
	}
	let s = conn.ok_or_else(|| anyhow!("cannot reach the inviter ({why})"))?;
	let seen = s.peer_addr()?;
	let card = Card {
		name: cfg.name.clone(),
		key: id.public().as_bytes().to_vec(),
		// A port the system picks is unknown here: then the inviter does not dial this node, it dials the inviter.
		tcp: cfg.listen.tcp.first().filter(|t| !t.ends_with(":0")).cloned(),
	};
	// What this node's running daemon knows (introduced nodes live only there); nothing more when none runs.
	let known = match sc_client::Client::connect(paths, false, Duration::ZERO).await {
		Ok(mut c) => match c.request(&sc_proto::api::ApiRequest::Nodes).await {
			Ok(sc_proto::api::ApiResponse::Nodes { nodes }) => known(nodes),
			_ => bail!("this node's daemon did not list the nodes it knows"),
		},
		Err(_) => Vec::new(),
	};
	let mine = Mine {
		cfg: &cfg,
		known: &known,
		group,
	};
	tokio::time::timeout(JOIN_TIME, joiner_out(paths, mine, s, &code, card, seen))
		.await
		.map_err(|_| anyhow!("the join timed out"))?
}

/// The joiner's side of the choice: its config, the nodes it knows, and the group it named.
struct Mine<'a> {
	cfg: &'a Config,
	known: &'a [(String, Vec<u8>)],
	group: Option<&'a str>,
}

/// A group named after `inviter` that this config does not have yet (`inviter`, `inviter-2`, ...).
fn fresh_group(cfg: &Config, inviter: &str) -> String {
	(1..)
		.map(|i| {
			if i == 1 {
				inviter.to_string()
			} else {
				format!("{inviter}-{i}")
			}
		})
		.find(|g| cfg.group(g).is_none())
		.unwrap_or_default()
}

async fn joiner_out(
	paths: &Paths,
	mine: Mine<'_>,
	s: TcpStream,
	code: &str,
	card: Card,
	seen: SocketAddr,
) -> Result<Joined> {
	let cfg = mine.cfg;
	let mut ch = invite::join(s, code).await?;
	ch.send(&Msg::Hello(card)).await?;
	let (theirs, suggested) = match ch.recv().await {
		Ok(Msg::Welcome { card, group }) => (card, group),
		Ok(Msg::Refused { reason }) => bail!("the inviter refused: {}", reason.chars().take(300).collect::<String>()),
		Ok(_) => bail!("unexpected answer from the inviter"),
		Err(_) => bail!("the code is wrong, or the invite was closed or expired"),
	};
	let key = PublicKey::from_slice(&theirs.key)
		.ok()
		.filter(|k| !k.is_legacy())
		.context("the inviter sent a malformed or protocol 2 key (update shared-compute there)")?;
	// Never the inviter's choice: an existing group only when named here, so unrelated teams never merge.
	let group = match mine.group {
		Some(g) => g.to_string(),
		None if is_name(&theirs.name) => fresh_group(cfg, &theirs.name),
		None => String::new(),
	};
	if let Some(reason) = clash(cfg, mine.known, &theirs.name, &key, &group) {
		let reason = format!("the inviter: {reason}");
		ch.send(&Msg::Refused { reason: reason.clone() }).await?;
		bail!("{reason}")
	}
	ch.send(&Msg::Confirm).await?;
	match ch.recv().await? {
		Msg::Done => {}
		Msg::Refused { reason } => bail!("the inviter refused: {}", reason.chars().take(300).collect::<String>()),
		_ => bail!("unexpected answer from the inviter"),
	}
	let new = GroupConfig {
		name: group.clone(),
		..Default::default()
	};
	Config::ensure_group(paths, &new)?;
	let peer = member(paths, &group, &theirs.name, key, Some(seen.to_string()))?;
	Config::upsert_peer(paths, &peer)?;
	Ok(Joined {
		node: cfg.name.clone(),
		peer: theirs.name,
		group,
		suggested: if is_name(&suggested) { suggested } else { String::new() },
	})
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn dial_addresses() {
		let ip: IpAddr = "192.0.2.7".parse().unwrap_or(IpAddr::from([0, 0, 0, 0]));
		assert_eq!(dial_addr("0.0.0.0:7810", ip).as_deref(), Some("192.0.2.7:7810"));
		assert_eq!(dial_addr("[::]:7810", ip).as_deref(), Some("192.0.2.7:7810"));
		assert_eq!(dial_addr("192.0.2.9:7000", ip).as_deref(), Some("192.0.2.9:7000"));
		assert_eq!(
			dial_addr("10.0.0.2:7000", ip),
			None,
			"never a host off the join's network"
		);
		assert_eq!(dial_addr("127.0.0.1:22", ip), None);
		assert_eq!(dial_addr("nonsense", ip), None);
		let v6: IpAddr = "2001:db8:1:2::7".parse().unwrap_or(ip);
		assert_eq!(
			dial_addr("[2001:db8:1:2::9]:7810", v6).as_deref(),
			Some("[2001:db8:1:2::9]:7810")
		);
		assert_eq!(dial_addr("[2001:db8:1:3::9]:7810", v6), None);
	}

	#[test]
	fn names_and_keys_clash_with_known_nodes_too() {
		let cfg = Config {
			name: "me".into(),
			groups: vec![GroupConfig {
				name: "team".into(),
				..Default::default()
			}],
			..Default::default()
		};
		let (k1, k2) = (
			sc_proto::Identity::generate("x").public(),
			sc_proto::Identity::generate("y").public(),
		);
		let known = vec![("x".to_string(), k1.as_bytes().to_vec())];
		assert!(clash(&cfg, &known, "x", &k2, "team").is_some_and(|w| w.contains("taken")));
		assert!(clash(&cfg, &known, "x", &k1, "team").is_some_and(|w| w.contains("already known")));
		assert!(clash(&cfg, &known, "y", &k1, "team").is_some_and(|w| w.contains("another name")));
		assert!(clash(&cfg, &known, "me", &k2, "team").is_some());
		assert_eq!(clash(&cfg, &known, "y", &k2, "team"), None);
		assert_eq!(fresh_group(&cfg, "x"), "x");
		assert_eq!(
			fresh_group(&cfg, "team"),
			"team-2",
			"never an existing group unless named"
		);
	}

	#[test]
	fn the_gate_limits_each_address_and_pending_handshakes() {
		let mut cfg = Config::default();
		cfg.listen.handshakes_per_minute = 3;
		cfg.listen.max_pending = 2;
		let g = Gate::new(&cfg);
		let (a, b): (IpAddr, IpAddr) = ([10, 0, 0, 1].into(), [10, 0, 0, 2].into());
		let first = g.admit(a);
		let second = g.admit(a);
		assert!(first.is_some() && second.is_some());
		assert!(g.admit(b).is_none(), "both pending slots are taken");
		drop(first);
		assert!(g.admit(a).is_some(), "a slot came free");
		assert!(g.admit(a).is_none(), "a used its minute");
		drop(second);
		assert!(g.admit(b).is_some(), "b has its own minute");
	}
}
