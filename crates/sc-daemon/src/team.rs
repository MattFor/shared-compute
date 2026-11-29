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
/// A connection must show what it is within this long.
const FIRST_BYTES: Duration = Duration::from_secs(5);
/// A whole join exchange.
const JOIN_TIME: Duration = Duration::from_secs(30);
/// Wrong codes that close an invite.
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

/// New connections per source address and the slots for connections still unauthenticated.
pub(crate) struct Gate {
	seen: Mutex<HashMap<IpAddr, (Instant, u32)>>,
	pending: Arc<Semaphore>,
	per_minute: u32,
}

impl Gate {
	pub fn new(cfg: &Config) -> Arc<Self> {
		Arc::new(Self {
			seen: Mutex::default(),
			pending: Arc::new(Semaphore::new(cfg.listen.max_pending.max(1) as usize)),
			per_minute: cfg.listen.handshakes_per_minute,
		})
	}

	/// A slot for a new connection from `ip`, or `None` when that address used up its minute or every slot is taken.
	fn admit(&self, ip: IpAddr) -> Option<OwnedSemaphorePermit> {
		{
			let mut seen = lock(&self.seen);
			if seen.len() > 4096 {
				seen.retain(|_, (t, _)| t.elapsed() < MINUTE);
			}
			let w = seen.entry(ip).or_insert((Instant::now(), 0));
			if w.0.elapsed() >= MINUTE {
				*w = (Instant::now(), 0);
			}
			if w.1 >= self.per_minute {
				return None;
			}
			w.1 += 1;
		}
		self.pending.clone().try_acquire_owned().ok()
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

/// Clears an invite's `busy` when its exchange ends, however it ends.
struct Busy<'a>(&'a Node, u16);

impl Drop for Busy<'_> {
	fn drop(&mut self) {
		if let Some(i) = lock(&self.0.invites).get_mut(&self.1) {
			i.busy = false;
		}
	}
}

/// One join on the inviter's side.
async fn joiner_in(node: &Node, s: TcpStream, from: SocketAddr) -> Result<()> {
	let mut taken = None;
	let ch = invite::accept(s, |slot| {
		let mut all = lock(&node.invites);
		let i = all.get_mut(&slot).filter(|i| !i.busy)?;
		i.busy = true;
		taken = Some(slot);
		Some(i.code.clone())
	})
	.await;
	let _busy = taken.map(|slot| Busy(node, slot));
	let (mut ch, slot) = (ch?, taken.context("no slot")?);
	let card = match ch.recv().await {
		Ok(Msg::Hello(card)) => card,
		Ok(_) => bail!("unexpected message"),
		Err(e) if e.downcast_ref::<WrongCode>().is_some() => {
			fail(node, slot);
			bail!("wrong code from {from}")
		}
		Err(e) => return Err(e),
	};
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
		key: node.key.0,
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

/// A wrong code: the third closes the invite.
fn fail(node: &Node, slot: u16) {
	let closing = lock(&node.invites).get_mut(&slot).is_some_and(|i| {
		i.failures += 1;
		i.failures >= MAX_FAILURES
	});
	if closing {
		close(
			node,
			slot,
			Err(format!("{MAX_FAILURES} wrong codes: the invite is closed")),
		);
	}
}

fn taken(name: &str) -> String {
	format!("the name {name} is already taken here: join again with another name (`join --name NAME` on a new node)")
}

/// Why `name` with `key` cannot become a peer in `group` here, if it cannot. The name must be new, or already a
/// peer in that same group with that key (a repeated join): never this node, another key, or a peer outside the
/// group, whose entry a join would otherwise overwrite.
fn clash(cfg: &Config, name: &str, key: &PublicKey, group: &str) -> Option<String> {
	if !is_name(name) || name.len() > 64 || !is_name(group) {
		return Some("names must be lowercase kebab-case".into());
	}
	match cfg.peer(name) {
		_ if name == cfg.name => Some(taken(name)),
		Some(p) if p.key != *key => Some(taken(name)),
		Some(p) if p.group.as_deref() != Some(group) => Some(format!(
			"{name} is already a peer here outside group {group}: nothing to join"
		)),
		_ if cfg.peer_by_key(key).is_some_and(|p| p.name != name) => {
			Some("this node already knows that key under another name".into())
		}
		_ => None,
	}
}

/// A joiner's key, unless its name clashes with this node's config or with a node it knows: names are unique in
/// the whole mesh.
fn check_joiner(node: &Node, card: &Card, group: &str) -> Result<PublicKey, String> {
	let key = PublicKey::from_slice(&card.key).map_err(|_| "a malformed key".to_string())?;
	let cfg = node.cfg();
	if let Some(why) = clash(&cfg, &card.name, &key, group) {
		return Err(why);
	}
	let known = node.mesh.nodes().into_iter().find(|n| n.info.name == card.name);
	match known.filter(|_| cfg.peer(&card.name).is_none()) {
		Some(n) if n.info.key == key.0 => Err(format!("{} is already known here: nothing to join", card.name)),
		Some(_) => Err(taken(&card.name)),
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

/// Where to dial a listener announced as `tcp`, seen from `ip`: an unspecified host becomes `ip`.
fn dial_addr(tcp: &str, ip: IpAddr) -> Option<String> {
	match tcp.parse::<SocketAddr>() {
		Ok(a) if a.ip().is_unspecified() => Some(SocketAddr::new(ip, a.port()).to_string()),
		Ok(a) => Some(a.to_string()),
		Err(_) => None,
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
	/// The group it is in.
	pub group: String,
}

/// Join an invite. A machine with no config yet is set up first (named `name`, else after its host name). The
/// inviter is found at `at` (`host:port`) or on the local network, the code is checked by SPAKE2, and each side adds
/// the other as a peer in the group with the group's rights (a group this node lacks is made with the defaults).
/// The daemon is not touched: the caller reloads it.
pub async fn join(paths: &Paths, code: &str, at: Option<&str>, name: Option<&str>) -> Result<Joined> {
	let (slot, code) = invite::parse_code(code)?;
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
		key: id.public().0,
		// A port the system picks is unknown here: then the inviter does not dial this node, it dials the inviter.
		tcp: cfg.listen.tcp.first().filter(|t| !t.ends_with(":0")).cloned(),
	};
	tokio::time::timeout(JOIN_TIME, joiner_out(paths, &cfg, s, &code, card, seen))
		.await
		.map_err(|_| anyhow!("the join timed out"))?
}

async fn joiner_out(
	paths: &Paths,
	cfg: &Config,
	s: TcpStream,
	code: &str,
	card: Card,
	seen: SocketAddr,
) -> Result<Joined> {
	let mut ch = invite::join(s, code).await?;
	ch.send(&Msg::Hello(card)).await?;
	let (theirs, group) = match ch.recv().await {
		Ok(Msg::Welcome { card, group }) => (card, group),
		Ok(Msg::Refused { reason }) => bail!("the inviter refused: {}", reason.chars().take(300).collect::<String>()),
		Ok(_) => bail!("unexpected answer from the inviter"),
		Err(_) => bail!("the code is wrong, or the invite was closed or expired"),
	};
	let key = PublicKey::from_slice(&theirs.key).context("the inviter sent a malformed key")?;
	if let Some(reason) = clash(cfg, &theirs.name, &key, &group) {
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
		assert_eq!(dial_addr("10.0.0.2:7000", ip).as_deref(), Some("10.0.0.2:7000"));
		assert_eq!(dial_addr("nonsense", ip), None);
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
