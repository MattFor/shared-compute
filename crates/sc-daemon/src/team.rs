//! Working with a team (DESIGN.md, Teams): the TCP listeners, invites on the inviter's side, `join`, and what
//! `Groups` reports.
//!
//! A listener takes raw mesh links (handed to the mesh after the per-address rate limit and the cap on
//! unauthenticated connections) and joins, told apart by [`invite::MAGIC`]. An invite admits up to `uses` joiners,
//! one exchange at a time: each whose code matches becomes a peer in the invite's group with that group's rights.
//! Three wrong codes in all close it, and so does its time running out. A joiner tries again when the network fails.

use crate::node::{Node, lock};
use anyhow::{Context, Result, anyhow, bail};
use sc_config::{Config, DialSpec, GroupConfig, Paths, PeerConfig, is_name};
use sc_mesh::invite::{self, Card, Msg, NoInvite, WrongCode};
use sc_proto::PublicKey;
use sc_proto::api::{GroupMember, GroupStatus};
use sc_transport::hub::{self, HubAddr};
use sc_transport::{Backoff, source};
use std::collections::{HashMap, HashSet};
use std::net::{IpAddr, SocketAddr};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc};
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
/// Failed attempts (a wrong code, a refused name or key) that close an invite: each one tests something. With a third
/// word in the code a guess is worth 256 times less, and strangers can try: they must not end the invite so easily.
fn max_failures(words: usize) -> u32 {
	if words >= invite::HUB_WORDS { 20 } else { 3 }
}
/// Exchanges cut short that close an invite: they test no code, so a bad network may cost many, but not for ever.
const MAX_CUTS: u32 = 64;
/// How long an invite that ended still answers the machines it admitted: one that missed `Done` joins again.
const AGAIN: Duration = Duration::from_secs(120);
/// How often `join` sends its `Hello` without a sealed answer before it gives up, however the connection ended: each
/// one lets a machine that poses as the inviter test a guess at the code. An inviter up to 1.0.6 also hangs up on a
/// wrong code without a word, and three of those close its invite; its codes have two words.
fn max_unanswered(words: usize) -> u32 {
	if words >= invite::HUB_WORDS { 20 } else { 2 }
}
/// How long `join` starts new attempts while the network fails, and its first and longest pause between two.
const PATIENCE: Duration = Duration::from_secs(60);
const PAUSE: (Duration, Duration) = (Duration::from_millis(500), Duration::from_secs(5));
/// Shortest and longest invite.
const TTL_RANGE: (u64, u64) = (10, 24 * 3600);
/// How long `join` looks for the inviter on the local network.
const FIND_WAIT: Duration = Duration::from_secs(20);
/// The same when the code names a hub that did not lead to it.
const FIND_WAIT_HUB: Duration = Duration::from_secs(5);
/// Most machines one invite admits.
pub(crate) const MAX_USES: u32 = 32;
/// How often a joiner waiting for its turn looks again.
const TURN_POLL: Duration = Duration::from_millis(50);
/// Joiners that may wait for one invite's turn; more are hung up on at once, which frees their listener slot.
const MAX_WAITING: u32 = 4;
/// How long a joiner that proved the code has to confirm.
const JOIN_CONFIRM: Duration = Duration::from_secs(10);
/// Held while a join checks its name and key again and saves its peer: two invites never save one name or key.
static SAVING: Mutex<()> = Mutex::new(());
/// The one answer to every name or key that cannot join, so a code holder cannot test which names and keys exist.
const REFUSED: &str = "this name or key cannot join here: choose another name (`join CODE --name NAME`)";

/// What happens to an open invite.
#[derive(Debug)]
pub(crate) enum Event {
	/// A machine joined (or joined again, which takes no use); `left` uses remain.
	Joined {
		/// Its node name.
		name: String,
		/// Uses left.
		left: u32,
	},
	/// It closed with uses left, and why.
	Closed(String),
}

/// An open invite's events, ending after its last use or with [`Event::Closed`].
pub(crate) type Events = mpsc::Receiver<Event>;

/// An invite waiting for its joiners.
pub(crate) struct OpenInvite {
	code: String,
	group: String,
	/// Machines that may still join.
	left: u32,
	failures: u32,
	/// How many of those close it.
	max_failures: u32,
	/// Exchanges cut short.
	cuts: u32,
	/// When it ended. For [`AGAIN`] after that it admits nobody new, but a machine it admitted may join again.
	over: Option<Instant>,
	/// A join exchange is running: one at a time, so parallel guesses cannot outrun the failure count.
	busy: bool,
	/// Joiners waiting for their turn.
	waiting: u32,
	/// Room for one event per use and the closing one, so sending never waits.
	events: mpsc::Sender<Event>,
	/// Its mDNS record, withdrawn when it closes.
	mdns: Option<String>,
}

impl OpenInvite {
	/// Whether it still admits new machines.
	pub fn is_open(&self) -> bool {
		self.over.is_none()
	}

	/// Whether it still answers anyone.
	fn answers(&self) -> bool {
		self.over.is_none_or(|t| t.elapsed() < AGAIN)
	}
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

/// A `[listen] tcp` entry `private:PORT` is that port on each private address this machine has now: private IPv4 and
/// ULA, never an unspecified, public, loopback, link-local or CGNAT address.
const PRIVATE: &str = "private:";
/// Where `invite --listen` listens when it names no address.
pub const PRIVATE_LISTEN: &str = "private:7810";
/// How often the listeners and the local network records are compared with the config and this machine's addresses.
const FOLLOW_EVERY: Duration = Duration::from_secs(10);

/// A TCP listener in use. Dropping it closes it; what it accepted goes on.
pub(crate) struct Listening {
	/// Its address as [`targets`] gives it.
	want: String,
	/// Where it is bound.
	pub at: SocketAddr,
	accepting: tokio::task::AbortHandle,
}

impl Drop for Listening {
	fn drop(&mut self) {
		self.accepting.abort();
	}
}

/// This machine's addresses on interfaces that are up, sorted.
fn own_addrs() -> Vec<IpAddr> {
	use if_addrs::IfOperStatus::{Unknown, Up};
	let mut own: Vec<IpAddr> = if_addrs::get_if_addrs()
		.map(|v| {
			v.into_iter()
				.filter(|i| matches!(i.oper_status, Up | Unknown))
				.map(|i| i.ip())
				.collect()
		})
		.unwrap_or_default();
	own.sort_unstable();
	own.dedup();
	own
}

/// The `host:port` addresses `[listen] tcp` means on a machine with the addresses `own`. A `private:PORT` address that
/// a wildcard entry with that port covers is left out.
fn targets(tcp: &[String], own: &[IpAddr]) -> Vec<String> {
	let named = |a: &str| tcp.iter().any(|t| t.trim() == a);
	let mut out: Vec<String> = Vec::new();
	let mut add = |a: String| {
		if !out.contains(&a) {
			out.push(a);
		}
	};
	for a in tcp.iter().map(|a| a.trim()) {
		let Some(port) = a.strip_prefix(PRIVATE) else {
			add(a.into());
			continue;
		};
		for ip in own {
			let (private, at, all) = match ip {
				IpAddr::V4(v4) => (v4.is_private(), format!("{v4}:{port}"), format!("0.0.0.0:{port}")),
				IpAddr::V6(v6) => (
					v6.segments()[0] & 0xfe00 == 0xfc00,
					format!("[{v6}]:{port}"),
					format!("[::]:{port}"),
				),
			};
			if private && !named(&all) {
				add(at);
			}
		}
	}
	out
}

/// Bind every `[listen] tcp` address. One this machine does not have now (it moved to another network) waits until it
/// does ([`follow_network`]).
pub(crate) async fn bind(cfg: &Config) -> Result<Vec<(String, TcpListener)>> {
	let mut out = Vec::new();
	for a in targets(&cfg.listen.tcp, &own_addrs()) {
		match TcpListener::bind(&a).await {
			Ok(l) => out.push((a, l)),
			Err(e) if e.kind() == std::io::ErrorKind::AddrNotAvailable => {
				warn!("not listening on {a}: this machine has no such address now");
			}
			Err(e) => return Err(e).with_context(|| format!("listening on {a}")),
		}
	}
	Ok(out)
}

/// Take links and joins on `l`, bound for `want`, until it is closed or the daemon stops.
pub(crate) fn start(node: &Arc<Node>, want: String, l: TcpListener) {
	let Ok(at) = l.local_addr() else { return };
	info!(addr = %at, "listening for links and joins");
	let accepting = until_shutdown(node, serve(node.clone(), l, node.gate.clone()));
	let mut all = node.listen.write().unwrap_or_else(|e| e.into_inner());
	all.push(Listening { want, at, accepting });
}

/// Close the listeners that the config no longer names or whose address left this machine, and bind the missing ones.
/// `loud`: something changed, so a failure is worth a warning.
async fn relisten(node: &Arc<Node>, own: &[IpAddr], loud: bool) {
	let _one = node.listen_edit.lock().await;
	let want = targets(&node.cfg().listen.tcp, own);
	let here = |ip: IpAddr| own.is_empty() || ip.is_unspecified() || ip.is_loopback() || own.contains(&ip);
	let have: Vec<String> = {
		let mut all = node.listen.write().unwrap_or_else(|e| e.into_inner());
		all.retain(|l| {
			let keep = want.contains(&l.want) && here(l.at.ip());
			if !keep {
				info!(addr = %l.at, "no longer listening");
			}
			keep
		});
		all.iter().map(|l| l.want.clone()).collect()
	};
	for a in want.into_iter().filter(|a| !have.contains(a)) {
		match TcpListener::bind(&a).await {
			Ok(l) => start(node, a, l),
			Err(e) if loud => warn!("not listening on {a}: {e}"),
			Err(_) => {}
		}
	}
}

/// Keep the listeners and what the local network hears of this node in step with the config and with the networks this
/// machine is on, and dial the peers again at once when it moved to another one.
pub(crate) async fn follow_network(node: Arc<Node>) {
	let (mut last, mut lan) = (own_addrs(), crate::mdns::Lan::default());
	let (mut loud, mut place) = (true, None);
	loop {
		let own = own_addrs();
		let moved = own != last;
		relisten(&node, &own, loud || moved).await;
		lan.follow(&node);
		crate::hub::follow(&node, &mut place, moved);
		if moved {
			debug!("this machine's addresses changed: dialing the peers without a link");
			node.mesh.network_changed();
			last = own;
		}
		loud = tokio::time::timeout(FOLLOW_EVERY, node.listen_changed.notified())
			.await
			.is_ok();
	}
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
		tokio::spawn(incoming(node.clone(), s, Some(from), slot));
	}
}

/// Take a link or a join on `s`, holding `slot` while it is unauthenticated. `from`: the other machine's address;
/// `None` when a hub joined the two, as the address is the hub's then.
pub(crate) async fn incoming(node: Arc<Node>, s: TcpStream, from: Option<SocketAddr>, slot: impl Send + 'static) {
	let who = from.map_or_else(|| "the hub".to_string(), |a| a.to_string());
	match tokio::time::timeout(FIRST_BYTES, first_bytes(&s)).await {
		Ok(Some(head)) if head == invite::MAGIC => {
			if let Err(e) = tokio::time::timeout(JOIN_TIME, joiner_in(&node, s, from))
				.await
				.unwrap_or_else(|_| Err(anyhow!("timed out")))
			{
				info!(from = %who, "join refused: {e:#}");
			}
			drop(slot);
		}
		Ok(Some(_)) => {
			let (r, w) = s.into_split();
			let label = from.map_or_else(|| "hub".to_string(), |a| format!("tcp {a}"));
			let conn = sc_transport::from_halves(Box::new(r), Box::new(w), &label);
			node.mesh.accept_pending(conn, slot);
		}
		_ => debug!(from = %who, "closed a connection that sent nothing"),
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

/// What an exchange costs its invite.
#[derive(Clone, Copy, PartialEq)]
enum Cost {
	/// Nothing: the machine joined.
	Free,
	/// One of [`MAX_CUTS`]: it ended early, and nobody learnt whether a code, a name or a key is right.
	Cut,
	/// One of [`max_failures`].
	Guess,
}

/// An invite's one running exchange: clears `busy` when it ends, however it ends, and counts what it cost.
struct Busy<'a> {
	node: &'a Node,
	slot: u16,
	cost: Cost,
}

impl Drop for Busy<'_> {
	fn drop(&mut self) {
		if let Some(i) = lock(&self.node.invites).get_mut(&self.slot) {
			i.busy = false;
		}
		fail(self.node, self.slot, self.cost);
	}
}

/// One joiner waiting for an invite's turn, counted until it gets the turn or gives up.
struct Waiting<'a> {
	invites: &'a Mutex<HashMap<u16, OpenInvite>>,
	slot: u16,
}

impl Drop for Waiting<'_> {
	fn drop(&mut self) {
		if let Some(i) = lock(self.invites).get_mut(&self.slot) {
			i.waiting = i.waiting.saturating_sub(1);
		}
	}
}

/// Wait until invite `slot` runs no other exchange, then take its turn and return its code. Waiting costs no
/// attempt; the caller's time limit bounds it, and at most [`MAX_WAITING`] joiners wait. Fails with [`NoInvite`] once
/// the invite answers nobody, or at once when that many wait already.
async fn turn(invites: &Mutex<HashMap<u16, OpenInvite>>, slot: u16) -> Result<String> {
	let mut waiting = None;
	loop {
		let code = {
			let mut all = lock(invites);
			let i = all.get_mut(&slot).filter(|i| i.answers()).ok_or(NoInvite)?;
			if !i.busy {
				i.busy = true;
				Some(i.code.clone())
			} else {
				if waiting.is_none() {
					if i.waiting >= MAX_WAITING {
						bail!("{MAX_WAITING} joiners wait for invite {slot} already")
					}
					i.waiting += 1;
					waiting = Some(Waiting { invites, slot });
				}
				None
			}
		};
		if let Some(code) = code {
			return Ok(code);
		}
		tokio::time::sleep(TURN_POLL).await;
	}
}

/// One join on the inviter's side. Several joiners of one invite take turns.
async fn joiner_in(node: &Node, mut s: TcpStream, from: Option<SocketAddr>) -> Result<()> {
	let (slot, theirs) = tokio::time::timeout(JOIN_HELLO, invite::opening(&mut s))
		.await
		.map_err(|_| anyhow!("no join message within {} s", JOIN_HELLO.as_secs()))??;
	let code = match turn(&node.invites, slot).await {
		Ok(code) => code,
		Err(e) => {
			// Too many waiting: hung up on without a word, which the joiner takes for a reason to try again.
			if e.is::<NoInvite>() {
				invite::no_invite(&mut s).await?;
			}
			return Err(e);
		}
	};
	let mut busy = Busy {
		node,
		slot,
		cost: Cost::Cut,
	};
	let first = tokio::time::timeout(JOIN_HELLO, async {
		let mut ch = invite::answer(s, slot, &theirs, &code).await?;
		let msg = ch.recv().await;
		anyhow::Ok((ch, msg))
	})
	.await;
	let (mut ch, card) = match first {
		Ok(Ok((ch, Ok(Msg::Hello(card))))) => (ch, card),
		Ok(Ok((_, Ok(_)))) => bail!("unexpected message"),
		Ok(Ok((mut ch, Err(e)))) if e.is::<WrongCode>() => {
			busy.cost = Cost::Guess;
			ch.deny().await?;
			bail!("a wrong code")
		}
		Ok(Ok((_, Err(e)))) | Ok(Err(e)) => return Err(e),
		Err(_) => bail!("no word within {} s", JOIN_HELLO.as_secs()),
	};
	let group = lock(&node.invites)
		.get(&slot)
		.map(|i| i.group.clone())
		.context("the invite closed")?;
	// Its key signed this exchange, so a repeated join is the peer itself, not someone who read its key.
	if card.proven_key(&ch).is_none() {
		busy.cost = Cost::Guess;
		ch.send(&Msg::Refused {
			reason: "the joiner did not prove its key: update shared-compute on both machines".into(),
		})
		.await?;
		bail!("the joiner did not prove its key")
	}
	match check_joiner(node, &card, &group) {
		Err(reason) => {
			busy.cost = Cost::Guess;
			ch.send(&Msg::Refused { reason: REFUSED.into() }).await?;
			bail!("{reason}")
		}
		Ok((_, false)) if !lock(&node.invites).get(&slot).is_some_and(OpenInvite::is_open) => {
			let reason = "the invite is closed".to_string();
			ch.send(&Msg::Refused { reason: reason.clone() }).await?;
			bail!(reason)
		}
		Ok(_) => {}
	}
	let mut mine = node
		.mesh
		.join_card(&ch, node.listening().first().map(ToString::to_string));
	mine.hub = crate::hub::addr(node);
	ch.send(&Msg::Welcome {
		card: mine,
		group: group.clone(),
	})
	.await?;
	let confirm = tokio::time::timeout(JOIN_CONFIRM, ch.recv())
		.await
		.map_err(|_| anyhow!("no confirmation within {} s", JOIN_CONFIRM.as_secs()))??;
	match confirm {
		Msg::Confirm => {}
		Msg::Refused { reason } => return Err(refusal("the joiner", &reason)),
		_ => bail!("unexpected message"),
	}
	// Checked again under the lock, as another invite may have saved this name or key since: what the joiner hears,
	// and why.
	let saved: Result<bool, (&str, String)> = {
		let _saving = lock(&SAVING);
		match check_joiner(node, &card, &group) {
			Err(reason) => Err((REFUSED, reason)),
			Ok((_, true)) => Ok(false),
			Ok(_) if !lock(&node.invites).get(&slot).is_some_and(OpenInvite::is_open) => {
				Err(("the invite closed", "the invite closed during the exchange".into()))
			}
			Ok((key, false)) => {
				let known = known(node.mesh.nodes());
				// config.toml may hold an edit the daemon has not loaded yet: checked again there, under its lock.
				let refuse = |c: &Config| {
					(c.peer(&card.name).is_some())
						.then(|| format!("{} is in config.toml already, not loaded yet", card.name))
						.or_else(|| clash(c, &known, &card.name, &key, &group))
				};
				let own_hub = crate::hub::at(&node.cfg()).and_then(Result::ok);
				let dial = hub_dial(&card, own_hub.as_slice()).or_else(|| {
					let tcp = card.tcp.as_deref()?;
					dial_addr(tcp, from?.ip()).map(DialSpec::Tcp)
				});
				let saving =
					|e: anyhow::Error| ("the inviter could not save the peer", format!("saving the peer: {e:#}"));
				match member(&node.paths, &group, &card.name, key.clone(), dial)
					.and_then(|peer| Config::add_peer_unless(&node.paths, &peer, refuse))
				{
					Ok(Some(why)) => Err((REFUSED, why)),
					Ok(None) => node.reload().map(|()| true).map_err(saving),
					Err(e) => Err(saving(e)),
				}
			}
		}
	};
	let new = match saved {
		Ok(new) => new,
		Err((told, why)) => {
			if told == REFUSED {
				busy.cost = Cost::Guess;
			}
			ch.send(&Msg::Refused { reason: told.into() }).await?;
			bail!("{why}")
		}
	};
	busy.cost = Cost::Free;
	if !new {
		// Its entry stays as the owner left it, rights included.
		joined(node, slot, &card.name, false);
		ch.send(&Msg::Done).await?;
		info!(peer = %card.name, group = %group, "joined again through an invite: nothing changed");
		return Ok(());
	}
	info!(peer = %card.name, group = %group, "joined through an invite");
	// Counted once saved, whether or not `Done` reaches the joiner.
	joined(node, slot, &card.name, true);
	ch.send(&Msg::Done).await?;
	Ok(())
}

/// Count a joiner: a new machine takes a use, a repeated join none. The last use closes the invite.
fn joined(node: &Node, slot: u16, name: &str, new: bool) {
	let left = {
		let mut all = lock(&node.invites);
		let Some(i) = all.get_mut(&slot) else { return };
		if new {
			i.left = i.left.saturating_sub(1);
		}
		let _ = i.events.try_send(Event::Joined {
			name: name.into(),
			left: i.left,
		});
		i.left
	};
	if left == 0 {
		close(node, slot, None);
	}
}

/// Count what an exchange cost its invite, and close it for good at the limit.
fn fail(node: &Node, slot: u16, cost: Cost) {
	let why = match (lock(&node.invites).get_mut(&slot), cost) {
		(Some(i), Cost::Guess) => {
			i.failures += 1;
			(i.failures >= i.max_failures)
				.then(|| format!("{} failed attempts (wrong codes, refused names or keys)", i.failures))
		}
		(Some(i), Cost::Cut) => {
			i.cuts += 1;
			(i.cuts >= MAX_CUTS).then(|| format!("{MAX_CUTS} exchanges cut short"))
		}
		_ => None,
	};
	if let Some(why) = why {
		close(node, slot, Some(format!("{why}: the invite is closed")));
		lock(&node.invites).remove(&slot);
	}
}

/// The other side's refusal, safe to print and log: one line without control or bidi characters.
fn refusal(who: &str, reason: &str) -> anyhow::Error {
	anyhow!("{who} refused: {}", sc_config::text::one_line(reason, 300))
}

fn taken(name: &str) -> String {
	format!("the name {name} is already taken here: join again with another name (`join CODE --name NAME`)")
}

/// Every node a mesh knows (`nodes`), by name and key: config peers, introduced nodes and itself.
fn known(nodes: Vec<sc_proto::api::NodeStatus>) -> Vec<(String, Vec<u8>)> {
	nodes.into_iter().map(|n| (n.info.name, n.info.key)).collect()
}

/// Why `name` with `key` cannot become a peer in `group` here, if it cannot. The name must be new, or already a
/// peer in that same group with that key (a repeated join): never this node, another key, a peer outside the group
/// (whose entry a join would otherwise overwrite), or a node this node knows otherwise (`known`, introduced ones
/// included); nor may the key be known under another name. One key holds a name here, whatever its scope. The
/// reason stays in this node's log: the other side hears [`REFUSED`].
fn clash(cfg: &Config, known: &[(String, Vec<u8>)], name: &str, key: &PublicKey, group: &str) -> Option<String> {
	if !is_name(name) || name.len() > 64 || !is_name(group) {
		return Some("names must be lowercase kebab-case".into());
	}
	if cfg.group(group).is_some_and(|g| g.denies(key)) {
		return Some(format!("that key was kicked from group {group} (its `deny`)"));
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

/// A joiner's key and whether it is already a peer of `group` (a repeated join), unless its name or key clashes
/// with this node's config or a node it knows.
fn check_joiner(node: &Node, card: &Card, group: &str) -> Result<(PublicKey, bool), String> {
	let key = PublicKey::from_slice(&card.key)
		.ok()
		.filter(|k| !k.is_legacy())
		.ok_or_else(|| "a malformed or protocol 2 key (update shared-compute there)".to_string())?;
	let cfg = node.cfg();
	match clash(&cfg, &known(node.mesh.nodes()), &card.name, &key, group) {
		Some(why) => Err(why),
		None => Ok((key, cfg.peer(&card.name).is_some())),
	}
}

/// A peer entry for `name` in `group`, with the group's rights.
fn member(paths: &Paths, group: &str, name: &str, key: PublicKey, dial: Option<DialSpec>) -> Result<PeerConfig> {
	let g = Config::load(paths)?
		.group(group)
		.cloned()
		.with_context(|| format!("there is no [[group]] {group}"))?;
	Ok(PeerConfig {
		group: Some(group.into()),
		allow: g.allow,
		send: g.send,
		dial,
		..PeerConfig::new(name, key)
	})
}

/// The dial through the hub that `card` announces, but only at one of `hubs`: a card must not make this node connect to
/// a machine of its sender's choice.
fn hub_dial(card: &Card, hubs: &[String]) -> Option<DialSpec> {
	let to: HubAddr = card.hub.as_deref()?.parse().ok()?;
	hubs.contains(&to.at).then(|| DialSpec::Hub(to.to_string()))
}

/// Where to dial a listener the joiner announced as `tcp`, its join having come from `ip`: always `ip`, with the
/// announced port, and only when the announced host is unspecified or `ip` itself, so a joiner cannot point this node
/// at another machine. `None`: this node does not dial; the joiner dials it.
fn dial_addr(tcp: &str, ip: IpAddr) -> Option<String> {
	let a = tcp.parse::<SocketAddr>().ok()?;
	(a.ip().is_unspecified() || a.ip().to_canonical() == ip.to_canonical())
		.then(|| SocketAddr::new(ip.to_canonical(), a.port()).to_string())
}

/// End an open invite; with uses left, tell whoever waits on it why. It keeps its place for [`AGAIN`].
fn close(node: &Node, slot: u16, why: Option<String>) {
	let mdns = {
		let mut all = lock(&node.invites);
		let Some(i) = all.get_mut(&slot).filter(|i| i.is_open()) else {
			return;
		};
		i.over = Some(Instant::now());
		if let Some(why) = why {
			let _ = i.events.try_send(Event::Closed(why));
		}
		i.mdns.take()
	};
	if let (Some(name), Some(d)) = (mdns, node.mdns()) {
		let _ = d.unregister(&name);
	}
}

/// Whether invite `slot` still answers anyone.
pub(crate) fn answers(node: &Node, slot: u16) -> bool {
	lock(&node.invites).get(&slot).is_some_and(OpenInvite::answers)
}

/// Open an invite into `group` (made with the defaults when missing) for `uses` machines, under `number` when a hub
/// gave one. Returns its slot, code and events. It goes on the local network only when `advertise` and `[discovery]
/// invite_mdns` both say so.
pub(crate) fn open(
	node: &Node,
	group: &str,
	uses: u32,
	advertise: bool,
	number: Option<u16>,
) -> Result<(u16, String, Events)> {
	if !(1..=MAX_USES).contains(&uses) {
		bail!("an invite admits 1 to {MAX_USES} machines, not {uses}")
	}
	let port = node.listening().first().map(SocketAddr::port);
	if port.is_none() && number.is_none() {
		bail!(
			"this node has no TCP listener for joiners to reach: `shared-compute invite --listen` opens one (on port \
			 7810 of this machine's private addresses unless it names another address). For machines on other \
			 networks: `invite --hub HOST`"
		)
	}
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
	all.retain(|_, i| i.answers());
	// A hub's numbers and the local ones never overlap.
	let mut slot = number.filter(|n| !all.contains_key(n)).unwrap_or(0);
	for _ in 0..64 {
		if number.is_some() {
			break;
		}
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
	let words = if number.is_some() {
		invite::HUB_WORDS
	} else {
		invite::LOCAL_WORDS
	};
	let code = invite::new_code(slot, words)?;
	let mdns = port
		.filter(|_| advertise && node.cfg().discovery.invite_mdns)
		.and_then(|port| crate::mdns::advertise_invite(node.mdns()?, &node.me, slot, port));
	let (tx, rx) = mpsc::channel(uses as usize + 8);
	all.insert(
		slot,
		OpenInvite {
			code: code.clone(),
			group: group.into(),
			left: uses,
			failures: 0,
			max_failures: max_failures(words),
			cuts: 0,
			over: None,
			busy: false,
			waiting: 0,
			events: tx,
			mdns,
		},
	);
	Ok((slot, code, rx))
}

/// Withdraw an invite (its client went away, or it expired); nothing when it is closed already.
pub(crate) fn withdraw(node: &Node, slot: u16, why: &str) {
	close(node, slot, Some(why.into()));
}

/// Listen on `addr` (an address, or `private:PORT`) now and keep it in `[listen] tcp` (`ApiRequest::Listen`): bound
/// first, kept second, so the config never names an address that did not bind.
pub(crate) async fn listen(node: &Arc<Node>, addr: &str) -> Result<()> {
	let addr = addr.trim();
	let private = addr
		.strip_prefix(PRIVATE)
		.is_some_and(|p| p.parse::<u16>().is_ok_and(|p| p > 0));
	if !private && addr.parse::<SocketAddr>().is_err() {
		bail!("{addr:?} is not an address like 0.0.0.0:7810, 192.168.1.20:7810 or {PRIVATE_LISTEN}")
	}
	let mut named = node.cfg().listen.tcp.clone();
	named.push(addr.into());
	let _one = node.listen_edit.lock().await;
	let have = node.listening();
	let (mut new, mut failed) = (Vec::new(), None);
	// A wildcard listener on that port takes them all already.
	let all = |h: &SocketAddr| h.ip().is_unspecified() && addr == format!("{PRIVATE}{}", h.port());
	let mut there = have.iter().any(all);
	for a in targets(&named, &own_addrs()) {
		let Ok(want) = a.parse::<SocketAddr>() else { continue };
		if !private && a != addr {
			continue;
		}
		if have
			.iter()
			.any(|h| *h == want || (want.port() == 0 && h.ip() == want.ip()))
		{
			there = true;
			continue;
		}
		match TcpListener::bind(want).await {
			Ok(l) => new.push(l),
			Err(e) => failed = Some(anyhow!(e).context(format!("listening on {want}"))),
		}
	}
	match failed {
		Some(e) if new.is_empty() && !there => return Err(e),
		Some(e) => warn!("{e:#}"),
		None if new.is_empty() && !there && private => bail!(
			"this machine has no private address (10.x, 172.16-31.x, 192.168.x, fc00::/7) to listen on now: name one \
			 with `invite --listen ADDR`, such as a VPN address (never a public address)"
		),
		None => {}
	}
	if there && !private {
		return Ok(());
	}
	// On an error the listeners drop here: nothing stays open that the config does not name.
	let bound = new
		.iter()
		.map(|l| l.local_addr().map(|a| a.to_string()))
		.collect::<std::io::Result<Vec<_>>>()?;
	let entry = if private {
		addr
	} else {
		bound.first().context("nothing bound")?
	};
	Config::add_listen(&node.paths, entry)?;
	for (l, at) in new.into_iter().zip(&bound) {
		start(node, at.clone(), l);
	}
	node.reload()
}

/// Run `task` until it ends or the daemon stops.
pub(crate) fn until_shutdown(
	node: &Node,
	task: impl std::future::Future<Output = ()> + Send + 'static,
) -> tokio::task::AbortHandle {
	let mut stop = node.shutdown.subscribe();
	tokio::spawn(async move {
		tokio::select! {
			() = task => {}
			_ = stop.wait_for(|s| *s) => {}
		}
	})
	.abort_handle()
}

/// Where a joiner can reach the listeners at `bound`: an unspecified host becomes each of this machine's addresses of
/// its family (private IPv4 first; never loopback or link-local), with the bound port, and nothing when it has none.
pub(crate) fn reachable_at(bound: &[SocketAddr]) -> Vec<String> {
	let own: Vec<IpAddr> = if_addrs::get_if_addrs()
		.map(|v| v.into_iter().map(|i| i.ip()).collect())
		.unwrap_or_default();
	expand(bound, &own)
}

fn expand(bound: &[SocketAddr], own: &[IpAddr]) -> Vec<String> {
	let usable = |ip: &IpAddr| match ip {
		IpAddr::V4(v4) => !(v4.is_loopback() || v4.is_link_local() || v4.is_unspecified() || v4.is_multicast()),
		IpAddr::V6(v6) => !(v6.is_loopback() || v6.is_unicast_link_local() || v6.is_unspecified() || v6.is_multicast()),
	};
	let mut out: Vec<String> = Vec::new();
	for a in bound {
		let mut ips: Vec<IpAddr> = if a.ip().is_unspecified() {
			own.iter()
				.filter(|ip| ip.is_ipv4() == a.is_ipv4() && usable(ip))
				.copied()
				.collect()
		} else {
			vec![a.ip()]
		};
		ips.sort_by_key(|ip| (!matches!(ip, IpAddr::V4(v4) if v4.is_private()), *ip));
		for ip in ips {
			let s = SocketAddr::new(ip, a.port()).to_string();
			if !out.contains(&s) {
				out.push(s);
			}
		}
	}
	out
}

/// Every group with its rights, limits, running jobs and members, as the mesh enforces them now.
pub(crate) fn groups(node: &Node) -> Vec<GroupStatus> {
	let cfg = node.cfg();
	let nodes = node.mesh.nodes();
	let linked: HashSet<String> = node.mesh.links().0.into_iter().map(|l| l.peer).collect();
	cfg.groups
		.iter()
		.map(|g| {
			let mut members: Vec<GroupMember> = nodes
				.iter()
				.filter(|n| n.group.as_deref() == Some(g.name.as_str()) && n.info.name != node.me)
				.map(|n| GroupMember {
					name: n.info.name.clone(),
					introduced_by: n.introduced_by.clone(),
					online: n.online,
					linked: linked.contains(&n.info.name),
					hops: n.hops,
					allow: n.allow.clone(),
					send: n.send.clone(),
				})
				.collect();
			members.sort_by(|a, b| (a.introduced_by.is_some(), &a.name).cmp(&(b.introduced_by.is_some(), &b.name)));
			let (ia, is) = g.introduced_rights(&cfg.policy);
			GroupStatus {
				name: g.name.clone(),
				allow: g.allow.iter().map(ToString::to_string).collect(),
				send: g.send.iter().map(ToString::to_string).collect(),
				sandbox: g.sandbox,
				share_sessions: g.share_sessions,
				introduced_allow: ia.iter().map(ToString::to_string).collect(),
				introduced_send: is.iter().map(ToString::to_string).collect(),
				max_jobs: g.max_jobs,
				cpus_per_job: g.cpus_per_job,
				max_gpus: g.max_gpus,
				max_runtime_s: g.max_runtime_s,
				files_max_mb: g.files_max_mb,
				stash_max_gb: g.stash_max_gb,
				// What max_jobs counts, so `group show` and the limit agree.
				running_jobs: node.executor.group_jobs(&g.name),
				members,
			}
		})
		.collect()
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
	/// The inviter was a peer in that group already: neither side changed anything.
	pub again: bool,
}

/// Join an invite. A machine with no config yet is set up first (named `name`, else after its host name). The
/// inviter is found at `at` (`host:port`), or through the hub in the code and on the local network, in turn. The code is checked by SPAKE2, and each side adds
/// the other as a peer in a group of its own choosing, with that group's rights. Here that is `group` (an existing
/// group only when named here), else a new group named after the inviter; a new group gets the defaults. The
/// inviter's name for its group is only shown. A repeated join (each already a peer of the other's group) changes
/// nothing on either side. While only the network fails it tries again for [`PATIENCE`], and `say` hears why. The
/// daemon is not touched: the caller reloads it.
pub async fn join(
	paths: &Paths,
	code: &str,
	at: Option<&str>,
	name: Option<&str>,
	group: Option<&str>,
	say: &dyn Fn(&str),
) -> Result<Joined> {
	let code = invite::parse_code(code)?;
	if let Some(g) = group.filter(|g| !is_name(g)) {
		bail!("group name {g:?} must be lowercase kebab-case")
	}
	let running = || sc_client::Client::connect(paths, false, Duration::ZERO);
	let cfg = if paths.config_file().exists() {
		let mut c = Config::load(paths)?;
		if let Some(n) = name.filter(|n| *n != c.name) {
			// A first join refused for its name leaves a node nobody knows, which may still take another.
			if !c.peers.is_empty() || running().await.is_ok() {
				bail!(
					"this node is already named {}, not {n}: --name names a new node (to rename this one, change \
					 `name` in config.toml and restart the daemon)",
					c.name
				)
			}
			if !is_name(n) {
				bail!("name {n:?} must be lowercase kebab-case")
			}
			Config::rename(paths, n)?;
			c.name = n.into();
		}
		c
	} else {
		sc_config::init(paths, name)?.0
	};
	let id = sc_config::load_or_create_identity(paths, &cfg.name)?;
	// A port the system picks is unknown here: then the inviter does not dial this node, it dials the inviter.
	let tcp = (cfg.listen.tcp.first().filter(|t| !t.ends_with(":0"))).map(|t| match t.trim().strip_prefix(PRIVATE) {
		// An unspecified host is the address this join comes from.
		Some(port) => format!("0.0.0.0:{port}"),
		None => t.clone(),
	});
	// What this node's running daemon knows (introduced nodes live only there); nothing more when none runs.
	let known = match running().await {
		Ok(mut c) => match c.request(&sc_proto::api::ApiRequest::Nodes).await {
			Ok(sc_proto::api::ApiResponse::Nodes { nodes }) => known(nodes),
			_ => bail!("this node's daemon did not list the nodes it knows"),
		},
		Err(_) => Vec::new(),
	};
	let own_hub = crate::hub::at(&cfg).and_then(Result::ok);
	let mine = Mine {
		cfg: &cfg,
		known: &known,
		group,
		id: &id,
		tcp,
		hub: own_hub.as_ref().map(|at| {
			let (at, id) = (at.clone(), id.hub_key(at).id());
			HubAddr { at, id }.to_string()
		}),
		// `--at` names the way to go.
		hubs: if at.is_some() {
			Vec::new()
		} else {
			own_hub.iter().chain(&code.hub).cloned().collect()
		},
	};
	let (mut addrs, mut unanswered) = (Vec::new(), 0);
	persist(PATIENCE, Backoff::new(PAUSE.0, PAUSE.1), say, async || {
		let through = match (at, &code.hub) {
			(None, Some(h)) => Some(hub::ask(h, hub::To::Number(code.slot)).await),
			_ => None,
		};
		let (s, seen) = match (through, at) {
			(Some(Ok(s)), _) => (s, None),
			(through, at) => {
				let wait = if through.is_some() { FIND_WAIT_HUB } else { FIND_WAIT };
				let direct = async {
					match at {
						Some(a) => addrs = vec![a.to_string()],
						None => match crate::mdns::find_invite(code.slot, wait).await {
							Ok(found) => addrs = found.iter().map(ToString::to_string).collect(),
							Err(e) if addrs.is_empty() => return Err(e),
							Err(_) => {}
						},
					}
					reach(&addrs).await
				};
				match (direct.await, through) {
					(Ok((s, seen)), _) => (s, Some(seen)),
					(Err(_), Some(Err(e))) => {
						return Err(anyhow!("{e}, and the invite is not on the local network").context(Lost));
					}
					(Err(e), _) => return Err(e),
				}
			}
		};
		let exchange = joiner_out(paths, &mine, s, &code.secret, seen, &mut unanswered);
		let done = tokio::time::timeout(JOIN_TIME, exchange)
			.await
			.unwrap_or_else(|_| Err(anyhow!("the join timed out").context(Lost)));
		match done {
			Err(e) if e.is::<Lost>() && unanswered >= max_unanswered(code.words) => {
				bail!(
					"the code is wrong, or the connection broke at the wrong moment: check the code and join again ({e:#})"
				)
			}
			done => done,
		}
	})
	.await
}

/// The joiner's side of the choice: its config, the nodes it knows, and the group it named.
struct Mine<'a> {
	cfg: &'a Config,
	known: &'a [(String, Vec<u8>)],
	group: Option<&'a str>,
	id: &'a sc_proto::Identity,
	/// Its listener, for its card.
	tcp: Option<String>,
	/// Where it waits at its own hub, for its card.
	hub: Option<String>,
	/// The hubs through which it may dial the inviter.
	hubs: Vec<String>,
}

/// The network failed a join, not its code or its names: another attempt may work.
#[derive(Debug, thiserror::Error)]
#[error("no working connection to the inviter")]
struct Lost;

/// `e` as [`Lost`], unless the inviter said what is wrong.
fn lost(e: anyhow::Error) -> anyhow::Error {
	if e.is::<NoInvite>() || e.is::<WrongCode>() {
		return e;
	}
	e.context(Lost)
}

/// Run `attempt` until it works or fails for another reason than [`Lost`], starting no new one after `patience`.
async fn persist<T>(
	patience: Duration,
	mut pause: Backoff,
	say: &dyn Fn(&str),
	mut attempt: impl AsyncFnMut() -> Result<T>,
) -> Result<T> {
	let end = Instant::now() + patience;
	loop {
		let e = match attempt().await {
			Ok(done) => return Ok(done),
			Err(e) => e,
		};
		let wait = pause.next_delay();
		if !e.is::<Lost>() || Instant::now() + wait > end {
			return Err(e);
		}
		say(&format!("{e:#}; trying again"));
		tokio::time::sleep(wait).await;
	}
}

/// A connection to the first of the inviter's addresses that answers.
async fn reach(addrs: &[String]) -> Result<(TcpStream, SocketAddr)> {
	let wait = Duration::from_secs(if addrs.len() == 1 { 15 } else { 3 });
	let mut why = String::new();
	for a in addrs {
		match tokio::time::timeout(wait, TcpStream::connect(a)).await {
			Ok(Ok(s)) => {
				let from = s.peer_addr().map_err(|e| lost(e.into()))?;
				return Ok((s, from));
			}
			Ok(Err(e)) if e.kind() == std::io::ErrorKind::InvalidInput => bail!("{a}: {e}"),
			Ok(Err(e)) => why = format!("{a}: {e}"),
			Err(_) => why = format!("{a}: timed out"),
		}
	}
	Err(anyhow!(why).context(Lost))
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
	mine: &Mine<'_>,
	s: TcpStream,
	code: &str,
	seen: Option<SocketAddr>,
	unanswered: &mut u32,
) -> Result<Joined> {
	let cfg = mine.cfg;
	let mut ch = invite::join(s, code).await.map_err(lost)?;
	// Counted before it leaves: the caller's time limit may end this at any point.
	*unanswered += 1;
	let mut card = Card::signed(mine.id, mine.tcp.clone(), &ch);
	card.hub = mine.hub.clone();
	ch.send(&Msg::Hello(card)).await.map_err(lost)?;
	let answer = match ch.recv().await {
		Err(e) if e.is::<WrongCode>() => bail!("the code is wrong"),
		answer => answer.map_err(lost)?,
	};
	// It could seal this, so it knows the code.
	*unanswered = 0;
	let (theirs, suggested) = match answer {
		Msg::Welcome { card, group } => (card, group),
		Msg::Refused { reason } => return Err(refusal("the inviter", &reason)),
		_ => bail!("unexpected answer from the inviter"),
	};
	let Some(key) = theirs.proven_key(&ch) else {
		ch.send(&Msg::Refused {
			reason: "the inviter did not prove its key: update shared-compute on both machines".into(),
		})
		.await?;
		bail!("the inviter did not prove its key (update shared-compute on both machines)")
	};
	// Never the inviter's choice: an existing group only when named here, or when the inviter is in it already with
	// this key (a repeated join, which changes nothing), so unrelated teams never merge.
	let group = match mine.group {
		Some(g) => g.to_string(),
		None => match cfg
			.peer(&theirs.name)
			.filter(|p| p.key == key)
			.and_then(|p| p.group.clone())
		{
			Some(g) => g,
			None if is_name(&theirs.name) => fresh_group(cfg, &theirs.name),
			None => String::new(),
		},
	};
	if let Some(reason) = clash(cfg, mine.known, &theirs.name, &key, &group) {
		ch.send(&Msg::Refused { reason: REFUSED.into() }).await?;
		bail!("the inviter: {reason}")
	}
	// From here on the inviter may have saved this node already: joining again then changes nothing there.
	ch.send(&Msg::Confirm).await.map_err(lost)?;
	match ch.recv().await.map_err(lost)? {
		Msg::Done => {}
		Msg::Refused { reason } => return Err(refusal("the inviter", &reason)),
		_ => bail!("unexpected answer from the inviter"),
	}
	// A repeated join keeps the entry as it is, as the inviter does.
	let again = cfg.peer(&theirs.name).is_some();
	if !again {
		let new = GroupConfig {
			name: group.clone(),
			..Default::default()
		};
		Config::ensure_group(paths, &new)?;
		// Through the hub it is reachable from every network; at home the two find each other on the local one first.
		let dial = hub_dial(&theirs, &mine.hubs).or_else(|| seen.map(|a| DialSpec::Tcp(a.to_string())));
		let peer = member(paths, &group, &theirs.name, key, dial)?;
		Config::upsert_peer(paths, &peer)?;
	}
	Ok(Joined {
		node: cfg.name.clone(),
		peer: theirs.name,
		group,
		suggested: if is_name(&suggested) { suggested } else { String::new() },
		again,
	})
}

#[cfg(test)]
mod tests {
	use super::*;

	/// F7. While one exchange runs, four joiners wait for their turn and a fifth is turned away at once; the four
	/// then take their turns one by one.
	#[tokio::test]
	async fn at_most_four_joiners_wait_for_an_invite() {
		let (tx, _rx) = mpsc::channel(4);
		let invite = OpenInvite {
			code: "7-a-b".into(),
			group: "team".into(),
			left: 1,
			failures: 0,
			max_failures: 3,
			cuts: 0,
			over: None,
			busy: true,
			waiting: 0,
			events: tx,
			mdns: None,
		};
		let invites: &'static Mutex<HashMap<u16, OpenInvite>> =
			Box::leak(Box::new(Mutex::new(HashMap::from([(7, invite)]))));
		let waiters: Vec<_> = (0..4).map(|_| tokio::spawn(turn(invites, 7))).collect();
		tokio::time::sleep(TURN_POLL * 4).await;
		let fifth = tokio::time::timeout(Duration::from_secs(1), turn(invites, 7)).await;
		assert!(matches!(fifth, Ok(Err(_))), "turned away at once");
		for _ in 0..4 {
			lock(invites).get_mut(&7).unwrap().busy = false;
			tokio::time::timeout(Duration::from_secs(1), async {
				while !lock(invites)[&7].busy {
					tokio::time::sleep(TURN_POLL / 5).await;
				}
			})
			.await
			.unwrap();
		}
		for w in waiters {
			assert_eq!(w.await.unwrap().unwrap(), "7-a-b");
		}
		assert_eq!(lock(invites)[&7].waiting, 0);
	}

	/// A card leads to its sender only through a hub this node uses itself.
	#[test]
	fn a_card_names_no_hub_of_its_own() {
		let to = format!("hub.example.org:7811/{}", "07".repeat(32));
		let card = |hub: &str| Card {
			name: "b".into(),
			key: vec![],
			tcp: None,
			hub: Some(hub.into()),
			sig: vec![],
		};
		let mine = ["hub.example.org:7811".to_string()];
		assert_eq!(hub_dial(&card(&to), &mine), Some(DialSpec::Hub(to.clone())));
		assert_eq!(hub_dial(&card(&to), &[]), None);
		assert_eq!(hub_dial(&card(&to.replace("hub.", "other.")), &mine), None);
		assert_eq!(hub_dial(&card("hub.example.org:7811"), &mine), None, "no id");
	}

	/// Only a lost connection is worth another attempt, and only while the patience lasts.
	#[tokio::test]
	async fn a_join_is_tried_again_only_when_the_network_failed() {
		let ms = Duration::from_millis;
		let run = async |patience, ends: &[fn() -> anyhow::Error]| {
			let mut tried = 0;
			let done = persist(patience, Backoff::new(ms(1), ms(2)), &|_| {}, async || {
				tried += 1;
				ends.get(tried - 1).map_or(Ok(()), |e| Err(e()))
			})
			.await;
			(done.is_ok(), tried)
		};
		let gone = || lost(anyhow!("early eof"));
		assert_eq!(run(ms(60_000), &[gone, gone]).await, (true, 3));
		assert_eq!(run(ms(60_000), &[gone, || lost(NoInvite.into())]).await, (false, 2));
		assert_eq!(run(ms(60_000), &[|| lost(WrongCode.into())]).await, (false, 1));
		assert_eq!(run(ms(60_000), &[|| anyhow!("refused")]).await, (false, 1));
		assert_eq!(run(ms(0), &[gone]).await, (false, 1), "out of patience");
	}

	#[test]
	fn a_refusal_from_the_other_side_carries_no_escapes() {
		let e = refusal("the inviter", "no\x1b]52;c;aGk=\x07 way\u{202e}\nhere");
		assert_eq!(e.to_string(), "the inviter refused: no]52;c;aGk= way here");
	}

	#[test]
	fn dial_addresses() {
		let ip: IpAddr = "192.0.2.7".parse().unwrap_or(IpAddr::from([0, 0, 0, 0]));
		assert_eq!(dial_addr("0.0.0.0:7810", ip).as_deref(), Some("192.0.2.7:7810"));
		assert_eq!(dial_addr("[::]:7810", ip).as_deref(), Some("192.0.2.7:7810"));
		assert_eq!(dial_addr("192.0.2.7:7000", ip).as_deref(), Some("192.0.2.7:7000"));
		assert_eq!(dial_addr("192.0.2.9:7000", ip), None, "never a neighbour");
		assert_eq!(
			dial_addr("10.0.0.2:7000", ip),
			None,
			"never a host off the join's network"
		);
		assert_eq!(dial_addr("127.0.0.1:22", ip), None);
		assert_eq!(dial_addr("nonsense", ip), None);
		let v6: IpAddr = "2001:db8:1:2::7".parse().unwrap_or(ip);
		assert_eq!(
			dial_addr("[2001:db8:1:2::7]:7810", v6).as_deref(),
			Some("[2001:db8:1:2::7]:7810")
		);
		assert_eq!(dial_addr("[2001:db8:1:2::9]:7810", v6), None);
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
		// F9: a key kicked from the group joins it by no invite, under any name.
		let mut kicked = cfg.clone();
		kicked.groups[0].deny = vec![sc_config::key_fp(&k2)];
		assert!(clash(&kicked, &known, "y", &k2, "team").is_some_and(|w| w.contains("kicked")));
		assert_eq!(fresh_group(&cfg, "x"), "x");
		assert_eq!(
			fresh_group(&cfg, "team"),
			"team-2",
			"never an existing group unless named"
		);
	}

	#[test]
	fn join_lines_name_real_addresses() {
		let ip = |s: &str| s.parse::<IpAddr>().unwrap_or(IpAddr::from([0, 0, 0, 0]));
		let sa = |s: &str| s.parse::<SocketAddr>().unwrap_or(SocketAddr::from(([0, 0, 0, 0], 0)));
		let own = [
			ip("127.0.0.1"),
			ip("100.64.0.9"),
			ip("192.168.1.20"),
			ip("169.254.3.4"),
			ip("fe80::1"),
			ip("2001:db8::5"),
			ip("::1"),
		];
		assert_eq!(
			expand(&[sa("0.0.0.0:7810")], &own),
			["192.168.1.20:7810", "100.64.0.9:7810"],
			"private first, never loopback or link-local, never 0.0.0.0"
		);
		assert_eq!(expand(&[sa("[::]:7810")], &own), ["[2001:db8::5]:7810"]);
		assert_eq!(
			expand(&[sa("127.0.0.1:4000"), sa("192.168.1.20:7810")], &own),
			["127.0.0.1:4000", "192.168.1.20:7810"],
			"a bound host is itself"
		);
		assert!(
			expand(&[sa("0.0.0.0:7810")], &[ip("127.0.0.1")]).is_empty(),
			"never 0.0.0.0, even with nothing better"
		);
	}

	#[test]
	fn invite_listens_only_on_private_addresses_by_default() {
		let ip = |s: &str| s.parse::<IpAddr>().unwrap();
		let own = [
			"127.0.0.1",
			"0.0.0.0",
			"192.168.1.20",
			"10.0.0.2",
			"172.16.5.1",
			"100.64.0.9",
			"169.254.1.1",
			"203.0.113.7",
			"::1",
			"fe80::1",
			"2001:db8::5",
			"fd12:3456::7",
			"192.168.1.20",
		]
		.map(ip);
		let on = |tcp: &[&str], own: &[IpAddr]| {
			let tcp: Vec<String> = tcp.iter().map(ToString::to_string).collect();
			targets(&tcp, own)
		};
		assert_eq!(
			on(&[PRIVATE_LISTEN], &own),
			[
				"192.168.1.20:7810",
				"10.0.0.2:7810",
				"172.16.5.1:7810",
				"[fd12:3456::7]:7810",
			]
		);
		assert!(on(&[PRIVATE_LISTEN], &[ip("203.0.113.7")]).is_empty());
		// Named twice it is one listener, and a wildcard on the same port takes the private addresses of its family.
		assert_eq!(
			on(
				&["10.0.0.2:7810", " 100.64.0.9:7810", PRIVATE_LISTEN],
				&[ip("10.0.0.2")]
			),
			["10.0.0.2:7810", "100.64.0.9:7810"]
		);
		assert_eq!(
			on(&[PRIVATE_LISTEN, "0.0.0.0:7810"], &own),
			["[fd12:3456::7]:7810", "0.0.0.0:7810"]
		);
	}

	#[tokio::test]
	async fn a_listen_address_this_machine_lacks_is_skipped_at_start() {
		let mut cfg = Config::default();
		// Documentation addresses: a host may still bind one (`ip_nonlocal_bind`), but none fails the start.
		cfg.listen.tcp = vec!["192.0.2.1:0".into(), "[2001:db8::1]:0".into(), "127.0.0.1:0".into()];
		let bound = bind(&cfg).await.unwrap();
		assert!(bound.iter().any(|(_, l)| l.local_addr().unwrap().ip().is_loopback()));
		cfg.listen.tcp = vec!["nonsense".into()];
		assert!(bind(&cfg).await.is_err(), "other errors still stop the start");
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
