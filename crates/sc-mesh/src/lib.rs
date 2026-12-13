//! The mesh: links (dialed and accepted), the handshake, the routing table, unicast forwarding, flooding,
//! gossip (`NodeInfo` on change, `Heartbeat` every interval), origin custody with end-to-end acks, and trust.
//!
//! The daemon feeds it this node's `NodeInfo` and receives what is addressed to this node as [`Delivery`]s.

use anyhow::{Result, anyhow, bail};
use sc_config::{ALL_GRANTS, Config, DialSpec, Grant, Paths, Permission};
use sc_proto::api::{LinkStatus, NodeStatus};
use sc_proto::codec::{from_cbor, to_cbor};
use sc_proto::crypto::{NOISE_PARAMS, NOISE_PROLOGUE, PREKEY_MAX_AGE_MS, Sealed, noise_bind_message};
use sc_proto::pq;
use sc_proto::sign::{decode, open};
use sc_proto::{
	Dest, E2eAck, Envelope, Frame, Heartbeat, Hello, Identity, LinkHello, MAX_AGE_MS, MAX_FRAME, MAX_SKEW_MS, MAX_TTL,
	MsgId, NetInfo, NodeInfo, PROTO, PathInfo, PreKey, Presence, PublicKey, SOFTWARE, Signed, kind, now_ms,
};
use sc_store::{OutboxRecord, Store};
use sc_transport::{Backoff, BoxRead, BoxWrite, Conn, DialError};
use snow::StatelessTransportState;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::sync::{Notify, mpsc, watch};
use tracing::{debug, info, warn};

/// Most frames waiting on one link.
pub const QUEUE_FRAMES: usize = 256;
/// Most bytes waiting on one link.
pub const QUEUE_BYTES: usize = 16 << 20;
/// Control frames may overrun the queue limits up to this; a link that cannot drain that much is closed.
const QUEUE_HARD_BYTES: usize = 4 * QUEUE_BYTES;
const PING_EVERY: Duration = Duration::from_secs(15);
const SILENCE_MS: u64 = 45_000;
const HANDSHAKE: Duration = Duration::from_secs(20);
/// The same for a connection from a listener open to the network: nobody known holds it yet.
const PENDING_HANDSHAKE: Duration = Duration::from_secs(10);
const INFO_EVERY: Duration = Duration::from_secs(600);
/// Most bytes (CBOR) of a `NodeInfo` this node takes or sends: what one frame carries. An honest node at the
/// introduction caps (256 names, about 2.7 KB each) needs about 710 KB, so a lower cap would refuse it.
const MAX_NODE_INFO: usize = sc_proto::FRAME_ROOM;
/// Gossip older than this is ignored: it is only kept in memory, and a fresher copy is always on its way.
const GOSSIP_MAX_AGE_MS: u64 = 30 * 60 * 1000;
const BACKOFF_MIN: Duration = Duration::from_secs(2);
/// The longest wait before a redial. A peer that restarts a few times in a row is back within this time.
const BACKOFF_MAX: Duration = Duration::from_secs(60);
/// A link that lasted this long resets the dial backoff.
const STABLE: Duration = Duration::from_secs(30);
const COMPACT_EVERY: Duration = Duration::from_secs(3600);
/// Bodies at least this big are compressed and sealed off the async threads.
const BLOCKING_SEAL: usize = 64 << 10;
/// The rate assumed for a metered or relayed path: the slowest compression tier.
const SLOW_PATH_BPS: f64 = 256e3;
/// A first hop with a longer round trip is far: see [`plan_rate`].
const FAR_RTT_MS: u32 = 80;
/// The rate assumed for a far path not yet measured: the 4-40 MB/s tier.
const FAR_PATH_BPS: f64 = 40e6;
/// Room the envelope, seal and frame around a unicast body take (plus the two node names): the composite
/// signature and KEM ciphertext are 6.4 KB.
const SEAL_MARGIN: usize = 8 << 10;
/// A node an introducer stops listing stays known this long: a restarted introducer may gossip before it knows
/// its peers again.
const INTRO_GRACE_MS: u64 = 10 * 60 * 1000;
/// Most introductions read back from disk at start.
const MAX_SAVED_INTROS: usize = 4096;
/// Names one group member may introduce here, the first it lists: each costs memory, a chat budget and a link.
const MAX_INTROS_MEMBER: usize = 32;
/// Names all members of one group may introduce here together.
const MAX_INTROS_GROUP: usize = 128;
/// Names one of the owner's own introducers may introduce here.
const MAX_INTROS_OWNER: usize = 256;
/// A LAN address that failed is skipped this long (the configured dial is used meanwhile).
const LAN_RETRY: Duration = Duration::from_secs(300);
/// Most mDNS records of nodes that are not config peers kept for matching against introduced group members.
pub const MAX_LAN_RECORDS: usize = 1024;
/// Most introduced group members dialed at a LAN address at once: their names and keys come from group peers.
const MAX_MEMBER_DIALS: usize = 64;
const ALL: [Permission; 5] = [
	Permission::Message,
	Permission::Jobs,
	Permission::Introduce,
	Permission::Store,
	Permission::Tunnel,
];

/// An envelope addressed to this node (or broadcast), already verified, deduplicated and permitted.
#[derive(Clone, Debug)]
pub struct Delivery {
	/// Envelope id.
	pub id: MsgId,
	/// Origin node.
	pub from: String,
	/// Body kind.
	pub kind: u16,
	/// Body bytes (CBOR).
	pub body: Vec<u8>,
	/// What the origin may do here (from config or introduction).
	pub allow: Vec<sc_config::Permission>,
	/// The origin's `[[peer]]` entry or its `[[group]]` has `sandbox = true`: its jobs run sandboxed.
	pub sandbox: bool,
	/// The origin's group as this node sees it (its peer entry's, or its introducer's): the group whose limits
	/// apply to what it asks here. `None` outside groups.
	pub group: Option<String>,
}

/// Something the daemon may want to react to.
#[derive(Clone, Debug)]
pub enum MeshEvent {
	/// Traffic for this node. `E2eAck`s for this node's outbox are handled inside the mesh and not delivered.
	Delivery(Delivery),
	/// A node became reachable.
	NodeUp(String),
	/// A node stopped being reachable.
	NodeDown(String),
	/// A config peer's protocol 2 key gave way to its v2 key in `config.toml` (its old key signed the new one):
	/// reload the config.
	KeyPinned(String),
}

/// Handle to the running mesh (cheap to clone).
#[derive(Clone)]
pub struct Mesh {
	inner: Arc<Inner>,
}

struct Inner {
	me: String,
	key: PublicKey,
	identity: Arc<Identity>,
	paths: Paths,
	store: Arc<Store>,
	events: mpsc::Sender<MeshEvent>,
	state: Mutex<State>,
	links_changed: Notify,
	shutdown: watch::Sender<bool>,
	local: watch::Receiver<NodeInfo>,
	heartbeat: watch::Receiver<Heartbeat>,
	next_id: AtomicU64,
	prekeys: Mutex<prekeys::Prekeys>,
	/// Path facts the daemon knows better (metered, relayed), by node.
	hints: Mutex<BTreeMap<String, PathInfo>>,
	/// Peers found on the local network.
	lan: Mutex<Lan>,
}

/// Addresses of peers found on the local network (mDNS), tried before their configured dial.
#[derive(Default)]
struct Lan {
	addrs: BTreeMap<String, String>,
	/// Records of other nodes, matched against introduced group members whenever the dialers are synced.
	members: BTreeMap<String, LanRecord>,
	/// The members whose record matched their key at the last sync, with their address.
	matched: BTreeMap<String, String>,
	/// When a peer's LAN address last failed.
	failed: BTreeMap<String, Instant>,
}

/// An mDNS record of a node that is not a config peer: its listener's `host:port` and the key fingerprint it
/// advertises ([`fingerprint`]). Only a hint: the Noise handshake checks the key.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LanRecord {
	/// `host:port` of its TCP listener.
	pub addr: String,
	/// The `fp` it advertises.
	pub fp: String,
}

/// What a node's mDNS record says about its key: the first 8 bytes of its SHA3-256, in hex.
pub fn fingerprint(key: &PublicKey) -> String {
	hex::encode(&key.fingerprint()[..8])
}

/// A key's whole SHA3-256 in hex: what binds a custody record (and a group's `deny`) to one key.
pub use sc_config::key_fp;

struct State {
	cfg: Arc<Config>,
	links: BTreeMap<u64, Link>,
	/// Known nodes heard from (config peers or introduced, keys checked).
	nodes: BTreeMap<String, Node>,
	introduced: BTreeMap<String, Intro>,
	/// [`INTRO_GRACE_MS`], shorter in tests.
	intro_grace_ms: u64,
	/// [`MAX_NODE_INFO`], larger in tests that list many names.
	max_node_info: usize,
	/// Where the introductions outside groups are kept across restarts, and what it holds now.
	intro_file: std::path::PathBuf,
	intro_saved: BTreeMap<String, (String, PublicKey)>,
	/// Group introductions of names held elsewhere that were logged already: (introducer, name).
	intro_warned: BTreeSet<(String, String)>,
	/// Shortest paths, used for forwarding.
	routes: BTreeMap<String, Route>,
	/// Nodes with a route and a usable prekey: what `reachable`, `hops` and `NodeUp`/`NodeDown` report.
	reachable: BTreeSet<String>,
	dials: BTreeMap<String, Dialer>,
	self_info: NodeInfo,
	/// This node's `NodeInfo` as each scope sees it (see [`State::scopes`]), normalized and signed.
	self_norms: BTreeMap<Option<String>, NodeInfo>,
	self_envs: BTreeMap<Option<String>, Envelope>,
	self_seq: u64,
}

struct Link {
	peer: String,
	key: PublicKey,
	/// Name of the node that opened it.
	dialer: String,
	since_ms: u64,
	queue: Arc<Queue>,
	stats: Arc<link::Stats>,
}

struct Node {
	key: PublicKey,
	info: Option<NodeInfo>,
	/// The envelope `info` came in, replayed to new neighbours.
	info_env: Option<Envelope>,
	info_ts: u64,
	hb: Option<Heartbeat>,
	hb_ts: u64,
	/// From whichever of `info` and `hb` was signed later.
	links: Vec<String>,
	links_ts: u64,
	/// Local clock.
	last_seen_ms: u64,
	/// Prekeys from `info` whose signatures verified.
	prekeys: Vec<PreKey>,
}

struct Route {
	next: String,
	hops: u32,
	/// Relays on the path that are only introduced here (fewer wins a tie in hops).
	relays: u32,
	/// The node before the destination (this node itself for a direct link).
	via: String,
}

/// The first hop a unicast takes.
#[derive(Clone, Copy, Debug)]
enum Hop {
	/// The shortest path.
	Best,
	/// A path around the shortest one's relays, when there is one.
	Around,
	/// Back over the link an envelope came in on: a path that just worked, for its acknowledgement.
	Back(u64),
}

/// A node known through an introduction.
#[derive(Clone)]
struct Intro {
	key: PublicKey,
	/// The introducer that listed it.
	by: String,
	/// Local time its introducers stopped listing it, while it is kept for [`INTRO_GRACE_MS`].
	gone_ms: Option<u64>,
	/// The introducer's group: an introduced node is in the same scope as the node that vouched for it.
	group: Option<String>,
}

/// Which links a flood reaches.
#[derive(Clone, Copy)]
enum Reach<'a> {
	/// Every link (this node's own chat broadcasts).
	All,
	/// Links to nodes of one scope (`None`: this node's own mesh, outside every group).
	Scope(Option<&'a str>),
}

struct Dialer {
	gen_: u64,
	/// The configured dial; `None` for a peer dialed only at its LAN address.
	spec: Option<DialSpec>,
	key: PublicKey,
	stopped: bool,
	error: Option<String>,
	since_ms: u64,
	wake: Arc<Notify>,
}

/// How a link ended.
enum End {
	/// Our identity was refused, or we refused the peer's: stop dialing.
	Rejected(String),
	/// Transport or protocol failure: retry with backoff.
	Failed(String),
	/// The other side, its key checked, does not know this node yet (or this node the other side): retry with
	/// backoff.
	Unknown(String),
	/// Ended cleanly (or lost the duplicate-link tie).
	Closed(String),
}

fn fresh(ts: u64, now: u64) -> bool {
	ts.saturating_add(MAX_AGE_MS) >= now && ts <= now.saturating_add(MAX_SKEW_MS)
}

/// What decides whether a `NodeInfo` changed: not timestamps, load, slots or a session's `last_seen_ms`.
fn normalize(i: &NodeInfo) -> NodeInfo {
	let mut n = i.clone();
	n.seq = 0;
	n.ts_ms = 0;
	n.load = Default::default();
	n.slots = Default::default();
	// An agent's shell moves between folders every few commands; a new cwd rides along with the next real change.
	for s in &mut n.sessions {
		(s.last_seen_ms, s.cwd) = (0, String::new());
	}
	n
}

/// What a link has measured, as a `PathInfo` for its peer and the nodes routed through it.
fn path_of(s: &link::Stats) -> PathInfo {
	PathInfo {
		rtt_ms: s.rtt(),
		rate_kib_s: s.rate().map(|r| (r / 1024.0) as u64),
		..Default::default()
	}
}

/// The path rate compression plans for: the slowest tier on a metered or relayed path; on a remote one or a first
/// hop slower to answer than `FAR_RTT_MS`, the measured rate, or the 4-40 MB/s tier until there is one; otherwise
/// the measured rate (`None`: lz4).
fn plan_rate(measured: Option<f64>, rtt_ms: Option<u32>, hint: Option<&PathInfo>) -> Option<f64> {
	if hint.is_some_and(|h| h.metered || h.kind == "relayed") {
		return Some(SLOW_PATH_BPS);
	}
	let far = rtt_ms.is_some_and(|r| r > FAR_RTT_MS) || hint.is_some_and(|h| h.kind == "remote");
	measured.or(far.then_some(FAR_PATH_BPS))
}

/// What nodes introduced into scope `group` may do here: the group's `introduced_allow` when set, else
/// `policy.introduced_allow`, narrowed to the group's `allow` (nothing for a group the config lacks); outside groups,
/// `policy.introduced_allow`.
pub fn introduced_allow(cfg: &Config, group: Option<&str>) -> Vec<Permission> {
	match group {
		None => cfg.policy.introduced_allow.clone(),
		// The same function `group show` prints.
		Some(g) => cfg
			.group(g)
			.map(|g| g.introduced_rights(&cfg.policy).0)
			.unwrap_or_default(),
	}
}

/// What this node may send to nodes introduced into scope `group`: the group's `introduced_send` when set, else
/// `policy.introduced_send`, narrowed to the group's `send` (nothing for a group the config lacks); outside groups,
/// `policy.introduced_send`.
pub fn introduced_send(cfg: &Config, group: Option<&str>) -> Vec<Grant> {
	match group {
		None => cfg.policy.introduced_send.clone(),
		Some(g) => cfg
			.group(g)
			.map(|g| g.introduced_rights(&cfg.policy).1)
			.unwrap_or_default(),
	}
}

/// A name from the wire, safe to log.
fn shown(name: &str) -> &str {
	if sc_config::is_name(name) && name.len() <= 64 {
		name
	} else {
		"<invalid name>"
	}
}

/// Free text from the wire, safe to log.
fn clip(s: &str) -> String {
	s.chars().filter(|c| !c.is_control()).take(64).collect()
}

/// Replace `p` with `b` through a private temporary file and a rename.
fn write_private(p: &std::path::Path, b: &[u8]) -> Result<()> {
	use std::io::Write;
	let tmp = p.with_extension("tmp");
	let mut f =
		sc_config::os::private_file(std::fs::OpenOptions::new().create(true).write(true).truncate(true)).open(&tmp)?;
	f.write_all(b)?;
	f.sync_all()?;
	drop(f);
	std::fs::rename(&tmp, p)?;
	Ok(())
}

/// The introductions outside groups saved by [`State::save_intros`] (`NAME INTRODUCER KEY` lines), as held but not
/// yet heard about again; never this node or a config peer.
fn load_intros(p: &std::path::Path, cfg: &Config, me: &str) -> BTreeMap<String, Intro> {
	let text = std::fs::read_to_string(p).unwrap_or_default();
	text.lines()
		.take(MAX_SAVED_INTROS)
		.filter_map(|l| {
			let mut w = l.split_whitespace();
			let (name, by, key) = (w.next()?, w.next()?, w.next()?);
			let key = key.parse::<PublicKey>().ok().filter(|k| !k.is_legacy())?;
			let ok = sc_config::is_name(name) && sc_config::is_name(by) && name != me && cfg.peer(name).is_none();
			let intro = Intro {
				key,
				by: by.into(),
				gone_ms: None,
				group: None,
			};
			ok.then(|| (name.to_string(), intro))
		})
		.collect()
}

impl State {
	/// The name a config peer or an introduced node holds `key` under.
	fn name_of_key(&self, key: &PublicKey) -> Option<&str> {
		self.cfg.peer_by_key(key).map(|p| p.name.as_str()).or_else(|| {
			self.introduced
				.iter()
				.find(|(_, i)| i.key == *key)
				.map(|(n, _)| n.as_str())
		})
	}

	fn key_of(&self, name: &str) -> Option<&PublicKey> {
		self.cfg
			.peer(name)
			.map(|p| &p.key)
			.or_else(|| self.introduced.get(name).map(|i| &i.key))
	}

	/// What binds a custody record for `name` now: its scope, and its key unless none (or a protocol 2 key, which a
	/// pin replaces) holds it.
	fn binding(&self, name: &str) -> (Option<String>, Option<String>) {
		let key = self.key_of(name).filter(|k| !k.is_legacy());
		(self.scope_of(name).map(String::from), key.map(key_fp))
	}

	/// Whether `name` is still the node custody record `r` was queued for: the same scope, and the same key when
	/// one was bound. A group member that takes a name later never gets what was meant for another holder.
	fn holds(&self, name: &str, r: &OutboxRecord) -> bool {
		self.scope_of(name) == r.scope.as_deref()
			&& r.key_fp
				.as_ref()
				.is_none_or(|fp| self.key_of(name).is_some_and(|k| key_fp(k) == *fp))
	}

	/// The group `name` is in here, `None` for this node's own mesh: a config peer's `group`, or for an introduced
	/// node its introducer's. Nodes of one scope never learn about nodes of another through this node.
	fn scope_of(&self, name: &str) -> Option<&str> {
		match self.cfg.peer(name) {
			Some(p) => p.group.as_deref(),
			None => self.introduced.get(name).and_then(|i| i.group.as_deref()),
		}
	}

	/// Every scope this node gossips to: its own mesh and each group.
	fn scopes(&self) -> Vec<Option<String>> {
		std::iter::once(None)
			.chain(self.cfg.groups.iter().map(|g| Some(g.name.clone())))
			.collect()
	}

	/// What `name` may do here, what this node may send it, and whether its jobs run sandboxed: a config peer's
	/// `allow`, `send` and `sandbox` (with its group's). An introduced node gets what its scope gives introduced
	/// nodes ([`introduced_allow`], [`introduced_send`]), never more than its introducer has, and sandboxed when that
	/// one is: up the chain of introducers to a config peer. An introducer cannot lend what it lacks.
	fn rights(&self, name: &str) -> (Vec<Permission>, Vec<Grant>, bool) {
		fn narrow<T: Clone + PartialEq>(to: &mut Option<Vec<T>>, by: &[T]) {
			match to {
				Some(v) => v.retain(|x| by.contains(x)),
				None => *to = Some(by.to_vec()),
			}
		}
		let group_sandbox = |g: Option<&str>| g.and_then(|g| self.cfg.group(g)).is_some_and(|g| g.sandbox);
		let (mut allow, mut send, mut sandbox) = (None, None, false);
		let mut at = name;
		// Introductions are acyclic and short; the bound only guards against a bug.
		for _ in 0..64 {
			if let Some(p) = self.cfg.peer(at) {
				narrow(&mut allow, &p.allow);
				narrow(&mut send, &p.send);
				sandbox |= p.sandbox || group_sandbox(p.group.as_deref());
				return (allow.unwrap_or_default(), send.unwrap_or_default(), sandbox);
			}
			let Some(i) = self.introduced.get(at) else { break };
			narrow(&mut allow, &introduced_allow(&self.cfg, i.group.as_deref()));
			narrow(&mut send, &introduced_send(&self.cfg, i.group.as_deref()));
			sandbox |= group_sandbox(i.group.as_deref());
			at = &i.by;
		}
		(Vec::new(), Vec::new(), true)
	}

	/// What `name` may do here ([`State::rights`]).
	fn allow_of(&self, name: &str) -> Vec<Permission> {
		self.rights(name).0
	}

	/// What this node may send to `name` ([`State::rights`]).
	fn send_of(&self, name: &str) -> Vec<Grant> {
		self.rights(name).1
	}

	/// Whether jobs from `name` run sandboxed here ([`State::rights`]).
	fn sandboxed(&self, name: &str) -> bool {
		self.rights(name).2
	}

	/// This node's `NodeInfo` as nodes of `scope` see it: only nodes of that scope in `links`, `peers`,
	/// `accepts_jobs_from` and `stash_from` (`*` only when the scope's introduced nodes have the right), and no
	/// sessions for a group that does not share them.
	fn scoped_info(&self, info: &NodeInfo, scope: Option<&str>) -> NodeInfo {
		let mine = |n: &String| self.scope_of(n) == scope;
		let introduced = introduced_allow(&self.cfg, scope);
		let (jobs, store) = (
			introduced.contains(&Permission::Jobs),
			introduced.contains(&Permission::Store),
		);
		let mut v = info.clone();
		v.links.retain(mine);
		v.peers.retain(|p| mine(&p.name));
		v.accepts_jobs_from.retain(|n| if n == "*" { jobs } else { mine(n) });
		v.stash_from.retain(|n| if n == "*" { store } else { mine(n) });
		v.notes_from.retain(mine);
		v.group_jobs_refused = scope.and_then(|g| {
			self.cfg
				.group(g)
				.map(|g| g.sandbox && self.cfg.jobs.sandbox == sc_config::SandboxMode::Never)
		});
		v.workspace_from.retain(mine);
		if scope.is_some_and(|g| self.cfg.group(g).is_none_or(|g| !g.share_sessions)) {
			v.sessions.clear();
		}
		// Sessions go first: they are the part that grows without a person's choice.
		let size = |v: &NodeInfo| to_cbor(v).map_or(0, |b| b.len());
		let (all, mut len) = (v.sessions.len(), size(&v));
		let max = self.max_node_info;
		while len > max && !v.sessions.is_empty() {
			v.sessions.truncate(v.sessions.len() / 2);
			len = size(&v);
		}
		if v.sessions.len() < all {
			warn!(
				"node info over {max} bytes: sent {} of {all} sessions{}",
				v.sessions.len(),
				if len > max {
					", and it is still over (peers or caps)"
				} else {
					""
				}
			);
		}
		v
	}

	/// This node's `Heartbeat` as nodes of `scope` see it: links of that scope only, and for a group no presence
	/// and no interface name.
	fn scoped_heartbeat(&self, hb: &Heartbeat, scope: Option<&str>) -> Heartbeat {
		let mut v = hb.clone();
		v.links.retain(|n| self.scope_of(n) == scope);
		if scope.is_some() {
			v.presence = Presence::default();
			v.net.iface.clear();
		}
		v
	}

	fn link_to(&self, peer: &str) -> Option<&Link> {
		self.links.values().find(|l| l.peer == peer)
	}

	fn link_names(&self) -> Vec<String> {
		let set: BTreeSet<&String> = self.links.values().map(|l| &l.peer).collect();
		set.into_iter().cloned().collect()
	}

	fn offline_ms(&self) -> u64 {
		self.cfg.mesh.offline_s.saturating_mul(1000)
	}

	fn online(&self, n: &Node, now: u64) -> bool {
		now.saturating_sub(n.last_seen_ms) < self.offline_ms()
	}

	/// The link of the first hop toward `to`.
	fn first_hop(&self, to: &str) -> Option<&Link> {
		self.link_to(&self.routes.get(to)?.next)
	}

	/// The first hop of the best path to `to` that avoids every relay of the usual one, for a custody resend the
	/// usual path keeps losing (a relay may drop what it should forward). `None` for a direct link or no such path.
	fn alt_hop(&self, me: &str, to: &str) -> Option<&Link> {
		let mut relays = BTreeSet::new();
		let mut at = self.routes.get(to)?;
		while at.via != me && relays.insert(at.via.clone()) {
			at = self.routes.get(&at.via)?;
		}
		if relays.is_empty() {
			return None;
		}
		self.link_to(&self.shortest(me, &relays).get(to)?.next)
	}

	fn queue_for(&self, to: &str) -> Option<Arc<Queue>> {
		self.first_hop(to).map(|l| l.queue.clone())
	}

	/// `to`'s newest prekey that is not too old to use.
	fn prekey_of(&self, to: &str, now: u64) -> Option<PreKey> {
		let n = self.nodes.get(to)?;
		n.prekeys
			.iter()
			.filter(|p| p.created_ms.saturating_add(PREKEY_MAX_AGE_MS) >= now && p.created_ms <= now + MAX_SKEW_MS)
			.max_by_key(|p| p.created_ms)
			.cloned()
	}

	/// Whether `y`'s own latest gossip lists a link to `x`.
	fn lists(&self, y: &str, x: &str) -> bool {
		self.nodes.get(y).is_some_and(|n| n.links.iter().any(|l| l == x))
	}

	/// Shortest paths over live links that avoid `banned` nodes: ours, then links of online nodes that both ends list
	/// in their own signed gossip, so no node can claim links it does not have. Among equally short paths, fewer
	/// introduced relays win, then the first hop's name.
	fn shortest(&self, me: &str, banned: &BTreeSet<String>) -> BTreeMap<String, Route> {
		let now = now_ms();
		let mut routes: BTreeMap<String, Route> = BTreeMap::new();
		let mut level: Vec<String> = self.link_names().into_iter().filter(|n| !banned.contains(n)).collect();
		for n in &level {
			let r = Route {
				next: n.clone(),
				hops: 1,
				relays: 0,
				via: me.into(),
			};
			routes.insert(n.clone(), r);
		}
		while !level.is_empty() {
			let mut found: BTreeMap<String, Route> = BTreeMap::new();
			for x in &level {
				let (Some(node), Some(r)) = (self.nodes.get(x).filter(|n| self.online(n, now)), routes.get(x)) else {
					continue;
				};
				let relays = r.relays + u32::from(self.cfg.peer(x).is_none());
				for y in &node.links {
					// A path never leaves the scope it starts in: relays drop what crosses scopes.
					if y == me
						|| routes.contains_key(y)
						|| banned.contains(y)
						|| self.key_of(y).is_none()
						|| self.scope_of(y) != self.scope_of(x)
						|| !self.lists(y, x)
					{
						continue;
					}
					let cand = Route {
						next: r.next.clone(),
						hops: r.hops + 1,
						relays,
						via: x.clone(),
					};
					let better = |old: &Route| (cand.relays, &cand.next, &cand.via) < (old.relays, &old.next, &old.via);
					if found.get(y).is_none_or(better) {
						found.insert(y.clone(), cand);
					}
				}
			}
			level = found.keys().cloned().collect();
			routes.extend(found);
		}
		routes
	}

	/// Shortest paths for forwarding, and which nodes became reachable or stopped being.
	fn recompute(&mut self, me: &str) -> Vec<MeshEvent> {
		let now = now_ms();
		self.routes = self.shortest(me, &BTreeSet::new());
		// A node counts as reachable only once something can be sealed to it.
		let reachable: BTreeSet<String> = self
			.routes
			.keys()
			.filter(|n| self.prekey_of(n, now).is_some())
			.cloned()
			.collect();
		let mut ev: Vec<MeshEvent> = reachable
			.difference(&self.reachable)
			.map(|n| MeshEvent::NodeUp(n.clone()))
			.collect();
		ev.extend(
			self.reachable
				.difference(&reachable)
				.map(|n| MeshEvent::NodeDown(n.clone())),
		);
		self.reachable = reachable;
		ev
	}

	/// Whether `key` was kicked from group `g` (never outside groups).
	fn denied(&self, g: Option<&str>, key: &PublicKey) -> bool {
		g.and_then(|g| self.cfg.group(g)).is_some_and(|g| g.denies(key))
	}

	/// Whether an introduced node in group `g` (`None`: outside groups) may introduce others.
	fn introduced_may_introduce(&self, g: Option<&str>) -> bool {
		introduced_allow(&self.cfg, g).contains(&Permission::Introduce)
	}

	/// Rebuild the introduced set from the latest `NodeInfo.peers` of every introducer (to a fixpoint, so an
	/// introduced introducer counts when the policy allows it), forget nodes no longer known, close their links.
	/// An introduced node joins its introducer's scope, and introducers outside groups go first. A claim holds its
	/// name while its introducer lists it and for the grace period after, whatever the order of names, so no other
	/// claim takes the name meanwhile. An introducer not heard from since this node started (its claims were read
	/// from disk) has stopped listing nothing yet. So a group peer never takes a name this node's own mesh vouches
	/// for, not even after a restart while that introducer sleeps.
	fn recompute_trust(&mut self, me: &str) {
		let now = now_ms();
		let mut intro: BTreeMap<String, Intro> = BTreeMap::new();
		let mut clashes: Vec<(String, String, Option<String>)> = Vec::new();
		// Introducers whose list was cut at a cap.
		let mut capped: Vec<(String, Option<String>)> = Vec::new();
		// Names held by each group and each introducer, those in their grace included, so dropping names and listing
		// new ones gains nothing until the old ones expire.
		let mut per_group: BTreeMap<String, usize> = BTreeMap::new();
		let mut per_by: BTreeMap<String, usize> = BTreeMap::new();
		for groups in [false, true] {
			for (n, old) in &self.introduced {
				if old.group.is_some() != groups
					|| intro.contains_key(n)
					|| self.cfg.peer(n).is_some()
					|| n == me
					|| self.denied(old.group.as_deref(), &old.key)
				{
					continue;
				}
				let heard = self.nodes.get(&old.by).is_some_and(|x| x.info.is_some());
				let gone_ms = if heard {
					Some(old.gone_ms.unwrap_or(now))
				} else {
					old.gone_ms
				};
				if gone_ms.is_none_or(|g| now.saturating_sub(g) < self.intro_grace_ms) {
					if let Some(g) = &old.group {
						*per_group.entry(g.clone()).or_default() += 1;
					}
					*per_by.entry(old.by.clone()).or_default() += 1;
					intro.insert(n.clone(), Intro { gone_ms, ..old.clone() });
				}
			}
			// A name an introducer stopped listing waits out its grace before another introducer takes it.
			loop {
				let mut added = false;
				for (name, node) in &self.nodes {
					let (known, may, group) = match (self.cfg.peer(name), intro.get(name)) {
						(Some(p), _) => (p.key.clone(), p.may(Permission::Introduce), p.group.clone()),
						// One in its grace introduces nobody.
						(None, Some(i)) => (
							i.key.clone(),
							i.gone_ms.is_none() && self.introduced_may_introduce(i.group.as_deref()),
							i.group.clone(),
						),
						(None, None) => continue,
					};
					if group.is_some() != groups {
						continue;
					}
					let Some(info) = node.info.as_ref().filter(|_| may && known == node.key) else {
						continue;
					};
					let cap = if groups { MAX_INTROS_MEMBER } else { MAX_INTROS_OWNER };
					if info.peers.len() > cap {
						capped.push((name.clone(), group.clone()));
					}
					for p in info.peers.iter().take(cap) {
						if p.name == me || !sc_config::is_name(&p.name) {
							continue;
						}
						// A protocol 2 key verifies nothing: wait for the introducer to pin the v2 one.
						let Some(key) = PublicKey::from_slice(&p.key).ok().filter(|k| !k.is_legacy()) else {
							continue;
						};
						// A key kicked from the group stays out, whoever vouches for it.
						if self.denied(group.as_deref(), &key) {
							continue;
						}
						let claim = Intro {
							key,
							by: name.clone(),
							gone_ms: None,
							group: group.clone(),
						};
						// Whether the holder has the same key, and the same scope.
						let held = self
							.cfg
							.peer(&p.name)
							.map(|c| (c.key == claim.key, c.group == claim.group))
							.or_else(|| intro.get(&p.name).map(|i| (i.key == claim.key, i.group == claim.group)));
						match held {
							None => {
								let mine = per_by.entry(name.clone()).or_default();
								let all = group.as_ref().map(|g| per_group.entry(g.clone()).or_default());
								if *mine >= cap || all.as_ref().is_some_and(|n| **n >= MAX_INTROS_GROUP) {
									capped.push((name.clone(), group.clone()));
									continue;
								}
								*mine += 1;
								if let Some(n) = all {
									*n += 1;
								}
								intro.insert(p.name.clone(), claim);
								added = true;
							}
							Some((false, false)) => clashes.push((name.clone(), p.name.clone(), group.clone())),
							// Still listed: by its own introducer, which may change the key, or by another of its scope.
							Some((_, true)) => {
								let Some(i) = intro
									.get_mut(&p.name)
									.filter(|i| i.gone_ms.is_some() && i.by == claim.by)
								else {
									continue;
								};
								*i = claim;
								added = true;
							}
							Some((true, false)) => {}
						}
					}
				}
				if !added {
					break;
				}
			}
			// A claim ends at once when the config takes its introducer, or that one's `introduce`, away, or moves the
			// introducer to another scope. One whose introducer is in its grace waits out a grace of its own.
			loop {
				let may = |n: &str, g: &Option<String>| match (self.cfg.peer(n), intro.get(n)) {
					(Some(p), _) => p.may(Permission::Introduce) && p.group == *g,
					(None, Some(i)) => self.introduced_may_introduce(i.group.as_deref()) && i.group == *g,
					(None, None) => false,
				};
				let lost: Vec<String> = intro
					.iter()
					.filter(|(_, i)| !may(&i.by, &i.group))
					.map(|(n, _)| n.clone())
					.collect();
				if lost.is_empty() {
					break;
				}
				for n in lost {
					intro.remove(&n);
				}
			}
		}
		self.introduced = intro;
		// A group peer vouching for a name held elsewhere tests which names exist here: tell the owner once.
		for (by, name, group) in clashes {
			if self.intro_warned.len() >= 4096 {
				self.intro_warned.clear();
			}
			if self.intro_warned.insert((by.clone(), name.clone())) {
				warn!(
					introducer = %by,
					group = group.as_deref().unwrap_or_default(),
					"vouches for {}, a name held here outside its group: ignored",
					shown(&name)
				);
			}
		}
		for (by, group) in capped {
			// No name is empty: this key stands for the cap.
			if self.intro_warned.insert((by.clone(), String::new())) {
				warn!(
					introducer = %by,
					group = group.as_deref().unwrap_or_default(),
					"vouches for more names than one introducer or one group may bring here: the rest are ignored"
				);
			}
		}
		self.save_intros();
		let gone: Vec<String> = self
			.nodes
			.iter()
			.filter(|(n, e)| self.key_of(n) != Some(&e.key))
			.map(|(n, _)| n.clone())
			.collect();
		for n in gone {
			self.nodes.remove(&n);
		}
		// A config peer under another key in the config is refused for good. A name an introduction moved to another
		// key, or one forgotten, may come back to its holder, which retries with backoff.
		for l in self.links.values() {
			match self.key_of(&l.peer) {
				Some(k) if *k == l.key => {}
				Some(_) if self.cfg.peer(&l.peer).is_some() => l.queue.close("auth"),
				_ => l.queue.close("unknown"),
			}
		}
	}

	/// Keep the introductions outside groups on disk when they changed, so a restart frees none of their names.
	fn save_intros(&mut self) {
		let now: BTreeMap<String, (String, PublicKey)> = self
			.introduced
			.iter()
			.filter(|(_, i)| i.group.is_none())
			.map(|(n, i)| (n.clone(), (i.by.clone(), i.key.clone())))
			.collect();
		if now == self.intro_saved {
			return;
		}
		let text: String = now.iter().map(|(n, (by, k))| format!("{n} {by} {k}\n")).collect();
		match write_private(&self.intro_file, text.as_bytes()) {
			Ok(()) => self.intro_saved = now,
			Err(e) => warn!("cannot keep the introductions in {}: {e:#}", self.intro_file.display()),
		}
	}

	/// Known nodes breadth first along the `peers` lists of NodeInfos, starting from this node's config peers and
	/// its own list (each introduced node after one that lists it), then any others by name.
	fn intro_order(&self, me: &str) -> Vec<String> {
		let peers_of = |n: &str| {
			let info = if n == me {
				Some(&self.self_info)
			} else {
				self.nodes.get(n).and_then(|x| x.info.as_ref())
			};
			info.map(|i| i.peers.iter().map(|p| p.name.clone()).collect::<Vec<_>>())
				.unwrap_or_default()
		};
		let mut seen = BTreeSet::from([me.to_string()]);
		let (mut order, mut queue) = (Vec::new(), VecDeque::from([me.to_string()]));
		for p in self.cfg.peers.iter().filter(|p| self.nodes.contains_key(&p.name)) {
			seen.insert(p.name.clone());
			order.push(p.name.clone());
			queue.push_back(p.name.clone());
		}
		while let Some(x) = queue.pop_front() {
			for y in peers_of(&x) {
				if self.nodes.contains_key(&y) && seen.insert(y.clone()) {
					order.push(y.clone());
					queue.push_back(y);
				}
			}
		}
		order.extend(self.nodes.keys().filter(|n| !seen.contains(*n)).cloned());
		order
	}

	/// Whether a kept introduction ran out (the next [`State::recompute_trust`] drops it).
	fn intro_expired(&self, now: u64) -> bool {
		self.introduced
			.values()
			.any(|i| i.gone_ms.is_some_and(|g| now.saturating_sub(g) >= self.intro_grace_ms))
	}
}

/// Traffic class on a link's queue.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Class {
	/// Never dropped.
	Control,
	/// Oldest dropped first when the queue is full.
	Gossip,
	/// The sender waits for room.
	Bulk,
}

/// Kinds that may travel as broadcasts; every other kind is unicast only, sealed end to end.
fn broadcast_kind(k: u16) -> bool {
	matches!(k, kind::NODE_INFO | kind::HEARTBEAT | kind::CHAT | kind::PRESENCE_TOUCH)
}

fn class_of(k: u16) -> Class {
	match k {
		kind::NODE_INFO | kind::HEARTBEAT => Class::Gossip,
		kind::CHAT | kind::CHAT_RECEIPT | kind::E2E_ACK | kind::NOTICE | kind::PRESENCE_TOUCH => Class::Control,
		_ => Class::Bulk,
	}
}

/// One frame's CBOR, as queued; the writer encrypts it.
fn encode(f: &Frame) -> Result<Vec<u8>> {
	let b = to_cbor(f)?;
	if b.len() > MAX_FRAME {
		bail!("frame of {} bytes is over the limit", b.len())
	}
	Ok(b)
}

/// A link's bounded send queue (DESIGN.md, Routing).
struct Queue {
	st: Mutex<QState>,
	ready: Notify,
	space: Notify,
	closed: watch::Sender<Option<String>>,
}

#[derive(Default)]
struct QState {
	items: VecDeque<(Vec<u8>, Class)>,
	bytes: usize,
	closed: bool,
}

impl Queue {
	fn new() -> Arc<Self> {
		Arc::new(Self {
			st: Mutex::default(),
			ready: Notify::new(),
			space: Notify::new(),
			closed: watch::channel(None).0,
		})
	}

	fn lock(&self) -> MutexGuard<'_, QState> {
		self.st.lock().unwrap_or_else(|e| e.into_inner())
	}

	/// Queue without waiting; hands a bulk frame back when it has to wait for room.
	fn try_push(&self, b: Vec<u8>, class: Class) -> Result<Option<Vec<u8>>> {
		let mut st = self.lock();
		if st.closed {
			bail!("link closed")
		}
		if st.items.len() >= QUEUE_FRAMES || st.bytes + b.len() > QUEUE_BYTES {
			match class {
				Class::Bulk => return Ok(Some(b)),
				Class::Gossip => match st.items.iter().position(|(_, c)| *c == Class::Gossip) {
					Some(i) => {
						let old = st.items.remove(i).map_or(0, |(o, _)| o.len());
						st.bytes -= old;
					}
					// Nothing older to drop: the new one is the oldest gossip.
					None => return Ok(None),
				},
				Class::Control if st.bytes + b.len() > QUEUE_HARD_BYTES => {
					drop(st);
					self.close("send queue overflow");
					bail!("send queue overflow")
				}
				Class::Control => {}
			}
		}
		st.bytes += b.len();
		st.items.push_back((b, class));
		drop(st);
		self.ready.notify_one();
		Ok(None)
	}

	fn push_frame(&self, f: &Frame, class: Class) -> Result<()> {
		self.try_push(encode(f)?, class).map(drop)
	}

	/// Queue, waiting for room when a bulk frame finds the queue full.
	async fn push(&self, mut b: Vec<u8>, class: Class) -> Result<()> {
		loop {
			let space = self.space.notified();
			tokio::pin!(space);
			space.as_mut().enable();
			match self.try_push(b, class)? {
				None => return Ok(()),
				Some(back) => b = back,
			}
			space.await;
		}
	}

	async fn pop(&self) -> Option<Vec<u8>> {
		loop {
			{
				let mut st = self.lock();
				if let Some((b, _)) = st.items.pop_front() {
					st.bytes -= b.len();
					drop(st);
					self.space.notify_waiters();
					return Some(b);
				}
				if st.closed {
					return None;
				}
			}
			self.ready.notified().await;
		}
	}

	fn is_empty(&self) -> bool {
		self.lock().items.is_empty()
	}

	/// Stop taking frames; the writer sends what is queued, then `Close { reason }`.
	fn close(&self, reason: &str) {
		let mut st = self.lock();
		if !st.closed {
			st.closed = true;
			if let Ok(b) = encode(&Frame::Close { reason: reason.into() }) {
				st.bytes += b.len();
				st.items.push_back((b, Class::Control));
			}
		}
		drop(st);
		self.ready.notify_one();
		self.space.notify_waiters();
		self.closed.send_if_modified(|v| {
			let first = v.is_none();
			if first {
				*v = Some(reason.into());
			}
			first
		});
	}
}

/// Encrypt and write queued frames, measuring throughput over time spent writing (at least 64 KiB or 100 ms
/// per sample). Only a sample with frames waiting after every write counts: an idle link's writes just fill the
/// socket buffer and say nothing about the path.
async fn write_loop(
	q: Arc<Queue>,
	mut w: BoxWrite,
	noise: Arc<StatelessTransportState>,
	mut nonce: u64,
	stats: Arc<link::Stats>,
) {
	let (mut bytes, mut busy, mut backed) = (0usize, Duration::ZERO, true);
	while let Some(b) = q.pop().await {
		let Ok(wire) = link::seal_frame(&noise, &mut nonce, &b) else {
			q.close("encryption failed");
			return;
		};
		let t = Instant::now();
		if w.write_all(&wire).await.is_err() || (q.is_empty() && w.flush().await.is_err()) {
			q.close("write failed");
			return;
		}
		(bytes, busy, backed) = (bytes + wire.len(), busy + t.elapsed(), backed && !q.is_empty());
		if (bytes >= 64 << 10 && busy >= Duration::from_millis(1)) || busy >= Duration::from_millis(100) {
			if backed {
				stats.note_rate(bytes as f64 / busy.as_secs_f64());
			}
			(bytes, busy, backed) = (0, Duration::ZERO, true);
		}
	}
	let _ = w.flush().await;
	let _ = w.shutdown().await;
}

/// Ping at once (for a first round-trip time), then every `PING_EVERY`; drop a link silent for `SILENCE_MS`.
async fn keepalive(q: Arc<Queue>, last_rx: Arc<AtomicU64>, busy: Arc<AtomicBool>) {
	loop {
		// Pings carry their send time; the `Pong` echo gives the round trip.
		if q.push_frame(&Frame::Ping(now_ms().max(1)), Class::Control).is_err() {
			return;
		}
		tokio::time::sleep(PING_EVERY).await;
		// A reader blocked on a full queue elsewhere is not hearing its peer; that is not the peer's silence.
		if !busy.load(Ordering::Relaxed) && now_ms().saturating_sub(last_rx.load(Ordering::Relaxed)) > SILENCE_MS {
			q.close("silent");
			return;
		}
	}
}

async fn stopped(rx: &mut watch::Receiver<bool>) {
	let _ = rx.wait_for(|v| *v).await;
}

async fn closed_reason(rx: &mut watch::Receiver<Option<String>>) -> String {
	rx.wait_for(Option::is_some)
		.await
		.map(|v| v.clone().unwrap_or_default())
		.unwrap_or_default()
}

enum HsError {
	/// A wrong binding, or a name and key that contradict what this node knows: never retried by itself.
	Rejected(String),
	/// A key this node does not know (yet): an introduction may still come, so the dialer retries with backoff.
	Unknown(String),
	Failed(String),
}

fn failed(e: impl std::fmt::Display) -> HsError {
	HsError::Failed(e.to_string())
}

/// A completed handshake: the peer, the link cipher, and Noise messages already sent and received on it.
struct Secured {
	peer: String,
	key: PublicKey,
	noise: StatelessTransportState,
	sent: u64,
	received: u64,
}

impl Mesh {
	/// Start dialing configured peers, gossiping `local` (re-broadcast whenever it changes, `Heartbeat` from
	/// `heartbeat` every `mesh.gossip_s`), and re-sending the outbox. Returns the handle and the event stream.
	///
	/// The mesh owns `links`, `seq`, `ts_ms`, `name` and `key` of the gossiped `NodeInfo` and `seq`/`links` of the
	/// `Heartbeat`; everything else comes from the daemon.
	pub fn start(
		cfg: Arc<Config>,
		paths: Paths,
		identity: Arc<Identity>,
		store: Arc<Store>,
		local: watch::Receiver<NodeInfo>,
		heartbeat: watch::Receiver<Heartbeat>,
	) -> (Self, mpsc::Receiver<MeshEvent>) {
		let (tx, rx) = mpsc::channel(1024);
		let me = identity.name.clone();
		let mut prekeys = prekeys::Prekeys::open(paths.prekeys(), &identity).unwrap_or_else(|e| {
			warn!("cannot read the prekeys folder ({e}); sealed messages to this node cannot be opened");
			prekeys::Prekeys::empty(paths.prekeys())
		});
		if let Err(e) = prekeys.maintain(&identity, now_ms()) {
			warn!("cannot make a prekey: {e}");
		}
		let intro_file = paths.introduced();
		let introduced = load_intros(&intro_file, &cfg, &me);
		let intro_saved = introduced
			.iter()
			.map(|(n, i)| (n.clone(), (i.by.clone(), i.key.clone())))
			.collect();
		let mut state = State {
			cfg,
			links: BTreeMap::new(),
			nodes: BTreeMap::new(),
			introduced,
			intro_grace_ms: INTRO_GRACE_MS,
			max_node_info: MAX_NODE_INFO,
			intro_file,
			intro_saved,
			intro_warned: BTreeSet::new(),
			routes: BTreeMap::new(),
			reachable: BTreeSet::new(),
			dials: BTreeMap::new(),
			self_info: NodeInfo {
				name: me.clone(),
				key: identity.public().as_bytes().to_vec(),
				..Default::default()
			},
			self_norms: BTreeMap::new(),
			self_envs: BTreeMap::new(),
			self_seq: 0,
		};
		// Drops what the config no longer allows (an introducer removed while this node was down).
		state.recompute_trust(&me);
		let mesh = Self {
			inner: Arc::new(Inner {
				me,
				key: identity.public(),
				identity,
				paths,
				store,
				events: tx,
				state: Mutex::new(state),
				links_changed: Notify::new(),
				shutdown: watch::channel(false).0,
				local: local.clone(),
				heartbeat,
				next_id: AtomicU64::new(1),
				prekeys: Mutex::new(prekeys),
				hints: Mutex::default(),
				lan: Mutex::default(),
			}),
		};
		mesh.sync_dialers(&mut mesh.st());
		tokio::spawn(mesh.clone().gossip_loop(local));
		tokio::spawn(mesh.clone().housekeeping());
		(mesh, rx)
	}

	fn st(&self) -> MutexGuard<'_, State> {
		self.inner.state.lock().unwrap_or_else(|e| e.into_inner())
	}

	fn me(&self) -> &str {
		&self.inner.me
	}

	/// Send a body. A unicast is compressed and sealed end to end to the destination's newest prekey; a broadcast
	/// is only signed. With `custody`, the envelope is kept in the outbox and re-sent (re-sealed, re-stamped and
	/// re-signed) until the destination's `E2eAck`; use it for chat and job control, not for bulk data or gossip.
	/// A unicast to this node's own name is delivered locally as a `Delivery`; a broadcast is not.
	/// A unicast without custody fails when there is no route or no prekey yet; a broadcast ignores `custody`.
	pub async fn send(&self, to: Dest, kind: u16, body: Vec<u8>, custody: bool) -> Result<MsgId> {
		let id = MsgId::random();
		if to == Dest::Node(self.me().into()) {
			let d = Delivery {
				id,
				from: self.me().into(),
				kind,
				body,
				allow: ALL.to_vec(),
				sandbox: false,
				group: None,
			};
			self.inner
				.events
				.send(MeshEvent::Delivery(d))
				.await
				.map_err(|_| anyhow!("the mesh has stopped"))?;
			return Ok(id);
		}
		match &to {
			Dest::Broadcast if !broadcast_kind(kind) => bail!("kind {kind} is never broadcast"),
			Dest::Broadcast => {
				let env = self.inner.identity.reseal(id, to.clone(), kind, body)?;
				// A touch names the node a person sits at: groups never see this node's other machines.
				let reach = if kind == kind::PRESENCE_TOUCH {
					Reach::Scope(None)
				} else {
					Reach::All
				};
				self.flood_bytes(encode(&Frame::Envelope(env))?, None, class_of(kind), reach, &[])
					.await;
			}
			// Checked before compression: the destination refuses to expand a body past `MAX_FRAME`.
			Dest::Node(n) if body.len() + SEAL_MARGIN + n.len() + self.me().len() > MAX_FRAME => {
				bail!("a body of {} bytes is over the limit", body.len())
			}
			Dest::Node(n) if custody => {
				let now = now_ms();
				let (scope, key_fp) = self.st().binding(n);
				let rec = OutboxRecord {
					id,
					to: to.clone(),
					kind,
					body,
					created_ms: now,
					last_sent_ms: 0,
					attempts: 0,
					scope,
					key_fp,
				};
				self.inner.store.outbox_put(rec.clone())?;
				if let Ok((b, q)) = self
					.sealed(n, id, rec.kind, rec.body.clone(), Hop::Best, Some(&rec))
					.await
					&& q.push(b, Class::Control).await.is_ok()
				{
					self.inner.store.outbox_sent(id, now)?;
				}
			}
			Dest::Node(n) => {
				let (b, q) = self.sealed(n, id, kind, body, Hop::Best, None).await?;
				q.push(b, class_of(kind)).await?;
			}
		}
		Ok(id)
	}

	/// Broadcast `body` to this node's own mesh and to groups that share sessions, and `bare` (the same message
	/// without this node's session details) to groups that do not, under one id.
	pub async fn broadcast_split(&self, kind: u16, body: Vec<u8>, bare: Vec<u8>) -> Result<MsgId> {
		if !broadcast_kind(kind) {
			bail!("kind {kind} is never broadcast")
		}
		let id = MsgId::random();
		let seal = |b| {
			let env = self.inner.identity.reseal(id, Dest::Broadcast, kind, b)?;
			encode(&Frame::Envelope(env))
		};
		let (body, bare) = (seal(body)?, seal(bare)?);
		let qs: Vec<(Arc<Queue>, bool)> = {
			let st = self.st();
			st.links
				.values()
				.map(|l| {
					let scope = st.scope_of(&l.peer);
					let hides = scope.is_some_and(|g| st.cfg.group(g).is_none_or(|g| !g.share_sessions));
					(l.queue.clone(), hides)
				})
				.collect()
		};
		for (q, hides) in qs {
			let _ = q
				.push(if hides { bare.clone() } else { body.clone() }, class_of(kind))
				.await;
		}
		Ok(id)
	}

	/// The sealed, signed envelope for `to` (as queued) and the queue of its first `hop` (the shortest path's when
	/// that one is gone). Compression follows `mesh.compression` and [`plan_rate`]. With custody record `rec`, only
	/// while `to` still [holds](State::holds) it.
	async fn sealed(
		&self,
		to: &str,
		id: MsgId,
		kind: u16,
		body: Vec<u8>,
		hop: Hop,
		rec: Option<&OutboxRecord>,
	) -> Result<(Vec<u8>, Arc<Queue>)> {
		let (q, rate, rtt, prekey, mode) = {
			let st = self.st();
			if rec.is_some_and(|r| !st.holds(to, r)) {
				bail!("{to} is no longer the node this message was queued for")
			}
			let chosen = match hop {
				Hop::Best => None,
				Hop::Around => st.alt_hop(self.me(), to),
				Hop::Back(link) => st.links.get(&link),
			};
			let l = chosen
				.or_else(|| st.first_hop(to))
				.ok_or_else(|| anyhow!("no route to {to}"))?;
			let pk = st
				.prekey_of(to, now_ms())
				.ok_or_else(|| anyhow!("no prekey for {to} yet"))?;
			let (rate, rtt) = (l.stats.rate(), l.stats.rtt());
			(l.queue.clone(), rate, rtt, pk, st.cfg.mesh.compression.clone())
		};
		let rate = plan_rate(
			rate,
			rtt,
			self.inner.hints.lock().unwrap_or_else(|e| e.into_inner()).get(to),
		);
		let (identity, me, to) = (self.inner.identity.clone(), self.me().to_string(), to.to_string());
		let big = body.len() >= BLOCKING_SEAL;
		let work = move || -> Result<Vec<u8>> {
			let codec = sc_proto::compress::choose(&mode, &body, rate);
			let sealed = sc_proto::crypto::seal(&prekey, id, &me, &to, kind, &body, codec)?;
			encode(&Frame::Envelope(identity.reseal(
				id,
				Dest::Node(to),
				kind::SEALED,
				sealed,
			)?))
		};
		let b = if big {
			tokio::task::spawn_blocking(work).await??
		} else {
			work()?
		};
		Ok((b, q))
	}

	/// Take an incoming link (from `shared-compute link` through the local API). `claimed` is the peer name the
	/// transport says it is; the handshake decides.
	pub fn accept(&self, conn: Conn, claimed: String) {
		let m = self.clone();
		tokio::spawn(async move {
			let claimed = (!claimed.is_empty()).then_some(claimed);
			m.run_link(conn, claimed, false, None).await;
		});
	}

	/// Take an incoming link from a listener open to the network: `pending` (its slot among the connections still
	/// unauthenticated) is dropped once the handshake is over, whatever its outcome, which has less time than
	/// other links' handshakes.
	pub fn accept_pending(&self, conn: Conn, pending: impl Send + 'static) {
		let m = self.clone();
		tokio::spawn(async move {
			m.run_link(conn, None, false, Some(Box::new(pending))).await;
		});
	}

	/// Use a byte stream this side opened to `peer` (a transport made outside the mesh's own dialer, tests).
	/// It counts as dialed by this node for the one-link-per-pair rule; a refused identity stops dialing `peer`.
	pub fn attach_dialed(&self, conn: Conn, peer: String) {
		let m = self.clone();
		tokio::spawn(async move {
			if let End::Rejected(why) = m.run_link(conn, Some(peer.clone()), true, None).await
				&& let Some(d) = m.st().dials.get_mut(&peer)
			{
				d.stopped = true;
				d.error = Some(why);
			}
		});
	}

	/// Every known node, this one included (hops 0), with online state and what it may do here.
	pub fn nodes(&self) -> Vec<NodeStatus> {
		let hb = self.inner.heartbeat.borrow().clone();
		let st = self.st();
		let now = now_ms();
		let mut me = st.self_info.clone();
		if hb != Heartbeat::default() {
			me.load = hb.load;
			me.slots = hb.slots;
		}
		me.links = st.link_names();
		let mut out = vec![NodeStatus {
			info: me,
			online: true,
			hops: Some(0),
			last_seen_ms: now,
			allow: ALL.iter().map(Permission::to_string).collect(),
			send: ALL_GRANTS.iter().map(Grant::to_string).collect(),
			path: None,
			group: None,
			introduced_by: None,
		}];
		for name in self.known_names(&st) {
			let Some(key) = st.key_of(&name) else { continue };
			let node = st.nodes.get(&name);
			let mut info = node.and_then(|n| n.info.clone()).unwrap_or_else(|| NodeInfo {
				name: name.clone(),
				key: key.as_bytes().to_vec(),
				..Default::default()
			});
			// 13 KB nobody asking the local API needs.
			info.prekeys.clear();
			if let Some(n) = node {
				if let Some(hb) = n.hb.as_ref().filter(|_| n.hb_ts >= n.info_ts) {
					info.load = hb.load.clone();
					info.slots = hb.slots.clone();
				}
				info.links = n.links.clone();
			}
			out.push(NodeStatus {
				info,
				online: node.is_some_and(|n| st.online(n, now)),
				hops: st
					.routes
					.get(&name)
					.filter(|_| st.reachable.contains(&name))
					.map(|r| r.hops),
				last_seen_ms: node.map_or(0, |n| n.last_seen_ms),
				allow: st.allow_of(&name).iter().map(Permission::to_string).collect(),
				send: st.send_of(&name).iter().map(Grant::to_string).collect(),
				path: st
					.first_hop(&name)
					.filter(|_| st.reachable.contains(&name))
					.map(|l| path_of(&l.stats)),
				group: st.scope_of(&name).map(str::to_string),
				introduced_by: match st.cfg.peer(&name) {
					Some(_) => None,
					None => st.introduced.get(&name).map(|i| i.by.clone()),
				},
			});
		}
		out
	}

	/// Shortest round trip (ms) and backed-up throughput (KiB/s) of every live link.
	pub fn link_stats(&self) -> Vec<(String, Option<u32>, Option<u64>)> {
		let st = self.st();
		let mut v: Vec<_> = st
			.links
			.values()
			.map(|l| {
				let p = path_of(&l.stats);
				(l.peer.clone(), p.rtt_ms, p.rate_kib_s)
			})
			.collect();
		v.sort();
		v
	}

	/// Path facts the daemon classified (by node). A `metered` or `relayed` path gets the slowest compression
	/// tier whatever its measured rate; a `remote` one at most the 4-40 MB/s tier until measured.
	pub fn set_path_hints(&self, hints: BTreeMap<String, PathInfo>) {
		*self.inner.hints.lock().unwrap_or_else(|e| e.into_inner()) = hints;
	}

	/// Every known node's latest presence (from its heartbeat) and whether it is online; this node first.
	pub fn presence(&self) -> Vec<(String, Presence, bool)> {
		let mine = self.inner.heartbeat.borrow().presence.clone();
		let st = self.st();
		let now = now_ms();
		let mut out = vec![(self.me().to_string(), mine, true)];
		for name in self.known_names(&st) {
			let node = st.nodes.get(&name);
			let p = node
				.and_then(|n| n.hb.as_ref())
				.map(|h| h.presence.clone())
				.unwrap_or_default();
			out.push((name, p, node.is_some_and(|n| st.online(n, now))));
		}
		out
	}

	/// Every other known node's uplink (`metered` included) from its latest heartbeat, default until one arrives.
	pub fn net_info(&self) -> Vec<(String, NetInfo)> {
		let st = self.st();
		self.known_names(&st)
			.into_iter()
			.map(|name| {
				let net = st.nodes.get(&name).and_then(|n| n.hb.as_ref()).map(|h| h.net.clone());
				(name, net.unwrap_or_default())
			})
			.collect()
	}

	fn known_names(&self, st: &State) -> BTreeSet<String> {
		st.cfg
			.peers
			.iter()
			.map(|p| p.name.clone())
			.chain(st.introduced.keys().cloned())
			.collect()
	}

	/// The group `node` is in here, `None` for this node's own mesh (and nodes it does not know).
	pub fn group_of(&self, node: &str) -> Option<String> {
		self.st().scope_of(node).map(String::from)
	}

	/// This node's card for the join exchange on `ch`, signed for it ([`invite::Card::signed`]).
	pub fn join_card<S>(&self, ch: &invite::Channel<S>, tcp: Option<String>) -> invite::Card {
		invite::Card::signed(&self.inner.identity, tcp, ch)
	}

	/// Whether this node may send `g` to `node` (always to itself).
	pub fn may_send(&self, node: &str, g: Grant) -> bool {
		node == self.me() || self.st().send_of(node).contains(&g)
	}

	/// Whether `node` is reachable now: a route exists and its prekey is known, so a unicast can be sealed to it.
	pub fn reachable(&self, node: &str) -> bool {
		node == self.me() || self.st().reachable.contains(node)
	}

	/// Live links and configured peers without one.
	pub fn links(&self) -> (Vec<LinkStatus>, Vec<LinkStatus>) {
		let st = self.st();
		let mut up: Vec<LinkStatus> = st
			.links
			.values()
			.map(|l| LinkStatus {
				peer: l.peer.clone(),
				direction: if l.dialer == self.me() { "dialed" } else { "accepted" }.into(),
				since_ms: l.since_ms,
				error: None,
				stopped: false,
			})
			.collect();
		up.sort_by(|a, b| a.peer.cmp(&b.peer));
		let down = st
			.cfg
			.peers
			.iter()
			.filter(|p| st.link_to(&p.name).is_none())
			.map(|p| {
				let d = st.dials.get(&p.name);
				LinkStatus {
					peer: p.name.clone(),
					direction: if p.dial.is_some() { "dialed" } else { "" }.into(),
					since_ms: d.map_or(0, |d| d.since_ms),
					error: d.and_then(|d| d.error.clone()),
					stopped: d.is_some_and(|d| d.stopped),
				}
			})
			.collect();
		(up, down)
	}

	/// Dial a peer again after an authentication failure stopped it.
	pub fn retry(&self, peer: &str) {
		if let Some(d) = self.st().dials.get_mut(peer) {
			d.stopped = false;
			d.error = None;
			d.wake.notify_one();
		}
	}

	/// Apply a re-read config (peers, policy) without dropping links that are still allowed.
	pub fn reload(&self, cfg: Arc<Config>) {
		let events = {
			let mut st = self.st();
			st.cfg = cfg;
			st.recompute_trust(self.me());
			self.sync_dialers(&mut st);
			st.recompute(self.me())
		};
		// Groups may have changed what each scope is told.
		self.inner.links_changed.notify_one();
		let m = self.clone();
		tokio::spawn(async move { m.emit(events).await });
	}

	/// Close every link cleanly.
	pub async fn shutdown(&self) {
		self.inner.shutdown.send_replace(true);
		let qs: Vec<Arc<Queue>> = self.st().links.values().map(|l| l.queue.clone()).collect();
		for q in qs {
			q.close("shutdown");
		}
		let _ = tokio::time::timeout(Duration::from_secs(3), async {
			while !self.st().links.is_empty() {
				tokio::time::sleep(Duration::from_millis(20)).await;
			}
		})
		.await;
	}

	/// Peers found on the local network (name to `host:port` of their TCP listener). Each is dialed there before
	/// its configured `dial`, or there only when it has none; a failure there falls back to the configured dial.
	pub fn set_lan_addrs(&self, addrs: BTreeMap<String, String>) {
		let changed: Vec<String> = {
			let mut lan = self.lan();
			let changed: Vec<String> = addrs
				.iter()
				.filter(|(n, a)| lan.addrs.get(*n) != Some(*a))
				.map(|(n, _)| n.clone())
				.collect();
			// By time only: a record withdrawn and sent again is still skipped.
			lan.failed.retain(|_, t| t.elapsed() < LAN_RETRY);
			lan.addrs = addrs;
			changed
		};
		self.lan_changed(changed);
	}

	/// Records of other nodes found on the local network (name to record, at most [`MAX_LAN_RECORDS`]). An
	/// introduced member of a group whose record carries its key's fingerprint is dialed at that address, like a
	/// config peer without `dial`; the records are matched again whenever introductions change.
	pub fn set_lan_members(&self, mut records: BTreeMap<String, LanRecord>) {
		while records.len() > MAX_LAN_RECORDS {
			records.pop_last();
		}
		let changed: Vec<String> = {
			let mut lan = self.lan();
			let changed: Vec<String> = records
				.iter()
				.filter(|(n, r)| lan.members.get(*n) != Some(*r))
				.map(|(n, _)| n.clone())
				.collect();
			lan.failed.retain(|_, t| t.elapsed() < LAN_RETRY);
			lan.members = records;
			changed
		};
		self.lan_changed(changed);
	}

	/// Sync the dialers after a LAN change and wake those of the `changed` names.
	fn lan_changed(&self, changed: Vec<String>) {
		let mut st = self.st();
		self.sync_dialers(&mut st);
		for n in changed {
			if let Some(d) = st.dials.get(&n) {
				d.wake.notify_one();
			}
		}
	}

	fn lan(&self) -> MutexGuard<'_, Lan> {
		self.inner.lan.lock().unwrap_or_else(|e| e.into_inner())
	}

	/// `peer`'s LAN address, unless it failed within [`LAN_RETRY`].
	fn lan_addr(&self, peer: &str) -> Option<String> {
		let lan = self.lan();
		let failed = lan.failed.get(peer).is_some_and(|t| t.elapsed() < LAN_RETRY);
		lan.addrs
			.get(peer)
			.or_else(|| lan.matched.get(peer))
			.filter(|_| !failed)
			.cloned()
	}

	/// Make the dial loops match the config, the introductions and the LAN addresses: start new ones, re-arm
	/// changed ones, let removed ones end. Call it whenever any of them changes.
	fn sync_dialers(&self, st: &mut State) {
		let (lan, members) = {
			let l = self.lan();
			(l.addrs.keys().cloned().collect::<BTreeSet<String>>(), l.members.clone())
		};
		// Group members only: the owner's own introduced nodes keep reaching each other through their introducer.
		let matched: BTreeMap<String, (String, PublicKey)> = members
			.into_iter()
			.filter_map(|(name, r)| {
				let i = st.introduced.get(&name).filter(|i| i.group.is_some())?;
				let ok = st.cfg.peer(&name).is_none() && fingerprint(&i.key) == r.fp;
				ok.then(|| (name, (r.addr, i.key.clone())))
			})
			.take(MAX_MEMBER_DIALS)
			.collect();
		self.lan().matched = matched.iter().map(|(n, (a, _))| (n.clone(), a.clone())).collect();
		let mut wanted: BTreeMap<String, (Option<DialSpec>, PublicKey)> = st
			.cfg
			.peers
			.iter()
			.filter(|p| p.dial.is_some() || lan.contains(&p.name))
			.map(|p| (p.name.clone(), (p.dial.clone(), p.key.clone())))
			.collect();
		for (name, (_, key)) in matched {
			wanted.entry(name).or_insert((None, key));
		}
		st.dials.retain(|name, d| {
			let keep = wanted.contains_key(name);
			if !keep {
				d.wake.notify_one();
			}
			keep
		});
		for (name, (spec, key)) in wanted {
			match st.dials.get_mut(&name) {
				Some(d) if d.spec == spec && d.key == key => {}
				Some(d) => {
					(d.spec, d.key, d.stopped, d.error) = (spec, key, false, None);
					d.wake.notify_one();
				}
				None => {
					let gen_ = self.inner.next_id.fetch_add(1, Ordering::Relaxed);
					let d = Dialer {
						gen_,
						spec,
						key,
						stopped: false,
						error: None,
						since_ms: now_ms(),
						wake: Arc::new(Notify::new()),
					};
					st.dials.insert(name.clone(), d);
					tokio::spawn(self.clone().dial_loop(name, gen_));
				}
			}
		}
	}

	async fn dial_loop(self, name: String, gen_: u64) {
		let mut shutdown = self.inner.shutdown.subscribe();
		let mut backoff = Backoff::new(BACKOFF_MIN, BACKOFF_MAX);
		let config_dir = self.inner.paths.config_dir.display().to_string();
		loop {
			if *shutdown.borrow() {
				return;
			}
			let (spec, wake, idle) = {
				let st = self.st();
				let Some(d) = st.dials.get(&name).filter(|d| d.gen_ == gen_) else {
					return;
				};
				(d.spec.clone(), d.wake.clone(), d.stopped || st.link_to(&name).is_some())
			};
			let lan = self.lan_addr(&name);
			if idle || (spec.is_none() && lan.is_none()) {
				tokio::select! {
					_ = wake.notified() => {}
					_ = tokio::time::sleep(Duration::from_secs(5)) => {}
					_ = stopped(&mut shutdown) => return,
				}
				continue;
			}
			let vars = [
				("self", self.me()),
				("peer", name.as_str()),
				("config", config_dir.as_str()),
			];
			let mut end = None;
			if let Some(addr) = lan {
				end = match sc_transport::dial(&DialSpec::Tcp(addr.clone()), &vars).await {
					Ok(conn) => {
						let t = Instant::now();
						let e = self.run_link(conn, Some(name.clone()), true, None).await;
						if t.elapsed() >= STABLE {
							backoff.reset();
						}
						match e {
							End::Closed(m) => Some(End::Closed(m)),
							// The right node answered and does not know this one yet: the address is good.
							End::Unknown(m) => Some(End::Failed(format!("{addr} (found on the local network): {m}"))),
							// What the LAN says is a hint: a wrong key or a failure there never stops the dial.
							End::Rejected(m) | End::Failed(m) => {
								self.lan().failed.insert(name.clone(), Instant::now());
								Some(End::Failed(format!("{addr} (found on the local network): {m}")))
							}
						}
					}
					Err(e) => {
						debug!(peer = %name, "local network dial failed: {e}");
						self.lan().failed.insert(name.clone(), Instant::now());
						spec.is_none().then(|| End::Failed(e.to_string()))
					}
				};
			}
			let end = match (end, spec) {
				(Some(e), _) => e,
				(None, None) => End::Failed("no dial".into()),
				(None, Some(spec)) => match sc_transport::dial(&spec, &vars).await {
					Err(DialError::Auth(m)) => End::Rejected(m),
					Err(e) => End::Failed(e.to_string()),
					Ok(conn) => {
						let t = Instant::now();
						let end = self.run_link(conn, Some(name.clone()), true, None).await;
						if t.elapsed() >= STABLE {
							backoff.reset();
						}
						end
					}
				},
			};
			{
				let mut st = self.st();
				let Some(d) = st.dials.get_mut(&name).filter(|d| d.gen_ == gen_) else {
					return;
				};
				d.since_ms = now_ms();
				match &end {
					End::Rejected(m) => {
						warn!(peer = %name, "authentication refused ({m}); not dialing again until the config changes or a retry");
						(d.stopped, d.error) = (true, Some(format!("authentication refused: {m}")));
					}
					End::Failed(m) | End::Unknown(m) => {
						debug!(peer = %name, "dial failed: {m}");
						d.error = Some(m.clone());
					}
					End::Closed(m) => d.error = (m != "duplicate").then(|| m.clone()),
				}
			}
			if matches!(end, End::Rejected(_)) {
				continue;
			}
			tokio::select! {
				_ = tokio::time::sleep(backoff.next_delay()) => {}
				_ = wake.notified() => {}
				_ = stopped(&mut shutdown) => return,
			}
		}
	}

	/// Noise `XXpsk3` (the dialer initiates), after the dialer's [`link::LINK_MAGIC`]. The dialer's first message
	/// carries a fresh ML-KEM-1024 key, the responder's the ciphertext to it, and its shared secret becomes the PSK.
	/// Each side's identity message carries a [`LinkHello`] binding its Noise static key and that ciphertext to its
	/// identity; the responder's first transport frame is its verdict (`Ping` or `Close`).
	async fn handshake(
		&self,
		r: &mut BoxRead,
		w: &mut BoxWrite,
		expect: Option<&str>,
		initiator: bool,
	) -> Result<Secured, HsError> {
		let params: snow::params::NoiseParams = NOISE_PARAMS.parse().map_err(failed)?;
		// Fresh for every handshake: the identity signature binds it, nothing pins it.
		let keys = snow::Builder::new(params.clone()).generate_keypair().map_err(failed)?;
		let b = snow::Builder::new(params).prologue(NOISE_PROLOGUE).map_err(failed)?;
		let b = b.local_private_key(&keys.private).map_err(failed)?;
		let mut hs = if initiator {
			b.build_initiator()
		} else {
			b.build_responder()
		}
		.map_err(failed)?;
		let mut buf = vec![0u8; link::NOISE_MSG];
		let mut out = vec![0u8; link::NOISE_MSG];
		if initiator {
			// An older node takes the magic for a length over 1 GB and hangs up; a Windows pipe fails our next write.
			fn older(e: impl std::fmt::Display) -> HsError {
				failed(format!(
					"no answer to the handshake ({e}): if the peer runs a shared-compute older than protocol {PROTO}, update it"
				))
			}
			// -> magic, e, our ML-KEM key
			let (dk, ek) = pq::link_kem().map_err(failed)?;
			w.write_all(&link::LINK_MAGIC).await.map_err(failed)?;
			let n = hs.write_message(&ek, &mut out).map_err(failed)?;
			link::write_hs(w, &out[..n]).await.map_err(older)?;
			// <- e, ee, s, es, the responder's LinkHello with the ML-KEM ciphertext
			let h = hs.get_handshake_hash().to_vec();
			let msg = link::read_hs(r).await.map_err(older)?;
			let n = hs.read_message(&msg, &mut buf).map_err(failed)?;
			// A refused responder learns nothing about us: we just hang up.
			let (peer, key, kem) = self.check_hello(&buf[..n], hs.get_remote_static(), &h, None, expect)?;
			let ss = pq::link_decaps(&dk, &kem).map_err(failed)?;
			hs.set_psk(3, &ss).map_err(failed)?;
			// -> s, se, psk, our LinkHello
			let h = hs.get_handshake_hash().to_vec();
			let n = hs
				.write_message(&self.link_hello(&keys.public, &h, &kem, false)?, &mut out)
				.map_err(failed)?;
			// A responder that refused us may already be gone; its `Close` is still there to read.
			let _ = link::write_hs(w, &out[..n]).await;
			let noise = hs.into_stateless_transport_mode().map_err(failed)?;
			// The responder's first frame is its verdict: `Close` or a `Ping`.
			let mut received = 0;
			match link::read_sealed(r, &noise, &mut received).await {
				Ok(Some(Frame::Close { reason })) if reason == "auth" => {
					Err(HsError::Rejected("refused by the peer".into()))
				}
				Ok(Some(Frame::Close { reason })) if reason == "unknown" => {
					Err(HsError::Unknown("the peer does not know this node yet".into()))
				}
				Ok(Some(Frame::Close { reason })) => Err(failed(format!("closed by the peer: {}", clip(&reason)))),
				Ok(Some(_)) => Ok(Secured {
					peer,
					key,
					noise,
					sent: 0,
					received,
				}),
				Ok(None) => Err(failed("closed during the handshake")),
				Err(e) => Err(failed(e)),
			}
		} else {
			// <- magic, e, the initiator's ML-KEM key
			let mut magic = [0u8; 4];
			r.read_exact(&mut magic).await.map_err(failed)?;
			if magic != link::LINK_MAGIC {
				return Err(failed(format!(
					"the peer speaks a protocol older than {PROTO}: update its shared-compute"
				)));
			}
			let msg = link::read_hs(r).await.map_err(failed)?;
			let n = hs.read_message(&msg, &mut buf).map_err(failed)?;
			let (kem, ss) = pq::link_encaps(&buf[..n]).map_err(failed)?;
			hs.set_psk(3, &ss).map_err(failed)?;
			// -> e, ee, s, es, our LinkHello with the ML-KEM ciphertext
			let h = hs.get_handshake_hash().to_vec();
			let n = hs
				.write_message(&self.link_hello(&keys.public, &h, &kem, true)?, &mut out)
				.map_err(failed)?;
			link::write_hs(w, &out[..n]).await.map_err(failed)?;
			// <- s, se, psk, the initiator's LinkHello
			let h = hs.get_handshake_hash().to_vec();
			let msg = link::read_hs(r).await.map_err(failed)?;
			let n = hs.read_message(&msg, &mut buf).map_err(failed)?;
			let checked = self.check_hello(&buf[..n], hs.get_remote_static(), &h, Some(&kem), expect);
			let noise = hs.into_stateless_transport_mode().map_err(failed)?;
			let mut sent = 0;
			let verdict = match &checked {
				Ok(_) => Frame::Ping(0),
				Err(HsError::Unknown(_)) => Frame::Close {
					reason: "unknown".into(),
				},
				Err(_) => Frame::Close { reason: "auth".into() },
			};
			let wire = encode(&verdict)
				.and_then(|b| link::seal_frame(&noise, &mut sent, &b))
				.map_err(failed)?;
			let wrote = w.write_all(&wire).await.and(w.flush().await);
			let (peer, key, _) = checked?;
			wrote.map_err(failed)?;
			Ok(Secured {
				peer,
				key,
				noise,
				sent,
				received: 0,
			})
		}
	}

	/// This side's handshake payload: `Hello`, the identity signature over the Noise static key, hash `h` and the
	/// ML-KEM ciphertext `kem` (which the responder also sends), and the migration statement.
	fn link_hello(&self, noise_static: &[u8], h: &[u8], kem: &[u8], send_kem: bool) -> Result<Vec<u8>, HsError> {
		let hello = Hello {
			proto: PROTO,
			name: self.me().into(),
			key: self.inner.key.as_bytes().to_vec(),
			nonce: [0; 32],
			features: Vec::new(),
			software: SOFTWARE.into(),
		};
		let sig = self.inner.identity.sign(&noise_bind_message(noise_static, h, kem));
		let kem = if send_kem { kem.to_vec() } else { Vec::new() };
		let migration = self.inner.identity.migration();
		to_cbor(&LinkHello {
			hello,
			sig,
			kem,
			migration,
		})
		.map_err(failed)
	}

	/// Check the peer's handshake payload: the identity key signed this handshake's Noise static key and ML-KEM
	/// ciphertext (`kem`, or for the dialer the one in the payload), and that identity is a known node under the name
	/// it gives (and the name the transport claimed). A config peer still held under its protocol 2 key is pinned to
	/// the presented key when the old key's statement names it. Returns the peer, its key and the payload's `kem`.
	fn check_hello(
		&self,
		payload: &[u8],
		remote_static: Option<&[u8]>,
		h: &[u8],
		kem: Option<&[u8]>,
		expect: Option<&str>,
	) -> Result<(String, PublicKey, Vec<u8>), HsError> {
		let lh: LinkHello = from_cbor(payload).map_err(|_| failed("undecodable handshake payload"))?;
		let rs = remote_static.ok_or_else(|| failed("no Noise static key"))?;
		if lh.hello.proto != PROTO {
			return Err(failed(format!("protocol {} is not {PROTO}", lh.hello.proto)));
		}
		let key = PublicKey::from_slice(&lh.hello.key)
			.ok()
			.filter(|k| !k.is_legacy())
			.ok_or_else(|| failed("no v2 identity key"))?;
		if key
			.verify(&noise_bind_message(rs, h, kem.unwrap_or(&lh.kem)), &lh.sig)
			.is_err()
		{
			return Err(HsError::Rejected(format!(
				"{} did not bind its link key",
				shown(&lh.hello.name)
			)));
		}
		let name = lh.hello.name;
		if name == self.me() || expect.is_some_and(|e| e != name) {
			return Err(HsError::Rejected(format!("{} is not the name expected", shown(&name))));
		}
		let mut st = self.st();
		if st.key_of(&name) == Some(&key) || self.pin(&mut st, &name, &key, &lh.migration) {
			return Ok((name, key, lh.kem));
		}
		let held = st.key_of(&name);
		// A known key under another name contradicts any name it claims: that verdict says nothing about the name.
		if let Some(other) = st.name_of_key(&key).filter(|n| *n != name) {
			return Err(HsError::Rejected(format!(
				"{} is known here as {}",
				shown(&name),
				shown(other)
			)));
		}
		match held {
			// To a key it does not know, a name another key holds must look like a name nobody holds, or anyone
			// reaching a listener could test which names exist here; a transport that named the peer vouches for it.
			Some(_) if expect.is_none() => Err(HsError::Unknown(format!("{} presented another key", shown(&name)))),
			Some(_) => Err(HsError::Rejected(format!("{} presented another key", shown(&name)))),
			None => Err(HsError::Unknown(format!("{} is not known here", shown(&name)))),
		}
	}

	/// Replace config peer `name`'s protocol 2 key with `key` when the old key's `statement` names it: in memory at
	/// once, then in `config.toml`, and the daemon is told to reload. Only ever from a protocol 2 key to a v2 key.
	fn pin(&self, st: &mut State, name: &str, key: &PublicKey, statement: &[u8]) -> bool {
		let Some(i) = st.cfg.peers.iter().position(|p| p.name == name) else {
			return false;
		};
		if st.cfg.peers[i].key.verify_migration(key, statement).is_err() {
			return false;
		}
		let mut cfg = (*st.cfg).clone();
		cfg.peers[i].key = key.clone();
		st.cfg = Arc::new(cfg);
		// Under the state lock, so two pins never write the file at once. A reload of a file left unchanged would
		// undo the pin, so the daemon hears of it only once the file has it.
		match Config::set_peer_key(&self.inner.paths, name, key) {
			Ok(true) => {
				info!(peer = %name, "pinned its v2 key, which its protocol 2 key signed");
				let (tx, name) = (self.inner.events.clone(), name.to_string());
				tokio::spawn(async move { tx.send(MeshEvent::KeyPinned(name)).await });
			}
			Ok(false) => warn!(peer = %name, "pinned its v2 key until the daemon restarts: not in config.toml"),
			Err(e) => warn!(peer = %name, "pinned its v2 key until the daemon restarts; config.toml: {e:#}"),
		}
		true
	}

	/// One link from handshake to close. Returns how it ended. `pending` is released when the handshake is over.
	async fn run_link(&self, conn: Conn, expect: Option<String>, dialed: bool, pending: Option<Box<dyn Send>>) -> End {
		let Conn {
			mut reader,
			mut writer,
			label,
			child,
			stderr_tail,
		} = conn;
		let hs = tokio::time::timeout(
			if pending.is_some() {
				PENDING_HANDSHAKE
			} else {
				HANDSHAKE
			},
			self.handshake(&mut reader, &mut writer, expect.as_deref(), dialed),
		)
		.await;
		drop(pending);
		let Secured {
			peer,
			key,
			noise,
			sent,
			mut received,
		} = match hs {
			Ok(Ok(p)) => p,
			Ok(Err(HsError::Rejected(m))) => {
				warn!(link = %label, "link refused: {m}");
				return End::Rejected(m);
			}
			Ok(Err(HsError::Unknown(m))) => {
				info!(link = %label, "link refused for now: {m}");
				return End::Unknown(m);
			}
			failed => {
				let msg = match failed {
					Ok(Err(HsError::Failed(m))) => m,
					_ => "handshake timed out".into(),
				};
				drop((reader, writer));
				let mut c =
					sc_transport::from_halves(Box::new(tokio::io::empty()), Box::new(tokio::io::sink()), &label);
				(c.child, c.stderr_tail) = (child, stderr_tail);
				return match c.diagnose().await {
					Some(DialError::Auth(m)) => End::Rejected(m),
					Some(e) => End::Failed(e.to_string()),
					None => End::Failed(msg),
				};
			}
		};

		let id = self.inner.next_id.fetch_add(1, Ordering::Relaxed);
		let queue = Queue::new();
		let stats = Arc::new(link::Stats::default());
		let noise = Arc::new(noise);
		let dialer = if dialed { self.me().to_string() } else { peer.clone() };
		let admitted = {
			let mut st = self.st();
			let winner = self.me().min(peer.as_str()).to_string();
			let old = st
				.links
				.iter()
				.find(|(_, l)| l.peer == peer)
				.map(|(i, l)| (*i, l.dialer.clone()));
			// Both ends apply the same rule, so they keep the same link.
			let lose = old.as_ref().is_some_and(|(_, d)| *d == winner && dialer != winner);
			if !lose {
				if let Some((i, _)) = old
					&& let Some(l) = st.links.remove(&i)
				{
					l.queue.close("duplicate");
				}
				let since_ms = now_ms();
				st.links.insert(
					id,
					Link {
						peer: peer.clone(),
						key,
						dialer,
						since_ms,
						queue: queue.clone(),
						stats: stats.clone(),
					},
				);
				// Our own NodeInfo first, then the others in introduction order, so the introductions in each
				// precede the nodes they introduce: a node not known yet would drop its NodeInfo. All of it as
				// the peer's scope sees it.
				let scope = st.scope_of(&peer).map(str::to_string);
				if let Some(e) = st.self_envs.get(&scope).cloned() {
					let _ = queue.push_frame(&Frame::Envelope(Envelope { ttl: 1, ..e }), Class::Control);
				}
				for n in st.intro_order(self.me()) {
					if let Some(e) = st
						.nodes
						.get(&n)
						.filter(|node| n != peer && st.online(node, since_ms) && st.scope_of(&n) == scope.as_deref())
						.and_then(|node| node.info_env.clone())
					{
						let _ = queue.push_frame(&Frame::Envelope(Envelope { ttl: 1, ..e }), Class::Gossip);
					}
				}
				Some(st.recompute(self.me()))
			} else {
				None
			}
		};
		let Some(events) = admitted else {
			let mut n = sent;
			if let Ok(wire) = encode(&Frame::Close {
				reason: "duplicate".into(),
			})
			.and_then(|b| link::seal_frame(&noise, &mut n, &b))
			{
				let _ = writer.write_all(&wire).await;
				let _ = writer.flush().await;
			}
			return End::Closed("duplicate".into());
		};
		info!(peer = %peer, link = %label, "link up");
		let mut writer_task = tokio::spawn(write_loop(queue.clone(), writer, noise.clone(), sent, stats.clone()));
		self.inner.links_changed.notify_one();
		self.emit(events).await;
		let last_rx = Arc::new(AtomicU64::new(now_ms()));
		let busy = Arc::new(AtomicBool::new(false));
		let ka = tokio::spawn(keepalive(queue.clone(), last_rx.clone(), busy.clone()));
		let mut closed = queue.closed.subscribe();
		let mut shutdown = self.inner.shutdown.subscribe();
		let end = loop {
			let f = tokio::select! {
				f = link::read_sealed(&mut reader, &noise, &mut received) => f,
				r = closed_reason(&mut closed) => break End::Closed(r),
				_ = stopped(&mut shutdown) => break End::Closed("shutdown".into()),
			};
			last_rx.store(now_ms(), Ordering::Relaxed);
			match f {
				Ok(Some(Frame::Envelope(e))) => {
					busy.store(true, Ordering::Relaxed);
					self.on_envelope(id, e).await;
					busy.store(false, Ordering::Relaxed);
				}
				Ok(Some(Frame::Ping(n))) => {
					let _ = queue.push_frame(&Frame::Pong(n), Class::Control);
				}
				Ok(Some(Frame::Pong(sent_ms))) => {
					let rtt = now_ms().saturating_sub(sent_ms);
					if sent_ms > 0 && rtt < 600_000 {
						stats.note_rtt(rtt);
					}
				}
				Ok(Some(Frame::Ack { .. })) => {}
				Ok(Some(Frame::Close { reason })) if reason == "auth" => {
					break End::Rejected("refused by the peer".into());
				}
				Ok(Some(Frame::Close { reason })) => break End::Closed(clip(&reason)),
				Ok(Some(Frame::Hello(_) | Frame::Auth(_))) => {
					break End::Failed("handshake frame on a live link".into());
				}
				Ok(None) => break End::Closed("end of stream".into()),
				Err(e) => break End::Failed(e.to_string()),
			}
		};
		queue.close(match &end {
			End::Rejected(_) => "auth",
			End::Failed(_) | End::Unknown(_) => "error",
			End::Closed(r) => r.as_str(),
		});
		ka.abort();
		let events = {
			let mut st = self.st();
			if st.links.remove(&id).is_some() {
				if !dialed && let Some(d) = st.dials.get(&peer) {
					d.wake.notify_one();
				}
				self.inner.links_changed.notify_one();
				st.recompute(self.me())
			} else {
				Vec::new()
			}
		};
		self.emit(events).await;
		if tokio::time::timeout(Duration::from_secs(2), &mut writer_task)
			.await
			.is_err()
		{
			writer_task.abort();
		}
		match &end {
			End::Closed(r) | End::Failed(r) | End::Unknown(r) | End::Rejected(r) => {
				info!(peer = %peer, "link down: {r}")
			}
		}
		drop(child);
		end
	}

	async fn on_envelope(&self, link: u64, env: Envelope) {
		if env.ttl == 0 || env.ttl > MAX_TTL {
			return;
		}
		let s = match decode(&env) {
			Ok(s) => s,
			Err(e) => {
				debug!("dropped an envelope: {e}");
				return;
			}
		};
		if s.from == self.me() {
			return;
		}
		let Some(key) = self.signer(&s, &env) else {
			return debug!(from = %shown(&s.from), "dropped an envelope from an unknown node or with a bad signature");
		};
		let now = now_ms();
		// Only from a node of the link's own scope: a group peer cannot pass on traffic of nodes outside its group,
		// nor this node's own mesh hear a group through another of its machines.
		let known = {
			let st = self.st();
			let link_scope = st.links.get(&link).map(|l| st.scope_of(&l.peer));
			let ok = st.key_of(&s.from) == Some(&key) && link_scope == Some(st.scope_of(&s.from));
			let to_scope = match &s.to {
				Dest::Node(n) if n != self.me() => st.key_of(n).map(|_| st.scope_of(n) == st.scope_of(&s.from)),
				_ => Some(true),
			};
			let rights = (
				st.allow_of(&s.from),
				st.sandboxed(&s.from),
				st.scope_of(&s.from).map(String::from),
			);
			ok.then_some((rights, to_scope == Some(true)))
		};
		let Some(((allow, sandbox, group), same_scope)) =
			known.filter(|((a, _, _), _)| a.contains(&Permission::Message))
		else {
			debug!(from = %shown(&s.from), "dropped an envelope from an unknown or unpermitted node");
			return;
		};
		if !fresh(s.ts_ms, now) {
			debug!(from = %s.from, "dropped a stale or future envelope");
			return;
		}
		if let Dest::Node(n) = &s.to
			&& *n != self.me()
		{
			if s.kind != kind::SEALED {
				return debug!(from = %s.from, "dropped an unsealed unicast to relay");
			}
			if !same_scope {
				return debug!(from = %s.from, "dropped a unicast to a node of another scope or none");
			}
			// Relays keep no ids: an origin re-sends with the same id, and an earlier copy may have died here.
			self.forward(n, env, s.kind).await;
			return;
		}
		let to_me = s.to != Dest::Broadcast;
		if class_of(s.kind) == Class::Gossip {
			if to_me || s.ts_ms.saturating_add(GOSSIP_MAX_AGE_MS) < now {
				return;
			}
			let Some(events) = self.on_gossip(&s, &env, key) else {
				return;
			};
			self.emit(events).await;
			// The origin's own links had its heartbeat from it; at about 5 KB a copy, relays skip them.
			let skip = match s.kind {
				kind::HEARTBEAT => {
					let st = self.st();
					let links = st.nodes.get(&s.from).map(|n| &n.links[..]).unwrap_or_default();
					[links, std::slice::from_ref(&s.from)].concat()
				}
				_ => Vec::new(),
			};
			self.flood(env, Some(link), Class::Gossip, &s.from, &skip).await;
			return;
		}
		// Opened before the duplicate check, so a copy sealed to a prekey we lack cannot hide its re-sealed resend.
		let (k, body) = match (to_me, s.kind == kind::SEALED) {
			(true, true) => match self.unseal(&s) {
				Ok(x) => x,
				Err(e) => {
					debug!(from = %s.from, "dropped a sealed envelope: {e}");
					return;
				}
			},
			// Before the seen ids and the flood: a broadcast of any other kind costs nobody anything.
			(false, false) if broadcast_kind(s.kind) => (s.kind, s.body.clone()),
			(false, false) => return debug!(from = %s.from, kind = s.kind, "dropped a broadcast of a unicast kind"),
			(true, false) => return debug!(from = %s.from, "dropped an unsealed unicast"),
			(false, true) => return,
		};
		if !self.inner.store.seen_insert(s.id, s.ts_ms, &s.from) {
			if to_me && k != kind::E2E_ACK {
				self.ack(&s, link).await;
			}
			return;
		}
		if !to_me {
			self.flood(env, Some(link), class_of(k), &s.from, &[]).await;
		}
		if k == kind::E2E_ACK {
			if to_me && let Ok(a) = from_cbor::<E2eAck>(&body) {
				self.on_e2e_ack(&s.from, a.id);
			}
			return;
		}
		if to_me {
			self.ack(&s, link).await;
		}
		let d = Delivery {
			id: s.id,
			from: s.from,
			kind: k,
			body,
			allow,
			sandbox,
			group,
		};
		let _ = self.inner.events.send(MeshEvent::Delivery(d)).await;
	}

	/// The key that signed `env`, when it is the one this node holds for its origin; looked up before the costly
	/// check. A config peer still held under its protocol 2 key is pinned to the key its `NodeInfo` carries a
	/// statement for, so nodes that never link to each other move to v2 too.
	fn signer(&self, s: &Signed, env: &Envelope) -> Option<PublicKey> {
		let held = self.st().key_of(&s.from)?.clone();
		if !held.is_legacy() {
			return open(env, &held).ok().map(|_| held);
		}
		if s.kind != kind::NODE_INFO {
			return None;
		}
		let info: NodeInfo = from_cbor(&s.body).ok()?;
		let key = PublicKey::from_slice(&info.key).ok().filter(|_| info.name == s.from)?;
		open(env, &key).ok()?;
		let mut st = self.st();
		(st.key_of(&s.from) == Some(&key) || self.pin(&mut st, &s.from, &key, &info.migration)).then_some(key)
	}

	/// Open a sealed body addressed to this node with the prekey it names.
	fn unseal(&self, s: &Signed) -> Result<(u16, Vec<u8>)> {
		let sealed: Sealed = from_cbor(&s.body)?;
		let secret = self
			.inner
			.prekeys
			.lock()
			.unwrap_or_else(|e| e.into_inner())
			.secret(sealed.prekey);
		let secret = secret.ok_or_else(|| anyhow!("sealed to a prekey this node does not have"))?;
		sc_proto::crypto::open_sealed(&secret, s.id, &s.from, self.me(), &sealed)
	}

	/// Take a newer `NodeInfo` or `Heartbeat`; `None` when it is not newer than what we have (a duplicate).
	fn on_gossip(&self, s: &Signed, env: &Envelope, key: PublicKey) -> Option<Vec<MeshEvent>> {
		let now = now_ms();
		let mut st = self.st();
		// Before it is stored or relayed. The sender is signed in, so one line per node says it.
		if s.kind == kind::NODE_INFO && s.body.len() > st.max_node_info {
			if st.intro_warned.len() >= 4096 {
				st.intro_warned.clear();
			}
			if st.intro_warned.insert((s.from.clone(), "node info".into())) {
				warn!(from = %shown(&s.from), size = s.body.len(), "refused a node info over {} bytes", st.max_node_info);
			}
			return None;
		}
		let offline = st.offline_ms();
		let node = st.nodes.entry(s.from.clone()).or_insert_with(|| Node {
			key: key.clone(),
			info: None,
			info_env: None,
			info_ts: 0,
			hb: None,
			hb_ts: 0,
			links: Vec::new(),
			links_ts: 0,
			last_seen_ms: 0,
			prekeys: Vec::new(),
		});
		// A node that was gone may come back with a clock behind its last words.
		let back = now.saturating_sub(node.last_seen_ms) >= offline;
		let mut peers_changed = false;
		match s.kind {
			kind::NODE_INFO => {
				let mut info: NodeInfo = from_cbor(&s.body).ok()?;
				if info.name != s.from || info.key[..] != *key.as_bytes() || (s.ts_ms <= node.info_ts && !back) {
					return None;
				}
				tidy::node_info(&mut info);
				if s.ts_ms >= node.links_ts || back {
					(node.links, node.links_ts) = (info.links.clone(), s.ts_ms);
				}
				peers_changed = node.info.as_ref().map(|i| &i.peers) != Some(&info.peers);
				// Bounded before verifying: a peer could pack thousands into one frame.
				node.prekeys = info
					.prekeys
					.iter()
					.take(4)
					.filter(|p| p.valid(&key, now))
					.cloned()
					.collect();
				(node.info, node.info_env, node.info_ts) = (Some(info), Some(env.clone()), s.ts_ms);
			}
			kind::HEARTBEAT => {
				let hb: Heartbeat = from_cbor(&s.body).ok()?;
				if s.ts_ms <= node.hb_ts && !back {
					return None;
				}
				if s.ts_ms >= node.links_ts || back {
					(node.links, node.links_ts) = (hb.links.clone(), s.ts_ms);
				}
				(node.hb, node.hb_ts) = (Some(hb), s.ts_ms);
			}
			_ => return None,
		}
		node.last_seen_ms = now;
		if peers_changed {
			st.recompute_trust(self.me());
			self.sync_dialers(&mut st);
		}
		Some(st.recompute(self.me()))
	}

	fn on_e2e_ack(&self, from: &str, id: MsgId) {
		let store = &self.inner.store;
		let recs = store.outbox_due(u64::MAX);
		// Only the destination may release a record from custody, and only the key and scope it was queued for.
		let mine = {
			let st = self.st();
			recs.iter()
				.any(|r| r.id == id && r.to == Dest::Node(from.into()) && st.holds(from, r))
		};
		if mine {
			let _ = store.outbox_ack(id);
		}
	}

	/// Acknowledge to the origin, back over the link the envelope came in on: the shortest path may run through a
	/// relay that drops traffic, while that link is part of one that just delivered.
	async fn ack(&self, s: &Signed, link: u64) {
		let Ok(body) = to_cbor(&E2eAck { id: s.id }) else {
			return;
		};
		if let Ok((b, q)) = self
			.sealed(&s.from, MsgId::random(), kind::E2E_ACK, body, Hop::Back(link), None)
			.await
		{
			let _ = q.push(b, Class::Control).await;
		}
	}

	async fn forward(&self, to: &str, mut env: Envelope, k: u16) {
		if env.ttl <= 1 {
			debug!(to = %to, "ttl expired");
			return;
		}
		env.ttl -= 1;
		let q = self.st().queue_for(to);
		let Some(q) = q else {
			debug!(to = %to, "no route; dropped");
			return;
		};
		if let Ok(b) = encode(&Frame::Envelope(env)) {
			let _ = q.push(b, class_of(k)).await;
		}
	}

	/// Pass a broadcast from `origin` on to the links of its scope.
	async fn flood(&self, mut env: Envelope, except: Option<u64>, class: Class, origin: &str, skip: &[String]) {
		if env.ttl <= 1 {
			return;
		}
		env.ttl -= 1;
		let scope = self.st().scope_of(origin).map(str::to_string);
		if let Ok(b) = encode(&Frame::Envelope(env)) {
			self.flood_bytes(b, except, class, Reach::Scope(scope.as_deref()), skip)
				.await;
		}
	}

	async fn flood_bytes(&self, b: Vec<u8>, except: Option<u64>, class: Class, reach: Reach<'_>, skip: &[String]) {
		let qs: Vec<Arc<Queue>> = {
			let st = self.st();
			st.links
				.iter()
				.filter(|(i, l)| {
					Some(**i) != except
						&& !skip.contains(&l.peer)
						&& match reach {
							Reach::All => true,
							Reach::Scope(s) => st.scope_of(&l.peer) == s,
						}
				})
				.map(|(_, l)| l.queue.clone())
				.collect()
		};
		for q in qs {
			let _ = q.push(b.clone(), class).await;
		}
	}

	async fn emit(&self, events: Vec<MeshEvent>) {
		for e in events {
			if let MeshEvent::NodeUp(n) = &e {
				debug!(node = %n, "reachable");
				self.flush_outbox(Some(n)).await;
			}
			let _ = self.inner.events.send(e).await;
		}
	}

	/// Re-send outbox records that are due, or every record for `only` (a route to it just appeared).
	async fn flush_outbox(&self, only: Option<&str>) {
		let store = &self.inner.store;
		let recs = match only {
			Some(n) => store
				.outbox_due(u64::MAX)
				.into_iter()
				.filter(|r| r.to == Dest::Node(n.into()))
				.collect(),
			None => store.outbox_due(now_ms()),
		};
		for r in recs {
			let Dest::Node(to) = &r.to else {
				let _ = store.outbox_ack(r.id);
				continue;
			};
			// Waits for a route and a prekey; re-sealed to the newest prekey every time. Every other resend goes
			// around the usual relays, so one that drops traffic cannot hold a message for the whole custody time.
			let hop = if r.attempts % 2 == 1 { Hop::Around } else { Hop::Best };
			let (b, q) = match self.sealed(to, r.id, r.kind, r.body.clone(), hop, Some(&r)).await {
				Ok(x) => x,
				// Said once per time the other holder comes up, not on every resend.
				Err(e) if only.is_some() && !self.st().holds(to, &r) => {
					warn!(to = %to, "kept a message in custody: {e}");
					continue;
				}
				Err(_) => continue,
			};
			if q.push(b, Class::Control).await.is_ok() {
				let _ = store.outbox_sent(r.id, now_ms());
			}
		}
	}

	async fn gossip_loop(self, mut local: watch::Receiver<NodeInfo>) {
		let mut shutdown = self.inner.shutdown.subscribe();
		let mut local_alive = true;
		let gossip = |m: &Self| Duration::from_secs(m.st().cfg.mesh.gossip_s.max(1));
		let mut next_hb = Instant::now() + gossip(&self);
		let mut next_info = Instant::now() + INFO_EVERY;
		self.broadcast_info(false).await;
		loop {
			let force = tokio::select! {
				_ = stopped(&mut shutdown) => return,
				r = local.changed(), if local_alive => {
					local_alive = r.is_ok();
					false
				}
				_ = self.inner.links_changed.notified() => false,
				_ = tokio::time::sleep_until(next_info.into()) => {
					next_info = Instant::now() + INFO_EVERY;
					true
				}
				_ = tokio::time::sleep_until(next_hb.into()) => {
					next_hb = Instant::now() + gossip(&self);
					self.broadcast_heartbeat().await;
					continue;
				}
			};
			self.broadcast_info(force).await;
		}
	}

	async fn broadcast_info(&self, force: bool) {
		let mut info = self.inner.local.borrow().clone();
		(info.name, info.key, info.proto) = (self.me().into(), self.inner.key.as_bytes().to_vec(), PROTO);
		info.prekeys = self.inner.prekeys.lock().unwrap_or_else(|e| e.into_inner()).published();
		info.migration = self.inner.identity.migration();
		if info.software.is_empty() {
			info.software = SOFTWARE.into();
		}
		// One signed copy per scope, each sent only to that scope's links.
		let envs = {
			let mut st = self.st();
			info.links = st.link_names();
			let norms: BTreeMap<Option<String>, NodeInfo> = st
				.scopes()
				.into_iter()
				.map(|s| {
					let v = normalize(&st.scoped_info(&info, s.as_deref()));
					(s, v)
				})
				.collect();
			let changed = st.self_norms != norms;
			if !changed && !force {
				return;
			}
			if changed {
				// Time-based, so a restarted node is never behind its own last seq.
				st.self_seq = (st.self_seq + 1).max(now_ms());
			}
			(info.seq, info.ts_ms) = (st.self_seq, now_ms());
			let mut envs = BTreeMap::new();
			for s in norms.keys() {
				let v = st.scoped_info(&info, s.as_deref());
				let env = to_cbor(&v).and_then(|b| self.inner.identity.seal(Dest::Broadcast, kind::NODE_INFO, b));
				let Ok(env) = env else { return };
				envs.insert(s.clone(), env);
			}
			(st.self_info, st.self_norms, st.self_envs) = (info, norms, envs.clone());
			envs
		};
		for (scope, env) in envs {
			match encode(&Frame::Envelope(env)) {
				Ok(b) => {
					self.flood_bytes(b, None, Class::Gossip, Reach::Scope(scope.as_deref()), &[])
						.await;
				}
				Err(e) => warn!("cannot gossip this node's info: {e}"),
			}
		}
	}

	async fn broadcast_heartbeat(&self) {
		let mut hb = self.inner.heartbeat.borrow().clone();
		let scoped: Vec<(Option<String>, Heartbeat)> = {
			let st = self.st();
			(hb.seq, hb.links) = (st.self_seq, st.link_names());
			st.scopes()
				.into_iter()
				.map(|s| {
					let v = st.scoped_heartbeat(&hb, s.as_deref());
					(s, v)
				})
				.collect()
		};
		for (scope, hb) in scoped {
			let env = to_cbor(&hb).and_then(|b| self.inner.identity.seal(Dest::Broadcast, kind::HEARTBEAT, b));
			if let Ok(b) = env.and_then(|e| encode(&Frame::Envelope(e))) {
				self.flood_bytes(b, None, Class::Gossip, Reach::Scope(scope.as_deref()), &[])
					.await;
			}
		}
	}

	/// Outbox re-sends, offline expiry, store compaction.
	async fn housekeeping(self) {
		let mut shutdown = self.inner.shutdown.subscribe();
		let mut compacted: Option<Instant> = None;
		loop {
			if compacted.is_none_or(|t| t.elapsed() >= COMPACT_EVERY) {
				let days = self.st().cfg.mesh.outbox_days;
				if let Err(e) = self.inner.store.compact(days) {
					warn!("store compaction failed: {e}");
				}
				compacted = Some(Instant::now());
			}
			let rotated = self
				.inner
				.prekeys
				.lock()
				.unwrap_or_else(|e| e.into_inner())
				.maintain(&self.inner.identity, now_ms());
			match rotated {
				Ok(true) => self.inner.links_changed.notify_one(),
				Ok(false) => {}
				Err(e) => warn!("prekey rotation failed: {e}"),
			}
			self.flush_outbox(None).await;
			self.inner.store.sync();
			let events = {
				let mut st = self.st();
				if st.intro_expired(now_ms()) {
					st.recompute_trust(self.me());
					self.sync_dialers(&mut st);
				}
				st.recompute(self.me())
			};
			self.emit(events).await;
			tokio::select! {
				_ = stopped(&mut shutdown) => return,
				_ = tokio::time::sleep(Duration::from_secs(1)) => {}
			}
		}
	}
}

pub mod invite;
mod link;
mod prekeys;
#[cfg(test)]
mod tests;
pub mod tidy;
