//! The mesh: links (dialed and accepted), the handshake, the routing table, unicast forwarding, flooding,
//! gossip (`NodeInfo` on change, `Heartbeat` every interval), origin custody with end-to-end acks, and trust.
//!
//! The daemon feeds it this node's `NodeInfo` and receives what is addressed to this node as [`Delivery`]s.

use anyhow::{Result, anyhow, bail};
use link::Tally;
use sc_config::{ALL_GRANTS, Config, DialSpec, Grant, Paths, Permission, fault};
use sc_proto::api::{LinkStatus, NodeStatus};
use sc_proto::codec::{from_cbor, to_cbor};
use sc_proto::crypto::{NOISE_PARAMS, NOISE_PROLOGUE, PREKEY_MAX_AGE_MS, Sealed, noise_bind_message};
use sc_proto::pq;
use sc_proto::sign::{decode, open};
use sc_proto::{
	Beat, DEFAULT_TTL, Dest, E2eAck, Envelope, FEATURE_BEAT, FEATURE_HANDOFF_PLAN, FEATURE_JOB_ADJUST,
	FEATURE_JOB_CHECKPOINT, FEATURE_JOB_TOGETHER, FEATURE_JOB_WINDOW, FEATURE_USAGE, Frame, Heartbeat, Hello, Identity,
	LinkHello, MAX_AGE_MS, MAX_FRAME, MAX_SKEW_MS, MAX_TTL, MsgId, NetInfo, NodeInfo, PROTO, PathInfo, PreKey,
	Presence, PublicKey, SOFTWARE, Signed, Slots, kind, now_ms,
};
use sc_store::{OutboxRecord, Store};
use sc_transport::{Backoff, BoxRead, BoxWrite, Conn, DialError};
use snow::StatelessTransportState;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::sync::{Notify, Semaphore, mpsc, watch};
use tracing::{debug, info, warn};

/// Most frames waiting on one link.
pub const QUEUE_FRAMES: usize = 256;
/// Most bytes waiting on one link.
pub const QUEUE_BYTES: usize = 16 << 20;
/// Most bytes of other nodes' unicasts waiting on one link, beside its own [`QUEUE_BYTES`]: what one job has under way,
/// and its seals and signatures. Past it the relay stops reading the link they come in on, its beats and messages to
/// this node included.
const RELAY_BYTES: usize = sc_proto::JOB_WINDOW / 8 * 9;
/// The same for all links together. Once it is used up, each link still takes [`MAX_FRAME`], so those that drain go on.
const RELAY_TOTAL: usize = 128 << 20;
/// Control frames may overrun the queue limits up to this; a link that cannot drain that much is closed.
const QUEUE_HARD_BYTES: usize = 4 * QUEUE_BYTES;
const PING_EVERY: Duration = Duration::from_secs(15);
const SILENCE_MS: u64 = 45_000;
/// How long a link that may be dead (this machine changed networks, or its peer opened another one) has to answer.
const PROBE: Duration = Duration::from_secs(10);
const HANDSHAKE: Duration = Duration::from_secs(20);
/// The same for a connection from a listener open to the network: nobody known holds it yet.
const PENDING_HANDSHAKE: Duration = Duration::from_secs(10);
/// A scope with a node that takes no beats gets this node's `NodeInfo` again this often (an older node ignores one
/// older than [`GOSSIP_MAX_AGE_MS`]).
const INFO_EVERY: Duration = Duration::from_secs(600);
/// A scope whose nodes all take beats gets it again this often, so stored copies stay within [`MAX_AGE_MS`].
const INFO_REFRESH_MS: u64 = 24 * 3600 * 1000;
/// Gossip older than this is ignored, and never counts as a sign of life. A `NodeInfo` up to [`MAX_AGE_MS`] old is
/// taken from a node that takes beats once its own heartbeat names its `seq`.
const GOSSIP_MAX_AGE_MS: u64 = 30 * 60 * 1000;
/// In a scope whose nodes all take beats, the signed heartbeat for nodes that are not direct neighbours goes this
/// often (and at once when one appears); such a node is online while routed and heard within twice this.
const FAR_BEAT: Duration = Duration::from_secs(300);
/// A node whose newer `NodeInfo` this node lacks is asked for on a link at most this often.
const WANT_EVERY: Duration = Duration::from_secs(30);
/// Beats taken from one link: two a second, in bursts of up to four; more are dropped, so a flood costs no more
/// than gossip.
const BEATS_PER_S: f64 = 2.0;
const BEAT_BURST: f64 = 4.0;
/// Most `NodeInfo` bytes one link's peer gets per minute in answer to its requests.
const WANT_BYTES: usize = 256 << 10;
/// Most gossip envelope ids remembered in memory per node to stop replays of seen gossip when a node returns.
const MAX_SEEN_GOSSIP: usize = 256;
const BACKOFF_MIN: Duration = Duration::from_secs(2);
/// The longest wait before a redial. A peer that restarts a few times in a row is back within this time.
const BACKOFF_MAX: Duration = Duration::from_secs(60);
/// A link that lasted this long resets the dial backoff.
const STABLE: Duration = Duration::from_secs(30);
const COMPACT_EVERY: Duration = Duration::from_secs(3600);
/// Bodies at least this big are compressed and sealed off the async threads, and opened there.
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
/// Names one group member may introduce here, the first it lists: each costs memory, a chat budget and a link. As many
/// as one node may have links through a hub, so a whole team behind one inviter knows each other.
const MAX_INTROS_MEMBER: usize = 64;
/// Names all members of one group may introduce here together.
const MAX_INTROS_GROUP: usize = 128;
/// Names one of the owner's own introducers may introduce here.
const MAX_INTROS_OWNER: usize = 256;
/// A LAN address that failed is skipped this long (the configured dial is used meanwhile).
const LAN_RETRY: Duration = Duration::from_secs(300);
/// How soon after a failure a peer's next LAN address may be tried: anybody can send records with many of them.
const LAN_PAUSE: Duration = Duration::from_secs(15);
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
	/// A node's `NodeInfo.instance`, when the first one came and each time another one did (its daemon restarted).
	Instance(String, u64),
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
	/// The store compaction and outbox task: [`Mesh::shutdown`] waits for it, so no rewrite outlives the mesh.
	housekeeping: Mutex<Option<tokio::task::JoinHandle<()>>>,
	/// One clone per link past its handshake, held until its last bytes are out: [`Mesh::shutdown`] waits for them.
	live_links: Arc<()>,
	/// Big bodies sealed and opened at the same time: half the CPUs, whatever the links carry.
	crypto: Arc<Semaphore>,
	/// Small ones sealed at the same time, on the async threads: half of these stay free.
	small: Semaphore,
	/// Bytes of [`Class::Relay`] waiting on all links.
	relaying: Arc<AtomicUsize>,
}

/// How many frames of one stream are sealed, or opened, at the same time; their order stays.
pub fn ahead() -> usize {
	half_the_cpus().min(8)
}

fn half_the_cpus() -> usize {
	std::thread::available_parallelism().map_or(1, |n| n.get().div_ceil(2))
}

/// A sealed unicast on its way to its link ([`Mesh::seal`]).
pub struct Ready {
	frame: Vec<u8>,
	queue: Arc<Queue>,
	kind: u16,
}

impl Ready {
	/// Queue it, waiting for room on the link.
	pub async fn send(self) -> Result<()> {
		self.queue
			.push(self.frame, class_of(self.kind), Tally::of_kind(self.kind))
			.await
	}
}

/// A sealed unicast whose signature was checked, and whose body was opened when it is for this node, before its turn.
struct Opened {
	signed: Signed,
	/// The key that signed it; `None` when the signature is bad.
	key: Option<PublicKey>,
	body: Option<Result<(u16, Vec<u8>)>>,
}

/// What a link's reader hands on, in the order it came, with its size on the wire.
// At most `ahead()` a link wait, so a box for each frame buys nothing.
#[allow(clippy::large_enum_variant)]
enum Read {
	Frame(Frame, usize),
	/// A big envelope, being checked ([`Mesh::open_ahead`]).
	Opening(tokio::task::JoinHandle<(Envelope, Option<Opened>)>, usize),
}

/// Addresses of peers found on the local network (mDNS), tried before their configured dial.
#[derive(Default)]
struct Lan {
	addrs: BTreeMap<String, String>,
	/// Records of other nodes, matched against introduced group members whenever the dialers are synced.
	members: BTreeMap<String, LanRecord>,
	/// The members whose record matched their key at the last sync, with their address.
	matched: BTreeMap<String, String>,
	/// The LAN address of a peer that failed last, and when.
	failed: BTreeMap<String, (String, Instant)>,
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
	/// This node's `NodeInfo.seq` for each scope: it grows only when that scope's view changes.
	self_seqs: BTreeMap<Option<String>, u64>,
	/// How each scope gets this node's signed gossip.
	pace: BTreeMap<Option<String>, Pace>,
	/// When this node last asked each link for a node's `NodeInfo` (monotonic clock), and the `seq` it asked for.
	wanted: BTreeMap<(u64, String), (tokio::time::Instant, u64)>,
	/// Whether this node takes and sends beats; false only in tests, to act as a node one version older.
	beat: bool,
}

/// What of a heartbeat goes to far nodes at once when it changes: whether a person is active here (by
/// `presence.active_s`), the rest of the presence but its ages and focused window, and the uplink. Notices and
/// placement go by these.
type Mood = (bool, Presence, NetInfo);

fn mood(hb: &Heartbeat, active_ms: u64) -> Mood {
	let p = Presence {
		idle_ms: None,
		prompt_age_ms: None,
		focus: None,
		..hb.presence.clone()
	};
	(hb.presence.active_within(active_ms), p, hb.net.clone())
}

/// What this node last sent one scope of its signed gossip.
#[derive(Default)]
struct Pace {
	/// The scope held a node known to take no beats at the last heartbeat.
	old: bool,
	/// When the signed heartbeat last went to a scope whose nodes all take beats, its far nodes then, and what of it
	/// must reach them at once when it changes.
	far: Option<(tokio::time::Instant, BTreeSet<String>, Mood)>,
	/// When this node's `NodeInfo` last went to the scope (wall clock).
	info_ms: u64,
}

struct Link {
	peer: String,
	key: PublicKey,
	/// Name of the node that opened it.
	dialer: String,
	since_ms: u64,
	queue: Arc<Queue>,
	/// Says that it may be dead ([`keepalive`]).
	probe: Arc<Notify>,
	stats: Arc<link::Stats>,
	/// The peer advertised [`FEATURE_BEAT`] in its handshake.
	beat: bool,
}

struct Node {
	key: PublicKey,
	info: Option<NodeInfo>,
	/// The envelope `info` came in, replayed to new neighbours.
	info_env: Option<Envelope>,
	info_ts: u64,
	/// The `instance` of `info` last told in a [`MeshEvent::Instance`].
	instance: u64,
	/// A `NodeInfo` older than [`GOSSIP_MAX_AGE_MS`], held until the node's own heartbeat names its `seq`.
	pending: Option<(NodeInfo, Envelope, u64, MsgId)>,
	hb: Option<Heartbeat>,
	hb_ts: u64,
	/// When `hb` came, by the local clock.
	hb_at: u64,
	/// The newest signed heartbeat taken: what decides whether one is relayed (a beat never is).
	signed_hb_ts: u64,
	/// Its envelope, replayed to new neighbours of a scope that takes beats.
	hb_env: Option<Envelope>,
	/// From whichever of `info` and `hb` was signed later.
	links: Vec<String>,
	links_ts: u64,
	/// Local clock.
	last_seen_ms: u64,
	/// Prekeys from `info` whose signatures verified.
	prekeys: Vec<PreKey>,
	/// Ids of gossip envelopes already taken from this node (in memory): stops replays after it goes offline.
	seen_gossip: VecDeque<MsgId>,
}

impl Node {
	fn new(key: PublicKey) -> Self {
		Self {
			key,
			info: None,
			info_env: None,
			info_ts: 0,
			instance: 0,
			pending: None,
			hb: None,
			hb_ts: 0,
			hb_at: 0,
			signed_hb_ts: 0,
			hb_env: None,
			links: Vec::new(),
			links_ts: 0,
			last_seen_ms: 0,
			prekeys: Vec::new(),
			seen_gossip: VecDeque::new(),
		}
	}

	fn note_gossip(&mut self, id: MsgId) {
		if self.seen_gossip.len() >= MAX_SEEN_GOSSIP {
			self.seen_gossip.pop_front();
		}
		self.seen_gossip.push_back(id);
	}

	/// Keep `info` (signed at `ts` by `key`'s holder); returns whether its introductions changed.
	fn take_info(&mut self, info: NodeInfo, env: Envelope, ts: u64, back: bool, key: &PublicKey, now: u64) -> bool {
		if ts >= self.links_ts || back {
			(self.links, self.links_ts) = (info.links.clone(), ts);
		}
		let peers_changed = self.info.as_ref().map(|i| &i.peers) != Some(&info.peers);
		// Bounded before verifying: a peer could pack thousands into one frame.
		self.prekeys = info
			.prekeys
			.iter()
			.take(4)
			.filter(|p| p.valid(key, now))
			.cloned()
			.collect();
		(self.info, self.info_env, self.info_ts) = (Some(info), Some(env), ts);
		self.pending = self.pending.take().filter(|p| p.2 > ts);
		peers_changed
	}

	/// Keep heartbeat `hb` (the node's own, at `ts`, signed or a beat), and the held `NodeInfo` its `seq` vouches
	/// for; returns whether introductions changed.
	fn take_hb(&mut self, mut hb: Heartbeat, ts: u64, back: bool, key: &PublicKey, now: u64) -> bool {
		tidy::heartbeat(&mut hb);
		if ts >= self.links_ts || back {
			(self.links, self.links_ts) = (hb.links.clone(), ts);
		}
		if ts > self.hb_ts || back {
			(self.hb, self.hb_ts) = (Some(hb), ts);
			self.hb_at = now.min(ts.saturating_add(MAX_SKEW_MS));
		}
		let seq = self.hb.as_ref().map(|h| h.seq);
		match self.pending.take() {
			Some((info, env, at, id)) if Some(info.seq) == seq && at > self.info_ts => {
				self.note_gossip(id);
				self.take_info(info, env, at, false, key, now)
			}
			p => {
				self.pending = p;
				false
			}
		}
	}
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
	/// Most bytes (CBOR) of a `NodeInfo` this node takes or sends (`policy.node_info_kb`), never over one frame:
	/// an honest node at the introduction caps (256 names, about 2.7 KB each) needs about 710 KB.
	fn max_node_info(&self) -> usize {
		(self.cfg.policy.node_info_kb.clamp(16, 960) as usize) << 10
	}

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
		v.handoff_from.retain(mine);
		// No job of a group's node is held for it, so its origin must not count on that.
		v.job_resume &= scope.is_none();
		if scope.is_some() {
			// Root is for the person's own nodes, and no other's business.
			v.caps.retain(|c| !c.id.starts_with("root/"));
		}
		if scope.is_some_and(|g| self.cfg.group(g).is_none_or(|g| !g.share_sessions)) {
			v.sessions.clear();
		}
		// Sessions go first: they are the part that grows without a person's choice.
		let size = |v: &NodeInfo| to_cbor(v).map_or(0, |b| b.len());
		let (all, mut len) = (v.sessions.len(), size(&v));
		let max = self.max_node_info();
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

	/// Whether `name` was heard from lately: within `mesh.offline_s`, or for a node this one has a route to but no
	/// link to, within twice [`FAR_BEAT`] more (it heartbeats that slowly when its scope takes beats). A dead node
	/// loses its routes as soon as its neighbours drop their links to it.
	fn online(&self, name: &str, n: &Node, now: u64) -> bool {
		self.heard(n, now, self.link_to(name).is_none() && self.routes.contains_key(name))
	}

	/// Whether a sign-of-life time `seen_ms` counts as online at `now` (with the longer window when `far`).
	fn heard_at(&self, seen_ms: u64, now: u64, far: bool) -> bool {
		let age = now.saturating_sub(seen_ms);
		let far_ms = 2 * FAR_BEAT.as_millis() as u64;
		age < self.offline_ms() || (far && age < self.offline_ms() + far_ms)
	}

	/// Whether a gossip envelope stamped at `ts_ms` is still live at `now` (`far`: not a direct neighbour), matching
	/// `on_gossip`: under [`GOSSIP_MAX_AGE_MS`] and inside [`State::heard_at`] after [`MAX_SKEW_MS`] of clock skew.
	fn live_gossip(&self, ts_ms: u64, now: u64, far: bool) -> bool {
		let fresh = ts_ms.saturating_add(GOSSIP_MAX_AGE_MS) >= now;
		let seen = now.min(ts_ms.saturating_add(MAX_SKEW_MS));
		fresh && self.heard_at(seen, now, far)
	}

	/// [`State::online`] for a node that is routed but not linked (`far`), or not.
	fn heard(&self, n: &Node, now: u64, far: bool) -> bool {
		self.heard_at(n.last_seen_ms, now, far)
	}

	/// Nodes of `scope` this node has a route to but no link: they hear it only through relays.
	fn far_nodes(&self, scope: Option<&str>) -> BTreeSet<String> {
		self.routes
			.keys()
			.filter(|n| self.scope_of(n) == scope && self.link_to(n).is_none())
			.cloned()
			.collect()
	}

	/// Whether `n` advertised [`FEATURE_BEAT`] in its `NodeInfo`; `None` before that `NodeInfo` came.
	fn takes_beats(&self, n: &str) -> Option<bool> {
		let info = self.nodes.get(n)?.info.as_ref()?;
		Some(info.features.iter().any(|f| f == FEATURE_BEAT))
	}

	/// Whether `scope` needs this node's signed gossip at today's pace (`.0`): this node or one of the scope's links
	/// takes no beats, or a node of `far` does not or has not said yet. `.1`: such a node is known to take none.
	fn mixed(&self, scope: Option<&str>, far: &BTreeSet<String>) -> (bool, bool) {
		let old = !self.beat
			|| self.links.values().any(|l| !l.beat && self.scope_of(&l.peer) == scope)
			|| far.iter().any(|n| self.takes_beats(n) == Some(false));
		(old || far.iter().any(|n| self.takes_beats(n).is_none()), old)
	}

	/// Scopes due for this node's `NodeInfo` again: every [`INFO_EVERY`] one that holds a node taking no beats (an
	/// older node takes a stored copy only while it is fresh), the others every [`INFO_REFRESH_MS`].
	fn refresh_due(&self, now: u64) -> BTreeSet<Option<String>> {
		self.pace
			.iter()
			.filter(|(_, p)| p.old || now.saturating_sub(p.info_ms) >= INFO_REFRESH_MS)
			.map(|(s, _)| s.clone())
			.collect()
	}

	/// This node's beat for the links of `scope`: its heartbeat as that scope sees it.
	fn beat_of(&self, hb: &Heartbeat, scope: Option<&str>, now: u64) -> Frame {
		let mut hb = self.scoped_heartbeat(hb, scope);
		hb.seq = self.self_seqs.get(&scope.map(String::from)).copied().unwrap_or(0);
		Frame::Beat(Beat { ts_ms: now, hb })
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
			.filter(|p| {
				p.created_ms.saturating_add(PREKEY_MAX_AGE_MS) >= now && p.created_ms <= now.saturating_add(MAX_SKEW_MS)
			})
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
				// Every node past the first hop is routed and not linked.
				let alive = |n: &&Node| self.heard(n, now, self.link_to(x).is_none());
				let (Some(node), Some(r)) = (self.nodes.get(x).filter(alive), routes.get(x)) else {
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
						|| !self.nodes.get(y).is_some_and(|n| self.heard(n, now, true))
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
		// Kept for every live link and name still known, so an introduced node not heard yet is not re-asked on each introduction.
		let known: BTreeSet<String> = self
			.wanted
			.keys()
			.map(|(_, n)| n)
			.filter(|n| self.nodes.contains_key(*n) || self.key_of(n).is_some())
			.cloned()
			.collect();
		self.wanted
			.retain(|(l, n), _| self.links.contains_key(l) && known.contains(n));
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
	/// Never dropped, and sent ahead of every queued frame of another class (a handoff's `Go`, `Ping` and `Pong`): only
	/// the frame being written and bytes the transport already took go first.
	Urgent,
	/// Never dropped.
	Control,
	/// Oldest dropped first when the queue is full.
	Gossip,
	/// The sender waits for room.
	Bulk,
	/// Another node's unicast passed on: the link it came in on waits for room ([`RELAY_BYTES`]).
	Relay,
}

/// A received frame, counted in its link's stats when dropped, under the kind known by then.
struct Received<'a> {
	stats: &'a link::Stats,
	tally: Tally,
	size: usize,
}

impl Drop for Received<'_> {
	fn drop(&mut self) {
		self.stats.note_received(self.tally, self.size);
	}
}

/// Kinds that may travel as broadcasts; every other kind is unicast only, sealed end to end.
fn broadcast_kind(k: u16) -> bool {
	matches!(k, kind::NODE_INFO | kind::HEARTBEAT | kind::CHAT | kind::PRESENCE_TOUCH)
}

fn class_of(k: u16) -> Class {
	match k {
		kind::NODE_INFO | kind::HEARTBEAT => Class::Gossip,
		kind::CHAT | kind::CHAT_RECEIPT | kind::E2E_ACK | kind::NOTICE | kind::PRESENCE_TOUCH => Class::Control,
		kind::HANDOFF_GO => Class::Urgent,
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
	/// [`Inner::relaying`].
	relaying: Arc<AtomicUsize>,
}

#[derive(Default)]
struct QState {
	items: VecDeque<(Vec<u8>, Class, Tally)>,
	/// Of all frames but the relayed ones.
	bytes: usize,
	/// Frames and bytes of [`Class::Relay`].
	relayed: (usize, usize),
	closed: bool,
}

impl QState {
	fn urgent(&self) -> usize {
		self.items.iter().take_while(|(_, c, _)| *c == Class::Urgent).count()
	}

	fn pop(&mut self) -> Option<(Vec<u8>, Tally)> {
		let (b, class, tally) = self.items.pop_front()?;
		if class == Class::Relay {
			self.relayed = (self.relayed.0 - 1, self.relayed.1 - b.len());
		} else {
			self.bytes -= b.len();
		}
		Some((b, tally))
	}
}

impl Drop for Queue {
	/// What a dead link never sent no longer counts.
	fn drop(&mut self) {
		let left = self.lock().relayed.1;
		self.relaying.fetch_sub(left, Ordering::Relaxed);
	}
}

impl Queue {
	fn new(relaying: Arc<AtomicUsize>) -> Arc<Self> {
		Arc::new(Self {
			relaying,
			st: Mutex::default(),
			ready: Notify::new(),
			space: Notify::new(),
			closed: watch::channel(None).0,
		})
	}

	fn lock(&self) -> MutexGuard<'_, QState> {
		self.st.lock().unwrap_or_else(|e| e.into_inner())
	}

	/// Queue without waiting; hands a bulk or relayed frame back when it has to wait for room.
	fn try_push(&self, b: Vec<u8>, class: Class, tally: Tally) -> Result<Option<Vec<u8>>> {
		let mut st = self.lock();
		if st.closed {
			bail!("link closed")
		}
		if class == Class::Relay {
			let here = st.relayed.1 + b.len();
			if here > RELAY_BYTES {
				return Ok(Some(b));
			}
			let all = self.relaying.fetch_add(b.len(), Ordering::Relaxed) + b.len();
			// A frame waits only behind others of its link, so their leaving wakes it whoever used up the total.
			if all > RELAY_TOTAL && here > MAX_FRAME {
				self.relaying.fetch_sub(b.len(), Ordering::Relaxed);
				return Ok(Some(b));
			}
			st.relayed = (st.relayed.0 + 1, here);
			st.items.push_back((b, class, tally));
			drop(st);
			self.ready.notify_one();
			return Ok(None);
		}
		if st.items.len() - st.relayed.0 >= QUEUE_FRAMES || st.bytes + b.len() > QUEUE_BYTES {
			match class {
				Class::Bulk | Class::Relay => return Ok(Some(b)),
				Class::Gossip => match st.items.iter().position(|(_, c, _)| *c == Class::Gossip) {
					Some(i) => {
						let old = st.items.remove(i).map_or(0, |(o, _, _)| o.len());
						st.bytes -= old;
					}
					// Nothing older to drop: the new one is the oldest gossip.
					None => return Ok(None),
				},
				Class::Control | Class::Urgent if st.bytes + b.len() > QUEUE_HARD_BYTES => {
					drop(st);
					self.close("send queue overflow");
					bail!("send queue overflow")
				}
				Class::Control | Class::Urgent => {}
			}
		}
		st.bytes += b.len();
		// Urgent frames stay a prefix of the queue, in their own order.
		let at = match class {
			Class::Urgent => st.urgent(),
			_ => st.items.len(),
		};
		st.items.insert(at, (b, class, tally));
		drop(st);
		self.ready.notify_one();
		Ok(None)
	}

	fn push_frame(&self, f: &Frame, class: Class, tally: Tally) -> Result<()> {
		self.try_push(encode(f)?, class, tally).map(drop)
	}

	/// Answer a ping ahead of the rest, so it measures the path and not the queue; a flood of them waits its turn.
	fn push_pong(&self, n: u64) -> Result<()> {
		let class = if self.lock().urgent() < 8 {
			Class::Urgent
		} else {
			Class::Control
		};
		self.push_frame(&Frame::Pong(n), class, Tally::Other)
	}

	/// Queue, waiting for room when a bulk or relayed frame finds the queue full.
	async fn push(&self, mut b: Vec<u8>, class: Class, tally: Tally) -> Result<()> {
		loop {
			let space = self.space.notified();
			tokio::pin!(space);
			space.as_mut().enable();
			match self.try_push(b, class, tally)? {
				None => return Ok(()),
				Some(back) => b = back,
			}
			space.await;
		}
	}

	async fn pop(&self) -> Option<(Vec<u8>, Tally)> {
		loop {
			{
				let mut st = self.lock();
				let before = st.relayed.1;
				if let Some(next) = st.pop() {
					self.relaying.fetch_sub(before - st.relayed.1, Ordering::Relaxed);
					drop(st);
					self.space.notify_waiters();
					return Some(next);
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
				st.items.push_back((b, Class::Control, Tally::Other));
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
	while let Some((b, tally)) = q.pop().await {
		let Ok(wire) = link::seal_frame(&noise, &mut nonce, &b) else {
			q.close("encryption failed");
			return;
		};
		let t = Instant::now();
		if w.write_all(&wire).await.is_err() || (q.is_empty() && w.flush().await.is_err()) {
			q.close(WRITE_FAILED);
			return;
		}
		stats.note_sent(tally, wire.len());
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

/// Ping at once (for a first round-trip time), then every `PING_EVERY`; drop a link silent for `SILENCE_MS`, or for
/// `PROBE` after `probe` said that it may be dead.
async fn keepalive(q: Arc<Queue>, last_rx: Arc<AtomicU64>, busy: Arc<AtomicBool>, probe: Arc<Notify>) {
	let mut probed = false;
	loop {
		let pinged = now_ms();
		// Pings carry their send time; the `Pong` echo gives the round trip.
		if q.push_frame(&Frame::Ping(now_ms().max(1)), Class::Urgent, Tally::Other)
			.is_err()
		{
			return;
		}
		let was_probed = std::mem::take(&mut probed);
		if was_probed {
			tokio::time::sleep(PROBE).await;
		} else {
			tokio::select! {
				() = tokio::time::sleep(PING_EVERY) => {}
				() = probe.notified() => {
					probed = true;
					continue;
				}
			}
		}
		let heard = last_rx.load(Ordering::Relaxed);
		let silent = now_ms().saturating_sub(heard) > SILENCE_MS || (was_probed && heard < pinged);
		// A reader blocked on a full queue elsewhere is not hearing its peer; that is not the peer's silence.
		if !busy.load(Ordering::Relaxed) && silent {
			q.close("silent");
			return;
		}
	}
}

async fn stopped(rx: &mut watch::Receiver<bool>) {
	let _ = rx.wait_for(|v| *v).await;
}

/// Why a link closes when its own writer fails.
const WRITE_FAILED: &str = "write failed";
/// How long a closing link waits for its peer's last bytes, and for its own to go.
const LINGER: Duration = Duration::from_secs(2);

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
	/// The peer advertised [`FEATURE_BEAT`].
	beat: bool,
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
			self_seqs: BTreeMap::new(),
			pace: BTreeMap::new(),
			wanted: BTreeMap::new(),
			beat: true,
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
				housekeeping: Mutex::default(),
				live_links: Arc::default(),
				crypto: Arc::new(Semaphore::new(half_the_cpus())),
				small: Semaphore::new(half_the_cpus()),
				relaying: Arc::default(),
			}),
		};
		mesh.sync_dialers(&mut mesh.st());
		tokio::spawn(fault::vital("the gossip", mesh.clone().gossip_loop(local)));
		let h = tokio::spawn(fault::vital("the mesh's housekeeping", mesh.clone().housekeeping()));
		*mesh.inner.housekeeping.lock().unwrap_or_else(|e| e.into_inner()) = Some(h);
		(mesh, rx)
	}

	fn st(&self) -> MutexGuard<'_, State> {
		self.inner.state.lock().unwrap_or_else(|e| e.into_inner())
	}

	/// This node's name.
	pub fn name(&self) -> &str {
		self.me()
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
				self.flood_bytes(encode(&Frame::Envelope(env))?, None, kind, reach, &[])
					.await;
			}
			Dest::Node(n) if custody => {
				self.fits(n, &body)?;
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
					&& q.push(b, Class::Control, Tally::of_kind(kind)).await.is_ok()
				{
					self.inner.store.outbox_sent(id, now)?;
				}
			}
			Dest::Node(n) => self.seal_as(id, n, kind, body).await?.send().await?,
		}
		Ok(id)
	}

	/// The first half of [`Mesh::send`] for a unicast to another node without custody: frames sealed at the same time
	/// go out in the order of their [`Ready::send`].
	pub async fn seal(&self, to: &str, kind: u16, body: Vec<u8>) -> Result<Ready> {
		self.seal_as(MsgId::random(), to, kind, body).await
	}

	async fn seal_as(&self, id: MsgId, to: &str, kind: u16, body: Vec<u8>) -> Result<Ready> {
		self.fits(to, &body)?;
		let (frame, queue) = self.sealed(to, id, kind, body, Hop::Best, None).await?;
		Ok(Ready { frame, queue, kind })
	}

	/// Checked before compression: the destination refuses to expand a body past `MAX_FRAME`.
	fn fits(&self, to: &str, body: &[u8]) -> Result<()> {
		if body.len() + SEAL_MARGIN + to.len() + self.me().len() > MAX_FRAME {
			bail!("a body of {} bytes is over the limit", body.len())
		}
		Ok(())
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
				.push(
					if hides { bare.clone() } else { body.clone() },
					class_of(kind),
					Tally::of_kind(kind),
				)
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
			let turn = self.inner.crypto.clone().acquire_owned().await?;
			tokio::task::spawn_blocking(move || {
				let _turn = turn;
				work()
			})
			.await??
		} else {
			let _turn = self.inner.small.acquire().await?;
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
				online: node.is_some_and(|n| st.online(&name, n, now)),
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

	/// Every known node's latest presence (from its heartbeat, its ages counted on since that came) and whether it is
	/// online; this node first.
	pub fn presence(&self) -> Vec<(String, Presence, bool)> {
		let mine = self.inner.heartbeat.borrow().presence.clone();
		let st = self.st();
		let now = now_ms();
		let mut out = vec![(self.me().to_string(), mine, true)];
		for name in self.known_names(&st) {
			let node = st.nodes.get(&name);
			let mut p = node
				.and_then(|n| n.hb.as_ref())
				.map(|h| h.presence.clone())
				.unwrap_or_default();
			let since = node.map_or(0, |n| now.saturating_sub(n.hb_at));
			for age in [&mut p.idle_ms, &mut p.prompt_age_ms].into_iter().flatten() {
				*age = age.saturating_add(since);
			}
			let online = node.is_some_and(|n| st.online(&name, n, now));
			out.push((name, p, online));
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

	/// This node's key at the hub `at` (DESIGN.md, Hub).
	pub fn hub_key(&self, at: &str) -> sc_proto::sign::HubKey {
		self.inner.identity.hub_key(at)
	}

	/// This node's card for the join exchange on `ch`, signed for it ([`invite::Card::signed`]).
	pub fn join_card<S>(&self, ch: &invite::Channel<S>, tcp: Option<String>) -> invite::Card {
		invite::Card::signed(&self.inner.identity, tcp, ch)
	}

	/// Whether this node may send `g` to `node` (always to itself).
	pub fn may_send(&self, node: &str, g: Grant) -> bool {
		node == self.me() || self.st().send_of(node).contains(&g)
	}

	/// Bytes waiting in the send queue of the first link towards `node`, without what other nodes send through this
	/// one; 0 without a route.
	pub fn queued(&self, node: &str) -> usize {
		let q = self.st().queue_for(node);
		q.map_or(0, |q| q.lock().bytes)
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
			.map(|l| {
				let (sent, received) = l.stats.counts();
				LinkStatus {
					peer: l.peer.clone(),
					direction: if l.dialer == self.me() { "dialed" } else { "accepted" }.into(),
					since_ms: l.since_ms,
					error: None,
					stopped: false,
					sent,
					received,
				}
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
					..Default::default()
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

	/// This machine moved to another network: see which links still work, and dial every peer without one now, at its
	/// LAN address too.
	pub fn network_changed(&self) {
		self.lan().failed.clear();
		let st = self.st();
		st.links.values().for_each(|l| l.probe.notify_one());
		st.dials.values().for_each(|d| d.wake.notify_one());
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
		// A link leaves the map before its last bytes are out: wait for the link tasks themselves.
		let _ = tokio::time::timeout(Duration::from_secs(5), async {
			while !self.st().links.is_empty() || Arc::strong_count(&self.inner.live_links) > 1 {
				tokio::time::sleep(Duration::from_millis(20)).await;
			}
		})
		.await;
		let h = self.inner.housekeeping.lock().unwrap_or_else(|e| e.into_inner()).take();
		if let Some(h) = h {
			let _ = tokio::time::timeout(Duration::from_secs(3), h).await;
		}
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
			lan.failed.retain(|_, (_, t)| t.elapsed() < LAN_RETRY);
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
			lan.failed.retain(|_, (_, t)| t.elapsed() < LAN_RETRY);
			lan.members = records;
			changed
		};
		self.lan_changed(changed);
	}

	/// Sync the dialers after a LAN change and wake those of the `changed` names. A link to one of them may be dead: it
	/// has another address now.
	fn lan_changed(&self, changed: Vec<String>) {
		let mut st = self.st();
		self.sync_dialers(&mut st);
		for n in changed {
			if let Some(d) = st.dials.get(&n) {
				d.wake.notify_one();
			}
			(st.links.values().filter(|l| l.peer == n)).for_each(|l| l.probe.notify_one());
		}
	}

	fn lan(&self) -> MutexGuard<'_, Lan> {
		self.inner.lan.lock().unwrap_or_else(|e| e.into_inner())
	}

	/// `peer`'s LAN address (`IP:PORT`), unless it failed within [`LAN_RETRY`], or another one within [`LAN_PAUSE`].
	pub fn lan_addr(&self, peer: &str) -> Option<String> {
		let lan = self.lan();
		let failed = |a: &String| {
			(lan.failed.get(peer)).is_some_and(|(f, t)| t.elapsed() < if f == a { LAN_RETRY } else { LAN_PAUSE })
		};
		lan.addrs
			.get(peer)
			.or_else(|| lan.matched.get(peer))
			.filter(|a| !failed(a))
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
					tokio::spawn(fault::vital("a dialer", self.clone().dial_loop(name, gen_)));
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
								let at = (addr.clone(), Instant::now());
								self.lan().failed.insert(name.clone(), at);
								Some(End::Failed(format!("{addr} (found on the local network): {m}")))
							}
						}
					}
					Err(e) => {
						debug!(peer = %name, "local network dial failed: {e}");
						self.lan().failed.insert(name.clone(), (addr, Instant::now()));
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
						match (end, &spec) {
							// Another machine may have that address today, and the peer have it back tomorrow.
							(End::Rejected(m), DialSpec::Tcp(at) | DialSpec::Hub(at)) => {
								End::Failed(format!("{at}: {m}"))
							}
							(end, _) => end,
						}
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
				// Something changed: what failed before says little about the next attempts.
				_ = wake.notified() => backoff.reset(),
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
			let (peer, key, kem, beat) = self.check_hello(&buf[..n], hs.get_remote_static(), &h, None, expect)?;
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
					beat,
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
			let (peer, key, _, beat) = checked?;
			wrote.map_err(failed)?;
			Ok(Secured {
				peer,
				key,
				noise,
				sent,
				received: 0,
				beat,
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
			features: self.features(),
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
	/// the presented key when the old key's statement names it. Returns the peer, its key, the payload's `kem` and
	/// whether it takes beats.
	fn check_hello(
		&self,
		payload: &[u8],
		remote_static: Option<&[u8]>,
		h: &[u8],
		kem: Option<&[u8]>,
		expect: Option<&str>,
	) -> Result<(String, PublicKey, Vec<u8>, bool), HsError> {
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
		let beat = lh.hello.features.iter().any(|f| f == FEATURE_BEAT);
		let mut st = self.st();
		if st.key_of(&name) == Some(&key) || self.pin(&mut st, &name, &key, &lh.migration) {
			return Ok((name, key, lh.kem, beat));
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
		let link = fault::caught(self.one_link(conn, expect, dialed, pending)).await;
		link.unwrap_or_else(End::Failed)
	}

	async fn one_link(&self, conn: Conn, expect: Option<String>, dialed: bool, pending: Option<Box<dyn Send>>) -> End {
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
			received,
			beat,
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
		let queue = Queue::new(self.inner.relaying.clone());
		let probe = Arc::new(Notify::new());
		let stats = Arc::new(link::Stats::default());
		let noise = Arc::new(noise);
		let dialer = if dialed { self.me().to_string() } else { peer.clone() };
		let hb = self.inner.heartbeat.borrow().clone();
		let admitted = {
			let mut st = self.st();
			let winner = self.me().min(peer.as_str()).to_string();
			let old = st
				.links
				.iter()
				.find(|(_, l)| l.peer == peer)
				.map(|(i, l)| (*i, l.dialer.clone(), l.probe.clone()));
			// Both ends apply the same rule, so they keep the same link.
			let lose = (old.as_ref()).filter(|(_, d, _)| *d == winner && dialer != winner);
			if let Some((_, _, probe)) = lose {
				// The peer may have lost that link without a word reaching this side.
				probe.notify_one();
				None
			} else {
				if let Some((i, ..)) = old
					&& let Some(l) = st.links.remove(&i)
				{
					st.wanted.retain(|(link, _), _| *link != i);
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
						probe: probe.clone(),
						stats: stats.clone(),
						beat,
					},
				);
				// Our own NodeInfo and beat first, so the peer takes our NodeInfo as current and knows who we
				// introduce, then each other node's NodeInfo with its fresh heartbeat in introduction order.
				// All of it as the peer's scope sees it.
				let scope = st.scope_of(&peer).map(str::to_string);
				if let Some(e) = st.self_envs.get(&scope).cloned() {
					let f = Frame::Envelope(Envelope { ttl: 1, ..e });
					let _ = queue.push_frame(&f, Class::Control, Tally::NodeInfo);
				}
				// At once, so the peer takes this node for online and its NodeInfo for current.
				if beat && st.beat {
					let mut hb = hb;
					hb.links = st.link_names();
					let _ = queue.push_frame(
						&st.beat_of(&hb, scope.as_deref(), since_ms),
						Class::Control,
						Tally::Beat,
					);
				}
				for n in st.intro_order(self.me()) {
					let Some(node) = st.nodes.get(&n).filter(|node| {
						n != peer && st.online(&n, node, since_ms) && st.scope_of(&n) == scope.as_deref()
					}) else {
						continue;
					};
					if let Some(e) = node.info_env.clone() {
						let f = Frame::Envelope(Envelope { ttl: 1, ..e });
						let _ = queue.push_frame(&f, Class::Gossip, Tally::NodeInfo);
					}
					// Send a stored heartbeat only while the receiver's `on_gossip` would still take it as live.
					if beat
						&& st.beat
						&& let Some(e) = node
							.hb_env
							.as_ref()
							.filter(|e| decode(e).is_ok_and(|s| st.live_gossip(s.ts_ms, since_ms, true)))
							.cloned()
					{
						let f = Frame::Envelope(Envelope { ttl: 1, ..e });
						let _ = queue.push_frame(&f, Class::Gossip, Tally::Heartbeat);
					}
				}
				Some(st.recompute(self.me()))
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
		let _live = self.inner.live_links.clone();
		// Without its writer or its keepalive a link would stay up and silent: a panic there closes it.
		let closing = |part: Result<(), String>, queue: &Queue| {
			if part.is_err() {
				queue.close("internal fault");
			}
		};
		let mut writer_task = tokio::spawn({
			let queue = queue.clone();
			let all = write_loop(queue.clone(), writer, noise.clone(), sent, stats.clone());
			async move { closing(fault::caught(all).await, &queue) }
		});
		self.inner.links_changed.notify_one();
		self.emit(events).await;
		let last_rx = Arc::new(AtomicU64::new(now_ms()));
		let (read, mut frames) = mpsc::channel(ahead());
		let mut reader_task = tokio::spawn(self.clone().read_loop(reader, noise, received, last_rx.clone(), read));
		let busy = Arc::new(AtomicBool::new(false));
		let ka = tokio::spawn({
			let queue = queue.clone();
			let all = keepalive(queue.clone(), last_rx.clone(), busy.clone(), probe);
			async move { closing(fault::caught(all).await, &queue) }
		});
		let mut closed = queue.closed.subscribe();
		let mut shutdown = self.inner.shutdown.subscribe();
		// NodeInfo bytes this link's peer got on request in the current minute.
		let mut answered = (tokio::time::Instant::now(), 0);
		// Beats this link's peer may still send now, and when that was counted: see `BEATS_PER_S`.
		let mut beats = (BEAT_BURST, tokio::time::Instant::now());
		// A failed write mostly means the peer closed: what it sent before, its last frames, still waits to be read.
		let mut drain: Option<tokio::time::Instant> = None;
		let serve = async {
			loop {
				fault::inject("link");
				let closing = async {
					let r = closed_reason(&mut closed).await;
					if r == WRITE_FAILED {
						tokio::time::sleep_until(*drain.get_or_insert_with(|| tokio::time::Instant::now() + LINGER))
							.await;
					}
					r
				};
				let f = tokio::select! {
					f = frames.recv() => f.unwrap_or(Ok(None)),
					r = closing => break End::Closed(r),
					_ = stopped(&mut shutdown) => break End::Closed("shutdown".into()),
				};
				let f = match f {
					Ok(Some(Read::Opening(opening, size))) => {
						busy.store(true, Ordering::Relaxed);
						if let Ok((e, opened)) = opening.await {
							self.on_envelope(id, e, opened, &stats, size).await;
						}
						busy.store(false, Ordering::Relaxed);
						continue;
					}
					Ok(Some(Read::Frame(Frame::Envelope(e), size))) => {
						busy.store(true, Ordering::Relaxed);
						self.on_envelope(id, e, None, &stats, size).await;
						busy.store(false, Ordering::Relaxed);
						continue;
					}
					Ok(Some(Read::Frame(Frame::Beat(b), size))) => {
						stats.note_received(Tally::Beat, size);
						let refill = beats.1.elapsed().as_secs_f64() * BEATS_PER_S;
						beats = ((beats.0 + refill).min(BEAT_BURST), tokio::time::Instant::now());
						if beats.0 >= 1.0 {
							beats.0 -= 1.0;
							let events = self.on_beat(id, b);
							self.emit(events).await;
						}
						continue;
					}
					Ok(Some(Read::Frame(f, size))) => {
						stats.note_received(Tally::Other, size);
						Ok(Some(f))
					}
					Ok(None) => Ok(None),
					Err(e) => Err(e),
				};
				match f {
					Ok(Some(Frame::Envelope(_))) => {}
					Ok(Some(Frame::Ping(n))) => {
						let _ = queue.push_pong(n);
					}
					Ok(Some(Frame::Pong(sent_ms))) => {
						let rtt = now_ms().saturating_sub(sent_ms);
						if sent_ms > 0 && rtt < 600_000 {
							stats.note_rtt(rtt);
						}
					}
					Ok(Some(Frame::Ack { .. } | Frame::Beat(_))) => {}
					Ok(Some(Frame::Want(n))) => self.answer(id, &n, &mut answered),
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
			}
		};
		// Caught here, so that what follows takes the link off the list.
		let end = fault::caught(serve).await.unwrap_or_else(End::Failed);
		queue.close(match &end {
			End::Rejected(_) => "auth",
			End::Failed(_) | End::Unknown(_) => "error",
			End::Closed(r) => r.as_str(),
		});
		ka.abort();
		let events = {
			let mut st = self.st();
			if st.links.remove(&id).is_some() {
				st.wanted.retain(|(l, _), _| *l != id);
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
		// The reader now reads on, unheard, until the peer ends too: a socket closed with bytes unread may reset, and a
		// reset loses what this end sent last, its `Close` with it.
		drop(frames);
		let linger = async {
			let _ = (&mut writer_task).await;
			let _ = (&mut reader_task).await;
		};
		if tokio::time::timeout(LINGER, linger).await.is_err() {
			writer_task.abort();
			reader_task.abort();
		}
		match &end {
			End::Closed(r) | End::Failed(r) | End::Unknown(r) | End::Rejected(r) => {
				info!(peer = %peer, "link down: {r}")
			}
		}
		// The writer only filled the transport's stdin: killing it now would lose what it has not passed on yet,
		// such as the last frames of a stop. It ends by itself once stdin is closed.
		if let Some(mut c) = child {
			let _ = tokio::time::timeout(Duration::from_secs(2), c.wait()).await;
		}
		end
	}

	/// Read a link's frames into `out` until it ends, a few ahead of the one being handled, with big envelopes being
	/// checked meanwhile. Once nobody takes them, read on to the end of the stream.
	async fn read_loop(
		self,
		mut reader: BoxRead,
		noise: Arc<StatelessTransportState>,
		mut received: u64,
		last_rx: Arc<AtomicU64>,
		out: mpsc::Sender<Result<Option<Read>>>,
	) {
		loop {
			let f = link::read_sized(&mut reader, &noise, &mut received).await;
			last_rx.store(now_ms(), Ordering::Relaxed);
			let last = !matches!(f, Ok(Some(_)));
			let f = match f {
				Ok(Some((Frame::Envelope(e), size))) if size >= BLOCKING_SEAL => {
					let Ok(turn) = self.inner.crypto.clone().acquire_owned().await else {
						return;
					};
					let m = self.clone();
					let opening = tokio::task::spawn_blocking(move || {
						let _turn = turn;
						let opened = m.open_ahead(&e);
						(e, opened)
					});
					Ok(Some(Read::Opening(opening, size)))
				}
				Ok(f) => Ok(f.map(|(f, size)| Read::Frame(f, size))),
				Err(e) => Err(e),
			};
			if out.send(f).await.is_err() || last {
				break;
			}
		}
		let _ = tokio::io::copy(&mut reader, &mut tokio::io::sink()).await;
	}

	/// The costly checks of a sealed unicast, apart from its link's order; who may send what is decided at its turn.
	/// `None` leaves all to that turn: for another kind, or an origin whose key a frame before it may bring.
	fn open_ahead(&self, env: &Envelope) -> Option<Opened> {
		let signed = decode(env)
			.ok()
			.filter(|s| s.kind == kind::SEALED && s.from != self.me())?;
		let held = {
			let st = self.st();
			let key = st.key_of(&signed.from).filter(|k| !k.is_legacy())?;
			st.allow_of(&signed.from)
				.contains(&Permission::Message)
				.then(|| key.clone())?
		};
		let key = open(env, &held).is_ok().then_some(held);
		let mine = key.is_some() && signed.to == Dest::Node(self.me().into());
		let body = mine.then(|| self.unseal(&signed));
		Some(Opened { signed, key, body })
	}

	/// Take an envelope from link `link`, counting its `size` on the wire in `stats` under its kind (the sealed kind
	/// inside, once opened here). `opened`: what [`Mesh::open_ahead`] found.
	async fn on_envelope(&self, link: u64, env: Envelope, opened: Option<Opened>, stats: &link::Stats, size: usize) {
		let mut rx = Received {
			stats,
			tally: Tally::Other,
			size,
		};
		if env.ttl == 0 || env.ttl > MAX_TTL {
			return;
		}
		let (s, checked) = match opened {
			Some(o) => (o.signed, Some((o.key, o.body))),
			None => match decode(&env) {
				Ok(s) => (s, None),
				Err(e) => {
					debug!("dropped an envelope: {e}");
					return;
				}
			},
		};
		rx.tally = Tally::of_kind(s.kind);
		if s.from == self.me() {
			return;
		}
		let (key, unsealed) = checked.unwrap_or_else(|| (self.signer(&s, &env), None));
		let Some(key) = key else {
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
			self.forward(n, env).await;
			return;
		}
		let to_me = s.to != Dest::Broadcast;
		if class_of(s.kind) == Class::Gossip {
			// A NodeInfo may be older: see `on_gossip`.
			let stale = s.ts_ms.saturating_add(GOSSIP_MAX_AGE_MS) < now;
			if to_me || (stale && s.kind == kind::HEARTBEAT) {
				return;
			}
			let Some(events) = self.on_gossip(link, &s, &env, key) else {
				return;
			};
			self.emit(events).await;
			// The origin's own links had it from the origin; at 5 to 33 KB a copy, relays skip them.
			let skip = {
				let st = self.st();
				let links = st.nodes.get(&s.from).map(|n| &n.links[..]).unwrap_or_default();
				[links, std::slice::from_ref(&s.from)].concat()
			};
			self.flood(env, Some(link), s.kind, &s.from, &skip).await;
			return;
		}
		// Opened before the duplicate check, so a copy sealed to a prekey we lack cannot hide its re-sealed resend.
		let (k, body) = match (to_me, s.kind == kind::SEALED) {
			(true, true) => match unsealed.unwrap_or_else(|| self.unseal(&s)) {
				Ok(x) => {
					rx.tally = Tally::of_kind(x.0);
					x
				}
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
			self.flood(env, Some(link), k, &s.from, &[]).await;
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

	/// Take a newer `NodeInfo` or signed `Heartbeat`; `None` when it is not newer than what we have (a duplicate, not
	/// relayed), or is a `NodeInfo` older than [`GOSSIP_MAX_AGE_MS`] that the node's own heartbeat does not vouch
	/// for (yet). A heartbeat naming a `NodeInfo` newer than the one held asks the link it came on for it.
	fn on_gossip(&self, link: u64, s: &Signed, env: &Envelope, key: PublicKey) -> Option<Vec<MeshEvent>> {
		let now = now_ms();
		let mut st = self.st();
		// Before it is stored or relayed. The sender is signed in, so one line per node says it.
		if s.kind == kind::NODE_INFO && s.body.len() > st.max_node_info() {
			if st.intro_warned.len() >= 4096 {
				st.intro_warned.clear();
			}
			if st.intro_warned.insert((s.from.clone(), "node info".into())) {
				warn!(from = %shown(&s.from), size = s.body.len(), "refused a node info over {} bytes", st.max_node_info());
			}
			return None;
		}
		// A node that was gone may come back with a clock behind its last words.
		let back = st.nodes.get(&s.from).is_none_or(|n| !st.online(&s.from, n, now));
		// Only fresh gossip is a sign of life, bounded by its own timestamp plus clock skew so a delayed copy
		// cannot extend a dead node's online window past the skew allowance.
		let fresh = s.ts_ms.saturating_add(GOSSIP_MAX_AGE_MS) >= now;
		let seen = now.min(s.ts_ms.saturating_add(MAX_SKEW_MS));
		let live = st.live_gossip(s.ts_ms, now, st.link_to(&s.from).is_none());
		let node = st.nodes.entry(s.from.clone()).or_insert_with(|| Node::new(key.clone()));
		// A gossip envelope already taken is never taken again (also not as "newer" after a clock rollback).
		// Copies only held aside in `pending` are not noted here, so they can still be taken once vouched.
		if node.seen_gossip.contains(&s.id) {
			return None;
		}
		let peers_changed = match s.kind {
			kind::NODE_INFO => {
				let mut info: NodeInfo = from_cbor(&s.body).ok()?;
				let rollback = back && live;
				let newer = s.ts_ms > node.info_ts || rollback;
				if info.name != s.from || info.key[..] != *key.as_bytes() || !newer {
					return None;
				}
				tidy::node_info(&mut info);
				// A stored copy replayed or sent on request: current only while a fresh heartbeat of the node says so.
				let vouched = node.hb_ts.saturating_add(GOSSIP_MAX_AGE_MS) >= now
					&& node.hb.as_ref().is_some_and(|h| h.seq == info.seq);
				if !fresh && !vouched {
					if node.pending.as_ref().is_none_or(|p| s.ts_ms > p.2) {
						node.pending = Some((info, env.clone(), s.ts_ms, s.id));
					}
					return None;
				}
				node.take_info(info, env.clone(), s.ts_ms, rollback, &key, now)
			}
			kind::HEARTBEAT => {
				let hb: Heartbeat = from_cbor(&s.body).ok()?;
				if !live || (s.ts_ms <= node.signed_hb_ts && !back) {
					return None;
				}
				(node.signed_hb_ts, node.hb_env) = (s.ts_ms, Some(env.clone()));
				node.take_hb(hb, s.ts_ms, back, &key, now)
			}
			_ => return None,
		};
		node.note_gossip(s.id);
		if fresh {
			node.last_seen_ms = node.last_seen_ms.max(seen);
		}
		Some(self.took(&mut st, link, &s.from, peers_changed))
	}

	/// After taking gossip from `from` on `link`: apply new introductions, ask for a newer NodeInfo, recompute.
	fn took(&self, st: &mut State, link: u64, from: &str, peers_changed: bool) -> Vec<MeshEvent> {
		if peers_changed {
			st.recompute_trust(self.me());
			self.sync_dialers(st);
			// A node `from` just introduced may have sent its NodeInfo before its key was known here (so it was
			// dropped): `from` holds it.
			let scope = st.scope_of(from).map(String::from);
			let missing: Vec<String> = self
				.known_names(st)
				.into_iter()
				.filter(|n| n != from && st.scope_of(n) == scope.as_deref())
				.filter(|n| st.nodes.get(n).is_none_or(|x| x.info.is_none()))
				.collect();
			for n in missing {
				self.want(st, link, &n, true);
			}
		}
		self.want(st, link, from, false);
		let mut ev = st.recompute(self.me());
		if let Some(n) = st.nodes.get_mut(from)
			&& let Some(now) = n.info.as_ref().map(|i| i.instance)
			&& now != n.instance
		{
			n.instance = now;
			ev.push(MeshEvent::Instance(from.into(), now));
		}
		ev
	}

	/// A beat from link `link`'s peer, taken as that peer's own signed heartbeat would be: the link authenticated it,
	/// so it says nothing about any other node and is never relayed.
	fn on_beat(&self, link: u64, b: Beat) -> Vec<MeshEvent> {
		let now = now_ms();
		let mut st = self.st();
		let Some((peer, key)) = st.links.get(&link).map(|l| (l.peer.clone(), l.key.clone())) else {
			return Vec::new();
		};
		// The gate an envelope from the peer passes.
		let known = st.key_of(&peer) == Some(&key) && st.allow_of(&peer).contains(&Permission::Message);
		let fresh = b.ts_ms <= now.saturating_add(MAX_SKEW_MS) && b.ts_ms.saturating_add(GOSSIP_MAX_AGE_MS) >= now;
		if !st.beat || !known || !fresh {
			return Vec::new();
		}
		let back = st.nodes.get(&peer).is_none_or(|n| !st.online(&peer, n, now));
		let seen = now.min(b.ts_ms.saturating_add(MAX_SKEW_MS));
		let live = st.heard_at(seen, now, false);
		let node = st.nodes.entry(peer.clone()).or_insert_with(|| Node::new(key.clone()));
		if !live || (b.ts_ms <= node.hb_ts && !back) {
			return Vec::new();
		}
		let peers_changed = node.take_hb(b.hb, b.ts_ms, back, &key, now);
		node.last_seen_ms = node.last_seen_ms.max(seen);
		self.took(&mut st, link, &peer, peers_changed)
	}

	/// Ask link `link`'s peer for `node`'s newest `NodeInfo` when the node's own heartbeat names a newer one than
	/// this node holds, or (`missing`) when it holds none: only a peer that takes beats, at most every
	/// [`WANT_EVERY`] per link and node.
	fn want(&self, st: &mut State, link: u64, node: &str, missing: bool) {
		let Some(q) = st
			.links
			.get(&link)
			.filter(|l| l.beat && st.beat)
			.map(|l| l.queue.clone())
		else {
			return;
		};
		let n = st.nodes.get(node);
		let held = n.and_then(|n| n.info.as_ref()).map(|i| i.seq);
		let heard = n.and_then(|n| n.hb.as_ref()).map(|h| h.seq);
		let seq = match (held, heard) {
			(None, s) if missing => s.unwrap_or(0),
			(h, Some(s)) if h.is_none_or(|h| h < s) => s,
			_ => return,
		};
		// The same seq again only after the refresh time: a peer whose view of `node` is another scope's never has it.
		let tick = tokio::time::Instant::now();
		let asked = |&(t, s): &(tokio::time::Instant, u64)| {
			let age = tick.duration_since(t);
			age < WANT_EVERY || (s == seq && age < INFO_EVERY)
		};
		let key = (link, node.to_string());
		if st.wanted.get(&key).is_some_and(asked) {
			return;
		}
		if q.push_frame(&Frame::Want(node.into()), Class::Gossip, Tally::Other)
			.is_ok()
		{
			st.wanted.insert(key, (tick, seq));
		}
	}

	/// Answer link `link`'s peer asking for `node`'s `NodeInfo` with the signed envelope held (default ttl, so a relay
	/// that asked on behalf of its side passes a newer copy on), when `node` is in that peer's scope; silence
	/// otherwise. When the `NodeInfo` is older than [`GOSSIP_MAX_AGE_MS`], also send the fresh heartbeat (or beat for
	/// this node) that vouches for it. `spent`: when the current minute began and the bytes answered in it, at most
	/// [`WANT_BYTES`].
	fn answer(&self, link: u64, node: &str, spent: &mut (tokio::time::Instant, usize)) {
		if spent.0.elapsed() >= Duration::from_secs(60) {
			*spent = (tokio::time::Instant::now(), 0);
		}
		if spent.1 >= WANT_BYTES {
			return;
		}
		let own_hb = (node == self.me()).then(|| self.inner.heartbeat.borrow().clone());
		let now = now_ms();
		let st = self.st();
		let Some(l) = st.links.get(&link) else { return };
		if st.key_of(&l.peer) != Some(&l.key) || !st.allow_of(&l.peer).contains(&Permission::Message) {
			return;
		}
		let scope = st.scope_of(&l.peer);
		let stale = |e: &Envelope| decode(e).is_ok_and(|s| s.ts_ms.saturating_add(GOSSIP_MAX_AGE_MS) < now);
		let live_hb = |e: &&Envelope| decode(e).is_ok_and(|s| st.live_gossip(s.ts_ms, now, true));
		let (env, vouch) = if node == self.me() {
			let env = st.self_envs.get(&scope.map(String::from)).cloned();
			let beat = env
				.as_ref()
				.filter(|e| stale(e) && l.beat && st.beat)
				.and(own_hb)
				.map(|mut hb| {
					hb.links = st.link_names();
					(st.beat_of(&hb, scope, now), Tally::Beat)
				});
			(env, beat)
		} else {
			let n = st
				.nodes
				.get(node)
				.filter(|_| node != l.peer && st.scope_of(node) == scope);
			let env = n.and_then(|n| n.info_env.clone());
			let hb = env
				.as_ref()
				.filter(|e| stale(e))
				.and_then(|_| n?.hb_env.as_ref().filter(live_hb).cloned())
				.map(|e| (Frame::Envelope(Envelope { ttl: DEFAULT_TTL, ..e }), Tally::Heartbeat));
			(env, hb)
		};
		let Some(b) = env.and_then(|e| encode(&Frame::Envelope(Envelope { ttl: DEFAULT_TTL, ..e })).ok()) else {
			return;
		};
		if spent.1 + b.len() > WANT_BYTES {
			// Nothing more this minute: later requests cost no encoding.
			spent.1 = WANT_BYTES;
			return debug!(peer = %l.peer, "requests for NodeInfo over the limit: dropped");
		}
		spent.1 += b.len();
		let _ = l.queue.try_push(b, Class::Gossip, Tally::NodeInfo);
		if let Some((f, tally)) = vouch
			&& let Ok(hb_b) = encode(&f)
		{
			if spent.1 + hb_b.len() > WANT_BYTES {
				spent.1 = WANT_BYTES;
				return debug!(peer = %l.peer, "requests for NodeInfo over the limit: dropped");
			}
			spent.1 += hb_b.len();
			let _ = l.queue.try_push(hb_b, Class::Gossip, tally);
		}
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
			let _ = q.push(b, Class::Control, Tally::Other).await;
		}
	}

	/// Pass a sealed unicast on to its next hop, waiting for room on that link.
	async fn forward(&self, to: &str, mut env: Envelope) {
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
			let _ = q.push(b, Class::Relay, Tally::Other).await;
		}
	}

	/// Pass a broadcast of kind `k` from `origin` on to the links of its scope.
	async fn flood(&self, mut env: Envelope, except: Option<u64>, k: u16, origin: &str, skip: &[String]) {
		if env.ttl <= 1 {
			return;
		}
		env.ttl -= 1;
		let scope = self.st().scope_of(origin).map(str::to_string);
		if let Ok(b) = encode(&Frame::Envelope(env)) {
			self.flood_bytes(b, except, k, Reach::Scope(scope.as_deref()), skip)
				.await;
		}
	}

	/// Queue an encoded envelope of kind `k` on every link `reach` names but `except` and those to `skip`.
	async fn flood_bytes(&self, b: Vec<u8>, except: Option<u64>, k: u16, reach: Reach<'_>, skip: &[String]) {
		let (class, tally) = (class_of(k), Tally::of_kind(k));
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
			let _ = q.push(b.clone(), class, tally).await;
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
			if q.push(b, Class::Control, Tally::of_kind(r.kind)).await.is_ok() {
				let _ = store.outbox_sent(r.id, now_ms());
			}
		}
	}

	async fn gossip_loop(self, mut local: watch::Receiver<NodeInfo>) {
		let mut shutdown = self.inner.shutdown.subscribe();
		let mut local_alive = true;
		// Twice as long on a metered uplink, while neighbours still hear two in each `offline_s`.
		let gossip = |m: &Self| {
			let metered = m.inner.heartbeat.borrow().net.metered;
			let (g, offline) = {
				let st = m.st();
				(st.cfg.mesh.gossip_s.max(1), st.cfg.mesh.offline_s)
			};
			Duration::from_secs(if metered { (2 * g).min(offline / 2).max(g) } else { g })
		};
		// The runtime's clock, which tests may pause and move on.
		let mut next_hb = tokio::time::Instant::now() + gossip(&self);
		let mut next_info = tokio::time::Instant::now() + INFO_EVERY;
		// New slots (a load-mode node's room) start a heartbeat round at once and put the next one an interval later.
		// Compared with the slots last sent, not last seen: they may change and change back while a `NodeInfo` goes out.
		let mut hb_rx = self.inner.heartbeat.clone();
		let mut hb_alive = true;
		let mut sent = self.broadcast_info(&BTreeSet::new()).await;
		loop {
			let force = tokio::select! {
				_ = stopped(&mut shutdown) => return,
				r = hb_rx.changed(), if hb_alive => {
					hb_alive = r.is_ok();
					if hb_rx.borrow().slots != sent {
						next_hb = tokio::time::Instant::now();
					}
					continue;
				}
				r = local.changed(), if local_alive => {
					local_alive = r.is_ok();
					BTreeSet::new()
				}
				_ = self.inner.links_changed.notified() => BTreeSet::new(),
				_ = tokio::time::sleep_until(next_info) => {
					next_info = tokio::time::Instant::now() + INFO_EVERY;
					self.st().refresh_due(now_ms())
				}
				_ = tokio::time::sleep_until(next_hb) => {
					next_hb = tokio::time::Instant::now() + gossip(&self);
					let (turned, slots) = self.broadcast_heartbeat().await;
					sent = slots;
					if turned.is_empty() {
						continue;
					}
					turned
				}
			};
			let slots = self.broadcast_info(&force).await;
			// Not every link got that `NodeInfo`: a round tells the rest.
			if slots != sent {
				sent = slots;
				next_hb = tokio::time::Instant::now();
			}
		}
	}

	/// What this build supports, or nothing while this node acts as an older one (tests).
	fn features(&self) -> Vec<String> {
		let mut f = vec![FEATURE_HANDOFF_PLAN.into()];
		let st = self.st();
		if st.beat {
			f.push(FEATURE_BEAT.into());
			f.push(FEATURE_JOB_WINDOW.into());
			f.push(FEATURE_JOB_ADJUST.into());
			if st.cfg.jobs.checkpoint_max_mb > 0 {
				f.push(FEATURE_JOB_CHECKPOINT.into());
			}
			f.push(FEATURE_USAGE.into());
			f.push(FEATURE_JOB_TOGETHER.into());
		}
		f
	}

	/// Sign this node's `NodeInfo` for each scope whose view changed (a new `seq`) or that is in `force` (the same
	/// `seq`, a new time), and send it to that scope's links. Returns the heartbeat's slots it read.
	async fn broadcast_info(&self, force: &BTreeSet<Option<String>>) -> Slots {
		let mut info = self.inner.local.borrow().clone();
		// The heartbeat's load and slots are newer than the daemon's last NodeInfo: a NodeInfo never undoes a beat.
		let hb = self.inner.heartbeat.borrow().clone();
		let slots = hb.slots.clone();
		if hb != Heartbeat::default() {
			(info.load, info.slots) = (hb.load, hb.slots);
		}
		(info.name, info.key, info.proto) = (self.me().into(), self.inner.key.as_bytes().to_vec(), PROTO);
		info.prekeys = self.inner.prekeys.lock().unwrap_or_else(|e| e.into_inner()).published();
		info.migration = self.inner.identity.migration();
		if info.software.is_empty() {
			info.software = SOFTWARE.into();
		}
		info.features = self.features();
		// One signed copy per scope, each sent only to that scope's links.
		let envs = {
			let mut st = self.st();
			let now = now_ms();
			info.links = st.link_names();
			let scopes = st.scopes();
			st.self_norms.retain(|s, _| scopes.contains(s));
			st.self_envs.retain(|s, _| scopes.contains(s));
			st.pace.retain(|s, _| scopes.contains(s));
			let mut envs = Vec::new();
			for s in scopes {
				let mut v = st.scoped_info(&info, s.as_deref());
				let norm = normalize(&v);
				let changed = st.self_norms.get(&s) != Some(&norm);
				if !changed && !force.contains(&s) {
					continue;
				}
				let seq = st.self_seqs.entry(s.clone()).or_default();
				if changed {
					// Time-based, so a restarted node is never behind its own last seq.
					*seq = (*seq + 1).max(now);
				}
				(v.seq, v.ts_ms) = (*seq, now);
				let env = to_cbor(&v).and_then(|b| self.inner.identity.seal(Dest::Broadcast, kind::NODE_INFO, b));
				let Ok(env) = env else { return slots };
				st.self_norms.insert(s.clone(), norm);
				st.self_envs.insert(s.clone(), env.clone());
				st.pace.entry(s.clone()).or_default().info_ms = now;
				envs.push((s, env));
			}
			(info.seq, info.ts_ms) = (st.self_seqs.get(&None).copied().unwrap_or(0), now);
			st.self_info = info;
			envs
		};
		for (scope, env) in envs {
			match encode(&Frame::Envelope(env)) {
				Ok(b) => {
					self.flood_bytes(b, None, kind::NODE_INFO, Reach::Scope(scope.as_deref()), &[])
						.await;
				}
				Err(e) => warn!("cannot gossip this node's info: {e}"),
			}
		}
		slots
	}

	/// Each gossip interval: the signed heartbeat to every scope that needs it (DESIGN.md, Routing), and a beat on
	/// every other link that takes beats. Returns the scopes that just came to hold a node known to take none (they
	/// need this node's `NodeInfo` fresh at once), and the slots it sent.
	async fn broadcast_heartbeat(&self) -> (BTreeSet<Option<String>>, Slots) {
		let mut hb = self.inner.heartbeat.borrow().clone();
		let slots = hb.slots.clone();
		let now = now_ms();
		let (signed, beats, turned) = {
			let mut st = self.st();
			hb.links = st.link_names();
			let tick = tokio::time::Instant::now();
			let (mut signed, mut turned) = (Vec::new(), BTreeSet::new());
			for s in st.scopes() {
				let far = st.far_nodes(s.as_deref());
				let (mixed, old) = st.mixed(s.as_deref(), &far);
				let mut v = st.scoped_heartbeat(&hb, s.as_deref());
				v.seq = st.self_seqs.get(&s).copied().unwrap_or(0);
				let m = mood(&v, st.cfg.presence.active_s.saturating_mul(1000));
				let pace = st.pace.entry(s.clone()).or_default();
				if old && !pace.old {
					turned.insert(s.clone());
				}
				pace.old = old;
				if let Some((_, f, _)) = &mut pace.far {
					f.retain(|n| far.contains(n));
				}
				// Relays pass it on to the nodes that hear this one only through them, so a new one gets it at once.
				let due = !far.is_empty()
					&& pace.far.as_ref().is_none_or(|(t, f, was)| {
						tick.duration_since(*t) >= FAR_BEAT || !far.is_subset(f) || *was != m
					});
				if mixed || due {
					if !mixed {
						pace.far = Some((tick, far, m));
					}
					signed.push((s, v));
				}
			}
			let sent: BTreeSet<Option<String>> = signed.iter().map(|(s, _)| s.clone()).collect();
			let beats: Vec<(Arc<Queue>, Frame)> = st
				.links
				.values()
				.filter(|l| l.beat && st.beat)
				.map(|l| (l.queue.clone(), st.scope_of(&l.peer).map(String::from)))
				.filter(|(_, s)| !sent.contains(s))
				.map(|(q, s)| (q, st.beat_of(&hb, s.as_deref(), now)))
				.collect();
			(signed, beats, turned)
		};
		for (q, f) in beats {
			let _ = q.push_frame(&f, Class::Gossip, Tally::Beat);
		}
		for (scope, hb) in signed {
			let env = to_cbor(&hb).and_then(|b| self.inner.identity.seal(Dest::Broadcast, kind::HEARTBEAT, b));
			if let Ok(b) = env.and_then(|e| encode(&Frame::Envelope(e))) {
				self.flood_bytes(b, None, kind::HEARTBEAT, Reach::Scope(scope.as_deref()), &[])
					.await;
			}
		}
		(turned, slots)
	}

	/// Outbox re-sends, offline expiry, store compaction.
	async fn housekeeping(self) {
		let mut shutdown = self.inner.shutdown.subscribe();
		let mut compacted: Option<Instant> = None;
		loop {
			if *shutdown.borrow() {
				return;
			}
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
