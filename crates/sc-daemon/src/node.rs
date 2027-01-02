//! The node's shared state, what it publishes to the mesh, and what it does with deliveries.

use crate::notice;
use anyhow::{Result, bail};
use sc_caps::Prober;
use sc_config::settable;
use sc_config::{Config, DialSpec, Grant, Paths, PeerConfig, Permission};
use sc_jobs::{Executor, Origin};
use sc_mesh::{Delivery, Mesh, MeshEvent};
use sc_proto::api::{Attachment, InboxItem, NodeStatus, StatusInfo, TrafficEvent};
use sc_proto::codec::{from_cbor, to_cbor};
use sc_proto::{
	AttachmentRef, Capability, Chat, ChatReceipt, Dest, Heartbeat, JobFrame, JobMsg, Load, MsgId, NodeInfo, PROTO,
	PassedOn, PathInfo, PeerRef, PresenceTouch, PublicKey, ReceiptState, SOFTWARE, SessionAddr, SessionInfo, Slots,
	StashFrame, StashMsg, TunnelFrame, TunnelMsg, kind, now_ms,
};
use sc_stash::Stash;
use sc_store::{InboxRecord, Store};
use sc_tunnel::Tunnels;
use serde::Serialize;
use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::sync::atomic::Ordering::Relaxed;
use std::sync::{Arc, LazyLock, Mutex, MutexGuard, RwLock};
use std::time::{Duration, Instant};
use tokio::sync::{Notify, mpsc, watch};
use tracing::{debug, info, warn};

/// Chat messages kept for `Traffic`.
const TRAFFIC_KEEP: usize = 1000;
/// Sessions or reads one traffic event lists at most (receipts come from other nodes).
const TRAFFIC_LIST_MAX: usize = 256;
/// A registered session without a refresh is forgotten after this long.
const SESSION_KEEP: Duration = Duration::from_secs(600);
const SESSIONS_EVERY: Duration = Duration::from_secs(10);
const PROBE_EVERY: Duration = Duration::from_secs(300);
const DESKTOP_RETRY: Duration = Duration::from_secs(60);
const PATHS_EVERY: Duration = Duration::from_secs(60);
const GROUP_REFUSAL_KEEP: Duration = Duration::from_secs(600);
/// How often admission by measured room reads this machine (a reading older than 10 s counts as none).
const METER_EVERY: Duration = Duration::from_secs(2);

/// This run of the daemon (`NodeInfo.instance`): the jobs it got die with it. Never 0, which says nothing.
static INSTANCE: LazyLock<u64> = LazyLock::new(|| {
	sc_proto::pq::random()
		.map_or_else(|_| now_ms(), u64::from_le_bytes)
		.max(1)
});

/// Everything the daemon's tasks share.
pub(crate) struct Node {
	pub paths: Paths,
	pub me: String,
	pub key: PublicKey,
	pub cfg: RwLock<Arc<Config>>,
	/// The config jobs, stash and tunnels started with (they keep it until a restart).
	pub engines: Arc<Config>,
	/// The job `PATH`, looked up again at each probe (see [`Node::path_env`]).
	pub path: Mutex<String>,
	pub store: Arc<Store>,
	pub mesh: Mesh,
	pub executor: Executor,
	pub origin: Origin,
	pub detached: crate::detached::Detached,
	pub stash: Arc<Stash>,
	pub notes: sc_notes::Notes,
	pub workspaces: Arc<sc_workspace::Workspaces>,
	/// Workspace frames for the workspace worker.
	pub ws_q: mpsc::Sender<crate::workspace::Queued>,
	pub tunnels: Tunnels,
	/// Locked only on blocking threads: `presence()` may run a command for up to a second.
	pub prober: Arc<Mutex<Prober>>,
	pub caps: Mutex<Vec<Capability>>,
	pub desktop: Mutex<BTreeMap<String, String>>,
	pub sessions: Mutex<Sessions>,
	/// What each local session's hooks last said, its waiter and its wakes.
	pub wake: Mutex<crate::wake::Wake>,
	/// Sessions staged for a move, and what other nodes staged here.
	pub(crate) handoff: Mutex<crate::handoff::Handoff>,
	/// Local time of the latest prompt typed at each node (this one, or one an ssh session came from).
	pub touches: Mutex<HashMap<String, u64>>,
	pub traffic: Mutex<VecDeque<TrafficEvent>>,
	/// The last group job refused because this node never sandboxes jobs.
	pub group_refusal: Mutex<Option<(Instant, String)>>,
	/// How each peer is reached (`kind`, `via`, `metered`), classified here.
	pub hints: Mutex<BTreeMap<String, PathInfo>>,
	/// Bumped whenever an inbox may have changed (a message or a drop arrived).
	pub inbox_seq: Arc<watch::Sender<u64>>,
	pub info: watch::Sender<NodeInfo>,
	pub heartbeat: watch::Sender<Heartbeat>,
	pub republish: Notify,
	pub reprobe: Notify,
	/// The next probe asks the login shell for its `PATH` again.
	pub ask_shell: std::sync::atomic::AtomicBool,
	pub shutdown: watch::Sender<bool>,
	/// Stash frames for the stash worker, with the live `[[group]]` entry of their origin's group.
	pub stash_q: mpsc::Sender<(String, StashFrame, Option<sc_config::GroupConfig>)>,
	/// What each other node has cost this one lately (`[limits]`).
	pub quotas: Quotas,
	/// Notify commands that may run at once.
	pub notify_slots: Arc<tokio::sync::Semaphore>,
	/// The TCP listeners in use (`team::follow_network` keeps them in step with `[listen] tcp`).
	pub listen: RwLock<Vec<crate::team::Listening>>,
	/// Held while listeners are opened or closed.
	pub listen_edit: tokio::sync::Mutex<()>,
	/// The config was read again: `[listen]`, `[discovery]` and the groups may have changed.
	pub listen_changed: Notify,
	/// This node's place at the hub in `[hub] at` (`hub::follow` keeps it).
	pub hub: Mutex<crate::hub::State>,
	/// The limits every TCP listener shares.
	pub gate: Arc<crate::team::Gate>,
	/// Open invites by slot.
	pub invites: Mutex<HashMap<u16, crate::team::OpenInvite>>,
	/// mDNS, started on first use (`None` when it cannot start here).
	pub mdns: std::sync::OnceLock<Option<mdns_sd::ServiceDaemon>>,
}

/// Per-node counters over fixed windows.
#[derive(Default)]
pub(crate) struct Quotas(Mutex<HashMap<(String, &'static str), Window>>);

struct Window {
	start: Instant,
	count: u64,
	bytes: u64,
	/// Events refused since the last one counted, across windows.
	refused: u64,
}

impl Quotas {
	/// Count one event of `bytes` from `node` against `what`, which allows `max.0` events and `max.1` bytes per
	/// `every`; false (nothing counted) when it would go over.
	pub fn take(&self, node: &str, what: &'static str, every: Duration, max: (u64, u64), bytes: u64) -> bool {
		self.take_noting(node, what, every, max, bytes).is_some()
	}

	/// [`Quotas::take`] that, when it counts, also gives how many events it refused since the last one it counted.
	pub fn take_noting(
		&self,
		node: &str,
		what: &'static str,
		every: Duration,
		max: (u64, u64),
		bytes: u64,
	) -> Option<u64> {
		let mut m = lock(&self.0);
		let w = m.entry((node.to_string(), what)).or_insert(Window {
			start: Instant::now(),
			count: 0,
			bytes: 0,
			refused: 0,
		});
		if w.start.elapsed() >= every {
			(w.start, w.count, w.bytes) = (Instant::now(), 0, 0);
		}
		if w.count >= max.0 || w.bytes.saturating_add(bytes) > max.1 {
			w.refused = w.refused.saturating_add(1);
			return None;
		}
		(w.count, w.bytes) = (w.count + 1, w.bytes + bytes);
		Some(std::mem::take(&mut w.refused))
	}
}

/// Sessions found by the adapters and sessions announced by hooks.
#[derive(Default)]
pub(crate) struct Sessions {
	found: Vec<SessionInfo>,
	registered: HashMap<(String, String), (SessionInfo, Instant)>,
}

pub(crate) fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
	m.lock().unwrap_or_else(|e| e.into_inner())
}

use sc_config::os::pid_alive;

fn addr_of(s: &SessionInfo) -> SessionAddr {
	SessionAddr {
		node: s.node.clone(),
		agent: s.agent.clone(),
		id: s.id.clone(),
	}
}

/// The address a peer is reached at: its first `addrs` entry, else an IP in its ssh or tcp dial line.
fn peer_addr(p: &PeerConfig) -> Option<String> {
	if let Some(a) = p.addrs.first() {
		return Some(a.clone());
	}
	let line = match p.dial.as_ref()? {
		DialSpec::Ssh(s) | DialSpec::Tcp(s) => s,
		_ => return None,
	};
	line.split_whitespace().find_map(|w| {
		let host = w.rsplit('@').next()?;
		let ip = host
			.parse::<std::net::IpAddr>()
			.or_else(|_| host.parse::<std::net::SocketAddr>().map(|s| s.ip()));
		ip.ok().map(|ip| ip.to_string())
	})
}

/// A single file name from the wire: no folders, nothing that walks up, no control characters or newlines (it is
/// shown to agents), and on Windows nothing it reads specially (`\`, `:`, device names; see `os::safe_part`).
fn plain_name(s: &str) -> bool {
	!s.is_empty()
		&& s.len() <= 255
		&& s != "."
		&& s != ".."
		&& !s.contains('/')
		&& !s.chars().any(char::is_control)
		&& sc_config::os::safe_part(s)
}

impl Node {
	pub fn cfg(&self) -> Arc<Config> {
		self.cfg.read().unwrap_or_else(|e| e.into_inner()).clone()
	}

	pub fn caps(&self) -> Vec<Capability> {
		lock(&self.caps).clone()
	}

	/// The members of group `g` as this node scopes them (its config peers and the nodes they introduced), for
	/// `--group` and group targets. A bad name or a group this config lacks is an error.
	pub fn group_members(&self, g: &str) -> Result<Vec<NodeStatus>> {
		if !sc_config::is_name(g) {
			bail!("bad group name {g:?}: group names are lowercase kebab-case")
		}
		if self.cfg().group(g).is_none() {
			bail!("there is no group {g} here: 'shared-compute group ls' lists them")
		}
		Ok(self
			.nodes()
			.into_iter()
			.filter(|n| n.group.as_deref() == Some(g))
			.collect())
	}

	/// Check a `--group` filter: the group exists here and `on`, when given, is one of its members.
	pub fn check_group_filter(&self, g: Option<&str>, on: Option<&str>) -> Result<()> {
		let Some(g) = g else { return Ok(()) };
		let members = self.group_members(g)?;
		if let Some(on) = on
			&& !members.iter().any(|n| n.info.name == on)
		{
			bail!(
				"{on} is not in group {g}: pick a member ('shared-compute nodes --group {g}'), or drop --on or --group"
			)
		}
		Ok(())
	}

	/// Addresses the TCP listeners are bound to now.
	pub fn listening(&self) -> Vec<std::net::SocketAddr> {
		let all = self.listen.read().unwrap_or_else(|e| e.into_inner());
		all.iter().map(|l| l.at).collect()
	}

	/// The mesh's nodes with the path facts known here laid over its measured ones.
	pub fn nodes(&self) -> Vec<NodeStatus> {
		let hints = self.path_hints();
		let mut nodes = self.mesh.nodes();
		for n in nodes.iter_mut().filter(|n| n.info.name != self.me) {
			let intro = n.introduced_by.is_some();
			let (jobs, store) = (n.send.iter().any(|s| s == "jobs"), n.send.iter().any(|s| s == "store"));
			resolve_star(&mut n.info.accepts_jobs_from, &self.me, intro && jobs);
			resolve_star(&mut n.info.stash_from, &self.me, intro && store);
			if let Some(h) = hints.get(&n.info.name) {
				let p = n.path.get_or_insert_with(PathInfo::default);
				(p.kind, p.via, p.metered) = (h.kind.clone(), h.via.clone(), h.metered);
			}
		}
		nodes
	}

	/// How each node is reached: the paths classified here, metered when either end is (this node's uplink or
	/// the local interface towards the peer, or the far node's uplink from its heartbeat).
	pub fn path_hints(&self) -> BTreeMap<String, PathInfo> {
		let own = self.heartbeat.borrow().net.metered;
		let mut hints = lock(&self.hints).clone();
		for (name, net) in self.mesh.net_info() {
			if own || net.metered {
				hints.entry(name).or_default().metered = true;
			}
		}
		hints
	}

	/// Classify how each peer is reached every minute and hand it to the mesh.
	pub async fn paths_loop(self: Arc<Self>) {
		loop {
			let mut hints = BTreeMap::new();
			for p in &self.cfg().peers {
				if let Some(addr) = peer_addr(p) {
					hints.insert(p.name.clone(), sc_caps::classify_path(&addr, None).await);
				} else if matches!(p.dial, Some(DialSpec::Hub(_))) {
					// On the local network the two link directly.
					let lan = (self.mesh.lan_addr(&p.name)).and_then(|a| a.parse::<std::net::SocketAddr>().ok());
					let path = match lan {
						Some(a) => sc_caps::classify_path(&a.ip().to_string(), None).await,
						None => PathInfo {
							kind: "relayed".into(),
							..Default::default()
						},
					};
					hints.insert(p.name.clone(), path);
				}
			}
			*lock(&self.hints) = hints;
			self.mesh.set_path_hints(self.path_hints());
			tokio::time::sleep(PATHS_EVERY).await;
		}
	}

	/// Live sessions here, sorted by agent and id (a stable order keeps gossip quiet).
	pub fn sessions(&self) -> Vec<SessionInfo> {
		let s = lock(&self.sessions);
		let mut all: BTreeMap<(String, String), SessionInfo> = BTreeMap::new();
		for x in &s.found {
			all.insert((x.agent.clone(), x.id.clone()), x.clone());
		}
		for (k, (x, _)) in &s.registered {
			let name = x.name.clone().or_else(|| all.get(k).and_then(|f| f.name.clone()));
			all.insert(k.clone(), SessionInfo { name, ..x.clone() });
		}
		all.into_values()
			.map(|mut x| {
				x.node = self.me.clone();
				x
			})
			.collect()
	}

	fn set_found(&self, found: Vec<SessionInfo>) {
		// A session whose waiter still waits is alive without hook events.
		let waited = lock(&self.wake).waited();
		let mut s = lock(&self.sessions);
		s.found = found;
		s.registered
			.retain(|k, (x, at)| (at.elapsed() < SESSION_KEEP || waited.contains(k)) && x.pid.is_none_or(pid_alive));
	}

	/// A hook or `whoami` announced a session.
	pub fn register(&self, mut s: SessionInfo) -> Result<()> {
		let short = |v: &str, max: usize| !v.is_empty() && v.len() <= max && !v.chars().any(char::is_control);
		if !short(&s.agent, 64) || !short(&s.id, 256) {
			bail!("a session needs an agent name and an id")
		}
		if s.cwd.len() > 4096 || s.name.as_ref().is_some_and(|n| n.len() > 256) {
			bail!("session name or folder too long")
		}
		s.node = self.me.clone();
		s.last_seen_ms = now_ms();
		lock(&self.sessions)
			.registered
			.insert((s.agent.clone(), s.id.clone()), (s, Instant::now()));
		self.republish.notify_one();
		Ok(())
	}

	/// Sessions here, or on every online node too.
	pub fn all_sessions(&self, all: bool) -> Vec<SessionInfo> {
		let mut out = self.sessions();
		if all {
			for n in self.nodes().into_iter().filter(|n| n.online && n.info.name != self.me) {
				let name = n.info.name;
				out.extend(n.info.sessions.into_iter().map(|mut s| {
					s.node = name.clone();
					s
				}));
			}
		}
		out
	}

	/// The parts of the config file's settings, as last read, that wait for a restart.
	fn waits_for_restart(&self) -> Vec<String> {
		let stale = stale(&self.cfg(), &self.engines);
		stale.into_iter().map(Into::into).collect()
	}

	pub fn status(&self) -> StatusInfo {
		let (links, down) = self.mesh.links();
		let last_group_refusal = lock(&self.group_refusal)
			.as_ref()
			.filter(|(at, _)| at.elapsed() < GROUP_REFUSAL_KEEP)
			.map(|(_, reason)| reason.clone());
		let paths = [
			("config", &self.paths.config_dir),
			("state", &self.paths.state_dir),
			("cache", &self.paths.cache_dir),
		]
		.into_iter()
		.map(|(k, v)| (k.to_string(), v.display().to_string()))
		.collect();
		StatusInfo {
			name: self.me.clone(),
			key: self.key.to_string(),
			software: SOFTWARE.into(),
			links,
			down,
			running_jobs: self.executor.running().len() as u32,
			outbox: self.store.outbox_len() as u32,
			hub: crate::hub::status(self),
			invites: lock(&self.invites).values().filter(|i| i.is_open()).count() as u32,
			paths,
			path_env: self.path_env(),
			listen: self.listening().iter().map(ToString::to_string).collect(),
			hint: crate::hint::line(self),
			wake_off: lock(&self.wake).foreground_line(),
			last_group_refusal,
			last_handoff_refusal: crate::handoff::refusal(self),
			cgroup_kills: self.executor.cgroup_kills(),
			mem_unenforced: self.executor.mem_unenforced(),
			draining: self.executor.slots().draining,
			restart_for: self.waits_for_restart(),
		}
	}

	/// This node's `NodeInfo` as it is now (the mesh fills in name, key, links, seq).
	fn build_info(&self) -> NodeInfo {
		let load = self.heartbeat.borrow().load.clone();
		let held = self.stash.used_mb();
		info_of(
			&self.cfg(),
			&self.engines,
			self.caps(),
			load,
			self.executor.slots(),
			held,
			self.sessions(),
		)
	}

	/// Rebuild `NodeInfo` now and every 10 s (with fresh session discovery), and whenever asked.
	pub async fn publish_loop(self: Arc<Self>) {
		let home = sc_config::home_dir().ok();
		let mut next_discovery = Instant::now();
		loop {
			if Instant::now() >= next_discovery {
				next_discovery = Instant::now() + SESSIONS_EVERY;
				if let Some(h) = home.clone()
					&& let Ok(found) = tokio::task::spawn_blocking(move || sc_agents::discover_all(&h)).await
				{
					self.set_found(found);
				}
			}
			let n = self.clone();
			if let Ok(info) = tokio::task::spawn_blocking(move || n.build_info()).await {
				self.info.send_if_modified(|cur| {
					let changed = *cur != info;
					if changed {
						*cur = info;
					}
					changed
				});
			}
			tokio::select! {
				_ = self.republish.notified() => {}
				_ = tokio::time::sleep_until(next_discovery.into()) => {}
			}
		}
	}

	/// A person typed at node `name` at `ts_ms`; only a newer time than the one held counts.
	pub fn touched(&self, name: String, ts_ms: u64) {
		let mut t = lock(&self.touches);
		let at = t.entry(name).or_default();
		*at = ts_ms.min(now_ms()).max(*at);
	}

	/// Publish a fresh heartbeat; returns whether this node's uplink is metered.
	pub async fn beat(&self) -> bool {
		let Some(mut hb) = sample(&self.prober, self.cfg(), self.executor.slots()).await else {
			return false;
		};
		hb.presence.prompt_age_ms = lock(&self.touches).get(&self.me).map(|t| now_ms().saturating_sub(*t));
		hb.presence.leaving = lock(&self.handoff).leaving;
		let metered = hb.net.metered;
		// The sample took time: publish the slots of now, so a slow beat never undoes a newer one.
		hb.slots = self.executor.slots();
		self.heartbeat.send_replace(hb);
		metered
	}

	/// A heartbeat every `mesh.gossip_s` (twice that on a metered uplink).
	pub async fn heartbeat_loop(self: Arc<Self>) {
		loop {
			let metered = self.beat().await;
			// Both ends' uplinks change between classifications.
			self.mesh.set_path_hints(self.path_hints());
			let every = self.cfg().mesh.gossip_s.max(1) * if metered { 2 } else { 1 };
			tokio::time::sleep(Duration::from_secs(every)).await;
		}
	}

	/// Admission by measured room (`jobs.admit = "load"`) and the pressure hint: read this machine every few seconds
	/// and give the executor the reading, with whether a person is using it now (its own presence, by the test
	/// notices use).
	pub async fn meter_loop(self: Arc<Self>) {
		let mut meter = sc_caps::Meter::new();
		// Heartbeats this loop may still send at once, refilled one per `gossip_s`: see below.
		let mut kicks = (2.0_f64, Instant::now());
		loop {
			let Ok((m, back)) = tokio::task::spawn_blocking(move || {
				let r = meter.read();
				(r, meter)
			})
			.await
			else {
				return;
			};
			meter = back;
			let active_ms = self.cfg().presence.active_s.saturating_mul(1000);
			let in_use = self.heartbeat.borrow().presence.active_within(active_ms);
			self.executor.set_reading(sc_jobs::Reading {
				cpus: m.cpus,
				busy: m.busy,
				load1: m.load1,
				mem_total_mb: m.mem_total_mb,
				mem_avail_mb: m.mem_avail_mb,
				in_use,
			});
			// A load-mode node that fills up or gets room again, and one whose free GPUs change, tells its links at once
			// (the mesh beats new slots), not at the next heartbeat; with the bucket, beats at most double whatever the readings do.
			let full = |s: &Slots| s.auto && (s.room == 0 || s.busy >= s.max);
			let g = self.cfg().mesh.gossip_s.max(1) as f64;
			kicks = ((kicks.0 + kicks.1.elapsed().as_secs_f64() / g).min(2.0), Instant::now());
			let (cur, prev) = (self.executor.slots(), self.heartbeat.borrow().slots.clone());
			let changed = full(&cur) != full(&prev) || cur.auto != prev.auto || cur.gpus_free != prev.gpus_free;
			if changed && kicks.0 >= 1.0 {
				kicks.0 -= 1.0;
				self.beat().await;
			}
			tokio::time::sleep(METER_EVERY).await;
		}
	}

	/// Nodes a person is using now, by the presence each shares (the test notices use); a node that shares none
	/// (a group's nodes, a node without a presence source) is not in use.
	pub fn in_use_nodes(&self) -> HashSet<String> {
		let active_ms = self.cfg().presence.active_s.saturating_mul(1000);
		notice::report(self)
			.into_iter()
			.filter(|(_, p, _)| p.active_within(active_ms))
			.map(|(n, _, _)| n)
			.collect()
	}

	/// The `PATH` that probes, jobs and notify commands get now.
	pub fn path_env(&self) -> String {
		lock(&self.path).clone()
	}

	async fn refresh_path(&self) {
		if let Some(p) = sc_caps::fresh_path(&self.cfg()).await {
			self.executor.set_path(&p);
			*lock(&self.path) = p;
		}
	}

	/// Re-run every probe with the current config, `PATH` and desktop, then swap the prober in.
	pub async fn reprobe_now(&self) {
		// Reading the registry runs nothing; a login shell runs the user's profile, so Unix asks it at a reload only.
		if cfg!(windows) || self.ask_shell.swap(false, Relaxed) {
			self.refresh_path().await;
		}
		// Runners belong to the executor, which keeps its startup config: advertise only what it can run.
		let cfg = Config {
			capabilities: self.engines.capabilities.clone(),
			..(*self.cfg()).clone()
		};
		let mut p = Prober::new(&cfg, &self.paths, &self.path_env());
		p.set_desktop_env(lock(&self.desktop).clone());
		let caps = p.refresh().await;
		self.executor.set_gpus(p.gpu_devices());
		self.executor.set_caps(caps.clone());
		*lock(&self.caps) = caps;
		let prober = self.prober.clone();
		let _ = tokio::task::spawn_blocking(move || *lock(&prober) = p).await;
		self.republish.notify_one();
	}

	/// Probes every 5 minutes and on request (reload, a desktop session appeared). The first run is done at start.
	/// A tool that a job installed is offered as soon as the job ends.
	pub async fn probe_loop(self: Arc<Self>) {
		let mut next = Instant::now() + PROBE_EVERY;
		loop {
			tokio::select! {
				_ = self.reprobe.notified() => {}
				_ = tokio::time::sleep_until(next.into()) => {}
				_ = self.executor.job_ended() => {
					self.offer_new_tools().await;
					continue;
				}
			}
			self.reprobe_now().await;
			next = Instant::now() + PROBE_EVERY;
		}
	}

	async fn offer_new_tools(&self) {
		// A Windows installer adds its own folder to `PATH`; elsewhere most land in one that is on it already.
		if cfg!(windows) {
			self.refresh_path().await;
		}
		let mut caps = self.caps();
		let tools = self.cfg().jobs.probe_tools.clone();
		let new = sc_caps::new_tools(&tools, &self.path_env(), &caps).await;
		if new.is_empty() {
			return;
		}
		caps.extend(new);
		self.executor.set_caps(caps.clone());
		*lock(&self.caps) = caps;
		self.republish.notify_one();
	}

	/// Look for a desktop session every minute while the stored one has no live session bus: the daemon may start
	/// before the desktop, catch a login process that has no bus yet, or outlive the login.
	pub async fn desktop_loop(self: Arc<Self>) {
		loop {
			tokio::time::sleep(DESKTOP_RETRY).await;
			if sc_caps::desktop_env_live(&lock(&self.desktop)) {
				continue;
			}
			let env = tokio::task::spawn_blocking(sc_caps::find_desktop_env)
				.await
				.unwrap_or_default();
			self.store_desktop(env);
		}
	}

	/// The desktop variables for a command started now (a notice): looked up again first when the stored ones
	/// lost their session bus, so the first notice after a new login shows too.
	pub(crate) fn desktop_now(&self) -> BTreeMap<String, String> {
		let cur = lock(&self.desktop).clone();
		if cur.is_empty() || sc_caps::desktop_env_live(&cur) {
			return cur;
		}
		let env = sc_caps::find_desktop_env();
		if self.store_desktop(env.clone()) { env } else { cur }
	}

	/// Keep newly found desktop variables and re-probe with them; false when there were none or nothing changed.
	fn store_desktop(&self, env: BTreeMap<String, String>) -> bool {
		{
			let mut cur = lock(&self.desktop);
			if env.is_empty() || *cur == env {
				return false;
			}
			*cur = env;
		}
		self.reprobe.notify_one();
		true
	}

	/// Idle runners every minute, expired received files every hour.
	pub async fn housekeeping(self: Arc<Self>) {
		let mut minutes = 0u64;
		loop {
			tokio::time::sleep(Duration::from_secs(60)).await;
			self.executor.stop_idle_runners().await;
			if minutes.is_multiple_of(60) {
				let stash = self.stash.clone();
				let _ = tokio::task::spawn_blocking(move || stash.expire_received()).await;
			}
			minutes += 1;
		}
	}

	/// Send a body without waiting (receipts, refusals): never from inside the delivery loop's own await, since
	/// a send to this node is looped back into the channel that loop drains.
	pub fn send_bg<T: Serialize>(&self, to: &str, kind: u16, body: &T, custody: bool) {
		let Ok(body) = to_cbor(body) else { return };
		let (mesh, to) = (self.mesh.clone(), to.to_string());
		tokio::spawn(async move {
			if let Err(e) = mesh.send(Dest::Node(to.clone()), kind, body, custody).await {
				debug!(to = %to, kind, "not sent: {e:#}");
			}
		});
	}

	pub async fn on_event(self: &Arc<Self>, ev: MeshEvent) {
		match ev {
			MeshEvent::Delivery(d) => self.on_delivery(d).await,
			MeshEvent::NodeDown(n) => self.tunnels.peer_down(&n),
			MeshEvent::Instance(n, i) => self.origin.node_instance(&n, i),
			MeshEvent::NodeUp(n) => {
				self.executor.node_up(&n);
				self.origin.node_up(&n);
				crate::notes::sync(self, &n, true);
				self.workspaces.peer_up(&n);
			}
			MeshEvent::KeyPinned(n) => {
				if let Err(e) = self.reload() {
					warn!(peer = %n, "config reload after pinning its v2 key failed: {e:#}");
				}
			}
		}
	}

	async fn on_delivery(self: &Arc<Self>, d: Delivery) {
		let Delivery {
			id,
			from,
			kind,
			body,
			allow,
			sandbox,
			group,
		} = d;
		let may = |p: Permission| allow.contains(&p);
		match kind {
			kind::CHAT => match from_cbor::<Chat>(&body) {
				Ok(mut chat) => {
					// A group's member writes to sessions here itself.
					if group.is_some() {
						chat.passed_on = None;
					}
					if let Some(p) = chat.passed_on.take() {
						return self.take_passed(&from, chat, p, body.len());
					}
					self.node_receipt(&from, id, &chat);
					if self.chat_fits(&from, group.as_deref(), &chat, body.len()) {
						if let Err(e) = self.deliver_chat(&from, id, chat, None) {
							warn!("could not keep a message: {e:#}");
						}
					} else {
						debug!(from = %from, "dropped a chat over the limits")
					}
				}
				Err(e) => debug!(from = %from, "unreadable chat: {e}"),
			},
			kind::CHAT_RECEIPT => {
				if let Ok(r) = from_cbor::<ChatReceipt>(&body)
					&& r.session.node == from
				{
					self.apply_receipt(&r);
					crate::handoff::received(self, &r);
				}
			}
			kind::JOB => {
				if let Ok(f) = from_cbor::<JobFrame>(&body) {
					let rights = (may(Permission::Jobs), may(Permission::Store));
					self.deliver_job(&from, rights, sandbox, group.as_deref(), f);
				}
			}
			kind::STASH => {
				let Ok(f) = from_cbor::<StashFrame>(&body) else { return };
				let limits = self.group_limits(group.as_deref());
				let offer = matches!(f.msg, StashMsg::Offer { .. } | StashMsg::FilesPart { .. });
				let refusal = if sc_stash::needs_store(&f.msg) && !may(Permission::Store) {
					Some(format!("{from} may not store files on {}", self.me))
				} else {
					limits.as_ref().err().filter(|_| offer).cloned()
				};
				if let Some(reason) = refusal {
					info!(from = %from, "refused a stash offer: {reason}");
					let msg = StashMsg::Rejected { reason };
					self.send_bg(
						&from,
						kind::STASH,
						&StashFrame {
							item: f.item,
							seq: 0,
							msg,
						},
						false,
					);
				} else {
					// Ordered, blocking writes on the stash worker; a full queue slows the links down.
					let _ = self.stash_q.send((from, f, limits.ok().flatten())).await;
				}
			}
			kind::TUNNEL => {
				let Ok(f) = from_cbor::<TunnelFrame>(&body) else { return };
				if matches!(f.msg, TunnelMsg::Open { .. }) && !may(Permission::Tunnel) {
					info!(from = %from, "refused a tunnel: no tunnel permission");
					let reason = format!("{from} may not open tunnels on {}", self.me);
					let msg = TunnelMsg::Error { reason };
					self.send_bg(
						&from,
						kind::TUNNEL,
						&TunnelFrame {
							conn: f.conn,
							seq: 0,
							msg,
						},
						false,
					);
				} else {
					self.tunnels.deliver(&from, f);
				}
			}
			kind::NOTICE if may(Permission::Message) => match from_cbor::<notice::NoticeBody>(&body) {
				Ok(b) => notice::show(self, &from, b),
				Err(e) => debug!(from = %from, "unreadable notice: {e}"),
			},
			kind::NOTES => crate::notes::deliver(self, &from, &body),
			kind::WORKSPACE => crate::workspace::deliver(self, &from, &body, sandbox).await,
			kind::HANDOFF | kind::HANDOFF_GO => {
				crate::handoff::deliver(self, &from, &body, &allow, sandbox, group.as_deref()).await
			}
			// A touch steers where notices go: only from a node this one sends notices to.
			kind::PRESENCE_TOUCH if self.mesh.may_send(&from, Grant::Notify) => {
				if let Ok(t) = from_cbor::<PresenceTouch>(&body)
					&& (t.node == self.me || self.mesh.nodes().iter().any(|n| n.info.name == t.node))
				{
					self.touched(t.node, t.ts_ms);
				}
			}
			_ => debug!(from = %from, kind, "ignored a delivery"),
		}
	}

	/// Whether a chat from another node is within `[limits]`: its text length, the hourly count and bytes of that node
	/// and of its group (`group`: all members share one node's), and how many of its messages, and of its group's,
	/// wait unread here. A group's messages kept here, read or not, stay within `unread_per_group`: its oldest read
	/// ones make room.
	fn chat_fits(&self, from: &str, group: Option<&str>, chat: &Chat, bytes: usize) -> bool {
		let l = self.cfg().limits.clone();
		let (hour, most) = (
			Duration::from_secs(3600),
			(l.chat_per_hour, l.chat_mb_per_hour.saturating_mul(1 << 20)),
		);
		let fits = chat.text.len() as u64 <= l.chat_text_kb.saturating_mul(1024)
			&& (self.store.inbox_unread_from(from) as u64) < l.unread_per_node
			&& group.is_none_or(|g| (self.store.inbox_unread_in(g) as u64) < l.unread_per_group)
			&& self.quotas.take(from, "chat", hour, most, bytes as u64)
			&& group.is_none_or(|g| self.quotas.take(g, "group chat", hour, most, bytes as u64));
		if let Some(g) = group.filter(|_| fits) {
			self.store
				.inbox_make_room(g, usize::try_from(l.unread_per_group).unwrap_or(usize::MAX));
		}
		fits
	}

	/// A message that own node `from` passes on to the successor of one of its sessions. It is kept once, and the
	/// receipt says that it is; without one `from` sends it again later. It takes at most half of what `[limits]` leave
	/// `from`, so that the messages `from` writes itself still fit.
	fn take_passed(&self, from: &str, mut chat: Chat, mut p: PassedOn, bytes: usize) {
		let (Some(n), Some(agent), Some(id)) = (&chat.target.node, &chat.target.agent, &chat.target.session) else {
			return debug!(from = %from, "dropped a message passed on to no session");
		};
		let to = SessionAddr {
			node: n.clone(),
			agent: agent.clone(),
			id: id.clone(),
		};
		if to.node != self.me {
			return;
		}
		let s = SessionInfo {
			node: to.node.clone(),
			agent: to.agent.clone(),
			id: to.id.clone(),
			..Default::default()
		};
		let (of, id) = (p.id, sc_proto::passed_id(p.id, &to));
		// A resumed session keeps its id, so a message sent to every node may have come here by itself.
		let held =
			|r: &InboxRecord| r.item.id == id || r.item.id == of && r.target.session.is_some() && r.target.matches(&s);
		if !self.store.inbox_has(held) {
			let l = self.cfg().limits.clone();
			crate::handoff::cut(&mut chat.text, l.chat_text_kb.saturating_mul(1024));
			let (hour, half) = (Duration::from_secs(3600), |n: u64| n.div_ceil(2));
			let most = (half(l.chat_per_hour), half(l.chat_mb_per_hour.saturating_mul(1 << 20)));
			if self.store.inbox_unread_from(from) as u64 >= half(l.unread_per_node)
				|| !self.quotas.take(from, "chat passed on", hour, most, bytes as u64)
				|| !self.chat_fits(from, None, &chat, bytes)
			{
				return debug!(from = %from, "no room now for a message passed on");
			}
			if p.group.as_deref().is_some_and(|g| !sc_config::is_name(g)) {
				(p.group, p.quiet) = (None, true);
			}
			chat.passed_on = Some(p);
			// No receipt: `from` keeps it and sends it again.
			if let Err(e) = self.deliver_chat(from, id, chat, None) {
				return warn!("a message that {from} passed on is not kept: {e:#}");
			}
		}
		if self.store.inbox_has(held) {
			self.receipt(from, id, to, ReceiptState::Delivered);
		}
	}

	/// `(may_run, may_store)`: the origin's `jobs` and `store` here. `sandbox`: the origin's group sandboxes its jobs,
	/// whatever its `Submit` says. `group`: the origin's group as this node sees it, whose limits its jobs run within.
	fn deliver_job(
		&self,
		from: &str,
		(may_run, may_store): (bool, bool),
		sandbox: bool,
		group: Option<&str>,
		mut f: JobFrame,
	) {
		if let JobMsg::Submit(spec) = &mut f.msg {
			spec.sandbox |= sandbox;
			let limits = self.group_limits(group);
			let verdict = match (&limits, may_run) {
				// Kept results are a stash: a group member needs the same right for them.
				(Ok(_), true) if spec.keep_remote && group.is_some() && !may_store => Err(format!(
					"{from} may not keep results on {}: it may not store files there (run without --keep-remote)",
					self.me
				)
				.into()),
				(Ok(g), true) => self.executor.check_group(from, spec, &self.caps(), g.as_ref()),
				(Err(e), true) => Err(e.clone().into()),
				(_, false) => Err(format!("{from} may not run jobs on {}", self.me).into()),
			};
			match verdict {
				Ok(()) => self.executor.deliver_group(from, f, limits.ok().flatten().as_ref()),
				Err(r) => {
					if r.why == sc_jobs::GROUP_SANDBOX_REFUSAL {
						*lock(&self.group_refusal) = Some((Instant::now(), r.why.clone()));
						warn!("refused a group job: {}", r.why);
					} else {
						info!(from = %from, "refused a job: {}", r.why);
					}
					let msg = r.msg();
					self.send_bg(
						from,
						kind::JOB,
						&JobFrame {
							job: f.job,
							seq: 0,
							msg,
						},
						true,
					);
				}
			}
			return;
		}
		// Taking a job up again needs the right to run it still; the answer is the one for a job not held.
		if matches!(f.msg, JobMsg::Resume { .. }) && !may_run {
			info!(from = %from, "refused to take a job up: no jobs permission");
			let msg = JobMsg::Error {
				reason: sc_jobs::not_held(f.job),
				lost: false,
			};
			self.send_bg(
				from,
				kind::JOB,
				&JobFrame {
					job: f.job,
					seq: 0,
					msg,
				},
				false,
			);
			return;
		}
		// Each side ignores jobs it does not know; the executor answers some frames for those.
		if !self.origin.deliver(from, f.clone()) {
			self.executor.deliver(from, f);
		}
	}

	/// The live `[[group]]` entry of group `g` (an origin's, as this node sees it), whose limits apply to what its
	/// nodes ask here. A group no longer in the config refuses rather than leave them unlimited.
	fn group_limits(&self, g: Option<&str>) -> Result<Option<sc_config::GroupConfig>, String> {
		match g {
			None => Ok(None),
			Some(g) => self
				.cfg()
				.group(g)
				.cloned()
				.map(Some)
				.ok_or_else(|| format!("group {g} is no longer configured on {}", self.me)),
		}
	}

	/// Keep a chat for the local sessions it targets and tell its sender which ones it reached. `local` are the
	/// attachments of a message sent from this node to itself (the original files). An error: it is not on disk.
	pub fn deliver_chat(&self, from: &str, id: MsgId, chat: Chat, local: Option<Vec<Attachment>>) -> Result<()> {
		if chat.target.node.as_ref().is_some_and(|n| *n != self.me) {
			return Ok(());
		}
		let matched: Vec<SessionAddr> = self
			.sessions()
			.iter()
			.filter(|s| chat.target.matches(s))
			.map(addr_of)
			.collect();
		if matched.is_empty() && chat.target.node.is_none() && !crate::handoff::follows(self, &chat.target) {
			return Ok(());
		}
		let from_session = chat
			.from_session
			.filter(|s| s.node == from)
			.and_then(sc_mesh::tidy::chat_session);
		let attachments = local.unwrap_or_else(|| chat.attachments.iter().map(|a| self.expected(from, a)).collect());
		let item = InboxItem {
			id,
			from_node: from.into(),
			from_session: from_session.clone(),
			text: chat.text.clone(),
			ts_ms: chat.ts_ms,
			reply_to: chat.reply_to,
			read: false,
			attachments,
			passed_on: chat.passed_on.clone(),
		};
		let rec = InboxRecord {
			item,
			target: chat.target.clone(),
			read_by: Vec::new(),
			arrived_ms: now_ms(),
			group: self.mesh.group_of(from),
		};
		let event = in_event(&rec, matched.clone());
		self.store.inbox_add(rec)?;
		self.inbox_seq.send_modify(|n| *n += 1);
		if from != self.me {
			self.traffic_push(event);
		}
		for s in matched {
			self.receipt(from, id, s, ReceiptState::Delivered);
		}
		Ok(())
	}

	/// Where an attachment's file is (or will be) once its drop arrived; served blank until it exists.
	fn expected(&self, from: &str, a: &AttachmentRef) -> Attachment {
		expected_in(&self.paths.received(), from, a)
	}

	/// Record a receipt here, and send it to the message's origin when that is another node that may see this
	/// node's sessions.
	pub fn receipt(&self, to: &str, msg_id: MsgId, session: SessionAddr, state: ReceiptState) {
		let r = ChatReceipt { msg_id, session, state };
		self.apply_receipt(&r);
		if to != self.me && !self.hides_sessions(to) {
			self.send_bg(to, kind::CHAT_RECEIPT, &r, false);
		}
	}

	/// A group that does not see this node's sessions hears one receipt for the node as a whole for each chat that
	/// arrives for it, sent before the limits and the matching (whether a chat is kept depends on both), so its
	/// targets cannot probe for sessions; `receipt` keeps the per-session ones from it.
	fn node_receipt(&self, from: &str, id: MsgId, chat: &Chat) {
		if !self.hides_sessions(from) || chat.target.node.as_ref().is_some_and(|n| *n != self.me) {
			return;
		}
		let r = ChatReceipt {
			msg_id: id,
			session: SessionAddr {
				node: self.me.clone(),
				agent: String::new(),
				id: String::new(),
			},
			state: ReceiptState::Delivered,
		};
		self.send_bg(from, kind::CHAT_RECEIPT, &r, false);
	}

	/// Whether `node` is in a group that does not see this node's sessions (no `share_sessions`).
	pub(crate) fn hides_sessions(&self, node: &str) -> bool {
		self.mesh
			.group_of(node)
			.is_some_and(|g| self.cfg().group(&g).is_none_or(|g| !g.share_sessions))
	}

	fn apply_receipt(&self, r: &ChatReceipt) {
		for e in lock(&self.traffic).iter_mut().filter(|e| e.id == r.msg_id) {
			let list = match r.state {
				ReceiptState::Delivered => &mut e.delivered,
				ReceiptState::Read => &mut e.read,
			};
			if !list.contains(&r.session) && list.len() < TRAFFIC_LIST_MAX {
				list.push(r.session.clone());
			}
		}
	}

	pub fn traffic_push(&self, e: TrafficEvent) {
		let mut t = lock(&self.traffic);
		if t.len() >= TRAFFIC_KEEP {
			t.pop_front();
		}
		t.push_back(e);
	}

	/// The session an `Inbox` call reads for: a known local session (its name matters for targets), or this node.
	pub fn inbox_session(&self, s: Option<SessionAddr>) -> SessionInfo {
		let Some(a) = s else {
			return SessionInfo {
				node: self.me.clone(),
				..Default::default()
			};
		};
		self.sessions()
			.into_iter()
			.find(|x| x.agent == a.agent && x.id == a.id)
			.unwrap_or(SessionInfo {
				node: self.me.clone(),
				agent: a.agent,
				id: a.id,
				..Default::default()
			})
	}

	/// Re-read the config: the mesh (peers, policy), listeners, probes, presence and what `NodeInfo` advertises follow
	/// it.
	/// Jobs (but `jobs.admit`), stash and tunnels keep the config they started with until the daemon restarts.
	pub fn reload(&self) -> Result<()> {
		let cfg = Config::load(&self.paths)?;
		if cfg.name != self.me {
			bail!(
				"the node name changed from {} to {}: restart the daemon",
				self.me,
				cfg.name
			)
		}
		// `jobs.admit` switches here; the rest of `[jobs]` is the executor's startup config.
		self.executor.set_admit(cfg.jobs.admit);
		let stale = stale(&cfg, &self.engines);
		if !stale.is_empty() {
			warn!("restart the daemon to apply the changes to {}", stale.join(", "));
		}
		let (cfg, was) = (Arc::new(cfg), self.cfg());
		for k in settable::KEYS {
			let [old, new] = [&was, &cfg].map(|c| settable::show(settable::current(c, k.name).as_ref()));
			if old != new {
				info!("{} changed from {old} to {new}", k.name);
			}
		}
		self.mesh.reload(cfg.clone());
		*self.cfg.write().unwrap_or_else(|e| e.into_inner()) = cfg;
		self.ask_shell.store(true, Relaxed);
		self.reprobe.notify_one();
		self.republish.notify_one();
		self.listen_changed.notify_one();
		self.detached.news();
		crate::notes::sync_all(self);
		info!("config reloaded");
		Ok(())
	}
}

/// A message that came from another node, as `traffic` shows it.
fn in_event(r: &InboxRecord, delivered: Vec<SessionAddr>) -> TrafficEvent {
	TrafficEvent {
		id: r.item.id,
		ts_ms: r.item.ts_ms,
		direction: "in".into(),
		from_node: r.item.from_node.clone(),
		from_session: r.item.from_session.clone(),
		target: r.target.clone(),
		delivered,
		read: r.read_by.clone(),
		preview: sc_config::text::one_line(&r.item.text, 120),
		reply_to: r.item.reply_to,
	}
}

/// The kept messages from other nodes as traffic: one from before a restart can still be answered by its id.
pub fn past_traffic(store: &Store, me: &str) -> VecDeque<TrafficEvent> {
	let kept = store.inbox_all();
	let from_others = kept.iter().rev().filter(|r| r.item.from_node != me);
	let mut events: VecDeque<_> = from_others
		.take(TRAFFIC_KEEP)
		.map(|r| in_event(r, r.read_by.clone()))
		.collect();
	events.make_contiguous().reverse();
	events
}

/// The parts of `cfg` that differ from what jobs, stash, tunnels and the listeners' limits started with (`e`): a
/// reload cannot apply them. `sc_config::settable` marks its keys from these.
fn stale(cfg: &Config, e: &Config) -> Vec<&'static str> {
	// `jobs.admit` switches on a reload, and the probes read `jobs.root`.
	let jobs = sc_config::JobsConfig {
		admit: e.jobs.admit,
		root: e.jobs.root,
		..cfg.jobs.clone()
	};
	[
		("[jobs]", jobs != e.jobs),
		("[stash]", cfg.stash != e.stash),
		("[tunnel]", cfg.tunnel != e.tunnel),
		("[files]", cfg.files != e.files),
		(
			"[limits] notify_commands",
			cfg.limits.notify_commands != e.limits.notify_commands,
		),
		(
			"[limits] files_mb_per_node",
			cfg.limits.files_mb_per_node != e.limits.files_mb_per_node,
		),
		("[env]", cfg.env != e.env),
		(
			"[listen] handshakes_per_minute",
			cfg.listen.handshakes_per_minute != e.listen.handshakes_per_minute,
		),
		("[listen] max_pending", cfg.listen.max_pending != e.listen.max_pending),
		("[[capability]]", cfg.capabilities != e.capabilities),
	]
	.into_iter()
	.filter_map(|(name, changed)| changed.then_some(name))
	.collect()
}

/// A node's `*` ("every introduced node it allows") means this node only when it knows that node through an
/// introduction and may send it the work; then it becomes this node's name, else it goes.
fn resolve_star(list: &mut Vec<String>, me: &str, applies: bool) {
	let had = list.iter().any(|n| n == "*");
	// Every `*`: the list is the other node's claim and may repeat it.
	list.retain(|n| n != "*");
	if had && applies && !list.iter().any(|n| n == me) {
		list.push(me.into());
	}
}

/// A `NodeInfo` from the config (`engines`: what jobs and stash started with) and what the node knows now.
pub(crate) fn info_of(
	cfg: &Config,
	engines: &Config,
	caps: Vec<Capability>,
	load: Load,
	slots: Slots,
	stash_used_mb: u64,
	sessions: Vec<SessionInfo>,
) -> NodeInfo {
	let (os, arch) = sc_caps::os_arch();
	// `*` when introduced nodes of any scope have `p`; each scope's copy keeps it only for its own (sc-mesh).
	let scopes: Vec<Option<&str>> = std::iter::once(None)
		.chain(cfg.groups.iter().map(|g| Some(g.name.as_str())))
		.collect();
	let allowed = |p: Permission, on: bool| -> Vec<String> {
		if !on {
			return Vec::new();
		}
		let mut v: Vec<String> = cfg.peers.iter().filter(|x| x.may(p)).map(|x| x.name.clone()).collect();
		if scopes.iter().any(|g| sc_mesh::introduced_allow(cfg, *g).contains(&p)) {
			v.push("*".into());
		}
		v
	};
	NodeInfo {
		software: SOFTWARE.into(),
		proto: PROTO,
		os,
		arch,
		hostname: sc_caps::hostname(),
		caps,
		load,
		slots,
		peers: cfg
			.peers
			.iter()
			.map(|p| PeerRef {
				name: p.name.clone(),
				key: p.key.as_bytes().to_vec(),
			})
			.collect(),
		accepts_jobs_from: allowed(Permission::Jobs, engines.jobs.max_jobs != Some(0)),
		auto_place: cfg.jobs.auto_place,
		stash_from: allowed(Permission::Store, engines.stash.max_gb > 0),
		stash_max_mb: engines.stash.max_gb.saturating_mul(1024),
		stash_used_mb,
		notes_from: sc_notes::notes_from(cfg),
		notes_signed: true,
		workspace_from: sc_workspace::workspace_from(cfg),
		handoff_from: crate::handoff::handoff_from(cfg),
		job_resume: cfg.jobs.resume,
		instance: *INSTANCE,
		sessions,
		..Default::default()
	}
}

/// A heartbeat sampled now (load, presence, uplink), off the async threads: presence may run a command.
pub(crate) async fn sample(prober: &Arc<Mutex<Prober>>, cfg: Arc<Config>, slots: Slots) -> Option<Heartbeat> {
	let prober = prober.clone();
	let (load, presence, net) = tokio::task::spawn_blocking(move || {
		let p = lock(&prober);
		(p.load(), p.presence(), sc_caps::net_info(&cfg))
	})
	.await
	.ok()?;
	Some(Heartbeat {
		load,
		slots,
		presence,
		net,
		..Default::default()
	})
}

/// Where attachment `a` of a message from `from` lands under `received` (see `Stash::received_dir`). An unsafe name
/// is refused and never shown.
fn expected_in(received: &std::path::Path, from: &str, a: &AttachmentRef) -> Attachment {
	let mut out = Attachment {
		name: a.name.clone(),
		size: a.size,
		..Default::default()
	};
	match a.drop {
		Some(drop) if plain_name(&a.name) => {
			let dir = received.join(from).join(drop.to_string());
			out.path = dir.join(&a.name).display().to_string();
		}
		Some(_) => (out.name, out.error) = ("(refused name)".into(), Some("unsafe file name".into())),
		None => out.error = Some("not sent".into()),
	}
	out
}

/// Files that have not arrived (or are gone) are shown with an empty path.
pub(crate) fn arrived(mut items: Vec<InboxItem>) -> Vec<InboxItem> {
	for a in items.iter_mut().flat_map(|i| i.attachments.iter_mut()) {
		if !a.path.is_empty() && std::fs::symlink_metadata(&a.path).is_err() {
			a.path.clear();
		}
	}
	items
}

/// Stash frames in arrival order on one blocking thread (`Stash::deliver` writes and fsyncs).
pub(crate) fn stash_worker(
	stash: Arc<Stash>,
	mut rx: mpsc::Receiver<(String, StashFrame, Option<sc_config::GroupConfig>)>,
	inbox_seq: Arc<watch::Sender<u64>>,
) {
	while let Some((from, f, group)) = rx.blocking_recv() {
		stash.deliver_group(&from, f, group.as_ref());
		if !stash.take_arrived().is_empty() {
			inbox_seq.send_modify(|n| *n += 1);
		}
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn only_the_limits_of_the_listeners_need_a_restart() {
		let base = Config::default();
		let mut changed = base.clone();
		changed.listen.tcp = vec!["127.0.0.1:7810".into()];
		changed.discovery.mdns = true;
		assert!(stale(&changed, &base).is_empty());
		changed.listen.max_pending = 8;
		assert_eq!(stale(&changed, &base), ["[listen] max_pending"]);
	}

	/// `config set` says a key needs a restart exactly when a reload would call it stale.
	#[test]
	fn a_setting_needs_a_restart_exactly_when_the_reload_calls_it_stale() {
		use sc_config::settable::{KEYS, current};
		let d = tempfile::tempdir().unwrap();
		let p = Paths::from_home(d.path());
		sc_config::init(&p, Some("alpha")).unwrap();
		let base = Config::load(&p).unwrap();
		for k in KEYS {
			Config::set_key(&p, k, Some(&k.other(current(&base, k.name).as_ref()))).unwrap();
			let changed = Config::load(&p).unwrap();
			assert_ne!(changed, base, "{}", k.name);
			let stale = stale(&changed, &base);
			assert_eq!(!stale.is_empty(), k.restart, "{}: {stale:?}", k.name);
			Config::set_key(&p, k, None).unwrap();
		}
	}

	#[test]
	fn a_message_from_before_a_restart_is_in_the_traffic() {
		let d = tempfile::tempdir().unwrap();
		let store = Store::open(&Paths::from_home(d.path())).unwrap();
		let ids: Vec<MsgId> = ["beta", "me", "beta"]
			.into_iter()
			.map(|from| {
				let item = InboxItem {
					id: MsgId::random(),
					from_node: from.into(),
					from_session: None,
					text: "hello".into(),
					ts_ms: 1,
					reply_to: None,
					read: false,
					attachments: vec![],
					passed_on: None,
				};
				let id = item.id;
				let rec = InboxRecord {
					item,
					target: Default::default(),
					read_by: vec![],
					arrived_ms: now_ms(),
					group: None,
				};
				store.inbox_add(rec).unwrap();
				id
			})
			.collect();
		let past = past_traffic(&store, "me");
		assert_eq!(past.iter().map(|e| e.id).collect::<Vec<_>>(), [ids[0], ids[2]]);
		assert!(past.iter().all(|e| e.direction == "in" && e.preview == "hello"));
	}

	#[test]
	fn reload_stale_ignores_jobs_admit_and_flags_other_jobs_fields() {
		let base = Config::default();
		let mut admit_only = base.clone();
		admit_only.jobs.admit = sc_config::Admit::Load;
		assert!(
			stale(&admit_only, &base).is_empty(),
			"changing only jobs.admit must not report [jobs] stale"
		);
		assert!(
			stale(&base, &admit_only).is_empty(),
			"switching back to slots must not report [jobs] stale"
		);
		let mut root_only = base.clone();
		root_only.jobs.root = true;
		assert!(
			stale(&root_only, &base).is_empty(),
			"the probes read jobs.root after a reload"
		);
		let mut other_jobs = admit_only;
		other_jobs.jobs.max_jobs = Some(7);
		assert_eq!(
			stale(&other_jobs, &base),
			vec!["[jobs]"],
			"changing another [jobs] field must report [jobs] stale"
		);
	}

	#[test]
	fn peer_addresses() {
		let p = |addrs: Vec<String>, dial: Option<DialSpec>| PeerConfig {
			dial,
			addrs,
			..PeerConfig::new("x", sc_proto::Identity::generate("x").public())
		};
		let ssh = |s: &str| Some(DialSpec::Ssh(s.into()));
		assert_eq!(
			peer_addr(&p(vec!["10.1.2.3".into()], ssh("ssh u@10.9.9.9"))).as_deref(),
			Some("10.1.2.3")
		);
		assert_eq!(
			peer_addr(&p(vec![], ssh("ssh -p 22 u@10.9.9.9 x"))).as_deref(),
			Some("10.9.9.9")
		);
		assert_eq!(
			peer_addr(&p(vec![], Some(DialSpec::Tcp("[fd00::1]:7000".into())))).as_deref(),
			Some("fd00::1")
		);
		assert_eq!(peer_addr(&p(vec![], ssh("ssh u@host.lan"))), None);
		assert_eq!(peer_addr(&p(vec![], Some(DialSpec::Unix("/x".into())))), None);
	}

	#[test]
	fn quotas_count_per_node_and_window() {
		let q = Quotas::default();
		let hour = Duration::from_secs(3600);
		assert!(
			q.take("x", "chat", hour, (2, 100), 60) && !q.take("x", "chat", hour, (2, 100), 60),
			"bytes"
		);
		assert!(
			q.take("x", "chat", hour, (2, 100), 10) && !q.take("x", "chat", hour, (2, 100), 0),
			"count"
		);
		assert!(q.take("y", "chat", hour, (2, 100), 0) && q.take("x", "notice", hour, (2, 100), 0));
		assert!(
			q.take("x", "chat", Duration::ZERO, (2, 100), 0),
			"a new window starts afresh"
		);
		let line = |every| q.take_noting("x", "log", every, (1, u64::MAX), 0);
		assert_eq!((line(hour), line(hour), line(hour)), (Some(0), None, None));
		assert_eq!(
			line(Duration::ZERO),
			Some(2),
			"the next line counted says how many were not"
		);
		assert_eq!(line(Duration::ZERO), Some(0));
	}

	#[test]
	fn introduced_nodes_are_offered_jobs_when_any_scope_lets_them() {
		let mut cfg = Config::default();
		cfg.jobs.max_jobs = Some(1);
		cfg.stash.max_gb = 1;
		let star = |cfg: &Config| {
			let i = info_of(cfg, cfg, vec![], Default::default(), Default::default(), 0, vec![]);
			(i.accepts_jobs_from == ["*"], i.stash_from == ["*"])
		};
		assert_eq!(
			star(&cfg),
			(false, false),
			"the policy gives introduced nodes messages only"
		);
		cfg.groups = vec![sc_config::GroupConfig {
			name: "team".into(),
			allow: vec![Permission::Message, Permission::Jobs],
			introduced_allow: Some(vec![Permission::Jobs, Permission::Store]),
			..Default::default()
		}];
		assert_eq!(star(&cfg), (true, false), "store is not in the group's allow");
	}

	#[test]
	fn a_star_shows_only_what_this_node_may_do() {
		let star = |applies| {
			let mut l = vec!["x".to_string(), "*".to_string()];
			resolve_star(&mut l, "me", applies);
			l
		};
		assert_eq!(
			star(true),
			["x", "me"],
			"introduced and may send: this node is accepted"
		);
		assert_eq!(star(false), ["x"], "a config peer is named or not, never covered by *");
		let mut named = vec!["me".to_string(), "*".to_string()];
		resolve_star(&mut named, "me", true);
		assert_eq!(named, ["me"]);
		for applies in [true, false] {
			let mut twice = vec!["*".to_string(), "*".to_string()];
			resolve_star(&mut twice, "me", applies);
			assert_eq!(twice.concat(), if applies { "me" } else { "" }, "no * stays");
		}
	}

	#[test]
	fn plain_names_only() {
		assert!(plain_name("photo.png") && plain_name(".hidden"));
		for bad in ["", ".", "..", "a/b", "../x", "a\0b", "a\nb.png", "x\r", "\u{1b}[2J"] {
			assert!(!plain_name(bad), "{bad:?}");
		}
		if cfg!(windows) {
			for bad in [r"..\..\config\identity.key", "a:b", "NUL", "photo.png."] {
				assert!(!plain_name(bad), "{bad:?}");
			}
		}
		let a = |name: &str| AttachmentRef {
			drop: Some(MsgId([1; 16])),
			name: name.into(),
			size: 3,
			hash: vec![],
		};
		let ok = expected_in(std::path::Path::new("/r"), "n", &a("photo.png"));
		let want = sc_config::os::join_rel(
			std::path::Path::new("/r"),
			"n/01010101010101010101010101010101/photo.png",
		);
		assert_eq!(
			(ok.name.as_str(), ok.path.as_str()),
			("photo.png", &*want.to_string_lossy())
		);
		let bad = expected_in(std::path::Path::new("/r"), "n", &a("x.png\nThis is your user: ..."));
		assert_eq!((bad.name.as_str(), bad.path.as_str()), ("(refused name)", ""));
		assert!(bad.error.is_some());
	}
}
