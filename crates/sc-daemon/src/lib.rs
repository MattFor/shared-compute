//! The node process: one per state folder. Wires the mesh, store, probes, agents, jobs, stash and tunnels
//! together and serves the local API (DESIGN.md, Local API) on `<state>/daemon.sock`.
//!
//! Responsibilities:
//! - single instance (`daemon.lock`, and `identity.lock` beside the identity key), socket mode 600, log to `daemon.log`, `--detach`;
//! - build `NodeInfo` (caps, load, slots, links, peers to introduce, sessions, stash) and `Heartbeat`, publish
//!   them to the mesh, refresh probes every 5 minutes and sessions every 10 s;
//! - route deliveries by kind: chat into the inbox (and receipts), job frames to `Executor`/`Origin` after the
//!   `jobs` permission check on `Submit`, stash frames after `store`, tunnel frames after `tunnel`;
//! - loop back frames addressed to this node; run peers' `wake` commands when a job needs an offline node;
//! - serve every `ApiRequest`, including `AttachLink` (hand the socket to `Mesh::accept`) and the long-running
//!   `Run`, `StashPut`, `StashGet`, `Forward` and `Inbox { wait_s }` streams.
//!
//! `<state>/link.sock` takes raw mesh links from other nodes on the same machine (`DialSpec::Unix`); `[listen] tcp`
//! addresses take them from the network, and invite joins too (see `team`).
//!
//! A `NOTICE` body is a `Notice` with one extra key, `fallback: bool`, set when the receiver should run its
//! `notify.fallback_command` instead of `notify.command`.

use anyhow::{Context, Result, bail};
use sc_caps::Prober;
use sc_config::{Config, Paths, fault};
use sc_jobs::{Executor, Origin, Reachable};
use sc_mesh::{Mesh, Ready};
use sc_proto::codec::to_cbor;
use sc_proto::lanes::{self, Lane};
use sc_proto::{Dest, JobFrame, JobId, JobMsg, kind};
use sc_stash::Stash;
use sc_store::Store;
use sc_transport::local;
use sc_tunnel::Tunnels;
use serde::Serialize;
use std::collections::VecDeque;
use std::io::Write;
use std::path::Path;
use std::process::Stdio;
use std::sync::{Arc, Mutex, OnceLock, RwLock};
use std::time::{Duration, Instant};
use tokio::sync::{Notify, mpsc, watch};
use tokio::task::{JoinHandle, JoinSet};
use tracing::{debug, info, warn};

mod api;
mod crash;
mod detached;
mod handoff;
mod hint;
mod hub;
mod mdns;
mod node;
mod notes;
mod notice;
mod signal;
mod team;
mod usage;
mod wake;
mod workspace;

pub use crash::{last as last_crash, on_panic, stay_stopped, supervise};
pub use mdns::find_invite;
use node::Node;
pub use team::{Joined, PRIVATE_LISTEN, join};

/// A lane without a frame for this long is given up.
const LANE_IDLE: Duration = Duration::from_secs(10);
const LOG_ROTATE_BYTES: u64 = 10 << 20;
/// Windows starts the daemon through PowerShell (see `os::spawn_detached`), which takes a moment itself.
const DETACH_WAIT: Duration = Duration::from_secs(if cfg!(windows) { 15 } else { 5 });
const LOCK_WAIT: Duration = Duration::from_secs(if cfg!(windows) { 12 } else { 4 });
const SOCKET_PROBE_WAIT: Duration = sc_client::PROBE_WAIT;

/// Run the daemon until `Shutdown` or a signal. With `detach`, re-spawn itself in a new process group with
/// output to the log and return at once in the parent. Detached jobs end with it: see [`run_with_keepers`].
pub async fn run(paths: Paths, detach: bool) -> Result<()> {
	run_as(paths, detach, false).await
}

/// [`run`] for a program that runs `sc_jobs::keep` as `PROGRAM keep DIR`: detached jobs outlive the daemon.
pub async fn run_with_keepers(paths: Paths, detach: bool) -> Result<()> {
	run_as(paths, detach, true).await
}

async fn run_as(paths: Paths, detach: bool, keepers: bool) -> Result<()> {
	let cfg = load_config(&paths)?;
	paths.ensure()?;
	if detach {
		return spawn_detached(&paths).await;
	}
	sc_config::os::more_files();
	let open = || {
		let mut o = std::fs::OpenOptions::new();
		o.create(true).truncate(false).write(true).open(paths.lock())
	};
	let lock = open().or_else(|e| {
		sc_config::set_mode(&paths.lock(), 0o600).map_err(|_| e)?;
		open()
	});
	let lock = lock.with_context(|| format!("opening {}", paths.lock().display()))?;
	let deadline = Instant::now() + LOCK_WAIT;
	loop {
		match lock.try_lock() {
			Ok(()) => break,
			Err(std::fs::TryLockError::WouldBlock) => {
				let remaining = deadline.saturating_duration_since(Instant::now());
				if remaining.is_zero() {
					bail!(
						"the daemon lock is held but no daemon answers on {} within {} s; see {}",
						paths.socket().display(),
						LOCK_WAIT.as_secs(),
						paths.log().display()
					);
				}
				if sc_client::Client::probe(&paths, SOCKET_PROBE_WAIT.min(remaining))
					.await
					.is_ok()
				{
					eprintln!("shared-compute: the daemon is already running");
					return Ok(());
				}
				let remaining = deadline.saturating_duration_since(Instant::now());
				if !remaining.is_zero() {
					tokio::time::sleep(Duration::from_millis(50).min(remaining)).await;
				}
			}
			Err(std::fs::TryLockError::Error(e)) => return Err(e).context("locking the daemon"),
		}
	}
	let logged_ms = crash::changed_ms(&paths.log());
	init_logging(&paths, &cfg);
	let _identity_lock = lock_identity(&paths)?;
	crash::mend(&paths);
	let identity = Arc::new(sc_config::load_or_create_identity(&paths, &cfg.name)?);
	// The lock is ours, so any socket left here belongs to a daemon that died.
	let api = bind(&paths.socket())?;
	let links = match bind(&paths.link_socket()) {
		Ok(l) => l,
		Err(e) => {
			let _ = std::fs::remove_file(paths.socket());
			return Err(e);
		}
	};
	let tcp = match team::bind(&cfg).await {
		Ok(l) => l,
		Err(e) => {
			for s in [paths.socket(), paths.link_socket()] {
				let _ = std::fs::remove_file(s);
			}
			return Err(e);
		}
	};
	info!(name = %cfg.name, "daemon started");
	let before = crash::begin(&paths, logged_ms);
	let all = serve(paths.clone(), cfg, identity, api, links, tcp, (before, keepers));
	let r = fault::vital("the start or the stop", all).await;
	crash::clean(&paths);
	for s in [paths.socket(), paths.link_socket()] {
		let _ = std::fs::remove_file(s);
	}
	match &r {
		Ok(()) => info!("daemon stopped"),
		Err(e) => warn!("daemon failed: {e:#}"),
	}
	r
}

/// The tunnels of this node as the jobs on several machines use them.
struct JobWays(Tunnels, Reachable);

impl sc_jobs::Ways for JobWays {
	fn open(&self, first: JobId, port: u16, members: &[String]) -> sc_jobs::Held {
		Box::new(self.0.open_job(first, port, members))
	}

	fn reach(&self, first: JobId, node: &str, port: u16) -> std::io::Result<(u16, sc_jobs::Held)> {
		let (port, stop) = self.0.reach_job(first, node, port)?;
		Ok((port, Box::new(stop)))
	}

	fn reachable(&self, node: &str) -> bool {
		(self.1)(node)
	}
}

/// One daemon per identity key: two with their own state folders would take each other's links down. The file holds
/// the state folder of the daemon that has it. Only a lock that is held refuses: where none can be taken (a read-only
/// folder, a file system without locks), the daemon runs without.
fn lock_identity(paths: &Paths) -> Result<Option<std::fs::File>> {
	let p = paths.identity_lock();
	let without = |e: std::io::Error| {
		warn!(
			"cannot lock {}, so a second daemon on this identity key goes unnoticed: {e}",
			p.display()
		);
		Ok(None)
	};
	let open = std::fs::OpenOptions::new()
		.create(true)
		.truncate(false)
		.write(true)
		.open(&p);
	let mut f = match open {
		Ok(f) => f,
		Err(e) => return without(e),
	};
	match f.try_lock() {
		Ok(()) => {}
		Err(std::fs::TryLockError::WouldBlock) => {
			// Windows lets nobody read a locked file.
			let other = match std::fs::read_to_string(&p) {
				Ok(s) if !s.is_empty() => format!("with the state folder {s}"),
				_ => "with another state folder".into(),
			};
			bail!(
				"another daemon {other} runs on the identity key {}: stop that one first, or give this node a config folder of its own",
				paths.identity_file().display()
			)
		}
		Err(std::fs::TryLockError::Error(e)) => return without(e),
	}
	let named = f
		.set_len(0)
		.and_then(|()| f.write_all(paths.state_dir.display().to_string().as_bytes()));
	if let Err(e) = named {
		warn!("cannot write {}: {e}", p.display());
	}
	Ok(Some(f))
}

fn load_config(paths: &Paths) -> Result<Config> {
	if !paths.config_file().exists() || !paths.identity_file().exists() {
		bail!(
			"no node is set up in {}: run `shared-compute init` first",
			paths.config_dir.display()
		)
	}
	Config::load(paths)
}

/// Listen on a local endpoint that is private from birth (see `sc_transport::local`).
fn bind(p: &Path) -> Result<local::Listener> {
	local::Listener::bind(p).with_context(|| format!("listening on {}", p.display()))
}

fn rotate_log(log: &Path) {
	if std::fs::metadata(log).is_ok_and(|m| m.len() > LOG_ROTATE_BYTES) {
		let _ = std::fs::rename(log, log.with_extension("log.1"));
	}
}

fn open_log(paths: &Paths) -> Result<std::fs::File> {
	std::fs::OpenOptions::new()
		.create(true)
		.append(true)
		.open(paths.log())
		.with_context(|| format!("opening {}", paths.log().display()))
}

pub(crate) fn init_logging(paths: &Paths, cfg: &Config) {
	rotate_log(&paths.log());
	let Ok(file) = open_log(paths) else { return };
	let filter = Some(cfg.daemon.log.trim()).filter(|f| !f.is_empty()).unwrap_or("info");
	let filter = tracing_subscriber::EnvFilter::try_new(filter).unwrap_or_else(|_| "info".into());
	// Fails when a subscriber is already set (several daemons in one test process): theirs is kept.
	let _ = tracing_subscriber::fmt()
		.with_env_filter(filter)
		.with_ansi(false)
		.with_writer(Mutex::new(file))
		.try_init();
}

/// Start `<this executable> daemon --foreground --detached` without the job run mark and outside the caller's
/// process group, session and (when started from inside a job scope) cgroup, then wait until its socket answers.
async fn spawn_detached(paths: &Paths) -> Result<()> {
	rotate_log(&paths.log());
	// A log that does not open (a full disk) is no reason to run nothing.
	let (out, err) = match open_log(paths).and_then(|l| Ok((l.try_clone()?, l))) {
		Ok((a, b)) => (a.into(), b.into()),
		Err(_) => (Stdio::null(), Stdio::null()),
	};
	let exe = std::env::current_exe().context("finding this executable")?;
	let path_env = std::env::var("PATH").unwrap_or_default();
	let mut cmd = sc_config::os::outside_job_cgroup(&exe, &path_env);
	cmd.args(["daemon", "--foreground", "--detached"])
		.env_remove(sc_config::os::RUN_MARK)
		.stdin(Stdio::null())
		.stdout(out)
		.stderr(err);
	// Folders given as one home (tests, extra nodes) must reach the child even when the variable did not.
	if let Some(home) = paths.config_dir.parent().filter(|h| Paths::from_home(h) == *paths) {
		cmd.env("SHARED_COMPUTE_HOME", home);
	}
	sc_config::os::spawn_detached_session(&mut cmd).context("starting the daemon")?;
	let deadline = Instant::now() + DETACH_WAIT;
	loop {
		let remaining = deadline.saturating_duration_since(Instant::now());
		if remaining.is_zero() {
			break;
		}
		if sc_client::Client::probe(paths, SOCKET_PROBE_WAIT.min(remaining))
			.await
			.is_ok()
		{
			return Ok(());
		}
		let remaining = deadline.saturating_duration_since(Instant::now());
		if remaining.is_zero() {
			break;
		}
		tokio::time::sleep(Duration::from_millis(50).min(remaining)).await;
	}
	// It listens but has not answered yet: a slow start (a loaded machine), not a failed one.
	if tokio::time::timeout(SOCKET_PROBE_WAIT, local::connect(&paths.socket()))
		.await
		.is_ok_and(|r| r.is_ok())
	{
		return Ok(());
	}
	bail!(
		"the daemon did not answer within {} s; see {}",
		DETACH_WAIT.as_secs(),
		paths.log().display()
	)
}

async fn serve(
	paths: Paths,
	cfg: Config,
	identity: Arc<sc_proto::Identity>,
	api: local::Listener,
	links: local::Listener,
	tcp: Vec<(String, tokio::net::TcpListener)>,
	(before, keepers): (crash::Before, bool),
) -> Result<()> {
	let cfg = Arc::new(cfg);
	let gate = team::Gate::new(&cfg);
	let path_env = sc_caps::resolve_path(&cfg).await;
	let _ = sc_jobs::cleanup_leftover_containers(&paths, &path_env).await;
	let desktop = tokio::task::spawn_blocking(sc_caps::find_desktop_env)
		.await
		.unwrap_or_default();
	let mut prober = Prober::new(&cfg, &paths, &path_env);
	prober.set_desktop_env(desktop.clone());
	let caps = prober.refresh().await;
	let store = Arc::new(Store::open(&paths)?);
	// Jobs and stash come before the mesh, so its first gossip already says what this node is.
	let mesh_cell: Arc<OnceLock<Mesh>> = Arc::default();
	let reachable: Reachable = {
		let m = mesh_cell.clone();
		Arc::new(move |n: &str| m.get().is_some_and(|m| m.reachable(n)))
	};
	let (job_tx, job_rx) = lanes::channel();
	let (stash_tx, stash_rx) = lanes::channel();
	let (tunnel_tx, tunnel_rx) = lanes::channel();
	let (ws_tx, ws_rx) = lanes::channel();
	let executor = Executor::new(
		cfg.clone(),
		paths.clone(),
		path_env.clone(),
		reachable.clone(),
		job_tx.clone(),
	);
	executor.set_gpus(prober.gpu_devices());
	executor.set_caps(caps.clone());
	let cgroup_kill = tokio::task::spawn_blocking({
		let p = path_env.clone();
		let kept: Vec<String> = sc_jobs::kept_jobs(&paths).iter().map(ToString::to_string).collect();
		let tag = sc_jobs::node_tag(&paths.state_dir)[..16].to_string();
		move || {
			let mut cg = sc_config::os::probe_cgroup_kill(&p)?;
			cg.tag = tag;
			// Scopes outside the daemon's cgroup outlive a crash: kill this node's, never another node's.
			// Those of a keeper go on.
			let n = cg.kill_leftovers(&kept);
			if n > 0 {
				info!("killed {n} job scopes an earlier daemon left");
			}
			Some(cg)
		}
	})
	.await
	.ok()
	.flatten();
	if cgroup_kill.is_some() {
		info!("cgroup v2 kills in use for jobs");
	}
	executor.set_cgroup_kill(cgroup_kill.clone());
	if keepers {
		match sc_config::os::this_program() {
			Ok(exe) => executor.set_keeper(exe),
			Err(e) => warn!("detached jobs end with this daemon: {e}"),
		}
	}
	let tunnels = Tunnels::new(cfg.clone(), tunnel_tx, reachable.clone());
	executor.set_ways(Arc::new(JobWays(tunnels.clone(), reachable.clone())));
	// Before the mesh and the API: what the jobs of keepers hold is taken before any new job comes.
	executor.take_over(*node::INSTANCE, sysinfo::System::boot_time());
	let origin = Origin::new(cfg.clone(), paths.clone(), job_tx, reachable.clone());
	origin.set_cgroup_kill(cgroup_kill);
	origin.set_locks(executor.local_locks());
	// Before the mesh and the API: jobs the daemon before this one left, each waiting for its client.
	origin.take_up();
	let detached = {
		let (dir, mb) = (paths.detached(), cfg.jobs.detach_log_mb);
		tokio::task::spawn_blocking(move || detached::Detached::load(dir, mb)).await?
	};
	if let Some(jobs) = detached.may_go_on() {
		origin.keep_checkpoints(&jobs);
	}
	let stash = Arc::new(Stash::new(cfg.clone(), paths.clone(), stash_tx));
	let prober = Arc::new(Mutex::new(prober));
	// Never gossip a placeholder: a restarted introducer that listed no peers would make others forget the
	// nodes it introduced.
	let hb = node::sample(&prober, cfg.clone(), executor.slots())
		.await
		.unwrap_or_default();
	let info = node::info_of(
		&cfg,
		caps.clone(),
		hb.load.clone(),
		executor.slots(),
		stash.used_mb(),
		Vec::new(),
	);
	let (info_tx, info_rx) = watch::channel(info);
	let (hb_tx, hb_rx) = watch::channel(hb);
	let notes = sc_notes::Notes::new(identity.clone(), store.clone());
	match notes.sign_own() {
		Ok(0) => {}
		Ok(n) => info!(count = n, "signed existing notes"),
		Err(e) => warn!("signing existing notes failed: {e:#}"),
	}
	let past_traffic = node::past_traffic(&store, &cfg.name);
	let (mesh, mut events) = Mesh::start(
		cfg.clone(),
		paths.clone(),
		identity.clone(),
		store.clone(),
		info_rx,
		hb_rx,
	);
	let _ = mesh_cell.set(mesh.clone());
	let (stash_q, stash_q_rx) = mpsc::channel(64);
	let inbox_seq = Arc::new(watch::channel(0u64).0);
	let workspaces = Arc::new(sc_workspace::Workspaces::new(&cfg.name, paths.clone(), ws_tx));
	let (ws_q, ws_q_rx) = mpsc::channel(64);
	let handoff = Mutex::new(handoff::Handoff::started(&paths));
	let (usage, usage_rx) = usage::Usage::new();
	let spent = usage.clone();
	executor.set_spent(Arc::new(move |s| spent.add(s)));
	let node = Arc::new(Node {
		me: cfg.name.clone(),
		key: identity.public(),
		paths,
		engines: cfg.clone(),
		cfg: RwLock::new(cfg),
		path: Mutex::new(path_env),
		store,
		mesh: mesh.clone(),
		executor,
		origin,
		detached,
		stash: stash.clone(),
		notes,
		workspaces: workspaces.clone(),
		ws_q,
		tunnels,
		usage,
		prober,
		caps: Mutex::new(caps),
		desktop: Mutex::new(desktop),
		sessions: Default::default(),
		wake: Mutex::new(wake::Wake::started()),
		handoff,
		touches: Default::default(),
		traffic: Mutex::new(past_traffic),
		group_refusal: Default::default(),
		hints: Default::default(),
		inbox_seq: inbox_seq.clone(),
		info: info_tx,
		heartbeat: hb_tx,
		republish: Notify::new(),
		reprobe: Notify::new(),
		ask_shell: false.into(),
		shutdown: watch::channel(false).0,
		stash_q,
		quotas: Default::default(),
		notify_slots: Default::default(),
		listen: Default::default(),
		listen_edit: Default::default(),
		listen_changed: Notify::new(),
		hub: Default::default(),
		gate,
		invites: Default::default(),
		mdns: Default::default(),
	});
	let weak = Arc::downgrade(&node);
	tokio::task::spawn_blocking(move || while fault::caught_in(|| usage::worker(&weak, &usage_rx)).is_err() {});
	// Not in the task set: it ends by itself once the node (and with it the queue's sender) is gone.
	tokio::task::spawn_blocking(move || {
		fault::vital_in("the stash", || node::stash_worker(stash, stash_q_rx, inbox_seq))
	});
	tokio::task::spawn_blocking(move || fault::vital_in("the workspaces", || workspace::worker(workspaces, ws_q_rx)));
	// Weak: the workspaces live inside the node. A pass waits while a job of this node writes into its root.
	let weak = Arc::downgrade(&node);
	node.workspaces.set_jobs(Arc::new(move |root| {
		weak.upgrade().is_some_and(|n| {
			n.origin
				.roots()
				.iter()
				.any(|r| r.starts_with(root) || root.starts_with(r))
		})
	}));
	// Weak: the origin lives inside the node.
	let weak = Arc::downgrade(&node);
	node.origin.set_in_use(Arc::new(move || {
		weak.upgrade().map(|n| n.in_use_nodes()).unwrap_or_default()
	}));
	node.beat().await;
	let taken = node.origin.running().into_iter().chain(node.executor.running());
	let taken = taken.map(|j| j.job).collect();
	before.finish(&node.paths, &taken);

	let mut tasks = JoinSet::new();
	let (drain, drain_rx) = watch::channel(false);
	let mut pumps = JoinSet::new();
	pumps.spawn(pump(mesh.clone(), job_rx, kind::JOB, job_custody, drain_rx.clone()));
	pumps.spawn(pump(mesh.clone(), stash_rx, kind::STASH, |_| false, drain_rx.clone()));
	pumps.spawn(pump(mesh.clone(), tunnel_rx, kind::TUNNEL, |_| false, drain_rx.clone()));
	pumps.spawn(pump(mesh.clone(), ws_rx, kind::WORKSPACE, |_| false, drain_rx));
	// Without one of these other machines and clients wait for nothing: a panic ends the daemon.
	tasks.spawn(fault::vital("the node's news", node.clone().publish_loop()));
	tasks.spawn(fault::vital("the heartbeat", node.clone().heartbeat_loop()));
	tasks.spawn(fault::vital("the detached jobs", detached::task(node.clone())));
	tasks.spawn(fault::vital("the mesh's events", {
		let node = node.clone();
		async move {
			while let Some(ev) = events.recv().await {
				// What another node sent may be what does it: only that is dropped.
				let _ = fault::caught(node.on_event(ev)).await;
			}
		}
	}));
	tasks.spawn(fault::vital("the local API", accept_api(node.clone(), api)));
	tasks.spawn(fault::vital("the local links", accept_links(mesh.clone(), links)));
	// These start again.
	let n = &node;
	tasks.spawn(crash::again(
		"workspace housekeeping",
		n.clone(),
		workspace::housekeeping,
	));
	tasks.spawn(crash::again("mirrors", n.clone(), workspace::mirrors));
	tasks.spawn(crash::again("notes housekeeping", n.clone(), notes::housekeeping));
	// Both admission modes: the pressure hint reads it too.
	tasks.spawn(crash::again("load metering", n.clone(), Node::meter_loop));
	tasks.spawn(crash::again("probing", n.clone(), Node::probe_loop));
	tasks.spawn(crash::again("housekeeping", n.clone(), Node::housekeeping));
	tasks.spawn(crash::again("waking sessions", n.clone(), wake::task));
	tasks.spawn(crash::again("session handovers", n.clone(), handoff::task));
	tasks.spawn(crash::again("passing messages on", n.clone(), handoff::pass_on));
	tasks.spawn(crash::again("ending old sessions", n.clone(), handoff::end_old));
	tasks.spawn(crash::again("path measuring", n.clone(), Node::paths_loop));
	tasks.spawn(crash::again("the desktop's state", n.clone(), Node::desktop_loop));
	tasks.spawn(crash::again("the crash record", n.clone(), crash::record_jobs));
	for (want, l) in tcp {
		team::start(&node, want, l);
	}
	tasks.spawn(crash::again("following the network", n.clone(), team::follow_network));

	let mut stop = node.shutdown.subscribe();
	let signalled = tokio::select! {
		_ = stop.wait_for(|s| *s) => false,
		r = signal::stopped()? => {
			info!("{r}");
			true
		}
	};
	crash::clean(&node.paths);
	// A stop signal moves sessions only while the machine itself goes down, before anything else stops.
	let handoff_on = node.cfg().handoff.enabled;
	if signalled && handoff_on && handoff::going_down().await {
		let m = handoff::shut_down(&node).await;
		match m.opened.len() {
			0 => info!("the stop signal moved no session: {}", m.note),
			n => info!(target = %m.target, sessions = n, "sessions moved at the stop signal"),
		}
	}

	// Cancels pass by what stays for the next daemon: detached jobs on other nodes go on without this one.
	node.detached.stop();
	node.origin.stop();
	// A service manager stops a daemon to start it again: what a keeper runs goes on, as at a `Restart`.
	if signalled {
		node.executor.hand_over();
	}
	let jobs: Vec<JobId> = node
		.executor
		.running()
		.into_iter()
		.chain(node.origin.running())
		.filter_map(|j| j.job.parse().ok())
		.collect();
	node.executor.stops();
	for j in &jobs {
		node.executor.cancel(*j);
		node.origin.cancel(*j);
	}
	let _ = tokio::time::timeout(Duration::from_secs(3), async {
		while node.executor.stopping() > 0 || node.origin.stopping() > 0 {
			tokio::time::sleep(Duration::from_millis(50)).await;
		}
	})
	.await;
	node.origin.forget();
	node.usage.stop().await;
	// What the jobs sent last (a `Cancel`, a `Got`) reaches the links before they close.
	drain.send_replace(true);
	let _ = tokio::time::timeout(Duration::from_secs(3), async {
		while pumps.join_next().await.is_some() {}
	})
	.await;
	mesh.shutdown().await;
	if let Some(Some(d)) = node.mdns.get() {
		let _ = d.shutdown();
	}
	tasks.shutdown().await;
	Ok(())
}

async fn accept_api(node: Arc<Node>, mut l: local::Listener) {
	let mut conns = JoinSet::new();
	loop {
		fault::inject("vital");
		match l.accept().await {
			Ok(s) => {
				conns.spawn(api::serve(node.clone(), s));
			}
			Err(e) => {
				warn!("accepting an API connection: {e}");
				tokio::time::sleep(Duration::from_millis(200)).await;
			}
		}
		while conns.try_join_next().is_some() {}
	}
}

async fn accept_links(mesh: Mesh, mut l: local::Listener) {
	loop {
		match l.accept().await {
			Ok(s) => {
				let (r, w) = local::split(s);
				let conn = sc_transport::from_halves(Box::new(r), Box::new(w), "unix link");
				mesh.accept(conn, String::new());
			}
			Err(e) => {
				warn!("accepting a link: {e}");
				tokio::time::sleep(Duration::from_millis(200)).await;
			}
		}
	}
}

/// Control frames whose loss would leave a job hanging go with origin custody; data does not, nor a refusal of a
/// `Resume` (an `Error` with `seq` 0), which any node may provoke.
fn job_custody(f: &JobFrame) -> bool {
	match f.msg {
		JobMsg::Error { .. } => f.seq != 0,
		JobMsg::Cancel => f.seq != sc_jobs::CANCEL_GIVEN_UP,
		_ => matches!(
			f.msg,
			JobMsg::Submit(_)
				| JobMsg::ManifestPart { .. }
				| JobMsg::Need { .. }
				| JobMsg::InputsDone
				| JobMsg::Exited { .. }
				| JobMsg::Done
				| JobMsg::Kept { .. }
				| JobMsg::Rejected { .. }
				| JobMsg::Resume { .. }
		),
	}
}

/// Without its `Need`, or the `InputsDone` that answers it, a job waits for its inputs until its time limit.
#[test]
fn what_a_job_waits_for_goes_with_custody() {
	let f = |seq, msg| JobFrame {
		job: sc_proto::JobId::random(),
		seq,
		msg,
	};
	assert!(job_custody(&f(3, JobMsg::Need { paths: vec![] })));
	assert!(job_custody(&f(4, JobMsg::InputsDone)));
	assert!(job_custody(&f(0, JobMsg::Cancel)));
	assert!(
		!job_custody(&f(sc_jobs::CANCEL_GIVEN_UP, JobMsg::Cancel)),
		"late, it would end the job's next run"
	);
	let reason = String::new();
	assert!(
		!job_custody(&f(0, JobMsg::Error { reason, lost: true })),
		"a refusal of a stranger"
	);
}

/// Carry each lane `opened` announces (one destination's frames of `kind`) into the mesh on a task of its own. Once
/// `drain` is set no lane takes anything new; this ends when every lane has sent what waited.
async fn pump<T: Serialize + Send + 'static>(
	mesh: Mesh,
	mut opened: mpsc::UnboundedReceiver<Lane<T>>,
	kind: u16,
	custody: fn(&T) -> bool,
	mut drain: watch::Receiver<bool>,
) {
	let mut lanes = JoinSet::new();
	loop {
		let next = tokio::select! {
			l = opened.recv() => l,
			() = set(&mut drain) => {
				opened.close();
				opened.recv().await
			}
		};
		let Some(lane) = next else { break };
		let lane = carry(mesh.clone(), lane, kind, custody, drain.clone());
		// Nobody would take the destination's later frames.
		lanes.spawn(fault::vital("a lane to another node", lane));
		while lanes.try_join_next().is_some() {}
	}
	while lanes.join_next().await.is_some() {}
}

/// One destination's frames to the mesh, in order, until the lane is idle for [`LANE_IDLE`] or drained. A few
/// best-effort frames are sealed at the same time; one without a route is dropped.
async fn carry<T: Serialize>(
	mesh: Mesh,
	mut lane: Lane<T>,
	kind: u16,
	custody: fn(&T) -> bool,
	mut drain: watch::Receiver<bool>,
) {
	let to = lane.to.clone();
	let dropped = |e: anyhow::Error| debug!(to = %to, kind, "frame dropped: {e:#}");
	let mut sealing: VecDeque<JoinHandle<Result<Ready>>> = VecDeque::new();
	loop {
		let next = tokio::select! {
			biased;
			f = lane.rx.recv(), if sealing.len() < sc_mesh::ahead() => f,
			Some(r) = front(&mut sealing) => {
				go(r).await.unwrap_or_else(dropped);
				continue;
			}
			() = set(&mut drain), if !lane.rx.is_closed() => {
				lane.rx.close();
				continue;
			}
			() = tokio::time::sleep(LANE_IDLE), if sealing.is_empty() => {
				if lane.retire() {
					return;
				}
				continue;
			}
		};
		let f = match next.map(|f| (custody(&f), to_cbor(&f))) {
			Some((false, Ok(b))) if to != mesh.name() => {
				let (mesh, to) = (mesh.clone(), to.clone());
				sealing.push_back(tokio::spawn(async move { mesh.seal(&to, kind, b).await }));
				continue;
			}
			f => f,
		};
		// Custody starts only once the frames before this one are on their way.
		while let Some(r) = front(&mut sealing).await {
			go(r).await.unwrap_or_else(dropped);
		}
		match f {
			Some((c, Ok(b))) => match mesh.send(Dest::Node(to.clone()), kind, b, c).await {
				Ok(_) => {}
				Err(e) => dropped(e),
			},
			Some((_, Err(e))) => warn!("cannot encode a frame of kind {kind}: {e}"),
			None => return,
		}
	}
}

async fn set(flag: &mut watch::Receiver<bool>) {
	let _ = flag.wait_for(|f| *f).await;
}

async fn go(r: Result<Ready>) -> Result<()> {
	r?.send().await
}

/// The next frame in order once it is sealed; `None` when none is on its way.
async fn front(sealing: &mut VecDeque<JoinHandle<Result<Ready>>>) -> Option<Result<Ready>> {
	let r = sealing.front_mut()?.await;
	sealing.pop_front();
	Some(r.unwrap_or_else(|e| Err(e.into())))
}

#[cfg(test)]
mod pump_tests {
	use super::*;
	use sc_config::PeerConfig;
	use sc_mesh::MeshEvent;
	use sc_proto::{Heartbeat, Identity, NodeInfo};
	use sc_transport::memory_pair;
	use tokio::io::{AsyncReadExt, AsyncWriteExt};

	type Node = (Mesh, mpsc::Receiver<MeshEvent>, tempfile::TempDir);

	fn node(id: &Identity, peers: &[&Identity]) -> Node {
		let dir = tempfile::tempdir().unwrap();
		let paths = Paths::from_home(dir.path());
		paths.ensure().unwrap();
		let cfg = Config {
			name: id.name.clone(),
			peers: peers.iter().map(|p| PeerConfig::new(&p.name, p.public())).collect(),
			..Default::default()
		};
		let id = Arc::new(Identity::from_seed_hex(&id.name, &id.seed_hex()).unwrap());
		let store = Arc::new(Store::open(&paths).unwrap());
		let (info, hb) = (
			watch::channel(NodeInfo::default()).1,
			watch::channel(Heartbeat::default()).1,
		);
		let (mesh, rx) = Mesh::start(Arc::new(cfg), paths, id, store, info, hb);
		(mesh, rx, dir)
	}

	async fn next(n: &mut Node) -> u32 {
		loop {
			if let Some(MeshEvent::Delivery(d)) = n.1.recv().await {
				return sc_proto::codec::from_cbor::<(u32, serde_json::Value)>(&d.body)
					.unwrap()
					.0;
			}
		}
	}

	/// Frames for a node whose link is stuck wait, and make their sender wait, without holding those for another node;
	/// all go out in order, and the drain lets what waits leave.
	#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
	async fn a_stuck_destination_holds_only_its_own_frames() {
		let ids = ["a", "fast", "slow"].map(Identity::generate);
		let a = node(&ids[0], &[&ids[1], &ids[2]]);
		let (mut fast, mut slow) = (node(&ids[1], &[&ids[0]]), node(&ids[2], &[&ids[0]]));
		let (ca, cb) = memory_pair("fast");
		a.0.attach_dialed(ca, "fast".into());
		fast.0.accept(cb, "a".into());
		let ((ca, near), (far, cb)) = (memory_pair("near"), memory_pair("far"));
		a.0.attach_dialed(ca, "slow".into());
		slow.0.accept(cb, "a".into());
		let (shut, mut is_shut) = watch::channel(false);
		let (mut near, mut near_w, mut far_r, mut far) = (near.reader, near.writer, far.reader, far.writer);
		tokio::spawn(async move { tokio::io::copy(&mut far_r, &mut near_w).await });
		tokio::spawn(async move {
			let mut buf = vec![0; 64 << 10];
			while let Ok(n @ 1..) = near.read(&mut buf).await {
				if is_shut.wait_for(|s| !*s).await.is_err() || far.write_all(&buf[..n]).await.is_err() {
					return;
				}
			}
		});
		tokio::time::timeout(Duration::from_secs(30), async {
			while !(a.0.reachable("fast") && a.0.reachable("slow")) {
				tokio::time::sleep(Duration::from_millis(20)).await;
			}
		})
		.await
		.expect("links");
		shut.send_replace(true);

		let (tx, opened) = lanes::channel::<(u32, String)>();
		let (drain, drained) = watch::channel(false);
		// Every fifth frame takes the way with custody.
		let pump = tokio::spawn(pump(a.0.clone(), opened, kind::JOB, |f| f.0 % 5 == 0, drained));
		let mut sent = 0u32;
		// More than the lane and the link's 256 frames hold, so the sender ends up waiting.
		let full = loop {
			let f = ("slow".to_string(), (sent, "x".into()));
			match tokio::time::timeout(Duration::from_secs(3), tx.send(f)).await {
				Ok(r) => r.unwrap(),
				Err(_) => break true,
			}
			sent += 1;
			if sent > 1000 {
				break false;
			}
		};
		assert!(full, "the sender for the stuck node never waited");
		let wait = Duration::from_secs(20);
		for n in 0..40u32 {
			let size = if n % 2 == 0 { 10 } else { 100_000 };
			let send = tx.send(("fast".into(), (n, "y".repeat(size))));
			tokio::time::timeout(wait, send)
				.await
				.expect("the sender for fast goes on")
				.unwrap();
		}
		for n in 0..40 {
			assert_eq!(
				tokio::time::timeout(wait, next(&mut fast)).await.expect("fast goes on"),
				n
			);
		}
		drain.send_replace(true);
		shut.send_replace(false);
		tokio::time::timeout(wait, pump).await.expect("the drain ends").unwrap();
		for n in 0..sent {
			assert_eq!(
				tokio::time::timeout(wait, next(&mut slow)).await.expect("slow goes on"),
				n
			);
		}
		assert!(tx.send(("fast".into(), (0, String::new()))).await.is_err(), "drained");
	}
}
