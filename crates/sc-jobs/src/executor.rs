//! The executor: runs jobs other nodes (or this one) asked for.

use crate::admit::{self, Charge, Reading, Room};
use crate::checkpoint::{self, Folder, Out, Pace, Saving};
use crate::fsx::{self, HashCache, Incoming, MANIFEST_FILE};
use crate::gpu::{self, Gpus};
use crate::keep::{self, Control, Keepers, Orders, View};
use crate::live::Live;
use crate::origin::{KeptRules, returned};
use crate::past::{self, Past};
use crate::place::{asks_root, declared, own_device, runner_for};
use crate::resume::{Log, Spool};
use crate::run::{
	self, Flow, FrameQ, FrameRx, Job, Kill, KillRx, KillTx, Launch, LimitTx, Sink, Stop, Taken, blocking, or_kill,
	reading, set_kill, weight,
};
use crate::sandbox::{self, Mode, Sandbox};
use crate::together::{self, WayAt, Ways};
use crate::{FrameTx, Reachable, lock, outputs_globs, slug};
use anyhow::{Context, Result, bail};
use sc_caps::GpuDevice;
use sc_config::{Admit, Config, GroupConfig, JobsConfig, Paths, SandboxMode, is_name, os};
use sc_proto::api::JobSummary;
use sc_proto::usage::{Spent, Used, gpus_held};
use sc_proto::{
	BLOB_CHUNK, Capability, FileEntry, JobFrame, JobId, JobMsg, JobSpec, MAX_LIST_PARTS, MAX_SKEW_MS, MsgId,
	Requirement, Saved, Sent, Slots, StashEntry, Together, now_ms,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};
use tokio::sync::{Notify, OwnedRwLockReadGuard, OwnedRwLockWriteGuard, OwnedSemaphorePermit, Semaphore, mpsc, watch};

/// A `Submit` older than this is refused.
pub const SUBMIT_MAX_AGE_MS: u64 = 5 * 60 * 1000;
/// Most jobs in each half of `State::gone`, and in `State::never`.
const GONE_MAX: usize = 50_000;
/// "It never began here" holds this long for any `Submit` of the job: see [`too_late`].
const NEVER_HOLDS: Duration = Duration::from_secs(30);
/// How often an executor checks that a job's origin is still reachable.
const POLL: Duration = Duration::from_millis(250);
/// The folder of a job without inputs starts with this, beside its origin's workspaces.
const SCRATCH: &str = ".scratch-";
/// Paths per `Need` and entries per `Artefacts` frame are cut to about this many bytes.
const BATCH_BYTES: usize = 256 << 10;
/// The rest of a manifest follows its `Submit` at once; a job still missing parts after this is refused.
const PARTS_WAIT: Duration = Duration::from_secs(60);
/// A job waiting for room looks again at least this often (and at once when a job ends or a reading arrives).
const RECHECK: Duration = Duration::from_secs(5);
/// Faults of this daemon at one job with a keeper, after which the job fails.
pub(crate) const FAULTS: u32 = 3;
/// The end of a detached job its origin has not acknowledged goes out again this often.
const REPEAT: Duration = Duration::from_secs(60);
/// Most bytes of files written in one piece of blocking work.
pub(crate) const WRITE_BYTES: usize = 1 << 20;
/// How long a waiting job holds later ones back (load mode): long enough for a wide job to get the room narrow ones
/// free, short enough that a job that never fits (or a peer's job sent to stall others) stops blocking.
pub(crate) const HOLD: Duration = Duration::from_secs(600);

/// See [`Executor::set_spent`].
pub type SpentFn = Arc<dyn Fn(Spent) + Send + Sync>;

/// The time admission reads (a test sets its own).
pub(crate) type Clock = Arc<dyn Fn() -> Instant + Send + Sync>;

/// Runs jobs other nodes (or this one) asked for.
pub struct Executor {
	s: Arc<Shared>,
}

struct Shared {
	cfg: Live,
	/// `cfg.jobs` as load mode reads it: its ceiling (unset `max_jobs`: the CPU count) holds whatever `admit` says.
	load_jobs: Mutex<Arc<JobsConfig>>,
	/// Slots mode's ceiling (unset `max_jobs`: 2), whatever `admit` says, and the permits past it: a ceiling lowered
	/// under running jobs takes them as those end.
	slots_max: Mutex<(u32, u32)>,
	/// `jobs.detach_log_mb`, as the jobs that run read it.
	detach_log_mb: Arc<AtomicU64>,
	paths: Paths,
	/// The job `PATH`; the daemon looks it up again now and then.
	path_env: Mutex<Arc<str>>,
	reachable: Reachable,
	tx: FrameTx,
	slots: Arc<Semaphore>,
	waiting: AtomicU32,
	caps: Mutex<Option<Vec<Capability>>>,
	st: Mutex<State>,
	/// Woken when a group's job ends, for jobs queued on that group's `max_jobs`.
	group_free: Notify,
	/// Admission by measured room (`jobs.admit = "load"`) instead of the slots semaphore; a reload switches it.
	load: AtomicBool,
	/// Woken when room may have appeared (load mode): a job ended or a reading arrived.
	room_free: Notify,
	clock: Mutex<Clock>,
	/// Woken when any job ended: it may have installed a tool.
	ended: Notify,
	/// Kept results being written: [`kept_room`] counts them until their `meta.json` exists.
	keeping: Mutex<Vec<Keeping>>,
	/// Delegated Linux cgroup v2 setup probed once at daemon start (`None` when unavailable).
	cgroup_kill: Mutex<Option<os::CgroupKill>>,
	gpus: Arc<Gpus>,
	spent: Mutex<Option<SpentFn>>,
	/// Takes no new jobs; waiting ones are refused when it turns true.
	drain: watch::Sender<bool>,
	/// See [`Executor::stops`].
	stops: AtomicBool,
	/// What starts the keepers of detached jobs; without it each runs in this daemon.
	keepers: OnceLock<Keepers>,
	/// What connects the members of a job on several machines.
	ways: OnceLock<Arc<dyn Ways>>,
	/// The daemon stops, and leaves the jobs under a keeper to the next one.
	leaving: AtomicBool,
	/// What tells the next daemon which jobs never began here; unset, no job is said to.
	past: OnceLock<Past>,
}

/// Kept results being written: item id, the origin's group, bytes.
type Keeping = (String, Option<String>, u64);

#[derive(Default)]
struct State {
	jobs: HashMap<JobId, Entry>,
	/// Jobs over here whose command began, by origin, the newest in the first half: see [`never_began`].
	// shortcut: it forgets after 50,000 later jobs; keep those its origin never acknowledged when one may come back then.
	gone: [HashSet<(String, JobId)>; 2],
	/// Jobs this node said lately never began here, when, and the `JobSpec.ts_ms` up to which that holds: see
	/// [`too_late`].
	never: HashMap<(String, JobId), (Instant, u64)>,
	cpu_slots: Vec<bool>,
	exclusive: HashMap<String, Arc<tokio::sync::Mutex<()>>>,
	workspaces: HashMap<PathBuf, Workspace>,
	runners: HashMap<String, Arc<RunnerUse>>,
	/// Jobs of each group holding one of its `max_jobs` slots here.
	groups: HashMap<String, u32>,
	/// Load mode: the newest reading of this machine and when it came.
	reading: Option<(Reading, Instant)>,
	/// Load mode: the jobs admitted here, by ticket.
	admitted: HashMap<u64, Held>,
	next_ticket: u64,
	/// Load mode: how many jobs are pinned to each CPU, and where the next search for the least pinned begins.
	pins: Vec<u32>,
	next_cpu: usize,
	/// Load mode: jobs waiting for room, by arrival, with when each came and whether it holds later jobs back; see [`HOLD`].
	queue: VecDeque<(u64, Instant, bool)>,
}

impl State {
	/// Waiting jobs ahead of `turn` (all of them when `None`) that still hold later jobs back (`hold` and `age < HOLD`).
	fn waiting_ahead(&self, turn: Option<u64>, now: Instant) -> usize {
		self.queue
			.iter()
			.take_while(|(t, _, _)| Some(*t) != turn)
			.filter(|(_, at, hold)| *hold && now.saturating_duration_since(*at) < HOLD)
			.count()
	}
}

/// What a workspace folder holds: the digest of the manifest last synced there, `None` once another job may have
/// changed it.
type InStep = Option<[u8; 32]>;

/// The locks of one workspace folder. Jobs that share it hold `lock` for reading, every other job for writing.
#[derive(Clone, Default)]
struct Workspace {
	/// Held by a sharing job from its look at the folder to the end of its sync: those that come meanwhile then find
	/// the folder in step, and none of them waits to write while the others run. Taken before `lock`.
	gate: Arc<tokio::sync::Mutex<()>>,
	lock: Arc<tokio::sync::RwLock<InStep>>,
}

/// A job's hold on its workspace.
enum WsGuard {
	Shared(#[allow(dead_code)] OwnedRwLockReadGuard<InStep>),
	Alone(OwnedRwLockWriteGuard<InStep>),
}

/// Let other jobs read what `ws` synced. Blocking work that ended dropped its clone; were one left, the job would stay
/// a writer.
fn share(ws: WsHold, digest: InStep) -> WsHold {
	match Arc::try_unwrap(ws) {
		Ok(WsGuard::Alone(mut w)) => {
			*w = digest;
			Arc::new(WsGuard::Shared(w.downgrade()))
		}
		Ok(shared) => Arc::new(shared),
		Err(ws) => ws,
	}
}

/// A job admitted by measured room: what it is charged and the CPUs it is pinned to.
struct Held {
	charge: Charge,
	cpus: Vec<usize>,
}

struct Entry {
	origin: String,
	frames: FrameQ,
	/// Frames other than `Cancel` are taken only while the job reads them: the manifest and the inputs.
	open: bool,
	manifest_bytes: u64,
	started: bool,
	kill: KillTx,
	summary: JobSummary,
	/// What it asks for its time limit, and the limit in force.
	timeout_s: Option<u64>,
	limit: LimitTx,
	/// The most of it here: its group's `max_runtime_s` (0: none), and what its container was started with.
	group_s: u64,
	boxed_s: Option<u64>,
	/// What is under way to the origin.
	flow: Arc<Flow>,
	/// The frames sent and not yet acknowledged, for an origin that may take the job up again (`JobSpec.resume`).
	log: Option<Arc<Log>>,
	/// Once it has a keeper: the job goes on without this daemon.
	kept: Option<KeptAt>,
	/// The addresses of a job's members once it may start (`JobMsg::Go`).
	go: watch::Sender<Option<Vec<String>>>,
	/// What its origin says of its checkpoint.
	saves: Option<mpsc::Sender<Saved>>,
}

/// Where a job with a keeper is: the keeper's folder and what it was asked, and the job's scratch folder, if any.
#[derive(Clone)]
struct KeptAt {
	dir: PathBuf,
	control: Arc<Mutex<Control>>,
	scratch: PathBuf,
}

impl Entry {
	/// Seconds its command may run.
	fn time_limit(&self, cfg: &Config) -> u64 {
		let max = lowered(cfg.jobs.max_runtime_s, self.group_s);
		let max = self.boxed_s.map_or(max, |b| max.min(b));
		self.timeout_s.map_or(max, |t| t.min(max))
	}
}

/// What a later daemon needs of a job under a keeper: no command and no environment.
#[derive(Default, Serialize, Deserialize)]
#[serde(default)]
pub(crate) struct Record {
	origin: String,
	/// Without its command and environment.
	spec: JobSpec,
	command: String,
	started_ms: u64,
	root: PathBuf,
	/// The manifest synced to `root`, of a job that shares it.
	digest: InStep,
	locks: Vec<String>,
	gpus: GpusHeld,
	runner: Option<String>,
	/// Its place among the slots, or the CPUs it is pinned to and what it is charged (CPUs, MB).
	cpu_slot: Option<usize>,
	cpus: Vec<usize>,
	charge: (u32, u64),
	boxed_s: Option<u64>,
	/// Its port of rank 0.
	way: Option<WayAt>,
}

/// The GPUs of a job, and whether it has them for itself.
pub(crate) type GpusHeld = (Vec<String>, bool);

/// Whose job a keeper runs.
#[derive(Serialize, Deserialize)]
pub(crate) enum Owner {
	/// Another node's.
	Other(Box<Record>),
	/// One of this node's own, run in place.
	Here(Box<crate::origin::Here>),
}

/// A job as the ledger of [`Executor::set_spent`] names it.
struct What {
	command: String,
	array: bool,
	gpus: u32,
}

impl What {
	fn of(spec: &JobSpec) -> Self {
		// Each item has its own command, and an array is one line.
		let array = spec.env.get("SC_COUNT").filter(|_| spec.env.contains_key("SC_INDEX"));
		Self {
			command: match array {
				Some(n) => format!("{} … (array of {n})", spec.argv.first().map_or("sh", String::as_str)),
				None => crate::short_command(&spec.argv, spec.shell.as_deref()),
			},
			array: array.is_some(),
			gpus: gpus_held(&spec.needs, spec.gpus),
		}
	}

	/// Of a job taken over: its record has no environment, so an array's item is a line of its own.
	fn kept(r: &Record) -> Self {
		Self {
			command: r.command.clone(),
			array: false,
			gpus: gpus_held(&r.spec.needs, r.spec.gpus),
		}
	}
}

/// How a job task begins: with a `Submit`, or with a job that a keeper runs since a daemon before this one.
enum Begin {
	Submitted(Arc<JobSpec>, Box<FrameRx>),
	Kept(Box<TakenOver>),
}

struct TakenOver {
	held: Record,
	kept: View,
	left: crate::resume::Left,
	claim: Claim,
	/// Where its results are when it let go of its workspace.
	aside: PathBuf,
	/// How often this daemon failed at it.
	faults: u32,
}

/// What a job that was taken over holds of this node, as its task takes it.
struct Claim {
	node: Option<NodeClaim>,
	guards: Option<Guards>,
	runner: Option<RunnerInUse>,
	ws: Option<WsHold>,
}

enum NodeClaim {
	Slot(Option<OwnedSemaphorePermit>, Option<usize>),
	Room(u64),
}

/// A runner's jobs hold `lock` for reading, its idle stop for writing: no job runs on a VM that goes down.
#[derive(Default)]
struct RunnerUse {
	lock: Arc<tokio::sync::RwLock<()>>,
	/// When its last job ended; `None`: not used since it was stopped.
	last: Mutex<Option<Instant>>,
}

/// A job uses this runner until this is dropped.
pub(crate) struct RunnerInUse(
	Arc<RunnerUse>,
	#[expect(dead_code)] tokio::sync::OwnedRwLockReadGuard<()>,
);

impl Drop for RunnerInUse {
	fn drop(&mut self) {
		*lock(&self.0.last) = Some(Instant::now());
	}
}

enum End {
	Rejected(Refusal),
	Stop(Stop),
}

/// A hold on a workspace, shared with the file work in it: work that a kill left behind keeps it until it ends.
type WsHold = Arc<WsGuard>;

/// Why a node does not take a job. From a plain text: for good.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Refusal {
	/// The reason.
	pub why: String,
	/// It passes with time: a later try may get in.
	pub later: bool,
}

impl Refusal {
	/// One that passes with time.
	pub(crate) fn later(why: impl Into<String>) -> Self {
		Self {
			why: why.into(),
			later: true,
		}
	}

	/// What the origin gets of it.
	pub fn msg(self) -> JobMsg {
		JobMsg::Rejected {
			reason: self.why,
			later: Some(self.later),
			never: false,
		}
	}
}

impl<T: Into<String>> From<T> for Refusal {
	fn from(why: T) -> Self {
		Self {
			why: why.into(),
			later: false,
		}
	}
}

impl From<Refusal> for End {
	fn from(r: Refusal) -> Self {
		End::Rejected(r)
	}
}

impl From<Stop> for End {
	fn from(s: Stop) -> Self {
		End::Stop(s)
	}
}

impl From<Kill> for End {
	fn from(k: Kill) -> Self {
		End::Stop(Stop::Kill(k))
	}
}

fn fail(e: impl std::fmt::Display) -> End {
	End::Stop(Stop::Fail(format!("{e:#}")))
}

/// The origin or a transfer failed, not the job.
fn lost(e: impl std::fmt::Display) -> End {
	End::Stop(Stop::Lost(format!("{e:#}")))
}

/// The executor's side of the jobs that [`crate::Origin`] runs here for its own asker: the exclusive locks, the
/// runners in use, the job `PATH`, and the word that a job ended.
#[derive(Clone)]
pub struct LocalLocks(Arc<Shared>);

/// The capabilities a job takes for itself: exclusive locks by id (sorted, deduplicated), and GPUs.
#[derive(Default)]
pub(crate) struct Want {
	ids: Vec<String>,
	gpus: Option<gpu::Ask>,
}

/// A held [`Want`]; dropping it frees the capabilities.
#[derive(Default)]
pub(crate) struct Guards {
	_ids: Vec<tokio::sync::OwnedMutexGuard<()>>,
	gpus: Option<gpu::Taken>,
}

impl Want {
	/// Its exclusive locks.
	pub(crate) fn ids(&self) -> &[String] {
		&self.ids
	}
}

impl Guards {
	pub(crate) fn gpus(&self) -> GpusHeld {
		self.gpus.as_ref().map(gpu::Taken::held).unwrap_or_default()
	}

	/// `env` with the variable that shows the job its GPUs only, unless the job sets it itself.
	pub(crate) fn env(&self, mut env: BTreeMap<String, String>) -> BTreeMap<String, String> {
		if let Some((k, v)) = self.gpus.as_ref().and_then(gpu::Taken::env) {
			env.entry(k).or_insert(v);
		}
		env
	}
}

impl LocalLocks {
	/// What a job with `needs` that asks for `gpus` takes here, from the same table as a job from another node.
	pub(crate) fn want(&self, needs: &[Requirement], gpus: Option<u32>) -> Result<Want, Refusal> {
		let caps = lock(&self.0.caps).clone();
		self.0.want(caps.as_deref(), needs, gpus, None, self.0.load())
	}

	/// Take `want` at once, or say what is busy.
	pub(crate) fn try_take(&self, want: &Want) -> Result<Guards, String> {
		try_exclusive(&self.0, want)
	}

	/// Wait for `want`, in canonical order. It holds no slot, so rank 3 of [`acquire_slot`] is its only lock.
	pub(crate) async fn take(&self, want: &Want) -> Guards {
		lock_exclusive(&self.0, want).await
	}

	/// This node takes no new jobs, its own agents' too.
	pub(crate) fn draining(&self) -> bool {
		*self.0.drain.borrow()
	}

	/// What starts the keepers of detached jobs here, where there are any.
	pub(crate) fn keepers(&self) -> Option<&Keepers> {
		self.0.keepers.get()
	}

	/// What connects the members of a job on several machines.
	pub(crate) fn ways(&self) -> Option<&Arc<dyn Ways>> {
		self.0.ways.get()
	}

	/// What a job holds that a keeper runs since a daemon before this one.
	pub(crate) fn hold(
		&self,
		locks: &[String],
		gpus: &GpusHeld,
		runner: Option<&str>,
	) -> (Guards, Option<RunnerInUse>) {
		let runner = runner.and_then(|r| self.0.claim_runner(r));
		(self.0.claim_devices(locks, gpus), runner)
	}

	/// Wait until this node drains.
	pub(crate) async fn drained(&self) {
		self.0.drained().await;
	}

	/// Use runner `id`, once an idle stop of it has ended.
	pub(crate) async fn use_runner(&self, id: &str) -> RunnerInUse {
		self.0.use_runner(id).await
	}

	pub(crate) fn path(&self) -> Arc<str> {
		self.0.path()
	}

	/// A job that ran here ended ([`Executor::job_ended`]).
	pub(crate) fn job_ended(&self) {
		self.0.ended.notify_one();
	}
}

impl Executor {
	/// The handle [`crate::Origin::set_locks`] takes, so a job run here waits for what a job from elsewhere holds.
	pub fn local_locks(&self) -> LocalLocks {
		LocalLocks(self.s.clone())
	}

	/// One per daemon.
	pub fn new(cfg: Arc<Config>, paths: Paths, path_env: String, reachable: Reachable, tx: impl Into<FrameTx>) -> Self {
		let load = cfg.jobs.admit == Admit::Load;
		// Both modes are ready, so a reload can switch: load mode counts its jobs itself and pins them to CPUs of its
		// choosing, slots mode takes a slot of the semaphore. Each keeps its own ceiling.
		let slots_max = in_mode(&cfg, Admit::Slots).ceiling(run::ncpus());
		let pins = run::ncpus() as usize;
		// What ended with the daemon before this one; [`Executor::take_over`] takes the jobs of keepers.
		let kept = keep::kept_jobs(&paths);
		clear_scratch(&cfg.workdir(&paths), &kept);
		clear_spool(&paths.spool(), &kept);
		Self {
			s: Arc::new(Shared {
				load_jobs: Mutex::new(Arc::new(in_mode(&cfg, Admit::Load))),
				slots_max: Mutex::new((slots_max, 0)),
				detach_log_mb: Arc::new(cfg.jobs.detach_log_mb.into()),
				cfg: Live::new(cfg),
				paths,
				path_env: Mutex::new(path_env.into()),
				reachable,
				tx: tx.into(),
				slots: Arc::new(Semaphore::new(slots_max as usize)),
				waiting: AtomicU32::new(0),
				caps: Mutex::new(None),
				st: Mutex::new(State {
					pins: vec![0; pins],
					..Default::default()
				}),
				group_free: Notify::new(),
				load: AtomicBool::new(load),
				room_free: Notify::new(),
				clock: Mutex::new(Arc::new(Instant::now)),
				ended: Notify::new(),
				keeping: Mutex::default(),
				cgroup_kill: Mutex::new(None),
				gpus: Arc::default(),
				spent: Mutex::default(),
				drain: watch::channel(false).0,
				stops: AtomicBool::new(false),
				keepers: OnceLock::new(),
				ways: OnceLock::new(),
				leaving: AtomicBool::new(false),
				past: OnceLock::new(),
			}),
		}
	}

	/// Who hears what each job used that ran here for another node, once it ended.
	pub fn set_spent(&self, f: SpentFn) {
		*lock(&self.s.spent) = Some(f);
	}

	/// What connects the members of a job on several machines, here and for jobs run here by [`crate::Origin`]. Set it
	/// before [`Executor::take_over`]; without it this node takes rank 0 only.
	pub fn set_ways(&self, w: Arc<dyn Ways>) {
		let _ = self.s.ways.set(w);
	}

	/// Set the delegated Linux cgroup v2 kill setup probed once at daemon start (`None` when unavailable).
	pub fn set_cgroup_kill(&self, cg: Option<os::CgroupKill>) {
		*lock(&self.s.cgroup_kill) = cg;
	}

	/// Whether non-podman jobs on this executor run in per-job cgroups killed through `cgroup.kill`.
	pub fn cgroup_kills(&self) -> bool {
		lock(&self.s.cgroup_kill).is_some()
	}

	/// Whether `jobs.enforce_mem` is on and cannot be kept: no job scope with a memory controller.
	pub fn mem_unenforced(&self) -> bool {
		self.s.cfg().jobs.enforce_mem
			&& !lock(&self.s.cgroup_kill)
				.as_ref()
				.is_some_and(os::CgroupKill::has_memory)
	}

	/// How many workspace folders have locks.
	#[cfg(all(test, unix))]
	pub(crate) fn workspace_locks(&self) -> usize {
		lock(&self.s.st).workspaces.len()
	}

	/// Take no new jobs from now on (`on`), or take them again. Waiting jobs are refused at once, running ones go on.
	pub fn drain(&self, on: bool) {
		self.s.drain.send_replace(on);
	}

	/// The newest reading of this machine, for admission by measured room: the daemon sends one every few seconds,
	/// a test any load it likes. Jobs waiting for room look again at once. Slots mode ignores it.
	pub fn set_reading(&self, r: Reading) {
		let now = self.s.now();
		lock(&self.s.st).reading = Some((r, now));
		self.s.room_free.notify_waiters();
	}

	/// Decide by `cfg` from now on. Waiting jobs look again at once, and a wait under way takes the new time. A job that
	/// runs goes on with the CPUs, memory, niceness and time limit it started with, also past a smaller cap.
	pub fn reload(&self, cfg: Arc<Config>) {
		let (slots, admit) = (in_mode(&cfg, Admit::Slots), cfg.jobs.admit);
		*lock(&self.s.load_jobs) = Arc::new(in_mode(&cfg, Admit::Load));
		self.s.detach_log_mb.store(cfg.jobs.detach_log_mb, Ordering::Relaxed);
		self.s.cfg.set(cfg);
		self.s.set_slots(slots.ceiling(run::ncpus()));
		self.set_admit(admit);
		let jobs = self.s.cfg();
		let kept: Vec<_> = lock(&self.s.st).jobs.values().filter_map(|e| e.kept.clone()).collect();
		for k in kept {
			if let Err(e) = keep::tell(&k.dir, &k.control, |c| {
				(c.log_mb, c.grace_s) = (jobs.jobs.detach_log_mb, jobs.jobs.detach_grace_s);
			}) {
				tracing::warn!("telling a keeper of new settings: {e:#}");
			}
		}
	}

	#[cfg(all(test, unix))]
	pub(crate) fn config(&self) -> Arc<Config> {
		self.s.cfg()
	}

	/// How jobs are admitted from now on (`jobs.admit`, on a reload). A job already running or waiting keeps the
	/// mode it began in, and the new mode's job ceiling does not count it.
	pub(crate) fn set_admit(&self, admit: Admit) {
		self.s.load.store(admit == Admit::Load, Ordering::SeqCst);
		self.s.room_free.notify_waiters();
	}

	/// The clock admission reads from now on.
	#[cfg(all(test, unix))]
	pub(crate) fn set_clock(&self, c: Clock) {
		*lock(&self.s.clock) = c;
		self.s.room_free.notify_waiters();
	}

	/// This node's capabilities, so a `Submit` is checked against its needs too (until the first call, only the
	/// daemon's own [`Executor::check`] checks needs).
	pub fn set_caps(&self, caps: Vec<Capability>) {
		*lock(&self.s.caps) = Some(caps);
	}

	/// The GPUs to share out to jobs. One whose capability is declared in the config stays one lock.
	pub fn set_gpus(&self, mut devices: Vec<GpuDevice>) {
		let cfg = self.s.cfg();
		devices.retain(|d| !cfg.capabilities.iter().any(|c| c.id == d.cap));
		self.s.gpus.set(devices);
	}

	/// The `PATH` of the jobs that start from now on.
	pub fn set_path(&self, path_env: &str) {
		*lock(&self.s.path_env) = path_env.into();
	}

	/// Wait until a job ended here since the last call.
	pub async fn job_ended(&self) {
		self.s.ended.notified().await;
	}

	/// Current slots, for `NodeInfo` and heartbeats. In load mode `room` leaves out the room kept for a person at
	/// this machine, so what it advertises never shows whether a person is here (groups never see presence).
	pub fn slots(&self) -> Slots {
		let cpus_per_job = self.s.cfg().cpus_per_job(run::ncpus());
		let (cpus_max, gpus_free) = (self.s.cfg().cpus_max(run::ncpus()), self.s.gpus.free());
		let draining = *self.s.drain.borrow();
		if self.s.load() {
			let (max, busy, room) = self.s.with_room(|rm, st, _| {
				let ask = rm.ask(cpus_per_job, None);
				let room = if st.waiting_ahead(None, rm.now) > 0 {
					0
				} else {
					rm.more(ask, false)
				};
				(rm.jobs.ceiling(rm.cpus), rm.charges.len() as u32, room)
			});
			return Slots {
				max,
				busy,
				cpus_per_job,
				auto: true,
				room,
				cpus_max,
				gpus_free,
				draining,
			};
		}
		let (max, past) = *lock(&self.s.slots_max);
		let busy = (max + past).saturating_sub(self.s.slots.available_permits() as u32);
		Slots {
			max,
			busy,
			cpus_per_job,
			auto: false,
			room: max.saturating_sub(busy),
			cpus_max,
			gpus_free,
			draining,
		}
	}

	/// Whether this machine has no room for one more job of `cpus_per_job` CPUs by its fresh reading, in either
	/// admission mode (the pressure hint); `None` without one.
	pub fn busy(&self) -> Option<bool> {
		let width = self.s.cfg().cpus_per_job(run::ncpus());
		self.s.with_room(|rm, _, _| rm.busy(rm.ask(width, None)))
	}

	/// A frame for a job running here arrived from `origin` (whose permission the daemon already checked for
	/// `Submit`). `Submit` starts the job conversation; everything else continues it.
	pub fn deliver(&self, origin: &str, frame: JobFrame) {
		self.deliver_group(origin, frame, None);
	}

	/// [`Executor::deliver`] for an origin in `group` as this node sees it: a `Submit` then runs within the group's
	/// `max_jobs`, `cpus_per_job` and `max_runtime_s` (0: the node's own limit).
	pub fn deliver_group(&self, origin: &str, frame: JobFrame, group: Option<&GroupConfig>) {
		let JobFrame {
			job,
			msg,
			seq: frame_seq,
		} = frame;
		let mut st = lock(&self.s.st);
		match msg {
			JobMsg::Submit(spec) => {
				if st.jobs.contains_key(&job) {
					return;
				}
				let held_manifest_bytes = manifest_bytes(&spec.manifest);
				let refusal = pending_refusal(&st, origin, &self.s.cfg().jobs, held_manifest_bytes)
					.or_else(|| self.s.held_refusal(&st).filter(|_| spec.detached))
					.or_else(|| {
						let (said, upto) = st.never.get(&(origin.to_string(), job))?;
						too_late(said.elapsed(), *upto, spec.ts_ms, now_ms())
							.then(|| Refusal::later("its origin was just told that it never began here"))
					});
				if let Some(reason) = refusal {
					let tx = self.s.tx.clone();
					drop(st);
					reject_submission(tx, origin.to_string(), job, reason);
					return;
				}
				let (ftx, frx) = run::frame_queue();
				let kill: KillTx = Arc::new(watch::channel(None).0);
				// Off here, or a group's job: no job is held, whatever the origin asked.
				let hold = spec.resume && self.s.cfg().jobs.resume && group.is_none();
				let flow = Flow::new(spec.window);
				let log = hold.then(|| {
					let spool = spec.detached.then(|| {
						let max = self.s.detach_log_mb.clone();
						Spool::new(&self.s.paths.spool(), job, max, self.s.reachable.clone())
							.inspect_err(|e| tracing::warn!("job {job:?} runs as one that is not detached: {e:#}"))
							.ok()
					});
					Arc::new(Log::new(kill.clone(), flow.clone(), spool.flatten()))
				});
				let summary = JobSummary {
					job: job.to_string(),
					origin: origin.into(),
					executor: self.s.cfg().name.clone(),
					command: crate::short_command(&spec.argv, spec.shell.as_deref()),
					state: "starting".into(),
					started_ms: now_ms(),
					..Default::default()
				};
				st.jobs.insert(
					job,
					Entry {
						origin: origin.into(),
						frames: ftx,
						open: true,
						manifest_bytes: held_manifest_bytes,
						started: false,
						kill: kill.clone(),
						summary,
						timeout_s: spec.timeout_s,
						limit: run::limit(0),
						group_s: group.map_or(0, |g| g.max_runtime_s),
						boxed_s: None,
						flow,
						log,
						kept: None,
						go: watch::Sender::new(None),
						saves: None,
					},
				);
				drop(st);
				tokio::spawn(job_task(
					self.s.clone(),
					job,
					origin.to_string(),
					Begin::Submitted(Arc::new(spec), Box::new(frx)),
					group.cloned(),
					kill,
				));
			}
			msg => match (st.jobs.get_mut(&job).filter(|e| e.origin == origin), msg) {
				(Some(e), JobMsg::Cancel) => set_kill(&e.kill, Kill::Cancel),
				(Some(e), JobMsg::Got { seq }) => {
					if let Some(l) = &e.log {
						l.got(seq);
					}
				}
				(Some(e), JobMsg::Window { taken, .. }) => e.flow.taken(taken),
				(Some(e), JobMsg::Checkpoint(m)) => {
					if let Some(to) = &e.saves {
						let _ = to.try_send(m);
					}
				}
				(Some(e), JobMsg::Adjust { timeout_s }) => {
					e.timeout_s = (timeout_s > 0).then_some(timeout_s);
					let timeout_s = e.time_limit(&self.s.cfg());
					e.limit.send_modify(|l| l.change(timeout_s));
					let msg = JobMsg::Adjusted { timeout_s };
					let _ = self.s.tx.try_send((origin.into(), JobFrame { job, seq: 0, msg }));
				}
				(Some(e), JobMsg::Go { hosts }) => _ = e.go.send_replace(Some(hosts)),
				(Some(ref e @ &mut Entry { log: Some(ref log), .. }), JobMsg::Resume { after }) => {
					// A job taking its inputs cannot take them again: its task ends it on this.
					if e.open {
						let _ = e.frames.push(0, JobMsg::Resume { after });
					}
					if log.resume(after) {
						log.start(self.s.tx.clone(), origin.into(), job, self.s.reachable.clone());
					}
				}
				(e, JobMsg::Resume { after }) => {
					let msg = if e.is_none() && after == 0 && never_began(&mut st, origin, job, u64::MAX) {
						// The origin has no word of it: its `Submit` or the refusal was lost.
						Refusal::later(format!("job {} never began here", job.short())).msg()
					} else {
						JobMsg::Error {
							reason: crate::not_held(job),
							lost: true,
						}
					};
					// No task for each: a burst of these costs nothing but the refusals the queue takes.
					let _ = self.s.tx.try_send((origin.into(), JobFrame { job, seq: 0, msg }));
				}
				(Some(e), msg) => {
					if e.open && !e.frames.push(frame_seq, msg) {
						set_kill(&e.kill, Kill::Overflow);
					}
				}
				// This daemon started again: the job's origin sends files for a job that is gone, or asks about it.
				(None, msg @ (JobMsg::InputsDone | JobMsg::Window { .. } | JobMsg::Adjust { .. })) => {
					let msg = match msg {
						JobMsg::Window { sent: Some(sent), .. } => {
							let never = self.s.never(&mut st, origin, sent, job);
							JobMsg::Rejected {
								reason: match never {
									true => format!("its daemon restarted before job {} began", job.short()),
									false => crate::not_held(job),
								},
								later: Some(never),
								never,
							}
						}
						_ => JobMsg::Error {
							reason: crate::not_held(job),
							lost: true,
						},
					};
					let _ = self.s.tx.try_send((origin.into(), JobFrame { job, seq: 0, msg }));
				}
				(None, _) => tracing::debug!("dropping a frame for unknown job {job:?} from {origin}"),
			},
		}
	}

	/// `node` is reachable again: each replay to it that stopped while the link was down goes on from where it
	/// stopped (DESIGN.md, Jobs, Restarts). A held job sends nothing else that would show the gap.
	pub fn node_up(&self, node: &str) {
		self.s.node_up(node);
	}

	/// Whether this node would accept `spec` from `origin` right now (slots, needs, memory, disk, freshness, and a
	/// sandbox for a sandboxed job). The daemon sets `spec.sandbox` for jobs from group peers before this and
	/// [`Executor::deliver`]: the origin's own value can only ask for more.
	pub fn check(&self, origin: &str, spec: &JobSpec, caps: &[Capability]) -> Result<(), Refusal> {
		self.s.check(origin, spec, Some(caps), None)
	}

	/// [`Executor::check`] for an origin in `group` as this node sees it: also refuses when the group already runs
	/// its `max_jobs` here and the job does not queue.
	pub fn check_group(
		&self,
		origin: &str,
		spec: &JobSpec,
		caps: &[Capability],
		group: Option<&GroupConfig>,
	) -> Result<(), Refusal> {
		self.s.check(origin, spec, Some(caps), group)
	}

	/// Jobs of group `g` here now, as its `max_jobs` counts them: each job from the group's members, by the group
	/// it came in with, from when it takes the group's slot (a queued job waits for one first) until it ends.
	pub fn group_jobs(&self, g: &str) -> u32 {
		lock(&self.s.st).groups.get(g).copied().unwrap_or(0)
	}

	/// Jobs running here.
	pub fn running(&self) -> Vec<JobSummary> {
		let now = now_ms();
		lock(&self.s.st)
			.jobs
			.values()
			.map(|e| JobSummary {
				ms: now.saturating_sub(e.summary.started_ms),
				..e.summary.clone()
			})
			.collect()
	}

	/// Whether a job waits to write a workspace that others read, for tests of the order.
	#[cfg(all(test, unix))]
	pub(crate) fn writer_waits(&self) -> bool {
		lock(&self.s.st).workspaces.values().any(|w| w.lock.try_read().is_err())
	}

	/// Keep a job's results of no file, stopped or not, for tests of what a cancel leaves.
	#[cfg(all(test, unix))]
	pub(crate) fn keep_nothing(&self, stopped: bool) -> Result<StashEntry> {
		let (job, root) = (JobId::random(), self.s.cfg().workdir(&self.s.paths));
		keep(
			&self.s,
			("alpha", None),
			job,
			(&root, &[], false),
			&AtomicBool::new(stopped),
		)
	}

	/// Bytes of frames waiting for `job`, for tests of the bound.
	#[cfg(all(test, unix))]
	pub(crate) fn queued(&self, job: JobId) -> Option<usize> {
		lock(&self.s.st).jobs.get(&job).map(|e| e.frames.held())
	}

	/// The daemon stops: nobody gave up the jobs that it cancels from now on, so their origins may run them again.
	pub fn stops(&self) {
		self.s.stops.store(true, Ordering::SeqCst);
	}

	/// Kill a job running here, but for one that is left to the next daemon.
	pub fn cancel(&self, job: JobId) -> bool {
		lock(&self.s.st)
			.jobs
			.get(&job)
			.filter(|e| !self.s.left(e))
			.map(|e| set_kill(&e.kill, Kill::Cancel))
			.is_some()
	}

	/// The daemon stops, and another one follows: jobs under a keeper go on, and cancels pass them by. Returns the jobs
	/// that end with this daemon.
	pub fn hand_over(&self) -> Vec<JobSummary> {
		self.s.leaving.store(true, Ordering::SeqCst);
		let left: HashSet<String> = lock(&self.s.st)
			.jobs
			.iter()
			.filter(|(_, e)| self.s.left(e))
			.map(|(j, _)| j.to_string())
			.collect();
		self.running().into_iter().filter(|j| !left.contains(&j.job)).collect()
	}

	/// Jobs a stop waits for: all but the ones left to the next daemon.
	pub fn stopping(&self) -> usize {
		lock(&self.s.st).jobs.values().filter(|e| !self.s.left(e)).count()
	}

	/// Run each detached job under a keeper from now on: `exe keep DIR` must run [`crate::keep`]. Where that cannot be,
	/// they run in this daemon.
	pub fn set_keeper(&self, exe: PathBuf) {
		match Keepers::new(exe, &self.s.paths) {
			Ok(k) => _ = self.s.keepers.set(k),
			Err(e) => tracing::info!("detached jobs end with this daemon: {e:#}"),
		}
	}

	/// Go on with the jobs that the daemon before this one gave to a keeper (DESIGN.md, Jobs, Keepers). What they hold is
	/// taken before this returns, so call it once, before any other job can come, and after the settings above. This
	/// daemon is `instance` (`NodeInfo.instance`), and the machine booted at `boot_s`.
	pub fn take_over(&self, instance: u64, boot_s: u64) {
		let spool = self.s.paths.spool();
		match fsx::private_dir(&spool)
			.map_err(Into::into)
			.and_then(|()| Past::load(&spool, instance, boot_s))
		{
			Ok(p) => _ = self.s.past.set(p),
			Err(e) => tracing::warn!("a job that waits when this daemon ends will count as lost: {e:#}"),
		}
		for job in keep::kept_jobs(&self.s.paths) {
			let dir = self.s.paths.spool().join(job.to_string());
			let owner = keep::left::<Owner>(&dir);
			if let Some(Owner::Here(_)) = owner {
				continue;
			}
			let cg = lock(&self.s.cgroup_kill).clone();
			let taken = match owner {
				Some(Owner::Other(h)) if self.s.cfg().jobs.resume => self.s.clone().take_over(job, *h, cg.as_ref(), 0),
				_ => Err(anyhow::anyhow!("it cannot be taken up")),
			};
			if let Err(e) = taken {
				tracing::warn!("job {} of the daemon before this one is lost: {e:#}", job.short());
				self.s.began(job);
				keep::end(&dir, job, cg.as_ref());
			}
		}
	}

	/// Run `stop` for runner capabilities idle longer than their `stop_idle_min`; the daemon calls it every minute.
	/// A job that comes for a runner during its `stop` waits until that ended.
	pub async fn stop_idle_runners(&self) {
		let cfg = self.s.cfg();
		let due: Vec<_> = {
			let st = lock(&self.s.st);
			cfg.capabilities
				.iter()
				.filter_map(|c| {
					let r = c.runner.as_ref()?;
					let (stop, min) = (r.stop.clone()?, r.stop_idle_min?);
					let u = st.runners.get(&c.id)?;
					let unused = u.lock.clone().try_write_owned().ok()?;
					let mut last = lock(&u.last);
					let idle = last.is_some_and(|t| t.elapsed() >= Duration::from_secs(min * 60));
					idle.then(|| {
						*last = None;
						(c.id.clone(), stop, unused)
					})
				})
				.collect()
		};
		let (env, path_env) = (BTreeMap::new(), self.s.path());
		let launch = Launch {
			path_env: &path_env,
			nice: cfg.jobs.nice,
			cpus: None,
			jobs: 1,
			mem_mb: None,
			env: &env,
			sandbox: None,
			shell: cfg.jobs.shell,
		};
		let dir = cfg.workdir(&self.s.paths);
		let _ = fs::create_dir_all(&dir);
		for (id, stop, _unused) in due {
			if !run::run_plain(&launch, &stop, &dir).await {
				tracing::warn!("stop for {id} failed");
			}
		}
	}
}

impl Shared {
	/// The config in force.
	fn cfg(&self) -> Arc<Config> {
		self.cfg.get()
	}

	/// Whether a stop leaves `e` to the next daemon.
	fn left(&self, e: &Entry) -> bool {
		e.kept.is_some() && self.leaving.load(Ordering::SeqCst)
	}

	/// `job` began, and its folder does not show it, or goes before its origin has the end.
	fn began(&self, job: JobId) {
		if let Some(p) = self.past.get() {
			p.began(job);
		}
	}

	/// Whether `job`, which this daemon does not have and whose `Submit` is `sent`, surely never began here. That one may
	/// still come, and is refused then: see [`too_late`].
	fn never(&self, st: &mut State, origin: &str, sent: Sent, job: JobId) -> bool {
		if !self.past.get().is_some_and(|p| p.never(sent.to, job)) {
			return false;
		}
		match fs::symlink_metadata(self.paths.spool().join(job.to_string())) {
			Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
			_ => return false,
		}
		never_began(st, origin, job, sent.ts_ms)
	}

	/// See [`Executor::take_over`].
	fn take_over(self: Arc<Self>, job: JobId, h: Record, cg: Option<&os::CgroupKill>, faults: u32) -> Result<()> {
		if !is_name(&h.origin) || !h.root.is_absolute() {
			bail!("its record does not read")
		}
		let kill: KillTx = Arc::new(watch::channel(None).0);
		let (flow, limit) = (Flow::new(h.spec.window), run::limit(0));
		let dir = self.paths.spool().join(job.to_string());
		let mut kept = View::open(&dir, job, cg, &limit)?;
		let spool = Spool::open(&dir, self.detach_log_mb.clone(), self.reachable.clone())?;
		let aside = h.root.with_file_name(format!("{SCRATCH}{job}"));
		let (log, left) = Log::restore(kill.clone(), flow.clone(), spool, &h.root, &aside)?;
		if left.done {
			log.forget();
			return Ok(());
		}
		let runs = left.end.is_none() && !kept.over();
		if left.end.is_none() {
			kept.skip_to(left.pos)?;
		}
		let log = Arc::new(log);
		let origin = h.origin.clone();
		let held = Claim {
			node: runs.then(|| self.claim_node(&h)),
			guards: runs.then(|| self.claim_devices(&h.locks, &h.gpus)),
			runner: h.runner.as_ref().filter(|_| runs).and_then(|r| self.claim_runner(r)),
			ws: (!left.moved && !matches!(left.end, Some(JobMsg::Error { .. })))
				.then(|| self.claim_workspace(&h))
				.flatten()
				.map(Arc::new),
		};
		lock(&self.st).jobs.insert(
			job,
			Entry {
				origin: origin.clone(),
				frames: run::frame_queue().0,
				open: false,
				manifest_bytes: 0,
				started: true,
				kill: kill.clone(),
				summary: JobSummary {
					job: job.to_string(),
					origin: origin.clone(),
					executor: self.cfg().name.clone(),
					command: h.command.clone(),
					state: if runs { "running" } else { "held" }.into(),
					started_ms: h.started_ms,
					..Default::default()
				},
				timeout_s: h.spec.timeout_s,
				limit,
				group_s: 0,
				boxed_s: h.boxed_s,
				flow,
				log: Some(log),
				kept: Some(KeptAt {
					dir,
					control: kept.control(),
					scratch: aside.clone(),
				}),
				go: watch::Sender::new(None),
				saves: None,
			},
		);
		tracing::info!("job {} of {origin} goes on under its keeper", job.short());
		let taken = Box::new(TakenOver {
			held: h,
			kept,
			left,
			claim: held,
			aside,
			faults,
		});
		tokio::spawn(job_task(self, job, origin, Begin::Kept(taken), None, kill));
		Ok(())
	}

	/// A fault in this daemon's half of a job ended that half, and its keeper goes on: begin again from its folder, as a
	/// new daemon would.
	async fn follow_again(self: &Arc<Self>, job: JobId, origin: &str, at: &KeptAt, faults: u32) {
		let cg = lock(&self.cgroup_kill).clone();
		let taken = match keep::left::<Owner>(&at.dir) {
			Some(Owner::Other(h)) => self.clone().take_over(job, *h, cg.as_ref(), faults),
			_ => Err(anyhow::anyhow!("its record does not read")),
		};
		match taken {
			Ok(()) => self.node_up(origin),
			Err(e) => {
				let reason = format!("this node's daemon failed at it: {e:#}");
				let (at, msg) = (at.clone(), JobMsg::Error { reason, lost: true });
				self.began(job);
				let end = move || {
					keep::end(&at.dir, job, cg.as_ref());
					let _ = fs::remove_dir_all(at.scratch);
				};
				let _ = tokio::task::spawn_blocking(end).await;
				let _ = self.tx.send((origin.into(), JobFrame { job, seq: 0, msg })).await;
			}
		}
	}

	/// See [`Executor::node_up`].
	fn node_up(&self, node: &str) {
		let st = lock(&self.st);
		for (job, e) in st.jobs.iter().filter(|(_, e)| e.origin == node) {
			if let Some(log) = &e.log
				&& log.wake()
			{
				log.start(self.tx.clone(), node.into(), *job, self.reachable.clone());
			}
		}
	}

	/// Count a job that runs already, also past what this node allows now.
	fn claim_node(&self, h: &Record) -> NodeClaim {
		let mut st = lock(&self.st);
		if self.load() {
			let id = st.next_ticket;
			st.next_ticket += 1;
			for i in &h.cpus {
				if let Some(p) = st.pins.get_mut(*i) {
					*p += 1;
				}
			}
			let ask = admit::Ask {
				cpus: h.charge.0,
				mem_mb: h.charge.1,
			};
			let charge = Charge {
				ask,
				started: Some(self.now()),
			};
			let cpus = h.cpus.clone();
			st.admitted.insert(id, Held { charge, cpus });
			return NodeClaim::Room(id);
		}
		if let Some(i) = h.cpu_slot.filter(|i| *i < run::ncpus() as usize * 64) {
			if st.cpu_slots.len() <= i {
				st.cpu_slots.resize(i + 1, false);
			}
			st.cpu_slots[i] = true;
		}
		let permit = self.slots.clone().try_acquire_owned().ok().or_else(|| {
			lock(&self.slots_max).1 += 1;
			self.slots.add_permits(1);
			self.slots.clone().try_acquire_owned().ok()
		});
		NodeClaim::Slot(permit, h.cpu_slot)
	}

	fn claim_devices(&self, locks: &[String], gpus: &GpusHeld) -> Guards {
		let mut st = lock(&self.st);
		let free = |id: &String| named_lock(&mut st.exclusive, id.clone()).try_lock_owned().ok();
		Guards {
			_ids: locks.iter().filter_map(free).collect(),
			gpus: (!gpus.0.is_empty()).then(|| self.gpus.hold(&gpus.0, gpus.1)),
		}
	}

	fn claim_runner(&self, id: &str) -> Option<RunnerInUse> {
		let u = lock(&self.st).runners.entry(id.into()).or_default().clone();
		let held = u.lock.clone().try_read_owned().ok()?;
		Some(RunnerInUse(u, held))
	}

	fn claim_workspace(&self, h: &Record) -> Option<WsGuard> {
		let l = lock(&self.st)
			.workspaces
			.entry(h.root.clone())
			.or_default()
			.lock
			.clone();
		let Some(digest) = h.digest else {
			return l.try_write_owned().ok().map(WsGuard::Alone);
		};
		match l.clone().try_write_owned() {
			Ok(mut w) => {
				*w = Some(digest);
				Some(WsGuard::Shared(w.downgrade()))
			}
			Err(_) => l.try_read_owned().ok().map(WsGuard::Shared),
		}
	}

	/// Slots mode takes `max` jobs at once from now on.
	fn set_slots(&self, max: u32) {
		let mut cap = lock(&self.slots_max);
		let now = cap.0 + cap.1;
		self.slots.add_permits(max.saturating_sub(now) as usize);
		let less = now.saturating_sub(max);
		*cap = (max, less - self.slots.forget_permits(less as usize) as u32);
	}

	fn path(&self) -> Arc<str> {
		lock(&self.path_env).clone()
	}

	async fn use_runner(&self, id: &str) -> RunnerInUse {
		let u = lock(&self.st).runners.entry(id.into()).or_default().clone();
		let held = u.lock.clone().read_owned().await;
		RunnerInUse(u, held)
	}

	fn check(
		&self,
		origin: &str,
		spec: &JobSpec,
		caps: Option<&[Capability]>,
		group: Option<&GroupConfig>,
	) -> Result<(), Refusal> {
		let cfg = self.cfg();
		if cfg.jobs.max_jobs == Some(0) {
			return Err("this node runs no jobs".into());
		}
		if *self.drain.borrow() {
			return Err(Refusal::later(crate::DRAINING));
		}
		if !is_name(origin) {
			return Err(format!("bad origin name {origin:?}").into());
		}
		let now = now_ms();
		if spec.ts_ms.saturating_add(SUBMIT_MAX_AGE_MS) < now {
			return Err(Refusal::later("stale submit (older than 5 minutes)"));
		}
		if spec.ts_ms > now.saturating_add(MAX_SKEW_MS) {
			return Err("submit stamped in the future: check the clocks".into());
		}
		validate(spec)?;
		let needs = parse_needs(&spec.needs)?;
		if let Some(caps) = caps {
			for r in &needs {
				if !caps.iter().any(|c| r.matches(c)) {
					return Err(format!("lacks {r}").into());
				}
			}
		}
		let group_sandbox = group.is_some_and(|g| g.sandbox);
		if group_sandbox && cfg.jobs.sandbox == SandboxMode::Never {
			return Err(crate::GROUP_SANDBOX_REFUSAL.into());
		}
		let runner = runner_for(&cfg, &needs);
		if let Some(held) = spec.checkpoint {
			let max = cfg.jobs.checkpoint_max_mb;
			if max == 0 || runner.is_some() {
				return Err("a job with a checkpoint does not run here".into());
			}
			if held > max.saturating_mul(1 << 20) {
				return Err(format!("its checkpoint is past {max} MB (jobs.checkpoint_max_mb)").into());
			}
			// On its way it is here twice.
			if let Err(why) = checkpoint::room(&cfg.workdir(&self.paths), held.saturating_mul(2), &cfg) {
				return Err(Refusal::later(format!("its checkpoint: {why}")));
			}
		}
		let mode = sandbox::mode(&cfg, &self.path(), caps, spec.sandbox || group_sandbox, runner)?;
		if let Some(t) = &spec.together {
			if group.is_some() {
				return Err("a job on several machines runs on the machines of one owner only".into());
			}
			together::check(t, &cfg, &mode, runner)?;
		}
		// Load mode queues a job that may wait until memory and load allow it (admission checks both).
		let load = self.load();
		let waits = load && spec.queue_s.is_some();
		let sandboxed = !matches!(mode, Mode::Plain);
		if asks_root(&needs) && (sandboxed || group.is_some()) {
			return Err(crate::NO_ROOT.into());
		}
		let own = !sandboxed && self.own(caps, &needs, spec);
		let most = lowered(cfg.cpus_max(run::ncpus()), group.map_or(0, |g| g.cpus_per_job));
		if let Some(n) = spec.cpus.filter(|n| *n > most) {
			return Err(format!("asks {n} CPUs, one job gets at most {most} here").into());
		}
		let want = self.want(caps, &needs, spec.gpus, group, load)?;
		let need_mem = if own {
			spec.mem_mb.unwrap_or(0)
		} else {
			spec.mem_mb.unwrap_or(0).max(admit::JOB_MEM_MB)
		};
		if let Some(most) = load.then(|| self.with_room(|rm, _, _| rm.mem_for_jobs())).flatten()
			&& need_mem > most
		{
			return Err(format!("needs {need_mem} MB memory, the most a job gets here is {most} MB").into());
		}
		if let Some(m) = spec.mem_mb
			&& let Some(avail) = sc_config::os::mem_avail_mb()
			&& avail < m
			&& !waits
		{
			return Err(Refusal::later(format!("needs {m} MB memory, {avail} MB available")));
		}
		if let Some(d) = spec.disk_mb
			&& let Some(free) = disk_free_mb(&cfg.workdir(&self.paths))
			&& free < d
		{
			return Err(Refusal::later(format!("needs {d} MB disk, {free} MB free")));
		}
		if !waits {
			self.limits().map_err(Refusal::later)?;
		}
		if spec.queue_s.is_none() {
			if let Some(g) = group
				&& self.group_full(g)
			{
				return Err(Refusal::later(group_full(g)));
			}
			if load {
				if let Some(busy) = self.busy_lock(&want) {
					return Err(Refusal::later(busy));
				}
				self.room_for(self.width(spec.cpus, group), spec.mem_mb, own)
					.map_err(Refusal::later)?;
			} else if self.slots.available_permits() == 0 {
				return Err(Refusal::later("no free slot"));
			} else if let Some(busy) = want.gpus.and_then(|g| self.gpus.busy(&g)) {
				return Err(Refusal::later(busy));
			}
		}
		Ok(())
	}

	/// CPUs a job of `group` is pinned to: those it asks for, which [`Shared::check`] bounds, else `jobs.cpus_per_job`,
	/// lowered by the group's.
	fn width(&self, cpus: Option<u32>, group: Option<&GroupConfig>) -> u32 {
		cpus.unwrap_or_else(|| {
			lowered(
				self.cfg().cpus_per_job(run::ncpus()),
				group.map_or(0, |g| g.cpus_per_job),
			)
		})
	}

	/// Wait until this node drains.
	async fn drained(&self) {
		let _ = self.drain.subscribe().wait_for(|d| *d).await;
	}

	/// `fut`, for which a job waits before it starts: a kill ends the wait, and so does a drain, by a refusal.
	async fn queued<T>(&self, kill: &mut KillRx, fut: impl Future<Output = T>) -> Result<T, End> {
		tokio::select! {
			biased;
			r = or_kill(kill, fut) => Ok(r?),
			() = self.drained() => Err(Refusal::later(crate::DRAINING).into()),
		}
	}

	fn now(&self) -> Instant {
		(lock(&self.clock))()
	}

	fn load(&self) -> bool {
		self.load.load(Ordering::SeqCst)
	}

	/// The device a job with `needs` runs on here (see [`crate::place::own_device`]): from this node's capabilities,
	/// else its declared runners. Whether the job skips load-mode CPU room is decided separately (`own`).
	fn device(&self, caps: Option<&[Capability]>, needs: &[Requirement]) -> Option<String> {
		match caps {
			Some(caps) => own_device(caps, needs).map(|c| c.id.clone()),
			None => runner_for(&self.cfg(), needs).map(|c| c.id.clone()),
		}
	}

	/// Whether an unsandboxed job runs on a device of its own, which admits it instead of the measured CPUs: a runner,
	/// or GPUs. One that names its CPUs is admitted by them too.
	fn own(&self, caps: Option<&[Capability]>, needs: &[Requirement], spec: &JobSpec) -> bool {
		spec.cpus.is_none() && (spec.gpus.is_some() || self.device(caps, needs).is_some())
	}

	/// What a job with `needs` that asks for `gpus` takes for itself, sandboxed or not: every declared
	/// `exclusive = true` capability it matches, in load mode (`load`) also the runner it runs through, and its GPUs.
	/// Without a count, a GPU is the job's own in load mode; slots mode runs GPU and runner jobs side by side. Refuses
	/// more GPUs than one model has here, or than its `group` may hold.
	fn want(
		&self,
		caps: Option<&[Capability]>,
		needs: &[Requirement],
		gpus: Option<u32>,
		group: Option<&GroupConfig>,
		load: bool,
	) -> Result<Want, Refusal> {
		let cfg = self.cfg();
		let mut ids: Vec<String> = cfg
			.capabilities
			.iter()
			.filter(|c| c.exclusive && needs.iter().any(|r| r.matches_id(&declared(c))))
			.map(|c| c.id.clone())
			.collect();
		let runner = runner_for(&cfg, needs);
		if load && let Some(r) = runner {
			ids.push(r.id.clone());
		}
		let mut ask = None;
		let gpu_needs = gpu::needs(needs, runner.map(declared).as_ref());
		if let Some(caps) = caps.filter(|_| gpus.is_some() || !gpu_needs.is_empty()) {
			let models = gpu::models(caps, &gpu_needs);
			let n = gpus.unwrap_or(1) as usize;
			let counts = models.iter().map(|c| (c, self.gpus.count(&c.id)));
			let devices: Vec<_> = counts.filter(|(_, n)| *n > 0).collect();
			if let Some(most) = devices.iter().map(|(_, n)| *n).max() {
				if n > most {
					return Err(format!("asks {n} GPUs of one model, there are {most} here").into());
				}
				let group = group
					.filter(|g| g.max_gpus > 0)
					.map(|g| (g.name.clone(), g.max_gpus as usize));
				if let Some((g, max)) = group.as_ref().filter(|(_, max)| n > *max) {
					return Err(format!("asks {n} GPUs, group {g} gets at most {max} here (its max_gpus)").into());
				}
				ask = Some(gpu::Ask {
					models: devices.iter().map(|(c, _)| c.id.clone()).collect(),
					n,
					alone: load || gpus.is_some(),
					group,
				});
			} else if gpus.is_some() && models.is_empty() {
				return Err(format!("asks {n} GPUs, there is none here").into());
			} else if n > 1 {
				return Err(format!("asks {n} GPUs, and the GPUs here cannot be told apart").into());
			} else if load || gpus.is_some() {
				// No device to hand out: the capability itself is the lock.
				let of_need = |c: &&Capability| c.id.starts_with("gpu/") && gpu_needs.iter().any(|r| r.matches(c));
				ids.extend(caps.iter().filter(of_need).chain(models).map(|c| c.id.clone()));
			}
		}
		ids.sort_unstable();
		ids.dedup();
		Ok(Want { ids, gpus: ask })
	}

	/// What of `want` another job holds now, if anything.
	fn busy_lock(&self, want: &Want) -> Option<String> {
		let st = lock(&self.st);
		let held = |id: &&String| st.exclusive.get(*id).is_some_and(|m| m.try_lock().is_err());
		if let Some(id) = want.ids.iter().find(held) {
			return Some(format!("{id} is busy"));
		}
		want.gpus.as_ref().and_then(|g| self.gpus.busy(g))
	}

	/// `jobs.min_mem_mb` and `jobs.max_load` against this machine: in load mode its newest reading, while fresh.
	fn limits(&self) -> Result<(), String> {
		let read = self
			.load()
			.then(|| self.with_room(|rm, _, _| rm.reading.map(|r| (r.mem_avail_mb, r.load1.or(r.busy)))));
		let (mem, load) = read.flatten().unwrap_or((None, None));
		room(&self.cfg().jobs, mem.or_else(os::mem_avail_mb), load.or_else(os::load1))
	}

	/// `f` of the admission inputs as they are now (load mode), the locked state, and whether a person is using this machine.
	fn with_room<T>(&self, f: impl FnOnce(&Room<'_>, &State, bool) -> T) -> T {
		let now = self.now();
		let st = lock(&self.st);
		let charges: Vec<Charge> = st.admitted.values().map(|h| h.charge).collect();
		let jobs = lock(&self.load_jobs).clone();
		f(&room_of(&jobs, &st, &charges, now), &st, in_use(&st))
	}

	/// Load mode: whether a job of `width` CPUs asking `mem_mb` would be admitted now, or why not; `own`: it runs on
	/// a device of its own, and only the owner's limits bind it.
	fn room_for(&self, width: u32, mem_mb: Option<u64>, own: bool) -> Result<(), String> {
		self.with_room(|rm, st, in_use| match own {
			true => rm.fits_device(mem_mb.unwrap_or(0)),
			false => {
				rm.fits(rm.ask(width, mem_mb), in_use)?;
				let ahead = st.waiting_ahead(None, rm.now);
				if ahead > 0 {
					return Err(format!("no room now: {ahead} jobs wait before it"));
				}
				Ok(())
			}
		})
	}

	/// Load mode: admit a job of `width` CPUs asking `mem_mb` now, deciding, charging it and choosing its CPUs
	/// under one lock (so a burst cannot slip in between), or say why not. A job on a device of its own (`own`) is
	/// charged no CPUs: its device's lock is its slot. Any other job takes room only when no job that came less than
	/// [`HOLD`] ago waits before it.
	fn admit(&self, width: u32, mem_mb: Option<u64>, own: bool, turn: Option<u64>) -> Result<RoomSlot<'_>, String> {
		let now = self.now();
		let mut st = lock(&self.st);
		let charges: Vec<Charge> = st.admitted.values().map(|h| h.charge).collect();
		let busy = in_use(&st);
		let ahead = st.waiting_ahead(turn, now);
		let ask = {
			let jobs = lock(&self.load_jobs).clone();
			let rm = room_of(&jobs, &st, &charges, now);
			if own {
				let mem_mb = mem_mb.unwrap_or(0);
				rm.fits_device(mem_mb)?;
				admit::Ask { cpus: 0, mem_mb }
			} else {
				let ask = rm.ask(width, mem_mb);
				if let Err(why) = rm.fits(ask, busy) {
					// With no job running here, nothing ending can free room for this waiter: stop blocking others.
					if ahead == 0
						&& st.admitted.is_empty()
						&& let Some(t) = turn
						&& let Some((_, _, hold)) = st.queue.iter_mut().find(|(id, _, _)| *id == t)
						&& *hold
					{
						*hold = false;
						drop(st);
						self.room_free.notify_waiters();
					}
					return Err(why);
				}
				if ahead > 0 {
					return Err(format!("no room now: {ahead} jobs wait before it"));
				}
				ask
			}
		};
		let State { pins, next_cpu, .. } = &mut *st;
		let cpus = admit::pick_cpus(pins, &run::cpus(), next_cpu, width, busy);
		let id = st.next_ticket;
		st.next_ticket += 1;
		let slot = RoomSlot {
			s: self,
			id,
			list: cpus.iter().map(ToString::to_string).collect::<Vec<_>>().join(","),
			width: cpus.len().max(1) as u32,
		};
		st.admitted.insert(
			id,
			Held {
				charge: Charge { ask, started: None },
				cpus,
			},
		);
		Ok(slot)
	}

	/// A node slot now (slots mode) or admitted room (load mode), or why there is none.
	fn try_node_slot(&self, load: bool, width: u32, mem_mb: Option<u64>, own: bool) -> Result<NodeSlot<'_>, String> {
		if load {
			return self.admit(width, mem_mb, own, None).map(NodeSlot::Room);
		}
		self.slots
			.clone()
			.try_acquire_owned()
			.map(|p| NodeSlot::Slot(Permit(self, Some(p))))
			.map_err(|_| "no free slot".into())
	}

	/// Wait for a node slot or for room: looked at again when a job ends, a reading arrives, and every few seconds.
	/// Room goes to waiting jobs in arrival order, each holding later ones back for at most [`HOLD`] (and only while
	/// jobs are running here).
	async fn node_slot(&self, need: &SlotNeed<'_>, mem_mb: Option<u64>) -> Result<NodeSlot<'_>, End> {
		if !need.load {
			return self
				.slots
				.clone()
				.acquire_owned()
				.await
				.map(|p| NodeSlot::Slot(Permit(self, Some(p))))
				.map_err(|_| fail("slots closed"));
		}
		let turn = (!need.own).then(|| {
			let now = self.now();
			let mut st = lock(&self.st);
			let t = st.next_ticket;
			st.next_ticket += 1;
			let hold = !st.admitted.is_empty();
			st.queue.push_back((t, now, hold));
			Turn(self, t)
		});
		loop {
			// Made before the check: `notify_waiters` wakes every future made before it, polled or not.
			let freed = self.room_free.notified();
			let width = self.width(need.cpus, need.group);
			if let Ok(r) = self.admit(width, mem_mb, need.own, turn.as_ref().map(|t| t.1)) {
				return Ok(NodeSlot::Room(r));
			}
			tokio::select! {
				_ = freed => {}
				_ = tokio::time::sleep(RECHECK) => {}
			}
		}
	}

	/// Whether `g` already holds all its `max_jobs` slots here.
	fn group_full(&self, g: &GroupConfig) -> bool {
		g.max_jobs > 0 && lock(&self.st).groups.get(&g.name).copied().unwrap_or(0) >= g.max_jobs
	}

	/// One of `g`'s `max_jobs` slots, if one is free (always, without a limit).
	fn take_group_slot(&self, g: &GroupConfig) -> Option<GroupSlot<'_>> {
		let mut st = lock(&self.st);
		let n = st.groups.entry(g.name.clone()).or_default();
		if g.max_jobs > 0 && *n >= g.max_jobs {
			return None;
		}
		*n += 1;
		Some(GroupSlot(self, g.name.clone()))
	}

	fn set_state(&self, job: JobId, state: &str) {
		if let Some(e) = lock(&self.st).jobs.get_mut(&job) {
			e.summary.state = state.into();
		}
	}

	/// Take `job`'s frames from now on (`open`), or drop them as they come and free the ones still waiting.
	fn take_frames(&self, job: JobId, open: bool, frx: &mut FrameRx) {
		if let Some(e) = lock(&self.st).jobs.get_mut(&job) {
			e.open = open;
		}
		if !open {
			frx.clear();
		}
	}

	fn add_manifest_bytes(&self, job: JobId, files: &[FileEntry]) -> Result<(), End> {
		let added = manifest_bytes(files);
		let mut st = lock(&self.st);
		let held = st
			.jobs
			.values()
			.filter(|e| !e.started)
			.fold(0u64, |n, e| n.saturating_add(e.manifest_bytes));
		let max = self.cfg().jobs.pending_manifest_mb.saturating_mul(1 << 20);
		let Some(entry) = st.jobs.get_mut(&job) else {
			return Err(fail("job ended while gathering its manifest"));
		};
		if held.saturating_add(added) > max {
			let own = entry.manifest_bytes.saturating_add(added);
			return Err(manifests_full(&self.cfg().jobs, own).into());
		}
		entry.manifest_bytes = entry.manifest_bytes.saturating_add(added);
		Ok(())
	}

	/// Why no more detached jobs are taken, if so: the ones that ended wait here for an origin that is away, with their
	/// output and results on disk.
	fn held_refusal(&self, st: &State) -> Option<Refusal> {
		let held = |e: &&Entry| e.summary.state == "held" && e.log.as_ref().is_some_and(|l| l.detached());
		let held = st.jobs.values().filter(held).count();
		let cfg = self.cfg();
		let free = || {
			[cfg.workdir(&self.paths), self.paths.spool()]
				.iter()
				.filter_map(|d| disk_free_mb(d))
				.min()
				.unwrap_or(u64::MAX)
		};
		if held >= cfg.jobs.detach_held_jobs as usize {
			Some(Refusal::later(format!(
				"job refused: {held} ended detached jobs wait here for their origin (jobs.detach_held_jobs)"
			)))
		} else if held > 0 && free() < cfg.jobs.detach_min_free_gb.saturating_mul(1 << 10) {
			Some(Refusal::later(format!(
				"job refused: {} MB free, and {held} ended detached jobs wait here for their origin \
				 (jobs.detach_min_free_gb)",
				free()
			)))
		} else {
			None
		}
	}

	/// The part of a [`Record`] that the node knows.
	fn record(&self, job: JobId, slot: &NodeSlot<'_>) -> Record {
		let st = lock(&self.st);
		let mut r = Record::default();
		if let Some(e) = st.jobs.get(&job) {
			(r.command, r.started_ms) = (e.summary.command.clone(), e.summary.started_ms);
		}
		if let NodeSlot::Room(slot) = slot
			&& let Some(h) = st.admitted.get(&slot.id)
		{
			(r.cpus, r.charge) = (h.cpus.clone(), (h.charge.ask.cpus, h.charge.ask.mem_mb));
		}
		r
	}

	/// Give a job whose command may start now to a keeper, which starts it. On an error no keeper has it.
	#[allow(clippy::too_many_arguments)]
	async fn give(
		&self,
		keepers: &Keepers,
		job: JobId,
		log: &Log,
		j: &Job<'_>,
		cg: Option<&os::CgroupKill>,
		limit: &LimitTx,
		owner: impl FnOnce() -> Record,
	) -> Result<View> {
		let dir = self.paths.spool().join(job.to_string());
		let (orders, control) = {
			let l = limit.borrow();
			let jobs = &self.cfg().jobs;
			let control = Control {
				secs: l.secs,
				log_mb: jobs.detach_log_mb,
				grace_s: jobs.detach_grace_s,
				..Default::default()
			};
			(Orders::of(job, j, cg, &l), control)
		};
		// Before the command: a crash from here on finds the frames that went out.
		log.keep_in(keep::FROM)?;
		let owner = Owner::Other(Box::new(owner()));
		match View::start(keepers, &dir, &orders, &owner, control, limit).await {
			Ok(k) => {
				if let Some(e) = lock(&self.st).jobs.get_mut(&job) {
					let (control, scratch) = (k.control(), j.root.with_file_name(format!("{SCRATCH}{job}")));
					e.kept = Some(KeptAt { dir, control, scratch });
				}
				Ok(k)
			}
			Err(e) => {
				log.keep_none();
				Err(e)
			}
		}
	}

	/// The other side of the checkpoint of `job` and what comes from there, and what its saving goes by.
	fn saves(&self, origin: &str, job: JobId) -> (Out, mpsc::Receiver<Saved>, Pace) {
		let (to, rx) = mpsc::channel(checkpoint::QUEUE);
		if let Some(e) = lock(&self.st).jobs.get_mut(&job) {
			e.saves = Some(to);
		}
		let pace = Pace {
			cfg: self.cfg.clone(),
			origin: origin.into(),
			reachable: Some(self.reachable.clone()),
		};
		(Out::Far(self.tx.clone(), origin.into(), job), rx, pace)
	}

	/// Tell the ledger of a job whose command ran.
	fn tell_spent<T>(&self, origin: &str, group: Option<&GroupConfig>, what: What, sink: &Sink, res: &Result<T, End>) {
		let Some((ran, ms)) = sink.ran().and_then(|r| Some((r, r.ms()?))) else {
			return;
		};
		let Some(tell) = lock(&self.spent).clone() else { return };
		let cancelled = matches!(res, Err(End::Stop(Stop::Kill(Kill::Cancel))));
		let failed = !cancelled && (res.is_err() || ran.code != Some(0));
		tell(Spent {
			at_ms: now_ms(),
			ran: true,
			node: origin.into(),
			group: group.map(|g| g.name.clone()),
			session: None,
			command: sc_config::text::one_line(&what.command, 90),
			array: what.array,
			used: Used::one(ms, failed, ran.used.cpu_ms, ran.used.peak_mb, what.gpus),
		});
	}

	fn mark_started(&self, job: JobId) {
		if let Some(entry) = lock(&self.st).jobs.get_mut(&job) {
			entry.started = true;
			entry.manifest_bytes = 0;
		}
	}
}

fn manifest_bytes(files: &[FileEntry]) -> u64 {
	files.iter().fold(0u64, |total, e| {
		total
			.saturating_add(128)
			.saturating_add(e.path.len() as u64)
			.saturating_add(e.hash.len() as u64)
			.saturating_add(e.link.as_ref().map_or(0, |link| link.len() as u64))
	})
}

/// The refusal of a job whose manifest, `own` bytes so far, finds no room among the pending ones: for good when it is
/// too big by itself.
fn manifests_full(jobs: &JobsConfig, own: u64) -> Refusal {
	Refusal {
		why: format!(
			"job refused: jobs.pending_manifest_mb = {} would be exceeded",
			jobs.pending_manifest_mb
		),
		later: own <= jobs.pending_manifest_mb.saturating_mul(1 << 20),
	}
}

fn pending_refusal(st: &State, origin: &str, jobs: &JobsConfig, new_manifest_bytes: u64) -> Option<Refusal> {
	let count = st.jobs.values().filter(|e| !e.started).count() as u64;
	let from_origin = st.jobs.values().filter(|e| !e.started && e.origin == origin).count() as u64;
	if from_origin >= u64::from(jobs.pending_per_origin) {
		return Some(Refusal::later(format!(
			"job refused: jobs.pending_per_origin = {} is full",
			jobs.pending_per_origin
		)));
	}
	if count >= u64::from(jobs.pending_jobs) {
		return Some(Refusal::later(format!(
			"job refused: jobs.pending_jobs = {} is full",
			jobs.pending_jobs
		)));
	}
	let held = st
		.jobs
		.values()
		.filter(|e| !e.started)
		.fold(0u64, |n, e| n.saturating_add(e.manifest_bytes));
	let max = jobs.pending_manifest_mb.saturating_mul(1 << 20);
	(held.saturating_add(new_manifest_bytes) > max).then(|| manifests_full(jobs, new_manifest_bytes))
}

/// Whether a `Submit` of `ts_ms` is refused `ago` after its origin was told that none up to `upto` began here: it was
/// still on its way, and the job may run elsewhere by now. This holds until the `Submit` is too old anyway. Where `upto`
/// is not known (`u64::MAX`), one sent after the answer is taken again after [`NEVER_HOLDS`].
pub(crate) fn too_late(ago: Duration, upto: u64, ts_ms: u64, now_ms: u64) -> bool {
	let said = now_ms.saturating_sub(ago.as_millis() as u64);
	ago.as_millis() < u128::from(SUBMIT_MAX_AGE_MS) && ts_ms <= if ago < NEVER_HOLDS { upto } else { upto.min(said) }
}

/// Whether no command of `origin`'s `job`, which is not here, began under this daemon. If so, none of a `Submit` from
/// `upto` or before does: see [`too_late`].
fn never_began(st: &mut State, origin: &str, job: JobId, upto: u64) -> bool {
	let it = (origin.to_string(), job);
	st.never
		.retain(|_, (said, _)| said.elapsed().as_millis() < u128::from(SUBMIT_MAX_AGE_MS));
	let never = !st.gone.iter().any(|g| g.contains(&it)) && st.never.len() < GONE_MAX;
	if never {
		st.never.insert(it, (Instant::now(), upto));
	}
	never
}

fn reject_submission(tx: FrameTx, origin: String, job: JobId, why: Refusal) {
	tokio::spawn(async move {
		let mut sink = Sink::remote(tx, &origin, job);
		sink.send(why.msg()).await;
	});
}

/// `cfg.jobs` as `admit` reads it.
fn in_mode(cfg: &Config, admit: Admit) -> JobsConfig {
	JobsConfig {
		admit,
		..cfg.jobs.clone()
	}
}

/// The admission inputs in `st` at `now`: the reading's CPUs (else this machine's), and the reading itself unless
/// it is stale.
fn room_of<'a>(jobs: &'a JobsConfig, st: &'a State, charges: &'a [Charge], now: Instant) -> Room<'a> {
	let cpus = st.reading.as_ref().map_or(0, |(r, _)| r.cpus);
	Room {
		jobs,
		cpus: if cpus > 0 { cpus } else { run::ncpus() },
		reading: st
			.reading
			.as_ref()
			.filter(|(_, at)| now.saturating_duration_since(*at) < admit::STALE)
			.map(|(r, _)| r),
		charges,
		now,
	}
}

/// A person is using this machine, by the newest reading.
fn in_use(st: &State) -> bool {
	st.reading.as_ref().is_some_and(|(r, _)| r.in_use)
}

/// `jobs.min_mem_mb` and `jobs.max_load`: no new job while this node is short of memory or busy. A value this OS
/// cannot read refuses nothing.
pub(crate) fn room(cfg: &JobsConfig, mem_avail_mb: Option<u64>, load1: Option<f64>) -> Result<(), String> {
	if let Some(m) = mem_avail_mb
		&& m < cfg.min_mem_mb
	{
		return Err(format!(
			"only {m} MB memory available here (jobs.min_mem_mb = {})",
			cfg.min_mem_mb
		));
	}
	if let Some(l) = load1
		&& cfg.max_load > 0.0
		&& l > f64::from(cfg.max_load)
	{
		return Err(format!("load {l:.2} here is above jobs.max_load = {}", cfg.max_load));
	}
	Ok(())
}

fn parse_needs(needs: &[String]) -> Result<Vec<Requirement>, String> {
	needs
		.iter()
		.map(|s| Requirement::parse(s).map_err(|e| e.to_string()))
		.collect()
}

/// Everything in a spec that becomes a path or a pattern here.
fn validate(spec: &JobSpec) -> Result<(), String> {
	if spec.shell.as_deref().is_none_or(str::is_empty) && spec.argv.is_empty() {
		return Err("nothing to run".into());
	}
	if spec.cpus == Some(0) || spec.gpus == Some(0) {
		return Err("asks for 0 CPUs or GPUs".into());
	}
	if spec.shared && spec.return_changed {
		return Err("a job that shares its workspace brings back no changed files, only its outputs".into());
	}
	if !spec.no_inputs
		&& (spec.workspace.is_empty()
			|| spec.workspace.len() > 128
			|| !spec
				.workspace
				.chars()
				.all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_')
			|| !sc_config::os::safe_part(&spec.workspace))
	{
		return Err("bad workspace key".into());
	}
	if !spec.cwd.is_empty() {
		fsx::check_rel(&spec.cwd).map_err(|e| format!("cwd: {e}"))?;
	}
	let mut seen = HashSet::new();
	for e in &spec.manifest {
		fsx::check_rel(&e.path).map_err(|e| e.to_string())?;
		if let Some(t) = &e.link {
			fsx::check_link(&e.path, t).map_err(|e| e.to_string())?;
		} else if e.hash.len() != 32 {
			return Err(format!("{}: bad hash", e.path));
		}
		if !seen.insert(e.path.as_str()) {
			return Err(format!("{} is listed twice", e.path));
		}
	}
	outputs_globs(&spec.outputs).map_err(|e| e.to_string())?;
	Ok(())
}

/// Free disk at `p` or its nearest existing parent.
fn disk_free_mb(p: &Path) -> Option<u64> {
	let p = p.ancestors().find(|a| a.exists())?;
	Some(sc_config::os::free_disk(p)? >> 20)
}

fn named_lock<K: std::hash::Hash + Eq>(
	map: &mut HashMap<K, Arc<tokio::sync::Mutex<()>>>,
	key: K,
) -> Arc<tokio::sync::Mutex<()>> {
	map.entry(key).or_default().clone()
}

/// Seconds a job's origin may be away.
fn grace_s(jobs: &JobsConfig, detached: bool) -> u64 {
	if detached {
		jobs.detach_grace_s
	} else {
		jobs.orphan_grace_s
	}
}

async fn watch_origin(s: Arc<Shared>, origin: String, detached: bool, kill: KillTx) {
	let mut last = Instant::now();
	loop {
		tokio::time::sleep(POLL).await;
		if (s.reachable)(&origin) {
			last = Instant::now();
		} else if last.elapsed().as_secs() >= grace_s(&s.cfg().jobs, detached) {
			set_kill(&kill, Kill::Orphan);
			return;
		}
	}
}

/// Takes a job off the list at its end, a panic's too, and remembers it when its command `began`.
struct Gone<'a> {
	s: &'a Shared,
	origin: &'a str,
	job: JobId,
	began: bool,
}

impl Drop for Gone<'_> {
	fn drop(&mut self) {
		{
			let mut st = lock(&self.s.st);
			st.jobs.remove(&self.job);
			if self.began {
				if st.gone[0].len() >= GONE_MAX {
					st.gone.swap(0, 1);
					st.gone[0].clear();
				}
				st.gone[0].insert((self.origin.to_string(), self.job));
			}
		}
		self.s.ended.notify_one();
	}
}

async fn job_task(s: Arc<Shared>, job: JobId, origin: String, begin: Begin, group: Option<GroupConfig>, kill: KillTx) {
	let (log, flow) = match lock(&s.st).jobs.get(&job) {
		Some(e) => (e.log.clone(), e.flow.clone()),
		None => return,
	};
	let mut sink = Sink::paced(s.tx.clone(), &origin, job, flow, log.clone());
	let detached = log.as_ref().is_some_and(|l| l.detached());
	let watcher = tokio::spawn(watch_origin(s.clone(), origin.clone(), detached, kill.clone()));
	let asker = Asker {
		origin: &origin,
		group: group.as_ref(),
	};
	let (faults, what) = match &begin {
		Begin::Kept(t) => (t.faults, What::kept(&t.held)),
		Begin::Submitted(spec, _) => (0, What::of(spec)),
	};
	let mut gone = Gone {
		s: &s,
		origin: &origin,
		job,
		began: false,
	};
	let mut saving = None;
	let run = async {
		match begin {
			Begin::Submitted(spec, frx) => run_job(&s, job, asker, spec, *frx, &kill, &mut sink, &mut saving).await,
			Begin::Kept(t) => go_on(&s, job, &origin, *t, &kill, &mut sink, &mut saving).await,
		}
	};
	let res = match sc_config::fault::caught(run).await {
		Ok(r) => r,
		Err(why) => {
			let at = lock(&s.st).jobs.get(&job).and_then(|e| e.kept.clone());
			if let Some(at) = at.filter(|_| faults < FAULTS) {
				watcher.abort();
				if let Some(l) = &log {
					l.close();
				}
				gone.began = true;
				drop((saving, gone, sink));
				return s.follow_again(job, &origin, &at, faults + 1).await;
			}
			Err(End::Stop(Stop::Fail(why)))
		}
	};
	s.tell_spent(&origin, group.as_ref(), what, &sink, &res);
	gone.began = lock(&s.st).jobs.get(&job).is_some_and(|e| e.started);
	// The grace counts from the job's end.
	let ended = tokio::time::Instant::now();
	let grace = || s.cfg.over(ended, |j| grace_s(j, detached));
	let over = grace();
	tokio::pin!(over);
	watcher.abort();
	// Before the last frame, so that whoever hears of the end finds the last copy. Results wait for no link.
	if let Some((saving, _)) = &mut saving {
		match &res {
			Ok(_) => {}
			// Its origin was away for the whole grace already.
			Err(End::Stop(Stop::Kill(Kill::Orphan))) => saving.over(Some(0)),
			Err(_) => saving.over(None),
		}
		tokio::select! {
			() = saving.last(res.is_ok()) => {}
			() = grace() => {}
		}
	}
	let end = match res {
		Ok(hold) => {
			// A job its origin cannot take up again lets go before its answer, as it always did.
			let mut hold = log.is_some().then_some(hold);
			// Past the grace the hold goes, even while `Done` waits to go out: what it waits behind goes with it.
			{
				let done = sink.send(JobMsg::Done);
				tokio::pin!(done);
				tokio::select! {
					biased;
					() = &mut done => {}
					() = &mut over => {
						hold = None;
						done.await;
					}
				}
			}
			if let (Some(log), Some(hold)) = (&log, &mut hold) {
				log.end();
				s.set_state(job, "held");
				let mut k = kill.subscribe();
				let held = acknowledged(&s, &origin, job, log);
				tokio::pin!(held);
				// A detached job waits for its origin for long, and the next job of the workspace never does.
				let mut leaves = log.detached() && hold.scratch.0.is_none();
				let here = (s.reachable)(&origin);
				let (mut from, mut again) = (ended, false);
				loop {
					let leave = s.cfg.over(from, |j| match again {
						true => REPEAT.as_secs(),
						false if here => j.orphan_grace_s,
						false => 0,
					});
					tokio::select! {
						biased;
						_ = run::or_kill(&mut k, &mut held) => break,
						() = &mut over => break,
						() = leave, if leaves => {}
					}
					match hold.leave_workspace(job, log, &mut k).await {
						Ok(()) => leaves = false,
						Err(Stop::Fail(e) | Stop::Lost(e)) => {
							tracing::warn!("job {job:?} keeps its workspace: copying its results: {e}");
							(from, again) = (tokio::time::Instant::now(), true);
						}
						Err(Stop::Kill(_)) => break,
					}
				}
			}
			drop(hold);
			if let Some((saving, _)) = &mut saving {
				tokio::select! {
					() = saving.last(false) => {}
					() = grace() => {}
				}
			}
			None
		}
		// Whether its frames may still matter to the origin, and its last one.
		Err(End::Rejected(why)) => Some((true, why.msg())),
		Err(End::Stop(stop)) => {
			let kept = matches!(stop, Stop::Kill(Kill::Timeout) | Stop::Fail(_) | Stop::Lost(_));
			let (reason, lost) = match stop {
				Stop::Kill(Kill::Orphan) => {
					let grace = grace_s(&s.cfg().jobs, detached);
					let why = format!("origin unreachable for {grace} s, killed");
					tracing::info!("job {job:?} from {origin}: {why}");
					// It arrives once the link is back: an origin that slept has not counted this time itself.
					(why, true)
				}
				// Or the daemon before this one was, and its keeper took longer to end the job.
				Stop::Kill(Kill::Cancel) if s.stops.load(Ordering::SeqCst) || kill.borrow().is_none() => {
					("its daemon was stopped".into(), true)
				}
				Stop::Kill(Kill::Cancel) => ("cancelled".into(), false),
				Stop::Kill(Kill::Timeout) => {
					let limit = lock(&s.st).jobs.get(&job).map_or(0, |e| e.limit.borrow().secs);
					(format!("timed out after {limit} s"), false)
				}
				Stop::Kill(Kill::Overflow) if log.as_ref().is_some_and(|l| l.overflowed()) => (
					format!(
						"job stopped: {origin} acknowledged none of the last {} MiB of this job's frames (its daemon is \
						 gone or does not keep up, or the results pass what this node keeps for a restart of it)",
						run::FRAME_BYTES >> 20
					),
					false,
				),
				Stop::Kill(Kill::Overflow) => (
					format!(
						"job stopped: {origin} sent more than this node holds for one job ({} MiB waiting)",
						run::FRAME_BYTES >> 20
					),
					false,
				),
				Stop::Fail(reason) => (reason, false),
				Stop::Lost(reason) => (reason, true),
			};
			Some((kept, JobMsg::Error { reason, lost }))
		}
	};
	if let Some((kept, msg)) = end {
		// It waits for its origin now and for nothing here: it is none of the jobs before their start.
		s.mark_started(job);
		let until = kept.then_some(over);
		last_frame(&s, &origin, job, &mut sink, log.as_deref(), &kill, until, msg).await;
	}
	let at = lock(&s.st).jobs.get(&job).and_then(|e| e.kept.clone());
	if at.is_some() && !log.as_ref().is_some_and(|l| l.is_released()) {
		s.began(job);
	}
	drop(gone);
	// Whatever way it ended: a replay still waiting to send stops, and lets go of what it took.
	if let Some(l) = &log {
		l.close();
		l.forget();
	}
	drop(saving);
	if let Some(at) = at {
		let _ = fs::remove_dir_all(at.scratch);
	}
	// After the answer went out: the origin does not wait for this.
	let s2 = s.clone();
	let _ = tokio::task::spawn_blocking(move || {
		let max = s2.cfg().jobs.workspace_max_gb.saturating_mul(1 << 30);
		let claim = |p: &Path| {
			let ws = lock(&s2.st).workspaces.entry(p.to_path_buf()).or_default().lock.clone();
			let mut w = ws.try_write_owned().ok()?;
			*w = None;
			Some(w)
		};
		for p in evict(&s2.cfg().workdir(&s2.paths), max, &claim) {
			tracing::info!("removed workspace {} (jobs.workspace_max_gb)", p.display());
		}
		// An entry no job holds (each has its `Arc`) says something only while the folder is in step.
		let used = |w: &Workspace| Arc::strong_count(&w.lock) > 1 || w.lock.try_read().is_ok_and(|v| v.is_some());
		lock(&s2.st).workspaces.retain(|_, w| used(w));
	})
	.await;
}

/// Until the origin acknowledged every frame of an ended job. The origin of a detached one is told its end again now and
/// then: it answers for a job that is over there, since the `Got` of it may be lost.
async fn acknowledged(s: &Shared, origin: &str, job: JobId, log: &Log) {
	let released = log.released();
	tokio::pin!(released);
	while tokio::time::timeout(REPEAT, &mut released).await.is_err() {
		if log.detached() && (s.reachable)(origin) {
			log.repeat_last(&s.tx, origin, job);
		}
	}
}

/// Send `msg`, the last frame of a job that did not end well. Until `until`, if given, the frames before it go first: a
/// detached job waits for its origin to have them all, one that is rejected or not detached until they are out. Then, or
/// at a cancel, the log lets go of them: one that waits for room in the window must not hold this one back.
#[allow(clippy::too_many_arguments)]
async fn last_frame(
	s: &Shared,
	origin: &str,
	job: JobId,
	sink: &mut Sink,
	log: Option<&Log>,
	kill: &KillTx,
	until: Option<impl Future<Output = ()>>,
	msg: JobMsg,
) {
	let Some(log) = log else {
		return sink.send(msg).await;
	};
	if let Some(until) = until {
		let mut k = kill.subscribe();
		let mut out = false;
		let send = async {
			sink.send(msg.clone()).await;
			if log.detached() {
				s.set_state(job, "held");
				if matches!(msg, JobMsg::Rejected { .. }) {
					log.all_out().await;
				} else {
					log.end();
					acknowledged(s, origin, job, log).await;
				}
			}
			out = true;
		};
		tokio::select! {
			biased;
			_ = run::or_stop(&mut k, send) => {}
			() = until => {}
		}
		if out {
			return;
		}
	}
	log.close();
	sink.send(msg).await;
}

/// The record of the paths synced into workspace `ws`: beside it (`<origin>/<key>.manifest.json`, next to the hash
/// cache), where no job running in the workspace can replace it.
fn record_of(ws: &Path) -> PathBuf {
	let key = ws.file_name().unwrap_or_default().to_string_lossy();
	ws.with_file_name(format!("{key}.manifest.json"))
}

/// Remove least recently used workspaces (`<workdir>/<origin>/<key>/`, last used when their manifest record was
/// last written) until the rest fit in `max` bytes. A workspace is removed, with its hash cache and record, only
/// while `claim` holds it, so never one in use. Returns the removed folders.
pub(crate) fn evict<G>(workdir: &Path, max: u64, claim: &dyn Fn(&Path) -> Option<G>) -> Vec<PathBuf> {
	let dirs = |p: &Path| -> Vec<PathBuf> {
		fs::read_dir(p)
			.into_iter()
			.flatten()
			.flatten()
			.filter(|e| e.file_type().is_ok_and(|t| t.is_dir()) && !e.file_name().to_string_lossy().starts_with('.'))
			.map(|e| e.path())
			.collect()
	};
	let mut all: Vec<(std::time::SystemTime, u64, PathBuf)> = dirs(workdir)
		.iter()
		.flat_map(|o| dirs(o))
		.map(|ws| {
			let used = fs::symlink_metadata(record_of(&ws))
				.or_else(|_| fs::symlink_metadata(&ws))
				.and_then(|m| m.modified())
				.unwrap_or(std::time::UNIX_EPOCH);
			(used, du(&ws), ws)
		})
		.collect();
	let mut total: u64 = all.iter().map(|(_, size, _)| size).sum();
	all.sort();
	let mut removed = Vec::new();
	for (_, size, ws) in all {
		if total <= max {
			break;
		}
		let Some(_held) = claim(&ws) else { continue };
		if fs::remove_dir_all(&ws).is_ok() {
			if let (Some(parent), Some(key)) = (ws.parent(), ws.file_name()) {
				let _ = fs::remove_file(parent.join(format!("{}.hashes.jsonl", key.to_string_lossy())));
			}
			let _ = fs::remove_file(record_of(&ws));
			total = total.saturating_sub(size);
			removed.push(ws);
		}
	}
	removed
}

/// Bytes in the files under `p`, links not followed.
fn du(p: &Path) -> u64 {
	fs::read_dir(p)
		.into_iter()
		.flatten()
		.flatten()
		.map(|e| match e.metadata() {
			Ok(m) if m.is_dir() => du(&e.path()),
			Ok(m) => m.len(),
			Err(_) => 0,
		})
		.sum()
}

/// The refusal for a job of group `g` while the group runs its `max_jobs` here.
fn group_full(g: &GroupConfig) -> String {
	format!(
		"group {} already runs its limit of {} jobs on this node (its max_jobs)",
		g.name, g.max_jobs
	)
}

/// The node's own limit `own`, lowered by a group's `limit` (0: no lower limit).
fn lowered<T: Ord + Default>(own: T, limit: T) -> T {
	if limit == T::default() { own } else { own.min(limit) }
}

/// Gives a group's `max_jobs` slot back when the job ends.
struct GroupSlot<'a>(&'a Shared, String);

impl Drop for GroupSlot<'_> {
	fn drop(&mut self) {
		let mut st = lock(&self.0.st);
		if let Some(n) = st.groups.get_mut(&self.1) {
			*n = n.saturating_sub(1);
			if *n == 0 {
				st.groups.remove(&self.1);
			}
		}
		drop(st);
		self.0.group_free.notify_waiters();
	}
}

/// A slot of slots mode. It goes with its job while more jobs run than `jobs.max_jobs` now allows.
struct Permit<'a>(&'a Shared, Option<OwnedSemaphorePermit>);

impl Drop for Permit<'_> {
	fn drop(&mut self) {
		let mut cap = lock(&self.0.slots_max);
		if let Some(p) = self.1.take().filter(|_| cap.1 > 0) {
			cap.1 -= 1;
			p.forget();
		}
	}
}

/// A job's hold on this node: a slot (slots mode) or admitted room (load mode).
enum NodeSlot<'a> {
	Slot(#[allow(dead_code)] Permit<'a>),
	Room(RoomSlot<'a>),
}

/// A job's place among those waiting for room (load mode), given up when it is admitted, times out or is cancelled.
struct Turn<'a>(&'a Shared, u64);

impl Drop for Turn<'_> {
	fn drop(&mut self) {
		lock(&self.0.st).queue.retain(|(t, _, _)| *t != self.1);
		// The next in line looks at once.
		self.0.room_free.notify_waiters();
	}
}

/// A job's admitted room (load mode): its charge and its CPUs go back when the job ends.
struct RoomSlot<'a> {
	s: &'a Shared,
	id: u64,
	/// Its CPUs as a `taskset` list, and how many.
	list: String,
	width: u32,
}

impl RoomSlot<'_> {
	/// Its command starts now: the warm-up counts from here.
	fn started(&self) {
		let now = self.s.now();
		if let Some(h) = lock(&self.s.st).admitted.get_mut(&self.id) {
			h.charge.started = Some(now);
		}
	}
}

impl Drop for RoomSlot<'_> {
	fn drop(&mut self) {
		let mut st = lock(&self.s.st);
		if let Some(h) = st.admitted.remove(&self.id) {
			for i in h.cpus {
				if let Some(p) = st.pins.get_mut(i) {
					*p = p.saturating_sub(1);
				}
			}
		}
		drop(st);
		self.s.room_free.notify_waiters();
	}
}

/// Gives the CPU slot back when the job ends.
struct CpuSlot<'a>(&'a Shared, usize);

impl Drop for CpuSlot<'_> {
	fn drop(&mut self) {
		if let Some(b) = lock(&self.0.st).cpu_slots.get_mut(self.1) {
			*b = false;
		}
	}
}

/// Removes a scratch folder when the job ends. One of a job with a keeper outlives a fault and a stop of this daemon:
/// it goes at the end of [`job_task`].
struct Scratch(Option<PathBuf>, Option<Arc<Log>>);

/// What a finished job keeps while its origin may still take it up: its slots (a detached job gave them back when its
/// command ended), its workspace and scratch folder (the results are read again from there). Its exclusive locks are
/// gone. It waits only for `Got`, the grace, a kill
/// and its own log's order (held by a replay only while it sends), so the rank order of `acquire_slot` holds. Fields
/// drop in order: the results first (no replay reads them after the workspace lock), the CPU slot before the node
/// slot (a job admitted in that instant finds its CPUs free).
struct Hold<'a> {
	_results: Option<crate::resume::Results>,
	/// A detached job lets go of it while it waits on.
	ws: Option<WsHold>,
	scratch: Scratch,
	root: PathBuf,
	_slots: Option<SlotsHeld<'a>>,
}

/// What brings a job's checkpoint to its origin, until [`job_task`] sent the job's last frame; then the folder goes.
type LastCopy = Option<(Saving, Scratch)>;

type SlotsHeld<'a> = (Option<CpuSlot<'a>>, NodeSlot<'a>, Option<GroupSlot<'a>>);

impl Drop for Scratch {
	fn drop(&mut self) {
		if let Some(p) = &self.0
			&& !self.1.as_ref().is_some_and(|l| l.stays())
		{
			let _ = fs::remove_dir_all(p);
		}
	}
}

/// Admission and lock inputs for one job: whether it skips load-mode CPU room (`own`) and which exclusive locks it
/// takes (`locks`) are kept separate so sandboxed jobs still serialize on runners and GPUs without bypassing room.
struct SlotNeed<'a> {
	cpus: Option<u32>,
	group: Option<&'a GroupConfig>,
	load: bool,
	own: bool,
	locks: &'a Want,
}

/// Try to take all of `want` without waiting. Drops what it has if something is busy, and says what.
fn try_exclusive(s: &Shared, want: &Want) -> Result<Guards, String> {
	let mutexes: Vec<(&str, Arc<tokio::sync::Mutex<()>>)> = {
		let mut st = lock(&s.st);
		want.ids
			.iter()
			.map(|id| (id.as_str(), named_lock(&mut st.exclusive, id.clone())))
			.collect()
	};
	let mut held = Vec::with_capacity(mutexes.len());
	for (id, m) in mutexes {
		match m.try_lock_owned() {
			Ok(g) => held.push(g),
			Err(_) => return Err(format!("{id} is busy")),
		}
	}
	let gpus = match &want.gpus {
		Some(g) => Some(
			s.gpus
				.take(g)
				.ok_or_else(|| s.gpus.busy(g).unwrap_or_else(|| g.busy()))?,
		),
		None => None,
	};
	Ok(Guards { _ids: held, gpus })
}

/// Wait for all of `want`: its exclusive locks in canonical order, then its GPUs in one step.
async fn lock_exclusive(s: &Shared, want: &Want) -> Guards {
	let mutexes: Vec<Arc<tokio::sync::Mutex<()>>> = {
		let mut st = lock(&s.st);
		want.ids
			.iter()
			.map(|id| named_lock(&mut st.exclusive, id.clone()))
			.collect()
	};
	let mut held = Vec::with_capacity(mutexes.len());
	for m in mutexes {
		held.push(m.lock_owned().await);
	}
	let gpus = match &want.gpus {
		Some(g) => Some(s.gpus.wait(g).await),
		None => None,
	};
	Guards { _ids: held, gpus }
}

/// Acquire a job's group slot, the exclusive locks in `need.locks` and its node slot.
///
/// Every job, sandboxed or not, with or without `queue_s`, takes its locks in one rank order and never waits for a
/// lock of a lower rank than one it holds, so no wait can form a cycle, also across a `jobs.admit` reload:
///   1. `GroupSlot` (group `max_jobs`)
///   2. the `slots` permit (slots mode only)
///   3. `exclusive[id]`, sorted: every matching `exclusive = true` capability, and in load mode the runner; then the
///      GPUs, all in one step. Load mode takes them here (`need.locks`); slots mode in `run_job`, once it holds its
///      permit.
///   4. `RoomSlot` (load mode only)
///   5. the workspace folder's gate (a sharing job only), then its lock (in `run_job`)
///
/// In load mode a job waiting on an exclusive lock holds no `RoomSlot` (neither `max_jobs` nor memory) and its
/// run-time timer has not started; without `queue_s` a busy lock refuses at once. In slots mode such a job holds its
/// slot and its time limit runs, so a full node refuses the next job; other runners and GPUs take jobs side by side.
async fn acquire_slot<'a>(
	s: &'a Shared,
	job: JobId,
	spec: &JobSpec,
	need: SlotNeed<'_>,
	kill: &mut KillRx,
	sink: &mut Sink,
) -> Result<(Option<GroupSlot<'a>>, Guards, NodeSlot<'a>), End> {
	let group = need.group;
	let width = || s.width(need.cpus, group);
	// `None`: the group is full; `Some(None)`: the job has no group.
	let gs: Option<Option<GroupSlot<'a>>> = match group {
		Some(g) => s.take_group_slot(g).map(Some),
		None => Some(None),
	};
	let mut why = None;
	if gs.is_some() {
		match try_exclusive(s, need.locks) {
			Ok(ex) => match s.try_node_slot(need.load, width(), spec.mem_mb, need.own) {
				Ok(n) => return Ok((gs.flatten(), ex, n)),
				Err(w) => {
					drop(ex);
					why = Some(w);
				}
			},
			Err(w) => why = Some(w),
		}
	}
	let Some(q) = spec.queue_s else {
		let why = match (group, &gs) {
			(Some(g), None) => group_full(g),
			_ => why.unwrap_or_else(|| "no free slot".into()),
		};
		return Err(Refusal::later(why).into());
	};
	let ahead = s.waiting.fetch_add(1, Ordering::SeqCst);
	s.set_state(job, "queued");
	sink.send(JobMsg::Queued { ahead }).await;
	let wait = async {
		let gs = match (gs, group) {
			(Some(gs), _) => gs,
			(None, Some(g)) => Some(group_slot(s, g).await),
			(None, None) => None,
		};
		let ex = lock_exclusive(s, need.locks).await;
		s.node_slot(&need, spec.mem_mb).await.map(|n| (gs, ex, n))
	};
	let r = s.queued(kill, tokio::time::timeout(Duration::from_secs(q), wait)).await;
	s.waiting.fetch_sub(1, Ordering::SeqCst);
	match r? {
		Ok(x) => x,
		Err(_) => Err(End::Rejected(Refusal::later(
			if let Some(g) = group.filter(|g| s.group_full(g)) {
				format!("{} within {q} s", group_full(g))
			} else if let Some(busy) = s.busy_lock(need.locks) {
				format!("{busy} (waited {q} s)")
			} else if need.load {
				match s.room_for(width(), spec.mem_mb, need.own) {
					Err(why) => format!("{why} (waited {q} s)"),
					Ok(()) => format!("no room within {q} s"),
				}
			} else {
				format!("no free slot within {q} s")
			},
		))),
	}
}

/// Wait for one of `g`'s `max_jobs` slots.
async fn group_slot<'a>(s: &'a Shared, g: &GroupConfig) -> GroupSlot<'a> {
	loop {
		// Made before the check: `notify_waiters` wakes every future made before it, polled or not.
		let freed = s.group_free.notified();
		if let Some(gs) = s.take_group_slot(g) {
			return gs;
		}
		freed.await;
	}
}

/// Who asked for a job: its origin, and the origin's group as this node sees it.
struct Asker<'a> {
	origin: &'a str,
	group: Option<&'a GroupConfig>,
}

#[allow(clippy::too_many_arguments)]
async fn run_job<'a>(
	s: &'a Arc<Shared>,
	job: JobId,
	asker: Asker<'_>,
	spec: Arc<JobSpec>,
	mut frx: FrameRx,
	kill_tx: &KillTx,
	sink: &mut Sink,
	saving: &mut LastCopy,
) -> Result<Hold<'a>, End> {
	let (origin, group) = (asker.origin, asker.group);
	let mut kill = kill_tx.subscribe();
	let spec = gather(s, job, spec, &mut frx, &mut kill).await?;
	s.take_frames(job, false, &mut frx);
	let caps = lock(&s.caps).clone();
	s.check(origin, &spec, caps.as_deref(), group)?;
	let needs = parse_needs(&spec.needs).map_err(Refusal::from)?;
	let cfg = s.cfg();
	let runner = runner_for(&cfg, &needs);
	let path_env = s.path();
	let mode = sandbox::mode(
		&cfg,
		&path_env,
		caps.as_deref(),
		spec.sandbox || group.is_some_and(|g| g.sandbox),
		runner,
	)
	.map_err(Refusal::from)?;
	let load = s.load();
	let sandboxed = !matches!(mode, Mode::Plain);
	let own = load && !sandboxed && s.own(caps.as_deref(), &needs, &spec);
	let locks = s.want(caps.as_deref(), &needs, spec.gpus, group, load)?;
	let nothing = Want::default();
	let (group_slot, mut exclusive_guards, node_slot) = acquire_slot(
		s,
		job,
		&spec,
		SlotNeed {
			cpus: spec.cpus,
			group,
			load,
			own,
			locks: if load { &locks } else { &nothing },
		},
		&mut kill,
		sink,
	)
	.await?;
	// It may have waited for long: the job starts with what holds now.
	let now = s.cfg();
	let (cpu_slot, cpus, n) = match &node_slot {
		NodeSlot::Slot(_) => {
			let slot = {
				let mut st = lock(&s.st);
				let i = st.cpu_slots.iter().position(|b| !b).unwrap_or(st.cpu_slots.len());
				if i == st.cpu_slots.len() {
					st.cpu_slots.push(false);
				}
				st.cpu_slots[i] = true;
				i
			};
			// A narrower job takes the first CPUs of the slot's usual set, a wider one the next ones too.
			// shortcut: after a change of jobs.cpus_per_job it may share CPUs with jobs of the old width until they end.
			let n = s.width(spec.cpus, group);
			let cpus = run::cpu_list(slot as u32 * now.cpus_per_job(run::ncpus()), n);
			(Some(CpuSlot(s, slot)), cpus, n)
		}
		NodeSlot::Room(r) => (None, r.list.clone(), r.width),
	};
	let (limit, boxed_s) = {
		let mut st = lock(&s.st);
		let Some(e) = st.jobs.get_mut(&job) else {
			return Err(fail("job ended before its start"));
		};
		// A new limit may be as long as the node allows, and a container never outlives its own.
		let most = lowered(now.jobs.max_runtime_s, e.group_s);
		e.boxed_s = matches!(mode, Mode::Sandbox(_)).then_some(most);
		let secs = e.time_limit(&now);
		e.limit = run::limit(secs);
		(e.limit.clone(), most)
	};
	let mut timer = AbortOnDrop(run::kill_after(kill_tx, &limit));
	// Slots mode: wait for exclusive capabilities with the slot held and the time limit running.
	if !load {
		exclusive_guards = s.queued(&mut kill, lock_exclusive(s, &locks)).await?;
	}
	s.set_state(job, "syncing");
	// Before the inputs: a refusal counts only until then.
	let way = spec.together.as_ref();
	let way = way.map(|t| together::open(s.ways.get(), t, 0)).transpose()?;

	let base = now.workdir(&s.paths).join(origin);
	let (root, scratch) = if spec.no_inputs {
		let dir = base.join(format!("{SCRATCH}{job}"));
		(dir.clone(), Scratch(Some(dir), sink.log().cloned()))
	} else {
		(base.join(&spec.workspace), Scratch(None, None))
	};
	// Locked before it is made, so eviction never removes a folder a job is about to use.
	let ws_lock = lock(&s.st).workspaces.entry(root.clone()).or_default().clone();
	// A runner syncs the folder on to a place of its own, which two jobs would change under each other.
	let digest = (spec.shared && !spec.no_inputs && runner.is_none())
		.then(|| manifest_digest(&spec.manifest))
		.transpose()?;
	let gate = match digest {
		Some(_) => Some(s.queued(&mut kill, ws_lock.gate.clone().lock_owned()).await?),
		None => None,
	};
	let hash_file = base.join(format!("{}.hashes.jsonl", spec.workspace));
	let mut known = None;
	if digest.is_some() {
		let r = s.queued(&mut kill, ws_lock.lock.clone().read_owned()).await?;
		if *r == digest {
			let (spec, root, file) = (spec.clone(), root.clone(), hash_file.clone());
			known = reading(&mut kill, move || {
				let mut hashes = HashCache::load(&file);
				in_step(&spec.manifest, &root, &mut hashes).then_some((hashes, r))
			})
			.await?;
		}
	}
	let (mut hashes, ws) = match known {
		Some((hashes, r)) => (hashes, WsGuard::Shared(r)),
		None => {
			let mut w = s.queued(&mut kill, ws_lock.lock.clone().write_owned()).await?;
			*w = None;
			(HashCache::memory(), WsGuard::Alone(w))
		}
	};
	let mut ws: WsHold = Arc::new(ws);
	fsx::private_dir(&root)
		.and_then(|()| fsx::private_dir(&base))
		.and_then(|()| fsx::private_dir(&now.workdir(&s.paths)))
		.map_err(|e| fail(format!("creating the workspace: {e}")))?;
	if let WsGuard::Shared(_) = *ws {
		// Used now: eviction goes by this record's age.
		let record = fs::File::options().write(true).open(record_of(&root));
		if let Err(e) = record.and_then(|f| f.set_modified(std::time::SystemTime::now())) {
			tracing::debug!("marking a shared workspace as used: {e}");
		}
		let cached_files = spec.manifest.len() as u64;
		sink.send(JobMsg::Accepted { cached_files }).await;
		if let Some(l) = sink.log() {
			l.inputs_in();
		}
	} else if !spec.no_inputs {
		s.take_frames(job, true, &mut frx);
		let taken = Taken::new(spec.window, s.tx.clone(), origin, job, 0);
		hashes = sync_in(job, &spec, (&root, hash_file, &ws), &mut frx, taken, &mut kill, sink).await?;
		s.take_frames(job, false, &mut frx);
		if let Some(l) = sink.log() {
			l.inputs_in();
		}
	} else {
		sink.send(JobMsg::Accepted { cached_files: 0 }).await;
	}
	if digest.is_some() {
		ws = share(ws, digest);
	}
	drop(gate);

	// A keeper's job leaves the folder to the next daemon.
	let folder = spec.checkpoint.map(|_| Folder::of(&base, job));
	let guard = Scratch(folder.clone(), sink.log().cloned());
	let mut saves = None;
	if let Some(held) = spec.checkpoint {
		let (out, mut rx, pace) = s.saves(origin, job);
		let max = now.jobs.checkpoint_max_mb;
		let got = checkpoint::begin(&base, (job, held), &out, &mut rx, max);
		saves = Some((or_kill(&mut kill, got).await?.map_err(lost)?, out, rx, pace));
	}
	let mut env = if matches!(mode, Mode::Runner) {
		BTreeMap::new()
	} else {
		spec.env.clone()
	};
	if let (Some(t), Some(way)) = (&spec.together, &way) {
		// Its time limit is for the command, not for the other machines.
		timer.0.abort();
		let hosts = muster(s, job, t, &mut kill, sink).await?;
		env = way.env(t, &hosts, env);
		limit.send_modify(|l| *l = run::Limit::fresh(l.secs));
		timer = AbortOnDrop(run::kill_after(kill_tx, &limit));
	}
	s.mark_started(job);
	s.set_state(job, "running");
	let cwd = if spec.no_inputs { "" } else { spec.cwd.as_str() };
	let mut env = exclusive_guards.env(env);
	let folder = folder.map(|f| Folder::now(&f));
	checkpoint::env(&mut env, folder.as_deref());
	let sb = match &mode {
		Mode::Sandbox(b) => Some(
			Sandbox::new(b.clone(), &now.sandbox, &root, job)
				.with_dir(folder)
				.with_node(&now.name)
				.with_state_dir(&s.paths.state_dir)
				.with_timeout(boxed_s),
		),
		_ => None,
	};
	let j = Job {
		launch: Launch {
			path_env: &path_env,
			nice: now.jobs.nice,
			cpus: Some(cpus),
			jobs: n,
			mem_mb: spec
				.mem_mb
				.filter(|m| *m > 0 && now.jobs.enforce_mem && runner.is_none()),
			env: &env,
			sandbox: sb.as_ref(),
			shell: now.jobs.shell,
		},
		root: &root,
		cwd,
		argv: &spec.argv,
		shell: spec.shell.as_deref(),
		name: slug(origin, &spec.workspace, job),
		runner,
	};
	let in_use = match runner {
		Some(c) => Some(or_kill(&mut kill, s.use_runner(&c.id)).await?),
		None => None,
	};
	if let NodeSlot::Room(r) = &node_slot {
		r.started();
	}
	let cg = lock(&s.cgroup_kill).clone();
	limit.send_modify(run::Limit::began);
	let log = sink.log().filter(|l| l.detached()).cloned();
	// Podman's containers are not the keeper's children.
	let keepers = s.keepers.get().filter(|_| sb.as_ref().is_none_or(Sandbox::uses_mark));
	let mut kept = None;
	if let Some((keepers, log)) = keepers.zip(log.as_ref()) {
		let owner = || Record {
			origin: origin.into(),
			spec: JobSpec {
				argv: Vec::new(),
				shell: None,
				env: BTreeMap::new(),
				..(*spec).clone()
			},
			root: root.clone(),
			digest,
			locks: locks.ids.clone(),
			gpus: exclusive_guards.gpus(),
			runner: runner.map(|c| c.id.clone()),
			cpu_slot: cpu_slot.as_ref().map(|c| c.1),
			boxed_s: matches!(mode, Mode::Sandbox(_)).then_some(boxed_s),
			way: way.as_ref().zip(spec.together.as_ref()).map(|(w, t)| w.at(t)),
			..s.record(job, &node_slot)
		};
		kept = match s.give(keepers, job, log, &j, cg.as_ref(), &limit, owner).await {
			Ok(k) => Some(k),
			Err(e) => {
				tracing::warn!("job {job:?} ends with this daemon: {e:#}");
				None
			}
		};
	}
	*saving = saves.map(|(f, out, rx, pace)| (Saving::start(f, out, rx, pace), guard));
	let r = match &mut kept {
		Some(k) => {
			// The keeper has the time limit.
			timer.0.abort();
			follow(s, job, origin, k, sink, &mut kill).await
		}
		None => {
			if spec.detached {
				s.began(job);
			}
			run::execute_with(&j, sink, &mut kill, cg.as_ref()).await.map(|_| ())
		}
	};
	drop((in_use, way));
	drop(exclusive_guards);
	let mut slots = Some((cpu_slot, node_slot, group_slot));
	// Its origin may be away for long: only the workspace waits for it, not the next job.
	if log.is_some() {
		slots = None;
		s.ended.notify_one();
	}
	if let Some((saving, _)) = saving {
		saving.over(r.as_ref().ok().and_then(|()| sink.ran()?.code));
	}
	r?;
	// The limit is for the command: its results come back however long that takes, and one that fired after the
	// command ended (its output drain, a sandbox's cleanup, `Exited` waiting to go out) stops nothing.
	// Ended before the clear, so it sets nothing after it.
	timer.0.abort();
	let _ = (&mut timer.0).await;
	drop(timer);
	kill_tx.send_if_modified(|k| {
		let late = *k == Some(Kill::Timeout);
		if late {
			*k = None;
		}
		late
	});

	let folder = (root, scratch, ws, hashes);
	bring_back(s, job, (origin, group), &spec, folder, slots, &mut kill, sink).await
}

/// Tell the origin that this member of a job on several machines is ready, until it says that all are: their addresses.
async fn muster(s: &Shared, job: JobId, t: &Together, kill: &mut KillRx, sink: &mut Sink) -> Result<Vec<String>, End> {
	s.set_state(job, "ready");
	let mut go = match lock(&s.st).jobs.get(&job) {
		Some(e) => e.go.subscribe(),
		None => return Err(fail("job ended before its start")),
	};
	let host = together::host();
	let all = async {
		loop {
			sink.send(JobMsg::Ready { host: host.clone() }).await;
			if let Ok(Ok(h)) = tokio::time::timeout(together::SAY_AGAIN, go.wait_for(Option::is_some)).await {
				return h.clone().unwrap_or_default();
			}
		}
	};
	let most = Duration::from_secs(t.gather_s) + together::MARGIN;
	match or_kill(kill, tokio::time::timeout(most, all)).await? {
		Ok(hosts) => Ok(hosts),
		// A silent origin does not hold this machine.
		Err(_) => Err(lost(format!(
			"no word within {} s that all machines are ready",
			most.as_secs()
		))),
	}
}

/// Send what a job's keeper says, until the job is over.
async fn follow(
	s: &Shared,
	job: JobId,
	origin: &str,
	kept: &mut View,
	sink: &mut Sink,
	kill: &mut KillRx,
) -> Result<(), Stop> {
	let Some(log) = sink.log().cloned() else { return Ok(()) };
	loop {
		sc_config::fault::inject("follow");
		// The output is on disk: what the origin does not take waits there, until the command ended.
		while log.crowded() && !kept.over() && run::or_kill(kill, tokio::time::sleep(POLL)).await.is_ok() {}
		match kept.next(kill).await {
			Ok(new) => {
				for (said, pos) in new {
					if let keep::Said::Msg(m) = &said {
						sink.saw(m);
					}
					log.tape(said, pos);
				}
				log.go(&s.tx, origin, job);
			}
			Err(how) => return how,
		}
	}
}

/// [`run_job`] for a job that a daemon before this one gave to a keeper: to its end, or only until its origin has it.
async fn go_on<'a>(
	s: &'a Arc<Shared>,
	job: JobId,
	origin: &str,
	t: TakenOver,
	kill_tx: &KillTx,
	sink: &mut Sink,
	saving: &mut LastCopy,
) -> Result<Hold<'a>, End> {
	let TakenOver {
		held: h,
		mut kept,
		left,
		claim,
		aside,
		..
	} = t;
	let (spec, root) = (Arc::new(h.spec), h.root);
	let own = if spec.no_inputs { Some(root.clone()) } else { None };
	let folder = root.parent().filter(|_| spec.checkpoint.is_some());
	let folder = folder.map(|base| Folder::of(base, job));
	// Gone when its last copy is with the origin.
	*saving = folder.filter(|f| Folder::now(f).is_dir()).map(|f| {
		let (out, rx, pace) = s.saves(origin, job);
		let guard = Scratch(Some(f.clone()), sink.log().cloned());
		(Saving::start(Folder::again(f), out, rx, pace), guard)
	});
	if let Some((saving, _)) = saving.as_ref().filter(|_| left.end.is_some() || claim.ws.is_none()) {
		saving.over(None);
	}
	match left.end {
		Some(JobMsg::Error { reason, lost: true }) => return Err(lost(reason)),
		Some(JobMsg::Error { reason, .. }) => return Err(fail(reason)),
		Some(_) => {
			let at = if left.moved { aside.clone() } else { root.clone() };
			let results = sink.log().filter(|_| !spec.keep_remote).map(|l| l.results_from(&at));
			return Ok(Hold {
				_results: results,
				ws: claim.ws,
				scratch: Scratch(own.or(left.moved.then_some(aside)), sink.log().cloned()),
				root,
				_slots: None,
			});
		}
		None => {}
	}
	// A folder that another job has, which cannot be, or that is gone.
	let Some(ws) = claim.ws else {
		return Err(lost("its workspace is not free after a restart of this node's daemon"));
	};
	let scratch = Scratch(own, sink.log().cloned());
	let mut kill = kill_tx.subscribe();
	let slots = claim.node.map(|n| match n {
		NodeClaim::Slot(p, i) => (i.map(|i| CpuSlot(s, i)), NodeSlot::Slot(Permit(s, p))),
		NodeClaim::Room(id) => (
			None,
			NodeSlot::Room(RoomSlot {
				s,
				id,
				list: String::new(),
				width: 0,
			}),
		),
	});
	let way = h.way.as_ref().and_then(|w| w.again(s.ways.get()));
	let r = follow(s, job, origin, &mut kept, sink, &mut kill).await;
	drop((claim.runner, claim.guards, slots, way));
	s.ended.notify_one();
	if let Some((saving, _)) = saving {
		saving.over(r.as_ref().ok().and_then(|()| sink.ran()?.code));
	}
	r?;
	let hashes = match spec.no_inputs {
		true => HashCache::memory(),
		false => HashCache::load(&root.with_file_name(format!("{}.hashes.jsonl", spec.workspace))),
	};
	bring_back(
		s,
		job,
		(origin, None),
		&spec,
		(root, scratch, ws, hashes),
		None,
		&mut kill,
		sink,
	)
	.await
}

/// Send the results of a job whose command ended, or keep them here.
#[allow(clippy::too_many_arguments)]
async fn bring_back<'a>(
	s: &'a Arc<Shared>,
	job: JobId,
	(origin, group): (&str, Option<&GroupConfig>),
	spec: &Arc<JobSpec>,
	(root, scratch, ws, mut hashes): (PathBuf, Scratch, WsHold, HashCache),
	slots: Option<SlotsHeld<'a>>,
	kill: &mut KillRx,
	sink: &mut Sink,
) -> Result<Hold<'a>, End> {
	s.set_state(job, "returning");
	let files = {
		let (spec, root, ws) = (spec.clone(), root.clone(), ws.clone());
		reading(kill, move || {
			let _ws = ws;
			let files = collect(&spec, &root, &mut hashes)?;
			// Only a cache: a full disk must not cost a finished job its results.
			if let Err(e) = hashes.save(&root) {
				tracing::warn!("job {job:?}: the hash cache was not written: {e:#}");
			}
			anyhow::Ok(files)
		})
		.await?
		.map_err(|e| fail(format!("collecting results: {e:#}")))?
	};
	// Dropped before `ws` on every way out: results are read again only under the workspace lock, processes dead.
	let results = if spec.keep_remote && sink.log().is_some_and(|l| l.kept_results()) {
		None
	} else if spec.keep_remote {
		let (s, origin, group) = (s.clone(), origin.to_string(), group.cloned());
		let (root, scratch, ws) = (root.clone(), spec.no_inputs, ws.clone());
		let entry = blocking(kill, move |stop| {
			let _ws = ws;
			keep(&s, (&origin, group.as_ref()), job, (&root, &files, scratch), stop)
		})
		.await?
		.map_err(|e| fail(format!("keeping: {e:#}")))?;
		or_kill(kill, sink.send(JobMsg::Kept { entry })).await?;
		None
	} else {
		let results = sink.log().map(|l| l.results_from(&root));
		if let Err(e) = send_artefacts(sink, &root, spec, &files, kill).await {
			if let (End::Stop(Stop::Fail(_) | Stop::Lost(_)), Some(r)) = (&e, results) {
				r.fail();
			}
			return Err(e);
		}
		if sink.log().is_some_and(|l| l.differs()) {
			if let Some(r) = results {
				r.fail();
			}
			return Err(lost("its results changed while this node's daemon restarted"));
		}
		results
	};
	Ok(Hold {
		_results: results,
		ws: Some(ws),
		scratch,
		root,
		_slots: slots,
	})
}

impl Hold<'_> {
	/// Let go of the workspace: copy the results that the origin does not have into a folder of the job beside it, where
	/// a replay reads them from then on.
	async fn leave_workspace(&mut self, job: JobId, log: &Arc<Log>, kill: &mut KillRx) -> Result<(), Stop> {
		let dir = self.root.with_file_name(format!("{SCRATCH}{job}"));
		let aside = Scratch(Some(dir.clone()), Some(log.clone()));
		let (log, root) = (log.clone(), self.root.clone());
		self.scratch = blocking(kill, move |stop| {
			fsx::private_dir(&dir)?;
			for p in log.result_files() {
				if stop.load(Ordering::Relaxed) {
					bail!("stopped")
				}
				let mut from = match fsx::open_in(&root, &p) {
					Ok(f) => f,
					// Another job that shares the folder removed it: a replay says so.
					Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
					Err(e) => return Err(e).with_context(|| p.clone()),
				};
				let to = fsx::prepare(&dir, &p)?;
				std::io::copy(&mut from, &mut fs::File::create(to)?).with_context(|| p.clone())?;
			}
			log.results_moved(&dir);
			Ok(aside)
		})
		.await?
		.map_err(|e| Stop::Fail(format!("{e:#}")))?;
		self.ws = None;
		Ok(())
	}
}

/// What tells two manifests apart.
fn manifest_digest(files: &[FileEntry]) -> Result<[u8; 32], End> {
	sc_proto::codec::to_cbor(&files)
		.map(|b| Sha256::digest(b).into())
		.map_err(fail)
}

/// Whether every file of `manifest` is in `root` as the last sync left it.
fn in_step(manifest: &[FileEntry], root: &Path, hashes: &mut HashCache) -> bool {
	manifest.iter().all(|e| {
		// Jobs that run in it already may swap its folders.
		if fsx::check_rel(&e.path).is_err() {
			return false;
		}
		if let Some(t) = &e.link {
			return !os::SYMLINKS || fsx::target_in(root, &e.path).is_ok_and(|x| x.as_os_str() == t.as_str());
		}
		let Ok((mut f, m)) = fsx::open_in(root, &e.path).and_then(|f| f.metadata().map(|m| (f, m))) else {
			return false;
		};
		m.len() == e.size
			&& (!os::MODES || os::mode_of(&m) & 0o777 == e.mode & 0o777)
			&& hashes
				.hash_with(&os::join_rel(root, &e.path), &m, || fsx::hash_open(&mut f))
				.is_ok_and(|h| h[..] == e.hash[..])
	})
}

struct AbortOnDrop(tokio::task::JoinHandle<()>);

impl Drop for AbortOnDrop {
	fn drop(&mut self) {
		self.0.abort();
	}
}

/// The whole spec: a manifest too big for its `Submit` follows in `ManifestPart`s, checked only once complete.
async fn gather(
	s: &Shared,
	job: JobId,
	spec: Arc<JobSpec>,
	frx: &mut FrameRx,
	kill: &mut KillRx,
) -> Result<Arc<JobSpec>, End> {
	if spec.manifest_parts == 0 {
		return Ok(spec);
	}
	if spec.manifest_parts > MAX_LIST_PARTS {
		return Err(Refusal::from(format!("{} manifest parts are too many", spec.manifest_parts)).into());
	}
	// No size check per part: the frame bounds each one, and a `Submit` in one frame carries more than a sender's part.
	let mut full = (*spec).clone();
	while full.manifest_parts > 0 {
		match or_kill(kill, tokio::time::timeout(PARTS_WAIT, frx.recv())).await? {
			Ok(Some(JobMsg::ManifestPart { files })) => {
				s.add_manifest_bytes(job, &files)?;
				full.manifest.extend(files);
				full.manifest_parts -= 1;
			}
			// The parts are the old daemon's frames: no new one sends them again.
			Ok(Some(JobMsg::Resume { .. })) => {
				return Err(fail(
					"the origin's daemon restarted while it sent this job's manifest: run the job again",
				));
			}
			Ok(Some(other)) => tracing::debug!("ignoring {} for job {job:?}", crate::job_msg_name(&other)),
			Ok(None) => return Err(lost("the job's frames stopped")),
			Err(_) => return Err(Refusal::later("the rest of the manifest never arrived").into()),
		}
	}
	Ok(Arc::new(full))
}

/// What the workspace has and lacks of a manifest.
struct Inputs {
	hashes: HashCache,
	need: Vec<FileEntry>,
	cached: u64,
	/// Links left out: this OS makes none.
	no_links: u64,
}

/// Bring the workspace `root` in line with the spec's manifest, as far as its own files go: delete what left it, keep
/// what matches, name the rest.
fn plan_sync(spec: &JobSpec, root: &Path, cache: &Path, stop: &AtomicBool) -> Result<Inputs, End> {
	let mut hashes = HashCache::load(cache);
	let record = record_of(root);
	// Older versions kept the record inside the workspace, where a job can swap it for a link: it is read (never
	// through a link) only until the record beside the workspace exists, and removed (a link itself, not its target).
	let legacy = root.join(MANIFEST_FILE);
	let read = |p: &Path| -> Option<Vec<String>> {
		let mut b = Vec::new();
		std::io::Read::read_to_end(&mut fsx::open_nofollow(p).ok()?, &mut b).ok()?;
		serde_json::from_slice(&b).ok()
	};
	let old = read(&record).or_else(|| read(&legacy)).unwrap_or_default();
	let _ = fs::remove_file(&legacy);
	let new: HashSet<&str> = spec.manifest.iter().map(|e| e.path.as_str()).collect();
	for p in old.iter().filter(|p| !new.contains(p.as_str())) {
		if let Some(abs) = fsx::existing(root, p)
			&& fs::symlink_metadata(&abs).is_ok_and(|m| !m.is_dir())
		{
			let _ = fs::remove_file(&abs);
		}
	}
	let mut need: Vec<FileEntry> = Vec::new();
	let (mut cached, mut no_links) = (0, 0);
	for e in &spec.manifest {
		if stop.load(Ordering::Relaxed) {
			return Err(Kill::Cancel.into());
		}
		let abs = fsx::prepare(root, &e.path).map_err(fail)?;
		let mut meta = fs::symlink_metadata(&abs).ok();
		// A folder whose files all went, and that is a file or a link now.
		if meta.as_ref().is_some_and(fs::Metadata::is_dir) {
			fsx::remove_empty(&abs);
			meta = fs::symlink_metadata(&abs).ok();
		}
		if e.link.is_some() && !os::SYMLINKS {
			no_links += 1;
			continue;
		}
		if let Some(t) = &e.link {
			if meta.as_ref().is_some_and(|m| m.is_symlink())
				&& fs::read_link(&abs).ok().is_some_and(|x| x.as_os_str() == t.as_str())
			{
				cached += 1;
				continue;
			}
			if meta.is_some_and(|m| m.is_dir()) {
				return Err(fail(format!("{}: a folder is in the way", e.path)));
			}
			let _ = fs::remove_file(&abs);
			os::symlink(t, &abs).map_err(|err| fail(format!("{}: {err}", e.path)))?;
			continue;
		}
		match meta {
			Some(m) if m.is_file() && m.len() == e.size && hashes.hash(&abs, &m).is_ok_and(|h| h[..] == e.hash[..]) => {
				cached += 1;
				if os::MODES && os::mode_of(&m) & 0o777 != e.mode & 0o777 {
					let _ = sc_config::set_mode(&abs, e.mode & 0o777);
				}
			}
			_ => need.push(e.clone()),
		}
	}
	let paths: Vec<&str> = spec.manifest.iter().map(|e| e.path.as_str()).collect();
	let mut tmp =
		tempfile::NamedTempFile::new_in(record.parent().ok_or_else(|| fail("no workspace folder"))?).map_err(fail)?;
	std::io::Write::write_all(&mut tmp, &serde_json::to_vec(&paths).map_err(fail)?).map_err(fail)?;
	tmp.persist(&record).map_err(fail)?;
	Ok(Inputs {
		hashes,
		need,
		cached,
		no_links,
	})
}

/// [`plan_sync`] for the workspace held by `ws`, then ask for the files it lacks and take them. Returns its hash cache.
async fn sync_in(
	job: JobId,
	spec: &Arc<JobSpec>,
	(root, cache, ws): (&Path, PathBuf, &WsHold),
	frx: &mut FrameRx,
	mut taken: Taken,
	kill: &mut KillRx,
	sink: &mut Sink,
) -> Result<HashCache, End> {
	let Inputs {
		hashes,
		need,
		cached,
		no_links,
	} = {
		let (spec, root, ws) = (spec.clone(), root.to_path_buf(), ws.clone());
		blocking(kill, move |stop| {
			let _ws = ws;
			plan_sync(&spec, &root, &cache, stop)
		})
		.await??
	};
	sink.send(JobMsg::Accepted { cached_files: cached }).await;
	if no_links > 0 {
		let note = format!(
			"shared-compute: {no_links} symlinks skipped: {} makes none\n",
			std::env::consts::OS
		);
		sink.send(JobMsg::Output {
			stream: sc_proto::Stream::Stderr,
			data: note.into_bytes(),
		})
		.await;
	}

	let mut inc = Incoming::default();
	let mut batches: Vec<Vec<String>> = Vec::new();
	let mut bytes = BATCH_BYTES;
	for e in need {
		if bytes + e.path.len() > BATCH_BYTES {
			batches.push(Vec::new());
			bytes = 0;
		}
		bytes += e.path.len() + 8;
		if let Some(b) = batches.last_mut() {
			b.push(e.path.clone());
		}
		inc.expect(e);
	}
	let rounds = batches.len();
	let mut first_need = None;
	for paths in batches {
		sink.send(JobMsg::Need { paths }).await;
		first_need = first_need.or_else(|| sink.log().map(|l| l.last()));
	}
	let (mut done, mut some) = (0, false);
	while done < rounds {
		let next = tokio::select! {
			m = frx.recv_seq() => m.ok_or_else(|| lost("the job's frames stopped"))?,
			_ = tokio::time::sleep(POLL) => {
				taken.nothing_came();
				continue;
			}
			k = run::killed(kill) => return Err(k.into()),
		};
		let (mut seq, mut w) = (next.0, weight(&next.1));
		match next.1 {
			m @ JobMsg::Blob { .. } => {
				some = true;
				let mut blobs = vec![m];
				while w < WRITE_BYTES
					&& let Some((s, m)) = frx.next_blob()
				{
					(seq, w) = (s, w + weight(&m));
					blobs.push(m);
				}
				let (root, ws) = (root.to_path_buf(), ws.clone());
				inc = blocking(kill, move |stop| {
					let _ws = ws;
					write_inputs(&mut inc, &root, blobs, stop).map(|()| inc)
				})
				.await??;
			}
			JobMsg::InputsDone => (done, some) = (done + 1, true),
			// Before any input the new daemon answers the `Need` sent again. After some it would send them twice, and
			// a `Need` it says it took is not sent again: both nodes would wait.
			JobMsg::Resume { after } if some || first_need.is_some_and(|n| after >= n) => {
				return Err(fail(
					"the origin's daemon restarted while it sent this job's files: run the job again",
				));
			}
			other => tracing::debug!("ignoring {} for job {job:?}", crate::job_msg_name(&other)),
		}
		taken.took(seq, w);
	}
	if inc.pending() > 0 {
		return Err(lost(format!("{} files never arrived", inc.pending())));
	}
	Ok(hashes)
}

/// Write the chunks of `blobs` under `root`, in order, each file in place once it is whole.
fn write_inputs(inc: &mut Incoming, root: &Path, blobs: Vec<JobMsg>, stop: &AtomicBool) -> Result<(), End> {
	for b in blobs {
		let JobMsg::Blob {
			path,
			offset,
			data,
			last,
		} = b
		else {
			continue;
		};
		if stop.load(Ordering::Relaxed) {
			return Err(Kill::Cancel.into());
		}
		if data.len() > BLOB_CHUNK {
			return Err(fail(format!("{path}: chunk too large")));
		}
		let arrived = inc.blob(root, &path, offset, &data, last).map_err(|e| {
			if e.is::<crate::Lost>() {
				lost(e)
			} else {
				fail(format!("{e:#}"))
			}
		})?;
		if let Some(a) = arrived {
			a.place().map_err(|e| fail(format!("{e:#}")))?;
		}
	}
	Ok(())
}

/// What goes back after the run (DESIGN.md, Artefacts and No inputs).
fn collect(spec: &JobSpec, root: &Path, hashes: &mut HashCache) -> Result<Vec<FileEntry>> {
	if spec.no_inputs && spec.outputs.is_empty() {
		// Asked for nothing back (`agent`, `--no-return`): kept results still hold everything.
		if !spec.return_changed && !spec.keep_remote {
			return Ok(Vec::new());
		}
		return crate::manifest::walk(root, false, &|_| true, hashes);
	}
	let mut out: BTreeMap<String, FileEntry> = BTreeMap::new();
	let before: HashMap<&str, &FileEntry> = spec.manifest.iter().map(|e| (e.path.as_str(), e)).collect();
	// Without modes here, a file the origin sent keeps the mode it came with (an executable stays one).
	let mode_kept = |mut e: FileEntry| {
		if let Some(b) = before.get(e.path.as_str()).filter(|_| !os::MODES) {
			e.mode = b.mode;
		}
		e
	};
	if spec.return_changed && !spec.no_inputs {
		for e in crate::manifest::walk(root, true, &|_| true, hashes)?
			.into_iter()
			.map(mode_kept)
		{
			let same = before
				.get(e.path.as_str())
				.is_some_and(|b| b.hash == e.hash && b.link == e.link && b.mode == e.mode);
			if !same {
				out.insert(e.path.clone(), e);
			}
		}
	}
	if !spec.outputs.is_empty() {
		let globs = outputs_globs(&spec.outputs)?;
		for e in crate::manifest::walk(root, false, &|p| globs.is_match(p), hashes)?
			.into_iter()
			.map(mode_kept)
		{
			out.insert(e.path.clone(), e);
		}
	}
	Ok(out.into_values().filter(|e| fsx::check_rel(&e.path).is_ok()).collect())
}

/// Send the results; a kill (a cancel, the orphan kill, the 64 MiB a log keeps, a stop) stops them, the time limit
/// never: it ends with the command. What the origin refuses by the rules is only named.
async fn send_artefacts(
	sink: &mut Sink,
	root: &Path,
	spec: &JobSpec,
	files: &[FileEntry],
	kill: &mut KillRx,
) -> Result<(), End> {
	let (rules, known) = (KeptRules::of(spec), spec.manifest.iter().map(|e| e.path.as_str()));
	let (globs, known) = (rules.globs().map_err(fail)?, known.collect::<HashSet<_>>());
	// Windows refuses more of a job without inputs, and the origin may be another system.
	let goes = |e: &FileEntry| {
		let asked = globs.is_match(&e.path);
		cfg!(windows) && spec.no_inputs || returned(&e.path, false, asked, known.contains(&*e.path), &rules).is_ok()
	};
	let mut start = 0;
	while start < files.len() {
		if let Some(k) = *kill.borrow() {
			return Err(k.into());
		}
		let mut end = start;
		let mut bytes = 0;
		while end < files.len() && (end == start || bytes + files[end].path.len() + 80 <= BATCH_BYTES) {
			bytes += files[end].path.len() + 80;
			end += 1;
		}
		let batch = &files[start..end];
		or_kill(kill, sink.send(JobMsg::Artefacts { files: batch.to_vec() })).await?;
		for e in batch.iter().filter(|e| e.link.is_none() && goes(e)) {
			or_kill(kill, run::send_file(sink, root, &e.path, e.size))
				.await?
				.map_err(|err| fail(format!("{}: {err}", e.path)))?;
		}
		start = end;
	}
	Ok(())
}

/// Whether kept results of `bytes` in `entries` files fit what this node holds for others in `dir`, as a stash offer
/// would, counting results others are `keeping` now: a group's node within `stash.max_gb` (0 holds nothing for
/// groups) and its group's `stash_max_gb`, another node within `stash.max_gb` when set; every origin within
/// `files.max_files` entries, leaving `stash.min_free_gb` and a twentieth of the inodes free.
pub(crate) fn kept_room(
	cfg: &Config,
	dir: &Path,
	group: Option<&GroupConfig>,
	(bytes, entries): (u64, u64),
	keeping: &[Keeping],
) -> Result<()> {
	const GB: u64 = 1 << 30;
	let st = &cfg.stash;
	if entries > cfg.files.max_files {
		bail!(
			"{entries} entries are over the {} entry limit (files.max_files) for results kept on {}",
			cfg.files.max_files,
			cfg.name
		);
	}
	// Sizes from each item's `meta.json`, the way the stash counts them.
	let held = |keep: &dyn Fn(Option<&str>) -> bool| -> u64 {
		let mut sum = keeping
			.iter()
			.filter(|k| keep(k.1.as_deref()))
			.fold(bytes, |s, k| s.saturating_add(k.2));
		for origin in fs::read_dir(dir).into_iter().flatten().flatten() {
			for item in fs::read_dir(origin.path()).into_iter().flatten().flatten() {
				if let Ok(b) = fs::read(item.path().join("meta.json"))
					&& let Ok(v) = serde_json::from_slice::<serde_json::Value>(&b)
					&& keep(v["group"].as_str())
				{
					sum = sum.saturating_add(v["entry"]["size"].as_u64().unwrap_or(0));
				}
			}
		}
		sum
	};
	if let Some(g) = group {
		if st.max_gb == 0 {
			bail!(
				"{} keeps no results for group {}: its stash.max_gb is 0",
				cfg.name,
				g.name
			);
		}
		if g.stash_max_gb > 0 && held(&|x| x == Some(g.name.as_str())) > g.stash_max_gb.saturating_mul(GB) {
			bail!(
				"no room: {} holds at most {} GB for group {} (its stash_max_gb)",
				cfg.name,
				g.stash_max_gb,
				g.name
			);
		}
	}
	if (group.is_some() || st.max_gb > 0) && held(&|_| true) > st.max_gb.saturating_mul(GB) {
		bail!("no room: {} holds at most {} GB for others", cfg.name, st.max_gb);
	}
	let vfs = os::disk_space(dir).unwrap_or_default();
	let writing = keeping.iter().fold(bytes, |s, k| s.saturating_add(k.2));
	if vfs.free.saturating_sub(writing) < st.min_free_gb.saturating_mul(GB) {
		bail!("not enough free disk: {} keeps {} GB free", cfg.name, st.min_free_gb);
	}
	// Empty files cost no space but an inode each.
	if vfs.inodes > 0 && vfs.inodes_free.saturating_sub(entries) < vfs.inodes / 20 {
		bail!("not enough free inodes on {}", cfg.name);
	}
	Ok(())
}

/// Gives back the room [`keep`] took for kept results once their `meta.json` is written, or they failed.
struct Kept<'a>(&'a Mutex<Vec<Keeping>>, String);

impl Drop for Kept<'_> {
	fn drop(&mut self) {
		lock(self.0).retain(|k| k.0 != self.1);
	}
}

/// Turn the artefacts into a stashed item held here for the origin (layout shared with sc-stash), recorded under its
/// group so it counts against that group's `stash_max_gb`. `scratch`: `root` goes with the job, so its files move.
fn keep(
	s: &Shared,
	(origin, group): (&str, Option<&GroupConfig>),
	job: JobId,
	(root, files, scratch): (&Path, &[FileEntry], bool),
	stop: &AtomicBool,
) -> Result<StashEntry> {
	let dir = if s.cfg().stash.dir.is_empty() {
		s.paths.stash_dir()
	} else {
		sc_config::expand_home(&s.cfg().stash.dir)
	};
	fsx::private_dir(&dir)?;
	let (id, bytes) = (MsgId::random().to_string(), files.iter().map(|e| e.size).sum());
	// Checked and taken in one step, so jobs that finish together never share the same room.
	let _room = {
		let mut k = lock(&s.keeping);
		kept_room(&s.cfg(), &dir, group, (bytes, files.len() as u64), &k)?;
		k.push((id.clone(), group.map(|g| g.name.clone()), bytes));
		Kept(&s.keeping, id.clone())
	};
	// Under a name the stash clears at start until it is whole, and removed on any error before that.
	let (item, partial) = (
		dir.join(origin).join(&id),
		dir.join(origin).join(format!(".partial-{id}")),
	);
	let mut unfinished = Scratch(Some(partial.clone()), None);
	let fdir = partial.join("files");
	for d in [&fdir, &partial, &dir.join(origin), &dir] {
		fsx::private_dir(d)?;
	}
	for e in files {
		if stop.load(Ordering::Relaxed) {
			bail!("stopped")
		}
		let dst = fsx::prepare(&fdir, &e.path)?;
		let src = root.join(&e.path);
		if let Some(t) = &e.link {
			os::symlink(t, &dst)?;
		} else if !(scratch && fs::rename(&src, &dst).is_ok()) {
			let copied = fsx::open_in(root, &e.path).and_then(|mut f| {
				std::io::copy(&mut f, &mut fs::File::create(&dst)?)?;
				fs::set_permissions(&dst, f.metadata()?.permissions())
			});
			copied.with_context(|| format!("copying {}", e.path))?;
		}
	}
	let name = match files {
		[one] => one.path.rsplit('/').next().unwrap_or(&one.path).to_string(),
		_ => format!("job-{}", job.short()),
	};
	let entry = StashEntry {
		id,
		name,
		source: Vec::new(),
		holder: s.cfg().name.clone(),
		size: files.iter().map(|e| e.size).sum(),
		files: files.len() as u64,
		created_ms: now_ms(),
		local_removed: false,
		state: "stored".into(),
		kept: true,
	};
	let mut meta = serde_json::json!({ "entry": entry, "files": files });
	if let Some(g) = group {
		meta["group"] = g.name.as_str().into();
	}
	fs::write(partial.join("meta.json"), serde_json::to_vec_pretty(&meta)?)?;
	// Past this the item stays, and no frame would name it.
	if stop.load(Ordering::Relaxed) {
		bail!("stopped")
	}
	fs::rename(&partial, &item)?;
	unfinished.0 = None;
	Ok(entry)
}

/// Remove the scratch folders under `workdir` of jobs that a daemon before this one left when it was killed: no
/// job of this one runs yet, and `workspace_max_gb` does not count them.
fn clear_scratch(workdir: &Path, but: &[JobId]) {
	let dirs = |d: &Path| fs::read_dir(d).into_iter().flatten().flatten();
	for e in dirs(workdir).flat_map(|o| dirs(&o.path())) {
		let name = e.file_name().to_string_lossy().into_owned();
		if let Some(job) = name
			.strip_prefix(SCRATCH)
			.or_else(|| name.strip_prefix(checkpoint::FOLDER))
			&& !but.iter().any(|j| j.to_string() == job)
		{
			let _ = fs::remove_dir_all(e.path());
		}
	}
}

/// Remove the output of detached jobs that no keeper has: a folder each, or a file of an older version. One whose
/// keeper starts just now stays: [`Executor::take_over`] finds it.
fn clear_spool(dir: &Path, but: &[JobId]) {
	for e in fs::read_dir(dir).into_iter().flatten().flatten() {
		let name = e.file_name().to_string_lossy().into_owned();
		if [keep::DAEMON, past::FILE].contains(&&*name) || but.iter().any(|j| j.to_string() == name) {
			continue;
		}
		if !e.path().is_dir() {
			let _ = fs::remove_file(e.path());
		} else if keep::unbegun(&e.path()) {
			let _ = fs::remove_dir_all(e.path());
		}
	}
}
