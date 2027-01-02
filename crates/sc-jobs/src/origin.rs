//! The origin: jobs this node asked for, wherever they run.

use crate::checkpoint::{self, Copies, Folder, Out, Pace, Saving};
use crate::executor::{FAULTS, GpusHeld, Guards, LocalLocks, Owner, Refusal, RunnerInUse, WRITE_BYTES};
use crate::fsx::{self, HashCache, Incoming};
use crate::given_up::GivenUp;
use crate::keep::{self, Control, Orders, Said, View};
use crate::known::{self, Bounds, Claim, Follower, Kept, Known, Places, Tape};
use crate::live::Live;
use crate::place::{place_with, runner_for};
use crate::resume::{self, Record};
use crate::run::{
	self, Flow, FrameQ, FrameRx, Job, Kill, KillRx, KillTx, Launch, LimitTx, Sink, Stop, Taken, set_kill, to_event,
	weight,
};
use crate::sandbox::{self, Mode, Sandbox};
use crate::together::{self, Gather, Way, WayAt};
use crate::{FrameTx, Lost, Reachable, lock, outputs_globs, slug, workspace_key};
use anyhow::{Context, Result, anyhow, bail};
use sc_config::os;
use sc_config::{CapabilityConfig, Config, Paths};
use sc_proto::api::{CachedResult, Candidate, JobEvent, JobSummary, NodeStatus, RunRequest};
use sc_proto::codec::to_cbor;
use sc_proto::{
	BLOB_CHUNK, Capability, FEATURE_JOB_ADJUST, FEATURE_JOB_WINDOW, FRAME_ROOM, FileEntry, JobFrame, JobId, JobMsg,
	JobSpec, MAX_LIST_PARTS, MsgId, NodeInfo, Requirement, Saved, Sent, StashEntry, now_ms, split_list,
};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs;
use std::hash::{Hash, Hasher};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};
use tokio::sync::{mpsc, watch};

/// How long the origin waits for a woken node to come online.
pub const WAKE_WAIT: Duration = Duration::from_secs(180);
const POLL: Duration = Duration::from_millis(250);
/// A job the origin may take up again acknowledges its frames at most this often, or after this much output.
const GOT_EVERY: Duration = Duration::from_secs(1);
const GOT_BYTES: usize = 4 << 20;
/// `shown` of a job whose reader does not report what it wrote out: what was passed on counts.
const UNREPORTED: u32 = u32::MAX;
const MB: f64 = 1024.0 * 1024.0;
const MAX_BAD_NEEDS: usize = 3;
/// A gap asked for and not filled this long is asked for again: the `Resume` or what it brought went on a link that
/// dropped.
const REASK: Duration = Duration::from_secs(5);
/// How long an `Error` may still answer a question asked before the one that names the `Submit`.
const DOUBT: Duration = Duration::from_secs(5);
/// How long a `Submit` may take to reach an executor that restarted meanwhile: custody sends it again until then.
const SUBMIT_WAIT: Duration = Duration::from_secs(30);
/// How long [`Origin::adjust`] waits for the executor's answer.
const ADJUST_WAIT: Duration = Duration::from_secs(5);

/// Which nodes a person is using now, asked once for each placement (the daemon answers from their presence).
pub type InUse = Arc<dyn Fn() -> HashSet<String> + Send + Sync>;

/// Jobs this node asked for.
pub struct Origin {
	s: Arc<Shared>,
}

struct Shared {
	cfg: Live,
	paths: Paths,
	tx: FrameTx,
	reachable: Reachable,
	jobs: Mutex<HashMap<JobId, Entry>>,
	synced: Mutex<HashSet<(String, String)>>,
	kept: Mutex<HashMap<JobId, (StashEntry, KeptRules)>>,
	in_use: Mutex<Option<InUse>>,
	/// The executor's exclusive locks, which a job run here takes too (until set, none).
	locks: Mutex<Option<LocalLocks>>,
	/// The daemon stops for a `Restart`: jobs with a record are left for the next one.
	handover: AtomicBool,
	/// The daemon stops: detached jobs with a record are left for the next one.
	stopping: AtomicBool,
	/// Jobs that failed here while the daemon stops and keep their record.
	left_behind: Mutex<HashSet<JobId>>,
	/// Jobs that took their end while their executor holds them, until their client has it.
	ends: Mutex<HashMap<JobId, Ended>>,
	given_up: Arc<GivenUp>,
	copies: Arc<Copies>,
	known: Arc<Known>,
	/// The folders of jobs that a keeper runs here, until their end is written down.
	here: Mutex<HashMap<JobId, PathBuf>>,
	/// Jobs run here go through their own cgroup where it is delegated (as the executor's do).
	cgroup_kill: Mutex<Option<os::CgroupKill>>,
}

/// A job that took its end: its executor, its last frame, and whether it is detached.
struct Ended {
	node: String,
	seq: u32,
	detached: bool,
}

struct Entry {
	executor: String,
	/// The run of the executor's daemon it went to (`NodeInfo.instance`); `None` when an older node, or one whose
	/// `NodeInfo` had not come yet, did not say.
	instance: Option<u64>,
	/// The `Submit` of a detached job, for a question about it.
	sent: Option<Sent>,
	/// What the executor said of a job that it does not have, before it was asked whether the job ever began there.
	doubt: Option<(JobMsg, Instant)>,
	/// What is under way to the executor.
	flow: Arc<Flow>,
	frames: Option<FrameQ>,
	kill: KillTx,
	summary: JobSummary,
	root: PathBuf,
	/// The executor's next frame (`seq`) for a job with a record; 0: frames are taken as they come.
	next: u32,
	/// When a `Resume` for the frames after `next - 1` went out.
	asked: Option<Instant>,
	/// A frame of the job came from the executor: it got the `Submit`.
	heard: bool,
	/// When another run of the executor's daemon than `instance` showed.
	moved: Option<Instant>,
	/// The `Error` of a detached job that came before frames lost on the way, which its executor still holds.
	late: Option<(u32, JobMsg)>,
	/// A record of it is on disk: a new daemon can take it up.
	resumable: bool,
	/// The last `Output` its reader wrote out ([`UNREPORTED`] until the reader reports).
	shown: Arc<AtomicU32>,
	/// How long its node may be silent ([`Origin::wait_for`]); `None`: as the config says.
	wait: Option<Duration>,
	/// What it asks for its time limit.
	timeout_s: Option<u64>,
	/// The time limit while it runs here.
	limit: LimitTx,
	/// Its executor reads `Adjust`, and the last `Adjusted` of it.
	adjusts: bool,
	adjusted: watch::Sender<u64>,
	/// Taken up from a record, waiting for a client.
	waiting: Option<Waiting>,
}

/// A job taken up from a record, until a client attaches.
struct Waiting {
	rec: Record,
	acked: u32,
	frx: FrameRx,
	/// It runs here, under a keeper: this daemon's view of it, and what it holds.
	here: Option<Box<HereView>>,
}

/// The bool: it has a checkpoint.
type HereView = (View, (Guards, Option<RunnerInUse>), bool, Option<Way>);

/// What a later daemon needs of a detached job that a keeper runs here, in place.
#[derive(Default, Serialize, Deserialize)]
#[serde(default)]
pub(crate) struct Here {
	root: PathBuf,
	command: String,
	started_ms: u64,
	locks: Vec<String>,
	gpus: GpusHeld,
	runner: Option<String>,
	/// Its port of rank 0.
	way: Option<WayAt>,
	checkpoint: bool,
}

impl Entry {
	fn new(kill: KillTx, summary: JobSummary, root: PathBuf) -> Self {
		Self {
			executor: String::new(),
			instance: None,
			sent: None,
			doubt: None,
			flow: Flow::new(false),
			frames: None,
			kill,
			summary,
			root,
			next: 0,
			asked: None,
			heard: false,
			moved: None,
			late: None,
			resumable: false,
			shown: Arc::new(AtomicU32::new(UNREPORTED)),
			wait: None,
			timeout_s: None,
			limit: run::limit(0),
			adjusts: false,
			adjusted: watch::channel(0).0,
			waiting: None,
		}
	}
}

/// What the origin acknowledges of a job it may take up again (DESIGN.md, Jobs, Restarts).
struct Acks {
	paths: Paths,
	job: JobId,
	/// The last frame handled.
	taken: u32,
	/// The last `Output` passed on.
	passed: u32,
	/// The job's first `Exited`, `Artefacts`, `Kept` or `Done`: never acknowledged before the end.
	end: Option<u32>,
	/// The last `Got`, when, and output taken since.
	sent: u32,
	at: Instant,
	bytes: usize,
	shown: Arc<AtomicU32>,
	/// Taken up by a new daemon: results already in place count as brought back.
	again: bool,
}

impl Acks {
	fn new(paths: &Paths, job: JobId, acked: u32, shown: Arc<AtomicU32>, again: bool) -> Self {
		Self {
			paths: paths.clone(),
			job,
			taken: acked,
			passed: 0,
			end: None,
			sent: acked,
			at: Instant::now(),
			bytes: 0,
			shown,
			again,
		}
	}

	fn take(&mut self, seq: u32, m: &JobMsg) {
		if seq == 0 {
			return;
		}
		self.taken = seq;
		match m {
			JobMsg::Output { data, .. } => {
				self.passed = seq;
				self.bytes += data.len();
			}
			JobMsg::Exited { .. } | JobMsg::Artefacts { .. } | JobMsg::Kept { .. } | JobMsg::Done => {
				self.end.get_or_insert(seq);
			}
			_ => {}
		}
	}

	/// A `Got` due now, written down first, so a new daemon never skips what this one did not pass on.
	fn due(&mut self) -> Option<u32> {
		let shown = self.shown.load(Ordering::Relaxed);
		let p = if shown < self.passed { shown } else { self.taken };
		let p = self.end.map_or(p, |e| p.min(e - 1));
		if p <= self.sent || (self.at.elapsed() < GOT_EVERY && self.bytes < GOT_BYTES) {
			return None;
		}
		if let Err(e) = resume::acked(&self.paths, self.job, p) {
			tracing::warn!("job {}: cannot write what it acknowledged: {e:#}", self.job.short());
			return None;
		}
		(self.sent, self.at, self.bytes) = (p, Instant::now(), 0);
		Some(p)
	}
}

/// No node takes the job now: a later try may find one.
#[derive(Debug)]
pub struct NotNow {
	/// Each node, and why not.
	pub why: String,
	/// Waiting may help. False: the nodes chosen for it refused it for good, and no other is only full now.
	pub later: bool,
}

impl std::fmt::Display for NotNow {
	fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
		f.write_str(&self.why)
	}
}

impl std::error::Error for NotNow {}

/// The job ended while its executor took its inputs: its command never began, as far as the frames say that this run of
/// [`Origin::run`] or [`Origin::attach`] got.
#[derive(Debug)]
pub struct Unstarted {
	/// How it ended.
	pub why: String,
	/// An input was not sent, so another run may succeed.
	pub lost: bool,
}

impl std::fmt::Display for Unstarted {
	fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
		f.write_str(&self.why)
	}
}

impl std::error::Error for Unstarted {}

/// The manifest of one folder, built once for many jobs (an array) instead of once for each.
#[derive(Default)]
pub struct Files(tokio::sync::Mutex<Option<Listed>>);

/// When a manifest was built, and its entries.
type Listed = (Instant, Arc<Vec<FileEntry>>);

impl Files {
	async fn of(&self, root: &Path, cache: PathBuf) -> Result<Arc<Vec<FileEntry>>> {
		let mut held = self.0.lock().await;
		if let Some((_, files)) = &*held {
			return Ok(files.clone());
		}
		let files = Arc::new(listed(root.to_path_buf(), cache).await?);
		*held = Some((Instant::now(), files.clone()));
		Ok(files)
	}

	/// The folder changed: the next job builds the manifest again, unless one did since `since`.
	pub async fn forget(&self, since: Instant) {
		let mut held = self.0.lock().await;
		if held.as_ref().is_some_and(|(at, _)| *at < since) {
			*held = None;
		}
	}
}

async fn listed(root: PathBuf, cache: PathBuf) -> Result<Vec<FileEntry>> {
	tokio::task::spawn_blocking(move || crate::manifest::build(&root, &cache)).await?
}

/// What the keeper of detached jobs adds to a run ([`Origin::run_with`]).
#[derive(Default)]
pub struct Extra<'a> {
	/// The manifest, which other jobs of the same folder use too.
	pub files: Option<&'a Files>,
	/// Writes down that the job goes to this node now, and whether a record of it is kept. On an error it does not go.
	pub mark: Option<&'a Mark<'a>>,
	/// The job is one of several that start together, with its rank.
	pub together: Option<Member>,
}

/// The barrier of a job on several machines, and the rank of one of them.
pub type Member = (Arc<Gather>, u32);

/// See [`Extra::mark`].
pub type Mark<'a> = dyn Fn(&str, bool) -> Result<()> + Send + Sync + 'a;

/// How long the cancel of a member of a job on several machines waits for the first word of its node.
const HEAR: Duration = Duration::from_secs(5);

enum Outcome {
	Done,
	Rejected(Refusal),
}

/// Whether a refusal of an older node, which does not say so, passes with time, by its text.
fn passes(why: &str) -> bool {
	const NOW: [&str; 14] = [
		"no free slot",
		"no room",
		" is busy",
		"above jobs.max_load",
		"the most jobs.max_jobs allows",
		"already runs its limit",
		" MB available",
		" MB free",
		" is full",
		"would be exceeded",
		"stale submit",
		"never arrived",
		"takes no new jobs",
		"stopping",
	];
	NOW.iter().any(|n| why.contains(n))
}

/// What `prepare` found for a run.
struct Plan {
	root: PathBuf,
	cwd_abs: PathBuf,
	cwd: String,
	manifest: Vec<FileEntry>,
	total: u64,
	ws: String,
	cands: Vec<Candidate>,
	/// Nodes that still have a run of this job that was given up.
	ending: Vec<NodeStatus>,
	tape: Option<Arc<Tape>>,
}

/// What one run needs everywhere.
struct Ctx<'a> {
	job: JobId,
	root: PathBuf,
	cwd_abs: PathBuf,
	events: &'a mpsc::Sender<JobEvent>,
	/// This node's capabilities (its sandboxes among them), from its own entry in the node list.
	caps: Vec<Capability>,
	/// Where the results are written down for another job (DESIGN.md, Jobs, Known results).
	tape: Option<Arc<Tape>>,
	together: Option<Member>,
}

pub(super) fn requested_files<'a>(
	paths: &[String],
	by_path: &HashMap<&str, &'a FileEntry>,
	sent: &mut HashSet<String>,
	bad_needs: &mut usize,
) -> std::result::Result<Option<Vec<&'a FileEntry>>, String> {
	if let Some(path) = paths.iter().find(|path| !by_path.contains_key(path.as_str())) {
		*bad_needs += 1;
		return if *bad_needs >= MAX_BAD_NEEDS {
			Err(format!(
				"job stopped: requested paths outside the manifest {} times (last: {})",
				MAX_BAD_NEEDS,
				path.escape_debug()
			))
		} else {
			Ok(None)
		};
	}
	for path in paths {
		if !sent.insert(path.clone()) {
			return Err(format!("asked for {} twice: job stopped", path.escape_debug()));
		}
	}
	Ok(paths
		.iter()
		.filter_map(|path| by_path.get(path.as_str()).copied())
		.filter(|entry| entry.link.is_none())
		.collect::<Vec<_>>()
		.into())
}

impl Origin {
	/// One per daemon.
	pub fn new(cfg: Arc<Config>, paths: Paths, tx: impl Into<FrameTx>, reachable: Reachable) -> Self {
		let (tx, cfg) = (tx.into(), Live::new(cfg));
		Self {
			s: Arc::new(Shared {
				copies: Arc::new(Copies::new(paths.checkpoints(), cfg.clone(), tx.clone())),
				cfg,
				given_up: Arc::new(GivenUp::new(paths.given_up(), tx.clone(), reachable.clone())),
				known: Arc::new(Known::new(paths.results())),
				paths,
				tx,
				reachable,
				jobs: Mutex::new(HashMap::new()),
				synced: Mutex::new(HashSet::new()),
				kept: Mutex::new(HashMap::new()),
				in_use: Mutex::new(None),
				locks: Mutex::new(None),
				handover: AtomicBool::new(false),
				stopping: AtomicBool::new(false),
				left_behind: Mutex::new(HashSet::new()),
				here: Mutex::default(),
				ends: Mutex::new(HashMap::new()),
				cgroup_kill: Mutex::new(None),
			}),
		}
	}

	/// Decide by `cfg` from now on: the next job, a transfer's next file, and the waits under way.
	pub fn reload(&self, cfg: Arc<Config>) {
		self.s.cfg.set(cfg);
	}

	/// The cgroup kill setup probed at daemon start, for jobs this node runs itself.
	pub fn set_cgroup_kill(&self, cg: Option<os::CgroupKill>) {
		*lock(&self.s.cgroup_kill) = cg;
	}

	/// How placement learns which nodes a person is using (until this is called, none).
	pub fn set_in_use(&self, f: InUse) {
		*lock(&self.s.in_use) = Some(f);
	}

	/// Share the executor's `exclusive` locks with jobs run here (`Executor::local_locks`).
	pub fn set_locks(&self, l: LocalLocks) {
		*lock(&self.s.locks) = Some(l);
	}

	/// Register a job before it starts; a later `run` keeps this entry and remains safe to call directly.
	pub fn begin(&self, job: JobId, req: &RunRequest) {
		let kill: KillTx = Arc::new(watch::channel(None).0);
		let summary = JobSummary {
			job: job.to_string(),
			origin: self.s.cfg().name.clone(),
			command: req.listed(),
			state: "placing".into(),
			started_ms: now_ms(),
			detached: req.detach.is_some(),
			..Default::default()
		};
		lock(&self.s.jobs).entry(job).or_insert_with(|| Entry {
			timeout_s: req.timeout_s,
			..Entry::new(kill, summary, PathBuf::from(&req.root))
		});
	}

	/// The nodes a person is using now, as placement counts them.
	pub fn in_use(&self) -> HashSet<String> {
		self.s.in_use_now()
	}

	/// Run a job to the end: build the manifest, place it (`nodes` from the mesh, including this node), submit,
	/// answer `Need`s, stream `JobEvent`s into `events`, write artefacts under the root. On `Rejected` it tries
	/// the next candidate. Returns after `Done`, a failure, or cancellation; a failure is also sent as
	/// `JobEvent::Failed`. `job` is a fresh id (`JobId::random()`), so the caller can cancel or record the job
	/// before it is placed.
	pub async fn run(
		&self,
		job: JobId,
		req: RunRequest,
		nodes: Vec<NodeStatus>,
		events: mpsc::Sender<JobEvent>,
	) -> Result<()> {
		self.run_with(job, req, nodes, events, Extra::default()).await
	}

	/// [`Origin::run`] with `extra`.
	pub async fn run_with(
		&self,
		job: JobId,
		req: RunRequest,
		nodes: Vec<NodeStatus>,
		events: mpsc::Sender<JobEvent>,
		extra: Extra<'_>,
	) -> Result<()> {
		self.begin(job, &req);
		let run = sc_config::fault::caught(self.s.run(job, &req, nodes, &events, extra)).await;
		let r = run.unwrap_or_else(|why| Err(self.s.call_off(job, why)));
		self.s.finish(job, r, &events).await
	}

	/// Take up the jobs a daemon before this one left (DESIGN.md, Jobs, Restarts): each asks its executor for its
	/// frames again and waits, listed `resuming`, for a client ([`Origin::attach`]); without one within
	/// `jobs.orphan_grace_s` it is cancelled, unless it is detached ([`Origin::detached_waiting`]). Call once at start.
	pub fn take_up(&self) {
		self.s.given_up.load();
		self.take_up_here();
		// Set back to the default: the records of a daemon that had it on are left over, not taken up.
		if !self.s.cfg().jobs.resume {
			return resume::remove_all(&self.s.paths, &HashSet::new());
		}
		let began = tokio::time::Instant::now();
		for (job, rec, acked) in resume::load(&self.s.paths) {
			if self.s.given_up.has(job, &rec.executor) {
				resume::remove(&self.s.paths, job);
				continue;
			}
			let (ftx, frx) = run::frame_queue();
			let kill: KillTx = Arc::new(watch::channel(None).0);
			let summary = JobSummary {
				job: job.to_string(),
				origin: self.s.cfg().name.clone(),
				executor: rec.executor.clone(),
				command: rec.command.clone(),
				state: "resuming".into(),
				started_ms: rec.started_ms,
				detached: rec.detached,
				..Default::default()
			};
			let (executor, detached) = (rec.executor.clone(), rec.detached);
			let mut e = Entry::new(kill.clone(), summary, PathBuf::from(&rec.root));
			// Its own `Resume` goes below; a gap after it asks again.
			(e.executor, e.frames, e.next, e.resumable) = (executor.clone(), Some(ftx), acked + 1, true);
			e.instance = (rec.instance != 0).then_some(rec.instance);
			e.sent = rec.sent();
			(e.flow, e.heard, e.adjusts) = (Flow::new(rec.window), true, rec.adjust);
			let here = None;
			e.waiting = Some(Waiting { rec, acked, frx, here });
			lock(&self.s.jobs).insert(job, e);
			tracing::info!("taking up job {} on {executor}", job.short());
			let s = self.s.clone();
			tokio::spawn(async move {
				let mut sink = Sink::remote(s.tx.clone(), &executor, job);
				sink.send(JobMsg::Resume { after: acked }).await;
				let mut k = kill.subscribe();
				if detached {
					run::killed(&mut k).await;
				} else {
					tokio::select! {
						_ = run::killed(&mut k) => {}
						() = s.cfg.over(began, |j| j.orphan_grace_s) => {}
					}
				}
				let waiting = lock(&s.jobs).get_mut(&job).and_then(|e| e.waiting.take());
				if waiting.is_some() {
					tracing::info!("job {} cancelled before a client took it up", job.short());
					sink.send(JobMsg::Cancel).await;
					lock(&s.jobs).remove(&job);
					resume::remove(&s.paths, job);
				}
			});
		}
	}

	/// [`Origin::take_up`] for the jobs that a keeper runs here: what they hold is taken before this returns.
	fn take_up_here(&self) {
		let s = &self.s;
		let locks = lock(&s.locks).clone();
		for job in keep::kept_jobs(&s.paths) {
			let dir = s.paths.spool().join(job.to_string());
			let Some(Owner::Here(h)) = keep::left::<Owner>(&dir) else {
				continue;
			};
			let cg = lock(&s.cgroup_kill).clone();
			let limit = run::limit(0);
			let kept = match View::open(&dir, job, cg.as_ref(), &limit) {
				Ok(k) if s.cfg().jobs.resume => k,
				r => {
					let why = r.err().map(|e| format!(": {e:#}")).unwrap_or_default();
					tracing::warn!("job {} of the daemon before this one is not taken up{why}", job.short());
					keep::end(&dir, job, cg.as_ref());
					continue;
				}
			};
			let me = s.cfg().name.clone();
			let held = match &locks {
				Some(l) if !kept.over() => l.hold(&h.locks, &h.gpus, h.runner.as_deref()),
				_ => Default::default(),
			};
			let way = h.way.as_ref().filter(|_| !kept.over());
			let way = way.and_then(|w| w.again(locks.as_ref().and_then(LocalLocks::ways)));
			let kill: KillTx = Arc::new(watch::channel(None).0);
			let summary = JobSummary {
				job: job.to_string(),
				origin: me.clone(),
				executor: me.clone(),
				command: h.command,
				state: "resuming".into(),
				started_ms: h.started_ms,
				detached: true,
				..Default::default()
			};
			let mut e = Entry::new(kill.clone(), summary, h.root);
			(e.executor, e.resumable, e.limit) = (me, true, limit);
			e.waiting = Some(Waiting {
				rec: Record::default(),
				acked: 0,
				frx: run::frame_queue().1,
				here: Some(Box::new((kept, held, h.checkpoint, way))),
			});
			lock(&s.jobs).insert(job, e);
			lock(&s.here).insert(job, dir.clone());
			tracing::info!("job {} goes on under its keeper", job.short());
			let s = s.clone();
			tokio::spawn(async move {
				run::killed(&mut kill.subscribe()).await;
				if lock(&s.jobs).get_mut(&job).and_then(|e| e.waiting.take()).is_some() {
					lock(&s.jobs).remove(&job);
					lock(&s.here).remove(&job);
					let _ = tokio::task::spawn_blocking(move || keep::end(&dir, job, cg.as_ref())).await;
				}
			});
		}
	}

	/// The detached jobs [`Origin::take_up`] took up that nobody attached to. They wait without a limit.
	pub fn detached_waiting(&self) -> Vec<JobId> {
		lock(&self.s.jobs)
			.iter()
			.filter(|(_, e)| e.summary.detached && e.waiting.is_some())
			.map(|(j, _)| *j)
			.collect()
	}

	/// Claim a job [`Origin::take_up`] took up for one client, at once: a second gets an error and changes nothing.
	/// The future streams it into `events`, from its executor's frames after what the daemon before acknowledged, to
	/// its end, as [`Origin::run`] would have.
	pub fn attach(
		&self,
		job: JobId,
		events: mpsc::Sender<JobEvent>,
		together: Option<Member>,
	) -> Result<impl Future<Output = Result<()>> + Send + use<>> {
		let (Waiting { rec, acked, frx, here }, shown) = {
			let mut jobs = lock(&self.s.jobs);
			let Some(e) = jobs.get_mut(&job) else {
				bail!(
					"no job {} waits for a client here: it ended, or the daemon before this one could not hand it over",
					job.short()
				)
			};
			let w = e
				.waiting
				.take()
				.with_context(|| format!("job {} has a client already", job.short()))?;
			e.summary.state = "running".into();
			// Before the job goes on: nothing is acknowledged that this client did not write out.
			e.shown.store(0, Ordering::Relaxed);
			(w, e.shown.clone())
		};
		let s = self.s.clone();
		Ok(async move {
			let Some(here) = here else {
				return s.follow(job, rec, acked, (frx, shown), events, together).await;
			};
			let (mut kept, held, checkpoint, way) = *here;
			let saving = checkpoint.then(|| {
				let (out, rx, pace) = s.saves_here(job, &events);
				Saving::start(Folder::again(Folder::of(&s.here_base(), job)), out, rx, pace)
			});
			let r = match s.kill_rx(job) {
				Ok(mut kill) => s.keep_following(job, &mut kept, &events, &mut kill).await,
				Err(_) => Err(Stop::Kill(Kill::Cancel)),
			};
			drop((held, way));
			if let Some(saving) = saving {
				saving.end(r.as_ref().ok().copied().flatten()).await;
			}
			let r = s.over_here(job, r.map(|_| ()));
			s.finish(job, r, &events).await
		})
	}
}

impl Shared {
	/// The config in force.
	fn cfg(&self) -> Arc<Config> {
		self.cfg.get()
	}

	/// Whether a stop leaves `e` to the next daemon: the one place that decides it. Only a job with a record, at a
	/// `Restart` every one, at any other stop the detached ones.
	fn left(&self, e: &Entry) -> bool {
		e.resumable
			&& (self.handover.load(Ordering::SeqCst) || (e.summary.detached && self.stopping.load(Ordering::SeqCst)))
	}

	/// Ask `executor` for `job`'s frames after `after`; when the ask went out, if it did.
	fn ask(&self, executor: &str, job: JobId, after: u32) -> Option<Instant> {
		let resume = JobFrame {
			job,
			seq: 0,
			msg: JobMsg::Resume { after },
		};
		self.tx.try_send((executor.into(), resume)).ok().map(|_| Instant::now())
	}

	/// Ask again for a gap not filled within [`REASK`]. Only a job with a gap asks: a `Resume` while the executor
	/// takes its inputs ends the job.
	fn ask_again(&self, job: JobId, node: &str) {
		let mut jobs = lock(&self.jobs);
		if let Some(e) = jobs.get_mut(&job)
			&& e.next > 0
			&& e.asked.is_some_and(|t| t.elapsed() >= REASK)
		{
			e.asked = self.ask(node, job, e.next - 1).or(e.asked);
		}
	}

	/// [`Shared::follow_here`], again from the start after a fault in this daemon: the keeper goes on.
	async fn keep_following(
		&self,
		job: JobId,
		kept: &mut View,
		events: &mpsc::Sender<JobEvent>,
		kill: &mut KillRx,
	) -> Result<Option<i32>, Stop> {
		let mut faults = 0;
		loop {
			match sc_config::fault::caught(self.follow_here(job, kept, events, kill)).await {
				Ok(r) => return r,
				Err(why) if faults == FAULTS || kept.rewind().is_err() => return Err(Stop::Fail(why)),
				Err(_) => faults += 1,
			}
		}
	}

	/// Pass on what the keeper of a job run here says, until the job is over. Each entry has the same number in every
	/// daemon, so a reader knows what it has.
	// shortcut: a new daemon reads it all again from the start; pass the number the log has when that takes long.
	async fn follow_here(
		&self,
		job: JobId,
		kept: &mut View,
		events: &mpsc::Sender<JobEvent>,
		kill: &mut KillRx,
	) -> Result<Option<i32>, Stop> {
		let me = self.cfg().name.clone();
		let (mut seq, mut code) = (0u32, None);
		loop {
			sc_config::fault::inject("follow");
			for (said, _) in match kept.next(kill).await {
				Ok(new) => new,
				Err(how) => return how.map(|()| code),
			} {
				seq = seq.saturating_add(1);
				let msg = match said {
					Said::Msg(m) => *m,
					Said::Output { stream, offset, len } => match kept.bytes(offset, len) {
						Ok(data) => JobMsg::Output { stream, data },
						Err(e) => {
							tracing::warn!("job {}: reading its output: {e}", job.short());
							continue;
						}
					},
				};
				if let JobMsg::Exited { code: c, .. } = msg {
					code = c;
				}
				if let Some(ev) = to_event(&me, seq, msg) {
					let _ = run::or_kill(kill, events.send(ev)).await;
				}
			}
		}
	}

	/// How a job run here ended, for its asker.
	fn over_here(&self, job: JobId, r: Result<(), Stop>) -> Result<()> {
		if let Some(l) = lock(&self.locks).as_ref() {
			l.job_ended();
		}
		match r {
			Ok(()) => Ok(()),
			Err(Stop::Kill(Kill::Timeout)) => {
				let secs = lock(&self.jobs).get(&job).map_or(0, |e| e.limit.borrow().secs);
				bail!("timed out after {secs} s")
			}
			Err(Stop::Kill(_)) => bail!("cancelled"),
			Err(Stop::Fail(why)) => bail!(why),
			Err(Stop::Lost(why)) => bail!(Lost(why)),
		}
	}

	/// [`Origin::attach`] once claimed.
	async fn follow(
		&self,
		job: JobId,
		rec: Record,
		acked: u32,
		(frx, shown): (FrameRx, Arc<AtomicU32>),
		events: mpsc::Sender<JobEvent>,
		together: Option<Member>,
	) -> Result<()> {
		let ctx = Ctx {
			job,
			root: PathBuf::from(&rec.root),
			cwd_abs: PathBuf::from(&rec.cwd),
			events: &events,
			caps: Vec::new(),
			tape: None,
			together,
		};
		if rec.checkpoint {
			self.copies.begin(job, &rec.executor, &events);
		}
		let flow = self.flow(job)?;
		let mut sink = Sink::paced(self.tx.clone(), &rec.executor, job, flow, None);
		let acks = Acks::new(&self.paths, job, acked, shown, true);
		let spec = rec.spec();
		let all = self.converse(&ctx, &rec.executor, &spec, frx, &mut sink, Some(acks));
		let all = sc_config::fault::caught(all).await;
		let r = match all.unwrap_or_else(|why| Err(self.call_off(job, why))) {
			Ok(Outcome::Done) => Ok(()),
			Ok(Outcome::Rejected(r)) => Err(NotNow {
				why: format!("{}: {}", rec.executor, r.why),
				later: r.later,
			}
			.into()),
			Err(e) => Err(e),
		};
		self.finish(job, r, &events).await
	}
}

impl Origin {
	/// How long `job` may hear nothing from its node, counted from the last word (for one taken up: at the earliest from
	/// when its client attached). It holds at once, for a node that is silent already too: 0 gives the run up now, with
	/// `JobEvent::Failed.lost`. A node that is reachable is not silent. False: no such job runs for this node.
	pub fn wait_for(&self, job: JobId, most: Duration) -> bool {
		let mut jobs = lock(&self.s.jobs);
		jobs.get_mut(&job).map(|e| e.wait = Some(most)).is_some()
	}

	/// `job` may run `timeout_s` from the start of its command, within its node's own limits (0: those alone). Returns
	/// the limit in force: for a job that no node has yet, the one it will ask for.
	pub async fn adjust(&self, job: JobId, timeout_s: u64) -> Result<u64> {
		let (node, mut answer) = {
			let mut jobs = lock(&self.s.jobs);
			let e = jobs
				.get_mut(&job)
				.with_context(|| format!("no job {} runs for this node", job.short()))?;
			if e.summary.state == "exited" {
				bail!("the command of job {} ended already", job.short())
			}
			let asked = (timeout_s > 0).then_some(timeout_s);
			if e.executor.is_empty() {
				e.timeout_s = asked;
				return Ok(timeout_s);
			}
			if e.executor == self.s.cfg().name {
				e.timeout_s = asked;
				let limit = self.s.own_limit(asked);
				e.limit.send_modify(|l| l.change(limit));
				return Ok(limit);
			}
			let node = e.executor.clone();
			if !e.adjusts {
				bail!("{node} runs an older shared-compute: the job keeps its time limit")
			}
			if !(self.s.reachable)(&node) {
				bail!("{node} is away: the job keeps its time limit")
			}
			e.timeout_s = asked;
			let msg = JobMsg::Adjust { timeout_s };
			let sent = self.s.tx.try_send((node.clone(), JobFrame { job, seq: 0, msg }));
			sent.map_err(|_| anyhow!("too much waits to go to {node}: try again"))?;
			(node, e.adjusted.subscribe())
		};
		match tokio::time::timeout(ADJUST_WAIT, answer.changed()).await {
			Ok(Ok(())) => Ok(*answer.borrow()),
			Ok(Err(_)) => bail!("job {} ended meanwhile", job.short()),
			Err(_) => bail!(
				"{node} did not answer within {} s: the time limit may be the old one",
				ADJUST_WAIT.as_secs()
			),
		}
	}

	/// The reader of `job`'s events wrote out its `Output` up to `seq`; 0 says, before the job runs, that it will
	/// report. A job taken up again sends nothing that was not written out again.
	pub fn shown(&self, job: JobId, seq: u32) {
		if let Some(e) = lock(&self.s.jobs).get(&job) {
			if seq == 0 {
				e.shown.store(0, Ordering::Relaxed);
			} else {
				e.shown.fetch_max(seq, Ordering::Relaxed);
			}
		}
	}

	/// The daemon stops for a `Restart`: jobs with a record go on until it exits and are left to the next daemon,
	/// cancels pass them by. Returns the jobs a stop cancels: every other one.
	pub fn hand_over(&self) -> Vec<JobSummary> {
		self.s.handover.store(true, Ordering::SeqCst);
		self.stop()
	}

	/// The daemon stops: cancels pass by the detached jobs with a record, which are left to the next daemon. Returns the
	/// jobs the stop cancels.
	pub fn stop(&self) -> Vec<JobSummary> {
		self.s.stopping.store(true, Ordering::SeqCst);
		let left: HashSet<String> = lock(&self.s.jobs)
			.iter()
			.filter(|(_, e)| self.s.left(e))
			.map(|(j, _)| j.to_string())
			.collect();
		// The next daemon places a detached job that has no node yet.
		let goes = |j: &JobSummary| !left.contains(&j.job) && !(j.detached && j.executor.is_empty());
		self.running().into_iter().filter(goes).collect()
	}

	/// Jobs a stop waits for: all but the ones left to the next daemon.
	pub fn stopping(&self) -> usize {
		lock(&self.s.jobs).values().filter(|e| !self.s.left(e)).count()
	}

	/// A stop that is not a `Restart`: only detached jobs leave a record for the next daemon, and no executor holds
	/// another one for it.
	pub fn forget(&self) {
		if self.s.handover.load(Ordering::SeqCst) {
			return;
		}
		let mut keep: HashSet<JobId> = lock(&self.s.jobs)
			.iter()
			.filter(|(_, e)| self.s.left(e))
			.map(|(j, _)| *j)
			.collect();
		keep.extend(lock(&self.s.left_behind).iter());
		let mut ends = lock(&self.s.ends);
		keep.extend(ends.iter().filter(|(_, e)| e.detached).map(|(j, _)| *j));
		resume::remove_all(&self.s.paths, &keep);
		for (job, e) in ends.drain().filter(|(_, e)| !e.detached) {
			let _ = self.s.tx.try_send((e.node, got(job, e.seq)));
		}
	}

	/// `job`'s kept results are recorded and its client has its end (`delivered`) or is gone: the record goes, then
	/// its executor may let it go. Until then a new daemon would take the end up again (DESIGN.md, Jobs, Restarts).
	pub async fn ended(&self, job: JobId, delivered: bool) {
		let here = if delivered {
			lock(&self.s.here).remove(&job)
		} else {
			None
		};
		if let Some(dir) = here {
			let _ = tokio::task::spawn_blocking(move || std::fs::remove_dir_all(dir)).await;
		}
		let e = {
			let mut ends = lock(&self.s.ends);
			let Some(e) = ends.get(&job) else { return };
			// A client cut off by a `Restart` comes back to the next daemon, which gives it the end again; so does
			// what keeps a detached job after any stop.
			let handover = self.s.handover.load(Ordering::SeqCst);
			if !delivered && (handover || (e.detached && self.s.stopping.load(Ordering::SeqCst))) {
				return;
			}
			ends.remove(&job)
		};
		if let Some(e) = e {
			resume::remove(&self.s.paths, job);
			let _ = self.s.tx.send((e.node, got(job, e.seq))).await;
		}
	}

	/// `run --dry-run`: every node ranked for `req` exactly as a run would rank them, the excluded ones with why.
	pub async fn plan(&self, req: &RunRequest, nodes: &[NodeStatus]) -> Result<Vec<Candidate>> {
		Ok(self.s.prepare(req, nodes, None).await?.cands)
	}

	/// `node` is reachable again, perhaps as a new run of its daemon that knows none of its jobs: each job with a
	/// record that runs there asks for its frames, so one that is gone ends here too. A job that still takes its
	/// inputs does not ask, since that ends it (DESIGN.md, Jobs, Restarts).
	pub fn node_up(&self, node: &str) {
		self.s.given_up.node_up();
		let jobs = lock(&self.s.jobs);
		for (job, e) in jobs.iter().filter(|(_, e)| e.executor == node && e.next > 0) {
			if ["running", "exited"].contains(&e.summary.state.as_str()) {
				self.s.ask(node, *job, e.next - 1);
			}
		}
	}

	/// `node` runs as `instance` of its daemon now: a job that went to another run of it is gone there, unless its
	/// `Submit` was still on the way. So each asks whether it is held, in whatever state it is, with a `Window`, which
	/// changes nothing for one that is; the refusal ends it. An older node has no number (0), and [`Origin::node_up`] is
	/// all it has.
	pub fn node_instance(&self, node: &str, instance: u64) {
		if instance == 0 {
			return;
		}
		for (job, e) in lock(&self.s.jobs)
			.iter_mut()
			.filter(|(_, e)| e.executor == node && e.frames.is_some())
		{
			if e.instance.replace(instance).is_none_or(|i| i == instance) {
				continue;
			}
			tracing::info!("{node} restarted: asking it for job {}", job.short());
			e.moved = Some(Instant::now());
			// The job's own `Window`s ask again, if this one is lost.
			let msg = JobMsg::Window { taken: 0, sent: e.sent };
			let _ = self.s.tx.try_send((node.into(), JobFrame { job: *job, seq: 0, msg }));
		}
	}

	/// A frame for one of this node's jobs arrived from `executor`. A job with a record takes its frames in the
	/// executor's order only: a repeat goes, a gap asks for the frames again (DESIGN.md, Jobs, Restarts). Whether the
	/// frame is for a job this node has there.
	pub fn deliver(&self, executor: &str, mut frame: JobFrame) -> bool {
		if self.s.given_up.has(frame.job, executor) {
			if matches!(frame.msg, JobMsg::Error { lost: true, .. }) && frame.seq == 0 {
				self.s.given_up.over(frame.job, executor);
			}
			return true;
		}
		// Its last copy may come after the job is over here.
		if let JobMsg::Checkpoint(m) = frame.msg {
			return self.s.copies.take(executor, frame.job, m);
		}
		let mut jobs = lock(&self.s.jobs);
		let Some(e) = jobs
			.get_mut(&frame.job)
			.filter(|e| e.executor == executor && e.frames.is_some())
		else {
			// Its executor holds a detached job for long: one that is over here, with its `Got` lost, lets go.
			if frame.seq > 0
				&& matches!(frame.msg, JobMsg::Done | JobMsg::Error { .. })
				&& !jobs.contains_key(&frame.job)
				&& !lock(&self.s.ends).contains_key(&frame.job)
				&& !self.s.stopping.load(Ordering::SeqCst)
			{
				let _ = self.s.tx.try_send((executor.into(), got(frame.job, frame.seq)));
			}
			tracing::debug!("dropping a frame for job {:?} from {executor}", frame.job);
			return false;
		};
		e.heard |= frame.seq > 0;
		// Its executor does not have it: lost, unless it never began there. Only a question that names the daemon it went
		// to gets that answer.
		if frame.seq == 0
			&& e.sent.is_some()
			&& match &frame.msg {
				JobMsg::Error { lost, .. } => *lost,
				// Without a new daemon there it is the answer to the `Submit`.
				JobMsg::Rejected { never, .. } => !never && e.moved.is_some(),
				_ => false,
			} {
			// What answers each `Resume` of it is no answer to the question, which may be lost: it goes again.
			let other = matches!(frame.msg, JobMsg::Rejected { later: Some(true), .. });
			// The answer to an older question may come first, and it is an `Error` too. An older node says nothing else, and
			// is asked again now and then.
			let late = |t: &Instant| matches!(frame.msg, JobMsg::Error { .. }) && t.elapsed() < DOUBT;
			if e.doubt.as_ref().is_some_and(|(_, t)| late(t)) {
				return true;
			}
			if !other && let Some((first, _)) = e.doubt.take() {
				frame.msg = first;
			} else {
				let msg = JobMsg::Window { taken: 0, sent: e.sent };
				let ask = JobFrame {
					job: frame.job,
					seq: 0,
					msg,
				};
				if self.s.tx.try_send((executor.into(), ask)).is_ok() {
					e.doubt.get_or_insert((frame.msg, Instant::now()));
					return true;
				}
			}
		}
		if let JobMsg::Error { reason, lost: true, .. } = &mut frame.msg
			&& frame.seq == 0
		{
			// The `Submit` may still be on its way, and the end of a job without a record too, if its executor did not
			// restart: one that did ends the job, at the latest this long after it showed.
			match e.moved {
				Some(t) if !e.heard && t.elapsed() < SUBMIT_WAIT => return true,
				None if e.next == 0 || !e.heard => return true,
				Some(_) => *reason = "its daemon restarted and lost the job: run it again".into(),
				None => {}
			}
		}
		// "Never began here" speaks for one run of that daemon, and the job went to the one before.
		if e.moved.is_some() && frame.seq == 0 && matches!(frame.msg, JobMsg::Rejected { never: false, .. }) {
			frame.msg = JobMsg::Error {
				reason: "its daemon restarted and lost the job: run it again".into(),
				lost: true,
			};
		}
		match &frame.msg {
			JobMsg::Window { taken, .. } => {
				e.flow.taken(*taken);
				return true;
			}
			JobMsg::Adjusted { timeout_s } => {
				e.adjusted.send_replace(*timeout_s);
				return true;
			}
			// An upload that waits for room stops.
			JobMsg::Error { .. } | JobMsg::Rejected { .. } => e.flow.end(),
			_ => {}
		}
		let error = matches!(frame.msg, JobMsg::Error { .. });
		let late = error && e.summary.detached && frame.seq > e.next;
		if late {
			e.late = Some((frame.seq, frame.msg.clone()));
		}
		// Any other `Error` ends the job wherever it stands: what it skips would not change that.
		if e.next > 0 && frame.seq > 0 && (!error || late) {
			if frame.seq < e.next {
				return true;
			}
			if frame.seq > e.next {
				if e.asked.is_none() {
					e.asked = self.s.ask(executor, frame.job, e.next - 1);
				}
				return true;
			}
			(e.next, e.asked) = (e.next + 1, None);
		}
		// The executor let go of the job after all: the reason it gave first says more than that.
		let (seq, msg) = match e.late.take_if(|_| error && frame.seq == 0) {
			Some(late) => late,
			None => (frame.seq, frame.msg),
		};
		if let Some(f) = &e.frames
			&& !f.push(seq, msg)
		{
			set_kill(&e.kill, Kill::Overflow);
		}
		true
	}

	/// Give `job` a copy of the checkpoint that `from` has here.
	pub async fn copy_checkpoint(&self, from: JobId, job: JobId) -> Result<()> {
		let (a, b) = (self.s.copies.store(from), self.s.copies.store(job));
		tokio::task::spawn_blocking(move || a.copy_to(&b)).await?
	}

	/// The checkpoints of `jobs` are of no more use.
	pub fn forget_checkpoints(&self, jobs: Vec<JobId>) {
		self.s.copies.forget(jobs);
	}

	/// Remove every checkpoint but those of `jobs`.
	pub fn keep_checkpoints(&self, jobs: &HashSet<JobId>) {
		self.s.copies.keep_only(jobs);
	}

	/// Cancel one of this node's jobs. While the daemon stops, one that is left to the next daemon runs on.
	/// The caller of `job` went away: it is cancelled, unless others follow it. True: it goes on for them.
	pub fn leave(&self, job: JobId) -> bool {
		let goes_on = self.s.known.leaves(job);
		if !goes_on {
			self.cancel(job);
		}
		goes_on
	}

	/// The results kept for `RunRequest.cache_s`, newest first, once those of the job ids that begin with `clear` are
	/// gone.
	pub async fn results(&self, clear: Option<String>) -> Result<Vec<CachedResult>> {
		let (known, bounds) = (self.s.known.clone(), self.s.bounds());
		let list = move || {
			known.ready(bounds);
			known.list(clear.as_deref())
		};
		Ok(tokio::task::spawn_blocking(list).await?)
	}

	/// Cancel `job`, for all that follow it too.
	pub fn cancel(&self, job: JobId) -> bool {
		lock(&self.s.jobs)
			.get(&job)
			.map(|e| {
				if !self.s.left(e) {
					set_kill(&e.kill, Kill::Cancel)
				}
			})
			.is_some()
	}

	/// Whether `node` may still have a run of `job` that this node does not wait for any more.
	pub fn gave_up(&self, job: JobId, node: &str) -> bool {
		self.s.given_up.has(job, node)
	}

	/// The root folders of the jobs this node asked for that still run: their results land there.
	pub fn roots(&self) -> Vec<PathBuf> {
		lock(&self.s.jobs)
			.values()
			.map(|e| e.root.clone())
			.filter(|r| r.is_absolute())
			.collect()
	}

	/// Jobs this node asked for that are still running.
	pub fn running(&self) -> Vec<JobSummary> {
		let now = now_ms();
		lock(&self.s.jobs)
			.values()
			.map(|e| JobSummary {
				ms: now.saturating_sub(e.summary.started_ms),
				// Cancelled from the moment it is asked: placing and syncing take a while to notice.
				state: if matches!(*e.kill.borrow(), Some(Kill::Cancel)) {
					"cancelled".into()
				} else {
					e.summary.state.clone()
				},
				..e.summary.clone()
			})
			.collect()
	}

	/// The stashed item a `keep_remote` job left on its executor (taken once, after `run` returned), so the daemon
	/// can record it and answer `ApiResponse::Kept`: the entry, with `holder` the executor and `source` the folder
	/// the files would have gone to, and what the job asked to have brought back.
	pub fn take_kept(&self, job: JobId) -> Option<(StashEntry, KeptRules)> {
		lock(&self.s.kept).remove(&job)
	}
}

impl Shared {
	/// Seconds a job that asks for `timeout_s` may run here.
	fn own_limit(&self, timeout_s: Option<u64>) -> u64 {
		let max = self.cfg().jobs.max_runtime_s;
		timeout_s.map_or(max, |t| t.min(max))
	}

	/// How long the node of `job` may be silent. Of a detached job whose executor holds it for long, as long.
	fn grace(&self, job: JobId, spec: &JobSpec) -> Duration {
		let own = lock(&self.jobs).get(&job).and_then(|e| e.wait);
		own.unwrap_or_else(|| {
			Duration::from_secs(if spec.detached && spec.resume {
				self.cfg().jobs.detach_grace_s
			} else {
				self.cfg().jobs.orphan_grace_s
			})
		})
	}

	fn kill_rx(&self, job: JobId) -> Result<watch::Receiver<Option<Kill>>> {
		Ok(lock(&self.jobs).get(&job).context("job vanished")?.kill.subscribe())
	}

	fn flow(&self, job: JobId) -> Result<Arc<Flow>> {
		Ok(lock(&self.jobs).get(&job).context("job vanished")?.flow.clone())
	}

	fn update(&self, job: JobId, f: impl FnOnce(&mut Entry)) {
		if let Some(e) = lock(&self.jobs).get_mut(&job) {
			f(e);
		}
	}

	/// The executor no longer holds `job` (it refused or ended it): its record goes, and a restart cancels it.
	fn unheld(&self, job: JobId) {
		resume::remove(&self.paths, job);
		self.update(job, |e| e.resumable = false);
	}

	/// A job's end: its entry and record go, and a failure reaches its reader. A failure of a job that the stop leaves to
	/// the next daemon (the mesh going down) keeps the record.
	/// Tell `node` to end `job`. Frames that do not go out must not hold back the end here as well.
	fn cancel_at(&self, node: &str, job: JobId) {
		let cancel = JobFrame {
			job,
			seq: 0,
			msg: JobMsg::Cancel,
		};
		if let Err(mpsc::error::TrySendError::Full(f)) = self.tx.try_send((node.into(), cancel)) {
			let tx = self.tx.clone();
			tokio::spawn(async move { tx.send(f).await });
		}
	}

	/// A panic (`why`) took the task that followed `job`: nobody takes its end any more, so its command ends too.
	fn call_off(&self, job: JobId, why: String) -> anyhow::Error {
		let node = lock(&self.jobs)
			.get(&job)
			.map(|e| e.executor.clone())
			.unwrap_or_default();
		if node == self.cfg().name {
			let dir = self.paths.spool().join(job.to_string());
			if dir.exists() {
				keep::end(&dir, job, lock(&self.cgroup_kill).clone().as_ref());
			}
		} else if !node.is_empty() {
			self.cancel_at(&node, job);
		}
		anyhow!(why)
	}

	async fn finish(&self, job: JobId, r: Result<()>, events: &mpsc::Sender<JobEvent>) -> Result<()> {
		// A job whose executor holds it keeps its record until its client has the end (`Origin::ended`).
		let ending = lock(&self.ends).contains_key(&job);
		let left = {
			let mut jobs = lock(&self.jobs);
			let e = jobs.remove(&job);
			let left = r.is_err() && e.is_some_and(|e| self.left(&e) && e.kill.borrow().is_none());
			if left {
				lock(&self.left_behind).insert(job);
			}
			left
		};
		if !ending && !left {
			resume::remove(&self.paths, job);
		}
		if let Err(e) = &r {
			let _ = events
				.send(JobEvent::Failed {
					reason: format!("{e:#}"),
					lost: e.is::<Lost>() || e.downcast_ref::<Unstarted>().is_some_and(|u| u.lost),
				})
				.await;
		}
		r
	}

	/// The nodes a person is using now.
	fn in_use_now(&self) -> HashSet<String> {
		let f = lock(&self.in_use).clone();
		f.map(|f| f()).unwrap_or_default()
	}

	/// The folders, the manifest and the ranked nodes a run starts from.
	async fn prepare(&self, req: &RunRequest, nodes: &[NodeStatus], files: Option<&Files>) -> Result<Plan> {
		let cfg = self.cfg();
		let me = &cfg.name;
		let root = PathBuf::from(&req.root);
		if !root.is_absolute() {
			bail!("the root must be an absolute path")
		}
		let cwd_abs = if req.cwd.is_empty() {
			root.clone()
		} else {
			PathBuf::from(&req.cwd)
		};
		let cwd = cwd_abs
			.strip_prefix(&root)
			.ok()
			.and_then(sc_config::os::rel_string)
			.ok_or_else(|| anyhow!("cwd {} is not inside the root {}", cwd_abs.display(), root.display()))?;
		if !cwd.is_empty() {
			fsx::check_rel(&cwd).context("cwd")?;
		}
		let manifest = match files {
			_ if req.no_inputs => Vec::new(),
			Some(f) => Arc::unwrap_or_clone(f.of(&root, self.paths.hash_cache()).await?),
			None => listed(root.clone(), self.paths.hash_cache()).await?,
		};
		let total: u64 = manifest.iter().map(|e| e.size).sum();
		let ws = workspace_key(me, &root);
		let synced = lock(&self.synced).clone();
		let busy = self.in_use_now();
		let cands = place_with(
			nodes,
			me,
			req,
			total as f64 / MB,
			&|n: &str| synced.contains(&(n.to_string(), ws.clone())),
			&|n: &str| busy.contains(n),
		);
		Ok(Plan {
			root,
			cwd_abs,
			cwd,
			manifest,
			total,
			ws,
			cands,
			ending: Vec::new(),
			tape: None,
		})
	}

	fn bounds(&self) -> Bounds {
		let jobs = &self.cfg().jobs;
		Bounds {
			most: jobs.cache_gb.saturating_mul(1 << 30),
			floor: jobs.detach_min_free_gb.saturating_mul(1 << 30),
		}
	}

	/// Run `job`, or take the result of the same job (DESIGN.md, Jobs, Known results).
	async fn run(
		&self,
		job: JobId,
		req: &RunRequest,
		nodes: Vec<NodeStatus>,
		events: &mpsc::Sender<JobEvent>,
		extra: Extra<'_>,
	) -> Result<()> {
		let mut kill = self.kill_rx(job)?;
		// A cancel ends a job still placing: a big manifest takes a while to build.
		let (ending, nodes): (Vec<_>, Vec<_>) = nodes.into_iter().partition(|n| self.given_up.has(job, &n.info.name));
		let mut plan = run::or_kill(&mut kill, self.prepare(req, &nodes, extra.files))
			.await
			.map_err(|_| anyhow!("cancelled"))??;
		plan.ending = ending;
		// Its members are the same job but for the rank.
		if extra.together.is_some() {
			return self.run_plan(job, req, nodes, plan, events, extra).await;
		}
		let bounds = self.bounds();
		if req.keep_remote && req.cache_s.is_some() {
			bail!("--cache keeps the results here: it does not go with --keep-remote")
		}
		if req.keep_remote || bounds.most == 0 {
			if req.cache_s.is_some() {
				pass(events, &mut kill, unkept("jobs.cache_gb is 0")).await?;
			}
			return self.run_plan(job, req, nodes, plan, events, extra).await;
		}
		let key = known::key(req, &plan.cwd, &plan.manifest)?;
		let places = Arc::new(places(&nodes, &plan.cands));
		let Some(max_age_s) = req.cache_s else {
			if let Some(message) = self.known.hint(&key, &places) {
				pass(events, &mut kill, JobEvent::Known { message, node: None }).await?;
			}
			let running = self.known.begins(key, job);
			let r = self.run_plan(job, req, nodes, plan, events, extra).await;
			let at = lock(&self.jobs)
				.get(&job)
				.filter(|e| r.is_ok() && e.summary.code == Some(0))
				.map(|e| e.summary.executor.clone());
			if let Some(node) = at {
				let class = places.all.get(&node).cloned().unwrap_or_default();
				running.ended_well(node, class);
			}
			return r;
		};
		let known = self.known.clone();
		let ready = tokio::task::spawn_blocking(move || known.ready(bounds));
		run::or_kill(&mut kill, ready)
			.await
			.map_err(|_| anyhow!("cancelled"))??;
		let mut not = Vec::new();
		loop {
			let kill_tx = lock(&self.jobs)
				.get(&job)
				.map(|e| e.kill.clone())
				.context("job vanished")?;
			let wants = (max_age_s, &not[..]);
			match self
				.known
				.claim(key, job, req.listed(), kill_tx, &places, wants, bounds)
			{
				Claim::Kept(kept) => {
					let k = kept.clone();
					if !run::blocking(&mut kill, move |_| k.sound()).await.map_err(stopped)? {
						self.known.forget(&kept);
						continue;
					}
					let m = &kept.meta;
					let ago = known::span(now_ms().saturating_sub(m.ended_ms));
					let message = format!("same job as {}, {ago} ago on {}: nothing ran", m.job.short(), m.node);
					let node = Some(m.node.clone());
					pass(events, &mut kill, JobEvent::Known { message, node }).await?;
					let mut f = kept.output()?;
					let mut from = 0;
					while from < m.out {
						from = play(&mut f, from, m.out, events, &mut kill).await?;
					}
					return self.take_result(job, req, plan, &kept, events, &mut kill).await;
				}
				Claim::Follow(mut f) => {
					not.push(f.tape.job);
					match self
						.follow_known(job, &mut f, &places, req.timeout_s, events, &mut kill)
						.await?
					{
						Ok(kept) => return self.take_result(job, req, plan, &kept, events, &mut kill).await,
						Err(why) => {
							let message = format!(
								"job {} gives no result ({why}): this one runs itself",
								f.tape.job.short()
							);
							pass(events, &mut kill, JobEvent::Known { message, node: None }).await?;
						}
					}
				}
				Claim::Run(_running, Err(e)) => {
					pass(events, &mut kill, unkept(&format!("{e:#}"))).await?;
					return self.run_plan(job, req, nodes, plan, events, extra).await;
				}
				Claim::Run(running, Ok(tape)) => {
					let (tx, rx) = mpsc::channel(16);
					let tee = tokio::spawn(known::tee(tape.clone(), rx, events.clone(), places.clone()));
					plan.tape = Some(tape.clone());
					let r = self.run_plan(job, req, nodes, plan, &tx, extra).await;
					drop(tx);
					let _ = tee.await;
					let well = r.is_ok();
					let kept = tokio::task::spawn_blocking(move || running.over(&tape, well, bounds)).await?;
					if let (true, Err(why)) = (well, kept) {
						let _ = events.send(unkept(&why)).await;
					}
					return r;
				}
			}
		}
	}

	/// Pass on what the job of `f` gives until it ends: its result, or why there is none. `limit_s` counts from now, or
	/// from the start of that job's command when it comes later.
	async fn follow_known(
		&self,
		job: JobId,
		f: &mut Follower,
		places: &Places,
		limit_s: Option<u64>,
		events: &mpsc::Sender<JobEvent>,
		kill: &mut KillRx,
	) -> Result<Result<Arc<Kept>, String>> {
		let since = Instant::now();
		let (mut file, mut from, mut told) = (f.output()?, 0, String::new());
		loop {
			let now = f.now();
			if let Some((node, class)) = now.at.filter(|(node, _)| *node != told) {
				if !places.open.contains(&class) {
					return Ok(Err(format!("it runs on {node}, where this one may not")));
				}
				let message = format!("same job as {}, which runs on {node}: following it", f.tape.job.short());
				let known = JobEvent::Known {
					message,
					node: Some(node.clone()),
				};
				pass(events, kill, known).await?;
				self.update(job, |e| {
					e.summary.state = "running".into();
					e.summary.executor.clone_from(&node);
				});
				told = node;
			}
			while from < now.out {
				from = play(&mut file, from, now.out, events, kill).await?;
			}
			if let Some(end) = now.end {
				return Ok(end);
			}
			let left = limit_s
				.zip(now.began)
				.map(|(s, b)| Duration::from_secs(s).saturating_sub(b.max(since).elapsed()));
			let more = async {
				match left {
					Some(left) if left.is_zero() => None,
					Some(left) => tokio::time::timeout(left, f.more()).await.ok(),
					None => Some(f.more().await),
				}
			};
			match run::or_kill(kill, more).await.map_err(|_| anyhow!("cancelled"))? {
				Some(true) => {}
				Some(false) => return Ok(Err("it stopped".into())),
				None => bail!("timed out after {} s", limit_s.unwrap_or_default()),
			}
		}
	}

	/// The end and the files of `kept`, as if `job` had run: by the rules of Artefacts, against its own manifest.
	async fn take_result(
		&self,
		job: JobId,
		req: &RunRequest,
		plan: Plan,
		kept: &Arc<Kept>,
		events: &mpsc::Sender<JobEvent>,
		kill: &mut KillRx,
	) -> Result<()> {
		let m = &kept.meta;
		self.update(job, |e| {
			e.summary.executor.clone_from(&m.node);
			e.summary.state = "exited".into();
			e.summary.code = m.code;
		});
		pass(events, kill, m.exited.clone()).await?;
		let rules = KeptRules {
			outputs: req.outputs.clone(),
			return_changed: req.return_changed,
			no_inputs: req.no_inputs,
		};
		let globs = rules.globs()?;
		let (kept, cfg, cache) = (kept.clone(), self.cfg(), self.paths.hash_cache());
		let done = run::blocking(kill, move |stop| {
			let was: HashMap<&str, &FileEntry> = plan.manifest.iter().map(|e| (e.path.as_str(), e)).collect();
			let mut results = Results {
				target: if rules.no_inputs { plan.cwd_abs } else { plan.root },
				cache,
				hashes: None,
				inc: Incoming::default(),
				was: HashMap::new(),
				// The first caller may have them in place in this very folder.
				again: true,
			};
			let (mut back, mut files) = ((0u64, 0u64), Vec::new());
			for (e, _) in &kept.meta.files {
				let was = was.get(e.path.as_str()).copied();
				let asked = artefact_ok(e, &rules, &globs, was).and_then(|asked| {
					back = (back.0.saturating_add(e.size), back.1 + 1);
					within(&cfg, back.0, back.1).map(|()| asked)
				});
				if let (Ok(_), Some(w)) = (&asked, was) {
					results.was.insert(e.path.clone(), w.clone());
				}
				files.push((e.clone(), asked));
			}
			let mut done = results.announced(files, None, stop);
			for (i, (e, _)) in kept.meta.files.iter().enumerate() {
				if stop.load(Ordering::Relaxed) {
					break;
				}
				if results.inc.expects(&e.path) {
					match results.write_from(&kept.blob(i), e, stop) {
						Ok(ev) => done.extend(ev),
						Err(err) => done.push(landing(e.path.clone(), 0, Err(err.into()))),
					}
				}
			}
			done
		})
		.await
		.map_err(stopped)?;
		for e in done {
			pass(events, kill, e).await?;
		}
		Ok(())
	}

	/// The result files of a job that ran here in place, when only it can have changed the folder.
	async fn tape_here(&self, tape: Arc<Tape>, spec: &JobSpec, root: PathBuf) {
		if spec.no_inputs {
			return tape.spoil("it ran in place, in a folder whose files it does not know");
		}
		let (cfg, cache, outputs) = (self.cfg(), self.paths.hash_cache(), spec.outputs.clone());
		let before = spec.manifest.clone();
		let look = move || -> Result<()> {
			let globs = outputs_globs(&outputs)?;
			let same = |all: &[FileEntry]| {
				all.iter()
					.filter(|e| !globs.is_match(&e.path))
					.cloned()
					.collect::<Vec<_>>()
			};
			if same(&crate::manifest::build(&root, &cache)?) != same(&before) {
				tape.spoil("files of the folder changed while it ran in place");
				return Ok(());
			}
			if outputs.is_empty() {
				return Ok(());
			}
			let mut hashes = HashCache::load(&cache);
			let mut back = (0u64, 0u64);
			for e in crate::manifest::walk(&root, false, &|p| globs.is_match(p), &mut hashes)? {
				back = (back.0.saturating_add(e.size), back.1 + 1);
				if let Err(why) = within(&cfg, back.0, back.1) {
					tape.spoil(why);
					break;
				}
				tape.announced(&e, true);
				tape.file(&e.path, &root.join(&e.path));
			}
			Ok(())
		};
		let _ = tokio::task::spawn_blocking(look).await;
	}

	async fn run_plan(
		&self,
		job: JobId,
		req: &RunRequest,
		nodes: Vec<NodeStatus>,
		plan: Plan,
		events: &mpsc::Sender<JobEvent>,
		extra: Extra<'_>,
	) -> Result<()> {
		let me = self.cfg().name.clone();
		let Plan {
			root,
			cwd_abs,
			cwd,
			manifest,
			total,
			ws,
			mut cands,
			ending,
			tape,
		} = plan;
		let synced = lock(&self.synced).clone();
		let cached = |n: &str| synced.contains(&(n.to_string(), ws.clone()));
		if !cands.iter().any(|c| c.eligible) {
			cands = vec![
				self.wake(job, &nodes, req, total as f64 / MB, &cached)
					.await?
					.ok_or_else(|| match ending.first() {
						Some(n) => NotNow {
							why: format!("{} still has the run of this job that was given up", n.info.name),
							later: true,
						}
						.into(),
						None => no_node(&cands),
					})?,
			];
		}
		let mut spec = JobSpec {
			argv: req.argv.clone(),
			shell: req.shell.clone(),
			needs: req.needs.clone(),
			env: req.env.clone(),
			workspace: ws,
			cwd,
			manifest,
			manifest_parts: 0,
			outputs: req.outputs.clone(),
			return_changed: req.return_changed,
			timeout_s: req.timeout_s,
			mem_mb: req.mem_mb,
			disk_mb: req.disk_mb,
			no_inputs: req.no_inputs,
			keep_remote: req.keep_remote,
			queue_s: req.queue_s,
			ts_ms: now_ms(),
			sandbox: req.sandbox,
			resume: false,
			cpus: req.cpus,
			gpus: req.gpus,
			shared: req.shared,
			detached: req.detach.is_some(),
			window: false,
			together: extra.together.as_ref().map(|(g, rank)| Box::new(g.of(*rank))),
			checkpoint: match &req.detach {
				Some(d) if d.checkpoint => Some(self.copies.store(job).size()),
				_ => None,
			},
		};
		let ctx = Ctx {
			job,
			root,
			cwd_abs,
			events,
			caps: nodes
				.iter()
				.find(|n| n.info.name == me)
				.map(|n| n.info.caps.clone())
				.unwrap_or_default(),
			tape,
			together: extra.together,
		};
		let (mut refused, mut later) = (Vec::new(), cands.iter().any(|c| c.later));
		for c in cands.into_iter().filter(|c| c.eligible) {
			spec.resume = c.node != me
				&& self.cfg().jobs.resume
				&& nodes.iter().any(|n| n.info.name == c.node && n.info.job_resume);
			let held = spec.resume || c.node == me && spec.detached && self.keeps();
			if let Some(Err(e)) = extra.mark.map(|mark| mark(&c.node, held)) {
				let why = format!("{e:#}");
				return Err(NotNow { why, later: true }.into());
			}
			let ev = JobEvent::Placed {
				job,
				node: c.node.clone(),
				score: c.score,
				runner: c.runner.clone(),
			};
			let _ = events.send(ev).await;
			if c.node == me {
				match self.run_here(&ctx, &spec).await? {
					Outcome::Done => {
						if let Some(t) = &ctx.tape {
							self.tape_here(t.clone(), &spec, ctx.root.clone()).await;
						}
						return Ok(());
					}
					Outcome::Rejected(r) => {
						later |= r.later;
						refused.push(format!("{me}: {}", r.why));
					}
				}
				continue;
			}
			if total > self.cfg().jobs.max_upload_mb.saturating_mul(1 << 20) {
				bail!(
					"{:.0} MB to send is over jobs.max_upload_mb ({})",
					total as f64 / MB,
					self.cfg().jobs.max_upload_mb
				)
			}
			spec.ts_ms = now_ms();
			let info = nodes.iter().find(|n| n.info.name == c.node).map(|n| &n.info);
			match self.attempt(&ctx, &c.node, info, &mut spec).await? {
				Outcome::Done => return Ok(()),
				Outcome::Rejected(r) => {
					later |= r.later;
					refused.push(format!("{}: {}", c.node, r.why));
				}
			}
		}
		Err(NotNow {
			why: format!("every node refused the job ({})", refused.join("; ")),
			later,
		}
		.into())
	}

	/// The `PATH` the probes used: a service manager gives the daemon a shorter one.
	fn path(&self) -> Arc<str> {
		let locks = lock(&self.locks).clone();
		locks.map_or_else(|| std::env::var("PATH").unwrap_or_default().into(), |l| l.path())
	}

	/// Where the folders of this node's own jobs are.
	fn here_base(&self) -> PathBuf {
		let cfg = self.cfg();
		cfg.workdir(&self.paths).join(&cfg.name)
	}

	/// For the checkpoint of a job that runs here: its origin's side, and what its saving goes by.
	fn saves_here(&self, job: JobId, events: &mpsc::Sender<JobEvent>) -> (Out, mpsc::Receiver<Saved>, Pace) {
		let origin = self.cfg().name.clone();
		let (out, rx) = self.copies.begin_here(job, &origin, events);
		let (cfg, reachable) = (self.cfg.clone(), None);
		(out, rx, Pace { cfg, origin, reachable })
	}

	/// Whether detached jobs run here under a keeper.
	fn keeps(&self) -> bool {
		self.cfg().jobs.resume && lock(&self.locks).as_ref().is_some_and(|l| l.keepers().is_some())
	}

	/// Give a job whose command may start here now to a keeper; `None`: it runs in this daemon.
	async fn give(&self, ctx: &Ctx<'_>, j: &Job<'_>, limit: &LimitTx, here: Here) -> Option<View> {
		let locks = lock(&self.locks).clone()?;
		let cfg = self.cfg();
		let keepers = locks
			.keepers()
			.filter(|_| cfg.jobs.resume && j.launch.sandbox.is_none_or(Sandbox::uses_mark))?;
		let cg = lock(&self.cgroup_kill).clone();
		let (orders, control) = {
			let l = limit.borrow();
			let control = Control {
				secs: l.secs,
				log_mb: cfg.jobs.detach_log_mb,
				grace_s: cfg.jobs.detach_grace_s,
				..Default::default()
			};
			(Orders::of(ctx.job, j, cg.as_ref(), &l), control)
		};
		let dir = self.paths.spool().join(ctx.job.to_string());
		lock(&self.here).insert(ctx.job, dir.clone());
		match View::start(keepers, &dir, &orders, &Owner::Here(Box::new(here)), control, limit).await {
			Ok(k) => {
				self.update(ctx.job, |e| e.resumable = true);
				Some(k)
			}
			Err(e) => {
				tracing::warn!("job {} ends with this daemon: {e:#}", ctx.job.short());
				None
			}
		}
	}

	/// Run on this node, in place in the cwd: no sync, no artefacts. Rejected only while this node drains.
	async fn run_here(&self, ctx: &Ctx<'_>, spec: &JobSpec) -> Result<Outcome> {
		let locks = lock(&self.locks).clone();
		if locks.as_ref().is_some_and(LocalLocks::draining) {
			return Ok(Outcome::Rejected(Refusal::later(crate::DRAINING)));
		}
		let (cfg, path_env) = (self.cfg(), self.path());
		let needs: Vec<Requirement> = spec
			.needs
			.iter()
			.map(|s| Requirement::parse(s))
			.collect::<Result<_>>()?;
		let n = spec.cpus.map_or_else(
			|| cfg.cpus_per_job(run::ncpus()),
			|n| n.clamp(1, cfg.cpus_max(run::ncpus())),
		);
		let (root, cwd) = if spec.no_inputs {
			(ctx.cwd_abs.as_path(), "")
		} else {
			(ctx.root.as_path(), spec.cwd.as_str())
		};
		let runner = runner_for(&cfg, &needs);
		let mode = sandbox::mode(&cfg, &path_env, Some(&ctx.caps), spec.sandbox, runner).map_err(|e| anyhow!(e))?;
		let way = match &spec.together {
			Some(t) => {
				let open = || together::open(locks.as_ref().and_then(LocalLocks::ways), t, 0);
				match together::check(t, &cfg, &mode, runner)
					.map_err(Refusal::from)
					.and_then(|()| open())
				{
					Ok(w) => Some(w),
					Err(why) => return Ok(Outcome::Rejected(why)),
				}
			}
			None => None,
		};
		let me = cfg.name.clone();
		let limit = {
			let mut jobs = lock(&self.jobs);
			let e = jobs.get_mut(&ctx.job).context("job vanished")?;
			e.executor = me.clone();
			e.limit = run::limit(self.own_limit(e.timeout_s));
			e.limit.clone()
		};
		let base = self.here_base();
		let folder = spec.checkpoint.map(|_| Folder::now(&Folder::of(&base, ctx.job)));
		let sb = match &mode {
			Mode::Sandbox(b) => Some(
				Sandbox::new(b.clone(), &cfg.sandbox, root, ctx.job)
					.with_dir(folder.clone())
					.with_node(&cfg.name)
					.with_state_dir(&self.paths.state_dir)
					.with_timeout(cfg.jobs.max_runtime_s),
			),
			_ => None,
		};
		let no_env = BTreeMap::new();
		let mut j = Job {
			launch: Launch {
				path_env: &path_env,
				nice: cfg.jobs.nice,
				cpus: Some(run::cpu_list(0, n)),
				jobs: n,
				mem_mb: spec
					.mem_mb
					.filter(|m| *m > 0 && cfg.jobs.enforce_mem && runner.is_none()),
				env: if matches!(mode, Mode::Runner) {
					&no_env
				} else {
					&spec.env
				},
				sandbox: sb.as_ref(),
				shell: cfg.jobs.shell,
			},
			root,
			cwd,
			argv: &spec.argv,
			shell: spec.shell.as_deref(),
			name: slug(&cfg.name, &spec.workspace, ctx.job),
			runner,
		};
		self.update(ctx.job, |e| {
			e.summary.executor = me.clone();
			e.summary.state = "running".into();
		});
		let mut kill = self.kill_rx(ctx.job)?;
		let kill_tx = lock(&self.jobs)
			.get(&ctx.job)
			.map(|e| e.kill.clone())
			.context("job vanished")?;
		let mut timer = run::kill_after(&kill_tx, &limit);
		let mut sink = Sink::Local {
			tx: ctx.events.clone(),
			node: me,
		};
		let cg = lock(&self.cgroup_kill).clone();
		let taking = self.take_locks(ctx, &needs, spec.gpus, runner, &mut kill);
		let taken = match &locks {
			Some(l) => tokio::select! {
				biased;
				r = taking => r,
				() = l.drained() => Ok(Err(Refusal::later(crate::DRAINING))),
			},
			None => taking.await,
		};
		let mut env;
		let r = match taken {
			// Held until the processes have ended.
			Ok(Ok((held, _runner, wanted))) => {
				let mut saves = None;
				if let Some(size) = spec.checkpoint {
					if let Err(why) = checkpoint::room(&base, size.saturating_mul(2), &cfg) {
						timer.abort();
						return Ok(Outcome::Rejected(Refusal::later(format!("its checkpoint: {why}"))));
					}
					let (out, mut rx, pace) = self.saves_here(ctx.job, ctx.events);
					let max = cfg.jobs.checkpoint_max_mb;
					let got = checkpoint::begin(&base, (ctx.job, size), &out, &mut rx, max);
					match run::or_kill(&mut kill, got).await {
						Ok(Ok(f)) => saves = Some((f, out, rx, pace)),
						r => {
							timer.abort();
							let _ = std::fs::remove_dir_all(Folder::of(&base, ctx.job));
							let why = r.map_or_else(Stop::Kill, |r| Stop::Lost(r.err().unwrap_or_default()));
							return self.over_here(ctx.job, Err(why)).map(|()| Outcome::Done);
						}
					}
				}
				let mut own = j.launch.env.clone();
				if let (Some((g, rank)), Some(t), Some(way)) = (&ctx.together, &spec.together, &way) {
					// Its time limit is for the command, not for the other machines.
					timer.abort();
					g.ready(*rank, together::host(), None);
					match run::or_kill(&mut kill, g.started()).await {
						Ok(hosts) => own = way.env(t, &hosts, own),
						Err(k) => {
							let _ = std::fs::remove_dir_all(Folder::of(&base, ctx.job));
							return self.over_here(ctx.job, Err(Stop::Kill(k))).map(|()| Outcome::Done);
						}
					}
					limit.send_modify(|l| *l = run::Limit::fresh(l.secs));
					timer = run::kill_after(&kill_tx, &limit);
				}
				env = held.env(own);
				checkpoint::env(&mut env, folder.as_deref());
				j.launch.env = &env;
				limit.send_modify(run::Limit::began);
				let kept = if spec.detached {
					let (command, started_ms) = lock(&self.jobs)
						.get(&ctx.job)
						.map(|e| (e.summary.command.clone(), e.summary.started_ms))
						.unwrap_or_default();
					let here = Here {
						root: ctx.root.clone(),
						command,
						started_ms,
						locks: wanted,
						gpus: held.gpus(),
						runner: runner.map(|c| c.id.clone()),
						way: way.as_ref().zip(spec.together.as_ref()).map(|(w, t)| w.at(t)),
						checkpoint: spec.checkpoint.is_some(),
					};
					self.give(ctx, &j, &limit, here).await
				} else {
					None
				};
				let saving = saves.map(|(f, out, rx, pace)| Saving::start(f, out, rx, pace));
				let r = match kept {
					Some(mut k) => {
						timer.abort();
						self.keep_following(ctx.job, &mut k, ctx.events, &mut kill).await
					}
					None => run::execute_with(&j, &mut sink, &mut kill, cg.as_ref()).await,
				};
				if let Some(saving) = saving {
					timer.abort();
					saving.end(r.as_ref().ok().copied().flatten()).await;
				}
				r
			}
			Ok(Err(refused)) => {
				timer.abort();
				return Ok(Outcome::Rejected(refused));
			}
			Err(k) => Err(Stop::Kill(k)),
		};
		timer.abort();
		self.over_here(ctx.job, r.map(|_| ())).map(|()| Outcome::Done)
	}

	/// The `exclusive` locks and GPUs of a job run here, and its runner, as for a job from another node; or why this node
	/// can never give them. The wait ends on a kill (cancel, time limit, shutdown).
	async fn take_locks(
		&self,
		ctx: &Ctx<'_>,
		needs: &[Requirement],
		gpus: Option<u32>,
		runner: Option<&CapabilityConfig>,
		kill: &mut KillRx,
	) -> Result<Result<(Guards, Option<RunnerInUse>, Vec<String>), Refusal>, Kill> {
		let Some(locks) = lock(&self.locks).clone() else {
			return Ok(Ok(Default::default()));
		};
		let want = match locks.want(needs, gpus) {
			Ok(w) => w,
			Err(why) => return Ok(Err(why)),
		};
		let held = match locks.try_take(&want) {
			Ok(g) => g,
			Err(busy) => {
				tracing::info!("job {:?} waits here: {busy}", ctx.job);
				self.update(ctx.job, |e| e.summary.state = "queued".into());
				let _ = run::or_kill(kill, ctx.events.send(JobEvent::Queued { ahead: 0 })).await?;
				let held = run::or_kill(kill, locks.take(&want)).await?;
				self.update(ctx.job, |e| e.summary.state = "running".into());
				held
			}
		};
		let runner = match runner {
			Some(c) => Some(run::or_kill(kill, locks.use_runner(&c.id)).await?),
			None => None,
		};
		Ok(Ok((held, runner, want.ids().to_vec())))
	}

	/// Wake the best node that would be eligible if it were online and has a `wake` command, and wait for it.
	async fn wake(
		&self,
		job: JobId,
		nodes: &[NodeStatus],
		req: &RunRequest,
		transfer_mb: f64,
		cached: &(dyn Fn(&str) -> bool + Sync),
	) -> Result<Option<Candidate>> {
		let wakeable = |n: &NodeStatus| !n.online && self.cfg().peer(&n.info.name).is_some_and(|p| p.wake.is_some());
		let woken: Vec<NodeStatus> = nodes
			.iter()
			.map(|n| NodeStatus {
				online: n.online || wakeable(n),
				..n.clone()
			})
			.collect();
		let busy = self.in_use_now();
		let Some(best) = place_with(&woken, &self.cfg().name, req, transfer_mb, cached, &|n| {
			busy.contains(n)
		})
		.into_iter()
		.find(|c| c.eligible) else {
			return Ok(None);
		};
		let Some(cmd) = self.cfg().peer(&best.node).and_then(|p| p.wake.clone()) else {
			return Ok(None);
		};
		tracing::info!("waking {} for a job", best.node);
		let env = Default::default();
		let path_env = self.path();
		let launch = Launch {
			path_env: &path_env,
			nice: 0,
			cpus: None,
			jobs: 1,
			mem_mb: None,
			env: &env,
			sandbox: None,
			shell: self.cfg().jobs.shell,
		};
		let dir = std::env::temp_dir();
		if !run::run_plain(&launch, &cmd, &dir).await {
			tracing::warn!("the wake command for {} failed", best.node);
		}
		let mut kill = self.kill_rx(job)?;
		let wait = async {
			let t = Instant::now();
			while t.elapsed() < WAKE_WAIT {
				if (self.reachable)(&best.node) {
					return true;
				}
				tokio::time::sleep(POLL).await;
			}
			false
		};
		match run::or_kill(&mut kill, wait).await {
			Ok(true) => Ok(Some(best)),
			Ok(false) => Err(NotNow {
				why: format!(
					"{} did not come online within {} s after its wake command",
					best.node,
					WAKE_WAIT.as_secs()
				),
				later: true,
			}
			.into()),
			Err(_) => bail!("cancelled"),
		}
	}

	/// One executor's part of the job, from `Submit` to `Done`. `info`: what the executor says of itself.
	async fn attempt(&self, ctx: &Ctx<'_>, node: &str, info: Option<&NodeInfo>, spec: &mut JobSpec) -> Result<Outcome> {
		let feature = |f: &str| info.is_some_and(|i| i.features.iter().any(|x| x == f));
		let (instance, adjust) = (info.map_or(0, |i| i.instance), feature(FEATURE_JOB_ADJUST));
		spec.window = feature(FEATURE_JOB_WINDOW);
		// From here on a new time limit goes to the executor.
		self.update(ctx.job, |e| {
			(e.executor, e.adjusts) = (node.into(), adjust);
			spec.timeout_s = e.timeout_s;
		});
		let (ftx, frx) = run::frame_queue();
		let frames = submit_frames(spec)?;
		let (mut acks, mut sent) = (None, None);
		if spec.resume {
			let (command, started_ms, shown) = {
				let jobs = lock(&self.jobs);
				let e = jobs.get(&ctx.job).context("job vanished")?;
				(e.summary.command.clone(), e.summary.started_ms, e.shown.clone())
			};
			let rec = Record {
				executor: node.into(),
				root: ctx.root.to_string_lossy().into_owned(),
				cwd: ctx.cwd_abs.to_string_lossy().into_owned(),
				workspace: spec.workspace.clone(),
				command,
				started_ms,
				outputs: spec.outputs.clone(),
				return_changed: spec.return_changed,
				no_inputs: spec.no_inputs,
				keep_remote: spec.keep_remote,
				window: spec.window,
				adjust,
				detached: spec.detached,
				instance,
				ts_ms: spec.ts_ms,
				checkpoint: spec.checkpoint.is_some(),
				manifest: spec.manifest.clone(),
			};
			sent = rec.sent();
			resume::save(&self.paths, ctx.job, &rec).context("keeping a record of the job")?;
			acks = Some(Acks::new(&self.paths, ctx.job, 0, shown, false));
		}
		if spec.checkpoint.is_some() {
			self.copies.begin(ctx.job, node, ctx.events);
		}
		let flow = Flow::new(spec.window);
		self.update(ctx.job, |e| {
			(e.instance, e.flow) = ((instance != 0).then_some(instance), flow.clone());
			(e.sent, e.doubt) = (sent, None);
			e.frames = Some(ftx);
			(e.next, e.asked, e.resumable) = (u32::from(spec.resume), None, spec.resume);
			// What another node said before says nothing of this one.
			(e.heard, e.moved, e.late) = (false, None, None);
			e.summary.executor = node.into();
			e.summary.state = "submitted".into();
		});
		let mut sink = Sink::paced(self.tx.clone(), node, ctx.job, flow, None);
		for m in frames {
			sink.send(m).await;
		}
		self.converse(ctx, node, spec, frx, &mut sink, acks).await
	}

	/// The job's frames from `node`, to its end: answers `Need`s, passes events on, writes the results.
	async fn converse(
		&self,
		ctx: &Ctx<'_>,
		node: &str,
		spec: &JobSpec,
		mut frx: FrameRx,
		sink: &mut Sink,
		mut acks: Option<Acks>,
	) -> Result<Outcome> {
		let mut kill = self.kill_rx(ctx.job)?;
		let again = acks.as_ref().is_some_and(|a| a.again);
		let by_path: HashMap<&str, &FileEntry> = spec.manifest.iter().map(|e| (e.path.as_str(), e)).collect();
		let target = if spec.no_inputs {
			ctx.cwd_abs.clone()
		} else {
			ctx.root.clone()
		};
		let globs = outputs_globs(&spec.outputs)?;
		let rules = KeptRules::of(spec);
		let mut results = Results {
			target: target.clone(),
			cache: self.paths.hash_cache(),
			hashes: None,
			inc: Incoming::default(),
			was: HashMap::new(),
			again,
		};
		let flow = self.flow(ctx.job)?;
		let from = acks.as_ref().map_or(0, |a| a.taken);
		let mut taken = Taken::new(spec.window, self.tx.clone(), node, ctx.job, from);
		let mut sent: HashSet<String> = HashSet::new();
		let mut bad_needs = 0;
		// Bytes and entries taken back so far.
		let mut back = (0u64, 0u64);
		let (mut accepted, mut started) = (false, false);
		let mut heard = from > 0;
		let gone = |silent: Duration, heard| {
			if !lock(&self.jobs).get(&ctx.job).is_some_and(|e| self.left(e)) {
				self.given_up.add(ctx.job, node, spec.window, heard);
				self.copies.stop(ctx.job);
			}
			Lost(format!("lost {node} for {} s", silent.as_secs()))
		};
		let mut last_seen = Instant::now();
		let mut tick = tokio::time::interval(POLL);
		let events = ctx.events;
		// It is ready and has no answer yet.
		let mut ready = false;
		let go = async || match &ctx.together {
			Some((g, _)) => g.started().await,
			None => std::future::pending().await,
		};
		// Any kill, seen here or while an event waits for a slow reader, ends the loop and is handled after it.
		let r = async {
			loop {
				if let Some(seq) = acks.as_mut().and_then(Acks::due) {
					sink.send(JobMsg::Got { seq }).await;
				}
				let (seq, msg) = tokio::select! {
					m = frx.recv_seq() => m.context("the job's frames stopped")?,
					_ = tick.tick() => {
						taken.nothing_came();
						if (self.reachable)(node) {
							last_seen = Instant::now();
							self.ask_again(ctx.job, node);
						} else if last_seen.elapsed() >= self.grace(ctx.job, spec) {
							bail!(gone(last_seen.elapsed(), heard))
						}
						continue;
					}
					hosts = go(), if ready => {
						ready = false;
						// Past the window: a lost one is asked for again.
						let msg = JobMsg::Go { hosts };
						let _ = self.tx.send((node.into(), JobFrame { job: ctx.job, seq: 0, msg })).await;
						continue;
					}
					_ = run::killed(&mut kill) => bail!("killed"),
				};
				heard = true;
				if let Some(a) = acks.as_mut() {
					// An `Error` overtakes what the link lost, a `Started` maybe.
					started |= seq > a.taken.saturating_add(1);
					a.take(seq, &msg);
				}
				let (mut upto, mut bytes) = (seq, weight(&msg));
				match msg {
					JobMsg::Rejected { never: true, .. } if started => bail!(Lost(format!("{node} lost the job"))),
					JobMsg::Rejected { reason, later, never } if !accepted || never => {
						// The next node may run it here or without a record.
						if acks.is_some() {
							self.unheld(ctx.job);
						}
						// Its inputs may be what ends the daemon there: this counts, as files that do not arrive.
						if never {
							bail!(Unstarted {
								why: format!("{node}: {}", said(&reason)),
								lost: true
							})
						}
						return Ok(Outcome::Rejected(Refusal {
							why: said(&reason),
							later: later.unwrap_or_else(|| passes(&reason)),
						}));
					}
					JobMsg::Accepted { .. } => {
						accepted = true;
						self.update(ctx.job, |e| e.summary.state = "syncing".into());
					}
					JobMsg::Ready { host } => {
						if let Some((g, rank)) = &ctx.together {
							// It goes to every member, as said by this one.
							let host = Some(host).filter(|h| h.parse::<std::net::IpAddr>().is_ok());
							g.ready(*rank, host.unwrap_or_default(), Some(Instant::now()));
							ready = true;
						}
					}
					JobMsg::Queued { ahead } => {
						tracing::info!("job {:?} queued on {node} behind {ahead}", ctx.job);
						self.update(ctx.job, |e| e.summary.state = "queued".into());
						pass(events, &mut kill, JobEvent::Queued { ahead }).await?;
					}
					JobMsg::Need { paths } => {
						let files = match requested_files(&paths, &by_path, &mut sent, &mut bad_needs) {
							Ok(Some(files)) => files,
							Ok(None) => {
								sink.send(JobMsg::InputsDone).await;
								continue;
							}
							Err(reason) => {
								sink.send(JobMsg::Cancel).await;
								bail!("{node}: {reason}")
							}
						};
						pass(
							events,
							&mut kill,
							JobEvent::Syncing {
								files: files.len() as u64,
								bytes: files.iter().map(|e| e.size).sum(),
							},
						)
						.await?;
						let upload = async {
							for e in files {
								if let Err(err) = run::send_file(sink, &ctx.root, &e.path, e.size).await {
									sink.send(JobMsg::Cancel).await;
									let why = format!("sending {}: {err}", e.path);
									bail!(Unstarted { why, lost: true })
								}
							}
							sink.send(JobMsg::InputsDone).await;
							Ok(())
						};
						// It may wait for room: an executor that is gone, or ended the job, never makes any.
						let unreachable = async {
							while last_seen.elapsed() < self.grace(ctx.job, spec) {
								if (self.reachable)(node) {
									last_seen = Instant::now();
								}
								tokio::time::sleep(POLL).await;
							}
							last_seen.elapsed()
						};
						tokio::select! {
							r = upload => r?,
							_ = flow.ended() => {}
							silent = unreachable => bail!(gone(silent, heard)),
							_ = run::killed(&mut kill) => bail!("killed"),
						}
					}
					m @ (JobMsg::Started { .. } | JobMsg::Output { .. } | JobMsg::Exited { .. }) => {
						sc_config::fault::inject("asking");
						started |= !matches!(m, JobMsg::Output { .. });
						match &m {
							JobMsg::Started { .. } => self.update(ctx.job, |e| e.summary.state = "running".into()),
							JobMsg::Exited {
								code, cpu_ms, peak_mb, ..
							} => {
								let (code, cpu_ms, peak_mb) = (*code, *cpu_ms, *peak_mb);
								self.update(ctx.job, |e| {
									(e.summary.cpu_ms, e.summary.peak_mb) = (cpu_ms, peak_mb);
									e.summary.code = code;
									e.summary.state = "exited".into();
								});
							}
							_ => {}
						}
						if let Some(e) = to_event(node, seq, m) {
							pass(events, &mut kill, e).await?;
						}
					}
					JobMsg::Artefacts { files } => {
						let files = files
							.into_iter()
							.map(|e| {
								if spec.keep_remote {
									return (e, Err("this job keeps its results there (--keep-remote)".into()));
								}
								let was = by_path.get(e.path.as_str()).copied();
								let asked = artefact_ok(&e, &rules, &globs, was).and_then(|asked| {
									let next = (back.0.saturating_add(e.size), back.1 + 1);
									within(&self.cfg(), next.0, next.1).inspect_err(|why| {
										if let Some(t) = &ctx.tape {
											t.spoil(why);
										}
									})?;
									back = next;
									Ok(asked)
								});
								if let (Ok(_), Some(w)) = (&asked, was) {
									results.was.insert(e.path.clone(), w.clone());
								}
								(e, asked)
							})
							.collect();
						let tape = ctx.tape.clone();
						let done;
						(results, done) = run::blocking(&mut kill, move |stop| {
							let ev = results.announced(files, tape.as_deref(), stop);
							(results, ev)
						})
						.await
						.map_err(stopped)?;
						for e in done {
							pass(events, &mut kill, e).await?;
						}
					}
					m @ JobMsg::Blob { .. } => {
						let mut blobs = vec![m];
						while bytes < WRITE_BYTES
							&& let Some((seq, m)) = frx.next_blob()
						{
							if let Some(a) = acks.as_mut() {
								a.take(seq, &m);
							}
							(upto, bytes) = (seq, bytes + weight(&m));
							blobs.push(m);
						}
						let tape = ctx.tape.clone();
						let done;
						(results, done) = run::blocking(&mut kill, move |stop| {
							let ev = results.write(blobs, tape.as_deref(), stop);
							(results, ev)
						})
						.await
						.map_err(stopped)?;
						for e in done {
							pass(events, &mut kill, e).await?;
						}
					}
					JobMsg::Kept { entry } => {
						if !spec.keep_remote {
							bail!(
								"{node} kept the results there, but this job did not ask for --keep-remote: nothing was recorded"
							)
						}
						let mut kept = lock(&self.kept);
						if kept.remove(&ctx.job).is_some() {
							bail!("{node} kept the results twice: nothing was recorded")
						}
						kept.insert(ctx.job, (kept_entry(node, entry, &target, &self.cfg())?, rules.clone()));
					}
					JobMsg::Done => {
						// Without a record nothing shows that a link lost them.
						for path in results.inc.missing() {
							let reason = "it never arrived".into();
							pass(events, &mut kill, JobEvent::Skipped { path, reason }).await?;
						}
						// Its `Got` waits until the client has the end: the executor holds the job until then.
						if let Some(a) = &acks {
							let end = Ended {
								node: node.into(),
								seq: a.taken,
								detached: spec.detached,
							};
							lock(&self.ends).insert(ctx.job, end);
						}
						lock(&self.synced).insert((node.to_string(), spec.workspace.clone()));
						return Ok(Outcome::Done);
					}
					JobMsg::Error { reason, lost } => {
						if acks.is_some() && spec.detached && seq > 0 {
							// Its executor holds it like one that is done, until what came before this is written down.
							let (node, detached) = (node.into(), true);
							lock(&self.ends).insert(ctx.job, Ended { node, seq, detached });
						} else if acks.is_some() {
							// Over there too, even while this daemon hands its jobs over.
							self.unheld(ctx.job);
						}
						let why = format!("{node}: {}", said(&reason));
						// One without a number does not say how far the job was.
						if seq > 0 && !started {
							bail!(Unstarted { why, lost })
						}
						if lost {
							bail!(Lost(why))
						}
						bail!(why)
					}
					other => tracing::debug!("ignoring {} for job {:?}", crate::job_msg_name(&other), ctx.job),
				}
				taken.took(upto, bytes);
			}
		}
		.await;
		let k = *kill.borrow();
		match (r, k) {
			(Err(_), Some(k)) => {
				if ctx.together.is_some() && !lock(&self.jobs).get(&ctx.job).is_some_and(|e| self.left(e)) {
					// Without an answer to the `Submit` the node counts as having it for minutes.
					if !heard && (self.reachable)(node) {
						heard = matches!(tokio::time::timeout(HEAR, frx.recv_seq()).await, Ok(Some(_)));
					}
					// The same job may go there again soon: this one must be over first.
					self.given_up.add(ctx.job, node, spec.window, heard);
				} else {
					self.cancel_at(node, ctx.job);
				}
				match k {
					Kill::Overflow => bail!(
						"job stopped: {node} sent more than this node holds for one job ({} MiB waiting); it sent too \
						 fast, or nothing read this job's events",
						run::FRAME_BYTES >> 20
					),
					_ => bail!("cancelled"),
				}
			}
			(r, _) => r,
		}
	}
}

fn stopped(s: Stop) -> anyhow::Error {
	match s {
		Stop::Kill(k) => anyhow!("killed: {k:?}"),
		Stop::Fail(r) => anyhow!(r),
		Stop::Lost(r) => Lost(r).into(),
	}
}

/// The results that come back, and what they are checked against. Its methods work on files: they belong on the blocking
/// pool, and leave the rest once `stop` is set.
struct Results {
	target: PathBuf,
	/// Where this node's hash cache is, and the cache once a file needed it.
	cache: PathBuf,
	hashes: Option<HashCache>,
	inc: Incoming,
	/// The announced files as the job's manifest had them.
	was: HashMap<String, FileEntry>,
	/// Taken up by a new daemon: results already in place count as brought back.
	again: bool,
}

impl Results {
	/// Take in an `Artefacts` list: links are made, files that may come are expected. Each with whether `outputs` asked
	/// for it, or why it may not come.
	fn announced(
		&mut self,
		files: Vec<(FileEntry, Result<bool, String>)>,
		tape: Option<&Tape>,
		stop: &AtomicBool,
	) -> Vec<JobEvent> {
		let mut done = Vec::new();
		for (mut e, verdict) in files {
			if stop.load(Ordering::Relaxed) {
				break;
			}
			if let Some(t) = tape {
				t.announced(&e, verdict.is_ok());
			}
			let (path, size) = (e.path.clone(), if e.link.is_some() { 0 } else { e.size });
			let asked = match verdict {
				Ok(asked) => asked,
				Err(reason) => {
					done.push(JobEvent::Skipped { path, reason });
					continue;
				}
			};
			let was = self.was.get(&path);
			if e.link.is_none() {
				// Exec bits only where the manifest had them, unless `outputs` asked for it.
				let here = local_at(&self.target, &path).ok().flatten();
				e.mode = mode_here(e.mode, here.as_ref(), asked, was.map_or(0, |w| w.mode & 0o111));
			}
			let cache = self.hashes.get_or_insert_with(|| HashCache::load(&self.cache));
			if self.again && landed(&self.target, &e, cache) {
				done.push(JobEvent::Artefact { path, size });
				continue;
			}
			let Some(t) = &e.link else {
				self.inc.expect(e);
				continue;
			};
			let _alone = alone(&self.target.join(&path));
			let r = if tape.is_some_and(Tape::left) {
				Err(anyhow!(LEFT))
			} else if changed_locally(&self.target, was, cache) {
				Err(anyhow!("changed here during the job"))
			} else {
				write_link(&self.target, &path, t)
			};
			done.push(landing(path, size, r));
		}
		done
	}

	/// [`Results::write`] for expected file `e`, whose content is at `from`.
	fn write_from(&mut self, from: &Path, e: &FileEntry, stop: &AtomicBool) -> std::io::Result<Vec<JobEvent>> {
		use std::io::Read;
		let (mut f, mut offset, mut done) = (fsx::open_nofollow(from)?, 0, Vec::new());
		loop {
			let mut data = vec![0; (e.size - offset).min(BLOB_CHUNK as u64) as usize];
			f.read_exact(&mut data)?;
			let at = offset;
			offset += data.len() as u64;
			let (path, last) = (e.path.clone(), offset == e.size);
			let blob = JobMsg::Blob {
				path,
				offset: at,
				data,
				last,
			};
			done.extend(self.write(vec![blob], None, stop));
			if last || stop.load(Ordering::Relaxed) {
				return Ok(done);
			}
		}
	}

	/// Write the chunks of `blobs`, in order, each file in place once it is whole.
	fn write(&mut self, blobs: Vec<JobMsg>, tape: Option<&Tape>, stop: &AtomicBool) -> Vec<JobEvent> {
		let mut done = Vec::new();
		for b in blobs {
			if stop.load(Ordering::Relaxed) {
				break;
			}
			let JobMsg::Blob {
				path,
				offset,
				data,
				last,
			} = b
			else {
				continue;
			};
			if !self.inc.expects(&path) {
				tracing::debug!("ignoring a Blob: not announced or refused");
				continue;
			}
			let a = match self.inc.blob(&self.target, &path, offset, &data, last) {
				Ok(Some(a)) => a,
				Ok(None) => continue,
				Err(err) => {
					done.push(landing(path, 0, Err(err)));
					continue;
				}
			};
			let cache = self.hashes.get_or_insert_with(|| HashCache::load(&self.cache));
			let size = a.entry.size;
			if let Some(t) = tape {
				t.file(&path, a.tmp.path());
			}
			let _alone = alone(&self.target.join(&path));
			let r = if tape.is_some_and(Tape::left) {
				Err(anyhow!(LEFT))
			} else if changed_locally(&self.target, self.was.get(&path), cache) {
				Err(anyhow!("changed here during the job"))
			} else {
				a.place()
			};
			done.push(landing(path, size, r));
		}
		done
	}
}

/// Why a file does not land in the folder of a job that goes on for others.
const LEFT: &str = "its caller went away";

/// The result of a job with `--cache` is not kept.
fn unkept(why: &str) -> JobEvent {
	JobEvent::Known {
		message: format!("the result is not kept: {why}"),
		node: None,
	}
}

/// The kinds of node there are, and those that `cands` may still go to.
fn places(nodes: &[NodeStatus], cands: &[Candidate]) -> Places {
	let class = |n: &NodeStatus| known::Class {
		os: n.info.os.clone(),
		arch: n.info.arch.clone(),
		runner: None,
		group: n.group.clone(),
	};
	let mut all: HashMap<String, known::Class> = nodes.iter().map(|n| (n.info.name.clone(), class(n))).collect();
	let mut open = Vec::new();
	for c in cands {
		let Some(class) = all.get_mut(&c.node) else { continue };
		class.runner.clone_from(&c.runner);
		if (c.eligible || c.later) && !open.contains(class) {
			open.push(class.clone());
		}
	}
	Places { all, open }
}

/// Pass on the output that `f` has between `from` and `upto`, a part of it; where the next part begins.
async fn play(
	f: &mut fs::File,
	from: u64,
	upto: u64,
	events: &mpsc::Sender<JobEvent>,
	kill: &mut KillRx,
) -> Result<u64> {
	let mut f = f.try_clone()?;
	let (all, next) = tokio::task::spawn_blocking(move || known::frames(&mut f, from, upto)).await??;
	for (stream, data) in all {
		// Of no frame: nothing waits for its receipt.
		if let Some(e) = to_event("", 0, JobMsg::Output { stream, data }) {
			pass(events, kill, e).await?;
		}
	}
	Ok(next)
}

fn landing(path: String, size: u64, r: Result<()>) -> JobEvent {
	match r {
		Ok(()) => JobEvent::Artefact { path, size },
		Err(e) => JobEvent::Skipped {
			path,
			reason: format!("{e:#}"),
		},
	}
}

/// Pass `e` on to the job's reader, waiting for a slow one only until the job is killed. A reader that has gone
/// is no error.
async fn pass(events: &mpsc::Sender<JobEvent>, kill: &mut KillRx, e: JobEvent) -> Result<()> {
	run::or_kill(kill, events.send(e))
		.await
		.map(drop)
		.map_err(|k| anyhow!("killed: {k:?}"))
}

fn no_node(cands: &[Candidate]) -> anyhow::Error {
	let why: Vec<String> = cands
		.iter()
		.map(|c| format!("{}: {}", c.node, c.notes.join(", ")))
		.collect();
	let why = if why.is_empty() {
		"no nodes known".into()
	} else {
		why.join("; ")
	};
	NotNow {
		why: format!("no node can run this job ({why})"),
		// Nodes come and go.
		later: true,
	}
	.into()
}

/// Whether an artefact may be written here: a safe path, something this job asked for, and nothing that would run
/// code here unasked. Without a match in `outputs`, only files the manifest listed (`was`) come back, never a
/// hidden path (`.envrc`, `.cargo/config.toml`), and a no-inputs job brings back only top-level, non-hidden
/// regular files, and those only with `return_changed`. `Ok(true)` when `outputs` asked for it by name.
fn artefact_ok(
	e: &FileEntry,
	rules: &KeptRules,
	globs: &globset::GlobSet,
	was: Option<&FileEntry>,
) -> Result<bool, String> {
	safe_path(e)?;
	returned(&e.path, e.link.is_some(), globs.is_match(&e.path), was.is_some(), rules)
}

/// A path (and link target) that stays inside the folder, with no control characters in its name on any OS.
fn safe_path(e: &FileEntry) -> Result<(), String> {
	fsx::check_rel(&e.path).map_err(|e| e.to_string())?;
	if e.path.chars().any(char::is_control) {
		return Err("a name with control characters".into());
	}
	if let Some(t) = &e.link {
		fsx::check_link(&e.path, t).map_err(|e| e.to_string())?;
	}
	Ok(())
}

/// The mode a returned file gets here: the read and write bits of the local file it replaces (an executor or
/// holder never widens who may change it), else the sent ones without group or other write. Exec bits as sent,
/// only where reading is allowed, and only those in `exec` unless `outputs` asked for the file.
fn mode_here(sent: u32, here: Option<&fs::Metadata>, asked: bool, exec: u32) -> u32 {
	let rw = here
		.filter(|m| m.is_file())
		.map_or(sent & 0o644, |m| os::mode_of(m) & 0o666);
	rw | sent & 0o111 & (rw >> 2) & if asked { 0o111 } else { exec }
}

/// The artefact rules (DESIGN.md, Artefacts) for a checked path: `asked` when an `outputs` glob matches it, `known`
/// when the origin has that file already. `Ok(true)` when `outputs` asked for it.
pub(crate) fn returned(path: &str, link: bool, asked: bool, known: bool, rules: &KeptRules) -> Result<bool, String> {
	if asked {
		return Ok(true);
	}
	let hidden = path.split('/').any(|c| c.starts_with('.'));
	if rules.no_inputs {
		if !rules.outputs.is_empty() || !rules.return_changed {
			return Err("not asked for".into());
		}
		if hidden || path.contains('/') || link {
			return Err("only top-level files come back without --out".into());
		}
		if cfg!(windows) && windows_runs(path) {
			return Err("a file Windows would run comes back only with --out".into());
		}
		return Ok(false);
	}
	if !rules.return_changed {
		return Err("not asked for".into());
	}
	if hidden {
		return Err("a hidden path comes back only with --out".into());
	}
	if !known {
		return Err("a new file comes back only with --out".into());
	}
	Ok(false)
}

/// What a job asked to have brought back. The origin records it with a job's kept results (`keep_remote`), so that
/// `stash get` applies the same artefact rules to them as to files that come back directly (DESIGN.md, Kept
/// results).
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct KeptRules {
	/// The job's `outputs` globs.
	pub outputs: Vec<String>,
	/// Changed files come back (`return_changed`).
	pub return_changed: bool,
	/// The job had no inputs: its folder held nothing of the origin's.
	pub no_inputs: bool,
}

impl KeptRules {
	pub(crate) fn of(spec: &JobSpec) -> Self {
		Self {
			outputs: spec.outputs.clone(),
			return_changed: spec.return_changed,
			no_inputs: spec.no_inputs,
		}
	}

	/// The `outputs` globs, for [`KeptRules::check`].
	pub fn globs(&self) -> Result<globset::GlobSet> {
		outputs_globs(&self.outputs)
	}

	/// Whether kept file `e` may land at `root`/`e.path`, judged against the tree as it is now (the manifest the job
	/// started from is gone). Never through a symlinked folder, never a folder entry. When `own` (`root` is the
	/// job's folder or overlaps it), the artefact rules: without a match in `outputs` a file or link must be at that
	/// path already and the path must not be hidden, or it is a top-level file of a no-inputs job. Elsewhere only a
	/// hidden path needs a match. Returns the entry with only the executable bits it may keep: unless `outputs`
	/// asked for it, those of the local file at that path.
	pub fn check(&self, globs: &globset::GlobSet, root: &Path, e: &FileEntry, own: bool) -> Result<FileEntry, String> {
		if e.path.ends_with('/') {
			return Err("a folder never comes back on its own".into());
		}
		safe_path(e)?;
		let here = local_at(root, &e.path)?;
		let matched = globs.is_match(&e.path);
		let asked = if own {
			let known = here.as_ref().is_some_and(|m| !m.is_dir());
			returned(&e.path, e.link.is_some(), matched, known, self)?
		} else if !matched && e.path.split('/').any(|c| c.starts_with('.')) {
			return Err("a hidden path comes back only with --out".into());
		} else {
			matched
		};
		let exec = here
			.as_ref()
			.filter(|m| m.is_file() && !(own && self.no_inputs))
			.map_or(0, |m| os::mode_of(m) & 0o111);
		let mut e = e.clone();
		if e.link.is_none() {
			e.mode = mode_here(e.mode, here.as_ref(), asked, exec);
		}
		Ok(e)
	}
}

/// What the origin has at `rel` under `root` now: `None` when nothing is there (or a folder on the way is missing),
/// an error when a folder on the way is a symlink or a file.
fn local_at(root: &Path, rel: &str) -> Result<Option<fs::Metadata>, String> {
	let parts: Vec<&str> = rel.split('/').collect();
	let (last, parents) = parts.split_last().ok_or("empty path")?;
	let mut p = root.to_path_buf();
	for c in parents {
		p.push(c);
		match fs::symlink_metadata(&p) {
			Ok(m) if m.is_dir() && !os::is_link(&m) => {}
			Ok(_) => return Err("a folder on its way is a symlink or a file here".into()),
			Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
			Err(e) => return Err(e.to_string()),
		}
	}
	Ok(fs::symlink_metadata(p.join(last)).ok())
}

/// Refuses `bytes` and `files` past `jobs.max_download_mb` and `files.max_files` for one job's results.
fn within(cfg: &Config, bytes: u64, files: u64) -> Result<(), String> {
	if bytes > cfg.jobs.max_download_mb.saturating_mul(1 << 20) {
		return Err(format!(
			"more than jobs.max_download_mb ({} MB) for one job",
			cfg.jobs.max_download_mb
		));
	}
	if files > cfg.files.max_files {
		return Err(format!(
			"more than files.max_files ({}) for one job",
			cfg.files.max_files
		));
	}
	Ok(())
}

/// An executor's reason as it may be shown here: no control characters (no terminal escapes), at most 500.
/// The `Got` that lets an executor forget `job` up to `seq`.
fn got(job: JobId, seq: u32) -> JobFrame {
	JobFrame {
		job,
		seq: 0,
		msg: JobMsg::Got { seq },
	}
}

fn said(reason: &str) -> String {
	reason.chars().filter(|c| !c.is_control()).take(500).collect()
}

/// The record of a job's kept results, from the executor's `Kept` answer. Only the item's id and its size come from
/// the executor: the holder is the executor itself, the folder is the job's own, and the name is cleaned.
fn kept_entry(node: &str, claim: StashEntry, folder: &Path, cfg: &Config) -> Result<StashEntry> {
	let id: MsgId = claim
		.id
		.parse()
		.map_err(|_| anyhow!("{node} kept the results under a bad item id: nothing was recorded"))?;
	// `stash get` takes at most what is recorded here, so the claim is bounded before it is.
	within(cfg, claim.size, claim.files)
		.map_err(|why| anyhow!("{node} kept {why}: nothing was recorded (that limit set on this node)"))?;
	let name: String = claim.name.chars().filter(|c| !c.is_control()).take(100).collect();
	Ok(StashEntry {
		id: id.to_string(),
		name: if name.trim().is_empty() {
			"job results".into()
		} else {
			name
		},
		source: vec![folder.to_string_lossy().into_owned()],
		holder: node.into(),
		size: claim.size,
		files: claim.files,
		created_ms: now_ms(),
		local_removed: false,
		state: "stored".into(),
		kept: true,
	})
}

/// Whether Windows runs or opens `name` as code by its extension; `cmd` even runs such a file from the current
/// folder before `PATH` (`git.exe` landing in a project would replace git there).
fn windows_runs(name: &str) -> bool {
	const RUN: [&str; 18] = [
		"exe", "com", "bat", "cmd", "ps1", "scr", "lnk", "vbs", "vbe", "js", "jse", "wsf", "wsh", "msc", "msi", "hta",
		"cpl", "pif",
	];
	// Windows ignores trailing dots and spaces, but `check_rel` already refuses such names.
	name.rsplit_once('.')
		.is_some_and(|(_, ext)| RUN.iter().any(|r| r.eq_ignore_ascii_case(ext)))
}

/// `Submit(spec)`, or when its manifest does not fit one frame, a `Submit` with the first part and
/// `ManifestPart`s for the rest.
fn submit_frames(spec: &JobSpec) -> Result<Vec<JobMsg>> {
	if to_cbor(spec)?.len() <= FRAME_ROOM {
		return Ok(vec![JobMsg::Submit(spec.clone())]);
	}
	let mut parts = split_list(spec.manifest.clone()).into_iter();
	let head = JobSpec {
		manifest: parts.next().unwrap_or_default(),
		manifest_parts: parts.len() as u32,
		..spec.clone()
	};
	if head.manifest_parts > MAX_LIST_PARTS {
		bail!(
			"{} files are too many for one job: add ignore rules or run from a smaller folder",
			spec.manifest.len()
		)
	}
	Ok(std::iter::once(JobMsg::Submit(head))
		.chain(parts.map(|files| JobMsg::ManifestPart { files }))
		.collect())
}

/// Held from the look at the file at `abs` until a result replaced it: two jobs may bring the same one at once.
fn alone(abs: &Path) -> MutexGuard<'static, ()> {
	static LANDS: [Mutex<()>; 32] = [const { Mutex::new(()) }; 32];
	let mut h = std::hash::DefaultHasher::new();
	abs.hash(&mut h);
	lock(&LANDS[h.finish() as usize % LANDS.len()])
}

/// Whether a file that was in the manifest is no longer what the manifest says.
fn changed_locally(root: &Path, was: Option<&FileEntry>, cache: &mut HashCache) -> bool {
	let Some(was) = was else { return false };
	let abs = root.join(&was.path);
	match fs::symlink_metadata(&abs) {
		Ok(m) if m.is_symlink() => fs::read_link(&abs).ok().and_then(|t| t.to_str().map(String::from)) != was.link,
		Ok(m) if m.is_file() => was.link.is_some() || !cache.hash(&abs, &m).is_ok_and(|h| h[..] == was.hash[..]),
		_ => true,
	}
}

/// Whether result `e` is at its path under `root` already, as it would land (a job taken up again gets its results
/// again): the same link target, or a file with the same size, hash and mode. Never through a symlinked folder.
fn landed(root: &Path, e: &FileEntry, cache: &mut HashCache) -> bool {
	let Ok(Some(m)) = local_at(root, &e.path) else {
		return false;
	};
	let abs = root.join(&e.path);
	match &e.link {
		Some(t) => m.is_symlink() && fs::read_link(&abs).ok().is_some_and(|x| x.as_os_str() == t.as_str()),
		None => {
			m.is_file()
				&& m.len() == e.size
				&& (!os::MODES || os::mode_of(&m) & 0o777 == e.mode & 0o777)
				&& cache.hash(&abs, &m).is_ok_and(|h| h[..] == e.hash[..])
		}
	}
}

fn write_link(root: &Path, rel: &str, target: &str) -> Result<()> {
	let abs = fsx::prepare(root, rel)?;
	if fs::symlink_metadata(&abs).is_ok_and(|m| m.is_dir()) {
		bail!("a folder is in the way")
	}
	let _ = fs::remove_file(&abs);
	sc_config::os::symlink(target, &abs)?;
	Ok(())
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn a_no_inputs_job_brings_back_nothing_windows_would_run_unasked() {
		assert!(windows_runs("git.exe") && windows_runs("Setup.MSI") && windows_runs("run.Ps1"));
		assert!(!windows_runs("out.txt") && !windows_runs("exe") && !windows_runs("report.exe.txt"));
		let spec = JobSpec {
			no_inputs: true,
			return_changed: true,
			..Default::default()
		};
		let file = |path: &str| FileEntry {
			path: path.into(),
			..Default::default()
		};
		let none = globset::GlobSet::empty();
		let rules = KeptRules::of(&spec);
		assert_eq!(artefact_ok(&file("out.txt"), &rules, &none, None), Ok(false));
		let exe = artefact_ok(&file("git.exe"), &rules, &none, None);
		assert_eq!(exe.is_err(), cfg!(windows), "{exe:?}");
		let asked = JobSpec {
			outputs: vec!["git.exe".into()],
			..spec
		};
		let globs = outputs_globs(&asked.outputs).unwrap();
		assert_eq!(
			artefact_ok(&file("git.exe"), &KeptRules::of(&asked), &globs, None),
			Ok(true),
			"--out names it"
		);
	}
}
