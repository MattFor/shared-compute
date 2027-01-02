//! Launching a job's command and its runner stages: limits, clean environment, process groups, output.

use crate::meter::Meter;
use crate::sandbox::Sandbox;
use crate::{FrameTx, Usage};
use base64::Engine;
use sc_config::{CapabilityConfig, JobShell, os};
use sc_proto::api::JobEvent;
use sc_proto::{BLOB_CHUNK, JOB_WINDOW, JobFrame, JobId, JobMsg, Stream};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, VecDeque};
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::io::{AsyncRead, AsyncReadExt};
use tokio::process::Command;
use tokio::sync::{Notify, mpsc, watch};

/// Largest `Output` chunk.
pub const OUTPUT_CHUNK: usize = 64 << 10;
/// Most output taken after a command ended: its two pipes, the chunks being read and those queued hold less.
const DRAIN_BYTES: usize = 1 << 20;

/// Why a job is being stopped from outside.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) enum Kill {
	Cancel,
	Orphan,
	Timeout,
	/// The far side sent more than this node holds for one job ([`FRAME_BYTES`]).
	Overflow,
}

/// Bytes of frames from the far side one job may have waiting, on either side: the guard against a sender that
/// does not pace itself by [`Flow`]. A side past it stops the job ([`Kill::Overflow`]) rather than hold more.
pub(crate) const FRAME_BYTES: usize = 64 << 20;

/// What a frame holds here, about: its payload plus a fixed cost, so that many small frames count too.
pub(crate) fn weight(m: &JobMsg) -> usize {
	let entries = |f: &[sc_proto::FileEntry]| -> usize {
		f.iter()
			.map(|e| 128 + e.path.len() + e.hash.len() + e.link.as_ref().map_or(0, String::len))
			.sum()
	};
	256 + match m {
		JobMsg::Blob { path, data, .. } => path.len() + data.len(),
		JobMsg::Output { data, .. } => data.len(),
		JobMsg::ManifestPart { files } | JobMsg::Artefacts { files } => entries(files),
		JobMsg::Need { paths } => paths.iter().map(|p| 32 + p.len()).sum(),
		// Rare frames: their encoding, which one frame bounds.
		m => sc_proto::codec::to_cbor(m).map_or(sc_proto::MAX_FRAME, |b| b.len()),
	}
}

/// The sending half of a job's frame queue: [`FrameQ::push`] refuses a frame past [`FRAME_BYTES`].
pub(crate) struct FrameQ {
	tx: mpsc::UnboundedSender<(usize, u32, JobMsg)>,
	held: Arc<AtomicUsize>,
}

/// The receiving half of a job's frame queue.
pub(crate) struct FrameRx {
	rx: mpsc::UnboundedReceiver<(usize, u32, JobMsg)>,
	held: Arc<AtomicUsize>,
	/// Taken from `rx` while looking for a `Blob`, and the next frame.
	next: Option<(usize, u32, JobMsg)>,
}

/// A queue for one job's frames from the far side, bounded by what they hold.
pub(crate) fn frame_queue() -> (FrameQ, FrameRx) {
	let (tx, rx) = mpsc::unbounded_channel();
	let held = Arc::new(AtomicUsize::new(0));
	let (q, next) = (held.clone(), None);
	(FrameQ { tx, held: q }, FrameRx { rx, held, next })
}

impl FrameQ {
	/// Queue `m`, the far side's frame `seq`; `false`, with nothing queued, when it would pass [`FRAME_BYTES`].
	pub(crate) fn push(&self, seq: u32, m: JobMsg) -> bool {
		let w = weight(&m);
		if self.held.fetch_add(w, Ordering::Relaxed) + w > FRAME_BYTES {
			self.held.fetch_sub(w, Ordering::Relaxed);
			return false;
		}
		if self.tx.send((w, seq, m)).is_err() {
			self.held.fetch_sub(w, Ordering::Relaxed);
		}
		true
	}

	/// Bytes waiting.
	#[cfg(all(test, unix))]
	pub(crate) fn held(&self) -> usize {
		self.held.load(Ordering::Relaxed)
	}
}

impl FrameRx {
	/// The next frame, `None` once every sender is gone.
	pub(crate) async fn recv(&mut self) -> Option<JobMsg> {
		self.recv_seq().await.map(|(_, m)| m)
	}

	/// The next frame if it is a `Blob` and here already.
	pub(crate) fn next_blob(&mut self) -> Option<(u32, JobMsg)> {
		if self.next.is_none() {
			self.next = self.rx.try_recv().ok();
		}
		let (w, seq, m) = self.next.take_if(|f| matches!(f.2, JobMsg::Blob { .. }))?;
		self.held.fetch_sub(w, Ordering::Relaxed);
		Some((seq, m))
	}

	/// The next frame with its `seq`, `None` once every sender is gone.
	pub(crate) async fn recv_seq(&mut self) -> Option<(u32, JobMsg)> {
		let (w, seq, m) = match self.next.take() {
			Some(f) => f,
			None => self.rx.recv().await?,
		};
		self.held.fetch_sub(w, Ordering::Relaxed);
		Some((seq, m))
	}

	/// Drop every frame waiting now.
	pub(crate) fn clear(&mut self) {
		while let Some((w, ..)) = self.next.take().or_else(|| self.rx.try_recv().ok()) {
			self.held.fetch_sub(w, Ordering::Relaxed);
		}
	}
}

/// A receiver says what it took after this much of it, and again while nothing comes: after [`IDLE`], then twice as
/// long each time up to [`IDLE_MAX`].
const REPORT_BYTES: usize = 4 << 20;
const IDLE: Duration = Duration::from_secs(5);
const IDLE_MAX: Duration = Duration::from_secs(60);

/// Whether a frame waits for room in the [`Flow`]: those that carry data. Control frames never do, so a cancel, an end
/// or a `Need` passes however slow the far side is.
pub(crate) fn paced(m: &JobMsg) -> bool {
	matches!(
		m,
		JobMsg::Blob { .. } | JobMsg::Output { .. } | JobMsg::Artefacts { .. }
	)
}

/// What one side of a job has under way (DESIGN.md, Jobs, Window): at most `JOB_WINDOW`, counted as [`weight`] does.
pub(crate) struct Flow {
	most: usize,
	st: Mutex<UnderWay>,
	changed: Notify,
}

#[derive(Default)]
struct UnderWay {
	/// Paced frames after `taken`, in `seq` order: `seq` and weight.
	frames: VecDeque<(u32, usize)>,
	bytes: usize,
	/// The last frame sent, and the last one the far side took.
	last: u32,
	taken: u32,
	/// The far side has nothing to take: one more frame may go, which shows it what was lost on the way.
	probe: bool,
	/// The far side ended the job.
	over: bool,
}

impl Flow {
	/// Paced when the far side sends `Window`s (`JobSpec.window`), else without a limit.
	pub(crate) fn new(window: bool) -> Arc<Self> {
		Arc::new(Self {
			most: if window { JOB_WINDOW } else { usize::MAX },
			st: Mutex::default(),
			changed: Notify::new(),
		})
	}

	/// Whether the far side paces this one.
	pub(crate) fn on(&self) -> bool {
		self.most != usize::MAX
	}

	/// Whether a frame of weight `w` may go now.
	pub(crate) fn fits(&self, w: usize) -> bool {
		let st = crate::lock(&self.st);
		st.probe || st.bytes == 0 || st.bytes.saturating_add(w) <= self.most
	}

	/// Frame `seq` goes out; `w` is its weight when it is paced.
	pub(crate) fn sent(&self, seq: u32, w: Option<usize>) {
		let mut st = crate::lock(&self.st);
		st.last = seq;
		if let Some(w) = w.filter(|_| self.on()) {
			st.probe = false;
			st.frames.push_back((seq, w));
			st.bytes += w;
		}
	}

	/// The far side took every frame up to `seq` that reached it. One it cannot have taken changes nothing.
	pub(crate) fn taken(&self, seq: u32) {
		{
			let mut st = crate::lock(&self.st);
			if seq > st.last || seq < st.taken {
				return;
			}
			st.probe = seq == st.taken && !st.frames.is_empty();
			st.taken = seq;
			st.drop_taken();
		}
		self.wake();
	}

	/// The frames after `after` go out again, and count as under way again only as they do.
	pub(crate) fn again(&self, after: u32) {
		let mut st = crate::lock(&self.st);
		while st.frames.back().is_some_and(|f| f.0 > after) {
			st.bytes -= st.frames.pop_back().map_or(0, |f| f.1);
		}
		(st.last, st.taken) = (after, st.taken.min(after));
	}

	/// Look again at what a [`Flow::wait`] waits for.
	pub(crate) fn wake(&self) {
		self.changed.notify_waiters();
	}

	/// Wait until `ready`, looked at again whenever this changes.
	pub(crate) async fn wait(&self, ready: impl Fn() -> bool) {
		loop {
			// Made before the check: `notify_waiters` wakes every future made before it, polled or not.
			let changed = self.changed.notified();
			if ready() {
				return;
			}
			changed.await;
		}
	}

	/// The far side ended the job: nothing sent from now on matters.
	pub(crate) fn end(&self) {
		crate::lock(&self.st).over = true;
		self.wake();
	}

	/// Resolves once the far side ended the job.
	pub(crate) async fn ended(&self) {
		self.wait(|| crate::lock(&self.st).over).await;
	}
}

impl UnderWay {
	fn drop_taken(&mut self) {
		while self.frames.front().is_some_and(|f| f.0 <= self.taken) {
			self.bytes -= self.frames.pop_front().map_or(0, |f| f.1);
		}
	}
}

/// The receiving side of a [`Flow`]: says what it took. Never waits for the outgoing queue: what does not fit there is
/// said with the next frame, or once nothing comes.
pub(crate) struct Taken {
	on: bool,
	tx: FrameTx,
	dest: String,
	job: JobId,
	seq: u32,
	bytes: usize,
	at: Instant,
	idle: Duration,
}

impl Taken {
	/// `on`: the sender paces itself (`JobSpec.window`). `seq`: the last frame taken already.
	pub(crate) fn new(on: bool, tx: FrameTx, dest: &str, job: JobId, seq: u32) -> Self {
		Self {
			on,
			tx,
			dest: dest.into(),
			job,
			seq,
			bytes: 0,
			at: Instant::now(),
			idle: IDLE,
		}
	}

	/// Frame `seq` of weight `w` is written or passed on.
	pub(crate) fn took(&mut self, seq: u32, w: usize) {
		if seq == 0 {
			return;
		}
		(self.seq, self.at, self.idle) = (seq, Instant::now(), IDLE);
		self.bytes += w;
		if self.bytes >= REPORT_BYTES {
			self.say();
		}
	}

	/// Nothing waits to be taken: say again what was, once that lasted long enough.
	pub(crate) fn nothing_came(&mut self) {
		if self.at.elapsed() >= self.idle {
			self.say();
			(self.at, self.idle) = (Instant::now(), (2 * self.idle).min(IDLE_MAX));
		}
	}

	pub(crate) fn say(&mut self) {
		let frame = JobFrame {
			job: self.job,
			seq: 0,
			msg: JobMsg::Window {
				taken: self.seq,
				sent: None,
			},
		};
		if self.on && self.tx.try_send((self.dest.clone(), frame)).is_ok() {
			self.bytes = 0;
		}
	}
}

pub(crate) type KillTx = Arc<watch::Sender<Option<Kill>>>;
pub(crate) type KillRx = watch::Receiver<Option<Kill>>;

/// Set the kill reason unless one is set already; any other replaces a time limit, which ends with the command.
pub(crate) fn set_kill(k: &KillTx, why: Kill) {
	k.send_if_modified(|v| {
		if v.is_none() || (*v == Some(Kill::Timeout) && why != Kill::Timeout) {
			*v = Some(why);
			true
		} else {
			false
		}
	});
}

/// A job's time limit, which may change while it runs.
pub(crate) struct Limit {
	/// Seconds after `from`.
	pub secs: u64,
	from: Instant,
	/// When the command started.
	began: Option<Instant>,
}

pub(crate) type LimitTx = Arc<watch::Sender<Limit>>;

/// A limit that counts from now.
pub(crate) fn limit(secs: u64) -> LimitTx {
	limit_after(secs, Duration::ZERO)
}

/// A limit of which `spent` is over.
pub(crate) fn limit_after(secs: u64, spent: Duration) -> LimitTx {
	let now = Instant::now();
	let (from, began) = (now.checked_sub(spent).unwrap_or(now), None);
	Arc::new(watch::channel(Limit { secs, from, began }).0)
}

impl Limit {
	/// One of `secs` from now.
	pub(crate) fn fresh(secs: u64) -> Self {
		let (from, began) = (Instant::now(), None);
		Self { secs, from, began }
	}

	/// The command starts now. The first limit covers what came before it, a new one only the command.
	pub(crate) fn began(&mut self) {
		self.began = Some(Instant::now());
	}

	/// How much of it is over.
	pub(crate) fn spent(&self) -> Duration {
		self.from.elapsed()
	}

	pub(crate) fn change(&mut self, secs: u64) {
		(self.secs, self.from) = (secs, self.began.unwrap_or(self.from));
	}
}

/// Set `Timeout` once `limit` is past; abort the handle when the job ends.
pub(crate) fn kill_after(k: &KillTx, limit: &LimitTx) -> tokio::task::JoinHandle<()> {
	let (k, mut limit) = (k.clone(), limit.subscribe());
	tokio::spawn(async move {
		loop {
			let left = {
				let l = limit.borrow_and_update();
				Duration::from_secs(l.secs).saturating_sub(l.from.elapsed())
			};
			tokio::select! {
				() = tokio::time::sleep(left) => return set_kill(&k, Kill::Timeout),
				r = limit.changed() => if r.is_err() { return },
			}
		}
	})
}

/// Wait until a kill reason is set.
pub(crate) async fn killed(kill: &mut KillRx) -> Kill {
	kill.wait_for(Option::is_some)
		.await
		.ok()
		.and_then(|r| *r)
		.unwrap_or(Kill::Cancel)
}

/// Wait for `fut` unless a kill comes first.
pub(crate) async fn or_kill<T>(kill: &mut KillRx, fut: impl Future<Output = T>) -> Result<T, Kill> {
	tokio::select! {
		v = fut => Ok(v),
		k = killed(kill) => Err(k),
	}
}

/// [`or_kill`] once the command ended: the time limit is the command's, and stops nothing after it. False when a kill
/// came first.
pub(crate) async fn or_stop(kill: &mut KillRx, fut: impl Future<Output = ()>) -> bool {
	let stop = async {
		let _ = kill.wait_for(|k| k.is_some_and(|k| k != Kill::Timeout)).await;
	};
	tokio::select! {
		() = fut => true,
		() = stop => false,
	}
}

/// Run file work `f` on the blocking pool, and wait for it unless a kill comes first. `f` then finds its flag set between
/// two files and stops there; what it owns (a hold on a workspace) stays held until it ended.
pub(crate) async fn blocking<T: Send + 'static>(
	kill: &mut KillRx,
	f: impl FnOnce(&AtomicBool) -> T + Send + 'static,
) -> Result<T, Stop> {
	let stop = Arc::new(AtomicBool::new(false));
	let flag = stop.clone();
	let mut work = tokio::task::spawn_blocking(move || f(&flag));
	match or_kill(kill, &mut work).await {
		Ok(r) => r.map_err(|e| Stop::Fail(format!("file work: {e}"))),
		Err(k) => {
			stop.store(true, Ordering::Relaxed);
			// Nothing is written once the job counts as cancelled.
			let _ = work.await;
			Err(k.into())
		}
	}
}

/// [`blocking`] for work that changes no file of the job: a kill leaves it behind.
pub(crate) async fn reading<T: Send + 'static>(
	kill: &mut KillRx,
	f: impl FnOnce() -> T + Send + 'static,
) -> Result<T, Stop> {
	or_kill(kill, tokio::task::spawn_blocking(f))
		.await?
		.map_err(|e| Stop::Fail(format!("file work: {e}")))
}

/// How a stage or command stopped short.
#[derive(Debug)]
pub(crate) enum Stop {
	Kill(Kill),
	Fail(String),
	/// A transfer or a node failed, not the job: another run may succeed.
	Lost(String),
}

impl From<Kill> for Stop {
	fn from(k: Kill) -> Self {
		Stop::Kill(k)
	}
}

/// Where job messages go: to the other node as frames, or (a job run in place) to the client as events.
pub(crate) enum Sink {
	Remote {
		tx: FrameTx,
		dest: String,
		job: JobId,
		seq: u32,
		flow: Arc<Flow>,
		ran: Ran,
		/// Kept for an origin that may take the job up again; it numbers and paces the frames then.
		log: Option<Arc<crate::resume::Log>>,
	},
	Local {
		tx: mpsc::Sender<JobEvent>,
		node: String,
	},
	/// In a keeper: to its folder.
	Tape(crate::keep::Tape),
}

/// What a job's messages said of its command, for the ledger of [`crate::Executor::set_spent`].
#[derive(Default)]
pub(crate) struct Ran {
	began: Option<Instant>,
	/// `None`: it was killed.
	pub code: Option<i32>,
	ms: Option<u64>,
	pub used: Usage,
}

impl Ran {
	fn see(&mut self, m: &JobMsg) {
		match *m {
			JobMsg::Started { .. } => drop(self.began.get_or_insert_with(Instant::now)),
			JobMsg::Exited {
				code,
				ms,
				cpu_ms,
				peak_mb,
				..
			} => (self.code, self.ms, self.used) = (code, Some(ms), Usage { cpu_ms, peak_mb }),
			_ => {}
		}
	}

	/// How long the command ran; `None`: it never began.
	pub fn ms(&self) -> Option<u64> {
		self.ms.or_else(|| Some(self.began?.elapsed().as_millis() as u64))
	}
}

impl Sink {
	/// What its job's command did; `None` for a job run in place.
	pub fn ran(&self) -> Option<&Ran> {
		match self {
			Sink::Remote { ran, .. } => Some(ran),
			Sink::Local { .. } | Sink::Tape(_) => None,
		}
	}

	/// Control frames, or a side that is not paced.
	pub fn remote(tx: FrameTx, dest: &str, job: JobId) -> Self {
		Self::paced(tx, dest, job, Flow::new(false), None)
	}

	/// [`Sink::remote`] paced by `flow`, every frame kept in `log` (made with the same `flow`) until the origin has it.
	pub fn paced(tx: FrameTx, dest: &str, job: JobId, flow: Arc<Flow>, log: Option<Arc<crate::resume::Log>>) -> Self {
		Sink::Remote {
			tx,
			dest: dest.into(),
			job,
			seq: 0,
			flow,
			ran: Ran::default(),
			log,
		}
	}

	/// Its log, if it keeps one.
	pub fn log(&self) -> Option<&Arc<crate::resume::Log>> {
		match self {
			Sink::Remote { log, .. } => log.as_ref(),
			Sink::Local { .. } | Sink::Tape(_) => None,
		}
	}

	/// What the [`os::RUN_MARK`] of its commands begins with: a keeper's job, so that they are found without it.
	fn mark(&self) -> String {
		match self {
			Sink::Tape(t) => t.mark(),
			_ => String::new(),
		}
	}

	/// Send `msg`, once there is room for it when it is [`paced`].
	/// Note what `msg` says of the command, for [`Sink::ran`].
	pub fn saw(&mut self, msg: &JobMsg) {
		if let Sink::Remote { ran, .. } = self {
			ran.see(msg);
		}
	}

	pub async fn send(&mut self, msg: JobMsg) {
		self.saw(&msg);
		match self {
			Sink::Tape(t) => t.put(msg).await,
			Sink::Remote {
				tx,
				dest,
				job,
				log: Some(log),
				..
			} => log.send(tx, dest, *job, msg).await,
			Sink::Remote {
				tx,
				dest,
				job,
				seq,
				flow,
				..
			} => {
				let w = paced(&msg).then(|| weight(&msg));
				if let Some(w) = w {
					flow.wait(|| flow.fits(w)).await;
				}
				*seq += 1;
				flow.sent(*seq, w);
				let _ = tx
					.send((
						dest.clone(),
						JobFrame {
							job: *job,
							seq: *seq,
							msg,
						},
					))
					.await;
			}
			Sink::Local { tx, node } => {
				if let Some(ev) = to_event(node, 0, msg) {
					let _ = tx.send(ev).await;
				}
			}
		}
	}
}

/// The client's view of an executor message about the command (the executor's frame `seq`), if it has one.
pub(crate) fn to_event(node: &str, seq: u32, msg: JobMsg) -> Option<JobEvent> {
	match msg {
		JobMsg::Started { stage, .. } => Some(JobEvent::Started {
			node: node.into(),
			stage,
		}),
		JobMsg::Output { stream, data } => Some(JobEvent::Output {
			stream,
			data_b64: base64::engine::general_purpose::STANDARD.encode(data),
			seq,
		}),
		JobMsg::Exited {
			code,
			signal,
			ms,
			cpu_ms,
			peak_mb,
		} => Some(JobEvent::Exited {
			code,
			signal,
			ms,
			cpu_ms,
			peak_mb,
		}),
		_ => None,
	}
}

/// Send `path` (exactly `size` bytes) as `Blob`s; the receiver checks the hash.
pub(crate) async fn send_file(sink: &mut Sink, root: &Path, path: &str, size: u64) -> std::io::Result<()> {
	let mut f = tokio::fs::File::from_std(crate::fsx::open_nofollow(&root.join(path))?);
	let mut left = size;
	let mut offset = 0;
	loop {
		let n = left.min(BLOB_CHUNK as u64) as usize;
		let mut data = vec![0; n];
		f.read_exact(&mut data).await?;
		left -= n as u64;
		sink.send(JobMsg::Blob {
			path: path.into(),
			offset,
			data,
			last: left == 0,
		})
		.await;
		offset += n as u64;
		if left == 0 {
			return Ok(());
		}
	}
}

/// Number of CPUs here.
pub(crate) fn ncpus() -> u32 {
	std::thread::available_parallelism().map_or(1, |n| n.get() as u32)
}

/// The CPUs that this process may use now. Another program can take some for itself at any time (a cpuset for a VM), and
/// `taskset` fails when none of its list is left.
pub(crate) fn cpus() -> Vec<usize> {
	let status = std::fs::read_to_string("/proc/self/status").unwrap_or_default();
	let list = status.lines().find_map(|l| l.strip_prefix("Cpus_allowed_list:"));
	list.and_then(parse_cpus)
		.unwrap_or_else(|| (0..ncpus() as usize).collect())
}

/// `8-15,24` as numbers.
fn parse_cpus(list: &str) -> Option<Vec<usize>> {
	let mut all = Vec::new();
	for part in list.trim().split(',') {
		let (from, to) = part.split_once('-').unwrap_or((part, part));
		all.extend(from.parse().ok()?..=to.parse::<usize>().ok()?);
	}
	(!all.is_empty()).then_some(all)
}

/// `taskset` list of `n` CPUs from place `first` on, wrapping around the CPUs there are.
pub(crate) fn cpu_list(first: u32, n: u32) -> String {
	let all = cpus();
	let some = all
		.iter()
		.cycle()
		.skip(first as usize % all.len())
		.take(all.len().min(n as usize));
	some.map(ToString::to_string).collect::<Vec<_>>().join(",")
}

/// Whether one CPU of a `taskset` list is left.
fn any_left(list: &str) -> bool {
	let now = cpus();
	parse_cpus(list).is_some_and(|l| l.iter().any(|c| now.contains(c)))
}

/// A program on `path_env`, if there is one.
pub(crate) fn which(path_env: &str, prog: &str) -> Option<PathBuf> {
	os::which(prog, path_env)
}

/// The file that `prog` starts on Windows, whose own search finds only `.exe` files: npm's programs are `.cmd` files.
/// `sh`, which starts coding agents, is rarely on `PATH` but always comes with Git. `None` leaves it to the system.
fn windows_program(path_env: &str, prog: &str) -> Option<PathBuf> {
	which(path_env, prog).or_else(|| {
		let near = which(path_env, "git").and_then(|g| Some(g.parent()?.parent()?.join(r"bin\sh.exe")));
		let usual = std::env::var_os("ProgramFiles").map(|p| PathBuf::from(p).join(r"Git\bin\sh.exe"));
		(prog == "sh")
			.then(|| near.into_iter().chain(usual).find(|p| p.is_file()))
			.flatten()
	})
}

/// Words that run shell text given after them, or `None` for `cmd`, which takes the text as written (see
/// `os::shell`). Unix always uses `sh`; on Windows `jobs.shell` decides (`auto` is `cmd`).
fn shell_words(kind: JobShell) -> Option<Vec<String>> {
	let words = |w: &[&str]| Some(w.iter().map(|s| s.to_string()).collect());
	if cfg!(unix) {
		return words(&["sh", "-c"]);
	}
	match kind {
		JobShell::Auto | JobShell::Cmd => None,
		JobShell::Powershell => words(&["powershell", "-NoProfile", "-NonInteractive", "-Command"]),
		JobShell::Sh => words(&["sh", "-c"]),
	}
}

/// Limits and environment shared by every command of a job.
pub(crate) struct Launch<'a> {
	pub path_env: &'a str,
	pub nice: i32,
	pub cpus: Option<String>,
	pub jobs: u32,
	/// The most memory its scope gives the command, where it runs in one.
	pub mem_mb: Option<u64>,
	pub env: &'a BTreeMap<String, String>,
	/// Run the command in this sandbox (only the job's own command, never a runner stage).
	pub sandbox: Option<&'a Sandbox>,
	/// What runs a job's shell text on Windows.
	pub shell: JobShell,
}

impl Launch<'_> {
	/// The job's shell text: `sh -c TEXT` on Unix (through `command_in_cgroup`), on Windows what `jobs.shell` says.
	pub fn shell_in_cgroup(&self, text: &str, dir: &Path, cg: Option<&os::CgroupKill>) -> (Command, Option<PathBuf>) {
		match shell_words(self.shell) {
			Some(mut w) => {
				w.push(text.into());
				self.command_in_cgroup(&w.iter().map(String::as_str).collect::<Vec<_>>(), dir, cg)
			}
			None => (self.plain(os::shell(Path::new("sh"), text), dir, false), None),
		}
	}

	/// A configured command (a runner stage, a probe): `sh -c TEXT` on Unix (through `command`), `cmd` on Windows.
	pub fn config_shell(&self, text: &str, dir: &Path) -> Command {
		self.config_shell_in_cgroup(text, dir, None).0
	}

	/// [`Launch::config_shell`], optionally wrapped in a per-job systemd scope for `cgroup.kill`.
	pub fn config_shell_in_cgroup(
		&self,
		text: &str,
		dir: &Path,
		cg: Option<&os::CgroupKill>,
	) -> (Command, Option<PathBuf>) {
		if cfg!(unix) {
			self.command_in_cgroup(&["sh", "-c", text], dir, cg)
		} else {
			(self.plain(os::shell(Path::new("sh"), text), dir, false), None)
		}
	}

	/// The variables every command of the job gets: the build parallelism, a few of the daemon's own (on Windows
	/// also those programs cannot start without, see `os::KEEP_ENV`) and `PATH`.
	fn base_env(&self) -> Vec<(&'static str, String)> {
		let n = self.jobs.to_string();
		let mut base: Vec<(&str, String)> = [
			"CARGO_BUILD_JOBS",
			"CMAKE_BUILD_PARALLEL_LEVEL",
			"RAYON_NUM_THREADS",
			"OMP_NUM_THREADS",
		]
		.map(|k| (k, n.clone()))
		.to_vec();
		base.push(("MAKEFLAGS", format!("-j{n}")));
		for k in os::KEEP_ENV {
			if let Ok(v) = std::env::var(k) {
				base.push((k, v));
			}
		}
		base.push(("PATH", self.path_env.into()));
		base
	}

	/// `c` in `dir` with a clean environment (`base_env` and the job's), its output piped, in its own process
	/// group unless `setsid` starts it (which would fork when started as a group leader).
	fn plain(&self, mut c: std::process::Command, dir: &Path, setsid: bool) -> Command {
		c.current_dir(dir).env_clear().envs(self.base_env()).envs(self.env);
		c.stdin(Stdio::null()).stdout(Stdio::piped()).stderr(Stdio::piped());
		if !setsid {
			os::own_group(&mut c);
		}
		Command::from(c)
	}

	/// `words` wrapped in `setsid`, `nice`, `ionice` and `taskset` (each when present; Unix only), in a session of
	/// its own (or else its own process group), with a clean environment.
	#[cfg(test)]
	pub fn command(&self, words: &[&str], dir: &Path) -> Command {
		self.command_in_cgroup(words, dir, None).0
	}

	/// `words` wrapped in `setsid`, `nice`, `ionice` and `taskset` (each when present; Unix only), in a session of
	/// its own (or else its own process group), with a clean environment. When `cg` is set and the job is not in
	/// podman, wraps the command in a transient systemd scope and returns that scope's cgroup folder for
	/// `cgroup.kill`. The session lets a kill find what left the group (`os::kill_marked`). In a sandbox, the job's
	/// variables are set only inside it, and the programs on this machine start in `/`, out of the workspace's reach;
	/// the sandbox ends everything in it with itself.
	pub fn command_in_cgroup(
		&self,
		words: &[&str],
		dir: &Path,
		cg: Option<&os::CgroupKill>,
	) -> (Command, Option<PathBuf>) {
		// Podman manages its own container cgroup through conmon; never wrap podman in a job scope.
		let cg = cg.filter(|_| self.sandbox.is_none_or(Sandbox::uses_mark));
		let mut all: Vec<String> = Vec::new();
		let scope_dir = if let Some(cg) = cg {
			let unit = cg.unit();
			let sh = which(self.path_env, "sh").unwrap_or_else(|| "/bin/sh".into());
			all.extend([
				cg.systemd_run.to_string_lossy().into_owned(),
				"--user".into(),
				"--scope".into(),
				"--quiet".into(),
				"--collect".into(),
				format!("--unit={unit}"),
			]);
			if let Some(m) = self.mem_mb {
				all.push(format!("--property=MemoryMax={m}M"));
				all.push("--property=MemorySwapMax=0".into());
			}
			all.extend([
				"--".into(),
				// Proof the scope started: without it, `run_scoped` runs the command again unwrapped.
				sh.to_string_lossy().into_owned(),
				"-c".into(),
				r#"[ -f "$0" ] && echo >>"$0" && exec "$@""#.into(),
				cg.started_token(&cg.scope_dir(&unit)).to_string_lossy().into_owned(),
			]);
			if self.sandbox.is_none() {
				// systemd-run needs the daemon's D-Bus variables; `env` strips them (or restores the job's) after exec.
				all.push(cg.env_prog.to_string_lossy().into_owned());
				for k in ["XDG_RUNTIME_DIR", "DBUS_SESSION_BUS_ADDRESS", "INVOCATION_ID"] {
					if !self.env.contains_key(k) {
						all.extend(["-u".into(), k.into()]);
					}
				}
				all.push("--".into());
				for k in ["XDG_RUNTIME_DIR", "DBUS_SESSION_BUS_ADDRESS", "INVOCATION_ID"] {
					if let Some(v) = self.env.get(k) {
						all.push(format!("{k}={v}"));
					}
				}
			}
			Some(cg.scope_dir(&unit))
		} else {
			None
		};
		let wrap = |p: &str| which(self.path_env, p).filter(|_| cfg!(unix));
		let setsid = wrap("setsid").filter(|_| self.sandbox.is_none());
		if let Some(p) = &setsid {
			all.push(p.to_string_lossy().into_owned());
		}
		if let Some(p) = wrap("nice") {
			all.extend([p.to_string_lossy().into_owned(), "-n".into(), self.nice.to_string()]);
		}
		if let Some(p) = wrap("ionice") {
			all.extend([p.to_string_lossy().into_owned(), "-c3".into()]);
		}
		if let (Some(p), Some(c)) = (wrap("taskset"), self.cpus.as_ref().filter(|c| any_left(c))) {
			all.extend([p.to_string_lossy().into_owned(), "-c".into(), c.clone()]);
		}
		let cmd = match self.sandbox {
			None => {
				all.extend(words.iter().map(|w| w.to_string()));
				let found = windows_program(self.path_env, &all[0]).filter(|_| cfg!(windows));
				let mut c = std::process::Command::new(found.as_deref().unwrap_or(Path::new(&all[0])));
				c.args(&all[1..]);
				let mut cmd = self.plain(c, dir, setsid.is_some());
				if scope_dir.is_some() {
					// systemd-run always talks to the daemon's user bus, never a variable from the job spec.
					for k in ["XDG_RUNTIME_DIR", "DBUS_SESSION_BUS_ADDRESS"] {
						match std::env::var_os(k) {
							Some(v) if !v.is_empty() => {
								cmd.env(k, v);
							}
							_ => {
								cmd.env_remove(k);
							}
						}
					}
				}
				cmd
			}
			Some(sb) => {
				all.extend(sb.wrap(self, words, dir, &self.base_env()));
				let mut c = std::process::Command::new(&all[0]);
				c.args(&all[1..]).current_dir("/").env("PATH", self.path_env);
				if !sb.uses_mark() {
					c.env_remove(os::RUN_MARK);
				}
				c.stdin(Stdio::null()).stdout(Stdio::piped()).stderr(Stdio::piped());
				os::own_group(&mut c);
				Command::from(c)
			}
		};
		(cmd, scope_dir)
	}
}

/// How long a killed job's root processes have to end, after each signal.
#[cfg(unix)]
const ROOT_END: Duration = Duration::from_secs(5);

fn kill_group(pid: Option<u32>) {
	if let Some(p) = pid {
		os::kill_tree(p);
	}
}

/// Stop what a job still runs as root in its process group (through sudo or doas) after [`kill_group`]: only root may
/// signal it. It is asked to end first, since it may be a package manager, and killed [`ROOT_END`] later. Where neither
/// allows `kill` it runs on, and the job's output says so.
#[cfg(unix)]
async fn end_root(pid: Option<u32>, sink: &mut Sink) {
	let Some(pid) = pid else { return };
	let foreign = || os::group_is_foreign(pid) == Some(true);
	// While a process of this user is on its way out, the group does not count as root's.
	let own = async {
		while os::group_is_foreign(pid) == Some(false) {
			tokio::time::sleep(Duration::from_millis(20)).await;
		}
	};
	let _ = tokio::time::timeout(Duration::from_secs(1), own).await;
	if !foreign() {
		return;
	}
	let kill = async |by: &str, args: &[&str]| {
		let mut c = Command::new(by);
		c.args(["-n", "kill"]).args(args).kill_on_drop(true);
		c.stdin(Stdio::null()).stdout(Stdio::null()).stderr(Stdio::null());
		let done = tokio::time::timeout(ROOT_END, c.status()).await;
		done.is_ok_and(|r| r.is_ok_and(|s| s.success()))
	};
	let mut by = None;
	for b in ["sudo", "doas"] {
		if by.is_none() && kill(b, &["-l"]).await {
			by = Some(b);
		}
	}
	for (by, signal) in by.into_iter().flat_map(|b| [(b, "TERM"), (b, "KILL")]) {
		// The exit code says little: BusyBox sends the signal and fails over the `--`, without which some versions of
		// procps read `-123` as `-1`, every process.
		kill(by, &["-s", signal, "--", &format!("-{pid}")]).await;
		let gone = async {
			while foreign() {
				tokio::time::sleep(Duration::from_millis(100)).await;
			}
		};
		if tokio::time::timeout(ROOT_END, gone).await.is_ok() {
			return;
		}
	}
	if foreign() {
		tracing::warn!("an ended job still runs a command as root (process group {pid})");
		let note = sink.send(JobMsg::Output {
			stream: Stream::Stderr,
			data: b"shared-compute: a command of this job still runs as root: no rule allows kill here\n".to_vec(),
		});
		let _ = tokio::time::timeout(Duration::from_secs(1), note).await;
	}
}

fn reader<R: AsyncRead + Unpin + Send + 'static>(
	r: Option<R>,
	stream: Stream,
	tx: mpsc::Sender<(Stream, Vec<u8>)>,
) -> tokio::task::JoinHandle<()> {
	tokio::spawn(async move {
		let Some(mut r) = r else { return };
		let mut buf = vec![0; OUTPUT_CHUNK];
		while let Ok(n) = r.read(&mut buf).await {
			if n == 0 || tx.send((stream, buf[..n].to_vec())).await.is_err() {
				break;
			}
		}
	})
}

/// How long a chunk of output waits for more.
const LINGER: Duration = Duration::from_millis(2);

/// A command's output. What comes within [`LINGER`] goes as one chunk: each frame is signed and sealed, whatever its
/// size, and a pipe may hold one page (Linux, a user with many pipes).
struct Joined {
	rx: mpsc::Receiver<(Stream, Vec<u8>)>,
	/// The chunk being made, and when it goes.
	next: Option<(Stream, Vec<u8>)>,
	goes: tokio::time::Instant,
}

impl Joined {
	fn new(rx: mpsc::Receiver<(Stream, Vec<u8>)>) -> Self {
		let (next, goes) = (None, tokio::time::Instant::now());
		Self { rx, next, goes }
	}

	/// Cancel safe: what is taken is kept in `self`.
	async fn recv(&mut self) -> Option<(Stream, Vec<u8>)> {
		if self.next.is_none() {
			self.next = Some(self.rx.recv().await?);
			self.goes = tokio::time::Instant::now() + LINGER;
		}
		while self.next.as_ref().is_some_and(|(_, d)| d.len() < OUTPUT_CHUNK)
			&& let Ok(Some((s, more))) = tokio::time::timeout_at(self.goes, self.rx.recv()).await
		{
			match &mut self.next {
				Some((stream, data)) if s == *stream && data.len() + more.len() <= OUTPUT_CHUNK => data.extend(more),
				next => {
					self.goes = tokio::time::Instant::now() + LINGER;
					return next.replace((s, more));
				}
			}
		}
		self.next.take()
	}
}

/// A panic around a running command must not leave the command behind.
struct KillOnPanic(Option<u32>, Option<PathBuf>);

impl Drop for KillOnPanic {
	fn drop(&mut self) {
		if std::thread::panicking() {
			if let Some(dir) = &self.1 {
				os::kill_cgroup(dir);
			}
			kill_group(self.0);
		}
	}
}

/// Run one command to its end, streaming its output. The whole process group is killed when the command ends
/// (so a leftover background child cannot hold the pipes open). When `cgroup` is set, a kill writes `1` to
/// `cgroup.kill` first so even double-forked, `setsid`, clean-environment processes die; the process group kill and
/// mark sweep still run afterwards. With `marked`, the command starts with [`os::RUN_MARK`] and a kill also ends
/// what left the group: every process still carrying this command's mark or in its session (`os::kill_marked`). A
/// normal end leaves those, so a runner's `start` stage may leave a VM running. Podman jobs pass `marked = false`
/// and `cgroup = None`, so `conmon` keeps running until `Sandbox::cleanup` removes the container. `used` gets what the
/// command used, up to its time limit too.
pub(crate) async fn run_cmd(
	mut cmd: Command,
	sink: &mut Sink,
	kill: &mut KillRx,
	marked: bool,
	cgroup: Option<PathBuf>,
	used: Option<&mut Usage>,
) -> Result<(Option<i32>, Option<i32>), Stop> {
	let mark = marked.then(|| format!("{}{}", sink.mark(), sc_proto::MsgId::random()));
	if let Some(m) = &mark {
		cmd.env(os::RUN_MARK, m);
	}
	let mut child = cmd.spawn().map_err(|e| Stop::Fail(format!("cannot start: {e}")))?;
	let pid = child.id();
	let _panics = KillOnPanic(pid, cgroup.clone());
	let (otx, orx) = mpsc::channel(8);
	let mut orx = Joined::new(orx);
	let readers = [
		reader(child.stdout.take(), Stream::Stdout, otx.clone()),
		reader(child.stderr.take(), Stream::Stderr, otx),
	];
	let mut stopped = None;
	let mut meter = Meter::new(pid.filter(|_| used.is_some()), cgroup.as_deref());
	let status = loop {
		tokio::select! {
			// Before the command is reaped, which takes what it used away.
			() = meter.end(), if meter.sees_end() => meter.last(),
			() = meter.due() => meter.read().await,
			Some((stream, data)) = orx.recv() => {
				sc_config::fault::inject("job");
				let send = sink.send(JobMsg::Output { stream, data });
				tokio::pin!(send);
				// A reader that does not read must not hold back a kill: the next turn takes it.
				let why = or_kill(kill, &mut send).await.err();
				if why == Some(Kill::Timeout) {
					meter.last();
					if matches!(child.try_wait(), Ok(Some(_))) {
						meter.reaped();
						or_stop(kill, send).await;
					}
				}
			}
			st = child.wait(), if !meter.sees_end() => break st,
			k = killed(kill) => {
				if k == Kill::Timeout {
					meter.read().await;
				}
				// The limit is the command's: one that comes after its end stops nothing.
				if k == Kill::Timeout && let Ok(Some(st)) = child.try_wait() {
					break Ok(st);
				}
				stopped = Some(k);
				let cg_killed = cgroup.as_deref().is_some_and(os::kill_cgroup);
				if cg_killed {
					tracing::debug!("killed job cgroup via cgroup.kill");
				}
				kill_group(pid);
				// Retry once after kill_group in case systemd-run created the scope mid-kill.
				if !cg_killed && let Some(dir) = cgroup.as_deref() {
					let _ = os::kill_cgroup(dir);
				}
				if let (Some(p), Some(m)) = (pid, mark.as_deref()) {
					let mark = format!("{}={m}", os::RUN_MARK);
					let n = tokio::task::spawn_blocking(move || os::kill_marked(p, &mark)).await.unwrap_or(0);
					if n > 0 {
						tracing::info!("killed {n} processes that had left the job's process group");
					}
				}
				#[cfg(unix)]
				{
					// `sudo` itself may be the child, so its end is not waited for without a limit.
					let _ = tokio::time::timeout(Duration::from_secs(1), child.wait()).await;
					end_root(pid, sink).await;
				}
				break child.wait().await;
			}
		}
	};
	if let Some(u) = used {
		*u = meter.used;
	}
	kill_group(pid);
	#[cfg(unix)]
	if stopped.is_none() {
		end_root(pid, sink).await;
	}
	// The rest of the output. A process that left the group may hold the pipes open or go on writing: 2 s of waiting
	// for more, and what the pipes and the queue can hold, are its bounds. A slow link has no part in them.
	let (mut wait, mut left) = (Duration::from_secs(2), DRAIN_BYTES);
	while left > 0 {
		let t = Instant::now();
		let Ok(Some((stream, data))) = tokio::time::timeout(wait, orx.recv()).await else {
			break;
		};
		wait = wait.saturating_sub(t.elapsed());
		left = left.saturating_sub(data.len());
		let send = sink.send(JobMsg::Output { stream, data });
		if stopped.is_some() {
			let _ = tokio::time::timeout(wait, send).await;
		} else if !or_stop(kill, send).await {
			break;
		}
	}
	for r in readers {
		r.abort();
	}
	// A kill after the command's end counts too, since output may be missing; the time limit does not.
	let after = kill.borrow().filter(|k| *k != Kill::Timeout);
	if let Some(k) = stopped.or(after) {
		return Err(Stop::Kill(k));
	}
	let st = status.map_err(|e| Stop::Fail(format!("waiting for the command: {e}")))?;
	Ok((st.code(), os::exit_signal(&st)))
}

/// Fill `{name}` placeholders in one pass, so text a value brings in is never filled again.
pub(crate) fn fill(t: &str, vars: &[(&str, &str)]) -> String {
	let mut out = String::new();
	let mut rest = t;
	while let Some(i) = rest.find('{') {
		out.push_str(&rest[..i]);
		let after = &rest[i + 1..];
		match vars
			.iter()
			.find(|(k, _)| after.strip_prefix(k).is_some_and(|r| r.starts_with('}')))
		{
			Some((k, v)) => {
				out.push_str(v);
				rest = &after[k.len() + 1..];
			}
			None => {
				out.push('{');
				rest = after;
			}
		}
	}
	out.push_str(rest);
	out
}

/// One job's command, ready to run in `root`.
pub(crate) struct Job<'a> {
	pub launch: Launch<'a>,
	pub root: &'a Path,
	pub cwd: &'a str,
	pub argv: &'a [String],
	pub shell: Option<&'a str>,
	pub name: String,
	pub runner: Option<&'a CapabilityConfig>,
}

fn describe(code: Option<i32>, signal: Option<i32>) -> String {
	match (code, signal) {
		(Some(c), _) => format!("exit {c}"),
		(_, Some(s)) => format!("killed by signal {s}"),
		_ => "ended".into(),
	}
}

/// Run the job: directly, or through its runner's stages (`start` when the probe says the environment is down,
/// `sync_in`, `run`, `sync_out`). Sends `Started` for each step, `Output`, and `Exited` for the command.
/// With `cg`, each command that is not in podman runs in a cgroup v2 scope of its own.
pub(crate) async fn execute_with(
	j: &Job<'_>,
	sink: &mut Sink,
	kill: &mut KillRx,
	cg: Option<&os::CgroupKill>,
) -> Result<Option<i32>, Stop> {
	let cwd = crate::fsx::make_dir(j.root, j.cwd).map_err(|e| Stop::Fail(format!("cwd: {e:#}")))?;
	let words: Vec<&str> = match j.shell {
		Some(s) => vec!["sh", "-c", s],
		None => j.argv.iter().map(String::as_str).collect(),
	};
	let Some((cap, r)) = j.runner.and_then(|c| Some((c, c.runner.as_ref()?))) else {
		if let Some(sb) = j.launch.sandbox {
			sb.prepare().await.map_err(Stop::Fail)?;
		}
		sink.send(JobMsg::Started {
			runner: None,
			stage: None,
		})
		.await;
		let t = Instant::now();
		let build = |cg| match j.shell {
			Some(s) => j.launch.shell_in_cgroup(s, &cwd, cg),
			None => j.launch.command_in_cgroup(&words, &cwd, cg),
		};
		let marked = j.launch.sandbox.is_none_or(Sandbox::uses_mark);
		let mut used = Usage::default();
		// Podman's processes are not the command's.
		let meter = marked.then_some(&mut used);
		let r = run_scoped(build, cg, sink, kill, marked, j.launch.mem_mb, meter).await;
		if let Some(sb) = j.launch.sandbox {
			sb.cleanup().await;
		}
		if matches!(r, Err(Stop::Kill(Kill::Timeout))) && used != Usage::default() {
			exited(sink, kill, (None, None), t, used).await?;
		}
		let (code, signal) = r?;
		if code == Some(125)
			&& let Some(sb) = j.launch.sandbox
		{
			sb.prepare().await.map_err(Stop::Fail)?;
		}
		return exited(sink, kill, (code, signal), t, used).await.map(|()| code);
	};
	// `{cwd}` goes into stage text as it is: only characters no shell reads specially.
	if !runner_safe(j.cwd) {
		return Err(Stop::Fail(format!(
			"cwd {:?} has characters a runner cannot take (only A-Z a-z 0-9 . _ - /)",
			j.cwd
		)));
	}
	let cmd = j.shell.map_or_else(|| j.argv.join(" "), str::to_string);
	let sh_text = match j.shell {
		Some(s) => s.to_string(),
		None => shlex::try_join(words.iter().copied()).map_err(|e| Stop::Fail(format!("command: {e}")))?,
	};
	let cmd_sh = shlex::try_quote(&sh_text)
		.map_err(|e| Stop::Fail(format!("command: {e}")))?
		.into_owned();
	let workdir = j.root.to_string_lossy();
	let vars = [
		("workdir", &*workdir),
		("name", &j.name),
		("cwd", j.cwd),
		("cmd", &cmd),
		("cmd_sh", &cmd_sh),
	];
	let st = Stage {
		j,
		cap: &cap.id,
		vars: &vars,
		cg,
	};
	if let Some(probe) = &cap.probe
		&& !probe_ok(&j.launch, probe, j.root).await
	{
		match &r.start {
			Some(s) => must("start", st.run("start", s, sink, kill).await?)?,
			None => return Err(Stop::Fail(format!("{} is down and its runner has no start", cap.id))),
		}
	}
	if let Some(s) = &r.sync_in {
		must("sync_in", st.run("sync_in", s, sink, kill).await?)?;
	}
	let t = Instant::now();
	let (code, signal) = st.run("run", &r.run, sink, kill).await?;
	// The stage may have run it on another machine.
	exited(sink, kill, (code, signal), t, Usage::default()).await?;
	if let Some(s) = &r.sync_out {
		must("sync_out", st.run("sync_out", s, sink, kill).await?)?;
	}
	Ok(code)
}

/// Say how the command that began at `t` ended. It may wait behind output sent again to a reader that is paused, so a
/// kill ends the wait.
async fn exited(
	sink: &mut Sink,
	kill: &mut KillRx,
	(code, signal): (Option<i32>, Option<i32>),
	t: Instant,
	Usage { cpu_ms, peak_mb }: Usage,
) -> Result<(), Stop> {
	let end = JobMsg::Exited {
		code,
		signal,
		ms: t.elapsed().as_millis() as u64,
		cpu_ms,
		peak_mb,
	};
	if or_stop(kill, sink.send(end)).await {
		return Ok(());
	}
	Err(Stop::Kill(kill.borrow().unwrap_or(Kill::Cancel)))
}

/// A relative path whose segments are only `[A-Za-z0-9._-]` (empty: the root).
fn runner_safe(cwd: &str) -> bool {
	cwd.is_empty()
		|| cwd.split('/').all(|s| {
			!s.is_empty()
				&& s.chars()
					.all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-'))
		})
}

fn must(name: &str, (code, signal): (Option<i32>, Option<i32>)) -> Result<(), Stop> {
	match code {
		Some(0) => Ok(()),
		_ => Err(Stop::Fail(format!("{name}: {}", describe(code, signal)))),
	}
}

struct Stage<'a> {
	j: &'a Job<'a>,
	cap: &'a str,
	vars: &'a [(&'a str, &'a str)],
	cg: Option<&'a os::CgroupKill>,
}

impl Stage<'_> {
	async fn run(
		&self,
		name: &str,
		template: &str,
		sink: &mut Sink,
		kill: &mut KillRx,
	) -> Result<(Option<i32>, Option<i32>), Stop> {
		sink.send(JobMsg::Started {
			runner: Some(self.cap.into()),
			stage: Some(name.into()),
		})
		.await;
		let text = fill(template, self.vars);
		let build = |cg| self.j.launch.config_shell_in_cgroup(&text, self.j.root, cg);
		run_scoped(build, self.cg, sink, kill, true, None, None).await
	}
}

/// A start token, removed however its command's run ends: a cancelled job task too.
struct Token(PathBuf);

impl Drop for Token {
	fn drop(&mut self) {
		let _ = std::fs::remove_file(&self.0);
	}
}

/// Set once a job ran without its scope, so the log says so once.
static UNSCOPED: AtomicBool = AtomicBool::new(false);

/// [`run_cmd`] for a command `build` puts in a job scope. When the user manager is gone, or `systemd-run` never
/// reached the command, the command runs (again) without a scope, with the process group kill and the mark sweep:
/// a job never fails because of its scope. Where the scope holds it to `mem_mb` and the kernel ended something for
/// memory meanwhile, a line on its stderr names the cap.
async fn run_scoped<'c>(
	build: impl Fn(Option<&'c os::CgroupKill>) -> (Command, Option<PathBuf>),
	cg: Option<&'c os::CgroupKill>,
	sink: &mut Sink,
	kill: &mut KillRx,
	marked: bool,
	mem_mb: Option<u64>,
	mut used: Option<&mut Usage>,
) -> Result<(Option<i32>, Option<i32>), Stop> {
	let alive = cg.filter(|c| c.alive());
	let (cmd, scope) = build(alive);
	if let (Some(scope), Some(c)) = (scope, alive) {
		let token = c.started_token(&scope);
		// The daemon's own handle sees the wrapper's write even when the job deletes the path.
		let file = std::fs::OpenOptions::new()
			.read(true)
			.append(true)
			.create_new(true)
			.open(&token);
		if let Ok(file) = file {
			let _token = Token(token);
			let ended = c.oom_kills();
			let r = run_cmd(cmd, sink, kill, marked, Some(scope), used.as_deref_mut()).await;
			let started = file.metadata().ok().is_none_or(|m| m.len() > 0);
			// The scope's own count goes with it; its slice's covers other scopes too, so only a failed job is told.
			if let (Some(m), true) = (
				mem_mb,
				matches!(r, Ok((code, _)) if code != Some(0)) && c.oom_kills() > ended,
			) {
				let note = format!(
					"shared-compute: the kernel ended a process for memory during this job, which gets the {m} MB it \
					 asked for and no more here (jobs.enforce_mem)\n"
				);
				sink.send(JobMsg::Output {
					stream: Stream::Stderr,
					data: note.into_bytes(),
				})
				.await;
			}
			if started || matches!(r, Err(Stop::Kill(_))) {
				return r;
			}
		}
	} else if alive.is_some() || cg.is_none() {
		return run_cmd(cmd, sink, kill, marked, None, used).await;
	}
	if !UNSCOPED.swap(true, Ordering::Relaxed) {
		tracing::warn!("systemd-run could not start a job scope: jobs run without cgroup kills until it can");
	}
	run_cmd(build(None).0, sink, kill, marked, None, used).await
}

/// Whether a capability's probe says it is up (exit 0 within 30 s).
async fn probe_ok(launch: &Launch<'_>, probe: &str, dir: &Path) -> bool {
	let mut cmd = launch.config_shell(probe, dir);
	cmd.stdout(Stdio::null()).stderr(Stdio::null()).kill_on_drop(true);
	let Ok(mut child) = cmd.spawn() else { return false };
	matches!(tokio::time::timeout(Duration::from_secs(30), child.wait()).await, Ok(Ok(s)) if s.success())
}

/// Run a stage's command outside any job (`stop`), with a 10-minute ceiling.
pub(crate) async fn run_plain(launch: &Launch<'_>, text: &str, dir: &Path) -> bool {
	let mut cmd = launch.config_shell(text, dir);
	cmd.stdout(Stdio::null()).stderr(Stdio::null()).kill_on_drop(true);
	let Ok(mut child) = cmd.spawn() else { return false };
	matches!(tokio::time::timeout(Duration::from_secs(600), child.wait()).await, Ok(Ok(s)) if s.success())
}

#[cfg(test)]
mod tests {
	use super::*;

	#[tokio::test]
	async fn waiting_output_goes_as_one_chunk_in_order() {
		let (tx, rx) = mpsc::channel(8);
		let mut j = Joined::new(rx);
		for (s, len, b) in [
			(Stream::Stdout, 4096, 1),
			(Stream::Stdout, 4096, 2),
			(Stream::Stderr, 10, 3),
			(Stream::Stdout, OUTPUT_CHUNK, 4),
			(Stream::Stdout, 1, 5),
		] {
			tx.send((s, vec![b; len])).await.unwrap();
		}
		drop(tx);
		let mut got = Vec::new();
		while let Some((s, d)) = j.recv().await {
			got.push((s == Stream::Stdout, d.len(), d[0], d[d.len() - 1]));
		}
		let all = OUTPUT_CHUNK;
		assert_eq!(
			got,
			[
				(true, 8192, 1, 2),
				(false, 10, 3, 3),
				(true, all, 4, 4),
				(true, 1, 5, 5)
			]
		);
	}

	/// The first limit covers the wait before the command, a new one counts from the command's start.
	#[test]
	fn a_new_limit_counts_from_the_start_of_the_command() {
		let l = limit(5);
		let first = l.borrow().from;
		std::thread::sleep(Duration::from_millis(2));
		l.send_modify(Limit::began);
		assert_eq!(l.borrow().from, first);
		l.send_modify(|l| l.change(9));
		assert!(l.borrow().secs == 9 && l.borrow().from > first);
	}

	#[test]
	fn fill_is_one_pass() {
		let v = [("cwd", "{cmd}"), ("cmd", "echo {cwd}"), ("cmd_sh", "'x'")];
		assert_eq!(
			fill("cd {cwd}; {cmd} {cmd_sh} {other} {", &v),
			"cd {cmd}; echo {cwd} 'x' {other} {"
		);
	}

	#[test]
	fn cpu_lists_wrap() {
		let all = cpus();
		let (total, last) = (all.len() as u32, all[all.len() - 1]);
		assert_eq!(cpu_list(0, 1), all[0].to_string());
		assert_eq!(cpu_list(1, 1), all[1 % all.len()].to_string());
		assert_eq!(
			cpu_list(total - 1, 2),
			if total == 1 {
				last.to_string()
			} else {
				format!("{last},{}", all[0])
			}
		);
		assert_eq!(cpu_list(0, total + 5).split(',').count() as u32, total);
		assert!(any_left(&format!("{},{last}", last + 1)) && !any_left(&(last + 1).to_string()));
		assert_eq!(parse_cpus("\t8-10,24\n"), Some(vec![8, 9, 10, 24]));
		assert_eq!((parse_cpus(""), parse_cpus("a-3")), (None, None));
	}

	#[cfg(unix)]
	#[test]
	fn cgroup_launch_wraps_non_podman_and_skips_podman() {
		let cg = os::CgroupKill {
			systemd_run: PathBuf::from("/usr/bin/systemd-run"),
			slice: PathBuf::from("/sys/fs/cgroup/user.slice/user-1000.slice/user@1000.service/app.slice"),
			env_prog: PathBuf::from("/usr/bin/env"),
			bus: None,
			tag: String::new(),
		};
		let env = BTreeMap::from([(
			"DBUS_SESSION_BUS_ADDRESS".to_string(),
			"unix:path=/tmp/evil".to_string(),
		)]);
		let plain = Launch {
			path_env: "/usr/bin:/bin",
			nice: 10,
			cpus: None,
			jobs: 1,
			mem_mb: Some(512),
			env: &env,
			sandbox: None,
			shell: Default::default(),
		};
		let (cmd, scope) = plain.command_in_cgroup(&["echo", "hi"], Path::new("/tmp"), Some(&cg));
		let scope = scope.expect("plain job gets a scope");
		assert_eq!(scope.parent(), Some(cg.slice.as_path()));
		let std = cmd.as_std();
		assert_eq!(std.get_program(), "/usr/bin/systemd-run");
		let args: Vec<String> = std.get_args().map(|a| a.to_string_lossy().into_owned()).collect();
		assert!(args.starts_with(&["--user".into(), "--scope".into(), "--quiet".into(), "--collect".into()]));
		assert!(
			args.iter()
				.any(|a| a.starts_with(&format!("--unit={}", os::JOB_SCOPE_PREFIX)))
		);
		assert!(
			args.windows(3)
				.any(|w| w == ["--property=MemoryMax=512M", "--property=MemorySwapMax=0", "--"]),
			"{args:?}"
		);
		assert!(args.windows(2).any(|w| w == ["-u", "XDG_RUNTIME_DIR"]));
		assert!(args.windows(2).any(|w| w == ["-u", "INVOCATION_ID"]));
		assert!(!args.windows(2).any(|w| w == ["-u", "DBUS_SESSION_BUS_ADDRESS"]));
		assert!(args.iter().any(|a| a == "DBUS_SESSION_BUS_ADDRESS=unix:path=/tmp/evil"));
		// Host-side systemd-run must never inherit the job's hostile DBUS_SESSION_BUS_ADDRESS.
		let dbus_env = std
			.get_envs()
			.find(|(k, _)| *k == "DBUS_SESSION_BUS_ADDRESS")
			.and_then(|(_, v)| v.map(|v| v.to_string_lossy().into_owned()));
		assert_ne!(dbus_env.as_deref(), Some("unix:path=/tmp/evil"));

		// Bubblewrap gets a scope too.
		let bwrap = Sandbox::new(
			crate::sandbox::Backend::Bwrap("/usr/bin/bwrap".into()),
			&sc_config::SandboxConfig::default(),
			Path::new("/w/ws"),
			JobId([0; 16]),
		);
		let bwrap_launch = Launch {
			sandbox: Some(&bwrap),
			..plain
		};
		let (bcmd, bscope) = bwrap_launch.command_in_cgroup(&["echo", "hi"], Path::new("/w/ws"), Some(&cg));
		assert!(bscope.is_some(), "bwrap job gets a scope");
		assert_eq!(bcmd.as_std().get_program(), "/usr/bin/systemd-run");

		// Podman manages its own container cgroup and is never wrapped in a job scope.
		let podman = Sandbox::new(
			crate::sandbox::Backend::Podman("/usr/bin/podman".into()),
			&sc_config::SandboxConfig::default(),
			Path::new("/w/ws"),
			JobId([0; 16]),
		);
		let podman_launch = Launch {
			sandbox: Some(&podman),
			..bwrap_launch
		};
		let (pcmd, pscope) = podman_launch.command_in_cgroup(&["echo", "hi"], Path::new("/w/ws"), Some(&cg));
		assert!(pscope.is_none(), "podman must not get a job scope");
		assert_ne!(pcmd.as_std().get_program(), "/usr/bin/systemd-run");
	}
}
