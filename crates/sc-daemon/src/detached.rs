//! Detached jobs and arrays (DESIGN.md, Jobs, Detached jobs): the daemon owns them, not a client. Each has a folder
//! `<state>/detached/<id>/`:
//! - `head.json`: what `jobs` lists, and each item's job id; kept as long as the job is listed;
//! - `request.json`: the request, its environment included; removed once every job of it ended and its session has
//!   its message, so its absence says that nothing is left to do;
//! - `items.jsonl`: one line for each change of an item, the last one counts;
//! - `log` (`log-INDEX` in an array) and beside it `pos...`: the output, and which frame its last bytes came from.

use crate::api::{self, Reader};
use crate::node::{Node, lock};
use anyhow::{Context, Result, anyhow, bail};
use base64::Engine;
use sc_jobs::{Extra, Files, NotNow, Unstarted};
use sc_proto::api::{ARRAY_MAX, ApiResponse, Detach, JobEvent, JobSummary, NodeStatus, RunRequest};
use sc_proto::{ChatTarget, JobId, MsgId, SessionAddr, Slots, now_ms};
use sc_transport::local::ServerWrite;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::{Notify, OwnedSemaphorePermit, Semaphore, mpsc, watch};
use tokio::task::{JoinHandle, JoinSet};
use tracing::{info, warn};

/// Jobs that place at a time.
const PLACING: usize = 4;
/// How often a waiting job looks for a node: the mesh has no event for a beat that shows new room.
const LOOK: Duration = Duration::from_secs(1);
/// The same while none waits.
const IDLE: Duration = Duration::from_secs(30);
/// A job placed this long ago no longer counts as placing, whatever it waits for there.
const PLACED: Duration = Duration::from_secs(10);
/// Pause before the run after a lost one: this, doubled up to the second.
const RETRY_MS: (u64, u64) = (2_000, 300_000);
/// The same after every node refused the job.
const REFUSED_MS: (u64, u64) = (1_000, 30_000);
/// Times a job may fail before its command began, for a reason that may pass, until it counts as failed.
const STRIKES: u32 = 3;
/// Ended jobs (an array is one) and ended jobs of arrays that stay listed.
const KEEP: (usize, usize) = (1_000, 100_000);
/// Longest item, in bytes: an environment variable holds no more on Linux.
const ITEM_MAX: usize = 100 << 10;
/// A job that runs here counts against the measured room this long: then the measurement shows it.
const YOUNG: Duration = Duration::from_secs(45);
/// Pause between two tries to write down an end, or output (a full disk, too many open files).
const WRITE_AGAIN: Duration = Duration::from_secs(5);
/// How often a followed log is read for more.
const FOLLOW: Duration = Duration::from_millis(200);
/// Bytes of a log in one answer.
const PIECE: usize = 256 << 10;
/// Most jobs of one session named to its successor.
const OF_SESSION: usize = 50;
/// Files a log names as not brought back, and failed items a message names.
const NAMED: usize = 100;
const TOLD: usize = 10;

/// Where an item stands.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum At {
	/// No node has it.
	#[default]
	Waiting,
	/// A node was chosen; its command has not begun as far as this node knows.
	Placed,
	Running,
	Exited,
	Failed,
	Cancelled,
}

impl At {
	fn ended(self) -> bool {
		matches!(self, At::Exited | At::Failed | At::Cancelled)
	}
}

/// One job: a plain one, or one of an array. A line of `items.jsonl` holds all but what this daemon alone knows.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
struct Item {
	i: usize,
	at: At,
	/// The origin keeps a record of this run: the next daemon takes it up.
	held: bool,
	runs: u32,
	node: String,
	code: Option<i32>,
	started_ms: u64,
	ended_ms: u64,
	note: String,
	/// What its last run used (`JobMsg::Exited`).
	cpu_ms: Option<u64>,
	peak_mb: Option<u64>,
	/// A task of this daemon runs it.
	#[serde(skip)]
	live: bool,
	/// The run of that task is counted in `runs`.
	#[serde(skip)]
	counted: bool,
	/// A node took it: no longer refused.
	#[serde(skip)]
	taken: bool,
	#[serde(skip)]
	refusals: u32,
	#[serde(skip)]
	strikes: u32,
}

/// What stays of a job after its end.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
struct Head {
	/// As `jobs` lists it: never the whole command.
	command: String,
	created_ms: u64,
	/// One for each item, in order; the batch's own id for a plain job.
	jobs: Vec<JobId>,
	/// Empty for a plain job.
	items: Vec<String>,
	retries: u32,
	parallel: u32,
	queue_s: Option<u64>,
	tell: Option<SessionAddr>,
}

/// A plain detached job or an array.
struct Batch {
	dir: PathBuf,
	head: Head,
	items: Vec<Item>,
	/// Waiting items by when they may run.
	queue: BTreeSet<(u64, usize)>,
	/// Items with a task.
	active: u32,
	/// What its items run; `None` once it ended.
	req: Option<Arc<RunRequest>>,
	/// Its end could not be told, which is logged once.
	untold: bool,
	files: Arc<Files>,
	/// When it last got a place: the one that waits longest goes first.
	turn: u64,
	/// Why no node takes it now.
	why: String,
	/// Since when it waits with no job of it on a node.
	idle: Option<Instant>,
}

impl Batch {
	fn new(dir: PathBuf, head: Head, req: Option<RunRequest>) -> Self {
		let items = (0..head.jobs.len())
			.map(|i| Item {
				i,
				..Default::default()
			})
			.collect();
		Self {
			dir,
			head,
			items,
			queue: BTreeSet::new(),
			active: 0,
			req: req.map(Arc::new),
			untold: false,
			files: Arc::default(),
			turn: 0,
			why: String::new(),
			idle: None,
		}
	}

	fn array(&self) -> bool {
		!self.head.items.is_empty()
	}

	fn ended(&self) -> bool {
		self.items.iter().all(|i| i.at.ended())
	}

	fn due(&self, now: u64) -> bool {
		self.req.is_some()
			&& (self.head.parallel == 0 || self.active < self.head.parallel)
			&& self.queue.first().is_some_and(|q| q.0 <= now)
	}

	/// Change items and write them down; on an error nothing changed.
	fn set(&mut self, which: &[usize], f: impl Fn(&mut Item)) -> std::io::Result<()> {
		let (mut lines, mut new) = (Vec::new(), Vec::new());
		for &i in which {
			let mut item = self.items[i].clone();
			f(&mut item);
			serde_json::to_writer(&mut lines, &item)?;
			lines.push(b'\n');
			new.push(item);
		}
		// Opened each time: thousands of batches hold no file open.
		let mut file = private(OpenOptions::new().create(true).append(true)).open(self.dir.join("items.jsonl"))?;
		let was = file.metadata()?.len();
		if let Err(e) = file.write_all(&lines) {
			// A torn line would take the next one with it.
			let _ = file.set_len(was);
			return Err(e);
		}
		for item in new {
			let i = item.i;
			self.items[i] = item;
		}
		Ok(())
	}

	fn summary(&self, me: &str, i: usize, reachable: &dyn Fn(&str) -> bool) -> JobSummary {
		let t = &self.items[i];
		let state = match t.at {
			At::Waiting => "waiting",
			At::Placed | At::Running if t.node != me && !reachable(&t.node) => "away",
			At::Placed | At::Running => "running",
			At::Exited => "exited",
			At::Failed => "failed",
			At::Cancelled => "cancelled",
		};
		let mut note = vec![t.note.as_str()];
		if t.at == At::Waiting {
			note.push(&self.why);
		}
		note.retain(|n| !n.is_empty());
		let until = if t.at.ended() { t.ended_ms } else { now_ms() };
		let started_ms = if t.started_ms == 0 {
			self.head.created_ms
		} else {
			t.started_ms
		};
		JobSummary {
			job: self.head.jobs[i].to_string(),
			origin: me.into(),
			executor: t.node.clone(),
			command: self.head.command.clone(),
			state: state.into(),
			code: t.code,
			started_ms,
			ms: until.saturating_sub(started_ms),
			detached: true,
			stays: t.at == At::Waiting || t.held,
			batch: None,
			item: self.head.items.get(i).cloned(),
			attempt: t.runs,
			note: (!note.is_empty()).then(|| note.join("; ")),
			cpu_ms: t.cpu_ms,
			peak_mb: t.peak_mb,
		}
	}

	/// How many items wait, run, exited with 0, exited otherwise, failed and were cancelled.
	fn counts(&self) -> [usize; 6] {
		let mut n = [0; 6];
		for t in &self.items {
			n[match t.at {
				At::Waiting => 0,
				At::Placed | At::Running => 1,
				At::Exited if t.code == Some(0) => 2,
				At::Exited => 3,
				At::Failed => 4,
				At::Cancelled => 5,
			}] += 1;
		}
		n
	}

	/// The counts that are not 0, in words.
	fn told(&self) -> String {
		let words = [
			"waiting",
			"running",
			"exited 0",
			"exited with an error",
			"failed",
			"cancelled",
		];
		let n = self.counts().into_iter().zip(words).filter(|(n, _)| *n > 0);
		n.map(|(n, w)| format!("{n} {w}")).collect::<Vec<_>>().join(", ")
	}

	/// The first item that did not exit with 0, once every item ended.
	fn first_bad(&self) -> Option<&Item> {
		self.items.iter().find(|t| t.at != At::Exited || t.code != Some(0))
	}

	/// The one line of `jobs`: an array's has the counts as its note, and the first failure as its state and code.
	fn line(&self, me: &str, id: JobId, reachable: &dyn Fn(&str) -> bool) -> JobSummary {
		if !self.array() {
			return self.summary(me, 0, reachable);
		}
		let [_, running, ..] = self.counts();
		let (state, code) = match self.first_bad() {
			_ if running > 0 => ("running", None),
			_ if !self.ended() => ("waiting", None),
			None => ("exited", Some(0)),
			Some(t) if t.at == At::Exited => ("exited", t.code),
			Some(t) if t.at == At::Failed => ("failed", None),
			Some(_) => ("cancelled", None),
		};
		let mut note = format!("{} jobs: {}", self.items.len(), self.told());
		if state == "waiting" && !self.why.is_empty() {
			note = format!("{note}; {}", self.why);
		}
		let started = self.items.iter().map(|t| t.started_ms).filter(|t| *t > 0).min();
		let started_ms = started.unwrap_or(self.head.created_ms);
		let until = if self.ended() { self.ended_ms() } else { now_ms() };
		let ended = || self.items.iter().filter(|t| t.at.ended());
		JobSummary {
			job: id.to_string(),
			origin: me.into(),
			command: self.head.command.clone(),
			state: state.into(),
			code,
			started_ms,
			ms: until.saturating_sub(started_ms),
			detached: true,
			// Its jobs that run are listed one by one.
			stays: true,
			note: Some(note),
			cpu_ms: ended().filter_map(|t| t.cpu_ms).reduce(u64::saturating_add),
			peak_mb: ended().filter_map(|t| t.peak_mb).max(),
			..Default::default()
		}
	}

	fn ended_ms(&self) -> u64 {
		self.items.iter().map(|t| t.ended_ms).max().unwrap_or(0)
	}

	/// The message of its end.
	fn message(&self, me: &str, id: JobId) -> String {
		let (id, command) = (id.short(), &self.head.command);
		if !self.array() {
			let t = &self.items[0];
			let how = match (t.at, t.code) {
				(At::Exited, Some(c)) => format!("exited {c} on {}", t.node),
				(At::Failed, _) => format!("failed: {}", t.note),
				_ => "was cancelled".into(),
			};
			let run = if t.runs > 1 {
				format!(" (run {})", t.runs)
			} else {
				String::new()
			};
			let note = if t.at == At::Exited && !t.note.is_empty() {
				format!(" {}.", t.note)
			} else {
				String::new()
			};
			return format!(
				"Detached job {id} ({command}) {how}{run}.{note} `shared-compute jobs log {id}` on {me} shows its output."
			);
		}
		let mut text = format!(
			"Array {id} ({command}) ended, {} jobs: {}.",
			self.items.len(),
			self.told()
		);
		let bad: Vec<String> = self
			.items
			.iter()
			.filter(|t| t.at == At::Failed || (t.at == At::Exited && t.code != Some(0)))
			.take(TOLD)
			.map(|t| {
				let how = match t.code {
					Some(c) if t.at == At::Exited => format!("exited {c}"),
					_ => t.note.clone(),
				};
				let item = sc_config::text::one_line(&self.head.items[t.i], 80);
				format!("\n{} {item}: {how}", self.head.jobs[t.i].short())
			})
			.collect();
		text.push_str(&bad.concat());
		text.push_str(&format!(
			"\n`shared-compute jobs log ID` on {me} shows the output of a job."
		));
		text
	}

	/// What item `i` runs.
	fn request(&self, i: usize) -> Option<RunRequest> {
		let mut req = (**self.req.as_ref()?).clone();
		if let Some(item) = self.head.items.get(i) {
			let literal = sc_config::text::glob_escape(item);
			for w in &mut req.argv {
				*w = w.replace("{}", item);
			}
			for g in &mut req.outputs {
				*g = g.replace("{}", &literal);
			}
			req.env.insert("SC_ITEM".into(), item.clone());
			req.env.insert("SC_INDEX".into(), i.to_string());
			req.env.insert("SC_COUNT".into(), self.items.len().to_string());
		}
		Some(req)
	}

	/// Item `i` goes to `node` now. It is written down first: a run that this daemon does not outlive was one.
	fn goes(&mut self, i: usize, node: &str, held: bool) -> Result<()> {
		if self.items[i].at.ended() {
			bail!("cancelled")
		}
		let more = u32::from(!self.items[i].counted);
		self.set(&[i], |t| {
			(t.at, t.held, t.counted, t.started_ms) = (At::Placed, held, true, now_ms());
			t.runs += more;
			t.node = node.into();
			t.note.clear();
		})
		.context("writing down that the job goes to a node")
	}

	/// The time `--queue` gives, once the batch waited as long with no job of it on a node.
	fn expired(&mut self) -> Option<u64> {
		let (q, idle) = (self.head.queue_s?, self.idle?);
		if idle.elapsed() < Duration::from_secs(q) {
			return None;
		}
		if self.items.iter().any(|t| t.taken) {
			self.idle = None;
			return None;
		}
		Some(q)
	}

	/// The pause before item `i` tries again after `e`, which ended its run before its command began; `None`: it does
	/// not. `started`: the command began. `taken_up`: a daemon before this one placed the run.
	fn again(&mut self, i: usize, e: &anyhow::Error, started: bool, taken_up: bool) -> Option<u64> {
		let array = self.array();
		let t = &mut self.items[i];
		let strike = if let Some(no) = e.downcast_ref::<NotNow>() {
			!no.later
		} else if started || t.at != At::Placed {
			return None;
		} else if disk_full(e) {
			return Some(REFUSED_MS.1);
		} else if e.is::<Unstarted>() && (array || taken_up) {
			// A file that changed since the array's manifest was built, or a daemon that went while it sent the files.
			true
		} else {
			return None;
		};
		t.strikes += u32::from(strike);
		t.refusals += 1;
		(t.strikes < STRIKES).then(|| pause(REFUSED_MS, t.refusals))
	}

	/// Put a lost run's item back in the queue when it has retries left, else end it.
	fn lost(&mut self, i: usize, why: &str) -> std::io::Result<()> {
		let now = now_ms();
		let runs = self.items[i].runs;
		if runs > self.head.retries {
			return self.set(&[i], |t| (t.at, t.note, t.ended_ms) = (At::Failed, why.into(), now));
		}
		self.set(&[i], |t| {
			(t.at, t.note) = (At::Waiting, format!("run {runs}: {why}"));
			t.node.clear();
		})?;
		self.queue.insert((now + pause(RETRY_MS, runs), i));
		Ok(())
	}
}

/// The pause after the `n`th time (from 1).
fn pause((first, most): (u64, u64), n: u32) -> u64 {
	first.saturating_mul(1 << n.saturating_sub(1).min(30)).min(most)
}

/// Room this node's own jobs took or freed on each node since its slots last changed, so a burst does not run into
/// refusals and a job that ended makes room for the next one before the node says so.
#[derive(Default)]
struct Rooms {
	far: HashMap<String, (Slots, i64)>,
	/// Jobs that run on this node: they take no slot of its executor.
	here: HashMap<JobId, Instant>,
}

impl Rooms {
	/// Take what the nodes say now: new words of a node count what it took from here.
	fn see(&mut self, nodes: &[NodeStatus]) {
		for n in nodes {
			let (seen, ours) = self.far.entry(n.info.name.clone()).or_default();
			if *seen != n.info.slots {
				(*seen, *ours) = (n.info.slots.clone(), 0);
			}
		}
	}

	/// Put into `nodes`, as they say they are, what this node knows better.
	fn apply(&mut self, me: &str, nodes: &mut [NodeStatus]) {
		self.see(nodes);
		for n in nodes {
			let s = &mut n.info.slots;
			if n.info.name == me {
				let young = self.here.values().filter(|t| t.elapsed() < YOUNG).count() as u32;
				s.busy = s.busy.saturating_add(self.here.len() as u32);
				s.room = s.room.saturating_sub(young);
				continue;
			}
			let ours = self.far.get(&n.info.name).map_or(0, |f| f.1);
			let more = |v: u32, by: i64| u32::try_from(i64::from(v).saturating_add(by).max(0)).unwrap_or(u32::MAX);
			(s.busy, s.room) = (more(s.busy, ours), more(s.room, -ours));
		}
	}

	fn take(&mut self, me: &str, node: &str, job: JobId) {
		if node == me {
			self.here.insert(job, Instant::now());
		} else if let Some((_, ours)) = self.far.get_mut(node) {
			*ours += 1;
		}
	}

	fn give(&mut self, me: &str, node: &str, job: JobId) {
		if node == me {
			self.here.remove(&job);
		} else if let Some((_, ours)) = self.far.get_mut(node) {
			*ours -= 1;
		}
	}
}

#[derive(Default)]
struct State {
	batches: BTreeMap<JobId, Batch>,
	/// Each job's batch and place in it.
	index: HashMap<JobId, (JobId, usize)>,
	rooms: Rooms,
	turn: u64,
	/// When a job last went to a far node that looked full: see [`pick`].
	tried: Option<Instant>,
}

impl State {
	fn add(&mut self, id: JobId, b: Batch) {
		for (i, j) in b.head.jobs.iter().enumerate() {
			self.index.insert(*j, (id, i));
		}
		self.batches.insert(id, b);
	}
}

/// The detached jobs of this node.
pub(crate) struct Detached {
	dir: PathBuf,
	st: Mutex<State>,
	/// Something may be placed, or ended.
	poke: Notify,
	/// Counts changes of state, for `JobWait`.
	changed: watch::Sender<u64>,
	stopping: AtomicBool,
	placing: Arc<Semaphore>,
	/// Most bytes of one log.
	log_max: u64,
	/// The folders that did not read: a job that nothing here knows may be one of theirs.
	unread: Vec<String>,
}

fn private(o: &mut OpenOptions) -> &mut OpenOptions {
	sc_config::os::private_file(o)
}

/// Write `v` to `p` by rename, mode 600.
fn put(p: &Path, v: &impl Serialize) -> Result<()> {
	let tmp = p.with_extension("tmp");
	let mut f = private(OpenOptions::new().create(true).write(true).truncate(true)).open(&tmp)?;
	f.write_all(&serde_json::to_vec(v)?)?;
	f.sync_all()?;
	fs::rename(&tmp, p)?;
	Ok(())
}

fn read_json<T: serde::de::DeserializeOwned>(p: &Path) -> Result<Option<T>> {
	match fs::read(p) {
		Ok(b) => Ok(Some(
			serde_json::from_slice(&b).with_context(|| format!("reading {}", p.display()))?,
		)),
		Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
		Err(e) => Err(e).with_context(|| format!("reading {}", p.display())),
	}
}

/// Flush the journal of the batch in `dir`.
fn sync(dir: &Path) -> std::io::Result<()> {
	match OpenOptions::new().append(true).open(dir.join("items.jsonl")) {
		Ok(f) => f.sync_data(),
		Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
		Err(e) => Err(e),
	}?;
	// As far as the file system can.
	let _ = sc_config::os::sync_dir(dir);
	Ok(())
}

/// The batch in `dir` as the last daemon left it; `None`: its start was never finished.
fn read_batch(dir: &Path) -> Result<Option<Batch>> {
	let Some(head) = read_json::<Head>(&dir.join("head.json"))? else {
		return Ok(None);
	};
	if head.jobs.is_empty() || !(head.items.is_empty() && head.jobs.len() == 1 || head.items.len() == head.jobs.len()) {
		bail!("{}: a head without its jobs", dir.display())
	}
	let req = read_json::<RunRequest>(&dir.join("request.json"))?;
	let mut b = Batch::new(dir.to_path_buf(), head, req);
	let journal = dir.join("items.jsonl");
	let lines = match fs::read(&journal) {
		Err(e) if e.kind() == std::io::ErrorKind::NotFound => Vec::new(),
		// Never as an empty one: what ended would run again.
		r => r.with_context(|| format!("reading {}", journal.display()))?,
	};
	for t in lines
		.split(|c| *c == b'\n')
		.filter_map(|l| serde_json::from_slice::<Item>(l).ok())
	{
		if let Some(x) = b.items.get_mut(t.i) {
			*x = t;
		}
	}
	if b.req.is_none() {
		for t in b.items.iter_mut().filter(|t| !t.at.ended()) {
			(t.at, t.ended_ms) = (At::Failed, now_ms());
			t.note = "its request is gone from disk, so it cannot run".into();
		}
	}
	// One line for each item from here on, and no half line for the next one to follow.
	let mut out = Vec::new();
	for t in b.items.iter().filter(|t| t.runs > 0 || t.at != At::Waiting) {
		serde_json::to_writer(&mut out, t)?;
		out.push(b'\n');
	}
	let rewrite = || -> std::io::Result<()> {
		let tmp = dir.join("items.tmp");
		let mut f = private(OpenOptions::new().create(true).write(true).truncate(true)).open(&tmp)?;
		f.write_all(&out)?;
		f.sync_all()?;
		fs::rename(&tmp, &journal)
	};
	if out != lines
		&& let Err(e) = rewrite()
	{
		warn!("{} stays as long as it is: {e}", journal.display());
		// A full disk still lets a file shrink.
		let whole = lines.iter().rposition(|c| *c == b'\n').map_or(0, |n| n + 1);
		if whole < lines.len() {
			let f = OpenOptions::new().write(true).open(&journal)?;
			f.set_len(whole as u64)?;
		}
	}
	b.queue = b
		.items
		.iter()
		.filter(|t| t.at == At::Waiting)
		.map(|t| (0, t.i))
		.collect();
	Ok(Some(b))
}

impl Detached {
	/// Read what the daemon before this one left in `dir`.
	pub fn load(dir: PathBuf, log_mb: u64) -> Self {
		let (mut st, mut unread) = (State::default(), Vec::new());
		for e in fs::read_dir(&dir).into_iter().flatten().flatten() {
			let name = e.file_name().to_string_lossy().into_owned();
			let Some(id) = name.parse::<JobId>().ok().filter(|i| i.to_string() == name) else {
				continue;
			};
			match read_batch(&e.path()) {
				Ok(Some(b)) => st.add(id, b),
				Ok(None) => drop(fs::remove_dir_all(e.path())),
				Err(e) => {
					unread.push(format!("detached/{name}"));
					warn!("detached job {} left as it is: {e:#}", id.short());
				}
			}
		}
		Self {
			dir,
			st: Mutex::new(st),
			poke: Notify::new(),
			changed: watch::channel(0).0,
			stopping: false.into(),
			placing: Arc::new(Semaphore::new(PLACING)),
			log_max: log_mb.saturating_mul(1 << 20),
			unread,
		}
	}

	/// The folders of jobs that did not read, left as they are.
	pub fn unread(&self) -> &[String] {
		&self.unread
	}

	/// The daemon stops: what ends from now on without an end of its own is the next daemon's.
	pub fn stop(&self) {
		self.stopping.store(true, Ordering::SeqCst);
	}

	fn news(&self) {
		self.changed.send_modify(|n| *n = n.wrapping_add(1));
		self.poke.notify_one();
	}

	/// The detached jobs that `job` names: an array's are all of its own.
	fn find(&self, job: JobId) -> Option<(JobId, Vec<usize>)> {
		let st = lock(&self.st);
		if let Some(b) = st.batches.get(&job) {
			return Some((job, (0..b.items.len()).collect()));
		}
		st.index.get(&job).map(|(b, i)| (*b, vec![*i]))
	}

	/// What `jobs` lists: one line for each, newest first, and after an array's the jobs of it that run or failed
	/// (`batch` set), which a unique prefix then finds. At most `ended` that ended.
	pub fn list(&self, node: &Node, ended: usize) -> Vec<JobSummary> {
		let st = lock(&self.st);
		let reach = |n: &str| node.mesh.reachable(n);
		let mut all: Vec<_> = st.batches.iter().collect();
		all.sort_by_key(|(_, b)| std::cmp::Reverse(b.head.created_ms));
		let (mut out, mut past) = (Vec::new(), 0);
		for (id, b) in all {
			if b.ended() {
				past += 1;
				if past > ended {
					continue;
				}
			}
			out.push(b.line(&node.me, *id, &reach));
			if b.array() {
				let mut failed = 0;
				for t in &b.items {
					let bad = t.at == At::Failed || (t.at == At::Exited && t.code != Some(0));
					failed += usize::from(bad);
					if matches!(t.at, At::Placed | At::Running) || (bad && failed <= NAMED) {
						out.push(JobSummary {
							batch: Some(id.to_string()),
							..b.summary(&node.me, t.i, &reach)
						});
					}
				}
			}
		}
		out
	}

	/// The jobs that session `s` started and that still run or wait, a line each, newest first, for its successor.
	pub fn of(&self, node: &Node, s: &SessionAddr) -> Vec<String> {
		let st = lock(&self.st);
		let mine = |b: &Batch| b.head.tell.as_ref().is_some_and(|t| t.agent == s.agent && t.id == s.id);
		let mut live: Vec<_> = st.batches.iter().filter(|(_, b)| !b.ended() && mine(b)).collect();
		live.sort_by_key(|(_, b)| std::cmp::Reverse(b.head.created_ms));
		let reach = |n: &str| node.mesh.reachable(n);
		let line = |(id, b): (&JobId, &Batch)| {
			let l = b.line(&node.me, *id, &reach);
			format!("{} on {} ({}): {}", l.job, node.me, l.state, l.command)
		};
		live.into_iter().take(OF_SESSION).map(line).collect()
	}

	/// Whether `job` is one of these.
	pub fn has(&self, job: &str) -> bool {
		job.parse().is_ok_and(|j: JobId| self.find(j).is_some())
	}

	/// Cancel a job or a whole array; `None`: no such job, `false`: it ended already.
	pub async fn cancel(&self, node: &Arc<Node>, job: JobId) -> Option<Result<bool>> {
		let (batch, which) = self.find(job)?;
		let (live, dir) = {
			let mut st = lock(&self.st);
			let b = st.batches.get_mut(&batch)?;
			let open: Vec<usize> = which.into_iter().filter(|i| !b.items[*i].at.ended()).collect();
			if open.is_empty() {
				return Some(Ok(false));
			}
			let now = now_ms();
			if let Err(e) = b.set(&open, |t| {
				(t.at, t.ended_ms) = (At::Cancelled, now);
				t.note.clear();
			}) {
				return Some(Err(e).context("writing down the cancel"));
			}
			let open: HashSet<usize> = open.into_iter().collect();
			b.queue.retain(|(_, i)| !open.contains(i));
			let live = open.iter().filter(|i| b.items[**i].live);
			(live.map(|i| b.head.jobs[*i]).collect::<Vec<_>>(), b.dir.clone())
		};
		for j in live {
			node.origin.cancel(j);
		}
		if let Ok(Err(e)) = tokio::task::spawn_blocking(move || sync(&dir)).await {
			warn!("the cancel of detached job {}: {e}", job.short());
		}
		self.news();
		Some(Ok(true))
	}

	/// Once all of a batch ended: that is flushed, its session gets the message through `send`, then the request goes
	/// from disk. What fails is tried again later. A daemon that goes in between sends the message again under the same
	/// id, which the inbox takes once.
	async fn tell(&self, me: &str, id: JobId, send: impl FnOnce(SessionAddr, String) -> Result<()>) {
		let found = {
			let st = lock(&self.st);
			let b = st.batches.get(&id).filter(|b| b.req.is_some() && b.ended());
			b.map(|b| (b.head.tell.clone(), b.message(me, id), b.dir.clone()))
		};
		let Some((to, text, dir)) = found else { return };
		let on_disk = async |f: fn(&Path) -> std::io::Result<()>| -> Result<()> {
			let dir = dir.clone();
			Ok(tokio::task::spawn_blocking(move || f(&dir)).await??)
		};
		let told = async {
			on_disk(sync).await.context("flushing its journal")?;
			if let Some(s) = to {
				send(s, text).context("keeping its end message")?;
			}
			on_disk(|dir| match fs::remove_file(dir.join("request.json")) {
				Err(e) if e.kind() != std::io::ErrorKind::NotFound => Err(e),
				_ => Ok(()),
			})
			.await
			.context("removing its request")
		}
		.await;
		self.item(id, 0, |b, _| match told {
			Ok(()) => b.req = None,
			Err(e) => {
				if !std::mem::replace(&mut b.untold, true) {
					warn!("detached job {}: {e:#}; it is tried again", id.short());
				}
			}
		});
	}

	fn item<T>(&self, batch: JobId, i: usize, f: impl FnOnce(&mut Batch, usize) -> T) -> Option<T> {
		lock(&self.st).batches.get_mut(&batch).map(|b| f(b, i))
	}
}

/// Take `req` over: it is on disk when this returns its id, and each item's.
pub(crate) async fn start(node: &Arc<Node>, mut req: RunRequest) -> Result<(JobId, Vec<JobId>)> {
	let d = req.detach.take().unwrap_or_default();
	if req.argv.is_empty() && req.shell.as_deref().unwrap_or_default().is_empty() {
		bail!("no command")
	}
	if !Path::new(&req.root).is_absolute() {
		bail!("the root must be an absolute path")
	}
	if d.items.len() > ARRAY_MAX {
		bail!("an array has at most {ARRAY_MAX} items, not {}", d.items.len())
	}
	if let Some(i) = d.items.iter().position(|i| i.contains('\0') || i.len() > ITEM_MAX) {
		bail!("item {i} holds a NUL or is longer than {ITEM_MAX} bytes")
	}
	let id = JobId::random();
	let head = Head {
		command: req.listed(),
		created_ms: now_ms(),
		jobs: if d.items.is_empty() {
			vec![id]
		} else {
			d.items.iter().map(|_| JobId::random()).collect()
		},
		retries: d.retries,
		parallel: d.parallel,
		// Waiting is this node's part: a node that is full now must not hold the job back from another.
		queue_s: req.queue_s.take(),
		tell: d.tell.map(|s| SessionAddr {
			node: node.me.clone(),
			..s
		}),
		items: d.items,
	};
	if !head.items.is_empty() {
		(req.shared, req.return_changed) = (true, false);
	}
	// Says to the origin and the executor that the job is detached.
	req.detach = Some(Detach::default());
	let dir = node.detached.dir.join(id.to_string());
	let batch = tokio::task::spawn_blocking(move || -> Result<Batch> {
		sc_config::os::private_dirs(fs::DirBuilder::new().recursive(true)).create(&dir)?;
		let wrote = put(&dir.join("request.json"), &req).and_then(|()| put(&dir.join("head.json"), &head));
		if let Err(e) = wrote {
			let _ = fs::remove_dir_all(&dir);
			return Err(e.context("keeping the job"));
		}
		// As far as the file system can: the files themselves are flushed.
		let _ = sc_config::os::sync_dir(&dir);
		let _ = dir.parent().map(sc_config::os::sync_dir);
		Ok(Batch::new(dir, head, Some(req)))
	})
	.await??;
	let mut batch = batch;
	batch.queue = (0..batch.items.len()).map(|i| (0, i)).collect();
	let jobs = if batch.array() {
		batch.head.jobs.clone()
	} else {
		Vec::new()
	};
	lock(&node.detached.st).add(id, batch);
	info!("detached job {} taken, {} items", id.short(), jobs.len());
	node.detached.news();
	Ok((id, jobs))
}

/// One run about to place.
struct Run {
	batch: JobId,
	i: usize,
	job: JobId,
	req: RunRequest,
	nodes: Vec<NodeStatus>,
	files: Option<Arc<Files>>,
	/// Where room is set aside for it; empty: nowhere.
	on: String,
	permit: OwnedSemaphorePermit,
}

/// The next job a node takes now, if one may place.
fn pick(node: &Arc<Node>) -> Option<Run> {
	let d = &node.detached;
	if d.stopping.load(Ordering::SeqCst) {
		return None;
	}
	let permit = d.placing.clone().try_acquire_owned().ok()?;
	let now = now_ms();
	if !lock(&d.st).batches.values().any(|b| b.due(now)) {
		return None;
	}
	let (mut nodes, busy, cfg) = (node.nodes(), node.in_use_nodes(), node.cfg());
	// A node that went, and maybe lost a job, looks online for a minute more.
	for n in nodes.iter_mut().filter(|n| n.info.name != node.me) {
		n.online &= node.mesh.reachable(&n.info.name);
	}
	let (mut gave_up, mut found) = (false, None);
	{
		let mut guard = lock(&d.st);
		let st = &mut *guard;
		st.rooms.apply(&node.me, &mut nodes);
		let mut order: Vec<(u64, u64, JobId)> = st
			.batches
			.iter()
			.filter(|(_, b)| b.due(now))
			.map(|(id, b)| (b.turn, b.head.created_ms, *id))
			.collect();
		order.sort();
		for (.., id) in order {
			let Some(b) = st.batches.get_mut(&id) else { continue };
			let (Some(&(at, i)), Some(base)) = (b.queue.first(), b.req.clone()) else {
				continue;
			};
			b.idle.get_or_insert_with(Instant::now);
			let mut nodes = nodes.clone();
			let rank = |nodes: &[NodeStatus]| {
				sc_jobs::place_with(nodes, &node.me, &base, 0.0, &|_| false, &|n| busy.contains(n))
			};
			let mut cands = rank(&nodes);
			if !cands.iter().any(|c| c.eligible) && st.tried.is_none_or(|t| t.elapsed() >= IDLE) {
				// A node without a direct link tells its room every 5 minutes only: now and then, ask it.
				let mut open = nodes.clone();
				for n in open.iter_mut().filter(|n| n.hops.is_some_and(|h| h > 1)) {
					(n.info.slots.busy, n.info.slots.room) = (0, n.info.slots.room.max(1));
				}
				let maybe = rank(&open);
				if maybe.iter().any(|c| c.eligible) {
					(nodes, cands) = (open, maybe);
					st.tried = Some(Instant::now());
				}
			}
			let on = cands.iter().find(|c| c.eligible).map(|c| c.node.clone()).or_else(|| {
				// The origin wakes a node that would take it.
				let awake: Vec<NodeStatus> = nodes
					.iter()
					.map(|n| NodeStatus {
						online: n.online || cfg.peer(&n.info.name).is_some_and(|p| p.wake.is_some()),
						..n.clone()
					})
					.collect();
				rank(&awake).iter().any(|c| c.eligible).then(String::new)
			});
			let Some(on) = on else {
				let why: Vec<String> = cands
					.iter()
					.map(|c| format!("{}: {}", c.node, c.notes.join(", ")))
					.collect();
				b.why = format!("no node takes it now ({})", why.join("; "));
				if let Some(q) = b.expired() {
					let which: Vec<usize> = b.queue.iter().map(|q| q.1).collect();
					let note = format!("{} within {q} s", b.why);
					if b.set(&which, |t| {
						(t.at, t.note, t.ended_ms) = (At::Failed, note.clone(), now);
					})
					.is_ok()
					{
						b.queue.clear();
						gave_up = true;
					}
				}
				continue;
			};
			let Some(req) = b.request(i) else { continue };
			b.queue.remove(&(at, i));
			b.active += 1;
			b.why.clear();
			(b.items[i].live, b.items[i].counted) = (true, false);
			st.turn += 1;
			b.turn = st.turn;
			let job = b.head.jobs[i];
			let files = b.array().then(|| b.files.clone());
			if !on.is_empty() {
				st.rooms.take(&node.me, &on, job);
			}
			found = Some((id, i, job, req, nodes, files, on));
			break;
		}
	}
	if gave_up {
		d.news();
	}
	let (batch, i, job, req, nodes, files, on) = found?;
	Some(Run {
		batch,
		i,
		job,
		req,
		nodes,
		files,
		on,
		permit,
	})
}

/// Place and watch the detached jobs until the daemon stops.
pub(crate) async fn task(node: Arc<Node>) {
	let d = &node.detached;
	let mut runs = JoinSet::new();
	take_up(&node, &mut runs);
	let (mut tidied, mut swept): (Option<Instant>, _) = (None, false);
	loop {
		swept = swept || strays(d);
		while let Some(r) = pick(&node) {
			let id = (r.batch, r.i, r.job);
			runs.spawn(whole(node.clone(), id, run(node.clone(), r)));
		}
		while let Some(r) = runs.try_join_next() {
			if let Err(e) = r {
				warn!("a detached job's task ended: {e}");
			}
		}
		if tidied.is_none_or(|t| t.elapsed() >= Duration::from_secs(3600)) {
			tidied = Some(Instant::now());
			tidy(&node);
		}
		let over: Vec<JobId> = {
			let st = lock(&d.st);
			let over = st.batches.iter().filter(|(_, b)| b.req.is_some() && b.ended());
			over.map(|(id, _)| *id).collect()
		};
		for id in over {
			let send = |s: SessionAddr, text| {
				let to = ChatTarget {
					node: Some(node.me.clone()),
					agent: Some(s.agent),
					session: Some(s.id),
				};
				api::tell_here(&node, MsgId(id.0), to, text)
			};
			d.tell(&node.me, id, send).await;
		}
		let now = now_ms();
		let next = lock(&d.st)
			.batches
			.values()
			.filter(|b| b.req.is_some())
			.filter_map(|b| b.queue.first().map(|q| q.0))
			.min();
		let wait = next.map_or(IDLE, |at| {
			Duration::from_millis(at.saturating_sub(now)).clamp(LOOK, IDLE)
		});
		tokio::select! {
			() = d.poke.notified() => {}
			() = tokio::time::sleep(wait) => {}
		}
	}
}

/// Go on with the runs that the daemon before this one left a record of.
fn take_up(node: &Arc<Node>, runs: &mut JoinSet<()>) {
	let d = &node.detached;
	for job in node.origin.detached_waiting() {
		let known = lock(&d.st).index.get(&job).copied();
		let Some((batch, i)) = known else {
			if d.unread.is_empty() {
				node.origin.cancel(job);
			}
			continue;
		};
		let at = d.item(batch, i, |b, i| b.items[i].at);
		if at == Some(At::Cancelled) {
			node.origin.cancel(job);
			continue;
		}
		let (tx, mut rx) = mpsc::channel(256);
		let run = match node.origin.attach(job, tx) {
			Ok(run) => tokio::spawn(run),
			Err(e) => {
				warn!("detached job {} not taken up: {e:#}", job.short());
				continue;
			}
		};
		if at.is_some_and(At::ended) {
			// Its end is written down: only the executor still waits to hear so.
			let node = node.clone();
			runs.spawn(async move {
				while rx.recv().await.is_some() {}
				let _ = run.await;
				let _ = api::record_kept(&node, job);
				node.origin.ended(job, true).await;
			});
			continue;
		}
		let on = d.item(batch, i, |b, i| {
			let t = &mut b.items[i];
			(t.live, t.counted, t.taken) = (true, true, true);
			// Submitted, and the daemon went before it wrote so.
			if t.at == At::Waiting {
				t.at = At::Placed;
				t.runs += 1;
				t.node = node
					.origin
					.running()
					.into_iter()
					.find(|s| s.job == job.to_string())
					.map(|s| s.executor)
					.unwrap_or_default();
				t.started_ms = now_ms();
			}
			b.active += 1;
			b.queue.remove(&(0, i));
			b.items[i].node.clone()
		});
		let f = Following {
			batch,
			i,
			job,
			on: on.unwrap_or_default(),
			since: Instant::now(),
			permit: None,
			taken_up: true,
			files: None,
			used: (None, None),
		};
		runs.spawn(whole(node.clone(), (batch, i, job), follow(node.clone(), f, run, rx)));
	}
}

/// What the daemon before this one had under way and left no record of: a run that was submitted is lost, one that was
/// not waits. False: some of it is not written down yet.
fn strays(d: &Detached) -> bool {
	if d.stopping.load(Ordering::SeqCst) {
		return false;
	}
	let mut all = true;
	for (id, b) in lock(&d.st).batches.iter_mut().filter(|(_, b)| b.req.is_some()) {
		let open: Vec<usize> = b
			.items
			.iter()
			.filter(|t| matches!(t.at, At::Placed | At::Running) && !t.live)
			.map(|t| t.i)
			.collect();
		for i in open {
			let r = if b.items[i].at == At::Placed && b.items[i].held {
				// Without the record nothing was submitted.
				let r = b.set(&[i], |t| (t.at, t.runs) = (At::Waiting, t.runs.saturating_sub(1)));
				r.map(|()| {
					b.queue.insert((0, i));
				})
			} else {
				b.lost(
					i,
					"the daemon that asked for it stopped during the run, and nothing was left to take up",
				)
			};
			if let Err(e) = r {
				warn!("detached job {}: {e}", id.short());
				all = false;
				break;
			}
		}
	}
	d.changed.send_modify(|n| *n = n.wrapping_add(1));
	all
}

/// Forget what ended long ago.
fn tidy(node: &Arc<Node>) {
	let d = &node.detached;
	let oldest = now_ms().saturating_sub(u64::from(node.cfg().jobs.detach_days) * 24 * 3600 * 1000);
	let mut gone = Vec::new();
	{
		let mut st = lock(&d.st);
		let mut past: Vec<(u64, JobId, usize)> = st
			.batches
			.iter()
			.filter(|(_, b)| b.req.is_none() && b.active == 0)
			.map(|(id, b)| (b.ended_ms(), *id, b.items.len()))
			.collect();
		past.sort_by_key(|p| std::cmp::Reverse(p.0));
		let mut jobs = 0;
		for (n, (at, id, items)) in past.into_iter().enumerate() {
			jobs += items;
			if (at < oldest || n >= KEEP.0 || (n > 0 && jobs > KEEP.1))
				&& let Some(b) = st.batches.remove(&id)
			{
				st.index.retain(|_, (batch, _)| *batch != id);
				gone.push(b.dir);
			}
		}
	}
	if !gone.is_empty() {
		tokio::task::spawn_blocking(move || {
			for dir in gone {
				if let Err(e) = fs::remove_dir_all(&dir) {
					warn!("removing {}: {e}", dir.display());
				}
			}
		});
	}
}

/// Run a task of a job to its end; a panic in it is the job's, which then failed.
async fn whole(node: Arc<Node>, (batch, i, job): (JobId, usize, JobId), task: impl Future<Output = ()>) {
	let Err(note) = sc_config::fault::caught(task).await else {
		return;
	};
	node.origin.cancel(job);
	let f = Following {
		batch,
		i,
		job,
		on: node
			.detached
			.item(batch, i, |b, i| b.items[i].node.clone())
			.unwrap_or_default(),
		since: Instant::now(),
		permit: None,
		taken_up: false,
		files: None,
		used: (None, None),
	};
	let (at, code) = (At::Failed, None);
	over(&node, f, End::Over { at, code, note }).await;
}

/// One run from its placing to its end.
async fn run(node: Arc<Node>, r: Run) {
	let d = &node.detached;
	let f = Following {
		batch: r.batch,
		i: r.i,
		job: r.job,
		on: r.on,
		since: Instant::now(),
		permit: Some(r.permit),
		taken_up: false,
		files: r.files.clone(),
		used: (None, None),
	};
	if !api::begin_job(&node, r.job, &r.req) {
		let note = format!("a workspace pass holds {}", r.req.root);
		return over(&node, f, End::Again { ms: 2_000, note }).await;
	}
	node.origin.shown(r.job, 0);
	// Cancelled before the origin knew the job.
	if d.item(r.batch, r.i, |b, i| b.items[i].at.ended()) == Some(true) {
		node.origin.cancel(r.job);
	}
	let (tx, rx) = mpsc::channel(256);
	let n = node.clone();
	let run = tokio::spawn(async move {
		let d = n.clone();
		let mark = move |to: &str, held: bool| {
			let gone = || anyhow!("no such job");
			let wrote = d.detached.item(r.batch, r.i, |b, i| b.goes(i, to, held));
			wrote.ok_or_else(gone)?
		};
		let extra = Extra {
			files: r.files.as_deref(),
			mark: Some(&mark),
		};
		n.origin.run_with(r.job, r.req, r.nodes, tx, extra).await
	});
	follow(node, f, run, rx).await;
}

/// What a task knows of the run it follows.
struct Following {
	batch: JobId,
	i: usize,
	job: JobId,
	/// The node whose room it has; empty: none.
	on: String,
	/// When it began: a manifest from before may be out of date.
	since: Instant,
	/// Held while it places.
	permit: Option<OwnedSemaphorePermit>,
	/// The daemon before this one placed it.
	taken_up: bool,
	files: Option<Arc<Files>>,
	/// What its command used: CPU time in ms and MB of memory.
	used: (Option<u64>, Option<u64>),
}

/// How a run ended for its item.
enum End {
	Over {
		at: At,
		code: Option<i32>,
		note: String,
	},
	/// It was no run: it waits and tries again.
	Again {
		ms: u64,
		note: String,
	},
	/// Another run may succeed.
	Lost(String),
	/// The daemon stops: the next one goes on.
	Left,
}

fn disk_full(e: &anyhow::Error) -> bool {
	use std::io::ErrorKind::{QuotaExceeded, StorageFull};
	e.chain()
		.filter_map(|c| c.downcast_ref::<std::io::Error>())
		.any(|e| matches!(e.kind(), StorageFull | QuotaExceeded))
}

/// Write a run's output down and its item's state, to its end.
async fn follow(node: Arc<Node>, mut f: Following, run: JoinHandle<Result<()>>, mut rx: mpsc::Receiver<JobEvent>) {
	let d = &node.detached;
	let (batch, i, job) = (f.batch, f.i, f.job);
	let mut log = LogTask::new(&node, batch, i);
	let (mut code, mut started, mut lost, mut skipped) = (None, false, false, 0usize);
	let mut placed: Option<Instant> = None;
	loop {
		let ev = tokio::select! {
			ev = rx.recv() => ev,
			() = tokio::time::sleep(PLACED), if f.permit.is_some() && placed.is_some() => {
				f.permit = None;
				d.poke.notify_one();
				continue;
			}
		};
		let Some(ev) = ev else { break };
		if !matches!(ev, JobEvent::Placed { .. } | JobEvent::Failed { .. }) {
			d.item(batch, i, |b, i| {
				if !std::mem::replace(&mut b.items[i].taken, true) {
					b.idle = None;
				}
			});
		}
		match ev {
			JobEvent::Placed { node: at, .. } => {
				placed = Some(Instant::now());
				if f.on != at {
					let mut st = lock(&d.st);
					if !f.on.is_empty() {
						st.rooms.give(&node.me, &f.on, job);
					}
					st.rooms.take(&node.me, &at, job);
					f.on.clone_from(&at);
				}
				let runs = d.item(batch, i, |b, i| b.items[i].runs);
				log.begin(runs.unwrap_or(1), at).await;
				d.changed.send_modify(|n| *n = n.wrapping_add(1));
				continue;
			}
			JobEvent::Started { .. } if !started => {
				started = true;
				d.item(batch, i, |b, i| {
					if b.items[i].at == At::Placed
						&& let Err(e) = b.set(&[i], |t| t.at = At::Running)
					{
						warn!("detached job {}: {e}", job.short());
					}
				});
			}
			JobEvent::Output { data_b64, seq, .. } => {
				let data = base64::engine::general_purpose::STANDARD
					.decode(data_b64)
					.unwrap_or_default();
				// Acknowledged only once it is in the log.
				if log.push(seq, data).await && seq > 0 {
					node.origin.shown(job, seq);
				}
			}
			JobEvent::Exited {
				code: c,
				signal,
				cpu_ms,
				peak_mb,
				..
			} => {
				code = c.or_else(|| signal.map(|s| 128 + s));
				f.used = (cpu_ms, peak_mb);
			}
			JobEvent::Skipped { path, reason } => {
				skipped += 1;
				if skipped <= NAMED {
					let why = sc_config::text::one_line(&reason, 200);
					let line = format!("shared-compute: not brought back: {} ({why})\n", path.escape_debug());
					log.push(0, line.into_bytes()).await;
				}
			}
			JobEvent::Failed { lost: l, .. } => lost = l,
			_ => {}
		}
		// The executor has it.
		if f.permit.take().is_some() {
			d.poke.notify_one();
		}
	}
	let res = run.await.unwrap_or_else(|e| Err(anyhow!("its task ended: {e}")));
	let item = d.item(batch, i, |b, i| b.items[i].clone()).unwrap_or_default();
	let over_with = |at, code, note: String| End::Over { at, code, note };
	let end = match res {
		Ok(()) => match api::record_kept(&node, job) {
			Some(Err(e)) => over_with(At::Failed, code, format!("{e:#}")),
			kept => {
				let mut notes = Vec::new();
				if let Some(Ok(k)) = kept {
					notes.push(format!("results kept on {} as stash item {}", k.holder, k.id));
				}
				if skipped > 0 {
					notes.push(format!("{skipped} files not brought back (the log names them)"));
				}
				notes.extend(log.missing());
				over_with(At::Exited, code, notes.join("; "))
			}
		},
		Err(_) if item.at.ended() => over_with(item.at, item.code, item.note.clone()),
		Err(_) if d.stopping.load(Ordering::SeqCst) => End::Left,
		Err(e) => {
			let note = sc_config::text::one_line(&format!("{e:#}"), 500);
			let again = d.item(batch, i, |b, i| b.again(i, &e, started, f.taken_up)).flatten();
			if let Some(files) = f.files.as_ref().filter(|_| e.is::<Unstarted>()) {
				files.forget(f.since).await;
			}
			match (again, code) {
				(Some(ms), _) => End::Again { ms, note },
				(None, Some(c)) => over_with(
					At::Failed,
					code,
					format!("its command exited {c}, but its results did not come back: {note}"),
				),
				_ if lost => End::Lost(note),
				_ if note == "cancelled" => over_with(At::Cancelled, None, String::new()),
				_ => over_with(At::Failed, None, note),
			}
		}
	};
	over(&node, f, end).await;
}

/// Write a run's end down, then let its executor, its room and its place go.
async fn over(node: &Arc<Node>, f: Following, end: End) {
	let d = &node.detached;
	let (batch, i, job) = (f.batch, f.i, f.job);
	let mut said = false;
	loop {
		let wrote = d.item(batch, i, |b, i| {
			// Cancelled meanwhile: that stays, unless the command ended first.
			if b.items[i].at.ended() {
				return Ok(());
			}
			let now = now_ms();
			match &end {
				End::Left => Ok(()),
				End::Over { at, code, note } => b.set(&[i], |t| {
					(t.at, t.code, t.note, t.ended_ms) = (*at, *code, note.clone(), now);
					(t.cpu_ms, t.peak_mb) = f.used;
				}),
				End::Again { ms, note } => {
					let less = u32::from(b.items[i].counted);
					if let Some(q) = b.expired() {
						return b.set(&[i], |t| {
							(t.at, t.note, t.ended_ms) = (At::Failed, format!("{note} within {q} s"), now);
							t.runs = t.runs.saturating_sub(less);
						});
					}
					b.set(&[i], |t| {
						(t.at, t.runs, t.note) = (At::Waiting, t.runs.saturating_sub(less), note.clone());
						t.node.clear();
					})?;
					b.queue.insert((now + ms, i));
					Ok(())
				}
				End::Lost(why) => b.lost(i, why),
			}
		});
		let Some(Err(e)) = wrote else { break };
		if !std::mem::replace(&mut said, true) {
			warn!("detached job {}: its end is not on disk yet: {e}", job.short());
		}
		tokio::time::sleep(WRITE_AGAIN).await;
	}
	if let End::Over { .. } = end {
		// The executor forgets the job next: after a power cut the end must still be there.
		if let Some(dir) = d.item(batch, i, |b, _| b.dir.clone()) {
			let _ = tokio::task::spawn_blocking(move || sync(&dir)).await;
		}
	}
	if !matches!(end, End::Left) {
		node.origin.ended(job, true).await;
	}
	{
		let nodes = node.nodes();
		let mut st = lock(&d.st);
		if !f.on.is_empty() {
			st.rooms.see(&nodes);
			st.rooms.give(&node.me, &f.on, job);
		}
		if let Some(b) = st.batches.get_mut(&batch) {
			b.active = b.active.saturating_sub(1);
			let t = &mut b.items[i];
			t.live = false;
			if std::mem::take(&mut t.taken) {
				b.idle = None;
			}
		}
	}
	drop(f.permit);
	d.news();
}

/// The output of one job on disk. `pos` is written before the bytes it speaks of, so after a kill at any moment the
/// log is cut to whole frames, and a frame that comes again is known. Its files are open only while it is written:
/// thousands of jobs may run at once.
struct Log {
	dir: PathBuf,
	name: String,
	len: u64,
	most: u64,
	run: u32,
	/// The last frame of the run in the log.
	seq: u32,
	/// Bytes that could not be written, and why.
	missing: (u64, String),
}

impl Log {
	fn files(dir: &Path, name: &str) -> std::io::Result<(File, File)> {
		let at =
			|n: &str| private(OpenOptions::new().create(true).truncate(false).read(true).write(true)).open(dir.join(n));
		Ok((at(name)?, at(&format!("pos{}", name.trim_start_matches("log")))?))
	}

	fn open(dir: &Path, name: &str, most: u64) -> std::io::Result<Self> {
		let (file, mut pos) = Self::files(dir, name)?;
		let mut text = String::new();
		let _ = (&mut pos).take(256).read_to_string(&mut text);
		let n: Vec<u64> = text.split_whitespace().filter_map(|w| w.parse().ok()).collect();
		let mut len = file.metadata()?.len();
		let (mut run, mut seq) = (0, 0);
		if let [r, before, after, start, end] = n[..] {
			let (s, most) = if len >= end { (after, end) } else { (before, start) };
			(run, seq, len) = (r as u32, s as u32, len.min(most));
			file.set_len(len)?;
		}
		Ok(Self {
			dir: dir.into(),
			name: name.into(),
			len,
			most,
			run,
			seq,
			missing: (0, String::new()),
		})
	}

	fn mark(&self, pos: &mut File, seq: u32, end: u64) -> std::io::Result<()> {
		// The same width each time: a shorter line would leave the end of the one before.
		let line = format!(
			"{:>10} {:>10} {seq:>10} {:>20} {end:>20}\n",
			self.run, self.seq, self.len
		);
		pos.write_all(line.as_bytes())
	}

	/// Run `run` begins on `node`.
	fn begin(&mut self, run: u32, node: &str) -> std::io::Result<()> {
		// Also when it has the same number, as after a refusal: its frames count from 1 again.
		let was = (
			std::mem::replace(&mut self.seq, 0),
			std::mem::replace(&mut self.run, run),
		);
		let line = if was.1 != run && run > 1 {
			format!("\n--- shared-compute: run {run}, on {node} ---\n")
		} else {
			String::new()
		};
		self.push(0, line.as_bytes())
			.inspect_err(|_| (self.seq, self.run) = was)
	}

	/// Append `data` of frame `seq` (0: of no frame). On an error nothing happened: the files did not open. What does
	/// not fit or cannot be written is dropped, and counted.
	fn push(&mut self, seq: u32, data: &[u8]) -> std::io::Result<()> {
		if seq > 0 && seq <= self.seq {
			return Ok(());
		}
		let (mut file, mut pos) = Self::files(&self.dir, &self.name)?;
		file.seek(SeekFrom::Start(self.len))?;
		let mut out = Vec::new();
		if self.missing.0 > 0 && !data.is_empty() {
			let (n, why) = &self.missing;
			out.extend(format!("\n[shared-compute: {n} bytes of output not kept: {why}]\n").bytes());
		}
		let room = self.most.saturating_sub(self.len) as usize;
		if room > 0 {
			out.extend(&data[..data.len().min(room)]);
			if data.len() >= room {
				let mb = self.most >> 20;
				out.extend(
					format!("\n[shared-compute: output past {mb} MB is not kept (jobs.detach_log_mb)]\n").bytes(),
				);
			}
		} else {
			out.clear();
		}
		let wrote = self
			.mark(&mut pos, seq.max(self.seq), self.len + out.len() as u64)
			.and_then(|()| file.write_all(&out));
		self.seq = seq.max(self.seq);
		match wrote {
			Ok(()) => {
				self.len += out.len() as u64;
				if !data.is_empty() {
					self.missing.0 = 0;
				}
			}
			Err(e) => {
				let _ = file.set_len(self.len);
				self.missing = (self.missing.0 + data.len() as u64, e.to_string());
			}
		}
		Ok(())
	}
}

/// The [`Log`] of an item, written on the blocking pool.
struct LogTask<'a> {
	d: &'a Detached,
	batch: JobId,
	i: usize,
	log: Option<Log>,
}

impl<'a> LogTask<'a> {
	fn new(node: &'a Node, batch: JobId, i: usize) -> Self {
		let (d, log) = (&node.detached, None);
		Self { d, batch, i, log }
	}

	/// Do `f`. While the files do not open the run waits, and the item's note says so: its executor keeps the output
	/// that was not acknowledged. False: it was cancelled first, or the daemon stops.
	async fn on(&mut self, f: impl Fn(&mut Log) -> std::io::Result<()> + Send + Sync + 'static) -> bool {
		let (d, f) = (self.d, Arc::new(f));
		let Some((dir, name)) = d.item(self.batch, self.i, |b, i| (b.dir.clone(), log_name(b.array(), i))) else {
			return false;
		};
		let mut waited = false;
		loop {
			let (log, f, dir, name, most) = (self.log.take(), f.clone(), dir.clone(), name.clone(), d.log_max);
			let done = tokio::task::spawn_blocking(move || {
				let mut l = match log.map_or_else(|| Log::open(&dir, &name, most), Ok) {
					Ok(l) => l,
					Err(e) => return (None, Err(e)),
				};
				let r = f(&mut l);
				(Some(l), r)
			});
			let (log, r) = done.await.unwrap_or_else(|e| (None, Err(std::io::Error::other(e))));
			self.log = log;
			let note = r.as_ref().err().map(|e| format!("its output waits: {e}"));
			let ended = d.item(self.batch, self.i, |b, i| {
				let t = &mut b.items[i];
				if !t.at.ended() && (note.is_some() || waited) {
					t.note = note.unwrap_or_default();
				}
				t.at.ended()
			});
			if r.is_ok() {
				return true;
			}
			if ended != Some(false) || d.stopping.load(Ordering::SeqCst) {
				return false;
			}
			waited = true;
			tokio::time::sleep(WRITE_AGAIN).await;
		}
	}

	async fn begin(&mut self, run: u32, node: String) -> bool {
		self.on(move |l| l.begin(run, &node)).await
	}

	async fn push(&mut self, seq: u32, data: Vec<u8>) -> bool {
		self.on(move |l| l.push(seq, &data)).await
	}

	/// What the end of the log lacks.
	fn missing(&self) -> Option<String> {
		let (n, why) = &self.log.as_ref()?.missing;
		(*n > 0).then(|| format!("{n} bytes of output not kept: {why}"))
	}
}

fn log_name(array: bool, i: usize) -> String {
	if array { format!("log-{i}") } else { "log".into() }
}

/// `JobWait`: answers once every one of `jobs` ended, or after `wait_s`. An array answers with its line, then each of
/// its jobs (`batch` set). `None`: the client went away.
pub(crate) async fn wait(node: &Arc<Node>, jobs: &[JobId], wait_s: u64, r: &mut Reader) -> Option<ApiResponse> {
	let d = &node.detached;
	let mut changed = d.changed.subscribe();
	let until = tokio::time::Instant::now() + Duration::from_secs(wait_s.min(api::MAX_WAIT_S));
	let closed = api::closed(r);
	tokio::pin!(closed);
	loop {
		changed.borrow_and_update();
		let mut open = false;
		{
			let st = lock(&d.st);
			for j in jobs {
				let Some((b, i)) = named(&st, *j) else {
					return Some(ApiResponse::Error {
						message: format!("no detached job {} here: `shared-compute jobs` lists them", j.short()),
					});
				};
				open |= i.map_or_else(|| !b.ended(), |i| !b.items[i].at.ended());
			}
		}
		if !open || tokio::time::Instant::now() >= until {
			break;
		}
		tokio::select! {
			_ = tokio::time::timeout_at(until, changed.changed()) => {}
			() = &mut closed => return None,
		}
	}
	let reach = |n: &str| node.mesh.reachable(n);
	let st = lock(&d.st);
	let mut out = Vec::new();
	for j in jobs {
		match named(&st, *j) {
			Some((b, None)) => {
				out.push(b.line(&node.me, *j, &reach));
				out.extend((0..b.items.len()).map(|i| {
					let (t, mut s) = (&b.items[i], b.summary(&node.me, i, &reach));
					if t.at == At::Waiting {
						// The array's line says once why no node takes them.
						s.note = Some(t.note.clone()).filter(|n| !n.is_empty());
					}
					s.batch = Some(j.to_string());
					s
				}));
			}
			Some((b, Some(i))) => out.push(b.summary(&node.me, i, &reach)),
			None => {}
		}
	}
	Some(ApiResponse::JobList { jobs: out })
}

/// The batch `job` belongs to, and its place there; no place for an array's own id.
fn named(st: &State, job: JobId) -> Option<(&Batch, Option<usize>)> {
	match st.batches.get(&job) {
		Some(b) => Some((b, (!b.array()).then_some(0))),
		None => st.index.get(&job).map(|(b, i)| (&st.batches[b], Some(*i))),
	}
}

/// `JobLog`: the output of `job` from byte `from` (past its end: from there), at least one piece, then `End`.
pub(crate) async fn log(
	node: &Arc<Node>,
	job: JobId,
	mut from: u64,
	follow: bool,
	r: &mut Reader,
	w: &mut ServerWrite,
) -> std::io::Result<()> {
	let d = &node.detached;
	let found = match named(&lock(&d.st), job) {
		Some((b, Some(i))) => Ok(b.dir.join(log_name(b.array(), i))),
		Some((b, None)) => Err(format!(
			"{} is an array of {} jobs: name one of them",
			job.short(),
			b.items.len()
		)),
		None => Err(format!(
			"no detached job {} here: `shared-compute jobs` lists them",
			job.short()
		)),
	};
	let path = match found {
		Ok(p) => p,
		Err(message) => return api::send(w, &ApiResponse::Error { message }).await,
	};
	let closed = api::closed(r);
	tokio::pin!(closed);
	let mut first = true;
	loop {
		// Asked before the read: what it wrote until then is in the file.
		let ended = {
			let st = lock(&d.st);
			st.index.get(&job).is_none_or(|(b, i)| {
				let t = &st.batches[b].items[*i];
				t.at.ended() && !t.live
			})
		};
		let p = path.clone();
		let (at, data) = tokio::task::spawn_blocking(move || piece(&p, from))
			.await
			.map_err(std::io::Error::other)??;
		if first || !data.is_empty() {
			first = false;
			from = at + data.len() as u64;
			let data_b64 = base64::engine::general_purpose::STANDARD.encode(&data);
			api::send(w, &ApiResponse::JobLog { from: at, data_b64 }).await?;
		}
		if !data.is_empty() {
			continue;
		}
		if ended || !follow {
			return api::send(w, &ApiResponse::End).await;
		}
		tokio::select! {
			() = tokio::time::sleep(FOLLOW) => {}
			() = &mut closed => return Ok(()),
		}
	}
}

/// Up to [`PIECE`] bytes of `p` from `from` or its end, whichever comes first, and where they begin.
fn piece(p: &Path, from: u64) -> std::io::Result<(u64, Vec<u8>)> {
	let mut f = match File::open(p) {
		Ok(f) => f,
		Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok((0, Vec::new())),
		Err(e) => return Err(e),
	};
	let at = from.min(f.metadata()?.len());
	f.seek(SeekFrom::Start(at))?;
	let mut data = Vec::new();
	f.take(PIECE as u64).read_to_end(&mut data)?;
	Ok((at, data))
}

#[cfg(test)]
mod tests {
	use super::*;

	fn batch(dir: &Path, items: &[&str], retries: u32) -> Batch {
		let n = items.len().max(1);
		let head = Head {
			command: "make".into(),
			jobs: (0..n).map(|_| JobId::random()).collect(),
			items: items.iter().map(|i| i.to_string()).collect(),
			retries,
			..Default::default()
		};
		let req = RunRequest {
			argv: vec!["make".into(), "x={}".into()],
			shell: Some("make {}".into()),
			outputs: vec!["out/{}".into()],
			..Default::default()
		};
		put(&dir.join("head.json"), &head).unwrap();
		put(&dir.join("request.json"), &req).unwrap();
		Batch::new(dir.to_path_buf(), head, Some(req))
	}

	#[test]
	fn a_batch_comes_back_as_its_last_whole_line_says() {
		let dir = tempfile::tempdir().unwrap();
		let mut b = batch(dir.path(), &["a", "b", "c"], 0);
		b.set(&[0, 1], |t| {
			(t.at, t.held, t.runs, t.node) = (At::Placed, true, 1, "server".into())
		})
		.unwrap();
		b.set(&[1], |t| (t.at, t.code) = (At::Exited, Some(0))).unwrap();
		// A kill in the middle of a line.
		let mut f = OpenOptions::new()
			.append(true)
			.open(dir.path().join("items.jsonl"))
			.unwrap();
		f.write_all(br#"{"i":0,"at":"exi"#).unwrap();
		let mut b = read_batch(dir.path()).unwrap().unwrap();
		let at = |b: &Batch| b.items.iter().map(|t| t.at).collect::<Vec<_>>();
		assert_eq!(at(&b), [At::Placed, At::Exited, At::Waiting]);
		assert!(b.items[0].held && b.items[0].node == "server");
		assert_eq!(b.queue, BTreeSet::from([(0, 2)]));
		// The torn line does not take the next one with it.
		b.set(&[0], |t| t.at = At::Failed).unwrap();
		assert_eq!(
			at(&read_batch(dir.path()).unwrap().unwrap()),
			[At::Failed, At::Exited, At::Waiting]
		);
		#[cfg(unix)]
		for f in ["items.jsonl", "head.json", "request.json"] {
			use std::os::unix::fs::PermissionsExt;
			let mode = fs::metadata(dir.path().join(f)).unwrap().permissions().mode();
			assert_eq!(mode & 0o777, 0o600, "{f}");
		}
	}

	#[test]
	fn a_journal_that_does_not_read_is_never_an_empty_one() {
		let dir = tempfile::tempdir().unwrap();
		let id = JobId([1; 16]).to_string();
		let (folder, journal) = (dir.path().join(&id), dir.path().join(&id).join("items.jsonl"));
		fs::create_dir(&folder).unwrap();
		batch(&folder, &["a"], 0);
		assert!(Detached::load(dir.path().into(), 1).unread.is_empty(), "no journal yet");
		fs::create_dir(&journal).unwrap();
		let d = Detached::load(dir.path().into(), 1);
		assert!(
			lock(&d.st).batches.is_empty() && !d.unread.is_empty(),
			"its jobs are not unknown ones"
		);
		assert!(folder.join("request.json").exists());
	}

	#[test]
	fn a_journal_that_cannot_be_rewritten_goes_on() {
		let dir = tempfile::tempdir().unwrap();
		let mut b = batch(dir.path(), &["a", "b"], 0);
		b.set(&[0], |t| t.at = At::Placed).unwrap();
		b.set(&[0], |t| (t.at, t.code) = (At::Exited, Some(0))).unwrap();
		let mut f = OpenOptions::new()
			.append(true)
			.open(dir.path().join("items.jsonl"))
			.unwrap();
		f.write_all(br#"{"i":1,"at":"exi"#).unwrap();
		// Stands in for a full disk.
		fs::create_dir(dir.path().join("items.tmp")).unwrap();
		let mut b = read_batch(dir.path()).unwrap().unwrap();
		assert_eq!((b.items[0].at, b.items[1].at), (At::Exited, At::Waiting));
		b.set(&[1], |t| t.at = At::Cancelled).unwrap();
		let b = read_batch(dir.path()).unwrap().unwrap();
		assert_eq!((b.items[0].at, b.items[1].at), (At::Exited, At::Cancelled));
	}

	#[test]
	fn open_items_without_their_request_end() {
		let dir = tempfile::tempdir().unwrap();
		let mut b = batch(dir.path(), &["a", "b"], 3);
		b.set(&[0], |t| (t.at, t.code) = (At::Exited, Some(0))).unwrap();
		fs::remove_file(dir.path().join("request.json")).unwrap();
		for _ in 0..2 {
			let b = read_batch(dir.path()).unwrap().unwrap();
			assert!(b.ended() && b.queue.is_empty());
			assert_eq!((b.items[0].at, b.items[1].at), (At::Exited, At::Failed));
			assert!(b.items[1].note.contains("request is gone") && b.items[1].ended_ms > 0);
		}
	}

	#[tokio::test]
	async fn a_request_stays_until_the_end_is_told() {
		let dir = tempfile::tempdir().unwrap();
		let id = JobId([1; 16]);
		let folder = dir.path().join(id.to_string());
		fs::create_dir(&folder).unwrap();
		let mut b = batch(&folder, &[], 0);
		b.head.tell = Some(SessionAddr {
			agent: "claude".into(),
			id: "1".into(),
			node: "me".into(),
		});
		put(&folder.join("head.json"), &b.head).unwrap();
		let d = Detached::load(dir.path().into(), 1);
		let request = folder.join("request.json");
		d.tell("me", id, |_, _| panic!("it has not ended")).await;
		d.item(id, 0, |b, i| b.set(&[i], |t| t.at = At::Cancelled).unwrap());
		d.tell("me", id, |_, _| bail!("no space left")).await;
		assert!(request.exists() && lock(&d.st).batches[&id].req.is_some());
		let mut told = String::new();
		d.tell("me", id, |_, text| {
			told = text;
			Ok(())
		})
		.await;
		assert!(told.contains("was cancelled"), "{told}");
		assert!(!request.exists() && lock(&d.st).batches[&id].req.is_none());
		d.tell("me", id, |_, _| panic!("told already")).await;
	}

	#[test]
	fn a_run_is_written_down_before_it_goes() {
		let dir = tempfile::tempdir().unwrap();
		let mut b = batch(dir.path(), &["a", "b"], 0);
		b.goes(0, "server", false).unwrap();
		b.goes(0, "laptop", true).unwrap();
		let t = &read_batch(dir.path()).unwrap().unwrap().items[0];
		assert_eq!((t.at, t.runs, t.held, t.node.as_str()), (At::Placed, 1, true, "laptop"));
		b.set(&[1], |t| t.at = At::Cancelled).unwrap();
		assert!(b.goes(1, "server", false).is_err(), "cancelled before it went");
		assert_eq!(b.items[1].at, At::Cancelled);
		fs::remove_dir_all(dir.path()).unwrap();
		assert!(b.goes(0, "server", false).is_err(), "nothing goes unwritten");
	}

	#[test]
	fn what_goes_again_and_how_often() {
		let dir = tempfile::tempdir().unwrap();
		let no = |later| anyhow::Error::from(NotNow { why: "x".into(), later });
		let unstarted = || {
			let (why, lost) = ("x".into(), false);
			anyhow::Error::from(Unstarted { why, lost })
		};
		let fresh = |items: &[&str]| {
			let mut b = batch(dir.path(), items, 0);
			b.goes(0, "server", true).unwrap();
			b
		};
		let mut b = fresh(&[]);
		assert!((0..9).all(|_| b.again(0, &no(true), false, false).is_some()), "full");
		let tries = (0..9).filter(|_| b.again(0, &no(false), false, false).is_some());
		assert_eq!(tries.count(), 2, "refused for good");
		// The daemon before this one went while it sent the files.
		assert!(fresh(&[]).again(0, &unstarted(), false, true).is_some());
		assert!(fresh(&["a"]).again(0, &unstarted(), false, false).is_some());
		assert!(fresh(&[]).again(0, &unstarted(), false, false).is_none());
		assert!(fresh(&[]).again(0, &unstarted(), true, true).is_none(), "it began");
		let mut b = fresh(&[]);
		b.set(&[0], |t| t.at = At::Running).unwrap();
		assert!(
			b.again(0, &unstarted(), false, true).is_none(),
			"the daemon before this one saw it begin"
		);
	}

	#[test]
	fn a_wait_ends_unless_a_node_took_a_job_of_the_batch() {
		let dir = tempfile::tempdir().unwrap();
		let mut b = batch(dir.path(), &["a", "b"], 0);
		b.head.queue_s = Some(0);
		assert_eq!(b.expired(), None, "no wait began");
		b.idle = Some(Instant::now());
		b.goes(0, "server", false).unwrap();
		assert_eq!(b.expired(), Some(0), "placed, and refused maybe");
		b.items[0].taken = true;
		assert_eq!((b.expired(), b.idle), (None, None));
		b.head.queue_s = Some(3600);
		b.items[0].taken = false;
		b.idle = Some(Instant::now());
		assert_eq!(b.expired(), None);
	}

	#[test]
	fn only_folders_named_by_an_id_and_finished_are_loaded() {
		let dir = tempfile::tempdir().unwrap();
		let (id, half) = (JobId([1; 16]), JobId([0xab; 16]));
		for name in [id.to_string(), half.to_string(), "AB".repeat(16), "other".into()] {
			fs::create_dir(dir.path().join(name)).unwrap();
		}
		batch(&dir.path().join(id.to_string()), &[], 0);
		batch(&dir.path().join("AB".repeat(16)), &[], 0);
		let d = Detached::load(dir.path().into(), 1);
		assert_eq!(lock(&d.st).batches.keys().collect::<Vec<_>>(), [&id]);
		assert!(
			!dir.path().join(half.to_string()).exists(),
			"a start that was never answered"
		);
		assert!(dir.path().join("other").exists());
	}

	#[test]
	fn an_item_goes_into_words_and_globs_but_not_into_shell_text() {
		let dir = tempfile::tempdir().unwrap();
		let b = batch(dir.path(), &["a", "*; rm x"], 0);
		let r = b.request(1).unwrap();
		assert_eq!(r.argv, ["make", "x=*; rm x"]);
		assert_eq!(r.outputs, ["out/\\*; rm x"]);
		assert_eq!(r.shell.as_deref(), Some("make {}"));
		let env: Vec<_> = ["SC_ITEM", "SC_INDEX", "SC_COUNT"]
			.iter()
			.map(|k| r.env[*k].as_str())
			.collect();
		assert_eq!(env, ["*; rm x", "1", "2"]);
	}

	#[test]
	fn a_lost_run_goes_again_as_often_as_it_may() {
		let dir = tempfile::tempdir().unwrap();
		let mut b = batch(dir.path(), &[], 1);
		b.set(&[0], |t| (t.at, t.runs, t.node) = (At::Running, 1, "server".into()))
			.unwrap();
		b.lost(0, "gone").unwrap();
		assert_eq!((b.items[0].at, b.items[0].node.as_str()), (At::Waiting, ""));
		assert!(b.queue.first().unwrap().0 >= now_ms() + 1_000, "not at once");
		b.set(&[0], |t| (t.at, t.runs) = (At::Running, 2)).unwrap();
		b.lost(0, "gone again").unwrap();
		assert_eq!((b.items[0].at, b.items[0].note.as_str()), (At::Failed, "gone again"));
		assert_eq!(
			[1, 2, 3, 20].map(|n| pause(RETRY_MS, n)),
			[2_000, 4_000, 8_000, 300_000]
		);
	}

	#[test]
	fn an_array_shows_its_counts_and_its_first_failure() {
		let dir = tempfile::tempdir().unwrap();
		let mut b = batch(dir.path(), &["a", "b", "c"], 0);
		let id = JobId([7; 16]);
		b.set(&[0], |t| {
			(t.at, t.code, t.cpu_ms, t.peak_mb) = (At::Exited, Some(0), Some(700), Some(900))
		})
		.unwrap();
		// The run before this one used that.
		b.set(&[1], |t| (t.cpu_ms, t.peak_mb) = (Some(5000), Some(5000)))
			.unwrap();
		let line = b.line("me", id, &|_| true);
		assert_eq!((line.state.as_str(), line.code), ("waiting", None));
		assert_eq!((line.cpu_ms, line.peak_mb), (Some(700), Some(900)));
		b.set(&[1, 2], |t| {
			(t.at, t.code) = (At::Exited, Some(t.i as i32 + 3));
			(t.cpu_ms, t.peak_mb) = ((t.i == 1).then_some(300), (t.i == 1).then_some(100));
		})
		.unwrap();
		let line = b.line("me", id, &|_| true);
		assert_eq!(
			(line.cpu_ms, line.peak_mb),
			(Some(1000), Some(900)),
			"summed and highest"
		);
		assert_eq!((line.state.as_str(), line.code), ("exited", Some(4)));
		assert_eq!(line.note.as_deref(), Some("3 jobs: 1 exited 0, 2 exited with an error"));
		let text = b.message("me", id);
		assert!(text.contains(" b: exited 4") && !text.contains(" a: "), "{text}");
	}

	#[test]
	fn a_burst_counts_its_own_jobs_until_the_node_says_more() {
		let node = |busy| {
			let mut n = NodeStatus::default();
			n.info.name = "server".into();
			(n.info.slots.max, n.info.slots.busy) = (4, busy);
			n
		};
		let (mut r, mut nodes) = (Rooms::default(), vec![node(1)]);
		r.apply("me", &mut nodes);
		r.take("me", "server", JobId([1; 16]));
		r.take("me", "server", JobId([2; 16]));
		let mut nodes = vec![node(1)];
		r.apply("me", &mut nodes);
		assert_eq!(nodes[0].info.slots.busy, 3);
		let mut nodes = vec![node(3)];
		r.apply("me", &mut nodes);
		assert_eq!(nodes[0].info.slots.busy, 3, "its own word");
		r.give("me", "server", JobId([1; 16]));
		let mut nodes = vec![node(3)];
		r.apply("me", &mut nodes);
		assert_eq!(nodes[0].info.slots.busy, 2);
	}

	fn log(dir: &Path) -> String {
		String::from_utf8(fs::read(dir.join("log")).unwrap()).unwrap()
	}

	#[test]
	fn a_log_takes_each_frame_once_however_a_kill_cut_it() {
		let dir = tempfile::tempdir().unwrap();
		let mut l = Log::open(dir.path(), "log", 1 << 20).unwrap();
		l.begin(1, "server").unwrap();
		l.push(3, b"one\n").unwrap();
		l.push(5, b"two\n").unwrap();
		// Frame 5 half written: its position was, its bytes not all.
		let f = OpenOptions::new().write(true).open(dir.path().join("log")).unwrap();
		f.set_len(6).unwrap();
		let mut l = Log::open(dir.path(), "log", 1 << 20).unwrap();
		l.push(3, b"one\n").unwrap();
		l.push(5, b"two\n").unwrap();
		l.push(6, b"three\n").unwrap();
		let mut l = Log::open(dir.path(), "log", 1 << 20).unwrap();
		l.push(6, b"three\n").unwrap();
		assert_eq!(log(dir.path()), "one\ntwo\nthree\n");
		// Frames of the next run count from 1 again.
		l.begin(2, "laptop").unwrap();
		l.push(1, b"again\n").unwrap();
		assert!(
			log(dir.path()).ends_with("run 2, on laptop ---\nagain\n"),
			"{}",
			log(dir.path())
		);
	}

	#[test]
	fn a_log_stops_at_its_cap_and_says_so_once() {
		let dir = tempfile::tempdir().unwrap();
		let mut l = Log::open(dir.path(), "log", 8).unwrap();
		l.begin(1, "server").unwrap();
		for s in 1..=5 {
			l.push(s, b"12345").unwrap();
		}
		let mut l = Log::open(dir.path(), "log", 8).unwrap();
		l.push(9, b"12345").unwrap();
		let text = log(dir.path());
		assert!(
			text.starts_with("12345123\n[") && text.matches("is not kept").count() == 1,
			"{text}"
		);
	}

	#[test]
	fn output_waits_for_a_log_that_does_not_open() {
		let dir = tempfile::tempdir().unwrap();
		let mut l = Log::open(dir.path(), "log", 1 << 20).unwrap();
		l.begin(1, "server").unwrap();
		l.push(1, b"one\n").unwrap();
		// Stands in for too many open files.
		let (at, aside) = (dir.path().join("log"), dir.path().join("aside"));
		fs::rename(&at, &aside).unwrap();
		fs::create_dir(&at).unwrap();
		assert!(l.push(2, b"two\n").is_err() && l.begin(2, "laptop").is_err());
		fs::remove_dir(&at).unwrap();
		fs::rename(&aside, &at).unwrap();
		l.push(2, b"two\n").unwrap();
		l.begin(2, "laptop").unwrap();
		assert_eq!(
			log(dir.path()),
			"one\ntwo\n\n--- shared-compute: run 2, on laptop ---\n"
		);
	}
}
