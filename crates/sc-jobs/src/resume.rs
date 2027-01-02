//! Restarts (DESIGN.md, Jobs, Restarts): the frames an executor keeps until the origin has them, and the origin's
//! record of a job a new daemon takes up.

use crate::run::{FRAME_BYTES, Kill, KillTx, set_kill, weight};
use crate::{FrameTx, fsx, lock};
use anyhow::{Context, Result};
use sc_config::Paths;
use sc_proto::codec::{from_cbor, to_cbor};
use sc_proto::{FileEntry, JobFrame, JobId, JobMsg, JobSpec};
use serde::{Deserialize, Serialize};
use std::collections::{HashSet, VecDeque};
use std::fs;
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use tokio::sync::watch;

/// Bytes an executor sends again for one job beyond twice what its origin acknowledged; past them a replay ends
/// the job. Room for the results of a job at the default `max_download_mb` twice, none of them acknowledged, with
/// the envelopes of their chunks.
pub(crate) const REPLAY_FREE: u64 = (4 << 30) + (256 << 20);
/// What a frame costs to send beyond its weight: its sealed and signed envelope (hybrid post-quantum, about 6.5 KiB).
const ENVELOPE: u64 = 8 << 10;
/// Replays that send a frame between two signs of progress (a `Got` that frees a frame, an `after` past every
/// earlier one); one more ends the job.
pub(crate) const STUCK: u32 = 16;

/// A frame kept for sending again: whole, or a `Blob` of the results as where to read it again.
#[derive(Clone)]
enum Item {
	Msg(Box<JobMsg>),
	Blob {
		path: String,
		offset: u64,
		len: usize,
		last: bool,
	},
}

#[derive(Default)]
struct State {
	/// The `seq` of the last frame sent.
	last: u32,
	/// Frames the origin has not acknowledged: `seq`, frame, weight.
	items: VecDeque<(u32, Item, usize)>,
	bytes: usize,
	/// Past [`FRAME_BYTES`]: the job is stopped and nothing is kept any more.
	overflowed: bool,
	/// The job let go of its results: nothing is kept, and a `Resume` is refused.
	closed: bool,
	/// The job sent its last frame.
	ended: bool,
	/// Bytes replays sent, and bytes of frames the origin acknowledged, each frame as it goes out.
	spent: u64,
	acked: u64,
	/// The `after` of the latest `Resume` no replay took yet; while one runs, it stops for it.
	want: Option<u32>,
	/// The highest `after` a replay served, and the replays that sent a frame since the last progress.
	top: u32,
	stuck: u32,
	/// Where a replay stopped because the link was down: it goes on from there once the link is back.
	stalled: Option<u32>,
	replaying: bool,
	/// The replay task, while it may run.
	tasks: Vec<tokio::task::AbortHandle>,
}

/// What `item` costs when it goes out: its envelope and its weight as sent, a `Blob` with the bytes read again.
fn cost(item: &Item, w: usize) -> u64 {
	ENVELOPE
		+ match item {
			Item::Blob { path, len, .. } => (256 + path.len() + len) as u64,
			Item::Msg(_) => w as u64,
		}
}

/// What an executor keeps of the frames it sent one job's origin, until the origin acknowledges them (`Got`). Live
/// frames and a replay take `order` in turn, so the origin gets them in `seq` order.
pub(crate) struct Log {
	order: tokio::sync::Mutex<()>,
	st: Mutex<State>,
	/// Where the results are read again from while the job holds them (its workspace lock, its processes dead). A
	/// read takes this lock, and so does [`Log::close`], so no read happens after the hold.
	results: Mutex<Option<PathBuf>>,
	kill: KillTx,
	/// Set once the job ended and the origin has every frame.
	released: watch::Sender<bool>,
	/// [`REPLAY_FREE`], lower in tests.
	free: u64,
}

/// A job's hold on its results: once it drops, no replay reads them (see [`Log::close`]).
pub(crate) struct Results(Arc<Log>);

impl Drop for Results {
	fn drop(&mut self) {
		self.0.close();
	}
}

impl Log {
	pub(crate) fn new(kill: KillTx) -> Self {
		Self::with_free(kill, REPLAY_FREE)
	}

	pub(crate) fn with_free(kill: KillTx, free: u64) -> Self {
		Self {
			order: tokio::sync::Mutex::new(()),
			st: Mutex::default(),
			results: Mutex::default(),
			kill,
			released: watch::channel(false).0,
			free,
		}
	}

	/// Number `msg`, keep it, and send it. Past [`FRAME_BYTES`] unacknowledged the job is stopped.
	pub(crate) async fn send(&self, tx: &FrameTx, dest: &str, job: JobId, msg: JobMsg) {
		let _order = self.order.lock().await;
		let seq = self.keep(&msg);
		let _ = tx.send((dest.into(), JobFrame { job, seq, msg })).await;
	}

	/// Number `msg` and keep it, unless the job let go of its frames.
	fn keep(&self, msg: &JobMsg) -> u32 {
		let results = lock(&self.results).is_some();
		let mut st = lock(&self.st);
		st.last += 1;
		let seq = st.last;
		if st.closed || st.overflowed {
			return seq;
		}
		let item = match (msg, results) {
			(
				JobMsg::Blob {
					path,
					offset,
					data,
					last,
				},
				true,
			) => Item::Blob {
				path: path.clone(),
				offset: *offset,
				len: data.len(),
				last: *last,
			},
			_ => Item::Msg(Box::new(msg.clone())),
		};
		let w = match &item {
			Item::Blob { path, .. } => 256 + path.len(),
			Item::Msg(m) => weight(m),
		};
		st.items.push_back((seq, item, w));
		st.bytes += w;
		if st.bytes > FRAME_BYTES {
			// Nothing more is kept: the job ends, and no new daemon could take it up.
			st.overflowed = true;
			st.items = VecDeque::new();
			st.bytes = 0;
			set_kill(&self.kill, Kill::Overflow);
		}
		seq
	}

	/// The `seq` of the last frame sent.
	pub(crate) fn last(&self) -> u32 {
		lock(&self.st).last
	}

	/// Whether the job was stopped because the origin acknowledged too little.
	pub(crate) fn overflowed(&self) -> bool {
		lock(&self.st).overflowed
	}

	/// From now on a `Blob` is kept as where to read it again under `root`, until the [`Results`] drops: the job
	/// holds its workspace lock and its processes are dead as long as it lives.
	pub(crate) fn results_from(self: &Arc<Self>, root: &Path) -> Results {
		*lock(&self.results) = Some(root.to_path_buf());
		Results(self.clone())
	}

	/// The job lets go of its results: once this returns, no replay reads them, every replay is stopped (and the
	/// frames it took dropped with it), nothing is kept and a `Resume` is refused.
	pub(crate) fn close(&self) {
		*lock(&self.results) = None;
		let mut st = lock(&self.st);
		st.closed = true;
		st.items = VecDeque::new();
		st.bytes = 0;
		st.replaying = false;
		for t in st.tasks.drain(..) {
			t.abort();
		}
	}

	/// A `Resume`: the running replay stops for it, so one runs at a time and a burst costs a field. Whether none
	/// runs, so the caller starts one that serves [`Log::next_resume`] until it is `None`.
	pub(crate) fn resume(&self, after: u32) -> bool {
		let mut st = lock(&self.st);
		st.want = Some(after);
		st.stalled = None;
		!std::mem::replace(&mut st.replaying, true)
	}

	/// The link to the origin is back: a replay that stopped while it was down goes on from where it stopped.
	/// Whether none runs, so the caller starts one, as for [`Log::resume`].
	pub(crate) fn wake(&self) -> bool {
		let mut st = lock(&self.st);
		match st.stalled.take() {
			Some(at) if st.want.is_none() && !st.closed => {
				st.want = Some(at);
				!std::mem::replace(&mut st.replaying, true)
			}
			_ => false,
		}
	}

	/// Serve [`Log::next_resume`] until it is `None`, in `order` throughout, so no live frame goes out between two
	/// replays. An error ends the job, as for [`Log::replay`].
	pub(crate) async fn serve(
		&self,
		tx: &FrameTx,
		dest: &str,
		job: JobId,
		reachable: &(dyn Fn(&str) -> bool + Send + Sync),
	) -> Result<(), String> {
		let _order = self.order.lock().await;
		while let Some(after) = self.next_resume() {
			self.replay_in_order(tx, dest, job, after, reachable).await?;
		}
		Ok(())
	}

	/// The `after` of the latest `Resume` not served yet; `None` ends the replay task.
	pub(crate) fn next_resume(&self) -> Option<u32> {
		let mut st = lock(&self.st);
		let next = st.want.take();
		st.replaying = next.is_some();
		next
	}

	/// Run `replay`, the task that serves [`Log::next_resume`], until it ends or [`Log::close`] stops it.
	pub(crate) fn spawn(&self, replay: impl Future<Output = ()> + Send + 'static) {
		let mut st = lock(&self.st);
		st.tasks.retain(|t| !t.is_finished());
		st.tasks.push(tokio::spawn(replay).abort_handle());
	}

	/// The job has all its inputs: a `Need` sent again asks for nothing, so a new daemon sends no input twice (the
	/// files there may have changed since, the job's own results among them).
	pub(crate) fn inputs_in(&self) {
		let mut st = lock(&self.st);
		let State { items, bytes, .. } = &mut *st;
		for (_, item, w) in items.iter_mut() {
			if let Item::Msg(m) = item
				&& matches!(**m, JobMsg::Need { .. })
			{
				**m = JobMsg::Need { paths: Vec::new() };
				let now = weight(m);
				*bytes = *bytes - *w + now;
				*w = now;
			}
		}
	}

	/// The origin has every frame up to `seq`.
	pub(crate) fn got(&self, seq: u32) {
		let mut st = lock(&self.st);
		while st.items.front().is_some_and(|i| i.0 <= seq) {
			if let Some((_, item, w)) = st.items.pop_front() {
				st.bytes -= w;
				st.acked += cost(&item, w);
				st.stuck = 0;
			}
		}
		if st.ended && st.items.is_empty() {
			self.released.send_replace(true);
		}
	}

	/// The job sent its last frame: [`Log::released`] once the origin has them all.
	pub(crate) fn end(&self) {
		let mut st = lock(&self.st);
		st.ended = true;
		if st.items.is_empty() {
			self.released.send_replace(true);
		}
	}

	/// Resolves once the job ended and the origin has every frame.
	pub(crate) async fn released(&self) {
		let _ = self.released.subscribe().wait_for(|r| *r).await;
	}

	/// Send every kept frame after `after` again, in order, before any new one; stop early for a newer `Resume` or
	/// once `reachable` says the link is down (the frames would go nowhere; [`Log::wake`] goes on from there). Each
	/// frame is taken and paid for as it goes, so over the job's life replays send at most `free` ([`REPLAY_FREE`])
	/// plus twice the bytes of the frames the origin acknowledged (`Got`), each with its envelope; the frame past
	/// that ends the job, and so does a replay past [`STUCK`] without progress. An honest origin acknowledges what a
	/// replay brings, so a link that drops often does not end a long job. A `Resume` can come after a `Got` that was
	/// sent later: the replay then starts at the first frame held. An error says why the job cannot be taken up:
	/// those bounds, frames it never sent, or results it cannot read again.
	#[cfg(all(test, unix))]
	pub(crate) async fn replay(
		&self,
		tx: &FrameTx,
		dest: &str,
		job: JobId,
		after: u32,
		reachable: &(dyn Fn(&str) -> bool + Send + Sync),
	) -> Result<(), String> {
		let _order = self.order.lock().await;
		self.replay_in_order(tx, dest, job, after, reachable).await
	}

	/// [`Log::replay`] for a caller that holds `order`.
	async fn replay_in_order(
		&self,
		tx: &FrameTx,
		dest: &str,
		job: JobId,
		after: u32,
		reachable: &(dyn Fn(&str) -> bool + Send + Sync),
	) -> Result<(), String> {
		let after = {
			let mut st = lock(&self.st);
			if st.closed {
				return Err("it ended".into());
			}
			if st.overflowed {
				return Err(format!("it kept no frames past {} MiB", FRAME_BYTES >> 20));
			}
			let first = st.items.front().map_or(st.last + 1, |i| i.0);
			if after > st.last {
				return Err(format!(
					"asked for the frames after {after}, but this node holds {first} to {}",
					st.last
				));
			}
			let after = after.max(first.saturating_sub(1));
			if after > st.top {
				(st.top, st.stuck) = (after, 0);
			}
			after
		};
		let mut at = after;
		loop {
			if !reachable(dest) {
				lock(&self.st).stalled = Some(at);
				return Ok(());
			}
			let (seq, item) = {
				let mut st = lock(&self.st);
				if st.want.is_some() {
					return Ok(());
				}
				let i = st.items.partition_point(|x| x.0 <= at);
				let Some((seq, item, w)) = st.items.get(i).map(|(s, i, w)| (*s, i.clone(), *w)) else {
					return Ok(());
				};
				if at == after {
					st.stuck += 1;
					if st.stuck > STUCK {
						return Err(format!("taken up {STUCK} times without progress"));
					}
				}
				let c = cost(&item, w);
				if st.spent + c > self.free + 2 * st.acked {
					return Err(format!(
						"taken up too often without progress: {} MiB sent again",
						st.spent >> 20
					));
				}
				st.spent += c;
				(seq, item)
			};
			at = seq;
			let msg = match item {
				Item::Msg(m) => *m,
				Item::Blob {
					path,
					offset,
					len,
					last,
				} => {
					// Under the lock the end of the hold takes: a read is done before it, or not at all.
					let data = {
						let root = lock(&self.results);
						let root = root.as_deref().ok_or("it ended")?;
						read_at(&root.join(&path), offset, len)
							.map_err(|e| format!("reading {} again: {e}", path.escape_debug()))?
					};
					JobMsg::Blob {
						path,
						offset,
						data,
						last,
					}
				}
			};
			let _ = tx.send((dest.into(), JobFrame { job, seq, msg })).await;
		}
	}
}

/// `len` bytes of `p` from `offset`, never through a link.
fn read_at(p: &Path, offset: u64, len: usize) -> std::io::Result<Vec<u8>> {
	let mut f = fsx::open_nofollow(p)?;
	f.seek(SeekFrom::Start(offset))?;
	let mut data = vec![0; len];
	f.read_exact(&mut data)?;
	Ok(data)
}

/// What the origin keeps on disk of a job a new daemon may take up: never the whole `argv` or `shell` (`command` is
/// what `jobs` lists, as `jobs.jsonl` keeps it), nor `env` or output.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub(crate) struct Record {
	pub executor: String,
	pub root: String,
	/// Absolute: where a no-inputs job's results land.
	pub cwd: String,
	pub workspace: String,
	/// As `jobs` lists it.
	pub command: String,
	pub started_ms: u64,
	pub outputs: Vec<String>,
	pub return_changed: bool,
	pub no_inputs: bool,
	pub keep_remote: bool,
	/// The daemon owns the job: it waits for no client, and a stop leaves it.
	pub detached: bool,
	/// As submitted: the Artefacts rules and "changed here during the job" judge against it.
	pub manifest: Vec<FileEntry>,
}

impl Record {
	/// The spec the results are judged by: no command, no environment.
	pub(crate) fn spec(&self) -> JobSpec {
		JobSpec {
			workspace: self.workspace.clone(),
			manifest: self.manifest.clone(),
			outputs: self.outputs.clone(),
			return_changed: self.return_changed,
			no_inputs: self.no_inputs,
			keep_remote: self.keep_remote,
			resume: true,
			..Default::default()
		}
	}
}

fn file(paths: &Paths, job: JobId, ext: &str) -> PathBuf {
	paths.running_jobs().join(format!("{job}.{ext}"))
}

/// Write `bytes` to `p` by rename, mode 600, in a folder only this user reads.
fn put(p: &Path, bytes: &[u8]) -> Result<()> {
	let d = p.parent().context("no folder")?;
	fsx::private_dir(d)?;
	let mut tmp = tempfile::NamedTempFile::new_in(d)?;
	tmp.write_all(bytes)?;
	tmp.persist(p)?;
	Ok(())
}

/// Keep `rec` for `job`, acknowledged up to nothing yet.
pub(crate) fn save(paths: &Paths, job: JobId, rec: &Record) -> Result<()> {
	acked(paths, job, 0)?;
	put(&file(paths, job, "cbor"), &to_cbor(rec)?)
}

/// The origin acknowledged up to `seq`.
pub(crate) fn acked(paths: &Paths, job: JobId, seq: u32) -> Result<()> {
	put(&file(paths, job, "got"), seq.to_string().as_bytes())
}

/// Forget `job`'s record.
pub(crate) fn remove(paths: &Paths, job: JobId) {
	for ext in ["cbor", "got"] {
		let _ = fs::remove_file(file(paths, job, ext));
	}
}

/// Most bytes of one record: a manifest as big as an executor takes by default (`jobs.pending_manifest_mb`) fits.
const MAX_RECORD: u64 = 256 << 20;
/// Most records a start takes up, of plain jobs and of detached ones (a few arrays of `ARRAY_MAX`); more are removed.
const MAX_RECORDS: [usize; 2] = [1_024, 100_000];

/// Every record, with what it acknowledged. One that does not read, is too big or past [`MAX_RECORDS`] is removed,
/// and so is what a crash left: a `.got` without its record, a file half written.
pub(crate) fn load(paths: &Paths) -> Vec<(JobId, Record, u32)> {
	let mut out = Vec::new();
	let mut n = [0; 2];
	for e in fs::read_dir(paths.running_jobs()).into_iter().flatten().flatten() {
		let name = e.file_name().to_string_lossy().into_owned();
		let orphan = name
			.strip_suffix(".got")
			.and_then(|j| j.parse::<JobId>().ok())
			.is_some_and(|j| !file(paths, j, "cbor").exists());
		if orphan || name.starts_with(".tmp") {
			let _ = fs::remove_file(e.path());
			continue;
		}
		let Some(job) = name.strip_suffix(".cbor").and_then(|j| j.parse::<JobId>().ok()) else {
			continue;
		};
		let rec = read(&e.path(), MAX_RECORD).and_then(|b| from_cbor::<Record>(&b).ok());
		let got = read(&file(paths, job, "got"), 16)
			.and_then(|b| String::from_utf8(b).ok())
			.and_then(|s| s.trim().parse::<u32>().ok())
			// The frame after it has a number too.
			.filter(|g| g.checked_add(1).is_some());
		match (rec, got) {
			(Some(r), Some(g))
				if sc_config::is_name(&r.executor)
					&& Path::new(&r.root).is_absolute()
					&& Path::new(&r.cwd).is_absolute() =>
			{
				let kind = usize::from(r.detached);
				if n[kind] >= MAX_RECORDS[kind] {
					tracing::warn!("more than {} job records: removed job {}'s", n[kind], job.short());
					remove(paths, job);
					continue;
				}
				n[kind] += 1;
				out.push((job, r, g))
			}
			_ => {
				tracing::warn!("removed an unreadable record of job {}", job.short());
				remove(paths, job);
			}
		}
	}
	out
}

/// The bytes of `p`, if it holds at most `max`.
fn read(p: &Path, max: u64) -> Option<Vec<u8>> {
	let mut b = Vec::new();
	fs::File::open(p).ok()?.take(max + 1).read_to_end(&mut b).ok()?;
	(b.len() as u64 <= max).then_some(b)
}

/// Remove every record but those of `keep`: a stop that is not a `Restart`.
pub(crate) fn remove_all_but(paths: &Paths, keep: &HashSet<JobId>) {
	for e in fs::read_dir(paths.running_jobs()).into_iter().flatten().flatten() {
		let job = e.path().file_stem().and_then(|j| j.to_str()?.parse::<JobId>().ok());
		if !job.is_some_and(|j| keep.contains(&j)) {
			let _ = fs::remove_file(e.path());
		}
	}
}
