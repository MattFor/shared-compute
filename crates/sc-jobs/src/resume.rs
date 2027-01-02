//! Restarts (DESIGN.md, Jobs, Restarts): the frames an executor keeps until the origin has them, and the origin's
//! record of a job a new daemon takes up.

use crate::run::{FRAME_BYTES, Flow, Kill, KillTx, OUTPUT_CHUNK, or_stop, paced, set_kill, weight};
use crate::{FrameTx, Reachable, fsx, lock};
use anyhow::{Context, Result};
use sc_config::Paths;
use sc_proto::api::ARRAY_MAX;
use sc_proto::codec::{from_cbor, to_cbor};
use sc_proto::{FileEntry, JobFrame, JobId, JobMsg, JobSpec, Stream};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeSet, HashSet, VecDeque};
use std::fs;
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;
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
/// With a [`Flow`], output not acknowledged waits for the origin past this, so that it never reaches [`FRAME_BYTES`]:
/// what is under way, and what the origin passed on and its client has not written out.
const OUTPUT_BYTES: usize = FRAME_BYTES / 4 * 3;
/// What a range of a [`Spool`] counts in a log, and most bytes of a log while it takes more of them.
const RANGE: usize = 96;
const RANGES_BYTES: usize = FRAME_BYTES / 2;
/// A replay that waits for room looks at the link this often.
const LOOK: Duration = Duration::from_secs(1);

/// A frame kept for sending again: whole, a `Blob` of the results as where to read it again, or an `Output` as its
/// range in the [`Spool`].
#[derive(Clone)]
enum Item {
	Msg(Box<JobMsg>),
	Blob {
		path: String,
		offset: u64,
		len: usize,
		last: bool,
	},
	Output {
		stream: Stream,
		offset: u64,
		len: usize,
	},
}

/// The output of a detached job on disk (`<state>/spool/<job>`, mode 600) while its origin does not have it: it never
/// waits for an origin that is away. The file goes with the log.
pub(crate) struct Spool {
	path: PathBuf,
	/// The file and its length.
	file: Arc<Mutex<(fs::File, u64)>>,
	/// Most bytes of output kept (`jobs.detach_log_mb`).
	max: u64,
	reach: Reachable,
}

impl Spool {
	pub(crate) fn new(dir: &Path, job: JobId, max_mb: u64, reach: Reachable) -> Result<Self> {
		fsx::private_dir(dir)?;
		let path = dir.join(job.to_string());
		let file = tempfile::NamedTempFile::new_in(dir)?.persist(&path)?;
		Ok(Self {
			path,
			file: Arc::new(Mutex::new((file, 0))),
			max: max_mb.saturating_mul(1 << 20),
			reach,
		})
	}

	fn len(&self) -> u64 {
		lock(&self.file).1
	}

	/// Write `data` at the end; returns where it begins. A write cut off by a kill leaves a hole nothing names.
	async fn put(&self, data: Vec<u8>) -> std::io::Result<u64> {
		let file = self.file.clone();
		let write = move || {
			let mut f = lock(&file);
			let at = f.1;
			f.0.seek(SeekFrom::Start(at))?;
			f.0.write_all(&data)?;
			f.1 += data.len() as u64;
			Ok(at)
		};
		tokio::task::spawn_blocking(write)
			.await
			.map_err(std::io::Error::other)?
	}
}

impl Drop for Spool {
	fn drop(&mut self) {
		let _ = fs::remove_file(&self.path);
	}
}

#[derive(Default)]
struct State {
	/// The `seq` of the last frame.
	last: u32,
	/// The last frame that went out at least once, and the one that went out last. Only a detached job's frames are
	/// kept before they go out.
	out: u32,
	cursor: u32,
	/// The command ended: what follows is acknowledged only with the job's end.
	exited: bool,
	/// Output of a detached job is no longer kept, and the log said so.
	full: bool,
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

/// The weight of `item` as it goes out, `w` in the log: a `Blob` or a range with the bytes read again.
fn sent_weight(item: &Item, w: usize) -> usize {
	match item {
		Item::Blob { path, len, .. } => 256 + path.len() + len,
		Item::Output { len, .. } => 256 + len,
		Item::Msg(_) => w,
	}
}

/// What `item` costs when it goes out: its envelope and its weight.
fn cost(item: &Item, w: usize) -> u64 {
	ENVELOPE + sent_weight(item, w) as u64
}

/// What an executor keeps of the frames it sent one job's origin, until the origin acknowledges them (`Got`). Live
/// frames and a replay take `order` in turn, so the origin gets them in `seq` order. With a [`Spool`] (a detached job)
/// a live frame is only kept, and the replay task sends it once the origin has room for it.
///
/// Nobody waits for room in the [`Flow`] with `order` but a replay, and that wait ends with a kill, with the link, for a
/// newer `Resume` and at [`Log::close`]: so a control frame waits for `order` at most as long as the job goes on.
pub(crate) struct Log {
	order: tokio::sync::Mutex<()>,
	st: Mutex<State>,
	flow: Arc<Flow>,
	spool: Option<Spool>,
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
pub(crate) struct Results(Option<Arc<Log>>);

impl Results {
	/// The job failed while it returned them: no replay reads them, and the chunks not acknowledged go out empty, so that
	/// the frames before and after them still arrive.
	pub(crate) fn fail(mut self) {
		let Some(log) = self.0.take() else { return };
		*lock(&log.results) = None;
		let mut st = lock(&log.st);
		let State { items, bytes, .. } = &mut *st;
		for (_, item, w) in items.iter_mut().filter(|i| matches!(i.1, Item::Blob { .. })) {
			let m = nothing();
			*bytes = *bytes - *w + weight(&m);
			*w = weight(&m);
			*item = Item::Msg(Box::new(m));
		}
	}
}

impl Drop for Results {
	fn drop(&mut self) {
		if let Some(log) = &self.0 {
			log.close();
		}
	}
}

/// A frame that says nothing, in place of one that cannot be sent any more.
fn nothing() -> JobMsg {
	JobMsg::Output {
		stream: Stream::Stderr,
		data: Vec::new(),
	}
}

impl Log {
	pub(crate) fn new(kill: KillTx, flow: Arc<Flow>, spool: Option<Spool>) -> Self {
		Self {
			order: tokio::sync::Mutex::new(()),
			st: Mutex::default(),
			flow,
			spool,
			results: Mutex::default(),
			kill,
			released: watch::channel(false).0,
			free: REPLAY_FREE,
		}
	}

	#[cfg(all(test, unix))]
	pub(crate) fn with_free(kill: KillTx, free: u64) -> Self {
		Self {
			free,
			..Self::new(kill, Flow::new(false), None)
		}
	}

	/// Whether it belongs to a detached job: it goes on without its origin.
	pub(crate) fn detached(&self) -> bool {
		self.spool.is_some()
	}

	/// Number `msg`, keep it, and send it, once there is room for it when it is [`paced`]. Past [`FRAME_BYTES`]
	/// unacknowledged the job is stopped. For a detached job it waits for nothing but the disk.
	pub(crate) async fn send(self: &Arc<Self>, tx: &FrameTx, dest: &str, job: JobId, msg: JobMsg) {
		if let Some(sp) = self.spool.as_ref().filter(|_| !lock(&self.st).closed) {
			match msg {
				JobMsg::Output { stream, data } => self.spool_output(sp, stream, data).await,
				msg => {
					self.keep(&msg);
				}
			}
			let idle = {
				let mut st = lock(&self.st);
				!st.closed && st.stalled.is_none() && !std::mem::replace(&mut st.replaying, true)
			};
			if idle {
				self.start(tx.clone(), dest.into(), job, sp.reach.clone());
			}
			return;
		}
		let w = paced(&msg).then(|| weight(&msg));
		let output = matches!(msg, JobMsg::Output { .. });
		let fits = || w.is_none_or(|w| self.flow.fits(w) && !(output && self.output_waits(w)));
		loop {
			// Without `order`: a replay that the origin asks for meanwhile may be what makes the room.
			self.flow.wait(fits).await;
			let _order = self.order.lock().await;
			if !fits() {
				continue;
			}
			let seq = self.keep(&msg);
			self.flow.sent(seq, w);
			let _ = tx.send((dest.into(), JobFrame { job, seq, msg })).await;
			return;
		}
	}

	/// Whether output of weight `w` waits until the origin acknowledges more. Only before the exit: what follows it is
	/// acknowledged with the job's end.
	fn output_waits(&self, w: usize) -> bool {
		let st = lock(&self.st);
		self.flow.on() && !st.exited && !st.closed && st.bytes + w > OUTPUT_BYTES
	}

	/// Keep output of a detached job as a range of `sp`, up to its cap.
	async fn spool_output(&self, sp: &Spool, stream: Stream, mut data: Vec<u8>) {
		let (full, bytes) = {
			let st = lock(&self.st);
			(st.full, st.bytes)
		};
		if full {
			return;
		}
		let room = sp.max.saturating_sub(sp.len());
		let mut why = None;
		if data.len() as u64 > room {
			data.truncate(room as usize);
			why = Some(format!("past {} MB (jobs.detach_log_mb)", sp.max >> 20));
		} else if bytes > RANGES_BYTES {
			data.clear();
			why = Some("in more pieces than this node holds for an origin that is away".into());
		}
		let len = data.len();
		if len > 0 {
			match sp.put(data).await {
				Ok(offset) => self.keep_range(stream, offset, len),
				Err(e) => why = Some(format!("that this node cannot write ({e})")),
			}
		}
		if let Some(why) = why {
			lock(&self.st).full = true;
			self.keep(&JobMsg::Output {
				stream: Stream::Stderr,
				data: format!("shared-compute: output {why} is dropped from here on\n").into_bytes(),
			});
		}
	}

	/// Keep an `Output` that is `len` bytes of the spool at `offset`; it joins the one before while that has not gone
	/// out, so a command that writes line by line costs a frame for each [`OUTPUT_CHUNK`].
	fn keep_range(&self, stream: Stream, offset: u64, len: usize) {
		let mut st = lock(&self.st);
		if st.closed || st.overflowed {
			return;
		}
		let out = st.out;
		if let Some((
			seq,
			Item::Output {
				stream: s,
				offset: o,
				len: l,
			},
			_,
		)) = st.items.back_mut()
			&& *seq > out
			&& *s == stream
			&& *o + *l as u64 == offset
			&& *l + len <= OUTPUT_CHUNK
		{
			*l += len;
			return;
		}
		st.last += 1;
		let seq = st.last;
		st.items.push_back((seq, Item::Output { stream, offset, len }, RANGE));
		st.bytes += RANGE;
	}

	/// Number `msg` and keep it, unless the job let go of its frames.
	fn keep(&self, msg: &JobMsg) -> u32 {
		let results = lock(&self.results).is_some();
		let mut st = lock(&self.st);
		st.last += 1;
		let seq = st.last;
		if self.spool.is_none() {
			st.out = seq;
		}
		st.exited |= matches!(msg, JobMsg::Exited { .. });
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
			Item::Output { .. } => RANGE,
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
		Results(Some(self.clone()))
	}

	/// The result files that a replay may still read.
	pub(crate) fn result_files(&self) -> BTreeSet<String> {
		let st = lock(&self.st);
		let blob = |(_, i, _): &(u32, Item, usize)| match i {
			Item::Blob { path, .. } => Some(path.clone()),
			_ => None,
		};
		st.items.iter().filter_map(blob).collect()
	}

	/// The results were copied to `root`: once this returns, no replay reads them where they were.
	pub(crate) fn results_moved(&self, root: &Path) {
		if let Some(r) = &mut *lock(&self.results) {
			*r = root.to_path_buf();
		}
	}

	/// The job lets go of its results: once this returns, no replay reads them, every replay is stopped (and the
	/// frames it took dropped with it), nothing is kept and a `Resume` is refused.
	pub(crate) fn close(&self) {
		let mut st = lock(&self.st);
		st.closed = true;
		st.items = VecDeque::new();
		st.bytes = 0;
		st.replaying = false;
		for t in st.tasks.drain(..) {
			t.abort();
		}
		drop(st);
		*lock(&self.results) = None;
		self.flow.wake();
	}

	/// A `Resume`: the running replay stops for it, so one runs at a time and a burst costs a field. Whether none
	/// runs, so the caller starts one that serves [`Log::next_resume`] until it is `None`.
	pub(crate) fn resume(&self, after: u32) -> bool {
		let mut st = lock(&self.st);
		st.want = Some(after);
		st.stalled = None;
		let idle = !std::mem::replace(&mut st.replaying, true);
		drop(st);
		self.flow.wake();
		idle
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
		self: &Arc<Self>,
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

	/// The `after` of the latest `Resume` not served yet, or where the frames of a detached job that did not go out yet
	/// begin; `None` ends the replay task.
	pub(crate) fn next_resume(&self) -> Option<u32> {
		let mut st = lock(&self.st);
		// After a kill a replay ends at once: going on would spin until the log is closed.
		let killed = self.kill.borrow().is_some_and(|k| k != Kill::Timeout);
		let more = self.spool.is_some() && st.stalled.is_none() && !st.closed && !killed && st.cursor < st.last;
		let next = st.want.take().or_else(|| more.then_some(st.cursor));
		st.replaying = next.is_some();
		drop(st);
		if next.is_none() {
			self.flow.wake();
		}
		next
	}

	/// Resolves once every frame of a detached job went out.
	pub(crate) async fn all_out(&self) {
		let out = || {
			let st = lock(&self.st);
			st.cursor >= st.last && !st.replaying
		};
		self.flow.wait(out).await;
	}

	/// Start the task that serves [`Log::next_resume`]; a replay that cannot go on ends the job.
	pub(crate) fn start(self: &Arc<Self>, tx: FrameTx, origin: String, job: JobId, reach: Reachable) {
		let log = self.clone();
		self.spawn(async move {
			if let Err(why) = log.serve(&tx, &origin, job, &*reach).await {
				tracing::info!("job {job:?} from {origin} not taken up: {why}");
				let msg = JobMsg::Error {
					reason: format!("job {} not taken up: {why}", job.short()),
					lost: false,
					unstarted: false,
				};
				// Outside the job's numbered frames (`seq` 0), and without custody.
				let _ = tx.send((origin, JobFrame { job, seq: 0, msg })).await;
				set_kill(&log.kill, Kill::Cancel);
			}
		});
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
		drop(st);
		self.flow.wake();
	}

	/// Send the last frame again if it went out and nothing else goes now.
	pub(crate) fn repeat_last(&self, tx: &FrameTx, dest: &str, job: JobId) {
		let Ok(_order) = self.order.try_lock() else { return };
		let last = {
			let st = lock(&self.st);
			st.items.back().filter(|x| x.0 <= st.out).cloned()
		};
		if let Some((seq, Item::Msg(msg), _)) = last {
			let _ = tx.try_send((dest.into(), JobFrame { job, seq, msg: *msg }));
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
	///
	/// Each paced frame waits for room in the [`Flow`]. A frame of a detached job that goes out for the first time
	/// counts in none of the bounds.
	#[cfg(all(test, unix))]
	pub(crate) async fn replay(
		self: &Arc<Self>,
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
		self: &Arc<Self>,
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
			if after > st.top && after < st.out {
				(st.top, st.stuck) = (after, 0);
			}
			st.cursor = after;
			after
		};
		self.flow.again(after);
		let mut kill = self.kill.subscribe();
		let mut at = after;
		loop {
			if !reachable(dest) {
				lock(&self.st).stalled = Some(at);
				// Back in between: its `NodeUp` came too early to find this stalled.
				if !reachable(dest) {
					return Ok(());
				}
				lock(&self.st).stalled = None;
			}
			let (seq, item, w) = {
				let mut st = lock(&self.st);
				if st.want.is_some() {
					return Ok(());
				}
				let i = st.items.partition_point(|x| x.0 <= at);
				let Some((seq, item, w)) = st.items.get(i).map(|(s, i, w)| (*s, i.clone(), *w)) else {
					return Ok(());
				};
				let control = matches!(&item, Item::Msg(m) if !paced(m));
				let room = (!control).then(|| sent_weight(&item, w));
				if room.is_none_or(|w| self.flow.fits(w)) {
					if seq <= st.out {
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
					}
					(st.out, st.cursor) = (st.out.max(seq), seq);
					self.flow.sent(seq, room);
					(seq, Some(item), 0)
				} else {
					(seq, None, room.unwrap_or(0))
				}
			};
			let Some(item) = item else {
				let more = || self.flow.fits(w) || lock(&self.st).want.is_some();
				let look = async {
					let _ = tokio::time::timeout(LOOK, self.flow.wait(more)).await;
				};
				// After a kill nothing of this matters, and the job's last frame waits for `order`.
				if !or_stop(&mut kill, look).await {
					return Ok(());
				}
				continue;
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
					let (log, p) = (self.clone(), path.clone());
					// Under the lock the end of the hold takes: a read is done before it, or not at all.
					let read = move || {
						let root = lock(&log.results);
						let Some(root) = root.as_deref() else {
							// Taken just before `Results::fail`, unless the job ended.
							return if lock(&log.st).closed {
								Err("it ended".into())
							} else {
								Ok(None)
							};
						};
						read_at(&root.join(&p), offset, len)
							.map(Some)
							.map_err(|e| format!("reading {} again: {e}", p.escape_debug()))
					};
					match tokio::task::spawn_blocking(read).await.map_err(|e| e.to_string())?? {
						Some(data) => JobMsg::Blob {
							path,
							offset,
							data,
							last,
						},
						None => nothing(),
					}
				}
				Item::Output { stream, offset, len } => {
					let path = self.spool.as_ref().map(|s| s.path.clone()).unwrap_or_default();
					let data = tokio::task::spawn_blocking(move || read_at(&path, offset, len))
						.await
						.map_err(std::io::Error::other)
						.and_then(|r| r)
						.map_err(|e| format!("reading the job's output again: {e}"))?;
					JobMsg::Output { stream, data }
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
	/// The executor paces its frames (`JobSpec.window`).
	pub window: bool,
	/// No client waits for it: a stop leaves it, and no grace for a client ends it.
	pub detached: bool,
	/// The run of the executor's daemon it went to (`NodeInfo.instance`).
	pub instance: u64,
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
			window: self.window,
			detached: self.detached,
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
/// Most records a start takes up; more are removed.
const MAX_RECORDS: usize = 1024;
/// The same for detached jobs, which would run again without theirs: room for the jobs of several arrays.
const MAX_DETACHED: usize = 4 * ARRAY_MAX;

/// Every record, with what it acknowledged. One that does not read, is too big or past [`MAX_RECORDS`] (detached:
/// [`MAX_DETACHED`]) is removed, and so is what a crash left: a `.got` without its record, a file half written.
pub(crate) fn load(paths: &Paths) -> Vec<(JobId, Record, u32)> {
	let (mut out, mut detached) = (Vec::new(), 0);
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
				let (n, max) = if r.detached {
					(detached, MAX_DETACHED)
				} else {
					(out.len() - detached, MAX_RECORDS)
				};
				if n >= max {
					tracing::warn!("more than {max} job records: removed job {}'s", job.short());
					remove(paths, job);
					continue;
				}
				detached += usize::from(r.detached);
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
pub(crate) fn remove_all(paths: &Paths, keep: &HashSet<JobId>) {
	if keep.is_empty() {
		let _ = fs::remove_dir_all(paths.running_jobs());
		return;
	}
	for e in fs::read_dir(paths.running_jobs()).into_iter().flatten().flatten() {
		let name = e.file_name().to_string_lossy().into_owned();
		let job = name.split_once('.').and_then(|(j, _)| j.parse().ok());
		if !job.is_some_and(|j| keep.contains(&j)) {
			let _ = fs::remove_file(e.path());
		}
	}
}
