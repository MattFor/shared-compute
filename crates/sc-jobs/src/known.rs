//! Jobs whose result is known (DESIGN.md, Jobs, Known results): one that ended well is not run again, one that runs now
//! is followed.

use crate::fsx;
use crate::lock;
use crate::run::{Kill, KillTx, set_kill};
use anyhow::{Context, Result, bail};
use base64::Engine;
use sc_config::os;
use sc_proto::api::{CachedResult, JobEvent, RunRequest};
use sc_proto::codec::{from_cbor, to_cbor};
use sc_proto::{FileEntry, JobId, Stream, now_ms};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, Once};
use std::time::Instant;
use tokio::sync::{mpsc, watch};

/// What makes two jobs the same.
pub(crate) type Key = [u8; 32];

/// How long a job that ended well is worth a hint.
const RECENT_MS: u64 = 3_600_000;
const RECENT_MAX: usize = 4096;
/// Most output read at once for a follower.
const READ: usize = 1 << 20;
const META: &str = "meta";
const OUT: &str = "out";

/// The [`Key`] of `req`, which starts in `cwd` of a folder with `manifest`.
pub(crate) fn key(req: &RunRequest, cwd: &str, manifest: &[FileEntry]) -> Result<Key> {
	let mut needs = req.needs.clone();
	needs.sort();
	let what = (&req.argv, &req.shell, needs, &req.env, &req.outputs, &req.on, cwd);
	let how = (req.return_changed, req.no_inputs, req.sandbox, req.cpus, req.gpus);
	let mut h = Sha256::new();
	h.update(to_cbor(&(what, how))?);
	for e in manifest {
		h.update(to_cbor(e)?);
	}
	Ok(h.finalize().into())
}

/// The kind of node that a result holds for.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub(crate) struct Class {
	pub os: String,
	pub arch: String,
	pub runner: Option<String>,
	pub group: Option<String>,
}

/// The class that each node would have for a job, and those it may go to.
pub(crate) struct Places {
	pub all: HashMap<String, Class>,
	pub open: Vec<Class>,
}

impl Places {
	pub(crate) fn class(&self, node: &str, runner: Option<&str>) -> Class {
		Class {
			runner: runner.map(String::from),
			..self.all.get(node).cloned().unwrap_or_default()
		}
	}
}

/// A folder of the store, removed with its last user unless it stays.
struct Folder {
	path: PathBuf,
	stays: AtomicBool,
}

impl Drop for Folder {
	fn drop(&mut self) {
		if !self.stays.load(Ordering::SeqCst)
			&& let Err(e) = fs::remove_dir_all(&self.path)
			&& e.kind() != io::ErrorKind::NotFound
		{
			tracing::warn!("removing a job's result: {e}");
		}
	}
}

/// What is written down of a result.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct Meta {
	key: Key,
	pub job: JobId,
	pub node: String,
	class: Class,
	command: String,
	pub ended_ms: u64,
	pub code: Option<i32>,
	/// Its `JobEvent::Exited`.
	pub exited: JobEvent,
	/// Bytes of output and files.
	size: u64,
	/// Bytes of `out`, and their hash.
	pub out: u64,
	out_hash: Key,
	/// As the executor named them, each with whether its content is here, in a file named by its index.
	pub files: Vec<(FileEntry, bool)>,
}

/// The result of a job that ended.
pub(crate) struct Kept {
	dir: Arc<Folder>,
	pub meta: Meta,
}

impl Kept {
	pub(crate) fn blob(&self, i: usize) -> PathBuf {
		self.dir.path.join(i.to_string())
	}

	/// The output as it was written, for [`frames`].
	pub(crate) fn output(&self) -> io::Result<File> {
		fsx::open_nofollow(&self.dir.path.join(OUT))
	}

	/// Whether everything is there as it was written. Reads all of it.
	pub(crate) fn sound(&self) -> bool {
		let is = |p: &Path, hash: &[u8]| fsx::hash_file(p).is_ok_and(|h| h[..] == *hash);
		is(&self.dir.path.join(OUT), &self.meta.out_hash)
			&& (self.meta.files.iter().enumerate()).all(|(i, (e, here))| !here || is(&self.blob(i), &e.hash))
	}

	fn load(path: PathBuf) -> Result<Self> {
		let b = fs::read(path.join(META))?;
		let (hash, text) = b.split_at_checked(32).context("too short")?;
		if Sha256::digest(text)[..] != *hash {
			bail!("damaged")
		}
		let stays = AtomicBool::new(true);
		Ok(Self {
			meta: from_cbor(text)?,
			dir: Arc::new(Folder { path, stays }),
		})
	}

	fn save(&self) -> Result<()> {
		let text = to_cbor(&self.meta)?;
		let mut f = private(&self.dir.path.join(META))?;
		f.write_all(&Sha256::digest(&text))?;
		f.write_all(&text)?;
		Ok(f.sync_all()?)
	}
}

fn private(p: &Path) -> io::Result<File> {
	os::private_file(OpenOptions::new().create_new(true).write(true)).open(p)
}

/// How far a job that others follow is.
#[derive(Clone, Default)]
pub(crate) struct Now {
	pub at: Option<(String, Class)>,
	/// Bytes of its output that are there to read.
	pub out: u64,
	/// When its command started.
	pub began: Option<Instant>,
	/// Its result, or why there is none.
	pub end: Option<Result<Arc<Kept>, String>>,
}

struct Rec {
	out: File,
	hash: Sha256,
	size: u64,
	files: Vec<(FileEntry, bool)>,
	index: HashMap<String, usize>,
	/// The exit code, and the `JobEvent::Exited` it came in.
	exited: Option<(Option<i32>, JobEvent)>,
	/// Why there is no whole result.
	spoiled: Option<String>,
}

/// Writes down what a job gives while it runs.
pub(crate) struct Tape {
	pub job: JobId,
	key: Key,
	command: String,
	/// Bytes past which it stops, and those that stay free on its disk.
	most: u64,
	floor: u64,
	kill: KillTx,
	/// Its own caller went away, and others follow it.
	left: AtomicBool,
	rec: Mutex<Rec>,
	now: watch::Sender<Now>,
	/// Last: Windows removes no folder with a file open in it.
	dir: Arc<Folder>,
}

impl Tape {
	fn new(dir: &Path, key: Key, job: JobId, command: String, b: Bounds, kill: KillTx) -> Result<Arc<Self>> {
		let path = dir.join(job.to_string());
		fsx::private_dir(&path)?;
		let stays = AtomicBool::new(false);
		let dir = Arc::new(Folder { path, stays });
		let out = private(&dir.path.join(OUT))?;
		Ok(Arc::new(Self {
			job,
			key,
			command,
			dir,
			most: b.most / 4,
			floor: b.floor,
			kill,
			left: AtomicBool::new(false),
			rec: Mutex::new(Rec {
				out,
				hash: Sha256::new(),
				size: 0,
				files: Vec::new(),
				index: HashMap::new(),
				exited: None,
				spoiled: None,
			}),
			now: watch::Sender::new(Now::default()),
		}))
	}

	pub(crate) fn left(&self) -> bool {
		self.left.load(Ordering::SeqCst)
	}

	/// There will be no whole result: those that follow need not wait for the end of the job to run themselves.
	pub(crate) fn spoil(&self, why: impl Into<String>) {
		let why = lock(&self.rec).spoiled.get_or_insert(why.into()).clone();
		self.end(Err(why));
	}

	/// Whether `more` bytes still have room.
	fn room(&self, more: u64) -> bool {
		let mut r = lock(&self.rec);
		r.size = r.size.saturating_add(more);
		let why = if r.spoiled.is_some() {
			return false;
		} else if r.size > self.most {
			"its result is over a quarter of jobs.cache_gb"
		} else if free(&self.dir.path) < self.floor.saturating_add(more) {
			"less than jobs.detach_min_free_gb is free"
		} else {
			return true;
		};
		drop(r);
		self.spoil(why);
		false
	}

	/// The executor announced `e`; `wanted`: its content comes.
	pub(crate) fn announced(&self, e: &FileEntry, wanted: bool) {
		let mut r = lock(&self.rec);
		let i = r.files.len();
		r.files.push((e.clone(), false));
		if wanted && e.link.is_none() {
			r.index.insert(e.path.clone(), i);
		}
	}

	/// The content of announced file `path` is at `from`, checked.
	pub(crate) fn file(&self, path: &str, from: &Path) {
		let (i, size) = {
			let r = lock(&self.rec);
			let Some(&i) = r.index.get(path) else { return };
			(i, r.files[i].0.size)
		};
		if !self.room(size) {
			return;
		}
		let copy = || {
			io::copy(
				&mut fsx::open_nofollow(from)?,
				&mut private(&self.dir.path.join(i.to_string()))?,
			)
		};
		match copy() {
			Ok(_) => {
				let mut r = lock(&self.rec);
				r.files[i].1 = true;
				r.index.remove(path);
			}
			Err(e) => self.spoil(format!("{path}: {e}")),
		}
	}

	fn output(&self, stream: Stream, data: &[u8]) {
		if !self.room(data.len() as u64) {
			return;
		}
		let mut b = vec![u8::from(stream == Stream::Stderr)];
		b.extend((data.len() as u32).to_le_bytes());
		b.extend(data);
		let mut r = lock(&self.rec);
		match r.out.write_all(&b) {
			Ok(()) => {
				r.hash.update(&b);
				self.now.send_modify(|n| n.out += b.len() as u64);
			}
			Err(e) => {
				drop(r);
				self.spoil(format!("its output: {e}"));
			}
		}
	}

	fn event(&self, ev: &JobEvent, places: &Places) {
		match ev {
			JobEvent::Placed { node, runner, .. } => {
				let at = (node.clone(), places.class(node, runner.as_deref()));
				self.now.send_modify(|n| n.at = Some(at));
			}
			JobEvent::Output { stream, data_b64, .. } => {
				match base64::engine::general_purpose::STANDARD.decode(data_b64) {
					Ok(data) => self.output(*stream, &data),
					Err(e) => self.spoil(format!("its output: {e}")),
				}
			}
			JobEvent::Started { .. } => self.now.send_modify(|n| n.began = Some(Instant::now())),
			JobEvent::Exited { code, .. } => lock(&self.rec).exited = Some((*code, ev.clone())),
			_ => {}
		}
	}

	/// The result, once the job is over.
	fn result(&self) -> Result<Kept, String> {
		let r = lock(&self.rec);
		if let Some(why) = &r.spoiled {
			return Err(why.clone());
		}
		if let Some(path) = r.index.keys().next() {
			return Err(format!("{path} did not come back"));
		}
		let Some((code, exited)) = r.exited.clone() else {
			return Err("it ended without an exit code".into());
		};
		let now = self.now.borrow();
		let (node, class) = now.at.clone().ok_or("it was never placed")?;
		Ok(Kept {
			dir: self.dir.clone(),
			meta: Meta {
				key: self.key,
				job: self.job,
				node,
				class,
				command: self.command.clone(),
				ended_ms: now_ms(),
				code,
				exited,
				size: r.size,
				out: now.out,
				out_hash: r.hash.clone().finalize().into(),
				files: r.files.clone(),
			},
		})
	}

	fn end(&self, how: Result<Arc<Kept>, String>) {
		self.now.send_if_modified(|n| {
			let first = n.end.is_none();
			if first {
				n.end = Some(how);
			}
			first
		});
	}
}

/// Write down the events of `rx` and pass them on.
pub(crate) async fn tee(
	tape: Arc<Tape>,
	mut rx: mpsc::Receiver<JobEvent>,
	tx: mpsc::Sender<JobEvent>,
	places: Arc<Places>,
) {
	while let Some(ev) = rx.recv().await {
		tape.event(&ev, &places);
		let _ = tx.send(ev).await;
	}
}

/// Whole frames of output between `from` and `upto`, about [`READ`] bytes of them, and where the next one begins.
#[allow(clippy::type_complexity)]
pub(crate) fn frames(f: &mut File, mut from: u64, upto: u64) -> io::Result<(Vec<(Stream, Vec<u8>)>, u64)> {
	f.seek(SeekFrom::Start(from))?;
	let (mut f, mut all, mut read) = (io::BufReader::new(f), Vec::new(), 0);
	while from < upto && read < READ {
		let mut head = [0; 5];
		f.read_exact(&mut head)?;
		let len = u32::from_le_bytes([head[1], head[2], head[3], head[4]]);
		let end = from + 5 + u64::from(len);
		if end > upto {
			return Err(io::ErrorKind::InvalidData.into());
		}
		let mut data = vec![0; len as usize];
		f.read_exact(&mut data)?;
		let stream = if head[0] == 0 { Stream::Stdout } else { Stream::Stderr };
		(from, read) = (end, read + data.len() + 5);
		all.push((stream, data));
	}
	Ok((all, from))
}

/// A job that runs now.
struct Live {
	job: JobId,
	/// With `--cache`.
	tape: Option<Arc<Tape>>,
}

/// A job that ended with 0 lately.
struct Recent {
	job: JobId,
	node: String,
	class: Class,
	ended_ms: u64,
}

#[derive(Default)]
struct St {
	kept: HashMap<Key, Vec<Arc<Kept>>>,
	live: HashMap<Key, Vec<Live>>,
	recent: HashMap<Key, Recent>,
}

impl St {
	fn all(&self) -> impl Iterator<Item = &Arc<Kept>> {
		self.kept.values().flatten()
	}

	/// Take the results out that `gone` names; what reads one goes on.
	fn remove(&mut self, gone: impl Fn(&Kept) -> bool) {
		self.kept.retain(|_, all| {
			all.retain(|k| {
				let gone = gone(k);
				if gone {
					k.dir.stays.store(false, Ordering::SeqCst);
				}
				!gone
			});
			!all.is_empty()
		});
	}

	/// Make the results fit `most` bytes and leave `floor` bytes of the disk of `dir` free, the oldest first.
	fn fit(&mut self, dir: &Path, most: u64, floor: u64) {
		let mut sum: u64 = self.all().map(|k| k.meta.size).sum();
		while let Some(old) = self.all().min_by_key(|k| k.meta.ended_ms) {
			if sum <= most && free(dir) >= floor {
				break;
			}
			let job = old.meta.job;
			sum = sum.saturating_sub(old.meta.size);
			self.remove(|k| k.meta.job == job);
		}
	}
}

fn free(dir: &Path) -> u64 {
	os::disk_space(dir).map_or(u64::MAX, |d| d.free)
}

/// The bounds of the store in force, in bytes.
#[derive(Clone, Copy)]
pub(crate) struct Bounds {
	pub most: u64,
	pub floor: u64,
}

/// The known results of this node.
pub(crate) struct Known {
	dir: PathBuf,
	loaded: Once,
	st: Mutex<St>,
}

/// What becomes of a job with `--cache`.
pub(crate) enum Claim {
	Kept(Arc<Kept>),
	Follow(Follower),
	/// It runs; its result is written down, or why not.
	Run(Running, Result<Arc<Tape>>),
}

impl Known {
	pub(crate) fn new(dir: PathBuf) -> Self {
		Self {
			dir,
			loaded: Once::new(),
			st: Mutex::default(),
		}
	}

	/// Read the store in, once, and make it fit. Works on files.
	pub(crate) fn ready(&self, b: Bounds) {
		self.loaded.call_once(|| {
			for d in fs::read_dir(&self.dir).into_iter().flatten().flatten() {
				if d.file_name().to_str().is_none_or(|n| n.parse::<JobId>().is_err()) {
					continue;
				}
				match Kept::load(d.path()) {
					Ok(k) => lock(&self.st).kept.entry(k.meta.key).or_default().push(Arc::new(k)),
					// Also what a job had written when its daemon ended.
					Err(_) => drop(fs::remove_dir_all(d.path())),
				}
			}
		});
		lock(&self.st).fit(&self.dir, b.most, b.floor);
	}

	/// What becomes of `job`, by what is known of `key`: nothing older than `max_age_s`, and no job in `not`.
	#[allow(clippy::too_many_arguments)]
	pub(crate) fn claim(
		self: &Arc<Self>,
		key: Key,
		job: JobId,
		command: String,
		kill: KillTx,
		places: &Places,
		(max_age_s, not): (u64, &[JobId]),
		b: Bounds,
	) -> Claim {
		let mut st = lock(&self.st);
		let oldest = now_ms().saturating_sub(max_age_s.saturating_mul(1000));
		let kept = st.kept.get(&key).into_iter().flatten();
		let fits = kept.filter(|k| max_age_s > 0 && k.meta.ended_ms >= oldest && places.open.contains(&k.meta.class));
		if let Some(k) = fits.max_by_key(|k| k.meta.ended_ms) {
			return Claim::Kept(k.clone());
		}
		for t in st.live.get(&key).into_iter().flatten().filter_map(|l| l.tape.as_ref()) {
			let open = (t.now.borrow().at.as_ref()).is_none_or(|(_, c)| places.open.contains(c));
			if open && !not.contains(&t.job) {
				return Claim::Follow(Follower {
					known: self.clone(),
					tape: t.clone(),
					rx: Some(t.now.subscribe()),
				});
			}
		}
		let tape = if free(self.dir.parent().unwrap_or(&self.dir)) < b.floor {
			Err(anyhow::anyhow!("less than jobs.detach_min_free_gb is free"))
		} else {
			Tape::new(&self.dir, key, job, command, b, kill)
		};
		let live = Live {
			job,
			tape: tape.as_ref().ok().cloned(),
		};
		st.live.entry(key).or_default().push(live);
		drop(st);
		Claim::Run(self.running(key, job), tape)
	}

	fn running(self: &Arc<Self>, key: Key, job: JobId) -> Running {
		Running {
			known: self.clone(),
			key,
			job,
		}
	}

	/// `job` without `--cache` begins.
	pub(crate) fn begins(self: &Arc<Self>, key: Key, job: JobId) -> Running {
		let live = Live { job, tape: None };
		lock(&self.st).live.entry(key).or_default().push(live);
		self.running(key, job)
	}

	/// What to tell the caller of a job without `--cache`.
	pub(crate) fn hint(&self, key: &Key, places: &Places) -> Option<String> {
		let st = lock(&self.st);
		if let Some(l) = st.live.get(key).and_then(|l| l.first()) {
			return Some(format!(
				"the same job runs now as {}: with --cache, the second of two such jobs takes the result of the first",
				l.job.short()
			));
		}
		let r = st.recent.get(key)?;
		let age = now_ms().saturating_sub(r.ended_ms);
		(age < RECENT_MS && places.open.contains(&r.class)).then(|| {
			format!(
				"the same job ended with 0 as {}, {} ago on {}: with --cache, a known result is used and nothing runs",
				r.job.short(),
				span(age),
				r.node
			)
		})
	}

	/// The caller of `job` went away. True: others follow it, so it goes on for them.
	pub(crate) fn leaves(&self, job: JobId) -> bool {
		let st = lock(&self.st);
		let tape = st
			.live
			.values()
			.flatten()
			.find(|l| l.job == job)
			.and_then(|l| l.tape.as_ref());
		tape.is_some_and(|t| {
			let followed = t.now.receiver_count() > 0;
			t.left.store(followed, Ordering::SeqCst);
			followed
		})
	}

	/// `k` is damaged.
	pub(crate) fn forget(&self, k: &Kept) {
		tracing::warn!("the kept result of job {} is damaged: removed", k.meta.job.short());
		lock(&self.st).remove(|x| x.meta.job == k.meta.job);
	}

	/// The results kept, newest first, once those that `clear` names (the start of a job's id) are gone.
	pub(crate) fn list(&self, clear: Option<&str>) -> Vec<CachedResult> {
		let mut st = lock(&self.st);
		if let Some(id) = clear {
			st.remove(|k| k.meta.job.to_string().starts_with(id));
		}
		let mut all: Vec<CachedResult> = st
			.all()
			.map(|k| CachedResult {
				job: k.meta.job.to_string(),
				node: k.meta.node.clone(),
				command: k.meta.command.clone(),
				ended_ms: k.meta.ended_ms,
				size: k.meta.size,
				files: k.meta.files.iter().filter(|f| f.1 || f.0.link.is_some()).count() as u64,
			})
			.collect();
		all.sort_by_key(|r| std::cmp::Reverse(r.ended_ms));
		all
	}
}

/// A job counts as running until this drops.
pub(crate) struct Running {
	known: Arc<Known>,
	key: Key,
	job: JobId,
}

impl Running {
	/// It ended with 0 on `node`.
	pub(crate) fn ended_well(&self, node: String, class: Class) {
		let mut st = lock(&self.known.st);
		let now = now_ms();
		if st.recent.len() >= RECENT_MAX {
			st.recent.retain(|_, r| now.saturating_sub(r.ended_ms) < RECENT_MS);
			// shortcut: more in one hour than this lose their hints; keep them by age when that matters.
			if st.recent.len() >= RECENT_MAX {
				st.recent.clear();
			}
		}
		let job = self.job;
		st.recent.insert(
			self.key,
			Recent {
				job,
				node,
				class,
				ended_ms: now,
			},
		);
	}

	/// The job of `tape` is over, `well` when it ran to its end: its result goes to those that follow it, and to the
	/// store when it ended with 0. Else why it is not kept. Works on files.
	pub(crate) fn over(&self, tape: &Tape, well: bool, b: Bounds) -> Result<(), String> {
		if !well {
			tape.spoil("it did not run to its end");
		}
		let end = tape.result().map(Arc::new);
		let kept = match &end {
			Ok(k) if k.meta.code != Some(0) => Ok(()),
			Ok(k) => match k.save() {
				Ok(()) => {
					self.ended_well(k.meta.node.clone(), k.meta.class.clone());
					let mut st = lock(&self.known.st);
					let same = |x: &Kept| x.meta.key == k.meta.key && x.meta.class == k.meta.class;
					st.remove(same);
					k.dir.stays.store(true, Ordering::SeqCst);
					st.kept.entry(self.key).or_default().push(k.clone());
					st.fit(&self.known.dir, b.most, b.floor);
					Ok(())
				}
				Err(e) => Err(format!("{e:#}")),
			},
			Err(why) => Err(why.clone()),
		};
		tape.end(end);
		kept
	}
}

impl Drop for Running {
	fn drop(&mut self) {
		let mut st = lock(&self.known.st);
		let Some(all) = st.live.get_mut(&self.key) else { return };
		let gone: Vec<Live> = all.extract_if(.., |l| l.job == self.job).collect();
		if all.is_empty() {
			st.live.remove(&self.key);
		}
		drop(st);
		for t in gone.iter().filter_map(|l| l.tape.as_ref()) {
			t.end(Err("it did not run to its end".into()));
		}
	}
}

/// A job that takes the result of one that runs.
pub(crate) struct Follower {
	known: Arc<Known>,
	pub tape: Arc<Tape>,
	rx: Option<watch::Receiver<Now>>,
}

impl Follower {
	pub(crate) fn now(&mut self) -> Now {
		(self.rx.as_mut()).map_or_else(Now::default, |rx| rx.borrow_and_update().clone())
	}

	/// Wait for more; false: there will be no more.
	pub(crate) async fn more(&mut self) -> bool {
		match &mut self.rx {
			Some(rx) => rx.changed().await.is_ok(),
			None => false,
		}
	}

	pub(crate) fn output(&self) -> io::Result<File> {
		fsx::open_nofollow(&self.tape.dir.path.join(OUT))
	}
}

impl Drop for Follower {
	fn drop(&mut self) {
		// Under the lock of `Known::leaves`: the last of both to go ends the job.
		let _st = lock(&self.known.st);
		self.rx = None;
		if self.tape.left() && self.tape.now.receiver_count() == 0 {
			set_kill(&self.tape.kill, Kill::Cancel);
		}
	}
}

/// `ms` in words.
pub(crate) fn span(ms: u64) -> String {
	match ms / 1000 {
		s @ 0..90 => format!("{s} s"),
		s @ 90..5400 => format!("{} min", s / 60),
		s @ 5400..172_800 => format!("{} h", s / 3600),
		s => format!("{} days", s / 86_400),
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	const B: Bounds = Bounds { most: 4000, floor: 0 };

	fn places(group: Option<&str>) -> Places {
		let c = Class {
			os: "linux".into(),
			group: group.map(String::from),
			..Default::default()
		};
		Places {
			all: HashMap::from([("a".into(), c.clone())]),
			open: vec![c],
		}
	}

	fn store(dir: &Path) -> Arc<Known> {
		let k = Arc::new(Known::new(dir.join("results")));
		k.ready(B);
		k
	}

	fn claim(k: &Arc<Known>, key: u8, p: &Places) -> Claim {
		let kill = Arc::new(watch::channel(None).0);
		k.claim([key; 32], JobId::random(), "cmd".into(), kill, p, (60, &[]), B)
	}

	/// Those that follow hear at once that there will be no result, and a full disk is one reason.
	#[test]
	fn a_spoiled_tape_lets_its_followers_go_while_the_job_runs() {
		let (d, p) = (tempfile::tempdir().unwrap(), places(None));
		let k = store(d.path());
		for (key, floor, why) in [(1, 0, "a quarter"), (2, u64::MAX - 5000, "is free")] {
			let kill = Arc::new(watch::channel(None).0);
			let t = Tape::new(
				&k.dir,
				[key; 32],
				JobId::random(),
				"cmd".into(),
				Bounds { most: 4000, floor },
				kill,
			);
			let t = t.unwrap();
			t.output(Stream::Stdout, &[0; 1001][..if floor == 0 { 1001 } else { 1 }]);
			let end = t.now.borrow().end.clone();
			assert!(end.unwrap().err().unwrap().contains(why));
		}
		let Claim::Run(_r, Ok(t)) = claim(&k, 3, &p) else {
			panic!()
		};
		let Claim::Follow(mut f) = claim(&k, 3, &p) else {
			panic!()
		};
		t.output(Stream::Stdout, b"x");
		assert!(f.now().end.is_none());
		t.spoil("no");
		assert!(matches!(f.now().end, Some(Err(why)) if why == "no"));
	}

	/// Run a job that prints `out` and exits with `code`.
	fn run(k: &Arc<Known>, key: u8, out: &str, code: i32) -> Result<(), String> {
		let p = places(None);
		let Claim::Run(r, Ok(t)) = claim(k, key, &p) else {
			panic!("known")
		};
		let (job, node) = (t.job, "a".to_string());
		let data_b64 = base64::engine::general_purpose::STANDARD.encode(out);
		for ev in [
			JobEvent::Placed {
				job,
				node,
				score: 1.0,
				runner: None,
			},
			JobEvent::Output {
				stream: Stream::Stdout,
				data_b64,
				seq: 1,
			},
			JobEvent::Exited {
				code: Some(code),
				signal: None,
				ms: 1,
				cpu_ms: None,
				peak_mb: None,
			},
		] {
			t.event(&ev, &p);
		}
		r.over(&t, true, B)
	}

	fn hit(k: &Arc<Known>, key: u8, p: &Places) -> Option<Arc<Kept>> {
		match claim(k, key, p) {
			Claim::Kept(k) => Some(k),
			_ => None,
		}
	}

	#[test]
	fn what_makes_a_job_the_same() {
		let file = FileEntry {
			path: "a".into(),
			hash: vec![1; 32],
			size: 1,
			mode: 0o644,
			link: None,
		};
		let req = RunRequest {
			argv: vec!["x".into()],
			needs: vec!["b".into(), "a".into()],
			..Default::default()
		};
		let base = key(&req, "", std::slice::from_ref(&file)).unwrap();
		let of = |f: &dyn Fn(&mut RunRequest, &mut FileEntry)| {
			let (mut r, mut e) = (req.clone(), file.clone());
			f(&mut r, &mut e);
			key(&r, "", &[e]).unwrap()
		};
		assert_eq!(of(&|r, _| r.needs.reverse()), base);
		assert_eq!(
			of(&|r, _| (r.timeout_s, r.root, r.cache_s) = (Some(9), "/other".into(), Some(1))),
			base
		);
		assert_ne!(of(&|r, _| r.argv[0].push('y')), base);
		assert_ne!(of(&|r, _| drop(r.env.insert("K".into(), "v".into()))), base);
		assert_ne!(of(&|r, _| r.outputs.push("o".into())), base);
		assert_ne!(of(&|r, _| r.return_changed = true), base);
		assert_ne!(of(&|r, _| r.on = Some("a".into())), base);
		assert_ne!(of(&|_, e| e.hash[0] = 2), base);
		assert_ne!(of(&|_, e| e.mode = 0o755), base);
		assert_ne!(key(&req, "sub", &[file]).unwrap(), base);
	}

	#[test]
	fn a_result_is_kept_used_by_class_and_read_again_by_the_next_daemon() {
		let dir = tempfile::tempdir().unwrap();
		let k = store(dir.path());
		run(&k, 1, "hello", 0).unwrap();
		run(&k, 2, "bad", 1).unwrap();
		assert!(hit(&k, 2, &places(None)).is_none(), "a failure is never kept");
		assert!(hit(&k, 1, &places(Some("team"))).is_none(), "made on an own node");
		let k = store(dir.path());
		let r = hit(&k, 1, &places(None)).unwrap();
		assert!(r.sound());
		let (out, end) = frames(&mut r.output().unwrap(), 0, r.meta.out).unwrap();
		assert_eq!((&out[0].1[..], end), (&b"hello"[..], r.meta.out));
		assert_eq!(k.list(None).len(), 1);
		assert_eq!(k.list(Some("")).len(), 0);
		drop(r);
		assert_eq!(fs::read_dir(dir.path().join("results")).unwrap().count(), 0);
	}

	#[test]
	fn a_damaged_entry_is_a_miss() {
		let dir = tempfile::tempdir().unwrap();
		let k = store(dir.path());
		run(&k, 1, "hello", 0).unwrap();
		run(&k, 2, "hello", 0).unwrap();
		let at = |key| hit(&k, key, &places(None)).unwrap().dir.path.clone();
		fs::write(at(1).join(OUT), "hellO").unwrap();
		assert!(!hit(&k, 1, &places(None)).unwrap().sound());
		let mut meta = fs::read(at(2).join(META)).unwrap();
		*meta.last_mut().unwrap() ^= 1;
		fs::write(at(2).join(META), meta).unwrap();
		assert_eq!(store(dir.path()).list(None).len(), 1, "its meta is not good");
	}

	#[test]
	fn the_store_has_bounds() {
		let dir = tempfile::tempdir().unwrap();
		let k = store(dir.path());
		assert!(run(&k, 1, &"x".repeat(1001), 0).unwrap_err().contains("quarter"));
		for key in 2..8 {
			run(&k, key, &"x".repeat(900), 0).unwrap();
			std::thread::sleep(std::time::Duration::from_millis(2));
		}
		assert_eq!(k.list(None).len(), 4);
		assert!(hit(&k, 7, &places(None)).is_some());
		assert!(hit(&k, 2, &places(None)).is_none(), "the oldest goes first");
		let none = Bounds { floor: u64::MAX, ..B };
		k.ready(none);
		assert!(k.list(None).is_empty(), "the disk is short");
	}

	#[test]
	fn a_job_goes_on_until_its_last_caller_left() {
		let dir = tempfile::tempdir().unwrap();
		let k = store(dir.path());
		let p = places(None);
		let Claim::Run(_r, Ok(t)) = claim(&k, 1, &p) else {
			panic!("known")
		};
		assert!(!k.leaves(t.job), "nobody follows it");
		let (Claim::Follow(a), Claim::Follow(b)) = (claim(&k, 1, &p), claim(&k, 1, &p)) else {
			panic!("not followed")
		};
		assert!(k.leaves(t.job));
		drop(a);
		assert!(t.kill.borrow().is_none());
		drop(b);
		assert!(t.kill.borrow().is_some());
	}
}
