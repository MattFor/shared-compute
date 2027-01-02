//! Checkpoints (DESIGN.md, Jobs, Checkpoints): a job's folder whose contents its origin keeps, so that the next run goes
//! on where the last one stopped. Both sides receive with the same code ([`Pull`]): contents by hash, checked before
//! they count.

use crate::live::Live;
use crate::{FrameTx, Reachable, fsx, lock};
use anyhow::{Context, Result, bail};
use sc_config::{Config, os};
use sc_proto::api::JobEvent;
use sc_proto::codec::{from_cbor, to_cbor};
use sc_proto::{
	ASK_BYTES, ASK_PIECES, BLOB_CHUNK, FileEntry, JobFrame, JobId, JobMsg, Piece, Saved, Stream, split_list,
};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::ffi::OsStr;
use std::fs::{self, File};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::{mpsc, watch};

/// The folder of a job's checkpoint starts with this, beside its origin's workspaces.
pub(crate) const FOLDER: &str = ".checkpoint-";
/// In it: what the command sees, and the contents on their way.
const NOW: &str = "now";
const OUT: &str = "out";
/// In a store: what the copy holds, and its contents by hash.
const LIST: &str = "list";
const FILES: &str = "files";
/// Most entries of a copy, and most bytes of its list on disk.
const MAX_FILES: usize = 10_000;
const MAX_LIST: u64 = 64 << 20;
/// The asking side asks again after this, and a run that ended waits this long for a word of its origin.
const AGAIN: Duration = Duration::from_secs(10);
const SILENT: Duration = Duration::from_secs(30);
/// The origin's side of a job rests after this long without a word.
const REST: Duration = Duration::from_secs(120);
/// How often a node may send a list: each costs the origin writes and a flush.
const LISTS: Duration = Duration::from_secs(2);
/// How often a copy that came damaged is asked for again, and how often the last one of a run is sent.
const TRIES: u32 = 3;
/// Frames that wait for one side: the answer to an `Ask`, and some. More are dropped, and asked for again.
pub(crate) const QUEUE: usize = ASK_PIECES + 32;
/// Most lines about one run in the job's log.
const NOTES: usize = 10;

type Hash = Vec<u8>;

/// Whether `files` may be a copy here: bounded, with paths and links that stay in the folder.
pub(crate) fn check(files: &[FileEntry], max_mb: u64) -> Result<(), String> {
	if files.len() > MAX_FILES {
		return Err(format!("it has more than {MAX_FILES} files"));
	}
	let size = files.iter().fold(0u64, |n, f| n.saturating_add(f.size));
	if size > max_mb.saturating_mul(1 << 20) {
		let mb = size.div_ceil(1 << 20);
		return Err(format!("its {mb} MB are past {max_mb} MB (jobs.checkpoint_max_mb)"));
	}
	let mut seen = HashSet::new();
	for f in files {
		fsx::check_rel(&f.path).map_err(|e| format!("{e:#}"))?;
		match &f.link {
			Some(to) => fsx::check_link(&f.path, to).map_err(|e| format!("{e:#}"))?,
			None if f.hash.len() != 32 => return Err(format!("{:?} has no hash", f.path)),
			None => {}
		}
		if !seen.insert(&f.path) {
			return Err(format!("{:?} is in it twice", f.path));
		}
	}
	Ok(())
}

/// The contents that `files` name, each once.
fn contents(files: &[FileEntry]) -> BTreeMap<&[u8], u64> {
	let plain = files.iter().filter(|f| f.link.is_none());
	plain.map(|f| (f.hash.as_slice(), f.size)).collect()
}

/// Copy `from` to `to`, a new file. An error when its contents are not those of `hash`.
fn copy(from: &Path, to: &Path, hash: &[u8], sync: bool) -> Result<()> {
	let dir = to.parent().context("no folder")?;
	let (mut f, mut tmp) = (fsx::open_nofollow(from)?, tempfile::NamedTempFile::new_in(dir)?);
	let (mut h, mut b) = (Sha256::new(), vec![0; BLOB_CHUNK]);
	loop {
		let n = f.read(&mut b)?;
		if n == 0 {
			break;
		}
		h.update(&b[..n]);
		tmp.write_all(&b[..n])?;
	}
	if h.finalize().as_slice() != hash {
		bail!("{} is damaged", from.display())
	}
	if sync {
		tmp.as_file().sync_data()?;
	}
	tmp.persist(to)?;
	Ok(())
}

/// The origin's copy of a job's checkpoint: replaced as a whole.
#[derive(Clone)]
pub(crate) struct Store(pub PathBuf);

impl Store {
	fn files(&self) -> PathBuf {
		self.0.join(FILES)
	}

	/// What the copy holds; nothing when there is none.
	pub(crate) fn list(&self) -> Vec<FileEntry> {
		let read = || from_cbor(&crate::resume::read(&self.0.join(LIST), MAX_LIST)?).ok();
		read().unwrap_or_default()
	}

	/// Whether contents are missing or not what their name says. A file that does not read now says nothing.
	fn damaged(&self) -> bool {
		contents(&self.list())
			.keys()
			.any(|hash| match fsx::hash_file(&self.files().join(hex::encode(hash))) {
				Ok(h) => h[..] != **hash,
				Err(e) => e.kind() == std::io::ErrorKind::NotFound,
			})
	}

	/// Its size in bytes, at least 1; 0: there is none.
	pub(crate) fn size(&self) -> u64 {
		let list = self.list();
		list.iter()
			.map(|f| f.size)
			.sum::<u64>()
			.max(u64::from(!list.is_empty()))
	}

	/// Remove the contents that none of `lists` names, and what a daemon before this one left half done.
	fn tidy(&self, lists: &[&[FileEntry]]) {
		let wanted: HashSet<String> = lists
			.iter()
			.flat_map(|l| contents(l).into_keys().map(hex::encode))
			.collect();
		for e in fs::read_dir(self.files()).into_iter().flatten().flatten() {
			if !wanted.contains(&*e.file_name().to_string_lossy()) {
				let _ = fs::remove_file(e.path());
			}
		}
	}

	/// `files`, whose contents are all here, are the copy from now on.
	fn replace(&self, files: &[FileEntry]) -> Result<()> {
		let new = self.0.join("list.new");
		let mut f = File::create(&new)?;
		f.write_all(&to_cbor(&files)?)?;
		f.sync_data()?;
		drop(f);
		fs::rename(&new, self.0.join(LIST))?;
		let _ = os::sync_dir(&self.0);
		self.tidy(&[files]);
		Ok(())
	}

	/// A copy of this one in `to`, for another job.
	pub(crate) fn copy_to(&self, to: &Self) -> Result<()> {
		let list = self.list();
		if list.is_empty() {
			bail!("it has no checkpoint here")
		}
		fsx::private_dir(&to.files())?;
		for hash in contents(&list).keys() {
			let name = hex::encode(hash);
			let (a, b) = (self.files().join(&name), to.files().join(&name));
			// Nobody writes into a file of a store.
			if fs::hard_link(&a, &b).is_err() {
				copy(&a, &b, hash, true)?;
			}
		}
		to.replace(&list)
	}
}

/// The contents of a copy on their way into a folder.
struct Pull {
	dir: PathBuf,
	n: u32,
	files: Vec<FileEntry>,
	/// What is not here yet; the first one is under way.
	todo: VecDeque<(Hash, u64)>,
	open: Option<(tempfile::NamedTempFile, Sha256, u64)>,
	/// Bytes that came, and up to where they were asked for.
	came: u64,
	asked: u64,
	at: Instant,
}

impl Pull {
	/// Into `dir`, where contents that are there already stay.
	fn new(dir: PathBuf, n: u32, files: Vec<FileEntry>) -> Result<Self> {
		fsx::private_dir(&dir)?;
		let mut todo = VecDeque::new();
		for (hash, size) in contents(&files) {
			let p = dir.join(hex::encode(hash));
			if fs::symlink_metadata(&p).is_ok_and(|m| m.is_file() && m.len() == size) {
				continue;
			}
			if size == 0 {
				if Sha256::digest([]).as_slice() != hash {
					bail!("an empty file with the hash of another")
				}
				File::create(p)?;
				continue;
			}
			todo.push_back((hash.to_vec(), size));
		}
		Ok(Self {
			dir,
			n,
			files,
			todo,
			open: None,
			came: 0,
			asked: 0,
			at: Instant::now(),
		})
	}

	/// Ask for the next pieces.
	fn ask(&mut self) -> Saved {
		let mut offset = self.open.as_ref().map_or(0, |o| o.2);
		let (mut pieces, mut left) = (Vec::new(), ASK_BYTES);
		for (hash, size) in &self.todo {
			if left == 0 || pieces.len() == ASK_PIECES {
				break;
			}
			let len = left.min(size - offset);
			pieces.push(Piece {
				hash: hash.clone(),
				offset,
				len,
			});
			(left, offset) = (left - len, 0);
		}
		(self.asked, self.at) = (self.came + ASK_BYTES - left, Instant::now());
		Saved::Ask { pieces }
	}

	/// Take one chunk; the next question, when it is time for one. Chunks that came already change nothing.
	fn data(&mut self, hash: &[u8], offset: u64, data: &[u8]) -> Result<Option<Saved>> {
		let Some((want, size)) = self.todo.front() else {
			return Ok(None);
		};
		if want != hash || offset != self.open.as_ref().map_or(0, |o| o.2) {
			return Ok(None);
		}
		if data.is_empty() || data.len() as u64 > size - offset {
			bail!("contents are not there any more")
		}
		if self.open.is_none() {
			self.open = Some((tempfile::NamedTempFile::new_in(&self.dir)?, Sha256::new(), 0));
		}
		let Some(o) = &mut self.open else { return Ok(None) };
		o.0.write_all(data)?;
		o.1.update(data);
		o.2 += data.len() as u64;
		(self.came, self.at) = (self.came + data.len() as u64, Instant::now());
		if o.2 == *size
			&& let Some((tmp, sum, _)) = self.open.take()
		{
			if sum.finalize().as_slice() != hash {
				bail!("contents changed on the way")
			}
			tmp.as_file().sync_data()?;
			tmp.persist(self.dir.join(hex::encode(hash))).map_err(|e| e.error)?;
			self.todo.pop_front();
		}
		Ok((self.came >= self.asked && !self.todo.is_empty()).then(|| self.ask()))
	}
}

/// What `pieces` ask of the contents in `dir`. Contents that are not there come back empty.
fn serve(dir: &Path, pieces: &[Piece]) -> Vec<Saved> {
	let (mut out, mut left) = (Vec::new(), ASK_BYTES);
	for p in pieces.iter().take(ASK_PIECES).filter(|p| p.hash.len() == 32) {
		let file = fsx::open_nofollow(&dir.join(hex::encode(&p.hash)))
			.and_then(|mut f| f.seek(SeekFrom::Start(p.offset)).map(|_| f));
		let (mut offset, end) = (p.offset, p.offset.saturating_add(p.len.min(left)));
		left -= p.len.min(left);
		while offset < end {
			let mut data = Vec::new();
			if let Ok(f) = &file {
				let _ = f.take((end - offset).min(BLOB_CHUNK as u64)).read_to_end(&mut data);
			}
			let n = data.len() as u64;
			let hash = p.hash.clone();
			out.push(Saved::Data { hash, offset, data });
			if n == 0 {
				break;
			}
			offset += n;
		}
	}
	out
}

/// The other side of a job's checkpoint.
#[derive(Clone)]
pub(crate) enum Out {
	Far(FrameTx, String, JobId),
	/// The job runs on its origin.
	Near(mpsc::Sender<Saved>),
}

impl Out {
	async fn say(&self, m: Saved) {
		match self {
			Out::Far(tx, dest, job) => {
				let msg = JobMsg::Checkpoint(m);
				let _ = tx.send((dest.clone(), JobFrame { job: *job, seq: 0, msg })).await;
			}
			Out::Near(tx) => _ = tx.send(m).await,
		}
	}

	async fn list(&self, n: u32, files: Vec<FileEntry>) {
		let parts = split_list(files);
		let last = parts.len() - 1;
		for (part, files) in parts.into_iter().enumerate() {
			let (part, more) = (part as u32, part < last);
			self.say(Saved::List { n, part, files, more }).await;
		}
	}

	async fn serve(&self, dir: PathBuf, pieces: Vec<Piece>) {
		for d in off(move || serve(&dir, &pieces)).await.unwrap_or_default() {
			self.say(d).await;
		}
	}
}

/// A list that comes in parts.
#[derive(Default)]
struct Parts(u32, u32, Vec<FileEntry>);

impl Parts {
	/// The whole list, once its last part came.
	fn take(&mut self, n: u32, part: u32, mut files: Vec<FileEntry>, more: bool) -> Option<Vec<FileEntry>> {
		if part == 0 {
			*self = Self(n, 0, Vec::new());
		}
		if (n, part) != (self.0, self.1) || self.2.len() > MAX_FILES {
			return None;
		}
		self.1 += 1;
		self.2.append(&mut files);
		(!more).then(|| std::mem::take(&mut self.2))
	}
}

async fn off<T: Send + 'static>(f: impl FnOnce() -> T + Send + 'static) -> Result<T> {
	tokio::task::spawn_blocking(f).await.context("file work")
}

/// The copies of this node's jobs, and the run of each that may have and change its copy.
pub(crate) struct Copies {
	dir: PathBuf,
	cfg: Live,
	tx: FrameTx,
	runs: Mutex<(u64, HashMap<JobId, Run>)>,
}

struct Run {
	node: String,
	/// Tells it from another run on that node.
	id: u64,
	notes: Arc<Notes>,
	to: mpsc::Sender<Saved>,
}

/// Why no copy is kept, for the job's log: each reason once.
struct Notes {
	/// The run does not wait for this to end.
	events: mpsc::WeakSender<JobEvent>,
	said: Mutex<HashSet<String>>,
}

impl Notes {
	fn say(&self, why: &str) {
		use base64::Engine;
		let mut said = lock(&self.said);
		if said.len() >= NOTES || said.contains(why) {
			return;
		}
		let line = format!("shared-compute: the checkpoint is not kept: {why}\n");
		let ev = JobEvent::Output {
			stream: Stream::Stderr,
			data_b64: base64::engine::general_purpose::STANDARD.encode(line),
			seq: 0,
		};
		if self.events.upgrade().is_some_and(|e| e.try_send(ev).is_ok()) {
			said.insert(why.into());
		}
	}
}

impl Copies {
	pub(crate) fn new(dir: PathBuf, cfg: Live, tx: FrameTx) -> Self {
		let runs = Mutex::default();
		Self { dir, cfg, tx, runs }
	}

	pub(crate) fn store(&self, job: JobId) -> Store {
		Store(self.dir.join(job.to_string()))
	}

	/// The run of `job` on `node` has and changes the copy from now on, and no other.
	pub(crate) fn begin(&self, job: JobId, node: &str, events: &mpsc::Sender<JobEvent>) {
		let notes = Notes {
			events: events.downgrade(),
			said: Mutex::default(),
		};
		let mut runs = lock(&self.runs);
		runs.0 += 1;
		let run = Run {
			node: node.into(),
			id: runs.0,
			notes: Arc::new(notes),
			// Closed: the first word of the run starts the other end.
			to: mpsc::channel(1).0,
		};
		runs.1.insert(job, run);
	}

	/// [`Copies::begin`] for a run on this node, and its side of the talk.
	pub(crate) fn begin_here(
		self: &Arc<Self>,
		job: JobId,
		me: &str,
		events: &mpsc::Sender<JobEvent>,
	) -> (Out, mpsc::Receiver<Saved>) {
		self.begin(job, me, events);
		let (to_run, from_origin) = mpsc::channel(QUEUE);
		let (to_origin, from_run) = mpsc::channel(QUEUE);
		if let Some(r) = lock(&self.runs).1.get(&job) {
			tokio::spawn(mind(
				self.clone(),
				job,
				r.id,
				r.notes.clone(),
				Out::Near(to_run),
				from_run,
			));
		}
		(Out::Near(to_origin), from_origin)
	}

	/// The run of `job` was given up: what it still sends changes nothing.
	pub(crate) fn stop(&self, job: JobId) {
		lock(&self.runs).1.remove(&job);
	}

	/// Take `m` of the run of `job` on `node`; false: this is no run of it.
	pub(crate) fn take(self: &Arc<Self>, node: &str, job: JobId, m: Saved) -> bool {
		let mut runs = lock(&self.runs);
		let Some(r) = runs.1.get_mut(&job).filter(|r| r.node == node) else {
			return false;
		};
		if let Err(mpsc::error::TrySendError::Closed(m)) = r.to.try_send(m) {
			let (to, rx) = mpsc::channel(QUEUE);
			let _ = to.try_send(m);
			r.to = to;
			let out = Out::Far(self.tx.clone(), node.into(), job);
			tokio::spawn(mind(self.clone(), job, r.id, r.notes.clone(), out, rx));
		}
		true
	}

	fn ours(&self, job: JobId, run: u64) -> bool {
		lock(&self.runs).1.get(&job).is_some_and(|r| r.id == run)
	}

	/// The copies of `jobs` go.
	pub(crate) fn forget(&self, jobs: Vec<JobId>) {
		let mut dirs = Vec::new();
		{
			let mut runs = lock(&self.runs);
			for j in jobs {
				runs.1.remove(&j);
				dirs.push(self.store(j).0);
			}
		}
		tokio::task::spawn_blocking(move || {
			for d in dirs {
				let _ = fs::remove_dir_all(d);
			}
		});
	}

	/// Every copy goes but those of jobs that `keep` names.
	pub(crate) fn keep_only(&self, keep: &HashSet<JobId>) {
		for e in fs::read_dir(&self.dir).into_iter().flatten().flatten() {
			let job = e.file_name().to_string_lossy().parse::<JobId>();
			if job.is_ok_and(|j| !keep.contains(&j)) {
				let _ = fs::remove_dir_all(e.path());
			}
		}
	}
}

/// The origin's side: give the copy to the run, and take new ones, until nothing came for [`REST`].
async fn mind(copies: Arc<Copies>, job: JobId, run: u64, notes: Arc<Notes>, out: Out, mut rx: mpsc::Receiver<Saved>) {
	let store = copies.store(job);
	let (mut parts, mut pull, mut kept) = (Parts::default(), None::<Pull>, 0);
	let (mut listed, mut looked) = (None::<Instant>, false);
	let note = |why: &str| notes.say(why);
	// Nobody starts the side of a job that runs here again.
	let near = matches!(out, Out::Near(_));
	let mut last = Instant::now();
	while near || last.elapsed() < REST {
		let m = match tokio::time::timeout(AGAIN, rx.recv()).await {
			Ok(Some(m)) => m,
			Ok(None) => return,
			Err(_) => {
				if let Some(p) = pull.as_mut().filter(|p| p.at.elapsed() >= AGAIN) {
					out.say(p.ask()).await;
				}
				continue;
			}
		};
		if matches!(m, Saved::List { n, part: 0, .. } if n != kept) {
			if let Some(t) = listed {
				tokio::time::sleep(LISTS.saturating_sub(t.elapsed())).await;
			}
			listed = Some(Instant::now());
		}
		last = Instant::now();
		if !copies.ours(job, run) {
			return;
		}
		let mut n = 0;
		let step: Result<Option<Saved>> = async {
			match m {
				Saved::Want => {
					let s = store.clone();
					out.list(0, off(move || s.list()).await?).await;
				}
				Saved::Ask { pieces } => out.serve(store.files(), pieces).await,
				Saved::List {
					n: new,
					part,
					files,
					more,
				} => {
					n = new;
					if new == kept && new > 0 {
						return Ok(Some(Saved::Kept { n }));
					}
					if let Some(p) = pull.as_mut().filter(|p| p.n == new) {
						return Ok(Some(p.ask()));
					}
					let Some(files) = parts.take(new, part, files, more) else {
						return Ok(None);
					};
					let cfg = copies.cfg.get();
					if let Err(why) = check(&files, cfg.jobs.checkpoint_max_mb) {
						note(&why);
						return Ok(Some(Saved::Refused { n, why }));
					}
					let s = store.clone();
					let (mut p, fits) = off(move || {
						s.tidy(&[&files, &s.list()]);
						let p = Pull::new(s.files(), new, files)?;
						let fits = room(&s.0, p.todo.iter().map(|t| t.1).sum(), &cfg);
						anyhow::Ok((p, fits))
					})
					.await??;
					if let Err(why) = fits {
						note(&why);
						return Ok(Some(Saved::Refused { n, why }));
					}
					let ask = (!p.todo.is_empty()).then(|| p.ask());
					pull = Some(p);
					return Ok(ask);
				}
				Saved::Data { hash, offset, data } => {
					let Some(mut p) = pull.take() else { return Ok(None) };
					n = p.n;
					let (p, next) = off(move || {
						let next = p.data(&hash, offset, &data);
						(p, next)
					})
					.await?;
					let next = next?;
					pull = Some(p);
					return Ok(next);
				}
				// The run cannot use the copy. Only what this node sees itself costs it, and it looks once.
				Saved::Refused { n: 0, .. } => {
					let s = store.clone();
					let gone = !std::mem::replace(&mut looked, true)
						&& off(move || s.damaged() && fs::remove_dir_all(&s.0).is_ok()).await?;
					if gone {
						note("the copy here was damaged; this run starts from nothing");
					}
				}
				Saved::Refused { why, .. } if !why.is_empty() => note(&sc_config::text::one_line(&why, 300)),
				Saved::Refused { .. } | Saved::Kept { .. } => {}
			}
			Ok(None)
		}
		.await;
		let done = pull.take_if(|p| p.todo.is_empty() && step.is_ok());
		let answer = match (step, done) {
			(Ok(_), Some(p)) => {
				let (n, s) = (p.n, store.clone());
				// Asked again: a run that was given up meanwhile changes nothing.
				if !copies.ours(job, run) {
					return;
				}
				match off(move || s.replace(&p.files)).await.and_then(|r| r) {
					Ok(()) => {
						kept = n;
						Some(Saved::Kept { n })
					}
					Err(e) => {
						note(&format!("{e:#}"));
						Some(Saved::Refused { n, why: String::new() })
					}
				}
			}
			(Ok(next), None) => next,
			(Err(e), _) => {
				tracing::debug!("a checkpoint broke on its way: {e:#}");
				if e.is::<std::io::Error>() {
					note(&format!("{e:#}"));
				}
				Some(Saved::Refused { n, why: String::new() })
			}
		};
		if let Some(a) = answer {
			out.say(a).await;
		}
	}
}

/// What tells a file that the command wrote anew: a link to it changes none of these.
type Seen = (u64, i64, i64, u64);

fn seen(m: &fs::Metadata) -> Seen {
	let (s, ns, _, _, ino) = os::stamp(m);
	(m.len(), s, ns, ino)
}

/// The folder of a job's checkpoint where it runs.
pub(crate) struct Folder {
	root: PathBuf,
	/// The copy that the origin has, and its number. `None`: one that this daemon does not know.
	kept: Option<Vec<FileEntry>>,
	n: u32,
	hashes: HashMap<String, (Seen, Hash)>,
}

impl Folder {
	/// The one of `job` beside the workspaces in `base`.
	pub(crate) fn of(base: &Path, job: JobId) -> PathBuf {
		base.join(format!("{FOLDER}{job}"))
	}

	/// What the command gets as `SC_CHECKPOINT`.
	pub(crate) fn now(root: &Path) -> PathBuf {
		root.join(NOW)
	}

	/// Empty: nothing of a run before counts.
	pub(crate) fn new(root: PathBuf) -> Result<Self> {
		let _ = fs::remove_dir_all(&root);
		fsx::private_dir(&root.join(NOW))?;
		fsx::private_dir(&root.join(OUT))?;
		Ok(Self {
			kept: Some(Vec::new()),
			..Self::again(root)
		})
	}

	/// The one that a daemon before this one left to a job that goes on.
	pub(crate) fn again(root: PathBuf) -> Self {
		Self {
			root,
			kept: None,
			// Past the numbers that a daemon before this one gave.
			n: (sc_proto::now_ms() / 1000) as u32,
			hashes: HashMap::new(),
		}
	}

	/// Write the copy `files`, whose contents are in `out`, for the command.
	fn land(&mut self, files: Vec<FileEntry>) -> Result<()> {
		let now = self.root.join(NOW);
		for f in &files {
			let to = fsx::prepare(&now, &f.path)?;
			match &f.link {
				Some(t) if os::SYMLINKS => os::symlink(t, &to)?,
				Some(_) => {}
				None => {
					copy(&self.root.join(OUT).join(hex::encode(&f.hash)), &to, &f.hash, false)?;
					if os::MODES {
						sc_config::set_mode(&to, f.mode & 0o777)?;
					}
				}
			}
		}
		self.kept = Some(files);
		self.clear();
		Ok(())
	}

	/// The contents that were set aside go.
	fn clear(&self) {
		let _ = fs::remove_dir_all(self.root.join(OUT));
		let _ = fsx::private_dir(&self.root.join(OUT));
	}

	/// Set aside what changed since the copy that the origin has: the new copy, or `None` when it is the same.
	fn take(&mut self, max_mb: u64) -> Result<Option<Vec<FileEntry>>, String> {
		let (mut files, mut hashes) = (Vec::new(), HashMap::new());
		let (mut size, mut entries) = (0u64, 0);
		let most = 2 * MAX_FILES;
		fsx::tree(&self.root.join(NOW), most + 1, |dir, name, path| {
			entries += 1;
			if entries > most {
				bail!("it has more than {MAX_FILES} files")
			}
			// A copy without a file that the job counts on would be worse than an older one.
			let path = path.with_context(|| format!("bad name {name:?}"))?;
			fsx::check_rel(path)?;
			match dir.kind(name) {
				Ok(os::Kind::Dir) => return Ok(true),
				Ok(os::Kind::Link) => {
					if let Ok(to) = dir.target(name) {
						files.push(FileEntry {
							path: path.into(),
							link: Some(to.to_string_lossy().into_owned()),
							..Default::default()
						});
					}
					return Ok(false);
				}
				Ok(os::Kind::File) => {}
				Ok(os::Kind::Other) => return Ok(false),
				// The command removed it just now.
				Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(false),
				Err(e) => return Err(e).with_context(|| path.to_string()),
			}
			let new = (|| {
				let mut f = match dir.file(name) {
					Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
					f => f?,
				};
				let m = f.metadata()?;
				size = size.saturating_add(m.len());
				// Before a file is read: what does not fit costs nothing.
				if size > max_mb.saturating_mul(1 << 20) {
					return Ok(Some((m, None)));
				}
				let before = self.hashes.get(path).filter(|h| h.0 == seen(&m)).cloned();
				let new = match before {
					Some(h) => Some(h),
					None => self.aside(dir, name, &mut f, &m)?,
				};
				anyhow::Ok(Some((m, Some(new))))
			})();
			let (m, new) = match new {
				Ok(None) => return Ok(false),
				Ok(Some((_, None))) => bail!("it is past {max_mb} MB (jobs.checkpoint_max_mb)"),
				Ok(Some((m, Some(Some(new))))) => (m, new),
				changes => {
					if let Err(e) = changes {
						tracing::debug!("checkpoint: {path}: {e:#}");
					}
					// The version before, if there is one. The origin may have one that this daemon does not know of.
					let Some(kept) = &self.kept else {
						bail!("{path} changed while it was read")
					};
					files.extend(kept.iter().find(|f| f.path == path).cloned());
					return Ok(false);
				}
			};
			files.push(FileEntry {
				path: path.into(),
				hash: new.1.clone(),
				size: new.0.0,
				mode: if os::MODES { os::mode_of(&m) & 0o777 } else { 0o644 },
				link: None,
			});
			hashes.insert(path.to_string(), new);
			Ok(false)
		})
		.map_err(|e| format!("{e:#}"))?;
		files.sort_by(|a, b| a.path.cmp(&b.path));
		check(&files, max_mb)?;
		self.hashes = hashes;
		Ok((self.kept.as_ref() != Some(&files)).then_some(files))
	}

	/// Put the open file `f`, which was `name` in `dir`, aside under its hash; `None` when it changed meanwhile.
	fn aside(&self, dir: &os::Dir, name: &OsStr, f: &mut File, m: &fs::Metadata) -> Result<Option<(Seen, Hash)>> {
		let out = self.root.join(OUT);
		let tmp = out.join("new");
		let _ = fs::remove_file(&tmp);
		let linked = dir.hard_link(name, &tmp).is_ok();
		if !linked {
			std::io::copy(f, &mut File::create(&tmp)?)?;
		}
		// The command may have put something else in its place before the link was made.
		let same = |f: &File| {
			let now = if linked {
				fs::symlink_metadata(&tmp)
			} else {
				f.metadata()
			};
			now.is_ok_and(|n| n.is_file() && seen(&n) == seen(m))
		};
		if !same(f) {
			return Ok(None);
		}
		let hash = fsx::hash_file(&tmp)?.to_vec();
		if !same(f) {
			return Ok(None);
		}
		fs::rename(&tmp, out.join(hex::encode(&hash)))?;
		// A second link to one file is not renamed.
		let _ = fs::remove_file(&tmp);
		Ok(Some((seen(m), hash)))
	}
}

/// Whether `need` more bytes at `dir` leave the free space that `jobs.detach_min_free_gb` asks for.
pub(crate) fn room(dir: &Path, need: u64, cfg: &Config) -> Result<(), String> {
	let gb = cfg.jobs.detach_min_free_gb;
	let free = dir.ancestors().find(|d| d.exists()).and_then(os::free_disk);
	if need > 0 && free.is_some_and(|f| f.saturating_sub(need) < gb.saturating_mul(1 << 30)) {
		return Err(format!(
			"it would leave less than {gb} GB free (jobs.detach_min_free_gb)"
		));
	}
	Ok(())
}

/// The folder in `base` for the run of `job` that begins, with the origin's copy of `held` bytes in it (0: none).
pub(crate) async fn begin(
	base: &Path,
	(job, held): (JobId, u64),
	out: &Out,
	rx: &mut mpsc::Receiver<Saved>,
	max_mb: u64,
) -> Result<Folder, String> {
	let root = Folder::of(base, job);
	let f = off(move || Folder::new(root)).await.and_then(|r| r);
	let f = f.map_err(|e| format!("the folder for its checkpoint: {e:#}"))?;
	if held == 0 {
		return Ok(f);
	}
	restore(f, out, rx, max_mb).await
}

/// Get the origin's copy into the folder, before the command starts: it asks until it has it. An error says why this
/// run cannot have it. One that comes damaged is for the origin to look at: when it finds that too, there is none, the
/// run starts from nothing, and the log says so.
async fn restore(mut f: Folder, out: &Out, rx: &mut mpsc::Receiver<Saved>, max_mb: u64) -> Result<Folder, String> {
	let mut tries = 0;
	let (mut parts, mut pull) = (Parts::default(), None::<Pull>);
	out.say(Saved::Want).await;
	loop {
		if pull.as_ref().is_some_and(|p| p.todo.is_empty())
			&& let Some(p) = pull.take()
		{
			let (back, r) = off(move || {
				let r = f.land(p.files);
				(f, r)
			})
			.await
			.map_err(|e| format!("{e:#}"))?;
			f = back;
			return r.map(|()| f).map_err(|e| format!("its checkpoint: {e:#}"));
		}
		let step = match tokio::time::timeout(AGAIN, rx.recv()).await {
			Err(_) => {
				let m = pull.as_mut().map_or(Saved::Want, Pull::ask);
				out.say(m).await;
				continue;
			}
			Ok(None) => return Err("its origin is gone".into()),
			Ok(Some(Saved::List {
				n: 0,
				part,
				files,
				more,
			})) if pull.is_none() => {
				let Some(files) = parts.take(0, part, files, more) else {
					continue;
				};
				check(&files, max_mb).map_err(|why| format!("its checkpoint: {why}"))?;
				let dir = f.root.join(OUT);
				match off(move || Pull::new(dir, 0, files)).await {
					Ok(Ok(mut p)) => {
						if !p.todo.is_empty() {
							out.say(p.ask()).await;
						}
						pull = Some(p);
						Ok(None)
					}
					Ok(Err(e)) | Err(e) => return Err(format!("its checkpoint: {e:#}")),
				}
			}
			Ok(Some(Saved::Data { hash, offset, data })) => match pull.take() {
				Some(mut p) => {
					let (back, next) = off(move || {
						let next = p.data(&hash, offset, &data);
						(p, next)
					})
					.await
					.map_err(|e| format!("{e:#}"))?;
					pull = Some(back);
					next
				}
				None => Ok(None),
			},
			Ok(Some(_)) => Ok(None),
		};
		match step {
			Ok(Some(next)) => out.say(next).await,
			Ok(None) => {}
			// A full disk here says nothing about the copy.
			Err(e) if e.is::<std::io::Error>() => return Err(format!("its checkpoint: {e:#}")),
			Err(e) => {
				// The origin may have got a newer copy meanwhile.
				(tries, pull, parts) = (tries + 1, None, Parts::default());
				if tries > TRIES {
					return Err(format!("its checkpoint: {e:#}"));
				}
				if tries == TRIES {
					let why = format!("{e:#}");
					out.say(Saved::Refused { n: 0, why }).await;
				}
				out.say(Saved::Want).await;
			}
		}
	}
}

/// How a run ended, for [`keep_saving`].
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Over {
	/// It goes on.
	No,
	/// The next run may need what it has now.
	Save,
	/// Nobody needs it.
	Drop,
}

/// Tell the command of its folder.
pub(crate) fn env(env: &mut BTreeMap<String, String>, dir: Option<&Path>) {
	if let Some(d) = dir {
		env.insert("SC_CHECKPOINT".into(), d.to_string_lossy().into_owned());
	}
}

/// The saving of a job that runs here.
pub(crate) struct Saving {
	over: watch::Sender<Over>,
	task: tokio::task::JoinHandle<()>,
	root: PathBuf,
	pace: Pace,
}

impl Saving {
	pub(crate) fn start(f: Folder, out: Out, rx: mpsc::Receiver<Saved>, pace: Pace) -> Self {
		let (over, ends) = watch::channel(Over::No);
		let root = f.root.clone();
		let task = tokio::spawn(keep_saving(f, out, rx, ends, pace.clone()));
		Self { over, task, root, pace }
	}

	/// The run ended, with `code` when its command did: the last copy goes out unless nobody needs it.
	pub(crate) fn over(&self, code: Option<i32>) {
		let over = if code == Some(0) { Over::Drop } else { Over::Save };
		self.over.send_replace(over);
	}

	/// After [`Saving::over`]: until the origin has the last copy, or will not have it. `up`: no longer than the origin is
	/// in reach.
	pub(crate) async fn last(&mut self, up: bool) {
		while !self.task.is_finished() && (!up || self.pace.up()) {
			let _ = tokio::time::timeout(Duration::from_millis(500), &mut self.task).await;
		}
	}

	/// [`Saving::over`] for a run on the origin: then the folder goes.
	pub(crate) async fn end(mut self, code: Option<i32>) {
		self.over(code);
		self.last(false).await;
		let root = self.root.clone();
		let _ = off(move || fs::remove_dir_all(root)).await;
	}
}

impl Drop for Saving {
	fn drop(&mut self) {
		self.task.abort();
	}
}

/// What the running side goes by: the config, and whether the origin is in reach.
#[derive(Clone)]
pub(crate) struct Pace {
	pub cfg: Live,
	pub origin: String,
	pub reachable: Option<Reachable>,
}

impl Pace {
	fn up(&self) -> bool {
		self.reachable.as_ref().is_none_or(|r| r(&self.origin))
	}
}

/// Bring what the command saves to its origin now and then while it runs, and once more when its run is [`Over::Save`]:
/// that one waits for the link as long as it is let.
pub(crate) async fn keep_saving(
	mut f: Folder,
	out: Out,
	mut rx: mpsc::Receiver<Saved>,
	mut over: watch::Receiver<Over>,
	pace: Pace,
) {
	let (mut last, mut tries) = (Instant::now(), 0);
	loop {
		// A new `checkpoint_s` holds for the wait under way.
		while *over.borrow() == Over::No && last.elapsed().as_secs() < pace.cfg.get().jobs.checkpoint_s {
			tokio::select! {
				r = over.changed() => if r.is_err() { return },
				() = tokio::time::sleep(Duration::from_millis(500)) => {}
			}
		}
		let end = *over.borrow();
		if end == Over::Drop {
			return;
		}
		if !pace.up() {
			match end {
				Over::Save => tokio::time::sleep(Duration::from_millis(500)).await,
				_ => last = Instant::now(),
			}
			continue;
		}
		let max_mb = pace.cfg.get().jobs.checkpoint_max_mb;
		let taken = off(move || {
			let r = f.take(max_mb);
			(f, r)
		});
		let Ok((back, new)) = taken.await else { return };
		f = back;
		let mut done = true;
		match new {
			Ok(Some(files)) => {
				f.n += 1;
				done = send(&f, &files, &out, &mut rx, &mut over, end, &pace).await;
				if done {
					f.kept = Some(files);
				} else {
					// What was set aside may be what broke it.
					f.hashes.clear();
				}
				f.clear();
			}
			Ok(None) => f.clear(),
			// The origin says it once.
			Err(why) => {
				done = false;
				f.hashes.clear();
				f.clear();
				out.say(Saved::Refused { n: f.n, why }).await;
			}
		}
		// When it ended meanwhile, the loop goes round once more.
		if end != Over::No {
			tries += 1;
			if done || tries == TRIES {
				return;
			}
		}
		last = Instant::now();
	}
}

/// Send the copy `files` until the origin has it. False: it does not.
async fn send(
	f: &Folder,
	files: &[FileEntry],
	out: &Out,
	rx: &mut mpsc::Receiver<Saved>,
	over: &mut watch::Receiver<Over>,
	end: Over,
	pace: &Pace,
) -> bool {
	let mut silent = 0;
	// What an older copy left behind.
	while rx.try_recv().is_ok() {}
	out.list(f.n, files.to_vec()).await;
	loop {
		let m = tokio::select! {
			m = tokio::time::timeout(SILENT, rx.recv()) => m,
			_ = over.changed(), if end == Over::No => return false,
		};
		match m {
			Ok(Some(Saved::Ask { pieces })) => out.serve(f.root.join(OUT), pieces).await,
			Ok(Some(Saved::Kept { n })) if n == f.n => return true,
			Ok(Some(Saved::Refused { n, .. })) if n == f.n => return false,
			Ok(Some(_)) => {}
			Ok(None) => return false,
			Err(_) => {
				if pace.up() {
					silent += 1;
					// The origin may have forgotten the job.
					if end != Over::No && silent == TRIES {
						return false;
					}
					out.list(f.n, files.to_vec()).await;
				}
			}
		}
	}
}

#[cfg(test)]
#[cfg(unix)]
#[path = "tests/checkpoint.rs"]
mod tests;
