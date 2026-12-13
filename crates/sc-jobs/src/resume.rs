//! Restarts (DESIGN.md, Jobs, Restarts): the frames an executor keeps until the origin has them, and the origin's
//! record of a job a new daemon takes up.

use crate::run::{FRAME_BYTES, Kill, KillTx, set_kill, weight};
use crate::{FrameTx, fsx, lock};
use anyhow::{Context, Result};
use sc_config::Paths;
use sc_proto::codec::{from_cbor, to_cbor};
use sc_proto::{FileEntry, JobFrame, JobId, JobMsg, JobSpec};
use serde::{Deserialize, Serialize};
use std::collections::VecDeque;
use std::fs;
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use tokio::sync::watch;

/// How often an executor sends one job's frames again; one more `Resume` ends the job.
pub(crate) const MAX_REPLAYS: u32 = 16;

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
	overflowed: bool,
	/// Where the results are read again from, once they are being sent.
	results: Option<PathBuf>,
	/// The job sent its last frame.
	ended: bool,
	replays: u32,
}

/// What an executor keeps of the frames it sent one job's origin, until the origin acknowledges them (`Got`). Live
/// frames and a replay take `order` in turn, so the origin gets them in `seq` order.
pub(crate) struct Log {
	order: tokio::sync::Mutex<()>,
	st: Mutex<State>,
	kill: KillTx,
	/// Set once the job ended and the origin has every frame.
	released: watch::Sender<bool>,
}

impl Log {
	pub(crate) fn new(kill: KillTx) -> Self {
		Self {
			order: tokio::sync::Mutex::new(()),
			st: Mutex::default(),
			kill,
			released: watch::channel(false).0,
		}
	}

	/// Number `msg`, keep it, and send it. Past [`FRAME_BYTES`] unacknowledged the job is stopped.
	pub(crate) async fn send(&self, tx: &FrameTx, dest: &str, job: JobId, msg: JobMsg) {
		let _order = self.order.lock().await;
		let seq = {
			let mut st = lock(&self.st);
			st.last += 1;
			let item = match (&msg, &st.results) {
				(
					JobMsg::Blob {
						path,
						offset,
						data,
						last,
					},
					Some(_),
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
			let seq = st.last;
			st.items.push_back((seq, item, w));
			st.bytes += w;
			if st.bytes > FRAME_BYTES && !st.overflowed {
				st.overflowed = true;
				set_kill(&self.kill, Kill::Overflow);
			}
			seq
		};
		let _ = tx.send((dest.into(), JobFrame { job, seq, msg })).await;
	}

	/// Whether the job was stopped because the origin acknowledged too little.
	pub(crate) fn overflowed(&self) -> bool {
		lock(&self.st).overflowed
	}

	/// From now on a `Blob` is kept as where to read it again under `root` (the results, which the job holds).
	pub(crate) fn results_from(&self, root: &Path) {
		lock(&self.st).results = Some(root.to_path_buf());
	}

	/// The origin has every frame up to `seq`.
	pub(crate) fn got(&self, seq: u32) {
		let mut st = lock(&self.st);
		while st.items.front().is_some_and(|i| i.0 <= seq) {
			if let Some((_, _, w)) = st.items.pop_front() {
				st.bytes -= w;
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

	/// Send every kept frame after `after` again, in order, before any new one. An error says why the job cannot be
	/// taken up: past [`MAX_REPLAYS`], frames it no longer holds, or results it cannot read again.
	pub(crate) async fn replay(&self, tx: &FrameTx, dest: &str, job: JobId, after: u32) -> Result<(), String> {
		let _order = self.order.lock().await;
		let (items, root) = {
			let mut st = lock(&self.st);
			if st.replays >= MAX_REPLAYS {
				return Err(format!("taken up more than {MAX_REPLAYS} times"));
			}
			st.replays += 1;
			let first = st.items.front().map_or(st.last + 1, |i| i.0);
			if after > st.last || after.saturating_add(1) < first {
				return Err(format!(
					"asked for the frames after {after}, but this node holds {first} to {}",
					st.last
				));
			}
			let items: Vec<(u32, Item)> = st
				.items
				.iter()
				.filter(|i| i.0 > after)
				.map(|i| (i.0, i.1.clone()))
				.collect();
			(items, st.results.clone())
		};
		for (seq, item) in items {
			let msg = match item {
				Item::Msg(m) => *m,
				Item::Blob {
					path,
					offset,
					len,
					last,
				} => {
					let root = root.as_deref().ok_or("no results folder")?;
					let data = read_at(&root.join(&path), offset, len)
						.map_err(|e| format!("reading {} again: {e}", path.escape_debug()))?;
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
		Ok(())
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

/// What the origin keeps on disk of a job a new daemon may take up: never `argv`, `shell`, `env` or output.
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

/// `<state>/running/`: the records.
fn dir(paths: &Paths) -> PathBuf {
	paths.state_dir.join("running")
}

fn file(paths: &Paths, job: JobId, ext: &str) -> PathBuf {
	dir(paths).join(format!("{job}.{ext}"))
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

/// Every record, with what it acknowledged; one that does not read is removed.
pub(crate) fn load(paths: &Paths) -> Vec<(JobId, Record, u32)> {
	let mut out = Vec::new();
	for e in fs::read_dir(dir(paths)).into_iter().flatten().flatten() {
		let name = e.file_name().to_string_lossy().into_owned();
		let Some(job) = name.strip_suffix(".cbor").and_then(|j| j.parse::<JobId>().ok()) else {
			continue;
		};
		let rec = fs::read(e.path()).ok().and_then(|b| from_cbor::<Record>(&b).ok());
		let got = fs::read_to_string(file(paths, job, "got"))
			.ok()
			.and_then(|s| s.trim().parse::<u32>().ok());
		match (rec, got) {
			(Some(r), Some(g)) if sc_config::is_name(&r.executor) && Path::new(&r.root).is_absolute() => {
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

/// Remove every record: a stop that is not a `Restart`.
pub(crate) fn remove_all(paths: &Paths) {
	let _ = fs::remove_dir_all(dir(paths));
}
