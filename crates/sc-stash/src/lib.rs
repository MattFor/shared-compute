//! Stash: move files to a node with free space, verify them there, optionally free the local copy, and bring
//! them back later. This node is "origin" for its own items and "holder" for items others stash here.
//!
//! Data-loss rule: a local file is deleted only after the holder reported `Stored { ok: true }` for every file
//! (hashes checked on the holder), and a held item is deleted only on its origin's `Delete`.
//!
//! Conventions on top of the frame types: a `FileEntry` whose path ends in `/` is an empty folder (a stash is an
//! exact copy), and a file list too big for one frame goes on after its `Offer` (or `Files`) in `FilesPart`s; the
//! holder creates and reserves nothing until it has the whole list.
//! On the holder an item lives in `<stash dir>/<origin>/<item id hex>/` as `files/<relative path>` plus
//! `meta.json` (`{"entry": StashEntry, "files": [FileEntry]}`); the origin keeps the same shape per line of
//! `stash.jsonl`.
//!
//! A drop (`Offer { drop: true }`: chat attachments, `push`) is the same verified transfer handed over for good: it
//! lands in `<received>/<origin>/<drop id hex>/` (folders 700, files 600), needs only `message` (see
//! [`needs_store`]), is capped by `files.max_mb`, is never fetched or deleted remotely, and expires after
//! `files.keep_days`.

use anyhow::{Context, Result, anyhow, bail};
use sc_config::os;
use sc_config::{Config, GroupConfig, Paths};
use sc_jobs::KeptRules;
use sc_proto::api::{NodeStatus, StashEvent};
use sc_proto::{
	AttachmentRef, BLOB_CHUNK, FRAME_ROOM, FileEntry, MAX_LIST_PARTS, MsgId, StashEntry, StashFrame, StashMsg, now_ms,
	split_list,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, RwLock};
use std::time::{Duration, Instant, SystemTime};
use tokio::sync::mpsc;

/// Outgoing stash frames: `(destination node, frame)`.
pub type FrameTx = sc_proto::lanes::FrameTx<StashFrame>;

const MB: u64 = 1 << 20;
const GB: u64 = 1 << 30;
/// Longest silence from the other side before an operation fails.
const IDLE: Duration = Duration::from_secs(120);
/// An unfinished offer idle this long is dropped.
const STALE: Duration = Duration::from_secs(600);
const PROGRESS_STEP: u64 = 8 * MB;
/// Most offers whose file lists may be arriving in parts at once, and from any one node.
const MAX_LISTS: usize = 4;
/// Drops kept here from one node, and from all members of one group together, offers still arriving included.
const MAX_KEPT_DROPS: usize = 4096;
/// The least one entry of a drop, and its folder, cost on disk: a file system block.
const BLOCK: u64 = 4096;
const MAX_LISTS_PER_NODE: usize = 1;
/// Most files of a kept job result that `get` names one by one as left out.
const LEFT_OUT_LINES: usize = 50;

/// `meta.json` on the holder, one line of `stash.jsonl` on the origin.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
struct Record {
	entry: StashEntry,
	files: Vec<FileEntry>,
	/// On the holder: the origin's group when it was stored, whose `stash_max_gb` the item counts against.
	#[serde(skip_serializing_if = "Option::is_none")]
	group: Option<String>,
	/// A kept job result's artefact rules, set by this node from its own job; `None` in records written before
	/// `get` checked kept results.
	#[serde(skip_serializing_if = "Option::is_none")]
	rules: Option<KeptRules>,
}

/// Drops kept in `received`, by origin and item: the origin's group when each arrived, and its bytes.
type Drops = BTreeMap<(String, MsgId), (Option<String>, u64)>;

/// Both roles of one node.
pub struct Stash {
	cfg: RwLock<Arc<Config>>,
	paths: Paths,
	/// Where items held for others live.
	dir: PathBuf,
	tx: FrameTx,
	seq: Arc<AtomicU32>,
	/// Origin side: operations waiting on their holder, by item.
	waiters: Mutex<HashMap<MsgId, Waiter>>,
	/// Holder side: offers being received, by origin and item.
	held: Mutex<HashMap<(String, MsgId), Held>>,
	/// Holder side: offers whose file lists are still arriving in parts, by origin and item.
	lists: Mutex<HashMap<(String, MsgId), List>>,
	/// Serialises rewrites of `stash.jsonl`.
	index: Mutex<()>,
	/// Verified drops not yet taken by the daemon.
	arrived: Mutex<Vec<(String, MsgId, PathBuf)>>,
	/// Holder side: drops kept in `received`, by origin and item: the origin's group when it arrived, and the bytes.
	/// Kept in `<received>/.drops`; a drop whose folder is gone (expired, deleted) no longer counts.
	drops: Mutex<Drops>,
}

/// Whether the daemon must check the `store` permission before handing `msg` to [`Stash::deliver`]: only for a
/// stash `Offer`. A drop `Offer` needs only `message`, and every other frame acts only on an item its sender
/// started, so `message` is enough for those too.
pub fn needs_store(msg: &StashMsg) -> bool {
	matches!(msg, StashMsg::Offer { drop: false, .. })
}

struct Waiter {
	holder: String,
	notes: mpsc::UnboundedSender<Note>,
	fetch: Option<Fetch>,
}

/// A `get` in progress: files land in `dir` and must match `expect` (this node's record) when there is one.
struct Fetch {
	dir: PathBuf,
	expect: Option<Vec<FileEntry>>,
	/// Without `expect`: the most entries and bytes the holder may send, as it reported when it kept the item.
	most: Option<(u64, u64)>,
	inc: Option<Incoming>,
	/// The holder's file list so far and the parts still to come.
	list: Option<(Vec<FileEntry>, u32)>,
}

/// An offer whose file list is still arriving in parts.
struct List {
	name: String,
	files: Vec<FileEntry>,
	drop: bool,
	left: u32,
	since: Instant,
}

enum Note {
	Msg(StashMsg),
	/// Bytes of a fetch written.
	Got(u64),
	/// Every fetched file arrived and matched its hash.
	Done,
	Failed(String),
}

/// What an `Offer` (with all its list parts) asks to store.
struct Offered {
	name: String,
	files: Vec<FileEntry>,
	drop: bool,
}

struct Held {
	inc: Incoming,
	partial: PathBuf,
	name: String,
	drop: bool,
	/// The origin's group when it offered the item.
	group: Option<String>,
}

impl Stash {
	/// One per daemon.
	pub fn new(cfg: Arc<Config>, paths: Paths, tx: impl Into<FrameTx>) -> Self {
		let dir = if cfg.stash.dir.is_empty() {
			paths.stash_dir()
		} else {
			sc_config::expand_home(&cfg.stash.dir)
		};
		// Offers a restart cut short were never acknowledged, so their origins still have the files.
		let base = [dir.clone(), paths.received()];
		for origin in base.iter().filter_map(|d| fs::read_dir(d).ok()).flatten().flatten() {
			for e in fs::read_dir(origin.path()).into_iter().flatten().flatten() {
				if e.file_name().to_string_lossy().starts_with(".partial-") {
					let _ = fs::remove_dir_all(e.path());
				}
			}
		}
		let drops = Mutex::new(load_drops(&paths.received()));
		Self {
			cfg: RwLock::new(cfg),
			paths,
			dir,
			tx: tx.into(),
			seq: Arc::default(),
			waiters: Mutex::default(),
			held: Mutex::default(),
			lists: Mutex::default(),
			index: Mutex::default(),
			arrived: Mutex::default(),
			drops,
		}
	}

	fn cfg(&self) -> Arc<Config> {
		self.cfg.read().unwrap_or_else(|e| e.into_inner()).clone()
	}

	/// Decide by `cfg` from now on; what is held or arriving stays. `stash.dir` is read only at the start.
	pub fn reload(&self, cfg: Arc<Config>) {
		*self.cfg.write().unwrap_or_else(|e| e.into_inner()) = cfg;
	}

	/// Hand `paths` (files or folders) to `node` for good as drop `drop_id`: the same verified transfer as `put`,
	/// stored in that node's received folder. The local copy stays and nothing is recorded here. Returns one
	/// reference per path; a folder's hash is SHA-256 over its file list (each entry's path, NUL, its hash or link
	/// target, NUL, its size as 8 big-endian bytes, newline, in path order).
	pub async fn drop_files(
		&self,
		node: &str,
		paths: Vec<String>,
		drop_id: MsgId,
		events: mpsc::Sender<StashEvent>,
	) -> Result<Vec<AttachmentRef>> {
		let r = self.drop_inner(node, paths, drop_id, &events).await;
		if let Err(e) = &r {
			let _ = events
				.send(StashEvent::Failed {
					reason: format!("{e:#}"),
				})
				.await;
		}
		r
	}

	/// Drops that arrived and were verified since the last call, as `(origin, drop id, folder)`. Arrivals complete
	/// inside [`Stash::deliver`], so the daemon calls this right after each `deliver`.
	pub fn take_arrived(&self) -> Vec<(String, MsgId, PathBuf)> {
		std::mem::take(&mut *lock(&self.arrived))
	}

	/// Where drop `drop` from `origin` is stored: `<received>/<origin>/<drop id hex>/`.
	pub fn received_dir(&self, origin: &str, drop: MsgId) -> PathBuf {
		self.paths.received().join(origin).join(drop.to_string())
	}

	/// Delete received drops older than `files.keep_days` (0 keeps them); the daemon calls this hourly.
	pub fn expire_received(&self) {
		let days = self.cfg().files.keep_days;
		if days == 0 {
			return;
		}
		if let Some(cutoff) = SystemTime::now().checked_sub(Duration::from_secs(days.saturating_mul(86_400))) {
			self.expire_before(cutoff);
		}
	}

	/// Store `paths` on a holder (`on`, or the eligible node with the most free space after `min_free_gb`),
	/// streaming events; with `remove_local`, delete the local copy only after `Stored { ok: true }`.
	pub async fn put(
		&self,
		paths: Vec<String>,
		on: Option<String>,
		remove_local: bool,
		nodes: Vec<NodeStatus>,
		events: mpsc::Sender<StashEvent>,
	) -> Result<StashEntry> {
		let r = self.put_inner(paths, on, remove_local, &nodes, &events).await;
		if let Err(e) = &r {
			let _ = events
				.send(StashEvent::Failed {
					reason: format!("{e:#}"),
				})
				.await;
		}
		r
	}

	/// Fetch an item back (into its source folder unless `to`), verify hashes, then optionally delete it remotely.
	/// Returns what was left out of a kept job result (`path: reason`), by the rules in [`vet_kept`].
	pub async fn get(
		&self,
		id: &str,
		to: Option<String>,
		as_sent: bool,
		delete_remote: bool,
		events: mpsc::Sender<StashEvent>,
	) -> Result<Vec<String>> {
		let r = self.get_inner(id, to, as_sent, delete_remote, &events).await;
		if let Err(e) = &r {
			let _ = events
				.send(StashEvent::Failed {
					reason: format!("{e:#}"),
				})
				.await;
		}
		r
	}

	/// This node's items.
	pub fn list(&self) -> Vec<StashEntry> {
		self.records().into_iter().map(|r| r.entry).collect()
	}

	/// Delete an item on its holder, then the local record.
	pub async fn remove(&self, id: &str) -> Result<()> {
		let rec = self.find(id)?;
		self.delete_remote(&rec.entry.holder, rec.entry.id.parse()?).await?;
		self.forget(&rec.entry.id)
	}

	/// Record a job's kept results (`JobMsg::Kept`), stored on the executor, so `list`, `get` and `remove` know
	/// them. Without `--to`, `get` puts the files inside `source[0]`, so the caller should set `source` to the
	/// job's folder itself rather than take it from the executor. `rules` is what the job asked to have brought
	/// back; `get` applies it. An id this node knows already is refused (the executor chose it), unless it is the
	/// same kept item with the same rules: a daemon that took the job up after a restart is told of it again.
	pub fn record(&self, entry: StashEntry, rules: KeptRules) -> Result<()> {
		let (id, mut known) = (entry.id.clone(), None);
		self.update(|recs| {
			known = recs.iter().find(|r| r.entry.id == entry.id).map(|r| {
				let e = &r.entry;
				// Other rules would let a later job's item be fetched by an earlier, looser job's.
				e.kept
					&& r.rules.as_ref() == Some(&rules)
					&& (&e.holder, &e.source, e.size, e.files)
						== (&entry.holder, &entry.source, entry.size, entry.files)
			});
			if known.is_none() {
				recs.push(Record {
					entry: StashEntry { kept: true, ..entry },
					files: Vec::new(),
					rules: Some(rules),
					group: None,
				});
			}
		})?;
		if known == Some(false) {
			bail!("item {id} is already in this node's stash records: the kept results were not recorded")
		}
		Ok(())
	}

	/// A stash frame arrived from `from` (the daemon already checked `store` where [`needs_store`] says so, and
	/// `message` otherwise).
	pub fn deliver(&self, from: &str, frame: StashFrame) {
		self.deliver_group(from, frame, None);
	}

	/// [`Stash::deliver`] for an origin in `group` as this node sees it: its offers then also stay within the
	/// group's `files_max_mb` (drops) and `stash_max_gb` (all the group's items here together).
	pub fn deliver_group(&self, from: &str, frame: StashFrame, group: Option<&GroupConfig>) {
		// These only ever go to a holder; routed first so an item this node holds for itself still works.
		if matches!(frame.msg, StashMsg::Offer { .. } | StashMsg::Fetch | StashMsg::Delete) {
			return self.hold(from, frame, group);
		}
		let mut ws = lock(&self.waiters);
		let Some(w) = ws.get_mut(&frame.item).filter(|w| w.holder == from) else {
			drop(ws);
			return self.hold(from, frame, group);
		};
		let note = |n| {
			let _ = w.notes.send(n);
		};
		// Fetched blobs are written here, synchronously, so a slow disk slows the link instead of filling memory.
		let listed = |r: Result<Option<(Vec<FileEntry>, bool)>>| match r {
			Ok(Some((files, done))) => {
				note(Note::Msg(StashMsg::Files { files, parts: 0 }));
				if done {
					note(Note::Done);
				}
			}
			Ok(None) => {}
			Err(e) => note(Note::Failed(format!("{e:#}"))),
		};
		match (frame.msg, w.fetch.as_mut()) {
			(StashMsg::Files { files, parts }, Some(f)) if f.inc.is_none() => listed(f.part(files, Some(parts))),
			(StashMsg::FilesPart { files }, Some(f)) if f.inc.is_none() => listed(f.part(files, None)),
			(StashMsg::Blob { path, offset, data, .. }, Some(f)) => match f.blob(&path, offset, &data) {
				Ok(None) => note(Note::Got(data.len() as u64)),
				Ok(Some(true)) => {
					note(Note::Got(data.len() as u64));
					note(Note::Done);
				}
				Ok(Some(false)) => note(Note::Failed(format!("{path} arrived damaged (hash mismatch)"))),
				Err(e) => note(Note::Failed(format!("{e:#}"))),
			},
			(msg, _) => note(Note::Msg(msg)),
		}
	}

	/// MB held here for others now (for `NodeInfo.stash_used_mb`).
	pub fn used_mb(&self) -> u64 {
		self.held_bytes(|_| true).div_ceil(MB)
	}

	// ---- origin ----

	async fn put_inner(
		&self,
		paths: Vec<String>,
		on: Option<String>,
		remove_local: bool,
		nodes: &[NodeStatus],
		events: &mpsc::Sender<StashEvent>,
	) -> Result<StashEntry> {
		if paths.is_empty() {
			bail!("nothing to stash")
		}
		let p = paths.clone();
		let (locals, dirs) = tokio::task::spawn_blocking(move || walk(&p)).await??;
		let files: Vec<FileEntry> = locals.iter().map(|l| l.entry.clone()).collect();
		let total = files.iter().filter(|f| is_data(f)).map(|f| f.size).sum::<u64>();
		let holder = self.pick_holder(on, total, nodes)?;
		let item = MsgId::random();
		let name = item_name(&paths);
		let offer = list_frames(item, &files, |files, parts| StashMsg::Offer {
			name: name.clone(),
			files,
			total,
			drop: false,
			parts,
		})?;
		let mut rec = Record {
			entry: StashEntry {
				id: item.to_string(),
				name,
				source: paths,
				holder: holder.clone(),
				size: total,
				files: files.len() as u64,
				created_ms: now_ms(),
				state: "sending".into(),
				..Default::default()
			},
			files,
			group: None,
			rules: None,
		};
		self.upsert(rec.clone())?;
		let _ = events
			.send(StashEvent::Placed {
				node: holder.clone(),
				bytes: total,
			})
			.await;
		let r = self.transfer(&holder, item, offer, &locals, events).await;
		rec.entry.state = if r.is_ok() { "stored" } else { "failed" }.into();
		self.upsert(rec.clone())?;
		r?;
		let _ = events
			.send(StashEvent::Stored {
				id: rec.entry.id.clone(),
			})
			.await;
		if remove_local {
			let freed = tokio::task::spawn_blocking(move || remove_local_copy(&locals, &dirs)).await?;
			rec.entry.local_removed = true;
			self.upsert(rec.clone())?;
			let _ = events.send(StashEvent::LocalRemoved { bytes: freed }).await;
		}
		Ok(rec.entry)
	}

	async fn drop_inner(
		&self,
		node: &str,
		paths: Vec<String>,
		drop_id: MsgId,
		events: &mpsc::Sender<StashEvent>,
	) -> Result<Vec<AttachmentRef>> {
		if paths.is_empty() {
			bail!("nothing to send")
		}
		// Looped-back blobs would be ambiguous between the two roles, and local files need no transfer.
		if node == self.cfg().name {
			bail!("{node} is this node: its files are already here")
		}
		let p = paths.clone();
		let (locals, _) = tokio::task::spawn_blocking(move || walk(&p)).await??;
		let files: Vec<FileEntry> = locals.iter().map(|l| l.entry.clone()).collect();
		let total = files.iter().filter(|f| is_data(f)).map(|f| f.size).sum::<u64>();
		let name = item_name(&paths);
		let offer = list_frames(drop_id, &files, |files, parts| StashMsg::Offer {
			name: name.clone(),
			files,
			total,
			drop: true,
			parts,
		})?;
		let _ = events
			.send(StashEvent::Placed {
				node: node.into(),
				bytes: total,
			})
			.await;
		self.transfer(node, drop_id, offer, &locals, events).await?;
		let _ = events
			.send(StashEvent::Stored {
				id: drop_id.to_string(),
			})
			.await;
		Ok(attachment_refs(drop_id, &files))
	}

	fn pick_holder(&self, on: Option<String>, total: u64, nodes: &[NodeStatus]) -> Result<String> {
		let me = &self.cfg().name.clone();
		// Its `Stored` answer may free the local copy: only a node this one chose to stash on is asked.
		let granted = |n: &NodeStatus| n.send.iter().any(|g| g == "store");
		// A node holding its own stash would also make looped-back frames ambiguous between the two roles.
		if let Some(n) = on {
			if n == *me {
				bail!("{me} cannot hold its own stash")
			}
			if !nodes.iter().any(|x| x.info.name == n && granted(x)) {
				bail!("{me} does not stash files on {n} (its peer entry's `send` lacks store)")
			}
			return Ok(n);
		}
		let need = total.div_ceil(MB);
		nodes
			.iter()
			.filter(|n| {
				let i = &n.info;
				n.online
					&& granted(n)
					&& i.name != *me
					&& i.stash_from.iter().any(|s| s == "*" || s == me)
					&& i.stash_max_mb.saturating_sub(i.stash_used_mb) >= need
					&& i.load.disk_free_mb >= need
			})
			.max_by(|a, b| {
				a.info
					.load
					.disk_free_mb
					.cmp(&b.info.load.disk_free_mb)
					.then(b.info.name.cmp(&a.info.name))
			})
			.map(|n| n.info.name.clone())
			.ok_or_else(|| anyhow!("no online node takes {need} MB from {me}"))
	}

	/// Send `offer` (its frames from [`list_frames`]), then the files' data, and wait for `Stored { ok: true }`.
	async fn transfer(
		&self,
		holder: &str,
		item: MsgId,
		offer: Vec<StashMsg>,
		locals: &[Local],
		events: &mpsc::Sender<StashEvent>,
	) -> Result<()> {
		let total = locals
			.iter()
			.filter(|l| is_data(&l.entry))
			.map(|l| l.entry.size)
			.sum::<u64>();
		// A holder that missed the parts (one too old for them) would verify only the first: count what it kept.
		let want = (offer.len() > 1).then_some(locals.len() as u64);
		let mut w = self.wait(holder, item, None);
		let out = self.out(holder, item);
		for m in offer {
			out.send(m).await?;
		}
		match w.next().await? {
			Note::Msg(StashMsg::Accepted) => {}
			Note::Msg(StashMsg::Rejected { reason } | StashMsg::Error { reason }) | Note::Failed(reason) => {
				bail!("{holder} refused: {reason}")
			}
			_ => bail!("{holder} answered out of turn"),
		}
		let r = async {
			let (mut done, mut shown, mut stored) = (0, 0, false);
			for l in locals.iter().filter(|l| is_data(&l.entry) && l.entry.size > 0) {
				send_file(&out, &l.abs, &l.entry.path, l.entry.size, |n| {
					done += n;
					if done - shown >= PROGRESS_STEP || done == total {
						shown = done;
						let _ = events.try_send(StashEvent::Progress { done, total });
					}
				})
				.await?;
				while let Ok(n) = w.rx.try_recv() {
					stored |= outcome(holder, n, want)?;
				}
			}
			while !stored {
				stored = outcome(holder, w.next().await?, want)?;
			}
			Ok(())
		}
		.await;
		if r.is_err() {
			let _ = out
				.send(StashMsg::Error {
					reason: "the origin gave up".into(),
				})
				.await;
		}
		r
	}

	async fn get_inner(
		&self,
		id: &str,
		to: Option<String>,
		as_sent: bool,
		delete_remote: bool,
		events: &mpsc::Sender<StashEvent>,
	) -> Result<Vec<String>> {
		let mut rec = self.find(id)?;
		let item: MsgId = rec.entry.id.parse()?;
		let to = to.map(PathBuf::from);
		if to.as_ref().is_some_and(|t| !t.is_absolute()) {
			bail!("the destination must be an absolute path")
		}
		let base = match (&to, rec.entry.source.first()) {
			(Some(t), _) => t.clone(),
			(None, Some(s)) if rec.entry.kept => PathBuf::from(s),
			(None, Some(s)) => Path::new(s).parent().unwrap_or(Path::new(s)).to_path_buf(),
			(None, None) => bail!("item {} has no source path: give a destination", rec.entry.id),
		};
		fs::create_dir_all(&base).with_context(|| format!("creating {}", base.display()))?;
		// A kept job result is the executor's output: it lands only by the artefact rules (DESIGN.md, Kept results).
		// Only kept results are recorded without a file list, those from before `kept` existed included.
		let unlisted = rec.entry.kept || rec.files.is_empty();
		let kept = match (&rec.rules, rec.entry.source.first()) {
			_ if !unlisted => None,
			(rules, Some(folder)) if to.is_none() || overlap(&base, Path::new(folder)) => Some((
				rules.clone().with_context(|| {
					format!(
						"item {} was kept before stash get checked kept results: give --to DIR, a folder outside the job's folder",
						item.short()
					)
				})?,
				true,
			)),
			(rules, _) => Some((rules.clone().unwrap_or_default(), false)),
		};
		let kept = match kept {
			Some((_, true)) if as_sent => {
				bail!("--as-sent takes kept results only into a folder outside the job's folder: give --to DIR")
			}
			// Every path matches, so hidden paths and executable bits come as sent; the path checks still apply.
			Some((rules, false)) if as_sent => Some((
				KeptRules {
					outputs: vec!["**".into()],
					..rules
				},
				false,
			)),
			k => k,
		};
		let tmp = TempDir(base.join(format!(".{}.stash-partial", item.short())));
		let _ = fs::remove_dir_all(&tmp.0);
		let holder = rec.entry.holder.clone();
		let expect = (!rec.files.is_empty()).then(|| rec.files.clone());
		let mut w = self.wait(
			&holder,
			item,
			Some(Fetch {
				dir: tmp.0.clone(),
				expect,
				most: unlisted.then_some((rec.entry.files, rec.entry.size)),
				inc: None,
				list: None,
			}),
		);
		self.out(&holder, item).send(StashMsg::Fetch).await?;
		let files = loop {
			match w.next().await? {
				Note::Msg(StashMsg::Files { files, .. }) => break files,
				n => fetch_failed(&holder, n)?,
			}
		};
		let total = files.iter().filter(|f| is_data(f)).map(|f| f.size).sum::<u64>();
		let (mut done, mut shown) = (0, 0);
		loop {
			match w.next().await? {
				Note::Done => break,
				Note::Got(n) => {
					done += n;
					if done - shown >= PROGRESS_STEP {
						shown = done;
						let _ = events.try_send(StashEvent::Progress { done, total });
					}
				}
				n => fetch_failed(&holder, n)?,
			}
		}
		drop(w);
		let (dir, entry, dest) = (tmp.0.clone(), rec.entry.clone(), to.clone());
		let (side, mut left) = tokio::task::spawn_blocking(move || {
			let (files, left) = match kept {
				Some((rules, own)) => vet_kept(files, &rules, &base, own, as_sent)?,
				None => (files, Vec::new()),
			};
			anyhow::Ok((place_all(&dir, &files, &entry, dest.as_deref(), delete_remote)?, left))
		})
		.await??;
		drop(tmp);
		for path in side {
			tracing::warn!("a different file was in the way; the stashed copy is {path}");
			let _ = events.send(StashEvent::Fetched { path }).await;
		}
		let path = to.map_or_else(|| rec.entry.source.join(", "), |t| t.display().to_string());
		let _ = events.send(StashEvent::Fetched { path }).await;
		rec.entry.local_removed = false;
		self.upsert(rec.clone())?;
		if delete_remote && !left.is_empty() {
			let then = match as_sent {
				true => String::new(),
				false => format!(
					": 'stash get {} --to DIR --as-sent', with DIR outside the job's folder, takes them as sent",
					item.short()
				),
			};
			left.push(format!(
				"the item stays on {holder}, since files were left out or changed{then}"
			));
		} else if delete_remote {
			self.delete_remote(&holder, item).await?;
			self.forget(&rec.entry.id)?;
		}
		Ok(left)
	}

	async fn delete_remote(&self, holder: &str, item: MsgId) -> Result<()> {
		let mut w = self.wait(holder, item, None);
		self.out(holder, item).send(StashMsg::Delete).await?;
		loop {
			match w.next().await? {
				Note::Msg(StashMsg::Deleted) => return Ok(()),
				Note::Msg(StashMsg::Error { reason }) | Note::Failed(reason) => bail!("{holder}: {reason}"),
				_ => {}
			}
		}
	}

	fn wait(&self, holder: &str, item: MsgId, fetch: Option<Fetch>) -> Wait<'_> {
		let (notes, rx) = mpsc::unbounded_channel();
		lock(&self.waiters).insert(
			item,
			Waiter {
				holder: holder.into(),
				notes,
				fetch,
			},
		);
		Wait {
			waiters: &self.waiters,
			item,
			rx,
		}
	}

	fn out(&self, to: &str, item: MsgId) -> Out {
		Out {
			tx: self.tx.clone(),
			seq: self.seq.clone(),
			to: to.into(),
			item,
		}
	}

	fn records(&self) -> Vec<Record> {
		fs::read(self.paths.stash_index())
			.unwrap_or_default()
			.split(|b| *b == b'\n')
			.filter_map(|l| serde_json::from_slice(l).ok())
			.collect()
	}

	fn update(&self, f: impl FnOnce(&mut Vec<Record>)) -> Result<()> {
		let _g = lock(&self.index);
		let mut recs = self.records();
		f(&mut recs);
		let path = self.paths.stash_index();
		if let Some(d) = path.parent() {
			fs::create_dir_all(d)?;
		}
		let mut text = String::new();
		for r in &recs {
			text += &serde_json::to_string(r)?;
			text.push('\n');
		}
		let tmp = path.with_extension("jsonl.tmp");
		let mut f = fs::File::create(&tmp)?;
		f.write_all(text.as_bytes())?;
		f.sync_all()?;
		fs::rename(&tmp, &path).with_context(|| format!("writing {}", path.display()))
	}

	fn upsert(&self, rec: Record) -> Result<()> {
		self.update(|recs| match recs.iter_mut().find(|r| r.entry.id == rec.entry.id) {
			Some(r) => *r = rec,
			None => recs.push(rec),
		})
	}

	fn forget(&self, id: &str) -> Result<()> {
		self.update(|recs| recs.retain(|r| r.entry.id != id))
	}

	fn find(&self, id: &str) -> Result<Record> {
		if id.is_empty() {
			bail!("give an item id")
		}
		let mut m: Vec<Record> = self
			.records()
			.into_iter()
			.filter(|r| r.entry.id.starts_with(id))
			.collect();
		match m.len() {
			1 => Ok(m.remove(0)),
			0 => bail!("no stashed item {id}"),
			n => bail!("{id} matches {n} items: give more of the id"),
		}
	}

	// ---- holder ----

	fn hold(&self, from: &str, frame: StashFrame, group: Option<&GroupConfig>) {
		let item = frame.item;
		let refused = |e: anyhow::Error| {
			vec![StashMsg::Rejected {
				reason: format!("{e:#}"),
			}]
		};
		let reply = match frame.msg {
			StashMsg::Offer {
				name,
				files,
				drop,
				parts,
				..
			} if parts > 0 => match self.start_list(from, item, name, files, drop, parts) {
				Ok(()) => return,
				Err(e) => refused(e),
			},
			StashMsg::Offer { name, files, drop, .. } => self
				.offer(from, item, Offered { name, files, drop }, group)
				.unwrap_or_else(refused),
			StashMsg::FilesPart { files } => match self.list_part(from, item, files) {
				Some(l) => {
					let o = Offered {
						name: l.name,
						files: l.files,
						drop: l.drop,
					};
					self.offer(from, item, o, group).unwrap_or_else(refused)
				}
				None => return,
			},
			StashMsg::Blob { path, offset, data, .. } => match self.receive(from, item, &path, offset, &data) {
				Some(m) => vec![m],
				None => return,
			},
			// The folder is keyed by the sender's name, so a node can only ever fetch or delete its own items.
			StashMsg::Fetch if sc_config::is_name(from) => {
				let (out, dir) = (self.out(from, item), self.item_dir(from, item));
				tokio::spawn(async move {
					if let Err(e) = send_item(&out, &dir).await {
						let _ = out
							.send(StashMsg::Error {
								reason: format!("{e:#}"),
							})
							.await;
					}
				});
				return;
			}
			StashMsg::Delete if sc_config::is_name(from) => vec![self.delete(from, item)],
			StashMsg::Error { .. } => return self.drop_offer(from, item),
			_ => return,
		};
		let out = self.out(from, item);
		tokio::spawn(async move {
			for m in reply {
				if out.send(m).await.is_err() {
					break;
				}
			}
		});
	}

	/// An offer whose list goes on in `parts` frames: kept in memory, nothing reserved or created yet.
	fn start_list(
		&self,
		from: &str,
		item: MsgId,
		name: String,
		files: Vec<FileEntry>,
		drop: bool,
		parts: u32,
	) -> Result<()> {
		if parts > MAX_LIST_PARTS {
			bail!("{parts} parts are too many for one file list")
		}
		let mut lists = lock(&self.lists);
		lists.retain(|_, l| l.since.elapsed() < IDLE);
		if lists.keys().filter(|(o, _)| o == from).count() >= MAX_LISTS_PER_NODE {
			bail!(
				"{} is still taking another file list from {from}: try again shortly",
				self.cfg().name
			)
		}
		if lists.len() >= MAX_LISTS {
			bail!("{} is taking other file lists: try again shortly", self.cfg().name)
		}
		let list = List {
			name,
			files,
			drop,
			left: parts,
			since: Instant::now(),
		};
		lists.insert((from.to_string(), item), list);
		Ok(())
	}

	/// The next part of an offer's file list; the whole offer once it is complete.
	fn list_part(&self, from: &str, item: MsgId, files: Vec<FileEntry>) -> Option<List> {
		let key = (from.to_string(), item);
		let mut lists = lock(&self.lists);
		let l = lists.get_mut(&key)?;
		l.files.extend(files);
		(l.left, l.since) = (l.left - 1, Instant::now());
		if l.left > 0 {
			return None;
		}
		lists.remove(&key)
	}

	/// Check an offer against every limit here (`group`'s too) and reserve its room; the answers to send.
	fn offer(&self, from: &str, item: MsgId, o: Offered, group: Option<&GroupConfig>) -> Result<Vec<StashMsg>> {
		let Offered { name, files, drop } = o;
		let cfg = self.cfg();
		let st = &cfg.stash;
		if st.max_gb == 0 && !drop {
			bail!("{} does not hold files for other nodes", self.cfg().name)
		}
		if !sc_config::is_name(from) {
			bail!("bad origin name")
		}
		check_list(&files)?;
		let total = files.iter().filter(|f| is_data(f)).map(|f| f.size).sum::<u64>();
		if drop && files.len() as u64 > self.cfg().files.max_files {
			bail!(
				"{} entries are over the {} entry limit for files sent to {}",
				files.len(),
				self.cfg().files.max_files,
				self.cfg().name
			)
		}
		let max = self.cfg().files.max_mb;
		if drop && total > max.saturating_mul(MB) {
			bail!(
				"{} MB is over the {max} MB limit for files sent to {}",
				total.div_ceil(MB),
				self.cfg().name
			)
		}
		if let Some(g) = group.filter(|g| drop && g.files_max_mb > 0)
			&& total > g.files_max_mb.saturating_mul(MB)
		{
			bail!(
				"{} MB is over the {} MB limit for files group {} sends to {} (its files_max_mb)",
				total.div_ceil(MB),
				g.files_max_mb,
				g.name,
				self.cfg().name
			)
		}
		let mut held = lock(&self.held);
		held.retain(|_, h| {
			let live = h.inc.last.elapsed() < STALE;
			if !live {
				let _ = fs::remove_dir_all(&h.partial);
			}
			live
		});
		let (base, dst) = if drop {
			(self.paths.received(), self.received_dir(from, item))
		} else {
			(self.dir.clone(), self.item_dir(from, item))
		};
		if held.contains_key(&(from.to_string(), item)) || dst.exists() {
			bail!("item {item} exists")
		}
		if drop {
			self.drop_room(from, group, &held, &files)?;
		}
		let reserved = held.values().filter(|h| !h.drop).map(|h| h.inc.total).sum::<u64>();
		if !drop
			&& self.held_bytes(|_| true).saturating_add(reserved).saturating_add(total) > st.max_gb.saturating_mul(GB)
		{
			bail!("no room: {} holds at most {} GB for others", self.cfg().name, st.max_gb)
		}
		// Counted by the group each item was stored for, so names a group introduces later cannot dodge it.
		if let Some(g) = group.filter(|g| !drop && g.stash_max_gb > 0) {
			let mine = |x: Option<&String>| x == Some(&g.name);
			let reserved = held
				.values()
				.filter(|h| !h.drop && mine(h.group.as_ref()))
				.map(|h| h.inc.total)
				.sum::<u64>();
			let used = self.held_bytes(|r| mine(r.group.as_ref()));
			if used.saturating_add(reserved).saturating_add(total) > g.stash_max_gb.saturating_mul(GB) {
				bail!(
					"no room: {} holds at most {} GB for group {} (its stash_max_gb)",
					self.cfg().name,
					g.stash_max_gb,
					g.name
				)
			}
		}
		os::private_dirs(fs::DirBuilder::new().recursive(true)).create(base.join(from))?;
		// Offers still arriving have room promised already, drops included.
		let promised = held.values().map(|h| h.inc.total).sum::<u64>();
		let entries = held.values().map(|h| h.inc.files.len() as u64).sum::<u64>() + files.len() as u64;
		let vfs = os::disk_space(&base).with_context(|| format!("free disk at {}", base.display()))?;
		if vfs.free.saturating_sub(promised).saturating_sub(total) < st.min_free_gb.saturating_mul(GB) {
			bail!(
				"not enough free disk: {} keeps {} GB free",
				self.cfg().name,
				st.min_free_gb
			)
		}
		// Empty files cost no space but an inode each: keep a twentieth of them free.
		if vfs.inodes > 0 && vfs.inodes_free.saturating_sub(entries) < vfs.inodes / 20 {
			bail!("not enough free inodes on {}", self.cfg().name)
		}
		let partial = base.join(from).join(format!(".partial-{item}"));
		let _ = fs::remove_dir_all(&partial);
		let root = if drop { partial.clone() } else { partial.join("files") };
		let inc = Incoming::new(root, files).inspect_err(|_| {
			let _ = fs::remove_dir_all(&partial);
		})?;
		let h = Held {
			inc,
			partial,
			name,
			drop,
			group: group.map(|g| g.name.clone()),
		};
		if h.inc.left == 0 {
			std::mem::drop(held);
			return Ok(vec![StashMsg::Accepted, self.finish(from, item, h)]);
		}
		held.insert((from.to_string(), item), h);
		Ok(vec![StashMsg::Accepted])
	}

	/// A chunk of an offered file; the answer once the item is complete or broken.
	fn receive(&self, from: &str, item: MsgId, path: &str, offset: u64, data: &[u8]) -> Option<StashMsg> {
		let key = (from.to_string(), item);
		let mut held = lock(&self.held);
		// Written synchronously so a slow disk slows the link instead of filling memory.
		let r = held.get_mut(&key)?.inc.blob(path, offset, data);
		if let Ok(None) = r {
			return None;
		}
		let h = held.remove(&key)?;
		drop(held);
		Some(match r {
			Ok(Some(true)) => self.finish(from, item, h),
			Ok(_) => {
				let _ = fs::remove_dir_all(&h.partial);
				StashMsg::Stored { ok: false, files: 0 }
			}
			Err(e) => {
				let _ = fs::remove_dir_all(&h.partial);
				StashMsg::Error {
					reason: format!("{e:#}"),
				}
			}
		})
	}

	/// Every hash matched: write `meta.json` (not for drops), move the item into place durably, answer `Stored`.
	fn finish(&self, from: &str, item: MsgId, h: Held) -> StashMsg {
		let files = h.inc.files.len() as u64;
		let commit_drop = || -> Result<()> {
			let dst = self.received_dir(from, item);
			fs::rename(&h.partial, &dst)?;
			os::sync_dir(&self.paths.received().join(from))?;
			let mut drops = lock(&self.drops);
			drops.insert((from.to_string(), item), (h.group.clone(), charged(&h.inc.files)));
			// Counted in memory at once; on disk for the next start.
			if let Err(e) = save_drops(&self.paths.received(), &drops) {
				tracing::warn!("cannot record a drop's size: {e:#}");
			}
			drop(drops);
			lock(&self.arrived).push((from.to_string(), item, dst));
			Ok(())
		};
		let commit = || -> Result<()> {
			if h.drop {
				return commit_drop();
			}
			let entry = StashEntry {
				id: item.to_string(),
				name: h.name.clone(),
				holder: self.cfg().name.clone(),
				size: h.inc.total,
				files: h.inc.files.len() as u64,
				created_ms: now_ms(),
				state: "stored".into(),
				..Default::default()
			};
			let mut f = fs::File::create(h.partial.join("meta.json"))?;
			f.write_all(&serde_json::to_vec(&Record {
				entry,
				files: h.inc.files.clone(),
				group: h.group.clone(),
				rules: None,
			})?)?;
			f.sync_all()?;
			// Windows renames no folder with a file open inside.
			drop(f);
			fs::rename(&h.partial, self.item_dir(from, item))?;
			os::sync_dir(&self.dir.join(from))?;
			Ok(())
		};
		match commit() {
			Ok(()) => StashMsg::Stored { ok: true, files },
			Err(e) => {
				let _ = fs::remove_dir_all(&h.partial);
				StashMsg::Error {
					reason: format!("storing: {e:#}"),
				}
			}
		}
	}

	fn delete(&self, from: &str, item: MsgId) -> StashMsg {
		self.drop_offer(from, item);
		match fs::remove_dir_all(self.item_dir(from, item)) {
			Ok(()) => StashMsg::Deleted,
			Err(e) if e.kind() == std::io::ErrorKind::NotFound => StashMsg::Deleted,
			Err(e) => StashMsg::Error {
				reason: format!("deleting: {e}"),
			},
		}
	}

	fn drop_offer(&self, from: &str, item: MsgId) {
		let key = (from.to_string(), item);
		lock(&self.lists).remove(&key);
		if let Some(h) = lock(&self.held).remove(&key) {
			let _ = fs::remove_dir_all(&h.partial);
		}
	}

	fn expire_before(&self, cutoff: SystemTime) {
		for origin in fs::read_dir(self.paths.received()).into_iter().flatten().flatten() {
			for d in fs::read_dir(origin.path()).into_iter().flatten().flatten() {
				let old = fs::symlink_metadata(d.path())
					.and_then(|m| m.modified())
					.is_ok_and(|t| t < cutoff);
				// Unfinished drops (`.partial-*`) belong to the offer sweep, not to expiry.
				if old && !d.file_name().to_string_lossy().starts_with('.') {
					let _ = fs::remove_dir_all(d.path());
				}
			}
		}
	}

	fn item_dir(&self, origin: &str, item: MsgId) -> PathBuf {
		self.dir.join(origin).join(item.to_string())
	}

	/// Whether a drop of `files` from `from` fits: what this node keeps from `from` and, for a group's node, from the
	/// whole group (counted by the group each drop arrived for, offers still arriving included) stays within
	/// `limits.files_mb_per_node` and the group's `files_total_mb`, each entry [`charged`] at least a block, and within
	/// [`MAX_KEPT_DROPS`] drops.
	fn drop_room(
		&self,
		from: &str,
		group: Option<&GroupConfig>,
		held: &HashMap<(String, MsgId), Held>,
		files: &[FileEntry],
	) -> Result<()> {
		let node_mb = self.cfg().limits.files_mb_per_node;
		let total = charged(files);
		let mut drops = lock(&self.drops);
		drops.retain(|(o, i), _| self.received_dir(o, *i).is_dir());
		let arriving = held.iter().filter(|(_, h)| h.drop);
		let from_node: Vec<u64> = drops
			.iter()
			.filter(|((o, _), _)| o == from)
			.map(|(_, (_, b))| *b)
			.chain(
				arriving
					.clone()
					.filter(|((o, _), _)| o == from)
					.map(|(_, h)| charged(&h.inc.files)),
			)
			.collect();
		if from_node.len() >= MAX_KEPT_DROPS {
			bail!(
				"no room: {} keeps at most {MAX_KEPT_DROPS} drops from one node until older ones expire",
				self.cfg().name
			)
		}
		if from_node.into_iter().fold(total, u64::saturating_add) > node_mb.saturating_mul(MB) {
			bail!(
				"no room: {} keeps at most {node_mb} MB of files from one node (limits.files_mb_per_node)",
				self.cfg().name
			)
		}
		let Some(g) = group else { return Ok(()) };
		let group_mb = match g.files_total_mb {
			0 => node_mb,
			n => n.min(node_mb),
		};
		let mine = |x: &Option<String>| x.as_deref() == Some(g.name.as_str());
		let from_group: Vec<u64> = drops
			.values()
			.filter(|(x, _)| mine(x))
			.map(|(_, b)| *b)
			.chain(
				arriving
					.filter(|(_, h)| mine(&h.group))
					.map(|(_, h)| charged(&h.inc.files)),
			)
			.collect();
		if from_group.len() >= MAX_KEPT_DROPS {
			bail!(
				"no room: {} keeps at most {MAX_KEPT_DROPS} drops from group {} until older ones expire",
				self.cfg().name,
				g.name
			)
		}
		if from_group.into_iter().fold(total, u64::saturating_add) > group_mb.saturating_mul(MB) {
			bail!(
				"no room: {} keeps at most {group_mb} MB of files from group {} (its files_total_mb)",
				self.cfg().name,
				g.name
			)
		}
		Ok(())
	}

	/// Bytes in the held items whose record passes `keep`, read from disk because sc-jobs adds kept results here too.
	fn held_bytes(&self, keep: impl Fn(&Record) -> bool) -> u64 {
		let mut sum = 0u64;
		for origin in fs::read_dir(&self.dir).into_iter().flatten().flatten() {
			for item in fs::read_dir(origin.path()).into_iter().flatten().flatten() {
				if let Ok(b) = fs::read(item.path().join("meta.json"))
					&& let Ok(r) = serde_json::from_slice::<Record>(&b)
					&& keep(&r)
				{
					sum = r
						.files
						.iter()
						.filter(|f| is_data(f))
						.fold(sum, |s, f| s.saturating_add(f.size));
				}
			}
		}
		sum
	}
}

/// The drops recorded in `<received>/.drops`, one `ORIGIN ITEM BYTES [GROUP]` line each; bad lines are skipped.
fn load_drops(received: &Path) -> Drops {
	let text = fs::read_to_string(received.join(".drops")).unwrap_or_default();
	text.lines()
		.filter_map(|l| {
			let mut w = l.split(' ');
			let origin = w.next().filter(|o| sc_config::is_name(o))?;
			let item = w.next()?.parse::<MsgId>().ok()?;
			let bytes = w.next()?.parse::<u64>().ok()?;
			let group = w.next().filter(|g| sc_config::is_name(g)).map(String::from);
			Some(((origin.to_string(), item), (group, bytes)))
		})
		.collect()
}

fn save_drops(received: &Path, drops: &Drops) -> Result<()> {
	let text: String = drops
		.iter()
		.map(|((o, i), (g, b))| format!("{o} {i} {b} {}\n", g.as_deref().unwrap_or_default()))
		.collect();
	let tmp = received.join(".drops.tmp");
	let mut f = os::private_file(fs::OpenOptions::new().write(true).create(true).truncate(true)).open(&tmp)?;
	f.write_all(text.as_bytes())?;
	f.sync_all()?;
	drop(f);
	fs::rename(&tmp, received.join(".drops"))?;
	Ok(())
}

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
	m.lock().unwrap_or_else(|e| e.into_inner())
}

/// A registered waiter; dropping it unregisters.
struct Wait<'a> {
	waiters: &'a Mutex<HashMap<MsgId, Waiter>>,
	item: MsgId,
	rx: mpsc::UnboundedReceiver<Note>,
}

impl Wait<'_> {
	async fn next(&mut self) -> Result<Note> {
		match tokio::time::timeout(IDLE, self.rx.recv()).await {
			Ok(Some(n)) => Ok(n),
			Ok(None) => bail!("stash stopped"),
			Err(_) => bail!("no answer from the holder for {} s", IDLE.as_secs()),
		}
	}
}

impl Drop for Wait<'_> {
	fn drop(&mut self) {
		lock(self.waiters).remove(&self.item);
	}
}

/// Frames to one node about one item.
struct Out {
	tx: FrameTx,
	seq: Arc<AtomicU32>,
	to: String,
	item: MsgId,
}

impl Out {
	async fn send(&self, msg: StashMsg) -> Result<()> {
		let seq = self.seq.fetch_add(1, Ordering::Relaxed);
		let frame = StashFrame {
			item: self.item,
			seq,
			msg,
		};
		self.tx
			.send((self.to.clone(), frame))
			.await
			.map_err(|_| anyhow!("the daemon is shutting down"))
	}
}

/// What an answer to the blobs means: `Ok(true)` stored and verified (all `want` entries, when given), `Ok(false)`
/// not yet.
fn outcome(holder: &str, n: Note, want: Option<u64>) -> Result<bool> {
	match n {
		Note::Msg(StashMsg::Stored { ok: true, files }) => match want {
			Some(w) if w != files => bail!("{holder} stored {files} of {w} entries; nothing local was deleted"),
			_ => Ok(true),
		},
		Note::Msg(StashMsg::Stored { ok: false, .. }) => {
			bail!("{holder} found a file that does not match its hash; nothing local was deleted")
		}
		Note::Msg(StashMsg::Error { reason }) | Note::Failed(reason) => bail!("{holder}: {reason}"),
		_ => Ok(false),
	}
}

fn fetch_failed(holder: &str, n: Note) -> Result<()> {
	match n {
		Note::Msg(StashMsg::Error { reason }) | Note::Failed(reason) => bail!("fetching from {holder}: {reason}"),
		_ => Ok(()),
	}
}

/// A frame has to fit in one mesh frame, with room for the envelope around it.
fn fits(item: MsgId, msg: &StashMsg) -> Result<()> {
	let n = sc_proto::codec::to_cbor(&StashFrame {
		item,
		seq: 0,
		msg: msg.clone(),
	})?
	.len();
	if n > FRAME_ROOM {
		bail!("a frame of {n} bytes is over the limit")
	}
	Ok(())
}

/// `head(files, 0)` when the whole list fits one frame; else `head` with the first part and the number of
/// `FilesPart`s that follow it, then those.
fn list_frames(
	item: MsgId,
	files: &[FileEntry],
	head: impl Fn(Vec<FileEntry>, u32) -> StashMsg,
) -> Result<Vec<StashMsg>> {
	let whole = head(files.to_vec(), 0);
	if fits(item, &whole).is_ok() {
		return Ok(vec![whole]);
	}
	let mut parts = split_list(files.to_vec()).into_iter();
	let first = parts.next().unwrap_or_default();
	let more = parts.len();
	if more > MAX_LIST_PARTS as usize {
		bail!(
			"{} files are too many for one item: stash fewer at once, or an archive",
			files.len()
		)
	}
	let first = head(first, more as u32);
	fits(item, &first)?;
	Ok(std::iter::once(first)
		.chain(parts.map(|files| StashMsg::FilesPart { files }))
		.collect())
}

/// A regular file (not a folder entry, not a link).
fn is_data(f: &FileEntry) -> bool {
	f.link.is_none() && !f.path.ends_with('/')
}

/// What a drop of `files` costs on disk at least: each entry, and the drop's folder, a whole number of [`BLOCK`]s.
fn charged(files: &[FileEntry]) -> u64 {
	let blocks = |f: &FileEntry| if is_data(f) { f.size.div_ceil(BLOCK).max(1) } else { 1 };
	files
		.iter()
		.map(|f| blocks(f).saturating_mul(BLOCK))
		.fold(BLOCK, u64::saturating_add)
}

impl Fetch {
	/// A piece of the holder's file list: `Some(n)` from `Files` (`n` parts follow), `None` from a `FilesPart`.
	/// With the whole list, start receiving: `(list, every file is here already)`.
	fn part(&mut self, files: Vec<FileEntry>, follow: Option<u32>) -> Result<Option<(Vec<FileEntry>, bool)>> {
		let (list, left) = match (follow, self.list.take()) {
			(Some(n), _) if n > MAX_LIST_PARTS => bail!("{n} parts are too many for one file list"),
			(Some(n), _) => (files, n),
			(None, Some((mut l, n))) => {
				l.extend(files);
				(l, n - 1)
			}
			(None, None) => bail!("a file list part out of turn"),
		};
		if left > 0 {
			self.list = Some((list, left));
			return Ok(None);
		}
		let done = self.start(list.clone())?;
		Ok(Some((list, done)))
	}

	fn start(&mut self, files: Vec<FileEntry>) -> Result<bool> {
		if let Some((count, size)) = self.most {
			let total = files
				.iter()
				.filter(|f| is_data(f))
				.map(|f| f.size)
				.fold(0u64, u64::saturating_add);
			if files.len() as u64 > count || total > size {
				bail!(
					"the holder now lists {} entries and {total} bytes, more than the {count} and {size} it kept",
					files.len()
				)
			}
		}
		if let Some(e) = &self.expect {
			let sorted = |v: &[FileEntry]| {
				let mut v = v.to_vec();
				v.sort_by(|a, b| a.path.cmp(&b.path));
				v
			};
			if sorted(e) != sorted(&files) {
				bail!("the holder's file list differs from this node's record")
			}
		}
		let inc = Incoming::new(self.dir.clone(), files)?;
		let done = inc.left == 0;
		self.inc = Some(inc);
		Ok(done)
	}

	fn blob(&mut self, path: &str, offset: u64, data: &[u8]) -> Result<Option<bool>> {
		let r = self
			.inc
			.as_mut()
			.ok_or_else(|| anyhow!("data before the file list"))?
			.blob(path, offset, data);
		if !matches!(r, Ok(None | Some(true))) {
			self.inc = None;
		}
		r
	}
}

/// Files arriving into a fresh folder, hashed as they come.
struct Incoming {
	root: PathBuf,
	files: Vec<FileEntry>,
	recv: HashMap<String, Recv>,
	total: u64,
	left: u64,
	last: Instant,
}

struct Recv {
	size: u64,
	hash: Vec<u8>,
	done: u64,
	sha: Sha256,
}

impl Incoming {
	/// Check `files` and lay them out under `root`: folders, then empty files, then symlinks, so no file is ever
	/// written through a link.
	fn new(root: PathBuf, files: Vec<FileEntry>) -> Result<Self> {
		check_list(&files)?;
		// Private from the start: what other nodes send is nobody else's business on this machine.
		let mut mkdir = fs::DirBuilder::new();
		os::private_dirs(mkdir.recursive(true));
		mkdir.create(&root)?;
		for f in &files {
			if let Some(d) = f
				.path
				.strip_suffix('/')
				.or_else(|| f.path.rsplit_once('/').map(|(d, _)| d))
			{
				mkdir.create(root.join(d))?;
			}
		}
		let mut recv = HashMap::new();
		for f in files.iter().filter(|f| is_data(f)) {
			os::private_file(fs::OpenOptions::new().write(true).create_new(true)).open(root.join(&f.path))?;
			if f.size == 0 && Sha256::digest(b"").as_slice() != f.hash.as_slice() {
				bail!("{} does not match its hash", f.path)
			}
			recv.insert(
				f.path.clone(),
				Recv {
					size: f.size,
					hash: f.hash.clone(),
					done: 0,
					sha: Sha256::new(),
				},
			);
		}
		for f in &files {
			if let Some(t) = &f.link {
				os::symlink(t, &root.join(&f.path))?;
			}
		}
		let total = files.iter().filter(|f| is_data(f)).map(|f| f.size).sum();
		Ok(Self {
			root,
			files,
			recv,
			total,
			left: total,
			last: Instant::now(),
		})
	}

	/// Append a chunk. `Some(true)` once every file arrived intact, `Some(false)` at the first hash mismatch.
	fn blob(&mut self, path: &str, offset: u64, data: &[u8]) -> Result<Option<bool>> {
		self.last = Instant::now();
		let r = self
			.recv
			.get_mut(path)
			.ok_or_else(|| anyhow!("{path} is not part of the item"))?;
		let n = data.len() as u64;
		if data.len() > BLOB_CHUNK || offset != r.done || n > r.size - r.done {
			bail!("unexpected chunk of {path} at {offset}")
		}
		if n == 0 {
			return Ok(None);
		}
		let mut f = os::refuse_link(os::no_follow(fs::OpenOptions::new().append(true)).open(self.root.join(path))?)?;
		f.write_all(data)?;
		r.sha.update(data);
		r.done += n;
		self.left -= n;
		if r.done == r.size {
			f.sync_all()?;
			if std::mem::take(&mut r.sha).finalize().as_slice() != r.hash.as_slice() {
				return Ok(Some(false));
			}
		}
		Ok((self.left == 0).then_some(true))
	}
}

/// Refuse anything unsafe in a file list from the network: absolute paths, `..`, duplicates, entries inside a file
/// or link, symlinks that may point outside the item, data without a SHA-256, sizes that overflow.
fn check_list(files: &[FileEntry]) -> Result<()> {
	let mut seen = HashSet::new();
	let mut leaves = HashSet::new();
	for f in files {
		let rel = f.path.strip_suffix('/').unwrap_or(&f.path);
		check_rel(rel)?;
		if !seen.insert(rel) {
			bail!("{rel} is listed twice")
		}
		match (&f.link, f.path.ends_with('/')) {
			(Some(_), true) => bail!("{rel} is both a folder and a link"),
			(Some(_), false) if !os::SYMLINKS => bail!("{rel} is a symlink, which this node cannot hold"),
			(None, true) => continue,
			(Some(t), false) => check_link(rel, t)?,
			(None, false) if f.hash.len() != 32 => bail!("{rel} has no SHA-256"),
			(None, false) => {}
		}
		leaves.insert(rel);
	}
	for rel in &seen {
		if rel.match_indices('/').any(|(i, _)| leaves.contains(&rel[..i])) {
			bail!("{rel} is inside a file or link")
		}
	}
	files
		.iter()
		.filter(|f| is_data(f))
		.try_fold(0u64, |a, f| a.checked_add(f.size))
		.context("sizes overflow")?;
	Ok(())
}

fn check_rel(rel: &str) -> Result<()> {
	if rel.contains('\0')
		|| rel
			.split('/')
			.any(|c| c.is_empty() || c == "." || c == ".." || !os::safe_part(c))
	{
		bail!("unsafe path {rel:?}")
	}
	Ok(())
}

/// A link target must be relative, climb only at its start (so no other link can redirect a `..`), and never
/// climb above the item.
fn check_link(rel: &str, target: &str) -> Result<()> {
	if target.is_empty() || target.starts_with('/') || target.contains('\0') {
		bail!("symlink {rel} -> {target} is absolute or empty")
	}
	let (mut up, mut named) = (rel.matches('/').count(), false);
	for c in target.split('/') {
		match c {
			"" | "." => {}
			".." if !named && up > 0 => up -= 1,
			".." => bail!("symlink {rel} -> {target} may point outside the item"),
			_ => named = true,
		}
	}
	Ok(())
}

/// A local file, link or empty folder being stashed, with its mtime when it was hashed.
struct Local {
	abs: PathBuf,
	entry: FileEntry,
	mtime: Option<SystemTime>,
}

/// Every file, link and empty folder under `paths` (each item path starts with the given path's name), plus every
/// folder seen, for `remove_local`.
fn walk(paths: &[String]) -> Result<(Vec<Local>, Vec<PathBuf>)> {
	let (mut out, mut dirs, mut tops) = (Vec::new(), Vec::new(), HashSet::new());
	for p in paths {
		let abs = PathBuf::from(p);
		let name = abs
			.file_name()
			.and_then(|n| n.to_str())
			.filter(|_| abs.is_absolute())
			.ok_or_else(|| anyhow!("{p} is not an absolute path to a file or folder"))?;
		if !tops.insert(name.to_string()) {
			bail!("two of the paths are named {name}")
		}
		visit(&abs, name.to_string(), &mut out, &mut dirs)?;
	}
	Ok((out, dirs))
}

fn visit(abs: &Path, rel: String, out: &mut Vec<Local>, dirs: &mut Vec<PathBuf>) -> Result<()> {
	let md = fs::symlink_metadata(abs).with_context(|| format!("reading {}", abs.display()))?;
	let ft = md.file_type();
	let mut entry = FileEntry {
		path: rel,
		mode: os::mode_of(&md) & 0o7777,
		..Default::default()
	};
	if !os::SYMLINKS && os::is_link(&md) {
		tracing::warn!("skipping {}: links are not stashed from this OS", abs.display());
		return Ok(());
	}
	if ft.is_symlink() {
		let t = fs::read_link(abs)?
			.into_os_string()
			.into_string()
			.map_err(|_| anyhow!("{} is not UTF-8", abs.display()))?;
		check_link(&entry.path, &t).with_context(|| format!("{} cannot be stashed", abs.display()))?;
		entry.hash = vec![0; 32];
		entry.link = Some(t);
	} else if ft.is_dir() {
		dirs.push(abs.to_path_buf());
		let mut kids = fs::read_dir(abs)?
			.map(|e| e.map(|e| e.file_name()))
			.collect::<std::io::Result<Vec<_>>>()?;
		kids.sort();
		if kids.is_empty() {
			entry.path.push('/');
			out.push(Local {
				abs: abs.to_path_buf(),
				entry,
				mtime: None,
			});
			return Ok(());
		}
		for k in kids {
			let k = k
				.into_string()
				.map_err(|k| anyhow!("{} is not UTF-8", abs.join(k).display()))?;
			visit(&abs.join(&k), format!("{}/{k}", entry.path), out, dirs)?;
		}
		return Ok(());
	} else if ft.is_file() {
		entry.size = md.len();
		entry.hash = hash_file(abs)?;
	} else {
		tracing::warn!("skipping {}: not a file, folder or symlink", abs.display());
		return Ok(());
	}
	out.push(Local {
		abs: abs.to_path_buf(),
		entry,
		mtime: md.modified().ok(),
	});
	Ok(())
}

/// Name for people: the first path's last component, and how many more.
fn item_name(paths: &[String]) -> String {
	let first = paths
		.first()
		.and_then(|p| Path::new(p).file_name())
		.map(|n| n.to_string_lossy().into_owned());
	let first = first.unwrap_or_default();
	if paths.len() > 1 {
		format!("{first} and {} more", paths.len() - 1)
	} else {
		first
	}
}

/// One reference per top-level path of a drop, in the order given.
fn attachment_refs(drop: MsgId, files: &[FileEntry]) -> Vec<AttachmentRef> {
	let top = |f: &FileEntry| {
		f.path
			.trim_end_matches('/')
			.split('/')
			.next()
			.unwrap_or_default()
			.to_string()
	};
	let mut names: Vec<String> = Vec::new();
	for f in files {
		let t = top(f);
		if !names.contains(&t) {
			names.push(t);
		}
	}
	names
		.into_iter()
		.map(|name| {
			let mut inside: Vec<&FileEntry> = files.iter().filter(|f| top(f) == name).collect();
			let (size, hash) = match inside.as_slice() {
				[f] if f.path == name => (f.size, f.hash.clone()),
				_ => {
					inside.sort_by(|a, b| a.path.cmp(&b.path));
					let mut h = Sha256::new();
					for f in &inside {
						h.update(f.path.as_bytes());
						h.update([0]);
						h.update(f.link.as_ref().map_or(&f.hash[..], |t| t.as_bytes()));
						h.update([0]);
						h.update(f.size.to_be_bytes());
						h.update(b"\n");
					}
					(
						inside.iter().filter(|f| is_data(f)).map(|f| f.size).sum(),
						h.finalize().to_vec(),
					)
				}
			};
			AttachmentRef {
				drop: Some(drop),
				name,
				size,
				hash,
			}
		})
		.collect()
}

fn hash_file(p: &Path) -> Result<Vec<u8>> {
	let mut h = Sha256::new();
	std::io::copy(
		&mut fs::File::open(p).with_context(|| format!("reading {}", p.display()))?,
		&mut h,
	)?;
	Ok(h.finalize().to_vec())
}

/// Delete what was stashed: files and links first, then folders left empty. Anything that changed since it was
/// hashed stays. Returns the bytes freed.
fn remove_local_copy(locals: &[Local], dirs: &[PathBuf]) -> u64 {
	let mut freed = 0;
	for l in locals.iter().filter(|l| !l.entry.path.ends_with('/')) {
		let Ok(md) = fs::symlink_metadata(&l.abs) else { continue };
		let unchanged = match &l.entry.link {
			Some(t) => md.file_type().is_symlink() && fs::read_link(&l.abs).is_ok_and(|c| c.as_os_str() == t.as_str()),
			None => md.is_file() && md.len() == l.entry.size && md.modified().ok() == l.mtime,
		};
		if !unchanged {
			tracing::warn!("{} changed while it was being stashed; kept", l.abs.display());
		} else if fs::remove_file(&l.abs).is_ok() {
			freed += l.entry.size;
		}
	}
	let mut dirs = dirs.to_vec();
	dirs.sort_by_key(|d| std::cmp::Reverse(d.components().count()));
	for d in dirs {
		let _ = fs::remove_dir(&d);
	}
	freed
}

/// Send the first `size` bytes of `abs` as `Blob`s of `path`; `tick` hears each chunk's length.
async fn send_file(out: &Out, abs: &Path, path: &str, size: u64, mut tick: impl FnMut(u64)) -> Result<()> {
	use tokio::io::AsyncReadExt;
	let file = tokio::fs::File::from_std(os::open_nofollow(abs).with_context(|| format!("opening {}", abs.display()))?);
	let mut file = file.take(size);
	let mut offset = 0;
	loop {
		let mut data = Vec::with_capacity(BLOB_CHUNK);
		(&mut file).take(BLOB_CHUNK as u64).read_to_end(&mut data).await?;
		if data.is_empty() {
			break;
		}
		let n = data.len() as u64;
		out.send(StashMsg::Blob {
			path: path.into(),
			offset,
			data,
			last: offset + n == size,
		})
		.await?;
		offset += n;
		tick(n);
	}
	if offset != size {
		bail!("{} changed while it was being sent", abs.display())
	}
	Ok(())
}

/// Holder: stream a held item back to its origin.
async fn send_item(out: &Out, dir: &Path) -> Result<()> {
	let meta = tokio::fs::read(dir.join("meta.json"))
		.await
		.map_err(|_| anyhow!("no such item here"))?;
	let files = serde_json::from_slice::<Record>(&meta)?.files;
	check_list(&files)?;
	for m in list_frames(out.item, &files, |files, parts| StashMsg::Files { files, parts })? {
		out.send(m).await?;
	}
	for f in files.iter().filter(|f| is_data(f) && f.size > 0) {
		let p = dir.join("files").join(&f.path);
		if !tokio::fs::symlink_metadata(&p).await?.is_file() {
			bail!("{} is not a regular file", f.path)
		}
		send_file(out, &p, &f.path, f.size, |_| {}).await?;
	}
	Ok(())
}

/// Removes a temporary folder when dropped.
struct TempDir(PathBuf);

impl Drop for TempDir {
	fn drop(&mut self) {
		let _ = fs::remove_dir_all(&self.0);
	}
}

/// Where an item path goes: under `to`; else inside the folder a kept job result came from; else beside the
/// source it came from (or inside a single source, for kept items recorded before `kept` existed).
fn dest_root(entry: &StashEntry, to: Option<&Path>, rel: &str) -> Result<PathBuf> {
	let top = rel.split('/').next().unwrap_or_default();
	let root = match to {
		Some(t) => t.to_path_buf(),
		None if entry.kept => PathBuf::from(entry.source.first().context("a kept item without its job's folder")?),
		None => match entry
			.source
			.iter()
			.map(Path::new)
			.find(|s| s.file_name().is_some_and(|n| n == top))
		{
			Some(s) => s.parent().unwrap_or(s).to_path_buf(),
			None if entry.source.len() == 1 => PathBuf::from(&entry.source[0]),
			None => bail!("no source folder for {rel}: give a destination"),
		},
	};
	if !root.is_absolute() {
		bail!("destination {} is not absolute", root.display())
	}
	Ok(root)
}

/// Create the folders of `rel` under `root`, refusing to pass through a symlink or a file.
fn make_dirs(root: &Path, rel: &str) -> Result<PathBuf> {
	fs::create_dir_all(root).with_context(|| format!("creating {}", root.display()))?;
	let mut p = root.to_path_buf();
	for c in rel.split('/').filter(|c| !c.is_empty()) {
		p.push(c);
		match fs::symlink_metadata(&p) {
			Ok(m) if m.is_dir() => {}
			Ok(_) => bail!("{} is in the way (a file or symlink)", p.display()),
			Err(e) if e.kind() == std::io::ErrorKind::NotFound => fs::create_dir(&p)?,
			Err(e) => return Err(e.into()),
		}
	}
	Ok(p)
}

/// Whether `a` and `b` are the same folder or one holds the other.
fn overlap(a: &Path, b: &Path) -> bool {
	let real = |p: &Path| fs::canonicalize(p).unwrap_or_else(|_| p.to_path_buf());
	let (a, b) = (real(a), real(b));
	a.starts_with(&b) || b.starts_with(&a)
}

/// The files of a kept job result that may land under `root`, by [`KeptRules::check`]: the job's own artefact rules
/// when `own` (`root` is the job's folder, inside it or above it), else no hidden path and no new executable bit
/// unless `outputs` asked for it. Returns them and a line for each one left out (at most [`LEFT_OUT_LINES`]).
fn vet_kept(
	files: Vec<FileEntry>,
	rules: &KeptRules,
	root: &Path,
	own: bool,
	as_sent: bool,
) -> Result<(Vec<FileEntry>, Vec<String>)> {
	let globs = rules.globs()?;
	let (mut keep, mut left, mut more, mut lost) = (Vec::new(), Vec::new(), 0, 0);
	for f in files {
		match rules.check(&globs, root, &f, own) {
			Ok(k) => {
				lost += usize::from(f.mode & 0o111 & !k.mode != 0);
				keep.push(k)
			}
			Err(_) if left.len() == LEFT_OUT_LINES => more += 1,
			Err(why) => left.push(format!("left out {}: {why}", f.path.escape_debug())),
		}
	}
	if more > 0 {
		left.push(format!("left out {more} more files"));
	}
	if !own && lost > 0 {
		left.push(format!(
			"{lost} files came without the executable bits they were sent with"
		));
	}
	if !own && !as_sent && !left.is_empty() {
		left.push("--as-sent takes every file as it was sent, hidden paths and executable bits included".into());
	}
	Ok((keep, left))
}

/// Move verified files from `tmp` into place. A different file in the way is never overwritten: the fetched copy
/// goes beside it as `NAME.from-stash`, and those paths are returned.
fn place_all(
	tmp: &Path,
	files: &[FileEntry],
	entry: &StashEntry,
	to: Option<&Path>,
	sync: bool,
) -> Result<Vec<String>> {
	let (mut side, mut touched) = (Vec::new(), BTreeSet::new());
	let mut order: Vec<&FileEntry> = files.iter().collect();
	// Links last, so nothing is placed through a link this item creates.
	order.sort_by_key(|f| f.link.is_some());
	for f in order {
		let rel = f.path.trim_end_matches('/');
		let root = dest_root(entry, to, rel)?;
		if f.path.ends_with('/') {
			set_mode(&make_dirs(&root, rel)?, f.mode)?;
			continue;
		}
		let (parent, name) = rel.rsplit_once('/').unwrap_or(("", rel));
		let dir = make_dirs(&root, parent)?;
		let src = tmp.join(rel);
		if f.link.is_none() {
			set_mode(&src, f.mode)?;
		}
		let mut dst = dir.join(name);
		match fs::symlink_metadata(&dst) {
			Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
			Err(e) => return Err(e.into()),
			Ok(_) if same(&dst, f) => continue,
			Ok(_) => {
				dst = beside(&dst)?;
				side.push(dst.display().to_string());
			}
		}
		fs::rename(&src, &dst).with_context(|| format!("moving into {}", dst.display()))?;
		touched.insert(dir);
	}
	if sync {
		for d in touched {
			os::sync_dir(&d)?;
		}
	}
	Ok(side)
}

/// The file or link at `p` already is what `f` describes.
fn same(p: &Path, f: &FileEntry) -> bool {
	match &f.link {
		Some(t) => fs::read_link(p).is_ok_and(|c| c.as_os_str() == t.as_str()),
		None => {
			fs::symlink_metadata(p).is_ok_and(|m| m.is_file() && m.len() == f.size)
				&& hash_file(p).is_ok_and(|h| h == f.hash)
		}
	}
}

/// `NAME.from-stash`, or `NAME.from-stash-N` when that exists too.
fn beside(p: &Path) -> Result<PathBuf> {
	(1..1000)
		.map(|i| {
			let mut s = p.as_os_str().to_owned();
			s.push(if i == 1 {
				".from-stash".to_string()
			} else {
				format!(".from-stash-{i}")
			});
			PathBuf::from(s)
		})
		.find(|c| fs::symlink_metadata(c).is_err())
		.ok_or_else(|| anyhow!("no free name beside {}", p.display()))
}

fn set_mode(p: &Path, mode: u32) -> Result<()> {
	if mode & 0o777 != 0 {
		sc_config::set_mode(p, mode & 0o777)?;
	}
	Ok(())
}

#[cfg(test)]
mod tests {
	use super::*;

	type Hook = Arc<dyn Fn(&mut StashFrame) + Send + Sync>;

	fn cfg(name: &str, max_gb: u64, min_free_gb: u64) -> Arc<Config> {
		let mut c = Config {
			name: name.into(),
			..Default::default()
		};
		c.stash.max_gb = max_gb;
		c.stash.min_free_gb = min_free_gb;
		Arc::new(c)
	}

	/// Origin `a` and holder `b`, each with its own home, wired to each other's `deliver`.
	struct Pair {
		a: Arc<Stash>,
		b: Arc<Stash>,
		home_a: tempfile::TempDir,
		home_b: tempfile::TempDir,
	}

	fn relay(mut rx: mpsc::Receiver<(String, StashFrame)>, from: &'static str, to: Arc<Stash>, hook: Option<Hook>) {
		tokio::spawn(async move {
			while let Some((dest, mut f)) = rx.recv().await {
				if dest != to.cfg().name {
					continue;
				}
				if let Some(h) = &hook {
					h(&mut f);
				}
				// What the mesh would carry: this relay has no frame limit of its own.
				assert!(
					sc_proto::codec::to_cbor(&f).unwrap().len() <= FRAME_ROOM,
					"an oversized frame"
				);
				to.deliver(from, f);
			}
		});
	}

	fn pair(holder: Arc<Config>, hook: Option<Hook>) -> Pair {
		let (home_a, home_b) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
		let (ta, ra) = mpsc::channel(16);
		let (tb, rb) = mpsc::channel(16);
		let a = Arc::new(Stash::new(cfg("a", 0, 0), Paths::from_home(home_a.path()), ta));
		let b = Arc::new(Stash::new(holder, Paths::from_home(home_b.path()), tb));
		relay(ra, "a", b.clone(), hook);
		relay(rb, "b", a.clone(), None);
		Pair { a, b, home_a, home_b }
	}

	fn node_b() -> NodeStatus {
		let mut n = NodeStatus {
			online: true,
			send: vec!["store".into()],
			..Default::default()
		};
		n.info.name = "b".into();
		n.info.stash_from = vec!["*".into()];
		n.info.stash_max_mb = 1024;
		n.info.load.disk_free_mb = 100_000;
		n
	}

	fn events() -> (mpsc::Sender<StashEvent>, mpsc::Receiver<StashEvent>) {
		mpsc::channel(256)
	}

	struct Rng(u64);

	impl Rng {
		fn next(&mut self) -> u64 {
			let mut x = self.0;
			x ^= x << 13;
			x ^= x >> 7;
			x ^= x << 17;
			self.0 = x;
			x
		}

		fn text(&mut self, n: usize) -> String {
			(0..n)
				.map(|_| char::from_u32((self.next() % 0x11_0000) as u32).unwrap_or('\u{fffd}'))
				.collect()
		}
	}

	fn no_panic<T>(f: impl FnOnce() -> T) -> T {
		std::panic::catch_unwind(std::panic::AssertUnwindSafe(f))
			.unwrap_or_else(|_| panic!("stash input handler panicked"))
	}

	fn drain(rx: &mut mpsc::Receiver<StashEvent>) -> Vec<StashEvent> {
		std::iter::from_fn(|| rx.try_recv().ok()).collect()
	}

	/// `src/data/{.hidden, a/b/c.txt (0755), link -> a/b/c.txt, empty/, big.bin}` and `src/single.txt`.
	fn tree(root: &Path) -> (PathBuf, PathBuf) {
		let data = root.join("src/data");
		fs::create_dir_all(data.join("a/b")).unwrap();
		fs::create_dir_all(data.join("empty")).unwrap();
		fs::write(data.join(".hidden"), "secret-ish").unwrap();
		fs::write(data.join("a/b/c.txt"), "nested").unwrap();
		sc_config::set_mode(&data.join("a/b/c.txt"), 0o755).unwrap();
		fs::write(
			data.join("big.bin"),
			(0..700_000u32).map(|i| (i % 251) as u8).collect::<Vec<_>>(),
		)
		.unwrap();
		if os::SYMLINKS {
			os::symlink("a/b/c.txt", &data.join("link")).unwrap();
		}
		let single = root.join("src/single.txt");
		fs::write(&single, "one").unwrap();
		(data, single)
	}

	fn s(p: &Path) -> String {
		p.display().to_string()
	}

	#[test]
	fn long_file_lists_go_in_parts() {
		let frames = |n: usize| {
			let files: Vec<FileEntry> = (0..n)
				.map(|i| FileEntry {
					path: format!("project/src/module-{i:06}/file.rs"),
					hash: vec![7; 32],
					size: 4096,
					..Default::default()
				})
				.collect();
			list_frames(MsgId::random(), &files, |files, parts| StashMsg::Files { files, parts })
		};
		assert_eq!(frames(5_000).unwrap().len(), 1, "a list that fits stays in one frame");
		let v = frames(30_000).unwrap();
		assert!(matches!(v[0], StashMsg::Files { parts, .. } if parts as usize == v.len() - 1 && parts > 1));
		assert!(v.iter().all(|m| fits(MsgId::random(), m).is_ok()));
		let back: usize = v
			.iter()
			.map(|m| match m {
				StashMsg::Files { files, .. } | StashMsg::FilesPart { files } => files.len(),
				_ => 0,
			})
			.sum();
		assert_eq!(back, 30_000);
		assert!(frames(500_000).is_err(), "over MAX_LIST_PARTS");
	}

	#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
	async fn thirty_thousand_files_go_and_come_back() {
		let p = pair(cfg("b", 1, 0), None);
		let many = p.home_a.path().join("many");
		fs::create_dir_all(&many).unwrap();
		for i in 0..30_000 {
			fs::write(
				many.join(format!("entry-{i:05}.txt")),
				if i % 1000 == 0 { "x" } else { "" },
			)
			.unwrap();
		}
		let (tx, _rx) = events();
		let e = p.a.put(vec![s(&many)], None, true, vec![node_b()], tx).await.unwrap();
		assert_eq!((e.files, e.local_removed), (30_000, true));
		assert!(!many.exists());
		let (tx, _rx) = events();
		p.a.get(&e.id, None, false, true, tx).await.unwrap();
		assert_eq!(fs::read_dir(&many).unwrap().count(), 30_000);
		assert_eq!(fs::read_to_string(many.join("entry-29000.txt")).unwrap(), "x");
		assert!(p.a.list().is_empty());
	}

	#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
	async fn put_get_round_trip_with_remove_local() {
		let p = pair(cfg("b", 1, 0), None);
		let (data, single) = tree(p.home_a.path());
		let (tx, mut rx) = events();
		let e =
			p.a.put(vec![s(&data), s(&single)], None, true, vec![node_b()], tx)
				.await
				.unwrap();
		assert_eq!(
			(e.holder.as_str(), e.state.as_str(), e.local_removed),
			("b", "stored", true)
		);
		let ev = drain(&mut rx);
		assert!(matches!(ev.first(), Some(StashEvent::Placed { node, .. }) if node == "b"));
		assert!(ev.iter().any(|e| matches!(e, StashEvent::Progress { .. })));
		assert!(matches!(ev.last(), Some(StashEvent::LocalRemoved { bytes }) if *bytes > 700_000));
		assert!(!data.exists() && !single.exists(), "local copy removed");
		assert!(
			p.home_a.path().join("src").exists(),
			"nothing outside the given paths removed"
		);

		let held = p.home_b.path().join("cache/stash/a").join(&e.id);
		assert_eq!(fs::read_to_string(held.join("files/data/a/b/c.txt")).unwrap(), "nested");
		assert!(held.join("meta.json").is_file());
		assert_eq!(p.b.used_mb(), 1);

		let (tx, mut rx) = events();
		p.a.get(&e.id[..6], None, false, true, tx).await.unwrap();
		assert!(drain(&mut rx).iter().any(|e| matches!(e, StashEvent::Fetched { .. })));
		assert_eq!(fs::read_to_string(data.join(".hidden")).unwrap(), "secret-ish");
		assert_eq!(fs::read_to_string(data.join("a/b/c.txt")).unwrap(), "nested");
		if cfg!(unix) {
			assert_eq!(
				os::mode_of(&fs::metadata(data.join("a/b/c.txt")).unwrap()) & 0o777,
				0o755
			);
			assert_eq!(fs::read_link(data.join("link")).unwrap(), Path::new("a/b/c.txt"));
		}
		assert!(data.join("empty").is_dir());
		assert_eq!(fs::read(data.join("big.bin")).unwrap().len(), 700_000);
		assert_eq!(fs::read_to_string(&single).unwrap(), "one");
		assert!(!held.exists(), "deleted on the holder after delete_remote");
		assert!(p.a.list().is_empty());
		assert_eq!(p.b.used_mb(), 0);
		let leftovers: Vec<_> = fs::read_dir(p.home_a.path().join("src"))
			.unwrap()
			.flatten()
			.map(|e| e.file_name())
			.collect();
		assert_eq!(leftovers.len(), 2, "no temp folder left: {leftovers:?}");
	}

	#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
	async fn corruption_keeps_the_local_copy() {
		let flip: Hook = Arc::new(|f: &mut StashFrame| {
			if let StashMsg::Blob { data, .. } = &mut f.msg {
				data[0] ^= 1;
			}
		});
		let p = pair(cfg("b", 1, 0), Some(flip));
		let (data, _) = tree(p.home_a.path());
		let (tx, mut rx) = events();
		let err =
			p.a.put(vec![s(&data)], Some("b".into()), true, vec![node_b()], tx)
				.await
				.unwrap_err();
		assert!(format!("{err:#}").contains("does not match its hash"), "{err:#}");
		assert!(matches!(drain(&mut rx).last(), Some(StashEvent::Failed { .. })));
		assert_eq!(fs::read_to_string(data.join("a/b/c.txt")).unwrap(), "nested");
		assert!(data.join("big.bin").exists() && (!os::SYMLINKS || data.join("link").exists()));
		assert_eq!(p.a.list()[0].state, "failed");
		let held = p.home_b.path().join("cache/stash/a");
		assert_eq!(
			fs::read_dir(&held).map(|d| d.count()).unwrap_or(0),
			0,
			"holder kept nothing"
		);
	}

	#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
	async fn only_a_granted_holder_is_asked() {
		let p = pair(cfg("b", 1, 0), None);
		let (data, _) = tree(p.home_a.path());
		let mut b = node_b();
		b.send = vec!["jobs".into(), "notify".into()];
		b.info.load.disk_free_mb = u64::MAX;
		for (on, why) in [(None, "no online node"), (Some("b".to_string()), "lacks store")] {
			let (tx, _rx) = events();
			let err =
				p.a.put(vec![s(&data)], on, true, vec![b.clone()], tx)
					.await
					.unwrap_err();
			assert!(format!("{err:#}").contains(why), "{err:#}");
			assert!(data.join("a/b/c.txt").exists());
		}
		let (tx, _rx) = events();
		let err =
			p.a.put(vec![s(&data)], Some("x".into()), true, vec![], tx)
				.await
				.unwrap_err();
		assert!(
			format!("{err:#}").contains("lacks store"),
			"an unknown node is not asked: {err:#}"
		);
		assert!(
			!Paths::from_home(p.home_b.path()).stash_dir().join("a").exists(),
			"b was offered something"
		);
	}

	#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
	async fn holder_refuses_without_room() {
		for (max_gb, min_free_gb, why) in [(0, 0, "does not hold"), (1, 1 << 40, "not enough free disk")] {
			let p = pair(cfg("b", max_gb, min_free_gb), None);
			let (data, _) = tree(p.home_a.path());
			let (tx, _rx) = events();
			let err =
				p.a.put(vec![s(&data)], Some("b".into()), true, vec![node_b()], tx)
					.await
					.unwrap_err();
			assert!(format!("{err:#}").contains(why), "{err:#}");
			assert!(data.join("a/b/c.txt").exists());
		}
	}

	/// A holder decides each offer and the age of a drop by the config in force.
	#[tokio::test]
	async fn a_reload_changes_what_is_taken() {
		let home = tempfile::tempdir().unwrap();
		let (tx, mut rx) = mpsc::channel(16);
		let b = Stash::new(cfg("b", 0, 0), Paths::from_home(home.path()), tx);
		let mut offered = async |drop| {
			let msg = StashMsg::Offer {
				name: "x".into(),
				files: vec![FileEntry {
					path: "x".into(),
					hash: vec![1; 32],
					size: 2 * MB,
					mode: 0o644,
					..Default::default()
				}],
				total: 2 * MB,
				drop,
				parts: 0,
			};
			let item = MsgId::random();
			b.deliver("a", StashFrame { item, seq: 0, msg });
			matches!(rx.recv().await.unwrap().1.msg, StashMsg::Accepted)
		};
		assert!(!offered(false).await, "it holds nothing for others");
		let mut c = (*cfg("b", 1, 0)).clone();
		b.reload(Arc::new(c.clone()));
		assert!(offered(false).await);
		c.files.max_mb = 1;
		b.reload(Arc::new(c.clone()));
		assert!(!offered(true).await, "over files.max_mb");
		(c.files.max_mb, c.limits.files_mb_per_node) = (2, 1);
		b.reload(Arc::new(c.clone()));
		assert!(!offered(true).await, "over limits.files_mb_per_node");
		c.limits.files_mb_per_node = 3;
		b.reload(Arc::new(c));
		assert!(offered(true).await);
	}

	#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
	async fn hostile_offers_are_refused() {
		let home = tempfile::tempdir().unwrap();
		let (tx, mut rx) = mpsc::channel(16);
		let b = Stash::new(cfg("b", 1, 0), Paths::from_home(home.path()), tx);
		let file = |path: &str| FileEntry {
			path: path.into(),
			hash: Sha256::digest(b"").to_vec(),
			..Default::default()
		};
		let link = |path: &str, t: &str| FileEntry {
			path: path.into(),
			link: Some(t.into()),
			..Default::default()
		};
		let bad = [
			vec![file("../evil")],
			vec![file("/abs")],
			vec![file("a/../../evil")],
			vec![file("a//b")],
			vec![file("x"), file("x")],
			#[cfg(windows)]
			vec![file("a\\..\\..\\evil")],
			#[cfg(windows)]
			vec![file("data:stream")],
			#[cfg(windows)]
			vec![file("dir/NUL.txt")],
			vec![link("l", "/etc")],
			vec![link("d/l", "../../out")],
			vec![link("l", "sub/../..")],
			vec![link("d", "real"), file("d/f")],
			vec![file("f"), file("f/g")],
			vec![FileEntry {
				path: "nohash".into(),
				..Default::default()
			}],
		];
		for (files, drop) in bad.iter().flat_map(|f| [(f.clone(), false), (f.clone(), true)]) {
			let what = format!("{files:?} (drop: {drop})");
			b.deliver(
				"a",
				StashFrame {
					item: MsgId::random(),
					seq: 0,
					msg: StashMsg::Offer {
						name: "x".into(),
						files,
						total: 0,
						drop,
						parts: 0,
					},
				},
			);
			let (to, f) = rx.recv().await.unwrap();
			assert_eq!(to, "a");
			assert!(
				matches!(f.msg, StashMsg::Rejected { .. }),
				"{what} was not refused: {:?}",
				f.msg
			);
		}
		b.deliver(
			"../a",
			StashFrame {
				item: MsgId::random(),
				seq: 0,
				msg: StashMsg::Offer {
					name: "x".into(),
					files: vec![file("ok")],
					total: 0,
					drop: false,
					parts: 0,
				},
			},
		);
		assert!(matches!(rx.recv().await.unwrap().1.msg, StashMsg::Rejected { .. }));
		// A list announced in too many parts, and more lists at once than a holder keeps in memory.
		let offer = |parts| StashFrame {
			item: MsgId::random(),
			seq: 0,
			msg: StashMsg::Offer {
				name: "x".into(),
				files: vec![file("ok")],
				total: 0,
				drop: true,
				parts,
			},
		};
		b.deliver("a", offer(MAX_LIST_PARTS + 1));
		assert!(matches!(rx.recv().await.unwrap().1.msg, StashMsg::Rejected { .. }));
		// One list at a time per node, so a node allowed only `message` cannot take every slot.
		b.deliver("a", offer(2));
		b.deliver("a", offer(2));
		assert!(
			matches!(rx.recv().await.unwrap().1.msg, StashMsg::Rejected { reason } if reason.contains("another file list from a"))
		);
		for from in ["c", "d", "e"] {
			b.deliver(from, offer(2));
		}
		b.deliver("f", offer(2));
		assert!(
			matches!(rx.recv().await.unwrap().1.msg, StashMsg::Rejected { reason } if reason.contains("other file lists"))
		);
		assert_eq!(lock(&b.lists).len(), MAX_LISTS);
		lock(&b.lists).clear();
		// A part nobody announced is ignored.
		b.deliver(
			"a",
			StashFrame {
				item: MsgId::random(),
				seq: 0,
				msg: StashMsg::FilesPart { files: vec![file("x")] },
			},
		);
		assert!(!home.path().join("evil").exists() && !home.path().join("cache/evil").exists());
		assert_eq!(
			fs::read_dir(home.path().join("cache/received/a"))
				.map(|d| d.count())
				.unwrap_or(0),
			0
		);
		assert_eq!(b.used_mb(), 0);

		// A sane empty-file offer completes at once.
		let item = MsgId::random();
		b.deliver(
			"a",
			StashFrame {
				item,
				seq: 0,
				msg: StashMsg::Offer {
					name: "x".into(),
					files: vec![file("ok")],
					total: 0,
					drop: false,
					parts: 0,
				},
			},
		);
		assert!(matches!(rx.recv().await.unwrap().1.msg, StashMsg::Accepted));
		assert!(matches!(
			rx.recv().await.unwrap().1.msg,
			StashMsg::Stored { ok: true, files: 1 }
		));
		assert!(
			home.path()
				.join("cache/stash/a")
				.join(item.to_string())
				.join("files/ok")
				.is_file()
		);
	}

	#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
	async fn get_beside_a_changed_file() {
		let p = pair(cfg("b", 1, 0), None);
		let (data, _) = tree(p.home_a.path());
		let (tx, _rx) = events();
		let e =
			p.a.put(vec![s(&data)], Some("b".into()), false, vec![node_b()], tx)
				.await
				.unwrap();
		assert!(data.join("a/b/c.txt").exists(), "kept without remove_local");
		fs::write(data.join("a/b/c.txt"), "changed").unwrap();
		let (tx, mut rx) = events();
		p.a.get(&e.id, None, false, false, tx).await.unwrap();
		assert_eq!(fs::read_to_string(data.join("a/b/c.txt")).unwrap(), "changed");
		assert_eq!(fs::read_to_string(data.join("a/b/c.txt.from-stash")).unwrap(), "nested");
		assert!(
			!data.join("big.bin.from-stash").exists(),
			"identical files are left alone"
		);
		let ev = drain(&mut rx);
		assert!(
			ev.iter()
				.any(|e| matches!(e, StashEvent::Fetched { path } if path.ends_with("c.txt.from-stash")))
		);
		assert_eq!(p.a.list().len(), 1, "record kept without delete_remote");
	}

	#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
	async fn kept_item_in_the_layout_is_fetchable_and_removable() {
		let p = pair(cfg("b", 1, 0), None);
		let item = MsgId::random();
		let dir = p.home_b.path().join("cache/stash/a").join(item.to_string());
		fs::create_dir_all(dir.join("files/out")).unwrap();
		fs::write(dir.join("files/out/result.txt"), "made remotely").unwrap();
		let entry = StashEntry {
			id: item.to_string(),
			name: "job".into(),
			holder: "b".into(),
			state: "stored".into(),
			size: 13,
			files: 1,
			..Default::default()
		};
		let files = vec![FileEntry {
			path: "out/result.txt".into(),
			hash: Sha256::digest(b"made remotely").to_vec(),
			size: 13,
			..Default::default()
		}];
		fs::write(
			dir.join("meta.json"),
			serde_json::to_vec(&Record {
				entry: entry.clone(),
				files,
				group: None,
				rules: None,
			})
			.unwrap(),
		)
		.unwrap();
		assert_eq!(p.b.used_mb(), 1);
		p.a.record(entry, KeptRules::default()).unwrap();
		let dest = p.home_a.path().join("dest");
		let (tx, _rx) = events();
		p.a.get(&item.to_string()[..8], Some(s(&dest)), false, false, tx)
			.await
			.unwrap();
		assert_eq!(
			fs::read_to_string(dest.join("out/result.txt")).unwrap(),
			"made remotely"
		);
		p.b.deliver(
			"c",
			StashFrame {
				item,
				seq: 0,
				msg: StashMsg::Delete,
			},
		);
		assert!(dir.exists(), "only the origin may delete its item");
		p.a.remove(&item.to_string()).await.unwrap();
		assert!(!dir.exists() && p.a.list().is_empty());
	}

	/// A kept job result on hostile holder `b`, for the job folder `<home_a>/project`: `(path, data, mode)`.
	fn hold_kept(p: &Pair, files: &[(&str, &[u8], u32)]) -> StashEntry {
		let item = MsgId::random();
		let dir = p.home_b.path().join("cache/stash/a").join(item.to_string());
		let list: Vec<FileEntry> = files
			.iter()
			.map(|(path, data, mode)| {
				let f = dir.join("files").join(path);
				fs::create_dir_all(f.parent().unwrap()).unwrap();
				fs::write(f, data).unwrap();
				FileEntry {
					path: (*path).into(),
					hash: Sha256::digest(data).to_vec(),
					size: data.len() as u64,
					mode: *mode,
					link: None,
				}
			})
			.collect();
		let entry = StashEntry {
			id: item.to_string(),
			name: "job".into(),
			source: vec![s(&p.home_a.path().join("project"))],
			holder: "b".into(),
			state: "stored".into(),
			size: list.iter().map(|f| f.size).sum(),
			files: list.len() as u64,
			..Default::default()
		};
		let meta = Record {
			entry: entry.clone(),
			files: list,
			rules: None,
			group: None,
		};
		fs::write(dir.join("meta.json"), serde_json::to_vec(&meta).unwrap()).unwrap();
		entry
	}

	#[cfg(unix)]
	#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
	async fn kept_results_land_only_by_the_jobs_artefact_rules() {
		let mode = |p: &Path| os::mode_of(&fs::symlink_metadata(p).unwrap()) & 0o777;
		let p = pair(cfg("b", 1, 0), None);
		let project = p.home_a.path().join("project");
		let outside = p.home_a.path().join("outside");
		for d in [project.join(".git/hooks"), outside.clone()] {
			fs::create_dir_all(d).unwrap();
		}
		fs::write(project.join("ok.txt"), "before").unwrap();
		// Returned files keep the local file's modes: none may come from the umask.
		sc_config::set_mode(&project.join("ok.txt"), 0o644).unwrap();
		fs::write(project.join("tool.sh"), "before").unwrap();
		sc_config::set_mode(&project.join("tool.sh"), 0o755).unwrap();
		os::symlink(&s(&outside), &project.join("linked")).unwrap();
		let sent: &[(&str, &[u8], u32)] = &[
			("build.rs", b"fn main() {}", 0o644),
			(".envrc", b"evil", 0o644),
			(".git/hooks/pre-commit", b"evil", 0o755),
			("linked/evil.txt", b"evil", 0o644),
			("ok.txt", b"now executable", 0o755),
			("tool.sh", b"still executable", 0o755),
			("out/report.bin", b"asked for", 0o755),
		];
		let rules = KeptRules {
			outputs: vec!["out/*".into()],
			return_changed: true,
			no_inputs: false,
		};
		let (tx, _rx) = events();
		let e = hold_kept(&p, sent);
		p.a.record(e.clone(), rules.clone()).unwrap();
		let left = p.a.get(&e.id, None, false, false, tx).await.unwrap();
		for gone in ["build.rs", ".envrc", ".git/hooks/pre-commit", "linked/evil.txt"] {
			assert!(
				left.iter().any(|l| l.starts_with(&format!("left out {gone}: "))),
				"{gone}: {left:?}"
			);
			assert!(!project.join(format!("{gone}.from-stash")).exists(), "{gone}");
		}
		assert!(!project.join("build.rs").exists() && !project.join(".envrc").exists());
		assert!(!project.join(".git/hooks/pre-commit").exists() && !outside.join("evil.txt").exists());
		assert_eq!(fs::read_to_string(project.join("ok.txt")).unwrap(), "before");
		assert_eq!(mode(&project.join("ok.txt.from-stash")), 0o644, "no new executable bit");
		assert_eq!(
			mode(&project.join("tool.sh.from-stash")),
			0o755,
			"the local file has it"
		);
		assert_eq!(mode(&project.join("out/report.bin")), 0o755, "--out asked for it");
		assert_eq!(left.len(), 4, "{left:?}");

		// `--to` a folder inside the job's folder, or one above it, is the job's folder too.
		for (to, rel) in [(project.join("sub"), "sub/"), (p.home_a.path().to_path_buf(), "")] {
			let (tx, _rx) = events();
			let left = p.a.get(&e.id, Some(s(&to)), false, false, tx).await.unwrap();
			assert!(!to.join("build.rs").exists() && !to.join(".envrc").exists(), "{rel}");
			assert!(
				left.iter().any(|l| l.starts_with("left out build.rs: ")),
				"{rel}: {left:?}"
			);
		}

		// Another folder takes new files, but still no hidden path and no new executable bit.
		let inspect = p.home_a.path().join("inspect");
		let (tx, _rx) = events();
		let left = p.a.get(&e.id, Some(s(&inspect)), false, true, tx).await.unwrap();
		assert_eq!(fs::read_to_string(inspect.join("build.rs")).unwrap(), "fn main() {}");
		assert_eq!(mode(&inspect.join("ok.txt")), 0o644);
		assert_eq!(mode(&inspect.join("out/report.bin")), 0o755);
		assert!(!inspect.join(".envrc").exists() && !inspect.join(".git").exists());
		assert!(
			left.last()
				.is_some_and(|l| l.contains("the item stays on b") && l.contains("--as-sent")),
			"a delete that would lose files left out: {left:?}"
		);
		assert!(
			left.iter()
				.any(|l| l.contains("2 files came without the executable bits")),
			"{left:?}"
		);
		assert!(
			left.iter().any(|l| l.starts_with("--as-sent takes every file")),
			"{left:?}"
		);
		assert_eq!(p.a.list().len(), 1);

		// `--as-sent` takes them as sent, but only outside the job's folder.
		for to in [None, Some(s(&project.join("sub")))] {
			let (tx, _rx) = events();
			let err = p.a.get(&e.id, to.clone(), true, false, tx).await.unwrap_err();
			assert!(err.to_string().contains("give --to DIR"), "{to:?}: {err:#}");
		}
		let raw = p.home_a.path().join("raw");
		let (tx, _rx) = events();
		let left = p.a.get(&e.id, Some(s(&raw)), true, false, tx).await.unwrap();
		assert_eq!(fs::read_to_string(raw.join(".envrc")).unwrap(), "evil");
		assert_eq!(mode(&raw.join("ok.txt")), 0o755);
		assert_eq!(mode(&raw.join("tool.sh")), 0o755);
		// The path checks still hold.
		assert!(!raw.join(".git").exists());
		assert_eq!(left.len(), 1, "{left:?}");
		assert!(left[0].starts_with("left out .git/hooks/pre-commit: "), "{left:?}");
	}

	#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
	async fn kept_records_are_never_overwritten_and_old_ones_need_another_folder() {
		let p = pair(cfg("b", 1, 0), None);
		let e = hold_kept(&p, &[("result.txt", b"r", 0o644)]);
		p.a.record(e.clone(), KeptRules::default()).unwrap();
		let again = p.a.record(
			StashEntry {
				holder: "c".into(),
				..e.clone()
			},
			KeptRules::default(),
		);
		assert!(format!("{:#}", again.unwrap_err()).contains("already in this node's stash records"));
		assert_eq!(p.a.list()[0].holder, "b", "the first record stands");
		// The same item again, as a daemon that took the job up hears of it.
		let same = StashEntry {
			created_ms: e.created_ms + 1,
			..e.clone()
		};
		p.a.record(same.clone(), KeptRules::default()).unwrap();
		assert_eq!(p.a.list().len(), 1);
		// Not with other rules.
		let looser = KeptRules {
			outputs: vec!["**".into()],
			..KeptRules::default()
		};
		assert!(p.a.record(same, looser).is_err());

		// A record from before `get` checked kept results has no rules.
		p.a.upsert(Record {
			entry: StashEntry {
				kept: true,
				..e.clone()
			},
			files: Vec::new(),
			rules: None,
			group: None,
		})
		.unwrap();
		let (tx, _rx) = events();
		let err = p.a.get(&e.id, None, false, false, tx).await.unwrap_err();
		assert!(format!("{err:#}").contains("give --to DIR"), "{err:#}");
		assert!(!p.home_a.path().join("project/result.txt").exists());
		let (tx, _rx) = events();
		let dest = p.home_a.path().join("elsewhere");
		p.a.get(&e.id, Some(s(&dest)), false, false, tx).await.unwrap();
		assert_eq!(fs::read_to_string(dest.join("result.txt")).unwrap(), "r");

		// One from before `kept` existed has neither the flag nor a file list: the same holds for it.
		p.a.upsert(Record {
			entry: StashEntry {
				kept: false,
				..e.clone()
			},
			files: Vec::new(),
			rules: None,
			group: None,
		})
		.unwrap();
		let (tx, _rx) = events();
		let err = p.a.get(&e.id, None, false, false, tx).await.unwrap_err();
		assert!(format!("{err:#}").contains("give --to DIR"), "{err:#}");
		assert!(!p.home_a.path().join("project/result.txt").exists());

		// A holder that sends more than it reported when it kept the item gets nothing written.
		let big = hold_kept(&p, &[("a.txt", b"a", 0o644), ("b.txt", b"b", 0o644)]);
		p.a.record(
			StashEntry {
				files: 1,
				..big.clone()
			},
			KeptRules::default(),
		)
		.unwrap();
		let (tx, _rx) = events();
		let dest = p.home_a.path().join("big");
		let err = p.a.get(&big.id, Some(s(&dest)), false, false, tx).await.unwrap_err();
		assert!(format!("{err:#}").contains("more than the 1 and 2 it kept"), "{err:#}");
		assert!(!dest.join("a.txt").exists() && !dest.join("b.txt").exists());
	}

	#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
	async fn item_held_by_this_node_itself() {
		let home = tempfile::tempdir().unwrap();
		let (tx, rx) = mpsc::channel(16);
		let a = Arc::new(Stash::new(cfg("a", 1, 0), Paths::from_home(home.path()), tx));
		relay(rx, "a", a.clone(), None);
		let item = MsgId::random();
		let dir = home.path().join("cache/stash/a").join(item.to_string());
		fs::create_dir_all(dir.join("files")).unwrap();
		fs::write(dir.join("files/r.txt"), "local job").unwrap();
		let entry = StashEntry {
			id: item.to_string(),
			holder: "a".into(),
			size: 9,
			files: 1,
			..Default::default()
		};
		let files = vec![FileEntry {
			path: "r.txt".into(),
			hash: Sha256::digest(b"local job").to_vec(),
			size: 9,
			..Default::default()
		}];
		fs::write(
			dir.join("meta.json"),
			serde_json::to_vec(&Record {
				entry: entry.clone(),
				files,
				group: None,
				rules: None,
			})
			.unwrap(),
		)
		.unwrap();
		a.record(entry, KeptRules::default()).unwrap();
		let dest = home.path().join("dest");
		let (etx, _erx) = events();
		a.get(&item.to_string(), Some(s(&dest)), false, true, etx)
			.await
			.unwrap();
		assert_eq!(fs::read_to_string(dest.join("r.txt")).unwrap(), "local job");
		assert!(!dir.exists() && a.list().is_empty());
	}

	#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
	async fn drop_arrives_verified_and_private_then_expires() {
		// `b` holds no stash at all: drops do not depend on it.
		let p = pair(cfg("b", 0, 0), None);
		let root = p.home_a.path();
		fs::write(root.join("notes.txt"), "read me").unwrap();
		let image: Vec<u8> = b"\x89PNG\r\n\x1a\n"
			.iter()
			.copied()
			.chain((0..400_000u32).map(|i| (i * 7 % 256) as u8))
			.collect();
		fs::write(root.join("shot.png"), &image).unwrap();
		fs::create_dir_all(root.join("docs/sub")).unwrap();
		fs::write(root.join("docs/a.md"), "# a").unwrap();
		fs::write(root.join("docs/sub/b.pdf"), "%PDF-1.7 fake").unwrap();
		let id = MsgId::random();
		let paths = ["notes.txt", "shot.png", "docs"].map(|n| s(&root.join(n))).to_vec();
		let (tx, mut rx) = events();
		let refs = p.a.drop_files("b", paths, id, tx).await.unwrap();
		let names: Vec<_> = refs.iter().map(|r| r.name.as_str()).collect();
		assert_eq!(names, ["notes.txt", "shot.png", "docs"]);
		assert!(refs.iter().all(|r| r.drop == Some(id) && r.hash.len() == 32));
		assert_eq!(refs[0].hash, Sha256::digest(b"read me").to_vec());
		assert_eq!((refs[1].size, refs[2].size), (image.len() as u64, 3 + 13));
		assert!(matches!(drain(&mut rx).last(), Some(StashEvent::Stored { .. })));

		let dir = p.b.received_dir("a", id);
		assert_eq!(p.b.take_arrived(), vec![("a".to_string(), id, dir.clone())]);
		assert!(p.b.take_arrived().is_empty());
		assert_eq!(fs::read(dir.join("shot.png")).unwrap(), image);
		assert_eq!(fs::read_to_string(dir.join("docs/sub/b.pdf")).unwrap(), "%PDF-1.7 fake");
		if cfg!(unix) {
			let mode = |p: &Path| os::mode_of(&fs::metadata(p).unwrap()) & 0o777;
			assert_eq!(
				(mode(&dir), mode(&dir.join("docs/sub")), mode(&dir.join("notes.txt"))),
				(0o700, 0o700, 0o600)
			);
		}
		assert!(
			root.join("notes.txt").exists() && root.join("docs/sub/b.pdf").exists(),
			"the local copy stays"
		);
		assert!(
			p.a.list().is_empty() && p.b.used_mb() == 0,
			"no stash record, no stash use"
		);

		let offer = |drop| StashMsg::Offer {
			name: String::new(),
			files: vec![],
			total: 0,
			drop,
			parts: 0,
		};
		assert!(!needs_store(&offer(true)) && needs_store(&offer(false)) && !needs_store(&StashMsg::Fetch));

		p.b.expire_received();
		assert!(dir.exists(), "younger than keep_days");
		p.b.expire_before(SystemTime::now() + Duration::from_secs(3600));
		assert!(!dir.exists(), "expired");
	}

	#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
	async fn oversized_drop_is_refused() {
		let mut c = Config {
			name: "b".into(),
			..Default::default()
		};
		c.files.max_mb = 1;
		c.stash.min_free_gb = 0;
		let p = pair(Arc::new(c), None);
		let big = p.home_a.path().join("big.bin");
		fs::write(&big, vec![1u8; 2 << 20]).unwrap();
		let (tx, _rx) = events();
		let err =
			p.a.drop_files("b", vec![s(&big)], MsgId::random(), tx)
				.await
				.unwrap_err();
		assert!(format!("{err:#}").contains("over the 1 MB limit"), "{err:#}");
		let received = p.home_b.path().join("cache/received/a");
		assert_eq!(fs::read_dir(received).map(|d| d.count()).unwrap_or(0), 0);
		assert!(p.b.take_arrived().is_empty() && big.exists());
	}

	#[tokio::test]
	async fn drops_are_capped_in_entries_and_count_against_free_disk() {
		let home = tempfile::tempdir().unwrap();
		let (tx, mut rx) = mpsc::channel(16);
		let mut c = Config {
			name: "b".into(),
			..Default::default()
		};
		c.files.max_files = 2;
		c.files.max_mb = 1 << 20;
		c.limits.files_mb_per_node = 1 << 20;
		let free = || os::free_disk(home.path()).unwrap();
		// Between 2 and 3 GB to spare: one 1.5 GB drop fits, a second one while the first is arriving does not.
		c.stash.min_free_gb = (free() / GB).saturating_sub(2);
		let room = free() >= 4 * GB;
		let b = Stash::new(Arc::new(c), Paths::from_home(home.path()), tx);
		let entry = |path: &str, size: u64| FileEntry {
			path: path.into(),
			hash: vec![0; 32],
			size,
			..Default::default()
		};
		let drop_of = |files: Vec<FileEntry>| StashFrame {
			item: MsgId::random(),
			seq: 0,
			msg: StashMsg::Offer {
				name: "x".into(),
				total: files.iter().map(|f| f.size).sum(),
				files,
				drop: true,
				parts: 0,
			},
		};
		b.deliver("a", drop_of(vec![entry("1", 0), entry("2", 0), entry("3", 0)]));
		let m = rx.recv().await.unwrap().1.msg;
		assert!(
			matches!(&m, StashMsg::Rejected { reason } if reason.contains("entry limit")),
			"{m:?}"
		);
		if !room {
			return eprintln!("skipped the free-disk half: under 4 GB free here");
		}
		b.deliver("a", drop_of(vec![entry("big", 3 * GB / 2)]));
		assert!(matches!(rx.recv().await.unwrap().1.msg, StashMsg::Accepted));
		b.deliver("a", drop_of(vec![entry("big", 3 * GB / 2)]));
		let m = rx.recv().await.unwrap().1.msg;
		assert!(
			matches!(&m, StashMsg::Rejected { reason } if reason.contains("free disk")),
			"{m:?}"
		);
	}

	fn team(files_max_mb: u64, stash_max_gb: u64) -> GroupConfig {
		GroupConfig {
			name: "team".into(),
			files_max_mb,
			stash_max_gb,
			..Default::default()
		}
	}

	/// Holder "b" alone (`files.max_mb` 10, `stash.max_gb` 10), with its answers collected.
	fn lone() -> (Stash, mpsc::Receiver<(String, StashFrame)>, tempfile::TempDir) {
		let home = tempfile::tempdir().unwrap();
		let (tx, rx) = mpsc::channel(16);
		let mut c = Config {
			name: "b".into(),
			..Default::default()
		};
		(c.files.max_mb, c.stash.max_gb, c.stash.min_free_gb) = (10, 10, 0);
		(Stash::new(Arc::new(c), Paths::from_home(home.path()), tx), rx, home)
	}

	/// An offer of one file of `size` bytes (empty files with their real hash).
	fn offer_of(size: u64, drop: bool) -> StashFrame {
		let hash = if size == 0 {
			Sha256::digest(b"").to_vec()
		} else {
			vec![0; 32]
		};
		let files = vec![FileEntry {
			path: "f".into(),
			hash,
			size,
			..Default::default()
		}];
		StashFrame {
			item: MsgId::random(),
			seq: 0,
			msg: StashMsg::Offer {
				name: "x".into(),
				total: size,
				files,
				drop,
				parts: 0,
			},
		}
	}

	async fn reply(rx: &mut mpsc::Receiver<(String, StashFrame)>) -> StashMsg {
		tokio::time::timeout(Duration::from_secs(10), rx.recv())
			.await
			.unwrap()
			.unwrap()
			.1
			.msg
	}

	fn rejected(m: &StashMsg, with: &[&str]) -> bool {
		matches!(m, StashMsg::Rejected { reason } if with.iter().all(|w| reason.contains(w)))
	}

	#[tokio::test]
	async fn a_groups_files_max_mb_lowers_the_drop_limit_for_its_nodes_only() {
		let (b, mut rx, _home) = lone();
		b.deliver_group("a", offer_of(2 * MB, true), Some(&team(1, 0)));
		let m = reply(&mut rx).await;
		assert!(rejected(&m, &["group team", "files_max_mb"]), "{m:?}");
		b.deliver("c", offer_of(2 * MB, true));
		let m = reply(&mut rx).await;
		assert!(
			matches!(m, StashMsg::Accepted),
			"outside the group files.max_mb decides: {m:?}"
		);
		b.deliver_group("a", offer_of(2 * MB, true), Some(&team(0, 0)));
		assert!(
			matches!(reply(&mut rx).await, StashMsg::Accepted),
			"0: the node's own limit"
		);
		b.deliver_group("a", offer_of(20 * MB, true), Some(&team(100, 0)));
		let m = reply(&mut rx).await;
		assert!(rejected(&m, &["over the 10 MB limit"]), "never raised: {m:?}");
	}

	/// Drops kept from one node stop at `limits.files_mb_per_node`, and from all of a group's nodes together at its
	/// `files_total_mb`, counted by the group each drop arrived for, arriving offers included.
	#[tokio::test]
	async fn drops_have_a_node_and_a_group_total() {
		let home = tempfile::tempdir().unwrap();
		let (tx, mut rx) = mpsc::channel(16);
		let mut c = Config {
			name: "b".into(),
			..Default::default()
		};
		(c.files.max_mb, c.stash.min_free_gb, c.limits.files_mb_per_node) = (10, 0, 15);
		let c = Arc::new(c);
		let b = Stash::new(c.clone(), Paths::from_home(home.path()), tx.clone());
		let g = GroupConfig {
			files_total_mb: 12,
			..team(0, 0)
		};
		b.deliver_group("a", offer_of(8 * MB, true), Some(&g));
		assert!(matches!(reply(&mut rx).await, StashMsg::Accepted));
		b.deliver_group("c", offer_of(8 * MB, true), Some(&g));
		let m = reply(&mut rx).await;
		assert!(rejected(&m, &["group team", "files_total_mb"]), "{m:?}");
		b.deliver("d", offer_of(8 * MB, true));
		assert!(matches!(reply(&mut rx).await, StashMsg::Accepted), "outside the group");
		b.deliver("d", offer_of(8 * MB, true));
		let m = reply(&mut rx).await;
		assert!(rejected(&m, &["files_mb_per_node"]), "{m:?}");

		// A finished drop counts for the group it arrived for, across a restart, until its folder goes.
		let b = Stash::new(c.clone(), Paths::from_home(home.path()), tx.clone());
		b.deliver_group("a", offer_of(0, true), Some(&g));
		assert!(matches!(reply(&mut rx).await, StashMsg::Accepted));
		assert!(matches!(reply(&mut rx).await, StashMsg::Stored { ok: true, .. }));
		let (key, _) = lock(&b.drops)
			.iter()
			.next()
			.map(|(k, v)| (k.clone(), v.clone()))
			.unwrap();
		lock(&b.drops).insert(key.clone(), (Some("team".into()), 10 * MB));
		save_drops(&b.paths.received(), &lock(&b.drops)).unwrap();
		let b = Stash::new(c, Paths::from_home(home.path()), tx);
		b.deliver_group("fresh", offer_of(5 * MB, true), Some(&g));
		let m = reply(&mut rx).await;
		assert!(
			rejected(&m, &["files_total_mb"]),
			"a name the group never used counts too: {m:?}"
		);
		fs::remove_dir_all(b.received_dir(&key.0, key.1)).unwrap();
		b.deliver_group("fresh", offer_of(5 * MB, true), Some(&g));
		assert!(
			matches!(reply(&mut rx).await, StashMsg::Accepted),
			"a deleted drop frees its room"
		);
	}

	/// R3. Each entry of a drop costs at least a block, and a node keeps a bounded number of drops from one node and
	/// from one group, so many small or empty files cannot dodge the totals.
	#[tokio::test]
	async fn small_drops_cost_a_block_each_and_are_counted() {
		let home = tempfile::tempdir().unwrap();
		let (tx, mut rx) = mpsc::channel(16);
		let mut c = Config {
			name: "b".into(),
			..Default::default()
		};
		(c.stash.min_free_gb, c.limits.files_mb_per_node) = (0, 1);
		let b = Stash::new(Arc::new(c), Paths::from_home(home.path()), tx);
		let mut many = offer_of(1, true);
		if let StashMsg::Offer { files, total, .. } = &mut many.msg {
			*files = (0..300)
				.map(|i| FileEntry {
					path: format!("f{i}"),
					..files[0].clone()
				})
				.collect();
			*total = 300;
		}
		b.deliver("a", many);
		let m = reply(&mut rx).await;
		assert!(rejected(&m, &["files_mb_per_node"]), "300 bytes in 300 files: {m:?}");

		let g = team(0, 0);
		for _ in 0..MAX_KEPT_DROPS {
			let item = MsgId::random();
			fs::create_dir_all(b.received_dir("a", item)).unwrap();
			lock(&b.drops).insert(("a".into(), item), (Some("team".into()), 0));
		}
		b.deliver_group("a", offer_of(0, true), Some(&g));
		let m = reply(&mut rx).await;
		assert!(rejected(&m, &["drops from one node"]), "{m:?}");
		b.deliver_group("c", offer_of(0, true), Some(&g));
		let m = reply(&mut rx).await;
		assert!(rejected(&m, &["drops from group team"]), "{m:?}");
		b.deliver("d", offer_of(0, true));
		assert!(matches!(reply(&mut rx).await, StashMsg::Accepted), "outside the group");
	}

	#[tokio::test]
	async fn a_groups_stash_max_gb_caps_what_all_its_nodes_hold_together() {
		let (b, mut rx, _home) = lone();
		let g = team(0, 1);
		b.deliver_group("a", offer_of(600 * MB, false), Some(&g));
		assert!(matches!(reply(&mut rx).await, StashMsg::Accepted));
		// Another member: what the first offer promised counts.
		b.deliver_group("c", offer_of(600 * MB, false), Some(&g));
		let m = reply(&mut rx).await;
		assert!(rejected(&m, &["group team", "stash_max_gb"]), "{m:?}");
		b.deliver("d", offer_of(600 * MB, false));
		let m = reply(&mut rx).await;
		assert!(
			matches!(m, StashMsg::Accepted),
			"outside the group stash.max_gb decides: {m:?}"
		);
		b.deliver_group("a", offer_of(600 * MB, false), Some(&team(0, 0)));
		assert!(
			matches!(reply(&mut rx).await, StashMsg::Accepted),
			"0: the node's own limit"
		);

		// Stored items count by the group they were stored for, whoever holds them.
		let (b, mut rx, _home) = lone();
		b.deliver_group("a", offer_of(0, false), Some(&g));
		assert!(matches!(reply(&mut rx).await, StashMsg::Accepted));
		assert!(matches!(reply(&mut rx).await, StashMsg::Stored { ok: true, .. }));
		let stored = fs::read_dir(b.dir.join("a")).unwrap().next().unwrap().unwrap().path();
		let r: Record = serde_json::from_slice(&fs::read(stored.join("meta.json")).unwrap()).unwrap();
		assert_eq!(r.group.as_deref(), Some("team"));
		let held = |origin: &str, group: Option<&str>, size: u64| {
			let d = b.dir.join(origin).join(MsgId::random().to_string());
			fs::create_dir_all(&d).unwrap();
			let rec = Record {
				files: vec![FileEntry {
					path: "f".into(),
					size,
					..Default::default()
				}],
				group: group.map(String::from),
				..Default::default()
			};
			fs::write(d.join("meta.json"), serde_json::to_vec(&rec).unwrap()).unwrap();
		};
		held("gone", Some("team"), 900 * MB);
		held("e", None, 5 * GB);
		b.deliver_group("fresh", offer_of(200 * MB, false), Some(&g));
		let m = reply(&mut rx).await;
		assert!(
			rejected(&m, &["stash_max_gb"]),
			"a name the group never used counts too: {m:?}"
		);
		b.deliver_group("fresh", offer_of(100 * MB, false), Some(&g));
		let m = reply(&mut rx).await;
		assert!(
			matches!(m, StashMsg::Accepted),
			"items outside the group are not counted: {m:?}"
		);
	}

	#[test]
	fn operations_are_send() {
		fn send<T: Send>(_: T) {}
		let home = tempfile::tempdir().unwrap();
		let s = Stash::new(cfg("a", 0, 0), Paths::from_home(home.path()), mpsc::channel(1).0);
		let (tx, _rx) = events();
		send(s.put(vec![], None, false, vec![], tx.clone()));
		send(s.get("x", None, false, false, tx));
		send(s.remove("x"));
		send(s.drop_files("b", vec![], MsgId::random(), events().0));
	}

	#[tokio::test]
	async fn stash_frames_and_file_lists_handle_hostile_paths() {
		let home = tempfile::tempdir().unwrap();
		let (tx, _rx) = mpsc::channel(32);
		let stash = Stash::new(cfg("a", 0, 0), Paths::from_home(home.path()), tx);
		let mut rng = Rng(0xcbbb_9d5d_c105_9ed8);
		for _ in 0..96 {
			let path_len = (rng.next() % 4200) as usize;
			let target_len = (rng.next() % 4200) as usize;
			let hash_len = (rng.next() % 64) as usize;
			let path = rng.text(path_len);
			let target = rng.text(target_len);
			let file = FileEntry {
				path: path.clone(),
				hash: rng.text(hash_len).into_bytes(),
				size: rng.next(),
				mode: rng.next() as u32,
				link: (rng.next() & 1 == 0).then_some(target.clone()),
			};
			let _ = no_panic(|| check_rel(&path));
			let _ = no_panic(|| check_link(&path, &target));
			let _ = no_panic(|| check_list(std::slice::from_ref(&file)));
			let frame = StashFrame {
				item: MsgId([rng.next() as u8; 16]),
				seq: rng.next() as u32,
				msg: StashMsg::Blob {
					path: path.clone(),
					offset: rng.next(),
					data: rng.text(64).into_bytes(),
					last: rng.next() & 1 == 0,
				},
			};
			let bytes = sc_proto::codec::to_cbor(&frame).unwrap();
			let random_len = (rng.next() % 256) as usize;
			for input in [
				rng.text(random_len).into_bytes(),
				bytes[..bytes.len() / 2].to_vec(),
				{
					let mut changed = bytes.clone();
					let at = rng.next() as usize % changed.len();
					changed[at] ^= 0x80;
					changed
				},
				[bytes.as_slice(), bytes.as_slice()].concat(),
			] {
				if let Ok(frame) = no_panic(|| sc_proto::codec::from_cbor::<StashFrame>(&input)) {
					no_panic(|| stash.deliver("peer", frame));
				}
			}
			let too_many_parts = StashFrame {
				item: MsgId([rng.next() as u8; 16]),
				seq: 0,
				msg: StashMsg::Offer {
					name: target,
					files: vec![file.clone()],
					total: u64::MAX,
					drop: false,
					parts: MAX_LIST_PARTS + 1,
				},
			};
			let bytes = sc_proto::codec::to_cbor(&too_many_parts).unwrap();
			if let Ok(frame) = no_panic(|| sc_proto::codec::from_cbor::<StashFrame>(&bytes)) {
				no_panic(|| stash.deliver("peer", frame));
			}
			for msg in [
				StashMsg::Offer {
					name: "name".into(),
					files: vec![file.clone()],
					total: 0,
					drop: false,
					parts: 0,
				},
				StashMsg::Accepted,
				StashMsg::Rejected {
					reason: "reason".into(),
				},
				StashMsg::Stored { ok: true, files: 1 },
				StashMsg::Fetch,
				StashMsg::Files {
					files: vec![file.clone()],
					parts: 0,
				},
				StashMsg::FilesPart {
					files: vec![file.clone()],
				},
				StashMsg::Delete,
				StashMsg::Deleted,
				StashMsg::Error {
					reason: "reason".into(),
				},
			] {
				let frame = StashFrame {
					item: MsgId([rng.next() as u8; 16]),
					seq: rng.next() as u32,
					msg,
				};
				let bytes = sc_proto::codec::to_cbor(&frame).unwrap();
				if let Ok(frame) = no_panic(|| sc_proto::codec::from_cbor::<StashFrame>(&bytes)) {
					no_panic(|| stash.deliver("peer", frame));
				}
			}
		}
	}
}
