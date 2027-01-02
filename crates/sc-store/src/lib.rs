//! Durable queues on disk: inbox, outbox (origin custody), seen envelope ids, job records, mesh notes.
//!
//! Append-only JSON-lines files under the state folder, rewritten by `compact`. Every method takes `&self` and is
//! safe to call from many tasks (one internal lock). A crash loses at most the line being written.

pub mod usage;

use anyhow::{Context, Result};
use sc_config::Paths;
use sc_config::os::private_file;
use sc_proto::api::InboxItem;
use sc_proto::{Dest, MAX_AGE_MS, MAX_SKEW_MS, MsgId, SessionAddr, now_ms};
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet, VecDeque};
use std::fs::{File, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

/// Seen ids are kept a day longer than an envelope stays acceptable.
pub const SEEN_KEEP_MS: u64 = MAX_AGE_MS + 24 * 3600 * 1000;
/// Most ids kept per origin; one over it loses its oldest, so a flood of fresh ids costs this node bounded memory
/// and only weakens replay protection for that origin's own oldest traffic (each blob chunk takes an id, so a cap
/// that refused new ids would stall big transfers instead).
pub const SEEN_PER_ORIGIN: usize = 200_000;
/// Job records kept by `compact`, newest first.
pub const JOBS_KEEP: usize = 1000;
/// A broad message also reaches a session first registered within ten minutes of arrival.
pub const BROAD_MESSAGE_GRACE_MS: u64 = 10 * 60 * 1000;
const DAY_MS: u64 = 24 * 3600 * 1000;

/// A message kept for local sessions.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct InboxRecord {
	/// The message.
	pub item: InboxItem,
	/// Which local sessions it is for: the target as sent (node part already matched).
	pub target: sc_proto::ChatTarget,
	/// Sessions that have read it.
	pub read_by: Vec<SessionAddr>,
	/// When it arrived here.
	pub arrived_ms: u64,
	/// The sender's group here when it arrived (`None`: this node's own mesh), for the group's unread total.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub group: Option<String>,
}

/// A line of `inbox.jsonl`: a message, or that a session read one (the text is not written again).
#[derive(Serialize, Deserialize)]
#[serde(untagged)]
enum InboxLine {
	Message(Box<InboxRecord>),
	Read { read: MsgId, by: SessionAddr },
}

/// An envelope this node originated and keeps until the destination acknowledges it.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct OutboxRecord {
	/// Envelope id (kept across re-sends).
	pub id: MsgId,
	/// Destination node.
	pub to: Dest,
	/// Body kind.
	pub kind: u16,
	/// Body bytes (CBOR), re-sealed with a fresh timestamp on every send.
	#[serde(with = "b64")]
	pub body: Vec<u8>,
	/// First queued.
	pub created_ms: u64,
	/// Last sent (0 = never).
	pub last_sent_ms: u64,
	/// Send attempts.
	pub attempts: u32,
	/// The destination's scope when it was queued (its group, `None` for this node's own mesh or a name not known
	/// then): it is sealed only while the name is in that scope. Lines from older versions have none.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub scope: Option<String>,
	/// The SHA3-256 of the destination's key in hex, when a key held the name then: sealed only to that key.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub key_fp: Option<String>,
}

/// A mesh note as kept here, or the removal of one (DESIGN.md, Notes).
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct NoteRecord {
	/// The note; a removal keeps only its id and, when known, the remover's name and time in `node` and `ts_ms`.
	pub note: sc_proto::Note,
	/// When it was removed; `None` while it is live.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub gone_ms: Option<u64>,
	/// Arrival number here, set by [`Store::note_put`]: each put gets a higher one.
	#[serde(default)]
	pub seq: u64,
}

impl NoteRecord {
	/// The removal this record keeps, as the wire carries it: the remover's own time, or for a removal without a
	/// remover's name (from an older node) when it arrived here.
	pub fn gone(&self) -> sc_proto::NoteGone {
		sc_proto::NoteGone {
			id: self.note.id,
			ts_ms: if self.note.node.is_empty() {
				self.gone_ms.unwrap_or(self.note.ts_ms)
			} else {
				self.note.ts_ms
			},
			node: self.note.node.clone(),
		}
	}

	/// The digest its writer signs; `None` for a removal without a remover's name.
	pub fn digest(&self) -> Option<[u8; 32]> {
		match self.gone_ms {
			None => Some(sc_proto::note_digest(&self.note)),
			Some(_) if self.note.node.is_empty() => None,
			Some(_) => Some(sc_proto::gone_digest(&self.gone())),
		}
	}
}

/// 32-byte id of a [`sc_proto::NoteProof`] (`proof.id()`).
pub type ProofId = [u8; 32];

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
enum NoteLine {
	Put(NoteRecord),
	Forget(MsgId),
	Proof(sc_proto::NoteProof),
	ForgetProof(#[serde(with = "hex32")] ProofId),
	Signs { node: String, ts_ms: u64 },
}

/// How far a writer's newest announcement of signing may run ahead of the one on disk ([`Store::note_signed_at`]).
const SIGNS_EVERY_MS: u64 = 10 * 60 * 1000;

/// A job as recorded on either side.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct JobRecord {
	/// Summary shown by `jobs`.
	pub summary: sc_proto::api::JobSummary,
}

#[derive(Serialize, Deserialize)]
struct SeenLine {
	id: MsgId,
	ms: u64,
	/// Origin node (empty in lines from older versions).
	#[serde(default, skip_serializing_if = "String::is_empty")]
	from: String,
}

/// Seen envelope ids with their origins, at most `cap` per origin.
struct Seen {
	/// id -> (when it stops needing to be kept, minus `SEEN_KEEP_MS`; origin).
	ids: HashMap<MsgId, (u64, Arc<str>)>,
	/// Each origin's ids, oldest first.
	order: HashMap<Arc<str>, VecDeque<MsgId>>,
	cap: usize,
}

impl Seen {
	fn new(cap: usize) -> Self {
		Self {
			ids: HashMap::new(),
			order: HashMap::new(),
			cap,
		}
	}

	/// Add a new id, dropping the origin's oldest beyond the cap.
	fn add(&mut self, id: MsgId, ms: u64, from: &str) {
		let origin = self
			.order
			.get_key_value(from)
			.map_or_else(|| Arc::from(from), |(k, _)| k.clone());
		self.ids.insert(id, (ms, origin.clone()));
		let q = self.order.entry(origin.clone()).or_default();
		q.push_back(id);
		while q.len() > self.cap {
			if let Some(old) = q.pop_front()
				&& self.ids.get(&old).is_some_and(|(_, o)| Arc::ptr_eq(o, &origin))
			{
				self.ids.remove(&old);
			}
		}
	}

	fn retain(&mut self, now: u64) {
		self.ids.retain(|_, (ms, _)| ms.saturating_add(SEEN_KEEP_MS) >= now);
		let ids = &self.ids;
		self.order.retain(|_, q| {
			q.retain(|id| ids.contains_key(id));
			!q.is_empty()
		});
	}

	fn lines(&self) -> impl Iterator<Item = SeenLine> + '_ {
		self.ids.iter().map(|(id, (ms, from))| SeenLine {
			id: *id,
			ms: *ms,
			from: from.to_string(),
		})
	}
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
enum OutLine {
	Put(OutboxRecord),
	Ack(MsgId),
}

struct Files {
	seen: File,
	/// Lines appended to `seen` since its last fsync, and when that was.
	seen_unsynced: usize,
	seen_synced: Instant,
	inbox: File,
	outbox: File,
	jobs: File,
	notes: File,
}

/// `seen.jsonl` is fsynced after this many new lines, or on the next line or [`Store::sync`] a second after the last
/// fsync: a crash loses at most that window of replay protection.
const SEEN_SYNC_LINES: usize = 64;
const SEEN_SYNC_EVERY: Duration = Duration::from_secs(1);

struct Inner {
	seen: Seen,
	/// Arrival order.
	inbox: Vec<InboxRecord>,
	/// Ids in `inbox`.
	inbox_ids: HashSet<MsgId>,
	outbox: HashMap<MsgId, OutboxRecord>,
	/// First-put order.
	jobs: Vec<JobRecord>,
	/// Notes and removals by id.
	notes: HashMap<MsgId, NoteRecord>,
	/// Verified writer proofs for held notes and removals, keyed by `proof.id()`.
	note_proofs: HashMap<ProofId, sc_proto::NoteProof>,
	/// [`NoteRecord::digest`] of each record in `notes` that has one: hashed once, not on every read.
	note_digests: HashMap<MsgId, [u8; 32]>,
	/// The highest `NoteRecord::seq` given out.
	note_seq: u64,
	/// When each writer last announced that it signs its notes (its clock): the newest seen, and the one on disk.
	note_signers: HashMap<String, (u64, u64)>,
	files: Files,
}

impl Inner {
	/// Hold `rec` in `notes` and its digest in `note_digests`.
	fn note_index(&mut self, rec: NoteRecord) {
		match rec.digest() {
			Some(d) => self.note_digests.insert(rec.note.id, d),
			None => self.note_digests.remove(&rec.note.id),
		};
		self.notes.insert(rec.note.id, rec);
	}
}

/// The store.
pub struct Store {
	inner: Mutex<Inner>,
	paths: Paths,
}

/// Wait before re-sending a record that was sent `attempts` times: 5 s, 15 s, 1 min, 5 min, then every 15 min.
pub fn resend_after_ms(attempts: u32) -> u64 {
	match attempts {
		0 | 1 => 5_000,
		2 => 15_000,
		3 => 60_000,
		4 => 300_000,
		_ => 900_000,
	}
}

impl Store {
	/// Open (and create) the files under `paths.state_dir`, dropping expired records.
	pub fn open(paths: &Paths) -> Result<Self> {
		paths.ensure()?;
		let now = now_ms();
		let mut newest: HashMap<MsgId, (u64, String)> = HashMap::new();
		for l in read_lines::<SeenLine>(&paths.seen())? {
			if l.ms.saturating_add(SEEN_KEEP_MS) >= now {
				let e = newest.entry(l.id).or_insert((l.ms, l.from));
				e.0 = e.0.max(l.ms);
			}
		}
		let mut lines: Vec<(MsgId, (u64, String))> = newest.into_iter().collect();
		lines.sort_by_key(|(_, (ms, _))| *ms);
		let mut seen = Seen::new(SEEN_PER_ORIGIN);
		for (id, (ms, from)) in lines {
			seen.add(id, ms, &from);
		}
		let mut inbox: Vec<InboxRecord> = Vec::new();
		let mut at: HashMap<MsgId, usize> = HashMap::new();
		for l in read_lines::<InboxLine>(&paths.inbox())? {
			match l {
				// Older versions wrote the whole message again for each reader.
				InboxLine::Message(r) => match at.get(&r.item.id) {
					Some(&i) => inbox[i] = *r,
					None => {
						at.insert(r.item.id, inbox.len());
						inbox.push(*r);
					}
				},
				InboxLine::Read { read, by } => {
					if let Some(&i) = at.get(&read)
						&& !inbox[i].read_by.contains(&by)
					{
						inbox[i].read_by.push(by);
					}
				}
			}
		}
		let mut outbox = HashMap::new();
		for l in read_lines::<OutLine>(&paths.outbox())? {
			match l {
				OutLine::Put(r) => {
					outbox.insert(r.id, r);
				}
				OutLine::Ack(id) => {
					outbox.remove(&id);
				}
			}
		}
		let mut jobs: Vec<JobRecord> = Vec::new();
		for r in read_lines::<JobRecord>(&paths.jobs())? {
			upsert_job(&mut jobs, r);
		}
		let mut notes = HashMap::new();
		let mut note_proofs = HashMap::new();
		let mut note_signers: HashMap<String, (u64, u64)> = HashMap::new();
		for l in read_lines::<NoteLine>(&paths.notes())? {
			match l {
				NoteLine::Put(r) => {
					notes.insert(r.note.id, r);
				}
				NoteLine::Forget(id) => {
					notes.remove(&id);
				}
				NoteLine::Proof(p) => {
					if p.structure_valid() {
						note_proofs.insert(p.id(), p);
					}
				}
				NoteLine::ForgetProof(pid) => {
					note_proofs.remove(&pid);
				}
				NoteLine::Signs { node, ts_ms } => {
					let newest = note_signers.get(&node).map_or(ts_ms, |s| s.0.max(ts_ms));
					note_signers.insert(node, (newest, newest));
				}
			}
		}
		let note_seq = notes.values().map(|r: &NoteRecord| r.seq).max().unwrap_or(0);
		let note_digests = notes.values().filter_map(|r| Some((r.note.id, r.digest()?))).collect();
		// Rewriting at once also drops a torn last line, so later appends start on a fresh line.
		let files = Files {
			seen: fresh(&paths.seen(), seen.lines())?,
			seen_unsynced: 0,
			seen_synced: Instant::now(),
			inbox: fresh(&paths.inbox(), inbox.iter())?,
			outbox: fresh(&paths.outbox(), outbox.values().map(|r| OutLine::Put(r.clone())))?,
			jobs: fresh(&paths.jobs(), jobs.iter())?,
			notes: fresh(&paths.notes(), note_lines(&notes, &note_proofs, &note_signers))?,
		};
		Ok(Self {
			inner: Mutex::new(Inner {
				seen,
				inbox_ids: inbox.iter().map(|r| r.item.id).collect(),
				inbox,
				outbox,
				jobs,
				notes,
				note_proofs,
				note_digests,
				note_seq,
				note_signers,
				files,
			}),
			paths: paths.clone(),
		})
	}

	fn lock(&self) -> MutexGuard<'_, Inner> {
		self.inner.lock().unwrap_or_else(|e| e.into_inner())
	}

	/// Record `id` from origin `from` as seen; true when it was new. Ids are kept 8 days (longer than the
	/// acceptance window), at most [`SEEN_PER_ORIGIN`] per origin.
	pub fn seen_insert(&self, id: MsgId, ts_ms: u64, from: &str) -> bool {
		let now = now_ms();
		let keep = now.max(ts_ms.min(now + MAX_SKEW_MS));
		let mut g = self.lock();
		let inner = &mut *g;
		let (new, write) = match inner.seen.ids.get_mut(&id) {
			// Re-stamped resends move the expiry; write only when it moved noticeably.
			Some((old, _)) if keep > old.saturating_add(3600 * 1000) => {
				*old = keep;
				(false, true)
			}
			Some(_) => (false, false),
			None => {
				inner.seen.add(id, keep, from);
				(true, true)
			}
		};
		if write {
			let line = SeenLine {
				id,
				ms: keep,
				from: from.into(),
			};
			// ponytail: a failed write only weakens replay protection across a restart; the caller has no use for it.
			let _ = append(&mut inner.files.seen, &line);
			inner.files.seen_unsynced += 1;
			if inner.files.seen_unsynced >= SEEN_SYNC_LINES || inner.files.seen_synced.elapsed() >= SEEN_SYNC_EVERY {
				inner.files.sync_seen();
			}
		}
		new
	}

	/// Fsync seen ids appended since the last fsync (the mesh calls this every second).
	pub fn sync(&self) {
		let mut g = self.lock();
		if g.files.seen_unsynced > 0 {
			g.files.sync_seen();
		}
	}

	/// Keep a message for local sessions.
	pub fn inbox_add(&self, rec: InboxRecord) -> Result<()> {
		let mut g = self.lock();
		let inner = &mut *g;
		if inner.inbox_ids.contains(&rec.item.id) {
			return Ok(());
		}
		append(&mut inner.files.inbox, &rec)?;
		inner.inbox_ids.insert(rec.item.id);
		inner.inbox.push(rec);
		Ok(())
	}

	/// Forget the oldest read messages from the members of `group` until fewer than `keep` of its messages are kept
	/// here, read or not, so one more fits. Unread ones always stay; the file drops them at the next compaction.
	pub fn inbox_make_room(&self, group: &str, keep: usize) {
		let mut g = self.lock();
		let inner = &mut *g;
		let mine = |r: &InboxRecord| r.group.as_deref() == Some(group);
		let mut over = (inner.inbox.iter().filter(|r| mine(r)).count() + 1).saturating_sub(keep);
		let ids = &mut inner.inbox_ids;
		inner.inbox.retain(|r| {
			let gone = over > 0 && mine(r) && !r.read_by.is_empty();
			if gone {
				over -= 1;
				ids.remove(&r.item.id);
			}
			!gone
		});
	}

	/// Messages from `node` that no session has read yet.
	pub fn inbox_unread_from(&self, node: &str) -> usize {
		self.lock()
			.inbox
			.iter()
			.filter(|r| r.item.from_node == node && r.read_by.is_empty())
			.count()
	}

	/// Messages from the members of `group` that no session has read yet, whichever member sent them.
	pub fn inbox_unread_in(&self, group: &str) -> usize {
		self.lock()
			.inbox
			.iter()
			.filter(|r| r.group.as_deref() == Some(group) && r.read_by.is_empty())
			.count()
	}

	/// Whether a message kept here is one that `f` looks for.
	pub fn inbox_has(&self, f: impl Fn(&InboxRecord) -> bool) -> bool {
		self.lock().inbox.iter().any(f)
	}

	/// Every message kept here, oldest first.
	pub fn inbox_all(&self) -> Vec<InboxRecord> {
		self.lock().inbox.to_vec()
	}

	/// Messages for `session` (matching its target), oldest first; unread only unless `include_read`.
	pub fn inbox_for(&self, session: &sc_proto::SessionInfo, include_read: bool) -> Vec<InboxItem> {
		let addr = addr_of(session);
		self.lock()
			.inbox
			.iter()
			.filter(|r| r.target.matches(session))
			.filter(|r| {
				include_read
					|| r.target.session.is_some()
					|| session.agent.is_empty()
					|| session.id.is_empty()
					// A session with no known start gets it: never lose a message on a guess.
					|| session
						.started_ms
						.is_none_or(|started| started <= r.arrived_ms.saturating_add(BROAD_MESSAGE_GRACE_MS))
			})
			.filter_map(|r| {
				let read = r.read_by.contains(&addr);
				(include_read || !read).then(|| InboxItem { read, ..r.item.clone() })
			})
			.collect()
	}

	/// Mark messages read by `session`.
	pub fn inbox_mark_read(&self, ids: &[MsgId], session: &SessionAddr) -> Result<()> {
		let mut g = self.lock();
		let inner = &mut *g;
		for r in inner
			.inbox
			.iter_mut()
			.filter(|r| ids.contains(&r.item.id) && !r.read_by.contains(session))
		{
			r.read_by.push(session.clone());
			let line = InboxLine::Read {
				read: r.item.id,
				by: session.clone(),
			};
			append(&mut inner.files.inbox, &line)?;
		}
		Ok(())
	}

	/// Queue an envelope for origin custody.
	pub fn outbox_put(&self, rec: OutboxRecord) -> Result<()> {
		let mut g = self.lock();
		let inner = &mut *g;
		append(&mut inner.files.outbox, &OutLine::Put(rec.clone()))?;
		inner.outbox.insert(rec.id, rec);
		Ok(())
	}

	/// Records to (re)send now: never sent, or last sent longer ago than their backoff. Oldest first.
	/// `outbox_due(u64::MAX)` returns every record.
	pub fn outbox_due(&self, now_ms: u64) -> Vec<OutboxRecord> {
		let mut v: Vec<OutboxRecord> = self
			.lock()
			.outbox
			.values()
			.filter(|r| r.last_sent_ms == 0 || now_ms.saturating_sub(r.last_sent_ms) >= resend_after_ms(r.attempts))
			.cloned()
			.collect();
		v.sort_by_key(|r| (r.created_ms, r.id));
		v
	}

	/// Note a send attempt.
	pub fn outbox_sent(&self, id: MsgId, now_ms: u64) -> Result<()> {
		let mut g = self.lock();
		let inner = &mut *g;
		if let Some(r) = inner.outbox.get_mut(&id) {
			r.last_sent_ms = now_ms;
			r.attempts = r.attempts.saturating_add(1);
			append(&mut inner.files.outbox, &OutLine::Put(r.clone()))?;
		}
		Ok(())
	}

	/// The destination acknowledged `id`: drop it.
	pub fn outbox_ack(&self, id: MsgId) -> Result<()> {
		let mut g = self.lock();
		let inner = &mut *g;
		if inner.outbox.remove(&id).is_some() {
			append(&mut inner.files.outbox, &OutLine::Ack(id))?;
		}
		Ok(())
	}

	/// Number of records waiting.
	pub fn outbox_len(&self) -> usize {
		self.lock().outbox.len()
	}

	/// Append or update a job record.
	pub fn job_put(&self, rec: JobRecord) -> Result<()> {
		let mut g = self.lock();
		let inner = &mut *g;
		append(&mut inner.files.jobs, &rec)?;
		upsert_job(&mut inner.jobs, rec);
		Ok(())
	}

	/// The newest `n` job records, newest first.
	pub fn jobs_recent(&self, n: usize) -> Vec<JobRecord> {
		let g = self.lock();
		let mut idx: Vec<usize> = (0..g.jobs.len()).collect();
		idx.sort_by_key(|&i| std::cmp::Reverse((g.jobs[i].summary.started_ms, i)));
		idx.into_iter().take(n).map(|i| g.jobs[i].clone()).collect()
	}

	/// Read the notes table under the store's lock.
	pub fn notes_read<T>(&self, f: impl FnOnce(&HashMap<MsgId, NoteRecord>) -> T) -> T {
		f(&self.lock().notes)
	}

	/// Read the notes table, the verified writer proofs and each record's [`NoteRecord::digest`] under the store's
	/// lock.
	pub fn notes_and_proofs_read<T>(
		&self,
		f: impl FnOnce(&HashMap<MsgId, NoteRecord>, &HashMap<ProofId, sc_proto::NoteProof>, &HashMap<MsgId, [u8; 32]>) -> T,
	) -> T {
		let g = self.lock();
		f(&g.notes, &g.note_proofs, &g.note_digests)
	}

	/// Add or replace a note or removal by its id, with the next arrival number; returns that number.
	pub fn note_put(&self, mut rec: NoteRecord) -> Result<u64> {
		let mut g = self.lock();
		let inner = &mut *g;
		rec.seq = inner.note_seq + 1;
		append(&mut inner.files.notes, &NoteLine::Put(rec.clone()))?;
		inner.note_seq = rec.seq;
		inner.note_index(rec);
		Ok(inner.note_seq)
	}

	/// Replace an existing note or removal keeping its arrival number (used when upgrading an unsigned entry).
	pub fn note_replace(&self, rec: NoteRecord) -> Result<()> {
		let mut g = self.lock();
		let inner = &mut *g;
		append(&mut inner.files.notes, &NoteLine::Put(rec.clone()))?;
		inner.note_seq = inner.note_seq.max(rec.seq);
		inner.note_index(rec);
		Ok(())
	}

	/// Forget notes and removals entirely (no removal is kept).
	pub fn notes_forget(&self, ids: &[MsgId]) -> Result<()> {
		let mut g = self.lock();
		let inner = &mut *g;
		for id in ids {
			inner.note_digests.remove(id);
			if inner.notes.remove(id).is_some() {
				append(&mut inner.files.notes, &NoteLine::Forget(*id))?;
			}
		}
		Ok(())
	}

	/// The newest time `node` announced that it signs its notes, after taking `seen` into account (0: never). It
	/// goes to disk when it is [`SIGNS_EVERY_MS`] past the one there.
	pub fn note_signed_at(&self, node: &str, seen: Option<u64>) -> u64 {
		let mut g = self.lock();
		let inner = &mut *g;
		let (mut newest, mut written) = inner.note_signers.get(node).copied().unwrap_or_default();
		if let Some(ts_ms) = seen.filter(|t| *t > newest) {
			newest = ts_ms;
			let line = NoteLine::Signs {
				node: node.into(),
				ts_ms,
			};
			if ts_ms >= written.saturating_add(SIGNS_EVERY_MS) && append(&mut inner.files.notes, &line).is_ok() {
				written = ts_ms;
			}
			inner.note_signers.insert(node.into(), (newest, written));
		}
		newest
	}

	/// Whether a verified writer proof with `id` is already held.
	pub fn note_has_proof(&self, id: &ProofId) -> bool {
		self.lock().note_proofs.contains_key(id)
	}

	/// Store a verified writer proof if not already held; returns its id.
	pub fn note_proof_put(&self, proof: sc_proto::NoteProof) -> Result<ProofId> {
		let pid = proof.id();
		let mut g = self.lock();
		let inner = &mut *g;
		if !inner.note_proofs.contains_key(&pid) {
			append(&mut inner.files.notes, &NoteLine::Proof(proof.clone()))?;
			inner.note_proofs.insert(pid, proof);
		}
		Ok(pid)
	}

	/// Drop writer proofs no longer needed by any held note or removal.
	pub fn note_proofs_forget(&self, ids: &[ProofId]) -> Result<()> {
		let mut g = self.lock();
		let inner = &mut *g;
		for id in ids {
			if inner.note_proofs.remove(id).is_some() {
				append(&mut inner.files.notes, &NoteLine::ForgetProof(*id))?;
			}
		}
		Ok(())
	}

	/// Rewrite the files without expired or superseded lines: outbox records and inbox messages older than
	/// `outbox_days`, seen ids older than 8 days, job records beyond the newest [`JOBS_KEEP`], forgotten notes.
	pub fn compact(&self, outbox_days: u64) -> Result<()> {
		let now = now_ms();
		let cutoff = now.saturating_sub(outbox_days.saturating_mul(DAY_MS));
		let mut g = self.lock();
		let inner = &mut *g;
		inner.seen.retain(now);
		inner.outbox.retain(|_, r| r.created_ms >= cutoff);
		inner.inbox.retain(|r| r.arrived_ms >= cutoff);
		inner.inbox_ids = inner.inbox.iter().map(|r| r.item.id).collect();
		if inner.jobs.len() > JOBS_KEEP {
			let mut idx: Vec<usize> = (0..inner.jobs.len()).collect();
			idx.sort_by_key(|&i| std::cmp::Reverse((inner.jobs[i].summary.started_ms, i)));
			let mut keep = vec![false; inner.jobs.len()];
			for &i in idx.iter().take(JOBS_KEEP) {
				keep[i] = true;
			}
			let mut i = 0;
			inner.jobs.retain(|_| {
				i += 1;
				keep[i - 1]
			});
		}
		let p = &self.paths;
		inner.files.seen = rewrite(&p.seen(), inner.seen.lines())?;
		(inner.files.seen_unsynced, inner.files.seen_synced) = (0, Instant::now());
		inner.files.inbox = rewrite(&p.inbox(), inner.inbox.iter())?;
		inner.files.outbox = rewrite(&p.outbox(), inner.outbox.values().map(|r| OutLine::Put(r.clone())))?;
		inner.files.jobs = rewrite(&p.jobs(), inner.jobs.iter())?;
		inner.files.notes = rewrite(
			&p.notes(),
			note_lines(&inner.notes, &inner.note_proofs, &inner.note_signers),
		)?;
		Ok(())
	}
}

impl Files {
	fn sync_seen(&mut self) {
		let _ = self.seen.sync_data();
		(self.seen_unsynced, self.seen_synced) = (0, Instant::now());
	}
}

fn addr_of(s: &sc_proto::SessionInfo) -> SessionAddr {
	SessionAddr {
		node: s.node.clone(),
		agent: s.agent.clone(),
		id: s.id.clone(),
	}
}

fn upsert_job(jobs: &mut Vec<JobRecord>, rec: JobRecord) {
	match jobs.iter_mut().find(|j| j.summary.job == rec.summary.job) {
		Some(j) => *j = rec,
		None => jobs.push(rec),
	}
}

/// Every parsable line; a torn or foreign line is skipped.
fn read_lines<T: serde::de::DeserializeOwned>(path: &Path) -> Result<Vec<T>> {
	let text = match std::fs::read(path) {
		Ok(b) => b,
		Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
		Err(e) => return Err(e).with_context(|| format!("reading {}", path.display())),
	};
	Ok(text
		.split(|&b| b == b'\n')
		.filter_map(|l| serde_json::from_slice(l).ok())
		.collect())
}

fn open_append(path: &Path) -> Result<File> {
	private_file(OpenOptions::new().create(true).append(true))
		.open(path)
		.with_context(|| format!("opening {}", path.display()))
}

fn tmp_of(path: &Path) -> PathBuf {
	let mut tmp = PathBuf::from(path);
	tmp.as_mut_os_string().push(".tmp");
	tmp
}

/// [`rewrite`] for a start, which a full disk must not stop: the file then goes on as it is, without a line that a
/// kill cut short.
fn fresh<T: Serialize>(path: &Path, lines: impl Iterator<Item = T>) -> Result<File> {
	rewrite(path, lines).or_else(|e| {
		let _ = std::fs::remove_file(tmp_of(path));
		if let Ok(b) = std::fs::read(path) {
			let whole = b.iter().rposition(|c| *c == b'\n').map_or(0, |n| n + 1);
			if whole < b.len() {
				OpenOptions::new().write(true).open(path)?.set_len(whole as u64)?;
			}
		}
		open_append(path).map_err(|_| e)
	})
}

/// Write `lines` to a temporary file, rename it over `path`, and return an append handle to the result.
fn rewrite<T: Serialize>(path: &Path, lines: impl Iterator<Item = T>) -> Result<File> {
	let tmp = tmp_of(path);
	let mut buf = Vec::new();
	for l in lines {
		serde_json::to_writer(&mut buf, &l)?;
		buf.push(b'\n');
	}
	let mut f = private_file(OpenOptions::new().create(true).write(true).truncate(true))
		.open(&tmp)
		.with_context(|| format!("writing {}", tmp.display()))?;
	f.write_all(&buf)?;
	f.sync_all()?;
	std::fs::rename(&tmp, path).with_context(|| format!("replacing {}", path.display()))?;
	open_append(path)
}

/// One line, written with a single call so concurrent readers never see half of it.
fn append<T: Serialize>(f: &mut File, v: &T) -> Result<()> {
	let mut b = serde_json::to_vec(v)?;
	b.push(b'\n');
	f.write_all(&b)?;
	Ok(())
}

fn note_lines<'a>(
	notes: &'a HashMap<MsgId, NoteRecord>,
	proofs: &'a HashMap<ProofId, sc_proto::NoteProof>,
	signers: &'a HashMap<String, (u64, u64)>,
) -> impl Iterator<Item = NoteLine> + 'a {
	let signs = |(node, (newest, _)): (&String, &(u64, u64))| NoteLine::Signs {
		node: node.clone(),
		ts_ms: *newest,
	};
	notes
		.values()
		.map(|r| NoteLine::Put(r.clone()))
		.chain(proofs.values().cloned().map(NoteLine::Proof))
		.chain(signers.iter().map(signs))
}

mod b64 {
	use serde::{Deserialize, Deserializer, Serializer};

	pub fn serialize<S: Serializer>(v: &[u8], s: S) -> Result<S::Ok, S::Error> {
		s.serialize_str(&hex::encode(v))
	}

	pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<Vec<u8>, D::Error> {
		hex::decode(String::deserialize(d)?).map_err(serde::de::Error::custom)
	}
}

mod hex32 {
	use serde::{Deserialize, Deserializer, Serializer};

	pub fn serialize<S: Serializer>(v: &[u8; 32], s: S) -> Result<S::Ok, S::Error> {
		s.serialize_str(&hex::encode(v))
	}

	pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<[u8; 32], D::Error> {
		hex::decode(String::deserialize(d)?)
			.map_err(serde::de::Error::custom)?
			.try_into()
			.map_err(|_| serde::de::Error::custom("proof id length"))
	}
}

#[cfg(test)]
mod tests {
	use super::*;
	use sc_proto::{ChatTarget, SessionInfo};

	fn store() -> (tempfile::TempDir, Paths, Store) {
		let d = tempfile::tempdir().unwrap();
		let p = Paths::from_home(d.path());
		let s = Store::open(&p).unwrap();
		(d, p, s)
	}

	fn rec(created_ms: u64) -> OutboxRecord {
		OutboxRecord {
			id: MsgId::random(),
			to: Dest::Node("b".into()),
			kind: 2,
			body: vec![1, 2, 3],
			created_ms,
			last_sent_ms: 0,
			attempts: 0,
			scope: None,
			key_fp: None,
		}
	}

	fn item(text: &str) -> InboxItem {
		InboxItem {
			id: MsgId::random(),
			from_node: "b".into(),
			from_session: None,
			text: text.into(),
			ts_ms: 1,
			reply_to: None,
			read: false,
			attachments: vec![],
			passed_on: None,
		}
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

		fn mutations(&mut self, seed: &[u8]) -> Vec<Vec<u8>> {
			let mut out = vec![vec![0xff; (self.next() as usize) % 512]];
			for _ in 0..8 {
				let mut b = seed.to_vec();
				if b.is_empty() {
					out.push(b);
					continue;
				}
				match self.next() % 3 {
					0 => {
						let at = self.next() as usize % b.len();
						let bit = self.next() % 8;
						b[at] ^= 1 << bit;
					}
					1 => b.truncate(self.next() as usize % b.len()),
					_ => b.extend_from_within(..),
				}
				out.push(b);
			}
			out
		}
	}

	#[test]
	fn every_table_ignores_random_cut_mutated_and_oversized_records() {
		let now = now_ms();
		let id = MsgId([0x51; 16]);
		let note = NoteRecord {
			note: sc_proto::Note {
				id,
				project: "project".into(),
				text: "fact".into(),
				node: "node".into(),
				session: None,
				ts_ms: now,
				signed: None,
			},
			gone_ms: None,
			seq: 1,
		};
		let mut job = JobRecord::default();
		job.summary.job = "job".into();
		let records = [
			(
				"seen",
				serde_json::to_vec(&SeenLine {
					id,
					ms: now,
					from: "node".into(),
				})
				.unwrap(),
			),
			(
				"inbox",
				serde_json::to_vec(&InboxRecord {
					item: item("message"),
					target: ChatTarget::default(),
					read_by: vec![],
					arrived_ms: now,
					group: None,
				})
				.unwrap(),
			),
			("outbox", serde_json::to_vec(&OutLine::Put(rec(now))).unwrap()),
			("jobs", serde_json::to_vec(&job).unwrap()),
			("notes", serde_json::to_vec(&NoteLine::Put(note)).unwrap()),
		];

		for (name, valid) in records {
			let mut rng = Rng(0x243f_6a88_85a3_08d3);
			for sample in rng.mutations(&valid) {
				let d = tempfile::tempdir().unwrap();
				let paths = Paths::from_home(d.path());
				let store = Store::open(&paths).unwrap();
				drop(store);
				let path = match name {
					"seen" => paths.seen(),
					"inbox" => paths.inbox(),
					"outbox" => paths.outbox(),
					"jobs" => paths.jobs(),
					_ => paths.notes(),
				};
				std::fs::write(&path, [sample.as_slice(), b"\n"].concat()).unwrap();
				let _ = Store::open(&paths).unwrap();
			}
		}
	}

	/// A full disk takes no new file: the old one goes on, from its last whole line.
	#[test]
	fn a_store_that_cannot_be_rewritten_opens_and_goes_on() {
		let (_d, p, s) = store();
		let (id, later) = (MsgId::random(), MsgId::random());
		assert!(s.seen_insert(id, now_ms(), "b"));
		drop(s);
		open_append(&p.seen()).unwrap().write_all(b"{\"cut").unwrap();
		std::fs::create_dir(tmp_of(&p.seen())).unwrap();
		let s = Store::open(&p).unwrap();
		assert!(!s.seen_insert(id, now_ms(), "b"));
		assert!(s.seen_insert(later, now_ms(), "b"));
		drop(s);
		assert!(!Store::open(&p).unwrap().seen_insert(later, now_ms(), "b"));
	}

	#[test]
	fn seen_is_durable_and_expires() {
		let (_d, p, s) = store();
		let id = MsgId::random();
		assert!(s.seen_insert(id, now_ms(), "b"));
		assert!(!s.seen_insert(id, now_ms(), "b"));
		drop(s);
		let old = MsgId::random();
		let line = serde_json::to_string(&SeenLine {
			id: old,
			ms: now_ms() - SEEN_KEEP_MS - 1000,
			from: String::new(),
		})
		.unwrap();
		std::fs::write(
			p.seen(),
			format!("{}\n{line}\n{{torn", std::fs::read_to_string(p.seen()).unwrap()),
		)
		.unwrap();
		let s = Store::open(&p).unwrap();
		assert!(!s.seen_insert(id, now_ms(), "b"), "kept across a restart");
		assert!(s.seen_insert(old, now_ms(), "b"), "older than 8 days is forgotten");
		assert!(
			std::fs::read_to_string(p.seen()).unwrap().ends_with('\n'),
			"torn line dropped"
		);
	}

	#[test]
	fn a_flood_of_ids_from_one_origin_evicts_only_its_own_oldest() {
		let (_d, p, s) = store();
		s.lock().seen.cap = 3;
		let theirs = MsgId::random();
		assert!(s.seen_insert(theirs, now_ms(), "honest"));
		let flood: Vec<MsgId> = (0..10).map(|_| MsgId::random()).collect();
		for id in &flood {
			assert!(s.seen_insert(*id, now_ms(), "noisy"));
		}
		assert_eq!(s.lock().seen.ids.len(), 4, "three of noisy's, one of honest's");
		assert!(!s.seen_insert(theirs, now_ms(), "honest"), "another origin's ids stay");
		assert!(!s.seen_insert(flood[9], now_ms(), "noisy"), "the newest stay");
		assert!(s.seen_insert(flood[0], now_ms(), "noisy"), "the oldest went");
		drop(s);
		let s = Store::open(&p).unwrap();
		assert!(!s.seen_insert(theirs, now_ms(), "honest"), "origins survive a restart");
		assert!(!s.seen_insert(flood[0], now_ms(), "noisy"));
	}

	#[test]
	fn seen_ids_are_fsynced_in_batches_and_on_demand() {
		let (_d, _p, s) = store();
		let unsynced = |s: &Store| s.lock().files.seen_unsynced;
		for _ in 0..SEEN_SYNC_LINES - 1 {
			s.seen_insert(MsgId::random(), now_ms(), "b");
		}
		assert_eq!(unsynced(&s), SEEN_SYNC_LINES - 1);
		s.seen_insert(MsgId::random(), now_ms(), "b");
		assert_eq!(unsynced(&s), 0, "a full batch is synced");
		s.seen_insert(MsgId::random(), now_ms(), "b");
		s.lock().files.seen_synced -= SEEN_SYNC_EVERY;
		s.seen_insert(MsgId::random(), now_ms(), "b");
		assert_eq!(unsynced(&s), 0, "an old batch is synced on the next line");
		s.seen_insert(MsgId::random(), now_ms(), "b");
		s.sync();
		assert_eq!(unsynced(&s), 0);
	}

	#[test]
	fn outbox_backoff_ack_and_expiry() {
		let (_d, p, s) = store();
		let t = now_ms();
		let r = rec(t);
		s.outbox_put(r.clone()).unwrap();
		assert_eq!(s.outbox_due(t).len(), 1, "never sent is due");
		let mut at = t;
		for wait in [5_000, 15_000, 60_000, 300_000, 900_000, 900_000] {
			s.outbox_sent(r.id, at).unwrap();
			assert!(s.outbox_due(at + wait - 1).is_empty(), "not before {wait}");
			assert_eq!(s.outbox_due(at + wait).len(), 1, "due after {wait}");
			at += wait;
		}
		let old = rec(t - 8 * DAY_MS);
		s.outbox_put(old.clone()).unwrap();
		assert_eq!(s.outbox_len(), 2);
		drop(s);
		let s = Store::open(&p).unwrap();
		assert_eq!(
			s.outbox_due(u64::MAX)[1].attempts,
			6,
			"attempts survive a restart; oldest first"
		);
		s.compact(7).unwrap();
		assert_eq!(s.outbox_len(), 1, "older than outbox_days is dropped");
		s.outbox_ack(r.id).unwrap();
		drop(s);
		assert_eq!(Store::open(&p).unwrap().outbox_len(), 0);
	}

	#[test]
	fn inbox_matching_and_read_state() {
		let (_d, p, s) = store();
		let me = SessionInfo {
			node: "a".into(),
			agent: "claude".into(),
			id: "1234abcd".into(),
			started_ms: Some(now_ms()),
			..Default::default()
		};
		let other = SessionInfo {
			agent: "codex".into(),
			id: "ffff".into(),
			..me.clone()
		};
		let to_me = item("for claude");
		let all = item("for all");
		let t = now_ms();
		let target = ChatTarget {
			agent: Some("claude".into()),
			session: Some("1234".into()),
			..Default::default()
		};
		s.inbox_add(InboxRecord {
			item: to_me.clone(),
			target,
			read_by: vec![],
			arrived_ms: t,
			group: None,
		})
		.unwrap();
		s.inbox_add(InboxRecord {
			item: all.clone(),
			target: ChatTarget::default(),
			read_by: vec![],
			arrived_ms: t,
			group: Some("team".into()),
		})
		.unwrap();
		assert_eq!(s.inbox_unread_in("team"), 1);
		assert_eq!(s.inbox_for(&me, false).len(), 2);
		assert_eq!(s.inbox_for(&other, false).len(), 1);
		s.inbox_mark_read(&[to_me.id, all.id], &addr_of(&me)).unwrap();
		assert!(s.inbox_for(&me, false).is_empty());
		assert_eq!(s.inbox_for(&other, false).len(), 1, "read state is per session");
		let file = std::fs::read_to_string(p.inbox()).unwrap();
		assert_eq!(
			file.matches("for claude").count(),
			1,
			"a reader does not write the text again"
		);
		drop(s);
		let s = Store::open(&p).unwrap();
		let got = s.inbox_for(&me, true);
		assert_eq!(got.len(), 2);
		assert!(got.iter().all(|i| i.read));
		assert_eq!(got[0].text, "for claude", "oldest first");
	}

	/// R6. A group's oldest read messages make room for its new ones; unread ones and other groups' stay.
	#[test]
	fn a_group_keeps_a_bounded_number_of_messages_read_or_not() {
		let (_d, _p, s) = store();
		let reader = SessionAddr {
			node: "a".into(),
			agent: "claude".into(),
			id: "1".into(),
		};
		let mut ids = Vec::new();
		for (text, group, read) in [
			("r1", "team", true),
			("u2", "team", false),
			("other", "other", true),
			("r3", "team", true),
			("r4", "team", true),
		] {
			let i = item(text);
			ids.push(i.id);
			let rec = InboxRecord {
				item: i,
				target: ChatTarget::default(),
				read_by: if read { vec![reader.clone()] } else { vec![] },
				arrived_ms: now_ms(),
				group: Some(group.into()),
			};
			s.inbox_add(rec).unwrap();
		}
		s.inbox_make_room("team", 3);
		let left: Vec<String> = s.lock().inbox.iter().map(|r| r.item.text.clone()).collect();
		assert_eq!(left, ["u2", "other", "r4"]);
		s.inbox_make_room("team", 1);
		let left: Vec<String> = s.lock().inbox.iter().map(|r| r.item.text.clone()).collect();
		assert_eq!(left, ["u2", "other"], "unread stays, even over the bound");
		assert!(!s.lock().inbox_ids.contains(&ids[0]));
	}

	#[test]
	fn broad_messages_only_reach_sessions_started_by_the_grace_deadline() {
		let (_d, _, s) = store();
		let arrived_ms = 1_000;
		let all = ChatTarget::default();
		let broad = item("broad");
		let directed = item("directed");
		s.inbox_add(InboxRecord {
			item: broad.clone(),
			target: all,
			read_by: vec![],
			arrived_ms,
			group: None,
		})
		.unwrap();
		s.inbox_add(InboxRecord {
			item: directed.clone(),
			target: ChatTarget {
				session: Some("late-session".into()),
				..Default::default()
			},
			read_by: vec![],
			arrived_ms,
			group: None,
		})
		.unwrap();

		let session = |id: &str, started_ms| SessionInfo {
			node: "a".into(),
			agent: "claude".into(),
			id: id.into(),
			started_ms: Some(started_ms),
			last_seen_ms: arrived_ms + BROAD_MESSAGE_GRACE_MS + 1,
			..Default::default()
		};
		let alive = session("alive", arrived_ms - 1);
		let within_grace = session("within-grace", arrived_ms + BROAD_MESSAGE_GRACE_MS);
		let late = session("late-session", arrived_ms + BROAD_MESSAGE_GRACE_MS + 1);

		assert_eq!(s.inbox_for(&alive, false).len(), 1);
		assert_eq!(s.inbox_for(&within_grace, false).len(), 1);
		assert_eq!(
			s.inbox_for(
				&SessionInfo {
					node: "a".into(),
					..Default::default()
				},
				false
			)
			.len(),
			1,
			"the node-level inbox is not a later session"
		);
		assert_eq!(
			s.inbox_for(&late, false)
				.iter()
				.map(|m| m.text.as_str())
				.collect::<Vec<_>>(),
			["directed"],
			"session-addressed messages are not time-limited"
		);
		assert_eq!(
			s.inbox_for(&late, true)
				.iter()
				.map(|m| m.text.as_str())
				.collect::<Vec<_>>(),
			["broad", "directed"],
			"listing read messages may include an old broad message"
		);
	}

	#[test]
	fn notes_survive_a_restart_with_their_arrival_numbers() {
		let (_d, p, s) = store();
		let rec = |b: u8| NoteRecord {
			note: sc_proto::Note {
				id: MsgId([b; 16]),
				project: "p".into(),
				text: "t".into(),
				node: "a".into(),
				session: None,
				ts_ms: 1,
				signed: None,
			},
			gone_ms: None,
			seq: 0,
		};
		assert_eq!(s.note_put(rec(1)).unwrap(), 1);
		assert_eq!(s.note_put(rec(2)).unwrap(), 2);
		s.notes_forget(&[MsgId([1; 16])]).unwrap();
		s.note_put(NoteRecord {
			gone_ms: Some(9),
			..rec(2)
		})
		.unwrap();
		drop(s);
		let s = Store::open(&p).unwrap();
		let held = s.notes_read(|m| m.values().map(|r| (r.note.id, r.gone_ms, r.seq)).collect::<Vec<_>>());
		assert_eq!(held, [(MsgId([2; 16]), Some(9), 3)]);
		assert_eq!(s.note_put(rec(4)).unwrap(), 4, "numbers go on rising after a restart");
		s.compact(7).unwrap();
		assert_eq!(s.notes_read(|m| m.len()), 2);
	}

	#[test]
	fn when_a_writer_last_announced_signing_survives_a_restart_and_never_goes_back() {
		let (_d, p, s) = store();
		let t = 1_000_000_000;
		assert_eq!(s.note_signed_at("b", None), 0);
		assert_eq!(s.note_signed_at("b", Some(t)), t);
		assert_eq!(s.note_signed_at("b", Some(t - 1)), t, "an older one changes nothing");
		assert_eq!(s.note_signed_at("b", Some(t + 1)), t + 1);
		drop(s);
		let s = Store::open(&p).unwrap();
		assert_eq!(s.note_signed_at("b", None), t, "written once per SIGNS_EVERY_MS");
		assert_eq!(s.note_signed_at("b", Some(t + SIGNS_EVERY_MS)), t + SIGNS_EVERY_MS);
		assert_eq!(
			s.note_signed_at("b", Some(t + SIGNS_EVERY_MS + 1)),
			t + SIGNS_EVERY_MS + 1
		);
		s.compact(7).unwrap();
		drop(s);
		let s = Store::open(&p).unwrap();
		assert_eq!(s.note_signed_at("b", None), t + SIGNS_EVERY_MS + 1);
		assert_eq!(s.note_signed_at("c", None), 0);
	}

	#[test]
	fn note_proofs_survive_restart_and_compaction_and_forget_drops_them() {
		let (_d, p, s) = store();
		let a = sc_proto::Identity::generate("a");
		let n1 = sc_proto::Note {
			id: MsgId([1; 16]),
			project: "p".into(),
			text: "one".into(),
			node: "a".into(),
			session: None,
			ts_ms: 10,
			signed: None,
		};
		let n2 = sc_proto::Note {
			id: MsgId([2; 16]),
			text: "two".into(),
			..n1.clone()
		};
		let seq1 = s
			.note_put(NoteRecord {
				note: n1.clone(),
				gone_ms: None,
				seq: 0,
			})
			.unwrap();
		let p1 = sc_proto::NoteProof::sign(&a, &[sc_proto::note_digest(&n1)]).unwrap();
		let p2 = sc_proto::NoteProof::sign(&a, &[sc_proto::note_digest(&n2)]).unwrap();
		let pid1 = s.note_proof_put(p1.clone()).unwrap();
		let pid2 = s.note_proof_put(p2).unwrap();
		assert!(s.note_has_proof(&pid1) && s.note_has_proof(&pid2));
		s.note_proofs_forget(&[pid2]).unwrap();
		assert!(!s.note_has_proof(&pid2));
		// Replace keeps the existing arrival number.
		let upgraded = sc_proto::Note {
			text: "one-upgraded".into(),
			..n1.clone()
		};
		s.note_replace(NoteRecord {
			note: upgraded.clone(),
			gone_ms: None,
			seq: seq1,
		})
		.unwrap();
		// The digest index follows every write: a removal by `a`, one from an older node without a name, a forget.
		let gone = |id: u8, node: &str| NoteRecord {
			note: sc_proto::Note {
				id: MsgId([id; 16]),
				project: String::new(),
				text: String::new(),
				node: node.into(),
				session: None,
				ts_ms: 20,
				signed: None,
			},
			gone_ms: Some(30),
			seq: 0,
		};
		s.note_put(gone(3, "a")).unwrap();
		s.note_put(gone(4, "")).unwrap();
		s.note_put(gone(5, "a")).unwrap();
		s.notes_forget(&[MsgId([5; 16])]).unwrap();
		let held = |s: &Store| s.notes_and_proofs_read(|_, _, d| d.clone());
		let index = held(&s);
		assert_eq!(index.len(), 2, "{index:?}");
		assert_eq!(index[&MsgId([1; 16])], sc_proto::note_digest(&upgraded));
		assert_eq!(index[&MsgId([3; 16])], sc_proto::gone_digest(&gone(3, "a").gone()));
		assert_eq!(gone(3, "a").gone().ts_ms, 20, "the remover's own time");
		assert_eq!(
			gone(4, "").gone().ts_ms,
			30,
			"an unnamed removal carries when it arrived"
		);
		drop(s);

		let s = Store::open(&p).unwrap();
		assert_eq!(held(&s), index, "rebuilt at open");
		s.notes_and_proofs_read(|notes, proofs, _| {
			assert_eq!(notes[&MsgId([1; 16])].seq, seq1);
			assert_eq!(notes[&MsgId([1; 16])].note.text, "one-upgraded");
			assert_eq!(proofs.len(), 1);
			assert_eq!(proofs[&pid1], p1);
			proofs[&pid1].verify(&a.public()).unwrap();
		});
		s.compact(7).unwrap();
		drop(s);
		let s = Store::open(&p).unwrap();
		assert!(s.note_has_proof(&pid1) && !s.note_has_proof(&pid2));
	}

	#[test]
	fn compaction_drops_superseded_lines() {
		let (_d, p, s) = store();
		let r = rec(now_ms());
		s.outbox_put(r.clone()).unwrap();
		for i in 0..50 {
			s.outbox_sent(r.id, now_ms() + i).unwrap();
		}
		for i in 0..5 {
			let mut j = JobRecord::default();
			j.summary.job = "j1".into();
			j.summary.started_ms = 10;
			j.summary.state = format!("s{i}");
			s.job_put(j).unwrap();
		}
		let mut j2 = JobRecord::default();
		j2.summary.job = "j2".into();
		j2.summary.started_ms = 20;
		s.job_put(j2).unwrap();
		assert_eq!(std::fs::read_to_string(p.outbox()).unwrap().lines().count(), 51);
		s.compact(7).unwrap();
		assert_eq!(std::fs::read_to_string(p.outbox()).unwrap().lines().count(), 1);
		assert_eq!(std::fs::read_to_string(p.jobs()).unwrap().lines().count(), 2);
		s.outbox_sent(r.id, now_ms()).unwrap();
		drop(s);
		let s = Store::open(&p).unwrap();
		assert_eq!(
			s.outbox_due(u64::MAX)[0].attempts,
			51,
			"appends after a compaction still count"
		);
		let jobs = s.jobs_recent(10);
		assert_eq!(jobs.len(), 2);
		assert_eq!(jobs[0].summary.job, "j2", "newest first");
		assert_eq!(jobs[1].summary.state, "s4", "last update wins");
	}
}
