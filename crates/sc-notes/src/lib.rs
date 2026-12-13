//! Mesh notes (DESIGN.md, Notes): the project key, the caps and removals of the notes table, the frames, catch-up,
//! and which sessions see which notes. The daemon decides who may send and sends what this crate returns.

use anyhow::{Result, bail};
use sc_config::{Config, NOTES_CAP_MAX, NotesConfig, Permission};
use sc_proto::api::NodeStatus;
use sc_proto::{Digest, MAX_SKEW_MS, MsgId, NOTE_TEXT_MAX, Note, NoteGone, NotesBody, SessionAddr, now_ms};
use sc_store::{NoteRecord, Store};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::Path;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

mod key;

#[cfg(test)]
mod hostile;

pub use key::project_key;

/// Most notes one hook output shows.
pub const HOOK_NOTES: usize = 10;
/// Most bytes of note text one hook output shows (the first note always goes).
pub const HOOK_BYTES: usize = 4096;
/// Most encoded bytes in one body of a catch-up answer.
pub const ANSWER_BYTES: usize = 256 << 10;
/// Longest project key a note may carry.
pub const PROJECT_MAX: usize = 512;
/// A node answering a peer's digest sends its own too, unless it sent that peer one within this time.
pub const DIGEST_EVERY: Duration = Duration::from_secs(60);
/// Digests a node answers per peer and hour: enough for restarts and reloads, few enough to bound a peer that asks
/// for the whole store again and again.
pub const DIGESTS_PER_HOUR: u64 = 10;
/// Sessions whose last shown note is remembered.
const MAX_SESSIONS: usize = 1024;
const DAY_MS: u64 = 24 * 3600 * 1000;

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
	m.lock().unwrap_or_else(|e| e.into_inner())
}

/// What became of a body from a peer.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct Taken {
	/// Notes kept.
	pub kept: usize,
	/// Removals applied.
	pub removed: usize,
	/// Notes and removals not kept, by reason.
	pub skipped: BTreeMap<&'static str, usize>,
	/// Older notes that went to make room.
	pub dropped: usize,
	/// The notes kept and removals applied, to pass on to this node's other peers.
	pub fresh: NotesBody,
}

impl Taken {
	fn skip(&mut self, why: &'static str) {
		*self.skipped.entry(why).or_default() += 1;
	}
}

/// A use counter, and for each local session the arrival number of the newest note it was shown and its last use.
type Marks = (u64, HashMap<SessionAddr, (u64, u64)>);

/// This node's notes.
pub struct Notes {
	me: String,
	store: Arc<Store>,
	/// One writer at a time: the caps are applied after each write.
	write: Mutex<()>,
	marks: Mutex<Marks>,
	/// When this node last sent each peer a digest.
	digests: Mutex<HashMap<String, Instant>>,
}

/// A removal as kept here.
fn removal(id: MsgId, gone_ms: u64) -> NoteRecord {
	NoteRecord {
		note: Note {
			id,
			project: String::new(),
			text: String::new(),
			node: String::new(),
			session: None,
			ts_ms: 0,
			signed: None,
		},
		gone_ms: Some(gone_ms),
		seq: 0,
	}
}

/// Newest first: `(ts_ms, id)` descending.
fn newest_first(a: &Note, b: &Note) -> std::cmp::Ordering {
	(b.ts_ms, b.id).cmp(&(a.ts_ms, a.id))
}

fn cap(n: u32) -> usize {
	n.min(NOTES_CAP_MAX) as usize
}

/// Why a note from the wire (or a new one here) cannot be kept, if it cannot.
pub fn check(n: &Note, now: u64) -> Result<(), &'static str> {
	let name = |s: &str| sc_config::is_name(s) && s.len() <= 64;
	if n.text.trim().is_empty() || n.text.len() > NOTE_TEXT_MAX {
		return Err("its text is empty or over 2048 bytes");
	}
	if n.project.len() > PROJECT_MAX || n.project.chars().any(sc_config::text::is_hidden) {
		return Err("its project key is over 512 bytes or not one plain line");
	}
	if !name(&n.node) {
		return Err("its node is not a node name");
	}
	if n.session
		.as_ref()
		.is_some_and(|s| !name(&s.node) || s.agent.chars().count() > 128 || s.id.chars().count() > 128)
	{
		return Err("its session is not a session address");
	}
	if n.ts_ms > now.saturating_add(MAX_SKEW_MS) {
		return Err("it is dated more than 5 minutes ahead");
	}
	Ok(())
}

/// The nodes this node sends notes to (DESIGN.md, Notes): reachable config peers outside groups whose `allow` has
/// `notes` and whose `NodeInfo.notes_from` names this node.
pub fn targets(me: &str, cfg: &Config, nodes: &[NodeStatus]) -> Vec<String> {
	if !cfg.notes.enabled {
		return Vec::new();
	}
	nodes
		.iter()
		.filter(|n| n.hops.is_some_and(|h| h > 0))
		.filter(|n| {
			cfg.peer(&n.info.name)
				.is_some_and(|p| p.group.is_none() && p.may(Permission::Notes))
		})
		.filter(|n| n.info.notes_from.iter().any(|x| x == me))
		.map(|n| n.info.name.clone())
		.collect()
}

/// Whether `from` may send notes here: a config peer outside groups whose `allow` has `notes`, while notes are on.
pub fn may_send(cfg: &Config, from: &str) -> bool {
	cfg.notes.enabled
		&& cfg
			.peer(from)
			.is_some_and(|p| p.group.is_none() && p.may(Permission::Notes))
}

/// `NodeInfo.notes_from` for `cfg`: the config peers outside groups allowed `notes`, none while notes are off.
pub fn notes_from(cfg: &Config) -> Vec<String> {
	cfg.peers
		.iter()
		.filter(|p| cfg.notes.enabled && p.group.is_none() && p.may(Permission::Notes))
		.map(|p| p.name.clone())
		.collect()
}

/// The project key of folder `cwd` on this machine; `None` unless `cwd` is an absolute path.
pub fn project_of(cwd: &str) -> Option<String> {
	let p = Path::new(cwd);
	p.is_absolute()
		.then(|| project_key(p, sc_config::home_dir().ok().as_deref()))
}

impl Notes {
	/// The notes of node `me`, kept in `store`.
	pub fn new(me: &str, store: Arc<Store>) -> Self {
		Self {
			me: me.into(),
			store,
			write: Mutex::new(()),
			marks: Mutex::default(),
			digests: Mutex::default(),
		}
	}

	/// Save a note written here; returns it and the notes that went to make room.
	pub fn add(
		&self,
		cfg: &NotesConfig,
		project: String,
		text: &str,
		session: Option<SessionAddr>,
	) -> Result<(Note, Vec<Note>)> {
		if !cfg.enabled {
			bail!("notes are off on this node: set `enabled = true` under [notes] in the config")
		}
		let note = Note {
			id: MsgId::random(),
			project,
			text: text.trim().to_string(),
			node: self.me.clone(),
			session,
			ts_ms: now_ms(),
			signed: None,
		};
		if let Err(why) = check(&note, note.ts_ms) {
			bail!("this note cannot be saved: {why}")
		}
		let _w = lock(&self.write);
		self.store.note_put(NoteRecord {
			note: note.clone(),
			gone_ms: None,
			seq: 0,
		})?;
		let dropped = self.tidy(cfg, note.ts_ms)?;
		if dropped.iter().any(|d| d.id == note.id) {
			bail!("the notes table is full of newer notes, so this one went at once: raise the caps under [notes]")
		}
		Ok((note, dropped))
	}

	/// Remove the live note whose id starts with `prefix`; returns the removal to send to the other nodes.
	pub fn remove(&self, cfg: &NotesConfig, prefix: &str) -> Result<NoteGone> {
		if !cfg.enabled {
			bail!("notes are off on this node: set `enabled = true` under [notes] in the config")
		}
		let prefix = prefix.trim().to_ascii_lowercase();
		if prefix.is_empty() || !prefix.chars().all(|c| c.is_ascii_hexdigit()) {
			bail!("{prefix:?} is not a note id: `shared-compute note ls --all` lists them")
		}
		let _w = lock(&self.write);
		let ids: Vec<MsgId> = self.store.notes_read(|m| {
			m.values()
				.filter(|r| r.gone_ms.is_none() && r.note.id.to_string().starts_with(&prefix))
				.map(|r| r.note.id)
				.collect()
		});
		let id = match ids[..] {
			[id] => id,
			[] => bail!("no note {prefix} here: `shared-compute note ls --all` lists them"),
			_ => bail!("{prefix} starts {} note ids: give more of it", ids.len()),
		};
		let now = now_ms();
		self.store.note_put(removal(id, now))?;
		self.tidy(cfg, now)?;
		Ok(NoteGone {
			id,
			ts_ms: now,
			node: self.me.clone(),
		})
	}

	/// Live notes, newest first: every one with `all`, else the whole mesh's and `project`'s; only those holding
	/// every term (case ignored).
	pub fn list(&self, project: Option<&str>, all: bool, terms: &[String]) -> Vec<Note> {
		let terms: Vec<String> = terms.iter().map(|t| t.to_lowercase()).collect();
		let mut v: Vec<Note> = self.store.notes_read(|m| {
			m.values()
				.filter(|r| r.gone_ms.is_none())
				.map(|r| &r.note)
				.filter(|n| all || n.project.is_empty() || Some(n.project.as_str()) == project)
				.filter(|n| {
					let hay = format!("{}\n{}", n.text, n.project).to_lowercase();
					terms.iter().all(|t| hay.contains(t.as_str()))
				})
				.cloned()
				.collect()
		});
		v.sort_by(newest_first);
		v
	}

	/// The notes hook `session` shows now (DESIGN.md, Notes, Sessions): on its first call the newest notes of
	/// `project`, later those that arrived since its last call; newest first, never its own, within
	/// [`HOOK_NOTES`] and [`HOOK_BYTES`].
	pub fn for_session(&self, session: &SessionAddr, project: &str) -> Vec<Note> {
		let mut marks = lock(&self.marks);
		let since = marks.1.get(session).map(|(seq, _)| *seq);
		let (mut fresh, top) = self.store.notes_read(|m| {
			let top = m.values().map(|r| r.seq).max().unwrap_or(0);
			let fresh: Vec<Note> = m
				.values()
				.filter(|r| r.gone_ms.is_none() && since.is_none_or(|s| r.seq > s))
				.filter(|r| r.note.project == project && r.note.session.as_ref() != Some(session))
				.map(|r| r.note.clone())
				.collect();
			(fresh, top)
		});
		fresh.sort_by(newest_first);
		let mut bytes = 0;
		let shown: Vec<Note> = fresh
			.into_iter()
			.take(HOOK_NOTES)
			.enumerate()
			.take_while(|(i, n)| {
				bytes += n.text.len();
				*i == 0 || bytes <= HOOK_BYTES
			})
			.map(|(_, n)| n)
			.collect();
		let (tick, map) = &mut *marks;
		*tick += 1;
		if map.len() >= MAX_SESSIONS && !map.contains_key(session) {
			let oldest = map.iter().min_by_key(|(_, (_, t))| *t).map(|(s, _)| s.clone());
			if let Some(s) = oldest {
				map.remove(&s);
			}
		}
		map.insert(session.clone(), (top, *tick));
		shown
	}

	/// Take a body from peer `from`, already allowed to send notes: its removals, then its notes. `quota` is asked
	/// once for each removal and note and says whether the peer's hourly allowance has room for it.
	pub fn take(&self, cfg: &NotesConfig, body: &NotesBody, mut quota: impl FnMut() -> bool) -> Result<Taken> {
		let now = now_ms();
		let mut t = Taken::default();
		let _w = lock(&self.write);
		for g in &body.gone {
			if !quota() {
				t.skip("over notes.per_peer_hour");
			} else if g.ts_ms > now.saturating_add(MAX_SKEW_MS) {
				t.skip("dated more than 5 minutes ahead");
			} else if self
				.store
				.notes_read(|m| m.get(&g.id).is_none_or(|r| r.gone_ms.is_none()))
			{
				// Kept from when this node learned it, so a removal dated long ago still holds its full time.
				self.store.note_put(removal(g.id, now))?;
				t.removed += 1;
				t.fresh.gone.push(g.clone());
			}
		}
		let mut new = HashSet::new();
		for n in &body.notes {
			if !quota() {
				t.skip("over notes.per_peer_hour");
			} else if let Err(why) = check(n, now) {
				t.skip(why);
			} else if !self.store.notes_read(|m| m.contains_key(&n.id)) {
				self.store.note_put(NoteRecord {
					note: n.clone(),
					gone_ms: None,
					seq: 0,
				})?;
				new.insert(n.id);
			}
		}
		for d in self.tidy(cfg, now)? {
			if new.remove(&d.id) {
				t.skip("older than every note a full table keeps");
			} else {
				t.dropped += 1;
			}
		}
		t.kept = new.len();
		t.fresh.notes = body.notes.iter().filter(|n| new.remove(&n.id)).cloned().collect();
		Ok(t)
	}

	/// A body with this node's digest.
	pub fn digest(&self) -> NotesBody {
		let digest = self.store.notes_read(|m| {
			let mut d = Digest::default();
			for r in m.values() {
				match r.gone_ms {
					Some(_) => d.gone.push(r.note.id),
					None => d.notes.push(r.note.id),
				}
			}
			d
		});
		NotesBody {
			digest: Some(digest),
			..Default::default()
		}
	}

	/// [`Notes::digest`] for `peer`, unless it was sent one within [`DIGEST_EVERY`] and `force` is off.
	pub fn digest_for(&self, peer: &str, force: bool) -> Option<NotesBody> {
		let mut sent = lock(&self.digests);
		if !force && sent.get(peer).is_some_and(|t| t.elapsed() < DIGEST_EVERY) {
			return None;
		}
		sent.insert(peer.to_string(), Instant::now());
		Some(self.digest())
	}

	/// Whether this node sent `peer` a digest since it started.
	pub fn digest_sent(&self, peer: &str) -> bool {
		lock(&self.digests).contains_key(peer)
	}

	/// Drop removals past their keep time, and notes past the caps (after the caps were lowered); returns the
	/// notes that went.
	pub fn expire(&self, cfg: &NotesConfig) -> Result<Vec<Note>> {
		let _w = lock(&self.write);
		self.tidy(cfg, now_ms())
	}

	/// What a node whose digest is `d` lacks: live notes it does not hold, and removals it does not hold as
	/// removals; in CBOR-encoded bodies of at most [`ANSWER_BYTES`] bytes.
	pub fn answer(&self, d: &Digest) -> Vec<NotesBody> {
		let held: HashSet<&MsgId> = d.notes.iter().chain(&d.gone).collect();
		let gone: HashSet<&MsgId> = d.gone.iter().collect();
		self.store.notes_read(|m| {
			let (mut out, mut cur, mut size) = (Vec::new(), NotesBody::default(), 0);
			for r in m.values() {
				let extra = match r.gone_ms {
					Some(_) if !gone.contains(&r.note.id) => 64,
					None if !held.contains(&r.note.id) => {
						let session = r
							.note
							.session
							.as_ref()
							.map_or(0, |s| s.node.len() + s.agent.len() + s.id.len());
						r.note.text.len() + r.note.project.len() + r.note.node.len() + session + 512
					}
					_ => continue,
				};
				if size > 0 && size + extra > ANSWER_BYTES {
					out.push(std::mem::take(&mut cur));
					size = 0;
				}
				match r.gone_ms {
					Some(ms) => cur.gone.push(NoteGone {
						id: r.note.id,
						ts_ms: ms,
						node: r.note.node.clone(),
					}),
					None => cur.notes.push(r.note.clone()),
				}
				size += extra;
			}
			if cur != NotesBody::default() {
				out.push(cur);
			}
			out
		})
	}

	/// Apply the caps: live notes past `per_project` in their project or past `total` go, oldest by `(ts_ms, id)`
	/// first; removals older than `tombstone_days` or past `tombstones` go, oldest first. Returns the notes that
	/// went.
	fn tidy(&self, cfg: &NotesConfig, now: u64) -> Result<Vec<Note>> {
		let cutoff = now.saturating_sub(cfg.tombstone_days.saturating_mul(DAY_MS));
		let (drop, forget) = self.store.notes_read(|m| {
			let mut live: Vec<&Note> = m.values().filter(|r| r.gone_ms.is_none()).map(|r| &r.note).collect();
			live.sort_by(|a, b| newest_first(a, b));
			let (mut per, mut kept, mut drop) = (HashMap::<&str, usize>::new(), 0, Vec::new());
			for n in live {
				let c = per.entry(n.project.as_str()).or_default();
				if *c >= cap(cfg.per_project) || kept >= cap(cfg.total) {
					drop.push(n.clone());
				} else {
					*c += 1;
					kept += 1;
				}
			}
			let mut gone: Vec<(u64, MsgId)> = m.values().filter_map(|r| Some((r.gone_ms?, r.note.id))).collect();
			gone.sort_by(|a, b| b.cmp(a));
			let mut forget: Vec<MsgId> = drop.iter().map(|n| n.id).collect();
			for (i, (ms, id)) in gone.into_iter().enumerate() {
				if i >= cap(cfg.tombstones) || ms <= cutoff {
					forget.push(id);
				}
			}
			(drop, forget)
		});
		self.store.notes_forget(&forget)?;
		Ok(drop)
	}
}

#[cfg(test)]
mod tests;
