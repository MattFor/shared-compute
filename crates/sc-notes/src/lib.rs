//! Mesh notes (DESIGN.md, Notes): the project key, the caps and removals of the notes table, writer proofs and
//! coalescing, catch-up, and which sessions see which notes. The daemon decides who may send and sends what this
//! crate returns.

use anyhow::{Result, bail};
use sc_config::{Config, NOTES_CAP_MAX, NotesConfig, Permission};
use sc_proto::api::NodeStatus;
use sc_proto::{
	Digest, Identity, MAX_SKEW_MS, MsgId, NOTE_TEXT_MAX, Note, NoteGone, NoteProof, NotesBody, PROOF_MAX_DIGESTS,
	PublicKey, SessionAddr, gone_digest, note_digest, now_ms, strip_for_legacy,
};
use sc_store::{NoteRecord, ProofId, Store};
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
/// Unsealed own proofs that trigger coalescing into proofs of up to [`PROOF_MAX_DIGESTS`] digests.
pub const COALESCE_AT: usize = 8;
/// A full-size proof with fewer surviving items than this is treated as sparse and repacked on the next coalesce.
pub const PROOF_REPACK_MIN: usize = 64;
/// Most writer proofs inspected and verified in one [`NotesBody`] (and packed into one catch-up answer body).
pub const PROOFS_PER_BODY: usize = 64;
/// Most composite signature checks one peer may trigger per minute across live traffic and catch-ups.
pub const PROOFS_PER_MINUTE: u64 = 128;
/// Sessions whose last shown note is remembered.
const MAX_SESSIONS: usize = 1024;
const DAY_MS: u64 = 24 * 3600 * 1000;

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
	m.lock().unwrap_or_else(|e| e.into_inner())
}

fn valid_name(s: &str) -> bool {
	sc_config::is_name(s) && s.len() <= 64
}

/// What this node knows about a note or removal's claimed writer (from its own peer table and signed `NodeInfo`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum WriterAuth {
	/// Known own peer (or this node itself), with its pinned identity key and whether it must sign.
	Known {
		/// Pinned identity key from this node's config peer table (or this node's own key).
		key: PublicKey,
		/// True unless this node holds the writer's own signed `NodeInfo` with `notes_signed = false`.
		must_sign: bool,
	},
	/// Not in this node's own peer table (unknown, group member, introduced-only, or without `notes`).
	Refused(&'static str),
}

/// What became of a body from a peer.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct Taken {
	/// New notes kept.
	pub kept: usize,
	/// Removals applied.
	pub removed: usize,
	/// Existing unsigned notes or removals upgraded to verified signed ones.
	pub upgraded: usize,
	/// Notes, removals and proofs not kept, by reason.
	pub skipped: BTreeMap<&'static str, usize>,
	/// Older notes that went to make room.
	pub dropped: usize,
	/// Fresh notes, removals and proofs to pass on to this node's other peers.
	pub fresh: NotesBody,
}

impl Taken {
	fn skip(&mut self, why: &'static str) {
		self.skip_n(why, 1);
	}

	fn skip_n(&mut self, why: &'static str, n: usize) {
		if n > 0 {
			*self.skipped.entry(why).or_default() += n;
		}
	}
}

/// A use counter, and for each local session the arrival number of the newest note it was shown and its last use.
type Marks = (u64, HashMap<SessionAddr, (u64, u64)>);

/// This node's notes.
pub struct Notes {
	identity: Arc<Identity>,
	store: Arc<Store>,
	/// One writer at a time: caps, proofs and coalescing are applied atomically per write.
	write: Mutex<()>,
	marks: Mutex<Marks>,
	/// When this node last sent each peer a digest.
	digests: Mutex<HashMap<String, Instant>>,
	/// The newest digest of each peer whose `NodeInfo` had not arrived, to answer once it does.
	held_digests: Mutex<HashMap<String, Digest>>,
	/// Passes over the whole store, for the tests that bound what a peer can make this node do.
	#[cfg(test)]
	passes: std::sync::atomic::AtomicUsize,
}

/// A removal as kept here: `note.node` and `note.ts_ms` keep the remover's signed claim; `gone_ms` is when this
/// node learned it (for local expiry).
fn removal(g: &NoteGone, learned_ms: u64) -> NoteRecord {
	NoteRecord {
		note: Note {
			id: g.id,
			project: String::new(),
			text: String::new(),
			node: g.node.clone(),
			session: None,
			ts_ms: g.ts_ms,
			signed: None,
		},
		gone_ms: Some(learned_ms),
		seq: 0,
	}
}

/// Each held record's [`NoteRecord::digest`], as the store indexes it.
type Digests = HashMap<MsgId, [u8; 32]>;

/// The writer and digest of a held record; `None` for a removal without a remover's name (from an older node).
fn record_digest<'a>(r: &'a NoteRecord, ds: &Digests) -> Option<(&'a str, [u8; 32])> {
	ds.get(&r.note.id).map(|d| (r.note.node.as_str(), *d))
}

/// Newest first: `(ts_ms, id)` descending.
fn newest_first(a: &Note, b: &Note) -> std::cmp::Ordering {
	(b.ts_ms, b.id).cmp(&(a.ts_ms, a.id))
}

fn cap(n: u32) -> usize {
	n.min(NOTES_CAP_MAX) as usize
}

/// All `(writer, digest)` pairs covered by `proofs`.
fn covered_digests(proofs: &HashMap<ProofId, NoteProof>) -> HashSet<(&str, [u8; 32])> {
	let mut out = HashSet::new();
	for p in proofs.values() {
		for d in p.iter_digests() {
			out.insert((p.node.as_str(), d));
		}
	}
	out
}

/// Chosen proof per `(writer, digest)`.
type ProofChoice = HashMap<(String, [u8; 32]), ProofId>;

/// A small set of stored proofs covering every held record that has one: proofs taken in order of how many held
/// records they cover (then size, then id), each kept only if it covers one not yet covered. One pass, so a writer
/// that sends a proof per note costs linear time, not quadratic. Returns the chosen proof per `(writer, digest)`,
/// how many held records chose each kept proof, and how many held records each proof covers.
fn best_proofs<'a>(
	notes: &HashMap<MsgId, NoteRecord>,
	proofs: impl IntoIterator<Item = (&'a ProofId, &'a NoteProof)>,
	ds: &Digests,
) -> (ProofChoice, HashMap<ProofId, usize>, HashMap<ProofId, usize>) {
	let held: HashSet<(&str, [u8; 32])> = notes.values().filter_map(|r| record_digest(r, ds)).collect();
	let mut ranked: Vec<(usize, usize, ProofId, &NoteProof)> = proofs
		.into_iter()
		.filter_map(|(pid, p)| {
			let hits = p
				.iter_digests()
				.filter(|d| held.contains(&(p.node.as_str(), *d)))
				.count();
			(hits > 0).then_some((hits, p.digest_count(), *pid, p))
		})
		.collect();
	ranked.sort_unstable_by(|a, b| b.0.cmp(&a.0).then(b.1.cmp(&a.1)).then(a.2.cmp(&b.2)));
	let hits = ranked.iter().map(|(h, _, pid, _)| (*pid, *h)).collect();
	let mut chosen: ProofChoice = HashMap::new();
	let mut counts: HashMap<ProofId, usize> = HashMap::new();
	for (_, _, pid, p) in ranked {
		let mut n = 0;
		for d in p.iter_digests() {
			if held.contains(&(p.node.as_str(), d)) {
				chosen.entry((p.node.clone(), d)).or_insert_with(|| {
					n += 1;
					pid
				});
			}
		}
		if n > 0 {
			counts.insert(pid, n);
		}
	}
	(chosen, counts, hits)
}

/// Why a note from the wire (or a new one here) cannot be kept, if it cannot.
pub fn check(n: &Note, now: u64) -> Result<(), &'static str> {
	if n.text.trim().is_empty() || n.text.len() > NOTE_TEXT_MAX {
		return Err("its text is empty or over 2048 bytes");
	}
	if n.project.len() > PROJECT_MAX || n.project.chars().any(sc_config::text::is_hidden) {
		return Err("its project key is over 512 bytes or not one plain line");
	}
	if !valid_name(&n.node) {
		return Err("its node is not a node name");
	}
	if n.session
		.as_ref()
		.is_some_and(|s| !valid_name(&s.node) || s.agent.chars().count() > 128 || s.id.chars().count() > 128)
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

/// Whether `peer`'s own signed `NodeInfo` has been received and announces `notes_signed`; `None` until its
/// `NodeInfo` arrives.
pub fn peer_signed(nodes: &[NodeStatus], peer: &str) -> Option<bool> {
	nodes
		.iter()
		.find(|n| n.info.name == peer && (n.info.seq > 0 || n.info.ts_ms > 0))
		.map(|n| n.info.notes_signed)
}

/// Whether `writer` is this node or announces `notes_signed` in its own signed `NodeInfo`: a held note of such a
/// writer without a proof is neither shown nor passed on.
pub fn signs(me: &str, nodes: &[NodeStatus], writer: &str) -> bool {
	writer == me || peer_signed(nodes, writer) == Some(true)
}

/// Decide whether this node accepts notes and removals naming `writer`, and whether they must carry a valid
/// signature from `writer`'s key in this node's config peer table.
pub fn writer_auth(me: &str, my_key: &PublicKey, cfg: &Config, nodes: &[NodeStatus], writer: &str) -> WriterAuth {
	if writer == me {
		return WriterAuth::Known {
			key: my_key.clone(),
			must_sign: true,
		};
	}
	let Some(peer) = cfg
		.peer(writer)
		.filter(|p| p.group.is_none() && p.may(Permission::Notes))
	else {
		return WriterAuth::Refused("writer is not an own notes peer");
	};
	// Only accept unsigned items when this node holds the writer's own signed `NodeInfo` showing `notes_signed = false`.
	let must_sign = match peer_signed(nodes, writer) {
		Some(false) => false,
		Some(true) | None => true,
	};
	WriterAuth::Known {
		key: peer.key.clone(),
		must_sign,
	}
}

/// The project key of folder `cwd` on this machine; `None` unless `cwd` is an absolute path.
pub fn project_of(cwd: &str) -> Option<String> {
	let p = Path::new(cwd);
	p.is_absolute()
		.then(|| project_key(p, sc_config::home_dir().ok().as_deref()))
}

/// Strip every newer wire field when sending to a node that does not announce `notes_signed`.
pub fn for_legacy(body: &NotesBody) -> NotesBody {
	strip_for_legacy(body)
}

impl Notes {
	/// The notes of the node identified by `identity`, kept in `store`.
	pub fn new(identity: Arc<Identity>, store: Arc<Store>) -> Self {
		Self {
			identity,
			store,
			write: Mutex::new(()),
			marks: Mutex::default(),
			digests: Mutex::default(),
			held_digests: Mutex::default(),
			#[cfg(test)]
			passes: Default::default(),
		}
	}

	/// Count a pass over the whole store (tests only).
	fn pass(&self) {
		#[cfg(test)]
		self.passes.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
	}

	/// Remember when each own `notes` peer in `nodes` last announced `notes_signed`, across restarts, and count a
	/// peer whose `NodeInfo` here is no newer than that as signing: a relay can replay an older one. A newer
	/// `NodeInfo` without it (the peer went back to an older build) stands.
	pub fn recall_signers(&self, cfg: &Config, nodes: &mut [NodeStatus]) {
		for info in nodes.iter_mut().map(|n| &mut n.info) {
			let own = |p: &sc_config::PeerConfig| p.group.is_none() && p.may(Permission::Notes);
			if info.ts_ms > 0 && cfg.peer(&info.name).is_some_and(own) {
				let seen = info.notes_signed.then_some(info.ts_ms);
				info.notes_signed |= info.ts_ms <= self.store.note_signed_at(&info.name, seen);
			}
		}
	}

	/// Sign the notes and removals this node wrote without a proof (before it signed), once, in batches of up to
	/// [`PROOF_MAX_DIGESTS`]. A removal kept without a remover's name becomes this node's own first: any notes peer
	/// may remove any note, and only a named removal reaches a node that checks proofs. Returns how many were signed.
	pub fn sign_own(&self) -> Result<usize> {
		let _w = lock(&self.write);
		let me = &self.identity.name;
		let unnamed: Vec<NoteRecord> = self.store.notes_read(|m| {
			m.values()
				.filter(|r| r.gone_ms.is_some() && r.note.node.is_empty())
				.cloned()
				.collect()
		});
		for mut r in unnamed {
			(r.note.node, r.note.ts_ms) = (me.clone(), r.gone().ts_ms);
			self.store.note_replace(r)?;
		}
		let mut unsigned: Vec<[u8; 32]> = self.store.notes_and_proofs_read(|m, proofs, ds| {
			let covered = covered_digests(proofs);
			m.values()
				.filter_map(|r| record_digest(r, ds))
				.filter(|(node, d)| *node == me.as_str() && !covered.contains(&(*node, *d)))
				.map(|(_, d)| d)
				.collect()
		});
		unsigned.sort_unstable();
		unsigned.dedup();
		if unsigned.is_empty() {
			return Ok(0);
		}
		for chunk in unsigned.chunks(PROOF_MAX_DIGESTS) {
			let proof = NoteProof::sign(&self.identity, chunk)?;
			self.store.note_proof_put(proof)?;
		}
		let _ = self.gc_proofs()?;
		Ok(unsigned.len())
	}

	/// Save a note written here; returns it, any notes that went to make room, and the signed body to send peers.
	pub fn add(
		&self,
		cfg: &NotesConfig,
		project: String,
		text: &str,
		session: Option<SessionAddr>,
	) -> Result<(Note, Vec<Note>, NotesBody)> {
		if !cfg.enabled {
			bail!("notes are off on this node: set `enabled = true` under [notes] in the config")
		}
		let note = Note {
			id: MsgId::random(),
			project,
			text: text.trim().to_string(),
			node: self.identity.name.clone(),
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
		let dropped = self.tidy_notes(cfg, note.ts_ms)?;
		if dropped.iter().any(|d| d.id == note.id) {
			let _ = self.gc_proofs()?;
			bail!("the notes table is full of newer notes, so this one went at once: raise the caps under [notes]")
		}
		let proofs = self.sign_new_item(note_digest(&note))?;
		let body = NotesBody {
			notes: vec![note.clone()],
			proofs,
			..Default::default()
		};
		let mut api_note = note;
		api_note.signed = Some(true);
		Ok((api_note, dropped, body))
	}

	/// Remove the live note whose id starts with `prefix`; returns the removal and the signed body to send peers.
	pub fn remove(&self, cfg: &NotesConfig, prefix: &str) -> Result<(NoteGone, NotesBody)> {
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
		let gone = NoteGone {
			id,
			ts_ms: now,
			node: self.identity.name.clone(),
		};
		self.store.note_put(removal(&gone, now))?;
		self.tidy_notes(cfg, now)?;
		let proofs = self.sign_new_item(gone_digest(&gone))?;
		let body = NotesBody {
			gone: vec![gone.clone()],
			proofs,
			..Default::default()
		};
		Ok((gone, body))
	}

	/// Live notes this node shows, each with whether a verified proof covers it: one without a proof only while
	/// `signs` is false for its writer.
	fn shown<'a>(
		m: &'a HashMap<MsgId, NoteRecord>,
		proofs: &'a HashMap<ProofId, NoteProof>,
		ds: &'a Digests,
		signs: impl Fn(&str) -> bool + 'a,
	) -> impl Iterator<Item = (&'a NoteRecord, bool)> {
		let covered = covered_digests(proofs);
		m.values()
			.filter(|r| r.gone_ms.is_none())
			.map(move |r| (r, record_digest(r, ds).is_some_and(|k| covered.contains(&k))))
			.filter(move |(r, signed)| *signed || !signs(&r.note.node))
	}

	/// Live notes, newest first: every one with `all`, else the whole mesh's and `project`'s; only those holding
	/// every term (case ignored). Each returned note has [`Note::signed`] set from its verified writer proof; one
	/// without a proof shows only while `signs` is false for its writer ([`signs`]).
	pub fn list(&self, project: Option<&str>, all: bool, terms: &[String], signs: impl Fn(&str) -> bool) -> Vec<Note> {
		let terms: Vec<String> = terms.iter().map(|t| t.to_lowercase()).collect();
		let mut v: Vec<Note> = self.store.notes_and_proofs_read(|m, proofs, ds| {
			Self::shown(m, proofs, ds, signs)
				.filter(|(r, _)| all || r.note.project.is_empty() || Some(r.note.project.as_str()) == project)
				.filter(|(r, _)| {
					let hay = format!("{}\n{}", r.note.text, r.note.project).to_lowercase();
					terms.iter().all(|t| hay.contains(t.as_str()))
				})
				.map(|(r, signed)| Note {
					signed: Some(signed),
					..r.note.clone()
				})
				.collect()
		});
		v.sort_by(newest_first);
		v
	}

	/// The notes hook `session` shows now (DESIGN.md, Notes, Sessions): on its first call the newest notes of
	/// `project`, later those that arrived since its last call; newest first, never its own, within
	/// [`HOOK_NOTES`] and [`HOOK_BYTES`]; as [`Notes::list`] shows them.
	pub fn for_session(&self, session: &SessionAddr, project: &str, signs: impl Fn(&str) -> bool) -> Vec<Note> {
		let mut marks = lock(&self.marks);
		let since = marks.1.get(session).map(|(seq, _)| *seq);
		let (mut fresh, top) = self.store.notes_and_proofs_read(|m, proofs, ds| {
			let top = m.values().map(|r| r.seq).max().unwrap_or(0);
			let fresh: Vec<Note> = Self::shown(m, proofs, ds, signs)
				.filter(|(r, _)| since.is_none_or(|s| r.seq > s))
				.filter(|(r, _)| r.note.project == project && r.note.session.as_ref() != Some(session))
				.map(|(r, signed)| Note {
					signed: Some(signed),
					..r.note.clone()
				})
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

	/// Take a body from peer `from`, already allowed to send notes. Work is paid for before it is done: each note and
	/// removal spends one `quota` before it is hashed (the first refusal ends the rest), and each proof that is
	/// malformed, not held here, or held but of no use to this body spends one `sig_quota` before any store read (that
	/// unit also pays its signature check); at most [`PROOFS_PER_BODY`] proofs are looked at. A body that spends
	/// nothing costs no pass over the store, and one that writes nothing costs one.
	pub fn take(
		&self,
		cfg: &NotesConfig,
		from: &str,
		body: &NotesBody,
		writer_auth: impl Fn(&str) -> WriterAuth,
		mut quota: impl FnMut() -> bool,
		mut sig_quota: impl FnMut() -> bool,
	) -> Result<Taken> {
		let now = now_ms();
		let mut t = Taken::default();

		// Notes and removals in body order, each paid for before it is hashed.
		let items = body.gone.len() + body.notes.len();
		let mut admitted = 0;
		while admitted < items && quota() {
			admitted += 1;
		}
		t.skip_n("over notes.per_peer_hour", items - admitted);
		let gone = &body.gone[..admitted.min(body.gone.len())];
		let notes = &body.notes[..admitted.saturating_sub(body.gone.len())];

		// Proofs a cheap look refuses. A writer this node does not know costs nothing: in a mesh where not every
		// node lists every other, a peer passes such proofs on in good faith.
		let mut over_proof_limit = body.proofs.len() > PROOFS_PER_BODY;
		let mut known: Vec<(&NoteProof, PublicKey)> = Vec::new();
		for p in body.proofs.iter().take(PROOFS_PER_BODY) {
			let bad = if !valid_name(&p.node) {
				"malformed note proof"
			} else {
				match writer_auth(&p.node) {
					WriterAuth::Refused(why) => {
						t.skip(why);
						continue;
					}
					WriterAuth::Known { .. } if !p.structure_valid() => "malformed note proof",
					WriterAuth::Known { key, .. } if !key.is_legacy() => {
						known.push((p, key));
						continue;
					}
					WriterAuth::Known { .. } => "bad note signature",
				}
			};
			t.skip(bad);
			if !sig_quota() {
				over_proof_limit = true;
				break;
			}
		}
		if admitted == 0 && known.is_empty() {
			return Ok(t);
		}

		// Hash what was paid for: each item once, then each proof's id.
		let gone_digests: Vec<Option<[u8; 32]>> = gone
			.iter()
			.map(|g| (!g.node.is_empty() && valid_name(&g.node)).then(|| gone_digest(g)))
			.collect();
		let note_digests: Vec<Option<[u8; 32]>> = notes
			.iter()
			.map(|n| check(n, now).is_ok().then(|| note_digest(n)))
			.collect();
		let mut body_candidates: HashSet<(String, [u8; 32])> = HashSet::new();
		for (g, d) in gone.iter().zip(&gone_digests) {
			if let Some(d) = d
				&& g.ts_ms <= now.saturating_add(MAX_SKEW_MS)
			{
				body_candidates.insert((g.node.clone(), *d));
			}
		}
		for (n, d) in notes.iter().zip(&note_digests) {
			if let Some(d) = d {
				body_candidates.insert((n.node.clone(), *d));
			}
		}
		// The first copy of a held proof that covers an item of this body is free; any other pays one unit first.
		let mut verified_digests: HashMap<(String, [u8; 32]), ProofId> = HashMap::new();
		let mut to_check: Vec<(&NoteProof, PublicKey, ProofId)> = Vec::new();
		let mut seen_pids: HashSet<ProofId> = HashSet::new();
		for (p, key) in known {
			let pid = p.id();
			let first = seen_pids.insert(pid);
			let held = self.store.note_has_proof(&pid);
			if first && held && p.iter_digests().any(|d| body_candidates.contains(&(p.node.clone(), d))) {
				for d in p.iter_digests() {
					verified_digests.insert((p.node.clone(), d), pid);
				}
				continue;
			}
			if !sig_quota() {
				over_proof_limit = true;
				t.skip("over signature check limit");
				break;
			}
			if first && !held {
				to_check.push((p, key, pid));
			}
		}
		if admitted == 0 && to_check.is_empty() {
			return Ok(t);
		}

		let _w = lock(&self.write);
		// Existing store coverage, for relevance and proof lookups: the one pass every paid body costs.
		self.pass();
		let (existing_choice, existing_hits, existing_unsigned, store_digests) =
			self.store.notes_and_proofs_read(|m, proofs, ds| {
				let (choice, _, hits) = best_proofs(m, proofs, ds);
				let mut unsigned: HashMap<(String, [u8; 32]), MsgId> = HashMap::new();
				for r in m.values() {
					if let Some((node, d)) = record_digest(r, ds)
						&& !choice.contains_key(&(node.to_string(), d))
					{
						unsigned.insert((node.to_string(), d), r.note.id);
					}
				}
				let mut by_dig: HashMap<(String, [u8; 32]), ProofId> = HashMap::new();
				for (pid, p) in proofs {
					for d in p.iter_digests() {
						by_dig.entry((p.node.clone(), d)).or_insert(*pid);
					}
				}
				(choice, hits, unsigned, by_dig)
			});

		// Verify the paid proofs that cover an item of this body or an unsigned held one, or that merge held proofs:
		// they replace two or more and cover more held records than each. A proof that merely touches larger ones
		// would be dropped at once, and one that is no larger could be re-signed for ever to churn the store.
		let mut verified_new: HashMap<ProofId, NoteProof> = HashMap::new();
		let mut failed_digests: HashSet<(String, [u8; 32])> = HashSet::new();
		for (p, key, pid) in to_check {
			let mut matches_body = false;
			let mut matches_unsigned = false;
			let mut hits = 0;
			let mut distinct_existing: HashSet<ProofId> = HashSet::new();
			for d in p.iter_digests() {
				let k = (p.node.clone(), d);
				if body_candidates.contains(&k) {
					matches_body = true;
				}
				if existing_unsigned.contains_key(&k) {
					matches_unsigned = true;
					hits += 1;
				}
				if let Some(&old) = existing_choice.get(&k) {
					distinct_existing.insert(old);
					hits += 1;
				}
			}
			let merges = distinct_existing.len() >= 2
				&& distinct_existing
					.iter()
					.all(|q| existing_hits.get(q).is_some_and(|&h| hits > h));
			if !matches_body && !matches_unsigned && !merges {
				continue;
			}
			match p.verify(&key) {
				Ok(()) => {
					for d in p.iter_digests() {
						verified_digests.insert((p.node.clone(), d), pid);
					}
					verified_new.insert(pid, p.clone());
				}
				Err(_) => {
					t.skip("bad note signature");
					for d in p.iter_digests() {
						failed_digests.insert((p.node.clone(), d));
					}
				}
			}
		}

		let find_proof = |writer: &str, d: [u8; 32]| -> Option<ProofId> {
			let k = (writer.to_string(), d);
			verified_digests
				.get(&k)
				.or_else(|| existing_choice.get(&k))
				.or_else(|| store_digests.get(&k))
				.copied()
		};

		// Apply removals first, so a removal always beats its note even in the same body.
		let mut seen_gone: HashSet<MsgId> = HashSet::new();
		let mut fresh_gone: Vec<(NoteGone, Option<[u8; 32]>)> = Vec::new();
		for (g, dig) in gone.iter().zip(gone_digests) {
			if g.ts_ms > now.saturating_add(MAX_SKEW_MS) {
				t.skip("dated more than 5 minutes ahead");
				continue;
			}
			let writer = if g.node.is_empty() {
				from
			} else if valid_name(&g.node) {
				&g.node
			} else {
				t.skip("its node is not a node name");
				continue;
			};
			let must_sign = match writer_auth(writer) {
				WriterAuth::Known { must_sign, .. } => must_sign,
				WriterAuth::Refused(why) => {
					t.skip(why);
					continue;
				}
			};
			let pid = dig.and_then(|d| find_proof(writer, d));
			if pid.is_none() {
				if dig.is_some_and(|d| failed_digests.contains(&(writer.to_string(), d))) {
					t.skip("bad note signature");
					continue;
				}
				if must_sign {
					t.skip(if over_proof_limit {
						"over signature check limit"
					} else {
						"missing or bad note signature"
					});
					continue;
				}
			}
			if !seen_gone.insert(g.id) {
				continue;
			}
			let norm = NoteGone {
				id: g.id,
				ts_ms: g.ts_ms,
				node: writer.to_string(),
			};
			let state = self.store.notes_and_proofs_read(|m, _, ds| {
				m.get(&g.id).map(|r| {
					let signed =
						record_digest(r, ds).is_some_and(|(w, d)| existing_choice.contains_key(&(w.to_string(), d)));
					(r.gone_ms, r.seq, signed)
				})
			});
			match state {
				None | Some((None, _, _)) => {
					// Kept from when this node learned it, so a removal dated long ago still holds its full time.
					self.store.note_put(removal(&norm, now))?;
					t.removed += 1;
					fresh_gone.push((norm, dig));
				}
				Some((Some(learned), seq, false)) if pid.is_some() => {
					let mut rec = removal(&norm, learned);
					rec.seq = seq;
					self.store.note_replace(rec)?;
					t.upgraded += 1;
					fresh_gone.push((norm, dig));
				}
				Some((Some(_), _, _)) => {}
			}
		}

		// Apply live notes.
		let mut new_notes: HashMap<MsgId, (Note, [u8; 32])> = HashMap::new();
		let mut upgraded_notes: Vec<(Note, [u8; 32])> = Vec::new();
		let mut seen_notes: HashSet<MsgId> = HashSet::new();
		for (raw, d) in notes.iter().zip(note_digests) {
			let mut n = raw.clone();
			n.signed = None;
			let Some(d) = d else {
				if let Err(why) = check(&n, now) {
					t.skip(why);
				}
				continue;
			};
			let must_sign = match writer_auth(&n.node) {
				WriterAuth::Known { must_sign, .. } => must_sign,
				WriterAuth::Refused(why) => {
					t.skip(why);
					continue;
				}
			};
			let pid = find_proof(&n.node, d);
			if pid.is_none() {
				if failed_digests.contains(&(n.node.clone(), d)) {
					t.skip("bad note signature");
					continue;
				}
				if must_sign {
					t.skip(if over_proof_limit {
						"over signature check limit"
					} else {
						"missing or bad note signature"
					});
					continue;
				}
			}
			if !seen_notes.insert(n.id) {
				continue;
			}
			let state = self.store.notes_and_proofs_read(|m, _, ds| {
				m.get(&n.id).map(|r| {
					let signed = record_digest(r, ds)
						.is_some_and(|(w, dig)| existing_choice.contains_key(&(w.to_string(), dig)));
					(r.gone_ms.is_some(), r.seq, signed)
				})
			});
			match state {
				None => {
					self.store.note_put(NoteRecord {
						note: n.clone(),
						gone_ms: None,
						seq: 0,
					})?;
					new_notes.insert(n.id, (n, d));
				}
				Some((false, seq, false)) => {
					if pid.is_some() {
						let rec = NoteRecord {
							note: n.clone(),
							gone_ms: None,
							seq,
						};
						// Hidden while its writer signs: a new arrival number, so the hooks show it once.
						if must_sign {
							self.store.note_put(rec)?;
						} else {
							self.store.note_replace(rec)?;
						}
						t.upgraded += 1;
						upgraded_notes.push((n, d));
					}
				}
				Some(_) => {}
			}
		}

		// A body that wrote nothing needs no more passes over the store.
		if fresh_gone.is_empty() && new_notes.is_empty() && upgraded_notes.is_empty() && verified_new.is_empty() {
			return Ok(t);
		}
		for d in self.tidy_notes(cfg, now)? {
			if new_notes.remove(&d.id).is_some() {
				t.skip("older than every note a full table keeps");
			} else {
				t.dropped += 1;
			}
		}

		// Keep only the verified proofs the choice below takes, decided before any is written.
		let (dropped_proofs, choice) = self.keep_proofs(&verified_new)?;
		let kept_new_pids: HashSet<ProofId> = verified_new
			.keys()
			.filter(|pid| self.store.note_has_proof(pid))
			.copied()
			.collect();
		// So do held notes that a proof alone shows now.
		let rewritten: HashSet<MsgId> = upgraded_notes.iter().map(|(n, _)| n.id).collect();
		let mut shown: HashSet<MsgId> = HashSet::new();
		for p in kept_new_pids.iter().filter_map(|pid| verified_new.get(pid)) {
			if matches!(writer_auth(&p.node), WriterAuth::Known { must_sign: true, .. }) {
				shown.extend(
					p.iter_digests()
						.filter_map(|d| existing_unsigned.get(&(p.node.clone(), d)))
						.filter(|id| !rewritten.contains(*id)),
				);
			}
		}
		for id in shown {
			let live = self
				.store
				.notes_read(|m| m.get(&id).filter(|r| r.gone_ms.is_none()).cloned());
			if let Some(r) = live {
				self.store.note_put(r)?;
			}
		}

		// Pass on what is new here and still held, each item with the proof this node kept for it: the proof it
		// came with may have given way to a larger one.
		let mut fresh_pids: HashSet<ProofId> = HashSet::new();
		let mut ordered_pids: Vec<ProofId> = Vec::new();
		let mut want_pid = |pid: ProofId| {
			if fresh_pids.insert(pid) {
				ordered_pids.push(pid);
			}
		};
		let kept_proof = |writer: &str, d: [u8; 32]| choice.get(&(writer.to_string(), d)).copied();
		let held = |id: &MsgId, gone: bool| {
			self.store
				.notes_read(|m| m.get(id).is_some_and(|r| r.gone_ms.is_some() == gone))
		};
		let had_item_upgrades = !upgraded_notes.is_empty() || !fresh_gone.is_empty();
		for (g, d) in fresh_gone {
			if held(&g.id, true) {
				if let Some(pid) = d.and_then(|d| kept_proof(&g.node, d)) {
					want_pid(pid);
				}
				t.fresh.gone.push(g);
			}
		}
		t.kept = new_notes.len();
		for raw in notes {
			if let Some((n, d)) = new_notes.remove(&raw.id) {
				if let Some(pid) = kept_proof(&n.node, d) {
					want_pid(pid);
				}
				t.fresh.notes.push(n);
			}
		}
		for (n, d) in upgraded_notes {
			if held(&n.id, false) {
				if let Some(pid) = kept_proof(&n.node, d) {
					want_pid(pid);
				}
				t.fresh.notes.push(n);
			}
		}
		// Coalescing-only proofs that replaced older proofs (or upgraded unsigned held items) pass on once too.
		for pid in &kept_new_pids {
			if let Some(p) = verified_new.get(pid) {
				let newly_covered = p
					.iter_digests()
					.filter(|d| existing_unsigned.contains_key(&(p.node.clone(), *d)))
					.count();
				if newly_covered > 0 && !had_item_upgrades {
					t.upgraded += newly_covered;
				}
				if !dropped_proofs.is_empty() || newly_covered > 0 {
					want_pid(*pid);
				}
			}
		}
		self.store.notes_and_proofs_read(|_, proofs, _| {
			for pid in ordered_pids {
				if let Some(p) = proofs.get(&pid) {
					t.fresh.proofs.push(p.clone());
				}
			}
		});
		Ok(t)
	}

	/// A body with this node's digest (including which held items lack a writer proof).
	pub fn digest(&self) -> NotesBody {
		let digest = self.store.notes_and_proofs_read(|m, proofs, ds| {
			let covered = covered_digests(proofs);
			let mut d = Digest::default();
			for r in m.values() {
				let signed = record_digest(r, ds).is_some_and(|k| covered.contains(&k));
				match r.gone_ms {
					Some(_) => {
						d.gone.push(r.note.id);
						if !signed {
							d.unsigned_gone.push(r.note.id);
						}
					}
					None => {
						d.notes.push(r.note.id);
						if !signed {
							d.unsigned.push(r.note.id);
						}
					}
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

	/// Keep `peer`'s digest until its `NodeInfo` arrives: one for each peer, the newest.
	pub fn hold_digest(&self, peer: &str, d: Digest) {
		lock(&self.held_digests).insert(peer.to_string(), d);
	}

	/// Take out the held digests of the peers for which `ready` is true.
	pub fn ready_digests(&self, ready: impl Fn(&str) -> bool) -> Vec<(String, Digest)> {
		let mut held = lock(&self.held_digests);
		let peers: Vec<String> = held.keys().filter(|p| ready(p)).cloned().collect();
		peers
			.into_iter()
			.filter_map(|p| held.remove(&p).map(|d| (p, d)))
			.collect()
	}

	/// Whether this node sent `peer` a digest since it started.
	pub fn digest_sent(&self, peer: &str) -> bool {
		lock(&self.digests).contains_key(peer)
	}

	/// Drop removals past their keep time, notes past the caps (after the caps were lowered), and unused proofs;
	/// returns the notes that went.
	pub fn expire(&self, cfg: &NotesConfig) -> Result<Vec<Note>> {
		let _w = lock(&self.write);
		let drop = self.tidy_notes(cfg, now_ms())?;
		let _ = self.gc_proofs()?;
		Ok(drop)
	}

	/// What a node whose digest is `d` lacks: live notes it does not hold, removals it does not hold as removals,
	/// and (when `peer_signed`) signed versions of items `d` holds unsigned; in CBOR-encoded bodies of at most
	/// [`ANSWER_BYTES`] bytes and [`PROOFS_PER_BODY`] proofs. A note or removal without a proof goes only while
	/// `signs` is false for its writer ([`signs`]).
	pub fn answer(&self, d: &Digest, peer_signed: bool, signs: impl Fn(&str) -> bool) -> Vec<NotesBody> {
		let held: HashSet<&MsgId> = d.notes.iter().chain(&d.gone).collect();
		let gone: HashSet<&MsgId> = d.gone.iter().collect();
		let need_note_proof: HashSet<&MsgId> = if peer_signed {
			d.unsigned.iter().collect()
		} else {
			HashSet::new()
		};
		let need_gone_proof: HashSet<&MsgId> = if peer_signed {
			d.unsigned_gone.iter().collect()
		} else {
			HashSet::new()
		};

		enum Item {
			Live(Note),
			Gone(NoteGone),
		}

		self.store.notes_and_proofs_read(|m, proofs, ds| {
			let (chosen, _, _) = best_proofs(m, proofs, ds);
			let mut items: Vec<(Option<ProofId>, Item)> = Vec::new();
			for r in m.values() {
				let pid = record_digest(r, ds).and_then(|(w, dig)| chosen.get(&(w.to_string(), dig)).copied());
				match r.gone_ms {
					Some(_) => {
						if peer_signed && r.note.node.is_empty() {
							continue;
						}
						let want = !gone.contains(&r.note.id)
							|| (peer_signed && pid.is_some() && need_gone_proof.contains(&r.note.id));
						if !want || (pid.is_none() && signs(&r.note.node)) {
							continue;
						}
						let mut g = r.gone();
						if !peer_signed {
							g.node.clear();
						}
						items.push((peer_signed.then_some(pid).flatten(), Item::Gone(g)));
					}
					None => {
						let want = !held.contains(&r.note.id)
							|| (peer_signed && pid.is_some() && need_note_proof.contains(&r.note.id));
						if !want || (pid.is_none() && signs(&r.note.node)) {
							continue;
						}
						let mut n = r.note.clone();
						n.signed = None;
						items.push((peer_signed.then_some(pid).flatten(), Item::Live(n)));
					}
				}
			}
			// Group items sharing a proof together so each proof travels in the fewest bodies.
			items.sort_by_key(|a| a.0);

			let mut out = Vec::new();
			let mut cur = NotesBody::default();
			let mut cur_pids: HashSet<ProofId> = HashSet::new();
			let mut cur_est = 32usize;
			for (pid, item) in items {
				let item_est = match &item {
					Item::Gone(g) => g.node.len() + 64,
					Item::Live(n) => {
						let session = n
							.session
							.as_ref()
							.map_or(0, |s| s.node.len() + s.agent.len() + s.id.len());
						n.text.len() + n.project.len() + n.node.len() + session + 256
					}
				};
				let need_proof = pid.filter(|p| !cur_pids.contains(p)).and_then(|p| proofs.get(&p));
				let proof_est = need_proof.map_or(0, |p| p.node.len() + p.digests.len() + p.sig.len() + 64);
				let would_overflow = (need_proof.is_some() && cur.proofs.len() >= PROOFS_PER_BODY)
					|| cur_est + item_est + proof_est > ANSWER_BYTES;
				if cur != NotesBody::default() && would_overflow {
					out.push(std::mem::take(&mut cur));
					cur_pids.clear();
					cur_est = 32;
				}
				let added_proof = if let Some(p) = pid {
					if cur_pids.insert(p) {
						if let Some(proof) = proofs.get(&p) {
							cur.proofs.push(proof.clone());
							cur_est += proof.node.len() + proof.digests.len() + proof.sig.len() + 64;
							true
						} else {
							false
						}
					} else {
						false
					}
				} else {
					false
				};
				let is_gone = matches!(item, Item::Gone(_));
				match item {
					Item::Gone(g) => cur.gone.push(g),
					Item::Live(n) => cur.notes.push(n),
				}
				cur_est += item_est;
				// Verify exact CBOR size near the boundary so no body ever exceeds ANSWER_BYTES.
				if cur_est > ANSWER_BYTES.saturating_sub(32 << 10)
					&& sc_proto::codec::to_cbor(&cur).is_ok_and(|b| b.len() > ANSWER_BYTES)
					&& (cur.notes.len() + cur.gone.len() > 1)
				{
					let popped = if is_gone {
						cur.gone.pop().map(Item::Gone)
					} else {
						cur.notes.pop().map(Item::Live)
					};
					let popped_proof = if added_proof { cur.proofs.pop() } else { None };
					out.push(std::mem::take(&mut cur));
					cur_pids.clear();
					cur_est = 32;
					if let Some(p) = pid
						&& let Some(proof) = popped_proof.or_else(|| proofs.get(&p).cloned())
					{
						cur_pids.insert(p);
						cur_est += proof.node.len() + proof.digests.len() + proof.sig.len() + 64;
						cur.proofs.push(proof);
					}
					if let Some(item) = popped {
						match item {
							Item::Gone(g) => cur.gone.push(g),
							Item::Live(n) => cur.notes.push(n),
						}
						cur_est += item_est;
					}
				}
			}
			if cur != NotesBody::default() {
				out.push(cur);
			}
			out
		})
	}

	/// Sign one new local item, coalescing this node's unsealed/sparse proofs once there are [`COALESCE_AT`] of them.
	fn sign_new_item(&self, new_digest: [u8; 32]) -> Result<Vec<NoteProof>> {
		let me = &self.identity.name;
		let (small_pids, unsealed_digests) = self.store.notes_and_proofs_read(|m, proofs, ds| {
			let (chosen, counts, _) = best_proofs(m, proofs, ds);
			let sealed: HashSet<ProofId> = proofs
				.iter()
				.filter(|(pid, p)| {
					p.node == *me
						&& p.digest_count() == PROOF_MAX_DIGESTS
						&& counts.get(*pid).copied().unwrap_or(0) >= PROOF_REPACK_MIN
				})
				.map(|(pid, _)| *pid)
				.collect();
			let small_pids: Vec<ProofId> = proofs
				.iter()
				.filter(|(pid, p)| p.node == *me && !sealed.contains(*pid))
				.map(|(pid, _)| *pid)
				.collect();
			let mut digests: Vec<[u8; 32]> = Vec::new();
			if small_pids.len() + 1 >= COALESCE_AT {
				for r in m.values() {
					if let Some((node, d)) = record_digest(r, ds)
						&& node == me.as_str()
					{
						let in_sealed = chosen
							.get(&(node.to_string(), d))
							.is_some_and(|pid| sealed.contains(pid));
						if !in_sealed {
							digests.push(d);
						}
					}
				}
				digests.push(new_digest);
				digests.sort_unstable();
				digests.dedup();
			}
			(small_pids, digests)
		});
		let out = if !unsealed_digests.is_empty() {
			let mut created = Vec::new();
			for chunk in unsealed_digests.chunks(PROOF_MAX_DIGESTS) {
				let proof = NoteProof::sign(&self.identity, chunk)?;
				self.store.note_proof_put(proof.clone())?;
				created.push(proof);
			}
			let created_ids: HashSet<ProofId> = created.iter().map(NoteProof::id).collect();
			let forget: Vec<ProofId> = small_pids
				.into_iter()
				.filter(|pid| !created_ids.contains(pid))
				.collect();
			self.store.note_proofs_forget(&forget)?;
			created
		} else {
			let proof = NoteProof::sign(&self.identity, &[new_digest])?;
			self.store.note_proof_put(proof.clone())?;
			vec![proof]
		};
		let _ = self.gc_proofs()?;
		Ok(out)
	}

	/// Drop any stored proof no longer selected by [`best_proofs`]; returns the forgotten ids and the proof kept for
	/// each held record that has one.
	fn gc_proofs(&self) -> Result<(Vec<ProofId>, ProofChoice)> {
		self.keep_proofs(&HashMap::new())
	}

	/// [`Notes::gc_proofs`] with `new` verified proofs not yet held taking part in the choice: only those chosen are
	/// written, so none is written and forgotten at once.
	fn keep_proofs(&self, new: &HashMap<ProofId, NoteProof>) -> Result<(Vec<ProofId>, ProofChoice)> {
		self.pass();
		let (unused, choice, keep) = self.store.notes_and_proofs_read(|m, proofs, ds| {
			let fresh = new.iter().filter(|(pid, _)| !proofs.contains_key(*pid));
			let (choice, active, _) = best_proofs(m, proofs.iter().chain(fresh.clone()), ds);
			let unused: Vec<ProofId> = proofs
				.keys()
				.filter(|pid| !active.contains_key(*pid))
				.copied()
				.collect();
			let keep: Vec<NoteProof> = fresh
				.filter(|(pid, _)| active.contains_key(*pid))
				.map(|(_, p)| p.clone())
				.collect();
			(unused, choice, keep)
		});
		for p in keep {
			self.store.note_proof_put(p)?;
		}
		if !unused.is_empty() {
			self.store.note_proofs_forget(&unused)?;
		}
		Ok((unused, choice))
	}

	/// Apply the caps: live notes past `per_project` in their project or past `total` go, oldest by `(ts_ms, id)`
	/// first; removals older than `tombstone_days` or past `tombstones` go, oldest first. Returns the notes that
	/// went (with [`Note::signed`] set).
	fn tidy_notes(&self, cfg: &NotesConfig, now: u64) -> Result<Vec<Note>> {
		let cutoff = now.saturating_sub(cfg.tombstone_days.saturating_mul(DAY_MS));
		self.pass();
		let (drop, forget) = self.store.notes_and_proofs_read(|m, proofs, ds| {
			let covered = covered_digests(proofs);
			let mut live: Vec<&NoteRecord> = m.values().filter(|r| r.gone_ms.is_none()).collect();
			live.sort_by(|a, b| newest_first(&a.note, &b.note));
			let (mut per, mut kept, mut drop) = (HashMap::<&str, usize>::new(), 0, Vec::new());
			for r in live {
				let c = per.entry(r.note.project.as_str()).or_default();
				if *c >= cap(cfg.per_project) || kept >= cap(cfg.total) {
					drop.push(Note {
						signed: Some(record_digest(r, ds).is_some_and(|k| covered.contains(&k))),
						..r.note.clone()
					});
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
