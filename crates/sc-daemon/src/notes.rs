//! Mesh notes on this node (DESIGN.md, Notes): what peers send, what goes to them, and the local API.

use crate::node::Node;
use sc_proto::api::ApiResponse;
use sc_proto::codec::from_cbor;
use sc_proto::{NotesBody, SessionAddr, SessionInfo, kind};
use std::sync::Arc;
use std::time::Duration;
use tracing::{debug, info, warn};

const HOUR: Duration = Duration::from_secs(3600);

fn error(e: impl std::fmt::Display) -> ApiResponse {
	ApiResponse::Error { message: e.to_string() }
}

fn targets(node: &Node) -> Vec<String> {
	sc_notes::targets(&node.me, &node.cfg(), &node.nodes())
}

/// A `NOTES` body from `from`, the origin of its signed envelope.
pub(crate) fn deliver(node: &Node, from: &str, body: &[u8]) {
	let cfg = node.cfg();
	if !sc_notes::may_send(&cfg, from) {
		debug!(from = %from, "refused notes from a node this one takes none from");
		return;
	}
	let b: NotesBody = match from_cbor(body) {
		Ok(b) => b,
		Err(e) => return debug!(from = %from, "unreadable notes: {e}"),
	};
	let per_hour = u64::from(cfg.notes.per_peer_hour);
	let quota = || node.quotas.take(from, "notes", HOUR, (per_hour, u64::MAX), 0);
	match node.notes.take(&cfg.notes, &b, quota) {
		Ok(t) => {
			if t.skipped.is_empty() {
				debug!(from = %from, kept = t.kept, removed = t.removed, dropped = t.dropped, "notes taken");
			} else {
				info!(from = %from, kept = t.kept, removed = t.removed, skipped = t.skipped.len(), "notes not kept");
			}
			// Passed on at once, so a note crosses a chain of peers; each node passes on only what was new to it.
			if t.fresh != NotesBody::default() {
				for to in targets(node).into_iter().filter(|t| t != from) {
					node.send_bg(&to, kind::NOTES, &t.fresh, false);
				}
			}
		}
		Err(e) => warn!(from = %from, "notes not stored: {e:#}"),
	}
	// A node sends a digest only to a peer it takes notes from, so the sender takes the answer, whether or not its
	// new `NodeInfo` has arrived here yet. Bounded per peer.
	if let Some(d) = &b.digest
		&& node
			.quotas
			.take(from, "notes-digest", HOUR, (sc_notes::DIGESTS_PER_HOUR, u64::MAX), 0)
	{
		for a in node.notes.answer(d) {
			node.send_bg(from, kind::NOTES, &a, false);
		}
		if let Some(mine) = node.notes.digest_for(from, false) {
			node.send_bg(from, kind::NOTES, &mine, false);
		}
	}
}

/// Send `peer` this node's digest, when it takes notes from this node (`force`: even when it got one lately).
pub(crate) fn sync(node: &Node, peer: &str, force: bool) {
	if targets(node).iter().any(|t| t == peer)
		&& let Some(d) = node.notes.digest_for(peer, force)
	{
		node.send_bg(peer, kind::NOTES, &d, false);
	}
}

/// Send every peer that takes notes from this node its digest (after a config reload).
pub(crate) fn sync_all(node: &Node) {
	for t in targets(node) {
		sync(node, &t, true);
	}
}

/// Every 5 seconds: a digest to each peer that came to take notes from this node without coming up again (its
/// `NodeInfo` changed after a reload there); every hour, and at the start, removals past their keep time go.
pub(crate) async fn housekeeping(node: Arc<Node>) {
	const TICK: Duration = Duration::from_secs(5);
	let mut tick = 0u64;
	loop {
		if tick.is_multiple_of(HOUR.as_secs() / TICK.as_secs()) {
			let (n, cfg) = (node.clone(), node.cfg());
			let _ = tokio::task::spawn_blocking(move || n.notes.expire(&cfg.notes)).await;
		}
		for t in targets(&node) {
			if !node.notes.digest_sent(&t) {
				sync(&node, &t, true);
			}
		}
		tokio::time::sleep(TICK).await;
		tick += 1;
	}
}

/// Send a new note or removal to every peer that takes notes from this node.
fn spread(node: &Node, body: &NotesBody) {
	for t in targets(node) {
		node.send_bg(&t, kind::NOTES, body, false);
	}
}

/// `NoteAdd`.
pub(crate) fn add(node: &Node, text: &str, cwd: Option<&str>, from: Option<SessionAddr>) -> ApiResponse {
	let cfg = node.cfg();
	let project = match cwd.map(|c| (c, sc_notes::project_of(c))) {
		None => String::new(),
		Some((_, Some(p))) => p,
		Some((c, None)) => return error(format!("{c:?} is not an absolute path: give the project's folder")),
	};
	match node.notes.add(&cfg.notes, project, text, from) {
		Ok((note, dropped)) => {
			spread(
				node,
				&NotesBody {
					notes: vec![note.clone()],
					..Default::default()
				},
			);
			ApiResponse::NoteSaved { note, dropped }
		}
		Err(e) => error(format!("{e:#}")),
	}
}

/// `NoteList`.
pub(crate) fn list(node: &Node, cwd: Option<&str>, all: bool, terms: &[String]) -> ApiResponse {
	if !node.cfg().notes.enabled {
		return error("notes are off on this node: set `enabled = true` under [notes] in the config");
	}
	let project = cwd.and_then(sc_notes::project_of);
	ApiResponse::Notes {
		notes: node.notes.list(project.as_deref(), all, terms),
		project: project.unwrap_or_default(),
	}
}

/// `NoteRm`.
pub(crate) fn remove(node: &Node, id: &str) -> ApiResponse {
	match node.notes.remove(&node.cfg().notes, id) {
		Ok(gone) => {
			spread(
				node,
				&NotesBody {
					gone: vec![gone],
					..Default::default()
				},
			);
			ApiResponse::Ok
		}
		Err(e) => error(format!("{e:#}")),
	}
}

/// The notes a registering session's hook shows: none while notes are off.
pub(crate) fn for_session(node: &Node, s: &SessionInfo) -> Vec<sc_proto::Note> {
	if !node.cfg().notes.enabled {
		return Vec::new();
	}
	let addr = SessionAddr {
		node: node.me.clone(),
		agent: s.agent.clone(),
		id: s.id.clone(),
	};
	match sc_notes::project_of(&s.cwd) {
		Some(p) => node.notes.for_session(&addr, &p),
		None => Vec::new(),
	}
}
