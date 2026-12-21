//! Mesh notes on this node (DESIGN.md, Notes): what peers send, what goes to them, and the local API.

use crate::node::{Node, Quotas};
use sc_proto::api::ApiResponse;
use sc_proto::api::NodeStatus;
use sc_proto::codec::from_cbor;
use sc_proto::{Digest, NotesBody, SessionAddr, SessionInfo, kind};
use std::sync::Arc;
use std::time::Duration;
use tracing::{debug, info, warn};

const HOUR: Duration = Duration::from_secs(3600);
const MINUTE: Duration = Duration::from_secs(60);
/// Lines a minute that say what a peer's bodies lost, so that a flood does not move to the log.
const LOST_LINES_PER_MINUTE: u64 = 6;
/// Reasons with an allowance of their own each, so neither routine lines nor another reason can hide them.
const ALARMS: [&str; 3] = [
	"bad note signature",
	"over notes.per_peer_hour",
	"over signature check limit",
];

/// Whether a line about the notes `from` lost may be shown, and if so how many lines of its kind were not.
fn lost_line(q: &Quotas, from: &str, skipped: &std::collections::BTreeMap<&'static str, usize>) -> Option<u64> {
	let mut kinds: Vec<&'static str> = ALARMS.into_iter().filter(|a| skipped.contains_key(a)).collect();
	if kinds.is_empty() {
		kinds.push("notes-log");
	}
	// Every kind is counted, so each one's next line says what it missed.
	kinds
		.into_iter()
		.filter_map(|k| q.take_noting(from, k, MINUTE, (LOST_LINES_PER_MINUTE, u64::MAX), 0))
		.max()
}

fn error(e: impl std::fmt::Display) -> ApiResponse {
	ApiResponse::Error { message: e.to_string() }
}

/// The nodes this one knows, with `notes_signed` as [`sc_notes::Notes::recall_signers`] settles it.
fn known_nodes(node: &Node) -> Vec<NodeStatus> {
	let mut nodes = node.nodes();
	node.notes.recall_signers(&node.cfg(), &mut nodes);
	nodes
}

/// Reachable targets with whether each peer's signed `NodeInfo` announces `notes_signed`.
fn target_peers(node: &Node) -> Vec<(String, bool)> {
	let nodes = known_nodes(node);
	sc_notes::targets(&node.me, &node.cfg(), &nodes)
		.into_iter()
		.map(|name| {
			let signed = sc_notes::peer_signed(&nodes, &name).unwrap_or(false);
			(name, signed)
		})
		.collect()
}

/// Send `body` to `to`, stripping every newer field when `to` does not announce `notes_signed`.
fn send_notes(node: &Node, to: &str, peer_signed: bool, body: &NotesBody) {
	let legacy;
	let out = if peer_signed {
		body
	} else {
		legacy = sc_notes::for_legacy(body);
		if legacy == NotesBody::default() {
			return;
		}
		&legacy
	};
	node.send_bg(to, kind::NOTES, out, false);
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
	let nodes = known_nodes(node);
	let writer_auth = |writer: &str| sc_notes::writer_auth(&node.me, &node.key, &cfg, &nodes, writer);
	let per_hour = u64::from(cfg.notes.per_peer_hour);
	let quota = || node.quotas.take(from, "notes", HOUR, (per_hour, u64::MAX), 0);
	let sig_quota = || {
		node.quotas
			.take(from, "notes-sig", MINUTE, (sc_notes::PROOFS_PER_MINUTE, u64::MAX), 0)
	};
	match node.notes.take(&cfg.notes, from, &b, writer_auth, quota, sig_quota) {
		Ok(t) => {
			if t.skipped.is_empty() {
				debug!(
					from = %from,
					kept = t.kept,
					removed = t.removed,
					upgraded = t.upgraded,
					dropped = t.dropped,
					"notes taken"
				);
			} else if let Some(hidden) = lost_line(&node.quotas, from, &t.skipped) {
				info!(
					from = %from,
					kept = t.kept,
					removed = t.removed,
					upgraded = t.upgraded,
					skipped = t.skipped.values().sum::<usize>(),
					why = ?t.skipped,
					lines_not_shown = hidden,
					"notes not kept"
				);
			} else {
				debug!(from = %from, skipped = t.skipped.values().sum::<usize>(), why = ?t.skipped, "notes not kept");
			}
			// Passed on at once, so a note crosses a chain of peers; each node passes on only what was new to it.
			if t.fresh != NotesBody::default() {
				for (to, peer_signed) in target_peers(node).into_iter().filter(|(t, _)| t != from) {
					send_notes(node, &to, peer_signed, &t.fresh);
				}
			}
		}
		Err(e) => warn!(from = %from, "notes not stored: {e:#}"),
	}
	// Answered once this peer's `NodeInfo` has arrived, so that we know whether it reads proofs; held till then.
	if let Some(d) = b.digest {
		match sc_notes::peer_signed(&nodes, from) {
			Some(peer_signed) => answer_digest(node, from, &d, peer_signed, &nodes),
			None => node.notes.hold_digest(from, d),
		}
	}
}

/// Answer `from`'s digest within the hourly cap, and send it this node's own unless it got one lately.
fn answer_digest(node: &Node, from: &str, d: &Digest, peer_signed: bool, nodes: &[NodeStatus]) {
	if !node
		.quotas
		.take(from, "notes-digest", HOUR, (sc_notes::DIGESTS_PER_HOUR, u64::MAX), 0)
	{
		return;
	}
	for a in node
		.notes
		.answer(d, peer_signed, |w| sc_notes::signs(&node.me, nodes, w))
	{
		send_notes(node, from, peer_signed, &a);
	}
	if let Some(mine) = node.notes.digest_for(from, false) {
		send_notes(node, from, peer_signed, &mine);
	}
}

/// Send `peer` this node's digest, when it takes notes from this node (`force`: even when it got one lately).
pub(crate) fn sync(node: &Node, peer: &str, force: bool) {
	if let Some((_, peer_signed)) = target_peers(node).into_iter().find(|(t, _)| t == peer)
		&& let Some(d) = node.notes.digest_for(peer, force)
	{
		send_notes(node, peer, peer_signed, &d);
	}
}

/// Send every peer that takes notes from this node its digest (after a config reload).
pub(crate) fn sync_all(node: &Node) {
	for (t, peer_signed) in target_peers(node) {
		if let Some(d) = node.notes.digest_for(&t, true) {
			send_notes(node, &t, peer_signed, &d);
		}
	}
}

/// Every 5 seconds: a digest to each peer that came to take notes from this node without coming up again (its
/// `NodeInfo` changed after a reload there), and an answer to each held digest whose sender's `NodeInfo` arrived;
/// every hour, and at the start, removals past their keep time go.
pub(crate) async fn housekeeping(node: Arc<Node>) {
	const TICK: Duration = Duration::from_secs(5);
	let mut tick = 0u64;
	loop {
		if tick.is_multiple_of(HOUR.as_secs() / TICK.as_secs()) {
			let (n, cfg) = (node.clone(), node.cfg());
			let _ = tokio::task::spawn_blocking(move || n.notes.expire(&cfg.notes)).await;
		}
		for (t, peer_signed) in target_peers(&node) {
			if !node.notes.digest_sent(&t)
				&& let Some(d) = node.notes.digest_for(&t, true)
			{
				send_notes(&node, &t, peer_signed, &d);
			}
		}
		let (cfg, nodes) = (node.cfg(), known_nodes(&node));
		let known = |p: &str| sc_notes::peer_signed(&nodes, p);
		for (peer, d) in node
			.notes
			.ready_digests(|p| !sc_notes::may_send(&cfg, p) || known(p).is_some())
		{
			if sc_notes::may_send(&cfg, &peer)
				&& let Some(peer_signed) = known(&peer)
			{
				answer_digest(&node, &peer, &d, peer_signed, &nodes);
			}
		}
		tokio::time::sleep(TICK).await;
		tick += 1;
	}
}

/// Send a new note or removal (with its writer proof for peers announcing `notes_signed`) to every target peer.
fn spread(node: &Node, body: &NotesBody) {
	for (t, peer_signed) in target_peers(node) {
		send_notes(node, &t, peer_signed, body);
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
		Ok((note, mut dropped, body)) => {
			spread(node, &body);
			// A note this node does not show is not printed as dropped either.
			let nodes = known_nodes(node);
			dropped.retain(|n| n.signed == Some(true) || !sc_notes::signs(&node.me, &nodes, &n.node));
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
	let nodes = known_nodes(node);
	ApiResponse::Notes {
		notes: node
			.notes
			.list(project.as_deref(), all, terms, |w| sc_notes::signs(&node.me, &nodes, w)),
		project: project.unwrap_or_default(),
	}
}

/// `NoteRm`.
pub(crate) fn remove(node: &Node, id: &str) -> ApiResponse {
	match node.notes.remove(&node.cfg().notes, id) {
		Ok((_gone, body)) => {
			spread(node, &body);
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
	let nodes = known_nodes(node);
	match sc_notes::project_of(&s.cwd) {
		Some(p) => node
			.notes
			.for_session(&addr, &p, |w| sc_notes::signs(&node.me, &nodes, w)),
		None => Vec::new(),
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn no_kind_of_lost_notes_line_hides_another() {
		let q = Quotas::default();
		let why = |r: &[&'static str]| r.iter().map(|r| (*r, 1)).collect();
		let (routine, quota, bad) = (
			why(&["dated more than 5 minutes ahead"]),
			why(&["over notes.per_peer_hour"]),
			why(&["bad note signature"]),
		);
		for _ in 0..LOST_LINES_PER_MINUTE {
			assert!(lost_line(&q, "b", &routine).is_some() && lost_line(&q, "b", &quota).is_some());
		}
		assert_eq!((lost_line(&q, "b", &routine), lost_line(&q, "b", &quota)), (None, None));
		assert_eq!(lost_line(&q, "b", &bad), Some(0), "a bad signature is shown past both");
		assert_eq!(lost_line(&q, "c", &routine), Some(0), "per peer");
	}
}
