//! Mesh notes between daemons in one process (DESIGN.md, Notes): writer proofs, relayed forgeries, older nodes,
//! startup re-signing, catch-up, removals, rate limits, and a full set at the caps. Bare mesh nodes stand in for a
//! group member, an older node, a peer without the right, a malicious relay and a flooding peer.

#![allow(clippy::unwrap_used)]

use sc_client::Client;
use sc_config::{Config, DialSpec, GroupConfig, Paths, PeerConfig, Permission};
use sc_mesh::{Mesh, MeshEvent};
use sc_proto::api::{ApiRequest, ApiResponse};
use sc_proto::codec::{from_cbor, to_cbor};
use sc_proto::{
	Chat, ChatTarget, Dest, Digest, Heartbeat, Identity, MsgId, NOTE_TEXT_MAX, NodeInfo, Note, NoteGone, NoteProof,
	NotesBody, PeerRef, PublicKey, SessionAddr, SessionInfo, gone_digest, kind, note_digest, now_ms,
};
use sc_store::{NoteRecord, Store};
use serde::Deserialize;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::{mpsc, watch};

const WAIT: Duration = Duration::from_secs(30);
use Permission::{Introduce, Message, Notes};

struct Home {
	name: &'static str,
	paths: Paths,
	key: PublicKey,
	dir: tempfile::TempDir,
}

impl Home {
	fn new(name: &'static str) -> Self {
		let dir = tempfile::tempdir().unwrap();
		let paths = Paths::from_home(dir.path());
		paths.ensure().unwrap();
		let key = sc_config::load_or_create_identity(&paths, name).unwrap().public();
		Self { name, paths, key, dir }
	}

	fn identity(&self) -> Identity {
		sc_config::load_or_create_identity(&self.paths, self.name).unwrap()
	}

	fn peer(&self, allow: &[Permission], dial: bool) -> PeerConfig {
		PeerConfig {
			allow: allow.to_vec(),
			dial: dial.then(|| DialSpec::Unix(self.paths.link_socket().display().to_string())),
			..PeerConfig::new(self.name, self.key.clone())
		}
	}

	fn config(&self, peers: Vec<PeerConfig>) -> Config {
		let mut c = Config {
			name: self.name.into(),
			peers,
			..Default::default()
		};
		c.mesh.gossip_s = 1;
		c.env.path = std::env::var("PATH").unwrap_or_default();
		c.jobs.probe_tools = vec![];
		c.presence.source = "none".into();
		c.network.metered = "no".into();
		c
	}

	async fn ask(&self, req: ApiRequest) -> ApiResponse {
		let mut c = Client::connect(&self.paths, false, Duration::ZERO).await.unwrap();
		tokio::time::timeout(WAIT, c.request(&req))
			.await
			.expect("the daemon answers")
			.unwrap()
	}

	async fn start(&self) -> tokio::task::JoinHandle<anyhow::Result<()>> {
		let task = tokio::spawn(sc_daemon::run(self.paths.clone(), false));
		until(&format!("{} to answer", self.name), async || {
			let Ok(mut c) = Client::connect(&self.paths, false, Duration::ZERO).await else {
				return false;
			};
			let r = tokio::time::timeout(Duration::from_secs(1), c.request(&ApiRequest::Status)).await;
			matches!(r, Ok(Ok(ApiResponse::Status(_))))
		})
		.await;
		task
	}

	async fn stop(&self, task: tokio::task::JoinHandle<anyhow::Result<()>>) {
		assert!(matches!(self.ask(ApiRequest::Shutdown).await, ApiResponse::Ok));
		tokio::time::timeout(WAIT, task).await.unwrap().unwrap().unwrap();
	}

	/// Every live note held here, newest first.
	async fn notes(&self) -> Vec<Note> {
		let req = ApiRequest::NoteList {
			cwd: None,
			all: true,
			terms: vec![],
		};
		match self.ask(req).await {
			ApiResponse::Notes { notes, .. } => notes,
			other => panic!("{other:?}"),
		}
	}

	/// The texts of every live note held here, newest first.
	async fn held(&self) -> Vec<String> {
		self.notes().await.into_iter().map(|n| n.text).collect()
	}

	async fn add(&self, text: &str, cwd: Option<&str>, from: Option<SessionAddr>) -> Note {
		let req = ApiRequest::NoteAdd {
			text: text.into(),
			cwd: cwd.map(String::from),
			from_session: from,
		};
		match self.ask(req).await {
			ApiResponse::NoteSaved { note, dropped } if dropped.is_empty() => note,
			other => panic!("{other:?}"),
		}
	}

	/// The note texts a hook of session `id` in folder `cwd` shows now.
	async fn shown(&self, id: &str, cwd: &str) -> Vec<String> {
		let req = ApiRequest::Register {
			session: SessionInfo {
				node: self.name.into(),
				agent: "tester".into(),
				id: id.into(),
				cwd: cwd.into(),
				hooks: true,
				..Default::default()
			},
			activity: None,
			pane: None,
			hint: None,
			person: false,
			notes: true,
			reason: None,
			model: None,
			background: 0,
			worked: false,
		};
		match self.ask(req).await {
			ApiResponse::Registered { notes, .. } => notes.into_iter().map(|n| n.text).collect(),
			other => panic!("{other:?}"),
		}
	}

	/// Until this node sees `node` online, taking notes from `takes` (`None`: from nobody).
	async fn sees(&self, node: &str, takes: Option<&str>) {
		until(&format!("{} to see {node}", self.name), async || {
			match self.ask(ApiRequest::Nodes).await {
				ApiResponse::Nodes { nodes } => nodes.iter().any(|n| {
					n.online
						&& n.info.name == node
						&& n.hops.is_some()
						&& takes.map_or(n.info.notes_from.is_empty(), |t| {
							n.info.notes_from.iter().any(|x| x == t)
						})
				}),
				_ => false,
			}
		})
		.await;
	}
}

async fn until(what: &str, mut f: impl AsyncFnMut() -> bool) {
	let deadline = tokio::time::Instant::now() + WAIT;
	while tokio::time::Instant::now() < deadline {
		if f().await {
			return;
		}
		tokio::time::sleep(Duration::from_millis(50)).await;
	}
	panic!("timed out waiting for {what}");
}

/// a–b–c in a line: a and c link only to b (each lists the other's key in its peer table, with no direct link). A
/// note reaches both others, passed on by b even while a is offline, a hook shows it once, a signed removal goes
/// everywhere, and c, offline meanwhile, catches up and does not bring the removed note back.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn notes_reach_every_own_node_and_a_returning_one_catches_up() {
	let (a, b, c) = (Home::new("a"), Home::new("b"), Home::new("c"));
	let both = [Message, Notes];
	a.config(vec![b.peer(&both, true), c.peer(&both, false)])
		.save(&a.paths)
		.unwrap();
	b.config(vec![a.peer(&both, false), c.peer(&both, false)])
		.save(&b.paths)
		.unwrap();
	c.config(vec![b.peer(&both, true), a.peer(&both, false)])
		.save(&c.paths)
		.unwrap();
	let tb = b.start().await;
	let (ta, tc) = (a.start().await, c.start().await);
	for (h, o) in [(&a, "b"), (&b, "a"), (&b, "c"), (&c, "b")] {
		h.sees(o, Some(h.name)).await;
	}
	let proj = a.dir.path().join("app");
	std::fs::create_dir_all(&proj).unwrap();
	let proj = proj.display().to_string();
	let writer = SessionAddr {
		node: "a".into(),
		agent: "tester".into(),
		id: "s-a".into(),
	};
	let n1 = a.add("build with --locked", Some(&proj), Some(writer)).await;
	assert_eq!(n1.signed, Some(true));
	for h in [&b, &c] {
		until(&format!("{} to hold the note", h.name), async || {
			h.held().await == ["build with --locked"]
		})
		.await;
		assert_eq!(h.notes().await[0].signed, Some(true));
	}
	assert_eq!(
		b.shown("s-b", &proj).await,
		["build with --locked"],
		"a session's start shows it"
	);
	assert!(b.shown("s-b", &proj).await.is_empty(), "once");
	assert!(b.shown("s-other", "/").await.is_empty(), "only in its project");
	assert!(
		a.shown("s-a", &proj).await.is_empty(),
		"never to the session that wrote it"
	);

	// c goes away; meanwhile a writes a whole-mesh note, b removes n1, and a ALSO goes offline before c returns so
	// b alone must pass on a's signed note and b's signed removal to c.
	c.stop(tc).await;
	a.add("every machine keeps UTC", None, None).await;
	assert!(matches!(
		b.ask(ApiRequest::NoteRm {
			id: n1.id.to_string()[..8].into()
		})
		.await,
		ApiResponse::Ok
	));
	for h in [&a, &b] {
		until(&format!("{} to hold only the new note", h.name), async || {
			h.held().await == ["every machine keeps UTC"]
		})
		.await;
	}
	a.stop(ta).await;
	let tc = c.start().await;
	until("c to catch up from b alone while a is offline", async || {
		c.held().await == ["every machine keeps UTC"]
	})
	.await;
	assert_eq!(c.notes().await[0].signed, Some(true));
	// Bring a back; a newer note from c reaches a and b, and a removal on a crosses b to c at once.
	let ta = a.start().await;
	a.sees("b", Some("a")).await;
	let back = c.add("c is back", None, None).await;
	for h in [&a, &b] {
		until(&format!("{} to get c's note", h.name), async || {
			h.held().await == ["c is back", "every machine keeps UTC"]
		})
		.await;
	}
	assert!(matches!(
		a.ask(ApiRequest::NoteRm {
			id: back.id.to_string()
		})
		.await,
		ApiResponse::Ok
	));
	until("c to drop its note removed on a", async || {
		c.held().await == ["every machine keeps UTC"]
	})
	.await;
	c.stop(tc).await;
	a.stop(ta).await;
	b.stop(tb).await;
}

/// Two running daemons granted `notes` one after the other, each re-reading its config: the later one gets the
/// notes the earlier one already held.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn granting_notes_on_running_nodes_syncs_what_they_hold() {
	let (a, b) = (Home::new("a"), Home::new("b"));
	let cfg = |h: &Home, other: &Home, allow: &[Permission], dial: bool| h.config(vec![other.peer(allow, dial)]);
	cfg(&a, &b, &[Message], true).save(&a.paths).unwrap();
	cfg(&b, &a, &[Message], false).save(&b.paths).unwrap();
	let tb = b.start().await;
	let ta = a.start().await;
	a.sees("b", None).await;
	a.add("kept before the grant", None, None).await;
	for (h, other, dial) in [(&a, &b, true), (&b, &a, false)] {
		cfg(h, other, &[Message, Notes], dial).save(&h.paths).unwrap();
		assert!(matches!(h.ask(ApiRequest::Reload).await, ApiResponse::Ok));
	}
	until("b to get a's older note", async || {
		b.held().await == ["kept before the grant"]
	})
	.await;
	assert_eq!(b.notes().await[0].signed, Some(true));
	a.stop(ta).await;
	b.stop(tb).await;
}

/// A bare mesh node linked to `a`, publishing chosen `NodeInfo` fields.
struct Bare {
	mesh: Mesh,
	rx: mpsc::Receiver<MeshEvent>,
	store: Arc<Store>,
	info: watch::Sender<NodeInfo>,
	_hb: watch::Sender<Heartbeat>,
}

impl Bare {
	async fn start(h: &Home, a: &Home, notes_from: &[&str]) -> Self {
		Self::start_with(h, a, notes_from, false, Vec::new()).await
	}

	async fn start_with(h: &Home, a: &Home, notes_from: &[&str], notes_signed: bool, introduce: Vec<PeerRef>) -> Self {
		let id = Arc::new(h.identity());
		let store = Arc::new(Store::open(&h.paths).unwrap());
		let (info, info_rx) = watch::channel(NodeInfo {
			notes_from: notes_from.iter().map(|s| s.to_string()).collect(),
			notes_signed,
			peers: introduce,
			..Default::default()
		});
		let (_hb, hb_rx) = watch::channel(Heartbeat::default());
		let cfg = Arc::new(h.config(vec![a.peer(&[Message, Notes], false)]));
		let (mesh, rx) = Mesh::start(cfg, h.paths.clone(), id, store.clone(), info_rx, hb_rx);
		let conn = sc_transport::dial(&DialSpec::Unix(a.paths.link_socket().display().to_string()), &[])
			.await
			.unwrap();
		mesh.attach_dialed(conn, "a".into());
		until(&format!("{} to reach a", h.name), async || mesh.reachable("a")).await;
		Self {
			mesh,
			rx,
			store,
			info,
			_hb,
		}
	}

	/// Send `body` to a, then a chat; returns once a's inbox holds the chat, so a has handled `body` too.
	async fn send(&self, a: &Home, kind: u16, body: Vec<u8>) {
		self.mesh.send(Dest::Node("a".into()), kind, body, true).await.unwrap();
		until("a to acknowledge", async || self.store.outbox_len() == 0).await;
		let text = format!("after {}", MsgId::random());
		let chat = Chat {
			target: ChatTarget {
				node: Some("a".into()),
				..Default::default()
			},
			from_session: None,
			text: text.clone(),
			reply_to: None,
			ts_ms: now_ms(),
			attachments: vec![],
			passed_on: None,
		};
		self.mesh
			.send(Dest::Node("a".into()), kind::CHAT, to_cbor(&chat).unwrap(), true)
			.await
			.unwrap();
		let inbox = ApiRequest::Inbox {
			session: None,
			ack: false,
			wait_s: None,
		};
		until("a to show the chat", async || match a.ask(inbox.clone()).await {
			ApiResponse::Messages { messages } => messages.iter().any(|m| m.text == text),
			_ => false,
		})
		.await;
	}

	/// Raw `NOTES` bodies this node received within `wait`.
	async fn got_raw(&mut self, wait: Duration) -> Vec<Vec<u8>> {
		let mut out = Vec::new();
		while let Ok(Some(ev)) = tokio::time::timeout(wait, self.rx.recv()).await {
			if let MeshEvent::Delivery(d) = ev
				&& d.kind == kind::NOTES
			{
				out.push(d.body);
			}
		}
		out
	}

	/// The note texts in every `NOTES` body this node got within `wait`, digests counted as `digest`.
	async fn got(&mut self, wait: Duration) -> Vec<String> {
		let mut out = Vec::new();
		for raw in self.got_raw(wait).await {
			let b: NotesBody = from_cbor(&raw).unwrap();
			out.extend(b.notes.into_iter().map(|n| n.text));
			out.extend(b.digest.map(|_| "digest".to_string()));
		}
		out
	}
}

fn raw_note(node: &str, text: &str) -> Note {
	Note {
		id: MsgId::random(),
		project: String::new(),
		text: text.to_string(),
		node: node.into(),
		session: None,
		ts_ms: now_ms(),
		signed: None,
	}
}

fn notes_from(node: &str, texts: &[&str]) -> Vec<u8> {
	notes_from_notes(texts.iter().map(|t| raw_note(node, t)).collect())
}

fn notes_from_notes(notes: Vec<Note>) -> Vec<u8> {
	to_cbor(&NotesBody {
		notes,
		..Default::default()
	})
	.unwrap()
}

fn altered_too(n: &Note) -> Note {
	Note {
		text: "altered and relabelled".into(),
		..n.clone()
	}
}

fn signed_note_body(writer: &Identity, note: Note) -> Vec<u8> {
	let proof = NoteProof::sign(writer, &[note_digest(&note)]).unwrap();
	to_cbor(&NotesBody {
		notes: vec![note],
		proofs: vec![proof],
		..Default::default()
	})
	.unwrap()
}

/// a takes notes from, and sends them to, only f: not g (a group member), not o (an older node, whose `NodeInfo` has
/// no `notes_from`), not p (no `notes` in a's config). f's flood stops at `per_peer_hour`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn only_own_peers_with_the_right_exchange_notes_and_a_flood_is_bounded() {
	let a = Home::new("a");
	let (g, o, p, f) = (Home::new("g"), Home::new("o"), Home::new("p"), Home::new("f"));
	let guest = PeerConfig {
		group: Some("team".into()),
		..g.peer(&[Message, Notes], false)
	};
	let mut ca = a.config(vec![
		guest,
		o.peer(&[Message, Notes], false),
		p.peer(&[Message], false),
		f.peer(&[Message, Notes], false),
	]);
	ca.groups = vec![GroupConfig {
		name: "team".into(),
		..Default::default()
	}];
	ca.notes.per_peer_hour = 3;
	ca.save(&a.paths).unwrap();
	let ta = a.start().await;
	let mut bg = Bare::start(&g, &a, &["a"]).await;
	let mut bo = Bare::start(&o, &a, &[]).await;
	let mut bp = Bare::start(&p, &a, &["a"]).await;
	let mut bf = Bare::start(&f, &a, &["a"]).await;
	for (n, takes) in [("g", Some("a")), ("o", None), ("p", Some("a")), ("f", Some("a"))] {
		a.sees(n, takes).await;
	}
	bg.send(&a, kind::NOTES, notes_from("g", &["from g"])).await;
	bp.send(&a, kind::NOTES, notes_from("p", &["from p"])).await;
	bf.send(&a, kind::NOTES, notes_from("f", &["f1", "f2", "f3", "f4", "f5"]))
		.await;
	bf.send(&a, kind::NOTES, notes_from("f", &["f6"])).await;
	let mut held = a.held().await;
	held.sort();
	assert_eq!(held, ["f1", "f2", "f3"], "nothing from g or p, and f's hour allows 3");

	a.add("from a", None, None).await;
	let mut f_got = Vec::new();
	until("f to get a's note", async || {
		f_got.extend(bf.got(Duration::from_millis(100)).await);
		f_got.iter().any(|t| t == "from a")
	})
	.await;
	for (name, b) in [("g", &mut bg), ("o", &mut bo), ("p", &mut bp)] {
		assert!(b.got(Duration::from_secs(1)).await.is_empty(), "{name} got notes");
	}
	for b in [bg, bo, bp, bf] {
		b.mesh.shutdown().await;
	}
	a.stop(ta).await;
}

/// Forged writer on a relayed note, altered text, forged removal, unsigned note claiming a node that announces
/// `notes_signed`, and a writer known only by introduction are all refused by `a` over the real mesh.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn relayed_forgeries_tampering_and_unsigned_from_signing_node_are_refused() {
	let (a, b, c, intro) = (Home::new("a"), Home::new("b"), Home::new("c"), Home::new("intro"));
	a.config(vec![
		b.peer(&[Message, Notes, Introduce], false),
		c.peer(&[Message, Notes], false),
	])
	.save(&a.paths)
	.unwrap();
	c.config(vec![a.peer(&[Message, Notes], true)]).save(&c.paths).unwrap();
	let ta = a.start().await;
	let tc = c.start().await;
	a.sees("c", Some("a")).await;
	let bb = Bare::start_with(
		&b,
		&a,
		&["a"],
		true,
		vec![PeerRef {
			name: "intro".into(),
			key: intro.key.as_bytes().to_vec(),
		}],
	)
	.await;
	a.sees("b", Some("a")).await;
	// Confirm `a` actually learned `intro` through `b`'s introduction (so it has `intro`'s key via introduction,
	// not in its own config peer table).
	until("a to know intro by introduction", async || {
		match a.ask(ApiRequest::Nodes).await {
			ApiResponse::Nodes { nodes } => nodes
				.iter()
				.any(|n| n.info.name == "intro" && n.introduced_by.as_deref() == Some("b")),
			_ => false,
		}
	})
	.await;

	let id_b = b.identity();
	let id_c = c.identity();
	let id_intro = intro.identity();

	// 1. Forged writer on a relayed note: `b` signs with `b`'s key over a note claiming `node = "c"`.
	let forged_writer = raw_note("c", "forged writer");
	bb.send(&a, kind::NOTES, signed_note_body(&id_b, forged_writer)).await;

	// 2. Altered text: `c` signs a note, `b` changes the text while keeping `c`'s proof.
	let orig = raw_note("c", "original text");
	let orig_proof = NoteProof::sign(&id_c, &[note_digest(&orig)]).unwrap();
	let altered = Note {
		text: "altered text".into(),
		..orig.clone()
	};
	bb.send(
		&a,
		kind::NOTES,
		to_cbor(&NotesBody {
			notes: vec![altered],
			proofs: vec![orig_proof],
			..Default::default()
		})
		.unwrap(),
	)
	.await;

	// The same two forgeries made to reach the signature check: a proof naming `c` over the note's digest but
	// signed with `b`'s key, and `c`'s real signature over the original text with the digest list made to match the
	// altered text.
	let as_c = raw_note("c", "proof named c, key of b");
	let as_c_proof = NoteProof {
		node: "c".into(),
		..NoteProof::sign(&id_b, &[note_digest(&as_c)]).unwrap()
	};
	let relabelled = NoteProof {
		digests: note_digest(&altered_too(&orig)).to_vec(),
		..NoteProof::sign(&id_c, &[note_digest(&orig)]).unwrap()
	};
	for (n, p) in [(as_c, as_c_proof), (altered_too(&orig), relabelled)] {
		let body = NotesBody {
			notes: vec![n],
			proofs: vec![p],
			..Default::default()
		};
		bb.send(&a, kind::NOTES, to_cbor(&body).unwrap()).await;
	}

	// 3. Unsigned note claiming `c` (which announces `notes_signed`), `b` (which announces it) or `a` (self).
	bb.send(&a, kind::NOTES, notes_from("c", &["unsigned as c"])).await;
	bb.send(&a, kind::NOTES, notes_from("b", &["unsigned as b"])).await;
	bb.send(&a, kind::NOTES, notes_from("a", &["unsigned as a"])).await;

	// 4. Writer known only by introduction, even with a real signature from `intro`'s key.
	let intro_note = raw_note("intro", "from introduced writer");
	bb.send(&a, kind::NOTES, signed_note_body(&id_intro, intro_note)).await;

	assert!(
		a.held().await.is_empty(),
		"every forged, altered, unsigned or introduced note was refused"
	);

	// 5. Real relayed note signed by `c` succeeds; then forged removals claiming `c` (signed by `b`, unsigned, or
	// empty-node from signing peer `b`) are all refused.
	let legit = raw_note("c", "genuine relayed fact");
	bb.send(&a, kind::NOTES, signed_note_body(&id_c, legit.clone())).await;
	assert_eq!(a.held().await, ["genuine relayed fact"]);

	let forged_rm = NoteGone {
		id: legit.id,
		ts_ms: now_ms(),
		node: "c".into(),
	};
	let forged_rm_proof = NoteProof::sign(&id_b, &[gone_digest(&forged_rm)]).unwrap();
	// Also with the proof naming `c`, so it reaches the signature check.
	let named_c = NoteProof {
		node: "c".into(),
		..forged_rm_proof.clone()
	};
	for p in [forged_rm_proof, named_c] {
		let body = NotesBody {
			gone: vec![forged_rm.clone()],
			proofs: vec![p],
			..Default::default()
		};
		bb.send(&a, kind::NOTES, to_cbor(&body).unwrap()).await;
	}
	bb.send(
		&a,
		kind::NOTES,
		to_cbor(&NotesBody {
			gone: vec![forged_rm],
			..Default::default()
		})
		.unwrap(),
	)
	.await;
	bb.send(
		&a,
		kind::NOTES,
		to_cbor(&NotesBody {
			gone: vec![NoteGone {
				id: legit.id,
				ts_ms: now_ms(),
				node: String::new(),
			}],
			..Default::default()
		})
		.unwrap(),
	)
	.await;
	assert_eq!(
		a.held().await,
		["genuine relayed fact"],
		"forged removals did not remove the note"
	);

	// 6. A removal genuinely signed by `b` under `b`'s own name works.
	let real_rm = NoteGone {
		id: legit.id,
		ts_ms: now_ms(),
		node: "b".into(),
	};
	let real_rm_proof = NoteProof::sign(&id_b, &[gone_digest(&real_rm)]).unwrap();
	bb.send(
		&a,
		kind::NOTES,
		to_cbor(&NotesBody {
			gone: vec![real_rm],
			proofs: vec![real_rm_proof],
			..Default::default()
		})
		.unwrap(),
	)
	.await;
	assert!(a.held().await.is_empty());

	bb.mesh.shutdown().await;
	c.stop(tc).await;
	a.stop(ta).await;
}

/// Strict decoder for the pre-`notes2` wire format: refuses ANY newer field.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct LegacyNotesBody {
	#[serde(default)]
	notes: Vec<LegacyNote>,
	#[serde(default)]
	gone: Vec<LegacyNoteGone>,
	#[serde(default)]
	#[allow(dead_code)]
	digest: Option<LegacyDigest>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
#[allow(dead_code)]
struct LegacyNote {
	id: MsgId,
	project: String,
	text: String,
	node: String,
	#[serde(default)]
	session: Option<SessionAddr>,
	ts_ms: u64,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
#[allow(dead_code)]
struct LegacyNoteGone {
	id: MsgId,
	ts_ms: u64,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
#[allow(dead_code)]
struct LegacyDigest {
	#[serde(default)]
	notes: Vec<MsgId>,
	#[serde(default)]
	gone: Vec<MsgId>,
}

/// A node one version older (whose `NodeInfo` has `notes_signed = false`):
/// - never receives any newer wire field in `NotesBody`, `Note`, `NoteGone` or `Digest`;
/// - can send unsigned notes and removals, which show as `"signed": false` in JSON;
/// - cannot forge an unsigned note naming a node that announces `notes_signed`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn older_node_interop_unsigned_notes_and_no_newer_fields_sent() {
	let (a, old) = (Home::new("a"), Home::new("old"));
	a.config(vec![old.peer(&[Message, Notes], false)])
		.save(&a.paths)
		.unwrap();
	let ta = a.start().await;
	let mut bold = Bare::start_with(&old, &a, &["a"], false, Vec::new()).await;
	a.sees("old", Some("a")).await;

	// `a` adds and then removes a note; every body `old` receives must decode under the strict legacy schema.
	let added = a.add("for old node", None, None).await;
	assert!(matches!(
		a.ask(ApiRequest::NoteRm {
			id: added.id.to_string()
		})
		.await,
		ApiResponse::Ok
	));
	let mut saw_note = false;
	let mut saw_gone = false;
	until("old to receive legacy-formatted note and removal", async || {
		for raw in bold.got_raw(Duration::from_millis(100)).await {
			let parsed: LegacyNotesBody =
				from_cbor(&raw).expect("new node sent an unknown wire field to an older node");
			if parsed.notes.iter().any(|n| n.text == "for old node") {
				saw_note = true;
			}
			if parsed.gone.iter().any(|g| g.id == added.id) {
				saw_gone = true;
			}
		}
		saw_note && saw_gone
	})
	.await;

	// `old` sends an unsigned note as itself -> accepted and shown as not signed (`"signed": false` in JSON).
	let old_note = raw_note("old", "from older node");
	bold.send(
		&a,
		kind::NOTES,
		to_cbor(&NotesBody {
			notes: vec![old_note.clone()],
			..Default::default()
		})
		.unwrap(),
	)
	.await;
	let listed = a.notes().await;
	assert_eq!(listed.len(), 1);
	assert_eq!(
		(listed[0].text.as_str(), listed[0].signed),
		("from older node", Some(false))
	);
	let json: serde_json::Value = serde_json::to_value(&listed).unwrap();
	assert_eq!(json[0]["signed"], false);

	// `old` tries to forge an unsigned note claiming `a` (which announces `notes_signed`) -> refused.
	bold.send(&a, kind::NOTES, notes_from("a", &["spoofed as a"])).await;
	assert_eq!(a.held().await, ["from older node"]);

	// `old` sends an unsigned legacy removal (empty `node`) -> accepted.
	bold.send(
		&a,
		kind::NOTES,
		to_cbor(&NotesBody {
			gone: vec![NoteGone {
				id: old_note.id,
				ts_ms: now_ms(),
				node: String::new(),
			}],
			..Default::default()
		})
		.unwrap(),
	)
	.await;
	assert!(a.held().await.is_empty());

	// `old` upgrades: once its own `NodeInfo` announces `notes_signed`, its note held without a proof no longer
	// shows, and shows again, signed, once the proof arrives.
	let kept = raw_note("old", "unsigned, then signed");
	bold.send(&a, kind::NOTES, notes_from_notes(vec![kept.clone()])).await;
	assert_eq!(a.held().await, ["unsigned, then signed"]);
	bold.info.send_modify(|i| i.notes_signed = true);
	until("a to see old sign its notes", async || {
		match a.ask(ApiRequest::Nodes).await {
			ApiResponse::Nodes { nodes } => nodes.iter().any(|n| n.info.name == "old" && n.info.notes_signed),
			_ => false,
		}
	})
	.await;
	assert!(a.held().await.is_empty(), "held without a proof, so not shown");
	bold.send(&a, kind::NOTES, signed_note_body(&old.identity(), kept))
		.await;
	let listed = a.notes().await;
	assert_eq!(
		(listed.len(), listed[0].text.as_str(), listed[0].signed),
		(1, "unsigned, then signed", Some(true))
	);

	bold.mesh.shutdown().await;
	a.stop(ta).await;
}

/// An announcement of a writer that is older than the newest one in which it signed (a relay can replay one) does not
/// switch its signing off, also after a restart; a newer one does.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_older_announcement_does_not_switch_a_writers_signing_off() {
	for (ahead, held) in [(true, vec![]), (false, vec!["unsigned"])] {
		let (a, old) = (Home::new("a"), Home::new("old"));
		a.config(vec![old.peer(&[Message, Notes], false)])
			.save(&a.paths)
			.unwrap();
		// Before its restart a saw `old` sign: later or earlier than the announcement it gets now.
		let signed = if ahead {
			now_ms() + 3_600_000
		} else {
			now_ms() - 3_600_000
		};
		Store::open(&a.paths).unwrap().note_signed_at("old", Some(signed));
		let ta = a.start().await;
		let bold = Bare::start_with(&old, &a, &["a"], false, Vec::new()).await;
		a.sees("old", Some("a")).await;
		bold.send(&a, kind::NOTES, notes_from("old", &["unsigned"])).await;
		assert_eq!(a.held().await, held, "ahead: {ahead}");
		bold.mesh.shutdown().await;
		a.stop(ta).await;
	}
}

/// Pre-existing unsigned notes written before this change are signed once at daemon start, and reach other machines
/// through catch-up — including upgrading a copy the peer already held unsigned.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn preexisting_notes_are_signed_once_at_start_and_reach_peers_by_catchup() {
	let (a, b) = (Home::new("a"), Home::new("b"));
	let both = [Message, Notes];
	a.config(vec![b.peer(&both, true)]).save(&a.paths).unwrap();
	b.config(vec![a.peer(&both, false)]).save(&b.paths).unwrap();

	let shared = raw_note("a", "pre-upgrade note already on both");
	let only_a = raw_note("a", "pre-upgrade note only on a");
	// A note both held, which a removed before it signed: a kept the removal without a remover's name.
	let removed = raw_note("c", "pre-upgrade note a removed");
	{
		let sa = Store::open(&a.paths).unwrap();
		sa.note_put(NoteRecord {
			note: Note {
				project: String::new(),
				text: String::new(),
				node: String::new(),
				ts_ms: 0,
				..removed.clone()
			},
			gone_ms: Some(now_ms()),
			seq: 0,
		})
		.unwrap();
		sa.note_put(NoteRecord {
			note: shared.clone(),
			gone_ms: None,
			seq: 0,
		})
		.unwrap();
		sa.note_put(NoteRecord {
			note: only_a.clone(),
			gone_ms: None,
			seq: 0,
		})
		.unwrap();
		let sb = Store::open(&b.paths).unwrap();
		for note in [shared.clone(), removed.clone()] {
			sb.note_put(NoteRecord {
				note,
				gone_ms: None,
				seq: 0,
			})
			.unwrap();
		}
	}

	let tb = b.start().await;
	let ta = a.start().await;
	// Wait until `b` holds both notes, both verified signed, and took a's removal.
	until(
		"b to hold both pre-upgrade notes signed and not the removed one",
		async || {
			let notes = b.notes().await;
			notes.len() == 2 && notes.iter().all(|n| n.signed == Some(true) && n.node == "a")
		},
	)
	.await;

	a.stop(ta).await;
	b.stop(tb).await;

	// A second start of `a` must not re-sign already signed notes.
	let proofs_after_first = Store::open(&a.paths)
		.unwrap()
		.notes_and_proofs_read(|_, p, _| p.keys().copied().collect::<Vec<_>>());
	assert_eq!(
		proofs_after_first.len(),
		1,
		"both pre-existing notes signed in one batch"
	);
	let ta2 = a.start().await;
	a.stop(ta2).await;
	let proofs_after_second = Store::open(&a.paths)
		.unwrap()
		.notes_and_proofs_read(|_, p, _| p.keys().copied().collect::<Vec<_>>());
	assert_eq!(
		proofs_after_second, proofs_after_first,
		"signed once, unchanged on restart"
	);
}

/// A peer flooding bogus signatures hits the per-minute signature verification cap (`PROOFS_PER_MINUTE`), while
/// another peer's valid signed note in the same minute is unaffected.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn signature_verification_rate_limit_bounds_a_flooding_peer() {
	let (a, f, g) = (Home::new("a"), Home::new("f"), Home::new("g"));
	a.config(vec![f.peer(&[Message, Notes], false), g.peer(&[Message, Notes], false)])
		.save(&a.paths)
		.unwrap();
	let ta = a.start().await;
	let bf = Bare::start_with(&f, &a, &["a"], true, Vec::new()).await;
	let bg = Bare::start_with(&g, &a, &["a"], true, Vec::new()).await;
	a.sees("f", Some("a")).await;
	a.sees("g", Some("a")).await;

	// `f` sends 3 bodies of 50 bogus-signed notes+proofs (= 150 > PROOFS_PER_MINUTE = 128).
	for batch in 0..3 {
		let mut notes = Vec::with_capacity(50);
		let mut proofs = Vec::with_capacity(50);
		for i in 0..50 {
			let n = raw_note("f", &format!("bogus {batch}-{i}"));
			proofs.push(NoteProof {
				node: "f".into(),
				digests: note_digest(&n).to_vec(),
				sig: vec![(batch * 50 + i) as u8; sc_proto::pq::SIG_LEN],
			});
			notes.push(n);
		}
		bf.send(
			&a,
			kind::NOTES,
			to_cbor(&NotesBody {
				notes,
				proofs,
				..Default::default()
			})
			.unwrap(),
		)
		.await;
	}
	// Even a valid signed note from `f` in the same minute is refused once `f` exhausted its per-minute budget.
	let id_f = f.identity();
	bf.send(&a, kind::NOTES, signed_note_body(&id_f, raw_note("f", "after flood")))
		.await;
	assert!(a.held().await.is_empty(), "f's minute signature budget is spent");

	// `g` has its own per-minute budget and still gets its valid signed note through.
	let id_g = g.identity();
	bg.send(&a, kind::NOTES, signed_note_body(&id_g, raw_note("g", "from g")))
		.await;
	assert_eq!(a.held().await, ["from g"]);

	bf.mesh.shutdown().await;
	bg.mesh.shutdown().await;
	a.stop(ta).await;
}

/// A full store at the default caps (1000 live notes of 2 KiB across 10 projects and 1000 removals) signs at start
/// and syncs whole between two daemons within one hour's `per_peer_hour`; its proofs are under 6% of the store.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn full_set_at_caps_syncs_within_time_and_size_bounds() {
	let (a, b) = (Home::new("a"), Home::new("b"));
	let both = [Message, Notes];
	a.config(vec![b.peer(&both, true)]).save(&a.paths).unwrap();
	b.config(vec![a.peer(&both, false)]).save(&b.paths).unwrap();

	let base_ms = now_ms() - 10_000;
	{
		let sa = Store::open(&a.paths).unwrap();
		for i in 0..1000u32 {
			let mut nid = [0u8; 16];
			nid[..4].copy_from_slice(&i.to_be_bytes());
			nid[4] = 1;
			sa.note_put(NoteRecord {
				note: Note {
					id: MsgId(nid),
					project: format!("example.org/alice/p-{}", i / 100),
					text: format!("note {i:04} {}", "x".repeat(NOTE_TEXT_MAX - 10)),
					node: "a".into(),
					session: None,
					ts_ms: base_ms + u64::from(i),
					signed: None,
				},
				gone_ms: None,
				seq: 0,
			})
			.unwrap();
			let mut gid = [0u8; 16];
			gid[..4].copy_from_slice(&i.to_be_bytes());
			gid[4] = 2;
			sa.note_put(NoteRecord {
				note: Note {
					id: MsgId(gid),
					project: String::new(),
					text: String::new(),
					node: "a".into(),
					session: None,
					ts_ms: base_ms + u64::from(i),
					signed: None,
				},
				gone_ms: Some(base_ms + u64::from(i)),
				seq: 0,
			})
			.unwrap();
		}
	}

	let t0 = Instant::now();
	let tb = b.start().await;
	let ta = a.start().await;
	until("b to hold all 1000 signed notes", async || {
		let notes = b.notes().await;
		notes.len() == 1000 && notes.iter().all(|n| n.signed == Some(true))
	})
	.await;
	let elapsed_ms = t0.elapsed().as_millis();
	a.stop(ta).await;
	b.stop(tb).await;

	let sb = Store::open(&b.paths).unwrap();
	let (live, gone, proofs, proof_bytes) = sb.notes_and_proofs_read(|m, p, _| {
		let live = m.values().filter(|r| r.gone_ms.is_none()).count();
		let gone = m.values().filter(|r| r.gone_ms.is_some()).count();
		let bytes: usize = p.values().map(|p| serde_json::to_vec(p).unwrap().len()).sum();
		(live, gone, p.len(), bytes)
	});
	sb.compact(7).unwrap();
	let disk = std::fs::metadata(b.paths.notes()).unwrap().len() as usize;
	assert_eq!((live, gone, proofs), (1000, 1000, 4));
	assert!(
		proof_bytes * 100 < disk * 6,
		"proofs {proof_bytes} B of {disk} B on disk"
	);
	eprintln!(
		"full-set mesh sync (1000 notes of 2 KiB + 1000 removals): {elapsed_ms} ms, disk={disk} B, proofs={proof_bytes} B"
	);
}

/// A digest that arrives before its sender's `NodeInfo` is held, and answered once that `NodeInfo` arrives.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_digest_before_its_senders_node_info_is_answered_once_it_arrives() {
	let (a, b) = (Home::new("a"), Home::new("b"));
	let mut cfg = a.config(vec![b.peer(&[Message, Notes], false)]);
	// `a` refuses `b`'s first `NodeInfo`, which is over this limit, so `b`'s digest comes first.
	cfg.policy.node_info_kb = 16;
	cfg.save(&a.paths).unwrap();
	let ta = a.start().await;
	a.add("held for b", None, None).await;
	let padding: Vec<String> = (0..2000).map(|i| format!("padding-name-{i:05}")).collect();
	let takes: Vec<&str> = std::iter::once("a").chain(padding.iter().map(String::as_str)).collect();
	let mut bb = Bare::start_with(&b, &a, &takes, true, Vec::new()).await;
	let digest = NotesBody {
		digest: Some(Digest::default()),
		..Default::default()
	};
	// Without custody: `a` cannot seal an ack to `b` before it holds `b`'s `NodeInfo`. The chat after it comes on
	// the same link, so once `a` shows the chat it has handled the digest.
	let to_a = || Dest::Node("a".into());
	bb.mesh
		.send(to_a(), kind::NOTES, to_cbor(&digest).unwrap(), false)
		.await
		.unwrap();
	let chat = Chat {
		target: ChatTarget {
			node: Some("a".into()),
			..Default::default()
		},
		from_session: None,
		text: "after the digest".into(),
		reply_to: None,
		ts_ms: now_ms(),
		attachments: vec![],
		passed_on: None,
	};
	bb.mesh
		.send(to_a(), kind::CHAT, to_cbor(&chat).unwrap(), false)
		.await
		.unwrap();
	let inbox = ApiRequest::Inbox {
		session: None,
		ack: false,
		wait_s: None,
	};
	until("a to show the chat", async || match a.ask(inbox.clone()).await {
		ApiResponse::Messages { messages } => messages.iter().any(|m| m.text == "after the digest"),
		_ => false,
	})
	.await;
	let early = bb.got(Duration::from_secs(2)).await;
	assert!(
		!early.iter().any(|t| t == "held for b"),
		"answered before its NodeInfo: {early:?}"
	);
	bb.info.send_modify(|i| i.notes_from = vec!["a".into()]);
	let mut got = Vec::new();
	until("a to answer the held digest", async || {
		got.extend(bb.got(Duration::from_millis(200)).await);
		got.iter().any(|t| t == "held for b")
	})
	.await;

	bb.mesh.shutdown().await;
	a.stop(ta).await;
}

/// `note add` names no note it pushed out that this node does not show.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn note_add_names_no_hidden_note_it_pushed_out() {
	let (a, old) = (Home::new("a"), Home::new("old"));
	let mut cfg = a.config(vec![old.peer(&[Message, Notes], false)]);
	cfg.notes.total = 1;
	cfg.save(&a.paths).unwrap();
	let ta = a.start().await;
	let bold = Bare::start_with(&old, &a, &["a"], false, Vec::new()).await;
	a.sees("old", Some("a")).await;
	bold.send(&a, kind::NOTES, notes_from("old", &["unsigned, then hidden"]))
		.await;
	assert_eq!(a.held().await, ["unsigned, then hidden"]);
	bold.info.send_modify(|i| i.notes_signed = true);
	until("a to hide old's unsigned note", async || a.held().await.is_empty()).await;
	// The table is full: the hidden note goes to make room, and `add` (which wants none named) does not name it.
	a.add("mine", None, None).await;
	assert_eq!(a.held().await, ["mine"]);

	bold.mesh.shutdown().await;
	a.stop(ta).await;
}
