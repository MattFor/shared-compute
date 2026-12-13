//! Mesh notes between daemons in one process (DESIGN.md, Notes): what reaches whom, catch-up, removals, and the
//! peers a node takes none from. Bare mesh nodes stand in for a group member, an older node, a peer without the
//! right and a flooding peer.

#![allow(clippy::unwrap_used)]

use sc_client::Client;
use sc_config::{Config, DialSpec, GroupConfig, Paths, PeerConfig, Permission};
use sc_mesh::{Mesh, MeshEvent};
use sc_proto::api::{ApiRequest, ApiResponse};
use sc_proto::codec::{from_cbor, to_cbor};
use sc_proto::{
	Chat, ChatTarget, Dest, Heartbeat, MsgId, NodeInfo, Note, NotesBody, PublicKey, SessionAddr, SessionInfo, kind,
	now_ms,
};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{mpsc, watch};

const WAIT: Duration = Duration::from_secs(30);
use Permission::{Message, Notes};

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

	/// The texts of every live note held here, newest first.
	async fn held(&self) -> Vec<String> {
		let req = ApiRequest::NoteList {
			cwd: None,
			all: true,
			terms: vec![],
		};
		match self.ask(req).await {
			ApiResponse::Notes { notes, .. } => notes.into_iter().map(|n| n.text).collect(),
			other => panic!("{other:?}"),
		}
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

/// a–b–c in a line: a and c know only b, which takes notes from both. A note reaches both others, passed on by b,
/// a hook shows it once, a removal goes everywhere, and c, offline meanwhile, catches up and does not bring the
/// removed note back.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn notes_reach_every_own_node_and_a_returning_one_catches_up() {
	let (a, b, c) = (Home::new("a"), Home::new("b"), Home::new("c"));
	let both = [Message, Notes];
	a.config(vec![b.peer(&both, true)]).save(&a.paths).unwrap();
	b.config(vec![a.peer(&both, false), c.peer(&both, false)])
		.save(&b.paths)
		.unwrap();
	c.config(vec![b.peer(&both, true)]).save(&c.paths).unwrap();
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
	for h in [&b, &c] {
		until(&format!("{} to hold the note", h.name), async || {
			h.held().await == ["build with --locked"]
		})
		.await;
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

	// c goes away; meanwhile a note for the whole mesh comes and the first note goes.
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
	let tc = c.start().await;
	until("c to catch up and drop the removed note", async || {
		c.held().await == ["every machine keeps UTC"]
	})
	.await;
	// A newer note from c reaching a and b shows the catch-up is over; the removed note stays gone.
	let back = c.add("c is back", None, None).await;
	for h in [&a, &b] {
		until(&format!("{} to get c's note", h.name), async || {
			h.held().await == ["c is back", "every machine keeps UTC"]
		})
		.await;
	}
	// A removal on a crosses b to c at once.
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
	a.stop(ta).await;
	b.stop(tb).await;
}

/// A bare mesh node linked to a, publishing `notes_from`.
struct Bare {
	mesh: Mesh,
	rx: mpsc::Receiver<MeshEvent>,
	store: Arc<sc_store::Store>,
	_info: watch::Sender<NodeInfo>,
	_hb: watch::Sender<Heartbeat>,
}

impl Bare {
	async fn start(h: &Home, a: &Home, notes_from: &[&str]) -> Self {
		let id = Arc::new(sc_config::load_or_create_identity(&h.paths, h.name).unwrap());
		let store = Arc::new(sc_store::Store::open(&h.paths).unwrap());
		let (_info, info_rx) = watch::channel(NodeInfo {
			notes_from: notes_from.iter().map(|s| s.to_string()).collect(),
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
			_info,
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

	/// The note texts in every `NOTES` body this node got within `wait`, digests counted as `digest`.
	async fn got(&mut self, wait: Duration) -> Vec<String> {
		let mut out = Vec::new();
		while let Ok(Some(ev)) = tokio::time::timeout(wait, self.rx.recv()).await {
			if let MeshEvent::Delivery(d) = ev
				&& d.kind == kind::NOTES
			{
				let b: NotesBody = from_cbor(&d.body).unwrap();
				out.extend(b.notes.into_iter().map(|n| n.text));
				out.extend(b.digest.map(|_| "digest".to_string()));
			}
		}
		out
	}
}

fn notes_from(node: &str, texts: &[&str]) -> Vec<u8> {
	let notes = texts
		.iter()
		.map(|t| Note {
			id: MsgId::random(),
			project: String::new(),
			text: t.to_string(),
			node: node.into(),
			session: None,
			ts_ms: now_ms(),
			signed: None,
		})
		.collect();
	to_cbor(&NotesBody {
		notes,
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
