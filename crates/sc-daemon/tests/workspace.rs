//! Workspace frames from other nodes (DESIGN.md, Workspaces, Who may): a daemon serves a pass only to a config
//! peer outside groups, not sandboxed, whose `allow` has `workspace`, by the envelope's origin. Bare mesh nodes stand
//! in for a group member, a sandboxed peer and a peer without the right. Every pass here is refused before any
//! folder is read, so the shared home folder of this process stays untouched.

#![allow(clippy::unwrap_used)]

use sc_client::Client;
use sc_config::{Config, DialSpec, GroupConfig, Paths, PeerConfig, Permission};
use sc_mesh::{Mesh, MeshEvent};
use sc_proto::api::{ApiRequest, ApiResponse};
use sc_proto::codec::{from_cbor, to_cbor};
use sc_proto::{Dest, Heartbeat, MsgId, NodeInfo, PublicKey, WorkspaceFrame, WsMsg, kind};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{mpsc, watch};

const WAIT: Duration = Duration::from_secs(30);
use Permission::{Message, Workspace};

struct Home {
	name: &'static str,
	paths: Paths,
	key: PublicKey,
	_dir: tempfile::TempDir,
}

impl Home {
	fn new(name: &'static str) -> Self {
		let dir = tempfile::tempdir().unwrap();
		let paths = Paths::from_home(dir.path());
		paths.ensure().unwrap();
		let key = sc_config::load_or_create_identity(&paths, name).unwrap().public();
		Self {
			name,
			paths,
			key,
			_dir: dir,
		}
	}

	fn peer(&self, allow: &[Permission]) -> PeerConfig {
		PeerConfig {
			allow: allow.to_vec(),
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
		tokio::time::timeout(WAIT, c.request(&req)).await.unwrap().unwrap()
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

/// A bare mesh node linked to a, claiming in its `NodeInfo` that it serves workspaces to a.
struct Bare {
	mesh: Mesh,
	rx: mpsc::Receiver<MeshEvent>,
	_info: watch::Sender<NodeInfo>,
	_hb: watch::Sender<Heartbeat>,
}

impl Bare {
	async fn start(h: &Home, a: &Home) -> Self {
		let id = Arc::new(sc_config::load_or_create_identity(&h.paths, h.name).unwrap());
		let store = Arc::new(sc_store::Store::open(&h.paths).unwrap());
		let (_info, info_rx) = watch::channel(NodeInfo {
			workspace_from: vec!["a".into()],
			..Default::default()
		});
		let (_hb, hb_rx) = watch::channel(Heartbeat::default());
		let cfg = Arc::new(h.config(vec![a.peer(&[Message, Workspace])]));
		let (mesh, rx) = Mesh::start(cfg, h.paths.clone(), id, store, info_rx, hb_rx);
		let conn = sc_transport::dial(&DialSpec::Unix(a.paths.link_socket().display().to_string()), &[])
			.await
			.unwrap();
		mesh.attach_dialed(conn, "a".into());
		until(&format!("{} to reach a", h.name), async || mesh.reachable("a")).await;
		Self { mesh, rx, _info, _hb }
	}

	/// Ask a to open a pass; a's answer.
	async fn open(&mut self) -> WsMsg {
		let pass = MsgId::random();
		// A hidden folder: even a wrongly served pass would be refused before it read the disk.
		let msg = WsMsg::Open {
			key: "~/.sc-ws-none".into(),
			path: "~/.sc-ws-none".into(),
			one_way: false,
			from_path: String::new(),
		};
		let body = to_cbor(&WorkspaceFrame { pass, msg }).unwrap();
		self.mesh
			.send(Dest::Node("a".into()), kind::WORKSPACE, body, true)
			.await
			.unwrap();
		loop {
			let ev = tokio::time::timeout(WAIT, self.rx.recv()).await.unwrap().unwrap();
			if let MeshEvent::Delivery(d) = ev
				&& d.kind == kind::WORKSPACE
			{
				let f: WorkspaceFrame = from_cbor(&d.body).unwrap();
				assert_eq!(f.pass, pass);
				return f.msg;
			}
		}
	}
}

/// a serves passes to none of g (a group member), s (sandboxed) and p (no `workspace` in a's config), whatever their
/// own config says, and names only f in its `workspace_from`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn only_own_unsandboxed_peers_with_the_right_are_served() {
	let a = Home::new("a");
	let (g, s, p, f) = (Home::new("g"), Home::new("s"), Home::new("p"), Home::new("f"));
	let mut ca = a.config(vec![
		PeerConfig {
			group: Some("team".into()),
			..g.peer(&[Message, Workspace])
		},
		PeerConfig {
			sandbox: true,
			..s.peer(&[Message, Workspace])
		},
		p.peer(&[Message]),
		f.peer(&[Message, Workspace]),
	]);
	ca.groups = vec![GroupConfig {
		name: "team".into(),
		..Default::default()
	}];
	ca.save(&a.paths).unwrap();
	let ta = a.start().await;
	for h in [&g, &s, &p] {
		let mut b = Bare::start(h, &a).await;
		match b.open().await {
			WsMsg::Refused { reason } => assert!(
				reason.contains(&format!("does not share workspaces with {}", h.name)),
				"{}: {reason}",
				h.name
			),
			other => panic!("{}: {other:?}", h.name),
		}
		b.mesh.shutdown().await;
	}
	let me = match a.ask(ApiRequest::Nodes).await {
		ApiResponse::Nodes { nodes } => nodes.into_iter().find(|n| n.info.name == "a").unwrap(),
		other => panic!("{other:?}"),
	};
	assert_eq!(me.info.workspace_from, ["f"]);
	assert!(matches!(a.ask(ApiRequest::Shutdown).await, ApiResponse::Ok));
	tokio::time::timeout(WAIT, ta).await.unwrap().unwrap().unwrap();
}
