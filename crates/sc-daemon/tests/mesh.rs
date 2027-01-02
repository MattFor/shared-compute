//! Three daemons in one process, each with its own home, linked a–b and b–c over their link sockets and driven
//! through sc-client; a bare mesh node stands in for a peer that may only message.

#![allow(clippy::unwrap_used)]

use base64::Engine;
use sc_client::Client;
use sc_config::{Config, DialSpec, Paths, PeerConfig, Permission};
use sc_mesh::{Mesh, MeshEvent};
use sc_proto::api::{ApiRequest, ApiResponse, JobEvent, RunRequest, StashEvent};
use sc_proto::codec::{from_cbor, to_cbor};
use sc_proto::{
	Chat, ChatTarget, Dest, Heartbeat, JobFrame, JobId, JobMsg, JobSpec, NodeInfo, Notice, PublicKey, SessionAddr,
	SessionInfo, kind, now_ms,
};
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt};
use tokio::sync::watch;

const WAIT: Duration = Duration::from_secs(30);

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

	fn path(&self, rel: &str) -> std::path::PathBuf {
		self.dir.path().join(rel)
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
		// The jobs here are POSIX shell text: on Windows Git for Windows' sh runs them.
		c.jobs.shell = sc_config::JobShell::Sh;
		c.stash.min_free_gb = 0;
		c.presence.source = "none".into();
		// Not the machine's own uplink: the test checks who is metered.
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

	/// Every response of a stream, `End` excluded.
	async fn stream(&self, req: ApiRequest) -> Vec<ApiResponse> {
		let mut c = Client::connect(&self.paths, false, Duration::ZERO).await.unwrap();
		c.start(&req).await.unwrap();
		let mut out = Vec::new();
		while let Some(r) = tokio::time::timeout(WAIT, c.next())
			.await
			.expect("the stream goes on")
			.unwrap()
		{
			out.push(r);
		}
		out
	}

	async fn start(&self) -> tokio::task::JoinHandle<anyhow::Result<()>> {
		let task = tokio::spawn(sc_daemon::run(self.paths.clone(), false));
		let p = self.paths.clone();
		until(&format!("{} to answer", self.name), async || {
			let Ok(mut c) = Client::connect(&p, false, Duration::ZERO).await else {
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

async fn sees(from: &Home, node: &str, ok: impl Fn(&NodeInfo) -> bool) {
	until(&format!("{} to see {node}", from.name), async || {
		match from.ask(ApiRequest::Nodes).await {
			ApiResponse::Nodes { nodes } => nodes.iter().any(|n| n.online && n.info.name == node && ok(&n.info)),
			_ => false,
		}
	})
	.await;
}

/// Until the notice file `p`, written by `notice_cmd(keys, p)`, holds `want` (the values joined by `|`).
async fn file_says(p: &Path, _keys: &[&str], want: &str) {
	until(&format!("{} to hold {want:?}", p.display()), async || {
		std::fs::read_to_string(p).is_ok_and(|s| s == want)
	})
	.await;
}

/// A notify command writing the `SC_*` values `keys` into `file`, joined by `|`: `printf` on Unix, PowerShell
/// (which runs notify commands there) on Windows.
fn notice_cmd(keys: &[&str], file: &Path) -> String {
	if cfg!(windows) {
		let vars: Vec<String> = keys.iter().map(|k| format!("$env:SC_{k}")).collect();
		return format!(
			"Set-Content -NoNewline -LiteralPath '{}' -Value (@({}) -join '|')",
			file.display(),
			vars.join(",")
		);
	}
	let fmt = vec!["%s"; keys.len()].join("|");
	let vars: Vec<String> = keys.iter().map(|k| format!("\"$SC_{k}\"")).collect();
	format!("printf '{fmt}' {} > '{}'", vars.join(" "), file.display())
}

const NOTICE_KEYS: [&str; 5] = ["TOPIC", "TITLE", "BODY", "URGENCY", "FROM"];

fn session(node: &str, id: &str) -> SessionInfo {
	SessionInfo {
		node: node.into(),
		agent: "tester".into(),
		id: id.into(),
		cwd: "/".into(),
		hooks: true,
		..Default::default()
	}
}

fn addr(node: &str, id: &str) -> SessionAddr {
	SessionAddr {
		node: node.into(),
		agent: "tester".into(),
		id: id.into(),
	}
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn three_nodes_end_to_end() {
	let (a, b, c) = (Home::new("a"), Home::new("b"), Home::new("c"));
	use Permission::{Jobs, Message, Store, Tunnel};

	let echo = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
	let echo_addr = echo.local_addr().unwrap().to_string();
	tokio::spawn(async move {
		while let Ok((s, _)) = echo.accept().await {
			tokio::spawn(async move {
				let (mut r, mut w) = s.into_split();
				let _ = tokio::io::copy(&mut r, &mut w).await;
			});
		}
	});

	let mut ca = a.config(vec![b.peer(&[Message], true), c.peer(&[Message, Jobs, Tunnel], false)]);
	ca.presence.source = "command".into();
	ca.presence.idle_command = "echo 5000".into();
	ca.notify.command = notice_cmd(&NOTICE_KEYS, &a.path("notice.txt"));
	ca.tunnel.allow = vec![echo_addr.clone()];
	ca.save(&a.paths).unwrap();
	let mut cb = b.config(vec![a.peer(&[Message], false), c.peer(&[Message], false)]);
	cb.presence.source = "command".into();
	cb.presence.idle_command = "echo 900000".into();
	cb.notify.fallback_command = notice_cmd(&["TITLE", "FROM"], &b.path("fallback.txt"));
	cb.network.metered = "yes".into();
	cb.save(&b.paths).unwrap();
	let mut cc = c.config(vec![b.peer(&[Message], true), a.peer(&[Message, Store], false)]);
	cc.stash.max_gb = 1;
	cc.save(&c.paths).unwrap();

	// The dialed node first: a refused first dial costs a backoff.
	let tb = b.start().await;
	let (ta, tc) = (a.start().await, c.start().await);
	sees(&c, "a", |i| {
		i.slots.max > 0 && i.accepts_jobs_from.iter().any(|x| x == "c")
	})
	.await;
	sees(&a, "c", |_| true).await;
	// b's uplink is metered: a's path to b says so, its path to c (b only relays) does not.
	until("a to see b's path as metered", async || {
		let ApiResponse::Nodes { nodes } = a.ask(ApiRequest::Nodes).await else {
			return false;
		};
		let metered = |name: &str| {
			nodes
				.iter()
				.find(|n| n.info.name == name)
				.and_then(|n| n.path.clone())
				.map(|p| p.metered)
		};
		metered("b") == Some(true) && metered("c") != Some(true)
	})
	.await;

	// One daemon per state folder: a second `run` returns at once and leaves the first one answering.
	tokio::time::timeout(WAIT, sc_daemon::run(a.paths.clone(), false))
		.await
		.unwrap()
		.unwrap();
	assert!(matches!(a.ask(ApiRequest::Status).await, ApiResponse::Status(_)));
	// A malformed line gets an error and the connection stays usable.
	let mut raw = tokio::io::BufReader::new(sc_transport::local::connect(&a.paths.socket()).await.unwrap());
	raw.get_mut()
		.write_all(b"not json\n{\"op\":\"status\"}\n")
		.await
		.unwrap();
	for want in ["\"type\":\"error\"", "\"type\":\"status\""] {
		let mut line = String::new();
		raw.read_line(&mut line).await.unwrap();
		assert!(line.contains(want), "{line}");
	}
	drop(raw);

	// Chat a -> c across b, with an attachment; receipts come back to a's traffic log.
	assert!(matches!(
		c.ask(ApiRequest::Register {
			session: session("c", "s-0001"),
			activity: None,
			pane: None,
			hint: None,
			person: false,
			notes: false,
			reason: None,
			model: None,
			background: 0,
			worked: false,
		})
		.await,
		ApiResponse::Ok
	));
	std::fs::write(a.path("doc.txt"), "attached bytes").unwrap();
	let sent = a
		.ask(ApiRequest::Send {
			target: ChatTarget::parse("tester:s-0001@c", &["tester"]),
			text: "hello c".into(),
			from_session: Some(addr("a", "s-a")),
			reply_to: None,
			attachments: vec![a.path("doc.txt").display().to_string()],
			group: None,
		})
		.await;
	let ApiResponse::Sent { id } = sent else {
		panic!("{sent:?}")
	};
	let got = c
		.ask(ApiRequest::Inbox {
			session: Some(addr("c", "s-0001")),
			ack: true,
			wait_s: Some(20),
		})
		.await;
	let ApiResponse::Messages { messages } = got else {
		panic!("{got:?}")
	};
	assert_eq!(messages.len(), 1, "{messages:?}");
	let m = &messages[0];
	assert_eq!((m.id, m.from_node.as_str(), m.text.as_str()), (id, "a", "hello c"));
	assert_eq!(m.from_session, Some(addr("a", "s-a")));
	assert_eq!(m.attachments.len(), 1, "{m:?}");
	assert_eq!(
		std::fs::read_to_string(&m.attachments[0].path).unwrap(),
		"attached bytes"
	);
	until("receipts in a's traffic", async || {
		match a
			.ask(ApiRequest::Traffic {
				since_ms: None,
				limit: None,
			})
			.await
		{
			ApiResponse::Traffic { events } => events.iter().any(|e| {
				e.id == id
					&& e.direction == "out"
					&& e.delivered == [addr("c", "s-0001")]
					&& e.read == [addr("c", "s-0001")]
			}),
			_ => false,
		}
	})
	.await;

	// A job from c on a: output streams back, and so does the file it made.
	let ws = c.path("ws");
	std::fs::create_dir(&ws).unwrap();
	std::fs::write(ws.join("in.txt"), "input").unwrap();
	let events = c
		.stream(ApiRequest::Run(RunRequest {
			root: ws.display().to_string(),
			cwd: ws.display().to_string(),
			shell: Some("cat in.txt; printf art > made.txt".into()),
			on: Some("a".into()),
			return_changed: true,
			outputs: vec!["made.txt".into()],
			..Default::default()
		}))
		.await;
	let jobs: Vec<&JobEvent> = events
		.iter()
		.map(|e| match e {
			ApiResponse::Job(j) => j,
			other => panic!("{other:?}"),
		})
		.collect();
	assert!(
		jobs.iter()
			.any(|j| matches!(j, JobEvent::Placed { node, .. } if node == "a")),
		"{jobs:?}"
	);
	let out: Vec<u8> = jobs
		.iter()
		.filter_map(|j| match j {
			JobEvent::Output { data_b64, .. } => base64::engine::general_purpose::STANDARD.decode(data_b64).ok(),
			_ => None,
		})
		.flatten()
		.collect();
	assert_eq!(out, b"input");
	assert!(
		jobs.iter().any(|j| matches!(j, JobEvent::Exited { code: Some(0), .. })),
		"{jobs:?}"
	);
	assert!(
		jobs.iter()
			.any(|j| matches!(j, JobEvent::Artefact { path, .. } if path == "made.txt")),
		"{jobs:?}"
	);
	assert_eq!(std::fs::read_to_string(ws.join("made.txt")).unwrap(), "art");
	let ApiResponse::JobList { jobs } = c.ask(ApiRequest::Jobs).await else {
		panic!()
	};
	assert!(
		jobs.iter()
			.any(|j| j.executor == "a" && j.state == "exited" && j.code == Some(0)),
		"{jobs:?}"
	);

	// The same with keep_remote: the results stay on a until `stash get` brings them inside c's root, even a
	// folder named like the root itself. New files come back only when `outputs` asks for them, as artefacts do.
	let events = c
		.stream(ApiRequest::Run(RunRequest {
			root: ws.display().to_string(),
			cwd: ws.display().to_string(),
			shell: Some("mkdir ws && printf deep > ws/inner.txt && printf top > top.txt".into()),
			on: Some("a".into()),
			outputs: vec!["top.txt".into(), "ws/*".into()],
			return_changed: true,
			keep_remote: true,
			..Default::default()
		}))
		.await;
	let kept = events
		.iter()
		.find_map(|e| match e {
			ApiResponse::Job(JobEvent::Kept { entry }) => Some(entry.clone()),
			_ => None,
		})
		.unwrap_or_else(|| panic!("{events:?}"));
	assert_eq!((kept.holder.as_str(), kept.files, kept.kept), ("a", 2, true));
	assert!(!ws.join("top.txt").exists() && !ws.join("ws").exists());
	let get = c
		.stream(ApiRequest::StashGet {
			id: kept.id.clone(),
			to: None,
			delete_remote: true,
			as_sent: false,
		})
		.await;
	assert!(matches!(get.last(), Some(ApiResponse::Ok)), "{get:?}");
	assert_eq!(std::fs::read_to_string(ws.join("top.txt")).unwrap(), "top");
	assert_eq!(std::fs::read_to_string(ws.join("ws/inner.txt")).unwrap(), "deep");
	assert!(!c.path("top.txt").exists() && !c.path("ws/inner.txt").exists());
	let leftovers: Vec<_> = std::fs::read_dir(&ws)
		.unwrap()
		.flatten()
		.map(|e| e.file_name())
		.collect();
	assert!(
		!leftovers.iter().any(|n| n.to_string_lossy().contains("stash-partial")),
		"{leftovers:?}"
	);

	// Stash from a with c holding, the local copy freed, then brought back.
	let keep = a.path("keep");
	std::fs::create_dir(&keep).unwrap();
	std::fs::write(keep.join("x.bin"), "stash me").unwrap();
	let put = a
		.stream(ApiRequest::StashPut {
			paths: vec![keep.display().to_string()],
			on: Some("c".into()),
			remove_local: true,
		})
		.await;
	let Some(ApiResponse::Stash { entries }) = put.last() else {
		panic!("{put:?}")
	};
	assert!(
		put.iter()
			.any(|e| matches!(e, ApiResponse::StashEvent(StashEvent::LocalRemoved { .. })))
	);
	assert!(!keep.exists());
	let get = a
		.stream(ApiRequest::StashGet {
			id: entries[0].id.clone(),
			to: None,
			delete_remote: true,
			as_sent: false,
		})
		.await;
	assert!(matches!(get.last(), Some(ApiResponse::Ok)), "{get:?}");
	assert_eq!(std::fs::read_to_string(keep.join("x.bin")).unwrap(), "stash me");

	// A forward on c to an echo server next to a.
	let port = std::net::TcpListener::bind("127.0.0.1:0")
		.unwrap()
		.local_addr()
		.unwrap()
		.port();
	let mut fwd = Client::connect(&c.paths, false, Duration::ZERO).await.unwrap();
	fwd.start(&ApiRequest::Forward {
		node: "a".into(),
		target: echo_addr.clone(),
		listen: Some(format!("127.0.0.1:{port}")),
	})
	.await
	.unwrap();
	assert!(matches!(fwd.next().await.unwrap(), Some(ApiResponse::Ok)));
	let mut s = tokio::net::TcpStream::connect(("127.0.0.1", port)).await.unwrap();
	s.write_all(b"ping").await.unwrap();
	let mut buf = [0u8; 4];
	tokio::time::timeout(WAIT, s.read_exact(&mut buf))
		.await
		.unwrap()
		.unwrap();
	assert_eq!(&buf, b"ping");
	drop((s, fwd));

	// Presence: a's input is fresh, b's is old, c shows nothing; a notice from c goes to a.
	until(
		"c to see a as active",
		async || matches!(c.ask(ApiRequest::Presence).await, ApiResponse::PresenceReport { active: Some(n), .. } if n == "a"),
	)
	.await;
	let notice = Notice {
		topic: "job-finished".into(),
		title: "done; $(rm -rf x)".into(),
		body: "it worked".into(),
		urgency: "normal".into(),
		..Default::default()
	};
	let r = c
		.ask(ApiRequest::Notify {
			notice: notice.clone(),
			route: None,
		})
		.await;
	assert!(
		matches!(&r, ApiResponse::Notified { shown_on } if shown_on == &["a"]),
		"{r:?}"
	);
	file_says(
		&a.path("notice.txt"),
		&NOTICE_KEYS,
		"job-finished|done; $(rm -rf x)|it worked|normal|c",
	)
	.await;

	// Nobody active: c has no fallback of its own, so b runs its fallback command. This also reloads a's config.
	let mut ca = Config::load(&a.paths).unwrap();
	ca.presence.idle_command = "echo 900000".into();
	ca.save(&a.paths).unwrap();
	assert!(matches!(a.ask(ApiRequest::Reload).await, ApiResponse::Ok));
	until("nobody to be active", async || {
		matches!(
			c.ask(ApiRequest::Presence).await,
			ApiResponse::PresenceReport { active: None, .. }
		)
	})
	.await;
	let r = c.ask(ApiRequest::Notify { notice, route: None }).await;
	assert!(
		matches!(&r, ApiResponse::Notified { shown_on } if shown_on == &["b"]),
		"{r:?}"
	);
	file_says(&b.path("fallback.txt"), &["TITLE", "FROM"], "done; $(rm -rf x)|c").await;

	// Reload picks up a new peer, `d`, allowed only to message: its link is accepted and its job refused.
	let d = Home::new("d");
	let dp = PeerConfig {
		send: vec![],
		..d.peer(&[Message], false)
	};
	Config::upsert_peer(&a.paths, &dp).unwrap();
	let mut ca = Config::load(&a.paths).unwrap();
	(ca.limits.chat_text_kb, ca.limits.unread_per_node) = (1, 2);
	ca.save(&a.paths).unwrap();
	assert!(matches!(a.ask(ApiRequest::Reload).await, ApiResponse::Ok));
	let dc = d.config(vec![a.peer(&[Message], false)]);
	let id = Arc::new(sc_config::load_or_create_identity(&d.paths, "d").unwrap());
	let store = Arc::new(sc_store::Store::open(&d.paths).unwrap());
	let (_info, info_rx) = watch::channel(NodeInfo::default());
	let (_hb, hb_rx) = watch::channel(Heartbeat::default());
	let (dm, mut drx) = Mesh::start(Arc::new(dc), d.paths.clone(), id, store.clone(), info_rx, hb_rx);
	let conn = sc_transport::dial(&DialSpec::Unix(a.paths.link_socket().display().to_string()), &[])
		.await
		.unwrap();
	dm.attach_dialed(conn, "a".into());
	until("d to reach a", async || dm.reachable("a")).await;
	let job = JobId::random();
	let spec = JobSpec {
		argv: vec!["true".into()],
		ts_ms: now_ms(),
		..Default::default()
	};
	let frame = JobFrame {
		job,
		seq: 0,
		msg: JobMsg::Submit(spec),
	};
	dm.send(Dest::Node("a".into()), kind::JOB, to_cbor(&frame).unwrap(), true)
		.await
		.unwrap();
	let reason = tokio::time::timeout(WAIT, async {
		loop {
			if let Some(MeshEvent::Delivery(dl)) = drx.recv().await
				&& dl.kind == kind::JOB
				&& let Ok(JobFrame {
					job: j,
					msg: JobMsg::Rejected { reason, .. },
					..
				}) = from_cbor(&dl.body)
				&& j == job
			{
				return reason;
			}
		}
	})
	.await
	.expect("a refused the job");
	assert!(reason.contains("may not run jobs"), "{reason}");
	// Nor can it take a job up: the answer is the one for a job not held, outside the job's numbered frames.
	let frame = JobFrame {
		job,
		seq: 1,
		msg: JobMsg::Resume { after: 0 },
	};
	dm.send(Dest::Node("a".into()), kind::JOB, to_cbor(&frame).unwrap(), true)
		.await
		.unwrap();
	let reason = tokio::time::timeout(WAIT, async {
		loop {
			if let Some(MeshEvent::Delivery(dl)) = drx.recv().await
				&& dl.kind == kind::JOB
				&& let Ok(JobFrame {
					job: j,
					seq: 0,
					msg: JobMsg::Error { reason, .. },
				}) = from_cbor(&dl.body)
				&& j == job
			{
				return reason;
			}
		}
	})
	.await
	.expect("a refused to take the job up");
	assert_eq!(reason, sc_jobs::not_held(job));

	// A peer allowed only `message` cannot fill a's inbox: a text over the limit and unread messages beyond it go.
	for text in ["x".repeat(2000), "one".into(), "two".into(), "three".into()] {
		let chat = Chat {
			target: ChatTarget {
				node: Some("a".into()),
				..Default::default()
			},
			from_session: None,
			text,
			reply_to: None,
			ts_ms: now_ms(),
			attachments: vec![],
			passed_on: None,
		};
		dm.send(Dest::Node("a".into()), kind::CHAT, to_cbor(&chat).unwrap(), true)
			.await
			.unwrap();
	}
	let from_d = async || {
		let ApiResponse::Messages { messages } = a
			.ask(ApiRequest::Inbox {
				session: None,
				ack: false,
				wait_s: None,
			})
			.await
		else {
			return Vec::new();
		};
		messages
			.into_iter()
			.filter(|m| m.from_node == "d")
			.map(|m| m.text)
			.collect::<Vec<_>>()
	};
	until("a to keep d's first two short messages", async || {
		from_d().await == ["one", "two"]
	})
	.await;
	until("a to acknowledge all four", async || store.outbox_len() == 0).await;
	assert_eq!(from_d().await, ["one", "two"], "a third unread one was kept");

	// a sends d no notices, so d cannot say a person is active at b (where a's notices would then go).
	let touch = sc_proto::PresenceTouch {
		node: "b".into(),
		ts_ms: now_ms(),
	};
	dm.send(Dest::Broadcast, kind::PRESENCE_TOUCH, to_cbor(&touch).unwrap(), false)
		.await
		.unwrap();
	tokio::time::sleep(Duration::from_millis(500)).await;
	let ApiResponse::PresenceReport { nodes, .. } = a.ask(ApiRequest::Presence).await else {
		panic!("no presence report")
	};
	let b_seen = nodes.iter().find(|(n, ..)| n == "b").map(|(_, p, _)| p.prompt_age_ms);
	assert_eq!(b_seen, Some(None), "a took d's word that someone typed at b");

	// A prompt marks the machine it was typed at, with the time of the key.
	let typed = async |client_ip: Option<&str>, age_ms| {
		let client_ip = client_ip.map(String::from);
		a.ask(ApiRequest::Touch { client_ip, age_ms }).await;
		let ApiResponse::PresenceReport { nodes, .. } = a.ask(ApiRequest::Presence).await else {
			panic!("no presence report")
		};
		nodes[0].1.prompt_age_ms
	};
	assert_eq!(
		typed(Some("203.0.113.9"), 0).await,
		None,
		"from a machine outside the mesh"
	);
	let minute = 60_000..90_000;
	assert!(typed(None, 60_000).await.is_some_and(|age| minute.contains(&age)));
	assert!(
		typed(None, 600_000).await.is_some_and(|age| minute.contains(&age)),
		"an older key undid a newer one"
	);
	dm.shutdown().await;

	for (h, t) in [(&a, ta), (&b, tb), (&c, tc)] {
		assert!(matches!(h.ask(ApiRequest::Shutdown).await, ApiResponse::Ok));
		tokio::time::timeout(WAIT, t).await.unwrap().unwrap().unwrap();
		assert!(!h.paths.socket().exists() && !h.paths.link_socket().exists());
	}
}

/// The address the first TCP listener is bound to.
async fn listening(h: &Home) -> String {
	let mut at = None;
	until("the listener to open", async || {
		let ApiResponse::Status(s) = h.ask(ApiRequest::Status).await else {
			panic!("no status")
		};
		at = s.listen.first().cloned();
		at.is_some()
	})
	.await;
	at.unwrap()
}

/// Open an invite on `h`: its code, and the stream that tells how it ends.
async fn invite(h: &Home, group: &str) -> (String, Client) {
	invite_for(h, group, 1).await
}

/// Open an invite for `uses` machines on `h`.
async fn invite_for(h: &Home, group: &str, uses: u32) -> (String, Client) {
	let mut c = Client::connect(&h.paths, false, Duration::ZERO).await.unwrap();
	let req = ApiRequest::Invite {
		group: group.into(),
		ttl_s: 120,
		uses,
		no_mdns: false,
	};
	c.start(&req).await.unwrap();
	match c.next().await.unwrap() {
		Some(ApiResponse::Invited { code, .. }) => (code, c),
		other => panic!("{other:?}"),
	}
}

/// `h`'s groups.
async fn groups(h: &Home) -> Vec<sc_proto::api::GroupStatus> {
	match h.ask(ApiRequest::Groups).await {
		ApiResponse::Groups { groups } => groups,
		other => panic!("{other:?}"),
	}
}

/// The members of group `g` on `h`: name, who introduced it, linked.
async fn members(h: &Home, g: &str) -> Vec<(String, Option<String>, bool)> {
	groups(h)
		.await
		.into_iter()
		.find(|x| x.name == g)
		.map(|x| {
			x.members
				.into_iter()
				.map(|m| (m.name, m.introduced_by, m.linked))
				.collect()
		})
		.unwrap_or_default()
}

async fn ended(c: &mut Client) -> ApiResponse {
	tokio::time::timeout(WAIT, c.next()).await.unwrap().unwrap().unwrap()
}

/// `sc_daemon::join`, saying nothing about its attempts.
async fn join(
	paths: &Paths,
	code: &str,
	at: Option<&str>,
	name: Option<&str>,
	group: Option<&str>,
) -> anyhow::Result<sc_daemon::Joined> {
	sc_daemon::join(paths, code, at, name, group, &|_| {}).await
}

/// A bad network in front of the listener at `to`: its first connections break, each after that many messages from
/// the inviter (0: before the first), and later ones pass whole.
async fn flaky(to: String, cuts: Vec<usize>) -> String {
	let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
	let at = l.local_addr().unwrap().to_string();
	tokio::spawn(async move {
		let mut cuts = cuts.into_iter();
		while let Ok((mut near, _)) = l.accept().await {
			let (mut far, cut) = (tokio::net::TcpStream::connect(&to).await.unwrap(), cuts.next());
			tokio::spawn(async move {
				let Some(cut) = cut else {
					let _ = tokio::io::copy_bidirectional(&mut near, &mut far).await;
					return;
				};
				let ((mut nr, mut nw), (mut fr, mut fw)) = (near.split(), far.split());
				let down = async {
					for passed in 0.. {
						let mut msg = vec![0; 4];
						fr.read_exact(&mut msg).await?;
						let n = u32::from_be_bytes([msg[0], msg[1], msg[2], msg[3]]) as usize;
						msg.resize(4 + n, 0);
						fr.read_exact(&mut msg[4..]).await?;
						if passed == cut {
							break;
						}
						nw.write_all(&msg).await?;
					}
					std::io::Result::Ok(())
				};
				tokio::select! {
					_ = down => {}
					_ = async {
						let _ = tokio::io::copy(&mut nr, &mut fw).await;
						std::future::pending::<()>().await;
					} => {}
				}
			});
		}
	});
	at
}

/// The same slot with other words.
fn wrong(code: &str) -> String {
	let slot = sc_mesh::invite::parse_code(code).unwrap().slot;
	let other = format!("{slot}-acorn-amber");
	if other == code {
		format!("{slot}-acorn-apple")
	} else {
		other
	}
}

fn names(h: &[sc_proto::api::NodeStatus]) -> Vec<String> {
	h.iter().map(|n| n.info.name.clone()).collect()
}

async fn nodes(h: &Home) -> Vec<sc_proto::api::NodeStatus> {
	let ApiResponse::Nodes { nodes } = h.ask(ApiRequest::Nodes).await else {
		panic!("no nodes")
	};
	nodes
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_team_joins_by_invite_sees_only_itself_and_leaves() {
	use Permission::{Introduce, Message};
	let (a, b, c) = (Home::new("a"), Home::new("b"), Home::new("c"));
	// a is the owner's machine with a listener; c is another of the owner's machines; b joins a's team.
	let mut ca = a.config(vec![c.peer(&[Message], false)]);
	ca.listen.tcp = vec!["127.0.0.1:0".into()];
	ca.notify.command = notice_cmd(&NOTICE_KEYS, &a.path("notice.txt"));
	// b's third chat finds two unread and is dropped: it must get the same receipt as the others.
	ca.limits.unread_per_node = 2;
	ca.save(&a.paths).unwrap();
	c.config(vec![a.peer(&[Message], true)]).save(&c.paths).unwrap();
	// b already has a team of its own under the same name as a's.
	let mut cb = b.config(vec![]);
	cb.groups = vec![sc_config::GroupConfig {
		name: "team".into(),
		..Default::default()
	}];
	cb.save(&b.paths).unwrap();
	let (ta, tc, tb) = (a.start().await, c.start().await, b.start().await);
	a.ask(ApiRequest::Register {
		session: session("a", "s-a"),
		activity: None,
		pane: None,
		hint: None,
		person: false,
		notes: false,
		reason: None,
		model: None,
		background: 0,
		worked: false,
	})
	.await;
	sees(&c, "a", |i| !i.sessions.is_empty()).await;
	let at = listening(&a).await;

	let (code, mut waiting) = invite(&a, "team").await;
	let err = join(&b.paths, &wrong(&code), Some(&at), None, None).await.unwrap_err();
	assert!(err.to_string().contains("code is wrong"), "{err:#}");
	// A name already taken in a's mesh is refused, and nothing is saved on either side.
	let imposter = Home::new("c");
	imposter.config(vec![]).save(&imposter.paths).unwrap();
	let err = join(&imposter.paths, &code, Some(&at), None, None).await.unwrap_err();
	assert!(format!("{err:#}").contains("--name"), "{err:#}");
	assert!(Config::load(&imposter.paths).unwrap().peers.is_empty());
	// As the refusal says, it may take another name while nobody knows it, whatever comes of that attempt.
	assert!(join(&imposter.paths, "1-acorn", None, Some("d"), None).await.is_err());
	assert_eq!(
		Config::load(&imposter.paths).unwrap().name,
		"c",
		"a code that is none changes nothing"
	);
	let gone = tokio::net::TcpListener::bind("127.0.0.1:0")
		.await
		.unwrap()
		.local_addr()
		.unwrap()
		.to_string();
	let _ = tokio::time::timeout(
		Duration::from_secs(1),
		join(&imposter.paths, &code, Some(&gone), Some("d"), None),
	)
	.await;
	assert_eq!(Config::load(&imposter.paths).unwrap().name, "d");
	// One of a's own machines joining by mistake keeps both entries as they were.
	let (before_a, before_c) = (Config::load(&a.paths).unwrap(), Config::load(&c.paths).unwrap());
	let err = join(&c.paths, &code, Some(&at), None, None).await.unwrap_err();
	assert!(format!("{err:#}").contains("cannot join here"), "{err:#}");
	assert_eq!(Config::load(&a.paths).unwrap(), before_a);
	assert_eq!(Config::load(&c.paths).unwrap(), before_c);
	assert_eq!(before_a.peers.len(), 1);
	// A wrong code and two refusals were three failed attempts: that invite is closed.
	assert!(matches!(ended(&mut waiting).await, ApiResponse::Error { .. }));

	let (code, mut waiting) = invite(&a, "team").await;
	let joined = join(&b.paths, &code, Some(&at), None, None).await.unwrap();
	assert_eq!(
		(joined.peer.as_str(), joined.group.as_str(), joined.suggested.as_str()),
		("a", "a", "team"),
		"b names its own group, never merging a into its team"
	);
	assert!(matches!(ended(&mut waiting).await, ApiResponse::Joined { name, .. } if name == "b"));
	let late = Home::new("late");
	late.config(vec![]).save(&late.paths).unwrap();
	let err = join(&late.paths, &code, Some(&at), None, None).await.unwrap_err();
	assert!(
		err.to_string().contains("the invite is closed"),
		"an invite is single-use: {err:#}"
	);
	for (h, other, group) in [(&a, "b", "team"), (&b, "a", "a")] {
		let cfg = Config::load(&h.paths).unwrap();
		let p = cfg.peer(other).unwrap();
		assert_eq!(p.group.as_deref(), Some(group));
		assert_eq!(p.allow, [Message, Introduce], "the group's default rights");
		assert!(p.send.is_empty() && cfg.group(group).unwrap().sandbox);
	}
	assert!(matches!(
		Config::load(&b.paths).unwrap().peer("a").unwrap().dial,
		Some(DialSpec::Tcp(ref t)) if *t == at
	));
	assert!(matches!(b.ask(ApiRequest::Reload).await, ApiResponse::Ok));

	// b reaches a over TCP and sees a without its sessions or its other machines; c never hears of b.
	sees(&b, "a", |i| {
		i.sessions.is_empty() && i.peers.iter().all(|p| p.name == "b")
	})
	.await;
	sees(&a, "b", |_| true).await;
	tokio::time::sleep(Duration::from_secs(3)).await;
	assert_eq!(names(&nodes(&b).await), ["b", "a"]);
	let seen_by_c = names(&nodes(&c).await);
	assert!(!seen_by_c.contains(&"b".to_string()), "{seen_by_c:?}");
	let ApiResponse::Sessions { sessions } = b.ask(ApiRequest::Sessions { all: true, group: None }).await else {
		panic!()
	};
	assert!(sessions.iter().all(|s| s.node == "b"), "{sessions:?}");

	// b's chats get one receipt from a as a whole, matching a session or not, and never a read receipt.
	let mut sent = Vec::new();
	for target in ["tester@a", "tester:nobody@a", "tester"] {
		let r = b
			.ask(ApiRequest::Send {
				target: ChatTarget::parse(target, &["tester"]),
				text: "hi".into(),
				from_session: None,
				reply_to: None,
				attachments: vec![],
				group: None,
			})
			.await;
		let ApiResponse::Sent { id } = r else { panic!("{r:?}") };
		sent.push(id);
	}
	let node_a = SessionAddr {
		node: "a".into(),
		agent: String::new(),
		id: String::new(),
	};
	let traffic = async || match b
		.ask(ApiRequest::Traffic {
			since_ms: None,
			limit: None,
		})
		.await
	{
		ApiResponse::Traffic { events } => events,
		other => panic!("{other:?}"),
	};
	until("a node receipt for each of b's chats", async || {
		let events = traffic().await;
		sent.iter()
			.all(|id| events.iter().any(|e| e.id == *id && e.delivered == [node_a.clone()]))
	})
	.await;
	// Only now does a's session read (the third chat was dropped meanwhile): still no read receipt.
	let read = a
		.ask(ApiRequest::Inbox {
			session: Some(addr("a", "s-a")),
			ack: true,
			wait_s: Some(20),
		})
		.await;
	assert!(
		matches!(read, ApiResponse::Messages { ref messages } if !messages.is_empty()),
		"{read:?}"
	);
	tokio::time::sleep(Duration::from_secs(1)).await;
	for e in traffic().await.iter().filter(|e| sent.contains(&e.id)) {
		assert!(e.delivered == [node_a.clone()] && e.read.is_empty(), "{e:?}");
	}

	// b routes notices to a, but a's team is not granted notify: a never runs its command for b.
	let mut cb = Config::load(&b.paths).unwrap();
	cb.peers
		.iter_mut()
		.for_each(|p| p.send = vec![sc_config::Grant::Notify]);
	cb.groups
		.iter_mut()
		.for_each(|g| g.send = vec![sc_config::Grant::Notify]);
	cb.save(&b.paths).unwrap();
	assert!(matches!(b.ask(ApiRequest::Reload).await, ApiResponse::Ok));
	let notice = Notice {
		topic: "t".into(),
		title: "from the team".into(),
		..Default::default()
	};
	let r = b
		.ask(ApiRequest::Notify {
			notice,
			route: Some("a".into()),
		})
		.await;
	assert!(
		matches!(&r, ApiResponse::Notified { shown_on } if shown_on == &["a"]),
		"{r:?}"
	);
	tokio::time::sleep(Duration::from_secs(3)).await;
	assert!(
		!a.path("notice.txt").exists(),
		"a showed a notice from a group not granted notify"
	);

	// Leaving the team removes its peers here; a stops seeing b.
	assert_eq!(
		Config::remove_group(&b.paths, "a").unwrap(),
		Some(vec!["a".to_string()])
	);
	assert!(matches!(b.ask(ApiRequest::Reload).await, ApiResponse::Ok));
	until(
		"a to lose its link to b",
		async || matches!(a.ask(ApiRequest::Status).await, ApiResponse::Status(s) if s.links.iter().all(|l| l.peer != "b")),
	)
	.await;
	assert!(nodes(&b).await.len() == 1);
	let left: Vec<String> = Config::load(&b.paths)
		.unwrap()
		.groups
		.into_iter()
		.map(|g| g.name)
		.collect();
	assert_eq!(left, ["team"]);
	// Into an existing group only when b names it.
	let (code, _waiting) = invite(&a, "team").await;
	let joined = join(&b.paths, &code, Some(&at), None, Some("team")).await.unwrap();
	assert_eq!(joined.group, "team");
	assert_eq!(
		Config::load(&b.paths).unwrap().peer("a").unwrap().group.as_deref(),
		Some("team")
	);
	for h in [&a, &b, &c] {
		h.ask(ApiRequest::Shutdown).await;
	}
	for t in [ta, tb, tc] {
		t.await.unwrap().unwrap();
	}
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_group_has_one_unread_total() {
	four_chats_from_a_group_keep_three(|l| l.unread_per_group = 3).await;
}

/// R6. All members of a group share one node's hourly chat budget, so the names it introduces add none.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_group_has_one_hourly_chat_budget() {
	four_chats_from_a_group_keep_three(|l| l.chat_per_hour = 3).await;
}

/// Two members of a group send two chats each to `a`, whose limits `set` lowers so that only three fit.
async fn four_chats_from_a_group_keep_three(set: fn(&mut sc_config::LimitsConfig)) {
	use Permission::Message;
	let (a, m1, m2) = (Home::new("a"), Home::new("m1"), Home::new("m2"));
	let member = |h: &Home| PeerConfig {
		group: Some("team".into()),
		..h.peer(&[Message], false)
	};
	let mut ca = a.config(vec![member(&m1), member(&m2)]);
	ca.groups = vec![sc_config::GroupConfig {
		name: "team".into(),
		..Default::default()
	}];
	set(&mut ca.limits);
	ca.save(&a.paths).unwrap();
	let ta = a.start().await;
	// Bare meshes: each member sends a two chats.
	let mut stores = Vec::new();
	let mut meshes = Vec::new();
	for m in [&m1, &m2] {
		let id = Arc::new(sc_config::load_or_create_identity(&m.paths, m.name).unwrap());
		let store = Arc::new(sc_store::Store::open(&m.paths).unwrap());
		let (_info, info_rx) = watch::channel(NodeInfo::default());
		let (_hb, hb_rx) = watch::channel(Heartbeat::default());
		let cfg = Arc::new(m.config(vec![a.peer(&[Message], false)]));
		let (mesh, _rx) = Mesh::start(cfg, m.paths.clone(), id, store.clone(), info_rx, hb_rx);
		let conn = sc_transport::dial(&DialSpec::Unix(a.paths.link_socket().display().to_string()), &[])
			.await
			.unwrap();
		mesh.attach_dialed(conn, "a".into());
		until("a member to reach a", async || mesh.reachable("a")).await;
		for text in ["one", "two"] {
			let chat = Chat {
				target: ChatTarget {
					node: Some("a".into()),
					..Default::default()
				},
				from_session: None,
				text: format!("{} {text}", m.name),
				reply_to: None,
				ts_ms: now_ms(),
				attachments: vec![],
				passed_on: None,
			};
			mesh.send(Dest::Node("a".into()), kind::CHAT, to_cbor(&chat).unwrap(), true)
				.await
				.unwrap();
		}
		until("a to acknowledge both", async || store.outbox_len() == 0).await;
		stores.push(store);
		meshes.push((mesh, _info, _hb));
	}
	let ApiResponse::Messages { messages } = a
		.ask(ApiRequest::Inbox {
			session: None,
			ack: false,
			wait_s: None,
		})
		.await
	else {
		panic!("no inbox")
	};
	let texts: Vec<String> = messages.into_iter().map(|m| m.text).collect();
	assert_eq!(
		texts,
		["m1 one", "m1 two", "m2 one"],
		"the fourth went over the group's total"
	);
	for (m, ..) in &meshes {
		m.shutdown().await;
	}
	a.ask(ApiRequest::Shutdown).await;
	ta.await.unwrap().unwrap();
}

/// A bare mesh of `h` linked to `a`'s daemon, and its deliveries.
struct Bare {
	mesh: Mesh,
	rx: tokio::sync::mpsc::Receiver<MeshEvent>,
	_feeds: (watch::Sender<NodeInfo>, watch::Sender<Heartbeat>),
}

impl Bare {
	async fn of(h: &Home, a: &Home) -> Self {
		let id = Arc::new(sc_config::load_or_create_identity(&h.paths, h.name).unwrap());
		let store = Arc::new(sc_store::Store::open(&h.paths).unwrap());
		let (info, info_rx) = watch::channel(NodeInfo::default());
		let (hb, hb_rx) = watch::channel(Heartbeat::default());
		let cfg = Arc::new(h.config(vec![a.peer(&[Permission::Message], false)]));
		let (mesh, rx) = Mesh::start(cfg, h.paths.clone(), id, store, info_rx, hb_rx);
		let conn = sc_transport::dial(&DialSpec::Unix(a.paths.link_socket().display().to_string()), &[])
			.await
			.unwrap();
		mesh.attach_dialed(conn, "a".into());
		until("a bare node to reach a", async || mesh.reachable("a")).await;
		Self {
			mesh,
			rx,
			_feeds: (info, hb),
		}
	}

	async fn send<T: serde::Serialize>(&self, kind: u16, body: &T) {
		let to = Dest::Node("a".into());
		self.mesh.send(to, kind, to_cbor(body).unwrap(), true).await.unwrap();
	}

	/// The next body of `kind`.
	async fn next<T: serde::de::DeserializeOwned>(&mut self, kind: u16) -> T {
		let get = async {
			loop {
				if let Some(MeshEvent::Delivery(d)) = self.rx.recv().await
					&& d.kind == kind
				{
					return from_cbor(&d.body).unwrap();
				}
			}
		};
		tokio::time::timeout(WAIT, get).await.expect("a delivery")
	}
}

async fn unread(h: &Home, s: &SessionAddr, ack: bool) -> Vec<sc_proto::api::InboxItem> {
	let session = Some(s.clone());
	match h
		.ask(ApiRequest::Inbox {
			session,
			ack,
			wait_s: None,
		})
		.await
	{
		ApiResponse::Messages { messages } => messages,
		_ => panic!("no inbox"),
	}
}

fn chat_to(to: &SessionAddr, text: &str) -> Chat {
	Chat {
		target: ChatTarget {
			node: Some(to.node.clone()),
			agent: Some(to.agent.clone()),
			session: Some(to.id.clone()),
		},
		from_session: None,
		text: text.into(),
		reply_to: None,
		ts_ms: now_ms(),
		attachments: vec![],
		passed_on: None,
	}
}

/// `a`, a member `g` of its group team and an own peer `n`, with the limits and files `set` makes.
async fn a_with_a_member_and_a_peer(
	set: impl FnOnce(&Home, &mut Config),
) -> (Home, Bare, Bare, tokio::task::JoinHandle<anyhow::Result<()>>, [Home; 2]) {
	let (a, g, n) = (Home::new("a"), Home::new("g"), Home::new("n"));
	let member = PeerConfig {
		group: Some("team".into()),
		..g.peer(&[Permission::Message], false)
	};
	let mut ca = a.config(vec![member, n.peer(&[Permission::Message], false)]);
	ca.groups = vec![sc_config::GroupConfig {
		name: "team".into(),
		..Default::default()
	}];
	set(&a, &mut ca);
	ca.save(&a.paths).unwrap();
	let ta = a.start().await;
	let (bg, bn) = (Bare::of(&g, &a).await, Bare::of(&n, &a).await);
	(a, bg, bn, ta, [g, n])
}

/// A target that stays silent is given up after `wait_s`, one that says it still opens the session is not, and an older
/// one that knows nothing of models is named.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_handover_waits_for_signs_of_life_only() {
	use sc_proto::handoff::{HandoffMsg, Opened};
	let (a, g, mut n, ta, _homes) = a_with_a_member_and_a_peer(|_, _| {}).await;
	n._feeds.0.send_replace(NodeInfo {
		name: "n".into(),
		features: vec![sc_proto::FEATURE_HANDOFF_PLAN.into()],
		handoff_from: vec!["a".into()],
		..Default::default()
	});
	sees(&a, "n", |i| !i.handoff_from.is_empty()).await;
	let old = SessionAddr {
		agent: "claude".into(),
		..addr("a", "0e3f4c2a-1111-4222-8333-444455556666")
	};
	let reply = a
		.ask(ApiRequest::Register {
			session: SessionInfo {
				agent: "claude".into(),
				..session("a", &old.id)
			},
			activity: None,
			pane: None,
			hint: None,
			person: false,
			notes: false,
			reason: None,
			model: None,
			background: 0,
			worked: false,
		})
		.await;
	assert!(matches!(reply, ApiResponse::Ok), "{reply:?}");
	let ask = ApiRequest::HandoffTo {
		node: "n".into(),
		session: old,
		agent: None,
		fresh: true,
		brief: String::new(),
		sync: false,
		model: Some("haiku".into()),
		wait_s: Some(5),
		keep: true,
	};
	let hand_over = async |ask: &ApiRequest| {
		let mut c = Client::connect(&a.paths, false, WAIT).await.unwrap();
		let begun = std::time::Instant::now();
		c.start(ask).await.unwrap();
		let mut notes = Vec::new();
		loop {
			match c.next().await.unwrap().unwrap() {
				ApiResponse::Note { message, .. } => notes.push(message),
				end => return (notes, end, begun.elapsed()),
			}
		}
	};

	let (notes, end, took) = hand_over(&ask).await;
	let want = "still waiting for n to say that it has the session (3 s)";
	assert!(notes.iter().any(|n| n == want), "{notes:?}");
	assert!(
		matches!(&end, ApiResponse::Error { message } if message == "sending to n: no progress for 5 s"),
		"{end:?}"
	);
	assert!(took < Duration::from_secs(9), "{took:?}");

	let target = async {
		loop {
			let Some(MeshEvent::Delivery(d)) = n.rx.recv().await else {
				continue;
			};
			let have = |key, transcript, seq| HandoffMsg::Have {
				key,
				transcript,
				folder: true,
				patch_lost: false,
				seq,
				patch: true,
			};
			static PLANS: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);
			match d.kind {
				kind::HANDOFF | kind::HANDOFF_GO => match from_cbor(&d.body).unwrap() {
					HandoffMsg::State(st) => n.send(kind::HANDOFF, &have(st.key, st.transcript_len, st.seq)).await,
					// 9 s from the first one on.
					HandoffMsg::Plan(p) if PLANS.fetch_add(1, std::sync::atomic::Ordering::Relaxed) < 3 => {
						assert_eq!(p.model, "haiku");
						n.send(kind::HANDOFF_GO, &have(p.key, 0, p.at_ms)).await;
					}
					HandoffMsg::Plan(p) => {
						let o = Opened {
							key: p.key,
							at: "tmux:work:1".into(),
							note: "new session".into(),
							at_ms: p.at_ms,
							..Default::default()
						};
						n.send(kind::HANDOFF_GO, &HandoffMsg::Done { opened: vec![o] }).await;
						std::future::pending::<()>().await;
					}
					_ => {}
				},
				_ => {}
			}
		}
	};
	let (notes, end, took) = tokio::select! {
		r = hand_over(&ask) => r,
		() = target => unreachable!(),
	};
	assert!(
		notes
			.iter()
			.any(|n| n.starts_with("still waiting for n to open it (3 s)")),
		"{notes:?}"
	);
	assert!(took > Duration::from_secs(5), "{took:?}");
	let ApiResponse::Handoff { opened, .. } = &end else {
		panic!("{end:?}")
	};
	assert!(
		opened[0]
			.note
			.starts_with("new session; with that machine's default model, not haiku: n runs an older"),
		"{end:?}"
	);
	n.mesh.shutdown().await;
	g.mesh.shutdown().await;
	a.ask(ApiRequest::Shutdown).await;
	ta.await.unwrap().unwrap();
}

/// The old session ended, and its node started again: only its own messages go on, each until the other node says that
/// it has it, and one from a group's member is marked so that it wakes nobody there.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_message_is_passed_on_until_the_other_node_has_it() {
	let (old, new) = (addr("a", "old"), addr("n", "new"));
	let (a, g, mut n, ta, _homes) = a_with_a_member_and_a_peer(|a, c| {
		let hour = 3600 * 1000;
		// Longer ago than messages follow by default.
		c.handoff.follow_days = 9;
		let at = now_ms() - 8 * 24 * hour;
		let follow = serde_json::json!({"k": {"agent": "tester", "id": "old", "started_ms": now_ms() - hour,
			"to": new, "at_ms": at}});
		let dir = a.paths.state_dir.join("handoff");
		std::fs::create_dir_all(&dir).unwrap();
		std::fs::write(dir.join("follow.json"), follow.to_string()).unwrap();
		// To every session of the node, hours before the old one started.
		let broad = serde_json::json!({
			"item": {"id": sc_proto::MsgId::random(), "from_node": "n", "from_session": null, "text": "for all",
				"ts_ms": 1, "reply_to": null, "read": false},
			"target": {"node": "a", "agent": null, "session": null}, "read_by": [], "arrived_ms": now_ms() - 3 * hour
		});
		let store = sc_store::Store::open(&a.paths).unwrap();
		store.inbox_add(serde_json::from_value(broad).unwrap()).unwrap();
	})
	.await;
	g.send(kind::CHAT, &chat_to(&old, "from a member")).await;
	let first: Chat = n.next(kind::CHAT).await;
	assert_eq!(
		first.text,
		"[passed on from tester:old@a; sent by g of group team]\nfrom a member"
	);
	let p = first.passed_on.unwrap();
	assert!(p.quiet, "it may wake nobody at a");
	assert_eq!(p.group.as_deref(), Some("team"));
	// No answer came, so it goes again, as the same message, and waits at a.
	assert!(unread(&a, &old, false).await.iter().any(|m| m.text == "from a member"));
	let again: Chat = n.next(kind::CHAT).await;
	assert_eq!(again.passed_on.unwrap().id, p.id);
	let receipt = sc_proto::ChatReceipt {
		msg_id: sc_proto::passed_id(p.id, &new),
		session: new,
		state: sc_proto::ReceiptState::Delivered,
	};
	n.send(kind::CHAT_RECEIPT, &receipt).await;
	until("a to be done with it", async || {
		!unread(&a, &old, false).await.iter().any(|m| m.text == "from a member")
	})
	.await;
	// The next one that goes on is the next one sent: the broad one never went.
	n.send(kind::CHAT, &chat_to(&old, "from a peer")).await;
	let next: Chat = n.next(kind::CHAT).await;
	assert!(next.text.ends_with("from a peer"), "{}", next.text);
	assert!(!next.passed_on.unwrap().quiet);
	n.mesh.shutdown().await;
	g.mesh.shutdown().await;
	a.ask(ApiRequest::Shutdown).await;
	ta.await.unwrap().unwrap();
}

/// The node of the successor keeps a message once however often it comes, says so each time, and takes only as many as
/// leave room for the sender's own messages.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_message_passed_on_is_kept_once_and_waits_for_room() {
	let (a, g, mut n, ta, _homes) = a_with_a_member_and_a_peer(|_, c| {
		(c.limits.unread_per_node, c.limits.chat_text_kb) = (4, 1);
	})
	.await;
	let new = addr("a", "new");
	let passed = |text: &str| {
		let mut c = chat_to(&new, text);
		c.passed_on = Some(sc_proto::PassedOn {
			id: sc_proto::MsgId::random(),
			quiet: true,
			group: Some("team".into()),
		});
		c
	};
	let id = |c: &Chat| sc_proto::passed_id(c.passed_on.as_ref().unwrap().id, &new);
	let (one, long, third) = (passed("one"), passed(&"x".repeat(5000)), passed("third"));
	for c in [&one, &one, &long] {
		n.send(kind::CHAT, c).await;
		let r: sc_proto::ChatReceipt = n.next(kind::CHAT_RECEIPT).await;
		assert_eq!((r.msg_id, r.session), (id(c), new.clone()));
	}
	// Half of a's four places are taken: the third waits, and a message of n's own still fits.
	n.send(kind::CHAT, &third).await;
	n.send(kind::CHAT, &chat_to(&new, "its own")).await;
	until("n's own message", async || {
		unread(&a, &new, false).await.iter().any(|m| m.text == "its own")
	})
	.await;
	let all = unread(&a, &new, true).await;
	assert_eq!(all.len(), 3, "{all:?}");
	assert_eq!((all[0].text.as_str(), all[0].id), ("one", id(&one)));
	assert!(all[0].passed_on.as_ref().is_some_and(|p| p.quiet));
	assert!(all[1].text.len() <= 1024 && all[1].text.ends_with("inbox of the old session]"));
	// Read by now, so there is room.
	n.send(kind::CHAT, &third).await;
	until("the third", async || {
		unread(&a, &new, false).await.iter().any(|m| m.text == "third")
	})
	.await;
	// A member of a group passes nothing on.
	g.send(kind::CHAT, &passed("a member's")).await;
	until("the member's message", async || {
		let all = unread(&a, &new, false).await;
		all.iter().any(|m| m.text == "a member's" && m.passed_on.is_none())
	})
	.await;
	n.mesh.shutdown().await;
	g.mesh.shutdown().await;
	a.ask(ApiRequest::Shutdown).await;
	ta.await.unwrap().unwrap();
}

/// F11. A code holder who knows a member's name and key, but not its secret, cannot pass for it in a repeated join:
/// refused, and that counts as a failed attempt. The member itself joins again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_repeated_join_proves_the_key() {
	let (a, b) = (Home::new("a"), Home::new("b"));
	let mut ca = a.config(vec![PeerConfig {
		group: Some("team".into()),
		..b.peer(&[Permission::Message], false)
	}]);
	ca.groups = vec![sc_config::GroupConfig {
		name: "team".into(),
		..Default::default()
	}];
	ca.listen.tcp = vec!["127.0.0.1:0".into()];
	ca.save(&a.paths).unwrap();
	b.config(vec![]).save(&b.paths).unwrap();
	let ta = a.start().await;
	let at = listening(&a).await;
	let (code, mut waiting) = invite(&a, "team").await;
	let s = tokio::net::TcpStream::connect(&at).await.unwrap();
	let mut ch = sc_mesh::invite::join(s, &code).await.unwrap();
	let posing = sc_mesh::invite::Card {
		name: "b".into(),
		key: b.key.as_bytes().to_vec(),
		tcp: None,
		hub: None,
		sig: vec![7; 4741],
	};
	ch.send(&sc_mesh::invite::Msg::Hello(posing)).await.unwrap();
	assert!(matches!(ch.recv().await, Ok(sc_mesh::invite::Msg::Refused { .. })));
	for _ in 0..2 {
		let s = tokio::net::TcpStream::connect(&at).await.unwrap();
		let mut ch = sc_mesh::invite::join(s, &wrong(&code)).await.unwrap();
		ch.send(&sc_mesh::invite::Msg::Done).await.unwrap();
		assert!(ch.recv().await.is_err());
	}
	match ended(&mut waiting).await {
		ApiResponse::Error { message } => assert!(message.contains("3 failed attempts"), "{message}"),
		other => panic!("{other:?}"),
	}
	let (code, _waiting) = invite(&a, "team").await;
	join(&b.paths, &code, Some(&at), None, None).await.unwrap();
	let kept = Config::load(&a.paths).unwrap();
	assert!(kept.peers.len() == 1 && kept.peer("b").is_some_and(|p| p.key == b.key));
	a.ask(ApiRequest::Shutdown).await;
	ta.await.unwrap().unwrap();
}

/// F10. Two machines under one name join through two invites at once: one is saved, the other refused, and the
/// first entry stays.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_invites_never_save_one_name() {
	let a = Home::new("a");
	let mut ca = a.config(vec![]);
	ca.listen.tcp = vec!["127.0.0.1:0".into()];
	ca.save(&a.paths).unwrap();
	let ta = a.start().await;
	let at = listening(&a).await;
	let (one, two) = (Home::new("same"), Home::new("same"));
	for h in [&one, &two] {
		h.config(vec![]).save(&h.paths).unwrap();
	}
	let ((c1, _w1), (c2, _w2)) = (invite(&a, "red").await, invite(&a, "blue").await);
	let (r1, r2) = tokio::join!(
		join(&one.paths, &c1, Some(&at), None, None),
		join(&two.paths, &c2, Some(&at), None, None)
	);
	assert!(r1.is_ok() != r2.is_ok(), "exactly one: {r1:?} {r2:?}");
	let saved = Config::load(&a.paths).unwrap();
	let winner = if r1.is_ok() { &one } else { &two };
	let p = saved.peer("same").unwrap();
	assert_eq!(p.key, winner.key, "the first entry stays");
	assert_eq!(saved.peers.len(), 1);
	a.ask(ApiRequest::Shutdown).await;
	ta.await.unwrap().unwrap();
}

/// R8. The owner adds peer `b` to config.toml (`peer add` writes, then asks for a reload). A joiner named `b` that
/// confirms before the reload is checked against the file, not the daemon's older config: the owner's entry stays.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_join_never_overwrites_a_peer_the_daemon_has_not_loaded_yet() {
	let a = Home::new("a");
	let mut ca = a.config(vec![]);
	ca.listen.tcp = vec!["127.0.0.1:0".into()];
	ca.save(&a.paths).unwrap();
	let ta = a.start().await;
	let at = listening(&a).await;
	let (code, _waiting) = invite(&a, "team").await;
	let own = sc_proto::Identity::generate("b").public();
	Config::upsert_peer(&a.paths, &PeerConfig::new("b", own.clone())).unwrap();
	let b = Home::new("b");
	b.config(vec![]).save(&b.paths).unwrap();
	let err = join(&b.paths, &code, Some(&at), None, None).await.unwrap_err();
	assert!(format!("{err:#}").contains("cannot join here"), "{err:#}");
	let p = Config::load(&a.paths).unwrap().peer("b").cloned().unwrap();
	assert_eq!((p.key, p.group), (own, None), "the owner's entry stays");
	a.ask(ApiRequest::Shutdown).await;
	ta.await.unwrap().unwrap();
}

/// R8 as the review stated it: a member kicked on disk, before the daemon reloads, joins again. The join must not
/// write it back.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_member_kicked_on_disk_is_not_written_back_by_a_join() {
	let a = Home::new("a");
	let mut ca = a.config(vec![]);
	ca.listen.tcp = vec!["127.0.0.1:0".into()];
	ca.save(&a.paths).unwrap();
	let ta = a.start().await;
	let at = listening(&a).await;
	let (code, _waiting) = invite(&a, "team").await;
	let b = Home::new("b");
	b.config(vec![]).save(&b.paths).unwrap();
	// The inviter reloads before it answers, so b is loaded once this returns.
	join(&b.paths, &code, Some(&at), None, None).await.unwrap();
	Config::kick(&a.paths, "team", "b").unwrap();
	let again = join(&b.paths, &code, Some(&at), None, None).await;
	assert!(
		Config::load(&a.paths).unwrap().peer("b").is_none(),
		"the kick stays on disk ({again:?})"
	);
	a.ask(ApiRequest::Shutdown).await;
	ta.await.unwrap().unwrap();
}

/// A join whose connection breaks at every stage goes on until it is done, and none of that costs the invite one of
/// its three wrong codes. The last break loses `Done`: the inviter saved the joiner, and the next attempt completes it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_join_goes_on_when_the_network_breaks_it() {
	let (a, b, c) = (Home::new("a"), Home::new("b"), Home::new("c"));
	let mut ca = a.config(vec![]);
	ca.listen.tcp = vec!["127.0.0.1:0".into()];
	ca.save(&a.paths).unwrap();
	for h in [&b, &c] {
		h.config(vec![]).save(&h.paths).unwrap();
	}
	let ta = a.start().await;
	let at = listening(&a).await;
	let (code, mut waiting) = invite_for(&a, "team", 2).await;
	let bad = flaky(at.clone(), vec![0, 0, 0, 1, 2]).await;
	let j = join(&b.paths, &code, Some(&bad), None, None).await.unwrap();
	assert_eq!(
		(j.peer.as_str(), j.again),
		("a", false),
		"new to b, whatever a saved before"
	);
	assert!(
		Config::load(&b.paths)
			.unwrap()
			.peer("a")
			.is_some_and(|p| p.key == a.key)
	);
	assert!(
		Config::load(&a.paths)
			.unwrap()
			.peer("b")
			.is_some_and(|p| p.key == b.key)
	);
	for _ in 0..2 {
		assert!(matches!(ended(&mut waiting).await, ApiResponse::Joined { name, left: 1 } if name == "b"));
	}
	// Two wrong codes still leave it open, so the five breaks were not counted as such.
	for _ in 0..2 {
		let e = join(&c.paths, &wrong(&code), Some(&at), None, None).await.unwrap_err();
		assert_eq!(e.to_string(), "the code is wrong");
	}
	// The last use, with its `Done` lost: the invite is over, but still answers the machine it admitted.
	let bad = flaky(at.clone(), vec![2]).await;
	join(&c.paths, &code, Some(&bad), None, None).await.unwrap();
	assert!(Config::load(&c.paths).unwrap().peer("a").is_some());
	assert_eq!(Config::load(&a.paths).unwrap().peers.len(), 2);
	assert!(matches!(ended(&mut waiting).await, ApiResponse::Joined { name, left: 0 } if name == "c"));
	a.ask(ApiRequest::Shutdown).await;
	ta.await.unwrap().unwrap();
}

/// Whoever poses as the inviter can test one guess at the code against each `Hello`. A joiner sends two at most
/// while it gets no answer, however the connection ends: reset here, with the `Hello` unread.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_false_inviter_gets_two_guesses() {
	let b = Home::new("b");
	b.config(vec![]).save(&b.paths).unwrap();
	let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
	let at = l.local_addr().unwrap().to_string();
	let seen = Arc::new(std::sync::atomic::AtomicU32::new(0));
	let count = seen.clone();
	tokio::spawn(async move {
		while let Ok((s, _)) = l.accept().await {
			let guess = sc_mesh::invite::accept(s, |_| Some("7-acorn-amber".into())).await;
			tokio::time::sleep(Duration::from_millis(300)).await;
			count.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
			drop(guess);
		}
	});
	let e = join(&b.paths, "7-crystal-orbit", Some(&at), None, None)
		.await
		.unwrap_err();
	assert_eq!(seen.load(std::sync::atomic::Ordering::Relaxed), 2, "{e:#}");
	assert!(e.to_string().contains("the code is wrong, or"), "{e:#}");
}

/// `[listen] tcp` follows a reload both ways: a new address opens, a removed one closes, without a restart.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_reload_opens_and_closes_listeners() {
	let a = Home::new("a");
	let mut ca = a.config(vec![]);
	ca.save(&a.paths).unwrap();
	let ta = a.start().await;
	let free = async || {
		let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
		l.local_addr().unwrap().to_string()
	};
	let (one, two) = (free().await, free().await);
	for want in [vec![one.clone()], vec![two.clone()], vec![]] {
		ca.listen.tcp = want.clone();
		ca.save(&a.paths).unwrap();
		assert!(matches!(a.ask(ApiRequest::Reload).await, ApiResponse::Ok));
		until(
			"the listeners to follow",
			async || matches!(a.ask(ApiRequest::Status).await, ApiResponse::Status(s) if s.listen == want),
		)
		.await;
		for at in [&one, &two] {
			let open = tokio::net::TcpStream::connect(at).await.is_ok();
			assert_eq!(open, want.contains(at), "{at} with {want:?}");
		}
	}
	a.ask(ApiRequest::Shutdown).await;
	ta.await.unwrap().unwrap();
}

/// A whole team types the code at the same moment: more machines than may wait for a turn, and all of them get in.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn eight_machines_join_at_once() {
	let a = Home::new("a");
	let mut ca = a.config(vec![]);
	ca.listen.tcp = vec!["127.0.0.1:0".into()];
	ca.save(&a.paths).unwrap();
	let ta = a.start().await;
	let at = listening(&a).await;
	let (code, _waiting) = invite_for(&a, "team", 8).await;
	eight_join(&a, code, Some(at)).await;
	a.ask(ApiRequest::Shutdown).await;
	ta.await.unwrap().unwrap();
}

/// Eight machines join `a` with `code` at the same moment, and all of them get in.
async fn eight_join(a: &Home, code: String, at: Option<String>) {
	let mut joins = tokio::task::JoinSet::new();
	for name in ["b", "c", "d", "e", "f", "g", "h", "i"] {
		let (code, at) = (code.clone(), at.clone());
		joins.spawn_blocking(move || {
			let h = Home::new(name);
			h.config(vec![]).save(&h.paths).unwrap();
			tokio::runtime::Handle::current()
				.block_on(join(&h.paths, &code, at.as_deref(), None, None))
				.map(|_| ())
		});
	}
	while let Some(r) = joins.join_next().await {
		r.unwrap().unwrap();
	}
	assert_eq!(Config::load(&a.paths).unwrap().peers.len(), 8);
}

/// A hub in a runtime of its own, so that dropping it kills every connection as the end of its process would.
struct Hub(Option<tokio::runtime::Runtime>);

impl Hub {
	async fn start(at: &str) -> (Self, String) {
		let l = std::net::TcpListener::bind(at).unwrap();
		l.set_nonblocking(true).unwrap();
		let at = l.local_addr().unwrap().to_string();
		let rt = tokio::runtime::Builder::new_multi_thread()
			.worker_threads(1)
			.enable_all()
			.build()
			.unwrap();
		rt.spawn(async move {
			let l = tokio::net::TcpListener::from_std(l).unwrap();
			sc_transport::hub::serve(vec![l], vec![], 1000).await;
		});
		(Self(Some(rt)), at)
	}
}

impl Drop for Hub {
	fn drop(&mut self) {
		if let Some(rt) = self.0.take() {
			rt.shutdown_background();
		}
	}
}

/// The hub in `h`'s status.
async fn hub_of(h: &Home) -> Option<sc_proto::api::HubStatus> {
	match h.ask(ApiRequest::Status).await {
		ApiResponse::Status(s) => s.hub,
		other => panic!("{other:?}"),
	}
}

async fn links(h: &Home) -> usize {
	match h.ask(ApiRequest::Status).await {
		ApiResponse::Status(s) => s.links.len(),
		other => panic!("{other:?}"),
	}
}

/// Two machines that nobody can connect to, as behind two routers: neither listens. The code alone joins them, their
/// link goes through the hub, and it comes back after the hub was away.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_code_with_a_hub_joins_machines_that_do_not_listen() {
	let (a, b) = (Home::new("a"), Home::new("b"));
	for h in [&a, &b] {
		h.config(vec![]).save(&h.paths).unwrap();
	}
	let ta = a.start().await;
	// A hub that does not answer is not kept.
	let dead = ApiRequest::Hub {
		at: "127.0.0.1:1".into(),
	};
	assert!(matches!(a.ask(dead).await, ApiResponse::Error { message } if message.contains("no answer from the hub")));
	assert_eq!(hub_of(&a).await, None);
	let (hub, at) = Hub::start("127.0.0.1:0").await;
	assert!(matches!(
		a.ask(ApiRequest::Hub { at: at.clone() }).await,
		ApiResponse::Ok
	));
	until("a to wait at the hub", async || {
		hub_of(&a).await.is_some_and(|h| h.waiting)
	})
	.await;
	let (code, mut waiting) = invite(&a, "team").await;
	assert!(code.ends_with(&format!("@{at}")), "{code}");
	let e = join(&b.paths, &format!("{}@{at}", wrong_three(&code)), None, None, None).await;
	assert_eq!(e.unwrap_err().to_string(), "the code is wrong");
	let j = join(&b.paths, &code, None, None, None).await.unwrap();
	assert_eq!(j.peer, "a");
	assert!(matches!(ended(&mut waiting).await, ApiResponse::Joined { name, left: 0 } if name == "b"));
	let dial = |h: &Home, peer: &str| Config::load(&h.paths).unwrap().peer(peer).unwrap().dial.clone();
	let to_a = DialSpec::Hub(hub_of(&a).await.unwrap().addr);
	assert_eq!(dial(&b, "a"), Some(to_a), "b dials a through the hub");
	assert_eq!(dial(&a, "b"), None, "b waits nowhere, so a does not dial");
	let tb = b.start().await;
	sees(&a, "b", |_| true).await;
	sees(&b, "a", |_| true).await;
	drop(hub);
	until("both links to break", async || links(&a).await + links(&b).await == 0).await;
	assert!(hub_of(&a).await.is_some_and(|h| h.error.is_some() || !h.waiting));
	let (_hub, _) = Hub::start(&at).await;
	until("the link to come back", async || {
		links(&a).await == 1 && links(&b).await == 1
	})
	.await;
	for (h, t) in [(&a, ta), (&b, tb)] {
		h.ask(ApiRequest::Shutdown).await;
		t.await.unwrap().unwrap();
	}
}

/// `code`'s number with three other words.
fn wrong_three(code: &str) -> String {
	let c = sc_mesh::invite::parse_code(code).unwrap();
	let other = format!("{}-acorn-amber-anchor", c.slot);
	assert_ne!(other, c.secret);
	other
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn eight_machines_join_through_a_hub_at_once() {
	let a = Home::new("a");
	let (_hub, at) = Hub::start("127.0.0.1:0").await;
	let mut ca = a.config(vec![]);
	ca.hub.at = at;
	ca.save(&a.paths).unwrap();
	let ta = a.start().await;
	let (code, _waiting) = invite_for(&a, "team", 8).await;
	eight_join(&a, code, None).await;
	a.ask(ApiRequest::Shutdown).await;
	ta.await.unwrap().unwrap();
}

/// The way to the hub breaks again and again, for the inviter and the joiner alike, at any point of what they say:
/// the first connections end after a few bytes, each a little later than the one before.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_join_through_a_hub_survives_a_bad_line() {
	let (a, b) = (Home::new("a"), Home::new("b"));
	let (_hub, to) = Hub::start("127.0.0.1:0").await;
	let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
	let at = l.local_addr().unwrap().to_string();
	tokio::spawn(async move {
		let mut lives = [10, 33, 34, 40, 34, 60, 34, 90, 200, 34, 4000, 34, 8000].into_iter();
		while let Ok((mut near, _)) = l.accept().await {
			let (mut far, life) = (tokio::net::TcpStream::connect(&to).await.unwrap(), lives.next());
			tokio::spawn(async move {
				let Some(life) = life else {
					let _ = tokio::io::copy_bidirectional(&mut near, &mut far).await;
					return;
				};
				let ((mut nr, mut nw), (fr, mut fw)) = (near.split(), far.split());
				let mut down = fr.take(life);
				tokio::select! {
					_ = tokio::io::copy(&mut down, &mut nw) => {}
					_ = tokio::io::copy(&mut nr, &mut fw) => {}
				}
			});
		}
	});
	for h in [&a, &b] {
		let mut c = h.config(vec![]);
		if h.name == "a" {
			c.hub.at = at.clone();
		}
		c.save(&h.paths).unwrap();
	}
	let ta = a.start().await;
	until("a to wait at the hub", async || {
		hub_of(&a).await.is_some_and(|h| h.waiting)
	})
	.await;
	// The number too may need several attempts: whoever invites asks again.
	let mut got = None;
	until("an invite with a number at the hub", async || {
		let (code, c) = invite_or_not(&a).await;
		if code.contains('@') {
			got = Some((code, c));
		}
		got.is_some()
	})
	.await;
	let (code, _waiting) = got.unwrap();
	let j = join(&b.paths, &code, None, None, None).await.unwrap();
	assert_eq!(j.peer, "a");
	assert_eq!(Config::load(&a.paths).unwrap().peers.len(), 1);
	a.ask(ApiRequest::Shutdown).await;
	ta.await.unwrap().unwrap();
}

/// An invite's code, or nothing when the daemon could not open one.
async fn invite_or_not(h: &Home) -> (String, Client) {
	let mut c = Client::connect(&h.paths, false, Duration::ZERO).await.unwrap();
	let req = ApiRequest::Invite {
		group: "team".into(),
		ttl_s: 120,
		uses: 1,
		no_mdns: true,
	};
	c.start(&req).await.unwrap();
	match c.next().await.unwrap() {
		Some(ApiResponse::Invited { code, .. }) => (code, c),
		_ => (String::new(), c),
	}
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn refused_joins_look_alike_and_count_as_failures() {
	let (a, c) = (Home::new("a"), Home::new("c"));
	let mut ca = a.config(vec![c.peer(&[Permission::Message], false)]);
	ca.listen.tcp = vec!["127.0.0.1:0".into()];
	ca.save(&a.paths).unwrap();
	let ta = a.start().await;
	let at = listening(&a).await;
	let (code, mut waiting) = invite(&a, "team").await;
	// A new machine under a name a holds, and c's own key under a new name.
	let taken = Home::new("c");
	taken.config(vec![]).save(&taken.paths).unwrap();
	let twin = Home::new("zed");
	std::fs::copy(c.paths.identity_file(), twin.paths.identity_file()).unwrap();
	twin.config(vec![]).save(&twin.paths).unwrap();
	let e1 = join(&taken.paths, &code, Some(&at), None, None).await.unwrap_err();
	let e2 = join(&twin.paths, &code, Some(&at), None, None).await.unwrap_err();
	assert_eq!(format!("{e1:#}"), format!("{e2:#}"), "one answer for both");
	assert!(format!("{e1:#}").contains("cannot join here"), "{e1:#}");
	// Two refusals and one wrong code are the three failed attempts that close it.
	assert!(join(&taken.paths, &wrong(&code), Some(&at), None, None).await.is_err());
	match ended(&mut waiting).await {
		ApiResponse::Error { message } => assert!(message.contains("3 failed attempts"), "{message}"),
		other => panic!("{other:?}"),
	}
	a.ask(ApiRequest::Shutdown).await;
	ta.await.unwrap().unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn three_wrong_codes_close_an_invite_and_the_listener_limits_each_address() {
	let (a, b) = (Home::new("a"), Home::new("b"));
	let mut ca = a.config(vec![]);
	ca.listen.tcp = vec!["127.0.0.1:0".into()];
	ca.listen.handshakes_per_minute = 7;
	ca.save(&a.paths).unwrap();
	b.config(vec![]).save(&b.paths).unwrap();
	let ta = a.start().await;
	let at = listening(&a).await;
	let (code, mut waiting) = invite(&a, "team").await;
	// Someone who sends a valid first message and then nothing holds the invite only briefly, and tested no code.
	let s = tokio::net::TcpStream::connect(&at).await.unwrap();
	let mut stalled = sc_mesh::invite::join(s, &wrong(&code)).await.unwrap();
	assert!(stalled.recv().await.is_err(), "the inviter hangs up");
	tokio::time::sleep(Duration::from_millis(300)).await;
	for _ in 0..3 {
		assert!(join(&b.paths, &wrong(&code), Some(&at), None, None).await.is_err());
	}
	match ended(&mut waiting).await {
		ApiResponse::Error { message } => assert!(message.contains("3 failed attempts"), "{message}"),
		other => panic!("{other:?}"),
	}
	assert!(
		join(&b.paths, &code, Some(&at), None, None).await.is_err(),
		"closed for good"
	);
	assert!(Config::load(&a.paths).unwrap().peers.is_empty() && Config::load(&b.paths).unwrap().peers.is_empty());

	// Five joins used five of the seven connections a minute 127.0.0.1 may open; the eighth is closed at once.
	let mut open = Vec::new();
	for _ in 0..2 {
		open.push(tokio::net::TcpStream::connect(&at).await.unwrap());
	}
	let mut refused = tokio::net::TcpStream::connect(&at).await.unwrap();
	let mut buf = [0u8; 1];
	let n = tokio::time::timeout(Duration::from_secs(2), refused.read(&mut buf)).await;
	assert!(matches!(n, Ok(Ok(0)) | Ok(Err(_))), "{n:?}");
	let wait = tokio::time::timeout(Duration::from_millis(300), open[0].read(&mut buf)).await;
	assert!(
		wait.is_err(),
		"an admitted connection stays open while it may still speak"
	);
	a.ask(ApiRequest::Shutdown).await;
	ta.await.unwrap().unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn parallel_wrong_codes_wait_their_turn_and_still_close_the_invite_at_three() {
	let (a, b) = (Home::new("a"), Home::new("b"));
	let mut ca = a.config(vec![]);
	ca.listen.tcp = vec!["127.0.0.1:0".into()];
	ca.save(&a.paths).unwrap();
	b.config(vec![]).save(&b.paths).unwrap();
	let ta = a.start().await;
	let at = listening(&a).await;
	let (code, mut waiting) = invite_for(&a, "team", 5).await;
	let bad = wrong(&code);
	// Five guesses at once: the listener admits four from one address, they take turns, and three failures close it.
	let (r1, r2, r3, r4, r5) = tokio::join!(
		join(&b.paths, &bad, Some(&at), None, None),
		join(&b.paths, &bad, Some(&at), None, None),
		join(&b.paths, &bad, Some(&at), None, None),
		join(&b.paths, &bad, Some(&at), None, None),
		join(&b.paths, &bad, Some(&at), None, None),
	);
	let errors: Vec<String> = [r1, r2, r3, r4, r5]
		.into_iter()
		.map(|r| r.err().map_or_else(|| "joined".into(), |e| format!("{e:#}")))
		.collect();
	// Only three got a SPAKE2 answer to guess against; the others found the invite closed, or the listener full.
	let answered = errors.iter().filter(|e| e.contains("the code is wrong")).count();
	assert_eq!(answered, 3, "{errors:?}");
	match ended(&mut waiting).await {
		ApiResponse::Error { message } => assert!(message.contains("3 failed attempts"), "{message}"),
		other => panic!("{other:?}"),
	}
	let end = tokio::time::timeout(WAIT, waiting.next()).await.unwrap().unwrap();
	assert!(end.is_none(), "{end:?}");
	let err = join(&b.paths, &code, Some(&at), None, None).await.unwrap_err();
	assert!(format!("{err:#}").contains("no open invite"), "{err:#}");
	assert!(Config::load(&a.paths).unwrap().peers.is_empty() && Config::load(&b.paths).unwrap().peers.is_empty());
	a.ask(ApiRequest::Shutdown).await;
	ta.await.unwrap().unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_invite_for_several_machines_takes_them_in_turn_and_kick_removes_one() {
	use Permission::Message;
	let (a, b, c, d) = (Home::new("a"), Home::new("b"), Home::new("c"), Home::new("d"));
	let mut ca = a.config(vec![]);
	ca.listen.tcp = vec!["127.0.0.1:0".into()];
	ca.save(&a.paths).unwrap();
	for h in [&b, &c, &d] {
		h.config(vec![]).save(&h.paths).unwrap();
	}
	let (ta, tb, tc) = (a.start().await, b.start().await, c.start().await);
	let at = listening(&a).await;
	let invites = async || match a.ask(ApiRequest::Status).await {
		ApiResponse::Status(s) => s.invites,
		other => panic!("{other:?}"),
	};
	assert_eq!(invites().await, 0);
	let refused = a
		.ask(ApiRequest::Invite {
			group: "team".into(),
			ttl_s: 60,
			uses: 33,
			no_mdns: false,
		})
		.await;
	assert!(
		matches!(&refused, ApiResponse::Error { message } if message.contains("1 to 32")),
		"{refused:?}"
	);

	let (code, mut waiting) = invite_for(&a, "team", 3).await;
	assert_eq!(invites().await, 1);
	// Two machines at once: the second waits for the first exchange instead of being turned away.
	let (jb, jc) = tokio::join!(
		join(&b.paths, &code, Some(&at), None, None),
		join(&c.paths, &code, Some(&at), None, None),
	);
	assert_eq!(
		(jb.unwrap().group, jc.unwrap().group),
		("a".to_string(), "a".to_string())
	);
	let mut seen = Vec::new();
	for _ in 0..2 {
		match ended(&mut waiting).await {
			ApiResponse::Joined { name, left } => seen.push((name, left)),
			other => panic!("{other:?}"),
		}
	}
	let lefts: Vec<u32> = seen.iter().map(|s| s.1).collect();
	seen.sort();
	assert_eq!(lefts, [2, 1], "{seen:?}");
	assert_eq!(seen.iter().map(|s| s.0.as_str()).collect::<Vec<_>>(), ["b", "c"]);

	// A repeated join takes no use and changes nothing, not even rights the owner narrowed since.
	let narrowed = PeerConfig {
		allow: vec![Message],
		..Config::load(&a.paths).unwrap().peer("b").unwrap().clone()
	};
	Config::upsert_peer(&a.paths, &narrowed).unwrap();
	assert!(matches!(a.ask(ApiRequest::Reload).await, ApiResponse::Ok));
	let (before_a, before_b) = (Config::load(&a.paths).unwrap(), Config::load(&b.paths).unwrap());
	// As a person would run it: no --group, so b finds a in the group it is in already.
	let again = join(&b.paths, &code, Some(&at), None, None).await.unwrap();
	assert!(again.again && again.group == "a", "{}", again.group);
	assert!(matches!(ended(&mut waiting).await, ApiResponse::Joined { name, left: 1 } if name == "b"));
	assert_eq!(Config::load(&a.paths).unwrap(), before_a);
	assert_eq!(Config::load(&b.paths).unwrap(), before_b);
	assert_eq!(before_a.peer("b").unwrap().allow, [Message]);

	// The last use closes the invite: no error, just the end.
	join(&d.paths, &code, Some(&at), None, None).await.unwrap();
	assert!(matches!(ended(&mut waiting).await, ApiResponse::Joined { name, left: 0 } if name == "d"));
	let end = tokio::time::timeout(WAIT, waiting.next()).await.unwrap().unwrap();
	assert!(end.is_none(), "{end:?}");
	assert_eq!(invites().await, 0);
	let late = Home::new("e");
	late.config(vec![]).save(&late.paths).unwrap();
	let err = join(&late.paths, &code, Some(&at), None, None).await.unwrap_err();
	assert!(err.to_string().contains("the invite is closed"), "{err:#}");

	// a lists its group's members with what each may do; b sees a, and c through a's introduction.
	for h in [&b, &c] {
		assert!(matches!(h.ask(ApiRequest::Reload).await, ApiResponse::Ok));
	}
	until("a to link b and c", async || {
		members(&a, "team").await
			== [
				("b".to_string(), None, true),
				("c".to_string(), None, true),
				("d".to_string(), None, false),
			]
	})
	.await;
	let team = groups(&a).await.into_iter().find(|g| g.name == "team").unwrap();
	assert_eq!(
		(team.allow.as_slice(), team.sandbox),
		(&["message".to_string(), "introduce".to_string()][..], true)
	);
	let rights: Vec<(String, Vec<String>)> = team.members.iter().map(|m| (m.name.clone(), m.allow.clone())).collect();
	assert_eq!(
		rights[0],
		("b".to_string(), vec!["message".to_string()]),
		"b keeps its narrowed rights"
	);
	assert_eq!(team.running_jobs, 0);
	until("a to see b and c online, one hop away", async || {
		let g = groups(&a).await.into_iter().find(|g| g.name == "team").unwrap();
		g.members.iter().take(2).all(|m| m.online && m.hops == Some(1))
	})
	.await;
	until("b to see c through a", async || {
		let m = members(&b, "a").await;
		m.first() == Some(&("a".to_string(), None, true))
			&& m.contains(&("c".to_string(), Some("a".to_string()), false))
	})
	.await;

	until("c to see b through a", async || {
		members(&c, "a")
			.await
			.contains(&("b".to_string(), Some("a".to_string()), false))
	})
	.await;

	// On c, kicking a forgets b, which only a introduced, at once.
	Config::kick(&c.paths, "a", "a").unwrap();
	assert!(matches!(c.ask(ApiRequest::Reload).await, ApiResponse::Ok));
	assert_eq!(names(&nodes(&c).await), ["c"]);
	assert!(members(&c, "a").await.is_empty());

	// Kicking b drops its entry and its key, and a closes the link b still holds.
	let linked = async |h: &Home, peer: &str| matches!(h.ask(ApiRequest::Status).await, ApiResponse::Status(s) if s.links.iter().any(|l| l.peer == peer));
	assert!(linked(&a, "b").await);
	Config::kick(&a.paths, "team", "b").unwrap();
	assert!(matches!(a.ask(ApiRequest::Reload).await, ApiResponse::Ok));
	until(
		"a to lose its link to b",
		async || matches!(a.ask(ApiRequest::Status).await, ApiResponse::Status(s) if s.links.iter().all(|l| l.peer != "b")),
	)
	.await;
	assert!(!names(&nodes(&a).await).contains(&"b".to_string()));
	assert_eq!(
		members(&a, "team")
			.await
			.iter()
			.map(|m| m.0.as_str())
			.collect::<Vec<_>>(),
		["c", "d"]
	);
	for h in [&a, &b, &c] {
		h.ask(ApiRequest::Shutdown).await;
	}
	for t in [ta, tb, tc] {
		t.await.unwrap().unwrap();
	}
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_listener_opens_on_demand_and_stays_after_a_restart() {
	let (a, b) = (Home::new("a"), Home::new("b"));
	a.config(vec![]).save(&a.paths).unwrap();
	b.config(vec![]).save(&b.paths).unwrap();
	let ta = a.start().await;
	// Without a listener an invite names the way to open one, and changes nothing.
	let r = a
		.ask(ApiRequest::Invite {
			group: "team".into(),
			ttl_s: 60,
			uses: 1,
			no_mdns: false,
		})
		.await;
	assert!(
		matches!(&r, ApiResponse::Error { message } if message.contains("invite --listen")),
		"{r:?}"
	);
	let cfg = Config::load(&a.paths).unwrap();
	assert!(cfg.listen.tcp.is_empty() && cfg.groups.is_empty());
	for bad in ["nonsense", "localhost:7810", "127.0.0.1"] {
		let r = a.ask(ApiRequest::Listen { addr: bad.into() }).await;
		assert!(matches!(r, ApiResponse::Error { .. }), "{bad}: {r:?}");
	}
	assert!(Config::load(&a.paths).unwrap().listen.tcp.is_empty());

	let listen = ApiRequest::Listen {
		addr: "127.0.0.1:0".into(),
	};
	assert!(matches!(a.ask(listen.clone()).await, ApiResponse::Ok));
	let at = listening(&a).await;
	assert!(at.starts_with("127.0.0.1:") && !at.ends_with(":0"), "{at}");
	assert_eq!(Config::load(&a.paths).unwrap().listen.tcp, std::slice::from_ref(&at));
	assert!(matches!(a.ask(listen).await, ApiResponse::Ok), "the one there is stays");
	let ApiResponse::Status(s) = a.ask(ApiRequest::Status).await else {
		panic!()
	};
	assert_eq!(s.listen, std::slice::from_ref(&at));
	assert_eq!(Config::load(&a.paths).unwrap().listen.tcp.len(), 1);

	let (code, mut waiting) = invite(&a, "team").await;
	join(&b.paths, &code, Some(&at), None, None).await.unwrap();
	assert!(matches!(ended(&mut waiting).await, ApiResponse::Joined { name, left: 0 } if name == "b"));
	// A restart binds the same address again.
	assert!(matches!(a.ask(ApiRequest::Shutdown).await, ApiResponse::Ok));
	tokio::time::timeout(WAIT, ta).await.unwrap().unwrap().unwrap();
	let ta = a.start().await;
	assert_eq!(listening(&a).await, at);
	a.ask(ApiRequest::Shutdown).await;
	ta.await.unwrap().unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn start_waits_for_a_held_lock_without_a_listening_daemon() {
	let a = Home::new("a");
	a.config(vec![]).save(&a.paths).unwrap();
	let held = std::fs::OpenOptions::new()
		.create(true)
		.truncate(false)
		.write(true)
		.open(a.paths.lock())
		.unwrap();
	held.try_lock().unwrap();

	let task = tokio::spawn(sc_daemon::run(a.paths.clone(), false));
	tokio::time::sleep(Duration::from_millis(100)).await;
	let gave_up = task.is_finished();
	drop(held);
	assert!(!gave_up, "the start returned while the lock holder was still active");

	until("a to answer after the lock is released", async || {
		let Ok(mut c) = Client::connect(&a.paths, false, Duration::ZERO).await else {
			return false;
		};
		matches!(
			tokio::time::timeout(Duration::from_secs(1), c.request(&ApiRequest::Status)).await,
			Ok(Ok(ApiResponse::Status(_)))
		)
	})
	.await;
	a.ask(ApiRequest::Shutdown).await;
	task.await.unwrap().unwrap();
}

/// The state folder follows an environment variable, the identity key need not: a second daemon on the key would take
/// the first one's links down.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn one_identity_key_runs_one_daemon_whatever_its_state_folder() {
	let (a, other) = (Home::new("a"), Home::new("a"));
	a.config(vec![]).save(&a.paths).unwrap();
	let task = a.start().await;
	let second = Paths {
		config_dir: a.paths.config_dir.clone(),
		..other.paths.clone()
	};
	let error = sc_daemon::run(second.clone(), false).await.unwrap_err().to_string();
	assert!(error.contains("runs on the identity key"), "{error}");
	if cfg!(unix) {
		assert!(error.contains(&*a.paths.state_dir.to_string_lossy()), "{error}");
	}
	a.ask(ApiRequest::Shutdown).await;
	task.await.unwrap().unwrap();
	let moved = Home { paths: second, ..other };
	let task = moved.start().await;
	moved.ask(ApiRequest::Shutdown).await;
	task.await.unwrap().unwrap();
}

/// A folder in the lock file's place: it cannot be opened, as in a read-only config folder.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_daemon_runs_without_the_identity_lock_where_none_can_be_taken() {
	let a = Home::new("a");
	a.config(vec![]).save(&a.paths).unwrap();
	std::fs::create_dir(a.paths.identity_lock()).unwrap();
	let task = a.start().await;
	a.ask(ApiRequest::Shutdown).await;
	task.await.unwrap().unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn start_reports_a_lock_held_without_a_listening_daemon() {
	let a = Home::new("a");
	a.config(vec![]).save(&a.paths).unwrap();
	let held = std::fs::OpenOptions::new()
		.create(true)
		.truncate(false)
		.write(true)
		.open(a.paths.lock())
		.unwrap();
	held.try_lock().unwrap();

	let task = tokio::spawn(sc_daemon::run(a.paths.clone(), false));
	let wait = if cfg!(windows) { 16 } else { 8 };
	let result = tokio::time::timeout(Duration::from_secs(wait), task)
		.await
		.expect("a locked startup ends within its bound")
		.unwrap();
	drop(held);
	let error = result.unwrap_err().to_string();
	assert!(error.contains("daemon lock is held but no daemon answers"), "{error}");
	assert!(error.contains("daemon.log"), "{error}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn start_waits_past_a_dying_daemon_holding_lock_and_silent_socket() {
	let a = Home::new("a");
	a.config(vec![]).save(&a.paths).unwrap();
	let held = std::fs::OpenOptions::new()
		.create(true)
		.truncate(false)
		.write(true)
		.open(a.paths.lock())
		.unwrap();
	held.try_lock().unwrap();
	let mut silent = sc_transport::local::Listener::bind(&a.paths.socket()).unwrap();
	let (stop_tx, mut stop_rx) = tokio::sync::oneshot::channel::<()>();
	let stand_in = tokio::spawn(async move {
		let mut conns = Vec::new();
		loop {
			tokio::select! {
				r = silent.accept() => match r {
					Ok(s) => conns.push(s),
					Err(_) => break,
				},
				_ = &mut stop_rx => break,
			}
		}
		drop(conns);
		drop(silent);
	});

	let task = tokio::spawn(sc_daemon::run(a.paths.clone(), false));
	tokio::time::sleep(Duration::from_millis(700)).await;
	let gave_up = task.is_finished();
	let _ = stop_tx.send(());
	stand_in.await.unwrap();
	drop(held);
	assert!(!gave_up, "the start took a dying daemon for a running one");

	until("a to answer after the dying stand-in lets go", async || {
		Client::probe(&a.paths, Duration::from_secs(1)).await.is_ok()
	})
	.await;
	a.ask(ApiRequest::Shutdown).await;
	task.await.unwrap().unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn start_reports_a_held_lock_with_a_silent_socket() {
	let a = Home::new("a");
	a.config(vec![]).save(&a.paths).unwrap();
	let held = std::fs::OpenOptions::new()
		.create(true)
		.truncate(false)
		.write(true)
		.open(a.paths.lock())
		.unwrap();
	held.try_lock().unwrap();
	let mut silent = sc_transport::local::Listener::bind(&a.paths.socket()).unwrap();
	let (stop_tx, mut stop_rx) = tokio::sync::oneshot::channel::<()>();
	let stand_in = tokio::spawn(async move {
		let mut conns = Vec::new();
		loop {
			tokio::select! {
				r = silent.accept() => match r {
					Ok(s) => conns.push(s),
					Err(_) => break,
				},
				_ = &mut stop_rx => break,
			}
		}
		drop(conns);
		drop(silent);
	});

	let task = tokio::spawn(sc_daemon::run(a.paths.clone(), false));
	let wait = if cfg!(windows) { 16 } else { 8 };
	let result = tokio::time::timeout(Duration::from_secs(wait), task)
		.await
		.expect("a locked startup with a silent socket ends within its bound")
		.unwrap();
	let _ = stop_tx.send(());
	stand_in.await.unwrap();
	drop(held);
	let error = result.unwrap_err().to_string();
	assert!(error.contains("daemon lock is held but no daemon answers"), "{error}");
	assert!(error.contains("daemon.log"), "{error}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_group_counts_the_jobs_its_members_run_here() {
	use Permission::{Jobs, Message};
	let (a, b) = (Home::new("a"), Home::new("b"));
	let mut guest = b.peer(&[Message, Jobs], false);
	guest.group = Some("team".into());
	let mut ca = a.config(vec![guest]);
	// No sandbox, so the test needs no bubblewrap.
	ca.groups = vec![sc_config::GroupConfig {
		name: "team".into(),
		allow: vec![Message, Jobs],
		sandbox: false,
		..Default::default()
	}];
	ca.save(&a.paths).unwrap();
	b.config(vec![a.peer(&[Message], true)]).save(&b.paths).unwrap();
	let (ta, tb) = (a.start().await, b.start().await);
	sees(&b, "a", |i| i.accepts_jobs_from.iter().any(|x| x == "b")).await;
	let running = async || {
		groups(&a)
			.await
			.into_iter()
			.find(|g| g.name == "team")
			.map(|g| g.running_jobs)
	};
	assert_eq!(running().await, Some(0));
	let ws = b.path("ws");
	std::fs::create_dir_all(&ws).unwrap();
	let mut c = Client::connect(&b.paths, false, Duration::ZERO).await.unwrap();
	c.start(&ApiRequest::Run(RunRequest {
		root: ws.display().to_string(),
		cwd: ws.display().to_string(),
		shell: Some("sleep 30".into()),
		on: Some("a".into()),
		no_inputs: true,
		..Default::default()
	}))
	.await
	.unwrap();
	let job = loop {
		match tokio::time::timeout(WAIT, c.next()).await.unwrap().unwrap() {
			Some(ApiResponse::Job(JobEvent::Placed { job, .. })) => break job,
			Some(ApiResponse::Job(_)) => {}
			other => panic!("{other:?}"),
		}
	};
	until("a to count b's job", async || running().await == Some(1)).await;
	assert!(matches!(b.ask(ApiRequest::Cancel { job }).await, ApiResponse::Ok));
	until("the job to end", async || running().await == Some(0)).await;
	for h in [&a, &b] {
		h.ask(ApiRequest::Shutdown).await;
	}
	for t in [ta, tb] {
		t.await.unwrap().unwrap();
	}
}

/// What a job printed, and its exit code (`None` when it never ran).
fn ran(events: &[ApiResponse]) -> (String, Option<i32>) {
	let mut out = String::new();
	let mut code = None;
	for e in events {
		match e {
			ApiResponse::Job(JobEvent::Output { data_b64, .. }) => {
				let b = base64::engine::general_purpose::STANDARD.decode(data_b64).unwrap();
				out.push_str(&String::from_utf8_lossy(&b));
			}
			ApiResponse::Job(JobEvent::Exited { code: c, .. }) => code = *c,
			_ => {}
		}
	}
	(out, code)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_group_peers_jobs_run_sandboxed_whatever_it_asks() {
	guests_jobs_run_sandboxed(true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_peer_marked_sandbox_has_its_jobs_run_sandboxed() {
	guests_jobs_run_sandboxed(false).await;
}

/// b's jobs on a run sandboxed, because b is in a group (`in_group`) or its own peer entry says `sandbox = true`.
async fn guests_jobs_run_sandboxed(in_group: bool) {
	use Permission::{Jobs, Message};
	let sandbox = sc_config::SandboxConfig {
		backend: sc_config::SandboxBackend::Bwrap,
		..Default::default()
	};
	let caps = sc_caps::sandbox_caps(sandbox, std::env::var("PATH").unwrap_or_default()).await;
	if !caps.iter().any(|c| c.id == "sandbox/bwrap") {
		return eprintln!("skipped: bubblewrap does not work here");
	}
	// Outside /tmp: the sandbox's own /tmp would hide a marker there for the wrong reason.
	let outside = tempfile::tempdir_in(std::env::current_exe().unwrap().parent().unwrap()).unwrap();
	let marker = outside.path().join("marker.txt");
	std::fs::write(&marker, "outside the workspace").unwrap();
	let (a, b) = (Home::new("a"), Home::new("b"));
	let mut guest = b.peer(&[Message, Jobs], false);
	if in_group {
		guest.group = Some("team".into());
	} else {
		guest.sandbox = true;
	}
	let mut ca = a.config(vec![guest]);
	if in_group {
		ca.groups = vec![sc_config::GroupConfig {
			name: "team".into(),
			allow: vec![Message, Jobs],
			..Default::default()
		}];
	}
	ca.save(&a.paths).unwrap();
	b.config(vec![a.peer(&[Message], true)]).save(&b.paths).unwrap();
	let (ta, tb) = (a.start().await, b.start().await);
	sees(&b, "a", |i| i.accepts_jobs_from.iter().any(|x| x == "b")).await;
	let job = |h: &Home| {
		let ws = h.path("ws");
		std::fs::create_dir_all(&ws).unwrap();
		ApiRequest::Run(RunRequest {
			root: ws.display().to_string(),
			cwd: ws.display().to_string(),
			shell: Some(format!("cat '{}'", marker.display())),
			on: Some("a".into()),
			no_inputs: true,
			..Default::default()
		})
	};
	// a's own job runs as usual and reads the marker; b's, which did not ask for a sandbox, cannot.
	let (out, code) = ran(&a.stream(job(&a)).await);
	assert_eq!((out.as_str(), code), ("outside the workspace", Some(0)));
	let events = b.stream(job(&b)).await;
	let (out, code) = ran(&events);
	assert!(code.is_some_and(|c| c != 0), "it ran, and failed: {events:?}");
	assert!(!out.contains("outside the workspace"), "{out}");
	for h in [&a, &b] {
		h.ask(ApiRequest::Shutdown).await;
	}
	for t in [ta, tb] {
		t.await.unwrap().unwrap();
	}
}

/// A peer entry of `h` in group `team`, with the rights a parsed config would narrow it to.
fn member(h: &Home, allow: &[Permission]) -> PeerConfig {
	PeerConfig {
		group: Some("team".into()),
		..h.peer(allow, false)
	}
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_group_target_reaches_every_member_and_nobody_else() {
	use Permission::{Introduce, Message};
	let (a, b, c, d, x) = (
		Home::new("a"),
		Home::new("b"),
		Home::new("c"),
		Home::new("d"),
		Home::new("x"),
	);
	let mut ca = a.config(vec![
		member(&b, &[Message, Introduce]),
		member(&c, &[Message, Introduce]),
		d.peer(&[Message], false),
	]);
	ca.groups = ["team", "empty"]
		.map(|name| sc_config::GroupConfig {
			name: name.into(),
			sandbox: false,
			..Default::default()
		})
		.to_vec();
	ca.save(&a.paths).unwrap();
	// x is b's own peer: a knows it only as a member b introduced.
	b.config(vec![a.peer(&[Message], true), x.peer(&[Message], false)])
		.save(&b.paths)
		.unwrap();
	for h in [&c, &d] {
		h.config(vec![a.peer(&[Message], true)]).save(&h.paths).unwrap();
	}
	// b introduces a to x too, or x would not take a's messages.
	x.config(vec![b.peer(&[Message, Introduce], true)])
		.save(&x.paths)
		.unwrap();
	let (ta, tb) = (a.start().await, b.start().await);
	let (tc, td, tx) = (c.start().await, d.start().await, x.start().await);
	for h in [&b, &c, &d, &x] {
		let r = h
			.ask(ApiRequest::Register {
				session: session(h.name, "s-1"),
				activity: None,
				pane: None,
				hint: None,
				person: false,
				notes: false,
				reason: None,
				model: None,
				background: 0,
				worked: false,
			})
			.await;
		assert!(matches!(r, ApiResponse::Ok), "{r:?}");
	}
	for n in ["b", "c", "d", "x"] {
		sees(&a, n, |i| !i.sessions.is_empty()).await;
	}
	until("a to take x as a member of team", async || {
		nodes(&a)
			.await
			.iter()
			.any(|n| n.info.name == "x" && n.group.as_deref() == Some("team"))
	})
	.await;

	// F12: team does not share sessions, so its members never see which session sent a chat.
	let to_group = |group: &str, target: ChatTarget| ApiRequest::Send {
		target,
		text: "hello team".into(),
		from_session: Some(addr("a", "s-a")),
		reply_to: None,
		attachments: vec![],
		group: Some(group.into()),
	};
	let r = a.ask(to_group("team", ChatTarget::default())).await;
	let ApiResponse::Sent { id } = r else { panic!("{r:?}") };
	let mut ids = Vec::new();
	for h in [&b, &c, &x] {
		let got = h
			.ask(ApiRequest::Inbox {
				session: Some(addr(h.name, "s-1")),
				ack: true,
				wait_s: Some(20),
			})
			.await;
		let ApiResponse::Messages { messages } = got else {
			panic!("{got:?}")
		};
		assert_eq!(messages.len(), 1, "{}: {messages:?}", h.name);
		assert_eq!(
			(messages[0].from_node.as_str(), messages[0].text.as_str()),
			("a", "hello team")
		);
		assert_eq!(messages[0].from_session, None, "{}", h.name);
		ids.push(messages[0].id);
	}
	assert!(ids.contains(&id), "the answer is one of the ids");
	ids.dedup();
	assert_eq!(ids.len(), 3, "each member its own message: {ids:?}");
	let got = d
		.ask(ApiRequest::Inbox {
			session: Some(addr("d", "s-1")),
			ack: false,
			wait_s: Some(1),
		})
		.await;
	assert!(
		matches!(&got, ApiResponse::Messages { messages } if messages.is_empty()),
		"{got:?}"
	);

	let refused = |r: ApiResponse, want: &str| {
		assert!(
			matches!(&r, ApiResponse::Error { message } if message.contains(want)),
			"{want}: {r:?}"
		);
	};
	refused(a.ask(to_group("nope", ChatTarget::default())).await, "no group nope");
	refused(a.ask(to_group("empty", ChatTarget::default())).await, "no members");
	let at_b = ChatTarget {
		node: Some("b".into()),
		..Default::default()
	};
	refused(a.ask(to_group("team", at_b)).await, "names no node or session");
	let mut long = to_group("team", ChatTarget::default());
	if let ApiRequest::Send { text, .. } = &mut long {
		*text = "x".repeat(65 * 1024);
	}
	refused(a.ask(long).await, "limits.chat_text_kb");

	until("a to list only the members' sessions", async || {
		let ApiResponse::Sessions { sessions } = a
			.ask(ApiRequest::Sessions {
				all: false,
				group: Some("team".into()),
			})
			.await
		else {
			return false;
		};
		let mut on: Vec<&str> = sessions.iter().map(|s| s.node.as_str()).collect();
		// A node may list several sessions: compare the nodes only.
		on.sort_unstable();
		on.dedup();
		on == ["b", "c", "x"]
	})
	.await;
	refused(
		a.ask(ApiRequest::Sessions {
			all: true,
			group: Some("nope".into()),
		})
		.await,
		"no group nope",
	);
	let r = a
		.ask(ApiRequest::Caps {
			needs: vec![],
			group: Some("team".into()),
			cpus: None,
			gpus: None,
		})
		.await;
	let ApiResponse::Placement { candidates } = r else {
		panic!("{r:?}")
	};
	for n in ["a", "d"] {
		let c = candidates.iter().find(|c| c.node == n).unwrap();
		assert!(
			!c.eligible && c.notes.iter().any(|x| x == "not in group team (--group)"),
			"{c:?}"
		);
	}
	let outside = RunRequest {
		shell: Some("true".into()),
		on: Some("d".into()),
		group: Some("team".into()),
		..Default::default()
	};
	let dry = RunRequest {
		dry_run: true,
		..outside.clone()
	};
	refused(a.ask(ApiRequest::Run(dry)).await, "d is not in group team");
	let events = a.stream(ApiRequest::Run(outside)).await;
	assert!(
		matches!(&events[..], [ApiResponse::Error { message }] if message.contains("d is not in group team")),
		"{events:?}"
	);

	// A broadcast: a's own peer d sees the sending session, the members do not.
	let r = a
		.ask(ApiRequest::Send {
			target: ChatTarget::default(),
			text: "hello all".into(),
			from_session: Some(addr("a", "s-a")),
			reply_to: None,
			attachments: vec![],
			group: None,
		})
		.await;
	assert!(matches!(r, ApiResponse::Sent { .. }), "{r:?}");
	for (h, want) in [(&d, Some(addr("a", "s-a"))), (&b, None), (&c, None)] {
		let got = h
			.ask(ApiRequest::Inbox {
				session: Some(addr(h.name, "s-1")),
				ack: true,
				wait_s: Some(20),
			})
			.await;
		let ApiResponse::Messages { messages } = got else {
			panic!("{got:?}")
		};
		let m = messages.iter().find(|m| m.text == "hello all").unwrap();
		assert_eq!(m.from_session, want, "{}", h.name);
	}

	for h in [&a, &b, &c, &d, &x] {
		h.ask(ApiRequest::Shutdown).await;
	}
	for t in [ta, tb, tc, td, tx] {
		t.await.unwrap().unwrap();
	}
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_group_peer_is_held_to_its_groups_limits_and_a_plain_peer_is_not() {
	use Permission::{Jobs, Message};
	let (a, b, c) = (Home::new("a"), Home::new("b"), Home::new("c"));
	let mut ca = a.config(vec![member(&b, &[Message, Jobs]), c.peer(&[Message, Jobs], false)]);
	ca.groups = vec![sc_config::GroupConfig {
		name: "team".into(),
		allow: vec![Message, Jobs],
		sandbox: false,
		max_runtime_s: 1,
		files_max_mb: 1,
		..Default::default()
	}];
	// Room for others' stashes, so only the missing `store` stops the member's kept results.
	ca.stash.max_gb = 1;
	ca.save(&a.paths).unwrap();
	for h in [&b, &c] {
		h.config(vec![a.peer(&[Message], true)]).save(&h.paths).unwrap();
	}
	let ta = a.start().await;
	let (tb, tc) = (b.start().await, c.start().await);
	for h in [&b, &c] {
		sees(h, "a", |i| i.accepts_jobs_from.iter().any(|x| x == h.name)).await;
	}
	let job = |h: &Home| {
		let ws = h.path("ws");
		std::fs::create_dir_all(&ws).unwrap();
		ApiRequest::Run(RunRequest {
			root: ws.display().to_string(),
			cwd: ws.display().to_string(),
			shell: Some("sleep 2".into()),
			on: Some("a".into()),
			no_inputs: true,
			..Default::default()
		})
	};
	let events = b.stream(job(&b)).await;
	assert!(format!("{events:?}").contains("timed out after 1 s"), "{events:?}");
	let events = c.stream(job(&c)).await;
	assert_eq!(ran(&events).1, Some(0), "{events:?}");

	let send = |h: &Home| {
		let big = h.path("big.bin");
		std::fs::write(&big, vec![7u8; 2 << 20]).unwrap();
		ApiRequest::Send {
			target: ChatTarget::parse("@a", &[]),
			text: "the file".into(),
			from_session: None,
			reply_to: None,
			attachments: vec![big.display().to_string()],
			group: None,
		}
	};
	let r = b.ask(send(&b)).await;
	assert!(
		matches!(&r, ApiResponse::Error { message } if message.contains("group team") && message.contains("files_max_mb")),
		"{r:?}"
	);
	let r = c.ask(send(&c)).await;
	assert!(matches!(r, ApiResponse::Sent { .. }), "{r:?}");

	// R2. Kept results are a stash: a member without `store` keeps none here; a plain peer still can.
	let keep = |h: &Home| {
		let ApiRequest::Run(mut r) = job(h) else { unreachable!() };
		(r.keep_remote, r.shell) = (true, Some("echo x > out.txt".into()));
		ApiRequest::Run(r)
	};
	let events = b.stream(keep(&b)).await;
	assert!(format!("{events:?}").contains("may not keep results"), "{events:?}");
	let events = c.stream(keep(&c)).await;
	assert!(format!("{events:?}").contains("Kept"), "{events:?}");

	// The limits come from the live config: a reload lifts them for the next job.
	let mut ca = Config::load(&a.paths).unwrap();
	ca.groups[0].max_runtime_s = 0;
	ca.save(&a.paths).unwrap();
	assert!(matches!(a.ask(ApiRequest::Reload).await, ApiResponse::Ok));
	let events = b.stream(job(&b)).await;
	assert_eq!(ran(&events).1, Some(0), "{events:?}");

	for h in [&a, &b, &c] {
		h.ask(ApiRequest::Shutdown).await;
	}
	for t in [ta, tb, tc] {
		t.await.unwrap().unwrap();
	}
}

/// What moves with load (`Load`, `Slots` and the measured room in it) rides on heartbeats: a node whose room changes
/// every second never floods a new `NodeInfo`, even though the daemon rebuilds one with the new values.
#[tokio::test(flavor = "multi_thread")]
async fn a_changing_room_never_makes_a_new_node_info() {
	use sc_proto::{Load, Slots};
	let (a, d) = (Home::new("a"), Home::new("d"));
	a.config(vec![d.peer(&[Permission::Message], false)])
		.save(&a.paths)
		.unwrap();
	let ta = a.start().await;
	let info = |room: u32| NodeInfo {
		os: "linux".into(),
		load: Load {
			cpus: 16,
			load1: room as f32,
			..Default::default()
		},
		slots: Slots {
			max: 16,
			auto: true,
			room,
			..Default::default()
		},
		..Default::default()
	};
	let beat = |room: u32| Heartbeat {
		load: info(room).load,
		slots: info(room).slots,
		..Default::default()
	};
	let (info_tx, info_rx) = watch::channel(info(0));
	let (hb_tx, hb_rx) = watch::channel(beat(0));
	let id = Arc::new(sc_config::load_or_create_identity(&d.paths, "d").unwrap());
	let store = Arc::new(sc_store::Store::open(&d.paths).unwrap());
	let dc = d.config(vec![a.peer(&[Permission::Message], false)]);
	let (dm, _drx) = Mesh::start(Arc::new(dc), d.paths.clone(), id, store, info_rx, hb_rx);
	until("d signed its initial NodeInfo", async || dm.nodes()[0].info.seq > 0).await;
	let pre = dm.nodes()[0].info.seq;
	let conn = sc_transport::dial(&DialSpec::Unix(a.paths.link_socket().display().to_string()), &[])
		.await
		.unwrap();
	dm.attach_dialed(conn, "a".into());
	// Link-up sends d's Beat (links = ["a"]) right after its pre-link NodeInfo; wait for links_changed to sign the post-link one.
	until("d signed its post-link NodeInfo", async || dm.nodes()[0].info.seq > pre).await;
	let first = dm.nodes()[0].info.seq;
	// d's NodeInfo as a holds it: (seq, room).
	let seen = async || match a.ask(ApiRequest::Nodes).await {
		ApiResponse::Nodes { nodes } => nodes
			.iter()
			.find(|n| n.info.name == "d" && n.info.os == "linux" && n.info.links == ["a"])
			.map(|n| (n.info.seq, n.info.slots.room)),
		_ => None,
	};
	until("a to see d's post-link NodeInfo", async || {
		seen().await.is_some_and(|(seq, _)| seq == first)
	})
	.await;
	for room in 1..=3 {
		info_tx.send_replace(info(room));
		hb_tx.send_replace(beat(room));
		until(&format!("a to hear room {room}"), async || {
			seen().await.is_some_and(|(_, r)| r == room)
		})
		.await;
	}
	assert_eq!(seen().await.unwrap().0, first, "a new NodeInfo for a load change");
	dm.shutdown().await;
	assert!(matches!(a.ask(ApiRequest::Shutdown).await, ApiResponse::Ok));
	tokio::time::timeout(WAIT, ta).await.unwrap().unwrap().unwrap();
}

/// Of a hook and a wake waiter reading the same message, only the one that marks it read shows it (DESIGN.md, Agents,
/// Wake): `Ack` answers what it marked.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_message_read_by_a_hook_is_not_acked_again_by_a_waiter() {
	let a = Home::new("a");
	a.config(vec![]).save(&a.paths).unwrap();
	let _t = a.start().await;
	a.ask(ApiRequest::Send {
		target: ChatTarget::parse("tester:s-1@a", &["tester"]),
		text: "once".into(),
		from_session: None,
		reply_to: None,
		attachments: vec![],
		group: None,
	})
	.await;
	let peek = |ack| ApiRequest::Inbox {
		session: Some(addr("a", "s-1")),
		ack,
		wait_s: Some(10),
	};
	let ApiResponse::Messages { messages } = a.ask(peek(false)).await else {
		panic!()
	};
	let ids: Vec<_> = messages.iter().map(|m| m.id).collect();
	assert_eq!(ids.len(), 1);
	// The hook shows it first.
	let ApiResponse::Messages { messages } = a.ask(peek(true)).await else {
		panic!()
	};
	assert_eq!(messages.len(), 1);
	// The waiter, which peeked before, marks nothing, so it does not wake the session with it.
	let ack = ApiRequest::Ack {
		session: addr("a", "s-1"),
		ids,
	};
	assert!(matches!(a.ask(ack).await, ApiResponse::Messages { messages } if messages.is_empty()));
	let _ = a.ask(ApiRequest::Shutdown).await;
}

/// The files of `h`'s job records (DESIGN.md, Jobs, Restarts).
fn records(h: &Home) -> Vec<String> {
	std::fs::read_dir(h.paths.state_dir.join("running"))
		.map(|d| {
			d.flatten()
				.map(|e| e.file_name().to_string_lossy().into_owned())
				.collect()
		})
		.unwrap_or_default()
}

/// Read `c`'s job stream until `f` says enough; returns the job's id once placed.
async fn read_until(c: &mut Client, job: &mut Option<JobId>, mut f: impl FnMut(&JobEvent) -> bool) {
	loop {
		match tokio::time::timeout(WAIT, c.next()).await.unwrap().unwrap() {
			Some(ApiResponse::Job(e)) => {
				if let JobEvent::Placed { job: j, .. } = &e {
					*job = Some(*j);
				}
				if f(&e) {
					return;
				}
			}
			other => panic!("{other:?}"),
		}
	}
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_restart_keeps_the_jobs_this_node_asked_for_and_a_stop_does_not() {
	use Permission::{Jobs, Message};
	let (a, b) = (Home::new("a"), Home::new("b"));
	let (mut ca, mut cb) = (
		a.config(vec![b.peer(&[Message, Jobs], false)]),
		b.config(vec![a.peer(&[Message], true)]),
	);
	(ca.jobs.resume, cb.jobs.resume) = (true, true);
	ca.save(&a.paths).unwrap();
	cb.save(&b.paths).unwrap();
	let (ta, tb) = (a.start().await, b.start().await);
	sees(&b, "a", |i| {
		i.accepts_jobs_from.iter().any(|x| x == "b") && i.job_resume
	})
	.await;
	let ws = b.path("ws");
	std::fs::create_dir_all(&ws).unwrap();
	let run = |shell: &str| {
		ApiRequest::Run(RunRequest {
			root: ws.display().to_string(),
			cwd: ws.display().to_string(),
			shell: Some(shell.into()),
			on: Some("a".into()),
			no_inputs: true,
			outputs: vec!["out.txt".into()],
			..Default::default()
		})
	};
	// The job goes on only once the restart is over, so b never acknowledges its second line.
	let gate = b.path("go");
	let shell = format!(
		"echo one; while [ ! -e '{}' ]; do sleep 0.1; done; echo two; echo done > out.txt; exit 4",
		gate.display()
	);
	let mut c = Client::connect(&b.paths, false, Duration::ZERO).await.unwrap();
	c.start(&run(&shell)).await.unwrap();
	let mut job = None;
	read_until(&mut c, &mut job, |e| matches!(e, JobEvent::Output { .. })).await;
	let job = job.unwrap();
	let got = b.paths.state_dir.join("running").join(format!("{job}.got"));
	until("b to acknowledge the first line", async || {
		std::fs::read_to_string(&got).is_ok_and(|s| s.trim() != "0")
	})
	.await;

	let ApiResponse::JobList { jobs } = b.ask(ApiRequest::Restart).await else {
		panic!("Restart answers the jobs it cancels")
	};
	assert!(jobs.iter().all(|j| j.job != job.to_string()), "{jobs:?}");
	tb.await.unwrap().unwrap();
	let r = tokio::time::timeout(WAIT, c.next()).await.unwrap();
	assert!(r.is_err(), "the client sees the daemon go: {r:?}");
	assert_eq!(records(&b).len(), 2, "the record and what it acknowledged");

	let tb = b.start().await;
	let ApiResponse::JobList { jobs } = b.ask(ApiRequest::Jobs).await else {
		panic!()
	};
	assert!(
		jobs.iter().any(|j| j.job == job.to_string() && j.state == "resuming"),
		"{jobs:?}"
	);
	std::fs::write(&gate, "").unwrap();
	let mut first = Client::connect(&b.paths, false, Duration::ZERO).await.unwrap();
	first.start(&ApiRequest::Attach { job }).await.unwrap();
	let mut events = Vec::new();
	while let Some(r) = tokio::time::timeout(WAIT, first.next()).await.unwrap().unwrap() {
		let note = matches!(r, ApiResponse::Note { .. });
		events.push(r);
		if note {
			break;
		}
	}
	assert!(
		matches!(events.first(), Some(ApiResponse::Note { message, .. }) if message.contains("taken up again")),
		"a client hears at once that the job is back: {events:?}"
	);
	// A second client gets an error at once and changes nothing: the first still gets the whole job.
	let second = b.stream(ApiRequest::Attach { job }).await;
	assert!(
		matches!(second.as_slice(), [ApiResponse::Error { message }] if message.contains("has a client already")),
		"{second:?}"
	);
	while let Some(r) = tokio::time::timeout(WAIT, first.next()).await.unwrap().unwrap() {
		events.push(r);
	}
	assert_eq!(
		ran(&events),
		("two\n".into(), Some(4)),
		"only what b had not acknowledged: {events:?}"
	);
	assert_eq!(std::fs::read_to_string(ws.join("out.txt")).unwrap(), "done\n");
	until("the record to go once the client has the end", async || {
		records(&b).is_empty()
	})
	.await;
	let late = b.stream(ApiRequest::Attach { job }).await;
	assert!(format!("{late:?}").contains("waits for a client"), "{late:?}");

	// A stop cancels: no record stays, and the executor ends the job.
	let mut c = Client::connect(&b.paths, false, Duration::ZERO).await.unwrap();
	c.start(&run("echo one; sleep 30")).await.unwrap();
	let mut job = None;
	read_until(&mut c, &mut job, |e| matches!(e, JobEvent::Output { .. })).await;
	assert_eq!(records(&b).len(), 2);
	b.ask(ApiRequest::Shutdown).await;
	tb.await.unwrap().unwrap();
	assert!(records(&b).is_empty(), "{:?}", records(&b));
	until("a to end the job", async || {
		matches!(a.ask(ApiRequest::Jobs).await, ApiResponse::JobList { jobs } if jobs.iter().all(|j| j.state != "running"))
	})
	.await;
	a.ask(ApiRequest::Shutdown).await;
	ta.await.unwrap().unwrap();
}

/// A config reload switches `jobs.admit`, each mode with its own job ceiling; the heartbeat shows it.
#[tokio::test(flavor = "multi_thread")]
async fn a_reload_switches_admission_both_ways() {
	let a = Home::new("a");
	a.config(vec![]).save(&a.paths).unwrap();
	let ta = a.start().await;
	let own = async |a: &Home| nodes(a).await.remove(0).info.slots;
	let set = async |admit| {
		let mut c = Config::load(&a.paths).unwrap();
		c.jobs.admit = admit;
		c.save(&a.paths).unwrap();
		assert!(matches!(a.ask(ApiRequest::Reload).await, ApiResponse::Ok));
	};
	until("slots mode first", async || {
		let s = own(&a).await;
		!s.auto && s.max == 2
	})
	.await;
	set(sc_config::Admit::Load).await;
	until("load mode after a reload", async || own(&a).await.auto).await;
	set(sc_config::Admit::Slots).await;
	until("slots mode again, with its own ceiling", async || {
		let s = own(&a).await;
		!s.auto && s.max == 2
	})
	.await;
	a.ask(ApiRequest::Shutdown).await;
	ta.await.unwrap().unwrap();
}

/// A node's GPUs reach its peers' placement, their jobs see only the devices they asked for, and a draining node is
/// left out at once, by its own asks too, until it ends the drain.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn gpus_are_handed_out_and_a_draining_node_is_left_out() {
	use Permission::{Jobs, Message};
	use std::os::unix::fs::PermissionsExt;
	let (a, b) = (Home::new("a"), Home::new("b"));
	// Three devices of two models, and one that fails, as its exit says too.
	let bin = a.path("bin");
	std::fs::create_dir_all(&bin).unwrap();
	let smi = "#!/bin/sh\ncat <<'EOF'\n\
		NVIDIA Big 1, 9000, 0, 0, 1.0, GPU-big0\n\
		NVIDIA Small 2, 4000, 0, 0, 1.0, GPU-small\n\
		NVIDIA Big 1, 9000, 0, 0, 1.0, GPU-big1\n\
		NVIDIA Big 1, [Unknown Error], [Unknown Error], [Unknown Error], 1.0, [Unknown Error]\n\
		EOF\nexit 15\n";
	std::fs::write(bin.join("nvidia-smi"), smi).unwrap();
	std::fs::set_permissions(bin.join("nvidia-smi"), std::fs::Permissions::from_mode(0o755)).unwrap();
	let mut ca = a.config(vec![b.peer(&[Message, Jobs], false)]);
	ca.env.path = format!("{}:{}", bin.display(), ca.env.path);
	ca.save(&a.paths).unwrap();
	b.config(vec![a.peer(&[Message], true)]).save(&b.paths).unwrap();
	let (ta, tb) = (a.start().await, b.start().await);
	sees(&b, "a", |i| {
		i.accepts_jobs_from.iter().any(|x| x == "b") && i.slots.gpus_free.is_some_and(|n| n >= 3)
	})
	.await;
	let caps = async |h: &Home, gpus| {
		let r = h
			.ask(ApiRequest::Caps {
				needs: vec![],
				group: None,
				cpus: None,
				gpus,
			})
			.await;
		let ApiResponse::Placement { candidates } = r else {
			panic!("{r:?}")
		};
		let c = candidates.into_iter().find(|c| c.node == "a").unwrap();
		(c.eligible, c.notes.join("; "))
	};
	assert!(caps(&b, Some(2)).await.0);
	let (fits, why) = caps(&b, Some(3)).await;
	assert!(
		!fits && why.contains("asks 3 GPUs of one model, there are 2"),
		"the failed card does not count: {why}"
	);
	let job = || {
		ApiRequest::Run(RunRequest {
			root: b.path("").display().to_string(),
			cwd: b.path("").display().to_string(),
			shell: Some("echo $CUDA_VISIBLE_DEVICES".into()),
			on: Some("a".into()),
			gpus: Some(2),
			no_inputs: true,
			..Default::default()
		})
	};
	assert_eq!(ran(&b.stream(job()).await), ("GPU-big0,GPU-big1\n".into(), Some(0)));

	assert!(matches!(a.ask(ApiRequest::Drain { on: true }).await, ApiResponse::Ok));
	sees(&b, "a", |i| i.slots.draining).await;
	for h in [&a, &b] {
		let (fits, why) = caps(h, None).await;
		assert!(
			!fits && why.contains("takes no new jobs (draining)"),
			"{}: {why}",
			h.name
		);
	}
	let ApiResponse::Status(s) = a.ask(ApiRequest::Status).await else {
		panic!()
	};
	assert!(s.draining);
	let events = b.stream(job()).await;
	assert!(
		format!("{events:?}").contains("draining") && ran(&events).1.is_none(),
		"{events:?}"
	);
	assert!(matches!(a.ask(ApiRequest::Drain { on: false }).await, ApiResponse::Ok));
	sees(&b, "a", |i| !i.slots.draining).await;
	assert!(caps(&b, None).await.0);
	for h in [&a, &b] {
		h.ask(ApiRequest::Shutdown).await;
	}
	for t in [ta, tb] {
		t.await.unwrap().unwrap();
	}
}
