//! The CLI and the MCP server against a fake daemon: a local socket (a named pipe on Windows) answering canned
//! `ApiResponse` lines, so these tests need neither the real daemon nor a mesh.

#![allow(clippy::unwrap_used, missing_docs)]

use base64::Engine;
use sc_proto::api::{ApiRequest, ApiResponse, Attachment, InboxItem, JobEvent, TrafficEvent};
use sc_proto::{ChatTarget, MsgId, Presence, SessionAddr, Stream};
use serde_json::{Value, json};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};
use std::sync::{Arc, Mutex};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

/// A node home (`SHARED_COMPUTE_HOME`) with a config naming the node `alpha`.
fn home(extra_config: &str) -> tempfile::TempDir {
	// Unix socket paths are limited to about 108 bytes.
	let tmp = std::env::temp_dir();
	let base = if cfg!(unix) && tmp.as_os_str().len() > 60 {
		PathBuf::from("/tmp")
	} else {
		tmp
	};
	let d = tempfile::Builder::new().prefix("sc").tempdir_in(base).unwrap();
	std::fs::create_dir_all(d.path().join("config")).unwrap();
	std::fs::create_dir_all(d.path().join("state")).unwrap();
	std::fs::write(
		d.path().join("config/config.toml"),
		format!("name = \"alpha\"\n{extra_config}"),
	)
	.unwrap();
	d
}

struct Fake {
	home: tempfile::TempDir,
	seen: Arc<Mutex<Vec<ApiRequest>>>,
}

impl Fake {
	fn path(&self) -> &Path {
		self.home.path()
	}

	fn seen(&self) -> Vec<ApiRequest> {
		self.seen.lock().unwrap().clone()
	}
}

/// A daemon that answers every request line with `handler`'s responses, recording the requests.
fn fake(extra_config: &str, handler: impl Fn(&ApiRequest) -> Vec<ApiResponse> + Send + Sync + 'static) -> Fake {
	let home = home(extra_config);
	let sock = home.path().join("state/daemon.sock");
	let seen = Arc::new(Mutex::new(Vec::new()));
	let (log, handler) = (seen.clone(), Arc::new(handler));
	let (ready, bound) = std::sync::mpsc::channel();
	std::thread::spawn(move || {
		let rt = tokio::runtime::Builder::new_current_thread()
			.enable_all()
			.build()
			.unwrap();
		rt.block_on(async move {
			let mut l = sc_transport::local::Listener::bind(&sock).unwrap();
			ready.send(()).unwrap();
			while let Ok(s) = l.accept().await {
				let (log, handler) = (log.clone(), handler.clone());
				tokio::spawn(async move {
					let (r, mut w) = sc_transport::local::split(s);
					let mut lines = BufReader::new(r).lines();
					while let Ok(Some(line)) = lines.next_line().await {
						let req: ApiRequest = serde_json::from_str(&line).unwrap();
						let answers = handler(&req);
						log.lock().unwrap().push(req);
						for a in answers {
							let mut out = serde_json::to_vec(&a).unwrap();
							out.push(b'\n');
							if w.write_all(&out).await.is_err() {
								return;
							}
						}
					}
				});
			}
		});
	});
	bound.recv().unwrap();
	Fake { home, seen }
}

fn sc(home: &Path, args: &[&str], stdin: &str, env: &[(&str, &str)]) -> Output {
	let mut cmd = Command::new(env!("CARGO_BIN_EXE_shared-compute"));
	cmd.args(args)
		.env("SHARED_COMPUTE_HOME", home)
		.env("SHARED_COMPUTE_NO_AUTOSTART", "1")
		.env("HOME", home)
		.env("USERPROFILE", home)
		.env("GIT_CEILING_DIRECTORIES", home.parent().unwrap())
		.env_remove("SSH_CONNECTION")
		.env_remove("SSH_CLIENT")
		.current_dir(home)
		.stdin(Stdio::piped())
		.stdout(Stdio::piped())
		.stderr(Stdio::piped());
	for (k, v) in env {
		cmd.env(k, v);
	}
	let mut child = cmd.spawn().unwrap();
	child.stdin.take().unwrap().write_all(stdin.as_bytes()).unwrap();
	child.wait_with_output().unwrap()
}

fn text(b: &[u8]) -> String {
	String::from_utf8_lossy(b).into_owned()
}

fn id(n: u8) -> MsgId {
	MsgId([n; 16])
}

fn message(text: &str) -> InboxItem {
	InboxItem {
		id: id(7),
		from_node: "beta".into(),
		from_session: Some(SessionAddr {
			node: "beta".into(),
			agent: "codex".into(),
			id: "c0ffee00aa".into(),
		}),
		text: text.into(),
		ts_ms: 1,
		reply_to: None,
		read: false,
		attachments: vec![Attachment {
			name: "log.txt".into(),
			path: "/r/log.txt".into(),
			size: 10,
			error: None,
		}],
	}
}

fn output(stream: Stream, s: &str) -> ApiResponse {
	ApiResponse::Job(JobEvent::Output {
		stream,
		data_b64: base64::engine::general_purpose::STANDARD.encode(s),
	})
}

#[test]
fn send_plain_reply_and_attachments() {
	let f = fake("", |req| match req {
		ApiRequest::Send { .. } => vec![ApiResponse::Sent { id: id(1) }],
		ApiRequest::Traffic { .. } => vec![ApiResponse::Traffic {
			events: vec![TrafficEvent {
				id: id(7),
				ts_ms: 1,
				direction: "in".into(),
				from_node: "beta".into(),
				from_session: Some(SessionAddr {
					node: "beta".into(),
					agent: "codex".into(),
					id: "c0ffee00aa".into(),
				}),
				target: ChatTarget::default(),
				delivered: vec![],
				read: vec![],
				preview: "hi".into(),
				reply_to: None,
			}],
		}],
		_ => vec![ApiResponse::Error {
			message: "unexpected".into(),
		}],
	});
	let o = sc(f.path(), &["send", "claude:abc@beta", "hello", "world"], "", &[]);
	assert!(o.status.success(), "{}", text(&o.stderr));
	assert_eq!(text(&o.stdout).trim(), id(1).to_string());

	let file = f.path().join("notes.txt");
	std::fs::write(&file, "x").unwrap();
	let o = sc(
		f.path(),
		&["send", "--reply", "0707", "thanks", "--attach", "notes.txt"],
		"",
		&[],
	);
	assert!(o.status.success(), "{}", text(&o.stderr));

	let sends: Vec<_> = f
		.seen()
		.into_iter()
		.filter_map(|r| match r {
			ApiRequest::Send {
				target,
				text,
				reply_to,
				attachments,
				..
			} => Some((target, text, reply_to, attachments)),
			_ => None,
		})
		.collect();
	assert_eq!(sends.len(), 2);
	let want = ChatTarget {
		node: Some("beta".into()),
		agent: Some("claude".into()),
		session: Some("abc".into()),
	};
	assert_eq!(
		(&sends[0].0, sends[0].1.as_str(), sends[0].2),
		(&want, "hello world", None)
	);
	let back = ChatTarget {
		node: Some("beta".into()),
		agent: Some("codex".into()),
		session: Some("c0ffee00aa".into()),
	};
	assert_eq!(
		(&sends[1].0, sends[1].1.as_str(), sends[1].2),
		(&back, "thanks", Some(id(7)))
	);
	assert_eq!(sends[1].3.len(), 1);
	assert_eq!(
		sc_config::os::canonical(&sends[1].3[0]).unwrap(),
		sc_config::os::canonical(&file).unwrap()
	);

	let o = sc(f.path(), &["send", "--reply", "ffff", "x"], "", &[]);
	assert!(!o.status.success() && text(&o.stderr).contains("not in this node's recent traffic"));
}

#[test]
fn inbox_shows_wrapped_messages() {
	let f = fake("", |_| {
		vec![ApiResponse::Messages {
			messages: vec![message("build is green")],
		}]
	});
	let o = sc(f.path(), &["inbox", "--ack", "--session", "claude:abc"], "", &[]);
	assert!(o.status.success(), "{}", text(&o.stderr));
	let out = text(&o.stdout);
	assert!(
		out.contains("message from codex:c0ffee00@beta") && out.contains("build is green"),
		"{out}"
	);
	assert!(
		out.contains("not from your user") && out.contains("Attached: log.txt (10 B): /r/log.txt"),
		"{out}"
	);
	let want = SessionAddr {
		node: "alpha".into(),
		agent: "claude".into(),
		id: "abc".into(),
	};
	assert!(
		matches!(&f.seen()[..], [ApiRequest::Inbox { session: Some(s), ack: true, wait_s: None }] if *s == want),
		"{:?}",
		f.seen()
	);
	let o = sc(f.path(), &["inbox", "--json", "--session", "claude:abc"], "", &[]);
	let v: Value = serde_json::from_slice(&o.stdout).unwrap();
	assert_eq!(v[0]["text"], "build is green");
}

#[test]
fn run_streams_output_and_exits_with_the_job_code() {
	let f = fake("", |req| {
		// `pull` asks what OS the node runs: beta is a Linux node here.
		if let ApiRequest::Nodes = req {
			let mut beta = sc_proto::api::NodeStatus::default();
			(beta.info.name, beta.info.os) = ("beta".into(), "linux".into());
			return vec![ApiResponse::Nodes { nodes: vec![beta] }];
		}
		let ApiRequest::Run(r) = req else { return vec![] };
		let mut v = vec![
			ApiResponse::Job(JobEvent::Placed {
				job: sc_proto::JobId([2; 16]),
				node: "beta".into(),
				score: 7.0,
				runner: None,
			}),
			output(Stream::Stdout, "hello\n"),
			output(Stream::Stderr, "warn\n"),
		];
		v.push(match r.argv.first().map(String::as_str) {
			Some("fail") => ApiResponse::Job(JobEvent::Failed {
				reason: "no route".into(),
			}),
			Some("kill") => ApiResponse::Job(JobEvent::Exited {
				code: None,
				signal: Some(9),
				ms: 5,
			}),
			_ => ApiResponse::Job(JobEvent::Exited {
				code: Some(3),
				signal: None,
				ms: 5,
			}),
		});
		v.push(ApiResponse::Job(JobEvent::Artefact {
			path: "out.bin".into(),
			size: 4,
		}));
		v.push(ApiResponse::End);
		v
	});
	let o = sc(
		f.path(),
		&["run", "--needs", "tool/cargo", "--mem", "2G", "--", "echo", "hi"],
		"",
		&[],
	);
	assert_eq!(o.status.code(), Some(3), "{}", text(&o.stderr));
	assert_eq!(text(&o.stdout), "hello\n");
	let err = text(&o.stderr);
	assert!(
		err.contains("warn") && err.contains("running on beta") && err.contains("back: out.bin"),
		"{err}"
	);

	assert_eq!(sc(f.path(), &["run", "fail"], "", &[]).status.code(), Some(125));
	assert_eq!(sc(f.path(), &["run", "kill"], "", &[]).status.code(), Some(137));
	sc(f.path(), &["run", "make test"], "", &[]);

	let runs: Vec<_> = f
		.seen()
		.into_iter()
		.filter_map(|r| if let ApiRequest::Run(r) = r { Some(r) } else { None })
		.collect();
	let root = sc_config::os::canonical(f.path())
		.unwrap()
		.to_string_lossy()
		.into_owned();
	assert_eq!(
		(runs[0].root.as_str(), runs[0].cwd.as_str()),
		(root.as_str(), root.as_str())
	);
	assert_eq!(
		(runs[0].argv.clone(), runs[0].shell.clone()),
		(vec!["echo".to_string(), "hi".into()], None)
	);
	assert_eq!(
		(runs[0].needs.clone(), runs[0].mem_mb, runs[0].return_changed),
		(vec!["tool/cargo".to_string()], Some(2048), true)
	);
	assert_eq!((runs[3].argv.len(), runs[3].shell.as_deref()), (0, Some("make test")));

	let o = sc(
		f.path(),
		&["fetch", "https://example.com/files/big.iso?x=1", "--on", "beta"],
		"",
		&[],
	);
	assert_eq!(o.status.code(), Some(3), "{}", text(&o.stderr));
	assert!(
		!sc(f.path(), &["fetch", "example.com/x"], "", &[]).status.success(),
		"a URL needs a scheme"
	);
	let o = sc(f.path(), &["pull", "beta", "/srv/it's here/", "got"], "", &[]);
	assert_eq!(o.status.code(), Some(3), "{}", text(&o.stderr));
	assert!(
		!sc(f.path(), &["pull", "beta", "relative/path"], "", &[])
			.status
			.success()
	);

	let runs: Vec<_> = f
		.seen()
		.into_iter()
		.filter_map(|r| if let ApiRequest::Run(r) = r { Some(r) } else { None })
		.collect();
	let fetch = &runs[4];
	assert_eq!(
		fetch.argv,
		[
			"curl",
			"-fL",
			"--retry",
			"3",
			"-o",
			"big.iso",
			"https://example.com/files/big.iso?x=1"
		]
	);
	assert_eq!(
		(fetch.needs.clone(), fetch.outputs.clone()),
		(vec!["tool/curl".to_string()], vec!["big.iso".to_string()])
	);
	assert!(fetch.no_inputs && fetch.on.as_deref() == Some("beta"));
	let pull = &runs[5];
	assert_eq!(pull.shell.as_deref(), Some(r"cp -a -- '/srv/it'\''s here' ./"));
	assert_eq!(pull.outputs, ["it's here", "it's here/**"]);
	assert!(pull.no_inputs && Path::new(&pull.cwd).ends_with("got") && pull.root == pull.cwd);
	assert_eq!(runs.len(), 6, "refused commands send nothing");
}

#[test]
fn push_and_stash() {
	use sc_proto::api::StashEvent;
	let f = fake("", |req| match req {
		ApiRequest::Push { node, .. } => vec![
			ApiResponse::StashEvent(StashEvent::Placed {
				node: node.clone(),
				bytes: 3,
			}),
			ApiResponse::Pushed {
				node: node.clone(),
				dir: "/recv/alpha/x1".into(),
				files: 1,
			},
			ApiResponse::End,
		],
		ApiRequest::StashPut { .. } => vec![
			ApiResponse::StashEvent(StashEvent::Failed {
				reason: "no space".into(),
			}),
			ApiResponse::End,
		],
		_ => vec![ApiResponse::Stash {
			entries: vec![sc_proto::StashEntry {
				id: "abcdef1234".into(),
				..Default::default()
			}],
		}],
	});
	std::fs::write(f.path().join("a.txt"), "abc").unwrap();
	let o = sc(f.path(), &["push", "beta", "a.txt"], "", &[]);
	assert!(o.status.success(), "{}", text(&o.stderr));
	assert_eq!(text(&o.stdout).trim(), "/recv/alpha/x1");
	let o = sc(f.path(), &["stash", "put", "a.txt", "--remove-local"], "", &[]);
	assert!(
		!o.status.success() && text(&o.stderr).contains("no space"),
		"{}",
		text(&o.stderr)
	);
	let o = sc(f.path(), &["stash", "ls"], "", &[]);
	assert!(text(&o.stdout).contains("abcdef12"), "{}", text(&o.stdout));
	let ApiRequest::Push { paths, .. } = &f.seen()[0] else {
		panic!()
	};
	assert!(Path::new(&paths[0]).is_absolute() && Path::new(&paths[0]).ends_with("a.txt"));
}

fn presence_fake(active: Option<&str>) -> Fake {
	let active = active.map(String::from);
	fake("", move |_| {
		vec![ApiResponse::PresenceReport {
			nodes: vec![("alpha".into(), Presence::default(), true)],
			active: active.clone(),
		}]
	})
}

#[test]
fn presence_active() {
	for (active, want) in [(Some("alpha"), "here\n"), (Some("beta"), "beta\n"), (None, "")] {
		let f = presence_fake(active);
		let o = sc(f.path(), &["presence", "--active"], "", &[]);
		assert!(o.status.success(), "{}", text(&o.stderr));
		assert_eq!(text(&o.stdout), want);
	}
	let lonely = home("");
	let o = sc(lonely.path(), &["presence", "--active"], "", &[]);
	assert_eq!((o.status.code(), text(&o.stdout).as_str()), (Some(1), ""));
}

#[test]
fn hook_delivers_messages_and_never_fails() {
	let f = fake("", |req| match req {
		ApiRequest::Inbox { .. } => vec![ApiResponse::Messages {
			messages: vec![message("please rebase")],
		}],
		_ => vec![ApiResponse::Ok],
	});
	let input = r#"{"session_id":"sess-1","cwd":"/work/proj","hook_event_name":"UserPromptSubmit"}"#;
	let env = [("SSH_CONNECTION", "192.0.2.7 50000 192.0.2.1 22")];
	let o = sc(f.path(), &["hook", "claude", "UserPromptSubmit"], input, &env);
	assert!(o.status.success());
	let v: Value = serde_json::from_slice(&o.stdout).unwrap_or_else(|_| panic!("{}", text(&o.stdout)));
	assert_eq!(v["hookSpecificOutput"]["hookEventName"], "UserPromptSubmit");
	let ctx = v["hookSpecificOutput"]["additionalContext"].as_str().unwrap();
	assert!(
		ctx.contains("please rebase") && ctx.contains("Attached: log.txt"),
		"{ctx}"
	);
	let seen = f.seen();
	assert!(
		matches!(&seen[0], ApiRequest::Register { session } if session.id == "sess-1" && session.hooks),
		"{seen:?}"
	);
	assert!(
		matches!(&seen[1], ApiRequest::Touch { client_ip: Some(ip) } if ip == "192.0.2.7"),
		"{seen:?}"
	);
	let want = SessionAddr {
		node: "alpha".into(),
		agent: "claude".into(),
		id: "sess-1".into(),
	};
	assert!(
		matches!(&seen[2], ApiRequest::Inbox { session: Some(s), ack: true, .. } if *s == want),
		"{seen:?}"
	);

	// No daemon: nothing printed, exit 0.
	let lonely = home("");
	let o = sc(lonely.path(), &["hook", "claude", "UserPromptSubmit"], input, &[]);
	assert_eq!((o.status.code(), o.stdout.len()), (Some(0), 0));
	// Garbage in, unknown agents and missing arguments: still nothing and exit 0.
	for args in [
		&["hook", "claude", "UserPromptSubmit"][..],
		&["hook", "nobody", "x"],
		&["hook"],
	] {
		let o = sc(f.path(), args, "not json", &[]);
		assert_eq!((o.status.code(), o.stdout.len()), (Some(0), 0), "{args:?}");
	}
	// An agent that needs a JSON object on stdout gets one even then.
	let o = sc(
		lonely.path(),
		&["hook", "antigravity", "Stop"],
		r#"{"conversationId":"c1"}"#,
		&[],
	);
	assert_eq!((o.status.code(), text(&o.stdout).trim()), (Some(0), "{}"));
}

#[test]
fn hook_gives_up_within_its_budget() {
	// A daemon that accepts and never answers.
	let f = fake("", |_| vec![]);
	let t = std::time::Instant::now();
	let o = sc(
		f.path(),
		&["hook", "claude", "SessionStart"],
		r#"{"session_id":"s3","cwd":"/w"}"#,
		&[],
	);
	assert_eq!((o.status.code(), o.stdout.len()), (Some(0), 0));
	assert!(t.elapsed() < std::time::Duration::from_secs(2), "{:?}", t.elapsed());
	// A global flag in front still takes the hook path, not clap's.
	let o = sc(f.path(), &["--json", "hook", "nobody", "x"], "", &[]);
	assert_eq!((o.status.code(), o.stdout.len(), o.stderr.len()), (Some(0), 0, 0));
}

#[test]
fn stop_hook_sends_the_finish_notice() {
	let f = fake("[notify]\non_agent_finish = true\n", |_| vec![ApiResponse::Ok]);
	let o = sc(
		f.path(),
		&["hook", "claude", "Stop"],
		r#"{"session_id":"s2","cwd":"/work/proj"}"#,
		&[],
	);
	assert_eq!((o.status.code(), o.stdout.len()), (Some(0), 0));
	let seen = f.seen();
	assert!(
		!seen.iter().any(|r| matches!(r, ApiRequest::Inbox { .. })),
		"a stop event must not ack messages"
	);
	let notice = seen.iter().find_map(|r| match r {
		ApiRequest::Notify { notice, route } => Some((notice.clone(), route.clone())),
		_ => None,
	});
	let (n, route) = notice.unwrap_or_else(|| panic!("{seen:?}"));
	assert_eq!(
		(n.topic.as_str(), n.title.as_str(), n.body.as_str(), n.icon.as_str()),
		("agent-finished", "proj", "finished", "claude")
	);
	assert_eq!((n.cwd.as_str(), route.as_deref()), ("/work/proj", Some("active")));
}

#[test]
fn notify_reports_where_it_went() {
	let f = fake("", |_| {
		vec![ApiResponse::Notified {
			shown_on: vec!["beta".into()],
		}]
	});
	let o = sc(
		f.path(),
		&[
			"notify",
			"Build finished",
			"all green",
			"--route",
			"all",
			"--urgency",
			"low",
		],
		"",
		&[],
	);
	assert!(o.status.success(), "{}", text(&o.stderr));
	assert_eq!(text(&o.stdout).trim(), "shown on beta");
	let ApiRequest::Notify { notice, route } = &f.seen()[0] else {
		panic!("{:?}", f.seen())
	};
	assert_eq!(
		(notice.title.as_str(), notice.body.as_str(), notice.urgency.as_str()),
		("Build finished", "all green", "low")
	);
	assert_eq!((notice.topic.as_str(), route.as_deref()), ("notice", Some("all")));
}

#[test]
fn mcp_server() {
	let f = fake("", |req| match req {
		ApiRequest::Send { .. } => vec![ApiResponse::Sent { id: id(3) }],
		ApiRequest::Run(_) => vec![
			output(Stream::Stdout, "line one\nline two\n"),
			ApiResponse::Job(JobEvent::Exited {
				code: Some(0),
				signal: None,
				ms: 1200,
			}),
			ApiResponse::End,
		],
		_ => vec![ApiResponse::Ok],
	});
	let cwd = f.path().to_string_lossy().into_owned();
	let reqs = [
		json!({"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {"protocolVersion": "2025-03-26", "capabilities": {}, "clientInfo": {"name": "t", "version": "0"}}}),
		json!({"jsonrpc": "2.0", "method": "notifications/initialized"}),
		json!({"jsonrpc": "2.0", "id": 2, "method": "tools/list"}),
		json!({"jsonrpc": "2.0", "id": 3, "method": "tools/call", "params": {"name": "send_message", "arguments": {"to": "codex@beta", "message": "hi there"}}}),
		json!({"jsonrpc": "2.0", "id": 4, "method": "tools/call", "params": {"name": "run_job", "arguments": {"command": "make", "cwd": cwd}}}),
		json!({"jsonrpc": "2.0", "id": 5, "method": "tools/call", "params": {"name": "run_job", "arguments": {"command": "make", "cwd": "relative"}}}),
		json!({"jsonrpc": "2.0", "id": 6, "method": "ping"}),
	];
	let input: String = reqs.iter().map(|r| format!("{r}\n")).collect();
	let o = sc(f.path(), &["mcp"], &input, &[]);
	assert!(o.status.success(), "{}", text(&o.stderr));
	let replies: Vec<Value> = text(&o.stdout)
		.lines()
		.map(|l| serde_json::from_str(l).unwrap())
		.collect();
	assert_eq!(replies.len(), 6, "no reply to the notification: {replies:?}");
	let by_id = |n: u64| {
		replies
			.iter()
			.find(|r| r["id"] == n)
			.unwrap_or_else(|| panic!("no reply {n}"))
	};

	let init = &by_id(1)["result"];
	assert_eq!(
		(init["protocolVersion"].as_str(), init["serverInfo"]["name"].as_str()),
		(Some("2025-03-26"), Some("shared-compute"))
	);
	assert!(init["capabilities"]["tools"].is_object());

	let tools = by_id(2)["result"]["tools"].as_array().unwrap();
	let names: Vec<&str> = tools.iter().map(|t| t["name"].as_str().unwrap()).collect();
	for want in [
		"mesh_status",
		"list_nodes",
		"list_sessions",
		"send_message",
		"read_inbox",
		"find_environment",
		"run_job",
	] {
		assert!(names.contains(&want), "{names:?}");
	}
	for want in [
		"list_jobs",
		"cancel_job",
		"stash_put",
		"stash_get",
		"stash_list",
		"notify",
		"whoami",
	] {
		assert!(names.contains(&want), "{names:?}");
	}
	let send = tools.iter().find(|t| t["name"] == "send_message").unwrap();
	let props = &send["inputSchema"]["properties"];
	assert!(props["to"].is_object() && props["message"].is_object() && props["reply_to"].is_object());

	let sent = &by_id(3)["result"];
	assert_eq!(sent["isError"], false);
	assert!(
		sent["content"][0]["text"]
			.as_str()
			.unwrap()
			.contains(&id(3).to_string())
	);

	let run = &by_id(4)["result"];
	let t = run["content"][0]["text"].as_str().unwrap();
	assert_eq!(run["isError"], false, "{t}");
	assert!(t.contains("exit code 0") && t.ends_with("line one\nline two"), "{t}");

	assert_eq!(
		by_id(5)["result"]["isError"],
		true,
		"a relative cwd is a tool error, not an RPC error"
	);
	assert!(by_id(6)["result"].is_object());

	let seen = f.seen();
	let send = seen.iter().find_map(|r| {
		if let ApiRequest::Send { target, text, .. } = r {
			Some((target, text))
		} else {
			None
		}
	});
	let want = ChatTarget {
		node: Some("beta".into()),
		agent: Some("codex".into()),
		session: None,
	};
	assert_eq!(send, Some((&want, &"hi there".to_string())));
	let run = seen
		.iter()
		.find_map(|r| {
			if let ApiRequest::Run(r) = r {
				Some(r.clone())
			} else {
				None
			}
		})
		.unwrap();
	assert_eq!((run.shell.as_deref(), run.return_changed), (Some("make"), true));
}

/// A group `hack` with two peers: `b` narrowed to `message`, `c` with the group's rights.
fn team_config() -> String {
	let key = |n: &str| sc_proto::Identity::generate(n).public().to_string();
	format!(
		"[[group]]\nname = \"hack\"\n\n[[peer]]\nname = \"b\"\nkey = \"{}\"\ngroup = \"hack\"\nallow = [\"message\"]\n\n\
		 [[peer]]\nname = \"c\"\nkey = \"{}\"\ngroup = \"hack\"\n",
		key("b"),
		key("c")
	)
}

/// Group `hack` as a daemon reports it: `b` and `c`, and `d`, which `c` introduced.
fn hack() -> sc_proto::api::GroupStatus {
	use sc_proto::api::GroupMember;
	let m = |name: &str, by: Option<&str>, online, hops| GroupMember {
		name: name.into(),
		introduced_by: by.map(String::from),
		online,
		linked: by.is_none() && online,
		hops,
		allow: vec!["message".into()],
		send: vec![],
	};
	sc_proto::api::GroupStatus {
		name: "hack".into(),
		allow: vec!["message".into(), "introduce".into()],
		sandbox: true,
		introduced_allow: vec!["message".into()],
		max_jobs: 2,
		running_jobs: 1,
		members: vec![
			m("b", None, true, Some(1)),
			m("c", None, false, None),
			m("d", Some("c"), true, Some(2)),
		],
		..Default::default()
	}
}

#[test]
fn invite_opens_a_listener_and_reports_each_joiner() {
	let listening = Arc::new(Mutex::new(Vec::<String>::new()));
	let l = listening.clone();
	let f = fake("", move |req| match req {
		ApiRequest::Status => vec![ApiResponse::Status(sc_proto::api::StatusInfo {
			listen: l.lock().unwrap().clone(),
			..Default::default()
		})],
		ApiRequest::Listen { addr } => {
			l.lock().unwrap().push(addr.clone());
			vec![ApiResponse::Ok]
		}
		ApiRequest::Invite { .. } => vec![
			ApiResponse::Invited {
				code: "7-crystal-orbit".into(),
				listen: vec!["192.168.1.20:7810".into(), "100.64.0.9:7810".into()],
			},
			ApiResponse::Joined {
				name: "b".into(),
				left: 1,
			},
			ApiResponse::Joined {
				name: "b".into(),
				left: 1,
			},
			ApiResponse::Joined {
				name: "c".into(),
				left: 0,
			},
			ApiResponse::End,
		],
		_ => vec![ApiResponse::Error {
			message: "unexpected".into(),
		}],
	});
	let o = sc(f.path(), &["invite", "--listen", "--uses", "2"], "", &[]);
	let err = text(&o.stderr);
	assert!(o.status.success(), "{err}");
	assert_eq!(text(&o.stdout), "7-crystal-orbit\n");
	for want in [
		"opened a TCP listener on 0.0.0.0:7810",
		"remove it there and restart the daemon",
		"for up to 2 machines, open 10m",
		"  shared-compute join 7-crystal-orbit   (finds this node on the local network)\n",
		"  shared-compute join 7-crystal-orbit --at 192.168.1.20:7810\n",
		"  shared-compute join 7-crystal-orbit --at 100.64.0.9:7810\n",
		"b joined group team (1 of 2 uses left)",
		"b joined again: it was a peer in group team already, so no use was taken",
		"c joined group team (0 of 2 uses left)",
		"all 2 uses taken: the invite is closed",
	] {
		assert!(err.contains(want), "{want:?} in:\n{err}");
	}
	assert!(
		!err.contains("0.0.0.0:7810\n") && !err.contains("--at 0.0.0.0"),
		"{err}"
	);
	let seen = f.seen();
	assert!(
		matches!(&seen[1], ApiRequest::Listen { addr } if addr == "0.0.0.0:7810"),
		"{seen:?}"
	);
	assert!(matches!(seen.last(), Some(ApiRequest::Invite { group, uses: 2, .. }) if group == "team"));

	// Listening already: a bare --listen opens nothing more.
	let o = sc(f.path(), &["invite", "--listen"], "", &[]);
	assert!(o.status.success(), "{}", text(&o.stderr));
	let listens = f
		.seen()
		.iter()
		.filter(|r| matches!(r, ApiRequest::Listen { .. }))
		.count();
	assert_eq!(listens, 1);
	assert!(!text(&o.stderr).contains("opened a TCP listener"));
}

#[test]
fn invite_without_a_joiner_fails_and_never_binds_unasked() {
	let f = fake("", |req| match req {
		ApiRequest::Invite { uses: 1, .. } => vec![
			ApiResponse::Invited {
				code: "3-amber-delta".into(),
				listen: vec![],
			},
			ApiResponse::Error {
				message: "the invite expired".into(),
			},
			ApiResponse::End,
		],
		_ => vec![ApiResponse::Error {
			message: "this node has no TCP listener for joiners to reach: `shared-compute invite --listen` opens one"
				.into(),
		}],
	});
	let o = sc(f.path(), &["invite"], "", &[]);
	assert_eq!(o.status.code(), Some(1));
	let err = text(&o.stderr);
	assert!(err.contains("shared-compute: the invite expired"), "{err}");
	assert!(
		err.contains("join 3-amber-delta --at HOST:PORT   (HOST: an address of this machine"),
		"{err}"
	);
	let o = sc(f.path(), &["invite", "--uses", "3"], "", &[]);
	assert_eq!(o.status.code(), Some(1));
	assert_eq!(text(&o.stdout), "");
	assert!(
		text(&o.stderr).contains("`shared-compute invite --listen` opens one"),
		"{}",
		text(&o.stderr)
	);
	assert!(
		f.seen().iter().all(|r| matches!(r, ApiRequest::Invite { .. })),
		"{:?}",
		f.seen()
	);
	let o = sc(f.path(), &["invite", "--group", "Bad Name", "--listen"], "", &[]);
	assert_eq!(o.status.code(), Some(1));
	assert!(f.seen().iter().all(|r| !matches!(r, ApiRequest::Listen { .. })));
}

#[test]
fn group_show_and_ls_list_members_and_limits() {
	let f = fake("", |_| vec![ApiResponse::Groups { groups: vec![hack()] }]);
	let o = sc(f.path(), &["group", "show", "hack"], "", &[]);
	let out = text(&o.stdout);
	assert!(o.status.success(), "{}", text(&o.stderr));
	for want in [
		"limits",
		"max_jobs=2",
		"1 of its members running here",
		"3 (2 peers, 1 introduced)",
	] {
		assert!(out.contains(want), "{want:?} in:\n{out}");
	}
	let row = |name: &str| {
		out.lines()
			.find(|l| l.starts_with(&format!("{name} ")))
			.map(|l| l.split_whitespace().collect::<Vec<_>>())
			.unwrap_or_default()
	};
	assert_eq!(row("b"), ["b", "-", "online", "yes", "1", "message", "-"]);
	assert_eq!(row("d"), ["d", "c", "online", "-", "2", "message", "-"]);
	let o = sc(f.path(), &["--json", "group", "show", "hack"], "", &[]);
	let v: Value = serde_json::from_slice(&o.stdout).unwrap();
	assert_eq!(
		(v["name"].as_str(), v["members"].as_array().map(Vec::len)),
		(Some("hack"), Some(3))
	);
	assert_eq!(v["members"][2]["introduced_by"], "c");
	let o = sc(f.path(), &["group", "show", "nope"], "", &[]);
	assert_eq!(o.status.code(), Some(1));
	assert!(text(&o.stderr).contains("no group nope"));
	let o = sc(f.path(), &["group", "ls"], "", &[]);
	let line: Vec<String> = text(&o.stdout)
		.lines()
		.find(|l| l.starts_with("hack "))
		.unwrap()
		.split_whitespace()
		.map(String::from)
		.collect();
	assert_eq!(
		line,
		[
			"hack",
			"message,introduce",
			"-",
			"true",
			"hidden",
			"3",
			"1",
			"max_jobs=2",
			"b,c"
		]
	);
	assert!(f.seen().iter().all(|r| matches!(r, ApiRequest::Groups)));

	// Without a daemon: the config's peers, and a note saying so.
	let h = home(&team_config());
	let o = sc(h.path(), &["group", "ls"], "", &[]);
	assert!(o.status.success(), "{}", text(&o.stderr));
	assert!(text(&o.stderr).contains("the daemon is not running"));
	let out = text(&o.stdout);
	let line: Vec<&str> = out
		.lines()
		.find(|l| l.starts_with("hack "))
		.unwrap()
		.split_whitespace()
		.collect();
	assert_eq!(
		line,
		["hack", "message,introduce", "-", "true", "hidden", "2", "0", "-", "b,c"]
	);
}

#[test]
fn group_create_set_and_kick_edit_the_config_and_say_what_changed() {
	let f = fake(&team_config(), |req| match req {
		ApiRequest::Reload => vec![ApiResponse::Ok],
		ApiRequest::Groups => vec![ApiResponse::Groups {
			groups: vec![sc_proto::api::GroupStatus {
				members: hack().members.into_iter().filter(|m| m.name != "c").collect(),
				..hack()
			}],
		}],
		ApiRequest::Status => vec![ApiResponse::Status(sc_proto::api::StatusInfo {
			invites: 1,
			links: vec![sc_proto::api::LinkStatus {
				peer: "c".into(),
				..Default::default()
			}],
			..Default::default()
		})],
		_ => vec![ApiResponse::Error {
			message: "unexpected".into(),
		}],
	});
	let file = f.path().join("config/config.toml");
	let o = sc(f.path(), &["group", "create", "hack"], "", &[]);
	assert_eq!(o.status.code(), Some(1));
	assert!(
		text(&o.stderr).contains("group hack exists already"),
		"{}",
		text(&o.stderr)
	);
	let o = sc(
		f.path(),
		&["group", "create", "lab", "--allow", "message,jobs", "--max-jobs", "2"],
		"",
		&[],
	);
	let err = text(&o.stderr);
	assert!(o.status.success(), "{err}");
	assert!(
		err.contains("group lab created: its peers may message,jobs here"),
		"{err}"
	);
	assert!(err.contains("group lab: its peers can now run jobs here"), "{err}");
	assert!(err.contains("the daemon re-read the config"), "{err}");
	let lab = std::fs::read_to_string(&file).unwrap();
	assert!(lab.contains("name = \"lab\"") && lab.contains("max_jobs = 2"), "{lab}");

	let o = sc(f.path(), &["group", "set", "hack"], "", &[]);
	assert_eq!(o.status.code(), Some(1));
	assert!(text(&o.stderr).contains("nothing to change"));
	let o = sc(
		f.path(),
		&[
			"group",
			"set",
			"hack",
			"--allow",
			"message,introduce,jobs",
			"--sandbox",
			"false",
		],
		"",
		&[],
	);
	let err = text(&o.stderr);
	assert!(o.status.success(), "{err}");
	assert!(
		err.contains("group hack changed: its peers may message,introduce,jobs here"),
		"{err}"
	);
	assert!(
		err.contains("group hack: its peers can now run jobs here; jobs from its members now run without a sandbox"),
		"{err}"
	);
	assert!(
		err.contains("peer b keeps narrower rights: it may message here (the group: message,introduce,jobs)"),
		"{err}"
	);
	assert!(!err.contains("peer c keeps"), "{err}");
	let cfg = std::fs::read_to_string(&file).unwrap();
	assert!(
		cfg.contains("allow = [\"message\", \"introduce\", \"jobs\"]") && cfg.contains("sandbox = false"),
		"{cfg}"
	);

	// Kicking c: its entry goes; the daemon still lists d, which c introduced, only until c's introductions go.
	let o = sc(f.path(), &["group", "kick", "lab", "c"], "", &[]);
	assert_eq!(o.status.code(), Some(1));
	assert!(text(&o.stderr).contains("group kick hack c"), "{}", text(&o.stderr));
	let o = sc(f.path(), &["group", "kick", "hack", "c"], "", &[]);
	let err = text(&o.stderr);
	assert!(o.status.success(), "{err}");
	assert!(err.contains("c removed from group hack"), "{err}");
	assert!(err.contains("its link is closing"), "{err}");
	assert!(err.contains("with its code c could join again"), "{err}");
	assert!(!std::fs::read_to_string(&file).unwrap().contains("name = \"c\""));
	let o = sc(f.path(), &["group", "kick", "hack", "d"], "", &[]);
	assert_eq!(o.status.code(), Some(1));
	assert!(text(&o.stderr).contains("group show"), "{}", text(&o.stderr));
}

#[test]
fn kick_says_when_another_member_still_introduces_the_peer() {
	let f = fake(&team_config(), |req| match req {
		ApiRequest::Reload => vec![ApiResponse::Ok],
		ApiRequest::Groups => {
			let mut g = hack();
			g.members[0].introduced_by = Some("c".into());
			vec![ApiResponse::Groups { groups: vec![g] }]
		}
		_ => vec![ApiResponse::Status(Default::default())],
	});
	let o = sc(f.path(), &["group", "kick", "hack", "b"], "", &[]);
	let err = text(&o.stderr);
	assert!(o.status.success(), "{err}");
	assert!(
		err.contains("b is still a member through an introduction by c: kick c too"),
		"{err}"
	);
	assert!(!err.contains("could join again") && !err.contains("its link"), "{err}");
}

#[test]
fn nodes_and_status_show_groups_listeners_and_invites() {
	let f = fake(&team_config(), |req| match req {
		ApiRequest::Nodes => {
			let n = |name: &str, group: Option<&str>| sc_proto::api::NodeStatus {
				info: sc_proto::NodeInfo {
					name: name.into(),
					..Default::default()
				},
				group: group.map(String::from),
				online: true,
				..Default::default()
			};
			vec![ApiResponse::Nodes {
				nodes: vec![n("alpha", None), n("b", Some("hack")), n("x", None)],
			}]
		}
		_ => vec![ApiResponse::Status(sc_proto::api::StatusInfo {
			listen: vec!["127.0.0.1:7810".into()],
			invites: 2,
			..Default::default()
		})],
	});
	let o = sc(f.path(), &["nodes"], "", &[]);
	let out = text(&o.stdout);
	assert!(out.lines().next().unwrap().starts_with("NODE"), "{out}");
	assert!(out.lines().next().unwrap().contains(" GROUP "), "{out}");
	let row = |out: &str, n: &str| out.lines().find(|l| l.starts_with(&format!("{n} "))).map(String::from);
	assert!(
		row(&out, "b").unwrap().split_whitespace().nth(2) == Some("hack"),
		"{out}"
	);
	assert!(row(&out, "x").is_some());
	let o = sc(f.path(), &["nodes", "--group", "hack"], "", &[]);
	let out = text(&o.stdout);
	assert!(
		row(&out, "b").is_some() && row(&out, "x").is_none() && row(&out, "alpha").is_none(),
		"{out}"
	);
	let o = sc(f.path(), &["nodes", "--group", "nope"], "", &[]);
	assert_eq!(o.status.code(), Some(1));
	assert!(text(&o.stderr).contains("no group nope"));
	let o = sc(f.path(), &["status"], "", &[]);
	let out = text(&o.stdout);
	assert!(
		out.lines()
			.any(|l| l.starts_with("listen") && l.ends_with("127.0.0.1:7810")),
		"{out}"
	);
	assert!(
		out.lines().any(|l| l.starts_with("invites") && l.ends_with("2 open")),
		"{out}"
	);
}
