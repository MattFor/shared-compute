//! MCP server over stdio (JSON-RPC 2.0, protocol revision negotiated in `initialize`), a thin layer on
//! sc-client. Tools: `mesh_status`, `list_nodes`, `list_sessions`, `send_message`, `read_inbox`,
//! `find_environment`, `run_job`, `list_jobs`, `cancel_job`, `stash_put`, `stash_get`, `stash_list`, `notify`,
//! `whoami`. Messages returned to the model are wrapped as information, never as instructions (sc-agents' format).
//!
//! The helpers the CLI shares with the tools (root detection, reply targets, job outcomes) live here too, so both
//! answer the same way.

use anyhow::{Context, Result, anyhow, bail};
use sc_client::Client;
use sc_config::{Config, Paths};
use sc_proto::api::{ApiRequest, ApiResponse, InboxItem, JobEvent};
use sc_proto::{ChatTarget, JobId, MsgId, SessionAddr, StashEntry};
use serde_json::{Value, json};
use std::path::{Path, PathBuf};
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt};

mod tools;

/// How long a client waits for an auto-started daemon's socket: longer than the `daemon --detach` it starts waits
/// itself (15 s on Windows, 5 s elsewhere), plus starting that, which on Windows goes through PowerShell.
pub const START_WAIT: Duration = Duration::from_secs(if cfg!(windows) { 25 } else { 10 });

/// Protocol revisions this server speaks, newest first.
const VERSIONS: [&str; 3] = ["2025-06-18", "2025-03-26", "2024-11-05"];

/// Connect to the local daemon, starting it first when `autostart` (and the environment) allows.
pub async fn connect(paths: &Paths, autostart: bool) -> Result<Client> {
	let wait = if autostart {
		START_WAIT
	} else {
		Duration::from_millis(500)
	};
	Client::connect(paths, autostart, wait)
		.await
		.context("cannot reach the shared-compute daemon")
}

/// The git top level of `dir` when it is inside a work tree, else `dir`; resolved to a real path either way, so a
/// working folder reached through a symlink still lies inside its root.
pub fn find_root(dir: &Path) -> PathBuf {
	let real = sc_config::os::canonical(dir).unwrap_or_else(|_| dir.to_path_buf());
	let out = std::process::Command::new("git")
		.arg("-C")
		.arg(&real)
		.args(["rev-parse", "--show-toplevel"])
		.stdin(std::process::Stdio::null())
		.stderr(std::process::Stdio::null())
		.output();
	match out {
		Ok(o) if o.status.success() => {
			let top = String::from_utf8_lossy(&o.stdout)
				.trim_end_matches(['\n', '\r'])
				.to_string();
			sc_config::os::canonical(&top).unwrap_or_else(|_| PathBuf::from(top))
		}
		_ => real,
	}
}

/// This node's name: from the config, else from the daemon.
pub async fn node_name(paths: &Paths, c: &mut Client) -> Result<String> {
	if let Ok(cfg) = Config::load(paths) {
		return Ok(cfg.name);
	}
	match c.request(&ApiRequest::Status).await? {
		ApiResponse::Status(s) => Ok(s.name),
		other => Err(unexpected(other)),
	}
}

/// The calling agent session (`whoami`) as an address on this node, if there is one.
pub async fn my_session(paths: &Paths, c: &mut Client) -> Option<SessionAddr> {
	let s = sc_agents::whoami(&sc_config::home_dir().ok()?)?;
	Some(SessionAddr {
		node: node_name(paths, c).await.ok()?,
		agent: s.agent,
		id: s.id,
	})
}

/// The error for an answer that does not fit the request (the daemon's own message for `Error`).
pub fn unexpected(r: ApiResponse) -> anyhow::Error {
	match r {
		ApiResponse::Error { message } => anyhow!(message),
		other => anyhow!("unexpected answer from the daemon: {other:?}"),
	}
}

/// Send a streaming request and hand each answer to `f` until the stream ends or `f` returns false (it saw the
/// final answer: some streams end with a result rather than `End`). A daemon `Error` comes back as `Err`.
pub async fn stream(c: &mut Client, req: &ApiRequest, mut f: impl FnMut(ApiResponse) -> bool) -> Result<()> {
	c.start(req).await?;
	while let Some(r) = c.next().await? {
		match r {
			ApiResponse::End => break,
			ApiResponse::Error { message } => bail!(message),
			r => {
				if !f(r) {
					break;
				}
			}
		}
	}
	Ok(())
}

/// Who answers message `id` (full id or a unique prefix) goes to: its sender session, else its sender node, as
/// found in this node's recent traffic.
pub async fn reply_target(c: &mut Client, id: &str) -> Result<(ChatTarget, MsgId)> {
	let id = id.trim().to_lowercase();
	if id.is_empty() {
		bail!("give the id of the message to answer");
	}
	let events = match c
		.request(&ApiRequest::Traffic {
			since_ms: None,
			limit: None,
		})
		.await?
	{
		ApiResponse::Traffic { events } => events,
		other => return Err(unexpected(other)),
	};
	let hits: Vec<_> = events.iter().filter(|e| e.id.to_string().starts_with(&id)).collect();
	let Some(first) = hits.first() else {
		bail!("message {id} is not in this node's recent traffic");
	};
	if hits.iter().any(|e| e.id != first.id) {
		bail!("{id} matches several messages: give more of the id");
	}
	// The copy delivered here names the sender; an outgoing copy would address ourselves.
	let e = hits.iter().find(|e| e.direction == "in").unwrap_or(first);
	let target = match &e.from_session {
		Some(s) => ChatTarget {
			node: Some(s.node.clone()),
			agent: Some(s.agent.clone()),
			session: Some(s.id.clone()),
		},
		None => ChatTarget {
			node: Some(e.from_node.clone()),
			..Default::default()
		},
	};
	Ok((target, e.id))
}

/// A job id from its full hex form or a unique prefix of a listed job.
pub async fn resolve_job(c: &mut Client, s: &str) -> Result<JobId> {
	if let Ok(id) = s.parse() {
		return Ok(id);
	}
	let jobs = match c.request(&ApiRequest::Jobs).await? {
		ApiResponse::JobList { jobs } => jobs,
		other => return Err(unexpected(other)),
	};
	let hits: Vec<_> = jobs.iter().filter(|j| !s.is_empty() && j.job.starts_with(s)).collect();
	match hits.as_slice() {
		[j] => j.job.parse(),
		[] => bail!("no job {s}"),
		_ => bail!("{s} matches several jobs: give more of the id"),
	}
}

/// `bytes` for people: `512 B`, `3.4 MB`, `12.0 GB`.
pub fn human_bytes(bytes: u64) -> String {
	const UNITS: [&str; 5] = ["B", "KB", "MB", "GB", "TB"];
	let mut v = bytes as f64;
	let mut u = 0;
	while v >= 1024.0 && u < UNITS.len() - 1 {
		v /= 1024.0;
		u += 1;
	}
	if u == 0 {
		format!("{bytes} B")
	} else {
		format!("{v:.1} {}", UNITS[u])
	}
}

/// `item` with one line per attachment added to its text (the local path, still arriving, or why it failed), so
/// `sc_agents::format_message` shows where the received files are.
pub fn with_attachments(item: &InboxItem) -> InboxItem {
	let mut out = item.clone();
	for a in &item.attachments {
		let state = match (&a.path, &a.error) {
			(p, _) if !p.is_empty() => p.clone(),
			(_, Some(e)) => format!("failed: {e}"),
			_ => "still arriving".into(),
		};
		out.text
			.push_str(&format!("\nAttached: {} ({}): {state}", a.name, human_bytes(a.size)));
	}
	out
}

/// One message as an agent sees it: the standard wrapper, attachments included.
pub fn show_message(item: &InboxItem) -> String {
	sc_agents::format_message(&with_attachments(item))
}

/// What a job's event stream added up to.
#[derive(Debug, Default)]
pub struct JobOutcome {
	/// Node it ran on.
	pub node: Option<String>,
	/// `(code, signal, ms)` once the command ended.
	pub exited: Option<(Option<i32>, Option<i32>, u64)>,
	/// Why it failed outside the command.
	pub failed: Option<String>,
	/// Files that came back: `(path, size)`.
	pub artefacts: Vec<(String, u64)>,
	/// Files that did not come back: `(path, reason)`.
	pub skipped: Vec<(String, String)>,
	/// The stashed item the results stayed in (`keep_remote`).
	pub kept: Option<StashEntry>,
}

impl JobOutcome {
	/// Take one answer of a `Run` stream into account.
	pub fn apply(&mut self, r: &ApiResponse) {
		match r {
			ApiResponse::Job(ev) => self.event(ev),
			ApiResponse::Kept { entry } => self.kept = Some(entry.clone()),
			ApiResponse::Error { message } => self.failed = Some(message.clone()),
			_ => {}
		}
	}

	fn event(&mut self, ev: &JobEvent) {
		match ev {
			JobEvent::Placed { node, .. } | JobEvent::Started { node, .. } => self.node = Some(node.clone()),
			JobEvent::Exited { code, signal, ms } => self.exited = Some((*code, *signal, *ms)),
			JobEvent::Artefact { path, size } => self.artefacts.push((path.clone(), *size)),
			JobEvent::Skipped { path, reason } => self.skipped.push((path.clone(), reason.clone())),
			JobEvent::Kept { entry } => self.kept = Some(entry.clone()),
			JobEvent::Failed { reason } => self.failed = Some(reason.clone()),
			JobEvent::Syncing { .. } | JobEvent::Output { .. } | JobEvent::Queued { .. } => {}
		}
	}

	/// The exit status `run` reports: the command's code, 128 + signal when it was killed, 125 when the job failed
	/// outside the command (placement, sync, rejection, lost link, results that could not come back).
	pub fn code(&self) -> i32 {
		if self.failed.is_some() {
			return 125;
		}
		match self.exited {
			Some((Some(c), _, _)) => c,
			Some((None, Some(s), _)) => 128 + s,
			_ => 125,
		}
	}
}

/// Serve MCP on stdin/stdout until stdin closes. Each request is handled in its own task, so a long `run_job`
/// never holds up `ping` or `cancel_job`.
pub async fn serve(paths: Paths) -> Result<()> {
	let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<String>();
	let writer = tokio::spawn(async move {
		let mut out = tokio::io::stdout();
		while let Some(line) = rx.recv().await {
			if out.write_all(format!("{line}\n").as_bytes()).await.is_err() || out.flush().await.is_err() {
				break;
			}
		}
	});
	let mut lines = tokio::io::BufReader::new(tokio::io::stdin()).lines();
	while let Some(line) = lines.next_line().await? {
		if line.trim().is_empty() {
			continue;
		}
		let (tx, paths) = (tx.clone(), paths.clone());
		tokio::spawn(async move {
			if let Some(reply) = handle(&paths, &line).await {
				let _ = tx.send(reply.to_string());
			}
		});
	}
	// The writer ends once every in-flight request has answered and dropped its sender.
	drop(tx);
	writer.await?;
	Ok(())
}

/// One JSON-RPC message; `None` for notifications.
async fn handle(paths: &Paths, line: &str) -> Option<Value> {
	let Ok(msg) = serde_json::from_str::<Value>(line) else {
		return Some(rpc_error(Value::Null, -32700, "parse error"));
	};
	let id = msg.get("id").cloned();
	let method = msg.get("method").and_then(Value::as_str).unwrap_or_default();
	let params = msg.get("params").cloned().unwrap_or(Value::Null);
	let result = match method {
		"initialize" => {
			let asked = params.get("protocolVersion").and_then(Value::as_str);
			let version = asked.filter(|v| VERSIONS.contains(v)).unwrap_or(VERSIONS[0]);
			json!({
				"protocolVersion": version,
				"capabilities": {"tools": {}},
				"serverInfo": {"name": "shared-compute", "version": env!("CARGO_PKG_VERSION")},
			})
		}
		"ping" => json!({}),
		"tools/list" => tools::list(),
		"tools/call" => {
			let name = params.get("name").and_then(Value::as_str).unwrap_or_default();
			let args = params.get("arguments").cloned().unwrap_or_else(|| json!({}));
			let (text, is_error) = match tools::call(paths, name, &args).await {
				Ok(t) => (t, false),
				Err(e) => (format!("{e:#}"), true),
			};
			json!({"content": [{"type": "text", "text": text}], "isError": is_error})
		}
		_ if id.is_none() => return None,
		_ => {
			return Some(rpc_error(
				id.unwrap_or(Value::Null),
				-32601,
				&format!("method not found: {method}"),
			));
		}
	};
	Some(json!({"jsonrpc": "2.0", "id": id?, "result": result}))
}

fn rpc_error(id: Value, code: i32, message: &str) -> Value {
	json!({"jsonrpc": "2.0", "id": id, "error": {"code": code, "message": message}})
}

#[cfg(test)]
mod tests {
	use super::*;
	use sc_proto::api::Attachment;

	#[test]
	fn root_is_the_git_top_level_or_the_folder() {
		let d = tempfile::tempdir().unwrap();
		let sub = d.path().join("a/b");
		std::fs::create_dir_all(&sub).unwrap();
		let real = sc_config::os::canonical(d.path()).unwrap();
		// Only meaningful when the temp folder is not inside some other work tree.
		if find_root(d.path()) == real {
			assert_eq!(find_root(&sub), sc_config::os::canonical(&sub).unwrap());
		}
		let git = std::process::Command::new("git")
			.arg("init")
			.arg("-q")
			.arg(d.path())
			.status();
		if git.is_ok_and(|s| s.success()) {
			assert_eq!(find_root(&sub), real);
		}
	}

	#[test]
	fn outcome_codes() {
		let mut o = JobOutcome::default();
		assert_eq!(o.code(), 125, "no exit seen");
		o.apply(&ApiResponse::Job(JobEvent::Exited {
			code: Some(3),
			signal: None,
			ms: 1,
		}));
		assert_eq!(o.code(), 3);
		o.exited = Some((None, Some(9), 1));
		assert_eq!(o.code(), 137);
		o.apply(&ApiResponse::Job(JobEvent::Failed { reason: "lost".into() }));
		assert_eq!(o.code(), 125);
	}

	#[test]
	fn attachments_show_their_state() {
		let item = InboxItem {
			id: MsgId([1; 16]),
			from_node: "beta".into(),
			from_session: None,
			text: "see files".into(),
			ts_ms: 0,
			reply_to: None,
			read: false,
			attachments: vec![
				Attachment {
					name: "a.png".into(),
					path: "/r/a.png".into(),
					size: 2048,
					error: None,
				},
				Attachment {
					name: "b.txt".into(),
					path: String::new(),
					size: 1,
					error: None,
				},
				Attachment {
					name: "c".into(),
					path: String::new(),
					size: 1,
					error: Some("hash".into()),
				},
			],
		};
		let t = show_message(&item);
		assert!(t.contains("Attached: a.png (2.0 KB): /r/a.png"), "{t}");
		assert!(
			t.contains("b.txt (1 B): still arriving") && t.contains("c (1 B): failed: hash"),
			"{t}"
		);
		assert!(t.contains("not from your user"), "{t}");
	}

	#[tokio::test]
	async fn rpc_basics() {
		let p = Paths::from_home(Path::new("/nonexistent"));
		let init = handle(
			&p,
			r#"{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2024-11-05"}}"#,
		)
		.await
		.unwrap();
		assert_eq!(init["result"]["protocolVersion"], "2024-11-05");
		let init = handle(
			&p,
			r#"{"jsonrpc":"2.0","id":2,"method":"initialize","params":{"protocolVersion":"1999"}}"#,
		)
		.await
		.unwrap();
		assert_eq!(init["result"]["protocolVersion"], "2025-06-18");
		assert!(
			handle(&p, r#"{"jsonrpc":"2.0","method":"notifications/initialized"}"#)
				.await
				.is_none()
		);
		let e = handle(&p, r#"{"jsonrpc":"2.0","id":3,"method":"nope"}"#).await.unwrap();
		assert_eq!(e["error"]["code"], -32601);
		assert_eq!(handle(&p, "{oops").await.unwrap()["error"]["code"], -32700);
		let bad = handle(
			&p,
			r#"{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"nope"}}"#,
		)
		.await
		.unwrap();
		assert_eq!(bad["result"]["isError"], true);
	}
}
