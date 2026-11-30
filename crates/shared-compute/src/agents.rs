//! Agent integration: the `hook` entry point, `integrate` snippets, and the hook check `doctor` prints.

use anyhow::{Result, bail};
use sc_agents::AgentAdapter;
use sc_config::{Config, Paths};
use sc_proto::api::{ApiRequest, ApiResponse};
use sc_proto::{Notice, SessionAddr};
use serde_json::{Value, json};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

/// The whole hook, stdin included, must finish well inside the agents' 2 s budget.
const HOOK_BUDGET: Duration = Duration::from_millis(1500);

fn has(events: &[&str], event: &str) -> bool {
	events.iter().any(|e| e.eq_ignore_ascii_case(event))
}

/// `shared-compute hook AGENT EVENT`: print what the agent should show, or nothing; always exit 0.
pub fn hook(agent: &str, event: &str) -> ! {
	std::panic::set_hook(Box::new(|_| {}));
	let start = Instant::now();
	let adapter = sc_agents::adapter(agent);
	// Worked out first so that every failure path below still prints it.
	let fallback = adapter.as_ref().is_some_and(|a| a.requires_json_stdout(event));
	let (tx, rx) = std::sync::mpsc::channel();
	// A thread, not tokio's stdin: an agent that never closes stdin must not keep the process alive.
	std::thread::spawn(move || {
		let mut buf = Vec::new();
		let _ = std::io::stdin().take(8 << 20).read_to_end(&mut buf);
		let _ = tx.send(buf);
	});
	let shown = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
		let a = adapter?;
		let input = rx.recv_timeout(HOOK_BUDGET / 2).ok()?;
		let json: Value = serde_json::from_slice(&input).ok()?;
		// Cursor also runs Claude Code's hooks; only its own registration may speak for it.
		if a.name() != "cursor" && json.get("cursor_version").is_some() {
			return None;
		}
		let left = HOOK_BUDGET.checked_sub(start.elapsed())?;
		let rt = tokio::runtime::Builder::new_current_thread()
			.enable_all()
			.build()
			.ok()?;
		rt.block_on(async {
			tokio::time::timeout(left, hook_async(a.as_ref(), event, &json))
				.await
				.ok()?
		})
	}))
	.ok()
	.flatten();
	if let Some(s) = shown.or_else(|| fallback.then(|| "{}".to_string())) {
		let _ = writeln!(std::io::stdout(), "{s}");
	}
	std::process::exit(0);
}

async fn hook_async(a: &dyn AgentAdapter, event: &str, input: &Value) -> Option<String> {
	let mut session = a.hook_session(event, input)?;
	session.hooks = true;
	let paths = Paths::resolve().ok()?;
	let cfg = Config::load(&paths).ok();
	let mut c = sc_client::Client::connect(&paths, false, Duration::from_millis(300))
		.await
		.ok()?;
	c.request(&ApiRequest::Register {
		session: session.clone(),
	})
	.await
	.ok()?;
	if has(a.prompt_events(), event) {
		let client_ip = ["SSH_CONNECTION", "SSH_CLIENT"]
			.iter()
			.find_map(|k| std::env::var(k).ok()?.split_whitespace().next().map(String::from));
		let _ = c.request(&ApiRequest::Touch { client_ip }).await;
	}
	let node = match &cfg {
		Some(cfg) => cfg.name.clone(),
		None => sc_mcp::node_name(&paths, &mut c).await.ok()?,
	};
	let addr = SessionAddr {
		node,
		agent: session.agent.clone(),
		id: session.id.clone(),
	};
	let mut shown = None;
	// Only events that can carry text fetch (and so acknowledge) messages; others would lose them.
	if has(a.hook_events(), event) {
		let req = ApiRequest::Inbox {
			session: Some(addr.clone()),
			ack: true,
			wait_s: None,
		};
		if let Ok(ApiResponse::Messages { messages }) = c.request(&req).await
			&& !messages.is_empty()
		{
			let messages: Vec<_> = messages.iter().map(sc_mcp::with_attachments).collect();
			shown = a.hook_output(event, &messages);
		}
	}
	if has(a.stop_events(), event) && cfg.as_ref().is_some_and(|c| c.notify.on_agent_finish) {
		let folder = Path::new(&session.cwd)
			.file_name()
			.map(|f| f.to_string_lossy().into_owned());
		let notice = Notice {
			topic: "agent-finished".into(),
			title: session.name.clone().or(folder).unwrap_or_else(|| a.name().to_string()),
			body: "finished".into(),
			urgency: "normal".into(),
			icon: a.name().into(),
			session: Some(addr),
			cwd: session.cwd.clone(),
			..Default::default()
		};
		let _ = c
			.request(&ApiRequest::Notify {
				notice,
				route: Some("active".into()),
			})
			.await;
	}
	shown
}

/// An agent's own folder: `$VAR` when set, else `home/rel`.
fn agent_dir(home: &Path, var: &str, rel: &str) -> PathBuf {
	std::env::var_os(var)
		.filter(|v| !v.is_empty())
		.map_or_else(|| home.join(rel), PathBuf::from)
}

/// Where an agent keeps its hook and MCP config, and in what shape.
struct Files {
	/// The agent's folder (present = installed).
	dir: PathBuf,
	/// Hook config file (for Copilot: the folder of hook files).
	hooks: PathBuf,
	/// MCP config file, or the command that registers it.
	mcp: String,
}

fn files(agent: &str, home: &Path) -> Option<Files> {
	let f = |dir: PathBuf, hooks: &str, mcp: String| {
		Some(Files {
			hooks: dir.join(hooks),
			dir,
			mcp,
		})
	};
	match agent {
		"claude" => f(
			agent_dir(home, "CLAUDE_CONFIG_DIR", ".claude"),
			"settings.json",
			String::new(),
		),
		"codex" => {
			let d = agent_dir(home, "CODEX_HOME", ".codex");
			let mcp = d.join("config.toml").display().to_string();
			f(d, "hooks.json", mcp)
		}
		"copilot" => {
			let d = agent_dir(home, "COPILOT_HOME", ".copilot");
			let mcp = d.join("mcp-config.json").display().to_string();
			f(d, "hooks", mcp)
		}
		"cursor" => f(
			home.join(".cursor"),
			"hooks.json",
			home.join(".cursor/mcp.json").display().to_string(),
		),
		"vibe" => {
			let d = agent_dir(home, "VIBE_HOME", ".vibe");
			let mcp = d.join("config.toml").display().to_string();
			f(d, "hooks.toml", mcp)
		}
		"antigravity" => {
			let d = home.join(".gemini");
			let mcp = d.join("config/mcp_config.json").display().to_string();
			f(d, "config/hooks.json", mcp)
		}
		_ => None,
	}
}

fn command(agent: &str, event: &str) -> String {
	format!("shared-compute hook {agent} {event}")
}

/// Whether hook config `text` runs `command(agent, event)`, also through a quoted path such as
/// `"\"$HOME/.local/bin/shared-compute\" hook claude SessionStart"`.
fn registered(text: &str, agent: &str, event: &str) -> bool {
	text.replace(['\\', '"'], "").contains(&command(agent, event))
}

/// The hook config registering `events`, in the agent's format.
fn hook_snippet(agent: &str, events: &[&str], name: &str) -> String {
	let entries = |f: &dyn Fn(&str) -> Value| -> Value {
		Value::Object(events.iter().map(|e| (e.to_string(), json!([f(e)]))).collect())
	};
	let v = match agent {
		"claude" | "codex" => entries(&|e| {
			let mut hook = json!({"type": "command", "command": command(agent, e)});
			if agent == "claude" {
				hook["timeout"] = json!(5);
			}
			let mut group = json!({"hooks": [hook]});
			if e.contains("Tool") {
				group["matcher"] = json!("*");
			}
			group
		}),
		"copilot" => entries(&|e| json!({"type": "command", "bash": command(agent, e)})),
		"cursor" => entries(&|e| json!({"type": "command", "command": command(agent, e)})),
		"antigravity" => {
			let v = entries(&|e| json!({"type": "command", "command": command(agent, e), "timeout": 30}));
			return pretty(&json!({ name: v }));
		}
		"vibe" => {
			return events
				.iter()
				.map(|e| {
					format!(
						"[[hooks]]\nname = \"{name}-{e}\"\ntype = \"{e}\"\ncommand = \"{}\"\ntimeout = 5\n",
						command(agent, e)
					)
				})
				.collect::<Vec<_>>()
				.join("\n");
		}
		_ => return String::new(),
	};
	match agent {
		"copilot" | "cursor" => pretty(&json!({"version": 1, "hooks": v})),
		_ => pretty(&json!({"hooks": v})),
	}
}

fn pretty(v: &Value) -> String {
	serde_json::to_string_pretty(v).unwrap_or_default()
}

fn mcp_snippet(agent: &str) -> String {
	let server = json!({"command": "shared-compute", "args": ["mcp"]});
	match agent {
		"claude" => "claude mcp add -s user shared-compute -- shared-compute mcp".into(),
		"codex" => "[mcp_servers.shared-compute]\ncommand = \"shared-compute\"\nargs = [\"mcp\"]".into(),
		"vibe" => "[[mcp_servers]]\nname = \"shared-compute\"\ntransport = \"stdio\"\ncommand = \"shared-compute\"\nargs = [\"mcp\"]"
			.into(),
		"copilot" => pretty(&json!({"mcpServers": {"shared-compute": {
			"type": "local", "command": "shared-compute", "args": ["mcp"], "tools": ["*"]
		}}})),
		_ => pretty(&json!({"mcpServers": {"shared-compute": server}})),
	}
}

/// `integrate [AGENT...]`: print what registers the hooks and the MCP server, and where; edit nothing.
pub fn integrate(names: &[String]) -> Result<()> {
	let home = sc_config::home_dir()?;
	for n in names {
		if sc_agents::adapter(n).is_none() {
			bail!("unknown agent {n:?}; known: {}", sc_agents::agent_names().join(", "));
		}
	}
	let mut shown = 0;
	for a in sc_agents::adapters() {
		let name = a.name();
		let Some(f) = files(name, &home) else { continue };
		if !(names.is_empty() && f.dir.is_dir() || names.iter().any(|n| n == name)) {
			continue;
		}
		shown += 1;
		let hooks_at = if name == "copilot" {
			f.hooks.join("shared-compute.json")
		} else {
			f.hooks.clone()
		};
		let how = if name == "copilot" { "a new file" } else { "merge into" };
		println!(
			"== {name}\n\nHooks ({how} {}):\n\n{}\n",
			hooks_at.display(),
			hook_snippet(name, a.hook_events(), "shared-compute")
		);
		if !a.stop_events().is_empty() {
			let how = if name == "copilot" {
				"another new file"
			} else {
				"merge into the same file"
			};
			let at = if name == "copilot" {
				f.hooks.join("shared-compute-finish.json")
			} else {
				hooks_at
			};
			println!(
				"Optional finish notice (with `notify.on_agent_finish`; skip it where another notifier already reports \
				 finished turns; {how} {}):\n\n{}\n",
				at.display(),
				hook_snippet(name, a.stop_events(), "shared-compute-finish")
			);
		}
		if name == "claude" {
			println!("MCP server (run once):\n\n{}\n", mcp_snippet(name));
		} else {
			println!("MCP server (merge into {}):\n\n{}\n", f.mcp, mcp_snippet(name));
		}
	}
	if shown == 0 {
		println!(
			"no supported agent found here; name one to see its config: {}",
			sc_agents::agent_names().join(", ")
		);
	}
	Ok(())
}

/// The files that may register `agent`'s hooks, with their text; missing ones are left out. Copilot runs both the
/// files in its `hooks/` folder and the `hooks` of its `settings.json`.
fn hook_files(agent: &str, f: &Files) -> Vec<(PathBuf, String)> {
	let mut paths: Vec<PathBuf> = if f.hooks.is_dir() {
		std::fs::read_dir(&f.hooks)
			.into_iter()
			.flatten()
			.flatten()
			.map(|e| e.path())
			.collect()
	} else {
		vec![f.hooks.clone()]
	};
	if agent == "copilot" {
		paths.push(f.dir.join("settings.json"));
	}
	paths
		.into_iter()
		.filter_map(|p| std::fs::read_to_string(&p).ok().map(|t| (p, t)))
		.collect()
}

/// For `doctor`: each installed agent and how many of its hook events name `shared-compute hook`.
pub fn hook_report() -> Vec<(String, String)> {
	let Ok(home) = sc_config::home_dir() else { return vec![] };
	let mut out = Vec::new();
	for a in sc_agents::adapters() {
		let Some(f) = files(a.name(), &home) else { continue };
		if !f.dir.is_dir() {
			continue;
		}
		let found = hook_files(a.name(), &f);
		let text = found.iter().map(|(_, t)| t.as_str()).collect::<Vec<_>>().join("\n");
		// Where the registrations are, not where they could be.
		let at = found
			.iter()
			.filter(|(_, t)| a.hook_events().iter().any(|e| registered(t, a.name(), e)))
			.map(|(p, _)| p.display().to_string())
			.collect::<Vec<_>>()
			.join(", ");
		let count = |events: &[&str]| events.iter().filter(|e| registered(&text, a.name(), e)).count();
		let (got, want) = (count(a.hook_events()), a.hook_events().len());
		let mut state = match got {
			0 => format!("not registered (`shared-compute integrate {}`)", a.name()),
			n if n == want => format!("{n}/{want} events registered in {at}"),
			n => format!("{n}/{want} events registered in {at}: re-check with `integrate`"),
		};
		if !a.stop_events().is_empty() && count(a.stop_events()) > 0 {
			state.push_str(", finish notice on");
		}
		out.push((a.name().to_string(), state));
	}
	out
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn registered_sees_bare_and_quoted_commands() {
		assert!(registered(
			r#""command": "shared-compute hook claude SessionStart""#,
			"claude",
			"SessionStart"
		));
		let quoted = r#""command": "\"$HOME/.local/bin/shared-compute\" hook claude SessionStart 2>/dev/null || true""#;
		assert!(registered(quoted, "claude", "SessionStart"));
		assert!(registered(
			r#"command = "\"$HOME/.local/bin/shared-compute\" hook vibe post_tool""#,
			"vibe",
			"post_tool"
		));
		assert!(!registered(quoted, "claude", "PostToolUse"));
		assert!(!registered(quoted, "codex", "SessionStart"));
	}

	#[test]
	fn copilot_hooks_count_from_its_folder_and_its_settings() {
		let tmp = tempfile::tempdir().unwrap();
		let dir = tmp.path().join(".copilot");
		std::fs::create_dir(&dir).unwrap();
		let f = Files {
			hooks: dir.join("hooks"),
			dir: dir.clone(),
			mcp: String::new(),
		};
		let events = ["sessionStart", "userPromptSubmitted", "postToolUse"];
		let has = |agent: &str, e: &str| hook_files(agent, &f).iter().any(|(_, t)| registered(t, "copilot", e));
		// settings.json alone, no hooks folder, with the quoted command form.
		let settings = json!({"showReasoning": true, "hooks": {"sessionStart": [{"type": "command",
			"bash": "\"$HOME/.local/bin/shared-compute\" hook copilot sessionStart 2>/dev/null || true"}]}});
		std::fs::write(dir.join("settings.json"), pretty(&settings)).unwrap();
		assert!(has("copilot", "sessionStart"));
		assert!(!has("copilot", "postToolUse"));
		assert!(!has("cursor", "sessionStart"), "only Copilot reads its settings.json");
		// Plus a file in the hooks folder: both count.
		std::fs::create_dir(&f.hooks).unwrap();
		std::fs::write(
			f.hooks.join("shared-compute.json"),
			hook_snippet("copilot", &events[1..], "shared-compute"),
		)
		.unwrap();
		assert!(events.iter().all(|e| has("copilot", e)));
		assert_eq!(hook_files("copilot", &f).len(), 2);
	}

	#[test]
	fn snippets_parse_and_name_every_event() {
		for a in sc_agents::adapters() {
			let name = a.name();
			let s = hook_snippet(name, a.hook_events(), "shared-compute");
			for e in a.hook_events() {
				assert!(s.contains(&command(name, e)), "{name}: {s}");
			}
			if name == "vibe" {
				assert!(s.parse::<toml::Table>().is_ok(), "{s}");
			} else {
				let v: Value = serde_json::from_str(&s).unwrap();
				assert!(v.is_object());
			}
			let m = mcp_snippet(name);
			assert!(m.contains("shared-compute") && m.contains("mcp"), "{m}");
		}
		let claude = hook_snippet("claude", &["SessionStart", "PostToolUse"], "x");
		let v: Value = serde_json::from_str(&claude).unwrap();
		assert_eq!(v["hooks"]["PostToolUse"][0]["matcher"], "*");
		assert!(v["hooks"]["SessionStart"][0].get("matcher").is_none());
	}
}
