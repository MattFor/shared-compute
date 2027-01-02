//! Agent integration: the `hook` entry point, `integrate` (print each agent's hook and MCP entries, or merge them
//! into its config files), the registration check `doctor` prints, and `skill`. What each agent's entries look like
//! and where they go is described once, in `files_in` and the `add_*` functions, and all three use it.

use anyhow::{Context, Result, bail};
use edit::{Doc, Format, Json};
use sc_agents::AgentAdapter;
use sc_config::{Config, Paths};
use sc_proto::api::{Activity, ApiRequest, ApiResponse};
use sc_proto::{Notice, SessionAddr};
use serde_json::Value;
use std::ffi::OsString;
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

mod edit;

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
	let (pid, pane, reason) = sc_agents::hook_agent(a, &session.cwd);
	session.pid = pid;
	let paths = Paths::resolve().ok()?;
	let cfg = Config::load(&paths).ok();
	let mut c = sc_client::Client::connect(&paths, false, Duration::from_millis(300))
		.await
		.ok()?;
	// Only events that can carry text ask for the pressure hint (and so use its slot).
	let shows = has(a.hook_events(), event);
	// Said by the prompt's text; when and where they typed, by the session's terminal.
	let person = has(a.prompt_events(), event) && sc_agents::person_prompt(input);
	let typed = person.then(|| sc_agents::last_key(pid, pane.as_ref())).flatten();
	let (hint, notes, workspace) = match c
		.request(&ApiRequest::Register {
			session: session.clone(),
			activity: a.activity(event),
			pane,
			hint: shows.then(|| sc_agents::subagent(input).unwrap_or_default()),
			// One bit, never the prompt.
			person,
			notes: shows,
			reason,
			model: sc_agents::hook_model(a.name(), input),
			background: sc_agents::background_work(a.name(), input),
			worked: sc_agents::worked(a, event, input),
		})
		.await
		.ok()?
	{
		ApiResponse::Hint { line } => (Some(line), Vec::new(), Vec::new()),
		ApiResponse::Registered { hint, notes, workspace } => (hint, notes, workspace),
		_ => (None, Vec::new(), Vec::new()),
	};
	if let Some((age_ms, client_ip)) = typed {
		let _ = c.request(&ApiRequest::Touch { client_ip, age_ms }).await;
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
	if shows {
		let req = ApiRequest::Inbox {
			session: Some(addr.clone()),
			ack: true,
			wait_s: None,
		};
		let messages = match c.request(&req).await {
			Ok(ApiResponse::Messages { messages }) if !messages.is_empty() => Some(sc_agents::messages_text(&messages)),
			_ => None,
		};
		// The hint first: this node's own line, never inside a message's wrapper.
		let notes = (!notes.is_empty()).then(|| sc_agents::notes_text(&notes));
		let workspace = (!workspace.is_empty()).then(|| workspace.join("\n"));
		let text: Vec<String> = hint.into_iter().chain(notes).chain(workspace).chain(messages).collect();
		if !text.is_empty() {
			shown = a.context_output(event, &text.join("\n\n"));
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

/// Longest wait a waiter asks for. Its hook's `timeout` ([`WAITER_TIMEOUT_S`]) is longer, so it ends by itself first.
const WAITER_WAIT_S: u64 = 7 * 24 * 3600;
/// The `timeout` a waiter's hook is registered with (Claude Code ends the hook then, silently).
const WAITER_TIMEOUT_S: u64 = WAITER_WAIT_S + 3600;
/// Longest pause between two tries to reach a daemon that went away (a restart).
const WAITER_RETRY: Duration = Duration::from_secs(5);

/// `shared-compute hook AGENT EVENT+wait`: a native wake waiter (DESIGN.md, Agents, Wake), run by the agent's
/// background hook. Exits 2 with the wrapped messages on stderr when the daemon wakes the session; else exits 0.
pub fn waiter(agent: &str, event: &str) -> ! {
	std::panic::set_hook(Box::new(|_| {}));
	let woken = std::panic::catch_unwind(|| waiter_run(agent, event)).ok().flatten();
	std::process::exit(if woken.is_some() { 2 } else { 0 });
}

fn waiter_run(agent: &str, event: &str) -> Option<()> {
	let at_ms = sc_proto::now_ms();
	let a = sc_agents::adapter(agent).filter(|a| has(a.wake_events(), event))?;
	let (tx, rx) = std::sync::mpsc::channel();
	std::thread::spawn(move || {
		let mut buf = Vec::new();
		let _ = std::io::stdin().take(8 << 20).read_to_end(&mut buf);
		let _ = tx.send(buf);
	});
	let json: Value = serde_json::from_slice(&rx.recv_timeout(HOOK_BUDGET / 2).ok()?).ok()?;
	if json.get("cursor_version").is_some() {
		return None;
	}
	let activity = a.activity(event).filter(|x| *x != Activity::Working)?;
	let background = sc_agents::background_work(a.name(), &json);
	// Compaction may run mid-turn: no wake from it.
	if activity == Activity::Started && json.get("source").and_then(Value::as_str) == Some("compact") {
		return None;
	}
	let mut session = a.hook_session(event, &json)?;
	// Another agent may run these hooks without running them in the background: then every stop would wait here. So
	// only a real process of this agent, whose own session record names this session, is waited for.
	let pid = sc_agents::agent_pid(a.as_ref())?;
	// A headless Claude Code would wait for the waiter before its turn and before it exits.
	(a.name() == "claude" && !sc_agents::claude_headless(pid)).then_some(())?;
	let home = sc_config::home_dir().ok()?;
	// At start Claude Code may still be writing its session record (measured), so a start waiter reads it for up
	// to 2 s, the time the start hook needs to mark read what it showed first.
	let start = Instant::now();
	let delay = Duration::from_secs(if activity == Activity::Started { 2 } else { 0 });
	while !sc_agents::claude_interactive(pid, &home, &session.id) {
		(start.elapsed() < delay).then_some(())?;
		std::thread::sleep(Duration::from_millis(100));
	}
	std::thread::sleep(delay.saturating_sub(start.elapsed()));
	(session.pid, session.hooks) = (Some(pid), true);
	// A Claude Code too old to run this hook in the background would wait on it, up to a week.
	let in_background = activity != Activity::Stopped || sc_agents::claude_hook_in_background(pid, &home);
	let rt = tokio::runtime::Builder::new_current_thread()
		.enable_all()
		.build()
		.ok()?;
	rt.block_on(async {
		let paths = Paths::resolve().ok()?;
		if !in_background {
			// Said once to the daemon, which logs it and shows it in `doctor`.
			let mut c = sc_client::Client::connect(&paths, false, Duration::from_millis(300))
				.await
				.ok()?;
			let _ = c.request(&ApiRequest::WaiterForeground { session, at_ms }).await;
			return None;
		}
		let end = Instant::now() + Duration::from_secs(WAITER_WAIT_S);
		let mut pause = Duration::from_secs(1);
		let mut reached = false;
		// A daemon that goes away (a restart) is waited for, never started from here; `End` always ends the waiter.
		// One that was never there ends it at once: else every stop with no daemon would leave a waiter behind.
		let (mut c, messages, note) = loop {
			let left = end.saturating_duration_since(Instant::now());
			(!left.is_zero()).then_some(())?;
			let c = sc_client::Client::connect(&paths, false, Duration::from_millis(300)).await;
			reached |= c.is_ok();
			reached.then_some(())?;
			if let Ok(mut c) = c {
				let req = ApiRequest::Waiter {
					pane: sc_agents::tmux_pane(Some(pid)),
					session: session.clone(),
					activity,
					wait_s: left.as_secs().max(1),
					at_ms,
					background,
				};
				match c.request(&req).await {
					Ok(ApiResponse::Woken { messages, note }) => break (c, messages, note),
					Ok(_) => return None,
					Err(_) => pause = Duration::from_secs(1),
				}
			}
			tokio::time::sleep(pause.min(left)).await;
			pause = (pause * 2).min(WAITER_RETRY);
			// A session that ended, or that `/clear` replaced, needs no waiter.
			sc_agents::claude_interactive(pid, &home, &session.id).then_some(())?;
		};
		if messages.is_empty() {
			return None;
		}
		let text = sc_agents::messages_text(&messages);
		let text = note.map_or_else(
			|| text.clone(),
			|n| format!("{}\n\n{text}", sc_config::text::one_line(&n, 1000)),
		);
		let mut err = std::io::stderr();
		err.write_all(text.as_bytes()).ok()?;
		err.flush().ok()?;
		// Marked read only once printed: a waiter killed before this leaves them for the next hook event.
		let ack = ApiRequest::Ack {
			session: SessionAddr {
				node: String::new(),
				agent: session.agent,
				id: session.id,
			},
			ids: messages.iter().map(|m| m.id).collect(),
		};
		// Exit 2 (wake) only for messages this waiter marked: a hook that showed them first keeps them its own.
		matches!(c.request(&ack).await, Ok(ApiResponse::Messages { messages }) if !messages.is_empty()).then_some(())
	})
}

/// The agent skill, embedded at build time. The plugin's `skills/shared-compute/SKILL.md` is the same text (a test
/// checks); this copy sits in the crate so the published crate builds.
pub const SKILL: &str = include_str!("../SKILL.md");

/// The name of the server, the hook entries and the skill in every agent's config.
const NAME: &str = "shared-compute";

/// An agent's own folder: `$VAR` when set, else `home/rel`.
fn agent_dir(home: &Path, env: &dyn Fn(&str) -> Option<OsString>, var: &str, rel: &str) -> PathBuf {
	env(var)
		.filter(|v| !v.is_empty())
		.map_or_else(|| home.join(rel), PathBuf::from)
}

/// How an agent registers an MCP server.
enum Mcp {
	/// An entry in this file, whose format the agent documents.
	File(PathBuf, Format),
	/// Only through the agent's own CLI: the command, and the file it writes (read by `doctor`) when known.
	Command(&'static str, Option<PathBuf>),
}

/// Where an agent keeps its hook, MCP and skill config, and in what shape.
struct Files {
	/// The agent's folder (present = installed).
	dir: PathBuf,
	/// The file `integrate` writes the hooks into.
	hooks: PathBuf,
	/// The file for the optional finish notice: `hooks`, or for Copilot a file of its own.
	finish: PathBuf,
	/// The format of both hook files.
	format: Format,
	/// How the MCP server is registered.
	mcp: Mcp,
	/// The agent's own skills folder, where known.
	skills: Option<PathBuf>,
}

impl Files {
	/// Every file the agent reads hooks from: `hooks`, or for Copilot each file of its hooks folder and the `hooks`
	/// of its `settings.json`.
	fn sources(&self, agent: &str) -> Vec<PathBuf> {
		if agent != "copilot" {
			return vec![self.hooks.clone()];
		}
		let folder = self.hooks.parent().map(Path::to_path_buf).unwrap_or_default();
		let mut paths: Vec<PathBuf> = std::fs::read_dir(&folder)
			.into_iter()
			.flatten()
			.flatten()
			.map(|e| e.path())
			.collect();
		paths.sort();
		paths.push(self.dir.join("settings.json"));
		paths
	}
}

fn files(agent: &str, home: &Path) -> Option<Files> {
	files_in(agent, home, &|k| std::env::var_os(k))
}

/// `files` with the environment given (tests pass an empty one).
fn files_in(agent: &str, home: &Path, env: &dyn Fn(&str) -> Option<OsString>) -> Option<Files> {
	let f = |dir: PathBuf, hooks: &str, format: Format, mcp: Mcp, skills: Option<&str>| {
		Some(Files {
			hooks: dir.join(hooks),
			finish: dir.join(hooks),
			format,
			mcp,
			skills: skills.map(|s| dir.join(s)),
			dir,
		})
	};
	match agent {
		"claude" => {
			let set = env("CLAUDE_CONFIG_DIR").filter(|v| !v.is_empty());
			// Claude Code keeps user-scope MCP servers in its own state file.
			let state = set
				.as_ref()
				.map_or_else(|| home.join(".claude.json"), |d| Path::new(d).join(".claude.json"));
			let mcp = Mcp::Command(
				"claude mcp add -s user shared-compute -- shared-compute mcp",
				Some(state),
			);
			let dir = agent_dir(home, env, "CLAUDE_CONFIG_DIR", ".claude");
			f(dir, "settings.json", Format::Json, mcp, Some("skills"))
		}
		"codex" => {
			let d = agent_dir(home, env, "CODEX_HOME", ".codex");
			let mcp = Mcp::File(d.join("config.toml"), Format::Toml);
			f(d, "hooks.json", Format::Json, mcp, Some("skills"))
		}
		"copilot" => {
			let d = agent_dir(home, env, "COPILOT_HOME", ".copilot");
			let mcp = Mcp::File(d.join("mcp-config.json"), Format::Json);
			let mut files = f(d, "hooks/shared-compute.json", Format::Json, mcp, Some("skills"))?;
			files.finish = files.dir.join("hooks/shared-compute-finish.json");
			Some(files)
		}
		"cursor" => {
			let d = home.join(".cursor");
			let mcp = Mcp::File(d.join("mcp.json"), Format::Json);
			f(d, "hooks.json", Format::Json, mcp, None)
		}
		"vibe" => {
			let d = agent_dir(home, env, "VIBE_HOME", ".vibe");
			let mcp = Mcp::File(d.join("config.toml"), Format::Toml);
			f(d, "hooks.toml", Format::Toml, mcp, Some("skills"))
		}
		"antigravity" => {
			let d = home.join(".gemini");
			let state = Some(d.join("config/mcp_config.json"));
			let mcp = Mcp::Command("agy mcp add shared-compute shared-compute mcp", state);
			f(d, "config/hooks.json", Format::Json, mcp, Some("config/skills"))
		}
		_ => None,
	}
}

/// The skills folder several agents read besides their own (Codex, Copilot and Vibe).
fn shared_skills(home: &Path) -> PathBuf {
	home.join(".agents/skills")
}

/// What a hook entry runs.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Runs {
	/// `shared-compute hook AGENT EVENT`.
	Hook,
	/// `shared-compute hook AGENT EVENT+wait`, in the background (Agents, Wake). A binary older than the waiter runs
	/// it as a hook for an event it does not know: a silent exit 0, never a wake.
	Waiter,
}

#[cfg(test)]
fn command(agent: &str, event: &str) -> String {
	run_command(Runs::Hook, agent, event)
}

fn run_command(runs: Runs, agent: &str, event: &str) -> String {
	let wait = match runs {
		Runs::Hook => "",
		Runs::Waiter => WAIT,
	};
	format!("shared-compute hook {agent} {event}{wait}")
}

/// The end of a waiter's event name.
pub const WAIT: &str = "+wait";

/// Whether hook config `text` runs `command(agent, event)`, also through a quoted path such as
/// `"\"$HOME/.local/bin/shared-compute\" hook claude SessionStart"`, and not as the start of a longer event name.
fn registered(text: &str, agent: &str, event: &str) -> bool {
	runs(text, Runs::Hook, agent, event)
}

/// [`registered`] for what `r` runs.
fn runs(text: &str, r: Runs, agent: &str, event: &str) -> bool {
	let flat = text.replace(['\\', '"'], "");
	let cmd = run_command(r, agent, event);
	flat.match_indices(&cmd).any(|(i, _)| {
		flat[i + cmd.len()..]
			.chars()
			.next()
			.is_none_or(|c| !(c.is_alphanumeric() || c == '_' || c == '+'))
	})
}

/// The one entry that registers `event` in a JSON hook file of `agent`.
fn hook_entry(agent: &str, event: &str, r: Runs) -> Json {
	let cmd = Json::from(run_command(r, agent, event));
	match agent {
		"claude" | "codex" => {
			let mut hook = vec![("type".to_string(), "command".into()), ("command".to_string(), cmd)];
			if r == Runs::Waiter {
				// In the background; the summary and message only label the woken text (Claude Code's own fields).
				hook.push(("timeout".into(), Json::Num(WAITER_TIMEOUT_S.into())));
				hook.push(("asyncRewake".into(), Json::Bool(true)));
				hook.push((
					"rewakeSummary".into(),
					"shared-compute: a message from another agent".into(),
				));
				hook.push((
					"rewakeMessage".into(),
					"shared-compute woke this session for a message from another agent:".into(),
				));
			} else if agent == "claude" {
				hook.push(("timeout".into(), 5.into()));
			}
			let hooks = Json::Arr(vec![Json::Obj(hook)]);
			if event.contains("Tool") {
				Json::obj([("matcher", "*".into()), ("hooks", hooks)])
			} else {
				Json::obj([("hooks", hooks)])
			}
		}
		"copilot" => Json::obj([("type", "command".into()), ("bash", cmd)]),
		"antigravity" => Json::obj([("type", "command".into()), ("command", cmd), ("timeout", 30.into())]),
		_ => Json::obj([("type", "command".into()), ("command", cmd)]),
	}
}

/// Append `entry` to the list at `path` in `root`, making the objects and the list on the way when missing.
fn push_json(root: &mut Vec<(String, Json)>, path: &[&str], entry: Json) -> Result<()> {
	let Some((last, objects)) = path.split_last() else {
		bail!("no place given");
	};
	let mut cur = root;
	for (i, k) in objects.iter().enumerate() {
		cur = edit::member(cur, k, || Json::Obj(vec![]))
			.as_obj_mut()
			.with_context(|| format!("`{}` is not an object", path[..=i].join(".")))?;
	}
	edit::member(cur, last, || Json::Arr(vec![]))
		.as_arr_mut()
		.with_context(|| format!("`{}` is not a list", path.join(".")))?
		.push(entry);
	Ok(())
}

/// Append `entry` to the array of tables `key`, or to an inline array of tables written `key = [...]`.
fn push_toml(doc: &mut toml_edit::DocumentMut, key: &str, entry: toml_edit::Table) -> Result<()> {
	match doc.get_mut(key) {
		None => {
			let mut list = toml_edit::ArrayOfTables::new();
			list.push(entry);
			doc.insert(key, toml_edit::Item::ArrayOfTables(list));
		}
		Some(toml_edit::Item::ArrayOfTables(list)) => list.push(entry),
		Some(toml_edit::Item::Value(toml_edit::Value::Array(list))) => list.push(entry.into_inline_table()),
		Some(_) => bail!("`{key}` is not a list of tables"),
	}
	Ok(())
}

/// The tables in the TOML list `key` (either form), for reading.
fn toml_list<'a>(doc: &'a toml_edit::DocumentMut, key: &str) -> Vec<&'a dyn toml_edit::TableLike> {
	match doc.get(key) {
		Some(toml_edit::Item::ArrayOfTables(list)) => list.iter().map(|t| t as &dyn toml_edit::TableLike).collect(),
		Some(toml_edit::Item::Value(toml_edit::Value::Array(list))) => list
			.iter()
			.filter_map(|v| v.as_inline_table().map(|t| t as &dyn toml_edit::TableLike))
			.collect(),
		_ => vec![],
	}
}

/// Hook events, what their entries run, and the name the entries carry where the format has names.
#[derive(Clone, Copy)]
struct HookSet<'a> {
	events: &'a [&'a str],
	runs: Runs,
	name: &'a str,
}

/// `events` running `hook`, in entries named `name`.
fn hook_set<'a>(events: &'a [&'a str], name: &'a str) -> HookSet<'a> {
	HookSet {
		events,
		runs: Runs::Hook,
		name,
	}
}

/// What `integrate` registers for `a` by default: the hook events; the waiters of a `native` wake; and the stop
/// events of an agent with `keys`, whose daemon must learn when a session is idle.
fn main_sets(a: &dyn AgentAdapter) -> Vec<HookSet<'static>> {
	let mut sets = vec![hook_set(a.hook_events(), NAME)];
	if !a.wake_events().is_empty() {
		sets.push(HookSet {
			events: a.wake_events(),
			runs: Runs::Waiter,
			name: NAME,
		});
	}
	if a.prompt_marker().is_some() {
		sets.push(hook_set(a.stop_events(), NAME));
	}
	sets
}

/// Add `agent`'s entries for `set` to `doc` (one hook file), skipping those `done` says are registered. Returns
/// what was added; errs when the file's shape is not the one the agent documents, having changed nothing.
fn add_hooks(agent: &str, doc: &mut Doc, set: &HookSet, done: &dyn Fn(Runs, &str) -> bool) -> Result<Vec<String>> {
	let (r, name) = (set.runs, set.name);
	let todo: Vec<&str> = set.events.iter().copied().filter(|e| !done(r, e)).collect();
	match doc {
		Doc::Toml(d) => {
			let mut copy = d.clone();
			for e in &todo {
				let mut t = toml_edit::Table::new();
				t["name"] = toml_edit::value(format!("{name}-{e}"));
				t["type"] = toml_edit::value(*e);
				t["command"] = toml_edit::value(run_command(r, agent, e));
				t["timeout"] = toml_edit::value(5);
				push_toml(&mut copy, "hooks", t)?;
			}
			*d = copy;
		}
		Doc::Json(v) => {
			let mut copy = v.clone();
			let root = copy.as_obj_mut().context("the top level is not an object")?;
			if matches!(agent, "copilot" | "cursor") && root.is_empty() {
				root.push(("version".into(), 1.into()));
			}
			for e in &todo {
				let path: [&str; 2] = if agent == "antigravity" {
					[name, e]
				} else {
					["hooks", e]
				};
				push_json(root, &path, hook_entry(agent, e, r))?;
			}
			*v = copy;
		}
	}
	let label = |e: &&str| match r {
		Runs::Hook => e.to_string(),
		Runs::Waiter => format!("{e} (wake waiter)"),
	};
	Ok(todo.iter().map(label).collect())
}

/// What adding the MCP server found.
#[derive(Debug, PartialEq, Eq)]
enum Added {
	/// The entry was added.
	New,
	/// Ours was there already.
	Present,
	/// An entry with our name is there and runs something else; it was left alone.
	Differs,
}

/// The MCP server entry in a JSON MCP file of `agent`.
fn mcp_entry(agent: &str) -> Json {
	let args = || Json::Arr(vec!["mcp".into()]);
	match agent {
		"copilot" => Json::obj([
			("type", "local".into()),
			("command", "shared-compute".into()),
			("args", args()),
			("tools", Json::Arr(vec!["*".into()])),
		]),
		// Cursor's field table marks `type` as required, though its examples leave it out.
		"cursor" => Json::obj([
			("type", "stdio".into()),
			("command", "shared-compute".into()),
			("args", args()),
		]),
		_ => Json::obj([("command", "shared-compute".into()), ("args", args())]),
	}
}

/// Whether a TOML server entry runs `shared-compute mcp`.
fn toml_is_ours(t: &dyn toml_edit::TableLike) -> bool {
	let args: Vec<&str> = t
		.get("args")
		.and_then(|a| a.as_array())
		.map(|a| a.iter().filter_map(|v| v.as_str()).collect())
		.unwrap_or_default();
	t.get("command").and_then(|c| c.as_str()) == Some("shared-compute") && args == ["mcp"]
}

/// Add the MCP server to `doc` (`agent`'s MCP file) unless an entry of that name is there.
fn add_mcp(agent: &str, doc: &mut Doc) -> Result<Added> {
	match doc {
		Doc::Json(v) => {
			let mut copy = v.clone();
			let root = copy.as_obj_mut().context("the top level is not an object")?;
			let servers = edit::member(root, "mcpServers", || Json::Obj(vec![]));
			let ours = |s: &Json| {
				s.get("command").and_then(Json::as_str) == Some("shared-compute")
					&& s.get("args") == Some(&Json::Arr(vec!["mcp".into()]))
			};
			match servers.get(NAME) {
				Some(s) if ours(s) => return Ok(Added::Present),
				Some(_) => return Ok(Added::Differs),
				None => {}
			}
			servers
				.as_obj_mut()
				.context("`mcpServers` is not an object")?
				.push((NAME.into(), mcp_entry(agent)));
			*v = copy;
			Ok(Added::New)
		}
		Doc::Toml(d) if agent == "vibe" => {
			if let Some(t) = toml_list(d, "mcp_servers")
				.into_iter()
				.find(|t| t.get("name").and_then(|n| n.as_str()) == Some(NAME))
			{
				return Ok(if toml_is_ours(t) {
					Added::Present
				} else {
					Added::Differs
				});
			}
			let mut t = toml_edit::Table::new();
			t["name"] = toml_edit::value(NAME);
			t["transport"] = toml_edit::value("stdio");
			t["command"] = toml_edit::value("shared-compute");
			t["args"] = toml_edit::value(toml_edit::Array::from_iter(["mcp"]));
			push_toml(d, "mcp_servers", t)?;
			Ok(Added::New)
		}
		Doc::Toml(d) => {
			let mut server = toml_edit::Table::new();
			server["command"] = toml_edit::value("shared-compute");
			server["args"] = toml_edit::value(toml_edit::Array::from_iter(["mcp"]));
			match d.get_mut("mcp_servers") {
				None => {
					let mut servers = toml_edit::Table::new();
					servers.set_implicit(true);
					servers.insert(NAME, toml_edit::Item::Table(server));
					d.insert("mcp_servers", toml_edit::Item::Table(servers));
					Ok(Added::New)
				}
				Some(item) => {
					let servers = item.as_table_like_mut().context("`mcp_servers` is not a table")?;
					if let Some(s) = servers.get(NAME) {
						let ours = s.as_table_like().is_some_and(toml_is_ours);
						return Ok(if ours { Added::Present } else { Added::Differs });
					}
					if servers.is_dotted() || item.is_inline_table() {
						bail!("`mcp_servers` is written inline or with dotted keys");
					}
					item.as_table_mut()
						.context("`mcp_servers` is not a table")?
						.insert(NAME, toml_edit::Item::Table(server));
					Ok(Added::New)
				}
			}
		}
	}
}

/// The hook config registering `events`, in the agent's format, as a new file would hold it.
fn hook_snippet(agent: &str, format: Format, sets: &[HookSet]) -> String {
	let mut doc = Doc::empty(format);
	for set in sets {
		if add_hooks(agent, &mut doc, set, &|_, _| false).is_err() {
			return String::new();
		}
	}
	doc.render("").unwrap_or_default().trim_end().to_string()
}

/// What registers the MCP server: the entry for its file, or the agent's command.
fn mcp_snippet(agent: &str, mcp: &Mcp) -> String {
	match mcp {
		Mcp::Command(cmd, _) => (*cmd).to_string(),
		Mcp::File(_, format) => {
			let mut doc = Doc::empty(*format);
			match add_mcp(agent, &mut doc) {
				Ok(_) => doc.render("").unwrap_or_default().trim_end().to_string(),
				Err(_) => String::new(),
			}
		}
	}
}

/// The agent's own command that registers the MCP server, where it has one and the file edit is preferred.
fn mcp_command(agent: &str) -> Option<&'static str> {
	match agent {
		"codex" => Some("codex mcp add shared-compute -- shared-compute mcp"),
		"copilot" => Some("copilot mcp add shared-compute -- shared-compute mcp"),
		"vibe" => Some("vibe mcp add shared-compute --transport stdio --command shared-compute --arg mcp"),
		_ => None,
	}
}

/// This repository's Claude Code plugin, from its own marketplace.
const PLUGIN: &str = "shared-compute@shared-compute";

/// [`PLUGIN`] when Claude Code's user settings enable it. A plugin of the same name from another marketplace does not
/// count: it is not this one.
fn claude_plugin(settings: &Path) -> Option<String> {
	let v: Value = serde_json::from_str(&std::fs::read_to_string(settings).ok()?).ok()?;
	let on = v.get("enabledPlugins")?.get(PLUGIN)?.as_bool() == Some(true);
	on.then(|| PLUGIN.to_string())
}

/// The commands in hook config `text` that run `shared-compute hook AGENT EVENT` for one of `events`, as written
/// (the string around each, with JSON or TOML escapes undone) and with the event shown as `EVENT`; each once.
fn found_commands(text: &str, agent: &str, events: &[&str]) -> Vec<String> {
	let unescaped = |i: usize| text[..i].chars().rev().take_while(|c| *c == '\\').count() % 2 == 0;
	let mut out: Vec<String> = Vec::new();
	for e in events {
		let needle = format!("hook {agent} {e}");
		for (i, _) in text.match_indices(&needle) {
			let end = i + needle.len();
			if text[end..]
				.chars()
				.next()
				.is_some_and(|c| c.is_alphanumeric() || c == '_')
			{
				continue;
			}
			let line = text[..i].rfind('\n').map_or(0, |n| n + 1);
			let line_end = text[end..].find('\n').map_or(text.len(), |n| end + n);
			let start = text[line..i]
				.char_indices()
				.rev()
				.find(|&(j, c)| c == '"' && unescaped(line + j))
				.map_or(line, |(j, _)| line + j + 1);
			let stop = text[end..line_end]
				.char_indices()
				.find(|&(j, c)| c == '"' && unescaped(end + j))
				.map_or(line_end, |(j, _)| end + j);
			let cmd = format!("{}hook {agent} EVENT{}", &text[start..i], &text[end..stop]);
			let cmd = cmd.trim().replace("\\\"", "\"").replace("\\\\", "\\");
			let cmd = sc_config::text::one_line(&cmd, 300);
			if !out.contains(&cmd) {
				out.push(cmd);
			}
		}
	}
	out
}

/// What `integrate` does with the entries.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Mode {
	/// Print them and where they go; edit nothing.
	Print,
	/// Print the diff `Write` would apply.
	DryRun,
	/// Merge them into the files.
	Write,
}

fn extra_files(agent: &str, home: &Path) -> Vec<Files> {
	let dirs = match agent {
		"claude" => sc_agents::agent_dirs(home, "claude", "CLAUDE_CONFIG_DIR", ".claude"),
		"codex" => sc_agents::agent_dirs(home, "codex", "CODEX_HOME", ".codex"),
		"copilot" => sc_agents::agent_dirs(home, "copilot", "COPILOT_HOME", ".copilot"),
		"cursor" => sc_agents::agent_dirs(home, "cursor", "GROK_HOME", ".grok"),
		"vibe" => sc_agents::agent_dirs(home, "vibe", "VIBE_HOME", ".vibe"),
		"antigravity" => sc_agents::agent_dirs(home, "antigravity", "ANTIGRAVITY_GEMINI_DIR", ".gemini"),
		_ => return Vec::new(),
	};
	dirs.into_iter()
		.skip(1)
		.filter(|d| d.is_dir())
		.filter_map(|d| {
			let (hooks, finish, format, mcp, skills) = match agent {
				"claude" => (
					d.join("settings.json"),
					d.join("settings.json"),
					Format::Json,
					Mcp::Command(
						"claude mcp add -s user shared-compute -- shared-compute mcp",
						Some(d.join(".claude.json")),
					),
					Some(d.join("skills")),
				),
				"codex" => (
					d.join("hooks.json"),
					d.join("hooks.json"),
					Format::Json,
					Mcp::File(d.join("config.toml"), Format::Toml),
					Some(d.join("skills")),
				),
				"copilot" => (
					d.join("hooks/shared-compute.json"),
					d.join("hooks/shared-compute-finish.json"),
					Format::Json,
					Mcp::File(d.join("mcp-config.json"), Format::Json),
					Some(d.join("skills")),
				),
				"cursor" => (
					d.join("cursor/hooks.json"),
					d.join("cursor/hooks.json"),
					Format::Json,
					Mcp::File(d.join("config.toml"), Format::Toml),
					None,
				),
				"vibe" => (
					d.join("hooks.toml"),
					d.join("hooks.toml"),
					Format::Toml,
					Mcp::File(d.join("config.toml"), Format::Toml),
					Some(d.join("skills")),
				),
				"antigravity" => (
					d.join("config/hooks.json"),
					d.join("config/hooks.json"),
					Format::Json,
					Mcp::Command(
						"agy mcp add shared-compute shared-compute mcp",
						Some(d.join("config/mcp_config.json")),
					),
					Some(d.join("config/skills")),
				),
				_ => return None,
			};
			Some(Files {
				dir: d,
				hooks,
				finish,
				format,
				mcp,
				skills,
			})
		})
		.collect()
}

/// `integrate [AGENT...]`: print what registers the hooks and the MCP server and where, or (`--dry-run`,
/// `--write`) merge it into each agent's files. Exit 1 when a file needs merging by hand.
pub fn integrate(paths: &Paths, names: &[String], mode: Mode, finish: bool) -> Result<i32> {
	let home = sc_config::home_dir()?;
	for n in names {
		if sc_agents::adapter(n).is_none() {
			bail!("unknown agent {n:?}; known: {}", sc_agents::agent_names().join(", "));
		}
	}
	let installed: Vec<&'static str> = sc_agents::agent_names()
		.into_iter()
		.filter(|a| files(a, &home).is_some_and(|f| f.dir.is_dir()))
		.collect();
	if mode == Mode::Write && names.is_empty() {
		let list = if installed.is_empty() {
			"none found here".to_string()
		} else {
			format!("installed here: {}", installed.join(", "))
		};
		bail!("name the agents to write, such as `shared-compute integrate --write claude` ({list})");
	}
	let backups = paths.state_dir.join("backups");
	let mut shown = 0;
	let mut code = 0;
	for a in sc_agents::adapters() {
		let name = a.name();
		let Some(f) = files(name, &home) else { continue };
		if !(names.is_empty() && f.dir.is_dir() || names.iter().any(|n| n == name)) {
			continue;
		}
		shown += 1;
		if mode == Mode::Print {
			print_agent(a.as_ref(), &f);
		} else {
			if !merge_agent(a.as_ref(), &f, mode, finish, &backups)? {
				code = 1;
			}
			for ef in extra_files(name, &home) {
				if !merge_agent(a.as_ref(), &ef, mode, finish, &backups)? {
					code = 1;
				}
			}
		}
	}
	if shown == 0 {
		println!(
			"no supported agent found here; name one to see its config: {}",
			sc_agents::agent_names().join(", ")
		);
	}
	Ok(code)
}

fn print_agent(a: &dyn AgentAdapter, f: &Files) {
	let name = a.name();
	let how = if name == "copilot" { "a new file" } else { "merge into" };
	println!(
		"== {name}\n\nHooks ({how} {}):\n\n{}\n",
		f.hooks.display(),
		hook_snippet(name, f.format, &main_sets(a))
	);
	if !a.wake_events().is_empty() {
		println!(
			"The `waiter` entries run in the background and wake an idle session when a message arrives ([wake] native).\n"
		);
	}
	if a.prompt_marker().is_some() {
		println!(
			"The stop hook tells shared-compute when a session is idle, for [wake] keys (off until the agent is named \
			 there). With `notify.on_agent_finish` it also sends the finish notice.\n"
		);
	} else if !a.stop_events().is_empty() {
		let how = if name == "copilot" {
			"another new file"
		} else {
			"merge into the same file"
		};
		println!(
			"Optional finish notice (with `notify.on_agent_finish`; skip it where another notifier already reports \
			 finished turns; {how} {}):\n\n{}\n",
			f.finish.display(),
			hook_snippet(name, f.format, &[hook_set(a.stop_events(), "shared-compute-finish")])
		);
	}
	match &f.mcp {
		Mcp::Command(cmd, _) => println!("MCP server (run once):\n\n{cmd}\n"),
		Mcp::File(path, _) => {
			let or = mcp_command(name).map(|c| format!(", or run `{c}`")).unwrap_or_default();
			println!(
				"MCP server (merge into {}{or}):\n\n{}\n",
				path.display(),
				mcp_snippet(name, &f.mcp)
			);
		}
	}
	if name == "claude" {
		println!(
			"Or install the Claude Code plugin, which brings the hooks, the MCP server and the skill (not both):\n\n\
			 claude plugin marketplace add {}\nclaude plugin install shared-compute@shared-compute\n",
			env!("CARGO_PKG_REPOSITORY")
		);
	}
	println!("`shared-compute integrate --write {name}` merges these into the files (`--dry-run` shows how).\n");
}

/// One file `merge_agent` changes.
struct Target<'a> {
	/// The path as the agent names it.
	path: &'a Path,
	format: Format,
	/// What to merge by hand when the file cannot be edited.
	snippet: String,
}

/// What became of one file.
enum Outcome {
	/// Nothing to change: why.
	Unchanged(String),
	/// Changed (or, in a dry run, would be): what was added.
	Changed(String),
	/// Left alone; the person merges by hand.
	Manual,
}

/// Merge `a`'s entries into its files (or show the diff, `DryRun`). False when a file needs merging by hand.
fn merge_agent(a: &dyn AgentAdapter, f: &Files, mode: Mode, finish: bool, backups: &Path) -> Result<bool> {
	let name = a.name();
	if !f.dir.is_dir() {
		println!("{name}: not installed here (no {}); nothing written", f.dir.display());
		return Ok(true);
	}
	if name == "claude"
		&& let Some(id) = claude_plugin(&f.hooks)
	{
		println!("{name}: the plugin {id} is enabled and registers the hooks and the MCP server; nothing to write");
		return Ok(true);
	}
	let mut ok = true;
	// What the agent already runs, from every place it reads hooks: the same view `doctor` reports.
	let known: String = f
		.sources(name)
		.iter()
		.filter_map(|p| std::fs::read_to_string(p).ok())
		.collect::<Vec<_>>()
		.join("\n");
	let done = |r: Runs, e: &str| runs(&known, r, name, e);
	let mut hook_files: Vec<(&PathBuf, HookSet)> = main_sets(a).into_iter().map(|s| (&f.hooks, s)).collect();
	// A keys agent's stop hook is in the main set already, and the same hook sends the finish notice.
	if finish && !a.stop_events().is_empty() && a.prompt_marker().is_none() {
		hook_files.push((&f.finish, hook_set(a.stop_events(), "shared-compute-finish")));
	}
	// Two hook sets in one file are merged in one write.
	let mut by_file: Vec<(&PathBuf, Vec<HookSet>)> = Vec::new();
	for (p, set) in hook_files {
		match by_file.iter_mut().find(|(q, _)| *q == p) {
			Some((_, sets)) => sets.push(set),
			None => by_file.push((p, vec![set])),
		}
	}
	for (path, sets) in by_file {
		let t = Target {
			path,
			format: f.format,
			snippet: hook_snippet(name, f.format, &sets),
		};
		let r = merge_file(name, &t, mode, backups, |doc| {
			let mut added = Vec::new();
			for set in &sets {
				added.extend(add_hooks(name, doc, set, &done)?);
			}
			Ok((!added.is_empty()).then(|| format!("hooks {}", added.join(", "))))
		})?;
		ok &= report(name, path, "hooks are registered", r);
	}
	match &f.mcp {
		Mcp::Command(cmd, _) => println!("{name}: register the MCP server with `{cmd}` (its own command does it)"),
		Mcp::File(path, format) => {
			let t = Target {
				path,
				format: *format,
				snippet: mcp_snippet(name, &f.mcp),
			};
			let r = merge_file(name, &t, mode, backups, |doc| match add_mcp(name, doc)? {
				Added::New => Ok(Some("the MCP server".into())),
				Added::Present => Ok(None),
				Added::Differs => {
					println!(
						"{name}: {} has an MCP server named {NAME} that runs something else; left as it is",
						path.display()
					);
					Ok(None)
				}
			})?;
			ok &= report(name, path, "the MCP server is registered", r);
		}
	}
	Ok(ok)
}

fn report(agent: &str, path: &Path, already: &str, r: Outcome) -> bool {
	match r {
		Outcome::Unchanged(why) if why.is_empty() => println!("{agent}: {already} in {}", path.display()),
		Outcome::Unchanged(why) => println!("{agent}: {why}"),
		Outcome::Changed(what) => println!("{agent}: {what}"),
		Outcome::Manual => return false,
	}
	true
}

/// Apply `change` to the file at `t.path` (returning what it added, or `None` for nothing to add), then write it
/// (`Write`) or print the diff (`DryRun`). A file that does not parse, or whose shape is not the documented one, is
/// left alone, and the person is shown what to merge by hand.
fn merge_file(
	agent: &str,
	t: &Target,
	mode: Mode,
	backups: &Path,
	change: impl FnOnce(&mut Doc) -> Result<Option<String>>,
) -> Result<Outcome> {
	let real = match edit::real_path(t.path) {
		Ok(p) => p,
		Err(_) => return Ok(manual(t, "it is a link to a missing file; fix or remove the link")),
	};
	let old = match std::fs::read(&real) {
		Ok(b) => match String::from_utf8(b) {
			Ok(s) => Some(s),
			Err(_) => return Ok(manual(t, "it is not UTF-8 text")),
		},
		Err(e) if e.kind() == std::io::ErrorKind::NotFound => None,
		Err(e) => return Err(e).with_context(|| format!("reading {}", real.display())),
	};
	let text = old.as_deref().unwrap_or_default();
	let mut doc = match Doc::parse(t.format, text) {
		Ok(d) => d,
		Err(e) => return Ok(manual(t, &format!("it does not parse ({e:#})"))),
	};
	// A hand-laid-out file comes back in the standard layout: say so.
	let relaid = old.is_some() && doc.render(text)? != text;
	let what = match change(&mut doc) {
		Ok(Some(w)) => w,
		Ok(None) => return Ok(Outcome::Unchanged(String::new())),
		Err(e) => return Ok(manual(t, &format!("{e:#}"))),
	};
	let new = doc.render(text)?;
	if t.format == Format::Json && !edit::numbers_kept(text, &new) {
		return Ok(manual(
			t,
			"writing it again would change how some of its numbers are spelled",
		));
	}
	// The result must read back as what was meant, or nothing is written.
	let back = Doc::parse(t.format, &new).context("the merged file does not parse")?;
	if let (Doc::Json(want), Doc::Json(got)) = (&doc, &back)
		&& want != got
	{
		bail!("the merged {} does not read back as intended", t.path.display());
	}
	let shown = if real == t.path {
		t.path.display().to_string()
	} else {
		format!("{} (through the link to {})", t.path.display(), real.display())
	};
	let relaid = if relaid {
		"; the rest of the file is re-indented in the standard layout, its values unchanged"
	} else {
		""
	};
	if mode == Mode::DryRun {
		print!("{}", edit::diff(&real.display().to_string(), text, &new));
		return Ok(Outcome::Changed(format!("would add {what} to {shown}{relaid}")));
	}
	let backup = edit::Backup::new(backups, agent, &real);
	let kept = edit::write(&real, old.as_deref(), &new, Some(&backup))?
		.map(|b| format!(" (the previous file is in {})", b.display()))
		.unwrap_or_default();
	Ok(Outcome::Changed(format!("added {what} to {shown}{kept}{relaid}")))
}

fn manual(t: &Target, why: &str) -> Outcome {
	println!(
		"{} was left as it is: {why}. Merge this into it by hand:\n\n{}\n",
		t.path.display(),
		t.snippet
	);
	Outcome::Manual
}

/// For `doctor`: for each installed agent, how many of its hook events name `shared-compute hook`, and whether
/// its MCP server is registered. Each item is a label and its state.
pub fn hook_report() -> Vec<(String, String)> {
	let Ok(home) = sc_config::home_dir() else { return vec![] };
	let mut out = Vec::new();
	for a in sc_agents::adapters() {
		let Some(f) = files(a.name(), &home) else { continue };
		if !f.dir.is_dir() {
			continue;
		}
		let plugin = (a.name() == "claude").then(|| claude_plugin(&f.hooks)).flatten();
		out.push((
			format!("hooks {}", a.name()),
			hooks_state(a.as_ref(), &f, plugin.as_deref()),
		));
		out.push((format!("mcp {}", a.name()), mcp_state(a.name(), &f, plugin.as_deref())));
	}
	out
}

fn hooks_state(a: &dyn AgentAdapter, f: &Files, plugin: Option<&str>) -> String {
	let found: Vec<(PathBuf, String)> = f
		.sources(a.name())
		.into_iter()
		.filter_map(|p| std::fs::read_to_string(&p).ok().map(|t| (p, t)))
		.collect();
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
	let mut state = match (got, plugin) {
		(0, Some(p)) => format!("registered by the plugin {p}"),
		(_, Some(p)) => format!("registered by the plugin {p} and in {at}: each hook runs twice, remove one"),
		(0, None) => format!("not registered (`shared-compute integrate {}`)", a.name()),
		(n, None) if n == want => format!("{n}/{want} events registered in {at}"),
		(n, None) => format!("{n}/{want} events registered in {at}: re-check with `integrate`"),
	};
	let keys = a.prompt_marker().is_some();
	if !a.stop_events().is_empty() && count(a.stop_events()) > 0 {
		state.push_str(if keys { ", stop hook on" } else { ", finish notice on" });
	}
	// Wake: the plugin brings its own entries.
	let fix = format!("`shared-compute integrate --write {}`", a.name());
	if plugin.is_none() && !a.wake_events().is_empty() {
		let missing: Vec<&str> = (a.wake_events().iter().copied())
			.filter(|e| !runs(&text, Runs::Waiter, a.name(), e))
			.collect();
		if missing.is_empty() {
			state.push_str(", wake waiter on");
		} else {
			state.push_str(&format!(", no wake waiter for {} ({fix})", missing.join(", ")));
		}
	}
	if plugin.is_none() && keys && count(a.stop_events()) < a.stop_events().len() {
		state.push_str(&format!(
			", no stop hook: [wake] keys cannot tell when a session is idle ({fix})"
		));
	}
	// The command itself, so a lookalike (`echo ...`, another program's path) shows for what it is.
	let events = [a.hook_events(), a.stop_events()].concat();
	let cmds = found_commands(&text, a.name(), &events);
	if !cmds.is_empty() {
		let cmds: Vec<String> = cmds.iter().map(|c| format!("`{c}`")).collect();
		state.push_str(&format!(", runs {}", cmds.join(", ")));
	}
	state
}

fn mcp_state(agent: &str, f: &Files, plugin: Option<&str>) -> String {
	if let Some(p) = plugin {
		return format!("registered by the plugin {p}");
	}
	let (path, format) = match &f.mcp {
		Mcp::File(p, format) => (p, *format),
		Mcp::Command(cmd, Some(p)) => {
			let there = std::fs::read_to_string(p)
				.ok()
				.and_then(|t| serde_json::from_str::<Value>(&t).ok())
				.is_some_and(|v| v["mcpServers"].get(NAME).is_some());
			return if there {
				format!("registered in {}", p.display())
			} else {
				format!("not registered for this user (`{cmd}`)")
			};
		}
		Mcp::Command(cmd, None) => return format!("not checked: registered with `{cmd}`"),
	};
	let text = std::fs::read_to_string(path).unwrap_or_default();
	match Doc::parse(format, &text) {
		Ok(mut doc) => match add_mcp(agent, &mut doc) {
			Ok(Added::Present) => format!("registered in {}", path.display()),
			Ok(Added::Differs) => format!("{} names another {NAME} server", path.display()),
			_ => format!("not registered (`shared-compute integrate {agent}`)"),
		},
		Err(e) => format!("{} does not parse: {e:#}", path.display()),
	}
}

/// `skill`: print the skill; `--install DIR` writes it as `DIR/shared-compute/SKILL.md`; `--install` alone lists
/// the skills folders of the agents installed here.
pub fn skill(paths: &Paths, install: Option<Option<PathBuf>>, force: bool) -> Result<i32> {
	match install {
		None => print!("{SKILL}"),
		Some(None) => list_skill_folders(&sc_config::home_dir()?),
		Some(Some(dir)) => install_skill(paths, &dir, force)?,
	}
	Ok(0)
}

fn skill_state(file: &Path) -> &'static str {
	match std::fs::read_to_string(file) {
		Ok(t) if t == SKILL => "this version",
		Ok(_) => "another version",
		Err(_) => "not there",
	}
}

fn list_skill_folders(home: &Path) {
	let mut rows = vec![crate::out::row(["AGENT", "SKILL FILE", "STATE"])];
	let mut readers = Vec::new();
	for a in sc_agents::agent_names() {
		let Some(f) = files(a, home).filter(|f| f.dir.is_dir()) else {
			continue;
		};
		if matches!(a, "codex" | "copilot" | "vibe") {
			readers.push(a);
		}
		let Some(dir) = f.skills else {
			rows.push(vec![a.into(), "(no known skills folder)".into(), String::new()]);
			continue;
		};
		let file = dir.join(NAME).join("SKILL.md");
		rows.push(vec![a.into(), file.display().to_string(), skill_state(&file).into()]);
	}
	if !readers.is_empty() {
		let file = shared_skills(home).join(NAME).join("SKILL.md");
		let who = format!("shared ({})", readers.join(", "));
		rows.push(vec![who, file.display().to_string(), skill_state(&file).into()]);
	}
	if rows.len() == 1 {
		println!("no agent with a known skills folder is installed here");
	} else {
		crate::out::table(&rows);
	}
	println!(
		"\nWrite it with `shared-compute skill --install FOLDER`, FOLDER being the folder above `shared-compute/`."
	);
}

fn install_skill(paths: &Paths, dir: &Path, force: bool) -> Result<()> {
	let target = dir.join(NAME).join("SKILL.md");
	let real = edit::real_path(&target)?;
	let old = match std::fs::read_to_string(&real) {
		Ok(t) => Some(t),
		Err(e) if e.kind() == std::io::ErrorKind::NotFound => None,
		Err(e) => return Err(e).with_context(|| format!("reading {}", real.display())),
	};
	match &old {
		Some(t) if t == SKILL => {
			println!("{} is already this version", target.display());
			return Ok(());
		}
		Some(_) if !force => {
			bail!(
				"{} holds another text; run again with --force to replace it",
				target.display()
			)
		}
		_ => {}
	}
	let backup = edit::Backup::new(&paths.state_dir.join("backups"), "skill", &real);
	let saved = edit::write(&real, old.as_deref(), SKILL, Some(&backup))?;
	println!("{}", target.display());
	if let Some(b) = saved {
		eprintln!("the previous file is in {}", b.display());
	}
	Ok(())
}

#[cfg(test)]
mod tests {
	#[test]
	fn the_plugin_ships_the_skill_the_binary_embeds() {
		assert_eq!(super::SKILL, include_str!("../../../skills/shared-compute/SKILL.md"));
	}

	use super::*;
	use serde_json::json;

	/// `text` parsed with its key order kept.
	fn ordered(text: &str) -> Json {
		serde_json::from_str(text).unwrap()
	}

	fn agent(name: &str) -> Box<dyn AgentAdapter> {
		sc_agents::adapter(name).unwrap()
	}

	/// A home with every agent's folder, its files described for an empty environment.
	fn home() -> (tempfile::TempDir, impl Fn(&str) -> Files) {
		let tmp = tempfile::tempdir().unwrap();
		let h = tmp.path().to_path_buf();
		for a in sc_agents::agent_names() {
			std::fs::create_dir_all(files_in(a, &h, &|_| None).unwrap().dir).unwrap();
		}
		(tmp, move |a: &str| files_in(a, &h, &|_| None).unwrap())
	}

	fn write_mode(f: &Files, name: &str, finish: bool, backups: &Path) -> bool {
		merge_agent(agent(name).as_ref(), f, Mode::Write, finish, backups).unwrap()
	}

	fn read(p: &Path) -> String {
		std::fs::read_to_string(p).unwrap_or_default()
	}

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
		let longer = r#""command": "shared-compute hook claude PostToolUseFailure""#;
		assert!(
			!registered(longer, "claude", "PostToolUse"),
			"a longer event name is another event"
		);
		// A waiter is not the hook: the finish notice and doctor count them apart.
		let waiter = r#"{"command": "shared-compute hook claude Stop+wait", "asyncRewake": true}"#;
		assert!(!registered(waiter, "claude", "Stop"));
		assert!(runs(waiter, Runs::Waiter, "claude", "Stop"));
		assert!(!runs(quoted, Runs::Waiter, "claude", "SessionStart"));
	}

	#[test]
	fn copilot_hooks_count_from_its_folder_and_its_settings() {
		let (_tmp, files) = home();
		let f = files("copilot");
		let events = ["sessionStart", "userPromptSubmitted", "postToolUse"];
		let has = |agent: &str, e: &str| {
			files(agent)
				.sources(agent)
				.iter()
				.any(|p| registered(&read(p), "copilot", e))
		};
		// settings.json alone, no hooks folder, with the quoted command form.
		let settings = json!({"showReasoning": true, "hooks": {"sessionStart": [{"type": "command",
			"bash": "\"$HOME/.local/bin/shared-compute\" hook copilot sessionStart 2>/dev/null || true"}]}});
		std::fs::write(f.dir.join("settings.json"), settings.to_string()).unwrap();
		assert!(has("copilot", "sessionStart"));
		assert!(!has("copilot", "postToolUse"));
		assert!(!has("cursor", "sessionStart"), "only Copilot reads its settings.json");
		// Plus a file in the hooks folder: both count.
		std::fs::create_dir(f.hooks.parent().unwrap()).unwrap();
		let other = f.hooks.with_file_name("mine.json");
		// With the stop hook a keys agent needs ([wake] keys).
		let sets = [hook_set(&events[1..], NAME), hook_set(&["agentStop"], NAME)];
		std::fs::write(&other, hook_snippet("copilot", Format::Json, &sets)).unwrap();
		assert!(events.iter().all(|e| has("copilot", e)));
		assert_eq!(f.sources("copilot").len(), 2);
		// So `--write` adds nothing: every event is registered somewhere Copilot reads.
		assert!(write_mode(&f, "copilot", false, &f.dir.join("b")));
		assert!(!f.hooks.exists(), "no second registration");
	}

	#[test]
	fn snippets_parse_and_name_every_event() {
		let (_tmp, files) = home();
		for a in sc_agents::adapters() {
			let name = a.name();
			let f = files(name);
			let s = hook_snippet(name, f.format, &main_sets(a.as_ref()));
			for e in a.hook_events() {
				assert!(s.contains(&command(name, e)), "{name}: {s}");
			}
			for e in a.wake_events() {
				assert!(s.contains(&run_command(Runs::Waiter, name, e)), "{name}: {s}");
			}
			if a.prompt_marker().is_some() {
				for e in a.stop_events() {
					assert!(s.contains(&command(name, e)), "{name}: a keys agent's stop hook: {s}");
				}
			}
			if name == "vibe" {
				assert!(s.parse::<toml::Table>().is_ok(), "{s}");
			} else {
				let v: Value = serde_json::from_str(&s).unwrap();
				assert!(v.is_object());
			}
			let m = mcp_snippet(name, &f.mcp);
			assert!(m.contains("shared-compute") && m.contains("mcp"), "{m}");
		}
		let claude = hook_snippet(
			"claude",
			Format::Json,
			&[hook_set(&["SessionStart", "PostToolUse"], "x")],
		);
		let v: Value = serde_json::from_str(&claude).unwrap();
		assert_eq!(v["hooks"]["PostToolUse"][0]["matcher"], "*");
		assert!(v["hooks"]["SessionStart"][0].get("matcher").is_none());
		let codex = mcp_snippet("codex", &files("codex").mcp);
		assert_eq!(
			codex,
			"[mcp_servers.shared-compute]\ncommand = \"shared-compute\"\nargs = [\"mcp\"]"
		);
	}

	#[test]
	fn the_plugin_carries_what_integrate_prints() {
		let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
		let read_json = |rel: &str| -> Value { serde_json::from_str(&read(&root.join(rel))).unwrap() };
		let hooks = read_json("hooks/hooks.json");
		let a = agent("claude");
		let printed: Value =
			serde_json::from_str(&hook_snippet("claude", Format::Json, &main_sets(a.as_ref()))).unwrap();
		assert_eq!(
			hooks["hooks"], printed["hooks"],
			"hooks/hooks.json and `integrate claude` differ"
		);
		// A binary older than the waiter runs `hook AGENT EVENT+wait` as an unknown event: a silent exit 0. Any other
		// word fails its usage check with exit 2, which `asyncRewake` takes for a wake, after every turn.
		let mut waiters = 0;
		for e in hooks["hooks"]
			.as_object()
			.unwrap()
			.values()
			.flat_map(|v| v.as_array().unwrap())
		{
			for h in e["hooks"].as_array().unwrap() {
				let cmd = h["command"].as_str().unwrap();
				assert!(cmd.starts_with("shared-compute hook "), "{cmd}");
				if h["asyncRewake"] == true {
					waiters += 1;
					assert!(cmd.ends_with(WAIT), "{cmd}");
				}
			}
		}
		assert_eq!(waiters, a.wake_events().len());
		let plugin = read_json(".claude-plugin/plugin.json");
		assert_eq!(plugin["name"], NAME);
		assert_eq!(
			plugin["version"],
			env!("CARGO_PKG_VERSION"),
			"the plugin's version follows the crate's"
		);
		assert_eq!(
			plugin["mcpServers"][NAME],
			serde_json::to_value(mcp_entry("claude")).unwrap()
		);
		let market = read_json(".claude-plugin/marketplace.json");
		assert_eq!(
			(&market["plugins"][0]["name"], &market["plugins"][0]["source"]),
			(&json!(NAME), &json!("./"))
		);
		assert_eq!(read(&root.join("skills/shared-compute/SKILL.md")), SKILL);
		assert!(
			SKILL.starts_with("---\nname: shared-compute\ndescription: "),
			"the skill's front matter"
		);
	}

	#[test]
	fn claude_write_into_empty_other_ours_and_broken() {
		let (tmp, files) = home();
		let f = files("claude");
		let backups = tmp.path().join("state/backups");
		// Empty (missing) file: created with the three events.
		assert!(write_mode(&f, "claude", false, &backups));
		let v: Value = serde_json::from_str(&read(&f.hooks)).unwrap();
		let printed = hook_snippet("claude", Format::Json, &main_sets(agent("claude").as_ref()));
		assert_eq!(v, serde_json::from_str::<Value>(&printed).unwrap());
		assert_eq!(
			v["hooks"]["Stop"][0]["hooks"][0]["command"],
			"shared-compute hook claude Stop+wait"
		);
		assert_eq!(v["hooks"]["Stop"][0]["hooks"][0]["asyncRewake"], true);
		assert!(!backups.exists(), "no backup of a file that did not exist");
		// Ours already: nothing changes, twice.
		let before = read(&f.hooks);
		assert!(write_mode(&f, "claude", false, &backups));
		assert_eq!(read(&f.hooks), before);
		// Other hooks and settings: kept in order, ours appended, finish notice too.
		let other = "{\n    \"model\": \"x\",\n    \"hooks\": {\n        \"PostToolUse\": [\n            {\n                \
			\"matcher\": \"Edit\",\n                \"hooks\": [{\"type\": \"command\", \"command\": \"fmt\"}]\n            \
			}\n        ],\n        \"Stop\": []\n    },\n    \"env\": {\"Z\": \"1\", \"A\": \"2\"}\n}\n";
		std::fs::write(&f.hooks, other).unwrap();
		assert!(write_mode(&f, "claude", true, &backups));
		let text = read(&f.hooks);
		let v: Value = serde_json::from_str(&text).unwrap();
		let o = ordered(&text);
		assert_eq!(o.keys(), ["model", "hooks", "env"]);
		assert_eq!(o.get("env").unwrap().keys(), ["Z", "A"]);
		assert_eq!(
			o.get("hooks").unwrap().keys(),
			["PostToolUse", "Stop", "SessionStart", "UserPromptSubmit"]
		);
		assert_eq!(v["hooks"]["PostToolUse"][0]["matcher"], "Edit", "theirs first");
		assert_eq!(
			v["hooks"]["PostToolUse"][1]["hooks"][0]["command"],
			command("claude", "PostToolUse")
		);
		assert_eq!(
			v["hooks"]["Stop"][0]["hooks"][0]["command"],
			run_command(Runs::Waiter, "claude", "Stop")
		);
		assert_eq!(v["hooks"]["Stop"][1]["hooks"][0]["command"], command("claude", "Stop"));
		assert!(text.contains("\n    \"model\""), "the file's indent is kept: {text}");
		assert_eq!(backed_up(&backups), [other], "one backup of the previous file");
		// A file that does not parse: left alone, false returned.
		// A number that would be spelled differently: left alone.
		let spelled = "{\"model\": \"x\", \"cleanupPeriodDays\": 3e1}\n";
		std::fs::write(&f.hooks, spelled).unwrap();
		assert!(!write_mode(&f, "claude", false, &backups));
		assert_eq!(read(&f.hooks), spelled);
		let broken = "{\n  // my settings\n  \"model\": \"x\"\n}\n";
		std::fs::write(&f.hooks, broken).unwrap();
		assert!(!write_mode(&f, "claude", false, &backups));
		assert_eq!(read(&f.hooks), broken);
		// A shape that is not Claude Code's: left alone too.
		std::fs::write(&f.hooks, r#"{"hooks": []}"#).unwrap();
		assert!(!write_mode(&f, "claude", false, &backups));
		assert_eq!(read(&f.hooks), r#"{"hooks": []}"#);
	}

	#[test]
	fn claude_plugin_means_nothing_to_write() {
		let (tmp, files) = home();
		let f = files("claude");
		let settings = r#"{"enabledPlugins": {"shared-compute@shared-compute": true}}"#;
		std::fs::write(&f.hooks, settings).unwrap();
		assert!(write_mode(&f, "claude", false, &tmp.path().join("b")));
		assert_eq!(read(&f.hooks), settings);
		let a = agent("claude");
		let plugin = claude_plugin(&f.hooks);
		assert_eq!(plugin.as_deref(), Some("shared-compute@shared-compute"));
		assert!(hooks_state(a.as_ref(), &f, plugin.as_deref()).contains("by the plugin"));
		std::fs::write(&f.hooks, r#"{"enabledPlugins": {"shared-compute@x": false}}"#).unwrap();
		assert_eq!(claude_plugin(&f.hooks), None);
	}

	#[test]
	fn only_this_marketplaces_plugin_counts() {
		let (_tmp, files) = home();
		let f = files("claude");
		std::fs::write(&f.hooks, r#"{"enabledPlugins": {"shared-compute@lookalike": true}}"#).unwrap();
		assert_eq!(claude_plugin(&f.hooks), None);
		let both = r#"{"enabledPlugins": {"shared-compute@lookalike": true, "shared-compute@shared-compute": true}}"#;
		std::fs::write(&f.hooks, both).unwrap();
		assert_eq!(
			claude_plugin(&f.hooks).as_deref(),
			Some("shared-compute@shared-compute")
		);
	}

	#[test]
	fn doctor_shows_the_hook_command_it_found() {
		let (_tmp, files) = home();
		let f = files("claude");
		let a = agent("claude");
		let hooks: serde_json::Map<String, Value> = a
			.hook_events()
			.iter()
			.map(|e| {
				let cmd = format!("echo \"/tmp/x/shared-compute\" hook claude {e}");
				(e.to_string(), json!([{"hooks": [{"type": "command", "command": cmd}]}]))
			})
			.collect();
		std::fs::write(&f.hooks, json!({ "hooks": hooks }).to_string()).unwrap();
		let state = hooks_state(a.as_ref(), &f, None);
		assert!(
			state.contains(r#"runs `echo "/tmp/x/shared-compute" hook claude EVENT`"#),
			"{state}"
		);
		// What `integrate --write` adds.
		std::fs::write(&f.hooks, "{}").unwrap();
		assert!(merge_agent(a.as_ref(), &f, Mode::Write, false, &f.dir.join("b")).unwrap());
		let state = hooks_state(a.as_ref(), &f, None);
		assert!(state.contains("runs `shared-compute hook claude EVENT`"), "{state}");
	}

	#[test]
	fn a_keys_agents_stop_hook_is_registered_once() {
		let (tmp, files) = home();
		for a in sc_agents::adapters().iter().filter(|a| a.prompt_marker().is_some()) {
			let (name, f) = (a.name(), files(a.name()));
			std::fs::create_dir_all(&f.dir).unwrap();
			// With the finish notice asked for, twice: one stop hook serves both, so each turn notifies once.
			for _ in 0..2 {
				assert!(write_mode(&f, name, true, &tmp.path().join("b")), "{name}");
			}
			let text: String = f.sources(name).iter().map(|p| read(p)).collect();
			for e in a.stop_events() {
				assert_eq!(text.matches(&command(name, e)).count(), 1, "{name}: {text}");
			}
		}
	}

	#[test]
	fn codex_write_into_empty_other_ours_and_broken() {
		let (tmp, files) = home();
		let f = files("codex");
		let b = tmp.path().join("b");
		let Mcp::File(config, _) = &f.mcp else { panic!() };
		// Empty: hooks.json and config.toml made.
		assert!(write_mode(&f, "codex", false, &b));
		let hooks: Value = serde_json::from_str(&read(&f.hooks)).unwrap();
		assert_eq!(
			hooks["hooks"]["SessionStart"][0]["hooks"][0]["command"],
			command("codex", "SessionStart")
		);
		assert!(hooks["hooks"]["SessionStart"][0]["hooks"][0].get("timeout").is_none());
		let t: toml::Table = read(config).parse().unwrap();
		assert_eq!(t["mcp_servers"]["shared-compute"]["args"][0].as_str(), Some("mcp"));
		// Ours: unchanged.
		let (h, c) = (read(&f.hooks), read(config));
		assert!(write_mode(&f, "codex", false, &b));
		assert_eq!((read(&f.hooks), read(config)), (h, c));
		// Other servers, a table after them, and comments: kept as written and in order, ours appended.
		let other = "# my codex\nmodel = \"o3\" # inline note\n\n[mcp_servers.docs]\ncommand = \"docs-mcp\"\n\n\
			[profiles.fast]\nmodel = \"o4-mini\"\n";
		std::fs::write(config, other).unwrap();
		assert!(write_mode(&f, "codex", false, &b));
		let new = read(config);
		let ours = "[mcp_servers.shared-compute]\ncommand = \"shared-compute\"\nargs = [\"mcp\"]\n\n";
		assert_eq!(
			new.replacen(ours, "", 1),
			other,
			"only ours added, beside the other server: {new}"
		);
		// Other hooks in hooks.json: kept first, ours added after them.
		let theirs =
			r#"{"hooks": {"SessionStart": [{"hooks": [{"type": "command", "command": "direnv export json"}]}]}}"#;
		std::fs::write(&f.hooks, theirs).unwrap();
		assert!(write_mode(&f, "codex", false, &b));
		let hooks: Value = serde_json::from_str(&read(&f.hooks)).unwrap();
		let start = hooks["hooks"]["SessionStart"].as_array().unwrap();
		assert_eq!(start[0]["hooks"][0]["command"], "direnv export json");
		assert_eq!(start[1]["hooks"][0]["command"], command("codex", "SessionStart"));
		assert_eq!(hooks["hooks"]["PostToolUse"][0]["matcher"], "*");
		assert!(
			new.contains("[mcp_servers.shared-compute]\ncommand = \"shared-compute\"\nargs = [\"mcp\"]"),
			"{new}"
		);
		// An entry of that name running something else: left alone.
		let theirs = "[mcp_servers.shared-compute]\ncommand = \"/opt/sc\"\nargs = [\"mcp\", \"--x\"]\n";
		std::fs::write(config, theirs).unwrap();
		assert!(write_mode(&f, "codex", false, &b));
		assert_eq!(read(config), theirs);
		// Broken TOML: left alone.
		std::fs::write(config, "model = \n").unwrap();
		assert!(!write_mode(&f, "codex", false, &b));
		assert_eq!(read(config), "model = \n");
	}

	#[test]
	fn copilot_write_into_empty_other_ours_and_broken() {
		let (tmp, files) = home();
		let f = files("copilot");
		let b = tmp.path().join("b");
		let Mcp::File(mcp, _) = &f.mcp else { panic!() };
		assert!(write_mode(&f, "copilot", true, &b));
		let v: Value = serde_json::from_str(&read(&f.hooks)).unwrap();
		assert_eq!(
			(v["version"].clone(), v["hooks"]["postToolUse"][0]["bash"].clone()),
			(json!(1), json!(command("copilot", "postToolUse")))
		);
		// The stop hook ([wake] keys and the finish notice) is in the same file, so there is no second one.
		assert_eq!(v["hooks"]["agentStop"][0]["bash"], command("copilot", "agentStop"));
		assert!(!f.finish.exists());
		let m: Value = serde_json::from_str(&read(mcp)).unwrap();
		assert_eq!(
			m["mcpServers"][NAME],
			serde_json::to_value(mcp_entry("copilot")).unwrap()
		);
		let (h, c) = (read(&f.hooks), read(mcp));
		assert!(write_mode(&f, "copilot", true, &b));
		assert_eq!((read(&f.hooks), read(mcp)), (h, c), "twice changes nothing");
		std::fs::write(mcp, r#"{"mcpServers": {"gh": {"type": "local", "command": "gh-mcp"}}}"#).unwrap();
		assert!(write_mode(&f, "copilot", false, &b));
		assert_eq!(ordered(&read(mcp)).get("mcpServers").unwrap().keys(), ["gh", NAME]);
		std::fs::write(mcp, "{\"mcpServers\": {,}}").unwrap();
		assert!(!write_mode(&f, "copilot", false, &b));
		assert_eq!(read(mcp), "{\"mcpServers\": {,}}");
	}

	#[test]
	fn cursor_write_into_empty_other_ours_and_broken() {
		let (tmp, files) = home();
		let f = files("cursor");
		let b = tmp.path().join("b");
		assert!(write_mode(&f, "cursor", false, &b));
		let v: Value = serde_json::from_str(&read(&f.hooks)).unwrap();
		assert_eq!(v["version"], 1);
		assert_eq!(
			v["hooks"]["beforeSubmitPrompt"][0]["command"],
			command("cursor", "beforeSubmitPrompt")
		);
		let before = read(&f.hooks);
		assert!(write_mode(&f, "cursor", false, &b));
		assert_eq!(read(&f.hooks), before);
		std::fs::write(
			&f.hooks,
			r#"{"version": 1, "hooks": {"stop": [{"command": "say done"}]}}"#,
		)
		.unwrap();
		assert!(write_mode(&f, "cursor", false, &b));
		let v: Value = serde_json::from_str(&read(&f.hooks)).unwrap();
		assert_eq!(v["hooks"]["stop"][0]["command"], "say done");
		assert_eq!(
			v["hooks"]["sessionStart"][0]["command"],
			command("cursor", "sessionStart")
		);
		std::fs::write(&f.hooks, "{\"version\": 1,}").unwrap();
		assert!(!write_mode(&f, "cursor", false, &b));
		assert_eq!(read(&f.hooks), "{\"version\": 1,}");
		std::fs::write(&f.hooks, before).unwrap();
		// The MCP file: made, then left alone once ours is there, and kept beside other servers.
		let Mcp::File(mcp, _) = &f.mcp else { panic!() };
		let m: Value = serde_json::from_str(&read(mcp)).unwrap();
		assert_eq!(
			m,
			json!({"mcpServers": {NAME: {"type": "stdio", "command": "shared-compute", "args": ["mcp"]}}})
		);
		std::fs::write(mcp, r#"{"mcpServers": {"web": {"url": "http://127.0.0.1:9/mcp"}}}"#).unwrap();
		assert!(write_mode(&f, "cursor", false, &b));
		assert_eq!(ordered(&read(mcp)).get("mcpServers").unwrap().keys(), ["web", NAME]);
	}

	#[test]
	fn vibe_write_into_empty_other_ours_and_broken() {
		let (tmp, files) = home();
		let f = files("vibe");
		let b = tmp.path().join("b");
		let Mcp::File(config, _) = &f.mcp else { panic!() };
		// Vibe's own default writes the lists inline and empty.
		std::fs::write(config, "# vibe\nmcp_servers = []\nactive_model = \"x\"\n").unwrap();
		assert!(write_mode(&f, "vibe", false, &b));
		let hooks: toml::Table = read(&f.hooks).parse().unwrap();
		let list = hooks["hooks"].as_array().unwrap();
		assert_eq!(list.len(), 3);
		assert_eq!(
			list[0]["command"].as_str(),
			Some(command("vibe", "session_start").as_str())
		);
		let new = read(config);
		assert!(new.starts_with("# vibe\nmcp_servers = [{"), "{new}");
		let t: toml::Table = new.parse().unwrap();
		assert_eq!(t["mcp_servers"][0]["transport"].as_str(), Some("stdio"));
		assert_eq!(t["active_model"].as_str(), Some("x"));
		let (h, c) = (read(&f.hooks), read(config));
		assert!(write_mode(&f, "vibe", false, &b));
		assert_eq!((read(&f.hooks), read(config)), (h, c));
		std::fs::write(
			&f.hooks,
			"# mine\n[[hooks]]\nname = \"fmt\"\ntype = \"post_tool\"\ncommand = \"fmt\"\n",
		)
		.unwrap();
		assert!(write_mode(&f, "vibe", false, &b));
		let new = read(&f.hooks);
		assert!(new.starts_with("# mine\n[[hooks]]\nname = \"fmt\""), "{new}");
		assert_eq!(
			new.parse::<toml::Table>().unwrap()["hooks"].as_array().unwrap().len(),
			4
		);
		std::fs::write(&f.hooks, "hooks = \"no\"\n").unwrap();
		assert!(!write_mode(&f, "vibe", false, &b));
		assert_eq!(read(&f.hooks), "hooks = \"no\"\n");
		std::fs::write(&f.hooks, "[[hooks]\n").unwrap();
		assert!(!write_mode(&f, "vibe", false, &b), "does not parse");
		assert_eq!(read(&f.hooks), "[[hooks]\n");
	}

	#[test]
	fn antigravity_write_into_empty_other_ours_and_broken() {
		let (tmp, files) = home();
		let f = files("antigravity");
		let b = tmp.path().join("b");
		assert!(write_mode(&f, "antigravity", true, &b));
		let v: Value = serde_json::from_str(&read(&f.hooks)).unwrap();
		assert_eq!(v[NAME]["SessionStart"][0]["timeout"], 30);
		assert_eq!(v[NAME]["Stop"][0]["command"], command("antigravity", "Stop"));
		assert!(v.get("shared-compute-finish").is_none(), "one stop hook: {v}");
		let before = read(&f.hooks);
		assert!(write_mode(&f, "antigravity", true, &b));
		assert_eq!(read(&f.hooks), before);
		std::fs::write(
			&f.hooks,
			r#"{"guard": {"PreToolUse": [{"matcher": "x", "hooks": []}]}}"#,
		)
		.unwrap();
		assert!(write_mode(&f, "antigravity", false, &b));
		assert_eq!(ordered(&read(&f.hooks)).keys(), ["guard", NAME]);
		std::fs::write(&f.hooks, r#"{"shared-compute": []}"#).unwrap();
		assert!(!write_mode(&f, "antigravity", false, &b));
		assert_eq!(read(&f.hooks), r#"{"shared-compute": []}"#);
		std::fs::write(&f.hooks, "{\"guard\": {}} trailing").unwrap();
		assert!(!write_mode(&f, "antigravity", false, &b), "does not parse");
		assert_eq!(read(&f.hooks), "{\"guard\": {}} trailing");
	}

	#[test]
	fn dry_run_writes_nothing_and_doctor_agrees_with_write() {
		let (tmp, files) = home();
		let b = tmp.path().join("b");
		for a in sc_agents::adapters() {
			let f = files(a.name());
			assert!(merge_agent(a.as_ref(), &f, Mode::DryRun, true, &b).unwrap());
			assert!(!f.hooks.exists(), "{}: a dry run wrote", a.name());
			assert!(
				hooks_state(a.as_ref(), &f, None).starts_with("not registered"),
				"{}",
				a.name()
			);
			assert!(write_mode(&f, a.name(), false, &b));
			let state = hooks_state(a.as_ref(), &f, None);
			let n = a.hook_events().len();
			assert!(
				state.starts_with(&format!("{n}/{n} events registered")),
				"{}: {state}",
				a.name()
			);
			if let Mcp::File(..) = f.mcp {
				assert!(
					mcp_state(a.name(), &f, None).starts_with("registered in"),
					"{}",
					a.name()
				);
			}
		}
	}

	#[test]
	fn skill_installs_once_and_keeps_other_text() {
		let tmp = tempfile::tempdir().unwrap();
		let paths = Paths::from_home(&tmp.path().join("sc"));
		let dir = tmp.path().join("skills");
		install_skill(&paths, &dir, false).unwrap();
		let file = dir.join("shared-compute/SKILL.md");
		assert_eq!(read(&file), SKILL);
		install_skill(&paths, &dir, false).unwrap();
		std::fs::write(&file, "my notes").unwrap();
		assert!(
			install_skill(&paths, &dir, false).is_err(),
			"another text needs --force"
		);
		assert_eq!(read(&file), "my notes");
		install_skill(&paths, &dir, true).unwrap();
		assert_eq!(read(&file), SKILL);
		assert_eq!(backed_up(&paths.state_dir.join("backups")), ["my notes"]);
	}

	/// The text of every backup in `dir`, sorted.
	fn backed_up(dir: &Path) -> Vec<String> {
		let mut all: Vec<String> = std::fs::read_dir(dir)
			.unwrap()
			.map(|e| read(&e.unwrap().path()))
			.collect();
		all.sort();
		all
	}

	#[test]
	fn skill_installs_into_two_folders_keep_both_backups() {
		let tmp = tempfile::tempdir().unwrap();
		let paths = Paths::from_home(&tmp.path().join("sc"));
		for (dir, text) in [("one", "notes one"), ("two", "notes two")] {
			let file = tmp.path().join(dir).join("shared-compute/SKILL.md");
			std::fs::create_dir_all(file.parent().unwrap()).unwrap();
			std::fs::write(&file, text).unwrap();
			install_skill(&paths, &tmp.path().join(dir), true).unwrap();
		}
		assert_eq!(backed_up(&paths.state_dir.join("backups")), ["notes one", "notes two"]);
	}

	#[cfg(unix)]
	#[test]
	fn a_link_to_a_missing_file_is_left_alone() {
		let (tmp, files) = home();
		let f = files("claude");
		let gone = tmp.path().join("dotfiles/settings.json");
		std::os::unix::fs::symlink(&gone, &f.hooks).unwrap();
		assert!(!write_mode(&f, "claude", false, &tmp.path().join("b")));
		assert!(std::fs::symlink_metadata(&f.hooks).unwrap().file_type().is_symlink());
		assert!(!gone.exists());
		let skills = tmp.path().join("skills");
		std::fs::create_dir_all(skills.join("shared-compute")).unwrap();
		std::os::unix::fs::symlink(&gone, skills.join("shared-compute/SKILL.md")).unwrap();
		let paths = Paths::from_home(&tmp.path().join("sc"));
		let e = install_skill(&paths, &skills, true).unwrap_err();
		assert!(format!("{e:#}").contains("missing file"), "{e:#}");
		assert!(!gone.exists());
	}
}
