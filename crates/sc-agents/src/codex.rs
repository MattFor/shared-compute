//! Codex's session files (rollouts), and how a session from another machine goes on here from a copy of one (HOOKS.md,
//! Codex; DESIGN.md, Agents, Handoff).

use crate::{agent_dir, agent_dirs, entries, file_name, mtime_ms};
use serde_json::Value;
use std::io::Read;
use std::path::{Path, PathBuf};

/// Bytes of Codex's config read at most.
const CONFIG_MAX: u64 = 1 << 20;

/// Every `sessions/YYYY/MM/DD/rollout-*.jsonl` in Codex's folder `dir`.
pub(crate) fn rollout_files(dir: &Path) -> Vec<PathBuf> {
	fn walk(dir: &Path, depth: u32, out: &mut Vec<PathBuf>) {
		for e in entries(dir) {
			if e.is_dir() && depth > 0 {
				walk(&e, depth - 1, out);
			} else if file_name(&e).starts_with("rollout-") && file_name(&e).ends_with(".jsonl") {
				out.push(e);
			}
		}
	}
	let mut out = Vec::new();
	walk(&dir.join("sessions"), 3, &mut out);
	out
}

/// Codex's own folder of the user at `home`.
pub fn codex_dir(home: &Path) -> PathBuf {
	agent_dir(home, "CODEX_HOME", ".codex")
}

/// The newest rollout of session `id`, a whole UUID, in Codex's folder `dir`.
pub fn codex_rollout_in(dir: &Path, id: &str) -> Option<PathBuf> {
	let end = format!("-{id}.jsonl");
	let all = rollout_files(dir).into_iter().filter(|f| file_name(f).ends_with(&end));
	// The end of an id is the end of other files' names too.
	all.max_by_key(|f| mtime_ms(f)).filter(|_| id.len() == 36)
}

/// The newest rollout of session `id` of the user at `home`, extra account folders included.
pub(crate) fn rollout_of(home: &Path, id: &str) -> Option<PathBuf> {
	let dirs = agent_dirs(home, "codex", "CODEX_HOME", ".codex");
	let all = dirs.iter().filter_map(|d| codex_rollout_in(d, id));
	all.max_by_key(|f| mtime_ms(f))
}

/// Where a rollout of session `id` that comes from another machine now goes in Codex's folder `dir`. Codex finds it by
/// the id; the time in the name says nothing.
pub fn codex_new_rollout(dir: &Path, id: &str) -> PathBuf {
	let now = jiff::Timestamp::now();
	dir.join("sessions")
		.join(now.strftime("%Y/%m/%d").to_string())
		.join(format!("rollout-{}-{id}.jsonl", now.strftime("%Y-%m-%dT%H-%M-%S")))
}

/// What Codex may do in a session that goes on here: this machine's own settings, and the narrowest where those say
/// nothing this knows. Without them Codex would take what the session could do on the other machine.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CodexRights {
	/// `--sandbox`.
	pub sandbox: &'static str,
	/// `--ask-for-approval`.
	pub approval: &'static str,
	reviewer: &'static str,
}

/// Whether session `id` goes on here from `rollout`, in the Codex `version` (`codex --version`) whose folder is `dir`:
/// its rights here, or why it does not.
pub fn codex_goes_on(rollout: &[u8], id: &str, version: &str, dir: &Path) -> Result<CodexRights, String> {
	let mut text = String::new();
	// No config, or one that is no TOML: nothing is known of it.
	let _ = std::fs::File::open(dir.join("config.toml")).and_then(|f| f.take(CONFIG_MAX).read_to_string(&mut text));
	let config: toml::Table = text.parse().unwrap_or_default();
	let first = rollout.split(|b| *b == b'\n').next().unwrap_or_default();
	let meta: Value = serde_json::from_slice(first).unwrap_or_default();
	let meta = &meta["payload"];
	if meta["id"].as_str() != Some(id) {
		return Err("its session file did not come, or is not one".into());
	}
	// shortcut: the version that began the session, all the file names; a newer one may have gone on with it.
	let (wrote, here) = (meta["cli_version"].as_str().and_then(numbers), numbers(version));
	if here.is_none() || wrote.is_none_or(|w| Some(w) > here) {
		return Err("the Codex here is older than the one that began it, or does not say its version".into());
	}
	// Codex refuses to resume with another one than it is set to.
	let uses = config.get("model_provider").and_then(toml::Value::as_str);
	if meta["model_provider"].as_str().unwrap_or("openai") != uses.unwrap_or("openai") {
		return Err("the Codex here uses another model provider".into());
	}
	// These say more than the keys below, and could say less is allowed.
	let other = ["profile", "default_permissions"]
		.iter()
		.any(|k| config.contains_key(*k));
	let pick = |key: &str, known: &[&'static str]| {
		let set = config.get(key).and_then(toml::Value::as_str).filter(|_| !other);
		known.iter().find(|k| Some(**k) == set).copied().unwrap_or(known[0])
	};
	let rights = CodexRights {
		sandbox: pick("sandbox_mode", &["read-only", "workspace-write", "danger-full-access"]),
		approval: pick("approval_policy", &["on-request", "never"]),
		reviewer: pick("approvals_reviewer", &["user", "auto_review"]),
	};
	codex_settings(rollout, "", rights).ok_or("its session file has no settings that could be set anew")?;
	Ok(rights)
}

/// The first three numbers of a version, such as `codex-cli 0.180.0`.
fn numbers(version: &str) -> Option<[u32; 3]> {
	let v = version.split_whitespace().last()?.split(['-', '+']).next()?;
	let mut n = v.split('.').map(|x| x.parse().ok());
	Some([n.next()??, n.next()??, n.next()??])
}

/// The line to put at the end of `rollout`: its last settings, with the folder `cwd` and `rights` of this machine. A
/// resumed Codex takes the folders it may write in, and who approves, from the last such line alone.
pub fn codex_settings(rollout: &[u8], cwd: &str, rights: CodexRights) -> Option<String> {
	let lines = || rollout.rsplit(|b| *b == b'\n').filter(|l| !l.is_empty());
	let mut line = lines().find_map(|l| {
		let v: Value = serde_json::from_slice(l).ok()?;
		(v["payload"]["type"] == "thread_settings_applied").then_some(v)
	})?;
	let last: Value = serde_json::from_slice(lines().next()?).ok()?;
	if let Some(n) = last["ordinal"].as_u64() {
		line["ordinal"] = (n + 1).into();
	}
	let set = line["payload"]["thread_settings"].as_object_mut()?;
	for (k, v) in [
		("cwd", cwd.into()),
		("runtime_workspace_roots", vec![cwd].into()),
		("approval_policy", rights.approval.into()),
		("approvals_reviewer", rights.reviewer.into()),
		("requested_approvals_reviewer", rights.reviewer.into()),
	] {
		set.insert(k.into(), v);
	}
	Some(format!("{line}\n"))
}

/// The command line that goes on with session `id` in folder `cwd`. `-C` also keeps Codex from asking which folder is
/// meant.
pub fn codex_resume_argv(id: &str, cwd: &str, rights: CodexRights, prompt: &str, model: Option<&str>) -> Vec<String> {
	let mut v = vec![
		"codex",
		"resume",
		"-C",
		cwd,
		"-s",
		rights.sandbox,
		"-a",
		rights.approval,
	];
	v.extend(model.into_iter().flat_map(|m| ["--model", m]));
	v.extend([id, prompt]);
	v.into_iter().map(String::from).collect()
}

#[cfg(test)]
mod tests {
	use super::*;
	use serde_json::json;

	const ID: &str = "01a2d69a-76fa-7592-9219-b0d9b01649da";

	fn rollout(version: &str, provider: &str) -> Vec<u8> {
		let meta = json!({"id": ID, "cwd": "/there", "cli_version": version, "model_provider": provider});
		let set = json!({"cwd": "/there", "runtime_workspace_roots": ["/there", "/there/extra"], "model": "m",
			"approval_policy": "never", "approvals_reviewer": "auto_review"});
		[
			json!({"ordinal": 0, "type": "session_meta", "payload": meta}),
			json!({"ordinal": 1, "type": "event_msg",
				"payload": {"type": "thread_settings_applied", "thread_settings": set}}),
			json!({"ordinal": 2, "type": "response_item", "payload": {"text": "thread_settings_applied"}}),
		]
		.map(|l| format!("{l}\n"))
		.concat()
		.into_bytes()
	}

	#[test]
	fn a_session_goes_on_with_the_rights_of_this_machine_only() {
		let d = tempfile::tempdir().unwrap();
		let r = rollout("0.180.0", "openai");
		let rights = |config: &str| {
			std::fs::write(d.path().join("config.toml"), config).unwrap();
			let r = codex_goes_on(&r, ID, "codex-cli 0.180.0", d.path()).unwrap();
			[r.sandbox, r.approval, r.reviewer]
		};
		assert_eq!(rights(""), ["read-only", "on-request", "user"]);
		assert_eq!(rights("not toml"), ["read-only", "on-request", "user"]);
		assert_eq!(
			rights("sandbox_mode = 'x; rm'\napproval_policy = 1"),
			["read-only", "on-request", "user"]
		);
		let all = "sandbox_mode = 'danger-full-access'\napproval_policy = 'never'\napprovals_reviewer = 'auto_review'";
		assert_eq!(rights(all), ["danger-full-access", "never", "auto_review"]);
		assert_eq!(
			rights(&format!("default_permissions = ':read-only'\n{all}")),
			["read-only", "on-request", "user"]
		);

		let here = codex_goes_on(&r, ID, "0.181.0-alpha.2", d.path()).unwrap();
		let here = CodexRights {
			approval: "on-request",
			reviewer: "user",
			..here
		};
		let v: Value = serde_json::from_str(&codex_settings(&r, "/here", here).unwrap()).unwrap();
		assert_eq!(v["ordinal"], 3);
		let want = json!({"cwd": "/here", "runtime_workspace_roots": ["/here"], "model": "m",
			"approval_policy": "on-request", "approvals_reviewer": "user", "requested_approvals_reviewer": "user"});
		assert_eq!(v["payload"]["thread_settings"], want);
	}

	#[test]
	fn what_cannot_go_on_says_why() {
		let d = tempfile::tempdir().unwrap();
		let no = |r: &[u8], id: &str, version: &str| codex_goes_on(r, id, version, d.path()).unwrap_err();
		let ok = rollout("0.180.0", "openai");
		assert!(no(b"", ID, "0.180.0").contains("did not come"));
		assert!(no(&ok, "another", "0.180.0").contains("did not come"));
		assert!(no(&ok, ID, "codex-cli 0.179.9").contains("older"));
		assert!(no(&ok, ID, "").contains("older"));
		assert!(no(&rollout("0.180.0", "mine"), ID, "0.180.0").contains("provider"));
		let first = ok.iter().position(|b| *b == b'\n').unwrap() + 1;
		assert!(no(&ok[..first], ID, "0.180.0").contains("no settings"));
		std::fs::write(d.path().join("config.toml"), "model_provider = 'mine'").unwrap();
		codex_goes_on(&rollout("0.180.0", "mine"), ID, "0.180.0", d.path()).unwrap();
		assert!(no(&ok, ID, "0.180.0").contains("provider"));
	}

	#[test]
	fn a_rollout_is_found_by_its_id() {
		let d = tempfile::tempdir().unwrap();
		assert_eq!(codex_rollout_in(d.path(), ID), None);
		let f = codex_new_rollout(d.path(), ID);
		std::fs::create_dir_all(f.parent().unwrap()).unwrap();
		std::fs::write(&f, "x").unwrap();
		assert_eq!(codex_rollout_in(d.path(), ID), Some(f));
		assert_eq!(codex_rollout_in(d.path(), ""), None);
		// It ends the name too.
		assert_eq!(codex_rollout_in(d.path(), &ID[24..]), None);
	}

	#[test]
	fn the_newest_copy_of_all_accounts_counts() {
		let home = tempfile::tempdir().unwrap();
		let write = |f: PathBuf, age_s: u64| {
			std::fs::create_dir_all(f.parent().unwrap()).unwrap();
			let at = std::time::SystemTime::now() - std::time::Duration::from_secs(age_s);
			std::fs::File::create(&f).unwrap().set_modified(at).unwrap();
			f
		};
		let (main, extra) = (home.path(), home.path().join(".config/agent-accounts"));
		let rollout = |dir: PathBuf| codex_new_rollout(&dir, ID);
		let claude = |dir: PathBuf, cwd: &str| crate::claude_transcript_in(&dir, cwd, ID);
		for (a, b) in [(50, 9), (9, 50)] {
			let old = [
				write(rollout(main.join(".codex")), a),
				write(rollout(extra.join("codex/work")), b),
			];
			assert_eq!(rollout_of(main, ID).as_ref(), Some(&old[usize::from(a > b)]));
			let old = [
				write(claude(main.join(".claude"), "/p"), a),
				// It started in another folder there.
				write(claude(extra.join("claude/work"), "/q"), b),
			];
			assert_eq!(crate::claude_transcript_of(main, "/p", ID), old[usize::from(a > b)]);
		}
	}
}
