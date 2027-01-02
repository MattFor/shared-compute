//! `usage`: who used how much (DESIGN.md, Usage).

use super::settings::{pair, start};
use super::*;

/// The rows of one side of `n`'s own report.
fn rows(n: &Node, side: &str, by: &str) -> Vec<Value> {
	n.json(&["usage", "--by", by])[0][side].as_array().unwrap().clone()
}

/// Both sides of the same jobs, each on its own node, and the report of an own node from the other one. An array is one
/// line. What the daemon still holds is there after a restart.
#[test]
fn both_sides_of_a_job_are_counted_and_own_nodes_tell_each_other() {
	let root = scratch();
	let (a, b) = pair(root.path(), |_| ());
	let _stop = Stopping(vec![&a, &b]);
	start(&a, &b);
	let ws = a.path("ws");
	std::fs::create_dir(&ws).unwrap();
	// A parent that looks like Claude Code: the session that asks.
	let claude = a.path("claude");
	std::os::unix::fs::symlink("/bin/sh", &claude).unwrap();
	let run = |args: &[&str]| {
		let script = [&["-c", r#""$0" run "$@"; exit $?"#, BIN], args].concat();
		let mut c = a.program(&claude, &script, false);
		c.current_dir(&ws).env("CLAUDE_CODE_SESSION_ID", "s-1");
		finish(c, "", 2 * WAIT)
	};
	assert_eq!(run(&["--on", "b", "--", "sh", "-c", "sleep 0.3"]).code, Some(0));
	assert_eq!(run(&["--on", "b", "--", "sh", "-c", "exit 3"]).code, Some(3));
	assert_eq!(run(&["--on", "a", "--", "true"]).code, Some(0));
	let id = run(&["--on", "b", "--detach", "--quiet", "--array", "3", "--", "echo", "{}"]).stdout;
	a.ok(&["jobs", "wait", id.trim()]);

	until("b to count what a asked for", || {
		rows(&b, "ran", "node").first().is_some_and(|r| r["jobs"] == 5)
	});
	let r = &rows(&b, "ran", "node")[0];
	assert!(r["key"] == "a" && r["failed"] == 1 && r["group"].is_null(), "{r}");
	assert!(r["wall_ms"].as_u64().unwrap() >= 300 && r["gpu_ms"].is_null(), "{r}");
	if cfg!(target_os = "linux") {
		assert!(r["cpu_ms"].is_u64(), "{r}");
	}
	assert!(rows(&b, "asked", "node").is_empty());

	let asked = rows(&a, "asked", "node");
	let of = |rows: &[Value], key: &str| rows.iter().find(|r| r["key"] == key).map(|r| r["jobs"].clone());
	assert_eq!(
		(of(&asked, "b"), of(&asked, "a")),
		(Some(json!(5)), Some(json!(1))),
		"{asked:?}"
	);
	assert_eq!(of(&rows(&a, "ran", "node"), "a"), Some(json!(1)));
	let sessions = rows(&a, "asked", "session");
	assert!(
		sessions.len() == 1 && sessions[0]["key"] == "claude:s-1",
		"{sessions:?}"
	);

	b.ok(&["daemon", "--restart"]);
	let ledger = std::fs::read_dir(b.path("state/usage"))
		.unwrap()
		.next()
		.unwrap()
		.unwrap();
	let text = std::fs::read_to_string(ledger.path()).unwrap();
	assert_eq!(text.lines().count(), 3, "{text}");
	assert!(rows(&b, "ran", "node")[0]["jobs"] == 5);

	until("b's report at a", || {
		let all = a.json(&["usage", "--all"]);
		all[1]["node"] == "b" && all[1]["ran"][0]["jobs"] == 5
	});
	let shown = a.ok(&["usage", "--by", "command"]).stdout;
	assert!(shown.contains("a asked for:") && shown.contains("exit 3"), "{shown}");
}

/// What a member of a group used shows under its group, and only to this node.
#[test]
fn a_group_member_gets_no_report_and_shows_as_its_group() {
	let root = scratch();
	let (a, b) = pair(root.path(), |_| ());
	let p = Paths::from_home(&b.home);
	let mut c = Config::load(&p).unwrap();
	c.groups.push(sc_config::GroupConfig {
		name: "team".into(),
		allow: vec![sc_config::Permission::Message, sc_config::Permission::Jobs],
		sandbox: false,
		..Default::default()
	});
	c.peers[0].group = Some("team".into());
	c.save(&p).unwrap();
	let _stop = Stopping(vec![&a, &b]);
	start(&a, &b);
	let ws = a.path("ws");
	std::fs::create_dir(&ws).unwrap();
	let o = a.sc_in(&ws, &["run", "--on", "b", "--", "true"]);
	assert_eq!(o.code, Some(0), "{}", o.stderr);
	until("b to count it", || !rows(&b, "ran", "group").is_empty());
	let r = &rows(&b, "ran", "group")[0];
	assert!(r["key"] == "team" && r["jobs"] == 1, "{r}");
	assert_eq!(rows(&b, "ran", "node")[0]["group"], "team");

	let o = a.ok(&["usage", "--all", "--json"]);
	assert_eq!(o.json().as_array().unwrap().len(), 1, "{}", o.stdout);
	assert!(o.stderr.contains("no report from b"), "{}", o.stderr);
}
