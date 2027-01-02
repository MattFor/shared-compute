//! Settings on the go between two real nodes (DESIGN.md, Settings on the go): `config set`, run as a job on another
//! own machine, edits that machine's config and reloads its daemon, and nothing on the machine that asked.

use super::*;

/// Own nodes a and b, where a may run jobs on b. `tweak` changes b's config. Not started: see [`start`].
#[cfg(unix)]
pub(super) fn pair(root: &Path, tweak: impl Fn(&mut Config)) -> (Node, Node) {
	let node = |name| Node {
		name,
		home: root.join(name),
	};
	let (a, b) = (node("a"), node("b"));
	let mut keys = Vec::new();
	for n in [&a, &b] {
		std::fs::create_dir(&n.home).unwrap();
		n.ok(&["init", "--name", n.name]);
		let p = Paths::from_home(&n.home);
		let mut c = Config::load(&p).unwrap();
		c.mesh.gossip_s = 1;
		c.env.path = std::env::var("PATH").unwrap_or_default();
		c.jobs.probe_tools.clear();
		c.presence.source = "none".into();
		c.hints.pressure = false;
		if n.name == "b" {
			tweak(&mut c);
		}
		c.save(&p).unwrap();
		keys.push(
			n.ok(&["join-line"])
				.stdout
				.split_whitespace()
				.nth(4)
				.unwrap()
				.to_string(),
		);
	}
	a.ok(&[
		"peer",
		"add",
		"b",
		&keys[1],
		"--allow",
		"message",
		"--exec",
		&link_command(&b),
	]);
	b.ok(&["peer", "add", "a", &keys[0], "--allow", "message,jobs"]);
	(a, b)
}

/// Start a [`pair`], until a sees that b takes its jobs.
#[cfg(unix)]
pub(super) fn start(a: &Node, b: &Node) {
	b.start();
	a.start();
	until("a to see b take its jobs", || {
		a.json(&["nodes"]).as_array().unwrap().iter().any(|x| {
			x["info"]["name"] == "b"
				&& !x["hops"].is_null()
				&& x["info"]["accepts_jobs_from"]
					.as_array()
					.is_some_and(|f| f.iter().any(|y| y == "a"))
		})
	});
}

/// A message can be answered by its id after the daemon that received it was restarted, and a reload names what
/// still waits for a restart.
#[cfg(unix)]
#[test]
fn a_restart_keeps_replies_working_and_a_reload_says_what_waits_for_one() {
	let root = scratch();
	let (a, b) = pair(root.path(), |_| ());
	let _stop = Stopping(vec![&a, &b]);
	start(&a, &b);
	a.ok(&["send", "@b", "ping"]);
	let id = std::cell::RefCell::new(String::new());
	until("the message to arrive", || {
		let m: serde_json::Value = serde_json::from_str(&b.sc(&["inbox", "--json"]).stdout).unwrap_or_default();
		*id.borrow_mut() = m[0]["id"].as_str().unwrap_or_default().to_string();
		!id.borrow().is_empty()
	});
	b.ok(&["daemon", "--restart"]);
	let o = b.sc(&["send", "--reply", &id.borrow(), "pong"]);
	assert_eq!(o.code, Some(0), "{}", o.stderr);
	until("the answer", || a.sc(&["inbox"]).stdout.contains("pong"));

	let o = b.sc(&["config", "set", "jobs.max_jobs", "3"]);
	assert_eq!(o.code, Some(0), "{}", o.stderr);
	let o = b.sc(&["daemon", "--reload"]);
	assert!(o.stderr.contains("[jobs] changed"), "{}", o.stderr);
	assert!(b.sc(&["status"]).stdout.contains("[jobs] changed"));
	b.ok(&["daemon", "--restart"]);
	assert!(!b.sc(&["status"]).stdout.contains("[jobs] changed"));
}

/// A machine without a tool is named by `where`; a job installs it in the home folder, in a folder that did not exist
/// when the daemon started, and the machine offers it as soon as that job ends.
#[cfg(unix)]
#[test]
fn a_job_installs_a_tool_and_the_machine_offers_it_at_once() {
	let root = scratch();
	let (a, b) = pair(root.path(), |c| {
		c.env.path = String::new();
		c.jobs.probe_tools = vec!["sc-tool".into(), "sc-own".into()];
	});
	let _stop = Stopping(vec![&a, &b]);
	start(&a, &b);
	let find = || a.sc(&["where", "tool/sc-tool"]);
	let o = find();
	assert_eq!(o.code, Some(1), "{}", o.stdout);
	assert!(o.stderr.contains("b lacks only tool/sc-tool."), "{}", o.stderr);
	let install =
		"mkdir -p ~/.local/bin && cd ~/.local/bin && printf '#!/bin/sh\\necho 1.0\\n' > sc-tool && chmod +x sc-tool";
	let o = a.sc(&["run", "--on", "b", "--no-inputs", "--no-return", "--", install]);
	assert_eq!(o.code, Some(0), "{}{}", o.stdout, o.stderr);
	// A full probe is 5 minutes away.
	until("b to offer the tool", || find().code == Some(0));
	let o = a.sc(&[
		"run",
		"--needs",
		"tool/sc-tool",
		"--no-inputs",
		"--no-return",
		"--",
		"sc-tool",
	]);
	assert_eq!((o.code, o.stdout.as_str()), (Some(0), "1.0\n"), "{}", o.stderr);
	assert!(find().stderr.contains("goes to b now"));

	// The same for a job that b runs on itself, which finds the tool on its `PATH` too.
	let copy = "cp ~/.local/bin/sc-tool ~/.local/bin/sc-own && sc-own";
	let o = b.sc(&["run", "--on", "b", "--no-inputs", "--no-return", "--", copy]);
	assert_eq!((o.code, o.stdout.as_str()), (Some(0), "1.0\n"), "{}", o.stderr);
	until("b to offer its own tool", || {
		a.sc(&["where", "tool/sc-own"]).code == Some(0)
	});
}

#[cfg(unix)]
#[test]
fn a_job_on_another_own_machine_changes_a_setting_there() {
	let root = scratch();
	let (a, b) = pair(root.path(), |_| ());
	let _stop = Stopping(vec![&a, &b]);
	start(&a, &b);
	// The job's HOME is b's; this test's nodes keep their folders there too.
	let script = format!(
		"SHARED_COMPUTE_HOME=\"$HOME\" exec {} config set limits.chat_per_hour 123",
		q(BIN)
	);
	let o = a.sc(&[
		"run",
		"--on",
		"b",
		"--no-inputs",
		"--no-return",
		"--",
		"sh",
		"-c",
		&script,
	]);
	assert_eq!(o.code, Some(0), "{}{}", o.stdout, o.stderr);
	assert!(
		o.stderr.contains("limits.chat_per_hour = 123") && o.stderr.contains("the daemon re-read the config"),
		"{}",
		o.stderr
	);
	let get = |n: &Node| n.json(&["config", "get", "limits.chat_per_hour"])[0]["value"].clone();
	assert_eq!(get(&b), json!(123));
	assert_eq!(get(&a), json!(600), "the machine that asked keeps its own value");
	assert!(
		std::fs::read_to_string(b.path("state/daemon.log"))
			.unwrap()
			.contains("config reloaded")
	);
	// A key outside the table is refused there too, and changes nothing.
	let o = a.sc(&[
		"run",
		"--on",
		"b",
		"--no-inputs",
		"--no-return",
		"--",
		"sh",
		"-c",
		&script.replace("limits.chat_per_hour 123", "jobs.mcp_here true"),
	]);
	assert!(
		o.code != Some(0) && o.stderr.contains("only the person changes it"),
		"{}",
		o.stderr
	);
	assert!(!Config::load(&Paths::from_home(&b.home)).unwrap().jobs.mcp_here);
}
