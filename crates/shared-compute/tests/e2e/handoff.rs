//! Handoff between two real nodes (DESIGN.md, Agents, Handoff): a session that runs in tmux session `master` on a
//! opens on b as a window of b's `master`, resumed from the transcript a staged there, with its uncommitted work
//! and a record beside it. Both tmux servers are private to the test.

use super::*;
use std::os::unix::ffi::OsStringExt;
use std::os::unix::fs::MetadataExt;

const ID: &str = "0e3f4c2a-1111-4222-8333-444455556666";

/// Stops a private tmux server when the test ends, however it ends.
struct Tmux(PathBuf);

impl Tmux {
	fn run(&self, args: &[&str]) -> String {
		let o = Command::new("tmux").arg("-S").arg(&self.0).args(args).output().unwrap();
		String::from_utf8_lossy(&o.stdout).trim().to_string()
	}
}

impl Drop for Tmux {
	fn drop(&mut self) {
		self.run(&["kill-server"]);
	}
}

fn have(tool: &str, version: &str) -> bool {
	Command::new(tool)
		.arg(version)
		.output()
		.is_ok_and(|o| o.status.success())
}

/// A folder of links to the programs the nodes may run, a `claude` that writes its arguments and folder to
/// `$HOME/claude-args`, and a shutdown watcher that only waits: a `systemd-inhibit` that runs its command as a child,
/// as the real one does, and a `dbus-monitor` that sleeps. Nothing else is on the nodes' PATH, so no test daemon
/// takes a shutdown lock of the system.
fn bin(root: &Path) -> PathBuf {
	let bin = root.join("bin");
	std::fs::create_dir(&bin).unwrap();
	for tool in ["sh", "env", "tmux", "git", "sleep", "grep"] {
		let Some(p) = std::env::split_paths(&std::env::var_os("PATH").unwrap())
			.map(|d| d.join(tool))
			.find(|p| p.is_file())
		else {
			continue;
		};
		std::os::unix::fs::symlink(p, bin.join(tool)).unwrap();
	}
	use std::os::unix::fs::PermissionsExt;
	for (name, text) in [
		(
			"claude",
			"#!/bin/sh\n{ pwd; for a in \"$@\"; do printf '%s\\n' \"$a\"; done; } > \"$HOME/claude-args\"\nexec sleep 300\n",
		),
		(
			"systemd-inhibit",
			"#!/bin/sh\nwhile case \"$1\" in --*) true ;; *) false ;; esac; do shift; done\n\"$@\" &\nwait\n",
		),
		("dbus-monitor", "#!/bin/sh\nsleep 300\n"),
	] {
		std::fs::write(bin.join(name), text).unwrap();
		std::fs::set_permissions(bin.join(name), std::fs::Permissions::from_mode(0o755)).unwrap();
	}
	bin
}

#[test]
fn a_session_in_tmux_opens_in_the_tmux_session_of_the_same_name_on_the_target() {
	if !have("tmux", "-V") || !have("git", "--version") {
		eprintln!("skipped: tmux or git is missing");
		return;
	}
	let root = scratch();
	let node = |name| Node {
		name,
		home: root.path().join(name),
	};
	let (a, b) = (node("a"), node("b"));
	let mut keys = Vec::new();
	for n in [&a, &b] {
		std::fs::create_dir(&n.home).unwrap();
		n.ok(&["init", "--name", n.name]);
		let p = Paths::from_home(&n.home);
		let mut c = Config::load(&p).unwrap();
		c.mesh.gossip_s = 1;
		c.env.path = bin(&n.home).display().to_string();
		c.jobs.probe_tools.clear();
		c.presence.source = "none".into();
		c.hints.pressure = false;
		c.handoff.enabled = true;
		c.handoff.tell = vec!["tmux".into(), "command".into()];
		c.handoff.command = "env | grep '^SC_' > \"$HOME/told\"".into();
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

	// b's tmux server: its default one, under a private TMUX_TMPDIR.
	let tmux_dir = root.path().join("tmux");
	std::fs::create_dir(&tmux_dir).unwrap();
	let uid = std::fs::metadata(root.path()).unwrap().uid();
	let tb = Tmux(tmux_dir.join(format!("tmux-{uid}")).join("default"));
	let ta = Tmux(root.path().join("a.sock"));
	ta.run(&["new-session", "-d", "-s", "master", "sleep 300"]);
	let pane = ta.run(&["display-message", "-p", "-t", "master", "#{pane_id}"]);
	assert!(pane.starts_with('%'), "{pane:?}");

	let _stop = Stopping(vec![&a, &b]);
	b.start_with_bus_and(&[("TMUX_TMPDIR", tmux_dir.display().to_string())]);
	a.start();
	until("a to see that b takes its sessions", || {
		a.json(&["nodes"]).as_array().unwrap().iter().any(|x| {
			x["info"]["name"] == "b"
				&& !x["hops"].is_null()
				&& x["info"]["handoff_from"]
					.as_array()
					.is_some_and(|f| f.iter().any(|y| y == "a"))
		})
	});

	// The session's folder on a, with a commit and uncommitted work; b has the same folder.
	let proj = a.path("proj");
	std::fs::create_dir(&proj).unwrap();
	std::fs::create_dir(b.path("proj")).unwrap();
	let git = |args: &[&str]| {
		let o = a
			.program(Path::new("git"), args, false)
			.current_dir(&proj)
			.output()
			.unwrap();
		assert!(
			o.status.success(),
			"git {args:?}: {}",
			String::from_utf8_lossy(&o.stderr)
		);
	};
	git(&["init", "-q", "-b", "main"]);
	std::fs::write(proj.join("a.txt"), "one\n").unwrap();
	git(&["add", "a.txt"]);
	git(&["-c", "user.name=t", "-c", "user.email=t@t", "commit", "-q", "-m", "x"]);
	std::fs::write(proj.join("a.txt"), "two\n").unwrap();
	let cwd = proj.display().to_string();
	let transcript = sc_agents::claude_transcript(&a.home, &cwd, ID);
	std::fs::create_dir_all(transcript.parent().unwrap()).unwrap();
	std::fs::write(&transcript, "{\"n\":1}\n{\"n\":2}\n").unwrap();

	// Claude Code's prompt hook, run inside a's pane.
	let input = json!({"session_id": ID, "cwd": cwd, "hook_event_name": "UserPromptSubmit", "prompt": "hi"});
	let prompt = || {
		let mut hook = a.command(&["hook", "claude", "UserPromptSubmit"], false);
		hook.env("TMUX", format!("{},1,0", ta.0.display()))
			.env("TMUX_PANE", &pane);
		let o = finish(hook, &input.to_string(), WAIT);
		assert_eq!(o.code, Some(0), "{}{}", o.stdout, o.stderr);
	};
	let staged = b.path("state/handoff/a");
	let state = || {
		let d = std::fs::read_dir(&staged).ok()?.flatten().next()?.path();
		let st: serde_json::Value = serde_json::from_slice(&std::fs::read(d.join("state.json")).ok()?).ok()?;
		let full = std::fs::metadata(d.join("transcript.jsonl")).is_ok_and(|m| m.len() == 16)
			&& d.join("work.patch").is_file();
		full.then(|| st["boot_ms"].as_u64().unwrap())
	};
	prompt();
	until("a to stage the session and its transcript on b", || state().is_some());

	// A stop signal while the machine runs on (a restart, `daemon --stop`) moves nothing, and leaves no watcher.
	let boot = state().unwrap();
	let linux = cfg!(target_os = "linux");
	assert!(!linux || watchers(&a.home).len() == 2, "a's shutdown watcher runs");
	for p in procs(&a.home) {
		let _ = Command::new("kill").args(["-TERM", &p.to_string()]).status();
	}
	until("a and its shutdown watcher to stop", || {
		procs(&a.home).is_empty() && watchers(&a.home).is_empty()
	});
	std::thread::sleep(Duration::from_secs(2));
	assert!(!b.path("claude-args").exists());
	assert!(tb.run(&["list-sessions"]).is_empty());
	a.start();
	prompt();
	until("a to stage the session again", || state().is_some_and(|s| s > boot));

	let o = a.ok(&["handoff", "now"]);
	assert!(o.stdout.starts_with("b: tmux:master:"), "{}{}", o.stdout, o.stderr);
	assert!(o.stdout.contains("(resumed)"), "{}", o.stdout);

	until("the agent to start on b", || b.path("claude-args").is_file());
	let args = std::fs::read_to_string(b.path("claude-args")).unwrap();
	let lines: Vec<&str> = args.lines().collect();
	assert_eq!(lines[0], b.path("proj").display().to_string(), "{args}");
	assert_eq!(lines[1..3], ["--resume", ID], "{args}");
	assert!(
		lines[3].starts_with("[shared-compute] This session moved here from a ("),
		"{args}"
	);
	let windows = tb.run(&["list-windows", "-t", "master", "-F", "#{window_name}"]);
	assert!(windows.lines().any(|w| w.starts_with("claude-0e3f4c2a")), "{windows}");

	// The transcript where Claude Code reads it on b, the record and the patch beside each other.
	let placed = sc_agents::claude_transcript(&b.home, &b.path("proj").display().to_string(), ID);
	assert_eq!(std::fs::read(placed).unwrap(), b"{\"n\":1}\n{\"n\":2}\n");
	let done = std::fs::read_dir(&staged).unwrap().flatten().next().unwrap().path();
	let record = std::fs::read_to_string(done.join("record.md")).unwrap();
	assert!(record.contains("> tmux session there: master"), "{record}");
	assert!(record.contains("work.patch"), "{record}");
	assert!(
		std::fs::read_to_string(done.join("work.patch"))
			.unwrap()
			.contains("+two")
	);
	until("b to run its handoff command", || {
		std::fs::metadata(b.path("told")).is_ok_and(|m| m.len() > 0)
	});
	let told = std::fs::read_to_string(b.path("told")).unwrap();
	assert!(told.contains("SC_TOPIC=session-moved"), "{told}");
	assert!(told.contains("SC_ACTION=tmux:master:"), "{told}");

	// Once per session and run.
	let o = a.sc(&["handoff", "now"]);
	assert_eq!(o.code, Some(1), "{}{}", o.stdout, o.stderr);
}

/// The fake shutdown watcher's processes of the node at `home`, by the scripts their command lines run.
fn watchers(home: &Path) -> Vec<u32> {
	let names = ["systemd-inhibit", "dbus-monitor"].map(|n| home.join("bin").join(n).into_os_string().into_vec());
	let Ok(dir) = std::fs::read_dir("/proc") else {
		return vec![];
	};
	dir.flatten()
		.filter_map(|e| {
			let pid: u32 = e.file_name().to_str()?.parse().ok()?;
			let cmd = std::fs::read(e.path().join("cmdline")).ok()?;
			cmd.split(|b| *b == 0)
				.any(|a| names.iter().any(|n| n == a))
				.then_some(pid)
		})
		.collect()
}
