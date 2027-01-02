//! Handoff between two real nodes (DESIGN.md, Agents, Handoff): a session that runs in tmux session `work.main` on
//! a opens on b as a window of b's `work.main`, resumed from the transcript a staged there, with its uncommitted work
//! and a record beside it. Both tmux servers are private to the test.

use super::*;
use std::os::unix::ffi::OsStringExt;
use std::os::unix::fs::MetadataExt;

pub(super) const ID: &str = "0e3f4c2a-1111-4222-8333-444455556666";
/// The tmux session the session runs in on a: a `.` in it must not read as a pane.
const TMUX: &str = "work.main";

fn have(tool: &str, version: &str) -> bool {
	Command::new(tool)
		.arg(version)
		.output()
		.is_ok_and(|o| o.status.success())
}

/// A folder of links to the programs the nodes may run, a `claude` that writes its arguments and folder to
/// `$HOME/claude-args`, and a shutdown watcher that only waits: a `systemd-inhibit` that runs its command as a child,
/// as the real one does, and a `dbus-monitor` that waits. Nothing else is on the nodes' PATH, so no test daemon
/// takes a shutdown lock of the system.
pub(super) fn bin(root: &Path) -> PathBuf {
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
			"#!/bin/sh\nwhile case \"$1\" in --*) true ;; *) false ;; esac; do shift; done\n\"$@\"\n",
		),
		// Says what logind says once the test asks for it (`Pair::power_off`).
		(
			"dbus-monitor",
			"#!/bin/sh\nwhile [ ! -e \"$HOME/power-off\" ]; do sleep 0.2; done\necho 'signal \
			 member=PrepareForShutdown'\necho '   boolean true'\nsleep 300\n",
		),
	] {
		std::fs::write(bin.join(name), text).unwrap();
		std::fs::set_permissions(bin.join(name), std::fs::Permissions::from_mode(0o755)).unwrap();
	}
	bin
}

/// Two nodes with handoff on: `a` stages and moves, `b` takes. A session of `a` runs in tmux session `TMUX` of a
/// private server, in a git folder with a commit, uncommitted work and a two-line transcript.
pub(super) struct Pair {
	pub a: Node,
	pub b: Node,
	/// A third node as `b`, and its tmux server ([`Pair::with_c`]).
	pub c: Option<(Node, Tmux)>,
	pub ta: Tmux,
	pub tb: Tmux,
	pub pane: String,
	/// `TMUX` as tmux named it: tmux before 3.7 makes the `.` a `_`.
	pub session: String,
	pub proj: PathBuf,
	pub transcript: PathBuf,
	_root: tempfile::TempDir,
}

/// The script that carries a link to `n`: `first` (see [`Pair::next_links`]), then the link.
fn link_script(n: &Node, first: &str) -> String {
	let link = link_command(n).replace("{self}", "\"$1\"");
	format!("{}exec {link}\n", first.replace("LINK", &link))
}

impl Pair {
	/// `None` when tmux or git is missing. Starts both daemons, which stop when it drops.
	pub fn new() -> Option<Self> {
		Self::build(false, |_, _| {})
	}

	/// With a third node that a dials too and that takes its sessions.
	pub fn with_c() -> Option<Self> {
		Self::build(true, |_, _| {})
	}

	/// `tweak` changes each node's config before it starts.
	pub fn build(third: bool, tweak: impl Fn(&str, &mut Config)) -> Option<Self> {
		if !have("tmux", "-V") || !have("git", "--version") {
			eprintln!("skipped: tmux or git is missing");
			return None;
		}
		let root = scratch();
		let node = |name| Node {
			name,
			home: root.path().join(name),
		};
		let (a, b) = (node("a"), node("b"));
		let c = third.then(|| node("c"));
		let mut keys = Vec::new();
		for n in [&a, &b].into_iter().chain(&c) {
			std::fs::create_dir(&n.home).unwrap();
			// Each node's own Claude Code default, in its private home: the target's is the one a moved session takes.
			let mode = if n.name == "a" { "bypassPermissions" } else { "auto" };
			std::fs::create_dir(n.path(".claude")).unwrap();
			std::fs::write(
				n.path(".claude/settings.json"),
				format!("{{\"permissions\":{{\"defaultMode\":\"{mode}\"}}}}"),
			)
			.unwrap();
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
			tweak(n.name, &mut c);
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
		for (n, key) in [&b].into_iter().chain(&c).zip(&keys[1..]) {
			let script = root.path().join(format!("link-{}", n.name));
			let link = format!("/bin/sh {} {{self}}", q(&script.display().to_string()));
			std::fs::write(script, link_script(n, "")).unwrap();
			a.ok(&[
				"peer",
				"add",
				n.name,
				key,
				"--allow",
				"message,workspace",
				"--exec",
				&link,
			]);
			n.ok(&["peer", "add", "a", &keys[0], "--allow", "message,jobs,workspace"]);
		}

		// Each node's default tmux server is under a private TMUX_TMPDIR.
		let uid = std::fs::metadata(root.path()).unwrap().uid();
		let tmux_dir = |n: &Node| {
			let d = root.path().join(format!("tmux-{}", n.name));
			std::fs::create_dir(&d).unwrap();
			let server = Tmux(d.join(format!("tmux-{uid}")).join("default"));
			(d.display().to_string(), server)
		};
		let (dir_a, _) = tmux_dir(&a);
		let (dir_b, tb) = tmux_dir(&b);
		let c = c.map(|c| {
			let (d, t) = tmux_dir(&c);
			(c, t, d)
		});
		let ta = Tmux(root.path().join("a.sock"));
		let session = ta.run(&[
			"new-session",
			"-d",
			"-P",
			"-F",
			"#{session_name}",
			"-s",
			TMUX,
			"sleep 300",
		]);
		let pane = ta.run(&["display-message", "-p", "-t", &format!("={session}:"), "#{pane_id}"]);
		assert!(pane.starts_with('%'), "{pane:?}");

		let proj = a.path("proj");
		let transcript = sc_agents::claude_transcript(&a.home, &proj.display().to_string(), ID);
		// Built before the daemons start: a panic from here on stops them, as the test's end does.
		let dir_c = c.as_ref().map(|c| c.2.clone()).unwrap_or_default();
		let p = Self {
			a,
			b,
			c: c.map(|(c, t, _)| (c, t)),
			ta,
			tb,
			pane,
			session,
			proj,
			transcript,
			_root: root,
		};
		p.b.start_with_bus_and(&[("TMUX_TMPDIR", dir_b)]);
		if let Some((c, _)) = &p.c {
			c.start_with_bus_and(&[("TMUX_TMPDIR", dir_c)]);
		}
		p.a.start_with_bus_and(&[("TMUX_TMPDIR", dir_a)]);
		for n in p.targets() {
			until("a to see that the others take its sessions", || p.takes(n.name));
			// Every node has the session's folder.
			std::fs::create_dir(n.path("proj")).unwrap();
		}

		// The session's folder on a, with a commit and uncommitted work.
		std::fs::create_dir(&p.proj).unwrap();
		let git = |args: &[&str]| {
			let o =
				p.a.program(Path::new("git"), args, false)
					.current_dir(&p.proj)
					.output()
					.unwrap();
			assert!(
				o.status.success(),
				"git {args:?}: {}",
				String::from_utf8_lossy(&o.stderr)
			);
		};
		git(&["init", "-q", "-b", "main"]);
		std::fs::write(p.proj.join("a.txt"), "one\n").unwrap();
		git(&["add", "a.txt"]);
		git(&["-c", "user.name=t", "-c", "user.email=t@t", "commit", "-q", "-m", "x"]);
		std::fs::write(p.proj.join("a.txt"), "two\n").unwrap();
		std::fs::create_dir_all(p.transcript.parent().unwrap()).unwrap();
		std::fs::write(&p.transcript, "{\"n\":1}\n{\"n\":2}\n").unwrap();
		Some(p)
	}

	/// The links that a opens to b from now on run `first`, where `LINK` is the command of the link, and then the link.
	pub fn next_links(&self, first: &str) {
		std::fs::write(self._root.path().join("link-b"), link_script(&self.b, first)).unwrap();
	}

	/// With `hold`, no new link to b starts, until it is called without.
	pub fn hold_links(&self, hold: bool) {
		let f = self._root.path().join("hold");
		if hold {
			std::fs::write(&f, "").unwrap();
			let f = q(&f.display().to_string());
			self.next_links(&format!("while [ -e {f} ]; do sleep 0.1; done\n"));
		} else {
			std::fs::remove_file(f).unwrap();
		}
	}

	/// Start b again, with its private tmux server.
	pub fn start_b(&self) {
		let dir = self.tb.0.parent().unwrap().parent().unwrap();
		self.b.start_with_bus_and(&[("TMUX_TMPDIR", dir.display().to_string())]);
	}

	fn targets(&self) -> impl Iterator<Item = &Node> {
		[&self.b].into_iter().chain(self.c.as_ref().map(|c| &c.0))
	}

	/// Whether a sees that node `name` takes its sessions.
	pub fn takes(&self, name: &str) -> bool {
		self.a.json(&["nodes"]).as_array().unwrap().iter().any(|x| {
			x["info"]["name"] == name
				&& !x["hops"].is_null()
				&& x["info"]["handoff_from"]
					.as_array()
					.is_some_and(|f| f.iter().any(|y| y == "a"))
		})
	}

	/// The session is staged whole on b. Two rounds 10 s apart bring it, and a round that found b busy or not seen yet
	/// costs 30 s more: [`WAIT`] is too short on a loaded machine.
	pub fn wait_staged(&self) {
		assert!(
			holds_within(3 * WAIT, || self.state().is_some()),
			"a did not stage the session and its transcript on b"
		);
	}

	/// The machine of a shuts down, as far as its watcher can tell: the short way of a move.
	#[cfg(target_os = "linux")]
	pub fn power_off(&self) {
		std::fs::write(self.a.path("power-off"), "").unwrap();
	}

	/// The folder of the session b opened, once its record is there.
	pub fn opened(&self) -> PathBuf {
		let find = || {
			let mut all = std::fs::read_dir(self.staged()).ok()?.flatten().map(|e| e.path());
			all.find(|p| p.extension().is_some() && p.join("record.md").is_file())
		};
		until("b to open the session", || find().is_some());
		find().unwrap()
	}

	/// Claude Code's prompt hook, run inside a's pane.
	pub fn prompt(&self) {
		self.prompt_in(&self.a, &self.proj);
	}

	/// The same for the session on `node`, working in `cwd`.
	pub fn prompt_in(&self, node: &Node, cwd: &Path) {
		let input = json!({"session_id": ID, "cwd": cwd.display().to_string(), "hook_event_name": "UserPromptSubmit", "prompt": "hi"});
		let mut hook = node.command(&["hook", "claude", "UserPromptSubmit"], false);
		hook.env("TMUX", format!("{},1,0", self.ta.0.display()))
			.env("TMUX_PANE", &self.pane);
		let o = finish(hook, &input.to_string(), WAIT);
		assert_eq!(o.code, Some(0), "{}{}", o.stdout, o.stderr);
	}

	/// Where b keeps what a staged.
	pub fn staged(&self) -> PathBuf {
		self.b.path("state/handoff/a")
	}

	/// The `boot_ms` of the session's record on b, once its transcript and patch are there too.
	pub fn state(&self) -> Option<u64> {
		let d = std::fs::read_dir(self.staged()).ok()?.flatten().next()?.path();
		let st: Value = serde_json::from_slice(&std::fs::read(d.join("state.json")).ok()?).ok()?;
		let full = std::fs::metadata(d.join("transcript.jsonl")).is_ok_and(|m| m.len() == 16)
			&& d.join("work.patch").is_file();
		full.then(|| st["boot_ms"].as_u64().unwrap())
	}
}

impl Drop for Pair {
	fn drop(&mut self) {
		drop(Stopping([&self.a].into_iter().chain(self.targets()).collect()));
	}
}

#[test]
fn a_session_in_tmux_opens_in_the_tmux_session_of_the_same_name_on_the_target() {
	let Some(p) = Pair::new() else { return };
	let (a, b, tb, staged) = (&p.a, &p.b, &p.tb, p.staged());
	let prompt = || p.prompt();
	let state = || p.state();
	prompt();
	p.wait_staged();

	// A stop signal while the machine runs on (a restart, `daemon --stop`) moves nothing, and leaves no watcher.
	let boot = state().unwrap();
	let held = std::fs::read_dir(&staged)
		.unwrap()
		.flatten()
		.next()
		.unwrap()
		.path()
		.join("transcript.jsonl");
	let written = || std::fs::metadata(&held).unwrap().modified().unwrap();
	let before = written();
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
	assert!(
		holds_within(3 * WAIT, || state().is_some_and(|s| s > boot)),
		"a did not stage the session again"
	);
	// A restart sends no transcript again: b said what it holds, and that is all of it.
	std::thread::sleep(Duration::from_secs(12));
	assert_eq!(written(), before, "the transcript went again after a restart");

	// The tmux session exists on b already: the session opens as a new window of it.
	// Started as b's daemon would start it: the server's environment is what the agent gets, never the test's.
	let o = b
		.program(
			Path::new("tmux"),
			&["new-session", "-d", "-s", TMUX, "sleep 300"],
			false,
		)
		.env("PATH", b.path("bin"))
		.env("TMUX_TMPDIR", tb.0.parent().unwrap().parent().unwrap())
		.output()
		.unwrap();
	assert!(o.status.success(), "{}", String::from_utf8_lossy(&o.stderr));
	assert_eq!(tb.run(&["list-sessions", "-F", "#{session_name}"]), p.session);
	let o = a.ok(&["handoff", "now"]);
	let into = format!("b: tmux:{}:", p.session);
	assert!(o.stdout.starts_with(&into), "{}{}", o.stdout, o.stderr);
	assert!(o.stdout.contains("(resumed)"), "{}", o.stdout);

	until("the agent to start on b", || b.path("claude-args").is_file());
	let args = std::fs::read_to_string(b.path("claude-args")).unwrap();
	let lines: Vec<&str> = args.lines().collect();
	assert_eq!(lines[0], b.path("proj").display().to_string(), "{args}");
	// The default mode in b's own Claude Code settings, never a's.
	assert_eq!(lines[1..5], ["--permission-mode", "auto", "--resume", ID], "{args}");
	assert!(
		lines[5].starts_with("[shared-compute] This session takes over the work of a session on a."),
		"{args}"
	);
	let windows = tb.run(&[
		"list-windows",
		"-t",
		&format!("={}:", p.session),
		"-F",
		"#{window_name}",
	]);
	assert!(windows.lines().any(|w| w.starts_with("claude-0e3f4c2a")), "{windows}");

	// The transcript where Claude Code reads it on b, the record and the patch beside each other.
	let placed = sc_agents::claude_transcript(&b.home, &b.path("proj").display().to_string(), ID);
	assert_eq!(std::fs::read(placed).unwrap(), b"{\"n\":1}\n{\"n\":2}\n");
	let done = std::fs::read_dir(&staged).unwrap().flatten().next().unwrap().path();
	let record = std::fs::read_to_string(done.join("record.md")).unwrap();
	let there = format!("> tmux session there: {}\n", p.session);
	assert!(record.contains(&there), "{record}");
	assert!(record.contains("> permission mode here: auto\n"), "{record}");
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
	let action = format!("SC_ACTION=tmux:{}:", p.session);
	assert!(told.contains(&action), "{told}");

	// Once per session and run.
	let o = a.sc(&["handoff", "now"]);
	assert_eq!(o.code, Some(1), "{}{}", o.stdout, o.stderr);
}

/// The fake shutdown watcher's processes of the node at `home`, by the scripts their command lines run.
fn watchers(home: &Path) -> Vec<u32> {
	let names = ["systemd-inhibit", "elogind-inhibit", "dbus-monitor"]
		.map(|n| home.join("bin").join(n).into_os_string().into_vec());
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

/// Polls `f` until it holds or `limit` passes.
pub(super) fn holds_within(limit: Duration, mut f: impl FnMut() -> bool) -> bool {
	let end = Instant::now() + limit;
	while Instant::now() < end {
		if f() {
			return true;
		}
		std::thread::sleep(Duration::from_millis(500));
	}
	f()
}

/// Folders of sessions b holds staged from a (opened ones, `KEY.MS`, left out).
fn staged_keys(p: &Pair) -> Vec<String> {
	std::fs::read_dir(p.staged())
		.map(|d| {
			d.flatten()
				.map(|e| e.file_name().to_string_lossy().into_owned())
				.filter(|n| !n.contains('.'))
				.collect()
		})
		.unwrap_or_default()
}

#[test]
fn records_of_sessions_that_ended_while_the_source_was_down_are_removed() {
	let Some(p) = Pair::new() else { return };
	p.prompt();
	p.wait_staged();
	// The session ends while a's daemon is down (an update, a crash, a reboot): no `End` can go for it.
	p.a.ok(&["daemon", "--stop"]);
	until("a to stop", || procs(&p.a.home).is_empty());
	p.a.start();
	// Two staging rounds of the new run.
	assert!(
		holds_within(Duration::from_secs(70), || staged_keys(&p).is_empty()),
		"b still holds the transcript and work of a session that ended: {:?}",
		staged_keys(&p)
	);
}

#[test]
fn records_left_from_earlier_runs_do_not_use_up_the_session_limit() {
	let Some(p) = Pair::new() else { return };
	// What 64 sessions that ended while b was offline leave behind: an `End` without custody never arrives.
	for i in 0..64u32 {
		let d = p.staged().join(format!("{i:016x}"));
		std::fs::create_dir_all(&d).unwrap();
		std::fs::write(d.join("state.json"), r#"{"agent":"claude","id":"old","boot_ms":1}"#).unwrap();
	}
	p.prompt();
	assert!(
		holds_within(Duration::from_secs(45), || p.state().is_some()),
		"a live session was not staged: b counts {} dead records against its limit",
		staged_keys(&p).len()
	);
}

/// Kills the process groups of the given processes when dropped, so a failed check leaves none behind.
#[cfg(target_os = "linux")]
struct KillGroups(Vec<u32>);

#[cfg(target_os = "linux")]
impl Drop for KillGroups {
	fn drop(&mut self) {
		for p in &self.0 {
			let Ok(stat) = std::fs::read_to_string(format!("/proc/{p}/stat")) else {
				continue;
			};
			// The fields after the command's closing parenthesis: state, ppid, pgrp.
			let Some(pgrp) = stat.rsplit_once(')').and_then(|(_, r)| r.split_whitespace().nth(2)) else {
				continue;
			};
			let _ = Command::new("kill").args(["-9", "--", &format!("-{pgrp}")]).status();
		}
	}
}

#[cfg(target_os = "linux")]
#[test]
fn a_daemon_killed_outright_leaves_no_shutdown_watcher() {
	let Some(p) = Pair::new() else { return };
	until("a's shutdown watcher to run", || watchers(&p.a.home).len() == 2);
	let _left = KillGroups(watchers(&p.a.home));
	// SIGKILL, an abort on panic (release builds) or the OOM killer: no destructor runs.
	p.a.kill();
	assert!(
		holds_within(Duration::from_secs(10), || watchers(&p.a.home).is_empty()),
		"the watcher of a killed daemon still runs and holds its shutdown lock: {:?}",
		watchers(&p.a.home)
	);
}

#[cfg(target_os = "linux")]
#[test]
fn a_move_carries_the_transcript_lines_written_since_the_last_round() {
	let Some(p) = Pair::new() else { return };
	p.prompt();
	p.wait_staged();
	// The last turn before the shutdown, written after the latest staging round.
	let mut f = std::fs::OpenOptions::new().append(true).open(&p.transcript).unwrap();
	f.write_all(b"{\"n\":3}\n").unwrap();
	drop(f);
	// b's settings name no mode Claude Code knows: the session opens in default and the record says why.
	std::fs::write(
		p.b.path(".claude/settings.json"),
		r#"{"permissions":{"defaultMode":"--dangerously-skip-permissions"}}"#,
	)
	.unwrap();
	p.power_off();
	p.opened();
	let placed = sc_agents::claude_transcript(&p.b.home, &p.b.path("proj").display().to_string(), ID);
	until("the transcript to be placed on b", || placed.is_file());
	assert_eq!(
		std::fs::read_to_string(placed).unwrap(),
		std::fs::read_to_string(&p.transcript).unwrap(),
		"the session resumed on b without its last turn"
	);
	until("the agent to start on b", || p.b.path("claude-args").is_file());
	let args = std::fs::read_to_string(p.b.path("claude-args")).unwrap();
	assert!(args.contains("\n--permission-mode\ndefault\n--resume\n"), "{args}");
	assert!(!args.contains("dangerously"), "{args}");
	// The record of a shutdown says so in the first prompt.
	assert!(
		args.contains("\n[shared-compute] This session moved here from a ("),
		"{args}"
	);
	let done = p.opened();
	let record = std::fs::read_to_string(done.join("record.md")).unwrap();
	assert!(record.contains("> permission mode here: default, since"), "{record}");
}

#[test]
fn a_session_that_changed_its_folder_moves_with_all_its_turns() {
	let Some(p) = Pair::new() else { return };
	p.prompt();
	p.wait_staged();
	// Claude Code keeps the transcript under the folder the session started in.
	for n in [&p.a, &p.b] {
		std::fs::create_dir(n.path("proj/sub")).unwrap();
	}
	p.prompt_in(&p.a, &p.proj.join("sub"));
	let staged_cwd = || {
		let d = std::fs::read_dir(p.staged()).ok()?.flatten().next()?.path();
		let st: Value = serde_json::from_slice(&std::fs::read(d.join("state.json")).ok()?).ok()?;
		st["cwd"].as_str().map(String::from)
	};
	until("a to stage the new folder", || {
		staged_cwd().is_some_and(|c| c.ends_with("/sub"))
	});
	let mut f = std::fs::OpenOptions::new().append(true).open(&p.transcript).unwrap();
	f.write_all(b"{\"n\":3}\n").unwrap();
	drop(f);
	let o = p.a.ok(&["handoff", "now"]);
	assert!(o.stdout.contains("(resumed)"), "{}{}", o.stdout, o.stderr);
	let placed = sc_agents::claude_transcript(&p.b.home, &p.b.path("proj/sub").display().to_string(), ID);
	assert_eq!(
		std::fs::read_to_string(placed).unwrap(),
		std::fs::read_to_string(&p.transcript).unwrap()
	);
}

#[test]
fn two_moves_at_once_open_a_session_once() {
	let Some(p) = Pair::new() else { return };
	p.prompt();
	p.wait_staged();
	let now = || p.a.sc(&["handoff", "now"]);
	let (x, y) = std::thread::scope(|s| {
		let (x, y) = (s.spawn(now), s.spawn(now));
		(x.join().unwrap(), y.join().unwrap())
	});
	let text = |o: &Out| format!("{}{}", o.stdout, o.stderr);
	let (moved, not) = if x.code == Some(0) { (x, y) } else { (y, x) };
	assert!(moved.stdout.contains("(resumed)"), "{}", text(&moved));
	assert!(
		[
			"no live session here that has not moved yet",
			"being handed over already"
		]
		.iter()
		.any(|why| text(&not).contains(why)),
		"{}",
		text(&not)
	);
}

#[test]
fn a_session_that_still_runs_on_the_target_does_not_open_twice() {
	let Some(p) = Pair::new() else { return };
	// It moved from b to a by hand before, so b's own still runs.
	p.prompt_in(&p.b, &p.b.path("proj"));
	p.prompt();
	p.wait_staged();
	let o = p.a.sc(&["handoff", "now"]);
	assert_eq!(o.code, Some(1), "{}{}", o.stdout, o.stderr);
	assert!(
		o.stdout.contains("this session still runs here"),
		"{}{}",
		o.stdout,
		o.stderr
	);
	assert!(!p.b.path("claude-args").exists(), "b opened it a second time");
}

#[test]
fn a_target_that_dropped_the_records_gets_them_again() {
	let Some(p) = Pair::new() else { return };
	p.prompt();
	p.wait_staged();
	let takes = |want: bool| {
		let paths = Paths::from_home(&p.b.home);
		let mut c = Config::load(&paths).unwrap();
		c.handoff.enabled = want;
		c.save(&paths).unwrap();
		p.b.ok(&["daemon", "--reload"]);
		until("a to learn what b takes", || p.takes("b") == want);
	};
	takes(false);
	assert!(
		holds_within(Duration::from_secs(40), || staged_keys(&p).is_empty()),
		"b keeps records while handoff is off"
	);
	// A round of a while b takes nothing: a hook event brings it within 10 s.
	p.prompt();
	std::thread::sleep(Duration::from_secs(12));
	takes(true);
	p.prompt();
	assert!(
		holds_within(Duration::from_secs(40), || p.state().is_some()),
		"a believes that b still holds the idle session: {:?}",
		staged_keys(&p)
	);
}

#[cfg(target_os = "linux")]
#[test]
fn a_move_says_so_when_the_last_turns_are_too_long_to_go_with_it() {
	let Some(p) = Pair::new() else { return };
	p.prompt();
	p.wait_staged();
	// More written since the latest round than a move carries.
	let line = format!("{{\"pad\":\"{}\"}}\n", "x".repeat(1000));
	let mut f = std::fs::OpenOptions::new().append(true).open(&p.transcript).unwrap();
	f.write_all(line.repeat(1600).as_bytes()).unwrap();
	drop(f);
	p.power_off();
	let record = std::fs::read_to_string(p.opened().join("record.md")).unwrap();
	assert!(record.contains("did not arrive"), "{record}");
	until("b to tell of it", || {
		std::fs::read_to_string(p.b.path("told")).is_ok_and(|t| t.contains("(resumed from "))
	});
	let placed = sc_agents::claude_transcript(&p.b.home, &p.b.path("proj").display().to_string(), ID);
	let placed = std::fs::read(placed).unwrap();
	assert!(placed.ends_with(b"\n") && placed.len() > 16, "{}", placed.len());
}

#[cfg(target_os = "linux")]
#[test]
fn the_person_learns_of_a_session_that_did_not_open() {
	let Some(p) = Pair::new() else { return };
	p.prompt();
	p.wait_staged();
	std::fs::remove_file(p.b.path("bin/claude")).unwrap();
	p.power_off();
	until("b to run its handoff command", || {
		std::fs::metadata(p.b.path("told")).is_ok_and(|m| m.len() > 0)
	});
	let told = std::fs::read_to_string(p.b.path("told")).unwrap();
	assert!(told.contains("did not open here"), "{told}");
	assert!(told.contains("claude is not on PATH here"), "{told}");
	assert!(told.contains("record.md"), "{told}");
}

/// A private bus, stopped when the test ends.
#[cfg(target_os = "linux")]
struct Bus(std::process::Child);

#[cfg(target_os = "linux")]
impl Drop for Bus {
	fn drop(&mut self) {
		let _ = self.0.kill();
		let _ = self.0.wait();
	}
}

/// The elogind path, on a system bus of the test's own: the real `dbus-monitor` under `elogind-inhibit` (a
/// stand-in: no test takes a real shutdown lock), and `PrepareForShutdown(true)` sent as elogind sends it.
#[cfg(target_os = "linux")]
#[test]
fn prepare_for_shutdown_on_the_system_bus_moves_the_sessions_through_elogind_inhibit() {
	let tool = |t: &str| {
		std::env::split_paths(&std::env::var_os("PATH").unwrap())
			.map(|d| d.join(t))
			.find(|p| p.is_file())
	};
	let (Some(daemon), Some(monitor), Some(send)) = (tool("dbus-daemon"), tool("dbus-monitor"), tool("dbus-send"))
	else {
		eprintln!("skipped: dbus-daemon, dbus-monitor or dbus-send is missing");
		return;
	};
	let Some(p) = Pair::new() else { return };
	p.prompt();
	p.wait_staged();
	let boot = p.state().unwrap();
	// a runs again with elogind's inhibitor, the real dbus-monitor and a system bus of its own.
	p.a.ok(&["daemon", "--stop"]);
	until("a and its watcher to stop", || {
		procs(&p.a.home).is_empty() && watchers(&p.a.home).is_empty()
	});
	let bin = p.a.path("bin");
	std::fs::rename(bin.join("systemd-inhibit"), bin.join("elogind-inhibit")).unwrap();
	std::fs::write(
		bin.join("dbus-monitor"),
		format!("#!/bin/sh\n{} \"$@\"\n", monitor.display()),
	)
	.unwrap();
	let addr = format!("unix:path={}", p.a.path("bus").display());
	let _bus = Bus(Command::new(&daemon)
		.args(["--session", "--nofork", &format!("--address={addr}")])
		.stdout(Stdio::null())
		.stderr(Stdio::null())
		.spawn()
		.unwrap());
	until("the bus to listen", || p.a.path("bus").exists());
	p.a.start_with_bus_and(&[("DBUS_SYSTEM_BUS_ADDRESS", addr.clone())]);
	p.prompt();
	until("a to stage the session again", || p.state().is_some_and(|s| s > boot));
	until("a's watcher to run on the bus", || watchers(&p.a.home).len() == 2);
	let _left = KillGroups(watchers(&p.a.home));
	// Sent until it lands: dbus-monitor subscribes a moment after it starts.
	until("b to open the session at the signal", || {
		let _ = Command::new(&send)
			.args([
				&format!("--bus={addr}"),
				"--type=signal",
				"/org/freedesktop/login1",
				"org.freedesktop.login1.Manager.PrepareForShutdown",
				"boolean:true",
			])
			.status();
		p.b.path("claude-args").is_file()
	});
	let args = std::fs::read_to_string(p.b.path("claude-args")).unwrap();
	assert!(args.contains(&format!("--resume\n{ID}\n")), "{args}");
	until("a's watcher to end, which frees the lock", || {
		watchers(&p.a.home).is_empty()
	});
}
