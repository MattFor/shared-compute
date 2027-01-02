//! End to end: four real `shared-compute` processes, each with its own `SHARED_COMPUTE_HOME` and `HOME`, set up
//! only through the CLI (plus `config.toml` values the CLI has no command for) and linked a–b–c–d: a dials b with
//! `--exec`, b dials c with `--unix`, d dials c with `--exec`.
//!
//! Trust: a and b are introducers. Config peers are a {b}, b {a, c, d}, c {b}, d {b, c}; a learns c and d, c learns
//! a and d (so it accepts d's link), d learns a, all from b's introductions. `policy.introduced_allow` gives
//! introduced nodes jobs on a and store on c, which b's entries there allow too (an introducer lends no more than it
//! has); b's own entry for d allows jobs and tunnels. Sending is granted too:
//! d may send jobs and notices to the nodes it learned by introduction (`policy.introduced_send`).
//!
//! Every test builds its own mesh; `Mesh`'s `Drop` stops every daemon (a `Shutdown`, then a kill of whatever still
//! runs with that home) even when the test fails.

#![allow(clippy::unwrap_used, missing_docs)]

use sc_config::{CapabilityConfig, Config, Grant, Paths, Permission, RunnerConfig};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::io::{BufRead, BufReader, Read, Write};
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStdin, Command, Stdio};
use std::sync::mpsc::Receiver;
use std::time::{Duration, Instant};

#[cfg(unix)]
#[path = "e2e/detached.rs"]
mod detached;

#[cfg(unix)]
#[path = "e2e/known.rs"]
mod known;

#[cfg(unix)]
#[path = "e2e/together.rs"]
mod together;

const BIN: &str = env!("CARGO_BIN_EXE_shared-compute");
const WAIT: Duration = Duration::from_secs(30);
const NAMES: [&str; 4] = ["a", "b", "c", "d"];
const SID: &str = "e2e-session-1";

struct Out {
	code: Option<i32>,
	stdout: String,
	stderr: String,
}

impl Out {
	fn json(&self) -> Value {
		serde_json::from_str(&self.stdout).unwrap_or_else(|e| panic!("{e}: {}", self.stdout))
	}
}

struct Node {
	name: &'static str,
	home: PathBuf,
}

impl Node {
	fn command(&self, args: &[&str], autostart: bool) -> Command {
		self.program(Path::new(BIN), args, autostart)
	}

	/// `program` with this node's environment.
	fn program(&self, program: &Path, args: &[&str], autostart: bool) -> Command {
		let mut c = Command::new(program);
		c.args(args).env_clear();
		if cfg!(windows) {
			// Without these Windows programs cannot start; the user's home is USERPROFILE there.
			for k in sc_config::os::KEEP_ENV {
				if let Some(v) = std::env::var_os(k) {
					c.env(k, v);
				}
			}
			c.env("USERPROFILE", &self.home);
		}
		c.env("PATH", std::env::var_os("PATH").unwrap_or_default())
			.env("HOME", &self.home)
			.env("SHARED_COMPUTE_HOME", &self.home)
			.env("SHARED_COMPUTE_FAULTS", self.home.join("faults"))
			.env("GIT_CEILING_DIRECTORIES", self.home.parent().unwrap())
			.current_dir(&self.home)
			.stdin(Stdio::piped())
			.stdout(Stdio::piped())
			.stderr(Stdio::piped());
		if !autostart {
			c.env("SHARED_COMPUTE_NO_AUTOSTART", "1");
		}
		c
	}

	fn sc(&self, args: &[&str]) -> Out {
		finish(self.command(args, false), "", WAIT)
	}

	fn sc_in(&self, dir: &Path, args: &[&str]) -> Out {
		let mut c = self.command(args, false);
		c.current_dir(dir);
		finish(c, "", 2 * WAIT)
	}

	fn ok(&self, args: &[&str]) -> Out {
		let o = self.sc(args);
		assert_eq!(o.code, Some(0), "{} {args:?}: {}{}", self.name, o.stdout, o.stderr);
		o
	}

	fn json(&self, args: &[&str]) -> Value {
		let mut a = args.to_vec();
		a.push("--json");
		self.ok(&a).json()
	}

	/// Claude Code's `UserPromptSubmit` hook for session `id` (registers it, prints and acks its messages).
	fn hook(&self, id: &str) -> Out {
		let input = json!({"session_id": id, "cwd": self.home, "hook_event_name": "UserPromptSubmit"}).to_string();
		finish(
			self.command(&["hook", "claude", "UserPromptSubmit"], false),
			&input,
			WAIT,
		)
	}

	/// Claude Code's background `waiter` hook for session `id` and `event`, run the way Claude Code runs it: as the
	/// child of a process named `claude` (a copy of `sh`) whose session record, `~/.claude/sessions/<pid>.json`,
	/// names `id`. `redirect` goes after the waiter's command. Its result arrives when it ends.
	#[cfg(target_os = "linux")]
	fn waiter(&self, id: &str, event: &str, redirect: &str) -> Receiver<Out> {
		self.waiter_from(id, event, redirect, "cli", false)
	}

	/// [`Node::waiter`] under a Claude Code started as `entrypoint` (`cli`: the terminal UI; `sdk-cli`: `claude -p`).
	/// `autostart`: whether the waiter's environment would let it start a daemon.
	#[cfg(target_os = "linux")]
	fn waiter_from(&self, id: &str, event: &str, redirect: &str, entrypoint: &str, autostart: bool) -> Receiver<Out> {
		// A version that runs the hook in the background (measured).
		self.waiter_with(id, event, redirect, entrypoint, autostart, "2.1.346")
	}

	/// [`Node::waiter_from`] under a Claude Code of `version`, as its session record says: one before 2.1.341 would
	/// run the hook in the foreground. The record's `busy` status is what a session with background work shows.
	#[cfg(target_os = "linux")]
	fn waiter_with(
		&self,
		id: &str,
		event: &str,
		redirect: &str,
		entrypoint: &str,
		autostart: bool,
		version: &str,
	) -> Receiver<Out> {
		let claude = self.claude();
		let record = session_record(id, entrypoint, version, event);
		// The trailing `exit` keeps `sh` from replacing itself with the waiter.
		let script = format!(
			"{record} {BIN} hook claude {event}+wait {redirect}; c=$?; exit $c",
			BIN = q(BIN),
			event = q(event),
		);
		let input = json!({"session_id": id, "cwd": self.home, "hook_event_name": event}).to_string();
		let cmd = self.program(&claude, &["-c", &script], autostart);
		let (tx, rx) = std::sync::mpsc::channel();
		std::thread::spawn(move || tx.send(finish(cmd, &input, 3 * WAIT)));
		rx
	}

	/// A stand-in Claude Code for session `id` that stays: see [`Agent`].
	#[cfg(target_os = "linux")]
	fn agent(&self, id: &str) -> Agent<'_> {
		let dir = self.path(&format!("agent-{id}"));
		std::fs::create_dir_all(&dir).unwrap();
		// It runs each line it reads.
		let script = r#"while IFS= read -r line; do eval "$line"; done"#;
		let mut cmd = self.program(&self.claude(), &["-c", script], false);
		cmd.stdout(Stdio::null()).stderr(Stdio::null());
		Agent {
			node: self,
			id: id.into(),
			sh: Bg(spawn(&mut cmd)),
			dir,
			calls: std::cell::Cell::new(0),
		}
	}

	/// The stand-in for Claude Code: a copy of `sh` named `claude`, and its session record folder.
	#[cfg(target_os = "linux")]
	fn claude(&self) -> PathBuf {
		let claude = self.path("claude");
		if !claude.exists() {
			std::fs::copy("/bin/sh", &claude).unwrap();
			std::fs::create_dir_all(self.path(".claude/sessions")).unwrap();
		}
		claude
	}

	/// Claude Code's `UserPromptSubmit` hook for session `id` with a prompt a person typed.
	#[cfg(target_os = "linux")]
	fn prompt(&self, id: &str, text: &str) -> Out {
		let input = json!({"session_id": id, "cwd": self.home, "hook_event_name": "UserPromptSubmit", "prompt": text});
		finish(
			self.command(&["hook", "claude", "UserPromptSubmit"], false),
			&input.to_string(),
			WAIT,
		)
	}

	/// One stand-in Claude Code for session `id` that runs its stop waiter `n` times, as after each turn: the `i`-th
	/// once the file `go{i}` exists in the folder returned, which then holds its exit code (`code{i}`) and stderr
	/// (`err{i}`). It stays alive after the last, so its session does too.
	#[cfg(target_os = "linux")]
	fn waiters(&self, id: &str, n: u32) -> PathBuf {
		let claude = self.claude();
		let dir = self.path(&format!("waiters-{id}"));
		std::fs::create_dir_all(&dir).unwrap();
		let input = json!({"session_id": id, "cwd": self.home, "hook_event_name": "Stop"}).to_string();
		let script = format!(
			"printf '{{\"sessionId\":\"%s\",\"entrypoint\":\"cli\",\"kind\":\"interactive\",\"status\":\"busy\",\
			 \"statusUpdatedAt\":1,\"version\":\"2.1.346\"}}' {id} > .claude/sessions/$$.json; i=1; while [ $i -le {n} ]; do \
			 while [ ! -e {d}/go$i ]; do sleep 0.1; done; printf %s {input} | {BIN} hook claude Stop+wait 2> {d}/err$i; \
			 echo $? > {d}/code$i.new; mv {d}/code$i.new {d}/code$i; i=$((i+1)); done; sleep 120",
			id = q(id),
			d = q(&dir.display().to_string()),
			input = q(&input),
			BIN = q(BIN),
		);
		let cmd = self.program(&claude, &["-c", &script], false);
		std::thread::spawn(move || finish(cmd, "", 4 * WAIT));
		dir
	}

	/// `shared-compute ARGS` run inside session `id`'s stand-in Claude Code, so `send` names that session as sender.
	#[cfg(target_os = "linux")]
	fn as_session(&self, id: &str, args: &[&str]) -> Out {
		let claude = self.claude();
		let words: Vec<String> = args.iter().map(|a| q(a)).collect();
		let script = format!(
			"printf '{{\"sessionId\":\"%s\",\"entrypoint\":\"cli\"}}' {} > .claude/sessions/$$.json; {} {}; c=$?; exit $c",
			q(id),
			q(BIN),
			words.join(" ")
		);
		finish(self.program(&claude, &["-c", &script], false), "", WAIT)
	}

	/// One node, `tweak` applied to its config, started.
	#[cfg(target_os = "linux")]
	fn lone(root: &Path, tweak: impl Fn(&mut Config)) -> Self {
		let n = Node {
			name: "a",
			home: root.join("a"),
		};
		std::fs::create_dir(&n.home).unwrap();
		n.ok(&["init", "--name", "a"]);
		let p = Paths::from_home(&n.home);
		let mut c = Config::load(&p).unwrap();
		c.env.path = std::env::var("PATH").unwrap_or_default();
		c.jobs.probe_tools.clear();
		c.presence.source = "none".into();
		c.hints.pressure = false;
		tweak(&mut c);
		c.save(&p).unwrap();
		n.start();
		n
	}

	/// Whether the daemon lists session `id` here.
	#[cfg(target_os = "linux")]
	fn has_session(&self, id: &str) -> bool {
		self.json(&["sessions"])
			.as_array()
			.unwrap()
			.iter()
			.any(|s| s["id"] == id)
	}

	fn inbox(&self, session: &str) -> Vec<Value> {
		let v = self.json(&["inbox", "--session", session]);
		v.as_array().unwrap().clone()
	}

	fn path(&self, rel: &str) -> PathBuf {
		self.home.join(rel)
	}

	fn start(&self) {
		self.ok(&["daemon", "--detach"]);
		until(&format!("{} to answer", self.name), || {
			self.sc(&["status"]).code == Some(0)
		});
	}

	/// [`Node::start`] with this test's user bus, so the daemon uses cgroup kills where they are delegated.
	#[cfg(unix)]
	fn start_with_bus(&self) {
		self.start_with_bus_and(&[]);
	}

	/// [`Node::start_with_bus`] with the variables `extra` too.
	#[cfg(unix)]
	fn start_with_bus_and(&self, extra: &[(&str, String)]) {
		let mut c = self.command(&["daemon", "--detach"], false);
		for k in ["XDG_RUNTIME_DIR", "DBUS_SESSION_BUS_ADDRESS"] {
			if let Some(v) = std::env::var_os(k) {
				c.env(k, v);
			}
		}
		c.envs(extra.iter().map(|(k, v)| (k, v)));
		let o = finish(c, "", WAIT);
		assert_eq!(o.code, Some(0), "{}: {}{}", self.name, o.stdout, o.stderr);
		until(&format!("{} to answer", self.name), || {
			self.sc(&["status"]).code == Some(0)
		});
	}

	fn links(&self) -> Vec<String> {
		let s = self.json(&["status"]);
		s["links"]
			.as_array()
			.unwrap()
			.iter()
			.map(|l| l["peer"].as_str().unwrap().to_string())
			.collect()
	}

	fn online(&self) -> Vec<String> {
		let v = self.json(&["nodes"]);
		v.as_array()
			.unwrap()
			.iter()
			.filter(|n| n["online"] == true && !n["hops"].is_null() && n["info"]["os"] != "")
			.map(|n| n["info"]["name"].as_str().unwrap().to_string())
			.collect()
	}

	/// Kill every process running with this home (the daemon and anything it started for it).
	fn kill(&self) {
		for p in procs(&self.home) {
			kill(p);
		}
		// A killed process leaves the process list before its files close. A daemon started in between finds the
		// lock held and the socket open, takes the dying one for a running daemon and ends.
		let lock = Paths::from_home(&self.home).lock();
		until(&format!("{} to die", self.name), || {
			procs(&self.home).is_empty() && std::fs::File::open(&lock).map_or(true, |f| f.try_lock().is_ok())
		});
	}
}

fn lossy(b: Vec<u8>) -> String {
	String::from_utf8_lossy(&b).into_owned()
}

/// Start `cmd`. A program copied just before (the stand-in `claude`) can still be open for writing in a child that
/// another test forked at that moment: "text file busy", gone within milliseconds.
fn spawn(cmd: &mut Command) -> Child {
	let mut tries = 0;
	loop {
		match cmd.spawn() {
			Err(e) if e.kind() == std::io::ErrorKind::ExecutableFileBusy && tries < 100 => {
				tries += 1;
				std::thread::sleep(Duration::from_millis(20));
			}
			r => break r.unwrap(),
		}
	}
}

/// Run `cmd` to the end with `stdin`, killed and failed after `limit`.
fn finish(mut cmd: Command, stdin: &str, limit: Duration) -> Out {
	let mut child = spawn(&mut cmd);
	let _ = child.stdin.take().unwrap().write_all(stdin.as_bytes());
	let pid = child.id();
	let (tx, rx) = std::sync::mpsc::channel();
	std::thread::spawn(move || {
		let _ = tx.send(child.wait_with_output());
	});
	let Ok(o) = rx.recv_timeout(limit) else {
		kill(pid);
		panic!("{cmd:?} took over {limit:?}");
	};
	let o = o.unwrap();
	Out {
		code: o.status.code(),
		stdout: lossy(o.stdout),
		stderr: lossy(o.stderr),
	}
}

fn kill(pid: u32) {
	if cfg!(windows) {
		let _ = Command::new("taskkill").args(["/F", "/PID", &pid.to_string()]).output();
	} else {
		let _ = Command::new("kill").args(["-9", &pid.to_string()]).status();
	}
}

/// Whether `exe` is the binary under test. What else inherits a home (podman's pause process, which a
/// `podman info` probe starts and which never ends, or a probe still running) is not the node.
fn is_bin(exe: &Path) -> bool {
	exe.file_name().is_some_and(|n| Some(n) == Path::new(BIN).file_name())
}

/// The binary's processes whose environment names this home: found by environment, never by command line, so
/// a real daemon on this machine is never touched.
#[cfg(any(target_os = "macos", windows))]
fn procs(home: &Path) -> Vec<u32> {
	let want = format!("SHARED_COMPUTE_HOME={}", home.display());
	let mut s = sysinfo::System::new();
	let kind = sysinfo::ProcessRefreshKind::nothing()
		.with_environ(sysinfo::UpdateKind::Always)
		.with_exe(sysinfo::UpdateKind::Always);
	s.refresh_processes_specifics(sysinfo::ProcessesToUpdate::All, true, kind);
	s.processes()
		.iter()
		.filter(|(_, p)| p.exe().is_some_and(is_bin) && p.environ().iter().any(|e| e.to_string_lossy() == want))
		.map(|(pid, _)| pid.as_u32())
		.collect()
}

/// The binary's processes whose environment names this home: found by environment, never by command line, so
/// a real daemon on this machine is never touched.
#[cfg(not(any(target_os = "macos", windows)))]
fn procs(home: &Path) -> Vec<u32> {
	let want = format!("SHARED_COMPUTE_HOME={}", home.display());
	let Ok(dir) = std::fs::read_dir("/proc") else {
		return vec![];
	};
	dir.flatten()
		.filter_map(|e| {
			let pid: u32 = e.file_name().to_str()?.parse().ok()?;
			if !std::fs::read_link(e.path().join("exe")).is_ok_and(|x| is_bin(&x)) {
				return None;
			}
			let env = std::fs::read(e.path().join("environ")).ok()?;
			env.split(|b| *b == 0).any(|v| v == want.as_bytes()).then_some(pid)
		})
		.collect()
}

fn until(what: &str, mut f: impl FnMut() -> bool) {
	let end = Instant::now() + WAIT;
	while Instant::now() < end {
		if f() {
			return;
		}
		std::thread::sleep(Duration::from_millis(200));
	}
	panic!("timed out waiting for {what}");
}

/// POSIX single quoting.
fn q(s: &str) -> String {
	format!("'{}'", s.replace('\'', r"'\''"))
}

/// Shell text that writes the session record of the stand-in Claude Code that runs it.
#[cfg(target_os = "linux")]
fn session_record(id: &str, entrypoint: &str, version: &str, event: &str) -> String {
	let record = format!(
		"printf '{{\"sessionId\":\"%s\",\"entrypoint\":\"%s\",\"kind\":\"interactive\",\"status\":\"busy\",\
		 \"statusUpdatedAt\":1,\"version\":\"%s\"}}' {id} {entrypoint} {version} > .claude/sessions/$$.json",
		id = q(id),
		entrypoint = q(entrypoint),
		version = q(version),
	);
	// Claude Code may write its record after its start hooks began (measured): a start waiter waits for it.
	if event == "SessionStart" {
		format!("(sleep 0.5; {record}) &")
	} else {
		format!("{record};")
	}
}

/// A stand-in Claude Code that stays, as the real one outlives its hooks: every waiter of its session runs under
/// its one pid. The daemon forgets a session whose agent process ended and has no waiter, wakes and all, so
/// waiters that follow each other need this.
#[cfg(target_os = "linux")]
struct Agent<'a> {
	node: &'a Node,
	id: String,
	sh: Bg,
	dir: PathBuf,
	calls: std::cell::Cell<u32>,
}

#[cfg(target_os = "linux")]
impl Agent<'_> {
	/// [`Node::waiter`] under this agent process.
	fn waiter(&self, event: &str, redirect: &str) -> Receiver<Out> {
		let n = self.calls.replace(self.calls.get() + 1);
		let file = |ext: &str| self.dir.join(format!("{n}.{ext}"));
		let (input, out, err, code) = (file("in"), file("out"), file("err"), file("code"));
		let json = json!({"session_id": self.id, "cwd": self.node.home, "hook_event_name": event});
		std::fs::write(&input, json.to_string()).unwrap();
		// The hook's parent is a plain shell, as under Claude Code. The code file appears whole.
		let hook = format!(
			"{BIN} hook claude {event}+wait <{input} >{out} 2>{err} {redirect}; echo $? >{code}.part; \
			 mv {code}.part {code}",
			BIN = q(BIN),
			event = q(event),
			input = q(&input.to_string_lossy()),
			out = q(&out.to_string_lossy()),
			err = q(&err.to_string_lossy()),
			code = q(&code.to_string_lossy()),
		);
		// The version: as in [`Node::waiter_from`].
		let record = session_record(&self.id, "cli", "2.1.346", event);
		let mut stdin = self.sh.0.stdin.as_ref().unwrap();
		stdin
			.write_all(format!("{record} /bin/sh -c {} &\n", q(&hook)).as_bytes())
			.unwrap();
		let (tx, rx) = std::sync::mpsc::channel();
		std::thread::spawn(move || {
			let end = Instant::now() + 3 * WAIT;
			while !code.exists() {
				if Instant::now() > end {
					return;
				}
				std::thread::sleep(Duration::from_millis(20));
			}
			let read = |p: &Path| lossy(std::fs::read(p).unwrap_or_default());
			let _ = tx.send(Out {
				code: read(&code).trim().parse().ok(),
				stdout: read(&out),
				stderr: read(&err),
			});
		});
		rx
	}
}

/// A process killed when the test ends, passed or not.
struct Bg(Child);

impl Drop for Bg {
	fn drop(&mut self) {
		let _ = self.0.kill();
		let _ = self.0.wait();
	}
}

/// Stops a private tmux server when the test ends, however it ends.
#[cfg(unix)]
struct Tmux(PathBuf);

#[cfg(unix)]
impl Tmux {
	fn run(&self, args: &[&str]) -> String {
		let o = Command::new("tmux").arg("-S").arg(&self.0).args(args).output().unwrap();
		String::from_utf8_lossy(&o.stdout).trim().to_string()
	}
}

#[cfg(unix)]
impl Drop for Tmux {
	fn drop(&mut self) {
		self.run(&["kill-server"]);
	}
}

/// What [`app_server_session`] started, stopped when the test ends.
#[cfg(target_os = "linux")]
struct AppServer {
	_server: Bg,
	_uis: Tmux,
}

struct Mesh {
	nodes: Vec<Node>,
	_root: tempfile::TempDir,
}

impl Mesh {
	/// Four nodes set up through the CLI, `tweak` applied to each config before its daemon starts; returns once
	/// every node sees all four online.
	fn new(tweak: impl Fn(&Node, &mut Config)) -> Self {
		let root = scratch();
		let nodes = NAMES
			.iter()
			.map(|n| Node {
				name: n,
				home: root.path().join(n),
			})
			.collect();
		let m = Mesh { nodes, _root: root };
		let mut keys = BTreeMap::new();
		for n in &m.nodes {
			std::fs::create_dir(&n.home).unwrap();
			m.setup(n, &tweak);
			let line = n.ok(&["join-line"]).stdout;
			let w: Vec<&str> = line.split_whitespace().collect();
			assert_eq!(w[..4], ["shared-compute", "peer", "add", n.name], "{line}");
			keys.insert(n.name, w[4].to_string());
		}
		let link = |to: &str| link_command(m.node(to));
		let sock = m.node("c").path("state/link.sock").display().to_string();
		let add = |on: &str, peer: &str, allow: &str, dial: &[&str]| {
			let mut a = vec!["peer", "add", peer, keys[peer].as_str(), "--allow", allow];
			a.extend(dial);
			m.node(on).ok(&a);
		};
		add("a", "b", "message,introduce,jobs", &["--exec", &link("b")]);
		add("b", "a", "message,introduce", &[]);
		add("b", "c", "message", &["--unix", &sock]);
		add("b", "d", "message,jobs,tunnel", &[]);
		add("c", "b", "message,introduce,store", &[]);
		add("d", "b", "message,introduce", &[]);
		add("d", "c", "message", &["--exec", &link("c")]);
		let ls = m.node("d").ok(&["peer", "ls"]).stdout;
		assert!(ls.contains("exec: ") && ls.contains("message,introduce"), "{ls}");

		// Dialed nodes first (a refused dial costs a backoff), and c must have b's introductions before d dials.
		let c = m.node("c");
		c.start();
		m.node("b").start();
		until("c to hear b introduce d", || {
			let v = c.json(&["nodes"]);
			v.as_array().unwrap().iter().any(|n| {
				n["info"]["name"] == "b"
					&& n["info"]["peers"]
						.as_array()
						.is_some_and(|p| p.iter().any(|x| x["name"] == "d"))
			})
		});
		m.node("a").start();
		m.node("d").start();
		m.settle();
		m
	}

	fn setup(&self, n: &Node, tweak: &impl Fn(&Node, &mut Config)) {
		let o = n.ok(&["init", "--name", n.name]);
		assert!(
			o.stdout
				.starts_with(&format!("shared-compute peer add {} mldsa87-ed448:", n.name))
		);
		let p = Paths::from_home(&n.home);
		let mut c = Config::load(&p).unwrap();
		c.mesh.gossip_s = 1;
		c.env.path = std::env::var("PATH").unwrap_or_default();
		c.jobs.probe_tools.clear();
		c.stash.min_free_gb = 0;
		c.presence.source = "none".into();
		// A busy test machine must not add the pressure hint to the hook output these tests compare.
		c.hints.pressure = false;
		match n.name {
			"a" => c.policy.introduced_allow = vec![Permission::Message, Permission::Jobs],
			"c" => c.policy.introduced_allow = vec![Permission::Message, Permission::Store],
			"d" => c.policy.introduced_send = vec![Grant::Jobs, Grant::Notify],
			_ => {}
		}
		tweak(n, &mut c);
		c.save(&p).unwrap();
	}

	/// Until every node sees all four online, reachable, and with a built `NodeInfo` (a daemon's first gossip is a
	/// placeholder without os, caps or `accepts_jobs_from`).
	fn settle(&self) {
		for n in &self.nodes {
			until(&format!("{} to see all four nodes", n.name), || {
				let on = n.online();
				NAMES.iter().all(|x| on.iter().any(|o| o == x))
			});
		}
	}

	fn node(&self, name: &str) -> &Node {
		self.nodes.iter().find(|n| n.name == name).unwrap()
	}
}

impl Drop for Mesh {
	fn drop(&mut self) {
		if std::thread::panicking() {
			for n in &self.nodes {
				let log = std::fs::read_to_string(n.path("state/daemon.log")).unwrap_or_default();
				let lines: Vec<&str> = log.lines().collect();
				eprintln!("--- {} daemon.log (tail) ---", n.name);
				for l in &lines[lines.len().saturating_sub(40)..] {
					eprintln!("{l}");
				}
			}
		}
		// d first: an auto-started daemon may dial c again and must not start c's daemon once c stopped.
		for n in self.nodes.iter().rev() {
			shutdown(&n.path("state/daemon.sock"));
			let end = Instant::now() + Duration::from_secs(5);
			while !procs(&n.home).is_empty() && Instant::now() < end {
				std::thread::sleep(Duration::from_millis(50));
			}
		}
		for n in &self.nodes {
			for p in procs(&n.home) {
				kill(p);
			}
		}
	}
}

/// A fresh folder for a test's nodes, short enough for their Unix sockets (about 108 bytes) on every OS.
fn scratch() -> tempfile::TempDir {
	let tmp = std::env::temp_dir();
	let base = if cfg!(unix) && tmp.as_os_str().len() > 40 {
		PathBuf::from("/tmp")
	} else {
		tmp
	};
	tempfile::Builder::new().prefix("sc-e2e").tempdir_in(base).unwrap()
}

/// Ask the daemon at `sock` to stop, waiting up to 2 s for its answer.
#[cfg(unix)]
fn shutdown(sock: &Path) {
	if let Ok(mut s) = std::os::unix::net::UnixStream::connect(sock) {
		let _ = s.set_read_timeout(Some(Duration::from_secs(2)));
		let _ = s.write_all(b"{\"op\":\"shutdown\"}\n");
		let _ = s.read(&mut [0u8; 256]);
	}
}

/// Ask the daemon at `sock` (a file naming its pipe) to stop and read its answer.
#[cfg(windows)]
fn shutdown(sock: &Path) {
	let Ok(name) = std::fs::read_to_string(sock) else {
		return;
	};
	if let Ok(mut s) = std::fs::OpenOptions::new().read(true).write(true).open(name.trim()) {
		let _ = s.write_all(b"{\"op\":\"shutdown\"}\n");
		let _ = s.read(&mut [0u8; 256]);
	}
}

/// The `--exec` dial that runs `link` as node `to`: `env` with its home on Unix; on Windows a `.cmd` file setting
/// it (the dial is split with POSIX rules, so it carries one quoted path and no variables).
fn link_command(to: &Node) -> String {
	let h = to.home.display().to_string();
	if cfg!(unix) {
		return format!(
			"env {} {} {} link --from {{self}}",
			q(&format!("SHARED_COMPUTE_HOME={h}")),
			q(&format!("HOME={h}")),
			q(BIN)
		);
	}
	let script = to.home.parent().unwrap().join(format!("link-{}.cmd", to.name));
	let text = format!(
		"@set \"SHARED_COMPUTE_HOME={h}\"\r\n@set \"HOME={h}\"\r\n@set \"USERPROFILE={h}\"\r\n@\"{BIN}\" link --from %1\r\n"
	);
	std::fs::write(&script, text).unwrap();
	format!("{} {{self}}", q(&script.display().to_string()))
}

/// 300 KiB of bytes that are not text (zeros included), more than one 256 KiB blob chunk.
fn binary_blob() -> Vec<u8> {
	let mut x: u32 = 0x1234_5678;
	(0..300 * 1024)
		.map(|i| {
			x = x.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
			if i % 7 == 0 { 0 } else { (x >> 24) as u8 }
		})
		.collect()
}

fn echo_server() -> String {
	let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
	let addr = l.local_addr().unwrap().to_string();
	std::thread::spawn(move || {
		for s in l.incoming().flatten() {
			std::thread::spawn(move || {
				let mut r = s.try_clone().unwrap();
				let mut w = s;
				let _ = std::io::copy(&mut r, &mut w);
			});
		}
	});
	addr
}

fn free_port() -> u16 {
	std::net::TcpListener::bind("127.0.0.1:0")
		.unwrap()
		.local_addr()
		.unwrap()
		.port()
}

fn find_file(dir: &Path, name: &str) -> Option<PathBuf> {
	for e in std::fs::read_dir(dir).ok()?.flatten() {
		let p = e.path();
		if p.is_dir() {
			if let Some(f) = find_file(&p, name) {
				return Some(f);
			}
		} else if p.file_name().is_some_and(|f| f == name) {
			return Some(p);
		}
	}
	None
}

fn by_id<'a>(items: &'a [Value], id: &str) -> Option<&'a Value> {
	items.iter().find(|m| m["id"] == id)
}

#[test]
fn messages_files_replies_and_traffic() {
	let m = Mesh::new(|_, _| {});
	let (a, d) = (m.node("a"), m.node("d"));

	let status = d.ok(&["status"]).stdout;
	assert!(status.contains("node") && status.contains("c (dialed"), "{status}");
	let nodes = a.ok(&["nodes"]).stdout;
	for n in NAMES {
		assert!(
			nodes
				.lines()
				.any(|l| l.starts_with(&format!("{n} ")) && l.contains("online")),
			"{nodes}"
		);
	}

	// A Claude session on a, registered by its hook; d sees it through gossip.
	let o = a.hook(SID);
	assert_eq!((o.code, o.stdout.as_str()), (Some(0), ""), "{}", o.stderr);
	let mine = a.json(&["sessions"]);
	assert!(mine.as_array().unwrap().iter().any(|s| s["id"] == SID), "{mine}");
	until("d to see a's session", || {
		let all = d.json(&["sessions", "--all"]);
		all.as_array()
			.unwrap()
			.iter()
			.any(|s| s["id"] == SID && s["node"] == "a")
	});

	// d -> a across c and b; the next hook call shows it as additionalContext.
	let target = format!("claude:{SID}@a");
	let id1 = d.ok(&["send", &target, "hello", "from", "d"]).stdout.trim().to_string();
	let got = a.json(&["inbox", "--session", &format!("claude:{SID}"), "--wait", "20"]);
	let m1 = by_id(got.as_array().unwrap(), &id1).unwrap_or_else(|| panic!("{got}"));
	assert_eq!(
		(m1["text"].as_str(), m1["from_node"].as_str()),
		(Some("hello from d"), Some("d"))
	);
	let o = a.hook(SID);
	let v: Value = serde_json::from_str(&o.stdout).unwrap_or_else(|_| panic!("{} {}", o.stdout, o.stderr));
	let ctx = v["hookSpecificOutput"]["additionalContext"].as_str().unwrap();
	assert!(
		ctx.contains("hello from d") && ctx.contains("not from your user") && ctx.contains(&id1),
		"{ctx}"
	);
	assert_eq!(v["hookSpecificOutput"]["hookEventName"], "UserPromptSubmit");

	// A binary attachment arrives verified under a's received folder.
	let blob = binary_blob();
	std::fs::write(d.path("blob.bin"), &blob).unwrap();
	let blob_path = d.path("blob.bin").display().to_string();
	let id2 = d
		.ok(&["send", &target, "file", "for", "you", "--attach", &blob_path])
		.stdout
		.trim()
		.to_string();
	let received = a.path("cache/received/d");
	let mut at = PathBuf::new();
	until("the attachment on a", || {
		let items = a.inbox(&format!("claude:{SID}"));
		let Some(p) = by_id(&items, &id2).and_then(|m| m["attachments"][0]["path"].as_str()) else {
			return false;
		};
		at = PathBuf::from(p);
		!p.is_empty() && std::fs::read(p).is_ok_and(|b| b == blob)
	});
	assert!(
		at.starts_with(&received) && at.ends_with("blob.bin"),
		"{}",
		at.display()
	);

	// a answers the first message; the reply reaches d (whatever session d's `send` was stamped with).
	let id3 = a
		.ok(&["send", "--reply", &id1, "pong", "from", "a"])
		.stdout
		.trim()
		.to_string();
	until("the reply on d", || {
		let v = d.json(&["inbox"]);
		v.as_array()
			.unwrap()
			.iter()
			.any(|m| m["id"] == id3 && m["text"] == "pong from a" && m["reply_to"] == id1 && m["from_node"] == "a")
	});

	// Traffic: out on d with a's session reached, in on a.
	let reached = json!({"node": "a", "agent": "claude", "id": SID});
	until("d's traffic to show the delivery", || {
		let t = d.json(&["traffic"]);
		t.as_array().unwrap().iter().any(|e| {
			e["id"] == id1 && e["direction"] == "out" && e["delivered"].as_array().is_some_and(|l| l.contains(&reached))
		})
	});
	let t = a.json(&["traffic", "--since", "600"]);
	assert!(
		t.as_array()
			.unwrap()
			.iter()
			.any(|e| e["id"] == id1 && e["direction"] == "in" && e["from_node"] == "d"),
		"{t}"
	);
}

#[cfg(unix)]
#[test]
fn jobs_across_the_chain() {
	let m = Mesh::new(|n, c| {
		if n.name == "a" {
			// a takes jobs only when named, and its PATH holds a fake agent and no real one.
			c.jobs.auto_place = false;
			if cfg!(unix) {
				c.env.path = format!("{}:/usr/bin:/bin", n.path("bin").display());
			}
		}
		if n.name == "b" {
			let (log, up) = (n.path("runner.log"), n.path("env-up"));
			let (log, up) = (q(&log.display().to_string()), q(&up.display().to_string()));
			c.capabilities.push(CapabilityConfig {
				id: "env/fake".into(),
				description: "fake environment".into(),
				probe: Some(format!("test -e {up}")),
				runner: Some(RunnerConfig {
					start: Some(format!("touch {up} && echo start >> {log}")),
					sync_in: Some(format!("echo sync_in >> {log}")),
					run: format!("echo run >> {log} && cd {{workdir}}/{{cwd}} && sh -c {{cmd_sh}}"),
					sync_out: Some(format!("echo sync_out >> {log}")),
					..Default::default()
				}),
				..Default::default()
			});
		}
	});
	let (b, d) = (m.node("b"), m.node("d"));
	let ws = d.path("ws");
	std::fs::create_dir(&ws).unwrap();
	std::fs::write(ws.join("in.txt"), "v1\n").unwrap();

	// Exit code and both streams come back across three hops.
	let o = d.sc_in(
		&ws,
		&["run", "--on", "a", "--", "sh", "-c", "echo out; echo err >&2; exit 7"],
	);
	assert_eq!(o.code, Some(7), "{}", o.stderr);
	assert_eq!(o.stdout, "out\n");
	assert!(
		o.stderr.contains("err") && o.stderr.contains("running on a"),
		"{}",
		o.stderr
	);

	// A changed input is synced again and the file the job made comes back.
	std::fs::write(ws.join("in.txt"), "v2\n").unwrap();
	let o = d.sc_in(
		&ws,
		// A file the manifest never listed comes back only when `--out` asks for it.
		&[
			"run",
			"--on",
			"a",
			"--out",
			"made.txt",
			"--",
			"sh",
			"-c",
			"tr a-z A-Z < in.txt > made.txt",
		],
	);
	assert_eq!(o.code, Some(0), "{}", o.stderr);
	assert!(o.stderr.contains("back: made.txt"), "{}", o.stderr);
	assert_eq!(std::fs::read_to_string(ws.join("made.txt")).unwrap(), "V2\n");

	// `--needs` picks b's declared capability and runs through its runner, starting it first.
	let o = d.sc_in(
		&ws,
		&[
			"run",
			"--needs",
			"env/fake",
			"--",
			"sh",
			"-c",
			"echo via runner; cat in.txt",
		],
	);
	assert_eq!(o.code, Some(0), "{}", o.stderr);
	assert_eq!(o.stdout, "via runner\nv2\n");
	assert!(o.stderr.contains("running on b via env/fake"), "{}", o.stderr);
	assert_eq!(
		std::fs::read_to_string(b.path("runner.log")).unwrap(),
		"start\nsync_in\nrun\nsync_out\n"
	);

	// c does not let d run jobs.
	let o = d.sc_in(&ws, &["run", "--on", "c", "--", "touch", "ran-on-c"]);
	assert_eq!(o.code, Some(125), "{}{}", o.stdout, o.stderr);
	assert!(o.stderr.contains("does not accept jobs from d"), "{}", o.stderr);
	assert!(find_file(&m.node("c").home, "ran-on-c").is_none() && !ws.join("ran-on-c").exists());

	// No inputs: an empty folder there, and what the job leaves comes back.
	let o = d.sc_in(
		&ws,
		&[
			"run",
			"--on",
			"a",
			"--no-inputs",
			"--",
			"sh",
			"-c",
			"ls -A; printf gen > gen.txt",
		],
	);
	assert_eq!(o.code, Some(0), "{}", o.stderr);
	assert_eq!(o.stdout, "", "the job saw synced files");
	assert_eq!(std::fs::read_to_string(ws.join("gen.txt")).unwrap(), "gen");

	let jobs = d.json(&["jobs"]);
	let on = |node: &str| {
		jobs.as_array()
			.unwrap()
			.iter()
			.filter(|j| j["executor"] == node)
			.count()
	};
	assert_eq!((on("a"), on("b")), (3, 1), "{jobs}");

	// A dry run ranks every node the way a run would: a only with --on.
	let o = d.sc_in(&ws, &["run", "--dry-run", "--json", "--", "true"]);
	assert_eq!(o.code, Some(0), "{}", o.stderr);
	let cands = o.json();
	let a = by_node(&cands, "a");
	assert_eq!(a["eligible"], false, "{cands}");
	assert!(a["notes"].to_string().contains("takes jobs only with --on"), "{cands}");
	let o = d.sc_in(&ws, &["run", "--dry-run", "--json", "--on", "a", "--", "true"]);
	assert_eq!(by_node(&o.json(), "a")["eligible"], true, "{}", o.stdout);

	// An agent runs headless in a's home folder, the prompt one argument, nothing sent back.
	if cfg!(unix) {
		let a = m.node("a");
		std::fs::create_dir_all(a.path("bin")).unwrap();
		let fake = a.path("bin/claude");
		std::fs::write(&fake, "#!/bin/sh\npwd\nfor x; do echo \"[$x]\"; done\n").unwrap();
		#[cfg(unix)]
		{
			use std::os::unix::fs::PermissionsExt;
			std::fs::set_permissions(&fake, std::fs::Permissions::from_mode(0o755)).unwrap();
		}
		// The agent's job is rooted at a private folder under d's cache, and nothing comes back to d.
		let before = std::fs::read_dir(&d.home).unwrap().count();
		let o = d.sc_in(&ws, &["agent", "--on", "a", "say", "it's", "$HOME"]);
		assert_eq!(o.code, Some(0), "{}", o.stderr);
		assert_eq!(
			o.stdout,
			format!(
				"{}\n[-p]\n[--dangerously-skip-permissions]\n[--]\n[say it's $HOME]\n",
				a.home.display()
			)
		);
		assert_eq!(std::fs::read_dir(&d.home).unwrap().count(), before);
		let o = d.sc_in(&ws, &["agent", "--on", "a", "--agent", "vibe", "hi"]);
		assert_eq!(o.code, Some(127), "{}", o.stderr);
		assert!(o.stderr.contains("vibe is not installed on"), "{}", o.stderr);
	}
}

#[cfg(unix)]
fn by_node<'a>(cands: &'a Value, node: &str) -> &'a Value {
	cands
		.as_array()
		.unwrap()
		.iter()
		.find(|c| c["node"] == node)
		.unwrap_or_else(|| panic!("no {node} in {cands}"))
}

/// `jobs_across_the_chain` with `cmd` on Windows: the default shell, runner stages in `cmd` too.
#[cfg(windows)]
#[test]
fn jobs_across_the_chain_with_cmd() {
	let m = Mesh::new(|n, c| {
		if n.name == "b" {
			let (log, up) = (
				n.path("runner.log").display().to_string(),
				n.path("env-up").display().to_string(),
			);
			c.capabilities.push(CapabilityConfig {
				id: "env/fake".into(),
				description: "fake environment".into(),
				probe: Some(format!("if exist {up} (exit 0) else (exit 1)")),
				runner: Some(RunnerConfig {
					start: Some(format!("type nul > {up} && echo start>> {log}")),
					sync_in: Some(format!("echo sync_in>> {log}")),
					run: format!("(echo run)>> {log} && cd /d {{workdir}} && {{cmd}}"),
					sync_out: Some(format!("echo sync_out>> {log}")),
					..Default::default()
				}),
				..Default::default()
			});
		}
	});
	let (b, d) = (m.node("b"), m.node("d"));
	let ws = d.path("ws");
	std::fs::create_dir_all(ws.join("sub")).unwrap();
	std::fs::write(ws.join("in.txt"), "v1\n").unwrap();
	std::fs::write(ws.join("sub").join("deep.txt"), "deep\n").unwrap();

	// Exit code and both streams come back across three hops.
	let o = d.sc_in(
		&ws,
		&["run", "--on", "a", "--", "cmd", "/C", "echo out& echo err 1>&2& exit 7"],
	);
	assert_eq!(o.code, Some(7), "{}", o.stderr);
	assert_eq!(o.stdout, "out\r\n");
	assert!(
		o.stderr.contains("err") && o.stderr.contains("running on a"),
		"{}",
		o.stderr
	);

	// A changed input is synced again, nested folders arrive, and the file the job made comes back.
	std::fs::write(ws.join("in.txt"), "v2\n").unwrap();
	let o = d.sc_in(
		&ws,
		&[
			"run",
			"--on",
			"a",
			"--out",
			"made.txt",
			"--",
			"cmd",
			"/C",
			"type in.txt sub\\deep.txt > made.txt",
		],
	);
	assert_eq!(o.code, Some(0), "{}", o.stderr);
	assert!(o.stderr.contains("back: made.txt"), "{}", o.stderr);
	let made = std::fs::read_to_string(ws.join("made.txt")).unwrap();
	assert!(made.contains("v2") && made.contains("deep"), "{made}");

	// `--needs` picks b's declared capability and runs through its runner, starting it first.
	let o = d.sc_in(
		&ws,
		&["run", "--needs", "env/fake", "--", "cmd", "/C", "echo via runner"],
	);
	assert_eq!(o.code, Some(0), "{}", o.stderr);
	assert_eq!(o.stdout, "via runner\r\n");
	assert!(o.stderr.contains("running on b via env/fake"), "{}", o.stderr);
	assert_eq!(
		std::fs::read_to_string(b.path("runner.log")).unwrap(),
		"start\r\nsync_in\r\nrun\r\nsync_out\r\n"
	);

	// c does not let d run jobs.
	let o = d.sc_in(&ws, &["run", "--on", "c", "--", "cmd", "/C", "type nul > ran-on-c"]);
	assert_eq!(o.code, Some(125), "{}{}", o.stdout, o.stderr);
	assert!(o.stderr.contains("does not accept jobs from d"), "{}", o.stderr);

	// No inputs: an empty folder there, and what the job leaves comes back.
	let o = d.sc_in(
		&ws,
		&[
			"run",
			"--on",
			"a",
			"--no-inputs",
			"--",
			"cmd",
			"/C",
			"dir /b & echo gen> gen.txt",
		],
	);
	assert_eq!(o.code, Some(0), "{}", o.stderr);
	assert_eq!(o.stdout, "", "the job saw synced files");
	assert_eq!(std::fs::read_to_string(ws.join("gen.txt")).unwrap().trim(), "gen");
}

#[test]
fn stash_push_and_forward() {
	let echo = echo_server();
	let other = echo_server();
	let allowed = echo.clone();
	let m = Mesh::new(move |n, c| match n.name {
		"c" => c.stash.max_gb = 1,
		"b" => c.tunnel.allow = vec![allowed.clone()],
		_ => {}
	});
	let (a, c, d) = (m.node("a"), m.node("c"), m.node("d"));

	// Stash a folder from d on c, freeing the local copy; bring it back; delete it there.
	let keep = d.path("keep");
	std::fs::create_dir_all(keep.join("sub")).unwrap();
	let blob = binary_blob();
	std::fs::write(keep.join("x.bin"), &blob).unwrap();
	std::fs::write(keep.join("sub/y.txt"), "nested").unwrap();
	let k = keep.display().to_string();
	let o = d.ok(&["stash", "put", &k, "--on", "c", "--remove-local"]);
	let id = o.stdout.lines().last().unwrap().trim().to_string();
	assert!(!keep.exists(), "the local copy stayed: {}", o.stderr);
	let held = c.path("cache/stash/d");
	assert!(find_file(&held, "x.bin").is_some_and(|p| std::fs::read(p).unwrap() == blob));
	let ls = d.json(&["stash", "ls"]);
	let e = by_id(ls.as_array().unwrap(), &id).unwrap_or_else(|| panic!("{ls}"));
	assert_eq!(
		(e["holder"].as_str(), e["local_removed"].as_bool()),
		(Some("c"), Some(true)),
		"{e}"
	);
	let text = d.ok(&["stash", "ls"]).stdout;
	assert!(text.contains(&id[..8]) && text.contains("removed"), "{text}");

	d.ok(&["stash", "get", &id[..8]]);
	assert_eq!(std::fs::read(keep.join("x.bin")).unwrap(), blob);
	assert_eq!(std::fs::read_to_string(keep.join("sub/y.txt")).unwrap(), "nested");
	d.ok(&["stash", "rm", &id]);
	assert!(find_file(&held, "x.bin").is_none(), "c still holds it");
	let ls = d.json(&["stash", "ls"]);
	assert!(
		by_id(ls.as_array().unwrap(), &id).is_none_or(|e| e["state"] != "stored"),
		"{ls}"
	);

	// Push a file into a's received folder.
	std::fs::write(d.path("note.txt"), "pushed").unwrap();
	let o = d.ok(&["push", "a", &d.path("note.txt").display().to_string()]);
	// The origin names the folder relative to the receiver's cache folder, which it cannot know.
	let dir = o.stdout.trim();
	assert!(dir.starts_with("received/d/"), "{dir}");
	assert_eq!(
		std::fs::read_to_string(a.path("cache").join(dir).join("note.txt")).unwrap(),
		"pushed"
	);

	// Forward from d to an echo server through b's allow-list.
	let port = free_port();
	let listen = format!("127.0.0.1:{port}");
	let child = d.command(&["forward", "b", &echo, "--listen", &listen], false).spawn();
	let bg = Bg(child.unwrap());
	let mut s = None;
	until("the forward to listen", || {
		s = std::net::TcpStream::connect(&listen).ok();
		s.is_some()
	});
	let mut s = s.unwrap();
	s.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
	s.write_all(b"ping").unwrap();
	let mut buf = [0u8; 4];
	let n = s.read(&mut buf).unwrap_or(0);
	drop(bg);
	assert_eq!(&buf[..n], b"ping");

	// A target not on the list fails at once with b's reason, and nothing listens.
	let listen = format!("127.0.0.1:{}", free_port());
	let o = d.sc(&["forward", "b", &other, "--listen", &listen]);
	assert_ne!(o.code, Some(0), "{}{}", o.stdout, o.stderr);
	assert!(
		o.stderr.contains(&format!("b refused: {other} is not in tunnel.allow")),
		"{}",
		o.stderr
	);
	assert!(std::net::TcpStream::connect(&listen).is_err(), "it listened anyway");
}

#[test]
fn presence_and_notices() {
	let m = Mesh::new(|n, c| {
		let file = q(&n.path("notice.txt").display().to_string());
		let idle = match n.name {
			"a" => "echo 1000",
			"b" => "echo 900000",
			_ => return,
		};
		c.presence.source = "command".into();
		c.presence.idle_command = idle.into();
		c.notify.command = if cfg!(windows) {
			// Notify commands run in PowerShell there.
			format!(
				"Set-Content -NoNewline -LiteralPath '{}' -Value (@($env:SC_TOPIC,$env:SC_TITLE,$env:SC_BODY,\
				 $env:SC_URGENCY,$env:SC_FROM) -join '|')",
				n.path("notice.txt").display()
			)
		} else {
			format!(
				"printf '%s|%s|%s|%s|%s' \"$SC_TOPIC\" \"$SC_TITLE\" \"$SC_BODY\" \"$SC_URGENCY\" \"$SC_FROM\" > {file}"
			)
		};
	});
	// What a notice file holds: `TOPIC|TITLE|BODY|URGENCY|FROM`.
	let notice = |p: &Path| std::fs::read_to_string(p).ok();
	let title = if cfg!(windows) {
		"Build done & type nul > pwned"
	} else {
		"Build done; $(touch pwned)"
	};
	let (a, b, d) = (m.node("a"), m.node("b"), m.node("d"));
	until("d to see a as active", || {
		d.sc(&["presence", "--active"]).stdout == "a\n"
	});
	assert_eq!(a.ok(&["presence", "--active"]).stdout, "here\n");
	let p = d.json(&["presence"]);
	assert_eq!(p["active"], "a", "{p}");

	let o = d.ok(&["notify", title, "all green", "--topic", "job-finished"]);
	assert_eq!(o.stdout.trim(), "shown on a");
	until("the notice on a", || {
		notice(&a.path("notice.txt")).is_some_and(|s| s == format!("job-finished|{title}|all green|normal|d"))
	});
	assert!(!b.path("notice.txt").exists());
	assert!(find_file(&a.home, "pwned").is_none(), "the title ran as a command");

	let o = d.ok(&["notify", "Direct", "--route", "b", "--urgency", "low"]);
	assert_eq!(o.stdout.trim(), "shown on b");
	until("the notice on b", || {
		notice(&b.path("notice.txt")).is_some_and(|s| s == "notice|Direct||low|d")
	});
}

#[test]
fn custody_survives_restarts_and_autostart() {
	let m = Mesh::new(|_, _| {});
	let (a, c, d) = (m.node("a"), m.node("c"), m.node("d"));
	let o = d.hook(SID);
	assert_eq!(o.code, Some(0));

	d.kill();
	until("c to lose d", || !c.links().contains(&"d".to_string()));
	// No send attempt while a still routes to d: each one moves the custody resend to a later tier.
	until("a to lose its route to d", || {
		let v = a.json(&["nodes"]);
		v.as_array()
			.unwrap()
			.iter()
			.all(|n| n["info"]["name"] != "d" || n["hops"].is_null())
	});
	let id = a
		.ok(&["send", &format!("claude:{SID}@d"), "while", "you", "were", "away"])
		.stdout
		.trim()
		.to_string();
	until("a's outbox to hold it", || {
		a.json(&["status"])["outbox"].as_u64() >= Some(1)
	});

	// The origin's custody is on disk: a killed and restarted origin still holds it.
	a.kill();
	a.start();
	assert!(a.json(&["status"])["outbox"].as_u64() >= Some(1));

	// d comes back by auto-start (the only command here run without SHARED_COMPUTE_NO_AUTOSTART).
	let wait = ["inbox", "--session", &format!("claude:{SID}"), "--wait", "40", "--json"];
	let o = finish(d.command(&wait, true), "", 3 * WAIT);
	assert_eq!(o.code, Some(0), "{}", o.stderr);
	assert!(
		by_id(o.json().as_array().unwrap(), &id).is_some_and(|m| m["text"] == "while you were away"),
		"{}",
		o.stdout
	);
	assert!(!procs(&d.home).is_empty(), "d's daemon was not auto-started");
	until("a's outbox to empty", || a.json(&["status"])["outbox"] == 0);
}

#[test]
fn protocol_2_keys_in_configs_move_to_v2_by_themselves() {
	let m = Mesh::new(|_, _| {});
	let (a, b) = (m.node("a"), m.node("b"));
	let (pa, pb) = (Paths::from_home(&a.home), Paths::from_home(&b.home));
	let ia = sc_config::load_or_create_identity(&pa, "a").unwrap();
	let ib = sc_config::load_or_create_identity(&pb, "b").unwrap();
	// As protocol 2 left them: each holds the other's ed25519 key.
	a.kill();
	b.kill();
	assert!(Config::set_peer_key(&pa, "b", &ib.legacy_public()).unwrap());
	assert!(Config::set_peer_key(&pb, "a", &ia.legacy_public()).unwrap());
	b.start();
	a.start();
	let held = |p: &Paths, n: &str| Config::load(p).unwrap().peer(n).unwrap().key.clone();
	until("a and b to pin each other's v2 key", || {
		held(&pa, "b") == ib.public() && held(&pb, "a") == ia.public()
	});
	m.settle();
	assert!(
		a.links().contains(&"b".to_string()),
		"the link stays up after the reload"
	);
}

#[test]
fn restarted_introducer_keeps_the_links_it_introduced() {
	let m = Mesh::new(|_, _| {});
	let (b, d) = (m.node("b"), m.node("d"));
	b.kill();
	b.start();
	until("d to see all four again", || {
		let s = d.json(&["status"]);
		let stopped = s["down"].as_array().unwrap().iter().find(|l| l["stopped"] == true);
		assert!(stopped.is_none(), "d stopped dialing after b restarted: {s}");
		let on = d.online();
		NAMES.iter().all(|x| on.iter().any(|o| o == x))
	});
	m.settle();
}

struct Mcp {
	stdin: ChildStdin,
	lines: Receiver<String>,
	_child: Bg,
}

impl Mcp {
	fn new(n: &Node) -> Self {
		let mut child = Bg(n.command(&["mcp"], false).spawn().unwrap());
		let stdin = child.0.stdin.take().unwrap();
		let out = child.0.stdout.take().unwrap();
		let (tx, lines) = std::sync::mpsc::channel();
		std::thread::spawn(move || {
			for l in BufReader::new(out).lines().map_while(Result::ok) {
				let _ = tx.send(l);
			}
		});
		Self {
			stdin,
			lines,
			_child: child,
		}
	}

	fn send(&mut self, v: &Value) {
		writeln!(self.stdin, "{v}").unwrap();
	}

	/// The reply to request `id`.
	fn call(&mut self, id: u64, method: &str, params: Value) -> Value {
		self.send(&json!({"jsonrpc": "2.0", "id": id, "method": method, "params": params}));
		loop {
			let line = self.lines.recv_timeout(2 * WAIT).expect("an MCP reply");
			let v: Value = serde_json::from_str(&line).unwrap_or_else(|e| panic!("{e}: {line}"));
			if v["id"] == id {
				return v;
			}
		}
	}
}

#[test]
fn mcp_server_over_the_mesh() {
	let m = Mesh::new(|_, _| {});
	let (a, d) = (m.node("a"), m.node("d"));
	assert_eq!(a.hook(SID).code, Some(0));
	let ws = d.path("ws");
	std::fs::create_dir(&ws).unwrap();

	let mut mcp = Mcp::new(d);
	let init = mcp.call(
		1,
		"initialize",
		json!({"protocolVersion": "2025-03-26", "capabilities": {}, "clientInfo": {"name": "e2e", "version": "0"}}),
	);
	assert_eq!(init["result"]["serverInfo"]["name"], "shared-compute", "{init}");
	mcp.send(&json!({"jsonrpc": "2.0", "method": "notifications/initialized"}));
	let tools = mcp.call(2, "tools/list", json!({}));
	let names: Vec<&str> = tools["result"]["tools"]
		.as_array()
		.unwrap()
		.iter()
		.map(|t| t["name"].as_str().unwrap())
		.collect();
	assert!(
		names.contains(&"send_message") && names.contains(&"run_job"),
		"{names:?}"
	);

	let sent = mcp.call(
		3,
		"tools/call",
		json!({"name": "send_message", "arguments": {"to": format!("claude:{SID}@a"), "message": "via mcp"}}),
	);
	assert_eq!(sent["result"]["isError"], false, "{sent}");
	let got = a.json(&["inbox", "--session", &format!("claude:{SID}"), "--wait", "20"]);
	let item = got.as_array().unwrap().iter().find(|m| m["text"] == "via mcp");
	let id = item.unwrap_or_else(|| panic!("{got}"))["id"].as_str().unwrap();
	assert!(
		sent["result"]["content"][0]["text"].as_str().unwrap().contains(id),
		"{sent}"
	);

	let run = mcp.call(
		4,
		"tools/call",
		json!({"name": "run_job", "arguments": {"command": if cfg!(windows) { "echo mcp-ok& ver" } else { "echo mcp-ok; uname -s" }, "cwd": ws, "on": "a"}}),
	);
	let t = run["result"]["content"][0]["text"].as_str().unwrap_or_default();
	assert_eq!(run["result"]["isError"], false, "{run}");
	assert!(t.contains("exit code 0") && t.contains("mcp-ok"), "{t}");
}

#[cfg(target_os = "linux")]
#[test]
fn group_sandbox_refusal_reaches_sender_and_owner() {
	use sc_config::SandboxMode;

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
		c.env.path = std::env::var("PATH").unwrap_or_default();
		c.jobs.probe_tools.clear();
		c.presence.source = "none".into();
		c.hints.pressure = false;
		if n.name == "a" {
			c.jobs.sandbox = SandboxMode::Never;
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
		"group",
		"create",
		"team",
		"--allow",
		"message,introduce,jobs,store,tunnel",
		"--send",
		"jobs,store,notify",
		"--share-sessions",
		"true",
	]);
	a.ok(&[
		"peer",
		"add",
		"b",
		&keys[1],
		"--group",
		"team",
		"--exec",
		&link_command(&b),
	]);
	b.ok(&[
		"peer",
		"add",
		"a",
		&keys[0],
		"--allow",
		"message,jobs",
		"--exec",
		&link_command(&a),
	]);
	let _stop = Stopping(vec![&a, &b]);
	a.start();
	b.start();
	until("b to receive a's group-scoped info", || {
		b.json(&["nodes"])
			.as_array()
			.unwrap()
			.iter()
			.any(|n| n["info"]["name"] == "a" && n["info"]["group_jobs_refused"] == true)
	});

	let shown = a.ok(&["group", "show", "team"]).stdout;
	assert!(shown.contains("allow=jobs,store,tunnel"), "{shown}");
	assert!(shown.contains("send=jobs,store,notify"), "{shown}");
	assert!(shown.contains("share_sessions=true"), "{shown}");
	let status = a.ok(&["status"]).stdout;
	assert!(status.contains("widened groups") && status.contains("team"), "{status}");
	let doctor = a.sc(&["doctor"]).stdout;
	assert!(
		doctor.contains("WARN  group") && doctor.contains("widens defaults"),
		"{doctor}"
	);

	assert_eq!(a.hook(SID).code, Some(0));
	until("b to see a's shared session", || {
		b.json(&["sessions", "--all"])
			.as_array()
			.unwrap()
			.iter()
			.any(|s| s["node"] == "a" && s["id"] == SID)
	});

	let where_out = b.sc(&["where", "--json", "gpu/nvidia"]);
	assert!(
		matches!(where_out.code, Some(0 | 1)),
		"{}{}",
		where_out.stdout,
		where_out.stderr
	);
	let where_ = where_out.json();
	let reason = sc_jobs::GROUP_SANDBOX_REFUSAL;
	for part in [
		"job comes from a group member",
		"this group's jobs must run in a sandbox",
		"[jobs] sandbox = \"never\"",
		"Set [jobs] sandbox = \"group\"",
		"this group's sandbox = false",
	] {
		assert!(reason.contains(part), "{reason}");
	}
	let a_candidate = where_
		.as_array()
		.unwrap()
		.iter()
		.find(|c| c["node"] == "a")
		.unwrap_or_else(|| panic!("{where_}"));
	assert_eq!(a_candidate["eligible"], false, "{where_}");
	assert!(
		a_candidate["notes"]
			.as_array()
			.unwrap()
			.iter()
			.any(|n| n.as_str().is_some_and(|s| s == reason)),
		"{where_}"
	);

	let refused = b.sc(&["run", "--on", "a", "--no-inputs", "--no-return", "--", "true"]);
	assert_ne!(refused.code, Some(0), "{}{}", refused.stdout, refused.stderr);
	assert!(refused.stderr.contains(reason), "{}{}", refused.stdout, refused.stderr);
	let log = std::fs::read_to_string(a.path("state/daemon.log")).unwrap();
	let warnings = log.lines().filter(|l| l.contains("refused a group job")).count();
	assert_eq!(warnings, 1, "{log}");
	let status = a.ok(&["status"]).stdout;
	assert!(
		status.contains("recent group refusal") && status.contains(reason),
		"{status}"
	);
	let doctor = a.sc(&["doctor"]).stdout;
	assert!(
		doctor.contains("WARN  group job") && doctor.contains(reason),
		"{doctor}"
	);

	let ws = b.path("project");
	std::fs::create_dir(&ws).unwrap();
	let mut mcp = Mcp::new(&b);
	let init = mcp.call(
		1,
		"initialize",
		json!({"protocolVersion": "2025-03-26", "capabilities": {}, "clientInfo": {"name": "e2e", "version": "0"}}),
	);
	assert_eq!(init["result"]["serverInfo"]["name"], "shared-compute", "{init}");
	mcp.send(&json!({"jsonrpc": "2.0", "method": "notifications/initialized"}));
	let run = mcp.call(
		2,
		"tools/call",
		json!({"name": "run_job", "arguments": {"command": "true", "cwd": ws, "on": "a"}}),
	);
	let result = run["result"]["content"][0]["text"].as_str().unwrap_or_default();
	assert!(result.contains(sc_jobs::GROUP_SANDBOX_REFUSAL), "{run}");
	until("a to log both group job refusals", || {
		std::fs::read_to_string(a.path("state/daemon.log"))
			.is_ok_and(|log| log.lines().filter(|l| l.contains("refused a group job")).count() == 2)
	});

	a.ok(&["group", "set", "team", "--sandbox", "false"]);
	until("b to receive a's unsandboxed group info", || {
		b.json(&["nodes"])
			.as_array()
			.unwrap()
			.iter()
			.any(|n| n["info"]["name"] == "a" && n["info"]["group_jobs_refused"] == false)
	});
	let marker = a.path("owner-only.txt");
	std::fs::write(&marker, "owner access").unwrap();
	let output = b.sc(&[
		"run",
		"--on",
		"a",
		"--no-inputs",
		"--no-return",
		"--",
		"cat",
		marker.to_str().unwrap(),
	]);
	assert_eq!(output.code, Some(0), "{}{}", output.stdout, output.stderr);
	assert_eq!(output.stdout, "owner access");
	let shown = a.ok(&["group", "show", "team"]).stdout;
	assert!(shown.contains("sandbox=false"), "{shown}");
}

/// The commands `shared-compute --help` (or `shared-compute CMD --help` for subcommands) lists.
fn help_commands(args: &[&str]) -> Vec<String> {
	let o = Command::new(BIN).args(args).arg("--help").env_clear().output().unwrap();
	assert!(o.status.success());
	let text = lossy(o.stdout);
	text.lines()
		.skip_while(|l| !l.starts_with("Commands:"))
		.skip(1)
		.take_while(|l| !l.trim().is_empty())
		.filter_map(|l| l.split_whitespace().next().map(String::from))
		.collect()
}

#[test]
fn help_lists_every_design_command() {
	let design = std::fs::read_to_string(Path::new(env!("CARGO_MANIFEST_DIR")).join("../../docs/DESIGN.md")).unwrap();
	let cli = design.split("\n## CLI").nth(1).expect("a CLI section");
	let block = cli.split("```text").nth(1).unwrap().split("```").next().unwrap();
	let top = help_commands(&[]);
	let mut checked = 0;
	for line in block.lines().filter_map(|l| l.strip_prefix("shared-compute ")) {
		// The usage without the description column and bracketed options; alternatives split on `|`.
		let usage = line.split("  ").next().unwrap();
		let (mut depth, mut alts, mut cur) = (0i32, Vec::new(), String::new());
		for ch in usage.chars() {
			match ch {
				'[' | '(' => depth += 1,
				']' | ')' => depth -= 1,
				'|' if depth == 0 => alts.push(std::mem::take(&mut cur)),
				_ if depth == 0 => cur.push(ch),
				_ => {}
			}
		}
		alts.push(cur);
		// Placeholders such as COMMAND are not commands.
		let words: Vec<&str> = alts
			.iter()
			.filter_map(|a| a.split_whitespace().next())
			.filter(|w| w.chars().any(|c| c.is_ascii_lowercase()))
			.collect();
		let Some(&first) = words.first() else { continue };
		if first == "as-admin" && !cfg!(windows) {
			continue;
		}
		assert!(top.iter().any(|t| t == first), "`{first}` missing from --help: {top:?}");
		for w in &words[1..] {
			// Later alternatives are commands too, or subcommands of the first (peer, stash).
			if !top.iter().any(|t| t == w) {
				let sub = help_commands(&[first]);
				assert!(sub.iter().any(|t| t == w), "`{first} {w}` missing from --help: {sub:?}");
			}
			checked += 1;
		}
		checked += 1;
	}
	assert!(checked > 25, "only {checked} commands found in DESIGN.md");
}

/// Two machines that take notes from each other, with the same repository cloned under two URL forms: a note saved
/// on a shows in `note ls` on b, and once in the hook output of a session starting there.
#[test]
fn a_note_reaches_the_other_machine_and_shows_once_at_session_start() {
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
		c.env.path = std::env::var("PATH").unwrap_or_default();
		c.jobs.probe_tools.clear();
		c.presence.source = "none".into();
		c.hints.pressure = false;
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
	let link = link_command(&b);
	a.ok(&[
		"peer",
		"add",
		"b",
		&keys[1],
		"--allow",
		"message,notes",
		"--exec",
		&link,
	]);
	b.ok(&["peer", "add", "a", &keys[0], "--allow", "message,notes"]);
	assert!(a.ok(&["peer", "ls"]).stdout.contains("message,notes"));
	// A group never gets notes, whatever the peer entry says.
	a.ok(&["group", "create", "team"]);
	let o = a.sc(&[
		"peer",
		"add",
		"guest",
		&keys[1],
		"--group",
		"team",
		"--allow",
		"message,notes",
	]);
	assert!(
		o.code != Some(0) && o.stderr.contains("only for own peers outside groups"),
		"{}",
		o.stderr
	);
	let _stop = Stopping(vec![&a, &b]);
	b.start();
	a.start();
	for (n, other) in [(&a, "b"), (&b, "a")] {
		until(&format!("{} to see {other} take its notes", n.name), || {
			n.json(&["nodes"]).as_array().unwrap().iter().any(|x| {
				x["info"]["name"] == other
					&& !x["hops"].is_null()
					&& x["info"]["notes_from"]
						.as_array()
						.is_some_and(|f| f.iter().any(|y| y == n.name))
			})
		});
	}
	let clone = |n: &Node, url: &str| {
		let d = n.path("work/app");
		std::fs::create_dir_all(d.join(".git")).unwrap();
		std::fs::write(d.join(".git/config"), format!("[remote \"origin\"]\n\turl = {url}\n")).unwrap();
		d
	};
	let pa = clone(&a, "https://alice:secret@example.org/alice/app.git");
	let pb = clone(&b, "git@example.org:alice/app");
	let o = a.sc_in(&pa, &["note", "add", "the", "tests", "need", "one", "thread"]);
	assert_eq!(o.code, Some(0), "{}", o.stderr);
	assert_eq!(o.stdout.trim().len(), 32, "{}", o.stdout);
	until("b to list a's note", || {
		b.sc_in(&pb, &["note", "ls"])
			.stdout
			.contains("the tests need one thread")
	});
	let ls = b.sc_in(&pb, &["--json", "note", "ls"]);
	let notes = ls.json();
	assert_eq!(notes[0]["project"], "example.org/alice/app", "{}", ls.stdout);
	assert_eq!(notes[0]["node"], "a");
	assert_eq!(notes[0]["signed"], true, "{}", ls.stdout);

	let hook = |id: &str, event: &str| {
		let input = json!({"session_id": id, "cwd": pb, "hook_event_name": event, "source": "startup"});
		finish(b.command(&["hook", "claude", event], false), &input.to_string(), WAIT)
	};
	let o = hook("notes-session", "SessionStart");
	assert_eq!(o.code, Some(0), "{}", o.stderr);
	assert_eq!(o.stdout.matches("the tests need one thread").count(), 1, "{}", o.stdout);
	assert!(
		o.stdout.contains("notes agents saved in the mesh") && o.stdout.contains("for example.org/alice/app:"),
		"{}",
		o.stdout
	);
	let o = hook("notes-session", "UserPromptSubmit");
	assert!(
		!o.stdout.contains("the tests need one thread"),
		"shown twice: {}",
		o.stdout
	);
}

#[test]
fn a_guest_joins_by_invite_and_sees_only_its_group() {
	let m = Mesh::new(|n, c| {
		if n.name == "a" {
			c.listen.tcp = vec!["127.0.0.1:0".into()];
		}
	});
	let a = m.node("a");
	let at = a.json(&["status"])["listen"][0].as_str().unwrap().to_string();
	// A machine with nothing set up yet: `join` makes its node.
	let e = Node {
		name: "e",
		home: m._root.path().join("e"),
	};
	std::fs::create_dir(&e.home).unwrap();
	struct Stop<'a>(&'a Node);
	impl Drop for Stop<'_> {
		fn drop(&mut self) {
			let _ = self.0.sc(&["daemon", "--stop"]);
			for p in procs(&self.0.home) {
				kill(p);
			}
		}
	}
	let _stop = Stop(&e);

	let mut inviting = Bg(a
		.command(&["invite", "--group", "hack", "--ttl", "2m"], false)
		.spawn()
		.unwrap());
	let mut line = String::new();
	BufReader::new(inviting.0.stdout.take().unwrap())
		.read_line(&mut line)
		.unwrap();
	let code = line.trim().to_string();
	assert!(sc_mesh::invite::parse_code(&code).is_ok(), "{code:?}");
	// Its daemon starts with the join.
	let joined = finish(e.command(&["join", &code, "--at", &at, "--name", "e"], true), "", WAIT);
	assert_eq!(joined.code, Some(0), "{}{}", joined.stdout, joined.stderr);
	// The joiner names its own group: after the inviter, never the inviter's choice.
	assert!(
		joined
			.stderr
			.contains("joined group a through a (its group hack there)"),
		"{}",
		joined.stderr
	);
	let mut err = String::new();
	inviting.0.stderr.take().unwrap().read_to_string(&mut err).unwrap();
	assert!(
		inviting.0.wait().unwrap().success() && err.contains("e joined group hack"),
		"{err}"
	);

	// Over TCP, both ways known; the guest never hears of b, c or d, and they never hear of it.
	until("e to see a", || e.online().contains(&"a".to_string()));
	until("a to see e", || a.online().contains(&"e".to_string()));
	// A job on several machines takes none of a group.
	let o = a.sc(&[
		"run",
		"--detach",
		"--machines",
		"2",
		"--no-inputs",
		"--no-return",
		"--",
		"true",
	]);
	assert!(
		o.code != Some(0) && o.stderr.contains("e: a group's node"),
		"{}",
		o.stderr
	);
	std::thread::sleep(Duration::from_secs(3));
	assert_eq!(e.online(), ["e", "a"]);
	for n in ["b", "c", "d"] {
		assert!(!m.node(n).online().contains(&"e".to_string()), "{n} heard of the guest");
	}
	let groups = e.ok(&["group", "ls"]).stdout;
	assert!(
		groups.lines().any(|l| l.starts_with("a ")) && !groups.contains("hack") && groups.contains("message,introduce"),
		"{groups}"
	);
	let peers = a.ok(&["peer", "ls"]).stdout;
	assert!(
		peers.lines().any(|l| l.starts_with("e ") && l.contains("hack")),
		"{peers}"
	);

	// Leaving drops the inviter and its key on the guest's side.
	e.ok(&["group", "leave", "a"]);
	assert!(!e.ok(&["peer", "ls"]).stdout.contains("a "));
	until("a to lose its link to e", || !a.links().contains(&"e".to_string()));
}

/// Daemons started for these nodes outside a `Mesh`, stopped when the test ends, passed or not.
struct Stopping<'a>(Vec<&'a Node>);

impl Drop for Stopping<'_> {
	fn drop(&mut self) {
		for n in &self.0 {
			if std::thread::panicking() {
				let log = std::fs::read_to_string(n.path("state/daemon.log")).unwrap_or_default();
				let lines: Vec<&str> = log.lines().collect();
				eprintln!("--- {} daemon.log (tail) ---", n.name);
				for l in &lines[lines.len().saturating_sub(30)..] {
					eprintln!("{l}");
				}
			}
			shutdown(&n.path("state/daemon.sock"));
		}
		for n in &self.0 {
			let end = Instant::now() + Duration::from_secs(5);
			while !procs(&n.home).is_empty() && Instant::now() < end {
				std::thread::sleep(Duration::from_millis(50));
			}
			for p in procs(&n.home) {
				kill(p);
			}
		}
	}
}

/// Two machines that listen nowhere: the code alone joins them through a hub, with real processes. The link comes back
/// after the hub's process was killed and started again.
#[test]
fn a_code_leads_through_a_hub() {
	let root = scratch();
	let node = |name| Node {
		name,
		home: root.path().join(name),
	};
	let (a, b) = (node("a"), node("b"));
	for n in [&a, &b] {
		std::fs::create_dir(&n.home).unwrap();
	}
	let _stop = Stopping(vec![&b, &a]);
	let hub = |at: &str| {
		let mut hub = Bg(a.command(&["hub", "--listen", at], false).spawn().unwrap());
		let (mut line, mut err) = (String::new(), BufReader::new(hub.0.stderr.take().unwrap()));
		err.read_line(&mut line).unwrap();
		let at = line.trim().strip_prefix("hub: listening on ").expect(&line).to_string();
		// Its stderr stays open: it says more, and would die of a closed pipe.
		(hub, at, err)
	};
	let (mut first, at, _err) = hub("127.0.0.1:0");
	a.ok(&["init", "--name", "a"]);
	let mut inviting = Bg(a
		.command(&["invite", "--hub", &at, "--ttl", "2m"], true)
		.spawn()
		.unwrap());
	let mut code = String::new();
	BufReader::new(inviting.0.stdout.take().unwrap())
		.read_line(&mut code)
		.unwrap();
	let (mut said, mut err) = (String::new(), inviting.0.stderr.take().unwrap());
	if !code.trim().ends_with(&format!("@{at}")) {
		let _ = inviting.0.kill();
		let _ = err.read_to_string(&mut said);
		panic!("{code:?}: {said}");
	}
	let j = finish(b.command(&["join", code.trim(), "--name", "b"], true), "", WAIT);
	assert_eq!(j.code, Some(0), "{}{}", j.stdout, j.stderr);
	err.read_to_string(&mut said).unwrap();
	assert!(inviting.0.wait().unwrap().success(), "{said}");
	assert!(
		said.contains(&format!("waits at the hub {at}")) && said.contains("(from any network)"),
		"{said}"
	);
	until("a and b to link", || a.links() == ["b"] && b.links() == ["a"]);
	let status = a.json(&["status"]);
	assert_eq!(status["listen"], json!([]), "no port was opened");
	let addr = status["hub"]["addr"].as_str().unwrap();
	assert!(b.ok(&["peer", "ls"]).stdout.contains(&format!("hub: {addr}")));
	kill(first.0.id());
	let _ = first.0.wait();
	until("the links to break", || a.links().is_empty() && b.links().is_empty());
	let _second = hub(&at);
	until("the link to come back", || a.links() == ["b"] && b.links() == ["a"]);
}

/// The first run of a team: three fresh machines, five commands, no config edited by hand except a faster gossip.
#[test]
fn first_run_a_team_of_three_in_five_commands() {
	let root = scratch();
	let node = |name| Node {
		name,
		home: root.path().join(name),
	};
	let (a, b, c) = (node("a"), node("b"), node("c"));
	for n in [&a, &b, &c] {
		std::fs::create_dir(&n.home).unwrap();
	}
	let _stop = Stopping(vec![&c, &b, &a]);

	// 1. a: init. It says what comes next.
	let init = a.ok(&["init", "--name", "a"]);
	assert!(
		init.stderr.contains("next: `shared-compute invite --listen`"),
		"{}",
		init.stderr
	);
	let p = Paths::from_home(&a.home);
	let mut cfg = Config::load(&p).unwrap();
	assert!(
		cfg.listen.tcp.is_empty() && !cfg.discovery.mdns,
		"nothing listens by default"
	);
	// Only so that a's introductions reach b within the test's wait.
	cfg.mesh.gossip_s = 1;
	cfg.save(&p).unwrap();

	// 2. a: invite --listen --uses 2 (its daemon starts with it). It prints the code, then the join lines.
	let mut inviting = Bg(a
		.command(
			&["invite", "--listen", "127.0.0.1:0", "--uses", "2", "--ttl", "2m"],
			true,
		)
		.spawn()
		.unwrap());
	let mut code = String::new();
	BufReader::new(inviting.0.stdout.take().unwrap())
		.read_line(&mut code)
		.unwrap();
	let code = code.trim().to_string();
	let mut err = BufReader::new(inviting.0.stderr.take().unwrap());
	let mut said = String::new();
	while !said.contains("waiting") {
		assert!(err.read_line(&mut said).unwrap() > 0, "{said}");
	}
	assert!(said.contains("opened a TCP listener on 127.0.0.1:"), "{said}");
	assert!(said.contains("into group team for up to 2 machines"), "{said}");
	let at = said
		.lines()
		.find_map(|l| l.trim().strip_prefix(&format!("shared-compute join {code} --at ")))
		.unwrap_or_else(|| panic!("no join line: {said}"))
		.to_string();
	assert!(at.starts_with("127.0.0.1:") && !at.ends_with(":0"), "{at}");
	assert_eq!(
		Config::load(&p).unwrap().listen.tcp,
		std::slice::from_ref(&at),
		"kept in [listen]"
	);

	// 3 and 4. b and c: join. Each is set up by the join, and its daemon starts.
	for n in [&b, &c] {
		let j = finish(
			n.command(&["join", &code, "--at", &at, "--name", n.name], true),
			"",
			WAIT,
		);
		assert_eq!(j.code, Some(0), "{}{}", j.stdout, j.stderr);
		assert!(
			j.stderr
				.contains(&format!("{} joined group a through a (its group team there)", n.name)),
			"{}",
			j.stderr
		);
	}
	let mut rest = String::new();
	err.read_to_string(&mut rest).unwrap();
	assert!(inviting.0.wait().unwrap().success(), "{rest}");
	for want in [
		"b joined group team (1 of 2 uses left)",
		"c joined group team (0 of 2 uses left)",
		"all 2 uses taken: the invite is closed",
	] {
		assert!(rest.contains(want), "{want:?} in:\n{rest}");
	}

	// 5. a: group show team. Both machines are members, linked to a.
	let members = |n: &Node, g: &str| -> Vec<(String, Option<String>, bool)> {
		n.json(&["group", "show", g])["members"]
			.as_array()
			.unwrap()
			.iter()
			.map(|m| {
				(
					m["name"].as_str().unwrap().to_string(),
					m["introduced_by"].as_str().map(String::from),
					m["linked"] == true,
				)
			})
			.collect()
	};
	until("a to link b and c", || {
		members(&a, "team") == [("b".to_string(), None, true), ("c".to_string(), None, true)]
	});
	let shown = a.ok(&["group", "show", "team"]).stdout;
	assert!(shown.contains("2 (2 peers, 0 introduced)"), "{shown}");
	let status = a.ok(&["status"]).stdout;
	assert!(
		status.lines().any(|l| l.starts_with("listen") && l.ends_with(&at)),
		"{status}"
	);
	assert!(
		status
			.lines()
			.any(|l| l.starts_with("invites") && l.ends_with("0 open")),
		"{status}"
	);
	// b sees a, and c through a's introduction; c likewise sees b.
	until("b to see c through a", || {
		members(&b, "a")
			== [
				("a".to_string(), None, true),
				("c".to_string(), Some("a".to_string()), false),
			]
	});
	until("c to see b through a", || {
		members(&c, "a").contains(&("b".to_string(), Some("a".to_string()), false))
	});
	let nodes = b.ok(&["nodes", "--group", "a"]).stdout;
	let names: Vec<&str> = nodes
		.lines()
		.skip(1)
		.filter_map(|l| l.split_whitespace().next())
		.collect();
	assert_eq!(names.len(), 2, "{nodes}");
	assert!(names.contains(&"a") && names.contains(&"c"), "{nodes}");

	// Through MCP, b lists its groups and messages every member of one, the introduced c included.
	for n in [&a, &c] {
		assert_eq!(n.hook(SID).code, Some(0));
	}
	let mut mcp = Mcp::new(&b);
	let init = mcp.call(
		1,
		"initialize",
		json!({"protocolVersion": "2025-03-26", "capabilities": {}, "clientInfo": {"name": "e2e", "version": "0"}}),
	);
	assert_eq!(init["result"]["serverInfo"]["name"], "shared-compute", "{init}");
	mcp.send(&json!({"jsonrpc": "2.0", "method": "notifications/initialized"}));
	let text = |v: &Value| {
		v["result"]["content"][0]["text"]
			.as_str()
			.unwrap_or_default()
			.to_string()
	};
	let groups = mcp.call(2, "tools/call", json!({"name": "list_groups", "arguments": {}}));
	let t = text(&groups);
	assert!(
		groups["result"]["isError"] == false && t.contains("\"name\": \"a\"") && t.contains("\"c\""),
		"{groups}"
	);
	let sent = mcp.call(
		3,
		"tools/call",
		json!({"name": "send_message", "arguments": {"group": "a", "to": "claude", "message": "to the team via mcp"}}),
	);
	assert_eq!(sent["result"]["isError"], false, "{sent}");
	for n in [&a, &c] {
		let got = n.json(&["inbox", "--session", &format!("claude:{SID}"), "--wait", "20"]);
		assert!(
			got.as_array()
				.unwrap()
				.iter()
				.any(|m| m["text"] == "to the team via mcp" && m["from_node"] == "b"),
			"{} got {got}",
			n.name
		);
	}
	// A group b is not in is refused before anything is sent.
	let other = mcp.call(
		4,
		"tools/call",
		json!({"name": "send_message", "arguments": {"group": "team", "message": "x"}}),
	);
	assert!(
		other["result"]["isError"] == true && text(&other).contains("list_groups"),
		"{other}"
	);
}

/// Stops one daemon when the test ends, passed or not.
struct Stops<'a>(&'a Node);

impl Drop for Stops<'_> {
	fn drop(&mut self) {
		shutdown(&self.0.path("state/daemon.sock"));
		let end = Instant::now() + Duration::from_secs(5);
		while !procs(&self.0.home).is_empty() && Instant::now() < end {
			std::thread::sleep(Duration::from_millis(50));
		}
		procs(&self.0.home).into_iter().for_each(kill);
	}
}

/// A node with `jobs.admit = "load"` runs three light jobs side by side, where slots mode with `max_jobs = 1`
/// refuses the second. The load it measures comes from a test file, so the machine running the test never matters.
/// Only a debug build reads that file.
#[cfg(all(unix, debug_assertions))]
#[test]
fn a_load_mode_node_runs_light_jobs_side_by_side() {
	let root = tempfile::Builder::new().prefix("sc-e2e").tempdir_in("/tmp").unwrap();
	let a = Node {
		name: "a",
		home: root.path().join("a"),
	};
	std::fs::create_dir(&a.home).unwrap();
	a.ok(&["init", "--name", "a"]);
	let p = Paths::from_home(&a.home);
	let mut c = Config::load(&p).unwrap();
	c.env.path = std::env::var("PATH").unwrap_or_default();
	c.jobs.probe_tools.clear();
	c.presence.source = "none".into();
	c.mesh.gossip_s = 1;
	(c.jobs.admit, c.jobs.max_jobs, c.jobs.cpus_per_job) = (sc_config::Admit::Load, None, 1);
	c.save(&p).unwrap();
	let load = a.path("load");
	std::fs::write(&load, "cpus=8 busy=0 mem_total_mb=64000 mem_avail_mb=60000").unwrap();
	let mut d = a.command(&["daemon", "--detach"], false);
	d.env(sc_caps::TEST_LOAD_ENV, &load);
	let o = finish(d, "", WAIT);
	assert_eq!(o.code, Some(0), "{}{}", o.stdout, o.stderr);
	let _stops = Stops(&a);
	until("a to answer", || a.sc(&["status"]).code == Some(0));

	// Each job waits until all three have started: run one at a time, they would time out.
	let marks = a.path("marks");
	std::fs::create_dir(&marks).unwrap();
	let m = q(&marks.display().to_string());
	let outs: Vec<Out> = std::thread::scope(|s| {
		let jobs: Vec<_> = (0..3)
			.map(|i| {
				let script = format!(
					"touch {m}/{i}; n=0; while [ $(ls {m} | wc -l) -lt 3 ]; do n=$((n+1)); [ $n -gt 200 ] && exit 9; \
					 sleep 0.1; done; echo side by side"
				);
				let a = &a;
				s.spawn(move || a.sc(&["run", "--no-inputs", "--no-return", "--", "sh", "-c", &script]))
			})
			.collect();
		jobs.into_iter().map(|j| j.join().unwrap()).collect()
	});
	for o in &outs {
		assert_eq!((o.code, o.stdout.as_str()), (Some(0), "side by side\n"), "{}", o.stderr);
	}
	// Unset `max_jobs` is the CPU count, here the test file's.
	until("a to advertise its ceiling", || {
		let v = a.json(&["nodes"]);
		let me = &v.as_array().unwrap().iter().find(|n| n["info"]["name"] == "a").unwrap()["info"]["slots"];
		me["auto"] == true && me["max"] == 8
	});
}

/// Native wake (DESIGN.md, Agents, Wake) with a stand-in for Claude Code: only a's own peer wakes the session,
/// one waiter per session, the limit holds a wake and says so, and a waiter that dies after the daemon answered it
/// loses nothing.
#[cfg(target_os = "linux")]
#[test]
fn a_peers_message_wakes_an_idle_session_and_nothing_else_does() {
	let m = Mesh::new(|n, c| {
		if n.name == "a" {
			c.wake.min_gap_s = 5;
		}
	});
	let (a, b, d) = (m.node("a"), m.node("b"), m.node("d"));
	let target = format!("claude:{SID}@a");
	let session = format!("claude:{SID}");
	let send = |from: &Node, text: &str| from.ok(&["send", &target, text]).stdout.trim().to_string();

	// Under a headless Claude Code (`claude -p`), which would wait for it, the waiter ends at once.
	let t = Instant::now();
	let o = a
		.waiter_from(SID, "Stop", "", "sdk-cli", false)
		.recv_timeout(WAIT)
		.unwrap();
	assert_eq!((o.code, o.stdout.as_str(), o.stderr.as_str()), (Some(0), "", ""));
	assert!(t.elapsed() < Duration::from_secs(2), "{:?}", t.elapsed());
	assert!(!a.has_session(SID));

	// A waiter registers the session; a second one replaces it, and the first ends without a word. The second is a
	// start waiter whose session record appears only after it started. It runs under the agent process that stays,
	// and so do the waiters after it.
	let first = a.waiter(SID, "Stop", "");
	until("the waiter to register the session", || a.has_session(SID));
	let claude = a.agent(SID);
	let second = claude.waiter("SessionStart", "");
	let o = first.recv_timeout(WAIT).expect("the replaced waiter to end");
	assert_eq!((o.code, o.stdout.as_str(), o.stderr.as_str()), (Some(0), "", ""));

	// d is only introduced to a: its message waits for the next hook event and wakes nothing.
	let from_d = send(d, "from d");
	until("d's message to arrive", || by_id(&a.inbox(&session), &from_d).is_some());
	assert!(
		second.recv_timeout(Duration::from_secs(3)).is_err(),
		"d's message woke the session"
	);

	// b is a's own peer: its message wakes the session, wrapped, and is marked read once shown.
	// Taken before the wake, so the gap below is a lower bound on a machine of any speed.
	let before = Instant::now();
	let from_b = send(b, "from b");
	let o = second.recv_timeout(WAIT).expect("b's message to wake the session");
	assert_eq!((o.code, o.stdout.as_str()), (Some(2), ""), "{}", o.stderr);
	let e = &o.stderr;
	assert!(
		e.contains("from b") && e.contains("not from your user") && e.contains(&from_b),
		"{e}"
	);
	assert!(!e.contains("from d") && !e.contains("wake limit"), "{e}");
	let left = a.inbox(&session);
	assert!(
		by_id(&left, &from_b).is_none() && by_id(&left, &from_d).is_some(),
		"{left:?}"
	);

	// The next wake within `min_gap_s` waits, and the woken text says why, once.
	let third = claude.waiter("Stop", "");
	send(b, "again from b");
	let o = third.recv_timeout(WAIT).expect("the held wake");
	assert_eq!(o.code, Some(2), "{}", o.stderr);
	assert!(before.elapsed() >= Duration::from_secs(4), "{:?}", before.elapsed());
	assert!(
		o.stderr
			.starts_with("[shared-compute] wake limit: a session here is woken at most once per 5 s"),
		"{}",
		o.stderr
	);

	// A waiter that dies after the daemon answered it (here its print fails) leaves the message unread: no wake
	// repeats it, and the next hook event shows it, once.
	let fourth = claude.waiter("Stop", "2>/dev/full");
	let lost = send(b, "not lost");
	let o = fourth.recv_timeout(WAIT).expect("the failing waiter to end");
	assert_eq!((o.code, o.stdout.as_str()), (Some(0), ""));
	assert!(
		by_id(&a.inbox(&session), &lost).is_some(),
		"the message was marked read unseen"
	);
	// Longer than `min_gap_s`, so the limit cannot be what holds it.
	let fifth = claude.waiter("Stop", "");
	let again = fifth.recv_timeout(Duration::from_secs(7)).map(|o| (o.code, o.stderr));
	assert!(again.is_err(), "the same message woke the session twice: {again:?}");
	// After `/clear` the agent process names another session: the old session's waiter ends, silently.
	for e in std::fs::read_dir(a.path(".claude/sessions")).unwrap() {
		std::fs::write(e.unwrap().path(), r#"{"sessionId":"after-clear"}"#).unwrap();
	}
	let o = fifth.recv_timeout(WAIT).expect("the old session's waiter to end");
	assert_eq!((o.code, o.stdout.as_str(), o.stderr.as_str()), (Some(0), "", ""));
	let shown = a.hook(SID).stdout;
	assert!(shown.contains("not lost") && shown.contains("from d"), "{shown}");
	assert!(!a.hook(SID).stdout.contains("not lost"), "shown twice");
}

/// A member of a's group is no wake sender unless `[wake] from_groups` says so.
#[cfg(target_os = "linux")]
#[test]
fn a_group_members_message_does_not_wake() {
	let m = Mesh::new(|n, c| {
		if n.name == "a" {
			c.listen.tcp = vec!["127.0.0.1:0".into()];
			// No wake in the first minute after the daemon started.
			c.wake.min_gap_s = 1;
		}
	});
	let (a, b) = (m.node("a"), m.node("b"));
	let at = a.json(&["status"])["listen"][0].as_str().unwrap().to_string();
	let e = Node {
		name: "e",
		home: m._root.path().join("e"),
	};
	std::fs::create_dir(&e.home).unwrap();
	let _stop = Stopping(vec![&e]);
	let mut inviting = Bg(a
		.command(&["invite", "--group", "hack", "--ttl", "2m"], false)
		.spawn()
		.unwrap());
	let mut line = String::new();
	BufReader::new(inviting.0.stdout.take().unwrap())
		.read_line(&mut line)
		.unwrap();
	let joined = finish(
		e.command(&["join", line.trim(), "--at", &at, "--name", "e"], true),
		"",
		WAIT,
	);
	assert_eq!(joined.code, Some(0), "{}{}", joined.stdout, joined.stderr);
	until("a to see e", || a.online().contains(&"e".to_string()));

	let target = format!("claude:{SID}@a");
	let waiter = a.waiter(SID, "Stop", "");
	until("the waiter to register the session", || a.has_session(SID));
	let from_e = e.ok(&["send", &target, "from", "e"]).stdout.trim().to_string();
	until("e's message to arrive", || {
		by_id(&a.inbox(&format!("claude:{SID}")), &from_e).is_some()
	});
	assert!(
		waiter.recv_timeout(Duration::from_secs(3)).is_err(),
		"a group member woke the session"
	);
	b.ok(&["send", &target, "from", "b"]);
	let o = waiter.recv_timeout(WAIT).expect("b's message to wake the session");
	assert!(
		o.code == Some(2) && o.stderr.contains("from b") && !o.stderr.contains("from e"),
		"{}",
		o.stderr
	);
}

/// Keys wake (DESIGN.md, Agents, Wake) with a stand-in for Codex in a private tmux server: after its stop hook, a
/// peer's message makes a type the fixed line into the pane and submit it. Skipped without tmux.
#[cfg(target_os = "linux")]
#[test]
fn a_peers_message_types_the_line_into_an_idle_codex_pane() {
	if Command::new("tmux").arg("-V").output().is_err() {
		eprintln!("skipped: tmux is not installed");
		return;
	}
	let m = Mesh::new(|n, c| {
		if n.name == "a" {
			c.wake.keys = vec!["codex".into()];
			// No wake in the first minute after the daemon started.
			c.wake.min_gap_s = 1;
		}
	});
	let (a, b) = (m.node("a"), m.node("b"));
	// A copy of `sh` named `codex`: it shows Codex's empty prompt, runs its stop hook, and waits for a line. Its
	// cursor waits at the start of the marker's line, so the typed line replaces the marker, as in Codex.
	let codex = a.path("codex");
	std::fs::copy("/bin/sh", &codex).unwrap();
	let got = a.path("got");
	let input = json!({"session_id": SID, "cwd": a.home, "hook_event_name": "Stop"}).to_string();
	let script = format!(
		"printf '› \\n\\n  ? for shortcuts\\r'; printf %s {input} | {bin} hook codex Stop >/dev/null 2>&1; read l; \
		 printf %s \"$l\" > {got}; sleep 60",
		input = q(&input),
		bin = q(BIN),
		got = q(&got.display().to_string()),
	);
	let socket = a.path("tmux.sock").display().to_string();
	let _stops = Tmux(a.path("tmux.sock"));
	let tmux = |args: &[&str]| {
		let mut all = vec!["-S", socket.as_str(), "-f", "/dev/null"];
		all.extend(args);
		finish(a.program(Path::new("tmux"), &all, false), "", WAIT)
	};
	let codex = codex.display().to_string();
	let o = tmux(&["new-session", "-d", "-x", "100", "-y", "20", &codex, "-c", &script]);
	assert_eq!(o.code, Some(0), "{}", o.stderr);
	until("the stop hook to register the session", || a.has_session(SID));
	b.ok(&["send", &format!("codex:{SID}@a"), "wake", "up"]);
	until("the line to be typed and submitted", || {
		std::fs::read_to_string(&got).is_ok_and(|s| !s.is_empty())
	});
	assert_eq!(std::fs::read_to_string(&got).unwrap(), sc_agents::keys::KEYS_LINE);
}

/// A stand-in Codex terminal UI (a copy of `sh` named `codex`) in a private tmux server, session `ui`: it runs the
/// hooks `before` and marks `ready`, waits for `go`, runs the hooks `after`, and 1 s later draws Codex's empty prompt
/// and writes the line it reads to `got`. Its tmux server is killed on drop. `None` (skipped) without tmux.
#[cfg(target_os = "linux")]
struct LatePrompt {
	ready: PathBuf,
	go: PathBuf,
	got: PathBuf,
	socket: String,
	_stops: Tmux,
}

#[cfg(target_os = "linux")]
impl LatePrompt {
	fn start(a: &Node, before: &[&str], after: &[&str]) -> Option<Self> {
		if Command::new("tmux").arg("-V").output().is_err() {
			eprintln!("skipped: tmux is not installed");
			return None;
		}
		let codex = a.path("codex");
		std::fs::copy("/bin/sh", &codex).unwrap();
		let hooks = |events: &[&str]| -> String {
			let input = |e: &str| json!({"session_id": SID, "cwd": a.home, "hook_event_name": e, "prompt": "go on"});
			let hook = |e: &&str| {
				format!(
					"printf %s {} | {} hook codex {e} >/dev/null 2>&1; ",
					q(&input(e).to_string()),
					q(BIN)
				)
			};
			events.iter().map(hook).collect()
		};
		let ui = Self {
			ready: a.path("ready"),
			go: a.path("go"),
			got: a.path("got"),
			socket: a.path("tmux.sock").display().to_string(),
			_stops: Tmux(a.path("tmux.sock")),
		};
		let script = format!(
			"printf 'Working\\n'; {before}: > {ready}; while [ ! -e {go} ]; do sleep 0.1; done; {after}sleep 1; \
			 printf '› \\n\\n  ? for shortcuts\\r'; read l; printf %s \"$l\" > {got}; sleep 60",
			before = hooks(before),
			after = hooks(after),
			ready = q(&ui.ready.display().to_string()),
			go = q(&ui.go.display().to_string()),
			got = q(&ui.got.display().to_string()),
		);
		let codex = codex.display().to_string();
		let o = ui.tmux(
			a,
			&[
				"new-session",
				"-d",
				"-s",
				"ui",
				"-x",
				"100",
				"-y",
				"20",
				&codex,
				"-c",
				&script,
			],
		);
		assert_eq!(o.code, Some(0), "{}", o.stderr);
		Some(ui)
	}

	fn tmux(&self, a: &Node, args: &[&str]) -> Out {
		let mut all = vec!["-S", self.socket.as_str(), "-f", "/dev/null"];
		all.extend(args);
		finish(a.program(Path::new("tmux"), &all, false), "", WAIT)
	}

	fn shows_prompt(&self, a: &Node) -> bool {
		self.tmux(a, &["capture-pane", "-p", "-t", "ui"])
			.stdout
			.contains("? for shortcuts")
	}
}

/// A node that types keys for Codex, with no gap after it starts: the first look comes when the message does.
#[cfg(target_os = "linux")]
fn keys_node(root: &Path) -> Node {
	Node::lone(root, |c| {
		c.wake.keys = vec!["codex".into()];
		c.wake.min_gap_s = 0;
	})
}

/// A message that arrives mid-turn wakes the session after the turn, though the agent draws its prompt only 1 s after
/// its stop hook (Copilot does so, measured): keys look again until `SETTLE` after the stop. Skipped without tmux.
#[cfg(target_os = "linux")]
#[test]
fn a_message_mid_turn_is_typed_once_the_prompt_follows_the_stop_hook() {
	let root = tempfile::Builder::new().prefix("sc-e2e").tempdir_in("/tmp").unwrap();
	let a = keys_node(root.path());
	let _stops = Stops(&a);
	let Some(ui) = LatePrompt::start(&a, &["UserPromptSubmit"], &["Stop"]) else {
		return;
	};
	until("the prompt hook to register the session", || {
		ui.ready.exists() && a.has_session(SID)
	});
	a.ok(&["send", &format!("codex:{SID}@a"), "wake", "up"]);
	std::fs::write(&ui.go, "").unwrap();
	until("the line to be typed and submitted", || {
		std::fs::read_to_string(&ui.got).is_ok_and(|s| !s.is_empty())
	});
	assert_eq!(std::fs::read_to_string(&ui.got).unwrap(), sc_agents::keys::KEYS_LINE);
}

/// A session that stopped more than `SETTLE` ago gets one look: a message that finds no prompt is not typed when
/// the prompt shows a moment later (text in the composer, then cleared, is such a case). Skipped without tmux.
#[cfg(target_os = "linux")]
#[test]
fn a_session_stopped_long_ago_gets_one_look_for_its_prompt() {
	let root = tempfile::Builder::new().prefix("sc-e2e").tempdir_in("/tmp").unwrap();
	let a = keys_node(root.path());
	let _stops = Stops(&a);
	let Some(ui) = LatePrompt::start(&a, &["Stop"], &[]) else {
		return;
	};
	until("the stop hook to register the session", || {
		ui.ready.exists() && a.has_session(SID)
	});
	std::thread::sleep(sc_agents::keys::SETTLE + Duration::from_millis(500));
	a.ok(&["send", &format!("codex:{SID}@a"), "wake", "up"]);
	std::fs::write(&ui.go, "").unwrap();
	// Typed keys replace the marker, so the line read ends the wait as well.
	until("the prompt to show", || ui.got.exists() || ui.shows_prompt(&a));
	std::thread::sleep(Duration::from_millis(1500));
	assert!(!ui.got.exists(), "keys waited for a session that stopped long ago");
}

/// A Codex session whose hooks run under Codex's app server (HOOKS.md, Wake): `uis` stand-in terminal UIs (copies of
/// `sh` named `codex`) show the empty prompt in tmux panes in the session's folder, each writing what it reads to its
/// own file. Then a stand-in `codex app-server` in a different folder, in a process group of its own (so it holds no
/// terminal) and with a stale `TMUX`, runs the stop hook and `whoami`. `None` (skipped) without tmux.
#[cfg(target_os = "linux")]
fn app_server_session(uis: usize) -> Option<(Mesh, Vec<PathBuf>, PathBuf, AppServer)> {
	use std::os::unix::process::CommandExt;
	if Command::new("tmux").arg("-V").output().is_err() {
		eprintln!("skipped: tmux is not installed");
		return None;
	}
	let m = Mesh::new(|n, c| {
		if n.name == "a" {
			c.wake.keys = vec!["codex".into()];
			// No wake in the first minute after the daemon started.
			c.wake.min_gap_s = 1;
		}
	});
	let a = m.node("a");
	let codex = a.path("codex");
	std::fs::copy("/bin/sh", &codex).unwrap();
	let work = a.path("work");
	std::fs::create_dir(&work).unwrap();
	let socket = a.path("tmux.sock").display().to_string();
	let uis_stop = Tmux(a.path("tmux.sock"));
	let mut got = Vec::new();
	for i in 0..uis {
		got.push(a.path(&format!("got{i}")));
		let script = format!(
			"printf '› \\n\\n  ? for shortcuts\\r'; read l; printf %s \"$l\" > {}; sleep 60",
			q(&got[i].display().to_string())
		);
		let (name, dir) = (format!("ui{i}"), work.display().to_string());
		let args = [
			"-S",
			&socket,
			"-f",
			"/dev/null",
			"new-session",
			"-d",
			"-s",
			&name,
			"-x",
			"100",
			"-y",
			"20",
		];
		let mut all = args.to_vec();
		all.extend(["-c", &dir, codex.to_str().unwrap(), "-c", &script]);
		let o = finish(a.program(Path::new("tmux"), &all, false), "", WAIT);
		assert_eq!(o.code, Some(0), "{}", o.stderr);
		until("the stand-in to show its prompt", || {
			let shown = finish(
				a.program(
					Path::new("tmux"),
					&["-S", &socket, "capture-pane", "-p", "-t", &name],
					false,
				),
				"",
				WAIT,
			);
			shown.stdout.contains("? for shortcuts")
		});
	}
	// The real server takes its script from its arguments; this `sh` reads the file named `app-server`.
	let input = json!({"session_id": SID, "cwd": work, "hook_event_name": "Stop"}).to_string();
	let whoami = a.path("whoami.json");
	let script = format!(
		"printf %s {} | {} hook codex Stop >/dev/null 2>&1; {} whoami --json > {}; sleep 600\n",
		q(&input),
		q(BIN),
		q(BIN),
		q(&whoami.display().to_string()),
	);
	std::fs::write(a.path("app-server"), script).unwrap();
	let mut server = a.program(&codex, &["app-server"], false);
	server
		.current_dir(&a.home)
		.env("CODEX_THREAD_ID", SID)
		.env("TMUX", "/nonexistent/stale-tmux,1,0")
		.env("TMUX_PANE", "%0")
		.stdin(Stdio::null())
		.process_group(0);
	let server = Bg(server.spawn().unwrap());
	until("the stop hook to register the session", || a.has_session(SID));
	let stops = AppServer {
		_server: server,
		_uis: uis_stop,
	};
	Some((m, got, whoami, stops))
}

/// `whoami` keeps the hook's folder and pane when it runs under Codex's app server.
#[cfg(target_os = "linux")]
#[test]
fn whoami_under_app_server_preserves_hook_values_and_pane() {
	let Some((m, got, whoami, _server)) = app_server_session(1) else {
		return;
	};
	let a = m.node("a");
	// The shell makes the file before whoami writes it.
	let read = || serde_json::from_str::<Value>(&std::fs::read_to_string(&whoami).unwrap_or_default()).ok();
	until("whoami to finish", || read().is_some());
	let whoami_info = read().unwrap();
	assert_eq!(whoami_info["id"], SID);
	assert_eq!(whoami_info["cwd"], a.home.to_string_lossy().as_ref());
	assert_eq!(whoami_info["hooks"], false);
	let sessions = a.json(&["sessions"]);
	let session = sessions
		.as_array()
		.unwrap()
		.iter()
		.find(|s| s["id"] == SID)
		.expect("hook registered the session");
	assert_eq!(session["cwd"], a.path("work").to_string_lossy().as_ref());
	assert_eq!(session["hooks"], true);

	m.node("b").ok(&["send", &format!("codex:{SID}@a"), "wake", "up"]);
	until("the line to be typed and submitted", || {
		std::fs::read_to_string(&got[0]).is_ok_and(|s| !s.is_empty())
	});
	assert_eq!(std::fs::read_to_string(&got[0]).unwrap(), sc_agents::keys::KEYS_LINE);
}

#[test]
fn broad_messages_reach_current_sessions_but_not_sessions_started_after_grace() {
	let m = Mesh::new(|_, _| {});
	let (a, b) = (m.node("a"), m.node("b"));
	let started_ms = sc_proto::now_ms();
	let register = |id: &str, started_ms| {
		let client = tokio::runtime::Builder::new_current_thread()
			.enable_all()
			.build()
			.unwrap();
		client.block_on(async {
			let mut c = sc_client::Client::connect(&Paths::from_home(&a.home), false, WAIT)
				.await
				.unwrap();
			let request = sc_proto::api::ApiRequest::Register {
				session: sc_proto::SessionInfo {
					agent: "codex".into(),
					id: id.into(),
					cwd: a.home.to_string_lossy().into_owned(),
					started_ms: Some(started_ms),
					hooks: true,
					..Default::default()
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
			};
			assert!(matches!(
				c.request(&request).await.unwrap(),
				sc_proto::api::ApiResponse::Ok
			));
		});
	};
	register("alive-session", started_ms);
	b.ok(&["send", "@a", "broad"]);
	until("the current session's inbox", || {
		!a.inbox("codex:alive-session@a").is_empty()
	});

	register(
		"late-session",
		sc_proto::now_ms() + sc_store::BROAD_MESSAGE_GRACE_MS + 10_000,
	);
	assert!(
		a.inbox("codex:late-session@a").is_empty(),
		"a session starting after the grace period must not see the broad message"
	);
	assert_eq!(
		a.inbox("codex:alive-session@a")[0]["text"],
		"broad",
		"a session alive at arrival must see it"
	);
}

/// Two terminal UIs in the session's folder: neither is known to be the session's, so nothing is typed.
#[cfg(target_os = "linux")]
#[test]
fn two_terminal_uis_in_the_folder_of_an_app_server_session_get_no_keys() {
	let Some((m, got, _, _server)) = app_server_session(2) else {
		return;
	};
	let a = m.node("a");
	let id = m.node("b").ok(&["send", &format!("codex:{SID}@a"), "wake", "up"]);
	let id = id.stdout.trim();
	until("the message to arrive", || {
		by_id(&a.inbox(&format!("codex:{SID}")), id).is_some()
	});
	// More than two rounds of the wake task.
	std::thread::sleep(Duration::from_secs(5));
	for g in &got {
		assert!(std::fs::read_to_string(g).is_err(), "typed into {}", g.display());
	}
}

/// The pressure hint (DESIGN.md, Agents, Pressure hint): a busy node whose peer is idle tells a hook, once per
/// session and subagent, `status` and MCP `mesh_status` say it too, and `[hints] pressure = false` silences it. The
/// load comes from test files (only a debug build reads them); the admission mode is the default.
#[cfg(debug_assertions)]
#[test]
fn a_busy_node_tells_its_sessions_where_to_run() {
	let root = scratch();
	let (a, b) = (
		Node {
			name: "a",
			home: root.path().join("a"),
		},
		Node {
			name: "b",
			home: root.path().join("b"),
		},
	);
	let mut keys = BTreeMap::new();
	for n in [&a, &b] {
		std::fs::create_dir(&n.home).unwrap();
		n.ok(&["init", "--name", n.name]);
		let p = Paths::from_home(&n.home);
		let mut c = Config::load(&p).unwrap();
		c.env.path = std::env::var("PATH").unwrap_or_default();
		c.jobs.probe_tools.clear();
		c.presence.source = "none".into();
		c.mesh.gossip_s = 1;
		c.save(&p).unwrap();
		let line = n.ok(&["join-line"]).stdout;
		keys.insert(n.name, line.split_whitespace().nth(4).unwrap().to_string());
	}
	let peer_b = [
		"peer",
		"add",
		"b",
		&keys["b"],
		"--allow",
		"message,jobs",
		"--exec",
		&link_command(&b),
	];
	a.ok(&peer_b);
	b.ok(&["peer", "add", "a", &keys["a"], "--allow", "message,jobs"]);
	let _stops = (Stops(&a), Stops(&b));
	for (n, load) in [(&b, "cpus=4 busy=0 load1=0"), (&a, "cpus=4 busy=4 load1=8")] {
		let file = n.path("load");
		std::fs::write(&file, format!("{load} mem_total_mb=64000 mem_avail_mb=60000")).unwrap();
		let mut d = n.command(&["daemon", "--detach"], false);
		d.env(sc_caps::TEST_LOAD_ENV, &file);
		let o = finish(d, "", WAIT);
		assert_eq!(o.code, Some(0), "{}{}", o.stdout, o.stderr);
	}
	until("a to see itself busy and b idle", || {
		a.json(&["status"])["hint"]
			.as_str()
			.is_some_and(|h| h.contains("b has 4 free CPUs"))
	});
	let hint = a.json(&["status"])["hint"].as_str().unwrap().to_string();
	// The real disk may be short too, which adds its own words.
	assert!(
		hint.starts_with(&format!("{} busy (load 8 on 4 CPUs)", sc_agents::PRESSURE))
			&& hint.contains("b has 4 free CPUs")
			&& hint.contains("run builds and tests there with \"shared-compute run --no-return -- CMD\""),
		"{hint}"
	);
	assert!(a.ok(&["status"]).stdout.contains(&hint));

	let hook = |event: &str, input: Value| {
		let o = finish(a.command(&["hook", "claude", event], false), &input.to_string(), WAIT);
		assert_eq!(o.code, Some(0), "{}", o.stderr);
		o.stdout
	};
	let shown = |out: &str| -> String {
		let v: Value = serde_json::from_str(out).unwrap_or_else(|e| panic!("{e}: {out:?}"));
		v["hookSpecificOutput"]["additionalContext"]
			.as_str()
			.unwrap()
			.to_string()
	};
	let main = json!({"session_id": "h1", "cwd": a.home});
	assert_eq!(shown(&hook("UserPromptSubmit", main.clone())), hint);
	assert_eq!(
		hook("PostToolUse", main.clone()),
		"",
		"the same session within 15 minutes"
	);
	let sub = json!({"session_id": "h1", "cwd": a.home, "agent_id": "sub-1", "agent_type": "Explore"});
	assert_eq!(
		shown(&hook("PostToolUse", sub.clone())),
		hint,
		"a subagent sees it once too"
	);
	assert_eq!(hook("PostToolUse", sub), "");
	assert_eq!(
		hook("Stop", json!({"session_id": "h2", "cwd": a.home})),
		"",
		"an event that shows no text"
	);

	// MCP: `mesh_status` carries the line as a field.
	let rpc = [
		json!({"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {"protocolVersion": "2025-11-25", "capabilities": {}, "clientInfo": {"name": "t", "version": "0"}}}),
		json!({"jsonrpc": "2.0", "id": 2, "method": "tools/call", "params": {"name": "mesh_status", "arguments": {}}}),
	]
	.map(|v| v.to_string() + "\n")
	.concat();
	let o = finish(a.command(&["mcp"], false), &rpc, WAIT);
	let reply: Value = o
		.stdout
		.lines()
		.map(|l| serde_json::from_str::<Value>(l).unwrap())
		.find(|v| v["id"] == 2)
		.unwrap();
	let status: Value = serde_json::from_str(reply["result"]["content"][0]["text"].as_str().unwrap()).unwrap();
	assert_eq!(status["hint"], hint.as_str());

	// Calm CPUs but under a tenth of the memory available: the line says that instead.
	std::fs::write(
		a.path("load"),
		"cpus=4 busy=0 load1=0 mem_total_mb=64000 mem_avail_mb=4000",
	)
	.unwrap();
	until("a to see itself short of memory", || {
		a.json(&["status"])["hint"].as_str().is_some_and(|h| {
			h.contains("low on memory (3.9 of 62.5 GB available)")
				&& h.contains("b has 58.6 GB of memory available")
				&& !h.contains("busy")
		})
	});

	// Off: nothing in the hook or in `status` (a `peer add` makes the daemon re-read the config).
	let p = Paths::from_home(&a.home);
	let mut c = Config::load(&p).unwrap();
	c.hints.pressure = false;
	c.save(&p).unwrap();
	a.ok(&peer_b);
	until("the hint to go", || a.json(&["status"]).get("hint").is_none());
	assert_eq!(hook("UserPromptSubmit", json!({"session_id": "h3", "cwd": a.home})), "");
}

/// A job cancelled while it is still placing is listed as cancelled at once and recorded so when it ends (the
/// deploy of 2026-12-05 kept one `placing`).
#[cfg(unix)]
#[test]
fn a_job_cancelled_while_placing_is_listed_and_recorded_cancelled() {
	let root = tempfile::Builder::new().prefix("sc-e2e").tempdir_in("/tmp").unwrap();
	let a = alone(root.path());
	// The manifest build reads the hash cache first: a FIFO with no writer holds the job in `placing`.
	let fifo = Paths::from_home(&a.home).hash_cache();
	std::fs::create_dir_all(fifo.parent().unwrap()).unwrap();
	assert!(Command::new("mkfifo").arg(&fifo).status().unwrap().success());
	a.ok(&["daemon", "--detach"]);
	let _stops = Stops(&a);
	let ws = a.path("ws");
	std::fs::create_dir(&ws).unwrap();
	let state = |id: &str| {
		let v = a.json(&["jobs"]);
		v.as_array()
			.unwrap()
			.iter()
			.find(|j| j["job"] == id)
			.map(|j| j["state"].clone())
	};
	std::thread::scope(|s| {
		let run = s.spawn(|| a.sc_in(&ws, &["run", "--", "true"]));
		let mut id = String::new();
		until("the job to be listed as placing", || {
			let v = a.json(&["jobs"]);
			let j = v.as_array().unwrap().iter().find(|j| j["state"] == "placing");
			j.map(|j| id = j["job"].as_str().unwrap().into()).is_some()
		});
		a.ok(&["cancel", &id]);
		assert_eq!(state(&id), Some(json!("cancelled")));
		let o = run.join().unwrap();
		assert!(o.code != Some(0) && o.stderr.contains("cancelled"), "{}", o.stderr);
		assert_eq!(state(&id), Some(json!("cancelled")), "recorded");
	});
	// Let the blocked build end, so the daemon can stop. With no reader the open never returns: a thread, waited
	// for while the FIFO still exists.
	let (tx, rx) = std::sync::mpsc::channel();
	std::thread::spawn(move || tx.send(std::fs::OpenOptions::new().write(true).open(fifo).is_ok()));
	let _ = rx.recv_timeout(Duration::from_secs(5));
}

/// Stopping a daemon cancels its jobs: `daemon --stop` names them first (the deploy of 2026-12-05 cancelled jobs
/// without a word).
/// ssh holds a link's input open after the daemon is gone: the link must end with the daemon, so the peer redials.
#[cfg(unix)]
#[test]
fn a_link_process_ends_with_its_daemon_while_its_input_stays_open() {
	let root = tempfile::Builder::new().prefix("sc-e2e").tempdir_in("/tmp").unwrap();
	let a = alone(root.path());
	a.ok(&["daemon", "--detach"]);
	let _stops = Stops(&a);
	let mut link = a
		.command(&["link", "--from", "nobody"], false)
		.stdin(Stdio::piped())
		.stdout(Stdio::null())
		.stderr(Stdio::null())
		.spawn()
		.unwrap();
	let _input = link.stdin.take();
	std::thread::sleep(Duration::from_secs(1));
	assert!(link.try_wait().unwrap().is_none(), "the link did not attach");
	a.ok(&["daemon", "--stop"]);
	let end = Instant::now() + Duration::from_secs(10);
	let mut gone = false;
	while !gone && Instant::now() < end {
		gone = link.try_wait().unwrap().is_some();
		std::thread::sleep(Duration::from_millis(100));
	}
	let _ = link.kill();
	let _ = link.wait();
	assert!(gone, "the link process outlived its daemon by 10 s");
}

#[cfg(unix)]
#[test]
fn stop_names_the_jobs_it_cancels() {
	let root = tempfile::Builder::new().prefix("sc-e2e").tempdir_in("/tmp").unwrap();
	let a = alone(root.path());
	a.ok(&["daemon", "--detach"]);
	let _stops = Stops(&a);
	let ws = a.path("ws");
	std::fs::create_dir(&ws).unwrap();
	std::thread::scope(|s| {
		let run = s.spawn(|| a.sc_in(&ws, &["run", "--", "sleep", "100"]));
		until("the job to run", || {
			let v = a.json(&["jobs"]);
			v.as_array().unwrap().iter().any(|j| j["state"] == "running")
		});
		let o = a.sc(&["daemon", "--stop"]);
		assert_eq!((o.code, o.stdout.as_str()), (Some(0), "stopped\n"), "{}", o.stderr);
		assert!(
			o.stderr.contains("stopping cancels job") && o.stderr.contains("from a (a): sleep 100"),
			"{}",
			o.stderr
		);
		let o = run.join().unwrap();
		assert!(o.code != Some(0) && o.stderr.contains("cancelled"), "{}", o.stderr);
	});
}

/// `daemon --restart` stops the daemon as `--stop` does, naming the jobs that cancels, and leaves a new one running.
#[cfg(unix)]
#[test]
fn restart_names_the_jobs_it_cancels_and_starts_a_new_daemon() {
	let root = tempfile::Builder::new().prefix("sc-e2e").tempdir_in("/tmp").unwrap();
	let a = alone(root.path());
	a.ok(&["daemon", "--detach"]);
	let _stops = Stops(&a);
	let old = procs(&a.home);
	assert!(!old.is_empty(), "no daemon started");
	let ws = a.path("ws");
	std::fs::create_dir(&ws).unwrap();
	std::thread::scope(|s| {
		let run = s.spawn(|| a.sc_in(&ws, &["run", "--", "sleep", "100"]));
		until("the job to run", || {
			let v = a.json(&["jobs"]);
			v.as_array().unwrap().iter().any(|j| j["state"] == "running")
		});
		let o = a.sc(&["daemon", "--restart"]);
		assert_eq!(o.code, Some(0), "{}", o.stderr);
		assert!(o.stdout.starts_with("stopped"), "{}", o.stdout);
		assert!(o.stderr.contains("from a (a): sleep 100"), "{}", o.stderr);
		let o = run.join().unwrap();
		assert!(o.code != Some(0) && o.stderr.contains("cancelled"), "{}", o.stderr);
	});
	// Before any other command, which could start a daemon itself. The old one may take a moment to exit.
	until("the old daemon to exit", || {
		procs(&a.home).iter().all(|p| !old.contains(p))
	});
	assert!(!procs(&a.home).is_empty(), "no new daemon");
	a.ok(&["status"]);
}

/// `daemon --reload` applies a hand edit to `config.toml` without restarting, keeps the old config on a broken file,
/// and exits 1 without starting a daemon when none is running.
#[cfg(unix)]
#[test]
fn reload_applies_hand_edits_keeps_old_config_on_error_and_starts_no_daemon() {
	let root = tempfile::Builder::new().prefix("sc-e2e").tempdir_in("/tmp").unwrap();
	let a = alone(root.path());
	a.ok(&["daemon", "--detach"]);
	let _stops = Stops(&a);
	let cfg_path = a.path("config/config.toml");
	let base = std::fs::read_to_string(&cfg_path).unwrap();
	let big = "x".repeat(2048);

	// Hand edit `limits.chat_text_kb = 1`: not in force until `--reload`.
	let edited = base.replace("chat_text_kb = 64", "chat_text_kb = 1");
	assert_ne!(edited, base, "config must hold default chat_text_kb = 64");
	std::fs::write(&cfg_path, &edited).unwrap();
	a.ok(&["send", "@a", &big]);

	let o = a.sc(&["daemon", "--reload"]);
	assert_eq!(o.code, Some(0), "{}", o.stderr);
	assert!(o.stderr.contains("the daemon re-read the config"), "{}", o.stderr);
	let o = a.sc(&["send", "@a", &big]);
	assert_eq!(o.code, Some(1), "{}", o.stdout);
	assert!(
		o.stderr.contains("limited to 1 KB (limits.chat_text_kb)"),
		"{}",
		o.stderr
	);

	// A broken config returns exit 1 with the daemon's error and leaves the old config in force.
	std::fs::write(&cfg_path, base.replace("chat_text_kb = 64", "chat_text_kb = -1")).unwrap();
	let o = a.sc(&["daemon", "--reload"]);
	assert_eq!(o.code, Some(1), "{}{}", o.stdout, o.stderr);
	assert!(o.stderr.contains("the daemon did not reload:"), "{}", o.stderr);
	let o = a.sc(&["send", "@a", &big]);
	assert_eq!(o.code, Some(1));
	assert!(
		o.stderr.contains("limited to 1 KB (limits.chat_text_kb)"),
		"{}",
		o.stderr
	);
	a.ok(&["send", "@a", "ok"]);

	// Restore a valid file, stop the daemon, and check `--reload` exits 1 and starts nothing.
	std::fs::write(&cfg_path, &base).unwrap();
	a.ok(&["daemon", "--stop"]);
	until("the daemon to exit", || procs(&a.home).is_empty());
	let o = a.sc(&["daemon", "--reload"]);
	assert_eq!(o.code, Some(1), "{}{}", o.stdout, o.stderr);
	assert!(o.stderr.contains("the daemon is not running"), "{}", o.stderr);
	assert!(procs(&a.home).is_empty(), "daemon --reload started a daemon");
}

/// An executor whose daemon is killed and comes back at once has none of its jobs: each `run` that waits for one ends
/// and says so, with and without `jobs.resume`, for a job that ran there and for one that waited for its slot.
#[cfg(unix)]
#[test]
fn a_job_ends_when_its_executors_daemon_comes_back_without_it() {
	let m = Mesh::new(|n, c| {
		if n.name == "b" {
			c.jobs.admit = sc_config::Admit::Slots;
			c.jobs.max_jobs = Some(1);
		}
	});
	let (b, d) = (m.node("b"), m.node("d"));
	let states = || -> Vec<String> {
		let jobs = d.json(&["jobs"]);
		let on_b = jobs.as_array().unwrap().iter().filter(|j| j["executor"] == "b");
		on_b.map(|j| j["state"].as_str().unwrap().to_string()).collect()
	};
	for resume in ["true", "false"] {
		if resume == "false" {
			for n in [b, d] {
				n.ok(&["config", "set", "jobs.resume", "false"]);
				n.ok(&["daemon", "--stop"]);
				n.start();
			}
		}
		until("d to see b's settings", || {
			let v = d.json(&["nodes"]);
			v.as_array().unwrap().iter().any(|n| {
				n["info"]["name"] == "b" && n["online"] == true && n["info"]["job_resume"] == (resume == "true")
			})
		});
		let args = [
			"run",
			"--on",
			"b",
			"--no-inputs",
			"--no-return",
			"--queue",
			"300",
			"--",
			"sleep",
			"600",
		];
		std::thread::scope(|s| {
			let first = s.spawn(|| finish(d.command(&args, false), "", 2 * WAIT));
			until("the first job to run", || states().iter().any(|j| j == "running"));
			let second = s.spawn(|| finish(d.command(&args, false), "", 2 * WAIT));
			until("the second job to wait", || states().iter().any(|j| j == "queued"));
			b.kill();
			b.start();
			for (what, run) in [("running", first), ("queued", second)] {
				let o = run.join().unwrap();
				let gone = o.stderr.contains("restarted and lost the job") || o.stderr.contains("is not held for you");
				assert!(o.code != Some(0) && gone, "resume {resume}, {what}: {}", o.stderr);
			}
		});
	}
}

/// A `run` client goes on through a killed daemon (it starts the next one itself) and through `daemon --restart` of
/// the node that asked for the job: the output once and in order, the exit code and the file come back. So does a
/// background job of the MCP server. A restart still cancels a job on an executor without `job_resume`, and
/// `daemon --stop` cancels as before, with no daemon started after it.
#[cfg(unix)]
#[test]
fn a_job_outlives_a_restart_of_the_daemon_that_asked_for_it() {
	// The default config: restart survival is on.
	let m = Mesh::new(|_, _| {});
	let (a, b, d) = (m.node("a"), m.node("b"), m.node("d"));
	let ws = d.path("ws");
	std::fs::create_dir(&ws).unwrap();
	let records = Paths::from_home(&d.home).running_jobs();
	let count = || std::fs::read_dir(&records).map_or(0, |r| r.count());
	let acked = || {
		std::fs::read_dir(&records).is_ok_and(|r| {
			r.flatten().any(|e| {
				e.path().extension().is_some_and(|x| x == "got")
					&& std::fs::read_to_string(e.path()).is_ok_and(|s| s.trim() != "0")
			})
		})
	};
	// As a person's would, the client may start a daemon.
	let run = |on: &str, shell: &str| {
		let mut c = d.command(&["run", "--on", on, "--out", "out.txt", "--", "sh", "-c", shell], true);
		c.current_dir(&ws);
		finish(c, "", 4 * WAIT)
	};
	let running = |n: &Node| {
		n.json(&["jobs"])
			.as_array()
			.unwrap()
			.iter()
			.any(|j| j["state"] == "running")
	};
	// A job placed before the executor's NodeInfo reached a new daemon goes without a record.
	let resumes = |on: &str, yes: bool| {
		until(&format!("d to see whether {on} says job_resume"), || {
			let v = d.json(&["nodes"]);
			v.as_array()
				.unwrap()
				.iter()
				.any(|n| n["info"]["name"] == on && n["online"] == true && n["info"]["job_resume"] == yes)
		})
	};
	// The job goes on only once the outage is over, however slow the machine.
	let gate = d.path("go");
	let script = format!(
		"for i in 1 2 3; do echo line$i; done; while [ ! -e '{}' ]; do sleep 0.1; done; \
		 for i in 4 5 6; do echo line$i; done; echo done > out.txt; exit 5",
		gate.display()
	);
	let script = script.as_str();
	let want: String = (1..=6).map(|i| format!("line{i}\n")).collect();
	for how in ["kill", "restart"] {
		let _ = std::fs::remove_file(ws.join("out.txt"));
		let _ = std::fs::remove_file(&gate);
		resumes("b", true);
		let daemons = procs(&d.home);
		let o = std::thread::scope(|s| {
			let client = s.spawn(|| run("b", script));
			until("d to acknowledge some output", acked);
			if how == "kill" {
				// Not the client: it starts the next daemon.
				daemons.into_iter().for_each(kill);
			} else {
				let o = d.sc(&["daemon", "--restart"]);
				assert_eq!(o.code, Some(0), "{}", o.stderr);
				assert!(!o.stderr.contains("cancels"), "{}", o.stderr);
			}
			std::fs::write(&gate, "").unwrap();
			client.join().unwrap()
		});
		assert_eq!(
			(o.stdout.as_str(), o.code),
			(want.as_str(), Some(5)),
			"{how}: {}",
			o.stderr
		);
		assert!(
			o.stderr.contains("waiting up to") && o.stderr.contains("taken up again"),
			"{how}: {}",
			o.stderr
		);
		assert_eq!(std::fs::read_to_string(ws.join("out.txt")).unwrap(), "done\n", "{how}");
		until(&format!("{how}: no record after the end"), || count() == 0);
	}

	resumes("b", true);
	let _ = std::fs::remove_file(&gate);
	let mut mcp = Mcp::new(d);
	let init =
		json!({"protocolVersion": "2025-03-26", "capabilities": {}, "clientInfo": {"name": "e2e", "version": "0"}});
	mcp.call(1, "initialize", init);
	mcp.send(&json!({"jsonrpc": "2.0", "method": "notifications/initialized"}));
	let args = json!({"command": script, "cwd": ws, "on": "b", "background": true});
	let r = mcp.call(2, "tools/call", json!({"name": "run_job", "arguments": args}));
	let t = r["result"]["content"][0]["text"].as_str().unwrap_or_default();
	let id = t.split("with job \"").nth(1).and_then(|s| s.split('"').next());
	let id = id.unwrap_or_else(|| panic!("{r}")).to_string();
	until("d to acknowledge some output", acked);
	let o = d.sc(&["daemon", "--restart"]);
	assert_eq!(o.code, Some(0), "{}", o.stderr);
	std::fs::write(&gate, "").unwrap();
	let args = json!({"job": id, "wait_s": 60});
	let r = mcp.call(3, "tools/call", json!({"name": "job_result", "arguments": args}));
	let t = r["result"]["content"][0]["text"].as_str().unwrap_or_default();
	assert!(t.contains("exit code 5") && t.contains(want.trim_end()), "{r}");
	assert_eq!(t.matches("line2").count(), 1, "{r}");
	drop(mcp);

	// a goes back to the default, as an executor one version older is: a restart cancels as before.
	a.ok(&["config", "set", "jobs.resume", "false"]);
	a.ok(&["daemon", "--stop"]);
	let o = finish(a.command(&["daemon", "--detach"], false), "", WAIT);
	assert_eq!(o.code, Some(0), "{}", o.stderr);
	resumes("a", false);
	// Longer than the test waits: only a `Cancel` that arrives ends these jobs in time.
	let o = std::thread::scope(|s| {
		let client = s.spawn(|| run("a", "echo started; sleep 300"));
		until("the job to run on a", || running(a));
		let o = d.sc(&["daemon", "--restart"]);
		assert!(
			o.code == Some(0) && o.stderr.contains("restarting cancels job") && o.stderr.contains("(a)"),
			"{}",
			o.stderr
		);
		client.join().unwrap()
	});
	assert!(o.code != Some(0) && o.stderr.contains("cancelled"), "{}", o.stderr);
	assert!(!o.stderr.contains("waiting up to") && count() == 0, "{}", o.stderr);
	until("a to end the job", || !running(a));

	resumes("b", true);
	let o = std::thread::scope(|s| {
		let client = s.spawn(|| run("b", "echo started; sleep 300"));
		until("the job's record", || count() == 2);
		d.ok(&["daemon", "--stop"]);
		client.join().unwrap()
	});
	assert!(o.code != Some(0) && o.stderr.contains("cancelled"), "{}", o.stderr);
	assert!(!o.stderr.contains("waiting up to") && count() == 0, "{}", o.stderr);
	until("d's daemon to exit, and no client to start one", || {
		procs(&d.home).is_empty()
	});
	until("b to end the job", || !running(b));
	// Every stop of d reached c whole: c read d's `Close`, its last frame. Only the kill above cuts the stream.
	let log = std::fs::read_to_string(m.node("c").path("state/daemon.log")).unwrap();
	let ends: Vec<&str> = log
		.lines()
		.filter(|l| l.contains("link down: ") && l.ends_with("peer=d"))
		.collect();
	let cut = ends.iter().filter(|l| !l.contains("link down: shutdown")).count();
	assert!(ends.len() >= 4 && cut <= 1, "{log}");
}

/// Stand in for a dying daemon: hold the lock file and accept API connections without ever answering.
#[cfg(unix)]
fn hold_dying_daemon(paths: &Paths) -> (std::sync::mpsc::Sender<()>, std::thread::JoinHandle<()>) {
	let lock = std::fs::OpenOptions::new()
		.create(true)
		.truncate(false)
		.write(true)
		.open(paths.lock())
		.unwrap();
	lock.try_lock().unwrap();
	let _ = std::fs::remove_file(paths.socket());
	let listener = std::os::unix::net::UnixListener::bind(paths.socket()).unwrap();
	listener.set_nonblocking(true).unwrap();
	let (tx, rx) = std::sync::mpsc::channel();
	let thread = std::thread::spawn(move || {
		let mut conns = Vec::new();
		while rx.try_recv().is_err() {
			match listener.accept() {
				Ok((s, _)) => conns.push(s),
				Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
					std::thread::sleep(Duration::from_millis(20));
				}
				Err(_) => break,
			}
		}
		drop(conns);
		drop(listener);
		drop(lock);
	});
	(tx, thread)
}

/// A dying daemon holds the lock and still accepts on the socket without answering: `daemon --detach` and
/// `daemon --foreground` wait for it to let go instead of saying "already running", while a healthy daemon makes a
/// second `daemon` say so at once.
#[cfg(unix)]
#[test]
fn daemon_start_waits_for_a_dying_daemon_and_skips_a_running_one() {
	let root = tempfile::Builder::new().prefix("sc-e2e").tempdir_in("/tmp").unwrap();
	let a = alone(root.path());
	let _stops = Stops(&a);
	let paths = Paths::from_home(&a.home);
	paths.ensure().unwrap();

	// 1. `daemon --detach` waits past a dying stand-in, then starts and answers `status`.
	let (release, stand_in) = hold_dying_daemon(&paths);
	let mut detach = a.command(&["daemon", "--detach"], false).spawn().unwrap();
	std::thread::sleep(Duration::from_millis(700));
	let early = detach.try_wait().unwrap();
	release.send(()).unwrap();
	stand_in.join().unwrap();
	assert!(
		early.is_none(),
		"daemon --detach returned while the dying stand-in still held the lock and socket"
	);
	let out = detach.wait_with_output().unwrap();
	assert!(
		out.status.success(),
		"daemon --detach failed: {}",
		String::from_utf8_lossy(&out.stderr)
	);
	a.ok(&["status"]);

	// 2. A healthy running daemon still makes a second `daemon` say "the daemon is already running" at once.
	let started = Instant::now();
	let o = a.sc(&["daemon"]);
	assert_eq!(o.code, Some(0), "{}", o.stderr);
	assert!(
		o.stderr.contains("the daemon is already running"),
		"stderr: {}",
		o.stderr
	);
	assert!(
		started.elapsed() < Duration::from_secs(3),
		"second daemon waited {:?}",
		started.elapsed()
	);
	a.ok(&["status"]);

	// 3. `daemon --foreground` also waits past a dying stand-in and starts once it lets go.
	a.ok(&["daemon", "--stop"]);
	until("the stopped daemon to release its lock", || {
		std::fs::File::open(paths.lock()).map_or(true, |f| f.try_lock().is_ok())
	});
	let (release, stand_in) = hold_dying_daemon(&paths);
	let mut fg = a.command(&["daemon", "--foreground"], false).spawn().unwrap();
	std::thread::sleep(Duration::from_millis(700));
	let early = fg.try_wait().unwrap();
	release.send(()).unwrap();
	stand_in.join().unwrap();
	assert!(
		early.is_none(),
		"daemon --foreground took a dying daemon for a running one"
	);
	until("the foreground daemon to answer status", || {
		a.sc(&["status"]).code == Some(0)
	});
	a.ok(&["daemon", "--stop"]);
	let out = fg.wait_with_output().unwrap();
	assert!(
		out.status.success(),
		"daemon --foreground failed: {}",
		String::from_utf8_lossy(&out.stderr)
	);
	let stderr = String::from_utf8_lossy(&out.stderr);
	assert!(!stderr.contains("the daemon is already running"), "stderr: {stderr}");
}

/// Node `a` alone under `root`, set up but not started.
#[cfg(unix)]
fn alone(root: &Path) -> Node {
	let a = Node {
		name: "a",
		home: root.join("a"),
	};
	std::fs::create_dir(&a.home).unwrap();
	a.ok(&["init", "--name", "a"]);
	let p = Paths::from_home(&a.home);
	let mut c = Config::load(&p).unwrap();
	c.env.path = std::env::var("PATH").unwrap_or_default();
	c.jobs.probe_tools.clear();
	c.presence.source = "none".into();
	c.save(&p).unwrap();
	a
}

/// A session wakes another session on its own node, never itself, and the limit holds two of them that keep
/// answering each other.
#[cfg(target_os = "linux")]
#[test]
fn a_local_session_wakes_another_but_never_itself() {
	let root = tempfile::Builder::new().prefix("sc-e2e").tempdir_in("/tmp").unwrap();
	let a = Node::lone(root.path(), |c| c.wake.min_gap_s = 5);
	let _stops = Stops(&a);
	let (one, two) = ("local-one", "local-two");
	let send = |from: &str, to: &str, text: &str| {
		let o = a.as_session(from, &["send", to, text]);
		assert_eq!(o.code, Some(0), "{}", o.stderr);
	};
	let (c1, c2) = (a.agent(one), a.agent(two));
	let w1 = c1.waiter("Stop", "");
	let w2 = c2.waiter("Stop", "");
	until("both waiters to register", || a.has_session(one) && a.has_session(two));

	// A message to every Claude Code session here reaches its sender too: it wakes the other one, never the sender.
	// The clock starts before the wake, so the gap below is a lower bound on a machine of any speed.
	let before = Instant::now();
	send(one, "claude@a", "ping from one");
	let o = w2.recv_timeout(WAIT).expect("one's message to wake two");
	assert_eq!(o.code, Some(2), "{}", o.stderr);
	assert!(
		o.stderr.contains("ping from one") && o.stderr.contains("not from your user"),
		"{}",
		o.stderr
	);
	let w2 = c2.waiter("Stop", "");
	assert!(
		w1.recv_timeout(Duration::from_secs(3)).is_err(),
		"one's own message woke it"
	);

	// Two answers and wakes one; one's next answer waits out two's gap and says so.
	send(two, &format!("claude:{one}@a"), "pong from two");
	let o = w1.recv_timeout(WAIT).expect("two's answer to wake one");
	assert_eq!(o.code, Some(2), "{}", o.stderr);
	assert!(
		o.stderr.contains("pong from two") && !o.stderr.contains("ping from one"),
		"{}",
		o.stderr
	);
	let _w1 = c1.waiter("Stop", "");
	send(one, &format!("claude:{two}@a"), "ping again");
	let o = w2.recv_timeout(WAIT).expect("the held wake");
	assert_eq!(o.code, Some(2), "{}", o.stderr);
	assert!(
		before.elapsed() >= Duration::from_secs(4),
		"{:?} {}",
		before.elapsed(),
		o.stderr
	);
	assert!(
		o.stderr
			.starts_with("[shared-compute] wake limit: a session here is woken at most once per 5 s")
			&& o.stderr.contains("ping again"),
		"{}",
		o.stderr
	);
}

/// A waiter outlives a daemon restart: it waits without starting the daemon, registers again once it is back, and
/// a message sent after the restart wakes the session.
#[cfg(target_os = "linux")]
#[test]
fn a_waiter_outlives_a_daemon_restart() {
	let root = tempfile::Builder::new().prefix("sc-e2e").tempdir_in("/tmp").unwrap();
	let a = Node::lone(root.path(), |c| c.wake.min_gap_s = 5);
	let _stops = Stops(&a);
	// Its environment would let it start a daemon: only its own choice keeps it from doing so.
	let w = a.waiter_from("restarted", "Stop", "", "cli", true);
	let cleared = a.waiter("cleared", "Stop", "");
	until("the waiters to register", || {
		a.has_session("restarted") && a.has_session("cleared")
	});
	a.ok(&["daemon", "--stop"]);
	// `/clear` while the daemon is down: the record of the process now names another session, so its old waiter ends.
	let record = std::fs::read_dir(a.path(".claude/sessions"))
		.unwrap()
		.map(|e| e.unwrap().path())
		.find(|p| std::fs::read_to_string(p).unwrap().contains("\"cleared\""))
		.unwrap();
	std::fs::write(&record, r#"{"sessionId":"after-clear","entrypoint":"cli"}"#).unwrap();
	let o = cleared
		.recv_timeout(Duration::from_secs(10))
		.expect("a waiter whose session is gone to stop retrying");
	assert_eq!(o.code, Some(0), "{}", o.stderr);
	// A waiter that never reached a daemon ends at once: stops with no daemon leave no waiters behind.
	let o = a
		.waiter("never-reached", "Stop", "")
		.recv_timeout(Duration::from_secs(3))
		.expect("a waiter with no daemon to end at once");
	assert_eq!(o.code, Some(0), "{}", o.stderr);
	assert!(
		w.recv_timeout(Duration::from_secs(4)).is_err(),
		"the waiter ended with its daemon"
	);
	assert_ne!(a.sc(&["status"]).code, Some(0), "the waiter started a daemon");
	let restart = Instant::now();
	a.start();
	a.ok(&["send", "claude:restarted@a", "after the restart"]);
	let o = w
		.recv_timeout(WAIT)
		.expect("the message to wake the session after the restart");
	assert_eq!(o.code, Some(2), "{}", o.stderr);
	assert!(o.stderr.contains("after the restart"), "{}", o.stderr);
	// Every session counts as woken when the daemon started: a restart does not open the limits.
	assert!(
		restart.elapsed() >= Duration::from_secs(5),
		"woken {:?} after the restart, within min_gap_s",
		restart.elapsed()
	);
}

/// A Claude Code too old to run the stop waiter in the background would wait on it for a week: the waiter sees the
/// version in the session record, ends at once, prints nothing, and the daemon says why native wake is off.
#[cfg(target_os = "linux")]
#[test]
fn a_stop_waiter_in_the_foreground_ends_and_says_why() {
	let root = tempfile::Builder::new().prefix("sc-e2e").tempdir_in("/tmp").unwrap();
	let notices = root.path().join("notices.txt");
	let file = q(&notices.display().to_string());
	let a = Node::lone(root.path(), |c| {
		c.wake.min_gap_s = 1;
		c.presence.source = "command".into();
		c.presence.idle_command = "echo 1000".into();
		c.notify.command = format!("printf '%s\\n' \"$SC_BODY\" >> {file}");
	});
	let _stops = Stops(&a);
	// The session's start waiter, registered before its first stop.
	let start = a.waiter("held", "SessionStart", "");
	until("the start waiter to register", || a.has_session("held"));
	// Its stand-in Claude Code stays alive after the waiter, as the real one does.
	let out = root.path().join("waiter.out");
	let redirect = format!("> {} 2>&1; sleep 60", q(&out.display().to_string()));
	let _held = a.waiter_with("held", "Stop", &redirect, "cli", false, "2.1.300");
	until("the waiter in the foreground to end", || {
		a.json(&["status"])["wake_off"].as_str().is_some()
	});
	until("the waiter to exit", || {
		!procs(&a.home)
			.into_iter()
			.any(|p| sc_agents::process(p).is_some_and(|i| i.cmdline.contains("Stop+wait")))
	});
	assert_eq!(std::fs::read_to_string(&out).unwrap(), "", "it printed something");
	let st = a.json(&["status"]);
	let off = st["wake_off"].as_str().unwrap_or_default();
	assert!(off.contains("claude:held") && off.contains("foreground"), "{st}");
	// The start waiter runs in the foreground too: a wake through it would reach the terminal, not the model.
	let o = start.recv_timeout(WAIT).expect("the start waiter to end");
	assert_eq!((o.code, o.stderr.as_str()), (Some(0), ""));
	let o = a.waiter("fresh", "SessionStart", "").recv_timeout(WAIT);
	let o = o.expect("a new start waiter to end at once");
	assert_eq!((o.code, o.stderr.as_str()), (Some(0), ""));
	// The session is idle with no waiter: a message gets a notice within seconds.
	a.ok(&["send", "claude:held@a", "hello"]);
	until("the notice", || {
		std::fs::read_to_string(&notices).is_ok_and(|n| n.contains("is waiting for claude:held@a"))
	});
	// A version that runs the hook in the background keeps its waiter, and shows the agent runs it there now.
	let w = a.waiter("kept", "Stop", "");
	until("the waiter to register", || a.has_session("kept"));
	assert!(w.recv_timeout(Duration::from_secs(5)).is_err(), "the waiter ended");
	assert!(a.json(&["status"])["wake_off"].is_null());
}

/// Two wakes in a row with no prompt from a person, with `unattended = 2`: the second says it is the last, the next
/// waiter ends at once, and a message then gets a notice that says why. A person's prompt lets wakes come again.
#[cfg(target_os = "linux")]
#[test]
fn wakes_in_a_row_end_until_a_person_prompts() {
	let root = tempfile::Builder::new().prefix("sc-e2e").tempdir_in("/tmp").unwrap();
	let notices = root.path().join("notices.txt");
	let file = q(&notices.display().to_string());
	let a = Node::lone(root.path(), |c| {
		c.wake.min_gap_s = 1;
		c.wake.unattended = 2;
		c.presence.source = "command".into();
		c.presence.idle_command = "echo 1000".into();
		c.notify.command = format!("printf '%s\\n' \"$SC_BODY\" >> {file}");
	});
	let _stops = Stops(&a);
	let id = "unattended";
	let dir = a.waiters(id, 4);
	let run = |i: u32| std::fs::write(dir.join(format!("go{i}")), "").unwrap();
	let ended = |i: u32| {
		until(&format!("waiter {i} to end"), || dir.join(format!("code{i}")).exists());
		let code = std::fs::read_to_string(dir.join(format!("code{i}"))).unwrap();
		(
			code.trim().to_string(),
			std::fs::read_to_string(dir.join(format!("err{i}"))).unwrap(),
		)
	};
	let send = |text: &str| a.ok(&["send", &format!("claude:{id}@a"), text]);
	let last = "[shared-compute] this is the last wake until a person prompts this session";

	run(1);
	until("the first waiter to register", || a.has_session(id));
	send("one");
	let (code, err) = ended(1);
	assert!(
		code == "2" && err.contains("one") && !err.contains(last),
		"{code} {err}"
	);
	run(2);
	send("two");
	let (code, err) = ended(2);
	assert!(
		code == "2" && err.starts_with(last) && err.contains("two"),
		"{code} {err}"
	);
	// Capped: the next stop waiter ends at once, and a message gets a notice that says why, within seconds.
	run(3);
	assert_eq!(ended(3), ("0".into(), String::new()));
	send("three");
	until("the notice that says why", || {
		std::fs::read_to_string(&notices)
			.is_ok_and(|n| n.contains("woken 2 times in a row with no prompt from a person"))
	});
	// A person's prompt shows the message and starts the count again.
	let o = a.prompt(id, "go on");
	assert!(o.stdout.contains("three"), "{}", o.stdout);
	run(4);
	send("four");
	let (code, err) = ended(4);
	assert!(
		code == "2" && err.contains("four") && !err.contains(last),
		"{code} {err}"
	);
}

#[cfg(unix)]
#[test]
fn a_daemon_started_by_a_job_survives_its_end_and_its_kill() {
	let root = scratch();
	let a = Node {
		name: "a",
		home: root.path().join("a"),
	};
	let b = Node {
		name: "b",
		home: root.path().join("b"),
	};
	let target = Node {
		name: "target",
		home: root.path().join("target"),
	};
	for n in [&a, &b, &target] {
		std::fs::create_dir(&n.home).unwrap();
		n.ok(&["init", "--name", n.name]);
		let p = Paths::from_home(&n.home);
		let mut c = Config::load(&p).unwrap();
		c.jobs.probe_tools.clear();
		c.presence.source = "none".into();
		c.hints.pressure = false;
		c.save(&p).unwrap();
	}
	let key_of = |n: &Node| {
		n.ok(&["join-line"])
			.stdout
			.split_whitespace()
			.nth(4)
			.unwrap()
			.to_string()
	};
	a.ok(&[
		"peer",
		"add",
		"b",
		&key_of(&b),
		"--allow",
		"message",
		"--exec",
		&link_command(&b),
	]);
	b.ok(&["peer", "add", "a", &key_of(&a), "--allow", "message,jobs"]);
	let (_sa, _sb, _st) = (Stops(&a), Stops(&b), Stops(&target));
	b.start_with_bus();
	a.start();
	until("a to see b online", || a.online().iter().any(|n| n == "b"));

	let exe = q(BIN);
	let target_home = q(&target.home.display().to_string());

	// 1. Normal end of the job: the detached daemon stays up.
	let cmd = format!("SHARED_COMPUTE_HOME={target_home} {exe} daemon --detach");
	let out = a.ok(&["run", "--on", "b", "--no-inputs", "--no-return", "--", &cmd]);
	assert_eq!(out.code, Some(0), "{}\n{}", out.stdout, out.stderr);
	assert_eq!(
		target.sc(&["status"]).code,
		Some(0),
		"target daemon died when the job ended normally"
	);
	target.ok(&["daemon", "--stop"]);
	until("target to stop", || procs(&target.home).is_empty());

	// 2. Killed job (timeout): the detached daemon survives, while a stray setsid child dies.
	let cmd = format!(
		"SHARED_COMPUTE_HOME={target_home} {exe} daemon --detach && \
		 ( setsid sleep 300 </dev/null >/dev/null 2>&1 & echo \"STRAY=$!\" ); \
		 sleep 300"
	);
	let out = a.sc(&[
		"run",
		"--on",
		"b",
		"--no-inputs",
		"--no-return",
		// The daemon has to be up before the limit, also on a busy machine.
		"--timeout",
		"10",
		"--",
		&cmd,
	]);
	assert_ne!(
		out.code,
		Some(0),
		"job should have timed out: {}\n{}",
		out.stdout,
		out.stderr
	);
	let stray: u32 = out
		.stdout
		.lines()
		.find_map(|l| l.strip_prefix("STRAY="))
		.and_then(|s| s.trim().parse().ok())
		.unwrap_or_else(|| panic!("no STRAY pid in {}\n{}", out.stdout, out.stderr));
	until("stray setsid child to die", || !sc_config::os::pid_alive(stray));
	assert_eq!(
		target.sc(&["status"]).code,
		Some(0),
		"target daemon died when the job that started it was killed"
	);
	#[cfg(target_os = "linux")]
	{
		let pids = procs(&target.home);
		assert!(!pids.is_empty(), "expected target daemon pid");
		let needle = format!("{}=", sc_config::os::RUN_MARK);
		for p in pids {
			if let Ok(env) = std::fs::read(format!("/proc/{p}/environ")) {
				assert!(
					!env.split(|&b| b == 0).any(|e| e.starts_with(needle.as_bytes())),
					"detached daemon {p} carries {}",
					sc_config::os::RUN_MARK
				);
			}
			// With cgroup kills, the daemon left the job's scope too.
			let cg = std::fs::read_to_string(format!("/proc/{p}/cgroup")).unwrap_or_default();
			assert!(!cg.contains(sc_config::os::JOB_SCOPE_PREFIX), "{p} stays in {cg}");
		}
		let doctor = b.ok(&["doctor"]).stdout;
		eprintln!(
			"b: {}",
			doctor
				.lines()
				.find(|l| l.contains("cgroups"))
				.unwrap_or("no cgroups line")
		);
	}
}

/// A job that restarts the daemon of the node it runs on: the stop ends the job, and a new daemon still comes up.
#[cfg(target_os = "linux")]
#[test]
fn a_job_that_restarts_its_own_daemon_leaves_a_new_one_running() {
	let root = scratch();
	let a = Node {
		name: "a",
		home: root.path().join("a"),
	};
	let b = Node {
		name: "b",
		home: root.path().join("b"),
	};
	for n in [&a, &b] {
		std::fs::create_dir(&n.home).unwrap();
		n.ok(&["init", "--name", n.name]);
		let p = Paths::from_home(&n.home);
		let mut c = Config::load(&p).unwrap();
		c.jobs.probe_tools.clear();
		c.presence.source = "none".into();
		c.hints.pressure = false;
		c.save(&p).unwrap();
	}
	let key_of = |n: &Node| {
		n.ok(&["join-line"])
			.stdout
			.split_whitespace()
			.nth(4)
			.unwrap()
			.to_string()
	};
	a.ok(&[
		"peer",
		"add",
		"b",
		&key_of(&b),
		"--allow",
		"message",
		"--exec",
		&link_command(&b),
	]);
	b.ok(&["peer", "add", "a", &key_of(&a), "--allow", "message,jobs"]);
	let (_sa, _sb) = (Stops(&a), Stops(&b));
	b.start_with_bus();
	a.start();
	until("a to see b online", || a.online().iter().any(|n| n == "b"));
	// The daemon and its parent, not a link process that carries b's home too.
	let daemons = || {
		procs(&b.home)
			.into_iter()
			.filter(|p| std::fs::read(format!("/proc/{p}/cmdline")).is_ok_and(|c| c.windows(6).any(|w| w == b"daemon")))
			.collect::<Vec<_>>()
	};
	let old = daemons();
	assert_eq!(old.len(), 2, "{old:?}");
	let cmd = format!(
		"SHARED_COMPUTE_HOME={} {} daemon --restart",
		q(&b.home.display().to_string()),
		q(BIN)
	);
	let out = a.sc(&["run", "--on", "b", "--no-inputs", "--no-return", "--", &cmd]);
	until("a new daemon on b", || {
		let now = daemons();
		now.len() == 2 && now.iter().all(|p| !old.contains(p))
	});
	assert!(out.code.is_some(), "{}\n{}", out.stdout, out.stderr);
}

/// Kills a process left by a failed test.
#[cfg(target_os = "linux")]
struct Reap(u32);

#[cfg(target_os = "linux")]
impl Drop for Reap {
	fn drop(&mut self) {
		kill(self.0);
	}
}

/// A job this node runs itself goes through a cgroup of its own too: a grandchild that left its session and cleared
/// its environment dies at the time limit. It runs only where cgroup kills are delegated.
#[cfg(target_os = "linux")]
#[test]
fn a_job_run_here_dies_with_its_cgroup() {
	let root = scratch();
	let a = Node::lone(root.path(), |_| {});
	let _stops = Stops(&a);
	a.ok(&["daemon", "--stop"]);
	a.start_with_bus();
	if !a.ok(&["doctor"]).stdout.contains("cgroup v2 kills in use") {
		eprintln!("skipped: cgroup kills are not delegated here");
		return;
	}
	let pidfile = root.path().join("grandchild");
	let script = root.path().join("dfork.py");
	let py = format!(
		"import os, shutil\nsleep = shutil.which('sleep')\nif os.fork(): os._exit(0)\nos.setsid()\n\
		 if os.fork(): os._exit(0)\nopen({:?}, 'w').write(str(os.getpid()))\nfd = os.open('/dev/null', os.O_RDWR)\n\
		 for d in (0, 1, 2): os.dup2(fd, d)\nos.execve(sleep, ['sleep', '300'], {{}})\n",
		pidfile.display().to_string()
	);
	std::fs::write(&script, py).unwrap();
	let cmd = format!("python3 {} && sleep 300", q(&script.display().to_string()));
	let out = a.sc(&["run", "--no-inputs", "--no-return", "--timeout", "3", "--", &cmd]);
	assert_ne!(out.code, Some(0), "{}\n{}", out.stdout, out.stderr);
	let pid: u32 = std::fs::read_to_string(&pidfile).unwrap().trim().parse().unwrap();
	let _reap = Reap(pid);
	until("the grandchild to die", || !sc_config::os::pid_alive(pid));
}

/// A podman job this node runs itself carries the node's label and a time limit, as one run for others does.
#[cfg(target_os = "linux")]
#[test]
fn a_podman_job_run_here_carries_the_node_label_and_its_limit() {
	let root = scratch();
	let a = Node::lone(root.path(), |c| {
		c.sandbox.backend = sc_config::SandboxBackend::Podman;
		c.sandbox.image = "docker.io/library/busybox:latest".into();
		c.jobs.sandbox = sc_config::SandboxMode::Always;
	});
	let _stops = Stops(&a);
	a.ok(&["daemon", "--stop"]);
	// The node's HOME is its own folder: podman keeps its images under the real one.
	let data = std::env::var("XDG_DATA_HOME")
		.unwrap_or_else(|_| format!("{}/.local/share", std::env::var("HOME").unwrap_or_default()));
	a.start_with_bus_and(&[("XDG_DATA_HOME", data)]);
	let podman = |args: &[&str]| {
		Command::new("podman")
			.args(args)
			.output()
			.map(|o| String::from_utf8_lossy(&o.stdout).trim().to_string())
			.unwrap_or_default()
	};
	let mut run = a
		.command(
			&["run", "--no-inputs", "--no-return", "--timeout", "40", "--", "sleep 30"],
			false,
		)
		.stdout(Stdio::piped())
		.stderr(Stdio::piped())
		.spawn()
		.unwrap();
	// Another test may run a container of its own node.
	let label = format!("label=shared-compute.node={}", sc_jobs::node_tag(&a.path("state")));
	let end = Instant::now() + WAIT;
	let name = loop {
		if run.try_wait().unwrap().is_some() {
			let mut err = String::new();
			run.stderr.take().unwrap().read_to_string(&mut err).unwrap();
			assert!(err.contains("sandbox"), "{err}");
			eprintln!("skipped: podman does not work here");
			return;
		}
		let n = podman(&[
			"ps",
			"--filter",
			&label,
			"--filter",
			"name=^sc-",
			"--format",
			"{{.Names}}",
		]);
		if !n.is_empty() {
			break n;
		}
		assert!(Instant::now() < end, "no container with the node label");
		std::thread::sleep(Duration::from_millis(100));
	};
	let seen = podman(&[
		"inspect",
		"--format",
		"{{.Config.Timeout}} {{index .Config.Labels \"shared-compute.node\"}}",
		&name,
	]);
	let _ = run.kill();
	let _ = run.wait();
	until("the container to go", || {
		podman(&[
			"ps",
			"-a",
			"--filter",
			&format!("name=^{name}$"),
			"--format",
			"{{.Names}}",
		])
		.is_empty()
	});
	let (timeout, label) = seen.split_once(' ').unwrap_or_default();
	// The most that an `Adjust` may give it: the limit in force is the node's to keep.
	let most = Config::default().jobs.max_runtime_s.to_string();
	assert!(timeout == most && label.len() == 32, "{seen}");
}

/// `doctor` says whether cgroup kills are in use: never without the user bus, as the probe finds them with it. Then
/// `jobs.enforce_mem` has no effect, which it says too.
#[cfg(target_os = "linux")]
#[test]
fn doctor_reports_cgroup_kills_state() {
	let root = scratch();
	let a = Node::lone(root.path(), |c| c.jobs.enforce_mem = true);
	let _stops = Stops(&a);
	let line = || {
		let out = a.ok(&["doctor"]).stdout;
		out.lines()
			.find(|l| l.starts_with("ok") && l.contains("cgroups"))
			.unwrap_or_else(|| panic!("no cgroups line in:\n{out}"))
			.to_string()
	};
	let off = line();
	assert!(off.contains("cgroup kills not in use"), "{off}");
	let out = a.ok(&["doctor"]).stdout;
	assert!(out.contains("jobs.enforce_mem has no effect"), "{out}");
	a.ok(&["daemon", "--stop"]);
	a.start_with_bus();
	let path = std::env::var("PATH").unwrap_or_default();
	let want = if sc_config::os::probe_cgroup_kill(&path).is_some() {
		"cgroup v2 kills in use"
	} else {
		"cgroup kills not in use"
	};
	let now = line();
	assert!(now.contains(want), "{now}");
}

#[path = "e2e/workspace.rs"]
mod workspace;

/// A load-mode node's room reaches a direct neighbour over the link beat as soon as it changes, not at the next
/// heartbeat (here a minute away), and changes the neighbour's `where` line. The load comes from a test file.
#[cfg(all(unix, debug_assertions))]
#[test]
fn a_load_mode_nodes_room_reaches_its_neighbour_at_once() {
	let root = scratch();
	let (a, b) = (
		Node {
			name: "a",
			home: root.path().join("a"),
		},
		Node {
			name: "b",
			home: root.path().join("b"),
		},
	);
	let mut keys = BTreeMap::new();
	for n in [&a, &b] {
		std::fs::create_dir(&n.home).unwrap();
		n.ok(&["init", "--name", n.name]);
		let p = Paths::from_home(&n.home);
		let mut c = Config::load(&p).unwrap();
		c.env.path = std::env::var("PATH").unwrap_or_default();
		c.jobs.probe_tools.clear();
		c.presence.source = "none".into();
		(c.mesh.gossip_s, c.mesh.offline_s) = (60, 300);
		if n.name == "b" {
			(c.jobs.admit, c.jobs.max_jobs, c.jobs.cpus_per_job) = (sc_config::Admit::Load, None, 1);
		}
		c.save(&p).unwrap();
		let line = n.ok(&["join-line"]).stdout;
		keys.insert(n.name, line.split_whitespace().nth(4).unwrap().to_string());
	}
	let link = link_command(&b);
	a.ok(&[
		"peer",
		"add",
		"b",
		&keys["b"],
		"--allow",
		"message,jobs",
		"--exec",
		&link,
	]);
	b.ok(&["peer", "add", "a", &keys["a"], "--allow", "message,jobs"]);
	let _stops = (Stops(&a), Stops(&b));
	let load = b.path("load");
	let full = "cpus=4 busy=4 load1=4 mem_total_mb=64000 mem_avail_mb=60000";
	std::fs::write(&load, full).unwrap();
	for n in [&b, &a] {
		let mut d = n.command(&["daemon", "--detach"], false);
		d.env(sc_caps::TEST_LOAD_ENV, &load);
		let o = finish(d, "", WAIT);
		assert_eq!(o.code, Some(0), "{}{}", o.stdout, o.stderr);
	}
	let notes = || -> String {
		let v = a.json(&["where", "os"]);
		let c = v.as_array().unwrap().iter().find(|c| c["node"] == "b").cloned();
		c.map(|c| c["notes"].to_string()).unwrap_or_default()
	};
	// Like `until`, but says what a still saw.
	let sees = |want: &str| {
		let end = Instant::now() + WAIT;
		loop {
			let n = notes();
			if n.contains(want) {
				return;
			}
			assert!(Instant::now() < end, "waiting for {want:?}, a still sees {n:?} on b");
			std::thread::sleep(Duration::from_millis(200));
		}
	};
	sees("full now");
	std::fs::write(&load, full.replace("busy=4 load1=4", "busy=0 load1=0")).unwrap();
	let t = Instant::now();
	sees("room for 3 more jobs");
	assert!(t.elapsed() < Duration::from_secs(20), "{:?}", t.elapsed());
	let v = a.json(&["status"]);
	let l = v["links"]
		.as_array()
		.unwrap()
		.iter()
		.find(|l| l["peer"] == "b")
		.unwrap();
	assert!(l["received"]["beat"]["frames"].as_u64() > Some(1), "{l}");
	assert!(
		l["received"]["heartbeat"].is_null(),
		"beats, not signed heartbeats: {l}"
	);
}

#[cfg(unix)]
#[path = "e2e/settings.rs"]
mod settings;

#[cfg(target_os = "linux")]
#[path = "e2e/keepers.rs"]
mod keepers;

#[cfg(windows)]
#[path = "e2e/keepers_windows.rs"]
mod keepers_windows;

#[cfg(target_os = "linux")]
#[path = "e2e/checkpoint.rs"]
mod checkpoint;

#[cfg(unix)]
#[path = "e2e/failure.rs"]
mod failure;

#[cfg(unix)]
#[path = "e2e/handoff.rs"]
mod handoff;

#[cfg(unix)]
#[path = "e2e/handover.rs"]
mod handover;

#[cfg(unix)]
#[path = "e2e/usage.rs"]
mod usage;
