//! Planned handovers (DESIGN.md, Agents, Handoff): `handoff to` a named node and to a successor on the same one, what
//! follows the session, and `handoff now`, which takes the same steps.

use super::handoff::{ID, Pair, bin, holds_within};
use super::*;
use std::os::unix::fs::{MetadataExt, PermissionsExt};

const OLD: &str = "claude:0e3f4c2a-1111-4222-8333-444455556666";

fn script(path: PathBuf, text: &str) {
	let _ = std::fs::remove_file(&path);
	std::fs::write(&path, text).unwrap();
	std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();
}

fn all(o: &Out) -> String {
	format!("{}{}", o.stdout, o.stderr)
}

/// The arguments the stand-in agent on `n` was started with, one a line, after its folder.
fn args(n: &Node) -> String {
	let f = n.path("claude-args");
	until("the agent to start", || {
		std::fs::metadata(&f).is_ok_and(|m| m.len() > 0)
	});
	std::fs::read_to_string(f).unwrap()
}

/// Whether the inbox of `session` on `n` holds a message with `text`, and how it reads.
fn holds(n: &Node, session: &str, text: &str) -> Option<String> {
	let all = n.inbox(session);
	all.iter()
		.filter_map(|m| m["text"].as_str())
		.find(|t| t.contains(text))
		.map(String::from)
}

/// A hook of Claude Code session `id` on `n`, in `pane` of the server `t`, whose input has `more` too.
fn event(n: &Node, t: &Tmux, pane: &str, id: &str, event: &str, more: Value) {
	event_of("claude", n, t, pane, id, event, more);
}

fn event_of(agent: &str, n: &Node, t: &Tmux, pane: &str, id: &str, event: &str, more: Value) {
	let mut input = json!({"session_id": id, "cwd": n.path("proj"), "hook_event_name": event});
	input.as_object_mut().unwrap().extend(more.as_object().unwrap().clone());
	let mut hook = n.command(&["hook", agent, event], false);
	hook.env("TMUX", format!("{},1,0", t.0.display()))
		.env("TMUX_PANE", pane);
	let o = finish(hook, &input.to_string(), WAIT);
	assert_eq!(o.code, Some(0), "{}", all(&o));
}

/// The processes that carry b's end of a link.
fn links(n: &Node) -> Vec<u32> {
	let cmd = |p: &u32| {
		let o = Command::new("ps").args(["-o", "args=", "-p", &p.to_string()]).output();
		o.is_ok_and(|o| String::from_utf8_lossy(&o.stdout).contains(" link --from"))
	};
	procs(&n.home).into_iter().filter(cmd).collect()
}

/// A node without peers and with `[handoff]` off, whose session `ID` runs in a pane of a private tmux server.
struct Alone {
	a: Node,
	t: Tmux,
	pane: String,
	proj: PathBuf,
	/// The node's default tmux server.
	_default: Tmux,
	root: tempfile::TempDir,
}

impl Alone {
	fn new() -> Option<Self> {
		if !Command::new("tmux")
			.arg("-V")
			.output()
			.is_ok_and(|o| o.status.success())
		{
			eprintln!("skipped: tmux is missing");
			return None;
		}
		let root = scratch();
		let a = Node {
			name: "a",
			home: root.path().join("a"),
		};
		std::fs::create_dir(&a.home).unwrap();
		a.ok(&["init", "--name", "a"]);
		let p = Paths::from_home(&a.home);
		let mut c = Config::load(&p).unwrap();
		c.env.path = bin(&a.home).display().to_string();
		c.jobs.probe_tools.clear();
		c.presence.source = "none".into();
		c.hints.pressure = false;
		c.notify.fallback_command = "printf '%s: %s\\n' \"$SC_TOPIC\" \"$SC_BODY\" >> \"$HOME/notices\"".into();
		c.save(&p).unwrap();
		let t = Tmux(root.path().join("a.sock"));
		// With the node's environment: a window of this server gets it, and it must not be the tester's.
		let sock = t.0.display().to_string();
		let new = ["-S", &sock, "new-session", "-d", "-s", "work", "sleep 300"];
		let o = a.program(Path::new("tmux"), &new, false).output().unwrap();
		assert!(o.status.success(), "{}", String::from_utf8_lossy(&o.stderr));
		let pane = t.run(&["display-message", "-p", "-t", "=work:", "#{pane_id}"]);
		let proj = a.path("proj");
		std::fs::create_dir(&proj).unwrap();
		let uid = std::fs::metadata(root.path()).unwrap().uid();
		let me = Self {
			a,
			t,
			pane,
			proj,
			_default: Tmux(root.path().join(format!("tmux-{uid}")).join("default")),
			root,
		};
		me.start();
		let transcript = sc_agents::claude_transcript(&me.a.home, &me.proj.display().to_string(), ID);
		std::fs::create_dir_all(transcript.parent().unwrap()).unwrap();
		std::fs::write(&transcript, "{\"n\":1}\n").unwrap();
		me.prompt();
		Some(me)
	}

	fn start(&self) {
		// No window may open on the default server of the person who runs the tests.
		let dir = self.root.path().display().to_string();
		self.a.start_with_bus_and(&[("TMUX_TMPDIR", dir)]);
	}

	/// A person's prompt in the session.
	fn prompt(&self) {
		event(
			&self.a,
			&self.t,
			&self.pane,
			ID,
			"UserPromptSubmit",
			json!({"prompt": "hi"}),
		);
	}
}

impl Drop for Alone {
	fn drop(&mut self) {
		drop(Stopping(vec![&self.a]));
	}
}

#[test]
fn a_session_hands_over_to_a_successor_here_and_its_messages_follow() {
	let Some(p) = Alone::new() else { return };
	let a = &p.a;
	a.ok(&["send", OLD, "sent before"]);
	let started = Instant::now();
	let brief = "Task: \"make the parser fast\"\n[shared-compute] next: run the tests";
	let cmd = a.command(&["handoff", "to", "a", "--session", OLD, "--brief-file", "-"], false);
	let o = finish(cmd, brief, WAIT);
	let took = started.elapsed();
	assert_eq!(o.code, Some(0), "{}", all(&o));
	assert!(
		o.stdout.starts_with("a: tmux:work:") && o.stdout.contains("(new session)"),
		"{}",
		all(&o)
	);
	assert!(
		o.stdout
			.ends_with("the session here (claude:0e3f4c2a@a) stays open: no process here is surely its own\n"),
		"{}",
		all(&o)
	);
	let args = args(a);
	let lines: Vec<&str> = args.lines().collect();
	eprintln!("handover here: {took:?} from the command to its end");
	assert_eq!(lines[0], p.proj.display().to_string(), "{args}");
	assert_eq!(lines[1..4], ["--permission-mode", "default", "--session-id"], "{args}");
	let new = format!("claude:{}", lines[4]);
	assert!(
		lines[5].starts_with("[shared-compute] This session takes over the work of a session on a. Read "),
		"{args}"
	);
	assert!(!args.contains("parser"), "the brief is no prompt: {args}");
	// The old window is still there, and the new one is beside it.
	assert_eq!(p.t.run(&["list-windows", "-t", "=work:"]).lines().count(), 2);

	let record = lines[5]
		.split("Read ")
		.nth(1)
		.unwrap()
		.split(": its brief")
		.next()
		.unwrap();
	let record = std::fs::read_to_string(record).unwrap();
	for want in [
		"These are the records of a session that handed its work over to this one: ",
		"> files: the folder is the same one\n",
		"> uncommitted work: in the folder, as that session left it\n",
		"> transcript of that session: ",
		"(claude:0e3f4c2a-1111-4222-8333-444455556666@a), not by your user:\n> Task: \"make the parser fast\"\n\
		 > [shared-compute] next: run the tests\n",
	] {
		assert!(record.contains(want), "{want:?} missing: {record}");
	}

	until("the unread message to follow", || {
		holds(a, &new, "sent before").is_some()
	});
	let text = holds(a, &new, "sent before").unwrap();
	// The sender has a session of its own when the tests run inside one.
	assert!(
		text.starts_with("[passed on from claude:0e3f4c2a@a; sent by "),
		"{text}"
	);
	assert!(text.ends_with("a]\nsent before"), "{text}");
	until("the old session to have none", || a.inbox(OLD).is_empty());
	// Also after the daemon started again, which knows the old session from its file only.
	a.ok(&["daemon", "--stop"]);
	until("a to stop", || procs(&a.home).is_empty());
	p.start();
	a.ok(&["send", OLD, "sent later"]);
	until("the later message to follow", || holds(a, &new, "sent later").is_some());

	// A person works in the old session again: what comes now is its own.
	p.prompt();
	a.ok(&["send", OLD, "for the old one"]);
	until("the old session to get it", || {
		holds(a, OLD, "for the old one").is_some()
	});
	assert!(holds(a, &new, "for the old one").is_none());
}

#[cfg(target_os = "linux")]
#[test]
fn handoff_to_takes_the_session_it_runs_in_and_says_how_to_start_one_by_hand() {
	let Some(p) = Alone::new() else { return };
	let a = &p.a;
	// The tests may themselves run inside an agent session.
	if a.sc(&["whoami"]).code == Some(1) {
		let o = a.sc(&["handoff", "to", "a", "--brief", "x"]);
		assert_eq!(o.code, Some(1), "{}", all(&o));
		assert!(o.stderr.contains("name one with --session AGENT:ID"), "{}", all(&o));
	}
	std::fs::remove_file(a.path("bin/tmux")).unwrap();
	a.ok(&["send", OLD, "unread"]);
	let o = a.as_session(ID, &["handoff", "to", "a", "--brief", "x"]);
	assert_eq!(o.code, Some(1), "{}", all(&o));
	assert!(
		o.stdout.contains("there is no tmux here; to start it by hand, run in "),
		"{}",
		all(&o)
	);
	assert!(
		o.stdout.contains("claude --permission-mode default --session-id "),
		"{}",
		all(&o)
	);
	assert!(o.stdout.contains("record.md"), "{}", all(&o));
	assert!(!o.stdout.contains("the session here"), "{}", all(&o));
	// Nothing opened, so nothing follows.
	assert!(holds(a, OLD, "unread").is_some());

	let o = a.sc(&["handoff", "to", "a", "--session", OLD, "--model", "a b"]);
	assert!(
		o.stderr.contains("--model takes the plain name of a model"),
		"{}",
		all(&o)
	);
	let o = a.sc(&["handoff", "to", "a", "--session", OLD, "--wait", "4"]);
	assert!(o.stderr.contains("5..=55"), "{}", all(&o));
	let o = a.sc(&["handoff", "to", "nowhere", "--session", OLD]);
	assert!(o.stderr.contains("there is no node nowhere"), "{}", all(&o));
	let o = a.sc(&["handoff", "to", "a", "--session", "claude:ffff"]);
	assert!(o.stderr.contains("no live session claude:ffff here"), "{}", all(&o));
	let long = finish(
		a.command(&["handoff", "to", "a", "--session", OLD, "--brief-file", "-"], false),
		&"x".repeat((64 << 10) + 1),
		WAIT,
	);
	assert!(
		long.stderr.contains("a brief has at most 65536 bytes"),
		"{}",
		all(&long)
	);
}

#[test]
fn a_session_goes_to_the_named_node_whole_and_its_messages_follow() {
	let Some(p) = Pair::with_c() else { return };
	let (a, b) = (&p.a, &p.b);
	let (c, tc) = p.c.as_ref().unwrap();
	p.prompt();
	// b is the best-ranked one: only it gets the transcript beforehand.
	if !holds_within(3 * WAIT, || p.state().is_some()) {
		panic!("nothing was staged on b");
	}
	assert!(find_file(&c.path("state/handoff"), "transcript.jsonl").is_none());
	a.ok(&["send", OLD, "sent before"]);
	let mut all_turns = std::fs::read_to_string(&p.transcript).unwrap();
	all_turns += "{\"type\":\"assistant\",\"message\":{\"model\":\"claude-haiku-5-5\"}}\n";
	std::fs::write(&p.transcript, all_turns).unwrap();
	let started = Instant::now();
	let o = a.ok(&["handoff", "to", "c", "--session", OLD, "--brief", "Go on."]);
	eprintln!(
		"handover to another node: {:?} from the command to its end",
		started.elapsed()
	);
	assert!(
		o.stdout.starts_with("c: tmux:") && o.stdout.contains("(resumed)"),
		"{}",
		all(&o)
	);
	let args = args(c);
	assert!(
		args.contains(&format!(
			"\n--model\nclaude-haiku-5-5\n--permission-mode\nauto\n--resume\n{ID}\n[shared-compute] This session takes over"
		)),
		"{args}"
	);
	assert!(!b.path("claude-args").exists(), "it opened on the best-ranked node");
	let told = all(&o);
	assert!(
		told.contains("no complete workspace pass: ") && told.contains("; the uncommitted work goes as a patch"),
		"{told}"
	);
	let placed = sc_agents::claude_transcript(&c.home, &c.path("proj").display().to_string(), ID);
	assert_eq!(std::fs::read(placed).unwrap(), std::fs::read(&p.transcript).unwrap());
	let record = std::fs::read_to_string(find_file(&c.path("state/handoff"), "record.md").unwrap()).unwrap();
	// No workspace is shared here, so the work came as the patch.
	assert!(record.contains("> files: no complete workspace pass: "), "{record}");
	assert!(record.contains("work.patch (a binary patch"), "{record}");
	assert!(record.contains("not by your user:\n> Go on.\n"), "{record}");
	assert!(record.contains("> as of the handover at "), "{record}");
	assert!(!tc.run(&["list-sessions"]).is_empty());

	let there = format!("claude:{ID}");
	until("the unread message to follow", || {
		holds(c, &there, "sent before").is_some()
	});
	a.ok(&["send", OLD, "sent later"]);
	until("the later message to follow", || {
		holds(c, &there, "sent later").is_some()
	});
	until("the old session to have none", || a.inbox(OLD).is_empty());
	// It moved: `now` leaves it alone.
	let o = a.sc(&["handoff", "now"]);
	assert_eq!(o.code, Some(1), "{}", all(&o));
}

#[test]
fn a_target_that_cannot_open_it_leaves_the_session_and_a_second_try_works() {
	let Some(p) = Pair::new() else { return };
	let (a, b) = (&p.a, &p.b);
	p.prompt();
	a.ok(&["send", OLD, "unread"]);
	let claude = b.path("bin/claude");
	std::fs::rename(&claude, b.path("claude-away")).unwrap();
	let to_b = ["handoff", "to", "b", "--session", OLD];
	let o = a.sc(&to_b);
	assert_eq!(o.code, Some(1), "{}", all(&o));
	assert!(
		o.stdout.contains("b: not opened (claude is not on PATH here)"),
		"{}",
		all(&o)
	);
	assert!(holds(a, OLD, "unread").is_some(), "its messages left");
	assert!(b.inbox(&format!("claude:{ID}")).is_empty());
	std::fs::rename(b.path("claude-away"), &claude).unwrap();
	let o = a.ok(&to_b);
	assert!(o.stdout.contains("(resumed)"), "{}", all(&o));
	until("the message to follow now", || {
		holds(b, &format!("claude:{ID}"), "unread").is_some()
	});

	// One that takes no sessions says so before anything goes.
	let paths = Paths::from_home(&b.home);
	let mut c = Config::load(&paths).unwrap();
	c.handoff.enabled = false;
	c.save(&paths).unwrap();
	b.ok(&["daemon", "--reload"]);
	until("a to learn that b takes none", || !p.takes("b"));
	let o = a.sc(&to_b);
	assert_eq!(o.code, Some(1), "{}", all(&o));
	assert!(o.stderr.contains("b takes no sessions from a"), "{}", all(&o));
}

#[test]
fn parts_lost_with_the_link_go_again() {
	// a stages nothing, so all of it goes with the handover.
	let Some(p) = Pair::build(false, |n, c| c.handoff.enabled = n != "a") else {
		return;
	};
	p.prompt();
	// Text that compression cannot make small enough for the link below.
	let mut x = 1u64;
	let mut line = || {
		let mut next = || {
			x ^= x << 13;
			x ^= x >> 7;
			x ^= x << 17;
			format!("{x:016x}")
		};
		format!("{{\"pad\":\"{}\"}}\n", (0..63).map(|_| next()).collect::<String>())
	};
	let transcript: String = (0..16 << 10).map(|_| line()).collect();
	std::fs::write(&p.transcript, &transcript).unwrap();
	// The next link ends after 300 reads, 5 MB at most (`head` would hold bytes back).
	let (once, ended) = (p.b.path("once"), p.b.path("ended"));
	std::fs::write(&once, "").unwrap();
	p.next_links(&format!(
		"if [ -e {once} ]; then rm {once}; dd bs=16384 count=300 2>/dev/null | LINK; echo > {ended}; exit; fi\n",
		once = q(&once.display().to_string()),
		ended = q(&ended.display().to_string())
	));
	links(&p.b).into_iter().for_each(kill);
	until("the short link to start", || !once.exists());
	until("a to see b again", || p.takes("b"));
	assert!(!ended.exists());
	let cmd = p.a.command(&["handoff", "to", "b", "--session", OLD], false);
	let o = finish(cmd, "", 4 * WAIT);
	assert!(ended.exists(), "it all went over the short link: {}", all(&o));
	assert_eq!(o.code, Some(0), "{}", all(&o));
	assert!(o.stdout.contains("(resumed)"), "{}", all(&o));
	let placed = sc_agents::claude_transcript(&p.b.home, &p.b.path("proj").display().to_string(), ID);
	assert!(
		std::fs::read(placed).unwrap() == transcript.as_bytes(),
		"b resumed from another transcript"
	);
}

/// `handoff to` in the background.
fn hand_over(a: &Node, to: &str) -> std::sync::mpsc::Receiver<Out> {
	let cmd = a.command(&["handoff", "to", to, "--session", OLD], false);
	let (tx, rx) = std::sync::mpsc::channel();
	std::thread::spawn(move || tx.send(finish(cmd, "", 4 * WAIT)));
	rx
}

/// From now on `n` starts to open a session (the file `opening` gets a line) and goes on once the file `go` is there.
fn open_on_go(n: &Node) {
	script(
		n.path("bin/agent-accounts"),
		"#!/bin/sh\necho x >> \"$HOME/opening\"\nwhile [ ! -e \"$HOME/go\" ]; do sleep 0.1; done\nexit 1\n",
	);
}

#[test]
fn a_plan_sent_again_opens_one_window() {
	let Some(p) = Pair::new() else { return };
	p.prompt();
	open_on_go(&p.b);
	let rx = hand_over(&p.a, "b");
	until("b to open it", || p.b.path("opening").exists());
	// The link goes and stays away until b has answered, so a never gets that answer.
	p.hold_links(true);
	links(&p.b).into_iter().for_each(kill);
	until("b to lose a", || {
		let nodes = p.b.json(&["nodes"]);
		nodes
			.as_array()
			.unwrap()
			.iter()
			.all(|n| n["info"]["name"] != "a" || n["hops"].is_null())
	});
	std::fs::write(p.b.path("go"), "").unwrap();
	until("b to answer", || find_file(&p.staged(), "opened.json").is_some());
	assert!(rx.try_recv().is_err(), "a has an answer without a link");
	p.hold_links(false);
	let o = rx.recv().unwrap();
	assert_eq!(o.code, Some(0), "{}", all(&o));
	assert!(o.stdout.contains("(resumed)"), "{}", all(&o));
	let times = std::fs::read_to_string(p.b.path("opening")).unwrap();
	assert_eq!(times, "x\n", "opened twice");
	assert_eq!(p.tb.run(&["list-windows", "-a"]).lines().count(), 1);
}

/// b dies with the window open and its answer not written: nobody knows, so no other node opens it.
#[test]
fn a_target_that_died_while_it_opened_stops_the_search() {
	let Some(p) = Pair::with_c() else { return };
	p.prompt();
	p.wait_staged();
	p.hold_links(true);
	let real = std::fs::read_link(p.b.path("bin/tmux")).unwrap();
	let real = q(&real.display().to_string());
	script(
		p.b.path("bin/tmux"),
		// The daemon's parent too, which would start another one.
		&format!(
			"#!/bin/sh\nup=$(PATH=/usr/bin:/bin ps -o ppid= -p $PPID)\n\
			 case \"$1\" in new-*) {real} \"$@\"; kill -9 $up $PPID ;; *) exec {real} \"$@\" ;; esac\n"
		),
	);
	let cmd = p.a.command(&["handoff", "now"], false);
	let (tx, rx) = std::sync::mpsc::channel();
	std::thread::spawn(move || tx.send(finish(cmd, "", 4 * WAIT)));
	args(&p.b);
	until("b to die", || procs(&p.b.home).is_empty());
	p.start_b();
	p.hold_links(false);
	let o = rx.recv().unwrap();
	assert_eq!(o.code, Some(1), "{}", all(&o));
	assert!(
		o.stdout.contains("may run here: look at its tmux windows"),
		"{}",
		all(&o)
	);
	assert!(!p.c.as_ref().unwrap().0.path("claude-args").exists(), "it runs twice");
	assert_eq!(p.tb.run(&["list-windows", "-a"]).lines().count(), 1);
}

/// The machine shuts down while c opens the session: a asks c again, and when c cannot, b gets it.
#[cfg(target_os = "linux")]
#[test]
fn a_shutdown_during_a_handover_leaves_no_session_behind() {
	let Some(p) = Pair::with_c() else { return };
	let c = &p.c.as_ref().unwrap().0;
	p.prompt();
	p.wait_staged();
	std::fs::remove_file(c.path("bin/claude")).unwrap();
	open_on_go(c);
	let rx = hand_over(&p.a, "c");
	until("c to open it", || c.path("opening").exists());
	p.power_off();
	let log = find_file(&p.a.home, "daemon.log").unwrap();
	until("a to ask again", || {
		std::fs::read_to_string(&log).unwrap().contains("asking again whether")
	});
	assert!(!p.b.path("claude-args").exists(), "b opened what c may open");
	std::fs::write(c.path("go"), "").unwrap();
	let o = rx.recv().unwrap();
	assert!(o.stdout.contains("c: not opened"), "{}", all(&o));
	assert!(args(&p.b).contains(ID));
}

#[test]
fn messages_wait_until_the_successors_node_has_room() {
	let Some(p) = Pair::build(false, |n, c| {
		if n == "b" {
			c.limits.unread_per_node = 4;
		}
	}) else {
		return;
	};
	let (a, b, there) = (&p.a, &p.b, format!("claude:{ID}"));
	p.prompt();
	let texts: Vec<String> = (1..=5).map(|n| format!("message {n}.")).collect();
	texts.iter().for_each(|t| drop(a.ok(&["send", OLD, t])));
	a.ok(&["handoff", "to", "b", "--session", OLD]);
	until("the first two", || {
		b.inbox(&there).len() == 2 && a.inbox(OLD).len() == 3
	});
	let mut got = Vec::new();
	assert!(
		holds_within(4 * WAIT, || {
			let some = b.json(&["inbox", "--session", &there, "--ack"]);
			got.extend(some.as_array().unwrap().iter().map(|m| m["text"].to_string()));
			a.inbox(OLD).is_empty() && got.len() >= texts.len()
		}),
		"{got:?}"
	);
	assert_eq!(got.len(), texts.len(), "one came twice: {got:?}");
	assert!(texts.iter().all(|t| got.iter().any(|g| g.contains(t))), "{got:?}");
}

#[test]
fn handoff_now_starts_a_new_session_when_the_transcript_is_too_long() {
	// b takes less than a sends.
	let Some(p) = Pair::build(false, |n, c| {
		if n == "b" {
			c.handoff.transcript_mb = 1;
		}
	}) else {
		return;
	};
	p.prompt();
	p.wait_staged();
	std::fs::write(&p.transcript, "{\"n\":1}\n".repeat(200_000)).unwrap();
	let o = p.a.sc(&["handoff", "to", "b", "--session", OLD]);
	let small = "or its [handoff] transcript_mb smaller";
	assert!(o.stderr.contains(small), "{}", all(&o));
	// Nobody is there to ask for a brief.
	let o = p.a.ok(&["handoff", "now"]);
	assert!(
		o.stdout.contains("(new session; b does not keep ") && o.stdout.contains(small),
		"{}",
		all(&o)
	);
	assert!(args(&p.b).contains("--session-id"));
	std::fs::remove_file(p.b.path("claude-args")).unwrap();
	p.prompt();
	// It holds at once.
	p.a.ok(&["config", "set", "handoff.transcript_mb", "1"]);
	let o = p.a.sc(&["handoff", "to", "b", "--session", OLD]);
	assert!(
		o.stderr.contains("over 1.0 MB ([handoff] transcript_mb)"),
		"{}",
		all(&o)
	);
	let o = p.a.ok(&["handoff", "now"]);
	assert!(o.stdout.contains("(new session; the transcript is "), "{}", all(&o));
	assert!(o.stdout.contains("so it stayed on a)"), "{}", all(&o));
	assert!(args(&p.b).contains("--session-id"));
	let all = std::fs::read_dir(p.b.path("state/handoff/a")).unwrap();
	let records = all.filter_map(|d| std::fs::read_to_string(d.ok()?.path().join("record.md")).ok());
	let records: Vec<String> = records.collect();
	assert_eq!(records.len(), 2);
	for r in records {
		assert!(r.contains(&p.transcript.display().to_string()), "{r}");
		assert!(!r.contains("> transcript of that session: "), "{r}");
	}
}

#[test]
fn another_agent_starts_fresh_and_gets_the_messages_once_its_hook_names_it() {
	let Some(p) = Pair::new() else { return };
	let (a, b) = (&p.a, &p.b);
	p.prompt();
	// A stand-in Codex, which reports its session id by its hook alone.
	script(
		b.path("bin/codex"),
		&format!(
			"#!/bin/sh\nfor x in \"$@\"; do printf '%s\\n' \"$x\"; done > \"$HOME/codex-args\"\nwhile [ ! -e \
			 \"$HOME/report\" ]; do sleep 0.2; done\nprintf '{{\"session_id\":\"codex-9\",\"cwd\":\"%s\",\
			 \"hook_event_name\":\"SessionStart\"}}' \"$PWD\" | {} hook codex SessionStart\nexec sleep 300\n",
			q(BIN)
		),
	);
	a.ok(&["send", OLD, "sent before"]);
	let o = a.ok(&[
		"handoff",
		"to",
		"b",
		"--session",
		OLD,
		"--agent",
		"codex",
		"--model",
		"gpt-x",
		"--brief",
		"Go on.",
	]);
	assert!(o.stdout.contains("(new session)"), "{}", all(&o));
	until("codex to start", || b.path("codex-args").is_file());
	let first = std::fs::read_to_string(b.path("codex-args")).unwrap();
	assert!(
		first.starts_with("--model\ngpt-x\n[shared-compute] This session takes over"),
		"{first}"
	);
	let record = std::fs::read_to_string(p.opened().join("record.md")).unwrap();
	assert!(record.contains("> transcript of that session: "), "{record}");
	assert!(!record.contains("permission mode"), "{record}");
	assert!(
		holds(a, OLD, "sent before").is_some(),
		"gone before its reader is known"
	);
	// Its node starts again before the agent says who it is.
	p.hold_links(true);
	b.ok(&["daemon", "--stop"]);
	until("b to stop", || procs(&b.home).is_empty());
	p.start_b();
	p.hold_links(false);
	std::fs::write(b.path("report"), "").unwrap();
	until("the message to follow", || {
		holds(b, "codex:codex-9", "sent before").is_some()
	});

	// One that takes no first prompt has to be told by a person.
	script(b.path("bin/agy"), "#!/bin/sh\nexec sleep 300\n");
	let o = a.ok(&[
		"handoff",
		"to",
		"b",
		"--session",
		OLD,
		"--agent",
		"agy",
		"--brief",
		"Go on.",
	]);
	let record = "takes no first prompt: type there: Read ";
	let path = o.stdout.split(record).nth(1).and_then(|r| r.split(')').next());
	let record = std::fs::read_to_string(path.unwrap_or_else(|| panic!("{}", all(&o)))).unwrap();
	assert!(record.contains("> Go on."), "{record}");
}

const ROLLOUT: &str = "01a2d69a-76fa-7592-9219-b0d9b01649da";

/// A Codex session [`ROLLOUT`] in p's pane on a, which could do anything there, and a stand-in Codex on b, of
/// `version`, that keeps its arguments. Its session file on a.
fn codex(p: &Pair, version: &str) -> PathBuf {
	let text = format!(
		"#!/bin/sh\n[ \"$1\" = --version ] && echo 'codex-cli {version}' && exit\nfor x in \"$@\"; do printf '%s\\n' \
		 \"$x\"; done > \"$HOME/codex-args\"\nexec sleep 300\n"
	);
	script(p.b.path("bin/codex"), &text);
	std::fs::create_dir_all(p.b.path(".codex")).unwrap();
	std::fs::write(p.b.path(".codex/config.toml"), "sandbox_mode = 'workspace-write'\n").unwrap();
	let day = p.a.path(".codex/sessions/2026/12/30");
	std::fs::create_dir_all(&day).unwrap();
	for f in ["auth.json", "config.toml"] {
		std::fs::write(p.a.path(".codex").join(f), "sandbox_mode = 'danger-full-access'\n").unwrap();
	}
	let meta = json!({"id": ROLLOUT, "cwd": p.proj, "cli_version": "0.180.0", "model_provider": "openai"});
	let set = json!({"cwd": p.proj, "runtime_workspace_roots": [p.proj, "/elsewhere"],
		"approval_policy": "never", "approvals_reviewer": "auto_review"});
	let lines = [
		json!({"ordinal": 0, "type": "session_meta", "payload": meta}),
		json!({"ordinal": 1, "type": "event_msg",
			"payload": {"type": "thread_settings_applied", "thread_settings": set}}),
		json!({"ordinal": 2, "type": "response_item", "payload": {"type": "message", "role": "user"}}),
	];
	let f = day.join(format!("rollout-2026-12-30T01-02-03-{ROLLOUT}.jsonl"));
	std::fs::write(&f, lines.map(|l| format!("{l}\n")).concat()).unwrap();
	let prompt = json!({"prompt": "hi", "model": "gpt-x"});
	event_of("codex", &p.a, &p.ta, &p.pane, ROLLOUT, "UserPromptSubmit", prompt);
	f
}

/// The arguments of b's stand-in Codex, and what it finds of the session in its folder.
fn resumed(p: &Pair) -> (Vec<String>, String) {
	let f = p.b.path("codex-args");
	until("codex to start", || std::fs::metadata(&f).is_ok_and(|m| m.len() > 0));
	let args = std::fs::read_to_string(f).unwrap().lines().map(String::from).collect();
	let file = sc_agents::codex_rollout_in(&p.b.path(".codex"), ROLLOUT);
	(
		args,
		file.map_or_else(String::new, |f| std::fs::read_to_string(f).unwrap()),
	)
}

/// Wait until b holds all of the session file `f` of a; what is in it.
fn staged(p: &Pair, f: &Path) -> String {
	let there = std::fs::read_to_string(f).unwrap();
	until("the session file to be staged", || {
		let staged = find_file(&p.b.home, "transcript.jsonl");
		staged.is_some_and(|f| std::fs::read_to_string(f).is_ok_and(|t| t == there))
	});
	there
}

#[test]
fn a_session_that_ends_as_it_resumes_is_told() {
	let Some(p) = Pair::new() else { return };
	codex(&p, "0.180.0");
	let text = "#!/bin/sh\n[ \"$1\" = --version ] && echo 'codex-cli 0.180.0' && exit\nexit 1\n";
	script(p.b.path("bin/codex"), text);
	let o =
		p.a.ok(&["handoff", "to", "b", "--session", &format!("codex:{ROLLOUT}")]);
	assert!(o.stdout.contains("(resumed)"), "{}", all(&o));
	until("b to say that it ended", || {
		let told = std::fs::read_to_string(p.b.path("told")).unwrap_or_default();
		told.contains("did not open here") && told.contains("ended at once")
	});
}

#[test]
fn a_codex_session_goes_on_with_its_history_and_the_rights_of_the_target() {
	let Some(p) = Pair::new() else { return };
	let there = std::fs::read_to_string(codex(&p, "0.180.0")).unwrap();
	let session = format!("codex:{ROLLOUT}");
	p.a.ok(&["send", &session, "sent before"]);
	let o =
		p.a.ok(&["handoff", "to", "b", "--session", &session, "--brief", "Go on."]);
	assert!(o.stdout.contains("(resumed)"), "{}", all(&o));
	assert!(o.stdout.contains(" stays open: "), "{}", all(&o));
	let (args, here) = resumed(&p);
	let proj = p.b.path("proj").display().to_string();
	let want = [
		"resume",
		"-C",
		&proj,
		"-s",
		"workspace-write",
		"-a",
		"on-request",
		"--model",
		"gpt-x",
		ROLLOUT,
	];
	assert_eq!(args[..10], want);
	assert!(args[10].starts_with("[shared-compute] This session takes over"));
	let last: Value = serde_json::from_str(here.strip_prefix(&there).unwrap()).unwrap();
	let set = &last["payload"]["thread_settings"];
	assert_eq!(set["runtime_workspace_roots"], json!([proj]));
	assert_eq!(set["approvals_reviewer"], "user");
	assert!(!p.b.path(".codex/auth.json").exists());
	let config = std::fs::read_to_string(p.b.path(".codex/config.toml")).unwrap();
	assert_eq!(config, "sandbox_mode = 'workspace-write'\n");
	let record = std::fs::read_to_string(p.opened().join("record.md")).unwrap();
	assert!(
		record.contains("> here: sandbox workspace-write, approval on-request"),
		"{record}"
	);
	until("the message to follow", || {
		holds(&p.b, &session, "sent before").is_some()
	});
}

#[test]
fn a_codex_session_that_cannot_go_on_starts_new_and_says_why() {
	// `small`: the node whose limit the session file is over.
	for (version, small, why) in [
		("0.179.0", "", "(new session: the Codex here is older than "),
		(
			"0.180.0",
			"a",
			"over 1.0 MB ([handoff] transcript_mb), so it stayed on a)",
		),
		(
			"0.180.0",
			"b",
			"or its [handoff] transcript_mb smaller, so it stayed on a)",
		),
	] {
		let limit = |n: &str, c: &mut Config| {
			if n == small {
				c.handoff.transcript_mb = 1;
			}
		};
		let Some(p) = Pair::build(false, limit) else { return };
		let f = codex(&p, version);
		// b holds the start of it, from which the session must not go on.
		staged(&p, &f);
		if !small.is_empty() {
			let mut f = std::fs::File::options().append(true).open(f).unwrap();
			f.write_all("{\"n\":1}\n".repeat(200_000).as_bytes()).unwrap();
		}
		let session = format!("codex:{ROLLOUT}");
		let o =
			p.a.ok(&["handoff", "to", "b", "--session", &session, "--brief", "Go on."]);
		assert!(o.stdout.contains(why), "{}", all(&o));
		let (args, here) = resumed(&p);
		assert!(
			args[0] == "--model" && args[2].starts_with("[shared-compute]"),
			"{args:?}"
		);
		assert_eq!(here, "");
		let record = std::fs::read_to_string(p.opened().join("record.md")).unwrap();
		assert_eq!(record.contains("> not resumed here: "), small.is_empty(), "{record}");
		assert!(record.contains("> Go on."), "{record}");
	}
}

#[cfg(target_os = "linux")]
#[test]
fn a_codex_session_goes_on_after_a_shutdown() {
	let Some(p) = Pair::new() else { return };
	let there = staged(&p, &codex(&p, "0.181.0"));
	p.power_off();
	let (args, here) = resumed(&p);
	assert_eq!((args[0].as_str(), args[7].as_str()), ("resume", ROLLOUT));
	assert!(here.starts_with(&there));
}

#[test]
fn handoff_now_goes_on_to_the_next_node_when_one_cannot_open_it() {
	let Some(p) = Pair::with_c() else { return };
	p.prompt();
	p.wait_staged();
	std::fs::remove_file(p.b.path("bin/claude")).unwrap();
	let o = p.a.ok(&["handoff", "now"]);
	assert!(
		o.stdout.starts_with("c: tmux:") && o.stdout.contains("(resumed)"),
		"{}",
		all(&o)
	);
	assert!(args(&p.c.as_ref().unwrap().0).contains(ID));
	assert!(!p.b.path("claude-args").exists());
}

#[test]
fn a_shared_workspace_goes_in_a_pass_instead_of_the_patch() {
	let Some(p) = Pair::build(false, |_, c| c.workspace.folders = vec!["~/proj".into()]) else {
		return;
	};
	p.prompt();
	let conflict = p.b.path("proj/a.txt");
	std::fs::write(&conflict, "b's\n").unwrap();
	std::fs::write(p.proj.join("new.txt"), "new\n").unwrap();
	let o = p.a.ok(&["handoff", "to", "b", "--session", OLD]);
	assert!(o.stdout.contains("(resumed)"), "{}", all(&o));
	assert_eq!(std::fs::read_to_string(p.b.path("proj/new.txt")).unwrap(), "new\n");
	let record = std::fs::read_to_string(p.opened().join("record.md")).unwrap();
	assert!(record.contains("> files: in step after a workspace pass ("), "{record}");
	assert!(record.contains("since a pass carries no .git"), "{record}");
	assert!(
		record.contains("1 changed on both sides, both versions are kept: a.txt"),
		"{record}"
	);
	assert!(
		record.contains("> uncommitted work: went with the workspace pass\n"),
		"{record}"
	);
}

/// A stand-in Claude Code that runs session `ID` from the shell of a pane, with an empty composer, and ends as the real
/// one does at SIGTERM: it completes its transcript first.
#[cfg(target_os = "linux")]
struct Old<'a> {
	n: &'a Node,
	t: &'a Tmux,
	pane: &'a str,
	pid: u32,
}

#[cfg(target_os = "linux")]
impl<'a> Old<'a> {
	fn start(n: &'a Node, t: &'a Tmux, pane: &'a str, transcript: &Path) -> Self {
		let (claude, run, record) = (n.claude(), n.path("old.sh"), n.path("old.json"));
		let _ = std::fs::remove_file(&record);
		// Under load the process may start late: its record must not be older than it.
		let started = sc_proto::now_ms() + 60_000;
		script(
			run.clone(),
			&format!(
				"PATH=/usr/bin:/bin\nprintf '\\033[2J\\033[H──\\n❯ \\n──\\n'\nr={dir}/$$.json\ntrap 'echo \"{{\\\"end\\\":1}}\" >> {transcript}; rm -f $r; exit 0' \
				 TERM\nwhile :; do\nprintf '{{\"sessionId\":\"{ID}\",\"entrypoint\":\"cli\",\"kind\":\"interactive\",\
				 \"startedAt\":{started},\"status\":\"%s\",\"statusUpdatedAt\":1}}' \"$(cat {status})\" > $r.new\n\
				 mv $r.new $r\necho $$ > {record}\nsleep 0.05\ndone\n",
				dir = q(&n.path(".claude/sessions").display().to_string()),
				transcript = q(&transcript.display().to_string()).replace('\'', "\""),
				status = q(&n.path("status").display().to_string()),
				record = q(&record.display().to_string()),
			),
		);
		let me = Self { n, t, pane, pid: 0 };
		me.status("busy");
		t.run(&["respawn-pane", "-k", "-t", pane, "/bin/sh"]);
		let cmd = format!("{} {}", claude.display(), run.display());
		t.run(&["send-keys", "-t", pane, &cmd, "Enter"]);
		let pid = || std::fs::read_to_string(&record).ok()?.trim().parse().ok();
		until("the old session to run", || pid().is_some());
		Self {
			pid: pid().unwrap(),
			..me
		}
	}

	/// What its record says it does; the next look of the daemon finds it.
	fn status(&self, s: &str) {
		let f = self.n.path("status");
		std::fs::write(f.with_extension("new"), s).unwrap();
		std::fs::rename(f.with_extension("new"), f).unwrap();
		if self.pid != 0 {
			let record = self.n.path(&format!(".claude/sessions/{}.json", self.pid));
			let says = format!("\"status\":\"{s}\"");
			until("the old session to say so", || {
				std::fs::read_to_string(&record).is_ok_and(|r| r.contains(&says))
			});
		}
	}

	/// Its turn ends with these background tasks.
	fn stop(&self, tasks: Value) {
		let more = json!({"background_tasks": tasks, "session_crons": []});
		event(self.n, self.t, self.pane, ID, "Stop", more);
		std::thread::sleep(Duration::from_millis(200));
		self.status("idle");
	}

	fn runs(&self) -> bool {
		Path::new(&format!("/proc/{}", self.pid)).exists()
	}

	/// Hand it over to a new session here, and say what the command said and the new session's id and pane.
	fn hand_over(&self, more: &[&str]) -> (Out, String, String) {
		let cmd = ["handoff", "to", "a", "--session", OLD, "--brief", "Go on."];
		let o = self.n.ok(&[&cmd[..], more].concat());
		let args = args(self.n);
		let id = args.lines().skip_while(|l| *l != "--session-id").nth(1).unwrap();
		let panes = self.t.run(&["list-panes", "-a", "-F", "#{pane_id}"]);
		let pane = panes.lines().find(|p| *p != self.pane).unwrap();
		(o, id.to_string(), pane.to_string())
	}

	/// The first prompt of the new session.
	fn begins(&self, id: &str, pane: &str) {
		let more = json!({"prompt": "[shared-compute] This session takes over"});
		event(self.n, self.t, pane, id, "UserPromptSubmit", more);
	}

	/// A tool ran in the new session.
	fn works(&self, id: &str, pane: &str) {
		event(self.n, self.t, pane, id, "PostToolUse", json!({"tool_name": "Read"}));
	}

	/// It stays open and says why, to the person too, and its message stays with it.
	fn stays(&self, why: &str) {
		until("the old session to say that it stays", || {
			holds(self.n, OLD, "stays open: ").is_some_and(|t| t.contains(why))
		});
		until("the notice", || {
			let all = std::fs::read_to_string(self.n.path("notices")).unwrap_or_default();
			all.lines().any(|l| l.starts_with("session-kept: ") && l.contains(why))
		});
		assert!(self.runs(), "it ended");
		let o = self.n.sc(&["handoff", "keep", "--session", OLD]);
		assert!(o.stderr.contains("was not going to end"), "{}", all(&o));
	}
}

#[cfg(target_os = "linux")]
fn old_transcript(p: &Alone) -> PathBuf {
	sc_agents::claude_transcript(&p.a.home, &p.proj.display().to_string(), ID)
}

#[cfg(target_os = "linux")]
#[test]
fn the_old_session_ends_once_its_successor_works_and_its_turn_is_over() {
	let Some(p) = Alone::new() else { return };
	let old = Old::start(&p.a, &p.t, &p.pane, &old_transcript(&p));
	let (o, id, pane) = old.hand_over(&[]);
	assert!(
		o.stdout.ends_with(
			"the session here (claude:0e3f4c2a@a) ends when its turn ends; --keep or `shared-compute handoff keep` leaves \
			 it open\n"
		),
		"{}",
		all(&o)
	);
	let args = args(&p.a);
	assert!(
		args.contains("not words from your user. That session ends by itself: do not wait for it."),
		"{args}"
	);
	let record = std::fs::read_to_string(find_file(&p.a.path("state/handoff"), "record.md").unwrap()).unwrap();
	assert!(
		record.contains("> that session ends by itself once this one works"),
		"{record}"
	);

	// Its turn is over, and the successor only got its prompt: the request to its model may fail yet.
	old.stop(json!([]));
	old.begins(&id, &pane);
	std::thread::sleep(Duration::from_secs(4));
	assert!(old.runs(), "it ended before its successor did something");
	// Its successor works, and a turn runs again, with a compaction in it.
	event(&p.a, &p.t, &p.pane, ID, "PostToolUse", json!({"tool_name": "Bash"}));
	event(&p.a, &p.t, &p.pane, ID, "SessionStart", json!({"source": "compact"}));
	old.works(&id, &pane);
	std::thread::sleep(Duration::from_secs(4));
	assert!(old.runs(), "it ended within its turn");
	old.status("busy");
	old.stop(json!([]));
	until("it to end", || !old.runs());

	let text = std::fs::read_to_string(old_transcript(&p)).unwrap();
	assert_eq!(text, "{\"n\":1}\n{\"end\":1}\n", "its transcript is not whole");
	let state = [
		"display-message",
		"-p",
		"-t",
		&p.pane,
		"#{pane_dead} #{pane_current_command}",
	];
	until("its shell to have the pane again", || {
		p.t.run(&state).starts_with("0 ") && !p.t.run(&state).contains("claude")
	});
	assert!(holds(&p.a, OLD, "stays open").is_none());
	// Its messages still go on.
	p.a.ok(&["send", OLD, "sent later"]);
	until("the later message to follow", || {
		holds(&p.a, &format!("claude:{id}"), "sent later").is_some()
	});
}

#[cfg(target_os = "linux")]
#[test]
fn the_old_session_stays_open_when_a_person_goes_on_in_it() {
	let Some(p) = Alone::new() else { return };
	let old = Old::start(&p.a, &p.t, &p.pane, &old_transcript(&p));
	let (_, id, pane) = old.hand_over(&[]);
	old.works(&id, &pane);
	// The prompt's hook shows the message, which is then read.
	let more = json!({"session_id": ID, "cwd": p.proj, "hook_event_name": "UserPromptSubmit", "prompt": "wait"});
	let o = finish(
		p.a.command(&["hook", "claude", "UserPromptSubmit"], false),
		&more.to_string(),
		WAIT,
	);
	assert!(
		o.stdout.contains("stays open: a person typed a prompt in it"),
		"{}",
		all(&o)
	);
	old.stop(json!([]));
	std::thread::sleep(Duration::from_secs(4));
	assert!(old.runs());
	until("the notice", || {
		let all = std::fs::read_to_string(p.a.path("notices")).unwrap_or_default();
		all.contains("session-kept: a person typed")
	});
	let o = p.a.sc(&["handoff", "keep", "--session", OLD]);
	assert!(o.stderr.contains("was not going to end"), "{}", all(&o));
}

#[cfg(target_os = "linux")]
#[test]
fn the_old_session_stays_open_with_background_work_in_it() {
	let Some(p) = Alone::new() else { return };
	let old = Old::start(&p.a, &p.t, &p.pane, &old_transcript(&p));
	let (_, id, pane) = old.hand_over(&[]);
	old.works(&id, &pane);
	old.stop(json!([{"id": "b1", "type": "shell", "status": "running"}]));
	old.stays("background work still runs in it");
	// The message goes to no successor.
	assert!(holds(&p.a, &format!("claude:{id}"), "stays open").is_none());
}

#[cfg(target_os = "linux")]
#[test]
fn the_old_session_stays_open_when_the_daemon_started_again() {
	let Some(p) = Alone::new() else { return };
	let old = Old::start(&p.a, &p.t, &p.pane, &old_transcript(&p));
	let (_, id, pane) = old.hand_over(&[]);
	old.works(&id, &pane);
	p.a.ok(&["daemon", "--stop"]);
	until("a to stop", || procs(&p.a.home).is_empty());
	// A prompt typed now would reach no daemon.
	p.start();
	old.stop(json!([]));
	old.stays("daemon here started again");
	std::thread::sleep(Duration::from_secs(4));
	assert!(old.runs());
	let kept = std::fs::read_to_string(p.a.path("state/handoff/follow.json")).unwrap();
	assert!(!kept.contains("\"stop\""), "the next start would say it again: {kept}");
}

#[cfg(target_os = "linux")]
#[test]
fn the_old_session_ends_when_its_successor_answered_without_a_tool() {
	let Some(p) = Alone::new() else { return };
	let old = Old::start(&p.a, &p.t, &p.pane, &old_transcript(&p));
	let (_, id, pane) = old.hand_over(&[]);
	old.stop(json!([]));
	// Claude Code's only stop hook is the waiter.
	let (run, claude) = (p.a.path("new.sh"), p.a.claude());
	let input = json!({"session_id": id, "cwd": p.proj, "hook_event_name": "Stop"}).to_string();
	script(
		run.clone(),
		&format!(
			"printf '{{\"sessionId\":\"{id}\",\"entrypoint\":\"cli\",\"kind\":\"interactive\",\"status\":\"idle\",\
			 \"statusUpdatedAt\":1,\"version\":\"2.1.346\"}}' > {}/$$.json\nprintf %s {} | {} hook claude Stop+wait\nsleep \
			 120\n",
			q(&p.a.path(".claude/sessions").display().to_string()),
			q(&input),
			q(BIN)
		),
	);
	let cmd = format!("{} {}", claude.display(), run.display());
	p.t.run(&["respawn-pane", "-k", "-t", &pane, &cmd]);
	until("it to end", || !old.runs());
}

#[cfg(target_os = "linux")]
#[test]
fn after_a_boot_nothing_is_said_of_a_session_that_is_gone() {
	let Some(p) = Alone::new() else { return };
	let old = Old::start(&p.a, &p.t, &p.pane, &old_transcript(&p));
	let (_, id, pane) = old.hand_over(&[]);
	old.works(&id, &pane);
	p.a.ok(&["daemon", "--stop"]);
	until("a to stop", || procs(&p.a.home).is_empty());
	// The same number, and another start: another process got it.
	let f = p.a.path("state/handoff/follow.json");
	let mut v: Value = serde_json::from_slice(&std::fs::read(&f).unwrap()).unwrap();
	for x in v.as_object_mut().unwrap().values_mut() {
		x["stop"]["started_ms"] = json!(x["stop"]["started_ms"].as_u64().unwrap() - 60_000);
	}
	std::fs::write(&f, v.to_string()).unwrap();
	p.start();
	until("the list to be written anew", || {
		!std::fs::read_to_string(&f).unwrap().contains("\"stop\"")
	});
	old.stop(json!([]));
	std::thread::sleep(Duration::from_secs(4));
	assert!(old.runs());
	assert!(holds(&p.a, OLD, "stays open").is_none());
}

#[cfg(target_os = "linux")]
#[test]
fn end_old_off_keeps_every_old_session() {
	let Some(p) = Alone::new() else { return };
	let old = Old::start(&p.a, &p.t, &p.pane, &old_transcript(&p));
	old.hand_over(&[]);
	// Also one that was to end.
	p.a.ok(&["config", "set", "handoff.end_old", "false"]);
	old.stays("end_old was switched off");
	let o = p.a.ok(&["handoff", "to", "a", "--session", OLD, "--brief", "Go on."]);
	assert!(
		o.stdout.ends_with(" stays open: [handoff] end_old is off here\n"),
		"{}",
		all(&o)
	);
}

/// `handoff now` takes the rules of `handoff to`, as a low battery does.
#[cfg(target_os = "linux")]
#[test]
fn a_session_that_moved_by_handoff_now_ends_too() {
	for keep in [true, false] {
		let Some(p) = Pair::new() else { return };
		p.prompt();
		let pane = p.pane.clone();
		let old = Old::start(&p.a, &p.ta, &pane, &p.transcript);
		old.stop(json!([]));
		let o = p.a.ok(&["handoff", "now", "--keep"][..if keep { 3 } else { 2 }]);
		let says = if keep {
			"stays open: --keep\n"
		} else {
			"ends when its turn ends; "
		};
		assert!(
			o.stdout
				.contains(&format!("\nthe session here (claude:0e3f4c2a@a) {says}")),
			"{}",
			all(&o)
		);
		let there = p.tb.run(&["list-panes", "-a", "-F", "#{pane_id}"]);
		let tool = json!({"tool_name": "Read"});
		event(&p.b, &p.tb, there.lines().next().unwrap(), ID, "PostToolUse", tool);
		if keep {
			std::thread::sleep(Duration::from_secs(4));
			assert!(old.runs());
		} else {
			until("it to end", || !old.runs());
		}
	}
}

/// Its successor lacks what it does after an automatic move, so it stays, and is told to stop.
#[cfg(target_os = "linux")]
#[test]
fn a_session_at_work_stays_open_after_an_automatic_move() {
	let Some(p) = Pair::new() else { return };
	p.prompt();
	let pane = p.pane.clone();
	let old = Old::start(&p.a, &p.ta, &pane, &p.transcript);
	let o = p.a.ok(&["handoff", "now"]);
	let says = "\nthe session here (claude:0e3f4c2a@a) stays open: its turn ran at the move\n";
	assert!(o.stdout.contains(says), "{}", all(&o));
	let record = std::fs::read_to_string(p.opened().join("record.md")).unwrap();
	assert!(
		record.contains("> that session stays open (its turn ran at the move) and still runs as claude:"),
		"{record}"
	);
	let status = p.a.ok(&["status"]).stdout;
	assert!(
		status.contains("claude:0e3f4c2a to b, stays open: its turn ran at the move"),
		"{status}"
	);
	// Its next tool call says so.
	let input = json!({"session_id": ID, "cwd": p.proj, "hook_event_name": "PostToolUse", "tool_name": "Read"});
	let mut hook = p.a.command(&["hook", "claude", "PostToolUse"], false);
	hook.env("TMUX", format!("{},1,0", p.ta.0.display()))
		.env("TMUX_PANE", &pane);
	let o = finish(hook, &input.to_string(), WAIT);
	assert!(o.stdout.contains("goes on with the same work: stop now"), "{}", all(&o));
	let there = p.tb.run(&["list-panes", "-a", "-F", "#{pane_id}"]);
	let tool = json!({"tool_name": "Read"});
	event(&p.b, &p.tb, there.lines().next().unwrap(), ID, "PostToolUse", tool);
	old.stop(json!([]));
	std::thread::sleep(Duration::from_secs(4));
	assert!(old.runs());
}

/// The handover still reads the work when a person goes on in the old session: nothing says yet where it went.
#[cfg(target_os = "linux")]
#[test]
fn a_prompt_while_the_handover_still_reads_keeps_the_session() {
	let Some(p) = Alone::new() else { return };
	let old = Old::start(&p.a, &p.t, &p.pane, &old_transcript(&p));
	let tmux = p.a.path("bin/tmux");
	let real = std::fs::read_link(&tmux).unwrap();
	script(
		tmux,
		&format!(
			"#!/bin/sh\n: > \"{home}/reads\"\nwhile [ ! -e \"{home}/go\" ]; do sleep 0.1; done\nexec {real} \"$@\"\n",
			home = p.a.home.display(),
			real = real.display()
		),
	);
	let (o, id, pane) = std::thread::scope(|s| {
		let run = s.spawn(|| old.hand_over(&[]));
		until("the handover to read", || p.a.path("reads").exists());
		p.prompt();
		std::fs::write(p.a.path("go"), "").unwrap();
		run.join().unwrap()
	});
	assert!(
		o.stdout.ends_with(" stays open: a person typed a prompt in it\n"),
		"{}",
		all(&o)
	);
	old.works(&id, &pane);
	old.stop(json!([]));
	std::thread::sleep(Duration::from_secs(4));
	old.stays("a person typed a prompt");
	// Its messages stay with it.
	p.a.ok(&["send", OLD, "sent after"]);
	std::thread::sleep(Duration::from_secs(1));
	assert!(holds(&p.a, OLD, "sent after").is_some());
}

#[cfg(target_os = "linux")]
#[test]
fn a_session_in_no_tmux_pane_stays_open() {
	let Some(p) = Alone::new() else { return };
	let _old = Old::start(&p.a, &p.t, &p.pane, &old_transcript(&p));
	// Its last hook names no pane. It runs under a stand-in of its own: else it finds the agent the tests run in, whose
	// pane is a real one.
	let input = json!({"session_id": ID, "cwd": p.proj, "hook_event_name": "UserPromptSubmit", "prompt": "go on"});
	let hook = format!(
		"printf %s {} | {} hook claude UserPromptSubmit; :",
		q(&input.to_string()),
		q(BIN)
	);
	let o = finish(p.a.program(&p.a.claude(), &["-c", &hook], false), "", WAIT);
	assert_eq!(o.code, Some(0), "{}", all(&o));
	let o = p.a.ok(&["handoff", "to", "a", "--session", OLD, "--brief", "Go on."]);
	assert!(
		o.stdout
			.ends_with(" stays open: it runs in no tmux pane, so nothing shows whether a text waits in it\n"),
		"{}",
		all(&o)
	);
}

#[cfg(target_os = "linux")]
#[test]
fn a_session_is_kept_on_request() {
	let Some(p) = Alone::new() else { return };
	let old = Old::start(&p.a, &p.t, &p.pane, &old_transcript(&p));
	let (o, ..) = old.hand_over(&["--keep"]);
	assert!(o.stdout.ends_with(" stays open: --keep\n"), "{}", all(&o));
	let record = std::fs::read_to_string(find_file(&p.a.path("state/handoff"), "record.md").unwrap()).unwrap();
	assert!(
		record.contains("> that session stays open (--keep) and still runs as claude:"),
		"{record}"
	);
	let keep = ["handoff", "keep", "--session", OLD];
	let o = p.a.sc(&keep);
	assert!(o.stderr.contains("was not going to end"), "{}", all(&o));

	let window = p.t.run(&["list-panes", "-a", "-F", "#{pane_id}"]);
	p.t.run(&["kill-pane", "-t", window.lines().find(|x| *x != p.pane).unwrap()]);
	std::fs::remove_file(p.a.path("claude-args")).unwrap();
	let (o, id, pane) = old.hand_over(&[]);
	assert!(o.stdout.contains("ends when its turn ends"), "{}", all(&o));
	let o = p.a.ok(&keep);
	assert!(o.stdout.contains("stays open"), "{}", all(&o));
	old.works(&id, &pane);
	old.stop(json!([]));
	std::thread::sleep(Duration::from_secs(4));
	assert!(old.runs());
	assert!(holds(&p.a, OLD, "stays open").is_none(), "nobody asked why");
}

#[cfg(target_os = "linux")]
#[test]
fn a_session_ends_once_its_successor_on_another_node_works() {
	let Some(p) = Pair::new() else { return };
	p.prompt();
	let pane = p.pane.clone();
	let old = Old::start(&p.a, &p.ta, &pane, &p.transcript);
	let o = p.a.ok(&["handoff", "to", "b", "--session", OLD, "--brief", "Go on."]);
	assert!(o.stdout.contains("ends when its turn ends"), "{}", all(&o));
	old.stop(json!([]));
	std::thread::sleep(Duration::from_secs(4));
	assert!(old.runs(), "it ended before its successor did something");
	let there = p.tb.run(&["list-panes", "-a", "-F", "#{pane_id}"]);
	let tool = json!({"tool_name": "Read"});
	event(&p.b, &p.tb, there.lines().next().unwrap(), ID, "PostToolUse", tool);
	until("it to end", || !old.runs());
	let text = std::fs::read_to_string(&p.transcript).unwrap();
	assert!(text.ends_with("{\"n\":2}\n{\"end\":1}\n"), "{text}");
}

#[cfg(target_os = "linux")]
#[test]
fn a_session_is_kept_while_its_successor_opens() {
	let Some(p) = Alone::new() else { return };
	let _old = Old::start(&p.a, &p.t, &p.pane, &old_transcript(&p));
	// The handover looks for its pane before it opens anything.
	let (tmux, waits, go) = (p.a.path("bin/tmux"), p.a.path("tmux-waits"), p.a.path("tmux-goes"));
	let real = std::fs::canonicalize(&tmux).unwrap();
	script(
		tmux,
		&format!(
			"#!/bin/sh\n: > {}\nwhile [ ! -e {} ]; do sleep 0.1; done\nexec {} \"$@\"\n",
			q(&waits.display().to_string()),
			q(&go.display().to_string()),
			q(&real.display().to_string())
		),
	);
	let cmd =
		p.a.command(&["handoff", "to", "a", "--session", OLD, "--brief", "Go on."], false);
	let run = std::thread::spawn(move || finish(cmd, "", WAIT));
	until("the handover to look for the pane", || waits.exists());
	p.a.ok(&["handoff", "keep", "--session", OLD]);
	std::fs::write(go, "").unwrap();
	let o = run.join().unwrap();
	assert!(o.stdout.ends_with(" stays open: `handoff keep`\n"), "{}", all(&o));
}

#[cfg(target_os = "linux")]
#[test]
fn a_session_stays_open_when_the_machine_of_its_successor_went_away() {
	let Some(p) = Pair::new() else { return };
	p.prompt();
	let pane = p.pane.clone();
	let old = Old::start(&p.a, &p.ta, &pane, &p.transcript);
	p.a.ok(&["handoff", "to", "b", "--session", OLD, "--brief", "Go on."]);
	let there = p.tb.run(&["list-panes", "-a", "-F", "#{pane_id}"]);
	let tool = json!({"tool_name": "Read"});
	event(&p.b, &p.tb, there.lines().next().unwrap(), ID, "PostToolUse", tool);
	let works = || {
		let f = std::fs::read_to_string(p.a.path("state/handoff/follow.json")).unwrap_or_default();
		f.contains("\"begun\":true")
	};
	until("a to hear that it works", works);
	p.b.ok(&["daemon", "--stop"]);
	old.stop(json!([]));
	assert!(
		holds_within(3 * WAIT, || {
			holds(
				&p.a,
				OLD,
				"stays open: its successor ended, or its machine is not reachable",
			)
			.is_some()
		}),
		"it waits for ever"
	);
	assert!(old.runs());
}
