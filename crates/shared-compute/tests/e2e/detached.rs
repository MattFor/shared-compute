//! Detached jobs and arrays (DESIGN.md, Jobs, Detached jobs) over the mesh of `e2e.rs`: d asks, a and b run.

use super::*;

/// d's folder for jobs, and one outside every node's synced files where jobs leave marks and wait for gates.
pub(super) fn folders(d: &Node) -> (PathBuf, PathBuf) {
	let (ws, marks) = (d.path("ws"), d.path("marks"));
	std::fs::create_dir(&ws).unwrap();
	std::fs::create_dir(&marks).unwrap();
	(ws, marks)
}

/// `run --detach ARGS` in `ws`: the id.
pub(super) fn detach(d: &Node, ws: &Path, args: &[&str]) -> String {
	let mut all = vec!["run", "--detach"];
	all.extend(args);
	let o = d.sc_in(ws, &all);
	assert_eq!(o.code, Some(0), "{}{}", o.stdout, o.stderr);
	let id = o.stdout.trim().to_string();
	assert!(id.len() == 32 && o.stderr.contains("jobs wait"), "{id}: {}", o.stderr);
	id
}

/// The line of `jobs` for `id`.
pub(super) fn listed(d: &Node, id: &str) -> Value {
	let all = d.json(&["jobs"]);
	let hit = all.as_array().unwrap().iter().find(|j| j["job"] == id);
	hit.cloned().unwrap_or_else(|| panic!("{id} is not in {all}"))
}

pub(super) fn wait(d: &Node, args: &[&str]) -> Out {
	let mut all = vec!["jobs", "wait", "--timeout", "90"];
	all.extend(args);
	finish(d.command(&all, false), "", 4 * WAIT)
}

/// Shell text that waits for the file `gate`.
pub(super) fn hold(gate: &Path) -> String {
	format!("while [ ! -e '{}' ]; do sleep 0.1; done", gate.display())
}

pub(super) fn lines(p: &Path) -> Vec<String> {
	std::fs::read_to_string(p)
		.unwrap_or_default()
		.lines()
		.map(String::from)
		.collect()
}

/// Until `who` sees `on` with `job_resume`: a job placed before that has no record.
pub(super) fn resumes(who: &Node, on: &[&str]) {
	until(&format!("{} to see {on:?} say job_resume", who.name), || {
		let v = who.json(&["nodes"]);
		on.iter().all(|on| {
			v.as_array()
				.unwrap()
				.iter()
				.any(|n| n["info"]["name"] == *on && n["online"] == true && n["info"]["job_resume"] == true)
		})
	});
}

/// The client ends at once; the output and the end are there for any other, over a stop and a kill of the daemon
/// that asked for the job, and the results and one message come back.
#[test]
fn a_detached_job_outlives_its_client_and_its_daemon() {
	let m = Mesh::new(|_, _| {});
	let d = m.node("d");
	let (ws, marks) = folders(d);
	for how in ["stop", "kill"] {
		resumes(d, &["b"]);
		let (gate, ran) = (marks.join(how), marks.join(format!("{how}.ran")));
		let script = format!(
			"echo ran >> '{}'; echo first; {}; echo last; echo done > {how}.txt; exit 5",
			ran.display(),
			hold(&gate)
		);
		let (session, out) = (format!("claude:{SID}-{how}"), format!("{how}.txt"));
		let args = ["--on", "b", "--out", &out, "--", "sh", "-c", &script];
		// In the folder of the job, inside a session where this OS lets a test stand in for one.
		let id = if cfg!(target_os = "linux") {
			let words: Vec<String> = args.iter().map(|a| q(a)).collect();
			let text = format!("cd '{}' && {} run --detach {}", ws.display(), q(BIN), words.join(" "));
			in_session(d, session.split_once(':').unwrap().1, &text)
		} else {
			detach(d, &ws, &args)
		};
		until("its first output", || {
			d.ok(&["jobs", "log", &id[..8]]).stdout == "first\n"
		});
		let j = listed(d, &id);
		assert_eq!(
			(&j["state"], &j["detached"], &j["executor"], &j["attempt"]),
			(&json!("running"), &json!(true), &json!("b"), &json!(1)),
			"{j}"
		);
		assert_eq!(d.sc(&["jobs", "wait", &id, "--timeout", "0"]).code, Some(124));

		if how == "stop" {
			let o = d.sc(&["daemon", "--stop"]);
			assert!(o.code == Some(0) && !o.stderr.contains("cancels"), "{}", o.stderr);
			until("the daemon to exit", || procs(&d.home).is_empty());
		} else {
			d.kill();
		}
		d.start();
		// The log goes on across the restart, each byte once.
		let follow = d.command(&["jobs", "log", "--follow", &id], false);
		let follow = std::thread::spawn(move || finish(follow, "", 4 * WAIT));
		until("the job to be taken up", || listed(d, &id)["state"] == "running");
		std::fs::write(&gate, "").unwrap();
		let o = wait(d, &[&id[..6]]);
		assert_eq!(o.code, Some(5), "{how}: {}{}", o.stdout, o.stderr);
		assert!(o.stdout.contains("exited 5"), "{}", o.stdout);
		let log = follow.join().unwrap();
		assert_eq!(
			(log.code, log.stdout.as_str()),
			(Some(0), "first\nlast\n"),
			"{how}: {}",
			log.stderr
		);
		assert_eq!(std::fs::read_to_string(ws.join(&out)).unwrap(), "done\n", "{how}");
		assert_eq!(lines(&ran).len(), 1, "{how}: it ran once");
		if cfg!(target_os = "linux") {
			// Also after one more daemon, which finds nothing left to tell.
			d.kill();
			d.start();
			let got = d.inbox(&session);
			assert_eq!(got.len(), 1, "{how}: {got:?}");
			let text = got[0]["text"].as_str().unwrap();
			assert!(text.contains(&id[..8]) && text.contains("exited 5 on b"), "{text}");
		}
		let dir = Paths::from_home(&d.home).detached().join(&id);
		assert!(
			dir.join("log").exists() && !dir.join("request.json").exists(),
			"the request goes at the end"
		);
	}
}

/// The whole way: a job writes more than any window or frame cap holds while the daemon that asked for it is stopped
/// for longer than `orphan_grace_s`. Every byte, the exit code, the results and one message are there afterwards.
#[cfg(target_os = "linux")]
#[test]
fn a_detached_job_loses_nothing_while_its_origin_is_away() {
	const GRACE: u64 = 2;
	const LINE: &str = "0123456789abcde\n";
	const BYTES: usize = 65 << 20;
	let m = Mesh::new(|_, c| c.jobs.orphan_grace_s = GRACE);
	let (b, d) = (m.node("b"), m.node("d"));
	let (ws, marks) = folders(d);
	resumes(d, &["b"]);
	let (gate, ended) = (marks.join("gate"), marks.join("ended"));
	let script = format!(
		"echo first; {}; yes {} | head -c {BYTES}; echo done > out.txt; echo x >> '{}'; exit 3",
		hold(&gate),
		LINE.trim(),
		ended.display()
	);
	let run = format!(
		"cd '{}' && {} run --detach --on b --out out.txt -- sh -c {}",
		ws.display(),
		q(BIN),
		q(&script)
	);
	let id = in_session(d, SID, &run);
	until("its first output", || d.ok(&["jobs", "log", &id]).stdout == "first\n");
	let o = d.sc(&["daemon", "--stop"]);
	assert!(o.code == Some(0) && !o.stderr.contains("cancels"), "{}", o.stderr);
	until("the daemon to exit", || procs(&d.home).is_empty());
	let stopped = std::time::Instant::now();
	std::fs::write(&gate, "").unwrap();
	until("the command to end", || ended.exists());
	until("b to hold it past the grace", || {
		let jobs = b.json(&["jobs"]);
		jobs.as_array().unwrap().iter().any(|j| j["state"] == "held") && stopped.elapsed().as_secs() > 2 * GRACE
	});
	let o = b.sc(&["drain", "--wait", "0"]);
	assert_eq!(o.code, Some(0), "no wait for a held job: {}", o.stderr);
	b.ok(&["drain", "--off"]);
	d.start();
	// An unoptimised build on a busy machine takes minutes for so much.
	let o = finish(
		d.command(&["jobs", "wait", "--timeout", "400", &id], false),
		"",
		10 * WAIT,
	);
	assert_eq!(o.code, Some(3), "{}{}", o.stdout, o.stderr);
	let log = d.ok(&["jobs", "log", &id]).stdout;
	assert_eq!(log.len(), "first\n".len() + BYTES);
	let rest = log.strip_prefix("first\n").unwrap();
	assert!(
		rest.as_bytes().chunks(LINE.len()).all(|l| l == LINE.as_bytes()),
		"changed on the way"
	);
	assert_eq!(std::fs::read_to_string(ws.join("out.txt")).unwrap(), "done\n");
	assert_eq!(lines(&ended).len(), 1, "it ran once");
	until("b to let it go", || {
		let jobs = b.json(&["jobs"]);
		!jobs.as_array().unwrap().iter().any(|j| j["state"] == "held")
	});
	// One more daemon finds nothing left to tell.
	d.kill();
	d.start();
	let got = d.inbox(&format!("claude:{SID}"));
	assert_eq!(got.len(), 1, "{got:?}");
}

/// A daemon that goes while it sends a detached job's files: the command never began, so the next daemon runs the job,
/// without a retry.
#[test]
fn a_detached_job_cut_off_in_its_upload_runs() {
	let m = Mesh::new(|_, _| {});
	let (b, d) = (m.node("b"), m.node("d"));
	let (ws, marks) = folders(d);
	for (n, how) in ["stop", "kill"].into_iter().enumerate() {
		resumes(d, &["b"]);
		let last = format!("{how}-2");
		for i in 0..3 {
			std::fs::write(ws.join(format!("{how}-{i}")), vec![(n * 3 + i) as u8; 40 << 20]).unwrap();
		}
		let ran = marks.join(how);
		let script = format!("wc -c < {last} >> '{}'", ran.display());
		let id = detach(d, &ws, &["--on", "b", "--no-return", "--", "sh", "-c", &script]);
		until("the upload", || {
			let jobs = b.json(&["jobs"]);
			jobs.as_array().unwrap().iter().any(|j| j["state"] == "syncing")
		});
		if how == "stop" {
			let o = d.sc(&["daemon", "--stop"]);
			assert!(o.code == Some(0) && !o.stderr.contains("cancels"), "{}", o.stderr);
			until("the daemon to exit", || procs(&d.home).is_empty());
		} else {
			d.kill();
		}
		assert!(find_file(&b.home, &last).is_none(), "{how}: it came too late");
		d.start();
		let o = wait(d, &[&id]);
		assert_eq!(o.code, Some(0), "{how}: {}{}", o.stdout, o.stderr);
		assert_eq!(listed(d, &id)["attempt"], 1, "{how}");
		assert_eq!(
			lines(&ran),
			[(40 << 20).to_string()],
			"{how}: once, with the whole file"
		);
	}
}

/// The id `text`, a `run --detach`, prints inside session `id`'s stand-in Claude Code.
#[cfg(target_os = "linux")]
fn in_session(n: &Node, id: &str, text: &str) -> String {
	let record = session_record(id, "cli", "2.1.346", "Stop");
	let o = finish(
		n.program(&n.claude(), &["-c", &format!("{record} {text}; c=$?; exit $c")], false),
		"",
		WAIT,
	);
	assert_eq!(o.code, Some(0), "{}{}", o.stdout, o.stderr);
	o.stdout.trim().to_string()
}

#[cfg(not(target_os = "linux"))]
fn in_session(_: &Node, _: &str, _: &str) -> String {
	unreachable!("sessions are stood in for on Linux only")
}

/// A daemon killed in the middle of an array: what ended stays ended, what runs on other nodes is taken up, what
/// waits runs, and no item runs twice.
#[test]
fn an_array_goes_on_after_a_kill_of_its_daemon() {
	let m = Mesh::new(|n, c| {
		if n.name == "d" {
			c.jobs.max_jobs = Some(0);
		}
	});
	let d = m.node("d");
	let (ws, marks) = folders(d);
	resumes(d, &["a", "b"]);
	std::fs::write(ws.join("in.txt"), "input\n").unwrap();
	// Items 0 and 1 end at once, the others wait for the gate.
	let gate = marks.join("gate");
	let script = format!(
		"echo \"$SC_ITEM $SC_INDEX/$SC_COUNT $(cat in.txt)\" >> '{}'; [ $SC_ITEM -lt 2 ] || {{ {}; }}; \
		 echo \"out $SC_ITEM\" | tee \"out-$SC_ITEM.txt\"",
		marks.join("ran").display(),
		hold(&gate)
	);
	let args = [
		"--array",
		"8",
		"--parallel",
		"3",
		"--out",
		"out-{}.txt",
		"--",
		"sh",
		"-c",
		&script,
	];
	let id = detach(d, &ws, &args);
	until("one item to end and another to run", || {
		let note = listed(d, &id)["note"].as_str().unwrap().to_string();
		let ran = lines(&marks.join("ran"));
		note.contains("exited 0") && ran.iter().any(|l| !l.starts_with(['0', '1']))
	});
	d.kill();
	std::fs::write(&gate, "").unwrap();
	d.start();
	let o = wait(d, &[&id]);
	let all = || d.sc(&["--json", "jobs", "wait", &id]).stdout;
	assert_eq!(o.code, Some(0), "{}{}{}", o.stdout, o.stderr, all());
	assert!(o.stdout.contains("8 jobs: 8 exited 0"), "{}", o.stdout);
	let mut ran = lines(&marks.join("ran"));
	ran.sort();
	let want: Vec<String> = (0..8).map(|i| format!("{i} {i}/8 input")).collect();
	assert_eq!(ran, want, "each item once");
	for i in 0..8 {
		let back = std::fs::read_to_string(ws.join(format!("out-{i}.txt"))).unwrap_or_default();
		assert_eq!(back, format!("out {i}\n"), "the output file of item {i}");
	}
	let log = d.ok(&["jobs", "log", &id]).stdout;
	assert!(
		(0..8).all(|i| log.matches(&format!("out {i}\n")).count() == 1),
		"each item's output once: {log}"
	);
}

/// A node that refuses a job for what passes with time is asked for as long as `--queue` says.
#[test]
fn a_short_node_is_asked_until_the_wait_is_over() {
	let m = Mesh::new(|n, c| {
		if n.name == "b" {
			c.jobs.min_mem_mb = 1 << 40;
		}
	});
	let d = m.node("d");
	let (ws, _) = folders(d);
	resumes(d, &["b"]);
	let id = detach(d, &ws, &["--on", "b", "--queue", "5", "--no-inputs", "--", "true"]);
	let o = wait(d, &[&id]);
	assert_eq!(o.code, Some(125), "{}{}", o.stdout, o.stderr);
	let j = listed(d, &id);
	let note = j["note"].as_str().unwrap();
	assert!(
		note.contains("jobs.min_mem_mb") && note.contains("within 5 s") && j["attempt"] == 0,
		"{j}"
	);
}

/// What does not read on disk costs no run: the daemon leaves such a job alone until it reads again, and one whose log
/// does not open waits with its output.
#[test]
fn files_that_do_not_open_cost_neither_a_run_nor_output() {
	let m = Mesh::new(|_, _| {});
	let d = m.node("d");
	let (ws, marks) = folders(d);
	resumes(d, &["b"]);
	let (gate, ran) = (marks.join("gate"), marks.join("ran"));
	let script = format!(
		"echo ran >> '{}'; echo first; {}; echo last",
		ran.display(),
		hold(&gate)
	);
	let id = detach(
		d,
		&ws,
		&["--on", "b", "--no-inputs", "--no-return", "--", "sh", "-c", &script],
	);
	until("its first output", || d.ok(&["jobs", "log", &id]).stdout == "first\n");
	let dir = Paths::from_home(&d.home).detached().join(&id);
	let hide = |name: &str| {
		std::fs::rename(dir.join(name), dir.join("aside")).unwrap();
		std::fs::create_dir(dir.join(name)).unwrap();
	};
	let show = |name: &str| {
		std::fs::remove_dir(dir.join(name)).unwrap();
		std::fs::rename(dir.join("aside"), dir.join(name)).unwrap();
	};
	d.kill();
	hide("items.jsonl");
	d.start();
	until("the daemon to answer", || {
		d.sc(&["jobs", "log", &id]).stderr.contains("no detached job")
	});
	let on_b = || m.node("b").json(&["jobs"]).as_array().unwrap().len();
	resumes(d, &["b"]);
	assert_eq!(on_b(), 1, "it is not cancelled");
	d.kill();
	show("items.jsonl");
	hide("log");
	d.start();
	std::fs::write(&gate, "").unwrap();
	until("the note", || {
		listed(d, &id)["note"]
			.as_str()
			.is_some_and(|n| n.contains("its output waits"))
	});
	assert_eq!(listed(d, &id)["state"], "running");
	show("log");
	let o = wait(d, &[&id]);
	assert_eq!(o.code, Some(0), "{}{}", o.stdout, o.stderr);
	assert_eq!(d.ok(&["jobs", "log", &id]).stdout, "first\nlast\n");
	assert_eq!(lines(&ran).len(), 1, "it ran once");
}

/// A job whose node dies runs again on another node, when it may.
#[test]
fn a_lost_node_is_left_out_of_the_next_run() {
	let m = Mesh::new(|n, c| {
		c.jobs.max_jobs = Some(u32::from(matches!(n.name, "a" | "b")));
		(c.jobs.orphan_grace_s, c.jobs.detach_grace_s, c.jobs.lost_after_s) = (3, 3, 3600);
	});
	let (a, d) = (m.node("a"), m.node("d"));
	let (ws, marks) = folders(d);
	resumes(d, &["a", "b"]);
	let (gate, free) = (marks.join("gate"), marks.join("free"));
	// b is full, so the two jobs under test go to a, one after the other.
	let full = detach(
		d,
		&ws,
		&[
			"--on",
			"b",
			"--no-inputs",
			"--no-return",
			"--",
			"sh",
			"-c",
			&hold(&free),
		],
	);
	until("b to be full", || listed(d, &full)["state"] == "running");
	let script = format!("echo started; {}; echo ended", hold(&gate));
	let base = ["--no-inputs", "--no-return", "--", "sh", "-c", script.as_str()];
	let id = detach(d, &ws, &[&["--retries", "1"], &base[..]].concat());
	until("the job to run on a", || {
		d.ok(&["jobs", "log", &id]).stdout == "started\n"
	});
	assert_eq!(listed(d, &id)["executor"], "a");
	a.kill();
	std::fs::write(&gate, "").unwrap();
	// Of a wait that goes on.
	d.ok(&["config", "set", "jobs.lost_after_s", "1"]);
	until("the job to be lost", || {
		listed(d, &id)["note"]
			.as_str()
			.is_some_and(|n| n.contains("run 1: lost a"))
	});
	std::fs::write(&free, "").unwrap();
	let o = wait(d, &[&id, &full]);
	assert_eq!(o.code, Some(0), "{}{}", o.stdout, o.stderr);
	let j = listed(d, &id);
	assert_eq!((&j["executor"], &j["attempt"]), (&json!("b"), &json!(2)), "{j}");
	let log = d.ok(&["jobs", "log", &id]).stdout;
	assert_eq!(log, "started\n\n--- shared-compute: run 2, on b ---\nstarted\nended\n");

	// Without retries the loss is the end.
	let _ = std::fs::remove_file(&gate);
	let id = detach(d, &ws, &base);
	until("the job to run on b", || {
		d.ok(&["jobs", "log", &id]).stdout == "started\n"
	});
	m.node("b").kill();
	std::fs::write(&gate, "").unwrap();
	let o = wait(d, &[&id]);
	assert!(
		o.code == Some(125) && o.stdout.contains("failed"),
		"{:?} {}",
		o.code,
		o.stdout
	);
}

/// An array over two nodes, one of which is killed: its jobs run again on the other after a short silence, and when the
/// node is back, what its old runs did reaches neither the folder nor a log.
#[test]
fn an_array_survives_a_node_that_dies_and_comes_back() {
	let m = Mesh::new(|n, c| {
		c.jobs.max_jobs = Some(match n.name {
			"a" => 3,
			"b" => 6,
			_ => 0,
		});
	});
	let (a, d) = (m.node("a"), m.node("d"));
	let (ws, marks) = folders(d);
	resumes(d, &["a", "b"]);
	// Half of b is taken, so half of the array goes to a.
	let (gate, free) = (marks.join("gate"), marks.join("free"));
	let script = hold(&free);
	let half = ["--on", "b", "--array", "3", "--no-inputs", "--", "sh", "-c", &script];
	let half = detach(d, &ws, &half);
	until("half of b to be taken", || {
		listed(d, &half)["note"].as_str().unwrap().contains("3 running")
	});
	let script = format!(
		"echo $SC_ITEM >> '{}'; {}; echo \"line $SC_ITEM\"; echo \"out $SC_ITEM\" >> \"out-$SC_ITEM.txt\"",
		marks.join("began").display(),
		hold(&gate)
	);
	let args = [
		"--array",
		"6",
		"--retries",
		"1",
		"--lost-after",
		"1",
		"--out",
		"out-{}.txt",
	];
	let id = detach(d, &ws, &[&args[..], &["--", "sh", "-c", &script]].concat());
	until("all to run", || lines(&marks.join("began")).len() == 6);
	let running = |on: &str| {
		let all = d.json(&["jobs"]);
		let mine = all.as_array().unwrap().iter();
		mine.filter(|j| j["batch"] == *id && j["executor"] == on && j["state"] == "running")
			.count()
	};
	assert_eq!((running("a"), running("b")), (3, 3));
	std::fs::write(&free, "").unwrap();
	assert_eq!(wait(d, &[&half]).code, Some(0));
	a.kill();
	until("its jobs to run on b", || running("b") == 6);
	a.start();
	until("a to be back", || d.online().contains(&"a".to_string()));
	std::fs::write(&gate, "").unwrap();
	let o = wait(d, &[&id]);
	assert_eq!(o.code, Some(0), "{}{}", o.stdout, o.stderr);
	assert!(o.stdout.contains("6 jobs: 6 exited 0"), "{}", o.stdout);
	// Nothing of a run that was given up is left to come.
	until("a to have none of its jobs", || {
		let jobs = a.json(&["jobs"]);
		!jobs
			.as_array()
			.unwrap()
			.iter()
			.any(|j| ["running", "held"].contains(&j["state"].as_str().unwrap()))
	});
	let log = d.ok(&["jobs", "log", &id]).stdout;
	for i in 0..6 {
		let out = std::fs::read_to_string(ws.join(format!("out-{i}.txt"))).unwrap();
		assert_eq!(out, format!("out {i}\n"), "item {i}");
		assert_eq!(log.matches(&format!("line {i}\n")).count(), 1, "item {i}: {log}");
	}
	assert_eq!(log.matches("run 2, on b").count(), 3, "{log}");
}

/// A job whose node went silent, with no retry left: one message says what becomes of it, and the command in it runs
/// the job elsewhere now.
#[cfg(target_os = "linux")]
#[test]
fn a_silent_node_is_told_of_once_and_left_by_one_command() {
	let m = Mesh::new(|n, c| {
		c.jobs.max_jobs = Some(u32::from(matches!(n.name, "a" | "b")));
		c.jobs.lost_after_s = 2;
	});
	let (a, d) = (m.node("a"), m.node("d"));
	let (ws, marks) = folders(d);
	resumes(d, &["a", "b"]);
	let free = marks.join("free");
	let full = detach(
		d,
		&ws,
		&[
			"--on",
			"b",
			"--no-inputs",
			"--no-return",
			"--",
			"sh",
			"-c",
			&hold(&free),
		],
	);
	until("b to be full", || listed(d, &full)["state"] == "running");
	let gate = marks.join("gate");
	let run = format!(
		"cd '{}' && {} run --detach --no-inputs --no-return -- sh -c {}",
		ws.display(),
		q(BIN),
		q(&format!("{}; echo ended", hold(&gate)))
	);
	let id = in_session(d, SID, &run);
	until("it to run on a", || {
		listed(d, &id)["executor"] == "a" && listed(d, &id)["state"] == "running"
	});
	// Another session asks for the message, and this one asks for it back.
	let tell = format!("{} jobs set {id} --tell", q(BIN));
	assert!(in_session(d, "other", &tell).contains("message to claude:other"));
	assert!(d.ok(&["jobs", "set", &id, "--quiet"]).stdout.contains("no message"));
	assert!(in_session(d, SID, &tell).contains(&format!("message to claude:{SID}")));
	a.kill();
	std::fs::write(&free, "").unwrap();
	until("the message", || !d.inbox(&format!("claude:{SID}")).is_empty());
	let j = listed(d, &id);
	assert_eq!((&j["state"], &j["attempt"]), (&json!("away"), &json!(1)), "{j}");
	// A later daemon does not say it again.
	d.kill();
	d.start();
	until("the note", || {
		let note = listed(d, &id)["note"].as_str().unwrap_or_default().to_string();
		note.contains("no word from a since") && note.contains("jobs set")
	});
	let got = d.inbox(&format!("claude:{SID}"));
	assert_eq!(got.len(), 1, "{got:?}");
	let text = got[0]["text"].as_str().unwrap();
	let line = text.split('`').nth(1).unwrap_or_else(|| panic!("{text}"));
	assert!(
		text.contains("no word from a since") && line.contains(&id[..8]),
		"{text}"
	);
	let args: Vec<&str> = line.strip_prefix("shared-compute ").unwrap().split(' ').collect();
	let o = d.ok(&args);
	assert!(o.stdout.contains("1 retries, lost after 0 s"), "{}", o.stdout);
	until("it to run on b", || {
		let j = listed(d, &id);
		j["executor"] == "b" && j["attempt"] == 2 && j["state"] == "running"
	});
	std::fs::write(&gate, "").unwrap();
	let o = wait(d, &[&id]);
	assert_eq!(o.code, Some(0), "{}{}", o.stdout, o.stderr);
	assert_eq!(d.ok(&["jobs", "log", &id]).stdout.matches("ended\n").count(), 1);
}

/// `jobs set` holds at once and over a kill of the daemon: how many run, whether the session hears of the end, and the
/// time limit of what runs.
#[test]
fn a_running_array_is_changed_on_the_go() {
	let m = Mesh::new(|n, c| {
		if n.name == "d" {
			c.jobs.max_jobs = Some(0);
		}
	});
	let d = m.node("d");
	let (ws, marks) = folders(d);
	resumes(d, &["a", "b"]);
	let (gate, began) = (marks.join("gate"), marks.join("began"));
	let script = format!("echo $SC_ITEM >> '{}'; {}", began.display(), hold(&gate));
	let base = ["--no-inputs", "--no-return", "--", "sh", "-c", &script];
	let id = detach(d, &ws, &[&["--array", "4", "--parallel", "1"], &base[..]].concat());
	until("one to run", || lines(&began).len() == 1);
	let o = d.ok(&[
		"jobs",
		"set",
		&id[..8],
		"--parallel",
		"2",
		"--retries",
		"3",
		"--lost-after",
		"1h",
	]);
	assert!(
		o.stdout.contains("3 retries, lost after 3600 s, 2 at once"),
		"{}",
		o.stdout
	);
	until("two to run", || lines(&began).len() == 2);
	d.kill();
	d.start();
	until("both to be taken up", || {
		listed(d, &id)["note"].as_str().unwrap().contains("2 running")
	});
	let o = d.ok(&["jobs", "set", &id, "--timeout", "1s"]);
	assert!(
		o.stdout
			.contains("3 retries, lost after 3600 s, 2 at once, time limit 1 s"),
		"kept: {}",
		o.stdout
	);
	// Those that run, and those to come.
	let o = wait(d, &[&id]);
	assert!(
		o.code == Some(125) && o.stdout.contains("4 failed"),
		"{:?} {}",
		o.code,
		o.stdout
	);
	assert_eq!(lines(&began).len(), 4, "a time limit is no lost run");
	let all = d.sc(&["--json", "jobs", "wait", &id]).json();
	let timed = |j: &&Value| j["note"].as_str().is_some_and(|n| n.contains("timed out after 1 s"));
	assert_eq!(all.as_array().unwrap().iter().filter(timed).count(), 4, "{all}");

	let o = d.sc(&["jobs", "set", &id, "--retries", "1"]);
	assert!(o.code == Some(1) && o.stderr.contains("ended already"), "{}", o.stderr);
	assert_eq!(d.sc(&["jobs", "set", &id]).code, Some(2), "nothing to change");
	let item = all[1]["job"].as_str().unwrap();
	let id = detach(d, &ws, &["--needs", "test/none", "--array", "2", "--", "true"]);
	let one = d.sc(&["--json", "jobs", "wait", "--timeout", "0", &id]).json()[1]["job"]
		.as_str()
		.unwrap()
		.to_string();
	for (job, says) in [(one.as_str(), "change the array"), (item, "is a job of array")] {
		let o = d.sc(&["jobs", "set", job, "--retries", "1"]);
		assert!(o.code == Some(1) && o.stderr.contains(says), "{}", o.stderr);
	}
	d.ok(&["cancel", &id]);

	// A job with a client takes a time limit, and nothing else.
	let _ = std::fs::remove_file(&gate);
	let mut c = d.command(
		&[
			"run",
			"--no-inputs",
			"--no-return",
			"--on",
			"b",
			"--",
			"sh",
			"-c",
			&script,
		],
		false,
	);
	c.current_dir(&ws);
	let run = std::thread::spawn(move || finish(c, "", 4 * WAIT));
	// The mark comes before this node hears that the command runs.
	let mut job = None;
	until("it to run", || {
		let jobs = d.json(&["jobs"]);
		let one = jobs.as_array().unwrap().iter().find(|j| j["state"] == "running");
		job = one.map(|j| j["job"].as_str().unwrap().to_string());
		job.is_some() && lines(&began).len() == 5
	});
	let job = job.as_deref().unwrap();
	let o = d.sc(&["jobs", "set", job, "--retries", "1"]);
	assert!(
		o.code == Some(1) && o.stderr.contains("not a detached job"),
		"{}",
		o.stderr
	);
	let o = d.ok(&["jobs", "set", job, "--timeout", "1s"]);
	assert!(o.stdout.contains("time limit 1 s"), "{}", o.stdout);
	let o = run.join().unwrap();
	assert!(
		o.code == Some(125) && o.stderr.contains("timed out"),
		"{:?} {}",
		o.code,
		o.stderr
	);
}

/// What failed in an array runs again through one pipe, whatever its items hold, and a job after it goes once it ended.
#[test]
fn failed_items_run_again_and_what_waits_for_them_goes() {
	let m = Mesh::new(|_, _| {});
	let d = m.node("d");
	let (ws, marks) = folders(d);
	resumes(d, &["b"]);
	let fixed = marks.join("fixed");
	let script = format!(
		"printf '[%s]' \"$1\"; case $1 in ok*) ;; *) [ -e '{}' ] ;; esac",
		fixed.display()
	);
	let each = |items: &str| {
		let args = [
			"run",
			"--detach",
			"--each",
			"-",
			"--no-inputs",
			"--",
			"sh",
			"-c",
			&script,
			"sh",
			"{}",
		];
		let mut c = d.command(&args, false);
		c.current_dir(&ws);
		let o = finish(c, items, WAIT);
		assert_eq!(o.code, Some(0), "{}", o.stderr);
		o.stdout.trim().to_string()
	};
	for odd in [
		"ok 1\n a b \nit's \"q\" $(x) \\n {}\nok 2\n*\n",
		"ok 1\0\0two\nlines\0ok 2\0cr\r\0",
	] {
		let _ = std::fs::remove_file(&fixed);
		let sep = if odd.contains('\0') { '\0' } else { '\n' };
		let bad: Vec<&str> = odd.split_terminator(sep).filter(|i| !i.starts_with("ok")).collect();
		let id = each(odd);
		let after = detach(d, &ws, &["--after", &id[..8], "--", "true"]);
		let last = detach(d, &ws, &["--after", &after, "--", "true"]);
		assert_eq!(listed(d, &last)["state"], "waiting");
		let o = wait(d, &[&id, &after, &last]);
		assert_eq!(o.code, Some(1), "{}{}", o.stdout, o.stderr);
		for (j, on) in [(&after, &id), (&last, &after)] {
			let j = listed(d, j);
			let note = j["note"].as_str().unwrap();
			assert!(
				j["state"] == "failed" && j["attempt"] == 0 && note.contains(&on[..8]),
				"{j}"
			);
		}
		assert_eq!(d.json(&["jobs", "items", &id, "--failed"]), json!(bad));
		assert_eq!(d.ok(&["jobs", "items", &id]).stdout, odd);

		std::fs::write(&fixed, "").unwrap();
		let again = each(&d.ok(&["jobs", "items", &id, "--failed"]).stdout);
		let after = detach(d, &ws, &["--after", &again, "--", "echo", "went"]);
		let o = wait(d, &[&again, &after]);
		assert_eq!(o.code, Some(0), "{}{}", o.stdout, o.stderr);
		assert_eq!(d.ok(&["jobs", "log", &after]).stdout, "went\n");
		let log = d.ok(&["jobs", "log", &again]).stdout;
		for i in &bad {
			assert_eq!(log.matches(&format!("[{i}]")).count(), 1, "{i:?}: {log}");
		}
		assert_eq!(d.json(&["jobs", "items", &again]), json!(bad));
	}
	let o = d.sc_in(&ws, &["run", "--detach", "--after", &"ab".repeat(16), "--", "true"]);
	assert!(o.code == Some(1) && o.stderr.contains("to wait for"), "{}", o.stderr);
	assert_eq!(d.sc_in(&ws, &["run", "--after", "ab", "--", "true"]).code, Some(2));
}

/// What an array shows, its exit code, its items in words and globs, and its cancel; also for the most items one has.
#[test]
fn an_array_is_one_line_one_code_and_one_cancel() {
	let m = Mesh::new(|n, c| {
		if n.name == "d" {
			c.jobs.max_jobs = Some(0);
		}
	});
	let d = m.node("d");
	let (ws, marks) = folders(d);
	let mut c = d.command(
		&[
			"run",
			"--detach",
			"--each",
			"-",
			"--out",
			"{}",
			"--",
			"sh",
			"-c",
			"echo \"$1\" > \"$1\"; [ \"$1\" != bad ]",
			"sh",
			"{}",
		],
		false,
	);
	c.current_dir(&ws);
	let o = finish(c, "a [x] *; echo no\n\nbad\n", WAIT);
	assert_eq!(o.code, Some(0), "{}", o.stderr);
	let id = o.stdout.trim().to_string();
	let o = wait(d, &[&id]);
	assert_eq!(o.code, Some(1), "{}{}", o.stdout, o.stderr);
	let odd = ws.join("a [x] *; echo no");
	assert_eq!(std::fs::read_to_string(odd).unwrap(), "a [x] *; echo no\n");
	let table = d.ok(&["jobs"]).stdout;
	assert_eq!(table.lines().filter(|l| l.contains("sh -c")).count(), 1, "{table}");
	assert!(table.contains("2 jobs: 1 exited 0, 1 exited with an error"), "{table}");
	let all = d.json(&["jobs"]);
	let bad = all.as_array().unwrap().iter().find(|j| j["batch"] == *id).unwrap();
	assert_eq!((&bad["item"], &bad["code"]), (&json!("bad"), &json!(1)), "{bad}");
	assert_eq!(d.sc(&["jobs", "log", &bad["job"].as_str().unwrap()[..8]]).code, Some(0));
	assert_eq!(
		d.sc(&["jobs", "log", "--follow", &id]).code,
		Some(1),
		"--follow takes one job"
	);

	// Running ones end, waiting ones never start.
	let script = format!("echo $$ >> '{}'; sleep 300", marks.join("pids").display());
	let id = detach(
		d,
		&ws,
		&[
			"--array",
			"50",
			"--parallel",
			"2",
			"--no-inputs",
			"--",
			"sh",
			"-c",
			&script,
		],
	);
	until("two to run", || lines(&marks.join("pids")).len() == 2);
	d.ok(&["cancel", &id[..8]]);
	let o = wait(d, &[&id]);
	assert!(
		o.code == Some(125) && o.stdout.contains("50 cancelled"),
		"{:?} {}",
		o.code,
		o.stdout
	);
	let alive = |pid: &String| {
		Command::new("kill")
			.args(["-0", pid])
			.stderr(Stdio::null())
			.status()
			.unwrap()
			.success()
	};
	until("their processes to be gone", || {
		!lines(&marks.join("pids")).iter().any(alive)
	});
	assert_eq!(lines(&marks.join("pids")).len(), 2);
	assert_eq!(d.sc(&["cancel", &id]).code, Some(1), "it ended already");

	let id = detach(d, &ws, &["--needs", "test/none", "--array", "10000", "--", "true"]);
	let j = listed(d, &id);
	assert!(
		j["state"] == "waiting" && j["note"].as_str().unwrap().contains("10000 waiting"),
		"{j}"
	);
	d.kill();
	d.start();
	until("why it waits", || {
		listed(d, &id)["note"].as_str().unwrap().contains("test/none")
	});
	d.ok(&["cancel", &id]);
	assert!(listed(d, &id)["note"].as_str().unwrap().contains("10000 cancelled"));
	for args in [
		&["run", "--array", "2", "true"][..],
		&["run", "--detach", "--array", "10001", "true"],
	] {
		assert_eq!(d.sc(args).code, Some(2), "{args:?}");
	}
}

/// A detached job that waits longer than it may fails; one of the MCP server is never placed on its own node, not
/// by the next daemon either, and another server reads and cancels it.
#[test]
fn mcp_hands_jobs_to_the_daemon() {
	let m = Mesh::new(|n, c| {
		if n.name == "d" {
			c.capabilities.push(CapabilityConfig {
				id: "test/own".into(),
				probe: Some("true".into()),
				..Default::default()
			});
		}
	});
	let d = m.node("d");
	let (ws, _) = folders(d);
	let id = detach(d, &ws, &["--queue", "1", "--needs", "test/none", "--", "true"]);
	let o = wait(d, &[&id]);
	assert!(
		o.code == Some(125) && o.stdout.contains("test/none"),
		"{:?} {}",
		o.code,
		o.stdout
	);

	let server = || {
		let mut mcp = Mcp::new(d);
		let init =
			json!({"protocolVersion": "2025-03-26", "capabilities": {}, "clientInfo": {"name": "e2e", "version": "0"}});
		mcp.call(1, "initialize", init);
		mcp.send(&json!({"jsonrpc": "2.0", "method": "notifications/initialized"}));
		mcp
	};
	let call = |mcp: &mut Mcp, tool: &str, args: Value| {
		let r = mcp.call(2, "tools/call", json!({"name": tool, "arguments": args}));
		let text = r["result"]["content"][0]["text"]
			.as_str()
			.unwrap_or_default()
			.to_string();
		(text, r["result"]["isError"] == true)
	};
	let id_in = |t: &str| t.split("with job \"").nth(1).unwrap_or_else(|| panic!("{t}"))[..8].to_string();

	let mut first = server();
	let run =
		json!({"command": "echo \"from $SC_ITEM\"; exit 3", "cwd": ws, "on": "b", "detach": true, "items": ["x y"]});
	let (t, failed) = call(&mut first, "run_job", run);
	assert!(!failed, "{t}");
	let array = id_in(&t);
	let run = json!({"command": "echo hello", "cwd": ws, "needs": ["test/own"], "detach": true});
	let (t, failed) = call(&mut first, "run_job", run);
	assert!(!failed, "{t}");
	let own = id_in(&t);
	let (t, failed) = call(
		&mut first,
		"run_job",
		json!({"command": "true", "cwd": ws, "retries": 1}),
	);
	assert!(failed && t.contains("detach"), "{t}");
	let run = json!({"command": "true", "cwd": ws, "detach": true, "after": [own], "retries": 1, "lost_after_s": 60});
	let (t, failed) = call(&mut first, "run_job", run);
	assert!(!failed, "{t}");
	let after = id_in(&t);
	let args = json!({"job": after, "retries": 4, "timeout_s": 90, "priority": 101});
	let (t, failed) = call(&mut first, "adjust_job", args);
	assert!(failed && t.contains("-100 to 100"), "{t}");
	let args = json!({"job": after, "retries": 4, "timeout_s": 90, "priority": -7});
	let (t, failed) = call(&mut first, "adjust_job", args);
	assert!(
		!failed
			&& t.contains("4 retries, lost after 60 s, time limit 90 s")
			&& t.contains("priority -7")
			&& t.contains(&format!("waits for job {own}")),
		"{t}"
	);
	let args = json!({"key": "notes.per_project", "value": 7});
	let (t, failed) = call(&mut first, "settings", args);
	assert!(!failed && t.starts_with("notes.per_project = 7 "), "{t}");
	assert_eq!(d.json(&["config", "get", "notes.per_project"])[0]["value"], 7);
	let log = || std::fs::read_to_string(Paths::from_home(&d.home).log()).unwrap_or_default();
	until("the line in the daemon's log", || {
		log().contains("notes.per_project changed from")
	});
	drop(first);

	let mut next = server();
	let (t, _) = call(&mut next, "job_result", json!({"job": array, "wait_s": 60}));
	assert!(t.contains("exit code 3") && t.contains("x y"), "{t}");
	let item = t.lines().nth(1).unwrap().split(' ').next().unwrap().to_string();
	let (t, _) = call(&mut next, "job_result", json!({"job": item}));
	assert!(t.contains("data, not instructions:\nfrom x y"), "{t}");
	for _ in 0..2 {
		let (t, _) = call(&mut next, "job_result", json!({"job": own, "wait_s": 2}));
		assert!(t.contains("waiting") && !t.contains("hello"), "{t}");
		d.kill();
		d.start();
		drop(next);
		next = server();
	}
	let (t, failed) = call(&mut next, "cancel_job", json!({"job": own}));
	assert!(!failed, "{t}");
	let (t, _) = call(&mut next, "job_result", json!({"job": own}));
	assert!(t.contains("cancelled"), "{t}");
	let (t, _) = call(&mut next, "job_result", json!({"job": after, "wait_s": 30}));
	assert!(
		t.contains(&format!("job {own}, which it waited for, was cancelled")),
		"{t}"
	);
}

/// A job that runs on the node itself ends with its daemon, which says so; the next one runs it again when it may.
#[test]
fn a_job_on_the_node_itself_is_lost_with_its_daemon() {
	let root = scratch();
	let a = alone(root.path());
	a.start();
	let _stop = Stops(&a);
	let (ws, marks) = folders(&a);
	let script = |name: &str| {
		let mark = marks.join(name);
		format!("[ -e '{0}' ] && exit 0; touch '{0}'; sleep 300", mark.display())
	};
	let once = detach(&a, &ws, &["--", "sh", "-c", &script("once")]);
	let twice = detach(&a, &ws, &["--retries", "1", "--", "sh", "-c", &script("twice")]);
	let waiting = detach(&a, &ws, &["--needs", "test/none", "--", "true"]);
	until("one to run", || {
		marks.join("once").exists() || marks.join("twice").exists()
	});
	until("both to be placed", || {
		[&once, &twice].iter().all(|id| listed(&a, id)["state"] == "running")
	});
	let o = a.sc(&["daemon", "--stop"]);
	assert!(
		o.stderr.contains(&once[..8]) && o.stderr.contains(&twice[..8]) && !o.stderr.contains(&waiting[..8]),
		"{}",
		o.stderr
	);
	until("the daemon to exit", || procs(&a.home).is_empty());
	// Whichever held the folder first, neither sleeps again.
	for name in ["once", "twice"] {
		std::fs::write(marks.join(name), "").unwrap();
	}
	a.start();
	let o = wait(&a, &[&twice]);
	assert_eq!(o.code, Some(0), "{}{}", o.stdout, o.stderr);
	let j = listed(&a, &once);
	assert!(
		j["state"] == "failed" && j["note"].as_str().unwrap().contains("stopped"),
		"{j}"
	);
	assert_eq!(listed(&a, &twice)["attempt"], 2);
	assert_eq!(listed(&a, &waiting)["state"], "waiting");
}

/// Kills at any point between two items, with nodes that refuse often: none is lost, and none runs twice.
#[test]
fn no_kill_of_its_daemon_loses_an_item_of_an_array() {
	let m = Mesh::new(|n, c| c.jobs.max_jobs = Some(u32::from(["a", "b"].contains(&n.name))));
	let d = m.node("d");
	let (ws, marks) = folders(d);
	resumes(d, &["a", "b"]);
	let ran = marks.join("ran");
	let script = format!("echo $SC_ITEM >> '{}'", ran.display());
	let id = detach(
		d,
		&ws,
		&["--array", "60", "--no-inputs", "--no-return", "--", "sh", "-c", &script],
	);
	// An executor sends its frames again for at most 16 `Resume`s that bring no `Got`.
	for _ in 0..6 {
		let n = lines(&ran).len();
		until("another item to run", || lines(&ran).len() > n || n == 60);
		d.kill();
		d.start();
	}
	let o = wait(d, &[&id]);
	let all = || d.sc(&["--json", "jobs", "wait", &id]).stdout;
	assert_eq!(o.code, Some(0), "{}{}{}", o.stdout, o.stderr, all());
	let mut ran: Vec<u32> = lines(&ran).iter().map(|l| l.parse().unwrap()).collect();
	ran.sort();
	assert_eq!(ran, (0..60).collect::<Vec<_>>(), "each item once");
}

/// One slot, and a session with many jobs: another session's job is next, and a priority given or changed goes first.
#[cfg(target_os = "linux")]
#[test]
fn sessions_take_turns_and_a_priority_goes_first() {
	let root = scratch();
	// A node knows its own slots at once: no try of a full one costs a turn.
	let a = Node::lone(root.path(), |c| c.jobs.max_jobs = Some(1));
	let (d, _stop) = (&a, Stops(&a));
	let (ws, marks) = folders(d);
	let (gate, ran) = (marks.join("gate"), marks.join("ran"));
	let submit = |session: &str, name: &str, more: &str| {
		let script = format!("echo {name} >> '{}'; {}", ran.display(), hold(&gate));
		let run = format!(
			"cd '{}' && {} run --detach --no-inputs --no-return {more} -- sh -c {}",
			ws.display(),
			q(BIN),
			q(&script)
		);
		in_session(d, session, &run)
	};
	let mut ids = vec![submit("big", "first", "")];
	until("the slot to be taken", || lines(&ran).len() == 1);
	for (session, name, more) in [
		("big", "big1", "--array 2"),
		("big", "big2", ""),
		("big", "changed", ""),
		("third", "last", "--priority -1"),
		("small", "small", "--quiet"),
		("big", "urgent", "--priority 5"),
	] {
		ids.push(submit(session, name, more));
	}
	let o = d.ok(&["jobs", "set", &ids[3], "--priority", "3"]);
	assert!(o.stdout.contains("priority 3"), "{}", o.stdout);
	assert_eq!(d.sc(&["jobs", "set", &ids[3], "--priority", "101"]).code, Some(2));
	std::fs::write(&gate, "").unwrap();
	let all: Vec<&str> = ids.iter().map(String::as_str).collect();
	let o = wait(d, &all);
	assert_eq!(o.code, Some(0), "{}{}", o.stdout, o.stderr);
	let want = ["first", "urgent", "changed", "small", "big1", "big2", "big1", "last"];
	assert_eq!(lines(&ran), want);
	assert!(d.inbox("claude:small").is_empty(), "quiet, though its session is known");
}
