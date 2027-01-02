//! Jobs that go on where they stopped (DESIGN.md, Jobs, Checkpoints).

use super::detached::{detach, hold, listed, resumes, wait};
use super::settings::{pair, start};
use super::*;

/// Counts up to `to` in its checkpoint, and says where it began. Its first run holds at 10 until `gate` is there.
fn count(to: u32, gate: &Path) -> String {
	format!(
		"cd \"$SC_CHECKPOINT\"; n=$(cat n 2>/dev/null || echo 0); echo \"run $SC_RUN begins at $n\"; \
		 while [ $n -lt {to} ]; do n=$((n+1)); echo $n > new; mv new n; \
		 [ \"$SC_RUN-$n\" != 1-10 ] || {{ {}; }}; done; echo \"counted to $n\"",
		hold(gate)
	)
}

/// The folder of `job`'s copy on `n`.
fn copy(n: &Node, job: &str) -> PathBuf {
	n.path(&format!("state/checkpoints/{job}"))
}

/// What the files of the copy hold.
fn held(n: &Node, job: &str) -> Vec<String> {
	let files = std::fs::read_dir(copy(n, job).join("files"));
	files
		.into_iter()
		.flatten()
		.filter_map(|f| std::fs::read_to_string(f.ok()?.path()).ok())
		.collect()
}

fn soon(c: &mut Config) {
	(c.jobs.checkpoint_s, c.jobs.detach_min_free_gb) = (1, 1);
}

/// The node of a job dies in the middle of it: the next run, on another node, goes on with the last copy, or from
/// nothing when that is damaged. The copy goes with the end.
#[test]
fn a_job_goes_on_elsewhere_where_its_dead_node_stopped() {
	let m = Mesh::new(|n, c| {
		soon(c);
		c.jobs.max_jobs = Some(u32::from(n.name != "d"));
	});
	let (a, d) = (m.node("a"), m.node("d"));
	let ws = d.path("ws");
	std::fs::create_dir(&ws).unwrap();
	for damaged in [false, true] {
		resumes(d, &["a", "b"]);
		// b is full, so the first run goes to a.
		let free = d.path(&format!("free-{damaged}"));
		let full = detach(d, &ws, &["--on", "b", "--no-inputs", "--", "sh", "-c", &hold(&free)]);
		until("b to be full", || listed(d, &full)["state"] == "running");
		let script = count(30, &d.path("never"));
		let args = [
			"--checkpoint",
			"--lost-after",
			"1",
			"--no-inputs",
			"--",
			"sh",
			"-c",
			&script,
		];
		let id = detach(d, &ws, &args);
		until("its copy to come", || held(d, &id) == ["10\n"]);
		assert_eq!(listed(d, &id)["executor"], "a");
		std::fs::write(&free, "").unwrap();
		assert_eq!(wait(d, &[&full]).code, Some(0));
		if damaged {
			let file = std::fs::read_dir(copy(d, &id).join("files")).unwrap().next().unwrap();
			std::fs::write(file.unwrap().path(), "99\n").unwrap();
		}
		a.kill();
		let o = wait(d, &[&id]);
		let log = d.ok(&["jobs", "log", &id]).stdout;
		assert_eq!(o.code, Some(0), "{}{}{log}", o.stdout, o.stderr);
		let line = listed(d, &id);
		assert!(line["executor"] == "b" && line["attempt"] == 2, "{line}");
		assert!(log.contains("run 1 begins at 0\n"), "{log}");
		let from = if damaged { 0 } else { 10 };
		assert!(
			log.contains(&format!("run 2 begins at {from}\ncounted to 30\n")),
			"{log}"
		);
		assert_eq!(log.contains("this run starts from nothing"), damaged, "{log}");
		until("its copy to go", || !copy(d, &id).exists());
		a.start();
	}
}

/// A job that its time limit ended, or that failed, leaves its last copy, and a new job begins with it. Here and on
/// another node.
#[test]
fn a_new_job_begins_where_a_failed_one_stopped() {
	let root = scratch();
	let (a, b) = pair(root.path(), |_| ());
	let _stop = Stopping(vec![&a, &b]);
	start(&a, &b);
	resumes(&a, &["b"]);
	let ws = a.path("ws");
	std::fs::create_dir(&ws).unwrap();
	for (from, to) in [(&b, &a), (&a, &b)] {
		let run = |on: &Node, more: &[&str], script: &str| {
			let args = ["--on", on.name, "--no-inputs", "--no-return"];
			detach(&a, &ws, &[&args[..], more, &["--", "sh", "-c", script]].concat())
		};
		let never = a.path("never");
		let first = run(from, &["--checkpoint", "--timeout", "10"], &count(30, &never));
		let o = wait(&a, &[&first]);
		assert_ne!(o.code, Some(0), "{}{}", o.stdout, o.stderr);
		assert!(
			o.stdout.contains("timed out"),
			"{}{}",
			o.stdout,
			a.ok(&["jobs", "log", &first]).stdout
		);
		assert_eq!(held(&a, &first), ["10\n"], "on {}", from.name);
		let script = "echo \"$SC_RUN at $(cat $SC_CHECKPOINT/n)\"; echo 11 > $SC_CHECKPOINT/n; exit 3";
		let second = run(to, &["--checkpoint-from", &first[..8]], script);
		assert_eq!(wait(&a, &[&second]).code, Some(3));
		assert_eq!(a.ok(&["jobs", "log", &second]).stdout, "1 at 10\n");
		assert_eq!(
			(held(&a, &first), held(&a, &second)),
			(vec!["10\n".into()], vec!["11\n".into()])
		);
		// Nothing stays where it ran.
		let ws = Config::load(&Paths::from_home(&to.home)).unwrap();
		let ws = ws.workdir(&Paths::from_home(&to.home)).join("a");
		until("its folder to go", || {
			let left = std::fs::read_dir(&ws).into_iter().flatten().flatten();
			!left
				.into_iter()
				.any(|e| e.file_name().to_string_lossy().starts_with(".checkpoint-"))
		});
	}
	let none = a.sc_in(
		&ws,
		&["run", "--detach", "--checkpoint-from", &"0".repeat(32), "--", "true"],
	);
	assert!(
		none.code != Some(0) && none.stderr.contains("no checkpoint"),
		"{}",
		none.stderr
	);
}

/// A command that ends while the daemon of its origin is away: the last copy waits for it, across a restart of the node
/// too, and holds back no other job of the workspace.
#[test]
fn the_last_copy_waits_for_the_origin() {
	let root = scratch();
	let (a, b) = pair(root.path(), |c| c.jobs.detach_min_free_gb = 1);
	let _stop = Stopping(vec![&a, &b]);
	start(&a, &b);
	resumes(&a, &["b"]);
	let ws = a.path("ws");
	std::fs::create_dir(&ws).unwrap();
	for restart in [false, true] {
		let (gate, ended) = (
			root.path().join(format!("gate-{restart}")),
			root.path().join(format!("ended-{restart}")),
		);
		let script = format!(
			"{}; echo 5 > $SC_CHECKPOINT/n; echo > '{}'; exit 3",
			hold(&gate),
			ended.display()
		);
		let id = detach(&a, &ws, &["--checkpoint", "--on", "b", "--", "sh", "-c", &script]);
		until("it to run", || listed(&a, &id)["state"] == "running");
		super::keepers::crash(&a);
		std::fs::write(&gate, "").unwrap();
		until("its end", || ended.exists());
		until("b to hold it", || {
			b.json(&["jobs"])
				.as_array()
				.unwrap()
				.iter()
				.any(|j| j["state"] == "held")
		});
		if restart {
			super::keepers::crash(&b);
			b.start();
		}
		a.start();
		let o = wait(&a, &[&id]);
		assert_eq!(o.code, Some(3), "{}{}", o.stdout, o.stderr);
		until("the last copy", || held(&a, &id) == ["5\n"]);
	}
}

/// The copies go on when the daemons of both nodes are killed and started again.
#[test]
fn copies_go_on_after_a_restart_of_the_daemons() {
	let root = scratch();
	let (a, b) = pair(root.path(), soon);
	let _stop = Stopping(vec![&a, &b]);
	let p = Paths::from_home(&a.home);
	let mut c = Config::load(&p).unwrap();
	soon(&mut c);
	c.save(&p).unwrap();
	start(&a, &b);
	resumes(&a, &["b"]);
	let ws = a.path("ws");
	std::fs::create_dir(&ws).unwrap();
	let gate = root.path().join("gate");
	let script = format!(
		"cd \"$SC_CHECKPOINT\"; echo 1 > n; {}; echo 2 > new; mv new n; while :; do sleep 0.1; done",
		hold(&gate)
	);
	let ids = ["a", "b"].map(|on| {
		let args = ["--checkpoint", "--on", on, "--no-inputs", "--", "sh", "-c", &script];
		detach(&a, &ws, &args)
	});
	until("the first copies", || ids.iter().all(|id| held(&a, id) == ["1\n"]));
	super::keepers::crash(&a);
	super::keepers::crash(&b);
	b.start();
	a.start();
	std::fs::write(&gate, "").unwrap();
	until("the next copies", || ids.iter().all(|id| held(&a, id) == ["2\n"]));
	for id in &ids {
		assert_eq!(listed(&a, id)["attempt"], 1, "it never stopped");
		a.ok(&["cancel", id]);
	}
}

/// A sandboxed command may write in its folder, and a node that takes no checkpoints is left out with the reason.
#[test]
fn a_sandbox_has_the_folder_and_a_node_may_take_no_checkpoints() {
	let root = scratch();
	let (a, b) = pair(root.path(), |c| {
		c.jobs.sandbox = sc_config::SandboxMode::Always;
		c.sandbox.backend = sc_config::SandboxBackend::Bwrap;
	});
	let _stop = Stopping(vec![&a, &b]);
	start(&a, &b);
	resumes(&a, &["b"]);
	let ws = a.path("ws");
	std::fs::create_dir(&ws).unwrap();
	let caps = || b.json(&["nodes"]).to_string();
	if caps().contains("\"id\":\"sandbox/bwrap\"") {
		let args = [
			"--checkpoint",
			"--on",
			"b",
			"--no-inputs",
			"--",
			"echo 5 > $SC_CHECKPOINT/n; exit 3",
		];
		let id = detach(&a, &ws, &args);
		let o = wait(&a, &[&id]);
		if a.ok(&["jobs", "log", &id]).stdout.contains("bwrap:") || o.stdout.contains("sandbox") {
			eprintln!("skipped: bwrap does not work here");
		} else {
			assert_eq!(o.code, Some(3), "{}{}", o.stdout, o.stderr);
			assert_eq!(held(&a, &id), ["5\n"]);
		}
	} else {
		eprintln!("skipped: bwrap is missing");
	}
	b.ok(&["config", "set", "jobs.checkpoint_max_mb", "0"]);
	let try_b = || {
		let args = [
			"run",
			"--detach",
			"--checkpoint",
			"--on",
			"b",
			"--queue",
			"1",
			"--no-inputs",
			"--",
			"true",
		];
		let id = a.sc_in(&ws, &args).stdout.trim().to_string();
		let o = wait(&a, &[&id]);
		format!("{}{}", o.stdout, o.stderr)
	};
	until("b to be left out", || {
		try_b().contains("takes no jobs with a checkpoint")
	});
	a.ok(&["config", "set", "jobs.checkpoint_max_mb", "0"]);
	let o = a.sc_in(&ws, &["run", "--detach", "--checkpoint", "--", "true"]);
	assert!(
		o.code != Some(0) && o.stderr.contains("jobs.checkpoint_max_mb is 0"),
		"{}",
		o.stderr
	);
}
