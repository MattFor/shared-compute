//! Jobs whose result is known (DESIGN.md, Jobs, Known results) over the mesh of `e2e.rs`: d asks, b runs.

use super::detached::{detach, folders, hold, lines, listed, resumes, wait};
use super::*;

/// Another folder of d with the same file as every other one.
fn copy(d: &Node, name: &str) -> PathBuf {
	let ws = d.path(name);
	std::fs::create_dir_all(&ws).unwrap();
	std::fs::write(ws.join("in.txt"), "one\n").unwrap();
	ws
}

#[test]
fn a_known_result_runs_nothing_and_a_changed_file_or_a_damaged_entry_runs_again() {
	let m = Mesh::new(|_, _| {});
	let d = m.node("d");
	let (_, marks) = folders(d);
	let ran = marks.join("ran");
	let script = format!(
		"echo ran >> '{}'; printf 'a\\033[1mb\\n'; echo err >&2; cat in.txt > out.txt; echo two > in.txt",
		ran.display()
	);
	let run = |ws: &Path, how: &[&str]| {
		let mut all = vec!["run", "--on", "b", "--out", "out.txt"];
		all.extend(how);
		all.extend(["--", "sh", "-c", &script]);
		let o = d.sc_in(ws, &all);
		assert_eq!(o.code, Some(0), "{}{}", o.stdout, o.stderr);
		assert_eq!(o.stdout, "a\x1b[1mb\n");
		assert!(o.stderr.contains("err\n"), "{}", o.stderr);
		let text = |f: &str| std::fs::read_to_string(ws.join(f)).unwrap();
		(o.stderr, text("out.txt"), text("in.txt"))
	};
	let n = || lines(&ran).len();

	let first = copy(d, "first");
	assert!(!run(&first, &["--cache"]).0.contains("nothing ran"));
	assert_eq!(d.json(&["jobs", "cache"]).as_array().unwrap().len(), 1);

	// Another worktree, and the next daemon.
	d.kill();
	d.start();
	resumes(d, &["b"]);
	let second = copy(d, "second");
	let (said, out, input) = run(&second, &["--cache=1h"]);
	assert!(said.contains("ago on b: nothing ran"), "{said}");
	assert_eq!((&out[..], &input[..], n()), ("one\n", "two\n", 1));

	let (said, out, _) = run(&second, &["--cache"]);
	assert!(!said.contains("nothing ran"), "its file changed: {said}");
	assert_eq!((&out[..], n()), ("two\n", 2));

	let (said, ..) = run(&copy(d, "plain"), &[]);
	assert_eq!(n(), 3, "without --cache it runs");
	let (again, ..) = run(&copy(d, "again"), &[]);
	assert!(
		again.contains("the same job ended with 0") && again.contains("--cache"),
		"{said}{again}"
	);
	assert_eq!(n(), 4);

	let id = detach(
		d,
		&copy(d, "detached"),
		&["--cache", "--on", "b", "--out", "out.txt", "--", "sh", "-c", &script],
	);
	assert_eq!(wait(d, &[&id]).code, Some(0));
	let j = listed(d, &id);
	assert!(j["note"].as_str().unwrap().contains("nothing ran"), "{j}");
	assert_eq!((&j["executor"], n()), (&json!("b"), 4), "{j}");
	assert!(d.ok(&["jobs", "log", &id]).stdout.contains("b\n"));
	assert_eq!(std::fs::read_to_string(d.path("detached/out.txt")).unwrap(), "one\n");

	let results = Paths::from_home(&d.home).results();
	for e in std::fs::read_dir(&results).unwrap() {
		std::fs::write(e.unwrap().path().join("out"), "other").unwrap();
	}
	let (said, ..) = run(&copy(d, "damaged"), &["--cache"]);
	assert!(!said.contains("nothing ran"), "{said}");
	assert_eq!(n(), 5);

	// What ran is counted, and each result that was known is not.
	until("the ledger", || {
		let all = d.json(&["usage", "--by", "node"]);
		all[0]["asked"][0]["jobs"] == n()
	});

	d.ok(&["jobs", "cache", "clear"]);
	assert_eq!(std::fs::read_dir(&results).unwrap().count(), 0);
}

/// The second caller gets all of the first one's job, also once the first is gone.
#[test]
fn the_same_job_is_followed_and_outlives_its_first_caller() {
	let m = Mesh::new(|_, _| {});
	let d = m.node("d");
	let (_, marks) = folders(d);
	let (ran, gate) = (marks.join("ran"), marks.join("gate"));
	let script = format!(
		"echo ran >> '{}'; echo first; {}; echo last; echo x > out.txt; exit 3",
		ran.display(),
		hold(&gate)
	);
	let start = |name: &str| {
		let ws = copy(d, name);
		let args = [
			"run", "--cache", "--on", "b", "--out", "out.txt", "--", "sh", "-c", &script,
		];
		let file = |end: &str| std::fs::File::create(marks.join(format!("{name}.{end}"))).unwrap();
		let mut c = d.command(&args, false);
		c.current_dir(ws)
			.stdin(Stdio::null())
			.stdout(file("out"))
			.stderr(file("err"));
		c.spawn().unwrap()
	};
	let out = |name: &str| std::fs::read_to_string(marks.join(format!("{name}.out"))).unwrap();
	let mut one = start("one");
	until("the first output", || out("one") == "first\n");
	let mut two = start("two");
	until("the same output", || out("two") == "first\n");
	let late = d.sc_in(
		&copy(d, "late"),
		&[
			"run",
			"--cache",
			"--timeout",
			"1",
			"--on",
			"b",
			"--out",
			"out.txt",
			"--",
			"sh",
			"-c",
			&script,
		],
	);
	assert!(
		late.stderr.contains("following it") && late.stderr.contains("timed out after 1 s"),
		"{}",
		late.stderr
	);
	one.kill().unwrap();
	one.wait().unwrap();
	std::fs::write(&gate, "").unwrap();
	assert_eq!(two.wait().unwrap().code(), Some(3));
	assert_eq!(out("two"), "first\nlast\n");
	assert!(d.path("two/out.txt").exists());
	assert_eq!(lines(&ran).len(), 1);
	let err = std::fs::read_to_string(marks.join("two.err")).unwrap();
	assert!(err.contains("following it"), "{err}");
	assert_eq!(d.json(&["jobs", "cache"]), json!([]), "a failure is not kept");
}

/// A job that runs in the folder itself: only what the command alone can have made is kept.
#[cfg(target_os = "linux")]
#[test]
fn a_job_in_place_is_kept_unless_the_folder_changed() {
	let tmp = scratch();
	let a = Node::lone(tmp.path(), |_| {});
	a.start();
	let _stop = Stops(&a);
	let run = |ws: &str, args: &[&str]| {
		let mut all = vec!["run", "--cache"];
		all.extend(args);
		let o = a.sc_in(&copy(&a, ws), &all);
		assert_eq!((o.code, &o.stdout[..]), (Some(0), "one\n"), "{}", o.stderr);
		o.stderr
	};
	let made = ["--out", "out.txt", "--", "sh", "-c", "cat in.txt; echo made > out.txt"];
	assert!(!run("one", &made).contains("result"));
	assert!(run("two", &made).contains("nothing ran"));
	assert_eq!(std::fs::read_to_string(a.path("two/out.txt")).unwrap(), "made\n");

	let left = ["--", "sh", "-c", "cat in.txt; echo made > new.txt"];
	for ws in ["three", "four"] {
		let said = run(ws, &left);
		assert!(
			said.contains("the result is not kept: files of the folder changed"),
			"{said}"
		);
	}
}
