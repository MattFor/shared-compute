//! Detached jobs outlive the daemon that runs them (DESIGN.md, Jobs, Keepers): a asks, b runs.

use super::detached::{detach, hold, lines, listed, record, resumes, wait};
use super::settings::{pair, start};
use super::*;

/// A process as it was when it was noted: its id and its start time.
struct Seen(u32, String);

impl Seen {
	fn of(pid: u32) -> Option<Self> {
		let stat = std::fs::read_to_string(format!("/proc/{pid}/stat")).ok()?;
		// After the name, which may hold anything: the state is field 3, the start time field 22.
		let start = stat.rsplit_once(") ")?.1.split(' ').nth(19)?.to_string();
		Some(Self(pid, start))
	}

	fn runs(&self) -> bool {
		Self::of(self.0).is_some_and(|s| s.1 == self.1)
	}

	fn kill(&self) {
		if self.runs() {
			kill(self.0);
		}
	}
}

/// The processes of `n` that are its keepers, or the others.
fn seen(n: &Node, keepers: bool) -> Vec<Seen> {
	procs(&n.home)
		.into_iter()
		.filter(|p| {
			let line = std::fs::read(format!("/proc/{p}/cmdline")).unwrap_or_default();
			(line.split(|b| *b == 0).nth(1) == Some(b"keep")) == keepers
		})
		.filter_map(Seen::of)
		.collect()
}

/// `kill -9` of the daemon of `n`, and of the links to it, but not of its keepers.
pub(super) fn crash(n: &Node) {
	let old = seen(n, false);
	assert!(!old.is_empty(), "{} runs no daemon", n.name);
	old.iter().for_each(Seen::kill);
	let lock = Paths::from_home(&n.home).lock();
	until("the daemon to die", || {
		old.iter().all(|p| !p.runs()) && std::fs::File::open(&lock).map_or(true, |f| f.try_lock().is_ok())
	});
}

/// A job that writes the numbers up to `n` all the time, waits for `gate` at `n / 2`, and brings back a file.
fn numbers(n: u32, gate: &Path, ran: &Path) -> String {
	format!(
		"echo x >> '{}'; i=0; while [ $i -lt {n} ]; do i=$((i+1)); echo $i; [ $i != {} ] || {{ {}; }}; done; \
		 echo \"made $i\" > out.txt; exit 3",
		ran.display(),
		n / 2,
		hold(gate)
	)
}

fn counted(log: &str, n: u32) {
	let want: Vec<String> = (1..=n).map(|i| i.to_string()).collect();
	let got: Vec<&str> = log.lines().collect();
	let differ = got.iter().zip(&want).position(|(a, b)| a != b);
	assert!(
		got.len() == want.len() && differ.is_none(),
		"{} lines, {differ:?}",
		got.len()
	);
}

/// What a job does while nobody runs its daemon.
#[derive(Clone, Copy, PartialEq)]
enum Meanwhile {
	Runs,
	Ends,
}

/// The daemon of b, or both, die by `kill -9` in the middle of a job that writes all the time.
fn outlives(meanwhile: Meanwhile, both: bool) {
	let root = scratch();
	let (a, b) = pair(root.path(), |c| c.jobs.max_jobs = Some(1));
	let _stop = Stopping(vec![&a, &b]);
	start(&a, &b);
	resumes(&a, &["b"]);
	let (ws, gate, ran) = (a.path("ws"), root.path().join("gate"), root.path().join("ran"));
	std::fs::create_dir(&ws).unwrap();
	let n = 6000;
	let id = detach(
		&a,
		&ws,
		&[
			"--on",
			"b",
			"--out",
			"out.txt",
			"--",
			"sh",
			"-c",
			&numbers(n, &gate, &ran),
		],
	);
	until("half of its output", || {
		a.ok(&["jobs", "log", &id]).stdout.lines().count() as u32 == n / 2
	});
	assert_eq!(seen(&b, true).len(), 1, "one keeper");
	// A link of a starts b's daemon again, so a goes first where nobody may.
	if both || meanwhile == Meanwhile::Ends {
		crash(&a);
	}
	crash(&b);
	let end = b.path(&format!("state/spool/{id}/end"));
	if meanwhile == Meanwhile::Ends {
		std::fs::write(&gate, "").unwrap();
		until("the job to end", || end.exists() || ends(&b) == 1);
		assert!(seen(&b, false).is_empty(), "no daemon runs");
	}
	b.start();
	if both || meanwhile == Meanwhile::Ends {
		a.start();
	}
	std::fs::write(&gate, "").unwrap();
	let o = wait(&a, &[&id]);
	assert_eq!(o.code, Some(3), "{}{}", o.stdout, o.stderr);
	counted(&a.ok(&["jobs", "log", &id]).stdout, n);
	assert_eq!(
		std::fs::read_to_string(ws.join("out.txt")).unwrap(),
		format!("made {n}\n")
	);
	assert_eq!(lines(&ran).len(), 1, "it ran once");
	assert_eq!(listed(&a, &id)["attempt"], 1, "no retry was used");
	until("b to clear up", || spools(&b).is_empty() && seen(&b, true).is_empty());
}

/// The executor's daemon dies while it sends the results: the next one sends them whole.
#[test]
fn results_on_their_way_arrive_after_a_kill() {
	let root = scratch();
	let (a, b) = pair(root.path(), |_| ());
	let _stop = Stopping(vec![&a, &b]);
	start(&a, &b);
	resumes(&a, &["b"]);
	let (ws, ran) = (a.path("ws"), root.path().join("ran"));
	std::fs::create_dir(&ws).unwrap();
	let script = format!(
		"echo x >> '{}'; head -c 30000000 /dev/urandom > big; cksum < big; echo small > small",
		ran.display()
	);
	let args = ["--on", "b", "--out", "big", "--out", "small", "--", "sh", "-c", &script];
	let id = detach(&a, &ws, &args);
	until("b to send results", || {
		let jobs = b.json(&["jobs"]);
		jobs.as_array().unwrap().iter().any(|j| j["state"] == "returning")
	});
	crash(&b);
	b.start();
	let o = wait(&a, &[&id]);
	assert_eq!(o.code, Some(0), "{}{}", o.stdout, o.stderr);
	let sum = Command::new("cksum")
		.stdin(std::fs::File::open(ws.join("big")).unwrap())
		.output()
		.unwrap();
	assert_eq!(lossy(sum.stdout), a.ok(&["jobs", "log", &id]).stdout);
	assert_eq!(std::fs::read_to_string(ws.join("small")).unwrap(), "small\n");
	assert_eq!(lines(&ran).len(), 1, "it ran once");
}

/// The folders of jobs in the spool of `n`.
fn spools(n: &Node) -> Vec<PathBuf> {
	std::fs::read_dir(n.path("state/spool"))
		.into_iter()
		.flatten()
		.map(|e| e.unwrap().path())
		.filter(|p| p.is_dir())
		.collect()
}

/// How many of them ended.
fn ends(n: &Node) -> usize {
	spools(n).iter().filter(|p| p.join("end").exists()).count()
}

#[test]
fn a_job_goes_on_when_its_daemon_is_killed() {
	outlives(Meanwhile::Runs, false);
}

#[test]
fn a_job_that_ends_while_no_daemon_runs_is_delivered() {
	outlives(Meanwhile::Ends, false);
}

#[test]
fn a_job_goes_on_when_both_daemons_are_killed() {
	outlives(Meanwhile::Runs, true);
}

/// The jobs that a new daemon takes over hold their slots: a new one waits for them.
#[test]
fn jobs_taken_over_keep_their_slots() {
	let root = scratch();
	let (a, b) = pair(root.path(), |c| c.jobs.max_jobs = Some(2));
	let _stop = Stopping(vec![&a, &b]);
	start(&a, &b);
	resumes(&a, &["b"]);
	let (ws, gate) = (a.path("ws"), root.path().join("gate"));
	std::fs::create_dir(&ws).unwrap();
	let args = ["--on", "b", "--no-inputs", "--no-return", "--", "sh", "-c"];
	let job = |script: &str| detach(&a, &ws, &[&args[..], &[script]].concat());
	let first: Vec<String> = (0..2).map(|i| job(&format!("echo {i}; {}", hold(&gate)))).collect();
	until("both to run", || {
		first.iter().all(|id| !a.ok(&["jobs", "log", id]).stdout.is_empty())
	});
	crash(&b);
	b.start();
	let busy = || {
		let v = b.json(&["nodes"]);
		v.as_array()
			.unwrap()
			.iter()
			.find(|n| n["info"]["name"] == "b")
			.map(|n| n["info"]["slots"].clone())
	};
	until("b to say that it is full", || {
		busy().is_some_and(|s| s["busy"] == 2 && s["max"] == 2)
	});
	let late = root.path().join("late");
	// Not detached: its origin hands it over at once, and b queues it.
	let touch = format!("touch '{}'", late.display());
	until("a to see b", || a.online().contains(&"b".to_string()));
	let mut c = a.command(
		&[
			"run",
			"--queue",
			"60",
			"--on",
			"b",
			"--no-inputs",
			"--no-return",
			"--",
			&touch,
		],
		false,
	);
	let third = std::thread::spawn(move || {
		c.current_dir(ws);
		finish(c, "", 2 * WAIT)
	});
	until("b to have the third job", || {
		b.json(&["jobs"])
			.as_array()
			.unwrap()
			.iter()
			.any(|j| j["state"] == "queued")
	});
	assert!(!late.exists(), "it started past the slots");
	std::fs::write(&gate, "").unwrap();
	for id in &first {
		let o = wait(&a, &[id]);
		assert_eq!(o.code, Some(0), "{}{}", o.stdout, o.stderr);
	}
	let o = third.join().unwrap();
	assert!(o.code == Some(0) && late.exists(), "{}{}", o.stdout, o.stderr);
}

/// A job on the node itself goes on when its daemon is stopped or killed; a cancel of the next daemon ends it.
#[test]
fn a_job_on_the_node_itself_outlives_its_daemon() {
	let root = scratch();
	let a = alone(root.path());
	a.start();
	let _stop = Stops(&a);
	let (ws, gate, ran) = (a.path("ws"), root.path().join("gate"), root.path().join("ran"));
	std::fs::create_dir(&ws).unwrap();
	let n = 2000;
	let id = detach(&a, &ws, &["--", "sh", "-c", &numbers(n, &gate, &ran)]);
	let endless = detach(&a, &ws, &["--no-inputs", "--", "echo $$; while :; do sleep 0.1; done"]);
	let log = |id: &str| a.ok(&["jobs", "log", id]).stdout;
	until("half of its output", || log(&id).lines().count() as u32 == n / 2);
	until("the other to run", || !log(&endless).is_empty());
	let shell = Seen::of(log(&endless).trim().parse().unwrap()).unwrap();
	crash(&a);
	a.start();
	until("both to be taken up", || {
		[&id, &endless].iter().all(|id| listed(&a, id)["state"] == "running")
	});
	let o = a.sc(&["daemon", "--stop"]);
	assert!(o.code == Some(0) && !o.stderr.contains("cancels"), "{}", o.stderr);
	until("the daemon to exit", || seen(&a, false).is_empty());
	assert!(shell.runs() && seen(&a, true).len() == 2, "both go on");
	std::fs::write(&gate, "").unwrap();
	until("one to end", || ends(&a) == 1);
	a.start();
	let o = wait(&a, &[&id]);
	assert_eq!(o.code, Some(3), "{}{}", o.stdout, o.stderr);
	counted(&log(&id), n);
	assert_eq!(lines(&ran).len(), 1, "it ran once");
	a.ok(&["cancel", &endless]);
	until("the other to end", || !shell.runs() && seen(&a, true).is_empty());
	until("its folder to go", || spools(&a).is_empty());
}

/// Without a daemon `--stop` still frees the machine of other nodes' jobs, and leaves its own.
#[test]
fn a_stop_without_a_daemon_ends_the_jobs_of_other_nodes() {
	let root = scratch();
	let (a, b) = pair(root.path(), |c| c.jobs.max_jobs = Some(2));
	let _stop = Stopping(vec![&a, &b]);
	start(&a, &b);
	resumes(&a, &["b"]);
	let job = |n: &Node, to: &[&str]| {
		let pid = root.path().join(format!("{}.pid", n.name));
		let line = format!(
			"echo $$ > '{0}.new'; mv '{0}.new' '{0}'; while :; do sleep 0.1; done",
			pid.display()
		);
		let ws = n.path("ws");
		std::fs::create_dir(&ws).unwrap();
		detach(n, &ws, &[to, &["--no-inputs", "--", &line]].concat());
		until("the job to run", || pid.exists());
		Seen::of(std::fs::read_to_string(&pid).unwrap().trim().parse().unwrap()).unwrap()
	};
	let (theirs, own) = (job(&a, &["--on", "b"]), job(&b, &["--on", "b"]));
	// A link of a would start b's daemon again.
	crash(&a);
	crash(&b);
	assert!(theirs.runs() && own.runs());
	let o = b.sc(&["daemon", "--stop"]);
	assert!(
		o.stdout.contains("not running") && o.stderr.contains("of another node"),
		"{}{}",
		o.stdout,
		o.stderr
	);
	until("their job to end", || !theirs.runs());
	assert!(own.runs(), "its own goes on");
	own.kill();
}

/// A job whose keeper dies is lost: its processes are ended, and it runs again when it may.
#[test]
fn a_job_is_lost_with_its_keeper() {
	let root = scratch();
	let a = alone(root.path());
	a.start();
	let _stop = Stops(&a);
	let (ws, ran) = (a.path("ws"), root.path().join("ran"));
	std::fs::create_dir(&ws).unwrap();
	let script = format!(
		"echo x >> '{0}'; echo $$; [ $(wc -l < '{0}') = 2 ] || while :; do sleep 0.1; done",
		ran.display()
	);
	let id = detach(&a, &ws, &["--retries", "1", "--", "sh", "-c", &script]);
	let log = || a.ok(&["jobs", "log", &id]).stdout;
	until("it to run", || !log().is_empty());
	let shell = Seen::of(log().lines().last().unwrap().parse().unwrap()).unwrap();
	seen(&a, true).iter().for_each(Seen::kill);
	until("its processes to end", || !shell.runs());
	let o = wait(&a, &[&id]);
	assert_eq!(o.code, Some(0), "{}{}", o.stdout, o.stderr);
	assert_eq!(listed(&a, &id)["attempt"], 2);
}

/// The daemons of both nodes of an array die in the middle of it: each item runs once and is whole. One that was taken
/// but did not begin is a lost run, so there are retries.
#[test]
fn an_array_outlives_the_daemons_of_its_nodes() {
	const ITEMS: usize = 50;
	let root = scratch();
	let (a, b) = pair(root.path(), |c| c.jobs.max_jobs = Some(4));
	let p = Paths::from_home(&a.home);
	let mut c = Config::load(&p).unwrap();
	c.jobs.max_jobs = Some(4);
	c.save(&p).unwrap();
	let _stop = Stopping(vec![&a, &b]);
	start(&a, &b);
	resumes(&a, &["b"]);
	let (ws, ran) = (a.path("ws"), root.path().join("ran"));
	std::fs::create_dir(&ws).unwrap();
	let script = format!(
		"echo \"$SC_ITEM\" >> '{}'; for i in 1 2 3 4 5 6 7 8 9 10; do echo \"$SC_ITEM-$i\"; sleep 0.1; done",
		ran.display()
	);
	let count = ITEMS.to_string();
	let id = detach(
		&a,
		&ws,
		&[
			"--array",
			&count,
			"--parallel",
			"8",
			"--no-inputs",
			"--no-return",
			"--",
			"sh",
			"-c",
			&script,
		],
	);
	until("a quarter to begin", || lines(&ran).len() >= ITEMS / 4);
	crash(&b);
	crash(&a);
	b.start();
	a.start();
	let o = wait(&a, &[&id]);
	assert_eq!(o.code, Some(0), "{}{}{}", o.stdout, o.stderr, record(&a, &id));
	let log = a.ok(&["jobs", "log", &id]).stdout;
	let mut began: Vec<usize> = lines(&ran).iter().map(|l| l.parse().unwrap()).collect();
	began.sort_unstable();
	assert_eq!(began, (0..ITEMS).collect::<Vec<_>>(), "each item once");
	for i in 0..ITEMS {
		let got: Vec<&str> = log
			.lines()
			.filter(|l| l.split_once('-').is_some_and(|l| l.0 == i.to_string()))
			.collect();
		let want: Vec<String> = (1..=10).map(|n| format!("{i}-{n}")).collect();
		assert_eq!(got, want, "item {i}");
	}
}

/// A fault in the daemon's half of a job ends that half only, where the job came from another node and where not.
#[test]
fn a_fault_in_the_daemon_does_not_end_a_kept_job() {
	let root = scratch();
	let (a, b) = pair(root.path(), |_| ());
	let _stop = Stopping(vec![&a, &b]);
	start(&a, &b);
	resumes(&a, &["b"]);
	for on in [&b, &a] {
		let of = |name: &str| root.path().join(format!("{name}-{}", on.name));
		let (ws, gate, ran) = (of("ws"), of("gate"), of("ran"));
		std::fs::create_dir(&ws).unwrap();
		let n = 2000;
		let args = [
			"--on",
			on.name,
			"--out",
			"out.txt",
			"--",
			"sh",
			"-c",
			&numbers(n, &gate, &ran),
		];
		let id = detach(&a, &ws, &args);
		until("half of its output", || {
			a.ok(&["jobs", "log", &id]).stdout.lines().count() as u32 == n / 2
		});
		super::failure::fault(on, "follow");
		std::fs::write(&gate, "").unwrap();
		until("the fault", || !on.path("faults/follow").exists());
		let o = wait(&a, &[&id]);
		assert_eq!(o.code, Some(3), "{}: {}{}", on.name, o.stdout, o.stderr);
		counted(&a.ok(&["jobs", "log", &id]).stdout, n);
		assert_eq!(
			std::fs::read_to_string(ws.join("out.txt")).unwrap(),
			format!("made {n}\n")
		);
		assert_eq!(lines(&ran).len(), 1, "it ran once");
		assert!(
			on.json(&["status"])["failures"]["faults"]
				.to_string()
				.contains("follow")
		);
	}
}

/// A job without files has its folder until its end, also past a daemon that stops in good order, and its results wait
/// there for an origin that is away.
#[test]
fn a_job_keeps_its_own_folder_past_a_restart() {
	let root = scratch();
	let (a, b) = pair(root.path(), |_| ());
	let _stop = Stopping(vec![&a, &b]);
	start(&a, &b);
	resumes(&a, &["b"]);
	let (ws, gate) = (a.path("ws"), root.path().join("gate"));
	std::fs::create_dir(&ws).unwrap();
	let script = format!("echo first > one; echo go; {}; cat one > two", hold(&gate));
	let args = ["--on", "b", "--no-inputs", "--out", "two", "--", "sh", "-c", &script];
	let id = detach(&a, &ws, &args);
	until("it to run", || a.ok(&["jobs", "log", &id]).stdout == "go\n");
	let o = b.sc(&["daemon", "--restart"]);
	assert!(o.code == Some(0) && !o.stderr.contains("cancels"), "{}", o.stderr);
	crash(&a);
	std::fs::write(&gate, "").unwrap();
	until("b to hold it", || {
		let jobs = b.json(&["jobs"]);
		jobs.as_array().unwrap().iter().any(|j| j["state"] == "held")
	});
	b.ok(&["daemon", "--restart"]);
	a.start();
	let o = wait(&a, &[&id]);
	assert_eq!(o.code, Some(0), "{}{}", o.stdout, o.stderr);
	assert_eq!(std::fs::read_to_string(ws.join("two")).unwrap(), "first\n");
	let left = || {
		let all = std::fs::read_dir(b.path("cache/ws")).into_iter().flatten().flatten();
		all.flat_map(|o| std::fs::read_dir(o.path()).into_iter().flatten().flatten())
			.any(|e| e.file_name().to_string_lossy().starts_with(".scratch-"))
	};
	until("its folder to go", || spools(&b).is_empty() && !left());
}

/// Daemons of executors killed again and again, in the middle of commands and between them: a command that began is
/// never lost and never runs twice. A job that was queued or took its inputs costs a retry.
#[test]
fn no_kill_of_an_executor_runs_an_item_twice() {
	const ITEMS: u32 = 60;
	let root = scratch();
	let (a, b) = pair(root.path(), |c| c.jobs.max_jobs = Some(2));
	let p = Paths::from_home(&a.home);
	let mut c = Config::load(&p).unwrap();
	c.jobs.max_jobs = Some(0);
	c.save(&p).unwrap();
	let _stop = Stopping(vec![&a, &b]);
	start(&a, &b);
	resumes(&a, &["b"]);
	let (ws, ran) = (a.path("ws"), root.path().join("ran"));
	std::fs::create_dir(&ws).unwrap();
	let script = format!("echo $SC_ITEM >> '{}'; echo one; sleep 0.2; echo two", ran.display());
	let id = detach(
		&a,
		&ws,
		&[
			"--array",
			"60",
			"--on",
			"b",
			"--no-inputs",
			"--no-return",
			"--",
			"sh",
			"-c",
			&script,
		],
	);
	// The pause before a dials again doubles each time.
	for _ in 0..3 {
		let n = lines(&ran).len();
		until("another item to run", || lines(&ran).len() > n || n == ITEMS as usize);
		crash(&b);
		b.start();
	}
	let o = wait(&a, &[&id]);
	let all = || a.sc(&["--json", "jobs", "wait", &id]).stdout;
	assert_eq!(o.code, Some(0), "{}{}{}", o.stdout, o.stderr, all());
	let mut ran: Vec<u32> = lines(&ran).iter().map(|l| l.parse().unwrap()).collect();
	ran.sort_unstable();
	assert_eq!(ran, (0..ITEMS).collect::<Vec<_>>(), "each item once");
	let log = a.ok(&["jobs", "log", &id]).stdout;
	let count = |l: &str| log.lines().filter(|x| *x == l).count() as u32;
	assert_eq!((count("one"), count("two")), (ITEMS, ITEMS));
}

/// A job in podman goes on too, and its container goes with its keeper.
#[test]
fn a_job_in_podman_outlives_its_daemon() {
	let root = scratch();
	let a = Node::lone(root.path(), |c| {
		c.sandbox.backend = sc_config::SandboxBackend::Podman;
		c.sandbox.image = "docker.io/library/busybox:latest".into();
		c.jobs.sandbox = sc_config::SandboxMode::Always;
	});
	let _stop = Stops(&a);
	a.ok(&["daemon", "--stop"]);
	// The node's HOME is its own folder: podman keeps its images under the real one.
	let data = std::env::var("XDG_DATA_HOME")
		.unwrap_or_else(|_| format!("{}/.local/share", std::env::var("HOME").unwrap_or_default()));
	let begin = || a.start_with_bus_and(&[("XDG_DATA_HOME", data.clone())]);
	begin();
	let ws = a.path("ws");
	std::fs::create_dir(&ws).unwrap();
	let script = "i=0; while [ $i -lt 400 ]; do i=$((i+1)); echo $i; [ $i != 200 ] || \
	              while [ ! -e gate ]; do sleep 0.1; done; done; echo made > out.txt; exit 3";
	let o = a.sc_in(&ws, &["run", "--detach", "--", script]);
	if o.code != Some(0) || a.ok(&["caps"]).stdout.lines().all(|l| !l.contains("sandbox/podman")) {
		eprintln!("skipped: podman does not work here: {}", o.stderr);
		return;
	}
	let id = o.stdout.trim().to_string();
	let box_of = |id: &str| {
		let o = Command::new("podman")
			.args([
				"ps",
				"-a",
				"--filter",
				&format!("name=^sc-{id}$"),
				"--format",
				"{{.ID}}",
			])
			.output()
			.unwrap();
		lossy(o.stdout).trim().to_string()
	};
	let log = |id: &str| a.ok(&["jobs", "log", id]).stdout;
	until("half of its output", || log(&id).lines().count() == 200);
	let first = box_of(&id);
	assert!(!first.is_empty(), "no container: {}", log(&id));
	crash(&a);
	begin();
	until("it to be taken up", || listed(&a, &id)["state"] == "running");
	assert_eq!(box_of(&id), first, "its container goes on");
	std::fs::write(ws.join("gate"), "").unwrap();
	let o = wait(&a, &[&id]);
	assert_eq!(o.code, Some(3), "{}{}", o.stdout, o.stderr);
	counted(&log(&id), 400);
	assert!(ws.join("out.txt").exists());
	until("its container to go", || box_of(&id).is_empty());

	// Without its keeper no one ends the command but the daemon, this one or the next.
	for restart in [false, true] {
		let id = detach(&a, &ws, &["--", "echo on; sleep 600"]);
		until("it to run", || !log(&id).is_empty());
		assert!(!box_of(&id).is_empty());
		let keepers = seen(&a, true);
		if restart {
			crash(&a);
		}
		keepers.iter().for_each(Seen::kill);
		if restart {
			begin();
		}
		until("its container to go", || box_of(&id).is_empty());
		assert_ne!(wait(&a, &[&id]).code, Some(0));
	}
	let id = detach(&a, &ws, &["--", "echo on; sleep 600"]);
	until("it to run", || !log(&id).is_empty());
	crash(&a);
	begin();
	a.ok(&["cancel", &id]);
	until("the cancelled one to go", || box_of(&id).is_empty());
}
