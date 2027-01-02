//! When the daemon fails (DESIGN.md): faults injected into a real daemon, one that dies, and damaged state files.

use super::settings::{pair, start};
use super::*;

/// The next pass of node `n`'s daemon over `point` panics.
pub(super) fn fault(n: &Node, point: &str) {
	std::fs::create_dir_all(n.path("faults")).unwrap();
	std::fs::write(n.path("faults").join(point), "").unwrap();
}

/// Ids of `n`'s processes: its daemon, and the parent that starts it again.
fn pids(n: &Node) -> Vec<u32> {
	let mut p = procs(&n.home);
	p.sort_unstable();
	p
}

/// The one of `n`'s processes that holds its socket, by what it is: the other's child.
#[cfg(target_os = "linux")]
fn daemon(n: &Node) -> Option<u32> {
	let all = pids(n);
	all.iter().copied().find(|p| {
		std::fs::read_to_string(format!("/proc/{p}/stat")).is_ok_and(|s| {
			let ppid = s
				.rsplit(')')
				.next()
				.and_then(|r| r.split_whitespace().nth(1)?.parse().ok());
			ppid.is_some_and(|pp: u32| all.contains(&pp))
		})
	})
}

#[test]
fn a_panic_ends_one_job_one_request_or_one_link_and_nothing_else() {
	let root = scratch();
	let (a, b) = pair(root.path(), |c| {
		c.jobs.max_jobs = Some(3);
	});
	let _stop = Stopping(vec![&a, &b]);
	start(&a, &b);
	let before = pids(&b);
	// Two folders: jobs of one wait for each other.
	let (ws, ws2) = (a.path("ws"), a.path("ws2"));
	std::fs::create_dir(&ws).unwrap();
	std::fs::create_dir(&ws2).unwrap();
	let gate = a.path("go");
	// Silent until then: the fault is in a job's output.
	let other = format!("while [ ! -e '{}' ]; do sleep 0.1; done; echo fine", gate.display());
	std::thread::scope(|s| {
		let other = s.spawn(|| {
			let mut c = a.command(&["run", "--on", "b", "--", "sh", "-c", &other], false);
			c.current_dir(&ws2);
			finish(c, "", 4 * WAIT)
		});
		until("the other job to run", || b.json(&["status"])["running_jobs"] == 1);

		fault(&b, "job");
		let o = a.sc_in(&ws, &["run", "--on", "b", "--", "sh", "-c", "echo hi; sleep 1000"]);
		assert_ne!(o.code, Some(0));
		assert!(
			o.stderr.contains("internal fault: a test's fault in job"),
			"{}",
			o.stderr
		);
		until("its place to be free", || b.json(&["status"])["running_jobs"] == 1);

		// The same on the side that asked: the command must not go on for nobody.
		fault(&a, "asking");
		let o = a.sc_in(&ws, &["run", "--on", "b", "--", "sh", "-c", "echo hi; sleep 1000"]);
		assert!(
			o.code != Some(0) && o.stderr.contains("a test's fault in asking"),
			"{}",
			o.stderr
		);
		until("its command to end", || b.json(&["status"])["running_jobs"] == 1);

		fault(&b, "api");
		let o = b.sc(&["status"]);
		assert!(o.code != Some(0) && o.stderr.contains("internal fault"), "{}", o.stderr);

		let faults = || b.json(&["status"])["failures"]["faults"].as_array().map_or(0, Vec::len);
		fault(&b, "link");
		until("the link to fail", || faults() == 3);
		until("the link to come back", || a.links() == ["b"] && b.links() == ["a"]);

		std::fs::write(&gate, "").unwrap();
		let o = other.join().unwrap();
		assert_eq!(
			(o.code, o.stdout.as_str()),
			(Some(0), "fine\n"),
			"the other job went on: {}",
			o.stderr
		);
	});
	let o = a.sc_in(&ws, &["run", "--on", "b", "--", "echo", "again"]);
	assert_eq!(o.stdout, "again\n", "{}", o.stderr);
	let now = pids(&b);
	let kept = before.iter().filter(|p| now.contains(p)).count();
	assert_eq!(
		kept, 2,
		"the same daemon and parent; the process of the link is a new one"
	);
	assert!(b.ok(&["status"]).stdout.contains("a part of this daemon failed"));
}

#[cfg(target_os = "linux")]
#[test]
fn a_daemon_that_fails_starts_again_and_says_why_and_what_was_lost() {
	let root = scratch();
	let a = alone(root.path());
	a.start();
	let _stops = Stops(&a);
	let ws = a.path("ws");
	std::fs::create_dir(&ws).unwrap();
	let old = daemon(&a).expect("a daemon under its parent");
	std::thread::scope(|s| {
		let _run = s.spawn(|| a.sc_in(&ws, &["run", "--", "sleep", "20"]));
		until("the daemon to keep a record of the job", || {
			std::fs::read_to_string(a.path("state/daemon.run.json")).is_ok_and(|r| r.contains("from a, on a"))
		});
		fault(&a, "vital");
		a.sc(&["status"]);
		until("another daemon", || daemon(&a).is_some_and(|p| p != old));
		until("it to answer", || a.sc(&["status"]).code == Some(0));
	});
	let c = a.json(&["status"])["failures"]["crash"].clone();
	let why = c["why"].as_str().unwrap();
	assert!(
		why.contains("a test's fault in vital") && why.contains("the local API"),
		"{c}"
	);
	assert_eq!(
		(c["lost"].as_array().map(Vec::len), &c["times"]),
		(Some(1), &json!(1)),
		"{c}"
	);
	assert!(a.sc(&["doctor"]).stdout.contains("ended uncleanly"));

	// Killed from outside: nothing in it could say why, its parent does.
	let old = daemon(&a).unwrap();
	kill(old);
	until("a third daemon", || daemon(&a).is_some_and(|p| p != old));
	until("it to answer", || a.sc(&["status"]).code == Some(0));
	let c = a.json(&["status"])["failures"]["crash"].clone();
	assert!(
		c["why"].as_str().unwrap().contains("signal 9") && c["times"] == 2,
		"{c}"
	);

	// Stopped in the pause before the next one, or just after it: none stays.
	kill(daemon(&a).unwrap());
	let o = a.sc(&["daemon", "--stop"]);
	assert_eq!(o.code, Some(0), "{}{}", o.stdout, o.stderr);
	until("nothing to run", || procs(&a.home).is_empty());
}

#[test]
fn no_damaged_state_file_stops_a_start() {
	use std::os::unix::fs::PermissionsExt;
	let root = scratch();
	let a = alone(root.path());
	let _stops = Stops(&a);
	a.start();
	a.ok(&["daemon", "--stop"]);
	let id = "0123456789abcdef0123456789abcdef";
	let paths = Paths::from_home(&a.home);
	let (state, key) = (paths.state_dir.clone(), paths.prekeys().join("1.key"));
	let files = [
		key.to_str().unwrap(),
		"seen.jsonl",
		"inbox.jsonl",
		"outbox.jsonl",
		"jobs.jsonl",
		"notes.jsonl",
		"stash.jsonl",
		"mirrors.json",
		"introduced.txt",
		"last-crash.json",
		"daemon.run.json",
		"handoff/follow.json",
		"handoff/awaited.json",
		&format!("running/{id}.cbor"),
		&format!("detached/{id}/request.json"),
		&format!("detached/{id}/items.jsonl"),
	];
	let noise: Vec<u8> = (0..4096u32).map(|i| (i.wrapping_mul(2654435761) >> 13) as u8).collect();
	let damages: [(&str, &[u8], u32); 6] = [
		("empty", b"", 0o600),
		("cut short", b"{\"id\":\"01", 0o600),
		("noise", &noise, 0o600),
		("zeroes", &[0; 512], 0o600),
		("another shape", b"[{\"id\":5},null]\n", 0o600),
		("unreadable", b"{}\n", 0o000),
	];
	for (how, bytes, mode) in damages {
		for f in files {
			let p = state.join(f);
			std::fs::create_dir_all(p.parent().unwrap()).unwrap();
			let _ = std::fs::remove_file(&p);
			std::fs::write(&p, bytes).unwrap();
			std::fs::set_permissions(&p, std::fs::Permissions::from_mode(mode)).unwrap();
		}
		std::fs::set_permissions(state.join("daemon.lock"), std::fs::Permissions::from_mode(mode)).unwrap();
		let o = a.sc(&["daemon", "--detach"]);
		assert_eq!(o.code, Some(0), "{how}: {}{}", o.stdout, o.stderr);
		let s = a.json(&["status"]);
		if how == "noise" {
			let named = s["failures"]["damaged"].to_string();
			for f in ["inbox.jsonl.", "mirrors.json.", "1.key.", "follow.json."] {
				assert!(named.contains(f), "{f}: {named}");
			}
			let kept = std::fs::read_dir(state.join("damaged")).unwrap().flatten();
			let inbox = kept
				.map(|e| e.path())
				.find(|p| p.to_string_lossy().contains("inbox.jsonl.") && std::fs::read(p).unwrap() == noise);
			assert!(inbox.is_some(), "kept as it was");
		}
		a.ok(&["inbox"]);
		a.ok(&["jobs"]);
		let o = a.sc(&["daemon", "--stop"]);
		assert_eq!(o.code, Some(0), "{how}: {}", o.stderr);
	}
	assert!(!state.join("daemon.run.json").exists(), "a clean end");
}

#[cfg(target_os = "linux")]
#[test]
fn doctor_warns_about_a_unit_older_than_the_shipped_one() {
	let root = scratch();
	let a = alone(root.path());
	a.start();
	let _stops = Stops(&a);
	let unit = a.path(".config/systemd/user/shared-compute.service");
	std::fs::create_dir_all(unit.parent().unwrap()).unwrap();
	let shipped = include_str!("../../../../packaging/systemd/shared-compute.service");
	let warned = || a.sc(&["doctor"]).stdout.contains("--autostart systemd");
	std::fs::write(&unit, shipped).unwrap();
	assert!(!warned());
	std::fs::write(&unit, shipped.split_once('\n').unwrap().1).unwrap();
	assert!(warned());
}
