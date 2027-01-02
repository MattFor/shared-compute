//! One job on several machines (DESIGN.md, Jobs, Several machines) over the mesh of `e2e.rs`: d asks; a, b and d run.

use super::detached::{detach, folders, hold, lines, listed, resumes, wait};
use super::*;

/// Every rank above 0 greets rank 0 through the port, which it only opens after a while, and has an answer.
const MEET: &str = r#"
import os, socket, sys, time
e = os.environ
rank, n = int(e["SC_RANK"]), int(e["SC_MACHINES"])
at = (e["SC_MASTER_ADDR"], int(e["SC_MASTER_PORT"]))
print(rank, n, e["SC_NODES"], len(e["SC_HOSTS"].split(",")), sys.argv[1], flush=True)
if rank == 0:
    time.sleep(1)
    s = socket.create_server(at)
    met = []
    for _ in range(n - 1):
        c, _ = s.accept()
        met.append(c.makefile().readline().strip())
        c.sendall(b"hello\n")
    print("met", *sorted(met))
else:
    c = socket.create_connection(at)
    c.sendall(b"%d\n" % rank)
    assert c.makefile().readline() == "hello\n"
open("out-%d.txt" % rank, "w").write(e["SC_NODES"])
"#;

fn python() -> bool {
	let has = Command::new("python3").arg("--version").output().is_ok();
	if !has {
		eprintln!("skipped: python3 is not installed");
	}
	has
}

/// Until d sees that `on` run such jobs.
fn joins(d: &Node, on: &[&str]) {
	resumes(d, on);
	until("the nodes to say job_together", || {
		let v = d.json(&["nodes"]);
		let has = |n: &Value| {
			n["info"]["features"]
				.as_array()
				.is_some_and(|f| f.contains(&json!("job_together")))
		};
		on.iter()
			.all(|on| v.as_array().unwrap().iter().any(|n| n["info"]["name"] == *on && has(n)))
	});
}

/// The line of each member, by rank.
fn members(d: &Node, id: &str) -> Vec<Value> {
	let o = d.sc(&["--json", "jobs", "wait", "--timeout", "0", id]);
	let all: Vec<Value> = serde_json::from_str(&o.stdout).unwrap();
	all.into_iter().filter(|j| j["batch"] == id).collect()
}

/// The node of each member once all run.
fn running(d: &Node, id: &str) -> Vec<String> {
	until("all members to run", || {
		let all = members(d, id);
		all.iter().all(|j| j["state"] == "running")
			&& (0..all.len()).all(|r| {
				let log = d.ok(&["jobs", "log", id, "--item", &r.to_string()]).stdout;
				log.contains("started")
			})
	});
	members(d, id)
		.iter()
		.map(|j| j["executor"].as_str().unwrap().to_string())
		.collect()
}

#[test]
fn the_ranks_start_together_and_reach_rank_0_on_any_network() {
	if !python() {
		return;
	}
	let m = Mesh::new(|_, _| {});
	let d = m.node("d");
	let (ws, _) = folders(d);
	joins(d, &["a", "b"]);
	let n = |n: &str| ["--machines".to_string(), n.to_string()];
	let o = d.sc_in(&ws, &["run", "--detach", "--machines", "4", "--", "true"]);
	assert!(
		o.code != Some(0) && o.stderr.contains("3 machines can take part, not 4") && o.stderr.contains("c: "),
		"{}",
		o.stderr
	);
	for count in ["3", "all"] {
		let [a, b] = n(count);
		let id = detach(
			d,
			&ws,
			&[&a, &b, "--out", "out-{}.txt", "--", "python3", "-c", MEET, "{}"],
		);
		let o = wait(d, &[&id]);
		assert_eq!(
			o.code,
			Some(0),
			"{}{}{}",
			o.stdout,
			o.stderr,
			d.ok(&["jobs", "log", &id]).stdout
		);
		let all = members(d, &id);
		let on: Vec<&str> = all.iter().map(|j| j["executor"].as_str().unwrap()).collect();
		let mut sorted = on.clone();
		sorted.sort_unstable();
		assert_eq!(sorted, ["a", "b", "d"], "each on a node of its own");
		for rank in 0..3 {
			let log = d.ok(&["jobs", "log", &id, "--item", &rank.to_string()]).stdout;
			let mut want = format!("{rank} 3 {} 3 {rank}\n", on.join(","));
			if rank == 0 {
				want.push_str("met 1 2\n");
			}
			assert_eq!(log, want);
			let out = ws.join(format!("out-{rank}.txt"));
			assert_eq!(std::fs::read_to_string(&out).unwrap(), on.join(","));
			std::fs::remove_file(out).unwrap();
		}
		let j = listed(d, &id);
		assert!(
			j["note"]
				.as_str()
				.unwrap()
				.contains(&format!("by rank: {}", on.join(", "))),
			"{j}"
		);
	}
}

#[test]
fn the_first_member_that_fails_ends_the_others() {
	let m = Mesh::new(|_, _| {});
	let d = m.node("d");
	let (ws, marks) = folders(d);
	joins(d, &["a", "b"]);
	let (gate, never) = (marks.join("gate"), marks.join("never"));
	let script = format!(
		"echo started; if [ $SC_RANK = 1 ]; then {}; exit 3; fi; {}",
		hold(&gate),
		hold(&never)
	);
	let id = detach(
		d,
		&ws,
		&["--machines", "3", "--retries", "2", "--", "sh", "-c", &script],
	);
	let on = running(d, &id);
	std::fs::write(&gate, "").unwrap();
	let o = wait(d, &[&id]);
	assert_eq!(o.code, Some(3), "{}{}", o.stdout, o.stderr);
	assert!(
		o.stdout.contains(&format!("rank 1 ({}) exited 3", on[1])),
		"{}",
		o.stdout
	);
	let states: Vec<Value> = members(d, &id).iter().map(|j| j["state"].clone()).collect();
	assert_eq!(
		states,
		["cancelled", "exited", "cancelled"],
		"no run after a failure of its own"
	);

	// A cancel of one is a cancel of all.
	let script = format!("echo started; {}", hold(&never));
	let id = detach(
		d,
		&ws,
		&["--machines", "2", "--retries", "2", "--", "sh", "-c", &script],
	);
	running(d, &id);
	d.ok(&["cancel", members(d, &id)[1]["job"].as_str().unwrap()]);
	assert_ne!(wait(d, &[&id]).code, Some(0));
	assert_eq!(listed(d, &id)["state"], "cancelled");

	// Two ranks change one file: what did not come back is said of the whole job.
	std::fs::write(ws.join("same.txt"), "before").unwrap();
	let script = "echo $SC_RANK > same.txt";
	let args = ["--machines", "2", "--out", "same.txt", "--", "sh", "-c", script];
	let id = detach(d, &ws, &args);
	let o = wait(d, &[&id]);
	assert_eq!(o.code, Some(0), "{}{}", o.stdout, o.stderr);
	let j = listed(d, &id);
	assert!(
		j["note"].as_str().unwrap().contains(": 1 files not brought back"),
		"{j}"
	);
}

#[test]
fn a_member_that_is_lost_starts_all_again_and_a_restart_of_the_origin_none() {
	let m = Mesh::new(|n, c| {
		(c.jobs.lost_after_s, c.jobs.checkpoint_s) = (2, 1);
		(c.jobs.orphan_grace_s, c.jobs.detach_grace_s) = (10, 60);
		if n.name == "d" {
			c.jobs.gather_s = 20;
		}
	});
	let d = m.node("d");
	let (ws, marks) = folders(d);
	joins(d, &["a", "b"]);
	let (gate, ran) = (marks.join("gate"), marks.join("ran"));
	let script = format!(
		"cd $SC_CHECKPOINT; echo $SC_RANK >> '{}'; echo started, $(cat at 2>/dev/null || echo new); \
		 echo rank $SC_RANK > at; {}",
		ran.display(),
		hold(&gate)
	);
	let id = detach(d, &ws, &["--machines", "2", "--checkpoint", "--", "sh", "-c", &script]);
	let on = running(d, &id);
	until("the checkpoint of each rank", || {
		members(d, &id).iter().all(|j| {
			let copy = format!("state/checkpoints/{}/list", j["job"].as_str().unwrap());
			d.path(&copy).exists()
		})
	});
	d.kill();
	d.start();
	until("the job to be taken up", || listed(d, &id)["state"] == "running");
	let here = on.iter().any(|n| n == "d");
	assert_eq!(
		lines(&ran).len(),
		2,
		"the restart of d began none again (rank on d: {here})"
	);
	let gone = on.iter().find(|n| *n != "d").unwrap();
	m.node(gone).kill();
	until("the second run", || lines(&ran).len() == 4);
	std::fs::write(&gate, "").unwrap();
	let o = wait(d, &[&id]);
	assert_eq!(o.code, Some(0), "{}{}", o.stdout, o.stderr);
	let all = members(d, &id);
	assert!(
		all.iter().all(|j| j["attempt"] == 2 && j["executor"] != **gone),
		"{all:?}"
	);
	for rank in 0..2 {
		let log = d.ok(&["jobs", "log", &id, "--item", &rank.to_string()]).stdout;
		assert!(
			log.starts_with("started, new\n") && log.contains(&format!("started, rank {rank}\n")),
			"each goes on with its own: {log}"
		);
	}
	let mut ranks = lines(&ran);
	ranks.sort_unstable();
	assert_eq!(ranks, ["0", "0", "1", "1"], "each rank ran twice");
}

#[test]
fn two_such_jobs_of_two_origins_both_end() {
	let m = Mesh::new(|n, c| {
		c.jobs.max_jobs = Some(u32::from(matches!(n.name, "a" | "b")));
		c.jobs.gather_s = 10;
	});
	let (b, d) = (m.node("b"), m.node("d"));
	joins(d, &["a", "b"]);
	joins(b, &["a"]);
	let (ws, _) = folders(d);
	let (other, _) = folders(b);
	let args = ["--machines", "2", "--", "sh", "-c", "echo started; sleep 1"];
	let both: Vec<(&Node, String)> = (0..2)
		.flat_map(|_| [(d, detach(d, &ws, &args)), (b, detach(b, &other, &args))])
		.collect();
	for (n, id) in both {
		let o = wait(n, &[&id]);
		assert_eq!(o.code, Some(0), "{}: {}{}", n.name, o.stdout, o.stderr);
	}
}
