//! Detached jobs outlive the daemon that runs them on Windows too (DESIGN.md, Jobs, Keepers): b asks, a runs.

use super::*;

/// The processes here whose command line `hit`s, each as its id and program.
fn running(hit: impl Fn(&str) -> bool) -> Vec<(u32, String)> {
	let mut s = sysinfo::System::new();
	let kind = sysinfo::ProcessRefreshKind::nothing()
		.with_cmd(sysinfo::UpdateKind::Always)
		.with_exe(sysinfo::UpdateKind::Always);
	s.refresh_processes_specifics(sysinfo::ProcessesToUpdate::All, true, kind);
	s.processes()
		.iter()
		.filter(|(_, p)| {
			let line: Vec<_> = p.cmd().iter().map(|a| a.to_string_lossy()).collect();
			hit(&line.join(" "))
		})
		.map(|(pid, p)| (pid.as_u32(), p.exe().unwrap_or(Path::new("")).display().to_string()))
		.collect()
}

/// End the daemon of `n`, its supervisor and the links to it at once, as Task Manager does.
fn crash(n: &Node) {
	let old = procs(&n.home);
	assert!(!old.is_empty(), "{} runs no daemon", n.name);
	old.iter().for_each(|p| kill(*p));
	until("the daemon to die", || {
		old.iter().all(|p| !sc_config::os::pid_alive(*p))
	});
}

#[test]
fn a_job_outlives_its_daemon() {
	let m = Mesh::new(|_, _| ());
	let (asks, runs) = (m.node("b"), m.node("a"));
	let (ws, gate) = (asks.path("ws"), asks.path("gate"));
	std::fs::create_dir(&ws).unwrap();
	let detach = |on: &str, args: &[&str]| {
		let o = asks.sc_in(&ws, &[&["run", "--detach", "--on", on][..], args].concat());
		assert_eq!(o.code, Some(0), "{}{}", o.stdout, o.stderr);
		o.stdout.trim().to_string()
	};
	let log = |id: &str| asks.ok(&["jobs", "log", id]).stdout;
	let job = format!(
		"@echo off\r\nfor /L %%i in (1,1,300) do echo %%i\r\n:more\r\nif exist \"{}\" goto on\r\n\
		 ping -n 2 127.0.0.1 >nul\r\ngoto more\r\n:on\r\nfor /L %%i in (301,1,600) do echo %%i\r\n\
		 echo made> out%1.txt\r\nexit /b 3\r\n",
		gate.display()
	);
	std::fs::write(ws.join("job.cmd"), job).unwrap();
	// One on the other node, one on the node that asks.
	let ids = [
		detach("a", &["--out", "outa.txt", "--", "job.cmd a"]),
		detach("b", &["--", "job.cmd b"]),
	];
	until("half of their output", || {
		ids.iter().all(|id| log(id).lines().count() == 300)
	});
	let keepers = || running(|l| l.contains(" keep ") && ids.iter().any(|id| l.contains(id)));
	let run = keepers();
	assert_eq!(run.len(), 2, "one keeper each: {run:?}");
	assert!(
		run.iter().all(|(_, exe)| !is_bin(Path::new(exe))),
		"they hold the program of the daemon: {run:?}"
	);
	crash(asks);
	crash(runs);
	assert_eq!(keepers().len(), 2, "both go on");
	asks.start();
	runs.start();
	std::fs::write(&gate, "").unwrap();
	let want: Vec<String> = (1..=600).map(|i| i.to_string()).collect();
	for (id, file) in ids.iter().zip(["outa.txt", "outb.txt"]) {
		let o = asks.sc(&["jobs", "wait", id]);
		assert_eq!(o.code, Some(3), "{}{}", o.stdout, o.stderr);
		assert_eq!(log(id).lines().collect::<Vec<_>>(), want);
		assert!(ws.join(file).exists(), "{file}");
	}
	until("the keepers to end", || keepers().is_empty());

	// A cancel reaches a job whose daemon is a new one, and a job ends with its keeper. One after the other: a busy
	// machine has no room for two.
	let pings = |n: u32| running(|l| l.contains(&format!("-n {n} ")) && !l.contains("run --detach"));
	let long = |n: u32| {
		let id = detach("a", &["--", &format!("ping -n {n} 127.0.0.1")]);
		until("it to run", || !log(&id).is_empty());
		id
	};
	let id = long(3771);
	crash(runs);
	runs.start();
	until("the new daemon to go on with it", || {
		runs.ok(&["jobs"]).stdout.contains(&id[..8])
	});
	asks.ok(&["cancel", &id]);
	until("the cancelled one to end", || pings(3771).is_empty());
	let id = long(3772);
	running(|l| l.contains(" keep ") && l.contains(&id))
		.iter()
		.for_each(|(p, _)| kill(*p));
	until("the other to end with its keeper", || pings(3772).is_empty());
	assert_ne!(asks.sc(&["jobs", "wait", &id]).code, Some(0));
}
