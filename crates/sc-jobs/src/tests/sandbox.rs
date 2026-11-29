//! Sandboxed jobs. The refusals run everywhere; the real sandbox tests need bubblewrap that works here (probed the
//! way the daemon probes it) and print `skipped` without it.

use super::*;
use sc_config::{SandboxBackend, SandboxConfig, SandboxMode};
use sc_proto::{CapState, Capability};

/// The sandboxes that work here, as the daemon would advertise them; `None` (the test skips) without bubblewrap.
async fn probed() -> Option<Vec<Capability>> {
	let cfg = SandboxConfig {
		backend: SandboxBackend::Bwrap,
		..Default::default()
	};
	let caps = sc_caps::sandbox_caps(cfg, std::env::var("PATH").unwrap()).await;
	if caps.iter().any(|c| c.id == "sandbox/bwrap") {
		Some(caps)
	} else {
		eprintln!("skipped: bubblewrap does not work here");
		None
	}
}

/// A home outside /tmp: the sandbox's /tmp is a fresh one, which would hide a marker there for the wrong reason.
fn home_outside_tmp() -> tempfile::TempDir {
	tempfile::tempdir_in(std::env::current_exe().unwrap().parent().unwrap()).unwrap()
}

/// An origin and an executor whose sandboxes are probed for real.
async fn sandboxed(beta: Config) -> Option<Net> {
	let caps = probed().await?;
	let mut n = net_at(home_outside_tmp(), cfg("alpha", 0), beta, Arc::new(|_: &str| true));
	n.nodes[1].info.caps.extend(caps.clone());
	n.exec.set_caps(caps);
	Some(n)
}

fn sandboxed_req(n: &Net, shell: &str) -> RunRequest {
	RunRequest {
		sandbox: true,
		..n.req(shell)
	}
}

/// Host pids of live processes whose command line is exactly `words`.
fn pids_running(words: &[&str]) -> Vec<u32> {
	let want = words.join("\0") + "\0";
	fs::read_dir("/proc")
		.unwrap()
		.flatten()
		.filter_map(|e| e.file_name().to_str()?.parse::<u32>().ok())
		.filter(|p| fs::read(format!("/proc/{p}/cmdline")).is_ok_and(|c| c == want.as_bytes()) && alive(*p))
		.collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_sandboxed_job_sees_and_changes_only_its_workspace() {
	let Some(n) = sandboxed(cfg("beta", 2)).await else {
		return;
	};
	let base = n.home.path();
	let (secret, outside) = (base.join("secret"), base.join("outside"));
	write(&secret, "marker", "top secret\n");
	write(&outside, "keep", "mine\n");
	write(&n.root, "in.txt", "input\n");
	write(&n.root, "out.txt", "old\n");
	let script = format!(
		"cat in.txt; echo written > out.txt; pwd; echo \"FOO=$FOO HOME=$HOME\"; \
		 cat {m} 2>/dev/null && echo LEAK; ls {s} >/dev/null 2>&1 && echo LISTED; \
		 touch {o}/new 2>/dev/null && echo WROTE; rm -f {o}/keep 2>/dev/null; \
		 test -e /proc/{pid} && echo SEES-HOST; echo procs=$(ls /proc | grep -c '^[0-9]'); \
		 ln -s {m} leak; ln -s {o} dlink; printf '[\"dlink/keep\"]' > .shared-compute-manifest; echo SANDBOX-OK",
		m = secret.join("marker").display(),
		s = secret.display(),
		o = outside.display(),
		pid = std::process::id(),
	);
	let mut req = sandboxed_req(&n, &script);
	req.env.insert("FOO".into(), "bar".into());
	let (r, evs) = n.run(req.clone()).await;
	r.unwrap_or_else(|e| panic!("{e:#}: {evs:?}"));
	let out = output(&evs, Stream::Stdout);
	let err = output(&evs, Stream::Stderr);
	assert!(out.starts_with("input\n") && out.contains("SANDBOX-OK"), "{out}\n{err}");
	assert_eq!(exit_code(&evs), Some(0), "{out}\n{err}");
	assert!(
		out.contains(&format!("{}\n", n.ws().display())),
		"the workspace at its own path: {out}"
	);
	assert!(out.contains("FOO=bar HOME=/tmp"), "{out}");
	for bad in ["LEAK", "LISTED", "WROTE", "SEES-HOST"] {
		assert!(!out.contains(bad), "{bad}: {out}");
	}
	let procs: u32 = out
		.split("procs=")
		.nth(1)
		.unwrap()
		.lines()
		.next()
		.unwrap()
		.parse()
		.unwrap();
	assert!(procs <= 8, "{procs} processes visible: {out}");
	assert_eq!(read(&n.root, "out.txt"), "written\n", "the workspace is writable");
	assert_eq!(read(&outside, "keep"), "mine\n");
	assert!(!outside.join("new").exists());
	// Planted links come back as links (refused: their targets are absolute), never as the marker's bytes.
	assert!(fs::read(n.root.join("leak")).map_or(true, |b| !b.starts_with(b"top secret")));
	// The next sync reads the forged record and deletes nothing through the link.
	req.shell = Some("echo again".into());
	let (r, evs) = n.run(req).await;
	r.unwrap_or_else(|e| panic!("{e:#}: {evs:?}"));
	assert_eq!(output(&evs, Stream::Stdout), "again\n");
	assert_eq!(read(&outside, "keep"), "mine\n", "the forged record reached outside");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_sandboxed_job_has_no_network_unless_allowed() {
	if crate::run::which(&std::env::var("PATH").unwrap(), "bash").is_none() {
		eprintln!("skipped: no bash for /dev/tcp");
		return;
	}
	for network in [false, true] {
		let mut beta = cfg("beta", 2);
		beta.sandbox.network = network;
		let Some(n) = sandboxed(beta).await else { return };
		let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
		let port = l.local_addr().unwrap().port();
		let script =
			format!("bash -c 'exec 3<>/dev/tcp/127.0.0.1/{port}' 2>/dev/null && echo CONNECTED; echo NET-DONE");
		let (r, evs) = n.run(sandboxed_req(&n, &script)).await;
		r.unwrap_or_else(|e| panic!("{e:#}: {evs:?}"));
		let out = output(&evs, Stream::Stdout);
		assert!(out.contains("NET-DONE"), "{out}");
		assert_eq!(out.contains("CONNECTED"), network, "network = {network}: {out}");
	}
}

#[tokio::test(flavor = "multi_thread")]
async fn a_sandboxed_job_dies_with_its_whole_tree() {
	let Some(n) = sandboxed(cfg("beta", 2)).await else {
		return;
	};
	// Sleeps no other test run on this machine starts.
	let (a, b) = (format!("{}1", std::process::id()), format!("{}2", std::process::id()));
	let mut req = sandboxed_req(&n, &format!("sleep {a} & wait"));
	let (h, mut rx) = n.start(req.clone());
	let job = loop {
		if let JobEvent::Placed { job, .. } = rx.recv().await.expect("events ended") {
			break job;
		}
	};
	eventually("the sandboxed sleep", || !pids_running(&["sleep", &a]).is_empty()).await;
	assert!(n.origin.cancel(job));
	let err = h.await.unwrap().unwrap_err();
	assert!(err.to_string().contains("cancelled"), "{err}");
	eventually("the cancelled tree to die", || pids_running(&["sleep", &a]).is_empty()).await;

	req.shell = Some(format!("sleep {b} & wait"));
	req.timeout_s = Some(1);
	let (r, _) = n.run(req).await;
	let err = r.unwrap_err().to_string();
	assert!(err.contains("timed out"), "{err}");
	eventually("the timed-out tree to die", || pids_running(&["sleep", &b]).is_empty()).await;
	eventually("the executor to forget the jobs", || n.exec.running().is_empty()).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn always_sandboxes_jobs_nobody_flagged() {
	let mut beta = cfg("beta", 2);
	beta.jobs.sandbox = SandboxMode::Always;
	let Some(n) = sandboxed(beta).await else { return };
	let pid = std::process::id();
	let (r, evs) = n.run(n.req(&format!("test -e /proc/{pid} || echo ISOLATED"))).await;
	r.unwrap_or_else(|e| panic!("{e:#}: {evs:?}"));
	assert_eq!(output(&evs, Stream::Stdout), "ISOLATED\n");
}

#[tokio::test(flavor = "multi_thread")]
async fn sandboxed_jobs_are_refused_without_a_sandbox() {
	let home = tempfile::tempdir().unwrap();
	// A `bwrap` on PATH, so this runs without bubblewrap installed: the probed capability decides.
	let bin = home.path().join("bin");
	write(&bin, "bwrap", "#!/bin/sh\n");
	fs::set_permissions(bin.join("bwrap"), std::os::unix::fs::PermissionsExt::from_mode(0o755)).unwrap();
	let path = format!("{}:{}", bin.display(), std::env::var("PATH").unwrap());
	let exec = |c: Config| {
		let (tx, _) = mpsc::channel(8);
		Executor::new(
			Arc::new(c),
			Paths::from_home(home.path()),
			path.clone(),
			Arc::new(|_| true),
			tx,
		)
	};
	let bwrap = Capability {
		id: "sandbox/bwrap".into(),
		state: CapState::Ready,
		..Default::default()
	};
	let flagged = JobSpec {
		sandbox: true,
		..spec(vec![])
	};
	let plain = spec(vec![]);

	assert!(
		exec(cfg("beta", 2))
			.check("alpha", &flagged, std::slice::from_ref(&bwrap))
			.is_ok()
	);
	let none = exec(cfg("beta", 2)).check("alpha", &flagged, &[]).unwrap_err();
	assert!(none.contains("no working sandbox"), "{none}");
	let down = Capability {
		state: CapState::Down,
		..bwrap.clone()
	};
	assert!(exec(cfg("beta", 2)).check("alpha", &flagged, &[down]).is_err());
	assert!(
		exec(cfg("beta", 2)).check("alpha", &plain, &[]).is_ok(),
		"unflagged jobs need none"
	);

	let mut off = cfg("beta", 2);
	off.sandbox.backend = SandboxBackend::None;
	let err = exec(off)
		.check("alpha", &flagged, std::slice::from_ref(&bwrap))
		.unwrap_err();
	assert!(err.contains("backend = \"none\""), "{err}");
	let mut podman_only = cfg("beta", 2);
	podman_only.sandbox.backend = SandboxBackend::Podman;
	assert!(
		exec(podman_only)
			.check("alpha", &flagged, std::slice::from_ref(&bwrap))
			.is_err()
	);

	let mut always = cfg("beta", 2);
	always.jobs.sandbox = SandboxMode::Always;
	assert!(
		exec(always).check("alpha", &plain, &[]).is_err(),
		"always: every job needs one"
	);
	let mut never = cfg("beta", 2);
	never.jobs.sandbox = SandboxMode::Never;
	let e = exec(never).check("alpha", &flagged, &[]).unwrap_err();
	assert!(
		e.contains("never runs sandboxed jobs"),
		"never: a flagged job is refused, not run plainly: {e}"
	);

	// Runners: only a sandbox_ok one, and never one that pastes {cmd} into a shell here.
	let vm = |ok: bool, run: &str| {
		let mut c = cfg("beta", 2);
		c.capabilities.push(CapabilityConfig {
			id: "vm/test".into(),
			sandbox_ok: ok,
			runner: Some(RunnerConfig {
				run: run.into(),
				..Default::default()
			}),
			..Default::default()
		});
		c
	};
	let in_vm = JobSpec {
		needs: vec!["vm/test".into()],
		..flagged.clone()
	};
	let caps = |c: &Config| c.capabilities.iter().map(declared).collect::<Vec<_>>();
	let c = vm(false, "vm-run {cmd_sh}");
	let err = exec(c.clone()).check("alpha", &in_vm, &caps(&c)).unwrap_err();
	assert!(err.contains("not sandbox_ok"), "{err}");
	let c = vm(true, "vm-run {cmd_sh}");
	assert!(exec(c.clone()).check("alpha", &in_vm, &caps(&c)).is_ok());
	let c = vm(true, "vm-run sh -c '{cmd}'");
	let err = exec(c.clone()).check("alpha", &in_vm, &caps(&c)).unwrap_err();
	assert!(err.contains("{cmd}"), "{err}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_sandbox_ok_runner_gets_no_job_variables_on_this_machine() {
	let mut beta = cfg("beta", 2);
	beta.jobs.sandbox = SandboxMode::Always;
	beta.capabilities.push(CapabilityConfig {
		id: "vm/test".into(),
		sandbox_ok: true,
		runner: Some(RunnerConfig {
			run: "echo \"stage FOO=$FOO\"; sh -c {cmd_sh}".into(),
			..Default::default()
		}),
		..Default::default()
	});
	let n = net(cfg("alpha", 0), beta);
	let mut req = n.req("echo ran");
	req.needs = vec!["vm/test".into()];
	req.env.insert("FOO".into(), "bar".into());
	let (r, evs) = n.run(req).await;
	r.unwrap_or_else(|e| panic!("{e:#}: {evs:?}"));
	assert_eq!(output(&evs, Stream::Stdout), "stage FOO=\nran\n");
}
