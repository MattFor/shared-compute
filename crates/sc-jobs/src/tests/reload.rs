//! A config that changes while jobs run and wait (DESIGN.md, Settings on the go).

use super::load::{blocking, idle, in_state, load_cfg, rest, until_queued};
use super::*;
use sc_proto::api::Detach;

/// beta decides by its config as `f` changes it.
fn change(n: &Net, f: impl FnOnce(&mut Config)) {
	let mut c = (*n.exec.config()).clone();
	f(&mut c);
	n.exec.reload(Arc::new(c));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_raised_cap_wakes_what_waits_and_a_lowered_one_stops_nothing() {
	for load in [false, true] {
		let beta = match load {
			true => load_cfg("beta", Some(1)),
			false => cfg("beta", 1),
		};
		let n = net(cfg("alpha", 0), beta);
		n.exec.set_reading(idle(64));
		let stop = n.home.path().join("stop");
		let queued = |shell: &Path| RunRequest {
			queue_s: Some(60),
			..blocking(&n, shell)
		};
		let first = n.start(blocking(&n, &stop));
		eventually("the first to run", || in_state(n.exec.running(), "running") == 1).await;
		let (second, mut rx) = n.start(queued(&stop));
		let _ = until_queued(&mut rx).await;
		change(&n, |c| c.jobs.max_jobs = Some(2));
		eventually("the waiting job to start", || {
			in_state(n.exec.running(), "running") == 2
		})
		.await;
		assert_eq!((n.exec.slots().max, n.exec.slots().busy), (2, 2), "load {load}");

		change(&n, |c| c.jobs.max_jobs = Some(1));
		assert_eq!(in_state(n.exec.running(), "running"), 2, "both go on");
		let s = n.exec.slots();
		assert_eq!((s.max, s.busy, s.room), (1, 2, 0), "load {load}");
		let (stop3, stop4) = (n.home.path().join("stop3"), n.home.path().join("stop4"));
		let third = n.start(queued(&stop3));
		let fourth = n.start(queued(&stop4));
		eventually("two to wait", || in_state(n.exec.running(), "queued") == 2).await;
		fs::write(&stop, "").unwrap();
		first.0.await.unwrap().unwrap();
		second.await.unwrap().unwrap();
		eventually("one of them to run", || in_state(n.exec.running(), "running") == 1).await;
		let s = n.exec.slots();
		assert_eq!((s.max, s.busy), (1, 1), "load {load}");
		assert_eq!(in_state(n.exec.running(), "queued"), 1, "one at a time again");
		fs::write(&stop3, "").unwrap();
		fs::write(&stop4, "").unwrap();
		third.0.await.unwrap().unwrap();
		fourth.0.await.unwrap().unwrap();
		eventually("the slot to be free", || n.exec.slots().busy == 0).await;
	}
}

/// A job that waited starts with the CPUs and the time limit of now.
#[tokio::test(flavor = "multi_thread")]
async fn a_waiting_job_starts_with_the_settings_of_now() {
	for load in [false, true] {
		let beta = match load {
			true => load_cfg("beta", Some(1)),
			false => cfg("beta", 1),
		};
		let n = net(cfg("alpha", 0), beta);
		n.exec.set_reading(idle(64));
		let stop = n.home.path().join("stop");
		let first = n.start(blocking(&n, &stop));
		eventually("the first to run", || in_state(n.exec.running(), "running") == 1).await;
		let (h, mut rx) = n.start(RunRequest {
			queue_s: Some(60),
			..n.req("echo $CARGO_BUILD_JOBS; sleep 30")
		});
		let evs = until_queued(&mut rx).await;
		change(&n, |c| (c.jobs.cpus_per_job, c.jobs.max_runtime_s) = (2, 1));
		assert_eq!(n.exec.slots().cpus_per_job, 2);
		fs::write(&stop, "").unwrap();
		first.0.await.unwrap().unwrap();
		let evs = rest(&mut rx, evs).await;
		let e = format!("{:#}", h.await.unwrap().unwrap_err());
		assert!(e.contains("timed out after 1 s"), "{e}");
		assert_eq!(output(&evs, Stream::Stdout), "2\n", "load {load}");
	}
}

/// The wait for an origin that is away takes the new time, counted from its beginning: while the job runs, and once it
/// ended.
#[tokio::test(flavor = "multi_thread")]
async fn a_wait_for_the_origin_takes_the_new_time() {
	for (shell, held) in [("sleep 60", "running"), ("true", "held")] {
		let home = tempfile::tempdir().unwrap();
		let mut c = cfg("beta", 1);
		(c.jobs.resume, c.jobs.orphan_grace_s) = (true, 600);
		let (tx, mut rx) = mpsc::channel(4096);
		tokio::spawn(async move { while rx.recv().await.is_some() {} });
		let path = std::env::var("PATH").unwrap();
		let e = Executor::new(
			Arc::new(c.clone()),
			Paths::from_home(home.path()),
			path,
			Arc::new(|_| false),
			tx,
		);
		let s = JobSpec {
			shell: Some(shell.into()),
			resume: true,
			no_inputs: true,
			..spec(vec![])
		};
		deliver(&e, JobId::random(), 0, JobMsg::Submit(s));
		eventually("the wait", || in_state(e.running(), held) == 1).await;
		c.jobs.orphan_grace_s = 1;
		e.reload(Arc::new(c));
		eventually("the job to go", || e.running().is_empty()).await;
	}
}

/// What bounds the origin's side: the next job goes by it.
#[tokio::test(flavor = "multi_thread")]
async fn the_origin_sends_by_the_limits_of_now() {
	let mut alpha = cfg("alpha", 0);
	alpha.jobs.max_upload_mb = 0;
	let n = net(alpha.clone(), cfg("beta", 1));
	write(&n.root, "a.txt", "x");
	let (r, _) = n.run(n.req("true")).await;
	assert!(format!("{:#}", r.unwrap_err()).contains("jobs.max_upload_mb"));
	alpha.jobs.max_upload_mb = 1;
	n.origin.reload(Arc::new(alpha));
	n.run(n.req("true")).await.0.unwrap();
}

/// The output kept of a detached job that runs grows to the new cap.
#[tokio::test(flavor = "multi_thread")]
async fn a_running_detached_job_keeps_output_up_to_the_new_cap() {
	let mut beta = cfg("beta", 1);
	(beta.jobs.resume, beta.jobs.detach_log_mb) = (true, 1);
	let mut alpha = cfg("alpha", 0);
	alpha.jobs.resume = true;
	let mut n = net(alpha, beta);
	n.nodes[1].info.job_resume = true;
	n.nodes[1].info.features = vec![sc_proto::FEATURE_JOB_WINDOW.into()];
	let go = n.home.path().join("go");
	let most = "head -c 800000 /dev/zero";
	let req = RunRequest {
		detach: Some(Detach::default()),
		..n.req(&format!(
			"{most}; while [ ! -e '{}' ]; do sleep 0.05; done; {most}",
			go.display()
		))
	};
	let (h, mut rx) = n.start(req);
	eventually("it to run", || in_state(n.exec.running(), "running") == 1).await;
	change(&n, |c| c.jobs.detach_log_mb = 2);
	fs::write(&go, "").unwrap();
	let evs = rest(&mut rx, Vec::new()).await;
	h.await.unwrap().unwrap();
	assert_eq!(output(&evs, Stream::Stdout).len(), 1_600_000);
}
