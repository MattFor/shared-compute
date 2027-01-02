//! Admission by measured room (`jobs.admit = "load"`): readings and the clock are set by the test, never measured.

use super::*;
use crate::Reading;
use crate::admit::WARM_UP;
use crate::executor::HOLD;
use sc_config::Admit;
use std::sync::atomic::AtomicU64;

pub(super) fn load_cfg(name: &str, max_jobs: Option<u32>) -> Config {
	let mut c = cfg(name, 0);
	(c.jobs.admit, c.jobs.max_jobs) = (Admit::Load, max_jobs);
	c
}

pub(super) fn idle(cpus: u32) -> Reading {
	Reading {
		cpus,
		busy: Some(0.0),
		mem_total_mb: Some(64_000),
		mem_avail_mb: Some(60_000),
		..Default::default()
	}
}

/// The executor's clock from now on: it moves only when the test moves it, by the returned milliseconds.
fn fake_clock(n: &Net) -> Arc<AtomicU64> {
	let (base, ms) = (Instant::now(), Arc::new(AtomicU64::new(0)));
	let m = ms.clone();
	n.exec
		.set_clock(Arc::new(move || base + Duration::from_millis(m.load(Ordering::SeqCst))));
	ms
}

/// A job in a folder of its own that runs until `stop` exists.
pub(super) fn blocking(n: &Net, stop: &Path) -> RunRequest {
	RunRequest {
		no_inputs: true,
		..n.req(&format!("while [ ! -e '{}' ]; do sleep 0.1; done", stop.display()))
	}
}

pub(super) fn in_state(states: Vec<sc_proto::api::JobSummary>, state: &str) -> usize {
	states.iter().filter(|j| j.state == state).count()
}

pub(super) async fn until_queued(rx: &mut mpsc::Receiver<JobEvent>) -> Vec<JobEvent> {
	let mut evs = Vec::new();
	while let Some(e) = rx.recv().await {
		let q = matches!(e, JobEvent::Queued { .. });
		evs.push(e);
		if q {
			return evs;
		}
	}
	panic!("never queued: {evs:?}");
}

pub(super) async fn rest(rx: &mut mpsc::Receiver<JobEvent>, mut evs: Vec<JobEvent>) -> Vec<JobEvent> {
	while let Some(e) = rx.recv().await {
		evs.push(e);
	}
	evs
}

#[tokio::test(flavor = "multi_thread")]
async fn a_burst_waits_out_its_warm_up_then_idle_jobs_leave_room_up_to_the_ceiling() {
	let n = net(cfg("alpha", 0), load_cfg("beta", None));
	let clock = fake_clock(&n);
	// 4 CPUs, 1 kept: three 1-CPU jobs on one idle reading.
	n.exec.set_reading(idle(4));
	let stop = n.home.path().join("stop");
	let held: Vec<_> = (0..3).map(|_| n.start(blocking(&n, &stop))).collect();
	eventually("three jobs to run at once", || {
		in_state(n.exec.running(), "running") == 3
	})
	.await;
	eventually("the origin to show them running, not syncing", || {
		in_state(n.origin.running(), "running") == 3
	})
	.await;
	let s = n.exec.slots();
	assert_eq!(
		(s.auto, s.max, s.busy, s.room),
		(true, 4, 3, 0),
		"young jobs count whole"
	);
	let (r, _) = n.run(n.req("echo refused")).await;
	let e = format!("{:#}", r.unwrap_err());
	assert!(
		e.contains("no room now: 0.0 of 4 CPUs free for jobs, a job takes 1"),
		"{e}"
	);
	clock.fetch_add(WARM_UP.as_millis() as u64, Ordering::SeqCst);
	n.exec.set_reading(Reading {
		busy: Some(0.3),
		..idle(4)
	});
	assert_eq!(
		n.exec.slots().room,
		1,
		"measured room for 2, the ceiling (the CPU count) for 1"
	);
	let (r, evs) = n.run(n.req("echo fourth")).await;
	r.unwrap();
	assert_eq!(output(&evs, Stream::Stdout), "fourth\n");
	fs::write(&stop, "").unwrap();
	for (h, _rx) in held {
		h.await.unwrap().unwrap();
	}
	eventually("every charge to go back", || n.exec.slots().busy == 0).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_busy_or_short_node_queues_and_starts_the_job_when_room_appears() {
	let n = net(cfg("alpha", 0), load_cfg("beta", None));
	let _clock = fake_clock(&n);
	n.exec.set_reading(Reading {
		busy: Some(3.5),
		..idle(4)
	});
	let (r, _) = n.run(n.req("echo refused")).await;
	assert!(format!("{:#}", r.unwrap_err()).contains("no room now"));
	let (h, mut rx) = n.start(RunRequest {
		queue_s: Some(20),
		..n.req("echo waited")
	});
	let evs = until_queued(&mut rx).await;
	eventually("the origin to show it queued", || {
		in_state(n.origin.running(), "queued") == 1
	})
	.await;
	assert_eq!(in_state(n.exec.running(), "queued"), 1);
	n.exec.set_reading(idle(4));
	let evs = rest(&mut rx, evs).await;
	h.await.unwrap().unwrap();
	assert_eq!(output(&evs, Stream::Stdout), "waited\n");

	// 2000 MB available, 1600 kept (a tenth of 16000): no room for the 1024 MB a job is charged.
	let short = Reading {
		mem_total_mb: Some(16_000),
		mem_avail_mb: Some(2_000),
		..idle(4)
	};
	n.exec.set_reading(short.clone());
	let (r, _) = n.run(n.req("echo refused")).await;
	let e = format!("{:#}", r.unwrap_err());
	assert!(e.contains("400 MB memory free for jobs, a job takes 1024"), "{e}");
	// A `--mem` ask the machine lacks now waits instead of being refused.
	let (h, mut rx) = n.start(RunRequest {
		queue_s: Some(20),
		mem_mb: Some(6_000),
		..n.req("echo had memory")
	});
	let evs = until_queued(&mut rx).await;
	n.exec.set_reading(idle(4));
	let evs = rest(&mut rx, evs).await;
	h.await.unwrap().unwrap();
	assert_eq!(output(&evs, Stream::Stdout), "had memory\n");
	n.exec.set_reading(short);
	let (r, _) = n
		.run(RunRequest {
			queue_s: Some(1),
			..n.req("echo never")
		})
		.await;
	let e = format!("{:#}", r.unwrap_err());
	assert!(e.contains("memory free for jobs") && e.contains("waited 1 s"), "{e}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_person_at_the_node_shrinks_the_room_kills_nothing_and_group_limits_still_bind() {
	let n = net(cfg("alpha", 0), load_cfg("beta", None));
	let _clock = fake_clock(&n);
	// 8 CPUs, 4.5 busy: with one young 1-CPU job, 1.5 free (1 kept), 0.5 while in use (2 kept).
	let busy = Reading {
		busy: Some(4.5),
		..idle(8)
	};
	n.exec.set_reading(busy.clone());
	let g = team(|g| g.max_jobs = 1);
	n.set_group(Some(g.clone()));
	let stop = n.home.path().join("stop");
	let (first, _rx) = n.start(blocking(&n, &stop));
	eventually("the group's job to run", || in_state(n.exec.running(), "running") == 1).await;
	let s = spec(vec![]);
	let e = n.exec.check_group("alpha", &s, &[], Some(&g)).unwrap_err().why;
	assert!(e.contains("group team") && e.contains("max_jobs"), "{e}");
	assert!(
		n.exec.check("alpha", &s, &[]).is_ok(),
		"outside the group there is room"
	);
	n.exec.set_reading(Reading { in_use: true, ..busy });
	let e = n.exec.check("alpha", &s, &[]).unwrap_err().why;
	assert_eq!(
		e, "no room now: 0.5 of 8 CPUs free for jobs, a job takes 1",
		"never says a person is here"
	);
	assert_eq!(n.exec.slots().room, 1, "what it advertises leaves the person out");
	assert_eq!(in_state(n.exec.running(), "running"), 1, "the running job goes on");
	fs::write(&stop, "").unwrap();
	first.await.unwrap().unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn max_jobs_zero_runs_nothing_in_load_mode() {
	let n = net(cfg("alpha", 0), load_cfg("beta", Some(0)));
	n.exec.set_reading(idle(64));
	let e = n.exec.check("alpha", &spec(vec![]), &[]).unwrap_err().why;
	assert_eq!(e, "this node runs no jobs");
	assert_eq!(n.exec.slots().max, 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_full_node_still_runs_a_job_only_its_runner_runs_one_at_a_time() {
	let mut beta = load_cfg("beta", None);
	beta.capabilities.push(sc_config::CapabilityConfig {
		id: "env/fake".into(),
		runner: Some(sc_config::RunnerConfig {
			run: "cd {workdir}/{cwd} && sh -c {cmd_sh}".into(),
			..Default::default()
		}),
		..Default::default()
	});
	let n = net(cfg("alpha", 0), beta);
	let _clock = fake_clock(&n);
	n.exec.set_reading(Reading {
		busy: Some(3.9),
		..idle(4)
	});
	let (r, _) = n.run(n.req("echo refused")).await;
	assert!(format!("{:#}", r.unwrap_err()).contains("no room now"));
	let stop = n.home.path().join("stop");
	let first = n.start(RunRequest {
		needs: vec!["env/fake".into()],
		..blocking(&n, &stop)
	});
	eventually("the runner's job to run on a full node", || {
		in_state(n.exec.running(), "running") == 1
	})
	.await;
	// The runner's one slot is taken: without queue_s the next is refused at once; with queue_s it waits for it.
	let (refused, _) = n
		.run(RunRequest {
			needs: vec!["env/fake".into()],
			..n.req("echo refused")
		})
		.await;
	assert!(format!("{:#}", refused.unwrap_err()).contains("env/fake is busy"));
	let (second_h, mut second_rx) = n.start(RunRequest {
		needs: vec!["env/fake".into()],
		queue_s: Some(30),
		..blocking(&n, &stop)
	});
	let _ = until_queued(&mut second_rx).await;
	assert_eq!(in_state(n.exec.running(), "running"), 1, "{:?}", n.exec.running());
	fs::write(&stop, "").unwrap();
	first.0.await.unwrap().unwrap();
	second_h.await.unwrap().unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_reload_switches_admission() {
	let mut beta = cfg("beta", 0);
	beta.jobs.max_jobs = None;
	let n = net(cfg("alpha", 0), beta);
	let _clock = fake_clock(&n);
	n.exec.set_reading(idle(4));
	assert!(!n.exec.slots().auto);
	// Each mode keeps the ceiling a fresh start in it gives (max_jobs unset: 2, else the 4 CPUs read).
	n.exec.set_admit(Admit::Load);
	assert_eq!(n.exec.slots().max, 4);
	n.exec.set_admit(Admit::Slots);
	assert_eq!(n.exec.slots().max, 2);
	let stop = n.home.path().join("stop");
	// Slots mode: two jobs at once (unset max_jobs), the third refused.
	let held: Vec<_> = (0..2).map(|_| n.start(blocking(&n, &stop))).collect();
	eventually("two jobs to run", || in_state(n.exec.running(), "running") == 2).await;
	let (r, _) = n.run(n.req("echo refused")).await;
	assert!(format!("{:#}", r.unwrap_err()).contains("no free slot"));
	n.exec.set_admit(Admit::Load);
	assert!(n.exec.slots().auto);
	let (r, evs) = n.run(n.req("echo by room")).await;
	r.unwrap();
	assert_eq!(output(&evs, Stream::Stdout), "by room\n");
	n.exec.set_admit(Admit::Slots);
	assert!(!n.exec.slots().auto);
	fs::write(&stop, "").unwrap();
	for (h, _rx) in held {
		h.await.unwrap().unwrap();
	}
}

#[tokio::test(flavor = "multi_thread")]
async fn waiting_jobs_take_room_in_arrival_order() {
	let n = net(cfg("alpha", 0), load_cfg("beta", None));
	let _clock = fake_clock(&n);
	// A job that could never fit would hold every later one back: refused, even with a queue.
	n.exec.set_reading(Reading {
		mem_total_mb: Some(5_000),
		mem_avail_mb: Some(4_000),
		..idle(4)
	});
	let (r, _) = n
		.run(RunRequest {
			queue_s: Some(30),
			mem_mb: Some(4_500),
			..n.req("true")
		})
		.await;
	let e = format!("{:#}", r.unwrap_err());
	assert!(e.contains("the most a job gets here is 3976 MB"), "{e}");
	// 2976 MB free for jobs (1024 kept): one 1024 MB job leaves too little for 2500.
	n.exec.set_reading(Reading {
		mem_total_mb: Some(10_000),
		mem_avail_mb: Some(4_000),
		..idle(4)
	});
	let (stop1, stop2, stop3) = (
		n.home.path().join("stop1"),
		n.home.path().join("stop2"),
		n.home.path().join("stop3"),
	);
	let narrow1 = n.start(blocking(&n, &stop1));
	eventually("the first narrow job to run", || {
		in_state(n.exec.running(), "running") == 1
	})
	.await;
	let wide = n.start(RunRequest {
		queue_s: Some(30),
		mem_mb: Some(2_500),
		..blocking(&n, &stop2)
	});
	eventually("the wide job to wait", || in_state(n.exec.running(), "queued") == 1).await;
	// It would fit now, but the wide job came first.
	let narrow2 = n.start(RunRequest {
		queue_s: Some(30),
		..blocking(&n, &stop3)
	});
	eventually("the second narrow job to wait too", || {
		in_state(n.exec.running(), "queued") == 2
	})
	.await;
	let (r, _) = n.run(n.req("echo refused")).await;
	let e = format!("{:#}", r.unwrap_err());
	assert!(e.contains("wait before it"), "{e}");
	fs::write(&stop1, "").unwrap();
	narrow1.0.await.unwrap().unwrap();
	eventually("the wide job to run first", || {
		in_state(n.exec.running(), "running") == 1 && in_state(n.exec.running(), "queued") == 1
	})
	.await;
	fs::write(&stop2, "").unwrap();
	wide.0.await.unwrap().unwrap();
	fs::write(&stop3, "").unwrap();
	narrow2.0.await.unwrap().unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_waiting_job_holds_later_ones_back_for_a_while_only() {
	let n = net(cfg("alpha", 0), load_cfg("beta", None));
	let clock = fake_clock(&n);
	let reading = Reading {
		mem_total_mb: Some(10_000),
		mem_avail_mb: Some(4_000),
		..idle(4)
	};
	n.exec.set_reading(reading.clone());
	let (stop1, stop2, stop3) = (
		n.home.path().join("stop1"),
		n.home.path().join("stop2"),
		n.home.path().join("stop3"),
	);
	let narrow1 = n.start(blocking(&n, &stop1));
	eventually("a narrow job to run", || in_state(n.exec.running(), "running") == 1).await;
	// A wide job that waits as long as its sender likes.
	let wide = n.start(RunRequest {
		queue_s: Some(3600),
		mem_mb: Some(2_500),
		no_inputs: true,
		..n.req(&format!(
			": wide; while [ ! -e '{}' ]; do sleep 0.1; done",
			stop2.display()
		))
	});
	let wide_waits = || {
		n.exec
			.running()
			.iter()
			.any(|j| j.command.starts_with(": wide") && j.state == "queued")
	};
	eventually("the wide job to wait", wide_waits).await;
	// Ten minutes on: the first job's warm-up is long over, and it is measured using 1 GB.
	clock.fetch_add(HOLD.as_millis() as u64 + 1000, Ordering::SeqCst);
	n.exec.set_reading(Reading {
		mem_avail_mb: Some(3_000),
		..reading
	});
	// Past the wide job's hold, a narrow job that fits passes it.
	let narrow2 = n.start(RunRequest {
		queue_s: Some(30),
		..blocking(&n, &stop3)
	});
	eventually("the second narrow job to run", || {
		in_state(n.exec.running(), "running") == 2 && wide_waits()
	})
	.await;
	for s in [&stop1, &stop2, &stop3] {
		fs::write(s, "").unwrap();
	}
	for (h, _rx) in [narrow1, narrow2] {
		h.await.unwrap().unwrap();
	}
	// Their memory back: the wide job fits at last.
	n.exec.set_reading(reading);
	wide.0.await.unwrap().unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_waiting_job_at_the_head_reports_zero_room_and_refuses_plain_check_before_gather() {
	let n = net(cfg("alpha", 0), load_cfg("beta", None));
	let clock = fake_clock(&n);
	let caps = vec![sc_proto::Capability {
		id: "gpu/nvidia/rtx-4090".into(),
		state: sc_proto::CapState::Ready,
		..Default::default()
	}];
	n.exec.set_caps(caps.clone());
	// 10 GB total (1024 MB floor), 4000 MB avail -> 2976 MB free; one young 1024 MB job leaves 1952 MB (< 2500 MB wide, yet enough for another 1024 MB plain job).
	let reading = Reading {
		cpus: 16,
		busy: Some(0.0),
		mem_total_mb: Some(10_000),
		mem_avail_mb: Some(4_000),
		..Default::default()
	};
	n.exec.set_reading(reading);
	let (stop1, stop2) = (n.home.path().join("stop1"), n.home.path().join("stop2"));
	let narrow = n.start(blocking(&n, &stop1));
	eventually("narrow job running", || in_state(n.exec.running(), "running") == 1).await;
	let wide = n.start(RunRequest {
		queue_s: Some(3600),
		mem_mb: Some(2_500),
		..blocking(&n, &stop2)
	});
	// It counts as waiting a moment after it shows as queued.
	eventually("the wide job at the head to leave no room", || n.exec.slots().room == 0).await;
	assert_eq!(in_state(n.exec.running(), "queued"), 1);
	let e = n
		.exec
		.check("alpha", &spec(vec![]), &caps)
		.expect_err("plain check must refuse while a job waits at the head")
		.why;
	assert!(e.contains("wait before it"), "{e}");
	let gpu = JobSpec {
		needs: vec!["gpu/nvidia".into()],
		..spec(vec![])
	};
	assert!(
		n.exec.check("alpha", &gpu, &caps).is_ok(),
		"device jobs still pass check while plain jobs wait"
	);

	// Past HOLD, the head waiter stops holding the queue, so room and plain check open again.
	clock.fetch_add(HOLD.as_millis() as u64 + 1000, Ordering::SeqCst);
	assert!(n.exec.slots().room > 0, "room reopens once HOLD expires");
	assert!(n.exec.check("alpha", &spec(vec![]), &caps).is_ok());

	fs::write(&stop1, "").unwrap();
	narrow.0.await.unwrap().unwrap();
	fs::write(&stop2, "").unwrap();
	wide.0.await.unwrap().unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn an_unfit_job_never_holds_the_queue() {
	let n = net(cfg("alpha", 0), load_cfg("beta", None));
	let _clock = fake_clock(&n);
	// Tiny machine: 1500 MB total - 1024 MB floor = 476 MB < 1024 MB default plain ask.
	n.exec.set_reading(Reading {
		mem_total_mb: Some(1_500),
		mem_avail_mb: Some(1_400),
		..idle(4)
	});
	let (r, _) = n
		.run(RunRequest {
			queue_s: Some(30),
			..n.req("true")
		})
		.await;
	let e = format!("{:#}", r.unwrap_err());
	assert!(
		e.contains("the most a job gets here is 476 MB"),
		"plain job with default 1024 MB ask must be refused on tiny machine: {e}"
	);

	// 10 GB total (1024 MB floor -> most = 8976 MB), OS leaves 7000 MB avail (5976 MB free): an 8500 MB ask
	// passes mem_for_jobs() yet cannot fit even with zero jobs running.
	n.exec.set_reading(Reading {
		mem_total_mb: Some(10_000),
		mem_avail_mb: Some(7_000),
		..idle(4)
	});
	let (stop1, stop2) = (n.home.path().join("stop1"), n.home.path().join("stop2"));
	let narrow1 = n.start(blocking(&n, &stop1));
	eventually("narrow1 running", || in_state(n.exec.running(), "running") == 1).await;
	// Bypass origin placement's mem_avail check? Origin's NodeInfo has 8000 MB avail; 7500 MB passes placement
	// and mem_for_jobs (8976 MB), yet exceeds free_mem (5976 MB) even when idle.
	let impossible = n.start(RunRequest {
		queue_s: Some(30),
		mem_mb: Some(7_500),
		..blocking(&n, &stop2)
	});
	eventually("impossible queued", || in_state(n.exec.running(), "queued") == 1).await;
	let narrow2 = n.start(RunRequest {
		queue_s: Some(30),
		..n.req("echo passed")
	});
	eventually("narrow2 queued behind impossible", || {
		in_state(n.exec.running(), "queued") == 2
	})
	.await;
	// Once narrow1 ends, impossible still cannot fit with zero running jobs, so it must drop its hold at once.
	fs::write(&stop1, "").unwrap();
	narrow1.0.await.unwrap().unwrap();
	let res = tokio::time::timeout(Duration::from_secs(3), narrow2.0)
		.await
		.expect("narrow2 must not be starved for 10 minutes by an unfit head job")
		.unwrap();
	res.unwrap();
	assert!(n.exec.slots().room > 0, "unfit waiter must not keep room pinned at 0");
	// A fresh unfit waiter submitted on an idle node must not block plain jobs either.
	let (r, evs) = n.run(n.req("echo plain")).await;
	r.unwrap();
	assert_eq!(output(&evs, Stream::Stdout), "plain\n");
	// Cancel the impossible waiter so the test finishes at once.
	for j in n.exec.running() {
		if let Ok(id) = j.job.parse::<sc_proto::JobId>() {
			n.exec.cancel(id);
		}
	}
	let _ = impossible.0.await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_queued_device_job_holds_neither_max_jobs_nor_young_memory_while_waiting() {
	let mut beta = load_cfg("beta", Some(2));
	beta.jobs.cpus_per_job = 1;
	let mut n = net(cfg("alpha", 0), beta);
	let _clock = fake_clock(&n);
	let gpu_cap = sc_proto::Capability {
		id: "gpu/nvidia/rtx-4090".into(),
		state: sc_proto::CapState::Ready,
		..Default::default()
	};
	n.exec.set_caps(vec![gpu_cap.clone()]);
	// Make alpha's placement see beta's probed GPU capability too.
	n.nodes[1].info.caps.push(gpu_cap);
	// 10 GB total (1024 MB floor), 4000 MB avail -> 2976 MB free.
	// GPU job 1 takes 1000 MB -> 1976 MB left (>= 1024 MB for a plain job).
	// Queued GPU job 3 asks 2500 MB -> if charged as young memory while waiting, free_mem would be -524 MB.
	n.exec.set_reading(Reading {
		mem_total_mb: Some(10_000),
		mem_avail_mb: Some(4_000),
		..idle(4)
	});
	let (stop1, stop3) = (n.home.path().join("stop1"), n.home.path().join("stop3"));
	let gpu1 = n.start(RunRequest {
		needs: vec!["gpu/nvidia".into()],
		mem_mb: Some(1_000),
		..blocking(&n, &stop1)
	});
	eventually("gpu1 running", || in_state(n.exec.running(), "running") == 1).await;

	// A second GPU job without queue_s is refused at once so multi-GPU placement can fall back.
	let (r2, _) = n
		.run(RunRequest {
			needs: vec!["gpu/nvidia".into()],
			..n.req("echo second")
		})
		.await;
	let e2 = format!("{:#}", r2.unwrap_err());
	assert!(e2.contains("gpu/nvidia/rtx-4090 is busy"), "{e2}");

	// A queued GPU job waits for the GPU without taking max_jobs or pinning young memory.
	let (gpu3_h, mut gpu3_rx) = n.start(RunRequest {
		needs: vec!["gpu/nvidia".into()],
		queue_s: Some(30),
		mem_mb: Some(2_500),
		..blocking(&n, &stop3)
	});
	let _ = until_queued(&mut gpu3_rx).await;
	assert_eq!(
		n.exec.slots().busy,
		1,
		"queued GPU job must not fill max_jobs while waiting for its device"
	);
	let (plain, evs) = n.run(n.req("echo plain")).await;
	plain.expect("plain CPU job must fit while GPU job 3 waits for the busy GPU");
	assert_eq!(output(&evs, Stream::Stdout), "plain\n");

	// Finish gpu1: gpu3 gets the GPU and completes.
	fs::write(&stop1, "").unwrap();
	gpu1.0.await.unwrap().unwrap();
	eventually("gpu3 running after gpu1", || in_state(n.exec.running(), "running") == 1).await;
	fs::write(&stop3, "").unwrap();
	gpu3_h.await.unwrap().unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_sandboxed_job_gets_no_device_bypass_in_load_mode() {
	let mut beta = load_cfg("beta", None);
	beta.capabilities.push(sc_config::CapabilityConfig {
		id: "vm/sandboxed".into(),
		sandbox_ok: true,
		runner: Some(sc_config::RunnerConfig {
			run: "cd {workdir}/{cwd} && sh -c {cmd_sh}".into(),
			..Default::default()
		}),
		..Default::default()
	});
	let n = net(cfg("alpha", 0), beta);
	let _clock = fake_clock(&n);
	let caps = vec![
		sc_proto::Capability {
			id: "gpu/nvidia/rtx-4090".into(),
			state: sc_proto::CapState::Ready,
			..Default::default()
		},
		sc_proto::Capability {
			id: "vm/sandboxed".into(),
			runner: true,
			state: sc_proto::CapState::Ready,
			..Default::default()
		},
		sc_proto::Capability {
			id: "sandbox/bwrap".into(),
			state: sc_proto::CapState::Ready,
			..Default::default()
		},
	];
	n.exec.set_caps(caps.clone());
	n.exec.set_reading(Reading {
		busy: Some(3.9),
		..idle(4)
	});
	let gpu_plain = JobSpec {
		needs: vec!["gpu/nvidia".into()],
		..spec(vec![])
	};
	let vm_plain = JobSpec {
		needs: vec!["vm/sandboxed".into()],
		..spec(vec![])
	};
	assert!(
		n.exec.check("alpha", &gpu_plain, &caps).is_ok(),
		"unsandboxed GPU job still uses device bypass"
	);
	assert!(
		n.exec.check("alpha", &vm_plain, &caps).is_ok(),
		"unsandboxed runner job still uses device bypass"
	);
	let g = team(|g| g.sandbox = true);
	// Sandboxed runner (needs no bwrap binary on host) and sandboxed GPU job both must fail room_for ("no room now").
	for (label, s, grp) in [
		(
			"spec.sandbox vm",
			JobSpec {
				sandbox: true,
				..vm_plain.clone()
			},
			None,
		),
		("group.sandbox vm", vm_plain, Some(&g)),
		(
			"spec.sandbox gpu",
			JobSpec {
				sandbox: true,
				..gpu_plain.clone()
			},
			None,
		),
		("group.sandbox gpu", gpu_plain, Some(&g)),
	] {
		let err = n
			.exec
			.check_group("alpha", &s, &caps, grp)
			.expect_err(&format!("{label} must not bypass full node"))
			.why;
		assert!(
			err.contains("no room now") || (label.contains("gpu") && err.contains("no working sandbox")),
			"{label}: {err}"
		);
	}
}

#[tokio::test(flavor = "multi_thread")]
async fn cancelling_the_head_waiting_job_unblocks_the_next_waiter() {
	let n = net(cfg("alpha", 0), load_cfg("beta", None));
	let _clock = fake_clock(&n);
	// 10 GB total (1024 MB floor), 4000 MB avail -> 2976 MB free; one young 1024 MB job leaves 1952 MB
	// (< 2500 MB wide, >= 1024 MB narrow2).
	n.exec.set_reading(Reading {
		mem_total_mb: Some(10_000),
		mem_avail_mb: Some(4_000),
		..idle(4)
	});
	let (stop1, stop2) = (n.home.path().join("stop1"), n.home.path().join("stop2"));
	let narrow1 = n.start(blocking(&n, &stop1));
	eventually("narrow1 running", || in_state(n.exec.running(), "running") == 1).await;
	let wide = n.start(RunRequest {
		queue_s: Some(30),
		mem_mb: Some(2_500),
		no_inputs: true,
		..n.req(&format!(
			": wide; while [ ! -e '{}' ]; do sleep 0.1; done",
			stop2.display()
		))
	});
	eventually("wide queued at head", || in_state(n.exec.running(), "queued") == 1).await;
	assert_eq!(n.exec.slots().room, 0);
	let narrow2 = n.start(RunRequest {
		queue_s: Some(30),
		..n.req("echo unblocked")
	});
	eventually("narrow2 queued behind wide", || {
		in_state(n.exec.running(), "queued") == 2
	})
	.await;
	// Cancel wide while narrow1 still runs: Turn::drop removes wide from st.queue and wakes narrow2 at once.
	let wide_id = n
		.exec
		.running()
		.into_iter()
		.find(|j| j.command.starts_with(": wide"))
		.unwrap()
		.job
		.parse::<sc_proto::JobId>()
		.unwrap();
	assert!(n.exec.cancel(wide_id));
	// Before it would look again by itself. Its run takes as long as a busy machine needs.
	let t = Instant::now();
	eventually("narrow2 admitted", || in_state(n.exec.running(), "queued") == 0).await;
	assert!(t.elapsed() < Duration::from_secs(4), "{:?}", t.elapsed());
	let res = narrow2.0.await.unwrap();
	let (mut evs, mut rx) = (Vec::new(), narrow2.1);
	while let Some(e) = rx.recv().await {
		evs.push(e);
	}
	res.unwrap();
	assert_eq!(output(&evs, Stream::Stdout), "unblocked\n");
	assert!(n.exec.slots().room > 0);
	fs::write(&stop1, "").unwrap();
	narrow1.0.await.unwrap().unwrap();
	let _ = wide.0.await;
}

/// Like `Net`, with a per-job gate that pauses `Blob`/`InputsDone` frames after `Need` (so a test can hold a job
/// inside `sync_in`) and records which jobs received `Accepted` or `Need`.
struct GatedNet {
	home: tempfile::TempDir,
	root: PathBuf,
	origin: Arc<Origin>,
	exec: Arc<Executor>,
	nodes: Vec<NodeStatus>,
	/// `(held_job, buffered_frames)` under one lock so `release_inputs` neither orphans nor reorders frames.
	gate: Arc<Mutex<(Option<JobId>, Vec<JobFrame>)>>,
	needed: Arc<Mutex<HashSet<JobId>>>,
	accepted: Arc<Mutex<HashSet<JobId>>>,
}

fn gated_net(alpha: Config, beta: Config) -> GatedNet {
	let home = tempfile::tempdir().unwrap();
	let root = home.path().join("project");
	fs::create_dir_all(&root).unwrap();
	let (ap, bp) = (
		Paths::from_home(&home.path().join("alpha")),
		Paths::from_home(&home.path().join("beta")),
	);
	let (atx, mut arx) = mpsc::channel::<(String, JobFrame)>(64);
	let (btx, mut brx) = mpsc::channel::<(String, JobFrame)>(64);
	let caps: Vec<sc_proto::Capability> = beta.capabilities.iter().map(declared).collect();
	let nodes = vec![
		status("alpha", 0, vec![]),
		status("beta", beta.jobs.ceiling(4), caps.clone()),
	];
	let path = std::env::var("PATH").unwrap();
	let exec = Arc::new(Executor::new(Arc::new(beta), bp, path, Arc::new(|_| true), btx));
	exec.set_caps(caps);
	let origin = Arc::new(Origin::new(Arc::new(alpha), ap, atx, Arc::new(|_| true)));
	let gate: Arc<Mutex<(Option<JobId>, Vec<JobFrame>)>> = Arc::default();
	let needed: Arc<Mutex<HashSet<JobId>>> = Arc::default();
	let accepted: Arc<Mutex<HashSet<JobId>>> = Arc::default();
	let (e2, g2) = (exec.clone(), gate.clone());
	tokio::spawn(async move {
		while let Some((_, f)) = arx.recv().await {
			let mut g = g2.lock().unwrap();
			if matches!(f.msg, JobMsg::Blob { .. } | JobMsg::InputsDone) && g.0 == Some(f.job) {
				g.1.push(f);
			} else {
				e2.deliver("alpha", f);
			}
		}
	});
	let (o2, n2, a2) = (origin.clone(), needed.clone(), accepted.clone());
	tokio::spawn(async move {
		while let Some((_, f)) = brx.recv().await {
			match &f.msg {
				JobMsg::Need { .. } => {
					n2.lock().unwrap().insert(f.job);
				}
				JobMsg::Accepted { .. } => {
					a2.lock().unwrap().insert(f.job);
				}
				_ => {}
			}
			o2.deliver("beta", f);
		}
	});
	GatedNet {
		home,
		root,
		origin,
		exec,
		nodes,
		gate,
		needed,
		accepted,
	}
}

impl GatedNet {
	fn req(&self, shell: &str) -> RunRequest {
		RunRequest {
			root: self.root.to_string_lossy().into(),
			cwd: self.root.to_string_lossy().into(),
			shell: Some(shell.into()),
			return_changed: true,
			..Default::default()
		}
	}

	fn start_id(
		&self,
		id: JobId,
		req: RunRequest,
	) -> (tokio::task::JoinHandle<anyhow::Result<()>>, mpsc::Receiver<JobEvent>) {
		let (tx, rx) = mpsc::channel(1024);
		let (o, nodes) = (self.origin.clone(), self.nodes.clone());
		(tokio::spawn(async move { o.run(id, req, nodes, tx).await }), rx)
	}

	fn hold_inputs(&self, id: JobId) {
		self.gate.lock().unwrap().0 = Some(id);
	}

	fn release_inputs(&self) {
		let mut g = self.gate.lock().unwrap();
		g.0 = None;
		for f in g.1.drain(..) {
			self.exec.deliver("alpha", f);
		}
	}

	fn saw_need(&self, id: JobId) -> bool {
		self.needed.lock().unwrap().contains(&id)
	}

	fn saw_accepted(&self, id: JobId) -> bool {
		self.accepted.lock().unwrap().contains(&id)
	}
}

fn vm_cap(id: &str, exclusive: bool, sandbox_ok: bool) -> sc_config::CapabilityConfig {
	sc_config::CapabilityConfig {
		id: id.into(),
		exclusive,
		sandbox_ok,
		runner: Some(sc_config::RunnerConfig {
			run: "cd {workdir}/{cwd} && sh -c {cmd_sh}".into(),
			..Default::default()
		}),
		..Default::default()
	}
}

#[tokio::test(flavor = "multi_thread")]
async fn deadlock_room_slot_vs_exclusive_vm_in_load_mode() {
	let mut beta = load_cfg("beta", Some(1));
	beta.capabilities.push(vm_cap("vm/test", true, true));
	let g = gated_net(cfg("alpha", 0), beta);
	let base = Instant::now();
	g.exec.set_clock(Arc::new(move || base));
	g.exec.set_reading(idle(4));
	write(&g.root, "a.txt", "hi\n");

	let j1 = JobId::random();
	let j2 = JobId::random();
	g.hold_inputs(j1);
	let (h1, mut rx1) = g.start_id(
		j1,
		RunRequest {
			needs: vec!["vm/test".into()],
			sandbox: true,
			..g.req("echo one")
		},
	);
	eventually("sandboxed job 1 to enter sync_in", || g.saw_need(j1)).await;

	let (h2, mut rx2) = g.start_id(
		j2,
		RunRequest {
			needs: vec!["vm/test".into()],
			queue_s: Some(30),
			no_inputs: true,
			..g.req("echo two")
		},
	);
	let evs2 = until_queued(&mut rx2).await;
	g.release_inputs();

	let (r1, evs1, r2, evs2) = tokio::time::timeout(Duration::from_secs(4), async {
		let evs1 = rest(&mut rx1, Vec::new()).await;
		let r1 = h1.await.unwrap();
		let evs2 = rest(&mut rx2, evs2).await;
		let r2 = h2.await.unwrap();
		(r1, evs1, r2, evs2)
	})
	.await
	.expect("RoomSlot vs exclusive[vm] deadlocked");
	r1.unwrap();
	r2.unwrap();
	assert_eq!(output(&evs1, Stream::Stdout), "one\n");
	assert_eq!(output(&evs2, Stream::Stdout), "two\n");
}

#[tokio::test(flavor = "multi_thread")]
async fn deadlock_ws_lock_vs_exclusive_vm_in_load_mode() {
	let mut beta = load_cfg("beta", Some(4));
	beta.capabilities.push(vm_cap("vm/test", true, true));
	let g = gated_net(cfg("alpha", 0), beta);
	let base = Instant::now();
	g.exec.set_clock(Arc::new(move || base));
	g.exec.set_reading(idle(4));
	write(&g.root, "a.txt", "hi\n");

	// Idle load-mode node, no queue_s, same origin and workspace.
	let j1 = JobId::random();
	let j2 = JobId::random();
	g.hold_inputs(j1);
	let (h1, mut rx1) = g.start_id(
		j1,
		RunRequest {
			needs: vec!["vm/test".into()],
			sandbox: true,
			..g.req("echo one")
		},
	);
	eventually("sandboxed job 1 in sync_in", || g.saw_need(j1)).await;

	let (h2, _rx2) = g.start_id(
		j2,
		RunRequest {
			needs: vec!["vm/test".into()],
			..g.req("echo two")
		},
	);
	eventually("job 2 to be refused or reach syncing", || {
		h2.is_finished() || in_state(g.exec.running(), "syncing") == 2
	})
	.await;
	if !h2.is_finished() {
		tokio::time::sleep(Duration::from_millis(50)).await;
	}
	g.release_inputs();

	let (r1, evs1, r2) = tokio::time::timeout(Duration::from_secs(4), async {
		let evs1 = rest(&mut rx1, Vec::new()).await;
		let r1 = h1.await.unwrap();
		let r2 = h2.await.unwrap();
		(r1, evs1, r2)
	})
	.await
	.expect("ws_lock vs exclusive[vm] deadlocked");
	r1.unwrap();
	assert_eq!(output(&evs1, Stream::Stdout), "one\n");
	let e2 = format!("{:#}", r2.unwrap_err());
	assert!(e2.contains("vm/test is busy"), "{e2}");
}

#[tokio::test(flavor = "multi_thread")]
async fn deadlock_admit_reload_slots_to_load_ws_lock_vs_exclusive() {
	let mut beta = cfg("beta", 2);
	beta.capabilities.push(vm_cap("vm/test", true, true));
	let g = gated_net(cfg("alpha", 0), beta);
	let base = Instant::now();
	g.exec.set_clock(Arc::new(move || base));
	g.exec.set_reading(idle(4));
	write(&g.root, "a.txt", "hi2\n");

	// Pre-reload slots-mode job vs post-reload load-mode job on the same workspace.
	let j3 = JobId::random();
	let j4 = JobId::random();
	g.hold_inputs(j3);
	let (h3, mut rx3) = g.start_id(
		j3,
		RunRequest {
			needs: vec!["vm/test".into()],
			..g.req("echo slots")
		},
	);
	eventually("slots-mode job 3 in sync_in", || g.saw_need(j3)).await;
	g.exec.set_admit(Admit::Load);

	let (h4, mut rx4) = g.start_id(
		j4,
		RunRequest {
			needs: vec!["vm/test".into()],
			queue_s: Some(10),
			..g.req("echo load")
		},
	);
	eventually("load-mode job 4 to queue or reach syncing", || {
		in_state(g.exec.running(), "queued") == 1 || in_state(g.exec.running(), "syncing") == 2
	})
	.await;
	if in_state(g.exec.running(), "syncing") == 2 {
		tokio::time::sleep(Duration::from_millis(50)).await;
	}
	g.release_inputs();

	let (r3, evs3, r4, evs4) = tokio::time::timeout(Duration::from_secs(4), async {
		let evs3 = rest(&mut rx3, Vec::new()).await;
		let r3 = h3.await.unwrap();
		let evs4 = rest(&mut rx4, Vec::new()).await;
		let r4 = h4.await.unwrap();
		(r3, evs3, r4, evs4)
	})
	.await
	.expect("reload Slots -> Load deadlocked on ws_lock vs exclusive[vm]");
	r3.unwrap();
	r4.unwrap();
	assert_eq!(output(&evs3, Stream::Stdout), "slots\n");
	assert_eq!(output(&evs4, Stream::Stdout), "load\n");
}

#[tokio::test(flavor = "multi_thread")]
async fn deadlock_canonical_exclusive_order_sandboxed_vs_unsandboxed() {
	let mut beta = load_cfg("beta", Some(4));
	beta.capabilities.push(sc_config::CapabilityConfig {
		id: "device/a".into(),
		exclusive: true,
		..Default::default()
	});
	beta.capabilities.push(vm_cap("vm/z", true, true));
	let g = gated_net(cfg("alpha", 0), beta);
	let base = Instant::now();
	g.exec.set_clock(Arc::new(move || base));
	g.exec.set_reading(idle(4));
	write(&g.root, "a.txt", "hi\n");

	let j1 = JobId::random();
	let j2 = JobId::random();
	g.hold_inputs(j1);
	let (h1, mut rx1) = g.start_id(
		j1,
		RunRequest {
			needs: vec!["device/a".into(), "vm/z".into()],
			..g.req("echo j1")
		},
	);
	eventually("unsandboxed job 1 in sync_in", || g.saw_need(j1)).await;

	let (h2, mut rx2) = g.start_id(
		j2,
		RunRequest {
			needs: vec!["device/a".into(), "vm/z".into()],
			sandbox: true,
			queue_s: Some(10),
			no_inputs: true,
			..g.req("echo j2")
		},
	);
	eventually("sandboxed job 2 queued or waiting on exclusive", || {
		in_state(g.exec.running(), "queued") == 1 || in_state(g.exec.running(), "syncing") == 2
	})
	.await;
	if in_state(g.exec.running(), "syncing") == 2 {
		tokio::time::sleep(Duration::from_millis(50)).await;
	}
	g.release_inputs();

	let (r1, evs1, r2, evs2) = tokio::time::timeout(Duration::from_secs(4), async {
		let evs1 = rest(&mut rx1, Vec::new()).await;
		let r1 = h1.await.unwrap();
		let evs2 = rest(&mut rx2, Vec::new()).await;
		let r2 = h2.await.unwrap();
		(r1, evs1, r2, evs2)
	})
	.await
	.expect("exclusive lock order deadlocked between unsandboxed and sandboxed jobs");
	r1.unwrap();
	r2.unwrap();
	assert_eq!(output(&evs1, Stream::Stdout), "j1\n");
	assert_eq!(output(&evs2, Stream::Stdout), "j2\n");
}

#[tokio::test(flavor = "multi_thread")]
async fn deadlock_canonical_exclusive_order_swapped_runners() {
	let mut beta = load_cfg("beta", Some(4));
	beta.capabilities.push(vm_cap("vm/a/1", true, false));
	beta.capabilities.push(vm_cap("vm/b/1", true, false));
	let g = gated_net(cfg("alpha", 0), beta);
	let base = Instant::now();
	g.exec.set_clock(Arc::new(move || base));
	g.exec.set_reading(idle(4));
	write(&g.root, "a.txt", "hi2\n");

	let j3 = JobId::random();
	let j4 = JobId::random();
	g.hold_inputs(j3);
	let (h3, mut rx3) = g.start_id(
		j3,
		RunRequest {
			needs: vec!["vm/a".into(), "vm/b/1".into()],
			..g.req("echo j3")
		},
	);
	eventually("job 3 in sync_in", || g.saw_need(j3)).await;

	let (h4, mut rx4) = g.start_id(
		j4,
		RunRequest {
			needs: vec!["vm/a/1".into(), "vm/b".into()],
			queue_s: Some(10),
			no_inputs: true,
			..g.req("echo j4")
		},
	);
	eventually("job 4 queued or waiting on exclusive", || {
		in_state(g.exec.running(), "queued") == 1 || in_state(g.exec.running(), "syncing") == 2
	})
	.await;
	if in_state(g.exec.running(), "syncing") == 2 {
		tokio::time::sleep(Duration::from_millis(50)).await;
	}
	g.release_inputs();

	let (r3, evs3, r4, evs4) = tokio::time::timeout(Duration::from_secs(4), async {
		let evs3 = rest(&mut rx3, Vec::new()).await;
		let r3 = h3.await.unwrap();
		let evs4 = rest(&mut rx4, Vec::new()).await;
		let r4 = h4.await.unwrap();
		(r3, evs3, r4, evs4)
	})
	.await
	.expect("swapped runner need specificity deadlocked");
	r3.unwrap();
	r4.unwrap();
	assert_eq!(output(&evs3, Stream::Stdout), "j3\n");
	assert_eq!(output(&evs4, Stream::Stdout), "j4\n");
}

#[tokio::test(flavor = "multi_thread")]
async fn two_sandboxed_jobs_on_non_exclusive_sandbox_ok_runner_never_overlap() {
	let mut beta = load_cfg("beta", Some(4));
	beta.capabilities.push(vm_cap("vm/sandboxed", false, true));
	let n = net(cfg("alpha", 0), beta);
	let _clock = fake_clock(&n);
	n.exec.set_reading(idle(4));

	let lockdir = n.home.path().join("vm-lock");
	let started = n.home.path().join("started");
	let stop = n.home.path().join("stop");
	let first_cmd = format!(
		"mkdir '{0}' || exit 9; : > '{1}'; while [ ! -e '{2}' ]; do sleep 0.05; done; rmdir '{0}'",
		lockdir.display(),
		started.display(),
		stop.display()
	);
	let (h1, mut rx1) = n.start(RunRequest {
		needs: vec!["vm/sandboxed".into()],
		sandbox: true,
		no_inputs: true,
		..n.req(&first_cmd)
	});
	eventually("first sandboxed job inside runner", || started.exists()).await;

	// Load mode without queue_s: refused at once instead of overlapping.
	let (r2, evs2) = n
		.run(RunRequest {
			needs: vec!["vm/sandboxed".into()],
			sandbox: true,
			no_inputs: true,
			..n.req(&format!("mkdir '{0}' || exit 9; rmdir '{0}'", lockdir.display()))
		})
		.await;
	let e2 = format!(
		"{:#}",
		r2.expect_err(&format!("second sandboxed job overlapped: {evs2:?}"))
	);
	assert!(e2.contains("vm/sandboxed is busy"), "{e2}");

	// Load mode with queue_s: queues and runs only after job 1 releases the runner.
	let (h3, mut rx3) = n.start(RunRequest {
		needs: vec!["vm/sandboxed".into()],
		sandbox: true,
		queue_s: Some(10),
		no_inputs: true,
		..n.req(&format!(
			"mkdir '{0}' || exit 9; rmdir '{0}'; echo second",
			lockdir.display()
		))
	});
	let evs3 = until_queued(&mut rx3).await;
	assert_eq!(in_state(n.exec.running(), "running"), 1, "{:?}", n.exec.running());
	fs::write(&stop, "").unwrap();
	let evs1 = rest(&mut rx1, Vec::new()).await;
	h1.await.unwrap().unwrap();
	assert_eq!(exit_code(&evs1), Some(0), "{evs1:?}");
	let evs3 = rest(&mut rx3, evs3).await;
	h3.await.unwrap().unwrap();
	assert_eq!(exit_code(&evs3), Some(0), "{evs3:?}");
	assert_eq!(output(&evs3, Stream::Stdout), "second\n");

	// Fixed-slot mode keeps what it did: a runner without `exclusive = true` takes jobs side by side.
	n.exec.set_admit(Admit::Slots);
	let (inside, leave) = (n.home.path().join("inside"), n.home.path().join("leave"));
	let (ha, mut rxa) = n.start(RunRequest {
		needs: vec!["vm/sandboxed".into()],
		sandbox: true,
		no_inputs: true,
		..n.req(&format!(
			": > '{}'; while [ ! -e '{}' ]; do sleep 0.05; done",
			inside.display(),
			leave.display()
		))
	});
	eventually("first slots-mode job inside runner", || inside.exists()).await;
	let (rb, evsb) = n
		.run(RunRequest {
			needs: vec!["vm/sandboxed".into()],
			sandbox: true,
			no_inputs: true,
			..n.req("echo together")
		})
		.await;
	rb.unwrap_or_else(|e| panic!("{e:#}: {evsb:?}"));
	assert_eq!(output(&evsb, Stream::Stdout), "together\n");
	fs::write(&leave, "").unwrap();
	let evsa = rest(&mut rxa, Vec::new()).await;
	ha.await.unwrap().unwrap();
	assert_eq!(exit_code(&evsa), Some(0), "{evsa:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_sandboxed_job_waiting_for_a_busy_exclusive_runner_holds_no_room_and_sends_no_accepted() {
	let mut beta = load_cfg("beta", Some(2));
	beta.jobs.cpus_per_job = 1;
	beta.capabilities.push(vm_cap("vm/sandboxed", true, true));
	let g = gated_net(cfg("alpha", 0), beta);
	let base = Instant::now();
	g.exec.set_clock(Arc::new(move || base));
	// 10 GB total (1024 MB floor), 4000 MB avail -> 2976 MB free.
	// Job 1 takes 1000 MB -> 1976 MB left (>= 1024 MB for a plain job).
	// Queued sandboxed Job 3 asks 2500 MB -> pinning young memory while waiting would block the plain job.
	g.exec.set_reading(Reading {
		mem_total_mb: Some(10_000),
		mem_avail_mb: Some(4_000),
		..idle(4)
	});
	let (stop1, stop3) = (g.home.path().join("stop1"), g.home.path().join("stop3"));
	let blocking_req = |stop: &Path| RunRequest {
		no_inputs: true,
		..g.req(&format!("while [ ! -e '{}' ]; do sleep 0.05; done", stop.display()))
	};
	let j1 = JobId::random();
	let (h1, _rx1) = g.start_id(
		j1,
		RunRequest {
			needs: vec!["vm/sandboxed".into()],
			mem_mb: Some(1_000),
			..blocking_req(&stop1)
		},
	);
	eventually("job 1 running on vm", || in_state(g.exec.running(), "running") == 1).await;

	// Without queue_s: refused at once, never Accepted.
	let j2 = JobId::random();
	let (h2, _rx2) = g.start_id(
		j2,
		RunRequest {
			needs: vec!["vm/sandboxed".into()],
			sandbox: true,
			no_inputs: true,
			..g.req("echo nope")
		},
	);
	let r2 = tokio::time::timeout(Duration::from_secs(2), h2)
		.await
		.expect("non-queued sandboxed job on busy exclusive runner hung")
		.unwrap();
	let e2 = format!("{:#}", r2.expect_err("non-queued sandboxed job must be refused"));
	assert!(e2.contains("vm/sandboxed is busy"), "{e2}");
	assert!(!g.saw_accepted(j2), "refused job must send no Accepted");

	// With queue_s: waits without holding max_jobs, memory or starting its run-time timer, and sends no Accepted.
	let j3 = JobId::random();
	let (h3, mut rx3) = g.start_id(
		j3,
		RunRequest {
			needs: vec!["vm/sandboxed".into()],
			sandbox: true,
			queue_s: Some(30),
			mem_mb: Some(2_500),
			timeout_s: Some(1),
			..blocking_req(&stop3)
		},
	);
	let _ = tokio::time::timeout(Duration::from_secs(2), until_queued(&mut rx3))
		.await
		.expect("sandboxed job 3 never queued");
	assert!(!g.saw_accepted(j3), "waiting sandboxed job must send no Accepted");
	assert_eq!(
		g.exec.slots().busy,
		1,
		"waiting sandboxed job must not count toward max_jobs"
	);
	assert!(
		g.exec.slots().room > 0,
		"waiting sandboxed job must not zero room while waiting on runner"
	);

	// Plain job still fits (proves job 3 holds neither max_jobs nor 2500 MB young memory).
	let jp = JobId::random();
	let (hp, mut rxp) = g.start_id(
		jp,
		RunRequest {
			no_inputs: true,
			..g.req("echo plain")
		},
	);
	let evsp = tokio::time::timeout(Duration::from_secs(3), rest(&mut rxp, Vec::new()))
		.await
		.expect("plain job blocked while sandboxed job waited on runner");
	hp.await.unwrap().expect("plain job must fit");
	assert_eq!(output(&evsp, Stream::Stdout), "plain\n");

	// Wait past job 3's 1 s timeout_s while it still waits for the runner: its run time has not started yet.
	tokio::time::sleep(Duration::from_millis(1200)).await;
	assert!(!g.saw_accepted(j3), "still waiting: must not have sent Accepted");
	assert!(
		!h3.is_finished(),
		"run-time timer must not fire while waiting on runner"
	);

	// Job 3 may end as soon as it starts: its 1 s limit is short on a slow machine.
	fs::write(&stop3, "").unwrap();
	fs::write(&stop1, "").unwrap();
	h1.await.unwrap().unwrap();
	h3.await.unwrap().unwrap();
	assert!(g.saw_accepted(j3), "job 3 sends Accepted once it starts");
}
