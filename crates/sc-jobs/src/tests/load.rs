//! Admission by measured room (`jobs.admit = "load"`): readings and the clock are set by the test, never measured.

use super::*;
use crate::Reading;
use crate::admit::WARM_UP;
use sc_config::Admit;
use std::sync::atomic::AtomicU64;

fn load_cfg(name: &str, max_jobs: Option<u32>) -> Config {
	let mut c = cfg(name, 0);
	(c.jobs.admit, c.jobs.max_jobs) = (Admit::Load, max_jobs);
	c
}

fn idle(cpus: u32) -> Reading {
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
fn blocking(n: &Net, stop: &Path) -> RunRequest {
	RunRequest {
		no_inputs: true,
		..n.req(&format!("while [ ! -e '{}' ]; do sleep 0.1; done", stop.display()))
	}
}

fn in_state(states: Vec<sc_proto::api::JobSummary>, state: &str) -> usize {
	states.iter().filter(|j| j.state == state).count()
}

async fn until_queued(rx: &mut mpsc::Receiver<JobEvent>) -> Vec<JobEvent> {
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

async fn rest(rx: &mut mpsc::Receiver<JobEvent>, mut evs: Vec<JobEvent>) -> Vec<JobEvent> {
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
	let e = n.exec.check_group("alpha", &s, &[], Some(&g)).unwrap_err();
	assert!(e.contains("group team") && e.contains("max_jobs"), "{e}");
	assert!(
		n.exec.check("alpha", &s, &[]).is_ok(),
		"outside the group there is room"
	);
	n.exec.set_reading(Reading { in_use: true, ..busy });
	let e = n.exec.check("alpha", &s, &[]).unwrap_err();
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
	let e = n.exec.check("alpha", &spec(vec![]), &[]).unwrap_err();
	assert_eq!(e, "this node runs no jobs");
	assert_eq!(n.exec.slots().max, 0);
}
