//! What a job asks of its node: CPUs, GPUs, a memory cap, a shared workspace; and a node that drains.

use super::*;
use crate::Reading;
use sc_caps::GpuDevice;
use sc_config::Admit;

/// The stdout of a job that must succeed.
async fn stdout(n: &Net, req: RunRequest) -> String {
	let (r, evs) = n.run(req).await;
	r.unwrap_or_else(|e| panic!("{e:#}: {evs:?}"));
	assert_eq!(exit_code(&evs), Some(0), "{evs:?}");
	output(&evs, Stream::Stdout).trim().into()
}

async fn refusal(n: &Net, req: RunRequest) -> String {
	format!("{:#}", n.run(req).await.0.unwrap_err())
}

fn load_mode(mut c: Config) -> Config {
	(c.jobs.admit, c.jobs.max_jobs) = (Admit::Load, None);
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

fn gpu_cap(id: &str, count: u32) -> sc_proto::Capability {
	let mut c = sc_proto::Capability {
		id: id.into(),
		..Default::default()
	};
	c.attrs.insert("count".into(), count.to_string());
	c
}

/// beta with `a` devices of model a and one of model b.
fn with_gpus(n: &mut Net, a: u32) {
	let caps = vec![gpu_cap("gpu/nvidia/a", a), gpu_cap("gpu/nvidia/b", 1)];
	let device = |cap: &str, id: String| GpuDevice {
		cap: cap.into(),
		var: "CUDA_VISIBLE_DEVICES",
		id,
	};
	let mut devices: Vec<_> = (0..a).map(|i| device("gpu/nvidia/a", format!("GPU-a{i}"))).collect();
	devices.push(device("gpu/nvidia/b", "GPU-b0".into()));
	n.nodes[1].info.caps = caps.clone();
	// The origin's view never changes here, so the executor is what refuses.
	n.nodes[1].info.slots.gpus_free = Some(16);
	n.exec.set_caps(caps);
	n.exec.set_gpus(devices);
}

fn gpu_req(n: &Net, needs: &[&str], gpus: Option<u32>, script: &str) -> RunRequest {
	RunRequest {
		no_inputs: true,
		needs: needs.iter().map(ToString::to_string).collect(),
		gpus,
		queue_s: Some(25),
		..n.req(script)
	}
}

/// Fails with 9 when another job has one of its devices at the same time; prints its devices.
fn claim_devices(n: &Net) -> String {
	format!(
		"cd '{}'; for d in $(echo $CUDA_VISIBLE_DEVICES | tr , ' '); do mkdir $d || exit 9; done; sleep 0.3; \
		 for d in $(echo $CUDA_VISIBLE_DEVICES | tr , ' '); do rmdir $d; done; echo $CUDA_VISIBLE_DEVICES",
		n.home.path().display()
	)
}

// `nproc` is a command of Linux.
#[cfg(target_os = "linux")]
#[tokio::test(flavor = "multi_thread")]
async fn a_job_gets_the_cpus_it_asks_for_up_to_the_cap() {
	if crate::run::ncpus() < 3 {
		eprintln!("skipped: needs 3 CPUs");
		return;
	}
	let mut beta = cfg("beta", 2);
	beta.jobs.max_cpus_per_job = 3;
	let mut n = net(cfg("alpha", 0), beta);
	n.nodes[1].info.slots.cpus_max = 64;
	assert_eq!(n.exec.slots().cpus_max, 3);
	let ask = |cpus| RunRequest {
		cpus,
		..n.req("echo $CARGO_BUILD_JOBS $(nproc)")
	};
	assert_eq!(stdout(&n, ask(None)).await, "1 1", "the usual width");
	let out = stdout(&n, ask(Some(3))).await;
	assert!(out.starts_with("3 "), "{out}");
	if sc_config::os::which("taskset", &std::env::var("PATH").unwrap()).is_some() {
		assert_eq!(out, "3 3", "pinned to as many");
	}
	let e = refusal(&n, ask(Some(4))).await;
	assert!(e.contains("asks 4 CPUs, one job gets at most 3 here"), "{e}");
	let e = refusal(&n, ask(Some(0))).await;
	assert!(e.contains("asks for 0 CPUs or GPUs"), "{e}");
	// A group's width is the cap of its jobs.
	n.set_group(Some(GroupConfig {
		cpus_per_job: 2,
		sandbox: false,
		..Default::default()
	}));
	let e = refusal(&n, ask(Some(3))).await;
	assert!(e.contains("at most 2 here"), "{e}");
}

#[tokio::test(flavor = "multi_thread")]
async fn load_mode_charges_a_job_the_cpus_it_asks_for() {
	let mut beta = load_mode(cfg("beta", 0));
	beta.jobs.cpus_per_job = 2;
	let mut n = net(cfg("alpha", 0), beta);
	n.nodes[1].info.slots.cpus_max = 64;
	// 8 CPUs, 1 kept.
	n.exec.set_reading(idle(8));
	let stop = n.home.path().join("stop");
	let hold = |cpus| RunRequest {
		no_inputs: true,
		cpus,
		..n.req(&format!("while [ ! -e '{}' ]; do sleep 0.1; done", stop.display()))
	};
	if crate::run::ncpus() < 2 {
		eprintln!("skipped: needs 2 CPUs");
		return;
	}
	let held: Vec<_> = (0..5).map(|_| n.start(hold(Some(1)))).collect();
	eventually("five narrow jobs to run", || n.exec.slots().busy == 5).await;
	let wide = n.start(hold(Some(2)));
	eventually("a wide one next to them", || n.exec.slots().busy == 6).await;
	let e = refusal(&n, hold(Some(1))).await;
	assert!(
		e.contains("no room now: 0.0 of 8 CPUs free for jobs, a job takes 1"),
		"{e}"
	);
	fs::write(&stop, "").unwrap();
	for (h, _rx) in held.into_iter().chain([wide]) {
		h.await.unwrap().unwrap();
	}
}

/// Two jobs that want 2 of 3 devices each take them whole, one after the other, in both modes.
#[tokio::test(flavor = "multi_thread")]
async fn wide_gpu_jobs_never_share_a_device_nor_deadlock() {
	for load in [false, true] {
		let beta = cfg("beta", 8);
		let mut n = net(cfg("alpha", 0), if load { load_mode(beta) } else { beta });
		n.exec.set_reading(idle(16));
		with_gpus(&mut n, 3);
		assert_eq!(n.exec.slots().gpus_free, Some(4));
		let script = claim_devices(&n);
		let started: Vec<_> = (0..4)
			.map(|_| n.start(gpu_req(&n, &["gpu/nvidia/a"], Some(2), &script)))
			.collect();
		for (h, mut rx) in started {
			let mut evs = Vec::new();
			while let Some(e) = rx.recv().await {
				evs.push(e);
			}
			h.await
				.unwrap()
				.unwrap_or_else(|e| panic!("load {load}: {e:#}: {evs:?}"));
			assert_eq!(exit_code(&evs), Some(0), "load {load}: {evs:?}");
			assert_eq!(output(&evs, Stream::Stdout).trim().split(',').count(), 2, "{evs:?}");
		}
		eventually("every device to come back", || n.exec.slots().gpus_free == Some(4)).await;
	}
}

#[tokio::test(flavor = "multi_thread")]
async fn a_gpu_job_sees_its_devices_only() {
	let mut n = net(cfg("alpha", 0), cfg("beta", 8));
	with_gpus(&mut n, 2);
	let show = "echo $CUDA_VISIBLE_DEVICES";
	assert_eq!(stdout(&n, gpu_req(&n, &["gpu/nvidia/b"], None, show)).await, "GPU-b0");
	assert_eq!(stdout(&n, gpu_req(&n, &[], Some(2), show)).await, "GPU-a0,GPU-a1");
	assert_eq!(
		stdout(&n, gpu_req(&n, &[], None, show)).await,
		"",
		"no GPU was asked for"
	);
	let mut own = gpu_req(&n, &["gpu"], Some(1), show);
	own.env.insert("CUDA_VISIBLE_DEVICES".into(), "mine".into());
	assert_eq!(stdout(&n, own).await, "mine", "a job that sets it keeps it");
	// The origin's view lags: the executor refuses by its own table.
	n.nodes[1].info.caps = vec![gpu_cap("gpu/nvidia/a", 8)];
	let e = refusal(&n, gpu_req(&n, &[], Some(3), show)).await;
	assert!(e.contains("asks 3 GPUs of one model, there are 2 here"), "{e}");
	n.exec.set_gpus(Vec::new());
	assert_eq!(n.exec.slots().gpus_free, None);
	let e = refusal(&n, gpu_req(&n, &[], Some(2), show)).await;
	assert!(e.contains("cannot be told apart"), "{e}");
}

/// Without a count, slots mode runs GPU jobs side by side, spread over the devices; load mode gives each its own.
#[tokio::test(flavor = "multi_thread")]
async fn gpu_jobs_without_a_count_share_in_slots_mode_only() {
	for load in [false, true] {
		let beta = cfg("beta", 8);
		let mut n = net(cfg("alpha", 0), if load { load_mode(beta) } else { beta });
		n.exec.set_reading(idle(16));
		with_gpus(&mut n, 2);
		let stop = n.home.path().join("stop");
		let script = format!(
			"echo $CUDA_VISIBLE_DEVICES > '{}'/seen-$$; while [ ! -e '{}' ]; do sleep 0.05; done",
			n.home.path().display(),
			stop.display()
		);
		let held: Vec<_> = (0..3)
			.map(|_| n.start(gpu_req(&n, &["gpu/nvidia/a"], None, &script)))
			.collect();
		let seen = || -> Vec<String> {
			let files = fs::read_dir(n.home.path()).unwrap().flatten();
			let mut s: Vec<String> = files
				.filter(|f| f.file_name().to_string_lossy().starts_with("seen-"))
				.map(|f| fs::read_to_string(f.path()).unwrap().trim().into())
				.collect();
			s.sort();
			s
		};
		let n_run = if load { 2 } else { 3 };
		eventually("the jobs to run", || {
			let s = seen();
			s.len() == n_run && s.iter().all(|s| !s.is_empty())
		})
		.await;
		let s = seen();
		assert!(
			s.contains(&"GPU-a0".into()) && s.contains(&"GPU-a1".into()),
			"{load}: {s:?}"
		);
		if load {
			let states = n.exec.running();
			assert_eq!(states.iter().filter(|j| j.state == "queued").count(), 1, "{states:?}");
		}
		fs::write(&stop, "").unwrap();
		for (h, mut rx) in held {
			while rx.recv().await.is_some() {}
			h.await.unwrap().unwrap();
		}
	}
}

/// A job run in place for this node's own asker takes its devices from the same table.
#[tokio::test(flavor = "multi_thread")]
async fn a_job_run_here_takes_devices_too() {
	let mut n = net(cfg("alpha", 0), cfg("beta", 8));
	with_gpus(&mut n, 1);
	let here = Here::with(&n, cfg("beta", 8));
	let script = claim_devices(&n);
	let mine = here.start(JobId::random(), gpu_req(&n, &["gpu/nvidia/a"], Some(1), &script));
	let theirs = stdout(&n, gpu_req(&n, &["gpu/nvidia/a"], Some(1), &script)).await;
	assert_eq!(theirs, "GPU-a0");
	mine.await.unwrap().unwrap();
}

fn shared(n: &Net, script: &str) -> RunRequest {
	RunRequest {
		shared: true,
		return_changed: false,
		queue_s: Some(25),
		..n.req(script)
	}
}

/// Ends once the files `mine` and `other` both exist, so only a job that overlaps the other one succeeds.
fn meet(n: &Net, mine: &str, other: &str) -> String {
	let d = n.home.path().display();
	format!(
		"cat a.txt; touch '{d}/{mine}'; i=0; while [ ! -e '{d}/{other}' ]; do i=$((i+1)); [ $i -gt 150 ] && exit 9; \
		 sleep 0.1; done"
	)
}

#[tokio::test(flavor = "multi_thread")]
async fn shared_jobs_overlap_in_one_copy_and_a_writer_gets_its_turn() {
	let n = net(cfg("alpha", 0), cfg("beta", 8));
	write(&n.root, "a.txt", "one\n");
	// Both start with nothing synced yet: the first syncs for both.
	let (a, b) = (meet(&n, "a", "b"), meet(&n, "b", "a"));
	let (ra, rb) = tokio::join!(n.run(shared(&n, &a)), n.run(shared(&n, &b)));
	let mut files = 0;
	for (r, evs) in [ra, rb] {
		r.unwrap_or_else(|e| panic!("{e:#}: {evs:?}"));
		assert_eq!(exit_code(&evs), Some(0), "they did not overlap: {evs:?}");
		assert_eq!(output(&evs, Stream::Stdout), "one\n");
		files += synced_files(&evs);
	}
	assert_eq!(files, 1, "one sync for both");

	// An ordinary job waits for the sharing one, and a sharing job that comes later waits for it in turn.
	let d = n.home.path().display().to_string();
	let (h1, mut r1) = n.start(shared(
		&n,
		&format!("touch '{d}/in'; while [ ! -e '{d}/go' ]; do sleep 0.05; done; echo r1 >> '{d}/order'"),
	));
	eventually("the reader to run", || n.home.path().join("in").exists()).await;
	let (h2, mut r2) = n.start(RunRequest {
		return_changed: false,
		queue_s: Some(25),
		..n.req(&format!("echo w >> '{d}/order'; echo changed > a.txt"))
	});
	eventually("the writer to wait", || n.exec.writer_waits()).await;
	let (h3, mut r3) = n.start(shared(&n, &format!("echo r2 >> '{d}/order'; cat a.txt")));
	eventually("the second reader to wait", || n.exec.running().len() == 3).await;
	assert!(!n.home.path().join("order").exists());
	fs::write(n.home.path().join("go"), "").unwrap();
	let mut last = Vec::new();
	for (h, rx) in [(h1, &mut r1), (h2, &mut r2), (h3, &mut r3)] {
		last.clear();
		while let Some(e) = rx.recv().await {
			last.push(e);
		}
		h.await.unwrap().unwrap();
	}
	assert_eq!(read(n.home.path(), "order"), "r1\nw\nr2\n");
	assert_eq!(
		output(&last, Stream::Stdout),
		"one\n",
		"the writer's change was synced away"
	);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_shared_copy_in_use_is_not_the_oldest_one() {
	let n = net(cfg("alpha", 0), cfg("beta", 4));
	write(&n.root, "a.txt", "one\n");
	assert_eq!(stdout(&n, shared(&n, "cat a.txt")).await, "one");
	let record = fs::read_dir(n.beta.workspaces().join("alpha"))
		.unwrap()
		.map(|e| e.unwrap().path())
		.find(|p| p.to_string_lossy().ends_with(".manifest.json"))
		.unwrap();
	let old = std::time::SystemTime::now() - Duration::from_secs(3600);
	let f = fs::File::options().write(true).open(&record).unwrap();
	f.set_modified(old).unwrap();
	assert_eq!(stdout(&n, shared(&n, "cat a.txt")).await, "one");
	assert!(fs::metadata(&record).unwrap().modified().unwrap() > old + Duration::from_secs(1800));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_shared_copy_is_synced_again_when_a_job_changed_it() {
	let n = net(cfg("alpha", 0), cfg("beta", 4));
	write(&n.root, "a.txt", "one\n");
	assert_eq!(stdout(&n, shared(&n, "cat a.txt; echo bad > a.txt")).await, "one");
	assert_eq!(
		stdout(&n, shared(&n, "cat a.txt")).await,
		"one",
		"a sharing job's change"
	);
	write(&n.root, "a.txt", "two\n");
	assert_eq!(stdout(&n, shared(&n, "cat a.txt")).await, "two", "another manifest");
	let e = refusal(
		&n,
		RunRequest {
			return_changed: true,
			..shared(&n, "true")
		},
	)
	.await;
	assert!(e.contains("brings back no changed files"), "{e}");
	let out = RunRequest {
		outputs: vec!["out.txt".into()],
		..shared(&n, "echo made > out.txt")
	};
	stdout(&n, out).await;
	assert_eq!(read(&n.root, "out.txt"), "made\n");
}

/// Each `no_inputs` job has a folder of its own: its lock goes with it.
#[tokio::test(flavor = "multi_thread")]
async fn the_locks_of_folders_no_job_uses_are_dropped() {
	let n = net(cfg("alpha", 0), cfg("beta", 2));
	for i in 0..3 {
		let no_inputs = i < 2;
		stdout(
			&n,
			RunRequest {
				no_inputs,
				..n.req("true")
			},
		)
		.await;
	}
	eventually("the locks to go", || n.exec.workspace_locks() == 0).await;
	stdout(&n, shared(&n, "true")).await;
	eventually("the job to end", || n.exec.running().is_empty()).await;
	assert_eq!(n.exec.workspace_locks(), 1, "a folder in step is remembered");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_draining_node_refuses_new_and_waiting_jobs_and_lets_running_ones_end() {
	for load in [false, true] {
		let mut beta = cfg("beta", 2);
		beta.capabilities.push(CapabilityConfig {
			id: "dev/thing".into(),
			exclusive: true,
			..Default::default()
		});
		beta.jobs.max_jobs = Some(1);
		if load {
			beta.jobs.admit = Admit::Load;
		}
		let n = net(cfg("alpha", 0), beta);
		n.exec.set_reading(idle(4));
		let stop = n.home.path().join("stop");
		let wait = format!("while [ ! -e '{}' ]; do sleep 0.05; done; echo ended", stop.display());
		let (h, mut rx) = n.start(n.req(&wait));
		eventually("a job to run", || n.exec.running().iter().any(|j| j.state == "running")).await;
		let (q, mut qrx) = n.start(RunRequest {
			queue_s: Some(600),
			..n.req("echo never")
		});
		eventually("a job to wait", || n.exec.running().iter().any(|j| j.state == "queued")).await;
		n.exec.drain(true);
		let t = Instant::now();
		while qrx.recv().await.is_some() {}
		let e = format!("{:#}", q.await.unwrap().unwrap_err());
		assert!(e.contains("this node takes no new jobs (draining)"), "{e}");
		assert!(t.elapsed() < Duration::from_secs(5), "{:?}", t.elapsed());
		assert!(n.exec.slots().draining);
		let e = refusal(&n, n.req("echo never")).await;
		assert!(e.contains("draining"), "{e}");
		fs::write(&stop, "").unwrap();
		let mut evs = Vec::new();
		while let Some(e) = rx.recv().await {
			evs.push(e);
		}
		h.await.unwrap().unwrap();
		assert_eq!(output(&evs, Stream::Stdout), "ended\n");
		n.exec.drain(false);
		eventually("the slot to come back", || n.exec.slots().busy == 0).await;
		assert_eq!(stdout(&n, n.req("echo again")).await, "again");
	}
}

/// Jobs of the node's own agents, new and waiting for a device, are refused too.
#[tokio::test(flavor = "multi_thread")]
async fn a_draining_node_refuses_its_own_jobs() {
	let n = net(cfg("alpha", 0), beta_with_dev());
	let here = Here::new(&n);
	let stop = n.home.path().join("stop");
	let wait = format!(
		"touch '{0}.in'; while [ ! -e '{0}' ]; do sleep 0.05; done",
		stop.display()
	);
	let first = here.start(JobId::random(), dev_req(&n, 0, &wait));
	eventually("the first to run", || n.home.path().join("stop.in").exists()).await;
	let second = here.start(JobId::random(), dev_req(&n, 1, "true"));
	eventually("the second to wait", || {
		here.origin.running().iter().any(|j| j.state == "queued")
	})
	.await;
	n.exec.drain(true);
	let e = format!("{:#}", second.await.unwrap().unwrap_err());
	assert!(e.contains("draining"), "{e}");
	let third = here.start(JobId::random(), dev_req(&n, 2, "true"));
	let e = format!("{:#}", third.await.unwrap().unwrap_err());
	assert!(e.contains("draining"), "{e}");
	fs::write(&stop, "").unwrap();
	first.await.unwrap().unwrap();
}

/// A job over its `--mem` ends in a real scope with a memory controller, and its stderr names the cap.
#[cfg(target_os = "linux")]
#[tokio::test(flavor = "multi_thread")]
async fn a_memory_cap_ends_a_job_over_its_ask() {
	let path = std::env::var("PATH").unwrap();
	let cg = sc_config::os::probe_cgroup_kill(&path).filter(sc_config::os::CgroupKill::has_memory);
	let (Some(cg), true) = (cg, sc_config::os::which("python3", &path).is_some()) else {
		eprintln!("skipped: needs a systemd scope with a memory controller, and python3");
		return;
	};
	let mut beta = cfg("beta", 2);
	beta.jobs.enforce_mem = true;
	let n = net(cfg("alpha", 0), beta);
	assert!(n.exec.mem_unenforced(), "no scope yet");
	n.exec.set_cgroup_kill(Some(cg));
	assert!(!n.exec.mem_unenforced());
	let take = |mb: u32| RunRequest {
		mem_mb: Some(100),
		..n.req(&format!("python3 -c 'x = bytearray({mb} << 20); print(len(x) >> 20)'"))
	};
	assert_eq!(stdout(&n, take(20)).await, "20");
	let (_, evs) = n.run(take(400)).await;
	assert_ne!(exit_code(&evs), Some(0), "{evs:?}");
	let err = output(&evs, Stream::Stderr);
	assert!(err.contains("gets the 100 MB it asked for"), "{err}");
}
