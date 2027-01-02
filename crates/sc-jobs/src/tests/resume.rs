//! Restarts (DESIGN.md, Jobs, Restarts), the executor's side: it keeps a job's frames until its origin has them,
//! sends them again to that origin alone, and holds a finished job until then.

use super::*;

mod silent;
mod window;

/// An executor alone that holds a finished job for `grace_s`, with its outgoing frames collected.
/// `cfg` with `jobs.resume` on, as by default, whatever a test helper sets.
fn rcfg(name: &str, max_jobs: u32) -> Config {
	let mut c = cfg(name, max_jobs);
	c.jobs.resume = true;
	c
}

fn executor(home: &Path, grace_s: u64) -> (Executor, mpsc::Receiver<(String, JobFrame)>) {
	let mut c = rcfg("beta", 2);
	c.jobs.orphan_grace_s = grace_s;
	// Whatever room this machine has.
	c.stash.min_free_gb = 0;
	executor_with(home, c)
}

fn executor_with(home: &Path, c: Config) -> (Executor, mpsc::Receiver<(String, JobFrame)>) {
	let (tx, rx) = mpsc::channel(64);
	let e = Executor::new(
		Arc::new(c),
		Paths::from_home(home),
		std::env::var("PATH").unwrap(),
		Arc::new(|_| true),
		tx,
	);
	(e, rx)
}

async fn frame(rx: &mut mpsc::Receiver<(String, JobFrame)>) -> (String, JobFrame) {
	tokio::time::timeout(Duration::from_secs(20), rx.recv())
		.await
		.expect("no frame")
		.unwrap()
}

/// Frames to alpha until the job's last one, with their `seq`.
async fn until_end(rx: &mut mpsc::Receiver<(String, JobFrame)>) -> Vec<(u32, JobMsg)> {
	let mut out = Vec::new();
	loop {
		let (to, f) = frame(rx).await;
		assert_eq!(to, "alpha");
		let end = matches!(f.msg, JobMsg::Done | JobMsg::Error { .. } | JobMsg::Rejected { .. });
		out.push((f.seq, f.msg));
		if end {
			return out;
		}
	}
}

fn resumable(shell: &str) -> JobSpec {
	JobSpec {
		shell: Some(shell.into()),
		no_inputs: true,
		return_changed: true,
		resume: true,
		..spec(vec![])
	}
}

fn cbor(m: &JobMsg) -> Vec<u8> {
	sc_proto::codec::to_cbor(m).unwrap()
}

fn refusal(f: &JobFrame) -> &str {
	match &f.msg {
		JobMsg::Error { reason, .. } if f.seq == 0 => reason,
		m => panic!("expected a refusal, got {} (seq {})", crate::job_msg_name(m), f.seq),
	}
}

fn state(e: &Executor) -> Vec<String> {
	e.running().into_iter().map(|j| j.state).collect()
}

/// With the key off an executor holds no job and keeps no frame, whatever the spec says.
#[tokio::test(flavor = "multi_thread")]
async fn an_executor_with_the_key_off_holds_nothing() {
	let home = tempfile::tempdir().unwrap();
	let mut c = cfg("beta", 2);
	c.jobs.resume = false;
	// A hold would outlast the wait below.
	c.jobs.orphan_grace_s = 60;
	let (e, mut rx) = executor_with(home.path(), c);
	let job = JobId::random();
	deliver(&e, job, 0, JobMsg::Submit(resumable("echo one")));
	let sent = until_end(&mut rx).await;
	assert!(matches!(sent.last().unwrap().1, JobMsg::Done));
	eventually("the job to be let go without a Got", || e.running().is_empty()).await;
	deliver(&e, job, 0, JobMsg::Resume { after: 0 });
	let (_, f) = frame(&mut rx).await;
	assert_eq!(refusal(&f), crate::not_held(job));
}

/// A group peer's job is never held, a detached one neither, so it gets no keeper: a stranger gets no replays.
#[tokio::test(flavor = "multi_thread")]
async fn an_executor_holds_no_job_of_a_group_peer() {
	let home = tempfile::tempdir().unwrap();
	let (e, mut rx) = executor(home.path(), 60);
	let job = JobId::random();
	let submit = JobFrame {
		job,
		seq: 0,
		msg: JobMsg::Submit(JobSpec {
			detached: true,
			..resumable("echo one")
		}),
	};
	e.deliver_group("alpha", submit, Some(&team(|_| {})));
	let sent = until_end(&mut rx).await;
	assert!(matches!(sent.last().unwrap().1, JobMsg::Done), "it ran");
	eventually("the job to be let go without a Got", || e.running().is_empty()).await;
	deliver(&e, job, 0, JobMsg::Resume { after: 0 });
	assert_eq!(refusal(&frame(&mut rx).await.1), crate::not_held(job));
}

/// The next daemon tells a detached job that began, here without a keeper, from one that did not: that one may run
/// again at once, and only its late `Submit` is refused.
#[tokio::test(flavor = "multi_thread")]
async fn a_new_daemon_says_which_jobs_never_began() {
	let home = tempfile::tempdir().unwrap();
	let (e, mut rx) = executor(home.path(), 60);
	e.take_over(1, 100);
	let [runs, waits, unseen] = [(); 3].map(|()| JobId::random());
	let spec = |shell: &str, ts_ms| JobSpec {
		detached: true,
		queue_s: Some(60),
		ts_ms,
		..resumable(shell)
	};
	let sent = now_ms();
	deliver(&e, runs, 0, JobMsg::Submit(spec("echo one; sleep 60", sent)));
	while !matches!(frame(&mut rx).await.1.msg, JobMsg::Started { .. }) {}
	let other = JobId::random();
	deliver(&e, other, 0, JobMsg::Submit(spec("sleep 60", sent)));
	while !matches!(frame(&mut rx).await.1.msg, JobMsg::Started { .. }) {}
	deliver(&e, waits, 0, JobMsg::Submit(spec("echo two", sent)));
	while !matches!(frame(&mut rx).await.1.msg, JobMsg::Queued { .. }) {}

	let (new, mut out) = executor(home.path(), 60);
	new.take_over(2, 100);
	let mut ask = async |job, to| {
		let sent = Some(sc_proto::Sent { to, ts_ms: sent });
		deliver(&new, job, 0, JobMsg::Window { taken: 0, sent });
		match frame(&mut out).await.1.msg {
			JobMsg::Rejected { never: true, later, .. } => later == Some(true),
			JobMsg::Rejected { never: false, .. } => false,
			m => panic!("{}", crate::job_msg_name(&m)),
		}
	};
	assert!(!ask(runs, 1).await && !ask(other, 1).await, "they began");
	assert!(ask(waits, 1).await && ask(unseen, 1).await && ask(waits, 1).await);
	assert!(!ask(waits, 7).await, "a daemon that the list does not name");
	deliver(&new, waits, 0, JobMsg::Window { taken: 0, sent: None });
	assert_eq!(refusal(&frame(&mut out).await.1), crate::not_held(waits));
	deliver(&new, waits, 0, JobMsg::Submit(spec("echo two", sent)));
	assert!(
		matches!(frame(&mut out).await.1.msg, JobMsg::Rejected { .. }),
		"the late one"
	);
	deliver(&new, waits, 0, JobMsg::Submit(spec("echo two", sent + 1)));
	assert!(matches!(until_end(&mut out).await.last().unwrap().1, JobMsg::Done));
	for job in [waits, runs, other] {
		e.cancel(job);
	}
	eventually("the old jobs to end", || e.running().is_empty()).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn an_executor_sends_a_jobs_frames_again_and_holds_it_until_they_are_in() {
	let home = tempfile::tempdir().unwrap();
	let (e, mut rx) = executor(home.path(), 60);
	let job = JobId::random();
	let shell = "echo one; echo two >&2; printf results > out.bin";
	deliver(&e, job, 0, JobMsg::Submit(resumable(shell)));
	let sent = until_end(&mut rx).await;
	let seqs: Vec<u32> = sent.iter().map(|(s, _)| *s).collect();
	assert_eq!(seqs, (1..=sent.len() as u32).collect::<Vec<_>>(), "numbered from 1");
	let names: Vec<&str> = sent.iter().map(|(_, m)| crate::job_msg_name(m)).collect();
	for n in ["Output", "Exited", "Artefacts", "Blob", "Done"] {
		assert!(names.contains(&n), "{names:?}");
	}
	// It turns held just after `Done` goes out.
	eventually("the job to be kept after its end", || state(&e) == ["held"]).await;

	// Everything again, the results read again from the folder it still holds.
	deliver(&e, job, 0, JobMsg::Resume { after: 0 });
	for (seq, m) in &sent {
		let (_, f) = frame(&mut rx).await;
		assert_eq!((f.seq, cbor(&f.msg)), (*seq, cbor(m)));
	}
	// Only what comes after.
	let n = sent.len() as u32;
	deliver(&e, job, 0, JobMsg::Resume { after: n - 2 });
	assert_eq!(frame(&mut rx).await.1.seq, n - 1);
	assert_eq!(frame(&mut rx).await.1.seq, n);

	// Acknowledged up to its end: let go.
	deliver(&e, job, 0, JobMsg::Got { seq: n - 1 });
	tokio::time::sleep(Duration::from_millis(200)).await;
	assert_eq!(state(&e), ["held"], "one frame is not in yet");
	deliver(&e, job, 0, JobMsg::Got { seq: n });
	eventually("the job to be let go", || e.running().is_empty()).await;
	deliver(&e, job, 0, JobMsg::Resume { after: 0 });
	let (_, f) = frame(&mut rx).await;
	assert_eq!(refusal(&f), crate::not_held(job), "nothing held after the last Got");
	drop(home);
}

/// A queue of `n` frames as a job's sink.
fn frames(n: usize) -> (crate::FrameTx, mpsc::Receiver<(String, JobFrame)>) {
	let (tx, rx) = mpsc::channel(n);
	(tx.into(), rx)
}

/// A `Log` of 200 frames of 1 KiB that may send `free` bytes again beyond twice what was acknowledged.
async fn small_log(
	free: u64,
) -> (
	Arc<crate::resume::Log>,
	crate::FrameTx,
	mpsc::Receiver<(String, JobFrame)>,
	JobId,
	u64,
) {
	let kill: crate::run::KillTx = Arc::new(tokio::sync::watch::channel(None).0);
	let log = Arc::new(crate::resume::Log::with_free(kill, free));
	let (tx, mut rx) = frames(1000);
	let job = JobId::random();
	let out = JobMsg::Output {
		stream: Stream::Stdout,
		data: vec![b'x'; 1000],
	};
	for _ in 0..200 {
		log.send(&tx, "alpha", job, out.clone()).await;
	}
	while rx.try_recv().is_ok() {}
	(log, tx, rx, job, crate::run::weight(&out) as u64)
}

/// An origin that asks for every frame again, with a `Got` for each or none, gets at most the free bytes plus twice
/// what it acknowledged sent again; then the job ends.
#[tokio::test(flavor = "multi_thread")]
async fn replays_send_at_most_the_free_bytes_and_twice_what_was_acknowledged() {
	for with_got in [false, true] {
		let (log, tx, mut rx, job, w) = small_log(50_000).await;
		let (mut sent, mut acked, mut refused) = (0, 0, false);
		for k in 0..200 {
			if with_got {
				log.got(k);
				acked = u64::from(k) * w;
			}
			assert!(log.resume(k), "no replay runs");
			while let Some(after) = log.next_resume() {
				refused |= log.replay(&tx, "alpha", job, after, &|_: &str| true).await.is_err();
			}
			while let Ok((_, f)) = rx.try_recv() {
				sent += crate::run::weight(&f.msg) as u64;
			}
			assert!(
				sent <= 50_000 + 2 * acked,
				"{sent} bytes sent again, {acked} acknowledged"
			);
			if refused {
				break;
			}
		}
		assert!(refused, "the job ends");
	}
}

/// A burst of `Resume`s costs a field each: one replay runs, for the latest; one that comes while a replay runs
/// stops it after the frame it sends.
#[tokio::test(flavor = "multi_thread")]
async fn a_burst_of_resumes_runs_one_replay() {
	let (log, tx, mut rx, job, _) = small_log(1 << 30).await;
	assert_eq!((0..1000).filter(|_| log.resume(0)).count(), 1);
	assert!(!log.resume(150));
	let mut replays = 0;
	while let Some(after) = log.next_resume() {
		replays += 1;
		log.replay(&tx, "alpha", job, after, &|_: &str| true).await.unwrap();
	}
	assert_eq!(replays, 1);
	let seqs: Vec<u32> = std::iter::from_fn(|| rx.try_recv().ok().map(|f| f.1.seq)).collect();
	assert_eq!(seqs, (151..=200).collect::<Vec<_>>());

	// A queue of one frame holds the replay up after its first.
	let (one, mut out) = frames(1);
	assert!(log.resume(0));
	let l = log.clone();
	let run = tokio::spawn(async move {
		while let Some(after) = l.next_resume() {
			l.replay(&one, "alpha", job, after, &|_: &str| true).await.unwrap();
		}
	});
	eventually("the first frame to go out", || out.len() == 1).await;
	assert!(!log.resume(190));
	let mut seqs = Vec::new();
	while let Some((_, f)) = out.recv().await {
		seqs.push(f.seq);
	}
	run.await.unwrap();
	assert_eq!(seqs[0], 1);
	assert!(
		seqs.len() <= 12 && seqs.ends_with(&(191..=200).collect::<Vec<_>>()),
		"{seqs:?}"
	);
}

/// A replay does not send into a link that is down.
#[tokio::test(flavor = "multi_thread")]
async fn a_replay_stops_while_the_link_is_down() {
	let (log, tx, mut rx, job, _) = small_log(1 << 30).await;
	assert!(log.resume(0));
	assert_eq!(log.next_resume(), Some(0));
	log.replay(&tx, "alpha", job, 0, &|_: &str| false).await.unwrap();
	assert!(rx.try_recv().is_err(), "nothing sent");
	assert_eq!(log.next_resume(), None);
	// Once the link is back it goes on from where it stopped, once.
	assert!(log.wake(), "no replay runs");
	assert!(!log.wake());
	log.serve(&tx, "alpha", job, &|_: &str| true).await.unwrap();
	let seqs: Vec<u32> = std::iter::from_fn(|| rx.try_recv().ok().map(|f| f.1.seq)).collect();
	assert_eq!(seqs, (1..=200).collect::<Vec<_>>());
}

/// A held job whose replay stopped while the link was down sends its frames once the link is back: nothing else
/// would show its origin the gap.
#[tokio::test(flavor = "multi_thread")]
async fn a_held_job_replays_when_its_origin_is_back() {
	let home = tempfile::tempdir().unwrap();
	let sees = Arc::new(AtomicBool::new(true));
	let (tx, mut rx) = mpsc::channel(64);
	let s2 = sees.clone();
	let mut c = rcfg("beta", 2);
	c.jobs.orphan_grace_s = 60;
	let e = Executor::new(
		Arc::new(c),
		Paths::from_home(home.path()),
		std::env::var("PATH").unwrap(),
		Arc::new(move |_| s2.load(Ordering::SeqCst)),
		tx,
	);
	let job = JobId::random();
	deliver(&e, job, 0, JobMsg::Submit(resumable("echo one")));
	let n = until_end(&mut rx).await.len() as u32;
	eventually("the job to be held", || state(&e) == ["held"]).await;
	sees.store(false, Ordering::SeqCst);
	deliver(&e, job, 0, JobMsg::Resume { after: 0 });
	tokio::time::sleep(Duration::from_millis(300)).await;
	assert!(rx.try_recv().is_err(), "nothing sent while the link is down");
	sees.store(true, Ordering::SeqCst);
	e.node_up("gamma");
	e.node_up("alpha");
	for seq in 1..=n {
		assert_eq!(frame(&mut rx).await.1.seq, seq);
	}
	assert_eq!(state(&e), ["held"]);
}

/// An origin that asks for the same frames again and again without taking more ends the job after a few replays; a
/// `Got` that frees a frame counts as taking more.
#[tokio::test(flavor = "multi_thread")]
async fn resumes_without_progress_end_the_job_after_a_few() {
	let (log, tx, mut rx, job, _) = small_log(1 << 40).await;
	for _ in 0..10 {
		serve_once(&log, &tx, &mut rx, job, 150).await.unwrap();
	}
	log.got(100);
	for _ in 0..crate::resume::STUCK {
		serve_once(&log, &tx, &mut rx, job, 150).await.unwrap();
	}
	let err = serve_once(&log, &tx, &mut rx, job, 150).await.unwrap_err();
	assert!(err.contains("without progress"), "{err}");
	// A replay with nothing to send costs nothing.
	let (log, tx, mut rx, job, _) = small_log(1 << 40).await;
	for _ in 0..100 {
		serve_once(&log, &tx, &mut rx, job, 200).await.unwrap();
	}
}

/// A `Resume` that a `Got` sent after it overtook starts at the first frame still held.
#[tokio::test(flavor = "multi_thread")]
async fn a_resume_overtaken_by_a_got_does_not_end_the_job() {
	let (log, tx, mut rx, job, _) = small_log(1 << 30).await;
	log.got(20);
	assert!(log.resume(5));
	log.serve(&tx, "alpha", job, &|_: &str| true).await.unwrap();
	assert_eq!(rx.try_recv().unwrap().1.seq, 21);
	while rx.try_recv().is_ok() {}
	assert!(serve_once(&log, &tx, &mut rx, job, 201).await.is_err(), "never sent");
}

/// A daemon back after a crash knows none of its jobs: the origin asks for each one that ran there, and the refusal
/// ends it. A job that still takes its inputs does not ask.
#[tokio::test(flavor = "multi_thread")]
async fn an_origin_asks_for_its_running_jobs_when_their_node_is_back() {
	let home = tempfile::tempdir().unwrap();
	let (o, _paths, mut out, req) = lone_origin(home.path());
	let mut beta = status("beta", 1, vec![]);
	beta.info.job_resume = true;
	let job = JobId::random();
	let (o2, nodes) = (o.clone(), vec![status("alpha", 0, vec![]), beta]);
	let run = tokio::spawn(async move { o2.run(job, req, nodes, mpsc::channel(64).0).await });
	out.recv().await.unwrap();
	let say = |seq, msg| o.deliver("beta", JobFrame { job, seq, msg });
	say(1, JobMsg::Accepted { cached_files: 0 });
	eventually("the job to be accepted", || {
		o.node_up("beta");
		o.running().iter().any(|j| j.state == "syncing")
	})
	.await;
	assert!(out.try_recv().is_err(), "nothing asked while it takes its inputs");
	say(
		2,
		JobMsg::Started {
			runner: None,
			stage: None,
		},
	);
	eventually("the job to run", || o.running().iter().any(|j| j.state == "running")).await;
	o.node_up("gamma");
	o.node_up("beta");
	let asked = loop {
		match frame(&mut out).await {
			(to, f) if matches!(f.msg, JobMsg::Got { .. }) => assert_eq!(to, "beta"),
			(_, f) => break f.msg,
		}
	};
	assert!(
		matches!(asked, JobMsg::Resume { after: 2 }),
		"{}",
		crate::job_msg_name(&asked)
	);
	let reason = crate::not_held(job);
	say(0, JobMsg::Error { reason, lost: true });
	let ended = tokio::time::timeout(Duration::from_secs(10), run)
		.await
		.expect("it ends");
	assert!(ended.unwrap().is_err());
}

/// One `Resume` for the frames after `after`, served, and what it sent taken.
async fn serve_once(
	log: &Arc<crate::resume::Log>,
	tx: &crate::FrameTx,
	rx: &mut mpsc::Receiver<(String, JobFrame)>,
	job: JobId,
	after: u32,
) -> Result<(), String> {
	assert!(log.resume(after), "a replay runs");
	let r = log.serve(tx, "alpha", job, &|_: &str| true).await;
	while rx.try_recv().is_ok() {}
	r
}

/// A `Resume` that replaces a running replay keeps the order: no live frame goes out between the two replays.
#[tokio::test(flavor = "multi_thread")]
async fn a_live_frame_waits_for_a_replay_that_was_replaced() {
	let (log, _tx, _rx, job, _) = small_log(1 << 30).await;
	let (one, mut out) = frames(1);
	assert!(log.resume(0));
	let (l, o) = (log.clone(), one.clone());
	let run = tokio::spawn(async move { l.serve(&o, "alpha", job, &|_: &str| true).await });
	eventually("the first frame to go out", || out.len() == 1).await;
	let (l, o) = (log.clone(), one.clone());
	let live = tokio::spawn(async move { l.send(&o, "alpha", job, JobMsg::Done).await });
	// The live frame waits on the order before the newer `Resume` comes.
	tokio::time::sleep(Duration::from_millis(200)).await;
	assert!(!log.resume(190));
	drop(one);
	let mut seqs = Vec::new();
	while let Some((_, f)) = out.recv().await {
		seqs.push(f.seq);
	}
	run.await.unwrap().unwrap();
	live.await.unwrap();
	assert!(seqs.windows(2).all(|w| w[0] < w[1]), "{seqs:?}");
	assert!(seqs.ends_with(&(191..=201).collect::<Vec<_>>()), "{seqs:?}");
}

/// Ask `e` for `job`'s frames after `after` and take them, up to its last, `n`.
async fn replayed(e: &Executor, rx: &mut mpsc::Receiver<(String, JobFrame)>, job: JobId, after: u32, n: u32) {
	deliver(e, job, 0, JobMsg::Resume { after });
	for seq in after + 1..=n {
		assert_eq!(frame(rx).await.1.seq, seq, "after {after}");
	}
}

/// A job whose link drops again and again goes on while the origin takes frames in between, in its results (no `Got`
/// comes there before the end) as in its output.
#[tokio::test(flavor = "multi_thread")]
async fn a_link_that_drops_often_does_not_end_a_job() {
	let home = tempfile::tempdir().unwrap();
	let (e, mut rx) = executor(home.path(), 60);
	let job = JobId::random();
	deliver(
		&e,
		job,
		0,
		JobMsg::Submit(resumable("for i in $(seq 60); do echo $i > f$i; done")),
	);
	let n = until_end(&mut rx).await.len() as u32;
	assert!(n > 60, "{n} frames");
	// Each gap after the origin took more.
	for after in 0..20 {
		replayed(&e, &mut rx, job, after, n).await;
	}
	// Each after a `Got` that freed frames, from below what the origin asked for before (a new daemon).
	replayed(&e, &mut rx, job, n - 1, n).await;
	for got in 20..40 {
		deliver(&e, job, 0, JobMsg::Got { seq: got });
		replayed(&e, &mut rx, job, got, n).await;
	}
	assert_eq!(state(&e), ["held"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_held_job_goes_after_the_grace_without_got() {
	let home = tempfile::tempdir().unwrap();
	let (e, mut rx) = executor(home.path(), 1);
	deliver(&e, JobId::random(), 0, JobMsg::Submit(resumable("true")));
	until_end(&mut rx).await;
	eventually("the job to be held", || state(&e) == ["held"]).await;
	eventually("the grace to end the hold", || e.running().is_empty()).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn only_the_jobs_origin_takes_it_up_and_the_refusal_says_nothing_more() {
	let home = tempfile::tempdir().unwrap();
	let (e, mut rx) = executor(home.path(), 60);
	let job = JobId::random();
	deliver(&e, job, 0, JobMsg::Submit(resumable("true")));
	let n = until_end(&mut rx).await.len() as u32;

	// Another node naming alpha's job, and alpha naming a job that never ran: the same answer, without the job.
	e.deliver(
		"gamma",
		JobFrame {
			job,
			seq: 1,
			msg: JobMsg::Resume { after: 0 },
		},
	);
	let never = |f: &JobFrame, job: JobId| {
		let JobMsg::Rejected { reason, later, .. } = &f.msg else {
			panic!("{}", crate::job_msg_name(&f.msg))
		};
		assert_eq!(
			(reason, later),
			(&format!("job {} never began here", job.short()), &Some(true))
		);
	};
	let (to, f) = frame(&mut rx).await;
	assert_eq!(to, "gamma");
	never(&f, job);
	let other = JobId::random();
	deliver(&e, other, 1, JobMsg::Resume { after: 0 });
	let (to, f) = frame(&mut rx).await;
	assert_eq!(to, "alpha");
	never(&f, other);

	// Another node's `Got` lets nothing go.
	e.deliver(
		"gamma",
		JobFrame {
			job,
			seq: 2,
			msg: JobMsg::Got { seq: n },
		},
	);
	tokio::time::sleep(Duration::from_millis(200)).await;
	assert_eq!(state(&e), ["held"]);
	deliver(&e, job, 0, JobMsg::Got { seq: n });
	eventually("the job to be let go", || e.running().is_empty()).await;
}

/// An origin one version older sends no `resume`: nothing is kept, nothing is held, and a `Resume` is refused.
#[tokio::test(flavor = "multi_thread")]
async fn a_job_from_an_origin_without_resume_keeps_nothing() {
	let home = tempfile::tempdir().unwrap();
	let (e, mut rx) = executor(home.path(), 60);
	let job = JobId::random();
	let old = JobSpec {
		resume: false,
		..resumable("true")
	};
	deliver(&e, job, 0, JobMsg::Submit(old));
	until_end(&mut rx).await;
	eventually("the job to end", || e.running().is_empty()).await;
	deliver(&e, job, 1, JobMsg::Resume { after: 0 });
	assert_eq!(refusal(&frame(&mut rx).await.1), crate::not_held(job));
}

/// Submit a job of `a.txt` and `b.txt` to `e`; returns once it asked for them.
async fn needing(e: &Executor, rx: &mut mpsc::Receiver<(String, JobFrame)>, job: JobId) -> Vec<(u32, JobMsg)> {
	let s = JobSpec {
		resume: true,
		shell: Some("cat a.txt b.txt".into()),
		..spec(vec![file("a.txt", b"x"), file("b.txt", b"y")])
	};
	deliver(e, job, 0, JobMsg::Submit(s));
	let mut sent = Vec::new();
	loop {
		let (_, f) = frame(rx).await;
		let need = matches!(f.msg, JobMsg::Need { .. });
		sent.push((f.seq, f.msg));
		if need {
			return sent;
		}
	}
}

fn input(path: &str, data: &[u8]) -> JobMsg {
	JobMsg::Blob {
		path: path.into(),
		offset: 0,
		data: data.to_vec(),
		last: true,
	}
}

/// A job that has some of its inputs cannot take them again from a new origin: it ends, and says why.
#[tokio::test(flavor = "multi_thread")]
async fn a_resume_while_the_job_takes_its_inputs_ends_it() {
	let home = tempfile::tempdir().unwrap();
	let (e, mut rx) = executor(home.path(), 60);
	let job = JobId::random();
	needing(&e, &mut rx, job).await;
	deliver(&e, job, 1, input("a.txt", b"x"));
	deliver(&e, job, 2, JobMsg::Resume { after: 0 });
	let sent = until_end(&mut rx).await;
	match &sent.last().unwrap().1 {
		JobMsg::Error { reason, lost: false } => assert!(reason.contains("restarted while it sent"), "{reason}"),
		m => panic!("{}", crate::job_msg_name(m)),
	}
	eventually("the job to end", || e.running().is_empty()).await;
}

/// A job that has none of its inputs yet is taken up: it sends its `Need` again, and the new origin's files run it.
#[tokio::test(flavor = "multi_thread")]
async fn a_resume_before_any_input_takes_the_job_up() {
	let home = tempfile::tempdir().unwrap();
	let (e, mut rx) = executor(home.path(), 60);
	let job = JobId::random();
	let first = needing(&e, &mut rx, job).await;
	deliver(&e, job, 1, JobMsg::Resume { after: 0 });
	for (seq, m) in &first {
		let (_, f) = frame(&mut rx).await;
		assert_eq!((f.seq, cbor(&f.msg)), (*seq, cbor(m)), "sent again");
	}
	deliver(&e, job, 2, input("a.txt", b"x"));
	deliver(&e, job, 3, input("b.txt", b"y"));
	deliver(&e, job, 4, JobMsg::InputsDone);
	let sent = until_end(&mut rx).await;
	assert!(matches!(sent.last().unwrap().1, JobMsg::Done));
	let out: Vec<u8> = sent
		.iter()
		.filter_map(|(_, m)| match m {
			JobMsg::Output { data, .. } => Some(data.clone()),
			_ => None,
		})
		.flatten()
		.collect();
	assert_eq!(out, b"xy");
}

/// A `Resume` past the `Need` while no input is in: no replay sends that `Need` again, so the job ends at once.
#[tokio::test(flavor = "multi_thread")]
async fn a_resume_past_the_need_ends_the_job_at_once() {
	let home = tempfile::tempdir().unwrap();
	let (e, mut rx) = executor(home.path(), 60);
	let job = JobId::random();
	let need = needing(&e, &mut rx, job).await.last().unwrap().0;
	deliver(&e, job, 1, JobMsg::Resume { after: need });
	match until_end(&mut rx).await.last().unwrap() {
		(_, JobMsg::Error { reason, .. }) => assert!(reason.contains("restarted while it sent"), "{reason}"),
		(_, m) => panic!("{}", crate::job_msg_name(m)),
	}
}

/// The parts of a manifest are the old daemon's frames: a job still taking them fails at once.
#[tokio::test(flavor = "multi_thread")]
async fn a_resume_while_the_job_takes_its_manifest_ends_it_at_once() {
	let home = tempfile::tempdir().unwrap();
	let (e, mut rx) = executor(home.path(), 60);
	let job = JobId::random();
	let s = JobSpec {
		manifest_parts: 1,
		..resumable("true")
	};
	deliver(&e, job, 0, JobMsg::Submit(s));
	deliver(&e, job, 1, JobMsg::Resume { after: 0 });
	match until_end(&mut rx).await.last().unwrap() {
		(_, JobMsg::Error { reason, .. }) => assert!(reason.contains("while it sent this job's manifest"), "{reason}"),
		(_, m) => panic!("{}", crate::job_msg_name(m)),
	}
}

/// Frames the origin does not acknowledge count in the 64 MiB a job may hold: past it the job stops, saying so.
#[tokio::test(flavor = "multi_thread")]
async fn unacknowledged_frames_past_the_cap_stop_the_job() {
	let home = tempfile::tempdir().unwrap();
	let (e, mut rx) = executor(home.path(), 60);
	let bytes = crate::run::FRAME_BYTES + (8 << 20);
	deliver(
		&e,
		JobId::random(),
		0,
		JobMsg::Submit(resumable(&format!("head -c {bytes} /dev/zero"))),
	);
	let sent = until_end(&mut rx).await;
	match &sent.last().unwrap().1 {
		JobMsg::Error { reason, .. } => assert!(reason.contains("alpha acknowledged none"), "{reason}"),
		m => panic!("{}", crate::job_msg_name(m)),
	}
	eventually("the job to end", || e.running().is_empty()).await;
}

/// Results count in the cap too (as their path and range): past it the log keeps nothing more, the job is stopped,
/// nothing waits for a `Got`, and a `Resume` is refused.
#[tokio::test(flavor = "multi_thread")]
async fn a_log_past_the_cap_keeps_nothing_more() {
	let kill: crate::run::KillTx = Arc::new(tokio::sync::watch::channel(None).0);
	let k = kill.subscribe();
	let log = Arc::new(crate::resume::Log::new(kill, crate::run::Flow::new(false), None));
	let dir = tempfile::tempdir().unwrap();
	let _results = log.results_from(dir.path());
	let (tx, mut rx) = frames(16);
	tokio::spawn(async move { while rx.recv().await.is_some() {} });
	// About 4 KiB kept a frame.
	let blob = || JobMsg::Blob {
		path: "p/".repeat(2000),
		offset: 0,
		data: Vec::new(),
		last: true,
	};
	let job = JobId::random();
	let mut sent = 0;
	while k.borrow().is_none() {
		log.send(&tx, "alpha", job, blob()).await;
		sent += 1;
		assert!(sent < 20_000, "no cap after {sent} frames");
	}
	assert!(matches!(*k.borrow(), Some(crate::run::Kill::Overflow)));
	log.send(&tx, "alpha", job, blob()).await;
	log.end();
	tokio::time::timeout(Duration::from_secs(5), log.released())
		.await
		.expect("frames kept past the cap");
	let why = log.replay(&tx, "alpha", job, 0, &|_: &str| true).await.unwrap_err();
	assert!(why.contains("no frames past 64 MiB"), "{why}");
}

/// A kill stops the results too: a job cancelled while it sends them ends with an error, not with `Done`.
#[tokio::test(flavor = "multi_thread")]
async fn a_kill_stops_the_results() {
	let home = tempfile::tempdir().unwrap();
	let (e, mut rx) = executor(home.path(), 60);
	let job = JobId::random();
	// More chunks than the outgoing queue holds, so the job waits there.
	deliver(
		&e,
		job,
		0,
		JobMsg::Submit(resumable("head -c 33554432 /dev/zero > big")),
	);
	eventually("the results to fill the queue", || rx.len() == rx.max_capacity()).await;
	deliver(&e, job, 0, JobMsg::Cancel);
	let sent = until_end(&mut rx).await;
	match &sent.last().unwrap().1 {
		JobMsg::Error { reason, .. } => assert_eq!(reason, "cancelled"),
		m => panic!("{}", crate::job_msg_name(m)),
	}
	eventually("the job to end", || e.running().is_empty()).await;
}

/// The time limit is for the command: one that ends in time returns all its results, however long that takes.
#[tokio::test(flavor = "multi_thread")]
async fn a_slow_return_outlives_the_time_limit() {
	let home = tempfile::tempdir().unwrap();
	let (e, mut rx) = executor(home.path(), 60);
	let job = JobId::random();
	let s = JobSpec {
		timeout_s: Some(3),
		// As from an origin one version older.
		resume: false,
		..resumable("head -c 33554432 /dev/zero > big")
	};
	deliver(&e, job, 0, JobMsg::Submit(s));
	eventually("the results to fill the queue", || rx.len() == rx.max_capacity()).await;
	// Past the limit while the results wait to go out.
	tokio::time::sleep(Duration::from_secs(4)).await;
	let sent = until_end(&mut rx).await;
	assert!(
		matches!(sent.last().unwrap().1, JobMsg::Done),
		"{}",
		crate::job_msg_name(&sent.last().unwrap().1)
	);
	let bytes: usize = sent
		.iter()
		.map(|(_, m)| match m {
			JobMsg::Blob { data, .. } => data.len(),
			_ => 0,
		})
		.sum();
	assert_eq!(bytes, 32 << 20);
}

/// A limit that fires after the command ended, while its output drains, stops neither the results nor the hold.
#[tokio::test(flavor = "multi_thread")]
async fn a_limit_after_the_command_ended_stops_nothing() {
	if !has_setsid() {
		return;
	}
	let home = tempfile::tempdir().unwrap();
	let (e, mut rx) = executor(home.path(), 60);
	let job = JobId::random();
	// The command ends at once; `sleep`, out of its process group, keeps its output open: it drains for 2 s, past
	// the 1 s limit.
	let s = JobSpec {
		timeout_s: Some(1),
		..resumable("printf r > out.txt; setsid sleep 5 &")
	};
	deliver(&e, job, 0, JobMsg::Submit(s));
	let sent = until_end(&mut rx).await;
	let last = &sent.last().unwrap().1;
	assert!(matches!(last, JobMsg::Done), "{}", crate::job_msg_name(last));
	assert!(
		sent.iter()
			.any(|(_, m)| matches!(m, JobMsg::Blob { path, .. } if path == "out.txt"))
	);
	eventually("the job to be held", || state(&e) == ["held"]).await;
}

/// `setsid` starts a process out of the job's group; macOS has none.
fn has_setsid() -> bool {
	let found = std::process::Command::new("setsid")
		.arg("true")
		.status()
		.is_ok_and(|s| s.success());
	if !found {
		eprintln!("skipped: no setsid here");
	}
	found
}

/// A cancel after a limit that fired once the command ended still stops the results. The job's frames wait on a
/// queue of one past the limit, so the window opens on every machine, with nothing left running.
#[tokio::test(flavor = "multi_thread")]
async fn a_cancel_after_a_late_limit_still_cancels() {
	let home = tempfile::tempdir().unwrap();
	let (tx, mut rx) = mpsc::channel(1);
	let e = Executor::new(
		Arc::new(rcfg("beta", 2)),
		Paths::from_home(home.path()),
		std::env::var("PATH").unwrap(),
		Arc::new(|_| true),
		tx,
	);
	let job = JobId::random();
	let s = JobSpec {
		timeout_s: Some(1),
		..resumable("printf r > out.txt; echo a; echo b")
	};
	deliver(&e, job, 0, JobMsg::Submit(s));
	// Up to the command's start; then the queue fills, and the output or the exit waits there past the limit.
	while !matches!(frame(&mut rx).await.1.msg, JobMsg::Started { .. }) {}
	tokio::time::sleep(Duration::from_millis(1500)).await;
	deliver(&e, job, 0, JobMsg::Cancel);
	match until_end(&mut rx).await.pop().unwrap().1 {
		JobMsg::Error { reason, .. } => assert_eq!(reason, "cancelled"),
		m => panic!("{}", crate::job_msg_name(&m)),
	}
}

/// A command that ended in time whose output waits past the limit is not timed out, and loses none of it.
#[tokio::test(flavor = "multi_thread")]
async fn a_limit_after_the_command_ended_costs_no_output() {
	let home = tempfile::tempdir().unwrap();
	let (tx, mut rx) = mpsc::channel(1);
	let e = Executor::new(
		Arc::new(rcfg("beta", 2)),
		Paths::from_home(home.path()),
		std::env::var("PATH").unwrap(),
		Arc::new(|_| true),
		tx,
	);
	let s = JobSpec {
		timeout_s: Some(3),
		..resumable("echo a; echo b >&2; echo c")
	};
	deliver(&e, JobId::random(), 0, JobMsg::Submit(s));
	while !matches!(frame(&mut rx).await.1.msg, JobMsg::Started { .. }) {}
	tokio::time::sleep(Duration::from_millis(3500)).await;
	let sent = until_end(&mut rx).await;
	let last = &sent.last().unwrap().1;
	assert!(matches!(last, JobMsg::Done), "{}", crate::job_msg_name(last));
	let bytes: usize = sent
		.iter()
		.map(|(_, m)| {
			if let JobMsg::Output { data, .. } = m {
				data.len()
			} else {
				0
			}
		})
		.sum();
	assert_eq!(bytes, 6);
}

/// The last output of a command waits for a link that takes nothing only as long as the origin is there.
#[tokio::test(flavor = "multi_thread")]
async fn an_unreachable_origin_ends_a_job_whose_last_output_waits() {
	let home = tempfile::tempdir().unwrap();
	let (tx, mut rx) = mpsc::channel(1);
	let here = Arc::new(AtomicBool::new(true));
	let mut c = rcfg("beta", 2);
	c.jobs.orphan_grace_s = 1;
	let seen = here.clone();
	let e = Executor::new(
		Arc::new(c),
		Paths::from_home(home.path()),
		std::env::var("PATH").unwrap(),
		Arc::new(move |_| seen.load(Ordering::SeqCst)),
		tx,
	);
	let s = resumable("echo a; echo b >&2; echo c");
	deliver(&e, JobId::random(), 0, JobMsg::Submit(s));
	while !matches!(frame(&mut rx).await.1.msg, JobMsg::Started { .. }) {}
	tokio::time::sleep(Duration::from_millis(2500)).await;
	assert_eq!(state(&e), ["running"], "its output waits");
	here.store(false, Ordering::SeqCst);
	tokio::time::sleep(Duration::from_millis(2500)).await;
	match until_end(&mut rx).await.pop().unwrap().1 {
		JobMsg::Error { reason, .. } => assert!(reason.contains("unreachable"), "{reason}"),
		m => panic!("{}", crate::job_msg_name(&m)),
	}
}

/// A replay reads the results only while the job holds its workspace: after the hold, a later job there swaps a
/// folder of the results for a link out of it, and no byte from outside goes to the origin.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn a_replay_reads_no_result_after_the_hold_ends() {
	let home = tempfile::tempdir().unwrap();
	let (e, mut rx) = executor(home.path(), 60);
	let job = JobId::random();
	// More frames before `sub/f` than the outgoing queue holds, so a replay waits there.
	let shell = "mkdir a sub; for i in $(seq 100); do echo $i > a/$i; done; printf inside > sub/f";
	let s = JobSpec {
		shell: Some(shell.into()),
		workspace: "w".into(),
		return_changed: true,
		outputs: vec!["**".into()],
		resume: true,
		..spec(vec![])
	};
	deliver(&e, job, 0, JobMsg::Submit(s));
	let n = until_end(&mut rx).await.len() as u32;
	assert!(n > 100, "{n} frames");
	deliver(&e, job, 0, JobMsg::Resume { after: 0 });
	eventually("the replay to fill the queue", || rx.len() == rx.max_capacity()).await;
	deliver(&e, job, 0, JobMsg::Got { seq: n });
	eventually("the hold to end", || e.running().is_empty()).await;

	let root = Paths::from_home(home.path()).workspaces().join("alpha").join("w");
	let outside = home.path().join("outside");
	fs::create_dir_all(&outside).unwrap();
	// As long as the result, so a read through the link would succeed.
	fs::write(outside.join("f"), "SECRET").unwrap();
	fs::remove_dir_all(root.join("sub")).unwrap();
	std::os::unix::fs::symlink(&outside, root.join("sub")).unwrap();
	while let Ok(Some((_, f))) = tokio::time::timeout(Duration::from_secs(3), rx.recv()).await {
		if let JobMsg::Blob { path, data, .. } = &f.msg {
			assert_ne!(data.as_slice(), b"SECRET", "{path} read through the link");
		}
	}
}

/// The end of the hold stops a replay that waits to send, which lets go of the log and the frames it took.
#[tokio::test(flavor = "multi_thread")]
async fn the_end_of_the_hold_stops_a_waiting_replay() {
	let kill: crate::run::KillTx = Arc::new(tokio::sync::watch::channel(None).0);
	let log = Arc::new(crate::resume::Log::new(kill, crate::run::Flow::new(false), None));
	let dir = tempfile::tempdir().unwrap();
	let results = log.results_from(dir.path());
	let (tx, mut rx) = frames(1);
	let job = JobId::random();
	for _ in 0..3 {
		let data = b"x".to_vec();
		let stream = sc_proto::Stream::Stdout;
		log.send(&tx, "alpha", job, JobMsg::Output { stream, data }).await;
		rx.recv().await.unwrap();
	}
	let (l, t) = (log.clone(), tx.clone());
	log.spawn(async move {
		let _ = l.replay(&t, "alpha", job, 0, &|_: &str| true).await;
	});
	eventually("the replay to wait on the full queue", || rx.len() == 1).await;
	assert_eq!(Arc::strong_count(&log), 3, "the log, its results and the replay");
	drop(results);
	eventually("the replay to stop", || Arc::strong_count(&log) == 1).await;
	assert_eq!(rx.recv().await.unwrap().1.seq, 1);
	assert!(rx.try_recv().is_err(), "nothing after the end of the hold");
}

/// Longer than the origin waits between two `Got`s.
const GOT_DUE: Duration = Duration::from_millis(1500);

/// alpha's origins, which come and go as its daemons do, and beta, an executor that may say `job_resume`.
struct Restarts {
	_home: tempfile::TempDir,
	root: PathBuf,
	alpha: Paths,
	alpha_cfg: Config,
	beta: Paths,
	exec: Arc<Executor>,
	current: Arc<Mutex<Arc<Origin>>>,
	sees: Arc<AtomicBool>,
	nodes: Vec<NodeStatus>,
	/// `Got`s and `Resume`s alpha sent.
	asks: Arc<Mutex<Vec<&'static str>>>,
	/// Sees every frame, by the node that sent it; one it returns true for is lost.
	lose: Arc<Mutex<Lose>>,
}

type Lose = Box<dyn FnMut(&str, &JobFrame) -> bool + Send>;

impl Restarts {
	fn new(alpha_grace: u64, beta_grace: u64, job_resume: bool) -> Self {
		let (mut alpha, mut beta) = (rcfg("alpha", 0), rcfg("beta", 2));
		(alpha.jobs.orphan_grace_s, beta.jobs.orphan_grace_s) = (alpha_grace, beta_grace);
		Self::with(alpha, beta, job_resume)
	}

	fn with(alpha_cfg: Config, beta_cfg: Config, job_resume: bool) -> Self {
		let home = tempfile::tempdir().unwrap();
		let root = home.path().join("project");
		fs::create_dir_all(&root).unwrap();
		let (alpha, beta) = (
			Paths::from_home(&home.path().join("alpha")),
			Paths::from_home(&home.path().join("beta")),
		);
		let (btx, mut brx) = mpsc::channel::<(String, JobFrame)>(64);
		let sees = Arc::new(AtomicBool::new(true));
		let s2 = sees.clone();
		let exec = Arc::new(Executor::new(
			Arc::new(beta_cfg),
			beta.clone(),
			std::env::var("PATH").unwrap(),
			Arc::new(move |_| s2.load(Ordering::SeqCst)),
			btx,
		));
		let mut b = status("beta", 2, vec![]);
		b.info.job_resume = job_resume;
		let placeholder = Arc::new(Origin::new(
			Arc::new(alpha_cfg.clone()),
			alpha.clone(),
			mpsc::channel(1).0,
			Arc::new(|_: &str| true),
		));
		let current = Arc::new(Mutex::new(placeholder));
		let lose: Arc<Mutex<Lose>> = Arc::new(Mutex::new(Box::new(|_, _| false)));
		let (c2, l2) = (current.clone(), lose.clone());
		tokio::spawn(async move {
			while let Some((to, f)) = brx.recv().await {
				assert_eq!(to, "alpha");
				if l2.lock().unwrap()("beta", &f) {
					continue;
				}
				let o = c2.lock().unwrap().clone();
				o.deliver("beta", f);
			}
		});
		let r = Self {
			_home: home,
			root,
			alpha,
			alpha_cfg,
			beta,
			exec,
			current,
			sees,
			nodes: vec![status("alpha", 0, vec![]), b],
			asks: Arc::default(),
			lose,
		};
		r.restart();
		r
	}

	/// A new origin on alpha's folders, as a new daemon would start; beta's frames go to it from now on.
	fn restart(&self) -> Arc<Origin> {
		let (atx, mut arx) = mpsc::channel::<(String, JobFrame)>(64);
		let o = Arc::new(Origin::new(
			Arc::new(self.alpha_cfg.clone()),
			self.alpha.clone(),
			atx,
			Arc::new(|_: &str| true),
		));
		*self.current.lock().unwrap() = o.clone();
		let (e, asks, lose) = (self.exec.clone(), self.asks.clone(), self.lose.clone());
		tokio::spawn(async move {
			while let Some((to, f)) = arx.recv().await {
				assert_eq!(to, "beta");
				if let JobMsg::Got { .. } | JobMsg::Resume { .. } = f.msg {
					asks.lock().unwrap().push(crate::job_msg_name(&f.msg));
				}
				if !lose.lock().unwrap()("alpha", &f) {
					e.deliver("alpha", f);
				}
			}
		});
		o
	}

	fn origin(&self) -> Arc<Origin> {
		self.current.lock().unwrap().clone()
	}

	fn req(&self, shell: &str) -> RunRequest {
		RunRequest {
			root: self.root.to_string_lossy().into(),
			cwd: self.root.to_string_lossy().into(),
			shell: Some(shell.into()),
			return_changed: true,
			..Default::default()
		}
	}

	/// Start `req` as the daemon does: its reader reports what it wrote out.
	fn start(
		&self,
		req: RunRequest,
	) -> (
		JobId,
		tokio::task::JoinHandle<anyhow::Result<()>>,
		mpsc::Receiver<JobEvent>,
	) {
		let (o, nodes, job) = (self.origin(), self.nodes.clone(), JobId::random());
		o.begin(job, &req);
		o.shown(job, 0);
		// Room for events nobody read yet, as a socket has.
		let (tx, rx) = mpsc::channel(64);
		(job, tokio::spawn(async move { o.run(job, req, nodes, tx).await }), rx)
	}

	/// A new daemon takes `job` up and a client attaches, as `run` does when it connects again.
	fn take_up(&self, job: JobId) -> (tokio::task::JoinHandle<anyhow::Result<()>>, mpsc::Receiver<JobEvent>) {
		let o = self.restart();
		o.take_up();
		assert_eq!(
			o.running().iter().map(|j| j.state.as_str()).collect::<Vec<_>>(),
			["resuming"]
		);
		let (tx, rx) = mpsc::channel(4);
		(tokio::spawn(o.attach(job, tx, None).unwrap()), rx)
	}

	fn records(&self) -> usize {
		fs::read_dir(self.alpha.state_dir.join("running")).map_or(0, |d| d.count())
	}

	fn acked(&self, job: JobId) -> u32 {
		fs::read_to_string(self.alpha.state_dir.join("running").join(format!("{job}.got")))
			.ok()
			.and_then(|s| s.parse().ok())
			.unwrap_or(0)
	}
}

/// What a client keeps of a job's events: `Output` once each, by `seq`, as `run` prints it.
#[derive(Default)]
struct Client {
	seen: u32,
	out: String,
	code: Option<i32>,
	files: HashSet<String>,
	failed: Option<String>,
}

impl Client {
	/// Take the next event; `false` once there are no more. It reports what it wrote out, as the daemon does.
	async fn next(&mut self, o: &Origin, job: JobId, rx: &mut mpsc::Receiver<JobEvent>) -> bool {
		let Some(e) = tokio::time::timeout(Duration::from_secs(30), rx.recv())
			.await
			.expect("events stopped")
		else {
			return false;
		};
		match e {
			JobEvent::Output { data_b64, seq, .. } if seq > self.seen => {
				self.out.push_str(
					&String::from_utf8(base64::engine::general_purpose::STANDARD.decode(data_b64).unwrap()).unwrap(),
				);
				self.seen = seq;
				o.shown(job, seq);
			}
			JobEvent::Exited { code, .. } => self.code = code,
			JobEvent::Artefact { path, .. } => {
				self.files.insert(path);
			}
			JobEvent::Failed { reason, .. } => self.failed = Some(reason),
			_ => {}
		}
		true
	}

	fn lines(&self) -> usize {
		self.out.lines().count()
	}
}

#[tokio::test(flavor = "multi_thread")]
async fn a_new_origin_takes_a_job_up_in_the_middle_of_its_output() {
	let net = Restarts::new(30, 30, true);
	write(&net.root, "a.txt", "before\n");
	let shell = "for i in $(seq 1 200); do echo line$i; sleep 0.03; done; echo after > a.txt";
	let (job, run, mut rx) = net.start(net.req(shell));
	let first = net.origin();
	let mut c = Client::default();
	// Past a written-down `Got`, so the new daemon asks only for what came after.
	while c.lines() < 50 || net.acked(job) == 0 {
		assert!(c.next(&first, job, &mut rx).await, "{:?}", c.failed);
	}
	// The client stops reading: lines pass on that it never wrote out, and a `Got` must not cover them.
	tokio::time::sleep(GOT_DUE).await;
	assert!(net.acked(job) <= c.seen, "acknowledged past what the client wrote out");
	run.abort();
	let _ = run.await;
	drop(rx);
	assert_eq!(net.records(), 2, "the record and what it acknowledged");
	let (run, mut rx) = net.take_up(job);
	let second = net.origin();
	while c.next(&second, job, &mut rx).await {}
	run.await.unwrap().unwrap();
	second.ended(job, true).await;
	let want: String = (1..=200).map(|i| format!("line{i}\n")).collect();
	assert_eq!(c.out, want, "every line once, in order");
	assert_eq!(c.code, Some(0));
	assert_eq!(read(&net.root, "a.txt"), "after\n", "the result came back");
	assert_eq!(net.records(), 0, "no record after the end");
	assert!(second.running().is_empty());
	eventually("beta to let the job go", || net.exec.running().is_empty()).await;
	let asks = net.asks.lock().unwrap().clone();
	assert!(asks.contains(&"Got") && asks.contains(&"Resume"), "{asks:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_new_origin_takes_a_job_up_in_the_middle_of_its_results() {
	let net = Restarts::new(30, 30, true);
	// Files the manifest has: the old daemon's results make them differ from it, which is no change made here.
	for i in 1..=100 {
		write(&net.root, &format!("out/f{i}"), "old\n");
	}
	let shell = "for i in $(seq 1 100); do head -c 300000 /dev/urandom > out/f$i; done; exit 3";
	let req = RunRequest {
		outputs: vec!["out/*".into()],
		..net.req(shell)
	};
	let (job, run, mut rx) = net.start(req);
	let first = net.origin();
	let mut c = Client::default();
	while c.files.is_empty() {
		assert!(c.next(&first, job, &mut rx).await, "{:?}", c.failed);
	}
	assert_eq!(c.code, Some(3));
	// A `Got` is due as the origin goes on: it must not pass the exit, or a new daemon would never see it.
	tokio::time::sleep(GOT_DUE).await;
	// Files land in batches, each with an event: the origin goes on once there is room for all of a batch.
	while net.acked(job) == 0 {
		assert!(c.next(&first, job, &mut rx).await, "{:?}", c.failed);
	}
	run.abort();
	let _ = run.await;
	drop(rx);
	// The new daemon brings every file back, those the old one placed included.
	(c.code, c.files) = (None, HashSet::new());
	let (run, mut rx) = net.take_up(job);
	let second = net.origin();
	while c.next(&second, job, &mut rx).await {}
	run.await.unwrap().unwrap();
	second.ended(job, true).await;
	assert_eq!(c.code, Some(3), "the exit came again: nothing past it was acknowledged");
	assert_eq!(c.files.len(), 100, "{:?}", c.failed);
	let ws = net
		.beta
		.workspaces()
		.join("alpha")
		.join(workspace_key("alpha", &net.root));
	for i in 1..=100 {
		let p = format!("out/f{i}");
		assert_eq!(
			fs::read(net.root.join(&p)).unwrap(),
			fs::read(ws.join(&p)).unwrap(),
			"{p}"
		);
	}
	let left: Vec<_> = fs::read_dir(net.root.join("out"))
		.unwrap()
		.flatten()
		.map(|e| e.file_name())
		.collect();
	assert_eq!(left.len(), 100, "no temporary file left: {left:?}");
	assert_eq!(net.records(), 0);
}

/// The record goes and the executor lets the job go only once the client has the end: a daemon that goes before
/// that leaves both, and the next one hands the end over again.
#[tokio::test(flavor = "multi_thread")]
async fn a_restart_before_the_client_has_the_end_hands_it_over_again() {
	let net = Restarts::new(30, 30, true);
	write(&net.root, "r.txt", "before\n");
	let (job, run, mut rx) = net.start(net.req("echo done > r.txt; exit 4"));
	let first = net.origin();
	let mut c = Client::default();
	while c.next(&first, job, &mut rx).await {}
	run.await.unwrap().unwrap();
	assert_eq!(c.code, Some(4), "{:?}", c.failed);
	assert_eq!(read(&net.root, "r.txt"), "done\n");
	// The daemon goes before its client has the end.
	assert_eq!(net.records(), 2, "the record stays");
	eventually("beta to hold the job", || {
		net.exec.running().iter().map(|j| j.state.clone()).collect::<Vec<_>>() == ["held"]
	})
	.await;
	tokio::time::sleep(Duration::from_millis(300)).await;
	assert_eq!(net.exec.running().len(), 1, "no Got yet");
	let mut c = Client::default();
	let (run, mut rx) = net.take_up(job);
	let second = net.origin();
	while c.next(&second, job, &mut rx).await {}
	run.await.unwrap().unwrap();
	assert_eq!(c.code, Some(4), "{:?}", c.failed);
	assert!(c.files.contains("r.txt"), "the result came back again: {:?}", c.files);
	assert_eq!(net.records(), 2, "until this client has the end");
	second.ended(job, true).await;
	assert_eq!(net.records(), 0);
	eventually("beta to let the job go", || net.exec.running().is_empty()).await;
}

/// Output that waited for a client is acknowledged only once a client wrote it out, however much of it the new
/// daemon passed on: a second restart would lose what it acknowledged.
#[tokio::test(flavor = "multi_thread")]
async fn output_taken_up_is_acknowledged_only_once_a_client_has_it() {
	let net = Restarts::new(30, 30, true);
	// 8 MiB, past the 4 MiB after which an origin acknowledges at once.
	let (job, run, mut rx) = net.start(net.req("echo started; head -c 8388608 /dev/zero; sleep 30"));
	let first = net.origin();
	let mut c = Client::default();
	while c.lines() == 0 {
		assert!(c.next(&first, job, &mut rx).await);
	}
	run.abort();
	let _ = run.await;
	let before = net.acked(job);
	let second = net.restart();
	second.take_up();
	// As the daemon reads a socket: room for 256 events nobody has read yet.
	let (tx, mut events) = mpsc::channel(256);
	let run = tokio::spawn(second.attach(job, tx, None).unwrap());
	eventually("the output to be passed on", || events.len() >= 128).await;
	assert_eq!(net.acked(job), before, "nothing the client did not write out");
	second.cancel(job);
	while events.recv().await.is_some() {}
	let _ = run.await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_job_whose_origin_never_comes_back_ends_and_a_late_one_is_refused() {
	let net = Restarts::new(30, 1, true);
	let (job, run, mut rx) = net.start(net.req("echo started; sleep 30"));
	let first = net.origin();
	let mut c = Client::default();
	while c.lines() == 0 {
		assert!(c.next(&first, job, &mut rx).await);
	}
	run.abort();
	let _ = run.await;
	net.sees.store(false, Ordering::SeqCst);
	tokio::time::sleep(Duration::from_millis(300)).await;
	eventually("the orphan kill", || net.exec.running().is_empty()).await;
	net.sees.store(true, Ordering::SeqCst);
	let (run, mut rx) = net.take_up(job);
	let second = net.origin();
	while c.next(&second, job, &mut rx).await {}
	let e = run.await.unwrap().unwrap_err();
	assert!(format!("{e:#}").contains("not held"), "{e:#}");
	assert_eq!(net.records(), 0);
}

/// A job taken up waits for its client as long as the config in force says.
#[tokio::test(flavor = "multi_thread")]
async fn the_wait_for_a_client_takes_the_new_time() {
	let net = Restarts::new(600, 600, true);
	let (job, run, mut rx) = net.start(net.req("echo started; sleep 30"));
	let first = net.origin();
	let mut c = Client::default();
	while c.lines() == 0 {
		assert!(c.next(&first, job, &mut rx).await);
	}
	run.abort();
	let _ = run.await;
	let second = net.restart();
	second.take_up();
	eventually("it to wait", || second.running().len() == 1).await;
	let mut alpha = rcfg("alpha", 0);
	alpha.jobs.orphan_grace_s = 1;
	second.reload(Arc::new(alpha));
	eventually("it to be cancelled", || {
		second.running().is_empty() && net.exec.running().is_empty()
	})
	.await;
}

/// A daemon set to off takes nothing up: it removes the records its predecessor left.
#[tokio::test(flavor = "multi_thread")]
async fn a_daemon_with_the_key_off_takes_nothing_up() {
	let net = Restarts::new(30, 30, true);
	let (job, run, mut rx) = net.start(net.req("echo started; sleep 30"));
	let first = net.origin();
	let mut c = Client::default();
	while c.lines() == 0 {
		assert!(c.next(&first, job, &mut rx).await);
	}
	run.abort();
	let _ = run.await;
	assert_eq!(net.records(), 2);
	let mut c = cfg("alpha", 0);
	c.jobs.resume = false;
	let off = Origin::new(
		Arc::new(c),
		net.alpha.clone(),
		mpsc::channel(64).0,
		Arc::new(|_: &str| true),
	);
	off.take_up();
	assert!(off.running().is_empty());
	assert_eq!(net.records(), 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_job_taken_up_without_a_client_is_cancelled_after_the_grace() {
	let net = Restarts::new(1, 30, true);
	let (job, run, mut rx) = net.start(net.req("echo started; sleep 30"));
	let first = net.origin();
	let mut c = Client::default();
	while c.lines() == 0 {
		assert!(c.next(&first, job, &mut rx).await);
	}
	run.abort();
	let _ = run.await;
	let second = net.restart();
	second.take_up();
	assert_eq!(second.running().len(), 1);
	eventually("the job to be given up", || second.running().is_empty()).await;
	assert_eq!(net.records(), 0);
	eventually("beta to cancel it", || net.exec.running().is_empty()).await;
	assert!(second.attach(job, mpsc::channel(1).0, None).is_err());
}

/// An executor one version older says no `job_resume`: no record, no `Got`, no `Resume`; the job runs as before.
#[tokio::test(flavor = "multi_thread")]
async fn a_job_on_an_executor_without_the_feature_keeps_no_record() {
	let net = Restarts::new(30, 30, false);
	let (job, run, mut rx) = net.start(net.req("echo one; sleep 1.5; echo two"));
	let first = net.origin();
	let mut c = Client::default();
	let mut records = 0;
	while c.next(&first, job, &mut rx).await {
		records = records.max(net.records());
	}
	run.await.unwrap().unwrap();
	assert_eq!((c.out.as_str(), c.code, records), ("one\ntwo\n", Some(0), 0));
	assert!(net.asks.lock().unwrap().is_empty());
}

/// A job with a record takes its executor's frames in order only: a repeat goes, a gap asks once for the frames
/// after the last one taken, and what fills it is taken in order.
#[tokio::test(flavor = "multi_thread")]
async fn an_origin_takes_frames_in_order_and_asks_once_for_a_gap() {
	let home = tempfile::tempdir().unwrap();
	let root = home.path().join("project");
	fs::create_dir_all(&root).unwrap();
	let (tx, mut to_beta) = mpsc::channel(64);
	let o = Arc::new(Origin::new(
		Arc::new(rcfg("alpha", 0)),
		Paths::from_home(&home.path().join("alpha")),
		tx,
		Arc::new(|_| true),
	));
	let mut b = status("beta", 2, vec![]);
	b.info.job_resume = true;
	let req = RunRequest {
		root: root.to_string_lossy().into(),
		cwd: root.to_string_lossy().into(),
		shell: Some("x".into()),
		no_inputs: true,
		..Default::default()
	};
	let (job, (etx, mut events)) = (JobId::random(), mpsc::channel(64));
	let (o2, nodes) = (o.clone(), vec![status("alpha", 0, vec![]), b]);
	let run = tokio::spawn(async move { o2.run(job, req, nodes, etx).await });
	match to_beta.recv().await.unwrap().1.msg {
		JobMsg::Submit(s) => assert!(s.resume, "the executor says job_resume"),
		m => panic!("{}", crate::job_msg_name(&m)),
	}
	let out = |s: &str| JobMsg::Output {
		stream: Stream::Stdout,
		data: s.as_bytes().to_vec(),
	};
	let order = [
		(1, JobMsg::Accepted { cached_files: 0 }),
		(3, out("c")),
		(4, out("d")),
		(2, out("b")),
		(2, out("b")),
		(3, out("c")),
		(4, out("d")),
		(3, out("c")),
		(
			5,
			JobMsg::Exited {
				code: Some(0),
				signal: None,
				ms: 1,
				cpu_ms: None,
				peak_mb: None,
			},
		),
		(6, JobMsg::Done),
	];
	for (seq, msg) in order {
		o.deliver("beta", JobFrame { job, seq, msg });
	}
	run.await.unwrap().unwrap();
	let mut text = String::new();
	while let Ok(e) = events.try_recv() {
		if let JobEvent::Output { data_b64, .. } = e {
			text.push_str(
				&String::from_utf8(base64::engine::general_purpose::STANDARD.decode(data_b64).unwrap()).unwrap(),
			);
		}
	}
	assert_eq!(text, "bcd");
	// An end its client did not get during a restart stays for the next daemon.
	o.hand_over();
	o.ended(job, false).await;
	let rec = Paths::from_home(&home.path().join("alpha"))
		.running_jobs()
		.join(format!("{job}.cbor"));
	assert!(rec.exists(), "the record stays");
	o.ended(job, true).await;
	assert!(!rec.exists());
	let mut sent = Vec::new();
	while let Ok((_, f)) = to_beta.try_recv() {
		sent.push(match f.msg {
			JobMsg::Resume { after } => format!("Resume {after}"),
			JobMsg::Got { seq } => format!("Got {seq}"),
			m => crate::job_msg_name(&m).to_string(),
		});
	}
	assert_eq!(sent, ["Resume 1", "Got 6"]);
}

/// An origin alone, its frames collected, and a no-inputs request for a job in `home`.
fn lone_origin(home: &Path) -> (Arc<Origin>, Paths, mpsc::Receiver<(String, JobFrame)>, RunRequest) {
	let root = home.join("project");
	fs::create_dir_all(&root).unwrap();
	let paths = Paths::from_home(&home.join("alpha"));
	let (tx, rx) = mpsc::channel(64);
	let o = Arc::new(Origin::new(
		Arc::new(rcfg("alpha", 0)),
		paths.clone(),
		tx,
		Arc::new(|_| true),
	));
	let req = RunRequest {
		root: root.to_string_lossy().into(),
		cwd: root.to_string_lossy().into(),
		shell: Some("x".into()),
		no_inputs: true,
		..Default::default()
	};
	(o, paths, rx, req)
}

/// A node with `job_resume` that refuses the job keeps no record behind: the job goes on elsewhere as one a restart
/// cancels.
#[tokio::test(flavor = "multi_thread")]
async fn a_refusal_leaves_no_record_behind() {
	let home = tempfile::tempdir().unwrap();
	let (o, paths, mut out, req) = lone_origin(home.path());
	let mut beta = status("beta", 1, vec![]);
	beta.info.job_resume = true;
	let nodes = vec![status("alpha", 0, vec![]), beta, status("gamma", 1, vec![])];
	let job = JobId::random();
	let o2 = o.clone();
	let run = tokio::spawn(async move { o2.run(job, req, nodes, mpsc::channel(64).0).await });
	let record = paths.running_jobs().join(format!("{job}.cbor"));
	let (to, f) = out.recv().await.unwrap();
	assert!(
		to == "beta" && matches!(f.msg, JobMsg::Submit(ref s) if s.resume),
		"{to}"
	);
	assert!(record.exists());
	let msg = JobMsg::Rejected {
		reason: "busy".into(),
		later: None,
		never: false,
	};
	o.deliver("beta", JobFrame { job, seq: 1, msg });
	let (to, f) = out.recv().await.unwrap();
	assert!(
		to == "gamma" && matches!(f.msg, JobMsg::Submit(ref s) if !s.resume),
		"{to}"
	);
	assert!(!record.exists(), "no record of beta's try");
	assert_eq!(o.hand_over().len(), 1, "a restart cancels it");
	let msg = JobMsg::Error {
		reason: "over".into(),
		lost: false,
	};
	o.deliver("gamma", JobFrame { job, seq: 1, msg });
	assert!(run.await.unwrap().is_err());
}

/// Whether waiting may help a job that every node refused: each says so, an older one only by its text, and one that
/// was not asked because it is full counts too.
#[tokio::test(flavor = "multi_thread")]
async fn a_refusal_says_whether_waiting_helps() {
	let folder = "lacks tool/x (the folder 'the lift is busy' is full)";
	for (reason, later, full, want) in [
		("only 5 MB memory available here", Some(true), false, true),
		(folder, Some(false), false, false),
		(folder, Some(false), true, true),
		("no free slot", None, false, true),
		("lacks tool/x", None, false, false),
	] {
		let home = tempfile::tempdir().unwrap();
		let (o, _paths, mut out, req) = lone_origin(home.path());
		let mut other = status("gamma", u32::from(full), vec![]);
		other.info.slots.busy = 1;
		let nodes = vec![status("alpha", 0, vec![]), status("beta", 1, vec![]), other];
		let job = JobId::random();
		let o2 = o.clone();
		let run = tokio::spawn(async move { o2.run(job, req, nodes, mpsc::channel(64).0).await });
		out.recv().await.unwrap();
		let msg = JobMsg::Rejected {
			reason: reason.into(),
			later,
			never: false,
		};
		o.deliver("beta", JobFrame { job, seq: 1, msg });
		let e = run.await.unwrap().unwrap_err();
		let e = e.downcast_ref::<crate::NotNow>().unwrap();
		assert_eq!(e.later, want, "{later:?} {full}: {}", e.why);
	}
}

/// Nothing leaves before it is written down that the job goes to that node, with a record or without.
#[tokio::test(flavor = "multi_thread")]
async fn a_job_goes_only_once_that_is_written_down() {
	let home = tempfile::tempdir().unwrap();
	let (o, paths, mut out, req) = lone_origin(home.path());
	let mut beta = status("beta", 1, vec![]);
	beta.info.job_resume = true;
	let nodes = vec![status("alpha", 0, vec![]), beta];
	let asked = Mutex::new(Vec::new());
	let mark = |node: &str, held: bool| {
		crate::lock(&asked).push((node.to_string(), held));
		anyhow::bail!("no space left")
	};
	let extra = crate::Extra {
		mark: Some(&mark),
		..Default::default()
	};
	let e = o
		.run_with(JobId::random(), req, nodes, mpsc::channel(64).0, extra)
		.await
		.unwrap_err();
	assert!(e.downcast_ref::<crate::NotNow>().is_some_and(|n| n.later), "{e:#}");
	assert_eq!(*crate::lock(&asked), [("beta".to_string(), true)]);
	assert!(out.try_recv().is_err() && !paths.running_jobs().exists());
}

/// A job taken up that ends before its command began says so, unless a lost frame may have said that it began.
#[tokio::test(flavor = "multi_thread")]
async fn a_job_taken_up_says_whether_its_command_began() {
	let accepted = || JobMsg::Accepted { cached_files: 0 };
	let started = || JobMsg::Started {
		runner: None,
		stage: None,
	};
	let over = || JobMsg::Error {
		reason: "the origin's daemon restarted while it sent this job's files: run the job again".into(),
		lost: false,
	};
	let cut = || JobMsg::Error {
		reason: "2 files never arrived".into(),
		lost: true,
	};
	for (frames, unstarted) in [
		(vec![(1, accepted()), (2, over())], true),
		(vec![(1, accepted()), (2, cut())], true),
		(vec![(1, accepted()), (2, started()), (3, cut())], false),
		// It holds no such job, and may have run it.
		(vec![(0, cut())], false),
		// It gave up sending its frames again, and the command may run.
		(vec![(1, accepted()), (0, over())], false),
		// The executor cannot send the lost frame again.
		(vec![(1, accepted()), (3, over()), (0, over())], false),
		(vec![(1, accepted()), (2, started()), (3, over())], false),
	] {
		let home = tempfile::tempdir().unwrap();
		let (o, paths, _out, req) = lone_origin(home.path());
		let rec = crate::resume::Record {
			executor: "beta".into(),
			root: req.root.clone(),
			cwd: req.cwd.clone(),
			detached: true,
			..Default::default()
		};
		let job = JobId::random();
		crate::resume::save(&paths, job, &rec).unwrap();
		o.take_up();
		let run = o.attach(job, mpsc::channel(64).0, None).unwrap();
		for (seq, msg) in frames {
			o.deliver("beta", JobFrame { job, seq, msg });
		}
		let e = run.await.unwrap_err();
		assert_eq!(e.is::<crate::Unstarted>(), unstarted, "{e:#}");
	}
}

/// A gap whose `Resume` or replay was lost is asked for again after a while, and an `Error` ends the job wherever it
/// stands in the order.
#[tokio::test(flavor = "multi_thread")]
async fn an_origin_asks_again_for_a_gap_nobody_filled() {
	let home = tempfile::tempdir().unwrap();
	let (o, _paths, mut out, req) = lone_origin(home.path());
	let mut beta = status("beta", 1, vec![]);
	beta.info.job_resume = true;
	let job = JobId::random();
	let o2 = o.clone();
	let nodes = vec![status("alpha", 0, vec![]), beta];
	let run = tokio::spawn(async move { o2.run(job, req, nodes, mpsc::channel(64).0).await });
	out.recv().await.unwrap();
	o.deliver(
		"beta",
		JobFrame {
			job,
			seq: 1,
			msg: JobMsg::Accepted { cached_files: 0 },
		},
	);
	let msg = JobMsg::Output {
		stream: Stream::Stdout,
		data: b"x".to_vec(),
	};
	o.deliver("beta", JobFrame { job, seq: 3, msg });
	let mut asks = 0;
	while asks < 2 {
		let (_, f) = tokio::time::timeout(Duration::from_secs(20), out.recv())
			.await
			.unwrap()
			.unwrap();
		match f.msg {
			JobMsg::Resume { after } => {
				assert_eq!(after, 1);
				asks += 1;
			}
			JobMsg::Got { .. } => {}
			m => panic!("{}", crate::job_msg_name(&m)),
		}
	}
	let msg = JobMsg::Error {
		reason: "over".into(),
		lost: false,
	};
	o.deliver("beta", JobFrame { job, seq: 9, msg });
	let err = run.await.unwrap().unwrap_err();
	assert!(format!("{err:#}").contains("over"), "{err:#}");
}

/// An executor that ends a job while its origin hands its jobs over leaves nothing for the next daemon to take up.
#[tokio::test(flavor = "multi_thread")]
async fn a_job_that_fails_during_a_restart_keeps_no_record() {
	let home = tempfile::tempdir().unwrap();
	let (o, paths, mut out, req) = lone_origin(home.path());
	let mut beta = status("beta", 1, vec![]);
	beta.info.job_resume = true;
	let job = JobId::random();
	let o2 = o.clone();
	let nodes = vec![status("alpha", 0, vec![]), beta];
	let run = tokio::spawn(async move { o2.run(job, req, nodes, mpsc::channel(64).0).await });
	out.recv().await.unwrap();
	assert_eq!(fs::read_dir(paths.running_jobs()).unwrap().count(), 2);
	assert!(o.hand_over().is_empty(), "kept for the next daemon");
	let msg = JobMsg::Error {
		reason: "over".into(),
		lost: false,
	};
	o.deliver("beta", JobFrame { job, seq: 1, msg });
	assert!(run.await.unwrap().is_err());
	assert_eq!(fs::read_dir(paths.running_jobs()).unwrap().count(), 0);
}

/// A start takes up only records that read whole, and removes what a crash or damage left.
#[test]
fn a_start_removes_damaged_records() {
	let home = tempfile::tempdir().unwrap();
	let paths = Paths::from_home(home.path());
	let abs = home.path().to_string_lossy().into_owned();
	let rec = |cwd: &str| crate::resume::Record {
		executor: "beta".into(),
		root: abs.clone(),
		cwd: cwd.into(),
		..Default::default()
	};
	let (good, max, relative, orphan) = (JobId::random(), JobId::random(), JobId::random(), JobId::random());
	crate::resume::save(&paths, good, &rec(&abs)).unwrap();
	crate::resume::save(&paths, max, &rec(&abs)).unwrap();
	crate::resume::acked(&paths, max, u32::MAX).unwrap();
	crate::resume::save(&paths, relative, &rec("project")).unwrap();
	crate::resume::acked(&paths, orphan, 3).unwrap();
	fs::write(paths.running_jobs().join(".tmpAbCdEf"), b"half").unwrap();
	let loaded: Vec<JobId> = crate::resume::load(&paths).into_iter().map(|l| l.0).collect();
	assert_eq!(loaded, [good]);
	let mut left: Vec<String> = fs::read_dir(paths.running_jobs())
		.unwrap()
		.flatten()
		.map(|e| e.file_name().to_string_lossy().into_owned())
		.collect();
	left.sort();
	assert_eq!(left, [format!("{good}.cbor"), format!("{good}.got")]);
}

/// A plain client's jobs past the cap go; those of a big array stay, whatever order the folder has.
#[test]
fn a_start_takes_up_every_detached_job() {
	let home = tempfile::tempdir().unwrap();
	let paths = Paths::from_home(home.path());
	let abs = home.path().to_string_lossy().into_owned();
	for i in 0..2_400 {
		let rec = crate::resume::Record {
			executor: "beta".into(),
			root: abs.clone(),
			cwd: abs.clone(),
			detached: i % 2 == 0,
			..Default::default()
		};
		crate::resume::save(&paths, JobId::random(), &rec).unwrap();
	}
	let loaded = crate::resume::load(&paths);
	let detached = loaded.iter().filter(|l| l.1.detached).count();
	assert_eq!((detached, loaded.len() - detached), (1_200, 1_024));
}

/// A daemon that goes around the `Submit`, or before it has the answer, lost no run: the next one hears that the command
/// never began, whatever the executor had said.
#[tokio::test(flavor = "multi_thread")]
async fn a_job_whose_answer_went_with_its_daemon_never_began() {
	// `Submit` never left; the refusal of a full node was lost.
	for full in [false, true] {
		let r = Restarts::new(60, 60, true);
		let lost = Arc::new(AtomicBool::new(false));
		let l2 = lost.clone();
		*r.lose.lock().unwrap() = Box::new(move |_, f| {
			let it = match f.msg {
				JobMsg::Submit(_) => !full,
				JobMsg::Rejected { .. } => full,
				_ => false,
			};
			l2.fetch_or(it, Ordering::SeqCst);
			it
		});
		if full {
			r.exec.drain(true);
		}
		let mut req = r.req("touch ran");
		req.detach = Some(Default::default());
		let (job, run, _rx) = r.start(req.clone());
		eventually("the frame to be lost", || lost.load(Ordering::SeqCst)).await;
		run.abort();
		*r.lose.lock().unwrap() = Box::new(|_, _| false);
		let (run, _rx) = r.take_up(job);
		let e = run.await.unwrap().unwrap_err();
		assert!(
			e.downcast_ref::<crate::NotNow>().is_some_and(|n| n.later),
			"{full}: {e:#}"
		);
		// The answer may come twice, or overtake a `Submit`: it holds for a while.
		r.exec.drain(false);
		let o = r.origin();
		let e = o.run(job, req, r.nodes.clone(), mpsc::channel(64).0).await.unwrap_err();
		assert!(format!("{e:#}").contains("just told"), "{e:#}");
	}
}

/// A command that began is a lost run, however little its origin heard: its executor let go of the job, or is another run
/// of its daemon now.
#[tokio::test(flavor = "multi_thread")]
async fn a_job_that_began_is_lost_though_its_origin_heard_nothing() {
	let r = Restarts::new(60, 0, true);
	*r.lose.lock().unwrap() = Box::new(|from, _| from == "beta");
	let ran = r.root.join("ran");
	let mut req = r.req(&format!("touch '{}'", ran.display()));
	(req.no_inputs, req.return_changed) = (true, false);
	let (job, run, _rx) = r.start(req);
	eventually("it to end and go", || ran.exists() && r.exec.running().is_empty()).await;
	run.abort();
	*r.lose.lock().unwrap() = Box::new(|_, _| false);
	let (run, _rx) = r.take_up(job);
	let e = run.await.unwrap().unwrap_err();
	assert!(!e.is::<crate::NotNow>() && !e.is::<crate::Unstarted>(), "{e:#}");

	let home = tempfile::tempdir().unwrap();
	let (o, paths, _out, req) = lone_origin(home.path());
	let rec = crate::resume::Record {
		executor: "beta".into(),
		root: req.root.clone(),
		cwd: req.cwd.clone(),
		instance: 1,
		..Default::default()
	};
	crate::resume::save(&paths, job, &rec).unwrap();
	o.take_up();
	let run = o.attach(job, mpsc::channel(64).0, None).unwrap();
	o.node_instance("beta", 2);
	let msg = JobMsg::Rejected {
		reason: "never began here".into(),
		later: Some(true),
		never: false,
	};
	o.deliver("beta", JobFrame { job, seq: 0, msg });
	let e = run.await.unwrap_err();
	assert!(!e.is::<crate::NotNow>(), "{e:#}");
}

/// Two daemons went at once. The next origin asks twice whether the job goes on, and is told "never began here" of the new
/// daemon each time: only the answer to its question about the daemon before says whether a run is lost.
#[tokio::test(flavor = "multi_thread")]
async fn only_the_final_answer_says_whether_a_run_is_lost() {
	for never in [true, false] {
		let home = tempfile::tempdir().unwrap();
		let (o, paths, mut out, req) = lone_origin(home.path());
		let job = JobId::random();
		let rec = crate::resume::Record {
			executor: "beta".into(),
			root: req.root.clone(),
			cwd: req.cwd.clone(),
			instance: 1,
			detached: true,
			..Default::default()
		};
		crate::resume::save(&paths, job, &rec).unwrap();
		o.take_up();
		let run = o.attach(job, mpsc::channel(64).0, None).unwrap();
		o.node_instance("beta", 2);
		let says = |later, never| {
			let reason = "never began here".into();
			let later = Some(later);
			let msg = JobMsg::Rejected { reason, later, never };
			o.deliver("beta", JobFrame { job, seq: 0, msg });
		};
		// A question may be lost, so each such answer brings it again: one for the new daemon, and three.
		(0..3).for_each(|_| says(true, false));
		let mut asked = 0;
		while let Ok((_, f)) = out.try_recv() {
			asked += u32::from(matches!(f.msg, JobMsg::Window { sent: Some(_), .. }));
		}
		assert_eq!(asked, 4);
		says(never, never);
		let e = run.await.unwrap_err();
		assert_eq!(e.is::<crate::NotNow>() || e.is::<crate::Unstarted>(), never, "{e:#}");
	}
}

/// A `Submit` may come minutes after its origin heard that the job never began there, and the job may run elsewhere then.
#[test]
fn a_submit_from_before_the_answer_is_refused_for_as_long_as_it_is_valid() {
	let (now, s) = (1_000_000_000, Duration::from_secs);
	let late = |ago, upto, sent_ago: u64| crate::executor::too_late(s(ago), upto, now - sent_ago * 1000, now);
	assert!(late(1, u64::MAX, 2) && late(1, u64::MAX, 0), "at first, any");
	assert!(
		late(299, u64::MAX, 299) && !late(299, u64::MAX, 298),
		"then, what was sent before"
	);
	assert!(!late(300, u64::MAX, 301), "it is too old anyway");
	let upto = now - 200_000;
	assert!(late(1, upto, 200) && late(199, upto, 200));
	assert!(!late(1, upto, 199) && !late(199, upto, 199), "the next one goes");
}

/// A file that the origin refuses by the rules is named, and its content stays where it is.
#[tokio::test(flavor = "multi_thread")]
async fn what_nobody_asked_for_is_named_and_not_sent() {
	let r = Restarts::new(60, 60, true);
	fs::write(r.root.join("known.txt"), "old").unwrap();
	let sent = Arc::new(Mutex::new(std::collections::BTreeSet::new()));
	let s2 = sent.clone();
	*r.lose.lock().unwrap() = Box::new(move |from, f| {
		if let JobMsg::Blob { path, .. } = &f.msg
			&& from == "beta"
		{
			s2.lock().unwrap().insert(path.clone());
		}
		false
	});
	let mut req = r.req("echo new > known.txt; echo 1 > big.bin; echo 2 > .hidden; echo 3 > asked.txt");
	req.outputs = vec!["asked.txt".into()];
	let (_, run, mut rx) = r.start(req);
	let evs = super::load::rest(&mut rx, Vec::new()).await;
	run.await.unwrap().unwrap();
	assert_eq!(
		sent.lock().unwrap().iter().collect::<Vec<_>>(),
		["asked.txt", "known.txt"]
	);
	let skipped = |e: &JobEvent| matches!(e, JobEvent::Skipped { path, .. } if path == "big.bin");
	assert!(evs.iter().any(skipped), "{evs:?}");
	assert_eq!(fs::read_to_string(r.root.join("known.txt")).unwrap(), "new\n");
	assert!(r.root.join("asked.txt").exists() && !r.root.join("big.bin").exists());
}
