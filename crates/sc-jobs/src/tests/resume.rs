//! Restarts (DESIGN.md, Jobs, Restarts), the executor's side: it keeps a job's frames until its origin has them,
//! sends them again to that origin alone, and holds a finished job until then.

use super::*;

/// An executor alone that holds a finished job for `grace_s`, with its outgoing frames collected.
fn executor(home: &Path, grace_s: u64) -> (Executor, mpsc::Receiver<(String, JobFrame)>) {
	let mut c = cfg("beta", 2);
	c.jobs.orphan_grace_s = grace_s;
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
		JobMsg::Error { reason } if f.seq == 0 => reason,
		m => panic!("expected a refusal, got {} (seq {})", crate::job_msg_name(m), f.seq),
	}
}

fn state(e: &Executor) -> Vec<String> {
	e.running().into_iter().map(|j| j.state).collect()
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
	assert_eq!(state(&e), ["held"], "kept after its end");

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

#[tokio::test(flavor = "multi_thread")]
async fn a_job_is_sent_again_at_most_sixteen_times() {
	let home = tempfile::tempdir().unwrap();
	let (e, mut rx) = executor(home.path(), 60);
	let job = JobId::random();
	deliver(&e, job, 0, JobMsg::Submit(resumable("true")));
	let n = until_end(&mut rx).await.len();
	for _ in 0..crate::resume::MAX_REPLAYS {
		deliver(&e, job, 0, JobMsg::Resume { after: 0 });
		for _ in 0..n {
			assert_ne!(frame(&mut rx).await.1.seq, 0);
		}
	}
	deliver(&e, job, 0, JobMsg::Resume { after: 0 });
	let (_, f) = frame(&mut rx).await;
	assert!(refusal(&f).contains("taken up more than 16 times"), "{}", refusal(&f));
	eventually("the job to end", || e.running().is_empty()).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_held_job_goes_after_the_grace_without_got() {
	let home = tempfile::tempdir().unwrap();
	let (e, mut rx) = executor(home.path(), 1);
	deliver(&e, JobId::random(), 0, JobMsg::Submit(resumable("true")));
	until_end(&mut rx).await;
	assert_eq!(state(&e), ["held"]);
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
	let (to, f) = frame(&mut rx).await;
	assert_eq!((to.as_str(), refusal(&f)), ("gamma", crate::not_held(job).as_str()));
	let other = JobId::random();
	deliver(&e, other, 1, JobMsg::Resume { after: 0 });
	let (to, f) = frame(&mut rx).await;
	assert_eq!((to.as_str(), refusal(&f)), ("alpha", crate::not_held(other).as_str()));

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

/// A job that has some of its inputs cannot take them again from a new origin: it ends, and says why.
#[tokio::test(flavor = "multi_thread")]
async fn a_resume_while_the_job_takes_its_inputs_ends_it() {
	let home = tempfile::tempdir().unwrap();
	let (e, mut rx) = executor(home.path(), 60);
	let job = JobId::random();
	let s = JobSpec {
		resume: true,
		..spec(vec![file("a.txt", b"x")])
	};
	deliver(&e, job, 0, JobMsg::Submit(s));
	loop {
		if let JobMsg::Need { .. } = frame(&mut rx).await.1.msg {
			break;
		}
	}
	deliver(&e, job, 1, JobMsg::Resume { after: 0 });
	let sent = until_end(&mut rx).await;
	match &sent.last().unwrap().1 {
		JobMsg::Error { reason } => assert!(reason.contains("restarted while it sent"), "{reason}"),
		m => panic!("{}", crate::job_msg_name(m)),
	}
	eventually("the job to end", || e.running().is_empty()).await;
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
		JobMsg::Error { reason } => assert!(reason.contains("alpha acknowledged none"), "{reason}"),
		m => panic!("{}", crate::job_msg_name(m)),
	}
	eventually("the job to end", || e.running().is_empty()).await;
}
