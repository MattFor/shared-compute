//! The window, instances and detached jobs (DESIGN.md, Jobs).

use super::*;
use sc_proto::api::Detach;
use sc_proto::{FEATURE_JOB_WINDOW, JOB_WINDOW};

const MIB: usize = 1 << 20;

/// [`Restarts`] whose beta paces its frames, with `jobs.resume` as given.
fn paced(resume: bool) -> Restarts {
	let (mut alpha, mut beta) = (rcfg("alpha", 0), rcfg("beta", 1));
	for c in [&mut alpha, &mut beta] {
		(c.jobs.resume, c.jobs.orphan_grace_s) = (resume, 30);
	}
	with_window(Restarts::with(alpha, beta, resume))
}

fn with_window(mut net: Restarts) -> Restarts {
	net.nodes[1].info.features = vec![FEATURE_JOB_WINDOW.into()];
	net
}

/// What went from one node to the other and was not taken yet, as `Window`s say, and the most of it there ever was.
#[derive(Default)]
struct UnderWay {
	frames: Vec<(u32, usize)>,
	sent: usize,
	most: usize,
	windows: usize,
}

/// Count the paced frames from `node`; a frame `lose` returns true for (given the bytes sent so far) is lost.
fn count(
	net: &Restarts,
	node: &'static str,
	mut lose: impl FnMut(&JobFrame, usize) -> bool + Send + 'static,
) -> Arc<Mutex<UnderWay>> {
	let way: Arc<Mutex<UnderWay>> = Arc::default();
	let w2 = way.clone();
	*net.lose.lock().unwrap() = Box::new(move |from, f| {
		let mut w = w2.lock().unwrap();
		let n = match &f.msg {
			JobMsg::Blob { data, .. } | JobMsg::Output { data, .. } if from == node => data.len(),
			JobMsg::Window { taken } if from != node => {
				w.windows += 1;
				let lost = lose(f, w.sent);
				if !lost {
					w.frames.retain(|x| x.0 > *taken);
				}
				return lost;
			}
			_ => return lose(f, w.sent),
		};
		w.sent += n;
		w.frames.push((f.seq, n));
		w.most = w.most.max(w.frames.iter().map(|x| x.1).sum());
		lose(f, w.sent)
	});
	way
}

/// Read `job`'s events to the end, as a client does: bytes of output, the exit code, the files, why it failed.
async fn read_all(o: &Origin, job: JobId, rx: &mut mpsc::Receiver<JobEvent>) -> (usize, Client) {
	let (mut c, mut bytes) = (Client::default(), 0);
	while let Some(e) = tokio::time::timeout(Duration::from_secs(60), rx.recv())
		.await
		.expect("events stopped")
	{
		match e {
			JobEvent::Output { data_b64, seq, .. } if seq > c.seen => {
				bytes += data_b64.len() / 4 * 3 - data_b64.bytes().rev().take_while(|b| *b == b'=').count();
				c.seen = seq;
				o.shown(job, seq);
			}
			JobEvent::Exited { code, .. } => c.code = code,
			JobEvent::Artefact { path, .. } => {
				c.files.insert(path);
			}
			JobEvent::Failed { reason, lost } => c.failed = Some(format!("{lost}: {reason}")),
			_ => {}
		}
	}
	(bytes, c)
}

#[tokio::test(flavor = "multi_thread")]
async fn a_paused_client_stops_no_job_however_much_it_prints() {
	for resume in [true, false] {
		let net = paced(resume);
		let way = count(&net, "beta", |_, _| false);
		let bytes = 80 * MIB;
		let (job, run, mut rx) = net.start(net.req(&format!("head -c {bytes} /dev/zero; exit 3")));
		let sent = || way.lock().unwrap().sent;
		// Nobody reads: it fills what there is between the two, and stops there.
		eventually("the window to fill", || sent() > JOB_WINDOW / 4 * 3).await;
		let (mut before, mut same) = (0, 0);
		while same < 5 {
			tokio::time::sleep(Duration::from_millis(100)).await;
			same = if sent() == before { same + 1 } else { 0 };
			before = sent();
		}
		assert!(before < 60 * MIB, "{before} bytes went out while nobody read");
		assert_eq!(net.exec.running()[0].state, "running");
		let (got, c) = read_all(&net.origin(), job, &mut rx).await;
		run.await.unwrap().unwrap();
		assert_eq!((got, c.code, c.failed), (bytes, Some(3), None), "resume {resume}");
		let most = way.lock().unwrap().most;
		assert!(most <= JOB_WINDOW, "{most} bytes under way");
	}
}

#[tokio::test(flavor = "multi_thread")]
async fn files_bigger_than_the_window_arrive_whole_both_ways() {
	for (resume, node) in [(true, "alpha"), (false, "beta")] {
		let net = paced(resume);
		let way = count(&net, node, |_, _| false);
		let data: Vec<u8> = (0..40 * MIB).map(|i| (i / 7 % 251) as u8).collect();
		fs::write(net.root.join("in.bin"), &data).unwrap();
		let req = RunRequest {
			outputs: vec!["out/*".into()],
			..net.req("mkdir out; cp in.bin out/a; head -c 9000000 in.bin > out/b")
		};
		let (job, run, mut rx) = net.start(req);
		let (_, c) = read_all(&net.origin(), job, &mut rx).await;
		run.await.unwrap().unwrap();
		assert_eq!((c.code, c.failed, c.files.len()), (Some(0), None, 2));
		assert!(fs::read(net.root.join("out/a")).unwrap() == data, "changed on the way");
		assert!(
			fs::read(net.root.join("out/b")).unwrap() == data[..9_000_000],
			"changed on the way"
		);
		let w = way.lock().unwrap();
		assert!(w.sent >= data.len() && w.windows > 0);
		assert!(w.most <= JOB_WINDOW, "{} bytes under way from {node}", w.most);
	}
}

/// The sender's count: a `Window` frees what it names and nothing else, one that says nothing new lets a single frame
/// out, and what is to go out again counts only as it does.
#[test]
fn a_window_frees_what_it_names() {
	let f = crate::run::Flow::new(true);
	let half = JOB_WINDOW / 2;
	f.sent(1, None);
	f.sent(2, Some(half));
	f.sent(3, Some(half));
	assert!(!f.fits(1));
	f.taken(4);
	assert!(!f.fits(1), "never sent");
	f.taken(1);
	assert!(!f.fits(1), "it frees no data");
	f.taken(1);
	assert!(f.fits(half), "the receiver waits: one more shows it what was lost");
	f.sent(4, Some(half));
	assert!(!f.fits(1));
	f.taken(2);
	f.taken(1);
	assert!(!f.fits(1), "3 and 4 are under way");
	f.again(2);
	assert!(f.fits(JOB_WINDOW), "they go out again");
	f.sent(3, Some(half));
	assert!(f.fits(half) && !f.fits(half + 1));
	f.taken(3);
	assert!(f.fits(JOB_WINDOW));
	assert!(crate::run::Flow::new(false).fits(usize::MAX));
}

/// Every `Window` lost until the sender has to wait, and then output lost on the way too: what the receiver says while
/// nothing comes gets both going again.
#[tokio::test(flavor = "multi_thread")]
async fn lost_windows_and_lost_output_stall_no_job() {
	for lose_output in [false, true] {
		let net = paced(true);
		let (mut last, mut waits) = (usize::MAX, false);
		let way = count(&net, "beta", move |f, sent| match f.msg {
			JobMsg::Window { .. } => {
				waits |= sent > 0 && sent == last;
				last = sent;
				!waits
			}
			JobMsg::Output { .. } => lose_output && !waits && sent > JOB_WINDOW / 2,
			_ => false,
		});
		let bytes = 40 * MIB;
		let (job, run, mut rx) = net.start(net.req(&format!("head -c {bytes} /dev/zero")));
		let (got, c) = read_all(&net.origin(), job, &mut rx).await;
		run.await.unwrap().unwrap();
		assert_eq!((got, c.code, c.failed), (bytes, Some(0), None));
		assert!(way.lock().unwrap().windows > 0);
	}
}

/// A chunk of an input lost on the way ends the job, and its failure says that another run may succeed.
#[tokio::test(flavor = "multi_thread")]
async fn a_lost_input_is_a_lost_job() {
	let net = paced(true);
	write(&net.root, "in.bin", &"x".repeat(3 * MIB));
	let mut blobs = 0;
	count(&net, "alpha", move |f, _| {
		blobs += usize::from(matches!(f.msg, JobMsg::Blob { .. }));
		blobs == 2
	});
	let (job, run, mut rx) = net.start(net.req("true"));
	let (_, c) = read_all(&net.origin(), job, &mut rx).await;
	assert!(run.await.unwrap().is_err());
	let why = c.failed.unwrap();
	assert!(why.starts_with("true: beta: ") && why.contains("out of order"), "{why}");
}

/// Between nodes of which one does not know the window, none of its frames goes either way.
#[tokio::test(flavor = "multi_thread")]
async fn a_node_without_the_window_sees_none_of_it() {
	let mut net = paced(true);
	net.nodes[1].info.features.clear();
	let way = count(&net, "beta", |f, _| {
		assert!(!matches!(&f.msg, JobMsg::Submit(s) if s.window), "asked for a window");
		false
	});
	write(&net.root, "in.bin", &"x".repeat(6 * MIB));
	let (job, run, mut rx) = net.start(net.req("cat in.bin; echo more >> in.bin"));
	let (got, c) = read_all(&net.origin(), job, &mut rx).await;
	run.await.unwrap().unwrap();
	assert_eq!((got, c.code, c.files.len()), (6 * MIB, Some(0), 1));
	assert_eq!(way.lock().unwrap().windows, 0);
}

/// Another run of the executor's daemon has none of the jobs of the one before: each is asked for, with and without a
/// record, and ends when it is not held. One whose `Submit` still is on its way goes on. The same run, and a node that
/// gives no number, change nothing.
#[tokio::test(flavor = "multi_thread")]
async fn a_new_run_of_the_executors_daemon_ends_its_jobs() {
	for resume in [true, false] {
		let home = tempfile::tempdir().unwrap();
		let (o, _paths, mut out, req) = lone_origin(home.path());
		let mut beta = status("beta", 1, vec![]);
		(beta.info.job_resume, beta.info.instance) = (resume, 7);
		let (job, (tx, mut events)) = (JobId::random(), mpsc::channel(64));
		let (o2, nodes) = (o.clone(), vec![status("alpha", 0, vec![]), beta]);
		let run = tokio::spawn(async move { o2.run(job, req, nodes, tx).await });
		assert!(matches!(frame(&mut out).await.1.msg, JobMsg::Submit(_)));
		let refuse = || {
			let (reason, lost) = (crate::not_held(job), true);
			let msg = JobMsg::Error { reason, lost };
			o.deliver("beta", JobFrame { job, seq: 0, msg });
		};
		o.node_instance("beta", 8);
		while !matches!(frame(&mut out).await.1.msg, JobMsg::Window { taken: 0 }) {}
		refuse();
		let msg = JobMsg::Queued { ahead: 1 };
		o.deliver("beta", JobFrame { job, seq: 1, msg });
		eventually("the job to be queued there", || {
			o.running().iter().any(|j| j.state == "queued")
		})
		.await;
		while out.try_recv().is_ok() {}
		o.node_instance("beta", 8);
		o.node_instance("beta", 0);
		o.node_instance("gamma", 9);
		while let Ok((_, f)) = out.try_recv() {
			assert!(matches!(f.msg, JobMsg::Got { .. }), "asked for nothing");
		}
		o.node_instance("beta", 9);
		while !matches!(frame(&mut out).await.1.msg, JobMsg::Window { taken: 0 }) {}
		refuse();
		let (_, c) = read_all(&o, job, &mut events).await;
		let why = c.failed.expect("it ends");
		assert_eq!(why, "true: beta: its daemon restarted and lost the job: run it again");
		assert!(run.await.unwrap().is_err() && o.running().is_empty());
	}
}

/// An executor answers a question about a job it does not have, and one about a job it has changes nothing.
#[tokio::test(flavor = "multi_thread")]
async fn an_executor_says_which_jobs_it_has_not() {
	let home = tempfile::tempdir().unwrap();
	let (e, mut rx) = executor(home.path(), 60);
	let job = JobId::random();
	deliver(&e, job, 0, JobMsg::Window { taken: 0 });
	assert_eq!(refusal(&frame(&mut rx).await.1), crate::not_held(job));
	deliver(&e, job, 0, JobMsg::Submit(resumable("sleep 1; echo one")));
	deliver(&e, job, 0, JobMsg::Window { taken: 0 });
	let sent = until_end(&mut rx).await;
	assert!(matches!(sent.last().unwrap(), (1.., JobMsg::Done)), "it ran on");
}

fn detached(net: &Restarts, shell: &str) -> RunRequest {
	RunRequest {
		detach: Some(Detach::default()),
		..net.req(shell)
	}
}

/// alpha with a grace of 1 s for a client, beta with one of 1 s for its origin: a detached job outlasts both.
fn detaching(f: impl FnOnce(&mut Config)) -> Restarts {
	let (mut alpha, mut beta) = (rcfg("alpha", 0), rcfg("beta", 1));
	(alpha.jobs.orphan_grace_s, beta.jobs.orphan_grace_s) = (1, 1);
	f(&mut beta);
	with_window(Restarts::with(alpha, beta, true))
}

/// alpha's daemon stops, as `daemon --stop` does, and beta loses it.
async fn stop(net: &Restarts, job: JobId, run: tokio::task::JoinHandle<anyhow::Result<()>>) {
	let o = net.origin();
	assert!(o.stop().is_empty(), "the stop cancels nothing");
	assert!(o.cancel(job) && o.stopping() == 0);
	o.forget();
	net.sees.store(false, Ordering::SeqCst);
	run.abort();
	let _ = run.await;
	assert!(net.records() > 0, "the record stays");
}

fn spooled(net: &Restarts) -> Vec<u64> {
	fs::read_dir(net.beta.spool()).map_or(vec![], |d| d.map(|e| e.unwrap().metadata().unwrap().len()).collect())
}

#[tokio::test(flavor = "multi_thread")]
async fn a_detached_job_outlives_the_stop_of_its_origin() {
	let net = detaching(|_| {});
	write(&net.root, "a.txt", "before\n");
	let go = net.root.parent().unwrap().join("go");
	let bytes = 70 * MIB;
	let shell = format!(
		"echo started; while [ ! -e '{}' ]; do sleep 0.05; done; head -c {bytes} /dev/zero; echo after > a.txt; exit 3",
		go.display()
	);
	let (job, run, mut rx) = net.start(detached(&net, &shell));
	let mut c = Client::default();
	while c.lines() == 0 {
		assert!(c.next(&net.origin(), job, &mut rx).await, "{:?}", c.failed);
	}
	stop(&net, job, run).await;
	drop(rx);
	// Longer than a job waits that is not detached.
	tokio::time::sleep(Duration::from_millis(1500)).await;
	assert_eq!(state(&net.exec), ["running"]);
	fs::write(&go, "").unwrap();
	eventually("the job to end without its origin", || state(&net.exec) == ["held"]).await;
	assert_eq!(spooled(&net), [(bytes + "started\n".len()) as u64]);

	// Its slot, the only one, is free; its workspace is not.
	let marker = net.root.parent().unwrap().join("marker");
	let (other, same) = (JobId::random(), JobId::random());
	net.exec.deliver(
		"alpha",
		JobFrame {
			job: other,
			seq: 1,
			msg: JobMsg::Submit(resumable(&format!("echo x > '{}'", marker.display()))),
		},
	);
	eventually("another job to run", || marker.exists()).await;
	net.exec.cancel(other);
	eventually("it to go", || net.exec.running().len() == 1).await;
	let submit = JobSpec {
		shell: Some("true".into()),
		workspace: workspace_key("alpha", &net.root),
		..spec(vec![])
	};
	let msg = JobMsg::Submit(submit);
	net.exec.deliver("alpha", JobFrame { job: same, seq: 1, msg });
	tokio::time::sleep(Duration::from_millis(300)).await;
	assert_eq!(net.exec.running().len(), 2, "it waits for the workspace");
	net.exec.cancel(same);

	net.sees.store(true, Ordering::SeqCst);
	let o = net.restart();
	o.take_up();
	assert_eq!(o.detached_waiting(), [job]);
	tokio::time::sleep(Duration::from_millis(1500)).await;
	assert_eq!(o.detached_waiting(), [job], "no grace for a client");
	let (tx, mut rx) = mpsc::channel(4);
	let run = tokio::spawn(o.attach(job, tx).unwrap());
	assert!(o.detached_waiting().is_empty());
	let (got, c2) = read_all(&o, job, &mut rx).await;
	run.await.unwrap().unwrap();
	// What the first client wrote out may come again: it was not acknowledged yet.
	assert!(got == bytes || got == bytes + "started\n".len(), "{got}");
	assert_eq!((c2.code, c2.failed), (Some(3), None));
	assert_eq!(read(&net.root, "a.txt"), "after\n");
	o.ended(job, true).await;
	eventually("beta to let it go", || net.exec.running().is_empty()).await;
	assert!(spooled(&net).is_empty() && net.records() == 0);
}

/// The reason a detached job failed waits for its origin too.
#[tokio::test(flavor = "multi_thread")]
async fn a_detached_jobs_failure_waits_for_its_origin() {
	let net = detaching(|b| b.jobs.max_runtime_s = 2);
	let (job, run, mut rx) = net.start(detached(&net, "echo started; sleep 60"));
	let mut c = Client::default();
	while c.lines() == 0 {
		assert!(c.next(&net.origin(), job, &mut rx).await, "{:?}", c.failed);
	}
	stop(&net, job, run).await;
	eventually("the time limit", || state(&net.exec) == ["held"]).await;
	net.sees.store(true, Ordering::SeqCst);
	let o = net.restart();
	o.take_up();
	let (tx, mut rx) = mpsc::channel(4);
	let run = tokio::spawn(o.attach(job, tx).unwrap());
	let (_, c) = read_all(&o, job, &mut rx).await;
	assert!(run.await.unwrap().is_err());
	assert_eq!(c.failed.as_deref(), Some("false: beta: timed out after 2 s"));
	eventually("beta to let it go", || net.exec.running().is_empty()).await;
	assert_eq!(net.records(), 0);
}

/// A detached job that waited in the queue and is refused there sends its origin both, in order, so that it goes to the
/// next node, and is not held.
#[tokio::test(flavor = "multi_thread")]
async fn a_refused_detached_job_is_not_held() {
	let home = tempfile::tempdir().unwrap();
	let (e, mut rx) = executor_with(home.path(), rcfg("beta", 1));
	let (busy, job) = (JobId::random(), JobId::random());
	deliver(&e, busy, 0, JobMsg::Submit(resumable("sleep 60")));
	while !matches!(frame(&mut rx).await.1.msg, JobMsg::Started { .. }) {}
	let spec = JobSpec {
		detached: true,
		queue_s: Some(1),
		..resumable("true")
	};
	deliver(&e, job, 0, JobMsg::Submit(spec));
	let sent = until_end(&mut rx).await;
	let names: Vec<_> = sent.iter().map(|(s, m)| (*s, crate::job_msg_name(m))).collect();
	assert_eq!(names, [(1, "Queued"), (2, "Rejected")]);
	eventually("it to go", || e.running().len() == 1).await;
	e.cancel(busy);
	eventually("the other to go", || e.running().is_empty()).await;
}

/// Output past `jobs.detach_log_mb` goes, one line says so, and the job goes on to its end.
#[tokio::test(flavor = "multi_thread")]
async fn a_detached_jobs_output_is_kept_up_to_its_cap() {
	let net = detaching(|b| b.jobs.detach_log_mb = 1);
	let (job, run, mut rx) = net.start(detached(&net, "head -c 3000000 /dev/zero; echo more; exit 4"));
	let mut c = Client::default();
	while c.next(&net.origin(), job, &mut rx).await {}
	run.await.unwrap().unwrap();
	let (kept, note) = c.out.split_at(MIB);
	assert!(kept.bytes().all(|b| b == 0));
	assert_eq!(
		note,
		"shared-compute: output past 1 MB (jobs.detach_log_mb) is dropped from here on\n"
	);
	assert_eq!(c.code, Some(4));
}

/// A group's node gets no long hold and no space on this disk, whatever its spec says.
#[tokio::test(flavor = "multi_thread")]
async fn a_group_peers_detached_job_is_one_like_any_other() {
	let home = tempfile::tempdir().unwrap();
	let (e, mut rx) = executor(home.path(), 60);
	let spec = JobSpec {
		detached: true,
		..resumable("echo one")
	};
	let (job, msg) = (JobId::random(), JobMsg::Submit(spec));
	e.deliver_group("alpha", JobFrame { job, seq: 0, msg }, Some(&team(|_| {})));
	let sent = until_end(&mut rx).await;
	assert!(matches!(sent.last().unwrap().1, JobMsg::Done), "it ran");
	eventually("the job to be let go without a Got", || e.running().is_empty()).await;
	assert!(!Paths::from_home(home.path()).spool().exists());
}

/// An executor that says the end of a job again, because the `Got` of it was lost, gets one for a job that is over.
#[tokio::test(flavor = "multi_thread")]
async fn an_origin_acknowledges_the_end_of_a_job_it_no_longer_has() {
	let home = tempfile::tempdir().unwrap();
	let (o, _paths, mut out, _) = lone_origin(home.path());
	let job = JobId::random();
	let say = |seq, msg| o.deliver("beta", JobFrame { job, seq, msg });
	say(8, JobMsg::Queued { ahead: 0 });
	say(9, JobMsg::Done);
	let (to, f) = frame(&mut out).await;
	assert!(to == "beta" && f.job == job && matches!(f.msg, JobMsg::Got { seq: 9 }));
	o.stop();
	say(9, JobMsg::Done);
	assert!(out.try_recv().is_err(), "the next daemon may have a record of it");
}
