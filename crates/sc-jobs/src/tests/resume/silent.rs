//! A node that goes silent, and a time limit that changes while the job runs (DESIGN.md, Jobs, Detached jobs).

use super::window::read_all;
use super::*;
use crate::NotNow;
use sc_proto::api::Detach;
use sc_proto::{FEATURE_JOB_ADJUST, FEATURE_JOB_WINDOW};

fn detached_req(root: &Path, shell: &str) -> RunRequest {
	RunRequest {
		root: root.to_string_lossy().into(),
		cwd: root.to_string_lossy().into(),
		shell: Some(shell.into()),
		return_changed: true,
		detach: Some(Detach::default()),
		..Default::default()
	}
}

/// alpha asks beta and gamma. While `cut`, nothing passes between alpha and beta, and neither sees the other.
struct Net {
	home: tempfile::TempDir,
	root: PathBuf,
	alpha: Paths,
	execs: HashMap<&'static str, Arc<Executor>>,
	cut: Arc<AtomicBool>,
	current: Arc<Mutex<Option<Arc<Origin>>>>,
}

fn node(name: &str) -> NodeStatus {
	let mut n = status(name, 1, vec![]);
	n.info.job_resume = true;
	n.info.features = vec![FEATURE_JOB_WINDOW.into(), FEATURE_JOB_ADJUST.into()];
	n
}

impl Net {
	fn new() -> Self {
		let home = tempfile::tempdir().unwrap();
		let root = home.path().join("project");
		fs::create_dir_all(&root).unwrap();
		let cut = Arc::new(AtomicBool::new(false));
		let current: Arc<Mutex<Option<Arc<Origin>>>> = Arc::default();
		let mut execs = HashMap::new();
		for name in ["beta", "gamma"] {
			let (tx, mut rx) = mpsc::channel::<(String, JobFrame)>(64);
			let (c, c2, cur) = (cut.clone(), cut.clone(), current.clone());
			let exec = Executor::new(
				Arc::new(rcfg(name, 1)),
				Paths::from_home(&home.path().join(name)),
				std::env::var("PATH").unwrap(),
				Arc::new(move |_| name != "beta" || !c.load(Ordering::SeqCst)),
				tx,
			);
			execs.insert(name, Arc::new(exec));
			tokio::spawn(async move {
				while let Some((to, f)) = rx.recv().await {
					let passes = to == "alpha" && (name != "beta" || !c2.load(Ordering::SeqCst));
					let o = cur.lock().unwrap().clone();
					if let Some(o) = o.filter(|_| passes) {
						o.deliver(name, f);
					}
				}
			});
		}
		let alpha = Paths::from_home(&home.path().join("alpha"));
		let n = Self {
			home,
			root,
			alpha,
			execs,
			cut,
			current,
		};
		n.restart();
		n
	}

	/// A new daemon of alpha.
	fn restart(&self) -> Arc<Origin> {
		let (tx, mut rx) = mpsc::channel::<(String, JobFrame)>(64);
		let (c, c2, execs) = (self.cut.clone(), self.cut.clone(), self.execs.clone());
		let o = Arc::new(Origin::new(
			Arc::new(rcfg("alpha", 0)),
			self.alpha.clone(),
			tx,
			Arc::new(move |n: &str| n != "beta" || !c.load(Ordering::SeqCst)),
		));
		tokio::spawn(async move {
			while let Some((to, f)) = rx.recv().await {
				if to != "beta" || !c2.load(Ordering::SeqCst) {
					execs[to.as_str()].deliver("alpha", f);
				}
			}
		});
		o.take_up();
		*self.current.lock().unwrap() = Some(o.clone());
		o
	}

	fn link(&self, up: bool) {
		self.cut.store(!up, Ordering::SeqCst);
		if up {
			self.execs["beta"].node_up("alpha");
			self.current.lock().unwrap().clone().unwrap().node_up("beta");
		}
	}

	fn run(
		&self,
		job: JobId,
		shell: &str,
		on: &[&str],
	) -> (tokio::task::JoinHandle<anyhow::Result<()>>, mpsc::Receiver<JobEvent>) {
		let o = self.current.lock().unwrap().clone().unwrap();
		let req = detached_req(&self.root, shell);
		let mut nodes = vec![status("alpha", 0, vec![])];
		nodes.extend(on.iter().map(|n| node(n)));
		let (tx, rx) = mpsc::channel(64);
		o.begin(job, &req);
		o.shown(job, 0);
		(tokio::spawn(async move { o.run(job, req, nodes, tx).await }), rx)
	}

	fn given_up(&self) -> usize {
		fs::read_dir(self.alpha.given_up()).map_or(0, |d| d.count())
	}
}

/// What was given up is over for good: its node, back while the second run is under way, gets a cancel, and nothing of it
/// reaches the folder, the output or the exit code. Whether it still runs then or ended, and over a restart of alpha.
#[tokio::test(flavor = "multi_thread")]
async fn a_run_given_up_leaves_nothing_behind() {
	for (ended, restart) in [(false, false), (true, false), (false, true)] {
		let n = Net::new();
		write(&n.root, "a.txt", "before\n");
		let (old, new) = (n.home.path().join("old"), n.home.path().join("new"));
		let shell = format!(
			"case $PWD in */beta/*) w='{}'; c=7;; *) w='{}'; c=0;; esac; echo run$c; \
			 while [ ! -e $w ]; do sleep 0.05; done; echo end$c; echo $c > a.txt; exit $c",
			old.display(),
			new.display()
		);
		let job = JobId::random();
		let (run, mut rx) = n.run(job, &shell, &["beta"]);
		let o = n.current.lock().unwrap().clone().unwrap();
		let mut c = Client::default();
		while c.lines() == 0 {
			assert!(c.next(&o, job, &mut rx).await, "{:?}", c.failed);
		}
		assert!(o.wait_for(job, Duration::ZERO), "a node that is heard is not silent");
		assert!(!o.wait_for(JobId::random(), Duration::ZERO));
		tokio::time::sleep(Duration::from_millis(600)).await;
		assert!(!run.is_finished());
		assert!(o.wait_for(job, Duration::from_secs(3600)));
		n.link(false);
		tokio::time::sleep(Duration::from_millis(1200)).await;
		assert!(!run.is_finished(), "it waits");
		// Already silent for longer than this.
		o.wait_for(job, Duration::from_secs(1));
		let (_, c) = read_all(&o, job, &mut rx).await;
		assert!(run.await.unwrap().is_err());
		let why = c.failed.unwrap();
		assert!(why.starts_with("true: lost beta for "), "{why}");

		let o = if restart { n.restart() } else { o };
		let (run, mut rx) = n.run(job, &shell, &["beta"]);
		let (_, c) = read_all(&o, job, &mut rx).await;
		let why = c.failed.unwrap();
		assert!(why.contains("beta still has the run"), "{why}");
		assert!(
			run.await
				.unwrap()
				.unwrap_err()
				.downcast_ref::<NotNow>()
				.is_some_and(|n| n.later)
		);

		let (run, mut rx) = n.run(job, &shell, &["beta", "gamma"]);
		let mut c = Client::default();
		while c.lines() == 0 {
			assert!(c.next(&o, job, &mut rx).await, "{:?}", c.failed);
		}
		if ended {
			fs::write(&old, "").unwrap();
			eventually("the old run to end", || state(&n.execs["beta"]) == ["held"]).await;
		}
		n.link(true);
		eventually("beta to let the old run go", || {
			n.execs["beta"].running().is_empty() && n.given_up() == 0
		})
		.await;
		assert_eq!(read(&n.root, "a.txt"), "before\n");
		fs::write(&old, "").unwrap();
		fs::write(&new, "").unwrap();
		while c.next(&o, job, &mut rx).await {}
		run.await.unwrap().unwrap();
		assert_eq!((c.out.as_str(), c.code), ("run0\nend0\n", Some(0)));
		assert_eq!(read(&n.root, "a.txt"), "0\n");
		o.ended(job, true).await;

		// It may go there again.
		let (run, mut rx) = n.run(job, &shell, &["beta"]);
		let (_, c) = read_all(&o, job, &mut rx).await;
		run.await.unwrap().unwrap();
		assert_eq!(c.code, Some(7));
	}
}

/// The `Submit` of a run given up may still wait in custody: that its node has no such job counts only once it would be
/// stale there.
#[tokio::test(flavor = "multi_thread")]
async fn a_submit_under_way_keeps_its_node_out() {
	let n = Net::new();
	n.link(false);
	let job = JobId::random();
	let (run, _rx) = n.run(job, "true", &["beta"]);
	let o = n.current.lock().unwrap().clone().unwrap();
	eventually("the submit", || o.running().iter().any(|j| j.state == "submitted")).await;
	o.wait_for(job, Duration::ZERO);
	assert!(run.await.unwrap().is_err());
	n.link(true);
	let (reason, lost) = (crate::not_held(job), true);
	let msg = JobMsg::Error { reason, lost };
	assert!(o.deliver("beta", JobFrame { job, seq: 0, msg }));
	let (run, _rx) = n.run(job, "true", &["beta"]);
	let e = run.await.unwrap().unwrap_err();
	assert!(format!("{e:#}").contains("beta still has the run"), "{e:#}");
}

/// A new time limit holds at once, counted from the start of the command, within the limits of the node and the group.
#[tokio::test(flavor = "multi_thread")]
async fn a_running_job_takes_a_new_time_limit() {
	let n = Net::new();
	let o = n.current.lock().unwrap().clone().unwrap();
	let max = sc_config::Config::default().jobs.max_runtime_s;
	let job = JobId::random();
	let (run, mut rx) = n.run(job, "echo on; sleep 60", &["beta"]);
	let mut c = Client::default();
	while c.lines() == 0 {
		assert!(c.next(&o, job, &mut rx).await, "{:?}", c.failed);
	}
	assert_eq!(o.adjust(job, max + 1).await.unwrap(), max, "the node's own limit");
	assert_eq!(o.adjust(job, 0).await.unwrap(), max);
	// Nobody else may: the answer is the one for a job that is not theirs.
	let msg = JobMsg::Adjust { timeout_s: 1 };
	n.execs["beta"].deliver("mallory", JobFrame { job, seq: 0, msg });
	tokio::time::sleep(Duration::from_millis(1500)).await;
	assert!(!run.is_finished());
	let t = Instant::now();
	assert_eq!(o.adjust(job, 1).await.unwrap(), 1);
	while c.next(&o, job, &mut rx).await {}
	assert!(run.await.unwrap().is_err());
	assert_eq!(c.failed.as_deref(), Some("beta: timed out after 1 s"));
	assert!(t.elapsed() < Duration::from_secs(10));
	assert!(o.adjust(job, 1).await.is_err(), "it ended");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_longer_limit_keeps_a_job_alive_there_and_here() {
	for here in [false, true] {
		let n = Net::new();
		let o = n.current.lock().unwrap().clone().unwrap();
		let job = JobId::random();
		let req = RunRequest {
			timeout_s: Some(2),
			detach: None,
			..detached_req(&n.root, "echo on; sleep 3; echo done")
		};
		let nodes = if here {
			vec![status("alpha", 1, vec![])]
		} else {
			vec![status("alpha", 0, vec![]), node("beta")]
		};
		let (tx, mut rx) = mpsc::channel(64);
		o.begin(job, &req);
		let o2 = o.clone();
		let run = tokio::spawn(async move { o2.run(job, req, nodes, tx).await });
		loop {
			match rx.recv().await.expect("it runs") {
				JobEvent::Output { .. } => break,
				JobEvent::Failed { reason, .. } => panic!("{reason}"),
				_ => {}
			}
		}
		assert_eq!(o.adjust(job, 30).await.unwrap(), 30);
		while rx.recv().await.is_some() {}
		run.await.unwrap().unwrap();
	}
}

/// Before it goes anywhere a job asks for the new limit, and a node that does not read `Adjust` keeps the old one.
#[tokio::test(flavor = "multi_thread")]
async fn a_limit_changes_before_the_job_goes_and_not_on_an_older_node() {
	let home = tempfile::tempdir().unwrap();
	let (o, _paths, mut out, req) = lone_origin(home.path());
	let job = JobId::random();
	o.begin(job, &req);
	assert_eq!(o.adjust(job, 5).await.unwrap(), 5);
	let mut beta = node("beta");
	beta.info.features.clear();
	let (o2, nodes) = (o.clone(), vec![status("alpha", 0, vec![]), beta]);
	let _run = tokio::spawn(async move { o2.run(job, req, nodes, mpsc::channel(64).0).await });
	let JobMsg::Submit(spec) = frame(&mut out).await.1.msg else {
		panic!("no submit")
	};
	assert_eq!(spec.timeout_s, Some(5));
	let e = o.adjust(job, 9).await.unwrap_err();
	assert!(format!("{e:#}").contains("older"), "{e:#}");
}

/// The group's limit holds for a new one too.
#[tokio::test(flavor = "multi_thread")]
async fn a_new_limit_stays_within_the_groups() {
	let home = tempfile::tempdir().unwrap();
	let (e, mut rx) = executor(home.path(), 60);
	let job = JobId::random();
	let group = sc_config::GroupConfig {
		name: "team".into(),
		sandbox: false,
		max_runtime_s: 20,
		..Default::default()
	};
	let submit = JobFrame {
		job,
		seq: 0,
		msg: JobMsg::Submit(resumable("sleep 60")),
	};
	e.deliver_group("alpha", submit, Some(&group));
	for (ask, get) in [(0, 20), (900, 20), (7, 7)] {
		deliver(&e, job, 0, JobMsg::Adjust { timeout_s: ask });
		let got = loop {
			if let JobMsg::Adjusted { timeout_s } = frame(&mut rx).await.1.msg {
				break timeout_s;
			}
		};
		assert_eq!(got, get);
	}
	e.cancel(job);
}
