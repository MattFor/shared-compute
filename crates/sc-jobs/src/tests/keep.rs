use super::*;

/// A job folder with orders for `sh -c text` in it, as a daemon leaves one.
fn folder(home: &Path, text: &str, secs: u64, log_mb: u64, grace_s: u64) -> (PathBuf, JobId) {
	let job = JobId::random();
	let dir = home.join("spool").join(job.to_string());
	fsx::private_dir(&dir).unwrap();
	let (env, argv) = (BTreeMap::new(), Vec::new());
	let path = std::env::var("PATH").unwrap();
	let j = Job {
		launch: Launch {
			path_env: &path,
			nice: 0,
			cpus: None,
			jobs: 1,
			mem_mb: None,
			env: &env,
			sandbox: None,
			// The texts are for `sh`: Git's on Windows.
			shell: if cfg!(windows) { JobShell::Sh } else { JobShell::Auto },
		},
		root: home,
		cwd: "",
		argv: &argv,
		shell: Some(text),
		name: "t".into(),
		runner: None,
	};
	let orders = Orders::of(job, &j, None, &run::limit(secs).borrow());
	let control = Control {
		secs,
		log_mb,
		grace_s,
		..Default::default()
	};
	resume::put(&dir.join(CONTROL), &to_cbor(&control).unwrap()).unwrap();
	resume::put(&dir.join(JOB), &to_cbor(&"mine").unwrap()).unwrap();
	resume::put(&dir.join(ORDERS), &to_cbor(&orders).unwrap()).unwrap();
	(dir, job)
}

/// Run the keeper of `dir` in this process, and wait until it began.
async fn begin(dir: &Path) -> tokio::task::JoinHandle<Result<()>> {
	let d = dir.to_path_buf();
	let t = tokio::spawn(async move { super::run(&d).await });
	while !started(dir) && !t.is_finished() {
		tokio::time::sleep(Duration::from_millis(2)).await;
	}
	t
}

fn daemon(home: &Path) -> Keepers {
	Keepers::new("unused".into(), &paths(home)).unwrap()
}

fn paths(home: &Path) -> Paths {
	let mut p = Paths::from_home(home);
	p.state_dir = home.into();
	p
}

fn kill() -> KillTx {
	Arc::new(watch::channel(None).0)
}

/// Everything a daemon reads from `k`: the output of each stream, the exit code, how it ended.
async fn all(k: &mut View, kill: &KillTx) -> ([String; 2], Option<i32>, Result<(), Stop>) {
	let (mut out, mut code, mut rx) = ([String::new(), String::new()], None, kill.subscribe());
	loop {
		match k.next(&mut rx).await {
			Ok(new) => {
				for (said, _) in new {
					match said {
						Said::Output { stream, offset, len } => {
							let b = k.bytes(offset, len).unwrap();
							out[usize::from(stream == Stream::Stderr)] += std::str::from_utf8(&b).unwrap();
						}
						Said::Msg(m) => match *m {
							JobMsg::Output { data, .. } => out[1] += std::str::from_utf8(&data).unwrap(),
							JobMsg::Exited { code: c, .. } => code = c,
							_ => {}
						},
					}
				}
			}
			Err(how) => return (out, code, how),
		}
	}
}

#[tokio::test]
async fn a_keeper_writes_down_what_its_command_says_and_how_it_ended() {
	let home = tempfile::tempdir().unwrap();
	let _d = daemon(home.path());
	let (dir, job) = folder(
		home.path(),
		"echo a; sleep 0.1; echo b >&2; sleep 0.1; echo c; exit 7",
		60,
		1,
		60,
	);
	begin(&dir).await.await.unwrap().unwrap();
	assert!(
		!dir.join(ORDERS).exists(),
		"the command and its environment stay on disk"
	);
	assert!(
		begin(&dir).await.await.unwrap().is_err(),
		"a folder has one keeper, ever"
	);

	// Nobody read it while it ran.
	let mut k = View::open(&dir, job, None, &run::limit(0)).unwrap();
	let (out, code, how) = all(&mut k, &kill()).await;
	assert_eq!((out, code), (["a\nc\n".into(), "b\n".into()], Some(7)));
	assert!(how.is_ok());

	// A later daemon goes on behind what the first one took.
	let mut first = View::open(&dir, job, None, &run::limit(0)).unwrap();
	let new = first.next(&mut kill().subscribe()).await.unwrap_or_default();
	let after_a = new.iter().find(|(s, _)| matches!(s, Said::Output { .. })).unwrap().1;
	let mut k = View::open(&dir, job, None, &run::limit(0)).unwrap();
	k.skip_to(after_a).unwrap();
	assert_eq!(all(&mut k, &kill()).await.0, ["c\n".to_string(), "b\n".into()]);
	assert_eq!(left::<String>(&dir).as_deref(), Some("mine"));
}

// `setsid` is a command of Linux.
#[cfg(target_os = "linux")]
#[tokio::test]
async fn a_keeper_does_what_its_daemon_says() {
	let home = tempfile::tempdir().unwrap();
	let _d = daemon(home.path());
	// A cancel, which also ends what left the process group.
	let text = "setsid sleep 300 & echo $! > pid; wait";
	let (dir, job) = folder(home.path(), text, 60, 1, 60);
	let t = begin(&dir).await;
	let (kill, limit) = (kill(), run::limit(0));
	let mut k = View::open(&dir, job, None, &limit).unwrap();
	assert_eq!(limit.borrow().secs, 60);
	let pid = home.path().join("pid");
	let cancel = async {
		while fs::read_to_string(&pid).unwrap_or_default().trim().is_empty() {
			tokio::time::sleep(Duration::from_millis(5)).await;
		}
		set_kill(&kill, Kill::Cancel);
	};
	let ((_, _, how), ()) = tokio::join!(all(&mut k, &kill), cancel);
	assert!(matches!(how, Err(Stop::Kill(Kill::Cancel))), "{how:?}");
	t.await.unwrap().unwrap();
	let pid = fs::read_to_string(&pid).unwrap();
	assert!(!os::pid_alive(pid.trim().parse().unwrap()));

	// A new time limit, which the keeper holds without a daemon that reads.
	let (dir, job) = folder(home.path(), "sleep 300", 300, 1, 60);
	let t = begin(&dir).await;
	let limit = run::limit(0);
	let mut k = View::open(&dir, job, None, &limit).unwrap();
	limit.send_modify(|l| l.change(1));
	let (kill, mut out) = (super::tests::kill(), None);
	let _ = tokio::time::timeout(Duration::from_millis(50), async {
		out = Some(all(&mut k, &kill).await)
	})
	.await;
	assert!(out.is_none(), "it ended before its limit");
	t.await.unwrap().unwrap();
	let (_, _, how) = all(&mut k, &kill).await;
	assert!(matches!(how, Err(Stop::Kill(Kill::Timeout))), "{how:?}");
}

#[tokio::test]
async fn a_keeper_ends_its_command_when_nobody_wants_it() {
	let home = tempfile::tempdir().unwrap();
	// No daemon for the grace.
	let (dir, job) = folder(home.path(), "sleep 300", 300, 1, 1);
	begin(&dir).await.await.unwrap().unwrap();
	let (_, _, how) = all(&mut View::open(&dir, job, None, &run::limit(0)).unwrap(), &kill()).await;
	assert!(
		matches!(&how, Err(Stop::Lost(w)) if w.contains("no daemon ran")),
		"{how:?}"
	);

	// Its folder is gone.
	let _d = daemon(home.path());
	let (dir, _) = folder(home.path(), "sleep 300", 300, 1, 60);
	let t = begin(&dir).await;
	fs::remove_dir_all(&dir).unwrap();
	t.await.unwrap().unwrap();
}

#[tokio::test]
async fn a_keeper_that_dies_loses_its_job_and_one_without_orders_never_starts() {
	let home = tempfile::tempdir().unwrap();
	let _d = daemon(home.path());
	let (dir, job) = folder(home.path(), "echo a; sleep 300", 300, 1, 60);
	let t = begin(&dir).await;
	let mut k = View::open(&dir, job, None, &run::limit(0)).unwrap();
	let mut rx = kill().subscribe();
	assert!(k.next(&mut rx).await.is_ok());
	t.abort();
	let _ = t.await;
	let how = loop {
		if let Err(how) = k.next(&mut rx).await {
			break how;
		}
	};
	assert!(matches!(how, Err(Stop::Lost(_))), "{how:?}");
	let mark = format!("{}={}", os::RUN_MARK, crate::keep::mark_of(&dir));
	let left = fs::read_dir("/proc").into_iter().flatten().flatten().any(|p| {
		let env = fs::read(p.path().join("environ")).unwrap_or_default();
		env.split(|b| *b == 0).any(|v| v.starts_with(mark.as_bytes()))
	});
	assert!(!left, "its command runs on");

	let (dir, _) = folder(home.path(), "echo a", 300, 1, 60);
	assert!(left_of(&dir).is_none(), "it never began");
	assert!(begin(&dir).await.await.unwrap().is_err());
}

fn left_of(dir: &Path) -> Option<String> {
	left(dir)
}

#[tokio::test]
async fn output_past_the_cap_is_dropped_and_said_once() {
	let home = tempfile::tempdir().unwrap();
	let _d = daemon(home.path());
	let text = "head -c 3000000 /dev/zero | tr '\\0' x; echo more; exit 3";
	let (dir, job) = folder(home.path(), text, 60, 1, 60);
	begin(&dir).await.await.unwrap().unwrap();
	let mut k = View::open(&dir, job, None, &run::limit(0)).unwrap();
	let (out, code, _) = all(&mut k, &kill()).await;
	assert_eq!(code, Some(3));
	assert!(out[0].len() <= 1 << 20 && out[0].len() > 1_000_000, "{}", out[0].len());
	assert_eq!(out[1].matches("jobs.detach_log_mb").count(), 1, "{}", out[1]);
}
