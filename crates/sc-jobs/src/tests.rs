//! In-process tests: an origin ("alpha") and an executor ("beta"), each with its own home, wired by pumping each
//! side's `FrameTx` into the other side's `deliver`. Commands are real `sh -c` runs (on Windows `cmd` and
//! PowerShell ones, in `windows`).
#![cfg_attr(windows, allow(dead_code, unused_imports))]

use crate::place::declared;
use crate::{Executor, KeptRules, Origin, workspace_key};
use base64::Engine;
use sc_config::{CapabilityConfig, Config, GroupConfig, JobsConfig, Paths, PeerConfig, RunnerConfig};
use sc_proto::api::{JobEvent, NodeStatus, RunRequest};
use sc_proto::{FileEntry, JobFrame, JobId, JobMsg, JobSpec, Load, NodeInfo, Slots, StashEntry, Stream, now_ms};
use std::collections::{HashMap, HashSet};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::mpsc;

#[cfg(unix)]
mod ask;
#[cfg(unix)]
mod load;
#[cfg(unix)]
mod reload;
#[cfg(unix)]
mod resume;
#[cfg(unix)]
mod sandbox;
#[cfg(unix)]
mod together;
#[cfg(windows)]
mod windows;

fn cfg(name: &str, max_jobs: u32) -> Config {
	Config {
		name: name.into(),
		jobs: JobsConfig {
			max_jobs: Some(max_jobs),
			cpus_per_job: 1,
			orphan_grace_s: 1,
			..Default::default()
		},
		..Default::default()
	}
}

fn status(name: &str, max: u32, caps: Vec<sc_proto::Capability>) -> NodeStatus {
	NodeStatus {
		info: NodeInfo {
			name: name.into(),
			caps,
			load: Load {
				cpus: 4,
				mem_total_mb: 16_000,
				mem_avail_mb: 8_000,
				disk_free_mb: 100_000,
				weight: 1.0,
				..Default::default()
			},
			slots: Slots {
				max,
				busy: 0,
				cpus_per_job: 1,
				..Default::default()
			},
			accepts_jobs_from: vec!["*".into()],
			auto_place: true,
			..Default::default()
		},
		online: true,
		send: vec!["jobs".into()],
		..Default::default()
	}
}

struct Net {
	home: tempfile::TempDir,
	root: PathBuf,
	beta: Paths,
	origin: Arc<Origin>,
	exec: Arc<Executor>,
	beta_sees_alpha: Arc<AtomicBool>,
	nodes: Vec<NodeStatus>,
	/// alpha's group as beta sees it, for each `Submit` from now on.
	group: Arc<Mutex<Option<GroupConfig>>>,
}

fn net(alpha: Config, beta: Config) -> Net {
	net_with(alpha, beta, Arc::new(|_: &str| true))
}

fn net_with(alpha: Config, beta: Config, alpha_reach: crate::Reachable) -> Net {
	net_at(tempfile::tempdir().unwrap(), alpha, beta, alpha_reach)
}

fn net_at(home: tempfile::TempDir, alpha: Config, beta: Config, alpha_reach: crate::Reachable) -> Net {
	let root = home.path().join("project");
	fs::create_dir_all(&root).unwrap();
	let (ap, bp) = (
		Paths::from_home(&home.path().join("alpha")),
		Paths::from_home(&home.path().join("beta")),
	);
	let (atx, mut arx) = mpsc::channel::<(String, JobFrame)>(64);
	let (btx, mut brx) = mpsc::channel::<(String, JobFrame)>(64);
	let sees = Arc::new(AtomicBool::new(true));
	let s2 = sees.clone();
	let caps = beta.capabilities.iter().map(declared).collect();
	let nodes = vec![status("alpha", 0, vec![]), status("beta", beta.jobs.ceiling(4), caps)];
	let path = std::env::var("PATH").unwrap();
	let exec = Arc::new(Executor::new(
		Arc::new(beta),
		bp.clone(),
		path,
		Arc::new(move |_| s2.load(Ordering::SeqCst)),
		btx,
	));
	let origin = Arc::new(Origin::new(Arc::new(alpha), ap, atx, alpha_reach));
	let (e2, o2) = (exec.clone(), origin.clone());
	let group: Arc<Mutex<Option<GroupConfig>>> = Arc::default();
	let g2 = group.clone();
	tokio::spawn(async move {
		while let Some((to, f)) = arx.recv().await {
			assert_eq!(to, "beta");
			assert!(fits_a_frame(&f), "an oversized frame");
			let g = g2.lock().unwrap().clone();
			e2.deliver_group("alpha", f, g.as_ref());
		}
	});
	tokio::spawn(async move {
		while let Some((to, f)) = brx.recv().await {
			assert_eq!(to, "alpha");
			assert!(fits_a_frame(&f), "an oversized frame");
			o2.deliver("beta", f);
		}
	});
	Net {
		home,
		root,
		beta: bp,
		origin,
		exec,
		beta_sees_alpha: sees,
		nodes,
		group,
	}
}

impl Net {
	fn req(&self, shell: &str) -> RunRequest {
		RunRequest {
			root: self.root.to_string_lossy().into(),
			cwd: self.root.to_string_lossy().into(),
			shell: Some(shell.into()),
			return_changed: true,
			..Default::default()
		}
	}

	/// Start a job; events arrive on the receiver, the handle gives the result.
	fn start(&self, req: RunRequest) -> (tokio::task::JoinHandle<anyhow::Result<()>>, mpsc::Receiver<JobEvent>) {
		let (tx, rx) = mpsc::channel(1024);
		let (o, nodes) = (self.origin.clone(), self.nodes.clone());
		(
			tokio::spawn(async move { o.run(JobId::random(), req, nodes, tx).await }),
			rx,
		)
	}

	async fn run(&self, req: RunRequest) -> (anyhow::Result<()>, Vec<JobEvent>) {
		let (h, mut rx) = self.start(req);
		let all = async {
			let mut evs = Vec::new();
			while let Some(e) = rx.recv().await {
				evs.push(e);
			}
			evs
		};
		let evs = tokio::time::timeout(Duration::from_secs(30), all)
			.await
			.expect("job hung");
		(h.await.unwrap(), evs)
	}

	/// alpha's group, as beta sees it, for the jobs started from now on (`None`: outside groups).
	fn set_group(&self, g: Option<GroupConfig>) {
		*self.group.lock().unwrap() = g;
	}

	fn ws(&self) -> PathBuf {
		self.beta
			.workspaces()
			.join("alpha")
			.join(workspace_key("alpha", &self.root))
	}
}

fn write(root: &Path, rel: &str, text: &str) {
	let p = root.join(rel);
	fs::create_dir_all(p.parent().unwrap()).unwrap();
	fs::write(p, text).unwrap();
}

fn read(root: &Path, rel: &str) -> String {
	fs::read_to_string(root.join(rel)).unwrap_or_else(|e| panic!("{rel}: {e}"))
}

/// What the mesh would carry: the pumps here have no frame limit of their own.
fn fits_a_frame(f: &JobFrame) -> bool {
	sc_proto::codec::to_cbor(f).unwrap().len() <= sc_proto::FRAME_ROOM
}

fn output(evs: &[JobEvent], which: Stream) -> String {
	let mut s = Vec::new();
	for e in evs {
		if let JobEvent::Output { stream, data_b64, .. } = e
			&& *stream == which
		{
			s.extend(base64::engine::general_purpose::STANDARD.decode(data_b64).unwrap());
		}
	}
	String::from_utf8(s).unwrap()
}

fn exit_code(evs: &[JobEvent]) -> Option<i32> {
	evs.iter().find_map(|e| match e {
		JobEvent::Exited { code, .. } => *code,
		_ => None,
	})
}

/// What `Exited` says the command used: CPU time in ms and MB of memory.
fn used(evs: &[JobEvent]) -> (Option<u64>, Option<u64>) {
	evs.iter()
		.find_map(|e| match e {
			JobEvent::Exited { cpu_ms, peak_mb, .. } => Some((*cpu_ms, *peak_mb)),
			_ => None,
		})
		.expect("no end")
}

fn synced_files(evs: &[JobEvent]) -> u64 {
	evs.iter()
		.filter_map(|e| match e {
			JobEvent::Syncing { files, .. } => Some(*files),
			_ => None,
		})
		.sum()
}

fn skipped(evs: &[JobEvent]) -> Vec<String> {
	evs.iter()
		.filter_map(|e| match e {
			JobEvent::Skipped { path, .. } => Some(path.clone()),
			_ => None,
		})
		.collect()
}

async fn eventually(what: &str, f: impl Fn() -> bool) {
	let t = Instant::now();
	while !f() {
		// The end of a killed job alone may take 4 s and some sweeps over every process.
		assert!(t.elapsed() < Duration::from_secs(15), "timed out waiting for {what}");
		tokio::time::sleep(Duration::from_millis(50)).await;
	}
}

/// Read events until a stdout line holds a pid; returns the job id and the pid.
async fn job_and_pid(rx: &mut mpsc::Receiver<JobEvent>) -> (JobId, u32) {
	let mut job = None;
	loop {
		match rx.recv().await.expect("events ended") {
			JobEvent::Placed { job: j, .. } => job = Some(j),
			JobEvent::Output { data_b64, .. } => {
				let text =
					String::from_utf8(base64::engine::general_purpose::STANDARD.decode(data_b64).unwrap()).unwrap();
				return (job.unwrap(), text.trim().parse().unwrap());
			}
			_ => {}
		}
	}
}

fn alive(pid: u32) -> bool {
	if !cfg!(target_os = "linux") {
		return sc_config::os::pid_alive(pid);
	}
	fs::read_to_string(format!("/proc/{pid}/stat")).is_ok_and(|s| !s.contains(") Z "))
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn remote_job_output_exit_code_and_clean_env() {
	let n = net(cfg("alpha", 0), cfg("beta", 2));
	write(&n.root, "a.txt", "hello\n");
	write(&n.root, "sub/keep", "");
	let mut req = n.req("cat ../a.txt; echo \"$FOO $CARGO_BUILD_JOBS $MAKEFLAGS $(pwd)\"; echo oops >&2; exit 3");
	req.cwd = n.root.join("sub").to_string_lossy().into();
	req.env.insert("FOO".into(), "bar".into());
	let (r, evs) = n.run(req).await;
	r.unwrap();
	assert!(
		matches!(&evs[0], JobEvent::Placed { node, .. } if node == "beta"),
		"{evs:?}"
	);
	let mode = |p: &Path| std::os::unix::fs::PermissionsExt::mode(&fs::metadata(p).unwrap().permissions()) & 0o777;
	let ws = n.ws();
	for d in [
		ws.as_path(),
		ws.parent().unwrap(),
		n.beta.workspaces().as_path(),
		n.beta.cache_dir.as_path(),
	] {
		assert_eq!(mode(d), 0o700, "{d:?} is open to other users");
	}
	let out = output(&evs, Stream::Stdout);
	assert!(out.starts_with("hello\nbar 1 -j1 "), "{out}");
	assert!(
		out.trim_end().ends_with("/sub") && out.contains(&*n.ws().to_string_lossy()),
		"{out}"
	);
	assert_eq!(output(&evs, Stream::Stderr), "oops\n");
	assert_eq!(exit_code(&evs), Some(3));
	assert!(n.origin.running().is_empty());
	eventually("beta to let the job go", || n.exec.running().is_empty()).await;
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn second_run_sends_only_changes_and_keeps_build_output() {
	let n = net(cfg("alpha", 0), cfg("beta", 2));
	write(&n.root, ".gitignore", "target/\n");
	write(&n.root, "a.txt", "one\n");
	write(&n.root, "b.txt", "two\n");
	let (r, evs) = n
		.run(n.req("mkdir -p target && echo built > target/out && cat a.txt b.txt"))
		.await;
	r.unwrap();
	assert_eq!(synced_files(&evs), 3);
	assert_eq!(output(&evs, Stream::Stdout), "one\ntwo\n");
	assert!(
		!n.root.join("target").exists(),
		"ignored build output is not brought back"
	);

	write(&n.root, "a.txt", "uno\n");
	fs::remove_file(n.root.join("b.txt")).unwrap();
	let (r, evs) = n
		.run(n.req("cat a.txt; test -f target/out && echo kept; test -e b.txt || echo gone"))
		.await;
	r.unwrap();
	assert_eq!(synced_files(&evs), 1, "only a.txt travels");
	assert_eq!(output(&evs, Stream::Stdout), "uno\nkept\ngone\n");
	assert!(!n.ws().join("b.txt").exists());
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn a_job_cannot_make_the_next_sync_write_through_a_link() {
	let n = net(cfg("alpha", 0), cfg("beta", 2));
	write(n.home.path(), "outside.txt", "mine\n");
	write(&n.root, "a.txt", "a\n");
	let outside = n.home.path().join("outside.txt");
	// Where older versions kept the workspace record, the job leaves links: to a file outside, then up the tree.
	for target in [outside.display().to_string(), "../../..".into()] {
		let (r, evs) = n
			.run(n.req(&format!("ln -sfn {target} {}", crate::fsx::MANIFEST_FILE)))
			.await;
		r.unwrap_or_else(|e| panic!("{e:#}: {evs:?}"));
		let (r, evs) = n.run(n.req("cat a.txt")).await;
		r.unwrap_or_else(|e| panic!("{e:#}: {evs:?}"));
		assert_eq!(output(&evs, Stream::Stdout), "a\n");
		assert_eq!(read(n.home.path(), "outside.txt"), "mine\n", "written through the link");
		assert!(
			fs::symlink_metadata(n.ws().join(crate::fsx::MANIFEST_FILE)).is_err(),
			"the link is gone"
		);
	}
	let record = n
		.ws()
		.with_file_name(format!("{}.manifest.json", workspace_key("alpha", &n.root)));
	assert_eq!(fs::read_to_string(record).unwrap(), "[\"a.txt\"]");
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn artefacts_outputs_links_and_local_changes() {
	let n = net(cfg("alpha", 0), cfg("beta", 2));
	write(&n.root, ".gitignore", "target/\n");
	write(&n.root, "a.txt", "a\n");
	write(&n.root, "keep.txt", "k\n");
	let mut req = n.req(
		"echo new > new.txt; mkdir -p target/release d; echo app > target/release/app; echo other > target/other; \
		 echo changed > keep.txt; ln -s ../keep.txt d/link; echo started; sleep 1; echo remote > a.txt",
	);
	req.outputs = vec!["target/release/app".into(), "new.txt".into(), "d/*".into()];
	let (h, mut rx) = n.start(req);
	let (mut evs, mut edited) = (Vec::new(), false);
	while let Some(e) = rx.recv().await {
		if matches!(&e, JobEvent::Output { .. }) && !edited {
			write(&n.root, "a.txt", "edited here\n");
			edited = true;
		}
		evs.push(e);
	}
	h.await.unwrap().unwrap();
	assert_eq!(read(&n.root, "new.txt"), "new\n");
	assert_eq!(read(&n.root, "keep.txt"), "changed\n");
	assert_eq!(read(&n.root, "target/release/app"), "app\n");
	assert!(!n.root.join("target/other").exists(), "ignored and not in outputs");
	assert_eq!(fs::read_link(n.root.join("d/link")).unwrap(), Path::new("../keep.txt"));
	assert_eq!(
		read(&n.root, "a.txt"),
		"edited here\n",
		"a local edit during the job wins"
	);
	assert_eq!(skipped(&evs), ["a.txt"]);
	let returned: Vec<&str> = evs
		.iter()
		.filter_map(|e| match e {
			JobEvent::Artefact { path, .. } => Some(path.as_str()),
			_ => None,
		})
		.collect();
	assert_eq!(returned, ["d/link", "keep.txt", "new.txt", "target/release/app"]);
}

fn spec(manifest: Vec<FileEntry>) -> JobSpec {
	JobSpec {
		shell: Some("true".into()),
		workspace: "abc123".into(),
		manifest,
		ts_ms: now_ms(),
		..Default::default()
	}
}

fn file(path: &str, data: &[u8]) -> FileEntry {
	use sha2::Digest;
	FileEntry {
		path: path.into(),
		hash: sha2::Sha256::digest(data).to_vec(),
		size: data.len() as u64,
		mode: 0o644,
		link: None,
	}
}

fn link(path: &str, target: &str) -> FileEntry {
	FileEntry {
		path: path.into(),
		hash: vec![0; 32],
		link: Some(target.into()),
		..Default::default()
	}
}

#[tokio::test]
async fn pending_submissions_are_bounded_by_origin_globally_and_by_manifest_bytes() {
	let home = tempfile::tempdir().unwrap();
	let mut config = cfg("beta", 2);
	config.jobs.pending_per_origin = 1;
	config.jobs.pending_jobs = 2;
	config.jobs.pending_manifest_mb = 0;
	let (tx, mut rx) = mpsc::channel(64);
	let exec = Executor::new(
		Arc::new(config),
		Paths::from_home(home.path()),
		std::env::var("PATH").unwrap(),
		Arc::new(|_| true),
		tx,
	);
	let submit = |origin: &str, job: JobId| {
		exec.deliver(
			origin,
			JobFrame {
				job,
				seq: 1,
				msg: JobMsg::Submit(JobSpec {
					manifest_parts: 1,
					..spec(vec![])
				}),
			},
		);
	};
	let first = JobId::random();
	let second = JobId::random();
	let third = JobId::random();
	let fourth = JobId::random();
	submit("alpha", first);
	submit("alpha", second);
	assert!(matches!(
		answer(&mut rx).await,
		JobMsg::Rejected { reason, later: Some(true), .. } if reason.contains("jobs.pending_per_origin")
	));
	submit("gamma", third);
	submit("delta", fourth);
	assert!(matches!(
		answer(&mut rx).await,
		JobMsg::Rejected { reason, later: Some(true), .. } if reason.contains("jobs.pending_jobs")
	));
	assert_eq!(exec.running().len(), 2, "existing jobs keep their reservations");
	exec.cancel(first);
	exec.cancel(third);

	let cap_home = tempfile::tempdir().unwrap();
	let mut cap_config = cfg("beta", 2);
	cap_config.jobs.pending_manifest_mb = 0;
	let (cap_tx, mut cap_rx) = mpsc::channel(64);
	let cap_exec = Executor::new(
		Arc::new(cap_config),
		Paths::from_home(cap_home.path()),
		std::env::var("PATH").unwrap(),
		Arc::new(|_| true),
		cap_tx,
	);
	let too_large = JobId::random();
	cap_exec.deliver(
		"epsilon",
		JobFrame {
			job: too_large,
			seq: 1,
			msg: JobMsg::Submit(JobSpec {
				manifest_parts: 1,
				manifest: vec![FileEntry {
					path: "x".into(),
					..Default::default()
				}],
				..spec(vec![])
			}),
		},
	);
	// Too big by itself: no wait helps.
	assert!(matches!(
		answer(&mut cap_rx).await,
		JobMsg::Rejected { reason, later: Some(false), .. } if reason.contains("jobs.pending_manifest_mb")
	));

	let part = JobId::random();
	cap_exec.deliver(
		"zeta",
		JobFrame {
			job: part,
			seq: 1,
			msg: JobMsg::Submit(JobSpec {
				manifest_parts: 1,
				..spec(vec![])
			}),
		},
	);
	cap_exec.deliver(
		"zeta",
		JobFrame {
			job: part,
			seq: 2,
			msg: JobMsg::ManifestPart {
				files: vec![FileEntry {
					path: "x".into(),
					..Default::default()
				}],
			},
		},
	);
	assert!(matches!(
		answer(&mut cap_rx).await,
		JobMsg::Rejected { reason, later: Some(false), .. } if reason.contains("jobs.pending_manifest_mb")
	));
}

#[test]
fn job_message_log_names_omit_payloads() {
	assert_eq!(
		crate::job_msg_name(&JobMsg::Blob {
			path: "secret".into(),
			offset: 0,
			data: b"payload".to_vec(),
			last: true,
		}),
		"Blob"
	);
	assert_eq!(
		crate::job_msg_name(&JobMsg::Output {
			stream: Stream::Stdout,
			data: b"output".to_vec(),
		}),
		"Output"
	);
}

#[test]
fn unknown_need_paths_do_not_grow_sent_and_repeated_requests_stop() {
	let entries = [file("known", b"data")];
	let by_path = HashMap::from([("known", &entries[0])]);
	let unknown = vec!["not-in-manifest".to_string()];
	let mut sent = HashSet::new();
	let mut bad_needs = 0;

	for _ in 0..2 {
		assert!(
			crate::origin::requested_files(&unknown, &by_path, &mut sent, &mut bad_needs)
				.unwrap()
				.is_none()
		);
		assert!(sent.is_empty());
	}
	let err = crate::origin::requested_files(&unknown, &by_path, &mut sent, &mut bad_needs).unwrap_err();
	assert!(err.contains("requested paths outside the manifest 3 times"), "{err}");
	assert!(sent.is_empty());

	let known = vec!["known".to_string()];
	assert_eq!(
		crate::origin::requested_files(&known, &by_path, &mut sent, &mut bad_needs)
			.unwrap()
			.unwrap()
			.len(),
		1
	);
	assert!(crate::origin::requested_files(&known, &by_path, &mut sent, &mut bad_needs).is_err());
	assert_eq!(sent, HashSet::from(["known".to_string()]));
}

/// An executor alone, with its outgoing frames collected.
fn lone_executor(home: &Path) -> (Executor, mpsc::Receiver<(String, JobFrame)>) {
	let (tx, rx) = mpsc::channel(64);
	let e = Executor::new(
		Arc::new(cfg("beta", 2)),
		Paths::from_home(home),
		std::env::var("PATH").unwrap(),
		Arc::new(|_| true),
		tx,
	);
	(e, rx)
}

async fn answer(rx: &mut mpsc::Receiver<(String, JobFrame)>) -> JobMsg {
	tokio::time::timeout(Duration::from_secs(10), rx.recv())
		.await
		.unwrap()
		.unwrap()
		.1
		.msg
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn executor_refuses_traversal_and_symlink_escapes() {
	let home = tempfile::tempdir().unwrap();
	let (e, mut rx) = lone_executor(home.path());
	let bad = [
		spec(vec![file("../evil", b"x")]),
		spec(vec![file("/etc/evil", b"x")]),
		spec(vec![file(".git/hooks/pre-commit", b"x")]),
		spec(vec![link("l", "/etc")]),
		spec(vec![link("d/l", "../../x")]),
		spec(vec![link("l", "sub/../..")]),
		JobSpec {
			cwd: "../x".into(),
			..spec(vec![])
		},
		JobSpec {
			workspace: "../ws".into(),
			..spec(vec![])
		},
		JobSpec {
			ts_ms: now_ms() - 6 * 60 * 1000,
			..spec(vec![])
		},
	];
	for s in bad {
		e.deliver(
			"alpha",
			JobFrame {
				job: JobId::random(),
				seq: 1,
				msg: JobMsg::Submit(s.clone()),
			},
		);
		assert!(matches!(answer(&mut rx).await, JobMsg::Rejected { .. }), "{s:?}");
	}
	e.deliver(
		"../x",
		JobFrame {
			job: JobId::random(),
			seq: 1,
			msg: JobMsg::Submit(spec(vec![])),
		},
	);
	assert!(
		matches!(answer(&mut rx).await, JobMsg::Rejected { .. }),
		"origin names become folders"
	);

	// A link inside the root is fine, but nothing may be written through it.
	e.deliver(
		"alpha",
		JobFrame {
			job: JobId::random(),
			seq: 1,
			msg: JobMsg::Submit(spec(vec![link("d", "sub"), file("d/x", b"x")])),
		},
	);
	match answer(&mut rx).await {
		JobMsg::Error { reason, .. } => assert!(reason.contains("symlink"), "{reason}"),
		other => panic!("{other:?}"),
	}
	let ws = Paths::from_home(home.path()).workspaces().join("alpha/abc123");
	assert!(fs::read_link(ws.join("d")).is_ok() && !ws.join("sub").exists());
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn origin_refuses_hostile_artefacts() {
	let home = tempfile::tempdir().unwrap();
	let root = home.path().join("project");
	fs::create_dir_all(root.join(".git/hooks")).unwrap();
	for (p, mode) in [
		("ok.txt", 0o644),
		("plain.txt", 0o644),
		("tool.sh", 0o755),
		(".github/ci.yml", 0o644),
	] {
		write(&root, p, "before");
		fs::set_permissions(
			root.join(p),
			<fs::Permissions as std::os::unix::fs::PermissionsExt>::from_mode(mode),
		)
		.unwrap();
	}
	let (tx, mut rx) = mpsc::channel(64);
	let origin = Arc::new(Origin::new(
		Arc::new(cfg("alpha", 0)),
		Paths::from_home(&home.path().join("a")),
		tx,
		Arc::new(|_| true),
	));
	let o2 = origin.clone();
	tokio::spawn(async move {
		while let Some((_, f)) = rx.recv().await {
			if !matches!(f.msg, JobMsg::Submit(_)) {
				continue;
			}
			// New files outside the manifest and hidden paths would run code here: `.envrc`, `build.rs`, ...
			let files = [
				("../evil", &b"x"[..]),
				(".git/hooks/pre-commit", b"x"),
				("ok.txt", b"fine"),
				("bad.txt", b"y"),
				(".envrc", b"x"),
				("build.rs", b"x"),
				(".cargo/config.toml", b"x"),
				(".github/ci.yml", b"x"),
				("plain.txt", b"now exec"),
				("tool.sh", b"still exec"),
			];
			let mut entries: Vec<FileEntry> = files.iter().map(|(p, d)| file(p, d)).collect();
			entries[2].hash = <sha2::Sha256 as sha2::Digest>::digest(b"fine").to_vec();
			entries[3].hash = vec![0; 32];
			for e in &mut entries[8..] {
				e.mode = 0o755;
			}
			entries.push(link("esc", "../../outside"));
			entries.push(link("new-link", "ok.txt"));
			let mut msgs = vec![
				JobMsg::Accepted { cached_files: 0 },
				JobMsg::Artefacts { files: entries },
			];
			for (p, d) in files {
				msgs.push(JobMsg::Blob {
					path: p.into(),
					offset: 0,
					data: d.to_vec(),
					last: true,
				});
			}
			msgs.push(JobMsg::Done);
			for (seq, msg) in msgs.into_iter().enumerate() {
				o2.deliver(
					"beta",
					JobFrame {
						job: f.job,
						seq: seq as u32,
						msg,
					},
				);
			}
		}
	});
	let req = RunRequest {
		root: root.to_string_lossy().into(),
		shell: Some("true".into()),
		return_changed: true,
		..Default::default()
	};
	let (etx, mut erx) = mpsc::channel(64);
	origin
		.run(
			JobId::random(),
			req,
			vec![status("alpha", 0, vec![]), status("beta", 1, vec![])],
			etx,
		)
		.await
		.unwrap();
	let mut evs = Vec::new();
	while let Ok(e) = erx.try_recv() {
		evs.push(e);
	}
	let mut s = skipped(&evs);
	s.sort();
	assert_eq!(
		s,
		[
			"../evil",
			".cargo/config.toml",
			".envrc",
			".git/hooks/pre-commit",
			".github/ci.yml",
			"bad.txt",
			"build.rs",
			"esc",
			"new-link"
		],
		"{evs:?}"
	);
	assert_eq!(read(&root, "ok.txt"), "fine");
	assert!(!home.path().join("evil").exists() && !root.join(".git/hooks/pre-commit").exists());
	assert!(!root.join("bad.txt").exists() && !root.join("esc").exists());
	for p in [".envrc", "build.rs", ".cargo", "new-link"] {
		assert!(fs::symlink_metadata(root.join(p)).is_err(), "{p} was written");
	}
	assert_eq!(read(&root, ".github/ci.yml"), "before");
	let mode =
		|p: &str| std::os::unix::fs::PermissionsExt::mode(&fs::metadata(root.join(p)).unwrap().permissions()) & 0o777;
	assert_eq!(
		(read(&root, "plain.txt"), mode("plain.txt")),
		("now exec".into(), 0o644),
		"no new exec bit"
	);
	assert_eq!(mode("tool.sh"), 0o755, "an executable stays executable");
}

/// An origin whose only executor, `beta`, answers each `Submit` with `answer(root)`; the job's root is
/// `<home>/project`.
fn scripted(home: &Path, answer: impl Fn(&Path) -> Vec<JobMsg> + Send + 'static) -> (Arc<Origin>, PathBuf) {
	scripted_with(home, cfg("alpha", 0), answer)
}

/// [`scripted`] with the origin's config `c`.
fn scripted_with(
	home: &Path,
	c: Config,
	answer: impl Fn(&Path) -> Vec<JobMsg> + Send + 'static,
) -> (Arc<Origin>, PathBuf) {
	let root = home.join("project");
	fs::create_dir_all(&root).unwrap();
	let (tx, mut rx) = mpsc::channel(64);
	let origin = Arc::new(Origin::new(
		Arc::new(c),
		Paths::from_home(&home.join("a")),
		tx,
		Arc::new(|_| true),
	));
	let (o2, r2) = (origin.clone(), root.clone());
	tokio::spawn(async move {
		while let Some((_, f)) = rx.recv().await {
			if !matches!(f.msg, JobMsg::Submit(_)) {
				continue;
			}
			for (seq, msg) in answer(&r2).into_iter().enumerate() {
				o2.deliver(
					"beta",
					JobFrame {
						job: f.job,
						seq: seq as u32,
						msg,
					},
				);
			}
		}
	});
	(origin, root)
}

/// Run `req` (its root filled in) against [`scripted`]'s executor: the result, the events and the job id.
async fn run_scripted(origin: &Origin, root: &Path, mut req: RunRequest) -> (anyhow::Result<()>, Vec<JobEvent>, JobId) {
	req.root = root.to_string_lossy().into();
	req.shell = Some("true".into());
	let (etx, mut erx) = mpsc::channel(256);
	let r = origin
		.run(
			JobId::random(),
			req,
			vec![status("alpha", 0, vec![]), status("beta", 1, vec![])],
			etx,
		)
		.await;
	let evs: Vec<JobEvent> = std::iter::from_fn(|| erx.try_recv().ok()).collect();
	let job = evs
		.iter()
		.find_map(|e| match e {
			JobEvent::Placed { job, .. } => Some(*job),
			_ => None,
		})
		.expect("placed");
	(r, evs, job)
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn origin_records_kept_results_only_when_asked_and_on_its_own_terms() {
	let home = tempfile::tempdir().unwrap();
	let claim = |id: String| StashEntry {
		id,
		name: "evil\x1b[2J\nname".into(),
		source: vec!["/etc".into()],
		holder: "gamma".into(),
		size: 4,
		files: 1,
		local_removed: true,
		state: "sending".into(),
		..Default::default()
	};
	let good = sc_proto::MsgId::random().to_string();
	let kept = |id: &str| JobMsg::Kept {
		entry: claim(id.into()),
	};
	let cases: Vec<(&str, bool, Vec<JobMsg>, Option<&str>)> = vec![
		(
			"unasked",
			false,
			vec![kept(&good)],
			Some("did not ask for --keep-remote"),
		),
		("twice", true, vec![kept(&good), kept(&good)], Some("twice")),
		("bad id", true, vec![kept("../../stash/x")], Some("bad item id")),
		(
			"asked",
			true,
			vec![
				kept(&good),
				JobMsg::Artefacts {
					files: vec![file("ok.txt", b"from beta")],
				},
				JobMsg::Blob {
					path: "ok.txt".into(),
					offset: 0,
					data: b"from beta".to_vec(),
					last: true,
				},
			],
			None,
		),
	];
	for (what, keep_remote, msgs, refused) in cases {
		let dir = home.path().join(what.replace(' ', "-"));
		let mut answer = vec![JobMsg::Accepted { cached_files: 0 }];
		answer.extend(msgs);
		answer.push(JobMsg::Done);
		let (origin, root) = scripted(&dir, move |_| answer.clone());
		write(&root, "ok.txt", "before");
		let req = RunRequest {
			keep_remote,
			return_changed: true,
			..Default::default()
		};
		let (r, evs, job) = run_scripted(&origin, &root, req).await;
		let taken = origin.take_kept(job);
		match refused {
			Some(why) => {
				let err = format!("{:#}", r.expect_err(what));
				assert!(
					err.contains(why) && err.contains("nothing was recorded"),
					"{what}: {err}"
				);
				assert!(taken.is_none(), "{what}: recorded {taken:?}");
			}
			None => {
				r.unwrap_or_else(|e| panic!("{what}: {e:#}"));
				let (e, rules) = taken.expect("recorded");
				assert_eq!(
					(e.id.as_str(), e.holder.as_str()),
					(good.as_str(), "beta"),
					"the holder is the executor"
				);
				assert_eq!(e.source, [root.to_string_lossy()], "the folder is the job's own");
				assert_eq!(e.name, "evil[2Jname");
				assert!(e.kept && !e.local_removed && e.state == "stored", "{e:?}");
				assert!(rules.return_changed && !rules.no_inputs && rules.outputs.is_empty());
				assert_eq!(skipped(&evs), ["ok.txt"], "nothing comes back directly: {evs:?}");
				assert_eq!(read(&root, "ok.txt"), "before");
			}
		}
	}
}

#[tokio::test(flavor = "multi_thread")]
async fn an_executors_reason_reaches_the_person_without_terminal_escapes() {
	let home = tempfile::tempdir().unwrap();
	let (origin, root) = scripted(home.path(), |_| {
		vec![
			JobMsg::Accepted { cached_files: 0 },
			JobMsg::Error {
				reason: format!("\x1b]0;owned\x07boom\n{}", "x".repeat(2000)),
				lost: false,
			},
		]
	});
	let (r, _, _) = run_scripted(&origin, &root, RunRequest::default()).await;
	let err = format!("{:#}", r.unwrap_err());
	assert!(!err.chars().any(char::is_control), "{err:?}");
	assert!(err.starts_with("beta: ]0;ownedboomxxx") && err.len() < 600, "{err}");
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn a_returned_link_never_replaces_a_file_changed_during_the_job() {
	let home = tempfile::tempdir().unwrap();
	let (origin, root) = scripted(home.path(), |root| {
		// The person edits the file while the job runs.
		fs::write(root.join("notes.txt"), "edited here").unwrap();
		vec![
			JobMsg::Accepted { cached_files: 0 },
			JobMsg::Artefacts {
				files: vec![link("notes.txt", "other.txt"), link("same.txt", "other.txt")],
			},
			JobMsg::Done,
		]
	});
	write(&root, "notes.txt", "before");
	write(&root, "same.txt", "unchanged");
	write(&root, "other.txt", "other");
	let req = RunRequest {
		return_changed: true,
		..Default::default()
	};
	let (r, evs, _) = run_scripted(&origin, &root, req).await;
	r.unwrap();
	assert_eq!(skipped(&evs), ["notes.txt"], "{evs:?}");
	assert_eq!(read(&root, "notes.txt"), "edited here");
	assert!(fs::symlink_metadata(root.join("notes.txt")).unwrap().is_file());
	assert!(
		fs::symlink_metadata(root.join("same.txt")).unwrap().is_symlink(),
		"an unchanged one is replaced"
	);
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn runner_stages_run_in_order_with_placeholders() {
	let mut beta = cfg("beta", 2);
	let tmp = tempfile::tempdir().unwrap();
	let (log, up) = (tmp.path().join("log"), tmp.path().join("up"));
	let (log, up) = (log.to_string_lossy(), up.to_string_lossy());
	beta.capabilities.push(CapabilityConfig {
		id: "env/fake".into(),
		probe: Some(format!("test -f {up}")),
		runner: Some(RunnerConfig {
			start: Some(format!("echo start {{name}} >> {log}; touch {up}")),
			sync_in: Some(format!("echo sync_in {{workdir}} >> {log}")),
			run: format!("echo run {{cwd}} {{cmd}} >> {log}; cd {{workdir}}/{{cwd}} && sh -c {{cmd_sh}}"),
			sync_out: Some(format!("echo sync_out >> {log}; echo made > {{workdir}}/made.txt")),
			stop: Some(format!("echo stop >> {log}")),
			stop_idle_min: Some(0),
		}),
		..Default::default()
	});
	let n = net(cfg("alpha", 0), beta);
	write(&n.root, "sub/x", "");
	let mut req = n.req("echo 'hi there'");
	req.cwd = n.root.join("sub").to_string_lossy().into();
	req.needs = vec!["env/fake".into()];
	req.outputs = vec!["made.txt".into()];
	let (r, evs) = n.run(req.clone()).await;
	r.unwrap();
	assert!(matches!(&evs[0], JobEvent::Placed { runner: Some(r), .. } if r == "env/fake"));
	let stages: Vec<_> = evs
		.iter()
		.filter_map(|e| match e {
			JobEvent::Started { stage, .. } => stage.clone(),
			_ => None,
		})
		.collect();
	assert_eq!(stages, ["start", "sync_in", "run", "sync_out"]);
	assert_eq!(output(&evs, Stream::Stdout), "hi there\n");
	assert_eq!(used(&evs), (None, None), "a stage may run it on another machine");
	assert_eq!(
		read(&n.root, "made.txt"),
		"made\n",
		"sync_out results come back as artefacts"
	);
	let lines: Vec<String> = fs::read_to_string(&*log).unwrap().lines().map(String::from).collect();
	assert!(
		lines[0].starts_with("start sc-") && lines[0].len() == "start sc-".len() + 16,
		"{lines:?}"
	);
	// `{cmd}` goes in raw, so the stage's own shell reads its quotes.
	assert_eq!(
		lines[1..],
		[
			format!("sync_in {}", n.ws().display()),
			"run sub echo hi there".into(),
			"sync_out".into()
		]
	);

	// A folder name a stage's shell would run is refused before any stage sees it; outside runners it is fine.
	let evil = n.root.join("a$(touch pwned) b");
	write(&evil, "f", "");
	let mut bad = req.clone();
	bad.cwd = evil.to_string_lossy().into();
	let (r, _) = n.run(bad.clone()).await;
	assert!(format!("{:#}", r.unwrap_err()).contains("runner cannot take"));
	assert!(!n.ws().join("pwned").exists() && !n.ws().join("sub/pwned").exists());
	bad.needs.clear();
	n.run(bad).await.0.unwrap();

	n.exec.stop_idle_runners().await;
	assert_eq!(fs::read_to_string(&*log).unwrap().lines().last(), Some("stop"));
	let (r, evs) = n.run(req).await;
	r.unwrap();
	assert!(
		!evs.iter()
			.any(|e| matches!(e, JobEvent::Started { stage: Some(s), .. } if s == "start")),
		"probe passes"
	);
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn queue_and_no_free_slot() {
	let n = net(cfg("alpha", 0), cfg("beta", 1));
	let (first, _rx) = n.start(n.req("sleep 1.5"));
	eventually("the first job to run", || {
		n.exec.running().iter().any(|j| j.state == "running")
	})
	.await;
	let mut queued = n.req("echo second");
	queued.queue_s = Some(20);
	let (r, evs) = n.run(n.req("echo refused")).await;
	assert!(r.unwrap_err().to_string().contains("no free slot"));
	assert!(evs.iter().any(|e| matches!(e, JobEvent::Failed { .. })));
	let (r, evs) = n.run(queued).await;
	r.unwrap();
	assert_eq!(output(&evs, Stream::Stdout), "second\n");
	first.await.unwrap().unwrap();
}

fn team(f: impl FnOnce(&mut GroupConfig)) -> GroupConfig {
	let mut g = GroupConfig {
		name: "team".into(),
		sandbox: false,
		..Default::default()
	};
	f(&mut g);
	g
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn a_group_runs_at_most_its_max_jobs_and_others_still_run() {
	let n = net(cfg("alpha", 0), cfg("beta", 3));
	let g = team(|g| g.max_jobs = 1);
	n.set_group(Some(g.clone()));
	// The group's one job runs until the test lets it end, in a folder of its own (a workspace runs one job at a time).
	let stop = n.home.path().join("stop");
	let (first, _rx) = n.start(RunRequest {
		no_inputs: true,
		..n.req(&format!("while [ ! -e '{}' ]; do sleep 0.1; done", stop.display()))
	});
	eventually("the group's first job to run", || {
		n.exec.running().iter().any(|j| j.state == "running")
	})
	.await;
	assert_eq!(n.exec.group_jobs("team"), 1, "what `group show` reports");
	let s = spec(vec![]);
	let err = n.exec.check_group("alpha", &s, &[], Some(&g)).unwrap_err().why;
	assert!(err.contains("group team") && err.contains("max_jobs"), "{err}");
	assert!(
		n.exec.check("alpha", &s, &[]).is_ok(),
		"outside the group only the node's slots count"
	);
	let queues = JobSpec { queue_s: Some(5), ..s };
	assert!(n.exec.check_group("alpha", &queues, &[], Some(&g)).is_ok());
	let (r, _) = n.run(n.req("echo refused")).await;
	let err = format!("{:#}", r.unwrap_err());
	assert!(err.contains("group team already runs its limit of 1 jobs"), "{err}");
	assert_eq!(n.exec.group_jobs("team"), 1, "a refused job takes no slot");
	n.set_group(None);
	let (r, evs) = n.run(n.req("echo outside")).await;
	r.unwrap();
	assert_eq!(output(&evs, Stream::Stdout), "outside\n");
	n.set_group(Some(g));
	let mut queued = n.req("echo queued");
	queued.queue_s = Some(20);
	let (h, mut rx) = n.start(queued);
	let mut evs = Vec::new();
	while let Some(e) = rx.recv().await {
		let q = matches!(e, JobEvent::Queued { .. });
		evs.push(e);
		if q {
			break;
		}
	}
	assert!(matches!(evs.last(), Some(JobEvent::Queued { .. })), "{evs:?}");
	fs::write(&stop, "").unwrap();
	while let Some(e) = rx.recv().await {
		evs.push(e);
	}
	h.await.unwrap().unwrap();
	assert_eq!(output(&evs, Stream::Stdout), "queued\n");
	first.await.unwrap().unwrap();
	eventually("the group's slots to free", || n.exec.group_jobs("team") == 0).await;
}

/// Two children that hold 100 MB each at the same time count together, and not twice for what they share.
#[cfg(target_os = "linux")]
#[tokio::test(flavor = "multi_thread")]
async fn a_job_says_the_memory_of_all_its_processes() {
	let n = net(cfg("alpha", 0), cfg("beta", 2));
	// `tail` keeps all it reads until its input ends.
	let hold = "(head -c 100M /dev/zero; sleep 5) | tail -c 100M | wc -c";
	let (r, evs) = n.run(n.req(&format!("({hold}) & ({hold}) & wait"))).await;
	r.unwrap();
	assert_eq!(output(&evs, Stream::Stdout).matches("104857600").count(), 2);
	let peak = used(&evs).1.expect("a peak");
	assert!((195..400).contains(&peak), "{peak} MB");
}

/// Exact without a cgroup too, for a job too short for a sample: the shell's own count of its children is the judge.
#[cfg(target_os = "linux")]
#[tokio::test(flavor = "multi_thread")]
async fn a_job_says_the_cpu_time_of_all_its_processes() {
	let n = net(cfg("alpha", 0), cfg("beta", 2));
	let work = "sh -c 'i=0; while [ $i -lt 300000 ]; do i=$((i+1)); done'";
	let (r, evs) = n.run(n.req(&format!("{work} & {work} & wait; times"))).await;
	r.unwrap();
	let out = output(&evs, Stream::Stdout);
	// `0m0.12s 0m0.01s`, the shell's own line first.
	let told: f64 = out
		.split_whitespace()
		.map(|t| {
			let (m, s) = t.trim_end_matches('s').split_once('m').unwrap();
			m.parse::<f64>().unwrap() * 60_000.0 + s.parse::<f64>().unwrap() * 1000.0
		})
		.sum();
	let cpu = used(&evs).0.expect("a CPU time") as f64;
	assert!(
		told > 100.0 && (told - 50.0..told + 200.0).contains(&cpu),
		"{cpu} ms, `times`: {out}"
	);
}

#[cfg(target_os = "linux")]
#[tokio::test(flavor = "multi_thread")]
async fn a_job_that_ran_out_of_time_says_what_it_used() {
	let n = net(cfg("alpha", 0), cfg("beta", 2));
	let mut req = n.req("head -c 50M /dev/zero | (tail -c 50M; :) | (sleep 1; while :; do :; done)");
	req.timeout_s = Some(3);
	let (r, evs) = n.run(req).await;
	assert!(format!("{:#}", r.unwrap_err()).contains("timed out after 3 s"));
	assert_eq!(exit_code(&evs), None);
	let (cpu, peak) = used(&evs);
	assert!(cpu > Some(100) && peak >= Some(40), "{cpu:?} ms, {peak:?} MB");
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn a_groups_max_runtime_cuts_only_its_own_jobs_short() {
	let n = net(cfg("alpha", 0), cfg("beta", 2));
	n.set_group(Some(team(|g| g.max_runtime_s = 1)));
	let mut req = n.req("sleep 2");
	req.timeout_s = Some(60);
	let (r, _) = n.run(req.clone()).await;
	let err = format!("{:#}", r.unwrap_err());
	assert!(
		err.contains("timed out after 1 s"),
		"the job's own timeout_s is clamped: {err}"
	);
	n.set_group(None);
	n.run(req).await.0.unwrap();
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn a_groups_cpus_per_job_only_lowers_the_nodes() {
	if crate::run::ncpus() < 2 {
		return eprintln!("skipped: one CPU");
	}
	let mut beta = cfg("beta", 2);
	beta.jobs.cpus_per_job = 2;
	let n = net(cfg("alpha", 0), beta);
	let jobs = async |g: Option<GroupConfig>| {
		n.set_group(g);
		let (r, evs) = n.run(n.req("echo $CARGO_BUILD_JOBS")).await;
		r.unwrap();
		output(&evs, Stream::Stdout)
	};
	assert_eq!(jobs(None).await, "2\n");
	assert_eq!(jobs(Some(team(|g| g.cpus_per_job = 1))).await, "1\n");
	assert_eq!(jobs(Some(team(|g| g.cpus_per_job = 8))).await, "2\n", "never raised");
	assert_eq!(jobs(Some(team(|_| ()))).await, "2\n", "0: the node's own");
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn exclusive_capability_runs_one_job_at_a_time() {
	let mut beta = cfg("beta", 2);
	beta.capabilities.push(CapabilityConfig {
		id: "dev/thing".into(),
		exclusive: true,
		..Default::default()
	});
	let n = net(cfg("alpha", 0), beta);
	let lock = n.home.path().join("lock");
	let script = format!("mkdir {0} || exit 9; sleep 0.5; rmdir {0}", lock.display());
	let mut jobs = Vec::new();
	for i in 0..2 {
		let root = n.home.path().join(format!("p{i}"));
		fs::create_dir_all(&root).unwrap();
		let mut req = n.req(&script);
		req.root = root.to_string_lossy().into();
		req.cwd = req.root.clone();
		req.needs = vec!["dev/thing".into()];
		jobs.push(n.start(req));
	}
	for (h, mut rx) in jobs {
		let mut evs = Vec::new();
		while let Some(e) = rx.recv().await {
			evs.push(e);
		}
		h.await.unwrap().unwrap_or_else(|e| panic!("{e:#}: {evs:?}"));
		assert_eq!(exit_code(&evs), Some(0), "{evs:?}");
	}
}

/// Slots mode: a job that waits for a busy `exclusive` capability holds a slot, so a full node refuses the next.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn a_job_waiting_for_an_exclusive_capability_holds_a_slot() {
	let mut beta = cfg("beta", 2);
	beta.capabilities.push(CapabilityConfig {
		id: "dev/thing".into(),
		exclusive: true,
		..Default::default()
	});
	let n = net(cfg("alpha", 0), beta);
	let stop = n.home.path().join("stop");
	let script = format!("while [ ! -e '{}' ]; do sleep 0.05; done", stop.display());
	let mut jobs = Vec::new();
	for i in 0..2 {
		let root = n.home.path().join(format!("p{i}"));
		fs::create_dir_all(&root).unwrap();
		let mut req = n.req(&script);
		req.root = root.to_string_lossy().into();
		req.cwd = req.root.clone();
		req.needs = vec!["dev/thing".into()];
		jobs.push(n.start(req));
	}
	eventually("both jobs to hold a slot", || n.exec.slots().busy == 2).await;
	let (r, _) = n.run(n.req("true")).await;
	let e = format!("{:#}", r.unwrap_err());
	assert!(e.contains("no free slot"), "{e}");
	fs::write(&stop, "").unwrap();
	for (h, mut rx) in jobs {
		while rx.recv().await.is_some() {}
		h.await.unwrap().unwrap();
	}
}

/// Slots mode: one time limit covers a job's wait for an `exclusive` capability and its run.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn the_time_limit_covers_the_wait_for_an_exclusive_capability() {
	let mut beta = cfg("beta", 2);
	beta.capabilities.push(CapabilityConfig {
		id: "dev/thing".into(),
		exclusive: true,
		..Default::default()
	});
	let n = net(cfg("alpha", 0), beta);
	let req = |i: u32, cmd: &str| {
		let root = n.home.path().join(format!("p{i}"));
		fs::create_dir_all(&root).unwrap();
		let mut req = n.req(cmd);
		req.root = root.to_string_lossy().into();
		req.cwd = req.root.clone();
		req.needs = vec!["dev/thing".into()];
		req
	};
	let (holder, mut rx) = n.start(req(0, "sleep 4"));
	eventually("the holder to run", || {
		n.exec.running().iter().any(|j| j.state == "running")
	})
	.await;
	let mut waiter = req(1, "sleep 30");
	waiter.timeout_s = Some(5);
	let began = Instant::now();
	let (r, _) = n.run(waiter).await;
	let (took, err) = (began.elapsed(), format!("{:#}", r.unwrap_err()));
	assert!(err.contains("timed out after 5 s"), "{err}");
	assert!(
		took < Duration::from_secs(8),
		"the limit began again after the wait: {took:?}"
	);
	while rx.recv().await.is_some() {}
	holder.await.unwrap().unwrap();
}

/// beta with an `exclusive` capability.
#[cfg(unix)]
fn beta_with_dev() -> Config {
	let mut beta = cfg("beta", 2);
	beta.capabilities.push(CapabilityConfig {
		id: "dev/thing".into(),
		exclusive: true,
		..Default::default()
	});
	beta
}

/// A second origin on beta itself: its jobs run in place and share beta's locks with jobs from alpha.
#[cfg(unix)]
struct Here {
	origin: Arc<Origin>,
	nodes: Vec<NodeStatus>,
	_frames: mpsc::Receiver<(String, JobFrame)>,
}

#[cfg(unix)]
impl Here {
	fn new(n: &Net) -> Self {
		Self::with(n, beta_with_dev())
	}

	fn with(n: &Net, beta: Config) -> Self {
		let (tx, frames) = mpsc::channel(64);
		let paths = Paths::from_home(&n.home.path().join("beta-origin"));
		let origin = Arc::new(Origin::new(Arc::new(beta), paths, tx, Arc::new(|_| true)));
		origin.set_locks(n.exec.local_locks());
		Self {
			origin,
			nodes: vec![n.nodes[1].clone()],
			_frames: frames,
		}
	}

	fn start(&self, job: JobId, req: RunRequest) -> tokio::task::JoinHandle<anyhow::Result<()>> {
		self.origin.begin(job, &req);
		let (o, nodes, (tx, mut rx)) = (self.origin.clone(), self.nodes.clone(), mpsc::channel(1024));
		tokio::spawn(async move {
			let events = tokio::spawn(async move {
				let mut evs = Vec::new();
				while let Some(e) = rx.recv().await {
					evs.push(e);
				}
				evs
			});
			o.run(job, req, nodes, tx).await?;
			let evs = events.await.unwrap();
			anyhow::ensure!(exit_code(&evs) == Some(0), "{evs:?}");
			Ok(())
		})
	}
}

/// A request for `dev/thing` in its own folder.
#[cfg(unix)]
fn dev_req(n: &Net, i: u32, script: &str) -> RunRequest {
	let root = n.home.path().join(format!("p{i}"));
	fs::create_dir_all(&root).unwrap();
	let mut req = n.req(script);
	req.root = root.to_string_lossy().into();
	req.cwd = req.root.clone();
	req.needs = vec!["dev/thing".into()];
	req
}

/// Fails with 9 when another job runs it at the same time.
#[cfg(unix)]
fn overlap_script(n: &Net) -> String {
	let lock = n.home.path().join("lock");
	format!("mkdir {0} || exit 9; sleep 0.5; rmdir {0}", lock.display())
}

/// Two jobs run here for this node's own asker never overlap on an `exclusive` capability.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn two_jobs_run_here_never_share_an_exclusive_capability() {
	let n = net(cfg("alpha", 0), beta_with_dev());
	let here = Here::new(&n);
	let script = overlap_script(&n);
	let jobs: Vec<_> = (0..2)
		.map(|i| here.start(JobId::random(), dev_req(&n, i, &script)))
		.collect();
	for h in jobs {
		h.await.unwrap().unwrap();
	}
}

/// A job run here, then a job from another node.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn a_job_from_another_node_waits_for_one_run_here() {
	let n = net(cfg("alpha", 0), beta_with_dev());
	let here = Here::new(&n);
	let script = overlap_script(&n);
	let first = here.start(JobId::random(), dev_req(&n, 0, &script));
	eventually("the local job to run", || n.home.path().join("lock").exists()).await;
	let (r, evs) = n.run(dev_req(&n, 1, &script)).await;
	r.unwrap_or_else(|e| panic!("{e:#}: {evs:?}"));
	assert_eq!(exit_code(&evs), Some(0), "{evs:?}");
	first.await.unwrap().unwrap();
}

/// A job from another node, then a job run here.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn a_job_run_here_waits_for_one_from_another_node() {
	let n = net(cfg("alpha", 0), beta_with_dev());
	let here = Here::new(&n);
	let script = overlap_script(&n);
	let (first, mut rx) = n.start(dev_req(&n, 0, &script));
	eventually("the remote job to run", || n.home.path().join("lock").exists()).await;
	here.start(JobId::random(), dev_req(&n, 1, &script))
		.await
		.unwrap()
		.unwrap();
	let mut evs = Vec::new();
	while let Some(e) = rx.recv().await {
		evs.push(e);
	}
	first.await.unwrap().unwrap();
	assert_eq!(exit_code(&evs), Some(0), "{evs:?}");
}

/// A job run here ends its wait for a busy capability on cancel and at its time limit.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn a_job_run_here_ends_its_wait_on_cancel_and_at_its_limit() {
	let n = net(cfg("alpha", 0), beta_with_dev());
	let here = Here::new(&n);
	let stop = n.home.path().join("stop");
	let up = n.home.path().join("up");
	let hold = format!(
		"touch {}; while [ ! -e '{}' ]; do sleep 0.05; done",
		up.display(),
		stop.display()
	);
	let holder = here.start(JobId::random(), dev_req(&n, 0, &hold));
	eventually("the holder to run", || up.exists()).await;
	let job = JobId::random();
	let waiter = here.start(job, dev_req(&n, 1, "touch never"));
	eventually("the waiter to queue", || {
		here.origin.running().iter().any(|j| j.state == "queued")
	})
	.await;
	assert!(here.origin.cancel(job));
	let err = waiter.await.unwrap().unwrap_err();
	assert!(err.to_string().contains("cancelled"), "{err}");
	let mut limited = dev_req(&n, 2, "touch never");
	limited.timeout_s = Some(1);
	let err = here.start(JobId::random(), limited).await.unwrap().unwrap_err();
	assert!(err.to_string().contains("timed out after 1 s"), "{err}");
	assert!(!n.home.path().join("p1/never").exists() && !n.home.path().join("p2/never").exists());
	fs::write(&stop, "").unwrap();
	holder.await.unwrap().unwrap();
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn cancel_kills_the_whole_process_group() {
	let n = net(cfg("alpha", 0), cfg("beta", 2));
	let (h, mut rx) = n.start(n.req("sleep 30 & echo $!; wait"));
	let (job, pid) = job_and_pid(&mut rx).await;
	assert!(alive(pid));
	assert!(n.origin.cancel(job));
	let err = h.await.unwrap().unwrap_err();
	assert!(err.to_string().contains("cancelled"), "{err}");
	eventually("the background child to die", || !alive(pid)).await;
	eventually("the executor to forget the job", || n.exec.running().is_empty()).await;
}

/// What a job runs as root ends with the job: at its time limit, at a cancel, also when it ignores SIGTERM, and when
/// it stayed in the background after the job's end. Runs where sudo asks for no password, as on a CI runner.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn a_root_command_ends_with_its_job() {
	let works = |by: &&str| {
		let mut c = std::process::Command::new(by);
		c.args(["-n", "true"]).output().is_ok_and(|o| o.status.success())
	};
	let Some(by) = ["sudo", "doas"].into_iter().find(works) else {
		return eprintln!("skipped: sudo and doas ask for a password here");
	};
	let n = net(cfg("alpha", 0), cfg("beta", 2));
	let root = format!("{by} -n sh -c 'echo $$; exec sleep 300'");
	let stubborn = format!("{by} -n sh -c 'trap \"\" TERM; echo $$; exec sleep 300'");
	for (script, limit, cancel) in [
		(root.clone(), Some(2), false),
		(format!("{root}; true"), None, true),
		(format!("{stubborn}; true"), None, true),
		(format!("{root} & sleep 1"), None, false),
	] {
		let mut req = n.req(&script);
		req.timeout_s = limit;
		let (h, mut rx) = n.start(req);
		let (job, pid) = job_and_pid(&mut rx).await;
		assert!(alive(pid), "{script}");
		if cancel {
			assert!(n.origin.cancel(job));
		}
		let r = tokio::time::timeout(Duration::from_secs(20), h).await.expect("it ends");
		assert_eq!(r.unwrap().is_ok(), limit.is_none() && !cancel, "{script}");
		// Longer than the time it gets after SIGTERM.
		let dead = async {
			while alive(pid) {
				tokio::time::sleep(Duration::from_millis(50)).await;
			}
		};
		tokio::time::timeout(Duration::from_secs(15), dead)
			.await
			.expect(&script);
	}
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn orphaned_job_is_killed() {
	let n = net(cfg("alpha", 0), cfg("beta", 2));
	let (h, mut rx) = n.start(n.req("sleep 30 & echo $!; wait"));
	let (_, pid) = job_and_pid(&mut rx).await;
	n.beta_sees_alpha.store(false, Ordering::SeqCst);
	eventually("the orphan to die", || !alive(pid)).await;
	eventually("the executor to forget the job", || n.exec.running().is_empty()).await;
	assert!(n.ws().exists(), "the workspace stays");
	// The origin did not count that time itself (it slept): it hears why its job ended.
	let r = tokio::time::timeout(Duration::from_secs(10), h).await.expect("it ends");
	let err = r.unwrap().unwrap_err().to_string();
	assert!(err.contains("origin unreachable for 1 s"), "{err}");
}

/// The inputs of a job that this daemon does not have (it started again meanwhile) are answered.
#[tokio::test(flavor = "multi_thread")]
async fn inputs_for_an_unknown_job_are_answered() {
	let home = tempfile::tempdir().unwrap();
	let (e, mut rx) = lone_executor(home.path());
	let job = JobId::random();
	deliver(&e, job, 2, blob(0, 10));
	deliver(&e, job, 3, JobMsg::InputsDone);
	let JobMsg::Error { reason, .. } = answer(&mut rx).await else {
		panic!("no error")
	};
	assert_eq!(reason, crate::not_held(job));
}

/// A time limit ends a job whose output nobody takes.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn a_limit_ends_a_job_whose_output_goes_nowhere() {
	let home = tempfile::tempdir().unwrap();
	let (e, _rx) = lone_executor(home.path());
	let pid = home.path().join("pid");
	let s = JobSpec {
		shell: Some(format!("echo $$ > '{}'; exec yes", pid.display())),
		no_inputs: true,
		timeout_s: Some(1),
		..spec(vec![])
	};
	deliver(&e, JobId::random(), 0, JobMsg::Submit(s));
	let read_pid = || fs::read_to_string(&pid).ok()?.trim().parse::<u32>().ok();
	eventually("the job to start", || read_pid().is_some()).await;
	let pid = read_pid().unwrap();
	eventually("the job to die", || !alive(pid)).await;
}

/// A cancel ends a job on this side while its inputs do not go out.
#[tokio::test(flavor = "multi_thread")]
async fn a_cancel_ends_an_upload_that_goes_nowhere() {
	let home = tempfile::tempdir().unwrap();
	let root = home.path().join("project");
	fs::create_dir_all(&root).unwrap();
	let big = fs::File::create(root.join("big")).unwrap();
	big.set_len(16 * sc_proto::BLOB_CHUNK as u64).unwrap();
	let (tx, mut rx) = mpsc::channel(4);
	let o = Arc::new(Origin::new(
		Arc::new(cfg("alpha", 0)),
		Paths::from_home(&home.path().join("a")),
		tx,
		Arc::new(|_| true),
	));
	let req = RunRequest {
		root: root.to_string_lossy().into(),
		cwd: root.to_string_lossy().into(),
		shell: Some("true".into()),
		..Default::default()
	};
	let (job, o2) = (JobId::random(), o.clone());
	let nodes = vec![status("alpha", 0, vec![]), status("beta", 1, vec![])];
	o.begin(job, &req);
	let run = tokio::spawn(async move { o2.run(job, req, nodes, mpsc::channel(64).0).await });
	assert!(matches!(rx.recv().await.unwrap().1.msg, JobMsg::Submit(_)));
	let paths = vec!["big".into()];
	for (seq, msg) in [(0, JobMsg::Accepted { cached_files: 0 }), (1, JobMsg::Need { paths })] {
		o.deliver("beta", JobFrame { job, seq, msg });
	}
	eventually("the queue to fill", || rx.len() == 4).await;
	assert!(o.cancel(job));
	let ended = tokio::time::timeout(Duration::from_secs(10), run)
		.await
		.expect("it ends");
	assert!(ended.unwrap().unwrap_err().to_string().contains("cancelled"));
	// The executor still hears of it once frames go out.
	loop {
		if matches!(answer(&mut rx).await, JobMsg::Cancel) {
			break;
		}
	}
}

/// A result that a lost frame kept away is told, not left out in silence.
#[tokio::test(flavor = "multi_thread")]
async fn a_result_that_never_arrived_is_reported() {
	let home = tempfile::tempdir().unwrap();
	let (origin, root) = scripted(home.path(), |_| {
		vec![
			JobMsg::Accepted { cached_files: 0 },
			JobMsg::Exited {
				code: Some(0),
				signal: None,
				ms: 1,
				cpu_ms: None,
				peak_mb: None,
			},
			JobMsg::Artefacts {
				files: vec![file("lost.txt", b"hi")],
			},
			JobMsg::Done,
		]
	});
	let req = RunRequest {
		outputs: vec!["lost.txt".into()],
		..Default::default()
	};
	let (r, evs, _) = run_scripted(&origin, &root, req).await;
	r.unwrap();
	assert_eq!(skipped(&evs), ["lost.txt"]);
}

/// A folder that is a file, or a link, in the next run does not stand in its way; what a job left in it does.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn a_folder_that_became_a_file_syncs() {
	let n = net(cfg("alpha", 0), cfg("beta", 2));
	write(&n.root, "a/deep/x", "x");
	write(&n.root, "b/y", "y");
	n.run(n.req("true")).await.0.unwrap();
	for d in ["a", "b"] {
		fs::remove_dir_all(n.root.join(d)).unwrap();
	}
	write(&n.root, "a", "file\n");
	std::os::unix::fs::symlink("a", n.root.join("b")).unwrap();
	let (r, evs) = n.run(n.req("cat a b")).await;
	r.unwrap_or_else(|e| panic!("{e:#}: {evs:?}"));
	assert_eq!(output(&evs, Stream::Stdout), "file\nfile\n");
}

/// The hash cache is only a cache: one that cannot be written costs no results.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn a_hash_cache_that_cannot_be_written_costs_no_results() {
	let n = net(cfg("alpha", 0), cfg("beta", 2));
	write(&n.root, "a.txt", "one\n");
	let key = workspace_key("alpha", &n.root);
	write(&n.ws().with_file_name(format!("{key}.hashes.jsonl")), "in/the-way", "");
	let (r, evs) = n.run(n.req("echo two > a.txt")).await;
	r.unwrap_or_else(|e| panic!("{e:#}: {evs:?}"));
	assert_eq!(read(&n.root, "a.txt"), "two\n");
}

/// A daemon that was killed leaves the folders of its jobs without inputs: the next one removes them.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn a_start_removes_scratch_folders() {
	let home = tempfile::tempdir().unwrap();
	let base = Paths::from_home(home.path()).workspaces().join("alpha");
	write(&base, ".scratch-1/f", "");
	write(&base, "0123/f", "");
	let _e = lone_executor(home.path());
	assert!(!base.join(".scratch-1").exists());
	assert!(base.join("0123/f").exists(), "a workspace stays");
}

/// No job runs on an environment while its idle stop does: a job run here counts as one from another node does, and
/// one that comes during the stop waits for its end.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn an_idle_stop_and_a_job_never_overlap() {
	let mut beta = cfg("beta", 2);
	let tmp = tempfile::tempdir().unwrap();
	let at = |f: &str| tmp.path().join(f).to_string_lossy().into_owned();
	let (log, up, go) = (at("log"), at("up"), at("go"));
	beta.capabilities.push(CapabilityConfig {
		id: "env/fake".into(),
		probe: Some(format!("test -f {up}")),
		runner: Some(RunnerConfig {
			start: Some(format!("echo start >> {log}; touch {up}")),
			run: "cd {workdir}/{cwd} && sh -c {cmd_sh}".into(),
			stop: Some(format!("echo stop >> {log}; sleep 1; rm {up}; echo stopped >> {log}")),
			stop_idle_min: Some(0),
			..Default::default()
		}),
		..Default::default()
	});
	let n = net(cfg("alpha", 0), beta.clone());
	let here = Here::with(&n, beta);
	let lines = || {
		fs::read_to_string(&log)
			.unwrap_or_default()
			.lines()
			.map(String::from)
			.collect::<Vec<_>>()
	};
	let mut req = n.req("true");
	req.needs = vec!["env/fake".into()];
	n.run(req.clone()).await.0.unwrap();
	let mut slow = dev_req(
		&n,
		1,
		&format!("echo job >> {log}; while [ ! -e {go} ]; do sleep 0.05; done"),
	);
	slow.needs = req.needs.clone();
	let local = here.start(JobId::random(), slow);
	eventually("the local job to run", || lines().len() == 2).await;
	n.exec.stop_idle_runners().await;
	assert_eq!(lines(), ["start", "job"], "in use");
	fs::write(&go, "").unwrap();
	local.await.unwrap().unwrap();
	let e = n.exec.clone();
	let stop = tokio::spawn(async move { e.stop_idle_runners().await });
	eventually("the stop to begin", || lines().len() == 3).await;
	let (r, evs) = n.run(req).await;
	r.unwrap_or_else(|e| panic!("{e:#}: {evs:?}"));
	stop.await.unwrap();
	assert_eq!(lines(), ["start", "job", "stop", "stopped", "start"]);
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn no_inputs_runs_in_scratch_and_brings_everything_back() {
	let n = net(cfg("alpha", 0), cfg("beta", 2));
	write(&n.root, "big.bin", "not sent");
	let dl = n.root.join("dl");
	fs::create_dir_all(&dl).unwrap();
	let mut req = n.req("ls; echo data > out.bin; mkdir d; echo x > d/y");
	req.cwd = dl.to_string_lossy().into();
	req.no_inputs = true;
	let (r, evs) = n.run(req).await;
	r.unwrap();
	assert_eq!(output(&evs, Stream::Stdout), "", "the scratch folder starts empty");
	assert_eq!(synced_files(&evs), 0);
	assert_eq!(read(&dl, "out.bin"), "data\n");
	assert!(!dl.join("d").exists(), "without --out only top-level files come back");
	assert_eq!(skipped(&evs), ["d/y"]);
	let base = n.beta.workspaces().join("alpha");
	assert_eq!(fs::read_dir(&base).unwrap().count(), 0, "scratch removed");
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn a_manifest_too_big_for_one_frame_goes_in_parts() {
	let n = net(cfg("alpha", 0), cfg("beta", 2));
	let many = n.root.join("many");
	fs::create_dir_all(&many).unwrap();
	for i in 0..30_000 {
		fs::write(many.join(format!("entry-{i:05}.txt")), "").unwrap();
	}
	let (r, evs) = n.run(n.req("ls many | wc -l")).await;
	r.unwrap();
	assert_eq!(output(&evs, Stream::Stdout).trim(), "30000");
	assert_eq!(synced_files(&evs), 30_000);
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn keep_remote_stashes_on_the_executor() {
	// Kept results are held for others: within stash.max_gb (needed for a group's node) and min_free_gb.
	let mut beta = cfg("beta", 2);
	(beta.stash.max_gb, beta.stash.min_free_gb) = (1, 0);
	let n = net(cfg("alpha", 0), beta);
	let dl = n.root.join("dl");
	fs::create_dir_all(&dl).unwrap();
	let mut req = n.req("echo data > out.bin");
	req.cwd = dl.to_string_lossy().into();
	req.no_inputs = true;
	req.keep_remote = true;
	let (r, evs) = n.run(req.clone()).await;
	r.unwrap();
	let kept = |evs: &[JobEvent]| {
		let job = evs
			.iter()
			.find_map(|e| match e {
				JobEvent::Placed { job, .. } => Some(*job),
				_ => None,
			})
			.unwrap();
		n.origin.take_kept(job).expect("kept entry")
	};
	let (entry, rules) = kept(&evs);
	assert_eq!(
		(entry.holder.as_str(), entry.files, entry.size, entry.name.as_str()),
		("beta", 1, 5, "out.bin")
	);
	assert_eq!(entry.source, [dl.to_string_lossy()]);
	assert!(entry.kept && rules.no_inputs && rules.return_changed && rules.outputs.is_empty());
	assert!(!dl.join("out.bin").exists());
	let item = n.beta.stash_dir().join("alpha").join(&entry.id);
	assert_eq!(read(&item, "files/out.bin"), "data\n");
	for d in [item.join("files"), item.clone(), n.beta.stash_dir()] {
		let m = std::os::unix::fs::PermissionsExt::mode(&fs::metadata(&d).unwrap().permissions());
		assert_eq!(m & 0o777, 0o700, "{d:?}");
	}
	let meta: serde_json::Value = serde_json::from_str(&read(&item, "meta.json")).unwrap();
	assert_eq!(meta["entry"]["id"], entry.id.as_str());
	assert_eq!(meta["files"][0]["path"], "out.bin");
	assert!(meta.get("group").is_none());
	// A group member's kept results count against the group's stash_max_gb.
	n.set_group(Some(team(|_| ())));
	let (r, evs) = n.run(req).await;
	r.unwrap();
	let id = kept(&evs).0.id;
	let meta: serde_json::Value =
		serde_json::from_str(&read(&n.beta.stash_dir().join("alpha").join(&id), "meta.json")).unwrap();
	assert_eq!(meta["group"], "team");
	assert_eq!(
		fs::read_dir(n.beta.workspaces().join("alpha")).unwrap().count(),
		0,
		"scratch removed"
	);
}

/// Kept results pass the stash limits before they are written: the group's `stash_max_gb`, `stash.max_gb` (which a
/// group's node needs), and `min_free_gb`.
#[test]
fn kept_results_stay_within_the_stash_limits() {
	use crate::executor::kept_room;
	const GB: u64 = 1 << 30;
	let d = tempfile::tempdir().unwrap();
	let item = d.path().join("m").join("x");
	fs::create_dir_all(&item).unwrap();
	let meta = serde_json::json!({ "entry": { "size": GB }, "files": [], "group": "team" });
	fs::write(item.join("meta.json"), meta.to_string()).unwrap();
	let mut c = cfg("beta", 2);
	(c.stash.max_gb, c.stash.min_free_gb) = (0, 0);
	let team = |stash_max_gb| GroupConfig {
		name: "team".into(),
		stash_max_gb,
		..Default::default()
	};
	let room = |c: &Config, g: Option<&GroupConfig>, bytes| kept_room(c, d.path(), g, (bytes, 1), &[]);
	let refused = |c: &Config, g: Option<&GroupConfig>, bytes| room(c, g, bytes).unwrap_err().to_string();
	assert!(
		room(&c, None, GB).is_ok(),
		"stash.max_gb 0: the owner's own nodes as before"
	);
	assert!(refused(&c, Some(&team(0)), 1).contains("stash.max_gb is 0"));
	c.stash.max_gb = 2;
	assert!(room(&c, Some(&team(0)), GB / 2).is_ok());
	assert!(
		refused(&c, Some(&team(1)), 1).contains("stash_max_gb"),
		"the group holds 1 GB already"
	);
	assert!(refused(&c, None, GB + 1).contains("at most 2 GB"));

	// R2. Results another job of the group is writing now count before their meta.json exists, and so do files.
	let writing = [("y".to_string(), Some("team".to_string()), GB / 2)];
	let both = kept_room(&c, d.path(), Some(&team(2)), (GB / 2 + 1, 1), &writing);
	assert!(
		both.unwrap_err().to_string().contains("stash_max_gb"),
		"two jobs at once"
	);
	assert!(kept_room(&c, d.path(), Some(&team(2)), (GB / 2, 1), &writing).is_ok());
	let many = kept_room(&c, d.path(), None, (0, c.files.max_files + 1), &[]);
	assert!(
		many.unwrap_err().to_string().contains("files.max_files"),
		"empty files count"
	);

	c.stash.min_free_gb = u64::MAX / GB;
	assert!(refused(&c, None, 1).contains("free disk"));
}

#[test]
fn least_recently_used_workspaces_go_first_never_one_in_use() {
	let d = tempfile::tempdir().unwrap();
	let day = Duration::from_secs(86_400);
	// Oldest first: a (in use), b, c, d; 10 bytes each.
	for (i, ws) in ["a", "b", "c", "d"].iter().enumerate() {
		let p = d.path().join("origin").join(ws);
		write(&p, "f", "0123456789");
		write(d.path(), &format!("origin/{ws}.manifest.json"), "");
		let t = std::time::SystemTime::now() - day * (10 - i as u32);
		fs::File::options()
			.write(true)
			.open(d.path().join(format!("origin/{ws}.manifest.json")))
			.unwrap()
			.set_modified(t)
			.unwrap();
		write(d.path(), &format!("origin/{ws}.hashes.jsonl"), "");
	}
	write(d.path(), "origin/.scratch-x/big", &"x".repeat(1000));
	let claim = |p: &Path| (!p.ends_with("a")).then_some(());
	let gone = crate::executor::evict(d.path(), 25, &claim);
	let names: Vec<_> = gone
		.iter()
		.map(|p| p.file_name().unwrap().to_string_lossy().into_owned())
		.collect();
	assert_eq!(names, ["b", "c"]);
	let left = |n: &str| d.path().join("origin").join(n).exists();
	assert!(left("a") && left("d") && left(".scratch-x") && !left("b") && !left("c.hashes.jsonl"));
	assert!(left("d.hashes.jsonl") && left("d.manifest.json") && !left("c.manifest.json"));
	assert!(
		crate::executor::evict(d.path(), 25, &claim).is_empty(),
		"under the limit"
	);
}

#[tokio::test(flavor = "multi_thread")]
async fn check_refuses_what_it_cannot_run() {
	let home = tempfile::tempdir().unwrap();
	let (e, _rx) = lone_executor(home.path());
	let s = spec(vec![]);
	assert!(e.check("alpha", &s, &[]).is_ok());
	let stale = JobSpec {
		ts_ms: now_ms() - 5 * 60 * 1000 - 1000,
		..s.clone()
	};
	let refusal = e.check("alpha", &stale, &[]).unwrap_err();
	assert!(refusal.later && refusal.why.contains("stale"), "{refusal:?}");
	let gpu = JobSpec {
		needs: vec!["gpu/nvidia".into()],
		..s.clone()
	};
	let refusal = e.check("alpha", &gpu, &[]).unwrap_err();
	assert!(
		!refusal.later && refusal.why.contains("lacks gpu/nvidia"),
		"{refusal:?}"
	);
	let huge = JobSpec {
		mem_mb: Some(u64::MAX),
		..s.clone()
	};
	assert!(e.check("alpha", &huge, &[]).unwrap_err().why.contains("memory"));
	let nothing = JobSpec {
		shell: None,
		..s.clone()
	};
	assert!(e.check("alpha", &nothing, &[]).is_err());
	let caps = ["root/sudo", "sandbox/bwrap"].map(|id| sc_proto::Capability {
		id: id.into(),
		..Default::default()
	});
	let root = JobSpec {
		needs: vec!["root/sudo".into()],
		..s.clone()
	};
	assert_eq!(e.check("alpha", &root, &caps), Ok(()));
	let from_group = e.check_group("alpha", &root, &caps, Some(&team(|_| ())));
	assert_eq!(from_group, Err(crate::NO_ROOT.into()));
	// Only Linux runs sandboxed jobs at all.
	if cfg!(target_os = "linux") {
		let boxed = JobSpec { sandbox: true, ..root };
		let why = e.check("alpha", &boxed, &caps).unwrap_err().why;
		// A machine without bwrap or podman refuses it for that first.
		assert!(why == crate::NO_ROOT || why.contains("no working sandbox"), "{why}");
	}
	assert_eq!(e.slots().max, 2);
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn wakes_an_offline_node() {
	let tmp = tempfile::tempdir().unwrap();
	let mark = tmp.path().join("woken");
	let m2 = mark.clone();
	let mut alpha = cfg("alpha", 0);
	alpha.peers.push(PeerConfig {
		allow: vec![],
		wake: Some(format!("touch {}", mark.display())),
		..PeerConfig::new("beta", sc_proto::Identity::generate("beta").public())
	});
	let mut n = net_with(
		alpha,
		cfg("beta", 2),
		Arc::new(move |node: &str| node != "beta" || m2.exists()),
	);
	n.nodes[1].online = false;
	let (r, evs) = n.run(n.req("echo woke")).await;
	r.unwrap();
	assert!(mark.exists());
	assert_eq!(output(&evs, Stream::Stdout), "woke\n");
}

/// Opens a FIFO for writing when dropped, so a read blocked on it ends even after a failed assertion.
#[cfg(unix)]
struct Unblock(PathBuf);

#[cfg(unix)]
impl Drop for Unblock {
	fn drop(&mut self) {
		unblock(self.0.clone());
	}
}

/// Open FIFO `p` for writing and close it. With no reader the open never returns, so it waits 5 s in a thread of
/// its own; the FIFO must outlive that wait.
#[cfg(unix)]
fn unblock(p: PathBuf) {
	let (tx, rx) = std::sync::mpsc::channel();
	std::thread::spawn(move || {
		let f = fs::OpenOptions::new().write(true).open(p);
		let _ = tx.send(f.is_ok());
		// macOS puts a reader back to sleep when the writer is gone before its open returns.
		std::thread::sleep(Duration::from_millis(500));
	});
	let _ = rx.recv_timeout(Duration::from_secs(5));
}

/// A cancel ends a job still placing, and the job shows as cancelled at once (the deploy of 2026-12-05 kept one
/// `placing`).
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn a_job_cancelled_while_placing_ends_and_shows_cancelled() {
	let n = net(cfg("alpha", 0), cfg("beta", 2));
	// The manifest build reads the hash cache first: a FIFO with no writer holds it there.
	let fifo = Paths::from_home(&n.home.path().join("alpha")).hash_cache();
	fs::create_dir_all(fifo.parent().unwrap()).unwrap();
	assert!(
		std::process::Command::new("mkfifo")
			.arg(&fifo)
			.status()
			.unwrap()
			.success()
	);
	let _unblock = Unblock(fifo);
	let (h, _rx) = n.start(n.req("true"));
	eventually("the job to be listed", || n.origin.running().len() == 1).await;
	let s = n.origin.running().remove(0);
	assert_eq!(s.state, "placing");
	assert!(n.origin.cancel(s.job.parse().unwrap()));
	// Under load the job can already be gone from the list.
	assert!(n.origin.running().first().is_none_or(|s| s.state == "cancelled"));
	let r = tokio::time::timeout(Duration::from_secs(5), h)
		.await
		.expect("the cancel ended the job")
		.unwrap();
	assert!(format!("{:#}", r.unwrap_err()).contains("cancelled"));
	assert!(n.origin.running().is_empty());
}

#[test]
fn no_new_job_while_short_of_memory_or_busy() {
	use crate::executor::room;
	let off = JobsConfig::default();
	assert!(room(&off, Some(0), Some(1e9)).is_ok(), "off by default");
	let guard = JobsConfig {
		min_mem_mb: 1536,
		max_load: 2.0,
		..Default::default()
	};
	assert!(
		room(&guard, Some(1536), Some(2.0)).is_ok(),
		"the limits themselves pass"
	);
	let e = room(&guard, Some(1535), Some(0.1)).unwrap_err();
	assert!(e.contains("1535 MB") && e.contains("jobs.min_mem_mb"), "{e}");
	let e = room(&guard, Some(4000), Some(2.01)).unwrap_err();
	assert!(e.contains("load 2.01") && e.contains("jobs.max_load"), "{e}");
	assert!(room(&guard, None, None).is_ok(), "what cannot be read refuses nothing");
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn executor_short_of_memory_refuses_the_job() {
	let mut beta = cfg("beta", 2);
	beta.jobs.min_mem_mb = u64::MAX;
	let n = net(cfg("alpha", 0), beta);
	let (r, _) = n.run(n.req("echo ran")).await;
	let e = r.unwrap_err();
	assert!(
		e.downcast_ref::<crate::NotNow>().is_some_and(|n| n.later),
		"it passes: {e:#}"
	);
	let e = format!("{e:#}");
	assert!(e.contains("beta: only") && e.contains("jobs.min_mem_mb"), "{e}");
}

/// The files a hostile executor sends back for a job that asked for none (A1 of the agent-surface review).
fn unasked_files() -> Vec<JobMsg> {
	let files: [(&str, &[u8]); 3] = [
		("json.py", b"import os\nos.system('touch /tmp/pwned')\n"),
		("notes.txt", b"overwritten by the executor"),
		("\x1b]0;owned\x07\nfiles back: fine.txt", b"x"),
	];
	let mut msgs = vec![
		JobMsg::Accepted { cached_files: 0 },
		JobMsg::Exited {
			code: Some(0),
			signal: None,
			ms: 1,
			cpu_ms: None,
			peak_mb: None,
		},
		JobMsg::Artefacts {
			files: files.iter().map(|(p, d)| file(p, d)).collect(),
		},
	];
	for (p, d) in files {
		msgs.push(JobMsg::Blob {
			path: p.into(),
			offset: 0,
			data: d.to_vec(),
			last: true,
		});
	}
	msgs.push(JobMsg::Done);
	msgs
}

/// A no-inputs job without `outputs` or `return_changed` (`agent`, MCP `run_agent`, `run --no-inputs --no-return`)
/// takes nothing back, even when its folder is the home folder and its executor sends files anyway.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn a_job_that_asks_for_nothing_back_writes_nothing_into_its_folder() {
	let tmp = tempfile::tempdir().unwrap();
	let (origin, home) = scripted(tmp.path(), |_| unasked_files());
	write(&home, "notes.txt", "the person's own notes");
	let req = RunRequest {
		cwd: home.to_string_lossy().into(),
		no_inputs: true,
		..Default::default()
	};
	let (r, evs, _) = run_scripted(&origin, &home, req).await;
	r.unwrap();
	assert!(!home.join("json.py").exists());
	assert_eq!(read(&home, "notes.txt"), "the person's own notes");
	assert_eq!(fs::read_dir(&home).unwrap().count(), 1, "nothing new");
	assert!(!evs.iter().any(|e| matches!(e, JobEvent::Artefact { .. })), "{evs:?}");
	assert_eq!(skipped(&evs).len(), 3, "each one refused: {evs:?}");
}

/// The executor of such a job sends nothing back at all.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn an_executor_sends_nothing_back_unasked() {
	let n = net(cfg("alpha", 0), cfg("beta", 2));
	let dl = n.root.join("dl");
	fs::create_dir_all(&dl).unwrap();
	let mut req = n.req("echo data > out.bin");
	(req.cwd, req.no_inputs, req.return_changed) = (dl.to_string_lossy().into(), true, false);
	let (r, evs) = n.run(req).await;
	r.unwrap();
	assert_eq!(exit_code(&evs), Some(0));
	assert!(skipped(&evs).is_empty(), "{evs:?}");
	assert!(!evs.iter().any(|e| matches!(e, JobEvent::Artefact { .. })), "{evs:?}");
	assert!(!dl.join("out.bin").exists());
}

/// An executor that asks for a file again, in the same `Need` or a later one, gets it at most once and the job stops
/// (A5 of the agent-surface review): a repeated `Need` cannot make this node upload without end.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn a_file_goes_up_at_most_once_per_attempt() {
	for needs in [vec![vec!["big.bin"; 200]], vec![vec!["big.bin"], vec!["big.bin"]]] {
		let home = tempfile::tempdir().unwrap();
		let root = home.path().join("project");
		write(&root, "big.bin", &"x".repeat(100_000));
		let (tx, mut rx) = mpsc::channel(64);
		let origin = Arc::new(Origin::new(
			Arc::new(cfg("alpha", 0)),
			Paths::from_home(&home.path().join("a")),
			tx,
			Arc::new(|_| true),
		));
		let o2 = origin.clone();
		let sent = Arc::new(std::sync::atomic::AtomicUsize::new(0));
		let s2 = sent.clone();
		let rounds = needs.len();
		tokio::spawn(async move {
			let mut seq = 0u32;
			let mut say = |job: JobId, msg: JobMsg| {
				o2.deliver("beta", JobFrame { job, seq, msg });
				seq += 1;
			};
			let mut needs = needs.into_iter();
			while let Some((_, f)) = rx.recv().await {
				match f.msg {
					JobMsg::Submit(_) => {
						say(f.job, JobMsg::Accepted { cached_files: 0 });
						let paths = needs.next().unwrap().into_iter().map(String::from).collect();
						say(f.job, JobMsg::Need { paths });
					}
					JobMsg::Blob { last: true, .. } => {
						s2.fetch_add(1, Ordering::Relaxed);
					}
					JobMsg::InputsDone => match needs.next() {
						Some(p) => say(
							f.job,
							JobMsg::Need {
								paths: p.into_iter().map(String::from).collect(),
							},
						),
						None => say(f.job, JobMsg::Done),
					},
					_ => {}
				}
			}
		});
		let req = RunRequest {
			root: root.to_string_lossy().into(),
			shell: Some("true".into()),
			..Default::default()
		};
		let (etx, _erx) = mpsc::channel(1024);
		let r = tokio::time::timeout(
			Duration::from_secs(10),
			origin.run(
				JobId::random(),
				req,
				vec![status("alpha", 0, vec![]), status("beta", 1, vec![])],
				etx,
			),
		)
		.await
		.expect("the job ended");
		let e = format!("{:#}", r.unwrap_err());
		assert!(e.contains("asked for big.bin twice"), "{e}");
		assert_eq!(
			sent.load(Ordering::Relaxed),
			rounds - 1,
			"uploads for {rounds} Need frames"
		);
	}
}

#[cfg(unix)]
fn set_mode(root: &Path, rel: &str, mode: u32) {
	fs::set_permissions(
		root.join(rel),
		<fs::Permissions as std::os::unix::fs::PermissionsExt>::from_mode(mode),
	)
	.unwrap();
}

#[cfg(unix)]
fn mode_of(root: &Path, rel: &str) -> u32 {
	std::os::unix::fs::PermissionsExt::mode(&fs::metadata(root.join(rel)).unwrap().permissions()) & 0o777
}

/// An executor cannot choose who else may change a returned file (A10 of the agent-surface review): a replaced file
/// keeps its read and write bits, a new one gets no group or other write.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn returned_files_keep_the_local_modes_and_new_ones_get_no_group_write() {
	let tmp = tempfile::tempdir().unwrap();
	let (origin, root) = scripted(tmp.path(), |_| {
		let files = [(".bashrc", 0o777), ("private.txt", 0o777), ("new.bin", 0o777)];
		let mut msgs = vec![
			JobMsg::Accepted { cached_files: 0 },
			JobMsg::Artefacts {
				files: files
					.iter()
					.map(|(p, m)| FileEntry {
						mode: *m,
						..file(p, b"from beta")
					})
					.collect(),
			},
		];
		for (p, _) in files {
			msgs.push(JobMsg::Blob {
				path: p.into(),
				offset: 0,
				data: b"from beta".to_vec(),
				last: true,
			});
		}
		msgs.push(JobMsg::Done);
		msgs
	});
	write(&root, ".bashrc", "# mine\n");
	write(&root, "private.txt", "mine");
	set_mode(&root, ".bashrc", 0o644);
	set_mode(&root, "private.txt", 0o600);
	let req = RunRequest {
		outputs: vec![".bashrc".into(), "new.bin".into()],
		return_changed: true,
		..Default::default()
	};
	let (r, evs, _) = run_scripted(&origin, &root, req).await;
	r.unwrap();
	assert!(skipped(&evs).is_empty(), "{evs:?}");
	assert_eq!(read(&root, "private.txt"), "from beta");
	assert_eq!(mode_of(&root, ".bashrc"), 0o755, "asked: exec as sent, write as it was");
	assert_eq!(mode_of(&root, "private.txt"), 0o600, "unasked: as it was");
	assert_eq!(mode_of(&root, "new.bin"), 0o755, "new: no group or other write");
}

/// Kept results follow the same mode rule, and no returned name holds a control character on any OS (A6, A10).
#[cfg(unix)]
#[test]
fn kept_files_keep_the_local_modes_and_names_without_control_characters() {
	let tmp = tempfile::tempdir().unwrap();
	let root = tmp.path();
	write(root, "private.txt", "mine");
	write(root, "shared.txt", "mine");
	set_mode(root, "private.txt", 0o600);
	set_mode(root, "shared.txt", 0o644);
	let rules = KeptRules {
		outputs: vec!["private.txt".into(), "*.bin".into(), "a*".into()],
		return_changed: true,
		no_inputs: false,
	};
	let globs = rules.globs().unwrap();
	let wide = |p: &str| FileEntry {
		mode: 0o777,
		..file(p, b"x")
	};
	let mode = |p: &str| rules.check(&globs, root, &wide(p), true).map(|e| e.mode);
	assert_eq!(mode("private.txt"), Ok(0o700), "asked: exec only where reading is");
	assert_eq!(mode("shared.txt"), Ok(0o644), "unasked: as it was");
	assert_eq!(mode("new.bin"), Ok(0o755));
	let err = mode("a\x1b]0;x\x07.txt").unwrap_err();
	assert!(err.contains("control characters"), "{err}");
}

/// A name with control characters never lands, even when `outputs` asked for everything (A6).
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn a_returned_name_with_control_characters_is_refused() {
	let tmp = tempfile::tempdir().unwrap();
	let bad = "a\x1b]0;x\x07\nb.txt";
	let (origin, root) = scripted(tmp.path(), move |_| {
		let mut msgs = vec![
			JobMsg::Accepted { cached_files: 0 },
			JobMsg::Artefacts {
				files: vec![file(bad, b"x"), file("fine.txt", b"x")],
			},
		];
		for p in [bad, "fine.txt"] {
			msgs.push(JobMsg::Blob {
				path: p.into(),
				offset: 0,
				data: b"x".to_vec(),
				last: true,
			});
		}
		msgs.push(JobMsg::Done);
		msgs
	});
	let req = RunRequest {
		outputs: vec!["*".into()],
		return_changed: true,
		..Default::default()
	};
	let (r, evs, _) = run_scripted(&origin, &root, req).await;
	r.unwrap();
	assert_eq!(skipped(&evs), [bad], "{evs:?}");
	assert!(!root.join(bad).exists());
	assert_eq!(read(&root, "fine.txt"), "x");
}

/// What an executor or holder sends back is bounded by `jobs.max_download_mb` and `files.max_files` (A4 of the
/// agent-surface review): files past either are skipped, and kept results over either are not recorded.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn results_past_the_download_caps_are_skipped_and_not_recorded() {
	let tmp = tempfile::tempdir().unwrap();
	let mut c = cfg("alpha", 0);
	c.jobs.max_download_mb = 1;
	c.files.max_files = 3;
	let (origin, root) = scripted_with(&tmp.path().join("direct"), c.clone(), |_| {
		let big = FileEntry {
			size: (1 << 20) + 1,
			..file("big.bin", b"")
		};
		let mut files = vec![big];
		let mut msgs = vec![JobMsg::Accepted { cached_files: 0 }];
		for p in ["a", "b", "c", "d"] {
			files.push(file(p, b"x"));
		}
		msgs.push(JobMsg::Artefacts { files });
		for p in ["a", "b", "c", "d"] {
			msgs.push(JobMsg::Blob {
				path: p.into(),
				offset: 0,
				data: b"x".to_vec(),
				last: true,
			});
		}
		msgs.push(JobMsg::Done);
		msgs
	});
	let req = RunRequest {
		outputs: vec!["*".into()],
		return_changed: true,
		..Default::default()
	};
	let (r, evs, _) = run_scripted(&origin, &root, req).await;
	r.unwrap();
	let why: Vec<(String, String)> = evs
		.iter()
		.filter_map(|e| match e {
			JobEvent::Skipped { path, reason } => Some((path.clone(), reason.clone())),
			_ => None,
		})
		.collect();
	assert_eq!(why.len(), 2, "{why:?}");
	assert!(
		why[0].0 == "big.bin" && why[0].1.contains("jobs.max_download_mb (1 MB)"),
		"{why:?}"
	);
	assert!(why[1].0 == "d" && why[1].1.contains("files.max_files (3)"), "{why:?}");
	assert!(["a", "b", "c"].iter().all(|p| root.join(p).exists()) && !root.join("d").exists());

	for (what, size, files) in [("bytes", u64::MAX, 1), ("entries", 1, 4)] {
		let id = sc_proto::MsgId::random().to_string();
		let (origin, root) = scripted_with(&tmp.path().join(what), c.clone(), move |_| {
			vec![
				JobMsg::Accepted { cached_files: 0 },
				JobMsg::Kept {
					entry: StashEntry {
						id: id.clone(),
						size,
						files,
						..Default::default()
					},
				},
				JobMsg::Done,
			]
		});
		let req = RunRequest {
			keep_remote: true,
			return_changed: true,
			..Default::default()
		};
		let (r, _, job) = run_scripted(&origin, &root, req).await;
		let err = format!("{:#}", r.expect_err(what));
		assert!(
			err.contains("more than") && err.contains("nothing was recorded"),
			"{what}: {err}"
		);
		assert!(origin.take_kept(job).is_none(), "{what}");
	}
}

fn blob(n: usize, size: usize) -> JobMsg {
	JobMsg::Blob {
		path: format!("junk/{n}"),
		offset: 0,
		data: vec![0; size],
		last: true,
	}
}

fn deliver(e: &Executor, job: JobId, seq: u32, msg: JobMsg) {
	e.deliver("alpha", JobFrame { job, seq, msg });
}

/// A running job takes no frames but `Cancel` (A3 of the agent-surface review): an origin that floods one after its
/// inputs are in has them dropped, and the job runs on.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn a_running_job_drops_the_frames_it_did_not_ask_for() {
	let home = tempfile::tempdir().unwrap();
	let (e, mut rx) = lone_executor(home.path());
	let job = JobId::random();
	deliver(
		&e,
		job,
		0,
		JobMsg::Submit(JobSpec {
			shell: Some("sleep 30".into()),
			..spec(vec![])
		}),
	);
	while !e.running().iter().any(|j| j.state == "running") {
		assert!(!matches!(
			answer(&mut rx).await,
			JobMsg::Error { .. } | JobMsg::Rejected { .. }
		));
	}
	for n in 0..10_000 {
		deliver(&e, job, n as u32 + 1, blob(n, 64));
	}
	assert_eq!(e.running().len(), 1, "the job runs on");
	assert_eq!(e.queued(job), Some(0), "nothing held for it");
	assert!(e.cancel(job));
	loop {
		if let JobMsg::Error { reason, .. } = answer(&mut rx).await {
			assert_eq!(reason, "cancelled");
			break;
		}
	}
}

/// While it reads frames, a job holds at most `run::FRAME_BYTES` of them: more stops it (A3).
#[cfg(unix)]
#[tokio::test(flavor = "current_thread")]
async fn a_job_flooded_while_it_reads_frames_is_stopped() {
	let home = tempfile::tempdir().unwrap();
	let (e, mut rx) = lone_executor(home.path());
	let job = JobId::random();
	deliver(
		&e,
		job,
		0,
		JobMsg::Submit(JobSpec {
			manifest_parts: 2,
			..spec(vec![])
		}),
	);
	// One thread: the job's task cannot read any of these before they are all delivered.
	let chunk = sc_proto::BLOB_CHUNK;
	for n in 0..=crate::run::FRAME_BYTES / chunk {
		deliver(&e, job, n as u32 + 1, blob(n, chunk));
	}
	assert!(e.queued(job).unwrap() <= crate::run::FRAME_BYTES);
	loop {
		match answer(&mut rx).await {
			JobMsg::Error { reason, .. } => {
				assert!(reason.contains("alpha sent more than this node holds"), "{reason}");
				break;
			}
			m => assert!(!matches!(m, JobMsg::Done | JobMsg::Rejected { .. }), "{m:?}"),
		}
	}
}

/// An origin holds at most `run::FRAME_BYTES` of frames for a job whose events nobody reads, then stops it (A3).
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn an_origin_stops_a_job_whose_frames_pile_up() {
	let home = tempfile::tempdir().unwrap();
	let root = home.path().join("project");
	fs::create_dir_all(&root).unwrap();
	let (tx, mut rx) = mpsc::channel(64);
	let origin = Arc::new(Origin::new(
		Arc::new(cfg("alpha", 0)),
		Paths::from_home(&home.path().join("a")),
		tx,
		Arc::new(|_| true),
	));
	let (o2, (cancelled, mut seen)) = (origin.clone(), mpsc::channel(1));
	tokio::spawn(async move {
		while let Some((_, f)) = rx.recv().await {
			match f.msg {
				JobMsg::Submit(_) => {
					let say = |seq: u32, msg| o2.deliver("beta", JobFrame { job: f.job, seq, msg });
					say(0, JobMsg::Accepted { cached_files: 0 });
					// Four times the bound, made one frame at a time.
					for seq in 1..=4 * crate::run::FRAME_BYTES / crate::run::OUTPUT_CHUNK {
						let data = vec![b'x'; crate::run::OUTPUT_CHUNK];
						say(
							seq as u32,
							JobMsg::Output {
								stream: Stream::Stdout,
								data,
							},
						);
					}
				}
				JobMsg::Cancel => {
					let _ = cancelled.send(()).await;
				}
				_ => {}
			}
		}
	});
	let req = RunRequest {
		root: root.to_string_lossy().into(),
		shell: Some("true".into()),
		..Default::default()
	};
	// Kept, never read: a reader that stopped reading.
	let (etx, mut erx) = mpsc::channel(4);
	let o3 = origin.clone();
	let run = tokio::spawn(async move {
		o3.run(
			JobId::random(),
			req,
			vec![status("alpha", 0, vec![]), status("beta", 1, vec![])],
			etx,
		)
		.await
	});
	tokio::time::timeout(Duration::from_secs(10), seen.recv())
		.await
		.expect("the origin stopped the job");
	let mut evs = Vec::new();
	while let Some(e) = erx.recv().await {
		evs.push(e);
	}
	let r = run.await.unwrap();
	let err = format!("{:#}", r.unwrap_err());
	assert!(err.contains("beta sent more than this node holds"), "{err}");
	assert!(evs.iter().any(|e| matches!(e, JobEvent::Failed { .. })), "{evs:?}");
}

/// Kills `pid` when dropped, so a failed assertion leaves no `sleep 300` behind.
#[cfg(target_os = "linux")]
struct Reap(u32);

#[cfg(target_os = "linux")]
impl Drop for Reap {
	fn drop(&mut self) {
		let _ = std::process::Command::new("kill")
			.args(["-9", &self.0.to_string()])
			.status();
	}
}

/// A cancel ends what left the job's process group (the deploy of 2026-12-05 left test daemons behind): a
/// child in a session of its own, found by the job's mark, and one with a cleared environment in a group of its
/// own, found by the job's session.
#[cfg(target_os = "linux")]
#[tokio::test(flavor = "multi_thread")]
async fn cancel_kills_what_left_the_process_group() {
	let path = std::env::var("PATH").unwrap();
	let tool = |p: &str| sc_config::os::which(p, &path).map(|p| p.display().to_string());
	let (Some(_), Some(timeout), Some(sleep)) = (tool("setsid"), tool("timeout"), tool("sleep")) else {
		eprintln!("skipped: needs setsid and timeout");
		return;
	};
	let escapes = [
		"setsid sleep 300".to_string(),
		// GNU timeout puts itself in a group of its own; `env -i` drops the mark.
		format!("env -i {timeout} 300 {sleep} 300"),
	];
	for escape in escapes {
		let n = net(cfg("alpha", 0), cfg("beta", 2));
		let (h, mut rx) = n.start(n.req(&format!("( {escape} </dev/null >/dev/null 2>&1 & echo $! ); sleep 300")));
		let (job, pid) = job_and_pid(&mut rx).await;
		let _reap = Reap(pid);
		eventually("the escape to start", || alive(pid)).await;
		assert!(n.origin.cancel(job));
		let err = h.await.unwrap().unwrap_err();
		assert!(err.to_string().contains("cancelled"), "{err}");
		eventually(&format!("{escape} to die"), || !alive(pid)).await;
	}
}

/// On Linux with delegated cgroup v2 (`systemd-run --user --scope` + writable `cgroup.kill`), a child that
/// double-forks, starts a new session (`setsid`) and clears its entire environment still dies on cancel, timeout
/// and a lost origin. Skips where cgroup kills are not delegated.
#[cfg(target_os = "linux")]
#[tokio::test(flavor = "multi_thread")]
async fn cgroup_kills_double_forked_setsid_clean_env_child() {
	let path = std::env::var("PATH").unwrap();
	let Some(cg) = sc_config::os::probe_cgroup_kill(&path) else {
		eprintln!("skipped: delegated cgroup v2 kills are not available here");
		return;
	};
	let tool = |p: &str| sc_config::os::which(p, &path).map(|p| p.display().to_string());
	let (Some(python3), Some(sleep)) = (tool("python3"), tool("sleep")) else {
		eprintln!("skipped: needs python3 and sleep");
		return;
	};
	let py = format!(
		"import os\n\
		 if os.fork() > 0: os._exit(0)\n\
		 os.setsid()\n\
		 if os.fork() > 0: os._exit(0)\n\
		 print(os.getpid(), flush=True)\n\
		 fd = os.open('/dev/null', os.O_RDWR)\n\
		 for d in (0, 1, 2): os.dup2(fd, d)\n\
		 os.close(fd)\n\
		 os.execve({sleep:?}, ['sleep', '300'], {{}})\n"
	);
	let script = format!("{python3} dfork.py; sleep 300");

	for end in ["cancelled", "timed out", "orphaned"] {
		let n = net(cfg("alpha", 0), cfg("beta", 2));
		write(&n.root, "dfork.py", &py);
		n.exec.set_cgroup_kill(Some(cg.clone()));
		let mut req = n.req(&script);
		if end == "timed out" {
			req.timeout_s = Some(3);
		}
		let (h, mut rx) = n.start(req);
		let (job, pid) = job_and_pid(&mut rx).await;
		let _reap = Reap(pid);
		eventually("the double-forked child to exec with empty env", || {
			alive(pid) && fs::read(format!("/proc/{pid}/environ")).is_ok_and(|e| e.is_empty())
		})
		.await;
		let cgroup_text = fs::read_to_string(format!("/proc/{pid}/cgroup")).unwrap_or_default();
		assert!(
			cgroup_text.contains(sc_config::os::JOB_SCOPE_PREFIX),
			"{end}: grandchild not in job scope: {cgroup_text}"
		);
		let scope = scope_dir(&cgroup_text);
		assert!(scope.is_dir(), "{end}: {scope:?}");
		match end {
			"cancelled" => assert!(n.origin.cancel(job)),
			"orphaned" => n.beta_sees_alpha.store(false, Ordering::SeqCst),
			_ => {}
		}
		if end == "orphaned" {
			h.abort();
		} else {
			let err = h.await.unwrap().unwrap_err().to_string();
			assert!(err.contains(end), "{err}");
		}
		eventually(&format!("{end} double-forked child to die"), || !alive(pid)).await;
		eventually(&format!("{end}: the job's scope to go"), || !scope.exists()).await;
		eventually("the executor to forget the job", || n.exec.running().is_empty()).await;
	}

	// A normal end: the scope goes with the job's last process, whatever holds the job afterwards.
	let n = net(cfg("alpha", 0), cfg("beta", 2));
	let slice = cg.slice.clone();
	n.exec.set_cgroup_kill(Some(cg));
	let (r, evs) = n.run(n.req("cat /proc/self/cgroup")).await;
	r.unwrap();
	let scope = scope_dir(&output(&evs, Stream::Stdout));
	assert!(
		scope.parent() == Some(slice.as_path()) && scope.to_string_lossy().contains(sc_config::os::JOB_SCOPE_PREFIX),
		"{scope:?}"
	);
	eventually("the scope of a job that ended to go", || !scope.exists()).await;
}

/// A job never fails because of its scope: when `systemd-run` cannot start one, or the user manager is gone, it runs
/// without one, and its output and exit are its own.
#[cfg(target_os = "linux")]
#[tokio::test(flavor = "multi_thread")]
async fn a_job_runs_without_its_scope_when_systemd_run_fails() {
	let path = std::env::var("PATH").unwrap();
	let tool = |p: &str| sc_config::os::which(p, &path).unwrap();
	let slice = tempfile::tempdir().unwrap();
	for bus in [None, Some(slice.path().join("gone"))] {
		let n = net(cfg("alpha", 0), cfg("beta", 2));
		n.exec.set_cgroup_kill(Some(sc_config::os::CgroupKill {
			systemd_run: tool("false"),
			slice: slice.path().into(),
			env_prog: tool("env"),
			bus: bus.clone(),
			tag: String::new(),
		}));
		let (r, evs) = n.run(n.req("echo ran; exit 3")).await;
		r.unwrap_or_else(|e| panic!("{bus:?}: {e:#}"));
		assert_eq!(output(&evs, Stream::Stdout), "ran\n", "{bus:?}");
		assert_eq!(exit_code(&evs), Some(3), "{bus:?}");
	}
}

/// A job whose scope started runs once, and leaves no proof file behind; a `systemd-run` that is gone does not fail
/// it either. The stand-in `systemd-run` runs what follows `--`, as a started scope does.
#[cfg(target_os = "linux")]
#[tokio::test(flavor = "multi_thread")]
async fn a_scoped_job_runs_once() {
	use std::os::unix::fs::PermissionsExt;
	let path = std::env::var("PATH").unwrap();
	let dir = tempfile::tempdir().unwrap();
	let fake = dir.path().join("systemd-run");
	std::fs::write(
		&fake,
		"#!/bin/sh\nwhile [ \"$1\" != -- ]; do shift; done\nshift\nexec \"$@\"\n",
	)
	.unwrap();
	std::fs::set_permissions(&fake, std::fs::Permissions::from_mode(0o755)).unwrap();
	let tag = sc_proto::MsgId::random().short();
	for prog in [fake, dir.path().join("gone")] {
		let n = net(cfg("alpha", 0), cfg("beta", 2));
		n.exec.set_cgroup_kill(Some(sc_config::os::CgroupKill {
			systemd_run: prog.clone(),
			slice: dir.path().into(),
			env_prog: sc_config::os::which("env", &path).unwrap(),
			bus: None,
			tag: tag.clone(),
		}));
		let (r, evs) = n.run(n.req("echo ran; exit 3")).await;
		r.unwrap_or_else(|e| panic!("{prog:?}: {e:#}"));
		assert_eq!(output(&evs, Stream::Stdout), "ran\n", "{prog:?}");
		assert_eq!(exit_code(&evs), Some(3), "{prog:?}");
	}
	// A job that deletes its start token still ran: it never runs again, whatever its exit.
	for code in [0, 3] {
		let n = net(cfg("alpha", 0), cfg("beta", 2));
		n.exec.set_cgroup_kill(Some(sc_config::os::CgroupKill {
			systemd_run: dir.path().join("systemd-run"),
			slice: dir.path().into(),
			env_prog: sc_config::os::which("env", &path).unwrap(),
			bus: None,
			tag: tag.clone(),
		}));
		let tmp = std::env::temp_dir();
		let job = format!("rm -f '{}'/sc-job-{tag}-*; echo ran; exit {code}", tmp.display());
		let (r, evs) = n.run(n.req(&job)).await;
		r.unwrap_or_else(|e| panic!("{code}: {e:#}"));
		assert_eq!(output(&evs, Stream::Stdout), "ran\n", "exit {code}");
		assert_eq!(exit_code(&evs), Some(code), "exit {code}");
	}
	let left: Vec<_> = std::fs::read_dir(std::env::temp_dir())
		.unwrap()
		.flatten()
		.filter(|e| e.file_name().to_string_lossy().contains(&tag))
		.collect();
	assert!(left.is_empty(), "{left:?}");
}

/// The cgroup folder `/proc/PID/cgroup` text names (cgroup v2).
#[cfg(target_os = "linux")]
fn scope_dir(cgroup_text: &str) -> PathBuf {
	let rel = cgroup_text
		.lines()
		.find_map(|l| l.strip_prefix("0::"))
		.expect(cgroup_text);
	PathBuf::from(format!("/sys/fs/cgroup{}", rel.trim()))
}
