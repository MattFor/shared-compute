//! Two nodes in one process, each with its own home folder, their frames carried by two threads as the daemon's
//! worker carries them.

use super::*;
use sc_config::Config;
use sc_proto::MirrorInfo;
use std::fs;

struct Two {
	_dir: tempfile::TempDir,
	a: Arc<Workspaces>,
	b: Arc<Workspaces>,
	homes: [PathBuf; 2],
	cfg: Config,
}

impl Two {
	/// Nodes `a` and `b`; `b` takes passes from `a` only when `may`.
	fn new(may: bool) -> Self {
		Self::with(may, |_| {})
	}

	/// The same; `far` changes the config `b` serves with.
	fn with(may: bool, far: impl Fn(&mut Config)) -> Self {
		let dir = tempfile::tempdir().unwrap();
		let top = fs::canonicalize(dir.path()).unwrap();
		let homes = [top.join("a"), top.join("b")];
		let (ta, ra) = mpsc::channel(64);
		let (tb, rb) = mpsc::channel(64);
		let node = |name: &str, i: usize, tx| {
			fs::create_dir_all(&homes[i]).unwrap();
			let mut w = Workspaces::new(name, Paths::from_home(&top.join(format!("sc-{name}"))), tx);
			w.home = Some(homes[i].clone());
			Arc::new(w)
		};
		let (a, b) = (node("a", 0, ta), node("b", 1, tb));
		let mut cfg = Config::default();
		cfg.workspace.folders = vec!["~".into()];
		// What a sends reaches b, and the other way round.
		for (to, from, mut rx, ok) in [(b.clone(), "a", ra, may), (a.clone(), "b", rb, true)] {
			let mut cfg = cfg.clone();
			if from == "a" {
				far(&mut cfg);
			}
			std::thread::spawn(move || {
				while let Some((_, f)) = rx.blocking_recv() {
					to.deliver(&cfg, from, f, ok);
				}
			});
		}
		Self {
			_dir: dir,
			a,
			b,
			homes,
			cfg,
		}
	}

	fn write(&self, i: usize, rel: &str, text: &str) {
		let p = self.homes[i].join(rel);
		fs::create_dir_all(p.parent().unwrap()).unwrap();
		fs::write(p, text).unwrap();
	}

	fn read(&self, i: usize, rel: &str) -> Option<String> {
		fs::read_to_string(self.homes[i].join(rel)).ok()
	}

	async fn pass(&self, mode: Mode, one_way: bool) -> WsReportT {
		self.pass_at("proj", "~/proj", mode, one_way).await
	}

	/// A pass between a's `here` and b's `far`.
	async fn pass_at(&self, here: &str, far: &str, mode: Mode, one_way: bool) -> WsReportT {
		let own = vec![self.homes[0].join("own")];
		let folder = root::local(&self.homes[0].join(here), &self.homes[0], &own).unwrap();
		let req = Request {
			peer: "b".into(),
			far: far.into(),
			folder,
			one_way,
			mode,
		};
		self.a.pass(&self.cfg, &req).await
	}

	/// Wait until the `Close` of the last pass arrived: a pass from the other side is refused until then.
	async fn free(&self) {
		while self.a.busy(&self.homes[0].join("proj")) || self.b.busy(&self.homes[1].join("proj")) {
			tokio::time::sleep(std::time::Duration::from_millis(5)).await;
		}
	}

	/// A pass that `b` opens, once both folders are free; they are free again after it.
	async fn pass_from_b(&self) -> WsReportT {
		self.free().await;
		let folder = root::local(&self.homes[1].join("proj"), &self.homes[1], &[]).unwrap();
		let req = Request {
			peer: "a".into(),
			far: "~/proj".into(),
			folder,
			one_way: false,
			mode: Mode::Pass,
		};
		let r = self.b.pass(&self.cfg, &req).await;
		self.free().await;
		r
	}

	/// The versions of `name` in the bin of node `i`.
	fn binned(&self, i: usize, name: &str) -> Vec<String> {
		fn walk(dir: &Path, name: &str, out: &mut Vec<String>) {
			for e in fs::read_dir(dir).into_iter().flatten().flatten() {
				if e.path().is_dir() {
					walk(&e.path(), name, out);
				} else if e.file_name() == name {
					out.push(fs::read_to_string(e.path()).unwrap());
				}
			}
		}
		let mut out = Vec::new();
		let node = ["sc-a", "sc-b"][i];
		walk(
			&self.homes[1].parent().unwrap().join(node).join("cache/workspace-bin"),
			name,
			&mut out,
		);
		out
	}
}

type WsReportT = sc_proto::WsReport;

#[tokio::test(flavor = "multi_thread")]
async fn a_pass_brings_both_folders_in_step_and_keeps_every_version() {
	let t = Two::new(true);
	t.write(0, "proj/same", "s");
	t.write(1, "proj/same", "s");
	t.write(0, "proj/both", "a's");
	t.write(1, "proj/both", "b's");
	t.write(0, "proj/src/only-a.rs", "a");
	t.write(1, "proj/only-b/x", &"b".repeat(600 << 10));
	t.write(0, "proj/.gitignore", "target/\n");
	t.write(0, "proj/target/big", "build output");
	t.write(1, "proj/gone-here", "g");
	t.write(0, "proj/gone-here", "g");

	let s = t.pass(Mode::Status, false).await;
	assert_eq!(s.error, None);
	assert!(!s.done && s.differs());
	assert_eq!(s.conflicts, ["both"]);
	assert!(s.pull.contains(&"only-b/x".to_string()) && s.push.contains(&"src/only-a.rs".to_string()));
	assert_eq!(t.read(1, "proj/src/only-a.rs"), None, "a status moves nothing");

	let r = t.pass(Mode::Pass, false).await;
	assert_eq!((r.error.as_deref(), r.failed.len()), (None, 0), "{r:?}");
	assert!(r.done);
	assert_eq!(t.read(1, "proj/src/only-a.rs").as_deref(), Some("a"));
	assert_eq!(
		t.read(0, "proj/only-b/x").map(|s| s.len()),
		Some(600 << 10),
		"more than one blob"
	);
	assert_eq!(t.read(1, "proj/target/big"), None, "ignored files stay");
	// A conflict: a's version keeps the name on both sides, b's is kept beside it on both.
	assert_eq!(r.copies.len(), 1, "{r:?}");
	let copy = &r.copies[0];
	assert!(copy.starts_with("both.conflict-b-"), "{copy}");
	for i in [0, 1] {
		assert_eq!(t.read(i, "proj/both").as_deref(), Some("a's"));
		assert_eq!(t.read(i, &format!("proj/{copy}")).as_deref(), Some("b's"));
	}

	// Deleted on one side, unchanged on the other: into the other side's bin.
	fs::remove_file(t.homes[0].join("proj/gone-here")).unwrap();
	let r = t.pass(Mode::Pass, false).await;
	assert_eq!(r.remove_there, ["gone-here"]);
	assert_eq!(t.read(1, "proj/gone-here"), None);
	let binned = find(
		&t.homes[1].parent().unwrap().join("sc-b/cache/workspace-bin"),
		"gone-here",
	);
	assert!(binned.is_some(), "the far bin keeps it");

	// Both in step: the next pass finds nothing, and the conflict copy stays listed until it is deleted.
	let r = t.pass(Mode::Status, false).await;
	assert!(!r.differs(), "{r:?}");
	assert_eq!(r.copies, vec![copy.clone()]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_folder_cloned_again_does_not_cost_the_other_side_its_work() {
	let t = Two::new(true);
	fs::create_dir_all(t.homes[1].join("proj")).unwrap();
	t.write(0, "proj/f", "uncommitted work");
	assert!(t.pass(Mode::Pass, false).await.done);
	assert_eq!(t.read(1, "proj/f").as_deref(), Some("uncommitted work"));
	// Cloned again to the same path: the base still calls the work on b the last common version.
	t.write(0, "proj/f", "as committed");
	assert!(t.pass(Mode::Pass, false).await.done);
	assert_eq!(t.read(1, "proj/f").as_deref(), Some("as committed"));
	assert_eq!(t.binned(1, "f"), ["uncommitted work"]);
	// The same with b cloned again: this node keeps its version.
	t.write(1, "proj/f", "cloned there");
	assert!(t.pass(Mode::Pass, false).await.done);
	assert_eq!(t.read(0, "proj/f").as_deref(), Some("cloned there"));
	assert_eq!(t.binned(0, "f"), ["as committed"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn an_empty_folder_never_empties_the_other_one() {
	let t = Two::new(true);
	fs::create_dir_all(t.homes[1].join("proj")).unwrap();
	t.write(0, "proj/f", "f");
	t.write(0, "proj/d/g", "g");
	assert!(t.pass(Mode::Pass, false).await.done);
	for (i, empty) in [(1, "the far folder is empty"), (0, "the folder here is empty")] {
		let (dir, aside) = (t.homes[i].join("proj"), t.homes[i].join("aside"));
		fs::rename(&dir, &aside).unwrap();
		fs::create_dir(&dir).unwrap();
		for mode in [Mode::Pass, Mode::DryRun] {
			let r = t.pass(mode, false).await;
			assert!(!r.done && r.error.as_ref().is_some_and(|e| e.contains(empty)), "{r:?}");
		}
		assert_eq!(t.read(1 - i, "proj/d/g").as_deref(), Some("g"), "side {i} was empty");
		fs::remove_dir(&dir).unwrap();
		fs::rename(&aside, &dir).unwrap();
	}
	// One way, an emptied far folder is filled again.
	fs::remove_dir_all(t.homes[1].join("proj")).unwrap();
	fs::create_dir(t.homes[1].join("proj")).unwrap();
	assert!(t.pass(Mode::Pass, true).await.done);
	assert_eq!(t.read(1, "proj/d/g").as_deref(), Some("g"));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_new_ignore_rule_leaves_the_file_on_both_sides() {
	let t = Two::new(true);
	fs::create_dir_all(t.homes[1].join("proj")).unwrap();
	for f in ["env", "log", "plain"] {
		t.write(0, &format!("proj/{f}"), f);
	}
	assert!(t.pass(Mode::Pass, false).await.done);
	// A rule made here, then one made there; each time a deleted file goes one pass later.
	t.write(0, "proj/.gitignore", "env\n");
	fs::remove_file(t.homes[0].join("proj/plain")).unwrap();
	let r = t.pass(Mode::Pass, false).await;
	assert!(r.done && r.remove_there.is_empty(), "{r:?}");
	assert!(r.skipped.iter().any(|s| s.starts_with("plain: ")), "{r:?}");
	assert_eq!(t.pass(Mode::Pass, false).await.remove_there, ["plain"]);
	t.write(1, "proj/.gitignore", "env\nlog\n");
	for _ in 0..2 {
		let r = t.pass(Mode::Pass, false).await;
		assert!(r.done && r.failed.is_empty() && r.remove_here.is_empty(), "{r:?}");
	}
	assert!(!t.pass(Mode::Status, false).await.differs());
	// A rule that never travels: the file is still here, so nobody deleted it.
	t.write(0, "proj/kept", "kept");
	assert!(t.pass(Mode::Pass, false).await.done);
	t.write(0, "proj/sub/x", "x");
	t.write(0, "proj/.ignore", "kept\n.ignore\n");
	for _ in 0..2 {
		let r = t.pass(Mode::Pass, false).await;
		assert!(r.done && r.remove_there.is_empty(), "{r:?}");
	}
	for i in [0, 1] {
		for f in ["env", "log", "kept"] {
			assert_eq!(t.read(i, &format!("proj/{f}")).as_deref(), Some(f), "side {i}");
		}
		assert_eq!(t.read(i, "proj/plain"), None);
	}
}

#[tokio::test(flavor = "multi_thread")]
async fn a_change_taken_back_after_a_pass_from_the_other_side_stays() {
	let t = Two::new(true);
	fs::create_dir_all(t.homes[1].join("proj")).unwrap();
	for f in ["f", "gone"] {
		t.write(0, &format!("proj/{f}"), "first");
	}
	assert!(t.pass(Mode::Pass, false).await.done);
	let r = t.pass_from_b().await;
	assert!(r.done, "b keeps a base of its own: {r:?}");
	t.write(1, "proj/f", "second");
	fs::remove_file(t.homes[1].join("proj/gone")).unwrap();
	let r = t.pass_from_b().await;
	assert!(r.done && r.failed.is_empty(), "{r:?}");
	assert_eq!(
		(t.read(0, "proj/f").as_deref(), t.read(0, "proj/gone")),
		(Some("second"), None)
	);
	// a goes back to what its own last pass left on both sides.
	for f in ["f", "gone"] {
		t.write(0, &format!("proj/{f}"), "first");
	}
	assert!(t.pass(Mode::Pass, false).await.done);
	for i in [0, 1] {
		for f in ["f", "gone"] {
			assert_eq!(
				t.read(i, &format!("proj/{f}")).as_deref(),
				Some("first"),
				"{f}, side {i}"
			);
		}
	}
}

#[tokio::test(flavor = "multi_thread")]
async fn a_conflict_that_cannot_complete_leaves_no_copies() {
	let t = Two::with(true, |far| far.workspace.max_file_mb = 1);
	t.write(0, "proj/f", &"a".repeat(2 << 20));
	t.write(1, "proj/f", "b's");
	for _ in 0..3 {
		let r = t.pass(Mode::Pass, false).await;
		assert_eq!((r.conflicts.len(), r.failed.len(), r.kept), (1, 1, 0), "{r:?}");
	}
	for i in [0, 1] {
		let names: Vec<_> = fs::read_dir(t.homes[i].join("proj")).unwrap().flatten().collect();
		assert_eq!(names.len(), 1, "side {i}: {names:?}");
	}
	assert_eq!(t.read(1, "proj/f").as_deref(), Some("b's"));
}

#[tokio::test(flavor = "multi_thread")]
async fn one_way_the_far_folder_follows_and_its_own_changes_go_to_its_bin() {
	let t = Two::new(true);
	t.write(0, "proj/f", "a");
	t.write(1, "proj/f", "b edited the replica");
	t.write(1, "proj/extra", "only on the replica");
	let r = t.pass(Mode::Pass, true).await;
	assert_eq!((r.error.as_deref(), r.failed.len()), (None, 0), "{r:?}");
	assert_eq!(t.read(1, "proj/f").as_deref(), Some("a"));
	assert_eq!(t.read(1, "proj/extra"), None);
	assert_eq!(t.read(0, "proj/extra"), None, "the source is never written");
	let bin = t.homes[1].parent().unwrap().join("sc-b/cache/workspace-bin");
	assert!(find(&bin, "f").is_some() && find(&bin, "extra").is_some());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_node_without_the_right_or_with_another_project_there_refuses() {
	let t = Two::new(false);
	t.write(0, "proj/f", "a");
	t.write(1, "proj/f", "b");
	let r = t.pass(Mode::Status, false).await;
	let e = r.error.unwrap_or_default();
	assert!(e.contains("does not share workspaces with a"), "{e}");

	let t = Two::new(true);
	t.write(
		0,
		"proj/.git/config",
		"[remote \"origin\"]\n\turl = https://example.org/alice/app.git\n",
	);
	t.write(0, "proj/f", "a");
	t.write(
		1,
		"proj/.git/config",
		"[remote \"origin\"]\n\turl = https://example.org/alice/other.git\n",
	);
	t.write(1, "proj/f", "b");
	let r = t.pass(Mode::Pass, false).await;
	let e = r.error.unwrap_or_default();
	assert!(e.contains("holds another project (example.org/alice/other)"), "{e}");
	assert_eq!(t.read(1, "proj/f").as_deref(), Some("b"));
	assert!(!r.done);
}

fn find(dir: &Path, name: &str) -> Option<PathBuf> {
	for e in fs::read_dir(dir).ok()?.flatten() {
		let p = e.path();
		if p.is_dir() {
			if let Some(f) = find(&p, name) {
				return Some(f);
			}
		} else if p.file_name().is_some_and(|f| f == name) {
			return Some(p);
		}
	}
	None
}

#[tokio::test(flavor = "multi_thread")]
async fn a_pass_waits_while_a_job_or_another_pass_holds_the_folder() {
	let t = Two::new(true);
	t.write(0, "proj/f", "a");
	let root = fs::canonicalize(t.homes[0].join("proj")).unwrap();
	let held = t.a.hold(&root).unwrap();
	let e = t.pass(Mode::Pass, false).await.error.unwrap();
	assert!(e.contains("another pass holds"), "{e}");
	drop(held);
	let r = root.clone();
	t.a.set_jobs(Arc::new(move |x: &Path| x == r.join("sub") || r.starts_with(x)));
	let e = t.pass(Mode::Pass, false).await.error.unwrap();
	assert!(e.contains("a job of this node runs from"), "{e}");
	assert_eq!(t.read(1, "proj/f"), None);
}

#[test]
fn a_job_starts_only_after_an_overlapping_pass_drops_its_hold() {
	let dir = tempfile::tempdir().unwrap();
	let root = fs::canonicalize(dir.path()).unwrap();
	let (tx, _rx) = mpsc::channel(1);
	let ws = Workspaces::new("a", Paths::from_home(&root.join("state")), tx);
	let held = ws.hold(&root).unwrap();
	let output = root.join("result");
	assert!(!ws.start_job(&root, || fs::write(&output, "job").unwrap()));
	assert!(!output.exists());
	// A job without a folder never waits for a pass.
	assert!(ws.start_job(Path::new(""), || {}));
	drop(held);
	assert!(ws.start_job(&root, || fs::write(&output, "job").unwrap()));
	assert_eq!(fs::read_to_string(output).unwrap(), "job");
}

#[test]
fn a_job_registration_and_a_pass_hold_share_one_lock() {
	let dir = tempfile::tempdir().unwrap();
	let root = fs::canonicalize(dir.path()).unwrap();
	let (tx, _rx) = mpsc::channel(1);
	let ws = Arc::new(Workspaces::new("a", Paths::from_home(&root.join("state")), tx));
	let jobs = Arc::new(Mutex::new(Vec::<PathBuf>::new()));
	let lookup = jobs.clone();
	let checking = ws.clone();
	ws.set_jobs(Arc::new(move |pass_root| {
		assert!(
			checking.busy.try_lock().is_err(),
			"the job check must hold the pass lock"
		);
		lookup
			.lock()
			.unwrap()
			.iter()
			.any(|job| job.starts_with(pass_root) || pass_root.starts_with(job))
	}));
	let registered = jobs.clone();
	let (entered_tx, entered_rx) = std::sync::mpsc::channel();
	let (release_tx, release_rx) = std::sync::mpsc::channel();
	let start_ws = ws.clone();
	let start_root = root.join("sub");
	let registered_root = start_root.clone();
	let start = std::thread::spawn(move || {
		start_ws.start_job(&start_root, || {
			assert!(
				start_ws.busy.try_lock().is_err(),
				"registration must hold the pass lock"
			);
			entered_tx.send(()).unwrap();
			release_rx.recv().unwrap();
			registered.lock().unwrap().push(registered_root);
		})
	});
	entered_rx.recv().unwrap();
	let (locked_tx, locked_rx) = std::sync::mpsc::channel();
	let pass_ws = ws.clone();
	let pass_root = root.clone();
	let pass = std::thread::spawn(move || {
		locked_tx.send(pass_ws.busy.try_lock().is_err()).unwrap();
		pass_ws.hold(&pass_root).is_ok()
	});
	assert!(locked_rx.recv().unwrap(), "the pass must wait for registration");
	release_tx.send(()).unwrap();
	assert!(start.join().unwrap());
	assert!(!pass.join().unwrap(), "the pass must observe the registered job");
	let job_roots = [root.join("sub"), root.clone(), root.parent().unwrap().to_path_buf()];
	for job_root in &job_roots {
		let result = ws.hold(job_root);
		assert!(result.is_err(), "a pass must not hold {}", job_root.display());
	}
}

#[tokio::test(flavor = "multi_thread")]
async fn a_pass_of_many_files_both_ways_ends() {
	let t = Two::new(true);
	for i in 0..500 {
		t.write(0, &format!("proj/a/{i}"), "a");
		t.write(1, &format!("proj/b/{i}"), "b");
	}
	let r = tokio::time::timeout(Duration::from_secs(60), t.pass(Mode::Pass, false))
		.await
		.expect("the pass ends");
	assert_eq!(
		(r.error.as_deref(), r.failed.len(), r.push.len(), r.pull.len()),
		(None, 0, 500, 500)
	);
	assert_eq!(
		(t.read(1, "proj/a/499").as_deref(), t.read(0, "proj/b/499").as_deref()),
		(Some("a"), Some("b"))
	);
}

/// Node b alone, its home `proj` a repository with an ignored `.env`; frames a test crafts as node a go to it, and
/// what it sends comes back on the receiver.
#[test]
fn a_far_node_reads_removes_and_replaces_only_files_of_its_manifest() {
	let dir = tempfile::tempdir().unwrap();
	let home = fs::canonicalize(dir.path()).unwrap();
	let (tx, mut rx) = mpsc::channel(256);
	let mut b = Workspaces::new("b", Paths::from_home(&home.join("sc-b")), tx);
	b.home = Some(home.clone());
	let proj = home.join("proj");
	for (rel, text) in [
		("src/a", "a"),
		(".gitignore", ".env\n"),
		(".env", "TOKEN=1"),
		(
			".git/config",
			"[remote \"origin\"]\n\turl = https://example.org/alice/app.git\n",
		),
		(".git/HEAD", "ref: refs/heads/main\n"),
	] {
		fs::create_dir_all(proj.join(rel).parent().unwrap()).unwrap();
		fs::write(proj.join(rel), text).unwrap();
	}
	let key = root::local(&proj, &home, &[]).unwrap().key;
	let mut cfg = Config::default();
	cfg.workspace.folders = vec!["~".into()];
	let pass = MsgId::random();
	let send = |from: &str, msg: WsMsg| b.deliver(&cfg, from, WorkspaceFrame { pass, msg }, true);
	let mut answers = || {
		let mut out = Vec::new();
		while let Ok((to, f)) = rx.try_recv() {
			assert_eq!((to.as_str(), f.pass), ("a", pass));
			out.push(f.msg);
		}
		out
	};
	send(
		"a",
		WsMsg::Open {
			key,
			path: "~/proj".into(),
			one_way: false,
			from_path: String::new(),
		},
	);
	let listed: Vec<String> = match &answers()[..] {
		[WsMsg::Files { files, .. }] => files.iter().map(|f| f.path.clone()).collect(),
		other => panic!("{other:?}"),
	};
	assert_eq!(listed, [".gitignore", "src/a"]);
	// What a file holds, as a peer that read it would claim (check_rel keeps `disk::now` out of `.git`).
	let have = |rel: &str| {
		let hash = <sha2::Sha256 as sha2::Digest>::digest(fs::read(proj.join(rel)).unwrap()).to_vec();
		Some(sc_proto::Have { hash, link: None })
	};
	let entry = |path: &str| FileEntryT {
		path: path.into(),
		hash: vec![1; 32],
		size: 1,
		..Default::default()
	};
	let refused = |msgs: Vec<WsMsg>| -> Vec<String> {
		msgs.into_iter()
			.filter_map(|m| match m {
				WsMsg::Done { path, error: Some(_) } => Some(path),
				_ => None,
			})
			.collect()
	};

	let paths = [".git/config", ".env", "../x", "src/a"].map(String::from).to_vec();
	let got = answers_after(&send, &mut answers, WsMsg::Get { paths });
	assert!(
		got.iter()
			.any(|m| matches!(m, WsMsg::Blob { path, .. } if path == "src/a"))
	);
	assert_eq!(refused(got), [".git/config", ".env", "../x"]);

	let puts = [
		WsMsg::Put {
			entry: entry(".git/hooks/pre-commit"),
			expect: None,
			keep_as: None,
			bin: false,
		},
		WsMsg::Put {
			entry: entry("src/new"),
			expect: None,
			keep_as: Some(".git/x".into()),
			bin: false,
		},
		WsMsg::Put {
			entry: entry(".env"),
			expect: have(".env"),
			keep_as: None,
			bin: false,
		},
		WsMsg::Remove {
			path: ".git/HEAD".into(),
			expect: have(".git/HEAD").unwrap(),
		},
		WsMsg::Remove {
			path: ".env".into(),
			expect: have(".env").unwrap(),
		},
		WsMsg::Blob {
			path: "src/a".into(),
			offset: 0,
			data: b"x".to_vec(),
			last: true,
		},
	];
	for m in puts {
		let got = answers_after(&send, &mut answers, m);
		assert_eq!(refused(got).len(), 1);
	}
	// A listed file kept aside onto an ignored one, and an ignored one written as new: both land nowhere.
	for (path, keep_as, expect) in [("src/a", Some(".env"), have("src/a")), (".env", None, None)] {
		let entry = FileEntryT {
			path: path.into(),
			hash: <sha2::Sha256 as sha2::Digest>::digest(b"new").to_vec(),
			size: 3,
			..Default::default()
		};
		let keep_as = keep_as.map(String::from);
		let put = WsMsg::Put {
			entry,
			expect,
			keep_as,
			bin: false,
		};
		assert!(answers_after(&send, &mut answers, put).is_empty());
		let blob = WsMsg::Blob {
			path: path.into(),
			offset: 0,
			data: b"new".to_vec(),
			last: true,
		};
		assert_eq!(refused(answers_after(&send, &mut answers, blob)), [path]);
	}
	// Frames from another node for this pass go nowhere.
	send(
		"c",
		WsMsg::Get {
			paths: vec!["src/a".into()],
		},
	);
	assert!(answers().is_empty());
	for (rel, text) in [
		(".env", "TOKEN=1"),
		(".git/HEAD", "ref: refs/heads/main\n"),
		("src/a", "a"),
	] {
		assert_eq!(fs::read_to_string(proj.join(rel)).unwrap(), text, "{rel}");
	}
	assert!(!proj.join(".git/hooks").exists() && !proj.join("src/new").exists());
}

type FileEntryT = sc_proto::FileEntry;

fn answers_after(send: &dyn Fn(&str, WsMsg), answers: &mut dyn FnMut() -> Vec<WsMsg>, m: WsMsg) -> Vec<WsMsg> {
	send("a", m);
	answers()
}

#[test]
fn losing_the_right_ends_every_served_frame_and_drops_partial_files() {
	let dir = tempfile::tempdir().unwrap();
	let home = fs::canonicalize(dir.path()).unwrap();
	let (tx, mut rx) = mpsc::channel(256);
	let mut b = Workspaces::new("b", Paths::from_home(&home.join("sc-b")), tx);
	b.home = Some(home.clone());
	let proj = home.join("proj");
	fs::create_dir_all(&proj).unwrap();
	fs::write(proj.join("file"), b"original").unwrap();
	let key = root::local(&proj, &home, &[]).unwrap().key;
	let mut cfg = Config::default();
	cfg.workspace.folders = vec!["~".into()];
	let pass = MsgId::random();
	let send = |msg: WsMsg, may| b.deliver(&cfg, "a", WorkspaceFrame { pass, msg }, may);

	send(
		WsMsg::Open {
			key,
			path: "~/proj".into(),
			one_way: false,
			from_path: String::new(),
		},
		true,
	);
	assert!(matches!(rx.try_recv().unwrap().1.msg, WsMsg::Files { .. }));
	let replacement = FileEntryT {
		path: "file".into(),
		hash: <sha2::Sha256 as sha2::Digest>::digest(b"replacement").to_vec(),
		size: 11,
		..Default::default()
	};
	let expect = Some(sc_proto::Have {
		hash: <sha2::Sha256 as sha2::Digest>::digest(b"original").to_vec(),
		link: None,
	});
	send(
		WsMsg::Put {
			entry: replacement.clone(),
			expect: expect.clone(),
			keep_as: None,
			bin: false,
		},
		true,
	);
	send(
		WsMsg::Blob {
			path: "file".into(),
			offset: 0,
			data: b"repl".to_vec(),
			last: false,
		},
		true,
	);

	send(
		WsMsg::Put {
			entry: replacement,
			expect,
			keep_as: None,
			bin: false,
		},
		false,
	);
	let WsMsg::Refused { reason } = rx.try_recv().unwrap().1.msg else {
		panic!("expected Refused for Put");
	};
	assert_eq!(
		reason,
		"b does not share workspaces with a: on b run: shared-compute peer allow a +workspace"
	);
	send(
		WsMsg::Get {
			paths: vec!["file".into()],
		},
		false,
	);
	let WsMsg::Refused { reason } = rx.try_recv().unwrap().1.msg else {
		panic!("expected Refused for Get");
	};
	assert_eq!(
		reason,
		"b does not share workspaces with a: on b run: shared-compute peer allow a +workspace"
	);
	send(
		WsMsg::Blob {
			path: "file".into(),
			offset: 4,
			data: b"acement".to_vec(),
			last: true,
		},
		true,
	);
	assert!(rx.try_recv().is_err());
	assert_eq!(fs::read(proj.join("file")).unwrap(), b"original");
}

#[tokio::test]
async fn refused_reason_is_clean_and_quoted_in_the_report() {
	let dir = tempfile::tempdir().unwrap();
	let home = fs::canonicalize(dir.path()).unwrap();
	let proj = home.join("proj");
	fs::create_dir_all(&proj).unwrap();
	let (tx, mut rx) = mpsc::channel(16);
	let mut ws = Workspaces::new("a", Paths::from_home(&home.join("sc-a")), tx);
	ws.home = Some(home.clone());
	let ws = Arc::new(ws);
	let cfg = Config::default();
	let req = Request {
		peer: "b".into(),
		folder: root::local(&proj, &home, &[]).unwrap(),
		far: "~/proj".into(),
		one_way: false,
		mode: Mode::Status,
	};
	let run = {
		let ws = ws.clone();
		tokio::spawn(async move { ws.pass(&cfg, &req).await })
	};
	let (_, open) = rx.recv().await.unwrap();
	ws.answer(
		"b",
		WorkspaceFrame {
			pass: open.pass,
			msg: WsMsg::Refused {
				reason: "bad\n\u{202e}\u{200b}reason".into(),
			},
		},
	);
	let report = run.await.unwrap();
	assert_eq!(report.error.as_deref(), Some("the far node refused: \"bad reason\""));
}

#[tokio::test]
async fn per_file_error_is_quoted_as_far_node_text() {
	let dir = tempfile::tempdir().unwrap();
	let home = fs::canonicalize(dir.path()).unwrap();
	let proj = home.join("proj");
	fs::create_dir_all(&proj).unwrap();
	fs::write(proj.join("file"), "here").unwrap();
	let (tx, mut rx) = mpsc::channel(16);
	let mut ws = Workspaces::new("a", Paths::from_home(&home.join("sc-a")), tx);
	ws.home = Some(home.clone());
	let ws = Arc::new(ws);
	let cfg = Config::default();
	let req = Request {
		peer: "b".into(),
		folder: root::local(&proj, &home, &[]).unwrap(),
		far: "~/proj".into(),
		one_way: false,
		mode: Mode::Pass,
	};
	let run = {
		let ws = ws.clone();
		tokio::spawn(async move { ws.pass(&cfg, &req).await })
	};
	let (_, open) = rx.recv().await.unwrap();
	ws.answer(
		"b",
		WorkspaceFrame {
			pass: open.pass,
			msg: WsMsg::Files {
				files: Vec::new(),
				parts: 0,
				skipped: Vec::new(),
				head: None,
			},
		},
	);
	let (_, put) = rx.recv().await.unwrap();
	let WsMsg::Put { entry, .. } = put.msg else {
		panic!("expected Put, got {:?}", put.msg);
	};
	ws.answer(
		"b",
		WorkspaceFrame {
			pass: open.pass,
			msg: WsMsg::Done {
				path: entry.path,
				error: Some("bad\n\u{202e}\u{200b}write".into()),
			},
		},
	);
	let report = run.await.unwrap();
	assert_eq!(report.failed, ["file: the far node reported an error: \"bad write\""]);
}

#[tokio::test(flavor = "multi_thread")]
async fn two_clones_of_one_project_keep_their_own_base() {
	let t = Two::new(true);
	let origin = "[remote \"origin\"]\n\turl = https://example.org/alice/app.git\n";
	for (i, dir) in [(0, "proj"), (0, "clone"), (1, "proj")] {
		t.write(i, &format!("{dir}/.git/config"), origin);
	}
	t.write(0, "proj/f", "f");
	t.write(1, "proj/f", "f");
	assert!(t.pass(Mode::Pass, false).await.done);
	// The clone never held f: what b holds is new to it, not a file it removed.
	let r = t.pass_at("clone", "~/proj", Mode::Status, false).await;
	assert_eq!((r.error, r.pull, r.remove_there), (None, vec!["f".to_string()], vec![]));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_pull_of_more_than_the_answer_cap_lands_whole() {
	let t = Two::new(true);
	let big = "x".repeat(256 << 10);
	t.write(0, "proj/here", "h");
	for i in 0..64 {
		t.write(1, &format!("proj/{i}"), &big);
	}
	let r = t.pass(Mode::Pass, false).await;
	assert_eq!(
		(r.error.as_deref(), r.failed.len(), r.pull.len()),
		(None, 0, 64),
		"{:?}",
		r.failed.first()
	);
	assert_eq!(t.read(0, "proj/63").map(|s| s.len()), Some(256 << 10));
}

#[tokio::test(flavor = "multi_thread")]
async fn status_and_sync_take_the_far_path_and_direction_of_a_mirror() {
	let t = Two::new(true);
	t.write(0, "proj/f", "f");
	let folder = root::local(&t.homes[0].join("proj"), &t.homes[0], &[]).unwrap();
	assert_eq!(
		(
			t.a.request(&folder, "b", Mode::Status).far.as_str(),
			folder.rel.as_str()
		),
		("~/proj", "~/proj")
	);
	let m = MirrorInfo {
		node: "b".into(),
		root: folder.root.display().to_string(),
		far: "~/elsewhere".into(),
		one_way: true,
		..Default::default()
	};
	store::save_mirrors(&t.a.paths, &[m]).unwrap();
	let r = t.a.request(&folder, "b", Mode::Status);
	assert_eq!((r.far.as_str(), r.one_way), ("~/elsewhere", true));
	assert_eq!(
		t.a.request(&folder, "c", Mode::Status).far,
		"~/proj",
		"only for the mirror's peer"
	);
}

#[tokio::test(flavor = "multi_thread")]
async fn opens_count_before_the_right() {
	let t = Two::new(false);
	t.write(0, "proj/f", "f");
	for _ in 0..OPENS_PER_MINUTE {
		let e = t.pass(Mode::Status, false).await.error.unwrap();
		assert!(e.contains("does not share workspaces with a"), "{e}");
	}
	let e = t.pass(Mode::Status, false).await.error.unwrap();
	assert!(e.contains("too many passes this minute"), "{e}");
}

/// One node `n` with its own home folder and these folders: `listed/proj`, `other/proj`, `.hid/proj`.
fn lone() -> (
	tempfile::TempDir,
	Workspaces,
	PathBuf,
	mpsc::Receiver<(String, WorkspaceFrame)>,
) {
	let dir = tempfile::tempdir().unwrap();
	let home = fs::canonicalize(dir.path()).unwrap();
	let (tx, rx) = mpsc::channel(64);
	let mut ws = Workspaces::new("n", Paths::from_home(&home.join("sc-n")), tx);
	ws.home = Some(home.clone());
	for d in ["listed/proj", "other/proj", ".hid/proj"] {
		fs::create_dir_all(home.join(d)).unwrap();
	}
	(dir, ws, home, rx)
}

fn folders(list: &[&str]) -> Config {
	let mut cfg = Config::default();
	cfg.workspace.folders = list.iter().map(|s| s.to_string()).collect();
	cfg
}

#[test]
fn the_starting_side_takes_only_folders_in_the_list() {
	let (_d, ws, home, _rx) = lone();
	let at = |cfg: &Config, p: &str| ws.folder(cfg, home.join(p).to_str().unwrap()).map(|f| f.rel);
	let e = at(&folders(&[]), "listed/proj").unwrap_err().to_string();
	assert!(
		e.contains("~/listed/proj is not in this node's workspace folders (none)")
			&& e.contains("on n run: shared-compute config set workspace.folders '[\"~/listed\"]'"),
		"{e}"
	);
	let cfg = folders(&["~/listed"]);
	assert_eq!(at(&cfg, "listed/proj").unwrap(), "~/listed/proj");
	assert!(at(&cfg, "other/proj").unwrap_err().to_string().contains("(~/listed)"));
	// Entries that are relative, empty or missing share nothing.
	for bad in [
		"listed",
		"",
		"~listed",
		"~/missing",
		"~/",
		"~//",
		"~//listed",
		"~/listed//proj",
		"~/../",
	] {
		assert!(at(&folders(&[bad]), "listed/proj").is_err(), "{bad:?}");
	}
	// A folder below the top one, with or without a `/` at its end.
	for good in ["~/listed/proj", "~/listed/proj/", "~/listed/"] {
		assert!(at(&folders(&[good]), "listed/proj").is_ok(), "{good:?}");
	}
	let abs = home.join("other").display().to_string();
	assert!(at(&folders(&[&abs]), "other/proj").is_ok());
	// The list does not widen the fixed refusals.
	let all = folders(&["~"]);
	assert!(at(&all, "other/proj").is_ok());
	let e = at(&all, ".hid/proj").unwrap_err().to_string();
	assert!(e.contains("hidden folder"), "{e}");
	let e = at(&folders(&["~/.hid"]), ".hid/proj").unwrap_err().to_string();
	assert!(e.contains("hidden folder"), "{e}");
}

#[cfg(unix)]
#[test]
fn a_symlink_out_of_the_list_is_refused_on_the_starting_side() {
	let (_d, ws, home, _rx) = lone();
	std::os::unix::fs::symlink(home.join("other/proj"), home.join("listed/link")).unwrap();
	let e = ws
		.folder(&folders(&["~/listed"]), home.join("listed/link").to_str().unwrap())
		.unwrap_err()
		.to_string();
	assert!(
		e.contains("~/other/proj is not in this node's workspace folders"),
		"{e}"
	);
	// A list entry that is a symlink counts by where it leads.
	std::os::unix::fs::symlink(home.join("other"), home.join("listed/out")).unwrap();
	let cfg = folders(&["~/listed/out"]);
	assert!(ws.folder(&cfg, home.join("other/proj").to_str().unwrap()).is_ok());
	assert!(ws.folder(&cfg, home.join("listed/proj").to_str().unwrap()).is_err());
}

#[test]
fn the_serving_side_refuses_folders_outside_its_list() {
	let (_d, ws, home, mut rx) = lone();
	let mut ask = |cfg: &Config, path: &str| {
		let key = root::local(&home.join(path.trim_start_matches("~/")), &home, &[])
			.map(|f| f.key)
			.unwrap_or_else(|_| path.into());
		let pass = MsgId::random();
		let open = WsMsg::Open {
			key,
			path: path.into(),
			one_way: false,
			from_path: String::new(),
		};
		ws.deliver(cfg, "p", WorkspaceFrame { pass, msg: open }, true);
		rx.try_recv().unwrap().1.msg
	};
	let refused = |m: WsMsg| match m {
		WsMsg::Refused { reason } => reason,
		other => panic!("expected a refusal, got {other:?}"),
	};
	let r = refused(ask(&folders(&[]), "~/listed/proj"));
	assert!(
		r.contains("workspace folders (none)") && r.contains("config set workspace.folders"),
		"{r}"
	);
	let cfg = folders(&["~/listed"]);
	assert!(refused(ask(&cfg, "~/other/proj")).contains("workspace folders (~/listed)"));
	assert!(matches!(ask(&cfg, "~/listed/proj"), WsMsg::Files { .. }));
	assert!(refused(ask(&folders(&["~"]), "~/.hid/proj")).contains("hidden"));
}

#[test]
fn a_folder_taken_off_the_list_ends_its_open_passes() {
	let (_d, ws, home, mut rx) = lone();
	let key = root::local(&home.join("listed/proj"), &home, &[]).unwrap().key;
	let pass = MsgId::random();
	let get = || WsMsg::Get { paths: vec![] };
	let mut ask = |cfg: &Config, msg: WsMsg| {
		ws.deliver(cfg, "p", WorkspaceFrame { pass, msg }, true);
		rx.try_recv().map(|f| f.1.msg)
	};
	let open = WsMsg::Open {
		key,
		path: "~/listed/proj".into(),
		one_way: false,
		from_path: String::new(),
	};
	assert!(matches!(ask(&folders(&["~/listed"]), open), Ok(WsMsg::Files { .. })));
	// The list is read from the config of each frame: the same node, the list changed by a reload.
	let Ok(WsMsg::Refused { reason }) = ask(&folders(&["~/other"]), get()) else {
		panic!("expected a refusal")
	};
	assert!(reason.contains("workspace folders (~/other)"), "{reason}");
	assert!(
		ask(&folders(&["~/listed"]), get()).is_err(),
		"the pass is gone, also with the folder back in the list"
	);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_mirror_whose_folder_left_the_list_stops_and_says_why() {
	let (_d, ws, home, _rx) = lone();
	let root = home.join("listed/proj").display().to_string();
	let m = MirrorInfo {
		node: "p".into(),
		project: "~/listed/proj".into(),
		root,
		far: "~/listed/proj".into(),
		..Default::default()
	};
	// The list is read from the config of each request: the same node, the list changed.
	assert!(ws.folder(&folders(&["~/listed"]), &m.root).is_ok());
	let rep = ws.mirror_pass(&folders(&["~/other"]), &m).await.unwrap();
	let e = rep.error.unwrap_or_default();
	assert!(e.contains("is not in this node's workspace folders (~/other)"), "{e}");
	assert!(
		!e.contains(&home.display().to_string()),
		"no home path in the text: {e}"
	);
	// It can still be removed.
	store::save_mirrors(&ws.paths, std::slice::from_ref(&m)).unwrap();
	assert!(ws.unmirror(&folders(&["~/other"]), &m.root, "p").unwrap());
	assert!(!ws.unmirror(&folders(&["~/other"]), &m.root, "p").unwrap());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_one_way_mirror_never_carries_git_to_the_reading_machine() {
	let t = Two::new(true);
	t.write(0, "proj/f", "a");
	t.write(0, "proj/.git/config", "[core]\n\tbare = false\n");
	t.write(0, "proj/.git/HEAD", "ref: refs/heads/main\n");
	t.write(0, "proj/sub/.git/config", "[core]\n");
	t.write(1, "proj/.git/hooks/post-checkout", "b's own hook");
	let r = t.pass(Mode::Pass, true).await;
	assert_eq!((r.error.as_deref(), r.failed.len()), (None, 0), "{r:?}");
	assert_eq!(t.read(1, "proj/f").as_deref(), Some("a"));
	for p in ["proj/.git/config", "proj/.git/HEAD", "proj/sub/.git/config"] {
		assert_eq!(t.read(1, p), None, "{p} stays on the source");
	}
	assert_eq!(
		t.read(1, "proj/.git/hooks/post-checkout").as_deref(),
		Some("b's own hook"),
		"the replica's own .git is not removed either"
	);
}
