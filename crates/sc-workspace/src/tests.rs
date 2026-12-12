//! Two nodes in one process, each with its own home folder, their frames carried by two threads as the daemon's
//! worker carries them.

use super::*;
use sc_config::Config;
use std::fs;

struct Two {
	_dir: tempfile::TempDir,
	a: Arc<Workspaces>,
	homes: [PathBuf; 2],
	cfg: Config,
}

impl Two {
	/// Nodes `a` and `b`; `b` takes passes from `a` only when `may`.
	fn new(may: bool) -> Self {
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
		let cfg = Config::default();
		// What a sends reaches b, and the other way round.
		for (to, from, mut rx, ok) in [(b.clone(), "a", ra, may), (a.clone(), "b", rb, true)] {
			let cfg = cfg.clone();
			std::thread::spawn(move || {
				while let Some((_, f)) = rx.blocking_recv() {
					to.deliver(&cfg, from, f, ok);
				}
			});
		}
		Self {
			_dir: dir,
			a,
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
		let own = vec![self.homes[0].join("own")];
		let folder = root::local(&self.homes[0].join("proj"), &self.homes[0], &own).unwrap();
		let req = Request {
			peer: "b".into(),
			far: folder.rel.clone(),
			folder,
			one_way,
			mode,
		};
		self.a.pass(&self.cfg, &req).await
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
