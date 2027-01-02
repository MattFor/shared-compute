use super::*;
use base64::Engine;
use sc_config::Config;

struct Here {
	tmp: tempfile::TempDir,
	cfg: Live,
	copies: Arc<Copies>,
	job: JobId,
	events: mpsc::Sender<JobEvent>,
	said: mpsc::Receiver<JobEvent>,
	/// What the origin has to send to a node.
	frames: mpsc::UnboundedReceiver<JobFrame>,
}

fn here(max_mb: u64) -> Here {
	let tmp = tempfile::tempdir().unwrap();
	let mut cfg = Config::default();
	(cfg.jobs.checkpoint_max_mb, cfg.jobs.detach_min_free_gb) = (max_mb, 0);
	let cfg = Live::new(Arc::new(cfg));
	let (tx, mut rx) = mpsc::channel::<(String, JobFrame)>(1_000);
	let (out, frames) = mpsc::unbounded_channel();
	tokio::spawn(async move {
		while let Some((_, f)) = rx.recv().await {
			let _ = out.send(f);
		}
	});
	let (events, said) = mpsc::channel(100);
	Here {
		copies: Arc::new(Copies::new(tmp.path().join("copies"), cfg.clone(), tx.into())),
		tmp,
		cfg,
		job: JobId::random(),
		events,
		said,
		frames,
	}
}

impl Here {
	/// One run here that does `f` in its folder and exits with `code`.
	async fn run(&self, code: i32, f: impl FnOnce(&Path)) {
		let (out, mut rx) = self.copies.begin_here(self.job, "a", &self.events);
		let held = self.copies.store(self.job).size();
		let folder = begin(&self.tmp.path().join("ws"), (self.job, held), &out, &mut rx, 1024).await;
		let folder = folder.unwrap();
		f(&Folder::now(&folder.root));
		let pace = Pace {
			cfg: self.cfg.clone(),
			origin: "a".into(),
			reachable: None,
		};
		let root = folder.root.clone();
		Saving::start(folder, out, rx, pace).end(Some(code)).await;
		assert!(!root.exists());
	}

	fn held(&self) -> Vec<String> {
		let list = self.copies.store(self.job).list();
		list.into_iter().map(|f| f.path).collect()
	}

	fn contents(&self) -> usize {
		fs::read_dir(self.copies.store(self.job).files()).unwrap().count()
	}

	fn log(&mut self) -> String {
		let mut all = String::new();
		while let Ok(JobEvent::Output { data_b64, .. }) = self.said.try_recv() {
			let b = base64::engine::general_purpose::STANDARD.decode(data_b64).unwrap();
			all.push_str(&String::from_utf8(b).unwrap());
		}
		all
	}

	async fn answer(&mut self) -> Saved {
		let f = tokio::time::timeout(Duration::from_secs(60), self.frames.recv()).await;
		match f.unwrap().unwrap().msg {
			JobMsg::Checkpoint(m) => m,
			other => panic!("{other:?}"),
		}
	}
}

fn entry(path: &str, data: &[u8]) -> FileEntry {
	FileEntry {
		path: path.into(),
		hash: Sha256::digest(data).to_vec(),
		size: data.len() as u64,
		mode: 0o644,
		link: None,
	}
}

fn list(n: u32, files: Vec<FileEntry>) -> Saved {
	Saved::List {
		n,
		part: 0,
		files,
		more: false,
	}
}

#[tokio::test]
async fn the_next_run_finds_what_the_last_one_saved() {
	let mut h = here(1024);
	let big = vec![7u8; 9 << 20];
	h.run(1, |d| {
		fs::create_dir(d.join("sub")).unwrap();
		fs::write(d.join("sub/big"), &big).unwrap();
		fs::write(d.join("empty"), "").unwrap();
		fs::write(d.join("step"), "1").unwrap();
		os::symlink("step", &d.join("latest")).unwrap();
	})
	.await;
	assert_eq!(h.held(), ["empty", "latest", "step", "sub/big"]);
	assert_eq!(h.contents(), 3);
	h.run(1, |d| {
		assert_eq!(fs::read(d.join("sub/big")).unwrap(), big);
		assert_eq!(fs::read(d.join("empty")).unwrap(), b"");
		assert_eq!(fs::read_to_string(d.join("latest")).unwrap(), "1");
		fs::write(d.join("new"), "2").unwrap();
		fs::rename(d.join("new"), d.join("step")).unwrap();
		fs::remove_file(d.join("sub/big")).unwrap();
	})
	.await;
	assert_eq!(h.held(), ["empty", "latest", "step"]);
	assert_eq!(h.contents(), 2, "old contents go");
	// A run that ends well saves nothing more.
	h.run(0, |d| {
		assert_eq!(fs::read_to_string(d.join("step")).unwrap(), "2");
		fs::remove_file(d.join("step")).unwrap();
	})
	.await;
	assert_eq!(h.held(), ["empty", "latest", "step"]);
	assert_eq!(h.log(), "");
}

#[tokio::test]
async fn a_transfer_that_breaks_leaves_the_copy_before() {
	let mut h = here(1024);
	h.run(1, |d| fs::write(d.join("step"), "1").unwrap()).await;
	h.copies.begin(h.job, "b", &h.events);
	let (one, two) = (entry("step", b"2"), entry("other", b"22"));
	assert!(h.copies.take("b", h.job, list(5, vec![one.clone(), two.clone()])));
	let Saved::Ask { pieces } = h.answer().await else {
		panic!()
	};
	assert_eq!(pieces.len(), 2);
	for p in &pieces {
		// The last contents are not the ones that were announced.
		let good = if p.hash == one.hash {
			b"2".to_vec()
		} else {
			b"22".to_vec()
		};
		let data = if p == &pieces[1] { vec![b'x'; good.len()] } else { good };
		let m = Saved::Data {
			hash: p.hash.clone(),
			offset: 0,
			data,
		};
		assert!(h.copies.take("b", h.job, m));
	}
	assert!(matches!(h.answer().await, Saved::Refused { n: 5, .. }));
	let store = h.copies.store(h.job);
	assert_eq!(
		store.list(),
		[FileEntry {
			mode: store.list()[0].mode,
			..entry("step", b"1")
		}]
	);
	let old = store.files().join(hex::encode(Sha256::digest(b"1")));
	assert_eq!(fs::read(old).unwrap(), b"1");

	// The next turn asks only for what is missing, and takes the place of the old copy.
	assert!(h.copies.take("b", h.job, list(6, vec![one, two])));
	let Saved::Ask { pieces: again } = h.answer().await else {
		panic!()
	};
	assert_eq!(again.len(), 1);
	assert_eq!(again[0].hash, pieces[1].hash);
	let data = if again[0].len == 1 {
		b"2".to_vec()
	} else {
		b"22".to_vec()
	};
	let m = Saved::Data {
		hash: again[0].hash.clone(),
		offset: 0,
		data,
	};
	assert!(h.copies.take("b", h.job, m));
	assert_eq!(h.answer().await, Saved::Kept { n: 6 });
	assert_eq!(h.held(), ["step", "other"]);
	assert_eq!(h.contents(), 2);
}

#[tokio::test]
async fn only_the_node_of_the_current_run_changes_a_copy() {
	let mut h = here(1024);
	h.run(1, |d| fs::write(d.join("step"), "1").unwrap()).await;
	h.copies.begin(h.job, "b", &h.events);
	assert!(!h.copies.take("c", h.job, Saved::Want));
	assert!(!h.copies.take("b", JobId::random(), Saved::Want));
	// The run on `b` is given up while its copy is on the way.
	let new = entry("step", b"2");
	assert!(h.copies.take("b", h.job, list(1, vec![new.clone()])));
	assert!(matches!(h.answer().await, Saved::Ask { .. }));
	let to = lock(&h.copies.runs).1[&h.job].to.clone();
	h.copies.begin(h.job, "d", &h.events);
	assert!(!h.copies.take("b", h.job, Saved::Want));
	let m = Saved::Data {
		hash: new.hash,
		offset: 0,
		data: b"2".to_vec(),
	};
	to.send(m).await.unwrap();
	to.closed().await;
	let old = h.copies.store(h.job).list();
	assert_eq!(old[0].hash, Sha256::digest(b"1").to_vec());
}

#[tokio::test]
async fn past_a_limit_the_older_copy_stays_and_the_log_says_so() {
	let mut h = here(1);
	h.run(1, |d| fs::write(d.join("step"), "1").unwrap()).await;
	h.run(1, |d| fs::write(d.join("big"), vec![1; 2 << 20]).unwrap()).await;
	assert_eq!(h.held(), ["step"]);
	let log = h.log();
	assert!(log.contains("is past 1 MB (jobs.checkpoint_max_mb)"), "{log}");
	// The origin has a limit of its own, whatever the other node allows.
	h.copies.begin(h.job, "b", &h.events);
	let big = FileEntry {
		size: 3 << 20,
		..entry("big", b"")
	};
	assert!(h.copies.take("b", h.job, list(1, vec![big.clone()])));
	assert!(matches!(h.answer().await, Saved::Refused { n: 1, .. }));
	let t = Instant::now();
	assert!(h.copies.take("b", h.job, list(2, vec![big])));
	assert!(matches!(h.answer().await, Saved::Refused { n: 2, .. }));
	assert!(
		t.elapsed() > LISTS / 2,
		"a node sends a list now and then, not as fast as it can"
	);
	let log = h.log();
	assert_eq!(log.lines().count(), 1, "{log}");
	assert!(log.contains("its 3 MB are past 1 MB"), "{log}");
	assert_eq!(h.held(), ["step"]);
}

#[test]
fn a_copy_has_only_paths_and_links_that_stay_inside() {
	let link = |path: &str, to: &str| FileEntry {
		path: path.into(),
		link: Some(to.into()),
		..Default::default()
	};
	let ok = [entry("a/b", b"1"), link("a/c", "../d")];
	check(&ok, 1).unwrap();
	for bad in [
		vec![entry("../a", b"1")],
		vec![entry("/a", b"1")],
		vec![link("a", "../b")],
		vec![link("a", "/b")],
		vec![entry("a", b"1"), entry("a", b"2")],
		vec![FileEntry {
			hash: vec![1],
			..entry("a", b"1")
		}],
		vec![entry("a", b""); MAX_FILES + 1],
	] {
		check(&bad, 1).unwrap_err();
	}
}

#[tokio::test]
async fn a_link_out_of_the_folder_costs_the_new_copy() {
	let mut h = here(1);
	h.run(1, |d| fs::write(d.join("step"), "1").unwrap()).await;
	h.run(1, |d| os::symlink("/etc/passwd", &d.join("x")).unwrap()).await;
	assert_eq!(h.held(), ["step"]);
	assert!(h.log().contains("refused link"));
}

#[tokio::test]
async fn a_damaged_copy_is_none() {
	let mut h = here(1);
	h.run(1, |d| fs::write(d.join("step"), "1").unwrap()).await;
	let file = h.copies.store(h.job).files().join(hex::encode(Sha256::digest(b"1")));
	fs::write(file, "x").unwrap();
	h.run(1, |d| {
		assert_eq!(fs::read_dir(d).unwrap().count(), 0);
		fs::write(d.join("step"), "1").unwrap();
	})
	.await;
	assert!(h.log().contains("this run starts from nothing"));
	// The same contents again: they come anew.
	h.run(0, |d| assert_eq!(fs::read(d.join("step")).unwrap(), b"1")).await;
}

#[test]
fn what_was_set_aside_outlives_the_file() {
	let tmp = tempfile::tempdir().unwrap();
	let mut f = Folder::new(tmp.path().join("f")).unwrap();
	let step = Folder::now(&f.root).join("step");
	fs::write(&step, "1").unwrap();
	let files = f.take(1).unwrap().unwrap();
	fs::remove_file(&step).unwrap();
	let piece = Piece {
		hash: files[0].hash.clone(),
		offset: 0,
		len: 1,
	};
	let sent = serve(&f.root.join(OUT), &[piece]);
	assert!(matches!(&sent[..], [Saved::Data { data, .. }] if data == b"1"));
	// The folder itself is gone: no copy, not an empty one.
	f.kept = Some(files);
	fs::remove_dir(Folder::now(&f.root)).unwrap();
	f.take(1).unwrap_err();
}

#[tokio::test]
async fn a_copy_for_another_job_is_its_own() {
	let h = here(1);
	h.run(1, |d| fs::write(d.join("step"), "1").unwrap()).await;
	let (a, b) = (h.copies.store(h.job), h.copies.store(JobId::random()));
	a.copy_to(&b).unwrap();
	fs::remove_dir_all(&a.0).unwrap();
	assert_eq!(b.list()[0].path, "step");
	assert_eq!(fs::read_dir(b.files()).unwrap().count(), 1);
	a.copy_to(&b).unwrap_err();
}

/// A sandboxed job has fewer rights than the daemon that reads its folder.
#[test]
fn a_folder_swapped_for_a_link_leads_nowhere() {
	let tmp = tempfile::tempdir().unwrap();
	let (secret, mut f) = (tmp.path().join("secret"), Folder::new(tmp.path().join("f")).unwrap());
	fs::create_dir(&secret).unwrap();
	fs::write(secret.join("x"), "key").unwrap();
	let now = Folder::now(&f.root);
	let (a, away) = (now.join("a"), tmp.path().join("away"));
	fs::create_dir(&a).unwrap();
	fs::write(a.join("x"), "1").unwrap();
	let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
	let swaps = {
		let (stop, a, away, secret) = (stop.clone(), a.clone(), away.clone(), secret.clone());
		std::thread::spawn(move || {
			while !stop.load(std::sync::atomic::Ordering::Relaxed) {
				fs::rename(&a, &away).unwrap();
				os::symlink(secret.to_str().unwrap(), &a).unwrap();
				fs::remove_file(&a).unwrap();
				fs::rename(&away, &a).unwrap();
			}
		})
	};
	let bad = Sha256::digest(b"key").to_vec();
	let mut whole = 0;
	for _ in 0..3_000 {
		f.hashes.clear();
		if let Ok(Some(files)) = f.take(1) {
			assert!(files.iter().all(|e| e.hash != bad), "{files:?}");
			whole += u32::from(files.iter().any(|e| e.path == "a/x"));
		}
		assert!(!f.root.join(OUT).join(hex::encode(&bad)).exists());
		f.clear();
	}
	stop.store(true, std::sync::atomic::Ordering::Relaxed);
	swaps.join().unwrap();
	assert!(whole > 0);
}

#[tokio::test]
async fn trouble_here_says_nothing_of_the_copy_at_the_origin() {
	let tmp = tempfile::tempdir().unwrap();
	let f = Folder::new(tmp.path().join("f")).unwrap();
	let out = f.root.join(OUT);
	let ((to_origin, mut asked), (to_run, mut rx)) = (mpsc::channel(9), mpsc::channel(9));
	let run = tokio::spawn(async move { restore(f, &Out::Near(to_origin), &mut rx, 1).await.map(|_| ()) });
	assert_eq!(asked.recv().await, Some(Saved::Want));
	let step = entry("step", b"1");
	to_run.send(list(0, vec![step.clone()])).await.unwrap();
	assert!(matches!(asked.recv().await, Some(Saved::Ask { .. })));
	// As a full disk does: nothing can be written there.
	fs::remove_dir(out).unwrap();
	let data = Saved::Data {
		hash: step.hash,
		offset: 0,
		data: b"1".to_vec(),
	};
	to_run.send(data).await.unwrap();
	run.await.unwrap().unwrap_err();
	assert_eq!(asked.recv().await, None, "no word against the copy");

	// Nor does that word cost a copy that is sound.
	let mut h = here(1);
	h.run(1, |d| fs::write(d.join("step"), "1").unwrap()).await;
	h.copies.begin(h.job, "b", &h.events);
	let why = "it does not read".to_string();
	assert!(h.copies.take("b", h.job, Saved::Refused { n: 0, why }));
	assert!(h.copies.take("b", h.job, Saved::Want));
	assert!(matches!(h.answer().await, Saved::List { n: 0, files, .. } if files.len() == 1));
	assert_eq!(h.log(), "");
}

#[test]
fn a_file_that_does_not_read_never_makes_an_unknown_copy_smaller() {
	if os::is_root() {
		eprintln!("skipped: root reads every file");
		return;
	}
	let tmp = tempfile::tempdir().unwrap();
	let mut f = Folder::new(tmp.path().join("f")).unwrap();
	let (step, other) = (Folder::now(&f.root).join("step"), Folder::now(&f.root).join("other"));
	fs::write(&step, "1").unwrap();
	let first = f.take(1).unwrap().unwrap();
	fs::write(&step, "22").unwrap();
	sc_config::set_mode(&step, 0).unwrap();
	fs::write(&other, "3").unwrap();
	// After a restart this daemon does not know what the origin has.
	let why = Folder::again(f.root.clone()).take(1).unwrap_err();
	assert!(why.contains("step changed while it was read"), "{why}");
	f.kept = Some(first.clone());
	let files = f.take(1).unwrap().unwrap();
	assert_eq!(files.iter().map(|f| &*f.path).collect::<Vec<_>>(), ["other", "step"]);
	assert_eq!(files[1], first[0], "the version before");
}

#[tokio::test]
async fn a_copy_leaves_the_free_space_that_the_config_asks_for() {
	let mut h = here(1);
	h.run(1, |d| fs::write(d.join("step"), "1").unwrap()).await;
	let mut cfg = Config::default();
	cfg.jobs.detach_min_free_gb = 1 << 30;
	h.cfg.set(Arc::new(cfg));
	h.run(1, |d| fs::write(d.join("step"), "2").unwrap()).await;
	let log = h.log();
	assert_eq!(log.matches("(jobs.detach_min_free_gb)").count(), 1, "{log}");
	// What is here already needs no room.
	h.run(1, |d| {
		assert_eq!(fs::read(d.join("step")).unwrap(), b"1");
		fs::rename(d.join("step"), d.join("moved")).unwrap();
	})
	.await;
	assert_eq!(h.held(), ["moved"]);
}
