use crate::{ANSWER_BYTES, Notes, check, project_key};
use sc_config::{NotesConfig, Paths};
use sc_proto::{Digest, MsgId, Note, NoteGone, NotesBody, SessionAddr};
use sc_store::Store;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;

struct Rng(u64);

impl Rng {
	fn next(&mut self) -> u64 {
		let mut x = self.0;
		x ^= x << 13;
		x ^= x >> 7;
		x ^= x << 17;
		self.0 = x;
		x
	}

	fn text(&mut self, n: usize) -> String {
		(0..n)
			.map(|_| char::from_u32((self.next() % 0x11_0000) as u32).unwrap_or('\u{fffd}'))
			.collect()
	}

	fn id(&mut self) -> MsgId {
		let mut bytes = [0; 16];
		for b in &mut bytes {
			*b = self.next() as u8;
		}
		MsgId(bytes)
	}
}

fn no_panic<T>(f: impl FnOnce() -> T) -> T {
	catch_unwind(AssertUnwindSafe(f)).unwrap_or_else(|_| panic!("notes reader panicked"))
}

fn note(id: MsgId, project: String, text: String, node: String, ts_ms: u64) -> Note {
	Note {
		id,
		project,
		text,
		node,
		session: Some(SessionAddr {
			node: "node".into(),
			agent: "agent".into(),
			id: "session".into(),
		}),
		ts_ms,
		signed: None,
	}
}

#[test]
fn note_checks_digests_and_answers_handle_hostile_values() {
	let mut rng = Rng(0x082e_fa98_ec4e_6c89);
	let dir = tempfile::tempdir().unwrap();
	let store = Arc::new(Store::open(&Paths::from_home(dir.path())).unwrap());
	let notes = Notes::new("node", store);
	let cfg = NotesConfig::default();
	let now = sc_proto::now_ms();
	for i in 0..96 {
		let project_len = (rng.next() % 700) as usize;
		let text_len = (rng.next() % 2500) as usize;
		let node_len = (rng.next() % 96) as usize;
		let n = note(
			rng.id(),
			rng.text(project_len),
			rng.text(text_len),
			rng.text(node_len),
			rng.next(),
		);
		let result = no_panic(|| check(&n, now));
		if result.is_ok() {
			assert!(n.text.len() <= sc_proto::NOTE_TEXT_MAX);
			assert!(sc_config::is_name(&n.node));
			assert!(n.ts_ms <= now.saturating_add(sc_proto::MAX_SKEW_MS));
		}
		let body = NotesBody {
			notes: vec![n],
			gone: vec![NoteGone {
				id: rng.id(),
				ts_ms: rng.next(),
				node: String::new(),
			}],
			digest: Some(Digest {
				notes: (0..i).map(|_| rng.id()).collect(),
				gone: (0..i).map(|_| rng.id()).collect(),
				..Default::default()
			}),
			..Default::default()
		};
		let _ = no_panic(|| notes.take(&cfg, &body, || true));
		let digest = body.digest.unwrap();
		for answer in no_panic(|| notes.answer(&digest)) {
			assert!(
				answer
					.notes
					.iter()
					.all(|n| !digest.notes.contains(&n.id) && !digest.gone.contains(&n.id))
			);
			let estimate: usize = answer
				.notes
				.iter()
				.map(|n| n.text.len() + n.project.len() + 512)
				.sum::<usize>()
				+ answer.gone.len() * 64;
			assert!(estimate <= ANSWER_BYTES);
		}
	}
	let huge = note(
		MsgId([0x42; 16]),
		"x".repeat(513),
		"x".repeat(sc_proto::NOTE_TEXT_MAX + 1),
		"node".into(),
		now,
	);
	assert!(no_panic(|| check(&huge, now)).is_err());
}

#[test]
fn hostile_git_files_and_commondir_paths_do_not_panic() {
	let mut rng = Rng(0x4528_21e6_38d0_1377);
	let dir = tempfile::tempdir().unwrap();
	let root = dir.path();
	for i in 0..64 {
		let project = root.join(format!("project-{i}"));
		std::fs::create_dir_all(&project).unwrap();
		std::fs::write(project.join(".git"), format!("gitdir: {}\n", rng.text(64))).unwrap();
		let _ = no_panic(|| project_key(&project, Some(root)));
		let worktree = root.join(format!("wt-{i}"));
		let gitdir = root.join(format!("git-{i}"));
		std::fs::create_dir_all(&gitdir).unwrap();
		std::fs::create_dir_all(&worktree).unwrap();
		std::fs::write(worktree.join(".git"), format!("gitdir: {}\n", gitdir.display())).unwrap();
		std::fs::write(gitdir.join("commondir"), rng.text(128)).unwrap();
		let _ = no_panic(|| project_key(&worktree, Some(root)));
	}
}
