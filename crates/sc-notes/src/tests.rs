use super::*;
use key::remote_key;
use sc_config::{GroupConfig, Paths, PeerConfig};
use sc_proto::{Identity, NodeInfo};

fn notes(me: &str) -> (tempfile::TempDir, Notes) {
	let d = tempfile::tempdir().unwrap();
	let store = Arc::new(Store::open(&Paths::from_home(d.path())).unwrap());
	(d, Notes::new(me, store))
}

fn note(id: u8, project: &str, ts_ms: u64) -> Note {
	Note {
		id: MsgId([id; 16]),
		project: project.into(),
		text: format!("fact {id}"),
		node: "b".into(),
		session: None,
		ts_ms,
		signed: None,
	}
}

fn ids(v: &[Note]) -> Vec<u8> {
	v.iter().map(|n| n.id.0[0]).collect()
}

fn body(notes: Vec<Note>) -> NotesBody {
	NotesBody {
		notes,
		..Default::default()
	}
}

#[test]
fn one_repository_gives_one_key_in_every_url_form() {
	for url in [
		"https://alice:token@GitHub.com/alice/app.git",
		"git@github.com:alice/app",
		"ssh://git@github.com:22/alice/app/",
		"https://github.com/alice/app.git/?ref=x#top",
		"github.com:alice/app.git",
	] {
		assert_eq!(remote_key(url).as_deref(), Some("github.com/alice/app"), "{url}");
	}
	assert_eq!(remote_key("ssh://git@[::1]:2222/x/y.git").as_deref(), Some("[::1]/x/y"));
	for local in [
		"file:///srv/git/app.git",
		"/srv/git/app.git",
		"../app.git",
		"./a:b",
		"C:\\repos\\app.git",
		"C:/repos/app",
		"https://github.com/",
	] {
		assert_eq!(remote_key(local), None, "{local}");
	}
}

#[test]
fn the_key_comes_from_origin_in_trees_worktrees_and_submodules_else_from_the_path() {
	let d = tempfile::tempdir().unwrap();
	let home = d.path();
	let w = |p: &str, text: &str| {
		let p = home.join(p);
		std::fs::create_dir_all(p.parent().unwrap()).unwrap();
		std::fs::write(p, text).unwrap();
	};
	w(
		"work/app/.git/config",
		"[core]\n\tbare = false\n[remote \"upstream\"]\n\turl = https://example.org/other/app\n[remote \"origin\"]\n\turl \
		 = git@Example.org:alice/app.git\n",
	);
	w("work/app/src/deep/x.rs", "");
	w("work/app/.git/worktrees/wt/commondir", "../..\n");
	w("work/wt/.git", "gitdir: ../app/.git/worktrees/wt\n");
	w(
		"work/app/.git/modules/lib/config",
		"[remote \"origin\"]\n\turl = \"https://example.org/alice/lib\"\n",
	);
	w("work/app/lib/.git", "gitdir: ../.git/modules/lib\n");
	w(
		"work/local/.git/config",
		"[remote \"origin\"]\n\turl = /srv/git/local.git\n",
	);
	w("work/plain/notes.txt", "");
	let key = |rel: &str| project_key(&home.join(rel), Some(home));
	assert_eq!(key("work/app"), "example.org/alice/app");
	assert_eq!(
		key("work/app/src/deep"),
		"example.org/alice/app",
		"a subfolder is its tree's project"
	);
	assert_eq!(
		key("work/wt"),
		"example.org/alice/app",
		"a worktree reads its main tree's config"
	);
	assert_eq!(
		key("work/app/lib"),
		"example.org/alice/lib",
		"a submodule has its own origin"
	);
	assert_eq!(
		key("work/local"),
		"~/work/local",
		"a local origin names a folder of one machine"
	);
	assert_eq!(key("work/plain"), "~/work/plain");
	assert_eq!(key(""), "~");
	let outside = project_key(&home.join("work/plain"), Some(Path::new("/nowhere")));
	assert_eq!(outside, home.join("work/plain").to_string_lossy().replace('\\', "/"));
}

#[test]
fn caps_keep_the_newest_notes_of_each_project_and_of_all() {
	let (_d, n) = notes("a");
	let cfg = NotesConfig {
		per_project: 2,
		total: 3,
		..Default::default()
	};
	let t = n
		.take(
			&cfg,
			&body(vec![note(1, "p", 10), note(2, "p", 20), note(3, "p", 30)]),
			|| true,
		)
		.unwrap();
	assert_eq!((t.kept, t.dropped), (2, 0));
	assert_eq!(t.skipped.values().sum::<usize>(), 1, "the oldest went at once: {t:?}");
	assert_eq!(ids(&n.list(None, true, &[])), [3, 2]);
	// A note older than all a full project keeps is not taken, again and again.
	let t = n.take(&cfg, &body(vec![note(1, "p", 10)]), || true).unwrap();
	assert_eq!((t.kept, t.dropped), (0, 0));
	assert_eq!(ids(&n.list(None, true, &[])), [3, 2]);
	// The total pushes out the oldest of any project.
	n.take(&cfg, &body(vec![note(4, "q", 40), note(5, "", 50)]), || true)
		.unwrap();
	assert_eq!(ids(&n.list(None, true, &[])), [5, 4, 3]);
	// A local note that pushes one out says which.
	let (mine, dropped) = n.add(&cfg, "q".into(), "  new fact\n", None).unwrap();
	assert_eq!((mine.text.as_str(), mine.node.as_str()), ("new fact", "a"));
	assert_eq!(ids(&dropped), [3]);
}

#[test]
fn a_removal_beats_its_note_and_is_kept_for_a_bounded_time() {
	let (_d, n) = notes("a");
	let cfg = NotesConfig {
		tombstones: 2,
		..Default::default()
	};
	n.take(&cfg, &body(vec![note(1, "p", 10)]), || true).unwrap();
	let gone = n.remove(&cfg, &MsgId([1; 16]).to_string()[..6]).unwrap();
	assert_eq!(gone.id, MsgId([1; 16]));
	assert!(n.list(None, true, &[]).is_empty());
	let t = n.take(&cfg, &body(vec![note(1, "p", 10)]), || true).unwrap();
	assert_eq!(t.kept, 0, "a removed note does not come back");
	// A removal that comes before its note blocks it too.
	let early = NotesBody {
		gone: vec![NoteGone {
			id: MsgId([2; 16]),
			ts_ms: 1,
			node: String::new(),
		}],
		..Default::default()
	};
	assert_eq!(n.take(&cfg, &early, || true).unwrap().removed, 1);
	assert_eq!(n.take(&cfg, &body(vec![note(2, "p", 5)]), || true).unwrap().kept, 0);
	// Past `tombstones` the oldest removal goes, and its note may come back.
	let third = NotesBody {
		gone: vec![NoteGone {
			id: MsgId([3; 16]),
			ts_ms: 1,
			node: String::new(),
		}],
		..Default::default()
	};
	n.take(&cfg, &third, || true).unwrap();
	assert_eq!(n.digest().digest.unwrap().gone.len(), 2);
	assert!(n.remove(&cfg, "zz").is_err() && n.remove(&cfg, "").is_err());
	// Removals older than `tombstone_days` go at the next write.
	let cfg0 = NotesConfig {
		tombstone_days: 0,
		..cfg
	};
	n.take(&cfg0, &body(vec![note(9, "p", 1)]), || true).unwrap();
	assert!(n.digest().digest.unwrap().gone.is_empty());
}

#[test]
fn hostile_notes_and_floods_are_refused() {
	let (_d, n) = notes("a");
	let cfg = NotesConfig::default();
	let now = now_ms();
	let bad = |f: fn(&mut Note)| {
		let mut x = note(7, "p", 1);
		f(&mut x);
		x
	};
	for x in [
		bad(|n| n.text.clear()),
		bad(|n| n.text = " \n ".into()),
		bad(|n| n.text = "x".repeat(NOTE_TEXT_MAX + 1)),
		bad(|n| n.project = "a\nb".into()),
		bad(|n| n.project = "a\u{202e}b".into()),
		bad(|n| n.project = "p".repeat(PROJECT_MAX + 1)),
		bad(|n| n.node = "../etc".into()),
		bad(|n| n.node = "a".repeat(65)),
		bad(|n| {
			n.session = Some(SessionAddr {
				node: "b".into(),
				agent: "claude".into(),
				id: "i".repeat(129),
			})
		}),
		bad(|n| n.ts_ms = u64::MAX),
	] {
		assert!(check(&x, now).is_err(), "{x:?}");
		assert_eq!(n.take(&cfg, &body(vec![x]), || true).unwrap().kept, 0);
	}
	assert!(n.list(None, true, &[]).is_empty());
	// The allowance is asked once per note and removal.
	let mut left = 3;
	let flood: Vec<Note> = (10..20).map(|i| note(i, "p", u64::from(i))).collect();
	let t = n
		.take(&cfg, &body(flood), || {
			left -= 1;
			left >= 0
		})
		.unwrap();
	assert_eq!((t.kept, t.skipped.get("over notes.per_peer_hour")), (3, Some(&7)));
	assert!(
		n.add(&cfg, "~/p".into(), " ", None).is_err(),
		"an empty note is refused here too"
	);
}

#[test]
fn a_digest_and_its_answers_sync_two_nodes_both_ways() {
	let cfg = NotesConfig::default();
	let (_da, a) = notes("a");
	let (_db, b) = notes("b");
	a.take(&cfg, &body(vec![note(1, "p", 1), note(2, "p", 2)]), || true)
		.unwrap();
	b.take(&cfg, &body(vec![note(1, "p", 1), note(3, "q", 3)]), || true)
		.unwrap();
	let gone = a.remove(&cfg, &MsgId([1; 16]).to_string()).unwrap();
	assert_eq!(gone.id, MsgId([1; 16]));
	for (from, to) in [(&a, &b), (&b, &a)] {
		let d = to.digest().digest.unwrap();
		for body in from.answer(&d) {
			to.take(&cfg, &body, || true).unwrap();
		}
	}
	assert_eq!(ids(&a.list(None, true, &[])), [3, 2]);
	assert_eq!(ids(&b.list(None, true, &[])), [3, 2]);
	assert!(a.answer(&b.digest().digest.unwrap()).is_empty(), "nothing left to send");
	assert!(a.digest_for("b", false).is_some() && a.digest_for("b", false).is_none());
	assert!(
		a.digest_for("b", true).is_some(),
		"a peer that comes up always gets one"
	);
}

#[test]
fn catch_up_bodies_stay_within_the_encoded_size_limit_for_maximal_notes() {
	let (_d, n) = notes("a");
	let cfg = NotesConfig::default();
	let project = "💡".repeat(PROJECT_MAX / 4);
	let field = "💡".repeat(128);
	let text = "💡".repeat(NOTE_TEXT_MAX / 4);
	let stored: Vec<Note> = (0..100)
		.map(|i| Note {
			id: MsgId([i as u8; 16]),
			project: project.clone(),
			text: text.clone(),
			node: "b".into(),
			session: Some(SessionAddr {
				node: "b".into(),
				agent: field.clone(),
				id: field.clone(),
			}),
			ts_ms: now_ms(),
			signed: None,
		})
		.collect();
	assert_eq!(n.take(&cfg, &body(stored), || true).unwrap().kept, 100);
	let answer = n.answer(&Digest::default());
	assert!(answer.len() > 1, "maximal notes require multiple bodies");
	for body in answer {
		let encoded = sc_proto::codec::to_cbor(&body).unwrap();
		assert!(encoded.len() <= ANSWER_BYTES, "{} bytes", encoded.len());
	}
}

#[test]
fn a_session_sees_its_projects_newest_notes_once_and_never_its_own() {
	let (_d, n) = notes("a");
	let cfg = NotesConfig::default();
	let me = SessionAddr {
		node: "a".into(),
		agent: "claude".into(),
		id: "s1".into(),
	};
	let mut mine = note(1, "p", 1);
	mine.session = Some(me.clone());
	let mut big = note(4, "p", 4);
	big.text = "x".repeat(NOTE_TEXT_MAX);
	let mut big2 = note(5, "p", 5);
	big2.text = "y".repeat(NOTE_TEXT_MAX);
	n.take(
		&cfg,
		&body(vec![mine, note(2, "p", 2), note(3, "", 3), note(6, "q", 6), big, big2]),
		|| true,
	)
	.unwrap();
	assert_eq!(ids(&n.for_session(&me, "p")), [5, 4], "newest first, within 4 KiB");
	assert!(n.for_session(&me, "p").is_empty(), "shown once");
	let mut mine_later = note(9, "p", 9);
	mine_later.session = Some(me.clone());
	n.take(&cfg, &body(vec![note(7, "p", 0), note(8, "q", 8), mine_later]), || true)
		.unwrap();
	assert_eq!(
		ids(&n.for_session(&me, "p")),
		[7],
		"a later arrival shows at the next call, old or not; its own never"
	);
	let other = SessionAddr {
		id: "s2".into(),
		..me.clone()
	};
	assert_eq!(
		ids(&n.for_session(&other, "p")),
		[9, 5],
		"another session starts with the newest"
	);
	assert_eq!(
		ids(&n.list(Some("p"), false, &[])),
		[9, 5, 4, 3, 2, 1, 7],
		"by date, newest first"
	);
	assert_eq!(ids(&n.list(None, true, &["FACT".into(), "8".into()])), [8]);
}

#[test]
fn notes_go_only_to_own_peers_that_take_them_from_this_node() {
	let key = || Identity::generate("x").public();
	let peer = |name: &str, notes: bool| PeerConfig {
		allow: if notes {
			vec![Permission::Message, Permission::Notes]
		} else {
			vec![Permission::Message]
		},
		..PeerConfig::new(name, key())
	};
	let mut cfg = Config {
		name: "a".into(),
		groups: vec![GroupConfig {
			name: "team".into(),
			..Default::default()
		}],
		peers: vec![
			peer("own", true),
			peer("plain", false),
			peer("quiet", true),
			peer("away", true),
			PeerConfig {
				group: Some("team".into()),
				..peer("guest", true)
			},
		],
		..Default::default()
	};
	let status = |name: &str, hops: Option<u32>, from: &[&str]| NodeStatus {
		info: NodeInfo {
			name: name.into(),
			notes_from: from.iter().map(|s| s.to_string()).collect(),
			..Default::default()
		},
		online: true,
		hops,
		last_seen_ms: 0,
		allow: vec![],
		send: vec![],
		path: None,
		group: None,
		introduced_by: None,
	};
	let nodes = vec![
		status("a", Some(0), &["own"]),
		status("own", Some(1), &["a"]),
		status("plain", Some(1), &["a"]),
		status("quiet", Some(1), &[]),
		status("away", None, &["a"]),
		status("guest", Some(1), &["a"]),
		status("introduced", Some(2), &["a"]),
	];
	assert_eq!(targets("a", &cfg, &nodes), ["own"]);
	assert!(may_send(&cfg, "own") && !may_send(&cfg, "plain") && !may_send(&cfg, "guest"));
	assert!(!may_send(&cfg, "introduced"));
	assert_eq!(notes_from(&cfg), ["own", "quiet", "away"]);
	cfg.notes.enabled = false;
	assert!(targets("a", &cfg, &nodes).is_empty() && notes_from(&cfg).is_empty() && !may_send(&cfg, "own"));
}

#[test]
fn a_project_path_with_a_variation_selector_can_save_a_note() {
	let home = Path::new("/home/alice");
	let project = project_key(Path::new("/home/alice/app\u{fe0f}"), Some(home));
	assert_eq!(project, "~/app\\u{FE0F}");
	let (_d, n) = notes("a");
	let (saved, _) = n.add(&NotesConfig::default(), project, "a fact", None).unwrap();
	assert_eq!(saved.project, "~/app\\u{FE0F}");
}
