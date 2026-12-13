use super::*;
use key::remote_key;
use sc_config::{GroupConfig, Paths, PeerConfig};
use sc_proto::{Identity, NodeInfo};

fn make_node(me: &str) -> (tempfile::TempDir, Arc<Identity>, Arc<Store>, Notes) {
	let d = tempfile::tempdir().unwrap();
	let id = Arc::new(Identity::generate(me));
	let store = Arc::new(Store::open(&Paths::from_home(d.path())).unwrap());
	let n = Notes::new(id.clone(), store.clone());
	(d, id, store, n)
}

fn note(id: u8, node: &str, project: &str, ts_ms: u64) -> Note {
	Note {
		id: MsgId([id; 16]),
		project: project.into(),
		text: format!("fact {id}"),
		node: node.into(),
		session: None,
		ts_ms,
		signed: None,
	}
}

fn sign_notes(writer: &Identity, notes: Vec<Note>) -> NotesBody {
	let digests: Vec<[u8; 32]> = notes.iter().map(note_digest).collect();
	let proofs = if digests.is_empty() {
		Vec::new()
	} else {
		digests
			.chunks(PROOF_MAX_DIGESTS)
			.map(|c| NoteProof::sign(writer, c).unwrap())
			.collect()
	};
	NotesBody {
		notes,
		proofs,
		..Default::default()
	}
}

fn sign_gone(writer: &Identity, gone: Vec<NoteGone>) -> NotesBody {
	let digests: Vec<[u8; 32]> = gone.iter().map(gone_digest).collect();
	let proofs = if digests.is_empty() {
		Vec::new()
	} else {
		digests
			.chunks(PROOF_MAX_DIGESTS)
			.map(|c| NoteProof::sign(writer, c).unwrap())
			.collect()
	};
	NotesBody {
		gone,
		proofs,
		..Default::default()
	}
}

fn auth_map(peers: &[(&Identity, bool)]) -> impl Fn(&str) -> WriterAuth + use<> {
	let entries: Vec<(String, PublicKey, bool)> = peers
		.iter()
		.map(|(id, must_sign)| (id.name.clone(), id.public(), *must_sign))
		.collect();
	move |w: &str| {
		for (name, key, must_sign) in &entries {
			if name == w {
				return WriterAuth::Known {
					key: key.clone(),
					must_sign: *must_sign,
				};
			}
		}
		WriterAuth::Refused("writer is not an own notes peer")
	}
}

/// No writer signs: every held note shows.
fn none(_: &str) -> bool {
	false
}

fn ids(v: &[Note]) -> Vec<u8> {
	v.iter().map(|n| n.id.0[0]).collect()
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
	let (_d, _id_a, _s, n) = make_node("a");
	let id_b = Identity::generate("b");
	let auth = auth_map(&[(&id_b, true)]);
	let cfg = NotesConfig {
		per_project: 2,
		total: 3,
		..Default::default()
	};
	let t = n
		.take(
			&cfg,
			"b",
			&sign_notes(
				&id_b,
				vec![note(1, "b", "p", 10), note(2, "b", "p", 20), note(3, "b", "p", 30)],
			),
			&auth,
			|| true,
			|| true,
		)
		.unwrap();
	assert_eq!((t.kept, t.dropped), (2, 0));
	assert_eq!(t.skipped.values().sum::<usize>(), 1, "the oldest went at once: {t:?}");
	assert_eq!(ids(&n.list(None, true, &[], none)), [3, 2]);
	// A note older than all a full project keeps is not taken, again and again.
	let t = n
		.take(
			&cfg,
			"b",
			&sign_notes(&id_b, vec![note(1, "b", "p", 10)]),
			&auth,
			|| true,
			|| true,
		)
		.unwrap();
	assert_eq!((t.kept, t.dropped), (0, 0));
	assert_eq!(ids(&n.list(None, true, &[], none)), [3, 2]);
	// The total pushes out the oldest of any project.
	n.take(
		&cfg,
		"b",
		&sign_notes(&id_b, vec![note(4, "b", "q", 40), note(5, "b", "", 50)]),
		&auth,
		|| true,
		|| true,
	)
	.unwrap();
	assert_eq!(ids(&n.list(None, true, &[], none)), [5, 4, 3]);
	// A local note that pushes one out says which, and carries a valid proof.
	let (mine, dropped, spread) = n.add(&cfg, "q".into(), "  new fact\n", None).unwrap();
	assert_eq!(
		(mine.text.as_str(), mine.node.as_str(), mine.signed),
		("new fact", "a", Some(true))
	);
	assert_eq!(ids(&dropped), [3]);
	assert_eq!(spread.proofs.len(), 1);
}

#[test]
fn a_removal_beats_its_note_and_is_kept_for_a_bounded_time() {
	let (_d, _id_a, _s, n) = make_node("a");
	let id_b = Identity::generate("b");
	let auth = auth_map(&[(&id_b, true)]);
	let cfg = NotesConfig {
		tombstones: 2,
		..Default::default()
	};
	n.take(
		&cfg,
		"b",
		&sign_notes(&id_b, vec![note(1, "b", "p", 10)]),
		&auth,
		|| true,
		|| true,
	)
	.unwrap();
	let (gone, body) = n.remove(&cfg, &MsgId([1; 16]).to_string()[..6]).unwrap();
	assert_eq!((gone.id, gone.node.as_str()), (MsgId([1; 16]), "a"));
	assert_eq!(body.proofs.len(), 1);
	assert!(n.list(None, true, &[], none).is_empty());
	let t = n
		.take(
			&cfg,
			"b",
			&sign_notes(&id_b, vec![note(1, "b", "p", 10)]),
			&auth,
			|| true,
			|| true,
		)
		.unwrap();
	assert_eq!(t.kept, 0, "a removed note does not come back");
	// A removal that comes before its note blocks it too.
	let early = sign_gone(
		&id_b,
		vec![NoteGone {
			id: MsgId([2; 16]),
			ts_ms: 1,
			node: "b".into(),
		}],
	);
	assert_eq!(n.take(&cfg, "b", &early, &auth, || true, || true).unwrap().removed, 1);
	assert_eq!(
		n.take(
			&cfg,
			"b",
			&sign_notes(&id_b, vec![note(2, "b", "p", 5)]),
			&auth,
			|| true,
			|| true
		)
		.unwrap()
		.kept,
		0
	);
	// Past `tombstones` the oldest removal goes, and its note may come back.
	let third = sign_gone(
		&id_b,
		vec![NoteGone {
			id: MsgId([3; 16]),
			ts_ms: 1,
			node: "b".into(),
		}],
	);
	n.take(&cfg, "b", &third, &auth, || true, || true).unwrap();
	assert_eq!(n.digest().digest.unwrap().gone.len(), 2);
	assert!(n.remove(&cfg, "zz").is_err() && n.remove(&cfg, "").is_err());
	// Removals older than `tombstone_days` go at the next write.
	let cfg0 = NotesConfig {
		tombstone_days: 0,
		..cfg
	};
	n.take(
		&cfg0,
		"b",
		&sign_notes(&id_b, vec![note(9, "b", "p", 1)]),
		&auth,
		|| true,
		|| true,
	)
	.unwrap();
	assert!(n.digest().digest.unwrap().gone.is_empty());
}

#[test]
fn hostile_notes_and_floods_are_refused() {
	let (_d, _id_a, _s, n) = make_node("a");
	let id_b = Identity::generate("b");
	let auth = auth_map(&[(&id_b, true)]);
	let cfg = NotesConfig::default();
	let now = now_ms();
	let bad = |f: fn(&mut Note)| {
		let mut x = note(7, "b", "p", 1);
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
		assert_eq!(
			n.take(&cfg, "b", &sign_notes(&id_b, vec![x]), &auth, || true, || true)
				.unwrap()
				.kept,
			0
		);
	}
	assert!(n.list(None, true, &[], none).is_empty());
	// The allowance is asked once per note and removal.
	let mut left = 3;
	let flood: Vec<Note> = (10..20).map(|i| note(i, "b", "p", u64::from(i))).collect();
	let t = n
		.take(
			&cfg,
			"b",
			&sign_notes(&id_b, flood),
			&auth,
			|| {
				left -= 1;
				left >= 0
			},
			|| true,
		)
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
	let (_da, id_a, _sa, a) = make_node("a");
	let (_db, id_b, _sb, b) = make_node("b");
	let auth = auth_map(&[(&id_a, true), (&id_b, true)]);
	a.take(
		&cfg,
		"b",
		&sign_notes(&id_b, vec![note(1, "b", "p", 1), note(2, "b", "p", 2)]),
		&auth,
		|| true,
		|| true,
	)
	.unwrap();
	b.take(
		&cfg,
		"b",
		&sign_notes(&id_b, vec![note(1, "b", "p", 1), note(3, "b", "q", 3)]),
		&auth,
		|| true,
		|| true,
	)
	.unwrap();
	let (gone, _) = a.remove(&cfg, &MsgId([1; 16]).to_string()).unwrap();
	assert_eq!(gone.id, MsgId([1; 16]));
	for (from_name, from, to) in [("a", &a, &b), ("b", &b, &a)] {
		let d = to.digest().digest.unwrap();
		for body in from.answer(&d, true, none) {
			to.take(&cfg, from_name, &body, &auth, || true, || true).unwrap();
		}
	}
	assert_eq!(ids(&a.list(None, true, &[], none)), [3, 2]);
	assert_eq!(ids(&b.list(None, true, &[], none)), [3, 2]);
	assert!(
		a.answer(&b.digest().digest.unwrap(), true, none).is_empty(),
		"nothing left to send"
	);
	assert!(a.digest_for("b", false).is_some() && a.digest_for("b", false).is_none());
	assert!(
		a.digest_for("b", true).is_some(),
		"a peer that comes up always gets one"
	);
}

#[test]
fn catch_up_bodies_stay_within_the_encoded_size_limit_for_maximal_notes() {
	let (_d, _id_a, _s, n) = make_node("a");
	let id_b = Identity::generate("b");
	let auth = auth_map(&[(&id_b, true)]);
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
	assert_eq!(
		n.take(&cfg, "b", &sign_notes(&id_b, stored), &auth, || true, || true)
			.unwrap()
			.kept,
		100
	);
	let answer = n.answer(&Digest::default(), true, none);
	assert!(answer.len() > 1, "maximal notes require multiple bodies");
	for body in answer {
		assert!(body.proofs.len() <= PROOFS_PER_BODY);
		let encoded = sc_proto::codec::to_cbor(&body).unwrap();
		assert!(encoded.len() <= ANSWER_BYTES, "{} bytes", encoded.len());
	}
}

#[test]
fn a_session_sees_its_projects_newest_notes_once_and_never_its_own() {
	let (_d, _id_a, _s, n) = make_node("a");
	let id_b = Identity::generate("b");
	let auth = auth_map(&[(&id_b, true)]);
	let cfg = NotesConfig::default();
	let me = SessionAddr {
		node: "a".into(),
		agent: "claude".into(),
		id: "s1".into(),
	};
	let mut mine = note(1, "b", "p", 1);
	mine.session = Some(me.clone());
	let mut big = note(4, "b", "p", 4);
	big.text = "x".repeat(NOTE_TEXT_MAX);
	let mut big2 = note(5, "b", "p", 5);
	big2.text = "y".repeat(NOTE_TEXT_MAX);
	n.take(
		&cfg,
		"b",
		&sign_notes(
			&id_b,
			vec![
				mine,
				note(2, "b", "p", 2),
				note(3, "b", "", 3),
				note(6, "b", "q", 6),
				big,
				big2,
			],
		),
		&auth,
		|| true,
		|| true,
	)
	.unwrap();
	assert_eq!(
		ids(&n.for_session(&me, "p", none)),
		[5, 4],
		"newest first, within 4 KiB"
	);
	assert!(n.for_session(&me, "p", none).is_empty(), "shown once");
	let mut mine_later = note(9, "b", "p", 9);
	mine_later.session = Some(me.clone());
	n.take(
		&cfg,
		"b",
		&sign_notes(&id_b, vec![note(7, "b", "p", 0), note(8, "b", "q", 8), mine_later]),
		&auth,
		|| true,
		|| true,
	)
	.unwrap();
	assert_eq!(
		ids(&n.for_session(&me, "p", none)),
		[7],
		"a later arrival shows at the next call, old or not; its own never"
	);
	let other = SessionAddr {
		id: "s2".into(),
		..me.clone()
	};
	assert_eq!(
		ids(&n.for_session(&other, "p", none)),
		[9, 5],
		"another session starts with the newest"
	);
	assert_eq!(
		ids(&n.list(Some("p"), false, &[], none)),
		[9, 5, 4, 3, 2, 1, 7],
		"by date, newest first"
	);
	assert_eq!(ids(&n.list(None, true, &["FACT".into(), "8".into()], none)), [8]);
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
			peer("old", true),
			peer("unseen", true),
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
	let status = |name: &str, hops: Option<u32>, from: &[&str], seq: u64, signed: bool| NodeStatus {
		info: NodeInfo {
			name: name.into(),
			seq,
			notes_from: from.iter().map(|s| s.to_string()).collect(),
			notes_signed: signed,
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
		status("a", Some(0), &["own"], 1, true),
		status("own", Some(1), &["a"], 1, true),
		status("old", Some(1), &["a"], 1, false),
		status("unseen", None, &[], 0, false),
		status("plain", Some(1), &["a"], 1, true),
		status("quiet", Some(1), &[], 1, true),
		status("away", None, &["a"], 1, true),
		status("guest", Some(1), &["a"], 1, true),
		status("introduced", Some(2), &["a"], 1, false),
	];
	assert_eq!(targets("a", &cfg, &nodes), ["own", "old"]);
	assert!(may_send(&cfg, "own") && !may_send(&cfg, "plain") && !may_send(&cfg, "guest"));
	assert!(!may_send(&cfg, "introduced"));
	assert_eq!(notes_from(&cfg), ["own", "old", "unseen", "quiet", "away"]);

	let my_key = key();
	assert_eq!(
		writer_auth("a", &my_key, &cfg, &nodes, "a"),
		WriterAuth::Known {
			key: my_key.clone(),
			must_sign: true
		}
	);
	assert!(matches!(
		writer_auth("a", &my_key, &cfg, &nodes, "own"),
		WriterAuth::Known { must_sign: true, .. }
	));
	assert!(matches!(
		writer_auth("a", &my_key, &cfg, &nodes, "old"),
		WriterAuth::Known { must_sign: false, .. }
	));
	assert!(
		matches!(
			writer_auth("a", &my_key, &cfg, &nodes, "unseen"),
			WriterAuth::Known { must_sign: true, .. }
		),
		"an unseen peer requires a signature so a relay cannot claim it is old"
	);
	for refused in ["plain", "guest", "introduced", "nobody"] {
		assert!(
			matches!(writer_auth("a", &my_key, &cfg, &nodes, refused), WriterAuth::Refused(_)),
			"{refused} must be refused"
		);
	}

	cfg.notes.enabled = false;
	assert!(targets("a", &cfg, &nodes).is_empty() && notes_from(&cfg).is_empty() && !may_send(&cfg, "own"));
}

#[test]
fn a_project_path_with_a_variation_selector_can_save_a_note() {
	let home = Path::new("/home/alice");
	let project = project_key(Path::new("/home/alice/app\u{fe0f}"), Some(home));
	assert_eq!(project, "~/app\\u{FE0F}");
	let (_d, _id, _s, n) = make_node("a");
	let (saved, _, _) = n.add(&NotesConfig::default(), project, "a fact", None).unwrap();
	assert_eq!(saved.project, "~/app\\u{FE0F}");
	assert_eq!(saved.signed, Some(true));
}

#[test]
fn forged_writer_altered_text_and_forged_removal_are_refused() {
	let (_d, id_a, _s, receiver) = make_node("a");
	let id_b = Identity::generate("b");
	let id_c = Identity::generate("c");
	let auth = auth_map(&[(&id_a, true), (&id_b, true), (&id_c, true)]);
	let cfg = NotesConfig::default();

	// 1. Relay `b` signs a proof with `b`'s key over a note claiming writer `c`.
	let claimed_c = note(1, "c", "p", 10);
	let forged_proof = NoteProof::sign(&id_b, &[note_digest(&claimed_c)]).unwrap();
	let t = receiver
		.take(
			&cfg,
			"b",
			&NotesBody {
				notes: vec![claimed_c.clone()],
				proofs: vec![forged_proof],
				..Default::default()
			},
			&auth,
			|| true,
			|| true,
		)
		.unwrap();
	assert_eq!(t.kept, 0);
	assert_eq!(t.skipped.get("missing or bad note signature"), Some(&1));

	// 2. Relay `b` tampers with `c`'s signed note's text.
	let mut altered = sign_notes(&id_c, vec![claimed_c.clone()]);
	altered.notes[0].text = "tampered".into();
	let t = receiver.take(&cfg, "b", &altered, &auth, || true, || true).unwrap();
	assert_eq!(t.kept, 0);
	assert_eq!(t.skipped.get("missing or bad note signature"), Some(&1));

	// 3. Unsigned note claiming signing writer `c` is refused.
	let t = receiver
		.take(
			&cfg,
			"b",
			&NotesBody {
				notes: vec![claimed_c.clone()],
				..Default::default()
			},
			&auth,
			|| true,
			|| true,
		)
		.unwrap();
	assert_eq!(t.kept, 0);
	assert_eq!(t.skipped.get("missing or bad note signature"), Some(&1));

	// 4. Legitimate note from `c` (relayed by `b`) succeeds; then `b` tries to forge a removal claiming `c`.
	let valid = sign_notes(&id_c, vec![claimed_c.clone()]);
	assert_eq!(
		receiver.take(&cfg, "b", &valid, &auth, || true, || true).unwrap().kept,
		1
	);
	let forged_rm = NoteGone {
		id: claimed_c.id,
		ts_ms: 20,
		node: "c".into(),
	};
	let forged_rm_proof = NoteProof::sign(&id_b, &[gone_digest(&forged_rm)]).unwrap();
	let t = receiver
		.take(
			&cfg,
			"b",
			&NotesBody {
				gone: vec![forged_rm],
				proofs: vec![forged_rm_proof],
				..Default::default()
			},
			&auth,
			|| true,
			|| true,
		)
		.unwrap();
	assert_eq!(t.removed, 0);
	assert_eq!(receiver.list(None, true, &[], none).len(), 1, "note stays live");

	// 5. Empty-node legacy removal from a signing peer `b` is also refused.
	let t = receiver
		.take(
			&cfg,
			"b",
			&NotesBody {
				gone: vec![NoteGone {
					id: claimed_c.id,
					ts_ms: 20,
					node: String::new(),
				}],
				..Default::default()
			},
			&auth,
			|| true,
			|| true,
		)
		.unwrap();
	assert_eq!(t.removed, 0);
	assert_eq!(receiver.list(None, true, &[], none).len(), 1);

	// 6. Unknown / introduced writer is refused even with a self-consistent signature.
	let unknown = Identity::generate("stranger");
	let t = receiver
		.take(
			&cfg,
			"b",
			&sign_notes(&unknown, vec![note(9, "stranger", "p", 30)]),
			&auth,
			|| true,
			|| true,
		)
		.unwrap();
	assert_eq!(t.kept, 0);
	assert_eq!(t.skipped.get("writer is not an own notes peer"), Some(&2));
}

/// Forgeries that pass every cheap check and reach the signature check: a proof that names the writer and covers
/// the right digests, but was signed with another key; and an altered text whose proof lists the new digest under
/// the writer's real signature over the old one.
#[test]
fn forged_proofs_that_reach_the_signature_check_are_refused() {
	let (_d, _id_a, _s, receiver) = make_node("a");
	let id_b = Identity::generate("b");
	let id_c = Identity::generate("c");
	let auth = auth_map(&[(&id_b, true), (&id_c, true)]);
	let cfg = NotesConfig::default();
	let mut checks = 0;
	let mut take = |body: &NotesBody| {
		receiver
			.take(
				&cfg,
				"b",
				body,
				&auth,
				|| true,
				|| {
					checks += 1;
					true
				},
			)
			.unwrap()
	};
	let signed_as_c = |key: &Identity, digest: [u8; 32]| NoteProof {
		node: "c".into(),
		..NoteProof::sign(key, &[digest]).unwrap()
	};

	// A note naming `c`, its proof naming `c`, signed with `b`'s key and with a fresh key that calls itself `c`.
	let n = note(1, "c", "p", 10);
	for key in [&id_b, &Identity::generate("c")] {
		let t = take(&NotesBody {
			notes: vec![n.clone()],
			proofs: vec![signed_as_c(key, note_digest(&n))],
			..Default::default()
		});
		assert_eq!((t.kept, t.skipped.get("bad note signature")), (0, Some(&2)), "{t:?}");
	}

	// `c`'s real proof of a note, the text altered and the proof's digest list made to match the new text.
	let mut altered = sign_notes(&id_c, vec![note(2, "c", "p", 11)]);
	altered.notes[0].text = "altered".into();
	altered.proofs[0].digests = note_digest(&altered.notes[0]).to_vec();
	let t = take(&altered);
	assert_eq!((t.kept, t.skipped.get("bad note signature")), (0, Some(&2)), "{t:?}");

	// A removal naming `c`, its proof naming `c`, signed with `b`'s key.
	let kept = sign_notes(&id_c, vec![note(3, "c", "p", 12)]);
	assert_eq!(take(&kept).kept, 1);
	let rm = NoteGone {
		id: MsgId([3; 16]),
		ts_ms: 20,
		node: "c".into(),
	};
	let t = take(&NotesBody {
		gone: vec![rm.clone()],
		proofs: vec![signed_as_c(&id_b, gone_digest(&rm))],
		..Default::default()
	});
	assert_eq!((t.removed, t.skipped.get("bad note signature")), (0, Some(&2)), "{t:?}");
	// The "bad note signature" counts above show each forgery failed its signature check; each paid one unit.
	assert_eq!(checks, 5);
	assert_eq!(ids(&receiver.list(None, true, &[], none)), [3]);
}

/// A note held without a proof shows and goes on only while its writer does not sign.
#[test]
fn a_held_unsigned_note_of_a_writer_that_signs_is_neither_shown_nor_passed_on() {
	let (_d, _id, store, n) = make_node("a");
	let mut unsigned = note(1, "old", "p", 10);
	unsigned.session = Some(SessionAddr {
		node: "old".into(),
		agent: "claude".into(),
		id: "s".into(),
	});
	store
		.note_put(NoteRecord {
			note: unsigned,
			gone_ms: None,
			seq: 0,
		})
		.unwrap();
	let me = SessionAddr {
		node: "a".into(),
		agent: "claude".into(),
		id: "here".into(),
	};
	let signs = |w: &str| w == "old";
	assert!(n.list(None, true, &[], signs).is_empty());
	assert!(n.for_session(&me, "p", signs).is_empty());
	for peer_signed in [true, false] {
		assert!(n.answer(&Digest::default(), peer_signed, signs).is_empty());
	}
	assert_eq!(n.list(None, true, &[], none)[0].signed, Some(false));
	let fresh = SessionAddr {
		id: "fresh".into(),
		..me
	};
	assert_eq!(ids(&n.for_session(&fresh, "p", none)), [1]);
	assert_eq!(n.answer(&Digest::default(), true, none)[0].notes.len(), 1);
}

#[test]
fn unsigned_notes_from_older_writer_show_unsigned_and_upgrade_after_resign() {
	let cfg = NotesConfig::default();
	let (_da, id_a, store_a, a) = make_node("a");
	let (_db, id_b, _sb, b) = make_node("b");

	// Before upgrade: `a` wrote a note on disk without any proof.
	let old_note = note(1, "a", "p", 10);
	store_a
		.note_put(NoteRecord {
			note: old_note.clone(),
			gone_ms: None,
			seq: 0,
		})
		.unwrap();
	// `b` also receives an unsigned note from `a` while `a` does not announce `notes_signed`.
	let auth_old = auth_map(&[(&id_a, false), (&id_b, true)]);
	let t = b
		.take(
			&cfg,
			"a",
			&NotesBody {
				notes: vec![old_note.clone()],
				..Default::default()
			},
			&auth_old,
			|| true,
			|| true,
		)
		.unwrap();
	assert_eq!(t.kept, 1);
	let listed = b.list(None, true, &[], none);
	assert_eq!(listed.len(), 1);
	assert_eq!(listed[0].signed, Some(false), "shown as not signed");

	// Even when `a` is an older writer (`must_sign = false`), an explicitly tampered proof is refused.
	let mut bad_proof = NoteProof::sign(&id_a, &[note_digest(&note(2, "a", "p", 11))]).unwrap();
	bad_proof.sig[0] ^= 1;
	let t = b
		.take(
			&cfg,
			"a",
			&NotesBody {
				notes: vec![note(2, "a", "p", 11)],
				proofs: vec![bad_proof],
				..Default::default()
			},
			&auth_old,
			|| true,
			|| true,
		)
		.unwrap();
	assert_eq!(t.kept, 0);
	assert_eq!(t.skipped.get("bad note signature"), Some(&2));

	// Now `a` upgrades: at start `sign_own` signs `a`'s existing notes once.
	assert_eq!(a.sign_own().unwrap(), 1);
	assert_eq!(a.sign_own().unwrap(), 0, "signing at start happens once");

	// `b`'s digest reports `old_note` as unsigned; `a` answers with the signed note + proof; `b` upgrades it.
	let auth_new = auth_map(&[(&id_a, true), (&id_b, true)]);
	let d = b.digest().digest.unwrap();
	assert_eq!(d.unsigned, [old_note.id]);
	let answers = a.answer(&d, true, none);
	assert_eq!(answers.len(), 1);
	let t = b.take(&cfg, "a", &answers[0], &auth_new, || true, || true).unwrap();
	assert_eq!((t.kept, t.upgraded), (0, 1));
	assert_eq!(b.list(None, true, &[], none)[0].signed, Some(true));
	assert!(b.digest().digest.unwrap().unsigned.is_empty());
}

#[test]
fn coalescing_keeps_proofs_small_and_third_node_passes_surviving_subset() {
	let cfg = NotesConfig::default();
	let (_da, id_a, store_a, a) = make_node("a");
	let (_db, id_b, store_b, b) = make_node("b");
	let (_dc, id_c, _sc, c) = make_node("c");
	let auth = auth_map(&[(&id_a, true), (&id_b, true), (&id_c, true)]);

	// `a` writes 20 notes one by one; coalescing triggers every COALESCE_AT (8) writes.
	let mut added = Vec::new();
	for i in 0..20 {
		let (n, _, body) = a.add(&cfg, "p".into(), &format!("fact {i}"), None).unwrap();
		added.push(n);
		b.take(&cfg, "a", &body, &auth, || true, || true).unwrap();
	}
	let proofs_a = store_a.notes_and_proofs_read(|_, p, _| p.len());
	let proofs_b = store_b.notes_and_proofs_read(|_, p, _| p.len());
	assert!(proofs_a < COALESCE_AT, "coalesced on writer: {proofs_a}");
	assert!(proofs_b < COALESCE_AT, "coalesced on peer too: {proofs_b}");

	// `b` removes 5 of `a`'s notes locally (so `b` drops their texts), then `c` catches up from `b` alone (`a` is
	// never involved). `c` must still verify and keep all 15 surviving notes from `a` plus `b`'s 5 removals.
	for n in &added[..5] {
		b.remove(&cfg, &n.id.to_string()).unwrap();
	}
	let d = c.digest().digest.unwrap();
	for body in b.answer(&d, true, none) {
		c.take(&cfg, "b", &body, &auth, || true, || true).unwrap();
	}
	let held = c.list(None, true, &[], none);
	assert_eq!(held.len(), 15);
	assert!(held.iter().all(|n| n.node == "a" && n.signed == Some(true)));
}

#[test]
fn signature_checks_are_bounded_per_body_and_by_quota() {
	let cfg = NotesConfig::default();
	let (_da, _id_a, _sa, a) = make_node("a");
	let id_b = Identity::generate("b");
	let auth = auth_map(&[(&id_b, true)]);

	// 1. Per-body bound: PROOFS_PER_BODY + 5 distinct proofs in one body -> stops at PROOFS_PER_BODY.
	let count = PROOFS_PER_BODY + 5;
	let mut notes_vec = Vec::with_capacity(count);
	let mut proofs_vec = Vec::with_capacity(count);
	for i in 0..count {
		let n = Note {
			id: MsgId([
				(i / 256) as u8,
				(i % 256) as u8,
				1,
				2,
				3,
				4,
				5,
				6,
				7,
				8,
				9,
				10,
				11,
				12,
				13,
				14,
			]),
			project: "p".into(),
			text: format!("n {i}"),
			node: "b".into(),
			session: None,
			ts_ms: 100 + i as u64,
			signed: None,
		};
		proofs_vec.push(NoteProof::sign(&id_b, &[note_digest(&n)]).unwrap());
		notes_vec.push(n);
	}
	let mut sig_checks = 0usize;
	let t = a
		.take(
			&cfg,
			"b",
			&NotesBody {
				notes: notes_vec,
				proofs: proofs_vec,
				..Default::default()
			},
			&auth,
			|| true,
			|| {
				sig_checks += 1;
				true
			},
		)
		.unwrap();
	assert_eq!(sig_checks, PROOFS_PER_BODY);
	assert_eq!(t.kept, PROOFS_PER_BODY);
	assert_eq!(t.skipped.get("over signature check limit"), Some(&5));

	// 2. Per-minute quota bound: 6 new signed notes, quota allows 2 -> checks 2, keeps 2, skips 4.
	let (_da2, _id_a2, _sa2, a2) = make_node("a");
	let mut notes_vec = Vec::new();
	let mut proofs_vec = Vec::new();
	for i in 0..6u8 {
		let n = note(i + 1, "b", "p", 500 + u64::from(i));
		proofs_vec.push(NoteProof::sign(&id_b, &[note_digest(&n)]).unwrap());
		notes_vec.push(n);
	}
	let mut left = 2isize;
	let t = a2
		.take(
			&cfg,
			"b",
			&NotesBody {
				notes: notes_vec.clone(),
				proofs: proofs_vec.clone(),
				..Default::default()
			},
			&auth,
			|| true,
			|| {
				left -= 1;
				left >= 0
			},
		)
		.unwrap();
	assert_eq!(t.kept, 2);
	assert_eq!(t.skipped.get("over signature check limit"), Some(&5)); // 1 proof stop + 4 unsigned notes

	// 3. A held proof that covers an item of the body is free; an irrelevant one pays one unit and is not checked.
	let mut checks = 0usize;
	let irrelevant = NoteProof::sign(&id_b, &[sc_proto::pq::sha3_256(b"unrelated")]).unwrap();
	let _ = a2
		.take(
			&cfg,
			"b",
			&NotesBody {
				notes: notes_vec[..2].to_vec(),
				proofs: vec![proofs_vec[0].clone(), irrelevant],
				..Default::default()
			},
			&auth,
			|| true,
			|| {
				checks += 1;
				true
			},
		)
		.unwrap();
	assert_eq!(checks, 1, "only the irrelevant proof paid");
}

/// The figures DESIGN.md gives for a full set at the default caps: 1000 live notes of 2 KiB in 10 projects and 1000
/// removals. Batched proofs add about 13% to the catch-up on the wire and 5% on disk; a proof per item would add four
/// to five times what the notes themselves cost.
#[test]
fn full_set_at_default_caps_measures_size_and_timing() {
	let cfg = NotesConfig::default();
	let (da, id_a, store_a, a) = make_node("a");
	let (_db, _id_b, _sb, b) = make_node("b");
	let auth = auth_map(&[(&id_a, true)]);
	let base_ms = now_ms() - 10_000;
	let item = |i: u32, kind: u8| {
		let mut id = [0u8; 16];
		id[..4].copy_from_slice(&i.to_be_bytes());
		id[4] = kind;
		MsgId(id)
	};
	for i in 0..1000u32 {
		let mut text = format!("fact {i:04} ");
		text.extend(std::iter::repeat_n('x', NOTE_TEXT_MAX - text.len()));
		let n = Note {
			id: item(i, 1),
			project: format!("example.org/alice/project-{}", i / 100),
			text,
			node: "a".into(),
			session: Some(SessionAddr {
				node: "a".into(),
				agent: "claude".into(),
				id: format!("sess-{i:04}"),
			}),
			ts_ms: base_ms + u64::from(i),
			signed: None,
		};
		store_a
			.note_put(NoteRecord {
				note: n,
				gone_ms: None,
				seq: 0,
			})
			.unwrap();
		let g = NoteGone {
			id: item(i, 2),
			ts_ms: base_ms + u64::from(i),
			node: "a".into(),
		};
		store_a.note_put(removal(&g, g.ts_ms)).unwrap();
	}
	let disk = |d: &tempfile::TempDir, s: &Store| {
		s.compact(7).unwrap();
		std::fs::metadata(d.path().join("state/notes.jsonl")).unwrap().len() as usize
	};
	let wire = |bodies: &[NotesBody]| -> usize {
		bodies
			.iter()
			.map(|body| {
				let b = sc_proto::codec::to_cbor(body).unwrap();
				assert!(b.len() <= ANSWER_BYTES, "body {} bytes", b.len());
				assert!(body.proofs.len() <= PROOFS_PER_BODY);
				b.len()
			})
			.sum()
	};
	let (bare_disk, bare_wire) = (disk(&da, &store_a), wire(&a.answer(&Digest::default(), false, none)));

	let t = Instant::now();
	assert_eq!(a.sign_own().unwrap(), 2000);
	let sign_ms = t.elapsed().as_millis();
	assert_eq!(
		store_a.notes_and_proofs_read(|_, p, _| p.len()),
		4,
		"2000 items in proofs of 512"
	);
	let answers = a.answer(&Digest::default(), true, none);
	let (disk_cost, wire_cost) = (disk(&da, &store_a) - bare_disk, wire(&answers) - bare_wire);

	let t = Instant::now();
	let mut checks = 0;
	for body in &answers {
		b.take(
			&cfg,
			"a",
			body,
			&auth,
			|| true,
			|| {
				checks += 1;
				true
			},
		)
		.unwrap();
	}
	let take_ms = t.elapsed().as_millis();
	assert_eq!(checks, 4);
	assert_eq!(b.list(None, true, &[], none).len(), 1000);
	assert_eq!(b.digest().digest.unwrap().gone.len(), 1000);

	// A proof per item instead: the encoding of one 1-digest proof, on the wire and as a store line.
	let one = NoteProof::sign(&id_a, &[[7; 32]]).unwrap();
	let (dm, _, sm, _) = make_node("m");
	sm.note_proof_put(one.clone()).unwrap();
	let (each_disk, each_wire) = (disk(&dm, &sm), sc_proto::codec::to_cbor(&one).unwrap().len());
	let (naive_disk, naive_wire) = (2000 * each_disk, 2000 * each_wire);
	assert!(
		wire_cost * 20 < naive_wire,
		"batched {wire_cost} B vs a proof per item {naive_wire} B"
	);
	assert!(
		disk_cost * 20 < naive_disk,
		"batched {disk_cost} B vs a proof per item {naive_disk} B"
	);
	eprintln!(
		"full set, 1000 notes of 2 KiB and 1000 removals: notes alone {bare_wire} B on the wire ({} bodies), \
		 {bare_disk} B on disk; batched proofs add {wire_cost} B and {disk_cost} B (4 proofs, sign {sign_ms} ms, \
		 take {take_ms} ms); a proof per item would add {naive_wire} B and {naive_disk} B",
		answers.len()
	);
}

/// A note passed on after its own proof gave way to a larger one held here goes with the proof this node kept, and
/// an upgraded note that a full table evicted is not passed on.
#[test]
fn a_note_passed_on_goes_with_the_proof_kept_here_and_an_evicted_one_not_at_all() {
	let (_d, _id_a, _s, a) = make_node("a");
	let id_w = Identity::generate("w");
	let auth = auth_map(&[(&id_w, true)]);
	let cfg = NotesConfig::default();
	let ns: Vec<Note> = (1..=8).map(|i| note(i, "w", "p", u64::from(i))).collect();
	let digests: Vec<[u8; 32]> = ns.iter().map(note_digest).collect();
	let merged = NoteProof::sign(&id_w, &digests).unwrap();
	// `a` missed note 2 in transit but holds note 8 under the writer's merged proof.
	let body = NotesBody {
		notes: vec![ns[7].clone()],
		proofs: vec![merged.clone()],
		..Default::default()
	};
	a.take(&cfg, "b", &body, &auth, || true, || true).unwrap();
	// Note 2 comes later with its own proof: `a` keeps the merged proof and passes note 2 on with it.
	let body = NotesBody {
		notes: vec![ns[1].clone()],
		proofs: vec![NoteProof::sign(&id_w, &[digests[1]]).unwrap()],
		..Default::default()
	};
	let t = a.take(&cfg, "b", &body, &auth, || true, || true).unwrap();
	assert_eq!((t.kept, ids(&t.fresh.notes)), (1, vec![2]));
	assert_eq!(
		t.fresh.proofs.iter().map(NoteProof::id).collect::<Vec<_>>(),
		[merged.id()],
		"passed on with the proof `a` holds for it"
	);

	// An older note held unsigned, upgraded and evicted by the same body, is not passed on.
	let (_d, _id_c, _s, c) = make_node("c");
	let id_o = Identity::generate("o");
	let small = NotesConfig {
		total: 2,
		..Default::default()
	};
	let old = note(1, "o", "p", 10);
	let body = NotesBody {
		notes: vec![old.clone()],
		..Default::default()
	};
	c.take(&small, "o", &body, auth_map(&[(&id_o, false)]), || true, || true)
		.unwrap();
	let body = sign_notes(&id_o, vec![old, note(2, "o", "p", 20), note(3, "o", "p", 30)]);
	let t = c
		.take(&small, "o", &body, auth_map(&[(&id_o, true)]), || true, || true)
		.unwrap();
	assert_eq!(ids(&c.list(None, true, &[], none)), [3, 2]);
	assert_eq!(ids(&t.fresh.notes), [2, 3], "the evicted note 1 is not passed on");
}

/// A held note a session's hook skipped while it was hidden reaches that session once its proof arrives, with the
/// note or alone, and only once.
#[test]
fn a_note_shown_once_its_proof_arrives_reaches_a_session_that_ran_while_it_was_hidden() {
	let (_d, _id_a, _s, a) = make_node("a");
	let id_w = Identity::generate("w");
	let cfg = NotesConfig::default();
	let (x, y) = (note(1, "w", "p", 10), note(2, "w", "p", 20));
	let body = NotesBody {
		notes: vec![x.clone(), y.clone()],
		..Default::default()
	};
	a.take(&cfg, "w", &body, auth_map(&[(&id_w, false)]), || true, || true)
		.unwrap();
	let s = SessionAddr {
		node: "a".into(),
		agent: "claude".into(),
		id: "s1".into(),
	};
	// `w` now signs: both notes are hidden, so the hook shows none of them.
	let w_signs = |w: &str| w == "w";
	assert!(a.for_session(&s, "p", w_signs).is_empty());
	let auth = auth_map(&[(&id_w, true)]);
	a.take(&cfg, "w", &sign_notes(&id_w, vec![x]), &auth, || true, || true)
		.unwrap();
	assert_eq!(ids(&a.for_session(&s, "p", w_signs)), [1], "upgraded with its note");
	let proof_alone = NotesBody {
		proofs: sign_notes(&id_w, vec![y]).proofs,
		..Default::default()
	};
	let t = a.take(&cfg, "w", &proof_alone, &auth, || true, || true).unwrap();
	assert_eq!(t.upgraded, 1);
	assert_eq!(
		ids(&a.for_session(&s, "p", w_signs)),
		[2],
		"shown by a proof that came alone"
	);
	assert!(a.for_session(&s, "p", w_signs).is_empty(), "each only once");
}

/// A peer that floods bodies makes `take` do only what its allowances pay for: a body that paid nothing costs no
/// pass over the store, one that paid costs at most three, and each body asks at most once past an allowance.
#[test]
fn a_flooding_peer_cannot_make_take_work_past_its_allowance() {
	let (_d, _id_a, _s, a) = make_node("a");
	let id_b = Identity::generate("b");
	let auth = auth_map(&[(&id_b, true)]);
	let cfg = NotesConfig::default();
	let held: Vec<Note> = (1..=50).map(|i| note(i, "b", "p", u64::from(i))).collect();
	a.take(&cfg, "b", &sign_notes(&id_b, held.clone()), &auth, || true, || true)
		.unwrap();
	let sha = |k: u32| sc_proto::pq::sha3_256(&k.to_be_bytes());
	let irrelevant = NoteProof::sign(&id_b, &[sha(0)]).unwrap();
	let wide = NoteProof::sign(&id_b, &(1..=512).map(sha).collect::<Vec<_>>()).unwrap();
	let removals: Vec<NoteGone> = (0..3000u32)
		.map(|i| {
			let mut id = [9u8; 16];
			id[..4].copy_from_slice(&i.to_be_bytes());
			NoteGone {
				id: MsgId(id),
				ts_ms: 10,
				node: "b".into(),
			}
		})
		.collect();
	let bodies = [
		NotesBody {
			proofs: vec![NoteProof {
				node: "b".into(),
				digests: vec![7; 33],
				sig: vec![1],
			}],
			..Default::default()
		},
		NotesBody {
			proofs: vec![irrelevant.clone()],
			..Default::default()
		},
		NotesBody {
			proofs: vec![
				NoteProof {
					node: "z".into(),
					..irrelevant
				};
				PROOFS_PER_BODY
			],
			..Default::default()
		},
		NotesBody {
			gone: removals,
			..Default::default()
		},
		NotesBody {
			proofs: vec![wide; PROOFS_PER_BODY],
			..Default::default()
		},
		sign_notes(&id_b, vec![held[0].clone()]),
	];
	let (mut item_asks, mut items_paid, mut proof_asks, mut proofs_paid) = (0, 0, 0, 0);
	let before = a.passes.load(std::sync::atomic::Ordering::Relaxed);
	let rounds = 100;
	for _ in 0..rounds {
		for body in &bodies {
			a.take(
				&cfg,
				"b",
				body,
				&auth,
				|| {
					item_asks += 1;
					let ok = items_paid < 20;
					items_paid += usize::from(ok);
					ok
				},
				|| {
					proof_asks += 1;
					let ok = proofs_paid < 10;
					proofs_paid += usize::from(ok);
					ok
				},
			)
			.unwrap();
		}
	}
	let passes = a.passes.load(std::sync::atomic::Ordering::Relaxed) - before;
	let sent = rounds * bodies.len();
	assert_eq!((items_paid, proofs_paid), (20, 10));
	assert!(
		passes <= 3 * (items_paid + proofs_paid),
		"{passes} passes for {sent} bodies"
	);
	assert!(item_asks <= items_paid + sent, "{item_asks} asks");
	assert!(proof_asks <= proofs_paid + sent, "{proof_asks} asks");
	assert_eq!(a.list(None, true, &[], none).len(), 50);
}

/// A writer's proof that touches two larger held proofs but would not replace them is never written, and sending it
/// again and again costs one pass each.
#[test]
fn a_proof_that_only_touches_larger_ones_is_not_written_and_costs_one_pass() {
	let (d, _id_a, _s, a) = make_node("a");
	let id_b = Identity::generate("b");
	let auth = auth_map(&[(&id_b, true)]);
	let cfg = NotesConfig::default();
	let first: Vec<Note> = (1..=5).map(|i| note(i, "b", "p", u64::from(i))).collect();
	let second: Vec<Note> = (6..=10).map(|i| note(i, "b", "p", u64::from(i))).collect();
	for batch in [&first, &second] {
		a.take(&cfg, "b", &sign_notes(&id_b, batch.clone()), &auth, || true, || true)
			.unwrap();
	}
	let mut ds: Vec<[u8; 32]> = (0..510u32).map(|k| sc_proto::pq::sha3_256(&k.to_be_bytes())).collect();
	ds.extend([note_digest(&first[0]), note_digest(&second[0])]);
	let junk = NotesBody {
		proofs: vec![NoteProof::sign(&id_b, &ds).unwrap()],
		..Default::default()
	};
	let file = d.path().join("state/notes.jsonl");
	let size = std::fs::metadata(&file).unwrap().len();
	let before = a.passes.load(std::sync::atomic::Ordering::Relaxed);
	for _ in 0..20 {
		a.take(&cfg, "b", &junk, &auth, || true, || true).unwrap();
	}
	assert_eq!(std::fs::metadata(&file).unwrap().len(), size, "nothing written");
	assert_eq!(a.passes.load(std::sync::atomic::Ordering::Relaxed) - before, 20);
	// A held note with a smaller proof of its own is checked, but the proof is not chosen, so not written.
	for _ in 0..5 {
		a.take(
			&cfg,
			"b",
			&sign_notes(&id_b, vec![first[0].clone()]),
			&auth,
			|| true,
			|| true,
		)
		.unwrap();
	}
	assert_eq!(
		std::fs::metadata(&file).unwrap().len(),
		size,
		"no proof written to be dropped"
	);
	assert_eq!(a.list(None, true, &[], none).len(), 10);
}
