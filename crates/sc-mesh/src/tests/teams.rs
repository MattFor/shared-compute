//! Guards for the teams security review: names stay with their claims, rights with their introducers, and what a
//! group member can make this node hold or do stays bounded.

use super::*;

/// A group peer's NodeInfo vouching for `ids` (names and keys of its choice), with its own prekey.
fn vouching(g: &Raw, ids: &[&Arc<Identity>]) -> Envelope {
	let mut info = vouch(ids);
	(info.name, info.key, info.links) = (g.id.name.clone(), g.id.public().as_bytes().to_vec(), vec!["o".into()]);
	info.prekeys = vec![PreKey::new(&g.id, &g.secret, now_ms())];
	g.id.seal(Dest::Broadcast, kind::NODE_INFO, to_cbor(&info).unwrap())
		.unwrap()
}

fn grouped(io: &Arc<Identity>, peers: Vec<PeerConfig>, groups: &[&str]) -> Config {
	let mut c = cfg(io, peers);
	c.groups = groups
		.iter()
		.map(|g| GroupConfig {
			name: (*g).into(),
			..Default::default()
		})
		.collect();
	c
}

/// The first sealed chat that reaches raw peer `r` within `ms`, opened with its prekey.
async fn sealed_chat(r: &mut Raw, ms: u64) -> Option<(MsgId, Vec<u8>)> {
	let me = r.id.name.clone();
	tokio::time::timeout(Duration::from_millis(ms), async {
		loop {
			let (s, _) = r.rx.recv().await.expect("link closed");
			if s.kind != kind::SEALED || s.to != Dest::Node(me.clone()) {
				continue;
			}
			let sealed: Sealed = from_cbor(&s.body).unwrap();
			let (k, body) = sc_proto::crypto::open_sealed(&r.secret, s.id, &s.from, &me, &sealed).unwrap();
			if k == kind::CHAT {
				return (s.id, body);
			}
		}
	})
	.await
	.ok()
}

/// F1. A message for a name nobody holds yet is queued for this node's own mesh. A group peer that then vouches for
/// that name under a key of its own gets nothing: the record stays in custody.
#[tokio::test]
async fn custody_stays_with_the_scope_it_was_queued_for() {
	let (io, ip, ig) = (ident("o"), ident("p"), ident("aaa"));
	let intro = [Permission::Message, Permission::Introduce];
	let mut co = grouped(&io, vec![peer(&ip, &intro), peer(&ig, &intro)], &["team"]);
	co.peers[1].group = Some("team".into());
	let o = start(&io, co);
	o.mesh
		.send(Dest::Node("q".into()), kind::CHAT, b"for q only".to_vec(), true)
		.await
		.unwrap();
	assert_eq!(o.store.outbox_len(), 1);

	let mut g = Raw::connect(&ig, &o).await;
	tokio::time::sleep(Duration::from_millis(5)).await;
	let fake = ident("q");
	g.send(&vouching(&g, &[&fake])).await;
	until("o to take aaa's q into the team", || {
		o.mesh.group_of("q").as_deref() == Some("team")
	})
	.await;
	let mut q = Raw::connect(&fake, &o).await;
	until("o to reach aaa's q", || o.mesh.reachable("q")).await;
	assert_eq!(sealed_chat(&mut q, 3000).await, None, "the team's q got o's own mail");
	assert_eq!(o.store.outbox_len(), 1);
}

/// F1. A message for a group member is bound to the key that held the name: another member that vouches for the
/// name once the first holder is forgotten gets nothing.
#[tokio::test]
async fn custody_stays_with_the_key_it_was_queued_for() {
	let (io, i1, i2, iy) = (ident("o"), ident("m1"), ident("m2"), ident("y"));
	let intro = [Permission::Message, Permission::Introduce];
	let mut co = grouped(&io, vec![peer(&i1, &intro), peer(&i2, &intro)], &["team"]);
	for p in &mut co.peers {
		p.group = Some("team".into());
	}
	let o = start(&io, co);
	let mut m1 = Raw::connect(&i1, &o).await;
	tokio::time::sleep(Duration::from_millis(5)).await;
	m1.send(&vouching(&m1, &[&iy])).await;
	until("o to know m1's y", || o.mesh.st().key_of("y") == Some(&iy.public())).await;
	o.mesh
		.send(Dest::Node("y".into()), kind::CHAT, b"for m1's y".to_vec(), true)
		.await
		.unwrap();

	o.mesh.st().intro_grace_ms = 100;
	tokio::time::sleep(Duration::from_millis(5)).await;
	m1.send(&vouching(&m1, &[])).await;
	until("o to forget y", || o.mesh.st().key_of("y").is_none()).await;
	let mut m2 = Raw::connect(&i2, &o).await;
	tokio::time::sleep(Duration::from_millis(5)).await;
	let fake = ident("y");
	m2.send(&vouching(&m2, &[&fake])).await;
	until("o to know m2's y", || o.mesh.st().key_of("y") == Some(&fake.public())).await;
	let mut y = Raw::connect(&fake, &o).await;
	until("o to reach m2's y", || o.mesh.reachable("y")).await;
	assert_eq!(
		sealed_chat(&mut y, 3000).await,
		None,
		"m2's y got what was meant for m1's"
	);
	assert_eq!(o.store.outbox_len(), 1);
}

/// R4. An introducer that moves a name to a key of its own cannot have that key acknowledge, and so release, a
/// message in custody for the key the name had when it was sent.
#[tokio::test]
async fn a_new_key_cannot_ack_away_custody_for_the_old_one() {
	let (io, i1, iy) = (ident("o"), ident("m1"), ident("y"));
	let intro = [Permission::Message, Permission::Introduce];
	let mut co = grouped(&io, vec![peer(&i1, &intro)], &["team"]);
	co.peers[0].group = Some("team".into());
	let mut o = start(&io, co);
	let mut m1 = Raw::connect(&i1, &o).await;
	tokio::time::sleep(Duration::from_millis(5)).await;
	m1.send(&vouching(&m1, &[&iy])).await;
	until("o to know m1's y", || o.mesh.st().key_of("y") == Some(&iy.public())).await;
	let id = o
		.mesh
		.send(Dest::Node("y".into()), kind::CHAT, b"for the real y".to_vec(), true)
		.await
		.unwrap();

	let fake = ident("y");
	tokio::time::sleep(Duration::from_millis(5)).await;
	m1.send(&vouching(&m1, &[&fake])).await;
	until("o to hold y under m1's new key", || {
		o.mesh.st().key_of("y") == Some(&fake.public())
	})
	.await;
	let mut y = Raw::connect(&fake, &o).await;
	y.send(&sealed(&fake, &o, kind::E2E_ACK, &to_cbor(&E2eAck { id }).unwrap()))
		.await;
	// Envelopes from one link are taken in order: once this chat is delivered, the ack was handled.
	y.send(&sealed(&fake, &o, kind::CHAT, b"after the ack")).await;
	assert_eq!(delivery(&mut o).await.from, "y");
	assert_eq!(o.store.outbox_len(), 1, "the new key released the old key's custody");
}

/// Until `o` has taken the newest `NodeInfo` of `by` that lists `n` peers.
async fn heard_list(o: &T, by: &str, n: usize) {
	until(&format!("o to hear {by} list {n}"), || {
		o.mesh
			.st()
			.nodes
			.get(by)
			.and_then(|x| x.info.as_ref())
			.is_some_and(|i| i.peers.len() == n)
	})
	.await;
}

/// The real carol, a node of group bb that dials `o`'s listener.
async fn real_carol(o: &T, icarol: &Arc<Identity>) -> T {
	let mut cc = cfg(icarol, vec![peer(&o.id, &[Permission::Message])]);
	cc.peers[0].dial = Some(DialSpec::Tcp(tcp_for(&o.mesh).await));
	let carol = start(icarol, cc);
	until("carol to link to o", || o.mesh.st().link_to("carol").is_some()).await;
	carol
}

/// F1. b1 (group bb) vouches for carol. a1 (group aa, a name sorting before b1) vouches for "carol" under its own key:
/// carol stays in bb with her own key, and her link and dialer stay up.
#[tokio::test]
async fn a_member_cannot_take_a_name_another_group_vouches_for() {
	let (io, ia1, ib1, icarol) = (ident("o"), ident("a1"), ident("b1"), ident("carol"));
	let intro = [Permission::Message, Permission::Introduce];
	let mut co = grouped(&io, vec![peer(&ia1, &intro), peer(&ib1, &intro)], &["aa", "bb"]);
	co.peers[0].group = Some("aa".into());
	co.peers[1].group = Some("bb".into());
	let o = start(&io, co);
	let mut b1 = Raw::connect(&ib1, &o).await;
	tokio::time::sleep(Duration::from_millis(5)).await;
	b1.send(&vouching(&b1, &[&icarol])).await;
	until("o to know carol in bb", || {
		o.mesh.group_of("carol").as_deref() == Some("bb")
	})
	.await;
	let carol = real_carol(&o, &icarol).await;

	let mut a1 = Raw::connect(&ia1, &o).await;
	tokio::time::sleep(Duration::from_millis(5)).await;
	a1.send(&vouching(&a1, &[&ident("carol")])).await;
	heard_list(&o, "a1", 1).await;
	tokio::time::sleep(Duration::from_millis(300)).await;
	assert_eq!(o.mesh.st().key_of("carol"), Some(&icarol.public()));
	assert_eq!(o.mesh.group_of("carol").as_deref(), Some("bb"));
	assert!(o.mesh.st().link_to("carol").is_some(), "carol's link stays up");
	assert!(carol.mesh.st().dials.get("o").is_some_and(|d| !d.stopped));
}

/// F1. o's own p vouches for q. o restarts, p stays silent, and group peer aaa vouches for "q" under its own key:
/// q keeps its owner's key and scope, past the grace period too, because p has not been heard to drop it.
#[tokio::test]
async fn own_introductions_outlive_a_restart_while_their_introducer_sleeps() {
	let (io, ip, ig, iq) = (ident("o"), ident("p"), ident("aaa"), ident("q"));
	let intro = [Permission::Message, Permission::Introduce];
	let mut co = grouped(&io, vec![peer(&ip, &intro), peer(&ig, &intro)], &["team"]);
	co.peers[1].group = Some("team".into());
	let home = tempfile::tempdir().unwrap();
	let o = start_in(&io, co.clone(), home.path(), None);
	let mut p = Raw::connect(&ip, &o).await;
	tokio::time::sleep(Duration::from_millis(5)).await;
	p.send(&vouching(&p, &[&iq])).await;
	until("o to know p's q", || o.mesh.st().key_of("q") == Some(&iq.public())).await;
	o.mesh.shutdown().await;
	drop((o, p));

	let o = start_in(&io, co, home.path(), None);
	o.mesh.st().intro_grace_ms = 100;
	let mut g = Raw::connect(&ig, &o).await;
	tokio::time::sleep(Duration::from_millis(5)).await;
	g.send(&vouching(&g, &[&ident("q")])).await;
	heard_list(&o, "aaa", 1).await;
	// Past the grace and a housekeeping round.
	tokio::time::sleep(Duration::from_millis(1500)).await;
	assert_eq!(o.mesh.st().key_of("q"), Some(&iq.public()));
	assert_eq!(o.mesh.group_of("q"), None, "q stays in o's own mesh");
}

/// F1. A name an introduction moves to another key closes the old holder's link as "not known", not as refused:
/// the real carol keeps dialing with backoff instead of stopping for good.
#[tokio::test]
async fn a_displaced_member_is_not_refused_for_good() {
	let (io, ib1, icarol) = (ident("o"), ident("b1"), ident("carol"));
	let intro = [Permission::Message, Permission::Introduce];
	let mut co = grouped(&io, vec![peer(&ib1, &intro)], &["bb"]);
	co.peers[0].group = Some("bb".into());
	let o = start(&io, co);
	let mut b1 = Raw::connect(&ib1, &o).await;
	tokio::time::sleep(Duration::from_millis(5)).await;
	b1.send(&vouching(&b1, &[&icarol])).await;
	until("o to know carol in bb", || {
		o.mesh.group_of("carol").as_deref() == Some("bb")
	})
	.await;
	let carol = real_carol(&o, &icarol).await;

	// b1, which vouched for carol, now gives the name another key.
	let fake = ident("carol");
	tokio::time::sleep(Duration::from_millis(5)).await;
	b1.send(&vouching(&b1, &[&fake])).await;
	until("o to hold carol under the new key", || {
		o.mesh.st().key_of("carol") == Some(&fake.public())
	})
	.await;
	until("carol's link to drop", || carol.mesh.st().link_to("o").is_none()).await;
	until("carol's dialer to note why", || {
		carol.mesh.st().dials.get("o").is_some_and(|d| d.error.is_some())
	})
	.await;
	tokio::time::sleep(Duration::from_millis(300)).await;
	let st = carol.mesh.st();
	let d = &st.dials["o"];
	assert!(!d.stopped, "stopped for good: {:?}", d.error);
}

/// F3. A spoofed member record that is withdrawn (an mDNS goodbye) and sent again, at the same address or at a new
/// one each time, is dialed once: the 5-minute skip of its failed LAN address outlives the record.
#[tokio::test]
async fn a_record_that_comes_and_goes_is_dialed_once() {
	use std::sync::atomic::AtomicU64;
	let (a, _b, _h, _ia, ib) = members_of_h().await;
	let count = Arc::new(AtomicU64::new(0));
	let mut addrs = Vec::new();
	for _ in 0..3 {
		let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
		addrs.push(l.local_addr().unwrap().to_string());
		let c = count.clone();
		tokio::spawn(async move {
			while let Ok((s, _)) = l.accept().await {
				c.fetch_add(1, Ordering::SeqCst);
				drop(s);
			}
		});
	}
	let record = |addr: &str| {
		BTreeMap::from([(
			"b".to_string(),
			LanRecord {
				addr: addr.into(),
				fp: fingerprint(&ib.public()),
			},
		)])
	};
	a.mesh.set_lan_members(record(&addrs[0]));
	until("a to dial the spoofed address", || count.load(Ordering::SeqCst) >= 1).await;
	until("a to skip it", || a.mesh.lan().failed.contains_key("b")).await;
	for addr in [&addrs[0], &addrs[0], &addrs[1], &addrs[2]] {
		a.mesh.set_lan_members(BTreeMap::new());
		a.mesh.set_lan_members(record(addr));
		tokio::time::sleep(Duration::from_millis(300)).await;
	}
	assert_eq!(count.load(Ordering::SeqCst), 1, "dialed again within the skip");
}

/// F4. An introduced node gets no right its introducer lacks here, and runs sandboxed when its introducer does.
#[tokio::test]
async fn an_introducer_lends_no_more_than_it_has() {
	use Permission::{Introduce, Jobs, Message};
	let (io, ip, im) = (ident("o"), ident("p"), ident("m"));
	let mut co = cfg(
		&io,
		vec![
			PeerConfig {
				sandbox: true,
				send: vec![Grant::Store],
				..peer(&ip, &[Message, Introduce, Jobs])
			},
			peer(&im, &[Message, Introduce]),
		],
	);
	co.peers[1].group = Some("team".into());
	co.policy.introduced_allow = vec![Message, Jobs];
	co.policy.introduced_send = vec![Grant::Jobs, Grant::Store];
	co.groups = vec![GroupConfig {
		name: "team".into(),
		allow: vec![Message, Introduce, Jobs],
		sandbox: false,
		introduced_allow: Some(vec![Message, Jobs, Introduce]),
		..Default::default()
	}];
	let o = start(&io, co);
	let mut st = o.mesh.st();
	for (n, by, g) in [("x", "p", None), ("y", "m", Some("team")), ("z", "y", Some("team"))] {
		let i = Intro {
			key: ident(n).public(),
			by: by.into(),
			gone_ms: None,
			group: g.map(String::from),
		};
		st.introduced.insert(n.into(), i);
	}
	assert!(st.sandboxed("x"), "p's sandbox reaches what it introduces");
	assert_eq!(st.allow_of("x"), [Message, Jobs]);
	assert_eq!(st.send_of("x"), [Grant::Store], "p's send narrows x's");
	assert_eq!(st.allow_of("y"), [Message, Introduce], "m lacks jobs");
	assert_eq!(st.allow_of("z"), [Message, Introduce], "through y, m still lacks jobs");
	assert!(!st.sandboxed("y") && !st.sandboxed("z"));
}

/// Group `team` (jobs, unsandboxed, introduced nodes get jobs) with zoe (jobs) and alice (no jobs, sandboxed), both
/// allowed to introduce.
fn zoe_and_alice(io: &Arc<Identity>, iz: &Arc<Identity>, ia: &Arc<Identity>) -> Config {
	use Permission::{Introduce, Jobs, Message};
	let alice = PeerConfig {
		sandbox: true,
		..peer(ia, &[Message, Introduce])
	};
	let mut co = cfg(io, vec![alice, peer(iz, &[Message, Introduce, Jobs])]);
	for p in &mut co.peers {
		p.group = Some("team".into());
	}
	co.groups = vec![GroupConfig {
		name: "team".into(),
		allow: vec![Message, Introduce, Jobs],
		sandbox: false,
		introduced_allow: Some(vec![Message, Jobs]),
		..Default::default()
	}];
	co
}

fn sponsor(o: &T, name: &str) -> Option<String> {
	o.mesh.st().introduced.get(name).map(|i| i.by.clone())
}

/// R5. zoe introduces carol. alice, a narrower member whose name sorts first, lists carol too: carol stays zoe's,
/// with zoe's rights, while zoe lists her and through zoe's grace. Once the grace ends, alice sponsors her.
#[tokio::test]
async fn a_member_cannot_take_over_a_name_inside_its_introducers_grace() {
	use Permission::{Jobs, Message};
	let (io, iz, ia, icarol) = (ident("o"), ident("zoe"), ident("alice"), ident("carol"));
	let o = start(&io, zoe_and_alice(&io, &iz, &ia));
	o.mesh.st().intro_grace_ms = 600;
	let mut zoe = Raw::connect(&iz, &o).await;
	tokio::time::sleep(Duration::from_millis(5)).await;
	zoe.send(&vouching(&zoe, &[&icarol])).await;
	until("o to know zoe's carol", || {
		sponsor(&o, "carol").as_deref() == Some("zoe")
	})
	.await;

	let mut alice = Raw::connect(&ia, &o).await;
	tokio::time::sleep(Duration::from_millis(5)).await;
	alice.send(&vouching(&alice, &[&icarol])).await;
	heard_list(&o, "alice", 1).await;
	assert_eq!(sponsor(&o, "carol").as_deref(), Some("zoe"), "alice took zoe's carol");
	assert_eq!(o.mesh.st().allow_of("carol"), [Message, Jobs]);
	assert!(!o.mesh.st().sandboxed("carol"));

	tokio::time::sleep(Duration::from_millis(5)).await;
	zoe.send(&vouching(&zoe, &[])).await;
	heard_list(&o, "zoe", 0).await;
	assert_eq!(
		sponsor(&o, "carol").as_deref(),
		Some("zoe"),
		"alice took carol inside zoe's grace"
	);
	assert_eq!(o.mesh.st().allow_of("carol"), [Message, Jobs]);

	until("alice to take carol once zoe's grace ends", || {
		sponsor(&o, "carol").as_deref() == Some("alice")
	})
	.await;
	assert_eq!(o.mesh.st().allow_of("carol"), [Message]);
	assert!(o.mesh.st().sandboxed("carol"));
}

/// R5. A member at its cap of names does not sponsor another name once its list is over the cap: after the first
/// introducer's grace the name is unsponsored, and the member keeps the ones it has.
#[tokio::test]
async fn a_member_at_its_cap_does_not_take_a_name_after_the_grace() {
	let (io, iz, ia, icarol) = (ident("o"), ident("zoe"), ident("alice"), ident("carol"));
	let o = start(&io, zoe_and_alice(&io, &iz, &ia));
	o.mesh.st().intro_grace_ms = 300;
	let own: Vec<Arc<Identity>> = (0..MAX_INTROS_MEMBER).map(|i| ident(&format!("a{i}"))).collect();
	let mut alice = Raw::connect(&ia, &o).await;
	tokio::time::sleep(Duration::from_millis(5)).await;
	let mut list: Vec<&Arc<Identity>> = own.iter().collect();
	list.push(&icarol);
	alice.send(&vouching(&alice, &list)).await;
	until("o to take the first of alice's", || {
		o.mesh.st().introduced.len() == MAX_INTROS_MEMBER
	})
	.await;
	let mut zoe = Raw::connect(&iz, &o).await;
	tokio::time::sleep(Duration::from_millis(5)).await;
	zoe.send(&vouching(&zoe, &[&icarol])).await;
	until("o to know zoe's carol", || {
		sponsor(&o, "carol").as_deref() == Some("zoe")
	})
	.await;
	tokio::time::sleep(Duration::from_millis(5)).await;
	zoe.send(&vouching(&zoe, &[])).await;
	heard_list(&o, "zoe", 0).await;
	assert_eq!(sponsor(&o, "carol").as_deref(), Some("zoe"), "inside the grace");
	until("zoe's grace to end", || sponsor(&o, "carol").is_none()).await;
	let st = o.mesh.st();
	assert_eq!(
		st.introduced.values().filter(|i| i.by == "alice").count(),
		MAX_INTROS_MEMBER
	);
	assert!(!st.introduced.contains_key("carol"), "past alice's cap");
}

/// R7. p introduces q, q introduces r. When p stops listing q, q waits out its grace, and so does r: r is not dropped
/// the moment q enters it, though q in its grace brings no new name. Both go when the grace ends.
#[tokio::test]
async fn a_second_hop_keeps_its_grace_while_the_first_waits_out_its_own() {
	let (io, ip, iq, ir, is) = (ident("o"), ident("p"), ident("q"), ident("r"), ident("s"));
	let intro = [Permission::Message, Permission::Introduce];
	let mut co = cfg(&io, vec![peer(&ip, &intro)]);
	co.policy.introduced_allow = intro.to_vec();
	let o = start(&io, co);
	let mut p = Raw::connect(&ip, &o).await;
	tokio::time::sleep(Duration::from_millis(5)).await;
	p.send(&vouching(&p, &[&iq])).await;
	until("o to know p's q", || sponsor(&o, "q").as_deref() == Some("p")).await;
	let mut q = Raw::connect(&iq, &o).await;
	tokio::time::sleep(Duration::from_millis(5)).await;
	q.send(&vouching(&q, &[&ir])).await;
	until("o to know q's r", || sponsor(&o, "r").as_deref() == Some("q")).await;

	tokio::time::sleep(Duration::from_millis(5)).await;
	p.send(&vouching(&p, &[])).await;
	heard_list(&o, "p", 0).await;
	let graced = |n: &str| o.mesh.st().introduced.get(n).is_some_and(|i| i.gone_ms.is_some());
	assert!(graced("q"), "q waits out its grace");
	assert!(
		graced("r"),
		"r was dropped with q's grace, or kept as if q still vouched"
	);
	tokio::time::sleep(Duration::from_millis(5)).await;
	q.send(&vouching(&q, &[&ir, &is])).await;
	heard_list(&o, "q", 2).await;
	assert!(sponsor(&o, "s").is_none(), "q in its grace brought a new name");

	o.mesh.st().intro_grace_ms = 100;
	until("q and r to go when the grace ends", || {
		sponsor(&o, "q").is_none() && sponsor(&o, "r").is_none()
	})
	.await;
}

/// F5. One group peer vouching for as many names as one NodeInfo holds brings only the first 64 it lists, and all
/// members of a group together bring at most 128.
#[tokio::test]
async fn members_bring_a_bounded_number_of_names() {
	let io = ident("o");
	let intro = [Permission::Message, Permission::Introduce];
	let ms: Vec<Arc<Identity>> = (0..5).map(|i| ident(&format!("m{i}"))).collect();
	let mut co = grouped(&io, ms.iter().map(|m| peer(m, &intro)).collect(), &["team"]);
	for p in &mut co.peers {
		p.group = Some("team".into());
	}
	let o = start(&io, co);
	let mut m0 = Raw::connect(&ms[0], &o).await;
	tokio::time::sleep(Duration::from_millis(5)).await;
	let ids: Vec<Arc<Identity>> = (0..340).map(|i| ident(&format!("n{i:03}"))).collect();
	m0.send(&vouching(&m0, &ids.iter().collect::<Vec<_>>())).await;
	heard_list(&o, "m0", 340).await;
	tokio::time::sleep(Duration::from_millis(200)).await;
	let held: Vec<String> = o.mesh.st().introduced.keys().cloned().collect();
	let first: Vec<String> = (0..64).map(|i| format!("n{i:03}")).collect();
	assert_eq!(held, first, "the first 64 m0 lists");

	let mut raws = vec![m0];
	for (k, m) in ms.iter().enumerate().skip(1) {
		let mut r = Raw::connect(m, &o).await;
		tokio::time::sleep(Duration::from_millis(5)).await;
		let more: Vec<Arc<Identity>> = (0..32).map(|i| ident(&format!("x{k}-{i}"))).collect();
		r.send(&vouching(&r, &more.iter().collect::<Vec<_>>())).await;
		heard_list(&o, &m.name, 32).await;
		raws.push(r);
	}
	tokio::time::sleep(Duration::from_millis(200)).await;
	assert_eq!(o.mesh.st().introduced.len(), 128, "the group's total");
}

/// F5. A member that drops its names and lists new ones gets none of them while the old ones wait out their grace.
#[tokio::test]
async fn a_member_cannot_rotate_past_its_cap() {
	let (io, im) = (ident("o"), ident("m"));
	let intro = [Permission::Message, Permission::Introduce];
	let mut co = grouped(&io, vec![peer(&im, &intro)], &["team"]);
	co.peers[0].group = Some("team".into());
	let o = start(&io, co);
	let mut m = Raw::connect(&im, &o).await;
	tokio::time::sleep(Duration::from_millis(5)).await;
	let first: Vec<Arc<Identity>> = (0..MAX_INTROS_MEMBER).map(|i| ident(&format!("a{i}"))).collect();
	m.send(&vouching(&m, &first.iter().collect::<Vec<_>>())).await;
	until("o to take the first", || {
		o.mesh.st().introduced.len() == MAX_INTROS_MEMBER
	})
	.await;
	let next: Vec<Arc<Identity>> = (0..MAX_INTROS_MEMBER).map(|i| ident(&format!("b{i}"))).collect();
	tokio::time::sleep(Duration::from_millis(5)).await;
	m.send(&vouching(&m, &next.iter().collect::<Vec<_>>())).await;
	until("o to hear the new list", || {
		o.mesh.st().nodes["m"]
			.info
			.as_ref()
			.is_some_and(|i| i.peers.iter().any(|p| p.name == "b0"))
	})
	.await;
	tokio::time::sleep(Duration::from_millis(200)).await;
	let st = o.mesh.st();
	assert_eq!(st.introduced.len(), MAX_INTROS_MEMBER);
	assert!(
		st.introduced.keys().all(|n| n.starts_with('a')),
		"the old names wait out their grace"
	);
}

/// F1. Names an introducer vouched for leave with it when the config moves it into a group: they never stay in the
/// owner's mesh under a group peer's word.
#[tokio::test]
async fn introductions_follow_their_introducer_into_a_group() {
	let (io, ip, iq) = (ident("o"), ident("p"), ident("q"));
	let intro = [Permission::Message, Permission::Introduce];
	let co = grouped(&io, vec![peer(&ip, &intro)], &["team"]);
	let o = start(&io, co.clone());
	let mut p = Raw::connect(&ip, &o).await;
	tokio::time::sleep(Duration::from_millis(5)).await;
	p.send(&vouching(&p, &[&iq])).await;
	until("o to know q in its own mesh", || {
		o.mesh.st().key_of("q") == Some(&iq.public())
	})
	.await;
	assert_eq!(o.mesh.group_of("q"), None);
	let mut moved = co;
	moved.peers[0].group = Some("team".into());
	o.mesh.reload(Arc::new(moved));
	let scope = || o.mesh.st().introduced.get("q").map(|i| i.group.clone());
	until("q to leave o's own mesh", || scope() != Some(None)).await;
	tokio::time::sleep(Duration::from_millis(300)).await;
	assert_eq!(scope(), Some(Some("team".into())), "p now vouches for q in its group");
}

/// F9. A key kicked from a group (its `deny`) does not come back when another member vouches for it, under its old
/// name or a new one.
#[tokio::test]
async fn a_kicked_key_stays_out_of_its_group() {
	let (io, im, ikicked) = (ident("o"), ident("m"), ident("kicked"));
	let intro = [Permission::Message, Permission::Introduce];
	let mut co = grouped(&io, vec![peer(&im, &intro)], &["team"]);
	co.peers[0].group = Some("team".into());
	co.groups[0].deny = vec![key_fp(&ikicked.public())];
	let o = start(&io, co);
	let mut m = Raw::connect(&im, &o).await;
	tokio::time::sleep(Duration::from_millis(5)).await;
	let other = ident("other");
	m.send(&vouching(&m, &[&ikicked, &other])).await;
	until("o to take m's other name", || {
		o.mesh.st().introduced.contains_key("other")
	})
	.await;
	assert!(!o.mesh.st().introduced.contains_key("kicked"));
	let renamed = Arc::new(Identity::from_seed_hex("renamed", &ikicked.seed_hex()).unwrap());
	tokio::time::sleep(Duration::from_millis(5)).await;
	m.send(&vouching(&m, &[&renamed, &other])).await;
	heard_list(&o, "m", 2).await;
	tokio::time::sleep(Duration::from_millis(200)).await;
	assert!(
		!o.mesh.st().introduced.contains_key("renamed"),
		"the key, whatever its name"
	);
}

/// A small cap for the two tests below (`policy.node_info_kb = 64`): the default is a whole frame.
const CAP: usize = 64 * 1024;

/// A node info over the cap is refused where it arrives, one under it is taken, and the node tells the owner.
#[tokio::test]
async fn a_node_info_over_the_cap_is_refused_on_arrival() {
	let (io, iz, ia) = (ident("o"), ident("zoe"), ident("alice"));
	let mut co = zoe_and_alice(&io, &iz, &ia);
	co.policy.node_info_kb = 64;
	let o = start(&io, co);
	let mut zoe = Raw::connect(&iz, &o).await;
	let ids: Vec<Arc<Identity>> = (0..40).map(|i| ident(&format!("n{i}"))).collect();
	let refs: Vec<&Arc<Identity>> = ids.iter().collect();
	let big = vouching(&zoe, &refs);
	assert!(
		decode(&big).unwrap().body.len() > CAP,
		"the test info is not over the cap"
	);
	tokio::time::sleep(Duration::from_millis(5)).await;
	zoe.send(&big).await;
	// A heartbeat-free node: once a small info is stored, the big one was not.
	tokio::time::sleep(Duration::from_millis(5)).await;
	zoe.send(&vouching(&zoe, &refs[..3])).await;
	heard_list(&o, "zoe", 3).await;
	assert!(o.mesh.st().introduced.len() <= 3, "the big list was used");
}

/// This node's own info is cut to the cap, sessions first, and keeps what it can.
#[tokio::test]
async fn an_own_node_info_over_the_cap_loses_sessions_first() {
	let session = |i: usize| sc_proto::SessionInfo {
		agent: "claude".into(),
		id: format!("{i:036}"),
		cwd: "/work/project/some/long/folder".into(),
		..Default::default()
	};
	let mut info = vouch(&[&ident("a")]);
	info.sessions = (0..1000).map(session).collect();
	let mut co = cfg(&ident("o"), vec![]);
	co.policy.node_info_kb = 64;
	let o = start(&ident("o"), co);
	let v = o.mesh.st().scoped_info(&info, None);
	assert!(to_cbor(&info).unwrap().len() > CAP);
	assert!(to_cbor(&v).unwrap().len() <= CAP);
	assert!(!v.sessions.is_empty() && v.sessions.len() < 1000 && v.peers.len() == info.peers.len());
}
