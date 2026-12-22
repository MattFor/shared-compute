//! Link beats: what they may say, who gets them, and a node one version older that takes none.

use super::*;

/// A node with this gossip and offline time.
fn quick(id: &Arc<Identity>, peers: Vec<PeerConfig>, gossip_s: u64, offline_s: u64) -> Config {
	let mut c = cfg(id, peers);
	(c.mesh.gossip_s, c.mesh.offline_s) = (gossip_s, offline_s);
	c
}

/// Started as a node one version older: no beats sent, taken or advertised.
fn old(id: &Arc<Identity>, c: Config) -> T {
	let t = start(id, c);
	// The mesh's tasks have not run yet: this test's runtime runs them at its first await.
	t.mesh.st().beat = false;
	t
}

/// The frames `r` gets within `ms` that are not envelopes.
async fn frames(r: &mut Raw, ms: u64) -> Vec<Frame> {
	let mut out = Vec::new();
	let _ = tokio::time::timeout(Duration::from_millis(ms), async {
		while let Some(f) = r.frames.recv().await {
			out.push(f);
		}
	})
	.await;
	out
}

fn beats(fs: &[Frame]) -> Vec<&Beat> {
	fs.iter()
		.filter_map(|f| match f {
			Frame::Beat(b) => Some(b),
			_ => None,
		})
		.collect()
}

fn online(t: &T, n: &str) -> bool {
	t.mesh.nodes().iter().any(|x| x.info.name == n && x.online)
}

fn node(t: &T, n: &str) -> Option<NodeInfo> {
	t.mesh.nodes().into_iter().find(|x| x.info.name == n).map(|x| x.info)
}

#[tokio::test]
async fn a_peer_without_the_feature_gets_signed_gossip_and_no_new_frames() {
	let (ia, ir) = (ident("a"), ident("r"));
	let a = start(&ia, quick(&ia, vec![peer(&ir, &[Permission::Message])], 1, 60));
	let mut r = Raw::connect(&ir, &a).await;
	let fs = frames(&mut r, 3500).await;
	assert!(
		fs.iter().all(|f| matches!(f, Frame::Ping(_) | Frame::Pong(_))),
		"only frames an older node reads: {fs:?}"
	);
	let hbs = heard(&mut r, 0).await;
	let n = hbs
		.iter()
		.filter(|s| s.from == "a" && s.kind == kind::HEARTBEAT)
		.count();
	assert!(n >= 2, "a signed heartbeat every gossip_s, as before: {n}");
}

#[tokio::test]
async fn a_node_one_version_older_interoperates_both_ways() {
	let (ia, ib, io) = (ident("a"), ident("b"), ident("o"));
	let all = |me: &Arc<Identity>| {
		let peers = [&ia, &ib, &io]
			.into_iter()
			.filter(|x| x.name != me.name)
			.map(|x| peer(x, &[Permission::Message]))
			.collect();
		quick(me, peers, 1, 3)
	};
	let a = start(&ia, all(&ia));
	let mut b = start(&ib, all(&ib));
	let mut o = old(&io, all(&io));
	// o - a - b: the older node at one end, a new node relaying.
	link(&o, &a);
	link(&a, &b);
	until("all ready", || o.ready("b") && b.ready("o") && a.ready("o")).await;
	// Longer than offline_s: each keeps the other online on what it sends.
	tokio::time::sleep(Duration::from_secs(5)).await;
	assert!(online(&o, "a") && online(&o, "b") && online(&b, "o") && online(&a, "o"));
	let to_o = a.mesh.links().0.into_iter().find(|l| l.peer == "o").unwrap();
	assert!(
		!to_o.sent.contains_key("beat"),
		"no beat to the older node: {:?}",
		to_o.sent
	);
	o.mesh
		.send(Dest::Node("b".into()), kind::CHAT, b"old to new".to_vec(), false)
		.await
		.unwrap();
	assert_eq!(delivery(&mut b).await.body, b"old to new");
	b.mesh
		.send(Dest::Node("o".into()), kind::CHAT, b"new to old".to_vec(), false)
		.await
		.unwrap();
	assert_eq!(delivery(&mut o).await.body, b"new to old");
}

#[tokio::test]
async fn new_neighbours_trade_beats_for_signed_heartbeats() {
	let (ia, ib) = (ident("a"), ident("b"));
	let a = start(&ia, quick(&ia, vec![peer(&ib, &[Permission::Message])], 1, 3));
	let b = start(&ib, quick(&ib, vec![peer(&ia, &[Permission::Message])], 1, 3));
	b.hb.send_replace(Heartbeat {
		load: sc_proto::Load {
			cpus: 7,
			..Default::default()
		},
		..Default::default()
	});
	link(&a, &b);
	until("ready", || a.ready("b") && b.ready("a")).await;
	tokio::time::sleep(Duration::from_secs(5)).await;
	assert!(online(&a, "b") && online(&b, "a"), "beats keep a neighbour online");
	let l = a.mesh.links().0.into_iter().find(|l| l.peer == "b").unwrap();
	assert!(
		l.received.get("beat").is_some_and(|c| c.frames >= 4),
		"{:?}",
		l.received
	);
	assert!(
		!l.received.contains_key("heartbeat"),
		"no signed heartbeat: {:?}",
		l.received
	);
	assert_eq!(node(&a, "b").unwrap().load.cpus, 7, "a beat carries the load");
	drop(b);
}

#[tokio::test]
async fn a_beat_speaks_only_for_its_link_peer_and_is_never_relayed() {
	let (ia, ib, ir, iq) = (ident("a"), ident("b"), ident("r"), ident("q"));
	let peers = |me: &str| {
		[&ia, &ib, &ir, &iq]
			.into_iter()
			.filter(|x| x.name != me)
			.map(|x| peer(x, &[Permission::Message]))
			.collect()
	};
	let a = start(&ia, quick(&ia, peers("a"), 1, 60));
	let b = start(&ib, quick(&ib, peers("b"), 1, 60));
	link(&a, &b);
	until("ready", || a.ready("b")).await;
	let mut r = Raw::connect_with(&ir, &a, &[FEATURE_BEAT]).await;
	let mut q = Raw::connect_with(&iq, &a, &[FEATURE_BEAT]).await;
	q.announce(&["a"]).await;
	until("a hears r and q", || node(&a, "r").is_some() && node(&a, "q").is_some()).await;
	let before = node(&a, "b").unwrap();
	// r claims a link to b, which b does not list, and a load no one else has.
	let hb = Heartbeat {
		links: vec!["a".into(), "b".into()],
		load: sc_proto::Load {
			cpus: 99,
			..Default::default()
		},
		..Default::default()
	};
	r.frame(&Frame::Beat(Beat { ts_ms: now_ms(), hb })).await;
	until("a takes r's beat", || node(&a, "r").is_some_and(|n| n.load.cpus == 99)).await;
	let after = node(&a, "b").unwrap();
	assert_eq!(
		(after.load.cpus, after.seq),
		(before.load.cpus, before.seq),
		"b is untouched"
	);
	assert_eq!(hops(&a, "r"), Some(1));
	assert!(
		!a.mesh.st().routes.get("b").is_some_and(|r| r.via == "r"),
		"no route through r's claim"
	);
	drop(b);
	// q, also a's neighbour, never hears r's beat in any form.
	let fs = frames(&mut q, 2500).await;
	assert!(beats(&fs).iter().all(|b| b.hb.load.cpus != 99), "a beat is not relayed");
	let got = heard(&mut q, 0).await;
	assert!(
		got.iter().all(|s| s.from != "r" || s.kind != kind::HEARTBEAT),
		"nor turned into a heartbeat of r's"
	);
}

#[tokio::test]
async fn a_group_link_beats_the_group_view_and_answers_only_for_the_group() {
	use sc_proto::SessionInfo;
	let (io, ip, ig) = (ident("o"), ident("p"), ident("aaa"));
	let mut co = quick(&io, vec![peer(&ip, &[Permission::Message]), peer(&ig, &[])], 1, 60);
	co.peers[1].group = Some("team".into());
	co.peers[1].allow = vec![Permission::Message];
	co.groups = vec![GroupConfig {
		name: "team".into(),
		allow: vec![Permission::Message],
		..Default::default()
	}];
	let o = start(&io, co);
	let p = start(&ip, quick(&ip, vec![peer(&io, &[Permission::Message])], 1, 60));
	o.local.send_replace(NodeInfo {
		sessions: vec![SessionInfo {
			node: "o".into(),
			agent: "tester".into(),
			id: "1".into(),
			..Default::default()
		}],
		..vouch(&[&ip, &ig])
	});
	o.hb.send_replace(Heartbeat {
		presence: Presence {
			focus: Some("terminal".into()),
			..Default::default()
		},
		net: sc_proto::NetInfo {
			uplink: "wifi".into(),
			iface: "wlp3s0".into(),
			metered: false,
		},
		..Default::default()
	});
	link(&o, &p);
	until("o hears p", || o.ready("p")).await;
	let mut g = Raw::connect_with(&ig, &o, &[FEATURE_BEAT]).await;
	let fs = frames(&mut g, 2500).await;
	let bs = beats(&fs);
	assert!(bs.len() >= 2, "{fs:?}");
	for b in &bs {
		assert_eq!(
			(&b.hb.links, &b.hb.presence),
			(&vec!["aaa".to_string()], &Presence::default())
		);
		assert_eq!((b.hb.net.uplink.as_str(), b.hb.net.iface.as_str()), ("wifi", ""));
	}
	let got = heard(&mut g, 0).await;
	assert!(
		got.iter().all(|s| s.from == "o" && s.kind != kind::HEARTBEAT),
		"beats, not signed gossip"
	);
	// Asked for o: the group's view. Asked for p, o's own machine: silence.
	g.frame(&Frame::Want("p".into())).await;
	g.frame(&Frame::Want("o".into())).await;
	let got = heard(&mut g, 1500).await;
	let infos: Vec<NodeInfo> = got
		.iter()
		.filter(|s| s.kind == kind::NODE_INFO)
		.map(|s| from_cbor(&s.body).unwrap())
		.collect();
	assert!(got.iter().all(|s| s.from == "o"), "nothing of p");
	let info = infos.last().expect("o's NodeInfo on request");
	assert!(info.sessions.is_empty());
	assert_eq!(info.links, ["aaa"]);
	assert_eq!(info.peers.iter().map(|p| p.name.as_str()).collect::<Vec<_>>(), ["aaa"]);
	assert_eq!(bs.last().unwrap().hb.seq, info.seq, "a beat names the group view's seq");
}

#[tokio::test]
async fn a_lost_node_info_comes_back_on_request() {
	let (ia, ib) = (ident("a"), ident("b"));
	let a = start(&ia, quick(&ia, vec![peer(&ib, &[Permission::Message])], 1, 60));
	let b = start(&ib, quick(&ib, vec![peer(&ia, &[Permission::Message])], 1, 60));
	link(&a, &b);
	until("ready", || a.ready("b")).await;
	let seq = node(&a, "b").unwrap().seq;
	{
		// As if b's last NodeInfo never came.
		let mut st = a.mesh.st();
		let n = st.nodes.get_mut("b").unwrap();
		(n.info, n.info_env, n.info_ts) = (None, None, 0);
		n.seen_gossip.clear();
	}
	until("a has b's NodeInfo again", || {
		a.mesh.st().nodes["b"].info.as_ref().is_some_and(|i| i.seq == seq)
	})
	.await;
	let l = b.mesh.links().0.into_iter().find(|l| l.peer == "a").unwrap();
	assert!(l.received.get("other").is_some_and(|c| c.frames >= 1), "a asked");
}

#[tokio::test]
async fn an_old_node_info_counts_once_its_own_beat_names_it() {
	let (ia, ir) = (ident("a"), ident("r"));
	let a = start(&ia, quick(&ia, vec![peer(&ir, &[Permission::Message])], 1, 60));
	// No NodeInfo of r's yet: the hour-old one would be the newest a has.
	let mut r = Raw::handshake_with(&ir, &a, Twist::None, "r".into(), &[FEATURE_BEAT])
		.await
		.unwrap();
	let info = NodeInfo {
		name: "r".into(),
		key: ir.public().as_bytes().to_vec(),
		links: vec!["a".into()],
		seq: 7,
		hostname: "server".into(),
		..Default::default()
	};
	let hour_ago = now_ms() - 3600 * 1000;
	let e = env_at(
		&ir,
		MsgId::random(),
		Dest::Broadcast,
		kind::NODE_INFO,
		&to_cbor(&info).unwrap(),
		hour_ago,
		1,
	);
	r.send(&e).await;
	let beat = |seq| {
		Frame::Beat(Beat {
			ts_ms: now_ms(),
			hb: Heartbeat {
				seq,
				links: vec!["a".into()],
				..Default::default()
			},
		})
	};
	// A beat naming another seq: still held back, and a asks for the newest.
	r.frame(&beat(8)).await;
	let fs = frames(&mut r, 800).await;
	assert!(fs.iter().any(|f| matches!(f, Frame::Want(n) if n == "r")), "{fs:?}");
	assert_ne!(
		node(&a, "r").unwrap().hostname,
		"server",
		"an hour-old NodeInfo alone is not taken"
	);
	r.frame(&beat(7)).await;
	until("a takes it once a beat names its seq", || {
		node(&a, "r").is_some_and(|n| n.hostname == "server")
	})
	.await;
	// Asked again for the same node within WANT_EVERY_MS: no second request.
	r.frame(&beat(9)).await;
	let fs = frames(&mut r, 800).await;
	assert_eq!(a.mesh.st().nodes["r"].hb.as_ref().map(|h| h.seq), Some(9));
	assert!(
		!fs.iter().any(|f| matches!(f, Frame::Want(_))),
		"one request per node per 30 s: {fs:?}"
	);
}

#[tokio::test]
async fn a_beat_flood_is_taken_twice_a_second_after_a_burst() {
	let (ia, ir) = (ident("a"), ident("r"));
	let a = start(&ia, quick(&ia, vec![peer(&ir, &[Permission::Message])], 1, 60));
	let mut r = Raw::connect_with(&ir, &a, &[FEATURE_BEAT]).await;
	let t0 = now_ms();
	// On a busy machine 200 beats take longer than one refill: the limiter's clock stands still for them.
	tokio::time::pause();
	for cpus in 1..=200 {
		let load = sc_proto::Load {
			cpus,
			..Default::default()
		};
		let hb = Heartbeat {
			load,
			..Default::default()
		};
		r.frame(&Frame::Beat(Beat {
			ts_ms: t0 + u64::from(cpus),
			hb,
		}))
		.await;
	}
	until("a takes the first", || node(&a, "r").is_some_and(|n| n.load.cpus > 0)).await;
	tokio::time::sleep(Duration::from_millis(200)).await;
	let cpus = node(&a, "r").unwrap().load.cpus;
	assert!(cpus < 10, "beats past a burst of four are dropped: took {cpus}");
}

#[tokio::test]
async fn a_request_flood_gets_a_bounded_answer() {
	let (ia, ir) = (ident("a"), ident("r"));
	let a = start(&ia, quick(&ia, vec![peer(&ir, &[Permission::Message])], 1, 60));
	let mut r = Raw::connect_with(&ir, &a, &[FEATURE_BEAT]).await;
	until("a hears r", || node(&a, "r").is_some()).await;
	let _ = heard(&mut r, 300).await;
	let sent = |a: &T| {
		let l = a.mesh.links().0.into_iter().find(|l| l.peer == "r").unwrap();
		l.sent.get("node_info").map_or(0, |c| c.frames)
	};
	let before = sent(&a);
	for _ in 0..2000 {
		r.frame(&Frame::Want("a".into())).await;
	}
	let got = heard(&mut r, 3000).await;
	let size = got
		.iter()
		.find(|s| s.kind == kind::NODE_INFO)
		.map(|s| s.body.len())
		.expect("the first requests are answered");
	let n = (sent(&a) - before) as usize;
	assert!(n <= WANT_BYTES / size, "{n} answers of over {size} bytes");
	assert!(online(&a, "r"), "the link stays");
}

#[tokio::test]
async fn a_silent_neighbour_goes_offline_as_fast_as_before() {
	let (ia, ir) = (ident("a"), ident("r"));
	let a = start(&ia, quick(&ia, vec![peer(&ir, &[Permission::Message])], 1, 2));
	let mut r = Raw::connect_with(&ir, &a, &[FEATURE_BEAT]).await;
	let beat = Frame::Beat(Beat {
		ts_ms: now_ms(),
		hb: Heartbeat {
			links: vec!["a".into()],
			..Default::default()
		},
	});
	r.frame(&beat).await;
	until("a routes to r", || a.mesh.reachable("r") && online(&a, "r")).await;
	let last = Instant::now();
	until("a takes r for offline", || !online(&a, "r")).await;
	// A linked node gets offline_s, however slowly far nodes heartbeat.
	assert!(last.elapsed() < Duration::from_millis(2600), "{:?}", last.elapsed());
	assert_eq!(a.mesh.links().0.len(), 1, "r is still linked");
}

#[tokio::test]
async fn a_far_node_hears_a_heartbeat_slowly_but_a_presence_change_at_once() {
	let (ia, ib, ic) = (ident("a"), ident("b"), ident("c"));
	let peers = |me: &str| {
		[&ia, &ib, &ic]
			.into_iter()
			.filter(|x| x.name != me)
			.map(|x| peer(x, &[Permission::Message]))
			.collect()
	};
	let a = start(&ia, quick(&ia, peers("a"), 1, 60));
	let b = start(&ib, quick(&ib, peers("b"), 1, 60));
	let c = start(&ic, quick(&ic, peers("c"), 1, 60));
	let active = |idle| Heartbeat {
		presence: Presence {
			idle_ms: Some(idle),
			can_notify: true,
			..Default::default()
		},
		..Default::default()
	};
	a.hb.send_replace(active(1000));
	// a - b - c: c hears a only through b.
	link(&a, &b);
	link(&b, &c);
	let idle_of = |c: &T| {
		c.mesh
			.presence()
			.into_iter()
			.find(|p| p.0 == "a")
			.and_then(|p| p.1.idle_ms)
	};
	until("c sees a", || c.ready("a") && idle_of(&c) == Some(1000)).await;
	let count = |b: &T| {
		let l = b.mesh.links().0.into_iter().find(|l| l.peer == "c").unwrap();
		l.sent.get("heartbeat").map_or(0, |c| c.frames)
	};
	let before = count(&b);
	a.hb.send_replace(active(1500));
	tokio::time::sleep(Duration::from_secs(4)).await;
	assert_eq!(
		count(&b),
		before,
		"no signed heartbeat while nothing that matters changes"
	);
	assert!(online(&c, "a"));
	// Nobody active at a any more: c hears it at a's next tick.
	a.hb.send_replace(active(10_000_000));
	until("c sees a idle", || idle_of(&c) == Some(10_000_000)).await;
}

#[tokio::test]
async fn new_slots_reach_a_neighbour_at_once() {
	let (ia, ib) = (ident("a"), ident("b"));
	let a = start(&ia, quick(&ia, vec![peer(&ib, &[Permission::Message])], 60, 300));
	let b = start(&ib, quick(&ib, vec![peer(&ia, &[Permission::Message])], 60, 300));
	link(&a, &b);
	until("ready", || a.ready("b")).await;
	let room = |a: &T| node(a, "b").map(|n| n.slots.room);
	let hb = |room| Heartbeat {
		slots: sc_proto::Slots {
			max: 8,
			auto: true,
			room,
			..Default::default()
		},
		..Default::default()
	};
	b.hb.send_replace(hb(3));
	until("a hears room 3 long before the next interval", || room(&a) == Some(3)).await;
	b.hb.send_replace(hb(0));
	until("and room 0", || room(&a) == Some(0)).await;
}

/// Slots that a `NodeInfo` carried, and that change back while it goes out, still reach a neighbour.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn slots_that_change_back_while_a_node_info_goes_out_reach_a_neighbour() {
	let (ia, ib) = (ident("a"), ident("b"));
	let a = start(&ia, quick(&ia, vec![peer(&ib, &[Permission::Message])], 60, 300));
	let b = start(&ib, quick(&ib, vec![peer(&ia, &[Permission::Message])], 60, 300));
	link(&a, &b);
	until("ready", || a.ready("b")).await;
	let hb = |room| Heartbeat {
		slots: sc_proto::Slots {
			room,
			..Default::default()
		},
		..Default::default()
	};
	b.hb.send_replace(hb(3));
	for n in 0..8 {
		let version = format!("v{n}");
		b.hb.send_replace(hb(0));
		b.local.send_modify(|i| i.software = version.clone());
		tokio::time::sleep(Duration::from_millis(1)).await;
		b.hb.send_replace(hb(3));
		until("a to hold the NodeInfo", || {
			node(&a, "b").is_some_and(|i| i.software == version)
		})
		.await;
		// Under the rate at which a takes beats.
		tokio::time::sleep(Duration::from_secs(1)).await;
		assert_eq!(node(&a, "b").unwrap().slots.room, 3, "round {n}");
	}
}

#[tokio::test]
async fn a_node_info_dropped_before_its_introduction_is_asked_for() {
	let (ib, ia, ic) = (ident("b"), ident("a"), ident("c"));
	let intro = [Permission::Message, Permission::Introduce];
	let b = start(&ib, quick(&ib, vec![peer(&ia, &intro)], 60, 300));
	let mut r = Raw::handshake_with(&ia, &b, Twist::None, "a".into(), &[FEATURE_BEAT])
		.await
		.unwrap();
	// c's NodeInfo, relayed by a, comes before a's introduction of c: b knows no key for c yet and drops it.
	let info = |name: &str, id: &Identity, links: &[&str], peers: Vec<PeerRef>, seq| NodeInfo {
		name: name.into(),
		key: id.public().as_bytes().to_vec(),
		links: links.iter().map(|l| l.to_string()).collect(),
		peers,
		seq,
		..Default::default()
	};
	let seal = |id: &Identity, i: &NodeInfo| id.seal(Dest::Broadcast, kind::NODE_INFO, to_cbor(i).unwrap()).unwrap();
	r.send(&seal(&ic, &info("c", &ic, &["a"], vec![], 3))).await;
	let pr = |name: &str, id: &Identity| PeerRef {
		name: name.into(),
		key: id.public().as_bytes().to_vec(),
	};
	r.send(&seal(&ia, &info("a", &ia, &["b", "c"], vec![pr("c", &ic)], 3)))
		.await;
	let wants = |fs: &[Frame], who: &str| fs.iter().filter(|f| matches!(f, Frame::Want(n) if n == who)).count();
	let fs = frames(&mut r, 2000).await;
	assert_eq!(wants(&fs, "c"), 1, "b asks a for c's NodeInfo: {fs:?}");
	// A second introduction soon after: b asks for the new node only, not again for c.
	let id = ident("d");
	let peers = vec![pr("c", &ic), pr("d", &id)];
	r.send(&seal(&ia, &info("a", &ia, &["b", "c"], peers, 4))).await;
	let fs = frames(&mut r, 2000).await;
	assert_eq!((wants(&fs, "c"), wants(&fs, "d")), (0, 1), "{fs:?}");
}

#[tokio::test]
async fn link_up_replay_after_idle_teaches_one_and_two_hop_introductions_at_once() {
	use Permission::{Introduce, Message};
	let (il6, ih, ia, ic) = (ident("l6"), ident("h"), ident("a"), ident("c"));
	let mut ch = quick(
		&ih,
		vec![peer(&il6, &[Message]), peer(&ia, &[Message, Introduce])],
		60,
		300,
	);
	ch.policy.introduced_allow = vec![Message, Introduce];
	let mut cl6 = quick(&il6, vec![peer(&ih, &[Message, Introduce])], 60, 300);
	cl6.policy.introduced_allow = vec![Message, Introduce];
	let h = start(&ih, ch);
	let a = start(
		&ia,
		quick(&ia, vec![peer(&ih, &[Message]), peer(&ic, &[Message])], 60, 300),
	);
	let c = start(&ic, quick(&ic, vec![peer(&ia, &[Message])], 60, 300));
	h.local.send_replace(vouch(&[&il6, &ia]));
	a.local.send_replace(vouch(&[&ih, &ic]));
	c.local.send_replace(vouch(&[&ia]));
	link(&h, &a);
	link(&a, &c);
	until("h learns a and c", || h.ready("a") && h.ready("c")).await;

	// Age h's own NodeInfo and both held NodeInfos past GOSSIP_MAX_AGE_MS (as after an idle hour), while h holds
	// fresh signed heartbeats for a and c. Keep h's normalized self_info listing l6 (as after a half-open link
	// drop) so links_changed does not re-sign a fresh NodeInfo for h.
	let old_ts = now_ms() - 2 * 3600 * 1000;
	let fresh_ts = now_ms();
	let resign_info = |id: &Identity, mut info: NodeInfo| {
		info.ts_ms = old_ts;
		let e = env_at(
			id,
			MsgId::random(),
			Dest::Broadcast,
			kind::NODE_INFO,
			&to_cbor(&info).unwrap(),
			old_ts,
			1,
		);
		(info, e)
	};
	let sign_hb = |id: &Identity, seq: u64, links: &[&str]| {
		let hb = Heartbeat {
			seq,
			links: links.iter().map(|s| (*s).into()).collect(),
			..Default::default()
		};
		let e = env_at(
			id,
			MsgId::random(),
			Dest::Broadcast,
			kind::HEARTBEAT,
			&to_cbor(&hb).unwrap(),
			fresh_ts,
			1,
		);
		(hb, e)
	};
	{
		let mut st = h.mesh.st();
		let mut hi = st.self_info.clone();
		hi.links = vec!["a".into(), "l6".into()];
		let (hi, he) = resign_info(&ih, hi);
		st.self_norms.insert(None, normalize(&hi));
		st.self_envs.insert(None, he);
		st.self_seqs.insert(None, hi.seq);

		for (id, links) in [(&ia, &["h", "c"][..]), (&ic, &["a"][..])] {
			let n = st.nodes.get_mut(&id.name).unwrap();
			let info = n.info.clone().unwrap();
			let seq = info.seq;
			let (info, ie) = resign_info(id, info);
			let (hb, hbe) = sign_hb(id, seq, links);
			n.info = Some(info);
			n.info_env = Some(ie);
			n.info_ts = old_ts;
			n.hb = Some(hb);
			n.hb_env = Some(hbe);
			n.hb_ts = fresh_ts;
			n.signed_hb_ts = fresh_ts;
			n.last_seen_ms = fresh_ts;
		}
	}

	let l6 = start(&il6, cl6);
	l6.local.send_replace(vouch(&[&ih]));
	link(&l6, &h);
	// Must learn h, 1-hop introduced a, and 2-hop introduced c right from the link-up replay (gossip_s is 60 s).
	let ok = tokio::time::timeout(Duration::from_secs(5), async {
		until("l6 ready for h, a and c", || {
			l6.ready("h") && l6.ready("a") && l6.ready("c")
		})
		.await;
	})
	.await;
	assert!(
		ok.is_ok(),
		"l6 did not learn 1- and 2-hop nodes from idle link-up replay"
	);
}

#[tokio::test]
async fn want_on_stale_node_info_returns_fresh_heartbeat_too() {
	let (ih, ia, ir) = (ident("h"), ident("a"), ident("r"));
	let h = start(
		&ih,
		quick(
			&ih,
			vec![peer(&ir, &[Permission::Message]), peer(&ia, &[Permission::Message])],
			60,
			300,
		),
	);
	let old_ts = now_ms() - 2 * 3600 * 1000;
	let fresh_ts = now_ms();
	let info = NodeInfo {
		name: "a".into(),
		key: ia.public().as_bytes().to_vec(),
		links: vec!["h".into()],
		seq: 9,
		ts_ms: old_ts,
		features: vec![FEATURE_BEAT.into()],
		..Default::default()
	};
	let ie = env_at(
		&ia,
		MsgId::random(),
		Dest::Broadcast,
		kind::NODE_INFO,
		&to_cbor(&info).unwrap(),
		old_ts,
		1,
	);
	let hb = Heartbeat {
		seq: 9,
		links: vec!["h".into()],
		..Default::default()
	};
	let hbe = env_at(
		&ia,
		MsgId::random(),
		Dest::Broadcast,
		kind::HEARTBEAT,
		&to_cbor(&hb).unwrap(),
		fresh_ts,
		1,
	);
	{
		let mut st = h.mesh.st();
		let mut n = Node::new(ia.public());
		n.info = Some(info);
		n.info_env = Some(ie);
		n.info_ts = old_ts;
		n.hb = Some(hb);
		n.hb_env = Some(hbe);
		n.hb_ts = fresh_ts;
		n.signed_hb_ts = fresh_ts;
		n.last_seen_ms = fresh_ts;
		st.nodes.insert("a".into(), n);
	}
	let mut r = Raw::connect_with(&ir, &h, &[FEATURE_BEAT]).await;
	let _ = heard(&mut r, 300).await;
	r.frame(&Frame::Want("a".into())).await;
	let got = heard(&mut r, 1000).await;
	assert!(
		got.iter().any(|s| s.from == "a" && s.kind == kind::NODE_INFO),
		"answer sent a's NodeInfo: {got:?}"
	);
	assert!(
		got.iter().any(|s| s.from == "a" && s.kind == kind::HEARTBEAT),
		"answer also sent a's fresh Heartbeat to vouch for its stale NodeInfo: {got:?}"
	);
}

#[tokio::test]
async fn returning_far_node_gets_a_signed_heartbeat_at_once() {
	let (ia, ih, il) = (ident("a"), ident("h"), ident("l"));
	let peers = |me: &str| {
		[&ia, &ih, &il]
			.into_iter()
			.filter(|x| x.name != me)
			.map(|x| peer(x, &[Permission::Message]))
			.collect()
	};
	let a = start(&ia, quick(&ia, peers("a"), 1, 2));
	let h = start(&ih, quick(&ih, peers("h"), 1, 2));
	let l = start(&il, quick(&il, peers("l"), 1, 2));
	link(&a, &h);
	link(&h, &l);
	until("a sees l as far", || {
		a.ready("l")
			&& a.mesh
				.st()
				.pace
				.get(&None)
				.and_then(|p| p.far.as_ref())
				.is_some_and(|(_, f, _)| f.contains("l"))
	})
	.await;
	// l leaves; a must shrink pace.far so l returning triggers an immediate signed heartbeat.
	l.mesh.shutdown().await;
	until("a drops l from routes", || !a.mesh.st().routes.contains_key("l")).await;
	tokio::time::sleep(Duration::from_millis(1500)).await;
	let count = |a: &T| {
		let l = a.mesh.links().0.into_iter().find(|l| l.peer == "h").unwrap();
		l.sent.get("heartbeat").map_or(0, |c| c.frames)
	};
	let before = count(&a);
	let l2 = start(&il, quick(&il, peers("l"), 1, 2));
	link(&h, &l2);
	until("a sends a fresh signed heartbeat for returning l", || {
		count(&a) > before
	})
	.await;
	assert!(
		l2.ready("a") || {
			until("l2 sees a", || l2.ready("a")).await;
			true
		}
	);
}

#[tokio::test]
async fn a_stale_heartbeat_never_vouches_for_a_stale_node_info() {
	let (ia, ir) = (ident("a"), ident("r"));
	let a = start(&ia, quick(&ia, vec![peer(&ir, &[Permission::Message])], 60, 60));
	let mut r = Raw::handshake_with(&ir, &a, Twist::None, "r".into(), &[FEATURE_BEAT])
		.await
		.unwrap();
	let two_days_ago = now_ms() - 2 * 24 * 3600 * 1000;
	{
		let mut st = a.mesh.st();
		let mut n = Node::new(ir.public());
		n.hb = Some(Heartbeat {
			seq: 5,
			links: vec!["a".into()],
			..Default::default()
		});
		n.hb_ts = two_days_ago;
		n.last_seen_ms = two_days_ago;
		st.nodes.insert("r".into(), n);
	}
	let info = NodeInfo {
		name: "r".into(),
		key: ir.public().as_bytes().to_vec(),
		links: vec!["a".into()],
		seq: 5,
		hostname: "stale-host".into(),
		..Default::default()
	};
	let e = env_at(
		&ir,
		MsgId::random(),
		Dest::Broadcast,
		kind::NODE_INFO,
		&to_cbor(&info).unwrap(),
		two_days_ago,
		1,
	);
	r.send(&e).await;
	until("frame processed", || {
		a.mesh
			.st()
			.nodes
			.get("r")
			.is_some_and(|n| n.pending.is_some() || n.info.is_some())
	})
	.await;
	assert!(
		a.mesh.st().nodes["r"].info.is_none(),
		"2-day-old heartbeat must not vouch for a 2-day-old NodeInfo"
	);
}

#[tokio::test]
async fn a_stale_node_info_never_rolls_back_newer_links() {
	let (ia, ir) = (ident("a"), ident("r"));
	let a = start(&ia, quick(&ia, vec![peer(&ir, &[Permission::Message])], 60, 2));
	let mut r = Raw::handshake_with(&ir, &a, Twist::None, "r".into(), &[FEATURE_BEAT])
		.await
		.unwrap();
	let now = now_ms();
	let ten_s_ago = now - 10_000;
	let two_h_ago = now - 2 * 3600 * 1000;
	{
		// r is offline (10 s > offline_s = 2 s, so back = true), yet its heartbeat is still fresh (< 30 min).
		let mut st = a.mesh.st();
		let mut n = Node::new(ir.public());
		n.hb = Some(Heartbeat {
			seq: 5,
			links: vec!["new-link".into()],
			..Default::default()
		});
		n.hb_ts = ten_s_ago;
		n.links = vec!["new-link".into()];
		n.links_ts = ten_s_ago;
		n.last_seen_ms = ten_s_ago;
		st.nodes.insert("r".into(), n);
	}
	let info = NodeInfo {
		name: "r".into(),
		key: ir.public().as_bytes().to_vec(),
		links: vec!["old-link".into()],
		seq: 5,
		hostname: "vouched".into(),
		..Default::default()
	};
	let e = env_at(
		&ir,
		MsgId::random(),
		Dest::Broadcast,
		kind::NODE_INFO,
		&to_cbor(&info).unwrap(),
		two_h_ago,
		1,
	);
	r.send(&e).await;
	until("vouched stale NodeInfo is taken", || {
		node(&a, "r").is_some_and(|n| n.hostname == "vouched")
	})
	.await;
	assert_eq!(
		a.mesh.st().nodes["r"].links,
		vec!["new-link".to_string()],
		"stale NodeInfo must not roll links back to an older timestamp"
	);
}

#[tokio::test]
async fn pending_node_info_keeps_the_newer_one() {
	let (ia, ir) = (ident("a"), ident("r"));
	let a = start(&ia, quick(&ia, vec![peer(&ir, &[Permission::Message])], 60, 60));
	let mut r = Raw::handshake_with(&ir, &a, Twist::None, "r".into(), &[FEATURE_BEAT])
		.await
		.unwrap();
	let now = now_ms();
	let info = |seq, host: &str, ts| {
		let i = NodeInfo {
			name: "r".into(),
			key: ir.public().as_bytes().to_vec(),
			links: vec!["a".into()],
			seq,
			hostname: host.into(),
			..Default::default()
		};
		env_at(
			&ir,
			MsgId::random(),
			Dest::Broadcast,
			kind::NODE_INFO,
			&to_cbor(&i).unwrap(),
			ts,
			1,
		)
	};
	r.send(&info(10, "newer", now - 2 * 3600 * 1000)).await;
	r.send(&info(9, "older", now - 5 * 24 * 3600 * 1000)).await;
	r.frame(&Frame::Beat(Beat {
		ts_ms: now,
		hb: Heartbeat {
			seq: 10,
			links: vec!["a".into()],
			..Default::default()
		},
	}))
	.await;
	until("beat arrives", || {
		a.mesh
			.st()
			.nodes
			.get("r")
			.is_some_and(|n| n.hb.as_ref().is_some_and(|h| h.seq == 10))
	})
	.await;
	assert_eq!(
		node(&a, "r").unwrap().hostname,
		"newer",
		"older stale NodeInfo must not overwrite newer pending NodeInfo"
	);
}

#[tokio::test]
async fn a_replayed_or_withheld_heartbeat_cannot_keep_a_dead_far_node_online() {
	let (ia, ir, id) = (ident("a"), ident("r"), ident("d"));
	let a = start(
		&ia,
		quick(
			&ia,
			vec![peer(&ir, &[Permission::Message]), peer(&id, &[Permission::Message])],
			60,
			2,
		),
	);
	let mut r = Raw::handshake_with(&ir, &a, Twist::None, "r".into(), &[FEATURE_BEAT])
		.await
		.unwrap();
	let now = now_ms();
	let r_beat = |ts, links: &[&str]| {
		Frame::Beat(Beat {
			ts_ms: ts,
			hb: Heartbeat {
				seq: 1,
				links: links.iter().map(|s| (*s).into()).collect(),
				..Default::default()
			},
		})
	};
	r.frame(&r_beat(now, &["a", "d"])).await;
	let d_info = NodeInfo {
		name: "d".into(),
		key: id.public().as_bytes().to_vec(),
		links: vec!["r".into()],
		seq: 1,
		..Default::default()
	};
	r.send(&env_at(
		&id,
		MsgId::random(),
		Dest::Broadcast,
		kind::NODE_INFO,
		&to_cbor(&d_info).unwrap(),
		now,
		4,
	))
	.await;
	let hb0 = env_at(
		&id,
		MsgId::random(),
		Dest::Broadcast,
		kind::HEARTBEAT,
		&to_cbor(&Heartbeat {
			seq: 1,
			links: vec!["r".into()],
			..Default::default()
		})
		.unwrap(),
		now,
		4,
	);
	r.send(&hb0).await;
	until("a sees d online via r", || {
		online(&a, "d") && a.mesh.st().routes.contains_key("d")
	})
	.await;

	// Case 1: r keeps listing d, while d ages past offline_s + 10 min: d must drop out of routes too.
	{
		let mut st = a.mesh.st();
		st.nodes.get_mut("d").unwrap().last_seen_ms = now - 15 * 60 * 1000;
		st.recompute("a");
	}
	assert!(!online(&a, "d"), "d past far window must be offline");
	assert!(
		!a.mesh.st().routes.contains_key("d"),
		"relay keeping a dead link must not keep d routed past far window"
	);

	let r_hb = |ts, links: &[&str]| {
		env_at(
			&ir,
			MsgId::random(),
			Dest::Broadcast,
			kind::HEARTBEAT,
			&to_cbor(&Heartbeat {
				seq: 1,
				links: links.iter().map(|s| (*s).into()).collect(),
				..Default::default()
			})
			.unwrap(),
			ts,
			1,
		)
	};
	// Case 2: r drops d (back = true), then re-lists d and replays d's already-seen hb0.
	r.frame(&r_beat(now + 1, &["a"])).await;
	r.frame(&r_beat(now + 2, &["a", "d"])).await;
	r.send(&hb0).await;
	// Send a signed heartbeat on the same link so we know hb0 has been processed in order.
	r.send(&r_hb(now + 3, &["a", "d"])).await;
	until("r's trailing heartbeat processed", || {
		a.mesh.st().nodes.get("r").is_some_and(|n| n.signed_hb_ts >= now + 3)
	})
	.await;
	assert!(
		!online(&a, "d") && !a.mesh.st().routes.contains_key("d"),
		"replaying an already-seen heartbeat must not bring dead far node d back online"
	);

	// Case 3: r withholds a never-before-seen heartbeat of d for 25 minutes (< 30 min GOSSIP_MAX_AGE_MS).
	let withheld = env_at(
		&id,
		MsgId::random(),
		Dest::Broadcast,
		kind::HEARTBEAT,
		&to_cbor(&Heartbeat {
			seq: 1,
			links: vec!["r".into()],
			..Default::default()
		})
		.unwrap(),
		now - 25 * 60 * 1000,
		4,
	);
	r.send(&withheld).await;
	r.send(&r_hb(now + 4, &["a", "d"])).await;
	until("r's second trailing heartbeat processed", || {
		a.mesh.st().nodes.get("r").is_some_and(|n| n.signed_hb_ts >= now + 4)
	})
	.await;
	assert!(
		!online(&a, "d") && !a.mesh.st().routes.contains_key("d"),
		"a 25-minute-old withheld heartbeat must not bring dead far node d back online"
	);
}

#[tokio::test]
async fn a_relayed_want_answer_reaches_the_node_that_asked() {
	let (il1, ih, il2) = (ident("l1"), ident("h"), ident("l2"));
	let p = [Permission::Message];
	let l1 = start(&il1, quick(&il1, vec![peer(&ih, &p), peer(&il2, &p)], 60, 300));
	let h = start(&ih, quick(&ih, vec![peer(&il1, &p), peer(&il2, &p)], 60, 300));
	let l2 = start(&il2, quick(&il2, vec![peer(&ih, &p), peer(&il1, &p)], 60, 300));
	link(&l1, &h);
	link(&h, &l2);
	until("l1 and h see l2", || l1.ready("l2") && h.ready("l2")).await;
	let s0 = node(&l1, "l2").unwrap().seq;
	let s1 = s0 + 1;
	// l2 signs a newer NodeInfo whose broadcast was dropped on l2 - h.
	let now = now_ms();
	{
		let mut st = l2.mesh.st();
		let mut info = st.self_info.clone();
		info.seq = s1;
		info.ts_ms = now;
		info.hostname = "after-want".into();
		let env = env_at(
			&il2,
			MsgId::random(),
			Dest::Broadcast,
			kind::NODE_INFO,
			&to_cbor(&info).unwrap(),
			now,
			DEFAULT_TTL,
		);
		st.self_seqs.insert(None, s1);
		st.self_envs.insert(None, env);
		st.self_info = info;
	}
	let hb = |ts| {
		env_at(
			&il2,
			MsgId::random(),
			Dest::Broadcast,
			kind::HEARTBEAT,
			&to_cbor(&Heartbeat {
				seq: s1,
				links: vec!["h".into()],
				..Default::default()
			})
			.unwrap(),
			ts,
			DEFAULT_TTL,
		)
	};
	// l1 hears l2's heartbeat first and asks h before h has s1, so h answers l1 with s0 and l1 records wanted(s1).
	{
		let q = h
			.mesh
			.st()
			.links
			.values()
			.find(|l| l.peer == "l1")
			.unwrap()
			.queue
			.clone();
		q.push_frame(&Frame::Envelope(hb(now + 1)), Class::Gossip, Tally::Heartbeat)
			.unwrap();
	}
	until("l1 asks h while h still holds s0", || {
		l1.mesh
			.st()
			.nodes
			.get("l2")
			.is_some_and(|n| n.hb.as_ref().is_some_and(|x| x.seq == s1))
			&& !l1.mesh.st().wanted.is_empty()
	})
	.await;
	// Now h hears l2's heartbeat and asks l2; l2's answer must have ttl > 1 so h relays s1 on to l1.
	{
		let q = l2
			.mesh
			.st()
			.links
			.values()
			.find(|l| l.peer == "h")
			.unwrap()
			.queue
			.clone();
		q.push_frame(&Frame::Envelope(hb(now + 2)), Class::Gossip, Tally::Heartbeat)
			.unwrap();
	}
	let ok = tokio::time::timeout(Duration::from_secs(3), async {
		until("l1 gets l2's newer NodeInfo relayed from h", || {
			node(&l1, "l2").is_some_and(|n| n.hostname == "after-want")
		})
		.await;
	})
	.await;
	assert!(ok.is_ok(), "relayed Want answer never reached l1");
}

#[tokio::test]
async fn asking_one_hub_for_a_node_never_blocks_asking_another_hub() {
	let (il1, ih1, ih2, ic) = (ident("l1"), ident("h1"), ident("h2"), ident("c"));
	let intro = [Permission::Message, Permission::Introduce];
	let l1 = start(&il1, quick(&il1, vec![peer(&ih1, &intro), peer(&ih2, &intro)], 60, 300));
	let mut h1 = Raw::handshake_with(&ih1, &l1, Twist::None, "h1".into(), &[FEATURE_BEAT])
		.await
		.unwrap();
	let mut h2 = Raw::handshake_with(&ih2, &l1, Twist::None, "h2".into(), &[FEATURE_BEAT])
		.await
		.unwrap();
	let pr = PeerRef {
		name: "c".into(),
		key: ic.public().as_bytes().to_vec(),
	};
	let intro_env = |id: &Identity, name: &str| {
		let info = NodeInfo {
			name: name.into(),
			key: id.public().as_bytes().to_vec(),
			links: vec!["l1".into(), "c".into()],
			peers: vec![pr.clone()],
			seq: 2,
			..Default::default()
		};
		id.seal(Dest::Broadcast, kind::NODE_INFO, to_cbor(&info).unwrap())
			.unwrap()
	};
	let wants = |fs: &[Frame], who: &str| fs.iter().filter(|f| matches!(f, Frame::Want(n) if n == who)).count();
	// h1 introduces c and does not answer; l1 asks h1.
	h1.send(&intro_env(&ih1, "h1")).await;
	let fs1 = frames(&mut h1, 1000).await;
	assert_eq!(wants(&fs1, "c"), 1, "l1 asks h1 for c: {fs1:?}");
	// h2 also introduces c right away: asking h1 must not suppress asking h2.
	h2.send(&intro_env(&ih2, "h2")).await;
	let fs2 = frames(&mut h2, 1000).await;
	assert_eq!(wants(&fs2, "c"), 1, "l1 must also ask h2 for c: {fs2:?}");
}

#[tokio::test]
async fn a_beat_with_excess_or_hidden_links_is_cleaned_and_capped() {
	let (ia, ir) = (ident("a"), ident("r"));
	let a = start(&ia, quick(&ia, vec![peer(&ir, &[Permission::Message])], 60, 60));
	let mut r = Raw::handshake_with(&ir, &a, Twist::None, "r".into(), &[FEATURE_BEAT])
		.await
		.unwrap();
	let mut links = vec![
		"bad\x1b[2J".into(),
		"bidi\u{202e}".into(),
		String::new(),
		"x".repeat(256),
		"a".into(),
	];
	links.extend((0..2 * tidy::MAX_NAMES).map(|i| format!("n{i}")));
	let now = now_ms();
	r.frame(&Frame::Beat(Beat {
		ts_ms: now,
		hb: Heartbeat {
			links,
			..Default::default()
		},
	}))
	.await;
	until("a takes r's beat", || {
		a.mesh.st().nodes.get("r").is_some_and(|n| n.hb_ts == now)
	})
	.await;
	let stored = a.mesh.st().nodes["r"].links.clone();
	assert_eq!(stored.len(), tidy::MAX_NAMES, "beat links must be capped at MAX_NAMES");
	assert_eq!(stored[0], "a", "hidden, empty and over-long link names must be dropped");
}

#[tokio::test]
async fn a_new_node_dialing_an_old_peer_sends_no_beats_or_wants() {
	let (ia, ir, io) = (ident("a"), ident("r"), ident("o"));
	let mut a = start(
		&ia,
		quick(
			&ia,
			vec![peer(&ir, &[Permission::Message]), peer(&io, &[Permission::Message])],
			1,
			60,
		),
	);
	// a dials r (initiator = true on a); r advertises empty features (an older node).
	let mut r = Raw::accept_with(&ir, &a, &[]).await;
	until("a hears r", || node(&a, "r").is_some()).await;
	// r sends a signed Heartbeat naming a newer NodeInfo seq so a's want() is exercised against an old peer.
	let hb = env_at(
		&ir,
		MsgId::random(),
		Dest::Broadcast,
		kind::HEARTBEAT,
		&to_cbor(&Heartbeat {
			seq: 99,
			links: vec!["a".into()],
			..Default::default()
		})
		.unwrap(),
		now_ms(),
		DEFAULT_TTL,
	);
	r.send(&hb).await;
	until("a takes r's heartbeat", || {
		a.mesh
			.st()
			.nodes
			.get("r")
			.is_some_and(|n| n.hb.as_ref().is_some_and(|h| h.seq == 99))
	})
	.await;
	let fs = frames(&mut r, 2500).await;
	assert!(
		fs.iter().all(|f| matches!(f, Frame::Ping(_) | Frame::Pong(_))),
		"new node dialing old peer must send no Beat or Want frames: {fs:?}"
	);
	let hbs = heard(&mut r, 0).await;
	let n = hbs
		.iter()
		.filter(|s| s.from == "a" && s.kind == kind::HEARTBEAT)
		.count();
	assert!(n >= 2, "new node sends signed heartbeats to dialed old peer: {n}");

	// Also verify new dials old() (a -> o) and exchanges chat both ways without beats.
	let mut o = old(&io, quick(&io, vec![peer(&ia, &[Permission::Message])], 1, 60));
	link(&a, &o);
	until("a and o ready", || a.ready("o") && o.ready("a")).await;
	let to_o = a.mesh.links().0.into_iter().find(|l| l.peer == "o").unwrap();
	assert!(
		!to_o.sent.contains_key("beat"),
		"no beat when new dials old: {:?}",
		to_o.sent
	);
	a.mesh
		.send(Dest::Node("o".into()), kind::CHAT, b"new dialed old".to_vec(), false)
		.await
		.unwrap();
	assert_eq!(delivery(&mut o).await.body, b"new dialed old");
	o.mesh
		.send(Dest::Node("a".into()), kind::CHAT, b"old answered new".to_vec(), false)
		.await
		.unwrap();
	assert_eq!(delivery(&mut a).await.body, b"old answered new");
}

#[tokio::test]
async fn a_seen_node_info_cannot_be_replayed_after_a_clock_rollback() {
	let (ia, ir, ib, id, ie) = (ident("a"), ident("r"), ident("b"), ident("d"), ident("e"));
	let p = [Permission::Message];
	let a = start(
		&ia,
		quick(
			&ia,
			vec![peer(&ir, &p), peer(&ib, &p), peer(&id, &p), peer(&ie, &p)],
			60,
			2,
		),
	);
	let mut r = Raw::handshake_with(&ir, &a, Twist::None, "r".into(), &[FEATURE_BEAT])
		.await
		.unwrap();
	let mut b = Raw::handshake_with(&ib, &a, Twist::None, "b".into(), &[FEATURE_BEAT])
		.await
		.unwrap();
	let now = now_ms();
	let pk1 = PreKey::new(&id, &pq::random().unwrap(), now + 180_000);
	let pk2 = PreKey::new(&id, &pq::random().unwrap(), now + 90_000);
	let id1 = MsgId::random();
	let env1 = env_at(
		&id,
		id1,
		Dest::Broadcast,
		kind::NODE_INFO,
		&to_cbor(&NodeInfo {
			name: "d".into(),
			key: id.public().as_bytes().to_vec(),
			links: vec!["r".into()],
			prekeys: vec![pk1.clone()],
			seq: 1,
			hostname: "pk1".into(),
			..Default::default()
		})
		.unwrap(),
		now + 180_000,
		DEFAULT_TTL,
	);
	r.send(&env1).await;
	until("a takes d's first NodeInfo", || {
		node(&a, "d").is_some_and(|n| n.hostname == "pk1")
	})
	.await;

	// d goes offline, its clock steps back to T + 90 s, and it publishes a fresh NodeInfo with pk2.
	{
		let mut st = a.mesh.st();
		st.nodes.get_mut("d").unwrap().last_seen_ms = now - 15 * 60 * 1000;
		st.recompute("a");
	}
	assert!(!online(&a, "d"));
	let env2 = env_at(
		&id,
		MsgId::random(),
		Dest::Broadcast,
		kind::NODE_INFO,
		&to_cbor(&NodeInfo {
			name: "d".into(),
			key: id.public().as_bytes().to_vec(),
			links: vec!["r".into()],
			prekeys: vec![pk2.clone()],
			seq: 2,
			hostname: "pk2".into(),
			..Default::default()
		})
		.unwrap(),
		now + 90_000,
		DEFAULT_TTL,
	);
	r.send(&env2).await;
	until("a accepts d's rolled-back NodeInfo", || {
		node(&a, "d").is_some_and(|n| n.hostname == "pk2")
	})
	.await;
	// Drain b's link so we see only anything flooded after the replay.
	let _ = heard(&mut b, 200).await;

	// Replay env1 (T + 180 s > T + 90 s, fresh): a must reject it and not flood it.
	r.send(&env1).await;
	let marker = env_at(
		&ir,
		MsgId::random(),
		Dest::Broadcast,
		kind::HEARTBEAT,
		&to_cbor(&Heartbeat {
			seq: 1,
			links: vec!["a".into()],
			..Default::default()
		})
		.unwrap(),
		now + 10,
		1,
	);
	r.send(&marker).await;
	until("r's marker heartbeat processed", || {
		a.mesh.st().nodes.get("r").is_some_and(|n| n.signed_hb_ts >= now + 10)
	})
	.await;
	assert_eq!(
		node(&a, "d").unwrap().hostname,
		"pk2",
		"replayed seen NodeInfo must not overwrite rolled-back NodeInfo"
	);
	assert_eq!(a.mesh.st().nodes["d"].prekeys[0].id, pk2.id);
	let flooded = heard(&mut b, 200).await;
	assert!(
		!flooded.iter().any(|s| s.id == id1),
		"replayed seen NodeInfo must not be flooded: {flooded:?}"
	);

	// A stale NodeInfo held only in `pending` (never noted as seen) can still be taken later when vouched.
	let e1 = env_at(
		&ie,
		MsgId::random(),
		Dest::Broadcast,
		kind::NODE_INFO,
		&to_cbor(&NodeInfo {
			name: "e".into(),
			key: ie.public().as_bytes().to_vec(),
			links: vec!["r".into()],
			seq: 5,
			hostname: "pending-ok".into(),
			..Default::default()
		})
		.unwrap(),
		now - 2 * 3600 * 1000,
		1,
	);
	let e2 = env_at(
		&ie,
		MsgId::random(),
		Dest::Broadcast,
		kind::NODE_INFO,
		&to_cbor(&NodeInfo {
			name: "e".into(),
			key: ie.public().as_bytes().to_vec(),
			links: vec!["r".into()],
			seq: 6,
			hostname: "pending-newer".into(),
			..Default::default()
		})
		.unwrap(),
		now - 90 * 60 * 1000,
		1,
	);
	r.send(&e1).await;
	r.send(&e2).await;
	r.send(&env_at(
		&ie,
		MsgId::random(),
		Dest::Broadcast,
		kind::HEARTBEAT,
		&to_cbor(&Heartbeat {
			seq: 5,
			links: vec!["r".into()],
			..Default::default()
		})
		.unwrap(),
		now,
		1,
	))
	.await;
	until("a takes e's heartbeat (seq 5)", || {
		a.mesh
			.st()
			.nodes
			.get("e")
			.is_some_and(|n| n.hb.as_ref().is_some_and(|h| h.seq == 5))
	})
	.await;
	assert!(
		a.mesh.st().nodes["e"].info.is_none(),
		"e2 (seq 6) was not vouched by seq 5"
	);
	// Re-sending e1 (as a Want answer) succeeds because pending never noted e1 in seen_gossip.
	r.send(&e1).await;
	until("e1 taken once vouched", || {
		node(&a, "e").is_some_and(|n| n.hostname == "pending-ok")
	})
	.await;
}

#[tokio::test]
async fn run_link_and_answer_skip_stored_heartbeats_past_the_live_bound() {
	let (ih, ia, ib, ir) = (ident("h"), ident("a"), ident("b"), ident("r"));
	let p = [Permission::Message];
	let h = start(
		&ih,
		quick(&ih, vec![peer(&ia, &p), peer(&ib, &p), peer(&ir, &p)], 60, 60),
	);
	let now = now_ms();
	let old_info_ts = now - 2 * 3600 * 1000;
	// 20 minutes old: under GOSSIP_MAX_AGE_MS (30 min), yet past on_gossip's live bound (offline_s + 10 min + 5 min = 16 min).
	let expired_hb_ts = now - 20 * 60 * 1000;
	let fresh_hb_ts = now - 10_000;
	let seed = |st: &mut State, id: &Arc<Identity>, hb_ts: u64| {
		let info = NodeInfo {
			name: id.name.clone(),
			key: id.public().as_bytes().to_vec(),
			links: vec!["h".into()],
			seq: 4,
			ts_ms: old_info_ts,
			features: vec![FEATURE_BEAT.into()],
			..Default::default()
		};
		let ie = env_at(
			id,
			MsgId::random(),
			Dest::Broadcast,
			kind::NODE_INFO,
			&to_cbor(&info).unwrap(),
			old_info_ts,
			1,
		);
		let hb = Heartbeat {
			seq: 4,
			links: vec!["h".into()],
			..Default::default()
		};
		let hbe = env_at(
			id,
			MsgId::random(),
			Dest::Broadcast,
			kind::HEARTBEAT,
			&to_cbor(&hb).unwrap(),
			hb_ts,
			1,
		);
		let mut n = Node::new(id.public());
		n.info = Some(info);
		n.info_env = Some(ie);
		n.info_ts = old_info_ts;
		n.hb = Some(hb);
		n.hb_env = Some(hbe);
		n.hb_ts = now;
		n.signed_hb_ts = hb_ts;
		// Online on h via recent direct Beat, while the stored signed hb_env is older.
		n.last_seen_ms = now;
		st.nodes.insert(id.name.clone(), n);
	};
	{
		let mut st = h.mesh.st();
		seed(&mut st, &ia, expired_hb_ts);
		seed(&mut st, &ib, fresh_hb_ts);
	}

	// Link-up replay: b's live hb_env is sent, a's 20-minute-old hb_env is skipped.
	let mut r = Raw::handshake_with(&ir, &h, Twist::None, "r".into(), &[FEATURE_BEAT])
		.await
		.unwrap();
	let replay = heard(&mut r, 500).await;
	assert!(
		replay.iter().any(|s| s.from == "a" && s.kind == kind::NODE_INFO),
		"link-up sends a's NodeInfo: {replay:?}"
	);
	assert!(
		replay.iter().any(|s| s.from == "b" && s.kind == kind::HEARTBEAT),
		"link-up sends b's live Heartbeat: {replay:?}"
	);
	assert!(
		!replay.iter().any(|s| s.from == "a" && s.kind == kind::HEARTBEAT),
		"link-up must not send a's 20-minute-old Heartbeat: {replay:?}"
	);

	// Want answer: b's live hb_env vouches for its stale NodeInfo, a's 20-minute-old hb_env is skipped.
	r.frame(&Frame::Want("a".into())).await;
	r.frame(&Frame::Want("b".into())).await;
	let ans = heard(&mut r, 500).await;
	assert!(
		ans.iter().any(|s| s.from == "a" && s.kind == kind::NODE_INFO),
		"answer sends a's NodeInfo: {ans:?}"
	);
	assert!(
		ans.iter().any(|s| s.from == "b" && s.kind == kind::HEARTBEAT),
		"answer sends b's live Heartbeat: {ans:?}"
	);
	assert!(
		!ans.iter().any(|s| s.from == "a" && s.kind == kind::HEARTBEAT),
		"answer must not send a's 20-minute-old Heartbeat: {ans:?}"
	);
}
