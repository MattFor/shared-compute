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
