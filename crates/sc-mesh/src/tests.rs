//! In-process meshes over memory and unix-socket transports, each node with its own temporary home.

use super::*;
use sc_config::{GroupConfig, PeerConfig};
use sc_proto::compress::Codec;
use sc_proto::{DEFAULT_TTL, ENV_CONTEXT, PeerRef};
use sc_transport::{from_halves, memory_pair};
use std::path::Path;

struct T {
	mesh: Mesh,
	rx: mpsc::Receiver<MeshEvent>,
	id: Arc<Identity>,
	store: Arc<Store>,
	local: watch::Sender<NodeInfo>,
	hb: watch::Sender<Heartbeat>,
	_dir: Option<tempfile::TempDir>,
}

impl T {
	fn name(&self) -> String {
		self.id.name.clone()
	}

	/// This node's newest prekey, as others see it in its `NodeInfo`.
	fn prekey(&self) -> PreKey {
		self.mesh.inner.prekeys.lock().unwrap().published()[0].clone()
	}

	/// It has a route to `n` and a prekey to seal to.
	fn ready(&self, n: &str) -> bool {
		self.mesh.reachable(n) && self.mesh.st().prekey_of(n, now_ms()).is_some()
	}
}

fn ident(name: &str) -> Arc<Identity> {
	Arc::new(Identity::generate(name))
}

fn peer(id: &Identity, allow: &[Permission]) -> PeerConfig {
	PeerConfig {
		allow: allow.to_vec(),
		..PeerConfig::new(&id.name, id.public())
	}
}

fn cfg(id: &Identity, peers: Vec<PeerConfig>) -> Config {
	Config {
		name: id.name.clone(),
		peers,
		..Default::default()
	}
}

fn start_in(id: &Arc<Identity>, cfg: Config, home: &Path, dir: Option<tempfile::TempDir>) -> T {
	let paths = Paths::from_home(home);
	let store = Arc::new(Store::open(&paths).unwrap());
	let (local, local_rx) = watch::channel(NodeInfo::default());
	let (hb, hb_rx) = watch::channel(Heartbeat::default());
	let (mesh, rx) = Mesh::start(Arc::new(cfg), paths, id.clone(), store.clone(), local_rx, hb_rx);
	// Tests list far more names than 64 KiB of keys hold; the cap has its own tests.
	T {
		mesh,
		rx,
		id: id.clone(),
		store,
		local,
		hb,
		_dir: dir,
	}
}

fn start(id: &Arc<Identity>, cfg: Config) -> T {
	let d = tempfile::tempdir().unwrap();
	let home = d.path().to_path_buf();
	start_in(id, cfg, &home, Some(d))
}

/// Every node knows every other with `message`.
fn full(ids: &[&Arc<Identity>]) -> Vec<T> {
	ids.iter()
		.map(|me| {
			let peers = ids
				.iter()
				.filter(|o| o.name != me.name)
				.map(|o| peer(o, &[Permission::Message]))
				.collect();
			start(me, cfg(me, peers))
		})
		.collect()
}

fn link(a: &T, b: &T) {
	let (ca, cb) = memory_pair(&format!("{}<->{}", a.name(), b.name()));
	a.mesh.attach_dialed(ca, b.name());
	b.mesh.accept(cb, a.name());
}

async fn until(what: &str, f: impl Fn() -> bool) {
	// 30 s: handshakes in debug builds are slow when every test runs at once (Windows especially).
	for _ in 0..1500 {
		if f() {
			return;
		}
		tokio::time::sleep(Duration::from_millis(20)).await;
	}
	panic!("timed out waiting for {what}");
}

async fn delivery(t: &mut T) -> Delivery {
	delivery_in(t, 10).await
}

async fn delivery_in(t: &mut T, secs: u64) -> Delivery {
	let name = t.name();
	tokio::time::timeout(Duration::from_secs(secs), async {
		loop {
			match t.rx.recv().await {
				Some(MeshEvent::Delivery(d)) => return d,
				Some(_) => {}
				None => panic!("event stream ended"),
			}
		}
	})
	.await
	.unwrap_or_else(|_| panic!("{name} got no delivery"))
}

/// No delivery within `ms`.
async fn quiet(t: &mut T, ms: u64) -> bool {
	tokio::time::timeout(Duration::from_millis(ms), async {
		loop {
			if let Some(MeshEvent::Delivery(_)) | None = t.rx.recv().await {
				return;
			}
		}
	})
	.await
	.is_err()
}

fn hops(t: &T, node: &str) -> Option<u32> {
	t.mesh
		.nodes()
		.into_iter()
		.find(|n| n.info.name == node)
		.and_then(|n| n.hops)
}

/// An envelope signed at `ts` with a chosen id and ttl.
fn env_at(id: &Identity, msg: MsgId, to: Dest, kind: u16, body: &[u8], ts: u64, ttl: u8) -> Envelope {
	let s = Signed {
		id: msg,
		from: id.name.clone(),
		key: id.public().fingerprint(),
		to,
		ts_ms: ts,
		kind,
		body: body.to_vec(),
	};
	let signed = to_cbor(&s).unwrap();
	let sig = id.sign(&[ENV_CONTEXT, &signed].concat());
	Envelope { signed, sig, ttl }
}

/// A sealed envelope from `id` to `to`, as the mesh would make it.
fn sealed_at(id: &Identity, to: &T, msg: MsgId, kind: u16, body: &[u8], ts: u64, ttl: u8) -> Envelope {
	let sealed = sc_proto::crypto::seal(&to.prekey(), msg, &id.name, &to.name(), kind, body, Codec::None).unwrap();
	env_at(id, msg, Dest::Node(to.name()), kind::SEALED, &sealed, ts, ttl)
}

fn sealed(id: &Identity, to: &T, kind: u16, body: &[u8]) -> Envelope {
	sealed_at(id, to, MsgId::random(), kind, body, now_ms(), DEFAULT_TTL)
}

/// A peer that speaks raw frames over a Noise link it opened: it hands every envelope it receives to `rx`.
struct Raw {
	id: Arc<Identity>,
	w: BoxWrite,
	noise: Arc<StatelessTransportState>,
	sent: u64,
	rx: mpsc::UnboundedReceiver<(Signed, Envelope)>,
	/// Every frame it receives that is not an envelope.
	frames: mpsc::UnboundedReceiver<Frame>,
	/// Private half of the prekey it announces, so the mesh can seal acks to it.
	secret: [u8; pq::KEM_SK_LEN],
}

/// What a test handshake does wrong.
#[derive(Clone, Copy, PartialEq)]
enum Twist {
	None,
	/// Signs the wrong handshake hash.
	Binding,
	/// Decapsulates a flipped ML-KEM ciphertext, so its PSK is not the responder's.
	Kem,
	/// Presents its protocol 2 (ed25519) key.
	LegacyKey,
	/// Says it speaks protocol 2.
	Proto2,
}

impl Raw {
	async fn connect(id: &Arc<Identity>, to: &T) -> Self {
		let mut r = Self::handshake(id, to, false).await.unwrap();
		r.announce(&[&to.name()]).await;
		r
	}

	/// Noise `XXpsk3` as the initiator; `bad_binding` signs the wrong handshake hash. `Err` carries the verdict.
	async fn handshake(id: &Arc<Identity>, to: &T, bad_binding: bool) -> Result<Self, String> {
		let twist = if bad_binding { Twist::Binding } else { Twist::None };
		Self::handshake_as(id, to, twist, id.name.clone()).await
	}

	/// A handshake whose transport claims `claimed` (empty: none, as a TCP listener's).
	async fn handshake_as(id: &Arc<Identity>, to: &T, twist: Twist, claimed: String) -> Result<Self, String> {
		Self::handshake_with(id, to, twist, claimed, &[]).await
	}

	/// [`Raw::connect`] for a peer whose `Hello` advertises `features`.
	async fn connect_with(id: &Arc<Identity>, to: &T, features: &[&str]) -> Self {
		let mut r = Self::handshake_with(id, to, Twist::None, id.name.clone(), features)
			.await
			.unwrap();
		r.announce(&[&to.name()]).await;
		r
	}

	async fn handshake_with(
		id: &Arc<Identity>,
		to: &T,
		twist: Twist,
		claimed: String,
		features: &[&str],
	) -> Result<Self, String> {
		let (mine, theirs) = memory_pair("raw");
		to.mesh.accept(theirs, claimed);
		let Conn {
			mut reader,
			writer: mut w,
			..
		} = mine;
		let params: snow::params::NoiseParams = NOISE_PARAMS.parse().unwrap();
		let keys = snow::Builder::new(params.clone()).generate_keypair().unwrap();
		let b = snow::Builder::new(params).prologue(NOISE_PROLOGUE).unwrap();
		let mut hs = b.local_private_key(&keys.private).unwrap().build_initiator().unwrap();
		let (mut buf, mut out) = (vec![0u8; link::NOISE_MSG], vec![0u8; link::NOISE_MSG]);
		let (dk, ek) = pq::link_kem().unwrap();
		w.write_all(&link::LINK_MAGIC).await.unwrap();
		let n = hs.write_message(&ek, &mut out).unwrap();
		link::write_hs(&mut w, &out[..n]).await.unwrap();
		let msg = link::read_hs(&mut reader).await.map_err(|e| e.to_string())?;
		let n = hs.read_message(&msg, &mut buf).unwrap();
		let theirs: LinkHello = from_cbor(&buf[..n]).unwrap();
		let mut ct = theirs.kem.clone();
		if twist == Twist::Kem {
			ct[0] ^= 1;
		}
		hs.set_psk(3, &pq::link_decaps(&dk, &ct).unwrap()).unwrap();
		let h = if twist == Twist::Binding {
			vec![0u8; 64]
		} else {
			hs.get_handshake_hash().to_vec()
		};
		let key = if twist == Twist::LegacyKey {
			id.legacy_public()
		} else {
			id.public()
		};
		let hello = Hello {
			proto: if twist == Twist::Proto2 { 2 } else { PROTO },
			name: id.name.clone(),
			key: key.as_bytes().to_vec(),
			nonce: [0; 32],
			features: features.iter().map(|f| f.to_string()).collect(),
			software: "test".into(),
		};
		let sig = id.sign(&noise_bind_message(&keys.public, &h, &theirs.kem));
		let lh = LinkHello {
			hello,
			sig,
			kem: Vec::new(),
			migration: id.migration(),
		};
		let n = hs.write_message(&to_cbor(&lh).unwrap(), &mut out).unwrap();
		link::write_hs(&mut w, &out[..n]).await.unwrap();
		let noise = Arc::new(hs.into_stateless_transport_mode().unwrap());
		let mut received = 0;
		match link::read_sealed(&mut reader, &noise, &mut received).await {
			Ok(Some(Frame::Ping(_))) => {}
			other => return Err(format!("{other:?}")),
		}
		let (tx, rx) = mpsc::unbounded_channel();
		let (ftx, frames) = mpsc::unbounded_channel();
		let n2 = noise.clone();
		tokio::spawn(async move {
			while let Ok(Some(f)) = link::read_sealed(&mut reader, &n2, &mut received).await {
				match f {
					Frame::Envelope(e) => {
						if let Ok(s) = decode(&e) {
							let _ = tx.send((s, e));
						}
					}
					f => {
						let _ = ftx.send(f);
					}
				}
			}
		});
		let secret = pq::random().unwrap();
		Ok(Self {
			id: id.clone(),
			w,
			noise,
			sent: 0,
			rx,
			frames,
			secret,
		})
	}

	/// Noise `XXpsk3` as the responder, dialed by `from` (`initiator = true` on `from`), advertising `features`.
	async fn accept_with(id: &Arc<Identity>, from: &T, features: &[&str]) -> Self {
		let (mine, theirs) = memory_pair("raw-accept");
		from.mesh.attach_dialed(theirs, id.name.clone());
		let Conn {
			mut reader,
			writer: mut w,
			..
		} = mine;
		let params: snow::params::NoiseParams = NOISE_PARAMS.parse().unwrap();
		let keys = snow::Builder::new(params.clone()).generate_keypair().unwrap();
		let b = snow::Builder::new(params).prologue(NOISE_PROLOGUE).unwrap();
		let mut hs = b.local_private_key(&keys.private).unwrap().build_responder().unwrap();
		let (mut buf, mut out) = (vec![0u8; link::NOISE_MSG], vec![0u8; link::NOISE_MSG]);
		let mut magic = [0u8; 4];
		reader.read_exact(&mut magic).await.unwrap();
		assert_eq!(magic, link::LINK_MAGIC);
		let msg = link::read_hs(&mut reader).await.unwrap();
		let n = hs.read_message(&msg, &mut buf).unwrap();
		let (kem, ss) = pq::link_encaps(&buf[..n]).unwrap();
		hs.set_psk(3, &ss).unwrap();
		let h = hs.get_handshake_hash().to_vec();
		let hello = Hello {
			proto: PROTO,
			name: id.name.clone(),
			key: id.public().as_bytes().to_vec(),
			nonce: [0; 32],
			features: features.iter().map(|f| f.to_string()).collect(),
			software: "test".into(),
		};
		let sig = id.sign(&noise_bind_message(&keys.public, &h, &kem));
		let lh = LinkHello {
			hello,
			sig,
			kem: kem.to_vec(),
			migration: id.migration(),
		};
		let n = hs.write_message(&to_cbor(&lh).unwrap(), &mut out).unwrap();
		link::write_hs(&mut w, &out[..n]).await.unwrap();
		let msg = link::read_hs(&mut reader).await.unwrap();
		let _ = hs.read_message(&msg, &mut buf).unwrap();
		let noise = Arc::new(hs.into_stateless_transport_mode().unwrap());
		let mut sent = 0;
		let wire = link::seal_frame(&noise, &mut sent, &to_cbor(&Frame::Ping(0)).unwrap()).unwrap();
		w.write_all(&wire).await.unwrap();
		w.flush().await.unwrap();
		let (tx, rx) = mpsc::unbounded_channel();
		let (ftx, frames) = mpsc::unbounded_channel();
		let n2 = noise.clone();
		let mut received = 0;
		tokio::spawn(async move {
			while let Ok(Some(f)) = link::read_sealed(&mut reader, &n2, &mut received).await {
				match f {
					Frame::Envelope(e) => {
						if let Ok(s) = decode(&e) {
							let _ = tx.send((s, e));
						}
					}
					f => {
						let _ = ftx.send(f);
					}
				}
			}
		});
		let secret = pq::random().unwrap();
		let mut r = Self {
			id: id.clone(),
			w,
			noise,
			sent,
			rx,
			frames,
			secret,
		};
		r.announce(&[&from.name()]).await;
		r
	}

	async fn frame(&mut self, f: &Frame) {
		let wire = link::seal_frame(&self.noise, &mut self.sent, &to_cbor(f).unwrap()).unwrap();
		self.w.write_all(&wire).await.unwrap();
		self.w.flush().await.unwrap();
	}

	async fn send(&mut self, e: &Envelope) {
		self.frame(&Frame::Envelope(e.clone())).await;
	}

	/// Broadcast a `NodeInfo` with these links and its prekey.
	async fn announce(&mut self, links: &[&str]) {
		let info = NodeInfo {
			name: self.id.name.clone(),
			key: self.id.public().as_bytes().to_vec(),
			links: links.iter().map(|l| l.to_string()).collect(),
			prekeys: vec![PreKey::new(&self.id, &self.secret, now_ms())],
			migration: self.id.migration(),
			..Default::default()
		};
		let e = self
			.id
			.seal(Dest::Broadcast, kind::NODE_INFO, to_cbor(&info).unwrap())
			.unwrap();
		self.send(&e).await;
	}

	/// The next `E2eAck` that reaches this peer.
	async fn ack(&mut self) -> MsgId {
		tokio::time::timeout(Duration::from_secs(10), async {
			loop {
				let (s, _) = self.rx.recv().await.expect("raw link closed");
				if s.kind != kind::SEALED || s.to != Dest::Node(self.id.name.clone()) {
					continue;
				}
				let sealed: Sealed = from_cbor(&s.body).unwrap();
				let (k, body) =
					sc_proto::crypto::open_sealed(&self.secret, s.id, &s.from, &self.id.name, &sealed).unwrap();
				if k == kind::E2E_ACK {
					return from_cbor::<E2eAck>(&body).unwrap().id;
				}
			}
		})
		.await
		.expect("no E2eAck")
	}
}

#[tokio::test]
async fn chain_unicast_broadcast_unknown_kind_compression_and_self() {
	let (ia, ib, ic) = (ident("a"), ident("b"), ident("c"));
	let mut v = full(&[&ia, &ib, &ic]);
	let (mut c, mut b, mut a) = (v.pop().unwrap(), v.pop().unwrap(), v.pop().unwrap());
	link(&a, &b);
	link(&b, &c);
	until("a and c can seal to each other", || a.ready("c") && c.ready("a")).await;
	assert_eq!(hops(&a, "c"), Some(2));
	assert_eq!(hops(&a, "a"), Some(0));

	a.mesh
		.send(Dest::Node("c".into()), kind::CHAT, b"hi".to_vec(), false)
		.await
		.unwrap();
	let d = delivery(&mut c).await;
	assert_eq!(
		(d.from.as_str(), d.kind, d.body.as_slice()),
		("a", kind::CHAT, &b"hi"[..])
	);
	assert_eq!(d.allow, vec![Permission::Message]);

	a.mesh
		.send(Dest::Node("c".into()), 99, b"future".to_vec(), false)
		.await
		.unwrap();
	assert_eq!(
		delivery(&mut c).await.kind,
		99,
		"a relay forwards kinds it does not know"
	);

	let big = b"a body that compresses well; ".repeat(10_000);
	a.mesh
		.send(Dest::Node("c".into()), kind::JOB, big.clone(), false)
		.await
		.unwrap();
	assert_eq!(delivery(&mut c).await.body, big);

	let huge = vec![0u8; 2 * MAX_FRAME];
	assert!(
		a.mesh
			.send(Dest::Node("c".into()), kind::JOB, huge.clone(), false)
			.await
			.is_err(),
		"too big"
	);
	assert!(
		a.mesh
			.send(Dest::Node("c".into()), kind::JOB, huge, true)
			.await
			.is_err(),
		"too big for custody too"
	);
	assert_eq!(a.store.outbox_len(), 0);

	a.mesh
		.send(Dest::Broadcast, kind::CHAT, b"all".to_vec(), false)
		.await
		.unwrap();
	assert_eq!(delivery(&mut b).await.body, b"all");
	assert_eq!(delivery(&mut c).await.body, b"all");
	assert!(quiet(&mut b, 300).await && quiet(&mut c, 50).await, "once each");
	assert!(quiet(&mut a, 50).await, "the origin gets none of its own broadcast");
	assert!(a.mesh.send(Dest::Broadcast, 98, b"x".to_vec(), false).await.is_err());
	a.mesh
		.send(Dest::Node("c".into()), 98, b"new".to_vec(), false)
		.await
		.unwrap();
	assert_eq!(delivery(&mut c).await.kind, 98, "an unknown kind passes a relay sealed");

	a.mesh
		.send(Dest::Node("a".into()), kind::CHAT, b"me".to_vec(), true)
		.await
		.unwrap();
	assert_eq!(delivery(&mut a).await.body, b"me");
	assert_eq!(a.store.outbox_len(), 0, "no custody for a local delivery");

	let nodes = a.mesh.nodes();
	assert_eq!(nodes.len(), 3);
	assert!(nodes.iter().all(|n| n.online), "{nodes:?}");
	assert_eq!(
		nodes.iter().find(|n| n.info.name == "b").unwrap().info.links,
		vec!["a", "c"]
	);
	assert!(
		nodes.iter().find(|n| n.info.name == "c").unwrap().path.is_some(),
		"a routed node has a path"
	);
	until("a has a round trip to b", || {
		a.mesh.link_stats().iter().any(|(p, rtt, _)| p == "b" && rtt.is_some())
	})
	.await;
}

#[tokio::test]
async fn custody_delivers_once_after_the_destination_links() {
	let (ia, ib, ic) = (ident("a"), ident("b"), ident("c"));
	let mut v = full(&[&ia, &ib, &ic]);
	let (mut c, b, a) = (v.pop().unwrap(), v.pop().unwrap(), v.pop().unwrap());
	link(&a, &b);
	until("a reaches b", || a.ready("b")).await;
	assert!(
		a.mesh
			.send(Dest::Node("c".into()), kind::CHAT, b"x".to_vec(), false)
			.await
			.is_err(),
		"no route"
	);
	let id = a
		.mesh
		.send(Dest::Node("c".into()), kind::CHAT, b"later".to_vec(), true)
		.await
		.unwrap();
	assert_eq!(a.store.outbox_len(), 1);
	assert!(quiet(&mut c, 300).await);

	link(&b, &c);
	let d = delivery(&mut c).await;
	assert_eq!((d.id, d.body.as_slice()), (id, &b"later"[..]));
	until("the E2eAck empties a's outbox", || a.store.outbox_len() == 0).await;
	assert!(quiet(&mut c, 500).await, "exactly once");
}

#[tokio::test]
async fn restamped_resend_accepted_and_replay_rejected_after_restart() {
	let (im, ix) = (ident("m"), ident("x"));
	let d = tempfile::tempdir().unwrap();
	let home = d.path().to_path_buf();
	let mut m = start_in(&im, cfg(&im, vec![peer(&ix, &[Permission::Message])]), &home, None);
	let mut x = Raw::connect(&ix, &m).await;

	let id = MsgId::random();
	let old = sealed_at(&ix, &m, id, kind::CHAT, b"one", now_ms() - 8 * 24 * 3600 * 1000, 8);
	x.send(&old).await;
	assert!(quiet(&mut m, 300).await, "too old");
	let fresh = sealed_at(&ix, &m, id, kind::CHAT, b"one", now_ms(), 8);
	x.send(&fresh).await;
	assert_eq!(delivery(&mut m).await.id, id, "the re-stamped copy is accepted");
	assert_eq!(x.ack().await, id);

	x.send(&fresh).await;
	assert!(quiet(&mut m, 300).await, "a replay is not delivered again");
	assert_eq!(x.ack().await, id, "but it is acknowledged again");

	x.send(&sealed_at(
		&ix,
		&m,
		MsgId::random(),
		kind::CHAT,
		b"f",
		now_ms() + 3_600_000,
		8,
	))
	.await;
	let mut forged = sealed(&ix, &m, kind::CHAT, b"forged");
	forged.sig[0] ^= 1;
	x.send(&forged).await;
	assert!(quiet(&mut m, 300).await, "future and forged envelopes are dropped");

	m.mesh.shutdown().await;
	drop(m);
	let mut m = start_in(&im, cfg(&im, vec![peer(&ix, &[Permission::Message])]), &home, None);
	let mut x = Raw::connect(&ix, &m).await;
	x.send(&fresh).await;
	assert_eq!(x.ack().await, id, "prekeys and seen ids survive a restart");
	assert!(quiet(&mut m, 300).await);
	x.send(&sealed(&ix, &m, kind::CHAT, b"new")).await;
	assert_eq!(delivery(&mut m).await.body, b"new");
}

/// An envelope in this node's own name that comes in over a link is dropped, even signed with this node's own key:
/// a message from this node counts as local and may wake its sessions, so only this node makes one.
#[tokio::test]
async fn an_envelope_in_this_nodes_own_name_is_dropped() {
	let (im, ix) = (ident("m"), ident("x"));
	let mut m = start(&im, cfg(&im, vec![peer(&ix, &[Permission::Message])]));
	let mut x = Raw::connect(&ix, &m).await;
	x.send(&sealed(&im, &m, kind::CHAT, b"from m itself")).await;
	assert!(
		quiet(&mut m, 500).await,
		"an envelope in m's own name came in over a link"
	);
	x.send(&sealed(&ix, &m, kind::CHAT, b"from x")).await;
	assert_eq!(delivery(&mut m).await.body, b"from x");
}

#[tokio::test]
async fn garbled_or_misaddressed_sealed_envelopes_are_dropped() {
	let (im, ix, io) = (ident("m"), ident("x"), ident("o"));
	let mut m = start(&im, cfg(&im, vec![peer(&ix, &[Permission::Message])]));
	let other = start(&io, cfg(&io, vec![]));
	let mut x = Raw::connect(&ix, &m).await;
	let id = MsgId::random();

	let good = sealed_at(&ix, &m, id, kind::CHAT, b"real", now_ms(), 8);
	let s = decode(&good).unwrap();
	let mut z: Sealed = from_cbor(&s.body).unwrap();
	z.ct[3] ^= 1;
	x.send(&env_at(
		&ix,
		id,
		Dest::Node("m".into()),
		kind::SEALED,
		&to_cbor(&z).unwrap(),
		now_ms(),
		8,
	))
	.await;
	let to_other = sc_proto::crypto::seal(&other.prekey(), id, "x", "m", kind::CHAT, b"real", Codec::None).unwrap();
	x.send(&env_at(
		&ix,
		id,
		Dest::Node("m".into()),
		kind::SEALED,
		&to_other,
		now_ms(),
		8,
	))
	.await;
	x.send(&env_at(
		&ix,
		MsgId::random(),
		Dest::Node("m".into()),
		kind::CHAT,
		b"plain",
		now_ms(),
		8,
	))
	.await;
	assert!(
		quiet(&mut m, 300).await,
		"garbled, sealed to another prekey, or not sealed at all"
	);

	x.send(&good).await;
	assert_eq!(
		delivery(&mut m).await.body,
		b"real",
		"the bad copies did not take the id"
	);
}

#[tokio::test]
async fn a_relay_cannot_read_a_sealed_chat() {
	let (ia, ic, ix) = (ident("a"), ident("c"), ident("x"));
	let m = [Permission::Message];
	let a = start(&ia, cfg(&ia, vec![peer(&ic, &m), peer(&ix, &m)]));
	let mut c = start(&ic, cfg(&ic, vec![peer(&ia, &m), peer(&ix, &m)]));
	let mut xa = Raw::connect(&ix, &a).await;
	let mut xc = Raw::connect(&ix, &c).await;
	xa.announce(&["a", "c"]).await;
	xc.announce(&["a", "c"]).await;
	type Seen = Arc<Mutex<Vec<(u16, Vec<u8>)>>>;
	let seen: Seen = Arc::default();
	let log = seen.clone();
	// x relays everything between a and c, keeping what it could look at.
	tokio::spawn(async move {
		loop {
			let (from_a, (s, mut e)) = tokio::select! {
				Some(m) = xa.rx.recv() => (true, m),
				Some(m) = xc.rx.recv() => (false, m),
				else => return,
			};
			log.lock().unwrap().push((s.kind, s.body.clone()));
			e.ttl -= 1;
			if from_a { xc.send(&e).await } else { xa.send(&e).await }
		}
	});
	until("a can seal to c through x", || a.ready("c")).await;
	a.mesh
		.send(
			Dest::Node("c".into()),
			kind::CHAT,
			b"only c may read this".to_vec(),
			true,
		)
		.await
		.unwrap();
	assert_eq!(delivery(&mut c).await.body, b"only c may read this");
	until("c's ack comes back through x", || a.store.outbox_len() == 0).await;
	let seen = seen.lock().unwrap();
	assert!(seen.iter().any(|(k, _)| *k == kind::SEALED));
	assert!(
		seen.iter().all(|(_, b)| !b.windows(9).any(|w| w == b"only c ma")),
		"x saw only ciphertext"
	);
}

#[tokio::test]
async fn link_bytes_are_encrypted() {
	let (ia, ib) = (ident("alpha"), ident("bravo"));
	let mut v = full(&[&ia, &ib]);
	let (mut b, a) = (v.pop().unwrap(), v.pop().unwrap());
	let (ca, ta) = memory_pair("alpha<->tap");
	let (tb, cb) = memory_pair("tap<->bravo");
	let wire: Arc<Mutex<Vec<u8>>> = Arc::default();
	for (mut r, mut w) in [(ta.reader, tb.writer), (tb.reader, ta.writer)] {
		let wire = wire.clone();
		tokio::spawn(async move {
			let mut buf = [0u8; 4096];
			while let Ok(n @ 1..) = tokio::io::AsyncReadExt::read(&mut r, &mut buf).await {
				wire.lock().unwrap().extend_from_slice(&buf[..n]);
				if w.write_all(&buf[..n]).await.is_err() {
					return;
				}
			}
		});
	}
	a.mesh.attach_dialed(ca, "bravo".into());
	b.mesh.accept(cb, "alpha".into());
	until("alpha can seal to bravo", || a.ready("bravo")).await;
	a.mesh
		.send(Dest::Broadcast, kind::CHAT, b"broadcast-marker".to_vec(), false)
		.await
		.unwrap();
	a.mesh
		.send(
			Dest::Node("bravo".into()),
			kind::CHAT,
			b"unicast-marker".to_vec(),
			false,
		)
		.await
		.unwrap();
	delivery(&mut b).await;
	delivery(&mut b).await;
	let wire = wire.lock().unwrap();
	assert!(wire.len() > 1000);
	for needle in [
		&b"broadcast-marker"[..],
		b"unicast-marker",
		b"alpha",
		b"bravo",
		&ia.public().as_bytes()[..8],
	] {
		assert!(
			!wire.windows(needle.len()).any(|w| w == needle),
			"{:?} on the wire",
			String::from_utf8_lossy(needle)
		);
	}
}

#[tokio::test]
async fn a_wrong_identity_binding_is_refused() {
	let (im, ix) = (ident("m"), ident("x"));
	let m = start(&im, cfg(&im, vec![peer(&ix, &[Permission::Message])]));
	let verdict = Raw::handshake(&ix, &m, true).await.err();
	assert!(verdict.as_deref().is_some_and(|v| v.contains("auth")), "{verdict:?}");
	assert!(m.mesh.links().0.is_empty());
	assert!(
		Raw::handshake_as(&ix, &m, Twist::Kem, "x".into()).await.is_err(),
		"a PSK from another ML-KEM secret fails the handshake"
	);
	assert!(m.mesh.links().0.is_empty());
	assert!(
		Raw::handshake(&ix, &m, false).await.is_ok(),
		"the right binding is accepted"
	);
}

/// m as a protocol 2 build left it: it holds `id`'s ed25519 key.
fn legacy_peer(id: &Identity) -> PeerConfig {
	PeerConfig {
		allow: vec![Permission::Message],
		..PeerConfig::new(&id.name, id.legacy_public())
	}
}

/// A node whose config is in its `config.toml` too, so a pinned key can be written there.
fn start_saved(id: &Arc<Identity>, cfg: Config) -> (T, Paths) {
	let d = tempfile::tempdir().unwrap();
	let paths = Paths::from_home(d.path());
	paths.ensure().unwrap();
	cfg.save(&paths).unwrap();
	let home = d.path().to_path_buf();
	(start_in(id, cfg, &home, Some(d)), paths)
}

/// The next `KeyPinned` within `ms`.
async fn pinned(t: &mut T, ms: u64) -> Option<String> {
	tokio::time::timeout(Duration::from_millis(ms), async {
		loop {
			match t.rx.recv().await {
				Some(MeshEvent::KeyPinned(n)) => return Some(n),
				Some(_) => {}
				None => return None,
			}
		}
	})
	.await
	.ok()
	.flatten()
}

fn key_in_file(p: &Paths, name: &str) -> PublicKey {
	Config::load(p).unwrap().peer(name).unwrap().key.clone()
}

/// `id`'s `NodeInfo` with its migration statement, signed with its v2 key.
fn info_env(id: &Identity) -> Envelope {
	let info = NodeInfo {
		name: id.name.clone(),
		key: id.public().as_bytes().to_vec(),
		migration: id.migration(),
		..Default::default()
	};
	id.seal(Dest::Broadcast, kind::NODE_INFO, to_cbor(&info).unwrap())
		.unwrap()
}

/// An envelope as a protocol 2 node makes it: its ed25519 key in `Signed.key`, an ed25519 signature.
fn legacy_env(id: &Identity, to: Dest, kind: u16, body: &[u8]) -> Envelope {
	use ed25519_dalek::Signer;
	let seed: [u8; 32] = hex::decode(id.seed_hex()).unwrap().try_into().unwrap();
	let sk = ed25519_dalek::SigningKey::from_bytes(&seed);
	let s = Signed {
		id: MsgId::random(),
		from: id.name.clone(),
		key: sk.verifying_key().to_bytes(),
		to,
		ts_ms: now_ms(),
		kind,
		body: body.to_vec(),
	};
	let signed = to_cbor(&s).unwrap();
	let sig = sk
		.sign(&[&b"shared-compute env v1"[..], &signed].concat())
		.to_bytes()
		.to_vec();
	Envelope {
		signed,
		sig,
		ttl: DEFAULT_TTL,
	}
}

#[tokio::test]
async fn a_v2_node_refuses_protocol_2_in_every_form() {
	let (im, ix, iy) = (ident("m"), ident("x"), ident("y"));
	// m holds x by its v2 key and y still by its protocol 2 key.
	let mut m = start(&im, cfg(&im, vec![peer(&ix, &[Permission::Message]), legacy_peer(&iy)]));

	// A protocol 2 dialer opens with its first Noise message: m hangs up without an answer.
	let (mine, theirs) = memory_pair("old");
	m.mesh.accept(theirs, "x".into());
	let Conn {
		mut reader,
		writer: mut w,
		..
	} = mine;
	link::write_hs(&mut w, &[0u8; 32]).await.unwrap();
	assert!(link::read_hs(&mut reader).await.is_err(), "no answer to protocol 2");

	for (id, twist) in [(&ix, Twist::LegacyKey), (&iy, Twist::LegacyKey), (&ix, Twist::Proto2)] {
		let verdict = Raw::handshake_as(id, &m, twist, id.name.clone()).await.err();
		assert!(verdict.as_deref().is_some_and(|v| v.contains("auth")), "{verdict:?}");
	}
	assert!(m.mesh.links().0.is_empty());

	// Envelopes signed the protocol 2 way, even with the very key m holds, are dropped.
	let mut x = Raw::connect(&ix, &m).await;
	let body = sc_proto::crypto::seal(&m.prekey(), MsgId::random(), "x", "m", kind::CHAT, b"old", Codec::None).unwrap();
	x.send(&legacy_env(&ix, Dest::Node("m".into()), kind::SEALED, &body))
		.await;
	let old_info = NodeInfo {
		name: "y".into(),
		key: iy.legacy_public().as_bytes().to_vec(),
		..Default::default()
	};
	x.send(&legacy_env(
		&iy,
		Dest::Broadcast,
		kind::NODE_INFO,
		&to_cbor(&old_info).unwrap(),
	))
	.await;
	assert!(quiet(&mut m, 300).await, "a protocol 2 envelope is dropped");
	assert_eq!(m.mesh.st().key_of("y"), Some(&iy.legacy_public()), "and pins nothing");
	x.send(&sealed(&ix, &m, kind::CHAT, b"new")).await;
	assert_eq!(delivery(&mut m).await.body, b"new");
}

#[tokio::test]
async fn a_v2_dialer_reports_an_older_peer_and_keeps_trying() {
	let (ia, ib) = (ident("a"), ident("b"));
	let d = tempfile::tempdir().unwrap();
	let sock = d.path().join("old.sock");
	let mut listener = sc_transport::local::Listener::bind(&sock).unwrap();
	tokio::spawn(async move {
		while let Ok(s) = listener.accept().await {
			// What protocol 2 does: the magic reads as a handshake length over 1 GB, so it hangs up.
			let (mut r, _w) = sc_transport::local::split(s);
			let _ = link::read_hs(&mut r).await;
		}
	});
	let mut pb = peer(&ib, &[Permission::Message]);
	pb.dial = Some(DialSpec::Unix(sock.display().to_string()));
	let a = start(&ia, cfg(&ia, vec![pb]));
	let down = |a: &T| a.mesh.links().1.into_iter().find(|l| l.peer == "b").unwrap();
	until("a names the version", || {
		down(&a).error.is_some_and(|e| e.contains("older than protocol 3"))
	})
	.await;
	assert!(!down(&a).stopped, "retried with backoff until b updates");
}

#[tokio::test]
async fn a_protocol_2_key_moves_to_v2_once_through_a_handshake() {
	let (im, ix) = (ident("m"), ident("x"));
	let (mut m, paths) = start_saved(&im, cfg(&im, vec![legacy_peer(&ix)]));

	// Another node named x has a valid statement of its own, but not one by x's old key.
	let verdict = Raw::handshake(&ident("x"), &m, false).await.err();
	assert!(verdict.as_deref().is_some_and(|v| v.contains("auth")), "{verdict:?}");
	assert_eq!(key_in_file(&paths, "x"), ix.legacy_public());

	let mut x = Raw::connect(&ix, &m).await;
	assert_eq!(pinned(&mut m, 10_000).await.as_deref(), Some("x"));
	assert_eq!(key_in_file(&paths, "x"), ix.public(), "config.toml holds the v2 key");
	assert!(
		std::fs::read_to_string(paths.config_file())
			.unwrap()
			.contains("mldsa87-ed448:"),
		"in its text form"
	);

	// The link stays up and carries sealed traffic both ways.
	let e = sealed(&ix, &m, kind::CHAT, b"after");
	assert_eq!(e.sig.len(), pq::SIG_LEN);
	let z: Sealed = from_cbor(&decode(&e).unwrap().body).unwrap();
	assert_eq!(z.enc.len(), pq::KEM_CT_LEN);
	x.send(&e).await;
	assert_eq!(delivery(&mut m).await.body, b"after");
	assert_eq!(x.ack().await, decode(&e).unwrap().id);

	// Pinned once: neither the old key nor another statement moves it again.
	for (id, twist) in [(&ident("x"), Twist::None), (&ix, Twist::LegacyKey)] {
		let verdict = Raw::handshake_as(id, &m, twist, "x".into()).await.err();
		assert!(verdict.as_deref().is_some_and(|v| v.contains("auth")), "{verdict:?}");
	}
	assert_eq!(key_in_file(&paths, "x"), ix.public());
	assert!(pinned(&mut m, 300).await.is_none());
}

#[tokio::test]
async fn a_protocol_2_key_moves_to_v2_through_gossip() {
	let (im, ix, iy) = (ident("m"), ident("x"), ident("y"));
	let (mut m, paths) = start_saved(&im, cfg(&im, vec![peer(&ix, &[Permission::Message]), legacy_peer(&iy)]));
	let mut x = Raw::connect(&ix, &m).await;

	// y never links to m: x passes its `NodeInfo` on.
	x.send(&info_env(&ident("y"))).await;
	assert!(pinned(&mut m, 500).await.is_none(), "a statement not by y's old key");
	x.send(&info_env(&iy)).await;
	assert_eq!(pinned(&mut m, 10_000).await.as_deref(), Some("y"));
	assert_eq!(key_in_file(&paths, "y"), iy.public());
	assert_eq!(m.mesh.st().key_of("y"), Some(&iy.public()));

	x.send(&info_env(&ident("y"))).await;
	assert!(pinned(&mut m, 500).await.is_none(), "a v2 key is never replaced");
	assert_eq!(key_in_file(&paths, "y"), iy.public());
}

#[tokio::test]
async fn an_unnamed_dialer_cannot_tell_known_names_from_unknown_ones() {
	let (im, ix) = (ident("m"), ident("x"));
	let m = start(&im, cfg(&im, vec![peer(&ix, &[Permission::Message])]));
	let unnamed = |id: Arc<Identity>| {
		let m = &m;
		async move {
			Raw::handshake_as(&id, m, Twist::None, String::new())
				.await
				.err()
				.unwrap_or_default()
		}
	};
	// A stranger trying the known name x and a name nobody has hears the same.
	let (known, nobody) = (unnamed(ident("x")).await, unnamed(ident("nobody")).await);
	assert!(known.contains("unknown"), "{known}");
	assert_eq!(known, nobody, "the verdict tells which names are known");
	// x's own key claiming another name is refused whatever that name is.
	let renamed = Arc::new(Identity::from_seed_hex("y", &ix.seed_hex()).unwrap());
	assert!(unnamed(renamed).await.contains("auth"));
	assert!(unnamed(ix.clone()).await.is_empty(), "x itself gets in");
	// A transport that names the dialer (`link --from x`) still tells it its key contradicts.
	assert!(
		Raw::handshake(&ident("x"), &m, false)
			.await
			.err()
			.is_some_and(|v| v.contains("auth"))
	);
}

#[tokio::test]
async fn an_unknown_key_is_retried_and_a_contradicting_one_stops_the_dialer() {
	let (ia, ib) = (ident("a"), ident("b"));
	let d = tempfile::tempdir().unwrap();
	let sock = d.path().join("b.sock");
	// b does not know a yet (an introduction may still come): a keeps trying, with backoff.
	let b = start(&ib, cfg(&ib, vec![]));
	let mut pa = peer(&ib, &[Permission::Message]);
	pa.dial = Some(DialSpec::Unix(sock.display().to_string()));
	let mut listener = sc_transport::local::Listener::bind(&sock).unwrap();
	let a = start(&ia, cfg(&ia, vec![pa]));
	let count = Arc::new(AtomicU64::new(0));
	let (bm, n) = (b.mesh.clone(), count.clone());
	tokio::spawn(async move {
		while let Ok(s) = listener.accept().await {
			n.fetch_add(1, Ordering::Relaxed);
			let (r, w) = sc_transport::local::split(s);
			bm.accept(from_halves(Box::new(r), Box::new(w), "accepted"), "a".into());
		}
	});
	let stopped = |a: &T| a.mesh.links().1.iter().any(|l| l.peer == "b" && l.stopped);
	until("a dials b again", || count.load(Ordering::Relaxed) >= 2).await;
	assert!(!stopped(&a), "an unknown key is not a rejection");

	// Now b knows another key under the name a: that contradicts, and a stops for good.
	b.mesh
		.reload(Arc::new(cfg(&ib, vec![peer(&ident("a"), &[Permission::Message])])));
	until("a stops dialing b", || stopped(&a)).await;
	let tries = count.load(Ordering::Relaxed);
	tokio::time::sleep(Duration::from_secs(3)).await;
	assert_eq!(count.load(Ordering::Relaxed), tries, "no attempt after a rejection");
	assert!(b.mesh.links().0.is_empty() && a.mesh.links().0.is_empty());

	a.mesh.retry("b");
	until("a dials once more", || count.load(Ordering::Relaxed) == tries + 1).await;
	until("and stops again", || stopped(&a)).await;

	// The other way round: b is known to a but under a different key; a refuses and stops itself.
	let (ia2, ib2) = (ident("a"), ident("b"));
	let mut wrong = peer(&ident("b"), &[Permission::Message]);
	wrong.dial = Some(DialSpec::Unix(d.path().join("nothing").display().to_string()));
	let a2 = start(&ia2, cfg(&ia2, vec![wrong]));
	let b2 = start(&ib2, cfg(&ib2, vec![peer(&ia2, &[Permission::Message])]));
	link(&a2, &b2);
	until("a2 refuses b2 and stops", || stopped(&a2)).await;
	assert!(b2.mesh.links().0.is_empty());
}

#[tokio::test]
async fn introductions_give_message_only_rights() {
	let (ia, ib, ic, id) = (ident("a"), ident("b"), ident("c"), ident("d"));
	let intro = [Permission::Message, Permission::Introduce];
	let a = start(&ia, cfg(&ia, vec![peer(&ib, &intro)]));
	let b = start(
		&ib,
		cfg(
			&ib,
			vec![peer(&ia, &[Permission::Message]), peer(&ic, &[Permission::Message])],
		),
	);
	let c = start(&ic, cfg(&ic, vec![peer(&ib, &intro)]));
	b.local.send_replace(vouch(&[&ia, &ic]));
	// c is introduced with message rights only, so its own vouching for d must count for nothing.
	c.local.send_replace(vouch(&[&id]));
	link(&a, &b);
	link(&b, &c);
	until("a and c can seal to each other", || a.ready("c") && c.ready("a")).await;
	let mut a = a;
	c.mesh
		.send(Dest::Node("a".into()), kind::CHAT, b"hello".to_vec(), false)
		.await
		.unwrap();
	let got = delivery(&mut a).await;
	assert_eq!((got.from.as_str(), got.allow.clone()), ("c", vec![Permission::Message]));
	let nodes = a.mesh.nodes();
	let cn = nodes.iter().find(|n| n.info.name == "c").unwrap();
	assert_eq!(cn.allow, vec!["message"]);
	assert!(
		nodes.iter().all(|n| n.info.name != "d"),
		"only peers allowed `introduce` introduce"
	);
}

#[tokio::test]
async fn introduced_members_get_their_groups_introduced_rights() {
	use Permission::{Introduce, Jobs, Message, Store, Tunnel};
	let io = ident("o");
	// x, which introduces them all, may do everything here: only the scopes narrow.
	let x = PeerConfig {
		sandbox: false,
		..peer(&ident("x"), &[Message, Introduce, Jobs, Store, Tunnel])
	};
	let mut co = cfg(&io, vec![x]);
	co.policy.introduced_allow = vec![Message, Store];
	co.policy.introduced_send = vec![Grant::Store];
	co.groups = vec![
		GroupConfig {
			name: "open".into(),
			allow: vec![Message, Introduce, Jobs],
			send: vec![Grant::Jobs],
			introduced_allow: Some(vec![Message, Jobs, Tunnel, Introduce]),
			introduced_send: Some(vec![Grant::Jobs, Grant::Notify]),
			..Default::default()
		},
		GroupConfig {
			name: "plain".into(),
			allow: vec![Message, Introduce, Store],
			send: vec![Grant::Store, Grant::Jobs],
			..Default::default()
		},
		GroupConfig {
			name: "mute".into(),
			allow: vec![Message, Introduce],
			introduced_allow: Some(vec![]),
			..Default::default()
		},
	];
	let o = start(&io, co);
	let mut st = o.mesh.st();
	for (n, g) in [
		("a", None),
		("b", Some("open")),
		("c", Some("plain")),
		("d", Some("mute")),
		("e", Some("gone")),
	] {
		let intro = Intro {
			key: ident(n).public(),
			by: "x".into(),
			gone_ms: None,
			group: g.map(String::from),
		};
		st.introduced.insert(n.into(), intro);
	}
	assert_eq!(st.allow_of("a"), [Message, Store], "outside groups: the policy");
	assert_eq!(
		st.allow_of("b"),
		[Message, Jobs, Introduce],
		"the group's list, within its allow"
	);
	assert_eq!(
		st.allow_of("c"),
		[Message, Store],
		"unset: the policy, within the group's allow"
	);
	assert!(st.allow_of("d").is_empty(), "set to nothing");
	assert!(st.allow_of("e").is_empty(), "a group the config lacks gives nothing");
	assert_eq!(st.send_of("a"), [Grant::Store]);
	assert_eq!(st.send_of("b"), [Grant::Jobs], "notify is not in the group's send");
	assert_eq!(st.send_of("c"), [Grant::Store]);
	assert!(st.send_of("d").is_empty() && st.send_of("e").is_empty());
	for (n, g) in [("b", "open"), ("c", "plain"), ("d", "mute")] {
		let shown = st.cfg.group(g).unwrap().introduced_rights(&st.cfg.policy);
		assert_eq!(
			(st.allow_of(n), st.send_of(n)),
			shown,
			"what `group show` prints for {g}"
		);
	}
	let may: Vec<bool> = [None, Some("open"), Some("plain"), Some("mute")]
		.into_iter()
		.map(|g| st.introduced_may_introduce(g))
		.collect();
	assert_eq!(may, [false, true, false, false], "introducing follows the same rights");
	// `*` in what a scope is told: only where that scope's introduced nodes may run jobs or stash.
	let info = NodeInfo {
		accepts_jobs_from: vec!["*".into()],
		stash_from: vec!["*".into()],
		notes_from: vec!["a".into()],
		workspace_from: vec!["a".into()],
		handoff_from: vec!["a".into()],
		..Default::default()
	};
	for (scope, jobs, store) in [
		(None, false, true),
		(Some("open"), true, false),
		(Some("plain"), false, true),
		(Some("mute"), false, false),
	] {
		let v = st.scoped_info(&info, scope);
		assert_eq!(
			(v.accepts_jobs_from == ["*"], v.stash_from == ["*"]),
			(jobs, store),
			"{scope:?}"
		);
		assert_eq!(
			v.notes_from.is_empty(),
			scope.is_some(),
			"a group never learns who takes notes"
		);
		assert_eq!(
			v.workspace_from.is_empty(),
			scope.is_some(),
			"nor who shares workspaces"
		);
		assert_eq!(v.handoff_from.is_empty(), scope.is_some(), "nor who moves sessions");
	}
}

#[tokio::test]
async fn an_introduced_member_of_a_sandboxed_group_has_its_traffic_flagged() {
	use Permission::{Introduce, Jobs, Message};
	let (io, ih, iz) = (ident("o"), ident("h"), ident("z"));
	let mut co = cfg(&io, vec![peer(&ih, &[Message, Introduce, Jobs])]);
	co.peers[0].group = Some("team".into());
	co.groups = vec![GroupConfig {
		name: "team".into(),
		allow: vec![Message, Introduce, Jobs],
		introduced_allow: Some(vec![Message, Jobs]),
		..Default::default()
	}];
	let mut o = start(&io, co);
	let h = start(&ih, cfg(&ih, vec![peer(&io, &[Message]), peer(&iz, &[Message])]));
	let z = start(&iz, cfg(&iz, vec![peer(&ih, &[Message, Introduce])]));
	h.local.send_replace(vouch(&[&io, &iz]));
	link(&o, &h);
	link(&h, &z);
	until("z can seal to o", || z.ready("o")).await;
	z.mesh
		.send(Dest::Node("o".into()), kind::CHAT, b"hi".to_vec(), false)
		.await
		.unwrap();
	let d = loop {
		let d = delivery(&mut o).await;
		if d.kind == kind::CHAT {
			break d;
		}
	};
	assert_eq!((d.from.as_str(), d.allow.clone()), ("z", vec![Message, Jobs]));
	assert!(
		d.sandbox,
		"an introduced member's jobs run sandboxed, as its group's peers' do"
	);
	assert_eq!(
		d.group.as_deref(),
		Some("team"),
		"and within its introducer's group's limits"
	);
}

fn vouch(ids: &[&Arc<Identity>]) -> NodeInfo {
	NodeInfo {
		peers: ids
			.iter()
			.map(|i| PeerRef {
				name: i.name.clone(),
				key: i.public().as_bytes().to_vec(),
			})
			.collect(),
		..Default::default()
	}
}

#[tokio::test]
async fn an_introduction_outlives_a_forgetful_introducer_for_a_while() {
	let (ia, ib, ic) = (ident("a"), ident("b"), ident("c"));
	let m = [Permission::Message];
	let a = start(
		&ia,
		cfg(&ia, vec![peer(&ib, &[Permission::Message, Permission::Introduce])]),
	);
	let b = start(&ib, cfg(&ib, vec![peer(&ia, &m), peer(&ic, &m)]));
	b.local.send_replace(vouch(&[&ic]));
	link(&a, &b);
	let knows_c = |t: &T| t.mesh.nodes().iter().any(|n| n.info.name == "c");
	until("a learns c", || knows_c(&a)).await;

	// b restarts and gossips before it knows its peers again: c stays known...
	b.local.send_replace(NodeInfo::default());
	until("a hears b list nobody", || {
		a.mesh
			.nodes()
			.iter()
			.any(|n| n.info.name == "b" && n.info.peers.is_empty() && n.info.ts_ms > 0)
	})
	.await;
	assert!(knows_c(&a), "forgotten the moment b stopped listing it");
	// ...until the grace runs out.
	a.mesh.st().intro_grace_ms = 200;
	until("a forgets c", || !knows_c(&a)).await;

	// Taking `introduce` away in the config ends it at once.
	a.mesh.st().intro_grace_ms = INTRO_GRACE_MS;
	b.local.send_replace(vouch(&[&ic]));
	until("a learns c again", || knows_c(&a)).await;
	b.local.send_replace(NodeInfo::default());
	a.mesh.reload(Arc::new(cfg(&ia, vec![peer(&ib, &m)])));
	assert!(!knows_c(&a), "b may no longer introduce");
}

#[tokio::test]
async fn a_new_link_hears_introducers_before_the_nodes_they_introduce() {
	let (ia, ib, ic, id) = (ident("a"), ident("b"), ident("c"), ident("d"));
	let (m, intro) = ([Permission::Message], [Permission::Message, Permission::Introduce]);
	let a = start(&ia, cfg(&ia, vec![peer(&ib, &m)]));
	let b = start(&ib, cfg(&ib, vec![peer(&ia, &m), peer(&ic, &m), peer(&id, &m)]));
	let c = start(&ic, cfg(&ic, vec![peer(&ib, &intro), peer(&id, &m)]));
	let d = start(&id, cfg(&id, vec![peer(&ib, &intro), peer(&ic, &m)]));
	b.local.send_replace(vouch(&[&ia, &ic, &id]));
	link(&a, &b);
	link(&b, &c);
	until("c can seal to a", || c.ready("a")).await;
	// a's NodeInfo does not change again: d gets it only from c's replay, after b's that introduces a.
	link(&c, &d);
	until("d can seal to a", || d.ready("a")).await;
}

#[tokio::test]
async fn routes_use_only_links_both_ends_list_and_custody_goes_around_a_dropping_relay() {
	let ids: Vec<Arc<Identity>> = ["a", "b", "m", "c", "x"].map(ident).to_vec();
	let refs: Vec<&Arc<Identity>> = ids.iter().collect();
	let mut v = full(&refs);
	let _x = v.pop().unwrap();
	let (mut c, m, b, a) = (v.pop().unwrap(), v.pop().unwrap(), v.pop().unwrap(), v.pop().unwrap());
	link(&a, &b);
	link(&b, &m);
	link(&m, &c);
	until("a reaches c in three hops", || hops(&a, "c") == Some(3) && a.ready("c")).await;
	let next = |a: &T| a.mesh.st().routes.get("c").map(|r| r.next.clone());

	// x links only to a but claims a link to c too: a shortcut that c never confirms is not taken.
	let ix = ids[4].clone();
	let mut xa = Raw::handshake(&ix, &a, false).await.unwrap();
	xa.announce(&["a", "c"]).await;
	until("a hears x", || {
		a.mesh.st().nodes.get("x").is_some_and(|n| n.links.len() == 2)
	})
	.await;
	tokio::time::sleep(Duration::from_millis(200)).await;
	assert_eq!((next(&a).as_deref(), hops(&a, "c")), (Some("b"), Some(3)));

	// Linked to c for real, x is the shorter path, and drops everything it should forward.
	let mut xc = Raw::handshake(&ix, &c, false).await.unwrap();
	xc.announce(&["a", "c"]).await;
	until("a routes to c through x", || next(&a).as_deref() == Some("x")).await;
	a.mesh
		.send(Dest::Node("c".into()), kind::CHAT, b"held".to_vec(), true)
		.await
		.unwrap();
	assert_eq!(delivery(&mut c).await.body, b"held", "the resend went around x");
	until("c's ack reaches a around x", || a.store.outbox_len() == 0).await;
	drop((xa, xc, b, m));
}

#[tokio::test]
async fn equal_paths_prefer_config_peers_as_relays() {
	let (ia, ib, ic, iaa) = (ident("a"), ident("b"), ident("c"), ident("aa"));
	let m = [Permission::Message];
	// a knows aa only through b's introduction; by name alone aa would relay a's traffic to c.
	let a = start(
		&ia,
		cfg(
			&ia,
			vec![peer(&ib, &[Permission::Message, Permission::Introduce]), peer(&ic, &m)],
		),
	);
	let b = start(&ib, cfg(&ib, vec![peer(&ia, &m), peer(&ic, &m), peer(&iaa, &m)]));
	let c = start(&ic, cfg(&ic, vec![peer(&ia, &m), peer(&ib, &m), peer(&iaa, &m)]));
	let aa = start(&iaa, cfg(&iaa, vec![peer(&ia, &m), peer(&ib, &m), peer(&ic, &m)]));
	b.local.send_replace(vouch(&[&iaa]));
	link(&a, &b);
	until("a learns aa", || a.mesh.nodes().iter().any(|n| n.info.name == "aa")).await;
	link(&a, &aa);
	link(&b, &c);
	link(&aa, &c);
	until("a reaches c in two hops through both", || {
		let two = hops(&a, "c") == Some(2);
		let st = a.mesh.st();
		two && st.lists("c", "aa") && st.lists("aa", "c") && st.lists("c", "b")
	})
	.await;
	assert_eq!(
		a.mesh.st().routes.get("c").map(|r| r.next.clone()).as_deref(),
		Some("b")
	);
}

#[tokio::test]
async fn ttl_runs_out_at_a_relay() {
	let (ib, ic, ix) = (ident("b"), ident("c"), ident("x"));
	let m = [Permission::Message];
	let b = start(&ib, cfg(&ib, vec![peer(&ic, &m), peer(&ix, &m)]));
	let mut c = start(&ic, cfg(&ic, vec![peer(&ib, &m), peer(&ix, &m)]));
	link(&b, &c);
	let mut x = Raw::connect(&ix, &b).await;
	until("b reaches c", || b.mesh.reachable("c")).await;
	x.send(&sealed_at(&ix, &c, MsgId::random(), kind::CHAT, b"1", now_ms(), 1))
		.await;
	assert!(quiet(&mut c, 300).await, "ttl 1 ends at the relay");
	x.send(&sealed_at(&ix, &c, MsgId::random(), kind::CHAT, b"2", now_ms(), 2))
		.await;
	assert_eq!(delivery(&mut c).await.body, b"2");
	// The hop count is unsigned: a relay drops one over MAX_TTL, so nobody can make an envelope live longer.
	x.send(&sealed_at(
		&ix,
		&c,
		MsgId::random(),
		kind::CHAT,
		b"far",
		now_ms(),
		MAX_TTL + 1,
	))
	.await;
	assert!(quiet(&mut c, 300).await, "a ttl over the cap is dropped");
	x.send(&sealed_at(
		&ix,
		&c,
		MsgId::random(),
		kind::CHAT,
		b"16",
		now_ms(),
		MAX_TTL,
	))
	.await;
	assert_eq!(delivery(&mut c).await.body, b"16");
}

#[tokio::test]
async fn one_link_per_pair_the_smaller_name_dials() {
	let (ia, ib) = (ident("a"), ident("b"));
	let mut v = full(&[&ia, &ib]);
	let (mut b, a) = (v.pop().unwrap(), v.pop().unwrap());
	link(&a, &b);
	link(&b, &a);
	until("one link each", || {
		a.mesh.links().0.len() == 1 && b.mesh.links().0.len() == 1
	})
	.await;
	tokio::time::sleep(Duration::from_millis(300)).await;
	let (la, lb) = (a.mesh.links().0, b.mesh.links().0);
	assert_eq!((la.len(), lb.len()), (1, 1));
	assert_eq!(
		(la[0].direction.as_str(), lb[0].direction.as_str()),
		("dialed", "accepted")
	);
	until("a can seal to b", || a.ready("b")).await;
	a.mesh
		.send(Dest::Node("b".into()), kind::CHAT, b"ok".to_vec(), false)
		.await
		.unwrap();
	assert_eq!(delivery(&mut b).await.body, b"ok");
}

#[tokio::test]
async fn routes_around_a_dropped_link_and_floods_once_on_a_cycle() {
	let ids: Vec<Arc<Identity>> = ["a", "b", "c", "d"].map(ident).to_vec();
	let refs: Vec<&Arc<Identity>> = ids.iter().collect();
	let mut v = full(&refs);
	let (mut d, mut c, mut b, a) = (v.pop().unwrap(), v.pop().unwrap(), v.pop().unwrap(), v.pop().unwrap());
	link(&a, &b);
	link(&b, &c);
	link(&c, &d);
	link(&a, &d);
	until("a has c two hops away", || {
		hops(&a, "c") == Some(2) && a.ready("c") && c.mesh.reachable("a")
	})
	.await;
	assert_eq!(
		a.mesh.st().routes.get("c").map(|r| r.next.clone()),
		Some("b".into()),
		"ties go by name"
	);

	a.mesh
		.send(Dest::Broadcast, kind::CHAT, b"all".to_vec(), false)
		.await
		.unwrap();
	for t in [&mut b, &mut c, &mut d] {
		assert_eq!(delivery(t).await.body, b"all");
	}
	assert!(
		quiet(&mut b, 300).await && quiet(&mut c, 50).await && quiet(&mut d, 50).await,
		"once each"
	);

	let q = b.mesh.st().link_to("c").map(|l| l.queue.clone()).unwrap();
	q.close("test");
	until("a routes to c through d", || {
		a.mesh.st().routes.get("c").is_some_and(|r| r.next == "d")
	})
	.await;
	a.mesh
		.send(Dest::Node("c".into()), kind::CHAT, b"around".to_vec(), false)
		.await
		.unwrap();
	assert_eq!(delivery(&mut c).await.body, b"around");
}

#[tokio::test]
async fn hostile_frames_drop_the_link_not_the_node() {
	let (im, ix) = (ident("m"), ident("x"));
	let mut m = start(&im, cfg(&im, vec![peer(&ix, &[Permission::Message])]));
	let mut x = Raw::connect(&ix, &m).await;
	x.w.write_all(&[0, 0, 0, 3, 0xff, 0xff, 0xff]).await.unwrap();
	x.w.flush().await.unwrap();
	until("the link is dropped", || m.mesh.links().0.is_empty()).await;
	let mut x = Raw::connect(&ix, &m).await;
	x.w.write_all(&u32::MAX.to_be_bytes()).await.unwrap();
	x.w.flush().await.unwrap();
	until("the link is dropped again", || m.mesh.links().0.is_empty()).await;
	let mut x = Raw::connect(&ix, &m).await;
	x.send(&sealed(&ix, &m, kind::CHAT, b"still here")).await;
	assert_eq!(delivery(&mut m).await.body, b"still here");
}

#[tokio::test]
async fn only_gossip_chat_and_presence_travel_as_broadcasts() {
	let (im, in_, ix) = (ident("m"), ident("n"), ident("x"));
	let p = [Permission::Message];
	let mut m = start(&im, cfg(&im, vec![peer(&in_, &p), peer(&ix, &p)]));
	let mut n = start(&in_, cfg(&in_, vec![peer(&im, &p), peer(&ix, &p)]));
	link(&m, &n);
	let mut x = Raw::connect(&ix, &m).await;
	until("m reaches n", || m.ready("n")).await;
	for k in [kind::JOB, kind::NOTICE, kind::STASH, kind::TUNNEL, kind::E2E_ACK, 98] {
		x.send(&env_at(
			&ix,
			MsgId::random(),
			Dest::Broadcast,
			k,
			b"junk",
			now_ms(),
			DEFAULT_TTL,
		))
		.await;
	}
	x.send(&env_at(
		&ix,
		MsgId::random(),
		Dest::Node("n".into()),
		kind::JOB,
		b"junk",
		now_ms(),
		DEFAULT_TTL,
	))
	.await;
	assert!(
		quiet(&mut m, 300).await && quiet(&mut n, 50).await,
		"dropped at the first hop"
	);
	x.send(&env_at(
		&ix,
		MsgId::random(),
		Dest::Broadcast,
		kind::CHAT,
		b"hi",
		now_ms(),
		DEFAULT_TTL,
	))
	.await;
	assert_eq!(delivery(&mut m).await.body, b"hi");
	assert_eq!(delivery(&mut n).await.body, b"hi");
}

/// Frame `n` of a stream: 250 KiB that do not compress, so the queues count all of it.
fn big(n: u32) -> Vec<u8> {
	let mut x = u64::from(n) + 1;
	let noise = std::iter::repeat_with(|| {
		x ^= x << 13;
		x ^= x >> 7;
		x ^= x << 17;
		x.to_be_bytes()
	});
	let mut body = n.to_be_bytes().to_vec();
	body.extend(noise.take(32 << 10).flatten().take(250 << 10));
	body
}

/// A link `a` opens to `b` over which nothing reaches `b` while the returned switch is on.
fn slow_link(a: &T, b: &T) -> watch::Sender<bool> {
	let ((ca, near), (far, cb)) = (memory_pair("near"), memory_pair("far"));
	let (shut, mut is_shut) = watch::channel(false);
	let (mut near_r, mut near_w) = (near.reader, near.writer);
	let (mut far_r, mut far_w) = (far.reader, far.writer);
	tokio::spawn(async move {
		let mut buf = vec![0; 64 << 10];
		while let Ok(n) = near_r.read(&mut buf).await {
			if n == 0 || is_shut.wait_for(|s| !*s).await.is_err() || far_w.write_all(&buf[..n]).await.is_err() {
				return;
			}
		}
	});
	tokio::spawn(async move { tokio::io::copy(&mut far_r, &mut near_w).await });
	a.mesh.attach_dialed(ca, b.name());
	b.mesh.accept(cb, a.name());
	shut
}

/// What one job has under way waits at a relay whose next hop is stuck: the link it came in on is read on, so
/// messages and beats of its peer still arrive there.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stuck_next_hop_does_not_stop_the_link_behind_it() {
	let (ia, ib, ic) = (ident("a"), ident("b"), ident("c"));
	let t = full(&[&ia, &ib, &ic]);
	let [a, mut b, mut c]: [T; 3] = t.try_into().ok().unwrap();
	link(&a, &b);
	let shut = slow_link(&b, &c);
	until("a to reach c through b", || a.ready("c") && a.ready("b")).await;
	shut.send_replace(true);
	// More than the 256 frames a relay held before it stopped reading, and what the link buffers.
	const FRAMES: u32 = 400;
	let m = a.mesh.clone();
	let bulk = tokio::spawn(async move {
		for n in 0..FRAMES {
			m.send(Dest::Node("c".into()), kind::JOB, n.to_be_bytes().to_vec(), false)
				.await
				.unwrap();
		}
		m.send(Dest::Node("b".into()), kind::CHAT, b"for b".to_vec(), false)
			.await
			.unwrap();
	});
	let limit = Duration::from_secs(40);
	tokio::time::timeout(limit, bulk).await.expect("a sends on").unwrap();
	assert_eq!(delivery_in(&mut b, 40).await.body, b"for b", "b reads on");
	// What paces a handover of b towards c: none of this is b's own.
	assert!(b.mesh.queued("c") < 1 << 20, "{} bytes", b.mesh.queued("c"));
	shut.send_replace(false);
	for n in 0..FRAMES {
		assert_eq!(delivery(&mut c).await.body[..4], n.to_be_bytes(), "in order");
	}
}

/// Big envelopes are checked beside each other, small ones at their turn: all come out in the order they came in, and
/// a big one with a bad signature never does.
#[tokio::test]
async fn big_and_small_frames_keep_their_order_and_a_forged_big_one_is_dropped() {
	let (ix, ib) = (ident("x"), ident("b"));
	let mut b = start(&ib, cfg(&ib, vec![peer(&ix, &[Permission::Message])]));
	let mut x = Raw::connect(&ix, &b).await;
	for n in 0..12u32 {
		let body = if n % 3 == 1 { n.to_be_bytes().to_vec() } else { big(n) };
		let mut e = sealed(&ix, &b, kind::JOB, &body);
		if n == 6 {
			e.sig[0] ^= 1;
		}
		x.send(&e).await;
	}
	for n in (0..12u32).filter(|n| *n != 6) {
		assert_eq!(delivery(&mut b).await.body[..4], n.to_be_bytes());
	}
}

/// What all links hold for others has one limit. Past it a link still takes a frame at a time, so a slow one stops no
/// other, and what leaves or dies with its link makes room again.
#[tokio::test]
async fn relayed_frames_share_one_room_for_the_whole_node() {
	let all = Arc::<AtomicUsize>::default();
	let links: Vec<_> = (0..64).map(|_| Queue::new(all.clone())).collect();
	let push = |q: &Queue| {
		q.try_push(vec![0; MAX_FRAME], Class::Relay, Tally::Other)
			.unwrap()
			.is_none()
	};
	let filled: usize = links.iter().map(|q| (0..).take_while(|_| push(q)).count()).sum();
	assert!(
		(RELAY_TOTAL..=RELAY_TOTAL + 64 * MAX_FRAME).contains(&(filled * MAX_FRAME)),
		"{filled} MiB"
	);
	assert_eq!(all.load(Ordering::Relaxed), filled * MAX_FRAME);
	let last = links.last().unwrap();
	assert!(!push(last));
	assert!(last.pop().await.is_some());
	assert!(push(last) && !push(last), "one frame went, one fits");
	drop(links);
	assert_eq!(all.load(Ordering::Relaxed), 0);
}

/// The data of one whole job window fits a link's room for others, sealed and signed.
#[tokio::test]
async fn one_job_window_fits_the_room_for_relayed_frames() {
	let (ix, ib) = (ident("x"), ident("b"));
	let b = start(&ib, cfg(&ib, vec![peer(&ix, &[Permission::Message])]));
	let chunk = 64 << 10;
	let one = encode(&Frame::Envelope(sealed(&ix, &b, kind::JOB, &vec![0; chunk]))).unwrap();
	assert!(
		one.len() * (sc_proto::JOB_WINDOW as usize / chunk) <= RELAY_BYTES,
		"{}",
		one.len()
	);
}

/// Small frames are sealed on the async threads, so at most half of these do it at the same time.
#[tokio::test]
async fn small_seals_leave_async_threads_free() {
	let t = full(&[&ident("a"), &ident("b")]);
	link(&t[0], &t[1]);
	until("a to reach b", || t[0].ready("b")).await;
	let seal = || tokio::time::timeout(Duration::ZERO, t[0].mesh.seal("b", kind::JOB, b"x".to_vec()));
	let all = t[0]
		.mesh
		.inner
		.small
		.acquire_many(half_the_cpus() as u32)
		.await
		.unwrap();
	assert!(seal().await.is_err(), "waits for its turn");
	drop(all);
	assert!(seal().await.unwrap().is_ok());
}

/// Pings and their answers measure the path, not what is queued; a flood of pings gets no such place.
#[tokio::test]
async fn pings_and_pongs_go_ahead_of_what_is_queued() {
	let q = Queue::new(Arc::default());
	q.try_push(vec![0; 9], Class::Bulk, Tally::Other).unwrap();
	let ka = tokio::spawn(keepalive(q.clone(), Arc::default(), Arc::default(), Arc::default()));
	until("a ping", || q.lock().items.len() == 2).await;
	ka.abort();
	assert_eq!(q.lock().items[0].1, Class::Urgent, "the ping");
	(0..100).for_each(|n| q.push_pong(n).unwrap());
	let st = q.lock();
	let bulk = st.items.iter().position(|(_, c, _)| *c == Class::Bulk);
	assert_eq!((bulk, st.items.len()), (Some(8), 102));
}

/// What is relayed has its own room on a link: this node's frames still fit when it is full, and the other way round.
#[test]
fn relayed_frames_and_own_ones_have_their_own_room() {
	let q = Queue::new(Arc::default());
	let push = |class| q.try_push(vec![0; 1 << 20], class, Tally::Other).unwrap().is_none();
	let fill = |class| (0..).take_while(|_| push(class)).count();
	assert_eq!(
		(fill(Class::Relay), fill(Class::Bulk)),
		(RELAY_BYTES >> 20, QUEUE_BYTES >> 20)
	);
	let pop = || q.lock().pop().unwrap();
	pop();
	assert!(push(Class::Relay) && !push(Class::Bulk), "a relayed frame went");
	(1..RELAY_BYTES >> 20).for_each(|_| drop(pop()));
	pop();
	assert!(push(Class::Bulk) && !push(Class::Bulk), "an own one went");
	while q.lock().pop().is_some() {}
	let st = q.lock();
	assert_eq!((st.bytes, st.relayed), (0, (0, 0)));
}

#[test]
fn full_queue_drops_old_gossip_keeps_control_and_holds_bulk() {
	let q = Queue::new(Arc::default());
	let f = |n| encode(&Frame::Ping(n)).unwrap();
	let t = Tally::Other;
	for i in 0..QUEUE_FRAMES as u64 {
		q.try_push(f(i), Class::Gossip, t).unwrap();
	}
	q.try_push(f(1000), Class::Control, t).unwrap();
	assert_eq!(q.lock().items.len(), QUEUE_FRAMES + 1, "control is never dropped");
	assert!(q.try_push(f(1001), Class::Bulk, t).unwrap().is_some(), "bulk waits");
	q.try_push(f(1002), Class::Gossip, t).unwrap();
	assert_eq!(q.lock().items.len(), QUEUE_FRAMES + 1, "the oldest gossip made room");
	assert_eq!(q.lock().items.front().map(|(b, _, _)| b.clone()), Some(f(1)));
	assert_eq!(q.lock().items.back().map(|(b, _, _)| b.clone()), Some(f(1002)));
	q.close("x");
	assert!(q.try_push(f(1003), Class::Control, t).is_err());
}

#[tokio::test]
async fn a_handoff_go_leaves_before_staged_parts_queued_ahead_of_it() {
	let q = Queue::new(Arc::default());
	let f = |n| encode(&Frame::Ping(n)).unwrap();
	// A staging round fills the link with transcript parts; then the machine shuts down.
	for i in 0..8 {
		q.try_push(f(i), class_of(kind::HANDOFF), Tally::Other).unwrap();
	}
	q.try_push(f(99), class_of(kind::HANDOFF_GO), Tally::Other).unwrap();
	q.try_push(f(100), class_of(kind::HANDOFF_GO), Tally::Other).unwrap();
	let (first, _) = q.pop().await.unwrap();
	assert_eq!(first, f(99), "the Go waits behind every staged part already queued");
	// Frames of the Go's lane keep their own order, and the rest theirs.
	assert_eq!(q.pop().await.unwrap().0, f(100));
	assert_eq!(q.pop().await.unwrap().0, f(0));
}

#[test]
fn far_paths_get_brotli_until_measured() {
	let hint = |kind: &str, metered: bool| PathInfo {
		kind: kind.into(),
		metered,
		..Default::default()
	};
	let tier = |rate| sc_proto::compress::pick(rate, 0.4, &[30e6; 12]);
	let (lan, remote) = (hint("lan", false), hint("remote", false));
	assert_eq!(tier(plan_rate(None, Some(2), Some(&lan))), Codec::Lz4, "near, idle");
	assert_eq!(tier(plan_rate(None, None, None)), Codec::Lz4, "nothing known");
	assert_eq!(
		tier(plan_rate(None, Some(120), None)),
		Codec::Brotli(4),
		"slow to answer"
	);
	assert_eq!(
		tier(plan_rate(None, Some(5), Some(&remote))),
		Codec::Brotli(4),
		"remote"
	);
	assert_eq!(
		tier(plan_rate(Some(90e6), Some(120), Some(&remote))),
		Codec::Lz4,
		"a backed-up measurement says it is fast"
	);
	assert_eq!(tier(plan_rate(Some(1e6), Some(2), Some(&lan))), Codec::Brotli(9));
	assert_eq!(
		plan_rate(Some(90e6), None, Some(&hint("relayed", false))),
		Some(SLOW_PATH_BPS)
	);
	assert_eq!(
		plan_rate(Some(90e6), None, Some(&hint("lan", true))),
		Some(SLOW_PATH_BPS)
	);
}

#[tokio::test]
async fn heartbeats_merge_load_links_and_presence() {
	let (ia, ib) = (ident("a"), ident("b"));
	let m = [Permission::Message];
	let a = start(&ia, cfg(&ia, vec![peer(&ib, &m)]));
	let mut cb = cfg(&ib, vec![peer(&ia, &m)]);
	cb.mesh.gossip_s = 1;
	let b = start(&ib, cb);
	let presence = Presence {
		idle_ms: Some(5),
		can_notify: true,
		..Default::default()
	};
	let load = sc_proto::Load {
		cpus: 8,
		..Default::default()
	};
	let net = sc_proto::NetInfo {
		uplink: "cellular".into(),
		metered: true,
		..Default::default()
	};
	b.hb.send_replace(Heartbeat {
		load,
		presence: presence.clone(),
		net: net.clone(),
		..Default::default()
	});
	link(&a, &b);
	let seen = || a.mesh.presence().into_iter().find(|(n, ..)| n == "b").unwrap();
	until("a has b's heartbeat", || {
		let (_, p, on) = seen();
		p.can_notify && p.idle_ms >= Some(5) && on
	})
	.await;
	let nb = a.mesh.nodes().into_iter().find(|n| n.info.name == "b").unwrap();
	assert_eq!((nb.info.load.cpus, nb.info.links), (8, vec!["a".to_string()]));
	assert_eq!(b.mesh.presence()[0], ("b".to_string(), presence, true));
	assert_eq!(a.mesh.net_info(), [("b".to_string(), net)], "the far end's uplink");
	b.mesh.shutdown().await;
	let left = seen().1.idle_ms.unwrap();
	tokio::time::sleep(Duration::from_millis(300)).await;
	assert!(
		seen().1.idle_ms.unwrap() >= left + 300,
		"an old heartbeat's ages count on"
	);
}

#[tokio::test]
async fn a_peers_node_info_is_cleaned_and_capped_on_arrival() {
	let (ia, ib) = (ident("a"), ident("b"));
	let m = [Permission::Message];
	let a = start(&ia, cfg(&ia, vec![peer(&ib, &m)]));
	let b = start(&ib, cfg(&ib, vec![peer(&ia, &m)]));
	let long = "x".repeat(10_000);
	// Within one frame (1 MiB) in all.
	let session = |i: usize| sc_proto::SessionInfo {
		agent: "claude".into(),
		id: format!("s{i}"),
		name: Some(format!("\x1b]52;c;eA==\x07{}", "n".repeat(300))),
		cwd: format!("/w\u{202e}\n{}", if i < 3 { long.as_str() } else { "x" }),
		..Default::default()
	};
	let mut sessions: Vec<_> = (0..100).map(session).collect();
	sessions.insert(
		0,
		sc_proto::SessionInfo {
			agent: "claude\x1b[2J".into(),
			..session(999)
		},
	);
	let cap = |id: String| sc_proto::Capability {
		id,
		description: format!("\x1b[31m{long}"),
		..Default::default()
	};
	b.local.send_replace(NodeInfo {
		os: format!("linux\x1b]0;owned\x07{long}"),
		arch: "x86_64\r\n".into(),
		hostname: long.clone(),
		software: format!("\u{2028}{long}"),
		caps: vec![
			cap("tool/cargo".into()),
			cap(format!("tool/{long}")),
			cap("tool/\x1bx".into()),
		],
		sessions,
		..Default::default()
	});
	link(&a, &b);
	until("a has b's info", || {
		a.mesh
			.nodes()
			.iter()
			.any(|n| n.info.name == "b" && !n.info.sessions.is_empty())
	})
	.await;
	let i = a.mesh.nodes().into_iter().find(|n| n.info.name == "b").unwrap().info;
	assert_eq!(
		(i.os.len(), i.arch.as_str()),
		(32, "x86_64  "),
		"line breaks become spaces"
	);
	assert!(i.os.starts_with("linux]0;owned"));
	assert!(i.hostname.chars().count() <= 255 && i.software.chars().count() <= 64);
	assert_eq!(i.caps.len(), 1, "a cap id that is too long or not plain goes");
	assert_eq!(i.caps[0].id, "tool/cargo");
	assert!(i.caps[0].description.chars().count() <= 200 && !i.caps[0].description.contains('\x1b'));
	assert_eq!(i.sessions.len(), 64, "at most 64 sessions");
	assert!(
		i.sessions.iter().all(|s| s.agent == "claude"),
		"an agent name that is not plain goes"
	);
	for s in &i.sessions {
		let name = s.name.as_deref().unwrap();
		assert!(name.chars().count() <= 256 && !name.contains('\x1b'), "{name:?}");
		assert!(s.cwd.chars().count() <= 4096 && !s.cwd.contains(['\n', '\u{202e}']));
	}
}

#[test]
fn a_session_moving_folders_is_not_a_node_info_change() {
	let s = |cwd: &str, seen: u64| sc_proto::SessionInfo {
		id: "s1".into(),
		cwd: cwd.into(),
		last_seen_ms: seen,
		..Default::default()
	};
	let info = |s| NodeInfo {
		sessions: vec![s],
		..Default::default()
	};
	assert_eq!(normalize(&info(s("/a", 1))), normalize(&info(s("/b", 2))));
	let other = sc_proto::SessionInfo {
		id: "s2".into(),
		..s("/a", 1)
	};
	assert_ne!(
		normalize(&info(s("/a", 1))),
		normalize(&info(other)),
		"a new session is a change"
	);
}

#[tokio::test]
async fn relays_skip_the_links_a_heartbeat_names() {
	let (ia, im, ix, iy) = (ident("a"), ident("m"), ident("x"), ident("y"));
	let p = [Permission::Message];
	let mut ca = cfg(&ia, vec![peer(&im, &p), peer(&ix, &p)]);
	ca.mesh.gossip_s = 1;
	let a = start(&ia, ca);
	let m = start(&im, cfg(&im, vec![peer(&ia, &p), peer(&ix, &p), peer(&iy, &p)]));
	link(&a, &m);
	let _xa = Raw::connect(&ix, &a).await;
	let mut xm = Raw::connect(&ix, &m).await;
	let mut y = Raw::connect(&iy, &m).await;
	let names_x = |s: &Signed| {
		s.from == "a"
			&& s.kind == kind::HEARTBEAT
			&& from_cbor::<Heartbeat>(&s.body).is_ok_and(|h| h.links.iter().any(|l| l == "x"))
	};
	let mut relayed = 0;
	while relayed < 3 {
		let (s, _) = tokio::time::timeout(Duration::from_secs(10), y.rx.recv())
			.await
			.expect("y gets a's heartbeats through m")
			.unwrap();
		relayed += usize::from(names_x(&s));
	}
	while let Ok((s, _)) = xm.rx.try_recv() {
		assert!(
			!names_x(&s),
			"m relayed a heartbeat to x, which a's heartbeat names as its own link"
		);
	}
}

#[tokio::test]
async fn metered_paths_get_the_slowest_tier_and_off_disables() {
	let (ia, ib) = (ident("a"), ident("b"));
	let mut v = full(&[&ia, &ib]);
	let (b, a) = (v.pop().unwrap(), v.pop().unwrap());
	link(&a, &b);
	until("a can seal to b", || a.ready("b")).await;
	until("a first round trip", || {
		a.mesh.link_stats().iter().any(|(_, rtt, _)| rtt.is_some())
	})
	.await;
	// A near link (the first ping can be slow while the far side settles in).
	a.mesh.st().links.values().for_each(|l| l.stats.note_rtt(1));
	// Varied words: brotli squeezes them far better than lz4 does.
	let words = [
		"mesh ", "node ", "link ", "prekey ", "seal ", "frame ", "route ", "agent ",
	];
	let mut x = 7u32;
	let body: Vec<u8> = (0..20_000)
		.flat_map(|_| {
			x = x.wrapping_mul(1_103_515_245).wrapping_add(12345);
			words[(x >> 16) as usize % words.len()].bytes()
		})
		.collect();
	let codec_of = |frame: Vec<u8>| {
		let Frame::Envelope(e) = from_cbor(&frame).unwrap() else {
			panic!()
		};
		let s = decode(&e).unwrap();
		let z: Sealed = from_cbor(&s.body).unwrap();
		z.ct.len()
	};
	let fast = codec_of(
		a.mesh
			.sealed("b", MsgId::random(), kind::JOB, body.clone(), Hop::Best, None)
			.await
			.unwrap()
			.0,
	);
	let remote = PathInfo {
		kind: "remote".into(),
		..Default::default()
	};
	a.mesh.set_path_hints([("b".to_string(), remote)].into());
	let far = codec_of(
		a.mesh
			.sealed("b", MsgId::random(), kind::JOB, body.clone(), Hop::Best, None)
			.await
			.unwrap()
			.0,
	);
	assert!(far < fast, "remote and not measured: brotli, not lz4 ({far} < {fast})");
	let hint = PathInfo {
		metered: true,
		..Default::default()
	};
	a.mesh.set_path_hints([("b".to_string(), hint)].into());
	let slow = codec_of(
		a.mesh
			.sealed("b", MsgId::random(), kind::JOB, body.clone(), Hop::Best, None)
			.await
			.unwrap()
			.0,
	);
	assert!(slow < fast, "metered: brotli at a high quality ({slow} < {fast})");
	let mut off = (*a.mesh.st().cfg).clone();
	off.mesh.compression = "off".into();
	a.mesh.reload(Arc::new(off));
	let none = codec_of(
		a.mesh
			.sealed("b", MsgId::random(), kind::JOB, body.clone(), Hop::Best, None)
			.await
			.unwrap()
			.0,
	);
	assert!(none > body.len(), "off: sent as it is");
	drop(b);
}

/// What a raw peer heard within `ms`.
async fn heard(r: &mut Raw, ms: u64) -> Vec<Signed> {
	let mut out = Vec::new();
	let _ = tokio::time::timeout(Duration::from_millis(ms), async {
		while let Some((s, _)) = r.rx.recv().await {
			out.push(s);
		}
	})
	.await;
	out
}

#[tokio::test]
async fn group_scope_reports_its_sandbox_refusal_and_shares_requested_sessions() {
	use sc_config::{Grant, SandboxMode};
	use sc_proto::SessionInfo;
	let (io, ig) = (ident("owner"), ident("guest"));
	let mut config = cfg(
		&io,
		vec![PeerConfig {
			group: Some("team".into()),
			allow: vec![
				Permission::Message,
				Permission::Introduce,
				Permission::Jobs,
				Permission::Store,
				Permission::Tunnel,
			],
			send: vec![Grant::Jobs, Grant::Store, Grant::Notify],
			..peer(&ig, &[])
		}],
	);
	config.jobs.sandbox = SandboxMode::Never;
	config.groups = vec![GroupConfig {
		name: "team".into(),
		allow: vec![
			Permission::Message,
			Permission::Introduce,
			Permission::Jobs,
			Permission::Store,
			Permission::Tunnel,
		],
		send: vec![Grant::Jobs, Grant::Store, Grant::Notify],
		share_sessions: true,
		..Default::default()
	}];
	let owner = start(&io, config);
	let state = owner.mesh.st();
	let cap = |id: &str| sc_proto::Capability {
		id: id.into(),
		..Default::default()
	};
	let info = NodeInfo {
		job_resume: true,
		caps: vec![cap("os/linux"), cap("root/sudo")],
		sessions: vec![SessionInfo {
			node: "owner".into(),
			agent: "tester".into(),
			id: "1".into(),
			..Default::default()
		}],
		..Default::default()
	};
	let team = state.scoped_info(&info, Some("team"));
	let own = state.scoped_info(&info, None);
	assert_eq!(team.group_jobs_refused, Some(true));
	assert_eq!(own.group_jobs_refused, None);
	assert_eq!((team.job_resume, own.job_resume), (false, true));
	assert_eq!((team.caps.len(), own.caps.len()), (1, 2), "a group never sees root");
	assert_eq!(team.sessions.len(), 1);
	assert_eq!(state.allow_of("guest").len(), 5);
	assert_eq!(state.send_of("guest"), [Grant::Jobs, Grant::Store, Grant::Notify]);
	assert!(state.sandboxed("guest"));
	let closed = GroupConfig::default();
	assert_eq!(closed.allow, [Permission::Message, Permission::Introduce]);
	assert!(closed.send.is_empty() && closed.sandbox && !closed.share_sessions);
}

#[tokio::test]
async fn a_group_sees_only_itself_and_cannot_introduce_outsiders() {
	use sc_proto::SessionInfo;
	// o is the node under test: p is its own other machine (which vouches for q), aaa a group peer.
	let (io, ip, iq, ig, iz) = (ident("o"), ident("p"), ident("q"), ident("aaa"), ident("zed"));
	let intro = [Permission::Message, Permission::Introduce];
	let mut co = cfg(&io, vec![peer(&ip, &intro), peer(&ig, &[])]);
	co.peers[1].group = Some("team".into());
	co.peers[1].allow = vec![Permission::Message, Permission::Introduce, Permission::Jobs];
	co.groups = vec![GroupConfig {
		name: "team".into(),
		allow: vec![Permission::Message, Permission::Introduce, Permission::Jobs],
		..Default::default()
	}];
	co.mesh.gossip_s = 1;
	let mut o = start(&io, co);
	let mut cp = cfg(&ip, vec![peer(&io, &[Permission::Message])]);
	// p's heartbeats keep crossing o while the group peer listens.
	cp.mesh.gossip_s = 1;
	let mut p = start(&ip, cp);
	let session = |node: &str| SessionInfo {
		node: node.into(),
		agent: "tester".into(),
		id: "1".into(),
		..Default::default()
	};
	o.local.send_replace(NodeInfo {
		sessions: vec![session("o")],
		accepts_jobs_from: vec!["p".into(), "aaa".into()],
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
	p.local.send_replace(NodeInfo {
		sessions: vec![session("p")],
		..vouch(&[&iq])
	});
	link(&o, &p);
	until("o learns q from p", || o.mesh.st().introduced.contains_key("q")).await;

	let mut g = Raw::connect(&ig, &o).await;
	// The group peer vouches for its own zed, for q and p under keys of its own, and for q's key under a name of its own.
	let fake = ident("q");
	let alias = Arc::new(Identity::from_seed_hex("a-q", &iq.seed_hex()).unwrap());
	let mut info = vouch(&[&iz, &fake, &ident("p"), &alias]);
	(info.name, info.key, info.links) = ("aaa".into(), ig.public().as_bytes().to_vec(), vec!["o".into()]);
	info.prekeys = vec![PreKey::new(&ig, &g.secret, now_ms())];
	g.send(
		&ig.seal(Dest::Broadcast, kind::NODE_INFO, to_cbor(&info).unwrap())
			.unwrap(),
	)
	.await;
	until("o learns zed from aaa", || o.mesh.st().introduced.contains_key("zed")).await;
	{
		let st = o.mesh.st();
		assert_eq!(st.introduced["q"].key, iq.public(), "o's own introducer keeps its name");
		assert_eq!(st.scope_of("q"), None);
		assert_eq!(
			st.scope_of("zed"),
			Some("team"),
			"an introduced node joins its introducer's group"
		);
		assert_eq!(
			st.allow_of("zed"),
			[Permission::Message],
			"introduced_allow, within the group's"
		);
		assert_eq!(
			st.key_of("p"),
			Some(&ip.public()),
			"a group peer cannot rename o's own machines"
		);
	}

	// q's chat passed on by the group peer is dropped; o's own chat reaches the group, its presence touch does not.
	let mut chat = MsgId::random();
	g.send(&env_at(&iq, chat, Dest::Broadcast, kind::CHAT, b"from q", now_ms(), 4))
		.await;
	assert!(
		quiet(&mut o, 300).await,
		"a group peer cannot pass on traffic from outside its group"
	);
	o.mesh
		.send(
			Dest::Broadcast,
			kind::PRESENCE_TOUCH,
			to_cbor(&sc_proto::PresenceTouch {
				node: "p".into(),
				ts_ms: now_ms(),
			})
			.unwrap(),
			false,
		)
		.await
		.unwrap();
	chat = o
		.mesh
		.send(Dest::Broadcast, kind::CHAT, b"hi all".to_vec(), false)
		.await
		.unwrap();
	let got = heard(&mut g, 2500).await;
	let origins: BTreeSet<&str> = got.iter().map(|s| s.from.as_str()).collect();
	assert_eq!(origins, BTreeSet::from(["o"]), "only o itself, never p or q");
	assert!(got.iter().any(|s| s.id == chat));
	assert!(got.iter().all(|s| s.kind != kind::PRESENCE_TOUCH));
	let info: NodeInfo = got
		.iter()
		.rev()
		.find(|s| s.kind == kind::NODE_INFO)
		.map(|s| from_cbor(&s.body).unwrap())
		.expect("o's NodeInfo");
	assert!(info.sessions.is_empty(), "no sessions without share_sessions");
	assert_eq!(info.peers.iter().map(|p| p.name.as_str()).collect::<Vec<_>>(), ["aaa"]);
	assert_eq!(
		(info.links, info.accepts_jobs_from),
		(vec!["aaa".to_string()], vec!["aaa".to_string()])
	);
	let hb: Heartbeat = got
		.iter()
		.rev()
		.find(|s| s.kind == kind::HEARTBEAT)
		.map(|s| from_cbor(&s.body).unwrap())
		.expect("o's heartbeat");
	assert_eq!((hb.links, hb.presence), (vec!["aaa".to_string()], Presence::default()));
	assert_eq!(
		(hb.net.uplink.as_str(), hb.net.iface.as_str()),
		("wifi", ""),
		"no interface name for a group"
	);

	// p hears o's own view: no group peer in it, and nothing from the group.
	until("p sees o's newest info", || {
		p.mesh
			.nodes()
			.iter()
			.any(|n| n.info.name == "o" && n.info.links == ["p"] && !n.info.sessions.is_empty())
	})
	.await;
	let on = p.mesh.nodes().into_iter().find(|n| n.info.name == "o").unwrap();
	assert_eq!(on.info.peers.iter().map(|p| p.name.as_str()).collect::<Vec<_>>(), ["p"]);
	assert!(
		p.mesh
			.nodes()
			.iter()
			.all(|n| n.info.name != "aaa" && n.info.name != "zed")
	);
	while let Ok(ev) = p.rx.try_recv() {
		if let MeshEvent::Delivery(d) = ev {
			assert_ne!(d.from, "aaa", "nothing of the group reaches p");
		}
	}

	// A job-capable group peer's traffic is flagged for the sandbox; o's own machines' is not.
	g.send(&sealed(&ig, &o, kind::CHAT, b"x")).await;
	let d = delivery(&mut o).await;
	assert!(d.from == "aaa" && d.sandbox && d.allow.contains(&Permission::Jobs));
	p.mesh
		.send(Dest::Node("o".into()), kind::CHAT, b"y".to_vec(), false)
		.await
		.unwrap();
	let d = delivery(&mut o).await;
	assert!(d.from == "p" && !d.sandbox);

	// p restarts and lists nobody for a while: q stays o's own, and the group peer's q never takes its name.
	p.local.send_replace(NodeInfo::default());
	until("o hears p list nobody", || {
		o.mesh
			.nodes()
			.iter()
			.any(|n| n.info.name == "p" && n.info.peers.is_empty() && n.info.ts_ms > 0)
	})
	.await;
	{
		let st = o.mesh.st();
		assert_eq!((st.introduced["q"].key.clone(), st.scope_of("q")), (iq.public(), None));
	}
	// And q still gets in under its own name, whatever alias the group gave its key.
	let q_in = Raw::handshake_as(&iq, &o, Twist::None, String::new()).await;
	assert!(q_in.is_ok(), "{:?}", q_in.err());
}

/// A TCP listener whose connections `m` takes as links; its address.
async fn tcp_for(m: &Mesh) -> String {
	let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
	let addr = l.local_addr().unwrap().to_string();
	let m = m.clone();
	tokio::spawn(async move {
		while let Ok((s, _)) = l.accept().await {
			let (r, w) = s.into_split();
			m.accept(from_halves(Box::new(r), Box::new(w), "tcp"), String::new());
		}
	});
	addr
}

#[tokio::test]
async fn lan_addresses_come_first_and_a_spoofed_one_falls_back_to_the_dial() {
	let (ia, ib, ic, ifake) = (ident("a"), ident("b"), ident("c"), ident("a"));
	let m = [Permission::Message];
	let a = start(&ia, cfg(&ia, vec![peer(&ib, &m)]));
	let c = start(&ic, cfg(&ic, vec![peer(&ib, &m)]));
	// Someone on the LAN answers as "a" with a key of its own.
	let fake = start(&ifake, cfg(&ifake, vec![peer(&ib, &m)]));
	let (at_a, at_c, at_fake) = (
		tcp_for(&a.mesh).await,
		tcp_for(&c.mesh).await,
		tcp_for(&fake.mesh).await,
	);
	// Neither a nor c has a dial of its own yet: only their LAN addresses reach them.
	let b = start(&ib, cfg(&ib, vec![peer(&ia, &m), peer(&ic, &m)]));
	b.mesh
		.set_lan_addrs(BTreeMap::from([("a".to_string(), at_fake), ("c".to_string(), at_c)]));
	until("b links to c at its LAN address", || b.mesh.st().link_to("c").is_some()).await;
	until("b's LAN dial to the spoofer fails", || {
		b.mesh.st().dials.get("a").is_some_and(|d| d.error.is_some())
	})
	.await;
	let (stopped, err) = {
		let st = b.mesh.st();
		(st.dials["a"].stopped, st.dials["a"].error.clone().unwrap_or_default())
	};
	assert!(
		err.contains("found on the local network") && err.contains("another key"),
		"{err}"
	);
	assert!(!stopped, "a wrong key on the LAN never stops the dialer");
	let mut pa = peer(&ia, &m);
	pa.dial = Some(DialSpec::Tcp(at_a));
	b.mesh.reload(Arc::new(cfg(&ib, vec![pa, peer(&ic, &m)])));
	until("b falls back to a's own dial", || b.mesh.st().link_to("a").is_some()).await;
	assert_eq!(b.mesh.st().link_to("a").unwrap().key, ia.public());
}

#[tokio::test]
async fn a_peer_marked_sandbox_has_its_traffic_flagged() {
	let (io, ip, iq) = (ident("o"), ident("p"), ident("q"));
	let jobs = [Permission::Message, Permission::Jobs];
	let marked = PeerConfig {
		sandbox: true,
		..peer(&ip, &jobs)
	};
	let mut o = start(&io, cfg(&io, vec![marked, peer(&iq, &jobs)]));
	let p = start(&ip, cfg(&ip, vec![peer(&io, &jobs)]));
	let q = start(&iq, cfg(&iq, vec![peer(&io, &jobs)]));
	link(&p, &o);
	link(&q, &o);
	until("p and q can seal to o", || p.ready("o") && q.ready("o")).await;
	for (from, want) in [(&p, true), (&q, false)] {
		from.mesh
			.send(Dest::Node("o".into()), kind::CHAT, b"x".to_vec(), false)
			.await
			.unwrap();
		let d = loop {
			let d = delivery(&mut o).await;
			if d.kind == kind::CHAT {
				break d;
			}
		};
		assert_eq!((d.from, d.sandbox, d.group), (from.name(), want, None));
	}
}

/// h's peers a and b, each with h as a group peer in `team`, so h introduces each to the other as a member.
async fn members_of_h() -> (T, T, T, Arc<Identity>, Arc<Identity>) {
	let s = h_and_members(true);
	let (a, b) = (&s.0, &s.1);
	until("a and b to know each other through h", || {
		a.ready("b") && b.ready("a") && a.mesh.st().introduced.contains_key("b")
	})
	.await;
	s
}

/// The nodes of [`members_of_h`], linked to h; h vouches for b only when `vouch_b`.
fn h_and_members(vouch_b: bool) -> (T, T, T, Arc<Identity>, Arc<Identity>) {
	let (ih, ia, ib) = (ident("h"), ident("a"), ident("b"));
	let m = [Permission::Message, Permission::Introduce];
	let h = start(&ih, cfg(&ih, vec![peer(&ia, &m), peer(&ib, &m)]));
	let vouched = if vouch_b { vec![&ia, &ib] } else { vec![&ia] };
	h.local.send_replace(vouch(&vouched));
	let member = |me: &Arc<Identity>| {
		let mut c = cfg(
			me,
			vec![PeerConfig {
				group: Some("team".into()),
				..peer(&ih, &m)
			}],
		);
		c.groups = vec![GroupConfig {
			name: "team".into(),
			..Default::default()
		}];
		start(me, c)
	};
	let (a, b) = (member(&ia), member(&ib));
	link(&a, &h);
	link(&b, &h);
	(a, b, h, ia, ib)
}

/// Links between `x` and `peer` at `x`'s end, with who dialed each.
fn links_to(x: &T, peer: &str) -> Vec<String> {
	x.mesh
		.st()
		.links
		.values()
		.filter(|l| l.peer == peer)
		.map(|l| l.dialer.clone())
		.collect()
}

#[tokio::test]
async fn members_found_on_the_lan_link_directly_and_a_spoofed_record_changes_nothing() {
	let (a, b, _h, ia, ib) = members_of_h().await;
	assert_eq!(hops(&a, "b"), Some(2), "through h at first");
	let (at_a, at_b) = (tcp_for(&a.mesh).await, tcp_for(&b.mesh).await);
	let record = |addr: &str, fp: String| BTreeMap::from([("b".to_string(), LanRecord { addr: addr.into(), fp })]);

	// The right name with another key's fingerprint: not even dialed.
	a.mesh.set_lan_members(record(&at_b, fingerprint(&ident("b").public())));
	assert!(!a.mesh.st().dials.contains_key("b"));
	// b's own fingerprint (it is public) at an address where someone else answers as b: refused, a hint only. The
	// spoofer knows nobody, and still cannot pass for the right node answering "unknown".
	let fake_id = ident("b");
	let fake = start(&fake_id, cfg(&fake_id, vec![]));
	a.mesh
		.set_lan_members(record(&tcp_for(&fake.mesh).await, fingerprint(&ib.public())));
	until("a's LAN dial to the spoofer to fail", || {
		a.mesh.st().dials.get("b").is_some_and(|d| d.error.is_some())
	})
	.await;
	let (stopped, err) = {
		let st = a.mesh.st();
		(st.dials["b"].stopped, st.dials["b"].error.clone().unwrap_or_default())
	};
	assert!(
		err.contains("found on the local network") && err.contains("another key"),
		"{err}"
	);
	assert!(!stopped && links_to(&a, "b").is_empty() && hops(&a, "b") == Some(2));

	// The real records, both ways at once: one link, the same at both ends, one hop. The spoofer cost b's LAN entry
	// at a its 5 minutes, whatever address comes next, so b's record of a makes the link.
	a.mesh.set_lan_members(record(&at_b, fingerprint(&ib.public())));
	assert_eq!(a.mesh.lan_addr("b"), None);
	let to_a = BTreeMap::from([(
		"a".to_string(),
		LanRecord {
			addr: at_a,
			fp: fingerprint(&ia.public()),
		},
	)]);
	b.mesh.set_lan_members(to_a);
	until("a direct link between a and b", || {
		hops(&a, "b") == Some(1) && hops(&b, "a") == Some(1)
	})
	.await;
	tokio::time::sleep(Duration::from_millis(500)).await;
	let (at_a_end, at_b_end) = (links_to(&a, "b"), links_to(&b, "a"));
	assert_eq!(at_a_end, ["b"], "one link, dialed by b");
	assert_eq!(at_a_end, at_b_end, "both ends keep the same link");
	assert_eq!(a.mesh.st().link_to("b").unwrap().key, ib.public());
}

#[tokio::test]
async fn members_dialing_each_other_at_once_keep_one_link() {
	let (a, b, _h, ia, ib) = members_of_h().await;
	let rec = |addr: String, id: &Arc<Identity>| LanRecord {
		addr,
		fp: fingerprint(&id.public()),
	};
	let (at_a, at_b) = (tcp_for(&a.mesh).await, tcp_for(&b.mesh).await);
	a.mesh
		.set_lan_members(BTreeMap::from([("b".to_string(), rec(at_b, &ib))]));
	b.mesh
		.set_lan_members(BTreeMap::from([("a".to_string(), rec(at_a, &ia))]));
	// Both ends keep one link, the one the lower name dialed.
	until("one link between a and b, a's at both ends", || {
		links_to(&a, "b") == ["a"] && links_to(&b, "a") == ["a"]
	})
	.await;
	tokio::time::sleep(Duration::from_millis(500)).await;
	assert_eq!(
		(links_to(&a, "b"), links_to(&b, "a")),
		(vec!["a".to_string()], vec!["a".to_string()])
	);
	assert_eq!((hops(&a, "b"), hops(&b, "a")), (Some(1), Some(1)));
}

#[tokio::test]
async fn a_member_loses_its_lan_dialer_and_link_when_its_introducer_leaves_the_config() {
	let (a, b, _h, ia, ib) = members_of_h().await;
	let rec = LanRecord {
		addr: tcp_for(&b.mesh).await,
		fp: fingerprint(&ib.public()),
	};
	a.mesh.set_lan_members(BTreeMap::from([("b".to_string(), rec)]));
	until("a links to b on the LAN", || a.mesh.st().link_to("b").is_some()).await;
	// As `group kick` or `group leave` leaves the config: h gone, its introductions with it.
	let mut without_h = cfg(&ia, vec![]);
	without_h.groups = vec![GroupConfig {
		name: "team".into(),
		..Default::default()
	}];
	a.mesh.reload(Arc::new(without_h));
	let gone = |st: &State| !st.introduced.contains_key("b") && !st.dials.contains_key("b");
	assert!(gone(&a.mesh.st()), "at once");
	until("a's link to b to close", || a.mesh.st().link_to("b").is_none()).await;
}

#[tokio::test]
async fn a_record_seen_before_the_introduction_counts_once_it_comes() {
	let (a, b, h, ia, ib) = h_and_members(false);
	until("a and b to link to h", || a.ready("h") && b.ready("h")).await;
	let rec = LanRecord {
		addr: tcp_for(&b.mesh).await,
		fp: fingerprint(&ib.public()),
	};
	a.mesh.set_lan_members(BTreeMap::from([("b".to_string(), rec)]));
	assert!(!a.mesh.st().dials.contains_key("b"), "not a member yet");
	h.local.send_replace(vouch(&[&ia, &ib]));
	until("a to link to b directly", || hops(&a, "b") == Some(1)).await;
	assert_eq!(links_to(&a, "b"), ["a"]);
}

#[tokio::test]
async fn a_forgotten_member_loses_its_lan_dialer_and_link_at_once() {
	let (a, b, h, ia, ib) = members_of_h().await;
	let at_b = tcp_for(&b.mesh).await;
	let rec = LanRecord {
		addr: at_b,
		fp: fingerprint(&ib.public()),
	};
	a.mesh.set_lan_members(BTreeMap::from([("b".to_string(), rec)]));
	until("a links to b on the LAN", || a.mesh.st().link_to("b").is_some()).await;
	// h stops listing b; the grace period ends in a's housekeeping, not in the gossip that started it.
	a.mesh.st().intro_grace_ms = 300;
	h.local.send_replace(vouch(&[&ia]));
	until("a to forget b, its dialer and its link", || {
		let st = a.mesh.st();
		!st.introduced.contains_key("b") && !st.dials.contains_key("b") && st.link_to("b").is_none()
	})
	.await;
	// b still knows a and dials it at its LAN address: a refuses, and b keeps the address, which reached a.
	let rec = LanRecord {
		addr: tcp_for(&a.mesh).await,
		fp: fingerprint(&ia.public()),
	};
	b.mesh.set_lan_members(BTreeMap::from([("a".to_string(), rec)]));
	until("a to refuse b", || {
		b.mesh
			.st()
			.dials
			.get("a")
			.and_then(|d| d.error.clone())
			.is_some_and(|e| e.contains("does not know"))
	})
	.await;
	assert!(b.mesh.lan_addr("a").is_some(), "not skipped for 5 minutes");
	assert!(a.mesh.st().link_to("b").is_none() && !a.mesh.st().dials.contains_key("b"));
}

#[tokio::test]
async fn introduced_nodes_outside_groups_get_no_lan_dialer() {
	let (ih, ia, ib) = (ident("h"), ident("a"), ident("b"));
	let m = [Permission::Message, Permission::Introduce];
	let h = start(&ih, cfg(&ih, vec![peer(&ia, &m), peer(&ib, &m)]));
	h.local.send_replace(vouch(&[&ia, &ib]));
	let a = start(&ia, cfg(&ia, vec![peer(&ih, &m)]));
	link(&a, &h);
	until("a to know b through h", || a.mesh.st().introduced.contains_key("b")).await;
	let rec = LanRecord {
		addr: "127.0.0.1:9".into(),
		fp: fingerprint(&ib.public()),
	};
	a.mesh.set_lan_members(BTreeMap::from([("b".to_string(), rec)]));
	assert!(
		!a.mesh.st().dials.contains_key("b"),
		"the owner's own introduced nodes go through h"
	);
}

mod beat;
mod idle;
mod teams;

/// A failure counts against the address that failed: a peer that got another one is dialed there soon.
#[tokio::test]
async fn a_failed_lan_address_does_not_hide_the_next_one() {
	let (ia, ib) = (ident("a"), ident("b"));
	let a = start(&ia, cfg(&ia, vec![peer(&ib, &[Permission::Message])]));
	let at = |ip: &str| BTreeMap::from([("b".to_string(), format!("{ip}:9"))]);
	let failed = |ago: Duration| {
		let when = Instant::now().checked_sub(ago).unwrap();
		a.mesh
			.lan()
			.failed
			.insert("b".into(), ("127.0.0.1:9".to_string(), when));
	};
	a.mesh.set_lan_addrs(at("127.0.0.1"));
	failed(LAN_PAUSE * 2);
	assert_eq!(a.mesh.lan_addr("b"), None, "the one that failed");
	a.mesh.lan().addrs = at("127.0.0.2");
	assert_eq!(a.mesh.lan_addr("b").as_deref(), Some("127.0.0.2:9"));
	failed(Duration::ZERO);
	assert_eq!(a.mesh.lan_addr("b"), None, "a flood of records costs no flood of dials");
}

/// A link that may be dead has ten seconds to answer, not the usual silence; one that answers stays.
#[tokio::test]
async fn a_probed_link_that_stays_silent_closes() {
	let link = |answers: bool| async move {
		let (q, probe) = (Queue::new(Arc::default()), Arc::new(Notify::new()));
		let last_rx = Arc::new(AtomicU64::new(now_ms() - 1000));
		probe.notify_one();
		let ka = tokio::spawn(keepalive(q.clone(), last_rx.clone(), Arc::default(), probe));
		tokio::time::sleep(Duration::from_secs(1)).await;
		if answers {
			last_rx.store(now_ms(), Ordering::Relaxed);
		}
		tokio::time::sleep(PROBE).await;
		ka.abort();
		q.closed.borrow().clone()
	};
	let (dead, alive) = tokio::join!(link(false), link(true));
	assert_eq!((dead.as_deref(), alive), (Some("silent"), None));
}
