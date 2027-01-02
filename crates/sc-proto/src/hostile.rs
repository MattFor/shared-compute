use crate::api::{Activity, ApiRequest, ApiResponse, Pane};
use crate::body::{
	CapState, Capability, Chat, ChatReceipt, ChatTarget, E2eAck, Heartbeat, NodeInfo, Notice, PeerRef, PresenceTouch,
	ReceiptState, SessionAddr, SessionInfo,
};
use crate::codec::{from_cbor, read_frame, to_cbor};
use crate::crypto::{Sealed, open_sealed, seal};
use crate::job::{FileEntry, JobFrame, JobMsg, JobSpec};
use crate::note::{Digest, Note, NoteGone, NoteProof, NotesBody};
use crate::stash::{StashFrame, StashMsg};
use crate::tunnel::{TunnelFrame, TunnelMsg};
use crate::wire::{Dest, Envelope, Frame, Signed, kind};
use crate::{Identity, MsgId, PublicKey, pq};
use serde::Serialize;
use serde_json::{Value, json};
use std::panic::{AssertUnwindSafe, catch_unwind};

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

	fn bytes(&mut self, n: usize) -> Vec<u8> {
		(0..n).map(|_| self.next() as u8).collect()
	}

	fn mutate(&mut self, valid: &[u8]) -> Vec<Vec<u8>> {
		let len = (self.next() as usize) % 512;
		let mut out = vec![self.bytes(len)];
		for _ in 0..8 {
			let mut b = valid.to_vec();
			if b.is_empty() {
				out.push(b);
				continue;
			}
			match self.next() % 3 {
				0 => {
					let at = self.next() as usize % b.len();
					b[at] ^= 1 << (self.next() % 8);
				}
				1 => b.truncate(self.next() as usize % b.len()),
				_ => b.extend_from_within(..),
			}
			out.push(b);
		}
		out.push(vec![0x9b, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff]);
		out.push([vec![0x81; 128], vec![0x00]].concat());
		out
	}
}

fn no_panic<T>(f: impl FnOnce() -> T) -> T {
	catch_unwind(AssertUnwindSafe(f)).unwrap_or_else(|_| panic!("decoder panicked"))
}

fn roundtrip<T: Serialize>(v: &T) -> Vec<u8> {
	to_cbor(v).unwrap()
}

#[test]
fn cbor_and_every_wire_body_handle_hostile_bytes() {
	let mut rng = Rng(0x4d59_5df4_d0f3_3173);
	let id = MsgId([0x42; 16]);
	let entries = vec![FileEntry {
		path: "src/main.rs".into(),
		hash: vec![0; 32],
		size: 10,
		mode: 0o644,
		link: None,
	}];
	let samples: Vec<Vec<u8>> = vec![
		roundtrip(&Frame::Ping(7)),
		roundtrip(&Frame::Envelope(Envelope {
			signed: vec![1, 2, 3],
			sig: vec![4; 32],
			ttl: 8,
		})),
		roundtrip(&Signed {
			id,
			from: "node".into(),
			key: [7; 32],
			to: Dest::Node("peer".into()),
			ts_ms: 10,
			kind: kind::CHAT,
			body: vec![1, 2, 3],
		}),
		roundtrip(&NodeInfo {
			name: "node".into(),
			peers: vec![PeerRef {
				name: "peer".into(),
				key: vec![3; 32],
			}],
			caps: vec![Capability {
				id: "tool/rust".into(),
				state: CapState::Ready,
				..Default::default()
			}],
			..Default::default()
		}),
		roundtrip(&Chat {
			target: ChatTarget::default(),
			from_session: Some(SessionAddr {
				node: "node".into(),
				agent: "codex".into(),
				id: "session".into(),
			}),
			text: "hostile text".into(),
			reply_to: Some(id),
			ts_ms: 1,
			attachments: vec![],
			passed_on: None,
		}),
		roundtrip(&ChatReceipt {
			msg_id: id,
			session: SessionAddr {
				node: "node".into(),
				agent: "codex".into(),
				id: "session".into(),
			},
			state: ReceiptState::Delivered,
		}),
		roundtrip(&JobFrame {
			job: crate::JobId(id.0),
			seq: 0,
			msg: JobMsg::Submit(JobSpec {
				argv: vec!["true".into()],
				manifest: entries.clone(),
				..Default::default()
			}),
		}),
		roundtrip(&E2eAck { id }),
		roundtrip(&Heartbeat::default()),
		roundtrip(&StashFrame {
			item: id,
			seq: 0,
			msg: StashMsg::Offer {
				name: "files".into(),
				files: entries.clone(),
				total: 10,
				drop: false,
				parts: 0,
			},
		}),
		roundtrip(&TunnelFrame {
			conn: id,
			seq: 0,
			msg: TunnelMsg::Open {
				target: "localhost:1".into(),
			},
		}),
		roundtrip(&Notice::default()),
		roundtrip(&PresenceTouch {
			node: "node".into(),
			ts_ms: 10,
		}),
		roundtrip(&NotesBody {
			notes: vec![Note {
				id,
				project: "project".into(),
				text: "fact".into(),
				node: "node".into(),
				session: None,
				ts_ms: 1,
				signed: None,
			}],
			gone: vec![NoteGone {
				id,
				ts_ms: 2,
				node: "node".into(),
			}],
			digest: Some(Digest {
				notes: vec![id],
				gone: vec![id],
				..Default::default()
			}),
			proofs: vec![NoteProof {
				node: "node".into(),
				digests: vec![0xaa; 32],
				sig: vec![0xbb; pq::SIG_LEN],
			}],
		}),
		roundtrip(&ApiRequest::Register {
			session: SessionInfo {
				agent: "codex".into(),
				id: "session".into(),
				..Default::default()
			},
			activity: Some(Activity::Working),
			pane: Some(Pane {
				socket: "/tmp/tmux".into(),
				pane: "%1".into(),
			}),
			hint: Some("agent".into()),
			person: true,
			notes: true,
			reason: Some("no codex process above the hook".into()),
			model: Some("opus[1m]".into()),
			background: 0,
			worked: false,
		}),
	];

	for sample in samples {
		for bytes in rng.mutate(&sample) {
			let _ = no_panic(|| from_cbor::<Frame>(&bytes));
			let _ = no_panic(|| from_cbor::<Signed>(&bytes));
			let _ = no_panic(|| from_cbor::<NodeInfo>(&bytes));
			let _ = no_panic(|| from_cbor::<Chat>(&bytes));
			let _ = no_panic(|| from_cbor::<ChatReceipt>(&bytes));
			let _ = no_panic(|| from_cbor::<JobFrame>(&bytes));
			let _ = no_panic(|| from_cbor::<E2eAck>(&bytes));
			let _ = no_panic(|| from_cbor::<Heartbeat>(&bytes));
			let _ = no_panic(|| from_cbor::<StashFrame>(&bytes));
			let _ = no_panic(|| from_cbor::<TunnelFrame>(&bytes));
			let _ = no_panic(|| from_cbor::<Notice>(&bytes));
			let _ = no_panic(|| from_cbor::<PresenceTouch>(&bytes));
			let _ = no_panic(|| from_cbor::<NotesBody>(&bytes));
		}
	}
}

#[test]
fn signatures_and_sealed_opening_reject_mutations_and_wrong_keys() {
	let mut rng = Rng(0x9e37_79b9_7f4a_7c15);
	let owner = Identity::generate("node");
	let secret = pq::random().unwrap();
	let prekey = crate::PreKey::new(&owner, &secret, crate::now_ms());
	let id = MsgId([9; 16]);
	let bytes = seal(
		&prekey,
		id,
		"origin",
		"node",
		kind::CHAT,
		b"body",
		crate::compress::Codec::None,
	)
	.unwrap();
	let sealed: Sealed = from_cbor(&bytes).unwrap();
	assert_eq!(
		open_sealed(&secret, id, "origin", "node", &sealed).unwrap(),
		(kind::CHAT, b"body".to_vec())
	);
	let wrong = pq::random().unwrap();
	assert!(open_sealed(&wrong, id, "origin", "node", &sealed).is_err());
	for bytes in rng.mutate(&bytes) {
		if let Ok(mut candidate) = from_cbor::<Sealed>(&bytes) {
			if let Ok((kind, body)) = open_sealed(&secret, id, "origin", "node", &candidate) {
				assert_eq!((kind, body), (kind::CHAT, b"body".to_vec()));
			}
			candidate.ct.push(0);
			if let Ok((kind, body)) = open_sealed(&secret, id, "origin", "node", &candidate) {
				assert_eq!((kind, body), (kind::CHAT, b"body".to_vec()));
			}
		}
	}

	let env = owner
		.seal(Dest::Node("peer".into()), kind::CHAT, b"body".to_vec())
		.unwrap();
	let signed = crate::sign::decode(&env).unwrap();
	assert_eq!(signed.key, owner.public().fingerprint());
	for bytes in rng.mutate(&env.signed) {
		let candidate = Envelope {
			signed: bytes,
			sig: env.sig.clone(),
			ttl: env.ttl,
		};
		let decoded = no_panic(|| crate::sign::decode(&candidate));
		if let Ok(s) = decoded {
			if let Ok(opened) = crate::sign::open(&candidate, &owner.public()) {
				assert_eq!(opened.key, owner.public().fingerprint());
			}
			let _ = s;
		}
	}
	let mut bad_sig = env.clone();
	bad_sig.sig.fill(0);
	assert!(crate::sign::open(&bad_sig, &owner.public()).is_err());
	let public = owner.public();
	for bytes in rng.mutate(&public.to_string().into_bytes()) {
		if let Ok(text) = String::from_utf8(bytes) {
			let _ = no_panic(|| text.parse::<PublicKey>());
		}
	}
}

#[tokio::test]
async fn frame_reader_refuses_oversize_prefix_without_payload_allocation() {
	let oversized = ((crate::MAX_FRAME + 1) as u32).to_be_bytes().to_vec();
	let task = tokio::spawn(async move { read_frame(&mut oversized.as_slice()).await });
	let result = task.await.expect("frame reader did not panic");
	assert!(result.is_err());

	for bytes in [vec![], vec![0], vec![0, 0], vec![0, 0, 0], vec![0, 0, 0, 1]] {
		let task = tokio::spawn(async move { read_frame(&mut bytes.as_slice()).await });
		let _ = task.await.expect("frame reader did not panic");
	}
}

#[test]
fn local_api_json_decoders_handle_random_and_mutated_requests_and_answers() {
	let mut rng = Rng(0xd1b5_4a32_d192_ed03);
	let samples = [
		json!({"op":"status"}),
		json!({"op":"run","request":{"argv":["true"],"manifest":[]}}),
		json!({"op":"register","session":{"agent":"codex","id":"s"},"activity":"working"}),
		json!({"type":"ok"}),
		json!({"type":"error","message":"bad"}),
		json!({"type":"job","event":{"failed":{"reason":"bad"}}}),
	];
	for value in samples {
		let valid = serde_json::to_vec(&value).unwrap();
		for bytes in rng.mutate(&valid) {
			if let Ok(text) = std::str::from_utf8(&bytes) {
				let _ = no_panic(|| serde_json::from_str::<ApiRequest>(text));
				let _ = no_panic(|| serde_json::from_str::<ApiResponse>(text));
				let _ = no_panic(|| serde_json::from_str::<Value>(text));
			}
		}
	}
	for _ in 0..64 {
		let len = (rng.next() as usize) % 256;
		let bytes = rng.bytes(len);
		if let Ok(text) = std::str::from_utf8(&bytes) {
			let _ = no_panic(|| serde_json::from_str::<ApiRequest>(text));
			let _ = no_panic(|| serde_json::from_str::<ApiResponse>(text));
		}
	}
}
