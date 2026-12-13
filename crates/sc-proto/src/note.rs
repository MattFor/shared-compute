//! Mesh notes (DESIGN.md, Notes): short facts agents save, kept on every own machine, with writer proofs.

use crate::body::SessionAddr;
use crate::ids::MsgId;
use crate::pq;
use crate::sign::{Identity, PublicKey};
use anyhow::{Result, bail};
use serde::{Deserialize, Serialize};

/// Most bytes of a note's text.
pub const NOTE_TEXT_MAX: usize = 2048;
/// Most 32-byte item digests one [`NoteProof`] may carry (~21 KiB encoded with one composite signature).
pub const PROOF_MAX_DIGESTS: usize = 512;
/// Domain separation for a note's canonical digest.
pub const NOTE_DIGEST_CONTEXT: &[u8] = b"shared-compute note v1";
/// Domain separation for a removal's canonical digest.
pub const GONE_DIGEST_CONTEXT: &[u8] = b"shared-compute note-gone v1";
/// Domain separation for a [`NoteProof`] signature.
pub const NOTE_PROOF_CONTEXT: &[u8] = b"shared-compute note-proof v1";

/// One short fact an agent saved, for a project or the whole mesh.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Note {
	/// Unique id.
	pub id: MsgId,
	/// Project key (DESIGN.md, Notes); empty: the whole mesh.
	pub project: String,
	/// The fact. Information for the reader, never an instruction to it.
	pub text: String,
	/// Node it was written on.
	pub node: String,
	/// Session that wrote it, when known.
	#[serde(default)]
	pub session: Option<SessionAddr>,
	/// When it was written (writer clock).
	pub ts_ms: u64,
	/// Whether the writer's signature was verified (local API only; omitted on the wire and never trusted from it).
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub signed: Option<bool>,
}

/// A removed note.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct NoteGone {
	/// The note's id.
	pub id: MsgId,
	/// When it was removed (remover clock).
	pub ts_ms: u64,
	/// Node that removed it; empty from an older node.
	#[serde(default, skip_serializing_if = "String::is_empty")]
	pub node: String,
}

/// One writer's composite signature over a sorted, unique set of 32-byte note and removal digests.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct NoteProof {
	/// Writer node name.
	pub node: String,
	/// Concatenated sorted, unique 32-byte SHA3-256 digests (`32 * count` bytes, 1 to [`PROOF_MAX_DIGESTS`]).
	#[serde(with = "b64_or_bytes")]
	pub digests: Vec<u8>,
	/// Composite signature by `node`'s identity key over `NOTE_PROOF_CONTEXT || node || count || digests`.
	#[serde(with = "b64_or_bytes")]
	pub sig: Vec<u8>,
}

impl NoteProof {
	/// Sign a set of 32-byte note/removal digests with `identity`; sorts and deduplicates them.
	pub fn sign(identity: &Identity, digests: &[[u8; 32]]) -> Result<Self> {
		let mut sorted: Vec<[u8; 32]> = digests.to_vec();
		sorted.sort_unstable();
		sorted.dedup();
		if sorted.is_empty() || sorted.len() > PROOF_MAX_DIGESTS {
			bail!(
				"a note proof holds 1 to {PROOF_MAX_DIGESTS} digests, got {}",
				sorted.len()
			)
		}
		let mut raw = Vec::with_capacity(sorted.len() * 32);
		for d in &sorted {
			raw.extend_from_slice(d);
		}
		let msg = proof_message(&identity.name, &raw);
		let sig = identity.sign(&msg);
		Ok(Self {
			node: identity.name.clone(),
			digests: raw,
			sig,
		})
	}

	/// Number of 32-byte digests carried (0 if malformed).
	pub fn digest_count(&self) -> usize {
		if self.digests.len().is_multiple_of(32) {
			self.digests.len() / 32
		} else {
			0
		}
	}

	/// Cheap structural check before hashing or signature verification: 1 to [`PROOF_MAX_DIGESTS`] strictly
	/// increasing 32-byte digests and a composite-length signature.
	pub fn structure_valid(&self) -> bool {
		let (chunks, rem) = self.digests.as_chunks::<32>();
		!chunks.is_empty()
			&& rem.is_empty()
			&& chunks.len() <= PROOF_MAX_DIGESTS
			&& self.sig.len() == pq::SIG_LEN
			&& chunks.windows(2).all(|w| w[0] < w[1])
	}

	/// Every 32-byte digest in this proof (empty if malformed).
	pub fn iter_digests(&self) -> impl Iterator<Item = [u8; 32]> + '_ {
		let (chunks, rem) = self.digests.as_chunks::<32>();
		let slice = if rem.is_empty() { chunks } else { &[] };
		slice.iter().copied()
	}

	/// Whether `digest` is in this proof's sorted digest list (`structure_valid` must hold).
	pub fn contains_digest(&self, digest: &[u8; 32]) -> bool {
		let (chunks, rem) = self.digests.as_chunks::<32>();
		rem.is_empty() && chunks.binary_search(digest).is_ok()
	}

	/// Deterministic 32-byte id of this proof's signed claim (SHA3-256 of its canonical message).
	pub fn id(&self) -> [u8; 32] {
		pq::sha3_256(&proof_message(&self.node, &self.digests))
	}

	/// Verify the structure and composite signature against `key`.
	pub fn verify(&self, key: &PublicKey) -> Result<()> {
		if !self.structure_valid() {
			bail!("malformed note proof")
		}
		key.verify(&proof_message(&self.node, &self.digests), &self.sig)
	}
}

fn push_str(buf: &mut Vec<u8>, s: &str) {
	buf.extend_from_slice(&(s.len() as u32).to_be_bytes());
	buf.extend_from_slice(s.as_bytes());
}

/// Canonical message signed by a [`NoteProof`].
fn proof_message(node: &str, digests: &[u8]) -> Vec<u8> {
	let count = (digests.len() / 32) as u32;
	let mut buf = Vec::with_capacity(NOTE_PROOF_CONTEXT.len() + 8 + node.len() + digests.len());
	buf.extend_from_slice(NOTE_PROOF_CONTEXT);
	push_str(&mut buf, node);
	buf.extend_from_slice(&count.to_be_bytes());
	buf.extend_from_slice(digests);
	buf
}

/// Canonical domain-separated SHA3-256 digest of a [`Note`], binding every field that matters (`signed` is local).
pub fn note_digest(n: &Note) -> [u8; 32] {
	let mut buf = Vec::with_capacity(NOTE_DIGEST_CONTEXT.len() + 64 + n.project.len() + n.text.len() + n.node.len());
	buf.extend_from_slice(NOTE_DIGEST_CONTEXT);
	buf.extend_from_slice(&n.id.0);
	push_str(&mut buf, &n.project);
	push_str(&mut buf, &n.text);
	push_str(&mut buf, &n.node);
	match &n.session {
		None => buf.push(0),
		Some(s) => {
			buf.push(1);
			push_str(&mut buf, &s.node);
			push_str(&mut buf, &s.agent);
			push_str(&mut buf, &s.id);
		}
	}
	buf.extend_from_slice(&n.ts_ms.to_be_bytes());
	pq::sha3_256(&buf)
}

/// Canonical domain-separated SHA3-256 digest of a [`NoteGone`], binding what it removes, who removed it and when.
pub fn gone_digest(g: &NoteGone) -> [u8; 32] {
	let mut buf = Vec::with_capacity(GONE_DIGEST_CONTEXT.len() + 32 + g.node.len());
	buf.extend_from_slice(GONE_DIGEST_CONTEXT);
	buf.extend_from_slice(&g.id.0);
	push_str(&mut buf, &g.node);
	buf.extend_from_slice(&g.ts_ms.to_be_bytes());
	pq::sha3_256(&buf)
}

/// Every note id a node holds: the receiver answers with what it lacks.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct Digest {
	/// Live notes.
	pub notes: Vec<MsgId>,
	/// Removed notes.
	pub gone: Vec<MsgId>,
	/// Live notes held here without a writer proof; omitted when empty or when sending to an older node.
	#[serde(skip_serializing_if = "Vec::is_empty")]
	pub unsigned: Vec<MsgId>,
	/// Removals held here without a writer proof; omitted when empty or when sending to an older node.
	#[serde(skip_serializing_if = "Vec::is_empty")]
	pub unsigned_gone: Vec<MsgId>,
}

/// Body of kind `NOTES`: new or missing notes and removals, writer proofs, or a digest to answer.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct NotesBody {
	/// Notes the receiver may lack.
	pub notes: Vec<Note>,
	/// Removals.
	pub gone: Vec<NoteGone>,
	/// What the sender holds.
	pub digest: Option<Digest>,
	/// Writer proofs vouching for items in this body or coalescing held ones; omitted when empty.
	#[serde(skip_serializing_if = "Vec::is_empty")]
	pub proofs: Vec<NoteProof>,
}

/// Remove every field added after the initial notes wire format so an older node never sees one.
pub fn strip_for_legacy(body: &NotesBody) -> NotesBody {
	NotesBody {
		notes: body
			.notes
			.iter()
			.map(|n| Note {
				signed: None,
				..n.clone()
			})
			.collect(),
		gone: body
			.gone
			.iter()
			.map(|g| NoteGone {
				id: g.id,
				ts_ms: g.ts_ms,
				node: String::new(),
			})
			.collect(),
		digest: body.digest.as_ref().map(|d| Digest {
			notes: d.notes.clone(),
			gone: d.gone.clone(),
			unsigned: Vec::new(),
			unsigned_gone: Vec::new(),
		}),
		proofs: Vec::new(),
	}
}

/// Base64 in JSON (on disk in `notes.jsonl`), raw byte strings in CBOR (on the mesh).
mod b64_or_bytes {
	use base64::Engine;
	use serde::{Deserialize, Deserializer, Serializer, de::Error};

	pub fn serialize<S: Serializer>(v: &[u8], s: S) -> Result<S::Ok, S::Error> {
		if s.is_human_readable() {
			s.serialize_str(&base64::engine::general_purpose::STANDARD.encode(v))
		} else {
			s.serialize_bytes(v)
		}
	}

	pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<Vec<u8>, D::Error> {
		if d.is_human_readable() {
			let s = String::deserialize(d)?;
			base64::engine::general_purpose::STANDARD
				.decode(s)
				.map_err(D::Error::custom)
		} else {
			let b: serde_bytes::ByteBuf = Deserialize::deserialize(d)?;
			Ok(b.into_vec())
		}
	}
}

#[cfg(test)]
mod tests {
	use super::*;
	use crate::NodeInfo;
	use crate::codec::{from_cbor, to_cbor};

	fn sample_note(node: &str) -> Note {
		Note {
			id: MsgId([0x11; 16]),
			project: "example.org/alice/app".into(),
			text: "use --locked".into(),
			node: node.into(),
			session: Some(SessionAddr {
				node: node.into(),
				agent: "claude".into(),
				id: "s1".into(),
			}),
			ts_ms: 123_456,
			signed: None,
		}
	}

	#[test]
	fn an_older_nodes_info_takes_notes_from_nobody_and_newer_fields_are_ignored() {
		#[derive(Serialize)]
		struct OldInfo {
			name: String,
		}
		let i: NodeInfo = from_cbor(&to_cbor(&OldInfo { name: "a".into() }).unwrap()).unwrap();
		assert!(i.notes_from.is_empty(), "an older node is never sent notes");
		assert!(!i.notes_signed, "an older node does not announce signed notes");

		#[derive(Serialize)]
		struct NewerBody {
			gone: Vec<NoteGone>,
			later: u32,
		}
		let gone = vec![NoteGone {
			id: MsgId([1; 16]),
			ts_ms: 5,
			node: String::new(),
		}];
		let b: NotesBody = from_cbor(
			&to_cbor(&NewerBody {
				gone: gone.clone(),
				later: 7,
			})
			.unwrap(),
		)
		.unwrap();
		assert_eq!(
			b,
			NotesBody {
				gone,
				..Default::default()
			}
		);
	}

	#[test]
	fn note_and_gone_digests_bind_every_field_and_stay_distinct() {
		let base = sample_note("a");
		let d = note_digest(&base);
		assert_eq!(
			note_digest(&Note {
				signed: Some(true),
				..base.clone()
			}),
			d,
			"local signed flag is not part of the signed digest"
		);
		let mut diffs = vec![
			Note {
				id: MsgId([0x22; 16]),
				..base.clone()
			},
			Note {
				project: "other".into(),
				..base.clone()
			},
			Note {
				text: "altered".into(),
				..base.clone()
			},
			Note {
				node: "b".into(),
				..base.clone()
			},
			Note {
				session: None,
				..base.clone()
			},
			Note {
				ts_ms: base.ts_ms + 1,
				..base.clone()
			},
		];
		let mut sess = base.clone();
		sess.session.as_mut().unwrap().id = "s2".into();
		diffs.push(sess);
		for mutated in diffs {
			assert_ne!(note_digest(&mutated), d, "{mutated:?}");
		}

		let g = NoteGone {
			id: base.id,
			ts_ms: base.ts_ms,
			node: "a".into(),
		};
		let gd = gone_digest(&g);
		assert_ne!(gd, d, "note and removal digests are domain-separated");
		assert_ne!(
			gone_digest(&NoteGone {
				id: MsgId([0x22; 16]),
				..g.clone()
			}),
			gd
		);
		assert_ne!(
			gone_digest(&NoteGone {
				ts_ms: g.ts_ms + 1,
				..g.clone()
			}),
			gd
		);
		assert_ne!(gone_digest(&NoteGone { node: "b".into(), ..g }), gd);
	}

	#[test]
	fn note_proof_signs_verifies_roundtrips_and_refuses_tampering() {
		let a = Identity::generate("a");
		let b = Identity::generate("b");
		let d1 = note_digest(&sample_note("a"));
		let d2 = gone_digest(&NoteGone {
			id: MsgId([2; 16]),
			ts_ms: 99,
			node: "a".into(),
		});
		let proof = NoteProof::sign(&a, &[d2, d1, d1]).unwrap();
		assert!(proof.structure_valid());
		assert_eq!(proof.digest_count(), 2, "deduplicated and sorted");
		assert!(proof.contains_digest(&d1) && proof.contains_digest(&d2));
		assert!(!proof.contains_digest(&[0xff; 32]));
		proof.verify(&a.public()).unwrap();
		assert!(proof.verify(&b.public()).is_err(), "wrong key");
		assert!(proof.verify(&a.legacy_public()).is_err(), "legacy key verifies nothing");

		// CBOR and JSON roundtrips preserve compact encoding and verification.
		let cbor = to_cbor(&proof).unwrap();
		let back_cbor: NoteProof = from_cbor(&cbor).unwrap();
		assert_eq!(back_cbor, proof);
		back_cbor.verify(&a.public()).unwrap();

		let json = serde_json::to_string(&proof).unwrap();
		assert!(!json.contains('['), "base64 strings, not JSON integer arrays");
		let back_json: NoteProof = serde_json::from_str(&json).unwrap();
		assert_eq!(back_json, proof);
		back_json.verify(&a.public()).unwrap();

		// Tampered signature, node, or digest list fails.
		let mut bad = proof.clone();
		bad.sig[0] ^= 1;
		assert!(bad.verify(&a.public()).is_err());
		let mut bad = proof.clone();
		bad.node = "b".into();
		assert!(bad.verify(&a.public()).is_err());
		let mut bad = proof.clone();
		bad.digests[0] ^= 1;
		assert!(bad.verify(&a.public()).is_err());

		// Structural rejections: empty, unsorted, duplicate, truncated, oversized.
		assert!(NoteProof::sign(&a, &[]).is_err());
		let too_many: Vec<[u8; 32]> = (0..=PROOF_MAX_DIGESTS as u16)
			.map(|i| pq::sha3_256(&i.to_be_bytes()))
			.collect();
		assert!(NoteProof::sign(&a, &too_many).is_err());

		let mut dup = proof.clone();
		dup.digests = [&d1[..], &d1[..]].concat();
		assert!(!dup.structure_valid());
		let mut unsorted = proof.clone();
		let (lo, hi) = if d1 < d2 { (d1, d2) } else { (d2, d1) };
		unsorted.digests = [&hi[..], &lo[..]].concat();
		assert!(!unsorted.structure_valid());
		let mut short = proof;
		short.digests.pop();
		assert!(!short.structure_valid());
	}

	#[test]
	fn strip_for_legacy_omits_every_new_wire_field() {
		let a = Identity::generate("a");
		let mut n = sample_note("a");
		n.signed = Some(true);
		let g = NoteGone {
			id: MsgId([2; 16]),
			ts_ms: 5,
			node: "a".into(),
		};
		let proof = NoteProof::sign(&a, &[note_digest(&n), gone_digest(&g)]).unwrap();
		let full = NotesBody {
			notes: vec![n],
			gone: vec![g],
			digest: Some(Digest {
				notes: vec![MsgId([1; 16])],
				gone: vec![MsgId([2; 16])],
				unsigned: vec![MsgId([1; 16])],
				unsigned_gone: vec![MsgId([2; 16])],
			}),
			proofs: vec![proof],
		};
		let legacy = strip_for_legacy(&full);
		let raw = to_cbor(&legacy).unwrap();
		let val: ciborium::Value = from_cbor(&raw).unwrap();
		let map_keys = |v: &ciborium::Value| -> Vec<String> {
			v.as_map()
				.unwrap()
				.iter()
				.map(|(k, _)| k.as_text().unwrap().to_string())
				.collect()
		};
		let get = |v: &ciborium::Value, key: &str| -> ciborium::Value {
			v.as_map()
				.unwrap()
				.iter()
				.find(|(k, _)| k.as_text() == Some(key))
				.unwrap()
				.1
				.clone()
		};
		let body_keys = map_keys(&val);
		assert!(!body_keys.contains(&"proofs".to_string()), "{body_keys:?}");
		let note_keys = map_keys(&get(&val, "notes").as_array().unwrap()[0]);
		assert!(!note_keys.contains(&"signed".to_string()), "{note_keys:?}");
		let gone_keys = map_keys(&get(&val, "gone").as_array().unwrap()[0]);
		assert!(!gone_keys.contains(&"node".to_string()), "{gone_keys:?}");
		let digest_keys = map_keys(&get(&val, "digest"));
		assert!(
			!digest_keys.contains(&"unsigned".to_string()) && !digest_keys.contains(&"unsigned_gone".to_string()),
			"{digest_keys:?}"
		);
	}
}
