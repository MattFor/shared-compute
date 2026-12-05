//! End-to-end sealing to rotating prekeys with the composite ML-KEM-1024 + X448 KEM (`crate::pq`), SHAKE256 and
//! ChaCha20-Poly1305, and the constants of the link handshake (DESIGN.md, Encryption).

use crate::body::PreKey;
use crate::codec::{from_cbor, to_cbor};
use crate::compress::{Codec, compress, decompress};
use crate::ids::MsgId;
use crate::pq;
use crate::sign::{Identity, PublicKey};
use crate::wire::{MAX_SKEW_MS, kind};
use anyhow::{Result, anyhow, bail};
use chacha20poly1305::aead::{Aead, KeyInit, Payload};
use chacha20poly1305::{ChaCha20Poly1305, Key, Nonce};
use serde::{Deserialize, Serialize};

/// Noise protocol of every link; `psk3` is the ML-KEM-1024 shared secret of the handshake.
pub const NOISE_PARAMS: &str = "Noise_XXpsk3_25519_ChaChaPoly_SHA512";
/// Noise prologue: both ends must agree on it.
pub const NOISE_PROLOGUE: &[u8] = b"shared-compute noise v2";
/// Domain separation for the signature binding a Noise static key to an identity.
pub const NOISE_BIND_CONTEXT: &[u8] = b"shared-compute noise bind v2";
/// Domain separation for prekey signatures.
pub const PREKEY_CONTEXT: &[u8] = b"shared-compute prekey v2";
/// Domain separation for sealed bodies: their AEAD key and associated data.
pub const SEAL_CONTEXT: &[u8] = b"shared-compute seal v2";
/// A node makes a new prekey this often.
pub const PREKEY_ROTATE_MS: u64 = 24 * 3600 * 1000;
/// Prekeys older than this are refused by senders and deleted by their owner.
pub const PREKEY_MAX_AGE_MS: u64 = 8 * 24 * 3600 * 1000;

/// The body of a [`kind::SEALED`] envelope.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Sealed {
	/// Id of the destination's prekey it is sealed to.
	pub prekey: u64,
	/// Composite KEM ciphertext.
	#[serde(with = "serde_bytes")]
	pub enc: Vec<u8>,
	/// ChaCha20-Poly1305 ciphertext of the CBOR `{kind, codec, body}`.
	#[serde(with = "serde_bytes")]
	pub ct: Vec<u8>,
}

#[derive(Serialize, Deserialize)]
struct Inner {
	kind: u16,
	#[serde(default)]
	codec: Codec,
	#[serde(with = "serde_bytes")]
	body: Vec<u8>,
}

/// What a node signs to bind its Noise static key to its identity for one handshake: the key, the handshake hash
/// and the ML-KEM ciphertext, which the responder sends before the hash covers it.
pub fn noise_bind_message(noise_static: &[u8], handshake_hash: &[u8], kem: &[u8]) -> Vec<u8> {
	[NOISE_BIND_CONTEXT, noise_static, handshake_hash, kem].concat()
}

/// A prekey's id: the first 8 bytes of SHA3-256 of its public key.
pub fn prekey_id(key: &[u8]) -> u64 {
	let d = pq::sha3_256(key);
	let mut b = [0u8; 8];
	b.copy_from_slice(&d[..8]);
	u64::from_be_bytes(b)
}

fn prekey_message(owner: &PublicKey, id: u64, key: &[u8], created_ms: u64) -> Vec<u8> {
	[
		PREKEY_CONTEXT,
		owner.as_bytes(),
		&id.to_be_bytes(),
		key,
		&created_ms.to_be_bytes(),
	]
	.concat()
}

impl PreKey {
	/// The public half of `secret`, signed by `identity`.
	pub fn new(identity: &Identity, secret: &[u8; pq::KEM_SK_LEN], created_ms: u64) -> Self {
		let key = pq::kem_public(secret);
		let id = prekey_id(&key);
		let sig = identity.sign(&prekey_message(&identity.public(), id, &key, created_ms));
		Self {
			id,
			key,
			created_ms,
			sig,
		}
	}

	/// Signed by `owner`, not older than 8 days and not from the future.
	pub fn valid(&self, owner: &PublicKey, now: u64) -> bool {
		self.id == prekey_id(&self.key)
			&& self.created_ms.saturating_add(PREKEY_MAX_AGE_MS) >= now
			&& self.created_ms <= now.saturating_add(MAX_SKEW_MS)
			&& owner
				.verify(&prekey_message(owner, self.id, &self.key, self.created_ms), &self.sig)
				.is_ok()
	}
}

/// The associated data: binds the envelope id, origin, destination and prekey.
fn seal_info(id: &MsgId, from: &str, to: &str, prekey: u64) -> Vec<u8> {
	let mut v = Vec::with_capacity(SEAL_CONTEXT.len() + 32 + from.len() + to.len());
	v.extend_from_slice(SEAL_CONTEXT);
	v.extend_from_slice(&id.0);
	for s in [from, to] {
		v.extend_from_slice(&(s.len() as u32).to_be_bytes());
		v.extend_from_slice(s.as_bytes());
	}
	v.extend_from_slice(&prekey.to_be_bytes());
	v
}

fn aead(ss: &[u8; 32]) -> ChaCha20Poly1305 {
	ChaCha20Poly1305::new(Key::from_slice(&pq::shake256::<32>(&[SEAL_CONTEXT, ss])))
}

/// Every shared secret seals one body only, so its key never meets the same nonce twice.
const NONCE: [u8; 12] = [0; 12];

/// Compress `body` with `codec` (see `compress::choose`), then seal it and `kind` to `prekey` for the envelope `id`
/// from `from` to `to`; returns the CBOR [`Sealed`] body.
pub fn seal(prekey: &PreKey, id: MsgId, from: &str, to: &str, kind: u16, body: &[u8], codec: Codec) -> Result<Vec<u8>> {
	let (enc, ss) = pq::kem_encaps(&prekey.key)?;
	let (codec, body) = compress(codec, body);
	let plain = to_cbor(&Inner { kind, codec, body })?;
	let info = seal_info(&id, from, to, prekey.id);
	let ct = aead(&ss)
		.encrypt(
			Nonce::from_slice(&NONCE),
			Payload {
				msg: &plain,
				aad: &info,
			},
		)
		.map_err(|_| anyhow!("sealing failed"))?;
	to_cbor(&Sealed {
		prekey: prekey.id,
		enc,
		ct,
	})
}

/// Open a [`Sealed`] body with the private half of the prekey it names; returns the inner kind and body.
pub fn open_sealed(
	secret: &[u8; pq::KEM_SK_LEN],
	id: MsgId,
	from: &str,
	to: &str,
	sealed: &Sealed,
) -> Result<(u16, Vec<u8>)> {
	let ss = pq::kem_decaps(secret, &sealed.enc)?;
	let info = seal_info(&id, from, to, sealed.prekey);
	let plain = aead(&ss)
		.decrypt(
			Nonce::from_slice(&NONCE),
			Payload {
				msg: &sealed.ct,
				aad: &info,
			},
		)
		.map_err(|_| anyhow!("cannot open a sealed body"))?;
	let inner: Inner = from_cbor(&plain)?;
	if inner.kind == kind::SEALED {
		bail!("a sealed body inside a sealed body")
	}
	Ok((inner.kind, decompress(inner.codec, &inner.body)?))
}

#[cfg(test)]
mod tests {
	use super::*;
	use crate::now_ms;

	fn secret() -> [u8; pq::KEM_SK_LEN] {
		pq::random().unwrap()
	}

	#[test]
	fn seal_open_binds_id_from_to_and_prekey() {
		let owner = Identity::generate("c");
		let sk = secret();
		let pk = PreKey::new(&owner, &sk, now_ms());
		let id = MsgId::random();
		let body = seal(&pk, id, "a", "c", kind::CHAT, b"secret text", Codec::None).unwrap();
		assert!(!body.windows(6).any(|w| w == b"secret"), "ciphertext only");
		let s: Sealed = from_cbor(&body).unwrap();
		assert_eq!(s.enc.len(), pq::KEM_CT_LEN);
		assert_eq!(
			open_sealed(&sk, id, "a", "c", &s).unwrap(),
			(kind::CHAT, b"secret text".to_vec())
		);
		assert!(
			open_sealed(&sk, MsgId::random(), "a", "c", &s).is_err(),
			"another envelope id"
		);
		assert!(open_sealed(&sk, id, "b", "c", &s).is_err(), "another origin");
		assert!(open_sealed(&sk, id, "a", "d", &s).is_err(), "another destination");
		assert!(open_sealed(&secret(), id, "a", "c", &s).is_err(), "another prekey");
		let mut bad = s.clone();
		bad.ct[0] ^= 1;
		assert!(open_sealed(&sk, id, "a", "c", &bad).is_err(), "tampered");
		for at in [0, pq::KEM_CT_LEN - 1] {
			let mut bad = s.clone();
			bad.enc[at] ^= 1;
			assert!(
				open_sealed(&sk, id, "a", "c", &bad).is_err(),
				"KEM ciphertext tampered at {at}"
			);
		}
		let mut other = s;
		other.prekey ^= 1;
		assert!(open_sealed(&sk, id, "a", "c", &other).is_err(), "prekey id is bound");
		let long = b"compressible ".repeat(1000);
		let z: Sealed = from_cbor(&seal(&pk, id, "a", "c", kind::JOB, &long, Codec::Brotli(5)).unwrap()).unwrap();
		assert!(z.ct.len() < long.len() / 4, "compressed inside the seal");
		assert_eq!(open_sealed(&sk, id, "a", "c", &z).unwrap(), (kind::JOB, long));
	}

	#[test]
	fn prekeys_are_signed_and_expire() {
		let owner = Identity::generate("c");
		let now = now_ms();
		let pk = PreKey::new(&owner, &secret(), now);
		assert_eq!(pk.key.len(), pq::KEM_PK_LEN);
		assert!(pk.valid(&owner.public(), now));
		assert!(pk.valid(&owner.public(), now + PREKEY_MAX_AGE_MS));
		assert!(
			!pk.valid(&owner.public(), now + PREKEY_MAX_AGE_MS + 1),
			"older than 8 days"
		);
		assert!(!pk.valid(&owner.public(), now - MAX_SKEW_MS - 1), "from the future");
		assert!(!pk.valid(&Identity::generate("x").public(), now), "another owner");
		assert!(!pk.valid(&owner.legacy_public(), now), "the owner's protocol 2 key");
		let mut forged = pk.clone();
		forged.created_ms += 1;
		assert!(!forged.valid(&owner.public(), now), "fields are signed");
		let mut forged = pk;
		forged.key[0] ^= 1;
		forged.id = prekey_id(&forged.key);
		assert!(!forged.valid(&owner.public(), now), "the key is signed");
	}
}
