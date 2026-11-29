//! End-to-end sealing with HPKE (RFC 9180: base mode, DHKEM X25519-HKDF-SHA256, HKDF-SHA256, ChaCha20-Poly1305) to
//! rotating prekeys, and the constants that bind a link's Noise key to a node's identity (DESIGN.md, Encryption).

use crate::body::PreKey;
use crate::codec::{from_cbor, to_cbor};
use crate::compress::{Codec, compress, decompress};
use crate::ids::MsgId;
use crate::sign::{Identity, PublicKey};
use crate::wire::{MAX_SKEW_MS, kind};
use anyhow::{Result, anyhow, bail};
use hpke::{Deserializable, Kem as _, OpModeR, OpModeS, Serializable};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

type Kem = hpke::kem::X25519HkdfSha256;
type Kdf = hpke::kdf::HkdfSha256;
type Aead = hpke::aead::ChaCha20Poly1305;

/// Noise protocol of every link.
pub const NOISE_PARAMS: &str = "Noise_XX_25519_ChaChaPoly_BLAKE2s";
/// Noise prologue: both ends must agree on it.
pub const NOISE_PROLOGUE: &[u8] = b"shared-compute noise v1";
/// HKDF info deriving the Noise static key from the identity seed.
pub const NOISE_STATIC_INFO: &[u8] = b"shared-compute noise static v1";
/// Domain separation for the signature binding a Noise static key to an identity.
pub const NOISE_BIND_CONTEXT: &[u8] = b"shared-compute noise bind v1";
/// Domain separation for prekey signatures.
pub const PREKEY_CONTEXT: &[u8] = b"shared-compute prekey v1";
/// Domain separation for the HPKE `info` of sealed bodies.
pub const SEAL_CONTEXT: &[u8] = b"shared-compute seal v1";
/// A node makes a new prekey this often.
pub const PREKEY_ROTATE_MS: u64 = 24 * 3600 * 1000;
/// Prekeys older than this are refused by senders and deleted by their owner.
pub const PREKEY_MAX_AGE_MS: u64 = 8 * 24 * 3600 * 1000;

/// The body of a [`kind::SEALED`] envelope.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Sealed {
	/// Id of the destination's prekey it is sealed to.
	pub prekey: u64,
	/// HPKE encapsulated key.
	#[serde(with = "serde_bytes")]
	pub enc: Vec<u8>,
	/// HPKE ciphertext of the CBOR `{kind, body}`.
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

/// The X25519 public key of a 32-byte secret.
pub fn x25519_public(secret: &[u8; 32]) -> Result<[u8; 32]> {
	let sk = <Kem as hpke::Kem>::PrivateKey::from_bytes(secret).map_err(|e| anyhow!("bad X25519 key: {e:?}"))?;
	let mut out = [0u8; 32];
	out.copy_from_slice(&Kem::sk_to_pk(&sk).to_bytes());
	Ok(out)
}

/// What a node signs to bind its Noise static key to its identity for one handshake.
pub fn noise_bind_message(noise_static: &[u8], handshake_hash: &[u8]) -> Vec<u8> {
	[NOISE_BIND_CONTEXT, noise_static, handshake_hash].concat()
}

/// A prekey's id: the first 8 bytes of SHA-256 of its public key.
pub fn prekey_id(key: &[u8; 32]) -> u64 {
	let d = Sha256::digest(key);
	let mut b = [0u8; 8];
	b.copy_from_slice(&d[..8]);
	u64::from_be_bytes(b)
}

fn prekey_message(owner: &PublicKey, id: u64, key: &[u8; 32], created_ms: u64) -> Vec<u8> {
	[
		PREKEY_CONTEXT,
		&owner.0,
		&id.to_be_bytes(),
		key,
		&created_ms.to_be_bytes(),
	]
	.concat()
}

impl PreKey {
	/// The public half of `secret`, signed by `identity`.
	pub fn new(identity: &Identity, secret: &[u8; 32], created_ms: u64) -> Result<Self> {
		let key = x25519_public(secret)?;
		let id = prekey_id(&key);
		let sig = identity.sign(&prekey_message(&identity.public(), id, &key, created_ms));
		Ok(Self {
			id,
			key,
			created_ms,
			sig,
		})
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

/// HPKE `info`: binds the envelope id, origin, destination and prekey.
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

/// Compress `body` with `codec` (see `compress::choose`), then seal it and `kind` to `prekey` for the envelope `id`
/// from `from` to `to`; returns the CBOR [`Sealed`] body.
pub fn seal(prekey: &PreKey, id: MsgId, from: &str, to: &str, kind: u16, body: &[u8], codec: Codec) -> Result<Vec<u8>> {
	let pk = <Kem as hpke::Kem>::PublicKey::from_bytes(&prekey.key).map_err(|e| anyhow!("bad prekey: {e:?}"))?;
	let (codec, body) = compress(codec, body);
	let plain = to_cbor(&Inner { kind, codec, body })?;
	let info = seal_info(&id, from, to, prekey.id);
	let (enc, ct) =
		hpke::single_shot_seal::<Aead, Kdf, Kem, _>(&OpModeS::Base, &pk, &info, &plain, &[], &mut rand_core::OsRng)
			.map_err(|e| anyhow!("sealing failed: {e:?}"))?;
	to_cbor(&Sealed {
		prekey: prekey.id,
		enc: enc.to_bytes().to_vec(),
		ct,
	})
}

/// Open a [`Sealed`] body with the private half of the prekey it names; returns the inner kind and body.
pub fn open_sealed(secret: &[u8; 32], id: MsgId, from: &str, to: &str, sealed: &Sealed) -> Result<(u16, Vec<u8>)> {
	let sk = <Kem as hpke::Kem>::PrivateKey::from_bytes(secret).map_err(|e| anyhow!("bad prekey: {e:?}"))?;
	let enc = <Kem as hpke::Kem>::EncappedKey::from_bytes(&sealed.enc).map_err(|e| anyhow!("bad key: {e:?}"))?;
	let info = seal_info(&id, from, to, sealed.prekey);
	let plain = hpke::single_shot_open::<Aead, Kdf, Kem>(&OpModeR::Base, &sk, &enc, &info, &sealed.ct, &[])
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

	fn secret() -> [u8; 32] {
		let mut s = [0u8; 32];
		getrandom::getrandom(&mut s).unwrap();
		s
	}

	#[test]
	fn seal_open_binds_id_from_to_and_prekey() {
		let owner = Identity::generate("c");
		let sk = secret();
		let pk = PreKey::new(&owner, &sk, now_ms()).unwrap();
		let id = MsgId::random();
		let body = seal(&pk, id, "a", "c", kind::CHAT, b"secret text", Codec::None).unwrap();
		assert!(!body.windows(6).any(|w| w == b"secret"), "ciphertext only");
		let s: Sealed = from_cbor(&body).unwrap();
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
		let pk = PreKey::new(&owner, &secret(), now).unwrap();
		assert!(pk.valid(&owner.public(), now));
		assert!(pk.valid(&owner.public(), now + PREKEY_MAX_AGE_MS));
		assert!(
			!pk.valid(&owner.public(), now + PREKEY_MAX_AGE_MS + 1),
			"older than 8 days"
		);
		assert!(!pk.valid(&owner.public(), now - MAX_SKEW_MS - 1), "from the future");
		assert!(!pk.valid(&Identity::generate("x").public(), now), "another owner");
		let mut forged = pk.clone();
		forged.created_ms += 1;
		assert!(!forged.valid(&owner.public(), now), "fields are signed");
	}

	#[test]
	fn noise_static_is_stable_and_not_the_identity_seed() {
		let id = Identity::generate("a");
		let again = Identity::from_seed_hex("a", &id.seed_hex()).unwrap();
		assert_eq!(id.noise_static(), again.noise_static());
		assert_ne!(hex::encode(id.noise_static()), id.seed_hex());
		assert_eq!(
			x25519_public(&id.noise_static()).unwrap(),
			x25519_public(&again.noise_static()).unwrap()
		);
	}
}
