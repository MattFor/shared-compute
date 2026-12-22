//! Node identities: composite ML-DSA-87 + Ed448 keys (`crate::pq`), envelope signing and verification, and the
//! protocol 2 ed25519 key each node still holds to vouch for its new one.

use crate::ids::{MsgId, now_ms};
use crate::pq;
use crate::wire::{DEFAULT_TTL, Dest, ENV_CONTEXT, Envelope, Signed};
use anyhow::{Context, Result, anyhow, bail};
use base64::Engine;
use ed25519_dalek::{Signature, Signer, SigningKey, VerifyingKey};
use serde::{Deserialize, Serialize};
use std::fmt;

/// Text prefix of a v2 identity key.
pub const KEY_PREFIX: &str = "mldsa87-ed448:";
/// Text prefix of a protocol 2 key.
pub const LEGACY_PREFIX: &str = "ed25519:";
/// Domain separation for the statement by which a protocol 2 key names its node's v2 key.
pub const MIGRATION_CONTEXT: &[u8] = b"shared-compute migrate to v2";
const MLDSA_SEED_INFO: &[u8] = b"shared-compute identity v2 ML-DSA-87";
const ED448_SEED_INFO: &[u8] = b"shared-compute identity v2 Ed448";
/// Before the hub's address and the identity seed: the seed of a [`HubKey`].
const HUB_SEED_INFO: &[u8] = b"shared-compute hub id v1";

/// A node's public identity key: the composite key (`mldsa87-ed448:BASE64`, 2649 bytes), or a protocol 2 ed25519
/// key (`ed25519:BASE64`, 32 bytes) from a config written before v2. A protocol 2 key verifies nothing but its
/// node's [`Identity::migration`] statement.
#[derive(Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct PublicKey(Box<[u8]>);

impl PublicKey {
	/// From raw bytes: 2649 for a v2 key, 32 for a protocol 2 key.
	pub fn from_slice(b: &[u8]) -> Result<Self> {
		if b.len() != pq::SIG_PK_LEN && b.len() != 32 {
			bail!("a key is {} bytes (or 32 from protocol 2)", pq::SIG_PK_LEN)
		}
		Ok(Self(b.into()))
	}

	/// The raw bytes.
	pub fn as_bytes(&self) -> &[u8] {
		&self.0
	}

	/// A protocol 2 ed25519 key.
	pub fn is_legacy(&self) -> bool {
		self.0.len() == 32
	}

	/// SHA3-256 of the key: what envelopes carry to name their signer.
	pub fn fingerprint(&self) -> [u8; 32] {
		pq::sha3_256(&self.0)
	}

	/// Verify the composite signature `sig` over `msg`. A protocol 2 key verifies nothing.
	pub fn verify(&self, msg: &[u8], sig: &[u8]) -> Result<()> {
		if self.is_legacy() {
			bail!("a protocol 2 key, waiting for its node's v2 key")
		}
		if !pq::verify(&self.0, msg, sig, b"") {
			bail!("bad signature")
		}
		Ok(())
	}

	/// Check that this protocol 2 key named `new` as its node's v2 key with `sig`.
	pub fn verify_migration(&self, new: &PublicKey, sig: &[u8]) -> Result<()> {
		let vk = <[u8; 32]>::try_from(&self.0[..])
			.ok()
			.and_then(|b| VerifyingKey::from_bytes(&b).ok())
			.filter(|_| !new.is_legacy())
			.ok_or_else(|| anyhow!("not a protocol 2 key moving to a v2 key"))?;
		let sig = Signature::from_slice(sig).map_err(|_| anyhow!("a malformed statement"))?;
		vk.verify_strict(&migration_message(&self.0, &new.0), &sig)
			.map_err(|_| anyhow!("bad statement"))
	}
}

/// A node's key at one hub: its public half is the node's id there, and proves nothing about the node elsewhere.
pub struct HubKey(SigningKey);

impl HubKey {
	/// The id.
	pub fn id(&self) -> [u8; 32] {
		self.0.verifying_key().to_bytes()
	}

	/// Sign what the hub asked for.
	pub fn sign(&self, msg: &[u8]) -> [u8; 64] {
		self.0.sign(msg).to_bytes()
	}
}

/// Whether `sig` is hub id `id`'s signature over `msg`.
pub fn hub_verify(id: &[u8; 32], msg: &[u8], sig: &[u8; 64]) -> bool {
	VerifyingKey::from_bytes(id).is_ok_and(|k| k.verify_strict(msg, &Signature::from_bytes(sig)).is_ok())
}

fn migration_message(old: &[u8], new: &[u8]) -> Vec<u8> {
	[MIGRATION_CONTEXT, old, new].concat()
}

impl fmt::Display for PublicKey {
	fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		let prefix = if self.is_legacy() { LEGACY_PREFIX } else { KEY_PREFIX };
		write!(
			f,
			"{prefix}{}",
			base64::engine::general_purpose::STANDARD.encode(&self.0)
		)
	}
}

impl fmt::Debug for PublicKey {
	fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		write!(f, "PublicKey({})", &self.to_string()[..30])
	}
}

impl std::str::FromStr for PublicKey {
	type Err = anyhow::Error;
	fn from_str(s: &str) -> Result<Self> {
		let (b64, len) = match (s.strip_prefix(KEY_PREFIX), s.strip_prefix(LEGACY_PREFIX)) {
			(Some(b), _) => (b, pq::SIG_PK_LEN),
			(_, Some(b)) => (b, 32),
			_ => bail!("a key starts with {KEY_PREFIX}"),
		};
		let b = base64::engine::general_purpose::STANDARD.decode(b64.trim())?;
		if b.len() != len {
			bail!("a {} key is {len} bytes", &s[..s.find(':').unwrap_or(0)])
		}
		Ok(Self(b.into()))
	}
}

impl Serialize for PublicKey {
	fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
		s.serialize_str(&self.to_string())
	}
}

impl<'de> Deserialize<'de> for PublicKey {
	fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
		String::deserialize(d)?.parse().map_err(serde::de::Error::custom)
	}
}

/// This node's private identity, all from the 32-byte seed in `identity.key`: the composite key (derived with
/// SHAKE256) and, for the migration statement only, the protocol 2 ed25519 key (the seed itself).
pub struct Identity {
	seed: [u8; 32],
	legacy: SigningKey,
	key: pq::SigKey,
	public: PublicKey,
	/// Node name.
	pub name: String,
}

impl Identity {
	fn from_seed(name: impl Into<String>, seed: [u8; 32]) -> Self {
		let key = pq::SigKey::from_parts(
			pq::shake256(&[MLDSA_SEED_INFO, &seed]),
			pq::shake256(&[ED448_SEED_INFO, &seed]),
		);
		let public = PublicKey(key.public().into());
		Self {
			seed,
			legacy: SigningKey::from_bytes(&seed),
			key,
			public,
			name: name.into(),
		}
	}

	/// A fresh random identity.
	pub fn generate(name: impl Into<String>) -> Self {
		let mut seed = [0u8; 32];
		getrandom::getrandom(&mut seed).expect("the system's random source");
		Self::from_seed(name, seed)
	}

	/// From a 32-byte seed in hex (the `identity.key` file format, unchanged since protocol 2).
	pub fn from_seed_hex(name: impl Into<String>, hex_seed: &str) -> Result<Self> {
		let seed: [u8; 32] = hex::decode(hex_seed.trim())?
			.try_into()
			.map_err(|_| anyhow!("an identity seed is 64 hex digits"))?;
		Ok(Self::from_seed(name, seed))
	}

	/// The seed in hex, for writing `identity.key`.
	pub fn seed_hex(&self) -> String {
		hex::encode(self.seed)
	}

	/// Public key.
	pub fn public(&self) -> PublicKey {
		self.public.clone()
	}

	/// The protocol 2 ed25519 key this node had before v2.
	pub fn legacy_public(&self) -> PublicKey {
		PublicKey(self.legacy.verifying_key().to_bytes().into())
	}

	/// The protocol 2 key's signature naming [`Identity::public`] as this node's key: peers that still hold the old
	/// key pin the new one from it, once.
	pub fn migration(&self) -> Vec<u8> {
		let old = self.legacy.verifying_key().to_bytes();
		self.legacy
			.sign(&migration_message(&old, &self.public.0))
			.to_bytes()
			.to_vec()
	}

	/// This node's key at the hub `at` (`HOST:PORT`; DESIGN.md, Hub). Every hub sees another one.
	pub fn hub_key(&self, at: &str) -> HubKey {
		HubKey(SigningKey::from_bytes(&pq::shake256(&[
			HUB_SEED_INFO,
			at.as_bytes(),
			&self.seed,
		])))
	}

	/// Sign raw bytes (composite, empty context).
	pub fn sign(&self, msg: &[u8]) -> Vec<u8> {
		// Fails only on a context over 255 bytes, or if rejection sampling never ends.
		self.key.sign(msg, b"").expect("ML-DSA signing")
	}

	/// Make a signed envelope with a new id.
	pub fn seal(&self, to: Dest, kind: u16, body: Vec<u8>) -> Result<Envelope> {
		self.reseal(MsgId::random(), to, kind, body)
	}

	/// Make a signed envelope with a given id and the current time (used when re-sending from the outbox).
	pub fn reseal(&self, id: MsgId, to: Dest, kind: u16, body: Vec<u8>) -> Result<Envelope> {
		let s = Signed {
			id,
			from: self.name.clone(),
			key: self.public.fingerprint(),
			to,
			ts_ms: now_ms(),
			kind,
			body,
		};
		let signed = crate::codec::to_cbor(&s)?;
		let sig = self.sign(&[ENV_CONTEXT, &signed].concat());
		Ok(Envelope {
			signed,
			sig,
			ttl: DEFAULT_TTL,
		})
	}
}

impl fmt::Debug for Identity {
	fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		write!(f, "Identity({}, {:?})", self.name, self.public)
	}
}

/// Decode an envelope without checking its signature: only to route or to find the key to [`open`] it with.
pub fn decode(env: &Envelope) -> Result<Signed> {
	crate::codec::from_cbor(&env.signed).context("undecodable envelope")
}

/// Decode and verify an envelope signed by `key`: the fingerprint inside must be `key`'s, and so the signature.
/// Whether `key` is the right node's is the caller's question.
pub fn open(env: &Envelope, key: &PublicKey) -> Result<Signed> {
	let s = decode(env)?;
	if s.key != key.fingerprint() {
		bail!("signed by another key")
	}
	key.verify(&[ENV_CONTEXT, &env.signed].concat(), &env.sig)?;
	Ok(s)
}

/// Freshness check against the local clock.
pub fn check_age(s: &Signed, now: u64) -> Result<()> {
	if s.ts_ms.saturating_add(crate::wire::MAX_AGE_MS) < now {
		bail!("envelope too old")
	}
	if s.ts_ms > now.saturating_add(crate::wire::MAX_SKEW_MS) {
		bail!("envelope from the future")
	}
	Ok(())
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn seal_open_roundtrip_and_tamper() {
		let id = Identity::generate("a");
		let env = id.seal(Dest::Broadcast, 2, b"hi".to_vec()).unwrap();
		let s = open(&env, &id.public()).unwrap();
		assert_eq!(s.from, "a");
		assert_eq!(s.body, b"hi");
		assert!(open(&env, &Identity::generate("a").public()).is_err(), "another key");
		let mut bad = env.clone();
		*bad.signed.last_mut().unwrap() ^= 1;
		assert!(open(&bad, &id.public()).is_err());
		let mut bad = env.clone();
		bad.sig[pq::SIG_LEN - 1] ^= 1;
		assert!(open(&bad, &id.public()).is_err(), "Ed448 half");
		let mut ttl = env;
		ttl.ttl = 1;
		assert!(open(&ttl, &id.public()).is_ok(), "ttl is not signed");
	}

	#[test]
	fn age_check_survives_hostile_timestamps() {
		let id = Identity::generate("a");
		let mut s = decode(&id.seal(Dest::Broadcast, 1, vec![]).unwrap()).unwrap();
		let now = crate::now_ms();
		assert!(check_age(&s, now).is_ok());
		s.ts_ms = u64::MAX;
		assert!(check_age(&s, now).is_err());
		s.ts_ms = 0;
		assert!(check_age(&s, now).is_err());
	}

	#[test]
	fn key_text_roundtrip_and_stable_derivation() {
		let id = Identity::generate("a");
		let k = id.public();
		let text = k.to_string();
		assert!(text.starts_with(KEY_PREFIX));
		assert_eq!(text.parse::<PublicKey>().unwrap(), k);
		let again = Identity::from_seed_hex("x", &id.seed_hex()).unwrap();
		assert_eq!(again.public(), k, "the same seed, the same key");
		let old = id.legacy_public();
		assert!(old.to_string().starts_with(LEGACY_PREFIX));
		assert_eq!(old.to_string().parse::<PublicKey>().unwrap(), old);
		assert!("ed25519:AAAA".parse::<PublicKey>().is_err());
		assert!(format!("{KEY_PREFIX}AAAA").parse::<PublicKey>().is_err());
	}

	#[test]
	fn a_protocol_2_key_only_vouches_for_its_own_v2_key() {
		let id = Identity::generate("a");
		let (old, new) = (id.legacy_public(), id.public());
		old.verify_migration(&new, &id.migration()).unwrap();
		let other = Identity::generate("b");
		assert!(
			old.verify_migration(&other.public(), &id.migration()).is_err(),
			"another v2 key"
		);
		assert!(
			other.legacy_public().verify_migration(&new, &id.migration()).is_err(),
			"another old key"
		);
		assert!(
			new.verify_migration(&new, &id.migration()).is_err(),
			"a v2 key vouches for nothing"
		);
		assert!(
			old.verify_migration(&old, &id.migration()).is_err(),
			"never to a protocol 2 key"
		);
		let msg = b"anything";
		let legacy_sig = SigningKey::from_bytes(&id.seed).sign(msg).to_bytes();
		assert!(
			old.verify(msg, &legacy_sig).is_err(),
			"a protocol 2 key verifies no signature"
		);
		assert!(new.verify(msg, &id.sign(msg)).is_ok());
	}
}
