//! Node identities: ed25519 keys, envelope signing and verification, link authentication.

use crate::ids::{MsgId, now_ms};
use crate::wire::{AUTH_CONTEXT, DEFAULT_TTL, Dest, ENV_CONTEXT, Envelope, Signed};
use anyhow::{Context, Result, anyhow, bail};
use base64::Engine;
use ed25519_dalek::{Signature, Signer, SigningKey, Verifier, VerifyingKey};
use serde::{Deserialize, Serialize};
use std::fmt;

/// A node's public identity key. Text form: `ed25519:BASE64`.
#[derive(Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct PublicKey(pub [u8; 32]);

impl PublicKey {
	/// Verify `sig` over `msg`.
	pub fn verify(&self, msg: &[u8], sig: &[u8; 64]) -> Result<()> {
		let vk = VerifyingKey::from_bytes(&self.0).context("bad public key")?;
		vk.verify(msg, &Signature::from_bytes(sig))
			.map_err(|_| anyhow!("bad signature"))
	}

	/// From raw bytes (any length check included).
	pub fn from_slice(b: &[u8]) -> Result<Self> {
		Ok(Self(b.try_into().map_err(|_| anyhow!("a key is 32 bytes"))?))
	}
}

impl fmt::Display for PublicKey {
	fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		write!(
			f,
			"ed25519:{}",
			base64::engine::general_purpose::STANDARD.encode(self.0)
		)
	}
}

impl fmt::Debug for PublicKey {
	fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		write!(f, "PublicKey({})", &self.to_string()[..20])
	}
}

impl std::str::FromStr for PublicKey {
	type Err = anyhow::Error;
	fn from_str(s: &str) -> Result<Self> {
		let b64 = s
			.strip_prefix("ed25519:")
			.ok_or_else(|| anyhow!("a key starts with ed25519:"))?;
		Self::from_slice(&base64::engine::general_purpose::STANDARD.decode(b64.trim())?)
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

/// This node's private identity.
pub struct Identity {
	key: SigningKey,
	/// Node name.
	pub name: String,
}

impl Identity {
	/// A fresh random identity.
	pub fn generate(name: impl Into<String>) -> Self {
		Self {
			key: SigningKey::generate(&mut rand_core::OsRng),
			name: name.into(),
		}
	}

	/// From a 32-byte seed in hex (the `identity.key` file format).
	pub fn from_seed_hex(name: impl Into<String>, hex_seed: &str) -> Result<Self> {
		let seed: [u8; 32] = hex::decode(hex_seed.trim())?
			.try_into()
			.map_err(|_| anyhow!("an identity seed is 64 hex digits"))?;
		Ok(Self {
			key: SigningKey::from_bytes(&seed),
			name: name.into(),
		})
	}

	/// The seed in hex, for writing `identity.key`.
	pub fn seed_hex(&self) -> String {
		hex::encode(self.key.to_bytes())
	}

	/// Public key.
	pub fn public(&self) -> PublicKey {
		PublicKey(self.key.verifying_key().to_bytes())
	}

	/// Sign raw bytes.
	pub fn sign(&self, msg: &[u8]) -> [u8; 64] {
		self.key.sign(msg).to_bytes()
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
			key: self.public().0,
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

	/// This node's Noise static private key, derived from the identity seed (HKDF-SHA256).
	pub fn noise_static(&self) -> [u8; 32] {
		let mut out = [0u8; 32];
		// A 32-byte output is always within HKDF's limit.
		let _ = hkdf::Hkdf::<sha2::Sha256>::new(None, &self.key.to_bytes())
			.expand(crate::crypto::NOISE_STATIC_INFO, &mut out);
		out
	}

	/// Signature for link authentication, over the peer's nonce.
	pub fn auth(&self, peer_nonce: &[u8; 32], peer_key: &PublicKey) -> [u8; 64] {
		self.sign(&auth_message(peer_nonce, &self.public(), peer_key))
	}
}

impl fmt::Debug for Identity {
	fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		write!(f, "Identity({}, {:?})", self.name, self.public())
	}
}

/// The bytes a link `Auth` signs: `AUTH_CONTEXT || nonce || signer_key || verifier_key`.
pub fn auth_message(nonce: &[u8; 32], signer: &PublicKey, verifier: &PublicKey) -> Vec<u8> {
	[AUTH_CONTEXT, nonce, &signer.0, &verifier.0].concat()
}

/// Check a peer's `Auth`: `sig` by `signer` over our `nonce`.
pub fn verify_auth(sig: &[u8; 64], our_nonce: &[u8; 32], signer: &PublicKey, us: &PublicKey) -> Result<()> {
	signer.verify(&auth_message(our_nonce, signer, us), sig)
}

/// Decode and verify an envelope: the signature must be by the key inside it. Whether that key belongs to a
/// known node is the caller's question.
pub fn open(env: &Envelope) -> Result<Signed> {
	let s: Signed = crate::codec::from_cbor(&env.signed).context("undecodable envelope")?;
	PublicKey(s.key).verify(&[ENV_CONTEXT, &env.signed].concat(), &env.sig)?;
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
		let s = open(&env).unwrap();
		assert_eq!(s.from, "a");
		assert_eq!(s.body, b"hi");
		let mut bad = env.clone();
		*bad.signed.last_mut().unwrap() ^= 1;
		assert!(open(&bad).is_err());
		let mut ttl = env;
		ttl.ttl = 1;
		assert!(open(&ttl).is_ok(), "ttl is not signed");
	}

	#[test]
	fn age_check_survives_hostile_timestamps() {
		let id = Identity::generate("a");
		let mut s = open(&id.seal(Dest::Broadcast, 1, vec![]).unwrap()).unwrap();
		let now = crate::now_ms();
		assert!(check_age(&s, now).is_ok());
		s.ts_ms = u64::MAX;
		assert!(check_age(&s, now).is_err());
		s.ts_ms = 0;
		assert!(check_age(&s, now).is_err());
	}

	#[test]
	fn auth_roundtrip() {
		let (a, b) = (Identity::generate("a"), Identity::generate("b"));
		let nonce = [7u8; 32];
		let sig = a.auth(&nonce, &b.public());
		verify_auth(&sig, &nonce, &a.public(), &b.public()).unwrap();
		assert!(verify_auth(&sig, &[8u8; 32], &a.public(), &b.public()).is_err());
	}

	#[test]
	fn key_text_roundtrip() {
		let k = Identity::generate("a").public();
		assert_eq!(k.to_string().parse::<PublicKey>().unwrap(), k);
		let seed = Identity::generate("x");
		assert_eq!(
			Identity::from_seed_hex("x", &seed.seed_hex()).unwrap().public(),
			seed.public()
		);
	}
}
