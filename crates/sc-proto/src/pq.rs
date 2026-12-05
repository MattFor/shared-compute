//! The hybrid post-quantum primitives (DESIGN.md, Encryption):
//!
//! - signatures: composite ML-DSA-87 + Ed448, `id-MLDSA87-Ed448-SHAKE256` of draft-ietf-lamps-pq-composite-sigs-19;
//! - sealing: composite ML-KEM-1024 + X448, `id-MLKEM1024-X448-SHA3-256` of draft-ietf-lamps-pq-composite-kem-24;
//! - links: plain ML-KEM-1024, mixed into the Noise handshake (the X25519 half is Noise's own).
//!
//! Every secret comes from bytes drawn with `getrandom`; both drafts' test vectors are checked below.

use anyhow::{Result, anyhow, bail};
use ml_dsa::{EncodedSignature, EncodedVerifyingKey, MlDsa87, Signature as DsaSig, VerifyingKey as DsaVk};
use ml_kem::{Decapsulate, DecapsulationKey, EncapsulationKey, KeyExport, MlKem1024};
use sha3::{Digest, Sha3_256};
use shake::Shake256;
use shake::digest::{ExtendableOutput, Update, XofReader};

const MLDSA_PK: usize = 2592;
const MLDSA_SIG: usize = 4627;
const ED448_PK: usize = 57;
const MLKEM_EK: usize = 1568;
const MLKEM_CT: usize = 1568;
const X448_LEN: usize = 56;

/// Composite public key: ML-DSA-87 then Ed448.
pub const SIG_PK_LEN: usize = MLDSA_PK + ED448_PK;
/// Composite signature: ML-DSA-87 then Ed448.
pub const SIG_LEN: usize = MLDSA_SIG + 114;
/// Composite KEM public key: ML-KEM-1024 then X448.
pub const KEM_PK_LEN: usize = MLKEM_EK + X448_LEN;
/// Composite KEM ciphertext: ML-KEM-1024 then the ephemeral X448 key.
pub const KEM_CT_LEN: usize = MLKEM_CT + X448_LEN;
/// Composite KEM private key: the 64-byte ML-KEM seed then the X448 key.
pub const KEM_SK_LEN: usize = 64 + X448_LEN;
/// ML-KEM-1024 encapsulation key, as a link sends it.
pub const LINK_EK_LEN: usize = MLKEM_EK;

const SIG_PREFIX: &[u8] = b"CompositeAlgorithmSignatures2025";
const SIG_LABEL: &[u8] = b"COMPSIG-MLDSA87-Ed448-SHAKE256";
const KEM_LABEL: &[u8] = b"MLKEM1024-X448";

/// SHAKE256 of the concatenated `parts`, `N` bytes.
pub fn shake256<const N: usize>(parts: &[&[u8]]) -> [u8; N] {
	let mut x = Shake256::default();
	for p in parts {
		x.update(p);
	}
	let mut out = [0u8; N];
	x.finalize_xof().read(&mut out);
	out
}

/// SHA3-256 of `data`.
pub fn sha3_256(data: &[u8]) -> [u8; 32] {
	Sha3_256::digest(data).into()
}

/// `N` bytes from the system's random source.
pub fn random<const N: usize>() -> Result<[u8; N]> {
	let mut b = [0u8; N];
	getrandom::getrandom(&mut b).map_err(|e| anyhow!("random source: {e}"))?;
	Ok(b)
}

/// A composite signing key.
pub struct SigKey {
	mldsa: ml_dsa::SigningKey<MlDsa87>,
	ed448: ed448_goldilocks::SigningKey,
}

impl SigKey {
	/// From the ML-DSA seed `xi` and the Ed448 private key (the draft's private key encoding, split).
	pub fn from_parts(xi: [u8; 32], ed448: [u8; 57]) -> Self {
		Self {
			mldsa: ml_dsa::SigningKey::from_seed(&xi.into()),
			ed448: ed448_goldilocks::SigningKey::from(ed448_goldilocks::SecretKey::from(ed448)),
		}
	}

	/// The composite public key.
	pub fn public(&self) -> Vec<u8> {
		use ml_dsa::Keypair;
		[
			&self.mldsa.verifying_key().encode()[..],
			&self.ed448.verifying_key().to_bytes()[..],
		]
		.concat()
	}

	/// `Composite-ML-DSA.Sign(sk, msg, ctx)`. ML-DSA signs deterministically (FIPS 204 allows it).
	pub fn sign(&self, msg: &[u8], ctx: &[u8]) -> Result<Vec<u8>> {
		let m = message(msg, ctx)?;
		let d = self
			.mldsa
			.expanded_key()
			.sign_deterministic(&m, SIG_LABEL)
			.map_err(|_| anyhow!("ML-DSA signing failed"))?;
		Ok([&d.encode()[..], &self.ed448.sign_raw(&m).to_bytes()[..]].concat())
	}
}

/// The draft's message representative `M'`, with PH = SHAKE256 to 64 bytes.
fn message(msg: &[u8], ctx: &[u8]) -> Result<Vec<u8>> {
	let len = u8::try_from(ctx.len()).map_err(|_| anyhow!("a signature context is at most 255 bytes"))?;
	Ok([SIG_PREFIX, SIG_LABEL, &[len], ctx, &shake256::<64>(&[msg])].concat())
}

/// `Composite-ML-DSA.Verify(pk, msg, sig, ctx)`: both halves must verify.
pub fn verify(pk: &[u8], msg: &[u8], sig: &[u8], ctx: &[u8]) -> bool {
	if pk.len() != SIG_PK_LEN || sig.len() != SIG_LEN {
		return false;
	}
	let (Ok(m), Ok(dpk), Ok(dsig), Ok(epk), Ok(esig)) = (
		message(msg, ctx),
		EncodedVerifyingKey::<MlDsa87>::try_from(&pk[..MLDSA_PK]),
		EncodedSignature::<MlDsa87>::try_from(&sig[..MLDSA_SIG]),
		<[u8; ED448_PK]>::try_from(&pk[MLDSA_PK..]),
		ed448_goldilocks::Signature::try_from(&sig[MLDSA_SIG..]),
	) else {
		return false;
	};
	let Some(dsig) = DsaSig::<MlDsa87>::decode(&dsig) else {
		return false;
	};
	DsaVk::<MlDsa87>::decode(&dpk).verify_with_context(&m, SIG_LABEL, &dsig)
		&& ed448_goldilocks::VerifyingKey::from_bytes(&epk).is_ok_and(|k| k.verify_raw(&esig, &m).is_ok())
}

/// X448 that refuses the all-zero result of a low-order point (RFC 7748, section 6.2).
fn x448(k: &[u8; X448_LEN], u: &[u8]) -> Result<[u8; X448_LEN]> {
	let u: [u8; X448_LEN] = u.try_into().map_err(|_| anyhow!("an X448 key is 56 bytes"))?;
	let out = x448::x448_unchecked(*k, u);
	if out == [0; X448_LEN] {
		bail!("a low-order X448 key")
	}
	Ok(out)
}

fn ml_kem_ek(b: &[u8]) -> Result<EncapsulationKey<MlKem1024>> {
	let b = b
		.try_into()
		.map_err(|_| anyhow!("an ML-KEM-1024 key is {MLKEM_EK} bytes"))?;
	EncapsulationKey::new(b).map_err(|_| anyhow!("a malformed ML-KEM-1024 key"))
}

fn ml_kem_encaps(ek: &EncapsulationKey<MlKem1024>) -> Result<(Vec<u8>, [u8; 32])> {
	let (ct, ss) = ek.encapsulate_deterministic(&random::<32>()?.into());
	Ok((ct.to_vec(), ss.into()))
}

fn ml_kem_decaps(dk: &DecapsulationKey<MlKem1024>, ct: &[u8]) -> Result<[u8; 32]> {
	let ct = ml_kem::ml_kem_1024::Ciphertext::try_from(ct)
		.map_err(|_| anyhow!("an ML-KEM-1024 ciphertext is {MLKEM_CT} bytes"))?;
	Ok(dk.decapsulate(&ct).into())
}

fn combine(mlkem_ss: &[u8; 32], x_ss: &[u8], x_ct: &[u8], x_pk: &[u8]) -> [u8; 32] {
	sha3_256(&[mlkem_ss, x_ss, x_ct, x_pk, KEM_LABEL].concat())
}

fn kem_split(sk: &[u8; KEM_SK_LEN]) -> (DecapsulationKey<MlKem1024>, [u8; X448_LEN]) {
	let mut seed = [0u8; 64];
	seed.copy_from_slice(&sk[..64]);
	let mut x = [0u8; X448_LEN];
	x.copy_from_slice(&sk[64..]);
	(DecapsulationKey::from_seed(seed.into()), x)
}

/// The composite KEM public key of `sk`.
pub fn kem_public(sk: &[u8; KEM_SK_LEN]) -> Vec<u8> {
	let (dk, x) = kem_split(sk);
	let xpk = x448::x448_unchecked(x, x448::X448_BASEPOINT_BYTES);
	[&dk.encapsulation_key().to_bytes()[..], &xpk[..]].concat()
}

/// `Composite-ML-KEM.Encaps(pk)`: the ciphertext and the shared secret.
pub fn kem_encaps(pk: &[u8]) -> Result<(Vec<u8>, [u8; 32])> {
	if pk.len() != KEM_PK_LEN {
		bail!("a composite KEM key is {KEM_PK_LEN} bytes")
	}
	let (mct, mss) = ml_kem_encaps(&ml_kem_ek(&pk[..MLKEM_EK])?)?;
	let e = random::<X448_LEN>()?;
	let xct = x448::x448_unchecked(e, x448::X448_BASEPOINT_BYTES);
	let xss = x448(&e, &pk[MLKEM_EK..])?;
	let ss = combine(&mss, &xss, &xct, &pk[MLKEM_EK..]);
	Ok(([&mct[..], &xct[..]].concat(), ss))
}

/// `Composite-ML-KEM.Decaps(sk, ct)`.
pub fn kem_decaps(sk: &[u8; KEM_SK_LEN], ct: &[u8]) -> Result<[u8; 32]> {
	if ct.len() != KEM_CT_LEN {
		bail!("a composite KEM ciphertext is {KEM_CT_LEN} bytes")
	}
	let (dk, x) = kem_split(sk);
	let mss = ml_kem_decaps(&dk, &ct[..MLKEM_CT])?;
	let xss = x448(&x, &ct[MLKEM_CT..])?;
	let xpk = x448::x448_unchecked(x, x448::X448_BASEPOINT_BYTES);
	Ok(combine(&mss, &xss, &ct[MLKEM_CT..], &xpk))
}

/// A fresh ML-KEM-1024 key pair for one link handshake: the private half and the encapsulation key to send.
pub fn link_kem() -> Result<(DecapsulationKey<MlKem1024>, Vec<u8>)> {
	let dk = DecapsulationKey::from_seed(random::<64>()?.into());
	let ek = dk.encapsulation_key().to_bytes().to_vec();
	Ok((dk, ek))
}

/// Encapsulate to a link's ML-KEM-1024 key: the ciphertext to send back and the shared secret.
pub fn link_encaps(ek: &[u8]) -> Result<(Vec<u8>, [u8; 32])> {
	ml_kem_encaps(&ml_kem_ek(ek)?)
}

/// The shared secret of a link's ML-KEM-1024 ciphertext.
pub fn link_decaps(dk: &DecapsulationKey<MlKem1024>, ct: &[u8]) -> Result<[u8; 32]> {
	ml_kem_decaps(dk, ct)
}

#[cfg(test)]
mod tests {
	use super::*;
	use base64::Engine;

	fn vector(json: &str, field: &str) -> Vec<u8> {
		let v: serde_json::Value = serde_json::from_str(json).unwrap();
		base64::engine::general_purpose::STANDARD
			.decode(v[field].as_str().unwrap())
			.unwrap()
	}

	#[test]
	fn composite_kem_matches_the_draft_vector_and_round_trips() {
		let j = include_str!("testdata/mlkem1024-x448-sha3-256.json");
		let sk: [u8; KEM_SK_LEN] = vector(j, "dk").try_into().unwrap();
		assert_eq!(kem_public(&sk), vector(j, "ek"));
		assert_eq!(kem_decaps(&sk, &vector(j, "c")).unwrap().to_vec(), vector(j, "k"));

		let sk = random::<KEM_SK_LEN>().unwrap();
		let (ct, ss) = kem_encaps(&kem_public(&sk)).unwrap();
		assert_eq!(ct.len(), KEM_CT_LEN);
		assert_eq!(kem_decaps(&sk, &ct).unwrap(), ss);
		let mut bad = ct.clone();
		bad[0] ^= 1;
		assert_ne!(kem_decaps(&sk, &bad).unwrap(), ss, "ML-KEM half tampered");
		let mut bad = ct.clone();
		bad[KEM_CT_LEN - 1] ^= 1;
		assert!(kem_decaps(&sk, &bad).map_or(true, |s| s != ss), "X448 half tampered");
		let mut low = ct;
		low[MLKEM_CT..].fill(0);
		assert!(kem_decaps(&sk, &low).is_err(), "a low-order X448 key");
		assert!(kem_encaps(&[0u8; 10]).is_err());
	}

	#[test]
	fn composite_signature_matches_the_draft_vector_and_needs_both_halves() {
		let j = include_str!("testdata/mldsa87-ed448-shake256.json");
		let (pk, sk) = (vector(j, "pk"), vector(j, "sk"));
		let m = b"The quick brown fox jumps over the lazy dog.";
		let ctx = b"The lethargic, colorless dog sat beneath the energetic, stationary fox.";
		assert!(verify(&pk, m, &vector(j, "s"), b""));
		assert!(verify(&pk, m, &vector(j, "sWithContext"), ctx));
		assert!(!verify(&pk, m, &vector(j, "s"), ctx), "the context is bound");
		let key = SigKey::from_parts(sk[..32].try_into().unwrap(), sk[32..].try_into().unwrap());
		assert_eq!(key.public(), pk);
		let sig = key.sign(m, b"").unwrap();
		assert_eq!(sig.len(), SIG_LEN);
		assert_eq!(sig[MLDSA_SIG..], vector(j, "s")[MLDSA_SIG..], "Ed448 is deterministic");
		assert!(verify(&pk, m, &sig, b""));
		assert!(!verify(&pk, b"another message", &sig, b""));
		for at in [0, MLDSA_SIG + 1] {
			let mut bad = sig.clone();
			bad[at] ^= 1;
			assert!(!verify(&pk, m, &bad, b""), "a tampered half at {at}");
		}
		let other = SigKey::from_parts(random().unwrap(), random().unwrap())
			.sign(m, b"")
			.unwrap();
		let spliced = [&sig[..MLDSA_SIG], &other[MLDSA_SIG..]].concat();
		assert!(!verify(&pk, m, &spliced, b""), "another key's Ed448 half");
		assert!(!verify(&pk[..100], m, &sig, b""));
	}

	#[test]
	fn link_kem_round_trips() {
		let (dk, ek) = link_kem().unwrap();
		assert_eq!(ek.len(), LINK_EK_LEN);
		let (ct, ss) = link_encaps(&ek).unwrap();
		assert_eq!(link_decaps(&dk, &ct).unwrap(), ss);
		assert!(link_encaps(&ek[1..]).is_err());
	}
}
