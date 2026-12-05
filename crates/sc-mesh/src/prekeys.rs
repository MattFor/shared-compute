//! This node's rotating end-to-end prekeys: private halves in `<config>/prekeys/` (one `<created_ms>.key` file of
//! hex per key, mode 600: the 120-byte composite KEM private key), a new one every 24 hours, each deleted after
//! 8 days.

use anyhow::{Context, Result};
use sc_proto::crypto::{PREKEY_MAX_AGE_MS, PREKEY_ROTATE_MS};
use sc_proto::pq::{self, KEM_SK_LEN};
use sc_proto::{Identity, MAX_SKEW_MS, PreKey};
use std::io::Write;
use std::path::PathBuf;

/// Prekeys published at once (the newest and the one before, for nodes holding a slightly older `NodeInfo`).
const PUBLISHED: usize = 2;

pub(crate) struct Prekeys {
	dir: PathBuf,
	/// Oldest first.
	keys: Vec<(PreKey, [u8; KEM_SK_LEN])>,
}

impl Prekeys {
	pub(crate) fn open(dir: PathBuf, identity: &Identity) -> Result<Self> {
		std::fs::create_dir_all(&dir).with_context(|| format!("creating {}", dir.display()))?;
		sc_config::set_mode(&dir, 0o700)?;
		let mut keys = Vec::new();
		for e in std::fs::read_dir(&dir)?.flatten() {
			let name = e.file_name().to_string_lossy().to_string();
			let Some(ms) = name.strip_suffix(".key").and_then(|s| s.parse::<u64>().ok()) else {
				continue;
			};
			let Ok(text) = std::fs::read_to_string(e.path()) else {
				continue;
			};
			let Some(secret) = hex::decode(text.trim())
				.ok()
				.and_then(|b| <[u8; KEM_SK_LEN]>::try_from(b).ok())
			else {
				// A protocol 2 X25519 prekey: nothing sealed to it can arrive any more.
				let _ = std::fs::remove_file(e.path());
				continue;
			};
			keys.push((PreKey::new(identity, &secret, ms), secret));
		}
		keys.sort_by_key(|(p, _)| p.created_ms);
		Ok(Self { dir, keys })
	}

	/// No keys (the folder could not be read); `maintain` still tries to make one.
	pub(crate) fn empty(dir: PathBuf) -> Self {
		Self { dir, keys: Vec::new() }
	}

	fn path(&self, created_ms: u64) -> PathBuf {
		self.dir.join(format!("{created_ms}.key"))
	}

	/// Delete prekeys older than 8 days; make a new one when the newest is a day old (or dated in the future after
	/// a clock change). True when the set changed.
	pub(crate) fn maintain(&mut self, identity: &Identity, now: u64) -> Result<bool> {
		let before = self.keys.len();
		let old: Vec<u64> = self
			.keys
			.iter()
			.filter(|(p, _)| p.created_ms.saturating_add(PREKEY_MAX_AGE_MS) < now)
			.map(|(p, _)| p.created_ms)
			.collect();
		for ms in &old {
			let _ = std::fs::remove_file(self.path(*ms));
		}
		self.keys.retain(|(p, _)| !old.contains(&p.created_ms));
		let stale = self.keys.last().is_none_or(|(p, _)| {
			p.created_ms.saturating_add(PREKEY_ROTATE_MS) <= now || p.created_ms > now.saturating_add(MAX_SKEW_MS)
		});
		if !stale {
			return Ok(self.keys.len() != before);
		}
		let secret = pq::random::<KEM_SK_LEN>()?;
		let pk = PreKey::new(identity, &secret, now);
		let (path, tmp) = (self.path(now), self.dir.join(format!("{now}.tmp")));
		let mut f = sc_config::os::private_file(std::fs::OpenOptions::new().create(true).write(true).truncate(true))
			.open(&tmp)?;
		f.write_all(format!("{}\n", hex::encode(secret)).as_bytes())?;
		f.sync_all()?;
		std::fs::rename(&tmp, &path)?;
		self.keys.retain(|(p, _)| p.created_ms != now);
		self.keys.push((pk, secret));
		Ok(true)
	}

	/// The private half of prekey `id`, while it is kept.
	pub(crate) fn secret(&self, id: u64) -> Option<[u8; KEM_SK_LEN]> {
		self.keys.iter().find(|(p, _)| p.id == id).map(|(_, s)| *s)
	}

	/// The public halves to put in `NodeInfo`, newest first.
	pub(crate) fn published(&self) -> Vec<PreKey> {
		self.keys.iter().rev().take(PUBLISHED).map(|(p, _)| p.clone()).collect()
	}
}

#[cfg(test)]
mod tests {
	use super::*;
	use sc_proto::compress::Codec;
	use sc_proto::crypto::{Sealed, open_sealed, seal};
	use sc_proto::{MsgId, codec::from_cbor, kind, now_ms};

	#[test]
	fn rotation_keeps_old_prekeys_eight_days() {
		let d = tempfile::tempdir().unwrap();
		let dir = d.path().join("prekeys");
		let id = Identity::generate("c");
		let t0 = now_ms() - 10 * 24 * 3600 * 1000;
		let mut p = Prekeys::open(dir.clone(), &id).unwrap();
		assert!(p.maintain(&id, t0).unwrap());
		assert!(!p.maintain(&id, t0 + 3600 * 1000).unwrap(), "no rotation within a day");
		let first = p.published()[0].clone();
		let msg = MsgId::random();
		let sealed: Sealed = from_cbor(&seal(&first, msg, "a", "c", kind::CHAT, b"old", Codec::None).unwrap()).unwrap();

		assert!(p.maintain(&id, t0 + PREKEY_ROTATE_MS).unwrap());
		assert_eq!(p.published().len(), 2);
		assert_ne!(p.published()[0].id, first.id, "the newest comes first");
		let old = dir.join(format!("{}.key", t0 + 1));
		std::fs::write(&old, format!("{}\n", "ab".repeat(32))).unwrap();
		let mut p = Prekeys::open(dir.clone(), &id).unwrap();
		assert!(!old.exists(), "a protocol 2 prekey is deleted at once");
		assert_eq!(p.published().len(), 2);
		#[cfg(unix)]
		{
			use std::os::unix::fs::PermissionsExt;
			let mode = std::fs::metadata(dir.join(format!("{t0}.key")))
				.unwrap()
				.permissions()
				.mode()
				& 0o777;
			assert_eq!(mode, 0o600);
		}
		let secret = p.secret(first.id).expect("kept across a reopen");
		assert_eq!(
			open_sealed(&secret, msg, "a", "c", &sealed).unwrap().1,
			b"old",
			"still decrypts within 8 days"
		);

		assert!(p.maintain(&id, t0 + PREKEY_MAX_AGE_MS + 1).unwrap());
		assert!(p.secret(first.id).is_none(), "gone after 8 days");
		assert!(!dir.join(format!("{t0}.key")).exists());
	}
}
