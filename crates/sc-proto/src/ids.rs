//! Random 16-byte ids and the clock.

use serde::{Deserialize, Serialize};
use std::fmt;

macro_rules! id_type {
	($name:ident, $doc:literal) => {
		#[doc = $doc]
		#[derive(Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
		#[serde(transparent)]
		pub struct $name(#[serde(with = "hex16")] pub [u8; 16]);

		impl $name {
			/// A new random id.
			pub fn random() -> Self {
				let mut b = [0u8; 16];
				getrandom::getrandom(&mut b).expect("the OS random source failed");
				Self(b)
			}

			/// The first 8 hex digits, for display.
			pub fn short(&self) -> String {
				hex::encode(&self.0[..4])
			}
		}

		impl fmt::Display for $name {
			fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
				f.write_str(&hex::encode(self.0))
			}
		}

		impl fmt::Debug for $name {
			fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
				write!(f, "{}({})", stringify!($name), self.short())
			}
		}

		impl std::str::FromStr for $name {
			type Err = anyhow::Error;
			fn from_str(s: &str) -> anyhow::Result<Self> {
				let v = hex::decode(s)?;
				Ok(Self(
					v.try_into()
						.map_err(|_| anyhow::anyhow!("an id is 32 hex digits"))?,
				))
			}
		}
	};
}

id_type!(MsgId, "Id of an envelope, a chat message or an inbox item.");
id_type!(JobId, "Id of a job.");

/// Milliseconds since the Unix epoch, by this machine's clock.
pub fn now_ms() -> u64 {
	std::time::SystemTime::now()
		.duration_since(std::time::UNIX_EPOCH)
		.map_or(0, |d| d.as_millis() as u64)
}

/// Ids are hex strings in JSON (the local API) and byte strings in CBOR (the mesh).
mod hex16 {
	use serde::{Deserialize, Deserializer, Serializer, de::Error};

	pub fn serialize<S: Serializer>(v: &[u8; 16], s: S) -> Result<S::Ok, S::Error> {
		if s.is_human_readable() {
			s.serialize_str(&hex::encode(v))
		} else {
			s.serialize_bytes(v)
		}
	}

	pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<[u8; 16], D::Error> {
		if d.is_human_readable() {
			let s = String::deserialize(d)?;
			hex::decode(&s)
				.map_err(D::Error::custom)?
				.try_into()
				.map_err(|_| D::Error::custom("id length"))
		} else {
			let v: serde_bytes::ByteBuf = Deserialize::deserialize(d)?;
			v.into_vec().try_into().map_err(|_| D::Error::custom("id length"))
		}
	}
}
