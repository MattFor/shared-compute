//! CBOR helpers and length-prefixed frame IO.

use crate::wire::{Frame, MAX_FRAME};
use anyhow::{Result, bail};
use serde::{Serialize, de::DeserializeOwned};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

/// Encode as CBOR.
pub fn to_cbor<T: Serialize>(v: &T) -> Result<Vec<u8>> {
	let mut out = Vec::new();
	ciborium::into_writer(v, &mut out)?;
	Ok(out)
}

/// Decode CBOR.
pub fn from_cbor<T: DeserializeOwned>(b: &[u8]) -> Result<T> {
	Ok(ciborium::from_reader(b)?)
}

/// Write one frame: 4-byte big-endian length, then CBOR. Does not flush.
pub async fn write_frame<W: AsyncWrite + Unpin>(w: &mut W, f: &Frame) -> Result<()> {
	let b = to_cbor(f)?;
	if b.len() > MAX_FRAME {
		bail!("frame of {} bytes is over the limit", b.len())
	}
	w.write_u32(b.len() as u32).await?;
	w.write_all(&b).await?;
	Ok(())
}

/// Read one frame; `Ok(None)` at a clean end of stream.
pub async fn read_frame<R: AsyncRead + Unpin>(r: &mut R) -> Result<Option<Frame>> {
	let n = match r.read_u32().await {
		Ok(n) => n as usize,
		Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => return Ok(None),
		Err(e) => return Err(e.into()),
	};
	if n > MAX_FRAME {
		bail!("frame of {n} bytes is over the limit")
	}
	let mut b = vec![0u8; n];
	r.read_exact(&mut b).await?;
	Ok(Some(from_cbor(&b)?))
}

#[cfg(test)]
mod tests {
	use super::*;
	use crate::{Dest, Identity, MsgId};

	#[tokio::test]
	async fn frames_roundtrip() {
		let env = Identity::generate("a")
			.seal(Dest::Node("b".into()), 2, vec![1, 2, 3])
			.unwrap();
		let mut buf = Vec::new();
		write_frame(&mut buf, &Frame::Envelope(env.clone())).await.unwrap();
		write_frame(&mut buf, &Frame::Ack { id: MsgId::random() })
			.await
			.unwrap();
		let mut r = buf.as_slice();
		match read_frame(&mut r).await.unwrap() {
			Some(Frame::Envelope(e)) => assert_eq!(e.signed, env.signed),
			other => panic!("{other:?}"),
		}
		assert!(matches!(read_frame(&mut r).await.unwrap(), Some(Frame::Ack { .. })));
		assert!(read_frame(&mut r).await.unwrap().is_none());
	}

	#[test]
	fn unknown_fields_are_ignored() {
		#[derive(Serialize)]
		struct Newer {
			name: String,
			seq: u64,
			extra: Vec<u32>,
		}
		let b = to_cbor(&Newer {
			name: "x".into(),
			seq: 3,
			extra: vec![1],
		})
		.unwrap();
		let old: crate::NodeInfo = from_cbor(&b).unwrap();
		assert_eq!((old.name.as_str(), old.seq), ("x", 3));
	}

	#[test]
	fn ids_are_hex_in_json_and_bytes_in_cbor() {
		let id = MsgId::random();
		assert_eq!(serde_json::to_string(&id).unwrap(), format!("\"{id}\""));
		let back: MsgId = from_cbor(&to_cbor(&id).unwrap()).unwrap();
		assert_eq!(back, id);
		assert!(to_cbor(&id).unwrap().len() < 20, "bytes, not text");
	}
}
