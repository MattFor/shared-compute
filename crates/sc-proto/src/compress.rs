//! End-to-end compression of sealed bodies (DESIGN.md, Compression): which codec suits a body and a path, and
//! bounded decompression.

use crate::wire::MAX_FRAME;
use anyhow::{Result, bail};
use serde::{Deserialize, Serialize};
use std::io::{Read, Write};
use std::sync::Mutex;
use std::time::Instant;

/// Bodies smaller than this are never compressed.
pub const MIN_SIZE: usize = 512;
/// Bytes of a body LZ4 tries first to judge whether it compresses at all.
pub const SAMPLE: usize = 4096;
/// A decompressed body may be at most this many times its compressed size.
pub const RATIO_LIMIT: usize = 4096;
const LZ4_ABOVE_BPS: f64 = 40e6;
const BROTLI4_ABOVE_BPS: f64 = 4e6;
const LGWIN: u32 = 22;

/// How a sealed body was compressed.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Codec {
	/// Not compressed.
	#[default]
	None,
	/// LZ4 block with the uncompressed size prepended (`lz4_flex`).
	Lz4,
	/// Brotli at this quality (0-11).
	Brotli(u8),
}

/// Measured brotli speed per quality in input bytes per second (starting guesses, then a moving average).
static BROTLI_BPS: Mutex<[f64; 12]> = Mutex::new([
	400e6, 250e6, 150e6, 110e6, 80e6, 50e6, 35e6, 20e6, 12e6, 8e6, 1e6, 0.5e6,
]);

fn brotli_speeds() -> [f64; 12] {
	*BROTLI_BPS.lock().unwrap_or_else(|e| e.into_inner())
}

/// The codec for `data` under `mode` (`auto`, `off`, `lz4`, `brotli`; anything else is `auto`) on a path whose first
/// hop moves `rate_bps` bytes per second (`None`: not measured yet).
pub fn choose(mode: &str, data: &[u8], rate_bps: Option<f64>) -> Codec {
	if mode == "off" || data.len() < MIN_SIZE {
		return Codec::None;
	}
	let sample = &data[..data.len().min(SAMPLE)];
	let ratio = lz4_flex::block::compress(sample).len() as f64 / sample.len() as f64;
	if ratio > 0.95 {
		return Codec::None;
	}
	match (mode, pick(rate_bps, ratio, &brotli_speeds())) {
		("lz4", _) => Codec::Lz4,
		("brotli", Codec::Brotli(q)) => Codec::Brotli(q),
		("brotli", _) => Codec::Brotli(4),
		(_, c) => c,
	}
}

/// The tier for a path rate, given the sample's LZ4 ratio (compressed / original) and brotli speeds by quality.
/// Below 4 MB/s the highest quality whose speed keeps compressing worth it (`speed >= rate / (1 - ratio)`) wins.
pub fn pick(rate_bps: Option<f64>, ratio: f64, speeds: &[f64; 12]) -> Codec {
	let Some(rate) = rate_bps else { return Codec::Lz4 };
	if rate > LZ4_ABOVE_BPS {
		return Codec::Lz4;
	}
	if rate >= BROTLI4_ABOVE_BPS {
		return Codec::Brotli(4);
	}
	let need = rate / (1.0 - ratio.min(0.95));
	(4..=9u8)
		.rev()
		.find(|&q| speeds[q as usize] >= need)
		.map_or(Codec::Lz4, Codec::Brotli)
}

/// Compress `data` with `codec`; returns the codec actually used (`None` when it would not shrink, `Lz4` when brotli
/// would exceed the ratio a receiver accepts) and the bytes.
pub fn compress(codec: Codec, data: &[u8]) -> (Codec, Vec<u8>) {
	let out = match codec {
		Codec::None => return (Codec::None, data.to_vec()),
		Codec::Lz4 => lz4_flex::block::compress_prepend_size(data),
		Codec::Brotli(q) => {
			let q = q.min(11);
			let t = Instant::now();
			let mut out = Vec::new();
			{
				let mut w = brotli::CompressorWriter::new(&mut out, 4096, u32::from(q), LGWIN);
				if w.write_all(data).is_err() {
					return (Codec::None, data.to_vec());
				}
			}
			let secs = t.elapsed().as_secs_f64();
			if data.len() >= 64 << 10 && secs > 0.0 {
				let mut s = BROTLI_BPS.lock().unwrap_or_else(|e| e.into_inner());
				s[q as usize] = 0.7 * s[q as usize] + 0.3 * (data.len() as f64 / secs);
			}
			if data.len() > out.len().saturating_mul(RATIO_LIMIT) {
				return compress(Codec::Lz4, data);
			}
			out
		}
	};
	if out.len() >= data.len() {
		(Codec::None, data.to_vec())
	} else {
		(codec, out)
	}
}

/// Undo [`compress`], refusing output over `MAX_FRAME` or [`RATIO_LIMIT`] times the input.
pub fn decompress(codec: Codec, data: &[u8]) -> Result<Vec<u8>> {
	let limit = MAX_FRAME.min(data.len().saturating_mul(RATIO_LIMIT));
	match codec {
		Codec::None => Ok(data.to_vec()),
		Codec::Lz4 => {
			let Some((head, rest)) = data.split_first_chunk::<4>() else {
				bail!("short lz4 body")
			};
			let n = u32::from_le_bytes(*head) as usize;
			if n > limit {
				bail!("lz4 body would expand to {n} bytes")
			}
			let mut out = vec![0u8; n];
			match lz4_flex::block::decompress_into(rest, &mut out) {
				Ok(got) if got == n => Ok(out),
				_ => bail!("bad lz4 body"),
			}
		}
		Codec::Brotli(_) => {
			let mut out = Vec::new();
			brotli::Decompressor::new(data, 4096)
				.take(limit as u64 + 1)
				.read_to_end(&mut out)?;
			if out.len() > limit {
				bail!("brotli body expands beyond {limit} bytes")
			}
			Ok(out)
		}
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	fn text(n: usize) -> Vec<u8> {
		let words = [
			"mesh ", "node ", "link ", "prekey ", "seal ", "frame ", "route ", "agent ",
		];
		let mut v = Vec::with_capacity(n);
		let mut x: u32 = 7;
		while v.len() < n {
			x = x.wrapping_mul(1_103_515_245).wrapping_add(12345);
			v.extend_from_slice(words[(x >> 16) as usize % words.len()].as_bytes());
		}
		v.truncate(n);
		v
	}

	fn noise(n: usize) -> Vec<u8> {
		let mut v = vec![0u8; n];
		getrandom::getrandom(&mut v).unwrap();
		v
	}

	#[test]
	fn every_codec_round_trips() {
		let data = text(100_000);
		for c in [Codec::None, Codec::Lz4, Codec::Brotli(4), Codec::Brotli(9)] {
			let (used, z) = compress(c, &data);
			assert_eq!(used, c);
			assert!(c == Codec::None || z.len() < data.len() / 2, "{c:?} shrinks text");
			assert_eq!(decompress(used, &z).unwrap(), data, "{c:?}");
		}
	}

	#[test]
	fn small_or_incompressible_goes_uncompressed_and_off_disables() {
		assert_eq!(choose("auto", &text(100), Some(1e3)), Codec::None);
		assert_eq!(choose("auto", &noise(50_000), Some(1e3)), Codec::None);
		assert_eq!(choose("off", &text(50_000), Some(1e3)), Codec::None);
		assert_eq!(choose("lz4", &text(50_000), Some(1e3)), Codec::Lz4);
		assert!(matches!(choose("brotli", &text(50_000), Some(1e9)), Codec::Brotli(_)));
		assert_eq!(
			compress(Codec::Brotli(9), &noise(5000)).0,
			Codec::None,
			"never larger than the input"
		);
	}

	#[test]
	fn tiers_follow_the_path_rate() {
		let speeds = [0.0, 0.0, 0.0, 0.0, 60e6, 50e6, 35e6, 20e6, 12e6, 8e6, 0.0, 0.0];
		assert_eq!(pick(None, 0.4, &speeds), Codec::Lz4, "not measured yet");
		assert_eq!(pick(Some(100e6), 0.4, &speeds), Codec::Lz4);
		assert_eq!(pick(Some(10e6), 0.4, &speeds), Codec::Brotli(4));
		assert_eq!(
			pick(Some(1e6), 0.4, &speeds),
			Codec::Brotli(9),
			"slow path: best quality"
		);
		assert_eq!(
			pick(Some(3e6), 0.7, &speeds),
			Codec::Brotli(8),
			"q9 would make it later than sending raw"
		);
		assert_eq!(
			pick(Some(3.9e6), 0.95, &speeds),
			Codec::Lz4,
			"barely compressible: even q4 is too slow"
		);
	}

	#[test]
	fn bombs_are_refused() {
		let zeros = vec![0u8; 4 * MAX_FRAME];
		let mut z = Vec::new();
		brotli::CompressorWriter::new(&mut z, 4096, 9, LGWIN)
			.write_all(&zeros)
			.unwrap();
		assert!(decompress(Codec::Brotli(9), &z).is_err(), "over MAX_FRAME");
		let mut lie = (u32::MAX).to_le_bytes().to_vec();
		lie.extend_from_slice(&[0x1f, 0, 1, 0]);
		assert!(decompress(Codec::Lz4, &lie).is_err(), "declared size over the limit");
		let one = compress(Codec::Lz4, &vec![0u8; MAX_FRAME]).1;
		assert!(decompress(Codec::Lz4, &one).is_ok(), "a real 1 MiB body is fine");
		let (used, z) = compress(Codec::Brotli(9), &vec![0u8; MAX_FRAME]);
		assert_eq!(used, Codec::Lz4, "brotli beyond the ratio limit falls back to lz4");
		assert_eq!(decompress(used, &z).unwrap().len(), MAX_FRAME);
	}
}
