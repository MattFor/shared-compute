//! A link's wire after the Noise handshake: each frame is a 4-byte big-endian length, then the Noise transport
//! messages (65535 bytes at most each) carrying its CBOR. Also the link's measured speed.

use anyhow::{Result, anyhow, bail};
use sc_proto::api::LinkCount;
use sc_proto::codec::from_cbor;
use sc_proto::{Frame, MAX_FRAME};
use snow::StatelessTransportState;
use std::collections::BTreeMap;
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

/// What a dialer sends before its first handshake message (protocol 3). An older node reads it as a length over
/// 1 GB and hangs up; a newer one tells an older dialer from it.
pub(crate) const LINK_MAGIC: [u8; 4] = *b"SCv2";
/// Largest Noise message.
pub(crate) const NOISE_MSG: usize = 65535;
const TAG: usize = 16;
/// Plaintext carried by one Noise message.
pub(crate) const NOISE_CHUNK: usize = NOISE_MSG - TAG;
/// Largest encrypted frame: `MAX_FRAME` of CBOR plus one tag per message.
const MAX_WIRE: usize = MAX_FRAME + TAG * (MAX_FRAME / NOISE_CHUNK + 1);

/// Encrypt one CBOR frame into its wire form (length prefix included); `nonce` counts Noise messages sent.
pub(crate) fn seal_frame(t: &StatelessTransportState, nonce: &mut u64, plain: &[u8]) -> Result<Vec<u8>> {
	let mut out = Vec::with_capacity(4 + plain.len() + TAG * (plain.len() / NOISE_CHUNK + 1));
	out.extend_from_slice(&[0; 4]);
	for c in plain.chunks(NOISE_CHUNK) {
		let at = out.len();
		out.resize(at + c.len() + TAG, 0);
		let n = t.write_message(*nonce, c, &mut out[at..])?;
		out.truncate(at + n);
		*nonce += 1;
	}
	let len = u32::try_from(out.len() - 4)?;
	out[..4].copy_from_slice(&len.to_be_bytes());
	Ok(out)
}

/// Read and decrypt one frame; `Ok(None)` at a clean end of stream. `nonce` counts Noise messages received.
pub(crate) async fn read_sealed<R: AsyncRead + Unpin>(
	r: &mut R,
	t: &StatelessTransportState,
	nonce: &mut u64,
) -> Result<Option<Frame>> {
	Ok(read_sized(r, t, nonce).await?.map(|(f, _)| f))
}

/// [`read_sealed`], with the frame's size on the wire (length prefix included).
pub(crate) async fn read_sized<R: AsyncRead + Unpin>(
	r: &mut R,
	t: &StatelessTransportState,
	nonce: &mut u64,
) -> Result<Option<(Frame, usize)>> {
	let n = match r.read_u32().await {
		Ok(n) => n as usize,
		Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => return Ok(None),
		Err(e) => return Err(e.into()),
	};
	if n == 0 || n > MAX_WIRE {
		bail!("encrypted frame of {n} bytes")
	}
	let mut ct = vec![0u8; n];
	r.read_exact(&mut ct).await?;
	let mut plain = Vec::with_capacity(n);
	let mut buf = vec![0u8; NOISE_MSG];
	for c in ct.chunks(NOISE_MSG) {
		let m = t
			.read_message(*nonce, c, &mut buf)
			.map_err(|_| anyhow!("undecryptable frame"))?;
		*nonce += 1;
		plain.extend_from_slice(&buf[..m]);
	}
	Ok(Some((from_cbor(&plain)?, 4 + n)))
}

/// What a frame on a link carries, for the link's counters.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Tally {
	Beat,
	Heartbeat,
	NodeInfo,
	Chat,
	Job,
	Stash,
	Tunnel,
	Other,
}

impl Tally {
	const ALL: [Tally; 8] = [
		Tally::Beat,
		Tally::Heartbeat,
		Tally::NodeInfo,
		Tally::Chat,
		Tally::Job,
		Tally::Stash,
		Tally::Tunnel,
		Tally::Other,
	];

	fn name(self) -> &'static str {
		match self {
			Tally::Beat => "beat",
			Tally::Heartbeat => "heartbeat",
			Tally::NodeInfo => "node_info",
			Tally::Chat => "chat",
			Tally::Job => "job",
			Tally::Stash => "stash",
			Tally::Tunnel => "tunnel",
			Tally::Other => "other",
		}
	}

	/// An envelope body kind (a relay sees only `SEALED`, which counts as other).
	pub(crate) fn of_kind(k: u16) -> Self {
		use sc_proto::kind;
		match k {
			kind::NODE_INFO => Tally::NodeInfo,
			kind::HEARTBEAT => Tally::Heartbeat,
			kind::CHAT | kind::CHAT_RECEIPT => Tally::Chat,
			kind::JOB => Tally::Job,
			kind::STASH => Tally::Stash,
			kind::TUNNEL => Tally::Tunnel,
			_ => Tally::Other,
		}
	}
}

/// Bytes and frames of each [`Tally`] one way on a link.
#[derive(Default)]
struct Counts([[AtomicU64; 2]; 8]);

impl Counts {
	fn note(&self, t: Tally, bytes: usize) {
		let c = &self.0[t as usize];
		c[0].fetch_add(bytes as u64, Ordering::Relaxed);
		c[1].fetch_add(1, Ordering::Relaxed);
	}

	/// The kinds seen so far, by name.
	fn get(&self) -> BTreeMap<String, LinkCount> {
		Tally::ALL
			.iter()
			.filter_map(|t| {
				let c = &self.0[*t as usize];
				let (bytes, frames) = (c[0].load(Ordering::Relaxed), c[1].load(Ordering::Relaxed));
				(frames > 0).then(|| (t.name().to_string(), LinkCount { bytes, frames }))
			})
			.collect()
	}
}

/// One handshake message: a 4-byte length, then the message.
pub(crate) async fn write_hs<W: AsyncWrite + Unpin>(w: &mut W, msg: &[u8]) -> std::io::Result<()> {
	w.write_u32(msg.len() as u32).await?;
	w.write_all(msg).await?;
	w.flush().await
}

/// Read one handshake message.
pub(crate) async fn read_hs<R: AsyncRead + Unpin>(r: &mut R) -> Result<Vec<u8>> {
	let n = r.read_u32().await? as usize;
	if n > NOISE_MSG {
		bail!("handshake message of {n} bytes")
	}
	let mut b = vec![0u8; n];
	r.read_exact(&mut b).await?;
	Ok(b)
}

/// A throughput measurement older than this is forgotten: the path may have changed, and a link sending little
/// (say, because a low rate made it compress hard) takes no new sample.
pub(crate) const RATE_FRESH: Duration = Duration::from_secs(60);

/// What a link has measured: write throughput while frames were waiting (moving average, with when it was last
/// sampled), the shortest ping round trip (a busy far side only ever adds to it; zero means not yet), and the bytes
/// and frames sent and received by kind.
#[derive(Default)]
pub(crate) struct Stats {
	rate: Mutex<Option<(f64, Instant)>>,
	rtt_ms: AtomicU64,
	sent: Counts,
	received: Counts,
}

impl Stats {
	pub(crate) fn note_sent(&self, t: Tally, bytes: usize) {
		self.sent.note(t, bytes);
	}

	pub(crate) fn note_received(&self, t: Tally, bytes: usize) {
		self.received.note(t, bytes);
	}

	/// Sent and received so far, by kind.
	pub(crate) fn counts(&self) -> (BTreeMap<String, LinkCount>, BTreeMap<String, LinkCount>) {
		(self.sent.get(), self.received.get())
	}

	/// Bytes per second, when sampled within `RATE_FRESH`.
	pub(crate) fn rate(&self) -> Option<f64> {
		let r = *self.rate.lock().unwrap_or_else(|e| e.into_inner());
		r.filter(|(_, t)| t.elapsed() < RATE_FRESH).map(|(v, _)| v)
	}

	pub(crate) fn rtt(&self) -> Option<u32> {
		let v = self.rtt_ms.load(Ordering::Relaxed);
		(v > 0).then(|| v.min(u64::from(u32::MAX)) as u32)
	}

	pub(crate) fn note_rate(&self, sample: f64) {
		let old = self.rate().unwrap_or(sample);
		*self.rate.lock().unwrap_or_else(|e| e.into_inner()) = Some((0.7 * old + 0.3 * sample, Instant::now()));
	}

	pub(crate) fn note_rtt(&self, ms: u64) {
		let ms = ms.max(1);
		if self
			.rtt_ms
			.compare_exchange(0, ms, Ordering::Relaxed, Ordering::Relaxed)
			.is_err()
		{
			self.rtt_ms.fetch_min(ms, Ordering::Relaxed);
		}
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	fn pair() -> (StatelessTransportState, StatelessTransportState) {
		let params: snow::params::NoiseParams = sc_proto::crypto::NOISE_PARAMS.parse().unwrap();
		let k1 = snow::Builder::new(params.clone()).generate_keypair().unwrap();
		let k2 = snow::Builder::new(params.clone()).generate_keypair().unwrap();
		let mut i = snow::Builder::new(params.clone())
			.local_private_key(&k1.private)
			.unwrap()
			.psk(3, &[7; 32])
			.unwrap()
			.build_initiator()
			.unwrap();
		let mut r = snow::Builder::new(params)
			.local_private_key(&k2.private)
			.unwrap()
			.psk(3, &[7; 32])
			.unwrap()
			.build_responder()
			.unwrap();
		let (mut a, mut b) = (vec![0u8; NOISE_MSG], vec![0u8; NOISE_MSG]);
		let n = i.write_message(&[], &mut a).unwrap();
		r.read_message(&a[..n], &mut b).unwrap();
		let n = r.write_message(&[], &mut a).unwrap();
		i.read_message(&a[..n], &mut b).unwrap();
		let n = i.write_message(&[], &mut a).unwrap();
		r.read_message(&a[..n], &mut b).unwrap();
		(
			i.into_stateless_transport_mode().unwrap(),
			r.into_stateless_transport_mode().unwrap(),
		)
	}

	#[test]
	fn rates_go_stale_and_the_shortest_round_trip_stays() {
		let s = Stats::default();
		assert_eq!(s.rate(), None);
		s.note_rate(1e6);
		assert_eq!(s.rate(), Some(1e6));
		if let Some(old) = Instant::now().checked_sub(RATE_FRESH) {
			*s.rate.lock().unwrap() = Some((1e6, old));
			assert_eq!(s.rate(), None, "no backed-up sample for a while");
			s.note_rate(2e6);
			assert_eq!(s.rate(), Some(2e6), "a stale rate does not weigh in");
		}
		s.note_rtt(40);
		s.note_rtt(90);
		assert_eq!(s.rtt(), Some(40));
	}

	#[tokio::test]
	async fn big_frames_split_into_noise_messages() {
		let (i, r) = pair();
		let f = Frame::Close {
			reason: "x".repeat(MAX_FRAME - 64),
		};
		let plain = sc_proto::codec::to_cbor(&f).unwrap();
		let (mut sn, mut rn) = (0, 0);
		let wire = seal_frame(&i, &mut sn, &plain).unwrap();
		assert_eq!(sn, plain.len().div_ceil(NOISE_CHUNK) as u64);
		assert!(
			!wire.windows(64).any(|w| w.iter().all(|&b| b == b'x')),
			"no plaintext on the wire"
		);
		let mut rd = wire.as_slice();
		let Some(Frame::Close { reason }) = read_sealed(&mut rd, &r, &mut rn).await.unwrap() else {
			panic!()
		};
		assert_eq!((reason.len(), rn), (MAX_FRAME - 64, sn));
		let mut bad = seal_frame(&i, &mut sn, &plain).unwrap();
		bad[100] ^= 1;
		assert!(
			read_sealed(&mut bad.as_slice(), &r, &mut rn).await.is_err(),
			"tampering is caught"
		);
	}
}
