//! Invite codes and the join exchange (DESIGN.md, Invite and join).
//!
//! The joiner connects to the inviter's TCP listener and sends [`MAGIC`] (which can never be a Noise length
//! prefix, so the listener tells the two apart), then the code's slot and its SPAKE2 message; the inviter answers
//! with its own. Both derive one ChaCha20-Poly1305 key per direction from the SPAKE2 output and the transcript.
//! The joiner speaks first under that key: with a wrong code the inviter's decryption fails, and neither side has
//! sent anything about itself.

use anyhow::{Context, Result, anyhow, bail};
use chacha20poly1305::aead::{Aead, KeyInit};
use chacha20poly1305::{ChaCha20Poly1305, Key, Nonce};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use spake2::{Ed25519Group, Identity, Password, Spake2};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

/// The first bytes of a join connection.
pub const MAGIC: [u8; 4] = *b"SCJ1";
/// Largest message either side sends (a `Card` carries a 2649-byte key and a 4741-byte signature).
const MAX_MSG: usize = 8192;
const CONTEXT: &[u8] = b"shared-compute invite v1";
/// What a card's signature starts with, so it can never pass for another signed message.
const CARD_CONTEXT: &[u8] = b"shared-compute invite card v1";

/// The words a code is made of: two of them give 16 bits, plenty for a code that is short-lived and allows three wrong
/// guesses in all.
pub const WORDS: [&str; 256] = [
	"acorn", "amber", "anchor", "apple", "arrow", "aspen", "atlas", "autumn", "badge", "bamboo", "banjo", "barley",
	"basil", "beacon", "berry", "birch", "bison", "blossom", "bloom", "bramble", "breeze", "brick", "bridge", "brook",
	"cabin", "cactus", "camel", "candle", "canyon", "carbon", "cedar", "cello", "chalk", "cherry", "cider", "cinder",
	"citrus", "clay", "cliff", "clover", "cobalt", "comet", "copper", "coral", "cotton", "crane", "crater", "crystal",
	"cypress", "daisy", "delta", "desert", "dolphin", "dune", "eagle", "echo", "ember", "emerald", "falcon", "fern",
	"fiddle", "field", "fig", "finch", "fjord", "flame", "flint", "forest", "fossil", "fox", "frost", "galaxy",
	"garden", "garnet", "geyser", "ginger", "glacier", "granite", "grape", "gravel", "harbor", "hazel", "heron",
	"hickory", "honey", "horizon", "iris", "island", "ivory", "ivy", "jade", "jasmine", "jasper", "juniper", "kayak",
	"kelp", "kettle", "kiwi", "lagoon", "lantern", "larch", "lava", "lemon", "lilac", "lily", "linen", "lotus",
	"lunar", "magnet", "mango", "maple", "marble", "meadow", "mesa", "meteor", "mint", "mist", "moss", "nectar",
	"nebula", "nickel", "nutmeg", "oak", "oasis", "ocean", "olive", "onyx", "opal", "orbit", "orchid", "otter", "owl",
	"oyster", "palm", "panda", "paper", "pebble", "pepper", "pine", "planet", "plum", "pollen", "poplar", "prairie",
	"quartz", "quill", "rain", "raven", "reef", "ridge", "river", "robin", "rocket", "rose", "ruby", "saffron", "sage",
	"salmon", "sand", "sapphire", "shell", "sierra", "silver", "slate", "snow", "sparrow", "spruce", "star", "stone",
	"storm", "summit", "sun", "swan", "tango", "thistle", "thunder", "tide", "tiger", "timber", "topaz", "tulip",
	"tundra", "valley", "velvet", "violet", "walnut", "willow", "wind", "winter", "wolf", "yarrow", "zephyr", "acre",
	"alpine", "anvil", "aurora", "axle", "bagel", "ballad", "banner", "beetle", "bell", "blaze", "bolt", "branch",
	"bronze", "cable", "canoe", "cargo", "cascade", "castle", "chime", "cloud", "compass", "cove", "cricket", "dawn",
	"drum", "dusk", "feather", "ferry", "flute", "forge", "galley", "gate", "glow", "harp", "hawk", "hill", "hollow",
	"jungle", "kite", "lake", "lark", "ledge", "lime", "lynx", "mantle", "marsh", "mill", "moon", "nest", "noon",
	"north", "oat", "pearl", "pilot", "pond", "puzzle", "radar", "ripple", "saddle", "sail", "signal", "spark",
	"spiral",
];

/// Words in a code for the local network.
pub const LOCAL_WORDS: usize = 2;
/// Words in a code that strangers can try through a hub.
pub const HUB_WORDS: usize = 3;

/// A new code of `words` words for rendezvous slot `slot`, such as `7-crystal-orbit`.
pub fn new_code(slot: u16, words: usize) -> Result<String> {
	let mut b = vec![0u8; words];
	getrandom::getrandom(&mut b).map_err(|e| anyhow!("no randomness: {e}"))?;
	let words = b.iter().map(|b| WORDS[usize::from(*b)]);
	Ok([slot.to_string().as_str()]
		.into_iter()
		.chain(words)
		.collect::<Vec<_>>()
		.join("-"))
}

/// An invite code as a person types it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Code {
	/// Its number.
	pub slot: u16,
	/// What both sides hash: the number and the words, lowercase and joined by `-`.
	pub secret: String,
	/// How many words it has.
	pub words: usize,
	/// The hub (`HOST:PORT`) that leads to the inviter, after an `@`.
	pub hub: Option<String>,
}

/// Read a code: `7-crystal-orbit`, or `48213-crystal-orbit-maple@hub.example.org`. Spaces work in place of `-`.
pub fn parse_code(s: &str) -> Result<Code> {
	let (code, hub) = match s.split_once('@') {
		Some((code, hub)) => (code, Some(sc_transport::hub::address(hub)?)),
		None => (s, None),
	};
	let lower = code.trim().to_lowercase();
	let mut parts = lower.split(['-', ' ']).filter(|p| !p.is_empty());
	let slot = parts.next().and_then(|p| p.parse::<u16>().ok());
	let words: Vec<&str> = parts.collect();
	match slot {
		Some(slot) if [LOCAL_WORDS, HUB_WORDS].contains(&words.len()) && words.iter().all(|w| WORDS.contains(w)) => {
			Ok(Code {
				slot,
				secret: format!("{slot}-{}", words.join("-")),
				words: words.len(),
				hub,
			})
		}
		_ => bail!("{s:?} is not an invite code like 7-crystal-orbit or 48213-crystal-orbit-maple@hub.example.org"),
	}
}

/// Who one side is, sent only under the key the code confirmed.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Card {
	/// Node name.
	pub name: String,
	/// Identity key.
	#[serde(with = "serde_bytes")]
	pub key: Vec<u8>,
	/// Its TCP listener (`host:port`; an unspecified host means "the address you reached me from"), if it has one.
	pub tcp: Option<String>,
	/// Where it waits at a hub (`HOST:PORT/ID`), if it does. Older versions send none.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub hub: Option<String>,
	/// `key`'s signature over this exchange's transcript, the sender's side, `name` and `key` ([`Card::signed`]):
	/// proof that the sender holds the key. Cards from older versions have none, and are refused.
	#[serde(default, with = "serde_bytes")]
	pub sig: Vec<u8>,
}

/// What a card's signature covers: the exchange, which side sends the card, its name and key.
fn card_message(transcript: &[u8; 32], inviter: bool, name: &str, key: &[u8]) -> Vec<u8> {
	let side: &[u8] = if inviter { b"inviter" } else { b"joiner" };
	let mut m = Vec::new();
	for part in [CARD_CONTEXT, transcript, side, name.as_bytes(), key] {
		m.extend((part.len() as u32).to_be_bytes());
		m.extend(part);
	}
	m
}

impl Card {
	/// `id`'s card for the exchange on `ch`, signed for it and for this side only.
	pub fn signed<S>(id: &sc_proto::Identity, tcp: Option<String>, ch: &Channel<S>) -> Self {
		let key = id.public().as_bytes().to_vec();
		let sig = id.sign(&card_message(&ch.transcript, ch.inviter, &id.name, &key));
		Self {
			name: id.name.clone(),
			key,
			tcp,
			hub: None,
			sig,
		}
	}

	/// The card's key, if it is a v2 key that signed this card for the exchange on `ch` as the other side.
	pub fn proven_key<S>(&self, ch: &Channel<S>) -> Option<sc_proto::PublicKey> {
		let key = sc_proto::PublicKey::from_slice(&self.key)
			.ok()
			.filter(|k| !k.is_legacy())?;
		let m = card_message(&ch.transcript, !ch.inviter, &self.name, &self.key);
		key.verify(&m, &self.sig).ok().map(|_| key)
	}
}

/// One message of the exchange after the PAKE.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Msg {
	/// joiner to inviter: who it is.
	Hello(Card),
	/// inviter to joiner: who it is, and the group the joiner goes into.
	Welcome {
		/// The inviter.
		card: Card,
		/// Group name.
		group: String,
	},
	/// Either way: no, and why (a name already taken).
	Refused {
		/// Why.
		reason: String,
	},
	/// joiner to inviter: it takes the inviter as a peer.
	Confirm,
	/// inviter to joiner: the joiner is saved as a peer.
	Done,
}

/// The codes differ: the inviter could not decrypt the joiner's first message, or says so to the joiner
/// ([`Channel::deny`]).
#[derive(Debug, thiserror::Error)]
#[error("the code does not match")]
pub struct WrongCode;

/// The inviter says it has no open invite with the code's number ([`no_invite`]).
#[derive(Debug, thiserror::Error)]
#[error("the inviter has no open invite with this number")]
pub struct NoInvite;

async fn write_msg<S: AsyncWrite + Unpin>(s: &mut S, b: &[u8]) -> Result<()> {
	let n = u32::try_from(b.len())
		.ok()
		.filter(|n| *n as usize <= MAX_MSG)
		.context("message too long")?;
	s.write_all(&n.to_be_bytes()).await?;
	s.write_all(b).await?;
	s.flush().await?;
	Ok(())
}

async fn read_msg<S: AsyncRead + Unpin>(s: &mut S) -> Result<Vec<u8>> {
	let mut n = [0u8; 4];
	s.read_exact(&mut n).await?;
	let n = u32::from_be_bytes(n) as usize;
	if n > MAX_MSG {
		bail!("message too long")
	}
	let mut b = vec![0u8; n];
	s.read_exact(&mut b).await?;
	Ok(b)
}

/// A connection keyed by a matching code.
pub struct Channel<S> {
	s: S,
	tx: ChaCha20Poly1305,
	rx: ChaCha20Poly1305,
	sent: u64,
	got: u64,
	/// The SPAKE2 transcript's hash, which cards sign.
	transcript: [u8; 32],
	/// This side is the inviter.
	inviter: bool,
}

fn nonce(n: u64) -> Nonce {
	let mut b = [0u8; 12];
	b[4..].copy_from_slice(&n.to_be_bytes());
	b.into()
}

impl<S: AsyncRead + AsyncWrite + Unpin> Channel<S> {
	fn new(s: S, key: &[u8], slot: u16, joiner_msg: &[u8], inviter_msg: &[u8], inviter: bool) -> Result<Self> {
		let mut h = Sha256::new();
		for part in [CONTEXT, &slot.to_be_bytes(), joiner_msg, inviter_msg] {
			h.update((part.len() as u32).to_be_bytes());
			h.update(part);
		}
		let transcript: [u8; 32] = h.finalize().into();
		let hk = hkdf::Hkdf::<Sha256>::new(Some(&transcript), key);
		let mut keys = [[0u8; 32]; 2];
		for (k, info) in keys.iter_mut().zip([&b"joiner to inviter"[..], b"inviter to joiner"]) {
			hk.expand(info, k).map_err(|_| anyhow!("key derivation failed"))?;
		}
		let [j2i, i2j] = keys.map(|k| ChaCha20Poly1305::new(Key::from_slice(&k)));
		let (tx, rx) = if inviter { (i2j, j2i) } else { (j2i, i2j) };
		Ok(Self {
			s,
			tx,
			rx,
			sent: 0,
			got: 0,
			transcript,
			inviter,
		})
	}

	/// Seal and send one message.
	pub async fn send(&mut self, m: &Msg) -> Result<()> {
		let plain = sc_proto::codec::to_cbor(m)?;
		let ct = self
			.tx
			.encrypt(&nonce(self.sent), plain.as_slice())
			.map_err(|_| anyhow!("encryption failed"))?;
		self.sent += 1;
		write_msg(&mut self.s, &ct).await
	}

	/// Tell the joiner its code is wrong: an empty message, in the clear, as the two sides share no key. It says what
	/// hanging up said too, but a joiner can tell it from a lost connection, which it may retry.
	pub async fn deny(&mut self) -> Result<()> {
		write_msg(&mut self.s, &[]).await
	}

	/// The next message. A message that does not decrypt, an empty one included, is a [`WrongCode`] error.
	pub async fn recv(&mut self) -> Result<Msg> {
		let ct = read_msg(&mut self.s).await?;
		let plain = self
			.rx
			.decrypt(&nonce(self.got), ct.as_slice())
			.map_err(|_| WrongCode)?;
		self.got += 1;
		sc_proto::codec::from_cbor(&plain)
	}
}

fn spake(code: &str) -> (Spake2<Ed25519Group>, Vec<u8>) {
	Spake2::<Ed25519Group>::start_symmetric(&Password::new(code.as_bytes()), &Identity::new(CONTEXT))
}

/// The joiner's side: send the magic, the slot and our SPAKE2 message, read the inviter's.
pub async fn join<S: AsyncRead + AsyncWrite + Unpin>(mut s: S, code: &str) -> Result<Channel<S>> {
	let Code { slot, secret: code, .. } = parse_code(code)?;
	let (state, mine) = spake(&code);
	s.write_all(&MAGIC).await?;
	write_msg(&mut s, &[&slot.to_be_bytes()[..], &mine].concat()).await?;
	let theirs = read_msg(&mut s)
		.await
		.context("the inviter hung up: no open invite with this number, or too many machines joining at once")?;
	if theirs.is_empty() {
		return Err(NoInvite.into());
	}
	let key = state
		.finish(&theirs)
		.map_err(|_| anyhow!("the inviter's answer is malformed"))?;
	Channel::new(s, &key, slot, &mine, &theirs, false)
}

/// The inviter's side, from the first byte: `code_for` gives the open code for a slot, or `None` to hang up.
pub async fn accept<S: AsyncRead + AsyncWrite + Unpin>(
	mut s: S,
	code_for: impl FnOnce(u16) -> Option<String>,
) -> Result<Channel<S>> {
	let (slot, theirs) = opening(&mut s).await?;
	let code = code_for(slot).with_context(|| format!("no open invite {slot}"))?;
	answer(s, slot, &theirs, &code).await
}

/// The inviter's side, first part: the magic and the joiner's first message. Returns the slot and the joiner's
/// SPAKE2 message, for [`answer`] once that slot's code is known.
pub async fn opening<S: AsyncRead + Unpin>(s: &mut S) -> Result<(u16, Vec<u8>)> {
	let mut magic = [0u8; 4];
	s.read_exact(&mut magic).await?;
	if magic != MAGIC {
		bail!("not a join")
	}
	let first = read_msg(s).await?;
	let (slot, theirs) = first.split_first_chunk::<2>().context("no slot")?;
	Ok((u16::from_be_bytes(*slot), theirs.to_vec()))
}

/// The inviter's side instead of [`answer`]: there is no open invite with that number.
pub async fn no_invite<S: AsyncWrite + Unpin>(s: &mut S) -> Result<()> {
	write_msg(s, &[]).await
}

/// The inviter's side, second part: answer the joiner's SPAKE2 message `theirs` for `slot` under `code`.
pub async fn answer<S: AsyncRead + AsyncWrite + Unpin>(
	mut s: S,
	slot: u16,
	theirs: &[u8],
	code: &str,
) -> Result<Channel<S>> {
	let (state, mine) = spake(code);
	write_msg(&mut s, &mine).await?;
	let key = state.finish(theirs).map_err(|_| anyhow!("malformed join message"))?;
	Channel::new(s, &key, slot, theirs, &mine, true)
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn codes() {
		let set: std::collections::BTreeSet<&str> = WORDS.iter().copied().collect();
		assert_eq!(set.len(), 256, "the words are distinct");
		assert!(WORDS.iter().all(|w| w.chars().all(|c| c.is_ascii_lowercase())));
		for words in [LOCAL_WORDS, HUB_WORDS] {
			let secret = new_code(7, words).unwrap();
			let c = parse_code(&secret).unwrap();
			let want = Code {
				slot: 7,
				secret,
				words,
				hub: None,
			};
			assert_eq!(c, want);
		}
		assert_eq!(parse_code(" 7 Crystal orbit ").unwrap().secret, "7-crystal-orbit");
		let c = parse_code("48213-Crystal-orbit-maple@Hub.example.org").unwrap();
		assert_eq!((c.slot, c.secret.as_str()), (48213, "48213-crystal-orbit-maple"));
		assert_eq!(c.hub.as_deref(), Some("hub.example.org:7811"));
		for bad in [
			"",
			"7",
			"7-crystal",
			"x-crystal-orbit",
			"7-crystal-orbit-oak-fig",
			"7-crystal-orbit@",
			"7-crystal-orbit@hub/x",
			"@hub.example.org",
			"7-crystal-nope",
			"70000-oak-fig",
		] {
			assert!(parse_code(bad).is_err(), "{bad:?}");
		}
	}

	async fn pair(inviter_code: &'static str, joiner_code: &'static str) -> (Result<Msg>, Result<Msg>) {
		let (a, b) = tokio::io::duplex(1 << 16);
		let inviter = tokio::spawn(async move {
			let mut c = accept(a, |slot| (slot == 7).then(|| inviter_code.to_string())).await?;
			let m = c.recv().await?;
			c.send(&Msg::Done).await?;
			Ok::<_, anyhow::Error>(m)
		});
		let hello = Msg::Hello(Card {
			name: "beta".into(),
			key: vec![9; 2649],
			tcp: None,
			hub: None,
			sig: Vec::new(),
		});
		let mut j = join(b, joiner_code).await.unwrap();
		j.send(&hello).await.unwrap();
		let answer = j.recv().await;
		(inviter.await.unwrap(), answer)
	}

	#[tokio::test]
	async fn matching_codes_talk_and_wrong_ones_learn_nothing() {
		let (got, answer) = pair("7-crystal-orbit", "7-crystal-orbit").await;
		assert!(matches!(got.unwrap(), Msg::Hello(c) if c.name == "beta"));
		assert_eq!(answer.unwrap(), Msg::Done);
		let (got, answer) = pair("7-crystal-orbit", "7-crystal-otter").await;
		assert!(got.unwrap_err().downcast_ref::<WrongCode>().is_some());
		assert!(answer.is_err(), "the inviter hangs up without a word");
		let (a, b) = tokio::io::duplex(1 << 16);
		let none = tokio::spawn(async move { accept(a, |_| None).await.err() });
		assert!(join(b, "8-crystal-orbit").await.is_err(), "no invite in that slot");
		assert!(none.await.unwrap().is_some());
	}

	/// What the inviter says about a code or a number is no lost connection, which a joiner may retry.
	#[tokio::test]
	async fn a_joiner_tells_a_wrong_code_from_a_lost_connection() {
		let (a, b) = tokio::io::duplex(1 << 16);
		let inviter = tokio::spawn(async move {
			let mut c = accept(a, |_| Some("7-crystal-orbit".to_string())).await.unwrap();
			assert!(c.recv().await.unwrap_err().is::<WrongCode>());
			c.deny().await.unwrap();
		});
		let mut j = join(b, "7-crystal-otter").await.unwrap();
		j.send(&Msg::Confirm).await.unwrap();
		assert!(j.recv().await.unwrap_err().is::<WrongCode>());
		inviter.await.unwrap();
		assert!(!j.recv().await.unwrap_err().is::<WrongCode>(), "a lost connection");
		let (mut a, b) = tokio::io::duplex(1 << 16);
		let none = tokio::spawn(async move {
			opening(&mut a).await.unwrap();
			no_invite(&mut a).await.unwrap();
		});
		assert!(join(b, "8-crystal-orbit").await.err().unwrap().is::<NoInvite>());
		none.await.unwrap();
	}

	/// F11. A card proves its key for one exchange and one side only, and the largest `Welcome` fits a message.
	#[tokio::test]
	async fn cards_prove_their_key_for_one_exchange() {
		let (a, b) = tokio::io::duplex(1 << 16);
		let inviter = tokio::spawn(async move { accept(a, |_| Some("7-crystal-orbit".to_string())).await.unwrap() });
		let j = join(b, "7-crystal-orbit").await.unwrap();
		let i = inviter.await.unwrap();
		let (alice, mallory) = (
			sc_proto::Identity::generate("alice"),
			sc_proto::Identity::generate("mallory"),
		);
		let card = Card::signed(
			&alice,
			Some("[ffff:ffff:ffff:ffff:ffff:ffff:ffff:ffff]:65535".into()),
			&j,
		);
		assert_eq!(card.proven_key(&i), Some(alice.public()));
		assert_eq!(card.proven_key(&j), None, "not as the other side");
		let mut forged = card.clone();
		forged.key = mallory.public().as_bytes().to_vec();
		assert_eq!(forged.proven_key(&i), None, "another key");
		let renamed = Card {
			name: "bob".into(),
			..card.clone()
		};
		assert_eq!(renamed.proven_key(&i), None, "another name");
		assert_eq!(
			Card {
				sig: Vec::new(),
				..card.clone()
			}
			.proven_key(&i),
			None,
			"no signature"
		);
		// Another exchange with the same code: the card does not carry over.
		let (a, b) = tokio::io::duplex(1 << 16);
		let inviter = tokio::spawn(async move { accept(a, |_| Some("7-crystal-orbit".to_string())).await.unwrap() });
		let _j2 = join(b, "7-crystal-orbit").await.unwrap();
		assert_eq!(card.proven_key(&inviter.await.unwrap()), None, "replayed");
		let hub = sc_transport::hub::HubAddr {
			at: sc_transport::hub::address(&format!("{}:65535", "h".repeat(200))).unwrap(),
			id: [7; 32],
		};
		let welcome = Msg::Welcome {
			card: Card {
				name: "x".repeat(64),
				hub: Some(hub.to_string()),
				..card
			},
			group: "g".repeat(64),
		};
		assert!(sc_proto::codec::to_cbor(&welcome).unwrap().len() + 16 <= MAX_MSG);
	}
}
