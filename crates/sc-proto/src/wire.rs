//! What a link carries: frames, and the signed envelopes inside them.

use crate::Heartbeat;
use crate::ids::MsgId;
use serde::{Deserialize, Serialize};

/// One unit on a link, CBOR-encoded. On a mesh link it travels encrypted after the Noise handshake: a 4-byte
/// big-endian length, then the Noise transport messages carrying it, split at 65519 plaintext bytes.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum Frame {
	/// Not sent on links since protocol 2 (`Hello` rides in the Noise handshake as [`LinkHello`]).
	Hello(Hello),
	/// Not sent on links since protocol 2 (the Noise handshake authenticates both ends).
	Auth(Auth),
	/// Routed traffic.
	Envelope(Envelope),
	/// Hop-level receipt: the next hop has the envelope with this id.
	Ack {
		/// Envelope id.
		id: MsgId,
	},
	/// Keepalive probe.
	Ping(u64),
	/// Keepalive answer.
	Pong(u64),
	/// The sender closes the link; `reason` is `auth` when it rejected the peer's identity.
	Close {
		/// Why.
		reason: String,
	},
	/// The sender's own heartbeat, unsigned: the link authenticates it, so it speaks only for the link's peer and is
	/// never relayed. Sent only to a peer whose `Hello.features` has [`FEATURE_BEAT`]: an older node cannot read it
	/// and drops the link.
	Beat(Beat),
	/// "Send me the newest `NodeInfo` you hold of this node", answered with that signed envelope (ttl 1) when its
	/// node is in the asker's scope. Sent only to a peer whose `Hello.features` has [`FEATURE_BEAT`].
	Want(String),
}

/// A link beat: the sender's heartbeat as the link's scope sees it.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct Beat {
	/// The sender's clock when it built the beat, so beats and its signed gossip order on one clock.
	pub ts_ms: u64,
	/// What a signed `Heartbeat` from the sender would carry; `seq` is its `NodeInfo.seq` for this scope.
	pub hb: Heartbeat,
}

/// The feature, in `Hello.features` and `NodeInfo.features`, of a node that takes [`Frame::Beat`] and
/// [`Frame::Want`] and an older `NodeInfo` that its own heartbeat vouches for (DESIGN.md, Routing).
pub const FEATURE_BEAT: &str = "beat";
/// In `NodeInfo.features`: this node paces job frames by [`crate::JobMsg::Window`] (DESIGN.md, Jobs, Window).
pub const FEATURE_JOB_WINDOW: &str = "job_window";
/// In `NodeInfo.features`: this node opens a planned handover ([`crate::handoff::HandoffMsg::Plan`]).
pub const FEATURE_HANDOFF_PLAN: &str = "handoff_plan";
/// `NodeInfo.features`: reads `JobMsg::Adjust`.
pub const FEATURE_JOB_ADJUST: &str = "job_adjust";
/// `NodeInfo.features`: runs jobs with `JobSpec.checkpoint` (DESIGN.md, Jobs, Checkpoints).
pub const FEATURE_JOB_CHECKPOINT: &str = "job_checkpoint";
/// `NodeInfo.features`: answers `kind::USAGE`.
pub const FEATURE_USAGE: &str = "usage";
/// `NodeInfo.features`: runs a job with `JobSpec.together`.
pub const FEATURE_JOB_TOGETHER: &str = "job_together";

/// The opening frame of a link.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Hello {
	/// Protocol version (`crate::PROTO`).
	pub proto: u16,
	/// Node name.
	pub name: String,
	/// Node identity key.
	#[serde(with = "serde_bytes")]
	pub key: Vec<u8>,
	/// Fresh random bytes the other side must sign.
	#[serde(with = "serde_bytes")]
	pub nonce: [u8; 32],
	/// Optional features this node supports.
	#[serde(default)]
	pub features: Vec<String>,
	/// Software version string.
	#[serde(default)]
	pub software: String,
}

/// Signature over `AUTH_CONTEXT || peer_nonce || own_key || peer_key`.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Auth {
	/// ed25519 signature.
	#[serde(with = "serde_bytes")]
	pub sig: [u8; 64],
}

/// Domain separation for link authentication signatures.
pub const AUTH_CONTEXT: &[u8] = b"shared-compute auth v1";
/// Domain separation for envelope signatures.
pub const ENV_CONTEXT: &[u8] = b"shared-compute env v2";

/// A signed, routed unit of traffic. Relays never re-encode `signed`; only `ttl` changes on the way.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Envelope {
	/// CBOR encoding of [`Signed`], made once by the origin.
	#[serde(with = "serde_bytes")]
	pub signed: Vec<u8>,
	/// Origin's composite signature over `ENV_CONTEXT || signed`.
	#[serde(with = "serde_bytes")]
	pub sig: Vec<u8>,
	/// Hops left.
	pub ttl: u8,
}

/// The part of an envelope the origin signs.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Signed {
	/// Unique id (dedup, acks).
	pub id: MsgId,
	/// Origin node name.
	pub from: String,
	/// SHA3-256 of the origin's identity key (receivers verify with the key they hold for `from`).
	#[serde(with = "serde_bytes")]
	pub key: [u8; 32],
	/// Destination.
	pub to: Dest,
	/// Origin's clock when signed (re-stamped on every resend).
	pub ts_ms: u64,
	/// Body kind (`kind::*`); relays forward kinds they do not know.
	pub kind: u16,
	/// CBOR-encoded body of that kind.
	#[serde(with = "serde_bytes")]
	pub body: Vec<u8>,
}

/// Where an envelope goes.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum Dest {
	/// One node, by name.
	Node(String),
	/// Every node.
	Broadcast,
}

/// Envelope body kinds.
pub mod kind {
	/// [`crate::NodeInfo`], broadcast on change.
	pub const NODE_INFO: u16 = 1;
	/// [`crate::Chat`].
	pub const CHAT: u16 = 2;
	/// [`crate::ChatReceipt`].
	pub const CHAT_RECEIPT: u16 = 3;
	/// [`crate::JobFrame`].
	pub const JOB: u16 = 4;
	/// [`crate::E2eAck`].
	pub const E2E_ACK: u16 = 5;
	/// [`crate::Heartbeat`], broadcast every gossip interval.
	pub const HEARTBEAT: u16 = 6;
	/// [`crate::StashFrame`].
	pub const STASH: u16 = 7;
	/// [`crate::TunnelFrame`].
	pub const TUNNEL: u16 = 8;
	/// [`crate::Notice`], to the node chosen to show it.
	pub const NOTICE: u16 = 9;
	/// [`crate::PresenceTouch`], broadcast.
	pub const PRESENCE_TOUCH: u16 = 10;
	/// [`crate::NotesBody`], only to nodes whose `NodeInfo.notes_from` names the sender.
	pub const NOTES: u16 = 11;
	/// [`crate::WorkspaceFrame`], only to nodes whose `NodeInfo.workspace_from` names the sender.
	pub const WORKSPACE: u16 = 12;
	/// [`crate::handoff::HandoffMsg`] that stages a session, only to nodes whose `NodeInfo.handoff_from` names the
	/// sender.
	pub const HANDOFF: u16 = 13;
	/// [`crate::handoff::HandoffMsg`] `Go`, what a move sends with it, and `Done`. The sender queues it ahead of every
	/// frame of another kind on the link: only the frame being written and the bytes the transport already took go
	/// first. A relay queues it as any other sealed frame.
	pub const HANDOFF_GO: u16 = 14;
	/// [`crate::usage::UsageMsg`], only between nodes outside groups, to one with [`FEATURE_USAGE`].
	pub const USAGE: u16 = 15;
	/// [`crate::crypto::Sealed`]: a unicast body sealed to the destination's prekey; the real kind is inside.
	pub const SEALED: u16 = 0x8000;
}

/// The payload of each side's identity-bearing Noise handshake message.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct LinkHello {
	/// Who this side is (`nonce` is unused: Noise supplies the freshness).
	pub hello: Hello,
	/// Identity signature over `crate::crypto::noise_bind_message(noise static key, handshake hash, kem)`.
	#[serde(with = "serde_bytes")]
	pub sig: Vec<u8>,
	/// The ML-KEM-1024 ciphertext to the initiator's link key (sent by the responder; both sides sign it).
	#[serde(with = "serde_bytes")]
	pub kem: Vec<u8>,
	/// [`crate::Identity::migration`]: lets a node still holding this one's protocol 2 key pin the new key.
	#[serde(default, with = "serde_bytes")]
	pub migration: Vec<u8>,
}

/// Default hop limit.
pub const DEFAULT_TTL: u8 = 8;
/// An envelope claiming more hops than this is dropped: `ttl` is unsigned, and nobody sends more than
/// [`DEFAULT_TTL`].
pub const MAX_TTL: u8 = 16;
/// Largest frame accepted on a link.
pub const MAX_FRAME: usize = 1 << 20;
/// Blob chunk size for job data.
pub const BLOB_CHUNK: usize = 256 << 10;
/// Envelopes older than this are refused (and seen ids are kept a day longer).
pub const MAX_AGE_MS: u64 = 7 * 24 * 3600 * 1000;
/// Envelopes stamped further in the future than this are refused.
pub const MAX_SKEW_MS: u64 = 5 * 60 * 1000;
