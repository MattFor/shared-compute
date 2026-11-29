//! Tunnel frames: a TCP connection carried across the mesh to a target the far node allows.

use crate::ids::MsgId;
use serde::{Deserialize, Serialize};

/// One step of a tunnelled connection, carried in an envelope of kind `TUNNEL`.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct TunnelFrame {
	/// The connection.
	pub conn: MsgId,
	/// Per-sender sequence number within the connection.
	pub seq: u32,
	/// What happens.
	pub msg: TunnelMsg,
}

/// Tunnel steps. "client" listens locally, "server" connects to the target.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum TunnelMsg {
	/// client -> server: connect to `target` (`host:port`, must be in the server's `tunnel.allow`).
	Open {
		/// Target address on the server side.
		target: String,
	},
	/// server -> client: connected.
	Opened,
	/// Either way: bytes.
	Data(#[serde(with = "serde_bytes")] Vec<u8>),
	/// Either way: this side closed its write half.
	Close,
	/// Either way: failed or refused.
	Error {
		/// Why.
		reason: String,
	},
}
