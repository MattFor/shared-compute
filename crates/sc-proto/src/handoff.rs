//! Handoff (DESIGN.md, Agents, Handoff): a node about to shut down opens its live agent sessions again on another
//! own node. The state a new session needs is staged there beforehand; at the signal one small `Go` goes.

use serde::{Deserialize, Serialize};

/// What a session was doing, as its node last saw it. Sent to every candidate target when it changes.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct Staged {
	/// A hash of agent and id: the session's folder name on the target.
	pub key: String,
	/// Adapter name.
	pub agent: String,
	/// The agent's own session id.
	pub id: String,
	/// Name the agent gives it.
	pub name: Option<String>,
	/// Folder it runs in.
	pub cwd: String,
	/// That folder below the source's home folder (`proj/app`), when it is under it.
	pub home_rel: Option<String>,
	/// The tmux session it runs in, when it runs in one.
	pub tmux: Option<String>,
	/// Git commit checked out in the folder.
	pub head: String,
	/// Git branch checked out in the folder.
	pub branch: String,
	/// Length of the uncommitted work's patch; 0: none.
	pub patch_len: u64,
	/// Why the patch is missing although there is uncommitted work (too large, git failed).
	pub patch_note: String,
	/// SHA3-256 of the patch, hex: the target uses a patch only when its bytes have this hash.
	pub patch_hash: String,
	/// Bumped whenever this record changes.
	pub seq: u64,
	/// When the source's daemon started: a `Go` from an earlier run is stale.
	pub boot_ms: u64,
	/// In a record that goes with a `Go`: the bytes of whole lines in the source's transcript then. 0: not known.
	pub transcript_len: u64,
}

/// Which staged file a part belongs to.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StagedFile {
	/// The agent's transcript, appended to.
	Transcript,
	/// The uncommitted work, replaced whole.
	Patch,
}

/// What one moved session became on the target.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct Opened {
	/// The session's key.
	pub key: String,
	/// Where it opened (`tmux:SESSION:WINDOW`), empty when it did not.
	pub at: String,
	/// Why it did not open, or how (resumed, fresh).
	pub note: String,
}

/// A body of kind `HANDOFF`.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "t", rename_all = "snake_case")]
pub enum HandoffMsg {
	/// The record of one session (source to target).
	State(Box<Staged>),
	/// Bytes of a staged file at `offset` (source to target). A patch part at offset 0 starts the file again.
	Part {
		/// The session's key.
		key: String,
		/// Which file.
		file: StagedFile,
		/// Where the bytes go.
		offset: u64,
		/// The bytes.
		#[serde(with = "serde_bytes")]
		data: Vec<u8>,
	},
	/// What the target holds of a session (target to source), after a `State` or a part that did not fit.
	Have {
		/// The session's key.
		key: String,
		/// Bytes of its transcript held.
		transcript: u64,
		/// Whether its folder exists on the target.
		folder: bool,
		/// A part of the patch did not fit: send the whole patch again.
		#[serde(default)]
		patch_lost: bool,
	},
	/// The sessions the source stages now, sent when the list changes, to a target that came back, and every 10
	/// minutes (source to target). The target deletes every other session it holds from that source.
	Keep {
		/// `Staged::boot_ms` of the source's run.
		boot_ms: u64,
		/// Keys of its live sessions.
		keys: Vec<String>,
	},
	/// The source shuts down: open these sessions (source to target).
	Go {
		/// `Staged::boot_ms` of the source's run.
		boot_ms: u64,
		/// When the source sent it.
		at_ms: u64,
		/// Keys of the sessions to open.
		keys: Vec<String>,
	},
	/// What a `Go` did (target to source).
	Done {
		/// One entry per key.
		opened: Vec<Opened>,
	},
}
