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
	/// In a record that goes with a `Go` or a `Plan`: the bytes of whole lines in the source's transcript then. 0: not
	/// known.
	pub transcript_len: u64,
	/// In a record that goes with a `Plan`: SHA3-256 of those bytes, hex. A transcript of that length with another hash
	/// counts as not held.
	pub transcript_hash: String,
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
	/// The successor's session id: known at once for an agent that takes one, else sent in a second `Done` when its
	/// hooks first report. Empty until then, and for a `Go`.
	#[serde(skip_serializing_if = "String::is_empty")]
	pub id: String,
	/// `Planned::at_ms` of the plan this answers; 0 for a `Go`.
	#[serde(skip_serializing_if = "is_zero")]
	pub at_ms: u64,
	/// It may run there although `at` is empty: the target stopped while it opened it.
	#[serde(skip_serializing_if = "std::ops::Not::not")]
	pub unsure: bool,
	/// The node asked to open it, filled in by the source for its person.
	#[serde(skip_serializing_if = "String::is_empty")]
	pub node: String,
	/// `Planned::model`, when the session was started with it. An older node leaves it empty.
	#[serde(skip_serializing_if = "String::is_empty")]
	pub model: String,
	/// Whether the successor did something, as its hooks say (a tool ran, or a turn ended with an answer): `false`
	/// promises a second `Done` once it did. An older node leaves it out, and so does one that cannot tell.
	#[serde(skip_serializing_if = "Option::is_none")]
	pub begun: Option<bool>,
	/// What becomes of the old session, in words, filled in by the source for its person (`handoff now`).
	#[serde(skip_serializing_if = "String::is_empty")]
	pub old: String,
}

fn is_zero(n: &u64) -> bool {
	*n == 0
}

/// A planned handover of one session (`handoff to NODE`).
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct Planned {
	/// The session's key; its `State` and parts were staged before.
	pub key: String,
	/// `Staged::boot_ms` of the source's run.
	pub boot_ms: u64,
	/// When the source made this plan; with `key`, the plan's identity.
	pub at_ms: u64,
	/// Agent to open; empty: the session's own.
	pub agent: String,
	/// Start a fresh conversation from the record instead of resuming the transcript.
	pub fresh: bool,
	/// What the session that hands over wrote for its successor, at most [`BRIEF_MAX`] bytes.
	pub brief: String,
	/// How the folder got there (`in step at HEAD ab12`, `2 conflicts: ...`, or why no pass ran).
	pub files: String,
	/// Detached jobs of the session that still run or wait, one line each.
	pub jobs: Vec<String>,
	/// The model to start the agent with: a plain name, which the target checks. Empty: that machine's default.
	pub model: String,
	/// The old session ends by itself once the new one works: its record and first prompt say so.
	pub stops: bool,
	/// Why the old session stays open, for the record; empty when it is to end, and from an older source.
	pub stays: String,
}

/// Longest `Planned::brief`, in bytes.
pub const BRIEF_MAX: usize = 64 << 10;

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
		/// `Staged::seq` of the record this answers.
		#[serde(default)]
		seq: u64,
		/// The patch the record names is held whole, or the record names none.
		#[serde(default)]
		patch: bool,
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
	/// Open one session as planned (source to target, once the target's `Have` shows all of its parts). Sent again
	/// until `Done` comes: a target that opened it answers the same again. Only to a node with
	/// [`crate::FEATURE_HANDOFF_PLAN`].
	Plan(Box<Planned>),
	/// What a `Go` or a `Plan` did (target to source).
	Done {
		/// One entry per key.
		opened: Vec<Opened>,
	},
}
