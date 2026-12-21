//! Workspaces (DESIGN.md, Workspaces): one project's folder on two own nodes, compared and brought in step.
//! "here" opens a pass and decides; "far" serves its folder.

use crate::ids::MsgId;
use crate::job::FileEntry;
use serde::{Deserialize, Serialize};

/// What a path holds: its content hash, or its link target (a link's hash is zero).
#[derive(Clone, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(default)]
pub struct Have {
	/// SHA-256 of the contents.
	#[serde(with = "serde_bytes")]
	pub hash: Vec<u8>,
	/// Symlink target.
	pub link: Option<String>,
}

impl Have {
	/// What manifest entry `e` holds.
	pub fn of(e: &FileEntry) -> Self {
		Self {
			hash: e.hash.clone(),
			link: e.link.clone(),
		}
	}
}

/// One step of a pass, carried in an envelope of kind `WORKSPACE`.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct WorkspaceFrame {
	/// The pass, chosen by the node that opened it.
	pub pass: MsgId,
	/// What happens.
	pub msg: WsMsg,
}

/// Pass steps.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum WsMsg {
	/// here -> far: open the far folder of project `key` at `path` (`~/rel`).
	Open {
		/// Project key (DESIGN.md, Notes).
		key: String,
		/// The folder, from the far home folder.
		path: String,
		/// The far folder follows this one.
		#[serde(default)]
		one_way: bool,
		/// The folder here, from this node's home folder: names the base the far node keeps for its own passes.
		#[serde(default)]
		from_path: String,
	},
	/// far -> here: its manifest, after its caps.
	Files {
		/// Entries (the first part).
		files: Vec<FileEntry>,
		/// `FilesPart`s that follow.
		#[serde(default)]
		parts: u32,
		/// Paths its caps left out.
		#[serde(default)]
		skipped: Vec<String>,
		/// Its git commit, when the folder is a work tree.
		#[serde(default)]
		head: Option<String>,
	},
	/// far -> here: more of the manifest.
	FilesPart {
		/// Entries.
		files: Vec<FileEntry>,
	},
	/// here -> far: send these files as they are now.
	Get {
		/// Paths.
		paths: Vec<String>,
	},
	/// Either way: a chunk of a file.
	Blob {
		/// Path.
		path: String,
		/// Byte offset.
		offset: u64,
		/// Chunk.
		#[serde(with = "serde_bytes")]
		data: Vec<u8>,
		/// Last chunk of this file.
		last: bool,
	},
	/// here -> far: write `entry` (its blobs follow for a file) where the path holds `expect` now.
	Put {
		/// The file.
		entry: FileEntry,
		/// What the path must hold now; `None`: nothing.
		expect: Option<Have>,
		/// Keep what is there under this name (a conflict).
		#[serde(default)]
		keep_as: Option<String>,
		/// Move what is there into the bin first. Always sent as true: only an older far node reads it.
		#[serde(default)]
		bin: bool,
	},
	/// here -> far: move the path into the bin where it holds `expect` now.
	Remove {
		/// Path.
		path: String,
		/// What it must hold.
		expect: Have,
	},
	/// far -> here: a `Put` or `Remove` is done, or a `Get` path cannot be sent.
	Done {
		/// Path.
		path: String,
		/// Why not, when it failed.
		#[serde(default)]
		error: Option<String>,
	},
	/// far -> here: the pass ends.
	Refused {
		/// Why.
		reason: String,
	},
	/// here -> far: the pass ends.
	Close,
}

/// How a project's folder here and on one node differ, or what a pass did (local API).
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct WsReport {
	/// The far node.
	pub node: String,
	/// Project key.
	pub project: String,
	/// The folder here.
	pub root: String,
	/// The far folder (`~/rel`).
	pub far: String,
	/// Files to copy (or copied) from the far node.
	pub pull: Vec<String>,
	/// Files to copy (or copied) to it.
	pub push: Vec<String>,
	/// Files to move (or moved) into this node's bin.
	pub remove_here: Vec<String>,
	/// Files to move (or moved) into the far bin.
	pub remove_there: Vec<String>,
	/// Files changed on both sides.
	pub conflicts: Vec<String>,
	/// Conflict copies in this folder, until a person deletes them.
	pub copies: Vec<String>,
	/// Paths left alone, each with the reason.
	pub skipped: Vec<String>,
	/// Operations that did not complete, each with the reason; the next pass decides again.
	pub failed: Vec<String>,
	/// This folder's git commit.
	pub here_head: Option<String>,
	/// The far folder's git commit.
	pub far_head: Option<String>,
	/// A pass ran (`false`: a status or a dry run).
	pub done: bool,
	/// One way: the far folder follows this one.
	pub one_way: bool,
	/// Why there is no answer.
	pub error: Option<String>,
	/// Conflicts this pass kept both versions of.
	pub kept: u32,
}

impl WsReport {
	/// Whether the folders differ: files, or commits.
	pub fn differs(&self) -> bool {
		!(self.pull.is_empty()
			&& self.push.is_empty()
			&& self.remove_here.is_empty()
			&& self.remove_there.is_empty()
			&& self.conflicts.is_empty())
			|| (self.here_head.is_some() && self.far_head.is_some() && self.here_head != self.far_head)
	}
}

/// A mirror and its last pass (local API).
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct MirrorInfo {
	/// The far node.
	pub node: String,
	/// Project key.
	pub project: String,
	/// The folder here.
	pub root: String,
	/// The far folder (`~/rel`).
	pub far: String,
	/// The far folder follows this one.
	pub one_way: bool,
	/// When it was made (ms).
	pub created_ms: u64,
	/// When its last pass ended (ms; 0: none yet).
	pub last_ms: u64,
	/// What its last pass did, or why it failed.
	pub last: String,
	/// Its last pass did all it planned.
	pub ok: bool,
}

#[cfg(test)]
mod tests {
	use super::*;
	use crate::codec::{from_cbor, to_cbor};

	#[test]
	fn an_older_nodes_info_serves_no_workspace_and_newer_fields_are_ignored() {
		#[derive(Serialize)]
		struct OldInfo {
			name: String,
		}
		let i: crate::NodeInfo = from_cbor(&to_cbor(&OldInfo { name: "a".into() }).unwrap()).unwrap();
		assert!(i.workspace_from.is_empty(), "an older node is never sent kind 12");

		#[derive(Serialize)]
		struct NewerHave {
			hash: serde_bytes::ByteBuf,
			later: u32,
		}
		let h: Have = from_cbor(
			&to_cbor(&NewerHave {
				hash: serde_bytes::ByteBuf::from(vec![7; 32]),
				later: 1,
			})
			.unwrap(),
		)
		.unwrap();
		assert_eq!(
			h,
			Have {
				hash: vec![7; 32],
				link: None
			}
		);
	}
}
