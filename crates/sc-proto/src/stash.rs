//! Stash frames: moving files to a node with free space and back. "origin" owns the files, "holder" keeps them.

use crate::ids::MsgId;
use crate::job::FileEntry;
use serde::{Deserialize, Serialize};

/// One step of a stash conversation, carried in an envelope of kind `STASH`.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct StashFrame {
	/// Stash item.
	pub item: MsgId,
	/// Per-sender sequence number within the item.
	pub seq: u32,
	/// What happens.
	pub msg: StashMsg,
}

/// Stash conversation steps.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum StashMsg {
	/// origin -> holder: keep these files (paths relative to the item, hashes and sizes known up front).
	Offer {
		/// Name for people (the original path's last component).
		name: String,
		/// Files.
		files: Vec<FileEntry>,
		/// Total bytes.
		total: u64,
		/// A drop: files handed to the holder for good (chat attachments, `push`), stored under its received
		/// folder instead of the stash, allowed with `message` up to `files.max_mb`, never fetched back.
		#[serde(default)]
		drop: bool,
		/// The file list goes on in this many `FilesPart`s (0: `files` is all of it); the holder answers once it
		/// has them all.
		#[serde(default)]
		parts: u32,
	},
	/// holder -> origin: send them.
	Accepted,
	/// holder -> origin: refused (policy, space).
	Rejected {
		/// Why.
		reason: String,
	},
	/// Either way: a chunk of a file.
	Blob {
		/// Path relative to the item.
		path: String,
		/// Byte offset.
		offset: u64,
		/// Chunk.
		#[serde(with = "serde_bytes")]
		data: Vec<u8>,
		/// Last chunk of this file.
		last: bool,
	},
	/// holder -> origin: every file arrived and its hash matched (`ok`), or not.
	Stored {
		/// All hashes matched.
		ok: bool,
		/// Entries stored; an origin that sent the list in parts deletes nothing unless this is all of them.
		#[serde(default)]
		files: u64,
	},
	/// origin -> holder: send the item back.
	Fetch,
	/// holder -> origin: these files follow as `Blob`s.
	Files {
		/// Files.
		files: Vec<FileEntry>,
		/// The list goes on in this many `FilesPart`s before the first `Blob`.
		#[serde(default)]
		parts: u32,
	},
	/// Either way, after an `Offer` or `Files` that announced parts: more of its file list, in order.
	FilesPart {
		/// Files.
		files: Vec<FileEntry>,
	},
	/// origin -> holder: delete the item.
	Delete,
	/// holder -> origin: deleted.
	Deleted,
	/// Either way: failed.
	Error {
		/// Why.
		reason: String,
	},
}

/// A stashed item, as the origin records it.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct StashEntry {
	/// Item id.
	pub id: String,
	/// Name for people.
	pub name: String,
	/// Absolute paths it came from.
	pub source: Vec<String>,
	/// Node holding it.
	pub holder: String,
	/// Bytes.
	pub size: u64,
	/// Files.
	pub files: u64,
	/// When stored.
	pub created_ms: u64,
	/// The local copy was removed after the holder verified its copy.
	pub local_removed: bool,
	/// `sending`, `stored`, `failed`.
	pub state: String,
	/// A job's kept results (`keep_remote`): its paths have no top folder, so without a destination `get` puts
	/// them inside `source[0]` (the job's folder) rather than beside it.
	pub kept: bool,
}
