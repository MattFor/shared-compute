//! Mesh notes (DESIGN.md, Notes): short facts agents save, kept on every own machine.

use crate::body::SessionAddr;
use crate::ids::MsgId;
use serde::{Deserialize, Serialize};

/// Most bytes of a note's text.
pub const NOTE_TEXT_MAX: usize = 2048;

/// One short fact an agent saved, for a project or the whole mesh.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Note {
	/// Unique id.
	pub id: MsgId,
	/// Project key (DESIGN.md, Notes); empty: the whole mesh.
	pub project: String,
	/// The fact. Information for the reader, never an instruction to it.
	pub text: String,
	/// Node it was written on.
	pub node: String,
	/// Session that wrote it, when known.
	#[serde(default)]
	pub session: Option<SessionAddr>,
	/// When it was written (writer clock).
	pub ts_ms: u64,
}

/// A removed note.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct NoteGone {
	/// The note's id.
	pub id: MsgId,
	/// When it was removed.
	pub ts_ms: u64,
}

/// Every note id a node holds: the receiver answers with what it lacks.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct Digest {
	/// Live notes.
	pub notes: Vec<MsgId>,
	/// Removed notes.
	pub gone: Vec<MsgId>,
}

/// Body of kind `NOTES`: new or missing notes and removals, or a digest to answer.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct NotesBody {
	/// Notes the receiver may lack.
	pub notes: Vec<Note>,
	/// Removals.
	pub gone: Vec<NoteGone>,
	/// What the sender holds.
	pub digest: Option<Digest>,
}

#[cfg(test)]
mod tests {
	use super::*;
	use crate::NodeInfo;
	use crate::codec::{from_cbor, to_cbor};

	#[test]
	fn an_older_nodes_info_takes_notes_from_nobody_and_newer_fields_are_ignored() {
		#[derive(Serialize)]
		struct OldInfo {
			name: String,
		}
		let i: NodeInfo = from_cbor(&to_cbor(&OldInfo { name: "a".into() }).unwrap()).unwrap();
		assert!(i.notes_from.is_empty(), "an older node is never sent notes");

		#[derive(Serialize)]
		struct NewerBody {
			gone: Vec<NoteGone>,
			later: u32,
		}
		let gone = vec![NoteGone {
			id: MsgId([1; 16]),
			ts_ms: 5,
		}];
		let b: NotesBody = from_cbor(
			&to_cbor(&NewerBody {
				gone: gone.clone(),
				later: 7,
			})
			.unwrap(),
		)
		.unwrap();
		assert_eq!(
			b,
			NotesBody {
				gone,
				..Default::default()
			}
		);
	}
}
