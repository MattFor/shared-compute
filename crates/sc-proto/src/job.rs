//! Job frames: everything between the node that asks for a job and the node that runs it.

use crate::ids::JobId;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

/// One step of a job conversation, carried in an envelope of kind `JOB`.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct JobFrame {
	/// Job.
	pub job: JobId,
	/// Per-sender sequence number within the job (ordering and duplicate detection).
	pub seq: u32,
	/// What happens.
	pub msg: JobMsg,
}

/// How a job's checkpoint goes from one side to the other (DESIGN.md, Jobs, Checkpoints): always with `JobFrame.seq` 0
/// and without custody. The side that lacks it asks, and asks again.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Saved {
	/// executor -> origin: send the `List` of the copy you have.
	Want,
	/// Either way: what copy `n` holds, in parts from 0.
	List {
		/// The copy: 0 from the origin.
		n: u32,
		/// Which part this is.
		part: u32,
		/// Entries.
		files: Vec<FileEntry>,
		/// Another part follows.
		more: bool,
	},
	/// Either way: send these pieces of the contents, in order.
	Ask {
		/// At most [`ASK_PIECES`], and [`ASK_BYTES`] in all.
		pieces: Vec<Piece>,
	},
	/// Either way: what was asked for.
	Data {
		/// SHA-256 of the whole contents.
		#[serde(with = "serde_bytes")]
		hash: Vec<u8>,
		/// Byte offset of `data`.
		offset: u64,
		/// The chunk (at most `BLOB_CHUNK` bytes); empty: the sender does not have these contents.
		#[serde(with = "serde_bytes")]
		data: Vec<u8>,
	},
	/// origin -> executor: copy `n` is in place.
	Kept {
		/// The copy.
		n: u32,
	},
	/// Either way: copy `n` is not taken.
	Refused {
		/// The copy.
		n: u32,
		/// For the job's log; empty: it broke on the way, and the next turn may bring it.
		why: String,
	},
}

/// A piece of contents that [`Saved::Ask`] names.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Piece {
	/// SHA-256 of the whole contents.
	#[serde(with = "serde_bytes")]
	pub hash: Vec<u8>,
	/// From here.
	pub offset: u64,
	/// So many bytes.
	pub len: u64,
}

/// Most pieces, and most bytes, of one [`Saved::Ask`].
pub const ASK_PIECES: usize = 256;
/// See [`ASK_PIECES`].
pub const ASK_BYTES: u64 = 4 << 20;

/// Which `Submit` a question is about.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Sent {
	/// The `NodeInfo.instance` it went to.
	pub to: u64,
	/// Its `JobSpec.ts_ms`. The executor refuses it from its answer on, and takes a later one.
	pub ts_ms: u64,
}

/// Job conversation steps. "origin" asked for the job, "executor" runs it.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum JobMsg {
	/// origin -> executor: run this.
	Submit(JobSpec),
	/// origin -> executor: more of the manifest, after a `Submit` with `manifest_parts`, in order.
	ManifestPart {
		/// Entries.
		files: Vec<FileEntry>,
	},
	/// executor -> origin: accepted; `cached_files` are already in its workspace.
	Accepted {
		/// Files the executor already has.
		cached_files: u64,
	},
	/// executor -> origin: refused (policy, no slot, unmet needs, stale submit).
	Rejected {
		/// Why.
		reason: String,
		/// Whether the reason passes with time (the node is full, short of something or drains), so a later try may
		/// get in. `None`: an older node, which does not say.
		#[serde(default, skip_serializing_if = "Option::is_none")]
		later: Option<bool>,
		/// The answer to a `Window` with `to`: no command of this job ever began here, whichever daemon got it. It may
		/// run again at once, and no run is lost. The other answer to it is `later: Some(false)`.
		#[serde(default)]
		never: bool,
	},
	/// executor -> origin: send these files (paths relative to the root).
	Need {
		/// Paths.
		paths: Vec<String>,
	},
	/// Either way: a chunk of a file (inputs before `Started`, artefacts after `Artefacts`).
	Blob {
		/// Path relative to the root.
		path: String,
		/// Byte offset of `data`.
		offset: u64,
		/// The chunk (at most `BLOB_CHUNK` bytes).
		#[serde(with = "serde_bytes")]
		data: Vec<u8>,
		/// Last chunk of this file.
		last: bool,
	},
	/// origin -> executor: every needed file has been sent.
	InputsDone,
	/// executor -> origin: the command is running.
	Started {
		/// Runner capability id, when the job runs through one.
		runner: Option<String>,
		/// Runner stage running now (`start`, `sync_in`, `run`, `sync_out`).
		stage: Option<String>,
	},
	/// executor -> origin: output.
	Output {
		/// Which stream.
		stream: Stream,
		/// Bytes as written.
		#[serde(with = "serde_bytes")]
		data: Vec<u8>,
	},
	/// executor -> origin: the command ended.
	Exited {
		/// Exit code, if it exited.
		code: Option<i32>,
		/// Signal, if it was killed.
		signal: Option<i32>,
		/// Run time.
		ms: u64,
		/// CPU time of the command and the processes it started; `None`: not known.
		#[serde(default)]
		cpu_ms: Option<u64>,
		/// The most memory they had at once; `None`: not known.
		#[serde(default)]
		peak_mb: Option<u64>,
	},
	/// executor -> origin: these files follow as `Blob`s.
	Artefacts {
		/// Entries (hash and size let the origin check what arrived).
		files: Vec<FileEntry>,
	},
	/// executor -> origin: the artefacts stay here as a stashed item (`keep_remote`).
	Kept {
		/// The item, as the origin should record it.
		entry: crate::StashEntry,
	},
	/// executor -> origin: waiting for a slot (`queue_s`), position in the queue.
	Queued {
		/// Jobs ahead.
		ahead: u32,
	},
	/// executor -> origin: nothing more will come.
	Done,
	/// origin -> executor: stop now.
	Cancel,
	/// Either way: something failed; the job is over.
	Error {
		/// What and where (`sync_in: exit 1`, `no space left`, ...).
		reason: String,
		/// The node or a transfer failed, not the job: another run may succeed (`JobEvent::Failed.lost`). Unset from
		/// an older node.
		#[serde(default)]
		lost: bool,
	},
	/// origin -> executor: every frame up to `seq` reached the job's reader, so the executor may forget them. Sent
	/// only to an executor whose `NodeInfo.job_resume` is set, for a job with `JobSpec.resume`.
	Got {
		/// The executor's `JobFrame.seq`.
		seq: u32,
	},
	/// origin -> executor: a new daemon takes the job up; send every frame after `after` again, in order. Sent only
	/// as `Got` is.
	Resume {
		/// The last `JobFrame.seq` the origin has.
		after: u32,
	},
	/// Either way: the receiver wrote or passed on every frame of this job up to `taken` that reached it, so the
	/// sender may have [`JOB_WINDOW`] after it under way. Sent only for a job with `JobSpec.window`, without custody
	/// and with `JobFrame.seq` 0.
	Window {
		/// The sender's `JobFrame.seq` of the last frame taken (0: none yet).
		taken: u32,
		/// From the origin of a detached job that doubts whether its executor has it. An executor that does not says
		/// whether the job never began there (`Rejected.never`).
		#[serde(default, skip_serializing_if = "Option::is_none")]
		sent: Option<Sent>,
	},
	/// Either way: the checkpoint of a job with `JobSpec.checkpoint`.
	Checkpoint(Saved),
	/// origin -> executor: the job may run `timeout_s` from its start, within this node's own limits. Sent only to a
	/// node with [`crate::FEATURE_JOB_ADJUST`].
	Adjust {
		/// Seconds from the start of the command; 0: the node's own limit.
		timeout_s: u64,
	},
	/// executor -> origin: the answer to `Adjust`, with the limit that holds now.
	Adjusted {
		/// Seconds from the start of the command.
		timeout_s: u64,
	},
	/// executor -> origin: everything but the command is done, and it waits for `Go`. Only for a job with
	/// `JobSpec.together`; said again until `Go` comes.
	Ready {
		/// The address other machines of its network reach this node at; empty: not known.
		host: String,
	},
	/// origin -> executor: every member is ready, start. Sent only to a node with [`crate::FEATURE_JOB_TOGETHER`],
	/// with `JobFrame.seq` 0.
	Go {
		/// The `host` of each member's `Ready`, by rank.
		hosts: Vec<String>,
	},
}

/// The place of a job among those that make up one job on several machines (DESIGN.md, Jobs, Several machines).
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct Together {
	/// The job of rank 0: what a tunnel to its port names.
	pub first: Option<JobId>,
	/// Which of `members` this one is, from 0.
	pub rank: u32,
	/// The node of each member, by rank.
	pub members: Vec<String>,
	/// Seconds the members may take to get ready.
	pub gather_s: u64,
}

/// Fewest and most machines of one job.
pub const MACHINES: (usize, usize) = (2, 64);

/// Most bytes of `Blob`, `Output` and `Artefacts` frames (each its contents and 256 bytes) one side of a job has under
/// way before a `Window` frees more.
pub const JOB_WINDOW: usize = 32 << 20;

/// Output stream.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Stream {
	/// Standard output.
	Stdout,
	/// Standard error.
	Stderr,
}

/// What to run and with which files.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct JobSpec {
	/// Run these words directly (first is the program). Ignored when `shell` is set.
	pub argv: Vec<String>,
	/// Run this text with `sh -c`.
	pub shell: Option<String>,
	/// Requirements (`Requirement` syntax).
	pub needs: Vec<String>,
	/// Extra environment variables (nothing else from the origin is passed).
	pub env: BTreeMap<String, String>,
	/// Stable workspace key from the origin (hash of origin node and absolute root).
	pub workspace: String,
	/// Working directory relative to the root (`/`-separated, empty for the root).
	pub cwd: String,
	/// Every file under the root that is not ignored (only the first part when `manifest_parts` is set).
	pub manifest: Vec<FileEntry>,
	/// The manifest goes on in this many `ManifestPart`s (0: `manifest` is all of it).
	pub manifest_parts: u32,
	/// Globs (relative to the root) sent back even when ignored.
	pub outputs: Vec<String>,
	/// Send back changed non-ignored files (the origin keeps only manifest files that are not hidden, unless they
	/// match `outputs`).
	pub return_changed: bool,
	/// Hard time limit.
	pub timeout_s: Option<u64>,
	/// Memory the job expects to need; the executor refuses when it has less available.
	pub mem_mb: Option<u64>,
	/// Disk the job expects to need beyond its inputs; the executor refuses when it has less free.
	pub disk_mb: Option<u64>,
	/// Run in an empty scratch folder: no manifest, nothing synced in (downloads, generators).
	pub no_inputs: bool,
	/// Keep the artefacts on the executor as a stashed item for the origin instead of sending them back.
	pub keep_remote: bool,
	/// Wait up to this long for a free slot instead of being rejected.
	pub queue_s: Option<u64>,
	/// When the origin made this request (freshness check).
	pub ts_ms: u64,
	/// Run in a sandbox (only the workspace visible, no network unless the executor allows it). Only tightens: the
	/// executing daemon sets it for jobs from group peers whatever the origin sent, and `false` never lifts its
	/// own `jobs.sandbox = "always"`.
	#[serde(default)]
	pub sandbox: bool,
	/// The origin acknowledges this job's frames (`Got`) and may take it up again after a restart (`Resume`): the
	/// executor keeps its frames until then. An older origin leaves it unset.
	pub resume: bool,
	/// CPUs the job asks for, up to the executor's `Slots.cpus_max`; unset: its `cpus_per_job`.
	pub cpus: Option<u32>,
	/// GPUs the job asks for, for itself alone; unset: one, shared as before, when `needs` names a GPU.
	pub gpus: Option<u32>,
	/// The job only reads its workspace: jobs with the same manifest run in one copy of it at the same time.
	pub shared: bool,
	/// No client waits for this job: it outlives its origin's absence (DESIGN.md, Jobs, Detached jobs). Honoured
	/// with `resume`, and never for a group peer.
	pub detached: bool,
	/// Both sides pace `Blob`, `Output` and `Artefacts` frames by `JobMsg::Window`. Set only towards a node with
	/// [`crate::FEATURE_JOB_WINDOW`].
	pub window: bool,
	/// One of several that start at the same moment, each on a node of its own. Set only towards a node with
	/// [`crate::FEATURE_JOB_TOGETHER`]; never for a group peer.
	pub together: Option<Box<Together>>,
	/// The command gets a folder whose contents the origin keeps for the next run, and starts with the origin's copy, of
	/// this many bytes. Sent only to a node with [`crate::FEATURE_JOB_CHECKPOINT`].
	pub checkpoint: Option<u64>,
}

/// CBOR bytes a job or stash frame may take, leaving room for the envelope and seal around it.
pub const FRAME_ROOM: usize = crate::MAX_FRAME - (64 << 10);
/// A file list too big for one frame travels in parts of at most this many bytes of CBOR each.
pub const LIST_PART_BYTES: usize = 512 << 10;
/// Most parts a receiver takes after the first frame (some 200,000 files).
pub const MAX_LIST_PARTS: u32 = 32;

/// `files` cut, in order, into runs of at most `LIST_PART_BYTES` of CBOR each (one run, maybe empty, at least).
pub fn split_list(files: Vec<FileEntry>) -> Vec<Vec<FileEntry>> {
	let (mut parts, mut cur, mut bytes) = (Vec::new(), Vec::new(), 0);
	for f in files {
		let n = crate::codec::to_cbor(&f).map_or(LIST_PART_BYTES, |b| b.len());
		if bytes + n > LIST_PART_BYTES && !cur.is_empty() {
			parts.push(std::mem::take(&mut cur));
			bytes = 0;
		}
		bytes += n;
		cur.push(f);
	}
	parts.push(cur);
	parts
}

/// A file in a manifest.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct FileEntry {
	/// Path relative to the root, `/`-separated.
	pub path: String,
	/// SHA-256 of the contents (zero for symlinks).
	#[serde(with = "serde_bytes")]
	pub hash: Vec<u8>,
	/// Size in bytes.
	pub size: u64,
	/// Unix mode bits (permissions only).
	pub mode: u32,
	/// Symlink target, for a symlink.
	pub link: Option<String>,
}

#[cfg(test)]
mod tests {
	use super::*;
	use crate::api::JobEvent;
	use crate::codec::{from_cbor, to_cbor};

	/// A node one version older sends no `job_resume`, `resume` or Output `seq`: each reads as off.
	#[test]
	fn an_older_nodes_info_spec_and_output_take_up_nothing() {
		#[derive(Serialize)]
		struct Old {
			name: String,
		}
		let i: crate::NodeInfo = from_cbor(&to_cbor(&Old { name: "a".into() }).unwrap()).unwrap();
		assert!(!i.job_resume, "an older node is never sent Got or Resume");
		#[derive(Serialize)]
		struct OldSpec {
			argv: Vec<String>,
		}
		let s: JobSpec = from_cbor(
			&to_cbor(&OldSpec {
				argv: vec!["true".into()],
			})
			.unwrap(),
		)
		.unwrap();
		assert!(!s.resume, "an older origin's job keeps nothing");
		let e: JobEvent = serde_json::from_str(r#"{"event":"output","stream":"stdout","data_b64":""}"#).unwrap();
		assert!(matches!(e, JobEvent::Output { seq: 0, .. }), "{e:?}");
	}
}
