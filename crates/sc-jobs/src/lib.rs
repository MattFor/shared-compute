//! Jobs: where to run (placement), what to send (manifests), how to run (executor with runners, limits and
//! workspaces) and what to bring back (artefacts).
//!
//! The daemon owns the mesh; this crate only sees job frames. Outgoing frames go into a [`FrameTx`] as
//! `(destination node, frame)`; incoming frames are handed to [`Executor::deliver`] or [`Origin::deliver`].
//! A frame addressed to this node's own name is looped back by the daemon.

use sc_proto::{JobFrame, JobMsg};
use sha2::{Digest, Sha256};
use std::path::Path;
use std::sync::{Arc, Mutex, MutexGuard};

mod admit;
mod checkpoint;
mod executor;
pub mod fsx;
mod given_up;
mod gpu;
#[cfg(test)]
mod hostile;
mod keep;
mod known;
mod live;
pub mod manifest;
#[cfg(target_os = "linux")]
#[path = "meter_linux.rs"]
mod meter;
#[cfg(not(target_os = "linux"))]
#[path = "meter_none.rs"]
mod meter;
mod origin;
mod past;
mod place;
mod resume;
mod run;
mod sandbox;
#[cfg(test)]
mod tests;
mod together;

pub use admit::Reading;
pub use executor::{Executor, LocalLocks, Refusal, SUBMIT_MAX_AGE_MS, SpentFn};
pub use given_up::CANCEL_GIVEN_UP;
pub use keep::{end_others, keep, kept_jobs};
pub use origin::{Extra, Files, InUse, KeptRules, Mark, Member, NotNow, Origin, Unstarted, WAKE_WAIT};
pub use place::{best_runner, place, place_with, shortage};
pub use run::OUTPUT_CHUNK;
pub use sandbox::{cleanup_leftover_containers, node_tag};
pub use together::{Gather, Held, Ways};

/// What a job's command and the processes it started used, as far as it is known.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Usage {
	/// CPU time.
	pub cpu_ms: Option<u64>,
	/// Most memory at once.
	pub peak_mb: Option<u64>,
}

/// Why a job that needs root is refused.
pub(crate) const NO_ROOT: &str = "a sandboxed job or one of a group's node gets no root";

/// Why a node that drains refuses a job.
pub(crate) const DRAINING: &str = "this node takes no new jobs (draining)";

/// Why a group job is refused when this node never sandboxes jobs.
pub const GROUP_SANDBOX_REFUSAL: &str = "this job comes from a group member, so this group's jobs must run in a sandbox; the refusing node has [jobs] sandbox = \"never\". Set [jobs] sandbox = \"group\" or this group's sandbox = false there.";

pub(crate) fn job_msg_name(msg: &JobMsg) -> &'static str {
	match msg {
		JobMsg::Submit(_) => "Submit",
		JobMsg::ManifestPart { .. } => "ManifestPart",
		JobMsg::Accepted { .. } => "Accepted",
		JobMsg::Rejected { .. } => "Rejected",
		JobMsg::Need { .. } => "Need",
		JobMsg::Blob { .. } => "Blob",
		JobMsg::InputsDone => "InputsDone",
		JobMsg::Started { .. } => "Started",
		JobMsg::Output { .. } => "Output",
		JobMsg::Exited { .. } => "Exited",
		JobMsg::Artefacts { .. } => "Artefacts",
		JobMsg::Kept { .. } => "Kept",
		JobMsg::Queued { .. } => "Queued",
		JobMsg::Done => "Done",
		JobMsg::Cancel => "Cancel",
		JobMsg::Error { .. } => "Error",
		JobMsg::Got { .. } => "Got",
		JobMsg::Resume { .. } => "Resume",
		JobMsg::Window { .. } => "Window",
		JobMsg::Adjust { .. } => "Adjust",
		JobMsg::Adjusted { .. } => "Adjusted",
		JobMsg::Ready { .. } => "Ready",
		JobMsg::Go { .. } => "Go",
		JobMsg::Checkpoint(_) => "Checkpoint",
	}
}

/// Why a job failed when a node or a transfer failed, not the job: another run may succeed (`JobEvent::Failed.lost`).
#[derive(Debug)]
pub(crate) struct Lost(pub String);

impl std::fmt::Display for Lost {
	fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
		f.write_str(&self.0)
	}
}

impl std::error::Error for Lost {}

/// What an executor answers a `Resume` for a job it does not hold for the asking node: the same whether the job is
/// another node's, ended, or never ran here, so the answer says nothing about other nodes' jobs.
pub fn not_held(job: sc_proto::JobId) -> String {
	format!(
		"job {} is not held for you here: it ended, or never ran here; run it again",
		job.short()
	)
}

/// Outgoing job frames: `(destination node, frame)`.
pub type FrameTx = sc_proto::lanes::FrameTx<JobFrame>;

/// Whether a node is reachable now (the daemon answers from the mesh's routing table).
pub type Reachable = Arc<dyn Fn(&str) -> bool + Send + Sync>;

/// Stable workspace key for a root on an origin node (hex of SHA-256 of `origin` and the absolute root).
pub fn workspace_key(origin: &str, root: &Path) -> String {
	let mut h = Sha256::new();
	h.update(origin.as_bytes());
	h.update([0]);
	h.update(root.as_os_str().as_encoded_bytes());
	hex::encode(h.finalize())
}

/// `{name}` for runners: short, unique to the origin's workspace (or the job, without one), safe as a folder name.
fn slug(origin: &str, workspace: &str, job: sc_proto::JobId) -> String {
	let key = if workspace.is_empty() {
		job.to_string()
	} else {
		workspace.to_string()
	};
	let h = Sha256::digest(format!("{origin}/{key}"));
	format!("sc-{}", &hex::encode(h)[..16])
}

/// The command for `jobs` listings, cut to 80 characters.
fn short_command(argv: &[String], shell: Option<&str>) -> String {
	let full = shell.map_or_else(|| argv.join(" "), str::to_string);
	let mut s: String = full.chars().take(80).collect();
	if s.len() < full.len() {
		s.push_str("...");
	}
	s
}

/// `outputs` globs, `*` stopping at `/` (`**` crosses folders).
fn outputs_globs(globs: &[String]) -> anyhow::Result<globset::GlobSet> {
	let mut b = globset::GlobSetBuilder::new();
	for g in globs {
		// Escapes on every OS (globset reads `\` as a separator on Windows by default); paths use `/`.
		b.add(
			globset::GlobBuilder::new(g)
				.literal_separator(true)
				.backslash_escape(true)
				.build()?,
		);
	}
	Ok(b.build()?)
}

/// A lock that survives a panic in another holder.
fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
	m.lock().unwrap_or_else(|e| e.into_inner())
}
