//! The local API: newline-delimited JSON over the daemon's unix socket. One `ApiRequest` per line from the
//! client; one or more `ApiResponse` lines back (streams end with `End` or `Error`).

use crate::body::{ChatTarget, NodeInfo, SessionAddr, SessionInfo};
use crate::ids::{JobId, MsgId};
use crate::job::Stream;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

/// A request to the local daemon.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum ApiRequest {
	/// This node: name, key, links, slots, paths.
	Status,
	/// Every known node with its latest info.
	Nodes,
	/// Live sessions (`all`: every node, else this one).
	Sessions {
		/// Every node.
		#[serde(default)]
		all: bool,
		/// Only the nodes of this group (implies `all`).
		#[serde(default)]
		group: Option<String>,
	},
	/// Nodes ranked for these requirements (no job is run).
	Caps {
		/// Requirements.
		#[serde(default)]
		needs: Vec<String>,
		/// Only the nodes of this group.
		#[serde(default)]
		group: Option<String>,
		/// CPUs the job asks for (`RunRequest.cpus`).
		#[serde(default)]
		cpus: Option<u32>,
		/// GPUs the job asks for (`RunRequest.gpus`).
		#[serde(default)]
		gpus: Option<u32>,
	},
	/// Send a chat message.
	Send {
		/// Who it is for.
		target: ChatTarget,
		/// The text.
		text: String,
		/// Sending session.
		#[serde(default)]
		from_session: Option<SessionAddr>,
		/// The message this answers.
		#[serde(default)]
		reply_to: Option<MsgId>,
		/// Absolute paths of files to send with it.
		#[serde(default)]
		attachments: Vec<String>,
		/// Send to every node of this group (one sealed copy each) instead of `target.node`; `target.agent`
		/// still narrows it. `target.node` and `target.session` must be unset.
		#[serde(default)]
		group: Option<String>,
	},
	/// Send files to another node without a message; they land in its received folder. Answers `StashEvent`s,
	/// then `Pushed`.
	Push {
		/// Node.
		node: String,
		/// Absolute paths.
		paths: Vec<String>,
	},
	/// Messages for a session (or for this node when `session` is None).
	Inbox {
		/// Which session.
		#[serde(default)]
		session: Option<SessionAddr>,
		/// Mark them read.
		#[serde(default)]
		ack: bool,
		/// Wait up to this long for a message when there is none.
		#[serde(default)]
		wait_s: Option<u64>,
	},
	/// Announce a session (hooks, `whoami`).
	Register {
		/// The session.
		session: SessionInfo,
		/// What the hook event says the session does now (wake); `None` from `whoami` and older hooks.
		#[serde(default)]
		activity: Option<Activity>,
		/// The tmux pane the session runs in, when known.
		#[serde(default)]
		pane: Option<Pane>,
		/// Set by a hook whose event can show text: answer `Hint` when the pressure hint applies, at most once per
		/// interval for this session and the subagent named here (empty: the session's main thread).
		#[serde(default, skip_serializing_if = "Option::is_none")]
		hint: Option<String>,
		/// A prompt event whose prompt a person typed (not a wake's): the session's count of wakes in a row starts
		/// again (`[wake] unattended`). Only this bit is sent, never the prompt.
		#[serde(default, skip_serializing_if = "std::ops::Not::not")]
		person: bool,
		/// Set by a hook whose event can show text: answer `Registered` with the notes to show (DESIGN.md, Notes).
		#[serde(default, skip_serializing_if = "std::ops::Not::not")]
		notes: bool,
		/// Why a hook found no agent process or pane, for the daemon's debug log: fixed words, never a prompt, body or
		/// environment value.
		#[serde(default, skip_serializing_if = "Option::is_none")]
		reason: Option<String>,
		/// The model the session runs on, when the hook's input names it.
		#[serde(default, skip_serializing_if = "Option::is_none")]
		model: Option<String>,
		/// Background tasks and scheduled prompts the session still has, when a stop hook's input names them.
		#[serde(default)]
		background: u32,
		/// The event shows that the session's model did something: a tool ran, or a turn ended with an answer.
		#[serde(default, skip_serializing_if = "std::ops::Not::not")]
		worked: bool,
	},
	/// A native wake waiter for `session` (DESIGN.md, Agents, Wake): answers `Woken` once the session may be woken
	/// for a message, or `End` when it is replaced, its session ended, wake is off or `wait_s` passed.
	Waiter {
		/// The session (`pid`: its agent process).
		session: SessionInfo,
		/// The hook event that started the waiter.
		activity: Activity,
		/// The tmux pane the session runs in, when known.
		#[serde(default)]
		pane: Option<Pane>,
		/// Longest wait.
		wait_s: u64,
		/// Wall clock (ms) of the hook event that started the waiter: a hook report newer than it keeps its activity.
		#[serde(default)]
		at_ms: u64,
		/// As in `Register`.
		#[serde(default)]
		background: u32,
	},
	/// A waiter found that its agent runs it in the foreground, where it would hold the session: it ends, and native
	/// wake is off for this session (said in the log and in `Status`).
	WaiterForeground {
		/// The session.
		session: SessionInfo,
		/// Wall clock (ms) of the stop event that started the waiter: the session is idle since, unless a hook said
		/// otherwise later.
		#[serde(default)]
		at_ms: u64,
	},
	/// Mark these messages read by `session` (a waiter, once it printed them).
	Ack {
		/// The session.
		session: SessionAddr,
		/// Message ids.
		ids: Vec<MsgId>,
	},
	/// Run a job; answers with a stream of `JobEvent`s.
	Run(RunRequest),
	/// Recent and running jobs.
	Jobs,
	/// What jobs used that ended here or were asked for here; answers `Usage`.
	Usage {
		/// One row for each of these.
		#[serde(default)]
		by: crate::usage::UsageBy,
		/// Only what ended since then (ms).
		#[serde(default)]
		since_ms: u64,
		/// The reports of the other own nodes that are online too.
		#[serde(default)]
		all: bool,
	},
	/// Cancel a job.
	Cancel {
		/// Job.
		job: JobId,
	},
	/// Turn this connection into a raw mesh link after `Ok` (used by `shared-compute link`).
	AttachLink {
		/// The peer name the transport claims.
		claimed: String,
	},
	/// Re-read the config (peers, capabilities, policy) without restarting.
	Reload,
	/// Dial a peer again after an authentication failure stopped it.
	Retry {
		/// Peer name.
		peer: String,
	},
	/// Move files to a node with free space; answers with `StashEvent`s then `Stash`.
	StashPut {
		/// Absolute paths (files or folders).
		paths: Vec<String>,
		/// Holder; default: the eligible node with the most free space.
		#[serde(default)]
		on: Option<String>,
		/// Delete the local copy once the holder has verified every hash.
		#[serde(default)]
		remove_local: bool,
	},
	/// Bring a stashed item back (to its original place unless `to` is given).
	StashGet {
		/// Item id or unique prefix.
		id: String,
		/// Absolute destination folder.
		#[serde(default)]
		to: Option<String>,
		/// Delete it from the holder after it arrived intact.
		#[serde(default)]
		delete_remote: bool,
		/// Kept job results into `to`, outside the job's folder: every file as it was sent, hidden paths and
		/// executable bits included (DESIGN.md, Kept results).
		#[serde(default, skip_serializing_if = "std::ops::Not::not")]
		as_sent: bool,
	},
	/// This node's stashed items.
	StashList,
	/// Listen on `listen` here and carry each connection to `target` on `node`; answers `Ok`, then the
	/// stream stays open as long as the forward runs (closing it stops the forward).
	Forward {
		/// Node at the far end.
		node: String,
		/// `host:port` as seen from that node.
		target: String,
		/// Local `host:port` to listen on (default `127.0.0.1` and the target's port).
		#[serde(default)]
		listen: Option<String>,
	},
	/// Delete a stashed item from its holder (the local record goes too).
	StashRm {
		/// Item id or unique prefix.
		id: String,
	},
	/// Show a notice to the person: on the node where they are (`route` `active`, the default), on every node
	/// that shows notices (`all`), or on one node by name. Answers `Notified`.
	Notify {
		/// The notice (`from_node` and `ts_ms` are filled in by the daemon).
		notice: crate::Notice,
		/// `active`, `all` or a node name.
		#[serde(default)]
		route: Option<String>,
	},
	/// A person typed a prompt in this session (hooks): marks this node active, or the node the ssh connection they
	/// typed over comes from (`client_ip`, matched against peers' `addrs`; an unknown address marks none).
	Touch {
		/// Address the ssh connection comes from, if any.
		#[serde(default)]
		client_ip: Option<String>,
		/// Milliseconds since their last key.
		#[serde(default)]
		age_ms: u64,
	},
	/// Where a notice would go now, and why (for `doctor` and tests).
	Presence,
	/// Recent chat traffic seen by this node (sent from here or delivered here), newest last, for dashboards
	/// that draw who talks to whom across machines.
	Traffic {
		/// Only events at or after this time.
		#[serde(default)]
		since_ms: Option<u64>,
		/// At most this many (newest kept).
		#[serde(default)]
		limit: Option<u32>,
	},
	/// Open an invite into `group` (made with safe defaults when the config has none) for `ttl_s` seconds and
	/// `uses` joiners. Answers `Invited`, then one `Joined` per joiner, then `Error` when the invite expired or
	/// three wrong codes closed it before its last use, then `End`. Closing the connection withdraws the invite.
	Invite {
		/// Group the joiners go into.
		group: String,
		/// How long the invite stays open.
		ttl_s: u64,
		/// How many machines may join with it (1 to 32).
		#[serde(default = "one")]
		uses: u32,
		/// Do not advertise this invite on the local network.
		#[serde(default)]
		no_mdns: bool,
	},
	/// Every group with its rights, limits and members (config peers and the nodes they introduced).
	Groups,
	/// Wait at the hub `at` from now on and keep it in `[hub] at`, once it let this node wait there. Answers `Ok`;
	/// `Status` shows it.
	Hub {
		/// `HOST[:PORT]`.
		at: String,
	},
	/// Bind a TCP listener on `addr` now and keep it in `[listen] tcp`. Answers `Ok`; `Status` shows it.
	Listen {
		/// `host:port`.
		addr: String,
	},
	/// Save a note for the project of `cwd`, or for the whole mesh; answers `NoteSaved`.
	NoteAdd {
		/// The fact.
		text: String,
		/// Folder whose project the note is for; `None`: the whole mesh.
		#[serde(default)]
		cwd: Option<String>,
		/// Writing session.
		#[serde(default)]
		from_session: Option<SessionAddr>,
	},
	/// Notes, newest first; answers `Notes`.
	NoteList {
		/// The notes of this folder's project and the whole mesh's; `None`: the whole mesh's only.
		#[serde(default)]
		cwd: Option<String>,
		/// Every note.
		#[serde(default)]
		all: bool,
		/// Only notes holding every term (case ignored).
		#[serde(default)]
		terms: Vec<String>,
	},
	/// Remove a live note here and on every own machine.
	NoteRm {
		/// Note id or a unique prefix.
		id: String,
	},
	/// How the project of `cwd` differs from each peer this node may open passes with, or from `node`; answers
	/// `Workspace`.
	WorkspaceStatus {
		/// A folder of the project.
		cwd: String,
		/// Only this peer.
		#[serde(default)]
		node: Option<String>,
	},
	/// One pass with `node` (DESIGN.md, Workspaces; sent only by the CLI); answers `Workspace`.
	WorkspaceSync {
		/// A folder of the project.
		cwd: String,
		/// The peer.
		node: String,
		/// Only say what the pass would do.
		#[serde(default)]
		dry_run: bool,
	},
	/// Make or change the mirror of `cwd`'s project with `node` and run its first pass (sent only by the CLI);
	/// answers `Workspace`.
	WorkspaceMirror {
		/// A folder of the project.
		cwd: String,
		/// The peer.
		node: String,
		/// The far folder follows this one.
		#[serde(default)]
		one_way: bool,
		/// The far folder as `~/path`, when not the same path as here.
		#[serde(default)]
		at: Option<String>,
	},
	/// Remove the mirror of `cwd`'s project with `node` (sent only by the CLI).
	WorkspaceUnmirror {
		/// A folder of the project.
		cwd: String,
		/// The peer.
		node: String,
	},
	/// This node's mirrors; answers `Mirrors`.
	Mirrors,
	/// Move this node's live sessions now (`handoff now`); answers `Handoff`.
	Handoff {
		/// Leave the old sessions open.
		#[serde(default)]
		keep: bool,
	},
	/// Hand one session over as planned (`handoff to`); answers `Note`s while it works, then `Handoff`.
	HandoffTo {
		/// The target; this node's own name opens the successor here.
		node: String,
		/// The session.
		session: SessionAddr,
		/// Agent to open; `None`: the session's own.
		agent: Option<String>,
		/// Start fresh from the brief instead of resuming.
		fresh: bool,
		/// What the successor must know, at most `BRIEF_MAX` bytes.
		brief: String,
		/// Bring the folder in step with a workspace pass first, where both nodes allow it.
		sync: bool,
		/// The model to start the agent with; `None`: the old session's, when known.
		#[serde(default, skip_serializing_if = "Option::is_none")]
		model: Option<String>,
		/// Seconds without a sign of life of the target after which it stops; `None`: `[handoff] wait_s`.
		#[serde(default, skip_serializing_if = "Option::is_none")]
		wait_s: Option<u64>,
		/// Leave the old session open.
		#[serde(default)]
		keep: bool,
	},
	/// Leave a session open that was to end after its handover; answers `Ok`.
	HandoffKeep {
		/// The session.
		session: SessionAddr,
	},
	/// Take no new jobs here (`on`), or take them again; running ones go on. Until the daemon restarts.
	Drain {
		/// Whether to drain.
		on: bool,
	},
	/// The output of a detached job from byte `from`; answers `JobLog`s, then `End`. With `follow` it goes on until
	/// the job ends.
	JobLog {
		/// Detached job.
		job: JobId,
		/// First byte.
		from: u64,
		/// Wait for more.
		follow: bool,
	},
	/// Wait up to `wait_s` until each of these detached jobs or arrays ended; answers `JobList` as they are then.
	JobWait {
		/// Ids.
		jobs: Vec<JobId>,
		/// Most seconds.
		wait_s: u64,
	},
	/// The results kept for `RunRequest.cache_s`; answers `JobCache`.
	JobCache,
	/// Remove one of them, or all; answers `JobCache` with what is left.
	JobCacheClear {
		/// The job that made it, or the start of its id.
		job: Option<String>,
	},
	/// Change a job of this node that did not end; answers `JobList` with it as it is then.
	JobSet {
		/// A job or an array.
		job: JobId,
		/// The changes.
		change: JobChange,
	},
	/// Stop the daemon.
	Shutdown,
	/// Stop the daemon but keep the jobs this node asked for that a new daemon can take up; answers `JobList` with
	/// the jobs the stop cancels.
	Restart,
	/// The events of a job a new daemon took up, streamed as `Run` streams them.
	Attach {
		/// Job.
		job: JobId,
	},
}

/// An answer from the local daemon.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ApiResponse {
	/// Done.
	Ok,
	/// A job's artefacts stayed on the executor as this stashed item.
	Kept {
		/// Item.
		entry: crate::StashEntry,
	},
	/// Failed.
	Error {
		/// What went wrong.
		message: String,
	},
	/// `Status`.
	Status(Box<StatusInfo>),
	/// `Nodes`.
	Nodes {
		/// Nodes.
		nodes: Vec<NodeStatus>,
	},
	/// `Sessions`.
	Sessions {
		/// Sessions.
		sessions: Vec<SessionInfo>,
	},
	/// `Inbox`.
	Messages {
		/// Messages, oldest first.
		messages: Vec<InboxItem>,
	},
	/// `Caps`.
	Placement {
		/// Candidates, best first.
		candidates: Vec<Candidate>,
	},
	/// `Send`: the message id.
	Sent {
		/// Id.
		id: MsgId,
	},
	/// One event of a running job.
	Job(JobEvent),
	/// `Run` with `detach`: the daemon has the job.
	Detached {
		/// Its id: the array's when it has items.
		id: JobId,
		/// The id of each item's job, in order; empty for a plain job.
		jobs: Vec<JobId>,
	},
	/// A piece of a detached job's output, stdout and stderr as they came.
	JobLog {
		/// Where `data_b64` begins in the whole output.
		from: u64,
		/// Bytes, base64.
		data_b64: String,
	},
	/// `Usage`.
	Usage {
		/// This node's first.
		reports: Vec<crate::usage::UsageReport>,
		/// Own nodes online that gave none: too old, or too slow.
		#[serde(default)]
		silent: Vec<String>,
	},
	/// `Jobs`.
	JobList {
		/// Jobs.
		jobs: Vec<JobSummary>,
	},
	/// `JobCache`, `JobCacheClear`.
	JobCache {
		/// Newest first.
		results: Vec<CachedResult>,
		/// `jobs.cache_gb`.
		max_gb: u64,
	},
	/// `Notify`: where it went (`fallback` when no node was active and the fallback command ran here).
	Notified {
		/// Node names, or `fallback`.
		shown_on: Vec<String>,
	},
	/// `Presence`: every node's presence and the node a notice would go to.
	PresenceReport {
		/// `(node, presence, online)`.
		nodes: Vec<(String, crate::Presence, bool)>,
		/// The active node, if any.
		active: Option<String>,
	},
	/// `Push`: where the files are on the receiving node.
	Pushed {
		/// Node.
		node: String,
		/// Folder on that node.
		dir: String,
		/// Files.
		files: u64,
	},
	/// `Traffic`.
	Traffic {
		/// Events, oldest first.
		events: Vec<TrafficEvent>,
	},
	/// What a `Handoff` did.
	Handoff {
		/// The node the sessions went to; empty when none could take them.
		target: String,
		/// One entry per session, as the target reported it; empty when it did not answer in time.
		opened: Vec<crate::handoff::Opened>,
		/// Why nothing moved, when nothing did.
		note: String,
		/// What becomes of the old session of a `HandoffTo`, in words; empty otherwise (`Opened::old`).
		#[serde(default, skip_serializing_if = "String::is_empty")]
		old: String,
	},
	/// One event of a stash operation.
	StashEvent(StashEvent),
	/// `StashList`, or the item a `StashPut` made.
	Stash {
		/// Items.
		entries: Vec<crate::StashEntry>,
	},
	/// `Invite`: the code to give the joiner.
	Invited {
		/// `7-crystal-orbit`, or `48213-crystal-orbit-maple@hub.example.org` when the hub leads here too.
		code: String,
		/// This node's TCP listeners (`join --at` takes one, with a real address for an unspecified host).
		listen: Vec<String>,
		/// Why the code does not lead through the hub in `[hub] at`.
		#[serde(default, skip_serializing_if = "Option::is_none")]
		hub_error: Option<String>,
	},
	/// `Invite`: who joined (now a peer in the group).
	Joined {
		/// Node name.
		name: String,
		/// Uses the invite has left.
		#[serde(default)]
		left: u32,
	},
	/// `Groups`.
	Groups {
		/// Groups, in config order.
		groups: Vec<GroupStatus>,
	},
	/// A line for the person on a stream that stays open.
	Note {
		/// The line.
		message: String,
		/// On `Run`: the same job runs now or ended well lately, so `cache_s` would have saved this run.
		#[serde(default, skip_serializing_if = "std::ops::Not::not")]
		hint: bool,
	},
	/// `Waiter`: wake the session with these messages (not yet marked read).
	Woken {
		/// Messages, oldest first.
		messages: Vec<InboxItem>,
		/// One line of this node to print before them (the wake limit held this wake back).
		#[serde(default)]
		note: Option<String>,
	},
	/// `Register` with `hint`: the session is registered, and its hook shows this line (DESIGN.md, Agents, Pressure
	/// hint).
	Hint {
		/// One line of this node's own numbers and a node name.
		line: String,
	},
	/// `Register` with `notes`: the session is registered; its hook shows the line and the notes.
	Registered {
		/// The pressure hint, when `Register.hint` asked and it applies.
		#[serde(default)]
		hint: Option<String>,
		/// Notes for the session, newest first.
		#[serde(default)]
		notes: Vec<crate::Note>,
		/// Workspace hint lines, each shown once (DESIGN.md, Workspaces, Hint).
		#[serde(default)]
		workspace: Vec<String>,
	},
	/// `NoteAdd`.
	NoteSaved {
		/// The note.
		note: crate::Note,
		/// Notes that went to make room (the oldest of its project, or of all).
		#[serde(default)]
		dropped: Vec<crate::Note>,
	},
	/// `NoteList`.
	Notes {
		/// The project key of `cwd` (empty without one).
		project: String,
		/// Notes, newest first.
		notes: Vec<crate::Note>,
	},
	/// `WorkspaceStatus`, `WorkspaceSync`, `WorkspaceMirror`: one report for each peer.
	Workspace {
		/// The reports.
		reports: Vec<crate::WsReport>,
	},
	/// `Mirrors`.
	Mirrors {
		/// This node's mirrors.
		mirrors: Vec<crate::MirrorInfo>,
	},
	/// End of a stream.
	End,
}

/// One event of a stash operation.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "event", rename_all = "snake_case")]
pub enum StashEvent {
	/// Holder chosen.
	Placed {
		/// Node.
		node: String,
		/// Bytes to move.
		bytes: u64,
	},
	/// Progress.
	Progress {
		/// Bytes moved.
		done: u64,
		/// Bytes in all.
		total: u64,
	},
	/// The holder verified every file.
	Stored {
		/// Item id.
		id: String,
	},
	/// The local copy was deleted.
	LocalRemoved {
		/// Bytes freed.
		bytes: u64,
	},
	/// Files are back and verified.
	Fetched {
		/// Where.
		path: String,
	},
	/// Failed; nothing local was deleted.
	Failed {
		/// Why.
		reason: String,
	},
}

/// This node.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct StatusInfo {
	/// Name.
	pub name: String,
	/// Public key (`mldsa87-ed448:...`).
	pub key: String,
	/// Software version.
	pub software: String,
	/// Live links.
	pub links: Vec<LinkStatus>,
	/// Configured peers that have no live link, and why.
	pub down: Vec<LinkStatus>,
	/// Jobs running here.
	pub running_jobs: u32,
	/// Messages waiting in the outbox.
	pub outbox: u32,
	/// Config, state and cache folders.
	pub paths: BTreeMap<String, String>,
	/// PATH used for probes and jobs.
	pub path_env: String,
	/// Addresses the TCP listeners are bound to (with the port the system chose for port 0).
	pub listen: Vec<String>,
	/// The hub this node waits at.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub hub: Option<HubStatus>,
	/// Open invites.
	pub invites: u32,
	/// The pressure hint, when it applies now (DESIGN.md, Agents, Pressure hint).
	#[serde(skip_serializing_if = "Option::is_none")]
	pub hint: Option<String>,
	/// Why this node recently refused a group member's sandboxed job.
	#[serde(skip_serializing_if = "Option::is_none")]
	pub last_group_refusal: Option<String>,
	/// Why this node recently refused a session another own node staged here (handoff).
	#[serde(skip_serializing_if = "Option::is_none")]
	pub last_handoff_refusal: Option<String>,
	/// Live sessions here that were handed over and stay open: to which node, and why they stay.
	#[serde(default, skip_serializing_if = "Vec::is_empty")]
	pub handed_over: Vec<String>,
	/// Why native wake was last found off for a session here (its agent ran the waiter in the foreground).
	#[serde(skip_serializing_if = "Option::is_none")]
	pub wake_off: Option<String>,
	/// Whether non-podman jobs run in per-job cgroups killed through `cgroup.kill`.
	#[serde(default, skip_serializing_if = "std::ops::Not::not")]
	pub cgroup_kills: bool,
	/// `jobs.enforce_mem` is on, and no job scope with a memory controller is available here: it has no effect.
	#[serde(default, skip_serializing_if = "std::ops::Not::not")]
	pub mem_unenforced: bool,
	/// Takes no new jobs (`Drain`).
	#[serde(default, skip_serializing_if = "std::ops::Not::not")]
	pub draining: bool,
	/// Parts of the config that the daemon read again and applies only after a restart.
	#[serde(default, skip_serializing_if = "Vec::is_empty")]
	pub restart_for: Vec<String>,
	/// What went wrong with the daemon itself; absent when nothing did.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub failures: Option<Box<Failures>>,
}

/// What `status` and `doctor` tell of a daemon that failed, or of a part of it.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct Failures {
	/// How the last daemon that ended uncleanly did so, for a week.
	pub crash: Option<Crash>,
	/// Panics that ended only a job, a link or a request of this daemon, or made a part of it start again: the newest.
	pub faults: Vec<String>,
	/// State that did not read: files put aside, and detached jobs left as they are.
	pub damaged: Vec<String>,
}

/// A daemon that ended without being asked to.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct Crash {
	/// When it started.
	pub started_ms: u64,
	/// The last sign of it on disk, or its end when its supervisor saw that.
	pub ended_ms: u64,
	/// Why, as far as anything says so.
	pub why: String,
	/// Jobs it ran or had asked for that no later daemon took up.
	pub lost: Vec<String>,
	/// Unclean ends in a row, each within an hour of the one before.
	pub times: u32,
	/// Its supervisor does not start it again.
	pub gave_up: bool,
}

impl Crash {
	/// Why, how often and what was lost, in words.
	pub fn text(&self) -> String {
		const NAMED: usize = 5;
		let mut s = self.why.clone();
		if self.times > 1 {
			s += &format!("; {} times in a row", self.times);
		}
		if self.gave_up {
			s += "; it ended too often, so nothing started it again";
		}
		if !self.lost.is_empty() {
			let named = self.lost.iter().take(NAMED).cloned().collect::<Vec<_>>().join(", ");
			let more = if self.lost.len() > NAMED { ", …" } else { "" };
			s += &format!("; {} jobs lost: {named}{more}", self.lost.len());
		}
		s
	}
}

/// Whether peers on other networks can reach this node through its hub.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct HubStatus {
	/// `HOST:PORT/ID`: what a peer dials.
	pub addr: String,
	/// It waits there now.
	pub waiting: bool,
	/// Why the last attempt failed.
	#[serde(skip_serializing_if = "Option::is_none")]
	pub error: Option<String>,
}

fn one() -> u32 {
	1
}

/// What a hook event says a session does now (wake).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Activity {
	/// A prompt or tool event: a turn runs.
	Working,
	/// The session started and waits at its prompt.
	Started,
	/// A turn finished: the session waits at its prompt.
	Stopped,
}

/// A tmux pane: the server's socket (the first field of `TMUX`) and the pane (`TMUX_PANE`, `%N`).
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Pane {
	/// Absolute path of the tmux server's socket.
	pub socket: String,
	/// Pane id.
	pub pane: String,
}

impl Pane {
	/// The pane from `TMUX` and `TMUX_PANE` values; `None` unless both look right.
	pub fn from_env(tmux: &str, pane: &str) -> Option<Self> {
		let socket = tmux.split(',').next()?;
		let digits = pane.strip_prefix('%')?;
		let ok = socket.starts_with('/')
			&& socket.len() <= 4096
			&& !socket.chars().any(char::is_control)
			&& !digits.is_empty()
			&& digits.len() <= 9
			&& digits.bytes().all(|b| b.is_ascii_digit());
		ok.then(|| Self {
			socket: socket.into(),
			pane: pane.into(),
		})
	}
}

/// A group as this daemon sees it.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct GroupStatus {
	/// Name.
	pub name: String,
	/// What its peers may do here.
	pub allow: Vec<String>,
	/// What this node may send to its peers.
	pub send: Vec<String>,
	/// Its jobs run sandboxed here.
	pub sandbox: bool,
	/// Its nodes see this node's agent sessions.
	pub share_sessions: bool,
	/// What introduced members may do here (already narrowed to `allow`).
	pub introduced_allow: Vec<String>,
	/// What this node may send to introduced members (already narrowed to `send`).
	pub introduced_send: Vec<String>,
	/// `[[group]] max_jobs` (0: no group limit).
	pub max_jobs: u32,
	/// `[[group]] cpus_per_job` (0: the node's).
	pub cpus_per_job: u32,
	/// `[[group]] max_gpus` (0: no group limit).
	#[serde(default)]
	pub max_gpus: u32,
	/// `[[group]] max_runtime_s` (0: the node's).
	pub max_runtime_s: u64,
	/// `[[group]] files_max_mb` (0: the node's).
	pub files_max_mb: u64,
	/// `[[group]] stash_max_gb` (0: no group limit).
	pub stash_max_gb: u64,
	/// Jobs of this group here now, as its `max_jobs` counts them: by the group each came in with, from when it
	/// takes a group slot (one waiting for a node slot counts) until it ends.
	pub running_jobs: u32,
	/// Its nodes: config peers first, then introduced ones, each by name.
	pub members: Vec<GroupMember>,
}

/// A node of a group.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct GroupMember {
	/// Node name.
	pub name: String,
	/// The peer that introduced it; `None` for a config peer.
	pub introduced_by: Option<String>,
	/// Heard from within the offline window.
	pub online: bool,
	/// A live direct link.
	pub linked: bool,
	/// Hops away, when reachable.
	pub hops: Option<u32>,
	/// What it may do here.
	pub allow: Vec<String>,
	/// What this node may send to it.
	pub send: Vec<String>,
}

/// A link or a configured peer without one.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct LinkStatus {
	/// Peer name.
	pub peer: String,
	/// `dialed` or `accepted`.
	pub direction: String,
	/// Since when (ms).
	pub since_ms: u64,
	/// Last error, when down.
	pub error: Option<String>,
	/// Dialing stopped after an authentication failure.
	pub stopped: bool,
	/// What this node sent on the link since it came up, by kind: `beat`, `heartbeat`, `node_info`, `chat`, `job`,
	/// `stash`, `tunnel`, `other` (pings, acks, requests, and sealed traffic this node only relays). Kinds with no
	/// frame yet are left out.
	pub sent: BTreeMap<String, LinkCount>,
	/// What this node received on the link since it came up, by kind as in `sent`.
	pub received: BTreeMap<String, LinkCount>,
}

/// Frames of one kind on a link, and their bytes as they cross it (encrypted, with each frame's length prefix).
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct LinkCount {
	/// Bytes.
	pub bytes: u64,
	/// Frames.
	pub frames: u64,
}

/// A node as this daemon sees it.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct NodeStatus {
	/// Latest info.
	pub info: NodeInfo,
	/// Heard from within the offline window.
	pub online: bool,
	/// Hops away (0 = this node), when reachable.
	pub hops: Option<u32>,
	/// Last heard (ms).
	pub last_seen_ms: u64,
	/// What this node lets it do here (`message`, `jobs`, `introduce`).
	pub allow: Vec<String>,
	/// What this node may send to it (`jobs`, `store`, `notify`): placement, stash and notices use only nodes
	/// granted here, whatever they advertise.
	pub send: Vec<String>,
	/// How this node reaches it, when known.
	pub path: Option<crate::PathInfo>,
	/// The group it is in here; `None` for this node's own mesh.
	pub group: Option<String>,
	/// The peer that introduced it; `None` for a config peer and for this node.
	pub introduced_by: Option<String>,
}

/// A message in an inbox.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct InboxItem {
	/// Message id (reply with it).
	pub id: MsgId,
	/// Sending node.
	pub from_node: String,
	/// Sending session, if known.
	pub from_session: Option<SessionAddr>,
	/// Text.
	pub text: String,
	/// When it was written.
	pub ts_ms: u64,
	/// The message it answers.
	pub reply_to: Option<MsgId>,
	/// Whether it was already shown to this session.
	pub read: bool,
	/// Files that came with it.
	#[serde(default)]
	pub attachments: Vec<Attachment>,
	/// Set on a message to a handed over session that its node passed on.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub passed_on: Option<crate::PassedOn>,
}

/// A received file, on this machine.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct Attachment {
	/// File name.
	pub name: String,
	/// Absolute local path once it arrived and its hash matched; empty while still arriving or when it failed.
	pub path: String,
	/// Size in bytes.
	pub size: u64,
	/// Why it is missing, when it is.
	pub error: Option<String>,
}

/// One chat message as seen by this node.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct TrafficEvent {
	/// Message id.
	pub id: MsgId,
	/// When it was written.
	pub ts_ms: u64,
	/// `out` (sent from this node) or `in` (delivered to this node).
	pub direction: String,
	/// Sending node.
	pub from_node: String,
	/// Sending session, if known.
	pub from_session: Option<SessionAddr>,
	/// Who it was for.
	pub target: ChatTarget,
	/// Sessions it reached (from receipts for `out`, local matches for `in`).
	pub delivered: Vec<SessionAddr>,
	/// Sessions that have read it.
	pub read: Vec<SessionAddr>,
	/// First 120 characters of the text.
	pub preview: String,
	/// The message it answers.
	pub reply_to: Option<MsgId>,
}

/// A placement candidate.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct Candidate {
	/// Node.
	pub node: String,
	/// Score (higher is better).
	pub score: f64,
	/// Runner capability the job would go through.
	pub runner: Option<String>,
	/// Why it scored as it did, or why it was excluded.
	pub notes: Vec<String>,
	/// False when excluded (shown with `notes` saying why).
	pub eligible: bool,
	/// Excluded only for what passes with time: it is full, short of memory or disk, or drains.
	pub later: bool,
	/// The `tool/...` needs it lacks, when it would take the job with them once a run names it: an agent can install
	/// them there. Only another own node (outside groups).
	#[serde(default, skip_serializing_if = "Vec::is_empty")]
	pub missing: Vec<String>,
}

/// What `shared-compute run` asks for.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct RunRequest {
	/// Absolute root of the files to sync (default: the git top level of `cwd`, else `cwd`).
	pub root: String,
	/// Absolute working directory (inside `root`).
	pub cwd: String,
	/// Command words.
	pub argv: Vec<String>,
	/// Or shell text.
	pub shell: Option<String>,
	/// Requirements.
	pub needs: Vec<String>,
	/// Extra environment.
	pub env: BTreeMap<String, String>,
	/// Globs to bring back even when ignored.
	pub outputs: Vec<String>,
	/// Bring back changed files the manifest listed, hidden ones excepted (default true in the CLI); new or hidden
	/// files come back only when they match `outputs`.
	pub return_changed: bool,
	/// Run on this node only.
	pub on: Option<String>,
	/// Hard time limit.
	pub timeout_s: Option<u64>,
	/// Memory the job needs (placement and the executor check available memory).
	pub mem_mb: Option<u64>,
	/// Disk the job needs beyond its inputs.
	pub disk_mb: Option<u64>,
	/// Run in an empty scratch folder (nothing synced in).
	pub no_inputs: bool,
	/// Keep results on the executor as a stashed item.
	pub keep_remote: bool,
	/// Wait up to this long for a free slot.
	pub queue_s: Option<u64>,
	/// Only show where it would run.
	pub dry_run: bool,
	/// Run in a sandbox: placement keeps only nodes that offer one (`sandbox/...`, or a `sandbox_ok` runner).
	pub sandbox: bool,
	/// Place it only on nodes of this group (`send` still decides which of them may get it).
	pub group: Option<String>,
	/// Never on this node: placement leaves it out with [`ELSEWHERE_NOTE`] (jobs MCP tools start).
	pub elsewhere: bool,
	/// What `jobs` lists in place of the command (`fetch NAME`: a URL may hold a token).
	pub label: Option<String>,
	/// CPUs the job needs (`JobSpec.cpus`).
	pub cpus: Option<u32>,
	/// GPUs the job needs for itself (`JobSpec.gpus`).
	pub gpus: Option<u32>,
	/// The job only reads its workspace (`JobSpec.shared`).
	pub shared: bool,
	/// The daemon owns the job: answers `Detached` at once, and the client may go.
	pub detach: Option<Box<Detach>>,
	/// The same job always gives the same: take its result when one is known that ended with 0 at most this many
	/// seconds ago, follow it while it runs, and keep what this one gives (DESIGN.md, Jobs, Known results).
	#[serde(skip_serializing_if = "Option::is_none")]
	pub cache_s: Option<u64>,
	/// The session that asks, for `usage`; a detached job has `Detach.tell`.
	pub session: Option<Box<SessionAddr>>,
}

/// Seconds a known result counts when the caller names no age.
pub const CACHE_S: u64 = 7 * 86_400;

/// A result kept for `RunRequest.cache_s`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct CachedResult {
	/// The job that made it.
	pub job: String,
	/// Where that ran.
	pub node: String,
	/// The command as `jobs` lists it.
	pub command: String,
	/// When it ended.
	pub ended_ms: u64,
	/// Bytes of output and files.
	pub size: u64,
	/// Files.
	pub files: u64,
}

/// How a detached job runs (DESIGN.md, Jobs, Detached jobs).
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct Detach {
	/// Run it again on a lost node, or on a failure that is not the command's own, at most this often.
	pub retries: u32,
	/// An array: one job for each item, with `SC_ITEM`, `SC_INDEX` and `SC_COUNT` set and `{}` in `argv` and
	/// `outputs` replaced by the item. Empty: one plain job.
	pub items: Vec<String>,
	/// Most jobs of the array at once; 0: as many as the nodes take.
	pub parallel: u32,
	/// The session that gets a message when it ends; `None`: no message.
	pub tell: Option<SessionAddr>,
	/// Seconds without a word from its node after which a job with a retry left runs again elsewhere. `None`:
	/// `jobs.lost_after_s`; 0: at once.
	pub lost_after_s: Option<u64>,
	/// Detached jobs and arrays of this node that must end with exit code 0 before this one starts.
	pub after: Vec<JobId>,
	/// The session gets no message; the job still counts as its own.
	pub quiet: bool,
	/// Places before this node's waiting jobs with a lower one; at most [`PRIORITY_MAX`] either way.
	pub priority: i32,
	/// The command gets `SC_CHECKPOINT`, a folder that the next run finds again, and `SC_RUN` (DESIGN.md, Checkpoints).
	pub checkpoint: bool,
	/// Begin with the checkpoint of this job, which implies `checkpoint`. Not with `items` or `machines`.
	pub checkpoint_from: Option<JobId>,
	/// One job on this many machines of this node's owner at once ([`crate::MACHINES`]), which start together; 0:
	/// every one that fits now. Not with `items`.
	pub machines: Option<u32>,
}

/// Highest `Detach.priority`; the lowest is its negative.
pub const PRIORITY_MAX: i32 = 100;

/// What `JobSet` changes of a job that did not end; `None` leaves it.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct JobChange {
	/// `Detach.retries`.
	pub retries: Option<u32>,
	/// `Detach.lost_after_s`.
	pub lost_after_s: Option<u64>,
	/// `Detach.parallel`.
	pub parallel: Option<u32>,
	/// `Detach.priority`.
	pub priority: Option<i32>,
	/// Seconds its command may run, from its start; 0: the node's own limit.
	pub timeout_s: Option<u64>,
	/// Whether its session gets a message when it ends.
	pub tell: Option<bool>,
	/// With `tell`: the session that gets it from now on. `None`: the one before.
	pub session: Option<SessionAddr>,
}

/// Most items of one array.
pub const ARRAY_MAX: usize = 10_000;

impl RunRequest {
	/// What `jobs` lists for this job: the label, else the command, cut to 80 characters.
	pub fn listed(&self) -> String {
		let full = self
			.label
			.clone()
			.or_else(|| self.shell.clone())
			.unwrap_or_else(|| self.argv.join(" "));
		full.chars().take(80).collect()
	}
}

/// The note placement gives this node for a job with `elsewhere`; a client checks a dry run for it, since a daemon
/// from before `elsewhere` ignores the field.
pub const ELSEWHERE_NOTE: &str = "this node: the job asked to run elsewhere";

/// One event of a job, as the client sees it.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "event", rename_all = "snake_case")]
pub enum JobEvent {
	/// Only for a job with `cache_s`: what becomes of it by another job with the same result.
	Known {
		/// In words.
		message: String,
		/// The node of that job when the events from here on are that job's; `None`: this one runs itself.
		node: Option<String>,
	},
	/// Placement chose a node.
	Placed {
		/// Job id.
		job: JobId,
		/// Node.
		node: String,
		/// Score.
		score: f64,
		/// Runner capability, if any.
		runner: Option<String>,
	},
	/// Sending inputs.
	Syncing {
		/// Files to send.
		files: u64,
		/// Bytes to send.
		bytes: u64,
	},
	/// Started (or a runner stage started).
	Started {
		/// Node.
		node: String,
		/// Runner stage.
		stage: Option<String>,
	},
	/// Output.
	Output {
		/// Stream.
		stream: Stream,
		/// Bytes, base64.
		data_b64: String,
		/// The executor's `JobFrame.seq`, so a client that connects again drops what it printed already (0: none).
		#[serde(default)]
		seq: u32,
	},
	/// Ended; without a code and a signal it was stopped (its time limit).
	Exited {
		/// Exit code.
		code: Option<i32>,
		/// Signal.
		signal: Option<i32>,
		/// Run time.
		ms: u64,
		/// As in `JobMsg::Exited`.
		#[serde(default)]
		cpu_ms: Option<u64>,
		/// As in `JobMsg::Exited`.
		#[serde(default)]
		peak_mb: Option<u64>,
	},
	/// A file came back.
	Artefact {
		/// Path relative to the root.
		path: String,
		/// Size.
		size: u64,
	},
	/// A file did not come back, and why.
	Skipped {
		/// Path.
		path: String,
		/// Why.
		reason: String,
	},
	/// Waiting for a free slot on the executor.
	Queued {
		/// Jobs ahead.
		ahead: u32,
	},
	/// The results stayed on the executor as this stashed item (`keep_remote`).
	Kept {
		/// Item.
		entry: crate::StashEntry,
	},
	/// The job failed outside the command (placement, sync, link loss, rejection).
	Failed {
		/// Why.
		reason: String,
		/// The node or a transfer was lost, so another run may succeed (`Detach.retries`).
		#[serde(default, skip_serializing_if = "std::ops::Not::not")]
		lost: bool,
	},
}

/// A job in `Jobs`.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct JobSummary {
	/// Id.
	pub job: String,
	/// Node that asked.
	pub origin: String,
	/// Node that runs it.
	pub executor: String,
	/// Command, shortened.
	pub command: String,
	/// `running`, `exited`, `failed`, `cancelled`.
	pub state: String,
	/// Exit code.
	pub code: Option<i32>,
	/// Start (ms).
	pub started_ms: u64,
	/// Run time so far.
	pub ms: u64,
	/// A detached job (or a whole array): `jobs log` and `jobs wait` take its id.
	pub detached: bool,
	/// A stop of the daemon that asked for it cancels nothing of it: it goes on, or the next daemon starts it.
	pub stays: bool,
	/// The array it belongs to.
	pub batch: Option<String>,
	/// Its item of the array.
	pub item: Option<String>,
	/// Runs so far (1: the first); 0 for a job that is not detached.
	pub attempt: u32,
	/// Why it failed, or what it waits for.
	pub note: Option<String>,
	/// CPU time its command used, once it ended; of an array, all its jobs that ended. `None`: not known.
	pub cpu_ms: Option<u64>,
	/// The most memory its command had at once; of an array, the highest of its jobs.
	pub peak_mb: Option<u64>,
}

/// What a command used, to go after its run time: `, 41 s CPU, 512 MB`; empty when nothing is known.
pub fn used_text(cpu_ms: Option<u64>, peak_mb: Option<u64>) -> String {
	let cpu = cpu_ms.map(|ms| match ms {
		..10_000 => format!(", {:.1} s CPU", ms as f64 / 1000.0),
		_ => format!(", {} s CPU", ms / 1000),
	});
	let mem = peak_mb.map(|mb| format!(", {mb} MB"));
	cpu.into_iter().chain(mem).collect()
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn what_a_command_used_in_words() {
		assert_eq!(used_text(Some(41_200), Some(512)), ", 41 s CPU, 512 MB");
		assert_eq!(used_text(Some(240), None), ", 0.2 s CPU");
		assert_eq!(used_text(None, None), "");
		// A daemon of the version before says nothing of it.
		let old = r#"{"event":"exited","code":0,"signal":null,"ms":5}"#;
		let now = serde_json::to_string(&JobEvent::Exited {
			code: Some(0),
			signal: None,
			ms: 5,
			cpu_ms: None,
			peak_mb: None,
		});
		assert_eq!(
			serde_json::to_string(&serde_json::from_str::<JobEvent>(old).unwrap()).unwrap(),
			now.unwrap()
		);
	}

	#[test]
	fn jobs_list_the_label_before_the_command() {
		let mut r = RunRequest {
			argv: vec!["curl".into(), "https://example.com/x?token=s3cret".into()],
			..Default::default()
		};
		assert_eq!(r.listed(), "curl https://example.com/x?token=s3cret");
		r.label = Some("fetch x".into());
		assert_eq!(r.listed(), "fetch x");
		r.shell = Some("y".repeat(100));
		r.label = None;
		assert_eq!(r.listed(), "y".repeat(80));
		// An old client's request has no label.
		let old: RunRequest = serde_json::from_str(r#"{"argv":["make"]}"#).unwrap();
		assert_eq!((old.label, old.argv), (None, vec!["make".to_string()]));
	}

	#[test]
	fn requests_are_tagged_json() {
		let r: ApiRequest = serde_json::from_str(r#"{"op":"sessions","all":true}"#).unwrap();
		assert!(matches!(r, ApiRequest::Sessions { all: true, group: None }));
		let r: ApiRequest = serde_json::from_str(r#"{"op":"status"}"#).unwrap();
		assert!(matches!(r, ApiRequest::Status));
		let s = serde_json::to_string(&ApiResponse::Job(JobEvent::Failed {
			reason: "x".into(),
			lost: false,
		}))
		.unwrap();
		assert!(
			s.contains(r#""type":"job""#) && s.contains(r#""event":"failed""#),
			"{s}"
		);
	}
}
