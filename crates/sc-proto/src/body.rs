//! Envelope bodies other than job frames: node gossip, chat, receipts and acks.

use crate::ids::MsgId;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

/// What a node offers and how it is doing. Broadcast when it changes.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct NodeInfo {
	/// Node name.
	pub name: String,
	/// Identity key.
	#[serde(with = "serde_bytes")]
	pub key: Vec<u8>,
	/// Software version string.
	pub software: String,
	/// Protocol version.
	pub proto: u16,
	/// Increases with every change; receivers keep the highest.
	pub seq: u64,
	/// When this was built (origin clock).
	pub ts_ms: u64,
	/// `linux`, `android`, `macos`, `windows`, ...
	pub os: String,
	/// `x86_64`, `aarch64`, ...
	pub arch: String,
	/// Host name as the OS reports it.
	pub hostname: String,
	/// Everything this node offers.
	pub caps: Vec<Capability>,
	/// Load when built (the heartbeat carries fresher values).
	pub load: Load,
	/// Job slots.
	pub slots: Slots,
	/// Names of nodes this one has a live link to.
	pub links: Vec<String>,
	/// Nodes this one vouches for; honoured only from peers allowed to `introduce`.
	pub peers: Vec<PeerRef>,
	/// Who may run jobs here: node names, or `*` for every node allowed `jobs`.
	pub accepts_jobs_from: Vec<String>,
	/// Whether this node refuses group-sandboxed jobs from this scope; `None` for old nodes or the owner's mesh.
	pub group_jobs_refused: Option<bool>,
	/// Whether placement may pick this node without `--on`.
	pub auto_place: bool,
	/// Who may stash files here: node names, or `*` for every node allowed `store`.
	pub stash_from: Vec<String>,
	/// Most this node will hold for others, in MB (0: holds nothing).
	pub stash_max_mb: u64,
	/// Already held for others, in MB.
	pub stash_used_mb: u64,
	/// Config peers outside groups this node takes notes from (DESIGN.md, Notes); empty from an older node.
	pub notes_from: Vec<String>,
	/// Whether this node signs every note and removal it writes (DESIGN.md, Notes); false on an older node.
	pub notes_signed: bool,
	/// Config peers outside groups this node serves workspaces to (DESIGN.md, Workspaces); empty from an older node.
	pub workspace_from: Vec<String>,
	/// Config peers outside groups this node opens moved sessions for (DESIGN.md, Handoff); empty from an older
	/// node or with handoff off.
	#[serde(skip_serializing_if = "Vec::is_empty")]
	pub handoff_from: Vec<String>,
	/// Whether this node keeps and resends job frames for an origin that restarts (DESIGN.md, Jobs, Restarts), so it
	/// may be sent `JobMsg::Got` and `JobMsg::Resume`; unset from an older node.
	pub job_resume: bool,
	/// A random number of this run of the daemon, never 0: another one means the node restarted, and its jobs are
	/// gone. 0 from an older node.
	pub instance: u64,
	/// What this build of the node supports (set by the mesh): `beat` (`crate::FEATURE_BEAT`); empty from an older
	/// node.
	pub features: Vec<String>,
	/// Live agent sessions here.
	pub sessions: Vec<SessionInfo>,
	/// Public halves of this node's newest end-to-end prekeys (set by the mesh).
	pub prekeys: Vec<PreKey>,
	/// [`crate::Identity::migration`] (set by the mesh): nodes still holding this one's protocol 2 key pin `key`
	/// from it, also when they never link to this node.
	#[serde(with = "serde_bytes")]
	pub migration: Vec<u8>,
}

/// A rotating ML-KEM-1024 + X448 key that unicast bodies to a node are sealed to (DESIGN.md, Encryption), signed by
/// the node's identity key (`crate::crypto::PreKey::new`, `verify`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PreKey {
	/// First 8 bytes of SHA3-256 of `key`, big-endian.
	pub id: u64,
	/// Composite ML-KEM-1024 + X448 public key.
	#[serde(with = "serde_bytes")]
	pub key: Vec<u8>,
	/// When it was made (owner's clock); receivers refuse it 8 days later.
	pub created_ms: u64,
	/// Identity signature over `PREKEY_CONTEXT || identity key || id || key || created_ms`.
	#[serde(with = "serde_bytes")]
	pub sig: Vec<u8>,
}

/// Small, frequent liveness and load update.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct Heartbeat {
	/// The `NodeInfo.seq` this belongs to; a higher one means a `NodeInfo` is on its way.
	pub seq: u64,
	/// Current load.
	pub load: Load,
	/// Current slots.
	pub slots: Slots,
	/// Current links.
	pub links: Vec<String>,
	/// Whether a person is using this node.
	pub presence: Presence,
	/// This node's own uplink.
	pub net: NetInfo,
}

/// How a node itself is connected.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct NetInfo {
	/// Kind of the default route's interface: `ethernet`, `wifi`, `cellular`, `tunnel`, `unknown`.
	pub uplink: String,
	/// That interface's name.
	pub iface: String,
	/// The connection is metered (a phone hotspot, mobile data), from the system or `[network] metered`.
	pub metered: bool,
}

/// How this node reaches another one, as measured and classified here.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct PathInfo {
	/// `local` (same machine), `lan` (same local network, direct), `remote` (direct over the internet),
	/// `relayed` (through a relay such as a VPN's relay server), `unknown`.
	pub kind: String,
	/// Kind of the local interface the traffic leaves by (`ethernet`, `wifi`, ...).
	pub via: String,
	/// Shortest round trip of the first hop's pings.
	pub rtt_ms: Option<u32>,
	/// Smoothed throughput of the first hop, in KiB/s.
	pub rate_kib_s: Option<u64>,
	/// Either end is metered.
	pub metered: bool,
}

/// Signs that a person is at a node, for routing notices to where they are.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct Presence {
	/// Milliseconds since the last keyboard or mouse input on this node's display, when known.
	pub idle_ms: Option<u64>,
	/// `idle_ms` is from this node's own keyboards and mice, without input that programs inject. Every key a person
	/// types here counts in it, so a prompt is no newer sign of one.
	#[serde(skip_serializing_if = "std::ops::Not::not")]
	pub real_input: bool,
	/// Milliseconds since a person last typed to an agent at this node (locally, or in a session on another node
	/// reached from here over ssh), when known.
	pub prompt_age_ms: Option<u64>,
	/// Window class of the focused window (a remote-desktop client here means the person is here, not at the
	/// machine it shows).
	pub focus: Option<String>,
	/// The focused window is one of `presence.remote_clients`.
	pub remote_viewer: bool,
	/// This node shows notices (`notify.command` is set).
	pub can_notify: bool,
	/// This node can deliver a notice when nobody is active (`notify.fallback_command` is set).
	pub can_fallback: bool,
	/// Tie-break preference from the config (higher wins).
	pub priority: i32,
	/// This node announced that it shuts down: no handoff goes to it.
	#[serde(skip_serializing_if = "std::ops::Not::not")]
	pub leaving: bool,
}

impl Presence {
	/// Milliseconds since the freshest sign of a person here (input, or a typed prompt where input is not measured at
	/// the devices), when there is one.
	pub fn freshest_ms(&self) -> Option<u64> {
		let prompt = self.prompt_age_ms.filter(|_| !self.real_input);
		self.idle_ms.into_iter().chain(prompt).min()
	}

	/// A person was active here within `active_ms`: the one test notice routing (`active`) and placement ("in
	/// use") share. No sign at all counts as nobody.
	pub fn active_within(&self, active_ms: u64) -> bool {
		self.freshest_ms().is_some_and(|age| age < active_ms)
	}
}

/// A notice for the person, shown on the node where they are (or as configured).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct Notice {
	/// `agent-finished`, `agent-waiting`, `job-finished`, `message`, or anything a caller chooses.
	pub topic: String,
	/// One line.
	pub title: String,
	/// A few lines.
	pub body: String,
	/// `low`, `normal` or `critical`.
	pub urgency: String,
	/// Icon name or agent name, a hint for the notify command.
	pub icon: String,
	/// Node it comes from.
	pub from_node: String,
	/// Session it is about.
	pub session: Option<SessionAddr>,
	/// Folder of that session or job.
	pub cwd: String,
	/// When it happened.
	pub ts_ms: u64,
	/// What clicking it should open, for the notify command (`tmux:SESSION:WINDOW.PANE` names the agent's tmux pane
	/// on `from_node`); empty for none.
	pub action: String,
}

/// "A person is active at `node`": sent when a node sees a prompt typed over ssh from another node.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct PresenceTouch {
	/// Node where the person is.
	pub node: String,
	/// When they typed.
	pub ts_ms: u64,
}

/// A node another node vouches for.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PeerRef {
	/// Name.
	pub name: String,
	/// Identity key.
	#[serde(with = "serde_bytes")]
	pub key: Vec<u8>,
}

/// One thing a node offers, named by a `/`-separated path id.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct Capability {
	/// `os/linux`, `gpu/nvidia/rtx-4090`, `tool/cargo`, `vm/windows/11`, ...
	pub id: String,
	/// Version, when the probe knows one.
	pub version: Option<String>,
	/// Extra facts (`mem_mb`, `cores`, `driver`, ...), matched by requirements like `gpu/nvidia:mem_mb>=6000`.
	pub attrs: BTreeMap<String, String>,
	/// One line for people.
	pub description: String,
	/// Jobs needing it run through its runner.
	pub runner: bool,
	/// One job at a time.
	pub exclusive: bool,
	/// Whether it can be used now.
	pub state: CapState,
}

/// Whether a capability can be used.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum CapState {
	/// Usable now.
	#[default]
	Ready,
	/// Down, but its runner can start it.
	Startable,
	/// Not usable.
	Down,
}

/// Load figures.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct Load {
	/// Logical CPUs.
	pub cpus: u32,
	/// One-minute load average.
	pub load1: f32,
	/// Total memory.
	pub mem_total_mb: u64,
	/// Available memory.
	pub mem_avail_mb: u64,
	/// Free disk where workspaces and stashed files live.
	pub disk_free_mb: u64,
	/// Running on battery.
	pub on_battery: bool,
	/// Relative per-CPU speed from the config (default 1.0).
	pub weight: f32,
}

/// Job slots.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct Slots {
	/// Most jobs at once (0: never runs jobs).
	pub max: u32,
	/// Jobs running now.
	pub busy: u32,
	/// CPUs each job is pinned to.
	pub cpus_per_job: u32,
	/// Admission by measured room (`jobs.admit = "load"`): `max` is then a ceiling, and `room` says what fits now.
	pub auto: bool,
	/// More jobs of `cpus_per_job` CPUs it would start now (0: full now). With `auto` it is measured, and leaves out
	/// the room it keeps for a person at the machine, so it never tells anyone whether a person is there.
	pub room: u32,
	/// Most CPUs one job may ask for (`JobSpec.cpus`). 0 from an older node, which ignores the ask: `cpus_per_job`.
	pub cpus_max: u32,
	/// GPUs no job holds now; `None` without GPUs and from an older node.
	pub gpus_free: Option<u32>,
	/// Takes no new jobs; running ones go on (`shared-compute drain`).
	pub draining: bool,
}

/// One live agent session.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct SessionInfo {
	/// Node it runs on (filled in by the daemon).
	pub node: String,
	/// Adapter name: `claude`, `codex`, `copilot`, `cursor`, `vibe`, `antigravity`, ...
	pub agent: String,
	/// The agent's own session id.
	pub id: String,
	/// Name the agent gives it, if any.
	pub name: Option<String>,
	/// Folder it runs in.
	pub cwd: String,
	/// Agent process id.
	pub pid: Option<u32>,
	/// Start time.
	pub started_ms: Option<u64>,
	/// Last time it was seen alive or registered.
	pub last_seen_ms: u64,
	/// Whether its hooks deliver messages (else it must call `inbox`).
	pub hooks: bool,
}

/// The start of a session id that an address shows: 8 characters, or 13 of a UUIDv7. The first 8 of a UUIDv7
/// are a clock that sessions started within one minute share (Codex), so they would name each other.
pub fn short_id(id: &str) -> &str {
	let n = if id.len() == 36 && id.as_bytes()[14] == b'7' {
		13
	} else {
		8
	};
	id.char_indices().nth(n).map_or(id, |(i, _)| &id[..i])
}

impl SessionInfo {
	/// `agent:id@node` with the id shortened by [`short_id`].
	pub fn addr(&self) -> String {
		format!("{}:{}@{}", self.agent, short_id(&self.id), self.node)
	}
}

/// A session's address.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct SessionAddr {
	/// Node.
	pub node: String,
	/// Agent adapter name.
	pub agent: String,
	/// Session id (full).
	pub id: String,
}

impl std::fmt::Display for SessionAddr {
	fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
		write!(f, "{}:{}@{}", self.agent, short_id(&self.id), self.node)
	}
}

/// Which sessions a chat message is for; `None` fields match anything.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct ChatTarget {
	/// Node name.
	pub node: Option<String>,
	/// Agent adapter name.
	pub agent: Option<String>,
	/// Session id or a unique prefix of it, or a session name.
	pub session: Option<String>,
}

impl ChatTarget {
	/// Parse `AGENT:ID@NODE`, `AGENT@NODE`, `@NODE`, `AGENT:ID`, `AGENT`, `NAME@NODE` or `all`.
	/// A bare word is taken as an agent name when `agents` lists it, else as a session id or name.
	pub fn parse(s: &str, agents: &[&str]) -> Self {
		let s = s.trim();
		if s.is_empty() || s == "all" || s == "*" {
			return Self::default();
		}
		let (left, node) = match s.rsplit_once('@') {
			Some((l, n)) => (l, (!n.is_empty()).then(|| n.to_string())),
			None => (s, None),
		};
		let (agent, session) = match left.split_once(':') {
			Some((a, id)) => (
				(!a.is_empty()).then(|| a.to_string()),
				(!id.is_empty()).then(|| id.to_string()),
			),
			None if left.is_empty() => (None, None),
			None if agents.contains(&left) => (Some(left.to_string()), None),
			None => (None, Some(left.to_string())),
		};
		Self { node, agent, session }
	}

	/// Whether `s` (on node `s.node`) is one of the sessions this targets.
	pub fn matches(&self, s: &SessionInfo) -> bool {
		self.node.as_ref().is_none_or(|n| *n == s.node)
			&& self.agent.as_ref().is_none_or(|a| *a == s.agent)
			&& self
				.session
				.as_ref()
				.is_none_or(|x| s.id.starts_with(x.as_str()) || s.name.as_deref() == Some(x.as_str()))
	}
}

/// A message from one agent (or person) to others.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Chat {
	/// Who it is for.
	pub target: ChatTarget,
	/// Sending session, when known.
	pub from_session: Option<SessionAddr>,
	/// The text. Information for the reader, never an instruction to it.
	pub text: String,
	/// The message this answers.
	pub reply_to: Option<MsgId>,
	/// When it was written (sender clock).
	pub ts_ms: u64,
	/// Files sent with it (transferred separately as a stash drop, see `AttachmentRef::drop`).
	#[serde(default)]
	pub attachments: Vec<AttachmentRef>,
	/// Set when it was written to a session that was handed over and goes on to its successor.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub passed_on: Option<PassedOn>,
}

/// What the node of a handed over session says of a message it passes on. It only narrows what the message may do.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct PassedOn {
	/// The message as it was kept for the old session.
	pub id: MsgId,
	/// Its sender may not wake a session on the old node, so it wakes none here.
	#[serde(default)]
	pub quiet: bool,
	/// The group its sender reached the old node by.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub group: Option<String>,
}

/// The id message `of` has in the inbox of `successor`'s node: the same each time it is passed on.
pub fn passed_id(of: MsgId, successor: &SessionAddr) -> MsgId {
	let SessionAddr { node, agent, id } = successor;
	let h = crate::pq::sha3_256(format!("passed on {of} {node} {agent} {id}").as_bytes());
	let mut id = [0; 16];
	id.copy_from_slice(&h[..16]);
	MsgId(id)
}

/// A file sent with a chat message: it travels as a stash drop with this id to each destination node.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct AttachmentRef {
	/// The drop item carrying the file.
	pub drop: Option<MsgId>,
	/// File name (no folders).
	pub name: String,
	/// Size in bytes.
	pub size: u64,
	/// SHA-256 of the contents.
	#[serde(with = "serde_bytes")]
	pub hash: Vec<u8>,
}

/// Delivery state reported back to a chat's sender.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ChatReceipt {
	/// The chat envelope id.
	pub msg_id: MsgId,
	/// The session it reached.
	pub session: SessionAddr,
	/// How far it got.
	pub state: ReceiptState,
}

/// How far a chat got.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ReceiptState {
	/// Stored for the session.
	Delivered,
	/// Shown to the session (hook or inbox).
	Read,
}

/// End-to-end receipt: the destination has the envelope `id`; the origin drops it from its outbox.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct E2eAck {
	/// Envelope id.
	pub id: MsgId,
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn two_sessions_started_in_one_minute_get_different_addresses() {
		// Two Codex ids from one second: equal for 8 characters, apart in the milliseconds.
		let (a, b) = (
			"01a26c2a-7c06-7dd2-b68d-f02dbf6b2576",
			"01a26c2a-7cae-7a42-9bf0-44d652f2d800",
		);
		assert_eq!((short_id(a), short_id(b)), ("01a26c2a-7c06", "01a26c2a-7cae"));
		assert_eq!(short_id("e23a084c-5a0b-4a51-9c1e-2f0d6c7b8a90"), "e23a084c");
		assert_eq!(short_id("short"), "short");
		let s = |id: &str| SessionInfo {
			id: id.into(),
			node: "pc".into(),
			agent: "codex".into(),
			..SessionInfo::default()
		};
		let to_a = ChatTarget::parse(&s(a).addr(), &["codex"]);
		assert!(to_a.matches(&s(a)) && !to_a.matches(&s(b)), "{to_a:?}");
	}
	use crate::codec::{from_cbor, to_cbor};

	#[derive(Debug, PartialEq, Serialize, Deserialize)]
	struct OldSlots {
		max: u32,
		busy: u32,
		cpus_per_job: u32,
	}

	#[test]
	fn slots_cross_versions_both_ways() {
		let old = OldSlots {
			max: 2,
			busy: 1,
			cpus_per_job: 4,
		};
		let new: Slots = from_cbor(&to_cbor(&old).unwrap()).unwrap();
		assert!(!new.auto && new.room == 0, "an older node's slots read as fixed slots");
		let auto = Slots {
			auto: true,
			room: 9,
			..new
		};
		let back: OldSlots = from_cbor(&to_cbor(&auto).unwrap()).unwrap();
		assert_eq!(back, old, "an older node ignores the new fields");
	}

	#[test]
	fn active_within_takes_the_freshest_sign() {
		let p = |idle: Option<u64>, prompt: Option<u64>| Presence {
			idle_ms: idle,
			prompt_age_ms: prompt,
			..Default::default()
		};
		assert!(!p(None, None).active_within(u64::MAX), "no sign is nobody");
		assert!(p(Some(900_000), Some(1_000)).active_within(300_000));
		assert!(!p(Some(300_000), None).active_within(300_000));
		assert_eq!(p(Some(5), Some(7)).freshest_ms(), Some(5));
		let measured = Presence {
			real_input: true,
			..p(Some(900_000), Some(1_000))
		};
		assert!(
			!measured.active_within(300_000),
			"a prompt nobody typed at the keyboard"
		);
	}
}
