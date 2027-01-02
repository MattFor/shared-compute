//! The config file, the folders a node uses, its identity key and its peer table.
//!
//! Nothing here knows about any particular machine: every value comes from the config file, the environment
//! or a default computed on this machine.

use anyhow::{Context, Result, anyhow, bail};
use sc_proto::{Identity, PublicKey};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

/// The three folders a node uses.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Paths {
	/// `config.toml`, `identity.key`.
	pub config_dir: PathBuf,
	/// Socket, lock, log, queues.
	pub state_dir: PathBuf,
	/// Workspaces, hash cache.
	pub cache_dir: PathBuf,
	/// The two sockets: `state_dir` unless `[daemon] socket_dir` says otherwise.
	pub run_dir: PathBuf,
}

impl Paths {
	/// From `SHARED_COMPUTE_HOME` (all three folders inside it), else on Unix the XDG variables, else `~/.config`,
	/// `~/.local/state`, `~/.cache`, each with a `shared-compute` subfolder; on Windows `%APPDATA%\shared-compute`
	/// and `%LOCALAPPDATA%\shared-compute\{state,cache}`.
	pub fn resolve() -> Result<Self> {
		if let Some(h) = std::env::var_os("SHARED_COMPUTE_HOME").filter(|h| !h.is_empty()) {
			return Ok(Self::from_home(Path::new(&h)));
		}
		let (config, state, cache) = os::default_dirs(&home_dir()?);
		Ok(Self::with_sockets(config, state, cache))
	}

	/// All three folders under one directory (tests, several nodes on one machine).
	pub fn from_home(h: &Path) -> Self {
		Self::with_sockets(h.join("config"), h.join("state"), h.join("cache"))
	}

	/// The sockets go in `[daemon] socket_dir` when the config sets one: a unix socket path is limited to about 100
	/// bytes, and under proot the host path behind a short guest path can be far longer.
	fn with_sockets(config_dir: PathBuf, state_dir: PathBuf, cache_dir: PathBuf) -> Self {
		let set = std::fs::read_to_string(config_dir.join("config.toml"))
			.ok()
			.and_then(|t| t.parse::<toml::Table>().ok())
			.and_then(|t| t.get("daemon")?.get("socket_dir")?.as_str().map(str::to_string))
			.filter(|s| !s.trim().is_empty());
		let run_dir = set.map_or_else(|| state_dir.clone(), |s| expand_home(s.trim()));
		Self {
			config_dir,
			state_dir,
			cache_dir,
			run_dir,
		}
	}

	/// Create the folders (all four mode 700), and refuse a socket folder this user does not own.
	pub fn ensure(&self) -> Result<()> {
		for d in [&self.config_dir, &self.state_dir, &self.cache_dir, &self.run_dir] {
			std::fs::create_dir_all(d).with_context(|| format!("creating {}", d.display()))?;
			set_mode(d, 0o700)?;
		}
		check_owned(&self.run_dir, None).context("the socket folder")
	}

	/// `config.toml`.
	pub fn config_file(&self) -> PathBuf {
		self.config_dir.join("config.toml")
	}
	/// `identity.key`.
	pub fn identity_file(&self) -> PathBuf {
		self.config_dir.join("identity.key")
	}
	/// The local API socket.
	pub fn socket(&self) -> PathBuf {
		self.run_dir.join("daemon.sock")
	}
	/// What the running daemon writes of itself: read by the next one when this one ends uncleanly.
	pub fn run_record(&self) -> PathBuf {
		self.state_dir.join("daemon.run.json")
	}
	/// Why the daemon ended itself (`fault::vital`).
	pub fn fault(&self) -> PathBuf {
		self.state_dir.join("daemon.fault")
	}
	/// How the last daemon that ended uncleanly did so.
	pub fn last_crash(&self) -> PathBuf {
		self.state_dir.join("last-crash.json")
	}
	/// Touched by `daemon --stop`: no supervisor starts a daemon again after it.
	pub fn stop_asked(&self) -> PathBuf {
		self.state_dir.join("daemon.stop")
	}
	/// Files of the state folder that did not read, put aside.
	pub fn damaged(&self) -> PathBuf {
		self.state_dir.join("damaged")
	}
	/// Raw mesh links from other nodes on this machine (`DialSpec::Unix`).
	pub fn link_socket(&self) -> PathBuf {
		self.run_dir.join("link.sock")
	}
	/// The single-instance lock.
	pub fn lock(&self) -> PathBuf {
		self.state_dir.join("daemon.lock")
	}
	/// The lock of the daemon that runs with this identity key, whatever its state folder.
	pub fn identity_lock(&self) -> PathBuf {
		self.config_dir.join("identity.lock")
	}
	/// The daemon log.
	pub fn log(&self) -> PathBuf {
		self.state_dir.join("daemon.log")
	}
	/// Inbox records.
	pub fn inbox(&self) -> PathBuf {
		self.state_dir.join("inbox.jsonl")
	}
	/// Outbox records (origin custody).
	pub fn outbox(&self) -> PathBuf {
		self.state_dir.join("outbox.jsonl")
	}
	/// Seen envelope ids.
	pub fn seen(&self) -> PathBuf {
		self.state_dir.join("seen.jsonl")
	}
	/// Job records.
	pub fn jobs(&self) -> PathBuf {
		self.state_dir.join("jobs.jsonl")
	}
	/// Records of the running jobs a new daemon can take up: `<job>.cbor` and `<job>.got`.
	pub fn running_jobs(&self) -> PathBuf {
		self.state_dir.join("running")
	}
	/// Detached jobs running here, a folder each: the output their origin does not have yet, and what their keeper needs.
	pub fn spool(&self) -> PathBuf {
		self.state_dir.join("spool")
	}

	/// Runs of jobs this node gave up on a silent node, which that node still has to hear: one file for each job.
	pub fn given_up(&self) -> PathBuf {
		self.state_dir.join("given-up")
	}
	/// The copies of the checkpoints of this node's detached jobs, a folder each.
	pub fn checkpoints(&self) -> PathBuf {
		self.state_dir.join("checkpoints")
	}
	/// Detached jobs and arrays of this node, a folder each.
	pub fn detached(&self) -> PathBuf {
		self.state_dir.join("detached")
	}
	/// Results of jobs run with `--cache`, a folder each.
	pub fn results(&self) -> PathBuf {
		self.state_dir.join("results")
	}
	/// Introductions of this node's own mesh (outside groups), kept across restarts.
	pub fn introduced(&self) -> PathBuf {
		self.state_dir.join("introduced.txt")
	}
	/// Default workspace root.
	pub fn workspaces(&self) -> PathBuf {
		self.cache_dir.join("ws")
	}
	/// Files received from other nodes (attachments, pushes): `received/<from>/<drop id>/`.
	pub fn received(&self) -> PathBuf {
		self.cache_dir.join("received")
	}
	/// Rotating end-to-end prekeys (private halves, mode 600).
	pub fn prekeys(&self) -> PathBuf {
		self.config_dir.join("prekeys")
	}
	/// Default folder for files held for other nodes.
	pub fn stash_dir(&self) -> PathBuf {
		self.cache_dir.join("stash")
	}
	/// This node's records of what it stashed elsewhere.
	pub fn stash_index(&self) -> PathBuf {
		self.state_dir.join("stash.jsonl")
	}
	/// Mesh notes and removals.
	pub fn notes(&self) -> PathBuf {
		self.state_dir.join("notes.jsonl")
	}
	/// The ledger of `usage`, a file for each month.
	pub fn usage(&self) -> PathBuf {
		self.state_dir.join("usage")
	}
	/// Workspace mirrors.
	pub fn mirrors(&self) -> PathBuf {
		self.state_dir.join("mirrors.json")
	}
	/// The base of each project and peer (DESIGN.md, Workspaces).
	pub fn workspace_bases(&self) -> PathBuf {
		self.state_dir.join("workspace")
	}
	/// Files workspace passes removed or replaced.
	pub fn workspace_bin(&self) -> PathBuf {
		self.cache_dir.join("workspace-bin")
	}
	/// Origin-side hash cache.
	pub fn hash_cache(&self) -> PathBuf {
		self.cache_dir.join("hashes.jsonl")
	}
}

/// The user's home folder (`$HOME`; on Windows `%USERPROFILE%`).
pub fn home_dir() -> Result<PathBuf> {
	os::home_dir().ok_or_else(|| anyhow!("HOME is not set"))
}

pub mod fault;
pub mod os;

pub use os::{check_owned, set_mode};

/// One node's whole config.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct Config {
	/// This node's name (lowercase kebab-case, unique in the mesh).
	pub name: String,
	/// Mesh timing.
	pub mesh: MeshConfig,
	/// Trust defaults.
	pub policy: PolicyConfig,
	/// Running jobs here.
	pub jobs: JobsConfig,
	/// How sandboxed jobs are contained.
	pub sandbox: SandboxConfig,
	/// How the daemon is started.
	pub daemon: DaemonConfig,
	/// Environment for probes and jobs.
	pub env: EnvConfig,
	/// Holding other nodes' files.
	pub stash: StashConfig,
	/// Tunnels into this node.
	pub tunnel: TunnelConfig,
	/// Receiving files (attachments, pushes).
	pub files: FilesConfig,
	/// How this node's connection is judged.
	pub network: NetworkConfig,
	/// Detecting whether a person is at this node.
	pub presence: PresenceConfig,
	/// Showing notices to the person.
	pub notify: NotifyConfig,
	/// What one other node may cost this one.
	pub limits: LimitsConfig,
	/// Waking an idle agent session when a message arrives for it.
	pub wake: WakeConfig,
	/// Lines a hook adds for its agent.
	pub hints: HintsConfig,
	/// Short facts agents save, kept on every own machine.
	pub notes: NotesConfig,
	/// A project's folder on several own machines.
	pub workspace: WorkspaceConfig,
	/// Moving live agent sessions to another own machine when this one shuts down.
	pub handoff: HandoffConfig,
	/// TCP listeners for raw mesh links and invite joins.
	pub listen: ListenConfig,
	/// The hub where peers on other networks reach this node.
	pub hub: HubConfig,
	/// Finding peers on the local network.
	pub discovery: DiscoveryConfig,
	/// Groups of peers that see only each other (teams, hackathons).
	#[serde(rename = "group", skip_serializing_if = "Vec::is_empty")]
	pub groups: Vec<GroupConfig>,
	/// Known nodes.
	#[serde(rename = "peer", skip_serializing_if = "Vec::is_empty")]
	pub peers: Vec<PeerConfig>,
	/// Declared capabilities (VMs, devices, anything a probe cannot find).
	#[serde(rename = "capability", skip_serializing_if = "Vec::is_empty")]
	pub capabilities: Vec<CapabilityConfig>,
}

/// `[mesh]`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct MeshConfig {
	/// Heartbeat interval.
	pub gossip_s: u64,
	/// A node is offline after this long without news.
	pub offline_s: u64,
	/// Undelivered messages are dropped after this many days.
	pub outbox_days: u64,
	/// End-to-end compression of unicast bodies: `auto` (chosen per body from the path's measured speed),
	/// `off`, `lz4` or `brotli`.
	pub compression: String,
}

impl Default for MeshConfig {
	fn default() -> Self {
		Self {
			gossip_s: 15,
			offline_s: 60,
			outbox_days: 7,
			compression: "auto".into(),
		}
	}
}

/// `[policy]`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct PolicyConfig {
	/// What nodes introduced by an introducer may do here.
	pub introduced_allow: Vec<Permission>,
	/// What this node may send to nodes introduced by an introducer (none by default).
	pub introduced_send: Vec<Grant>,
	/// Most KiB of a node's own description (`NodeInfo`) this node takes or sends, 16 to 960 (one frame).
	pub node_info_kb: u32,
}

impl Default for PolicyConfig {
	fn default() -> Self {
		Self {
			introduced_allow: vec![Permission::Message],
			introduced_send: Vec::new(),
			node_info_kb: 960,
		}
	}
}

/// `[jobs]`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct JobsConfig {
	/// How this node decides it can start one more job: fixed slots, or measured room.
	pub admit: Admit,
	/// Most jobs at once here; 0 never runs jobs. Unset: 2 with `admit = "slots"`, the CPU count with `"load"`
	/// (see [`JobsConfig::ceiling`]).
	#[serde(skip_serializing_if = "Option::is_none")]
	pub max_jobs: Option<u32>,
	/// Most jobs from one origin gathering manifests or waiting to start.
	pub pending_per_origin: u32,
	/// Most jobs from all origins gathering manifests or waiting to start.
	pub pending_jobs: u32,
	/// Most manifest bytes held by jobs that have not started, in MB.
	pub pending_manifest_mb: u64,
	/// CPUs each job is pinned to; 0 means half the CPUs.
	pub cpus_per_job: u32,
	/// Most CPUs a job may ask for (`run --cpus`); 0 means `cpus_per_job`.
	pub max_cpus_per_job: u32,
	/// Hold a job to the memory it asked for (`run --mem`), where jobs run in scopes with a memory controller.
	pub enforce_mem: bool,
	/// Niceness of jobs.
	pub nice: i32,
	/// Whether placement may choose this node without `--on`.
	pub auto_place: bool,
	/// Workspace root; empty means `<cache>/ws`.
	pub workdir: String,
	/// Most data sent per job, in MB; a bigger upload is refused.
	pub max_upload_mb: u64,
	/// Most data a job brings back here, in MB, with at most `files.max_files` entries; files past either are
	/// skipped, and kept results over either are not recorded.
	pub max_download_mb: u64,
	/// Kill a job whose origin has been unreachable this long.
	pub orphan_grace_s: u64,
	/// Seconds without a word from its node after which a detached job with a retry left runs again elsewhere.
	pub lost_after_s: u64,
	/// The same for a detached job of a node outside groups, and how long its results wait for that node.
	pub detach_grace_s: u64,
	/// Seconds the machines of one job (`run --machines`) may take to get ready, before all let go and try again.
	pub gather_s: u64,
	/// Most output kept of one detached job, in MB, here and where it runs.
	pub detach_log_mb: u64,
	/// How often the checkpoint of a job that runs here goes to its origin, in seconds, when it changed.
	pub checkpoint_s: u64,
	/// Largest checkpoint taken from a job or sent for one here, in MB; 0: no job with `--checkpoint`.
	pub checkpoint_max_mb: u64,
	/// Most detached jobs that ended here and wait for their origin, before a new one is refused.
	pub detach_held_jobs: u32,
	/// While one waits so, refuse a detached job that finds less free disk than this, in GB.
	pub detach_min_free_gb: u64,
	/// Days a detached job that ended stays listed here, with its output.
	pub detach_days: u32,
	/// Most results of jobs run with `--cache` kept here, in GB; 0 keeps none (DESIGN.md, Jobs, Known results).
	pub cache_gb: u64,
	/// Days `usage` looks back; 0 keeps nothing.
	pub usage_days: u32,
	/// Keep jobs across a restart of either daemon (DESIGN.md, Jobs, Restarts); both nodes need it. On by default.
	pub resume: bool,
	/// Hard ceiling on any job.
	pub max_runtime_s: u64,
	/// Relative per-CPU speed advertised to placement.
	pub weight: f32,
	/// Programs probed as `tool/NAME` with their versions.
	pub probe_tools: Vec<String>,
	/// Workspaces beyond this total size are removed, least recently used first.
	pub workspace_max_gb: u64,
	/// Which jobs run in a sandbox (`[sandbox]` says how).
	pub sandbox: SandboxMode,
	/// What runs a job's shell text on Windows (`cmd` for `auto`); on Unix it is always `sh`.
	pub shell: JobShell,
	/// Refuse a new job while less memory than this is available, in MB; 0 never refuses.
	pub min_mem_mb: u64,
	/// Refuse a new job while the 1-minute load average is above this; 0 never refuses.
	pub max_load: f32,
	/// Whether jobs that MCP tools start (`run_job`, `fetch_url`, `pull_path`) may run on this node; `run_agent`
	/// never does.
	pub mcp_here: bool,
	/// Offer `root/METHOD` where a job can run commands as root (Windows: as administrator) without a question
	/// (DESIGN.md, Root). The system's own rules allow it, not this key.
	pub root: bool,
}

/// `[jobs] admit`: how a node decides it can start one more job.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Admit {
	/// At most `max_jobs` at once, each in a CPU slot of its own (DESIGN.md, Limits).
	#[default]
	Slots,
	/// As many as the measured CPU and memory room allows, within `max_jobs` (DESIGN.md, Resources).
	Load,
}

impl JobsConfig {
	/// Most jobs at once on a machine with `cpus` CPUs: `max_jobs`, or when it is unset 2 (slots) or `cpus`
	/// (load, at least 1).
	pub fn ceiling(&self, cpus: u32) -> u32 {
		self.max_jobs.unwrap_or(match self.admit {
			Admit::Slots => 2,
			Admit::Load => cpus.max(1),
		})
	}
}

/// `[jobs] shell`: the shell for jobs given as text (`run -- "a && b"`, MCP `shell`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum JobShell {
	/// `sh` on Unix, `cmd` on Windows.
	#[default]
	Auto,
	/// A POSIX `sh` (on Windows the one from Git for Windows).
	Sh,
	/// `cmd /D /S /C`.
	Cmd,
	/// `powershell -NoProfile -NonInteractive -Command`.
	Powershell,
}

impl Default for JobsConfig {
	fn default() -> Self {
		Self {
			admit: Admit::Slots,
			max_jobs: None,
			pending_per_origin: 32,
			pending_jobs: 64,
			pending_manifest_mb: 256,
			cpus_per_job: 0,
			max_cpus_per_job: 0,
			enforce_mem: false,
			nice: 10,
			auto_place: true,
			workdir: String::new(),
			max_upload_mb: 2048,
			max_download_mb: 2048,
			orphan_grace_s: 60,
			lost_after_s: 300,
			detach_grace_s: 86_400,
			gather_s: 120,
			detach_log_mb: 1024,
			checkpoint_s: 300,
			checkpoint_max_mb: 1024,
			detach_held_jobs: 256,
			detach_min_free_gb: 5,
			detach_days: 14,
			cache_gb: 5,
			usage_days: 90,
			resume: true,
			max_runtime_s: 6 * 3600,
			weight: 1.0,
			probe_tools: [
				"cargo", "rustc", "python3", "python", "node", "bun", "deno", "go", "java", "dotnet", "gcc", "clang",
				"swift", "cmake", "make", "git", "pwsh", "docker", "podman", "ollama", "php", "uv", "curl", "rea",
			]
			.map(String::from)
			.to_vec(),
			workspace_max_gb: 50,
			sandbox: SandboxMode::Group,
			shell: JobShell::Auto,
			min_mem_mb: 0,
			max_load: 0.0,
			mcp_here: false,
			root: false,
		}
	}
}

/// `[stash]`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct StashConfig {
	/// Most this node holds for others, in GB; 0 holds nothing.
	pub max_gb: u64,
	/// Refuse a stash that would leave less free disk than this, in GB.
	pub min_free_gb: u64,
	/// Folder for held files; empty means `<cache>/stash`.
	pub dir: String,
}

impl Default for StashConfig {
	fn default() -> Self {
		Self {
			max_gb: 0,
			min_free_gb: 20,
			dir: String::new(),
		}
	}
}

/// `[tunnel]`.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct TunnelConfig {
	/// `host:port` targets peers allowed `tunnel` may reach through this node; empty allows none.
	pub allow: Vec<String>,
}

/// `[network]`.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct NetworkConfig {
	/// Override metered detection: `auto` (the system's view, default), `yes`, `no`.
	pub metered: String,
	/// Interface names (or prefixes) to treat as cellular or a phone hotspot, for systems that cannot tell.
	pub cellular_ifaces: Vec<String>,
}

/// `[files]`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct FilesConfig {
	/// Largest drop (attachments or push) a peer allowed `message` may send here, in MB.
	pub max_mb: u64,
	/// Most entries (files, folders, links) in one drop.
	pub max_files: u64,
	/// Received files older than this many days are deleted.
	pub keep_days: u64,
}

impl Default for FilesConfig {
	fn default() -> Self {
		Self {
			max_mb: 256,
			max_files: 10_000,
			keep_days: 30,
		}
	}
}

/// `[limits]`: what each other node may cost this one. Traffic over a limit is dropped.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct LimitsConfig {
	/// Chat messages accepted from one node per hour, and from all members of one group together.
	pub chat_per_hour: u64,
	/// Chat bytes accepted from one node per hour, in MB, and from all members of one group together.
	pub chat_mb_per_hour: u64,
	/// Longest chat text accepted (and sent), in KB.
	pub chat_text_kb: u64,
	/// Unread messages kept from one node; more are dropped until some are read.
	pub unread_per_node: u64,
	/// Unread messages kept from all members of one group together; more are dropped until some are read. Its
	/// messages kept here, read or not, stay within it too: the oldest read ones make room.
	pub unread_per_group: u64,
	/// Drops (attachments, pushes) kept here from one node, in MB, until they expire or are deleted; more are refused.
	pub files_mb_per_node: u64,
	/// Notices shown for one node per minute.
	pub notices_per_minute: u64,
	/// Notify commands running at once; a notice beyond that is dropped.
	pub notify_commands: u32,
}

impl Default for LimitsConfig {
	fn default() -> Self {
		Self {
			chat_per_hour: 600,
			chat_mb_per_hour: 16,
			chat_text_kb: 64,
			unread_per_node: 200,
			unread_per_group: 1000,
			files_mb_per_node: 2048,
			notices_per_minute: 10,
			notify_commands: 2,
		}
	}
}

/// The values `[handoff] tell` takes.
pub const HANDOFF_TELL: [&str; 5] = ["notice", "tmux", "push", "session", "command"];

/// Claude Code's permission modes (`default` is its least one, called `manual` in newer releases): what
/// `[handoff] claude_permission_mode` takes besides `settings`.
pub const CLAUDE_MODES: [&str; 7] = [
	"default",
	"manual",
	"plan",
	"acceptEdits",
	"auto",
	"dontAsk",
	"bypassPermissions",
];

/// A tmux session name a moved session may open in: 1 to 64 letters, digits, `_`, `-` or `.` (tmux would read `:`
/// as a window and a leading `=` or `-` otherwise).
pub fn is_tmux_session(s: &str) -> bool {
	(1..=64).contains(&s.len())
		&& !s.starts_with(['-', '.'])
		&& s.bytes().all(|b| b.is_ascii_alphanumeric() || b"_-.".contains(&b))
}

/// `[handoff]`: live agent sessions open again on another own machine when this one shuts down (DESIGN.md, Agents,
/// Handoff).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct HandoffConfig {
	/// Take part: stage sessions here, move them at a shutdown, and open sessions other own nodes move here.
	pub enabled: bool,
	/// Also move them when a battery discharges to this percentage; 0: never.
	pub battery_percent: u8,
	/// How the person learns of a moved session: `notice`, `tmux`, `push`, `session`, `command`.
	pub tell: Vec<String>,
	/// tmux session for a moved session that ran in none, or for all when `tell` lacks `tmux`.
	pub tmux_session: String,
	/// Session address that gets a message per moved session (`tell` has `session`).
	pub session: String,
	/// Shell command run per moved session with the notice in `SC_*` variables (`tell` has `command`).
	pub command: String,
	/// The permission mode a moved Claude Code session starts in: `settings` (this machine's Claude Code default) or
	/// one of [`CLAUDE_MODES`]. Claude Code would else take the mode its transcript recorded on the source.
	pub claude_permission_mode: String,
	/// How long `handoff to` goes on without a sign of life of the target ([`HANDOFF_WAIT_S`]).
	pub wait_s: u64,
	/// Days in which messages for a session that was handed over go to its successor.
	pub follow_days: u64,
	/// Longest transcript, in MB, that this node sends or takes.
	pub transcript_mb: u64,
	/// End the Claude Code session here once its successor works, after every move but a shutdown.
	pub end_old: bool,
}

/// What `[handoff] wait_s` and `handoff to --wait` take: below the minute in which a target still acts on a plan.
pub const HANDOFF_WAIT_S: (u64, u64) = (5, 55);

impl Default for HandoffConfig {
	fn default() -> Self {
		Self {
			enabled: false,
			battery_percent: 0,
			tell: vec!["notice".into()],
			tmux_session: "handoff".into(),
			session: String::new(),
			command: String::new(),
			claude_permission_mode: "settings".into(),
			wait_s: 15,
			follow_days: 7,
			transcript_mb: 64,
			end_old: true,
		}
	}
}

/// `[wake]`: an idle agent session starts a turn when a message arrives for it (DESIGN.md, Agents, Wake).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct WakeConfig {
	/// Agents with a native way (Claude Code's background hook) start a turn by themselves.
	pub native: bool,
	/// Agents whose tmux pane gets a fixed line typed, then Enter (only those with a verified prompt marker).
	pub keys: Vec<String>,
	/// Otherwise a notice names the session with a message waiting.
	pub notice: bool,
	/// Least time between two wakes of one session.
	pub min_gap_s: u64,
	/// Most wakes of one session in any hour.
	pub per_hour: u32,
	/// Most wakes in a row of one session with no prompt a person typed; then notices only, until one. 0: no cap.
	pub unattended: u32,
	/// Messages from group members wake sessions too.
	pub from_groups: bool,
}

impl Default for WakeConfig {
	fn default() -> Self {
		Self {
			native: true,
			keys: Vec::new(),
			notice: true,
			min_gap_s: 60,
			per_hour: 20,
			unattended: 50,
			from_groups: false,
		}
	}
}

/// `[hints]`: lines a hook adds for its agent, built from this node's own numbers (DESIGN.md, Agents).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct HintsConfig {
	/// Tell a session when this machine is busy or short and placement ranks another node first.
	pub pressure: bool,
}

impl Default for HintsConfig {
	fn default() -> Self {
		Self { pressure: true }
	}
}

/// `[listen]`: TCP addresses that take raw mesh links (the same Noise handshake and trust checks as `link.sock`)
/// and invite joins.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct ListenConfig {
	/// `host:port` addresses to listen on (`0.0.0.0:7810`), or `private:PORT`: that port on each private address the
	/// machine has, on every network it joins. Empty listens nowhere.
	pub tcp: Vec<String>,
	/// New connections taken from one source address per minute; more are closed at once.
	pub handshakes_per_minute: u32,
	/// Connections that have not finished their handshake at once, from all addresses together.
	pub max_pending: u32,
}

impl Default for ListenConfig {
	fn default() -> Self {
		Self {
			tcp: Vec::new(),
			handshakes_per_minute: 30,
			max_pending: 32,
		}
	}
}

/// `[hub]`: a meeting point on the internet, for peers on other networks (DESIGN.md, Hub).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct HubConfig {
	/// `HOST:PORT` of the hub this node waits at; empty: none.
	pub at: String,
}

/// `[notes]` (DESIGN.md, Notes). The caps above [`NOTES_CAP_MAX`] count as it, so a digest fits in one frame.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct NotesConfig {
	/// Keep, share and show notes here.
	pub enabled: bool,
	/// Live notes kept per project (the whole mesh counts as one); the oldest go first.
	pub per_project: u32,
	/// Live notes kept in all.
	pub total: u32,
	/// Removals kept, so that a removed note does not come back.
	pub tombstones: u32,
	/// Days a removal is kept.
	pub tombstone_days: u64,
	/// Notes and removals taken from one peer per hour, catch-up included.
	pub per_peer_hour: u32,
}

/// Highest value `notes.per_project`, `notes.total` and `notes.tombstones` take.
pub const NOTES_CAP_MAX: u32 = 10_000;

impl Default for NotesConfig {
	fn default() -> Self {
		Self {
			enabled: true,
			per_project: 100,
			total: 1000,
			tombstones: 1000,
			tombstone_days: 90,
			per_peer_hour: 2000,
		}
	}
}

/// `[workspace]` (DESIGN.md, Workspaces).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct WorkspaceConfig {
	/// Tell a starting session when another own machine holds other work for its project.
	pub hint: bool,
	/// Seconds between a mirror's passes while both nodes are online.
	pub interval_s: u64,
	/// Larger files are skipped and listed.
	pub max_file_mb: u64,
	/// A folder with more files is refused.
	pub max_files: u64,
	/// A bigger folder is refused.
	pub max_total_mb: u64,
	/// Days removed and replaced files stay in the bin.
	pub bin_days: u64,
	/// Most the bin holds; a removal that would not fit is skipped.
	pub bin_mb: u64,
	/// Conflicts one pass resolves; the rest wait for the next pass.
	pub conflicts_max: u32,
	/// Folders (`~/x` or absolute) a project folder must be in to take part in a workspace; `["~"]` is every
	/// folder of the home folder that is not hidden. Empty: none is shared.
	pub folders: Vec<String>,
}

impl Default for WorkspaceConfig {
	fn default() -> Self {
		Self {
			hint: true,
			interval_s: 60,
			max_file_mb: 256,
			max_files: 20_000,
			max_total_mb: 4096,
			bin_days: 14,
			bin_mb: 4096,
			conflicts_max: 100,
			folders: Vec::new(),
		}
	}
}

/// `[discovery]`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct DiscoveryConfig {
	/// Advertise the TCP listener on the local network (mDNS, name and key fingerprint only) and dial peers found
	/// there directly, before their configured `dial`.
	pub mdns: bool,
	/// The same while this node has a peer in a group, and for the group's machines only, whatever `mdns` says: an
	/// address from the day they joined does not last.
	pub group_mdns: bool,
	/// Advertise an open invite on the local network, so `join` finds it without `--at`.
	pub invite_mdns: bool,
}

impl Default for DiscoveryConfig {
	fn default() -> Self {
		Self {
			mdns: false,
			group_mdns: true,
			invite_mdns: true,
		}
	}
}

/// `[[group]]`: peers that see only each other and this node, with shared default rights.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct GroupConfig {
	/// Group name (lowercase kebab-case).
	pub name: String,
	/// What its peers may do here; a peer's own `allow` may only narrow it.
	pub allow: Vec<Permission>,
	/// What this node may send to its peers; a peer's own `send` may only narrow it.
	pub send: Vec<Grant>,
	/// Jobs from its peers run in the executor's sandbox.
	pub sandbox: bool,
	/// Its peers see this node's agent sessions.
	pub share_sessions: bool,
	/// What the nodes its peers introduce may do here, narrowed to `allow`; unset: `policy.introduced_allow`.
	#[serde(skip_serializing_if = "Option::is_none")]
	pub introduced_allow: Option<Vec<Permission>>,
	/// What this node may send to the nodes its peers introduce, narrowed to `send`; unset:
	/// `policy.introduced_send`.
	#[serde(skip_serializing_if = "Option::is_none")]
	pub introduced_send: Option<Vec<Grant>>,
	/// Jobs from this group running here at once; 0: only `jobs.max_jobs` limits them.
	#[serde(skip_serializing_if = "is_zero")]
	pub max_jobs: u32,
	/// CPUs for each of its jobs; 0: `jobs.cpus_per_job`. It only ever lowers that.
	#[serde(skip_serializing_if = "is_zero")]
	pub cpus_per_job: u32,
	/// GPUs all its jobs here may hold at once; 0: no limit but the GPUs here.
	#[serde(skip_serializing_if = "is_zero")]
	pub max_gpus: u32,
	/// Longest run of one of its jobs, in seconds; 0: `jobs.max_runtime_s`. It only ever lowers that.
	#[serde(skip_serializing_if = "is_zero")]
	pub max_runtime_s: u64,
	/// Largest drop (attachments, `push`) one of its nodes may send here, in MB; 0: `files.max_mb`. It only ever
	/// lowers that.
	#[serde(skip_serializing_if = "is_zero")]
	pub files_max_mb: u64,
	/// Space all its nodes together may fill with stashed files here, in GB; 0: only `stash.max_gb` limits them.
	#[serde(skip_serializing_if = "is_zero")]
	pub stash_max_gb: u64,
	/// Drops all its nodes together may keep here, in MB, counted by the group each drop arrived for; 0:
	/// `limits.files_mb_per_node`. It only ever lowers that, so a whole group gets no more than one node.
	#[serde(skip_serializing_if = "is_zero")]
	pub files_total_mb: u64,
	/// Keys kicked from the group ([`key_fp`]): no member introduces them into it again, and no invite lets them
	/// join it. `group kick` adds to it; remove a line to let that key back.
	#[serde(skip_serializing_if = "Vec::is_empty")]
	pub deny: Vec<String>,
}

/// A key's SHA3-256 in hex: how `[[group]] deny` and kept introductions name it.
pub fn key_fp(key: &PublicKey) -> String {
	hex::encode(key.fingerprint())
}

impl GroupConfig {
	/// Whether `key` was kicked from this group.
	pub fn denies(&self, key: &PublicKey) -> bool {
		!self.deny.is_empty() && self.deny.contains(&key_fp(key))
	}
}

fn is_zero<T: Default + PartialEq>(v: &T) -> bool {
	*v == T::default()
}

impl Default for GroupConfig {
	fn default() -> Self {
		Self {
			name: String::new(),
			allow: vec![Permission::Message, Permission::Introduce],
			send: Vec::new(),
			sandbox: true,
			share_sessions: false,
			introduced_allow: None,
			introduced_send: None,
			max_jobs: 0,
			cpus_per_job: 0,
			max_gpus: 0,
			max_runtime_s: 0,
			files_max_mb: 0,
			stash_max_gb: 0,
			files_total_mb: 0,
			deny: Vec::new(),
		}
	}
}

impl GroupConfig {
	/// What the nodes its peers introduce may do here and what this node may send them: `introduced_allow` and
	/// `introduced_send`, else `policy`'s, narrowed to `allow` and `send`.
	pub fn introduced_rights(&self, policy: &PolicyConfig) -> (Vec<Permission>, Vec<Grant>) {
		let allow = self.introduced_allow.as_ref().unwrap_or(&policy.introduced_allow);
		let send = self.introduced_send.as_ref().unwrap_or(&policy.introduced_send);
		(
			allow.iter().filter(|p| self.allow.contains(p)).copied().collect(),
			send.iter().filter(|g| self.send.contains(g)).copied().collect(),
		)
	}
}

/// A change to a `[[group]]` (`group set`): only the keys that are `Some` change.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct GroupEdit {
	/// New `allow`.
	pub allow: Option<Vec<Permission>>,
	/// New `send`.
	pub send: Option<Vec<Grant>>,
	/// New `sandbox`.
	pub sandbox: Option<bool>,
	/// New `share_sessions`.
	pub share_sessions: Option<bool>,
	/// New `introduced_allow`; `Some(None)` unsets it (back to `policy.introduced_allow`).
	pub introduced_allow: Option<Option<Vec<Permission>>>,
	/// New `introduced_send`; `Some(None)` unsets it (back to `policy.introduced_send`).
	pub introduced_send: Option<Option<Vec<Grant>>>,
	/// New `max_jobs` (0: unset).
	pub max_jobs: Option<u32>,
	/// New `cpus_per_job` (0: unset).
	pub cpus_per_job: Option<u32>,
	/// New `max_gpus` (0: unset).
	pub max_gpus: Option<u32>,
	/// New `max_runtime_s` (0: unset).
	pub max_runtime_s: Option<u64>,
	/// New `files_max_mb` (0: unset).
	pub files_max_mb: Option<u64>,
	/// New `stash_max_gb` (0: unset).
	pub stash_max_gb: Option<u64>,
	/// New `files_total_mb` (0: unset).
	pub files_total_mb: Option<u64>,
}

impl GroupEdit {
	/// Whether it changes nothing.
	pub fn is_empty(&self) -> bool {
		*self == Self::default()
	}

	/// `g` with these changes.
	pub fn apply(&self, g: &GroupConfig) -> GroupConfig {
		let mut g = g.clone();
		fn set<T: Clone>(to: &mut T, v: &Option<T>) {
			if let Some(v) = v {
				*to = v.clone();
			}
		}
		set(&mut g.allow, &self.allow);
		set(&mut g.send, &self.send);
		set(&mut g.sandbox, &self.sandbox);
		set(&mut g.share_sessions, &self.share_sessions);
		set(&mut g.introduced_allow, &self.introduced_allow);
		set(&mut g.introduced_send, &self.introduced_send);
		set(&mut g.max_jobs, &self.max_jobs);
		set(&mut g.cpus_per_job, &self.cpus_per_job);
		set(&mut g.max_gpus, &self.max_gpus);
		set(&mut g.max_runtime_s, &self.max_runtime_s);
		set(&mut g.files_max_mb, &self.files_max_mb);
		set(&mut g.stash_max_gb, &self.stash_max_gb);
		set(&mut g.files_total_mb, &self.files_total_mb);
		g
	}
}

/// `[presence]`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct PresenceConfig {
	/// `x11` (idle time and focused window from the X server; the default on Linux), `ioreg` (idle time from
	/// macOS's `ioreg`; the default there), `command` (`idle_command` prints idle ms), `none` (the default on
	/// Windows).
	pub source: String,
	/// Prints milliseconds since the last input (with `source = "command"`).
	pub idle_command: String,
	/// A node counts as active when its input or prompt is younger than this.
	pub active_s: u64,
	/// Window classes of remote-desktop clients (lowercase substrings, such as a remote desktop viewer).
	pub remote_clients: Vec<String>,
	/// Tie-break preference (higher wins).
	pub priority: i32,
}

impl Default for PresenceConfig {
	fn default() -> Self {
		Self {
			source: os::PRESENCE_SOURCE.into(),
			idle_command: String::new(),
			active_s: 300,
			remote_clients: vec![],
			priority: 0,
		}
	}
}

/// `[notify]`.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct NotifyConfig {
	/// Shell command that shows a notice here; empty means this node never shows notices. Runs with
	/// `SC_TOPIC`, `SC_TITLE`, `SC_BODY`, `SC_URGENCY`, `SC_ICON`, `SC_FROM`, `SC_SESSION`, `SC_CWD` set.
	pub command: String,
	/// Shell command run on the node a notice starts from when no node is active (a push service, mail); same
	/// variables.
	pub fallback_command: String,
	/// Send an `agent-finished` notice when an agent's stop hook fires on this node.
	pub on_agent_finish: bool,
}

/// `[daemon]`.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct DaemonConfig {
	/// Shell command that starts the daemon detached; empty means `<this executable> daemon --detach`.
	pub spawn: String,
	/// Log filter (`info`, `debug`, `sc_mesh=trace`, ...).
	pub log: String,
	/// Folder for the two sockets instead of the state folder (made mode 700), for systems whose real paths are too
	/// long for a unix socket, such as a Linux userland under proot on Android. Read when the paths are resolved.
	pub socket_dir: String,
}

/// `[env]`.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct EnvConfig {
	/// PATH for probes and jobs; empty means the login shell's PATH plus `~/.local/bin` and `~/.cargo/bin`.
	pub path: String,
}

/// What a peer may do here.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Permission {
	/// Send messages and gossip, relay through here.
	Message,
	/// Run jobs here.
	Jobs,
	/// Vouch for other nodes.
	Introduce,
	/// Stash files here.
	Store,
	/// Open tunnels to targets this node allows.
	Tunnel,
	/// Send notes here and get this node's (config peers outside groups only).
	Notes,
	/// Read and write this node's folders of shared projects (config peers outside groups, not sandboxed).
	Workspace,
}

/// Rights only a config peer outside groups may hold: never a group's, never an introduced node's.
pub const OWN_ONLY: [Permission; 2] = [Permission::Notes, Permission::Workspace];

impl std::fmt::Display for Permission {
	fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
		f.write_str(match self {
			Self::Message => "message",
			Self::Jobs => "jobs",
			Self::Introduce => "introduce",
			Self::Store => "store",
			Self::Tunnel => "tunnel",
			Self::Notes => "notes",
			Self::Workspace => "workspace",
		})
	}
}

/// What this node may send to a peer: work and data it would trust the peer's answers about.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Grant {
	/// Place jobs there (the working tree and env go with them, results come back).
	Jobs,
	/// Stash files there (and free the local copy on its word).
	Store,
	/// Route notices there.
	Notify,
}

/// Every grant: what a config peer gets when its entry has no `send`.
pub const ALL_GRANTS: [Grant; 3] = [Grant::Jobs, Grant::Store, Grant::Notify];

impl std::fmt::Display for Grant {
	fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
		f.write_str(match self {
			Self::Jobs => "jobs",
			Self::Store => "store",
			Self::Notify => "notify",
		})
	}
}

/// `[[peer]]`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct PeerConfig {
	/// Its node name.
	pub name: String,
	/// Its identity key.
	pub key: PublicKey,
	/// What it may do here.
	#[serde(default = "default_allow")]
	pub allow: Vec<Permission>,
	/// What this node may send to it.
	#[serde(default = "default_send")]
	pub send: Vec<Grant>,
	/// How to open a link to it; absent means this node never dials it.
	#[serde(default)]
	pub dial: Option<DialSpec>,
	/// Shell command that wakes it (Wake-on-LAN, a power switch), run when a job needs it while it is offline.
	#[serde(default)]
	pub wake: Option<String>,
	/// Addresses its connections come from, to tell which node an ssh session was opened from (presence).
	#[serde(default)]
	pub addrs: Vec<String>,
	/// The `[[group]]` it belongs to: it sees only that group and this node, and its rights default to the group's.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub group: Option<String>,
	/// Jobs from it run in the executor's sandbox, as a sandboxed group's do.
	#[serde(default, skip_serializing_if = "std::ops::Not::not")]
	pub sandbox: bool,
}

fn default_allow() -> Vec<Permission> {
	vec![Permission::Message]
}

fn default_send() -> Vec<Grant> {
	ALL_GRANTS.to_vec()
}

impl PeerConfig {
	/// Whether it may do `p` here.
	pub fn may(&self, p: Permission) -> bool {
		self.allow.contains(&p)
	}

	/// A peer entry with defaults for everything but its name and key.
	pub fn new(name: &str, key: PublicKey) -> Self {
		Self {
			name: name.into(),
			key,
			allow: default_allow(),
			send: default_send(),
			dial: None,
			wake: None,
			addrs: Vec::new(),
			group: None,
			sandbox: false,
		}
	}
}

/// How a link is opened. Templates may use `{self}` (this node's name), `{peer}`, `{config}` (config folder).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum DialSpec {
	/// A command line whose stdin/stdout is the link (usually `ssh ... shared-compute link --from {self}`).
	Ssh(String),
	/// Any local command whose stdin/stdout is the link (tests, wrappers).
	Exec(String),
	/// `host:port` speaking frames directly (only inside a network that is already private and encrypted).
	Tcp(String),
	/// A unix socket speaking frames directly.
	Unix(String),
	/// `HOST:PORT/ID`: through a hub where the peer waits under that id (DESIGN.md, Hub).
	Hub(String),
}

/// `[[capability]]`.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct CapabilityConfig {
	/// Path id (`vm/windows/11`, `device/usb-serial`).
	pub id: String,
	/// One line for people.
	pub description: String,
	/// Version to advertise.
	pub version: Option<String>,
	/// Extra attributes to advertise.
	pub attrs: BTreeMap<String, String>,
	/// Shell command; exit 0 means ready now. Absent: always ready.
	pub probe: Option<String>,
	/// One job at a time.
	pub exclusive: bool,
	/// Sandboxed jobs may use its runner: the environment is a sandbox itself (a VM), and no stage uses `{cmd}`.
	pub sandbox_ok: bool,
	/// Commands that move a job into this environment and back.
	pub runner: Option<RunnerConfig>,
}

/// `[capability.runner]`: shell command templates (see DESIGN.md, Runners).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct RunnerConfig {
	/// Bring the environment up.
	pub start: Option<String>,
	/// Copy the workspace in.
	pub sync_in: Option<String>,
	/// Run the job; required.
	pub run: String,
	/// Copy results back into `{workdir}`.
	pub sync_out: Option<String>,
	/// Bring the environment down.
	pub stop: Option<String>,
	/// Run `stop` after this many idle minutes.
	pub stop_idle_min: Option<u64>,
}

impl Config {
	/// Read `config.toml`.
	pub fn load(paths: &Paths) -> Result<Self> {
		let f = paths.config_file();
		let text = std::fs::read_to_string(&f).with_context(|| format!("reading {}", f.display()))?;
		Self::parse(&text).with_context(|| format!("parsing {}", f.display()))
	}

	/// Parse and check config text. A group peer without `allow` or `send` gets its group's; with them, only what
	/// the group also has.
	pub fn parse(text: &str) -> Result<Self> {
		let mut c: Self = toml::from_str(text)?;
		let raw: toml::Table = text.parse()?;
		let given: Vec<(bool, bool)> = raw
			.get("peer")
			.and_then(toml::Value::as_array)
			.map(|a| {
				a.iter()
					.map(|p| (p.get("allow").is_some(), p.get("send").is_some()))
					.collect()
			})
			.unwrap_or_default();
		let groups = c.groups.clone();
		for (p, (allow, send)) in c.peers.iter_mut().zip(given) {
			let Some(g) = p.group.as_ref().and_then(|n| groups.iter().find(|g| g.name == *n)) else {
				continue;
			};
			if allow {
				p.allow.retain(|a| g.allow.contains(a));
			} else {
				p.allow = g.allow.clone();
			}
			if send {
				p.send.retain(|s| g.send.contains(s));
			} else {
				p.send = g.send.clone();
			}
		}
		c.validate()?;
		Ok(c)
	}

	/// Check names, duplicates and runner commands.
	pub fn validate(&self) -> Result<()> {
		if !is_name(&self.name) {
			bail!("name {:?} must be lowercase kebab-case", self.name)
		}
		let h = &self.handoff;
		if let Some(t) = h.tell.iter().find(|t| !HANDOFF_TELL.contains(&t.as_str())) {
			bail!("[handoff] tell: {t:?} is none of {}", HANDOFF_TELL.join(", "))
		}
		if h.battery_percent > 100 {
			bail!("[handoff] battery_percent must be 0 to 100")
		}
		for (key, v, (min, max)) in [
			("wait_s", h.wait_s, HANDOFF_WAIT_S),
			("follow_days", h.follow_days, (1, 90)),
			("transcript_mb", h.transcript_mb, (1, 512)),
		] {
			if !(min..=max).contains(&v) {
				bail!("[handoff] {key} must be {min} to {max}")
			}
		}
		if !is_tmux_session(&h.tmux_session) {
			bail!("[handoff] tmux_session must be 1 to 64 letters, digits, '_', '-' or '.'")
		}
		if h.claude_permission_mode != "settings" && !CLAUDE_MODES.contains(&h.claude_permission_mode.as_str()) {
			bail!(
				"[handoff] claude_permission_mode: {:?} is none of settings, {}",
				h.claude_permission_mode,
				CLAUDE_MODES.join(", ")
			)
		}
		let mut groups = std::collections::BTreeSet::new();
		for g in &self.groups {
			if !is_name(&g.name) || !groups.insert(&g.name) {
				bail!("group name {:?} must be lowercase kebab-case and listed once", g.name)
			}
			if let Some(p) = OWN_ONLY
				.iter()
				.find(|p| g.allow.contains(p) || g.introduced_allow.iter().flatten().any(|x| x == *p))
			{
				bail!(
					"group {}: `{p}` is only for own peers outside groups; remove it from the group",
					g.name
				)
			}
		}
		if let Some(p) = OWN_ONLY.iter().find(|p| self.policy.introduced_allow.contains(p)) {
			bail!("[policy] introduced_allow: `{p}` is only for own peers outside groups; remove it")
		}
		let mut seen = std::collections::BTreeSet::new();
		for p in &self.peers {
			if !is_name(&p.name) {
				bail!("peer name {:?} must be lowercase kebab-case", p.name)
			}
			if p.name == self.name || !seen.insert(&p.name) {
				bail!("peer {} is listed twice or is this node", p.name)
			}
			if let Some(g) = p.group.as_ref().filter(|g| !groups.contains(g)) {
				bail!("peer {} is in group {g}, which has no [[group]] table", p.name)
			}
		}
		for c in &self.capabilities {
			if c.id.is_empty() || c.id.split('/').any(|s| s.is_empty() || s != s.to_lowercase()) {
				bail!("capability id {:?} must be lowercase segments joined by /", c.id)
			}
			if c.runner.as_ref().is_some_and(|r| r.run.trim().is_empty()) {
				bail!("capability {} has a runner without `run`", c.id)
			}
		}
		Ok(())
	}

	/// Write `config.toml` (whole file; comments are not kept: use `edit_peers` to change peers).
	pub fn save(&self, paths: &Paths) -> Result<()> {
		paths.ensure()?;
		let f = paths.config_file();
		let tmp = f.with_extension("toml.tmp");
		std::fs::write(&tmp, toml::to_string_pretty(self)?)?;
		std::fs::rename(&tmp, &f)?;
		Ok(())
	}

	/// A peer by name.
	pub fn peer(&self, name: &str) -> Option<&PeerConfig> {
		self.peers.iter().find(|p| p.name == name)
	}

	/// A peer by key.
	pub fn peer_by_key(&self, key: &PublicKey) -> Option<&PeerConfig> {
		self.peers.iter().find(|p| p.key == *key)
	}

	/// A group by name.
	pub fn group(&self, name: &str) -> Option<&GroupConfig> {
		self.groups.iter().find(|g| g.name == name)
	}

	/// CPUs per job after defaults.
	pub fn cpus_per_job(&self, cpus: u32) -> u32 {
		if self.jobs.cpus_per_job == 0 {
			(cpus / 2).max(1)
		} else {
			self.jobs.cpus_per_job.min(cpus.max(1))
		}
	}

	/// Most CPUs one job may ask for, after defaults.
	pub fn cpus_max(&self, cpus: u32) -> u32 {
		match self.jobs.max_cpus_per_job {
			0 => self.cpus_per_job(cpus),
			n => n.min(cpus.max(1)),
		}
	}

	/// Workspace root after defaults.
	pub fn workdir(&self, paths: &Paths) -> PathBuf {
		if self.jobs.workdir.is_empty() {
			paths.workspaces()
		} else {
			expand_home(&self.jobs.workdir)
		}
	}

	/// Add or replace a peer in `config.toml`, keeping the rest of the file (comments included) as it is.
	pub fn upsert_peer(paths: &Paths, peer: &PeerConfig) -> Result<()> {
		edit::upsert_peer(&paths.config_file(), peer)
	}

	/// Add a peer to `config.toml` unless `refuse`, given the config as it is on disk, names a reason; checked under
	/// the file's lock, so no other edit comes between. Returns that reason.
	pub fn add_peer_unless(
		paths: &Paths,
		peer: &PeerConfig,
		refuse: impl FnOnce(&Config) -> Option<String>,
	) -> Result<Option<String>> {
		edit::add_peer_unless(&paths.config_file(), peer, refuse)
	}

	/// Change the key of peer `name` in `config.toml`, keeping the rest of the file as it is. Returns whether the peer
	/// was there.
	pub fn set_peer_key(paths: &Paths, name: &str, key: &PublicKey) -> Result<bool> {
		edit::set_peer_key(&paths.config_file(), name, key)
	}

	/// Remove a peer from `config.toml`, keeping the rest of the file as it is. Returns whether it was there.
	pub fn remove_peer(paths: &Paths, name: &str) -> Result<bool> {
		edit::remove_peer(&paths.config_file(), name)
	}

	/// Add a `[[group]]` with `group`'s values unless one with its name exists (which is kept as it is). Returns
	/// whether it was added.
	pub fn ensure_group(paths: &Paths, group: &GroupConfig) -> Result<bool> {
		edit::ensure_group(&paths.config_file(), group)
	}

	/// Remove a `[[group]]` and every peer in it. Returns the removed peers' names, or `None` when there was no
	/// such group.
	pub fn remove_group(paths: &Paths, name: &str) -> Result<Option<Vec<String>>> {
		edit::remove_group(&paths.config_file(), name)
	}

	/// Add a new `[[group]]` (`group create`), keeping the rest of the file; refuses a name the config has.
	pub fn create_group(paths: &Paths, group: &GroupConfig) -> Result<()> {
		edit::create_group(&paths.config_file(), group)
	}

	/// Change the keys `edit` gives in `[[group]] name` (`group set`), keeping the rest of the file. Returns the
	/// group before and after.
	pub fn set_group(paths: &Paths, name: &str, edit: &GroupEdit) -> Result<(GroupConfig, GroupConfig)> {
		edit::set_group(&paths.config_file(), name, edit)
	}

	/// Remove peer `peer` of group `group` with its key (`group kick`); refuses a peer of another group or of none.
	pub fn kick(paths: &Paths, group: &str, peer: &str) -> Result<()> {
		edit::kick(&paths.config_file(), group, peer)
	}

	/// Name this node `name`, keeping the rest of the file. Only for a node no other one knows yet.
	pub fn rename(paths: &Paths, name: &str) -> Result<()> {
		edit::rename(&paths.config_file(), name)
	}

	/// Set `[hub] at`, keeping the rest of the file.
	pub fn set_hub(paths: &Paths, at: &str) -> Result<()> {
		edit::set_key(&paths.config_file(), "hub.at", Some(at.into())).map(|_| ())
	}

	/// Add `addr` to `[listen] tcp` unless it is there, keeping the rest of the file. Returns whether it was added.
	pub fn add_listen(paths: &Paths, addr: &str) -> Result<bool> {
		edit::add_listen(&paths.config_file(), addr)
	}

	/// Set settable `key` to `text` (`None`: back to its default), keeping the rest of the file; refuses a value out
	/// of bounds and a file that would not load. Returns whether the file changed.
	pub fn set_key(paths: &Paths, key: &settable::Key, text: Option<&str>) -> Result<bool> {
		let value = text.map(|t| key.parse(t)).transpose()?;
		edit::set_key(&paths.config_file(), key.name, value)
	}

	/// Add rights `add` to and remove `remove` from the `allow` of peer `name` (`peer allow`), keeping the rest of
	/// the file. Returns its `allow` before and after.
	pub fn peer_allow(
		paths: &Paths,
		name: &str,
		add: &[Permission],
		remove: &[Permission],
	) -> Result<(Vec<Permission>, Vec<Permission>)> {
		edit::peer_allow(&paths.config_file(), name, add, remove)
	}
}

mod edit;
mod sandbox;
pub mod settable;
pub mod text;

#[cfg(test)]
mod hostile;

pub use sandbox::{SandboxBackend, SandboxConfig, SandboxMode};

/// Lowercase kebab-case: `[a-z0-9]+(-[a-z0-9]+)*`.
pub fn is_name(s: &str) -> bool {
	!s.is_empty()
		&& !s.starts_with('-')
		&& !s.ends_with('-')
		&& !s.contains("--")
		&& s.chars()
			.all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-')
}

/// This machine's host name as a node name (lowercase, other characters turned into `-`).
pub fn default_node_name() -> String {
	let raw = std::fs::read_to_string("/proc/sys/kernel/hostname")
		.or_else(|_| std::fs::read_to_string("/etc/hostname"))
		.unwrap_or_else(|_| os::hostname());
	let mut out = String::new();
	for c in raw.trim().to_lowercase().chars() {
		if c.is_ascii_alphanumeric() {
			out.push(c);
		} else if !out.ends_with('-') && !out.is_empty() {
			out.push('-');
		}
	}
	let out = out.trim_end_matches('-').to_string();
	if out.is_empty() { "node".into() } else { out }
}

/// `~/x` and `$HOME/x` become absolute.
pub fn expand_home(s: &str) -> PathBuf {
	let home = home_dir().unwrap_or_default();
	if let Some(rest) = s.strip_prefix("~/").or_else(|| s.strip_prefix("$HOME/")) {
		home.join(rest)
	} else if s == "~" || s == "$HOME" {
		home
	} else {
		PathBuf::from(s)
	}
}

/// Fill `{name}` placeholders.
pub fn fill(template: &str, vars: &[(&str, &str)]) -> String {
	let mut s = template.to_string();
	for (k, v) in vars {
		s = s.replace(&format!("{{{k}}}"), v);
	}
	s
}

/// Load `identity.key`, or create it (mode 600) when missing.
pub fn load_or_create_identity(paths: &Paths, name: &str) -> Result<Identity> {
	let f = paths.identity_file();
	match std::fs::read_to_string(&f) {
		Ok(s) => Identity::from_seed_hex(name, &s).with_context(|| format!("reading {}", f.display())),
		Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
			paths.ensure()?;
			let id = Identity::generate(name);
			let tmp = f.with_extension("tmp");
			std::fs::write(&tmp, id.seed_hex() + "\n")?;
			set_mode(&tmp, 0o600)?;
			std::fs::rename(&tmp, &f)?;
			Ok(id)
		}
		Err(e) => Err(e).with_context(|| format!("reading {}", f.display())),
	}
}

/// First run: write a default config named `name` (or the host name) unless one exists, and the identity.
pub fn init(paths: &Paths, name: Option<&str>) -> Result<(Config, Identity)> {
	paths.ensure()?;
	let cfg = if paths.config_file().exists() {
		Config::load(paths)?
	} else {
		let n = name.map(str::to_string).unwrap_or_else(default_node_name);
		if !is_name(&n) {
			bail!("name {n:?} must be lowercase kebab-case")
		}
		let c = Config {
			name: n,
			..Default::default()
		};
		c.save(paths)?;
		c
	};
	let id = load_or_create_identity(paths, &cfg.name)?;
	Ok((cfg, id))
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn invite_mdns_is_on_unless_the_config_turns_it_off() {
		let d = |t: &str| {
			toml::from_str::<Config>(&format!("name = \"a\"\n{t}"))
				.unwrap()
				.discovery
		};
		assert!(d("").invite_mdns && d("[discovery]\nmdns = true").invite_mdns);
		assert!(!d("[discovery]\ninvite_mdns = false").invite_mdns);
		assert!(!d("").mdns);
	}

	#[test]
	fn a_moved_claude_session_takes_only_a_named_permission_mode() {
		let c = |m: &str| toml::from_str::<Config>(&format!("name = \"a\"\n[handoff]\nclaude_permission_mode = {m:?}"));
		assert_eq!(Config::default().handoff.claude_permission_mode, "settings");
		assert!(c("acceptEdits").unwrap().validate().is_ok());
		assert!(c("settings").unwrap().validate().is_ok());
		for bad in ["", "-d", "--dangerously-skip-permissions", "Default"] {
			assert!(c(bad).unwrap().validate().is_err(), "{bad:?}");
		}
	}

	#[test]
	fn init_load_roundtrip() {
		let d = tempfile::tempdir().unwrap();
		let p = Paths::from_home(d.path());
		let (c, id) = init(&p, Some("alpha")).unwrap();
		assert_eq!(c.name, "alpha");
		let again = load_or_create_identity(&p, "alpha").unwrap();
		assert_eq!(again.public(), id.public());
		let c2 = Config::load(&p).unwrap();
		assert_eq!(c2, c);
	}

	#[test]
	fn socket_dir_moves_only_the_sockets() {
		let d = tempfile::tempdir().unwrap();
		let p = Paths::from_home(d.path());
		init(&p, Some("alpha")).unwrap();
		assert_eq!(p.socket(), p.state_dir.join("daemon.sock"));
		let short = d.path().join("s");
		let text = std::fs::read_to_string(p.config_file()).unwrap();
		assert!(text.contains("socket_dir = \"\""), "{text}");
		std::fs::write(
			p.config_file(),
			text.replace("socket_dir = \"\"", &format!("socket_dir = '{}'", short.display())),
		)
		.unwrap();
		let p = Paths::from_home(d.path());
		assert_eq!(p.socket(), short.join("daemon.sock"));
		assert_eq!(p.link_socket(), short.join("link.sock"));
		assert_eq!(p.log(), p.state_dir.join("daemon.log"), "only the sockets move");
		assert_eq!(Config::load(&p).unwrap().daemon.socket_dir, short.display().to_string());
	}

	#[cfg(unix)]
	#[test]
	fn folders_are_private_and_owned() {
		use std::os::unix::fs::PermissionsExt;
		let d = tempfile::tempdir().unwrap();
		let p = Paths::from_home(d.path());
		p.ensure().unwrap();
		for dir in [&p.config_dir, &p.state_dir, &p.cache_dir, &p.run_dir] {
			assert_eq!(
				std::fs::metadata(dir).unwrap().permissions().mode() & 0o777,
				0o700,
				"{dir:?}"
			);
		}
		let me = rustix::process::geteuid().as_raw();
		assert!(check_owned(&p.run_dir, None).is_ok());
		let err = check_owned(&p.run_dir, Some(me + 1)).unwrap_err().to_string();
		assert!(err.contains("not to this user"), "{err}");
		let open = d.path().join("open");
		std::fs::create_dir(&open).unwrap();
		set_mode(&open, 0o777).unwrap();
		assert!(
			check_owned(&open, None)
				.unwrap_err()
				.to_string()
				.contains("writable by other users")
		);
		std::os::unix::fs::symlink(&p.run_dir, d.path().join("link")).unwrap();
		assert!(check_owned(&d.path().join("link"), None).is_err());
	}

	#[test]
	fn names_and_fill() {
		assert!(
			is_name("desktop") && is_name("my-node-2") && !is_name("Desktop") && !is_name("a--b") && !is_name("-a")
		);
		assert_eq!(
			fill(
				"ssh {peer} link --from {self}",
				&[("peer", "server"), ("self", "desktop")]
			),
			"ssh server link --from desktop"
		);
	}

	#[test]
	fn parses_full_example() {
		let k = Identity::generate("x").public();
		let text = format!(
			r#"
name = "laptop"
[jobs]
max_jobs = 0
[[peer]]
name = "desktop"
key = "{k}"
allow = ["message", "jobs"]
dial = {{ ssh = "ssh desktop shared-compute link --from {{self}}" }}
[[capability]]
id = "vm/windows-11"
probe = "true"
exclusive = true
[capability.runner]
run = "echo {{cmd}}"
stop_idle_min = 30
"#
		);
		let c: Config = toml::from_str(&text).unwrap();
		c.validate().unwrap();
		assert_eq!(c.jobs.max_jobs, Some(0));
		assert_eq!(c.jobs.ceiling(16), 0);
		assert_eq!(c.jobs.nice, 10, "defaults fill the rest of a table");
		assert!(c.peer("desktop").unwrap().may(Permission::Jobs));
		assert_eq!(
			c.peer("desktop").unwrap().send,
			ALL_GRANTS,
			"existing configs keep sending everything"
		);
		assert!(c.policy.introduced_send.is_empty(), "introduced nodes get nothing");
		assert!(matches!(c.peer("desktop").unwrap().dial, Some(DialSpec::Ssh(_))));
		assert_eq!(c.capabilities[0].runner.as_ref().unwrap().stop_idle_min, Some(30));
	}

	#[test]
	fn an_unset_max_jobs_stays_unset_and_follows_admit() {
		let d = tempfile::tempdir().unwrap();
		let p = Paths::from_home(d.path());
		let (c, _) = init(&p, Some("alpha")).unwrap();
		let text = std::fs::read_to_string(p.config_file()).unwrap();
		assert!(
			!text.contains("max_jobs") && text.contains("admit = \"slots\""),
			"{text}"
		);
		assert_eq!(Config::load(&p).unwrap().jobs.max_jobs, None, "unset survives a save");
		assert_eq!(c.jobs.ceiling(16), 2, "slots: today's two");
		let load = |extra: &str| -> JobsConfig {
			toml::from_str::<Config>(&format!("name = \"a\"\n[jobs]\nadmit = \"load\"\n{extra}"))
				.unwrap()
				.jobs
		};
		assert_eq!(
			(load("").ceiling(16), load("").ceiling(0)),
			(16, 1),
			"load: the CPU count"
		);
		assert_eq!(load("max_jobs = 6").ceiling(16), 6);
		assert_eq!(load("max_jobs = 0").ceiling(16), 0, "0 still runs nothing");
	}

	#[test]
	fn notes_are_only_for_own_peers_outside_groups() {
		let k = Identity::generate("x").public();
		let g = Identity::generate("y").public();
		let base = format!(
			"name = \"a\"\n[[group]]\nname = \"team\"\n{{GROUP}}\n[[peer]]\nname = \"own\"\nkey = \"{k}\"\nallow = \
			 [\"message\", \"notes\"]\n[[peer]]\nname = \"guest\"\nkey = \"{g}\"\ngroup = \"team\"\nallow = \
			 [\"message\", \"notes\"]\n{{POLICY}}"
		);
		let parse =
			|group: &str, policy: &str| Config::parse(&base.replace("{GROUP}", group).replace("{POLICY}", policy));
		let c = parse("", "").unwrap();
		assert!(c.peer("own").unwrap().may(Permission::Notes));
		assert!(
			!c.peer("guest").unwrap().may(Permission::Notes),
			"a group peer's own list only narrows the group's"
		);
		assert!(!Config::default().policy.introduced_allow.contains(&Permission::Notes));
		for (group, policy) in [
			("allow = [\"message\", \"notes\"]", ""),
			("introduced_allow = [\"notes\"]", ""),
			("", "[policy]\nintroduced_allow = [\"message\", \"notes\"]"),
			("allow = [\"message\", \"workspace\"]", ""),
			("introduced_allow = [\"workspace\"]", ""),
			("", "[policy]\nintroduced_allow = [\"workspace\"]"),
		] {
			let e = parse(group, policy).unwrap_err().to_string();
			assert!(e.contains("only for own peers outside groups"), "{group} {policy}: {e}");
		}
	}

	#[test]
	fn group_settings_round_trip_and_keep_closed_defaults() {
		let key = Identity::generate("guest").public();
		let text = format!(
			r#"name = "owner"
[[group]]
name = "team"
allow = ["message", "introduce", "jobs", "store", "tunnel"]
send = ["jobs", "store", "notify"]
sandbox = false
share_sessions = true
[[peer]]
name = "guest"
key = "{key}"
group = "team"
"#
		);
		let wide = Config::parse(&text).unwrap();
		let round_trip = Config::parse(&toml::to_string(&wide).unwrap()).unwrap();
		let group = round_trip.group("team").unwrap();
		assert_eq!(
			group.allow,
			[
				Permission::Message,
				Permission::Introduce,
				Permission::Jobs,
				Permission::Store,
				Permission::Tunnel
			]
		);
		assert_eq!(group.send, [Grant::Jobs, Grant::Store, Grant::Notify]);
		assert!(!group.sandbox && group.share_sessions);
		let guest = round_trip.peer("guest").unwrap();
		assert_eq!(guest.allow, group.allow);
		assert_eq!(guest.send, group.send);

		let closed = Config::parse(&format!(
			"name = \"owner\"\n[[group]]\nname = \"team\"\n[[peer]]\nname = \"guest\"\nkey = \"{key}\"\ngroup = \"team\""
		))
		.unwrap();
		let group = closed.group("team").unwrap();
		assert_eq!(group.allow, [Permission::Message, Permission::Introduce]);
		assert!(group.send.is_empty() && group.sandbox && !group.share_sessions);
		let guest = closed.peer("guest").unwrap();
		assert_eq!(guest.allow, group.allow);
		assert!(guest.send.is_empty());
	}
}
