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
	/// From `SHARED_COMPUTE_HOME` (all three folders inside it), else the XDG variables, else `~/.config`,
	/// `~/.local/state`, `~/.cache`, each with a `shared-compute` subfolder.
	pub fn resolve() -> Result<Self> {
		if let Some(h) = std::env::var_os("SHARED_COMPUTE_HOME").filter(|h| !h.is_empty()) {
			return Ok(Self::from_home(Path::new(&h)));
		}
		let home = home_dir()?;
		let xdg = |var: &str, def: &str| {
			std::env::var_os(var)
				.filter(|v| !v.is_empty())
				.map_or_else(|| home.join(def), PathBuf::from)
		};
		Ok(Self::with_sockets(
			xdg("XDG_CONFIG_HOME", ".config").join("shared-compute"),
			xdg("XDG_STATE_HOME", ".local/state").join("shared-compute"),
			xdg("XDG_CACHE_HOME", ".cache").join("shared-compute"),
		))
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
	/// Raw mesh links from other nodes on this machine (`DialSpec::Unix`).
	pub fn link_socket(&self) -> PathBuf {
		self.run_dir.join("link.sock")
	}
	/// The single-instance lock.
	pub fn lock(&self) -> PathBuf {
		self.state_dir.join("daemon.lock")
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
	/// Origin-side hash cache.
	pub fn hash_cache(&self) -> PathBuf {
		self.cache_dir.join("hashes.jsonl")
	}
}

/// The user's home folder.
pub fn home_dir() -> Result<PathBuf> {
	std::env::var_os("HOME")
		.filter(|h| !h.is_empty())
		.map(PathBuf::from)
		.ok_or_else(|| anyhow!("HOME is not set"))
}

/// Refuse `p` unless user `uid` (default: this process's) owns it, it is not a symlink, and, for a folder, nobody
/// else may write in it: a socket, or a socket folder, someone else controls could stand in for the daemon.
pub fn check_owned(p: &Path, uid: Option<u32>) -> Result<()> {
	use std::os::unix::fs::MetadataExt;
	let m = std::fs::symlink_metadata(p).with_context(|| format!("reading {}", p.display()))?;
	let me = uid.unwrap_or_else(|| rustix::process::geteuid().as_raw());
	if m.file_type().is_symlink() {
		bail!("{} is a symlink", p.display())
	}
	if m.uid() != me {
		bail!("{} belongs to uid {}, not to this user ({me})", p.display(), m.uid())
	}
	if m.is_dir() && m.mode() & 0o022 != 0 {
		bail!("{} is writable by other users", p.display())
	}
	Ok(())
}

fn set_mode(p: &Path, mode: u32) -> Result<()> {
	use std::os::unix::fs::PermissionsExt;
	std::fs::set_permissions(p, std::fs::Permissions::from_mode(mode)).with_context(|| format!("chmod {}", p.display()))
}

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
}

impl Default for PolicyConfig {
	fn default() -> Self {
		Self {
			introduced_allow: vec![Permission::Message],
			introduced_send: Vec::new(),
		}
	}
}

/// `[jobs]`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct JobsConfig {
	/// Most jobs at once here; 0 never runs jobs.
	pub max_jobs: u32,
	/// CPUs each job is pinned to; 0 means half the CPUs.
	pub cpus_per_job: u32,
	/// Niceness of jobs.
	pub nice: i32,
	/// Whether placement may choose this node without `--on`.
	pub auto_place: bool,
	/// Workspace root; empty means `<cache>/ws`.
	pub workdir: String,
	/// Most data sent per job, in MB; a bigger upload is refused.
	pub max_upload_mb: u64,
	/// Kill a job whose origin has been unreachable this long.
	pub orphan_grace_s: u64,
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
}

impl Default for JobsConfig {
	fn default() -> Self {
		Self {
			max_jobs: 2,
			cpus_per_job: 0,
			nice: 10,
			auto_place: true,
			workdir: String::new(),
			max_upload_mb: 2048,
			orphan_grace_s: 60,
			max_runtime_s: 6 * 3600,
			weight: 1.0,
			probe_tools: [
				"cargo", "rustc", "python3", "node", "bun", "deno", "go", "java", "dotnet", "gcc", "clang", "cmake",
				"make", "docker", "podman", "ollama", "php", "uv",
			]
			.map(String::from)
			.to_vec(),
			workspace_max_gb: 50,
			sandbox: SandboxMode::Group,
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
	/// Chat messages accepted from one node per hour.
	pub chat_per_hour: u64,
	/// Chat bytes accepted from one node per hour, in MB.
	pub chat_mb_per_hour: u64,
	/// Longest chat text accepted (and sent), in KB.
	pub chat_text_kb: u64,
	/// Unread messages kept from one node; more are dropped until some are read.
	pub unread_per_node: u64,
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
			notices_per_minute: 10,
			notify_commands: 2,
		}
	}
}

/// `[presence]`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct PresenceConfig {
	/// `x11` (idle time and focused window from the X server), `command` (`idle_command` prints idle ms), `none`.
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
			source: "x11".into(),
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
}

impl std::fmt::Display for Permission {
	fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
		f.write_str(match self {
			Self::Message => "message",
			Self::Jobs => "jobs",
			Self::Introduce => "introduce",
			Self::Store => "store",
			Self::Tunnel => "tunnel",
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
		let c: Self = toml::from_str(&text).with_context(|| format!("parsing {}", f.display()))?;
		c.validate()?;
		Ok(c)
	}

	/// Check names, duplicates and runner commands.
	pub fn validate(&self) -> Result<()> {
		if !is_name(&self.name) {
			bail!("name {:?} must be lowercase kebab-case", self.name)
		}
		let mut seen = std::collections::BTreeSet::new();
		for p in &self.peers {
			if !is_name(&p.name) {
				bail!("peer name {:?} must be lowercase kebab-case", p.name)
			}
			if p.name == self.name || !seen.insert(&p.name) {
				bail!("peer {} is listed twice or is this node", p.name)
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

	/// CPUs per job after defaults.
	pub fn cpus_per_job(&self, cpus: u32) -> u32 {
		if self.jobs.cpus_per_job == 0 {
			(cpus / 2).max(1)
		} else {
			self.jobs.cpus_per_job.min(cpus.max(1))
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

	/// Remove a peer from `config.toml`, keeping the rest of the file as it is. Returns whether it was there.
	pub fn remove_peer(paths: &Paths, name: &str) -> Result<bool> {
		edit::remove_peer(&paths.config_file(), name)
	}
}

mod edit;
mod sandbox;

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
		.unwrap_or_else(|_| "node".into());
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
			text.replace("socket_dir = \"\"", &format!("socket_dir = \"{}\"", short.display())),
		)
		.unwrap();
		let p = Paths::from_home(d.path());
		assert_eq!(p.socket(), short.join("daemon.sock"));
		assert_eq!(p.link_socket(), short.join("link.sock"));
		assert_eq!(p.log(), p.state_dir.join("daemon.log"), "only the sockets move");
		assert_eq!(Config::load(&p).unwrap().daemon.socket_dir, short.display().to_string());
	}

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
		assert_eq!(c.jobs.max_jobs, 0);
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
}
