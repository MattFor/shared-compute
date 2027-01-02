//! What this node offers: built-in probes (OS, architecture, CPU, memory, disk, GPUs, display, tools, containers),
//! declared capabilities from the config (with their probes), load sampling, presence, and the PATH probes and
//! jobs use.

use sc_config::{Config, Paths, os};
use sc_proto::{CapState, Capability, Load, Presence};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::Mutex;
use std::time::Duration;

mod meter;
mod net;
mod parse;
mod presence;
mod sys;
#[cfg(unix)]
mod x11;
#[cfg(windows)]
#[path = "x11_none.rs"]
mod x11;

pub use meter::{Measure, Meter, TEST_LOAD_ENV};
pub use net::{classify_path, net_info};

/// The desktop session's variables (`DISPLAY` and friends on Linux) when the daemon itself has none; empty when
/// there is no session, and always on macOS and Windows, which need none passed on.
pub fn find_desktop_env() -> BTreeMap<String, String> {
	sys::desktop_env()
}

/// Desktop variables from [`find_desktop_env`] still reach their session bus. A new login starts a new bus, and a
/// command given the old address cannot show anything.
pub fn desktop_env_live(env: &BTreeMap<String, String>) -> bool {
	presence::has_live_bus(env)
}

/// How long one probe may run.
const PROBE_TIMEOUT: Duration = Duration::from_secs(5);

/// One GPU of this node, as its toolkit names it. Only this node's executor knows it: no other node is told.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GpuDevice {
	/// The id of its capability (`gpu/nvidia/rtx-4090`).
	pub cap: String,
	/// The variable that limits a program to some devices.
	pub var: &'static str,
	/// Its name in that variable.
	pub id: String,
}

/// Probes this node. Cheap facts are read on every call; tool versions and declared probes are cached
/// (`refresh` re-runs them; declared probes are re-checked every 5 minutes by the daemon).
pub struct Prober {
	cfg: Config,
	workdir: PathBuf,
	path_env: String,
	cached: Vec<Capability>,
	devices: Vec<GpuDevice>,
	desktop: BTreeMap<String, String>,
	x11: Mutex<Option<x11::X11>>,
	sampler: Mutex<sys::Sampler>,
	/// The battery as the last `refresh` read it, where it is not read on every sample.
	slow_battery: Option<bool>,
}

impl Prober {
	/// Set up with the config and the PATH from `resolve_path`.
	pub fn new(cfg: &Config, paths: &Paths, path_env: &str) -> Self {
		Self {
			cfg: cfg.clone(),
			workdir: cfg.workdir(paths),
			path_env: path_env.to_string(),
			cached: Vec::new(),
			devices: Vec::new(),
			desktop: BTreeMap::new(),
			x11: Mutex::new(None),
			sampler: Mutex::default(),
			slow_battery: None,
		}
	}

	/// Run every probe now (tools, GPUs, declared probes) and return all capabilities. Probes run with a 5 s
	/// timeout each, in parallel, with `path_env` as PATH; a failing probe yields no capability, never an error.
	pub async fn refresh(&mut self) -> Vec<Capability> {
		let mut set = tokio::task::JoinSet::new();
		let path = self.path_env.clone();
		let gpus = tokio::spawn(gpus(path.clone()));
		for tool in self.cfg.jobs.probe_tools.clone() {
			set.spawn(tool_cap(path.clone(), tool));
		}
		let packages = package_managers(&path);
		for engine in ["docker", "podman"] {
			set.spawn(container_cap(path.clone(), engine));
		}
		set.spawn(ollama_caps(path.clone()));
		if self.cfg.jobs.root {
			let path = path.clone();
			set.spawn(async move { vec![sys::root(&path).await] });
		}
		set.spawn(sandbox_caps(self.cfg.sandbox.clone(), path.clone()));
		let mut caps = packages;
		while let Some(r) = set.join_next().await {
			caps.extend(r.unwrap_or_default());
		}
		let found = gpus.await.unwrap_or_default();
		caps.extend(found.gpus);
		self.devices = found.devices;
		self.slow_battery = found.on_battery;
		// Declared ones last: they replace a built-in capability with the same id.
		let mut set = tokio::task::JoinSet::new();
		for (i, c) in self.cfg.capabilities.iter().cloned().enumerate() {
			set.spawn(declared_cap(path.clone(), c, i));
		}
		let mut declared: Vec<(usize, Capability)> = Vec::new();
		while let Some(r) = set.join_next().await {
			declared.extend(r.ok());
		}
		declared.sort_by_key(|(i, _)| *i);
		caps.extend(declared.into_iter().map(|(_, c)| c));
		self.cached = caps;
		self.caps()
	}

	/// The capabilities from the last `refresh`.
	pub fn caps(&self) -> Vec<Capability> {
		let mut all = BTreeMap::new();
		for c in self.static_caps().into_iter().chain(self.cached.iter().cloned()) {
			all.insert(c.id.clone(), c);
		}
		all.into_values().collect()
	}

	/// The GPUs of the last `refresh` that can be told apart.
	pub fn gpu_devices(&self) -> Vec<GpuDevice> {
		self.devices.clone()
	}

	/// Current load: CPUs, load average (on Windows the busy share of the CPUs instead), memory, free disk in the
	/// workspace folder, battery, weight. A [`TEST_LOAD_ENV`] file replaces the CPUs, load and memory.
	#[allow(clippy::needless_update)] // Load may gain fields
	pub fn load(&self) -> Load {
		let s = self.sampler.lock().unwrap_or_else(|e| e.into_inner()).sample();
		let mut l = Load {
			cpus: std::thread::available_parallelism().map_or(1, |n| n.get() as u32),
			load1: s.load1,
			mem_total_mb: s.mem_total_mb,
			mem_avail_mb: s.mem_avail_mb,
			disk_free_mb: disk_free_mb(&self.workdir),
			on_battery: sys::on_battery(self.slow_battery),
			weight: self.cfg.jobs.weight,
			..Default::default()
		};
		if let Some(f) = meter::fake_from_env() {
			f.apply_load(&mut l);
		}
		l
	}

	/// Who is at this machine now, for choosing where notices go. Cheap; called every heartbeat.
	pub fn presence(&self) -> Presence {
		let p = &self.cfg.presence;
		let other = |idle_ms| (idle_ms, false, None);
		let (idle_ms, real_input, focus) = match p.source.as_str() {
			"x11" => self
				.x11_presence()
				.map_or(other(None), |s| (s.idle_ms, s.real_input, s.focus)),
			"ioreg" => other(sys::idle_ms(&self.path_env)),
			"command" => other(presence::idle_from_command(
				&p.idle_command,
				&self.path_env,
				&self.desktop,
			)),
			_ => other(None),
		};
		Presence {
			idle_ms,
			real_input,
			remote_viewer: presence::is_remote_viewer(focus.as_deref(), &p.remote_clients),
			focus,
			can_notify: !self.cfg.notify.command.is_empty(),
			can_fallback: !self.cfg.notify.fallback_command.is_empty(),
			priority: p.priority,
			..Default::default()
		}
	}

	/// Use this desktop session's variables (from `find_desktop_env`) for the display and presence, instead of
	/// the daemon's own environment (which has none when it was started over ssh).
	pub fn set_desktop_env(&mut self, env: BTreeMap<String, String>) {
		self.desktop = env;
		self.x11 = Mutex::new(None);
	}

	/// A desktop variable: from `set_desktop_env`, else this process's environment.
	fn desktop_var(&self, k: &str) -> Option<String> {
		self.desktop
			.get(k)
			.cloned()
			.or_else(|| std::env::var(k).ok())
			.filter(|v| !v.is_empty())
	}

	fn x11_presence(&self) -> Option<x11::Seen> {
		let display = self.desktop_var("DISPLAY")?;
		let xauth = self.desktop_var("XAUTHORITY").map(PathBuf::from).or_else(|| {
			let home = sc_config::home_dir().ok()?;
			Some(home.join(".Xauthority"))
		});
		let mut x = self.x11.lock().unwrap_or_else(|e| e.into_inner());
		// One retry on a fresh connection: the X server may have restarted since the last call.
		for _ in 0..2 {
			if x.is_none() {
				*x = x11::X11::open(&display, xauth.as_deref());
			}
			match x.as_mut()?.query() {
				Some(seen) => return Some(seen),
				None => *x = None,
			}
		}
		None
	}

	/// OS (with its version where the OS says), architecture, CPU and display: read on every call.
	fn static_caps(&self) -> Vec<Capability> {
		let (os, arch) = os_arch();
		let mut os_cap = cap(&format!("os/{os}"), "operating system");
		if os == "linux" && android_kernel() {
			os_cap.attrs.insert("kernel".into(), "android".into());
		}
		sys::os_details(&mut os_cap);
		let mut caps = vec![os_cap, cap(&format!("arch/{arch}"), "CPU architecture")];
		caps.extend(sys::cpu());
		if x11_socket_exists(self.desktop_var("DISPLAY").as_deref(), Path::new("/tmp/.X11-unix")) {
			caps.push(cap("display/x11", "X11 display"));
		}
		if self.desktop_var("WAYLAND_DISPLAY").is_some() {
			caps.push(cap("display/wayland", "Wayland display"));
		}
		caps
	}
}

/// `(os, arch)` as reported in `NodeInfo` (`linux`/`android`/`macos`, `x86_64`/`aarch64`).
pub fn os_arch() -> (String, String) {
	let os = os_name(
		std::env::consts::OS,
		android_kernel(),
		Path::new("/etc/os-release").exists(),
	);
	(os.to_string(), std::env::consts::ARCH.to_string())
}

/// The OS host name.
pub fn hostname() -> String {
	os::hostname()
}

/// The PATH for probes and jobs (see DESIGN.md, PATH).
pub async fn resolve_path(cfg: &Config) -> String {
	match fresh_path(cfg).await {
		Some(p) => p,
		None if !cfg.env.path.is_empty() => cfg.env.path.clone(),
		None => with_own_path(None),
	}
}

/// [`resolve_path`] again while the daemon runs, since what somebody installs may change it. On Unix it starts the
/// login shell with the user's own profile, so it is for a request of a person, not for a timer. `None` when the config
/// sets it, or when the login shell (the registry on Windows) does not say it: the old one then stays.
pub async fn fresh_path(cfg: &Config) -> Option<String> {
	if !cfg.env.path.is_empty() {
		return None;
	}
	sys::login_path().await.map(|p| with_own_path(Some(&p)))
}

fn with_own_path(login: Option<&str>) -> String {
	merge_path(
		login,
		sc_config::home_dir().ok().as_deref(),
		&std::env::var("PATH").unwrap_or_default(),
	)
}

/// The user's login shell's PATH (`$SHELL -lc`), on Unix.
#[cfg_attr(windows, allow(dead_code))]
pub(crate) async fn login_shell_path() -> Option<String> {
	let set = std::env::var("SHELL").ok().filter(|s| !s.is_empty());
	let shell = match set {
		Some(s) => Some(s),
		None => sys::login_shell().await.filter(|s| !s.is_empty()),
	};
	// A service account's shell (`nologin`) says nothing, and some shells know no `-lc`: `sh` then does.
	if let Some(p) = shell_path(shell.map(PathBuf::from)).await {
		return Some(p);
	}
	shell_path(Some(sh(&std::env::var("PATH").unwrap_or_default()))).await
}

/// The `PATH` that `shell` has as a login shell.
#[cfg_attr(windows, allow(dead_code))]
async fn shell_path(shell: Option<PathBuf>) -> Option<String> {
	// The marker skips anything a login profile prints before the PATH.
	let script = "printf '\\n__sc_path__=%s' \"$PATH\"";
	run(&shell?, &["-lc", script], None, &[]).await.and_then(|o| {
		o.stdout
			.rsplit_once("__sc_path__=")
			.map(|(_, p)| p.trim_end().to_string())
	})
}

/// Where installers put programs in the home folder, whatever the system.
const HOME_BINS: [&str; 6] = [
	".local/bin",
	".cargo/bin",
	"go/bin",
	".bun/bin",
	".deno/bin",
	".nix-profile/bin",
];

/// The login shell's PATH, then [`HOME_BINS`] and [`sys::BINS`], then our own; no repeats. The added ones need not
/// exist yet: a job may install the first tool there while the daemon runs.
fn merge_path(login: Option<&str>, home: Option<&Path>, own: &str) -> String {
	let extra: Vec<String> = home
		.into_iter()
		.flat_map(|h| HOME_BINS.map(|b| os::join_rel(h, b)))
		.map(|d| d.to_string_lossy().into_owned())
		.chain(sys::BINS.iter().map(|b| b.to_string()))
		.collect();
	let mut out: Vec<&str> = Vec::new();
	for d in login
		.unwrap_or("")
		.split(os::PATH_SEP)
		.chain(extra.iter().map(String::as_str))
		.chain(own.split(os::PATH_SEP))
	{
		if !d.is_empty() && !out.contains(&d) {
			out.push(d);
		}
	}
	out.join(os::PATH_SEP)
}

/// Lowercase, every run of other characters turned into one `-`.
pub fn slug(s: &str) -> String {
	let mut out = String::new();
	for c in s.to_lowercase().chars() {
		if c.is_ascii_alphanumeric() {
			out.push(c);
		} else if !out.is_empty() && !out.ends_with('-') {
			out.push('-');
		}
	}
	out.trim_end_matches('-').to_string()
}

fn cap(id: &str, description: &str) -> Capability {
	Capability {
		id: id.into(),
		description: description.into(),
		..Default::default()
	}
}

fn android_kernel() -> bool {
	Path::new("/system/build.prop").exists() || std::env::var_os("ANDROID_ROOT").is_some_and(|v| !v.is_empty())
}

/// A Linux distribution userland on an Android kernel (proot) is `linux`; plain Android (Termux) is `android`.
fn os_name(target_os: &'static str, android_kernel: bool, linux_userland: bool) -> &'static str {
	match target_os {
		"linux" | "android" if android_kernel => {
			if linux_userland {
				"linux"
			} else {
				"android"
			}
		}
		other => other,
	}
}

/// `cpu/<vendor>` with `cores` and `model` from `/proc/cpuinfo`.
#[cfg_attr(any(target_os = "macos", windows), allow(dead_code))]
fn parse_cpuinfo(text: &str) -> Option<Capability> {
	let field = |k: &str| {
		text.lines()
			.filter_map(|l| l.split_once(':'))
			.find(|(a, _)| a.trim() == k)
			.map(|(_, v)| v.trim().to_string())
			.filter(|v| !v.is_empty())
	};
	let vendor = match (field("vendor_id"), field("CPU implementer")) {
		(Some(v), _) => match v.as_str() {
			"GenuineIntel" => "intel".into(),
			"AuthenticAMD" => "amd".into(),
			other => slug(other),
		},
		(None, Some(imp)) => match imp.to_lowercase().as_str() {
			"0x41" => "arm".into(),
			"0x42" => "broadcom".into(),
			"0x48" => "hisilicon".into(),
			"0x4e" => "nvidia".into(),
			"0x51" => "qualcomm".into(),
			"0x53" => "samsung".into(),
			"0x61" => "apple".into(),
			"0xc0" => "ampere".into(),
			other => slug(other),
		},
		(None, None) => return None,
	};
	let mut c = cap(&format!("cpu/{vendor}"), "CPU");
	let cores = text
		.lines()
		.filter(|l| l.split(':').next().is_some_and(|k| k.trim() == "processor"))
		.count();
	if cores > 0 {
		c.attrs.insert("cores".into(), cores.to_string());
	}
	if let Some(m) = field("model name")
		.or_else(|| field("Model"))
		.or_else(|| field("Hardware"))
	{
		c.description = m.clone();
		c.attrs.insert("model".into(), m);
	}
	Some(c)
}

/// `(busy, total, CPUs)` from `/proc/stat`: jiffies of all CPUs together, idle and I/O wait counting as not busy,
/// and how many CPUs it lists.
#[cfg_attr(any(target_os = "macos", windows), allow(dead_code))]
fn parse_proc_stat(text: &str) -> Option<(u64, u64, u32)> {
	let first = text.lines().find(|l| l.starts_with("cpu "))?;
	// user nice system idle iowait irq softirq steal (guest time is inside user already).
	let v: Vec<u64> = first
		.split_whitespace()
		.skip(1)
		.take(8)
		.map(|x| x.parse().ok())
		.collect::<Option<_>>()?;
	if v.len() < 4 {
		return None;
	}
	let total: u64 = v.iter().sum();
	let idle = v[3] + v.get(4).copied().unwrap_or(0);
	let cpus = text
		.lines()
		.filter(|l| {
			l.strip_prefix("cpu")
				.is_some_and(|r| r.starts_with(|c: char| c.is_ascii_digit()))
		})
		.count() as u32;
	Some((total - idle, total, cpus.max(1)))
}

/// `(MemTotal, MemAvailable)` in MB.
#[cfg_attr(any(target_os = "macos", windows), allow(dead_code))]
fn parse_meminfo(text: &str) -> (u64, u64) {
	let kb = |k: &str| {
		text.lines()
			.find_map(|l| l.strip_prefix(k))
			.and_then(|v| v.trim_start_matches(':').split_whitespace().next()?.parse::<u64>().ok())
			.unwrap_or(0)
	};
	(kb("MemTotal") / 1024, kb("MemAvailable") / 1024)
}

/// Free disk for unprivileged users in the nearest existing folder of `dir`.
fn disk_free_mb(dir: &Path) -> u64 {
	dir.ancestors()
		.find(|d| d.exists())
		.and_then(os::free_disk)
		.map_or(0, |b| b / (1024 * 1024))
}

/// The batteries of this machine that discharge, as folders under `root` (`/sys/class/power_supply`). The battery
/// of a wireless mouse or a headset (`scope` is `Device`) powers only that device.
pub fn discharging(root: &Path) -> Vec<PathBuf> {
	let batteries = std::fs::read_dir(root)
		.into_iter()
		.flatten()
		.flatten()
		.map(|e| e.path());
	batteries
		.filter(|p| {
			let is = |f: &str, v: &str| std::fs::read_to_string(p.join(f)).is_ok_and(|t| t.trim() == v);
			is("type", "Battery") && is("status", "Discharging") && !is("scope", "Device")
		})
		.collect()
}

/// `DISPLAY` is local (`:N`, `:N.S`, `unix:N`) and its socket exists under `socket_dir`.
fn x11_socket_exists(display: Option<&str>, socket_dir: &Path) -> bool {
	let Some((host, rest)) = display.and_then(|d| d.rsplit_once(':')) else {
		return false;
	};
	let n = rest.split('.').next().unwrap_or("");
	(host.is_empty() || host == "unix")
		&& !n.is_empty()
		&& n.chars().all(|c| c.is_ascii_digit())
		&& socket_dir.join(format!("X{n}")).exists()
}

/// The first dotted number in `text` (`go1.22.1` gives `1.22.1`, `v20.11.0` gives `20.11.0`).
fn first_version(text: &str) -> Option<String> {
	let b = text.as_bytes();
	let mut i = 0;
	while i < b.len() {
		if b[i].is_ascii_digit() && (i == 0 || !b[i - 1].is_ascii_digit()) {
			let mut j = i;
			while j < b.len()
				&& (b[j].is_ascii_digit() || (b[j] == b'.' && b.get(j + 1).is_some_and(u8::is_ascii_digit)))
			{
				j += 1;
			}
			if text[i..j].contains('.') {
				return Some(text[i..j].to_string());
			}
			i = j;
		}
		i += 1;
	}
	None
}

/// An executable named `name` in `path_env`.
fn which(name: &str, path_env: &str) -> Option<PathBuf> {
	os::which(name, path_env)
}

struct Output {
	ok: bool,
	stdout: String,
	stderr: String,
}

/// Run a program with `PATH` set (when given) and a 5 s limit; `None` when it could not run or timed out. A timed
/// out probe is killed with its whole process group.
async fn run(prog: &Path, args: &[&str], path_env: Option<&str>, env: &[(&str, &str)]) -> Option<Output> {
	run_for(prog, args, path_env, env, PROBE_TIMEOUT).await
}

/// `run` with another time limit.
async fn run_for(
	prog: &Path,
	args: &[&str],
	path_env: Option<&str>,
	env: &[(&str, &str)],
	limit: Duration,
) -> Option<Output> {
	let mut cmd = std::process::Command::new(prog);
	cmd.args(args);
	run_cmd(cmd, path_env, env, limit).await
}

/// Run a command (see `run`).
async fn run_cmd(
	mut std_cmd: std::process::Command,
	path_env: Option<&str>,
	env: &[(&str, &str)],
	limit: Duration,
) -> Option<Output> {
	os::own_group(&mut std_cmd);
	let mut cmd = tokio::process::Command::from(std_cmd);
	cmd.stdin(Stdio::null())
		.stdout(Stdio::piped())
		.stderr(Stdio::piped())
		.kill_on_drop(true);
	if let Some(p) = path_env {
		cmd.env("PATH", p);
	}
	cmd.envs(env.iter().copied());
	let mut tries = 0;
	let child = loop {
		match cmd.spawn() {
			// A file written a moment ago stays busy while another thread's fork still holds it (ETXTBSY).
			Err(e) if e.kind() == std::io::ErrorKind::ExecutableFileBusy && tries < 5 => {
				tries += 1;
				tokio::time::sleep(Duration::from_millis(20)).await;
			}
			r => break r.ok()?,
		}
	};
	let pid = child.id();
	// Kept alive past a timeout: the tree is killed while its root still runs (Windows finds it through the root).
	let wait = child.wait_with_output();
	tokio::pin!(wait);
	match tokio::time::timeout(limit, &mut wait).await {
		Ok(Ok(o)) => Some(Output {
			ok: o.status.success(),
			stdout: String::from_utf8_lossy(&o.stdout).into_owned(),
			stderr: String::from_utf8_lossy(&o.stderr).into_owned(),
		}),
		Ok(Err(_)) => None,
		Err(_) => {
			if let Some(pid) = pid {
				os::kill_tree(pid);
			}
			None
		}
	}
}

/// Run a program to completion with `PATH` set and a time limit, without an async runtime; its stdout when it
/// exits 0. A program that overruns is killed with its whole process group.
pub(crate) fn run_sync(
	prog: &Path,
	args: &[&str],
	path_env: &str,
	env: &[(&str, &str)],
	limit: Duration,
) -> Option<String> {
	let mut cmd = std::process::Command::new(prog);
	cmd.args(args);
	run_sync_cmd(cmd, path_env, env, limit)
}

/// Run a command to completion (see `run_sync`).
pub(crate) fn run_sync_cmd(
	mut cmd: std::process::Command,
	path_env: &str,
	env: &[(&str, &str)],
	limit: Duration,
) -> Option<String> {
	use std::io::Read;
	cmd.env("PATH", path_env)
		.envs(env.iter().copied())
		.stdin(Stdio::null())
		.stdout(Stdio::piped())
		.stderr(Stdio::null());
	os::own_group(&mut cmd);
	let mut tries = 0;
	let mut child = loop {
		match cmd.spawn() {
			// See `run`: a just-written file can be busy for a moment.
			Err(e) if e.kind() == std::io::ErrorKind::ExecutableFileBusy && tries < 5 => {
				tries += 1;
				std::thread::sleep(Duration::from_millis(20));
			}
			r => break r.ok()?,
		}
	};
	// Read while it runs: a full pipe would stall a chatty program until the limit.
	let mut pipe = child.stdout.take()?;
	let reader = std::thread::spawn(move || {
		let mut buf = Vec::new();
		let _ = pipe.read_to_end(&mut buf);
		buf
	});
	let deadline = std::time::Instant::now() + limit;
	let status = loop {
		match child.try_wait() {
			Ok(Some(s)) => break s,
			Ok(None) if std::time::Instant::now() < deadline => std::thread::sleep(Duration::from_millis(10)),
			_ => {
				os::kill_tree(child.id());
				let _ = child.wait();
				return None;
			}
		}
	};
	let out = reader.join().ok()?;
	status.success().then(|| String::from_utf8_lossy(&out).into_owned())
}

/// `tool/<name>` with the version from the first line of `--version` (`version` for go, `-version` for java).
async fn tool_cap(path_env: String, name: String) -> Vec<Capability> {
	let Some(prog) = which(&name, &path_env) else {
		return vec![];
	};
	let arg = match name.as_str() {
		"go" => "version",
		"java" => "-version",
		_ => "--version",
	};
	let mut c = cap(&format!("tool/{}", slug(&name)), &name);
	let out = run(&prog, &[arg], Some(&path_env), &[]).await;
	// macOS ships stubs in /usr/bin (java, and python3 or git without the command line tools) and Windows has some of
	// the Store (python, python3) that only say how to install the real tool: there one whose version command fails
	// does not count. One that is only slow (python3's first start on a busy Mac) does.
	if cfg!(any(target_os = "macos", windows)) && out.as_ref().is_some_and(|o| !o.ok) {
		return vec![];
	}
	// macOS calls clang gcc too.
	if name == "gcc" && out.as_ref().is_some_and(|o| o.stdout.contains("clang")) {
		return vec![];
	}
	if let Some(o) = out {
		// Some tools (java) print their version to stderr.
		let text = if o.stdout.trim().is_empty() { o.stderr } else { o.stdout };
		c.version = text.lines().find(|l| !l.trim().is_empty()).and_then(first_version);
	}
	vec![c]
}

/// Package managers: the program, how it installs without a question, and whether that takes root.
const PACKAGE_MANAGERS: [(&str, &str, bool); 19] = [
	("apt-get", "apt-get install -y NAME", true),
	("dnf", "dnf install -y NAME", true),
	("yum", "yum install -y NAME", true),
	("rpm-ostree", "rpm-ostree install -y --apply-live NAME", true),
	("zypper", "zypper --non-interactive install NAME", true),
	("pacman", "pacman -S --needed --noconfirm NAME", true),
	("apk", "apk add NAME", true),
	("xbps-install", "xbps-install -y NAME", true),
	("emerge", "emerge --ask=n NAME", true),
	("eopkg", "eopkg install -y NAME", true),
	("opkg", "opkg install NAME", true),
	("snap", "snap install NAME", true),
	(
		"nix",
		"nix --extra-experimental-features 'nix-command flakes' profile install nixpkgs#NAME",
		false,
	),
	("guix", "guix install NAME", false),
	("brew", "brew install NAME", false),
	("port", "port -N install NAME", true),
	(
		"winget",
		"winget install --exact --id NAME --silent --disable-interactivity --accept-package-agreements \
		 --accept-source-agreements",
		false,
	),
	("scoop", "scoop install NAME", false),
	("choco", "choco install -y NAME", true),
];

/// `pkg/NAME` for each package manager on `path_env`, with the command that installs (`install`) and whether it takes
/// root (`root`). Nothing is run.
fn package_managers(path_env: &str) -> Vec<Capability> {
	let has = |p: &str| which(p, path_env).is_some();
	PACKAGE_MANAGERS
		.iter()
		// Fedora keeps `yum` as another name of dnf.
		.filter(|(p, ..)| has(p) && !(*p == "yum" && has("dnf")))
		.map(|(p, install, root)| {
			let who = if *root { " as root" } else { "" };
			let mut c = cap(&format!("pkg/{p}"), &format!("installs with `{install}`{who}"));
			c.attrs.insert("install".into(), (*install).into());
			c.attrs.insert("root".into(), if *root { "yes" } else { "no" }.into());
			c
		})
		.collect()
}

/// What a job installed since the last probe: the `tool/NAME` of each of `tools`, and each `pkg/NAME`, that is on
/// `path_env` and not in `have`. It runs nothing when there are none.
pub async fn new_tools(tools: &[String], path_env: &str, have: &[Capability]) -> Vec<Capability> {
	let mut new = package_managers(path_env);
	new.retain(|p| !have.iter().any(|c| c.id == p.id));
	for t in tools {
		let id = format!("tool/{}", slug(t));
		if !have.iter().any(|c| c.id == id) {
			new.extend(tool_cap(path_env.into(), t.clone()).await);
		}
	}
	new
}

/// The scheduled task that runs a job's command as an administrator on Windows (`shared-compute allow-root`).
pub const ROOT_TASK: &str = "shared-compute-root";

/// `root/METHOD`, ready: `words` go before a command that needs root (attribute `run`).
fn root_as(method: &str, words: &str, what: &str) -> Capability {
	let how = match words {
		"" => "type the command as it is".to_string(),
		w => format!("type `{w}` before the command"),
	};
	let mut c = cap(&format!("root/{method}"), &format!("{how}; {what}"));
	c.attrs.insert("run".into(), words.into());
	c
}

/// `root/METHOD`, down: the owner has not allowed it on this machine yet.
fn root_down(method: &str) -> Capability {
	let mut c = cap(
		&format!("root/{method}"),
		"not allowed yet: the owner follows `shared-compute allow-root` on that machine",
	);
	c.state = CapState::Down;
	c
}

/// The commands behind `(root) NOPASSWD:` or `(ALL...) NOPASSWD:` in what `sudo -l` prints, cut to 150 characters.
#[cfg_attr(windows, allow(dead_code))]
fn passwordless(list: &str) -> String {
	let rules: Vec<&str> = list
		.lines()
		.filter_map(|l| l.split_once("NOPASSWD:"))
		.filter(|(user, _)| ["(root", "(ALL"].iter().any(|u| user.trim_start().starts_with(u)))
		.map(|(_, commands)| commands.trim())
		.collect();
	rules.join(", ").chars().take(150).collect()
}

/// `container/<engine>` when `<engine> info` succeeds.
async fn container_cap(path_env: String, engine: &'static str) -> Vec<Capability> {
	let Some(prog) = which(engine, &path_env) else {
		return vec![];
	};
	match run(&prog, &["info"], Some(&path_env), &[]).await {
		Some(o) if o.ok => vec![cap(&format!("container/{engine}"), &format!("{engine} containers"))],
		_ => vec![],
	}
}

/// `ai/ollama/<model>` for every model `ollama list` shows.
async fn ollama_caps(path_env: String) -> Vec<Capability> {
	let Some(prog) = which("ollama", &path_env) else {
		return vec![];
	};
	match run(&prog, &["list"], Some(&path_env), &[]).await {
		Some(o) if o.ok => parse_ollama_list(&o.stdout),
		_ => vec![],
	}
}

fn parse_ollama_list(text: &str) -> Vec<Capability> {
	text.lines()
		.skip(1)
		.filter_map(|l| l.split_whitespace().next())
		.map(|name| {
			let mut c = cap(&format!("ai/ollama/{}", slug(name)), &format!("ollama model {name}"));
			c.attrs.insert("model".into(), name.into());
			c
		})
		.collect()
}

/// `sandbox/bwrap` and `sandbox/podman` for the sandboxes that work here and `[sandbox] backend` allows: bwrap must
/// start a throwaway sandbox (user namespaces may be off), podman must be able to hold a job to its limits
/// ([`podman_limits`]); without `[sandbox] image` pulled locally (podman runs with `--pull=never`) or the options
/// jobs use it is listed `Down` with what to do. Executors run sandboxed jobs only with a backend listed `Ready`.
pub async fn sandbox_caps(cfg: sc_config::SandboxConfig, path_env: String) -> Vec<Capability> {
	use sc_config::SandboxBackend as B;
	let mut caps = Vec::new();
	// bubblewrap is Linux only; podman runs in a VM on macOS and Windows, which jobs here do not use (yet).
	if cfg!(any(target_os = "macos", windows)) {
		return caps;
	}
	let bwrap = [
		"--unshare-all",
		"--die-with-parent",
		"--ro-bind",
		"/",
		"/",
		"--proc",
		"/proc",
		"--dev",
		"/dev",
		"true",
	];
	if matches!(cfg.backend, B::Auto | B::Bwrap)
		&& let Some(p) = which("bwrap", &path_env)
		&& run(&p, &bwrap, Some(&path_env), &[]).await.is_some_and(|o| o.ok)
	{
		caps.push(cap("sandbox/bwrap", "bubblewrap sandbox for jobs"));
	}
	if matches!(cfg.backend, B::Auto | B::Podman)
		&& let Some(p) = which("podman", &path_env)
		&& let Some(o) = run(&p, &["info", "--format", "json"], Some(&path_env), &[]).await
		&& o.ok
		&& podman_limits(&o.stdout)
	{
		let (has_image, has_options) = tokio::join!(
			podman_has_image(&p, &cfg.image, &path_env),
			podman_has_options(&p, &path_env),
		);
		// Down, not left out: placement and refusals then say what to do on this node.
		let down = if !has_options {
			Some("podman is too old for jobs (no 'run --timeout' or 'rm --time'): install podman 4.0 or newer".into())
		} else if cfg.image.is_empty() {
			Some("no [sandbox] image is set: set one and run 'podman pull IMAGE' on this node".into())
		} else if !has_image {
			Some(format!(
				"podman image {0} is missing: run 'podman pull {0}' on this node",
				cfg.image
			))
		} else {
			None
		};
		let mut c = cap("sandbox/podman", "podman sandbox for jobs");
		if let Some(d) = down {
			c.description = d;
			c.state = CapState::Down;
		}
		c.attrs.insert("image".into(), cfg.image);
		caps.push(c);
	}
	caps
}

/// Whether `[sandbox] image` is already pulled in podman's local storage (`--pull=never` never fetches it).
async fn podman_has_image(prog: &Path, image: &str, path_env: &str) -> bool {
	!image.is_empty()
		&& run(prog, &["image", "exists", "--", image], Some(path_env), &[])
			.await
			.is_some_and(|o| o.ok)
}

/// Whether this podman takes the options jobs use: `run --timeout` (podman 3.2) and `rm --time` (podman 4.0).
async fn podman_has_options(prog: &Path, path_env: &str) -> bool {
	let has = |args: &'static [&'static str], flag: &'static str| async move {
		run(prog, args, Some(path_env), &[]).await.is_some_and(|o| {
			o.ok && o
				.stdout
				.split_whitespace()
				.any(|w| w == flag || w.strip_prefix(flag).is_some_and(|r| r.starts_with('=')))
		})
	};
	let (timeout, time) = tokio::join!(has(&["run", "--help"], "--timeout"), has(&["rm", "--help"], "--time"));
	timeout && time
}

/// Whether podman can hold a job to `--memory`, `--pids-limit` and `--cpus`: cgroup v2 with the `memory`, `pids` and
/// `cpu` controllers delegated, and the systemd cgroup manager. On cgroup v1 rootless podman ignores the limits;
/// without a controller it drops that limit or fails each job; without a systemd user session it falls back to
/// `cgroupfs` and ignores all three. Reads `host.cgroupVersion`, `host.cgroupControllers` and `host.cgroupManager`
/// from `podman info --format json` (libpod `define.HostInfo`); output without them counts as no.
fn podman_limits(json: &str) -> bool {
	let Ok(v) = serde_json::from_str::<serde_json::Value>(json) else {
		return false;
	};
	let host = &v["host"];
	let have = host["cgroupControllers"].as_array().map_or(&[][..], Vec::as_slice);
	host["cgroupVersion"] == "v2"
		&& host["cgroupManager"] == "systemd"
		&& ["memory", "pids", "cpu"].iter().all(|c| have.iter().any(|h| h == c))
}

/// A POSIX shell: the one on `path_env` (Android has no `/bin/sh`), else `/bin/sh`.
pub(crate) fn sh(path_env: &str) -> PathBuf {
	which("sh", path_env).unwrap_or_else(|| "/bin/sh".into())
}

/// A `[[capability]]`: probe exit 0 is `Ready`, otherwise `Startable` when its runner can start it, else `Down`.
#[allow(clippy::needless_update)] // Capability may gain fields
async fn declared_cap(path_env: String, c: sc_config::CapabilityConfig, i: usize) -> (usize, Capability) {
	let state = match &c.probe {
		None => CapState::Ready,
		Some(probe) => match run_cmd(os::shell(&sh(&path_env), probe), Some(&path_env), &[], PROBE_TIMEOUT).await {
			Some(o) if o.ok => CapState::Ready,
			_ if c.runner.as_ref().is_some_and(|r| r.start.is_some()) => CapState::Startable,
			_ => CapState::Down,
		},
	};
	let mut attrs = c.attrs;
	// Windows refuses sandboxed jobs, so it never offers a runner as a sandbox.
	if c.sandbox_ok && !cfg!(windows) {
		attrs.insert("sandbox_ok".into(), "true".into());
	}
	let cap = Capability {
		id: c.id,
		version: c.version,
		attrs,
		description: c.description,
		runner: c.runner.is_some(),
		exclusive: c.exclusive,
		state,
		..Default::default()
	};
	(i, cap)
}

/// NVIDIA GPUs from `nvidia-smi` (and `gpu/cuda` when `nvcc` exists), the others from what the OS lists (see
/// `sys::slow`), with the battery state when the OS gives it there.
async fn gpus(path_env: String) -> sys::Slow {
	let (mut caps, mut devices) = (Vec::new(), Vec::new());
	if let Some(prog) = which("nvidia-smi", &path_env) {
		let q = "--query-gpu=name,memory.total,memory.used,utilization.gpu,driver_version,uuid";
		// It fails as a whole when one card does: the lines of the others still count.
		if let Some(o) = run(&prog, &[q, "--format=csv,noheader,nounits"], Some(&path_env), &[]).await {
			(caps, devices) = parse_nvidia_smi(&o.stdout);
		}
	}
	if let Some(prog) = which("nvcc", &path_env) {
		let mut c = cap("gpu/cuda", "CUDA toolkit");
		if let Some(o) = run(&prog, &["--version"], Some(&path_env), &[]).await {
			c.version = o.stdout.lines().find(|l| l.contains("release")).and_then(first_version);
		}
		caps.push(c);
	}
	let have_nvidia = caps.iter().any(|c| c.id.starts_with("gpu/nvidia/"));
	let slow = sys::slow(&path_env, have_nvidia).await;
	caps.extend(slow.gpus);
	devices.extend(slow.devices);
	sys::Slow {
		gpus: caps,
		devices,
		on_battery: slow.on_battery,
	}
}

/// Identical cards share one capability with a `count` attribute.
fn bump_count(x: &mut Capability) {
	let n = x.attrs.get("count").and_then(|n| n.parse::<u32>().ok()).unwrap_or(1) + 1;
	x.attrs.insert("count".into(), n.to_string());
}

fn push_gpu(caps: &mut Vec<Capability>, c: Capability) {
	match caps.iter_mut().find(|x| x.id == c.id) {
		Some(x) => bump_count(x),
		None => caps.push(c),
	}
}

/// `name, memory.total, memory.used, utilization.gpu, driver_version, uuid` lines. A card that fails has an error in
/// place of its UUID, or a line of its own: it is left out.
fn parse_nvidia_smi(csv: &str) -> (Vec<Capability>, Vec<GpuDevice>) {
	let (mut caps, mut devices) = (Vec::new(), Vec::new());
	for line in csv.lines() {
		let f: Vec<&str> = line.split(',').map(str::trim).collect();
		let [name, total, used, util, driver, uuid] = f[..] else {
			continue;
		};
		if !uuid.starts_with("GPU-") {
			continue;
		}
		let model: Vec<&str> = name
			.split_whitespace()
			.filter(|w| !w.eq_ignore_ascii_case("nvidia") && !w.eq_ignore_ascii_case("geforce"))
			.collect();
		let mut c = cap(&format!("gpu/nvidia/{}", slug(&model.join(" "))), name);
		let num = |s: &str| s.parse::<u64>().ok();
		if let Some(t) = num(total) {
			c.attrs.insert("mem_mb".into(), t.to_string());
			if let Some(u) = num(used) {
				c.attrs.insert("mem_free_mb".into(), t.saturating_sub(u).to_string());
			}
		}
		if num(util).is_some() {
			c.attrs.insert("util".into(), util.into());
		}
		if !driver.is_empty() {
			c.attrs.insert("driver".into(), driver.into());
		}
		devices.push(GpuDevice {
			cap: c.id.clone(),
			var: "CUDA_VISIBLE_DEVICES",
			id: uuid.into(),
		});
		push_gpu(&mut caps, c);
	}
	(caps, devices)
}

/// The AMD GPUs ROCm can use, from `root` (the KFD topology's `nodes`), numbered as ROCm numbers them: every node with
/// a `gpu_id`, in order. Their capability ids are those of [`drm_gpus`].
#[cfg_attr(any(target_os = "macos", windows), allow(dead_code))]
fn kfd_gpus(root: &Path) -> Vec<GpuDevice> {
	let mut nodes: Vec<(u32, PathBuf)> = std::fs::read_dir(root)
		.into_iter()
		.flatten()
		.flatten()
		.filter_map(|e| Some((e.file_name().to_str()?.parse().ok()?, e.path())))
		.collect();
	nodes.sort();
	nodes
		.iter()
		.filter(|(_, p)| {
			std::fs::read_to_string(p.join("gpu_id")).is_ok_and(|s| s.trim().parse::<u64>().is_ok_and(|id| id > 0))
		})
		.enumerate()
		.filter_map(|(i, (_, p))| {
			let props = std::fs::read_to_string(p.join("properties")).ok()?;
			let prop = |k: &str| -> Option<u32> {
				let mut words = props.lines().map(str::split_whitespace);
				words.find_map(|mut w| (w.next() == Some(k)).then(|| w.next()?.parse().ok())?)
			};
			(prop("vendor_id") == Some(0x1002)).then_some(())?;
			Some(GpuDevice {
				cap: format!("gpu/amd/{}", slug(&format!("{:#06x}", prop("device_id")?))),
				var: "ROCR_VISIBLE_DEVICES",
				id: i.to_string(),
			})
		})
		.collect()
}

/// GPUs under `root` (`/sys/class/drm`) by PCI vendor: AMD, Intel, and NVIDIA unless `nvidia-smi` already listed
/// them. Each comes with its card name (`card0`) for `rocm-smi` naming.
#[cfg_attr(any(target_os = "macos", windows), allow(dead_code))]
fn drm_gpus(root: &Path, skip_nvidia: bool) -> Vec<(String, Capability)> {
	let mut cards: Vec<(String, PathBuf)> = std::fs::read_dir(root)
		.into_iter()
		.flatten()
		.flatten()
		.filter_map(|e| {
			let n = e.file_name().to_string_lossy().into_owned();
			let digits = n.strip_prefix("card")?;
			(!digits.is_empty() && digits.chars().all(|c| c.is_ascii_digit())).then(|| (n, e.path().join("device")))
		})
		.collect();
	cards.sort();
	let mut out: Vec<(String, Capability)> = Vec::new();
	for (card, dev) in cards {
		let read = |f: &str| {
			std::fs::read_to_string(dev.join(f))
				.map(|s| s.trim().to_lowercase())
				.unwrap_or_default()
		};
		let vendor = match read("vendor").as_str() {
			"0x1002" => "amd",
			"0x8086" => "intel",
			"0x10de" if !skip_nvidia => "nvidia",
			_ => continue,
		};
		let device = read("device");
		if device.is_empty() {
			continue;
		}
		let mut c = cap(
			&format!("gpu/{vendor}/{}", slug(&device)),
			&format!("{vendor} GPU {device}"),
		);
		let bytes = |f: &str| read(f).parse::<u64>().ok();
		if let Some(t) = bytes("mem_info_vram_total") {
			c.attrs.insert("mem_mb".into(), (t / (1024 * 1024)).to_string());
			if let Some(u) = bytes("mem_info_vram_used") {
				c.attrs
					.insert("mem_free_mb".into(), (t.saturating_sub(u) / (1024 * 1024)).to_string());
			}
		}
		match out.iter_mut().find(|(_, x)| x.id == c.id) {
			Some((_, x)) => bump_count(x),
			None => out.push((card, c)),
		}
	}
	out
}

/// Add `name` from `rocm-smi --showproductname --json` (`{"card0": {"Card Series": ...}}`).
#[cfg_attr(any(target_os = "macos", windows), allow(dead_code))]
fn name_amd_cards(cards: &mut [(String, Capability)], json: &str) {
	let Ok(serde_json::Value::Object(v)) = serde_json::from_str::<serde_json::Value>(json) else {
		return;
	};
	for (card, c) in cards.iter_mut() {
		let name = v.get(card.as_str()).and_then(|o| o.as_object()).and_then(|o| {
			o.iter()
				.find(|(k, _)| k.eq_ignore_ascii_case("card series"))
				.and_then(|(_, n)| n.as_str())
		});
		if let Some(n) = name {
			c.description = n.to_string();
			c.attrs.insert("name".into(), n.to_string());
		}
	}
}

// Fake tools are shell scripts and fake `/proc` and `/sys` trees: Unix only. `parse` has its own tests.
#[cfg(test)]
#[cfg(unix)]
mod tests;
