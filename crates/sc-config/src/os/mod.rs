//! What differs between operating systems, behind one set of functions: file modes and ownership, opening files
//! without following links, free disk, finding programs, the shell for configured commands, process groups and
//! killing a whole tree of processes. One module per OS family; nothing outside this folder needs a `cfg` for these.

#[cfg(unix)]
#[path = "unix.rs"]
mod imp;
#[cfg(windows)]
#[path = "windows.rs"]
mod imp;

pub use imp::*;

use std::ffi::OsStr;
use std::path::{Path, PathBuf};

/// Whether this OS's usual file systems ignore case in names (`.GIT` is `.git`).
pub const CASE_INSENSITIVE: bool = cfg!(any(windows, target_os = "macos"));

/// Whether a path part names `name` on this OS's file systems.
pub fn name_is(part: &str, name: &str) -> bool {
	if CASE_INSENSITIVE {
		part.eq_ignore_ascii_case(name)
	} else {
		part == name
	}
}

/// Open a file for reading without following a link in its last part.
pub fn open_nofollow(p: &Path) -> std::io::Result<std::fs::File> {
	refuse_link(no_follow(std::fs::OpenOptions::new().read(true)).open(p)?)
}

/// Room on one file system.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct DiskSpace {
	/// Bytes this user may still write.
	pub free: u64,
	/// Inodes in all (0 when the file system has no fixed number).
	pub inodes: u64,
	/// Inodes this user may still take.
	pub inodes_free: u64,
}

/// The CPUs that this process may run on (`Cpus_allowed_list` of Linux); empty: not known, so any.
pub fn allowed_cpus() -> Vec<u32> {
	let text = std::fs::read_to_string("/proc/self/status").unwrap_or_default();
	let line = text.lines().find_map(|l| l.strip_prefix("Cpus_allowed_list:"));
	let mut all = Vec::new();
	for part in line.unwrap_or_default().trim().split(',') {
		let (a, b) = part.split_once('-').unwrap_or((part, part));
		if let (Ok(a), Ok(b)) = (a.parse::<u32>(), b.parse::<u32>()) {
			all.extend(a..=b);
		}
	}
	all
}

/// Available memory in MB: `/proc/meminfo` on Linux and Android, the OS's counters on macOS and Windows.
pub fn mem_avail_mb() -> Option<u64> {
	#[cfg(any(target_os = "macos", windows))]
	{
		let mut s = sysinfo::System::new();
		s.refresh_memory();
		Some(s.available_memory() >> 20)
	}
	#[cfg(not(any(target_os = "macos", windows)))]
	{
		let text = std::fs::read_to_string("/proc/meminfo").ok()?;
		let line = text.lines().find(|l| l.starts_with("MemAvailable:"))?;
		Some(line.split_whitespace().nth(1)?.parse::<u64>().ok()? / 1024)
	}
}

/// The 1-minute load average: `/proc/loadavg` on Linux and Android, the OS's counter on macOS; `None` on Windows,
/// which has none.
pub fn load1() -> Option<f64> {
	#[cfg(target_os = "macos")]
	{
		Some(sysinfo::System::load_average().one)
	}
	#[cfg(windows)]
	{
		None
	}
	#[cfg(not(any(target_os = "macos", windows)))]
	{
		std::fs::read_to_string("/proc/loadavg")
			.ok()?
			.split_whitespace()
			.next()?
			.parse()
			.ok()
	}
}

/// Free bytes for this user on the file system holding `p`.
pub fn free_disk(p: &Path) -> Option<u64> {
	disk_space(p).map(|s| s.free)
}

/// The separator between folders in `PATH`.
pub const PATH_SEP: &str = if cfg!(windows) { ";" } else { ":" };

/// The folders of a `PATH` value, empty ones left out.
pub fn split_path(path_env: &str) -> impl Iterator<Item = PathBuf> + '_ {
	std::env::split_paths(OsStr::new(path_env)).filter(|d| !d.as_os_str().is_empty())
}

/// An executable named `name` in one of `path_env`'s folders (on Windows `name.exe`, `.com`, `.cmd` or `.bat`).
/// A name with a path separator is never looked up.
pub fn which(name: &str, path_env: &str) -> Option<PathBuf> {
	if name.contains('/') || name.contains(std::path::MAIN_SEPARATOR) {
		return None;
	}
	let names = exe_candidates(name);
	split_path(path_env).find_map(|d| {
		names
			.iter()
			.map(|n| d.join(n))
			.find(|p| std::fs::metadata(p).is_ok_and(|m| m.is_file() && executable(&m)))
	})
}

/// The last part of a path written with `/` or (on Windows) `\`, without an executable suffix, lowercased on
/// Windows: what a process is called (`/usr/bin/node` and `C:\nodejs\node.exe` are both `node`).
pub fn program_name(s: &str) -> String {
	let base = s.rsplit(['/', std::path::MAIN_SEPARATOR]).next().unwrap_or(s);
	strip_exe(base)
}

/// `path` with the parts of `rel` (always `/`-separated, as on the wire) joined one by one, so the result uses this
/// OS's separators.
pub fn join_rel(root: &Path, rel: &str) -> PathBuf {
	let mut p = root.to_path_buf();
	p.extend(rel.split('/').filter(|c| !c.is_empty()));
	p
}

/// A path relative to some root, written with `/` whatever this OS uses; `None` when a part is not UTF-8.
pub fn rel_string(rel: &Path) -> Option<String> {
	let parts: Option<Vec<&str>> = rel.components().map(|c| c.as_os_str().to_str()).collect();
	Some(parts?.join("/"))
}

/// The environment variable that marks every process one job command started, with a value of its own.
pub const RUN_MARK: &str = "SHARED_COMPUTE_RUN";

/// Prefix of systemd transient scope names used for jobs (also recognized by `daemon --detach` to leave a job scope).
pub const JOB_SCOPE_PREFIX: &str = "sc-job-";

/// A delegated Linux cgroup v2 setup usable to isolate each non-podman job in a scope of its own and kill it through
/// `cgroup.kill`. Always `None` on other operating systems or where no subtree is delegated to this user.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct CgroupKill {
	/// Path to `systemd-run`.
	pub systemd_run: PathBuf,
	/// Parent slice folder under `/sys/fs/cgroup` where transient user scopes land (e.g. `.../app.slice`).
	pub slice: PathBuf,
	/// Path to `env`, used to strip systemd's D-Bus variables before execing an unsandboxed job.
	pub env_prog: PathBuf,
	/// The socket `systemd-run` reached at the probe; once it is gone (the user manager stopped), jobs run unwrapped.
	pub bus: Option<PathBuf>,
	/// This node's part of its scope names (`sc-job-TAG-...`), so a start sweeps only its own; empty: no sweep.
	pub tag: String,
}

impl CgroupKill {
	/// Cgroup folder of a transient scope unit `unit` (without `.scope`).
	pub fn scope_dir(&self, unit: &str) -> PathBuf {
		self.slice.join(format!("{unit}.scope"))
	}

	/// A new job scope's unit name.
	pub fn unit(&self) -> String {
		format!("{JOB_SCOPE_PREFIX}{}-{}", self.tag, sc_proto::MsgId::random())
	}

	/// The same setup for one job that outlives the daemon: [`CgroupKill::kill_leftovers`] of it reaches only that job.
	pub fn of_job(&self, job: &str) -> Self {
		Self {
			tag: format!("{}-{job}", self.tag),
			..self.clone()
		}
	}

	/// Whether the user manager `systemd-run` talks to is still there.
	pub fn alive(&self) -> bool {
		self.bus.as_ref().is_none_or(|b| b.exists())
	}

	/// Whether a scope here can hold a job to an amount of memory.
	pub fn has_memory(&self) -> bool {
		std::fs::read_to_string(self.slice.join("cgroup.controllers"))
			.is_ok_and(|c| c.split_whitespace().any(|c| c == "memory"))
	}

	/// How many processes the kernel ended for memory in the slice of the job scopes, those of scopes that are gone
	/// too. Other programs' scopes there count as well.
	pub fn oom_kills(&self) -> u64 {
		std::fs::read_to_string(self.slice.join("memory.events"))
			.unwrap_or_default()
			.lines()
			.find_map(|l| l.strip_prefix("oom_kill ")?.trim().parse().ok())
			.unwrap_or(0)
	}

	/// Where a job scope's wrapper notes that `scope` started: the runtime folder, which jobs do not clean up, or
	/// the temp folder without one.
	pub fn started_token(&self, scope: &Path) -> PathBuf {
		let name = scope.file_name().unwrap_or_default().to_string_lossy();
		self.token_dir().join(format!("{name}.started"))
	}

	fn token_dir(&self) -> PathBuf {
		let dir = self.bus.as_ref().and_then(|b| b.parent()?.parent());
		dir.map_or_else(std::env::temp_dir, Path::to_path_buf)
	}

	/// Kill every process in this node's job scopes that an earlier daemon left (never another node's), and remove
	/// the start tokens it left, but for the jobs of `spare` ([`CgroupKill::of_job`]); returns how many scopes it killed.
	/// Call before any job runs.
	pub fn kill_leftovers(&self, spare: &[String]) -> usize {
		let spared: Vec<Self> = spare.iter().map(|j| self.of_job(j)).collect();
		let own = |name: &str| self.own_scope(name) && !spared.iter().any(|s| s.own_scope(name));
		for e in std::fs::read_dir(self.token_dir()).into_iter().flatten().flatten() {
			let name = e.file_name();
			if name.to_str().and_then(|n| n.strip_suffix(".started")).is_some_and(own) {
				let _ = std::fs::remove_file(e.path());
			}
		}
		let Ok(dir) = std::fs::read_dir(&self.slice) else {
			return 0;
		};
		// A daemon a job restarted without escaping its scope sits in it: never kill that one.
		let me = std::fs::read_to_string("/proc/self/cgroup").unwrap_or_default();
		dir.flatten()
			.filter(|e| own(&e.file_name().to_string_lossy()))
			.filter(|e| !me.lines().any(|l| Path::new(l).ends_with(e.file_name())))
			.filter(|e| kill_cgroup(&e.path()))
			.count()
	}

	fn own_scope(&self, name: &str) -> bool {
		!self.tag.is_empty()
			&& name.ends_with(".scope")
			&& name
				.strip_prefix(JOB_SCOPE_PREFIX)
				.and_then(|r| r.strip_prefix(self.tag.as_str()))
				.is_some_and(|r| r.starts_with('-'))
	}
}

/// Kill what a command `pid` started and [`kill_tree`] cannot reach: every process whose environment holds `mark`
/// (one `KEY=VALUE` entry) or whose session `pid` leads (Unix; a command started through `setsid`). Not found: a
/// process that started a session of its own and cleared or overwrote its initial environment. Sweeps again while
/// any is found, a few ms apart, since one may fork while the others die: at most 20 rounds, so one that forks
/// faster than that outlives it. Never this process. Call it before `pid` is reaped, so its id cannot have been
/// reused. Returns how many it killed.
pub fn kill_marked(pid: u32, mark: &str) -> usize {
	let leader = sysinfo::Pid::from_u32(pid);
	sweep(|p| p.environ().iter().any(|e| e == mark) || imp::in_session(p, leader))
}

/// [`kill_marked`] for every command whose [`RUN_MARK`] begins with `prefix`, when nothing is left that knows their ids.
pub fn kill_marked_as(prefix: &str) -> usize {
	let mark = format!("{RUN_MARK}={prefix}");
	sweep(|p| p.environ().iter().any(|e| e.to_string_lossy().starts_with(&mark)))
}

fn sweep(hit: impl Fn(&sysinfo::Process) -> bool) -> usize {
	use sysinfo::{ProcessRefreshKind, ProcessStatus, ProcessesToUpdate, System, UpdateKind};
	let me = sysinfo::Pid::from_u32(std::process::id());
	let what = ProcessRefreshKind::nothing()
		.with_environ(UpdateKind::Always)
		.without_tasks();
	let mut sys = System::new();
	let mut killed = 0;
	for _ in 0..20 {
		sys.refresh_processes_specifics(ProcessesToUpdate::All, true, what);
		let hits: Vec<_> = sys
			.processes()
			.values()
			.filter(|p| p.pid() != me && p.status() != ProcessStatus::Zombie)
			.filter(|p| hit(p))
			.collect();
		if hits.is_empty() {
			break;
		}
		killed += hits.into_iter().filter(|p| p.kill()).count();
		// Time for a child forked by one just killed to show in the next scan.
		std::thread::sleep(std::time::Duration::from_millis(5));
	}
	killed
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn a_start_sweeps_only_this_nodes_job_scopes() {
		let cg = |tag: &str| CgroupKill {
			systemd_run: "/x/systemd-run".into(),
			slice: "/x".into(),
			env_prog: "/x/env".into(),
			bus: None,
			tag: tag.into(),
		};
		let mine = cg("0123abcd4567");
		let unit = mine.unit();
		assert!(mine.own_scope(&format!("{unit}.scope")), "{unit}");
		for other in [
			"sc-job-0123abcd4568-ff.scope",
			"sc-job-0123abcd45-ff.scope",
			"sc-job-0123abcd4567ff-ff.scope",
			"sc-job-0123abcd4567-ff.service",
			"sc-daemon-0123abcd4567-ff.scope",
			"session-1.scope",
		] {
			assert!(!mine.own_scope(other), "{other}");
		}
		assert!(!cg("").own_scope("sc-job--ff.scope"), "no tag sweeps nothing");
		assert_eq!(cg("").kill_leftovers(&[]), 0);
		let (kept, other) = (mine.of_job("aa").unit(), mine.of_job("ab"));
		assert!(mine.own_scope(&format!("{kept}.scope")));
		assert!(mine.of_job("aa").own_scope(&format!("{kept}.scope")));
		assert!(!other.own_scope(&format!("{kept}.scope")));
	}

	/// A start removes the start tokens of this node's scopes that a crash or a cancelled job left, never another's.
	#[test]
	fn a_start_removes_this_nodes_leftover_start_tokens() {
		let run = tempfile::tempdir().unwrap();
		let cg = |tag: &str| CgroupKill {
			systemd_run: "/x/systemd-run".into(),
			slice: run.path().join("no-slice"),
			env_prog: "/x/env".into(),
			bus: Some(run.path().join("systemd/private")),
			tag: tag.into(),
		};
		let (mine, other) = (cg("0123abcd4567"), cg("0123abcd4568"));
		let scope = |c: &CgroupKill| c.scope_dir(&c.unit());
		let (a, b) = (mine.started_token(&scope(&mine)), other.started_token(&scope(&other)));
		assert_eq!(a.parent(), Some(run.path()));
		for t in [&a, &b] {
			std::fs::write(t, "").unwrap();
		}
		let kept = mine.of_job("aa");
		let k = mine.started_token(&kept.scope_dir(&kept.unit()));
		std::fs::write(&k, "").unwrap();
		assert_eq!(mine.kill_leftovers(&["aa".into()]), 0);
		assert!(k.exists(), "a job that goes on keeps its token");
		assert!(!a.exists() && b.exists());
	}

	#[test]
	fn rel_paths_use_slashes_on_the_wire() {
		let root = Path::new("root");
		let p = join_rel(root, "a/b/c.txt");
		assert_eq!(p, root.join("a").join("b").join("c.txt"));
		assert_eq!(rel_string(p.strip_prefix(root).unwrap()).as_deref(), Some("a/b/c.txt"));
	}

	#[test]
	fn program_names() {
		assert_eq!(program_name("/usr/bin/node"), "node");
		assert_eq!(program_name("claude"), "claude");
		if cfg!(windows) {
			assert_eq!(program_name(r"C:\Program Files\nodejs\Node.EXE"), "node");
		}
	}

	#[test]
	fn which_finds_executables_on_the_path() {
		let d = tempfile::tempdir().unwrap();
		let name = if cfg!(windows) { "tool.exe" } else { "tool" };
		let f = d.path().join(name);
		std::fs::write(&f, "").unwrap();
		set_mode(&f, 0o755).unwrap();
		let path = format!("{}{PATH_SEP}{}", d.path().join("missing").display(), d.path().display());
		assert_eq!(which("tool", &path), Some(f));
		assert_eq!(which("absent", &path), None);
		assert_eq!(which("a/tool", &path), None);
	}
}
