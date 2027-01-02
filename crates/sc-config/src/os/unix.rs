//! Unix (Linux, macOS, Android): modes, owners, `O_NOFOLLOW`, `statvfs`, process groups.

use anyhow::{Context, Result, bail};
use rustix::fs::{AtFlags, FileType, Mode, OFlags};
use std::ffi::{OsStr, OsString};
use std::fs::{DirBuilder, File, Metadata, OpenOptions};
use std::os::unix::ffi::{OsStrExt, OsStringExt};
use std::os::unix::fs::{DirBuilderExt, MetadataExt, OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};

/// The names `which` tries for `name`: just `name`.
pub(crate) fn exe_candidates(name: &str) -> Vec<String> {
	vec![name.to_string()]
}

/// Refuse `p` unless user `uid` (default: this process's) owns it, it is not a symlink, and, for a folder, nobody
/// else may write in it: a socket, or a socket folder, someone else controls could stand in for the daemon.
pub fn check_owned(p: &Path, uid: Option<u32>) -> Result<()> {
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

/// Set `p`'s permission bits.
pub fn set_mode(p: &Path, mode: u32) -> Result<()> {
	std::fs::set_permissions(p, std::fs::Permissions::from_mode(mode)).with_context(|| format!("chmod {}", p.display()))
}

/// Permission bits of a file (`0o644`, `0o755`).
pub fn mode_of(m: &Metadata) -> u32 {
	m.permissions().mode()
}

/// Whether a file may be run.
pub fn executable(m: &Metadata) -> bool {
	m.permissions().mode() & 0o111 != 0
}

/// A new file is created mode 600.
pub fn private_file(o: &mut OpenOptions) -> &mut OpenOptions {
	o.mode(0o600)
}

/// New folders are created mode 700.
pub fn private_dirs(b: &mut DirBuilder) -> &mut DirBuilder {
	b.mode(0o700)
}

/// Opening fails when the last part of the path is a symlink.
pub fn no_follow(o: &mut OpenOptions) -> &mut OpenOptions {
	o.custom_flags(rustix::fs::OFlags::NOFOLLOW.bits() as i32)
}

/// Check a file opened with `no_follow`: nothing to do here, `O_NOFOLLOW` already refused a link.
pub fn refuse_link(f: std::fs::File) -> std::io::Result<std::fs::File> {
	Ok(f)
}

/// A folder held open. What is in it is reached from the handle and through no link, so a process that swaps a part of
/// the path meanwhile leads nowhere else.
pub struct Dir(rustix::fd::OwnedFd);

const FOLDER: OFlags = OFlags::RDONLY.union(OFlags::DIRECTORY).union(OFlags::CLOEXEC);

impl Dir {
	/// The folder `p`, whose own path is trusted.
	pub fn open(p: &Path) -> std::io::Result<Self> {
		Ok(Self(rustix::fs::open(p, FOLDER, Mode::empty())?))
	}

	/// The folder `rel` (`/`-separated) below this one; empty: this one.
	pub fn down(&self, rel: &str) -> std::io::Result<Self> {
		let mut d = Self(self.0.try_clone()?);
		for part in rel.split('/').filter(|p| !p.is_empty()) {
			super::up(part)?;
			d = Self(rustix::fs::openat(
				&d.0,
				part,
				FOLDER | OFlags::NOFOLLOW,
				Mode::empty(),
			)?);
		}
		Ok(d)
	}

	/// The names in it, at most `most`.
	pub fn names(&self, most: usize) -> std::io::Result<Vec<OsString>> {
		let all = rustix::fs::Dir::read_from(&self.0)?.map(|e| e.map(|e| e.file_name().to_bytes().to_vec()));
		all.filter(|n| !matches!(n.as_deref(), Ok(b"." | b"..")))
			.take(most)
			.map(|n| Ok(OsString::from_vec(n?)))
			.collect()
	}

	/// What `name` is.
	pub fn kind(&self, name: &OsStr) -> std::io::Result<super::Kind> {
		let st = rustix::fs::statat(&self.0, name, AtFlags::SYMLINK_NOFOLLOW)?;
		Ok(match FileType::from_raw_mode(st.st_mode as _) {
			FileType::RegularFile => super::Kind::File,
			FileType::Directory => super::Kind::Dir,
			FileType::Symlink => super::Kind::Link,
			_ => super::Kind::Other,
		})
	}

	/// Open the regular file `name` for reading.
	pub fn file(&self, name: &OsStr) -> std::io::Result<File> {
		// A pipe in its place must not hold the open.
		let how = OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::NONBLOCK | OFlags::NOCTTY | OFlags::CLOEXEC;
		let f = File::from(rustix::fs::openat(&self.0, name, how, Mode::empty())?);
		if !f.metadata()?.is_file() {
			return Err(std::io::Error::other("is no regular file"));
		}
		Ok(f)
	}

	/// What the link `name` says.
	pub fn target(&self, name: &OsStr) -> std::io::Result<PathBuf> {
		let to = rustix::fs::readlinkat(&self.0, name, Vec::new())?;
		Ok(OsStr::from_bytes(to.to_bytes()).into())
	}

	/// Make `to` another name of what `name` is, a link itself included.
	pub fn hard_link(&self, name: &OsStr, to: &Path) -> std::io::Result<()> {
		Ok(rustix::fs::linkat(
			&self.0,
			name,
			rustix::fs::CWD,
			to,
			AtFlags::empty(),
		)?)
	}
}

/// `(mtime s, mtime ns, ctime s, ctime ns, inode)`: what tells a changed file from an unchanged one.
pub fn stamp(m: &Metadata) -> (i64, i64, i64, i64, u64) {
	(m.mtime(), m.mtime_nsec(), m.ctime(), m.ctime_nsec(), m.ino())
}

/// A symlink (never followed, never written through).
pub fn is_link(m: &Metadata) -> bool {
	m.file_type().is_symlink()
}

/// Whether this OS can recreate symlinks from another node.
pub const SYMLINKS: bool = true;

/// Whether files carry permission bits worth sending and setting.
pub const MODES: bool = true;

/// Make a symlink at `link` pointing to `target`.
pub fn symlink(target: &str, link: &Path) -> std::io::Result<()> {
	std::os::unix::fs::symlink(target, link)
}

/// The absolute path of `p` with links resolved.
pub fn canonical(p: impl AsRef<Path>) -> std::io::Result<PathBuf> {
	std::fs::canonicalize(p)
}

/// Flush a folder's entries (a rename into it) to disk.
pub fn sync_dir(p: &Path) -> std::io::Result<()> {
	std::fs::File::open(p)?.sync_all()
}

/// Free disk for unprivileged users, and inodes, on the file system holding `p`.
pub fn disk_space(p: &Path) -> Option<super::DiskSpace> {
	let s = rustix::fs::statvfs(p).ok()?;
	Some(super::DiskSpace {
		free: s.f_bavail.saturating_mul(s.f_frsize),
		inodes: s.f_files,
		inodes_free: s.f_favail,
	})
}

/// Whether one part of a path from another node can be written here as it is: on Unix any name but the empty,
/// `.` and `..` ones, which callers refuse themselves.
pub fn safe_part(_part: &str) -> bool {
	true
}

/// The user's home folder: `$HOME`.
pub fn home_dir() -> Option<PathBuf> {
	std::env::var_os("HOME").filter(|h| !h.is_empty()).map(PathBuf::from)
}

/// `(config, state, cache)` folders under `home`: the XDG variables, else `~/.config`, `~/.local/state`,
/// `~/.cache`, each with a `shared-compute` subfolder. macOS uses them too, like most command-line tools.
pub(crate) fn default_dirs(home: &Path) -> (PathBuf, PathBuf, PathBuf) {
	let xdg = |var: &str, def: &str| {
		std::env::var_os(var)
			.filter(|v| !v.is_empty())
			.map_or_else(|| home.join(def), PathBuf::from)
			.join("shared-compute")
	};
	(
		xdg("XDG_CONFIG_HOME", ".config"),
		xdg("XDG_STATE_HOME", ".local/state"),
		xdg("XDG_CACHE_HOME", ".cache"),
	)
}

/// `[presence] source` when the config names none.
pub const PRESENCE_SOURCE: &str = if cfg!(target_os = "macos") { "ioreg" } else { "x11" };

/// Whether this process runs as root.
pub fn is_root() -> bool {
	rustix::process::geteuid().is_root()
}

/// The OS host name.
pub fn hostname() -> String {
	rustix::system::uname().nodename().to_string_lossy().into_owned()
}

/// `name` itself: Unix programs have no suffix to strip.
pub(crate) fn strip_exe(name: &str) -> String {
	name.to_string()
}

/// `sh -c TEXT`, with `sh` the POSIX shell to use: how configured commands (probes, runners, `notify.command`,
/// `wake`, `daemon.spawn`) run.
pub fn shell(sh: &Path, text: &str) -> std::process::Command {
	let mut c = std::process::Command::new(sh);
	c.arg("-c").arg(text);
	c
}

/// Start the command in a process group of its own, so the whole group can be killed and a terminal's signals
/// stay out.
pub fn own_group(c: &mut std::process::Command) -> &mut std::process::Command {
	use std::os::unix::process::CommandExt;
	c.process_group(0)
}

/// Start the daemon so that it outlives whatever started it: in its own process group.
pub fn spawn_detached(c: &mut std::process::Command) -> std::io::Result<std::process::Child> {
	own_group(c).spawn()
}

/// Start a detached daemon child that will call [`detach_session`] at startup. Spawning without `own_group` keeps
/// `child.pid != child.pgid`, which guarantees `setsid()` succeeds so the daemon leaves both the caller's process
/// group and session.
pub fn spawn_detached_session(c: &mut std::process::Command) -> std::io::Result<std::process::Child> {
	c.spawn()
}

/// Let this program and what it starts have up to 10,240 files open, where the system allows it: macOS gives a program
/// 256 and systemd 1,024, and more than 10,240 is an error on macOS.
pub fn more_files() {
	use rustix::process::{Resource, Rlimit, getrlimit, setrlimit};
	let Rlimit { current, maximum } = getrlimit(Resource::Nofile);
	let want = maximum.unwrap_or(u64::MAX).min(10_240);
	if current.is_some_and(|c| c < want) {
		let _ = setrlimit(
			Resource::Nofile,
			Rlimit {
				current: Some(want),
				maximum,
			},
		);
	}
}

/// Move this process into a new session and process group of its own (`setsid`), leaving the caller's session and
/// process group. Ignores `EPERM` if already a process group leader.
pub fn detach_session() {
	let _ = rustix::process::setsid();
}

/// The daemon's variables a job keeps (with `PATH`, which the daemon builds).
pub const KEEP_ENV: &[&str] = &["HOME", "LANG", "TERM"];

/// The signal that ended a process, if one did.
pub fn exit_signal(st: &std::process::ExitStatus) -> Option<i32> {
	use std::os::unix::process::ExitStatusExt;
	st.signal()
}

/// Whether `p` is in the session `leader` leads, for [`super::kill_marked`].
pub(crate) fn in_session(p: &sysinfo::Process, leader: sysinfo::Pid) -> bool {
	p.session_id() == Some(leader)
}

/// End a process that a sweep found.
pub(crate) fn kill_found(p: &sysinfo::Process) -> bool {
	p.kill()
}

/// Kill process `pid`'s whole process group (started with `own_group` or as a session leader). What left the group
/// is found by [`super::kill_marked`].
pub fn kill_tree(pid: u32) {
	if let Some(p) = rustix::process::Pid::from_raw(pid as i32) {
		let _ = rustix::process::kill_process_group(p, rustix::process::Signal::KILL);
	}
}

/// Whether [`ask_to_end`] can do anything on this OS.
pub const CAN_ASK_TO_END: bool = true;

/// Send process `pid` SIGTERM, when `same` says that it is the one meant. On Linux the process is held while `same`
/// looks, so its number cannot pass to another one in between.
pub fn ask_to_end(pid: u32, same: impl FnOnce() -> bool) -> bool {
	use rustix::process::{Pid, Signal, kill_process};
	let Some(p) = Pid::from_raw(pid as i32) else {
		return false;
	};
	#[cfg(target_os = "linux")]
	if let Ok(held) = rustix::process::pidfd_open(p, rustix::process::PidfdFlags::empty()) {
		return same() && rustix::process::pidfd_send_signal(&held, Signal::TERM).is_ok();
	}
	same() && kill_process(p, Signal::TERM).is_ok()
}

/// Whether group `pid` holds only processes that this user may not signal: what a job started as root. `None` when it
/// is empty.
pub fn group_is_foreign(pid: u32) -> Option<bool> {
	match rustix::process::test_kill_process_group(rustix::process::Pid::from_raw(pid as i32)?) {
		Ok(()) => Some(false),
		Err(e) => (e == rustix::io::Errno::PERM).then_some(true),
	}
}

/// Whether a process with this id exists.
pub fn pid_alive(pid: u32) -> bool {
	if cfg!(target_os = "linux") {
		return Path::new(&format!("/proc/{pid}")).exists();
	}
	rustix::process::Pid::from_raw(pid as i32)
		.is_some_and(|p| !matches!(rustix::process::test_kill_process(p), Err(rustix::io::Errno::SRCH)))
}

/// Probe once whether Linux cgroup v2 with a user-delegated systemd subtree and writable `cgroup.kill` is available.
/// Returns `None` on non-Linux Unix, without `systemd-run`, without a working systemd user session, on cgroup v1, or
/// on kernels without writable `cgroup.kill`.
pub fn probe_cgroup_kill(path_env: &str) -> Option<super::CgroupKill> {
	if !cfg!(target_os = "linux") {
		return None;
	}
	let systemd_run = super::which("systemd-run", path_env)?;
	let sh = super::which("sh", path_env).unwrap_or_else(|| PathBuf::from("/bin/sh"));
	let unit = format!("sc-probe-{}-{}", std::process::id(), sc_proto::MsgId::random().short());
	let script = r#"while IFS=: read -r h _ p; do [ "$h" = 0 ] && [ -n "$p" ] && [ -w "/sys/fs/cgroup$p/cgroup.kill" ] && printf '%s' "/sys/fs/cgroup$p" && exit 0; done < /proc/self/cgroup; exit 1"#;
	let mut cmd = std::process::Command::new(&systemd_run);
	cmd.args([
		"--user",
		"--scope",
		"--quiet",
		"--collect",
		&format!("--unit={unit}"),
		"--",
	])
	.arg(&sh)
	.args(["-c", script])
	.env("PATH", path_env)
	.env_remove(super::RUN_MARK)
	.stdin(std::process::Stdio::null())
	.stdout(std::process::Stdio::piped())
	.stderr(std::process::Stdio::null());
	let out = run_probe_sync(cmd, std::time::Duration::from_secs(5))?;
	let slice = parse_probe_cgroup_dir(&out, &unit)?;
	if !slice.is_dir() {
		return None;
	}
	let bus = std::env::var_os("XDG_RUNTIME_DIR")
		.map(|d| Path::new(&d).join("systemd/private"))
		.filter(|p| p.exists());
	Some(super::CgroupKill {
		systemd_run,
		slice,
		env_prog: super::which("env", path_env)?,
		bus,
		tag: String::new(),
	})
}

/// Run a short probe command synchronously with a timeout, reading its stdout on a thread so a full pipe never
/// stalls, and killing its process group if it overruns.
fn run_probe_sync(mut cmd: std::process::Command, limit: std::time::Duration) -> Option<String> {
	use std::io::Read;
	own_group(&mut cmd);
	let mut child = cmd.spawn().ok()?;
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
			Ok(None) if std::time::Instant::now() < deadline => {
				std::thread::sleep(std::time::Duration::from_millis(10));
			}
			_ => {
				kill_tree(child.id());
				let _ = child.wait();
				return None;
			}
		}
	};
	let out = reader.join().ok()?;
	status.success().then(|| String::from_utf8_lossy(&out).into_owned())
}

/// Parse the cgroup folder printed by [`probe_cgroup_kill`] and return its parent slice folder.
fn parse_probe_cgroup_dir(stdout: &str, unit: &str) -> Option<PathBuf> {
	let s = stdout.trim();
	if !s.starts_with("/sys/fs/cgroup/") || s.contains('\n') || s.contains('\0') {
		return None;
	}
	let p = Path::new(s);
	if p.components().any(|c| matches!(c, std::path::Component::ParentDir)) {
		return None;
	}
	if p.file_name()? != std::ffi::OsStr::new(&format!("{unit}.scope")) {
		return None;
	}
	p.parent().map(Path::to_path_buf)
}

/// Kill every process in Linux cgroup v2 folder `dir` by writing `1` to `cgroup.kill`. Returns `true` when the write
/// succeeded.
pub fn kill_cgroup(dir: &Path) -> bool {
	if !cfg!(target_os = "linux") {
		return false;
	}
	std::fs::write(dir.join("cgroup.kill"), b"1").is_ok()
}

/// Whether `/proc/self/cgroup` text shows this process is inside one of our job scopes (`sc-job-*.scope`).
fn in_job_cgroup_text(text: &str) -> bool {
	text.lines().any(|l| {
		l.strip_prefix("0::")
			.and_then(|rel| rel.rsplit('/').next())
			.is_some_and(|leaf| leaf.starts_with(super::JOB_SCOPE_PREFIX) && leaf.ends_with(".scope"))
	})
}

/// A command for `exe` that leaves the caller's job cgroup: inside a job's systemd scope (`sc-job-*.scope`), `exe`
/// starts through `systemd-run --user --scope` in a sibling scope, so `cgroup.kill` on the job spares it (`daemon
/// --detach`, and `daemon --restart` run by a job). Elsewhere, and on other systems, plain `exe`.
pub fn outside_job_cgroup(exe: &Path, path_env: &str) -> std::process::Command {
	let in_job = cfg!(target_os = "linux")
		&& std::fs::read_to_string("/proc/self/cgroup").is_ok_and(|cg| in_job_cgroup_text(&cg));
	let Some(prog) = super::which("systemd-run", path_env).filter(|_| in_job) else {
		return std::process::Command::new(exe);
	};
	let mut c = std::process::Command::new(prog);
	c.args(["--user", "--scope", "--quiet", "--collect"])
		.arg(format!("--unit=sc-daemon-{}", sc_proto::MsgId::random().short()))
		.arg("--")
		.arg(exe);
	// A job runs without the bus variables: find the user bus as systemd-run would in a login.
	if std::env::var_os("XDG_RUNTIME_DIR").is_none_or(|v| v.is_empty())
		&& std::env::var_os("DBUS_SESSION_BUS_ADDRESS").is_none_or(|v| v.is_empty())
	{
		let dir = PathBuf::from(format!("/run/user/{}", rustix::process::geteuid().as_raw()));
		if check_owned(&dir, None).is_ok() && dir.join("bus").exists() {
			c.env("XDG_RUNTIME_DIR", dir);
		}
	}
	c
}

/// The program that the keepers of detached jobs run, for the daemon that runs `exe`: that one.
pub fn keeper_program(exe: &Path, _dir: &Path) -> PathBuf {
	exe.into()
}

/// This program to start once more, also after an update replaced its file.
pub fn this_program() -> std::io::Result<PathBuf> {
	let exe = std::env::current_exe()?;
	if exe.exists() || !cfg!(target_os = "linux") {
		return Ok(exe);
	}
	Ok(PathBuf::from(format!("/proc/{}/exe", std::process::id())))
}

/// Whether `/proc/self/cgroup` text shows this process in the cgroup of a systemd service, which a stop of it empties.
fn in_service_text(text: &str) -> bool {
	text.lines()
		.any(|l| l.strip_prefix("0::").is_some_and(|rel| rel.ends_with(".service")))
}

/// The commands that start `exe` so that it outlives this daemon, the first one that works: under a systemd service in
/// a scope of its own, `unit`, since a stop of the service ends all in its cgroup; then plain `exe`.
pub fn outliving(exe: &Path, path_env: &str, unit: &str) -> Vec<std::process::Command> {
	let in_service =
		cfg!(target_os = "linux") && std::fs::read_to_string("/proc/self/cgroup").is_ok_and(|t| in_service_text(&t));
	let scope = super::which("systemd-run", path_env)
		.filter(|_| in_service)
		.map(|prog| {
			let mut c = std::process::Command::new(prog);
			c.args(["--user", "--scope", "--quiet", "--collect"])
				.arg(format!("--unit={unit}"))
				.arg("--")
				.arg(exe);
			c
		});
	scope.into_iter().chain([std::process::Command::new(exe)]).collect()
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn parse_probe_cgroup_dir_validates_slice_and_unit() {
		let ok = "/sys/fs/cgroup/user.slice/user-1000.slice/user@1000.service/app.slice/sc-probe-1-abcd.scope";
		assert_eq!(
			parse_probe_cgroup_dir(ok, "sc-probe-1-abcd"),
			Some(PathBuf::from(
				"/sys/fs/cgroup/user.slice/user-1000.slice/user@1000.service/app.slice"
			))
		);
		assert_eq!(parse_probe_cgroup_dir(ok, "sc-probe-other"), None);
		assert_eq!(
			parse_probe_cgroup_dir("/tmp/sc-probe-1-abcd.scope", "sc-probe-1-abcd"),
			None
		);
		assert_eq!(
			parse_probe_cgroup_dir("/sys/fs/cgroup/../etc/sc-probe-1-abcd.scope", "sc-probe-1-abcd"),
			None
		);
		assert_eq!(parse_probe_cgroup_dir("", "sc-probe-1-abcd"), None);
	}

	#[test]
	fn a_service_is_told_from_a_scope() {
		assert!(in_service_text(
			"0::/user.slice/user-1000.slice/user@1000.service/app.slice/shared-compute.service\n"
		));
		assert!(!in_service_text(
			"0::/user.slice/user-1000.slice/user@1000.service/app.slice/sc-daemon-01.scope\n"
		));
		assert!(!in_service_text("0::/user.slice/user-1000.slice/session-1.scope\n"));
	}

	#[test]
	fn in_job_cgroup_text_matches_only_job_scopes() {
		assert!(in_job_cgroup_text(
			"0::/user.slice/user-1000.slice/user@1000.service/app.slice/sc-job-0123abcd.scope\n"
		));
		assert!(!in_job_cgroup_text("0::/user.slice/user-1000.slice/session-1.scope\n"));
		assert!(!in_job_cgroup_text(
			"0::/user.slice/user-1000.slice/user@1000.service/app.slice/sc-daemon-0123.scope\n"
		));
		assert!(!in_job_cgroup_text("1:name=systemd:/user.slice/sc-job-1.scope\n"));
	}
}
