//! Unix (Linux, macOS, Android): modes, owners, `O_NOFOLLOW`, `statvfs`, process groups.

use anyhow::{Context, Result, bail};
use std::fs::{DirBuilder, Metadata, OpenOptions};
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

/// Kill process `pid`'s whole process group (started with `own_group` or as a session leader). What left the group
/// is found by [`super::kill_marked`].
pub fn kill_tree(pid: u32) {
	if let Some(p) = rustix::process::Pid::from_raw(pid as i32) {
		let _ = rustix::process::kill_process_group(p, rustix::process::Signal::KILL);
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
