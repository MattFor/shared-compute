//! Windows: no modes or process groups as Unix has them. Links and other reparse points are refused instead of
//! followed, configured commands run in `cmd`, and a process tree is killed with `taskkill /T`.

use anyhow::{Context, Result, bail};
use std::ffi::{OsStr, OsString};
use std::fs::{DirBuilder, File, Metadata, OpenOptions};
use std::os::windows::fs::{MetadataExt, OpenOptionsExt};
use std::os::windows::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::Stdio;

const FILE_ATTRIBUTE_REPARSE_POINT: u32 = 0x400;
const FILE_FLAG_OPEN_REPARSE_POINT: u32 = 0x0020_0000;
const CREATE_NEW_PROCESS_GROUP: u32 = 0x0000_0200;
const CREATE_NO_WINDOW: u32 = 0x0800_0000;
const CREATE_BREAKAWAY_FROM_JOB: u32 = 0x0100_0000;

/// Suffixes `which` tries after a program name without one.
pub(crate) const EXE_SUFFIXES: [&str; 4] = [".exe", ".com", ".cmd", ".bat"];

/// Refuse `p` when it is a link or another reparse point. Owners are not checked: that needs the Win32 security
/// API, and every folder this is used on lies in the user's profile, which only that user can open.
pub fn check_owned(p: &Path, _uid: Option<u32>) -> Result<()> {
	let m = std::fs::symlink_metadata(p).with_context(|| format!("reading {}", p.display()))?;
	if is_link(&m) {
		bail!("{} is a link or reparse point", p.display())
	}
	Ok(())
}

/// Nothing: Windows has no permission bits (access comes from the folder's ACL).
pub fn set_mode(_p: &Path, _mode: u32) -> Result<()> {
	Ok(())
}

/// `0o644`, or `0o444` for a read-only file: what a Unix node should make of a file from here.
pub fn mode_of(m: &Metadata) -> u32 {
	if m.permissions().readonly() { 0o444 } else { 0o644 }
}

/// Any regular file may be run (`which` only tries executable suffixes).
pub fn executable(m: &Metadata) -> bool {
	m.is_file()
}

/// Nothing: a new file takes its folder's ACL.
pub fn private_file(o: &mut OpenOptions) -> &mut OpenOptions {
	o
}

/// Nothing: new folders take their parent's ACL.
pub fn private_dirs(b: &mut DirBuilder) -> &mut DirBuilder {
	b
}

/// Open a link or reparse point itself instead of what it points to; `refuse_link` then rejects it.
pub fn no_follow(o: &mut OpenOptions) -> &mut OpenOptions {
	o.custom_flags(FILE_FLAG_OPEN_REPARSE_POINT)
}

/// Refuse a file opened with `no_follow` that turned out to be a link or another reparse point.
pub fn refuse_link(f: std::fs::File) -> std::io::Result<std::fs::File> {
	if f.metadata()?.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT != 0 {
		return Err(std::io::Error::other("is a link or reparse point"));
	}
	Ok(f)
}

/// A folder by its path. No handle holds it: a stable API opens nothing relative to one. So a process that swaps a part
/// of the path between two calls is not caught, and no sandboxed job runs here, whose rights would be less than this
/// process's.
pub struct Dir(PathBuf);

impl Dir {
	/// The folder `p`, whose own path is trusted.
	pub fn open(p: &Path) -> std::io::Result<Self> {
		std::fs::read_dir(p)?;
		Ok(Self(p.into()))
	}

	/// The folder `rel` (`/`-separated) below this one; empty: this one.
	pub fn down(&self, rel: &str) -> std::io::Result<Self> {
		let mut d = self.0.clone();
		for part in rel.split('/').filter(|p| !p.is_empty()) {
			super::up(part)?;
			d.push(part);
			let m = std::fs::symlink_metadata(&d)?;
			if is_link(&m) || !m.is_dir() {
				return Err(std::io::ErrorKind::NotADirectory.into());
			}
		}
		Ok(Self(d))
	}

	/// The names in it, at most `most`.
	pub fn names(&self, most: usize) -> std::io::Result<Vec<OsString>> {
		std::fs::read_dir(&self.0)?
			.take(most)
			.map(|e| Ok(e?.file_name()))
			.collect()
	}

	/// What `name` is.
	pub fn kind(&self, name: &OsStr) -> std::io::Result<super::Kind> {
		let m = std::fs::symlink_metadata(self.0.join(name))?;
		Ok(match () {
			() if is_link(&m) => super::Kind::Link,
			() if m.is_dir() => super::Kind::Dir,
			() if m.is_file() => super::Kind::File,
			() => super::Kind::Other,
		})
	}

	/// Open the regular file `name` for reading.
	pub fn file(&self, name: &OsStr) -> std::io::Result<File> {
		super::open_nofollow(&self.0.join(name))
	}

	/// What the link `name` says.
	pub fn target(&self, name: &OsStr) -> std::io::Result<PathBuf> {
		std::fs::read_link(self.0.join(name))
	}

	/// Make `to` another name of the file `name`.
	pub fn hard_link(&self, name: &OsStr, to: &Path) -> std::io::Result<()> {
		std::fs::hard_link(self.0.join(name), to)
	}
}

/// `(last write, 0, creation, 0, 0)` in 100 ns ticks: what tells a changed file from an unchanged one. Windows
/// keeps no change time or inode a stable API can read, so a rewrite that restores the write time and size goes
/// unseen.
pub fn stamp(m: &Metadata) -> (i64, i64, i64, i64, u64) {
	(m.last_write_time() as i64, 0, m.creation_time() as i64, 0, 0)
}

/// A symlink, junction or any other reparse point (never followed, never written through).
pub fn is_link(m: &Metadata) -> bool {
	m.file_type().is_symlink() || m.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT != 0
}

/// Whether this OS can recreate symlinks from another node: not here (making one needs a privilege or developer
/// mode), so incoming links are skipped.
pub const SYMLINKS: bool = false;

/// Whether files carry permission bits worth sending and setting: not here. A file another node sent keeps the
/// mode it came with.
pub const MODES: bool = false;

/// Never: see `SYMLINKS`.
pub fn symlink(_target: &str, _link: &Path) -> std::io::Result<()> {
	Err(std::io::Error::new(
		std::io::ErrorKind::Unsupported,
		"symlinks are not made on Windows",
	))
}

/// The absolute path of `p` with links resolved, as people write it (`C:\x`, `\\server\share\x`): without the
/// `\\?\` prefix `canonicalize` adds, under which `/` would no longer separate folders.
pub fn canonical(p: impl AsRef<Path>) -> std::io::Result<PathBuf> {
	let c = std::fs::canonicalize(p)?;
	let s = c.to_string_lossy();
	Ok(match s.strip_prefix(r"\\?\") {
		Some(rest) if rest.starts_with(r"UNC\") => PathBuf::from(format!(r"\\{}", &rest[4..])),
		Some(rest) if rest.as_bytes().get(1) == Some(&b':') => PathBuf::from(rest),
		_ => c,
	})
}

/// Nothing: NTFS journals folder changes, and Windows cannot open a folder to flush it without the Win32 API.
pub fn sync_dir(_p: &Path) -> std::io::Result<()> {
	Ok(())
}

/// Free disk for this user on the volume holding `p` (NTFS has no fixed inode count: `inodes` is 0).
pub fn disk_space(p: &Path) -> Option<super::DiskSpace> {
	let disks = sysinfo::Disks::new_with_refreshed_list();
	disks
		.list()
		.iter()
		.filter(|d| p.starts_with(d.mount_point()))
		.max_by_key(|d| d.mount_point().as_os_str().len())
		.map(|d| super::DiskSpace {
			free: d.available_space(),
			inodes: 0,
			inodes_free: 0,
		})
}

/// Names Windows keeps for devices, whatever extension follows (`NUL.txt` is `NUL`).
const RESERVED: &[&str] = &[
	"CON", "PRN", "AUX", "NUL", "CONIN$", "CONOUT$", "COM0", "COM1", "COM2", "COM3", "COM4", "COM5", "COM6", "COM7",
	"COM8", "COM9", "COM¹", "COM²", "COM³", "LPT0", "LPT1", "LPT2", "LPT3", "LPT4", "LPT5", "LPT6", "LPT7", "LPT8",
	"LPT9", "LPT¹", "LPT²", "LPT³",
];

/// Whether one part of a path from another node can be written here as it is. Refused: characters Windows does
/// not allow or reads specially (`:` opens an alternate data stream, `\` is a separator), device names, a trailing
/// dot or space (Windows drops them, so `.git.` would be `.git`), and 8.3 short names (`GIT~1` can be `.git`).
pub fn safe_part(part: &str) -> bool {
	let stem = part
		.split('.')
		.next()
		.unwrap_or("")
		.trim_end_matches(' ')
		.to_uppercase();
	let short = part
		.char_indices()
		.any(|(i, c)| c == '~' && part[i + 1..].starts_with(|d: char| d.is_ascii_digit()));
	!part.is_empty()
		&& !part.ends_with(['.', ' '])
		&& !part
			.chars()
			.any(|c| c < ' ' || matches!(c, '<' | '>' | ':' | '"' | '\\' | '|' | '?' | '*'))
		&& !RESERVED.contains(&stem.as_str())
		&& !short
}

/// The user's home folder: `%USERPROFILE%`, else `$HOME` (set by Git for Windows' shells).
pub fn home_dir() -> Option<PathBuf> {
	["USERPROFILE", "HOME"]
		.iter()
		.find_map(|k| std::env::var_os(k).filter(|h| !h.is_empty()))
		.map(PathBuf::from)
}

/// `(config, state, cache)` folders: `%APPDATA%\shared-compute` (roams with the profile), and `state` and `cache`
/// in `%LOCALAPPDATA%\shared-compute` (this machine only).
pub(crate) fn default_dirs(home: &Path) -> (PathBuf, PathBuf, PathBuf) {
	let var = |k: &str, def: &str| {
		std::env::var_os(k)
			.filter(|v| !v.is_empty())
			.map_or_else(|| home.join(def), PathBuf::from)
			.join("shared-compute")
	};
	let local = var("LOCALAPPDATA", r"AppData\Local");
	(
		var("APPDATA", r"AppData\Roaming"),
		local.join("state"),
		local.join("cache"),
	)
}

/// `[presence] source` when the config names none: idle time needs the Win32 API, which this code does not call.
pub const PRESENCE_SOURCE: &str = "none";

/// Never: nothing here asks for it (an elevated token is read by the root probe).
pub fn is_root() -> bool {
	false
}

/// The computer name.
pub fn hostname() -> String {
	std::env::var("COMPUTERNAME").unwrap_or_default()
}

/// A program's name without `.exe` (or another executable suffix), lowercased: Windows names ignore case.
pub(crate) fn strip_exe(name: &str) -> String {
	let lower = name.to_lowercase();
	EXE_SUFFIXES
		.iter()
		.find_map(|s| lower.strip_suffix(s))
		.map_or_else(|| lower.clone(), str::to_string)
}

/// The names `which` tries for `name`: itself when it already ends in an executable suffix, else with each one.
pub(crate) fn exe_candidates(name: &str) -> Vec<String> {
	if strip_exe(name) != name.to_lowercase() {
		return vec![name.to_string()];
	}
	EXE_SUFFIXES.iter().map(|s| format!("{name}{s}")).collect()
}

/// `cmd /D /S /C "TEXT"`: how configured commands (probes, runners, `wake`, `daemon.spawn`) run; notify commands
/// run in PowerShell instead (sc-daemon's `notice`), where a notice's values cannot become code.
/// The text goes to `cmd` exactly as written (`/S` strips only the outer quotes); `sh` is for Unix.
pub fn shell(_sh: &Path, text: &str) -> std::process::Command {
	let mut c = std::process::Command::new("cmd");
	c.raw_arg(format!("/D /S /C \"{text}\""));
	c
}

/// Start the command in a new process group with no console window of its own.
pub fn own_group(c: &mut std::process::Command) -> &mut std::process::Command {
	c.creation_flags(CREATE_NEW_PROCESS_GROUP | CREATE_NO_WINDOW)
}

/// Start the daemon so that it outlives whatever started it and holds none of its handles. std starts every child
/// with all of the parent's inheritable handles, the parent's own stdout pipe among them: a daemon started that way
/// would keep the pipe of whoever reads the starter's output (an agent's hook, `$(...)`, ssh) open until it exits.
/// PowerShell's `Start-Process` goes through `ShellExecute`, which passes on the environment and the folder but no
/// handles. The daemon gets a hidden console of its own (it logs to its file); arguments must hold no spaces (cmd's
/// raw text from `shell` is fine). The `Child` returned is PowerShell's, which ends at once; it leaves the starter's
/// job object when that allows it (an ssh session's job ends everything in it with the session).
pub fn spawn_detached(c: &mut std::process::Command) -> std::io::Result<std::process::Child> {
	let q = |s: &std::ffi::OsStr| format!("'{}'", s.to_string_lossy().replace('\'', "''"));
	let mut script = format!("Start-Process -WindowStyle Hidden -FilePath {}", q(c.get_program()));
	let args: Vec<String> = c.get_args().map(q).collect();
	if !args.is_empty() {
		script += &format!(" -ArgumentList {}", args.join(","));
	}
	if let Some(d) = c.get_current_dir() {
		script += &format!(" -WorkingDirectory {}", q(d.as_os_str()));
	}
	let mut ps = std::process::Command::new("powershell");
	ps.args(["-NoProfile", "-NonInteractive", "-Command", &script])
		.stdin(Stdio::null())
		.stdout(Stdio::null())
		.stderr(Stdio::null());
	for (k, v) in c.get_envs() {
		match v {
			Some(v) => ps.env(k, v),
			None => ps.env_remove(k),
		};
	}
	ps.creation_flags(CREATE_NO_WINDOW | CREATE_BREAKAWAY_FROM_JOB)
		.spawn()
		.or_else(|_| ps.creation_flags(CREATE_NO_WINDOW).spawn())
}

/// Start a detached daemon child in its own job/process tree (see [`spawn_detached`]).
pub fn spawn_detached_session(c: &mut std::process::Command) -> std::io::Result<std::process::Child> {
	spawn_detached(c)
}

/// Windows has no such limit.
pub fn more_files() {}

/// Nothing: Windows detached daemons already break away when started by [`spawn_detached`].
pub fn detach_session() {}

/// The daemon's variables a job keeps (with `PATH`, which the daemon builds): on Windows also those without which
/// programs fail to start or find the user's tools (`SystemRoot`, `TEMP`, `USERPROFILE`, `APPDATA`, ...).
pub const KEEP_ENV: &[&str] = &[
	"HOME",
	"LANG",
	"TERM",
	"SystemRoot",
	"SystemDrive",
	"windir",
	"ComSpec",
	"PATHEXT",
	"TEMP",
	"TMP",
	"USERPROFILE",
	"USERNAME",
	"USERDOMAIN",
	"COMPUTERNAME",
	"HOMEDRIVE",
	"HOMEPATH",
	"APPDATA",
	"LOCALAPPDATA",
	"ProgramData",
	"ProgramFiles",
	"ProgramFiles(x86)",
	"ProgramW6432",
	"CommonProgramFiles",
	"CommonProgramFiles(x86)",
	"CommonProgramW6432",
	"NUMBER_OF_PROCESSORS",
	"PROCESSOR_ARCHITECTURE",
	"PROCESSOR_IDENTIFIER",
	"OS",
	"PSModulePath",
	"CARGO_HOME",
	"RUSTUP_HOME",
];

/// Never: Windows ends processes with an exit code.
pub fn exit_signal(_st: &std::process::ExitStatus) -> Option<i32> {
	None
}

/// Never: a session here is a logon session (sysinfo reports `ProcessIdToSessionId`), not one a command leads.
pub(crate) fn in_session(_: &sysinfo::Process, _: sysinfo::Pid) -> bool {
	false
}

/// Kill process `pid` and every process it started (`taskkill /T /F`). Children whose parent already ended are
/// not found this way; [`super::kill_marked`] finds those that kept the command's environment.
pub fn kill_tree(pid: u32) {
	let _ = std::process::Command::new("taskkill")
		.args(["/T", "/F", "/PID", &pid.to_string()])
		.stdin(Stdio::null())
		.stdout(Stdio::null())
		.stderr(Stdio::null())
		.creation_flags(CREATE_NO_WINDOW)
		.status();
}

/// With what it started: a program of MSYS or Cygwin (Git's `sh`) keeps the environment of its children to itself.
pub(crate) fn kill_found(p: &sysinfo::Process) -> bool {
	kill_tree(p.pid().as_u32());
	true
}

/// Whether [`ask_to_end`] can do anything on this OS.
pub const CAN_ASK_TO_END: bool = false;

/// Windows has no signal that lets a console program end by itself.
pub fn ask_to_end(_pid: u32, _same: impl FnOnce() -> bool) -> bool {
	false
}

/// Whether a process with this id exists.
pub fn pid_alive(pid: u32) -> bool {
	let mut s = sysinfo::System::new();
	let p = sysinfo::Pid::from_u32(pid);
	s.refresh_processes(sysinfo::ProcessesToUpdate::Some(&[p]), false);
	s.process(p).is_some()
}

/// Never: Windows has no Linux cgroup v2.
pub fn probe_cgroup_kill(_path_env: &str) -> Option<super::CgroupKill> {
	None
}

/// Never: Windows has no Linux cgroup v2.
pub fn kill_cgroup(_dir: &Path) -> bool {
	false
}

/// Plain `exe`: Windows has no Linux cgroup v2.
pub fn outside_job_cgroup(exe: &Path, _path_env: &str) -> std::process::Command {
	std::process::Command::new(exe)
}

/// The program that the keepers of detached jobs run, for the daemon that runs `exe`: a copy in `dir`. Windows lets
/// nobody replace a program that runs, and a job must not hold back an update. Each start of the daemon removes the
/// copies that nobody runs.
pub fn keeper_program(exe: &Path, dir: &Path) -> PathBuf {
	let copy = || -> std::io::Result<PathBuf> {
		let m = std::fs::metadata(exe)?;
		let name = format!("keeper-{:x}-{:x}.exe", m.len(), m.last_write_time());
		let to = dir.join(&name);
		if !to.exists() {
			let part = dir.join("keeper-part");
			std::fs::copy(exe, &part)?;
			std::fs::rename(&part, &to)?;
		}
		Ok(to)
	};
	copy().unwrap_or_else(|_| exe.into())
}

/// This program to start once more.
pub fn this_program() -> std::io::Result<PathBuf> {
	std::env::current_exe()
}

/// The commands that start `exe` so that it outlives this daemon, the next one for when one does not start: a child
/// outlives its parent here, but not the end of a job object that both are in (an ssh session, a scheduled task). Not
/// every job object lets a process leave.
pub fn outliving(exe: &Path, _path_env: &str, _unit: &str) -> Vec<std::process::Command> {
	[CREATE_BREAKAWAY_FROM_JOB, 0]
		.map(|leave| {
			let mut c = std::process::Command::new(exe);
			c.creation_flags(CREATE_NEW_PROCESS_GROUP | CREATE_NO_WINDOW | leave);
			c
		})
		.into()
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn exe_names() {
		assert_eq!(strip_exe("Claude.EXE"), "claude");
		assert_eq!(strip_exe("npm.cmd"), "npm");
		assert_eq!(strip_exe("node"), "node");
		assert_eq!(exe_candidates("cargo")[0], "cargo.exe");
		assert_eq!(exe_candidates("cargo.exe"), ["cargo.exe"]);
	}

	#[test]
	fn links_are_refused() {
		let d = tempfile::tempdir().unwrap();
		let f = d.path().join("f");
		std::fs::write(&f, "x").unwrap();
		assert!(check_owned(&f, None).is_ok());
		let opened = no_follow(OpenOptions::new().read(true)).open(&f).unwrap();
		assert!(refuse_link(opened).is_ok());
		// Making a symlink needs developer mode or a privilege; check refusal where it is allowed.
		let l = d.path().join("l");
		if std::os::windows::fs::symlink_file(&f, &l).is_ok() {
			assert!(check_owned(&l, None).is_err());
			let opened = no_follow(OpenOptions::new().read(true)).open(&l).unwrap();
			assert!(refuse_link(opened).is_err());
		}
	}

	#[test]
	fn unsafe_parts_are_refused() {
		for ok in ["a", "a.txt", ".cargo", "x..y", "comet", "console", "file-1.txt", "~x"] {
			assert!(safe_part(ok), "{ok}");
		}
		for bad in [
			"", "a:b", "a\\b", "NUL", "nul.txt", "con.d", "CON ", "Com1.log", "x.", "x ", "GIT~1", "progra~2", "a|b",
			"a\u{1}",
		] {
			assert!(!safe_part(bad), "{bad:?}");
		}
	}

	#[test]
	fn shell_runs_text_as_written() {
		let out = shell(Path::new("sh"), "echo \"a  b\"& echo c").output().unwrap();
		let text = String::from_utf8_lossy(&out.stdout);
		assert!(text.contains("\"a  b\""), "{text}");
		assert!(text.contains('c'), "{text}");
	}
}
