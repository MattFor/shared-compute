//! macOS and Windows: the process list through sysinfo (`libproc` on macOS, the Win32 process API on Windows).

use super::{ProcInfo, Procs, names_of};
use std::path::PathBuf;
use std::sync::Mutex;
use sysinfo::{Pid, ProcessRefreshKind, ProcessesToUpdate, System, UpdateKind};

/// What adapters read of a process (environments only on demand: they are the costly part).
fn kind() -> ProcessRefreshKind {
	ProcessRefreshKind::nothing()
		.with_cmd(UpdateKind::OnlyIfNotSet)
		.with_cwd(UpdateKind::Always)
		.with_exe(UpdateKind::OnlyIfNotSet)
		.with_user(UpdateKind::OnlyIfNotSet)
}

/// A snapshot of the process list, refreshed per process where asked.
pub(crate) struct Table {
	sys: Mutex<System>,
	/// Every process was loaded: `read` takes the snapshot as it is.
	whole: bool,
}

/// The whole process table.
pub(crate) fn all() -> Box<dyn Procs> {
	let mut sys = System::new();
	sys.refresh_processes_specifics(ProcessesToUpdate::All, true, kind());
	Box::new(Table {
		sys: Mutex::new(sys),
		whole: true,
	})
}

/// sysinfo does not say which process holds a terminal: [`ProcInfo::terminal`] is always `None` here.
pub(crate) const TERMINALS: bool = false;

/// Nor when a key was read: a prompt counts as typed now, unless `-p` shows a headless run.
pub(crate) fn terminal_age(p: &ProcInfo) -> Option<u64> {
	(!crate::claude_headless(p.pid)).then_some(0)
}

/// The process table, read one process at a time (`whoami` walks a few parents and needs nothing else).
pub(crate) fn some() -> Box<dyn Procs> {
	Box::new(Table {
		sys: Mutex::new(System::new()),
		whole: false,
	})
}

impl Procs for Table {
	fn pids(&self) -> Vec<u32> {
		let sys = self.sys.lock().unwrap_or_else(|e| e.into_inner());
		let mut v: Vec<u32> = sys.processes().keys().map(|p| p.as_u32()).collect();
		v.sort_unstable();
		v
	}

	fn read(&self, pid: u32) -> Option<ProcInfo> {
		let mut sys = self.sys.lock().unwrap_or_else(|e| e.into_inner());
		let id = Pid::from_u32(pid);
		if !self.whole {
			sys.refresh_processes_specifics(ProcessesToUpdate::Some(&[id]), false, kind());
		}
		let p = sys.process(id)?;
		let argv: Vec<String> = p.cmd().iter().map(|a| a.to_string_lossy().into_owned()).collect();
		let comm = sc_config::os::program_name(&p.name().to_string_lossy());
		Some(ProcInfo {
			root: PathBuf::new(),
			pid,
			ppid: p.parent().map_or(0, |pp| pp.as_u32()),
			names: names_of(Some(comm), &argv),
			cmdline: argv.join(" "),
			cwd: p.cwd().map(PathBuf::from).unwrap_or_default(),
			started_ms: Some(p.start_time() * 1000).filter(|t| *t > 0),
			user: p.user_id().map(|u| format!("{u:?}")),
			terminal: None,
		})
	}

	fn me(&self) -> Option<String> {
		self.read(sysinfo::get_current_pid().ok()?.as_u32())?.user
	}

	fn env_var(&self, pid: u32, key: &str) -> Option<String> {
		let mut sys = self.sys.lock().unwrap_or_else(|e| e.into_inner());
		let id = Pid::from_u32(pid);
		let k = ProcessRefreshKind::nothing().with_environ(UpdateKind::Always);
		sys.refresh_processes_specifics(ProcessesToUpdate::Some(&[id]), false, k);
		sys.process(id)?.environ().iter().find_map(|e| {
			let e = e.to_string_lossy();
			let (k, v) = e.split_once('=')?;
			// Windows variable names ignore case (`Path` is `PATH`).
			let same = if cfg!(windows) {
				k.eq_ignore_ascii_case(key)
			} else {
				k == key
			};
			(same && !v.is_empty()).then(|| v.to_string())
		})
	}
}
