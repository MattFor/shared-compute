//! What a job's command uses on Linux: from the cgroup it runs in, else from `/proc`. Each reading is at most what was
//! used, so the highest of them is the answer, and what cannot be read stays unknown.

use super::Usage;
use std::collections::HashSet;
use std::os::fd::OwnedFd;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};
use tokio::io::Interest;
use tokio::io::unix::AsyncFd;

/// Least time between two readings; one that takes long (many processes, much memory) waits this many times that.
const EVERY: Duration = Duration::from_secs(2);
const REST: u32 = 50;
/// Most processes one reading looks at.
const MAX_PROCS: usize = 4096;

/// Measures the command that process `pid` leads, until it is reaped.
pub(crate) struct Meter {
	/// `None`: nothing to measure.
	pid: Option<u32>,
	cgroup: Option<PathBuf>,
	/// Readable once the command ended, while `/proc` still has its CPU time; `None` after the last reading, and
	/// where the kernel has no such thing.
	end: Option<AsyncFd<OwnedFd>>,
	next: tokio::time::Instant,
	pub used: Usage,
}

impl Meter {
	// Sound for an `OwnedFd`; what replaces it is unsafe code, which the workspace forbids.
	#[allow(deprecated)]
	pub fn new(pid: Option<u32>, cgroup: Option<&Path>) -> Self {
		let end = pid
			.and_then(|p| rustix::process::Pid::from_raw(p as i32))
			.and_then(|p| rustix::process::pidfd_open(p, rustix::process::PidfdFlags::empty()).ok())
			.and_then(|fd| AsyncFd::with_interest(fd, Interest::READABLE).ok());
		Self {
			pid,
			cgroup: cgroup.map(Path::to_path_buf),
			end,
			next: tokio::time::Instant::now() + EVERY,
			used: Usage::default(),
		}
	}

	/// Wait until a reading is due.
	pub async fn due(&self) {
		match self.pid {
			Some(_) => tokio::time::sleep_until(self.next).await,
			None => std::future::pending().await,
		}
	}

	/// Take a reading, which may take a while for a command with much memory.
	pub async fn read(&mut self) {
		let Some(pid) = self.pid else { return };
		let (cgroup, t) = (self.cgroup.clone(), Instant::now());
		let now = tokio::task::spawn_blocking(move || usage(pid, cgroup.as_deref())).await;
		self.used.raise(now.unwrap_or_default());
		self.next = tokio::time::Instant::now() + EVERY.max(t.elapsed() * REST);
	}

	/// Whether [`Meter::end`] still waits for the command's end.
	pub fn sees_end(&self) -> bool {
		self.end.is_some()
	}

	/// Wait until the command ended; it must not be reaped before [`Meter::last`].
	pub async fn end(&self) {
		if let Some(fd) = &self.end {
			let _ = fd.readable().await;
		}
	}

	/// The reading at the command's end, taken at once: its cgroup is gone in a moment.
	pub fn last(&mut self) {
		if let Some(pid) = self.pid {
			self.used.raise(usage(pid, self.cgroup.as_deref()));
		}
		self.end = None;
	}

	/// The command is gone, and its process id may be another's.
	pub fn reaped(&mut self) {
		self.pid = None;
	}
}

impl Usage {
	/// Take what `o` has more of.
	fn raise(&mut self, o: Self) {
		self.cpu_ms = self.cpu_ms.max(o.cpu_ms);
		self.peak_mb = self.peak_mb.max(o.peak_mb);
	}
}

fn usage(pid: u32, cgroup: Option<&Path>) -> Usage {
	let file = |f: &str| std::fs::read_to_string(cgroup?.join(f)).ok();
	let scope = Usage {
		cpu_ms: file("cpu.stat").and_then(|t| field(&t, "usage_usec").map(|us| us / 1000)),
		peak_mb: file("memory.peak").and_then(|t| Some(t.trim().parse::<u64>().ok()?.div_ceil(1 << 20))),
	};
	let mut all = tree(pid, scope.peak_mb.is_none());
	all.raise(scope);
	all
}

/// The number after `name` at the start of a line.
fn field(text: &str, name: &str) -> Option<u64> {
	let line = text.lines().find_map(|l| l.strip_prefix(name))?;
	line.trim_start_matches(':').split_whitespace().next()?.parse().ok()
}

/// CPU time and, with `memory`, the memory now of process `root` and all below it. Shared memory counts once (`Pss`),
/// and the highest use of a single process counts when it is more (`VmHWM`).
fn tree(root: u32, memory: bool) -> Usage {
	let (mut ticks, mut pss, mut high) = (None, None, None);
	// A child between `vfork` and `exec` still is its parent's memory: the same text, addresses too.
	let mut maps = HashSet::new();
	let mut todo = vec![(root, None)];
	let mut seen = 0;
	while let Some((pid, parent)) = todo.pop() {
		let dir = PathBuf::from(format!("/proc/{pid}"));
		let read = |f: &str| std::fs::read_to_string(dir.join(f)).ok();
		// Its own time before its children: one reaped in between counts here or there, never twice.
		let Some((ppid, t)) = read("stat").as_deref().and_then(stat) else {
			continue;
		};
		// Another process got the id.
		if parent.is_some_and(|p| p != ppid) {
			continue;
		}
		ticks = Some(ticks.unwrap_or(0) + t);
		if memory {
			let map = read("smaps_rollup").unwrap_or_default();
			if let Some(kb) = field(&map, "Pss")
				&& maps.insert(map)
			{
				pss = Some(pss.unwrap_or(0) + kb);
			}
			high = high.max(read("status").and_then(|t| field(&t, "VmHWM")));
		}
		seen += 1;
		if seen + todo.len() >= MAX_PROCS {
			continue;
		}
		for task in std::fs::read_dir(dir.join("task")).into_iter().flatten().flatten() {
			let children = std::fs::read_to_string(task.path().join("children")).unwrap_or_default();
			todo.extend(
				children
					.split_whitespace()
					.filter_map(|c| Some((c.parse().ok()?, Some(pid)))),
			);
		}
	}
	Usage {
		// Linux counts in hundredths of a second here, whatever the kernel's own tick.
		cpu_ms: ticks.map(|t: u64| t * 10),
		peak_mb: pss.max(high).map(|kb| kb.div_ceil(1024)),
	}
}

/// From `/proc/PID/stat`: the parent, and the CPU time of the process and of the children it waited for.
fn stat(text: &str) -> Option<(u32, u64)> {
	// The name may hold spaces and brackets.
	let f: Vec<&str> = text.rsplit_once(") ")?.1.split(' ').collect();
	let ticks = f.get(11..15)?.iter().filter_map(|n| n.parse::<u64>().ok()).sum();
	Some((f.get(1)?.parse().ok()?, ticks))
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn a_name_with_brackets_does_not_shift_the_fields() {
		let text = "42 (a) b (c) S 7 42 42 0 -1 0 1 2 3 4 10 20 300 4000 20 0 1 0 99";
		assert_eq!(stat(text), Some((7, 4330)));
		assert_eq!(stat("42 (x"), None);
	}

	#[test]
	fn fields_are_found_by_their_whole_name() {
		assert_eq!(
			field("usage_usec 1234567\nuser_usec 9\n", "usage_usec"),
			Some(1_234_567)
		);
		assert_eq!(
			field("Rss:  10 kB\nPss:   2048 kB\nPss_Anon: 1 kB\n", "Pss"),
			Some(2048)
		);
		assert_eq!(field("x 1\n", "usage_usec"), None);
	}

	#[test]
	fn a_cgroup_says_it_all() {
		let d = tempfile::tempdir().unwrap();
		std::fs::write(d.path().join("cpu.stat"), "usage_usec 90000000000\nuser_usec 1\n").unwrap();
		std::fs::write(d.path().join("memory.peak"), "536870912\n").unwrap();
		let all = usage(std::process::id(), Some(d.path()));
		assert_eq!((all.cpu_ms, all.peak_mb), (Some(90_000_000), Some(512)));
	}
}
