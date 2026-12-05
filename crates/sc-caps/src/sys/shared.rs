//! What macOS and Windows both read through sysinfo.

use sc_proto::Capability;
use std::time::Duration;

/// How long a slow OS query (PowerShell's CIM, `system_profiler`) may run.
pub(crate) const SLOW_TIMEOUT: Duration = Duration::from_secs(30);

/// CPU use and memory through sysinfo, for the busy share between two reads.
#[derive(Default)]
pub(crate) struct CpuTimes {
	sys: sysinfo::System,
	primed: bool,
}

impl CpuTimes {
	/// The busy share of all CPUs since the last call and how many there are; `None` the first time.
	pub(crate) fn share(&mut self) -> Option<(f64, u32)> {
		self.sys.refresh_cpu_usage();
		let n = self.sys.cpus().len() as u32;
		let primed = std::mem::replace(&mut self.primed, true);
		(primed && n > 0).then(|| ((f64::from(self.sys.global_cpu_usage()) / 100.0).clamp(0.0, 1.0), n))
	}

	/// `(total, available)` memory in MB.
	pub(crate) fn mem(&mut self) -> Option<(u64, u64)> {
		self.sys.refresh_memory();
		let total = self.sys.total_memory() >> 20;
		(total > 0).then(|| (total, self.sys.available_memory() >> 20))
	}
}

/// `cpu/<vendor>` with `cores` and `model`.
pub(crate) fn cpu() -> Option<Capability> {
	let mut s = sysinfo::System::new();
	s.refresh_cpu_list(sysinfo::CpuRefreshKind::nothing());
	let first = s.cpus().first()?;
	Some(crate::parse::cpu_cap(first.vendor_id(), s.cpus().len(), first.brand()))
}

/// The OS version as the capability's version (`15.8.3`, `11`), and `build`: the kernel's version (Darwin's, or
/// the Windows build number).
pub(crate) fn os_details(c: &mut Capability) {
	if let Some(v) = sysinfo::System::os_version() {
		c.version = v.split_whitespace().next().map(str::to_string);
	}
	if let Some(k) = sysinfo::System::kernel_version() {
		c.attrs.insert("build".into(), k);
	}
}
