//! What macOS and Windows both read through sysinfo.

use sc_proto::Capability;
use std::time::Duration;

/// How long a slow OS query (PowerShell's CIM, `system_profiler`) may run.
pub(crate) const SLOW_TIMEOUT: Duration = Duration::from_secs(30);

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
