//! Windows: sysinfo for CPU use and memory, CIM (through one PowerShell call in `refresh`) for GPUs and the
//! battery. Idle time would need the Win32 input API, which this code does not call: presence stays unknown.

use super::{Sample, Slow};
use std::collections::BTreeMap;

/// CPU use is measured between two samples, so the `System` is kept.
pub(crate) struct Sampler(sysinfo::System);

impl Default for Sampler {
	fn default() -> Self {
		let mut s = sysinfo::System::new();
		s.refresh_cpu_usage();
		Self(s)
	}
}

impl Sampler {
	/// Windows has no load average: the share of CPU time busy since the last sample, times the CPUs, stands in.
	pub(crate) fn sample(&mut self) -> Sample {
		self.0.refresh_cpu_usage();
		self.0.refresh_memory();
		let cpus = self.0.cpus().len().max(1) as f32;
		Sample {
			load1: self.0.global_cpu_usage() / 100.0 * cpus,
			mem_total_mb: self.0.total_memory() >> 20,
			mem_avail_mb: self.0.available_memory() >> 20,
		}
	}
}

/// The battery state `refresh` read.
pub(crate) fn on_battery(slow: Option<bool>) -> bool {
	slow.unwrap_or(false)
}

pub(crate) use super::shared::{cpu, os_details};

/// What `slow` asks PowerShell for: the video controllers and the batteries' states, as JSON arrays.
const CIM: &str = "@{g=@(Get-CimInstance Win32_VideoController | Select-Object Name,AdapterCompatibility,AdapterRAM,\
	DriverVersion,PNPDeviceID); b=@(Get-CimInstance Win32_Battery | ForEach-Object BatteryStatus)} | \
	ConvertTo-Json -Compress -Depth 3";

/// GPUs from `Win32_VideoController` and the battery from `Win32_Battery`, in one PowerShell call.
pub(crate) async fn slow(path_env: &str, have_nvidia: bool) -> Slow {
	let ps = crate::which("powershell", path_env).unwrap_or_else(|| "powershell.exe".into());
	let args = ["-NoProfile", "-NonInteractive", "-Command", CIM];
	match crate::run_for(&ps, &args, Some(path_env), &[], super::shared::SLOW_TIMEOUT).await {
		Some(o) if o.ok => {
			let (gpus, on_battery) = crate::parse::windows_cim(&o.stdout, have_nvidia);
			Slow {
				gpus,
				on_battery: Some(on_battery),
			}
		}
		_ => Slow::default(),
	}
}

/// Unknown: see the module.
pub(crate) fn idle_ms(_path_env: &str) -> Option<u64> {
	None
}

/// None: Windows has no login shell to ask.
pub(crate) async fn login_path() -> Option<String> {
	None
}

/// None: a Windows desktop session needs no variables passed on.
pub(crate) fn desktop_env() -> BTreeMap<String, String> {
	BTreeMap::new()
}
