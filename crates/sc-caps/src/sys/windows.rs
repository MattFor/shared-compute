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

pub(crate) use super::shared::{CpuTimes, cpu, os_details};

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
				..Default::default()
			}
		}
		_ => Slow::default(),
	}
}

/// Unknown: see the module.
pub(crate) fn idle_ms(_path_env: &str) -> Option<u64> {
	None
}

/// Nothing: installers add their folder to the `PATH` in the registry.
pub(crate) const BINS: &[&str] = &[];

/// None: Windows has no login shell.
pub(crate) async fn login_shell() -> Option<String> {
	None
}

/// The `PATH` a new logon would get, from the registry: the machine's, then the user's. The daemon's own is as old as
/// the daemon.
pub(crate) async fn login_path() -> Option<String> {
	let own = std::env::var("PATH").unwrap_or_default();
	let ps = crate::which("powershell", &own).unwrap_or_else(|| "powershell.exe".into());
	let script = "[Console]::OutputEncoding = [Text.Encoding]::UTF8; \
		'Machine', 'User' | ForEach-Object { [Environment]::GetEnvironmentVariable('Path', $_) }";
	let args = ["-NoProfile", "-NonInteractive", "-Command", script];
	let o = crate::run(&ps, &args, None, &[]).await.filter(|o| o.ok)?;
	let path: Vec<&str> = o.stdout.lines().map(str::trim).filter(|l| !l.is_empty()).collect();
	(!path.is_empty()).then(|| path.join(";"))
}

/// None: a Windows desktop session needs no variables passed on.
pub(crate) fn desktop_env() -> BTreeMap<String, String> {
	BTreeMap::new()
}

#[cfg(test)]
mod tests {
	use std::time::{Duration, Instant};

	#[tokio::test]
	async fn a_timed_out_probe_dies_with_its_children() {
		let d = tempfile::tempdir().unwrap();
		let pid_file = d.path().join("child.pid");
		let script = format!(
			"$c = Start-Process -PassThru -WindowStyle Hidden ping -ArgumentList '-n','60','127.0.0.1'; \
			 Set-Content -LiteralPath '{}' $c.Id; Start-Sleep 60",
			pid_file.display()
		);
		let path = std::env::var("PATH").unwrap();
		let ps = crate::which("powershell", &path).unwrap();
		let args = ["-NoProfile", "-NonInteractive", "-Command", script.as_str()];
		let out = crate::run_for(&ps, &args, Some(&path), &[], Duration::from_secs(8)).await;
		assert!(out.is_none(), "the probe ran over its time");
		let pid: u32 = std::fs::read_to_string(&pid_file).unwrap().trim().parse().unwrap();
		let t = Instant::now();
		while sc_config::os::pid_alive(pid) {
			assert!(t.elapsed() < Duration::from_secs(10), "the probe's child outlived it");
			tokio::time::sleep(Duration::from_millis(100)).await;
		}
	}
}
