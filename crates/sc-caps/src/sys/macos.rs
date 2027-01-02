//! macOS: sysinfo for load and memory, `system_profiler` for GPUs, `pmset` for the battery, `ioreg` for idle time.

use super::{Sample, Slow};
use std::collections::BTreeMap;
use std::path::Path;
use std::time::Duration;

/// Load sampling through sysinfo.
#[derive(Default)]
pub(crate) struct Sampler(sysinfo::System);

impl Sampler {
	/// The one-minute load average and memory.
	pub(crate) fn sample(&mut self) -> Sample {
		self.0.refresh_memory();
		Sample {
			load1: sysinfo::System::load_average().one as f32,
			mem_total_mb: self.0.total_memory() >> 20,
			mem_avail_mb: self.0.available_memory() >> 20,
		}
	}
}

/// The battery state `refresh` read from `pmset`.
pub(crate) fn on_battery(slow: Option<bool>) -> bool {
	slow.unwrap_or(false)
}

pub(crate) use super::shared::{CpuTimes, cpu, os_details};

/// GPUs from `system_profiler SPDisplaysDataType -json`, the battery from `pmset -g batt`.
pub(crate) async fn slow(path_env: &str, _have_nvidia: bool) -> Slow {
	let sp = crate::run_for(
		Path::new("/usr/sbin/system_profiler"),
		&["SPDisplaysDataType", "-json"],
		Some(path_env),
		&[],
		super::shared::SLOW_TIMEOUT,
	)
	.await;
	let batt = crate::run(Path::new("/usr/bin/pmset"), &["-g", "batt"], Some(path_env), &[]).await;
	Slow {
		gpus: sp
			.map(|o| crate::parse::system_profiler_gpus(&o.stdout))
			.unwrap_or_default(),
		on_battery: batt.map(|o| crate::parse::pmset_on_battery(&o.stdout)),
		..Default::default()
	}
}

/// Milliseconds since the last keyboard or mouse input (`HIDIdleTime` from `ioreg -c IOHIDSystem`).
pub(crate) fn idle_ms(path_env: &str) -> Option<u64> {
	let out = crate::run_sync(
		Path::new("/usr/sbin/ioreg"),
		&["-c", "IOHIDSystem", "-d", "4"],
		path_env,
		&[],
		Duration::from_secs(1),
	)?;
	crate::parse::ioreg_idle_ms(&out)
}

/// Homebrew on Apple silicon and on Intel, and MacPorts.
pub(crate) const BINS: &[&str] = &["/opt/homebrew/bin", "/usr/local/bin", "/opt/local/bin"];

/// This user's login shell in the directory service: launchd sets no `SHELL`.
pub(crate) async fn login_shell() -> Option<String> {
	let home = sc_config::home_dir().ok()?;
	let user = format!("/Users/{}", home.file_name()?.to_str()?);
	let o = crate::run(
		Path::new("/usr/bin/dscl"),
		&[".", "-read", &user, "UserShell"],
		None,
		&[],
	)
	.await?;
	o.stdout.trim().strip_prefix("UserShell: ").map(str::to_string)
}

/// The login shell's `PATH` (`$SHELL -lc`, 5 s at most).
pub(crate) async fn login_path() -> Option<String> {
	crate::login_shell_path().await
}

/// None: a macOS desktop session needs no variables passed on.
pub(crate) fn desktop_env() -> BTreeMap<String, String> {
	BTreeMap::new()
}
