//! What only the OS can tell: load and memory, the CPU, the OS version, GPUs and battery, idle time, the desktop
//! session and the login shell's `PATH`. One module per OS: `/proc` and `/sys` (Linux, Android), macOS (sysinfo,
//! `system_profiler`, `pmset`, `ioreg`), Windows (sysinfo, CIM through PowerShell).

#[cfg(not(any(target_os = "macos", windows)))]
#[path = "procfs.rs"]
mod imp;
#[cfg(target_os = "macos")]
#[path = "macos.rs"]
mod imp;
#[cfg(windows)]
#[path = "windows.rs"]
mod imp;

#[cfg(unix)]
#[path = "root_unix.rs"]
mod root;
#[cfg(windows)]
#[path = "root_windows.rs"]
mod root;

pub(crate) use imp::*;
pub(crate) use root::root;

#[cfg(any(target_os = "macos", windows))]
mod shared;

use sc_proto::Capability;

/// One load sample.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct Sample {
	/// The one-minute load average, or on Windows the busy share of all CPUs times their number.
	pub load1: f32,
	/// Memory in MB.
	pub mem_total_mb: u64,
	/// Memory available to new work in MB.
	pub mem_avail_mb: u64,
}

/// What `refresh` learns from slow OS tools: GPUs the OS lists, and the battery when it cannot be read cheaply on
/// every sample (`None`: read it then).
#[derive(Clone, Debug, Default)]
pub(crate) struct Slow {
	/// GPUs (besides the ones `nvidia-smi` lists).
	pub gpus: Vec<Capability>,
	/// The devices behind them, where the OS numbers them as their toolkit does.
	pub devices: Vec<crate::GpuDevice>,
	/// Running on battery.
	pub on_battery: Option<bool>,
}
