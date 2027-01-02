//! Linux and Android: `/proc`, `/sys`, X11 and the login shell.

use super::{Sample, Slow};
use sc_proto::Capability;
use std::collections::BTreeMap;
use std::path::Path;

/// Load sampling; nothing to keep between samples here.
#[derive(Default)]
pub(crate) struct Sampler;

impl Sampler {
	/// `/proc/loadavg` and `/proc/meminfo`.
	pub(crate) fn sample(&mut self) -> Sample {
		let read = |p: &str| std::fs::read_to_string(p).unwrap_or_default();
		let (mem_total_mb, mem_avail_mb) = crate::parse_meminfo(&read("/proc/meminfo"));
		Sample {
			load1: read("/proc/loadavg")
				.split_whitespace()
				.next()
				.and_then(|x| x.parse().ok())
				.unwrap_or(0.0),
			mem_total_mb,
			mem_avail_mb,
		}
	}
}

/// CPU time counters from `/proc/stat`, for the busy share between two reads.
#[derive(Default)]
pub(crate) struct CpuTimes(Option<(u64, u64)>);

impl CpuTimes {
	/// The busy share of all CPUs since the last call and how many CPUs `/proc/stat` lists; `None` the first time,
	/// and where it cannot be read (Android hides it from apps).
	pub(crate) fn share(&mut self) -> Option<(f64, u32)> {
		let (busy, total, cpus) = crate::parse_proc_stat(&std::fs::read_to_string("/proc/stat").ok()?)?;
		let (b0, t0) = self.0.replace((busy, total))?;
		let dt = total.checked_sub(t0).filter(|d| *d > 0)?;
		Some(((busy.saturating_sub(b0) as f64 / dt as f64).clamp(0.0, 1.0), cpus))
	}

	/// `(total, available)` memory in MB, when `/proc/meminfo` says.
	pub(crate) fn mem(&mut self) -> Option<(u64, u64)> {
		let (total, avail) = crate::parse_meminfo(&std::fs::read_to_string("/proc/meminfo").ok()?);
		(total > 0).then_some((total, avail))
	}
}

/// Any battery discharging, from `/sys/class/power_supply` (cheap: read on every sample).
pub(crate) fn on_battery(_slow: Option<bool>) -> bool {
	!crate::discharging(Path::new("/sys/class/power_supply")).is_empty()
}

/// `cpu/<vendor>` from `/proc/cpuinfo`.
pub(crate) fn cpu() -> Option<Capability> {
	crate::parse_cpuinfo(&std::fs::read_to_string("/proc/cpuinfo").unwrap_or_default())
}

/// The distribution's version, and `distro`, `like` (what it derives from) and `libc` (`glibc`, `musl`): what decides
/// which packages and binaries fit.
pub(crate) fn os_details(c: &mut Capability) {
	let release = ["/etc/os-release", "/usr/lib/os-release"]
		.iter()
		.find_map(|p| std::fs::read_to_string(p).ok())
		.unwrap_or_default();
	let mut sh = Vec::new();
	if let Ok(f) = std::fs::File::open("/bin/sh") {
		use std::io::Read;
		let _ = f.take(8 << 10).read_to_end(&mut sh);
	}
	crate::parse::linux_details(&release, &sh, c);
}

/// AMD, Intel (and NVIDIA without `nvidia-smi`) GPUs from `/sys/class/drm`, named by `rocm-smi` when it is there.
pub(crate) async fn slow(path_env: &str, have_nvidia: bool) -> Slow {
	let mut drm = crate::drm_gpus(Path::new("/sys/class/drm"), have_nvidia);
	if drm.iter().any(|(_, c)| c.id.starts_with("gpu/amd/"))
		&& let Some(prog) = crate::which("rocm-smi", path_env)
		&& let Some(o) = crate::run(&prog, &["--showproductname", "--json"], Some(path_env), &[]).await
	{
		crate::name_amd_cards(&mut drm, &o.stdout);
	}
	Slow {
		gpus: drm.into_iter().map(|(_, c)| c).collect(),
		devices: crate::kfd_gpus(Path::new("/sys/class/kfd/kfd/topology/nodes")),
		on_battery: None,
	}
}

/// No idle source but X11 and a command here.
pub(crate) fn idle_ms(_path_env: &str) -> Option<u64> {
	None
}

/// Homebrew on Linux, a multi-user Nix and snap.
pub(crate) const BINS: &[&str] = &[
	"/home/linuxbrew/.linuxbrew/bin",
	"/nix/var/nix/profiles/default/bin",
	"/snap/bin",
];

/// This user's login shell in `/etc/passwd`: few service managers set `SHELL`.
pub(crate) async fn login_shell() -> Option<String> {
	let uid = rustix::process::getuid().as_raw().to_string();
	let users = std::fs::read_to_string("/etc/passwd").ok()?;
	let me = users.lines().find(|l| l.split(':').nth(2) == Some(&uid))?;
	me.rsplit(':').next().map(str::to_string)
}

/// The login shell's `PATH` (`$SHELL -lc`, 5 s at most).
pub(crate) async fn login_path() -> Option<String> {
	crate::login_shell_path().await
}

/// The desktop session's `DISPLAY`, `WAYLAND_DISPLAY`, `DBUS_SESSION_BUS_ADDRESS`, `XAUTHORITY` and
/// `XDG_RUNTIME_DIR`, from a process of this user that has `DISPLAY` or `WAYLAND_DISPLAY`: the lowest-numbered one
/// on the live session bus most of them share, else the lowest-numbered one; empty when there is none. Displays of
/// a test X server (Xvfb, Xephyr, Xvnc) are skipped.
pub(crate) fn desktop_env() -> BTreeMap<String, String> {
	use std::os::unix::fs::MetadataExt;
	let uid = rustix::process::getuid().as_raw();
	let mut pids: Vec<u32> = std::fs::read_dir("/proc")
		.into_iter()
		.flatten()
		.flatten()
		.filter_map(|e| e.file_name().to_str()?.parse().ok())
		.collect();
	pids.sort_unstable();
	let test_displays = test_x_displays(&pids);
	let envs = pids
		.into_iter()
		.filter(|p| std::fs::metadata(format!("/proc/{p}")).is_ok_and(|m| m.uid() == uid))
		.filter_map(|p| crate::presence::desktop_env_from(&std::fs::read(format!("/proc/{p}/environ")).ok()?))
		.filter(|e| {
			e.get("DISPLAY")
				.and_then(|d| crate::presence::display_number(d))
				.is_none_or(|n| !test_displays.iter().any(|t| t == n))
		});
	crate::presence::pick_desktop(envs).unwrap_or_default()
}

/// Display numbers served by Xvfb, Xephyr or Xvnc: test sessions (GUI tests, other agents), never the desktop.
fn test_x_displays(pids: &[u32]) -> Vec<String> {
	pids.iter()
		.filter_map(|p| std::fs::read(format!("/proc/{p}/cmdline")).ok())
		.filter_map(|c| {
			let mut args = c.split(|b| *b == 0).filter_map(|a| std::str::from_utf8(a).ok());
			let prog = args.next()?.rsplit('/').next()?;
			if !matches!(prog, "Xvfb" | "Xephyr" | "Xvnc") {
				return None;
			}
			args.find_map(|a| crate::presence::display_number(a).map(str::to_string))
		})
		.collect()
}
