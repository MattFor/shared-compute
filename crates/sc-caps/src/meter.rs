//! Load as admission by measured room reads it (DESIGN.md, Resources): the CPUs busy over the last seconds,
//! smoothed, and memory. A test sets it through [`TEST_LOAD_ENV`] instead of loading the machine.

use crate::sys;
use sc_proto::Load;
use std::path::{Path, PathBuf};
use std::time::Instant;

/// Names a file of `key=value` words (`cpus`, `busy`, `load1`, `mem_total_mb`, `mem_avail_mb`) that replace what
/// this machine measures, read again on every reading. For tests only: a release build never reads it.
pub const TEST_LOAD_ENV: &str = "SHARED_COMPUTE_TEST_LOAD";

/// The file [`TEST_LOAD_ENV`] names, in a debug build.
fn fake_file() -> Option<PathBuf> {
	cfg!(debug_assertions)
		.then(|| std::env::var_os(TEST_LOAD_ENV))
		.flatten()
		.map(PathBuf::from)
}

/// How fast the smoothed CPU use follows a change: about two thirds of a step after this many seconds.
const SMOOTH_S: f64 = 5.0;
/// Most CPUs a test file may claim.
const MAX_FAKE_CPUS: u32 = 4096;

/// One reading.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Measure {
	/// CPUs jobs may use here.
	pub cpus: u32,
	/// CPUs busy, smoothed over the last seconds; `None` before a second reading, or where this OS cannot say.
	pub busy: Option<f64>,
	/// The one-minute load average, where this OS has one.
	pub load1: Option<f64>,
	/// Total memory in MB, when known.
	pub mem_total_mb: Option<u64>,
	/// Memory available to new work in MB, when known.
	pub mem_avail_mb: Option<u64>,
}

/// Measures CPU use between readings: keep one and read it every few seconds, each reading covering the time since
/// the one before. Separate from [`crate::Prober`], which the daemon replaces on every probe.
pub struct Meter {
	cpu: sys::CpuTimes,
	smooth: Option<f64>,
	last: Option<Instant>,
	fake: Option<PathBuf>,
}

impl Default for Meter {
	fn default() -> Self {
		Self::new()
	}
}

impl Meter {
	/// A meter for this machine, or for the file [`TEST_LOAD_ENV`] names.
	pub fn new() -> Self {
		Self {
			cpu: sys::CpuTimes::default(),
			smooth: None,
			last: None,
			fake: fake_file(),
		}
	}

	/// A meter whose readings `file` replaces (see [`TEST_LOAD_ENV`]).
	#[cfg(all(test, unix))]
	pub(crate) fn with_fake(file: PathBuf) -> Self {
		Self {
			fake: Some(file),
			..Self::new()
		}
	}

	/// Read now.
	pub fn read(&mut self) -> Measure {
		let now = Instant::now();
		let busy = self.cpu.share().map(|(share, n)| share * f64::from(n));
		let dt = self.last.replace(now).map(|t| now.duration_since(t).as_secs_f64());
		self.smooth = match (busy, self.smooth, dt) {
			(Some(b), Some(s), Some(dt)) => Some(s + (b - s) * (1.0 - (-dt / SMOOTH_S).exp())),
			(b, _, _) => b,
		};
		let mem = self.cpu.mem();
		let m = Measure {
			cpus: std::thread::available_parallelism().map_or(1, |n| n.get() as u32),
			busy: self.smooth,
			load1: sc_config::os::load1(),
			mem_total_mb: mem.map(|m| m.0),
			mem_avail_mb: mem.map(|m| m.1),
		};
		match &self.fake {
			Some(f) => read_fake(f).apply(m),
			None => m,
		}
	}
}

/// What a [`TEST_LOAD_ENV`] file says; each value it leaves out is measured.
#[derive(Clone, Debug, Default, PartialEq)]
pub(crate) struct Fake {
	cpus: Option<u32>,
	busy: Option<f64>,
	load1: Option<f64>,
	mem_total_mb: Option<u64>,
	mem_avail_mb: Option<u64>,
}

impl Fake {
	fn apply(&self, m: Measure) -> Measure {
		Measure {
			cpus: self.cpus.unwrap_or(m.cpus),
			busy: self.busy.or(m.busy),
			load1: self.load1.or(m.load1),
			mem_total_mb: self.mem_total_mb.or(m.mem_total_mb),
			mem_avail_mb: self.mem_avail_mb.or(m.mem_avail_mb),
		}
	}

	/// The same values in a heartbeat's `Load`.
	pub(crate) fn apply_load(&self, l: &mut Load) {
		if let Some(n) = self.cpus {
			l.cpus = n;
		}
		if let Some(x) = self.load1.or(self.busy) {
			l.load1 = x as f32;
		}
		if let Some(t) = self.mem_total_mb {
			l.mem_total_mb = t;
		}
		if let Some(a) = self.mem_avail_mb {
			l.mem_avail_mb = a;
		}
	}
}

/// `key=value` words; unknown keys, and values that are not finite non-negative numbers, are left out.
pub(crate) fn parse_fake(text: &str) -> Fake {
	let mut f = Fake::default();
	for (k, v) in text.split_whitespace().filter_map(|w| w.split_once('=')) {
		let num = || v.parse::<f64>().ok().filter(|x| x.is_finite() && *x >= 0.0);
		match k {
			"cpus" => f.cpus = v.parse().ok().filter(|n| (1..=MAX_FAKE_CPUS).contains(n)),
			"busy" => f.busy = num(),
			"load1" => f.load1 = num(),
			"mem_total_mb" => f.mem_total_mb = v.parse().ok(),
			"mem_avail_mb" => f.mem_avail_mb = v.parse().ok(),
			_ => {}
		}
	}
	f
}

fn read_fake(p: &Path) -> Fake {
	std::fs::read_to_string(p).map(|t| parse_fake(&t)).unwrap_or_default()
}

/// The [`TEST_LOAD_ENV`] file's values, when it is set.
pub(crate) fn fake_from_env() -> Option<Fake> {
	fake_file().map(|p| read_fake(&p))
}
