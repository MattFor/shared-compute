//! Admission by measured room (`jobs.admit = "load"`, DESIGN.md, Resources): whether one more job fits now, from
//! this machine's own reading and the jobs it already admitted. Plain functions of their inputs and a given `now`.

use sc_config::JobsConfig;
use std::time::{Duration, Instant};

/// A job counts with its whole ask for this long after its command starts: a build's load arrives only after the
/// sync and the first seconds of the command, so a burst is never all admitted on one idle reading.
pub const WARM_UP: Duration = Duration::from_secs(45);
/// A reading older than this measures nothing: every job then counts with its whole ask for as long as it runs.
pub const STALE: Duration = Duration::from_secs(10);
/// Memory a job is charged at least, in MB (its `--mem` when that is more).
pub const JOB_MEM_MB: u64 = 1024;
/// Memory never given to jobs, at least, in MB (else a tenth of the total, or `jobs.min_mem_mb` when larger).
const MEM_FLOOR_MB: u64 = 1024;

/// What this machine measured, for admission by measured room. The daemon sets it every few seconds with
/// [`crate::Executor::set_reading`]; a test sets any load it likes the same way.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Reading {
	/// CPUs jobs may use (0: this machine's own count).
	pub cpus: u32,
	/// CPUs busy now, measured over the last seconds; `None` where this OS cannot say.
	pub busy: Option<f64>,
	/// The one-minute load average, used only without `busy`.
	pub load1: Option<f64>,
	/// Total memory in MB, when known.
	pub mem_total_mb: Option<u64>,
	/// Memory available to new work in MB, when known.
	pub mem_avail_mb: Option<u64>,
	/// A person is using this machine: its own presence, by `Presence::active_within` and `presence.active_s`.
	pub in_use: bool,
}

/// CPUs never given to jobs on a machine with `cpus` CPUs: one, or an eighth of a big machine; while a person uses
/// it, two, or a quarter. A one-CPU machine keeps none while idle, and nothing new starts on one or two CPUs while
/// a person is there.
pub fn reserve(cpus: u32, in_use: bool) -> u32 {
	let idle = (cpus / 8).max(1).min(cpus.saturating_sub(1));
	if in_use {
		(cpus / 4).max(idle + 1).min(cpus)
	} else {
		idle
	}
}

/// What one job is charged: CPUs and memory in MB.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Ask {
	pub cpus: u32,
	pub mem_mb: u64,
}

/// A job admitted here.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Charge {
	pub ask: Ask,
	/// When its command started; `None` while it still waits for a lock or syncs.
	pub started: Option<Instant>,
}

/// The inputs of one decision.
pub(crate) struct Room<'a> {
	pub jobs: &'a JobsConfig,
	/// CPUs it counts (the reading's, else this machine's).
	pub cpus: u32,
	/// The reading, unless there is none or it is stale.
	pub reading: Option<&'a Reading>,
	pub charges: &'a [Charge],
	pub now: Instant,
}

impl Room<'_> {
	/// CPUs busy now, when measured: the reading's `busy`, else its load average, within `0..=cpus` (a value that
	/// is not a number counts as fully busy).
	fn measured(&self) -> Option<f64> {
		let cpus = f64::from(self.cpus);
		let b = self.reading.and_then(|r| r.busy.or(r.load1))?;
		Some(if b.is_finite() { b.clamp(0.0, cpus) } else { cpus })
	}

	/// A job still counted with its whole ask: before its warm-up ends, or always while nothing is measured.
	fn young(&self, c: &Charge, measured: bool) -> bool {
		!measured
			|| c.started
				.is_none_or(|t| self.now.saturating_duration_since(t) < WARM_UP)
	}

	/// What a job of `width` CPUs asking `mem_mb` is charged: its width, but never more than this machine gives
	/// jobs at all (so a wide job still runs on an idle machine), and at least [`JOB_MEM_MB`].
	pub fn ask(&self, width: u32, mem_mb: Option<u64>) -> Ask {
		Ask {
			cpus: width.min(self.cpus - reserve(self.cpus, false)).max(1),
			mem_mb: mem_mb.unwrap_or(0).max(JOB_MEM_MB),
		}
	}

	/// CPUs free for jobs now: the CPUs, less the reserve, what is measured busy and the young jobs' asks.
	pub fn free_cpus(&self, in_use: bool) -> f64 {
		let measured = self.measured();
		let held: u32 = self
			.charges
			.iter()
			.filter(|c| self.young(c, measured.is_some()))
			.map(|c| c.ask.cpus)
			.sum();
		f64::from(self.cpus) - f64::from(reserve(self.cpus, in_use)) - measured.unwrap_or(0.0) - f64::from(held)
	}

	/// The memory kept from jobs in MB: the largest of 1 GiB, a tenth of the total and `jobs.min_mem_mb`.
	fn mem_floor(r: &Reading, jobs: &JobsConfig) -> u64 {
		MEM_FLOOR_MB.max(r.mem_total_mb.unwrap_or(0) / 10).max(jobs.min_mem_mb)
	}

	/// The most memory one job can ever get here in MB (the total less the floor), when it is measured. A waiting
	/// job asking more would hold every later job back for ever.
	pub fn mem_for_jobs(&self) -> Option<u64> {
		let r = self.reading?;
		Some(r.mem_total_mb?.saturating_sub(Self::mem_floor(r, self.jobs)))
	}

	/// Memory free for jobs now in MB (above the floor, less the young jobs' asks), when it is measured.
	fn free_mem(&self) -> Option<i128> {
		let r = self.reading?;
		let floor = Self::mem_floor(r, self.jobs);
		let measured = self.measured().is_some();
		let held: u64 = self
			.charges
			.iter()
			.filter(|c| self.young(c, measured))
			.map(|c| c.ask.mem_mb)
			.sum();
		Some(i128::from(r.mem_avail_mb?) - i128::from(floor) - i128::from(held))
	}

	/// `jobs.max_load` against the reading's load average (else its busy CPUs), as slots mode applies it.
	fn over_load(&self) -> Option<String> {
		let max = f64::from(self.jobs.max_load);
		let l = self.reading.and_then(|r| r.load1.or(r.busy))?;
		(max > 0.0 && (l.is_nan() || l > max)).then(|| format!("load {l:.2} here is above jobs.max_load = {max}"))
	}

	/// Whether one more job on a device of its own (a runner, a GPU) fits now: the measured CPUs are not what it
	/// uses, but the job ceiling, `jobs.max_load` and the memory floor (with `mem_mb` it asks) still bind it.
	pub fn fits_device(&self, mem_mb: u64) -> Result<(), String> {
		self.fits_limits()?;
		self.fits_mem(mem_mb)
	}

	fn fits_limits(&self) -> Result<(), String> {
		let (n, ceiling) = (self.charges.len() as u32, self.jobs.ceiling(self.cpus));
		if n >= ceiling {
			return Err(format!("{n} jobs running, the most jobs.max_jobs allows"));
		}
		self.over_load().map_or(Ok(()), Err)
	}

	fn fits_mem(&self, mem_mb: u64) -> Result<(), String> {
		match self.free_mem() {
			Some(m) if m < i128::from(mem_mb) => Err(format!(
				"no room now: {} MB memory free for jobs, a job takes {mem_mb}",
				m.max(0)
			)),
			_ => Ok(()),
		}
	}

	/// Whether one more job charged `ask` fits now (keeping the larger reserve when `in_use`), or why not.
	pub fn fits(&self, ask: Ask, in_use: bool) -> Result<(), String> {
		self.fits_limits()?;
		let free = self.free_cpus(in_use);
		// The reason goes back to the origin: it never says whether a person is here.
		if free + 1e-9 < f64::from(ask.cpus) {
			return Err(format!(
				"no room now: {:.1} of {} CPUs free for jobs, a job takes {}",
				free.max(0.0),
				self.cpus,
				ask.cpus
			));
		}
		self.fits_mem(ask.mem_mb)
	}

	/// Whether this machine is busy by its fresh reading: the CPUs or `jobs.max_load` leave no room for one more job
	/// charged `ask`, whatever the job ceiling (a node that runs no jobs is not busy). `None` without a reading.
	pub fn busy(&self, ask: Ask) -> Option<bool> {
		self.measured()?;
		Some(self.over_load().is_some() || self.free_cpus(false) + 1e-9 < f64::from(ask.cpus))
	}

	/// How many more jobs charged `ask` fit now.
	pub fn more(&self, ask: Ask, in_use: bool) -> u32 {
		if self.over_load().is_some() {
			return 0;
		}
		let left = self.jobs.ceiling(self.cpus).saturating_sub(self.charges.len() as u32);
		let by_cpu = ((self.free_cpus(in_use) + 1e-9) / f64::from(ask.cpus.max(1))).floor();
		let by_mem = self
			.free_mem()
			.map_or(f64::INFINITY, |m| (m.max(0) / i128::from(ask.mem_mb.max(1))) as f64);
		// `as` saturates a float: a negative room is 0, a huge one stops at the ceiling.
		left.min(by_cpu.min(by_mem).max(0.0) as u32)
	}
}

/// The `width` least pinned of `cpus` outside those kept free, by `pins` (jobs pinned to each CPU), ties taken in turn
/// from place `next`; pinned from now on. Kept CPUs stay out of every set, so where `taskset` works jobs never take
/// every core.
pub(crate) fn pick_cpus(pins: &mut Vec<u32>, cpus: &[usize], next: &mut usize, width: u32, in_use: bool) -> Vec<usize> {
	let Some(last) = cpus.iter().max() else {
		return Vec::new();
	};
	pins.resize(pins.len().max(last + 1), 0);
	let total = cpus.len();
	let kept = (reserve(total as u32, in_use) as usize).min(total - 1);
	let start = *next % total;
	let mut order: Vec<usize> = (kept..total).collect();
	order.sort_by_key(|&i| (pins[cpus[i]], (i + total - start) % total));
	order.truncate((width as usize).clamp(1, order.len()));
	*next = order.last().map_or(0, |&i| (i + 1) % total);
	let mut picked: Vec<usize> = order.iter().map(|&i| cpus[i]).collect();
	picked.sort_unstable();
	for &i in &picked {
		pins[i] += 1;
	}
	picked
}

#[cfg(test)]
mod tests {
	use super::*;
	use sc_config::Admit;

	fn load(max_jobs: Option<u32>) -> JobsConfig {
		JobsConfig {
			admit: Admit::Load,
			max_jobs,
			..Default::default()
		}
	}

	fn idle(cpus: u32) -> Reading {
		Reading {
			cpus,
			busy: Some(0.0),
			mem_total_mb: Some(64_000),
			mem_avail_mb: Some(60_000),
			..Default::default()
		}
	}

	fn room<'a>(jobs: &'a JobsConfig, r: Option<&'a Reading>, charges: &'a [Charge], now: Instant) -> Room<'a> {
		Room {
			jobs,
			cpus: r.map_or(16, |r| r.cpus),
			reading: r,
			charges,
			now,
		}
	}

	#[test]
	fn reserves_on_small_and_big_machines() {
		let table: Vec<(u32, u32, u32)> = [1, 2, 4, 8, 16, 32, 64]
			.map(|c| (c, reserve(c, false), reserve(c, true)))
			.to_vec();
		assert_eq!(
			table,
			[
				(1, 0, 1),
				(2, 1, 2),
				(4, 1, 2),
				(8, 1, 2),
				(16, 2, 4),
				(32, 4, 8),
				(64, 8, 16)
			]
		);
	}

	#[test]
	fn idle_jobs_after_their_warm_up_leave_room_for_many_more_up_to_the_ceiling() {
		let jobs = load(None);
		let t0 = Instant::now();
		let r = Reading {
			busy: Some(1.6),
			..idle(16)
		};
		let c = |cpus| Charge {
			ask: Ask {
				cpus,
				mem_mb: JOB_MEM_MB,
			},
			started: Some(t0),
		};
		let two = [c(2), c(2)];
		let later = t0 + WARM_UP;
		let rm = room(&jobs, Some(&r), &two, later);
		let ask = rm.ask(2, None);
		assert_eq!(rm.more(ask, false), 6, "(16 - 2 kept - 1.6 busy) / 2");
		let one_cpu = rm.ask(1, None);
		assert_eq!(rm.more(one_cpu, false), 12);
		let jobs = load(Some(5));
		assert_eq!(
			room(&jobs, Some(&r), &two, later).more(one_cpu, false),
			3,
			"max_jobs stays the ceiling"
		);
		let unset = load(None);
		let many = vec![c(1); 16];
		assert!(
			room(&unset, Some(&r), &many, later)
				.fits(one_cpu, false)
				.unwrap_err()
				.contains("jobs.max_jobs"),
			"unset: the CPU count"
		);
	}

	#[test]
	fn a_burst_is_held_back_by_warm_up_charges() {
		let jobs = load(None);
		let r = idle(16);
		let t0 = Instant::now();
		let mut charges: Vec<Charge> = Vec::new();
		let mut admitted = 0;
		for _ in 0..15 {
			let rm = room(&jobs, Some(&r), &charges, t0);
			let ask = rm.ask(4, None);
			if rm.fits(ask, false).is_ok() {
				charges.push(Charge { ask, started: None });
				admitted += 1;
			}
		}
		assert_eq!(admitted, 3, "(16 - 2) / 4 on one idle reading");
		// Started a second ago, still young: the same idle reading admits nothing more.
		for c in &mut charges {
			c.started = Some(t0);
		}
		let rm = room(&jobs, Some(&r), &charges, t0 + Duration::from_secs(1));
		let e = rm.fits(rm.ask(4, None), false).unwrap_err();
		assert!(e.contains("2.0 of 16 CPUs free for jobs, a job takes 4"), "{e}");
		// After the warm-up only what is measured counts.
		let rm = room(&jobs, Some(&r), &charges, t0 + WARM_UP);
		assert_eq!(rm.more(rm.ask(4, None), false), 3);
	}

	#[test]
	fn a_busy_machine_has_no_room_and_nothing_measured_counts_every_job_whole() {
		let jobs = load(None);
		let busy = Reading {
			busy: Some(13.0),
			..idle(16)
		};
		let now = Instant::now();
		let rm = room(&jobs, Some(&busy), &[], now);
		assert!(
			rm.fits(rm.ask(2, None), false)
				.unwrap_err()
				.contains("1.0 of 16 CPUs free")
		);
		let nan = Reading {
			busy: Some(f64::NAN),
			..idle(16)
		};
		assert_eq!(
			room(&jobs, Some(&nan), &[], now).free_cpus(false),
			-2.0,
			"not a number: fully busy"
		);
		let old = Charge {
			ask: Ask {
				cpus: 4,
				mem_mb: JOB_MEM_MB,
			},
			started: Some(now - 10 * WARM_UP),
		};
		let unmeasured = Reading {
			busy: None,
			load1: None,
			..idle(16)
		};
		let three = [old; 3];
		for r in [None, Some(&unmeasured)] {
			let rm = room(&jobs, r, &three, now);
			assert_eq!(rm.free_cpus(false), 2.0, "16 - 2 kept - 3 x 4, however old: {r:?}");
		}
		let by_load = Reading {
			busy: None,
			load1: Some(6.0),
			..idle(16)
		};
		assert_eq!(
			room(&jobs, Some(&by_load), &three, now).free_cpus(false),
			8.0,
			"the load average stands in"
		);
	}

	#[test]
	fn busy_is_measured_room_whatever_the_ceiling_or_admission_mode() {
		let now = Instant::now();
		let ask = |rm: &Room<'_>| rm.ask(8, None);
		// A node that runs no jobs, or counts slots, is busy only by what it measures.
		let calm = idle(16);
		for jobs in [load(Some(0)), JobsConfig::default()] {
			let rm = room(&jobs, Some(&calm), &[], now);
			assert_eq!(rm.busy(ask(&rm)), Some(false), "{:?}", jobs.admit);
			let full = Reading {
				busy: Some(7.0),
				..idle(16)
			};
			let rm = room(&jobs, Some(&full), &[], now);
			assert_eq!(rm.busy(ask(&rm)), Some(true), "16 - 2 kept - 7 < 8");
			assert_eq!(room(&jobs, None, &[], now).busy(ask(&rm)), None, "nothing measured");
		}
		let over = JobsConfig {
			max_load: 4.0,
			..Default::default()
		};
		let loaded = Reading {
			busy: None,
			load1: Some(5.0),
			..idle(16)
		};
		let rm = room(&over, Some(&loaded), &[], now);
		assert_eq!(rm.busy(ask(&rm)), Some(true), "above jobs.max_load");
	}

	#[test]
	fn low_memory_has_no_room() {
		let jobs = JobsConfig {
			min_mem_mb: 3000,
			..load(None)
		};
		let r = Reading {
			mem_total_mb: Some(16_000),
			mem_avail_mb: Some(5_000),
			..idle(16)
		};
		let now = Instant::now();
		let rm = room(&jobs, Some(&r), &[], now);
		assert_eq!(rm.more(rm.ask(1, None), false), 1, "(5000 - 3000 floor) / 1024");
		let e = rm.fits(rm.ask(1, Some(2500)), false).unwrap_err();
		assert!(e.contains("2000 MB memory free for jobs, a job takes 2500"), "{e}");
		assert_eq!(
			rm.ask(1, Some(1)).mem_mb,
			JOB_MEM_MB,
			"a small ask never lowers the charge"
		);
		let unknown = Reading {
			mem_avail_mb: None,
			..r
		};
		assert!(
			room(&jobs, Some(&unknown), &[], now)
				.fits(rm.ask(1, Some(1 << 30)), false)
				.is_ok()
		);
	}

	#[test]
	fn in_use_keeps_more_free() {
		let jobs = load(None);
		let r = Reading {
			busy: Some(20.0),
			..idle(32)
		};
		let rm = room(&jobs, Some(&r), &[], Instant::now());
		let ask = rm.ask(4, None);
		assert_eq!((rm.more(ask, false), rm.more(ask, true)), (2, 1));
		let tight = Reading { busy: Some(21.0), ..r };
		let rm = room(&jobs, Some(&tight), &[], Instant::now());
		assert!(rm.fits(ask, false).is_ok());
		let e = rm.fits(ask, true).unwrap_err();
		assert!(
			e.contains("3.0 of 32 CPUs free for jobs, a job takes 4") && !e.contains("use"),
			"{e}"
		);
	}

	#[test]
	fn cpu_sets_spread_over_the_least_pinned_cpus_and_skip_the_kept_ones() {
		let (mut pins, mut next) = (vec![0u32; 8], 0);
		let all: Vec<usize> = (0..8).collect();
		let mut pick = |w, in_use| pick_cpus(&mut pins, &all, &mut next, w, in_use);
		assert_eq!(pick(2, false), [1, 2], "CPU 0 is kept");
		assert_eq!(pick(2, false), [3, 4]);
		assert_eq!(
			pick(4, false),
			[1, 5, 6, 7],
			"the free ones first, then the next in turn"
		);
		assert_eq!(
			pick(9, true),
			[2, 3, 4, 5, 6, 7],
			"two kept while in use; never wider than the rest"
		);
		assert_eq!(pins, [0, 2, 2, 2, 2, 2, 2, 2]);
		let (mut one, mut n1) = (vec![0u32; 1], 0);
		assert_eq!(
			pick_cpus(&mut one, &[0], &mut n1, 4, true),
			[0],
			"one CPU is never kept from a job"
		);
		// Another program took CPUs 0 to 3 for itself, and the next place was past the end.
		let (mut pins, mut next) = (vec![1u32; 2], 7);
		assert_eq!(pick_cpus(&mut pins, &[4, 5, 6, 7], &mut next, 2, false), [5, 7]);
		assert_eq!(pick_cpus(&mut pins, &[4, 5, 6, 7], &mut next, 1, false), [6]);
	}

	#[test]
	fn a_job_wider_than_the_machine_gives_still_runs_when_idle() {
		let jobs = load(None);
		let r = idle(4);
		let rm = room(&jobs, Some(&r), &[], Instant::now());
		let ask = rm.ask(4, None);
		assert_eq!(ask.cpus, 3, "4 CPUs, 1 kept");
		assert!(rm.fits(ask, false).is_ok() && rm.fits(ask, true).is_err());
		let none = load(Some(0));
		assert!(room(&none, Some(&r), &[], Instant::now()).fits(ask, false).is_err());
	}

	#[test]
	fn a_device_job_skips_the_cpus_but_not_the_ceiling_load_or_memory() {
		let (jobs, now) = (load(Some(2)), Instant::now());
		let busy = Reading {
			busy: Some(4.0),
			..idle(4)
		};
		let rm = room(&jobs, Some(&busy), &[], now);
		assert!(rm.fits(rm.ask(1, None), false).is_err(), "no CPUs free");
		assert!(rm.fits_device(0).is_ok());
		let short = Reading {
			mem_avail_mb: Some(6_000),
			..busy
		};
		let rm = room(&jobs, Some(&short), &[], now);
		let e = rm.fits_device(0).unwrap_err();
		assert!(e.contains("memory"), "under the floor, 10% of 64 000 MB: {e}");
		let two = [Charge {
			ask: Ask { cpus: 0, mem_mb: 0 },
			started: Some(now),
		}; 2];
		assert!(
			room(&jobs, Some(&busy), &two, now).fits_device(0).is_err(),
			"max_jobs = 2"
		);
		let jobs = JobsConfig {
			max_load: 2.0,
			..load(None)
		};
		assert!(room(&jobs, Some(&busy), &[], now).fits_device(0).is_err(), "max_load");
	}
}
