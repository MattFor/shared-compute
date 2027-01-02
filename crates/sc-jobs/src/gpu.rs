//! Sharing this node's GPUs out to its jobs (DESIGN.md, Jobs, GPUs asked).

use crate::lock;
use sc_caps::GpuDevice;
use sc_proto::{Capability, Requirement};
use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::Notify;

/// A waiting job holds later ones for the same model back this long at most, as [`crate::executor::HOLD`] does for
/// room: the wide job gets the devices that narrow ones free.
const HOLD: Duration = crate::executor::HOLD;
/// A waiting job looks again at least this often, for a hold that ran out.
const RECHECK: Duration = Duration::from_secs(5);

/// The GPU models among `caps` that meet every `gpu/...` need in `needs` (without one, every model). `gpu/cuda` is a
/// toolkit and no model: a need for it asks for an NVIDIA one.
pub(crate) fn models<'a>(caps: &'a [Capability], needs: &[&Requirement]) -> Vec<&'a Capability> {
	let cuda = |r: &Requirement| caps.iter().any(|c| c.id == "gpu/cuda" && r.matches(c));
	caps.iter()
		.filter(|c| c.id.starts_with("gpu/") && c.id != "gpu/cuda")
		.filter(|c| {
			needs
				.iter()
				.all(|r| r.matches(c) || (c.id.starts_with("gpu/nvidia/") && cuda(r)))
		})
		.collect()
}

/// The `gpu/...` needs that the runner a job goes through does not meet itself.
pub(crate) fn needs<'a>(needs: &'a [Requirement], runner: Option<&Capability>) -> Vec<&'a Requirement> {
	needs
		.iter()
		.filter(|r| r.segments[0] == "gpu" && !runner.is_some_and(|c| r.matches(c)))
		.collect()
}

/// What a job asks of the devices: `n` of any one of `models`.
#[derive(Clone, Debug)]
pub(crate) struct Ask {
	pub models: Vec<String>,
	pub n: usize,
	/// For itself; else it shares the device with the fewest jobs.
	pub alone: bool,
}

impl Ask {
	/// Why it waits.
	pub fn busy(&self) -> String {
		let models = self.models.join(" or ");
		match self.n {
			1 => format!("no free {models}"),
			n => format!("no {n} free {models}"),
		}
	}
}

/// This node's GPUs that can be told apart, and who holds them.
#[derive(Default)]
pub(crate) struct Gpus {
	st: Mutex<State>,
	freed: Notify,
}

#[derive(Default)]
struct State {
	devices: Vec<GpuDevice>,
	/// By device: its jobs, and whether the one there has it for itself.
	used: HashMap<String, (u32, bool)>,
	/// Waiting jobs by arrival.
	queue: VecDeque<(u64, Instant, Vec<String>)>,
	next: u64,
}

/// A job's devices, given back when this is dropped.
pub(crate) struct Taken {
	gpus: Arc<Gpus>,
	devices: Vec<GpuDevice>,
}

impl Taken {
	/// The devices, and whether the job has them for itself.
	pub fn held(&self) -> (Vec<String>, bool) {
		let ids: Vec<String> = self.devices.iter().map(|d| d.id.clone()).collect();
		let st = lock(&self.gpus.st);
		let alone = ids.first().and_then(|d| st.used.get(d)).is_some_and(|u| u.1);
		(ids, alone)
	}

	/// The variable that shows a program these devices only.
	pub fn env(&self) -> Option<(String, String)> {
		let ids: Vec<&str> = self.devices.iter().map(|d| d.id.as_str()).collect();
		Some((self.devices.first()?.var.into(), ids.join(",")))
	}
}

impl Drop for Taken {
	fn drop(&mut self) {
		let mut st = lock(&self.gpus.st);
		for d in &self.devices {
			if let Some(u) = st.used.get_mut(&d.id) {
				u.0 -= 1;
				if u.0 == 0 {
					st.used.remove(&d.id);
				}
			}
		}
		drop(st);
		self.gpus.freed.notify_waiters();
	}
}

/// A job's place among those waiting.
struct Turn<'a>(&'a Gpus, u64);

impl Drop for Turn<'_> {
	fn drop(&mut self) {
		lock(&self.0.st).queue.retain(|(t, ..)| *t != self.1);
		self.0.freed.notify_waiters();
	}
}

impl Gpus {
	/// The devices from now on; a job keeps the ones it holds.
	pub fn set(&self, devices: Vec<GpuDevice>) {
		lock(&self.st).devices = devices;
		self.freed.notify_waiters();
	}

	/// How many devices the model `cap` has here.
	pub fn count(&self, cap: &str) -> usize {
		lock(&self.st).devices.iter().filter(|d| d.cap == cap).count()
	}

	/// Devices no job holds; `None` without any.
	pub fn free(&self) -> Option<u32> {
		let st = lock(&self.st);
		let free = st.devices.iter().filter(|d| !st.used.contains_key(&d.id)).count();
		(!st.devices.is_empty()).then_some(free as u32)
	}

	/// Whether `ask` would get its devices now.
	pub fn fits(&self, ask: &Ask) -> bool {
		pick(&lock(&self.st), ask, None).is_some()
	}

	/// All the devices of `ask` at once, or none.
	pub fn take(self: &Arc<Self>, ask: &Ask) -> Option<Taken> {
		self.take_turn(ask, None)
	}

	/// The devices `ids` for a job that runs on them already; one that is gone is left out.
	pub fn hold(self: &Arc<Self>, ids: &[String], alone: bool) -> Taken {
		let mut st = lock(&self.st);
		let devices: Vec<GpuDevice> = st.devices.iter().filter(|d| ids.contains(&d.id)).cloned().collect();
		for d in &devices {
			let u = st.used.entry(d.id.clone()).or_default();
			*u = (u.0 + 1, alone);
		}
		drop(st);
		Taken {
			gpus: self.clone(),
			devices,
		}
	}

	fn take_turn(self: &Arc<Self>, ask: &Ask, turn: Option<u64>) -> Option<Taken> {
		let mut st = lock(&self.st);
		let devices = pick(&st, ask, turn)?;
		for d in &devices {
			let u = st.used.entry(d.id.clone()).or_default();
			*u = (u.0 + 1, ask.alone);
		}
		Some(Taken {
			gpus: self.clone(),
			devices,
		})
	}

	/// Wait for the devices of `ask`, in arrival order among the jobs for the same model.
	pub async fn wait(self: &Arc<Self>, ask: &Ask) -> Taken {
		let turn = {
			let mut st = lock(&self.st);
			let t = st.next;
			st.next += 1;
			st.queue.push_back((t, Instant::now(), ask.models.clone()));
			Turn(self, t)
		};
		loop {
			// Made before the check: `notify_waiters` wakes every future made before it, polled or not.
			let freed = self.freed.notified();
			if let Some(t) = self.take_turn(ask, Some(turn.1)) {
				return t;
			}
			tokio::select! {
				_ = freed => {}
				_ = tokio::time::sleep(RECHECK) => {}
			}
		}
	}
}

/// The devices `ask` gets now: none while a job before `turn` waits for one of its models.
fn pick(st: &State, ask: &Ask, turn: Option<u64>) -> Option<Vec<GpuDevice>> {
	let waits_before = st
		.queue
		.iter()
		.take_while(|(t, ..)| Some(*t) != turn)
		.any(|(_, at, models)| at.elapsed() < HOLD && models.iter().any(|m| ask.models.contains(m)));
	if waits_before {
		return None;
	}
	ask.models.iter().find_map(|m| {
		let jobs = |d: &GpuDevice| st.used.get(&d.id).copied().unwrap_or_default();
		let mut open: Vec<&GpuDevice> = st
			.devices
			.iter()
			.filter(|d| d.cap == *m)
			.filter(|d| match jobs(d) {
				(0, _) => true,
				(_, alone) => !alone && !ask.alone,
			})
			.collect();
		open.sort_by_key(|d| jobs(d).0);
		(open.len() >= ask.n).then(|| open.into_iter().take(ask.n).cloned().collect())
	})
}

#[cfg(test)]
mod tests {
	use super::*;

	fn gpus(list: &[(&str, &str)]) -> Arc<Gpus> {
		let g = Arc::new(Gpus::default());
		g.set(
			list.iter()
				.map(|(cap, id)| GpuDevice {
					cap: cap.to_string(),
					var: "CUDA_VISIBLE_DEVICES",
					id: id.to_string(),
				})
				.collect(),
		);
		g
	}

	fn ask(models: &[&str], n: usize, alone: bool) -> Ask {
		Ask {
			models: models.iter().map(ToString::to_string).collect(),
			n,
			alone,
		}
	}

	fn ids(t: &Option<Taken>) -> String {
		t.as_ref().and_then(Taken::env).map(|(_, v)| v).unwrap_or_default()
	}

	#[test]
	fn devices_go_out_whole_or_not_at_all() {
		let g = gpus(&[("a", "a0"), ("b", "b0"), ("a", "a1"), ("a", "a2")]);
		assert_eq!(gpus(&[]).free(), None);
		let two = g.take(&ask(&["a"], 2, true));
		assert_eq!((ids(&two), g.free()), ("a0,a1".into(), Some(2)));
		assert!(g.take(&ask(&["a"], 2, true)).is_none(), "one a is left");
		assert!(!g.fits(&ask(&["a"], 2, true)) && g.free() == Some(2), "and stays free");
		assert!(g.take(&ask(&["a", "b"], 2, true)).is_none(), "never two models");
		let b = g.take(&ask(&["b", "a"], 1, true));
		assert_eq!(ids(&b), "b0");
		drop(two);
		assert_eq!(ids(&g.take(&ask(&["a"], 3, true))), "a0,a1,a2");
	}

	#[test]
	fn sharing_jobs_spread_and_leave_a_job_that_asked_alone() {
		let g = gpus(&[("a", "a0"), ("a", "a1"), ("a", "a2")]);
		let alone = g.take(&ask(&["a"], 1, true));
		let share = ask(&["a"], 1, false);
		let held: Vec<_> = (0..4).map(|_| g.take(&share)).collect();
		assert_eq!(
			held.iter().map(ids).collect::<Vec<_>>(),
			["a1", "a2", "a1", "a2"],
			"never a0"
		);
		assert!(!g.fits(&ask(&["a"], 1, true)), "every device has a job");
		drop(held);
		assert_eq!((g.free(), ids(&alone)), (Some(2), "a0".into()));
	}

	#[tokio::test]
	async fn a_wide_job_is_not_overtaken_by_narrow_ones() {
		let g = gpus(&[("a", "a0"), ("a", "a1"), ("b", "b0")]);
		let one = g.take(&ask(&["a"], 1, true));
		let (g2, wide) = (g.clone(), ask(&["a"], 2, true));
		let waits = tokio::spawn(async move { g2.wait(&wide).await });
		while lock(&g.st).queue.is_empty() {
			tokio::task::yield_now().await;
		}
		assert!(!g.fits(&ask(&["a"], 1, true)), "a1 is free, and kept for the wide job");
		assert!(g.fits(&ask(&["b"], 1, true)), "another model is not");
		drop(one);
		let wide = waits.await.unwrap();
		assert_eq!(wide.env().unwrap().1, "a0,a1");
		assert!(lock(&g.st).queue.is_empty());
	}

	#[test]
	fn cuda_asks_for_an_nvidia_model() {
		let cap = |id: &str| Capability {
			id: id.into(),
			..Default::default()
		};
		let caps = ["gpu/amd/x", "gpu/cuda", "gpu/nvidia/y", "os/linux"].map(cap);
		let found = |n: &[&str]| -> Vec<String> {
			let n: Vec<Requirement> = n.iter().map(|n| Requirement::parse(n).unwrap()).collect();
			models(&caps, &needs(&n, None)).iter().map(|c| c.id.clone()).collect()
		};
		assert_eq!(found(&["gpu", "os/linux"]), ["gpu/amd/x", "gpu/nvidia/y"]);
		assert_eq!(found(&["gpu/cuda"]), ["gpu/nvidia/y"]);
		assert_eq!(found(&["gpu/amd"]), ["gpu/amd/x"]);
		assert!(found(&["gpu/cuda", "gpu/amd"]).is_empty());
	}
}
