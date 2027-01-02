//! Placement: which node runs a job, and through which runner.

use crate::admit::reserve;
use crate::gpu;
use sc_config::{CapabilityConfig, Config};
use sc_proto::api::{Candidate, NodeStatus, RunRequest};
use sc_proto::{CapState, Capability, FEATURE_JOB_CHECKPOINT, Load, NodeInfo, PathInfo, Requirement};

/// Most CPUs placement credits a node with, whatever it reports.
const MAX_CPUS: u32 = 256;
/// The range a node's advertised per-CPU `weight` is clamped to.
const WEIGHT: (f64, f64) = (0.1, 4.0);
/// Points a node a person is using loses, so an idle machine wins a tie.
const IN_USE: f64 = 2.0;

/// Whether a node with load `l` is short of memory (under a tenth available) and of disk (under 5 GB free): each
/// costs it placement points, and the pressure hint names them.
pub fn shortage(l: &Load) -> (bool, bool) {
	(
		l.mem_total_mb > 0 && l.mem_avail_mb.saturating_mul(10) < l.mem_total_mb,
		l.disk_free_mb < 5 * 1024,
	)
}

/// Rank nodes for a job (DESIGN.md, Placement). Includes excluded nodes with `eligible = false` and the reason in
/// `notes`, so `where` can explain itself. `self_name` is this node; it competes without transfer cost.
/// `cached(node)` says whether that node already holds this workspace. Nobody counts as in use: see
/// [`place_with`].
pub fn place(
	nodes: &[NodeStatus],
	self_name: &str,
	req: &RunRequest,
	transfer_mb: f64,
	cached: &dyn Fn(&str) -> bool,
) -> Vec<Candidate> {
	place_with(nodes, self_name, req, transfer_mb, cached, &|_| false)
}

/// [`place`], knowing which nodes a person is using now: `in_use(node)` from that node's presence, by
/// `Presence::active_within` (unknown presence is not in use). Such a node keeps its in-use reserve out of its free
/// CPUs and loses a few points, so it can only rank lower than it would otherwise.
pub fn place_with(
	nodes: &[NodeStatus],
	self_name: &str,
	req: &RunRequest,
	transfer_mb: f64,
	cached: &dyn Fn(&str) -> bool,
	in_use: &dyn Fn(&str) -> bool,
) -> Vec<Candidate> {
	let needs: Result<Vec<Requirement>, String> = req
		.needs
		.iter()
		.map(|s| Requirement::parse(s).map_err(|e| e.to_string()))
		.collect();
	let mut out: Vec<Candidate> = nodes
		.iter()
		.map(|n| {
			let seen = Seen {
				cached,
				in_use: in_use(&n.info.name),
			};
			let mut c = score(n, self_name, req, needs.as_deref(), transfer_mb, &seen);
			if !c.eligible
				&& let Ok(needs) = &needs
			{
				c.missing = installable(n, self_name, req, needs);
			}
			c
		})
		.collect();
	out.sort_by(|a, b| {
		b.eligible
			.cmp(&a.eligible)
			.then(b.score.total_cmp(&a.score))
			.then(a.node.cmp(&b.node))
	});
	out
}

/// The `tool/...` needs that another own node `n` lacks, when it would take `req` with them. None for a job in a
/// sandbox or a runner's environment: neither sees what is installed on the node.
fn installable(n: &NodeStatus, me: &str, req: &RunRequest, needs: &[Requirement]) -> Vec<String> {
	let name = &n.info.name;
	let named = req.on.as_ref() == Some(name);
	// A node that takes only jobs that name it is not offered for setting up either.
	let open = named || (req.on.is_none() && n.info.auto_place);
	if name == me || req.sandbox || n.group.is_some() || !open {
		return Vec::new();
	}
	let (lacks, rest): (Vec<_>, Vec<_>) = needs
		.iter()
		.cloned()
		.partition(|r| r.segments[0] == "tool" && !n.info.caps.iter().any(|c| r.matches(c)));
	let named = RunRequest {
		on: Some(name.clone()),
		..req.clone()
	};
	let seen = Seen {
		cached: &|_| false,
		in_use: false,
	};
	let c = score(n, me, &named, Ok(&rest), 0.0, &seen);
	if c.eligible && c.runner.is_none() {
		lacks.iter().map(ToString::to_string).collect()
	} else {
		Vec::new()
	}
}

/// Whether `needs` ask for root. Only a job of an own node that runs outside a sandbox gets it.
pub(crate) fn asks_root(needs: &[Requirement]) -> bool {
	needs.iter().any(|r| r.segments[0] == "root")
}

/// What this node knows of a candidate beyond its own word: whether it holds the workspace, and whether a person is
/// using it.
struct Seen<'a> {
	cached: &'a dyn Fn(&str) -> bool,
	in_use: bool,
}

fn score(
	n: &NodeStatus,
	me: &str,
	req: &RunRequest,
	needs: Result<&[Requirement], &String>,
	transfer_mb: f64,
	seen: &Seen<'_>,
) -> Candidate {
	let i = &n.info;
	let l = &i.load;
	let is_self = i.name == me;
	let cached = seen.cached;
	let mut c = Candidate {
		node: i.name.clone(),
		eligible: true,
		..Default::default()
	};
	let exclude = |c: &mut Candidate, why: String| {
		(c.eligible, c.later) = (false, false);
		c.notes.push(why);
	};
	// What passes with time; any other reason outweighs it.
	let not_now = |c: &mut Candidate, why: String| {
		c.later |= c.eligible;
		c.eligible = false;
		c.notes.push(why);
	};
	// A run that names this node still goes there: the node answers with the reason and its owner sees the try.
	if (req.dry_run || req.on.is_none()) && i.group_jobs_refused == Some(true) {
		exclude(&mut c, crate::GROUP_SANDBOX_REFUSAL.into());
	}
	let mut score = 0.0;
	// A job a runner or GPU there runs is admitted by that device's own slot, not by the node's measured room.
	// A sandboxed job gets no device bypass, and one that names its CPUs needs room for them.
	let gpu = || req.gpus.and_then(|_| gpu::models(&i.caps, &[]).first().copied());
	let device = (!req.sandbox && req.cpus.is_none())
		.then(|| {
			needs
				.ok()
				.and_then(|n| own_device(&i.caps, n).or_else(gpu))
				.map(|c| c.id.clone())
		})
		.flatten();
	match needs {
		Err(e) => exclude(&mut c, format!("bad requirement: {e}")),
		Ok(needs) => {
			for r in needs {
				let matching: Vec<&Capability> = i.caps.iter().filter(|cap| r.matches(cap)).collect();
				if matching.is_empty() {
					let down = i.caps.iter().find(|cap| r.matches_id(cap));
					let why = down.map(|cap| format!(" (down: {})", cap.description));
					exclude(&mut c, format!("lacks {r}{}", why.unwrap_or_default()));
				} else if matching.iter().all(|cap| cap.state == CapState::Startable) {
					score -= 20.0;
					c.notes.push(format!("{r} must be started first -20"));
				}
			}
			let runner = best_runner(&i.caps, needs);
			c.runner = runner.map(|cap| cap.id.clone());
			gpu_room(i, req, &gpu::needs(needs, runner), is_self, &mut c, &exclude, &not_now);
			if req.detach.as_ref().is_some_and(|d| d.checkpoint) {
				if let Some(r) = runner {
					exclude(&mut c, format!("{} has no folder for a checkpoint", r.id));
				} else if !is_self && !i.features.iter().any(|f| f == FEATURE_JOB_CHECKPOINT) {
					exclude(
						&mut c,
						"takes no jobs with a checkpoint (too old, or jobs.checkpoint_max_mb is 0)".into(),
					);
				}
			}
			if req.sandbox && asks_root(needs) {
				exclude(&mut c, crate::NO_ROOT.into());
			}
			// A sandboxed job needs a sandbox there, or a runner that is one.
			if req.sandbox {
				match runner {
					Some(r) if r.attrs.get("sandbox_ok").is_none_or(|v| v != "true") => {
						exclude(&mut c, format!("{} is not sandbox_ok (sandboxed job)", r.id))
					}
					None if !i
						.caps
						.iter()
						.any(|x| x.id.starts_with("sandbox/") && x.state == CapState::Ready) =>
					{
						let why: String = i
							.caps
							.iter()
							.filter(|x| x.id.starts_with("sandbox/") && x.state == CapState::Down)
							.map(|x| format!(": {}", x.description))
							.collect();
						exclude(&mut c, format!("offers no sandbox (sandboxed job){why}"))
					}
					_ => {}
				}
			}
		}
	}
	if !is_self && !n.online {
		exclude(&mut c, "offline".into());
	}
	match &req.on {
		Some(on) if *on != i.name => exclude(&mut c, format!("not {on} (--on)")),
		None if !i.auto_place => exclude(&mut c, "takes jobs only with --on".into()),
		_ => {}
	}
	if is_self && req.elsewhere {
		exclude(&mut c, sc_proto::api::ELSEWHERE_NOTE.into());
	}
	// The group as this node scopes the node (`NodeStatus.group`), never what the node says of itself.
	if let Some(g) = &req.group
		&& n.group.as_ref() != Some(g)
	{
		exclude(&mut c, format!("not in group {g} (--group)"));
	}
	// What a node says about itself counts only once this node chose to send it work.
	if !is_self && !n.send.iter().any(|g| g == "jobs") {
		exclude(&mut c, format!("{me} sends it no jobs (peer send)"));
	}
	if !is_self && !i.accepts_jobs_from.iter().any(|a| a == "*" || a == me) {
		exclude(&mut c, format!("does not accept jobs from {me}"));
	}
	let cpus = l.cpus.min(MAX_CPUS);
	let per_job = match i.slots.cpus_per_job {
		0 => cpus,
		n => n.min(cpus),
	};
	let s = &i.slots;
	if s.draining {
		not_now(&mut c, crate::DRAINING.into());
	}
	// An older node says no `cpus_max` and ignores the ask.
	let most = match (s.cpus_max, s.cpus_per_job) {
		(0, 0) => l.cpus,
		(0, n) | (n, _) => n,
	};
	if let Some(n) = req.cpus.filter(|n| *n > most) {
		exclude(&mut c, format!("asks {n} CPUs, one job gets at most {most} there"));
	}
	// A load that is not a number counts as fully busy; a negative one as idle.
	let load1 = if l.load1.is_finite() {
		f64::from(l.load1).max(0.0)
	} else {
		f64::from(cpus)
	};
	let width = req.cpus.map_or(per_job, |n| n.min(cpus - reserve(cpus, false)).max(1));
	// A load-mode node's room leaves out what it keeps for a person; take that off where this node sees one.
	let room = if seen.in_use {
		let more_kept = reserve(cpus, true) - reserve(cpus, false);
		s.room.saturating_sub(more_kept.div_ceil(per_job.max(1)))
	} else {
		s.room
	};
	// `room` counts jobs of `cpus_per_job` CPUs: for one that names its own, the load says whether it may fit.
	let fits = match req.cpus {
		Some(_) if width > per_job || room == 0 => {
			f64::from(width) <= f64::from(cpus - reserve(cpus, seen.in_use)) - load1
				&& u64::from(width) < (u64::from(room) + 1) * u64::from(per_job.max(1))
		}
		_ => room > 0,
	};
	if s.max == 0 {
		exclude(&mut c, "runs no jobs".into());
	} else if s.busy >= s.max || (s.auto && !fits && device.is_none()) {
		let why = if s.auto { "full now" } else { "no free slot" };
		if req.queue_s.is_some() {
			c.notes.push(format!("{why}: would queue"));
		} else {
			not_now(&mut c, why.into());
		}
	} else if let Some(d) = device.as_ref().filter(|_| s.auto) {
		c.notes.push(format!("{d} takes it by its own slot"));
	} else if s.auto && req.cpus.is_some() {
		c.notes.push(format!("room for its {width} CPUs"));
	} else if s.auto {
		let more = room.min(s.max - s.busy);
		c.notes
			.push(format!("room for {more} more job{}", if more == 1 { "" } else { "s" }));
	}
	if let Some(m) = req.mem_mb
		&& l.mem_avail_mb < m
	{
		let why = format!("needs {m} MB memory, {} MB available", l.mem_avail_mb);
		// By measured room, a job that queues waits for memory too, unless the node never has as much.
		if s.auto && req.queue_s.is_some() && m <= l.mem_total_mb {
			c.notes.push(format!("{why}: would queue"));
		} else if m <= l.mem_total_mb {
			not_now(&mut c, why);
		} else {
			exclude(&mut c, why);
		}
	}
	if let Some(d) = req.disk_mb
		&& l.disk_free_mb < d
	{
		not_now(&mut c, format!("needs {d} MB disk, {} MB free", l.disk_free_mb));
	}

	let mut free = f64::from(width).min(f64::from(cpus) - load1).max(0.0);
	let kept = reserve(cpus, true);
	if seen.in_use {
		free = free.min(f64::from(cpus) - load1 - f64::from(kept)).max(0.0);
	}
	let weight = if l.weight > 0.0 {
		f64::from(l.weight).clamp(WEIGHT.0, WEIGHT.1)
	} else {
		1.0
	};
	score += free * weight;
	// A weight read from f32 (0.9) would print as 0.8999999761581421.
	let shown = (weight * 100.0).round() / 100.0;
	c.notes.push(format!("{free:.1} free cpus x {shown}"));
	if seen.in_use {
		score -= IN_USE;
		c.notes
			.push(format!("in use: {kept} of {cpus} CPUs kept free -{IN_USE}"));
	}
	if cached(&i.name) {
		score += 4.0;
		c.notes.push("workspace cached +4".into());
	}
	if l.on_battery {
		score -= 8.0;
		c.notes.push("on battery -8".into());
	}
	if !is_self && transfer_mb > 0.0 {
		// A cached workspace sends only what changed (assumed a tenth); results back are assumed a tenth too.
		let up = if cached(&i.name) {
			transfer_mb / 10.0
		} else {
			transfer_mb
		};
		let back = if req.return_changed || !req.outputs.is_empty() {
			transfer_mb / 10.0
		} else {
			0.0
		};
		let (path, rate) = path_rate(n.path.as_ref());
		let cost = (up + back) / rate / 2.0;
		score -= cost;
		// A cost that would print as -0.0 says nothing.
		if cost >= 0.05 {
			c.notes.push(format!("{path} {rate:.0} MB/s: -{cost:.1}"));
		}
		if n.path.as_ref().is_some_and(|p| p.metered) && up + back > 50.0 {
			score -= 20.0;
			c.notes.push(format!("metered, {:.0} MB to move -20", up + back));
		}
	}
	let (low_mem, low_disk) = shortage(l);
	if low_mem || low_disk {
		score -= 10.0;
		c.notes.push(
			if low_mem {
				"low on memory -10"
			} else {
				"low on disk -10"
			}
			.into(),
		);
	}
	c.score = score;
	c
}

/// Whether node `i` has the GPUs `req` asks for, by the count of each model and the devices no job holds there. `needs`
/// are its `gpu/...` ones.
fn gpu_room(
	i: &NodeInfo,
	req: &RunRequest,
	needs: &[&Requirement],
	is_self: bool,
	c: &mut Candidate,
	exclude: &dyn Fn(&mut Candidate, String),
	not_now: &dyn Fn(&mut Candidate, String),
) {
	if req.gpus.is_none() && needs.is_empty() {
		return;
	}
	let models = gpu::models(&i.caps, needs);
	let n = req.gpus.unwrap_or(1);
	let count = |c: &&Capability| c.attrs.get("count").and_then(|n| n.parse().ok()).unwrap_or(1);
	let most: u32 = models.iter().map(count).max().unwrap_or(0);
	if req.gpus.is_some() && n > most {
		return exclude(c, format!("asks {n} GPUs of one model, there are {most}"));
	}
	let Some(free) = i.slots.gpus_free else {
		// An older node, or GPUs it cannot tell apart: one is a lock there, more would be shared.
		if n > 1 {
			exclude(c, "hands out no set of GPUs".into());
		}
		return;
	};
	// In slots mode jobs without a count run side by side. Only these two kinds are counted in `gpus_free`.
	let counted = |c: &&Capability| c.id.starts_with("gpu/nvidia/") || c.id.starts_with("gpu/amd/");
	if (i.slots.auto || req.gpus.is_some()) && free < n && models.iter().any(counted) {
		let why = format!("{free} GPUs free, asks {n}");
		// This node's own job waits for its devices.
		if is_self || req.queue_s.is_some() {
			c.notes.push(format!("{why}: would queue"));
		} else {
			not_now(c, why);
		}
	}
}

/// How the path to a node reads in notes, and its throughput in MB/s: measured when known, else a guess from the
/// kind of path and the interface it leaves by.
fn path_rate(p: Option<&PathInfo>) -> (String, f64) {
	let Some(p) = p else { return ("unknown".into(), 10.0) };
	let name = if p.kind.is_empty() {
		"unknown".into()
	} else if p.via.is_empty() {
		p.kind.clone()
	} else {
		format!("{}/{}", p.kind, p.via)
	};
	let guess = match (p.kind.as_str(), p.via.as_str()) {
		("local", _) => 1000.0,
		("lan", "ethernet") => 100.0,
		("lan", _) => 20.0,
		("remote", _) => 5.0,
		("relayed", _) => 1.0,
		_ => 10.0,
	};
	(
		name,
		p.rate_kib_s.filter(|r| *r > 0).map_or(guess, |r| r as f64 / 1024.0),
	)
}

/// The runner capability a job with `needs` goes through: among usable runner capabilities matching a need, the
/// most specific need first, then the most specific capability id, then the first listed.
pub fn best_runner<'a>(caps: &'a [Capability], needs: &[Requirement]) -> Option<&'a Capability> {
	let mut best: Option<(&Capability, (usize, usize))> = None;
	for cap in caps.iter().filter(|c| c.runner) {
		for r in needs.iter().filter(|r| r.matches(cap)) {
			let key = (r.specificity(), cap.id.split('/').count());
			if best.is_none_or(|(_, k)| key > k) {
				best = Some((cap, key));
			}
		}
	}
	best.map(|(c, _)| c)
}

/// The device a job with `needs` runs on there, admitted in load mode by its own slot (one job at a time) instead of
/// the measured room: the runner it goes through, else a GPU it needs.
pub(crate) fn own_device<'a>(caps: &'a [Capability], needs: &[Requirement]) -> Option<&'a Capability> {
	best_runner(caps, needs).or_else(|| {
		caps.iter()
			.find(|c| c.id.starts_with("gpu/") && needs.iter().any(|r| r.matches(c)))
	})
}

/// A declared capability as placement sees it (state left `Ready`: the executor probes it itself), with
/// `sandbox_ok=true` among its attributes when set, as sc-caps advertises it.
pub(crate) fn declared(c: &CapabilityConfig) -> Capability {
	let mut attrs = c.attrs.clone();
	if c.sandbox_ok && !cfg!(windows) {
		attrs.insert("sandbox_ok".into(), "true".into());
	}
	Capability {
		id: c.id.clone(),
		version: c.version.clone(),
		attrs,
		description: c.description.clone(),
		runner: c.runner.is_some(),
		exclusive: c.exclusive,
		state: CapState::Ready,
	}
}

/// The declared runner capability this node uses for `needs`.
pub(crate) fn runner_for<'a>(cfg: &'a Config, needs: &[Requirement]) -> Option<&'a CapabilityConfig> {
	let caps: Vec<Capability> = cfg.capabilities.iter().map(declared).collect();
	let id = best_runner(&caps, needs)?.id.clone();
	cfg.capabilities.iter().find(|c| c.id == id)
}

#[cfg(test)]
mod tests {
	use super::*;
	use sc_proto::{Load, NodeInfo, Slots};

	fn cap(id: &str, runner: bool, state: CapState) -> Capability {
		Capability {
			id: id.into(),
			runner,
			state,
			..Default::default()
		}
	}

	fn node(name: &str, cpus: u32, caps: Vec<Capability>) -> NodeStatus {
		NodeStatus {
			info: NodeInfo {
				name: name.into(),
				caps,
				load: Load {
					cpus,
					load1: 0.0,
					mem_total_mb: 16_000,
					mem_avail_mb: 8_000,
					disk_free_mb: 100_000,
					weight: 1.0,
					..Default::default()
				},
				slots: Slots {
					max: 2,
					busy: 0,
					cpus_per_job: cpus,
					..Default::default()
				},
				accepts_jobs_from: vec!["*".into()],
				auto_place: true,
				..Default::default()
			},
			online: true,
			send: vec!["jobs".into()],
			..Default::default()
		}
	}

	fn req(needs: &[&str]) -> RunRequest {
		RunRequest {
			needs: needs.iter().map(|s| s.to_string()).collect(),
			..Default::default()
		}
	}

	fn get<'a>(c: &'a [Candidate], n: &str) -> &'a Candidate {
		c.iter().find(|c| c.node == n).unwrap()
	}

	#[test]
	fn a_checkpoint_needs_a_node_that_knows_it_and_no_runner() {
		let vm = || cap("vm/windows", true, CapState::Ready);
		let mut nodes = vec![
			node("me", 4, vec![vm()]),
			node("old", 4, vec![]),
			node("new", 4, vec![vm()]),
		];
		nodes[2].info.features = vec![FEATURE_JOB_CHECKPOINT.into()];
		let mut r = req(&[]);
		r.detach = Some(Box::new(sc_proto::api::Detach {
			checkpoint: true,
			..Default::default()
		}));
		let c = place(&nodes, "me", &r, 0.0, &|_| false);
		assert!(get(&c, "me").eligible && get(&c, "new").eligible);
		let old = get(&c, "old");
		assert!(!old.eligible && !old.later, "{old:?}");
		assert!(
			old.notes.iter().any(|n| n.contains("no jobs with a checkpoint")),
			"{old:?}"
		);
		r.needs = vec!["vm/windows".into()];
		let c = place(&nodes, "me", &r, 0.0, &|_| false);
		assert!(c.iter().all(|c| !c.eligible), "{c:?}");
	}

	#[test]
	fn needs_and_scores() {
		let nodes = vec![
			node("me", 4, vec![cap("os/linux", false, CapState::Ready)]),
			node(
				"big",
				16,
				vec![
					cap("os/linux", false, CapState::Ready),
					cap("tool/cargo", false, CapState::Ready),
				],
			),
			node("win", 8, vec![cap("vm/windows-11", true, CapState::Startable)]),
		];
		let c = place(&nodes, "me", &req(&["os/linux"]), 0.0, &|_| false);
		assert_eq!(c[0].node, "big");
		assert_eq!(c[0].score, 16.0);
		assert_eq!(c[1].node, "me");
		assert!(!get(&c, "win").eligible && get(&c, "win").notes.iter().any(|n| n.contains("lacks os/linux")));

		let c = place(&nodes, "me", &req(&["vm"]), 0.0, &|_| false);
		let w = get(&c, "win");
		assert!(w.eligible);
		assert_eq!(w.score, 8.0 - 20.0, "startable costs 20");
		assert_eq!(w.runner.as_deref(), Some("vm/windows-11"));

		assert!(
			place(&nodes, "me", &req(&["bad:oops"]), 0.0, &|_| false)
				.iter()
				.all(|c| !c.eligible)
		);
	}

	#[test]
	fn transfer_cache_battery_and_shortage() {
		let mut a = node("a", 8, vec![]);
		let b = node("b", 8, vec![]);
		let me = node("me", 8, vec![]);
		a.info.load.on_battery = true;
		let c = place(&[a.clone(), b.clone(), me.clone()], "me", &req(&[]), 300.0, &|n| {
			n == "b"
		});
		assert_eq!(get(&c, "me").score, 8.0, "no transfer for the origin");
		assert_eq!(
			get(&c, "b").score,
			8.0 + 4.0 - 30.0 / 10.0 / 2.0,
			"unknown path: 10 MB/s, a tenth if cached"
		);
		assert_eq!(get(&c, "a").score, 8.0 - 8.0 - 300.0 / 10.0 / 2.0);
		assert_eq!(c[0].node, "b");

		let mut low = node("low", 8, vec![]);
		low.info.load.mem_avail_mb = 1_000;
		low.info.load.disk_free_mb = 1_000;
		let c = place(&[low], "me", &req(&[]), 0.0, &|_| false);
		assert_eq!(c[0].score, 8.0 - 10.0, "one penalty for any shortage");

		let mut busy = node("busy", 8, vec![]);
		busy.info.load.load1 = 6.5;
		busy.info.slots.cpus_per_job = 4;
		assert_eq!(place(&[busy], "me", &req(&[]), 0.0, &|_| false)[0].score, 1.5);
	}

	#[test]
	fn exclusions() {
		let mut off = node("off", 8, vec![]);
		off.online = false;
		let mut picky = node("picky", 8, vec![]);
		picky.info.accepts_jobs_from = vec!["other".into()];
		let mut manual = node("manual", 8, vec![]);
		manual.info.auto_place = false;
		let mut full = node("full", 8, vec![]);
		full.info.slots.busy = 2;
		let mut none = node("none", 8, vec![]);
		none.info.slots.max = 0;
		let mut small = node("small", 8, vec![]);
		small.info.load.mem_avail_mb = 100;
		small.info.load.disk_free_mb = 6_000;
		let mut me = node("me", 1, vec![]);
		me.info.load.disk_free_mb = 2_000;
		let all = vec![off, picky, manual, full, none, small, me];
		let r = RunRequest {
			mem_mb: Some(500),
			disk_mb: Some(10_000),
			..Default::default()
		};
		let c = place(&all, "me", &r, 0.0, &|_| false);
		let why = |n: &str| get(&c, n).notes.join("; ");
		assert!(why("off").contains("offline"));
		assert!(why("picky").contains("does not accept jobs from me"));
		assert!(why("manual").contains("only with --on"));
		assert!(why("full").contains("no free slot"));
		assert!(why("none").contains("runs no jobs"));
		assert!(why("small").contains("needs 500 MB memory") && why("small").contains("needs 10000 MB disk"));
		assert!(c.iter().filter(|c| c.node != "me").all(|c| !c.eligible));
		assert!(!get(&c, "me").eligible, "the origin is filtered by resources too");

		let r = RunRequest {
			on: Some("manual".into()),
			..Default::default()
		};
		let c = place(&all, "me", &r, 0.0, &|_| false);
		assert_eq!(
			c.iter()
				.filter(|c| c.eligible)
				.map(|c| c.node.as_str())
				.collect::<Vec<_>>(),
			["manual"]
		);
		assert!(get(&c, "me").notes.iter().any(|n| n == "not manual (--on)"));

		let r = RunRequest {
			queue_s: Some(60),
			..Default::default()
		};
		assert!(
			get(&place(&all, "me", &r, 0.0, &|_| false), "full").eligible,
			"queueing keeps a full node"
		);
	}

	/// A node that lacks only tools is named with them. One that would not take the job anyway, another person's, one
	/// that takes only jobs that name it, and a job that would not see the tool are not.
	#[test]
	fn a_node_that_lacks_only_a_tool_says_which() {
		let cap = |id: &str| Capability {
			id: id.into(),
			..Default::default()
		};
		let bare = node("bare", 8, vec![cap("os/linux")]);
		let mut asked = bare.clone();
		(asked.info.name, asked.info.auto_place) = ("asked".into(), false);
		let mut off = bare.clone();
		(off.info.name, off.online) = ("off".into(), false);
		let mut team = bare.clone();
		(team.info.name, team.group) = ("team".into(), Some("team".into()));
		let nodes = [
			node("me", 8, vec![cap("os/linux")]),
			asked,
			bare,
			off,
			team,
			node("full", 8, vec![cap("os/linux"), cap("tool/cargo")]),
		];
		let missing_on = |needs: &[&str], sandbox, on: Option<&str>| {
			let r = RunRequest {
				needs: needs.iter().map(|s| s.to_string()).collect(),
				sandbox,
				on: on.map(Into::into),
				..Default::default()
			};
			let mut v: Vec<_> = place(&nodes, "me", &r, 0.0, &|_| false)
				.into_iter()
				.filter(|c| !c.missing.is_empty())
				.map(|c| (c.node, c.missing.join(" ")))
				.collect();
			v.sort();
			v
		};
		let missing = |needs: &[&str], sandbox| missing_on(needs, sandbox, None);
		let s = |a: &str, b: &str| (a.to_string(), b.to_string());
		assert_eq!(missing(&["os/linux", "tool/cargo"], false), [s("bare", "tool/cargo")]);
		assert_eq!(
			missing_on(&["tool/cargo"], false, Some("asked")),
			[s("asked", "tool/cargo")]
		);
		assert_eq!(
			missing(&["tool/cargo:version>=2", "tool/zig"], false),
			[
				s("bare", "tool/cargo:version>=2 tool/zig"),
				s("full", "tool/cargo:version>=2 tool/zig")
			]
		);
		assert!(missing(&["os/windows", "tool/cargo"], false).is_empty());
		assert!(missing(&["tool/cargo"], true).is_empty(), "a sandbox does not see it");
	}

	/// Root is one more capability; a node that could offer it says what is missing, and a sandboxed job gets none.
	#[test]
	fn root_goes_to_a_node_that_offers_it_and_never_to_a_sandboxed_job() {
		let cap = |id: &str, state| Capability {
			id: id.into(),
			state,
			description: "add a rule".into(),
			..Default::default()
		};
		let nodes = [
			node(
				"yes",
				8,
				vec![cap("root/sudo", CapState::Ready), cap("sandbox/bwrap", CapState::Ready)],
			),
			node("no", 8, vec![cap("root/sudo", CapState::Down)]),
		];
		let mut r = RunRequest {
			needs: vec!["root/sudo".into()],
			..Default::default()
		};
		let c = place(&nodes, "me", &r, 0.0, &|_| false);
		assert!(get(&c, "yes").eligible && !get(&c, "no").eligible);
		assert!(
			get(&c, "no")
				.notes
				.iter()
				.any(|n| n == "lacks root/sudo (down: add a rule)")
		);
		r.sandbox = true;
		let c = place(&nodes, "me", &r, 0.0, &|_| false);
		assert!(get(&c, "yes").notes.iter().any(|n| n == crate::NO_ROOT), "{c:?}");
	}

	#[test]
	fn a_node_left_out_says_whether_that_passes() {
		let asks = |needs: &[&str], mem_mb| RunRequest {
			mem_mb: Some(mem_mb),
			..req(needs)
		};
		let free = node("n", 8, vec![]);
		let mut full = free.clone();
		full.info.slots.busy = 2;
		let mut drains = full.clone();
		drains.info.slots.draining = true;
		for (n, r, eligible, later) in [
			(&free, asks(&[], 1), true, false),
			(&full, asks(&[], 1), false, true),
			(&drains, asks(&[], 1), false, true),
			(&free, asks(&[], 8_001), false, true),
			(&free, asks(&[], 16_001), false, false),
			(&full, asks(&["tool/x"], 1), false, false),
		] {
			let c = &place(std::slice::from_ref(n), "me", &r, 0.0, &|_| false)[0];
			assert_eq!((c.eligible, c.later), (eligible, later), "{:?}", c.notes);
		}
	}

	#[test]
	fn a_queued_job_waits_for_memory_only_where_there_can_be_enough() {
		let mut n = node("n", 8, vec![]);
		(n.info.load.mem_total_mb, n.info.load.mem_avail_mb) = (16_000, 1_000);
		(n.info.slots.auto, n.info.slots.room) = (true, u32::MAX);
		let fits = |n: &NodeStatus, mem_mb, queue_s| {
			let r = RunRequest {
				mem_mb: Some(mem_mb),
				queue_s,
				..Default::default()
			};
			place(std::slice::from_ref(n), "me", &r, 0.0, &|_| false)[0].eligible
		};
		assert!(fits(&n, 8_000, Some(60)));
		assert!(!fits(&n, 8_000, None), "it does not wait");
		assert!(!fits(&n, 20_000, Some(60)), "never");
		n.info.slots.auto = false;
		assert!(!fits(&n, 8_000, Some(60)), "a node with slots refuses it");
	}

	#[test]
	fn a_job_asked_to_run_elsewhere_never_lands_on_this_node() {
		let nodes = vec![node("me", 64, vec![]), node("other", 2, vec![])];
		for on in [None, Some("me".to_string())] {
			let r = RunRequest {
				on: on.clone(),
				elsewhere: true,
				..Default::default()
			};
			let c = place(&nodes, "me", &r, 0.0, &|_| false);
			let me = get(&c, "me");
			assert!(
				!me.eligible && me.notes.iter().any(|n| n == sc_proto::api::ELSEWHERE_NOTE),
				"{on:?}: {me:?}"
			);
			assert_eq!(get(&c, "other").eligible, on.is_none());
		}
	}

	#[test]
	fn only_granted_nodes_and_clamped_claims() {
		// It advertises everything and asks for every job: without the grant it gets none, not even with --on.
		let mut liar = node("liar", u32::MAX, vec![]);
		liar.send.clear();
		liar.info.load.weight = f32::INFINITY;
		liar.info.slots.cpus_per_job = 0;
		let honest = node("honest", 4, vec![]);
		let c = place(&[liar.clone(), honest.clone()], "me", &req(&[]), 0.0, &|_| false);
		assert_eq!(c[0].node, "honest");
		assert!(
			get(&c, "liar")
				.notes
				.iter()
				.any(|n| n == "me sends it no jobs (peer send)")
		);
		let on = RunRequest {
			on: Some("liar".into()),
			..Default::default()
		};
		assert!(
			place(&[liar.clone()], "me", &on, 0.0, &|_| false)
				.iter()
				.all(|c| !c.eligible)
		);

		// Granted, its numbers still count only within bounds.
		liar.send = vec!["jobs".into()];
		let c = place(&[liar.clone()], "me", &req(&[]), 0.0, &|_| false);
		assert_eq!(c[0].score, f64::from(MAX_CPUS) * WEIGHT.1);
		liar.info.load.load1 = f32::NAN;
		assert_eq!(place(&[liar.clone()], "me", &req(&[]), 0.0, &|_| false)[0].score, 0.0);
		liar.info.load.load1 = -100.0;
		liar.info.load.weight = f32::NAN;
		liar.info.slots.cpus_per_job = 8;
		assert_eq!(place(&[liar], "me", &req(&[]), 0.0, &|_| false)[0].score, 8.0);
	}

	#[test]
	fn a_person_at_a_node_only_lowers_it() {
		// The desktop someone types on, and an idle laptop a 100 MB upload away (unknown path: 10 MB/s, -5).
		let mut desk = node("desk", 32, vec![]);
		(desk.info.slots.cpus_per_job, desk.info.load.load1) = (16, 26.0);
		let mut lap = node("lap", 16, vec![]);
		lap.info.slots.cpus_per_job = 8;
		let at_desk = |n: &str| n == "desk";
		let c = place_with(
			&[desk.clone(), lap.clone()],
			"desk",
			&req(&[]),
			100.0,
			&|_| false,
			&at_desk,
		);
		assert_eq!(c[0].node, "lap", "busy and in use: it sheds work first: {c:?}");
		assert!(
			get(&c, "desk")
				.notes
				.iter()
				.any(|n| n == "in use: 8 of 32 CPUs kept free -2"),
			"{c:?}"
		);
		desk.info.load.load1 = 4.0;
		let c = place_with(&[desk, lap], "desk", &req(&[]), 100.0, &|_| false, &at_desk);
		assert_eq!(
			c[0].node, "desk",
			"in use with spare cores: its own job stays, no sync beats any"
		);

		let twins = [node("a", 8, vec![]), node("b", 8, vec![])];
		let c = place_with(&twins, "me", &req(&[]), 0.0, &|_| false, &|n| n == "a");
		assert_eq!(c[0].node, "b", "an idle node wins the tie");
		let seen = |c: Vec<Candidate>| c.into_iter().map(|c| (c.node, c.score, c.notes)).collect::<Vec<_>>();
		assert_eq!(
			seen(place_with(&twins, "me", &req(&[]), 0.0, &|_| false, &|_| false)),
			seen(place(&twins, "me", &req(&[]), 0.0, &|_| false)),
			"unknown presence is neutral"
		);
		let on = RunRequest {
			on: Some("a".into()),
			..req(&[])
		};
		let c = place_with(&twins, "me", &on, 0.0, &|_| false, &|n| n == "a");
		assert_eq!(
			c.iter()
				.filter(|c| c.eligible)
				.map(|c| c.node.as_str())
				.collect::<Vec<_>>(),
			["a"]
		);
	}

	#[test]
	fn asked_cpus_gpus_and_draining_leave_nodes_out_with_a_reason() {
		let gpu = |id: &str, count: u32| {
			let mut c = cap(id, false, CapState::Ready);
			c.attrs.insert("count".into(), count.to_string());
			c
		};
		let mut big = node("big", 128, vec![gpu("gpu/nvidia/a", 6), gpu("gpu/nvidia/b", 2)]);
		(big.info.slots.cpus_per_job, big.info.slots.cpus_max) = (16, 64);
		big.info.slots.gpus_free = Some(3);
		// An older node names neither.
		let mut old = node("old", 128, vec![gpu("gpu/nvidia/a", 8)]);
		old.info.slots.cpus_per_job = 8;
		let ask = |cpus, gpus| RunRequest {
			cpus,
			gpus,
			..Default::default()
		};
		let mut full = big.clone();
		(full.info.slots.gpus_free, full.info.slots.auto) = (Some(0), true);
		(full.info.slots.max, full.info.slots.room) = (8, 8);
		let here = |me: &str| {
			let r = RunRequest {
				needs: vec!["gpu/nvidia/a".into()],
				..Default::default()
			};
			place(std::slice::from_ref(&full), me, &r, 0.0, &|_| false).remove(0)
		};
		assert!(
			here("big").eligible,
			"its own job waits for a device: {:?}",
			here("big").notes
		);
		assert!(!here("me").eligible, "another node's goes elsewhere");
		let nodes = [big, old];
		let see = |r: &RunRequest| place(&nodes, "me", r, 0.0, &|_| false);
		let why = |c: &[Candidate], n: &str| get(c, n).notes.join("; ");

		let c = see(&ask(Some(64), None));
		assert!(get(&c, "big").eligible && get(&c, "big").score > 50.0, "{c:?}");
		assert!(!get(&c, "old").eligible);
		assert!(
			why(&c, "old").contains("asks 64 CPUs, one job gets at most 8 there"),
			"{c:?}"
		);

		let c = see(&ask(None, Some(7)));
		assert!(
			why(&c, "big").contains("asks 7 GPUs of one model, there are 6"),
			"{c:?}"
		);
		assert!(why(&c, "old").contains("hands out no set of GPUs"), "{c:?}");
		let c = see(&ask(None, Some(4)));
		assert!(
			!get(&c, "big").eligible && why(&c, "big").contains("3 GPUs free, asks 4"),
			"{c:?}"
		);
		let c = see(&RunRequest {
			queue_s: Some(9),
			..ask(None, Some(4))
		});
		assert!(
			get(&c, "big").eligible && why(&c, "big").contains("would queue"),
			"{c:?}"
		);
		let c = see(&ask(None, Some(1)));
		assert!(get(&c, "big").eligible && get(&c, "old").eligible, "{c:?}");

		let mut off = nodes[0].clone();
		off.info.slots.draining = true;
		let c = place(&[off], "me", &ask(None, None), 0.0, &|_| false);
		assert!(!c[0].eligible && why(&c, "big").contains("draining"), "{c:?}");
	}

	#[test]
	fn a_load_mode_node_has_room_for_narrow_jobs_and_for_wide_ones_it_could_hold() {
		let mut n = node("n", 32, vec![]);
		n.info.slots = Slots {
			max: 32,
			busy: 1,
			cpus_per_job: 8,
			auto: true,
			room: 2,
			cpus_max: 32,
			..Default::default()
		};
		n.info.load.load1 = 8.0;
		let fits = |n: &NodeStatus, cpus| {
			let r = RunRequest {
				cpus: Some(cpus),
				..Default::default()
			};
			place(std::slice::from_ref(n), "me", &r, 0.0, &|_| false)[0].eligible
		};
		assert!(fits(&n, 4) && fits(&n, 16));
		assert!(!fits(&n, 30), "8 of 32 are busy");
		n.info.slots.room = 0;
		assert!(
			fits(&n, 4),
			"less than one usual job is left, maybe enough for a narrow one"
		);
		assert!(!fits(&n, 8));
	}

	#[test]
	fn a_load_mode_node_tells_its_room_and_its_claims_never_raise_its_score() {
		let mut auto = node("auto", 16, vec![]);
		auto.info.slots = Slots {
			max: 16,
			busy: 3,
			cpus_per_job: 1,
			auto: true,
			room: 9,
			..Default::default()
		};
		let notes = |n: &NodeStatus, r: &RunRequest, in_use: bool| {
			let c = place_with(std::slice::from_ref(n), "me", r, 0.0, &|_| false, &|_| in_use);
			(c[0].eligible, c[0].notes.clone())
		};
		let has = |(_, notes): &(bool, Vec<String>), want: &str| notes.iter().any(|n| n == want);
		assert!(has(&notes(&auto, &req(&[]), false), "room for 9 more jobs"));
		assert!(
			has(&notes(&auto, &req(&[]), true), "room for 7 more jobs"),
			"in use: 2 more CPUs kept"
		);
		auto.info.slots.room = u32::MAX;
		assert!(
			has(&notes(&auto, &req(&[]), false), "room for 13 more jobs"),
			"never past its ceiling"
		);
		auto.info.slots.room = 0;
		let full = notes(&auto, &req(&[]), false);
		assert!(!full.0 && has(&full, "full now"), "{full:?}");
		let queued = RunRequest {
			queue_s: Some(60),
			..req(&[])
		};
		let wait = notes(&auto, &queued, false);
		assert!(wait.0 && has(&wait, "full now: would queue"), "{wait:?}");

		// Today's formula is the most any claim or presence gives: an old node's advert (no `auto`, no `room`).
		for cpus in [0, 1, 4, 32, u32::MAX] {
			for load1 in [0.0, 3.0, 40.0, f32::NAN, -5.0] {
				let mut old = node("n", cpus, vec![]);
				old.info.load.load1 = load1;
				let today = place(std::slice::from_ref(&old), "me", &queued, 0.0, &|_| false)[0].score;
				for (is_auto, room, in_use) in [(true, u32::MAX, false), (true, 0, true), (false, u32::MAX, true)] {
					let mut n = old.clone();
					(n.info.slots.auto, n.info.slots.room) = (is_auto, room);
					let c = place_with(&[n], "me", &queued, 0.0, &|_| false, &|_| in_use);
					assert!(c[0].score <= today, "{cpus} {load1} {is_auto} {room} {in_use}: {c:?}");
				}
			}
		}
	}

	#[test]
	fn a_full_load_mode_node_still_takes_what_only_its_devices_run() {
		let mut n = node(
			"gpu-box",
			16,
			vec![
				cap("gpu/nvidia/rtx-4090", false, CapState::Ready),
				cap("vm/windows/11", true, CapState::Ready),
			],
		);
		n.info.slots = Slots {
			max: 16,
			busy: 3,
			cpus_per_job: 1,
			auto: true,
			room: 0,
			..Default::default()
		};
		let one = |n: &NodeStatus, r: &RunRequest| place(std::slice::from_ref(n), "me", r, 0.0, &|_| false).remove(0);
		assert!(!one(&n, &req(&[])).eligible, "a plain job: full now");
		for (need, by) in [("gpu/nvidia", "gpu/nvidia/rtx-4090"), ("vm/windows", "vm/windows/11")] {
			let c = one(&n, &req(&[need]));
			assert!(c.eligible, "{need}: {c:?}");
			assert!(c.notes.contains(&format!("{by} takes it by its own slot")), "{c:?}");
		}
		n.info.slots.busy = 16;
		assert!(!one(&n, &req(&["gpu/nvidia"])).eligible, "the job ceiling still binds");
	}

	#[test]
	fn a_sandboxed_job_gets_no_device_bypass_in_placement() {
		let mut n = node(
			"gpu-box",
			16,
			vec![
				cap("gpu/nvidia/rtx-4090", false, CapState::Ready),
				cap("sandbox/bwrap", false, CapState::Ready),
			],
		);
		n.info.slots = Slots {
			max: 16,
			busy: 3,
			cpus_per_job: 1,
			auto: true,
			room: 0,
			..Default::default()
		};
		let r = RunRequest {
			sandbox: true,
			..req(&["gpu/nvidia"])
		};
		let c = place(&[n], "me", &r, 0.0, &|_| false).remove(0);
		assert!(!c.eligible, "sandboxed job must not bypass full node via GPU: {c:?}");
		assert!(c.notes.iter().any(|x| x == "full now"), "{c:?}");
	}

	#[test]
	fn a_group_filter_keeps_only_members_and_never_widens() {
		let mut member = node("member", 4, vec![]);
		member.group = Some("team".into());
		let mut ungranted = node("ungranted", 8, vec![]);
		(ungranted.group, ungranted.send) = (Some("team".into()), vec![]);
		let mut other = node("other", 16, vec![]);
		other.group = Some("rivals".into());
		let nodes = [
			node("me", 2, vec![]),
			member,
			ungranted,
			other,
			node("outside", 16, vec![]),
		];
		let team = RunRequest {
			group: Some("team".into()),
			..Default::default()
		};
		let c = place(&nodes, "me", &team, 0.0, &|_| false);
		let eligible: Vec<&str> = c.iter().filter(|c| c.eligible).map(|c| c.node.as_str()).collect();
		assert_eq!(eligible, ["member"]);
		for n in ["me", "other", "outside"] {
			assert!(
				get(&c, n).notes.contains(&"not in group team (--group)".to_string()),
				"{n}"
			);
		}
		assert!(
			get(&c, "ungranted").notes.iter().any(|n| n.contains("peer send")),
			"send still decides"
		);
		let outside = RunRequest {
			on: Some("other".into()),
			..team
		};
		assert!(
			place(&nodes, "me", &outside, 0.0, &|_| false)
				.iter()
				.all(|c| !c.eligible)
		);
		let all = place(&nodes, "me", &req(&[]), 0.0, &|_| false);
		assert_eq!(
			all.iter().filter(|c| c.eligible).count(),
			4,
			"no group: every granted node"
		);
	}

	fn via(name: &str, cpus: u32, kind: &str, via: &str, rate_kib_s: Option<u64>, metered: bool) -> NodeStatus {
		let path = PathInfo {
			kind: kind.into(),
			via: via.into(),
			rate_kib_s,
			metered,
			..Default::default()
		};
		NodeStatus {
			path: Some(path),
			..node(name, cpus, vec![])
		}
	}

	#[test]
	fn paths_cable_wifi_relayed_metered() {
		let nodes = vec![
			via("cable", 8, "lan", "ethernet", None, false),
			via("wifi", 16, "lan", "wifi", None, false),
			via("relay", 16, "relayed", "ethernet", None, false),
			via("metered", 16, "remote", "cellular", None, true),
			via("measured", 16, "remote", "wifi", Some(50 * 1024), false),
		];
		// 500 MB up, plus a tenth back because changed files return.
		let r = RunRequest {
			return_changed: true,
			..Default::default()
		};
		let c = place(&nodes, "me", &r, 500.0, &|_| false);
		assert_eq!(get(&c, "cable").score, 8.0 - 550.0 / 100.0 / 2.0);
		assert_eq!(get(&c, "wifi").score, 16.0 - 550.0 / 20.0 / 2.0);
		assert_eq!(get(&c, "relay").score, 16.0 - 550.0 / 1.0 / 2.0);
		assert_eq!(get(&c, "metered").score, 16.0 - 550.0 / 5.0 / 2.0 - 20.0);
		assert_eq!(
			get(&c, "measured").score,
			16.0 - 550.0 / 50.0 / 2.0,
			"a measured rate beats the guess"
		);
		assert!(
			get(&c, "cable").score > get(&c, "wifi").score,
			"a big upload prefers cable"
		);
		assert!(
			get(&c, "cable")
				.notes
				.iter()
				.any(|n| n.starts_with("lan/ethernet 100 MB/s: -2."))
		);
		assert!(get(&c, "metered").notes.iter().any(|n| n.starts_with("metered")));

		// A cached workspace on Wi-Fi sends a tenth and still beats an uncached bigger machine on cable.
		let nodes = vec![
			via("cached", 8, "lan", "wifi", None, false),
			via("cable", 12, "lan", "ethernet", None, false),
		];
		let c = place(&nodes, "me", &r, 2000.0, &|n| n == "cached");
		assert_eq!(c[0].node, "cached", "{c:?}");
		assert_eq!(c[0].score, 8.0 + 4.0 - 400.0 / 20.0 / 2.0);

		// Small transfers on a metered path pay no extra.
		let c = place(
			&[via("m", 8, "remote", "cellular", None, true)],
			"me",
			&RunRequest::default(),
			40.0,
			&|_| false,
		);
		assert_eq!(c[0].score, 8.0 - 40.0 / 5.0 / 2.0);
	}

	#[test]
	fn sandboxed_jobs_go_only_where_a_sandbox_is() {
		let mut vm = cap("vm/test", true, CapState::Ready);
		let mut safe_vm = cap("vm/safe", true, CapState::Ready);
		safe_vm.attrs.insert("sandbox_ok".into(), "true".into());
		let mut broken = cap("sandbox/podman", false, CapState::Down);
		broken.description = "podman image x is missing: run 'podman pull x' on this node".into();
		let nodes = vec![
			node("plain", 8, vec![cap("os/linux", false, CapState::Ready)]),
			node("bwrap", 4, vec![cap("sandbox/bwrap", false, CapState::Ready)]),
			node("broken", 16, vec![broken]),
			node(
				"vms",
				2,
				vec![cap("sandbox/bwrap", false, CapState::Ready), vm.clone(), safe_vm],
			),
		];
		let sandboxed = |needs: &[&str]| RunRequest {
			sandbox: true,
			..req(needs)
		};
		let c = place(&nodes, "me", &sandboxed(&[]), 0.0, &|_| false);
		let ok: Vec<&str> = c.iter().filter(|c| c.eligible).map(|c| c.node.as_str()).collect();
		assert_eq!(ok, ["bwrap", "vms"]);
		assert!(
			get(&c, "plain")
				.notes
				.iter()
				.any(|n| n == "offers no sandbox (sandboxed job)")
		);
		assert!(!get(&c, "broken").eligible, "a sandbox that is down does not count");
		assert!(
			get(&c, "broken").notes.iter().any(|n| n
				== "offers no sandbox (sandboxed job): podman image x is missing: run 'podman pull x' on this node"),
			"{:?}",
			get(&c, "broken").notes
		);
		assert!(
			place(&nodes, "me", &req(&[]), 0.0, &|_| false)[0].node == "broken",
			"only sandboxed jobs care"
		);

		// Through a runner, its own sandbox_ok decides, whatever else the node offers.
		let c = place(&nodes, "me", &sandboxed(&["vm/test"]), 0.0, &|_| false);
		assert!(c.iter().all(|c| !c.eligible));
		assert!(
			get(&c, "vms")
				.notes
				.iter()
				.any(|n| n.starts_with("vm/test is not sandbox_ok"))
		);
		let c = place(&nodes, "me", &sandboxed(&["vm/safe"]), 0.0, &|_| false);
		assert!(get(&c, "vms").eligible);
		vm.attrs.insert("sandbox_ok".into(), "true".into());
		let c = place(
			&[node("bare", 2, vec![vm])],
			"me",
			&sandboxed(&["vm/test"]),
			0.0,
			&|_| false,
		);
		assert!(c[0].eligible, "a sandbox_ok runner needs no sandbox/... beside it");
	}

	#[test]
	fn where_reports_a_known_group_job_refusal() {
		let mut refusing = node("refusing", 2, vec![cap("sandbox/bwrap", false, CapState::Ready)]);
		refusing.info.group_jobs_refused = Some(true);
		let mut where_request = RunRequest {
			dry_run: true,
			..req(&[])
		};
		let candidates = place(&[refusing.clone()], "me", &where_request, 0.0, &|_| false);
		assert!(!candidates[0].eligible);
		assert!(
			candidates[0]
				.notes
				.iter()
				.any(|note| note == crate::GROUP_SANDBOX_REFUSAL)
		);

		where_request.dry_run = false;
		let candidates = place(&[refusing.clone()], "me", &where_request, 0.0, &|_| false);
		assert!(
			!candidates[0].eligible,
			"a run that names no node skips a node that would refuse"
		);

		where_request.on = Some("refusing".into());
		let candidates = place(&[refusing], "me", &where_request, 0.0, &|_| false);
		assert!(
			candidates[0].eligible,
			"a run that names the node gets its detailed refusal"
		);
	}

	#[test]
	fn most_specific_runner() {
		let caps = vec![
			cap("vm", true, CapState::Ready),
			cap("vm/windows-11", true, CapState::Ready),
			cap("vm/windows-11/arm", false, CapState::Ready),
			cap("vm/down", true, CapState::Down),
		];
		let needs = |s: &[&str]| s.iter().map(|x| Requirement::parse(x).unwrap()).collect::<Vec<_>>();
		assert_eq!(best_runner(&caps, &needs(&["vm"])).unwrap().id, "vm/windows-11");
		assert_eq!(
			best_runner(&caps, &needs(&["vm/windows-11", "vm"])).unwrap().id,
			"vm/windows-11"
		);
		assert!(best_runner(&caps, &needs(&["vm/down"])).is_none());
		assert!(best_runner(&caps, &needs(&["os/linux"])).is_none());
	}
}
