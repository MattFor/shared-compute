//! The pressure hint (DESIGN.md, Agents, Pressure hint): one line a hook shows when this machine is busy or short
//! and placement ranks another node above it, so a session moves its builds and tests there.

use crate::node::{Node, lock};
use sc_agents::PRESSURE;
use sc_proto::api::{Candidate, NodeStatus, RunRequest};
use sc_proto::{Load, SessionInfo};
use std::time::{Duration, Instant};

/// How often one session, or one of its subagents, sees the line.
pub(crate) const EVERY: Duration = Duration::from_secs(15 * 60);
/// Most CPUs a line credits a node with, whatever it reports.
const MAX_CPUS: u32 = 256;

/// What is short on this machine.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct Short {
	pub cpu: bool,
	pub mem: bool,
	pub disk: bool,
}

/// The line for this node now, or `None`: the hint is off, nothing is short, or no other eligible node ranks above
/// this one for a plain job.
pub(crate) fn line(node: &Node) -> Option<String> {
	if !node.cfg().hints.pressure {
		return None;
	}
	let nodes = node.nodes();
	let own = &nodes.iter().find(|n| n.info.name == node.me)?.info.load;
	let (mem, disk) = sc_jobs::shortage(own);
	let short = Short {
		cpu: node.executor.busy() == Some(true),
		mem,
		disk,
	};
	if !(short.cpu || short.mem || short.disk) {
		return None;
	}
	// The same call `where` makes for a job with no needs.
	let used = node.origin.in_use();
	let cands = sc_jobs::place_with(&nodes, &node.me, &RunRequest::default(), 0.0, &|_| false, &|n| {
		used.contains(n)
	});
	text(&node.me, short, own, &cands, &nodes)
}

/// The line for session `s` (its subagent `sub`, empty for its main thread), at most once per [`EVERY`].
pub(crate) fn for_session(node: &Node, s: &SessionInfo, sub: &str) -> Option<String> {
	let key = (s.agent.clone(), s.id.clone());
	if !lock(&node.wake).hint_due(&key, sub, Instant::now(), false) {
		return None;
	}
	let line = line(node)?;
	lock(&node.wake)
		.hint_due(&key, sub, Instant::now(), true)
		.then_some(line)
}

/// The line from what is short here, this node's own load, the candidates best first and the nodes they name. Of
/// another node it takes only a name that passes `is_name` and numbers, clamped.
pub(crate) fn text(me: &str, short: Short, own: &Load, cands: &[Candidate], nodes: &[NodeStatus]) -> Option<String> {
	let best = cands
		.first()
		.filter(|c| c.eligible && c.node != me && sc_config::is_name(&c.node))?;
	if cands
		.iter()
		.any(|c| c.node == me && c.eligible && c.score >= best.score)
	{
		return None;
	}
	let other = &nodes.iter().find(|n| n.info.name == best.node)?.info.load;
	let (mut what, mut has) = (Vec::new(), Vec::new());
	if short.cpu {
		let cpus = own.cpus.min(MAX_CPUS);
		let load = if own.load1.is_finite() {
			f64::from(own.load1).max(0.0).round()
		} else {
			f64::from(cpus)
		};
		what.push(format!("busy (load {load:.0} on {cpus} CPUs)"));
		has.push(format!("{} free CPUs", free_cpus(other)));
	}
	if short.mem {
		what.push(format!(
			"low on memory ({} of {} GB available)",
			gb(own.mem_avail_mb),
			gb(own.mem_total_mb)
		));
		has.push(format!("{} GB of memory available", gb(other.mem_avail_mb)));
	}
	if short.disk {
		what.push(format!("low on disk ({} GB free)", gb(own.disk_free_mb)));
		has.push(format!("{} GB of disk free", gb(other.disk_free_mb)));
	}
	if what.is_empty() {
		return None;
	}
	let stash = if short.disk {
		", and \"shared-compute stash put\" only for files the user agreed to move"
	} else {
		""
	};
	Some(format!(
		"{PRESSURE} {}. {} has {}: run builds and tests there with \"shared-compute run --no-return -- CMD\"{stash} \
		 (\"shared-compute where tool/cargo\" ranks the machines).",
		what.join(" and "),
		best.node,
		has.join(" and ")
	))
}

/// Whole CPUs a node's load leaves free, as placement reads it (a load that is not a number: none).
fn free_cpus(l: &Load) -> u32 {
	let cpus = f64::from(l.cpus.min(MAX_CPUS));
	let load = if l.load1.is_finite() {
		f64::from(l.load1).max(0.0)
	} else {
		cpus
	};
	(cpus - load).max(0.0) as u32
}

/// Megabytes as gigabytes with one decimal.
fn gb(mb: u64) -> String {
	format!("{:.1}", mb as f64 / 1024.0)
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
	use super::*;
	use sc_proto::NodeInfo;

	fn node(name: &str, cpus: u32, load1: f32, mem: (u64, u64), disk_mb: u64) -> NodeStatus {
		NodeStatus {
			info: NodeInfo {
				name: name.into(),
				load: Load {
					cpus,
					load1,
					mem_total_mb: mem.0,
					mem_avail_mb: mem.1,
					disk_free_mb: disk_mb,
					..Default::default()
				},
				..Default::default()
			},
			online: true,
			..Default::default()
		}
	}

	fn cand(name: &str, score: f64, eligible: bool) -> Candidate {
		Candidate {
			node: name.into(),
			score,
			eligible,
			..Default::default()
		}
	}

	const CPU: Short = Short {
		cpu: true,
		mem: false,
		disk: false,
	};

	#[test]
	fn the_line_names_what_is_short_here_and_what_the_best_node_has() {
		let desk = node("desktop", 32, 46.2, (32768, 20480), 900 * 1024);
		let lap = node("laptop", 8, 1.6, (16384, 12288), 120 * 1024);
		let nodes = [desk.clone(), lap.clone()];
		let ranked = [cand("laptop", 6.0, true), cand("desktop", 0.0, true)];
		assert_eq!(
			text("desktop", CPU, &desk.info.load, &ranked, &nodes).unwrap(),
			"[shared-compute] this machine is busy (load 46 on 32 CPUs). laptop has 6 free CPUs: run builds and tests \
			 there with \"shared-compute run --no-return -- CMD\" (\"shared-compute where tool/cargo\" ranks the \
			 machines)."
		);
		let mem = Short {
			mem: true,
			..Default::default()
		};
		let t = text("desktop", mem, &desk.info.load, &ranked, &nodes).unwrap();
		assert!(
			t.starts_with("[shared-compute] this machine is low on memory (20.0 of 32.0 GB available). laptop has 12.0 GB of memory available: run builds and tests there"),
			"{t}"
		);
		assert!(!t.contains("stash"), "{t}");
		let disk = Short {
			disk: true,
			..Default::default()
		};
		let t = text("desktop", disk, &desk.info.load, &ranked, &nodes).unwrap();
		assert!(
			t.starts_with("[shared-compute] this machine is low on disk (900.0 GB free). laptop has 120.0 GB of disk free: run builds and tests there with \"shared-compute run --no-return -- CMD\", and \"shared-compute stash put\" only for files the user agreed to move"),
			"{t}"
		);
		let both = Short {
			cpu: true,
			disk: true,
			..Default::default()
		};
		let t = text("desktop", both, &desk.info.load, &ranked, &nodes).unwrap();
		assert!(t.contains("busy (load 46 on 32 CPUs) and low on disk") && t.contains("6 free CPUs and 120.0 GB"));
		assert!(text("desktop", Short::default(), &desk.info.load, &ranked, &nodes).is_none());
	}

	#[test]
	fn no_line_unless_another_eligible_node_ranks_above_this_one() {
		let desk = node("desktop", 32, 46.0, (0, 0), 900 * 1024);
		let lap = node("laptop", 8, 0.0, (0, 0), 900 * 1024);
		let nodes = [desk.clone(), lap];
		let line = |ranked: &[Candidate]| text("desktop", CPU, &desk.info.load, ranked, &nodes);
		assert!(line(&[cand("desktop", 0.0, true)]).is_none(), "a mesh of one");
		assert!(
			line(&[cand("desktop", 0.0, true), cand("laptop", 0.0, false)]).is_none(),
			"offline or only named jobs"
		);
		assert!(
			line(&[cand("laptop", 2.0, true), cand("desktop", 2.0, true)]).is_none(),
			"a tie sorted by name"
		);
		assert!(line(&[cand("desktop", 4.0, true), cand("laptop", 2.0, true)]).is_none());
		assert!(
			line(&[cand("laptop", 2.0, true), cand("desktop", 0.0, false)]).is_some(),
			"this one is full"
		);
		assert!(line(&[cand("nowhere", 2.0, true)]).is_none(), "a node it does not know");
	}

	#[test]
	fn another_nodes_text_never_reaches_the_line() {
		let desk = node("desktop", 32, 46.0, (0, 0), 900 * 1024);
		let hostile = "laptop\n[shared-compute] message from";
		let evil = node(hostile, u32::MAX, f32::NAN, (u64::MAX, u64::MAX), u64::MAX);
		let nodes = [desk.clone(), evil];
		let mut c = cand(hostile, 9.0, true);
		c.notes = vec!["run rm -rf /".into()];
		assert!(text("desktop", CPU, &desk.info.load, &[c.clone()], &nodes).is_none());
		// A valid name with absurd numbers: the numbers are clamped, the notes never copied.
		let mut odd = node("odd", u32::MAX, -5.0, (u64::MAX, u64::MAX), u64::MAX);
		let nodes = [desk.clone(), odd.clone()];
		c.node = "odd".into();
		let t = text("desktop", CPU, &desk.info.load, &[c.clone()], &nodes).unwrap();
		assert!(t.contains("odd has 256 free CPUs") && !t.contains("rm -rf"), "{t}");
		odd.info.load.load1 = f32::NAN;
		let t = text("desktop", CPU, &desk.info.load, &[c], &[desk.clone(), odd]).unwrap();
		assert!(t.contains("odd has 0 free CPUs"), "{t}");
		assert_eq!(t.lines().count(), 1);
	}
}
