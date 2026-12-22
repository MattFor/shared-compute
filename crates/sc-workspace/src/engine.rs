//! The engine (DESIGN.md, Workspaces): three manifests in, the operations of one pass out, and the base after it.
//! Content hashes and the base decide, never clocks.

use anyhow::{Result, bail};
use sc_config::WorkspaceConfig;
use sc_proto::{FileEntry, Have};
use std::collections::{BTreeMap, BTreeSet};

/// A side's manifest, by path.
pub type Files = BTreeMap<String, FileEntry>;
/// The base: what both sides last held, by path.
pub type Base = BTreeMap<String, Have>;

/// One operation of a pass. `expect` is what the target must hold just before the write.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Op {
	/// Copy the far file here; what is here goes into this node's bin first.
	Pull {
		/// The far file.
		entry: FileEntry,
		/// What is here now.
		expect: Option<Have>,
	},
	/// Copy this file there; what is there goes into the far bin first.
	Push {
		/// This file.
		entry: FileEntry,
		/// What is there now.
		expect: Option<Have>,
	},
	/// Move the file here into this node's bin.
	RemoveHere {
		/// Path.
		path: String,
		/// What is here now.
		expect: Have,
	},
	/// Move the far file into the far bin.
	RemoveThere {
		/// Path.
		path: String,
		/// What is there now.
		expect: Have,
	},
	/// Changed on both sides: this version keeps the name on both, the far one goes to `name` on both.
	Conflict {
		/// This version.
		here: FileEntry,
		/// The far version.
		there: FileEntry,
		/// The conflict copy's path.
		name: String,
	},
}

impl Op {
	/// The path it is for.
	pub fn path(&self) -> &str {
		match self {
			Self::Pull { entry, .. } | Self::Push { entry, .. } => &entry.path,
			Self::RemoveHere { path, .. } | Self::RemoveThere { path, .. } => path,
			Self::Conflict { here, .. } => &here.path,
		}
	}
}

/// A pass's operations and the paths it leaves for later, each with the reason.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct Plan {
	/// In path order.
	pub ops: Vec<Op>,
	/// `path: reason`.
	pub skipped: Vec<String>,
}

/// The operations that bring `here` and `there` in step from `base`. Paths in `skip` are left alone; one way,
/// `here` wins every difference. `name` gives a path's conflict copy; at most `conflicts_max` conflicts go in.
pub fn plan(
	base: &Base,
	here: &Files,
	there: &Files,
	skip: &BTreeSet<String>,
	one_way: bool,
	conflicts_max: usize,
	name: &dyn Fn(&str) -> String,
) -> Plan {
	let mut p = Plan::default();
	let paths: BTreeSet<&String> = base.keys().chain(here.keys()).chain(there.keys()).collect();
	let mut conflicts = 0;
	for path in paths {
		if skip.contains(path) {
			continue;
		}
		let (le, re) = (here.get(path), there.get(path));
		let (l, r, b) = (le.map(Have::of), re.map(Have::of), base.get(path));
		if l == r {
			continue;
		}
		let op = match (le, re) {
			(Some(e), _) if one_way => Op::Push {
				entry: e.clone(),
				expect: r,
			},
			(None, Some(_)) if one_way => Op::RemoveThere {
				path: path.clone(),
				expect: r.unwrap_or_default(),
			},
			// Unchanged here: the far side's change wins.
			_ if l.as_ref() == b => match re {
				Some(e) => Op::Pull {
					entry: e.clone(),
					expect: l,
				},
				None => Op::RemoveHere {
					path: path.clone(),
					expect: l.unwrap_or_default(),
				},
			},
			// Unchanged there: this side's change wins.
			_ if r.as_ref() == b => match le {
				Some(e) => Op::Push {
					entry: e.clone(),
					expect: r,
				},
				None => Op::RemoveThere {
					path: path.clone(),
					expect: r.unwrap_or_default(),
				},
			},
			// Changed on both: a deletion loses to a change, and two changes are both kept.
			(None, Some(e)) => Op::Pull {
				entry: e.clone(),
				expect: None,
			},
			(Some(e), None) => Op::Push {
				entry: e.clone(),
				expect: None,
			},
			(Some(h), Some(t)) => {
				let n = name(path);
				if conflicts >= conflicts_max {
					p.skipped
						.push(format!("{path}: more than {conflicts_max} conflicts in one pass"));
					continue;
				}
				if base.contains_key(&n) || here.contains_key(&n) || there.contains_key(&n) {
					p.skipped.push(format!("{path}: its conflict copy {n} exists"));
					continue;
				}
				conflicts += 1;
				Op::Conflict {
					here: h.clone(),
					there: t.clone(),
					name: n,
				}
			}
			(None, None) => continue,
		};
		p.ops.push(op);
	}
	// A file that one side's new rule hides looks deleted there: only the next pass, with the same rules on both
	// sides, can tell.
	if p.ops.iter().any(|op| holds_rules(op.path())) {
		let Plan { ops, skipped } = &mut p;
		ops.retain(|op| match op {
			Op::RemoveHere { path, .. } | Op::RemoveThere { path, .. } if !holds_rules(path) => {
				skipped.push(format!(
					"{path}: the ignore rules change in this pass, so the next pass decides"
				));
				false
			}
			_ => true,
		});
	}
	p
}

/// Whether `path` is a file of ignore rules.
fn holds_rules(path: &str) -> bool {
	let name = path.rsplit('/').next().unwrap_or(path);
	[".gitignore", ".ignore", sc_jobs::manifest::IGNORE_FILE].contains(&name)
}

/// The base after a pass: each path both sides held equal, found equal or written by an operation in `done` (paths
/// whose operation completed). A path whose operation failed, or that `skip` holds, keeps its old entry.
pub fn base_after(
	base: &Base,
	here: &Files,
	there: &Files,
	skip: &BTreeSet<String>,
	ops: &[Op],
	done: &BTreeSet<String>,
) -> Base {
	let mut out = Base::new();
	for path in base.keys().chain(here.keys()).chain(there.keys()) {
		let (l, r) = (here.get(path).map(Have::of), there.get(path).map(Have::of));
		let keep = if skip.contains(path) || l != r {
			base.get(path).cloned()
		} else {
			l
		};
		if let Some(h) = keep {
			out.insert(path.clone(), h);
		}
	}
	for op in ops.iter().filter(|o| done.contains(o.path())) {
		match op {
			Op::Pull { entry, .. } | Op::Push { entry, .. } => {
				out.insert(entry.path.clone(), Have::of(entry));
			}
			Op::RemoveHere { path, .. } | Op::RemoveThere { path, .. } => {
				out.remove(path);
			}
			Op::Conflict { here, there, name } => {
				out.insert(here.path.clone(), Have::of(here));
				out.insert(name.clone(), Have::of(there));
			}
		}
	}
	out
}

/// `path` with `.conflict-NODE-STAMP` before its extension: `a/b.txt` gives `a/b.conflict-laptop-STAMP.txt`. A
/// leading dot is not an extension.
pub fn conflict_name(path: &str, node: &str, stamp: &str) -> String {
	let (dir, file) = path.rsplit_once('/').map_or(("", path), |(d, f)| (d, f));
	let (stem, ext) = match file.rfind('.') {
		Some(i) if i > 0 => file.split_at(i),
		_ => (file, ""),
	};
	let sep = if dir.is_empty() { "" } else { "/" };
	format!("{dir}{sep}{stem}{CONFLICT}{node}-{stamp}{ext}")
}

/// What every conflict copy's file name holds.
pub const CONFLICT: &str = ".conflict-";

/// Whether `path` is a conflict copy.
pub fn is_conflict_copy(path: &str) -> bool {
	path.rsplit('/').next().is_some_and(|f| f.contains(CONFLICT))
}

/// The entries within `cfg`'s caps, and the paths of files over `max_file_mb` (left out). Too many files or bytes
/// in all refuse the folder.
pub fn cap(files: Vec<FileEntry>, cfg: &WorkspaceConfig, whose: &str) -> Result<(Files, Vec<String>)> {
	if files.len() as u64 > cfg.max_files {
		bail!(
			"{whose} folder holds {} files, over [workspace] max_files ({}): ignore some in .shared-compute-ignore",
			files.len(),
			cfg.max_files
		)
	}
	let max = cfg.max_file_mb.saturating_mul(1 << 20);
	let (mut kept, mut skipped, mut total) = (Files::new(), Vec::new(), 0u64);
	for f in files {
		if f.size > max {
			skipped.push(f.path);
			continue;
		}
		total = total.saturating_add(f.size);
		kept.insert(f.path.clone(), f);
	}
	if total > cfg.max_total_mb.saturating_mul(1 << 20) {
		bail!(
			"{whose} folder holds {} MB, over [workspace] max_total_mb ({}): ignore some in .shared-compute-ignore",
			total >> 20,
			cfg.max_total_mb
		)
	}
	Ok((kept, skipped))
}

#[cfg(test)]
mod tests;
