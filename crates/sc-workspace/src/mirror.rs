//! Mirrors (DESIGN.md, Workspaces, Mirrors): passes again and again while both nodes are online. Only a person makes,
//! changes or removes one, at the CLI.

use crate::{Mode, Request, Workspaces, lock, store, why_not};
use anyhow::{Result, bail};
use sc_config::Config;
use sc_proto::api::NodeStatus;
use sc_proto::{MirrorInfo, WsReport, now_ms};
use std::collections::HashMap;
use std::time::{Duration, Instant};

/// What a pass did, in a few words.
fn summary(r: &WsReport) -> (bool, String) {
	if let Some(e) = &r.error {
		return (false, e.clone());
	}
	let moved = r.pull.len() + r.push.len() + r.remove_here.len() + r.remove_there.len() + r.conflicts.len();
	let mut s = if moved == 0 {
		"in step".to_string()
	} else {
		format!("{moved} changes carried")
	};
	if r.kept > 0 {
		s += &format!(", {} kept twice (workspace conflicts)", r.kept);
	}
	if !r.failed.is_empty() {
		s += &format!(", {} failed: {}", r.failed.len(), r.failed[0]);
	}
	if !r.skipped.is_empty() {
		s += &format!(", {} skipped", r.skipped.len());
	}
	(r.failed.is_empty(), s)
}

impl Workspaces {
	/// This node's mirrors.
	pub fn mirrors(&self) -> Vec<MirrorInfo> {
		store::mirrors(&self.paths)
	}

	/// Change the kept mirrors under the lock.
	fn edit_mirrors<T>(&self, f: impl FnOnce(&mut Vec<MirrorInfo>) -> T) -> Result<T> {
		let _g = lock(&self.mirrors_lock);
		let mut m = store::mirrors(&self.paths);
		let out = f(&mut m);
		store::save_mirrors(&self.paths, &m)?;
		Ok(out)
	}

	/// Make or change the mirror of `cwd`'s project with `peer`, and run its first pass. A mirror whose first pass
	/// fails is not kept.
	pub async fn mirror(
		&self,
		cfg: &Config,
		nodes: &[NodeStatus],
		cwd: &str,
		peer: &str,
		one_way: bool,
		at: Option<String>,
	) -> Result<WsReport> {
		let folder = self.folder(cfg, cwd)?;
		if let Some(why) = why_not(&self.me, cfg, nodes, peer) {
			bail!("{why}")
		}
		let far = at.unwrap_or_else(|| folder.rel.clone());
		let plain = far
			.strip_prefix("~/")
			.is_some_and(|r| sc_jobs::fsx::check_rel(r).is_ok() && !r.starts_with('.'));
		if !plain {
			bail!("--at {far:?}: give a folder inside the far home folder as ~/path, not in a hidden folder")
		}
		let req = Request {
			peer: peer.into(),
			folder: folder.clone(),
			far: far.clone(),
			one_way,
			mode: Mode::Pass,
		};
		let rep = self.pass(cfg, &req).await;
		if rep.error.is_some() {
			return Ok(rep);
		}
		let (ok, last) = summary(&rep);
		let root = folder.root.display().to_string();
		let m = MirrorInfo {
			node: peer.into(),
			project: folder.key,
			root: root.clone(),
			far,
			one_way,
			created_ms: now_ms(),
			last_ms: now_ms(),
			last,
			ok,
		};
		self.edit_mirrors(|all| {
			all.retain(|x| x.node != peer || x.root != root);
			all.push(m);
		})?;
		Ok(rep)
	}

	/// Remove the mirror of `cwd`'s project with `peer`; whether there was one.
	pub fn unmirror(&self, cfg: &Config, cwd: &str, peer: &str) -> Result<bool> {
		// Not `folder`: the mirror of a folder that left the list must still go.
		let root = self.unlisted(cfg, cwd)?.root.display().to_string();
		self.edit_mirrors(|all| {
			let n = all.len();
			all.retain(|x| x.node != peer || x.root != root);
			all.len() < n
		})
	}

	/// `peer` came up: its mirrors run at the next tick.
	pub fn peer_up(&self, peer: &str) {
		lock(&self.came_up).push(peer.into());
	}

	/// Run the mirror passes that are due: those of peers that came up, and those whose `interval_s` passed. `next`
	/// keeps when each mirror is due; the daemon calls this every second. Returns each pass's report.
	pub async fn tick(
		&self,
		cfg: &Config,
		nodes: &[NodeStatus],
		next: &mut HashMap<(String, String), Instant>,
	) -> Vec<WsReport> {
		let up = std::mem::take(&mut *lock(&self.came_up));
		let every = Duration::from_secs(cfg.workspace.interval_s.max(1));
		let mut out = Vec::new();
		for m in self.mirrors() {
			let id = (m.node.clone(), m.root.clone());
			let due = up.contains(&m.node) || next.get(&id).is_none_or(|t| Instant::now() >= *t);
			if !due || why_not(&self.me, cfg, nodes, &m.node).is_some() {
				continue;
			}
			next.insert(id, Instant::now() + every);
			let Some(rep) = self.mirror_pass(cfg, &m).await else {
				continue;
			};
			let (ok, last) = summary(&rep);
			let _ = self.edit_mirrors(|all| {
				for x in all.iter_mut().filter(|x| x.node == m.node && x.root == m.root) {
					(x.ok, x.last, x.last_ms) = (ok, last.clone(), now_ms());
				}
			});
			out.push(rep);
		}
		next.retain(|(n, r), _| self.mirrors().iter().any(|m| &m.node == n && &m.root == r));
		out
	}

	/// One pass of mirror `m`; `None` when it waits (a job or another pass holds its folder).
	pub(crate) async fn mirror_pass(&self, cfg: &Config, m: &MirrorInfo) -> Option<WsReport> {
		let folder = match self.folder(cfg, &m.root) {
			Ok(f) if f.key == m.project => f,
			Ok(f) => return Some(self.failed(m, format!("{} now holds another project ({})", m.root, f.key))),
			Err(e) => return Some(self.failed(m, format!("{e:#}"))),
		};
		if self.busy(&folder.root) {
			return None;
		}
		let req = Request {
			peer: m.node.clone(),
			folder,
			far: m.far.clone(),
			one_way: m.one_way,
			mode: Mode::Pass,
		};
		Some(self.pass(cfg, &req).await)
	}

	fn failed(&self, m: &MirrorInfo, error: String) -> WsReport {
		WsReport {
			node: m.node.clone(),
			project: m.project.clone(),
			root: m.root.clone(),
			far: m.far.clone(),
			one_way: m.one_way,
			error: Some(error),
			..Default::default()
		}
	}
}
