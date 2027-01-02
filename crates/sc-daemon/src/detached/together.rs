//! One job on several machines (DESIGN.md, Jobs, Several machines): a batch whose items are the ranks. Its members go to
//! their nodes together, start together, and end together.

use super::*;
use sc_jobs::Gather;
use sc_proto::api::Detach;
use sc_proto::{FEATURE_JOB_TOGETHER, MACHINES};

/// Pause after a try that did not start: this, doubled up to the second, then between half and one and a half of it, so
/// two jobs that hold half of what the other needs do not meet again and again.
const GATHER_MS: (u64, u64) = (2_000, 300_000);
/// How long the node of a cancelled member may take to end it before it counts as silent.
const LET_GO: Duration = Duration::from_secs(60);
/// How often that is looked at.
const LET_GO_LOOK: Duration = Duration::from_millis(200);

/// What this daemon knows of the try under way.
#[derive(Default)]
pub(super) struct Band {
	gather: Option<Arc<Gather>>,
	/// This daemon began it.
	ours: bool,
	/// Why its members are cancelled; empty: they are not.
	pub(super) why: String,
	/// Tries in a row that did not start.
	tries: u32,
	/// The nodes that refused a member for good, and why.
	out: BTreeMap<String, String>,
}

impl Band {
	/// Its members were not let go yet.
	pub(super) fn gathers(&self) -> bool {
		self.gather.as_ref().is_some_and(|g| !g.went())
	}

	fn went(&self) -> bool {
		self.gather.as_ref().is_some_and(|g| g.went())
	}

	pub(super) fn broken(&self) -> bool {
		!self.why.is_empty()
	}
}

/// The nodes that take a member now, the best first, how many more may later, and why each of those left out does not.
struct Fit {
	now: Vec<String>,
	later: usize,
	left: Vec<String>,
}

fn fit(node: &Node, req: &RunRequest, nodes: &[NodeStatus], not: impl Fn(&str) -> Option<(String, bool)>) -> Fit {
	let busy = node.in_use_nodes();
	let mut fit = Fit {
		now: Vec::new(),
		later: 0,
		left: Vec::new(),
	};
	for c in sc_jobs::place_with(nodes, &node.me, req, 0.0, &|_| false, &|n| busy.contains(n)) {
		let Some(n) = nodes.iter().find(|n| n.info.name == c.node) else {
			continue;
		};
		let newer = c.node == node.me || n.info.features.iter().any(|f| f == FEATURE_JOB_TOGETHER);
		let why = if n.group.is_some() {
			Some(("a group's node, and only machines of one owner take part".into(), false))
		} else if n.online && !newer {
			Some(("runs an older shared-compute".into(), false))
		} else if !c.eligible {
			Some((c.notes.join(", "), c.later))
		} else if let Some(r) = &c.runner {
			Some((format!("{r}'s runner has a network of its own"), false))
		} else {
			not(&c.node)
		};
		match why {
			None => fit.now.push(c.node),
			Some((why, later)) => {
				fit.later += usize::from(later);
				fit.left.push(format!("{}: {why}", c.node));
			}
		}
	}
	fit
}

/// The ranks of a job on `n` machines (0: every one that fits now), when enough can take part.
pub(super) fn ranks(node: &Node, req: &RunRequest, d: &Detach, n: u32) -> Result<Vec<String>> {
	if !d.items.is_empty() {
		bail!("a job on several machines is no array: its command has SC_RANK")
	}
	if req.cache_s.is_some() {
		bail!("--cache does not go with --machines")
	}
	if let Some(g) = &req.group {
		bail!("--machines takes machines of one owner only, none of group {g}")
	}
	if let Some(on) = &req.on {
		bail!("--machines chooses its nodes itself: leave out --on {on}")
	}
	let fit = fit(node, req, &seen(node), |_| None);
	let (least, most) = MACHINES;
	let left = || match fit.left.join("; ") {
		l if l.is_empty() => String::new(),
		l => format!(" ({l})"),
	};
	let n = if n == 0 { fit.now.len().min(most) } else { n as usize };
	if n < least && !fit.left.is_empty() {
		bail!(
			"{} machines fit now, and a job on several needs {least}{}",
			fit.now.len(),
			left()
		)
	}
	if !(least..=most).contains(&n) {
		bail!("--machines takes {least} to {most}, not {n}")
	}
	if fit.now.len() + fit.later < n {
		bail!(
			"{} machines can take part, not {n}{}",
			fit.now.len() + fit.later,
			left()
		)
	}
	Ok((0..n).map(|r| r.to_string()).collect())
}

/// The nodes as they are: one that went, and maybe lost a job, looks online for a minute more.
fn seen(node: &Node) -> Vec<NodeStatus> {
	let mut nodes = node.nodes();
	for n in nodes.iter_mut().filter(|n| n.info.name != node.me) {
		n.online &= node.mesh.reachable(&n.info.name);
	}
	nodes
}

pub(super) enum Picked {
	/// Its members, each with its node.
	Gone(Vec<Run>),
	Waits,
	/// It waits no more.
	Failed,
}

/// Send the members of `b` to their nodes, when enough have room now. `gathers`: another job does so already.
pub(super) fn gather(node: &Arc<Node>, id: JobId, b: &mut Batch, nodes: &[NodeStatus], gathers: bool) -> Picked {
	let Some(base) = b.req.clone() else {
		return Picked::Waits;
	};
	b.idle.get_or_insert_with(Instant::now);
	let n = b.items.len();
	// shortcut: it takes no room before all have some, so single jobs can starve it; keep room for it when that hurts.
	let fit = fit(node, &base, nodes, |on| {
		let ends = || b.head.jobs.iter().any(|j| node.origin.gave_up(*j, on));
		let out = b.band.out.get(on).map(|why| (why.clone(), false));
		out.or_else(|| ends().then(|| ("still ends the run before".into(), true)))
	});
	let wait = fit.now.len() < n;
	if wait || gathers {
		b.why = match wait {
			true => format!(
				"{} of {n} machines have room now ({})",
				fit.now.len(),
				fit.left.join("; ")
			),
			false => {
				// It has its room: this wait does not count for `--queue`.
				b.idle = None;
				"another job on several machines gathers first".into()
			}
		};
		// Nodes come and go, but what refused stays so.
		let never = !b.band.out.is_empty() && fit.now.len() + fit.later < n;
		let late = b.expired().map(|q| format!("{} within {q} s", b.why));
		let Some(note) = late.or_else(|| never.then(|| b.why.clone())) else {
			return Picked::Waits;
		};
		return match b.give_up(&note) {
			true => Picked::Failed,
			false => Picked::Waits,
		};
	}
	let gather_s = node.cfg().jobs.gather_s;
	let members = fit.now[..n].to_vec();
	let g = Arc::new(Gather::new(b.head.jobs[0], members.clone(), gather_s));
	let mut runs = Vec::new();
	for (i, on) in members.into_iter().enumerate() {
		let Some(mut req) = b.request(i) else {
			return Picked::Waits;
		};
		// In line there for as long as the others wait for it.
		(req.on, req.queue_s) = (Some(on.clone()), Some(gather_s));
		runs.push(Run {
			batch: id,
			i,
			job: b.head.jobs[i],
			req,
			nodes: nodes
				.iter()
				.filter(|n| n.info.name == on || n.info.name == node.me)
				.cloned()
				.collect(),
			files: Some(b.files.clone()),
			on,
			permit: None,
			together: Some((g.clone(), i as u32)),
		});
	}
	let limit = b.head.timeout_s;
	for t in &mut b.items {
		(t.live, t.counted, t.bears, t.limit) = (true, false, None, limit);
		t.away.clear();
	}
	b.queue.clear();
	b.active += n as u32;
	b.why.clear();
	(b.band.gather, b.band.ours, b.band.why) = (Some(g.clone()), true, String::new());
	tokio::spawn(muster(node.clone(), id, g, Duration::from_secs(gather_s)));
	Picked::Gone(runs)
}

/// Let the members of one try go once all are ready, or end it.
async fn muster(node: Arc<Node>, id: JobId, g: Arc<Gather>, most: Duration) {
	let all = tokio::time::timeout(most, g.all_ready()).await;
	let d = &node.detached;
	let cancels = loop {
		let done = d.item(id, 0, |b, _| {
			let same = b.band.gather.as_ref().is_some_and(|x| Arc::ptr_eq(x, &g));
			if !same || b.band.broken() || d.stopping.load(Ordering::SeqCst) {
				return Ok(Vec::new());
			}
			let Ok(hosts) = &all else {
				let (k, n) = (g.count(), g.members().len());
				b.band.why = format!("{k} of {n} machines were ready within {} s", most.as_secs());
				return Ok(b.live());
			};
			// Written down first: from here on it is a run, whatever becomes of this daemon.
			let (every, now): (Vec<usize>, _) = ((0..b.items.len()).collect(), now_ms());
			b.set(&every, |t| {
				(t.at, t.started_ms) = (At::Running, now);
				t.host.clone_from(&hosts[t.i]);
			})?;
			(b.band.tries, b.idle) = (0, None);
			g.go(hosts.clone());
			Ok(Vec::new())
		});
		match done {
			Some(Err(e)) => {
				let e: std::io::Error = e;
				warn!("detached job {} starts once its start is on disk: {e}", id.short());
				tokio::time::sleep(WRITE_AGAIN).await;
			}
			Some(Ok(live)) => break live,
			None => break Vec::new(),
		}
	};
	for j in cancels {
		node.origin.cancel(j);
	}
	d.news();
}

/// Wait until the node of a member that was cancelled ended it. True: the node went silent instead.
pub(super) async fn went_silent(node: &Node, f: &Following) -> bool {
	let t = Instant::now();
	while node.origin.gave_up(f.job, &f.on) && !node.detached.stopping.load(Ordering::SeqCst) {
		if !node.mesh.reachable(&f.on) || t.elapsed() >= LET_GO {
			return true;
		}
		tokio::time::sleep(LET_GO_LOOK).await;
	}
	false
}

/// Member `i` is over: once no other has a task, the job ended or waits for its next run.
pub(super) async fn settled(node: &Node, batch: JobId, i: usize) {
	loop {
		let done = node.detached.item(batch, i, |b, i| {
			b.items[i].live = false;
			if b.items.iter().any(|t| t.live) {
				return Ok(());
			}
			b.settle().inspect_err(|_| b.items[i].live = true)
		});
		let Some(Err(e)) = done else { return };
		warn!("detached job {}: its end is not on disk yet: {e}", batch.short());
		tokio::time::sleep(WRITE_AGAIN).await;
	}
}

fn bad(t: &Item) -> bool {
	t.at.ended() && (t.at != At::Exited || t.code != Some(0))
}

/// How a member ended, in words.
fn how(t: &Item) -> String {
	let on = if t.node.is_empty() {
		String::new()
	} else {
		format!(" ({})", t.node)
	};
	match (t.at, t.code) {
		(At::Exited, Some(c)) => format!("rank {}{on} exited {c}", t.i),
		(At::Cancelled, _) => "cancelled".into(),
		_ => format!("rank {}{on} failed: {}", t.i, t.note),
	}
}

impl Batch {
	/// The jobs with a task.
	fn live(&self) -> Vec<JobId> {
		let live = self.items.iter().filter(|t| t.live);
		live.map(|t| self.head.jobs[t.i]).collect()
	}

	/// The place of item `i`, which the daemon before this one started, when it is a member.
	pub(super) fn member(&mut self, i: usize) -> Option<Member> {
		if !self.head.together {
			return None;
		}
		if self.band.gather.is_none() {
			let (first, nodes) = (self.head.jobs[0], self.items.iter().map(|t| t.node.clone()).collect());
			let went = !self.items.iter().any(|t| matches!(t.at, At::Waiting | At::Placed));
			self.band.gather = Some(Arc::new(if went {
				Gather::gone(first, nodes, self.items.iter().map(|t| t.host.clone()).collect())
			} else {
				// Nobody lets these go: see `mend`.
				Gather::new(first, nodes, 0)
			}));
		}
		Some((self.band.gather.clone()?, i as u32))
	}

	/// [`Batch::again`] for a member: a run is one only once all were let go.
	pub(super) fn member_again(&mut self, i: usize, e: &anyhow::Error, lost: bool, note: &str) -> Option<u64> {
		if self.band.went() {
			return None;
		}
		if self.band.broken() || lost {
			return Some(0);
		}
		if e.downcast_ref::<NotNow>().is_some_and(|no| !no.later) {
			self.band.out.insert(self.items[i].node.clone(), note.into());
			return Some(0);
		}
		self.again(i, e, false, false)
	}

	/// Whether `e` says that a member never began although all were let go: its node lost it, and no command failed.
	pub(super) fn never_began(&self, e: &anyhow::Error) -> bool {
		let refused = e.is::<NotNow>() || e.is::<Unstarted>();
		self.head.together && self.band.went() && !self.band.broken() && refused
	}

	/// What did not come back although every member exited with 0.
	fn missing(&self) -> String {
		let all = self.items.iter().filter(|t| !t.note.is_empty());
		let all: Vec<String> = all.map(|t| format!("rank {}: {}", t.i, t.note)).collect();
		if all.is_empty() {
			return String::new();
		}
		sc_config::text::one_line(&format!("; {}", all.join("; ")), 400)
	}

	/// Write down how member `i` ended. The first that did not exit with 0 ends the others: their jobs.
	pub(super) fn member_over(
		&mut self,
		i: usize,
		end: &End,
		used: (Option<u64>, Option<u64>),
		silent: bool,
	) -> std::io::Result<Vec<JobId>> {
		// Cancelled meanwhile: that stays.
		if self.items[i].at.ended() || matches!(end, End::Left) {
			return Ok(Vec::new());
		}
		let (now, went, less) = (now_ms(), self.band.went(), u32::from(self.items[i].counted));
		let why = self.band.why.clone();
		let waits = |t: &mut Item, note: &str| {
			(t.at, t.runs, t.note) = (At::Waiting, t.runs.saturating_sub(less), note.into());
			t.counted = false;
		};
		let fails =
			|t: &mut Item, note: &str| (t.at, t.note, t.ended_ms, t.lost) = (At::Failed, note.into(), now, true);
		let was = self.items[i].clone();
		self.set(&[i], |t| match end {
			End::Left => {}
			End::Over { at: At::Cancelled, .. } if !went && !why.is_empty() => waits(t, &why),
			End::Over { at, code, note } => {
				(t.at, t.code, t.ended_ms) = (*at, *code, now);
				(t.cpu_ms, t.peak_mb) = used;
				t.note = if *at == At::Cancelled {
					why.clone()
				} else {
					note.clone()
				};
				t.lost = silent && *at == At::Cancelled;
			}
			End::Again { note, .. } | End::Lost(note) if !went => waits(t, note),
			End::Again { note, .. } | End::Lost(note) => fails(t, note),
		})?;
		let t = &self.items[i];
		if self.band.broken() || (t.at == At::Exited && t.code == Some(0)) {
			return Ok(Vec::new());
		}
		self.band.why = match t.at {
			At::Waiting => format!("rank {i} ({}): {}", was.node, t.note),
			_ => how(t),
		};
		let me = self.head.jobs[i];
		Ok(self.live().into_iter().filter(|j| *j != me).collect())
	}

	/// No member has a task: the job ended, or all start again. Its items say which, so a new daemon decides the same.
	fn settle(&mut self) -> std::io::Result<()> {
		let (now, why) = (now_ms(), self.band.why.clone());
		let every: Vec<usize> = (0..self.items.len()).collect();
		let any = |f: fn(&Item) -> bool| self.items.iter().any(f);
		let (lost, waits) = (any(|t| t.lost), any(|t| t.at == At::Waiting));
		let fails = any(|t| bad(t) && !t.lost && t.at != At::Cancelled);
		let runs = self.items.iter().map(|t| t.runs).max().unwrap_or(0);
		let (note, ms) = if lost && runs <= self.head.retries {
			(format!("run {runs}: {why}"), pause(RETRY_MS, runs))
		} else if lost || fails || !waits {
			let open: Vec<usize> = self.items.iter().filter(|t| !t.at.ended()).map(|t| t.i).collect();
			self.queue.clear();
			return self.set(&open, |t| {
				(t.at, t.note, t.ended_ms) = (At::Cancelled, why.clone(), now);
			});
		} else {
			let ms = pause(GATHER_MS, self.band.tries + 1);
			let part = u64::from(JobId::random().0[0]);
			(why.clone(), ms / 2 + ms * part / 255)
		};
		self.set(&every, |t| {
			(t.at, t.code, t.ended_ms, t.lost) = (At::Waiting, None, 0, false);
			(t.cpu_ms, t.peak_mb) = (None, None);
			t.note.clone_from(&note);
			t.node.clear();
			t.host.clear();
		})?;
		self.queue = every.into_iter().map(|i| (now + ms, i)).collect();
		self.band = Band {
			tries: self.band.tries + 1,
			out: std::mem::take(&mut self.band.out),
			..Default::default()
		};
		Ok(())
	}

	/// What the daemon before this one left: a try that did not start is none, a member without a record is lost, and
	/// one that cannot go on ends the others. The jobs to cancel.
	pub(super) fn mend(&mut self) -> std::io::Result<Vec<JobId>> {
		let done = self.ended() && !self.items.iter().any(|t| t.lost);
		if done || self.band.ours || self.items.iter().all(|t| t.at == At::Waiting) {
			return Ok(Vec::new());
		}
		let of = |b: &Self, at: At| -> Vec<usize> {
			let open = b.items.iter().filter(|t| t.at == at && !t.live);
			open.map(|t| t.i).collect()
		};
		let (placed, running) = (of(self, At::Placed), of(self, At::Running));
		self.set(&placed, |t| (t.at, t.runs) = (At::Waiting, t.runs.saturating_sub(1)))?;
		let now = now_ms();
		self.set(&running, |t| {
			(t.at, t.ended_ms, t.lost) = (At::Failed, now, true);
			t.note = "the daemon that asked for it stopped during the run, and nothing was left to take up".into();
		})?;
		if !self.band.broken() {
			let first = self.items.iter().filter(|t| bad(t));
			let first = first.min_by_key(|t| (t.at == At::Cancelled, t.ended_ms));
			self.band.why = match first {
				Some(t) => how(t),
				None if self.items.iter().any(|t| matches!(t.at, At::Waiting | At::Placed)) => {
					"the daemon that asked for it stopped before all machines were ready".into()
				}
				None => return Ok(Vec::new()),
			};
		}
		if self.items.iter().any(|t| t.live) {
			return Ok(self.live());
		}
		self.settle()?;
		Ok(Vec::new())
	}

	/// The note of its line: how many machines, and what ended or holds it.
	pub(super) fn machines(&self) -> String {
		let n = self.items.len();
		let first = self.first_bad();
		let more = match first {
			None => format!("exited 0{}", self.missing()),
			Some(t) if self.ended() => how(t),
			_ if self.band.broken() => format!("ending: {}", self.band.why),
			_ if self.band.gathers() => {
				let k = self.band.gather.as_ref().map_or(0, |g| g.count());
				format!("{k} ready, all start together")
			}
			_ if self.items.iter().any(|t| t.at == At::Running) => self.told(),
			_ => match self.items[0].note.as_str() {
				"" => "waiting".into(),
				note => format!("waiting, {note}"),
			},
		};
		let on: Vec<&str> = self.items.iter().map(|t| t.node.as_str()).collect();
		let on = match on.iter().all(|n| n.is_empty()) {
			true => String::new(),
			false => format!(" (by rank: {})", on.join(", ")),
		};
		format!("{n} machines{on}: {more}")
	}

	/// [`Batch::message`] for one job on several machines.
	pub(super) fn told_together(&self, me: &str, id: &str) -> String {
		let n = self.items.len();
		let runs = self.items.iter().map(|t| t.runs).max().unwrap_or(1);
		let run = if runs > 1 {
			format!(" (run {runs})")
		} else {
			String::new()
		};
		let how = match self.first_bad() {
			None => "exited 0".into(),
			Some(t) if t.at == At::Cancelled => "was cancelled".into(),
			Some(t) => format!("ended: {}", how(t)),
		};
		format!(
			"Detached job {id} ({}) on {n} machines {how}{run}{}. `shared-compute jobs log {id}` on {me} shows the output \
			 of each, with `--item RANK` of one.",
			self.head.command,
			if self.first_bad().is_none() {
				self.missing()
			} else {
				String::new()
			}
		)
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	/// A job on two machines, both of which hold a slot in run `n`.
	fn held(dir: &Path, n: u32, retries: u32) -> Batch {
		let head = Head {
			jobs: vec![JobId([1; 16]), JobId([2; 16])],
			items: vec!["0".into(), "1".into()],
			retries,
			together: true,
			..Default::default()
		};
		put(&dir.join("head.json"), &head).unwrap();
		put(&dir.join("request.json"), &RunRequest::default()).unwrap();
		let mut b = Batch::new(dir.to_path_buf(), head, Some(RunRequest::default()));
		b.ready = true;
		take(&mut b, n);
		b
	}

	fn take(b: &mut Batch, n: u32) {
		b.set(&[0, 1], |t| (t.at, t.runs) = (At::Placed, n)).unwrap();
		for t in &mut b.items {
			(t.live, t.counted) = (true, true);
		}
		b.queue.clear();
		let on = vec!["desktop".into(), "laptop".into()];
		b.band.gather = Some(Arc::new(Gather::new(b.head.jobs[0], on, 10)));
	}

	fn go(b: &mut Batch) {
		b.set(&[0, 1], |t| t.at = At::Running).unwrap();
		b.band.gather.as_ref().unwrap().go(vec![String::new(); 2]);
	}

	/// Member `i` ends: the jobs that this cancels.
	fn ends(b: &mut Batch, i: usize, end: End) -> Vec<JobId> {
		let cancels = b.member_over(i, &end, (None, None), false).unwrap();
		b.items[i].live = false;
		if !b.items.iter().any(|t| t.live) {
			b.settle().unwrap();
		}
		cancels
	}

	fn over(at: At, code: Option<i32>) -> End {
		let note = String::new();
		End::Over { at, code, note }
	}

	fn at(b: &Batch) -> Vec<(At, u32)> {
		b.items.iter().map(|t| (t.at, t.runs)).collect()
	}

	#[test]
	fn a_try_that_did_not_start_is_no_run_and_waits_longer_each_time() {
		let dir = tempfile::tempdir().unwrap();
		let mut b = held(dir.path(), 1, 0);
		for (n, ms) in [(1, 2_000), (2, 4_000), (3, 8_000)] {
			b.band.why = "1 of 2 machines were ready within 10 s".into();
			let now = now_ms();
			assert!(ends(&mut b, 0, over(At::Cancelled, None)).is_empty());
			assert!(!b.ended() && !b.due(u64::MAX), "one still holds its node");
			assert!(ends(&mut b, 1, over(At::Cancelled, None)).is_empty());
			assert_eq!((at(&b), b.band.tries), (vec![(At::Waiting, 0); 2], n));
			assert!(
				!b.due(now + ms / 2 - 1) && b.due(now_ms() + ms * 3 / 2),
				"{:?}",
				b.queue
			);
			assert!(b.machines().contains("1 of 2 machines were ready"), "{}", b.machines());
			take(&mut b, 1);
		}
	}

	#[test]
	fn what_hangs_on_one_member_waits_for_all() {
		let dir = tempfile::tempdir().unwrap();
		let mut b = held(dir.path(), 1, 1);
		go(&mut b);
		let (id, jobs) = (JobId([9; 16]), b.head.jobs.clone());
		let mut st = State::default();
		for (i, j) in jobs.iter().enumerate() {
			st.index.insert(*j, (id, i));
		}
		ends(&mut b, 0, over(At::Exited, Some(0)));
		st.batches.insert(id, b);
		let good = |st: &State| [0, 1].map(|i| st.batches[&id].went_well(i));
		let waits = |st: &State| matches!(st.gate(jobs[0], false), Gate::Waits(_));
		assert!(waits(&st) && good(&st) == [false; 2]);

		// The node of the other restarted before it began: that is a lost run, not a failure of the command.
		let b = st.batches.get_mut(&id).unwrap();
		let never = anyhow::Error::from(NotNow {
			why: "never began here".into(),
			later: true,
		});
		assert!(b.member_again(1, &never, false, "never").is_none() && b.never_began(&never));
		ends(b, 1, End::Lost("never".into()));
		assert_eq!(at(b), [(At::Waiting, 1); 2]);
		assert!(waits(&st));

		let b = st.batches.get_mut(&id).unwrap();
		take(b, 2);
		go(b);
		ends(b, 0, over(At::Exited, Some(0)));
		let note = "1 files not brought back".to_string();
		let (at, code) = (At::Exited, Some(0));
		ends(b, 1, End::Over { at, code, note });
		for told in [b.machines(), b.told_together("desktop", "1")] {
			assert!(
				told.contains("exited 0") && told.contains("rank 1: 1 files not"),
				"{told}"
			);
		}
		assert!(good(&st) == [true; 2] && matches!(st.gate(jobs[0], false), Gate::Open));
	}

	#[test]
	fn the_first_that_fails_ends_all_and_only_a_lost_one_starts_all_again() {
		let dir = tempfile::tempdir().unwrap();
		let mut b = held(dir.path(), 1, 1);
		go(&mut b);
		assert_eq!(ends(&mut b, 1, End::Lost("lost laptop".into())), [b.head.jobs[0]]);
		assert!(!b.ended(), "the other may still run");
		ends(&mut b, 0, over(At::Cancelled, None));
		assert_eq!(at(&b), [(At::Waiting, 1); 2]);
		assert!(b.items[0].note.contains("run 1") && b.items[0].note.contains("lost laptop"));

		// A daemon that starts in the middle of the next loss decides the same.
		take(&mut b, 2);
		go(&mut b);
		b.member_over(1, &End::Lost("lost laptop".into()), (None, None), false)
			.unwrap();
		let mut next = read_batch(dir.path()).unwrap().unwrap();
		next.mend().unwrap();
		assert!(
			next.ended() && next.items.iter().all(|t| t.at != At::Waiting),
			"no retry is left"
		);

		let dir = tempfile::tempdir().unwrap();
		let mut b = held(dir.path(), 1, 5);
		go(&mut b);
		assert_eq!(ends(&mut b, 1, over(At::Exited, Some(3))), [b.head.jobs[0]]);
		ends(&mut b, 0, over(At::Cancelled, None));
		assert_eq!(at(&b), [(At::Cancelled, 1), (At::Exited, 1)]);
		assert!(b.ended() && b.first_bad().unwrap().i == 1);
	}
}
