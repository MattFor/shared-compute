//! Runs this node gave up while their node was silent (DESIGN.md, Jobs, A node that went silent): each gets a `Cancel` as
//! soon as its node is heard again, also from a later daemon, and the job does not go there before the run is over.

use crate::{FrameTx, Reachable, SUBMIT_MAX_AGE_MS, lock, resume};
use sc_proto::codec::{from_cbor, to_cbor};
use sc_proto::{JobFrame, JobId, JobMsg, MAX_SKEW_MS, now_ms};
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::Notify;

/// `JobFrame.seq` of the `Cancel` of a run given up. It goes without custody: one that came late would end the job's
/// next run there. It is sent again until the node says that it has no such job.
pub const CANCEL_GIVEN_UP: u32 = u32::MAX;
/// How often a run given up is cancelled again, and how long a full lane may hold that up.
const AGAIN: Duration = Duration::from_secs(2);
/// A node away for longer ended the run itself (the most `jobs.detach_grace_s` takes, and a day).
const FORGET_MS: u64 = 8 * 24 * 3600 * 1000;

#[derive(Clone, Serialize, Deserialize)]
struct Run {
	node: String,
	/// The node answers a `Window` for a job it does not hold.
	window: bool,
	at_ms: u64,
	/// Its `Submit` may still arrive until then: that the node has no such job says nothing before.
	submit_ms: u64,
	#[serde(skip)]
	cancelled: bool,
}

#[derive(Default)]
struct State {
	runs: HashMap<JobId, Vec<Run>>,
	/// The task that sends the cancels runs.
	busy: bool,
}

pub(crate) struct GivenUp {
	dir: PathBuf,
	tx: FrameTx,
	reachable: Reachable,
	st: Mutex<State>,
	look: Notify,
}

impl GivenUp {
	pub(crate) fn new(dir: PathBuf, tx: FrameTx, reachable: Reachable) -> Self {
		Self {
			dir,
			tx,
			reachable,
			st: Mutex::default(),
			look: Notify::new(),
		}
	}

	/// Go on with what the daemon before this one gave up.
	pub(crate) fn load(self: &Arc<Self>) {
		for e in std::fs::read_dir(&self.dir).into_iter().flatten().flatten() {
			let job = e.file_name().to_string_lossy().parse::<JobId>().ok();
			let runs = resume::read(&e.path(), 64 << 10).and_then(|b| from_cbor::<Vec<Run>>(&b).ok());
			match job.zip(runs) {
				Some((job, runs)) => _ = lock(&self.st).runs.insert(job, runs),
				None => _ = std::fs::remove_file(e.path()),
			}
		}
		self.start();
	}

	/// This node waits no longer for `job` on `node`, which is known to have it when it `heard` the `Submit`.
	pub(crate) fn add(self: &Arc<Self>, job: JobId, node: &str, window: bool, heard: bool) {
		let now = now_ms();
		{
			let mut st = lock(&self.st);
			let runs = st.runs.entry(job).or_default();
			runs.retain(|r| r.node != node);
			runs.push(Run {
				node: node.into(),
				window,
				at_ms: now,
				submit_ms: if heard {
					0
				} else {
					now + SUBMIT_MAX_AGE_MS + MAX_SKEW_MS
				},
				cancelled: false,
			});
			self.write(job, runs);
		}
		self.start();
	}

	pub(crate) fn has(&self, job: JobId, node: &str) -> bool {
		lock(&self.st)
			.runs
			.get(&job)
			.is_some_and(|r| r.iter().any(|r| r.node == node))
	}

	/// `node` has no run of `job` any more.
	pub(crate) fn over(&self, job: JobId, node: &str) {
		let (mut st, now) = (lock(&self.st), now_ms());
		if let Some(runs) = st.runs.get_mut(&job) {
			runs.retain(|r| r.node != node || now < r.submit_ms);
			self.write(job, runs);
			if runs.is_empty() {
				st.runs.remove(&job);
			}
		}
	}

	/// A node is heard again.
	pub(crate) fn node_up(&self) {
		self.look.notify_one();
	}

	fn write(&self, job: JobId, runs: &[Run]) {
		let p = self.dir.join(job.to_string());
		if runs.is_empty() {
			let _ = std::fs::remove_file(p);
		} else if let Err(e) = to_cbor(&runs).and_then(|b| resume::put(&p, &b)) {
			tracing::warn!("job {}: a restart forgets to cancel its lost run: {e:#}", job.short());
		}
	}

	fn start(self: &Arc<Self>) {
		let mut st = lock(&self.st);
		if !st.runs.is_empty() && !std::mem::replace(&mut st.busy, true) {
			tokio::spawn(self.clone().cancel_all());
		}
	}

	async fn cancel_all(self: Arc<Self>) {
		loop {
			let all: Vec<(JobId, Run)> = {
				let mut st = lock(&self.st);
				if st.runs.is_empty() {
					st.busy = false;
					return;
				}
				let runs = st.runs.iter();
				runs.flat_map(|(job, r)| r.iter().map(|r| (*job, r.clone()))).collect()
			};
			let mut stuck = HashSet::new();
			for (job, r) in all {
				if now_ms().saturating_sub(r.at_ms) > FORGET_MS {
					self.over(job, &r.node);
				} else if stuck.contains(&r.node) || !(self.reachable)(&r.node) {
				} else if r.cancelled && !r.window {
					// An older node does not say whether it still has the job: it had its time.
					self.over(job, &r.node);
				} else if tokio::time::timeout(AGAIN, self.cancel(job, &r)).await.is_err() {
					stuck.insert(r.node);
				}
			}
			tokio::select! {
				() = self.look.notified() => {}
				() = tokio::time::sleep(AGAIN) => {}
			}
		}
	}

	async fn cancel(&self, job: JobId, r: &Run) {
		let send = async |seq, msg| _ = self.tx.send((r.node.clone(), JobFrame { job, seq, msg })).await;
		send(CANCEL_GIVEN_UP, JobMsg::Cancel).await;
		if r.window {
			send(0, JobMsg::Window { taken: 0, sent: None }).await;
		}
		if let Some(x) = lock(&self.st).runs.get_mut(&job)
			&& let Some(x) = x.iter_mut().find(|x| x.node == r.node)
		{
			x.cancelled = true;
		}
	}
}
