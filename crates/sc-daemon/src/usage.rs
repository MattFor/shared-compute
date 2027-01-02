//! Who used how much (DESIGN.md, Usage): the ledger's thread, what this node's own jobs add to it, and the
//! reports of the other own nodes.

use crate::node::{Node, lock};
use sc_proto::api::ApiResponse;
use sc_proto::codec::from_cbor;
use sc_proto::usage::{Spent, UsageBy, UsageMsg, UsageReport, Used};
use sc_proto::{FEATURE_USAGE, SessionAddr, kind, now_ms};
use sc_store::usage::{Ledger, kept_since};
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{Receiver, RecvTimeoutError, SyncSender, sync_channel};
use std::sync::{Arc, Mutex, Weak};
use std::time::{Duration, Instant};
use tokio::sync::oneshot;
use tracing::{debug, warn};

/// How long the jobs of an array add up before their line is written.
const ARRAY: Duration = Duration::from_secs(60);
/// How long another node has to answer.
const ANSWER: Duration = Duration::from_secs(5);
const HOUR: Duration = Duration::from_secs(3600);

pub(crate) enum Work {
	Add(Spent),
	Report(UsageBy, u64, oneshot::Sender<UsageReport>),
	/// Write what is left: the daemon stops.
	Stop(oneshot::Sender<()>),
}

/// The way to the ledger's thread. Nobody waits for it: a job's end is dropped when its queue is full.
pub(crate) struct Usage {
	tx: SyncSender<Work>,
	lost: AtomicBool,
	/// Reports asked of other nodes, by the id of the question.
	asked: Mutex<HashMap<u64, (String, oneshot::Sender<UsageReport>)>>,
}

impl Usage {
	pub fn new() -> (Arc<Self>, Receiver<Work>) {
		let (tx, rx) = sync_channel(4096);
		let u = Self {
			tx,
			lost: false.into(),
			asked: Default::default(),
		};
		(Arc::new(u), rx)
	}

	pub fn add(&self, s: Spent) {
		if self.tx.try_send(Work::Add(s)).is_err() && !self.lost.swap(true, Ordering::Relaxed) {
			warn!("usage: the ledger does not keep up, some jobs are not in it");
		}
	}

	async fn report(&self, by: UsageBy, since_ms: u64) -> Option<UsageReport> {
		let (tx, rx) = oneshot::channel();
		self.tx.try_send(Work::Report(by, since_ms, tx)).ok()?;
		rx.await.ok()
	}

	pub async fn stop(&self) {
		let (tx, rx) = oneshot::channel();
		if self.tx.try_send(Work::Stop(tx)).is_ok() {
			let _ = tokio::time::timeout(Duration::from_secs(1), rx).await;
		}
	}
}

/// The ledger's thread. A failure to write costs the line, never the job.
pub(crate) fn worker(node: &Weak<Node>, rx: &Receiver<Work>) {
	let Some((mut ledger, me)) = node.upgrade().map(|n| (Ledger::new(n.paths.usage()), n.me.clone())) else {
		return;
	};
	let (mut trimmed, mut flushed, mut failed) = (None::<Instant>, Instant::now(), false);
	loop {
		let work = rx.recv_timeout(ARRAY);
		let Some(n) = node.upgrade() else { return };
		let days = n.cfg().jobs.usage_days;
		drop(n);
		let mut done = Ok(());
		match work {
			Ok(Work::Add(s)) if days > 0 => done = ledger.add(s),
			Ok(Work::Add(_)) | Err(RecvTimeoutError::Timeout) => {}
			Ok(Work::Report(by, since_ms, tx)) => {
				let since_ms = since_ms.max(kept_since(now_ms(), days));
				if let Ok(r) = sc_config::fault::caught_in(|| ledger.report(&me, by, since_ms)) {
					let _ = tx.send(r);
				}
			}
			Ok(Work::Stop(tx)) => {
				if let Err(e) = ledger.flush() {
					warn!("usage: cannot write the ledger: {e}");
				}
				let _ = tx.send(());
				return;
			}
			Err(RecvTimeoutError::Disconnected) => return,
		}
		if flushed.elapsed() >= ARRAY {
			flushed = Instant::now();
			done = done.and(ledger.flush());
		}
		if trimmed.is_none_or(|t| t.elapsed() >= HOUR) {
			trimmed = Some(Instant::now());
			done = done.and(ledger.trim(kept_since(now_ms(), days)));
		}
		match done {
			Ok(()) => failed = false,
			// Once: a full disk may last.
			Err(e) if !std::mem::replace(&mut failed, true) => warn!("usage: cannot write the ledger: {e}"),
			Err(_) => {}
		}
	}
}

/// A job this node asked for that ended.
pub(crate) struct Asked<'a> {
	/// The node that ran it.
	pub on: &'a str,
	pub session: Option<&'a SessionAddr>,
	pub command: String,
	pub array: bool,
	pub used: Used,
}

/// Keep `a`; when it ran on this node itself, which its executor does not see, as run here too.
pub(crate) fn asked(node: &Node, a: Asked<'_>) {
	if a.on.is_empty() {
		return;
	}
	let group = node.nodes().into_iter().find(|n| n.info.name == a.on);
	let s = Spent {
		at_ms: now_ms(),
		ran: false,
		node: a.on.into(),
		group: group.and_then(|n| n.group),
		session: a.session.map(|s| format!("{}:{}", s.agent, s.id)),
		command: sc_config::text::one_line(&a.command, 90),
		array: a.array,
		used: a.used,
	};
	if a.on == node.me {
		node.usage.add(Spent { ran: true, ..s.clone() });
	}
	node.usage.add(s);
}

/// `Usage`: this node's report and, with `all`, that of every other own node that is online.
pub(crate) async fn reports(node: &Arc<Node>, by: UsageBy, since_ms: u64, all: bool) -> ApiResponse {
	let Some(own) = node.usage.report(by, since_ms).await else {
		return ApiResponse::Error {
			message: "the ledger of jobs is busy: try again".into(),
		};
	};
	let (mut reports, mut silent, mut waits) = (vec![own], Vec::new(), Vec::new());
	let others = node.nodes().into_iter().filter(|n| all && n.online);
	for n in others.filter(|n| n.group.is_none() && n.info.name != node.me) {
		let name = n.info.name;
		if !n.info.features.iter().any(|f| f == FEATURE_USAGE) {
			silent.push(name);
			continue;
		}
		let (id, (tx, rx)) = (rand_id(), oneshot::channel());
		lock(&node.usage.asked).insert(id, (name.clone(), tx));
		node.send_bg(&name, kind::USAGE, &UsageMsg::Ask { id, by, since_ms }, false);
		waits.push((id, name, rx));
	}
	let until = tokio::time::Instant::now() + ANSWER;
	for (id, name, rx) in waits {
		match tokio::time::timeout_at(until, rx).await {
			Ok(Ok(r)) => reports.push(r),
			_ => silent.push(name),
		}
		lock(&node.usage.asked).remove(&id);
	}
	ApiResponse::Usage { reports, silent }
}

fn rand_id() -> u64 {
	u64::from_le_bytes(sc_proto::MsgId::random().0[..8].try_into().unwrap_or_default())
}

/// A `USAGE` body from `from`. Only a peer of the config outside groups learns something here: no group's member, not
/// even about its own jobs, and no node that another one introduced.
pub(crate) fn deliver(node: &Arc<Node>, from: &str, group: Option<&str>, body: &[u8]) {
	if group.is_some() || node.cfg().peer(from).is_none() {
		return debug!(from = %from, "refused a usage report: only for own nodes");
	}
	match from_cbor::<UsageMsg>(body) {
		Ok(UsageMsg::Ask { id, by, since_ms }) => {
			let minute = Duration::from_secs(60);
			if !node.quotas.take(from, "usage", minute, (60, u64::MAX), 0) {
				return;
			}
			let (node, from) = (node.clone(), from.to_string());
			tokio::spawn(async move {
				if let Some(report) = node.usage.report(by, since_ms).await {
					node.send_bg(&from, kind::USAGE, &UsageMsg::Report { id, report }, false);
				}
			});
		}
		Ok(UsageMsg::Report { id, mut report }) => {
			let mut asked = lock(&node.usage.asked);
			if asked.get(&id).is_some_and(|(who, _)| who == from)
				&& let Some((who, tx)) = asked.remove(&id)
			{
				report.node = who;
				let _ = tx.send(report);
			}
		}
		Err(e) => debug!(from = %from, "unreadable usage: {e}"),
	}
}
