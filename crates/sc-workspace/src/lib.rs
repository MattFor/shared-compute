//! Workspaces (DESIGN.md, Workspaces): one project's folder on several own nodes. A status says how two folders
//! differ, a pass brings them in step once, a mirror repeats passes. Content hashes and the last common state
//! decide, a pass never loses work, and only a person starts a pass or makes a mirror.
//!
//! The daemon decides who may (the `workspace` right) and carries frames: outgoing ones go into a [`FrameTx`].
//! Incoming answers for passes this node opened go to [`Workspaces::answer`] at once; requests go to
//! [`Workspaces::deliver`] on a blocking thread, since serving reads and writes files.

use anyhow::{Result, bail};
use sc_config::{Config, Paths, Permission};
use sc_proto::api::NodeStatus;
use sc_proto::{MsgId, WorkspaceFrame, WsMsg, WsReport};
use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};
use tokio::sync::mpsc;

pub mod disk;
pub mod engine;
pub mod hint;
mod mirror;
mod pass;
pub mod root;
mod serve;
pub mod store;
#[cfg(test)]
mod tests;

pub use engine::{Base, Files, Op, Plan, base_after, cap, conflict_name, is_conflict_copy, plan};
pub use pass::{Mode, Request};
pub use root::Folder;

/// Outgoing frames: `(destination node, frame)`.
pub type FrameTx = sc_proto::lanes::FrameTx<WorkspaceFrame>;

/// Where the far node's answers for a pass this node opened go, bounded by the bytes they hold: they never wait,
/// so serving and answers cannot block each other.
#[derive(Clone)]
struct Answers {
	tx: mpsc::UnboundedSender<(usize, WsMsg)>,
	held: Arc<AtomicUsize>,
	/// Past this the pass ends: [`ANSWER_BYTES`] plus the files asked for now.
	max: Arc<AtomicUsize>,
}

/// What the far node's answers for one pass may hold here, besides the files this node asked for, before the pass
/// ends.
const ANSWER_BYTES: usize = if cfg!(test) { 1 << 20 } else { 64 << 20 };

/// The receiving half of [`Answers`].
struct AnswerRx {
	rx: mpsc::UnboundedReceiver<(usize, WsMsg)>,
	held: Arc<AtomicUsize>,
	max: Arc<AtomicUsize>,
}

fn answers() -> (Answers, AnswerRx) {
	let (tx, rx) = mpsc::unbounded_channel();
	let (held, max) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(ANSWER_BYTES)));
	let a = Answers {
		tx,
		held: held.clone(),
		max: max.clone(),
	};
	(a, AnswerRx { rx, held, max })
}

impl AnswerRx {
	/// Allow `bytes` of asked-for files on top of [`ANSWER_BYTES`].
	fn asked(&self, bytes: u64) {
		let b = usize::try_from(bytes).unwrap_or(usize::MAX);
		self.max.store(ANSWER_BYTES.saturating_add(b), Ordering::Relaxed);
	}

	/// The next answer; an error when the far node stays silent for [`IDLE`] or the pass ended.
	async fn recv(&mut self) -> Result<WsMsg> {
		let (w, m) = tokio::time::timeout(IDLE, self.rx.recv())
			.await
			.map_err(|_| anyhow::anyhow!("the far node stopped answering"))?
			.ok_or_else(|| anyhow::anyhow!("the pass ended (the far node sent more than this node holds at once)"))?;
		self.held.fetch_sub(w, Ordering::Relaxed);
		Ok(m)
	}
}

/// What a frame holds, for [`ANSWER_BYTES`].
fn weight(m: &WsMsg) -> usize {
	256 + match m {
		WsMsg::Blob { data, .. } => data.len(),
		WsMsg::Files { files, .. } | WsMsg::FilesPart { files } => files.len() * 128,
		_ => 0,
	}
}

/// Whether a job of this node runs from a folder inside or above a root (its results land there).
pub type JobBusy = Arc<dyn Fn(&Path) -> bool + Send + Sync>;

/// Passes a node serves at once.
pub const SERVED_MAX: usize = 4;
/// `Open`s a node takes from one peer a minute.
pub const OPENS_PER_MINUTE: u32 = 30;
/// A pass silent this long ends, on either side.
pub const IDLE: Duration = Duration::from_secs(60);
/// Paths one `Get` names at most.
pub const GET_MAX: usize = 1000;

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
	m.lock().unwrap_or_else(|e| e.into_inner())
}

/// This node's workspace passes, both the ones it opened and the ones it serves.
pub struct Workspaces {
	me: String,
	paths: Paths,
	tx: FrameTx,
	/// Passes this node opened: the peer, and where that peer's answers go.
	opened: Mutex<HashMap<MsgId, (String, Answers)>>,
	served: Mutex<HashMap<MsgId, serve::Served>>,
	/// Roots a pass holds here, on either side.
	busy: Arc<Mutex<HashSet<PathBuf>>>,
	/// `Open`s from each peer in its current minute.
	opens: Mutex<HashMap<String, (Instant, u32)>>,
	jobs: Mutex<Option<JobBusy>>,
	/// The home folder far paths are taken from; `None`: this user's.
	home: Option<PathBuf>,
	/// The hint state of each session.
	pub hints: hint::Sessions,
	/// Held while the kept mirrors change.
	mirrors_lock: Mutex<()>,
	/// Peers that came up since the last mirror tick.
	came_up: Mutex<Vec<String>>,
}

/// A root held for one pass; let go when dropped.
pub struct Hold {
	busy: Arc<Mutex<HashSet<PathBuf>>>,
	root: PathBuf,
}

impl Drop for Hold {
	fn drop(&mut self) {
		lock(&self.busy).remove(&self.root);
	}
}

impl Workspaces {
	/// One per daemon.
	pub fn new(me: &str, paths: Paths, tx: impl Into<FrameTx>) -> Self {
		Self {
			me: me.into(),
			paths,
			tx: tx.into(),
			opened: Mutex::default(),
			served: Mutex::default(),
			busy: Arc::default(),
			opens: Mutex::default(),
			jobs: Mutex::default(),
			home: None,
			hints: hint::Sessions::default(),
			mirrors_lock: Mutex::default(),
			came_up: Mutex::default(),
		}
	}

	/// The real home folder far paths are taken from.
	fn home(&self) -> Result<PathBuf> {
		match &self.home {
			Some(h) => Ok(h.clone()),
			None => root::home(),
		}
	}

	/// How passes learn which roots this node's jobs write into (until this is called, none).
	pub fn set_jobs(&self, f: JobBusy) {
		*lock(&self.jobs) = Some(f);
	}

	/// Whether a pass holds `root` now, or a job of this node runs from a folder inside or above it.
	pub fn busy(&self, root: &Path) -> bool {
		lock(&self.busy).contains(root) || self.job_busy(root)
	}

	fn job_busy(&self, root: &Path) -> bool {
		lock(&self.jobs).clone().is_some_and(|f| f(root))
	}

	/// Hold `root` for a pass: refused while another pass holds it, or a job of this node runs from a folder inside
	/// or above it.
	pub fn hold(&self, root: &Path) -> Result<Hold> {
		let mut busy = lock(&self.busy);
		if self.job_busy(root) {
			bail!(
				"a job of this node runs from {}: its results would land during the pass, so wait until it ends",
				root.display()
			)
		}
		if !busy.insert(root.to_path_buf()) {
			bail!("another pass holds {} now: try again when it ends", root.display())
		}
		Ok(Hold {
			busy: self.busy.clone(),
			root: root.to_path_buf(),
		})
	}

	/// Begin a job under the pass lock; `begin` registers its root before a pass can take it.
	pub fn start_job(&self, root: &Path, begin: impl FnOnce()) -> bool {
		let busy = lock(&self.busy);
		// A job without a folder (an empty root) writes nowhere: every path starts with the empty path.
		if root.is_absolute() && busy.iter().any(|held| overlaps(held, root)) {
			return false;
		}
		begin();
		true
	}

	/// The project folder of `cwd` here, when a pass may touch it.
	pub fn folder(&self, cfg: &Config, cwd: &str) -> Result<Folder> {
		let f = self.unlisted(cfg, cwd)?;
		root::listed(&f.root, &self.home()?, &cfg.workspace.folders, &self.me)?;
		Ok(f)
	}

	/// The project folder of `cwd` here, in the folder list or not.
	pub(crate) fn unlisted(&self, cfg: &Config, cwd: &str) -> Result<Folder> {
		let p = Path::new(cwd);
		if !p.is_absolute() {
			bail!("{cwd:?} is not an absolute path: give the project's folder")
		}
		root::local(p, &self.home()?, &root::own_dirs(&self.paths, cfg))
	}

	/// `WorkspaceStatus` and `WorkspaceSync`: one report for `node`, or for each peer this node may open passes with.
	pub async fn ask(
		&self,
		cfg: &Config,
		nodes: &[NodeStatus],
		cwd: &str,
		node: Option<&str>,
		mode: Mode,
	) -> Result<Vec<WsReport>> {
		let folder = self.folder(cfg, cwd)?;
		let peers = match node {
			Some(n) => match why_not(&self.me, cfg, nodes, n) {
				Some(why) => bail!("{why}"),
				None => vec![n.to_string()],
			},
			None => peers(&self.me, cfg, nodes),
		};
		let mut out = Vec::new();
		for peer in peers {
			out.push(self.pass(cfg, &self.request(&folder, &peer, mode)).await);
		}
		Ok(out)
	}

	/// A pass with `peer` on `folder`: where this folder's mirror with `peer` points, if it has one.
	fn request(&self, folder: &Folder, peer: &str, mode: Mode) -> Request {
		let root = folder.root.display().to_string();
		let m = self.mirrors().into_iter().find(|m| m.node == peer && m.root == root);
		Request {
			peer: peer.into(),
			far: m.as_ref().map_or_else(|| folder.rel.clone(), |m| m.far.clone()),
			folder: folder.clone(),
			one_way: m.is_some_and(|m| m.one_way),
			mode,
		}
	}

	/// A frame from `from`, the origin of its signed envelope: an answer for a pass this node opened goes to it
	/// at once (`None`); anything else comes back for [`Workspaces::deliver`]. Never waits.
	pub fn answer(&self, from: &str, f: WorkspaceFrame) -> Option<WorkspaceFrame> {
		let mut opened = lock(&self.opened);
		let Some((peer, a)) = opened.get(&f.pass) else {
			return Some(f);
		};
		// An answer counts only from the node the pass was opened with.
		if peer == from {
			let w = weight(&f.msg);
			let max = a.max.load(Ordering::Relaxed);
			if a.held.fetch_add(w, Ordering::Relaxed) + w > max || a.tx.send((w, f.msg)).is_err() {
				a.held.fetch_sub(w, Ordering::Relaxed);
				// Its receiver then ends the pass.
				opened.remove(&f.pass);
			}
		}
		None
	}

	/// A request from `from`, the origin of its signed envelope (an answer goes to its pass, as in
	/// [`Workspaces::answer`]). `may`: the daemon found that `from` has the `workspace` right here. Runs on a
	/// blocking thread: it reads and writes files.
	pub fn deliver(&self, cfg: &Config, from: &str, f: WorkspaceFrame, may: bool) {
		if let Some(f) = self.answer(from, f) {
			self.serve(cfg, from, f.pass, f.msg, may);
		}
	}

	/// Send one frame from a blocking thread.
	fn send_blocking(&self, to: &str, pass: MsgId, msg: WsMsg) {
		let _ = self.tx.blocking_send((to.to_string(), WorkspaceFrame { pass, msg }));
	}

	/// Drop served passes silent for [`IDLE`] (their temporary files go with them).
	pub fn tidy(&self) {
		lock(&self.served).retain(|_, s| s.last.elapsed() < IDLE);
	}

	/// Whether `from` may open one more pass this minute.
	fn take_open(&self, from: &str) -> bool {
		let mut m = lock(&self.opens);
		let w = m.entry(from.to_string()).or_insert((Instant::now(), 0));
		if w.0.elapsed() >= Duration::from_secs(60) {
			*w = (Instant::now(), 0);
		}
		w.1 += 1;
		w.1 <= OPENS_PER_MINUTE
	}
}

fn overlaps(a: &Path, b: &Path) -> bool {
	a.starts_with(b) || b.starts_with(a)
}

/// Whether this node shares workspaces with `peer` by its config: a config peer outside groups, not sandboxed,
/// whose `allow` has `workspace` (DESIGN.md, Workspaces, Who may).
pub fn shares(cfg: &Config, peer: &str) -> bool {
	cfg.peer(peer)
		.is_some_and(|p| p.group.is_none() && !p.sandbox && p.may(Permission::Workspace))
}

/// `NodeInfo.workspace_from`: the peers this node serves workspaces to.
pub fn workspace_from(cfg: &Config) -> Vec<String> {
	cfg.peers
		.iter()
		.filter(|p| shares(cfg, &p.name))
		.map(|p| p.name.clone())
		.collect()
}

/// Why this node opens no pass with `peer` now; `None` when it may. Kind 12 goes only to a node whose
/// `workspace_from` names this node, so a node one version older never gets it.
pub fn why_not(me: &str, cfg: &Config, nodes: &[NodeStatus], peer: &str) -> Option<String> {
	if !sc_config::is_name(peer) || peer == me {
		return Some(format!("{peer:?} is not another node's name"));
	}
	if !shares(cfg, peer) {
		return Some(format!(
			"{me} does not share workspaces with {peer}: on {me} run: shared-compute peer allow {peer} +workspace"
		));
	}
	match nodes.iter().find(|n| n.info.name == peer) {
		Some(n) if n.hops.is_some_and(|h| h > 0) && n.online => {
			if n.info.workspace_from.iter().any(|x| x == me) {
				None
			} else {
				Some(format!(
					"{peer} does not share workspaces with {me}: on {peer} run: shared-compute peer allow {me} +workspace (or update {peer})"
				))
			}
		}
		_ => Some(format!("{peer} is offline")),
	}
}

/// The peers this node may open passes with now.
pub fn peers(me: &str, cfg: &Config, nodes: &[NodeStatus]) -> Vec<String> {
	nodes
		.iter()
		.map(|n| n.info.name.clone())
		.filter(|n| why_not(me, cfg, nodes, n).is_none())
		.collect()
}

/// This node's clock as `YYYYMMDD-HHMMSS` (UTC), for conflict copies and bins.
pub fn stamp() -> String {
	jiff::Timestamp::now().strftime("%Y%m%d-%H%M%S").to_string()
}
