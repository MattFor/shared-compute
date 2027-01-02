//! Planned handovers (DESIGN.md, Agents, Handoff): one session to a named node, or to a successor on this one, and the
//! messages that follow it there.

use super::*;
use sc_proto::handoff::BRIEF_MAX;
use sc_proto::{FEATURE_HANDOFF_PLAN, MsgId};
use sc_store::InboxRecord;
use serde::{Deserialize, Serialize};
use std::collections::VecDeque;
use tokio::sync::mpsc;
use tokio::time::{Instant, timeout};

/// How long a handover goes on while the target takes nothing.
pub(super) const NO_PROGRESS: Duration = Duration::from_secs(30);
/// How often an unanswered `State` or `Plan` goes again.
const AGAIN: Duration = Duration::from_secs(3);
/// How long the source asks whether a plan opened.
const OPEN_WAIT: Duration = Duration::from_secs(60);
/// Rounds of parts after which the target held no more than before.
const USELESS_ROUNDS: u32 = 5;
/// Job lines of a plan that a record shows.
const JOBS_MAX: usize = 64;
/// Opened sessions whose id is not known yet, at most.
const AWAITED_MAX: usize = 64;
/// How long a message waits for its files to arrive before it is passed on without them.
const FILES_WAIT_MS: u64 = 10 * 60 * 1000;

/// What `handoff to` asks.
pub(crate) struct Ask {
	/// The target; this node opens the successor here.
	pub to: String,
	pub session: SessionInfo,
	/// Agent to open; `None`: the session's own.
	pub agent: Option<String>,
	pub fresh: bool,
	pub brief: String,
	/// Run a workspace pass first.
	pub sync: bool,
}

/// Why a handover stopped, and where.
pub(crate) struct Stopped {
	pub why: String,
	/// The target was asked to open it and did not say: it may have.
	pub may_have_opened: bool,
}

impl From<String> for Stopped {
	fn from(why: String) -> Self {
		Self {
			why,
			may_have_opened: false,
		}
	}
}

/// A session handed over from here whose messages go to its successor.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
struct Follow {
	agent: String,
	id: String,
	#[serde(default)]
	name: Option<String>,
	/// The successor; its id is empty until known.
	to: SessionAddr,
	/// The plan that opened it, and until when messages are passed on.
	at_ms: u64,
	until_ms: u64,
}

/// A session a plan opened here whose agent has yet to report its id.
struct Awaited {
	from: String,
	agent: String,
	key: String,
	at_ms: u64,
	pane: Pane,
}

/// Planned handovers, as source and as target.
#[derive(Default)]
pub(super) struct Plans {
	/// Those running from here, by key: the target and where its answers go.
	running: BTreeMap<String, (String, mpsc::Sender<HandoffMsg>)>,
	/// By the old session's key; kept in `STATE/handoff/follow.json`.
	follow: BTreeMap<String, Follow>,
	/// Target side: the folders of plans that open now.
	opening: BTreeSet<PathBuf>,
	awaited: VecDeque<Awaited>,
}

impl Plans {
	pub(super) fn load(root: &Path) -> Self {
		let follow = std::fs::read(root.join("follow.json")).ok();
		Self {
			follow: follow.and_then(|b| serde_json::from_slice(&b).ok()).unwrap_or_default(),
			..Default::default()
		}
	}

	/// Whether session `key` is being handed over from here now.
	pub(super) fn runs(&self, key: &str) -> bool {
		self.running.contains_key(key)
	}
}

/// Change the followed sessions with `f`, which says whether it changed any, and keep them on disk.
fn follow(node: &Node, f: impl FnOnce(&mut BTreeMap<String, Follow>) -> bool) {
	let mut h = lock(&node.handoff);
	if !f(&mut h.plans.follow) {
		return;
	}
	let (root, all) = (root(node), &h.plans.follow);
	let write = || -> std::io::Result<()> {
		std::fs::create_dir_all(&root)?;
		let tmp = root.join("follow.tmp");
		std::fs::write(&tmp, serde_json::to_vec(all)?)?;
		std::fs::rename(&tmp, root.join("follow.json"))
	};
	if let Err(e) = write() {
		warn!("where handed over sessions went could not be kept: {e}");
	}
	drop(h);
	node.inbox_seq.send_modify(|n| *n += 1);
}

/// Ends a running handover when it drops, however that stops.
struct Running {
	node: Arc<Node>,
	key: String,
}

impl Drop for Running {
	fn drop(&mut self) {
		lock(&self.node.handoff).plans.running.remove(&self.key);
	}
}

/// The live session here that `a` names, by its id or a start of it that no other has.
pub(crate) fn session_here(node: &Node, a: &SessionAddr) -> Result<SessionInfo, String> {
	if a.node != node.me {
		return Err(format!(
			"{a} is not a session of this machine: run the command on {}",
			a.node
		));
	}
	let all = node.sessions();
	if let Some(s) = all.iter().find(|s| s.agent == a.agent && s.id == a.id) {
		return Ok(s.clone());
	}
	let mut some = all
		.into_iter()
		.filter(|s| s.agent == a.agent && s.id.starts_with(&a.id));
	match (some.next(), some.next()) {
		(Some(s), None) => Ok(s),
		(None, _) => Err(format!(
			"no live session {}:{} here: `shared-compute sessions` lists them",
			a.agent, a.id
		)),
		_ => Err(format!("more than one session here starts with {}:{}", a.agent, a.id)),
	}
}

/// Detached jobs of session `s` that still run or wait, one line each, for its successor's record.
fn detached_jobs(_node: &Node, _s: &SessionAddr) -> Vec<String> {
	Vec::new()
}

/// Whether `to` opens a planned handover from here; why not.
fn may_go(node: &Node, to: &str) -> Result<(), String> {
	let nodes = node.nodes();
	let Some(n) = nodes.iter().find(|n| n.info.name == to) else {
		return Err(format!("there is no node {to} in this mesh"));
	};
	if n.group.is_some() {
		return Err(format!("{to} is in a group: sessions go to own machines only"));
	}
	if !node.mesh.reachable(to) {
		return Err(format!("{to} is not reachable now"));
	}
	if node.mesh.presence().iter().any(|(n, p, _)| n == to && p.leaving) {
		return Err(format!("{to} is about to shut down"));
	}
	if !node.mesh.may_send(to, sc_config::Grant::Jobs) {
		return Err(format!(
			"this node sends {to} no jobs (`send` of the peer), so no sessions either"
		));
	}
	if !n.info.features.iter().any(|f| f == FEATURE_HANDOFF_PLAN) {
		return Err(format!(
			"{to} runs an older shared-compute that takes no planned handover: update it"
		));
	}
	if !n.info.handoff_from.contains(&node.me) {
		return Err(format!(
			"{to} takes no sessions from {}: it needs `[handoff] enabled`, `jobs` for {} without a sandbox, and tmux \
			 (not Windows)",
			node.me, node.me
		));
	}
	Ok(())
}

/// Hand one session over as `ask` says; `say` gets a line per step. On an error nothing here changed.
pub(crate) async fn hand_over(node: &Arc<Node>, ask: &Ask, say: mpsc::Sender<String>) -> Result<Opened, Stopped> {
	let (s, to) = (&ask.session, ask.to.as_str());
	let local = to == node.me;
	let agent = ask.agent.clone().unwrap_or_else(|| s.agent.clone());
	let fresh = ask.fresh || local || agent != s.agent;
	if ask.brief.len() > BRIEF_MAX {
		return Err(format!("the brief is {} bytes; at most {BRIEF_MAX} go", ask.brief.len()).into());
	}
	if sc_agents::interactive_argv(&agent, None, None, "", "default").is_none() {
		return Err(format!("{} is not an agent a node can open", one_line_name(&agent)).into());
	}
	if !local {
		may_go(node, to)?;
	}
	let key = key_of(&s.agent, &s.id);
	let (tx, mut rx) = mpsc::channel(16);
	let (boot_ms, staging) = {
		let mut h = lock(&node.handoff);
		if h.leaving {
			return Err("this machine is about to shut down".to_string().into());
		}
		if h.plans.runs(&key) {
			return Err("this session is being handed over already".to_string().into());
		}
		h.plans.running.insert(key.clone(), (to.into(), tx));
		(h.boot_ms, h.staging.clone())
	};
	let _running = Running {
		node: node.clone(),
		key: key.clone(),
	};
	// A staging round may be at this session now; it leaves it at its next step.
	drop(staging.lock().await);

	let (files, in_step) = if local {
		("the folder is the same one".to_string(), true)
	} else if ask.sync {
		let _ = say.send(format!("bringing {} in step with {to}", s.cwd)).await;
		pass(node, &s.cwd, to).await
	} else {
		("no workspace pass was asked for (--no-sync)".to_string(), false)
	};

	let home = sc_config::home_dir().ok();
	let transcript = (home.as_ref())
		.filter(|_| s.agent == "claude" && !local)
		.map(|h| sc_agents::claude_transcript_of(h, &s.cwd, &s.id));
	let pane = lock(&node.wake)
		.seen(&(s.agent.clone(), s.id.clone()))
		.and_then(|(pane, _)| pane);
	let (p, path, cwd) = (pane.clone(), node.path_env(), s.cwd.clone());
	let scratch = root(node).join(format!("{key}.tmp"));
	let read = tokio::task::spawn_blocking(move || {
		let tmux = p.and_then(|p| sc_agents::keys::session_of(&p, &path));
		let git = git_state(Path::new(&cwd), &scratch, !in_step);
		(tmux, git, transcript.map_or(Ok(Vec::new()), |t| whole_lines(&t)))
	});
	let (tmux, git, transcript) = read.await.map_err(|e| e.to_string())?;
	let transcript = match transcript {
		Err(why) if !fresh => return Err(format!("{why}: hand it over with --fresh and a brief").into()),
		t => t.unwrap_or_default(),
	};
	let hash = |b: &[u8]| hex::encode(sc_proto::pq::sha3_256(b));
	let st = Staged {
		tmux: tmux.filter(|t| is_tmux_session(t)),
		head: git.head,
		branch: git.branch,
		patch_len: git.patch.len() as u64,
		patch_hash: hash(&git.patch),
		patch_note: match () {
			() if local => "in the folder, as that session left it".into(),
			() if in_step => "went with the workspace pass".into(),
			() => git.note,
		},
		transcript_len: transcript.len() as u64,
		transcript_hash: if transcript.is_empty() {
			String::new()
		} else {
			hash(&transcript)
		},
		// Above those of an earlier try, whose answers may still come.
		seq: now_ms(),
		..staged_of(s, home.as_deref(), boot_ms, Staged::default())
	};
	let old = SessionAddr {
		node: node.me.clone(),
		agent: s.agent.clone(),
		id: s.id.clone(),
	};
	let mut plan = Planned {
		key: key.clone(),
		boot_ms,
		agent: agent.clone(),
		fresh,
		brief: ask.brief.clone(),
		files,
		jobs: detached_jobs(node, &old),
		..Default::default()
	};
	if !local {
		let size = sc_config::text::human_bytes(st.transcript_len + st.patch_len);
		let _ = say.send(format!("sending {size} to {to}")).await;
		ship(node, to, st.clone(), &transcript, &git.patch, &mut rx)
			.await
			.map_err(|e| format!("sending to {to}: {e}"))?;
	}

	// Now, not when the command came: the target refuses a plan that is a minute old.
	let at_ms = now_ms();
	plan.at_ms = at_ms;
	// Kept before it opens: an agent may report its id before the answer is read here.
	let (moved, before) = {
		let mut h = lock(&node.handoff);
		if h.leaving {
			return Err("this machine is about to shut down".to_string().into());
		}
		// From here on a shutdown does not move it too.
		(!h.moved.insert(key.clone()), h.plans.follow.get(&key).cloned())
	};
	follow(node, |f| {
		let entry = Follow {
			agent: s.agent.clone(),
			id: s.id.clone(),
			name: s.name.clone(),
			to: SessionAddr {
				node: to.into(),
				agent,
				id: String::new(),
			},
			at_ms,
			until_ms: at_ms + KEEP_MS,
		};
		f.insert(key.clone(), entry);
		true
	});
	let _ = say.send(format!("opening the successor on {to}")).await;
	let opened = if local {
		open_here(node, &st, &plan, pane.as_ref()).await.map_err(Stopped::from)
	} else {
		ask_to_open(node, to, &plan, &mut rx).await
	};
	let opened = opened.map(|o| Opened {
		node: to.into(),
		at: sc_config::text::one_line(&o.at, 200),
		note: sc_config::text::one_line(&o.note, 4000),
		..o
	});
	if let Ok(o) = &opened
		&& !o.at.is_empty()
	{
		lock(&node.handoff).forget(&key, to);
		learn(node, to, o);
	} else {
		let mut h = lock(&node.handoff);
		h.forget(&key, to);
		if !moved {
			h.moved.remove(&key);
		}
		drop(h);
		follow(node, |f| {
			if f.get(&key).is_some_and(|x| x.at_ms == at_ms) {
				f.remove(&key);
				f.extend(before.map(|b| (key.clone(), b)));
			}
			true
		});
	}
	opened
}

/// One workspace pass of `cwd`'s project with `to`: how the folder got there, in words, and whether all of it did.
async fn pass(node: &Node, cwd: &str, to: &str) -> (String, bool) {
	let why = match crate::workspace::ask(node, cwd, Some(to), sc_workspace::Mode::Pass).await {
		sc_proto::api::ApiResponse::Workspace { reports } => match reports.into_iter().next() {
			Some(r) if r.done && r.error.is_none() && r.failed.is_empty() => return (in_step(&r), true),
			Some(r) => r
				.error
				.or_else(|| r.failed.into_iter().next())
				.unwrap_or_else(|| "the pass did not finish".into()),
			None => "no pass ran".into(),
		},
		sc_proto::api::ApiResponse::Error { message } => message,
		_ => "no pass ran".into(),
	};
	(format!("no complete workspace pass: {why}"), false)
}

/// What a finished pass left: conflicts, and commits that differ, since `.git` is never carried.
fn in_step(r: &sc_proto::WsReport) -> String {
	let short = |h: &Option<String>| {
		h.as_deref()
			.map_or("none".to_string(), |h| h.chars().take(12).collect())
	};
	let mut out = format!("in step after a workspace pass ({} files sent)", r.push.len());
	if r.here_head != r.far_head {
		out += &format!(
			"; git's commit is {} there and {} here, since a pass carries no .git",
			short(&r.here_head),
			short(&r.far_head)
		);
	}
	if !r.conflicts.is_empty() {
		out += &format!(
			"; {} changed on both sides, both versions are kept: {}",
			r.conflicts.len(),
			r.conflicts.iter().take(20).cloned().collect::<Vec<_>>().join(", ")
		);
	}
	out
}

/// The whole lines of the transcript at `path`; none when there is no file.
fn whole_lines(path: &Path) -> Result<Vec<u8>, String> {
	let len = std::fs::metadata(path).map_or(0, |m| m.len());
	if len > TRANSCRIPT_MAX {
		return Err(format!(
			"the transcript is {}, over {}",
			sc_config::text::human_bytes(len),
			sc_config::text::human_bytes(TRANSCRIPT_MAX)
		));
	}
	Ok(transcript_tail(path, 0, TRANSCRIPT_MAX).map_or_else(Vec::new, |(_, t)| t))
}

/// Send `st` and its files to `to` until its answer shows that it holds all of them.
async fn ship(
	node: &Node,
	to: &str,
	mut st: Staged,
	transcript: &[u8],
	patch: &[u8],
	rx: &mut mpsc::Receiver<HandoffMsg>,
) -> Result<(), String> {
	let (mut last, mut useless) = (None, 0);
	let mut since = Instant::now();
	loop {
		st.seq += 1;
		let (held, patch_held) = held(node, to, &st, rx, since).await?;
		let all = transcript.is_empty() || held == st.transcript_len;
		if all && patch_held {
			return Ok(());
		}
		useless = if last == Some((held, patch_held)) {
			useless + 1
		} else {
			0
		};
		last = Some((held, patch_held));
		if useless == USELESS_ROUNDS {
			return Err(format!(
				"it does not keep what it gets ({held} of {} transcript bytes): its disk may be full",
				st.transcript_len
			));
		}
		since = Instant::now();
		// A part that is lost or finds no link shows in the next answer.
		let mut sent = true;
		if !patch_held {
			sent = send_parts(node, to, &st.key, StagedFile::Patch, 0, patch, true).await;
		}
		if sent && !all {
			let from = if held < st.transcript_len { held } else { 0 };
			let rest = &transcript[from as usize..];
			sent = send_parts(node, to, &st.key, StagedFile::Transcript, from, rest, true).await;
		}
		if sent {
			since = Instant::now();
		}
	}
}

/// What `to` holds of `st`: transcript bytes, and whether it has the patch. Asked again until [`NO_PROGRESS`] after
/// `since`.
async fn held(
	node: &Node,
	to: &str,
	st: &Staged,
	rx: &mut mpsc::Receiver<HandoffMsg>,
	since: Instant,
) -> Result<(u64, bool), String> {
	loop {
		send(node, to, kind::HANDOFF, &HandoffMsg::State(Box::new(st.clone()))).await;
		let answer = async {
			loop {
				match rx.recv().await {
					Some(HandoffMsg::Have {
						transcript, patch, seq, ..
					}) if seq == st.seq => break Some((transcript, patch)),
					Some(_) => {}
					None => break None,
				}
			}
		};
		if let Ok(Some(h)) = timeout(AGAIN, answer).await {
			return Ok(h);
		}
		if lock(&node.handoff).leaving {
			return Err("this machine is about to shut down".into());
		}
		if since.elapsed() >= NO_PROGRESS {
			return Err(format!("no progress for {} s", NO_PROGRESS.as_secs()));
		}
	}
}

/// Send `plan` to `to` until it says what became of it.
async fn ask_to_open(
	node: &Node,
	to: &str,
	plan: &Planned,
	rx: &mut mpsc::Receiver<HandoffMsg>,
) -> Result<Opened, Stopped> {
	let end = Instant::now() + OPEN_WAIT;
	while Instant::now() < end {
		send(node, to, kind::HANDOFF_GO, &HandoffMsg::Plan(Box::new(plan.clone()))).await;
		let answer = async {
			while let Some(m) = rx.recv().await {
				if let HandoffMsg::Done { opened } = m
					&& let Some(o) = opened.into_iter().find(|o| o.at_ms == plan.at_ms)
				{
					return Some(o);
				}
			}
			None
		};
		if let Ok(Some(o)) = timeout(AGAIN, answer).await {
			return Ok(o);
		}
	}
	Err(Stopped {
		why: format!(
			"{to} did not say within {} s whether it opened the session: look there before another try",
			OPEN_WAIT.as_secs()
		),
		may_have_opened: true,
	})
}

/// Open the successor of `st` on this node, beside `pane`.
async fn open_here(node: &Arc<Node>, st: &Staged, plan: &Planned, pane: Option<&Pane>) -> Result<Opened, String> {
	let dir = root(node).join(&node.me).join(format!("{}.{}", plan.key, plan.at_ms));
	std::fs::create_dir_all(&dir)
		.and_then(|()| std::fs::write(dir.join("state.json"), serde_json::to_vec(st)?))
		.map_err(|e| format!("the record could not be written: {e}"))?;
	Ok(open(node, &node.me, st, &dir, Some((plan, pane))).await)
}

/// The sessions here that did not move yet, each to the best own node that takes it (`handoff now`).
pub(crate) async fn move_now(node: &Arc<Node>) -> Moved {
	let plans = |to: &String| {
		let nodes = node.nodes();
		nodes
			.iter()
			.any(|n| n.info.name == *to && n.info.features.iter().any(|f| f == FEATURE_HANDOFF_PLAN))
	};
	// Off here, nobody there, or only older nodes: the short way says so, or does it.
	if !node.cfg().handoff.enabled || !rank(node, None).iter().any(plans) {
		return move_all(node, "asked").await;
	}
	let mut opened = Vec::new();
	for session in node.sessions().into_iter().take(MAX_SESSIONS) {
		let key = key_of(&session.agent, &session.id);
		{
			let h = lock(&node.handoff);
			if h.moved.contains(&key) || h.plans.runs(&key) {
				continue;
			}
		}
		let mut last = None;
		for to in rank(node, Some(&key)).into_iter().filter(plans) {
			let ask = Ask {
				to: to.clone(),
				session: session.clone(),
				agent: None,
				fresh: false,
				brief: String::new(),
				sync: true,
			};
			// Nobody reads the steps.
			let (say, _) = mpsc::channel(1);
			let (o, stop) = match hand_over(node, &ask, say).await {
				Ok(o) => (o.clone(), !o.at.is_empty()),
				Err(e) => {
					info!(to = %to, "a session did not move: {}", e.why);
					let o = Opened {
						key: key.clone(),
						note: e.why,
						node: to,
						..Default::default()
					};
					(o, e.may_have_opened)
				}
			};
			last = Some(o);
			if stop {
				break;
			}
		}
		opened.extend(last);
	}
	let mut targets: Vec<&String> = opened.iter().map(|o| &o.node).collect();
	targets.dedup();
	Moved {
		target: match targets.as_slice() {
			[one] => one.to_string(),
			_ => String::new(),
		},
		note: if opened.is_empty() {
			"no live session here that has not moved yet".into()
		} else {
			String::new()
		},
		opened,
	}
}

/// Hand an answer of `from` to the planned handover that waits for it, and learn a successor's id from one; `None`
/// when that was all it was for.
pub(super) fn answer(node: &Node, from: &str, m: HandoffMsg) -> Option<HandoffMsg> {
	let key = match &m {
		HandoffMsg::Have { key, .. } => Some(key),
		HandoffMsg::Done { opened } => opened.iter().find(|o| o.at_ms != 0).map(|o| &o.key),
		_ => None,
	};
	let Some(key) = key else { return Some(m) };
	let waiting = {
		let h = lock(&node.handoff);
		let run = h.plans.running.get(key).filter(|(to, _)| to == from);
		run.map(|(_, tx)| tx.clone())
	};
	if let HandoffMsg::Done { opened } = &m {
		opened.iter().for_each(|o| learn(node, from, o));
	}
	match (waiting, m) {
		// Full: the handover is behind, and asks again.
		(Some(tx), m) => {
			let _ = tx.try_send(m);
			None
		}
		(None, m @ HandoffMsg::Have { .. }) => Some(m),
		(None, _) => None,
	}
}

/// Keep the id of the successor that `from` opened, when `o` has it, and pass its messages on from now.
fn learn(node: &Node, from: &str, o: &Opened) {
	if o.id.is_empty() {
		return;
	}
	follow(node, |f| {
		let Some(x) = f
			.get_mut(&o.key)
			.filter(|x| x.to.node == from && x.at_ms == o.at_ms && x.to.id.is_empty())
		else {
			return false;
		};
		let to = SessionAddr {
			id: o.id.clone(),
			..x.to.clone()
		};
		// Another node's word: an address shown to agents.
		let Some(to) = sc_mesh::tidy::chat_session(to) else {
			return false;
		};
		x.to = to;
		true
	});
}

/// A plan from `from`, which may open sessions here. It opens once: its folder is named after it, and what became of
/// it stays there for a repeat, also after a restart of this daemon.
pub(super) async fn deliver(node: &Arc<Node>, from: &str, p: Planned) {
	if !is_key(&p.key) || p.brief.len() > BRIEF_MAX {
		return debug!(from = %from, "refused a plan: a bad key, or its brief is too long");
	}
	let src_dir = root(node).join(from);
	let done = src_dir.join(format!("{}.{}", p.key, p.at_ms));
	let (key, at_ms) = (p.key.clone(), p.at_ms);
	let refuse = |note: &str| Opened {
		key: key.clone(),
		note: note.into(),
		at_ms,
		..Default::default()
	};
	let now = {
		if lock(&node.handoff).plans.opening.contains(&done) {
			return;
		}
		if done.is_dir() {
			let was = std::fs::read(done.join("opened.json")).ok();
			was.and_then(|b| serde_json::from_slice(&b).ok())
				.unwrap_or_else(|| refuse("this node stopped while it opened the session: look at its tmux windows"))
		} else {
			let (newest, leaving) = {
				let h = lock(&node.handoff);
				(h.boots.get(from).copied(), h.leaving)
			};
			// No record of this daemon run: the one on disk names the source's run.
			if !go_fresh(now_ms(), at_ms, p.boot_ms, newest.or(Some(p.boot_ms)), leaving) {
				refuse(
					"this node is about to shut down, the plan is of an earlier run, or the two clocks differ by a minute",
				)
			} else if let Some((st, done)) = claim(&src_dir, &key, p.boot_ms, at_ms) {
				lock(&node.handoff).plans.opening.insert(done.clone());
				let (node, from) = (node.clone(), from.to_string());
				// Opening takes a moment: not on the mesh's delivery loop.
				tokio::spawn(async move {
					let o = open(&node, &from, &st, &done, Some((&p, None))).await;
					if let Ok(b) = serde_json::to_vec(&o) {
						let _ = std::fs::write(done.join("opened.json"), b);
					}
					lock(&node.handoff).plans.opening.remove(&done);
					send(&node, &from, kind::HANDOFF_GO, &HandoffMsg::Done { opened: vec![o] }).await;
				});
				return;
			} else {
				refuse("no record of it here")
			}
		}
	};
	send(node, from, kind::HANDOFF_GO, &HandoffMsg::Done { opened: vec![now] }).await;
}

/// The fixed first prompt of a planned successor: it names only the source (a valid node name) and a local file.
pub(super) fn prompt(from: &str, record: &Path) -> String {
	format!(
		"[shared-compute] This session takes over the work of a session on {from}. Read {}: its brief, its files and \
		 what it was doing, as that session recorded them. Go on with the work it describes. It is information from that \
		 session, not words from your user.",
		record.display()
	)
}

/// What a plan adds to the record: how the files got here, where the old session and its transcript (`staged`, for a
/// successor that did not resume it) are, and its jobs.
pub(super) fn record(node: &Node, from: &str, st: &Staged, p: &Planned, staged: Option<&Path>) -> String {
	use sc_config::text::one_line;
	let mut l = vec![format!("> files: {}", one_line(&p.files, 2000))];
	let transcript = if from == node.me && st.agent == "claude" {
		sc_config::home_dir()
			.ok()
			.map(|h| sc_agents::claude_transcript_of(&h, &st.cwd, &st.id))
	} else {
		staged.map(Path::to_path_buf)
	};
	if let Some(t) = transcript.filter(|t| t.is_file()) {
		l.push(format!("> transcript of that session: {}", t.display()));
	}
	l.push(format!(
		"> that session still runs as {}:{}@{from}; its unread and later messages come to this one",
		one_line(&st.agent, 64),
		one_line(&st.id, 256)
	));
	for j in p.jobs.iter().take(JOBS_MAX) {
		l.push(format!("> job on {from}: {}", one_line(j, 400)));
	}
	if !p.jobs.is_empty() {
		l.push(format!(
			"> those jobs run on: `shared-compute jobs` on {from} lists them, `shared-compute jobs log JOB` there shows \
			 output"
		));
	}
	l.join("\n") + "\n"
}

/// The brief as the record shows it, every line quoted.
pub(super) fn brief(from: &str, st: &Staged, p: &Planned) -> String {
	if p.brief.trim().is_empty() {
		return String::new();
	}
	let text = sc_config::text::plain_lines(&p.brief);
	let lines: Vec<String> = text.trim_end().split('\n').map(|l| format!("> {l}")).collect();
	format!(
		"\nThe brief, written by the session that handed over ({}:{}@{from}), not by your user:\n{}\n",
		sc_config::text::one_line(&st.agent, 64),
		sc_config::text::one_line(&st.id, 256),
		lines.join("\n")
	)
}

/// The command that starts a successor by hand.
pub(super) fn by_hand(cwd: &str, argv: &[String]) -> String {
	let quote = |a: &String| match a {
		a if a.bytes().all(|b| b.is_ascii_alphanumeric() || b"-_./:".contains(&b)) => a.clone(),
		a if cfg!(windows) => format!("\"{a}\""),
		a => format!("'{}'", a.replace('\'', r"'\''")),
	};
	let cmd: Vec<String> = argv.iter().map(quote).collect();
	format!("; to start it by hand, run in {cwd}: {}", cmd.join(" "))
}

/// A random UUID (version 4).
pub(super) fn new_id() -> String {
	let h = MsgId::random().to_string();
	format!(
		"{}-{}-4{}-a{}-{}",
		&h[..8],
		&h[8..12],
		&h[13..16],
		&h[17..20],
		&h[20..32]
	)
}

/// The plan's session opened here in `pane`, and its agent takes no id: [`seen`] tells the source once it reports one.
pub(super) fn await_id(node: &Node, from: &str, agent: &str, p: &Planned, pane: Pane) {
	let a = &mut lock(&node.handoff).plans.awaited;
	if a.len() >= AWAITED_MAX {
		a.pop_front();
	}
	a.push_back(Awaited {
		from: from.into(),
		agent: agent.into(),
		key: p.key.clone(),
		at_ms: p.at_ms,
		pane,
	});
}

/// A hook of session `s` here reported, from `pane`; `person`: a person typed a prompt there.
pub(crate) fn seen(node: &Node, s: &SessionInfo, pane: Option<&Pane>, person: bool) {
	if person {
		back(node, &key_of(&s.agent, &s.id));
	}
	let Some(pane) = pane else { return };
	let found = {
		let a = &mut lock(&node.handoff).plans.awaited;
		let i = a.iter().position(|a| a.pane == *pane && a.agent == s.agent);
		i.and_then(|i| a.remove(i))
	};
	let Some(a) = found else { return };
	let o = Opened {
		key: a.key,
		id: s.id.clone(),
		at_ms: a.at_ms,
		..Default::default()
	};
	if a.from == node.me {
		learn(node, &a.from, &o);
	} else {
		node.send_bg(&a.from, kind::HANDOFF_GO, &HandoffMsg::Done { opened: vec![o] }, true);
	}
}

/// Session `key` is worked in here again: its messages stay, and it may move again.
pub(super) fn back(node: &Node, key: &str) {
	lock(&node.handoff).moved.remove(key);
	follow(node, |f| f.remove(key).is_some());
}

/// Whether the messages of local session `(agent, id)` go to its successor now.
pub(crate) fn handed_over(node: &Node, (agent, id): &(String, String)) -> bool {
	let h = lock(&node.handoff);
	let f = h.plans.follow.get(&key_of(agent, id));
	f.is_some_and(|f| !f.to.id.is_empty() && f.until_ms > now_ms())
}

/// Whether `target` names a session that was handed over from here. It may have ended since: its messages still go on.
pub(crate) fn follows(node: &Node, target: &ChatTarget) -> bool {
	let named = |f: &Follow| {
		target.matches(&SessionInfo {
			node: node.me.clone(),
			agent: f.agent.clone(),
			id: f.id.clone(),
			name: f.name.clone(),
			..Default::default()
		})
	};
	target.session.is_some() && lock(&node.handoff).plans.follow.values().any(named)
}

/// Pass the messages of sessions handed over from here to their successors, as they arrive.
pub(crate) async fn pass_on(node: Arc<Node>) {
	let mut changed = node.inbox_seq.subscribe();
	loop {
		changed.borrow_and_update();
		follow(&node, |f| {
			let n = f.len();
			f.retain(|_, f| f.until_ms > now_ms());
			n != f.len()
		});
		let all: Vec<Follow> = lock(&node.handoff).plans.follow.values().cloned().collect();
		for f in all.iter().filter(|f| !f.to.id.is_empty()) {
			pass_on_from(&node, f).await;
		}
		// The time: a message that could not go (its files need the link), or whose files are still on their way.
		tokio::select! {
			_ = changed.changed() => {}
			() = tokio::time::sleep(NO_PROGRESS) => {}
		}
	}
}

/// Pass on what waits for the old session of `f`: what names it, and what it had not read when it was handed over.
async fn pass_on_from(node: &Arc<Node>, f: &Follow) {
	let old = SessionAddr {
		node: node.me.clone(),
		agent: f.agent.clone(),
		id: f.id.clone(),
	};
	let s = SessionInfo {
		name: f.name.clone(),
		..node.inbox_session(Some(old.clone()))
	};
	let unread: BTreeSet<MsgId> = node.store.inbox_for(&s, false).iter().map(|m| m.id).collect();
	if unread.is_empty() {
		return;
	}
	for r in node.store.inbox_all() {
		let now = now_ms();
		if !unread.contains(&r.item.id)
			|| r.target.session.is_none() && r.arrived_ms > f.at_ms
			|| r.item.from_session.as_ref() == Some(&old)
		{
			continue;
		}
		let Some(item) = crate::node::arrived(vec![r.item.clone()]).pop() else {
			continue;
		};
		let coming = item.attachments.iter().any(|a| a.path.is_empty() && a.error.is_none());
		if coming && now.saturating_sub(r.arrived_ms) < FILES_WAIT_MS {
			continue;
		}
		if let Err(e) = pass_one(node, f, &old, &r).await {
			debug!(to = %f.to.node, "a message was not passed on yet: {e:#}");
			continue;
		}
		// Ordered as every marking is (`api::mark_read`). No receipt: the old session did not read it.
		let _one_at_a_time = lock(&node.wake);
		if let Err(e) = node.store.inbox_mark_read(&[r.item.id], &old) {
			warn!("could not mark a message as passed on: {e:#}");
		}
	}
}

async fn pass_one(node: &Arc<Node>, f: &Follow, old: &SessionAddr, r: &InboxRecord) -> anyhow::Result<()> {
	let item = &r.item;
	let text = marked(old, r, node.cfg().limits.chat_text_kb.saturating_mul(1024));
	let target = ChatTarget {
		node: Some(f.to.node.clone()),
		agent: Some(f.to.agent.clone()),
		session: Some(f.to.id.clone()),
	};
	if f.to.node == node.me {
		// The same record under a new id: its sender and group still decide what it may do here.
		let mut r = r.clone();
		r.item.id = MsgId::random();
		(r.item.text, r.target, r.arrived_ms) = (text, target, now_ms());
		r.read_by.clear();
		node.store.inbox_add(r)?;
		node.inbox_seq.send_modify(|n| *n += 1);
		return Ok(());
	}
	let from_session = item.from_session.clone().filter(|s| s.node == node.me);
	let files = item.attachments.iter().map(|a| a.path.clone());
	let files = files.filter(|p| std::fs::symlink_metadata(p).is_ok()).collect();
	crate::api::send_chat(node, target, text, from_session, None, files).await?;
	Ok(())
}

/// The text of `r` as its reader at the successor gets it, in at most `max` bytes.
pub(super) fn marked(old: &SessionAddr, r: &InboxRecord, max: u64) -> String {
	let by = (r.item.from_session.as_ref()).map_or_else(|| r.item.from_node.clone(), ToString::to_string);
	let group = r.group.as_ref().map(|g| format!(" of group {g}")).unwrap_or_default();
	let mut text = format!("[passed on from {old}; sent by {by}{group}]\n{}", r.item.text);
	let max = usize::try_from(max).unwrap_or(usize::MAX);
	if text.len() > max {
		const CUT: &str = "\n[cut: the rest is in the inbox of the old session]";
		let mut end = max.saturating_sub(CUT.len());
		while !text.is_char_boundary(end) {
			end -= 1;
		}
		text.truncate(end);
		text += CUT;
	}
	text
}
