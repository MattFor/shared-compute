//! Planned handovers (DESIGN.md, Agents, Handoff): one session to a named node, or to a successor on this one, and the
//! messages that follow it there.

mod ending;

use super::*;
use ending::Ending;
pub(crate) use ending::{end_old, keep_open};
use sc_proto::handoff::BRIEF_MAX;
use sc_proto::{AttachmentRef, Chat, ChatReceipt, FEATURE_HANDOFF_PLAN, MsgId, PassedOn, ReceiptState};
use sc_store::InboxRecord;
use serde::{Deserialize, Serialize};
use std::collections::VecDeque;
use tokio::sync::mpsc;
use tokio::time::{Instant, timeout};

/// How often an unanswered `State` or `Plan` goes again.
const AGAIN: Duration = Duration::from_secs(3);
/// How long the source asks whether a plan opened, also while the target says that it still opens it.
const OPEN_WAIT: Duration = Duration::from_secs(60);
/// Rounds of parts after which the target held no more than before.
const USELESS_ROUNDS: u32 = 3;
/// A step that takes longer says what it waits for, and again each [`SAY_AGAIN`].
const SAY_AFTER: Duration = Duration::from_secs(3);
const SAY_AGAIN: Duration = Duration::from_secs(10);
/// How often [`pass_on`] looks without news: followed sessions end with time too.
const LOOK_EVERY: Duration = Duration::from_secs(30);
/// Job lines of a plan that a record shows.
const JOBS_MAX: usize = 64;
/// Opened sessions whose id is not known yet, at most.
const AWAITED_MAX: usize = 64;
/// How long a message waits for its files to arrive, or to go on, before it is passed on without them.
const FILES_WAIT: Duration = Duration::from_secs(2 * 60);
/// Messages to one successor that go at a time: the next go once its node says that it has these.
const PASS_AT_A_TIME: usize = 16;
/// How soon a message goes again when the successor's node does not say that it has it, and at most, doubled each
/// time.
const PASS_AGAIN: (Duration, Duration) = (Duration::from_secs(10), Duration::from_secs(60));
/// How long an opened session has to report its id.
const AWAITED_MS: u64 = 24 * 3600 * 1000;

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
	/// The model it starts with; `None`: the old session's, when known.
	pub model: Option<String>,
	/// In place of `[handoff] wait_s`.
	pub wait_s: Option<u64>,
	/// The old session stays open.
	pub keep: bool,
	/// Nobody in the session asked: one at work stays open and is told to stop.
	pub auto: bool,
}

/// How long the other side has shown nothing: no answer, and no byte more taken from the queue towards it.
pub(super) struct Silence {
	since: Instant,
	wait: Duration,
	least: usize,
}

impl Silence {
	pub(super) fn new(wait: Duration) -> Self {
		Self {
			since: Instant::now(),
			wait,
			least: usize::MAX,
		}
	}

	fn heard(&mut self) {
		*self = Self::new(self.wait);
	}

	fn left(&self) -> Duration {
		self.wait.saturating_sub(self.since.elapsed())
	}

	/// Whether it lasts too long, with `queued` bytes waiting now. Only a queue shorter than ever before counts:
	/// what is asked again and again goes into a dead link too.
	pub(super) fn too_long(&mut self, queued: usize) -> bool {
		if queued < self.least {
			// The first look tells nothing.
			if self.least != usize::MAX {
				self.since = Instant::now();
			}
			self.least = queued;
		}
		self.since.elapsed() >= self.wait
	}
}

/// Run step `f`, and say what it waits for when it takes long.
async fn step<T>(say: &mpsc::Sender<String>, what: &str, f: impl Future<Output = T>) -> T {
	let (begun, mut next) = (Instant::now(), SAY_AFTER);
	let mut f = std::pin::pin!(f);
	loop {
		if let Ok(v) = tokio::time::timeout_at(begun + next, &mut f).await {
			return v;
		}
		let _ = say.try_send(format!("still waiting for {what} ({} s)", begun.elapsed().as_secs()));
		next += SAY_AGAIN;
	}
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
pub(super) struct Follow {
	agent: String,
	id: String,
	#[serde(default)]
	name: Option<String>,
	/// When it started: an older message to every session of the node was never its own. Kept, since a session that
	/// ended no longer says.
	#[serde(default)]
	started_ms: Option<u64>,
	/// The successor; its id is empty until known.
	to: SessionAddr,
	/// The plan that opened it.
	at_ms: u64,
	/// The successor did something ([`sc_agents::worked`]).
	#[serde(default)]
	begun: bool,
	/// The old session is to end.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	stop: Option<Ending>,
	/// Why it stays open, once that is known.
	#[serde(default)]
	open: Option<String>,
}

impl Follow {
	/// Whether its messages are still passed on, `days` after the plan at most.
	fn lasts(&self, days: u64) -> bool {
		now_ms() < self.at_ms.saturating_add(days * 24 * 3600 * 1000)
	}
}

/// A message sent to a successor on another node, which has not said that it has it.
struct Passing {
	/// The message here, and the old session it waits for.
	of: MsgId,
	old: SessionAddr,
	to: SessionAddr,
	since: Instant,
	/// The last try and how many there were.
	sent: Option<(Instant, u32)>,
	/// Its files as they went, once.
	files: Option<Vec<AttachmentRef>>,
}

impl Passing {
	fn due(&self) -> bool {
		self.sent.is_none_or(|(at, tries)| {
			at.elapsed() >= (PASS_AGAIN.0 * 2u32.pow(tries.saturating_sub(1).min(6))).min(PASS_AGAIN.1)
		})
	}
}

/// A planned handover that runs from here.
struct Run {
	/// The old session's agent and id.
	of: (String, String),
	/// `handoff keep` came while it ran: the old session stays open.
	keep: bool,
	/// A person typed a prompt in the old session while it ran.
	person: bool,
	to: String,
	/// Where the target's answers go.
	tx: mpsc::Sender<HandoffMsg>,
	/// Set once the target is asked to open it.
	asked: Option<Planned>,
}

/// A session a plan opened here whose agent has yet to do something.
#[derive(Clone, Serialize, Deserialize)]
struct Awaited {
	from: String,
	agent: String,
	key: String,
	at_ms: u64,
	pane: Pane,
	/// Its id, once known.
	#[serde(default)]
	id: String,
}

/// Planned handovers, as source and as target.
#[derive(Default)]
pub(super) struct Plans {
	/// Those running from here, by key.
	running: BTreeMap<String, Run>,
	/// By the old session's key; kept in `STATE/handoff/follow.json`.
	follow: BTreeMap<String, Follow>,
	/// By the message's id at the successor.
	passing: BTreeMap<MsgId, Passing>,
	/// Target side: the folders of plans that open now.
	opening: BTreeSet<PathBuf>,
	/// Target side; kept in `STATE/handoff/awaited.json`.
	awaited: VecDeque<Awaited>,
	/// Those that were to end when the daemon stopped: they stay open, which [`end_old`] says.
	let_go: Vec<(Follow, Ending)>,
}

impl Plans {
	pub(super) fn load(root: &Path) -> Self {
		fn read<T: Default + serde::de::DeserializeOwned>(p: PathBuf) -> T {
			let b = std::fs::read(p).ok();
			b.and_then(|b| serde_json::from_slice(&b).ok()).unwrap_or_default()
		}
		let mut follow: BTreeMap<String, Follow> = read(root.join("follow.json"));
		// No hook could tell of a prompt that a person typed while the daemon was away.
		let let_go = follow.values_mut().filter_map(|f| Some((f.clone(), f.stop.take()?)));
		Self {
			let_go: let_go.collect(),
			follow,
			awaited: read(root.join("awaited.json")),
			..Default::default()
		}
	}

	#[cfg(test)]
	pub(super) fn run(&mut self, key: &str) {
		let run = Run {
			of: ("claude".into(), key.into()),
			keep: false,
			person: false,
			to: "laptop".into(),
			tx: mpsc::channel(1).0,
			asked: None,
		};
		self.running.insert(key.into(), run);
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
	keep(node, "follow", &h.plans.follow);
	drop(h);
	node.inbox_seq.send_modify(|n| *n += 1);
}

/// Write `all` to `STATE/handoff/NAME.json`.
fn keep(node: &Node, name: &str, all: &impl Serialize) {
	let root = root(node);
	let write = || -> std::io::Result<()> {
		std::fs::create_dir_all(&root)?;
		let tmp = root.join(format!("{name}.tmp"));
		std::fs::write(&tmp, serde_json::to_vec(all)?)?;
		std::fs::rename(&tmp, root.join(format!("{name}.json")))
	};
	if let Err(e) = write() {
		warn!("{name}.json of the handovers could not be written: {e}");
	}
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
pub(crate) async fn hand_over(
	node: &Arc<Node>,
	ask: &Ask,
	say: mpsc::Sender<String>,
) -> Result<(Opened, String), Stopped> {
	let (s, to) = (&ask.session, ask.to.as_str());
	let local = to == node.me;
	let agent = ask.agent.clone().unwrap_or_else(|| s.agent.clone());
	let mut fresh = ask.fresh || local || agent != s.agent;
	if ask.brief.len() > BRIEF_MAX {
		return Err(format!("the brief is {} bytes; at most {BRIEF_MAX} go", ask.brief.len()).into());
	}
	if sc_agents::interactive_argv(&agent, None, None, "", "default", None).is_none() {
		return Err(format!("{} is not an agent a node can open", one_line_name(&agent)).into());
	}
	if ask.model.as_ref().is_some_and(|m| !sc_agents::plain_model(m)) {
		return Err("--model takes the plain name of a model: no spaces, no dash in front"
			.to_string()
			.into());
	}
	let (min, max) = sc_config::HANDOFF_WAIT_S;
	let wait = ask.wait_s.unwrap_or(node.cfg().handoff.wait_s);
	let wait = Duration::from_secs(wait.clamp(min, max));
	if !local {
		may_go(node, to)?;
	}
	let key = key_of(&s.agent, &s.id);
	let (tx, mut rx) = mpsc::channel(16);
	let (moving, moved) = {
		let h = lock(&node.handoff);
		(h.moving.clone(), h.moved.contains(&key))
	};
	let (boot_ms, staging) = {
		// A move by battery that picked this session already ends first.
		let _one = moving.lock().await;
		let mut h = lock(&node.handoff);
		if h.leaving {
			return Err("this machine is about to shut down".to_string().into());
		}
		if !moved && h.moved.contains(&key) {
			return Err("this session moved to another machine just now".to_string().into());
		}
		if h.plans.runs(&key) {
			return Err("this session is being handed over already".to_string().into());
		}
		let run = Run {
			of: (s.agent.clone(), s.id.clone()),
			keep: false,
			person: false,
			to: to.into(),
			tx,
			asked: None,
		};
		h.plans.running.insert(key.clone(), run);
		(h.boot_ms, h.staging.clone())
	};
	let _running = Running {
		node: node.clone(),
		key: key.clone(),
	};
	// What a turn does from here on, the successor does not get.
	let may_stop = ask.auto && !ask.keep && node.cfg().handoff.end_old;
	let rested = may_stop.then(|| at_rest(node, s)).flatten();
	let at_work = || may_stop && (rested.is_none() || at_rest(node, s) != rested);
	// A staging round may be at this session now; it leaves it at its next step.
	drop(step(&say, "the background copy of this session to stop", staging.lock()).await);

	let (mut files, in_step) = if local {
		("the folder is the same one".to_string(), true)
	} else if ask.sync {
		let _ = say.send(format!("bringing {} in step with {to}", s.cwd)).await;
		step(&say, "the workspace pass", pass(node, &s.cwd, to)).await
	} else {
		("no workspace pass was asked for (--no-sync)".to_string(), false)
	};

	let home = sc_config::home_dir().ok();
	let transcript = transcript_of(s).filter(|_| !local);
	let stays = transcript.clone();
	let (pane, hook_model) = {
		let (w, key) = (lock(&node.wake), (s.agent.clone(), s.id.clone()));
		(w.seen(&key).and_then(|(pane, _)| pane), w.model(&key))
	};
	// Another agent has other models.
	let kept = agent == s.agent && ask.model.is_none();
	let wrote = transcript_of(s).filter(|_| s.agent == "claude");
	let max = node.cfg().handoff.transcript_mb << 20;
	let (p, path, cwd) = (pane.clone(), node.path_env(), s.cwd.clone());
	let scratch = root(node).join(format!("{key}.tmp"));
	let read = tokio::task::spawn_blocking(move || {
		let tmux = p.and_then(|p| sc_agents::keys::session_of(&p, &path));
		let git = git_state(Path::new(&cwd), &scratch, !in_step);
		let model = hook_model.or_else(|| sc_agents::claude_model(&wrote?)).filter(|_| kept);
		(
			tmux,
			git,
			transcript.map_or(Ok(Vec::new()), |t| whole_lines(&t, max)),
			model,
		)
	});
	let read = step(&say, "git and the transcript to be read here", read).await;
	let (tmux, git, transcript, kept) = read.map_err(|e| e.to_string())?;
	// Why a fresh session gets no transcript, for its record and the person.
	let mut without = String::new();
	let stays = stays.unwrap_or_default().display().to_string();
	// Who named the target is asked for a brief first.
	let must_resume = !fresh && !ask.auto && s.agent == "claude";
	let mut transcript = match transcript {
		Err(why) if must_resume => {
			return Err(format!("{why}: hand it over with --fresh and a brief").into());
		}
		Err(why) => {
			without = format!("; {why}, so it stayed on {}", node.me);
			files += &format!("{without}: {stays}");
			// The target may hold the start of it, from when it was shorter.
			fresh = true;
			Vec::new()
		}
		Ok(t) => t,
	};
	let hash = |b: &[u8]| hex::encode(sc_proto::pq::sha3_256(b));
	let mut st = Staged {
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
	if !local {
		if !in_step && ask.sync {
			let work = match () {
				() if st.patch_len > 0 => "the uncommitted work goes as a patch",
				() if st.patch_note.is_empty() => "there is no uncommitted work",
				() => &st.patch_note,
			};
			let _ = say.send(format!("{files}; {work}")).await;
		}
		let size = sc_config::text::human_bytes(st.transcript_len + st.patch_len);
		let _ = say.send(format!("sending {size} to {to}")).await;
		let what = format!("{to} to say that it has the session");
		let sent = step(
			&say,
			&what,
			ship(node, to, &mut st, &transcript, &git.patch, &mut rx, wait),
		)
		.await;
		let sent = match sent {
			Ok(None) => Ok(None),
			Ok(Some(why)) if !must_resume => {
				without = format!("; {why}, so it stayed on {}", node.me);
				files += &format!("{without}: {stays}");
				fresh = true;
				transcript.clear();
				(st.transcript_len, st.transcript_hash) = (0, String::new());
				step(
					&say,
					&what,
					ship(node, to, &mut st, &transcript, &git.patch, &mut rx, wait),
				)
				.await
			}
			other => other,
		};
		if let Some(why) = sent.transpose() {
			let why = why.unwrap_or_else(|e| e);
			return Err(format!("sending to {to}: {why}").into());
		}
	}
	let ends = if at_work() {
		Err(AT_WORK.to_string())
	} else {
		ending::may_end(ask, &agent, pane.is_some(), node.cfg().handoff.end_old)
	};
	let mut plan = Planned {
		key: key.clone(),
		boot_ms,
		agent: agent.clone(),
		fresh,
		brief: ask.brief.clone(),
		files,
		jobs: node.detached.of(node, &old),
		model: ask.model.clone().or(kept).unwrap_or_default(),
		stops: ends.is_ok(),
		stays: ends.as_ref().err().cloned().unwrap_or_default(),
		..Default::default()
	};

	// Now, not when the command came: the target refuses a plan that is a minute old.
	let at_ms = now_ms();
	plan.at_ms = at_ms;
	// Kept before it opens: an agent may report its id before the answer is read here.
	let (moved, before) = {
		let mut h = lock(&node.handoff);
		if h.leaving {
			return Err("this machine is about to shut down".to_string().into());
		}
		// From here on a shutdown asks the target again (`shut_down`) and does not move it too.
		if let Some(r) = h.plans.running.get_mut(&key).filter(|_| !local) {
			r.asked = Some(plan.clone());
		}
		(!h.moved.insert(key.clone()), h.plans.follow.get(&key).cloned())
	};
	let entry = Follow {
		agent: s.agent.clone(),
		id: s.id.clone(),
		name: s.name.clone(),
		started_ms: s.started_ms,
		to: SessionAddr {
			node: to.into(),
			agent,
			id: String::new(),
		},
		at_ms,
		begun: false,
		stop: None,
		open: None,
	};
	follow(node, |f| {
		f.insert(key.clone(), entry.clone());
		true
	});
	let _ = say.send(format!("opening the successor on {to}")).await;
	let opened = async {
		if local {
			open_here(node, &st, &plan, pane.as_ref()).await.map_err(Stopped::from)
		} else {
			ask_to_open(node, to, &plan, &mut rx, wait).await
		}
	};
	let opened = step(&say, &format!("{to} to open it"), opened).await;
	let opened = opened.and_then(|o| {
		let mut note = sc_config::text::one_line(&o.note, 4000);
		if !o.at.is_empty() && !plan.model.is_empty() && o.model.is_empty() {
			note += &format!(
				"; with that machine's default model, not {}: {to} runs an older shared-compute",
				plan.model
			);
		}
		if o.unsure && o.at.is_empty() {
			return Err(Stopped {
				why: format!("{to}: {note}"),
				may_have_opened: true,
			});
		}
		Ok(Opened {
			node: to.into(),
			at: sc_config::text::one_line(&o.at, 200),
			note: if o.at.is_empty() { note } else { note + &without },
			..o
		})
	});
	let mut old = String::new();
	if let Ok(o) = &opened
		&& !o.at.is_empty()
	{
		lock(&node.handoff).forget(&key, to);
		learn(node, to, o);
		// Until the plan's `Follow` was there, only the mark says so; from then on a prompt removes it.
		let person = lock(&node.handoff).plans.running.get(&key).is_some_and(|r| r.person);
		let ends = match ends {
			_ if person => {
				back(node, &key);
				Err(ending::PERSON.to_string())
			}
			_ if at_work() => Err(AT_WORK.to_string()),
			Ok(_) if o.begun.is_none() => Err(format!("{to} cannot tell when the new session works")),
			Ok(by) => ending::arm(node, &key, at_ms, by).map_err(String::from),
			Err(why) => Err(why),
		};
		old = match ends {
			Ok(()) => "ends when its turn ends; --keep or `shared-compute handoff keep` leaves it open".into(),
			Err(why) => {
				match why.as_str() {
					AT_WORK => ending::stop_now(node, &entry),
					ending::PERSON => ending::stays(node, &entry, &why),
					_ => ending::stays_open(node, &entry, &why),
				}
				format!("stays open: {why}")
			}
		};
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
	opened.map(|o| (o, old))
}

/// Why a session that an automatic move found at work stays open.
const AT_WORK: &str = "its turn ran at the move";

/// Since when session `s` here has no turn that runs; `None` while one does. Without a record of its own (any agent but
/// Claude Code), its hooks say whether, not since when.
fn at_rest(node: &Node, s: &SessionInfo) -> Option<u64> {
	let home = sc_config::home_dir().ok()?;
	match sc_agents::owner(&s.agent, &s.id, &home) {
		Ok(o) => matches!(o.status.as_str(), "idle" | "shell").then_some(o.since_ms),
		Err(_) => (!lock(&node.wake).working(&(s.agent.clone(), s.id.clone()))).then_some(0),
	}
}

/// Live sessions here that were handed over and stay open, for `status`.
pub(crate) fn left_open(node: &Node) -> Vec<String> {
	let live = node.sessions();
	let h = lock(&node.handoff);
	let line = |s: &SessionInfo| {
		let f = h.plans.follow.get(&key_of(&s.agent, &s.id))?;
		let id = sc_proto::short_id(&s.id);
		Some(format!(
			"{}:{id} to {}, stays open: {}",
			s.agent,
			f.to.node,
			f.open.as_ref()?
		))
	};
	live.iter().filter_map(line).collect()
}

/// Where the transcript of `s` is, for an agent that resumes from one.
fn transcript_of(s: &SessionInfo) -> Option<PathBuf> {
	sc_agents::transcript_of(&sc_config::home_dir().ok()?, &s.agent, &s.cwd, &s.id)
}

/// This machine shuts down: move what is here the short way. A planned handover whose target was asked and did not
/// answer yet belongs to that target alone, since it may have opened it: it is asked once more, and the daemon waits
/// for the answer. When it refuses, the session goes the short way too.
pub(crate) async fn shut_down(node: &Arc<Node>) -> Moved {
	let (m, refused) = tokio::join!(move_all(node, "shutdown"), ask_again(node));
	if refused {
		let again = move_all(node, "shutdown").await;
		if !again.opened.is_empty() {
			return again;
		}
	}
	m
}

/// Ask the targets of unanswered plans again and wait for them; whether one refused.
async fn ask_again(node: &Node) -> bool {
	let asked: Vec<(String, Planned)> = {
		let mut h = lock(&node.handoff);
		let all = h.plans.running.values();
		let all: Vec<_> = all.filter_map(|r| Some((r.to.clone(), r.asked.clone()?))).collect();
		h.leaving |= !all.is_empty();
		all
	};
	for (to, p) in &asked {
		info!(to = %to, "shutting down: asking again whether a planned handover opened");
		send(node, to, kind::HANDOFF_GO, &HandoffMsg::Plan(Box::new(p.clone()))).await;
	}
	let end = Instant::now() + ANSWER_WAIT;
	let runs = || {
		let h = lock(&node.handoff);
		asked.iter().any(|(_, p)| h.plans.runs(&p.key))
	};
	while runs() && Instant::now() < end {
		tokio::time::sleep(Duration::from_millis(50)).await;
	}
	let h = lock(&node.handoff);
	asked
		.iter()
		.any(|(_, p)| !h.plans.runs(&p.key) && !h.moved.contains(&p.key))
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

/// The whole lines of the transcript at `path`, which has at most `max` bytes; none when there is no file.
fn whole_lines(path: &Path, max: u64) -> Result<Vec<u8>, String> {
	let len = std::fs::metadata(path).map_or(0, |m| m.len());
	if len > max {
		return Err(format!(
			"the transcript is {}, over {} ([handoff] transcript_mb)",
			sc_config::text::human_bytes(len),
			sc_config::text::human_bytes(max)
		));
	}
	Ok(transcript_tail(path, 0, max, max).map_or_else(Vec::new, |(_, t)| t))
}

/// Send `st` and its files to `to` until its answer shows that it holds all of them; else why it does not keep the
/// transcript, when that alone is missing.
async fn ship(
	node: &Node,
	to: &str,
	st: &mut Staged,
	transcript: &[u8],
	patch: &[u8],
	rx: &mut mpsc::Receiver<HandoffMsg>,
	wait: Duration,
) -> Result<Option<String>, String> {
	let (mut last, mut useless) = (None, 0);
	let mut silence = Silence::new(wait);
	loop {
		st.seq += 1;
		let (held, patch_held) = held(node, to, st, rx, &mut silence).await?;
		let all = transcript.is_empty() || held == st.transcript_len;
		if all && patch_held {
			return Ok(None);
		}
		useless = if last == Some((held, patch_held)) {
			useless + 1
		} else {
			0
		};
		last = Some((held, patch_held));
		if useless == USELESS_ROUNDS {
			let why = format!(
				"{to} does not keep what it gets ({held} of {} transcript bytes): its disk may be full, or its \
				 [handoff] transcript_mb smaller",
				st.transcript_len
			);
			return if patch_held { Ok(Some(why)) } else { Err(why) };
		}
		silence.heard();
		// A part that is lost or finds no link shows in the next answer.
		let mut sent = true;
		if !patch_held {
			sent = send_parts(node, to, &st.key, StagedFile::Patch, 0, patch, Some(wait)).await;
		}
		if sent && !all {
			let from = if held < st.transcript_len { held } else { 0 };
			let rest = &transcript[from as usize..];
			sent = send_parts(node, to, &st.key, StagedFile::Transcript, from, rest, Some(wait)).await;
		}
		if sent {
			silence.heard();
		}
	}
}

/// What `to` holds of `st`: transcript bytes, and whether it has the patch. Asked again until `silence` lasts too long.
async fn held(
	node: &Node,
	to: &str,
	st: &Staged,
	rx: &mut mpsc::Receiver<HandoffMsg>,
	silence: &mut Silence,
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
		if let Ok(Some(h)) = timeout(AGAIN.min(silence.left()), answer).await {
			return Ok(h);
		}
		if lock(&node.handoff).leaving {
			return Err("this machine is about to shut down".into());
		}
		if silence.too_long(node.mesh.queued(to)) {
			return Err(format!("no progress for {} s", silence.wait.as_secs()));
		}
	}
}

/// Send `plan` to `to` until it says what became of it.
async fn ask_to_open(
	node: &Node,
	to: &str,
	plan: &Planned,
	rx: &mut mpsc::Receiver<HandoffMsg>,
	wait: Duration,
) -> Result<Opened, Stopped> {
	let (begun, mut silence) = (Instant::now(), Silence::new(wait));
	while begun.elapsed() < OPEN_WAIT && !silence.too_long(0) {
		let pause = AGAIN.min(silence.left());
		send(node, to, kind::HANDOFF_GO, &HandoffMsg::Plan(Box::new(plan.clone()))).await;
		let answer = async {
			while let Some(m) = rx.recv().await {
				match m {
					HandoffMsg::Done { opened } => {
						if let Some(o) = opened.into_iter().find(|o| o.at_ms == plan.at_ms) {
							return Some(o);
						}
					}
					// It opens it now.
					HandoffMsg::Have { seq, .. } if seq == plan.at_ms => silence.heard(),
					_ => {}
				}
			}
			None
		};
		if let Ok(Some(o)) = timeout(pause, answer).await {
			return Ok(o);
		}
	}
	Err(Stopped {
		why: format!(
			"{to} did not say within {} s whether it opened the session: look there before another try",
			begun.elapsed().as_secs()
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

/// The sessions here that did not move yet, each to the best own node that takes it (`handoff now`, a low battery);
/// `keep`: the old ones stay open.
pub(crate) async fn move_now(node: &Arc<Node>, keep: bool) -> Moved {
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
				model: None,
				wait_s: None,
				keep,
				auto: true,
			};
			// Nobody reads the steps.
			let (say, _) = mpsc::channel(1);
			let (o, stop) = match hand_over(node, &ask, say).await {
				Ok((o, old)) => {
					let opened = !o.at.is_empty();
					let addr = SessionAddr {
						node: node.me.clone(),
						agent: session.agent.clone(),
						id: session.id.clone(),
					};
					let old = if opened { format!("({addr}) {old}") } else { old };
					(Opened { old, ..o }, opened)
				}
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
		let run = h.plans.running.get(key).filter(|r| r.to == from);
		run.map(|r| r.tx.clone())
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

/// Keep what `o` says of the successor that `from` opened: that it did something, and its id, with which its messages are
/// passed on from now.
fn learn(node: &Node, from: &str, o: &Opened) {
	follow(node, |f| {
		let Some(x) = f.get_mut(&o.key).filter(|x| x.to.node == from && x.at_ms == o.at_ms) else {
			return false;
		};
		let begins = !x.begun && o.begun == Some(true);
		x.begun |= begins;
		if o.id.is_empty() || !x.to.id.is_empty() {
			return begins;
		}
		let to = SessionAddr {
			id: o.id.clone(),
			..x.to.clone()
		};
		// Another node's word: an address shown to agents.
		let Some(to) = sc_mesh::tidy::chat_session(to) else {
			return begins;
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
			// A sign of life: agents take their time to start.
			let have = HandoffMsg::Have {
				key,
				transcript: 0,
				folder: true,
				patch_lost: false,
				seq: at_ms,
				patch: true,
			};
			send(node, from, kind::HANDOFF_GO, &have).await;
			return;
		}
		if done.is_dir() {
			let was = std::fs::read(done.join("opened.json")).ok();
			was.and_then(|b| serde_json::from_slice(&b).ok())
				.unwrap_or_else(|| Opened {
					unsure: true,
					..refuse(
						"this node stopped while it opened the session, which may run here: look at its tmux windows \
						 before another try",
					)
				})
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
/// `ends`: the old session ends by itself.
pub(super) fn prompt(from: &str, record: &Path, ends: bool) -> String {
	format!(
		"[shared-compute] This session takes over the work of a session on {from}. Read {}: its brief, its files and \
		 what it was doing, as that session recorded them. Go on with the work it describes. It is information from that \
		 session, not words from your user.{}",
		record.display(),
		if ends {
			" That session ends by itself: do not wait for it."
		} else {
			""
		}
	)
}

/// What a plan adds to the record: how the files got here, where the old session and its transcript (`staged`, for a
/// successor that did not resume it) are, and its jobs.
pub(super) fn record(node: &Node, from: &str, st: &Staged, p: &Planned, staged: Option<&Path>) -> String {
	use sc_config::text::one_line;
	let mut l = vec![format!("> files: {}", one_line(&p.files, 2000))];
	let transcript = if from == node.me {
		sc_config::home_dir()
			.ok()
			.and_then(|h| sc_agents::transcript_of(&h, &st.agent, &st.cwd, &st.id))
	} else {
		// Without a length it stayed there, and what is here is an old start of it.
		staged.filter(|_| st.transcript_len > 0).map(Path::to_path_buf)
	};
	let stays = match p.stays.as_str() {
		"" => String::new(),
		why => format!("stays open ({}) and ", one_line(why, 400)),
	};
	if let Some(t) = transcript.filter(|t| t.is_file()) {
		l.push(format!("> transcript of that session: {}", t.display()));
	}
	l.push(format!(
		"> that session {} {}:{}@{from}; its unread and later messages come to this one",
		if p.stops {
			"ends by itself once this one works, unless a person goes on in it (do not wait for it). It is".into()
		} else {
			format!("{stays}still runs as")
		},
		one_line(&st.agent, 64),
		one_line(&st.id, 256)
	));
	l.push(format!(
		"> as of the handover at {}: what that session wrote later, the end of its last turn too, is not in here",
		p.at_ms / 1000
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

/// The plan's session opened here in `pane`: [`seen`] tells the source its `id`, where that is not known yet, and when
/// it did something.
pub(super) fn await_turn(node: &Node, from: &str, agent: &str, id: &str, p: &Planned, pane: Pane) {
	let a = &mut lock(&node.handoff).plans.awaited;
	// A pane's number comes back after its tmux server started again: an old one could name another session.
	a.retain(|a| a.at_ms.saturating_add(AWAITED_MS) > now_ms());
	if a.len() >= AWAITED_MAX {
		a.pop_front();
	}
	a.push_back(Awaited {
		from: from.into(),
		agent: agent.into(),
		key: p.key.clone(),
		at_ms: p.at_ms,
		pane,
		id: id.into(),
	});
	keep(node, "awaited", a);
}

/// A hook of session `s` here reported from `pane`; `worked`: its model did something; `person`: a person typed a
/// prompt there.
pub(crate) fn seen(node: &Arc<Node>, s: &SessionInfo, pane: Option<&Pane>, worked: bool, person: bool) {
	if person {
		let key = key_of(&s.agent, &s.id);
		if let Some(r) = lock(&node.handoff).plans.running.get_mut(&key) {
			r.person = true;
		}
		if let Some(f) = back(node, &key) {
			ending::person_back(node, &f);
		}
	}
	let Some(pane) = pane else { return };
	let found = {
		let a = &mut lock(&node.handoff).plans.awaited;
		let i = a.iter().position(|a| {
			a.pane == *pane
				&& a.agent == s.agent
				&& (a.id.is_empty() || a.id == s.id)
				&& a.at_ms.saturating_add(AWAITED_MS) > now_ms()
		});
		// Its id is told at once, and it stays awaited until it did something.
		let found = i.filter(|i| worked || a[*i].id.is_empty()).and_then(|i| {
			a[i].id = s.id.clone();
			if worked { a.remove(i) } else { a.get(i).cloned() }
		});
		if found.is_some() {
			keep(node, "awaited", a);
		}
		found
	};
	let Some(a) = found else { return };
	let o = Opened {
		key: a.key,
		id: s.id.clone(),
		at_ms: a.at_ms,
		begun: Some(worked),
		..Default::default()
	};
	if a.from == node.me {
		learn(node, &a.from, &o);
	} else {
		node.send_bg(&a.from, kind::HANDOFF_GO, &HandoffMsg::Done { opened: vec![o] }, true);
	}
}

/// Session `key` is worked in here again: its messages stay, and it may move again. What it was followed by.
pub(super) fn back(node: &Node, key: &str) -> Option<Follow> {
	lock(&node.handoff).moved.remove(key);
	let mut was = None;
	follow(node, |f| {
		was = f.remove(key);
		was.is_some()
	});
	was
}

/// Whether the messages of local session `(agent, id)` go to its successor now.
pub(crate) fn handed_over(node: &Node, (agent, id): &(String, String)) -> bool {
	let h = lock(&node.handoff);
	let f = h.plans.follow.get(&key_of(agent, id));
	f.is_some_and(|f| !f.to.id.is_empty() && f.lasts(node.cfg().handoff.follow_days))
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
		let days = node.cfg().handoff.follow_days;
		follow(&node, |f| {
			let n = f.len();
			f.retain(|_, f| f.lasts(days));
			n != f.len()
		});
		let all: Vec<Follow> = {
			let plans = &mut lock(&node.handoff).plans;
			let follow = &plans.follow;
			plans.passing.retain(|_, p| follow.values().any(|f| f.to == p.to));
			follow.values().cloned().collect()
		};
		for f in all.iter().filter(|f| !f.to.id.is_empty()) {
			pass_on_from(&node, f).await;
		}
		// The time: a message that could not go or got no answer, or whose files are still on their way.
		let wait = if lock(&node.handoff).plans.passing.is_empty() {
			LOOK_EVERY
		} else {
			PASS_AGAIN.0
		};
		tokio::select! {
			_ = changed.changed() => {}
			() = tokio::time::sleep(wait) => {}
		}
	}
}

/// What waits for the old session of `f`: what names it, and what it had not read when it was handed over.
fn unread(store: &sc_store::Store, old: &SessionAddr, f: &Follow) -> Vec<InboxRecord> {
	let s = SessionInfo {
		node: old.node.clone(),
		agent: f.agent.clone(),
		id: f.id.clone(),
		name: f.name.clone(),
		started_ms: f.started_ms,
		..Default::default()
	};
	let unread: BTreeSet<MsgId> = store.inbox_for(&s, false).iter().map(|m| m.id).collect();
	if unread.is_empty() {
		return Vec::new();
	}
	let mut all = store.inbox_all();
	all.retain(|r| {
		unread.contains(&r.item.id)
			&& (r.target.session.is_some() || r.arrived_ms <= f.at_ms)
			&& r.item.from_session.as_ref() != Some(old)
	});
	all
}

/// Pass on what waits for the old session of `f`. To another node a message goes until that node says that it has it
/// ([`received`]); until then it stays unread here.
async fn pass_on_from(node: &Arc<Node>, f: &Follow) {
	let old = SessionAddr {
		node: node.me.clone(),
		agent: f.agent.clone(),
		id: f.id.clone(),
	};
	let all = unread(&node.store, &old, f);
	let ids: BTreeSet<MsgId> = all.iter().map(|r| r.item.id).collect();
	lock(&node.handoff)
		.plans
		.passing
		.retain(|_, p| p.old != old || p.to == f.to && ids.contains(&p.of));
	let mut going = 0;
	for r in all {
		let Some(item) = crate::node::arrived(vec![r.item.clone()]).pop() else {
			continue;
		};
		let coming = item.attachments.iter().any(|a| a.path.is_empty() && a.error.is_none());
		if coming && now_ms().saturating_sub(r.arrived_ms) < FILES_WAIT.as_millis() as u64 {
			continue;
		}
		let id = sc_proto::passed_id(r.item.id, &f.to);
		let text = marked(&old, &r, node.cfg().limits.chat_text_kb.saturating_mul(1024));
		if f.to.node == node.me {
			// The same record under a new id: its sender and group still decide what it may do here.
			let of = r.item.id;
			let mut r = r;
			(r.item.id, r.item.text, r.target, r.arrived_ms) = (id, text, target_of(&f.to), now_ms());
			r.read_by.clear();
			match node.store.inbox_add(r) {
				Ok(()) => read(node, of, &old),
				Err(e) => warn!("could not pass on a message: {e:#}"),
			}
			continue;
		}
		going += 1;
		if going > PASS_AT_A_TIME || !node.mesh.reachable(&f.to.node) {
			break;
		}
		if let Err(e) = pass_one(node, f, &old, &r, id, text).await {
			debug!(to = %f.to.node, "a message was not passed on yet: {e:#}");
		}
	}
}

fn target_of(to: &SessionAddr) -> ChatTarget {
	ChatTarget {
		node: Some(to.node.clone()),
		agent: Some(to.agent.clone()),
		session: Some(to.id.clone()),
	}
}

/// Message `of` is with the successor of `old`. No receipt: the old session did not read it.
fn read(node: &Node, of: MsgId, old: &SessionAddr) {
	{
		// Ordered as every marking is (`api::mark_read`).
		let _one_at_a_time = lock(&node.wake);
		if let Err(e) = node.store.inbox_mark_read(&[of], old) {
			warn!("could not mark a message as passed on: {e:#}");
		}
	}
	node.inbox_seq.send_modify(|n| *n += 1);
}

/// Send `r` to the successor's node as message `id`, when it is time to. Not in custody: it stays here until the
/// receipt comes, and goes again without one.
async fn pass_one(
	node: &Arc<Node>,
	f: &Follow,
	old: &SessionAddr,
	r: &InboxRecord,
	id: MsgId,
	mut text: String,
) -> anyhow::Result<()> {
	let (files, first, long) = {
		let mut h = lock(&node.handoff);
		let p = h.plans.passing.entry(id).or_insert_with(|| Passing {
			of: r.item.id,
			old: old.clone(),
			to: f.to.clone(),
			since: Instant::now(),
			sent: None,
			files: None,
		});
		if !p.due() {
			return Ok(());
		}
		(p.files.clone(), p.sent.is_none(), p.since.elapsed() >= FILES_WAIT)
	};
	let item = &r.item;
	let attachments = match files {
		Some(f) => f,
		None => {
			let paths = item.attachments.iter().map(|a| a.path.clone());
			let paths: Vec<String> = paths.filter(|p| std::fs::symlink_metadata(p).is_ok()).collect();
			// Nobody reads these events.
			let (tx, _) = mpsc::channel(1);
			match paths.is_empty() {
				true => Vec::new(),
				false => match node.stash.drop_files(&f.to.node, paths, MsgId::random(), tx).await {
					Ok(a) => a,
					Err(e) if !long => return Err(e),
					Err(_) => {
						text += &format!("\n[its files did not go on: they are on {}]", node.me);
						Vec::new()
					}
				},
			}
		}
	};
	let chat = Chat {
		target: target_of(&f.to),
		from_session: item.from_session.clone().filter(|s| s.node == node.me),
		text,
		reply_to: None,
		ts_ms: now_ms(),
		attachments: attachments.clone(),
		passed_on: Some(PassedOn {
			id: item.id,
			quiet: !crate::wake::may_wake(node, item),
			group: (item.passed_on.as_ref())
				.and_then(|p| p.group.clone())
				.or_else(|| r.group.clone()),
		}),
	};
	// Before it goes: the receipt may be quick.
	if let Some(p) = lock(&node.handoff).plans.passing.get_mut(&id) {
		p.files = Some(attachments);
		p.sent = Some((Instant::now(), p.sent.map_or(1, |(_, n)| n.saturating_add(1))));
	}
	let to = Dest::Node(f.to.node.clone());
	node.mesh.send(to, kind::CHAT, to_cbor(&chat)?, false).await?;
	if first {
		crate::api::out_event(node, id, &chat);
	}
	Ok(())
}

/// A receipt from another node: its session has a message that was passed on, so the old one is done with it. One that
/// read a message made room for those that wait.
pub(crate) fn received(node: &Node, r: &ChatReceipt) {
	let p = {
		let passing = &mut lock(&node.handoff).plans.passing;
		if r.state == ReceiptState::Read {
			for p in passing.values_mut().filter(|p| p.to == r.session) {
				p.sent = p.sent.map(|(at, n)| (at, n.min(1)));
			}
		}
		match passing.get(&r.msg_id) {
			Some(p) if p.to == r.session => passing.remove(&r.msg_id),
			_ => None,
		}
	};
	if let Some(p) = p {
		read(node, p.of, &p.old);
	}
}

/// Cut `text` to `max` bytes and say so.
pub(crate) fn cut(text: &mut String, max: u64) {
	let max = usize::try_from(max).unwrap_or(usize::MAX);
	if text.len() > max {
		const CUT: &str = "\n[cut: the rest is in the inbox of the old session]";
		let mut end = max.saturating_sub(CUT.len());
		while !text.is_char_boundary(end) {
			end -= 1;
		}
		text.truncate(end);
		*text += CUT;
	}
}

/// The text of `r` as its reader at the successor gets it, in at most `max` bytes.
pub(super) fn marked(old: &SessionAddr, r: &InboxRecord, max: u64) -> String {
	let by = (r.item.from_session.as_ref()).map_or_else(|| r.item.from_node.clone(), ToString::to_string);
	let group = r.group.as_ref().map(|g| format!(" of group {g}")).unwrap_or_default();
	let mut text = format!("[passed on from {old}; sent by {by}{group}]\n{}", r.item.text);
	cut(&mut text, max);
	text
}
