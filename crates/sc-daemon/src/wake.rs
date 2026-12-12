//! Wake (DESIGN.md, Agents, Wake): what each local session's hooks last said, its native waiter, the limits, and
//! the task that types keys or sends a notice for a session no waiter serves.

use crate::node::{Node, lock};
use sc_config::WakeConfig;
use sc_proto::api::{Activity, ApiResponse, InboxItem, Pane};
use sc_proto::{MsgId, Notice, SessionAddr, SessionInfo};
use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::io::AsyncBufRead;
use tracing::debug;

/// Sessions kept at most.
const KEEP: usize = 256;
/// A `working` session without a hook event for this long may have been interrupted: `notice` may serve it.
const STALE: Duration = Duration::from_secs(600);
/// How often waiters and the task look again without news (agent processes, limits that expire).
const TICK: Duration = Duration::from_secs(2);
/// Longest `Waiter` wait: a week, the waiter's own lifetime.
pub(crate) const MAX_WAIT_S: u64 = 7 * 24 * 3600;
const HOUR: Duration = Duration::from_secs(3600);
/// A session with no known agent process is forgotten this long after its last hook event.
const FORGET: Duration = Duration::from_secs(12 * 3600);

/// Subagents of one session whose last pressure hint is remembered.
const SUBAGENTS: usize = 64;

/// A session: `(agent, id)`.
pub(crate) type Key = (String, String);

/// What the hooks of one local session last said, and its wakes.
struct Sess {
	activity: Activity,
	/// When the activity was reported.
	at: Instant,
	/// Its agent process.
	pid: Option<u32>,
	pane: Option<Pane>,
	/// The live waiter's number.
	waiter: Option<u64>,
	/// Wakes within the last hour, oldest first.
	wakes: VecDeque<Instant>,
	/// The limits held a wake back, and no woken text has said so yet.
	held: bool,
	/// Messages a wake was used for.
	handled: HashSet<MsgId>,
	/// When the pressure hint was last shown to this session's main thread (an empty name) and each subagent.
	hinted: VecDeque<(String, Instant)>,
}

impl Sess {
	fn new(activity: Activity) -> Self {
		Self {
			activity,
			at: Instant::now(),
			pid: None,
			pane: None,
			waiter: None,
			wakes: VecDeque::new(),
			held: false,
			handled: HashSet::new(),
			hinted: VecDeque::new(),
		}
	}

	/// The earliest time the limits allow the next wake; `None`: never (`per_hour = 0`).
	fn allowed_at(&mut self, now: Instant, cfg: &WakeConfig) -> Option<Instant> {
		while self.wakes.front().is_some_and(|t| now.duration_since(*t) >= HOUR) {
			self.wakes.pop_front();
		}
		let per_hour = cfg.per_hour as usize;
		if per_hour == 0 {
			return None;
		}
		let mut at = now;
		if let Some(last) = self.wakes.back() {
			// Bounded, so a huge config value cannot overflow the clock.
			at = at.max(*last + Duration::from_secs(cfg.min_gap_s.min(HOUR.as_secs())));
		}
		if self.wakes.len() >= per_hour {
			at = at.max(self.wakes[self.wakes.len() - per_hour] + HOUR);
		}
		Some(at)
	}

	/// Take one wake now if the limits allow it; else remember that they held one back.
	fn take(&mut self, now: Instant, cfg: &WakeConfig) -> Result<(), Option<Instant>> {
		match self.allowed_at(now, cfg) {
			Some(at) if at <= now => {
				self.wakes.push_back(now);
				Ok(())
			}
			later => {
				self.held = true;
				Err(later)
			}
		}
	}

	fn idle(&self) -> bool {
		self.activity != Activity::Working
	}

	/// A wake was used: the session runs a turn now, so nothing else wakes it before its next stop event.
	fn woken(&mut self, messages: &[InboxItem]) {
		self.handled.extend(messages.iter().map(|m| m.id));
		(self.activity, self.at) = (Activity::Working, Instant::now());
	}
}

/// Every local session's wake state.
#[derive(Default)]
pub(crate) struct Wake {
	sessions: HashMap<Key, Sess>,
	next_waiter: u64,
}

impl Wake {
	/// The entry for `key`, made when missing; the oldest one without a waiter goes when the map is full.
	fn entry(&mut self, key: Key, activity: Activity) -> &mut Sess {
		if !self.sessions.contains_key(&key) && self.sessions.len() >= KEEP {
			let oldest = self
				.sessions
				.iter()
				.filter(|(_, s)| s.waiter.is_none())
				.min_by_key(|(_, s)| s.at)
				.map(|(k, _)| k.clone());
			if let Some(k) = oldest {
				self.sessions.remove(&k);
			}
		}
		self.sessions.entry(key).or_insert_with(|| Sess::new(activity))
	}

	/// Whether session `key`'s subagent `sub` (empty: its main thread) may see the pressure hint at `now`, at most
	/// once per [`crate::hint::EVERY`]; with `take`, it sees it now. A session no hook reported sees none.
	pub(crate) fn hint_due(&mut self, key: &Key, sub: &str, now: Instant, take: bool) -> bool {
		let Some(s) = self.sessions.get_mut(key) else {
			return false;
		};
		s.hinted
			.retain(|(_, t)| now.saturating_duration_since(*t) < crate::hint::EVERY);
		if s.hinted.iter().any(|(k, _)| k == sub) {
			return false;
		}
		if take {
			if s.hinted.len() >= SUBAGENTS {
				s.hinted.pop_front();
			}
			s.hinted.push_back((sub.to_string(), now));
		}
		true
	}

	/// A hook reported `activity`; true when it changed.
	fn report(&mut self, key: Key, activity: Activity, pid: Option<u32>, pane: Option<Pane>) -> bool {
		let s = self.entry(key, activity);
		let changed = s.activity != activity;
		(s.activity, s.at) = (activity, Instant::now());
		s.pid = pid.or(s.pid);
		s.pane = pane.or(s.pane.take());
		changed
	}

	/// Sessions with a live waiter (they count as alive without hook events).
	pub fn waited(&self) -> HashSet<Key> {
		self.sessions
			.iter()
			.filter(|(_, s)| s.waiter.is_some())
			.map(|(k, _)| k.clone())
			.collect()
	}

	/// Drop sessions whose agent process is gone, or, with none known, that went quiet long ago.
	fn prune(&mut self) {
		self.sessions
			.retain(|_, s| s.waiter.is_some() || s.pid.map_or(s.at.elapsed() < FORGET, sc_config::os::pid_alive));
	}
}

/// Whether a message from node `from` may wake a session here: this node, a config peer outside any group, or with
/// `from_groups` a group member.
pub(crate) fn may_wake(node: &Node, from: &str) -> bool {
	let cfg = node.cfg();
	let peer = cfg.peer(from).map(|p| p.group.is_some());
	let member = || node.mesh.group_of(from).is_some();
	wakes(from == node.me, peer, member, cfg.wake.from_groups)
}

/// The sender rule. `local`: sent on this node, whose local API answers only this user, so as trusted as an own
/// peer; `peer`: a config peer, `Some(true)` when it came in through a group; `member`: a member of one of this
/// node's groups. An introduced node is none of these, and never wakes.
fn wakes(local: bool, peer: Option<bool>, member: impl Fn() -> bool, from_groups: bool) -> bool {
	match peer {
		_ if local => true,
		Some(false) => true,
		Some(true) => from_groups,
		None => from_groups && member(),
	}
}

/// The unread messages of `key` that may wake it and no wake was used for yet; prunes `handled` to unread ones.
fn candidates(node: &Node, key: &Key, handled: &mut HashSet<MsgId>) -> Vec<InboxItem> {
	let s = node.inbox_session(Some(SessionAddr {
		node: node.me.clone(),
		agent: key.0.clone(),
		id: key.1.clone(),
	}));
	let unread = node.store.inbox_for(&s, false);
	handled.retain(|id| unread.iter().any(|m| m.id == *id));
	// A session's own message (a broad target reaches its sender too) never wakes it.
	let own = |m: &InboxItem| {
		m.from_session
			.as_ref()
			.is_some_and(|f| f.node == node.me && f.agent == key.0 && f.id == key.1)
	};
	unread
		.into_iter()
		.filter(|m| !handled.contains(&m.id) && !own(m) && may_wake(node, &m.from_node))
		.collect()
}

/// A hook's `Register`: keep what it says about the session.
pub(crate) fn report(node: &Node, s: &SessionInfo, activity: Option<Activity>, pane: Option<Pane>) {
	let Some(activity) = activity else { return };
	let pane = pane.filter(|p| Pane::from_env(&p.socket, &p.pane).as_ref() == Some(p));
	let changed = lock(&node.wake).report((s.agent.clone(), s.id.clone()), activity, s.pid, pane);
	if changed {
		node.inbox_seq.send_modify(|n| *n += 1);
	}
}

/// Whether `pid` is a live process of `agent` (proof that a hook runs under that agent).
fn runs_agent(agent: &str, pid: Option<u32>) -> bool {
	let Some(a) = sc_agents::adapter(agent) else {
		return false;
	};
	pid.and_then(sc_agents::process).is_some_and(|p| a.owns(&p))
}

/// Whether agent process `pid` now names a session other than `id` (unknown: no).
fn runs_other_session(agent: &str, pid: u32, id: &str) -> bool {
	let (Some(a), Ok(home)) = (sc_agents::adapter(agent), sc_config::home_dir()) else {
		return false;
	};
	a.session_of(pid, std::path::Path::new("/"), &home)
		.is_some_and(|s| s.id != id)
}

/// The limit line, built from this node's own numbers only.
fn held_note(cfg: &WakeConfig) -> String {
	format!(
		"[shared-compute] wake limit: a session here is woken at most once per {} s and {} times an hour ([wake] in \
		 the config), so this wake waited. If two agents keep waking each other, end the exchange.",
		cfg.min_gap_s, cfg.per_hour
	)
}

/// Serve one `Waiter`: wait until the session may be woken and answer `Woken`, or answer `End`.
pub(crate) async fn waiter<R: AsyncBufRead + Unpin>(
	node: &Arc<Node>,
	session: SessionInfo,
	activity: Activity,
	pane: Option<Pane>,
	wait_s: u64,
	r: &mut R,
) -> ApiResponse {
	let has_native = sc_agents::adapter(&session.agent).is_some_and(|a| !a.wake_events().is_empty());
	if !node.cfg().wake.native
		|| !has_native
		|| activity == Activity::Working
		|| !runs_agent(&session.agent, session.pid)
	{
		return ApiResponse::End;
	}
	if node.register(session.clone()).is_err() {
		return ApiResponse::End;
	}
	let key = (session.agent.clone(), session.id.clone());
	let me = {
		let mut w = lock(&node.wake);
		w.next_waiter += 1;
		let n = w.next_waiter;
		w.report(key.clone(), activity, session.pid, pane);
		w.entry(key.clone(), activity).waiter = Some(n);
		n
	};
	node.inbox_seq.send_modify(|n| *n += 1);
	let answer = waiting(node, &key, me, wait_s.min(MAX_WAIT_S), r).await;
	let mut w = lock(&node.wake);
	if let Some(s) = w.sessions.get_mut(&key)
		&& s.waiter == Some(me)
	{
		s.waiter = None;
	}
	answer
}

async fn waiting<R: AsyncBufRead + Unpin>(node: &Node, key: &Key, me: u64, wait_s: u64, r: &mut R) -> ApiResponse {
	let mut changed = node.inbox_seq.subscribe();
	let deadline = Instant::now() + Duration::from_secs(wait_s);
	loop {
		changed.borrow_and_update();
		let now = Instant::now();
		if now >= deadline {
			return ApiResponse::End;
		}
		let cfg = node.cfg();
		let next = (now + TICK).min(deadline);
		{
			let mut w = lock(&node.wake);
			let Some(s) = w.sessions.get_mut(key) else {
				return ApiResponse::End;
			};
			if s.waiter != Some(me) || !cfg.wake.native || !s.pid.is_some_and(sc_config::os::pid_alive) {
				return ApiResponse::End;
			}
			// After `/clear` the same process runs another session: this one is gone.
			if s.pid.is_some_and(|pid| runs_other_session(&key.0, pid, &key.1)) {
				return ApiResponse::End;
			}
			if s.idle() {
				let mut handled = std::mem::take(&mut s.handled);
				let messages = candidates(node, key, &mut handled);
				s.handled = handled;
				if !messages.is_empty() {
					// Held back: the next tick looks again.
					if s.take(now, &cfg.wake).is_ok() {
						s.woken(&messages);
						let note = std::mem::take(&mut s.held).then(|| held_note(&cfg.wake));
						return ApiResponse::Woken { messages, note };
					}
				}
			}
		}
		tokio::select! {
			_ = changed.changed() => {}
			() = tokio::time::sleep_until(next.into()) => {}
			() = crate::api::closed(r) => return ApiResponse::End,
		}
	}
}

/// What the task does for a session whose messages no waiter serves.
#[derive(Debug, PartialEq, Eq)]
enum Plan {
	/// Nothing now: its hooks show them, or a waiter wakes it.
	Nothing,
	Keys,
	Notice,
}

/// The plan for a session (`keys`: this agent has `keys` turned on and a marker, and the session a pane).
fn plan(s: &Sess, now: Instant, cfg: &WakeConfig, keys: bool) -> Plan {
	if s.activity == Activity::Working && now.duration_since(s.at) < STALE {
		return Plan::Nothing;
	}
	let idle = s.idle();
	if idle && s.waiter.is_some() {
		return Plan::Nothing;
	}
	if s.activity == Activity::Stopped && keys {
		return Plan::Keys;
	}
	if cfg.notice { Plan::Notice } else { Plan::Nothing }
}

/// Type keys or send a notice for sessions that hold messages that may wake them and no waiter serves.
pub(crate) async fn task(node: Arc<Node>) {
	let mut changed = node.inbox_seq.subscribe();
	loop {
		changed.borrow_and_update();
		round(&node).await;
		tokio::select! {
			_ = changed.changed() => {}
			() = tokio::time::sleep(TICK) => {}
		}
	}
}

async fn round(node: &Arc<Node>) {
	let cfg = node.cfg();
	let mut todo: Vec<(Key, Plan, Vec<InboxItem>, bool, Instant)> = Vec::new();
	{
		let mut w = lock(&node.wake);
		w.prune();
		let now = Instant::now();
		for (key, s) in w.sessions.iter_mut() {
			let marker = sc_agents::adapter(&key.0).and_then(|a| a.prompt_marker());
			let keys = sc_agents::keys::AVAILABLE
				&& marker.is_some()
				&& cfg.wake.keys.contains(&key.0)
				&& s.pane.is_some()
				&& s.pid.is_some();
			let p = plan(s, now, &cfg.wake, keys);
			if p == Plan::Nothing {
				continue;
			}
			let mut handled = std::mem::take(&mut s.handled);
			let messages = candidates(node, key, &mut handled);
			s.handled = handled;
			if messages.is_empty() || s.take(now, &cfg.wake).is_err() {
				continue;
			}
			s.handled.extend(messages.iter().map(|m| m.id));
			let held = std::mem::take(&mut s.held);
			todo.push((key.clone(), p, messages, held, s.at));
		}
	}
	for (key, p, messages, held, at) in todo {
		if p == Plan::Keys {
			match keys(node, &key, held, at).await {
				// The typed line starts a turn.
				Ok(()) => {
					if let Some(s) = lock(&node.wake).sessions.get_mut(&key) {
						s.woken(&messages);
					}
					continue;
				}
				Err(e) => debug!(session = %key.1, "no keys: {e}"),
			}
			if !cfg.wake.notice {
				continue;
			}
		}
		notify(node, &key, &messages).await;
	}
}

/// Type the fixed line into the session's pane, all checks done now.
/// `planned`: when the plan was made after the session's stop event; any hook event since then cancels the keys.
async fn keys(node: &Arc<Node>, key: &Key, held: bool, planned: Instant) -> Result<(), String> {
	let (pane, pid) = {
		let w = lock(&node.wake);
		let s = w.sessions.get(key).ok_or("the session is gone")?;
		if s.at != planned {
			return Err("a hook event came after the stop event".into());
		}
		(s.pane.clone(), s.pid)
	};
	let (Some(pane), Some(pid)) = (pane, pid) else {
		return Err("no pane or agent process known".into());
	};
	let a = sc_agents::adapter(&key.0).ok_or("no such agent")?;
	let marker = a.prompt_marker().ok_or("no prompt marker")?;
	let line = if held {
		sc_agents::keys::KEYS_LINE_HELD
	} else {
		sc_agents::keys::KEYS_LINE
	};
	let path = node.path_env.clone();
	tokio::task::spawn_blocking(move || sc_agents::keys::type_line(&pane, pid, &|p| a.owns(p), marker, &path, line))
		.await
		.map_err(|e| e.to_string())?
}

/// A notice naming the session and the nodes its messages came from; nothing of their text.
async fn notify(node: &Arc<Node>, key: &Key, messages: &[InboxItem]) {
	let s = node.inbox_session(Some(SessionAddr {
		node: node.me.clone(),
		agent: key.0.clone(),
		id: key.1.clone(),
	}));
	let mut from: Vec<&str> = Vec::new();
	for m in messages {
		if sc_config::is_name(&m.from_node) && !from.contains(&m.from_node.as_str()) && from.len() < 3 {
			from.push(&m.from_node);
		}
	}
	let folder = std::path::Path::new(&s.cwd)
		.file_name()
		.map(|f| f.to_string_lossy().into_owned());
	let notice = Notice {
		topic: "agent-message".into(),
		title: s.name.clone().or(folder).unwrap_or_else(|| key.0.clone()),
		body: format!("a message from {} is waiting for {}", from.join(", "), s.addr()),
		urgency: "normal".into(),
		icon: key.0.clone(),
		session: Some(SessionAddr {
			node: node.me.clone(),
			agent: key.0.clone(),
			id: key.1.clone(),
		}),
		cwd: s.cwd.clone(),
		..Default::default()
	};
	if let Err(e) = crate::notice::notify(node, notice, Some("active".into())).await {
		debug!(session = %key.1, "wake notice not shown: {e:#}");
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	fn cfg(min_gap_s: u64, per_hour: u32) -> WakeConfig {
		WakeConfig {
			min_gap_s,
			per_hour,
			..Default::default()
		}
	}

	#[test]
	fn limits_space_wakes_and_count_them_per_hour() {
		let c = cfg(60, 3);
		let mut s = Sess::new(Activity::Stopped);
		let t0 = Instant::now();
		assert_eq!(s.take(t0, &c), Ok(()));
		assert!(!s.held);
		assert_eq!(
			s.take(t0 + Duration::from_secs(59), &c),
			Err(Some(t0 + Duration::from_secs(60)))
		);
		assert!(s.held, "a held wake is remembered, to be said once");
		assert_eq!(s.take(t0 + Duration::from_secs(60), &c), Ok(()));
		assert_eq!(s.take(t0 + Duration::from_secs(120), &c), Ok(()));
		// The fourth within the hour waits for the first to be an hour old.
		assert_eq!(s.take(t0 + Duration::from_secs(180), &c), Err(Some(t0 + HOUR)));
		assert_eq!(s.take(t0 + HOUR, &c), Ok(()));
		assert_eq!(
			Sess::new(Activity::Stopped).take(t0, &cfg(0, 0)),
			Err(None),
			"per_hour 0: never"
		);
	}

	#[test]
	fn the_plan_follows_the_session_state() {
		let c = WakeConfig::default();
		let mut s = Sess::new(Activity::Working);
		let now = s.at;
		assert_eq!(
			plan(&s, now, &c, true),
			Plan::Nothing,
			"a working session sees it at its next hook"
		);
		assert_eq!(
			plan(&s, now + STALE, &c, true),
			Plan::Notice,
			"an interrupted turn gets a notice, never keys"
		);
		s.activity = Activity::Stopped;
		assert_eq!(plan(&s, now, &c, true), Plan::Keys);
		assert_eq!(plan(&s, now, &c, false), Plan::Notice);
		s.activity = Activity::Started;
		assert_eq!(plan(&s, now, &c, true), Plan::Notice, "keys only after a stop event");
		s.waiter = Some(1);
		assert_eq!(plan(&s, now, &c, true), Plan::Nothing, "the waiter wakes it");
		s.activity = Activity::Working;
		assert_eq!(
			plan(&s, now + STALE, &c, true),
			Plan::Notice,
			"a waiter does not fire mid-turn"
		);
		let off = WakeConfig {
			notice: false,
			..Default::default()
		};
		s.waiter = None;
		s.activity = Activity::Started;
		assert_eq!(plan(&s, now, &off, true), Plan::Nothing);
	}

	#[test]
	fn the_map_is_bounded_and_keeps_waited_sessions() {
		let mut w = Wake::default();
		w.entry(("claude".into(), "waited".into()), Activity::Stopped).waiter = Some(1);
		for i in 0..KEEP + 10 {
			w.report(("claude".into(), format!("s{i}")), Activity::Working, None, None);
		}
		assert_eq!(w.sessions.len(), KEEP);
		assert!(w.waited().contains(&("claude".to_string(), "waited".to_string())));
		// A session whose agent process is gone is dropped; one with a waiter stays until the waiter ends.
		// A short-lived process on every OS: this test binary listing its tests. Dropped before the check, since an
		// open handle keeps an ended process in Windows' table.
		let dead = {
			let mut gone = std::process::Command::new(std::env::current_exe().unwrap())
				.arg("--list")
				.stdout(std::process::Stdio::null())
				.stderr(std::process::Stdio::null())
				.spawn()
				.unwrap();
			gone.wait().unwrap();
			gone.id()
		};
		w.report(("codex".into(), "dead".into()), Activity::Stopped, Some(dead), None);
		w.prune();
		assert!(!w.sessions.contains_key(&("codex".to_string(), "dead".to_string())));
		assert!(w.sessions.contains_key(&("claude".to_string(), "waited".to_string())));
	}

	#[test]
	fn the_hint_shows_once_per_interval_to_each_subagent_of_a_known_session() {
		let mut w = Wake::default();
		let key: Key = ("claude".into(), "s".into());
		let t0 = Instant::now();
		assert!(!w.hint_due(&key, "", t0, true), "no hook reported the session");
		w.report(key.clone(), Activity::Working, None, None);
		assert!(
			w.hint_due(&key, "", t0, false) && w.hint_due(&key, "", t0, false),
			"asking takes nothing"
		);
		assert!(w.hint_due(&key, "", t0, true));
		assert!(
			!w.hint_due(&key, "", t0 + crate::hint::EVERY / 2, true),
			"within the interval"
		);
		assert!(
			w.hint_due(&key, "a1", t0, true) && !w.hint_due(&key, "a1", t0, true),
			"each subagent once"
		);
		assert!(w.hint_due(&key, "", t0 + crate::hint::EVERY, true), "again after it");
		for i in 0..SUBAGENTS * 2 {
			w.hint_due(&key, &format!("x{i}"), t0, true);
		}
		assert_eq!(w.sessions[&key].hinted.len(), SUBAGENTS);
	}

	#[test]
	fn local_sessions_and_own_peers_wake_and_group_members_only_when_allowed() {
		let yes = || true;
		let no = || false;
		assert!(wakes(true, None, no, false), "a session on this node");
		assert!(wakes(false, Some(false), no, false), "a config peer");
		assert!(
			!wakes(false, Some(true), yes, false),
			"a peer that joined through a group"
		);
		assert!(!wakes(false, None, yes, false), "a group member");
		assert!(!wakes(false, None, no, false), "an introduced node");
		assert!(
			wakes(false, Some(true), yes, true) && wakes(false, None, yes, true),
			"from_groups"
		);
		assert!(
			!wakes(false, None, no, true),
			"an introduced node, even with from_groups"
		);
	}

	#[test]
	fn held_note_is_this_nodes_own_text() {
		let n = held_note(&cfg(60, 20));
		assert!(n.starts_with("[shared-compute] wake limit:") && n.contains("60 s") && n.contains("20 times"));
		assert!(!n.contains(sc_agents::NOT_YOUR_USER) && !n.contains("\n"));
	}
}
