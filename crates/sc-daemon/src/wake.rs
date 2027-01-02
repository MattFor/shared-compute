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
use tracing::{debug, warn};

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
/// Longest subagent name, in bytes: the hook cuts it to 128 characters of at most 4 bytes.
const SUBAGENT_LEN: usize = 4 * 128;
/// After a start or stop event, how long a session with a native waiter to come gets no notice: the waiter
/// registers up to 3 s after its event.
const GRACE: Duration = Duration::from_secs(5);

/// A session: `(agent, id)`.
pub(crate) type Key = (String, String);

/// What the hooks of one local session last said, and its wakes.
struct Sess {
	activity: Activity,
	/// When the activity was reported.
	at: Instant,
	/// The wall clock (ms) of the event that reported it: a waiter's older event does not overwrite a hook's newer one.
	at_ms: u64,
	/// Its agent process.
	pid: Option<u32>,
	pane: Option<Pane>,
	/// The model it runs on, as its hooks last named it.
	model: Option<String>,
	/// Background tasks and scheduled prompts it had at its last stop event.
	background: u32,
	/// The live waiter's number.
	waiter: Option<u64>,
	/// Wakes within the last hour, oldest first.
	wakes: VecDeque<Instant>,
	/// When this daemon started: the gap holds from it as from a wake, so a restart does not wake at once.
	boot: Option<Instant>,
	/// Wakes since a person last prompted the session (`[wake] unattended`).
	unattended: u32,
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
			at_ms: 0,
			pid: None,
			pane: None,
			model: None,
			background: 0,
			waiter: None,
			wakes: VecDeque::new(),
			boot: None,
			unattended: 0,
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
		// Bounded, so a huge config value cannot overflow the clock.
		let gap = Duration::from_secs(cfg.min_gap_s.min(HOUR.as_secs()));
		let mut at = now;
		if let Some(last) = self.wakes.back() {
			at = at.max(*last + gap);
		}
		if self.wakes.len() >= per_hour {
			at = at.max(self.wakes[self.wakes.len() - per_hour] + HOUR);
		}
		Some(at)
	}

	/// Take one wake now if the limits allow it; else remember that they held one back. The gap after the daemon's
	/// start delays a wake too, without counting as a limit that held it.
	fn take(&mut self, now: Instant, cfg: &WakeConfig) -> Result<(), Option<Instant>> {
		let after_boot = self
			.boot
			.map(|b| b + Duration::from_secs(cfg.min_gap_s.min(HOUR.as_secs())));
		match self.allowed_at(now, cfg) {
			Some(at) if at <= now => match after_boot.filter(|b| *b > now) {
				Some(b) => Err(Some(b)),
				None => {
					self.wakes.push_back(now);
					Ok(())
				}
			},
			later => {
				self.held = true;
				Err(later)
			}
		}
	}

	/// Woken `unattended` times in a row with no person's prompt: notices only until one.
	fn capped(&self, cfg: &WakeConfig) -> bool {
		cfg.unattended > 0 && self.unattended >= cfg.unattended
	}

	fn idle(&self) -> bool {
		self.activity != Activity::Working
	}

	/// A wake was used: the session runs a turn now, so nothing else wakes it before its next stop event. True when
	/// it was the last one before a person prompts the session again.
	fn woken(&mut self, messages: &[InboxItem], cfg: &WakeConfig) -> bool {
		self.handled.extend(messages.iter().map(|m| m.id));
		(self.activity, self.at, self.at_ms) = (Activity::Working, Instant::now(), sc_proto::now_ms());
		self.unattended = self.unattended.saturating_add(1);
		self.capped(cfg)
	}
}

/// Every local session's wake state.
#[derive(Default)]
pub(crate) struct Wake {
	sessions: HashMap<Key, Sess>,
	next_waiter: u64,
	/// When this daemon started (`None` in unit tests).
	boot: Option<Instant>,
	/// The last session found with its waiter in the foreground, and when (wall clock, ms).
	foreground: Option<(Key, u64)>,
}

impl Wake {
	/// The state of a daemon starting now: every session counts as woken at this moment (`min_gap_s`).
	pub(crate) fn started() -> Self {
		Self {
			boot: Some(Instant::now()),
			..Self::default()
		}
	}

	/// The entry for `key`, made when missing. When the map is full the oldest one without a waiter goes, else the
	/// oldest one (its waiter then ends).
	fn entry(&mut self, key: Key, activity: Activity) -> &mut Sess {
		if !self.sessions.contains_key(&key) && self.sessions.len() >= KEEP {
			let oldest = self
				.sessions
				.iter()
				.min_by_key(|(_, s)| (s.waiter.is_some(), s.at))
				.map(|(k, _)| k.clone());
			if let Some(k) = oldest {
				self.sessions.remove(&k);
			}
		}
		let boot = self.boot;
		self.sessions.entry(key).or_insert_with(|| Sess {
			boot,
			..Sess::new(activity)
		})
	}

	/// Whether a new waiter for `key` fits: its session is known, or the map has room, or a session without a waiter
	/// can go. A full map of waiters takes no more.
	fn room_for_waiter(&self, key: &Key) -> bool {
		self.sessions.contains_key(key)
			|| self.sessions.len() < KEEP
			|| self.sessions.values().any(|s| s.waiter.is_none())
	}

	/// Whether session `key`'s subagent `sub` (empty: its main thread) may see the pressure hint at `now`, at most
	/// once per [`crate::hint::EVERY`]; with `take`, it sees it now. A session no hook reported sees none, and nor
	/// does a subagent name longer than [`SUBAGENT_LEN`].
	pub(crate) fn hint_due(&mut self, key: &Key, sub: &str, now: Instant, take: bool) -> bool {
		let Some(s) = self.sessions.get_mut(key).filter(|_| sub.len() <= SUBAGENT_LEN) else {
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

	/// A hook or a waiter reported; true when the activity changed. A waiter's report older than the last report (a
	/// waiter that reconnects after a restart, mid-turn) keeps the activity; one with no time (an older waiter) applies.
	fn report(&mut self, key: Key, r: Report) -> bool {
		let s = self.entry(key, r.activity);
		let newer = !r.waiter || r.at_ms == 0 || r.at_ms >= s.at_ms;
		let changed = newer && s.activity != r.activity;
		if newer {
			(s.activity, s.at, s.at_ms) = (r.activity, Instant::now(), s.at_ms.max(r.at_ms));
		}
		s.pid = r.pid.or(s.pid);
		// A hook names the pane its session runs in now, none included (a Codex terminal UI not found).
		s.pane = if r.waiter { r.pane.or(s.pane.take()) } else { r.pane };
		if r.person {
			s.unattended = 0;
		}
		changed
	}

	/// A session's tmux pane and when its hooks last reported (wall clock, ms), as handoff stages it.
	pub(crate) fn seen(&self, k: &Key) -> Option<(Option<Pane>, u64)> {
		self.sessions.get(k).map(|s| (s.pane.clone(), s.at_ms))
	}

	/// When the session's last turn ended (wall clock, ms) and the background work it then had; `None` while one runs,
	/// and when its hooks did not say. A start event is no end: a compaction in the middle of a turn fires one.
	pub(crate) fn turn_over(&self, k: &Key) -> Option<(u64, u32)> {
		let s = self.sessions.get(k).filter(|s| s.activity == Activity::Stopped)?;
		Some((s.at_ms, s.background))
	}

	/// Whether the last hook of session `k` showed a turn that runs.
	pub(crate) fn working(&self, k: &Key) -> bool {
		self.sessions.get(k).is_some_and(|s| s.activity == Activity::Working)
	}

	/// A hook event of session `k` named its background work.
	pub(crate) fn set_background(&mut self, k: &Key, n: u32) {
		if let Some(s) = self.sessions.get_mut(k) {
			s.background = n;
		}
	}

	/// The model a session runs on, when its hooks named it.
	pub(crate) fn model(&self, k: &Key) -> Option<String> {
		self.sessions.get(k)?.model.clone()
	}

	/// A hook of session `k` named its model.
	pub(crate) fn set_model(&mut self, k: &Key, model: String) {
		if let Some(s) = self.sessions.get_mut(k).filter(|_| sc_agents::plain_model(&model)) {
			s.model = Some(model);
		}
	}

	/// Why native wake was last found off here, for `status`.
	pub(crate) fn foreground_line(&self) -> Option<String> {
		self.foreground.as_ref().map(|((agent, id), at)| {
			let ago = sc_proto::now_ms().saturating_sub(*at) / 60_000;
			format!(
				"native wake off for {agent}:{id} ({ago} min ago): the agent is too old to run its waiter in the \
				 background (it would wait on it in the foreground), so it gets notices instead; update the agent"
			)
		})
	}

	/// Sessions with a live waiter (they count as alive without hook events).
	pub fn waited(&self) -> HashSet<Key> {
		self.sessions
			.iter()
			.filter(|(_, s)| s.waiter.is_some())
			.map(|(k, _)| k.clone())
			.collect()
	}

	/// Whether another session of `key`'s agent reported `key`'s agent process since `key` did: a process runs one
	/// session at a time (Codex's `/new`), so its pane is no longer `key`'s.
	fn superseded(&self, key: &Key) -> bool {
		let Some(s) = self.sessions.get(key).filter(|s| s.pid.is_some()) else {
			return false;
		};
		self.sessions
			.iter()
			.any(|(k, o)| k != key && k.0 == key.0 && o.pid == s.pid && o.at >= s.at)
	}

	/// Drop sessions whose agent process is gone, or, with none known, that went quiet long ago.
	fn prune(&mut self) {
		self.sessions
			.retain(|_, s| s.waiter.is_some() || s.pid.map_or(s.at.elapsed() < FORGET, sc_config::os::pid_alive));
	}
}

/// Whether a message from node `from` may wake a session here: this node, a config peer outside any group, or with
/// `from_groups` a group member.
pub(crate) fn may_wake(node: &Node, m: &InboxItem) -> bool {
	let (cfg, from) = (node.cfg(), m.from_node.as_str());
	let peer = cfg.peer(from).map(|p| p.group.is_some());
	let member = || node.mesh.group_of(from).is_some();
	wakes(from == node.me, peer, member, cfg.wake.from_groups)
		&& first_wakes(m.passed_on.as_ref(), cfg.wake.from_groups)
}

/// Whether the first sender of a message that was passed on may wake a session here: the node that passed it on
/// vouches for itself only.
fn first_wakes(p: Option<&sc_proto::PassedOn>, from_groups: bool) -> bool {
	p.is_none_or(|p| !p.quiet && (p.group.is_none() || from_groups))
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
	// Its messages wake its successor.
	if crate::handoff::handed_over(node, key) {
		return Vec::new();
	}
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
		.filter(|m| !handled.contains(&m.id) && !own(m) && may_wake(node, m))
		.collect()
}

/// What a hook or a waiter says about a session.
struct Report {
	activity: Activity,
	/// Wall clock (ms) of the hook event.
	at_ms: u64,
	pid: Option<u32>,
	pane: Option<Pane>,
	/// A person prompted the session.
	person: bool,
	/// From a waiter, whose event may be older than what hooks said since.
	waiter: bool,
}

/// A hook's `Register`: keep what it says about the session.
pub(crate) fn report(node: &Node, s: &SessionInfo, activity: Option<Activity>, pane: Option<Pane>, person: bool) {
	let Some(activity) = activity else { return };
	let pane = pane.filter(|p| Pane::from_env(&p.socket, &p.pane).as_ref() == Some(p));
	let r = Report {
		activity,
		at_ms: sc_proto::now_ms(),
		pid: s.pid,
		pane,
		person,
		waiter: false,
	};
	if lock(&node.wake).report((s.agent.clone(), s.id.clone()), r) {
		node.inbox_seq.send_modify(|n| *n += 1);
	}
}

pub(crate) fn ensure_started_ms(session: &mut SessionInfo, previous: Option<&SessionInfo>) {
	if session.started_ms.is_none() {
		session.started_ms = previous.and_then(|s| s.started_ms).or(Some(sc_proto::now_ms()));
	}
}

/// A waiter found its hook in the foreground and ended at the session's stop event (`at_ms`): the session is idle
/// with no waiter, so it gets notices. Said in the log (not again while the same session repeats it) and in `status`.
pub(crate) fn foreground(node: &Node, s: &SessionInfo, at_ms: u64) {
	let mut session = s.clone();
	let existing = node
		.sessions()
		.into_iter()
		.find(|x| x.agent == session.agent && x.id == session.id);
	ensure_started_ms(&mut session, existing.as_ref());
	if !runs_agent(&session.agent, session.pid) || node.register(session.clone()).is_err() {
		return;
	}
	let key = (session.agent.clone(), session.id.clone());
	let r = Report {
		activity: Activity::Stopped,
		at_ms,
		pid: session.pid,
		pane: None,
		person: false,
		waiter: true,
	};
	let mut w = lock(&node.wake);
	let changed = w.report(key.clone(), r);
	// Its start waiter runs in the foreground too: a wake through it would reach the terminal, not the model.
	if let Some(s) = w.sessions.get_mut(&key) {
		s.waiter = None;
	}
	if w.foreground.as_ref().is_none_or(|(k, _)| *k != key) {
		warn!(
			session = %key.1,
			"native wake is off for this {} session: the agent is too old to run its waiter in the background (it \
			 would wait on it in the foreground), so it gets notices instead; update the agent",
			key.0
		);
	}
	w.foreground = Some((key, sc_proto::now_ms()));
	drop(w);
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

/// The session agent process `pid` names now (its session record), if known.
fn session_named(agent: &str, pid: u32) -> Option<String> {
	let (a, home) = (sc_agents::adapter(agent)?, sc_config::home_dir().ok()?);
	a.session_of(pid, std::path::Path::new("/"), &home).map(|s| s.id)
}

/// Whether agent process `pid` now names a session other than `id` (unknown: no).
fn runs_other_session(agent: &str, pid: u32, id: &str) -> bool {
	session_named(agent, pid).is_some_and(|s| s != id)
}

/// The limit line, built from this node's own numbers only.
fn held_note(cfg: &WakeConfig) -> String {
	format!(
		"[shared-compute] wake limit: a session here is woken at most once per {} s and {} times an hour ([wake] in \
		 the config), so this wake waited. If two agents keep waking each other, end the exchange.",
		cfg.min_gap_s, cfg.per_hour
	)
}

/// The line that opens the last wake before a person prompts the session again, from this node's own numbers.
fn last_note(cfg: &WakeConfig) -> String {
	format!(
		"[shared-compute] this is the last wake until a person prompts this session: it was woken {} times in a row \
		 without one ([wake] unattended in the config). End any exchange with other agents now.",
		cfg.unattended
	)
}

/// The hook event that started a waiter.
pub(crate) struct WaiterEvent {
	pub activity: Activity,
	/// When it fired (wall clock).
	pub at_ms: u64,
	pub background: u32,
}

/// Serve one `Waiter`: wait until the session may be woken and answer `Woken`, or answer `End`.
pub(crate) async fn waiter<R: AsyncBufRead + Unpin>(
	node: &Arc<Node>,
	mut session: SessionInfo,
	event: WaiterEvent,
	pane: Option<Pane>,
	wait_s: u64,
	r: &mut R,
) -> ApiResponse {
	let WaiterEvent {
		activity,
		at_ms,
		background,
	} = event;
	let has_native = sc_agents::adapter(&session.agent).is_some_and(|a| !a.wake_events().is_empty());
	let cfg = node.cfg();
	// Only for a live process of the agent whose own session record names this session.
	if !has_native
		|| activity == Activity::Working
		|| !runs_agent(&session.agent, session.pid)
		|| !session
			.pid
			.is_some_and(|pid| session_named(&session.agent, pid).is_some_and(|s| s == session.id))
	{
		return ApiResponse::End;
	}
	let key = (session.agent.clone(), session.id.clone());
	let existing = node
		.sessions()
		.into_iter()
		.find(|x| x.agent == session.agent && x.id == session.id);
	ensure_started_ms(&mut session, existing.as_ref());
	if !lock(&node.wake).room_for_waiter(&key) || node.register(session.clone()).is_err() {
		return ApiResponse::End;
	}
	// The stop hook of an agent with waiters is the waiter alone. Its turn ended with an answer (`sc_agents::worked`).
	crate::handoff::seen(node, &session, pane.as_ref(), activity == Activity::Stopped, false);
	let me = {
		let mut w = lock(&node.wake);
		let r = Report {
			activity,
			at_ms,
			pid: session.pid,
			pane,
			person: false,
			waiter: true,
		};
		// Reported even when this waiter ends below: a session woken too often in a row is idle, for its notice, and
		// one that was handed over ends with its turn.
		w.report(key.clone(), r);
		// Not what a later event said since.
		if w.turn_over(&key).is_some_and(|(at, _)| at == at_ms) {
			w.set_background(&key, background);
		}
		let capped = !cfg.wake.native || w.sessions.get(&key).is_none_or(|s| s.capped(&cfg.wake));
		// A stop waiter in the background: its agent no longer runs waiters in the foreground.
		if !capped && activity == Activity::Stopped && w.foreground.as_ref().is_some_and(|((a, _), _)| *a == key.0) {
			w.foreground = None;
		}
		// A start waiter of an agent that runs its waiters in the foreground would show a wake to no model.
		let shown = activity == Activity::Stopped || w.foreground.as_ref().is_none_or(|((a, _), _)| *a != key.0);
		w.next_waiter += 1;
		let n = w.next_waiter;
		if let Some(s) = w.sessions.get_mut(&key).filter(|_| !capped && shown) {
			s.waiter = Some(n);
		}
		(!capped && shown).then_some(n)
	};
	node.inbox_seq.send_modify(|n| *n += 1);
	let Some(me) = me else {
		return ApiResponse::End;
	};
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
			// After `/clear` the same process runs another session: this one is gone. One woken too often in a row
			// gets notices only.
			if s.pid.is_some_and(|pid| runs_other_session(&key.0, pid, &key.1)) || s.capped(&cfg.wake) {
				return ApiResponse::End;
			}
			if s.idle() {
				let mut handled = std::mem::take(&mut s.handled);
				let messages = candidates(node, key, &mut handled);
				s.handled = handled;
				if !messages.is_empty() {
					// Held back: the next tick looks again.
					if s.take(now, &cfg.wake).is_ok() {
						let last = s.woken(&messages, &cfg.wake).then(|| last_note(&cfg.wake));
						let held = std::mem::take(&mut s.held).then(|| held_note(&cfg.wake));
						let note = last.into_iter().chain(held).reduce(|a, b| format!("{a} {b}"));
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

/// The plan for a session (`keys`: this agent has `keys` turned on and a marker, and the session a pane; `native`:
/// native wake is on and the agent has wake events).
fn plan(s: &Sess, now: Instant, cfg: &WakeConfig, keys: bool, native: bool) -> Plan {
	let age = now.duration_since(s.at);
	if s.activity == Activity::Working && age < STALE {
		return Plan::Nothing;
	}
	// Its waiter registers a few seconds after the event: a notice now would take the wake from it.
	if native && s.idle() && s.waiter.is_none() && age < GRACE {
		return Plan::Nothing;
	}
	let notice = if cfg.notice { Plan::Notice } else { Plan::Nothing };
	if s.capped(cfg) {
		return notice;
	}
	if s.idle() && s.waiter.is_some() {
		return Plan::Nothing;
	}
	if s.activity == Activity::Stopped && keys {
		return Plan::Keys;
	}
	notice
}

/// One session's turn in a round of the task.
struct Todo {
	key: Key,
	plan: Plan,
	messages: Vec<InboxItem>,
	/// The keys line.
	line: &'static str,
	/// When the session's stop event was reported (`Sess::at`).
	at: Instant,
	/// Woken too often in a row: the notice says why it got no wake.
	capped: bool,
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
	let mut todo: Vec<Todo> = Vec::new();
	{
		let mut w = lock(&node.wake);
		w.prune();
		let now = Instant::now();
		for (key, s) in w.sessions.iter_mut() {
			let a = sc_agents::adapter(&key.0);
			let wanted = sc_agents::keys::AVAILABLE
				&& a.as_ref().and_then(|a| a.prompt_marker()).is_some()
				&& cfg.wake.keys.contains(&key.0);
			let keys = wanted && s.pane.is_some() && s.pid.is_some();
			let native = cfg.wake.native && a.is_some_and(|a| !a.wake_events().is_empty());
			let plan = plan(s, now, &cfg.wake, keys, native);
			if plan == Plan::Nothing {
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
			let last = cfg.wake.unattended > 0 && s.unattended.saturating_add(1) >= cfg.wake.unattended;
			let line = match (last, held) {
				(true, _) => sc_agents::keys::KEYS_LINE_LAST,
				(false, true) => sc_agents::keys::KEYS_LINE_HELD,
				(false, false) => sc_agents::keys::KEYS_LINE,
			};
			let capped = s.capped(&cfg.wake);
			if wanted && !keys && plan == Plan::Notice && s.activity == Activity::Stopped {
				debug!(
					session = %key.1,
					"no keys: its hooks named no tmux pane or agent process (run outside tmux, or under a server such as \
					 Codex's app server with no single terminal UI of the agent in the session's folder)"
				);
			}
			todo.push(Todo {
				key: key.clone(),
				plan,
				messages,
				line,
				at: s.at,
				capped,
			});
		}
	}
	for t in todo {
		if t.plan == Plan::Keys {
			match keys(node, &t.key, t.line, t.at).await {
				// The typed line starts a turn.
				Ok(()) => {
					if let Some(s) = lock(&node.wake).sessions.get_mut(&t.key) {
						s.woken(&t.messages, &cfg.wake);
					}
					continue;
				}
				Err(e) => debug!(session = %t.key.1, "no keys: {e}"),
			}
			if !cfg.wake.notice {
				continue;
			}
		}
		notify(node, &t.key, &t.messages, t.capped.then_some(cfg.wake.unattended)).await;
	}
}

/// Type `line` into the session's pane, all checks done now.
/// `planned`: when the session's stop event was reported (`Sess::at`); any hook event since then cancels the keys.
async fn keys(node: &Arc<Node>, key: &Key, line: &'static str, planned: Instant) -> Result<(), String> {
	let (pane, pid) = {
		let w = lock(&node.wake);
		let s = w.sessions.get(key).ok_or("the session is gone")?;
		if s.at != planned {
			return Err("a hook event came after the stop event".into());
		}
		if w.superseded(key) {
			return Err("a newer session of the agent reported its agent process".into());
		}
		(s.pane.clone(), s.pid)
	};
	let (Some(pane), Some(pid)) = (pane, pid) else {
		return Err("no pane or agent process known".into());
	};
	let a = sc_agents::adapter(&key.0).ok_or("no such agent")?;
	let marker = a.prompt_marker().ok_or("no prompt marker")?;
	let path = node.path_env();
	let (node, key) = (Arc::clone(node), key.clone());
	// An agent may draw its prompt only after its stop hook: look again until SETTLE after the stop event.
	let again = move || {
		if lock(&node.wake).sessions.get(&key).is_none_or(|s| s.at != planned) {
			Err("a hook event came after the stop event")
		} else if planned.elapsed() >= sc_agents::keys::SETTLE {
			Err("the pane shows no empty prompt")
		} else {
			Ok(())
		}
	};
	tokio::task::spawn_blocking(move || {
		sc_agents::keys::type_line(&pane, pid, &|p| a.owns(p), &again, marker, &path, line)
	})
	.await
	.map_err(|e| e.to_string())?
}

/// A notice naming the session and the nodes its messages came from; nothing of their text. `capped`: the session
/// was woken this many times in a row with no prompt from a person, so it got no wake.
async fn notify(node: &Arc<Node>, key: &Key, messages: &[InboxItem], capped: Option<u32>) {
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
	let why = capped.map_or_else(String::new, |n| {
		format!("; no wake: it was woken {n} times in a row with no prompt from a person ([wake] unattended)")
	});
	let notice = Notice {
		topic: "agent-message".into(),
		title: s.name.clone().or(folder).unwrap_or_else(|| key.0.clone()),
		body: format!("a message from {} is waiting for {}{why}", from.join(", "), s.addr()),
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

	/// What a hook reports now.
	fn hook(activity: Activity, pid: Option<u32>) -> Report {
		Report {
			activity,
			at_ms: sc_proto::now_ms(),
			pid,
			pane: None,
			person: false,
			waiter: false,
		}
	}

	#[test]
	fn a_compaction_within_a_turn_does_not_end_it() {
		let (mut w, k) = (Wake::default(), ("claude".to_string(), "s".to_string()));
		for (activity, over) in [
			(Activity::Started, false),
			(Activity::Working, false),
			(Activity::Started, false),
			(Activity::Working, false),
			(Activity::Stopped, true),
		] {
			w.report(k.clone(), hook(activity, None));
			assert_eq!(w.turn_over(&k).is_some(), over, "{activity:?}");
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
			plan(&s, now, &c, true, false),
			Plan::Nothing,
			"a working session sees it at its next hook"
		);
		assert_eq!(
			plan(&s, now + STALE, &c, true, false),
			Plan::Notice,
			"an interrupted turn gets a notice, never keys"
		);
		s.activity = Activity::Stopped;
		assert_eq!(plan(&s, now, &c, true, false), Plan::Keys);
		assert_eq!(plan(&s, now, &c, false, false), Plan::Notice);
		s.activity = Activity::Started;
		assert_eq!(
			plan(&s, now, &c, true, false),
			Plan::Notice,
			"keys only after a stop event"
		);
		s.waiter = Some(1);
		assert_eq!(plan(&s, now, &c, true, false), Plan::Nothing, "the waiter wakes it");
		s.activity = Activity::Working;
		assert_eq!(
			plan(&s, now + STALE, &c, true, false),
			Plan::Notice,
			"a waiter does not fire mid-turn"
		);
		let off = WakeConfig {
			notice: false,
			..Default::default()
		};
		s.waiter = None;
		s.activity = Activity::Started;
		assert_eq!(plan(&s, now, &off, true, false), Plan::Nothing);
	}

	/// Claude Code's start waiter registers 2 s after the start hook, its stop waiter up to 3 s after the stop hook: a
	/// message in between waits for it, and gets a notice only when no waiter came.
	#[test]
	fn a_native_session_gets_no_notice_before_its_waiter_registers() {
		let c = WakeConfig::default();
		for activity in [Activity::Started, Activity::Stopped] {
			let s = Sess::new(activity);
			let now = s.at;
			assert_eq!(plan(&s, now + Duration::from_secs(1), &c, false, true), Plan::Nothing);
			assert_eq!(plan(&s, now + Duration::from_secs(6), &c, false, true), Plan::Notice);
			assert_eq!(
				plan(&s, now + Duration::from_secs(1), &c, false, false),
				Plan::Notice,
				"an agent with no waiter gets its notice at once"
			);
		}
	}

	#[test]
	fn the_map_is_bounded_and_keeps_waited_sessions() {
		let mut w = Wake::default();
		w.entry(("claude".into(), "waited".into()), Activity::Stopped).waiter = Some(1);
		for i in 0..KEEP + 10 {
			w.report(("claude".into(), format!("s{i}")), hook(Activity::Working, None));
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
		w.report(("codex".into(), "dead".into()), hook(Activity::Stopped, Some(dead)));
		w.prune();
		assert!(!w.sessions.contains_key(&("codex".to_string(), "dead".to_string())));
		assert!(w.sessions.contains_key(&("claude".to_string(), "waited".to_string())));
	}

	#[test]
	fn the_map_stays_bounded_when_every_session_has_a_waiter() {
		let mut w = Wake::default();
		for i in 0..KEEP + 10 {
			w.entry(("claude".into(), format!("w{i}")), Activity::Stopped).waiter = Some(i as u64);
		}
		assert!(w.sessions.len() <= KEEP, "{} sessions kept", w.sessions.len());
		let (known, new) = (
			("claude".to_string(), "w20".to_string()),
			("claude".to_string(), "x".to_string()),
		);
		assert!(
			w.room_for_waiter(&known) && !w.room_for_waiter(&new),
			"a full map of waiters takes no new one"
		);
	}

	/// The daemon restarts mid-turn: the turn's next hook says `working`, then the waiter reconnects with its stop
	/// event. The session must stay working, so no message wakes it mid-turn.
	#[test]
	fn a_waiter_that_reconnects_mid_turn_keeps_the_session_working() {
		let mut w = Wake::default();
		let key: Key = ("claude".into(), "s".into());
		let stop = sc_proto::now_ms() - 60_000;
		w.report(key.clone(), hook(Activity::Working, None));
		let again = Report {
			at_ms: stop,
			waiter: true,
			..hook(Activity::Stopped, None)
		};
		assert!(!w.report(key.clone(), again));
		assert_eq!(w.sessions[&key].activity, Activity::Working);
		// A waiter for a newer event (the turn ended) is newer than the hook.
		let fresh = Report {
			at_ms: sc_proto::now_ms() + 1,
			waiter: true,
			..hook(Activity::Stopped, None)
		};
		assert!(w.report(key.clone(), fresh));
		assert_eq!(w.sessions[&key].activity, Activity::Stopped);
		// A waiter that sends no time (one older than this daemon) is applied, as before.
		w.report(key.clone(), hook(Activity::Working, None));
		let untimed = Report {
			at_ms: 0,
			waiter: true,
			..hook(Activity::Stopped, None)
		};
		assert!(w.report(key.clone(), untimed));
	}

	/// After a restart every session counts as woken when the daemon started, so `min_gap_s` holds across it.
	#[test]
	fn a_restarted_daemon_waits_the_gap_before_any_wake() {
		let c = cfg(60, 20);
		let mut w = Wake::started();
		let boot = w.boot.unwrap();
		let s = w.entry(("claude".into(), "s".into()), Activity::Stopped);
		assert_eq!(
			s.take(boot + Duration::from_secs(1), &c),
			Err(Some(boot + Duration::from_secs(60)))
		);
		assert!(!s.held, "no limit note for it");
		assert_eq!(s.take(boot + Duration::from_secs(60), &c), Ok(()));
		assert_eq!(
			Wake::default()
				.entry(("claude".into(), "s".into()), Activity::Stopped)
				.take(boot, &c),
			Ok(())
		);
	}

	#[test]
	fn wakes_in_a_row_stop_at_the_cap_until_a_person_prompts() {
		let c = WakeConfig {
			unattended: 3,
			..Default::default()
		};
		let mut w = Wake::default();
		let key: Key = ("claude".into(), "s".into());
		w.report(key.clone(), hook(Activity::Stopped, None));
		let s = w.sessions.get_mut(&key).unwrap();
		s.waiter = Some(1);
		assert!(!s.woken(&[], &c) && !s.woken(&[], &c));
		assert!(!s.capped(&c));
		assert!(s.woken(&[], &c), "the third is the last");
		s.activity = Activity::Stopped;
		assert!(s.capped(&c));
		let later = s.at + GRACE;
		assert_eq!(
			plan(s, later, &c, false, true),
			Plan::Notice,
			"a capped session gets a notice, though it has a waiter"
		);
		// Wakes do not reset it: only a person's prompt does.
		w.report(key.clone(), hook(Activity::Working, None));
		assert!(w.sessions[&key].capped(&c));
		w.report(
			key.clone(),
			Report {
				person: true,
				..hook(Activity::Working, None)
			},
		);
		assert!(!w.sessions[&key].capped(&c));
		let none = WakeConfig {
			unattended: 0,
			..Default::default()
		};
		let s = w.sessions.get_mut(&key).unwrap();
		assert!((0..100).all(|_| !s.woken(&[], &none)) && !s.capped(&none), "0: no cap");
	}

	#[test]
	fn the_hint_shows_once_per_interval_to_each_subagent_of_a_known_session() {
		let mut w = Wake::default();
		let key: Key = ("claude".into(), "s".into());
		let t0 = Instant::now();
		assert!(!w.hint_due(&key, "", t0, true), "no hook reported the session");
		w.report(key.clone(), hook(Activity::Working, None));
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
		let long = "x".repeat(10 * 1024);
		assert!(!w.hint_due(&key, &long, t0, true), "a 10 KiB subagent name");
		assert!(w.sessions[&key].hinted.iter().all(|(s, _)| s.len() <= SUBAGENT_LEN));
	}

	/// A process runs one session at a time: after `/new` in a Codex terminal UI, keys for the old session would reach
	/// the new one. And a hook that names no pane (no single Codex terminal UI found) leaves the session none.
	#[test]
	fn keys_follow_the_session_that_last_reported_the_process() {
		let mut w = Wake::default();
		let (x, z): (Key, Key) = (("codex".into(), "x".into()), ("codex".into(), "z".into()));
		let pane = Some(Pane {
			socket: "/tmp/s".into(),
			pane: "%1".into(),
		});
		let with_pane = |activity| Report {
			pane: pane.clone(),
			..hook(activity, Some(7))
		};
		w.report(x.clone(), with_pane(Activity::Stopped));
		w.report(("claude".into(), "c".into()), hook(Activity::Working, Some(7)));
		assert!(!w.superseded(&x), "another agent's session");
		std::thread::sleep(Duration::from_millis(2));
		w.report(z.clone(), with_pane(Activity::Working));
		assert!(w.superseded(&x) && !w.superseded(&z));
		std::thread::sleep(Duration::from_millis(2));
		w.report(x.clone(), with_pane(Activity::Stopped));
		assert!(!w.superseded(&x) && w.superseded(&z), "x resumed in the process");

		w.report(x.clone(), hook(Activity::Stopped, None));
		assert_eq!(
			(w.sessions[&x].pane.as_ref(), w.sessions[&x].pid),
			(None, Some(7)),
			"no pane from the last hook, none kept"
		);
		w.report(
			x.clone(),
			Report {
				waiter: true,
				..with_pane(Activity::Stopped)
			},
		);
		w.report(
			x.clone(),
			Report {
				waiter: true,
				..hook(Activity::Stopped, None)
			},
		);
		assert!(w.sessions[&x].pane.is_some(), "a waiter that names none keeps it");
	}

	#[test]
	fn last_note_is_this_nodes_own_text() {
		let n = last_note(&WakeConfig::default());
		assert!(n.starts_with("[shared-compute] this is the last wake") && n.contains("50 times"));
		assert!(!n.contains("\n"));
	}

	#[test]
	fn local_sessions_and_own_peers_wake_and_group_members_only_when_allowed() {
		let yes = || true;
		let no = || false;
		let passed = |quiet, group: Option<&str>| sc_proto::PassedOn {
			id: MsgId::random(),
			quiet,
			group: group.map(String::from),
		};
		assert!(first_wakes(None, false) && first_wakes(Some(&passed(false, None)), false));
		assert!(
			!first_wakes(Some(&passed(false, Some("team"))), false),
			"a member, passed on"
		);
		assert!(first_wakes(Some(&passed(false, Some("team"))), true));
		assert!(
			!first_wakes(Some(&passed(true, None)), true),
			"the old node let it wake nothing"
		);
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
