//! The old session of a planned handover ends by itself (DESIGN.md, Agents, Handoff): once its successor works and its
//! own turn is over. Whatever speaks against it leaves both open, and is said.

use super::*;
use sc_agents::{Owned, Owner};
use sc_proto::api::InboxItem;

/// How long a successor may take to do something.
const BEGIN_MS: u64 = 5 * 60 * 1000;
/// Quiet after the turn: a hook of another program, or a prompt typed during the turn, may start the next one.
const SETTLE_MS: u64 = 2000;
/// An idle session whose stop hook said nothing for this long has none.
const NO_HOOK_MS: u64 = 30 * 1000;
/// How long after the turn a text in the composer, or a successor nobody sees, holds the end back.
const PATIENCE_MS: u64 = 30 * 1000;
/// How long the process may take to end.
const END_WAIT: Duration = Duration::from_secs(15);
const TICK: Duration = Duration::from_secs(1);

/// Why a session stays open that a person went on in.
pub(super) const PERSON: &str = "a person typed a prompt in it";

/// The end that waits for a session handed over from here.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub(super) struct Ending {
	/// Its process, as it was at the handover ([`Owner`]).
	pid: u32,
	started_ms: u64,
	/// When the successor opened.
	opened_ms: u64,
}

impl Ending {
	fn by(&self) -> Owner {
		Owner {
			pid: self.pid,
			started_ms: self.started_ms,
		}
	}
}

/// What is known of the two sessions now.
struct Look<'a> {
	now: u64,
	begun: bool,
	/// The successor's node names it among its sessions.
	live: bool,
	old: &'a Result<Owned, String>,
	/// When the old session's turn ended, and the background work it had then; `None` while one runs.
	turn: Option<(u64, u32)>,
	/// Whether text waits in its composer; `None` when nobody can see.
	unsent: Option<bool>,
}

#[derive(Debug, PartialEq)]
enum Next {
	Wait,
	End,
	Stay(String),
}

fn judge(e: &Ending, l: &Look) -> Next {
	let stay = |why: &str| Next::Stay(why.to_string());
	let past = |since: u64, ms: u64| l.now.saturating_sub(since) >= ms;
	let old = match l.old {
		Err(why) => return stay(why),
		Ok(o) if !o.by.is(&e.by()) => return stay("it was started again"),
		Ok(o) => o,
	};
	if !l.begun {
		return if past(e.opened_ms, BEGIN_MS) {
			stay("its successor did nothing within 5 min")
		} else {
			Next::Wait
		};
	}
	let idle = old.status == "idle";
	let Some((at, background)) = l.turn else {
		return if idle && past(old.since_ms.max(e.opened_ms), NO_HOOK_MS) {
			stay("no stop hook said that its turn is over (`shared-compute integrate` prints the hooks)")
		} else {
			Next::Wait
		};
	};
	if old.status == "shell" || idle && background > 0 {
		return stay("background work still runs in it");
	}
	if !idle || !past(at, SETTLE_MS) {
		return Next::Wait;
	}
	let held = match l.unsent {
		_ if !l.live => "its successor ended, or its machine is not reachable",
		Some(true) => "a text that was not sent waits in it",
		None => "its pane does not show whether a text waits in it",
		Some(false) => return Next::End,
	};
	if past(at.max(e.opened_ms), PATIENCE_MS) {
		stay(held)
	} else {
		Next::Wait
	}
}

/// The process that `ask` may end once the successor works, or why its session stays open. `pane`: it runs in one; `on`:
/// `[handoff] end_old`.
pub(super) fn may_end(ask: &Ask, successor: &str, pane: bool, on: bool) -> Result<Owner, String> {
	if ask.keep {
		return Err("--keep".into());
	}
	if !on {
		return Err("[handoff] end_old is off here".into());
	}
	if !sc_config::os::CAN_ASK_TO_END {
		return Err("this system cannot ask it to end".into());
	}
	let argv = sc_agents::interactive_argv(successor, None, None, "prompt", "default", None);
	if argv.is_none_or(|a| !a.iter().any(|x| x == "prompt")) {
		return Err(format!(
			"{successor} takes no first prompt, so nothing shows that it works"
		));
	}
	let home = sc_config::home_dir().map_err(|e| e.to_string())?;
	let by = sc_agents::owner(&ask.session.agent, &ask.session.id, &home)?.by;
	if !pane {
		return Err("it runs in no tmux pane, so nothing shows whether a text waits in it".into());
	}
	Ok(by)
}

/// Let session `key` end, whose plan `at_ms` opened its successor; else why it stays open.
pub(super) fn arm(node: &Node, key: &str, at_ms: u64, by: Owner) -> Result<(), &'static str> {
	let mut h = lock(&node.handoff);
	let plans = &mut h.plans;
	if plans.running.get(key).is_some_and(|r| r.keep) {
		return Err("`handoff keep`");
	}
	let Some(f) = plans.follow.get_mut(key).filter(|f| f.at_ms == at_ms) else {
		return Err(PERSON);
	};
	f.stop = Some(Ending {
		pid: by.pid,
		started_ms: by.started_ms,
		opened_ms: now_ms(),
	});
	keep(node, "follow", &plans.follow);
	drop(h);
	node.inbox_seq.send_modify(|n| *n += 1);
	Ok(())
}

/// Take the end back, when one waits.
fn disarm(node: &Node, key: &str, at_ms: u64) -> bool {
	let mut was = false;
	follow(node, |f| {
		let f = f.get_mut(key).filter(|f| f.at_ms == at_ms);
		was = f.is_some_and(|f| f.stop.take().is_some());
		was
	});
	was
}

/// `handoff keep`: the session here that `a` names, by its id or a start of it, stays open. It may be on its way still.
pub(crate) fn keep_open(node: &Node, a: &SessionAddr) -> Result<(), String> {
	let mut h = lock(&node.handoff);
	let plans = &mut h.plans;
	let named = |agent: &str, id: &str| a.node == node.me && agent == a.agent && id.starts_with(&a.id);
	let ending = plans
		.follow
		.iter()
		.filter(|(_, f)| f.stop.is_some() && named(&f.agent, &f.id));
	let running = plans.running.iter().filter(|(_, r)| named(&r.of.0, &r.of.1));
	let keys: BTreeSet<String> = ending.map(|(k, _)| k).chain(running.map(|(k, _)| k)).cloned().collect();
	let key = match keys.len() {
		0 => return Err(format!("{a} was not going to end")),
		1 => keys.first().expect("there is one"),
		_ => return Err(format!("more than one session here starts with {}:{}", a.agent, a.id)),
	};
	if let Some(r) = plans.running.get_mut(key) {
		r.keep = true;
	}
	if let Some(f) = plans.follow.get_mut(key) {
		f.stop = None;
		keep(node, "follow", &plans.follow);
	}
	Ok(())
}

/// A person works in the old session of `f` again.
pub(super) fn person_back(node: &Arc<Node>, f: &Follow) {
	if f.stop.is_some() {
		stays(node, f, PERSON);
	}
}

/// End the sessions handed over from here, each when it may.
pub(crate) async fn end_old(node: Arc<Node>) {
	let let_go = std::mem::take(&mut lock(&node.handoff).plans.let_go);
	if !let_go.is_empty() {
		keep(&node, "follow", &lock(&node.handoff).plans.follow);
	}
	for (f, e) in let_go {
		// After a boot its number may be another process's.
		let (agent, id) = (f.agent.clone(), f.id.clone());
		let lives = move || {
			Some(
				sc_agents::owner(&agent, &id, &sc_config::home_dir().ok()?)
					.ok()?
					.by
					.is(&e.by()),
			)
		};
		if tokio::task::spawn_blocking(lives).await.ok().flatten() == Some(true) {
			stays(
				&node,
				&f,
				"the shared-compute daemon here started again, and saw no prompt typed meanwhile",
			);
		}
	}
	let mut changed = node.inbox_seq.subscribe();
	loop {
		changed.borrow_and_update();
		let all: Vec<(String, Follow, Ending)> = {
			let h = lock(&node.handoff);
			let ending = |(k, f): (&String, &Follow)| Some((k.clone(), f.clone(), f.stop.clone()?));
			h.plans.follow.iter().filter_map(ending).collect()
		};
		for (key, f, e) in &all {
			look_at(&node, key, f, e).await;
		}
		if all.is_empty() {
			let _ = changed.changed().await;
		} else {
			tokio::time::sleep(TICK).await;
		}
	}
}

async fn look_at(node: &Arc<Node>, key: &str, f: &Follow, e: &Ending) {
	if !sc_config::os::pid_alive(e.pid) {
		// It ended without us.
		disarm(node, key, f.at_ms);
		return;
	}
	if !node.cfg().handoff.end_old {
		if disarm(node, key, f.at_ms) {
			stays(node, f, "[handoff] end_old was switched off here");
		}
		return;
	}
	let Ok(home) = sc_config::home_dir() else { return };
	let of = (f.agent.clone(), f.id.clone());
	let (turn, pane) = {
		let w = lock(&node.wake);
		(w.turn_over(&of), w.seen(&of).and_then(|(pane, _)| pane))
	};
	let live = |s: &SessionInfo| s.node == f.to.node && s.agent == f.to.agent && s.id == f.to.id;
	// A node counts as online for a while after its link went down.
	let there = f.to.node == node.me || node.mesh.reachable(&f.to.node);
	let live = there && node.all_sessions(f.to.node != node.me).iter().any(live);
	let (e, by, begun, path) = (e.clone(), e.by(), f.begun, node.path_env());
	let next = tokio::task::spawn_blocking(move || {
		let old = sc_agents::owner(&of.0, &of.1, &home);
		let look = |unsent| Look {
			now: now_ms(),
			begun,
			live,
			old: &old,
			turn,
			unsent,
		};
		match judge(&e, &look(Some(false))) {
			// The screen is read only when all else speaks for the end.
			Next::End => judge(&e, &look(pane.and_then(|p| sc_agents::keys::unsent(&p, &path)))),
			next => next,
		}
	});
	match next.await {
		Ok(Next::End) => end(node, key, f, by).await,
		Ok(Next::Stay(why)) if disarm(node, key, f.at_ms) => stays(node, f, &why),
		_ => {}
	}
}

/// Ask process `by` of the old session of `f` to end. What speaks against it until the signal goes leaves the end
/// waiting, for the next look, or took it back.
async fn end(node: &Arc<Node>, key: &str, f: &Follow, by: Owner) {
	let (n, k, x) = (node.clone(), key.to_string(), f.clone());
	let asked = tokio::task::spawn_blocking(move || {
		let mut taken = false;
		let asked = sc_config::os::ask_to_end(by.pid, || {
			let home = sc_config::home_dir().ok();
			let old = home.and_then(|h| sc_agents::owner(&x.agent, &x.id, &h).ok());
			// Last: `handoff keep` and a person's prompt win until here.
			taken = old.is_some_and(|o| o.by.is(&by) && o.status == "idle") && disarm(&n, &k, x.at_ms);
			taken
		});
		(taken, asked)
	});
	let Ok((true, asked)) = asked.await else { return };
	if asked {
		info!(agent = %f.agent, id = %f.id, to = %f.to.node, "asked a session that was handed over to end");
	}
	let (node, f) = (node.clone(), f.clone());
	tokio::spawn(async move {
		let begun = Instant::now();
		while sc_config::os::pid_alive(by.pid) {
			if begun.elapsed() > END_WAIT {
				return stays(&node, &f, "it was asked to end and did not");
			}
			tokio::time::sleep(Duration::from_millis(200)).await;
		}
	});
}

/// Keep why the old session of `f` stays open, for `status`.
pub(super) fn stays_open(node: &Node, f: &Follow, why: &str) {
	follow(node, |all| {
		let f = all.get_mut(&key_of(&f.agent, &f.id)).filter(|x| x.at_ms == f.at_ms);
		f.map(|f| f.open = Some(why.into())).is_some()
	});
}

/// An automatic move found the old session of `f` at work: its successor does the same work now.
pub(super) fn stop_now(node: &Arc<Node>, f: &Follow) {
	stays_open(node, f, AT_WORK);
	let advice = "Its successor there goes on with the same work: stop now, and leave everything as it is.";
	say(node, f, AT_WORK, advice);
}

/// The old session of `f` stays open: say why, in it and to the person.
pub(super) fn stays(node: &Arc<Node>, f: &Follow, why: &str) {
	stays_open(node, f, why);
	say(node, f, why, "Two sessions hold this work now: go on in one of them.");
}

fn say(node: &Arc<Node>, f: &Follow, why: &str, advice: &str) {
	info!(agent = %f.agent, id = %f.id, "a session that was handed over stays open: {why}");
	let old = SessionAddr {
		node: node.me.clone(),
		agent: f.agent.clone(),
		id: f.id.clone(),
	};
	let rec = InboxRecord {
		item: InboxItem {
			id: MsgId::random(),
			from_node: node.me.clone(),
			// Its own: such a message goes to no successor and wakes nobody.
			from_session: Some(old.clone()),
			text: format!(
				"[shared-compute] This session was handed over to {} and stays open: {why}. {advice}",
				f.to.node
			),
			ts_ms: now_ms(),
			reply_to: None,
			read: false,
			attachments: Vec::new(),
			passed_on: None,
		},
		target: target_of(&old),
		read_by: Vec::new(),
		arrived_ms: now_ms(),
		group: None,
	};
	if let Err(e) = node.store.inbox_add(rec) {
		warn!("could not tell a session that it stays open: {e:#}");
	}
	node.inbox_seq.send_modify(|n| *n += 1);
	let notice = Notice {
		topic: "session-kept".into(),
		title: format!("a {} session stays open after its handover", f.agent),
		body: format!("{} ({})", why, f.name.as_deref().unwrap_or(&f.id)),
		urgency: "normal".into(),
		icon: f.agent.clone(),
		session: Some(old),
		..Default::default()
	};
	let node = node.clone();
	tokio::spawn(async move {
		if let Err(e) = crate::notice::notify(&node, notice, None).await {
			debug!("handoff notice not shown: {e:#}");
		}
	});
}

#[cfg(test)]
mod tests {
	use super::*;

	const T: u64 = 1_000_000_000;

	fn old(status: &str) -> Result<Owned, String> {
		Ok(Owned {
			by: Owner {
				pid: 7,
				started_ms: 5000,
			},
			status: status.into(),
			since_ms: T,
		})
	}

	fn at(s: u64, old: &Result<Owned, String>, f: impl FnOnce(&mut Look)) -> Next {
		let e = Ending {
			pid: 7,
			started_ms: 5000,
			opened_ms: T,
		};
		let mut l = Look {
			now: T + s * 1000,
			begun: true,
			live: true,
			old,
			turn: Some((T, 0)),
			unsent: Some(false),
		};
		f(&mut l);
		judge(&e, &l)
	}

	fn stays(n: &Next, why: &str) -> bool {
		matches!(n, Next::Stay(w) if w.contains(why))
	}

	#[test]
	fn a_session_ends_only_when_its_successor_works_and_its_turn_is_over() {
		let idle = old("idle");
		assert_eq!(at(2, &idle, |_| ()), Next::End);
		assert_eq!(at(1, &idle, |_| ()), Next::Wait, "the next turn may begin at once");

		assert_eq!(at(299, &idle, |l| l.begun = false), Next::Wait);
		assert!(stays(&at(300, &idle, |l| l.begun = false), "did nothing"));

		// A turn has no longest time.
		assert_eq!(at(9999, &old("busy"), |l| l.turn = None), Next::Wait);
		assert_eq!(
			at(9999, &old("busy"), |_| ()),
			Next::Wait,
			"a turn no prompt hook told of"
		);
		assert_eq!(at(9999, &old("waiting"), |_| ()), Next::Wait);
		assert_eq!(at(29, &idle, |l| l.turn = None), Next::Wait);
		assert!(stays(&at(30, &idle, |l| l.turn = None), "no stop hook"));

		assert!(stays(&at(2, &old("shell"), |_| ()), "background work"));
		assert!(stays(&at(2, &idle, |l| l.turn = Some((T, 1))), "background work"));

		for (live, unsent, why) in [
			(false, Some(false), "its successor ended"),
			(true, Some(true), "was not sent"),
			(true, None, "does not show"),
		] {
			let f = |l: &mut Look| (l.live, l.unsent) = (live, unsent);
			assert_eq!(at(29, &idle, f), Next::Wait);
			assert!(stays(&at(30, &idle, f), why), "{why}");
		}
	}

	#[test]
	fn another_process_is_never_ended() {
		let mut other = old("idle").unwrap();
		other.by.started_ms += 60_000;
		assert!(stays(&at(2, &Ok(other), |_| ()), "started again"));
		assert!(stays(&at(2, &Err("no process".into()), |_| ()), "no process"));
	}
}
