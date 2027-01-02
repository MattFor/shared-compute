//! The local API (DESIGN.md, Local API): one task per connection, one JSON request per line.

use crate::node::{Node, arrived, lock};
use crate::notice;
use sc_proto::api::{
	ApiRequest, ApiResponse, Attachment, InboxItem, JobEvent, JobSummary, RunRequest, StashEvent, TrafficEvent,
};
use sc_proto::codec::to_cbor;
use sc_proto::usage::{Used, gpus_held};
use sc_proto::{Chat, ChatTarget, Dest, JobId, MsgId, ReceiptState, SessionAddr, StashEntry, kind, now_ms};
use sc_store::JobRecord;
use sc_transport::local::{self, ServerRead, ServerStream, ServerWrite as OwnedWriteHalf};
use std::collections::HashSet;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::io::{AsyncBufRead, AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::sync::{mpsc, oneshot};

/// Longest request line: an array's items come in one.
const MAX_LINE: usize = 8 << 20;
/// Longest `Inbox { wait_s }`.
pub(crate) const MAX_WAIT_S: u64 = 3600;
/// Ended jobs that `Jobs` lists at most.
const LISTED: usize = 100;
const WORKSPACE_WAIT: Duration = Duration::from_secs(120);
const WORKSPACE_POLL: Duration = Duration::from_millis(200);

pub(crate) type Reader = BufReader<ServerRead>;

pub(crate) async fn send(w: &mut OwnedWriteHalf, r: &ApiResponse) -> std::io::Result<()> {
	let mut b = serde_json::to_vec(r)?;
	b.push(b'\n');
	w.write_all(&b).await
}

fn error(e: impl std::fmt::Display) -> ApiResponse {
	ApiResponse::Error { message: e.to_string() }
}

/// Resolves once the client closed its end (anything it writes meanwhile is discarded).
pub(crate) async fn closed<R: AsyncBufRead + Unpin>(r: &mut R) {
	loop {
		match r.fill_buf().await {
			Ok([]) | Err(_) => return,
			Ok(b) => {
				let n = b.len();
				r.consume(n);
			}
		}
	}
}

/// Serve one connection until the client closes it (or it becomes a mesh link).
pub(crate) async fn serve(node: Arc<Node>, stream: ServerStream) {
	let (r, mut w) = local::split(stream);
	let mut r = BufReader::new(r);
	loop {
		let mut line = Vec::new();
		match (&mut r).take(MAX_LINE as u64 + 1).read_until(b'\n', &mut line).await {
			Ok(0) | Err(_) => return,
			Ok(_) if line.len() > MAX_LINE => {
				let _ = send(&mut w, &error(format!("a request line is limited to {MAX_LINE} bytes"))).await;
				return;
			}
			Ok(_) => {}
		}
		if line.iter().all(u8::is_ascii_whitespace) {
			continue;
		}
		let req = match serde_json::from_slice::<ApiRequest>(&line) {
			Ok(req) => req,
			Err(e) => {
				if send(&mut w, &error(format!("bad request: {e}"))).await.is_err() {
					return;
				}
				continue;
			}
		};
		if let ApiRequest::AttachLink { claimed } = req {
			if send(&mut w, &ApiResponse::Ok).await.is_ok() {
				// The reader goes along: bytes it already buffered are the start of the link.
				let conn = sc_transport::from_halves(Box::new(r), Box::new(w), "local link");
				node.mesh.accept(conn, claimed);
			}
			return;
		}
		match sc_config::fault::caught(handle(&node, req, &mut r, &mut w)).await {
			Ok(Ok(())) => {}
			Ok(Err(_)) => return,
			Err(why) => {
				// The answer may be half written: after this line, the connection ends.
				let _ = send(&mut w, &error(why)).await;
				return;
			}
		}
	}
}

async fn handle(node: &Arc<Node>, req: ApiRequest, r: &mut Reader, w: &mut OwnedWriteHalf) -> std::io::Result<()> {
	sc_config::fault::inject("api");
	let answer = match req {
		ApiRequest::Status => ApiResponse::Status(Box::new(node.status())),
		ApiRequest::Nodes => ApiResponse::Nodes { nodes: node.nodes() },
		ApiRequest::Sessions { all, group: None } => ApiResponse::Sessions {
			sessions: node.all_sessions(all),
		},
		ApiRequest::Sessions { group: Some(g), .. } => match node.group_members(&g) {
			Ok(members) => {
				let names: HashSet<String> = members.into_iter().map(|n| n.info.name).collect();
				let mut sessions = node.all_sessions(true);
				sessions.retain(|s| names.contains(&s.node));
				ApiResponse::Sessions { sessions }
			}
			Err(e) => error(format!("{e:#}")),
		},
		ApiRequest::Caps {
			needs,
			group,
			cpus,
			gpus,
		} => match node.check_group_filter(group.as_deref(), None) {
			Ok(()) => {
				let req = RunRequest {
					needs,
					group,
					cpus,
					gpus,
					dry_run: true,
					..Default::default()
				};
				let busy = node.origin.in_use();
				ApiResponse::Placement {
					candidates: sc_jobs::place_with(&node.nodes(), &node.me, &req, 0.0, &|_| false, &|n| {
						busy.contains(n)
					}),
				}
			}
			Err(e) => error(format!("{e:#}")),
		},
		ApiRequest::Send {
			target,
			text,
			from_session,
			reply_to,
			attachments,
			group,
		} => match group {
			Some(g) => match send_group(node, &g, target, text, from_session, reply_to, attachments).await {
				Ok(id) => ApiResponse::Sent { id },
				Err(e) => error(format!("{e:#}")),
			},
			None => match send_chat(node, target, text, from_session, reply_to, attachments).await {
				Ok(id) => ApiResponse::Sent { id },
				Err(e) => error(format!("{e:#}")),
			},
		},
		ApiRequest::Groups => ApiResponse::Groups {
			groups: crate::team::groups(node),
		},
		ApiRequest::Hub { at } => match crate::hub::choose(node, &at).await {
			Ok(()) => ApiResponse::Ok,
			Err(e) => error(format!("{e:#}")),
		},
		ApiRequest::Listen { addr } => match crate::team::listen(node, &addr).await {
			Ok(_) => ApiResponse::Ok,
			Err(e) => error(format!("{e:#}")),
		},
		ApiRequest::Push { node: to, paths } => return push(node, to, paths, w).await,
		ApiRequest::Inbox { session, ack, wait_s } => return inbox(node, session, ack, wait_s, r, w).await,
		ApiRequest::Register {
			mut session,
			activity,
			pane,
			hint,
			person,
			notes,
			reason,
			model,
			background,
			worked,
		} => {
			if let Some(r) = reason {
				tracing::debug!(agent = %session.agent, "hook found no agent process: {}", sc_config::text::one_line(&r, 200));
			}
			let existing = node
				.sessions()
				.into_iter()
				.find(|s| s.agent == session.agent && s.id == session.id);
			if activity.is_none()
				&& let Some(previous) = existing.as_ref().filter(|s| s.hooks)
			{
				if !previous.cwd.is_empty() {
					session.cwd = previous.cwd.clone();
				}
				session.hooks = true;
				session.pid = previous.pid.or(session.pid);
				session.started_ms = previous.started_ms.or(session.started_ms);
				session.name = previous.name.clone().or(session.name);
			}
			crate::wake::ensure_started_ms(&mut session, existing.as_ref());
			match node.register(session.clone()) {
				Ok(()) => {
					crate::handoff::seen(node, &session, pane.as_ref(), worked, person);
					crate::wake::report(node, &session, activity, pane, person);
					{
						let (mut w, key) = (lock(&node.wake), (session.agent.clone(), session.id.clone()));
						w.set_background(&key, background);
						if let Some(m) = model {
							w.set_model(&key, m);
						}
					}
					crate::handoff::poke(node);
					let hint = hint.and_then(|sub| crate::hint::for_session(node, &session, &sub));
					match hint {
						_ if notes => ApiResponse::Registered {
							notes: crate::notes::for_session(node, &session),
							hint,
							workspace: crate::workspace::hint(node, &session).await,
						},
						Some(line) => ApiResponse::Hint { line },
						None => ApiResponse::Ok,
					}
				}
				Err(e) => error(e),
			}
		}
		ApiRequest::Waiter {
			session,
			activity,
			pane,
			wait_s,
			at_ms,
			background,
		} => {
			let event = crate::wake::WaiterEvent {
				activity,
				at_ms,
				background,
			};
			crate::wake::waiter(node, session, event, pane, wait_s, r).await
		}
		ApiRequest::WaiterForeground { session, at_ms } => {
			crate::wake::foreground(node, &session, at_ms);
			ApiResponse::Ok
		}
		ApiRequest::Ack { session, ids } => {
			let s = node.inbox_session(Some(session));
			let items: Vec<InboxItem> = node
				.store
				.inbox_for(&s, false)
				.into_iter()
				.filter(|m| ids.contains(&m.id))
				.collect();
			match mark_read(node, &s, items) {
				Ok(messages) => ApiResponse::Messages { messages },
				Err(e) => error(format!("{e:#}")),
			}
		}
		ApiRequest::Run(req) => match node.check_group_filter(req.group.as_deref(), req.on.as_deref()) {
			Err(e) => error(format!("{e:#}")),
			Ok(()) if req.dry_run => match node.origin.plan(&req, &node.nodes()).await {
				Ok(candidates) => ApiResponse::Placement { candidates },
				Err(e) => error(format!("{e:#}")),
			},
			Ok(()) if req.detach.is_some() => match crate::detached::start(node, req).await {
				Ok((id, jobs)) => ApiResponse::Detached { id, jobs },
				Err(e) => error(format!("{e:#}")),
			},
			Ok(()) => return run_job(node, req, r, w).await,
		},
		ApiRequest::Usage { by, since_ms, all } => crate::usage::reports(node, by, since_ms, all).await,
		ApiRequest::Jobs => {
			let mut jobs = node.executor.running();
			jobs.extend(node.origin.running().into_iter().filter(|j| !node.detached.has(&j.job)));
			jobs.extend(node.detached.list(node, LISTED));
			let live: HashSet<String> = jobs.iter().map(|j| j.job.clone()).collect();
			jobs.extend(
				node.store
					.jobs_recent(LISTED)
					.into_iter()
					.map(|r| r.summary)
					.filter(|s| !live.contains(&s.job)),
			);
			ApiResponse::JobList { jobs }
		}
		ApiRequest::Cancel { job } => {
			if let Some(r) = node.detached.cancel(node, job).await {
				match r {
					Ok(true) => ApiResponse::Ok,
					Ok(false) => error(format!("job {job} ended already")),
					Err(e) => error(format!("{e:#}")),
				}
			} else if node.executor.cancel(job) | node.origin.cancel(job) {
				ApiResponse::Ok
			} else {
				error(format!("no running job {job}"))
			}
		}
		ApiRequest::NoteAdd {
			text,
			cwd,
			from_session,
		} => crate::notes::add(node, &text, cwd.as_deref(), from_session),
		ApiRequest::NoteList { cwd, all, terms } => crate::notes::list(node, cwd.as_deref(), all, &terms),
		ApiRequest::NoteRm { id } => crate::notes::remove(node, &id),
		ApiRequest::WorkspaceStatus { cwd, node: peer } => {
			crate::workspace::ask(node, &cwd, peer.as_deref(), sc_workspace::Mode::Status).await
		}
		ApiRequest::WorkspaceSync {
			cwd,
			node: peer,
			dry_run,
		} => {
			let mode = if dry_run {
				sc_workspace::Mode::DryRun
			} else {
				sc_workspace::Mode::Pass
			};
			crate::workspace::ask(node, &cwd, Some(&peer), mode).await
		}
		ApiRequest::WorkspaceMirror {
			cwd,
			node: peer,
			one_way,
			at,
		} => crate::workspace::mirror(node, &cwd, &peer, one_way, at).await,
		ApiRequest::WorkspaceUnmirror { cwd, node: peer } => crate::workspace::unmirror(node, &cwd, &peer),
		ApiRequest::Mirrors => ApiResponse::Mirrors {
			mirrors: node.workspaces.mirrors(),
		},
		ApiRequest::AttachLink { .. } => error("AttachLink must be the connection's first request"),
		ApiRequest::Reload => match node.reload() {
			Ok(()) => ApiResponse::Ok,
			Err(e) => error(format!("{e:#}")),
		},
		ApiRequest::Retry { peer } => {
			node.mesh.retry(&peer);
			ApiResponse::Ok
		}
		ApiRequest::StashPut {
			paths,
			on,
			remove_local,
		} => {
			let (stash, nodes) = (node.stash.clone(), node.nodes());
			let (tx, rx) = mpsc::channel(64);
			let task = tokio::spawn(async move { stash.put(paths, on, remove_local, nodes, tx).await });
			drain(rx, w).await?;
			if let Ok(Ok(entry)) = task.await {
				send(w, &ApiResponse::Stash { entries: vec![entry] }).await?;
			}
			ApiResponse::End
		}
		ApiRequest::StashGet {
			id,
			to,
			delete_remote,
			as_sent,
		} => {
			let stash = node.stash.clone();
			let (tx, rx) = mpsc::channel(64);
			let task = tokio::spawn(async move { stash.get(&id, to, as_sent, delete_remote, tx).await });
			drain(rx, w).await?;
			if let Ok(Ok(left)) = task.await {
				for message in left {
					send(w, &ApiResponse::Note { message, hint: false }).await?;
				}
				send(w, &ApiResponse::Ok).await?;
			}
			ApiResponse::End
		}
		ApiRequest::StashList => ApiResponse::Stash {
			entries: node.stash.list(),
		},
		ApiRequest::StashRm { id } => match node.stash.remove(&id).await {
			Ok(()) => ApiResponse::Ok,
			Err(e) => error(format!("{e:#}")),
		},
		ApiRequest::Forward {
			node: far,
			target,
			listen,
		} => return forward(node, far, target, listen, r, w).await,
		ApiRequest::Notify { notice, route } => match notice::notify(node, notice, route).await {
			Ok(shown_on) => ApiResponse::Notified { shown_on },
			Err(e) => error(format!("{e:#}")),
		},
		ApiRequest::Touch { client_ip, age_ms } => {
			notice::touch(node, client_ip, age_ms).await;
			ApiResponse::Ok
		}
		ApiRequest::Presence => {
			let nodes = notice::report(node);
			let active = notice::active(node, &nodes);
			ApiResponse::PresenceReport { nodes, active }
		}
		ApiRequest::Traffic { since_ms, limit } => {
			let mut events: Vec<TrafficEvent> = lock(&node.traffic)
				.iter()
				.filter(|e| since_ms.is_none_or(|s| e.ts_ms >= s))
				.cloned()
				.collect();
			if let Some(l) = limit.map(|l| l as usize)
				&& events.len() > l
			{
				events.drain(..events.len() - l);
			}
			ApiResponse::Traffic { events }
		}
		ApiRequest::Drain { on } => {
			node.executor.drain(on);
			tracing::info!(
				"{}",
				if on {
					"draining: no new jobs"
				} else {
					"takes jobs again"
				}
			);
			node.beat().await;
			node.republish.notify_one();
			ApiResponse::Ok
		}
		ApiRequest::JobLog { job, from, follow } => {
			return crate::detached::log(node, job, from, follow, r, w).await;
		}
		ApiRequest::JobCache => job_cache(node, None).await,
		ApiRequest::JobCacheClear { job } => job_cache(node, Some(job.unwrap_or_default())).await,
		ApiRequest::JobSet { job, change } => match crate::detached::set(node, job, change).await {
			Ok(line) => ApiResponse::JobList { jobs: vec![line] },
			Err(e) => error(format!("{e:#}")),
		},
		ApiRequest::JobWait { jobs, wait_s } => match crate::detached::wait(node, &jobs, wait_s, r).await {
			Some(a) => a,
			None => return Ok(()),
		},
		ApiRequest::HandoffTo {
			node: to,
			session,
			agent,
			fresh,
			brief,
			sync,
			model,
			wait_s,
			keep,
		} => {
			let session = match crate::handoff::session_here(node, &session) {
				Ok(s) => s,
				Err(e) => return send(w, &error(e)).await,
			};
			let ask = crate::handoff::Ask {
				auto: false,
				to,
				session,
				agent,
				fresh,
				brief,
				sync,
				model,
				wait_s,
				keep,
			};
			let (tx, mut rx) = mpsc::channel(16);
			// A task of its own: a client that goes away does not stop a handover half way.
			let n = node.clone();
			let task = tokio::spawn(async move { crate::handoff::hand_over(&n, &ask, tx).await });
			while let Some(message) = rx.recv().await {
				send(w, &ApiResponse::Note { message, hint: false }).await?;
			}
			match task.await {
				Ok(Ok((o, old))) => ApiResponse::Handoff {
					target: o.node.clone(),
					opened: vec![o],
					note: String::new(),
					old,
				},
				Ok(Err(e)) => error(e.why),
				Err(e) => error(format!("the handover stopped: {e}")),
			}
		}
		ApiRequest::Handoff { keep } => {
			let m = crate::handoff::move_now(node, keep).await;
			ApiResponse::Handoff {
				target: m.target,
				opened: m.opened,
				note: m.note,
				old: String::new(),
			}
		}
		ApiRequest::HandoffKeep { session } => {
			crate::handoff::keep_open(node, &session).map_or_else(error, |()| ApiResponse::Ok)
		}
		ApiRequest::Shutdown => {
			send(w, &ApiResponse::Ok).await?;
			node.shutdown.send_replace(true);
			return Ok(());
		}
		ApiRequest::Restart => {
			let mut jobs = node.executor.hand_over();
			jobs.extend(node.origin.hand_over());
			send(w, &ApiResponse::JobList { jobs }).await?;
			node.shutdown.send_replace(true);
			return Ok(());
		}
		ApiRequest::Attach { job } => return attach_job(node, job, r, w).await,
		ApiRequest::Invite {
			group,
			ttl_s,
			uses,
			no_mdns,
		} => return invite(node, (group, no_mdns), ttl_s, uses, r, w).await,
	};
	send(w, &answer).await
}

/// `Invite`: the code at once, then one `Joined` per joiner, then why it closed when uses were left, then `End`.
/// The invite lasts as long as the client stays connected, up to its time.
async fn invite(
	node: &Arc<Node>,
	(group, no_mdns): (String, bool),
	ttl_s: u64,
	uses: u32,
	r: &mut Reader,
	w: &mut OwnedWriteHalf,
) -> std::io::Result<()> {
	use crate::team::{self, Event};
	let (number, hub_error) = match crate::hub::number(node).await {
		Ok(n) => (n, None),
		Err(e) => (None, Some(e.to_string())),
	};
	let opened = team::open(node, &group, uses, !no_mdns, number.as_ref().map(|n| n.0));
	let (slot, code, mut events) = match opened {
		Ok(x) => x,
		Err(e) => {
			let hub = hub_error.map(|h| format!("{h}\n")).unwrap_or_default();
			return send(w, &error(format!("{hub}{e:#}"))).await;
		}
	};
	let code = match number {
		Some((_, held)) => {
			let code = format!("{code}@{}", held.short());
			crate::hub::hold(node, slot, held);
			code
		}
		None => code,
	};
	let listen = team::reachable_at(&node.listening());
	let invited = ApiResponse::Invited {
		code,
		listen,
		hub_error,
	};
	if let Err(e) = send(w, &invited).await {
		team::withdraw(node, slot, "the client went away");
		return Err(e);
	}
	let deadline = tokio::time::Instant::now() + team::ttl(ttl_s);
	let why = loop {
		tokio::select! {
			ev = events.recv() => match ev {
				Some(Event::Joined { name, left }) => {
					if let Err(e) = send(w, &ApiResponse::Joined { name, left }).await {
						team::withdraw(node, slot, "the client went away");
						return Err(e);
					}
					if left == 0 {
						break None;
					}
				}
				Some(Event::Closed(why)) => break Some(why),
				None => break Some("the invite closed".to_string()),
			},
			() = tokio::time::sleep_until(deadline) => break Some("the invite expired".to_string()),
			() = closed(r) => {
				team::withdraw(node, slot, "the client went away");
				return Ok(());
			}
		}
	};
	team::withdraw(node, slot, "the invite ended");
	if let Some(why) = why {
		send(w, &error(why)).await?;
	}
	send(w, &ApiResponse::End).await
}

/// Forward a stash operation's events to the client until the operation drops its sender.
async fn drain(mut rx: mpsc::Receiver<StashEvent>, w: &mut OwnedWriteHalf) -> std::io::Result<()> {
	while let Some(ev) = rx.recv().await {
		send(w, &ApiResponse::StashEvent(ev)).await?;
	}
	Ok(())
}

/// Send a chat. Without attachments: one envelope (unicast, or broadcast plus local delivery). With them, each
/// destination node gets its own drop and its own message; sessions here get the original files.
pub(crate) async fn send_chat(
	node: &Arc<Node>,
	target: ChatTarget,
	text: String,
	from_session: Option<SessionAddr>,
	reply_to: Option<MsgId>,
	attachments: Vec<String>,
) -> anyhow::Result<MsgId> {
	let kb = node.cfg().limits.chat_text_kb;
	if text.len() as u64 > kb.saturating_mul(1024) {
		anyhow::bail!("a message is limited to {kb} KB (limits.chat_text_kb): send the rest as an attachment");
	}
	let from_session = from_session.map(|s| SessionAddr {
		node: node.me.clone(),
		..s
	});
	let chat = Chat {
		target,
		from_session,
		text,
		reply_to,
		ts_ms: now_ms(),
		attachments: vec![],
		passed_on: None,
	};
	let me = node.me.clone();
	let dests: Vec<String> = match &chat.target.node {
		Some(n) => vec![n.clone()],
		None if attachments.is_empty() => vec![],
		None => {
			let mut v: Vec<String> = node
				.mesh
				.nodes()
				.into_iter()
				.filter(|n| n.online && n.info.name != me)
				.filter(|n| n.info.sessions.iter().any(|s| chat.target.matches(s)))
				.map(|n| n.info.name)
				.collect();
			v.push(me.clone());
			v
		}
	};
	if dests.is_empty() {
		// Groups that do not share sessions get the chat without the sending session.
		let bare = Chat {
			from_session: None,
			..chat.clone()
		};
		let id = node
			.mesh
			.broadcast_split(kind::CHAT, to_cbor(&chat)?, to_cbor(&bare)?)
			.await?;
		out_event(node, id, &chat);
		node.deliver_chat(&me, id, chat, None)?;
		return Ok(id);
	}
	let mut first = None;
	for d in dests {
		let id = if d == me {
			let local = attachments.iter().map(|p| local_attachment(p)).collect();
			let id = MsgId::random();
			out_event(node, id, &chat);
			node.deliver_chat(&me, id, chat.clone(), Some(local))?;
			id
		} else {
			let mut c = chat.clone();
			if node.hides_sessions(&d) {
				c.from_session = None;
			}
			if !attachments.is_empty() {
				// Nobody reads these events: a plain `Send` answers once.
				let (tx, _) = mpsc::channel(1);
				c.attachments = node
					.stash
					.drop_files(&d, attachments.clone(), MsgId::random(), tx)
					.await?;
			}
			let id = node.mesh.send(Dest::Node(d), kind::CHAT, to_cbor(&c)?, true).await?;
			out_event(node, id, &c);
			id
		};
		first.get_or_insert(id);
	}
	first.ok_or_else(|| anyhow::anyhow!("nothing was sent"))
}

/// `Send` to group `g`: one chat to each member, addressed to that node with `target.agent` kept, in custody like
/// any chat. With attachments only the members reachable now get it, each its own drop. Answers the first id.
async fn send_group(
	node: &Arc<Node>,
	g: &str,
	target: ChatTarget,
	text: String,
	from_session: Option<SessionAddr>,
	reply_to: Option<MsgId>,
	attachments: Vec<String>,
) -> anyhow::Result<MsgId> {
	if target.node.is_some() || target.session.is_some() {
		anyhow::bail!("a group target names no node or session: use @group:{g} or AGENT@group:{g}")
	}
	let mut members: Vec<String> = node.group_members(g)?.into_iter().map(|n| n.info.name).collect();
	if members.is_empty() {
		anyhow::bail!("group {g} has no members yet: 'shared-compute nodes --group {g}' shows them once known")
	}
	if !attachments.is_empty() {
		members.retain(|m| node.mesh.reachable(m));
		if members.is_empty() {
			anyhow::bail!("no member of group {g} is reachable now, and attachments need one: send the text alone")
		}
	}
	let mut sent: Vec<(String, MsgId)> = Vec::new();
	for m in members {
		let t = ChatTarget {
			node: Some(m.clone()),
			..target.clone()
		};
		match send_chat(
			node,
			t,
			text.clone(),
			from_session.clone(),
			reply_to,
			attachments.clone(),
		)
		.await
		{
			Ok(id) => sent.push((m, id)),
			Err(e) if sent.is_empty() => return Err(e),
			// Only attachments fail midway: say who already has the message, so it is not sent twice.
			Err(e) => {
				let got: Vec<&str> = sent.iter().map(|(n, _)| n.as_str()).collect();
				anyhow::bail!("sent to {} only; {m} failed: {e:#}", got.join(", "))
			}
		}
	}
	sent.first()
		.map(|(_, id)| *id)
		.ok_or_else(|| anyhow::anyhow!("nothing was sent"))
}

fn local_attachment(p: &str) -> Attachment {
	let path = std::path::Path::new(p);
	let meta = std::fs::metadata(path);
	Attachment {
		name: path
			.file_name()
			.map(|n| n.to_string_lossy().into_owned())
			.unwrap_or_default(),
		path: if path.is_absolute() && meta.is_ok() {
			p.to_string()
		} else {
			String::new()
		},
		size: meta.as_ref().map_or(0, |m| m.len()),
		error: meta.err().map(|e| e.to_string()),
	}
}

/// A message from this node itself to a session here. An id seen before is not delivered twice. An error: it is not
/// kept.
pub(crate) fn tell_here(node: &Node, id: MsgId, target: ChatTarget, text: String) -> anyhow::Result<()> {
	let chat = Chat {
		target,
		from_session: None,
		text,
		reply_to: None,
		ts_ms: now_ms(),
		attachments: vec![],
		passed_on: None,
	};
	node.deliver_chat(&node.me, id, chat.clone(), None)?;
	out_event(node, id, &chat);
	Ok(())
}

pub(crate) fn out_event(node: &Node, id: MsgId, chat: &Chat) {
	node.traffic_push(TrafficEvent {
		id,
		ts_ms: chat.ts_ms,
		direction: "out".into(),
		from_node: node.me.clone(),
		from_session: chat.from_session.clone(),
		target: chat.target.clone(),
		delivered: Vec::new(),
		read: Vec::new(),
		preview: chat.text.chars().take(120).collect(),
		reply_to: chat.reply_to,
	});
}

async fn push(node: &Arc<Node>, to: String, paths: Vec<String>, w: &mut OwnedWriteHalf) -> std::io::Result<()> {
	let drop_id = MsgId::random();
	let (stash, dest) = (node.stash.clone(), to.clone());
	let (tx, rx) = mpsc::channel(64);
	let task = tokio::spawn(async move { stash.drop_files(&dest, paths, drop_id, tx).await });
	drain(rx, w).await?;
	if let Ok(Ok(refs)) = task.await {
		let dir = format!("received/{}/{drop_id}", node.me);
		let files = refs.len() as u64;
		send(w, &ApiResponse::Pushed { node: to, dir, files }).await?;
	}
	send(w, &ApiResponse::End).await
}

async fn inbox(
	node: &Arc<Node>,
	session: Option<sc_proto::SessionAddr>,
	ack: bool,
	wait_s: Option<u64>,
	r: &mut Reader,
	w: &mut OwnedWriteHalf,
) -> std::io::Result<()> {
	let s = node.inbox_session(session);
	let mut changed = node.inbox_seq.subscribe();
	let deadline = Instant::now() + Duration::from_secs(wait_s.unwrap_or(0).min(MAX_WAIT_S));
	let items = loop {
		changed.borrow_and_update();
		let items = node.store.inbox_for(&s, false);
		if !items.is_empty() || Instant::now() >= deadline {
			break items;
		}
		tokio::select! {
			r = tokio::time::timeout_at(deadline.into(), changed.changed()) => {
				if !matches!(r, Ok(Ok(()))) {
					break Vec::new();
				}
			}
			_ = closed(r) => return Ok(()),
		}
	};
	let items = arrived(items);
	let items = if ack {
		match mark_read(node, &s, items) {
			Ok(marked) => marked,
			Err(e) => return send(w, &error(format!("{e:#}"))).await,
		}
	} else {
		items
	};
	send(w, &ApiResponse::Messages { messages: items }).await
}

/// Mark `items` read by session `s`, tell their senders, and return those this call marked: of a hook and a wake
/// waiter reading the same message, only one shows it.
fn mark_read(node: &Node, s: &sc_proto::SessionInfo, items: Vec<InboxItem>) -> anyhow::Result<Vec<InboxItem>> {
	if items.is_empty() {
		return Ok(items);
	}
	// The wake lock orders every marking, so the check below and the marking are one step.
	let _one_at_a_time = lock(&node.wake);
	let unread = node.store.inbox_for(s, false);
	let items: Vec<InboxItem> = items
		.into_iter()
		.filter(|i| unread.iter().any(|u| u.id == i.id))
		.collect();
	let addr = SessionAddr {
		node: node.me.clone(),
		agent: s.agent.clone(),
		id: s.id.clone(),
	};
	let ids: Vec<MsgId> = items.iter().map(|i| i.id).collect();
	if !ids.is_empty() {
		node.store.inbox_mark_read(&ids, &addr)?;
	}
	for i in &items {
		node.receipt(&i.from_node, i.id, addr.clone(), ReceiptState::Read);
	}
	Ok(items)
}

async fn forward(
	node: &Arc<Node>,
	far: String,
	target: String,
	listen: Option<String>,
	r: &mut Reader,
	w: &mut OwnedWriteHalf,
) -> std::io::Result<()> {
	if far == node.me {
		return send(w, &error(format!("{far} is this node: connect to {target} directly"))).await;
	}
	let Some(listen) = listen.or_else(|| target.rsplit_once(':').map(|(_, port)| format!("127.0.0.1:{port}"))) else {
		return send(w, &error("the target must be host:port")).await;
	};
	if !node.mesh.nodes().iter().any(|n| n.info.name == far) {
		let e = format!("no node named {far}: 'shared-compute nodes' lists the nodes this one knows");
		return send(w, &error(e)).await;
	}
	if !node.mesh.reachable(&far) {
		let e = format!("no route to {far} now: 'shared-compute status' shows this node's links");
		return send(w, &error(e)).await;
	}
	// Nothing listens here until the far node has connected to the target once.
	if let Err(e) = node.tunnels.probe(&far, &target).await {
		let e = format!(
			"{e:#}. Nothing listens on {listen}. On {far}, the peer entry for {} needs 'tunnel', [tunnel] allow \
			 needs {target}, and something must listen there",
			node.me
		);
		return send(w, &error(e)).await;
	}
	let listener = match tokio::net::TcpListener::bind(&listen).await {
		Ok(l) => l,
		Err(e) => return send(w, &error(format!("listening on {listen}: {e}"))).await,
	};
	send(w, &ApiResponse::Ok).await?;
	let (stop, stop_rx) = oneshot::channel();
	let (notes, mut notes_rx) = mpsc::channel(16);
	let serve = node.tunnels.serve(listener, far, target, stop_rx, notes);
	tokio::pin!(serve);
	let closed = closed(r);
	tokio::pin!(closed);
	// The same line again within NOTE_REPEAT is left out: a client retrying in a loop would flood the person.
	let mut last: Option<(String, Instant)> = None;
	loop {
		tokio::select! {
			res = &mut serve => {
				if let Err(e) = res {
					send(w, &error(format!("{e:#}"))).await?;
				}
				return Ok(());
			}
			Some(message) = notes_rx.recv() => {
				if last.as_ref().is_some_and(|(m, at)| *m == message && at.elapsed() < NOTE_REPEAT) {
					continue;
				}
				last = Some((message.clone(), Instant::now()));
				if send(w, &ApiResponse::Note { message, hint: false }).await.is_err() {
					break;
				}
			}
			_ = &mut closed => break,
		}
	}
	let _ = stop.send(());
	let _ = serve.await;
	Ok(())
}

/// How long `forward` leaves out a note that repeats the one before.
const NOTE_REPEAT: Duration = Duration::from_secs(10);

async fn run_job(node: &Arc<Node>, req: RunRequest, r: &mut Reader, w: &mut OwnedWriteHalf) -> std::io::Result<()> {
	let (tx, rx) = mpsc::channel(256);
	let (n, rq, nodes, id) = (node.clone(), req.clone(), node.nodes(), JobId::random());
	let started = Instant::now();
	if !begin_job(node, id, &req) {
		send(
			w,
			&ApiResponse::Note {
				message: format!("waiting for a workspace pass to release {}", req.root),
				hint: false,
			},
		)
		.await?;
		let remaining = WORKSPACE_WAIT.saturating_sub(started.elapsed());
		let wait = wait_for_workspace(&node.workspaces, Path::new(&req.root), remaining, || {
			node.origin.begin(id, &req)
		});
		tokio::pin!(wait);
		let registered = tokio::select! {
			_ = closed(r) => return send(w, &ApiResponse::End).await,
			started = &mut wait => started,
		};
		if !registered {
			send(
				w,
				&ApiResponse::Job(JobEvent::Failed {
					reason: format!(
						"a workspace pass holds {} after waiting {} s",
						req.root,
						WORKSPACE_WAIT.as_secs()
					),
					lost: false,
				}),
			)
			.await?;
			return send(w, &ApiResponse::End).await;
		}
	}
	node.origin.shown(id, 0);
	let run = tokio::spawn(async move { n.origin.run(id, rq, nodes, tx).await });
	let seen = Seen {
		cached: req.cache_s.is_some(),
		job: None,
		placed: String::new(),
		command: req.listed(),
		started: now_ms(),
		session: req.session,
		gpus: gpus_held(&req.needs, req.gpus),
	};
	follow(node, id, run, rx, seen, r, w).await
}

/// The kept results, once those of the jobs that begin with `clear` are gone.
async fn job_cache(node: &Node, clear: Option<String>) -> ApiResponse {
	match node.origin.results(clear).await {
		Ok(results) => ApiResponse::JobCache {
			results,
			max_gb: node.cfg().jobs.cache_gb,
		},
		Err(e) => error(format!("{e:#}")),
	}
}

/// What a job's record says before its events: its id once placed, where, what and since when.
struct Seen {
	/// Its client knows `JobEvent::Known`.
	cached: bool,
	job: Option<JobId>,
	placed: String,
	command: String,
	started: u64,
	session: Option<Box<SessionAddr>>,
	gpus: u32,
}

/// `Attach`: the events of a job this daemon took up from the daemon before, as `Run` streams them.
async fn attach_job(node: &Arc<Node>, job: JobId, r: &mut Reader, w: &mut OwnedWriteHalf) -> std::io::Result<()> {
	let id = job.to_string();
	let (tx, rx) = mpsc::channel(256);
	// Claimed before anything else: a second client gets an error and changes nothing.
	let run = match node.origin.attach(job, tx) {
		Ok(run) => run,
		Err(e) => return send(w, &error(format!("{e:#}"))).await,
	};
	let s = node
		.origin
		.running()
		.into_iter()
		.find(|s| s.job == id)
		.unwrap_or_default();
	// At once: a client counts the daemon back on its first answer, and a quiet job may send nothing for long.
	let message = format!("job {} on {} taken up again", job.short(), s.executor);
	// Running before anything can fail: the claim took the job from the grace that would cancel it.
	let run = tokio::spawn(run);
	if send(w, &ApiResponse::Note { message, hint: false }).await.is_err() {
		node.origin.cancel(job);
	}
	let seen = Seen {
		cached: false,
		job: Some(job),
		placed: s.executor,
		command: s.command,
		started: s.started_ms,
		// shortcut: its record lacks both; keep them there when usage of restarted jobs matters.
		session: None,
		gpus: 0,
	};
	follow(node, job, run, rx, seen, r, w).await
}

/// Stream a job's events to the client until the job ends, cancelling it when the client goes; then record it and
/// send `End`. A written `Output` is reported, so a job taken up again resends only what no client wrote out.
async fn follow(
	node: &Arc<Node>,
	id: JobId,
	run: tokio::task::JoinHandle<anyhow::Result<()>>,
	mut rx: mpsc::Receiver<JobEvent>,
	seen: Seen,
	r: &mut Reader,
	w: &mut OwnedWriteHalf,
) -> std::io::Result<()> {
	let Seen {
		cached,
		mut job,
		mut placed,
		command,
		started,
		session,
		gpus,
	} = seen;
	let (mut code, mut used, mut gone) = (None, (None, None), false);
	// The client is gone, and the job goes on for others.
	let mut left = false;
	let (mut began, mut ran_ms, mut known) = (None, None, false);
	// A panic below leaves nobody to follow the job: it is cancelled.
	let _panics = Followed(node, id);
	loop {
		tokio::select! {
			ev = rx.recv() => {
				let Some(ev) = ev else { break };
				match &ev {
					JobEvent::Placed { job: j, node: at, .. } => {
						(job, placed) = (Some(*j), at.clone());
						if gone && !left {
							left = node.origin.leave(*j);
						}
					}
					JobEvent::Exited {
						code: c,
						cpu_ms,
						peak_mb,
						ms,
						..
					} => (code, used, ran_ms) = (*c, (*cpu_ms, *peak_mb), Some(*ms)),
					JobEvent::Started { .. } => {
						began.get_or_insert_with(Instant::now);
					}
					JobEvent::Known { node: Some(_), .. } => known = true,
					_ => {}
				}
				let out = match &ev {
					JobEvent::Output { seq, .. } => *seq,
					_ => 0,
				};
				if gone {
					// What no client reads must not hold the job up.
					if left && out > 0 {
						node.origin.shown(id, out);
					}
					continue;
				}
				let ev = match ev {
					JobEvent::Known { message, .. } if !cached => ApiResponse::Note { message, hint: true },
					ev => ApiResponse::Job(ev),
				};
				if send(w, &ev).await.is_err() {
					gone = true;
					if let Some(j) = job {
						left = node.origin.leave(j);
					}
				} else if out > 0 {
					node.origin.shown(id, out);
				}
			}
			_ = closed(r), if !gone => {
				gone = true;
				left = node.origin.leave(id);
			}
		}
	}
	let result = run.await;
	let cancelled = matches!(&result, Ok(Err(e)) if format!("{e:#}").contains("cancelled"));
	// A job cancelled before it was placed is recorded too, so `jobs` shows it cancelled.
	let Some(job) = job.or(cancelled.then_some(id)) else {
		return send(w, &ApiResponse::End).await;
	};
	let mut unrecorded = false;
	let mut sent = Ok(());
	if let Some(kept) = record_kept(node, job) {
		let ev = match kept {
			Ok(entry) => JobEvent::Kept { entry },
			Err(e) => {
				unrecorded = true;
				JobEvent::Failed {
					reason: format!("{e:#}"),
					lost: false,
				}
			}
		};
		sent = send(w, &ApiResponse::Job(ev)).await;
	}
	let state = match &result {
		Ok(Ok(())) if !unrecorded => "exited",
		_ if cancelled => "cancelled",
		_ => "failed",
	};
	let summary = JobSummary {
		job: job.to_string(),
		origin: node.me.clone(),
		executor: placed,
		command,
		state: state.into(),
		code,
		started_ms: started,
		ms: now_ms().saturating_sub(started),
		cpu_ms: used.0,
		peak_mb: used.1,
		..Default::default()
	};
	// One taken up again may have begun before; one with a known result ran nothing.
	if !known && let Some(ms) = ran_ms.or_else(|| began.map(|b: Instant| b.elapsed().as_millis() as u64)) {
		let failed = !cancelled && (state == "failed" || code != Some(0));
		let asked = crate::usage::Asked {
			on: &summary.executor,
			session: session.as_deref(),
			command: summary.command.clone(),
			array: false,
			used: Used::one(ms, failed, used.0, used.1, gpus),
		};
		crate::usage::asked(node, asked);
	}
	if let Err(e) = node.store.job_put(JobRecord { summary }) {
		tracing::warn!("could not record job {}: {e:#}", job.short());
	}
	if sent.is_ok() {
		sent = send(w, &ApiResponse::End).await;
	}
	// The client has the end (or is gone) and the kept results are recorded: the executor may let the job go.
	node.origin.ended(job, sent.is_ok()).await;
	sent
}

/// Cancels its job when a panic ends the task of its client.
struct Followed<'a>(&'a Node, JobId);

impl Drop for Followed<'_> {
	fn drop(&mut self) {
		if std::thread::panicking() {
			self.0.origin.cancel(self.1);
		}
	}
}

/// Put what the executor of `job` kept for it into this node's stash records.
pub(crate) fn record_kept(node: &Node, job: JobId) -> Option<anyhow::Result<StashEntry>> {
	let (entry, rules) = node.origin.take_kept(job)?;
	Some(node.stash.record(entry.clone(), rules).map(|()| entry))
}

/// Register `job` unless a workspace pass holds its folder.
pub(crate) fn begin_job(node: &Node, job: JobId, req: &RunRequest) -> bool {
	node.workspaces
		.start_job(Path::new(&req.root), || node.origin.begin(job, req))
}

async fn wait_for_workspace(
	workspaces: &sc_workspace::Workspaces,
	root: &Path,
	timeout: Duration,
	mut begin: impl FnMut(),
) -> bool {
	let deadline = Instant::now() + timeout;
	loop {
		if Instant::now() >= deadline {
			return false;
		}
		if workspaces.start_job(root, &mut begin) {
			return true;
		}
		let remaining = deadline.saturating_duration_since(Instant::now());
		if remaining.is_zero() {
			return false;
		}
		tokio::time::sleep(WORKSPACE_POLL.min(remaining)).await;
	}
}

#[cfg(test)]
mod tests {
	use super::*;
	use std::sync::atomic::{AtomicBool, Ordering};

	#[tokio::test]
	async fn workspace_wait_times_out_without_registering_the_job() {
		let dir = tempfile::tempdir().unwrap();
		let root = dir.path().join("project");
		std::fs::create_dir(&root).unwrap();
		let (tx, _rx) = mpsc::channel(1);
		let ws = sc_workspace::Workspaces::new("test", sc_config::Paths::from_home(&dir.path().join("state")), tx);
		let _held = ws.hold(&root).unwrap();
		let registered = AtomicBool::new(false);
		let waited = tokio::time::timeout(
			Duration::from_millis(100),
			wait_for_workspace(&ws, &root, Duration::from_millis(10), || {
				registered.store(true, Ordering::SeqCst)
			}),
		)
		.await
		.expect("the injected wait limit ends the retry");
		assert!(!waited);
		assert!(!registered.load(Ordering::SeqCst));
	}
}
