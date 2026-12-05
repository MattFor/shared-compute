//! The local API (DESIGN.md, Local API): one task per connection, one JSON request per line.

use crate::node::{Node, arrived, lock};
use crate::notice;
use sc_proto::api::{ApiRequest, ApiResponse, Attachment, JobEvent, JobSummary, RunRequest, StashEvent, TrafficEvent};
use sc_proto::codec::to_cbor;
use sc_proto::{Chat, ChatTarget, Dest, JobId, MsgId, ReceiptState, SessionAddr, kind, now_ms};
use sc_store::JobRecord;
use sc_transport::local::{self, ServerRead, ServerStream, ServerWrite as OwnedWriteHalf};
use std::collections::HashSet;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::io::{AsyncBufRead, AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::sync::{mpsc, oneshot};

/// Longest request line.
const MAX_LINE: usize = 1 << 20;
/// Longest `Inbox { wait_s }`.
const MAX_WAIT_S: u64 = 3600;

type Reader = BufReader<ServerRead>;

async fn send(w: &mut OwnedWriteHalf, r: &ApiResponse) -> std::io::Result<()> {
	let mut b = serde_json::to_vec(r)?;
	b.push(b'\n');
	w.write_all(&b).await
}

fn error(e: impl std::fmt::Display) -> ApiResponse {
	ApiResponse::Error { message: e.to_string() }
}

/// Resolves once the client closed its end (anything it writes meanwhile is discarded).
async fn closed<R: AsyncBufRead + Unpin>(r: &mut R) {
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
		if handle(&node, req, &mut r, &mut w).await.is_err() {
			return;
		}
	}
}

async fn handle(node: &Arc<Node>, req: ApiRequest, r: &mut Reader, w: &mut OwnedWriteHalf) -> std::io::Result<()> {
	let answer = match req {
		ApiRequest::Status => ApiResponse::Status(node.status()),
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
		ApiRequest::Caps { needs, group } => match node.check_group_filter(group.as_deref(), None) {
			Ok(()) => {
				let req = RunRequest {
					needs,
					group,
					..Default::default()
				};
				ApiResponse::Placement {
					candidates: sc_jobs::place(&node.nodes(), &node.me, &req, 0.0, &|_| false),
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
		ApiRequest::Groups | ApiRequest::Listen { .. } => todo_group(),
		ApiRequest::Push { node: to, paths } => return push(node, to, paths, w).await,
		ApiRequest::Inbox { session, ack, wait_s } => return inbox(node, session, ack, wait_s, r, w).await,
		ApiRequest::Register { session } => match node.register(session) {
			Ok(()) => ApiResponse::Ok,
			Err(e) => error(e),
		},
		ApiRequest::Run(req) => match node.check_group_filter(req.group.as_deref(), req.on.as_deref()) {
			Err(e) => error(format!("{e:#}")),
			Ok(()) if req.dry_run => match node.origin.plan(&req, &node.nodes()).await {
				Ok(candidates) => ApiResponse::Placement { candidates },
				Err(e) => error(format!("{e:#}")),
			},
			Ok(()) => return run_job(node, req, r, w).await,
		},
		ApiRequest::Jobs => {
			let mut jobs = node.executor.running();
			jobs.extend(node.origin.running());
			let live: HashSet<String> = jobs.iter().map(|j| j.job.clone()).collect();
			jobs.extend(
				node.store
					.jobs_recent(100)
					.into_iter()
					.map(|r| r.summary)
					.filter(|s| !live.contains(&s.job)),
			);
			ApiResponse::JobList { jobs }
		}
		ApiRequest::Cancel { job } => {
			if node.executor.cancel(job) | node.origin.cancel(job) {
				ApiResponse::Ok
			} else {
				error(format!("no running job {job}"))
			}
		}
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
		ApiRequest::StashGet { id, to, delete_remote } => {
			let stash = node.stash.clone();
			let (tx, rx) = mpsc::channel(64);
			let task = tokio::spawn(async move { stash.get(&id, to, delete_remote, tx).await });
			drain(rx, w).await?;
			if let Ok(Ok(())) = task.await {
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
		ApiRequest::Touch { client_ip } => {
			notice::touch(node, client_ip).await;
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
		ApiRequest::Shutdown => {
			send(w, &ApiResponse::Ok).await?;
			node.shutdown.send_replace(true);
			return Ok(());
		}
		ApiRequest::Invite { uses, .. } if uses != 1 => todo_group(),
		ApiRequest::Invite { group, ttl_s, .. } => return invite(node, group, ttl_s, r, w).await,
	};
	send(w, &answer).await
}

/// Placeholder for the team requests of DESIGN.md that are not built yet.
fn todo_group() -> ApiResponse {
	error("not implemented yet")
}

/// `Invite`: the code at once, then who joined (or why nobody did), then `End`. The invite lasts as long as the
/// client stays connected, up to its time.
async fn invite(
	node: &Arc<Node>,
	group: String,
	ttl_s: u64,
	r: &mut Reader,
	w: &mut OwnedWriteHalf,
) -> std::io::Result<()> {
	let (slot, code, outcome) = match crate::team::open(node, &group) {
		Ok(x) => x,
		Err(e) => return send(w, &error(format!("{e:#}"))).await,
	};
	let listen = node.listen.iter().map(ToString::to_string).collect();
	if let Err(e) = send(w, &ApiResponse::Invited { code, listen }).await {
		crate::team::withdraw(node, slot, "the client went away");
		return Err(e);
	}
	let answer = tokio::select! {
		o = outcome => match o {
			Ok(Ok(name)) => ApiResponse::Joined { name, left: 0 },
			Ok(Err(why)) => error(why),
			Err(_) => error("the invite closed"),
		},
		() = tokio::time::sleep(crate::team::ttl(ttl_s)) => error("the invite expired"),
		() = closed(r) => {
			crate::team::withdraw(node, slot, "the client went away");
			return Ok(());
		}
	};
	crate::team::withdraw(node, slot, "the invite ended");
	send(w, &answer).await?;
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
async fn send_chat(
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
		let id = node
			.mesh
			.send(Dest::Broadcast, kind::CHAT, to_cbor(&chat)?, false)
			.await?;
		out_event(node, id, &chat);
		node.deliver_chat(&me, id, chat, None);
		return Ok(id);
	}
	let mut first = None;
	for d in dests {
		let id = if d == me {
			let local = attachments.iter().map(|p| local_attachment(p)).collect();
			let id = MsgId::random();
			out_event(node, id, &chat);
			node.deliver_chat(&me, id, chat.clone(), Some(local));
			id
		} else {
			let mut c = chat.clone();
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

fn out_event(node: &Node, id: MsgId, chat: &Chat) {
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
	if ack && !items.is_empty() {
		let addr = SessionAddr {
			node: node.me.clone(),
			agent: s.agent.clone(),
			id: s.id.clone(),
		};
		let ids: Vec<MsgId> = items.iter().map(|i| i.id).collect();
		if let Err(e) = node.store.inbox_mark_read(&ids, &addr) {
			return send(w, &error(format!("{e:#}"))).await;
		}
		for i in &items {
			node.receipt(&i.from_node, i.id, addr.clone(), ReceiptState::Read);
		}
	}
	send(w, &ApiResponse::Messages { messages: items }).await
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
	let listener = match tokio::net::TcpListener::bind(&listen).await {
		Ok(l) => l,
		Err(e) => return send(w, &error(format!("listening on {listen}: {e}"))).await,
	};
	send(w, &ApiResponse::Ok).await?;
	let (stop, stop_rx) = oneshot::channel();
	let serve = node.tunnels.serve(listener, far, target, stop_rx);
	tokio::pin!(serve);
	tokio::select! {
		res = &mut serve => {
			if let Err(e) = res {
				send(w, &error(format!("{e:#}"))).await?;
			}
		}
		_ = closed(r) => {
			let _ = stop.send(());
			let _ = serve.await;
		}
	}
	Ok(())
}

async fn run_job(node: &Arc<Node>, req: RunRequest, r: &mut Reader, w: &mut OwnedWriteHalf) -> std::io::Result<()> {
	let (tx, mut rx) = mpsc::channel(256);
	let (n, rq, nodes) = (node.clone(), req.clone(), node.nodes());
	let run = tokio::spawn(async move { n.origin.run(rq, nodes, tx).await });
	let started = now_ms();
	let (mut job, mut placed, mut code, mut gone) = (None::<JobId>, String::new(), None, false);
	loop {
		tokio::select! {
			ev = rx.recv() => {
				let Some(ev) = ev else { break };
				match &ev {
					JobEvent::Placed { job: j, node: at, .. } => {
						(job, placed) = (Some(*j), at.clone());
						if gone {
							node.origin.cancel(*j);
						}
					}
					JobEvent::Exited { code: c, .. } => code = *c,
					_ => {}
				}
				if !gone && send(w, &ApiResponse::Job(ev)).await.is_err() {
					gone = true;
					if let Some(j) = job {
						node.origin.cancel(j);
					}
				}
			}
			_ = closed(r), if !gone => {
				gone = true;
				if let Some(j) = job {
					node.origin.cancel(j);
				}
			}
		}
	}
	let result = run.await;
	let Some(job) = job else {
		return send(w, &ApiResponse::End).await;
	};
	if let Some(mut entry) = node.origin.take_kept(job) {
		if entry.source.is_empty() {
			entry.source = vec![req.root.clone()];
		}
		if let Err(e) = node.stash.record(entry.clone()) {
			tracing::warn!("could not record kept results of job {}: {e:#}", job.short());
		}
		send(w, &ApiResponse::Job(JobEvent::Kept { entry })).await?;
	}
	let state = match &result {
		Ok(Ok(())) => "exited",
		Ok(Err(e)) if format!("{e:#}").contains("cancelled") => "cancelled",
		_ => "failed",
	};
	let full = req.shell.clone().unwrap_or_else(|| req.argv.join(" "));
	let summary = JobSummary {
		job: job.to_string(),
		origin: node.me.clone(),
		executor: placed,
		command: full.chars().take(80).collect(),
		state: state.into(),
		code,
		started_ms: started,
		ms: now_ms().saturating_sub(started),
	};
	if let Err(e) = node.store.job_put(JobRecord { summary }) {
		tracing::warn!("could not record job {}: {e:#}", job.short());
	}
	send(w, &ApiResponse::End).await
}
