//! Read commands: status, nodes, caps, where, sessions, whoami, inbox, jobs, presence, traffic, doctor.

use crate::out::{self, ago, bytes, mb, row};
use crate::{parse_addr, unexpected};
use anyhow::{Context, Result, anyhow};
use sc_client::Client;
use sc_config::{Config, Paths};
use sc_mcp::{connect, node_name};
use sc_proto::api::{ApiRequest, ApiResponse, NodeStatus};
use sc_proto::usage::{UsageBy, UsageRow};
use sc_proto::{Requirement, SessionAddr};
use serde_json::json;

async fn ask(paths: &Paths, req: ApiRequest) -> Result<ApiResponse> {
	connect(paths, true).await?.request(&req).await
}

pub async fn status(paths: &Paths, json: bool) -> Result<()> {
	let s = match ask(paths, ApiRequest::Status).await? {
		ApiResponse::Status(s) => *s,
		other => return Err(unexpected(other)),
	};
	if json {
		return out::json(&s);
	}
	let total = |m: &std::collections::BTreeMap<String, sc_proto::api::LinkCount>| m.values().map(|c| c.bytes).sum();
	let up: Vec<String> = s
		.links
		.iter()
		.map(|l| {
			format!(
				"{} ({}, {}, {} sent, {} received)",
				l.peer,
				l.direction,
				ago(l.since_ms),
				bytes(total(&l.sent)),
				bytes(total(&l.received))
			)
		})
		.collect();
	let down: Vec<String> = s
		.down
		.iter()
		.map(|l| {
			let why = l.error.as_deref().unwrap_or("not connected");
			if l.stopped {
				format!(
					"{}: {why} (stopped; `shared-compute peer retry {}` after fixing it)",
					l.peer, l.peer
				)
			} else {
				format!("{}: {why}", l.peer)
			}
		})
		.collect();
	let list = |v: Vec<String>| if v.is_empty() { "-".to_string() } else { v.join(", ") };
	let widened = Config::load(paths)
		.ok()
		.map(|cfg| {
			cfg.groups
				.iter()
				.filter_map(|g| {
					let fields = crate::team::widened_config(g);
					(!fields.is_empty()).then(|| format!("{} ({})", g.name, fields.join(", ")))
				})
				.collect::<Vec<_>>()
				.join("; ")
		})
		.unwrap_or_default();
	let mut rows = vec![
		row(["node", &s.name]),
		row([
			"key",
			&format!("{} (whole: `shared-compute join-line`)", out::short_key(&s.key)),
		]),
		row(["software", &s.software]),
		row(["links", &list(up)]),
		row(["down", &list(down)]),
		row([
			"jobs",
			&format!(
				"{} running here{}",
				s.running_jobs,
				if s.draining {
					", no new ones (draining: `shared-compute drain --off` ends it)"
				} else {
					""
				}
			),
		]),
		row(["outbox", &format!("{} waiting", s.outbox)]),
		row([
			"listen",
			&if s.listen.is_empty() {
				"- (no TCP listener: `shared-compute invite --listen` opens one)".to_string()
			} else {
				s.listen.join(", ")
			},
		]),
		row(["invites", &format!("{} open", s.invites)]),
	];
	if let Some(h) = &s.hub {
		let state = match &h.error {
			_ if h.waiting => "waiting there".to_string(),
			Some(e) => format!("not there: {e}"),
			None => "connecting".into(),
		};
		rows.push(row(["hub", &format!("{} ({state})", h.addr)]));
	}
	if !widened.is_empty() {
		rows.push(row(["widened groups", &widened]));
	}
	if let Some(reason) = &s.last_group_refusal {
		rows.push(row(["recent group refusal", reason]));
	}
	if let Some(reason) = &s.last_handoff_refusal {
		rows.push(row(["recent handoff refusal", reason]));
	}
	for s in &s.handed_over {
		rows.push(row(["handed over", s]));
	}
	if let Some(line) = restart_line(&s) {
		rows.push(row(["config", &line]));
	}
	for (what, text) in failures(&s) {
		rows.push(row([what, &text]));
	}
	out::table(&rows);
	if let Some(h) = &s.hint {
		println!("\n{h}");
	}
	Ok(())
}

async fn node_list(paths: &Paths) -> Result<Vec<NodeStatus>> {
	match ask(paths, ApiRequest::Nodes).await? {
		ApiResponse::Nodes { nodes } => Ok(nodes),
		other => Err(unexpected(other)),
	}
}

/// `nodes [--group NAME]`: every node this one knows, or only the members of group `group` here.
pub async fn nodes(paths: &Paths, group: Option<String>, json: bool) -> Result<()> {
	if let Some(g) = &group
		&& Config::load(paths).is_ok_and(|c| c.group(g).is_none())
	{
		return Err(anyhow!("no group {g}: `shared-compute group ls` lists them"));
	}
	let mut nodes = node_list(paths).await?;
	if let Some(g) = &group {
		nodes.retain(|n| n.group.as_ref() == Some(g));
	}
	if json {
		return out::json(&nodes);
	}
	let mut rows = vec![row([
		"NODE",
		"STATE",
		"GROUP",
		"HOPS",
		"SYSTEM",
		"CPU",
		"MEM FREE",
		"DISK FREE",
		"JOBS",
		"SESSIONS",
		"SEEN",
		"ALLOW",
	])];
	for n in &nodes {
		let (i, l) = (&n.info, &n.info.load);
		rows.push(vec![
			i.name.clone(),
			if n.online { "online" } else { "offline" }.into(),
			n.group.clone().unwrap_or_else(|| "-".into()),
			n.hops.map_or_else(|| "-".into(), |h| h.to_string()),
			format!("{}/{}", i.os, i.arch),
			format!("{} x {:.1}", l.cpus, l.load1),
			format!("{}/{}", mb(l.mem_avail_mb), mb(l.mem_total_mb)),
			mb(l.disk_free_mb),
			jobs_cell(&i.slots),
			i.sessions.len().to_string(),
			ago(n.last_seen_ms),
			if n.allow.is_empty() {
				"-".into()
			} else {
				n.allow.join(",")
			},
		]);
	}
	out::table(&rows);
	Ok(())
}

/// `busy/max`, `auto` where the node admits by measured room (`max` is then its ceiling), and `draining`.
fn jobs_cell(s: &sc_proto::Slots) -> String {
	let auto = if s.auto { " auto" } else { "" };
	let draining = if s.draining { " draining" } else { "" };
	format!("{}/{}{auto}{draining}", s.busy, s.max)
}

/// `drain [--off] [--wait SECS]`: exit 1 when jobs are left after `wait` seconds.
pub async fn drain(paths: &Paths, on: bool, wait: Option<u64>) -> Result<i32> {
	let mut c = connect(paths, true).await?;
	crate::expect_ok(c.request(&ApiRequest::Drain { on }).await?)?;
	out::note(if on {
		"this node takes no new jobs, until `shared-compute drain --off` or a restart of the daemon"
	} else {
		"this node takes new jobs again"
	});
	let Some(secs) = wait else { return Ok(0) };
	let me = node_name(paths, &mut c).await?;
	let (start, limit) = (std::time::Instant::now(), std::time::Duration::from_secs(secs));
	loop {
		let ApiResponse::JobList { mut jobs } = c.request(&ApiRequest::Jobs).await? else {
			return Err(anyhow!("unexpected answer to jobs"));
		};
		// A `held` job ended: it waits for its origin, which may be away for a day.
		jobs.retain(|j| j.executor == me && !["exited", "failed", "cancelled", "held"].contains(&j.state.as_str()));
		if jobs.is_empty() {
			out::note("no job is left here");
			return Ok(0);
		}
		let left = limit.saturating_sub(start.elapsed());
		if left.is_zero() {
			let ids: Vec<String> = jobs.iter().map(|j| j.job.chars().take(8).collect()).collect();
			eprintln!("still here after {secs} s: {}", ids.join(", "));
			return Ok(1);
		}
		tokio::time::sleep(left.min(std::time::Duration::from_secs(1))).await;
	}
}

pub async fn caps(paths: &Paths, needs: &[String], json: bool) -> Result<()> {
	let reqs = needs
		.iter()
		.map(|n| Requirement::parse(n))
		.collect::<Result<Vec<_>>>()?;
	let nodes = node_list(paths).await?;
	let picked: Vec<_> = nodes
		.iter()
		.map(|n| {
			let caps: Vec<_> = n
				.info
				.caps
				.iter()
				.filter(|c| reqs.is_empty() || reqs.iter().any(|r| r.matches_id(c)))
				.collect();
			(n, caps)
		})
		.collect();
	if json {
		let v: Vec<_> = picked
			.iter()
			.map(|(n, caps)| json!({"node": n.info.name, "online": n.online, "caps": caps}))
			.collect();
		return out::json(&v);
	}
	let mut rows = vec![row(["NODE", "CAPABILITY", "VERSION", "STATE", "DESCRIPTION"])];
	for (n, caps) in &picked {
		let name = if n.online {
			n.info.name.clone()
		} else {
			format!("{} (offline)", n.info.name)
		};
		for c in caps {
			let state = match c.state {
				sc_proto::CapState::Ready => "ready",
				sc_proto::CapState::Startable => "startable",
				sc_proto::CapState::Down => "down",
			};
			let desc = if c.runner {
				format!("{} [runner]", c.description)
			} else {
				c.description.clone()
			};
			rows.push(vec![
				name.clone(),
				c.id.clone(),
				c.version.clone().unwrap_or_default(),
				state.into(),
				desc,
			]);
		}
	}
	out::table(&rows);
	Ok(())
}

/// `where` and `run --dry-run`: candidates best first, then the excluded ones and why. Exit 1 when none fits.
pub async fn placement(paths: &Paths, req: ApiRequest, json: bool) -> Result<i32> {
	let mut c = connect(paths, true).await?;
	let mut found = None;
	sc_mcp::stream(&mut c, &req, |r| match r {
		ApiResponse::Placement { candidates } => {
			found = Some(candidates);
			false
		}
		_ => true,
	})
	.await?;
	let cands = found.ok_or_else(|| anyhow!("the daemon sent no placement"))?;
	if json {
		out::json(&cands)?;
	} else {
		let mut rows = vec![row(["NODE", "SCORE", "RUNNER", "NOTES"])];
		for c in cands.iter().filter(|c| c.eligible) {
			rows.push(vec![
				c.node.clone(),
				format!("{:.1}", c.score),
				c.runner.clone().unwrap_or_default(),
				c.notes.join("; "),
			]);
		}
		for c in cands.iter().filter(|c| !c.eligible) {
			rows.push(vec![c.node.clone(), "out".into(), String::new(), c.notes.join("; ")]);
		}
		out::table(&rows);
		// On stderr: the table on stdout stays as scripts know it.
		match cands.iter().find(|c| c.eligible) {
			Some(c) => eprintln!("A job with these needs goes to {} now.", c.node),
			None => eprintln!("No machine takes a job with these needs now."),
		}
		for c in cands.iter().filter(|c| !c.missing.is_empty()) {
			eprintln!(
				"{0} lacks only {1}. An agent can install it there: shared-compute run --on {0} --no-inputs --no-return \
				 -- COMMAND (see `shared-compute skill`, Setting up a machine).",
				c.node,
				c.missing.join(", ")
			);
		}
	}
	Ok(if cands.iter().any(|c| c.eligible) { 0 } else { 1 })
}

/// `sessions [--all] [--group NAME]`.
pub async fn sessions(paths: &Paths, all: bool, group: Option<String>, json: bool) -> Result<()> {
	let sessions = match ask(paths, ApiRequest::Sessions { all, group }).await? {
		ApiResponse::Sessions { sessions } => sessions,
		other => return Err(unexpected(other)),
	};
	if json {
		return out::json(&sessions);
	}
	let mut rows = vec![row(["SESSION", "NAME", "HOOKS", "SEEN", "FOLDER"])];
	for s in &sessions {
		rows.push(vec![
			s.addr(),
			s.name.clone().unwrap_or_else(|| "-".into()),
			if s.hooks { "yes" } else { "no" }.into(),
			ago(s.last_seen_ms),
			s.cwd.clone(),
		]);
	}
	out::table(&rows);
	Ok(())
}

pub async fn whoami(paths: &Paths, json: bool) -> Result<i32> {
	let home = sc_config::home_dir()?;
	let Some(mut me) = sc_agents::whoami(&home) else {
		eprintln!("not running inside a known agent session");
		return Ok(1);
	};
	// Announce it when a daemon is up; whoami itself works without one.
	if let Ok(mut c) = connect(paths, false).await {
		me.node = node_name(paths, &mut c).await.unwrap_or_default();
		announce(&mut c, &me).await;
	} else {
		me.node = Config::load(paths).map(|c| c.name).unwrap_or_default();
	}
	if json {
		out::json(&me)?;
	} else {
		println!("{}:{}@{}", me.agent, me.id, me.node);
	}
	Ok(0)
}

/// Tell the daemon that session `me` lives here.
async fn announce(c: &mut Client, me: &sc_proto::SessionInfo) {
	let _ = c
		.request(&ApiRequest::Register {
			session: me.clone(),
			activity: None,
			pane: None,
			hint: None,
			person: false,
			notes: false,
			reason: None,
			model: None,
			background: 0,
			worked: false,
		})
		.await;
}

/// The files that `scripts/install --autostart` copies and that changed since they first shipped: what, where, the
/// line that only the newest has, and how to bring it up to date.
fn old_units() -> Vec<String> {
	let config = std::env::var_os("XDG_CONFIG_HOME").map(std::path::PathBuf::from);
	let Some(config) = config.or_else(|| Some(sc_config::home_dir().ok()?.join(".config"))) else {
		return Vec::new();
	};
	let unit = config.join("systemd/user/shared-compute.service");
	let all = [(unit, UNIT, "scripts/install --autostart systemd")];
	let old = all.into_iter().filter_map(|(p, mark, how)| {
		let text = std::fs::read_to_string(&p).ok()?;
		let old = !text.lines().any(|l| l == mark);
		old.then(|| format!("{} is older than this version ships: run `{how}`", p.display()))
	});
	old.collect()
}

/// In packaging/systemd/shared-compute.service: count it up with each change that an installed unit needs.
const UNIT: &str = "# shared-compute unit 2";

/// Unclean ends, caught panics and damaged files, as `status` and `doctor` show them: what, and in words.
fn failures(s: &sc_proto::api::StatusInfo) -> Vec<(&'static str, String)> {
	let mut out = Vec::new();
	let Some(f) = &s.failures else {
		return out;
	};
	if let Some(c) = &f.crash {
		let when = ago(c.ended_ms);
		out.push((
			"crash",
			format!("the last daemon ended uncleanly {when} ago: {}", c.text()),
		));
	}
	if !f.faults.is_empty() {
		let text = format!("a part of this daemon failed and it went on: {}", f.faults.join("; "));
		out.push(("faults", text));
	}
	if !f.damaged.is_empty() {
		let state = s.paths.get("state").map_or("", String::as_str);
		let text = format!(
			"{} did not read (kept in {state}, files in damaged/; delete them when nothing in them is needed)",
			f.damaged.join(", ")
		);
		out.push(("damaged", text));
	}
	out
}

/// What to do when the daemon read settings that it applies only at its start.
pub fn restart_line(s: &sc_proto::api::StatusInfo) -> Option<String> {
	let parts = s.restart_for.join(", ");
	(!parts.is_empty()).then(|| format!("{parts} changed: run `shared-compute daemon --restart` to apply it"))
}

pub async fn inbox(paths: &Paths, ack: bool, wait: Option<u64>, session: Option<String>, json: bool) -> Result<()> {
	let mut c = connect(paths, true).await?;
	let session: Option<SessionAddr> = match session {
		Some(s) => Some(parse_addr(&s, &node_name(paths, &mut c).await?)?),
		None => sc_mcp::my_session(paths, &mut c).await,
	};
	let ApiResponse::Messages { messages } = c
		.request(&ApiRequest::Inbox {
			session,
			ack,
			wait_s: wait,
		})
		.await?
	else {
		return Err(anyhow!("unexpected answer to inbox"));
	};
	if json {
		return out::json(&messages);
	}
	if messages.is_empty() {
		out::note("no unread messages (--wait SECS waits for one)");
	}
	let shown: Vec<String> = messages.iter().map(sc_mcp::show_message).collect();
	if !shown.is_empty() {
		println!("{}", shown.join("\n\n"));
	}
	Ok(())
}

pub async fn jobs(paths: &Paths, json: bool) -> Result<()> {
	let ApiResponse::JobList { jobs } = ask(paths, ApiRequest::Jobs).await? else {
		return Err(anyhow!("unexpected answer to jobs"));
	};
	if json {
		return out::json(&jobs);
	}
	let mut rows = vec![row([
		"JOB", "STATE", "CODE", "ORIGIN", "EXECUTOR", "STARTED", "TIME", "CPU", "MEM", "COMMAND",
	])];
	// An array is one line.
	for j in jobs.iter().filter(|j| j.batch.is_none()) {
		rows.push(vec![
			j.job.chars().take(8).collect(),
			j.state.clone(),
			j.code.map_or_else(|| "-".into(), |c| c.to_string()),
			j.origin.clone(),
			j.executor.clone(),
			ago(j.started_ms),
			out::age(j.ms),
			j.cpu_ms.map_or_else(|| "-".into(), out::age),
			j.peak_mb.map_or_else(|| "-".into(), out::mb),
			j.note
				.as_ref()
				.map_or_else(|| j.command.clone(), |n| format!("{} ({n})", j.command)),
		]);
	}
	out::table(&rows);
	Ok(())
}

/// `usage`: what jobs used in the last `since_s` seconds.
pub async fn usage(paths: &Paths, by: UsageBy, since_s: u64, all: bool, json: bool) -> Result<()> {
	let since_ms = sc_proto::now_ms().saturating_sub(since_s.saturating_mul(1000));
	let (reports, silent) = match ask(paths, ApiRequest::Usage { by, since_ms, all }).await? {
		ApiResponse::Usage { reports, silent } => (reports, silent),
		other => return Err(unexpected(other)),
	};
	if !silent.is_empty() {
		out::note(&format!("no report from {} (too old, or no answer)", silent.join(", ")));
	}
	if json {
		return out::json(&reports);
	}
	let what = match by {
		UsageBy::Session => "SESSION",
		UsageBy::Node => "NODE",
		UsageBy::Group => "GROUP",
		UsageBy::Command => "COMMAND",
		UsageBy::Day => "DAY (UTC)",
	};
	let mut first = true;
	for r in &reports {
		for (title, side) in [("ran", &r.ran), ("asked for", &r.asked)] {
			if !std::mem::take(&mut first) {
				println!();
			}
			if side.is_empty() {
				println!("{} {title}: nothing", out::cell(&r.node));
				continue;
			}
			println!("{} {title}:", out::cell(&r.node));
			out::table(&usage_rows(what, by, side));
		}
	}
	Ok(())
}

fn usage_rows(what: &str, by: UsageBy, side: &[UsageRow]) -> Vec<Vec<String>> {
	let unknown = || "-".to_string();
	let mut rows = vec![row([what, "GROUP", "JOBS", "FAILED", "TIME", "CPU", "GPU", "PEAK MEM"])];
	rows.extend(side.iter().map(|r| {
		let u = &r.used;
		let cpu = u.cpu_ms.map(out::span);
		vec![
			match by {
				UsageBy::Group if r.key.is_empty() => "(own machines)".into(),
				// An id as `sessions` shortens it still names the session.
				UsageBy::Session => r
					.key
					.chars()
					.take(r.key.find(':').map_or(usize::MAX, |i| i + 9))
					.collect(),
				_ => r.key.clone(),
			},
			r.group.clone().unwrap_or_else(unknown),
			u.jobs.to_string(),
			u.failed.to_string(),
			out::span(u.wall_ms),
			// Some of the jobs did not say: it was more.
			cpu.map_or_else(unknown, |c| if u.unmeasured > 0 { c + "+" } else { c }),
			u.gpu_ms.map_or_else(unknown, out::span),
			u.peak_mb.map_or_else(unknown, out::mb),
		]
	}));
	if by != UsageBy::Node {
		for r in &mut rows {
			r.remove(1);
		}
	}
	rows
}

/// `presence`; with `active`, only the active node (`here`, a name, or nothing) and never an auto-start.
pub async fn presence(paths: &Paths, active: bool, json: bool) -> Result<i32> {
	let mut c = match connect(paths, !active).await {
		Ok(c) => c,
		Err(_) if active => return Ok(1),
		Err(e) => return Err(e),
	};
	let (nodes, act) = match c.request(&ApiRequest::Presence).await? {
		ApiResponse::PresenceReport { nodes, active } => (nodes, active),
		other => return Err(unexpected(other)),
	};
	if active {
		if let Some(a) = act {
			let here = node_name(paths, &mut c).await.unwrap_or_default();
			println!("{}", if a == here { "here" } else { a.as_str() });
		}
		return Ok(0);
	}
	if json {
		let v: Vec<_> = nodes
			.iter()
			.map(|(n, p, online)| json!({"node": n, "online": online, "presence": p}))
			.collect();
		out::json(&json!({"nodes": v, "active": act}))?;
		return Ok(0);
	}
	let opt = |v: Option<u64>| v.map_or_else(|| "-".into(), out::age);
	let mut rows = vec![row([
		"NODE", "ONLINE", "IDLE", "PROMPT", "FOCUS", "NOTICES", "PRIORITY",
	])];
	for (n, p, online) in &nodes {
		let shows = match (p.can_notify, p.can_fallback) {
			(true, true) => "yes, fallback",
			(true, false) => "yes",
			(false, true) => "fallback",
			(false, false) => "no",
		};
		let focus = p.focus.clone().unwrap_or_else(|| "-".into());
		rows.push(vec![
			n.clone(),
			if *online { "yes" } else { "no" }.into(),
			opt(p.idle_ms),
			opt(p.prompt_age_ms),
			if p.remote_viewer {
				format!("{focus} (remote viewer)")
			} else {
				focus
			},
			shows.into(),
			p.priority.to_string(),
		]);
	}
	out::table(&rows);
	match act {
		Some(a) => println!("notices go to {a}"),
		None => println!("nobody is active: notices go to a fallback command, if any"),
	}
	Ok(0)
}

pub async fn traffic(paths: &Paths, since: Option<u64>, json: bool) -> Result<()> {
	let since_ms = since.map(|s| sc_proto::now_ms().saturating_sub(s.saturating_mul(1000)));
	let ApiResponse::Traffic { events } = ask(paths, ApiRequest::Traffic { since_ms, limit: None }).await? else {
		return Err(anyhow!("unexpected answer to traffic"));
	};
	if json {
		return out::json(&events);
	}
	let mut rows = vec![row(["AGE", "DIR", "ID", "FROM", "TO", "REACHED", "READ", "TEXT"])];
	for e in &events {
		let from = e
			.from_session
			.as_ref()
			.map_or_else(|| e.from_node.clone(), ToString::to_string);
		rows.push(vec![
			ago(e.ts_ms),
			e.direction.clone(),
			e.id.short(),
			from,
			out::target(&e.target),
			e.delivered.len().to_string(),
			e.read.len().to_string(),
			e.preview.replace('\n', " "),
		]);
	}
	out::table(&rows);
	Ok(())
}

/// `handoff now`: one line per moved session; exit 1 when none opened.
pub async fn handoff(paths: &Paths, keep: bool, json: bool) -> Result<i32> {
	let ApiResponse::Handoff {
		target, opened, note, ..
	} = ask(paths, ApiRequest::Handoff { keep }).await?
	else {
		return Err(anyhow!("unexpected answer to handoff"));
	};
	handed_over(json, &target, &opened, &note, "")
}

/// `handoff keep`.
pub async fn handoff_keep(paths: &Paths, session: Option<String>) -> Result<i32> {
	let mut c = connect(paths, true).await?;
	let session = handed_session(paths, &mut c, session.as_deref()).await?;
	let kept = session.to_string();
	match c.request(&ApiRequest::HandoffKeep { session }).await? {
		ApiResponse::Ok => {
			println!("{kept} stays open");
			Ok(0)
		}
		ApiResponse::Error { message } => Err(anyhow!("{message}")),
		r => Err(unexpected(r)),
	}
}

/// The session a handover is about: `named` (AGENT:ID), else the one this command runs in.
async fn handed_session(paths: &Paths, c: &mut Client, named: Option<&str>) -> Result<SessionAddr> {
	let node = node_name(paths, c).await?;
	if let Some(s) = named {
		return parse_addr(s, &node);
	}
	let me = sc_agents::whoami(&sc_config::home_dir()?)
		.ok_or_else(|| anyhow!("not in an agent session: name one with --session AGENT:ID"))?;
	announce(c, &me).await;
	Ok(SessionAddr {
		node,
		agent: me.agent,
		id: me.id,
	})
}

/// What a handover did, one line per session; 1 when none opened.
fn handed_over(json: bool, target: &str, opened: &[sc_proto::handoff::Opened], note: &str, old: &str) -> Result<i32> {
	if json {
		out::json(&json!({"target": target, "opened": opened, "note": note, "old": old}))?;
	} else {
		for o in opened {
			let at = if o.at.is_empty() { "not opened" } else { &o.at };
			let node = if o.node.is_empty() { target } else { &o.node };
			println!("{node}: {at} ({})", o.note);
			if !o.old.is_empty() {
				println!("the session here {}", o.old);
			}
		}
		if !note.is_empty() {
			println!("{note}");
		}
	}
	Ok(if opened.iter().any(|o| !o.at.is_empty()) { 0 } else { 1 })
}

/// `handoff to`: the steps on stderr, then what opened; exit 1 when it did not.
pub async fn handoff_to(paths: &Paths, to: crate::HandoffTo, json: bool) -> Result<i32> {
	use std::io::Read;
	const MAX: usize = sc_proto::handoff::BRIEF_MAX;
	let mut brief = to.brief.unwrap_or_default();
	if let Some(f) = &to.brief_file {
		let mut from: Box<dyn Read> = if f.as_os_str() == "-" {
			Box::new(std::io::stdin())
		} else {
			Box::new(std::fs::File::open(f).with_context(|| format!("reading {}", f.display()))?)
		};
		let mut buf = Vec::new();
		from.by_ref().take(MAX as u64 + 1).read_to_end(&mut buf)?;
		brief = String::from_utf8_lossy(&buf).into_owned();
	}
	if brief.len() > MAX {
		return Err(anyhow!(
			"a brief has at most {MAX} bytes: put the rest in a file of the project and name it in the brief"
		));
	}
	let mut c = connect(paths, true).await?;
	let session = handed_session(paths, &mut c, to.session.as_deref()).await?;
	let addr = session.to_string();
	c.start(&ApiRequest::HandoffTo {
		node: to.node,
		session,
		agent: to.agent,
		fresh: to.fresh,
		brief,
		sync: !to.no_sync,
		model: to.model,
		wait_s: to.wait,
		keep: to.keep,
	})
	.await?;
	loop {
		match c.next().await? {
			Some(ApiResponse::Note { message, .. }) => eprintln!("{message}"),
			Some(ApiResponse::Handoff {
				target,
				opened,
				note,
				old,
			}) => {
				let code = handed_over(json, &target, &opened, &note, &old)?;
				if code == 0 && !json {
					let old = if old.is_empty() { "still runs" } else { &old };
					println!("the session here ({addr}) {old}");
				}
				return Ok(code);
			}
			Some(ApiResponse::Error { message }) => return Err(anyhow!("{message}; the session here is as it was")),
			Some(r) => return Err(unexpected(r)),
			None => {
				return Err(anyhow!(
					"the daemon stopped during the handover: look at the target before another try"
				));
			}
		}
	}
}

/// `doctor`: every check on one line each; exit 1 when something essential is wrong.
pub async fn doctor(paths: &Paths) -> Result<i32> {
	let mut bad = false;
	let mut line = |ok: bool, what: &str, detail: String| {
		bad |= !ok;
		println!("{:<5} {what:<10} {detail}", if ok { "ok" } else { "FAIL" });
	};
	let cfg = Config::load(paths);
	match &cfg {
		Ok(c) => line(
			true,
			"config",
			format!("{} (node {})", paths.config_file().display(), c.name),
		),
		Err(e) => line(false, "config", format!("{e:#}; run `shared-compute init`")),
	}
	if let Ok(c) = &cfg {
		let f = &c.workspace.folders;
		let shared = if f.is_empty() { "none".to_string() } else { f.join(", ") };
		println!("{:<5} {:<10} {shared}", "-", "workspaces");
		for g in &c.groups {
			let fields = crate::team::widened_config(g);
			if !fields.is_empty() {
				println!(
					"WARN  {:<10} {} widens defaults: {}",
					"group",
					g.name,
					fields.join(", ")
				);
			}
		}
	}
	let idf = paths.identity_file();
	match std::fs::read_to_string(&idf) {
		Ok(seed) => match sc_proto::Identity::from_seed_hex("doctor", &seed) {
			Ok(id) => {
				let mode = std::fs::metadata(&idf)
					.map(|m| sc_config::os::mode_of(&m) & 0o777)
					.unwrap_or(0);
				let detail = format!("{} {}", idf.display(), out::short_key(&id.public().to_string()));
				// Windows has no modes: the profile folder's ACL keeps the file private.
				if !cfg!(unix) || mode & 0o077 == 0 {
					line(true, "identity", detail);
				} else {
					line(
						false,
						"identity",
						format!("{detail}: mode {mode:o}, should be 600 (chmod 600 it)"),
					);
				}
			}
			Err(e) => line(false, "identity", format!("{}: {e:#}", idf.display())),
		},
		Err(e) => line(false, "identity", format!("{}: {e}", idf.display())),
	}
	match connect(paths, false).await {
		Err(e) => {
			line(false, "daemon", format!("{e:#}"));
			if let Some(c) = sc_daemon::last_crash(paths) {
				println!("WARN  {:<10} {} ago: {}", "crash", ago(c.ended_ms), c.text());
			}
		}
		Ok(mut c) => daemon_checks(&mut c, &mut line).await,
	}
	for l in old_units() {
		println!("WARN  {:<10} {l}", "autostart");
	}
	for (label, state) in crate::agents::hook_report() {
		println!("{:<5} {label:<17} {state}", "-");
	}
	Ok(i32::from(bad))
}

async fn daemon_checks(c: &mut Client, line: &mut impl FnMut(bool, &str, String)) {
	let st = match c.request(&ApiRequest::Status).await {
		Ok(ApiResponse::Status(s)) => *s,
		Ok(other) => return line(false, "daemon", format!("{:#}", unexpected(other))),
		Err(e) => return line(false, "daemon", format!("{e:#}")),
	};
	line(true, "daemon", format!("{} as node {}", st.software, st.name));
	if let Some(reason) = &st.last_group_refusal {
		println!("WARN  group job {reason}");
	}
	if let Some(l) = restart_line(&st) {
		println!("WARN  config: {l}");
	}
	for (what, text) in failures(&st) {
		println!("WARN  {what:<10} {text}");
	}
	if let Some(reason) = &st.last_handoff_refusal {
		println!("WARN  handoff {reason}");
	}
	for l in &st.links {
		line(
			true,
			"link",
			format!("{} up ({}, {})", l.peer, l.direction, ago(l.since_ms)),
		);
	}
	for l in &st.down {
		let stop = if l.stopped {
			" (stopped after an authentication failure: `peer retry`)"
		} else {
			""
		};
		line(
			false,
			"link",
			format!(
				"{} down: {}{stop}",
				l.peer,
				l.error.as_deref().unwrap_or("not connected")
			),
		);
	}
	line(true, "PATH", st.path_env.clone());
	line(
		true,
		"cgroups",
		if st.cgroup_kills {
			"cgroup v2 kills in use".into()
		} else {
			"cgroup kills not in use (process group and mark sweep)".into()
		},
	);
	if st.mem_unenforced {
		println!("WARN  memory     jobs.enforce_mem has no effect: no systemd scope with a memory controller here");
	}
	if let Some(off) = &st.wake_off {
		line(false, "wake", off.clone());
	}
	if let Ok(ApiResponse::Nodes { nodes }) = c.request(&ApiRequest::Nodes).await
		&& let Some(me) = nodes.iter().find(|n| n.info.name == st.name)
	{
		let ids: Vec<&str> = me.info.caps.iter().map(|c| c.id.as_str()).collect();
		line(true, "probes", format!("{} capabilities: {}", ids.len(), ids.join(" ")));
	}
	if let Ok(ApiResponse::Mirrors { mirrors }) = c.request(&ApiRequest::Mirrors).await {
		for m in mirrors {
			let way = if m.one_way { "one way to" } else { "with" };
			let last = if m.last_ms == 0 { "no pass yet".into() } else { m.last };
			line(
				m.ok || m.last_ms == 0,
				"mirror",
				format!("{} {way} {}: {last}", m.root, m.node),
			);
		}
	}
	if let Ok(ApiResponse::PresenceReport { nodes, active }) = c.request(&ApiRequest::Presence).await {
		let mine = nodes.iter().find(|(n, ..)| *n == st.name).map(|(_, p, _)| p);
		let idle = mine.and_then(|p| p.idle_ms).map_or_else(|| "unknown".into(), out::age);
		let shows = mine.is_some_and(|p| p.can_notify);
		let act = active.unwrap_or_else(|| "nobody".into());
		line(
			true,
			"presence",
			format!("idle {idle}, shows notices: {shows}, active node: {act}"),
		);
	}
}
