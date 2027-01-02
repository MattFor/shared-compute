//! Presence and notices (DESIGN.md, Presence and notices): where the person is, and showing them a notice there.

use crate::node::{Node, lock};
use anyhow::{Result, bail};
use sc_config::Grant;
use sc_proto::codec::to_cbor;
use sc_proto::{Dest, Notice, Presence, PresenceTouch, kind, now_ms};
use serde::{Deserialize, Serialize};
use std::net::IpAddr;
use std::process::Stdio;
use std::time::Duration;
use tracing::{debug, warn};

/// Signs this close together count as a tie: a remote viewer settles it. Else no node is the active one, and only
/// a notice with no fallback goes by priority and name.
const TIE_MS: u64 = 10_000;
const COMMAND_LIMIT: Duration = Duration::from_secs(30);

/// A `NOTICE` body: the notice, plus whether the receiver should run its fallback command. Older nodes read it
/// as a plain `Notice` (CBOR maps ignore unknown keys).
#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct NoticeBody {
	#[serde(flatten)]
	pub notice: Notice,
	#[serde(default)]
	pub fallback: bool,
}

/// Nodes a notice may go to under `active`, best first.
pub(crate) fn ranked(nodes: &[(String, Presence, bool)], active_ms: u64) -> Vec<String> {
	let mut left: Vec<(&str, u64, &Presence)> = nodes
		.iter()
		.filter(|(_, p, online)| *online && p.can_notify)
		.filter(|(_, p, _)| p.active_within(active_ms))
		.filter_map(|(n, p, _)| Some((n.as_str(), p.freshest_ms()?, p)))
		.collect();
	let mut out = Vec::new();
	while let Some(freshest) = left.iter().map(|x| x.1).min() {
		let (mut tie, rest): (Vec<_>, Vec<_>) = left.into_iter().partition(|x| x.1 <= freshest + TIE_MS);
		tie.sort_by(|a, b| {
			b.2.remote_viewer
				.cmp(&a.2.remote_viewer)
				.then(b.2.priority.cmp(&a.2.priority))
				.then(a.0.cmp(b.0))
		});
		out.extend(tie.into_iter().map(|x| x.0.to_string()));
		left = rest;
	}
	out
}

/// Nodes that can run a fallback command, by priority then name.
fn fallbacks(nodes: &[(String, Presence, bool)]) -> Vec<String> {
	let mut v: Vec<&(String, Presence, bool)> = nodes.iter().filter(|(_, p, on)| *on && p.can_fallback).collect();
	v.sort_by(|a, b| b.1.priority.cmp(&a.1.priority).then(a.0.cmp(&b.0)));
	v.into_iter().map(|x| x.0.clone()).collect()
}

/// Every node's presence, with prompt touches heard here folded in; see [`granted_only`].
pub(crate) fn report(node: &Node) -> Vec<(String, Presence, bool)> {
	let now = now_ms();
	let touches = lock(&node.touches).clone();
	let rep = node
		.mesh
		.presence()
		.into_iter()
		.map(|(n, mut p, online)| {
			if let Some(t) = touches.get(&n) {
				let age = now.saturating_sub(*t);
				p.prompt_age_ms = Some(p.prompt_age_ms.map_or(age, |a| a.min(age)));
			}
			(n, p, online)
		})
		.collect();
	granted_only(rep, |n| node.mesh.may_send(n, Grant::Notify))
}

/// A node this one sends no notices to (`may` is false) neither shows them nor runs a fallback, whatever its
/// presence claims, so its idle time and priority never win a route.
fn granted_only(rep: Vec<(String, Presence, bool)>, may: impl Fn(&str) -> bool) -> Vec<(String, Presence, bool)> {
	rep.into_iter()
		.map(|(n, mut p, online)| {
			if !may(&n) {
				(p.can_notify, p.can_fallback) = (false, false);
			}
			(n, p, online)
		})
		.collect()
}

/// The node a person is at now, as far as the signs agree.
pub(crate) fn active(node: &Node, report: &[(String, Presence, bool)]) -> Option<String> {
	person_at(report, node.cfg().presence.active_s.saturating_mul(1000))
}

/// The first of [`ranked`], unless another node's sign is as good: a person is at one machine at a time.
fn person_at(nodes: &[(String, Presence, bool)], active_ms: u64) -> Option<String> {
	let best = ranked(nodes, active_ms);
	let sign = |name: &String| {
		let (_, p, _) = nodes.iter().find(|(n, ..)| n == name)?;
		Some((p.freshest_ms()?, p.remote_viewer))
	};
	let first = sign(best.first()?)?;
	let tie = best
		.iter()
		.skip(1)
		.filter_map(sign)
		.any(|(age, viewer)| age.abs_diff(first.0) <= TIE_MS && viewer == first.1);
	(!tie).then(|| best[0].clone())
}

/// Route a notice (`active`, `all`, `fallback` or a node name); returns where it went.
pub(crate) async fn notify(node: &Node, mut notice: Notice, route: Option<String>) -> Result<Vec<String>> {
	notice.from_node = node.me.clone();
	notice.ts_ms = now_ms();
	let rep = report(node);
	let route = route
		.filter(|r| !r.trim().is_empty())
		.unwrap_or_else(|| "active".into());
	match route.as_str() {
		"all" => {
			let mut shown = Vec::new();
			for (n, p, online) in &rep {
				if *online && p.can_notify && send(node, n, &notice, false).await {
					shown.push(n.clone());
				}
			}
			Ok(shown)
		}
		"active" => {
			if active(node, &rep).is_none() {
				let shown = fallback(node, &rep, notice.clone()).await?;
				if !shown.is_empty() {
					return Ok(shown);
				}
			}
			for n in ranked(&rep, node.cfg().presence.active_s.saturating_mul(1000)) {
				if send(node, &n, &notice, false).await {
					return Ok(vec![n]);
				}
			}
			fallback(node, &rep, notice).await
		}
		"fallback" => fallback(node, &rep, notice).await,
		n => {
			if !node.mesh.may_send(n, Grant::Notify) {
				bail!(
					"{} does not send notices to {n} (its peer entry's `send` lacks notify)",
					node.me
				)
			}
			if !node.mesh.reachable(n) {
				bail!("{n} is not reachable")
			}
			if !send(node, n, &notice, false).await {
				bail!("could not send the notice to {n}")
			}
			Ok(vec![n.to_string()])
		}
	}
}

/// Nobody is active: this node's own fallback command, else the first reachable node that has one.
async fn fallback(node: &Node, rep: &[(String, Presence, bool)], notice: Notice) -> Result<Vec<String>> {
	if !node.cfg().notify.fallback_command.trim().is_empty() {
		show(node, &node.me.clone(), NoticeBody { notice, fallback: true });
		return Ok(vec!["fallback".into()]);
	}
	for n in fallbacks(rep) {
		if n != node.me && send(node, &n, &notice, true).await {
			return Ok(vec![n]);
		}
	}
	Ok(Vec::new())
}

/// Show here, or send to `to` without custody (a late notice is noise). False when it could not be sent.
async fn send(node: &Node, to: &str, notice: &Notice, fallback: bool) -> bool {
	let body = NoticeBody {
		notice: notice.clone(),
		fallback,
	};
	if to == node.me {
		show(node, to, body);
		return true;
	}
	if !node.mesh.may_send(to, Grant::Notify) || !node.mesh.reachable(to) {
		return false;
	}
	let Ok(b) = to_cbor(&body) else { return false };
	node.mesh
		.send(Dest::Node(to.into()), kind::NOTICE, b, false)
		.await
		.is_ok()
}

/// Run this node's notify (or fallback) command for a notice from `from`, in the background.
pub(crate) fn show(node: &Node, from: &str, b: NoticeBody) {
	let cfg = node.cfg();
	if from != node.me {
		if b.fallback && !may_fallback(&cfg, from) {
			return debug!(from = %from, "refused a fallback notice: this node sends it no notices");
		}
		// A notice runs a command here: from a group only when this node routes notices to that peer too.
		if node.mesh.group_of(from).is_some() && !node.mesh.may_send(from, Grant::Notify) {
			return debug!(from = %from, "refused a notice: a group peer this node sends no notices");
		}
		let per_minute = (cfg.limits.notices_per_minute, u64::MAX);
		if !node.quotas.take(from, "notice", Duration::from_secs(60), per_minute, 0) {
			return debug!(from = %from, "dropped a notice over notices_per_minute");
		}
	}
	let cmd = if b.fallback {
		cfg.notify.fallback_command.clone()
	} else {
		cfg.notify.command.clone()
	};
	spawn_command(node, cmd, from, b.notice);
}

/// Run `cmd` for notice `n` from `from` in the background, with the notice in `SC_*` variables, in one of the
/// notify command slots.
pub(crate) fn spawn_command(node: &Node, cmd: String, from: &str, n: Notice) {
	if cmd.trim().is_empty() {
		debug!(from = %from, "a notice arrived but this node shows none");
		return;
	}
	// A late notice is noise: one that finds every command slot taken is dropped, not queued.
	let slot = node.notify_slots.clone();
	// This one and the node's own count too.
	if std::sync::Arc::strong_count(&slot) - 1 > node.cfg().limits.notify_commands.max(1) as usize {
		return debug!(from = %from, "dropped a notice: notify commands are all busy");
	}
	// Values travel only in the environment, never in the command text; NUL cannot be in either.
	let clean = |s: &str| s.replace('\0', "");
	let mut env: Vec<(String, String)> = node.desktop_now().into_iter().collect();
	env.push(("PATH".into(), node.path_env()));
	for (k, v) in [
		("SC_TOPIC", n.topic.as_str()),
		("SC_TITLE", &n.title),
		("SC_BODY", &n.body),
		("SC_URGENCY", &n.urgency),
		("SC_ICON", &n.icon),
		("SC_FROM", from),
		("SC_CWD", &n.cwd),
		("SC_ACTION", &n.action),
	] {
		env.push((k.into(), clean(v)));
	}
	env.push((
		"SC_SESSION".into(),
		n.session.map(|s| clean(&s.to_string())).unwrap_or_default(),
	));
	tokio::spawn(async move {
		run_command(cmd, env).await;
		drop(slot);
	});
}

/// Only a config peer this node would send notices to may make it run its fallback command (a push service, mail).
fn may_fallback(cfg: &sc_config::Config, from: &str) -> bool {
	cfg.peer(from).is_some_and(|p| p.send.contains(&Grant::Notify))
}

/// `sh -c CMD`; on Windows PowerShell, where `$env:SC_BODY` is a value and never code (cmd would paste
/// `%SC_BODY%` into the command line before parsing it, so a notice's text could run commands).
fn notify_shell(cmd: &str) -> std::process::Command {
	if !cfg!(windows) {
		return sc_config::os::shell(std::path::Path::new("sh"), cmd);
	}
	use base64::Engine;
	let utf16: Vec<u8> = cmd.encode_utf16().flat_map(u16::to_le_bytes).collect();
	let mut c = std::process::Command::new("powershell");
	c.args([
		"-NoProfile",
		"-NonInteractive",
		"-ExecutionPolicy",
		"Bypass",
		"-EncodedCommand",
	])
	.arg(base64::engine::general_purpose::STANDARD.encode(utf16));
	c
}

async fn run_command(cmd: String, env: Vec<(String, String)>) {
	let mut c = notify_shell(&cmd);
	sc_config::os::own_group(&mut c);
	let child = tokio::process::Command::from(c)
		.envs(env)
		.stdin(Stdio::null())
		.stdout(Stdio::null())
		.stderr(Stdio::null())
		.kill_on_drop(true)
		.spawn();
	let mut child = match child {
		Ok(c) => c,
		Err(e) => return warn!("the notify command did not start: {e}"),
	};
	match tokio::time::timeout(COMMAND_LIMIT, child.wait()).await {
		Ok(Ok(s)) if !s.success() => debug!("the notify command exited with {s}"),
		Ok(_) => {}
		Err(_) => {
			warn!(
				"the notify command ran over {} s and was killed",
				COMMAND_LIMIT.as_secs()
			);
			if let Some(pid) = child.id() {
				sc_config::os::kill_tree(pid);
			}
			let _ = child.wait().await;
		}
	}
}

fn same_addr(a: &str, b: &str) -> bool {
	match (a.parse::<IpAddr>(), b.parse::<IpAddr>()) {
		(Ok(x), Ok(y)) => x.to_canonical() == y.to_canonical(),
		_ => a == b,
	}
}

/// A person typed `age_ms` ago here, or (when `client_ip` is one of a peer's `addrs`) at that peer over ssh. An
/// address of no peer is a machine outside this mesh: no node is touched.
pub(crate) async fn touch(node: &Node, client_ip: Option<String>, age_ms: u64) {
	let ts_ms = now_ms().saturating_sub(age_ms);
	let ip = client_ip.as_deref().map(str::trim).filter(|s| !s.is_empty());
	let peer = ip.and_then(|ip| {
		node.cfg()
			.peers
			.iter()
			.find(|p| p.addrs.iter().any(|a| same_addr(a, ip)))
			.map(|p| p.name.clone())
	});
	let here = |ip: &str| ip.parse::<IpAddr>().is_ok_and(|i| i.to_canonical().is_loopback());
	if peer.is_none() && ip.is_some_and(|ip| !here(ip)) {
		return;
	}
	node.touched(peer.clone().unwrap_or_else(|| node.me.clone()), ts_ms);
	if let Some(p) = peer
		&& let Ok(b) = to_cbor(&PresenceTouch { node: p, ts_ms })
	{
		let _ = node.mesh.send(Dest::Broadcast, kind::PRESENCE_TOUCH, b, false).await;
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	fn p(idle: Option<u64>, prompt: Option<u64>, remote: bool, prio: i32) -> Presence {
		Presence {
			idle_ms: idle,
			prompt_age_ms: prompt,
			remote_viewer: remote,
			can_notify: true,
			priority: prio,
			..Default::default()
		}
	}

	#[test]
	fn freshest_wins_and_ties_go_to_viewer_priority_name() {
		let n = |name: &str, pr: Presence, on: bool| (name.to_string(), pr, on);
		let nodes = vec![
			n("a", p(Some(60_000), None, false, 0), true),
			n("b", p(None, Some(1_000), false, 0), true),
			n("c", p(Some(5_000), None, true, 0), true),
			n("d", p(Some(2_000), None, false, 5), false),
			n("e", p(Some(400_000), None, false, 9), true),
			n("f", p(Some(3_000), None, false, 0), true),
		];
		assert_eq!(ranked(&nodes, 300_000), ["c", "b", "f", "a"]);
		let mut quiet = p(Some(1), None, false, 0);
		quiet.can_notify = false;
		assert!(ranked(&[n("x", quiet, true)], 300_000).is_empty());
	}

	#[test]
	fn a_person_is_at_one_node_or_nowhere_known() {
		let n = |name: &str, pr: Presence| (name.to_string(), pr, true);
		let at = |a: Presence, b: Presence| person_at(&[n("desktop", a), n("laptop", b)], 300_000);
		let here = || p(Some(0), None, false, 5);
		let measured = Presence {
			real_input: true,
			..p(Some(5_425_000), Some(3_000), false, 10)
		};
		assert_eq!(
			at(measured.clone(), here()).as_deref(),
			Some("laptop"),
			"an automatic prompt"
		);
		assert_eq!(at(measured, p(Some(400_000), None, false, 5)), None, "both old");
		let fresh = || p(Some(2_000), None, false, 10);
		assert_eq!(at(fresh(), here()), None, "both in use: priority is no proof");
		let viewer = p(Some(4_000), None, true, 0);
		assert_eq!(at(fresh(), viewer).as_deref(), Some("laptop"), "it shows the other one");
		assert_eq!(at(p(Some(20_000), None, false, 10), here()).as_deref(), Some("laptop"));
	}

	#[test]
	fn fallbacks_by_priority_then_name() {
		let f = |prio: i32| Presence {
			can_fallback: true,
			priority: prio,
			..Default::default()
		};
		let nodes = vec![
			("b".to_string(), f(0), true),
			("a".to_string(), f(0), true),
			("c".to_string(), f(1), true),
			("d".to_string(), f(9), false),
		];
		assert_eq!(fallbacks(&nodes), ["c", "a", "b"]);
		assert!(same_addr("::ffff:10.0.0.2", "10.0.0.2") && !same_addr("10.0.0.2", "10.0.0.3"));
	}

	#[test]
	fn ungranted_nodes_never_win_a_route() {
		let loud = Presence {
			idle_ms: Some(0),
			can_fallback: true,
			priority: i32::MAX,
			remote_viewer: true,
			..p(Some(0), Some(0), true, i32::MAX)
		};
		let mut quiet = p(Some(5_000), None, false, 0);
		quiet.can_fallback = true;
		let rep = vec![("x".to_string(), loud, true), ("y".to_string(), quiet, true)];
		assert_eq!(ranked(&rep, 300_000), ["x", "y"], "x would win on its claims");
		let rep = granted_only(rep, |n| n == "y");
		assert_eq!(ranked(&rep, 300_000), ["y"]);
		assert_eq!(fallbacks(&rep), ["y"]);
	}

	#[test]
	fn fallbacks_only_for_config_peers_granted_notices() {
		let key = sc_proto::Identity::generate("x").public();
		let mut cfg = sc_config::Config::default();
		cfg.peers.push(sc_config::PeerConfig::new("trusted", key.clone()));
		cfg.peers.push(sc_config::PeerConfig {
			send: vec![Grant::Jobs],
			..sc_config::PeerConfig::new("quiet", key)
		});
		assert!(may_fallback(&cfg, "trusted"));
		assert!(!may_fallback(&cfg, "quiet") && !may_fallback(&cfg, "introduced"));
	}

	#[test]
	fn notice_body_reads_as_a_plain_notice() {
		let b = NoticeBody {
			notice: Notice {
				title: "t".into(),
				ts_ms: 7,
				..Default::default()
			},
			fallback: true,
		};
		let bytes = to_cbor(&b).unwrap();
		let plain: Notice = sc_proto::codec::from_cbor(&bytes).unwrap();
		assert_eq!((plain.title.as_str(), plain.ts_ms), ("t", 7));
		let back: NoticeBody = sc_proto::codec::from_cbor(&bytes).unwrap();
		assert!(back.fallback);
		let old: NoticeBody = sc_proto::codec::from_cbor(&to_cbor(&plain).unwrap()).unwrap();
		assert!(!old.fallback);
	}

	#[tokio::test]
	async fn a_notices_text_never_runs_as_code() {
		let d = tempfile::tempdir().unwrap();
		let (out, marker) = (d.path().join("out.txt"), d.path().join("pwned"));
		let (body, cmds) = if cfg!(windows) {
			(
				format!("x & type nul > \"{}\" & rem", marker.display()),
				// cmd's way first: PowerShell leaves `%SC_BODY%` as text.
				vec![
					format!("echo %SC_BODY% > \"{}\"", out.display()),
					format!(
						"Set-Content -NoNewline -LiteralPath '{}' -Value $env:SC_BODY",
						out.display()
					),
				],
			)
		} else {
			(
				format!("$(touch '{}')", marker.display()),
				vec![format!("printf %s \"$SC_BODY\" > '{}'", out.display())],
			)
		};
		for cmd in cmds {
			run_command(cmd, vec![("SC_BODY".into(), body.clone())]).await;
		}
		assert!(!marker.exists(), "the notice's text ran");
		assert_eq!(std::fs::read_to_string(&out).unwrap(), body);
	}
}
