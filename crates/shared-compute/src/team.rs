//! Team commands: invite, and group ls, show, create, set, kick, leave.

use crate::out::{self, row};
use crate::{GroupCmd, expect_ok, parse_grants, parse_permission, reload, unexpected};
use anyhow::{Context, Result, bail};
use clap::Args;
use clap::builder::BoolishValueParser;
use sc_config::{Config, GroupConfig, GroupEdit, Paths, Permission, is_name};
use sc_mcp::connect;
use sc_proto::api::{ApiRequest, ApiResponse, GroupMember, GroupStatus};

/// The keys `group create` and `group set` take; `group set` changes only those given.
#[derive(Debug, Default, Args)]
pub struct GroupOpts {
	/// What its peers may do here: message, jobs, introduce, store, tunnel (comma-separated; `none` for nothing).
	#[arg(long, value_name = "LIST")]
	allow: Option<String>,
	/// What this node may send to its peers: jobs, store, notify (comma-separated; `none` for nothing).
	#[arg(long, value_name = "LIST")]
	send: Option<String>,
	/// Whether jobs from its members run sandboxed (true or false).
	#[arg(long, value_name = "BOOL", value_parser = BoolishValueParser::new())]
	sandbox: Option<bool>,
	/// Whether its members see this node's agent sessions (true or false).
	#[arg(long, value_name = "BOOL", value_parser = BoolishValueParser::new())]
	share_sessions: Option<bool>,
	/// What the nodes its peers introduce may do here, narrowed to --allow (`default`: `[policy] introduced_allow`).
	#[arg(long, value_name = "LIST|default")]
	introduced_allow: Option<String>,
	/// What this node may send to the nodes its peers introduce, narrowed to --send (`default`: `[policy]`'s).
	#[arg(long, value_name = "LIST|default")]
	introduced_send: Option<String>,
	/// Jobs of its members at once here (0: only `[jobs] max_jobs`).
	#[arg(long, value_name = "N")]
	max_jobs: Option<u32>,
	/// CPUs for each of their jobs (0: `[jobs] cpus_per_job`; only ever lowers it).
	#[arg(long, value_name = "N")]
	cpus_per_job: Option<u32>,
	/// GPUs all their jobs may hold at once here (0: no limit but the GPUs here).
	#[arg(long, value_name = "N")]
	max_gpus: Option<u32>,
	/// Seconds each of their jobs may run (0: `[jobs] max_runtime_s`; only ever lowers it).
	#[arg(long, value_name = "SECS")]
	max_runtime: Option<u64>,
	/// Megabytes per file drop from them (0: `[files] max_mb`; only ever lowers it).
	#[arg(long, value_name = "N")]
	files_max_mb: Option<u64>,
	/// Gigabytes its members may stash here together (0: only `[stash] max_gb`).
	#[arg(long, value_name = "N")]
	stash_max_gb: Option<u64>,
	/// Megabytes of drops its members may keep here together (0: `[limits] files_mb_per_node`; only ever lowers it).
	#[arg(long, value_name = "N")]
	files_total_mb: Option<u64>,
}

/// A comma-separated list, `none` for an empty one.
fn items(s: &str) -> Result<Vec<String>> {
	let s = s.trim();
	if s.is_empty() {
		bail!("an empty list: write `none` for nothing");
	}
	if s == "none" {
		return Ok(Vec::new());
	}
	let mut v: Vec<String> = Vec::new();
	for x in s.split(',').map(str::trim) {
		if !v.iter().any(|y| y == x) {
			v.push(x.to_string());
		}
	}
	Ok(v)
}

fn permissions(s: &str) -> Result<Vec<Permission>> {
	let v: Vec<Permission> = items(s)?.iter().map(|p| parse_permission(p)).collect::<Result<_>>()?;
	if let Some(p) = sc_config::OWN_ONLY.iter().find(|p| v.contains(p)) {
		bail!("`{p}` is only for own peers outside groups: a group and the nodes its members introduce never get it")
	}
	Ok(v)
}

fn grants(s: &str) -> Result<Vec<sc_config::Grant>> {
	let v = items(s)?;
	if v.is_empty() { Ok(Vec::new()) } else { parse_grants(&v) }
}

impl GroupOpts {
	/// The edit these options make.
	fn edit(&self) -> Result<GroupEdit> {
		let or_default = |s: &str| s.trim() == "default";
		Ok(GroupEdit {
			allow: self.allow.as_deref().map(permissions).transpose()?,
			send: self.send.as_deref().map(grants).transpose()?,
			sandbox: self.sandbox,
			share_sessions: self.share_sessions,
			introduced_allow: match self.introduced_allow.as_deref() {
				None => None,
				Some(s) if or_default(s) => Some(None),
				Some(s) => Some(Some(permissions(s)?)),
			},
			introduced_send: match self.introduced_send.as_deref() {
				None => None,
				Some(s) if or_default(s) => Some(None),
				Some(s) => Some(Some(grants(s)?)),
			},
			max_jobs: self.max_jobs,
			cpus_per_job: self.cpus_per_job,
			max_gpus: self.max_gpus,
			max_runtime_s: self.max_runtime,
			files_max_mb: self.files_max_mb,
			stash_max_gb: self.stash_max_gb,
			files_total_mb: self.files_total_mb,
		})
	}
}

fn list<T: ToString>(v: &[T]) -> String {
	if v.is_empty() {
		"nothing".into()
	} else {
		v.iter().map(ToString::to_string).collect::<Vec<_>>().join(",")
	}
}

/// What `jobs`, `store` and `tunnel` let a member do here.
fn power(p: Permission) -> Option<&'static str> {
	match p {
		Permission::Jobs => Some("run jobs"),
		Permission::Store => Some("stash files"),
		Permission::Tunnel => Some("reach services through tunnels"),
		_ => None,
	}
}

/// One plain line on what members of a group can do here now that they could not with `before`, if anything.
fn widened(before: &GroupConfig, after: &GroupConfig, policy: &sc_config::PolicyConfig) -> Option<String> {
	let added = |old: &[Permission], new: &[Permission]| -> Vec<&'static str> {
		new.iter()
			.filter(|p| !old.contains(p))
			.filter_map(|p| power(*p))
			.collect()
	};
	let mut parts = Vec::new();
	let peers = added(&before.allow, &after.allow);
	if !peers.is_empty() {
		parts.push(format!("its peers can now {} here", peers.join(" and ")));
	}
	let introduced = added(&before.introduced_rights(policy).0, &after.introduced_rights(policy).0);
	if !introduced.is_empty() {
		parts.push(format!(
			"the nodes they introduce can now {} here",
			introduced.join(" and ")
		));
	}
	if before.sandbox && !after.sandbox {
		let some_jobs = after.allow.contains(&Permission::Jobs);
		parts.push(format!(
			"jobs from its members {} without a sandbox, with this user's access to the machine",
			if some_jobs {
				"now run"
			} else {
				"would run (once it has `jobs`)"
			}
		));
	}
	if !before.share_sessions && after.share_sessions {
		parts.push("its members now see this node's agent sessions".into());
	}
	(!parts.is_empty()).then(|| format!("group {}: {}", after.name, parts.join("; ")))
}

/// What a group gives its peers, in one line.
fn rights(g: &GroupConfig) -> String {
	format!(
		"its peers may {} here, this node sends them {}{}",
		list(&g.allow),
		list(&g.send),
		if g.sandbox {
			"; their jobs run sandboxed"
		} else {
			"; their jobs run without a sandbox"
		}
	)
}

/// The limits a group sets, `-` for none.
fn limits(g: &GroupStatus) -> String {
	let set: Vec<String> = [
		("max_jobs", u64::from(g.max_jobs)),
		("cpus_per_job", u64::from(g.cpus_per_job)),
		("max_gpus", u64::from(g.max_gpus)),
		("max_runtime_s", g.max_runtime_s),
		("files_max_mb", g.files_max_mb),
		("stash_max_gb", g.stash_max_gb),
	]
	.iter()
	.filter(|(_, n)| *n > 0)
	.map(|(k, n)| format!("{k}={n}"))
	.collect();
	if set.is_empty() { "-".into() } else { set.join(",") }
}

fn widened_settings(allow: &[String], send: &[String], sandbox: bool, share_sessions: bool) -> Vec<String> {
	let added: Vec<&str> = allow
		.iter()
		.map(String::as_str)
		.filter(|p| !matches!(*p, "message" | "introduce"))
		.collect();
	let mut fields = Vec::new();
	if !added.is_empty() {
		fields.push(format!("allow={}", added.join(",")));
	}
	if !send.is_empty() {
		fields.push(format!("send={}", send.join(",")));
	}
	if !sandbox {
		fields.push("sandbox=false".into());
	}
	if share_sessions {
		fields.push("share_sessions=true".into());
	}
	fields
}

pub(crate) fn widened_config(g: &GroupConfig) -> Vec<String> {
	let allow: Vec<String> = g.allow.iter().map(ToString::to_string).collect();
	let send: Vec<String> = g.send.iter().map(ToString::to_string).collect();
	widened_settings(&allow, &send, g.sandbox, g.share_sessions)
}

fn widened_status(g: &GroupStatus) -> Vec<String> {
	widened_settings(&g.allow, &g.send, g.sandbox, g.share_sessions)
}

/// A group as the config alone has it: its config peers as members, nothing known about links or jobs.
fn from_config(cfg: &Config, g: &GroupConfig) -> GroupStatus {
	let strings = |v: &[_]| -> Vec<String> { v.iter().map(|x: &Permission| x.to_string()).collect() };
	let (ia, is) = g.introduced_rights(&cfg.policy);
	GroupStatus {
		name: g.name.clone(),
		allow: strings(&g.allow),
		send: g.send.iter().map(ToString::to_string).collect(),
		sandbox: g.sandbox,
		share_sessions: g.share_sessions,
		introduced_allow: strings(&ia),
		introduced_send: is.iter().map(ToString::to_string).collect(),
		max_jobs: g.max_jobs,
		cpus_per_job: g.cpus_per_job,
		max_gpus: g.max_gpus,
		max_runtime_s: g.max_runtime_s,
		files_max_mb: g.files_max_mb,
		stash_max_gb: g.stash_max_gb,
		running_jobs: 0,
		members: cfg
			.peers
			.iter()
			.filter(|p| p.group.as_ref() == Some(&g.name))
			.map(|p| GroupMember {
				name: p.name.clone(),
				introduced_by: None,
				online: false,
				linked: false,
				hops: None,
				allow: strings(&p.allow),
				send: p.send.iter().map(ToString::to_string).collect(),
			})
			.collect(),
	}
}

/// Every group, from the running daemon (members with their state), else from the config alone (with a note).
/// Never starts the daemon: `group ls` and `group show` only read.
async fn groups(paths: &Paths) -> Result<Vec<GroupStatus>> {
	if let Ok(mut c) = connect(paths, false).await {
		return match c.request(&ApiRequest::Groups).await? {
			ApiResponse::Groups { groups } => Ok(groups),
			other => Err(unexpected(other)),
		};
	}
	let cfg = Config::load(paths).context("no config: run `shared-compute init` first")?;
	eprintln!("the daemon is not running: members from the config only, without introduced nodes or state");
	Ok(cfg.groups.iter().map(|g| from_config(&cfg, g)).collect())
}

fn dash(v: &[String]) -> String {
	if v.is_empty() { "-".into() } else { v.join(",") }
}

fn show(g: &GroupStatus) {
	let introduced = g.members.iter().filter(|m| m.introduced_by.is_some()).count();
	let wider = widened_status(g);
	out::table(&[
		row(["group", &g.name]),
		row(["allow", &dash(&g.allow)]),
		row(["send", &dash(&g.send)]),
		row([
			"sandbox",
			if g.sandbox {
				"yes: jobs from members run sandboxed"
			} else {
				"no: jobs from members run with this user's access"
			},
		]),
		row([
			"sessions",
			if g.share_sessions {
				"shared with members"
			} else {
				"hidden from members"
			},
		]),
		row(["introduced allow", &dash(&g.introduced_allow)]),
		row(["introduced send", &dash(&g.introduced_send)]),
		row(["wider than defaults", &dash(&wider)]),
		row(["limits", &limits(g)]),
		row([
			"jobs",
			&format!("{} of the group's here (what max_jobs counts)", g.running_jobs),
		]),
		row([
			"members",
			&format!(
				"{} ({} peers, {introduced} introduced)",
				g.members.len(),
				g.members.len() - introduced
			),
		]),
	]);
	if g.members.is_empty() {
		return;
	}
	println!();
	let mut rows = vec![row([
		"MEMBER",
		"INTRODUCED BY",
		"STATE",
		"LINKED",
		"HOPS",
		"ALLOW",
		"SEND",
	])];
	for m in &g.members {
		rows.push(vec![
			m.name.clone(),
			m.introduced_by.clone().unwrap_or_else(|| "-".into()),
			if m.online { "online" } else { "offline" }.into(),
			if m.linked { "yes" } else { "-" }.into(),
			m.hops.map_or_else(|| "-".into(), |h| h.to_string()),
			dash(&m.allow),
			dash(&m.send),
		]);
	}
	out::table(&rows);
}

pub async fn group(paths: &Paths, cmd: GroupCmd, json: bool) -> Result<i32> {
	match cmd {
		GroupCmd::Ls => {
			let all = groups(paths).await?;
			if json {
				out::json(&all)?;
				return Ok(0);
			}
			let mut rows = vec![row([
				"GROUP", "ALLOW", "SEND", "SANDBOX", "SESSIONS", "MEMBERS", "JOBS", "LIMITS", "PEERS",
			])];
			for g in &all {
				let peers: Vec<String> = g
					.members
					.iter()
					.filter(|m| m.introduced_by.is_none())
					.map(|m| m.name.clone())
					.collect();
				rows.push(vec![
					g.name.clone(),
					dash(&g.allow),
					dash(&g.send),
					g.sandbox.to_string(),
					if g.share_sessions { "shared" } else { "hidden" }.into(),
					g.members.len().to_string(),
					g.running_jobs.to_string(),
					limits(g),
					dash(&peers),
				]);
			}
			out::table(&rows);
		}
		GroupCmd::Show { name } => {
			let all = groups(paths).await?;
			let Some(g) = all.iter().find(|g| g.name == name) else {
				bail!("no group {name}: `shared-compute group ls` lists them");
			};
			if json {
				out::json(g)?;
			} else {
				show(g);
			}
		}
		GroupCmd::Create { name, opts } => {
			let cfg = Config::load(paths).context("no config: run `shared-compute init` first")?;
			let base = GroupConfig {
				name: name.clone(),
				..Default::default()
			};
			let g = opts.edit()?.apply(&base);
			Config::create_group(paths, &g)?;
			eprintln!("group {name} created: {}", rights(&g));
			if let Some(line) = widened(&base, &g, &cfg.policy) {
				eprintln!("{line}");
			}
			eprintln!("`shared-compute invite --group {name}` lets machines join it");
			reload(paths).await;
		}
		GroupCmd::Set { name, opts } => {
			let edit = opts.edit()?;
			if edit.is_empty() {
				bail!("nothing to change: give at least one option (`shared-compute group set --help` lists them)");
			}
			let (before, after) = Config::set_group(paths, &name, &edit)?;
			let cfg = Config::load(paths).context("the config no longer parses after the edit")?;
			eprintln!("group {name} changed: {}", rights(&after));
			if let Some(line) = widened(&before, &after, &cfg.policy) {
				eprintln!("{line}");
			}
			for p in cfg.peers.iter().filter(|p| p.group.as_ref() == Some(&name)) {
				let (allow, send) = (p.allow != after.allow, p.send != after.send);
				if allow || send {
					let mut what = Vec::new();
					if allow {
						what.push(format!(
							"may {} here (the group: {})",
							list(&p.allow),
							list(&after.allow)
						));
					}
					if send {
						what.push(format!("gets {} (the group: {})", list(&p.send), list(&after.send)));
					}
					eprintln!(
						"peer {} keeps narrower rights: it {}; its [[peer]] entry lists its own, delete those lines to \
						 give it the group's",
						p.name,
						what.join(" and ")
					);
				}
			}
			reload(paths).await;
		}
		GroupCmd::Kick { name, peer } => {
			Config::kick(paths, &name, &peer)?;
			eprintln!(
				"{peer} removed from group {name}: its key is gone from this node, and so are the nodes it introduced; \
				 its key is in the group's `deny`, so no member brings it back and no invite lets it in (remove it \
				 there to allow it again)"
			);
			reload(paths).await;
			after_kick(paths, &name, &peer).await;
		}
		GroupCmd::Leave { name } => {
			let Some(gone) = Config::remove_group(paths, &name)? else {
				bail!("no group {name}");
			};
			eprintln!(
				"group {name} removed{}",
				if gone.is_empty() {
					String::new()
				} else {
					format!(" with its peers {}", gone.join(", "))
				}
			);
			reload(paths).await;
		}
	}
	Ok(0)
}

/// After a kick: whether the running daemon still knows the peer (another member introduces it) or an invite is
/// open that it could use again.
async fn after_kick(paths: &Paths, group: &str, peer: &str) {
	let Ok(mut c) = connect(paths, false).await else {
		return;
	};
	if let Ok(ApiResponse::Groups { groups }) = c.request(&ApiRequest::Groups).await
		&& let Some(m) = groups
			.iter()
			.filter(|g| g.name == group)
			.flat_map(|g| &g.members)
			.find(|m| m.name == peer)
	{
		eprintln!(
			"the daemon still lists {peer} through an introduction by {}: it goes once the daemon reloads",
			m.introduced_by.as_deref().unwrap_or("another member"),
		);
	}
	if let Ok(ApiResponse::Status(s)) = c.request(&ApiRequest::Status).await
		&& s.links.iter().any(|l| l.peer == peer)
	{
		eprintln!("its link is closing");
	}
}

/// Listen for `invite --listen [ADDR]`: on ADDR, or without it on port 7810 of this machine's private addresses,
/// whatever network it is on ([`sc_daemon::PRIVATE_LISTEN`]). Says what opened, and returns it.
async fn listen(paths: &Paths, addr: &str) -> Result<Vec<String>> {
	let addr = if addr.is_empty() {
		sc_daemon::PRIVATE_LISTEN
	} else {
		addr
	};
	let bound = || async {
		match connect(paths, true).await?.request(&ApiRequest::Status).await? {
			ApiResponse::Status(s) => Ok::<_, anyhow::Error>(s.listen),
			other => Err(unexpected(other)),
		}
	};
	let before = bound().await?;
	let request = ApiRequest::Listen { addr: addr.into() };
	expect_ok(connect(paths, true).await?.request(&request).await?)?;
	let now = bound().await?;
	let new: Vec<String> = now.iter().filter(|a| !before.contains(a)).cloned().collect();
	if new.is_empty() {
		eprintln!("this node listens on {} already", now.join(", "));
	} else {
		eprintln!(
			"opened a TCP listener on {} for links and joins, kept in `[listen] tcp` in {}",
			new.join(", "),
			paths.config_file().display()
		);
	}
	Ok(new)
}

/// `invite --hub`: wait at the hub `at` from now on, and say so.
async fn choose_hub(paths: &Paths, at: &str) -> Result<()> {
	let request = ApiRequest::Hub { at: at.into() };
	expect_ok(connect(paths, true).await?.request(&request).await?)?;
	eprintln!(
		"this node waits at the hub {} from now on, for links and later invites; to leave it, remove `[hub]` from {} \
		 and run `shared-compute daemon --reload`",
		sc_transport::hub::address(at)?,
		paths.config_file().display()
	);
	Ok(())
}

/// `hub`: be a meeting point for nodes on different networks, until the process ends (DESIGN.md, Hub).
pub async fn hub(listen: Vec<std::net::SocketAddr>, allow: &[String], mbit: u32) -> Result<i32> {
	let allow: Vec<[u8; 32]> = (allow.iter())
		.map(|a| sc_transport::hub::parse_id(a.rsplit('/').next().unwrap_or(a)))
		.collect::<Result<_>>()?;
	let mut listeners = Vec::new();
	for a in listen {
		let l = tokio::net::TcpListener::bind(a)
			.await
			.with_context(|| format!("listening on {a}"))?;
		eprintln!("hub: listening on {}", l.local_addr()?);
		listeners.push(l);
	}
	eprintln!(
		"hub: {}; all together get {mbit} Mbit/s. A machine uses it with `shared-compute invite --hub HOST`, HOST \
		 being this machine's address or name on the internet. Ctrl-C ends it.",
		if allow.is_empty() {
			"anyone may meet here (`--allow ID` lets only some nodes wait)".to_string()
		} else {
			format!("only {} nodes may wait here", allow.len())
		}
	);
	sc_transport::hub::serve(listeners, allow, mbit).await;
	Ok(0)
}

/// `invite`: the code alone on stdout, then the join lines and each joiner on stderr. Exit 0 when a machine joined.
pub async fn invite(
	paths: &Paths,
	group: String,
	ttl_s: u64,
	uses: u32,
	(listen_at, hub_at): (Option<String>, Option<String>),
	no_mdns: bool,
) -> Result<i32> {
	if !is_name(&group) {
		bail!("group name {group:?} must be lowercase kebab-case");
	}
	let opened = match &listen_at {
		Some(addr) => listen(paths, addr).await?,
		None => Vec::new(),
	};
	if let Some(at) = &hub_at {
		choose_hub(paths, at).await?;
	}
	let mut c = connect(paths, true).await?;
	c.start(&ApiRequest::Invite {
		group: group.clone(),
		ttl_s,
		uses,
		no_mdns,
	})
	.await?;
	match c.next().await? {
		Some(ApiResponse::Invited {
			code,
			listen,
			hub_error,
		}) => {
			println!("{code}");
			if let Some(e) = hub_error {
				eprintln!("shared-compute: {e}: this code works on the local network only");
			}
			let anywhere = code.contains('@');
			let machines = if uses == 1 {
				"one machine".to_string()
			} else {
				format!("up to {uses} machines")
			};
			let mdns = !no_mdns && sc_config::Config::load(paths).is_ok_and(|c| c.discovery.invite_mdns);
			let mut lines = Vec::new();
			if anywhere {
				lines.push(format!("  shared-compute join {code}   (from any network)"));
			} else if mdns {
				lines.push(format!(
					"  shared-compute join {code}   (finds this node on the local network)"
				));
			}
			lines.extend(listen.iter().map(|a| format!("  shared-compute join {code} --at {a}")));
			if listen.is_empty() && !anywhere {
				lines.push(format!(
					"  shared-compute join {code} --at HOST:PORT   (HOST: an address of this machine the joiner can \
					 reach; PORT: see `shared-compute status`)"
				));
			}
			eprintln!(
				"invite into group {group} for {machines}, open {}; on each machine joining, run one of:\n{}\nwaiting \
				 (Ctrl-C closes the invite)...",
				out::age(ttl_s.saturating_mul(1000)),
				lines.join("\n")
			);
		}
		Some(ApiResponse::Error { message }) => bail!(message),
		Some(other) => return Err(unexpected(other)),
		None => bail!("the daemon closed the connection"),
	}
	let (mut left, mut joined) = (uses, 0u32);
	loop {
		match c.next().await? {
			Some(ApiResponse::Joined { name, left: now }) => {
				joined += 1;
				if now < left {
					eprintln!("{name} joined group {group} ({now} of {uses} uses left)");
				} else {
					eprintln!("{name} joined again: it was a peer in group {group} already, so no use was taken");
				}
				left = now;
				if left == 0 && uses > 1 {
					eprintln!("all {uses} uses taken: the invite is closed");
				}
			}
			Some(ApiResponse::Error { message }) => eprintln!("shared-compute: {message}"),
			Some(other) => return Err(unexpected(other)),
			None => break,
		}
	}
	if !opened.is_empty() {
		eprintln!(
			"the listener on {} stays open for links and later invites{}; to close it, remove it from `[listen] tcp` \
			 in {} and run `shared-compute daemon --reload`",
			opened.join(", "),
			if listen_at.is_some_and(|a| a.is_empty()) {
				", on every network this machine joins (`invite --listen ADDR` names one address)"
			} else {
				""
			},
			paths.config_file().display()
		);
	}
	Ok(if joined > 0 { 0 } else { 1 })
}

#[cfg(test)]
mod tests {
	use super::*;
	use clap::Parser;

	#[derive(Parser)]
	struct T {
		#[command(flatten)]
		o: GroupOpts,
	}

	fn edit(args: &[&str]) -> Result<GroupEdit> {
		let mut v = vec!["t"];
		v.extend(args);
		T::try_parse_from(v)?.o.edit()
	}

	#[test]
	fn group_options_change_only_what_they_name() {
		use Permission::{Introduce, Jobs, Message};
		assert!(edit(&[]).is_ok_and(|e| e.is_empty()));
		let e = edit(&[
			"--allow",
			"message,jobs,jobs",
			"--send",
			"none",
			"--sandbox",
			"false",
			"--introduced-allow",
			"default",
			"--introduced-send",
			"jobs",
			"--max-jobs",
			"2",
			"--max-runtime",
			"600",
		])
		.unwrap_or_default();
		assert_eq!(e.allow, Some(vec![Message, Jobs]));
		assert_eq!(e.send, Some(vec![]));
		assert_eq!((e.sandbox, e.share_sessions), (Some(false), None));
		assert_eq!(e.introduced_allow, Some(None));
		assert_eq!(e.introduced_send, Some(Some(vec![sc_config::Grant::Jobs])));
		assert_eq!(
			(e.max_jobs, e.max_runtime_s, e.cpus_per_job),
			(Some(2), Some(600), None)
		);
		assert_eq!(edit(&["--allow", "none"]).unwrap_or_default().allow, Some(vec![]));
		assert_eq!(
			edit(&["--introduced-allow", "introduce"])
				.unwrap_or_default()
				.introduced_allow,
			Some(Some(vec![Introduce]))
		);
		for bad in [
			&["--allow", ""][..],
			&["--allow", "root"],
			&["--send", "jobs,none"],
			&["--sandbox", "maybe"],
			&["--max-jobs", "-1"],
		] {
			assert!(edit(bad).is_err(), "{bad:?}");
		}
	}

	#[test]
	fn a_group_never_gets_notes() {
		for bad in [
			&["--allow", "message,notes"][..],
			&["--introduced-allow", "notes"],
			&["--allow", "workspace"],
			&["--introduced-allow", "message,workspace"],
		] {
			let e = edit(bad).map(|_| ()).unwrap_err().to_string();
			assert!(e.contains("only for own peers outside groups"), "{bad:?}: {e}");
		}
	}

	#[test]
	fn widening_says_what_members_can_now_do() {
		use Permission::{Introduce, Jobs, Message, Store};
		let policy = sc_config::PolicyConfig::default();
		let before = GroupConfig {
			name: "hack".into(),
			..Default::default()
		};
		assert_eq!(widened(&before, &before, &policy), None);
		let narrower = GroupConfig {
			allow: vec![Message],
			..before.clone()
		};
		assert_eq!(widened(&before, &narrower, &policy), None, "narrowing is no news");
		let jobs = GroupConfig {
			allow: vec![Message, Introduce, Jobs, Store],
			..before.clone()
		};
		let line = widened(&before, &jobs, &policy).unwrap_or_default();
		assert!(
			line.starts_with("group hack: its peers can now run jobs and stash files here"),
			"{line}"
		);
		assert!(!line.contains('\n'));
		let unboxed = GroupConfig {
			sandbox: false,
			..before.clone()
		};
		let line = widened(&before, &unboxed, &policy).unwrap_or_default();
		assert!(
			line.contains("would run (once it has `jobs`) without a sandbox"),
			"{line}"
		);
		let line = widened(
			&jobs,
			&GroupConfig {
				sandbox: false,
				..jobs.clone()
			},
			&policy,
		)
		.unwrap_or_default();
		assert!(line.contains("now run without a sandbox"), "{line}");
		let intro = GroupConfig {
			introduced_allow: Some(vec![Message, Jobs]),
			..jobs.clone()
		};
		let line = widened(&jobs, &intro, &policy).unwrap_or_default();
		assert_eq!(line, "group hack: the nodes they introduce can now run jobs here");
	}
}
