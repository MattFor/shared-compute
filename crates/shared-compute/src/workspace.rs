//! `workspace`: how this project's folder differs on other own machines, and passes that bring them in step
//! (DESIGN.md, Workspaces). Only a person runs these: no hook and no MCP tool sends a pass.

use crate::out;
use anyhow::Result;
use clap::Subcommand;
use sc_config::Paths;
use sc_mcp::{connect, unexpected};
use sc_proto::WsReport;
use sc_proto::api::{ApiRequest, ApiResponse};

#[derive(Debug, Subcommand)]
pub enum WorkspaceCmd {
	/// How this folder's project differs on NODE, or on every own machine that shares workspaces with this one.
	Status {
		/// Only this node.
		node: Option<String>,
	},
	/// Bring this folder's project in step with NODE once: changes both ways, both versions kept on a conflict.
	Sync {
		/// The other node.
		node: String,
		/// Only say what the pass would do.
		#[arg(long)]
		dry_run: bool,
	},
	/// Conflict copies in this folder's project, from a status with each online node.
	Conflicts,
	/// Keep this folder's project in step with NODE while both are online: a pass now, at link-up and every
	/// [workspace] interval_s. Run it again to change the mirror.
	Mirror {
		/// The other node.
		node: String,
		/// NODE's folder follows this one exactly; its own changes go to its bin.
		#[arg(long)]
		one_way: bool,
		/// NODE's folder as ~/path, when it is not the same path as here.
		#[arg(long, value_name = "PATH")]
		at: Option<String>,
	},
	/// Stop mirroring this folder's project with NODE (no file changes).
	Unmirror {
		/// The other node.
		node: String,
	},
	/// This node's mirrors and their last passes.
	Ls,
}

fn cwd() -> Result<String> {
	Ok(std::env::current_dir()?.display().to_string())
}

pub async fn workspace(paths: &Paths, cmd: WorkspaceCmd, json: bool) -> Result<i32> {
	let mut c = connect(paths, true).await?;
	let cwd = cwd()?;
	let (req, conflicts) = match cmd {
		WorkspaceCmd::Status { node } => (ApiRequest::WorkspaceStatus { cwd, node }, false),
		WorkspaceCmd::Sync { node, dry_run } => (ApiRequest::WorkspaceSync { cwd, node, dry_run }, false),
		WorkspaceCmd::Conflicts => (ApiRequest::WorkspaceStatus { cwd, node: None }, true),
		WorkspaceCmd::Mirror { node, one_way, at } => (ApiRequest::WorkspaceMirror { cwd, node, one_way, at }, false),
		WorkspaceCmd::Unmirror { node } => {
			match c
				.request(&ApiRequest::WorkspaceUnmirror {
					cwd,
					node: node.clone(),
				})
				.await?
			{
				ApiResponse::Ok => eprintln!("no longer mirrored with {node}; no file changed"),
				other => return Err(unexpected(other)),
			}
			return Ok(0);
		}
		WorkspaceCmd::Ls => return ls(paths, &mut c, json).await,
	};
	let reports = match c.request(&req).await? {
		ApiResponse::Workspace { reports } => reports,
		other => return Err(unexpected(other)),
	};
	if conflicts {
		let mut copies: Vec<&String> = reports.iter().flat_map(|r| &r.copies).collect();
		copies.sort();
		copies.dedup();
		if json {
			out::json(&copies)?;
		} else if copies.is_empty() {
			eprintln!("no conflict copies");
		} else {
			copies.iter().for_each(|c| println!("{c}"));
		}
		return Ok(0);
	}
	if json {
		out::json(&reports)?;
	} else if reports.is_empty() {
		eprintln!(
			"no online node shares workspaces with this one: on each, run shared-compute peer allow OTHER +workspace"
		);
	}
	for r in &reports {
		if !json {
			print(r);
		}
	}
	Ok(i32::from(
		reports.iter().any(|r| r.error.is_some() || !r.failed.is_empty()),
	))
}

async fn ls(paths: &Paths, c: &mut sc_client::Client, json: bool) -> Result<i32> {
	let mirrors = match c.request(&ApiRequest::Mirrors).await? {
		ApiResponse::Mirrors { mirrors } => mirrors,
		other => return Err(unexpected(other)),
	};
	if json {
		out::json(&mirrors)?;
		return Ok(0);
	}
	let folders = sc_config::Config::load(paths)
		.map(|c| c.workspace.folders)
		.unwrap_or_default();
	if folders.is_empty() {
		eprintln!("shared folders: none (shared-compute config set workspace.folders '[\"~/projects\"]')");
	} else {
		eprintln!("shared folders: {}", folders.join(", "));
	}
	if mirrors.is_empty() {
		eprintln!("no mirrors (workspace mirror NODE, in a project folder)");
	}
	for m in &mirrors {
		let way = if m.one_way { "one way to" } else { "with" };
		let when = if m.last_ms == 0 {
			"no pass yet".to_string()
		} else {
			format!("{} ago", out::age(sc_proto::now_ms().saturating_sub(m.last_ms)))
		};
		println!("{} {way} {} at {}: {} ({when})", m.root, m.node, m.far, m.last);
	}
	Ok(0)
}

fn print(r: &WsReport) {
	let n = &r.node;
	if let Some(e) = &r.error {
		println!("{n}: {e}");
		return;
	}
	let heads = match (&r.here_head, &r.far_head) {
		(Some(h), Some(f)) if h != f => format!(" (here at commit {}, {n} at {})", short(h), short(f)),
		_ => String::new(),
	};
	let verb = if r.done { "done" } else { "to do" };
	if !r.differs() && r.failed.is_empty() {
		println!("{n}: in step at {}{heads}", r.far);
	} else {
		println!("{n} ({}): {verb}{heads}", r.far);
	}
	let lists: [(&str, &Vec<String>); 5] = [
		("from {n}", &r.pull),
		("to {n}", &r.push),
		("removed here", &r.remove_here),
		("removed on {n}", &r.remove_there),
		("changed on both, both kept", &r.conflicts),
	];
	for (what, paths) in lists {
		for p in paths {
			println!("  {:<28} {p}", what.replace("{n}", n));
		}
	}
	for c in &r.copies {
		println!("  {:<28} {c}", "conflict copy");
	}
	for s in &r.skipped {
		println!("  {:<28} {s}", "skipped");
	}
	for f in &r.failed {
		println!("  {:<28} {f}", "failed");
	}
}

fn short(id: &str) -> &str {
	&id[..id.len().min(7)]
}
