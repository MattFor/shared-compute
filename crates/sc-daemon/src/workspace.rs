//! Workspaces on this node (DESIGN.md, Workspaces): frames from peers, and the passes a person asks for.

use crate::node::Node;
use sc_config::Config;
use sc_proto::api::ApiResponse;
use sc_proto::codec::from_cbor;
use sc_proto::{Notice, SessionInfo, WorkspaceFrame, WsReport};
use sc_workspace::{Mode, Request, Workspaces, hint};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::mpsc;
use tracing::debug;

/// A frame for the workspace worker: its origin, whether that origin has the right, and the config to serve it by.
pub(crate) type Queued = (String, WorkspaceFrame, bool, Arc<Config>);

/// A kind 12 body from `from`, the origin of its signed envelope; `sandbox`: its traffic is flagged sandboxed.
pub(crate) async fn deliver(node: &Node, from: &str, body: &[u8], sandbox: bool) {
	let f: WorkspaceFrame = match from_cbor(body) {
		Ok(f) => f,
		Err(e) => return debug!(from = %from, "unreadable workspace frame: {e}"),
	};
	// Answers for this node's own passes never wait behind the files the worker serves.
	let Some(f) = node.workspaces.answer(from, f) else {
		return;
	};
	let cfg = node.cfg();
	let may = !sandbox && sc_workspace::shares(&cfg, from);
	// Ordered, blocking reads and writes on the worker; a full queue slows the links down.
	let _ = node.ws_q.send((from.to_string(), f, may, cfg)).await;
}

/// Serve queued frames until the node is gone.
pub(crate) fn worker(ws: Arc<Workspaces>, mut rx: mpsc::Receiver<Queued>) {
	while let Some((from, f, may, cfg)) = rx.blocking_recv() {
		// One bad frame ends itself, not the worker.
		let _ = sc_config::fault::caught_in(|| ws.deliver(&cfg, &from, f, may));
	}
}

/// Every 10 seconds: served passes silent for a minute end; every hour, and at the start, old bins empty.
pub(crate) async fn housekeeping(node: Arc<Node>) {
	const TICK: Duration = Duration::from_secs(10);
	let mut tick = 0u64;
	loop {
		// Blocking: the worker holds the served passes while it sends a file.
		let ws = node.workspaces.clone();
		let _ = tokio::task::spawn_blocking(move || ws.tidy()).await;
		if tick.is_multiple_of(360) {
			let (bins, w) = (node.paths.workspace_bin(), node.cfg().workspace.clone());
			let _ = tokio::task::spawn_blocking(move || sc_workspace::disk::expire(&bins, w.bin_days, w.bin_mb)).await;
		}
		tokio::time::sleep(TICK).await;
		tick += 1;
	}
}

/// The hint lines for session `s` at an event that shows text (DESIGN.md, Workspaces, Hint).
pub(crate) async fn hint(node: &Arc<Node>, s: &SessionInfo) -> Vec<String> {
	if !node.cfg().workspace.hint {
		return Vec::new();
	}
	let (n, cwd) = (node.clone(), s.cwd.clone());
	let key = format!("{}:{}", s.agent, s.id);
	// One peer after the other: a status holds the folder.
	let ask = |sink: hint::Sink| async move {
		let cfg = n.cfg();
		let Ok(folder) = n.workspaces.folder(&cfg, &cwd) else {
			return;
		};
		for peer in sc_workspace::peers(&n.me, &cfg, &n.nodes()) {
			let req = Request {
				peer,
				far: folder.rel.clone(),
				folder: folder.clone(),
				one_way: false,
				mode: Mode::Status,
			};
			if let Some(l) = hint::line(&n.workspaces.pass(&cfg, &req).await) {
				sink.push(l);
			}
		}
	};
	node.workspaces.hints.take(&key, ask).await
}

/// `WorkspaceStatus` and `WorkspaceSync`.
pub(crate) async fn ask(node: &Node, cwd: &str, peer: Option<&str>, mode: Mode) -> ApiResponse {
	let cfg = node.cfg();
	match node.workspaces.ask(&cfg, &node.nodes(), cwd, peer, mode).await {
		Ok(reports) => {
			for r in &reports {
				kept_twice(node, r).await;
			}
			ApiResponse::Workspace { reports }
		}
		Err(e) => error(e),
	}
}

fn error(e: anyhow::Error) -> ApiResponse {
	ApiResponse::Error {
		message: format!("{e:#}"),
	}
}

/// `WorkspaceMirror`: make or change a mirror and run its first pass.
pub(crate) async fn mirror(node: &Node, cwd: &str, peer: &str, one_way: bool, at: Option<String>) -> ApiResponse {
	let cfg = node.cfg();
	match node
		.workspaces
		.mirror(&cfg, &node.nodes(), cwd, peer, one_way, at)
		.await
	{
		Ok(r) => {
			kept_twice(node, &r).await;
			ApiResponse::Workspace { reports: vec![r] }
		}
		Err(e) => error(e),
	}
}

/// `WorkspaceUnmirror`.
pub(crate) fn unmirror(node: &Node, cwd: &str, peer: &str) -> ApiResponse {
	match node.workspaces.unmirror(&node.cfg(), cwd, peer) {
		Ok(true) => ApiResponse::Ok,
		Ok(false) => error(anyhow::anyhow!("this folder has no mirror with {peer}")),
		Err(e) => error(e),
	}
}

/// Every second: the mirror passes that are due, one after the other.
pub(crate) async fn mirrors(node: Arc<Node>) {
	let mut next = std::collections::HashMap::new();
	loop {
		tokio::time::sleep(Duration::from_secs(1)).await;
		let cfg = node.cfg();
		for r in node.workspaces.tick(&cfg, &node.nodes(), &mut next).await {
			if let Some(e) = &r.error {
				tracing::info!(peer = %r.node, "mirror pass of {} failed: {e}", r.root);
			}
			kept_twice(&node, &r).await;
		}
	}
}

/// The notice for a pass that kept both versions of files changed on both sides.
async fn kept_twice(node: &Node, r: &WsReport) {
	if r.kept == 0 {
		return;
	}
	let notice = Notice {
		topic: "workspace-conflict".into(),
		title: format!("{} changed on both {} and {}", r.root, node.me, r.node),
		body: format!(
			"{} file{} kept twice: `shared-compute workspace conflicts` lists the copies",
			r.kept,
			if r.kept == 1 { "" } else { "s" }
		),
		urgency: "normal".into(),
		cwd: r.root.clone(),
		..Default::default()
	};
	if let Err(e) = crate::notice::notify(node, notice, None).await {
		debug!("no notice for a workspace conflict: {e:#}");
	}
}
