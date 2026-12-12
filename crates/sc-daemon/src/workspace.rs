//! Workspaces on this node (DESIGN.md, Workspaces): frames from peers, and the passes a person asks for.

use crate::node::Node;
use sc_config::Config;
use sc_proto::api::ApiResponse;
use sc_proto::codec::from_cbor;
use sc_proto::{SessionInfo, WorkspaceFrame};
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
	let cfg = node.cfg();
	let may = !sandbox && sc_workspace::shares(&cfg, from);
	// Ordered, blocking reads and writes on the worker; a full queue slows the links down.
	let _ = node.ws_q.send((from.to_string(), f, may, cfg)).await;
}

/// Serve queued frames until the node is gone.
pub(crate) fn worker(ws: Arc<Workspaces>, mut rx: mpsc::Receiver<Queued>) {
	while let Some((from, f, may, cfg)) = rx.blocking_recv() {
		ws.deliver(&cfg, &from, f, may);
	}
}

/// Every 10 seconds: served passes silent for a minute end; every hour, and at the start, old bins empty.
pub(crate) async fn housekeeping(node: Arc<Node>) {
	const TICK: Duration = Duration::from_secs(10);
	let mut tick = 0u64;
	loop {
		node.workspaces.tidy();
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
		Ok(reports) => ApiResponse::Workspace { reports },
		Err(e) => ApiResponse::Error {
			message: format!("{e:#}"),
		},
	}
}
