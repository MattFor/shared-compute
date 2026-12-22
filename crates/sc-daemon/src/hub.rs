//! This node at a hub (DESIGN.md, Hub): the connections it keeps waiting there for peers and joiners on other
//! networks, and the numbers of its invites. The hub itself is `sc_transport::hub`.

use crate::node::{Node, lock};
use anyhow::Result;
use sc_config::Config;
use sc_proto::api::HubStatus;
use sc_transport::Backoff;
use sc_transport::hub::{self, Held, HubAddr, HubError};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::Semaphore;
use tokio::task::AbortHandle;
use tracing::{debug, info, warn};

/// Connections kept waiting: while one is used or replaced, the other is there.
const WAITING: usize = 2;
/// Connections from the hub that may be unauthenticated at once. All have the hub's address, so the limits per source
/// say nothing about them.
const PENDING: usize = 16;
/// Pauses before a node tries to wait again.
const PAUSE: (Duration, Duration) = (Duration::from_millis(500), Duration::from_secs(30));
/// A connection that waited this long shows that the hub works.
const STABLE: Duration = Duration::from_secs(30);
/// How often a node asks again for an invite's number that it lost, and looks whether the invite still needs it.
const NUMBER_AGAIN: Duration = Duration::from_secs(3);

/// How often `invite` asks a hub while the connection breaks: for a place there, then for the invite's number.
const TRIES: u32 = 4;
const SILENT: Duration = Duration::from_secs(8);

/// How the waiting goes now.
#[derive(Default)]
pub(crate) struct State {
	waiting: usize,
	error: Option<String>,
}

/// The node's place at one hub. Dropping it leaves the hub; what was joined goes on.
pub(crate) struct Place {
	at: String,
	tasks: Vec<AbortHandle>,
}

impl Drop for Place {
	fn drop(&mut self) {
		self.tasks.iter().for_each(AbortHandle::abort);
	}
}

/// `[hub] at` in its one spelling; `None` without a hub.
pub(crate) fn at(cfg: &Config) -> Option<Result<String>> {
	let at = cfg.hub.at.trim();
	(!at.is_empty()).then(|| hub::address(at))
}

/// Where this node waits, for a peer to dial.
pub(crate) fn addr(node: &Node) -> Option<String> {
	let at = at(&node.cfg())?.ok()?;
	let id = node.mesh.hub_key(&at).id();
	Some(HubAddr { at, id }.to_string())
}

/// What `status` shows.
pub(crate) fn status(node: &Node) -> Option<HubStatus> {
	let addr = match at(&node.cfg())? {
		Ok(_) => addr(node)?,
		Err(e) => {
			return Some(HubStatus {
				addr: node.cfg().hub.at.clone(),
				waiting: false,
				error: Some(format!("{e:#}")),
			});
		}
	};
	let now = lock(&node.hub);
	Some(HubStatus {
		addr,
		waiting: now.waiting > 0,
		error: now.error.clone(),
	})
}

/// Bring `place` in step with the config. `moved`: this machine changed networks, so what waits is dead.
pub(crate) fn follow(node: &Arc<Node>, place: &mut Option<Place>, moved: bool) {
	let want = at(&node.cfg()).and_then(Result::ok);
	if !moved && place.as_ref().map(|p| &p.at) == want.as_ref() {
		return;
	}
	*place = None;
	lock(&node.hub).error = None;
	let pending = Arc::new(Semaphore::new(PENDING));
	*place = want.map(|at| Place {
		tasks: (0..WAITING)
			.map(|_| crate::team::until_shutdown(node, wait(node.clone(), at.clone(), pending.clone())))
			.collect(),
		at,
	});
}

/// One of the waiting connections, counted while it waits.
struct Here<'a>(&'a Node);

impl<'a> Here<'a> {
	fn new(node: &'a Node) -> Self {
		let mut now = lock(&node.hub);
		now.waiting += 1;
		if now.error.take().is_some() || now.waiting == 1 {
			debug!("waiting at the hub");
		}
		Self(node)
	}
}

impl Drop for Here<'_> {
	fn drop(&mut self) {
		lock(&self.0.hub).waiting -= 1;
	}
}

/// Keep one connection waiting at the hub `at`, and take whoever it is joined with like a listener does.
async fn wait(node: Arc<Node>, at: String, pending: Arc<Semaphore>) {
	let key = node.mesh.hub_key(&at);
	let mut pause = Backoff::new(PAUSE.0, PAUSE.1);
	loop {
		let since = Instant::now();
		let got = match hub::wait(&at, &key).await {
			Ok(held) => {
				let _here = Here::new(&node);
				held.joined().await
			}
			Err(e) => Err(e),
		};
		match got {
			Ok(s) => {
				pause.reset();
				match pending.clone().try_acquire_owned() {
					Ok(slot) => drop(tokio::spawn(crate::team::incoming(node.clone(), s, None, slot))),
					Err(_) => debug!("closed a connection from the hub: too many handshakes at once"),
				}
				continue;
			}
			Err(e) => {
				let why = e.to_string();
				let mut now = lock(&node.hub);
				if now.error.as_ref() != Some(&why) {
					// Once for each reason: this goes on for as long as the hub is away.
					info!("{why}; trying again");
				}
				now.error = Some(why);
			}
		}
		if since.elapsed() >= STABLE {
			pause.reset();
		}
		tokio::time::sleep(pause.next_delay()).await;
	}
}

/// Use the hub `at` from now on (`ApiRequest::Hub`): tried first and kept second, so the config never names one that
/// does not answer or does not let this node wait.
pub(crate) async fn choose(node: &Arc<Node>, at: &str) -> Result<()> {
	let at = hub::address(at)?;
	let key = node.mesh.hub_key(&at);
	tried(|| hub::wait(&at, &key)).await?;
	Config::set_hub(&node.paths, &at)?;
	node.reload()
}

/// Ask a hub up to [`TRIES`] times while the connection breaks. One that says nothing for [`SILENT`] is not asked again:
/// somebody waits for the answer.
async fn tried<T, F: Future<Output = Result<T, HubError>>>(ask: impl Fn() -> F) -> Result<T, HubError> {
	let since = Instant::now();
	for _ in 1..TRIES {
		match ask().await {
			Err(HubError::Unreachable(..)) if since.elapsed() < SILENT => tokio::time::sleep(PAUSE.0).await,
			done => return done,
		}
	}
	ask().await
}

/// An invite's number at the hub, held.
pub(crate) struct Number {
	at: String,
	held: Held,
}

impl Number {
	/// The hub as a code names it.
	pub fn short(&self) -> &str {
		self.at.strip_suffix(&format!(":{}", hub::PORT)).unwrap_or(&self.at)
	}
}

/// A number for a new invite, when this node has a hub.
pub(crate) async fn number(node: &Node) -> Result<Option<(u16, Number)>> {
	let Some(at) = at(&node.cfg()) else { return Ok(None) };
	let at = at?;
	let key = node.mesh.hub_key(&at);
	let (n, held) = tried(|| hub::number(&at, &key, 0)).await?;
	Ok(Some((n, Number { at, held })))
}

/// Hold invite `slot`'s number at the hub while the invite answers anyone, through every loss of the connection.
pub(crate) fn hold(node: &Arc<Node>, slot: u16, number: Number) {
	let (n, Number { at, held }) = (node.clone(), number);
	let keep = async move {
		let key = n.mesh.hub_key(&at);
		let (mut held, mut told) = (Some(held), false);
		let needed = async {
			while crate::team::answers(&n, slot) {
				tokio::time::sleep(NUMBER_AGAIN).await;
			}
		};
		let holding = async {
			loop {
				if let Some(h) = held.take() {
					let _ = h.joined().await;
				}
				match hub::number(&at, &key, slot).await {
					Ok((_, h)) => held = Some(h),
					Err(e) => {
						if matches!(e, HubError::NoRoom(_)) && !told {
							told = true;
							warn!("invite {slot} works on the local network only for now: {e}");
						}
						tokio::time::sleep(NUMBER_AGAIN).await;
					}
				}
			}
		};
		tokio::select! {
			() = needed => {}
			() = holding => {}
		}
	};
	crate::team::until_shutdown(node, keep);
}
