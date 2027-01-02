//! The config in force. A reload replaces it, and a wait under way follows it.

use sc_config::{Config, JobsConfig};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::watch;
use tokio::time::Instant;

#[derive(Clone)]
pub(crate) struct Live(watch::Sender<Arc<Config>>);

impl Live {
	pub(crate) fn new(cfg: Arc<Config>) -> Self {
		Self(watch::channel(cfg).0)
	}

	pub(crate) fn get(&self) -> Arc<Config> {
		self.0.borrow().clone()
	}

	pub(crate) fn set(&self, cfg: Arc<Config>) {
		self.0.send_replace(cfg);
	}

	/// Ends `secs` of the config in force after `from`.
	pub(crate) async fn over(&self, from: Instant, secs: impl Fn(&JobsConfig) -> u64) {
		let mut cfg = self.0.subscribe();
		loop {
			let most = Duration::from_secs(secs(&cfg.borrow_and_update().jobs));
			tokio::select! {
				() = tokio::time::sleep(most.saturating_sub(from.elapsed())) => return,
				_ = cfg.changed() => {}
			}
		}
	}
}
