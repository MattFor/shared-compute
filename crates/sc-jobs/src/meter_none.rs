//! What a job's command uses, where the system tells this only through C interfaces: unknown.

use super::Usage;
use std::path::Path;

/// Measures nothing.
pub(crate) struct Meter {
	pub used: Usage,
}

impl Meter {
	pub fn new(_pid: Option<u32>, _cgroup: Option<&Path>) -> Self {
		Self { used: Usage::default() }
	}

	pub async fn due(&self) {
		std::future::pending().await
	}

	pub async fn read(&mut self) {}

	pub fn sees_end(&self) -> bool {
		false
	}

	pub async fn end(&self) {}

	pub fn last(&mut self) {}

	pub fn reaped(&mut self) {}
}
