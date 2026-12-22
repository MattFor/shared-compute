//! `[sandbox]` and `[jobs] sandbox`: how jobs from machines this node does not trust are contained.

use serde::{Deserialize, Serialize};

/// `[jobs] sandbox`: which jobs run in a sandbox here.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum SandboxMode {
	/// No sandbox: unflagged jobs run plainly and jobs flagged `sandbox` are refused, never run unsandboxed.
	Never,
	/// Jobs flagged `sandbox` (from group peers, or asked for by their origin).
	#[default]
	Group,
	/// Every job.
	Always,
}

impl SandboxMode {
	/// Whether a job flagged (or not) runs sandboxed.
	pub fn applies(self, flagged: bool) -> bool {
		match self {
			Self::Never => false,
			Self::Group => flagged,
			Self::Always => true,
		}
	}
}

/// `[sandbox] backend`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum SandboxBackend {
	/// bubblewrap when it works here, else podman, else sandboxed jobs are refused.
	#[default]
	Auto,
	/// bubblewrap only.
	Bwrap,
	/// podman only.
	Podman,
	/// Refuse sandboxed jobs.
	None,
}

/// `[sandbox]`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct SandboxConfig {
	/// Which sandbox runs sandboxed jobs.
	pub backend: SandboxBackend,
	/// Let sandboxed jobs use the network (the host's with bubblewrap, podman's default otherwise).
	pub network: bool,
	/// Paths bound read-only into a bubblewrap sandbox (missing ones are skipped; `~/` is expanded).
	pub ro_binds: Vec<String>,
	/// podman image for sandboxed jobs; it must contain the toolchains the jobs need.
	pub image: String,
	/// Memory cap in MB: each process's address space with bubblewrap, the container with podman. 0: half of
	/// this machine's memory.
	pub mem_mb: u64,
	/// Most processes and threads in one sandboxed job; 0: no limit.
	pub pids: u64,
}

impl Default for SandboxConfig {
	fn default() -> Self {
		Self {
			backend: SandboxBackend::Auto,
			network: false,
			ro_binds: [
				"/usr",
				"/bin",
				"/sbin",
				"/lib",
				"/lib32",
				"/lib64",
				"/libx32",
				"/etc/alternatives",
				"/etc/ca-certificates",
				"/etc/group",
				"/etc/hosts",
				"/etc/ld.so.cache",
				"/etc/ld.so.conf",
				"/etc/ld.so.conf.d",
				"/etc/localtime",
				"/etc/nsswitch.conf",
				"/etc/os-release",
				"/etc/passwd",
				"/etc/pki",
				"/etc/profile.d",
				"/etc/resolv.conf",
				"/etc/ssl",
				// NixOS and Guix keep every program here.
				"/etc/static",
				"/gnu/store",
				"/nix/store",
				"/run/current-system",
			]
			.map(String::from)
			.to_vec(),
			image: "docker.io/library/debian:stable-slim".into(),
			mem_mb: 0,
			pids: 4096,
		}
	}
}

#[cfg(test)]
mod tests {
	use super::*;
	use crate::Config;

	#[test]
	fn modes_backends_and_unknown_values() {
		let c: Config =
			toml::from_str("name = \"a\"\n[jobs]\nsandbox = \"always\"\n[sandbox]\nbackend = \"bwrap\"\n").unwrap();
		assert_eq!(
			(c.jobs.sandbox, c.sandbox.backend),
			(SandboxMode::Always, SandboxBackend::Bwrap)
		);
		assert!(!c.sandbox.network && c.sandbox.pids == 4096, "defaults fill the rest");
		let d: Config = toml::from_str("name = \"a\"").unwrap();
		assert_eq!(
			(d.jobs.sandbox, d.sandbox.backend),
			(SandboxMode::Group, SandboxBackend::Auto)
		);
		for bad in ["[jobs]\nsandbox = \"sometimes\"", "[sandbox]\nbackend = \"chroot\""] {
			assert!(toml::from_str::<Config>(bad).is_err(), "{bad} must not parse");
		}
		assert!(
			!SandboxMode::Never.applies(true) && SandboxMode::Group.applies(true) && !SandboxMode::Group.applies(false)
		);
		assert!(SandboxMode::Always.applies(false));
	}
}
