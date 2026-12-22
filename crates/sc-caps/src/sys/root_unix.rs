//! Linux and macOS: how a job gets root here without a password. The daemon may run as root already (a container, a
//! server), or sudo or doas has a rule for this user. Nothing is ever asked for: every call has `-n`.

use crate::{PACKAGE_MANAGERS, passwordless, root_as, root_down, run, which};
use sc_proto::Capability;

/// `root/direct`, `root/sudo` or `root/doas`, whichever works first; else `Down`, with what the owner does.
pub(crate) async fn root(path_env: &str) -> Capability {
	if rustix::process::geteuid().is_root() {
		return root_as("direct", "", "every job runs as root already");
	}
	let has = |p: &str| which(p, path_env);
	if let Some(sudo) = has("sudo") {
		// `-k` leaves out a password somebody typed a moment ago.
		let listed = run(&sudo, &["-n", "-k", "-l"], Some(path_env), &[]).await;
		let allowed = listed.filter(|o| o.ok).map(|o| passwordless(&o.stdout));
		if let Some(a) = allowed.filter(|a| !a.is_empty()) {
			return root_as("sudo", "sudo -n", &format!("allowed: {a}"));
		}
		// Not every sudo lists its rules alike, and `!authenticate` shows no NOPASSWD.
		let any = run(&sudo, &["-n", "-k", "true"], Some(path_env), &[]).await;
		if any.is_some_and(|o| o.ok) {
			return root_as("sudo", "sudo -n", "allowed: ALL");
		}
	}
	if let Some(doas) = has("doas") {
		let any = run(&doas, &["-n", "true"], Some(path_env), &[]).await;
		if any.is_some_and(|o| o.ok) {
			return root_as("doas", "doas -n", "allowed: ALL");
		}
		// doas cannot list its rules. shortcut: a rule for one other command than a package manager is not seen, until
		// someone needs that.
		for (m, ..) in PACKAGE_MANAGERS
			.into_iter()
			.filter(|(m, _, root)| *root && has(m).is_some())
		{
			let one = run(&doas, &["-n", m, "--version"], Some(path_env), &[]).await;
			if one.is_some_and(|o| o.ok) {
				return root_as("doas", "doas -n", &format!("allowed: {m}"));
			}
		}
	}
	root_down(if has("sudo").is_none() && has("doas").is_some() {
		"doas"
	} else {
		"sudo"
	})
}
