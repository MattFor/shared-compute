//! Windows: how a job gets an administrator's rights here without a UAC prompt. Nothing is tried, since a try could
//! put a prompt on the person's screen: the token and the scheduled task that the owner registered are read.

use crate::{ROOT_TASK, root_as, root_down, run, which};
use sc_proto::Capability;

/// `root/direct` in an elevated daemon, `root/task` with the owner's task; else `Down`, with what the owner does.
pub(crate) async fn root(path_env: &str) -> Capability {
	let ask = async |prog: &str, args: &[&str]| {
		let prog = which(prog, path_env)?;
		run(&prog, args, Some(path_env), &[]).await.filter(|o| o.ok)
	};
	// The integrity level, by its SID (names are translated): high or system.
	let elevated = |o: &crate::Output| ["S-1-16-12288", "S-1-16-16384"].iter().any(|s| o.stdout.contains(s));
	if ask("whoami", &["/groups"]).await.is_some_and(|o| elevated(&o)) {
		return root_as("direct", "", "every job runs elevated already");
	}
	let task = ask("schtasks", &["/query", "/tn", ROOT_TASK, "/xml"]).await;
	if task.is_some_and(|o| o.stdout.contains("HighestAvailable")) {
		let exe = std::env::current_exe().map_or_else(|_| "shared-compute".into(), |p| p.display().to_string());
		let words = match which("shared-compute", path_env) {
			Some(_) => "shared-compute as-admin".to_string(),
			None => format!("\"{exe}\" as-admin"),
		};
		return root_as("task", &words, "as an administrator");
	}
	root_down("task")
}
