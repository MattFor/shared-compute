//! Sandboxes for jobs from machines this node does not trust (DESIGN.md, Sandbox): bubblewrap or podman around the
//! job's own command, so it sees and changes nothing here but its workspace.

use crate::run::{Launch, which};
use sc_config::{CapabilityConfig, Config, Paths, SandboxBackend, SandboxConfig, expand_home, os};
use sc_proto::{CapState, Capability, JobId};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::Duration;

/// Label identifying which node (by its state folder) started a podman container, so startup cleanup removes only
/// this node's own leftovers even when one user runs several nodes.
const NODE_LABEL: &str = "shared-compute.node";

/// How a job runs here.
#[derive(Debug)]
pub(crate) enum Mode {
	/// As the daemon's user, like any trusted job.
	Plain,
	/// Through its `sandbox_ok` runner (a VM is a sandbox itself); the job's variables stay off the host's stages.
	Runner,
	/// In a sandbox made here.
	Sandbox(Backend),
}

/// A sandbox program that works here.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) enum Backend {
	Bwrap(PathBuf),
	Podman(PathBuf),
}

/// How a job runs here, or why it is refused. `flagged` is the job's `sandbox` flag, `caps` this node's probed
/// capabilities (`sandbox/bwrap`, `sandbox/podman`: the backends that work here; unknown caps refuse a sandboxed
/// job), `runner` the runner capability its needs chose.
pub(crate) fn mode(
	cfg: &Config,
	path_env: &str,
	caps: Option<&[Capability]>,
	flagged: bool,
	runner: Option<&CapabilityConfig>,
) -> Result<Mode, String> {
	// A flagged job (a group member's) must be sandboxed: a node that never sandboxes refuses it, never runs it plainly.
	if flagged && cfg.jobs.sandbox == sc_config::SandboxMode::Never {
		return Err("this node never runs sandboxed jobs, and this job must be sandboxed".into());
	}
	if !cfg.jobs.sandbox.applies(flagged) {
		return Ok(Mode::Plain);
	}
	// No sandbox here, and a runner's stages would run in cmd with `{cmd_sh}` quoted for a POSIX shell.
	if cfg!(windows) {
		return Err("Windows runs no sandboxed jobs, not even through a sandbox_ok runner".into());
	}
	if let Some(c) = runner {
		if !c.sandbox_ok {
			return Err(format!(
				"{} is not sandbox_ok: a sandboxed job cannot use its runner",
				c.id
			));
		}
		let stages = c.runner.iter().flat_map(|r| {
			[
				r.start.as_deref(),
				r.sync_in.as_deref(),
				Some(r.run.as_str()),
				r.sync_out.as_deref(),
			]
		});
		// `{cmd}` is unquoted shell text on this machine.
		if stages.flatten().any(|t| t.contains("{cmd}")) {
			return Err(format!(
				"{}'s runner uses {{cmd}}: a sandboxed job needs {{cmd_sh}}",
				c.id
			));
		}
		return Ok(Mode::Runner);
	}
	let names: &[&str] = match cfg.sandbox.backend {
		SandboxBackend::None => return Err("this node runs no sandboxed jobs ([sandbox] backend = \"none\")".into()),
		SandboxBackend::Auto => &["bwrap", "podman"],
		SandboxBackend::Bwrap => &["bwrap"],
		SandboxBackend::Podman => &["podman"],
	};
	let caps = caps.unwrap_or_default();
	for n in names {
		let works = caps
			.iter()
			.any(|c| c.id == format!("sandbox/{n}") && c.state == CapState::Ready);
		if works && let Some(p) = which(path_env, n) {
			return Ok(Mode::Sandbox(match *n {
				"bwrap" => Backend::Bwrap(p),
				_ => Backend::Podman(p),
			}));
		}
	}
	let why: String = caps
		.iter()
		.filter(|c| c.state == CapState::Down && names.iter().any(|n| c.id == format!("sandbox/{n}")))
		.map(|c| format!(": {}", c.description))
		.collect();
	Err(format!(
		"no working sandbox here ({}), so no sandboxed jobs{why}",
		names.join(" or ")
	))
}

/// The sandbox around one job's command.
#[derive(Clone, Serialize, Deserialize)]
pub(crate) struct Sandbox {
	backend: Backend,
	cfg: SandboxConfig,
	root: PathBuf,
	/// Another folder that the job may write.
	#[serde(default)]
	also: Option<PathBuf>,
	name: String,
	node: String,
	node_tag: Option<String>,
	timeout_s: Option<u64>,
}

impl Sandbox {
	/// For the job `job` whose workspace is `root`.
	pub fn new(backend: Backend, cfg: &SandboxConfig, root: &Path, job: JobId) -> Self {
		Self {
			backend,
			cfg: cfg.clone(),
			root: root.to_path_buf(),
			also: None,
			name: container(job),
			node: "this node".into(),
			node_tag: None,
			timeout_s: None,
		}
	}

	/// The job may also write in `dir`.
	pub fn with_dir(mut self, dir: Option<PathBuf>) -> Self {
		self.also = dir;
		self
	}

	/// Name this executing node in error messages (such as a missing podman image).
	pub fn with_node(mut self, node: &str) -> Self {
		self.node = node.into();
		self
	}

	/// Tag podman containers with this node's state folder so startup cleanup removes only this node's leftovers.
	pub fn with_state_dir(mut self, state_dir: &Path) -> Self {
		self.node_tag = Some(node_tag(state_dir));
		self
	}

	/// Give a podman container its own runtime ceiling (`podman run --timeout`), so it stops even if the daemon dies.
	pub fn with_timeout(mut self, secs: u64) -> Self {
		self.timeout_s = Some(secs);
		self
	}

	/// Whether commands in this sandbox carry [`os::RUN_MARK`] and get swept by [`os::kill_marked`].
	/// Podman spawns `conmon` (and shares `catatonit -P`), which inherit the client's environment; killing
	/// `conmon` breaks `podman rm`, so podman runs without the mark and [`Sandbox::cleanup`] removes the container.
	pub fn uses_mark(&self) -> bool {
		!matches!(self.backend, Backend::Podman(_))
	}

	/// The words that run `words` in `dir` inside the sandbox, with `base` (the daemon's share of the environment)
	/// and then the job's own variables set inside it, never on the host.
	pub fn wrap(&self, l: &Launch<'_>, words: &[&str], dir: &Path, base: &[(&str, String)]) -> Vec<String> {
		let s = |p: &Path| p.to_string_lossy().into_owned();
		let job_env = l.env.iter().map(|(k, v)| (k.as_str(), v.clone()));
		let mem = mem_cap_mb(&self.cfg);
		match &self.backend {
			Backend::Bwrap(prog) => {
				let mut w = vec![s(prog), "--unshare-all".into()];
				if self.cfg.network {
					w.push("--share-net".into());
				}
				w.extend(["--die-with-parent".into(), "--new-session".into()]);
				// bubblewrap drops them itself, except for root.
				if os::is_root() {
					w.extend(["--cap-drop".into(), "ALL".into()]);
				}
				let binds: Vec<PathBuf> = self
					.cfg
					.ro_binds
					.iter()
					.map(|b| expand_home(b))
					.filter(|p| p.is_absolute())
					.collect();
				for b in &binds {
					w.extend(["--ro-bind-try".into(), s(b), s(b)]);
				}
				// /tmp before the workspace: a workspace under /tmp must stay on top of the fresh one.
				for a in ["--proc", "/proc", "--dev", "/dev", "--tmpfs", "/tmp", "--bind"] {
					w.push(a.into());
				}
				w.extend([s(&self.root), s(&self.root)]);
				if let Some(d) = &self.also {
					w.extend(["--bind".into(), s(d), s(d)]);
				}
				w.extend(["--chdir".into(), s(dir), "--clearenv".into()]);
				// Inside the sandbox: its user namespace counts only the job's own processes against --nproc. The
				// job's variables follow the limits (through `env`), so nothing of theirs (LD_PRELOAD) runs first.
				let bound = |p: &str| which(l.path_env, p).filter(|p| binds.iter().any(|b| p.starts_with(b)));
				let limits = (mem.is_some() || self.cfg.pids > 0)
					.then(|| bound("prlimit").zip(bound("env")))
					.flatten();
				let home = std::iter::once(("HOME", "/tmp".to_string()));
				let early = base.iter().filter(|(k, _)| *k != "HOME").cloned().chain(home);
				let late: Vec<(&str, String)> = job_env.collect();
				let setenv = if limits.is_some() { &[][..] } else { &late[..] };
				for (k, v) in early.chain(setenv.iter().cloned()) {
					w.extend(["--setenv".into(), k.into(), v]);
				}
				w.push("--".into());
				if let Some((prlimit, env)) = limits {
					w.push(s(&prlimit));
					w.extend(mem.map(|m| format!("--as={}", m << 20)));
					if self.cfg.pids > 0 {
						w.push(format!("--nproc={}", self.cfg.pids));
					}
					w.extend(["--".into(), s(&env), "--".into()]);
					w.extend(late.iter().map(|(k, v)| format!("{k}={v}")));
				}
				w.extend(words.iter().map(|x| x.to_string()));
				w
			}
			Backend::Podman(prog) => {
				let mut w: Vec<String> = [
					&s(prog),
					"run",
					"--rm",
					"--pull=never",
					"--user",
					"0",
					"--name",
					&self.name,
					"--cap-drop",
					"all",
					"--security-opt",
					"no-new-privileges",
					"--security-opt",
					"label=disable",
					"--http-proxy=false",
					"--cpus",
					&l.jobs.to_string(),
					"--volume",
					&format!("{0}:{0}", s(&self.root)),
					"--workdir",
					&s(dir),
				]
				.map(String::from)
				.to_vec();
				if let Some(d) = &self.also {
					w.extend(["--volume".into(), format!("{0}:{0}", s(d))]);
				}
				if !self.cfg.network {
					w.extend(["--network".into(), "none".into()]);
				}
				if let Some(m) = mem {
					w.extend(["--memory".into(), format!("{m}m")]);
				}
				if self.cfg.pids > 0 {
					w.extend(["--pids-limit".into(), self.cfg.pids.to_string()]);
				}
				if let Some(secs) = self.timeout_s {
					// `--timeout 0` disables podman's timeout; clamp to [1, u32::MAX].
					let clamped = secs.clamp(1, u32::MAX as u64);
					w.extend(["--timeout".into(), clamped.to_string()]);
				}
				if let Some(tag) = &self.node_tag {
					w.extend(["--label".into(), format!("{NODE_LABEL}={tag}")]);
				}
				// No --cpuset-cpus: rootless podman seldom has the cpuset controller, and then fails every job.
				// PATH and HOME come from the image.
				for (k, v) in base
					.iter()
					.filter(|(k, _)| !matches!(*k, "PATH" | "HOME"))
					.cloned()
					.chain(job_env)
				{
					w.extend(["--env".into(), format!("{k}={v}")]);
				}
				w.push("--".into());
				w.push(self.cfg.image.clone());
				w.extend(words.iter().map(|x| x.to_string()));
				w
			}
		}
	}

	/// Check what must exist before the sandboxed command starts: for podman, `[sandbox] image` must already be
	/// pulled locally (`--pull=never` never fetches it). Returns one line naming the image when missing.
	pub async fn prepare(&self) -> Result<(), String> {
		let Backend::Podman(prog) = &self.backend else {
			return Ok(());
		};
		if self.cfg.image.is_empty() {
			return Err(format!(
				"no [sandbox] image is set on {}: set one and run 'podman pull <image>' there",
				self.node
			));
		}
		let mut c = tokio::process::Command::new(prog);
		c.args(["image", "exists", "--", &self.cfg.image])
			.env_remove(os::RUN_MARK)
			.stdin(Stdio::null())
			.stdout(Stdio::null())
			.stderr(Stdio::null())
			.kill_on_drop(true);
		let Ok(mut child) = c.spawn() else {
			return Ok(());
		};
		if let Ok(Ok(status)) = tokio::time::timeout(Duration::from_secs(10), child.wait()).await
			&& !status.success()
		{
			return Err(format!(
				"podman image {} is not here: run 'podman pull {}' on {}",
				self.cfg.image, self.cfg.image, self.node
			));
		}
		Ok(())
	}

	/// Remove what outlives a killed command: a podman container keeps running when its client dies. Because podman
	/// runs without [`os::RUN_MARK`], `conmon` stays alive across the kill and one `podman rm --force` removes the
	/// container, its monitor and its mount cleanly.
	pub async fn cleanup(&self) {
		let Backend::Podman(prog) = &self.backend else { return };
		let mut c = tokio::process::Command::new(prog);
		c.args(["rm", "--force", "--ignore", "--time", "0", &self.name])
			.env_remove(os::RUN_MARK)
			.stdin(Stdio::null())
			.stdout(Stdio::null())
			.stderr(Stdio::null())
			.kill_on_drop(true);
		let Ok(mut child) = c.spawn() else { return };
		let _ = tokio::time::timeout(Duration::from_secs(60), child.wait()).await;
	}
}

/// The name of a job's container.
fn container(job: JobId) -> String {
	format!("sc-{job}")
}

/// Stable hex tag for a node's state folder, unchanged before and after the folder is created.
pub fn node_tag(state_dir: &Path) -> String {
	let canon = canonical_prefix(state_dir);
	let hash = Sha256::digest(canon.as_os_str().as_encoded_bytes());
	hex::encode(&hash[..16])
}

/// Canonicalize the deepest existing ancestor of `p` and re-attach the remaining path components.
fn canonical_prefix(p: &Path) -> PathBuf {
	let mut tail = Vec::new();
	let mut cur = p;
	loop {
		if let Ok(c) = os::canonical(cur) {
			return tail.into_iter().rev().fold(c, |acc, part| acc.join(part));
		}
		match (cur.parent(), cur.file_name()) {
			(Some(parent), Some(name)) => {
				tail.push(name.to_os_string());
				cur = parent;
			}
			_ => return p.to_path_buf(),
		}
	}
}

/// Remove podman containers an earlier daemon of this node left behind (matched by its state-folder label, never
/// touching containers of other nodes run by the same user), but not those of a job whose keeper runs. Called once at
/// daemon start, after holding the lock. Returns how many containers were removed.
pub async fn cleanup_leftover_containers(paths: &Paths, path_env: &str) -> usize {
	if cfg!(any(target_os = "macos", windows)) {
		return 0;
	}
	let Some(prog) = which(path_env, "podman") else {
		return 0;
	};
	let tag = node_tag(&paths.state_dir);
	let filter = format!("label={NODE_LABEL}={tag}");
	let mut ps = tokio::process::Command::new(&prog);
	ps.args([
		"ps",
		"-a",
		"--external",
		"--filter",
		&filter,
		"--format",
		"{{.ID}} {{.Names}}",
	])
	.env_remove(os::RUN_MARK)
	.stdin(Stdio::null())
	.stdout(Stdio::piped())
	.stderr(Stdio::null())
	.kill_on_drop(true);
	let Ok(out) = tokio::time::timeout(Duration::from_secs(5), ps.output()).await else {
		tracing::warn!("timed out listing leftover podman containers");
		return 0;
	};
	let Ok(out) = out else { return 0 };
	if !out.status.success() {
		return 0;
	}
	// After the list: a keeper that ended since then took its container with it.
	let kept: Vec<String> = crate::keep::kept_alive(paths).into_iter().map(container).collect();
	let ids: Vec<String> = String::from_utf8_lossy(&out.stdout)
		.lines()
		.map(|l| l.trim().split_once(' ').unwrap_or((l.trim(), "")))
		.filter(|(id, name)| !kept.iter().any(|k| k == name) && !id.is_empty())
		.filter(|(id, _)| id.bytes().all(|b| b.is_ascii_hexdigit()))
		.map(|(id, _)| id.to_string())
		.collect();
	if ids.is_empty() {
		return 0;
	}
	let mut rm = tokio::process::Command::new(&prog);
	rm.args(["rm", "--force", "--ignore", "--time", "0"])
		.args(&ids)
		.env_remove(os::RUN_MARK)
		.stdin(Stdio::null())
		.stdout(Stdio::null())
		.stderr(Stdio::null())
		.kill_on_drop(true);
	match tokio::time::timeout(Duration::from_secs(10), rm.status()).await {
		Ok(Ok(s)) if s.success() => {
			tracing::info!(
				"removed {} leftover podman container(s) from an earlier daemon",
				ids.len()
			);
			ids.len()
		}
		Ok(Ok(s)) => {
			tracing::warn!("failed to remove leftover podman containers (exit {:?})", s.code());
			0
		}
		Ok(Err(e)) => {
			tracing::warn!("running podman rm for leftover containers: {e}");
			0
		}
		Err(_) => {
			tracing::warn!("timed out removing leftover podman containers");
			0
		}
	}
}

/// `[sandbox] mem_mb`, 0 meaning half of this machine's memory (`None` when that cannot be read).
fn mem_cap_mb(cfg: &SandboxConfig) -> Option<u64> {
	if cfg.mem_mb > 0 {
		return Some(cfg.mem_mb);
	}
	let text = std::fs::read_to_string("/proc/meminfo").ok()?;
	let kb: u64 = text
		.lines()
		.find(|l| l.starts_with("MemTotal:"))?
		.split_whitespace()
		.nth(1)?
		.parse()
		.ok()?;
	Some(kb / 1024 / 2)
}

#[cfg(test)]
mod tests {
	use super::*;
	use std::collections::BTreeMap;

	fn launch<'a>(env: &'a BTreeMap<String, String>, sb: &'a Sandbox) -> Launch<'a> {
		Launch {
			path_env: "/usr/bin:/bin",
			nice: 10,
			cpus: Some("2,3".into()),
			jobs: 2,
			mem_mb: None,
			env,
			sandbox: Some(sb),
			shell: Default::default(),
		}
	}

	fn has(args: &[String], seq: &[&str]) -> bool {
		args.windows(seq.len()).any(|w| w == seq)
	}

	#[test]
	fn a_sandbox_ok_runner_takes_sandboxed_jobs_except_on_windows() {
		let vm = CapabilityConfig {
			id: "vm/test".into(),
			sandbox_ok: true,
			runner: Some(sc_config::RunnerConfig {
				run: "vm-run {cmd_sh}".into(),
				..Default::default()
			}),
			..Default::default()
		};
		let m = mode(&Config::default(), "", Some(&[]), true, Some(&vm));
		if cfg!(windows) {
			assert!(m.unwrap_err().contains("Windows"));
		} else {
			assert!(matches!(m, Ok(Mode::Runner)), "{m:?}");
		}
		let plain = mode(&Config::default(), "", Some(&[]), false, Some(&vm));
		assert!(matches!(plain, Ok(Mode::Plain)), "an unflagged job needs no sandbox");
	}

	#[test]
	fn bwrap_binds_nothing_of_home_but_the_workspace_and_keeps_job_variables_inside() {
		let home = sc_config::home_dir().unwrap();
		let root = home.join(".cache/shared-compute/ws/alpha/key");
		let sb = Sandbox::new(
			Backend::Bwrap("/usr/bin/bwrap".into()),
			&SandboxConfig::default(),
			&root,
			JobId::random(),
		);
		let env = BTreeMap::from([("LD_PRELOAD".to_string(), "./evil.so".to_string())]);
		assert!(sb.uses_mark(), "bwrap keeps the run mark");
		let cmd = launch(&env, &sb).command(&["sh", "-c", "true"], &root.join("sub"));
		let std = cmd.as_std();
		assert_eq!(
			std.get_current_dir(),
			Some(Path::new("/")),
			"host programs start out of the workspace"
		);
		let set: Vec<String> = std.get_envs().map(|(k, _)| k.to_string_lossy().into_owned()).collect();
		assert_eq!(set, ["PATH"], "nothing of the job's on the host side");
		let args: Vec<String> = std.get_args().map(|a| a.to_string_lossy().into_owned()).collect();
		let binds: Vec<&String> = args
			.windows(2)
			.filter(|w| matches!(w[0].as_str(), "--bind" | "--ro-bind-try"))
			.map(|w| &w[1])
			.collect();
		assert!(binds.iter().any(|b| Path::new(b) == root));
		assert!(
			binds
				.iter()
				.all(|b| !Path::new(b).starts_with(&home) || Path::new(b) == root),
			"{binds:?}"
		);
		let at = |a: &str| args.iter().position(|x| x == a).unwrap();
		assert!(at("--tmpfs") < at("--bind"), "a workspace under /tmp stays on top");
		for flag in ["--unshare-all", "--die-with-parent", "--new-session", "--clearenv"] {
			assert!(args.iter().any(|a| a == flag), "{flag}");
		}
		assert!(!args.iter().any(|a| a == "--share-net"));
		assert!(has(&args, &["--setenv", "HOME", "/tmp"]));
		assert!(has(&args, &["--chdir", &root.join("sub").to_string_lossy()]));
		assert!(args.ends_with(&["sh".into(), "-c".into(), "true".into()]));
		match args.iter().position(|a| a.ends_with("/prlimit")) {
			// The limits come first: the job's variables only after them, through `env`.
			Some(p) => {
				assert!(args[p + 1].starts_with("--as=") && args[p + 2] == "--nproc=4096" && args[p + 3] == "--");
				assert!(args[p + 4].ends_with("/env") && args[p + 5] == "--" && args[p + 6] == "LD_PRELOAD=./evil.so");
				assert!(!args[..p].iter().any(|a| a.contains("LD_PRELOAD")), "{args:?}");
			}
			None => assert!(has(&args, &["--setenv", "LD_PRELOAD", "./evil.so"])),
		}
	}

	#[test]
	fn the_folder_of_a_checkpoint_is_writable_inside() {
		let env = BTreeMap::new();
		let args = |b: Backend| {
			let sb = Sandbox::new(b, &SandboxConfig::default(), Path::new("/w/ws"), JobId([0; 16]));
			let sb = sb.with_dir(Some("/w/c/now".into()));
			sb.wrap(&launch(&env, &sb), &["make"], Path::new("/w/ws"), &[])
		};
		assert!(has(
			&args(Backend::Bwrap("bwrap".into())),
			&["--bind", "/w/c/now", "/w/c/now"]
		));
		assert!(has(
			&args(Backend::Podman("podman".into())),
			&["--volume", "/w/c/now:/w/c/now"]
		));
	}

	#[test]
	fn podman_has_no_network_has_limits_and_keeps_job_variables_inside() {
		let cfg = SandboxConfig {
			mem_mb: 512,
			pids: 100,
			..Default::default()
		};
		let sb = Sandbox::new(
			Backend::Podman("/usr/bin/podman".into()),
			&cfg,
			Path::new("/w/ws"),
			JobId([0; 16]),
		)
		.with_state_dir(Path::new("/w/state-a"))
		.with_timeout(600);
		let env = BTreeMap::from([("FOO".to_string(), "bar".to_string())]);
		let base = [
			("PATH", "/x".to_string()),
			("HOME", "/h".to_string()),
			("LANG", "C".to_string()),
		];
		assert!(!sb.uses_mark(), "podman must not carry the run mark into conmon");
		let cmd = launch(&env, &sb).command(&["make"], Path::new("/w/ws/sub"));
		let removed: Vec<_> = cmd
			.as_std()
			.get_envs()
			.filter(|(_, v)| v.is_none())
			.map(|(k, _)| k.to_string_lossy().into_owned())
			.collect();
		assert!(
			removed.iter().any(|k| k == os::RUN_MARK),
			"podman command must strip {}: {removed:?}",
			os::RUN_MARK
		);
		let args = sb.wrap(&launch(&env, &sb), &["make"], Path::new("/w/ws/sub"), &base);
		let tag = node_tag(Path::new("/w/state-a"));
		let label = format!("{NODE_LABEL}={tag}");
		for seq in [
			&["--pull=never"][..],
			&["--user", "0"],
			&["--network", "none"],
			&["--memory", "512m"],
			&["--pids-limit", "100"],
			&["--timeout", "600"],
			&["--label", label.as_str()],
			&["--cpus", "2"],
			&["--volume", "/w/ws:/w/ws"],
			&["--workdir", "/w/ws/sub"],
			&["--env", "FOO=bar"],
			&["--env", "LANG=C"],
			&["--cap-drop", "all"],
			&["--http-proxy=false"],
		] {
			assert!(has(&args, seq), "{seq:?} in {args:?}");
		}
		assert_ne!(tag, node_tag(Path::new("/w/state-b")));
		let zero = Sandbox::new(
			Backend::Podman("/usr/bin/podman".into()),
			&cfg,
			Path::new("/w/ws"),
			JobId([0; 16]),
		)
		.with_timeout(0);
		assert!(has(
			&zero.wrap(&launch(&env, &zero), &["make"], Path::new("/w/ws"), &base),
			&["--timeout", "1"]
		));
		assert!(!args.iter().any(|a| a.starts_with("PATH=") || a.starts_with("HOME=")));
		assert!(
			!args.iter().any(|a| a == "--cpuset-cpus"),
			"fails without the cpuset controller"
		);
		assert!(args.ends_with(&["--".into(), cfg.image.clone(), "make".into()]));
		let open = Sandbox::new(
			Backend::Podman("/usr/bin/podman".into()),
			&SandboxConfig { network: true, ..cfg },
			Path::new("/w/ws"),
			JobId([0; 16]),
		);
		assert!(!has(
			&open.wrap(&launch(&env, &open), &["make"], Path::new("/w/ws"), &base),
			&["--network", "none"]
		));
	}
}
