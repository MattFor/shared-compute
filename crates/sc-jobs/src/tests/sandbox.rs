//! Sandboxed jobs. The refusals run everywhere; the real sandbox tests need bubblewrap or podman that works here
//! (probed the way the daemon probes it, podman with [`PODMAN_IMAGE`] already pulled) and print `skipped` without.

use super::*;
use sc_config::{SandboxBackend, SandboxConfig, SandboxMode};
use sc_proto::{CapState, Capability};
use std::os::unix::fs::MetadataExt;

/// The image of the podman tests. A test never pulls it: `podman pull docker.io/library/busybox:latest` once.
const PODMAN_IMAGE: &str = "docker.io/library/busybox:latest";

const BWRAP: SandboxBackend = SandboxBackend::Bwrap;
const PODMAN: SandboxBackend = SandboxBackend::Podman;

/// `[sandbox]` for the tests of `backend`.
fn sandbox_cfg(backend: SandboxBackend) -> SandboxConfig {
	let image = if backend == PODMAN {
		PODMAN_IMAGE.into()
	} else {
		SandboxConfig::default().image
	};
	SandboxConfig {
		backend,
		image,
		..Default::default()
	}
}

/// The sandboxes of `backend` that work here, as the daemon would advertise them; `None` (the test skips) without.
async fn probed(backend: SandboxBackend) -> Option<Vec<Capability>> {
	probed_with(sandbox_cfg(backend)).await
}

/// [`probed`] with a chosen `[sandbox]` config.
async fn probed_with(cfg: SandboxConfig) -> Option<Vec<Capability>> {
	let path = std::env::var("PATH").unwrap();
	let backend = cfg.backend;
	let image = cfg.image.clone();
	let caps = sc_caps::sandbox_caps(cfg, path.clone()).await;
	let (id, name) = if backend == PODMAN {
		("sandbox/podman", "podman")
	} else {
		("sandbox/bwrap", "bubblewrap")
	};
	if !caps.iter().any(|c| c.id == id && c.state == CapState::Ready) {
		if backend == PODMAN
			&& let Some(podman) = crate::run::which(&path, "podman")
			&& !std::process::Command::new(podman)
				.args(["image", "exists", "--", &image])
				.status()
				.is_ok_and(|s| s.success())
		{
			eprintln!("skipped: podman image {image} is not here, and a test never pulls one");
			return None;
		}
		eprintln!("skipped: {name} does not work here");
		return None;
	}
	Some(caps)
}

/// A home outside /tmp: the sandbox's /tmp is a fresh one, which would hide a marker there for the wrong reason.
fn home_outside_tmp() -> tempfile::TempDir {
	tempfile::tempdir_in(std::env::current_exe().unwrap().parent().unwrap()).unwrap()
}

/// An origin and an executor whose `backend` sandbox is probed for real.
async fn sandboxed(backend: SandboxBackend, mut beta: Config) -> Option<Net> {
	let caps = probed(backend).await?;
	beta.sandbox = SandboxConfig {
		backend,
		image: sandbox_cfg(backend).image,
		..beta.sandbox
	};
	let mut n = net_at(home_outside_tmp(), cfg("alpha", 0), beta, Arc::new(|_: &str| true));
	n.nodes[1].info.caps.extend(caps.clone());
	n.exec.set_caps(caps);
	Some(n)
}

fn sandboxed_req(n: &Net, shell: &str) -> RunRequest {
	RunRequest {
		sandbox: true,
		..n.req(shell)
	}
}

/// `podman ARGS` here, its stdout trimmed (empty when it fails).
fn podman(args: &[&str]) -> String {
	let out = std::process::Command::new("podman")
		.args(args)
		.stderr(std::process::Stdio::null())
		.output()
		.unwrap();
	String::from_utf8_lossy(&out.stdout).trim().into()
}

/// What a podman job left behind: its container, a process that names it (conmon), its root filesystem's mount.
fn podman_leftovers(job: JobId, merged: &str) -> Vec<String> {
	let name = format!("sc-{job}");
	let mut left = Vec::new();
	if !podman(&[
		"ps",
		"-a",
		"--external",
		"--filter",
		&format!("name=^{name}$"),
		"--format",
		"{{.Names}}",
	])
	.is_empty()
	{
		left.push("container".into());
	}
	let named = fs::read_dir("/proc")
		.unwrap()
		.flatten()
		.filter(|e| {
			fs::read(e.path().join("cmdline")).is_ok_and(|c| c.windows(name.len()).any(|w| w == name.as_bytes()))
		})
		.count();
	if named > 0 {
		left.push(format!("{named} processes"));
	}
	if !merged.is_empty() && podman(&["unshare", "cat", "/proc/self/mountinfo"]).contains(merged) {
		left.push("mount".into());
	}
	left
}

/// Host pids of live processes whose command line is exactly `words`.
fn pids_running(words: &[&str]) -> Vec<u32> {
	let want = words.join("\0") + "\0";
	fs::read_dir("/proc")
		.unwrap()
		.flatten()
		.filter_map(|e| e.file_name().to_str()?.parse::<u32>().ok())
		.filter(|p| fs::read(format!("/proc/{p}/cmdline")).is_ok_and(|c| c == want.as_bytes()) && alive(*p))
		.collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_sandboxed_job_sees_and_changes_only_its_workspace() {
	sees_and_changes_only_its_workspace(BWRAP).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_podman_job_sees_and_changes_only_its_workspace() {
	sees_and_changes_only_its_workspace(PODMAN).await;
}

async fn sees_and_changes_only_its_workspace(backend: SandboxBackend) {
	let Some(n) = sandboxed(backend, cfg("beta", 2)).await else {
		return;
	};
	let base = n.home.path();
	let (secret, outside) = (base.join("secret"), base.join("outside"));
	write(&secret, "marker", "top secret\n");
	write(&outside, "keep", "mine\n");
	write(&n.root, "in.txt", "input\n");
	write(&n.root, "out.txt", "old\n");
	let script = format!(
		"cat in.txt; echo written > out.txt; pwd; echo \"FOO=$FOO HOME=$HOME\"; \
		 cat {m} 2>/dev/null && echo LEAK; ls {s} >/dev/null 2>&1 && echo LISTED; \
		 touch {o}/new 2>/dev/null && echo WROTE; rm -f {o}/keep 2>/dev/null; \
		 test -e /proc/{pid} && echo SEES-HOST; echo procs=$(ls /proc | grep -c '^[0-9]'); \
		 grep -E '^(CapEff|NoNewPrivs):' /proc/self/status; \
		 ln -s {m} leak; ln -s {o} dlink; printf '[\"dlink/keep\"]' > .shared-compute-manifest; echo SANDBOX-OK",
		m = secret.join("marker").display(),
		s = secret.display(),
		o = outside.display(),
		pid = std::process::id(),
	);
	let mut req = sandboxed_req(&n, &script);
	req.env.insert("FOO".into(), "bar".into());
	let (r, evs) = n.run(req.clone()).await;
	r.unwrap_or_else(|e| panic!("{e:#}: {evs:?}"));
	let out = output(&evs, Stream::Stdout);
	let err = output(&evs, Stream::Stderr);
	assert!(out.starts_with("input\n") && out.contains("SANDBOX-OK"), "{out}\n{err}");
	assert_eq!(exit_code(&evs), Some(0), "{out}\n{err}");
	assert!(
		out.contains(&format!("{}\n", n.ws().display())),
		"the workspace at its own path: {out}"
	);
	// podman's HOME comes from the image.
	let home = if backend == BWRAP { " HOME=/tmp" } else { "" };
	assert!(out.contains(&format!("FOO=bar{home}")), "{out}");
	for bad in ["LEAK", "LISTED", "WROTE", "SEES-HOST"] {
		assert!(!out.contains(bad), "{bad}: {out}");
	}
	assert!(
		out.contains("CapEff:\t0000000000000000\nNoNewPrivs:\t1\n"),
		"no capabilities, no_new_privs: {out}"
	);
	let procs: u32 = out
		.split("procs=")
		.nth(1)
		.unwrap()
		.lines()
		.next()
		.unwrap()
		.parse()
		.unwrap();
	assert!(procs <= 8, "{procs} processes visible: {out}");
	assert_eq!(read(&n.root, "out.txt"), "written\n", "the workspace is writable");
	assert_eq!(read(&outside, "keep"), "mine\n");
	assert!(!outside.join("new").exists());
	// Planted links come back as links (refused: their targets are absolute), never as the marker's bytes.
	assert!(fs::read(n.root.join("leak")).map_or(true, |b| !b.starts_with(b"top secret")));
	// The next sync reads the forged record and deletes nothing through the link.
	req.shell = Some("echo again".into());
	let (r, evs) = n.run(req).await;
	r.unwrap_or_else(|e| panic!("{e:#}: {evs:?}"));
	assert_eq!(output(&evs, Stream::Stdout), "again\n");
	assert_eq!(read(&outside, "keep"), "mine\n", "the forged record reached outside");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_sandboxed_job_sees_no_home_socket_or_node_state() {
	sees_no_home_socket_or_node_state(BWRAP).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_podman_job_sees_no_home_socket_or_node_state() {
	sees_no_home_socket_or_node_state(PODMAN).await;
}

/// Everything beside the way to the workspace (the node's own folders, other workspaces, the home folder, other
/// users' homes), the user's runtime folder (D-Bus, podman's socket) and the Docker, podman and libvirt sockets: each
/// one that exists here must not exist inside.
async fn sees_no_home_socket_or_node_state(backend: SandboxBackend) {
	let Some(n) = sandboxed(backend, cfg("beta", 2)).await else {
		return;
	};
	write(&n.beta.config_dir, "identity.key", "key\n");
	write(&n.beta.state_dir, "inbox.jsonl", "mail\n");
	write(&n.beta.workspaces().join("gamma"), "key/file", "theirs\n");
	let ws = n.ws();
	let mut dirs: Vec<PathBuf> = ws
		.ancestors()
		.skip(1)
		.take_while(|a| a.starts_with(n.home.path().parent().unwrap()))
		.map(Path::to_path_buf)
		.collect();
	dirs.extend(sc_config::home_dir().ok());
	dirs.push("/home".into());
	let mut hidden: Vec<PathBuf> = dirs
		.iter()
		.flat_map(|d| fs::read_dir(d).into_iter().flatten().flatten().map(|e| e.path()))
		.filter(|p| !ws.starts_with(p))
		.collect();
	let runtime = std::env::var_os("XDG_RUNTIME_DIR").map(PathBuf::from);
	hidden.extend(
		runtime
			.iter()
			.flat_map(|r| ["", "bus", "podman/podman.sock", "libvirt/libvirt-sock", "docker.sock"].map(|s| r.join(s))),
	);
	hidden.extend(
		[
			"/run/docker.sock",
			"/var/run/docker.sock",
			"/run/podman/podman.sock",
			"/run/libvirt/libvirt-sock",
			"/var/run/libvirt/libvirt-sock",
		]
		.map(PathBuf::from),
	);
	hidden.retain(|p| p.symlink_metadata().is_ok() && !p.to_string_lossy().contains('\n'));
	let sockets: Vec<_> = hidden.iter().filter(|p| p.to_string_lossy().contains("sock")).collect();
	eprintln!(
		"{backend:?}: {} paths here, sockets among them: {sockets:?}",
		hidden.len()
	);
	let list: String = hidden.iter().map(|p| format!("{}\n", p.display())).collect();
	write(&n.root, "hidden.txt", &list);
	let script = "while IFS= read -r p; do if [ -e \"$p\" ] || [ -L \"$p\" ]; then echo \"SEEN $p\"; fi; done \
		 < hidden.txt; echo CHECKED";
	let (r, evs) = n.run(sandboxed_req(&n, script)).await;
	r.unwrap_or_else(|e| panic!("{e:#}: {evs:?}"));
	assert_eq!(
		output(&evs, Stream::Stdout),
		"CHECKED\n",
		"{}",
		output(&evs, Stream::Stderr)
	);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_sandboxed_job_reports_its_exit_code() {
	reports_its_exit_code(BWRAP).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_podman_job_reports_its_exit_code() {
	reports_its_exit_code(PODMAN).await;
}

async fn reports_its_exit_code(backend: SandboxBackend) {
	let Some(n) = sandboxed(backend, cfg("beta", 2)).await else {
		return;
	};
	let (r, evs) = n.run(sandboxed_req(&n, "echo out; echo err >&2; exit 7")).await;
	r.unwrap_or_else(|e| panic!("{e:#}: {evs:?}"));
	assert_eq!(exit_code(&evs), Some(7), "{evs:?}");
	assert_eq!(output(&evs, Stream::Stdout), "out\n");
	assert!(output(&evs, Stream::Stderr).contains("err\n"));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_sandboxed_job_over_its_memory_cap_fails() {
	over_its_memory_cap_fails(BWRAP).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_podman_job_over_its_memory_cap_is_killed() {
	over_its_memory_cap_fails(PODMAN).await;
}

/// A 32 MB cap against a shell string doubled to 256 MB: bubblewrap's `prlimit --as` fails the allocation, podman's
/// cgroup kills the job (137: SIGKILL from the OOM killer).
async fn over_its_memory_cap_fails(backend: SandboxBackend) {
	let path = std::env::var("PATH").unwrap();
	let bound = |p: &str| {
		crate::run::which(&path, p).is_some_and(|p| SandboxConfig::default().ro_binds.iter().any(|b| p.starts_with(b)))
	};
	if backend == BWRAP && !(bound("prlimit") && bound("env")) {
		eprintln!("skipped: no prlimit and env on a bound path, so bubblewrap jobs run uncapped");
		return;
	}
	let mut beta = cfg("beta", 2);
	beta.sandbox.mem_mb = 32;
	let Some(n) = sandboxed(backend, beta).await else {
		return;
	};
	let script = "x=a; i=0; while [ $i -lt 28 ]; do x=$x$x; i=$((i+1)); done; echo ALLOCATED ${#x}";
	let (r, evs) = n.run(sandboxed_req(&n, script)).await;
	r.unwrap_or_else(|e| panic!("{e:#}: {evs:?}"));
	let out = output(&evs, Stream::Stdout);
	assert!(!out.contains("ALLOCATED"), "{out}");
	let code = exit_code(&evs);
	if backend == PODMAN {
		assert_eq!(code, Some(137), "{evs:?}");
	} else if code == Some(0) || code.is_none() {
		panic!("bubblewrap: {code:?}, {evs:?}");
	}
}

#[tokio::test(flavor = "multi_thread")]
async fn a_sandboxed_job_has_no_network_unless_allowed() {
	if crate::run::which(&std::env::var("PATH").unwrap(), "bash").is_none() {
		eprintln!("skipped: no bash for /dev/tcp");
		return;
	}
	for network in [false, true] {
		let mut beta = cfg("beta", 2);
		beta.sandbox.network = network;
		let Some(n) = sandboxed(BWRAP, beta).await else {
			return;
		};
		let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
		let port = l.local_addr().unwrap().port();
		let script =
			format!("bash -c 'exec 3<>/dev/tcp/127.0.0.1/{port}' 2>/dev/null && echo CONNECTED; echo NET-DONE");
		let (r, evs) = n.run(sandboxed_req(&n, &script)).await;
		r.unwrap_or_else(|e| panic!("{e:#}: {evs:?}"));
		let out = output(&evs, Stream::Stdout);
		assert!(out.contains("NET-DONE"), "{out}");
		assert_eq!(out.contains("CONNECTED"), network, "network = {network}: {out}");
	}
}

/// podman's loopback is the container's own, so the test counts network interfaces instead of dialling one here.
/// With the network on, a listener on this machine's loopback stays out of reach: through the address podman gives
/// this machine (`host.containers.internal`) and slirp4netns' gateway alike.
#[tokio::test(flavor = "multi_thread")]
async fn a_podman_job_has_no_network_unless_allowed() {
	for network in [false, true] {
		let mut beta = cfg("beta", 2);
		beta.sandbox.network = network;
		let Some(n) = sandboxed(PODMAN, beta).await else {
			return;
		};
		let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
		l.set_nonblocking(true).unwrap();
		let port = l.local_addr().unwrap().port();
		let script = format!(
			"echo ifaces=$(grep -c : /proc/net/dev); for h in host.containers.internal 10.0.2.2; do \
			 nc -w 2 $h {port} </dev/null >/dev/null 2>&1 && echo REACHED $h; done; true"
		);
		let (r, evs) = n.run(sandboxed_req(&n, &script)).await;
		r.unwrap_or_else(|e| panic!("{e:#}: {evs:?}"));
		let out = output(&evs, Stream::Stdout);
		let ifaces: u32 = out
			.lines()
			.next()
			.unwrap()
			.trim_start_matches("ifaces=")
			.parse()
			.unwrap();
		assert_eq!(ifaces > 1, network, "network = {network}: {out}");
		assert!(!out.contains("REACHED"), "network = {network}: {out}");
		assert!(
			l.accept().is_err(),
			"network = {network}: this machine's loopback answered"
		);
	}
}

#[tokio::test(flavor = "multi_thread")]
async fn a_sandboxed_job_dies_with_its_whole_tree() {
	dies_with_its_whole_tree(BWRAP).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_podman_job_dies_with_its_whole_tree() {
	dies_with_its_whole_tree(PODMAN).await;
}

/// A cancel, a timeout and a lost origin each end the whole tree; with podman also the container, its conmon and its
/// mount.
async fn dies_with_its_whole_tree(backend: SandboxBackend) {
	let Some(n) = sandboxed(backend, cfg("beta", 2)).await else {
		return;
	};
	for (i, end) in ["cancelled", "timed out", "orphaned"].into_iter().enumerate() {
		// A sleep no other test (the other backend's in this process included) starts.
		let s = format!("{}{}{i}", std::process::id(), u8::from(backend == PODMAN));
		let mut req = sandboxed_req(&n, &format!("sleep {s} & wait"));
		if end == "timed out" {
			req.timeout_s = Some(3);
		}
		let (h, mut rx) = n.start(req);
		let job = loop {
			if let JobEvent::Placed { job, .. } = rx.recv().await.expect("events ended") {
				break job;
			}
		};
		eventually("the sandboxed sleep", || !pids_running(&["sleep", &s]).is_empty()).await;
		let merged = if backend == PODMAN {
			let name = format!("sc-{job}");
			// Neither the podman client nor conmon may carry SHARED_COMPUTE_RUN (killing conmon breaks podman rm).
			let needle = format!("{}=", sc_config::os::RUN_MARK);
			let mut monitors = 0;
			for e in fs::read_dir("/proc").unwrap().flatten() {
				if fs::read(e.path().join("cmdline")).is_ok_and(|c| c.windows(name.len()).any(|w| w == name.as_bytes()))
				{
					monitors += 1;
					if let Ok(env) = fs::read(e.path().join("environ")) {
						assert!(
							!env.split(|&b| b == 0).any(|entry| entry.starts_with(needle.as_bytes())),
							"process {:?} for {name} carries {}",
							e.file_name(),
							sc_config::os::RUN_MARK
						);
					}
				}
			}
			assert!(monitors > 0, "expected conmon for {name}");
			let m = podman(&["inspect", "--format", "{{.GraphDriver.Data.MergedDir}}", &name]);
			assert!(
				podman_leftovers(job, &m).contains(&"mount".to_string()),
				"{m} is not mounted"
			);
			m
		} else {
			String::new()
		};
		match end {
			"cancelled" => assert!(n.origin.cancel(job)),
			"orphaned" => n.beta_sees_alpha.store(false, std::sync::atomic::Ordering::SeqCst),
			_ => {}
		}
		if end == "orphaned" {
			h.abort();
		} else {
			let err = h.await.unwrap().unwrap_err().to_string();
			assert!(err.contains(end), "{err}");
		}
		eventually(&format!("the {end} tree to die"), || {
			pids_running(&["sleep", &s]).is_empty()
		})
		.await;
		eventually("the executor to forget the job", || n.exec.running().is_empty()).await;
		if backend == PODMAN {
			eventually(&format!("the {end} container to go"), || {
				podman_leftovers(job, &merged).is_empty()
			})
			.await;
		}
	}
}

#[tokio::test(flavor = "multi_thread")]
async fn always_sandboxes_jobs_nobody_flagged() {
	for backend in [BWRAP, PODMAN] {
		let mut beta = cfg("beta", 2);
		beta.jobs.sandbox = SandboxMode::Always;
		let Some(n) = sandboxed(backend, beta).await else {
			continue;
		};
		let pid = std::process::id();
		let (r, evs) = n.run(n.req(&format!("test -e /proc/{pid} || echo ISOLATED"))).await;
		r.unwrap_or_else(|e| panic!("{backend:?}: {e:#}: {evs:?}"));
		assert_eq!(output(&evs, Stream::Stdout), "ISOLATED\n", "{backend:?}");
	}
}

#[tokio::test(flavor = "multi_thread")]
async fn a_podman_job_keeps_its_limits_and_writes_files_its_daemon_owns() {
	let mut beta = cfg("beta", 2);
	beta.sandbox.mem_mb = 256;
	beta.sandbox.pids = 64;
	let Some(n) = sandboxed(PODMAN, beta).await else {
		return;
	};
	let script = "cat /sys/fs/cgroup/memory.max /sys/fs/cgroup/pids.max /sys/fs/cgroup/cpu.max; \
		 grep Cpus_allowed_list /proc/self/status; echo made > made.txt; mkdir sub; echo deep > sub/deep.txt";
	let mut req = sandboxed_req(&n, script);
	req.outputs = vec!["made.txt".into(), "sub/*".into()];
	let (r, evs) = n.run(req).await;
	r.unwrap_or_else(|e| panic!("{e:#}: {evs:?}"));
	let out = output(&evs, Stream::Stdout);
	let lines: Vec<&str> = out.lines().collect();
	assert_eq!(exit_code(&evs), Some(0), "{out}{}", output(&evs, Stream::Stderr));
	assert_eq!(lines[..2], [(256u64 << 20).to_string().as_str(), "64"], "{out}");
	assert!(lines[2].starts_with("100000 "), "one CPU (cpus_per_job): {out}");
	if crate::run::which(&std::env::var("PATH").unwrap(), "taskset").is_some() {
		assert!(
			!lines[3].contains(['-', ',']),
			"the CPU taskset gives its client: {out}"
		);
	}
	let me = fs::metadata(n.home.path()).unwrap().uid();
	for f in ["made.txt", "sub", "sub/deep.txt"] {
		assert_eq!(fs::metadata(n.ws().join(f)).unwrap().uid(), me, "{f} in the workspace");
	}
	assert_eq!(fs::metadata(n.ws()).unwrap().uid(), me, "the workspace itself");
	assert_eq!(read(&n.root, "sub/deep.txt"), "deep\n", "brought back");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_podman_job_fails_with_a_missing_image_and_never_pulls() {
	let Some(caps) = probed(PODMAN).await else { return };
	let missing = "localhost/sc-missing-image-test:never";
	// The probe lists podman down when [sandbox] image is not pulled locally, saying what to pull.
	let path = std::env::var("PATH").unwrap();
	let missing_cfg = SandboxConfig {
		backend: PODMAN,
		image: missing.into(),
		..Default::default()
	};
	let down = sc_caps::sandbox_caps(missing_cfg.clone(), path).await;
	assert!(
		down.iter().any(|c| c.id == "sandbox/podman"
			&& c.state == CapState::Down
			&& c.description.contains(&format!("podman pull {missing}"))),
		"probe must list podman down without its image: {down:?}"
	);
	// If the image vanished after the last probe, the job still never pulls and fails with one clear line.
	let mut beta = cfg("beta", 2);
	beta.sandbox = missing_cfg;
	let mut n = net_at(home_outside_tmp(), cfg("alpha", 0), beta, Arc::new(|_: &str| true));
	n.nodes[1].info.caps.extend(caps.clone());
	n.exec.set_caps(caps);
	let (r, _evs) = n.run(sandboxed_req(&n, "echo should-not-run")).await;
	let err = format!("{:#}", r.expect_err("missing image must fail"));
	assert!(!err.contains('\n'), "one line: {err:?}");
	assert!(
		err.contains(missing) && err.contains("podman pull") && err.contains("beta"),
		"{err}"
	);
	assert!(
		!std::process::Command::new("podman")
			.args(["image", "exists", "--", missing])
			.status()
			.is_ok_and(|s| s.success()),
		"must never pull"
	);
}

/// Removes a temporary podman image when dropped, even on panic.
struct TempImage(String);

impl Drop for TempImage {
	fn drop(&mut self) {
		let _ = std::process::Command::new("podman")
			.args(["rmi", "-f", &self.0])
			.stdout(std::process::Stdio::null())
			.stderr(std::process::Stdio::null())
			.status();
	}
}

#[tokio::test(flavor = "multi_thread")]
async fn a_podman_job_writes_the_workspace_with_a_non_root_image() {
	if probed(PODMAN).await.is_none() {
		return;
	}
	let img = format!("localhost/sc-nonroot-test-{}:latest", std::process::id());
	let cid = podman(&["create", PODMAN_IMAGE, "true"]);
	assert!(!cid.is_empty(), "podman create failed");
	let committed = std::process::Command::new("podman")
		.args(["commit", "-q", "--change", "USER 1000:1000", &cid, &img])
		.stdout(std::process::Stdio::null())
		.status()
		.unwrap();
	let _ = podman(&["rm", "-f", &cid]);
	assert!(committed.success(), "podman commit failed");
	let _cleanup = TempImage(img.clone());
	assert_eq!(
		podman(&["inspect", "--format", "{{.Config.User}}", &img]),
		"1000:1000",
		"test image must set a non-root default USER"
	);

	let mut beta = cfg("beta", 2);
	beta.sandbox = SandboxConfig {
		backend: PODMAN,
		image: img,
		..Default::default()
	};
	let caps = probed_with(beta.sandbox.clone())
		.await
		.expect("non-root image should probe as ready");
	let mut n = net_at(home_outside_tmp(), cfg("alpha", 0), beta, Arc::new(|_: &str| true));
	n.nodes[1].info.caps.extend(caps.clone());
	n.exec.set_caps(caps);

	let script = "id -u; id -g; echo ok > made.txt; mkdir sub; echo deep > sub/nested.txt";
	let mut req = sandboxed_req(&n, script);
	req.outputs = vec!["made.txt".into(), "sub/*".into()];
	let (r, evs) = n.run(req).await;
	r.unwrap_or_else(|e| panic!("{e:#}: {evs:?}"));
	let out = output(&evs, Stream::Stdout);
	assert_eq!(exit_code(&evs), Some(0), "{out}\n{}", output(&evs, Stream::Stderr));
	assert_eq!(out, "0\n0\n", "{out}");
	let me = fs::metadata(n.home.path()).unwrap();
	for f in ["made.txt", "sub", "sub/nested.txt"] {
		let m = fs::metadata(n.ws().join(f)).unwrap();
		assert_eq!((m.uid(), m.gid()), (me.uid(), me.gid()), "{f} ownership");
	}
	assert_eq!(read(&n.root, "made.txt"), "ok\n");
	assert_eq!(read(&n.root, "sub/nested.txt"), "deep\n");
}

/// Removes a podman container when dropped, so a failed test never leaks one.
struct RemoveContainer(String);

impl Drop for RemoveContainer {
	fn drop(&mut self) {
		let _ = std::process::Command::new("podman")
			.args(["rm", "--force", "--ignore", "--time", "0", &self.0])
			.stdout(std::process::Stdio::null())
			.stderr(std::process::Stdio::null())
			.status();
	}
}

#[tokio::test(flavor = "multi_thread")]
async fn a_podman_container_stops_at_its_timeout_even_if_its_client_dies() {
	if probed(PODMAN).await.is_none() {
		return;
	}
	let path = std::env::var("PATH").unwrap();
	let prog = crate::run::which(&path, "podman").unwrap();
	let home = home_outside_tmp();
	let ws = home.path().join("ws");
	fs::create_dir_all(&ws).unwrap();
	let job = JobId::random();
	let name = format!("sc-{job}");
	let _rm = RemoveContainer(name.clone());
	let sb = crate::sandbox::Sandbox::new(crate::sandbox::Backend::Podman(prog), &sandbox_cfg(PODMAN), &ws, job)
		.with_timeout(2);
	let env = std::collections::BTreeMap::new();
	let launch = crate::run::Launch {
		path_env: &path,
		nice: 10,
		cpus: None,
		jobs: 1,
		mem_mb: None,
		env: &env,
		sandbox: Some(&sb),
		shell: Default::default(),
	};
	let mut child = launch.command(&["sleep", "60"], &ws).spawn().unwrap();
	let pid = child.id().unwrap();
	eventually("the container to start", || {
		!podman(&["ps", "--filter", &format!("name=^{name}$"), "--format", "{{.Names}}"]).is_empty()
	})
	.await;
	// Simulate daemon death (kill -9 on the podman client): conmon enforces --timeout on its own.
	sc_config::os::kill_tree(pid);
	let _ = child.wait().await;
	let start = Instant::now();
	while !podman_leftovers(job, "").is_empty() {
		assert!(
			start.elapsed() < Duration::from_secs(10),
			"container {name} outlived its 2 s --timeout: {:?}",
			podman_leftovers(job, "")
		);
		tokio::time::sleep(Duration::from_millis(100)).await;
	}
}

#[tokio::test(flavor = "multi_thread")]
async fn startup_cleanup_removes_only_this_nodes_leftover_containers() {
	if probed(PODMAN).await.is_none() {
		return;
	}
	let path = std::env::var("PATH").unwrap();
	let prog = crate::run::which(&path, "podman").unwrap();
	let home_a = home_outside_tmp();
	let home_b = home_outside_tmp();
	let paths_a = Paths::from_home(home_a.path());
	let paths_b = Paths::from_home(home_b.path());
	paths_a.ensure().unwrap();
	paths_b.ensure().unwrap();
	let ws_a = home_a.path().join("ws");
	let ws_b = home_b.path().join("ws");
	fs::create_dir_all(&ws_a).unwrap();
	fs::create_dir_all(&ws_b).unwrap();

	let (job_a, job_b) = (JobId::random(), JobId::random());
	let (name_a, name_b) = (format!("sc-{job_a}"), format!("sc-{job_b}"));
	let _rm_a = RemoveContainer(name_a.clone());
	let _rm_b = RemoveContainer(name_b.clone());

	let sb_a = crate::sandbox::Sandbox::new(
		crate::sandbox::Backend::Podman(prog.clone()),
		&sandbox_cfg(PODMAN),
		&ws_a,
		job_a,
	)
	.with_node("beta")
	.with_state_dir(&paths_a.state_dir)
	.with_timeout(60);
	let sb_b = crate::sandbox::Sandbox::new(
		crate::sandbox::Backend::Podman(prog),
		&sandbox_cfg(PODMAN),
		&ws_b,
		job_b,
	)
	.with_node("beta")
	.with_state_dir(&paths_b.state_dir)
	.with_timeout(60);

	let env = std::collections::BTreeMap::new();
	let make_launch = |sb| crate::run::Launch {
		path_env: &path,
		nice: 10,
		cpus: None,
		jobs: 1,
		mem_mb: None,
		env: &env,
		sandbox: Some(sb),
		shell: Default::default(),
	};
	let mut child_a = make_launch(&sb_a).command(&["sleep", "60"], &ws_a).spawn().unwrap();
	let mut child_b = make_launch(&sb_b).command(&["sleep", "60"], &ws_b).spawn().unwrap();
	let (pid_a, pid_b) = (child_a.id().unwrap(), child_b.id().unwrap());
	let running =
		|name: &str| !podman(&["ps", "--filter", &format!("name=^{name}$"), "--format", "{{.Names}}"]).is_empty();
	eventually("both containers to start", || running(&name_a) && running(&name_b)).await;

	// Kill node A's client (simulating a daemon crash); its container keeps running.
	sc_config::os::kill_tree(pid_a);
	let _ = child_a.wait().await;
	assert!(running(&name_a), "container A should outlive its client until cleanup");

	// Node A restarts: startup cleanup removes A's container and leaves B's running.
	assert_eq!(crate::cleanup_leftover_containers(&paths_a, &path).await, 1);
	eventually("node A's container to go", || podman_leftovers(job_a, "").is_empty()).await;
	assert!(running(&name_b), "node B's container must stay running");

	// Clean up node B the same way.
	sc_config::os::kill_tree(pid_b);
	let _ = child_b.wait().await;
	assert_eq!(crate::cleanup_leftover_containers(&paths_b, &path).await, 1);
	eventually("node B's container to go", || podman_leftovers(job_b, "").is_empty()).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_bwrap_job_runs_and_dies_in_its_own_cgroup_when_delegated() {
	let path = std::env::var("PATH").unwrap();
	let Some(cg) = sc_config::os::probe_cgroup_kill(&path) else {
		eprintln!("skipped: delegated cgroup v2 kills are not available here");
		return;
	};
	let Some(n) = sandboxed(BWRAP, cfg("beta", 2)).await else {
		return;
	};
	n.exec.set_cgroup_kill(Some(cg));
	let mut req = sandboxed_req(&n, "echo ok > out.txt; echo BWRAP-CG");
	req.outputs = vec!["out.txt".into()];
	let (r, evs) = n.run(req).await;
	r.unwrap_or_else(|e| panic!("{e:#}: {evs:?}"));
	assert_eq!(output(&evs, Stream::Stdout), "BWRAP-CG\n");
	assert_eq!(read(&n.root, "out.txt"), "ok\n");

	let s = format!("{}99", std::process::id());
	let (h, mut rx) = n.start(sandboxed_req(&n, &format!("sleep {s} & wait")));
	let job = loop {
		if let JobEvent::Placed { job, .. } = rx.recv().await.expect("events ended") {
			break job;
		}
	};
	eventually("bwrap sleep in cgroup", || !pids_running(&["sleep", &s]).is_empty()).await;
	assert!(n.origin.cancel(job));
	let err = h.await.unwrap().unwrap_err().to_string();
	assert!(err.contains("cancelled"), "{err}");
	eventually("bwrap sleep in cgroup to die", || {
		pids_running(&["sleep", &s]).is_empty()
	})
	.await;
}

#[tokio::test(flavor = "multi_thread")]
async fn sandboxed_jobs_are_refused_without_a_sandbox() {
	let home = tempfile::tempdir().unwrap();
	// A `bwrap` on PATH, so this runs without bubblewrap installed: the probed capability decides.
	let bin = home.path().join("bin");
	write(&bin, "bwrap", "#!/bin/sh\n");
	fs::set_permissions(bin.join("bwrap"), std::os::unix::fs::PermissionsExt::from_mode(0o755)).unwrap();
	let path = format!("{}:{}", bin.display(), std::env::var("PATH").unwrap());
	let exec = |c: Config| {
		let (tx, _) = mpsc::channel(8);
		Executor::new(
			Arc::new(c),
			Paths::from_home(home.path()),
			path.clone(),
			Arc::new(|_| true),
			tx,
		)
	};
	let bwrap = Capability {
		id: "sandbox/bwrap".into(),
		state: CapState::Ready,
		..Default::default()
	};
	let flagged = JobSpec {
		sandbox: true,
		..spec(vec![])
	};
	let plain = spec(vec![]);

	assert!(
		exec(cfg("beta", 2))
			.check("alpha", &flagged, std::slice::from_ref(&bwrap))
			.is_ok()
	);
	let none = exec(cfg("beta", 2)).check("alpha", &flagged, &[]).unwrap_err().why;
	assert!(none.contains("no working sandbox"), "{none}");
	let down = Capability {
		state: CapState::Down,
		..bwrap.clone()
	};
	assert!(exec(cfg("beta", 2)).check("alpha", &flagged, &[down]).is_err());
	let no_image = Capability {
		id: "sandbox/podman".into(),
		description: "podman image x is missing: run 'podman pull x' on this node".into(),
		state: CapState::Down,
		..Default::default()
	};
	let why = exec(cfg("beta", 2))
		.check("alpha", &flagged, &[no_image])
		.unwrap_err()
		.why;
	assert!(
		why.ends_with("so no sandboxed jobs: podman image x is missing: run 'podman pull x' on this node"),
		"{why}"
	);
	assert!(
		exec(cfg("beta", 2)).check("alpha", &plain, &[]).is_ok(),
		"unflagged jobs need none"
	);

	let mut off = cfg("beta", 2);
	off.sandbox.backend = SandboxBackend::None;
	let err = exec(off)
		.check("alpha", &flagged, std::slice::from_ref(&bwrap))
		.unwrap_err()
		.why;
	assert!(err.contains("backend = \"none\""), "{err}");
	let mut podman_only = cfg("beta", 2);
	podman_only.sandbox.backend = SandboxBackend::Podman;
	assert!(
		exec(podman_only)
			.check("alpha", &flagged, std::slice::from_ref(&bwrap))
			.is_err()
	);

	let mut always = cfg("beta", 2);
	always.jobs.sandbox = SandboxMode::Always;
	assert!(
		exec(always).check("alpha", &plain, &[]).is_err(),
		"always: every job needs one"
	);
	let mut never = cfg("beta", 2);
	never.jobs.sandbox = SandboxMode::Never;
	let e = exec(never).check("alpha", &flagged, &[]).unwrap_err().why;
	assert!(
		e.contains("never runs sandboxed jobs"),
		"never: a flagged job is refused, not run plainly: {e}"
	);

	// Runners: only a sandbox_ok one, and never one that pastes {cmd} into a shell here.
	let vm = |ok: bool, run: &str| {
		let mut c = cfg("beta", 2);
		c.capabilities.push(CapabilityConfig {
			id: "vm/test".into(),
			sandbox_ok: ok,
			runner: Some(RunnerConfig {
				run: run.into(),
				..Default::default()
			}),
			..Default::default()
		});
		c
	};
	let in_vm = JobSpec {
		needs: vec!["vm/test".into()],
		..flagged.clone()
	};
	let caps = |c: &Config| c.capabilities.iter().map(declared).collect::<Vec<_>>();
	let c = vm(false, "vm-run {cmd_sh}");
	let err = exec(c.clone()).check("alpha", &in_vm, &caps(&c)).unwrap_err().why;
	assert!(err.contains("not sandbox_ok"), "{err}");
	let c = vm(true, "vm-run {cmd_sh}");
	assert!(exec(c.clone()).check("alpha", &in_vm, &caps(&c)).is_ok());
	let c = vm(true, "vm-run sh -c '{cmd}'");
	let err = exec(c.clone()).check("alpha", &in_vm, &caps(&c)).unwrap_err().why;
	assert!(err.contains("{cmd}"), "{err}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_sandbox_ok_runner_gets_no_job_variables_on_this_machine() {
	let mut beta = cfg("beta", 2);
	beta.jobs.sandbox = SandboxMode::Always;
	beta.capabilities.push(CapabilityConfig {
		id: "vm/test".into(),
		sandbox_ok: true,
		runner: Some(RunnerConfig {
			run: "echo \"stage FOO=$FOO\"; sh -c {cmd_sh}".into(),
			..Default::default()
		}),
		..Default::default()
	});
	let n = net(cfg("alpha", 0), beta);
	let mut req = n.req("echo ran");
	req.needs = vec!["vm/test".into()];
	req.env.insert("FOO".into(), "bar".into());
	let (r, evs) = n.run(req).await;
	r.unwrap_or_else(|e| panic!("{e:#}: {evs:?}"));
	assert_eq!(output(&evs, Stream::Stdout), "stage FOO=\nran\n");
}
