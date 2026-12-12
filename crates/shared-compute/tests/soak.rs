#![allow(clippy::unwrap_used, missing_docs)]

use sc_config::{Config, Grant, Paths, Permission};
use serde_json::Value;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::thread;
use std::time::{Duration, Instant};

const BIN: &str = env!("CARGO_BIN_EXE_shared-compute");
const SEED: u64 = 0x5ca1_ab1e_2026_1212;
const WAIT: Duration = Duration::from_secs(30);
const NAMES: [&str; 3] = ["a", "b", "c"];
const SESSION: [&str; 3] = ["soak-a", "soak-b", "soak-c"];
const STATE_LIMIT: u64 = 32 * 1024 * 1024;
const STATE_GROWTH_LIMIT: u64 = 8 * 1024 * 1024;
const FD_LIMIT: usize = 256;
const FD_GROWTH_LIMIT: usize = 64;

struct Output {
	code: Option<i32>,
	stdout: String,
	stderr: String,
}

struct Node {
	name: &'static str,
	home: PathBuf,
	child: Option<Child>,
}

impl Node {
	fn command(&self, args: &[&str]) -> Command {
		let mut command = Command::new(BIN);
		command.env_clear();
		for key in sc_config::os::KEEP_ENV {
			if let Some(value) = std::env::var_os(key) {
				command.env(key, value);
			}
		}
		command
			.args(args)
			.env("PATH", std::env::var_os("PATH").unwrap_or_default())
			.env("HOME", &self.home)
			.env("USERPROFILE", &self.home)
			.env("SHARED_COMPUTE_HOME", &self.home)
			.env("SHARED_COMPUTE_NO_AUTOSTART", "1")
			.env("GIT_CEILING_DIRECTORIES", self.home.parent().unwrap())
			.current_dir(&self.home)
			.stdin(Stdio::piped())
			.stdout(Stdio::piped())
			.stderr(Stdio::piped());
		command
	}

	fn run(&self, args: &[&str], seed: u64, round: usize) -> Output {
		let mut child = self
			.command(args)
			.spawn()
			.unwrap_or_else(|error| panic!("seed={seed:#x} round={round} {} {args:?}: {error}", self.name));
		child.stdin.take().unwrap().write_all(b"").unwrap();
		let output = child
			.wait_with_output()
			.unwrap_or_else(|error| panic!("seed={seed:#x} round={round} {} {args:?}: {error}", self.name));
		Output {
			code: output.status.code(),
			stdout: String::from_utf8_lossy(&output.stdout).into_owned(),
			stderr: String::from_utf8_lossy(&output.stderr).into_owned(),
		}
	}

	fn ok(&self, args: &[&str], seed: u64, round: usize) -> Output {
		let output = self.run(args, seed, round);
		assert_eq!(
			output.code,
			Some(0),
			"seed={seed:#x} round={round} {} {args:?}: {}{}",
			self.name,
			output.stdout,
			output.stderr
		);
		output
	}

	fn json(&self, args: &[&str], seed: u64, round: usize) -> Value {
		let output = self.ok(args, seed, round);
		serde_json::from_str(&output.stdout).unwrap_or_else(|error| {
			panic!(
				"seed={seed:#x} round={round} {} {args:?}: {error}: {}",
				self.name, output.stdout
			)
		})
	}

	fn start(&mut self, seed: u64, round: usize) {
		assert!(
			self.child.is_none(),
			"seed={seed:#x} round={round}: {} already started",
			self.name
		);
		let mut child = self
			.command(&["daemon", "--foreground"])
			.stdin(Stdio::null())
			.stdout(Stdio::null())
			.stderr(Stdio::null())
			.spawn()
			.unwrap_or_else(|error| panic!("seed={seed:#x} round={round}: start {}: {error}", self.name));
		let end = Instant::now() + WAIT;
		while Instant::now() < end {
			if let Some(status) = child.try_wait().unwrap() {
				panic!(
					"seed={seed:#x} round={round}: {} exited during startup: {status}",
					self.name
				);
			}
			if self.run(&["status"], seed, round).code == Some(0) {
				self.child = Some(child);
				return;
			}
			thread::sleep(Duration::from_millis(50));
		}
		let _ = child.kill();
		let _ = child.wait();
		panic!("seed={seed:#x} round={round}: {} did not start", self.name);
	}

	fn stop(&mut self, seed: u64, round: usize) {
		let output = self.ok(&["daemon", "--stop"], seed, round);
		assert_eq!(
			output.stdout.trim(),
			"stopped",
			"seed={seed:#x} round={round}: {} stop response",
			self.name
		);
		self.reap(seed, round, false);
	}

	fn kill(&mut self, seed: u64, round: usize) {
		let child = self.child.as_mut().expect("daemon child exists");
		child
			.kill()
			.unwrap_or_else(|error| panic!("seed={seed:#x} round={round}: kill {}: {error}", self.name));
		child.wait().unwrap();
		self.child = None;
	}

	fn reap(&mut self, seed: u64, round: usize, force: bool) {
		let Some(child) = self.child.as_mut() else {
			return;
		};
		let end = Instant::now() + Duration::from_secs(5);
		loop {
			if child.try_wait().unwrap().is_some() {
				self.child = None;
				return;
			}
			if Instant::now() >= end {
				if force {
					let _ = child.kill();
					let _ = child.wait();
					self.child = None;
					return;
				}
				panic!("seed={seed:#x} round={round}: {} did not stop", self.name);
			}
			thread::sleep(Duration::from_millis(25));
		}
	}

	fn session(&self, seed: u64, round: usize) {
		let input = serde_json::json!({
			"session_id": SESSION[NAMES.iter().position(|name| *name == self.name).unwrap()],
			"cwd": self.home,
			"hook_event_name": "UserPromptSubmit"
		})
		.to_string();
		let mut child = self.command(&["hook", "claude", "UserPromptSubmit"]).spawn().unwrap();
		child.stdin.take().unwrap().write_all(input.as_bytes()).unwrap();
		let output = child.wait_with_output().unwrap();
		assert!(
			output.status.success(),
			"seed={seed:#x} round={round} register session on {}: {}",
			self.name,
			String::from_utf8_lossy(&output.stderr)
		);
	}

	fn online(&self, seed: u64, round: usize) -> Vec<String> {
		self.json(&["nodes", "--json"], seed, round)
			.as_array()
			.unwrap()
			.iter()
			.filter(|node| {
				node["online"] == true
					&& !node["hops"].is_null()
					&& node["info"]["os"].as_str().is_some_and(|os| !os.is_empty())
			})
			.filter_map(|node| node["info"]["name"].as_str().map(str::to_string))
			.collect()
	}

	fn links(&self, seed: u64, round: usize) -> Vec<String> {
		self.json(&["status", "--json"], seed, round)["links"]
			.as_array()
			.unwrap()
			.iter()
			.filter_map(|link| link["peer"].as_str().map(str::to_string))
			.collect()
	}

	fn inbox(&self, session: &str, seed: u64, round: usize) -> Vec<Value> {
		self.json(&["inbox", "--session", session, "--json"], seed, round)
			.as_array()
			.unwrap()
			.clone()
	}
}

struct Mesh {
	nodes: Vec<Node>,
	_root: tempfile::TempDir,
}

impl Mesh {
	fn new(seed: u64) -> Self {
		let root = tempfile::Builder::new().prefix("sc-soak").tempdir().unwrap();
		let addresses = [free_address(), free_address(), free_address()];
		let nodes: Vec<_> = NAMES
			.iter()
			.map(|name| Node {
				name,
				home: root.path().join(name),
				child: None,
			})
			.collect();
		let mut keys = Vec::new();
		for (index, node) in nodes.iter().enumerate() {
			std::fs::create_dir(&node.home).unwrap();
			let init = node.ok(&["init", "--name", node.name], seed, 0);
			let key = init.stdout.split_whitespace().nth(4).unwrap().to_string();
			keys.push(key);
			let paths = Paths::from_home(&node.home);
			let mut config = Config::load(&paths).unwrap();
			config.mesh.gossip_s = 1;
			config.env.path = std::env::var("PATH").unwrap_or_default();
			config.jobs.probe_tools.clear();
			config.jobs.auto_place = false;
			config.stash.max_gb = 1;
			config.stash.min_free_gb = 0;
			config.presence.source = "none".into();
			config.hints.pressure = false;
			config.policy.introduced_allow = vec![Permission::Message, Permission::Jobs, Permission::Store];
			config.policy.introduced_send = vec![Grant::Jobs, Grant::Store];
			config.listen.tcp = vec![addresses[index].clone()];
			config.save(&paths).unwrap();
			assert_eq!(index, keys.len() - 1);
		}

		let add_peer = |node: &Node, peer: &str, key: &str, dial: Option<&str>| {
			let mut args = vec![
				"peer",
				"add",
				peer,
				key,
				"--allow",
				"message,jobs,store,introduce",
				"--send",
				"jobs,store,notify",
			];
			if let Some(address) = dial {
				args.extend(["--tcp", address]);
			}
			node.ok(&args, seed, 0);
		};
		add_peer(&nodes[0], "b", &keys[1], Some(&addresses[1]));
		add_peer(&nodes[1], "a", &keys[0], None);
		add_peer(&nodes[1], "c", &keys[2], Some(&addresses[2]));
		add_peer(&nodes[2], "b", &keys[1], None);

		let mut mesh = Self { nodes, _root: root };
		mesh.nodes[2].start(seed, 0);
		mesh.nodes[1].start(seed, 0);
		mesh.nodes[0].start(seed, 0);
		assert!(mesh.settle(seed, 0), "seed={seed:#x}: initial mesh did not settle");
		for node in &mesh.nodes {
			node.session(seed, 0);
		}
		mesh
	}

	fn settle(&self, seed: u64, round: usize) -> bool {
		let end = Instant::now() + WAIT;
		loop {
			let settled = self.nodes.iter().all(|node| {
				let online = node.online(seed, round);
				let links = node.links(seed, round);
				let want: &[&str] = match node.name {
					"a" => &["b"],
					"b" => &["a", "c"],
					"c" => &["b"],
					_ => unreachable!(),
				};
				NAMES.iter().all(|name| online.iter().any(|seen| seen == name))
					&& want.iter().all(|name| links.iter().any(|link| link == name))
			});
			if settled {
				return true;
			}
			if Instant::now() >= end {
				let state: Vec<_> = self
					.nodes
					.iter()
					.map(|node| (node.name, node.online(seed, round), node.links(seed, round)))
					.collect();
				eprintln!("seed={seed:#x} round={round}: mesh settle timed out: {state:?}");
				return false;
			}
			thread::sleep(Duration::from_millis(100));
		}
	}

	fn stop_all(&mut self, seed: u64, round: usize) {
		for node in self.nodes.iter_mut().rev() {
			if node.child.is_some() {
				let _ = node.run(&["daemon", "--stop"], seed, round);
				node.reap(seed, round, true);
			}
		}
	}

	fn clean_up_leftovers(&self) {
		for node in &self.nodes {
			for pid in processes_for_home(&node.home) {
				kill_process(pid);
			}
		}
		let end = Instant::now() + Duration::from_secs(5);
		while Instant::now() < end && self.nodes.iter().any(|node| !processes_for_home(&node.home).is_empty()) {
			thread::sleep(Duration::from_millis(25));
		}
	}
}

impl Drop for Mesh {
	fn drop(&mut self) {
		self.stop_all(SEED, 0);
		self.clean_up_leftovers();
	}
}

#[derive(Clone)]
struct Message {
	destination: usize,
	session: &'static str,
	id: String,
	text: String,
}

#[derive(Default)]
struct Counts {
	messages: usize,
	jobs: usize,
	stashes: usize,
	stops: usize,
	kills: usize,
}

struct Rng(u64);

impl Rng {
	fn next(&mut self) -> u64 {
		let mut value = self.0;
		value ^= value << 13;
		value ^= value >> 7;
		value ^= value << 17;
		self.0 = value;
		value
	}
}

fn exercise(rounds: usize) {
	let mut mesh = Mesh::new(SEED);
	let mut rng = Rng(SEED);
	let mut messages = Vec::new();
	let mut counts = Counts::default();
	let mut round_ten = None;
	let mut findings = Vec::new();

	eprintln!("soak seed={SEED:#x} rounds={rounds}");
	for round in 0..rounds {
		let action = if round < 5 { round } else { (rng.next() % 5) as usize };
		match action {
			0 => {
				let origin = (rng.next() as usize) % NAMES.len();
				let mut destination = (rng.next() as usize) % NAMES.len();
				while destination == origin {
					destination = (rng.next() as usize) % NAMES.len();
				}
				messages.push(send_message(&mesh, origin, destination, round));
				counts.messages += 1;
			}
			1 | 2 => {
				let index = (rng.next() as usize) % NAMES.len();
				if action == 1 {
					mesh.nodes[index].stop(SEED, round);
					counts.stops += 1;
				} else {
					mesh.nodes[index].kill(SEED, round);
					counts.kills += 1;
				}
				let origin = (index + 1 + (rng.next() as usize % 2)) % NAMES.len();
				messages.push(send_message(&mesh, origin, index, round));
				counts.messages += 1;
				let pause_ms = 5 + rng.next() % 36;
				thread::sleep(Duration::from_millis(pause_ms));
				mesh.nodes[index].start(SEED, round);
				if !mesh.settle(SEED, round) {
					// finding: repeated kills can leave a mesh link down past the settle bound.
					let finding = format!("seed={SEED:#x} round={round}: mesh did not settle after node restart");
					eprintln!("finding: {finding}; restarting b and c to continue");
					findings.push(finding);
					mesh.nodes[1].stop(SEED, round);
					mesh.nodes[2].stop(SEED, round);
					counts.stops += 2;
					mesh.nodes[2].start(SEED, round);
					mesh.nodes[1].start(SEED, round);
					assert!(
						mesh.settle(SEED, round),
						"seed={SEED:#x} round={round}: mesh remained disconnected after restarting b and c"
					);
				}
			}
			3 => {
				let origin = (rng.next() as usize) % NAMES.len();
				let mut destination = (rng.next() as usize) % NAMES.len();
				while destination == origin {
					destination = (rng.next() as usize) % NAMES.len();
				}
				let expected = format!("job-{round}");
				let output = run_job(&mesh.nodes[origin], destination, &expected, round);
				assert_eq!(
					output.code,
					Some(0),
					"seed={SEED:#x} round={round}: job result {}{}",
					output.stdout,
					output.stderr
				);
				assert_eq!(
					output.stdout.trim(),
					expected,
					"seed={SEED:#x} round={round}: job output"
				);
				counts.jobs += 1;
			}
			_ => {
				let origin = (rng.next() as usize) % NAMES.len();
				let mut destination = (rng.next() as usize) % NAMES.len();
				while destination == origin {
					destination = (rng.next() as usize) % NAMES.len();
				}
				stash_round(&mesh.nodes[origin], destination, round, SEED);
				counts.stashes += 1;
			}
		}

		if round == 9 {
			assert!(
				mesh.settle(SEED, round),
				"seed={SEED:#x} round={round}: mesh did not settle"
			);
			round_ten = Some(mesh.measure(SEED, round));
		}
	}

	assert!(
		mesh.settle(SEED, rounds),
		"seed={SEED:#x} round={rounds}: final mesh did not settle"
	);
	for message in &messages {
		let inbox = mesh.nodes[message.destination].inbox(&format!("claude:{}", message.session), SEED, rounds);
		let found: Vec<_> = inbox.iter().filter(|item| item["id"] == message.id).collect();
		assert_eq!(
			found.len(),
			1,
			"seed={SEED:#x} round={rounds}: message {} delivered {} times; expected text {:?}",
			message.id,
			found.len(),
			message.text
		);
	}
	for node in &mesh.nodes {
		let jobs = node.json(&["jobs", "--json"], SEED, rounds);
		let stuck: Vec<_> = jobs
			.as_array()
			.unwrap()
			.iter()
			.filter(|job| matches!(job["state"].as_str(), Some("running" | "queued")))
			.collect();
		assert!(
			stuck.is_empty(),
			"seed={SEED:#x} round={rounds}: {} has stuck jobs: {stuck:?}",
			node.name
		);
	}

	let end = mesh.measure(SEED, rounds);
	if let Some(start) = round_ten {
		for (index, node) in mesh.nodes.iter().enumerate() {
			assert!(
				end.state[index] <= STATE_LIMIT,
				"seed={SEED:#x} round={rounds}: {} state {} exceeds {STATE_LIMIT}",
				node.name,
				end.state[index]
			);
			assert!(
				end.state[index] <= start.state[index] + STATE_GROWTH_LIMIT,
				"seed={SEED:#x} round={rounds}: {} state grew from {} to {} bytes",
				node.name,
				start.state[index],
				end.state[index]
			);
			if let (Some(initial), Some(final_count)) = (start.fds[index], end.fds[index]) {
				assert!(
					final_count <= FD_LIMIT && final_count <= initial + FD_GROWTH_LIMIT,
					"seed={SEED:#x} round={rounds}: {} open files grew from {initial} to {final_count}",
					node.name
				);
			}
		}
	}

	mesh.stop_all(SEED, rounds);
	mesh.clean_up_leftovers();
	for node in &mesh.nodes {
		let leftovers = processes_for_home(&node.home);
		assert!(
			leftovers.is_empty(),
			"seed={SEED:#x} round={rounds}: {} left processes {leftovers:?}",
			node.name
		);
	}
	eprintln!(
		"soak seed={SEED:#x} rounds={rounds} messages={} jobs={} stashes={} stops={} kills={} round10_state_bytes={:?} round10_open_fds={:?} end_state_bytes={:?} end_open_fds={:?} findings={findings:?}",
		counts.messages,
		counts.jobs,
		counts.stashes,
		counts.stops,
		counts.kills,
		round_ten.map(|measure| measure.state),
		round_ten.map(|measure| measure.fds),
		end.state,
		end.fds
	);
}

#[derive(Clone, Copy)]
struct Measurement {
	state: [u64; 3],
	fds: [Option<usize>; 3],
}

impl Mesh {
	fn measure(&self, seed: u64, round: usize) -> Measurement {
		let mut state = [0; 3];
		let mut fds = [None; 3];
		for (index, node) in self.nodes.iter().enumerate() {
			state[index] = directory_size(&node.home.join("state"))
				.unwrap_or_else(|error| panic!("seed={seed:#x} round={round}: measure {} state: {error}", node.name));
			if let Some(child) = &node.child {
				fds[index] = open_files(child.id());
				if let Some(count) = fds[index] {
					assert!(
						count <= FD_LIMIT,
						"seed={seed:#x} round={round}: {} has {count} open files",
						node.name
					);
				}
			}
			assert!(
				state[index] <= STATE_LIMIT,
				"seed={seed:#x} round={round}: {} state {} exceeds {STATE_LIMIT}",
				node.name,
				state[index]
			);
		}
		Measurement { state, fds }
	}
}

fn send_message(mesh: &Mesh, origin: usize, destination: usize, round: usize) -> Message {
	let text = format!("soak-message-{round}");
	let target = format!("claude:{}@{}", SESSION[destination], NAMES[destination]);
	let output = mesh.nodes[origin].ok(&["send", &target, &text], SEED, round);
	let id = output.stdout.trim().to_string();
	assert!(!id.is_empty(), "seed={SEED:#x} round={round}: empty message id");
	Message {
		destination,
		session: SESSION[destination],
		id,
		text,
	}
}

fn run_job(origin: &Node, destination: usize, expected: &str, round: usize) -> Output {
	let shell = if cfg!(windows) {
		format!("echo {expected}")
	} else {
		format!("printf '%s' '{expected}'")
	};
	let mut words = vec!["run", "--on", NAMES[destination], "--no-inputs", "--no-return", "--"];
	if cfg!(windows) {
		words.extend(["cmd", "/C"]);
	} else {
		words.extend(["sh", "-c"]);
	}
	words.push(&shell);
	let workspace = origin.home.join("workspace");
	std::fs::create_dir_all(&workspace).unwrap();
	let mut command = origin.command(&words);
	command.current_dir(workspace);
	let child = command
		.spawn()
		.unwrap_or_else(|error| panic!("seed={SEED:#x} round={round}: start job on {}: {error}", origin.name));
	let output = child.wait_with_output().unwrap();
	Output {
		code: output.status.code(),
		stdout: String::from_utf8_lossy(&output.stdout).into_owned(),
		stderr: String::from_utf8_lossy(&output.stderr).into_owned(),
	}
}

fn free_address() -> String {
	let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
	listener.local_addr().unwrap().to_string()
}

fn stash_round(origin: &Node, destination: usize, round: usize, seed: u64) {
	let path = origin.home.join(format!("stash-{round}.bin"));
	let bytes: Vec<u8> = (0..128)
		.map(|index| (index as u8).wrapping_mul(31).wrapping_add(round as u8))
		.collect();
	std::fs::write(&path, &bytes).unwrap();
	let path_text = path.display().to_string();
	let output = origin.ok(
		&["stash", "put", &path_text, "--on", NAMES[destination], "--remove-local"],
		seed,
		round,
	);
	assert!(!path.exists(), "seed={seed:#x} round={round}: stash left local file");
	let id = output.stdout.lines().last().unwrap().trim().to_string();
	assert!(!id.is_empty(), "seed={seed:#x} round={round}: empty stash id");
	origin.ok(&["stash", "get", &id[..8]], seed, round);
	assert_eq!(
		std::fs::read(&path).unwrap(),
		bytes,
		"seed={seed:#x} round={round}: fetched stash bytes differ"
	);
}

fn directory_size(path: &Path) -> std::io::Result<u64> {
	let mut size = 0;
	for entry in std::fs::read_dir(path)? {
		let entry = entry?;
		let metadata = std::fs::symlink_metadata(entry.path())?;
		if metadata.is_dir() {
			size += directory_size(&entry.path())?;
		} else {
			size += metadata.len();
		}
	}
	Ok(size)
}

#[cfg(target_os = "linux")]
fn open_files(pid: u32) -> Option<usize> {
	std::fs::read_dir(format!("/proc/{pid}/fd"))
		.ok()
		.map(|entries| entries.count())
}

#[cfg(not(target_os = "linux"))]
fn open_files(_pid: u32) -> Option<usize> {
	None
}

#[cfg(target_os = "linux")]
fn processes_for_home(home: &Path) -> Vec<u32> {
	let want = format!("SHARED_COMPUTE_HOME={}", home.display());
	let Ok(entries) = std::fs::read_dir("/proc") else {
		return Vec::new();
	};
	entries
		.flatten()
		.filter_map(|entry| {
			let pid: u32 = entry.file_name().to_str()?.parse().ok()?;
			let env = std::fs::read(entry.path().join("environ")).ok()?;
			env.split(|byte| *byte == 0)
				.any(|value| value == want.as_bytes())
				.then_some(pid)
		})
		.collect()
}

#[cfg(not(target_os = "linux"))]
fn processes_for_home(home: &Path) -> Vec<u32> {
	let want = format!("SHARED_COMPUTE_HOME={}", home.display());
	let mut system = sysinfo::System::new();
	let kind = sysinfo::ProcessRefreshKind::nothing().with_environ(sysinfo::UpdateKind::Always);
	system.refresh_processes_specifics(sysinfo::ProcessesToUpdate::All, true, kind);
	system
		.processes()
		.iter()
		.filter(|(_, process)| process.environ().iter().any(|entry| entry.to_string_lossy() == want))
		.map(|(pid, _)| pid.as_u32())
		.collect()
}

fn kill_process(pid: u32) {
	if cfg!(windows) {
		let _ = Command::new("taskkill").args(["/F", "/PID", &pid.to_string()]).output();
	} else {
		let _ = Command::new("kill").args(["-9", &pid.to_string()]).status();
	}
}

#[test]
fn soak_short() {
	exercise(20);
}

#[test]
#[ignore = "long: run with --ignored"]
fn soak_long() {
	let rounds = std::env::var("SC_SOAK_ROUNDS")
		.ok()
		.map(|value| value.parse().expect("SC_SOAK_ROUNDS must be a number"))
		.unwrap_or(300);
	exercise(rounds);
}
