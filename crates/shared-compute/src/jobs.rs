//! Commands that move work and files: run, fetch, pull, push, stash, forward.

use crate::out::{self, row};
use crate::{JobSetArgs, RunArgs, StashCmd, absolute, expect_ok, unexpected};
use anyhow::{Context, Result, anyhow, bail};
use base64::Engine;
use sc_config::Paths;
use sc_mcp::{JobOutcome, connect, human_bytes, stream};
use sc_proto::Stream;
use sc_proto::api::{ApiRequest, ApiResponse, Detach, JobChange, JobEvent, JobSummary, RunRequest, StashEvent};
use std::collections::HashSet;
use std::io::{IsTerminal, Write};
use std::path::PathBuf;
use std::time::Duration;

pub async fn run(paths: &Paths, a: RunArgs, json: bool) -> Result<i32> {
	let here = std::env::current_dir()?;
	let cwd = sc_config::os::canonical(&here)?;
	let root = sc_mcp::find_root(&cwd);
	if !(a.no_inputs && (a.no_return || a.shared) && a.outputs.is_empty() && !a.keep_remote) {
		refuse_home(&root)?;
		crate::guard::fence(paths, a.hidden, [root.clone()])?;
	}
	let items = match (a.array, &a.each) {
		(Some(n), _) => (0..n).map(|i| i.to_string()).collect(),
		(_, Some(f)) => items(f)?,
		_ => Vec::new(),
	};
	let (argv, shell) = split_command(a.cmd);
	let mut req = RunRequest {
		root: root.to_string_lossy().into_owned(),
		cwd: cwd.to_string_lossy().into_owned(),
		argv,
		shell,
		needs: a.needs,
		outputs: a.outputs,
		return_changed: !a.no_return && !a.shared,
		on: a.on,
		group: a.group,
		timeout_s: a.timeout,
		mem_mb: a.mem,
		disk_mb: a.disk,
		cpus: a.cpus,
		gpus: a.gpus,
		shared: a.shared,
		no_inputs: a.no_inputs,
		keep_remote: a.keep_remote,
		queue_s: a.queue,
		cache_s: a.cache,
		dry_run: a.dry_run,
		..Default::default()
	};
	if a.dry_run {
		return crate::cmds::placement(paths, ApiRequest::Run(req), json).await;
	}
	if a.detach {
		let mut c = connect(paths, true).await?;
		let tell = sc_mcp::my_session(paths, &mut c).await;
		let mut after = Vec::new();
		for j in &a.after {
			after.push(sc_mcp::resolve_job(&mut c, j).await?);
		}
		let checkpoint_from = match &a.checkpoint_from {
			Some(j) => Some(sc_mcp::resolve_job(&mut c, j).await?),
			None => None,
		};
		let checkpoint = a.checkpoint || checkpoint_from.is_some();
		if checkpoint {
			sc_mcp::takes_checkpoints(&mut c).await?;
		}
		let retries = a.retries.unwrap_or(checkpoint.into());
		let parallel = a.parallel;
		req.detach = Some(Box::new(Detach {
			retries,
			items,
			parallel,
			tell,
			lost_after_s: a.lost_after,
			after,
			quiet: a.quiet,
			priority: a.priority,
			machines: a.machines,
			checkpoint,
			checkpoint_from,
		}));
		let (id, count) = match c.request(&ApiRequest::Run(req)).await? {
			ApiResponse::Detached { id, jobs } => (id, jobs.len()),
			ApiResponse::Job(_) => bail!("the daemon is too old for --detach: restart it"),
			other => return Err(unexpected(other)),
		};
		if a.machines.is_some() && count == 0 {
			let _ = c.request(&ApiRequest::Cancel { job: id }).await;
			bail!("the daemon is too old for --machines: restart it")
		}
		if json {
			out::json(&serde_json::json!({ "job": id }))?;
		} else {
			println!("{id}");
		}
		let (id, what) = (
			id.short(),
			match (a.machines, count) {
				(Some(_), n) => format!("job on {n} machines"),
				(_, 0) => "job".into(),
				_ => "array".into(),
			},
		);
		out::note(&format!(
			"{what} {id} goes on by itself: `shared-compute jobs log {id}` shows its output, `shared-compute jobs wait \
			 {id}` waits for its end, `shared-compute cancel {id}` stops it"
		));
		return Ok(0);
	}
	stream_job(paths, req, a.raw).await
}

/// The items of `--each`: the lines of `file` (`-`: stdin) that are not empty, or what stands before each NUL.
fn items(file: &std::path::Path) -> Result<Vec<String>> {
	let text = if file.as_os_str() == "-" {
		std::io::read_to_string(std::io::stdin())
	} else {
		std::fs::read_to_string(file)
	}
	.with_context(|| format!("reading {}", file.display()))?;
	let items: Vec<String> = if text.contains('\0') {
		text.split_terminator('\0').map(String::from).collect()
	} else {
		text.lines().filter(|l| !l.is_empty()).map(String::from).collect()
	};
	if items.is_empty() {
		bail!("{} has no lines: nothing to run", file.display())
	}
	Ok(items)
}

/// `items` as [`items`] reads them back: a line each, or, when one of them is none (empty, a line break in it), a NUL
/// after each.
fn listed(items: &[&str]) -> String {
	let line = |i: &&str| !i.is_empty() && !i.contains('\n') && !i.ends_with('\r');
	let end = if items.iter().all(line) { "\n" } else { "\0" };
	items.iter().flat_map(|i| [*i, end]).collect()
}

/// `jobs cache` and `jobs cache clear [JOB]`.
pub async fn cache(paths: &Paths, clear: Option<Option<String>>, json: bool) -> Result<()> {
	let mut c = connect(paths, true).await?;
	let ask = match clear {
		None => ApiRequest::JobCache,
		Some(job) => ApiRequest::JobCacheClear { job },
	};
	let (results, max_gb) = match c.request(&ask).await? {
		ApiResponse::JobCache { results, max_gb } => (results, max_gb),
		other => return Err(unexpected(other)),
	};
	if json {
		return out::json(&results);
	}
	let size: u64 = results.iter().map(|r| r.size).sum();
	println!(
		"{} results, {} of {max_gb} GB (jobs.cache_gb)",
		results.len(),
		human_bytes(size)
	);
	for r in &results {
		println!(
			"{}  {} on {}, {}, {} files  {}",
			r.job.get(..8).unwrap_or(&r.job),
			out::ago(r.ended_ms),
			r.node,
			human_bytes(r.size),
			r.files,
			sc_config::text::one_line(&r.command, 80)
		);
	}
	Ok(())
}

/// `jobs items`.
pub async fn items_of(paths: &Paths, job: &str, failed: bool, json: bool) -> Result<()> {
	let mut c = connect(paths, true).await?;
	let id = sc_mcp::resolve_job(&mut c, job).await?;
	let all = sc_mcp::wait_jobs(&mut c, &[id], 0).await?;
	let jobs: Vec<&JobSummary> = all.iter().filter(|j| j.batch.is_some()).collect();
	if jobs.is_empty() {
		bail!("{job} is not an array");
	}
	let code = |j: &&&JobSummary| sc_mcp::ended_code(j);
	let open = jobs.iter().filter(|j| code(j).is_none()).count();
	let want = jobs.iter().filter(|j| !failed || code(j).is_some_and(|c| c != 0));
	let items: Vec<&str> = want.filter_map(|j| j.item.as_deref()).collect();
	if failed && open > 0 {
		out::note(&format!("{open} jobs of the array did not end yet"));
	}
	if json {
		return out::json(&items);
	}
	let mut stdout = std::io::stdout().lock();
	if stdout.is_terminal() {
		for i in items {
			writeln!(stdout, "{}", out::cell(i))?;
		}
	} else {
		stdout.write_all(listed(&items).as_bytes())?;
	}
	Ok(stdout.flush()?)
}

/// `jobs set`.
pub async fn set(paths: &Paths, a: JobSetArgs, json: bool) -> Result<()> {
	let mut c = connect(paths, true).await?;
	let job = sc_mcp::resolve_job(&mut c, &a.job).await?;
	let change = JobChange {
		retries: a.retries,
		lost_after_s: a.lost_after,
		parallel: a.parallel,
		priority: a.priority,
		timeout_s: a.timeout,
		tell: (a.tell || a.quiet).then_some(a.tell),
		session: if a.tell {
			sc_mcp::my_session(paths, &mut c).await
		} else {
			None
		},
	};
	match c.request(&ApiRequest::JobSet { job, change }).await? {
		ApiResponse::JobList { jobs } if json => out::json(&jobs),
		ApiResponse::JobList { jobs } => {
			jobs.iter().for_each(show);
			Ok(())
		}
		other => Err(unexpected(other)),
	}
}

/// One line for a job: its id, how it stands, its command and its note.
fn show(j: &JobSummary) {
	let how = match (j.state.as_str(), j.code) {
		("exited", Some(c)) => format!("exited {c}"),
		(s, _) => s.to_string(),
	};
	let note = j.note.as_ref().map(|n| format!(" ({n})")).unwrap_or_default();
	println!("{}", out::cell(&format!("{} {how}: {}{note}", j.job, j.command)));
}

/// A client once the daemon that went away is back, for up to [`AWAY`]. It starts none: a stop may be meant.
async fn back(paths: &Paths, lost: anyhow::Error) -> Result<sc_client::Client> {
	let until = tokio::time::Instant::now() + AWAY;
	eprintln!("the daemon went away; waiting up to {} s for it", AWAY.as_secs());
	while tokio::time::Instant::now() < until {
		if let Ok(c) = connect(paths, false).await {
			return Ok(c);
		}
		tokio::time::sleep(Duration::from_millis(200)).await;
	}
	Err(lost.context(format!(
		"the daemon did not come back within {} s; detached jobs on other machines go on",
		AWAY.as_secs()
	)))
}

/// How long `jobs log --follow` and `jobs wait` wait for a daemon that went away: a restart takes a few seconds, and
/// the jobs go on without it.
const AWAY: Duration = Duration::from_secs(30);

/// `jobs wait`.
pub async fn wait(paths: &Paths, jobs: &[String], timeout: Option<u64>, json: bool) -> Result<i32> {
	let mut c = connect(paths, true).await?;
	let mut ids = Vec::new();
	for j in jobs {
		ids.push(sc_mcp::resolve_job(&mut c, j).await?);
	}
	let until = timeout.map(|t| tokio::time::Instant::now() + Duration::from_secs(t));
	let list = loop {
		let left = until.map_or(u64::MAX, |u| {
			u.saturating_duration_since(tokio::time::Instant::now())
				.as_secs_f64()
				.ceil() as u64
		});
		let request = ApiRequest::JobWait {
			jobs: ids.clone(),
			wait_s: left.min(3600),
		};
		match c.request(&request).await {
			Ok(ApiResponse::JobList { jobs }) => {
				if left == 0 || jobs.iter().all(|j| sc_mcp::ended_code(j).is_some()) {
					break jobs;
				}
			}
			Ok(other) => return Err(unexpected(other)),
			Err(e) => c = back(paths, e).await?,
		}
	};
	// What was named, each once: the jobs of an array follow its line.
	let own = || list.iter().filter(|j| j.batch.is_none());
	if json {
		out::json(&list)?;
	} else {
		own().for_each(show);
	}
	let codes: Vec<Option<i32>> = own().map(sc_mcp::ended_code).collect();
	Ok(match codes.iter().flatten().find(|c| **c != 0) {
		_ if codes.contains(&None) => 124,
		Some(c) => *c,
		None => 0,
	})
}

/// `jobs log`.
pub async fn log(paths: &Paths, job: &str, follow: bool, item: Option<&str>) -> Result<()> {
	let mut c = connect(paths, true).await?;
	let id = sc_mcp::resolve_job(&mut c, job).await?;
	let groups = group_nodes(&mut c).await;
	let mut all = sc_mcp::wait_jobs(&mut c, &[id], 0).await?;
	if let Some(item) = item {
		all.retain(|j| j.batch.is_some() && j.item.as_deref() == Some(item));
		all.truncate(1);
		match all.first_mut() {
			Some(j) => j.batch = None,
			None => bail!("{job} has no job with item {item}: `shared-compute jobs items {job}` prints them"),
		}
	}
	let array = all.iter().any(|j| j.batch.is_some());
	if array && follow {
		bail!(
			"{job} is {} jobs: --follow takes one of them, with --item",
			all.len() - 1
		);
	}
	for j in all.iter().filter(|j| !array || (j.batch.is_some() && j.attempt > 0)) {
		if array {
			let item = j.item.as_deref().unwrap_or_default();
			println!("==> {} {} <==", j.job, out::cell(item));
		}
		// As `run` shows it; a job that ran more than once, or still may, was perhaps on a node of a group.
		let trusted = groups.as_ref().is_some_and(|g| {
			g.is_empty() || (!follow && j.attempt <= 1 && !j.executor.is_empty() && !g.contains(&j.executor))
		});
		print_log(paths, &mut c, j.job.parse()?, follow, !trusted).await?;
	}
	Ok(())
}

async fn print_log(
	paths: &Paths,
	c: &mut sc_client::Client,
	job: sc_proto::JobId,
	follow: bool,
	filter: bool,
) -> Result<()> {
	let (mut at, mut carry) = (0, Vec::new());
	loop {
		let lost = 'read: {
			if let Err(e) = c.start(&ApiRequest::JobLog { job, from: at, follow }).await {
				break 'read e;
			}
			loop {
				match c.next().await {
					Ok(Some(ApiResponse::JobLog { from, data_b64 })) => {
						let data = base64::engine::general_purpose::STANDARD.decode(data_b64)?;
						at = from + data.len() as u64;
						let data = if filter { plain_output(&mut carry, &data) } else { data };
						let mut out = std::io::stdout().lock();
						out.write_all(&data)?;
						out.flush()?;
					}
					Ok(Some(ApiResponse::End) | None) => return Ok(()),
					Ok(Some(other)) => return Err(unexpected(other)),
					Err(e) => break 'read e,
				}
			}
		};
		if !follow {
			return Err(lost);
		}
		*c = back(paths, lost).await?;
	}
}

/// Refuse a job root that is the home folder or holds it: the job would send all of it (keys and agent configs
/// among it) and bring files back into it. MCP refuses the same (`sc_mcp` fence).
fn refuse_home(root: &std::path::Path) -> Result<()> {
	let Ok(home) = sc_config::home_dir() else { return Ok(()) };
	if !sc_config::os::canonical(&home).unwrap_or(home).starts_with(root) {
		return Ok(());
	}
	bail!(
		"{} is the home folder or holds it: a job there would send all of it and bring files back into it. Run from a \
		 project folder, or add --no-inputs --no-return (without --out or --keep-remote) to send nothing and bring \
		 nothing back",
		root.display()
	)
}

/// `agent`: a no-inputs job whose answer is its output.
pub async fn agent(
	paths: &Paths,
	on: Option<String>,
	agent: &str,
	timeout: u64,
	prompt: &str,
	raw: bool,
) -> Result<i32> {
	let argv = sc_agents::headless_argv(agent, prompt).map_err(|e| anyhow!(e))?;
	// Nothing is synced and nothing comes back; the job's folder is a fresh private one, never the home folder.
	let folder = sc_mcp::PrivateFolder::new(paths)?;
	let req = RunRequest {
		root: folder.path(),
		cwd: folder.path(),
		argv,
		on,
		timeout_s: Some(timeout),
		no_inputs: true,
		..Default::default()
	};
	stream_job(paths, req, raw).await
}

/// One word holding a space is shell text; anything else runs directly.
fn split_command(mut cmd: Vec<String>) -> (Vec<String>, Option<String>) {
	if cmd.len() == 1 && cmd[0].contains(char::is_whitespace) {
		(vec![], cmd.pop())
	} else {
		(cmd, None)
	}
}

/// Stream a job: output bytes to the matching local stream, progress to stderr; the job's exit status back.
async fn run_job(paths: &Paths, req: RunRequest) -> Result<i32> {
	stream_job(paths, req, false).await
}

/// `run_job`, with `raw` keeping escape sequences in the output of a job on a node of a group.
async fn stream_job(paths: &Paths, mut req: RunRequest, raw: bool) -> Result<i32> {
	let mut c = connect(paths, true).await?;
	req.session = sc_mcp::my_session(paths, &mut c).await.map(Box::new);
	let mut shown = Shown::new(group_nodes(&mut c).await, raw);
	let mut o = JobOutcome::default();
	let res = sc_mcp::run_job(paths, c, req, |r| {
		shown.show(&r);
		o.apply(&r);
		true
	})
	.await;
	let _ = std::io::stdout().flush();
	if let Err(e) = res {
		o.failed = Some(format!("{e:#}"));
	}
	match &o.failed {
		Some(f) => eprintln!("shared-compute: job failed: {f}"),
		None if o.exited.is_none() => eprintln!("shared-compute: the job ended without an exit status"),
		None => {}
	}
	Ok(o.code())
}

/// The nodes this node puts in a group, as the daemon reports them; `None` when it did not say.
async fn group_nodes(c: &mut sc_client::Client) -> Option<HashSet<String>> {
	match c.request(&ApiRequest::Nodes).await {
		Ok(ApiResponse::Nodes { nodes }) => Some(
			nodes
				.into_iter()
				.filter(|n| n.group.is_some())
				.map(|n| n.info.name)
				.collect(),
		),
		_ => None,
	}
}

/// What a running job shows. The output of a job on a node of a group (or on any node, when the daemon did not say
/// which are) loses escape sequences and other hidden characters, unless `raw`; a job on the person's own nodes
/// prints as it is, as over ssh. Paths and stage names from the executor are always cleaned.
struct Shown {
	groups: Option<HashSet<String>>,
	raw: bool,
	filter: bool,
	/// The start of a character a chunk of each stream cut in two (stdout, stderr).
	carry: [Vec<u8>; 2],
}

impl Shown {
	fn new(groups: Option<HashSet<String>>, raw: bool) -> Self {
		Self {
			filter: !raw,
			groups,
			raw,
			carry: [Vec::new(), Vec::new()],
		}
	}

	/// The output that follows comes from `node`.
	fn from(&mut self, node: &str) {
		self.filter = !self.raw && self.groups.as_ref().is_none_or(|g| g.contains(node));
	}

	fn show(&mut self, r: &ApiResponse) {
		if let ApiResponse::Note { message, .. } = r {
			return out::note(message);
		}
		let ev = match r {
			ApiResponse::Job(ev) => ev,
			ApiResponse::Kept { entry } => {
				return out::note(&format!("results kept on {} as stash item {}", entry.holder, entry.id));
			}
			_ => return,
		};
		match ev {
			JobEvent::Output { stream, data_b64, .. } => {
				let data = base64::engine::general_purpose::STANDARD
					.decode(data_b64)
					.unwrap_or_default();
				let i = usize::from(*stream == Stream::Stderr);
				let data = if self.filter {
					plain_output(&mut self.carry[i], &data)
				} else {
					data
				};
				let _ = match stream {
					Stream::Stdout => std::io::stdout()
						.write_all(&data)
						.and_then(|()| std::io::stdout().flush()),
					Stream::Stderr => std::io::stderr().write_all(&data),
				};
			}
			JobEvent::Placed {
				node, score, runner, ..
			} => {
				self.from(node);
				let via = runner.as_ref().map(|r| format!(" via {r}")).unwrap_or_default();
				out::note(&format!("running on {node}{via} (score {score:.1})"));
			}
			JobEvent::Known { message, node } => {
				if let Some(node) = node {
					self.from(node);
				}
				out::note(message);
			}
			JobEvent::Syncing { files, bytes } => {
				out::note(&format!("sending {files} files, {}", human_bytes(*bytes)));
			}
			JobEvent::Started { node, stage } => {
				if let Some(s) = stage {
					out::note(&format!("{} on {node}", sc_config::text::one_line(s, 100)));
				}
			}
			JobEvent::Queued { ahead } => out::note(&format!("queued, {ahead} ahead")),
			JobEvent::Exited {
				code,
				signal,
				ms,
				cpu_ms,
				peak_mb,
			} => {
				let how = match (code, signal) {
					(Some(c), _) => format!("exit {c}"),
					(_, Some(s)) => format!("killed by signal {s}"),
					_ => "stopped".into(),
				};
				let used = sc_proto::api::used_text(*cpu_ms, *peak_mb);
				out::note(&format!("{how} after {:.1} s{used}", *ms as f64 / 1000.0));
			}
			JobEvent::Artefact { path, size } => {
				out::note(&format!("back: {} ({})", path.escape_debug(), human_bytes(*size)));
			}
			JobEvent::Skipped { path, reason } => {
				out::note(&format!(
					"not brought back: {} ({})",
					path.escape_debug(),
					out::cell(reason)
				));
			}
			JobEvent::Kept { entry } => {
				out::note(&format!("results kept on {} as stash item {}", entry.holder, entry.id));
			}
			JobEvent::Failed { .. } => {}
		}
	}
}

/// `data` without escape sequences or other hidden characters (newline, tab and carriage return stay). A character
/// cut at the end of `data` waits in `carry` for the next chunk.
fn plain_output(carry: &mut Vec<u8>, data: &[u8]) -> Vec<u8> {
	carry.extend_from_slice(data);
	let cut = carry.len() - incomplete_tail(carry);
	let rest = carry.split_off(cut);
	let text: String = String::from_utf8_lossy(carry)
		.chars()
		.filter(|&c| matches!(c, '\n' | '\t' | '\r') || !sc_config::text::is_hidden(c))
		.collect();
	*carry = rest;
	text.into_bytes()
}

/// How many bytes at the end of `b` start a UTF-8 character that is not complete yet (0 to 3).
fn incomplete_tail(b: &[u8]) -> usize {
	let Some(lead) = (1..=b.len().min(3)).find(|&n| b[b.len() - n] & 0xc0 != 0x80) else {
		return 0;
	};
	let width = match b[b.len() - lead] {
		0xc0..=0xdf => 2,
		0xe0..=0xef => 3,
		0xf0..=0xf7 => 4,
		_ => 1,
	};
	if lead < width { lead } else { 0 }
}

pub async fn fetch(
	paths: &Paths,
	url: &str,
	on: Option<String>,
	keep_remote: bool,
	name: Option<String>,
) -> Result<i32> {
	let cwd = std::env::current_dir()?.to_string_lossy().into_owned();
	let mut req = sc_mcp::fetch_request(url, name, &cwd, on, keep_remote)?;
	if req.on.is_none() {
		// A download goes to another machine when one can take it; this one only when none can.
		let mut c = connect(paths, true).await?;
		let me = sc_mcp::node_name(paths, &mut c).await?;
		let probe = RunRequest {
			dry_run: true,
			elsewhere: true,
			..req.clone()
		};
		match c.request(&ApiRequest::Run(probe)).await? {
			ApiResponse::Placement { candidates } if candidates.iter().any(|x| x.eligible && x.node != me) => {
				req.elsewhere = true
			}
			ApiResponse::Placement { .. } => out::note(&format!(
				"no other machine can take this download: it runs here, on {me}"
			)),
			other => return Err(unexpected(other)),
		}
	}
	run_job(paths, req).await
}

pub async fn pull(paths: &Paths, node: String, path: &str, dest: Option<PathBuf>) -> Result<i32> {
	let os = sc_mcp::node_os(&mut connect(paths, true).await?, &node).await?;
	// Checked before the destination is made.
	let mut req = sc_mcp::pull_request(node, &os, path, "")?;
	let dest = dest.map_or_else(std::env::current_dir, Ok)?;
	std::fs::create_dir_all(&dest)?;
	let dest = sc_config::os::canonical(&dest)?.to_string_lossy().into_owned();
	(req.root, req.cwd) = (dest.clone(), dest);
	run_job(paths, req).await
}

/// Print a stash event: progress on stderr, fetched paths on stdout; a failure goes into `failed`.
fn show_stash(ev: StashEvent, tty: bool, failed: &mut Option<String>) {
	match ev {
		StashEvent::Placed { node, bytes } => out::note(&format!("to {node}, {}", human_bytes(bytes))),
		StashEvent::Progress { done, total } if tty => {
			eprint!("\r{} of {}   ", human_bytes(done), human_bytes(total));
			if done >= total {
				eprintln!();
			}
		}
		StashEvent::Progress { .. } => {}
		StashEvent::Stored { id } => out::note(&format!("verified there as {id}")),
		StashEvent::LocalRemoved { bytes } => out::note(&format!("local copy removed, {} freed", human_bytes(bytes))),
		StashEvent::Fetched { path } => println!("{path}"),
		StashEvent::Failed { reason } => *failed = Some(reason),
	}
}

pub async fn push(paths: &Paths, node: String, files: &[PathBuf]) -> Result<i32> {
	let files = files.iter().map(|p| absolute(p)).collect::<Result<Vec<_>>>()?;
	let mut c = connect(paths, true).await?;
	let (tty, mut failed, mut done) = (std::io::stderr().is_terminal(), None, None);
	stream(&mut c, &ApiRequest::Push { node, paths: files }, |r| match r {
		ApiResponse::StashEvent(ev) => {
			show_stash(ev, tty, &mut failed);
			true
		}
		ApiResponse::Pushed { node, dir, files } => {
			done = Some((node, dir, files));
			false
		}
		_ => true,
	})
	.await?;
	if let Some(f) = failed {
		bail!("push failed: {f}");
	}
	let (node, dir, n) = done.ok_or_else(|| anyhow!("the daemon did not confirm the push"))?;
	out::note(&format!("{n} files on {node} in"));
	println!("{dir}");
	Ok(0)
}

pub async fn stash(paths: &Paths, cmd: StashCmd, json: bool) -> Result<i32> {
	let mut c = connect(paths, true).await?;
	let tty = std::io::stderr().is_terminal();
	let req = match cmd {
		StashCmd::Ls => {
			let ApiResponse::Stash { entries } = c.request(&ApiRequest::StashList).await? else {
				bail!("unexpected answer to stash ls");
			};
			if json {
				out::json(&entries)?;
				return Ok(0);
			}
			let mut rows = vec![row([
				"ID",
				"NAME",
				"HOLDER",
				"SIZE",
				"FILES",
				"STATE",
				"STORED",
				"LOCAL COPY",
			])];
			for e in &entries {
				rows.push(vec![
					e.id.chars().take(8).collect(),
					e.name.clone(),
					e.holder.clone(),
					human_bytes(e.size),
					e.files.to_string(),
					e.state.clone(),
					out::ago(e.created_ms),
					if e.local_removed { "removed" } else { "kept" }.into(),
				]);
			}
			out::table(&rows);
			return Ok(0);
		}
		StashCmd::Rm { id } => {
			expect_ok(c.request(&ApiRequest::StashRm { id: id.clone() }).await?)?;
			eprintln!("removed {id}");
			return Ok(0);
		}
		StashCmd::Put {
			paths: files,
			on,
			remove_local,
		} => {
			let paths = files.iter().map(|p| absolute(p)).collect::<Result<Vec<_>>>()?;
			ApiRequest::StashPut {
				paths,
				on,
				remove_local,
			}
		}
		StashCmd::Get {
			id,
			to,
			delete_remote,
			as_sent,
		} => {
			let to = to.as_deref().map(absolute).transpose()?;
			ApiRequest::StashGet {
				id,
				to,
				delete_remote,
				as_sent,
			}
		}
	};
	let mut failed = None;
	stream(&mut c, &req, |r| match r {
		ApiResponse::StashEvent(ev) => {
			show_stash(ev, tty, &mut failed);
			true
		}
		ApiResponse::Stash { entries } => {
			for e in entries {
				println!("{}", e.id);
			}
			false
		}
		ApiResponse::Note { message, .. } => {
			out::note(&message);
			true
		}
		_ => true,
	})
	.await?;
	match failed {
		Some(f) => bail!("{f}; nothing local was deleted"),
		None => Ok(0),
	}
}

pub async fn forward(paths: &Paths, node: String, target: String, listen: Option<String>) -> Result<()> {
	let mut c = connect(paths, true).await?;
	let req = ApiRequest::Forward {
		node: node.clone(),
		target: target.clone(),
		listen: listen.clone(),
	};
	c.start(&req).await?;
	match c.next().await? {
		Some(ApiResponse::Ok) => {}
		Some(other) => return Err(unexpected(other)),
		None => bail!("the daemon closed the forward"),
	}
	let port = target.rsplit(':').next().unwrap_or_default();
	let at = listen.unwrap_or_else(|| format!("127.0.0.1:{port}"));
	out::note(&format!("{at} here reaches {target} on {node}; Ctrl-C stops"));
	loop {
		tokio::select! {
			_ = tokio::signal::ctrl_c() => return Ok(()),
			r = c.next() => match r? {
				None | Some(ApiResponse::End) => bail!("the forward ended"),
				Some(ApiResponse::Error { message }) => bail!(message),
				Some(ApiResponse::Note { message, .. }) => eprintln!("shared-compute: {message}"),
				Some(_) => {}
			},
		}
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn printed_items_read_back_as_they_were() {
		let file = tempfile::NamedTempFile::new().unwrap();
		for list in [
			&["a b", " lead", "trail ", "it's \"q\" $(x) \\n", "{}", "-", "ż\t日"][..],
			&["a", "", "two\nlines", "cr\r", "\n"],
			&["cr\r"],
			&[""],
		] {
			std::fs::write(file.path(), listed(list)).unwrap();
			assert_eq!(items(file.path()).unwrap(), list, "{list:?}");
		}
		assert_eq!(listed(&["a b", "c"]), "a b\nc\n", "plain lines where lines do");
		std::fs::write(file.path(), "a\r\n\r\nb").unwrap();
		assert_eq!(items(file.path()).unwrap(), ["a", "b"]);
		std::fs::write(file.path(), listed(&[])).unwrap();
		assert!(items(file.path()).is_err(), "nothing failed: nothing to run");
	}
	use sc_mcp::{fetch_name, glob_escape, sh_quote};

	#[test]
	fn output_from_a_group_node_loses_its_escapes() {
		let mut carry = Vec::new();
		let ą = "ą".as_bytes();
		let mut got = plain_output(&mut carry, b"\x1b]52;c;eA==\x07ok\r\n\xc2\x9b2J\t");
		got.extend(plain_output(&mut carry, &[b'x', ą[0]]));
		assert_eq!(carry, [ą[0]], "half a character waits");
		got.extend(plain_output(&mut carry, &[ą[1], b'\n']));
		assert_eq!(String::from_utf8(got).unwrap(), "]52;c;eA==ok\r\n2J\txą\n");
		assert_eq!(incomplete_tail("€".as_bytes()), 0);
		assert_eq!(incomplete_tail(&"€".as_bytes()[..2]), 2);
		assert_eq!(incomplete_tail(b"abc"), 0);
		let placed = |node: &str| {
			ApiResponse::Job(JobEvent::Placed {
				job: sc_proto::JobId([1; 16]),
				node: node.into(),
				score: 1.0,
				runner: None,
			})
		};
		let groups = Some(HashSet::from(["guest".to_string()]));
		let mut s = Shown::new(groups.clone(), false);
		s.show(&placed("laptop"));
		assert!(!s.filter, "the person's own node prints as it is");
		s.show(&placed("guest"));
		assert!(s.filter, "a group's node is filtered");
		let mut s = Shown::new(groups, true);
		s.show(&placed("guest"));
		assert!(!s.filter, "--raw turns it off");
		let mut s = Shown::new(None, false);
		s.show(&placed("laptop"));
		assert!(s.filter, "when the daemon did not say, every node is filtered");
	}

	#[test]
	fn commands_split() {
		assert_eq!(
			split_command(vec!["make test".into()]),
			(vec![], Some("make test".into()))
		);
		assert_eq!(split_command(vec!["make".into()]), (vec!["make".to_string()], None));
		let words = vec!["echo".to_string(), "a b".to_string()];
		assert_eq!(split_command(words.clone()), (words, None));
	}

	#[test]
	fn fetch_names() {
		assert_eq!(fetch_name("https://example.com/files/big.iso?x=1#y"), "big.iso");
		assert_eq!(fetch_name("https://example.com/"), "download");
		assert_eq!(fetch_name("https://example.com"), "download");
		assert_eq!(fetch_name("https://example.com/a/..%2f..%2fetc"), "_2f.._2fetc");
		assert_eq!(fetch_name("ftp://h/-rf"), "rf");
		assert_eq!(sh_quote("it's"), r"'it'\''s'");
		// Windows file names hold no `\` (globset reads it as a separator there).
		let names = if cfg!(windows) {
			&["a[1].txt", "x*y?{z}", "plain"][..]
		} else {
			&["a[1].txt", "x*y?{z}", r"back\slash", "plain"]
		};
		for name in names {
			let g = globset::GlobBuilder::new(&glob_escape(name))
				.literal_separator(true)
				.backslash_escape(true)
				.build()
				.unwrap();
			assert!(g.compile_matcher().is_match(name), "{name}");
		}
		let g = globset::GlobBuilder::new(&glob_escape("a[1]"))
			.backslash_escape(true)
			.build()
			.unwrap()
			.compile_matcher();
		assert!(!g.is_match("a1"));
	}

	#[test]
	fn cwd_lies_inside_its_root() {
		let here = sc_config::os::canonical(std::env::current_dir().unwrap()).unwrap();
		assert!(here.starts_with(sc_mcp::find_root(&here)));
	}
}
