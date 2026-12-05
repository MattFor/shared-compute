//! The origin: jobs this node asked for, wherever they run.

use crate::fsx::{self, HashCache, Incoming};
use crate::place::{place, runner_for};
use crate::run::{self, Job, Kill, KillTx, Launch, Sink, Stop, set_kill, to_event};
use crate::sandbox::{self, Mode, Sandbox};
use crate::{FrameTx, Reachable, lock, outputs_globs, short_command, slug, workspace_key};
use anyhow::{Context, Result, anyhow, bail};
use sc_config::{Config, Paths};
use sc_proto::api::{Candidate, JobEvent, JobSummary, NodeStatus, RunRequest};
use sc_proto::codec::to_cbor;
use sc_proto::{
	Capability, FRAME_ROOM, FileEntry, JobFrame, JobId, JobMsg, JobSpec, MAX_LIST_PARTS, Requirement, StashEntry,
	now_ms, split_list,
};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::{mpsc, watch};

/// How long the origin waits for a woken node to come online.
pub const WAKE_WAIT: Duration = Duration::from_secs(180);
const POLL: Duration = Duration::from_millis(250);
const MB: f64 = 1024.0 * 1024.0;

/// Jobs this node asked for.
pub struct Origin {
	s: Arc<Shared>,
}

struct Shared {
	cfg: Arc<Config>,
	paths: Paths,
	tx: FrameTx,
	reachable: Reachable,
	jobs: Mutex<HashMap<JobId, Entry>>,
	synced: Mutex<HashSet<(String, String)>>,
	kept: Mutex<HashMap<JobId, StashEntry>>,
}

struct Entry {
	executor: String,
	frames: Option<mpsc::UnboundedSender<JobMsg>>,
	kill: KillTx,
	summary: JobSummary,
}

enum Outcome {
	Done,
	Rejected(String),
}

/// What `prepare` found for a run.
struct Plan {
	root: PathBuf,
	cwd_abs: PathBuf,
	cwd: String,
	manifest: Vec<FileEntry>,
	total: u64,
	ws: String,
	cands: Vec<Candidate>,
}

/// What one run needs everywhere.
struct Ctx<'a> {
	job: JobId,
	root: PathBuf,
	cwd_abs: PathBuf,
	events: &'a mpsc::Sender<JobEvent>,
	/// This node's capabilities (its sandboxes among them), from its own entry in the node list.
	caps: Vec<Capability>,
}

impl Origin {
	/// One per daemon.
	pub fn new(cfg: Arc<Config>, paths: Paths, tx: FrameTx, reachable: Reachable) -> Self {
		Self {
			s: Arc::new(Shared {
				cfg,
				paths,
				tx,
				reachable,
				jobs: Mutex::new(HashMap::new()),
				synced: Mutex::new(HashSet::new()),
				kept: Mutex::new(HashMap::new()),
			}),
		}
	}

	/// Run a job to the end: build the manifest, place it (`nodes` from the mesh, including this node), submit,
	/// answer `Need`s, stream `JobEvent`s into `events`, write artefacts under the root. On `Rejected` it tries
	/// the next candidate. Returns after `Done`, a failure, or cancellation; a failure is also sent as
	/// `JobEvent::Failed`. The job id is the one in `JobEvent::Placed`.
	pub async fn run(&self, req: RunRequest, nodes: Vec<NodeStatus>, events: mpsc::Sender<JobEvent>) -> Result<()> {
		let job = JobId::random();
		let kill: KillTx = Arc::new(watch::channel(None).0);
		let summary = JobSummary {
			job: job.to_string(),
			origin: self.s.cfg.name.clone(),
			command: short_command(&req.argv, req.shell.as_deref()),
			state: "placing".into(),
			started_ms: now_ms(),
			..Default::default()
		};
		lock(&self.s.jobs).insert(
			job,
			Entry {
				executor: String::new(),
				frames: None,
				kill,
				summary,
			},
		);
		let r = self.s.run(job, &req, nodes, &events).await;
		lock(&self.s.jobs).remove(&job);
		if let Err(e) = &r {
			let _ = events
				.send(JobEvent::Failed {
					reason: format!("{e:#}"),
				})
				.await;
		}
		r
	}

	/// `run --dry-run`: every node ranked for `req` exactly as a run would rank them, the excluded ones with why.
	pub async fn plan(&self, req: &RunRequest, nodes: &[NodeStatus]) -> Result<Vec<Candidate>> {
		Ok(self.s.prepare(req, nodes).await?.cands)
	}

	/// A frame for one of this node's jobs arrived from `executor`.
	pub fn deliver(&self, executor: &str, frame: JobFrame) {
		match lock(&self.s.jobs).get(&frame.job) {
			Some(Entry {
				executor: x,
				frames: Some(f),
				..
			}) if x == executor => {
				let _ = f.send(frame.msg);
			}
			_ => tracing::debug!("dropping a frame for job {:?} from {executor}", frame.job),
		}
	}

	/// Cancel one of this node's jobs.
	pub fn cancel(&self, job: JobId) -> bool {
		lock(&self.s.jobs)
			.get(&job)
			.map(|e| set_kill(&e.kill, Kill::Cancel))
			.is_some()
	}

	/// Jobs this node asked for that are still running.
	pub fn running(&self) -> Vec<JobSummary> {
		let now = now_ms();
		lock(&self.s.jobs)
			.values()
			.map(|e| JobSummary {
				ms: now.saturating_sub(e.summary.started_ms),
				..e.summary.clone()
			})
			.collect()
	}

	/// The stashed item a `keep_remote` job left on its executor (taken once, after `run` returned), so the daemon
	/// can record it and answer `ApiResponse::Kept`. `source` is the folder the files would have gone to.
	pub fn take_kept(&self, job: JobId) -> Option<StashEntry> {
		lock(&self.s.kept).remove(&job)
	}
}

impl Shared {
	fn kill_rx(&self, job: JobId) -> Result<watch::Receiver<Option<Kill>>> {
		Ok(lock(&self.jobs).get(&job).context("job vanished")?.kill.subscribe())
	}

	fn update(&self, job: JobId, f: impl FnOnce(&mut Entry)) {
		if let Some(e) = lock(&self.jobs).get_mut(&job) {
			f(e);
		}
	}

	/// The folders, the manifest and the ranked nodes a run starts from.
	async fn prepare(&self, req: &RunRequest, nodes: &[NodeStatus]) -> Result<Plan> {
		let me = &self.cfg.name;
		let root = PathBuf::from(&req.root);
		if !root.is_absolute() {
			bail!("the root must be an absolute path")
		}
		let cwd_abs = if req.cwd.is_empty() {
			root.clone()
		} else {
			PathBuf::from(&req.cwd)
		};
		let cwd = cwd_abs
			.strip_prefix(&root)
			.ok()
			.and_then(sc_config::os::rel_string)
			.ok_or_else(|| anyhow!("cwd {} is not inside the root {}", cwd_abs.display(), root.display()))?;
		if !cwd.is_empty() {
			fsx::check_rel(&cwd).context("cwd")?;
		}
		let manifest = if req.no_inputs {
			Vec::new()
		} else {
			let (r, c) = (root.clone(), self.paths.hash_cache());
			tokio::task::spawn_blocking(move || crate::manifest::build(&r, &c)).await??
		};
		let total: u64 = manifest.iter().map(|e| e.size).sum();
		let ws = workspace_key(me, &root);
		let synced = lock(&self.synced).clone();
		let cands = place(nodes, me, req, total as f64 / MB, &|n: &str| {
			synced.contains(&(n.to_string(), ws.clone()))
		});
		Ok(Plan {
			root,
			cwd_abs,
			cwd,
			manifest,
			total,
			ws,
			cands,
		})
	}

	async fn run(
		&self,
		job: JobId,
		req: &RunRequest,
		nodes: Vec<NodeStatus>,
		events: &mpsc::Sender<JobEvent>,
	) -> Result<()> {
		let me = self.cfg.name.clone();
		let Plan {
			root,
			cwd_abs,
			cwd,
			manifest,
			total,
			ws,
			mut cands,
		} = self.prepare(req, &nodes).await?;
		let synced = lock(&self.synced).clone();
		let cached = |n: &str| synced.contains(&(n.to_string(), ws.clone()));
		if !cands.iter().any(|c| c.eligible) {
			cands = vec![
				self.wake(job, &nodes, req, total as f64 / MB, &cached)
					.await?
					.ok_or_else(|| no_node(&cands))?,
			];
		}
		let mut spec = JobSpec {
			argv: req.argv.clone(),
			shell: req.shell.clone(),
			needs: req.needs.clone(),
			env: req.env.clone(),
			workspace: ws,
			cwd,
			manifest,
			manifest_parts: 0,
			outputs: req.outputs.clone(),
			return_changed: req.return_changed,
			timeout_s: req.timeout_s,
			mem_mb: req.mem_mb,
			disk_mb: req.disk_mb,
			no_inputs: req.no_inputs,
			keep_remote: req.keep_remote,
			queue_s: req.queue_s,
			ts_ms: now_ms(),
			sandbox: req.sandbox,
		};
		let ctx = Ctx {
			job,
			root,
			cwd_abs,
			events,
			caps: nodes
				.iter()
				.find(|n| n.info.name == me)
				.map(|n| n.info.caps.clone())
				.unwrap_or_default(),
		};
		let mut refused = Vec::new();
		for c in cands.into_iter().filter(|c| c.eligible) {
			let ev = JobEvent::Placed {
				job,
				node: c.node.clone(),
				score: c.score,
				runner: c.runner.clone(),
			};
			let _ = events.send(ev).await;
			if c.node == me {
				return self.run_here(&ctx, &spec).await;
			}
			if total > self.cfg.jobs.max_upload_mb.saturating_mul(1 << 20) {
				bail!(
					"{:.0} MB to send is over jobs.max_upload_mb ({})",
					total as f64 / MB,
					self.cfg.jobs.max_upload_mb
				)
			}
			spec.ts_ms = now_ms();
			match self.attempt(&ctx, &c.node, &spec).await? {
				Outcome::Done => return Ok(()),
				Outcome::Rejected(r) => refused.push(format!("{}: {r}", c.node)),
			}
		}
		bail!("every node refused the job ({})", refused.join("; "))
	}

	/// Run on this node, in place in the cwd: no sync, no artefacts.
	async fn run_here(&self, ctx: &Ctx<'_>, spec: &JobSpec) -> Result<()> {
		let path_env = std::env::var("PATH").unwrap_or_default();
		let needs: Vec<Requirement> = spec
			.needs
			.iter()
			.map(|s| Requirement::parse(s))
			.collect::<Result<_>>()?;
		let n = self.cfg.cpus_per_job(run::ncpus());
		let (root, cwd) = if spec.no_inputs {
			(ctx.cwd_abs.as_path(), "")
		} else {
			(ctx.root.as_path(), spec.cwd.as_str())
		};
		let runner = runner_for(&self.cfg, &needs);
		let mode =
			sandbox::mode(&self.cfg, &path_env, Some(&ctx.caps), spec.sandbox, runner).map_err(|e| anyhow!(e))?;
		let sb = match &mode {
			Mode::Sandbox(b) => Some(Sandbox::new(b.clone(), &self.cfg.sandbox, root, ctx.job)),
			_ => None,
		};
		let no_env = BTreeMap::new();
		let j = Job {
			launch: Launch {
				path_env: &path_env,
				nice: self.cfg.jobs.nice,
				cpus: Some(run::cpu_list(0, n)),
				jobs: n,
				env: if matches!(mode, Mode::Runner) {
					&no_env
				} else {
					&spec.env
				},
				sandbox: sb.as_ref(),
				shell: self.cfg.jobs.shell,
			},
			root,
			cwd,
			argv: &spec.argv,
			shell: spec.shell.as_deref(),
			name: slug(&self.cfg.name, &spec.workspace, ctx.job),
			runner,
		};
		let me = self.cfg.name.clone();
		self.update(ctx.job, |e| {
			e.executor = me.clone();
			e.summary.executor = me.clone();
			e.summary.state = "running".into();
		});
		let mut kill = self.kill_rx(ctx.job)?;
		let kill_tx = lock(&self.jobs)
			.get(&ctx.job)
			.map(|e| e.kill.clone())
			.context("job vanished")?;
		let limit = spec
			.timeout_s
			.map_or(self.cfg.jobs.max_runtime_s, |t| t.min(self.cfg.jobs.max_runtime_s));
		let timer = run::kill_after(&kill_tx, limit);
		let mut sink = Sink::Local {
			tx: ctx.events.clone(),
			node: me,
		};
		let r = run::execute(&j, &mut sink, &mut kill).await;
		timer.abort();
		match r {
			Ok(()) => Ok(()),
			Err(Stop::Kill(Kill::Timeout)) => bail!("timed out after {limit} s"),
			Err(Stop::Kill(_)) => bail!("cancelled"),
			Err(Stop::Fail(r)) => bail!(r),
		}
	}

	/// Wake the best node that would be eligible if it were online and has a `wake` command, and wait for it.
	async fn wake(
		&self,
		job: JobId,
		nodes: &[NodeStatus],
		req: &RunRequest,
		transfer_mb: f64,
		cached: &(dyn Fn(&str) -> bool + Sync),
	) -> Result<Option<Candidate>> {
		let wakeable = |n: &NodeStatus| !n.online && self.cfg.peer(&n.info.name).is_some_and(|p| p.wake.is_some());
		let woken: Vec<NodeStatus> = nodes
			.iter()
			.map(|n| NodeStatus {
				online: n.online || wakeable(n),
				..n.clone()
			})
			.collect();
		let Some(best) = place(&woken, &self.cfg.name, req, transfer_mb, cached)
			.into_iter()
			.find(|c| c.eligible)
		else {
			return Ok(None);
		};
		let Some(cmd) = self.cfg.peer(&best.node).and_then(|p| p.wake.clone()) else {
			return Ok(None);
		};
		tracing::info!("waking {} for a job", best.node);
		let env = Default::default();
		let path_env = std::env::var("PATH").unwrap_or_default();
		let launch = Launch {
			path_env: &path_env,
			nice: 0,
			cpus: None,
			jobs: 1,
			env: &env,
			sandbox: None,
			shell: self.cfg.jobs.shell,
		};
		let dir = std::env::temp_dir();
		if !run::run_plain(&launch, &cmd, &dir).await {
			tracing::warn!("the wake command for {} failed", best.node);
		}
		let mut kill = self.kill_rx(job)?;
		let wait = async {
			let t = Instant::now();
			while t.elapsed() < WAKE_WAIT {
				if (self.reachable)(&best.node) {
					return true;
				}
				tokio::time::sleep(POLL).await;
			}
			false
		};
		match run::or_kill(&mut kill, wait).await {
			Ok(true) => Ok(Some(best)),
			Ok(false) => bail!(
				"{} did not come online within {} s after its wake command",
				best.node,
				WAKE_WAIT.as_secs()
			),
			Err(_) => bail!("cancelled"),
		}
	}

	/// One executor's part of the job, from `Submit` to `Done`.
	async fn attempt(&self, ctx: &Ctx<'_>, node: &str, spec: &JobSpec) -> Result<Outcome> {
		let (ftx, mut frx) = mpsc::unbounded_channel();
		self.update(ctx.job, |e| {
			e.executor = node.into();
			e.frames = Some(ftx);
			e.summary.executor = node.into();
			e.summary.state = "submitted".into();
		});
		let mut kill = self.kill_rx(ctx.job)?;
		let mut sink = Sink::remote(self.tx.clone(), node, ctx.job);
		for m in submit_frames(spec)? {
			sink.send(m).await;
		}
		let by_path: HashMap<&str, &FileEntry> = spec.manifest.iter().map(|e| (e.path.as_str(), e)).collect();
		let target = if spec.no_inputs {
			ctx.cwd_abs.clone()
		} else {
			ctx.root.clone()
		};
		let globs = outputs_globs(&spec.outputs)?;
		let mut hashes: Option<HashCache> = None;
		let mut inc = Incoming::default();
		let mut accepted = false;
		let grace = Duration::from_secs(self.cfg.jobs.orphan_grace_s);
		let mut last_seen = Instant::now();
		let mut tick = tokio::time::interval(POLL);
		let ev = |e: JobEvent| ctx.events.send(e);
		loop {
			let msg = tokio::select! {
				m = frx.recv() => m.context("the job's frames stopped")?,
				_ = tick.tick() => {
					if (self.reachable)(node) {
						last_seen = Instant::now();
					} else if last_seen.elapsed() >= grace {
						bail!("lost {node} for {} s", grace.as_secs())
					}
					continue;
				}
				_ = run::killed(&mut kill) => {
					sink.send(JobMsg::Cancel).await;
					bail!("cancelled")
				}
			};
			match msg {
				JobMsg::Rejected { reason } if !accepted => return Ok(Outcome::Rejected(reason)),
				JobMsg::Accepted { .. } => {
					accepted = true;
					self.update(ctx.job, |e| e.summary.state = "syncing".into());
				}
				JobMsg::Queued { ahead } => {
					tracing::info!("job {:?} queued on {node} behind {ahead}", ctx.job);
					let _ = ev(JobEvent::Queued { ahead }).await;
				}
				JobMsg::Need { paths } => {
					let files: Vec<&FileEntry> = paths
						.iter()
						.filter_map(|p| by_path.get(p.as_str()).copied())
						.filter(|e| e.link.is_none())
						.collect();
					let _ = ev(JobEvent::Syncing {
						files: files.len() as u64,
						bytes: files.iter().map(|e| e.size).sum(),
					})
					.await;
					for e in files {
						if let Err(err) = run::send_file(&mut sink, &ctx.root, &e.path, e.size).await {
							sink.send(JobMsg::Cancel).await;
							bail!("sending {}: {err}", e.path)
						}
					}
					sink.send(JobMsg::InputsDone).await;
				}
				m @ (JobMsg::Started { .. } | JobMsg::Output { .. } | JobMsg::Exited { .. }) => {
					if let JobMsg::Exited { code, .. } = &m {
						let code = *code;
						self.update(ctx.job, |e| {
							e.summary.code = code;
							e.summary.state = "exited".into();
						});
					}
					if let Some(e) = to_event(node, m) {
						let _ = ev(e).await;
					}
				}
				JobMsg::Artefacts { files } => {
					for mut e in files {
						let path = e.path.clone();
						let was = by_path.get(path.as_str()).copied();
						match artefact_ok(&e, spec, &globs, was) {
							Err(why) => {
								let _ = ev(JobEvent::Skipped { path, reason: why }).await;
							}
							Ok(asked) => match &e.link {
								Some(t) => {
									let r = write_link(&target, &e.path, t);
									let _ = ev(match r {
										Ok(()) => JobEvent::Artefact { path, size: 0 },
										Err(err) => JobEvent::Skipped {
											path,
											reason: format!("{err:#}"),
										},
									})
									.await;
								}
								None => {
									// Exec bits only where the manifest had them, unless `outputs` asked for it.
									if !asked {
										e.mode &= !0o111 | was.map_or(0, |w| w.mode & 0o111);
									}
									inc.expect(e)
								}
							},
						}
					}
				}
				JobMsg::Blob {
					path,
					offset,
					data,
					last,
				} => {
					if !inc.expects(&path) {
						tracing::debug!("ignoring data for {path:?} from {node}: not announced or refused");
						continue;
					}
					let arrived = match inc.blob(&target, &path, offset, &data, last) {
						Ok(a) => a,
						Err(err) => {
							let _ = ev(JobEvent::Skipped {
								path,
								reason: format!("{err:#}"),
							})
							.await;
							continue;
						}
					};
					let Some(a) = arrived else { continue };
					let cache = hashes.get_or_insert_with(|| HashCache::load(&self.paths.hash_cache()));
					let size = a.entry.size;
					let event = if changed_locally(&target, by_path.get(path.as_str()).copied(), cache) {
						JobEvent::Skipped {
							path,
							reason: "changed here during the job".into(),
						}
					} else {
						match a.place() {
							Ok(()) => JobEvent::Artefact { path, size },
							Err(err) => JobEvent::Skipped {
								path,
								reason: format!("{err:#}"),
							},
						}
					};
					let _ = ev(event).await;
				}
				JobMsg::Kept { mut entry } => {
					entry.source = vec![target.to_string_lossy().into_owned()];
					lock(&self.kept).insert(ctx.job, entry);
				}
				JobMsg::Done => {
					lock(&self.synced).insert((node.to_string(), spec.workspace.clone()));
					return Ok(Outcome::Done);
				}
				JobMsg::Error { reason } => bail!("{node}: {reason}"),
				other => tracing::debug!("ignoring {other:?} from {node}"),
			}
		}
	}
}

fn no_node(cands: &[Candidate]) -> anyhow::Error {
	let why: Vec<String> = cands
		.iter()
		.map(|c| format!("{}: {}", c.node, c.notes.join(", ")))
		.collect();
	anyhow!(
		"no node can run this job ({})",
		if why.is_empty() {
			"no nodes known".into()
		} else {
			why.join("; ")
		}
	)
}

/// Whether an artefact may be written here: a safe path, something this job asked for, and nothing that would run
/// code here unasked. Without a match in `outputs`, only files the manifest listed (`was`) come back, never a
/// hidden path (`.envrc`, `.cargo/config.toml`), and a no-inputs job brings back only top-level, non-hidden
/// regular files. `Ok(true)` when `outputs` asked for it by name.
fn artefact_ok(
	e: &FileEntry,
	spec: &JobSpec,
	globs: &globset::GlobSet,
	was: Option<&FileEntry>,
) -> Result<bool, String> {
	fsx::check_rel(&e.path).map_err(|e| e.to_string())?;
	if let Some(t) = &e.link {
		fsx::check_link(&e.path, t).map_err(|e| e.to_string())?;
	}
	if globs.is_match(&e.path) {
		return Ok(true);
	}
	let hidden = e.path.split('/').any(|c| c.starts_with('.'));
	if spec.no_inputs {
		if !spec.outputs.is_empty() {
			return Err("not asked for".into());
		}
		if hidden || e.path.contains('/') || e.link.is_some() {
			return Err("only top-level files come back without --out".into());
		}
		if cfg!(windows) && windows_runs(&e.path) {
			return Err("a file Windows would run comes back only with --out".into());
		}
		return Ok(false);
	}
	if !spec.return_changed {
		return Err("not asked for".into());
	}
	if hidden {
		return Err("a hidden path comes back only with --out".into());
	}
	if was.is_none() {
		return Err("a new file comes back only with --out".into());
	}
	Ok(false)
}

/// Whether Windows runs or opens `name` as code by its extension; `cmd` even runs such a file from the current
/// folder before `PATH` (`git.exe` landing in a project would replace git there).
fn windows_runs(name: &str) -> bool {
	const RUN: [&str; 18] = [
		"exe", "com", "bat", "cmd", "ps1", "scr", "lnk", "vbs", "vbe", "js", "jse", "wsf", "wsh", "msc", "msi", "hta",
		"cpl", "pif",
	];
	// Windows ignores trailing dots and spaces, but `check_rel` already refuses such names.
	name.rsplit_once('.')
		.is_some_and(|(_, ext)| RUN.iter().any(|r| r.eq_ignore_ascii_case(ext)))
}

/// `Submit(spec)`, or when its manifest does not fit one frame, a `Submit` with the first part and
/// `ManifestPart`s for the rest.
fn submit_frames(spec: &JobSpec) -> Result<Vec<JobMsg>> {
	if to_cbor(spec)?.len() <= FRAME_ROOM {
		return Ok(vec![JobMsg::Submit(spec.clone())]);
	}
	let mut parts = split_list(spec.manifest.clone()).into_iter();
	let head = JobSpec {
		manifest: parts.next().unwrap_or_default(),
		manifest_parts: parts.len() as u32,
		..spec.clone()
	};
	if head.manifest_parts > MAX_LIST_PARTS {
		bail!(
			"{} files are too many for one job: add ignore rules or run from a smaller folder",
			spec.manifest.len()
		)
	}
	Ok(std::iter::once(JobMsg::Submit(head))
		.chain(parts.map(|files| JobMsg::ManifestPart { files }))
		.collect())
}

/// Whether a file that was in the manifest is no longer what the manifest says.
fn changed_locally(root: &Path, was: Option<&FileEntry>, cache: &mut HashCache) -> bool {
	let Some(was) = was else { return false };
	let abs = root.join(&was.path);
	match fs::symlink_metadata(&abs) {
		Ok(m) if m.is_symlink() => fs::read_link(&abs).ok().and_then(|t| t.to_str().map(String::from)) != was.link,
		Ok(m) if m.is_file() => was.link.is_some() || !cache.hash(&abs, &m).is_ok_and(|h| h[..] == was.hash[..]),
		_ => true,
	}
}

fn write_link(root: &Path, rel: &str, target: &str) -> Result<()> {
	let abs = fsx::prepare(root, rel)?;
	if fs::symlink_metadata(&abs).is_ok_and(|m| m.is_dir()) {
		bail!("a folder is in the way")
	}
	let _ = fs::remove_file(&abs);
	sc_config::os::symlink(target, &abs)?;
	Ok(())
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn a_no_inputs_job_brings_back_nothing_windows_would_run_unasked() {
		assert!(windows_runs("git.exe") && windows_runs("Setup.MSI") && windows_runs("run.Ps1"));
		assert!(!windows_runs("out.txt") && !windows_runs("exe") && !windows_runs("report.exe.txt"));
		let spec = JobSpec {
			no_inputs: true,
			..Default::default()
		};
		let file = |path: &str| FileEntry {
			path: path.into(),
			..Default::default()
		};
		let none = globset::GlobSet::empty();
		assert_eq!(artefact_ok(&file("out.txt"), &spec, &none, None), Ok(false));
		let exe = artefact_ok(&file("git.exe"), &spec, &none, None);
		assert_eq!(exe.is_err(), cfg!(windows), "{exe:?}");
		let asked = JobSpec {
			outputs: vec!["git.exe".into()],
			..spec
		};
		let globs = outputs_globs(&asked.outputs).unwrap();
		assert_eq!(
			artefact_ok(&file("git.exe"), &asked, &globs, None),
			Ok(true),
			"--out names it"
		);
	}
}
