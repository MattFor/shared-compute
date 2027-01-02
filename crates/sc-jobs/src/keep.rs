//! Keepers (DESIGN.md, Jobs, Keepers): a process of its own for each detached job, which runs the command, writes what
//! it says to a folder and outlives the daemon; and the daemon's view of that folder.

use crate::run::{self, Job, Kill, KillRx, KillTx, Launch, Limit, LimitTx, Sink, Stop, set_kill};
use crate::sandbox::Sandbox;
use crate::{fsx, lock, resume};
use anyhow::{Context, Result, bail};
use sc_config::{CapabilityConfig, JobShell, Paths, os};
use sc_proto::codec::{from_cbor, to_cbor};
use sc_proto::{JobId, JobMsg, Stream};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::watch;

/// In the folder of a job: what the keeper runs (gone once it read it), what the daemon goes on with, the daemon's
/// word to the keeper, the keeper's sign of life, the output, what is in it in order, and the end.
const ORDERS: &str = "orders";
const JOB: &str = "job";
const CONTROL: &str = "control";
const LOCK: &str = "lock";
pub(crate) const OUT: &str = "out";
const INDEX: &str = "index";
const END: &str = "end";
/// The sandbox of a job in podman, whose container outlives a keeper that dies.
const BOX: &str = "box";
/// Beside those folders: locked as long as a daemon runs.
pub(crate) const DAEMON: &str = "daemon";

/// How often a keeper looks for a word of the daemon, and for the daemon.
const LOOK: Duration = Duration::from_millis(200);
/// How often the daemon looks for more, at first and while nothing comes.
const MORE: (Duration, Duration) = (Duration::from_millis(5), Duration::from_millis(250));
/// How long a keeper may take to start, and to end its job after a kill.
const START: Duration = Duration::from_secs(30);
const KILLED: Duration = Duration::from_secs(60);
/// A full disk: a keeper tries again this often to write what must not be lost.
const AGAIN: Duration = Duration::from_secs(2);
/// Bytes of the index read at once, and most of one entry (a command's text is never in it).
const PIECE: usize = 1 << 20;
const MAX_ENTRY: usize = 16 << 20;
/// The index begins with the length the output had before the keeper.
const HEAD: u64 = 8;
/// Where the entries of an index begin.
pub(crate) const FROM: u64 = HEAD;

/// All that a keeper needs to run its job's command.
#[derive(Serialize, Deserialize)]
pub(crate) struct Orders {
	pub job: JobId,
	path_env: String,
	nice: i32,
	cpus: Option<String>,
	jobs: u32,
	mem_mb: Option<u64>,
	env: BTreeMap<String, String>,
	sandbox: Option<Sandbox>,
	shell_kind: JobShell,
	root: PathBuf,
	cwd: String,
	argv: Vec<String>,
	shell: Option<String>,
	name: String,
	runner: Option<CapabilityConfig>,
	cgroup: Option<os::CgroupKill>,
	/// How much of the time limit went before the command.
	spent: Duration,
}

impl Orders {
	pub(crate) fn of(job: JobId, j: &Job<'_>, cg: Option<&os::CgroupKill>, limit: &Limit) -> Self {
		let l = &j.launch;
		Self {
			job,
			path_env: l.path_env.into(),
			nice: l.nice,
			cpus: l.cpus.clone(),
			jobs: l.jobs,
			mem_mb: l.mem_mb,
			env: l.env.clone(),
			sandbox: l.sandbox.cloned(),
			shell_kind: l.shell,
			root: j.root.into(),
			cwd: j.cwd.into(),
			argv: j.argv.into(),
			shell: j.shell.map(Into::into),
			name: j.name.clone(),
			runner: j.runner.cloned(),
			cgroup: cg.map(|c| c.of_job(&job.to_string())),
			spent: limit.spent(),
		}
	}

	fn job(&self) -> Job<'_> {
		Job {
			launch: Launch {
				path_env: &self.path_env,
				nice: self.nice,
				cpus: self.cpus.clone(),
				jobs: self.jobs,
				mem_mb: self.mem_mb,
				env: &self.env,
				sandbox: self.sandbox.as_ref(),
				shell: self.shell_kind,
			},
			root: &self.root,
			cwd: &self.cwd,
			argv: &self.argv,
			shell: self.shell.as_deref(),
			name: self.name.clone(),
			runner: self.runner.as_ref(),
		}
	}
}

/// What the daemon asks of a keeper, as a whole each time, by rename.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub(crate) struct Control {
	pub kill: Option<Kill>,
	/// The time limit in force, and how often it changed.
	pub secs: u64,
	pub turn: u32,
	/// Most output kept, in MB.
	pub log_mb: u64,
	/// How long the job goes on with no daemon here.
	pub grace_s: u64,
}

#[derive(Serialize, Deserialize)]
enum How {
	Done,
	Kill(Kill),
	Fail(String),
	Lost(String),
}

/// How a job ended, and the length of the index then: one that is shorter was cut off by a power cut.
#[derive(Serialize, Deserialize)]
struct End {
	index: u64,
	how: How,
}

/// The output of a job on disk as its keeper writes it: the bytes in `out`, and for each piece its stream and length in
/// the index, between them the messages about the command.
pub(crate) struct Tape {
	mark: String,
	out: File,
	index: File,
	/// The lengths of both.
	at: (u64, u64),
	max_mb: Arc<AtomicU64>,
	/// Output is no longer kept, and the log said so.
	full: bool,
}

impl Tape {
	/// Creating the index says that the keeper runs: there is never a second one for a folder.
	fn create(dir: &Path, max_mb: Arc<AtomicU64>) -> Result<Self> {
		let mut o = OpenOptions::new();
		let out = os::private_file(o.create(true).truncate(false).write(true)).open(dir.join(OUT))?;
		let from = out.metadata()?.len();
		let mut o = OpenOptions::new();
		let mut index = os::private_file(o.create_new(true).write(true)).open(dir.join(INDEX))?;
		index.write_all(&from.to_le_bytes())?;
		Ok(Self {
			mark: mark_of(dir),
			out,
			index,
			at: (from, HEAD),
			max_mb,
			full: false,
		})
	}

	pub(crate) fn mark(&self) -> String {
		self.mark.clone()
	}

	/// Write `b` whole at the end of `f`, which is `len` long, or nothing.
	fn add(f: &mut File, len: &mut u64, b: &[u8]) -> std::io::Result<()> {
		f.seek(SeekFrom::Start(*len))?;
		f.write_all(b).inspect_err(|_| _ = f.set_len(*len))?;
		*len += b.len() as u64;
		Ok(())
	}

	fn entry(&mut self, kind: u8, len: usize, data: &[u8]) -> std::io::Result<()> {
		let mut b = vec![kind];
		b.extend((len as u32).to_le_bytes());
		b.extend(data);
		Self::add(&mut self.index, &mut self.at.1, &b)
	}

	/// Keep `msg`. Output past the cap, or that does not go to disk, is dropped and the log says so once; any other
	/// message waits for the disk.
	pub(crate) async fn put(&mut self, msg: JobMsg) {
		let msg = match msg {
			JobMsg::Output { .. } if self.full => return,
			JobMsg::Output { stream, mut data } => {
				let max_mb = self.max_mb.load(Ordering::Relaxed);
				// The index counts too: output in tiny pieces is mostly index.
				let room = max_mb.saturating_mul(1 << 20).saturating_sub(self.at.0 + self.at.1) as usize;
				let mut why = (data.len() > room).then(|| format!("past {max_mb} MB (jobs.detach_log_mb)"));
				data.truncate(room);
				let (out, index) = self.at;
				let wrote = Self::add(&mut self.out, &mut self.at.0, &data)
					.and_then(|()| self.entry((stream == Stream::Stderr).into(), data.len(), &[]));
				if let Err(e) = wrote {
					let _ = self.out.set_len(out);
					self.at = (out, index);
					why = Some(format!("that this node cannot write ({e})"));
				}
				let Some(why) = why else { return };
				self.full = true;
				JobMsg::Output {
					stream: Stream::Stderr,
					data: format!("shared-compute: output {why} is dropped from here on\n").into_bytes(),
				}
			}
			m => m,
		};
		let Ok(b) = to_cbor(&msg) else { return };
		while self.entry(2, b.len(), &b).is_err() {
			tokio::time::sleep(AGAIN).await;
		}
	}
}

/// The keeper: run the job whose folder is `dir` to its end. An error: it never began.
pub fn keep(dir: &Path) -> Result<()> {
	os::detach_session();
	tokio::runtime::Builder::new_current_thread()
		.enable_all()
		.build()?
		.block_on(run(dir))
}

pub(crate) async fn run(dir: &Path) -> Result<()> {
	os::check_owned(dir, None)?;
	// A daemon that takes the folder away holds the lock while it does, so the orders are read under it.
	let _alive = lock_file(&dir.join(LOCK), true)?.context("this job has a keeper")?;
	let orders: Orders = from_cbor(&fs::read(dir.join(ORDERS))?)?;
	let control = read_control(dir).context("no control file")?;
	let mb = Arc::new(AtomicU64::new(control.log_mb));
	let tape = Tape::create(dir, mb.clone())?;
	let _ = fs::remove_file(dir.join(ORDERS));
	let kill: KillTx = Arc::new(watch::channel(None).0);
	let limit = run::limit_after(control.secs, orders.spent);
	let timer = run::kill_after(&kill, &limit);
	let alone = Arc::new(AtomicBool::new(false));
	let watcher = tokio::spawn(listen(
		dir.to_path_buf(),
		control.clone(),
		(kill.clone(), limit.clone(), mb),
		alone.clone(),
	));
	limit.send_modify(Limit::began);
	let mut sink = Sink::Tape(tape);
	let r = run::execute_with(&orders.job(), &mut sink, &mut kill.subscribe(), orders.cgroup.as_ref()).await;
	timer.abort();
	watcher.abort();
	let how = match r {
		Ok(_) => How::Done,
		Err(Stop::Kill(Kill::Orphan)) if alone.load(Ordering::Relaxed) => {
			How::Lost("no daemon ran on this node for jobs.detach_grace_s, killed".into())
		}
		Err(Stop::Kill(k)) => How::Kill(k),
		Err(Stop::Fail(why)) => How::Fail(why),
		Err(Stop::Lost(why)) => How::Lost(why),
	};
	let index = match &sink {
		Sink::Tape(t) => t.at.1,
		_ => 0,
	};
	let end = to_cbor(&End { index, how })?;
	while dir.exists() && resume::put(&dir.join(END), &end).is_err() {
		tokio::time::sleep(AGAIN).await;
	}
	Ok(())
}

/// Take the lock `p` (made when it is not there), or `None` while another process has it.
fn lock_file(p: &Path, alone: bool) -> std::io::Result<Option<File>> {
	let mut o = OpenOptions::new();
	let f = os::private_file(o.create(true).truncate(false).read(true).write(true)).open(p)?;
	let got = if alone { f.try_lock() } else { f.try_lock_shared() };
	match got {
		Ok(()) => Ok(Some(f)),
		Err(fs::TryLockError::WouldBlock) => Ok(None),
		Err(fs::TryLockError::Error(e)) => Err(e),
	}
}

fn read_control(dir: &Path) -> Option<Control> {
	from_cbor(&resume::read(&dir.join(CONTROL), 64 << 10)?).ok()
}

/// Do what the daemon asks in `control`, and end the job when its folder is gone or no daemon came for the grace.
async fn listen(
	dir: PathBuf,
	mut control: Control,
	(kill, limit, mb): (KillTx, LimitTx, Arc<AtomicU64>),
	alone: Arc<AtomicBool>,
) {
	let daemon = dir.with_file_name(DAEMON);
	let (mut seen, mut last) = (None, Instant::now());
	for n in 0u64.. {
		match fs::metadata(dir.join(CONTROL)) {
			Ok(m) => {
				let now = Some(os::stamp(&m));
				if seen != now
					&& let Some(c) = read_control(&dir)
				{
					seen = now;
					if let Some(k) = c.kill {
						set_kill(&kill, k);
					}
					if c.turn != control.turn {
						limit.send_modify(|l| l.change(c.secs));
					}
					mb.store(c.log_mb, Ordering::Relaxed);
					control = c;
				}
			}
			Err(e) if e.kind() == std::io::ErrorKind::NotFound => return set_kill(&kill, Kill::Cancel),
			Err(_) => {}
		}
		if n % 5 == 0 {
			// Where the lock says nothing, a daemon is taken to run.
			if !matches!(lock_file(&daemon, false), Ok(Some(_))) {
				last = Instant::now();
			} else if last.elapsed().as_secs() >= control.grace_s {
				alone.store(true, Ordering::Relaxed);
				return set_kill(&kill, Kill::Orphan);
			}
		}
		tokio::time::sleep(LOOK).await;
	}
}

/// What a node needs to start keepers.
pub(crate) struct Keepers {
	exe: PathBuf,
	dir: PathBuf,
	/// What they run. Found for the first one: a copy of this program takes Windows seconds, and a start waits for none.
	program: tokio::sync::OnceCell<PathBuf>,
	/// Locked while this daemon runs.
	_daemon: File,
}

impl Keepers {
	/// With `exe`, this program, which runs [`keep`] as `exe keep DIR`.
	pub(crate) fn new(exe: PathBuf, paths: &Paths) -> Result<Self> {
		let dir = paths.spool();
		fsx::private_dir(&dir)?;
		let mut o = OpenOptions::new();
		let daemon = os::private_file(o.create(true).truncate(false).read(true).write(true)).open(dir.join(DAEMON))?;
		// A keeper that looks for a daemon holds it for a moment.
		let since = Instant::now();
		while let Err(e) = daemon.try_lock() {
			if since.elapsed() > LOOK * 10 {
				bail!("{}: {e}", dir.join(DAEMON).display())
			}
			std::thread::sleep(Duration::from_millis(5));
		}
		Ok(Self {
			exe,
			dir,
			program: tokio::sync::OnceCell::new(),
			_daemon: daemon,
		})
	}

	async fn program(&self) -> &Path {
		let find = || async {
			let (exe, dir) = (self.exe.clone(), self.dir.clone());
			let found = tokio::task::spawn_blocking(move || os::keeper_program(&exe, &dir)).await;
			found.unwrap_or_else(|_| self.exe.clone())
		};
		self.program.get_or_init(find).await
	}
}

/// What a keeper wrote: a piece of the output, or a message about the command.
pub(crate) enum Said {
	Output { stream: Stream, offset: u64, len: usize },
	Msg(Box<JobMsg>),
}

/// The daemon's view of a job that a keeper runs.
pub(crate) struct View {
	pub dir: PathBuf,
	index: File,
	/// How far the index was read, and where the next output begins.
	pos: u64,
	out: u64,
	/// Read and not yet understood.
	rest: Vec<u8>,
	control: Arc<Mutex<Control>>,
	limit: watch::Receiver<Limit>,
	/// Its own job scopes, and what the mark of its commands begins with.
	cg: Option<os::CgroupKill>,
	mark: String,
	/// Its container, if it is in one.
	boxed: Option<Sandbox>,
	/// Turns true when the keeper this daemon started ended.
	gone: watch::Receiver<bool>,
	killed: Option<Instant>,
}

impl View {
	/// Give the job of `orders` to a keeper in `dir`, with `job` for a later daemon. An error: no keeper runs, and none
	/// will.
	pub(crate) async fn start(
		keepers: &Keepers,
		dir: &Path,
		orders: &Orders,
		job: &impl Serialize,
		control: Control,
		limit: &LimitTx,
	) -> Result<Self> {
		fsx::private_dir(dir)?;
		resume::put(&dir.join(CONTROL), &to_cbor(&control)?)?;
		resume::put(&dir.join(JOB), &to_cbor(job)?)?;
		if let Some(b) = orders.sandbox.as_ref().filter(|b| !b.uses_mark()) {
			resume::put(&dir.join(BOX), &to_cbor(b)?)?;
		}
		resume::put(&dir.join(ORDERS), &to_cbor(orders)?)?;
		let id = orders.job.to_string();
		let unit = format!("sc-keeper-{id}");
		let (ended, gone) = watch::channel(false);
		for mut c in os::outliving(keepers.program().await, &orders.path_env, &unit) {
			c.arg("keep").arg(dir).current_dir("/").env_remove(os::RUN_MARK);
			c.stdin(Stdio::null()).stdout(Stdio::null()).stderr(Stdio::null());
			let Ok(mut child) = tokio::process::Command::from(c).spawn() else {
				continue;
			};
			let began = Instant::now();
			while !started(dir) {
				if matches!(child.try_wait(), Ok(Some(_)) | Err(_)) && !started(dir) {
					break;
				}
				// One that starts later finds no orders.
				if began.elapsed() > START
					&& let Ok(Some(_lock)) = lock_file(&dir.join(LOCK), true)
					&& !started(dir)
				{
					let _ = fs::remove_file(dir.join(ORDERS));
					bail!("its keeper did not start within {} s", START.as_secs())
				}
				tokio::time::sleep(Duration::from_millis(2)).await;
			}
			if started(dir) {
				tokio::spawn(async move {
					let _ = child.wait().await;
					ended.send_replace(true);
				});
				return Self::of(dir, orders.cgroup.clone(), control, limit, gone);
			}
		}
		let _ = fs::remove_file(dir.join(ORDERS));
		bail!("no keeper starts here")
	}

	fn of(
		dir: &Path,
		cg: Option<os::CgroupKill>,
		control: Control,
		limit: &LimitTx,
		gone: watch::Receiver<bool>,
	) -> Result<Self> {
		let mut index = File::open(dir.join(INDEX))?;
		let mut head = [0; HEAD as usize];
		index.read_exact(&mut head)?;
		let mut limit = limit.subscribe();
		limit.mark_unchanged();
		Ok(Self {
			dir: dir.into(),
			index,
			pos: HEAD,
			out: u64::from_le_bytes(head),
			rest: Vec::new(),
			control: Arc::new(Mutex::new(control)),
			limit,
			cg,
			mark: mark_of(dir),
			boxed: resume::read(&dir.join(BOX), 1 << 20).and_then(|b| from_cbor(&b).ok()),
			gone,
			killed: None,
		})
	}

	/// The job in `dir` that a daemon before this one gave to a keeper; `cg`: this node's job scopes.
	pub(crate) fn open(dir: &Path, job: JobId, cg: Option<&os::CgroupKill>, limit: &LimitTx) -> Result<Self> {
		let control = read_control(dir).context("no control file")?;
		limit.send_modify(|l| l.secs = control.secs);
		let cg = cg.map(|c| c.of_job(&job.to_string()));
		// No child of this daemon: its lock says when it ended.
		Self::of(dir, cg, control, limit, watch::channel(false).1)
	}

	/// Read the index again from its start.
	pub(crate) fn rewind(&mut self) -> Result<()> {
		let mut head = [0; HEAD as usize];
		self.index.seek(SeekFrom::Start(0))?;
		self.index.read_exact(&mut head)?;
		(self.pos, self.out) = (HEAD, u64::from_le_bytes(head));
		self.rest.clear();
		Ok(())
	}

	/// Go on behind what a daemon before this one took of the index.
	pub(crate) fn skip_to(&mut self, pos: u64) -> Result<()> {
		while self.pos < pos {
			if self.read(pos)?.is_empty() {
				bail!("the index of its output is too short")
			}
		}
		Ok(())
	}

	/// Whether the job ended, read to its end or not.
	pub(crate) fn over(&self) -> bool {
		self.dir.join(END).exists()
	}

	pub(crate) fn control(&self) -> Arc<Mutex<Control>> {
		self.control.clone()
	}

	/// The entries up to `until` that came whole since the last call, each with the place in the index after it.
	fn read(&mut self, until: u64) -> Result<Vec<(Said, u64)>> {
		let mut buf = Vec::new();
		loop {
			let new = self.parse(until)?;
			if !new.is_empty() || self.pos >= until {
				return Ok(new);
			}
			buf.resize(PIECE, 0);
			let n = self.index.read(&mut buf)?;
			if n == 0 {
				return Ok(new);
			}
			self.rest.extend_from_slice(&buf[..n]);
		}
	}

	fn parse(&mut self, until: u64) -> Result<Vec<(Said, u64)>> {
		let (mut out, mut at) = (Vec::new(), 0);
		while self.pos < until
			&& let Some((head, data)) = self.rest[at..].split_at_checked(5)
		{
			let len = u32::from_le_bytes([head[1], head[2], head[3], head[4]]) as usize;
			if len > MAX_ENTRY {
				bail!("the index of its output does not read")
			}
			let (said, size) = match head[0] {
				k @ (0 | 1) => {
					let offset = self.out;
					self.out += len as u64;
					let stream = if k == 0 { Stream::Stdout } else { Stream::Stderr };
					(Said::Output { stream, offset, len }, 5)
				}
				_ => match data.get(..len) {
					Some(b) => (Said::Msg(Box::new(from_cbor(b)?)), 5 + len),
					None => break,
				},
			};
			at += size;
			self.pos += size as u64;
			out.push((said, self.pos));
		}
		self.rest.drain(..at);
		Ok(out)
	}

	/// The bytes of a [`Said::Output`].
	pub(crate) fn bytes(&self, offset: u64, len: usize) -> std::io::Result<Vec<u8>> {
		resume::read_at(&self.dir.join(OUT), offset, len)
	}

	/// What the keeper wrote since the last call, waiting for it; `Err` once the job is over and everything was read: how
	/// it ended. Passes a kill and a new time limit on meanwhile.
	pub(crate) async fn next(&mut self, kill: &mut KillRx) -> Result<Vec<(Said, u64)>, Result<(), Stop>> {
		let mut wait = MORE.0;
		loop {
			match self.read(u64::MAX) {
				Ok(new) if !new.is_empty() => return Ok(new),
				Ok(_) => {}
				Err(e) => {
					self.sweep().await;
					return Err(Err(Stop::Lost(format!("{e:#}"))));
				}
			}
			if let Some(end) = self.end() {
				if end.index > self.pos {
					// Written since the look, or cut off.
					match self.read(u64::MAX) {
						Ok(new) if !new.is_empty() => return Ok(new),
						_ => return Err(Err(Stop::Lost("the end of its output is lost".into()))),
					}
				}
				return Err(match end.how {
					How::Done => Ok(()),
					How::Kill(k) => Err(Stop::Kill(k)),
					How::Fail(why) => Err(Stop::Fail(why)),
					How::Lost(why) => Err(Stop::Lost(why)),
				});
			}
			if !alive(&self.dir) && self.end().is_none() {
				self.sweep().await;
				let why = match *kill.borrow() {
					Some(k) => Stop::Kill(k),
					None => Stop::Lost("the process that kept this job ended before it".into()),
				};
				return Err(Err(why));
			}
			if let Some(t) = self.killed.filter(|t| t.elapsed() > KILLED) {
				self.sweep().await;
				if t.elapsed() > 2 * KILLED {
					return Err(Err(Stop::Kill(kill.borrow().unwrap_or(Kill::Cancel))));
				}
			}
			tokio::select! {
				() = tokio::time::sleep(wait) => wait = (2 * wait).min(MORE.1),
				() = changed(&mut self.gone) => {}
				k = run::killed(kill), if self.killed.is_none() => {
					self.killed = Some(Instant::now());
					if let Err(e) = self.tell(|c| c.kill = Some(k)) {
						tracing::warn!("telling a keeper to end its job: {e:#}");
						self.sweep().await;
					}
					wait = MORE.0;
				}
				() = changed(&mut self.limit) => {
					let secs = self.limit.borrow().secs;
					if let Err(e) = self.tell(|c| (c.secs, c.turn) = (secs, c.turn.wrapping_add(1))) {
						tracing::warn!("telling a keeper its new time limit: {e:#}");
					}
				}
			}
		}
	}

	fn tell(&self, f: impl FnOnce(&mut Control)) -> Result<()> {
		tell(&self.dir, &self.control, f)
	}

	fn end(&self) -> Option<End> {
		from_cbor(&resume::read(&self.dir.join(END), 1 << 20)?).ok()
	}

	/// End every process of the job, without its keeper.
	async fn sweep(&self) {
		let (cg, mark) = (self.cg.clone(), self.mark.clone());
		let _ = tokio::task::spawn_blocking(move || {
			if let Some(c) = cg {
				c.kill_leftovers(&[]);
			}
			os::kill_marked_as(&mark)
		})
		.await;
		if let Some(b) = &self.boxed {
			b.cleanup().await;
		}
	}
}

/// Until `rx` changes; for ever once nothing can change it.
async fn changed<T>(rx: &mut watch::Receiver<T>) {
	if rx.changed().await.is_err() {
		std::future::pending().await
	}
}

/// Change what the keeper of the job in `dir` is asked.
pub(crate) fn tell(dir: &Path, control: &Mutex<Control>, f: impl FnOnce(&mut Control)) -> Result<()> {
	let mut c = lock(control);
	let mut new = c.clone();
	f(&mut new);
	resume::put(&dir.join(CONTROL), &to_cbor(&new)?)?;
	*c = new;
	Ok(())
}

fn started(dir: &Path) -> bool {
	fs::metadata(dir.join(INDEX)).is_ok_and(|m| m.len() >= HEAD)
}

/// Whether the keeper of the job in `dir` runs. Only asked once it did: the look takes its lock for a moment.
fn alive(dir: &Path) -> bool {
	matches!(lock_file(&dir.join(LOCK), true), Ok(None))
}

/// What the daemon before this one left of `T` for the job in `dir`, if a keeper took the job.
pub(crate) fn left<T: serde::de::DeserializeOwned>(dir: &Path) -> Option<T> {
	os::check_owned(dir, None).ok()?;
	// One that starts just now finds the lock taken, and after it no orders.
	let _lock = lock_file(&dir.join(LOCK), true).ok()?;
	if !started(dir) {
		let _ = fs::remove_file(dir.join(ORDERS));
		return None;
	}
	from_cbor(&fs::read(dir.join(JOB)).ok()?).ok()
}

/// Whether the job in `dir` has no keeper and gets none.
pub(crate) fn unbegun(dir: &Path) -> bool {
	// A keeper reads its orders under the lock.
	let lock = lock_file(&dir.join(LOCK), true);
	matches!(lock, Ok(Some(_))) && !started(dir) && {
		let _ = fs::remove_file(dir.join(ORDERS));
		!dir.join(ORDERS).exists()
	}
}

/// What the mark of each command of the job in `dir` begins with. Not its id: another node on this machine may run the
/// job again.
pub(crate) fn mark_of(dir: &Path) -> String {
	format!("{}-", crate::node_tag(dir))
}

/// End what the job in `dir` still runs, and remove the folder.
pub(crate) fn end(dir: &Path, job: JobId, cg: Option<&os::CgroupKill>) {
	// Its keeper ends the job when its folder is gone; where it is gone itself, this does.
	let _ = fs::remove_dir_all(dir);
	if let Some(c) = cg {
		c.of_job(&job.to_string()).kill_leftovers(&[]);
	}
	os::kill_marked_as(&mark_of(dir));
}

/// End the jobs of other nodes that keepers run here while no daemon does, and name them.
pub fn end_others(paths: &Paths) -> Vec<JobId> {
	// A daemon that starts now waits for this lock.
	let Ok(Some(_alone)) = lock_file(&paths.spool().join(DAEMON), true) else {
		return Vec::new();
	};
	let dir = |j: &JobId| paths.spool().join(j.to_string());
	let other = |j: &JobId| matches!(left(&dir(j)), Some(crate::executor::Owner::Other(_)));
	let jobs: Vec<JobId> = kept_jobs(paths).into_iter().filter(other).collect();
	jobs.iter().for_each(|j| end(&dir(j), *j, None));
	jobs
}

/// The jobs whose keeper runs.
pub(crate) fn kept_alive(paths: &Paths) -> Vec<JobId> {
	let mut jobs = kept_jobs(paths);
	jobs.retain(|j| alive(&paths.spool().join(j.to_string())));
	jobs
}

/// The jobs in this node's keeper folders, whether their keeper still runs or not.
pub fn kept_jobs(paths: &Paths) -> Vec<JobId> {
	let of = |e: fs::DirEntry| e.file_name().to_str()?.parse::<JobId>().ok();
	let dirs = fs::read_dir(paths.spool()).into_iter().flatten().flatten();
	dirs.filter_map(of)
		.filter(|j| started(&paths.spool().join(j.to_string())))
		.collect()
}

#[cfg(test)]
#[path = "tests/keep.rs"]
mod tests;
