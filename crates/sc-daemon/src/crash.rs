//! When the daemon fails (DESIGN.md): the record each daemon keeps of itself, what the next one makes of it, damaged
//! state files, the parts that start again after a panic, and the supervisor of a daemon without a service manager.

use crate::node::{Node, lock};
use anyhow::{Context, Result};
use sc_config::{Paths, fault, os};
use sc_proto::api::{Crash, Failures};
use sc_proto::now_ms;
use serde::{Deserialize, Serialize};
use std::collections::{HashSet, VecDeque};
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime};
use tracing::{error, warn};

/// How the supervisor tells a daemon how the one before it ended: `MS HOW`.
const ENDED: &str = "SHARED_COMPUTE_ENDED";
/// How long `status` shows a crash.
const SHOWN_MS: u64 = 7 * 24 * 3600 * 1000;
/// A daemon that ran this long started well.
const STEADY: Duration = Duration::from_secs(60);
/// Unclean ends in a row, each before [`STEADY`], after which the supervisor gives up.
const MOST: u32 = 5;
/// Jobs the record names.
const JOBS: usize = 1000;
/// Caught panics that `status` shows.
const FAULTS: usize = 5;

static CAUGHT: Mutex<VecDeque<String>> = Mutex::new(VecDeque::new());

#[derive(Default, Serialize, Deserialize)]
#[serde(default)]
struct Record {
	started_ms: u64,
	/// Each job's id with its two ends in words; never its command.
	jobs: Vec<(String, String)>,
}

/// Write `v` to `p` by rename, mode 600.
fn put(p: &Path, v: &impl Serialize) -> std::io::Result<()> {
	let tmp = p.with_extension("tmp");
	let mut f = os::private_file(OpenOptions::new().create(true).write(true).truncate(true)).open(&tmp)?;
	f.write_all(&serde_json::to_vec(v)?)?;
	fs::rename(&tmp, p)
}

fn get<T: serde::de::DeserializeOwned>(p: &Path) -> Option<T> {
	serde_json::from_slice(&fs::read(p).ok()?).ok()
}

/// When `p` last changed.
pub(crate) fn changed_ms(p: &Path) -> Option<u64> {
	let t = fs::metadata(p).ok()?.modified().ok()?;
	Some(t.duration_since(SystemTime::UNIX_EPOCH).ok()?.as_millis() as u64)
}

/// This process is the daemon of `paths`: its panics are logged without what they quote and kept for `status`.
pub fn on_panic(paths: &Paths) {
	fault::is_daemon(paths.fault());
	std::panic::set_hook(Box::new(|info| {
		let said = fault::note(info);
		error!("{said}");
		let mut all = lock(&CAUGHT);
		if all.len() >= FAULTS {
			all.pop_front();
		}
		all.push_back(said);
	}));
}

/// For `status`; `unread`: folders of detached jobs that did not read.
pub(crate) fn failures(paths: &Paths, unread: &[String]) -> Option<Box<Failures>> {
	let all = Failures {
		crash: last(paths),
		faults: lock(&CAUGHT).iter().cloned().collect(),
		damaged: [&damaged(paths), unread].concat(),
	};
	(all != Failures::default()).then(|| Box::new(all))
}

/// What the daemon before this one left behind, taken before anything of this one is written.
pub(crate) struct Before {
	crash: Option<Crash>,
	jobs: Vec<(String, String)>,
}

/// `ended`: when and how, from who saw it. `logged_ms`: when its log last changed.
fn before(paths: &Paths, ended: Option<(u64, String)>, logged_ms: Option<u64>) -> Before {
	let why = fs::read_to_string(paths.fault()).ok().filter(|w| !w.trim().is_empty());
	let record = paths.run_record();
	let mut b = Before {
		crash: None,
		jobs: Vec::new(),
	};
	if !record.exists() && why.is_none() {
		return b;
	}
	let r: Record = get(&record).unwrap_or_default();
	let signs = [changed_ms(&record), changed_ms(&paths.fault()), logged_ms];
	let ended_ms = ended.as_ref().map(|e| e.0);
	let ended_ms = ended_ms.or_else(|| signs.into_iter().flatten().max());
	let ended_ms = ended_ms.unwrap_or(r.started_ms);
	let booted_ms = sysinfo::System::boot_time() * 1000;
	let why = match (why, ended) {
		(Some(w), _) => w,
		(None, Some((_, how))) => how,
		(None, None) if r.started_ms > 0 && booted_ms > ended_ms => {
			"the machine went down without ending it (a power cut, a crash or a reset)".into()
		}
		_ => "it left no reason: killed, or out of memory".into(),
	};
	let last: Option<Crash> = get(&paths.last_crash());
	let in_a_row = last.filter(|l| l.ended_ms.saturating_add(3600 * 1000) >= ended_ms);
	b.jobs = r.jobs;
	b.crash = Some(Crash {
		started_ms: r.started_ms,
		ended_ms,
		why: sc_config::text::one_line(&why, 500),
		times: in_a_row.map_or(1, |l| l.times.saturating_add(1)),
		..Default::default()
	});
	b
}

/// Read what the last daemon left and start this one's own record.
pub(crate) fn begin(paths: &Paths, logged_ms: Option<u64>) -> Before {
	let ended = std::env::var(ENDED).ok().and_then(|e| {
		let (ms, how) = e.split_once(' ')?;
		Some((ms.parse().ok()?, how.to_string()))
	});
	let b = before(paths, ended, logged_ms);
	if let Some(c) = &b.crash {
		warn!("the last daemon ended uncleanly: {}", c.why);
		// At once: a daemon that ends in its start leaves this much, and the next one counts on.
		let _ = put(&paths.last_crash(), c);
	}
	let _ = fs::remove_file(paths.fault());
	keep(
		paths,
		&Record {
			started_ms: now_ms(),
			jobs: Vec::new(),
		},
	);
	b
}

fn keep(paths: &Paths, r: &Record) {
	if let Err(e) = put(&paths.run_record(), r) {
		warn!("cannot write {}: {e}", paths.run_record().display());
	}
}

impl Before {
	/// Once this daemon took up what it can: say what was lost.
	pub(crate) fn finish(self, paths: &Paths, taken: &HashSet<String>) {
		let Some(mut c) = self.crash else { return };
		let lost = self.jobs.into_iter().filter(|(id, _)| !taken.contains(id));
		c.lost = lost
			.map(|(id, ends)| format!("{} ({ends})", id.chars().take(8).collect::<String>()))
			.collect();
		if !c.lost.is_empty() {
			let _ = put(&paths.last_crash(), &c);
		}
	}
}

/// The last unclean end, for a week.
pub fn last(paths: &Paths) -> Option<Crash> {
	get::<Crash>(&paths.last_crash()).filter(|c| c.ended_ms.saturating_add(SHOWN_MS) >= now_ms())
}

/// The daemon ends because it was asked to.
pub(crate) fn clean(paths: &Paths) {
	fault::stopping();
	let _ = fs::remove_file(paths.run_record());
}

/// Keep the jobs of this daemon in its record, so that the next one can say what was lost.
pub(crate) async fn record_jobs(node: Arc<Node>) {
	let started_ms = now_ms();
	let mut had = Vec::new();
	loop {
		tokio::time::sleep(Duration::from_secs(2)).await;
		let all = node.executor.running().into_iter().chain(node.origin.running());
		let mut jobs: Vec<(String, String)> = all
			.map(|j| (j.job, format!("from {}, on {}", j.origin, j.executor)))
			.collect();
		jobs.sort();
		jobs.dedup_by(|a, b| a.0 == b.0);
		jobs.truncate(JOBS);
		// A stop removed the record: it does not come back.
		if jobs != had && !*node.shutdown.borrow() && node.paths.run_record().exists() {
			had.clone_from(&jobs);
			keep(&node.paths, &Record { started_ms, jobs });
		}
	}
}

/// Run a part that the daemon can do without for a moment: after a panic it starts again, with a growing pause.
pub(crate) async fn again<F: Future<Output = ()>>(what: &'static str, node: Arc<Node>, part: impl Fn(Arc<Node>) -> F) {
	let mut pause = Duration::from_secs(1);
	loop {
		let t = Instant::now();
		if fault::caught(part(node.clone())).await.is_ok() {
			return;
		}
		if t.elapsed() >= STEADY {
			pause = Duration::from_secs(1);
		}
		warn!("{what} starts again in {} s", pause.as_secs());
		tokio::time::sleep(pause).await;
		pause = (2 * pause).min(STEADY);
	}
}

/// Put every state file aside that does not read, and cut the lines that do not out of the others, with the whole
/// file kept aside. Nothing here stops a start: what cannot be put aside is left to its reader.
pub(crate) fn mend(paths: &Paths) {
	let lines = [
		paths.seen(),
		paths.inbox(),
		paths.outbox(),
		paths.jobs(),
		paths.notes(),
		paths.stash_index(),
	];
	let handoff = paths.state_dir.join("handoff");
	let whole = [
		paths.mirrors(),
		paths.last_crash(),
		handoff.join("follow.json"),
		handoff.join("awaited.json"),
	];
	type Any = serde::de::IgnoredAny;
	let json = |b: &[u8]| serde_json::from_slice::<Any>(b).is_ok();
	for p in &lines {
		look(paths, p, |b| {
			// What follows the last line feed is a line that a kill cut short: no damage.
			let end = b.iter().rposition(|c| *c == b'\n').map_or(0, |n| n + 1);
			let good = |l: &&[u8]| l.trim_ascii().is_empty() || json(l);
			let cut = b[end..].is_empty() || b[end] == b'{';
			if cut && b[..end].split(|c| *c == b'\n').all(|l| good(&l)) {
				return None;
			}
			let mut kept = Vec::new();
			for l in b[..end].split(|c| *c == b'\n').filter(good).filter(|l| !l.is_empty()) {
				kept.extend_from_slice(l);
				kept.push(b'\n');
			}
			Some(kept)
		});
	}
	for p in &whole {
		look(paths, p, |b| (!json(b)).then(Vec::new));
	}
	look(paths, &paths.introduced(), |b| {
		std::str::from_utf8(b).is_err().then(Vec::new)
	});
	// Their readers delete what they cannot use. 32 bytes: a key of protocol 2, which nothing needs.
	let key = |b: &[u8]| hex::decode(b.trim_ascii()).is_ok_and(|k| [32, sc_proto::pq::KEM_SK_LEN].contains(&k.len()));
	each(&paths.prekeys(), "key", |p| {
		look(paths, p, |b| (!key(b)).then(Vec::new))
	});
	let cbor = |b: &[u8]| sc_proto::codec::from_cbor::<Any>(b).is_ok();
	each(&paths.running_jobs(), "cbor", |p| {
		look(paths, p, |b| (!cbor(b)).then(Vec::new));
	});
}

fn each(dir: &Path, ext: &str, f: impl Fn(&Path)) {
	for e in fs::read_dir(dir).into_iter().flatten().flatten() {
		if e.path().extension().is_some_and(|x| x == ext) {
			f(&e.path());
		}
	}
}

/// Read `p`; when it does not read, or `bad` gives what is left of it, put it aside and go on with that.
fn look(paths: &Paths, p: &Path, bad: impl Fn(&[u8]) -> Option<Vec<u8>>) {
	use std::io::ErrorKind::{InvalidData, IsADirectory, NotFound, PermissionDenied};
	let read = fs::read(p).or_else(|e| {
		if e.kind() == PermissionDenied {
			sc_config::set_mode(p, 0o600).map_err(|_| e)?;
			return fs::read(p);
		}
		Err(e)
	});
	let (left, why) = match read {
		Err(e) if e.kind() == NotFound => return,
		Err(e) if matches!(e.kind(), PermissionDenied | IsADirectory | InvalidData) => (Vec::new(), e.to_string()),
		// The disk or a limit failed, not the file: it may read the next time.
		Err(e) => return warn!("{}: {e}", p.display()),
		Ok(b) => match bad(&b) {
			None => return,
			Some(left) => (left, "damaged".to_string()),
		},
	};
	let name = p.file_name().unwrap_or_default().to_string_lossy().into_owned();
	let mend = || -> std::io::Result<()> {
		let tmp = p.with_extension("mend");
		if !left.is_empty() {
			// Before the move: on a full disk the file stays where it is, whole.
			let mut f = os::private_file(OpenOptions::new().create(true).write(true).truncate(true)).open(&tmp)?;
			f.write_all(&left)?;
			f.sync_all()?;
		}
		fs::create_dir_all(paths.damaged())?;
		fs::rename(p, paths.damaged().join(format!("{name}.{}", now_ms())))?;
		if !left.is_empty() {
			fs::rename(&tmp, p)?;
		}
		Ok(())
	};
	match mend() {
		Ok(()) => warn!("{name}: {why}; put aside in {}", paths.damaged().display()),
		Err(e) => warn!("{name}: {why}, and it cannot be put aside: {e}"),
	}
}

/// The files put aside.
fn damaged(paths: &Paths) -> Vec<String> {
	let all = fs::read_dir(paths.damaged()).into_iter().flatten().flatten();
	let mut all: Vec<String> = all.map(|e| e.file_name().to_string_lossy().into_owned()).collect();
	all.sort();
	all
}

/// `daemon --stop`: a supervisor that waits to start its daemon again does not.
pub fn stay_stopped(paths: &Paths) {
	let _ = fs::write(paths.stop_asked(), "");
}

/// Run the daemon as a child and start it again after an unclean end. The path of the program is taken once, so an
/// update of the file is what starts next. Returns the exit code.
pub async fn supervise(paths: &Paths) -> Result<i32> {
	let exe = std::env::current_exe().context("finding this executable")?;
	let mut ended: Option<String> = None;
	let mut fast = 0;
	let mut logging = false;
	let stop = crate::signal::stopped()?;
	tokio::pin!(stop);
	loop {
		let (began, began_ms) = (Instant::now(), now_ms());
		let mut cmd = tokio::process::Command::new(&exe);
		cmd.args(["daemon", "--foreground"]);
		if let Some(e) = &ended {
			cmd.env(ENDED, e);
		}
		let mut child = cmd.spawn().context("starting the daemon")?;
		let st = tokio::select! {
			st = child.wait() => st?,
			_ = &mut stop => {
				if let Some(pid) = child.id() {
					os::ask_to_end(pid, || true);
				}
				return Ok(child.wait().await?.code().unwrap_or(0));
			}
		};
		// A plain error (no config, another daemon has the lock) is the same the next time.
		if let Some(c @ 0..=2) = st.code() {
			return Ok(c);
		}
		let how = match os::exit_signal(&st) {
			Some(s @ 9) => format!("killed by signal {s} (by hand, or by the system for want of memory)"),
			Some(s) => format!("ended by signal {s}"),
			None => format!("ended with code {}", st.code().unwrap_or(-1)),
		};
		if !std::mem::replace(&mut logging, true)
			&& let Ok(cfg) = sc_config::Config::load(paths)
		{
			crate::init_logging(paths, &cfg);
		}
		let now = now_ms();
		fast = if began.elapsed() >= STEADY { 1 } else { fast + 1 };
		if fast > MOST {
			if let Some(c) = before(paths, Some((now, how)), None).crash {
				error!("the daemon ended uncleanly {fast} times, each soon after its start: not started again");
				let _ = put(&paths.last_crash(), &Crash { gave_up: true, ..c });
				let _ = fs::remove_file(paths.run_record());
				let _ = fs::remove_file(paths.fault());
			}
			return Ok(1);
		}
		let pause = Duration::from_secs(1 << (fast - 1));
		warn!("the daemon {how}: starting it again in {} s", pause.as_secs());
		ended = Some(format!("{now} {how}"));
		tokio::select! {
			() = tokio::time::sleep(pause) => {}
			_ = &mut stop => return Ok(0),
		}
		if changed_ms(&paths.stop_asked()).is_some_and(|t| t >= began_ms) {
			warn!("`daemon --stop` was asked meanwhile: not started again");
			return Ok(0);
		}
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	fn paths() -> (tempfile::TempDir, Paths) {
		let d = tempfile::tempdir().unwrap();
		let p = Paths::from_home(d.path());
		p.ensure().unwrap();
		(d, p)
	}

	#[test]
	fn a_bad_line_goes_aside_with_its_file_and_the_others_stay() {
		let (_d, p) = paths();
		let text = b"{\"a\":1}\n\xff\xfe\x00\n{\"b\":2}\n{\"cut sho".to_vec();
		fs::write(p.stash_index(), &text).unwrap();
		fs::write(p.seen(), "{\"a\":1}\n{\"cut sho").unwrap();
		fs::write(p.mirrors(), "").unwrap();
		fs::write(p.outbox(), [0; 64]).unwrap();
		fs::create_dir(p.inbox()).unwrap();
		mend(&p);
		assert_eq!(fs::read(p.stash_index()).unwrap(), b"{\"a\":1}\n{\"b\":2}\n");
		assert!(!p.mirrors().exists() && !p.inbox().exists());
		let names = damaged(&p);
		assert_eq!(names.len(), 4, "a line cut short is no damage: {names:?}");
		let stash = names.iter().find(|n| n.starts_with("stash.jsonl.")).unwrap();
		assert_eq!(fs::read(p.damaged().join(stash)).unwrap(), text, "whole");
		mend(&p);
		assert_eq!(damaged(&p).len(), 4, "once");
	}

	#[test]
	fn the_next_daemon_says_why_and_what_was_lost() {
		let (_d, p) = paths();
		assert!(begin(&p, None).crash.is_none());
		clean(&p);
		assert!(begin(&p, None).crash.is_none(), "a clean end");
		let job = |id: &str| (id.to_string(), "from laptop, on desktop".to_string());
		keep(
			&p,
			&Record {
				started_ms: now_ms(),
				jobs: vec![job("aaaaaaaaaaaa"), job("bbbbbbbbbbbb")],
			},
		);
		fs::write(p.fault(), "internal fault: x at y:1 (in the links)").unwrap();
		begin(&p, None).finish(&p, &HashSet::from(["aaaaaaaaaaaa".to_string()]));
		let c = last(&p).unwrap();
		assert!(c.why.contains("x at y:1"), "{c:?}");
		assert_eq!(
			(c.lost, c.times),
			(vec!["bbbbbbbb (from laptop, on desktop)".into()], 1)
		);
		let b = before(&p, Some((now_ms(), "ended by signal 11".into())), None);
		let c = b.crash.unwrap();
		assert_eq!(
			(c.why.as_str(), c.times),
			("ended by signal 11", 2),
			"the fault was used up"
		);
	}
}
