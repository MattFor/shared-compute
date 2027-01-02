//! What an executor knows of detached jobs over the life of its daemons (DESIGN.md, Jobs, Keepers, Never began here).

use crate::lock;
use anyhow::{Context, Result};
use sc_config::os;
use sc_proto::JobId;
use std::collections::HashSet;
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::Mutex;

/// The list, in the folder of the keepers' folders.
pub(crate) const FILE: &str = "past";
/// Most lines; then it begins again, and says nothing of the daemons before.
const MAX: usize = 50_000;
/// Boot times further apart than this are two boots: the clock may be set while a machine runs.
const SAME_BOOT_S: u64 = 60;

/// The daemons of this boot whose jobs this node can tell apart, and the jobs of theirs that began and left no folder:
/// a command that runs without a keeper, or an end that its origin never acknowledged.
pub(crate) struct Past {
	file: PathBuf,
	st: Mutex<State>,
}

#[derive(Default)]
struct State {
	daemons: HashSet<u64>,
	began: HashSet<JobId>,
	lines: usize,
}

/// `None`: a line does not read, so the list says nothing.
fn read(text: &str, boot_s: u64) -> Option<State> {
	let mut st = State::default();
	for l in text.strip_suffix('\n')?.split('\n') {
		st.lines += 1;
		if let Some(d) = l.strip_prefix("daemon ") {
			let (id, boot) = d.split_once(' ')?;
			if boot.parse::<u64>().ok()?.abs_diff(boot_s) <= SAME_BOOT_S {
				st.daemons.insert(id.parse().ok()?);
			}
		} else {
			st.began.insert(l.parse().ok()?);
		}
	}
	(st.lines < MAX).then_some(st)
}

impl Past {
	/// The list in `dir`, with this daemon, `me`, added. A machine that went down may have lost its last lines, so only
	/// the daemons since it booted (`boot_s`) count.
	pub(crate) fn load(dir: &Path, me: u64, boot_s: u64) -> Result<Self> {
		let file = dir.join(FILE);
		let st = os::check_owned(dir, None)
			.ok()
			.and_then(|()| read(&fs::read_to_string(&file).ok()?, boot_s));
		let past = Self {
			file,
			st: Mutex::new(st.unwrap_or_default()),
		};
		let mut st = lock(&past.st);
		if st.lines == 0 {
			let _ = fs::remove_file(&past.file);
		}
		past.add(&mut st, &format!("daemon {me} {boot_s}\n"))?;
		st.daemons.insert(me);
		drop(st);
		Ok(past)
	}

	fn add(&self, st: &mut State, line: &str) -> Result<()> {
		let mut o = OpenOptions::new();
		let mut f = os::private_file(o.create(true).append(true)).open(&self.file)?;
		f.write_all(line.as_bytes()).context("writing the list of jobs")?;
		st.lines += 1;
		Ok(())
	}

	/// `job` began, and nothing else will show it. Call it before the command, or before its folder goes.
	pub(crate) fn began(&self, job: JobId) {
		let mut st = lock(&self.st);
		let full = st.lines >= MAX;
		if full || self.add(&mut st, &format!("{job}\n")).is_err() {
			// From here on this node cannot say what never began, nor can the next daemon.
			*st = State::default();
			let _ = fs::remove_file(&self.file);
		} else {
			st.began.insert(job);
		}
	}

	/// Whether `job`, sent to the daemon `to` of this node, surely never began: as far as this list knows.
	pub(crate) fn never(&self, to: u64, job: JobId) -> bool {
		let st = lock(&self.st);
		st.daemons.contains(&to) && !st.began.contains(&job)
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn only_a_whole_list_of_this_boot_says_that_a_job_never_began() {
		let tmp = tempfile::tempdir().unwrap();
		let (a, b) = (JobId::random(), JobId::random());
		let p = Past::load(tmp.path(), 1, 1000).unwrap();
		p.began(a);
		assert!(p.never(1, b) && !p.never(1, a) && !p.never(2, b));
		let p = Past::load(tmp.path(), 2, 1010).unwrap();
		assert!(
			p.never(1, b) && p.never(2, b) && !p.never(1, a),
			"the daemon after it knows"
		);
		let p = Past::load(tmp.path(), 3, 9000).unwrap();
		assert!(!p.never(1, b) && p.never(3, b), "the machine went down between");
		let mut f = OpenOptions::new().append(true).open(tmp.path().join(FILE)).unwrap();
		f.write_all(b"torn").unwrap();
		let p = Past::load(tmp.path(), 4, 9000).unwrap();
		assert!(
			!p.never(3, b) && p.never(4, b),
			"a list that does not read says nothing"
		);
		// A list that cannot be written says nothing either, now and later.
		fs::remove_file(tmp.path().join(FILE)).unwrap();
		fs::create_dir(tmp.path().join(FILE)).unwrap();
		p.began(a);
		assert!(!p.never(4, b));
	}
}
