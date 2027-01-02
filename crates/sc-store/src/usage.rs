//! The ledger of `shared-compute usage`: one file of JSON lines for each month under `<state>/usage/`. One thread
//! owns it.

use sc_config::os::{private_dirs, private_file};
use sc_proto::usage::{Spent, UsageBy, UsageReport, UsageRow, Used, utc_day};
use std::collections::BTreeMap;
use std::fs::{self, OpenOptions};
use std::io::{Read, Result, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

/// Most bytes of all files together; the oldest goes first.
const MOST: u64 = 32 << 20;
/// Most rows of one side of a report; the others are added up in a last one.
const ROWS: usize = 200;
const DAY: u64 = 86_400_000;

/// See the module.
pub struct Ledger {
	dir: PathBuf,
	most: u64,
	/// Lines of arrays, each still taking more jobs.
	open: Vec<Spent>,
}

impl Ledger {
	/// The ledger in `dir`, which the first line makes.
	pub fn new(dir: PathBuf) -> Self {
		Self {
			dir,
			most: MOST,
			open: Vec::new(),
		}
	}

	/// Keep `s`: at once, or for an array's job with [`Ledger::flush`].
	pub fn add(&mut self, s: Spent) -> Result<()> {
		if !s.array {
			return self.write(&[s]);
		}
		let same = |o: &&mut Spent| {
			(o.ran, o.at_ms / DAY) == (s.ran, s.at_ms / DAY)
				&& (&o.node, &o.group, &o.session, &o.command) == (&s.node, &s.group, &s.session, &s.command)
		};
		match self.open.iter_mut().find(same) {
			Some(o) => {
				o.at_ms = o.at_ms.max(s.at_ms);
				o.used.add(&s.used);
			}
			None => self.open.push(s),
		}
		Ok(())
	}

	/// Write the lines of arrays.
	pub fn flush(&mut self) -> Result<()> {
		let open = std::mem::take(&mut self.open);
		self.write(&open)
	}

	fn write(&self, lines: &[Spent]) -> Result<()> {
		for s in lines {
			private_dirs(fs::DirBuilder::new().recursive(true)).create(&self.dir)?;
			let month = utc_day(s.at_ms)[..7].to_string();
			let path = self.dir.join(format!("{month}.jsonl"));
			let mut line = serde_json::to_vec(s)?;
			line.push(b'\n');
			if fs::metadata(&path).is_ok_and(|m| m.len() + line.len() as u64 > self.most / 2) {
				// One month alone may be too much: its first half goes when the second is full. `-` sorts before `.`.
				fs::rename(&path, self.dir.join(format!("{month}-1.jsonl")))?;
				self.trim_to(0, self.most / 2)?;
			}
			let mut f = private_file(OpenOptions::new().create(true).read(true).append(true)).open(&path)?;
			if f.metadata()?.len() > 0 {
				// A line that a kill cut short must not take this one with it.
				f.seek(SeekFrom::End(-1))?;
				let mut last = [0];
				f.read_exact(&mut last)?;
				if last != *b"\n" {
					line.insert(0, b'\n');
				}
			}
			f.write_all(&line)?;
		}
		Ok(())
	}

	/// Files of the ledger, the oldest first.
	fn files(&self) -> Vec<PathBuf> {
		let mut all: Vec<PathBuf> = fs::read_dir(&self.dir)
			.into_iter()
			.flatten()
			.flatten()
			.map(|e| e.path())
			.filter(|p| p.extension().is_some_and(|x| x == "jsonl") && month(p).is_some())
			.collect();
		all.sort();
		all
	}

	/// Remove the months that ended before `since_ms`, then the oldest while all are too big.
	pub fn trim(&self, since_ms: u64) -> Result<()> {
		self.trim_to(since_ms, self.most)
	}

	fn trim_to(&self, since_ms: u64, most: u64) -> Result<()> {
		let first = utc_day(since_ms);
		let mut left: Vec<(PathBuf, u64)> = Vec::new();
		for p in self.files() {
			if month(&p).is_some_and(|m| *m < first[..7]) {
				fs::remove_file(&p)?;
			} else {
				let len = fs::metadata(&p)?.len();
				left.push((p, len));
			}
		}
		let mut all: u64 = left.iter().map(|(_, n)| n).sum();
		for (p, n) in left {
			if all <= most {
				break;
			}
			fs::remove_file(&p)?;
			all -= n;
		}
		Ok(())
	}

	/// What ended since `since_ms`; `me`: this node. A line that does not read is passed by.
	pub fn report(&self, me: &str, by: UsageBy, since_ms: u64) -> UsageReport {
		type Rows = BTreeMap<(String, Option<String>), Used>;
		let (mut ran, mut asked) = (Rows::new(), Rows::new());
		let mut count = |s: &Spent| {
			if s.at_ms < since_ms {
				return;
			}
			let key = match by {
				UsageBy::Node => (s.node.clone(), s.group.clone()),
				UsageBy::Group => (s.group.clone().unwrap_or_default(), None),
				// Another node does not say which session asked.
				UsageBy::Session => (s.session.clone().unwrap_or_else(|| format!("@{}", s.node)), None),
				UsageBy::Command => (s.command.clone(), None),
				UsageBy::Day => (utc_day(s.at_ms), None),
			};
			let side = if s.ran { &mut ran } else { &mut asked };
			side.entry(key).or_default().add(&s.used);
		};
		let first = utc_day(since_ms);
		for p in self.files() {
			if month(&p).is_some_and(|m| *m < first[..7]) {
				continue;
			}
			let b = fs::read(&p).unwrap_or_default();
			for s in b.split(|c| *c == b'\n').filter_map(|l| serde_json::from_slice(l).ok()) {
				count(&s);
			}
		}
		self.open.iter().for_each(&mut count);
		let rows = |side: Rows| {
			let mut rows: Vec<UsageRow> = side
				.into_iter()
				.map(|((key, group), used)| UsageRow { key, group, used })
				.collect();
			match by {
				UsageBy::Day => rows.reverse(),
				_ => rows.sort_by_key(|r| std::cmp::Reverse(r.used.wall_ms)),
			}
			if rows.len() > ROWS {
				let rest = rows.split_off(ROWS);
				let mut last = UsageRow {
					key: format!("({} more)", rest.len()),
					..Default::default()
				};
				rest.iter().for_each(|r| last.used.add(&r.used));
				rows.push(last);
			}
			rows
		};
		UsageReport {
			node: me.into(),
			ran: rows(ran),
			asked: rows(asked),
		}
	}
}

/// Since when a ledger of `days` days keeps; with 0, nothing that is there.
pub fn kept_since(now_ms: u64, days: u32) -> u64 {
	const YEAR_9999: u64 = 253_370_764_800_000;
	if days == 0 {
		return YEAR_9999;
	}
	now_ms.saturating_sub(u64::from(days) * DAY)
}

/// The month in the name of a ledger file.
fn month(p: &Path) -> Option<String> {
	let m = p.file_name()?.to_str()?.get(..7)?;
	let digits = |r: std::ops::Range<usize>| m.as_bytes()[r].iter().all(u8::is_ascii_digit);
	(digits(0..4) && m.as_bytes()[4] == b'-' && digits(5..7)).then(|| m.to_string())
}

#[cfg(test)]
mod tests {
	use super::*;

	const JAN: u64 = 1_798_761_600_000;

	fn job(at_ms: u64, node: &str, wall_ms: u64) -> Spent {
		Spent {
			at_ms,
			ran: true,
			node: node.into(),
			group: (node == "friend").then(|| "team".into()),
			command: "make".into(),
			used: Used::one(wall_ms, false, Some(5), Some(10), 0),
			..Default::default()
		}
	}

	fn ledger() -> (tempfile::TempDir, Ledger) {
		let d = tempfile::tempdir().unwrap();
		let l = Ledger::new(d.path().join("usage"));
		(d, l)
	}

	#[test]
	fn a_report_adds_up_by_what_is_asked_and_passes_damage_by() {
		let (_d, mut l) = ledger();
		assert_eq!(l.report("desktop", UsageBy::Node, 0).ran, []);
		l.add(job(JAN - DAY, "friend", 7)).unwrap();
		l.add(job(JAN + 1, "friend", 100)).unwrap();
		let f = l.dir.join("2027-01.jsonl");
		let whole = fs::read(&f).unwrap();
		// Damage in the middle, and a line cut short before the next one.
		fs::write(&f, [&whole[..], b"\xff\0{\"at_ms\":\n{\"at_ms\":17"].concat()).unwrap();
		l.add(job(JAN + 2, "friend", 100)).unwrap();
		l.add(Spent {
			ran: false,
			..job(JAN + 3, "server", 1)
		})
		.unwrap();
		let r = l.report("desktop", UsageBy::Node, JAN);
		assert_eq!((r.ran.len(), r.asked.len(), r.asked[0].key.as_str()), (1, 1, "server"));
		assert_eq!(
			(r.ran[0].key.as_str(), r.ran[0].group.as_deref()),
			("friend", Some("team"))
		);
		assert_eq!((r.ran[0].used.jobs, r.ran[0].used.wall_ms), (2, 200));
		let days = l.report("desktop", UsageBy::Day, 0).ran;
		let days: Vec<&str> = days.iter().map(|r| r.key.as_str()).collect();
		assert_eq!(days, ["2027-01-01", "2026-12-31"]);
		assert_eq!(l.report("desktop", UsageBy::Group, 0).ran[0].key, "team");
		assert_eq!(l.report("desktop", UsageBy::Session, 0).ran[0].key, "@friend");
	}

	#[test]
	fn an_array_is_one_line_for_each_node() {
		let (_d, mut l) = ledger();
		for i in 0..10_000 {
			let node = if i % 2 == 0 { "laptop" } else { "server" };
			l.add(Spent {
				array: true,
				..job(JAN + i, node, 3)
			})
			.unwrap();
		}
		assert_eq!(
			l.report("desktop", UsageBy::Node, 0).ran[0].used.jobs,
			5000,
			"before it is written"
		);
		l.flush().unwrap();
		l.flush().unwrap();
		let text = fs::read_to_string(l.dir.join("2027-01.jsonl")).unwrap();
		assert_eq!(text.lines().count(), 2);
		assert_eq!(l.report("desktop", UsageBy::Node, 0).ran[0].used.wall_ms, 15_000);
	}

	#[test]
	fn old_months_and_too_many_bytes_go_the_oldest_first() {
		let (_d, mut l) = ledger();
		for months in [90, 60, 30, 0] {
			l.add(job(JAN - months * DAY, "laptop", 1)).unwrap();
		}
		fs::write(l.dir.join("notes.txt"), "mine").unwrap();
		l.trim(kept_since(JAN, 45)).unwrap();
		// Whole months: November has a day that still counts.
		assert_eq!(l.report("desktop", UsageBy::Day, 0).ran.len(), 3);
		l.trim(kept_since(JAN, 0)).unwrap();
		assert_eq!(l.files(), [""; 0].map(PathBuf::from));
		l.most = 4000;
		for i in 0..500 {
			l.add(job(JAN + i, "laptop", 1)).unwrap();
			let all: u64 = l.files().iter().map(|p| fs::metadata(p).unwrap().len()).sum();
			assert!(all <= l.most, "{all}");
		}
		let r = l.report("desktop", UsageBy::Day, 0).ran;
		assert!(r.len() == 1 && r[0].used.jobs > 5, "{r:?}");
		assert!(l.dir.join("notes.txt").exists());
	}

	#[test]
	fn a_long_report_ends_with_the_rest_added_up() {
		let (_d, mut l) = ledger();
		for i in 0..250 {
			l.add(job(JAN, &format!("n{i}"), 1)).unwrap();
		}
		let r = l.report("desktop", UsageBy::Node, 0).ran;
		assert_eq!(
			(r.len(), r[ROWS].key.as_str(), r[ROWS].used.jobs),
			(201, "(50 more)", 50)
		);
	}
}
