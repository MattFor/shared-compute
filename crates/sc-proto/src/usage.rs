//! Who used how much (DESIGN.md, Usage): the lines a node keeps of jobs that ended, and the report made of them.

use serde::{Deserialize, Serialize};

/// What a report has one row for.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum UsageBy {
	/// The session that asked.
	Session,
	/// The other node: who asked, or who ran it.
	#[default]
	Node,
	/// The group of the other node; empty for own ones.
	Group,
	/// The command, shortened as `jobs` shows it.
	Command,
	/// The day (UTC) it ended.
	Day,
}

/// What jobs used. `None`: not known of any of them.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct Used {
	/// Jobs that ended.
	pub jobs: u64,
	/// Of those, the ones that did not end with 0 and were not cancelled.
	pub failed: u64,
	/// Run time of their commands, added up.
	pub wall_ms: u64,
	/// CPU time.
	pub cpu_ms: Option<u64>,
	/// Jobs whose CPU time is not known: `cpu_ms` lacks it.
	pub unmeasured: u64,
	/// Run time times the GPUs each held.
	pub gpu_ms: Option<u64>,
	/// The most memory one of them had at once.
	pub peak_mb: Option<u64>,
}

impl Used {
	/// One job: `gpus` it held, 0 for none.
	pub fn one(wall_ms: u64, failed: bool, cpu_ms: Option<u64>, peak_mb: Option<u64>, gpus: u32) -> Self {
		Self {
			jobs: 1,
			failed: failed.into(),
			wall_ms,
			cpu_ms,
			unmeasured: cpu_ms.is_none().into(),
			gpu_ms: (gpus > 0).then(|| wall_ms.saturating_mul(gpus.into())),
			peak_mb,
		}
	}

	/// Count `o` in.
	pub fn add(&mut self, o: &Used) {
		let sum = |a: Option<u64>, b: Option<u64>| match (a, b) {
			(Some(a), Some(b)) => Some(a.saturating_add(b)),
			(a, b) => a.or(b),
		};
		self.jobs = self.jobs.saturating_add(o.jobs);
		self.failed = self.failed.saturating_add(o.failed);
		self.wall_ms = self.wall_ms.saturating_add(o.wall_ms);
		self.cpu_ms = sum(self.cpu_ms, o.cpu_ms);
		self.unmeasured = self.unmeasured.saturating_add(o.unmeasured);
		self.gpu_ms = sum(self.gpu_ms, o.gpu_ms);
		self.peak_mb = self.peak_mb.max(o.peak_mb);
	}
}

/// GPUs a job holds: those it asks for, else one when a need names a GPU.
pub fn gpus_held(needs: &[String], gpus: Option<u32>) -> u32 {
	let named = |n: &String| n.split(['/', ':']).next() == Some("gpu");
	gpus.unwrap_or_else(|| needs.iter().any(named).into())
}

/// One line of the ledger: a job that ended, or the jobs of one array that ended about the same time.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct Spent {
	/// When it ended (ms).
	pub at_ms: u64,
	/// It ran here; else this node asked for it.
	pub ran: bool,
	/// The other node: who asked for a job that ran here, who ran one this node asked for.
	pub node: String,
	/// That node's group here.
	pub group: Option<String>,
	/// The session that asked (`AGENT:ID`), where known.
	pub session: Option<String>,
	/// The command as `jobs` lists it.
	pub command: String,
	/// It is of an array: lines that differ only in what they used become one.
	pub array: bool,
	/// What it used.
	#[serde(flatten)]
	pub used: Used,
}

/// One row of a report.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct UsageRow {
	/// What the row is of ([`UsageBy`]).
	pub key: String,
	/// With `by` node: the group of that node.
	pub group: Option<String>,
	/// The numbers.
	#[serde(flatten)]
	pub used: Used,
}

/// What one node says of its use.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct UsageReport {
	/// The node that says so.
	pub node: String,
	/// What it ran, for others and for itself.
	pub ran: Vec<UsageRow>,
	/// What its sessions asked for, wherever it ran.
	pub asked: Vec<UsageRow>,
}

/// Body of `kind::USAGE`, only between nodes outside groups, and only to one with [`crate::FEATURE_USAGE`].
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum UsageMsg {
	/// "Send me your report."
	Ask {
		/// Comes back with the answer.
		id: u64,
		/// Its rows.
		by: UsageBy,
		/// Jobs that ended since then (ms).
		since_ms: u64,
	},
	/// The answer to `Ask`.
	Report {
		/// That of `Ask`.
		id: u64,
		/// The report.
		report: UsageReport,
	},
}

/// The UTC day of `ms`: `2027-01-31`.
pub fn utc_day(ms: u64) -> String {
	// Days to a civil date (H. Hinnant), with years that begin in March.
	let z = ms / 86_400_000 + 719_468;
	let (era, doe) = (z / 146_097, z % 146_097);
	let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
	let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
	let mp = (5 * doy + 2) / 153;
	let (d, m) = (doy - (153 * mp + 2) / 5 + 1, if mp < 10 { mp + 3 } else { mp - 9 });
	format!("{:04}-{m:02}-{d:02}", yoe + era * 400 + u64::from(m <= 2))
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn days_of_known_times() {
		for (s, day) in [
			(0, "1970-01-01"),
			(951_782_399, "2000-02-28"),
			(951_782_400, "2000-02-29"),
			(951_868_800, "2000-03-01"),
			(1_798_761_599, "2026-12-31"),
			(1_798_761_600, "2027-01-01"),
			(4_107_542_400, "2100-03-01"),
		] {
			assert_eq!(utc_day(s * 1000), day);
		}
	}

	#[test]
	fn what_is_not_known_stays_unknown_and_survives_both_codecs() {
		let mut all = Used::default();
		all.add(&Used::one(1000, false, None, None, 0));
		assert_eq!((all.cpu_ms, all.gpu_ms, all.peak_mb), (None, None, None));
		all.add(&Used::one(2000, true, Some(0), Some(7), 2));
		assert_eq!((all.jobs, all.failed, all.wall_ms, all.unmeasured), (2, 1, 3000, 1));
		assert_eq!((all.cpu_ms, all.gpu_ms, all.peak_mb), (Some(0), Some(4000), Some(7)));
		let line = Spent {
			node: "laptop".into(),
			used: all,
			..Default::default()
		};
		let json = serde_json::to_string(&line).unwrap();
		assert_eq!(serde_json::from_str::<Spent>(&json).unwrap(), line);
		let cbor = crate::codec::to_cbor(&line).unwrap();
		assert_eq!(crate::codec::from_cbor::<Spent>(&cbor).unwrap(), line);
	}

	#[test]
	fn a_gpu_is_held_when_asked_for_or_named() {
		let needs = |n: &str| [n.to_string()];
		assert_eq!(gpus_held(&needs("gpu/nvidia:mem_mb>=6000"), None), 1);
		assert_eq!(gpus_held(&needs("gpu"), Some(3)), 3);
		assert_eq!(gpus_held(&needs("tool/gpu"), None), 0);
	}
}
