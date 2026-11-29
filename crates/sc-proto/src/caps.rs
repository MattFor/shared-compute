//! Requirements and how they match capabilities.
//!
//! Syntax: `seg/seg/...` optionally followed by `:attr=value` or `:attr>=number` (several joined by `,`).
//! The id segments must be a prefix of the capability's segments; `version` is an attribute too.

use crate::body::{CapState, Capability};
use anyhow::{Result, bail};
use std::fmt;

/// One requirement of a job.
#[derive(Clone, Debug, PartialEq)]
pub struct Requirement {
	/// Id segments.
	pub segments: Vec<String>,
	/// Attribute conditions.
	pub conds: Vec<Cond>,
}

/// An attribute condition.
#[derive(Clone, Debug, PartialEq)]
pub enum Cond {
	/// `attr=value` (string equality).
	Eq(String, String),
	/// `attr>=number` (numeric, or dotted version comparison).
	Ge(String, String),
}

impl Requirement {
	/// Parse `gpu/nvidia:mem_mb>=6000`.
	pub fn parse(s: &str) -> Result<Self> {
		let (id, rest) = s.trim().split_once(':').unwrap_or((s.trim(), ""));
		let segments: Vec<String> = id.split('/').filter(|x| !x.is_empty()).map(str::to_lowercase).collect();
		if segments.is_empty() {
			bail!("empty requirement {s:?}")
		}
		let mut conds = Vec::new();
		for c in rest.split(',').map(str::trim).filter(|c| !c.is_empty()) {
			if let Some((k, v)) = c.split_once(">=") {
				conds.push(Cond::Ge(k.trim().into(), v.trim().into()));
			} else if let Some((k, v)) = c.split_once('=') {
				conds.push(Cond::Eq(k.trim().into(), v.trim().into()));
			} else {
				bail!("bad condition {c:?} in {s:?}: use attr=value or attr>=number")
			}
		}
		Ok(Self { segments, conds })
	}

	/// Whether `cap` satisfies this, ignoring its state.
	pub fn matches_id(&self, cap: &Capability) -> bool {
		let have: Vec<&str> = cap.id.split('/').collect();
		self.segments.len() <= have.len()
			&& self.segments.iter().zip(&have).all(|(a, b)| a == b)
			&& self.conds.iter().all(|c| match c {
				Cond::Eq(k, v) => attr(cap, k).is_some_and(|x| x == *v),
				Cond::Ge(k, v) => attr(cap, k).is_some_and(|x| version_ge(&x, v)),
			})
	}

	/// Whether `cap` satisfies this and can be used (`Ready` or `Startable`).
	pub fn matches(&self, cap: &Capability) -> bool {
		cap.state != CapState::Down && self.matches_id(cap)
	}

	/// How specific this is (more segments first): picks the runner when several match.
	pub fn specificity(&self) -> usize {
		self.segments.len()
	}
}

impl fmt::Display for Requirement {
	fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		f.write_str(&self.segments.join("/"))?;
		for (i, c) in self.conds.iter().enumerate() {
			f.write_str(if i == 0 { ":" } else { "," })?;
			match c {
				Cond::Eq(k, v) => write!(f, "{k}={v}")?,
				Cond::Ge(k, v) => write!(f, "{k}>={v}")?,
			}
		}
		Ok(())
	}
}

fn attr(cap: &Capability, k: &str) -> Option<String> {
	if k == "version" {
		cap.version.clone().or_else(|| cap.attrs.get(k).cloned())
	} else {
		cap.attrs.get(k).cloned()
	}
}

/// `a >= b` comparing dot-separated numeric parts (`3.12.1 >= 3.12`); falls back to string order.
pub fn version_ge(a: &str, b: &str) -> bool {
	let parse = |s: &str| -> Option<Vec<u64>> {
		s.split(['.', '-', '+'])
			.take_while(|p| !p.is_empty())
			.map(|p| p.parse().ok())
			.collect()
	};
	match (parse(a), parse(b)) {
		(Some(x), Some(y)) => {
			for i in 0..x.len().max(y.len()) {
				let (p, q) = (x.get(i).copied().unwrap_or(0), y.get(i).copied().unwrap_or(0));
				if p != q {
					return p > q;
				}
			}
			true
		}
		_ => a >= b,
	}
}

/// Whether `caps` satisfy every requirement in `needs`.
pub fn satisfies(caps: &[Capability], needs: &[Requirement]) -> bool {
	needs.iter().all(|r| caps.iter().any(|c| r.matches(c)))
}

#[cfg(test)]
mod tests {
	use super::*;

	fn cap(id: &str, attrs: &[(&str, &str)], state: CapState) -> Capability {
		Capability {
			id: id.into(),
			attrs: attrs.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect(),
			state,
			..Default::default()
		}
	}

	#[test]
	fn prefix_and_attrs() {
		let gpu = cap("gpu/nvidia/rtx-9999-super", &[("mem_mb", "8192")], CapState::Ready);
		assert!(Requirement::parse("gpu").unwrap().matches(&gpu));
		assert!(Requirement::parse("gpu/nvidia").unwrap().matches(&gpu));
		assert!(!Requirement::parse("gpu/amd").unwrap().matches(&gpu));
		assert!(
			!Requirement::parse("gpu/nv").unwrap().matches(&gpu),
			"whole segments only"
		);
		assert!(Requirement::parse("gpu/nvidia:mem_mb>=6000").unwrap().matches(&gpu));
		assert!(!Requirement::parse("gpu/nvidia:mem_mb>=9000").unwrap().matches(&gpu));
		assert!(!Requirement::parse("gpu/nvidia/rtx-9999-super/x").unwrap().matches(&gpu));
	}

	#[test]
	fn states_and_versions() {
		let mut py = cap("tool/python", &[], CapState::Down);
		py.version = Some("3.12.4".into());
		let r = Requirement::parse("tool/python:version>=3.12").unwrap();
		assert!(!r.matches(&py) && r.matches_id(&py));
		py.state = CapState::Startable;
		assert!(r.matches(&py));
		assert!(version_ge("10.0", "9.9") && !version_ge("3.9", "3.12"));
		assert_eq!(r.to_string(), "tool/python:version>=3.12");
		assert!(Requirement::parse("").is_err() && Requirement::parse("x:oops").is_err());
	}
}
