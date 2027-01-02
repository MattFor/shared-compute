//! The settings `shared-compute config set` changes: bounded tunables of this node (counts, sizes, times, rates,
//! switches of its own features, folder lists). Peers, groups, invites, listeners, rights, commands and addresses are
//! not here: only the person changes those (DESIGN.md, Settings on the go).

use crate::{Config, NOTES_CAP_MAX};
use anyhow::{Result, anyhow, bail};
use std::path::Path;
use toml_edit::Value;

/// The values a key takes.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Kind {
	/// A whole number from the first to the second.
	Int(i64, i64),
	/// A number from the first to the second.
	Float(f64, f64),
	/// `true` or `false`.
	Bool,
	/// One of these words.
	Choice(&'static [&'static str]),
	/// A list of folders: `~`, `~/…` or absolute, with no hidden part.
	Folders,
	/// A list of short names: letters, digits, `-`, `_`, `.`.
	Words,
}

use Kind::{Bool, Choice, Float, Folders, Int, Words};

/// One key `config set` changes.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Key {
	/// `SECTION.KEY`, as in `config.toml`.
	pub name: &'static str,
	/// Its values.
	pub kind: Kind,
	/// A running daemon applies it only after a restart: jobs, stash and received files keep the config they started
	/// with (`Node::reload` names them).
	pub restart: bool,
}

const fn live(name: &'static str, kind: Kind) -> Key {
	Key {
		name,
		kind,
		restart: false,
	}
}

const fn restart(name: &'static str, kind: Kind) -> Key {
	Key {
		name,
		kind,
		restart: true,
	}
}

const NOTES_CAP: i64 = NOTES_CAP_MAX as i64;

/// Every settable key. A value that turns a protection off (a 0 that means no limit, a huge size) is outside the
/// bounds, unless the docs give it a meaning of its own: `jobs.cpus_per_job`, `jobs.min_mem_mb`, `jobs.max_load` and
/// `files.keep_days` take 0.
pub const KEYS: &[Key] = &[
	live("jobs.admit", Choice(&["slots", "load"])),
	restart("jobs.max_jobs", Int(0, 1024)),
	restart("jobs.pending_per_origin", Int(0, 1024)),
	restart("jobs.pending_jobs", Int(0, 4096)),
	restart("jobs.pending_manifest_mb", Int(0, 4096)),
	restart("jobs.cpus_per_job", Int(0, 1024)),
	restart("jobs.max_cpus_per_job", Int(0, 1024)),
	restart("jobs.enforce_mem", Bool),
	restart("jobs.nice", Int(0, 19)),
	restart("jobs.auto_place", Bool),
	restart("jobs.max_upload_mb", Int(0, 65_536)),
	restart("jobs.max_download_mb", Int(0, 65_536)),
	restart("jobs.orphan_grace_s", Int(10, 86_400)),
	live("jobs.lost_after_s", Int(0, 604_800)),
	restart("jobs.detach_grace_s", Int(60, 604_800)),
	restart("jobs.detach_log_mb", Int(1, 65_536)),
	restart("jobs.detach_days", Int(1, 3650)),
	restart("jobs.resume", Bool),
	restart("jobs.max_runtime_s", Int(60, 604_800)),
	restart("jobs.weight", Float(0.1, 100.0)),
	restart("jobs.workspace_max_gb", Int(0, 16_384)),
	restart("jobs.min_mem_mb", Int(0, 1_048_576)),
	restart("jobs.max_load", Float(0.0, 4096.0)),
	live("limits.chat_per_hour", Int(0, 100_000)),
	live("limits.chat_mb_per_hour", Int(0, 1024)),
	live("limits.chat_text_kb", Int(1, 1024)),
	live("limits.unread_per_node", Int(0, 100_000)),
	live("limits.unread_per_group", Int(0, 100_000)),
	restart("limits.files_mb_per_node", Int(0, 65_536)),
	live("limits.notices_per_minute", Int(0, 600)),
	restart("limits.notify_commands", Int(1, 16)),
	live("handoff.battery_percent", Int(0, 100)),
	live("handoff.wait_s", Int(5, 55)),
	live("handoff.follow_days", Int(1, 90)),
	live("handoff.transcript_mb", Int(1, 512)),
	restart("files.max_mb", Int(0, 65_536)),
	restart("files.max_files", Int(0, 1_000_000)),
	restart("files.keep_days", Int(0, 3650)),
	restart("stash.max_gb", Int(0, 65_536)),
	restart("stash.min_free_gb", Int(1, 65_536)),
	live("notes.enabled", Bool),
	live("notes.per_project", Int(0, NOTES_CAP)),
	live("notes.total", Int(0, NOTES_CAP)),
	live("notes.tombstones", Int(0, NOTES_CAP)),
	live("notes.tombstone_days", Int(1, 3650)),
	live("notes.per_peer_hour", Int(0, 100_000)),
	live("workspace.hint", Bool),
	live("workspace.folders", Folders),
	live("workspace.interval_s", Int(10, 86_400)),
	live("workspace.max_file_mb", Int(0, 65_536)),
	live("workspace.max_files", Int(0, 1_000_000)),
	live("workspace.max_total_mb", Int(0, 1_048_576)),
	live("workspace.bin_days", Int(1, 365)),
	live("workspace.bin_mb", Int(0, 1_048_576)),
	live("workspace.conflicts_max", Int(0, 10_000)),
	live("wake.notice", Bool),
	live("wake.min_gap_s", Int(10, 3600)),
	live("wake.per_hour", Int(0, 120)),
	live("wake.unattended", Int(1, 1000)),
	live("hints.pressure", Bool),
	live("notify.on_agent_finish", Bool),
	live("presence.source", Choice(&["x11", "ioreg", "command", "none"])),
	live("presence.active_s", Int(10, 86_400)),
	live("presence.remote_clients", Words),
	live("presence.priority", Int(-100, 100)),
	live("network.metered", Choice(&["", "auto", "yes", "no"])),
	live("network.cellular_ifaces", Words),
	live("policy.node_info_kb", Int(16, 960)),
];

/// Most entries in a list value.
const LIST_MAX: usize = 64;

/// The settable key `name`, or why it is not one and what changes it instead.
pub fn key(name: &str) -> Result<&'static Key> {
	if let Some(k) = KEYS.iter().find(|k| k.name == name) {
		return Ok(k);
	}
	let section = name.split('.').next().unwrap_or_default();
	let instead = match section {
		"peer" => {
			"the person changes peers and their rights with `shared-compute peer add`, `peer allow` and `peer rm`"
		}
		"group" => {
			"the person changes groups with `shared-compute group create`, `group set`, `group kick` and `group leave`"
		}
		"listen" | "discovery" => "the person opens listeners with `shared-compute invite --listen`, or in config.toml",
		"hub" => "the person chooses a hub with `shared-compute invite --hub HOST`, or in config.toml",
		_ if name == "name" || section == "capability" || current(&Config::default(), name).is_some() => {
			"only the person changes it, in config.toml"
		}
		_ => bail!("there is no setting {name}: `shared-compute config get` lists them"),
	};
	bail!("{name} is not a setting `config set` changes: {instead}")
}

/// The value of `key` (`SECTION.KEY`) in `cfg`; `None` while it is unset (`jobs.max_jobs`) or unknown.
pub fn current(cfg: &Config, key: &str) -> Option<toml::Value> {
	let (section, name) = key.split_once('.')?;
	toml::Value::try_from(cfg).ok()?.get(section)?.get(name).cloned()
}

/// A value as people read it: TOML, `unset` for none, a float as the config holds it.
pub fn show(v: Option<&toml::Value>) -> String {
	match v {
		None => "unset".into(),
		Some(toml::Value::Float(f)) => (*f as f32).to_string(),
		Some(v) => v.to_string(),
	}
}

impl Key {
	/// `text` as a value of this key: TOML (`4096`, `true`, `["~/src"]`) or a bare word; a list may also be given as
	/// names joined by commas.
	pub fn parse(&self, text: &str) -> Result<Value> {
		let t = text.trim();
		let toml: Option<Value> = t.parse().ok();
		let bad = || anyhow!("{}: {t:?} is outside its bounds ({})", self.name, self.bounds());
		Ok(match self.kind {
			Int(min, max) => toml
				.as_ref()
				.and_then(Value::as_integer)
				.filter(|n| (min..=max).contains(n))
				.ok_or_else(bad)?
				.into(),
			Float(min, max) => toml
				.as_ref()
				.and_then(|v| v.as_float().or(v.as_integer().map(|n| n as f64)))
				.filter(|n| (min..=max).contains(n))
				.ok_or_else(bad)?
				.into(),
			Bool => toml.as_ref().and_then(Value::as_bool).ok_or_else(bad)?.into(),
			Choice(words) => {
				let w = toml.as_ref().and_then(Value::as_str).unwrap_or(t);
				words.iter().find(|x| **x == w).ok_or_else(bad)?.to_string().into()
			}
			Folders | Words => {
				let words = |s: &str| -> Vec<String> {
					s.split(',')
						.map(str::trim)
						.filter(|s| !s.is_empty())
						.map(String::from)
						.collect()
				};
				let items: Vec<String> = match &toml {
					Some(Value::Array(a)) => a
						.iter()
						.map(|v| v.as_str().map(String::from))
						.collect::<Option<_>>()
						.ok_or_else(bad)?,
					Some(Value::String(s)) => words(s.value()),
					_ => words(t),
				};
				if items.len() > LIST_MAX || !items.iter().all(|i| self.fits(i)) {
					return Err(bad());
				}
				Value::Array(items.iter().map(String::as_str).collect())
			}
		})
	}

	/// Whether `item` may stand in a list of this key.
	fn fits(&self, item: &str) -> bool {
		match self.kind {
			Folders => {
				// `~//x` would name `/x`, not a folder in the home folder.
				let plain = |r: &str| !r.contains('\\') && r.split('/').all(|c| !c.is_empty());
				let in_home = item.strip_prefix("~/").is_some_and(|r| plain(r.trim_end_matches('/')));
				item.len() <= 4096
					&& (item == "~" || in_home || Path::new(item).is_absolute())
					&& !item.split(['/', '\\']).any(|c| c.starts_with('.'))
					&& !item.chars().any(crate::text::is_hidden)
			}
			_ => {
				!item.is_empty()
					&& item.len() <= 64
					&& item.chars().all(|c| c.is_ascii_alphanumeric() || "-_.".contains(c))
			}
		}
	}

	/// What values it takes, for people.
	pub fn bounds(&self) -> String {
		match self.kind {
			Int(a, b) => format!("{a} to {b}"),
			Float(a, b) => format!("{a} to {b}"),
			Bool => "true or false".into(),
			Choice(w) => w
				.iter()
				.map(|w| if w.is_empty() { "\"\"" } else { *w })
				.collect::<Vec<_>>()
				.join(", "),
			Folders => "a list of folders: ~, ~/... or absolute, none hidden".into(),
			Words => "a list of names: letters, digits, - _ .".into(),
		}
	}

	/// A value inside the bounds other than `now`, for tests that change every key.
	pub fn other(&self, now: Option<&toml::Value>) -> String {
		match self.kind {
			Int(a, b) => (if now.and_then(toml::Value::as_integer) == Some(b) {
				a
			} else {
				b
			})
			.to_string(),
			Float(a, b) => (if now.and_then(toml::Value::as_float) == Some(b) {
				a
			} else {
				b
			})
			.to_string(),
			Bool => (!now.and_then(toml::Value::as_bool).unwrap_or(false)).to_string(),
			Choice(w) => w
				.iter()
				.find(|w| now.and_then(toml::Value::as_str) != Some(**w))
				.copied()
				.unwrap_or_default()
				.to_string(),
			Folders => "~/projects".into(),
			Words => "other".into(),
		}
	}
}

#[cfg(test)]
mod tests {
	use super::*;
	use crate::{Paths, init};

	fn toml_of(v: &Value) -> toml::Value {
		toml::from_str::<toml::Table>(&format!("v = {v}")).unwrap()["v"].clone()
	}

	/// The table walk: each key is in the config schema, takes a value inside its bounds and its default, refuses
	/// values outside them, and goes back to its default when unset.
	#[test]
	fn every_key_is_in_the_schema_and_keeps_its_bounds() {
		let d = tempfile::tempdir().unwrap();
		let p = Paths::from_home(d.path());
		init(&p, Some("alpha")).unwrap();
		let f = p.config_file();
		std::fs::write(&f, format!("# keep me\n{}", std::fs::read_to_string(&f).unwrap())).unwrap();
		let defaults = Config::default();
		let mut seen = std::collections::BTreeSet::new();
		for k in KEYS {
			assert!(seen.insert(k.name), "{} is listed twice", k.name);
			assert_eq!(key(k.name).unwrap(), k);
			match current(&defaults, k.name) {
				Some(v) => assert!(
					k.parse(&v.to_string()).is_ok(),
					"{}: its default {v} is out of bounds",
					k.name
				),
				None => assert_eq!(k.name, "jobs.max_jobs", "only an unset key has no default value"),
			}
			let before = current(&Config::load(&p).unwrap(), k.name);
			let other = k.other(before.as_ref());
			assert!(Config::set_key(&p, k, Some(&other)).unwrap(), "{}", k.name);
			let now = current(&Config::load(&p).unwrap(), k.name);
			assert_eq!(
				now,
				Some(toml_of(&k.parse(&other).unwrap())),
				"{} did not reach the config",
				k.name
			);
			assert!(
				!Config::set_key(&p, k, Some(&other)).unwrap(),
				"{}: the same value again",
				k.name
			);
			let outside: Vec<String> = match k.kind {
				Int(a, b) => vec![(a - 1).to_string(), (b + 1).to_string(), "1.5".into(), "many".into()],
				Float(a, b) => vec![(a - 1.0).to_string(), (b + 1.0).to_string(), "many".into()],
				Bool => vec!["yes".into(), "1".into()],
				Choice(_) => vec!["nonsense".into(), "1".into()],
				Folders => ["relative/path", "~/.ssh", "/srv/../etc", "~/a/.git/b", "~user/x", "[1]"]
					.map(String::from)
					.to_vec(),
				Words => ["two words", "a/b", "[1]", "x".repeat(65).as_str()]
					.map(String::from)
					.to_vec(),
			};
			for bad in outside {
				let e = Config::set_key(&p, k, Some(&bad)).unwrap_err();
				assert!(
					format!("{e:#}").contains("outside its bounds"),
					"{} {bad}: {e:#}",
					k.name
				);
			}
			assert_eq!(
				current(&Config::load(&p).unwrap(), k.name),
				now,
				"{}: a refusal wrote nothing",
				k.name
			);
			Config::set_key(&p, k, None).unwrap();
			assert_eq!(
				current(&Config::load(&p).unwrap(), k.name),
				current(&defaults, k.name),
				"{} is back at its default",
				k.name
			);
		}
		let text = std::fs::read_to_string(&f).unwrap();
		assert!(text.starts_with("# keep me\n"), "comments stay: {text}");
	}

	#[test]
	fn lists_take_toml_or_commas() {
		let k = key("workspace.folders").unwrap();
		let list = |t: &str| toml_of(&k.parse(t).unwrap());
		// An absolute path of this system.
		let abs = if cfg!(windows) { "C:/srv/x" } else { "/srv/x" };
		let want = toml_of(&k.parse(&format!(r#"["~/src", "{abs}"]"#)).unwrap());
		assert_eq!(list(&format!("~/src, {abs}")), want);
		assert_eq!(list(&format!(r#""~/src,{abs}""#)), want);
		assert_eq!(list("[]"), toml::Value::Array(vec![]));
		assert_eq!(list("~"), toml::Value::Array(vec!["~".into()]));
		assert!(k.parse(&vec!["~/a"; LIST_MAX + 1].join(",")).is_err());
		assert!(k.parse("~/a\u{202e}b").is_err(), "no hidden characters");
		for bad in ["~/", "~//", "~//work", "~/a//b", r"~/a\b"] {
			assert!(k.parse(bad).is_err(), "{bad:?} is not a folder in the home folder");
		}
		assert_eq!(list("~/a/b/"), toml::Value::Array(vec!["~/a/b/".into()]));
	}

	#[test]
	fn keys_outside_the_table_name_what_changes_them() {
		for (name, says) in [
			("peer.allow", "peer allow"),
			("group.allow", "group set"),
			("listen.tcp", "invite --listen"),
			("hub.at", "invite --hub"),
			("discovery.mdns", "invite --listen"),
			("name", "only the person"),
			("policy.introduced_allow", "only the person"),
			("jobs.sandbox", "only the person"),
			("jobs.mcp_here", "only the person"),
			("jobs.root", "only the person"),
			("jobs.workdir", "only the person"),
			("tunnel.allow", "only the person"),
			("stash.dir", "only the person"),
			("wake.from_groups", "only the person"),
			("wake.keys", "only the person"),
			("wake.native", "only the person"),
			("notify.command", "only the person"),
			("mesh.gossip_s", "only the person"),
			("capability.id", "only the person"),
			("jobs.max_jbos", "no setting"),
			("nothing", "no setting"),
		] {
			let e = key(name).unwrap_err().to_string();
			assert!(e.contains(says) && !e.contains('\n'), "{name}: {e}");
		}
	}

	#[test]
	fn the_docs_list_exactly_the_keys_of_the_table() {
		let doc = include_str!("../../../docs/config.md");
		let part = doc
			.split("\n## Settings on the go\n")
			.nth(1)
			.expect("a section Settings on the go");
		let part = part.split("\n## ").next().unwrap();
		let lines: Vec<&str> = part.lines().filter(|l| l.starts_with("- `")).collect();
		let want: Vec<String> = KEYS
			.iter()
			.map(|k| {
				let when = if k.restart { "; after a restart" } else { "" };
				format!("- `{}`: {}{when}", k.name, k.bounds())
			})
			.collect();
		assert_eq!(lines, want, "docs/config.md, Settings on the go");
	}
}
