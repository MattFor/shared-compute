//! Comment-preserving edits of `config.toml` (peer add and remove).

use crate::PeerConfig;
use anyhow::{Context, Result};
use std::path::Path;
use toml_edit::{ArrayOfTables, DocumentMut, Item, Table, value};

fn read(f: &Path) -> Result<DocumentMut> {
	let text = std::fs::read_to_string(f).with_context(|| format!("reading {}", f.display()))?;
	text.parse::<DocumentMut>()
		.with_context(|| format!("parsing {}", f.display()))
}

fn write(f: &Path, doc: &DocumentMut) -> Result<()> {
	let tmp = f.with_extension("toml.tmp");
	std::fs::write(&tmp, doc.to_string())?;
	std::fs::rename(&tmp, f)?;
	Ok(())
}

fn peer_table(p: &PeerConfig) -> Result<Table> {
	let mut t = Table::new();
	t["name"] = value(p.name.as_str());
	t["key"] = value(p.key.to_string());
	let mut allow = toml_edit::Array::new();
	for a in &p.allow {
		allow.push(a.to_string());
	}
	t["allow"] = value(allow);
	t["send"] = value(p.send.iter().map(ToString::to_string).collect::<toml_edit::Array>());
	if let Some(d) = &p.dial {
		let (k, v) = match d {
			crate::DialSpec::Ssh(s) => ("ssh", s),
			crate::DialSpec::Exec(s) => ("exec", s),
			crate::DialSpec::Tcp(s) => ("tcp", s),
			crate::DialSpec::Unix(s) => ("unix", s),
		};
		let mut it = toml_edit::InlineTable::new();
		it.insert(k, v.as_str().into());
		t["dial"] = value(it);
	}
	if let Some(w) = &p.wake {
		t["wake"] = value(w.as_str());
	}
	if !p.addrs.is_empty() {
		t["addrs"] = value(p.addrs.iter().map(String::as_str).collect::<toml_edit::Array>());
	}
	Ok(t)
}

pub(crate) fn upsert_peer(f: &Path, p: &PeerConfig) -> Result<()> {
	let mut doc = read(f)?;
	let new = peer_table(p)?;
	// An empty inline `peer = []` becomes a list of tables.
	if doc
		.get("peer")
		.and_then(Item::as_array)
		.is_some_and(toml_edit::Array::is_empty)
	{
		doc.remove("peer");
	}
	let peers = doc.entry("peer").or_insert(Item::ArrayOfTables(ArrayOfTables::new()));
	let arr = peers
		.as_array_of_tables_mut()
		.context("`peer` in config.toml is not a list of [[peer]] tables")?;
	let at = arr
		.iter()
		.position(|t| t.get("name").and_then(|v| v.as_str()) == Some(p.name.as_str()));
	match at {
		Some(i) => *arr.get_mut(i).context("peer vanished")? = new,
		None => arr.push(new),
	}
	write(f, &doc)?;
	crate::Config::load(&crate::Paths {
		config_dir: f.parent().map(Path::to_path_buf).unwrap_or_default(),
		state_dir: Default::default(),
		cache_dir: Default::default(),
		run_dir: Default::default(),
	})
	.context("the edited config.toml does not load")?;
	Ok(())
}

pub(crate) fn remove_peer(f: &Path, name: &str) -> Result<bool> {
	let mut doc = read(f)?;
	let Some(arr) = doc.get_mut("peer").and_then(Item::as_array_of_tables_mut) else {
		return Ok(false);
	};
	let before = arr.len();
	arr.retain(|t| t.get("name").and_then(|v| v.as_str()) != Some(name));
	let removed = arr.len() != before;
	if removed {
		write(f, &doc)?;
	}
	Ok(removed)
}

#[cfg(test)]
mod tests {
	use crate::*;

	#[test]
	fn upsert_and_remove_keep_comments() {
		let d = tempfile::tempdir().unwrap();
		let p = Paths::from_home(d.path());
		init(&p, Some("alpha")).unwrap();
		let f = p.config_file();
		let text = std::fs::read_to_string(&f).unwrap();
		std::fs::write(&f, format!("# keep me\n{text}")).unwrap();
		let key = Identity::generate("b").public();
		let peer = PeerConfig {
			allow: vec![Permission::Message, Permission::Jobs],
			send: vec![Grant::Notify],
			dial: Some(DialSpec::Exec("true".into())),
			..PeerConfig::new("beta", key)
		};
		Config::upsert_peer(&p, &peer).unwrap();
		Config::upsert_peer(&p, &peer).unwrap();
		let c = Config::load(&p).unwrap();
		assert_eq!(c.peers.len(), 1);
		assert_eq!(c.peers[0], peer);
		assert!(std::fs::read_to_string(&f).unwrap().contains("# keep me"));
		assert!(Config::remove_peer(&p, "beta").unwrap());
		assert!(!Config::remove_peer(&p, "beta").unwrap());
		assert!(Config::load(&p).unwrap().peers.is_empty());
	}
}
