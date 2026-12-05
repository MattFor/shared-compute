//! Comment-preserving edits of `config.toml` (peers and groups).

use crate::{GroupConfig, PeerConfig};
use anyhow::{Context, Result};
use sc_proto::PublicKey;
use std::path::Path;
use toml_edit::{ArrayOfTables, DocumentMut, Item, Table, value};

fn read(f: &Path) -> Result<DocumentMut> {
	let text = std::fs::read_to_string(f).with_context(|| format!("reading {}", f.display()))?;
	text.parse::<DocumentMut>()
		.with_context(|| format!("parsing {}", f.display()))
}

/// Replace `f` through a temporary file and a rename, keeping `f`'s permission bits.
fn write(f: &Path, doc: &DocumentMut) -> Result<()> {
	use std::io::Write;
	let tmp = f.with_extension("toml.tmp");
	let mode = std::fs::metadata(f)
		.ok()
		.filter(|_| crate::os::MODES)
		.map(|m| crate::os::mode_of(&m) & 0o7777);
	let mut out = std::fs::File::create(&tmp).with_context(|| format!("writing {}", tmp.display()))?;
	// Before any text goes in, so a private config is never readable by others, not even briefly.
	if let Some(m) = mode {
		crate::os::set_mode(&tmp, m)?;
	}
	out.write_all(doc.to_string().as_bytes())?;
	out.sync_all()?;
	drop(out);
	std::fs::rename(&tmp, f).with_context(|| format!("writing {}", f.display()))?;
	Ok(())
}

fn load(f: &Path) -> Result<crate::Config> {
	crate::Config::load(&crate::Paths {
		config_dir: f.parent().map(Path::to_path_buf).unwrap_or_default(),
		state_dir: Default::default(),
		cache_dir: Default::default(),
		run_dir: Default::default(),
	})
}

fn list<T: ToString>(items: &[T]) -> Item {
	value(items.iter().map(ToString::to_string).collect::<toml_edit::Array>())
}

/// `group`: the peer's group. `allow` and `send` equal to the group's are left out, so the peer follows later
/// changes to the group.
fn peer_table(p: &PeerConfig, group: Option<&GroupConfig>) -> Table {
	let mut t = Table::new();
	t["name"] = value(p.name.as_str());
	t["key"] = value(p.key.to_string());
	if let Some(g) = &p.group {
		t["group"] = value(g.as_str());
	}
	if group.is_none_or(|g| g.allow != p.allow) {
		t["allow"] = list(&p.allow);
	}
	if group.is_none_or(|g| g.send != p.send) {
		t["send"] = list(&p.send);
	}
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
		t["addrs"] = list(&p.addrs);
	}
	if p.sandbox {
		t["sandbox"] = value(true);
	}
	t
}

/// The `[[name]]` list of tables, made when missing (an empty inline `name = []` becomes one).
fn tables<'a>(doc: &'a mut DocumentMut, name: &str) -> Result<&'a mut ArrayOfTables> {
	if doc
		.get(name)
		.and_then(Item::as_array)
		.is_some_and(toml_edit::Array::is_empty)
	{
		doc.remove(name);
	}
	doc.entry(name)
		.or_insert(Item::ArrayOfTables(ArrayOfTables::new()))
		.as_array_of_tables_mut()
		.with_context(|| format!("`{name}` in config.toml is not a list of [[{name}]] tables"))
}

fn named(t: &Table, name: &str) -> bool {
	t.get("name").and_then(|v| v.as_str()) == Some(name)
}

pub(crate) fn upsert_peer(f: &Path, p: &PeerConfig) -> Result<()> {
	let group = match &p.group {
		Some(g) => Some(
			load(f)?
				.group(g)
				.cloned()
				.with_context(|| format!("there is no [[group]] {g}"))?,
		),
		None => None,
	};
	let mut doc = read(f)?;
	let new = peer_table(p, group.as_ref());
	let arr = tables(&mut doc, "peer")?;
	let at = arr.iter().position(|t| named(t, &p.name));
	match at {
		Some(i) => *arr.get_mut(i).context("peer vanished")? = new,
		None => arr.push(new),
	}
	write(f, &doc)?;
	load(f).context("the edited config.toml does not load")?;
	Ok(())
}

/// Change only the `key` of peer `name`, keeping the rest of its table as it is. False when there is no such peer.
pub(crate) fn set_peer_key(f: &Path, name: &str, key: &PublicKey) -> Result<bool> {
	let mut doc = read(f)?;
	let Some(t) = doc
		.get_mut("peer")
		.and_then(Item::as_array_of_tables_mut)
		.and_then(|a| a.iter_mut().find(|t| named(t, name)))
	else {
		return Ok(false);
	};
	t["key"] = value(key.to_string());
	write(f, &doc)?;
	load(f).context("the edited config.toml does not load")?;
	Ok(true)
}

pub(crate) fn remove_peer(f: &Path, name: &str) -> Result<bool> {
	let mut doc = read(f)?;
	let Some(arr) = doc.get_mut("peer").and_then(Item::as_array_of_tables_mut) else {
		return Ok(false);
	};
	let before = arr.len();
	arr.retain(|t| !named(t, name));
	let removed = arr.len() != before;
	if removed {
		write(f, &doc)?;
	}
	Ok(removed)
}

pub(crate) fn ensure_group(f: &Path, g: &GroupConfig) -> Result<bool> {
	if load(f)?.group(&g.name).is_some() {
		return Ok(false);
	}
	let mut doc = read(f)?;
	let mut t = Table::new();
	t["name"] = value(g.name.as_str());
	t["allow"] = list(&g.allow);
	t["send"] = list(&g.send);
	t["sandbox"] = value(g.sandbox);
	t["share_sessions"] = value(g.share_sessions);
	tables(&mut doc, "group")?.push(t);
	write(f, &doc)?;
	load(f).context("the edited config.toml does not load")?;
	Ok(true)
}

pub(crate) fn remove_group(f: &Path, name: &str) -> Result<Option<Vec<String>>> {
	let mut doc = read(f)?;
	let Some(groups) = doc.get_mut("group").and_then(Item::as_array_of_tables_mut) else {
		return Ok(None);
	};
	let before = groups.len();
	groups.retain(|t| !named(t, name));
	if groups.len() == before {
		return Ok(None);
	}
	let mut gone = Vec::new();
	if let Some(peers) = doc.get_mut("peer").and_then(Item::as_array_of_tables_mut) {
		peers.retain(|t| {
			let member = t.get("group").and_then(|v| v.as_str()) == Some(name);
			if member && let Some(n) = t.get("name").and_then(|v| v.as_str()) {
				gone.push(n.to_string());
			}
			!member
		});
	}
	write(f, &doc)?;
	Ok(Some(gone))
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
			sandbox: true,
			..PeerConfig::new("beta", key)
		};
		Config::upsert_peer(&p, &peer).unwrap();
		Config::upsert_peer(&p, &peer).unwrap();
		let c = Config::load(&p).unwrap();
		assert_eq!(c.peers.len(), 1);
		assert_eq!(c.peers[0], peer, "every field survives, sandbox included");
		assert!(std::fs::read_to_string(&f).unwrap().contains("# keep me"));
		let id = Identity::generate("beta");
		Config::upsert_peer(
			&p,
			&PeerConfig {
				key: id.legacy_public(),
				..peer.clone()
			},
		)
		.unwrap();
		std::fs::write(
			&f,
			std::fs::read_to_string(&f)
				.unwrap()
				.replace("sandbox = true", "# in the table\nsandbox = true"),
		)
		.unwrap();
		assert!(Config::set_peer_key(&p, "beta", &id.public()).unwrap());
		assert!(!Config::set_peer_key(&p, "nobody", &id.public()).unwrap());
		assert_eq!(
			Config::load(&p).unwrap().peers[0].key,
			id.public(),
			"a protocol 2 key loads and is replaced"
		);
		assert!(
			std::fs::read_to_string(&f).unwrap().contains("# in the table"),
			"the rest of the table stays"
		);
		assert!(Config::remove_peer(&p, "beta").unwrap());
		assert!(!Config::remove_peer(&p, "beta").unwrap());
		assert!(Config::load(&p).unwrap().peers.is_empty());
	}

	#[test]
	fn group_peers_inherit_and_leave_with_their_group() {
		let d = tempfile::tempdir().unwrap();
		let p = Paths::from_home(d.path());
		init(&p, Some("alpha")).unwrap();
		let g = GroupConfig {
			name: "team".into(),
			allow: vec![Permission::Message, Permission::Jobs],
			send: vec![Grant::Jobs],
			..Default::default()
		};
		let member = |n: &str| PeerConfig {
			group: Some("team".into()),
			allow: g.allow.clone(),
			send: g.send.clone(),
			..PeerConfig::new(n, Identity::generate(n).public())
		};
		assert!(
			Config::upsert_peer(&p, &member("beta")).is_err(),
			"the group must exist first"
		);
		assert!(Config::ensure_group(&p, &g).unwrap());
		let other = GroupConfig {
			name: "team".into(),
			..Default::default()
		};
		assert!(!Config::ensure_group(&p, &other).unwrap(), "an existing group is kept");
		Config::upsert_peer(&p, &member("beta")).unwrap();
		let narrow = PeerConfig {
			allow: vec![Permission::Message],
			..member("gamma")
		};
		Config::upsert_peer(&p, &narrow).unwrap();
		Config::upsert_peer(&p, &PeerConfig::new("home", Identity::generate("home").public())).unwrap();
		let text = std::fs::read_to_string(p.config_file()).unwrap();
		let entry = |n: &str| text.split("[[").find(|t| t.contains(n)).unwrap().to_string();
		assert!(
			!entry("beta").contains("allow") && !entry("beta").contains("send"),
			"{text}"
		);
		assert!(
			entry("gamma").contains("allow") && !entry("gamma").contains("send"),
			"{text}"
		);
		let c = Config::load(&p).unwrap();
		assert_eq!(c.peer("beta").unwrap().allow, g.allow);
		assert_eq!(c.peer("gamma").unwrap().allow, [Permission::Message]);
		// The group loses jobs; gamma asks for tunnel on top of what it had.
		let edited = text
			.replacen("allow = [\"message\", \"jobs\"]", "allow = [\"message\"]", 1)
			.replace(
				"group = \"team\"\nallow = [\"message\"]",
				"group = \"team\"\nallow = [\"message\", \"tunnel\"]",
			);
		assert_ne!(edited, text);
		std::fs::write(p.config_file(), edited).unwrap();
		let c = Config::load(&p).unwrap();
		assert_eq!(
			c.peer("beta").unwrap().allow,
			[Permission::Message],
			"a narrower group narrows its peers"
		);
		assert_eq!(
			c.peer("gamma").unwrap().allow,
			[Permission::Message],
			"a peer cannot widen its group"
		);
		assert_eq!(c.peer("beta").unwrap().send, [Grant::Jobs]);
		assert_eq!(
			c.peer("home").unwrap().send,
			ALL_GRANTS,
			"peers outside groups are unchanged"
		);
		let mut gone = Config::remove_group(&p, "team").unwrap().unwrap();
		gone.sort();
		assert_eq!(gone, ["beta", "gamma"]);
		let c = Config::load(&p).unwrap();
		assert!(c.groups.is_empty() && c.peers.len() == 1);
		assert_eq!(Config::remove_group(&p, "team").unwrap(), None);
		std::fs::write(
			p.config_file(),
			format!(
				"name = \"alpha\"\n[[peer]]\nname = \"x\"\nkey = \"{}\"\ngroup = \"nope\"\n",
				c.peers[0].key
			),
		)
		.unwrap();
		assert!(Config::load(&p).is_err(), "a peer in a missing group");
	}

	#[cfg(unix)]
	#[test]
	fn edits_keep_the_files_mode() {
		use std::os::unix::fs::PermissionsExt;
		let d = tempfile::tempdir().unwrap();
		let p = Paths::from_home(d.path());
		init(&p, Some("alpha")).unwrap();
		let f = p.config_file();
		let mode = || std::fs::metadata(&f).unwrap().permissions().mode() & 0o7777;
		let id = Identity::generate("beta");
		for want in [0o600, 0o640] {
			set_mode(&f, want).unwrap();
			Config::upsert_peer(&p, &PeerConfig::new("beta", id.legacy_public())).unwrap();
			assert_eq!(mode(), want, "upsert_peer");
			assert!(Config::set_peer_key(&p, "beta", &id.public()).unwrap());
			assert_eq!(mode(), want, "set_peer_key");
			assert!(Config::remove_peer(&p, "beta").unwrap());
			assert_eq!(mode(), want, "remove_peer");
		}
	}
}
