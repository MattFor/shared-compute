//! Comment-preserving edits of `config.toml` (peers, groups, listeners, settings). The CLI and the daemon both edit
//! it, so each read-change-write holds an exclusive lock on `config.toml.lock` (`locked`).

use crate::{GroupConfig, GroupEdit, PeerConfig, Permission};
use anyhow::{Context, Result, bail};
use sc_proto::PublicKey;
use std::path::Path;
use toml_edit::{ArrayOfTables, DocumentMut, Item, Table, value};

fn read(f: &Path) -> Result<DocumentMut> {
	let text = std::fs::read_to_string(f).with_context(|| format!("reading {}", f.display()))?;
	text.parse::<DocumentMut>()
		.with_context(|| format!("parsing {}", f.display()))
}

/// Run `edit` while holding the exclusive lock beside `f`, so no other process changes `f` between its read and its
/// write. The lock goes when the file handle closes, also on a crash.
fn locked<T>(f: &Path, edit: impl FnOnce() -> Result<T>) -> Result<T> {
	let at = f.with_extension("toml.lock");
	let lock = std::fs::OpenOptions::new()
		.create(true)
		.truncate(false)
		.write(true)
		.open(&at)
		.with_context(|| format!("opening {}", at.display()))?;
	lock.lock().with_context(|| format!("locking {}", at.display()))?;
	edit()
}

/// Replace `f` through a new temporary file of its own and a rename, keeping `f`'s permission bits.
fn write(f: &Path, doc: &DocumentMut) -> Result<()> {
	use std::io::Write;
	let tmp = f.with_extension(format!("toml.{}.tmp", sc_proto::MsgId::random()));
	let mode = std::fs::metadata(f)
		.ok()
		.filter(|_| crate::os::MODES)
		.map(|m| crate::os::mode_of(&m) & 0o7777);
	let mut out = std::fs::OpenOptions::new()
		.write(true)
		.create_new(true)
		.open(&tmp)
		.with_context(|| format!("writing {}", tmp.display()))?;
	let done = (|| {
		// Before any text goes in, so a private config is never readable by others, not even briefly.
		if let Some(m) = mode {
			crate::os::set_mode(&tmp, m)?;
		}
		out.write_all(doc.to_string().as_bytes())?;
		out.sync_all()?;
		drop(out);
		std::fs::rename(&tmp, f).with_context(|| format!("writing {}", f.display()))
	})();
	if done.is_err() {
		let _ = std::fs::remove_file(&tmp);
	}
	done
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
			crate::DialSpec::Hub(s) => ("hub", s),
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
	locked(f, || upsert_peer_unlocked(f, p))
}

pub(crate) fn add_peer_unless(
	f: &Path,
	p: &PeerConfig,
	refuse: impl FnOnce(&crate::Config) -> Option<String>,
) -> Result<Option<String>> {
	locked(f, || match refuse(&load(f)?) {
		Some(why) => Ok(Some(why)),
		None => upsert_peer_unlocked(f, p).map(|()| None),
	})
}

fn upsert_peer_unlocked(f: &Path, p: &PeerConfig) -> Result<()> {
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
	locked(f, || set_peer_key_unlocked(f, name, key))
}

fn set_peer_key_unlocked(f: &Path, name: &str, key: &PublicKey) -> Result<bool> {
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
	locked(f, || remove_peer_unlocked(f, name))
}

fn remove_peer_unlocked(f: &Path, name: &str) -> Result<bool> {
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

/// A limit as a TOML integer.
fn int(n: u64) -> Result<Item> {
	Ok(value(i64::try_from(n).context("a limit is too large")?))
}

/// Set (or, when unset, remove) the group keys that may be left out: `introduced_*`, and limits that are 0.
fn optional_keys(t: &mut Table, g: &GroupConfig) -> Result<()> {
	match &g.introduced_allow {
		Some(v) => t["introduced_allow"] = list(v),
		None => drop(t.remove("introduced_allow")),
	}
	match &g.introduced_send {
		Some(v) => t["introduced_send"] = list(v),
		None => drop(t.remove("introduced_send")),
	}
	let limits = [
		("max_jobs", u64::from(g.max_jobs)),
		("cpus_per_job", u64::from(g.cpus_per_job)),
		("max_gpus", u64::from(g.max_gpus)),
		("max_runtime_s", g.max_runtime_s),
		("files_max_mb", g.files_max_mb),
		("stash_max_gb", g.stash_max_gb),
		("files_total_mb", g.files_total_mb),
	];
	for (k, n) in limits {
		if n == 0 {
			t.remove(k);
		} else {
			t[k] = int(n)?;
		}
	}
	Ok(())
}

fn group_table(g: &GroupConfig) -> Result<Table> {
	let mut t = Table::new();
	t["name"] = value(g.name.as_str());
	t["allow"] = list(&g.allow);
	t["send"] = list(&g.send);
	t["sandbox"] = value(g.sandbox);
	t["share_sessions"] = value(g.share_sessions);
	optional_keys(&mut t, g)?;
	Ok(t)
}

fn push_group(f: &Path, g: &GroupConfig) -> Result<()> {
	let mut doc = read(f)?;
	tables(&mut doc, "group")?.push(group_table(g)?);
	write(f, &doc)?;
	load(f).context("the edited config.toml does not load")?;
	Ok(())
}

pub(crate) fn ensure_group(f: &Path, g: &GroupConfig) -> Result<bool> {
	locked(f, || {
		if load(f)?.group(&g.name).is_some() {
			return Ok(false);
		}
		push_group(f, g)?;
		Ok(true)
	})
}

pub(crate) fn create_group(f: &Path, g: &GroupConfig) -> Result<()> {
	if !crate::is_name(&g.name) {
		bail!("group name {:?} must be lowercase kebab-case", g.name)
	}
	locked(f, || {
		if load(f)?.group(&g.name).is_some() {
			bail!(
				"group {} exists already: change it with `shared-compute group set {}`",
				g.name,
				g.name
			)
		}
		push_group(f, g)
	})
}

pub(crate) fn set_group(f: &Path, name: &str, e: &GroupEdit) -> Result<(GroupConfig, GroupConfig)> {
	locked(f, || set_group_unlocked(f, name, e))
}

fn set_group_unlocked(f: &Path, name: &str, e: &GroupEdit) -> Result<(GroupConfig, GroupConfig)> {
	let before = load(f)?
		.group(name)
		.cloned()
		.with_context(|| format!("no group {name}: `shared-compute group create {name}` makes one"))?;
	let after = e.apply(&before);
	let mut doc = read(f)?;
	let t = doc
		.get_mut("group")
		.and_then(Item::as_array_of_tables_mut)
		.and_then(|a| a.iter_mut().find(|t| named(t, name)))
		.with_context(|| format!("[[group]] {name} is not a table in config.toml"))?;
	if let Some(v) = &e.allow {
		t["allow"] = list(v);
	}
	if let Some(v) = &e.send {
		t["send"] = list(v);
	}
	if let Some(v) = e.sandbox {
		t["sandbox"] = value(v);
	}
	if let Some(v) = e.share_sessions {
		t["share_sessions"] = value(v);
	}
	optional_keys(t, &after)?;
	write(f, &doc)?;
	let loaded = load(f).context("the edited config.toml does not load")?;
	Ok((before, loaded.group(name).cloned().unwrap_or(after)))
}

pub(crate) fn kick(f: &Path, group: &str, peer: &str) -> Result<()> {
	locked(f, || kick_unlocked(f, group, peer))
}

fn kick_unlocked(f: &Path, group: &str, peer: &str) -> Result<()> {
	let cfg = load(f)?;
	if cfg.group(group).is_none() {
		bail!("no group {group}: `shared-compute group ls` lists them")
	}
	match cfg.peer(peer).map(|p| p.group.as_deref()) {
		None => bail!(
			"{peer} is not a peer in this node's config: a node another member introduced goes when that member goes \
			 (`shared-compute group show {group}` says who introduced it)"
		),
		Some(None) => {
			bail!("{peer} is one of this node's own peers, in no group: `shared-compute peer rm {peer}` removes it")
		}
		Some(Some(g)) if g != group => {
			bail!("{peer} is in group {g}, not {group}: `shared-compute group kick {g} {peer}`")
		}
		Some(Some(_)) => {}
	}
	let fp = cfg.peer(peer).map(|p| crate::key_fp(&p.key));
	remove_peer_unlocked(f, peer)?;
	// Kept out of the group: no member brings that key back, and no invite lets it in.
	if let Some(fp) = fp {
		let mut doc = read(f)?;
		let t = doc
			.get_mut("group")
			.and_then(Item::as_array_of_tables_mut)
			.and_then(|a| a.iter_mut().find(|t| named(t, group)))
			.with_context(|| format!("[[group]] {group} is not a table in config.toml"))?;
		let deny = t
			.entry("deny")
			.or_insert(value(toml_edit::Array::new()))
			.as_array_mut()
			.with_context(|| format!("`deny` of [[group]] {group} is not a list"))?;
		if !deny.iter().any(|v| v.as_str() == Some(fp.as_str())) {
			deny.push(fp);
		}
		write(f, &doc)?;
	}
	load(f).context("the edited config.toml does not load")?;
	Ok(())
}

pub(crate) fn add_listen(f: &Path, addr: &str) -> Result<bool> {
	locked(f, || add_listen_unlocked(f, addr))
}

fn add_listen_unlocked(f: &Path, addr: &str) -> Result<bool> {
	let mut doc = read(f)?;
	let listen = doc
		.entry("listen")
		.or_insert(toml_edit::table())
		.as_table_like_mut()
		.context("`listen` in config.toml is not a table")?;
	let tcp = listen
		.entry("tcp")
		.or_insert(value(toml_edit::Array::new()))
		.as_array_mut()
		.context("`[listen] tcp` in config.toml is not a list")?;
	if tcp.iter().any(|v| v.as_str() == Some(addr)) {
		return Ok(false);
	}
	tcp.push(addr);
	write(f, &doc)?;
	load(f).context("the edited config.toml does not load")?;
	Ok(true)
}

/// Write `doc` to `f` only when its text loads as a config.
fn write_loading(f: &Path, doc: &DocumentMut) -> Result<()> {
	crate::Config::parse(&doc.to_string())
		.context("config.toml would not load after this change; nothing was written")?;
	write(f, doc)
}

pub(crate) fn rename(f: &Path, name: &str) -> Result<()> {
	locked(f, || {
		let mut doc = read(f)?;
		doc["name"] = value(name);
		write_loading(f, &doc)
	})
}

pub(crate) fn set_key(f: &Path, key: &str, v: Option<toml_edit::Value>) -> Result<bool> {
	let (section, name) = key.split_once('.').context("a key is SECTION.KEY")?;
	locked(f, || {
		let mut doc = read(f)?;
		let before = doc.to_string();
		match v {
			Some(v) => {
				let t = doc
					.entry(section)
					.or_insert(toml_edit::table())
					.as_table_like_mut()
					.with_context(|| format!("`{section}` in config.toml is not a table"))?;
				match t.get_mut(name) {
					// The old value's spacing and trailing comment stay.
					Some(Item::Value(old)) => {
						let decor = old.decor().clone();
						*old = v;
						*old.decor_mut() = decor;
					}
					_ => drop(t.insert(name, Item::Value(v))),
				}
			}
			None => {
				if let Some(t) = doc.get_mut(section).and_then(Item::as_table_like_mut) {
					t.remove(name);
				}
			}
		}
		if doc.to_string() == before {
			return Ok(false);
		}
		write_loading(f, &doc)?;
		Ok(true)
	})
}

pub(crate) fn peer_allow(
	f: &Path,
	name: &str,
	add: &[Permission],
	remove: &[Permission],
) -> Result<(Vec<Permission>, Vec<Permission>)> {
	locked(f, || {
		let cfg = load(f)?;
		let p = cfg
			.peer(name)
			.with_context(|| format!("no peer {name}: `shared-compute peer ls` lists them"))?;
		let mut allow: Vec<Permission> = p.allow.iter().filter(|r| !remove.contains(r)).copied().collect();
		for r in add {
			if !allow.contains(r) {
				allow.push(*r);
			}
		}
		let group = p.group.as_deref().and_then(|g| cfg.group(g));
		if let Some(g) = group {
			if let Some(r) = add.iter().find(|r| crate::OWN_ONLY.contains(r)) {
				bail!(
					"`{r}` is only for own peers outside groups, and {name} is in group {}",
					g.name
				)
			}
			if let Some(r) = add.iter().find(|r| !g.allow.contains(r)) {
				bail!(
					"group {0} does not allow `{r}`, and a peer only narrows its group: `shared-compute group set {0} \
					 --allow ...` widens the group",
					g.name
				)
			}
		}
		if p.sandbox && allow.contains(&Permission::Workspace) {
			bail!("`workspace` is refused for a sandboxed peer: it writes this node's project folders");
		}
		let mut doc = read(f)?;
		let t = doc
			.get_mut("peer")
			.and_then(Item::as_array_of_tables_mut)
			.and_then(|a| a.iter_mut().find(|t| named(t, name)))
			.with_context(|| format!("[[peer]] {name} is not a table in config.toml"))?;
		// A group peer with the group's rights keeps no list of its own, so it follows the group; any other peer
		// keeps one, even empty (a missing `allow` means `message`).
		if group.is_some_and(|g| g.allow.len() == allow.len() && allow.iter().all(|r| g.allow.contains(r))) {
			t.remove("allow");
		} else {
			t["allow"] = list(&allow);
		}
		write_loading(f, &doc)?;
		Ok((p.allow.clone(), allow))
	})
}

pub(crate) fn remove_group(f: &Path, name: &str) -> Result<Option<Vec<String>>> {
	locked(f, || remove_group_unlocked(f, name))
}

fn remove_group_unlocked(f: &Path, name: &str) -> Result<Option<Vec<String>>> {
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

	#[test]
	fn groups_are_created_and_changed_key_by_key() {
		let d = tempfile::tempdir().unwrap();
		let p = Paths::from_home(d.path());
		init(&p, Some("alpha")).unwrap();
		let hack = GroupConfig {
			name: "hack".into(),
			max_jobs: 2,
			introduced_send: Some(vec![]),
			..Default::default()
		};
		Config::create_group(&p, &hack).unwrap();
		assert_eq!(Config::load(&p).unwrap().group("hack"), Some(&hack));
		let again = Config::create_group(&p, &hack).unwrap_err();
		assert!(format!("{again:#}").contains("group set hack"), "{again:#}");
		let bad = GroupConfig {
			name: "Hack".into(),
			..Default::default()
		};
		assert!(Config::create_group(&p, &bad).is_err());
		let member = |n: &str, allow: Vec<Permission>| PeerConfig {
			group: Some("hack".into()),
			allow,
			send: vec![],
			..PeerConfig::new(n, Identity::generate(n).public())
		};
		Config::upsert_peer(&p, &member("beta", hack.allow.clone())).unwrap();
		Config::upsert_peer(&p, &member("gamma", vec![Permission::Message])).unwrap();
		let f = p.config_file();
		let text = std::fs::read_to_string(&f).unwrap();
		std::fs::write(&f, format!("# keep me\n{text}")).unwrap();

		let edit = GroupEdit {
			allow: Some(vec![Permission::Message, Permission::Introduce, Permission::Jobs]),
			sandbox: Some(false),
			introduced_send: Some(None),
			max_jobs: Some(0),
			stash_max_gb: Some(5),
			..Default::default()
		};
		let (before, after) = Config::set_group(&p, "hack", &edit).unwrap();
		assert_eq!(before, hack);
		let want = GroupConfig {
			allow: vec![Permission::Message, Permission::Introduce, Permission::Jobs],
			sandbox: false,
			introduced_send: None,
			max_jobs: 0,
			stash_max_gb: 5,
			..hack.clone()
		};
		assert_eq!(after, want);
		let c = Config::load(&p).unwrap();
		assert_eq!(c.group("hack"), Some(&want));
		assert_eq!(
			c.peer("beta").unwrap().allow,
			want.allow,
			"a peer without its own list follows"
		);
		assert_eq!(
			c.peer("gamma").unwrap().allow,
			[Permission::Message],
			"a narrower peer stays narrow"
		);
		let text = std::fs::read_to_string(&f).unwrap();
		let table = text.split("[[group]]").nth(1).unwrap().split("[[").next().unwrap();
		assert!(
			!table.contains("max_jobs") && !table.contains("introduced_send"),
			"{table}"
		);
		assert!(
			text.starts_with("# keep me") && text.contains("share_sessions = false"),
			"untouched keys and comments stay: {text}"
		);
		assert!(Config::set_group(&p, "nope", &edit).is_err());

		// Back to the policy, and nothing else moves.
		let (_, after) = Config::set_group(
			&p,
			"hack",
			&GroupEdit {
				introduced_allow: Some(Some(vec![Permission::Message, Permission::Jobs])),
				..Default::default()
			},
		)
		.unwrap();
		assert_eq!(
			after.introduced_allow,
			Some(vec![Permission::Message, Permission::Jobs])
		);
		assert_eq!(after.stash_max_gb, 5);
		let narrowed = GroupConfig {
			allow: vec![Permission::Message],
			send: vec![Grant::Jobs],
			..after.clone()
		};
		assert_eq!(
			narrowed.introduced_rights(&c.policy),
			(vec![Permission::Message], vec![]),
			"introduced rights never exceed the group's"
		);
	}

	#[test]
	fn kick_takes_only_a_peer_of_that_group() {
		let d = tempfile::tempdir().unwrap();
		let p = Paths::from_home(d.path());
		init(&p, Some("alpha")).unwrap();
		for g in ["hack", "other"] {
			Config::create_group(
				&p,
				&GroupConfig {
					name: g.into(),
					..Default::default()
				},
			)
			.unwrap();
		}
		let peer = |n: &str, g: Option<&str>| PeerConfig {
			group: g.map(String::from),
			..PeerConfig::new(n, Identity::generate(n).public())
		};
		let guest = peer("guest", Some("hack"));
		Config::upsert_peer(&p, &guest).unwrap();
		Config::upsert_peer(&p, &peer("stranger", Some("other"))).unwrap();
		Config::upsert_peer(&p, &peer("home", None)).unwrap();
		for (who, why) in [
			("stranger", "group kick other"),
			("home", "peer rm"),
			("ghost", "introduced"),
		] {
			let e = Config::kick(&p, "hack", who).unwrap_err();
			assert!(format!("{e:#}").contains(why), "{who}: {e:#}");
		}
		assert!(Config::kick(&p, "nope", "guest").is_err());
		assert_eq!(Config::load(&p).unwrap().peers.len(), 3, "nothing removed");
		Config::kick(&p, "hack", "guest").unwrap();
		let c = Config::load(&p).unwrap();
		assert!(c.peer("guest").is_none() && c.group("hack").is_some() && c.peers.len() == 2);
		// F9: its key stays out of that group only.
		assert!(c.group("hack").unwrap().denies(&guest.key));
		assert!(!c.group("other").unwrap().denies(&guest.key));
	}

	#[test]
	fn peer_allow_changes_one_list_and_keeps_the_rules() {
		let d = tempfile::tempdir().unwrap();
		let p = Paths::from_home(d.path());
		init(&p, Some("alpha")).unwrap();
		Config::create_group(
			&p,
			&GroupConfig {
				name: "team".into(),
				..Default::default()
			},
		)
		.unwrap();
		let key = |n: &str| Identity::generate(n).public();
		let home = PeerConfig {
			allow: vec![Permission::Message, Permission::Jobs],
			..PeerConfig::new("home", key("home"))
		};
		Config::upsert_peer(&p, &home).unwrap();
		Config::upsert_peer(
			&p,
			&PeerConfig {
				sandbox: true,
				..PeerConfig::new("phone", key("phone"))
			},
		)
		.unwrap();
		Config::upsert_peer(
			&p,
			&PeerConfig {
				group: Some("team".into()),
				allow: vec![Permission::Message, Permission::Introduce],
				send: vec![],
				..PeerConfig::new("guest", key("guest"))
			},
		)
		.unwrap();
		let f = p.config_file();
		std::fs::write(&f, format!("# keep me\n{}", std::fs::read_to_string(&f).unwrap())).unwrap();
		let allow = |n: &str| Config::load(&p).unwrap().peer(n).unwrap().allow.clone();
		use Permission::*;

		let (before, after) = Config::peer_allow(&p, "home", &[Store, Workspace], &[Jobs]).unwrap();
		assert_eq!(
			(before, after.clone()),
			(vec![Message, Jobs], vec![Message, Store, Workspace])
		);
		assert_eq!(allow("home"), after);
		Config::peer_allow(&p, "home", &[], &[Message, Store, Workspace]).unwrap();
		assert_eq!(
			allow("home"),
			[],
			"an empty list stays empty, not the default `message`"
		);

		for (name, add, why) in [
			("guest", Notes, "only for own peers"),
			("guest", Jobs, "group set team"),
			("phone", Workspace, "sandboxed"),
			("nobody", Jobs, "no peer nobody"),
		] {
			let e = Config::peer_allow(&p, name, &[add], &[]).unwrap_err();
			assert!(format!("{e:#}").contains(why), "{name} +{add}: {e:#}");
		}
		assert_eq!(allow("guest"), [Message, Introduce], "a refusal writes nothing");

		Config::peer_allow(&p, "guest", &[], &[Introduce]).unwrap();
		assert_eq!(allow("guest"), [Message]);
		Config::peer_allow(&p, "guest", &[Introduce], &[]).unwrap();
		let text = std::fs::read_to_string(&f).unwrap();
		let entry = text.split("[[").find(|t| t.contains("name = \"guest\"")).unwrap();
		assert!(
			!entry.contains("allow"),
			"back at the group's rights, it follows the group: {entry}"
		);
		assert!(text.starts_with("# keep me\n"));
	}

	#[test]
	fn listeners_are_added_once() {
		let d = tempfile::tempdir().unwrap();
		let p = Paths::from_home(d.path());
		init(&p, Some("alpha")).unwrap();
		let f = p.config_file();
		let text = std::fs::read_to_string(&f).unwrap();
		assert!(text.contains("tcp = []"), "{text}");
		std::fs::write(&f, format!("# keep me\n{text}")).unwrap();
		assert!(Config::add_listen(&p, "0.0.0.0:7810").unwrap());
		assert!(!Config::add_listen(&p, "0.0.0.0:7810").unwrap());
		assert!(Config::add_listen(&p, "127.0.0.1:7811").unwrap());
		let c = Config::load(&p).unwrap();
		assert_eq!(c.listen.tcp, ["0.0.0.0:7810", "127.0.0.1:7811"]);
		assert_eq!(c.listen.max_pending, 32);
		assert!(std::fs::read_to_string(&f).unwrap().starts_with("# keep me"));
		// A config without a [listen] table gets one.
		std::fs::write(&f, "name = \"alpha\"\n").unwrap();
		assert!(Config::add_listen(&p, "0.0.0.0:7810").unwrap());
		assert_eq!(Config::load(&p).unwrap().listen.tcp, ["0.0.0.0:7810"]);
	}

	#[test]
	fn edits_at_the_same_moment_lose_nothing() {
		let d = tempfile::tempdir().unwrap();
		let p = Paths::from_home(d.path());
		init(&p, Some("alpha")).unwrap();
		let f = p.config_file();
		// A temp file left by a crash, under the name an editor used to take, is neither used nor in the way.
		std::fs::write(f.with_extension("toml.tmp"), "stale").unwrap();
		std::thread::scope(|s| {
			for t in 0..8 {
				let p = &p;
				s.spawn(move || {
					for i in 0..5 {
						let key = Identity::generate("x").public();
						Config::upsert_peer(p, &PeerConfig::new(&format!("p{t}-{i}"), key)).unwrap();
					}
				});
			}
		});
		assert_eq!(Config::load(&p).unwrap().peers.len(), 40);
		let left: Vec<_> = std::fs::read_dir(&p.config_dir)
			.unwrap()
			.map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
			.filter(|n| n.ends_with(".tmp") && n != "config.toml.tmp")
			.collect();
		assert!(left.is_empty(), "{left:?}");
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
