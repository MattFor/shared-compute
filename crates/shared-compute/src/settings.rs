//! `config get|set|unset`: the settable keys of this node (`sc_config::settable`, DESIGN.md, Settings on the go).

use crate::out::{self, row};
use anyhow::{Context, Result};
use clap::Subcommand;
use sc_config::settable::{self, KEYS, current, show};
use sc_config::{Config, Paths};
use serde_json::json;

/// `shared-compute config`.
#[derive(Debug, Subcommand)]
pub enum ConfigCmd {
	/// The value in force, the default, the bounds, and whether a reload applies it (every settable key without KEY).
	Get {
		/// SECTION.KEY, such as jobs.max_download_mb.
		key: Option<String>,
	},
	/// Change one key in config.toml (comments stay) and reload a running daemon.
	Set {
		/// SECTION.KEY.
		key: String,
		/// TOML (4096, true, '["~/src"]') or a bare word; a list may also be names joined by commas.
		value: String,
	},
	/// Put one key back to its default.
	Unset {
		/// SECTION.KEY.
		key: String,
	},
}

pub async fn config(paths: &Paths, cmd: ConfigCmd, json: bool) -> Result<i32> {
	let (name, value) = match cmd {
		ConfigCmd::Get { key } => return get(paths, key.as_deref(), json),
		ConfigCmd::Set { key, value } => (key, Some(value)),
		ConfigCmd::Unset { key } => (key, None),
	};
	let k = settable::key(&name)?;
	Config::load(paths).context("no config: run `shared-compute init` first")?;
	let changed = Config::set_key(paths, k, value.as_deref())?;
	let now = show(current(&Config::load(paths)?, k.name).as_ref());
	if !changed {
		eprintln!("{name} is {now} already: nothing changed");
		return Ok(0);
	}
	eprintln!("{name} = {now}");
	if crate::reload(paths).await && k.restart {
		eprintln!(
			"the running daemon applies {name} after a restart: run `shared-compute daemon --stop`, and the next \
			 command starts it again"
		);
	}
	Ok(0)
}

fn get(paths: &Paths, key: Option<&str>, json: bool) -> Result<i32> {
	let keys = match key {
		Some(k) => vec![settable::key(k)?],
		None => KEYS.iter().collect(),
	};
	let (cfg, defaults) = (Config::load(paths)?, Config::default());
	let applies = |restart| if restart { "restart" } else { "reload" };
	if json {
		let rows: Vec<_> = keys
			.iter()
			.map(|k| {
				json!({
					"key": k.name,
					"value": current(&cfg, k.name),
					"default": current(&defaults, k.name),
					"bounds": k.bounds(),
					"applies": applies(k.restart),
				})
			})
			.collect();
		out::json(&rows)?;
		return Ok(0);
	}
	let mut rows = vec![row(["KEY", "VALUE", "DEFAULT", "APPLIES", "BOUNDS"])];
	for k in keys {
		rows.push(vec![
			k.name.into(),
			show(current(&cfg, k.name).as_ref()),
			show(current(&defaults, k.name).as_ref()),
			applies(k.restart).into(),
			k.bounds(),
		]);
	}
	out::table(&rows);
	Ok(0)
}
