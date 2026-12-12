//! What a node keeps in its state folder, where no job reaches: the base of each peer and project, and its mirrors.

use crate::engine::Base;
use anyhow::{Context, Result};
use sc_config::Paths;
use sc_proto::{Have, MirrorInfo};
use std::collections::BTreeMap;
use std::io::Write;
use std::path::{Path, PathBuf};

/// `pair` names the two folders: project key, the root here and the far path.
fn base_file(paths: &Paths, peer: &str, pair: &str) -> PathBuf {
	let key = &hex::encode(<sha2::Sha256 as sha2::Digest>::digest(pair))[..16];
	paths.workspace_bases().join(format!("{peer}-{key}.json"))
}

/// The base of `peer` and the folder pair `pair`: empty when there is none yet, or it cannot be read.
pub fn base(paths: &Paths, peer: &str, pair: &str) -> Base {
	let text = std::fs::read_to_string(base_file(paths, peer, pair)).unwrap_or_default();
	let m: BTreeMap<String, String> = serde_json::from_str(&text).unwrap_or_default();
	m.into_iter()
		.filter_map(|(p, v)| {
			let h = match v.strip_prefix("->") {
				Some(t) => Have {
					hash: vec![0; 32],
					link: Some(t.into()),
				},
				None => Have {
					hash: hex::decode(v).ok()?,
					link: None,
				},
			};
			Some((p, h))
		})
		.collect()
}

/// Keep `b` as the base of `peer` and the folder pair `pair`.
pub fn save_base(paths: &Paths, peer: &str, pair: &str, b: &Base) -> Result<()> {
	let m: BTreeMap<&String, String> = b
		.iter()
		.map(|(p, h)| {
			let v = h
				.link
				.as_ref()
				.map_or_else(|| hex::encode(&h.hash), |t| format!("->{t}"));
			(p, v)
		})
		.collect();
	write(&base_file(paths, peer, pair), &serde_json::to_vec(&m)?)
}

/// This node's mirrors.
pub fn mirrors(paths: &Paths) -> Vec<MirrorInfo> {
	let text = std::fs::read_to_string(paths.mirrors()).unwrap_or_default();
	serde_json::from_str(&text).unwrap_or_default()
}

/// Keep `m` as this node's mirrors.
pub fn save_mirrors(paths: &Paths, m: &[MirrorInfo]) -> Result<()> {
	write(&paths.mirrors(), &serde_json::to_vec_pretty(m)?)
}

/// Write `data` to `file` through a temporary file and a rename.
fn write(file: &Path, data: &[u8]) -> Result<()> {
	let dir = file.parent().context("a file without a folder")?;
	sc_jobs::fsx::private_dir(dir)?;
	let mut tmp = tempfile::NamedTempFile::new_in(dir)?;
	tmp.write_all(data)?;
	tmp.persist(file)
		.with_context(|| format!("writing {}", file.display()))?;
	Ok(())
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn a_base_comes_back_as_it_was_kept() {
		let d = tempfile::tempdir().unwrap();
		let paths = Paths::from_home(d.path());
		let b: Base = [
			(
				"a".to_string(),
				Have {
					hash: vec![1; 32],
					link: None,
				},
			),
			(
				"l".to_string(),
				Have {
					hash: vec![0; 32],
					link: Some("a".into()),
				},
			),
		]
		.into();
		assert!(base(&paths, "far", "k").is_empty());
		save_base(&paths, "far", "k", &b).unwrap();
		assert_eq!(base(&paths, "far", "k"), b);
		assert!(base(&paths, "far", "other").is_empty(), "one base per pair of folders");
		assert!(base(&paths, "near", "k").is_empty(), "one base per peer");
	}
}
