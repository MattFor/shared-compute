//! Manifests: every non-ignored file under a root with its hash.

use crate::fsx::{HashCache, MANIFEST_FILE};
use anyhow::{Context, Result};
use sc_proto::FileEntry;
use std::fs;
use std::io;
use std::os::unix::fs::MetadataExt;
use std::path::Path;

/// Custom ignore file honoured next to `.gitignore` and `.ignore`.
pub const IGNORE_FILE: &str = ".shared-compute-ignore";

/// Walk `root` honouring `.gitignore`, `.ignore`, `.shared-compute-ignore`; include hidden files; skip `.git/`;
/// record symlinks as links. Hashes are cached in `hash_cache` by `(path, size, mtime)`.
pub fn build(root: &Path, hash_cache: &Path) -> Result<Vec<FileEntry>> {
	let mut cache = HashCache::load(hash_cache);
	let out = walk(root, true, &|_| true, &mut cache)?;
	cache.save(root)?;
	Ok(out)
}

/// Walk `root` with the ignore files (`rules`) or without, keeping entries whose relative path passes `keep`,
/// hashing regular files through `cache`. Only ignore files inside `root` count, so the result is the same on
/// every machine. Sockets, devices and paths that are not UTF-8 are left out.
pub(crate) fn walk(
	root: &Path,
	rules: bool,
	keep: &dyn Fn(&str) -> bool,
	cache: &mut HashCache,
) -> Result<Vec<FileEntry>> {
	let mut wb = ignore::WalkBuilder::new(root);
	wb.standard_filters(rules)
		.hidden(false)
		.parents(false)
		.git_global(false)
		.git_exclude(false)
		.require_git(false)
		.follow_links(false)
		.sort_by_file_name(|a, b| a.cmp(b))
		.filter_entry(|e| e.file_name() != ".git");
	if rules {
		wb.add_custom_ignore_filename(IGNORE_FILE);
	}
	let mut out = Vec::new();
	for e in wb.build() {
		let e = e.with_context(|| format!("walking {}", root.display()))?;
		let Some(ft) = e.file_type() else { continue };
		if e.depth() == 0 || ft.is_dir() {
			continue;
		}
		let Some(rel) = e.path().strip_prefix(root).ok().and_then(Path::to_str) else {
			tracing::warn!("skipping a path that is not UTF-8 under {}", root.display());
			continue;
		};
		if rel == MANIFEST_FILE || !keep(rel) {
			continue;
		}
		let meta = match fs::symlink_metadata(e.path()) {
			Ok(m) => m,
			Err(err) if err.kind() == io::ErrorKind::NotFound => continue,
			Err(err) => return Err(err).with_context(|| format!("reading {}", e.path().display())),
		};
		if ft.is_symlink() {
			let Some(target) = fs::read_link(e.path())?.to_str().map(String::from) else {
				continue;
			};
			out.push(FileEntry {
				path: rel.into(),
				hash: vec![0; 32],
				size: 0,
				mode: 0,
				link: Some(target),
			});
		} else if ft.is_file() {
			let hash = match cache.hash(e.path(), &meta) {
				Ok(h) => h,
				Err(err) if err.kind() == io::ErrorKind::NotFound => continue,
				Err(err) => return Err(err).with_context(|| format!("reading {}", e.path().display())),
			};
			out.push(FileEntry {
				path: rel.into(),
				hash: hash.to_vec(),
				size: meta.len(),
				mode: meta.mode() & 0o777,
				link: None,
			});
		}
	}
	Ok(out)
}

#[cfg(test)]
mod tests {
	use super::*;

	fn write(root: &Path, rel: &str, text: &str) {
		let p = root.join(rel);
		fs::create_dir_all(p.parent().unwrap()).unwrap();
		fs::write(p, text).unwrap();
	}

	#[test]
	fn rules_hidden_git_links_and_cache() {
		let d = tempfile::tempdir().unwrap();
		let root = d.path().join("root");
		write(&root, ".gitignore", "target/\n*.log\n");
		write(&root, IGNORE_FILE, "secret.txt\n");
		write(&root, ".ignore", "scratch/\n");
		write(&root, "src/main.rs", "fn main() {}");
		write(&root, ".cargo/config.toml", "[build]");
		write(&root, "target/debug/app", "bin");
		write(&root, "run.log", "log");
		write(&root, "secret.txt", "s");
		write(&root, "scratch/x", "x");
		write(&root, ".git/config", "[core]");
		write(&root, MANIFEST_FILE, "[]");
		std::os::unix::fs::symlink("src", root.join("link")).unwrap();
		let cache = d.path().join("hashes.jsonl");
		let m = build(&root, &cache).unwrap();
		let paths: Vec<&str> = m.iter().map(|e| e.path.as_str()).collect();
		assert_eq!(
			paths,
			[
				".cargo/config.toml",
				".gitignore",
				".ignore",
				IGNORE_FILE,
				"link",
				"src/main.rs"
			]
		);
		let link = &m[4];
		assert_eq!(link.link.as_deref(), Some("src"));
		let main = &m[5];
		assert_eq!(main.size, 12);
		assert_eq!(
			main.hash,
			crate::fsx::hash_file(&root.join("src/main.rs")).unwrap().to_vec()
		);

		// The cache is trusted while the stamp holds: plant a fake hash and see it come back.
		let text = fs::read_to_string(&cache).unwrap();
		let real = hex::encode(&main.hash);
		fs::write(&cache, text.replace(&real, &"ab".repeat(32))).unwrap();
		let again = build(&root, &cache).unwrap();
		assert_eq!(again[5].hash, vec![0xab; 32]);
		write(&root, "src/main.rs", "fn main() { }");
		let changed = build(&root, &cache).unwrap();
		assert_ne!(changed[5].hash, vec![0xab; 32], "a new stamp re-hashes");
	}
}
