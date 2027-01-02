//! Manifests: every non-ignored file under a root with its hash.

use crate::fsx::{self, HashCache, MANIFEST_FILE};
use anyhow::{Context, Result};
use sc_config::os;
use sc_proto::FileEntry;
use std::fs;
use std::io;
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

/// [`build`], keeping only entries whose relative path passes `keep`.
pub fn build_with(root: &Path, hash_cache: &Path, keep: &dyn Fn(&str) -> bool) -> Result<Vec<FileEntry>> {
	let mut cache = HashCache::load(hash_cache);
	let out = walk(root, true, keep, &mut cache)?;
	cache.save(root)?;
	Ok(out)
}

/// Walk `root` with the ignore files (`rules`) or without, keeping entries whose relative path passes `keep`,
/// hashing regular files through `cache`. Only ignore files inside `root` count, so the result is the same on
/// every machine. Sockets, devices and paths that are not UTF-8 are left out, and on Windows links and other
/// reparse points too (no other node could trust what they point to). Paths are `/`-separated on every OS.
///
/// Without `rules` no other process leads the walk outside `root`: the results of a job are read while others that share
/// its workspace run.
pub(crate) fn walk(
	root: &Path,
	rules: bool,
	keep: &dyn Fn(&str) -> bool,
	cache: &mut HashCache,
) -> Result<Vec<FileEntry>> {
	if !rules {
		return walk_all(root, keep, cache);
	}
	let mut wb = ignore::WalkBuilder::new(root);
	wb.standard_filters(true)
		.hidden(false)
		.parents(false)
		.git_global(false)
		.git_exclude(false)
		.require_git(false)
		.follow_links(false)
		.sort_by_file_name(|a, b| a.cmp(b))
		.filter_entry(|e| e.file_name() != ".git");
	wb.add_custom_ignore_filename(IGNORE_FILE);
	let mut out = Vec::new();
	for e in wb.build() {
		let e = match e {
			// A folder that went meanwhile, as another job sharing the workspace may do.
			Err(e) if root.is_dir() && e.io_error().is_some_and(|e| e.kind() == io::ErrorKind::NotFound) => continue,
			e => e.with_context(|| format!("walking {}", root.display()))?,
		};
		let Some(ft) = e.file_type() else { continue };
		if e.depth() == 0 || ft.is_dir() {
			continue;
		}
		let Some(rel) = e.path().strip_prefix(root).ok().and_then(os::rel_string) else {
			tracing::warn!("skipping a path that is not UTF-8 under {}", root.display());
			continue;
		};
		let rel = rel.as_str();
		if rel == MANIFEST_FILE || !keep(rel) {
			continue;
		}
		let meta = match fs::symlink_metadata(e.path()) {
			Ok(m) => m,
			Err(err) if err.kind() == io::ErrorKind::NotFound => continue,
			Err(err) => return Err(err).with_context(|| format!("reading {}", e.path().display())),
		};
		if !os::SYMLINKS && os::is_link(&meta) {
			tracing::warn!("skipping {}: links are not sent from this OS", e.path().display());
			continue;
		}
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
				mode: os::mode_of(&meta) & 0o777,
				link: None,
			});
		}
	}
	Ok(out)
}

fn walk_all(root: &Path, keep: &dyn Fn(&str) -> bool, cache: &mut HashCache) -> Result<Vec<FileEntry>> {
	let mut out = Vec::new();
	fsx::tree(root, usize::MAX, |dir, name, path| {
		if name == ".git" {
			return Ok(false);
		}
		let Some(path) = path else {
			tracing::warn!("skipping a path that is not UTF-8 under {}", root.display());
			return Ok(false);
		};
		let found = (|| {
			let kind = dir.kind(name)?;
			if kind == os::Kind::Dir {
				return Ok(true);
			}
			if path == MANIFEST_FILE || !keep(path) {
				return Ok(false);
			}
			if kind == os::Kind::Link {
				if !os::SYMLINKS {
					tracing::warn!("skipping {path}: links are not sent from this OS");
				} else if let Some(target) = dir.target(name)?.to_str() {
					out.push(FileEntry {
						path: path.into(),
						hash: vec![0; 32],
						link: Some(target.into()),
						..Default::default()
					});
				}
			} else if kind == os::Kind::File {
				let mut f = dir.file(name)?;
				let meta = f.metadata()?;
				let hash = cache.hash_with(&os::join_rel(root, path), &meta, || fsx::hash_open(&mut f))?;
				out.push(FileEntry {
					path: path.into(),
					hash: hash.to_vec(),
					size: meta.len(),
					mode: os::mode_of(&meta) & 0o777,
					link: None,
				});
			}
			Ok(false)
		})();
		match found {
			// Another job that shares the workspace removed it.
			Err(e) if io::Error::kind(&e) == io::ErrorKind::NotFound => Ok(false),
			r => r.with_context(|| format!("reading {path} in {}", root.display())),
		}
	})?;
	Ok(out)
}

#[cfg(test)]
mod tests {
	use super::*;
	#[cfg(unix)]
	use sha2::{Digest, Sha256};

	fn write(root: &Path, rel: &str, text: &str) {
		let p = root.join(rel);
		fs::create_dir_all(p.parent().unwrap()).unwrap();
		fs::write(p, text).unwrap();
	}

	#[test]
	fn a_folder_that_goes_during_the_walk_is_left_out() {
		let d = tempfile::tempdir().unwrap();
		write(d.path(), "a", "1");
		write(d.path(), "b/c", "2");
		let keep = |p: &str| {
			if p == "a" {
				fs::remove_dir_all(d.path().join("b")).unwrap();
			}
			true
		};
		let found = walk(d.path(), false, &keep, &mut HashCache::memory()).unwrap();
		assert_eq!(found.iter().map(|e| e.path.as_str()).collect::<Vec<_>>(), ["a"]);
		assert!(walk(&d.path().join("none"), false, &|_| true, &mut HashCache::memory()).is_err());
	}

	/// Jobs that share a workspace run while the results of one are read.
	#[cfg(unix)]
	#[test]
	fn a_folder_swapped_for_a_link_during_the_walk_leads_nowhere() {
		let d = tempfile::tempdir().unwrap();
		let (root, secret) = (d.path().join("ws"), d.path().join("secret"));
		write(&root, "b/x", "1");
		write(&secret, "x", "key");
		write(&root, "c", "2");
		let swap = || {
			fs::rename(root.join("b"), d.path().join("away")).unwrap();
			os::symlink(secret.to_str().unwrap(), &root.join("b")).unwrap();
		};
		// Before the walk goes down into it, and while it is in there.
		let first = |p: &str| {
			if p == "c" {
				swap();
			}
			true
		};
		walk(&root, false, &first, &mut HashCache::memory()).unwrap_err();
		assert!(fsx::open_in(&root, "b/x").is_err());
		fs::remove_file(root.join("b")).unwrap();
		fs::rename(d.path().join("away"), root.join("b")).unwrap();
		let inside = |p: &str| {
			if p == "b/x" {
				swap();
			}
			true
		};
		let found = walk(&root, false, &inside, &mut HashCache::memory()).unwrap();
		assert_eq!(found[1].path, "b/x");
		assert_eq!(found[1].hash, Sha256::digest(b"1").to_vec());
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
		let mut want = vec![
			".cargo/config.toml",
			".gitignore",
			".ignore",
			IGNORE_FILE,
			"src/main.rs",
		];
		if os::SYMLINKS {
			os::symlink("src", &root.join("link")).unwrap();
			want.insert(4, "link");
		}
		let cache = d.path().join("hashes.jsonl");
		let m = build(&root, &cache).unwrap();
		let paths: Vec<&str> = m.iter().map(|e| e.path.as_str()).collect();
		assert_eq!(paths, want);
		let n = m.len() - 1;
		if os::SYMLINKS {
			assert_eq!(m[4].link.as_deref(), Some("src"));
		}
		let main = &m[n];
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
		assert_eq!(again[n].hash, vec![0xab; 32]);
		write(&root, "src/main.rs", "fn main() { }");
		let changed = build(&root, &cache).unwrap();
		assert_ne!(changed[n].hash, vec![0xab; 32], "a new stamp re-hashes");
	}
}
