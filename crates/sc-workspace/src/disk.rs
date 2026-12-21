//! A folder as a pass sees it: its manifest, what one path holds now, writes that check it just before they land,
//! and the bin that takes every file a pass removes or replaces.

use crate::engine::{Files, cap};
use anyhow::{Context, Result, bail};
use sc_config::{WorkspaceConfig, os};
use sc_jobs::fsx;
use sc_proto::Have;
use std::cell::{Cell, RefCell};
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime};

/// Temporary files of passes start with this; no manifest lists them.
pub const TMP: &str = ".sc-ws-tmp-";

/// The manifest of `root` within `cfg`'s caps, and the paths the caps left out. The caps apply before hashing, so a
/// folder over them costs a walk, not a read of every file. Temporary files of passes are left out too and
/// removed: the caller holds `root`, so no pass writes them now.
pub fn scan(root: &Path, hash_cache: &Path, cfg: &WorkspaceConfig, whose: &str) -> Result<(Files, Vec<String>)> {
	let mb = |v: u64| v.saturating_mul(1 << 20);
	let (max_file, max_total) = (mb(cfg.max_file_mb), mb(cfg.max_total_mb));
	let (stale, big, seen) = (
		RefCell::new(Vec::new()),
		RefCell::new(Vec::new()),
		Cell::new((0u64, 0u64)),
	);
	let files = sc_jobs::manifest::build_with(root, hash_cache, &|rel: &str| {
		if let Some(name) = rel.rsplit('/').next().filter(|f| f.starts_with(TMP)) {
			// A person's own file with the prefix stays, unlisted: only a name a pass made is removed.
			if made_by_a_pass(name) {
				stale.borrow_mut().push(rel.to_string());
			}
			return false;
		}
		let (n, total) = seen.get();
		if n > cfg.max_files || total > max_total {
			return false;
		}
		let size = fs::symlink_metadata(root.join(rel)).map_or(0, |m| m.len());
		if size > max_file {
			big.borrow_mut().push(rel.to_string());
			return false;
		}
		seen.set((n + 1, total.saturating_add(size)));
		true
	})?;
	for rel in stale.into_inner() {
		if let Some(abs) = fsx::existing(root, &rel) {
			let _ = fs::remove_file(abs);
		}
	}
	let (n, total) = seen.get();
	if n > cfg.max_files || total > max_total {
		bail!(
			"{whose} folder holds more than [workspace] max_files ({}) files or max_total_mb ({}) MB: ignore some in \
			 .shared-compute-ignore",
			cfg.max_files,
			cfg.max_total_mb
		)
	}
	let (files, mut skipped) = cap(files, cfg, whose)?;
	skipped.extend(big.into_inner());
	Ok((files, skipped))
}

/// What `rel` holds under `root` now: nothing (or a missing folder on the way), a file's hash or a link's target.
pub fn now(root: &Path, rel: &str) -> Result<Option<Have>> {
	let Some(abs) = fsx::existing(root, rel) else {
		fsx::check_rel(rel)?;
		return Ok(None);
	};
	match fs::symlink_metadata(&abs) {
		Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
		Err(e) => Err(e).with_context(|| format!("reading {rel}")),
		Ok(m) if os::is_link(&m) => Ok(Some(Have {
			hash: vec![0; 32],
			link: fs::read_link(&abs)?.to_str().map(String::from),
		})),
		Ok(m) if m.is_file() => Ok(Some(Have {
			hash: fsx::hash_file(&abs)?.to_vec(),
			link: None,
		})),
		Ok(_) => bail!("a folder is at {rel}"),
	}
}

/// Whether `name`, which starts with [`TMP`], ends as this crate ends a temporary file's name: a message id (32
/// characters) or the six characters `tempfile` adds.
fn made_by_a_pass(name: &str) -> bool {
	let tail = &name[TMP.len()..];
	matches!(tail.len(), 6 | 32) && tail.bytes().all(|b| b.is_ascii_alphanumeric())
}

/// Put a new version at `rel` where it holds `expect` now. What is there goes to `keep_as` (a conflict), else into
/// `bin`; `place` then renames the new version into the final path it is handed. On disk when it returns: a power
/// cut must not bring the old version back once the other side was told.
pub fn land(
	root: &Path,
	rel: &str,
	expect: Option<&Have>,
	keep_as: Option<&str>,
	bin: &mut Bin,
	place: impl FnOnce(&Path) -> Result<()>,
) -> Result<()> {
	// A folder that a pass emptied stays, and may stand where a file or link comes now.
	if expect.is_none()
		&& let Some(abs) = fsx::existing(root, rel)
	{
		remove_empty(&abs);
	}
	if now(root, rel)?.as_ref() != expect {
		bail!("it changed during the pass")
	}
	let abs = fsx::prepare(root, rel)?;
	if expect.is_some() {
		if let Some(k) = keep_as {
			if now(root, k)?.is_some() {
				bail!("its conflict copy {k} exists")
			}
			fs::rename(&abs, fsx::prepare(root, k)?).with_context(|| format!("keeping {rel} as {k}"))?;
		} else {
			bin.keep(root, rel, true)?;
		}
	}
	place(&abs)?;
	os::sync_dir(abs.parent().context("no folder")?)?;
	Ok(())
}

/// Remove `dir` and the folders in it if there is no file below; a file or a link stays, and so do its folders.
fn remove_empty(dir: &Path) {
	if !fs::symlink_metadata(dir).is_ok_and(|m| m.is_dir() && !os::is_link(&m)) {
		return;
	}
	for e in fs::read_dir(dir).into_iter().flatten().flatten() {
		remove_empty(&e.path());
	}
	let _ = fs::remove_dir(dir);
}

/// Whether a file or link is at `rel`, also one that the manifest leaves out.
pub fn holds(root: &Path, rel: &str) -> bool {
	fsx::existing(root, rel)
		.and_then(|p| fs::symlink_metadata(p).ok())
		.is_some_and(|m| os::is_link(&m) || !m.is_dir())
}

/// Rename `a`, which arrived whole, into place, its content on disk first.
pub fn place_file(a: fsx::Arrived) -> Result<()> {
	a.tmp.as_file().sync_all()?;
	a.place()
}

/// Make link `abs` point to `target`, through a temporary link and a rename.
pub fn place_link(abs: &Path, target: &str) -> Result<()> {
	let dir = abs.parent().context("a link without a folder")?;
	let tmp = dir.join(format!("{TMP}{}", sc_proto::MsgId::random()));
	os::symlink(target, &tmp)?;
	fs::rename(&tmp, abs).inspect_err(|_| {
		let _ = fs::remove_file(&tmp);
	})?;
	Ok(())
}

/// Move `rel` into `bin` where it holds `expect` now.
pub fn remove(root: &Path, rel: &str, expect: &Have, bin: &mut Bin) -> Result<()> {
	if now(root, rel)?.as_ref() != Some(expect) {
		bail!("it changed during the pass")
	}
	bin.keep(root, rel, false)
}

/// Where one pass puts what it removes or replaces: `<bins>/<peer>-<key hash>/<stamp>/<path>`.
pub struct Bin {
	bins: PathBuf,
	dir: PathBuf,
	used: u64,
	max: u64,
}

impl Bin {
	/// The bin of a pass with `peer` on project `key`, started at `stamp`; all bins together hold at most `max_mb`.
	pub fn new(bins: &Path, peer: &str, key: &str, stamp: &str, max_mb: u64) -> Self {
		let key = &hex::encode(<sha2::Sha256 as sha2::Digest>::digest(key))[..16];
		Self {
			bins: bins.to_path_buf(),
			dir: bins.join(format!("{peer}-{key}")).join(stamp),
			used: size(bins),
			max: max_mb.saturating_mul(1 << 20),
		}
	}

	/// Move `rel` from `root` in here: renamed, or copied and then removed across file systems. With `stays` it is
	/// also left where it is, for a new version to replace it in one step. The oldest passes make room; refused when
	/// that is not enough: nothing is ever unlinked at once.
	pub fn keep(&mut self, root: &Path, rel: &str, stays: bool) -> Result<()> {
		let abs = fsx::existing(root, rel).context("a folder on the way is gone or a symlink")?;
		let m = fs::symlink_metadata(&abs)?;
		self.make_room(m.len())?;
		let to = self.dir.join(rel);
		fsx::private_dir(to.parent().context("no folder")?)?;
		if stays {
			// Never copied over a link to the same file, which would empty both.
			let _ = fs::remove_file(&to);
			if os::is_link(&m) {
				os::symlink(&fs::read_link(&abs)?.to_string_lossy(), &to)?;
			} else if fs::hard_link(&abs, &to).is_err() {
				fs::copy(&abs, &to)?;
			}
		} else if fs::rename(&abs, &to).is_err() {
			if os::is_link(&m) {
				let t = fs::read_link(&abs)?;
				os::symlink(&t.to_string_lossy(), &to)?;
			} else {
				fs::copy(&abs, &to)?;
			}
			fs::remove_file(&abs)?;
		}
		self.used += m.len();
		Ok(())
	}

	/// Empty the oldest other passes until `len` more bytes fit.
	fn make_room(&mut self, len: u64) -> Result<()> {
		if len <= self.max && self.used.saturating_add(len) > self.max {
			for (_, p) in passes(&self.bins).into_iter().filter(|(_, p)| *p != self.dir) {
				let _ = fs::remove_dir_all(&p);
				self.used = size(&self.bins);
				if self.used.saturating_add(len) <= self.max {
					break;
				}
			}
		}
		if self.used.saturating_add(len) > self.max {
			bail!("the bin is full ([workspace] bin_mb): raise the cap")
		}
		Ok(())
	}
}

/// The passes in `bins`, the oldest first.
fn passes(bins: &Path) -> Vec<(SystemTime, PathBuf)> {
	let mut passes: Vec<(SystemTime, PathBuf)> = fs::read_dir(bins)
		.into_iter()
		.flatten()
		.flatten()
		.flat_map(|b| fs::read_dir(b.path()).into_iter().flatten().flatten())
		.map(|p| {
			let t = p
				.metadata()
				.and_then(|m| m.modified())
				.unwrap_or(SystemTime::UNIX_EPOCH);
			(t, p.path())
		})
		.collect();
	passes.sort();
	passes
}

/// Bytes of the files under `dir`.
fn size(dir: &Path) -> u64 {
	let Ok(rd) = fs::read_dir(dir) else { return 0 };
	rd.flatten()
		.map(|e| match e.file_type() {
			Ok(t) if t.is_dir() => size(&e.path()),
			_ => e.metadata().map_or(0, |m| m.len()),
		})
		.sum()
}

/// Empty the bins' passes older than `days`, then the oldest while all of them hold more than `max_mb`.
pub fn expire(bins: &Path, days: u64, max_mb: u64) {
	let old = SystemTime::now() - Duration::from_secs(days.saturating_mul(86_400));
	let mut total = size(bins);
	for (t, p) in passes(bins) {
		if t >= old && total <= max_mb.saturating_mul(1 << 20) {
			break;
		}
		total = total.saturating_sub(size(&p));
		let _ = fs::remove_dir_all(&p);
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn a_write_lands_only_where_the_target_holds_what_it_expects() {
		let d = tempfile::tempdir().unwrap();
		let (root, bins) = (d.path().join("root"), d.path().join("bins"));
		fs::create_dir_all(&root).unwrap();
		fs::write(root.join("f"), "old").unwrap();
		let old = now(&root, "f").unwrap();
		let mut bin = Bin::new(&bins, "far", "key", "s1", 1);
		let write = |text: &'static str| move |abs: &Path| Ok(fs::write(abs, text)?);
		// The plan saw nothing there, but a file came: nothing lands.
		let e = land(&root, "f", None, None, &mut bin, write("new")).unwrap_err();
		assert!(e.to_string().contains("changed during the pass"), "{e}");
		assert_eq!(fs::read_to_string(root.join("f")).unwrap(), "old");
		// What was there goes into the bin.
		let replace = |abs: &Path| {
			assert_eq!(
				fs::read_to_string(abs)?,
				"old",
				"there until the new version replaces it"
			);
			fs::write(root.join("tmp"), "new")?;
			Ok(fs::rename(root.join("tmp"), abs)?)
		};
		land(&root, "f", old.as_ref(), None, &mut bin, replace).unwrap();
		assert_eq!(fs::read_to_string(root.join("f")).unwrap(), "new");
		let kept = bins.join(format!(
			"far-{}",
			&hex::encode(<sha2::Sha256 as sha2::Digest>::digest("key"))[..16]
		));
		assert_eq!(fs::read_to_string(kept.join("s1/f")).unwrap(), "old");
		// A conflict keeps what is there under the copy's name.
		let new = now(&root, "f").unwrap();
		land(&root, "f", new.as_ref(), Some("d/f.c"), &mut bin, write("third")).unwrap();
		assert_eq!(fs::read_to_string(root.join("d/f.c")).unwrap(), "new");
		// A removal goes into the bin, never away; a full bin refuses it.
		let third = now(&root, "f").unwrap().unwrap();
		assert!(remove(&root, "f", &old.unwrap(), &mut bin).is_err(), "it changed");
		let mut full = Bin::new(&bins, "far", "key", "s2", 0);
		let e = remove(&root, "f", &third, &mut full).unwrap_err();
		assert!(e.to_string().contains("bin is full"), "{e}");
		remove(&root, "f", &third, &mut bin).unwrap();
		assert!(!root.join("f").exists());
		assert_eq!(fs::read_to_string(kept.join("s1/f")).unwrap(), "third");
		expire(&bins, 14, 1);
		assert!(kept.join("s1/f").exists(), "young and within the cap");
		expire(&bins, 14, 0);
		assert!(!kept.join("s1").exists(), "over the cap");
		// A folder that a pass emptied gives way to a file; one that holds a file does not.
		fs::create_dir_all(root.join("lib/deep")).unwrap();
		land(&root, "lib", None, None, &mut bin, write("now a file")).unwrap();
		assert_eq!(fs::read_to_string(root.join("lib")).unwrap(), "now a file");
		let e = land(&root, "d", None, None, &mut bin, write("x")).unwrap_err();
		assert!(e.to_string().contains("a folder is at d"), "{e}");
		assert_eq!(fs::read_to_string(root.join("d/f.c")).unwrap(), "new");
	}

	#[test]
	fn a_full_bin_empties_its_oldest_pass_and_never_its_own() {
		let d = tempfile::tempdir().unwrap();
		let (root, bins) = (d.path().join("root"), d.path().join("bins"));
		fs::create_dir_all(&root).unwrap();
		let take = |stamp: &str, files: &[&str]| {
			let mut bin = Bin::new(&bins, "far", "key", stamp, 1);
			files
				.iter()
				.map(|f| {
					fs::write(root.join(f), vec![0u8; 400 << 10]).unwrap();
					let have = now(&root, f).unwrap().unwrap();
					remove(&root, f, &have, &mut bin).map_err(|e| e.to_string())
				})
				.collect::<Vec<_>>()
		};
		let held = |stamp: &str| {
			let peer = fs::read_dir(&bins).unwrap().flatten().next().unwrap().path();
			peer.join(stamp).exists()
		};
		assert!(take("s1", &["a"])[0].is_ok());
		std::thread::sleep(Duration::from_millis(20));
		assert!(take("s2", &["b"])[0].is_ok());
		assert!(held("s1") && held("s2"));
		assert!(take("s3", &["c"])[0].is_ok(), "the oldest pass makes room");
		assert!(!held("s1") && held("s2") && held("s3"));
		let r = take("s4", &["d", "e", "f"]);
		assert!(r[0].is_ok() && r[1].is_ok(), "{r:?}");
		assert!(
			r[2].as_ref().unwrap_err().contains("bin is full"),
			"its own files stay: {r:?}"
		);
		assert!(root.join("f").exists());
	}

	#[test]
	fn a_scan_leaves_out_and_clears_temporary_files() {
		let d = tempfile::tempdir().unwrap();
		let root = d.path().join("root");
		fs::create_dir_all(root.join("src")).unwrap();
		fs::write(root.join("src/a"), "a").unwrap();
		let made = [
			format!("src/{TMP}{}", sc_proto::MsgId::random()),
			format!("src/{TMP}aB3dE9"),
		];
		let own = [format!("src/{TMP}notes.md"), format!("src/{TMP}x1")];
		for f in made.iter().chain(&own) {
			fs::write(root.join(f), "partial").unwrap();
		}
		let (files, skipped) = scan(&root, &d.path().join("h"), &WorkspaceConfig::default(), "this").unwrap();
		assert_eq!(files.keys().collect::<Vec<_>>(), ["src/a"]);
		assert!(skipped.is_empty());
		assert!(made.iter().all(|f| !root.join(f).exists()), "a pass's leftovers stay");
		assert!(
			own.iter().all(|f| root.join(f).exists()),
			"a person's file with the prefix is gone"
		);
	}

	#[test]
	fn a_folder_over_the_caps_is_refused_before_it_is_read() {
		let d = tempfile::tempdir().unwrap();
		let (root, cache) = (d.path().join("root"), d.path().join("hashes.jsonl"));
		fs::create_dir_all(&root).unwrap();
		for i in 0..50 {
			fs::write(root.join(format!("f{i}")), "x").unwrap();
		}
		fs::write(root.join("big"), vec![0u8; (1 << 20) + 1]).unwrap();
		let cfg = WorkspaceConfig {
			max_files: 5,
			max_file_mb: 1,
			..Default::default()
		};
		let e = scan(&root, &cache, &cfg, "this").unwrap_err().to_string();
		assert!(e.contains("max_files (5)"), "{e}");
		let hashed = fs::read_to_string(&cache).unwrap_or_default().lines().count();
		assert!(hashed <= 6, "{hashed} files hashed");
		let cfg = WorkspaceConfig {
			max_file_mb: 1,
			..Default::default()
		};
		let (files, skipped) = scan(&root, &cache, &cfg, "this").unwrap();
		assert_eq!((files.len(), skipped), (50, vec!["big".to_string()]));
	}
}
