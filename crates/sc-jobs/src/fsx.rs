//! Path safety, hashing, the hash cache and verified incoming files, shared by both sides of a job.

use anyhow::{Context, Result, bail};
use sc_config::os;
use sc_proto::FileEntry;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{HashMap, HashSet};
use std::ffi::OsStr;
use std::fs;
use std::io::{self, Write};
use std::path::{Path, PathBuf};

/// The record a workspace keeps of the paths synced into it.
pub const MANIFEST_FILE: &str = ".shared-compute-manifest";

/// Check a `/`-separated relative path that came from another node: not absolute, no empty, `.`, `..` or `.git`
/// parts, not the workspace record, and every part a name this OS writes as it is (`os::safe_part`; on Windows
/// no `\`, `:`, device names). `.git` and the record are matched ignoring case where file systems do.
pub fn check_rel(p: &str) -> Result<()> {
	if p.is_empty() || p.len() > 4096 || p.starts_with('/') || p.contains('\0') || os::name_is(p, MANIFEST_FILE) {
		bail!("refused path {p:?}")
	}
	if p.split('/')
		.any(|c| c.is_empty() || c == "." || c == ".." || os::name_is(c, ".git") || !os::safe_part(c))
	{
		bail!("refused path {p:?}")
	}
	Ok(())
}

/// Check a symlink target for a link at `path`: relative, and it stays inside the root. `..` is allowed only at
/// the start, where it walks up real folders; after another part it could climb out through a symlink.
pub fn check_link(path: &str, target: &str) -> Result<()> {
	if target.is_empty() || target.len() > 4096 || target.starts_with('/') || target.contains('\0') {
		bail!("refused link {path:?} -> {target:?}")
	}
	let mut depth: Vec<&str> = path.split('/').collect();
	depth.pop();
	let mut descended = false;
	for c in target.split('/') {
		match c {
			"" | "." => {}
			".." if !descended => {
				if depth.pop().is_none() {
					bail!("link {path:?} -> {target:?} leaves the root")
				}
			}
			".." => bail!("link {path:?} -> {target:?}: `..` after a folder name"),
			c if os::name_is(c, ".git") => bail!("link {path:?} -> {target:?} points into .git"),
			_ => descended = true,
		}
	}
	Ok(())
}

/// Walk the folders of `parts` under `root`, refusing any that is a symlink or not a folder; `create` makes
/// missing ones, else a missing one gives `None`.
fn dirs(root: &Path, parts: &[&str], create: bool) -> Result<Option<PathBuf>> {
	let mut p = root.to_path_buf();
	for c in parts {
		p.push(c);
		match fs::symlink_metadata(&p) {
			Ok(m) if m.is_dir() && !os::is_link(&m) => {}
			Ok(_) => bail!("{} is a symlink or not a folder", p.display()),
			Err(e) if e.kind() == io::ErrorKind::NotFound && create => {
				fs::create_dir(&p).with_context(|| format!("creating {}", p.display()))?
			}
			Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
			Err(e) => return Err(e).with_context(|| format!("reading {}", p.display())),
		}
	}
	Ok(Some(p))
}

/// Make the parent folders of `rel` under `root` (never through a symlink) and return the full path of `rel`.
pub fn prepare(root: &Path, rel: &str) -> Result<PathBuf> {
	check_rel(rel)?;
	let parts: Vec<&str> = rel.split('/').collect();
	let (last, parents) = parts.split_last().context("empty path")?;
	Ok(dirs(root, parents, true)?.context("folder vanished")?.join(last))
}

/// The full path of `rel` under `root` when every parent is a real folder, else `None`.
pub fn existing(root: &Path, rel: &str) -> Option<PathBuf> {
	check_rel(rel).ok()?;
	let parts: Vec<&str> = rel.split('/').collect();
	let (last, parents) = parts.split_last()?;
	Some(dirs(root, parents, false).ok()??.join(last))
}

/// Make the folder `rel` (empty: the root itself) under `root`, never through a symlink.
pub fn make_dir(root: &Path, rel: &str) -> Result<PathBuf> {
	if rel.is_empty() {
		return Ok(root.to_path_buf());
	}
	check_rel(rel)?;
	let parts: Vec<&str> = rel.split('/').collect();
	dirs(root, &parts, true)?.context("folder vanished")
}

/// Remove `dir` and the folders in it if there is no file below; a file or a link stays, and so do its folders.
pub fn remove_empty(dir: &Path) {
	if !fs::symlink_metadata(dir).is_ok_and(|m| m.is_dir() && !os::is_link(&m)) {
		return;
	}
	for e in fs::read_dir(dir).into_iter().flatten().flatten() {
		remove_empty(&e.path());
	}
	let _ = fs::remove_dir(dir);
}

/// Make folder `p` (and missing parents) mode 700, and make it 700 if it was there already.
pub fn private_dir(p: &Path) -> io::Result<()> {
	os::private_dirs(fs::DirBuilder::new().recursive(true)).create(p)?;
	sc_config::set_mode(p, 0o700).map_err(io::Error::other)
}

/// Open a file for reading without following a symlink in its last component.
pub fn open_nofollow(p: &Path) -> io::Result<fs::File> {
	os::open_nofollow(p)
}

/// Open the regular file `rel` under `root`, through no link on the way: a job may live that swaps folders for links.
pub fn open_in(root: &Path, rel: &str) -> io::Result<fs::File> {
	let (dir, name) = rel.rsplit_once('/').unwrap_or(("", rel));
	os::Dir::open(root)?.down(dir)?.file(name.as_ref())
}

/// What the link `rel` under `root` says, as [`open_in`] gets there.
pub(crate) fn target_in(root: &Path, rel: &str) -> io::Result<PathBuf> {
	let (dir, name) = rel.rsplit_once('/').unwrap_or(("", rel));
	os::Dir::open(root)?.down(dir)?.target(name.as_ref())
}

/// Call `visit` with each name below `root`, sorted in each folder, with the folder that holds it and its path when that
/// is UTF-8: true goes down into it. No link is followed, whatever a job does meanwhile. A folder gives at most `most`
/// names, and one that is gone gives none.
pub(crate) fn tree(
	root: &Path,
	most: usize,
	mut visit: impl FnMut(&os::Dir, &OsStr, Option<&str>) -> Result<bool>,
) -> Result<()> {
	let top = os::Dir::open(root).with_context(|| format!("reading {}", root.display()))?;
	let mut dirs = vec![String::new()];
	while let Some(rel) = dirs.pop() {
		// From the top each time: a handle for each folder that waits could use up all there are.
		let names = top.down(&rel).and_then(|d| Ok((d.names(most)?, d)));
		let (mut names, dir) = match names {
			Err(e) if e.kind() == io::ErrorKind::NotFound && !rel.is_empty() => continue,
			r => r.with_context(|| format!("reading {rel:?} in {}", root.display()))?,
		};
		names.sort();
		let mut below = Vec::new();
		for name in names {
			let path = name.to_str().map(|n| match &*rel {
				"" => n.to_string(),
				rel => format!("{rel}/{n}"),
			});
			if visit(&dir, &name, path.as_deref())? {
				below.extend(path);
			}
		}
		dirs.extend(below.into_iter().rev());
	}
	Ok(())
}

/// SHA-256 of a file's contents.
pub fn hash_file(p: &Path) -> io::Result<[u8; 32]> {
	hash_open(&mut open_nofollow(p)?)
}

/// SHA-256 of what is left to read of `f`.
pub(crate) fn hash_open(f: &mut fs::File) -> io::Result<[u8; 32]> {
	let mut h = Sha256::new();
	io::copy(f, &mut h)?;
	Ok(h.finalize().into())
}

/// What decides whether a cached hash still holds.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct Stamp {
	size: u64,
	mtime: i64,
	mtime_ns: i64,
	ctime: i64,
	ctime_ns: i64,
	ino: u64,
}

impl Stamp {
	fn of(m: &fs::Metadata) -> Self {
		let (mtime, mtime_ns, ctime, ctime_ns, ino) = os::stamp(m);
		Self {
			size: m.len(),
			mtime,
			mtime_ns,
			ctime,
			ctime_ns,
			ino,
		}
	}
}

#[derive(Serialize, Deserialize)]
struct CacheLine {
	path: String,
	stamp: Stamp,
	hash: String,
}

/// File hashes keyed by absolute path and stamp (size, times, inode), kept as JSON lines.
pub struct HashCache {
	file: Option<PathBuf>,
	map: HashMap<String, (Stamp, [u8; 32])>,
	seen: HashSet<String>,
}

impl HashCache {
	/// Read `file` (missing or damaged lines are ignored).
	pub fn load(file: &Path) -> Self {
		let mut map = HashMap::new();
		for line in fs::read_to_string(file).unwrap_or_default().lines() {
			if let Ok(l) = serde_json::from_str::<CacheLine>(line)
				&& let Ok(Ok(h)) = hex::decode(&l.hash).map(<[u8; 32]>::try_from)
			{
				map.insert(l.path, (l.stamp, h));
			}
		}
		Self {
			file: Some(file.to_path_buf()),
			map,
			seen: HashSet::new(),
		}
	}

	/// A cache that is never saved.
	pub fn memory() -> Self {
		Self {
			file: None,
			map: HashMap::new(),
			seen: HashSet::new(),
		}
	}

	/// The hash of the regular file at `abs` whose metadata is `meta`, from the cache when the stamp matches.
	pub fn hash(&mut self, abs: &Path, meta: &fs::Metadata) -> io::Result<[u8; 32]> {
		self.hash_with(abs, meta, || hash_file(abs))
	}

	/// [`HashCache::hash`], by `read` when the cache does not have it.
	pub(crate) fn hash_with(
		&mut self,
		abs: &Path,
		meta: &fs::Metadata,
		read: impl FnOnce() -> io::Result<[u8; 32]>,
	) -> io::Result<[u8; 32]> {
		let key = abs.to_string_lossy().into_owned();
		let stamp = Stamp::of(meta);
		self.seen.insert(key.clone());
		if let Some((s, h)) = self.map.get(&key)
			&& *s == stamp
		{
			return Ok(*h);
		}
		let h = read()?;
		self.map.insert(key, (stamp, h));
		Ok(h)
	}

	/// Write the cache, dropping entries under `root` that were not used since it was loaded.
	pub fn save(&mut self, root: &Path) -> Result<()> {
		let Some(file) = &self.file else { return Ok(()) };
		let seen = &self.seen;
		self.map
			.retain(|k, _| Path::new(k) == root || !Path::new(k).starts_with(root) || seen.contains(k));
		let mut out = String::new();
		for (path, (stamp, h)) in &self.map {
			let l = CacheLine {
				path: path.clone(),
				stamp: *stamp,
				hash: hex::encode(h),
			};
			out.push_str(&serde_json::to_string(&l)?);
			out.push('\n');
		}
		let dir = file.parent().context("hash cache without a folder")?;
		fs::create_dir_all(dir)?;
		// A temp file of its own: two jobs from one origin may save at once.
		let mut tmp = tempfile::NamedTempFile::new_in(dir)?;
		tmp.write_all(out.as_bytes())?;
		tmp.persist(file)?;
		Ok(())
	}
}

struct Partial {
	tmp: tempfile::NamedTempFile,
	hasher: Sha256,
	got: u64,
	abs: PathBuf,
}

/// Files announced by the other side, received as blobs into temp files next to their targets and checked
/// against the announced size and hash before anyone may rename them into place.
#[derive(Default)]
pub struct Incoming {
	want: HashMap<String, FileEntry>,
	open: HashMap<String, Partial>,
	prefix: Option<&'static str>,
}

/// A file that arrived whole and verified, not yet in place.
pub struct Arrived {
	/// Its entry.
	pub entry: FileEntry,
	/// Temp file in the target folder.
	pub tmp: tempfile::NamedTempFile,
	/// Final path.
	pub abs: PathBuf,
}

impl Arrived {
	/// Rename into place with the entry's permissions (setuid and friends dropped).
	pub fn place(self) -> Result<()> {
		sc_config::set_mode(self.tmp.path(), self.entry.mode & 0o777)?;
		self.tmp
			.persist(&self.abs)
			.with_context(|| format!("writing {}", self.entry.path))?;
		Ok(())
	}
}

impl Incoming {
	/// Temporary files named `prefix...` (the default is `.tmp`), so a walk can tell them.
	pub fn with_prefix(prefix: &'static str) -> Self {
		Self {
			prefix: Some(prefix),
			..Default::default()
		}
	}

	/// Expect `e` (a regular file whose path was already checked).
	pub fn expect(&mut self, e: FileEntry) {
		self.want.insert(e.path.clone(), e);
	}

	/// Whether `path` is announced and not complete yet.
	pub fn expects(&self, path: &str) -> bool {
		self.want.contains_key(path)
	}

	/// Files still expected.
	pub fn pending(&self) -> usize {
		self.want.len()
	}

	/// The paths of the files still expected, in order.
	pub fn missing(&self) -> Vec<String> {
		let mut v: Vec<String> = self.want.keys().cloned().collect();
		v.sort();
		v
	}

	/// Take one chunk for a file under `root`. Returns the file once its last chunk arrived and checked out.
	pub fn blob(&mut self, root: &Path, path: &str, offset: u64, data: &[u8], last: bool) -> Result<Option<Arrived>> {
		let Some(e) = self.want.get(path) else {
			bail!("unexpected file {path:?}")
		};
		if !self.open.contains_key(path) {
			let abs = prepare(root, path)?;
			let tmp = tempfile::Builder::new()
				.prefix(self.prefix.unwrap_or(".tmp"))
				.tempfile_in(abs.parent().context("no parent")?)?;
			self.open.insert(
				path.to_string(),
				Partial {
					tmp,
					hasher: Sha256::new(),
					got: 0,
					abs,
				},
			);
		}
		let p = self.open.get_mut(path).context("open file")?;
		if offset != p.got || p.got + data.len() as u64 > e.size {
			self.open.remove(path);
			self.want.remove(path);
			bail!(crate::Lost(format!(
				"{path}: chunk out of order or past the announced size"
			)))
		}
		p.tmp.write_all(data)?;
		p.hasher.update(data);
		p.got += data.len() as u64;
		if !last {
			return Ok(None);
		}
		let p = self.open.remove(path).context("open file")?;
		let e = self.want.remove(path).context("expected file")?;
		if p.got != e.size || p.hasher.finalize().as_slice() != e.hash.as_slice() {
			bail!(crate::Lost(format!("{path} changed while it was being sent")))
		}
		Ok(Some(Arrived {
			entry: e,
			tmp: p.tmp,
			abs: p.abs,
		}))
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn relative_paths() {
		for ok in ["a", "a/b.txt", ".cargo/config.toml", "a/.gitignore", "x..y"] {
			assert!(check_rel(ok).is_ok(), "{ok}");
		}
		for bad in [
			"",
			"/etc/passwd",
			"../x",
			"a/../../x",
			"a//b",
			"./a",
			".git/hooks/x",
			"a/.git",
			MANIFEST_FILE,
		] {
			assert!(check_rel(bad).is_err(), "{bad}");
		}
	}

	#[test]
	fn link_targets() {
		assert!(check_link("a/l", "b").is_ok());
		assert!(check_link("a/l", "../b/c").is_ok());
		assert!(check_link("a/b/l", "../../c").is_ok());
		assert!(check_link("l", ".").is_ok());
		assert!(check_link("l", "/etc").is_err());
		assert!(check_link("l", "..").is_err());
		assert!(check_link("a/l", "../../x").is_err());
		assert!(
			check_link("a/l", "x/../..").is_err(),
			"`..` after a name could climb out through a symlink"
		);
		assert!(check_link("l", ".git/config").is_err());
	}

	#[cfg(windows)]
	#[test]
	fn windows_names_are_refused() {
		for bad in [
			"a\\..\\..\\x",
			"a/b:c",
			"NUL",
			"a/con.txt",
			"x./y",
			".GIT/config",
			"GIT~1/hooks/x",
			"a/b ",
		] {
			assert!(check_rel(bad).is_err(), "{bad}");
		}
		assert!(check_rel("a/b.txt").is_ok());
	}

	#[cfg(unix)]
	#[test]
	fn never_through_symlinked_parents() {
		let d = tempfile::tempdir().unwrap();
		std::os::unix::fs::symlink("/tmp", d.path().join("s")).unwrap();
		assert!(prepare(d.path(), "s/x").is_err());
		assert!(existing(d.path(), "s/x").is_none());
		assert!(make_dir(d.path(), "s/y").is_err());
		assert_eq!(prepare(d.path(), "n/m/x").unwrap(), d.path().join("n/m/x"));
		assert!(d.path().join("n/m").is_dir());
	}

	#[test]
	fn incoming_checks_size_and_hash() {
		let d = tempfile::tempdir().unwrap();
		let data = b"hello";
		let e = FileEntry {
			path: "x/y".into(),
			hash: Sha256::digest(data).to_vec(),
			size: 5,
			mode: 0o4755,
			link: None,
		};
		let mut inc = Incoming::default();
		inc.expect(e.clone());
		assert!(inc.blob(d.path(), "other", 0, b"", true).is_err());
		assert!(inc.blob(d.path(), "x/y", 0, b"hel", false).unwrap().is_none());
		inc.blob(d.path(), "x/y", 3, b"lo", true)
			.unwrap()
			.unwrap()
			.place()
			.unwrap();
		assert_eq!(fs::read(d.path().join("x/y")).unwrap(), data);
		if cfg!(unix) {
			assert_eq!(
				os::mode_of(&fs::metadata(d.path().join("x/y")).unwrap()) & 0o7777,
				0o755
			);
		}
		inc.expect(e);
		assert!(inc.blob(d.path(), "x/y", 0, b"HELLO", true).is_err(), "hash mismatch");
		assert_eq!(inc.pending(), 0);
	}
}
