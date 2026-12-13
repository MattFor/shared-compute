//! Which folders a pass may touch (DESIGN.md, Workspaces, Project and folder): inside the home folder, below a
//! folder that is not hidden, no symlink on the way, outside shared-compute's own folders, and on the far node only
//! a folder that computes the same project key.

use anyhow::{Context, Result, bail};
use sc_config::{Config, Paths};
use std::fs;
use std::path::{Component, Path, PathBuf};

/// A project's folder on this node.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Folder {
	/// Its real path.
	pub root: PathBuf,
	/// The same from the home folder: `~/work/app`.
	pub rel: String,
	/// Its project key (DESIGN.md, Notes).
	pub key: String,
}

/// shared-compute's own folders here, which no pass touches.
pub fn own_dirs(paths: &Paths, cfg: &Config) -> Vec<PathBuf> {
	let mut v = vec![
		paths.config_dir.clone(),
		paths.state_dir.clone(),
		paths.cache_dir.clone(),
		paths.run_dir.clone(),
		cfg.workdir(paths),
	];
	if !cfg.stash.dir.is_empty() {
		v.push(sc_config::expand_home(&cfg.stash.dir));
	}
	v.into_iter().map(|p| fs::canonicalize(&p).unwrap_or(p)).collect()
}

/// The real home folder.
pub fn home() -> Result<PathBuf> {
	let h = sc_config::home_dir()?;
	fs::canonicalize(&h).with_context(|| format!("reading the home folder {}", h.display()))
}

/// The project folder `cwd` is in: the git work tree's top folder, else `cwd` itself.
pub fn local(cwd: &Path, home: &Path, own: &[PathBuf]) -> Result<Folder> {
	let cwd = fs::canonicalize(cwd).with_context(|| format!("reading {}", cwd.display()))?;
	let root = cwd
		.ancestors()
		.find(|d| d.join(".git").exists())
		.unwrap_or(&cwd)
		.to_path_buf();
	let rel = rel_of(&root, home, own)?;
	let key = sc_notes::project_key(&root, Some(home));
	Ok(Folder { root, rel, key })
}

/// `root` (a real path) as `~/rel`, when a pass may touch it.
fn rel_of(root: &Path, home: &Path, own: &[PathBuf]) -> Result<String> {
	let Ok(rest) = root.strip_prefix(home) else {
		bail!(
			"{} is outside the home folder: workspaces are folders inside it",
			root.display()
		)
	};
	let mut parts = Vec::new();
	for c in rest.components() {
		match c {
			Component::Normal(s) => parts.push(
				s.to_str()
					.with_context(|| format!("{} is not UTF-8", root.display()))?
					.to_string(),
			),
			_ => bail!("{} is not a plain path", root.display()),
		}
	}
	match parts.first() {
		None => bail!("the home folder itself is no workspace: run this in a project folder"),
		Some(p) if p.starts_with('.') => bail!(
			"{} is in a hidden folder of the home folder, which workspaces never touch",
			root.display()
		),
		_ => {}
	}
	if let Some(o) = own.iter().find(|o| root.starts_with(o) || o.starts_with(root)) {
		bail!(
			"{} holds or is in shared-compute's folder {}",
			root.display(),
			o.display()
		)
	}
	Ok(format!("~/{}", parts.join("/")))
}

/// The folder here at `path` (`~/rel`, from another node), when it exists, a pass may touch it and it holds
/// project `key`.
pub fn far(path: &str, key: &str, home: &Path, own: &[PathBuf]) -> Result<PathBuf> {
	let Some(rel) = path.strip_prefix("~/") else {
		bail!("{path:?} is not a folder inside the home folder")
	};
	sc_jobs::fsx::check_rel(rel).map_err(|_| anyhow::anyhow!("{path:?} is not a plain folder path"))?;
	if rel.starts_with('.') {
		bail!("{path} is in a hidden folder of the home folder, which workspaces never touch")
	}
	let want = home.join(rel);
	let real = fs::canonicalize(&want).map_err(|_| anyhow::anyhow!("there is no folder {path} here: make it first"))?;
	if real != want || !real.is_dir() {
		bail!("{path} here is a symlink or not a folder")
	}
	rel_of(&real, home, own)?;
	let here = sc_notes::project_key(&real, Some(home));
	if here != key {
		bail!("{path} here holds another project ({here})")
	}
	Ok(real)
}

/// Whether the real folder `real` (already checked by `local` or `far`) is in `folders`, the list of `~/x` or
/// absolute folders a node shares. An entry that does not resolve shares nothing.
pub fn listed(real: &Path, home: &Path, folders: &[String], me: &str) -> Result<()> {
	let hit = folders.iter().any(|f| {
		let p = match f.strip_prefix('~') {
			Some("") => home.to_path_buf(),
			// Part by part: a part that starts with `/` would replace the home folder in a plain join.
			Some(r) => match r.strip_prefix('/').map(|r| r.trim_end_matches('/')) {
				Some(r) if sc_jobs::fsx::check_rel(r).is_ok() => sc_config::os::join_rel(home, r),
				_ => return false,
			},
			None if Path::new(f).is_absolute() => PathBuf::from(f),
			None => return false,
		};
		fs::canonicalize(p).is_ok_and(|p| real.starts_with(p))
	});
	if hit {
		return Ok(());
	}
	// With `/` on every system, as the folder list and the far side write it.
	let rel = real.strip_prefix(home).unwrap_or(real);
	let shown: Vec<_> = rel.components().map(|c| c.as_os_str().to_string_lossy()).collect();
	let shown = shown.join("/");
	let top = rel
		.components()
		.next()
		.and_then(|c| c.as_os_str().to_str())
		.filter(|c| c.bytes().all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b)))
		.unwrap_or("projects");
	bail!(
		"~/{} is not in this node's workspace folders ({}): on {me} run: shared-compute config set \
		 workspace.folders '[\"~/{top}\"]'",
		shown,
		if folders.is_empty() {
			"none".to_string()
		} else {
			folders.join(", ")
		}
	)
}

/// The git commit checked out in work tree `root`, as hex, when it can be read.
pub fn head(root: &Path) -> Option<String> {
	let git = root.join(".git");
	let dir = if git.is_dir() {
		git
	} else {
		let text = fs::read_to_string(&git).ok()?;
		root.join(text.lines().find_map(|l| l.strip_prefix("gitdir:"))?.trim())
	};
	let common = fs::read_to_string(dir.join("commondir"))
		.map(|c| dir.join(c.trim()))
		.unwrap_or_else(|_| dir.clone());
	let head = fs::read_to_string(dir.join("HEAD")).ok()?;
	let id = match head.trim().strip_prefix("ref:") {
		None => head.trim().to_string(),
		Some(r) => {
			let r = r.trim();
			match fs::read_to_string(common.join(r)) {
				Ok(id) => id.trim().to_string(),
				Err(_) => fs::read_to_string(common.join("packed-refs"))
					.ok()?
					.lines()
					.find_map(|l| l.strip_suffix(r)?.strip_suffix(' ').map(str::to_string))?,
			}
		}
	};
	is_commit(&id).then_some(id)
}

/// A commit id: 7 to 64 hex digits.
pub fn is_commit(s: &str) -> bool {
	(7..=64).contains(&s.len()) && s.bytes().all(|b| b.is_ascii_hexdigit())
}

#[cfg(test)]
mod tests {
	use super::*;

	fn setup() -> (tempfile::TempDir, PathBuf, Vec<PathBuf>) {
		let d = tempfile::tempdir().unwrap();
		let home = fs::canonicalize(d.path()).unwrap();
		let own = vec![home.join("sc")];
		for p in ["work/app/src", "work/other", ".ssh", "sc/state", "plain"] {
			fs::create_dir_all(home.join(p)).unwrap();
		}
		fs::create_dir_all(home.join("work/app/.git")).unwrap();
		fs::write(
			home.join("work/app/.git/config"),
			"[remote \"origin\"]\n\turl = git@example.org:alice/app.git\n",
		)
		.unwrap();
		(d, home, own)
	}

	#[test]
	fn the_root_is_the_work_tree_or_the_folder() {
		let (_d, home, own) = setup();
		let f = local(&home.join("work/app/src"), &home, &own).unwrap();
		assert_eq!(
			(f.rel.as_str(), f.key.as_str()),
			("~/work/app", "example.org/alice/app")
		);
		let f = local(&home.join("plain"), &home, &own).unwrap();
		assert_eq!((f.rel.as_str(), f.key.as_str()), ("~/plain", "~/plain"));
	}

	#[test]
	fn home_hidden_and_own_folders_are_refused_on_both_sides() {
		let (d, home, own) = setup();
		for (dir, why) in [
			(home.clone(), "the home folder itself"),
			(home.join(".ssh"), "hidden folder"),
			(home.join("sc/state"), "shared-compute's folder"),
			(home.join("sc"), "shared-compute's folder"),
			(d.path().parent().unwrap().to_path_buf(), "outside the home folder"),
		] {
			let e = local(&dir, &home, &own).unwrap_err().to_string();
			assert!(e.contains(why), "{}: {e}", dir.display());
		}
		// The key check alone would pass these: outside git a folder's key is its path.
		for (path, key, why) in [
			("~/.ssh", "~/.ssh", "hidden folder"),
			("~/.config/shared-compute", "~/.config/shared-compute", "hidden folder"),
			("~/sc/state", "~/sc/state", "shared-compute's folder"),
			("~", "~", "not a folder inside"),
			("~/", "~", "not a plain folder path"),
			("~/work/../.ssh", "~/.ssh", "not a plain folder path"),
			("/etc", "/etc", "not a folder inside"),
			("~/missing", "~/missing", "no folder"),
			("~/work/other", "example.org/alice/app", "holds another project"),
		] {
			let e = far(path, key, &home, &own).unwrap_err().to_string();
			assert!(e.contains(why), "{path}: {e}");
		}
		assert_eq!(
			far("~/work/app", "example.org/alice/app", &home, &own).unwrap(),
			home.join("work/app")
		);
	}

	#[cfg(unix)]
	#[test]
	fn a_symlink_on_the_way_is_refused() {
		let (_d, home, own) = setup();
		std::os::unix::fs::symlink(home.join(".ssh"), home.join("keys")).unwrap();
		let e = far("~/keys", "~/keys", &home, &own).unwrap_err().to_string();
		assert!(e.contains("symlink"), "{e}");
		let e = local(&home.join("keys"), &home, &own).unwrap_err().to_string();
		assert!(e.contains("hidden folder"), "the real path decides: {e}");
	}

	#[test]
	fn head_reads_loose_packed_and_detached_commits() {
		let (_d, home, _) = setup();
		let root = home.join("work/app");
		let id = "1a2b3c4d5e6f708192a3b4c5d6e7f8091a2b3c4d";
		fs::write(root.join(".git/HEAD"), "ref: refs/heads/main\n").unwrap();
		assert_eq!(head(&root), None);
		fs::write(
			root.join(".git/packed-refs"),
			format!("# pack-refs\n{id} refs/heads/main\n"),
		)
		.unwrap();
		assert_eq!(head(&root).as_deref(), Some(id));
		fs::create_dir_all(root.join(".git/refs/heads")).unwrap();
		fs::write(root.join(".git/refs/heads/main"), "abcdef0\n").unwrap();
		assert_eq!(head(&root).as_deref(), Some("abcdef0"));
		fs::write(root.join(".git/HEAD"), "not hex at all\n").unwrap();
		assert_eq!(head(&root), None);
	}
}
