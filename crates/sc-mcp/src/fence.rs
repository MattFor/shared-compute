//! The one rule for every local path an MCP tool reads or writes. A message can talk a model into any tool call, so
//! no tool may touch shared-compute's own folders (the identity key, peers and groups) or a hidden folder of the
//! home folder (`~/.ssh`, `~/.config`, `~/.local`, autostart entries, shell start files), nor a folder that holds
//! one of them, the home folder itself included. A hidden folder deeper down (`~/work/app/.github`) stays open. The
//! CLI keeps the person's freedom: each refusal names the command that does it from a shell.

use anyhow::{Result, bail};
use sc_config::{Config, Paths};
use std::path::{Component, Path, PathBuf};

/// The folders no MCP tool reads or writes, as real paths.
pub(crate) struct Fence {
	home: Option<PathBuf>,
	closed: Vec<PathBuf>,
}

impl Fence {
	/// The fence for this node now: its folders, and the home folder's hidden entries (a hidden entry that is a link
	/// closes its target too).
	pub(crate) fn new(paths: &Paths) -> Self {
		let mut own = vec![
			paths.config_dir.clone(),
			paths.state_dir.clone(),
			paths.cache_dir.clone(),
			paths.run_dir.clone(),
		];
		if let Ok(cfg) = Config::load(paths) {
			own.push(cfg.workdir(paths));
			if !cfg.stash.dir.is_empty() {
				own.push(sc_config::expand_home(&cfg.stash.dir));
			}
		}
		Self::of(sc_config::home_dir().ok(), &own)
	}

	/// The fence for home folder `home` and shared-compute's folders `own`.
	fn of(home: Option<PathBuf>, own: &[PathBuf]) -> Self {
		let home = home.map(|h| real(&h));
		let mut closed: Vec<PathBuf> = own.iter().map(|p| real(p)).collect();
		if let Some(h) = &home {
			let hidden = std::fs::read_dir(h)
				.into_iter()
				.flatten()
				.flatten()
				.filter(|e| e.file_name().to_string_lossy().starts_with('.'));
			closed.extend(hidden.map(|e| real(&e.path())));
		}
		Self { home, closed }
	}

	/// `p` (absolute) as a real path, unless it lies in a closed folder or a hidden folder of the home folder, or
	/// holds one of them or the home folder. `cli` is the command a person can run instead.
	pub(crate) fn check(&self, p: &Path, cli: &str) -> Result<PathBuf> {
		if p.components().any(|c| c == Component::ParentDir) {
			bail!("{}: give the path without `..`", p.display());
		}
		let r = real(p);
		if self.closes(&r) {
			bail!(
				"{}: no MCP tool reads or writes shared-compute's own folders, a hidden folder of the home folder \
				 (~/.ssh, ~/.config, ~/.local, ...), a folder that holds one of them, or the home folder itself. The \
				 person can do it from a shell with `{cli}`.",
				p.display()
			);
		}
		Ok(r)
	}

	/// Whether real path `r` lies in a closed folder or a hidden folder of the home folder, or holds one of them or
	/// the home folder.
	fn closes(&self, r: &Path) -> bool {
		let hidden = self
			.home
			.as_ref()
			.and_then(|h| r.strip_prefix(h).ok())
			.and_then(|rest| rest.components().next())
			.is_some_and(|c| c.as_os_str().to_string_lossy().starts_with('.'));
		let inside = self.closed.iter().any(|c| r.starts_with(c));
		let holds = self.closed.iter().chain(&self.home).any(|c| c.starts_with(r));
		hidden || inside || holds
	}
}

/// `p` as a real path when the fence of this node closes it: the CLI asks for `--hidden` there. A `..` that the
/// existing folders do not resolve counts as closed.
pub fn closed(paths: &Paths, p: &Path) -> Option<PathBuf> {
	let r = real(&std::path::absolute(p).unwrap_or_else(|_| p.to_path_buf()));
	let up = r.components().any(|c| c == Component::ParentDir);
	(up || Fence::new(paths).closes(&r)).then_some(r)
}

/// `p` with its longest existing ancestor resolved (links and all), the rest appended as written.
fn real(p: &Path) -> PathBuf {
	let mut tail = Vec::new();
	let mut cur = p;
	loop {
		if let Ok(c) = sc_config::os::canonical(cur) {
			return tail.iter().rev().fold(c, |acc, t| acc.join(t));
		}
		match (cur.parent(), cur.file_name()) {
			(Some(parent), Some(name)) => {
				tail.push(name.to_owned());
				cur = parent;
			}
			_ => return p.to_path_buf(),
		}
	}
}

#[cfg(test)]
mod tests {
	use super::*;
	use std::panic::{AssertUnwindSafe, catch_unwind};

	struct Rng(u64);

	impl Rng {
		fn next(&mut self) -> u64 {
			let mut x = self.0;
			x ^= x << 13;
			x ^= x >> 7;
			x ^= x << 17;
			self.0 = x;
			x
		}

		fn text(&mut self, n: usize) -> String {
			(0..n)
				.map(|_| char::from_u32((self.next() % 0x11_0000) as u32).unwrap_or('\u{fffd}'))
				.collect()
		}
	}

	fn no_panic<T>(f: impl FnOnce() -> T) -> T {
		catch_unwind(AssertUnwindSafe(f)).unwrap_or_else(|_| panic!("path fence panicked"))
	}

	/// A fence over a fake home folder with its own `.ssh`, a hidden link to a folder outside it, and a node whose
	/// state folder is outside it too.
	fn fenced() -> (tempfile::TempDir, PathBuf, Fence) {
		let d = tempfile::tempdir().unwrap();
		let home = real(&d.path().join("home"));
		for p in [".ssh", "work/app/.github", ".config/shared-compute"] {
			std::fs::create_dir_all(home.join(p)).unwrap();
		}
		std::fs::create_dir_all(d.path().join("elsewhere")).unwrap();
		#[cfg(unix)]
		std::os::unix::fs::symlink(d.path().join("elsewhere"), home.join(".linked")).unwrap();
		let own = [home.join(".config/shared-compute"), d.path().join("sc/state")];
		let fence = Fence::of(Some(home.clone()), &own);
		(d, home, fence)
	}

	#[test]
	fn hidden_home_folders_and_the_nodes_own_are_closed() {
		let (d, home, f) = fenced();
		let ok = |p: PathBuf| f.check(&p, "cli").map_err(|e| e.to_string());
		for open in ["work", "work/app/.github/ci.yml", "work/new/deeper", "notes.txt"] {
			assert!(ok(home.join(open)).is_ok(), "{open}");
		}
		for closed in [
			".ssh/id_ed25519",
			".config/autostart/x.desktop",
			".bashrc",
			".local/bin",
			".netrc",
		] {
			let e = ok(home.join(closed)).unwrap_err();
			assert!(e.contains("hidden folder") && e.contains("`cli`"), "{closed}: {e}");
		}
		// The home folder itself, what holds it, and what holds a node folder.
		for closed in [home.clone(), home.parent().unwrap().to_path_buf(), d.path().join("sc")] {
			assert!(ok(closed.clone()).is_err(), "{closed:?}");
		}
		assert!(ok(d.path().join("sc/state/queue")).is_err());
		assert!(ok(home.join("work/../.ssh")).unwrap_err().contains("`..`"));
	}

	#[cfg(unix)]
	#[test]
	fn a_link_does_not_open_a_closed_folder() {
		let (d, home, f) = fenced();
		std::os::unix::fs::symlink(home.join(".ssh"), home.join("work/keys")).unwrap();
		assert!(f.check(&home.join("work/keys/id_ed25519"), "cli").is_err());
		assert!(f.check(&home.join(".linked/x"), "cli").is_err());
		assert!(
			f.check(&d.path().join("elsewhere/x"), "cli").is_err(),
			"the target of a hidden link"
		);
	}

	#[test]
	fn hostile_paths_do_not_panic_or_escape_the_fence() {
		let (d, home, fence) = fenced();
		let mut rng = Rng(0x1f83_d9ab_fb41_bd6b);
		let fixed = [
			home.join(".ssh"),
			home.join("work/app/.github"),
			home.join("work/../.ssh"),
			d.path().join("sc/state"),
		];
		for p in fixed {
			let result = no_panic(|| fence.check(&p, "cli"));
			if p.starts_with(&home) && p.to_string_lossy().contains("..") {
				assert!(result.is_err());
			}
		}
		for _ in 0..128 {
			let len = (rng.next() % 4200) as usize;
			let part = rng.text(len);
			let path = home.join(part);
			let _ = no_panic(|| fence.check(&path, "cli"));
		}
		let long = d.path().join("x".repeat(8192));
		let _ = no_panic(|| fence.check(&long, "cli"));
	}
}
