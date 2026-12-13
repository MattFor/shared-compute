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
	/// shared-compute's own folders among `closed`.
	own: Vec<PathBuf>,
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
		let own: Vec<PathBuf> = own.iter().map(|p| real(p)).collect();
		let mut closed = own.clone();
		if let Some(h) = &home {
			let hidden = std::fs::read_dir(h)
				.into_iter()
				.flatten()
				.flatten()
				.filter(|e| e.file_name().to_string_lossy().starts_with('.'));
			closed.extend(hidden.map(|e| real(&e.path())));
		}
		Self { home, closed, own }
	}

	/// Whether real path `r` lies in a linked git work tree (`git worktree add`, or a submodule: its `.git` is a
	/// file) inside the home folder. Agents keep their work trees in hidden folders (`~/.cache/…`), so the CLI
	/// leaves those open; a folder of keys or settings is not one. Never a tree that is or holds a closed folder,
	/// or that lies in one of shared-compute's own.
	fn linked_tree(&self, r: &Path) -> bool {
		use std::io::Read;
		let Some(home) = &self.home else { return false };
		let linked = |a: &&Path| {
			let git = a.join(".git");
			let mut b = [0u8; 8];
			git.symlink_metadata().is_ok_and(|m| m.is_file())
				&& std::fs::File::open(&git).is_ok_and(|mut f| f.read_exact(&mut b).is_ok())
				&& &b == b"gitdir: "
		};
		r.ancestors().find(linked).is_some_and(|tree| {
			tree.starts_with(home)
				&& tree != home.as_path()
				&& !self.closed.iter().any(|c| c.starts_with(tree))
				&& !self.own.iter().any(|c| tree.starts_with(c))
		})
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

/// `p` as a real path when the fence of this node closes it for the CLI, which asks for `--hidden` there. A `..`
/// that the existing folders do not resolve counts as closed. A linked git work tree in a hidden folder is open
/// to the CLI (not to MCP tools): an agent without a terminal works in one.
pub fn closed(paths: &Paths, p: &Path) -> Option<PathBuf> {
	let r = real(&std::path::absolute(p).unwrap_or_else(|_| p.to_path_buf()));
	let up = r.components().any(|c| c == Component::ParentDir);
	let f = Fence::new(paths);
	(up || (f.closes(&r) && !f.linked_tree(&r))).then_some(r)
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

	/// The CLI leaves a linked git work tree in a hidden folder open, and nothing else there.
	#[test]
	fn a_linked_work_tree_in_a_hidden_folder_is_open_to_the_cli() {
		let d = tempfile::tempdir().unwrap();
		let home = real(d.path());
		let own = home.join(".config/shared-compute");
		let tree = home.join(".cache/wt/app");
		let clone = home.join(".store");
		for p in [&own, &tree.join("src"), &clone.join(".git"), &home.join(".ssh")] {
			std::fs::create_dir_all(p).unwrap();
		}
		std::fs::write(tree.join(".git"), "gitdir: /x/.git/worktrees/app\n").unwrap();
		let f = Fence::of(Some(home.clone()), std::slice::from_ref(&own));
		assert!(f.closes(&tree) && f.linked_tree(&tree) && f.linked_tree(&tree.join("src/new.rs")));
		// MCP tools stay out of it.
		assert!(f.check(&tree.join("src/new.rs"), "cli").is_err());
		// A clone (its .git is a folder), a plain hidden folder, and a file named .git that links nothing.
		assert!(!f.linked_tree(&clone.join("pass.gpg")) && !f.linked_tree(&home.join(".ssh/id")));
		std::fs::write(home.join(".ssh/.git"), "secret").unwrap();
		assert!(!f.linked_tree(&home.join(".ssh/id")));
		// Never shared-compute's own folders, a tree that is or holds a closed folder, or the home folder.
		std::fs::write(own.join(".git"), "gitdir: x").unwrap();
		assert!(!f.linked_tree(&own.join("config.toml")));
		std::fs::write(home.join(".config/.git"), "gitdir: x").unwrap();
		assert!(!f.linked_tree(&home.join(".config/other")));
		std::fs::write(home.join(".git"), "gitdir: x").unwrap();
		assert!(!f.linked_tree(&home.join(".ssh/id")) && !f.linked_tree(&home.join("work")));
	}
}
