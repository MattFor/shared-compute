//! The project key (DESIGN.md, Notes): one project gives one key on every machine.

use std::path::{Component, Path, PathBuf};

/// The key of the project folder `cwd` is in: for a git work tree its `origin` as `host/path`, else the work
/// tree's top folder, or outside git `cwd` itself, as a path from `home` (`~/work/app`) or, outside it, absolute.
pub fn project_key(cwd: &Path, home: Option<&Path>) -> String {
	for dir in cwd.ancestors() {
		let git = dir.join(".git");
		if git.exists() {
			return git_config(&git)
				.and_then(|c| origin(&c))
				.and_then(|u| remote_key(&u))
				.unwrap_or_else(|| path_key(dir, home));
		}
	}
	path_key(cwd, home)
}

/// The config of the work tree whose `.git` is `git`: `.git/config`, or for a worktree or submodule (a `.git` file)
/// the config of the folder its `gitdir` names, or of that folder's `commondir`.
fn git_config(git: &Path) -> Option<String> {
	let dir: PathBuf = if git.is_dir() {
		git.into()
	} else {
		let text = std::fs::read_to_string(git).ok()?;
		let to = text.lines().find_map(|l| l.strip_prefix("gitdir:"))?.trim();
		let gitdir = git.parent()?.join(to);
		match std::fs::read_to_string(gitdir.join("commondir")) {
			Ok(common) => gitdir.join(common.trim()),
			Err(_) => gitdir,
		}
	};
	std::fs::read_to_string(dir.join("config")).ok()
}

/// `url` of `[remote "origin"]` in git config text.
fn origin(config: &str) -> Option<String> {
	let mut in_origin = false;
	for line in config.lines().map(str::trim) {
		if let Some(head) = line.strip_prefix('[') {
			let head = head.split(']').next().unwrap_or_default();
			let mut w = head.split_whitespace();
			in_origin = w.next().is_some_and(|s| s.eq_ignore_ascii_case("remote"))
				&& w.next() == Some("\"origin\"")
				&& w.next().is_none();
		} else if in_origin
			&& let Some((k, v)) = line.split_once('=')
			&& k.trim().eq_ignore_ascii_case("url")
		{
			return Some(v.trim().trim_matches('"').to_string());
		}
	}
	None
}

/// A remote URL as `host/path` without scheme, user, password, port, query, a trailing `/` or `.git`; `None` for a
/// local path or a `file:` URL, which name a folder on one machine.
pub(crate) fn remote_key(url: &str) -> Option<String> {
	let url = url.trim();
	let (host, path) = match url.split_once("://") {
		Some((scheme, _)) if scheme.eq_ignore_ascii_case("file") => return None,
		Some((_, rest)) => {
			let (auth, path) = rest.split_once('/').unwrap_or((rest, ""));
			let host = auth.rsplit_once('@').map_or(auth, |(_, h)| h);
			let host = match host.strip_prefix('[') {
				Some(v6) => &host[..v6.find(']')? + 2],
				None => host.split(':').next().unwrap_or_default(),
			};
			(host, path)
		}
		// `[user@]host:path`; a local path has a `/` or `\` before its first `:`, or a drive letter.
		None => {
			let (left, path) = url.split_once(':')?;
			if left.len() < 2 || left.contains(['/', '\\']) {
				return None;
			}
			(left.rsplit_once('@').map_or(left, |(_, h)| h), path)
		}
	};
	let path = path.split(['?', '#']).next().unwrap_or_default().trim_matches('/');
	let path = path.strip_suffix(".git").unwrap_or(path).trim_end_matches('/');
	(!host.is_empty() && !path.is_empty())
		.then(|| format!("{}/{}", escape_key_part(&host.to_lowercase()), escape_key_part(path)))
}

fn escape_key_part(s: &str) -> String {
	let mut out = String::with_capacity(s.len());
	for c in s.chars() {
		match c {
			'\\' => out.push_str("\\\\"),
			c if sc_config::text::is_hidden(c) => out.push_str(&format!("\\u{{{:X}}}", c as u32)),
			c => out.push(c),
		}
	}
	out
}

/// `dir` as `~/a/b` when it is in `home` (`~` for `home` itself), else as its absolute path; `/` between parts.
fn path_key(dir: &Path, home: Option<&Path>) -> String {
	match home.and_then(|h| dir.strip_prefix(h).ok()) {
		Some(rel) => {
			let mut parts = Vec::new();
			for c in rel.components() {
				match c {
					Component::Normal(s) => parts.push(escape_key_part(&s.to_string_lossy())),
					Component::ParentDir => {
						parts.pop();
					}
					_ => {}
				}
			}
			std::iter::once("~".to_string())
				.chain(parts)
				.collect::<Vec<_>>()
				.join("/")
		}
		None => escape_key_part(&dir.to_string_lossy().replace('\\', "/")),
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn home_paths_resolve_parent_parts_without_leaving_home() {
		let home = Path::new("/home/alice");
		assert_eq!(path_key(Path::new("/home/alice/a/../b"), Some(home)), "~/b");
		assert_eq!(path_key(Path::new("/home/alice/../../b"), Some(home)), "~/b");
		assert_eq!(path_key(Path::new("/srv/a/../b"), Some(home)), "/srv/a/../b");
	}

	#[test]
	fn path_keys_escape_hidden_characters_without_losing_the_path() {
		let home = Path::new("/home/alice");
		let key = path_key(Path::new("/home/alice/app\u{fe0f}"), Some(home));
		assert_eq!(key, "~/app\\u{FE0F}");
		assert!(!key.chars().any(sc_config::text::is_hidden));
		assert_eq!(path_key(Path::new("/srv/app\u{fe0f}"), Some(home)), "/srv/app\\u{FE0F}");
		assert_eq!(
			remote_key("https://example.org/app\u{fe0f}/repo.git").as_deref(),
			Some("example.org/app\\u{FE0F}/repo")
		);
	}
}
