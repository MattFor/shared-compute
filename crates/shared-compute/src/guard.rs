//! The MCP path fence for `run`, `push`, `pull` and `fetch`: a hidden folder of the home folder, shared-compute's own
//! folders, or a folder that holds one of them goes out or comes in only with `--hidden`, which a person confirms at
//! a terminal. A linked git work tree in a hidden folder is open (`sc_mcp::closed`): agents work in those.

use anyhow::{Result, bail};
use sc_config::Paths;
use std::io::{BufRead, IsTerminal, Write};
use std::path::{Path, PathBuf};

/// Refuse every closed path of `ps`, unless `hidden` and a person types `y` at this terminal.
pub fn fence(paths: &Paths, hidden: bool, ps: impl IntoIterator<Item = PathBuf>) -> Result<()> {
	let closed: Vec<PathBuf> = ps.into_iter().filter_map(|p| sc_mcp::closed(paths, &p)).collect();
	let Some(first) = closed.first() else { return Ok(()) };
	if !hidden {
		bail!(
			"{} is in a hidden folder of the home folder or in shared-compute's own, or holds one: add --hidden to go \
			 on, and confirm at a terminal",
			first.display()
		);
	}
	let tty = std::io::stdin().is_terminal() && std::io::stderr().is_terminal();
	confirm(&closed, tty, &mut std::io::stdin().lock(), &mut std::io::stderr())
}

/// Name each closed path and go on only when the answer is `y`; without a terminal, refuse.
fn confirm(closed: &[PathBuf], tty: bool, answer: &mut impl BufRead, out: &mut impl Write) -> Result<()> {
	if !tty {
		bail!("--hidden needs a person to confirm at a terminal, and there is none here: run it in one");
	}
	for p in closed {
		writeln!(out, "{}: a hidden or shared-compute folder", p.display())?;
	}
	write!(out, "Type y to go on: ")?;
	out.flush()?;
	let mut line = String::new();
	answer.read_line(&mut line)?;
	if line.trim() != "y" {
		bail!("not confirmed: nothing was done");
	}
	Ok(())
}

/// Where `pull` lands: `dest` (default: here) and the last part of `path`.
pub fn pull_landing(dest: Option<&Path>, path: &str) -> Result<PathBuf> {
	let base = path
		.trim_end_matches(['/', '\\'])
		.rsplit(['/', '\\'])
		.next()
		.unwrap_or_default();
	Ok(dest
		.map_or_else(std::env::current_dir, |d| Ok(d.to_path_buf()))?
		.join(base))
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn only_a_y_at_a_terminal_goes_on() {
		let p = [PathBuf::from("/home/alice/.ssh")];
		let run = |tty, answer: &str| {
			let mut out = Vec::new();
			let r = confirm(&p, tty, &mut answer.as_bytes(), &mut out);
			(r.map_err(|e| e.to_string()), String::from_utf8(out).unwrap())
		};
		let (r, said) = run(true, "y\n");
		assert!(
			r.is_ok() && said.contains("/home/alice/.ssh") && said.contains("Type y"),
			"{said}"
		);
		for no in ["n\n", "yes\n", "", "Y\n"] {
			assert!(run(true, no).0.unwrap_err().contains("not confirmed"), "{no:?}");
		}
		let (r, said) = run(false, "y\n");
		assert!(r.unwrap_err().contains("terminal") && said.is_empty());
	}

	#[test]
	fn closed_paths_need_hidden() {
		let d = tempfile::tempdir().unwrap();
		let p = Paths::from_home(d.path());
		sc_config::init(&p, Some("alpha")).unwrap();
		// The scratch node's own folders stand in for hidden ones.
		let open = d.path().join("project");
		assert!(fence(&p, false, [open.clone(), open.join("new/file")]).is_ok());
		for shut in [
			p.config_dir.join("config.toml"),
			p.state_dir.clone(),
			d.path().to_path_buf(),
		] {
			let e = fence(&p, false, [open.clone(), shut.clone()]).unwrap_err().to_string();
			assert!(e.contains("add --hidden"), "{}: {e}", shut.display());
		}
		// Windows resolves `..` by the text alone, as its own file calls do, so this is `x` in the home folder there.
		if cfg!(unix) {
			let e = fence(&p, false, [open.join("missing/../../x")]).unwrap_err();
			assert!(e.to_string().contains("add --hidden"), "{e}");
		}
		assert_eq!(pull_landing(Some(&open), "/srv/data/").unwrap(), open.join("data"));
	}
}
