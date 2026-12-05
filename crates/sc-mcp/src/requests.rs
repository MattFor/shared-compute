//! The jobs behind `fetch` and `pull`, built and checked in one place for the CLI and the MCP tools.

use anyhow::{Result, bail};
use sc_client::Client;
use sc_proto::api::{ApiRequest, ApiResponse, RunRequest};

/// The file name `fetch` saves a URL as: its last path segment with anything unusual replaced.
pub fn fetch_name(url: &str) -> String {
	let path = url.split(['?', '#']).next().unwrap_or_default();
	let path = path.split_once("://").map_or(path, |(_, rest)| rest);
	let last = path
		.split_once('/')
		.map_or("", |(_, p)| p)
		.rsplit('/')
		.next()
		.unwrap_or_default();
	let clean: String = last
		.chars()
		.map(|c| {
			if c.is_ascii_alphanumeric() || "._-".contains(c) {
				c
			} else {
				'_'
			}
		})
		.collect();
	let clean = clean.trim_start_matches(['.', '-']).to_string();
	if clean.is_empty() { "download".into() } else { clean }
}

/// POSIX single quoting.
pub fn sh_quote(s: &str) -> String {
	format!("'{}'", s.replace('\'', r"'\''"))
}

/// `name` as an `outputs` glob matching only itself (the executor's globs take backslash escapes).
pub fn glob_escape(name: &str) -> String {
	name.chars()
		.flat_map(|c| ("*?[]{}\\".contains(c).then_some('\\')).into_iter().chain([c]))
		.collect()
}

/// What `fetch` needs: a curl that knows `--proto` and `--proto-redir` (7.20.2 and later).
pub const FETCH_NEEDS: &str = "tool/curl:version>=7.20.2";

/// The job that downloads `url` on another machine (`on`, else one with [`FETCH_NEEDS`]) and brings the file back
/// into `dir` (an absolute local folder) as `name` (default: from the URL). The URL is taken as it is (no `[]` or
/// `{}` globbing), over HTTP, HTTPS or FTP only, and redirects only to HTTP or HTTPS.
pub fn fetch_request(
	url: &str,
	name: Option<String>,
	dir: &str,
	on: Option<String>,
	keep_remote: bool,
) -> Result<RunRequest> {
	if !url.contains("://") || url.starts_with('-') {
		bail!("{url:?} is not a URL (give the scheme, such as https://)");
	}
	let name = name.unwrap_or_else(|| fetch_name(url));
	if name.contains(['/', '\\']) || name.starts_with('-') || name == "." || name == ".." || name.is_empty() {
		bail!("{name:?} is not a plain file name");
	}
	let argv = [
		"curl",
		"-fL",
		"--globoff",
		"--proto",
		"=http,https,ftp",
		"--proto-redir",
		"=http,https",
		"--retry",
		"3",
		"-o",
		&name,
		url,
	]
	.map(String::from)
	.to_vec();
	Ok(RunRequest {
		root: dir.to_string(),
		cwd: dir.to_string(),
		argv,
		needs: vec![FETCH_NEEDS.into()],
		outputs: vec![glob_escape(&name)],
		label: Some(format!("fetch {name}")),
		return_changed: true,
		on,
		no_inputs: true,
		keep_remote,
		..Default::default()
	})
}

/// The OS `node` runs (`linux`, `macos`, `windows`), as its gossip says; empty when unknown.
pub async fn node_os(c: &mut Client, node: &str) -> Result<String> {
	match c.request(&ApiRequest::Nodes).await? {
		ApiResponse::Nodes { nodes } => Ok(nodes
			.into_iter()
			.find(|n| n.info.name == node)
			.map(|n| n.info.os)
			.unwrap_or_default()),
		other => Err(crate::unexpected(other)),
	}
}

/// The job that copies `path` (absolute on `node`, which runs `os`) into `dest` (an absolute local folder). The
/// path travels in the job's environment (`SC_PULL_PATH`), so no shell or PowerShell parses it.
pub fn pull_request(node: String, os: &str, path: &str, dest: &str) -> Result<RunRequest> {
	// A Windows node copies with PowerShell from a `C:\...` path; every other one with `cp -a` from a `/...` one.
	let windows = os == "windows";
	let drive = |p: &str| p.as_bytes().get(1) == Some(&b':') && p[2..].starts_with(['/', '\\']);
	if !(if windows { drive(path) } else { path.starts_with('/') }) {
		bail!("{path:?} must be an absolute path on {node}");
	}
	let seps: &[char] = if windows { &['/', '\\'] } else { &['/'] };
	let path = path.trim_end_matches(seps);
	let base = path.rsplit(seps).next().unwrap_or_default().to_string();
	if base.is_empty() || base == "." || base == ".." || base.ends_with(':') {
		bail!("{path:?} does not name a file or folder");
	}
	let (argv, shell) = if windows {
		let copy = "Copy-Item -Recurse -LiteralPath $env:SC_PULL_PATH -Destination .";
		let argv = ["powershell", "-NoProfile", "-NonInteractive", "-Command", copy];
		(argv.map(String::from).to_vec(), None)
	} else {
		(vec![], Some(r#"cp -a -- "$SC_PULL_PATH" ./"#.to_string()))
	};
	Ok(RunRequest {
		root: dest.to_string(),
		cwd: dest.to_string(),
		argv,
		shell,
		env: [("SC_PULL_PATH".to_string(), path.to_string())].into(),
		// `*` stops at `/`, so the folder's contents need their own glob.
		outputs: vec![glob_escape(&base), format!("{}/**", glob_escape(&base))],
		return_changed: true,
		on: Some(node),
		no_inputs: true,
		..Default::default()
	})
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn fetch_checks_the_url_and_the_name() {
		assert!(fetch_request("example.com/x", None, "/d", None, false).is_err());
		assert!(fetch_request("-https://x/y", None, "/d", None, false).is_err());
		for bad in ["a/b", "a\\b", "-rf", ".", ".."] {
			assert!(
				fetch_request("https://x/y", Some(bad.into()), "/d", None, false).is_err(),
				"{bad}"
			);
		}
		let r = fetch_request(
			"https://example.com/f/big[1].iso?t=s",
			None,
			"/d",
			Some("server".into()),
			true,
		)
		.unwrap();
		assert_eq!(
			r.argv[r.argv.len() - 2..],
			["big_1_.iso", "https://example.com/f/big[1].iso?t=s"]
		);
		assert_eq!(
			(r.outputs, r.no_inputs, r.keep_remote),
			(vec!["big_1_.iso".to_string()], true, true)
		);
	}

	#[test]
	fn fetch_turns_globbing_off_and_takes_only_web_protocols() {
		use sc_proto::body::Capability;
		use sc_proto::caps::{Requirement, satisfies};
		let r = fetch_request("https://example.com/g[1]/{a,b}", None, "/d", None, false).unwrap();
		let at = |flag: &str| r.argv.iter().position(|a| a == flag).map(|i| r.argv[i + 1].as_str());
		assert!(r.argv.iter().any(|a| a == "--globoff"), "{:?}", r.argv);
		assert_eq!(at("--proto"), Some("=http,https,ftp"));
		assert_eq!(at("--proto-redir"), Some("=http,https"));
		assert_eq!(r.argv.last().unwrap(), "https://example.com/g[1]/{a,b}");
		// `jobs` lists the name: a URL may hold a token.
		assert_eq!(r.label.as_deref(), Some("fetch _a_b_"));
		// Every curl since 7.20.2 knows these flags; placement never picks an older or unversioned one.
		let needs: Vec<Requirement> = r.needs.iter().map(|n| Requirement::parse(n).unwrap()).collect();
		let curl = |v: Option<&str>| Capability {
			id: "tool/curl".into(),
			version: v.map(Into::into),
			..Default::default()
		};
		assert!(satisfies(&[curl(Some("7.55.1"))], &needs) && satisfies(&[curl(Some("8.23.0"))], &needs));
		assert!(!satisfies(&[curl(Some("7.19.7"))], &needs) && !satisfies(&[curl(None)], &needs));
	}

	#[test]
	fn pull_keeps_the_path_out_of_the_command() {
		let r = pull_request("server".into(), "linux", "/srv/it's/", "/d").unwrap();
		assert_eq!(r.shell.as_deref(), Some(r#"cp -a -- "$SC_PULL_PATH" ./"#));
		assert_eq!(r.env["SC_PULL_PATH"], "/srv/it's");
		assert_eq!(r.outputs, ["it's", "it's/**"]);
		// PowerShell also ends a quoted string at U+2018 to U+201B: no path text may reach its command line.
		let path = "C:\\Users\\alice\\a[1]\u{2019}; Start-Process calc; \u{2019}b";
		let r = pull_request("win".into(), "windows", path, "/d").unwrap();
		let cmd = r.argv.last().unwrap();
		assert_eq!(cmd, "Copy-Item -Recurse -LiteralPath $env:SC_PULL_PATH -Destination .");
		assert_eq!(r.env["SC_PULL_PATH"], path);
		let base = "a\\[1\\]\u{2019}; Start-Process calc; \u{2019}b";
		assert_eq!(r.outputs, [base.to_string(), format!("{base}/**")]);
		assert!(pull_request("server".into(), "linux", "relative", "/d").is_err());
		assert!(pull_request("win".into(), "windows", "/srv/x", "/d").is_err());
		assert!(pull_request("server".into(), "linux", "/", "/d").is_err());
	}
}
