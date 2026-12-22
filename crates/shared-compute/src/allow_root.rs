//! `shared-compute allow-root`: what the owner of this machine does so that jobs may use root here. It changes nothing:
//! only a person may allow this, and each step asks for the password or the UAC prompt.

use anyhow::Result;
use sc_config::Paths;
use std::fmt::Write;

/// What the steps depend on.
struct Machine {
	os: &'static str,
	/// As the system's rules name them (`DOMAIN\user` on Windows).
	user: String,
	exe: String,
	config: String,
	/// The daemon's user is root already.
	is_root: bool,
	nixos: bool,
	/// The programs that can give root here, of `sudo` and `doas`.
	has: Vec<&'static str>,
}

pub(crate) fn run(paths: &Paths) -> Result<i32> {
	let path = std::env::var("PATH").unwrap_or_default();
	let has = |p: &str| sc_config::os::which(p, &path).is_some();
	let ask = |prog: &str, args: &[&str]| {
		let o = std::process::Command::new(prog).args(args).output().ok()?;
		Some(String::from_utf8_lossy(&o.stdout).trim().to_string()).filter(|s| !s.is_empty())
	};
	let (prog, args): (_, &[&str]) = if cfg!(windows) {
		("whoami", &[])
	} else {
		("id", &["-un"])
	};
	let m = Machine {
		os: std::env::consts::OS,
		user: ask(prog, args).unwrap_or_else(|| "USER".into()),
		exe: std::env::current_exe()?.display().to_string(),
		config: paths.config_file().display().to_string(),
		is_root: cfg!(unix) && ask("id", &["-u"]).as_deref() == Some("0"),
		nixos: std::path::Path::new("/etc/NIXOS").exists(),
		has: ["sudo", "doas"].into_iter().filter(|p| has(p)).collect(),
	};
	print!("{}", steps(&m));
	Ok(0)
}

fn steps(m: &Machine) -> String {
	let user = &m.user;
	let (allow, undo) = if m.os == "windows" {
		let q = |s: &str| s.replace('\'', "''");
		(
			format!(
				"In a PowerShell window that runs as administrator, paste:\n\n\
				 $a = New-ScheduledTaskAction -Execute conhost.exe -Argument '--headless \"{}\" as-admin --serve \"$(Arg0)\"'\n\
				 $p = New-ScheduledTaskPrincipal -UserId '{}' -LogonType Interactive -RunLevel Highest\n\
				 $s = New-ScheduledTaskSettingsSet -AllowStartIfOnBatteries -DontStopIfGoingOnBatteries \
				 -MultipleInstances Parallel -ExecutionTimeLimit ([TimeSpan]::Zero)\n\
				 Unregister-ScheduledTask -TaskName {task} -Confirm:$false -ErrorAction SilentlyContinue\n\
				 Register-ScheduledTask -TaskName {task} -Action $a -Principal $p -Settings $s\n\n   \
				 {user} must be an administrator of this machine. Do not run the daemon itself as administrator: your \
				 programs could not reach it.",
				q(&m.exe),
				q(user),
				task = sc_caps::ROOT_TASK
			),
			format!(
				"Unregister-ScheduledTask -TaskName {} -Confirm:$false",
				sc_caps::ROOT_TASK
			),
		)
	} else if m.is_root {
		(
			"Nothing: this user is root already, so every job is too.".into(),
			"none".into(),
		)
	} else if m.nixos {
		(
			format!(
				"Add this to the system configuration and rebuild:\n\n\
				 security.sudo.extraRules = [ {{ users = [ \"{user}\" ]; commands = [ {{ command = \"ALL\"; options = [ \
				 \"NOPASSWD\" ]; }} ]; }} ];"
			),
			"remove that line and rebuild".into(),
		)
	} else if m.has.first() == Some(&"doas") {
		(
			format!(
				"As root, add this line to /etc/doas.conf (where /etc/doas.d exists, to a new file there that ends in \
				 .conf):\n\npermit nopass {user} as root"
			),
			"remove that line".into(),
		)
	} else {
		let first = if m.has.is_empty() {
			"Install sudo or doas. For sudo:"
		} else {
			"Run this:"
		};
		(
			format!(
				"{first}\n\nsudo visudo -f /etc/sudoers.d/shared-compute\n\n   and add this line:\n\n\
				 {user} ALL=(root) NOPASSWD: ALL"
			),
			"sudo rm /etc/sudoers.d/shared-compute".into(),
		)
	};
	let mut out = String::from("Jobs on this machine may use root once you, its owner, do this:\n\n");
	let _ = write!(
		out,
		"1. {allow}\n\n\
		 2. Under [jobs] in {}, set:\n\nroot = true\n\n\
		 3. Run:\n\nshared-compute daemon --reload\n\n\
		 Then `shared-compute caps` lists root/METHOD, with what agents type before a command.\n\n\
		 The rule holds for every program that runs as you, not only for jobs. ",
		m.config
	);
	out += match (m.os, m.is_root) {
		(_, true) => "Sandboxed jobs (`sandbox = true` for a peer) are not root.\n",
		("windows", _) => "Any of them can then start a command as administrator without a prompt.\n",
		_ => {
			"To allow less, name programs with their full path in place of ALL (sudo) or add `cmd NAME` (doas). A \
			 package manager is still as good as root, since packages run scripts as root.\n"
		}
	};
	let _ = writeln!(out, "Undo: {undo}");
	out
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn every_system_gets_its_own_steps() {
		let m = |os, has: &[&'static str]| Machine {
			os,
			user: "alice".into(),
			exe: "/x/shared-compute".into(),
			config: "/x/config.toml".into(),
			is_root: false,
			nixos: false,
			has: has.to_vec(),
		};
		for os in ["linux", "macos"] {
			let s = steps(&m(os, &["sudo", "doas"]));
			assert!(
				s.contains("\nalice ALL=(root) NOPASSWD: ALL\n") && !s.contains("doas.conf"),
				"{s}"
			);
		}
		assert!(steps(&m("linux", &["doas"])).contains("\npermit nopass alice as root\n"));
		assert!(steps(&m("linux", &[])).contains("Install sudo or doas"));
		let nixos = Machine {
			nixos: true,
			..m("linux", &["sudo"])
		};
		assert!(steps(&nixos).contains("security.sudo.extraRules"));
		let root = Machine {
			is_root: true,
			..m("linux", &[])
		};
		assert!(steps(&root).contains("root already"));
		let win = Machine {
			user: "PC\\o'hara".into(),
			exe: "C:\\Users\\o'hara\\shared-compute.exe".into(),
			..m("windows", &[])
		};
		let s = steps(&win);
		assert!(
			s.contains("-UserId 'PC\\o''hara'") && s.contains("o''hara\\shared-compute.exe\" as-admin"),
			"{s}"
		);
		assert!(s.contains("--serve \"$(Arg0)\"'"), "{s}");
		for s in [s, steps(&root)] {
			assert!(
				s.contains("root = true") && s.contains("daemon --reload") && s.contains("Undo: "),
				"{s}"
			);
		}
	}
}
