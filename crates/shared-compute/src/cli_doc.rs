//! The CLI reference in docs/DESIGN.md names every command and long flag the binary has.

use crate::Cli;
use clap::CommandFactory;

#[test]
fn design_cli_names_every_command_and_flag() {
	let design = include_str!("../../../docs/DESIGN.md");
	let cli = &design[design.find("\n## CLI\n").expect("DESIGN.md has a CLI section")..];
	let cli = &cli[..cli[1..].find("\n## ").map_or(cli.len(), |i| i + 1)];
	let mut missing = Vec::new();
	let mut stack = vec![(String::new(), Cli::command())];
	while let Some((path, cmd)) = stack.pop() {
		for long in cmd.get_arguments().filter_map(|a| a.get_long()) {
			if !cli.contains(&format!("--{long}")) {
				missing.push(format!("{path} --{long}"));
			}
		}
		for sub in cmd.get_subcommands() {
			let path = format!("{path} {}", sub.get_name());
			if !cli.contains(&format!(" {}", sub.get_name())) {
				missing.push(path.clone());
			}
			stack.push((path, sub.clone()));
		}
	}
	assert!(
		missing.is_empty(),
		"docs/DESIGN.md, section CLI, does not name: {missing:?}"
	);
}
