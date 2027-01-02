//! `shared-compute`: the CLI, and the `daemon`, `link`, `mcp` and `hook` entry points.

use anyhow::{Context, Result, anyhow, bail};
use clap::{Args, Parser, Subcommand};
use sc_config::{ALL_GRANTS, Config, DialSpec, Grant, Paths, PeerConfig, Permission};
use sc_mcp::{connect, unexpected};
use sc_proto::api::{ApiRequest, ApiResponse, PRIORITY_MAX};
use sc_proto::{ChatTarget, Notice, SessionAddr};
use std::path::{Path, PathBuf};

mod agents;
mod allow_root;
#[cfg(windows)]
mod as_admin;
#[cfg(test)]
mod cli_doc;
mod cmds;
mod guard;
mod jobs;
mod notes;
mod out;
mod settings;
mod team;
mod workspace;

/// Mesh of machines for coding agents: messages between sessions, jobs where the environment fits, files, notices.
#[derive(Debug, Parser)]
#[command(name = "shared-compute", version, about, max_term_width = 120)]
struct Cli {
	/// Print JSON instead of text (read commands).
	#[arg(long, global = true)]
	json: bool,
	#[command(subcommand)]
	cmd: Cmd,
}

#[derive(Debug, Subcommand)]
enum Cmd {
	/// Create this node's identity and config; print its join line.
	Init {
		/// Node name (lowercase kebab-case); default: the host name.
		#[arg(long)]
		name: Option<String>,
	},
	/// Print `shared-compute peer add NAME KEY` for this node, to paste on another one.
	JoinLine,
	/// Edit and inspect the peer table.
	#[command(subcommand)]
	Peer(PeerCmd),
	/// Print a code that lets other machines join a group here, and wait for them.
	Invite {
		/// Group the joiners go into here (made with safe defaults when the config has none); each joiner picks
		/// its own group for this node.
		#[arg(long, default_value = "team")]
		group: String,
		/// How long the code works: 90s, 10m, 2h (plain numbers are seconds).
		#[arg(long, default_value = "10m", value_parser = parse_duration)]
		ttl: u64,
		/// How many machines may join with it (1 to 32).
		#[arg(long, default_value_t = 1, value_parser = clap::value_parser!(u32).range(1..=32))]
		uses: u32,
		/// Open a TCP listener first (ADDR; default: port 7810 of this machine's private addresses, 10.x,
		/// 172.16-31.x, 192.168.x and fc00::/7, on every network it joins), and keep it in `[listen]`.
		#[arg(long, value_name = "ADDR", num_args = 0..=1, default_missing_value = "")]
		listen: Option<String>,
		/// Let machines on other networks join: wait at this hub (somebody runs `shared-compute hub` there), and
		/// keep it in `[hub]`.
		#[arg(long, value_name = "HOST[:PORT]")]
		hub: Option<String>,
		/// Do not advertise the invite on the local network: joiners then need `join --at HOST:PORT`.
		#[arg(long)]
		no_mdns: bool,
	},
	/// Join a group with a code from `invite` (sets this machine up first when it has no config).
	Join {
		/// The code, such as 7-crystal-orbit or 48213-crystal-orbit-maple@hub.example.org.
		code: String,
		/// The inviter's listener, when it cannot be found on the local network.
		#[arg(long, value_name = "HOST:PORT")]
		at: Option<String>,
		/// Name for a new node (default: the host name).
		#[arg(long)]
		name: Option<String>,
		/// Group the inviter goes into here; an existing group only this way (default: a new group named after the
		/// inviter).
		#[arg(long)]
		group: Option<String>,
	},
	/// Run a hub: one address on the internet where nodes on different networks meet. It joins their connections and
	/// can read nothing. It needs no config and runs until Ctrl-C.
	Hub {
		/// Where to listen (repeatable).
		#[arg(long, value_name = "ADDR", default_value = "0.0.0.0:7811")]
		listen: Vec<std::net::SocketAddr>,
		/// Let only this node wait here (its id at this hub, which it is told when it is refused; repeatable).
		#[arg(long, value_name = "ID")]
		allow: Vec<String>,
		/// Mbit/s for all connections together.
		#[arg(long, value_name = "N", default_value_t = 100, value_parser = clap::value_parser!(u32).range(1..=100_000))]
		mbit: u32,
	},
	/// Groups of peers that see only each other and this node.
	#[command(subcommand)]
	Group(GroupCmd),
	/// This node's settable keys: caps, intervals, switches and folder lists (peers and rights are not among them).
	#[command(subcommand)]
	Config(settings::ConfigCmd),
	/// This node: links, peers that are down and why, jobs, outbox, listeners, open invites.
	Status,
	/// Every known node.
	Nodes {
		/// Only the members of this group here.
		#[arg(long, value_name = "NAME")]
		group: Option<String>,
	},
	/// What each node offers (only capabilities matching NEEDS, when given).
	Caps {
		/// Requirements such as gpu/nvidia or tool/python3:version>=3.12.
		needs: Vec<String>,
	},
	/// Where a job with these needs would run, and why other nodes are out.
	Where {
		/// Only the members of this group.
		#[arg(long, value_name = "NAME")]
		group: Option<String>,
		/// CPUs the job would ask for (`run --cpus`).
		#[arg(long, value_name = "N", value_parser = clap::value_parser!(u32).range(1..))]
		cpus: Option<u32>,
		/// GPUs the job would ask for (`run --gpus`).
		#[arg(long, value_name = "N", value_parser = clap::value_parser!(u32).range(1..))]
		gpus: Option<u32>,
		/// Requirements.
		#[arg(required_unless_present_any = ["cpus", "gpus"])]
		needs: Vec<String>,
	},
	/// Take no new jobs here, this machine's own agents' too; running ones go on. Ends with --off or a daemon restart.
	Drain {
		/// Take new jobs again.
		#[arg(long)]
		off: bool,
		/// Return when no job is left here, or after SECS (exit 1).
		#[arg(long, value_name = "SECS", conflicts_with = "off")]
		wait: Option<u64>,
	},
	/// Live agent sessions (this node, or every node with --all).
	Sessions {
		/// Every node.
		#[arg(long)]
		all: bool,
		/// Only the sessions of this group's members.
		#[arg(long, value_name = "NAME")]
		group: Option<String>,
	},
	/// What jobs used: those that ran here, by who asked, and those asked for here, by who ran them.
	Usage {
		/// One row for each: session, node, group, command or day.
		#[arg(long, value_name = "WHAT", default_value = "node", value_parser = parse_by)]
		by: sc_proto::usage::UsageBy,
		/// Only what ended in the last DUR: 90m, 12h, 7d.
		#[arg(long, value_name = "DUR", default_value = "7d", value_parser = parse_duration)]
		since: u64,
		/// The reports of the other own machines that are online too.
		#[arg(long)]
		all: bool,
	},
	/// The agent session this command runs in.
	Whoami,
	/// Send a message: TARGET TEXT, or --reply ID TEXT.
	Send(SendArgs),
	/// Messages for this session.
	Inbox {
		/// Mark them read.
		#[arg(long)]
		ack: bool,
		/// Wait up to SECS for a message when there is none.
		#[arg(long, value_name = "SECS")]
		wait: Option<u64>,
		/// Read this session's inbox instead (AGENT:ID[@NODE]).
		#[arg(long, value_name = "ADDR")]
		session: Option<String>,
	},
	/// Run a command on the best node for its needs, files synced both ways.
	Run(RunArgs),
	/// Start a coding agent headless in NODE's home folder, every tool allowed, and print its answer.
	Agent {
		/// Node to run it on (default: where placement puts a job).
		#[arg(long, value_name = "NODE")]
		on: Option<String>,
		/// claude, codex, copilot, cursor, antigravity (agy) or vibe.
		#[arg(long, value_name = "NAME", default_value = "claude")]
		agent: String,
		/// Hard time limit.
		#[arg(long, value_name = "SECS", default_value_t = sc_agents::AGENT_TIMEOUT_S)]
		timeout: u64,
		/// Print the answer of an agent on a group's node as it is, escape sequences included.
		#[arg(long)]
		raw: bool,
		/// What to ask; several words are joined with spaces.
		#[arg(required = true, trailing_var_arg = true, value_name = "PROMPT")]
		prompt: Vec<String>,
	},
	/// Download a URL on another node and bring the file here (or keep it there).
	Fetch {
		/// http(s) or ftp URL.
		url: String,
		/// Download on this node.
		#[arg(long, value_name = "NODE")]
		on: Option<String>,
		/// Keep the file there as a stashed item.
		#[arg(long)]
		keep_remote: bool,
		/// File name (default: the URL's last path segment).
		#[arg(short = 'o', value_name = "NAME")]
		output: Option<String>,
		/// Allow landing in a hidden folder of the home folder or shared-compute's own; you confirm at a terminal.
		#[arg(long)]
		hidden: bool,
	},
	/// Send files into NODE's received folder.
	Push {
		/// Node.
		node: String,
		/// Files or folders.
		#[arg(required = true)]
		paths: Vec<PathBuf>,
		/// Allow sending from a hidden folder of the home folder or shared-compute's own; you confirm at a terminal.
		#[arg(long)]
		hidden: bool,
	},
	/// Copy a file or folder from NODE (a job there: needs the `jobs` permission).
	Pull {
		/// Node.
		node: String,
		/// Absolute path on that node.
		path: String,
		/// Local folder (default: the current one).
		dest: Option<PathBuf>,
		/// Allow landing in a hidden folder of the home folder or shared-compute's own; you confirm at a terminal.
		#[arg(long)]
		hidden: bool,
	},
	/// Recent and running jobs; the output and the end of detached ones.
	#[command(args_conflicts_with_subcommands = true)]
	Jobs {
		/// What to do (default: list them).
		#[command(subcommand)]
		cmd: Option<JobsCmd>,
	},
	/// Stop a job, or every job of an array.
	Cancel {
		/// Job or array id, or a unique prefix.
		job: String,
	},
	/// Lend storage: move files to a node with free disk and back.
	#[command(subcommand)]
	Stash(StashCmd),
	/// Short facts agents save for a project or the whole mesh; every own machine that takes notes keeps a copy.
	#[command(subcommand)]
	Note(notes::NoteCmd),
	/// This project's folder on other own machines: how it differs, and passes that bring both in step.
	#[command(subcommand)]
	Workspace(workspace::WorkspaceCmd),
	/// Carry local TCP connections to TARGET on NODE until Ctrl-C.
	Forward {
		/// Node at the far end.
		node: String,
		/// host:port as seen from that node.
		target: String,
		/// Local host:port (default: 127.0.0.1 and the target's port).
		#[arg(long, value_name = "ADDR")]
		listen: Option<String>,
	},
	/// Show a notice where the person is.
	Notify(NotifyArgs),
	/// Every node's presence and where a notice would go.
	Presence {
		/// Print only the active node: `here`, its name, or nothing; exit 1 when the daemon is not running.
		#[arg(long)]
		active: bool,
	},
	/// Hand agent sessions over to another own machine, or one to a successor here.
	#[command(subcommand)]
	Handoff(HandoffCmd),
	/// Recent messages sent or delivered here.
	Traffic {
		/// Only the last SECS seconds.
		#[arg(long, value_name = "SECS")]
		since: Option<u64>,
	},
	/// Print the hook and MCP config for installed agents (or the named ones); `--write` merges it into their files.
	Integrate {
		/// Agent names (claude, codex, copilot, cursor, vibe, antigravity).
		agents: Vec<String>,
		/// Merge the entries into the named agents' files (a backup of each changed file is kept).
		#[arg(long, conflicts_with = "dry_run")]
		write: bool,
		/// Show the changes `--write` would make, as a diff; write nothing.
		#[arg(long)]
		dry_run: bool,
		/// Also register the optional finish notice (with `notify.on_agent_finish`).
		#[arg(long)]
		finish_notice: bool,
	},
	/// Print the agent skill, or install it into a skills folder.
	Skill {
		/// Write DIR/shared-compute/SKILL.md; without DIR, list where the installed agents read skills.
		#[arg(long, value_name = "DIR", num_args = 0..=1)]
		install: Option<Option<PathBuf>>,
		/// Replace a SKILL.md that holds another text.
		#[arg(long, requires = "install")]
		force: bool,
	},
	/// Check config, keys, daemon, links, probes, presence and agent hooks.
	Doctor,
	/// Print what you, the owner of this machine, do to let jobs use root (administrator) here; change nothing.
	AllowRoot,
	/// Run a command as an administrator without a UAC prompt, once the owner did what `allow-root` says.
	#[cfg(windows)]
	AsAdmin {
		/// Internal: the elevated side, started by the scheduled task.
		#[arg(long, hide = true, conflicts_with = "command")]
		serve: Option<PathBuf>,
		/// The command.
		#[arg(trailing_var_arg = true, allow_hyphen_values = true)]
		command: Vec<String>,
	},
	/// Run the node daemon.
	Daemon {
		/// Stay attached (default).
		#[arg(long, conflicts_with = "detach")]
		foreground: bool,
		/// Start in the background and return.
		#[arg(long)]
		detach: bool,
		/// Internal: started by `--detach`, move into a new session and process group before serving.
		#[arg(long, hide = true, conflicts_with_all = ["detach", "stop"])]
		detached: bool,
		/// Stop the running daemon (it closes its links cleanly; running jobs are stopped).
		#[arg(long, conflicts_with_all = ["foreground", "detach"])]
		stop: bool,
		/// Stop the running daemon as --stop does, then start a new one in the background (after an update).
		#[arg(long, conflicts_with_all = ["foreground", "detach", "stop"])]
		restart: bool,
		/// Tell the running daemon to re-read config.toml without stopping running jobs; on an error it keeps its
		/// previous config (`status` names what needs `--restart`).
		#[arg(long, conflicts_with_all = ["foreground", "detach", "stop", "restart"])]
		reload: bool,
	},
	/// Bridge stdin/stdout to the local daemon as a mesh link (the far end of a dial command).
	Link {
		/// The name of the node dialing in.
		#[arg(long = "from", value_name = "NAME")]
		from: String,
	},
	/// Serve MCP over stdio.
	Mcp,
	/// Agent hook entry point: reads the hook JSON on stdin; never fails the agent.
	Hook {
		/// Agent adapter name.
		agent: String,
		/// Hook event name. `EVENT+wait` runs the native wake waiter of the agent's background hook: it exits 2 with
		/// the messages when the session is woken.
		event: String,
	},
}

#[derive(Debug, Subcommand)]
enum HandoffCmd {
	/// Open every live session here on the best own machine now (`[handoff]`). A Claude Code session here ends with its
	/// turn once its successor works.
	Now {
		/// Leave the old sessions open.
		#[arg(long)]
		keep: bool,
	},
	/// Hand one session over to NODE, or with this machine's own name to a fresh successor here. It ends with its turn
	/// once the successor works.
	To(HandoffTo),
	/// Leave a session open that was to end after its handover.
	Keep {
		/// The session (AGENT:ID); default: the one this command runs in.
		#[arg(long, value_name = "AGENT:ID")]
		session: Option<String>,
	},
}

#[derive(Debug, clap::Args)]
struct HandoffTo {
	/// An own machine with `[handoff] enabled`, or this one.
	node: String,
	/// The session to hand over (AGENT:ID); default: the one this command runs in.
	#[arg(long, value_name = "AGENT:ID")]
	session: Option<String>,
	/// What the successor must know: the task in the user's words, the state, decisions, next steps, traps.
	#[arg(long, value_name = "TEXT", conflicts_with = "brief_file")]
	brief: Option<String>,
	/// Read the brief from FILE (`-`: stdin).
	#[arg(long, value_name = "FILE")]
	brief_file: Option<PathBuf>,
	/// Agent to open; default: the session's own.
	#[arg(long, value_name = "NAME")]
	agent: Option<String>,
	/// Model the successor starts with, as its agent names it; default: the one this session runs on where that is
	/// known (Claude Code, Codex), else that machine's default.
	#[arg(long, value_name = "NAME")]
	model: Option<String>,
	/// Stop after SECS without a sign of life of the target; default: `[handoff] wait_s`.
	#[arg(long, value_name = "SECS", value_parser = clap::value_parser!(u64).range(
		sc_config::HANDOFF_WAIT_S.0..=sc_config::HANDOFF_WAIT_S.1
	))]
	wait: Option<u64>,
	/// Start a new conversation from the record and the brief instead of resuming.
	#[arg(long)]
	fresh: bool,
	/// Run no workspace pass first: the uncommitted work goes as a patch beside the record.
	#[arg(long)]
	no_sync: bool,
	/// Leave this session open after the handover.
	#[arg(long)]
	keep: bool,
}

#[derive(Debug, Subcommand)]
enum PeerCmd {
	/// Add or replace a peer.
	Add(Box<PeerAddArgs>),
	/// Change what a peer may do here: +RIGHT adds a right, -RIGHT removes one.
	Allow {
		/// Peer name.
		name: String,
		/// +RIGHT or -RIGHT, with RIGHT one of message, jobs, introduce, store, tunnel, notes, workspace.
		#[arg(required = true, allow_hyphen_values = true, value_name = "+RIGHT|-RIGHT")]
		changes: Vec<String>,
	},
	/// Remove a peer.
	Rm {
		/// Peer name.
		name: String,
	},
	/// List peers from the config.
	Ls,
	/// Dial a peer again after an authentication failure stopped it.
	Retry {
		/// Peer name.
		name: String,
	},
}

#[derive(Debug, Subcommand)]
enum GroupCmd {
	/// Groups with their rights, limits and member count.
	Ls,
	/// One group: rights, limits, running jobs, and each member (who introduced it, online, linked, hops).
	Show {
		/// Group name.
		name: String,
	},
	/// Make a group with the safe defaults (message and introduce, sandboxed jobs), changed by the options.
	Create {
		/// Group name (lowercase kebab-case).
		name: String,
		#[command(flatten)]
		opts: team::GroupOpts,
	},
	/// Change the keys given, and nothing else.
	Set {
		/// Group name.
		name: String,
		#[command(flatten)]
		opts: team::GroupOpts,
	},
	/// Remove one peer of the group (its key goes with its entry, and the nodes it introduced are forgotten).
	Kick {
		/// Group name.
		name: String,
		/// The peer.
		peer: String,
	},
	/// Remove a group and every peer in it (their keys go with their entries).
	Leave {
		/// Group name.
		name: String,
	},
}

#[derive(Debug, Args)]
struct PeerAddArgs {
	/// Its node name.
	name: String,
	/// Its key (`mldsa87-ed448:...`).
	key: String,
	/// What it may do here: message, jobs, introduce, store, tunnel, notes (comma-separated; default message, or
	/// the group's rights with --group, which this may only narrow; notes only without --group).
	#[arg(long, value_delimiter = ',')]
	allow: Vec<String>,
	/// What this node may send to it: jobs, store, notify (comma-separated; default all three, or the group's with
	/// --group; `none` for nothing).
	#[arg(long, value_delimiter = ',')]
	send: Vec<String>,
	/// Put it in this `[[group]]`: it sees only that group and this node.
	#[arg(long, value_name = "NAME")]
	group: Option<String>,
	#[command(flatten)]
	dial: DialArgs,
	/// Command that wakes it when a job needs it while it is offline.
	#[arg(long, value_name = "CMD")]
	wake: Option<String>,
	/// Address its connections come from (repeatable).
	#[arg(long = "addr", value_name = "IP")]
	addrs: Vec<String>,
	/// Run its jobs in the sandbox, whatever they ask for.
	#[arg(long)]
	sandbox: bool,
}

#[derive(Debug, Args)]
#[group(multiple = false)]
struct DialArgs {
	/// Dial it with this command (usually `ssh ... shared-compute link --from {self}`).
	#[arg(long, value_name = "CMD")]
	ssh: Option<String>,
	/// Dial it with any local command whose stdin/stdout is the link.
	#[arg(long, value_name = "CMD")]
	exec: Option<String>,
	/// Dial host:port directly (only inside a private network).
	#[arg(long, value_name = "ADDR")]
	tcp: Option<String>,
	/// Dial a unix socket.
	#[arg(long, value_name = "PATH")]
	unix: Option<String>,
	/// Meet it at a hub where it waits (`shared-compute status` there shows the address).
	#[arg(long, value_name = "HOST:PORT/ID", value_parser = hub_addr)]
	hub: Option<String>,
}

fn hub_addr(s: &str) -> Result<String> {
	Ok(s.parse::<sc_transport::hub::HubAddr>()?.to_string())
}

#[derive(Debug, Args)]
#[command(
	after_help = "Examples:\n  shared-compute send claude@server \"The build is green.\"\n  \
	shared-compute send --reply ID \"Done.\"\n  \
	shared-compute send @laptop \"The log is attached.\" --attach build.log"
)]
struct SendArgs {
	/// Answer this message: its sender is the target, and every word is text.
	#[arg(long, value_name = "ID")]
	reply: Option<String>,
	/// Files to send with it.
	#[arg(long, value_name = "FILE", num_args = 1..)]
	attach: Vec<PathBuf>,
	/// TARGET TEXT... (TARGET: AGENT:ID@NODE, AGENT@NODE, @NODE, AGENT, all, @group:NAME, AGENT@group:NAME), or
	/// TEXT... with --reply.
	words: Vec<String>,
}

#[derive(Debug, Args)]
struct RunArgs {
	/// Requirement (repeatable).
	#[arg(long = "needs", value_name = "CAP")]
	needs: Vec<String>,
	/// Run on this node only.
	#[arg(long, value_name = "NODE")]
	on: Option<String>,
	/// Run only on a member of this group.
	#[arg(long, value_name = "NAME")]
	group: Option<String>,
	/// Memory the job needs (16G, 512M, plain numbers are MB).
	#[arg(long, value_name = "SIZE", value_parser = parse_size)]
	mem: Option<u64>,
	/// CPUs the job needs (default: the node's jobs.cpus_per_job; at most its jobs.max_cpus_per_job).
	#[arg(long, value_name = "N", value_parser = clap::value_parser!(u32).range(1..))]
	cpus: Option<u32>,
	/// GPUs of one model the job needs for itself alone; it sees no other.
	#[arg(long, value_name = "N", value_parser = clap::value_parser!(u32).range(1..))]
	gpus: Option<u32>,
	/// Run next to other --shared jobs of the same files, in one copy of them; implies --no-return, --out still
	/// brings files back.
	#[arg(long)]
	shared: bool,
	/// Disk the job needs beyond its inputs.
	#[arg(long, value_name = "SIZE", value_parser = parse_size)]
	disk: Option<u64>,
	/// Also bring back files matching GLOB: new, hidden or ignored ones (repeatable).
	#[arg(long = "out", value_name = "GLOB")]
	outputs: Vec<String>,
	/// Do not bring back changed files (with --no-inputs, the files the job left); --out still does.
	#[arg(long)]
	no_return: bool,
	/// Run in an empty folder, nothing synced in.
	#[arg(long)]
	no_inputs: bool,
	/// Keep the results there as a stashed item.
	#[arg(long)]
	keep_remote: bool,
	/// Wait up to SECS for a free slot.
	#[arg(long, value_name = "SECS")]
	queue: Option<u64>,
	/// Hard time limit.
	#[arg(long, value_name = "SECS")]
	timeout: Option<u64>,
	/// CMD always gives the same from the same files: use the result of the same job when it ended with 0 at most
	/// MAX_AGE ago (30m, 2h, 30d; default 7d), follow it while it runs, and keep the result of this one. Files that
	/// ignore rules leave out do not count.
	#[arg(long, value_name = "MAX_AGE", num_args = 0..=1, require_equals = true, default_missing_value = "7d",
		value_parser = parse_duration, conflicts_with = "keep_remote")]
	cache: Option<u64>,
	/// Only show where it would run.
	#[arg(long)]
	dry_run: bool,
	/// Hand the job to the daemon and print its id: it goes on without this command, and across restarts.
	#[arg(long)]
	detach: bool,
	/// Run it again at most N times when its machine or a transfer was lost; the command must bear running twice.
	#[arg(long, value_name = "N", requires = "detach")]
	retries: Option<u32>,
	/// Give the command a folder, SC_CHECKPOINT, that its next run finds as it was, on whichever machine, and SC_RUN,
	/// the number of its run; one retry when --retries is not given.
	#[arg(long, requires = "detach", conflicts_with = "cache")]
	checkpoint: bool,
	/// Begin with the checkpoint of detached job ID, which did not exit with 0; implies --checkpoint.
	#[arg(long, value_name = "ID", requires = "detach", conflicts_with_all = ["array", "each", "machines", "cache"])]
	checkpoint_from: Option<String>,
	/// With a retry left, run it again elsewhere when its machine was silent for DUR: 90s, 10m, 2h (0: at once;
	/// default: jobs.lost_after_s).
	#[arg(long, value_name = "DUR", requires = "detach", value_parser = parse_duration_or_0)]
	lost_after: Option<u64>,
	/// Start it once detached job or array ID ended with 0 (repeatable); when that ends otherwise, this one failed.
	#[arg(long, value_name = "ID", requires = "detach")]
	after: Vec<String>,
	/// No message to this agent session at the end.
	#[arg(long, requires = "detach")]
	quiet: bool,
	/// Run it N times: `{}` in CMD and --out, and SC_ITEM, are 0 to N-1. Files come back only with --out.
	#[arg(long, value_name = "N", requires = "detach", conflicts_with = "each",
		value_parser = clap::value_parser!(u32).range(1..=sc_proto::api::ARRAY_MAX as i64))]
	array: Option<u32>,
	/// Run it on N of the user's own machines at once, as one job that starts on all together: SC_RANK says which,
	/// SC_MASTER_ADDR and SC_MASTER_PORT reach rank 0. `all`: every machine that fits now. Files come back only with
	/// --out, where `{}` is the rank, as in CMD.
	#[arg(long, value_name = "N|all", requires = "detach", value_parser = parse_machines,
		conflicts_with_all = ["array", "each", "parallel", "cache", "on", "group"])]
	machines: Option<u32>,
	/// Run it once for each line of FILE (`-`: stdin), as --array does; empty lines are left out. A file with NUL
	/// bytes holds one item before each.
	#[arg(long, value_name = "FILE", requires = "detach")]
	each: Option<PathBuf>,
	/// Most jobs of the array at once (default: as many as the machines take).
	#[arg(long, value_name = "N", requires = "detach", default_value_t = 0)]
	parallel: u32,
	/// Start it before this machine's waiting detached jobs with a lower one (-100 to 100); equal ones take turns by
	/// session.
	#[arg(long, value_name = "N", requires = "detach", default_value_t = 0, allow_negative_numbers = true,
		value_parser = clap::value_parser!(i32).range(-PRIORITY_MAX as i64..=PRIORITY_MAX as i64))]
	priority: i32,
	/// Print the output of a job on a group's node as it is, escape sequences included.
	#[arg(long)]
	raw: bool,
	/// Allow a root in a hidden folder of the home folder or shared-compute's own; you confirm at a terminal.
	#[arg(long)]
	hidden: bool,
	/// The command: several words run directly, one word with spaces runs with sh -c.
	#[arg(required = true, trailing_var_arg = true, value_name = "CMD")]
	cmd: Vec<String>,
}

#[derive(Debug, Subcommand)]
enum JobsCmd {
	/// Print the output of a detached job; of an array, that of each job that ran.
	Log {
		/// Job or array id, or a unique prefix.
		job: String,
		/// Go on until the job ends.
		#[arg(long)]
		follow: bool,
		/// Only the job of an array with this item, or the one with this rank of a job on several machines.
		#[arg(long)]
		item: Option<String>,
	},
	/// Wait until detached jobs or arrays ended. Exits with the code of the first one that failed (125: not by its
	/// command), 124 at the time limit, else 0.
	Wait {
		/// Job or array ids, or unique prefixes.
		#[arg(required = true, value_name = "JOB")]
		jobs: Vec<String>,
		/// Give up after SECS.
		#[arg(long, value_name = "SECS")]
		timeout: Option<u64>,
	},
	/// Change a job that did not end, at once and for good, and print what holds now.
	#[command(group = clap::ArgGroup::new("change").required(true).multiple(true))]
	Set(JobSetArgs),
	/// Print the items of an array, one to a line, for `run --each -`.
	Items {
		/// Array id, or a unique prefix.
		job: String,
		/// Only those that ended, and not with 0.
		#[arg(long)]
		failed: bool,
	},
	/// List the results that `run --cache` kept here.
	Cache {
		#[command(subcommand)]
		cmd: Option<JobsCacheCmd>,
	},
}

#[derive(Debug, Subcommand)]
enum JobsCacheCmd {
	/// Remove them all, or that of one job.
	Clear {
		/// Id of the job that made it, or its start.
		job: Option<String>,
	},
}

#[derive(Debug, Args)]
struct JobSetArgs {
	/// Job or array id, or a unique prefix. Of a job that is not detached only the time limit changes.
	job: String,
	/// Run it again at most N times when its machine or a transfer was lost.
	#[arg(long, value_name = "N", group = "change")]
	retries: Option<u32>,
	/// With a retry left, run it again elsewhere when its machine was silent for DUR: 90s, 10m, 2h (0: at once).
	#[arg(long, value_name = "DUR", group = "change", value_parser = parse_duration_or_0)]
	lost_after: Option<u64>,
	/// Most jobs of the array at once (0: as many as the machines take); what runs goes on.
	#[arg(long, value_name = "N", group = "change")]
	parallel: Option<u32>,
	/// Start it before this machine's waiting detached jobs with a lower one (-100 to 100).
	#[arg(long, value_name = "N", group = "change", allow_negative_numbers = true,
		value_parser = clap::value_parser!(i32).range(-PRIORITY_MAX as i64..=PRIORITY_MAX as i64))]
	priority: Option<i32>,
	/// Time limit from the start of the command: 90s, 10m, 2h (0: the machine's own).
	#[arg(long, value_name = "DUR", group = "change", value_parser = parse_duration_or_0)]
	timeout: Option<u64>,
	/// Message this agent session at the end (outside of one: the session that started the job).
	#[arg(long, group = "change", conflicts_with = "quiet")]
	tell: bool,
	/// No message at the end.
	#[arg(long, group = "change")]
	quiet: bool,
}

#[derive(Debug, Args)]
struct NotifyArgs {
	/// One line.
	title: String,
	/// A few lines.
	body: Option<String>,
	/// What it is about.
	#[arg(long, default_value = "notice")]
	topic: String,
	/// low, normal or critical.
	#[arg(long, default_value = "normal", value_parser = ["low", "normal", "critical"])]
	urgency: String,
	/// Icon name, a hint for the notifier.
	#[arg(long, default_value = "")]
	icon: String,
	/// Folder it is about (default: the current one).
	#[arg(long, value_name = "DIR")]
	cwd: Option<PathBuf>,
	/// active (default), all, or a node name.
	#[arg(long)]
	route: Option<String>,
	/// What clicking it opens, passed on as SC_ACTION (`tmux:SESSION:WINDOW.PANE` for an agent's tmux pane).
	#[arg(long, default_value = "")]
	action: String,
}

#[derive(Debug, Subcommand)]
enum StashCmd {
	/// Move files or folders to a node with free disk.
	Put {
		/// Files or folders.
		#[arg(required = true)]
		paths: Vec<PathBuf>,
		/// Holder node (default: the one with the most free disk).
		#[arg(long, value_name = "NODE")]
		on: Option<String>,
		/// Delete the local copy once the holder verified every hash.
		#[arg(long)]
		remove_local: bool,
	},
	/// Bring an item back.
	Get {
		/// Item id or a unique prefix.
		id: String,
		/// Destination folder (default: where it came from).
		#[arg(long, value_name = "DIR")]
		to: Option<PathBuf>,
		/// Delete it from the holder once it arrived intact.
		#[arg(long)]
		delete_remote: bool,
		/// Kept job results: take every file as it was sent, hidden paths and executable bits included (only with
		/// --to DIR outside the job's folder).
		#[arg(long, requires = "to")]
		as_sent: bool,
	},
	/// Items stashed elsewhere.
	Ls,
	/// Delete an item from its holder.
	Rm {
		/// Item id or a unique prefix.
		id: String,
	},
}

/// `16G`, `512M`, `1.5T`, `2048` (MB) as megabytes.
fn parse_size(s: &str) -> Result<u64, String> {
	let t = s.trim().to_ascii_lowercase();
	let t = t.strip_suffix("ib").or_else(|| t.strip_suffix('b')).unwrap_or(&t);
	let (num, mult) = match t.char_indices().last() {
		Some((i, 'k')) => (&t[..i], 1.0 / 1024.0),
		Some((i, 'm')) => (&t[..i], 1.0),
		Some((i, 'g')) => (&t[..i], 1024.0),
		Some((i, 't')) => (&t[..i], 1024.0 * 1024.0),
		_ => (t, 1.0),
	};
	match num.trim().parse::<f64>() {
		Ok(n) if n > 0.0 && n.is_finite() => Ok((n * mult).ceil() as u64),
		_ => Err(format!("{s:?} is not a size like 16G, 512M or 2048 (MB)")),
	}
}

/// `90s`, `10m`, `2h`, `1d`, `300` (seconds) as seconds.
fn parse_duration(s: &str) -> Result<u64, String> {
	let t = s.trim().to_ascii_lowercase();
	let (num, mult) = match t.char_indices().last() {
		Some((i, 's')) => (&t[..i], 1),
		Some((i, 'm')) => (&t[..i], 60),
		Some((i, 'h')) => (&t[..i], 3600),
		Some((i, 'd')) => (&t[..i], 86400),
		_ => (t.as_str(), 1),
	};
	match num.trim().parse::<u64>() {
		Ok(n) if n > 0 => Ok(n.saturating_mul(mult)),
		_ => Err(format!("{s:?} is not a duration like 90s, 10m or 2h")),
	}
}

fn parse_by(s: &str) -> Result<sc_proto::usage::UsageBy, String> {
	serde_json::from_value(s.into()).map_err(|_| "give session, node, group, command or day".into())
}

/// [`parse_duration`], and `0`.
fn parse_duration_or_0(s: &str) -> Result<u64, String> {
	if s.trim() == "0" { Ok(0) } else { parse_duration(s) }
}

/// `--machines`: a number the daemon bounds, or `all` (0).
fn parse_machines(s: &str) -> Result<u32, String> {
	let (least, most) = sc_proto::MACHINES;
	match s {
		"all" => Ok(0),
		_ => s
			.parse()
			.ok()
			.filter(|n| (least..=most).contains(&(*n as usize)))
			.ok_or_else(|| format!("{least} to {most}, or all")),
	}
}

/// An absolute version of `p` (relative to the current folder), without resolving symlinks.
fn absolute(p: &Path) -> Result<String> {
	Ok(std::path::absolute(p)
		.with_context(|| format!("{}", p.display()))?
		.to_string_lossy()
		.into_owned())
}

fn main() {
	let args: Vec<String> = std::env::args().collect();
	// Hooks bypass clap: a usage error must not fail the agent either.
	// The first word that is not a flag (`--json hook ...` too).
	if let Some(i) = args.iter().skip(1).position(|a| !a.starts_with('-')).map(|i| i + 1)
		&& matches!(args[i].as_str(), "hook" | "waiter")
	{
		let arg = |n: usize| args.get(i + n).map_or("", String::as_str);
		match (args[i].as_str(), arg(2).strip_suffix(agents::WAIT)) {
			("hook", Some(event)) => agents::waiter(arg(1), event),
			("hook", None) => agents::hook(arg(1), arg(2)),
			// What pre-release builds registered waiters as: never a wake, never a usage error (exit 2 wakes).
			_ => std::process::exit(0),
		}
	}
	// A daemon starts it for one detached job: no runtime of many threads, and no usage error on a bad folder.
	if let [_, cmd, dir] = &args[..]
		&& cmd == "keep"
	{
		std::process::exit(sc_jobs::keep(dir.as_ref()).is_err().into());
	}
	// `shared-compute nodes | head` closes stdout early: end quietly like other tools instead of a panic message.
	let default_hook = std::panic::take_hook();
	std::panic::set_hook(Box::new(move |info| {
		if info
			.payload()
			.downcast_ref::<String>()
			.is_some_and(|m| m.contains("Broken pipe"))
		{
			std::process::exit(141);
		}
		default_hook(info);
	}));
	// Windows gives the first thread 1 MB of stack, less than a debug build needs here.
	let done = std::thread::Builder::new()
		.name("main".into())
		.stack_size(8 << 20)
		.spawn(command);
	match done.map(|t| t.join()) {
		// Threads still blocked end with the process.
		Ok(Ok(code)) => std::process::exit(code),
		// It panicked, and the hook above said why.
		Ok(Err(_)) => std::process::exit(101),
		Err(e) => {
			eprintln!("shared-compute: starting a thread: {e}");
			std::process::exit(1)
		}
	}
}

/// Parse the command line and run it. Returns the exit code.
fn command() -> i32 {
	let cli = Cli::parse();
	if matches!(cli.cmd, Cmd::Daemon { detached: true, .. }) {
		sc_config::os::detach_session();
	}
	let rt = tokio::runtime::Builder::new_multi_thread().enable_all().build();
	match rt.map_err(anyhow::Error::from).and_then(|rt| {
		let r = rt.block_on(dispatch(cli));
		// Dropping the runtime waits without end for blocking work: a stdin read (link, mcp) would hold the exit.
		rt.shutdown_timeout(std::time::Duration::from_secs(2));
		r
	}) {
		Ok(c) => c,
		Err(e) => {
			eprintln!("shared-compute: {e:#}");
			1
		}
	}
}

async fn dispatch(cli: Cli) -> Result<i32> {
	let paths = Paths::resolve()?;
	let json = cli.json;
	match cli.cmd {
		Cmd::Init { name } => {
			let (cfg, id) = sc_config::init(&paths, name.as_deref())?;
			eprintln!("node {} (config: {})", cfg.name, paths.config_file().display());
			println!("shared-compute peer add {} {}", cfg.name, id.public());
			eprintln!("next: `shared-compute invite --listen` lets other machines join a team here");
		}
		Cmd::JoinLine => {
			let cfg = Config::load(&paths).context("no config: run `shared-compute init` first")?;
			let id = sc_config::load_or_create_identity(&paths, &cfg.name)?;
			println!("shared-compute peer add {} {}", cfg.name, id.public());
		}
		Cmd::Peer(p) => return peer(&paths, p).await,
		Cmd::Invite {
			group,
			ttl,
			uses,
			listen,
			hub,
			no_mdns,
		} => return team::invite(&paths, group, ttl, uses, (listen, hub), no_mdns).await,
		Cmd::Hub { listen, allow, mbit } => return team::hub(listen, &allow, mbit).await,
		Cmd::Join { code, at, name, group } => {
			let say = |m: &str| eprintln!("shared-compute: {m}");
			let j = sc_daemon::join(&paths, &code, at.as_deref(), name.as_deref(), group.as_deref(), &say).await?;
			let cfg = Config::load(&paths)?;
			let g = cfg.group(&j.group).context("the group vanished")?;
			let list = |v: Vec<String>| if v.is_empty() { "nothing".into() } else { v.join(",") };
			let theirs = if j.suggested.is_empty() || j.suggested == j.group {
				String::new()
			} else {
				format!(" (its group {} there)", j.suggested)
			};
			eprintln!(
				"{} joined group {} through {}{theirs}: it may {} here, this node sends it {}{}",
				j.node,
				j.group,
				j.peer,
				list(g.allow.iter().map(ToString::to_string).collect()),
				list(g.send.iter().map(ToString::to_string).collect()),
				if g.sandbox { "; its jobs run sandboxed" } else { "" }
			);
			if j.again {
				eprintln!("{} was a peer in that group already: nothing changed", j.peer);
			}
			// A new machine's daemon starts here; a running one re-reads the config.
			match connect(&paths, true).await {
				Ok(mut c) => expect_ok(c.request(&ApiRequest::Reload).await?)?,
				Err(e) => eprintln!("{e:#}\nstart it with `shared-compute daemon --detach`"),
			}
		}
		Cmd::Group(g) => return team::group(&paths, g, json).await,
		Cmd::Config(c) => return settings::config(&paths, c, json).await,
		Cmd::Status => cmds::status(&paths, json).await?,
		Cmd::Nodes { group } => cmds::nodes(&paths, group, json).await?,
		Cmd::Caps { needs } => cmds::caps(&paths, &needs, json).await?,
		Cmd::Where {
			needs,
			group,
			cpus,
			gpus,
		} => {
			let req = ApiRequest::Caps {
				needs,
				group,
				cpus,
				gpus,
			};
			return cmds::placement(&paths, req, json).await;
		}
		Cmd::Drain { off, wait } => return cmds::drain(&paths, !off, wait).await,
		Cmd::Sessions { all, group } => cmds::sessions(&paths, all, group, json).await?,
		Cmd::Usage { by, since, all } => cmds::usage(&paths, by, since, all, json).await?,
		Cmd::Whoami => return cmds::whoami(&paths, json).await,
		Cmd::Send(a) => send(&paths, a).await?,
		Cmd::Inbox { ack, wait, session } => cmds::inbox(&paths, ack, wait, session, json).await?,
		Cmd::Run(a) => return jobs::run(&paths, a, json).await,
		Cmd::Agent {
			on,
			agent,
			timeout,
			raw,
			prompt,
		} => return jobs::agent(&paths, on, &agent, timeout, &prompt.join(" "), raw).await,
		Cmd::Fetch {
			url,
			on,
			keep_remote,
			output,
			hidden,
		} => {
			let name = output.clone().unwrap_or_else(|| sc_mcp::fetch_name(&url));
			guard::fence(&paths, hidden, [std::env::current_dir()?.join(name)])?;
			return jobs::fetch(&paths, &url, on, keep_remote, output).await;
		}
		Cmd::Push {
			node,
			paths: files,
			hidden,
		} => {
			guard::fence(&paths, hidden, files.iter().cloned())?;
			return jobs::push(&paths, node, &files).await;
		}
		Cmd::Pull {
			node,
			path,
			dest,
			hidden,
		} => {
			guard::fence(&paths, hidden, [guard::pull_landing(dest.as_deref(), &path)?])?;
			return jobs::pull(&paths, node, &path, dest).await;
		}
		Cmd::Jobs { cmd: None } => cmds::jobs(&paths, json).await?,
		Cmd::Jobs {
			cmd: Some(JobsCmd::Log { job, follow, item }),
		} => jobs::log(&paths, &job, follow, item.as_deref()).await?,
		Cmd::Jobs {
			cmd: Some(JobsCmd::Wait { jobs, timeout }),
		} => return jobs::wait(&paths, &jobs, timeout, json).await,
		Cmd::Jobs {
			cmd: Some(JobsCmd::Set(a)),
		} => jobs::set(&paths, a, json).await?,
		Cmd::Jobs {
			cmd: Some(JobsCmd::Items { job, failed }),
		} => jobs::items_of(&paths, &job, failed, json).await?,
		Cmd::Jobs {
			cmd: Some(JobsCmd::Cache { cmd }),
		} => jobs::cache(&paths, cmd.map(|JobsCacheCmd::Clear { job }| job), json).await?,
		Cmd::Cancel { job } => {
			let mut c = connect(&paths, true).await?;
			let job = sc_mcp::resolve_job(&mut c, &job).await?;
			expect_ok(c.request(&ApiRequest::Cancel { job }).await?)?;
			eprintln!("cancelled {job}");
		}
		Cmd::Stash(s) => return jobs::stash(&paths, s, json).await,
		Cmd::Note(n) => return notes::note(&paths, n, json).await,
		Cmd::Workspace(w) => return workspace::workspace(&paths, w, json).await,
		Cmd::Forward { node, target, listen } => jobs::forward(&paths, node, target, listen).await?,
		Cmd::Notify(a) => notify(&paths, a).await?,
		Cmd::Presence { active } => return cmds::presence(&paths, active, json).await,
		Cmd::Traffic { since } => cmds::traffic(&paths, since, json).await?,
		Cmd::Handoff(HandoffCmd::Now { keep }) => return cmds::handoff(&paths, keep, json).await,
		Cmd::Handoff(HandoffCmd::To(to)) => return cmds::handoff_to(&paths, to, json).await,
		Cmd::Handoff(HandoffCmd::Keep { session }) => return cmds::handoff_keep(&paths, session).await,
		Cmd::Integrate {
			agents: names,
			write,
			dry_run,
			finish_notice,
		} => {
			let mode = match (write, dry_run) {
				(true, _) => agents::Mode::Write,
				(_, true) => agents::Mode::DryRun,
				_ => agents::Mode::Print,
			};
			return agents::integrate(&paths, &names, mode, finish_notice);
		}
		Cmd::Skill { install, force } => return agents::skill(&paths, install, force),
		Cmd::Doctor => return cmds::doctor(&paths).await,
		Cmd::AllowRoot => return allow_root::run(&paths),
		#[cfg(windows)]
		Cmd::AsAdmin { serve: Some(at), .. } => return as_admin::serve(&at).await,
		#[cfg(windows)]
		Cmd::AsAdmin { command, .. } => return as_admin::run(&paths, command).await,
		Cmd::Daemon { stop: true, .. } => stop_daemon(&paths).await?,
		Cmd::Daemon {
			restart: true,
			detached: false,
			..
		} if std::env::var_os(sc_config::os::RUN_MARK).is_some() => {
			// Run by a job: the stop ends that job and kills this process, so a copy out of its reach restarts.
			let path_env = std::env::var("PATH").unwrap_or_default();
			let mut c = sc_config::os::outside_job_cgroup(&std::env::current_exe()?, &path_env);
			c.args(["daemon", "--restart", "--detached"])
				.env_remove(sc_config::os::RUN_MARK)
				.stdin(std::process::Stdio::null())
				.stdout(std::process::Stdio::null())
				.stderr(std::process::Stdio::null());
			let mut child = sc_config::os::spawn_detached_session(&mut c).context("starting the restart")?;
			println!(
				"shared-compute: the restart runs outside this job and stops it; see {}",
				paths.log().display()
			);
			// Waiting keeps this job, and so its process group, alive until the copy has left it.
			return Ok(child.wait()?.code().unwrap_or(1));
		}
		Cmd::Daemon { restart: true, .. } => {
			// A client may have started the new daemon already: then a second would only rotate its log and exit.
			if !stop_daemon_with_wait(&paths, std::time::Duration::from_secs(10), true).await? {
				sc_daemon::run_with_keepers(paths, true).await?
			}
		}
		Cmd::Daemon { reload: true, .. } => return Ok(if reload(&paths).await { 0 } else { 1 }),
		Cmd::Daemon { detach: true, .. } => sc_daemon::run_with_keepers(paths, true).await?,
		// Nobody else starts this one again after a crash.
		Cmd::Daemon {
			foreground, detached, ..
		} if detached || !foreground => {
			return sc_daemon::supervise(&paths).await;
		}
		Cmd::Daemon { .. } => {
			sc_daemon::on_panic(&paths);
			sc_daemon::run_with_keepers(paths, false).await?
		}
		Cmd::Link { from } => link(&paths, &from).await?,
		Cmd::Mcp => sc_mcp::serve(paths).await?,
		Cmd::Hook { .. } => {} // handled before parsing
	}
	Ok(0)
}

fn expect_ok(r: ApiResponse) -> Result<()> {
	match r {
		ApiResponse::Ok => Ok(()),
		other => Err(unexpected(other)),
	}
}

/// Tell a running daemon to re-read the config; never starts one. Whether it did.
async fn reload(paths: &Paths) -> bool {
	let (msg, done) = match connect(paths, false).await {
		Ok(mut c) => match c.request(&ApiRequest::Reload).await {
			Ok(ApiResponse::Ok) => {
				let mut msg = "the daemon re-read the config".to_string();
				if let Ok(ApiResponse::Status(s)) = c.request(&ApiRequest::Status).await
					&& let Some(l) = cmds::restart_line(&s)
				{
					msg.push_str(&format!("; {l}"));
				}
				(msg, true)
			}
			Ok(other) => (format!("the daemon did not reload: {:#}", unexpected(other)), false),
			Err(e) => (format!("the daemon did not reload: {e:#}"), false),
		},
		Err(_) => (
			"the daemon is not running; it reads the config when it starts".into(),
			false,
		),
	};
	eprintln!("{msg}");
	done
}

async fn peer(paths: &Paths, cmd: PeerCmd) -> Result<i32> {
	match cmd {
		PeerCmd::Add(a) => {
			let cfg = Config::load(paths).context("no config: run `shared-compute init` first")?;
			if !sc_config::is_name(&a.name) || a.name == cfg.name {
				bail!("{:?} must be lowercase kebab-case and not this node's own name", a.name);
			}
			let group = match &a.group {
				Some(g) => Some(
					cfg.group(g)
						.cloned()
						.with_context(|| format!("there is no [[group]] {g}"))?,
				),
				None => None,
			};
			let allow = match (&group, a.allow.is_empty()) {
				(Some(g), true) => g.allow.clone(),
				(None, true) => vec![Permission::Message],
				(_, false) => a
					.allow
					.iter()
					.map(|p| parse_permission(p))
					.collect::<Result<Vec<_>>>()?,
			};
			if let Some(p) = sc_config::OWN_ONLY
				.iter()
				.find(|p| group.is_some() && allow.contains(p))
			{
				bail!("`{p}` is only for own peers outside groups: drop it, or add the peer without --group");
			}
			if a.sandbox && allow.contains(&Permission::Workspace) {
				bail!("`workspace` is refused for a sandboxed peer: it writes this node's project folders");
			}
			let send = match (&group, a.send.is_empty()) {
				(Some(g), true) => g.send.clone(),
				_ => parse_grants(&a.send)?,
			};
			let d = a.dial;
			let dial = (d.ssh.map(DialSpec::Ssh))
				.or(d.exec.map(DialSpec::Exec))
				.or(d.tcp.map(DialSpec::Tcp))
				.or(d.unix.map(DialSpec::Unix))
				.or(d.hub.map(DialSpec::Hub));
			let key = a.key.parse().with_context(|| format!("key {:?}", a.key))?;
			let p = PeerConfig {
				name: a.name.clone(),
				key,
				allow,
				send,
				dial,
				wake: a.wake,
				addrs: a.addrs,
				group: a.group,
				sandbox: a.sandbox,
			};
			Config::upsert_peer(paths, &p)?;
			Config::load(paths).context("the config no longer parses after the edit")?;
			eprintln!("peer {} saved", a.name);
			reload(paths).await;
		}
		PeerCmd::Allow { name, changes } => {
			let (mut add, mut remove) = (Vec::new(), Vec::new());
			for c in &changes {
				match c.split_at_checked(1) {
					Some(("+", r)) => add.push(parse_permission(r)?),
					Some(("-", r)) => remove.push(parse_permission(r)?),
					_ => bail!("{c:?}: write +RIGHT to add a right or -RIGHT to remove one"),
				}
			}
			let (before, after) = Config::peer_allow(paths, &name, &add, &remove)?;
			let list = |v: &[Permission]| match v {
				[] => "nothing".to_string(),
				v => v.iter().map(ToString::to_string).collect::<Vec<_>>().join(","),
			};
			println!("{name} may do here: {} before, {} now", list(&before), list(&after));
			reload(paths).await;
		}
		PeerCmd::Rm { name } => {
			if !Config::remove_peer(paths, &name)? {
				bail!("no peer {name}");
			}
			eprintln!("peer {name} removed");
			reload(paths).await;
		}
		PeerCmd::Ls => {
			let cfg = Config::load(paths)?;
			let mut rows = vec![out::row([
				"PEER", "GROUP", "SANDBOX", "ALLOW", "SEND", "DIAL", "WAKE", "ADDRS", "KEY",
			])];
			for p in &cfg.peers {
				let dial = match &p.dial {
					None => "-".to_string(),
					Some(DialSpec::Ssh(s)) => format!("ssh: {s}"),
					Some(DialSpec::Exec(s)) => format!("exec: {s}"),
					Some(DialSpec::Tcp(s)) => format!("tcp: {s}"),
					Some(DialSpec::Unix(s)) => format!("unix: {s}"),
					Some(DialSpec::Hub(s)) => format!("hub: {s}"),
				};
				let allow: Vec<String> = p.allow.iter().map(ToString::to_string).collect();
				let send: Vec<String> = p.send.iter().map(ToString::to_string).collect();
				rows.push(vec![
					p.name.clone(),
					p.group.clone().unwrap_or_else(|| "-".into()),
					if p.sandbox { "yes" } else { "-" }.into(),
					allow.join(","),
					if send.is_empty() { "-".into() } else { send.join(",") },
					dial,
					p.wake.clone().unwrap_or_else(|| "-".into()),
					if p.addrs.is_empty() {
						"-".into()
					} else {
						p.addrs.join(",")
					},
					out::short_key(&p.key.to_string()),
				]);
			}
			out::table(&rows);
		}
		PeerCmd::Retry { name } => {
			let mut c = connect(paths, false).await?;
			expect_ok(c.request(&ApiRequest::Retry { peer: name.clone() }).await?)?;
			eprintln!("dialing {name} again");
		}
	}
	Ok(0)
}

fn parse_permission(s: &str) -> Result<Permission> {
	Ok(match s.trim() {
		"message" => Permission::Message,
		"jobs" => Permission::Jobs,
		"introduce" => Permission::Introduce,
		"store" => Permission::Store,
		"tunnel" => Permission::Tunnel,
		"notes" => Permission::Notes,
		"workspace" => Permission::Workspace,
		other => bail!("unknown permission {other:?}: use message, jobs, introduce, store, tunnel, notes, workspace"),
	})
}

/// `--send`: nothing given means every grant, `none` means none.
fn parse_grants(list: &[String]) -> Result<Vec<Grant>> {
	if list.is_empty() {
		return Ok(ALL_GRANTS.to_vec());
	}
	let mut out = Vec::new();
	for s in list.iter().map(|s| s.trim()) {
		match s {
			"none" if list.len() == 1 => {}
			"jobs" => out.push(Grant::Jobs),
			"store" => out.push(Grant::Store),
			"notify" => out.push(Grant::Notify),
			other => bail!("unknown grant {other:?}: use jobs, store, notify, or none alone"),
		}
	}
	Ok(out)
}

async fn send(paths: &Paths, a: SendArgs) -> Result<()> {
	let mut c = connect(paths, true).await?;
	let (target, group, reply_to, words) = match &a.reply {
		Some(id) => {
			let (t, id) = sc_mcp::reply_target(&mut c, id).await?;
			(t, None, Some(id), &a.words[..])
		}
		None => {
			let (target, rest) = a.words.split_first().ok_or_else(|| anyhow!("give TARGET and TEXT"))?;
			match group_target(target)? {
				Some((group, agent)) => (
					ChatTarget {
						agent,
						..Default::default()
					},
					Some(group),
					None,
					rest,
				),
				None => (ChatTarget::parse(target, &sc_agents::agent_names()), None, None, rest),
			}
		}
	};
	let text = words.join(" ");
	let attachments = a.attach.iter().map(|p| absolute(p)).collect::<Result<Vec<_>>>()?;
	if let Some(missing) = attachments.iter().find(|p| !Path::new(p).exists()) {
		bail!("{missing} does not exist");
	}
	if text.is_empty() && attachments.is_empty() {
		bail!("the message is empty");
	}
	let from_session = sc_mcp::my_session(paths, &mut c).await;
	match c
		.request(&ApiRequest::Send {
			target,
			text,
			from_session,
			reply_to,
			attachments,
			group,
		})
		.await?
	{
		ApiResponse::Sent { id } => println!("{id}"),
		other => return Err(unexpected(other)),
	}
	Ok(())
}

/// A send target `@group:NAME` or `AGENT@group:NAME`: the group and the agent. `None` for any other target (node
/// names never hold `:`, so nothing else reads this way).
fn group_target(s: &str) -> Result<Option<(String, Option<String>)>> {
	let Some((agent, name)) = s.rsplit_once("@group:") else {
		return Ok(None);
	};
	if !sc_config::is_name(name) {
		bail!("bad group name {name:?} in {s}: group names are lowercase kebab-case")
	}
	if agent.contains(':') || agent.contains('@') {
		bail!("{s} names a session: a group target is @group:{name} or AGENT@group:{name}")
	}
	Ok(Some((name.to_string(), (!agent.is_empty()).then(|| agent.to_string()))))
}

/// `AGENT:ID[@NODE]` as a session address (the node defaults to this one).
fn parse_addr(s: &str, here: &str) -> Result<SessionAddr> {
	let (left, node) = s.rsplit_once('@').unwrap_or((s, here));
	match left.split_once(':') {
		Some((agent, id)) if !agent.is_empty() && !id.is_empty() && !node.is_empty() => Ok(SessionAddr {
			node: node.into(),
			agent: agent.into(),
			id: id.into(),
		}),
		_ => bail!("{s:?} is not a session address (AGENT:ID@NODE)"),
	}
}

/// Say which jobs stopping cancels, ask the daemon to shut down, and wait until it closes its API.
async fn stop_daemon(paths: &Paths) -> Result<()> {
	let _ = stop_daemon_with_wait(paths, std::time::Duration::from_secs(10), false).await?;
	Ok(())
}

/// Each job a stop cancels, one line each on stderr.
fn say_cancelled(jobs: &[sc_proto::api::JobSummary], doing: &str) {
	for j in jobs
		.iter()
		.filter(|j| !matches!(j.state.as_str(), "exited" | "failed" | "cancelled"))
		.filter(|j| !j.stays)
	{
		let on = if j.executor.is_empty() {
			"not placed yet"
		} else {
			&j.executor
		};
		let id: String = j.job.chars().take(8).collect();
		eprintln!(
			"shared-compute: {doing} cancels job {id} from {} ({on}): {}",
			j.origin, j.command
		);
	}
}

/// `--stop`, or with `restart` the stop that leaves the jobs a new daemon can take up (a daemon too old for that is
/// stopped as `--stop` does).
async fn stop_daemon_with_wait(paths: &Paths, wait: std::time::Duration, restart: bool) -> Result<bool> {
	let deadline = tokio::time::Instant::now() + wait;
	let (mut c, listed) = loop {
		let mut c = match tokio::time::timeout_at(deadline, connect(paths, false)).await {
			Ok(Ok(c)) => c,
			Ok(Err(_)) => {
				if !restart {
					sc_daemon::stay_stopped(paths);
					for j in sc_jobs::end_others(paths) {
						eprintln!("shared-compute: stopping cancels job {} of another node", j.short());
					}
				}
				println!("not running");
				return Ok(false);
			}
			Err(_) => bail!(
				"the daemon did not answer the initial connection before {} s; see {}",
				wait.as_secs(),
				paths.log().display()
			),
		};
		// Asked first: the stop cancels these, a restart some of them.
		let jobs = c.request(&ApiRequest::Jobs);
		match stop_before_deadline(deadline, jobs, "the jobs request", wait, paths).await {
			Ok(listed) => break (c, listed),
			Err(e) if tokio::time::Instant::now() >= deadline => return Err(e),
			// It died meanwhile: the next look tells whether its parent started another.
			Err(_) => tokio::time::sleep(std::time::Duration::from_millis(50)).await,
		}
	};
	// This daemon closes an idle connection only as it stops. A new daemon answers new connections at once: an
	// agent hook, an MCP server or a peer's `link` starts one when it needs it.
	let mut idle = stop_before_deadline(
		deadline,
		async { Ok(sc_transport::local::connect(&paths.socket()).await?) },
		"the idle connection",
		wait,
		paths,
	)
	.await?;
	let mut stop = true;
	if restart {
		match stop_before_deadline(
			deadline,
			c.request(&ApiRequest::Restart),
			"the restart request",
			wait,
			paths,
		)
		.await?
		{
			ApiResponse::JobList { jobs } => {
				say_cancelled(&jobs, "restarting");
				stop = false;
			}
			_ => eprintln!(
				"shared-compute: this daemon is too old to keep its jobs across a restart: stopping it as --stop does"
			),
		}
	}
	if stop {
		sc_daemon::stay_stopped(paths);
		// Stopping cancels every job still running from or on this node: say so before it happens.
		if let ApiResponse::JobList { jobs } = listed {
			say_cancelled(&jobs, "stopping");
		}
		stop_before_deadline(
			deadline,
			c.request(&ApiRequest::Shutdown),
			"the shutdown request",
			wait,
			paths,
		)
		.await?;
	}
	let mut byte = [0u8; 1];
	let read = tokio::io::AsyncReadExt::read(&mut idle, &mut byte);
	if tokio::time::timeout_at(deadline, read).await.is_err() {
		bail!(
			"the daemon did not close the idle connection before {} s; see {}",
			wait.as_secs(),
			paths.log().display()
		)
	}
	let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
	let answering = !remaining.is_zero()
		&& sc_client::Client::probe(paths, sc_client::PROBE_WAIT.min(remaining))
			.await
			.is_ok();
	if answering {
		println!("stopped; a new daemon answers already (an agent hook, an MCP server or a peer's link started it)");
	} else {
		println!("stopped");
	}
	Ok(answering)
}

async fn stop_before_deadline<T>(
	deadline: tokio::time::Instant,
	future: impl std::future::Future<Output = Result<T>>,
	action: &str,
	wait: std::time::Duration,
	paths: &Paths,
) -> Result<T> {
	match tokio::time::timeout_at(deadline, future).await {
		Ok(Ok(value)) => Ok(value),
		Ok(Err(error)) => Err(anyhow!(
			"the daemon did not answer {action}: {error:#}; see {}",
			paths.log().display()
		)),
		Err(_) => bail!(
			"the daemon did not answer {action} before {} s; see {}",
			wait.as_secs(),
			paths.log().display()
		),
	}
}

async fn notify(paths: &Paths, a: NotifyArgs) -> Result<()> {
	let cwd = match a.cwd {
		Some(d) => absolute(&d)?,
		None => std::env::current_dir()?.to_string_lossy().into_owned(),
	};
	let notice = Notice {
		topic: a.topic,
		title: a.title,
		body: a.body.unwrap_or_default(),
		urgency: a.urgency,
		icon: a.icon,
		cwd,
		action: a.action,
		..Default::default()
	};
	let mut c = connect(paths, true).await?;
	match c.request(&ApiRequest::Notify { notice, route: a.route }).await? {
		ApiResponse::Notified { shown_on } if shown_on.is_empty() => println!("not shown: no node shows notices"),
		ApiResponse::Notified { shown_on } => println!("shown on {}", shown_on.join(", ")),
		other => return Err(unexpected(other)),
	}
	Ok(())
}

async fn link(paths: &Paths, from: &str) -> Result<()> {
	let c = sc_client::Client::connect(paths, true, sc_mcp::START_WAIT).await?;
	let sock = c.into_link(from).await?;
	let (mut r, mut w) = sc_transport::local::split(sock);
	let up = async {
		let _ = tokio::io::copy(&mut tokio::io::stdin(), &mut w).await;
	};
	let down = async {
		let mut stdout = tokio::io::stdout();
		let _ = tokio::io::copy(&mut r, &mut stdout).await;
	};
	tokio::select! {
		() = up => {}
		() = down => {}
	}
	Ok(())
}

#[cfg(test)]
mod tests {
	use super::*;

	#[cfg(unix)]
	#[tokio::test]
	async fn restart_stops_a_daemon_too_old_for_restart_as_stop_does() {
		use std::io::{BufRead, Write};
		let home = tempfile::tempdir().unwrap();
		let paths = Paths::from_home(home.path());
		paths.ensure().unwrap();
		let listener = std::os::unix::net::UnixListener::bind(paths.socket()).unwrap();
		// An older daemon: it cannot read `Restart`, and closes the idle connection once it is told to shut down.
		let server = std::thread::spawn(move || {
			let (first, _) = listener.accept().unwrap();
			let mut idle = None;
			let mut asked = Vec::new();
			let mut w = first.try_clone().unwrap();
			for line in std::io::BufReader::new(first).lines() {
				let line = line.unwrap();
				let answer = match serde_json::from_str::<ApiRequest>(&line) {
					Ok(ApiRequest::Jobs) => r#"{"type":"job_list","jobs":[]}"#,
					Ok(ApiRequest::Shutdown) => r#"{"type":"ok"}"#,
					_ => r#"{"type":"error","message":"bad request: unknown variant"}"#,
				};
				asked.push(line);
				writeln!(w, "{answer}").unwrap();
				// The client opens its idle connection once it has the job list.
				if idle.is_none() {
					idle = Some(listener.accept().unwrap());
				}
				if answer.contains("ok") {
					break;
				}
			}
			drop(idle);
			asked
		});
		stop_daemon_with_wait(&paths, std::time::Duration::from_secs(5), true)
			.await
			.unwrap();
		let asked = server.join().unwrap();
		assert_eq!(asked.len(), 3, "{asked:?}");
		assert!(
			asked[0].contains("jobs") && asked[1].contains("restart") && asked[2].contains("shutdown"),
			"{asked:?}"
		);
	}

	#[cfg(unix)]
	#[tokio::test]
	async fn daemon_stop_reports_a_socket_that_never_answers() {
		let home = tempfile::tempdir().unwrap();
		let paths = Paths::from_home(home.path());
		paths.ensure().unwrap();
		let listener = std::os::unix::net::UnixListener::bind(paths.socket()).unwrap();
		let (tx, rx) = std::sync::mpsc::channel();
		let server = std::thread::spawn(move || {
			let (_stream, _) = listener.accept().unwrap();
			let _ = rx.recv();
		});

		let result = tokio::time::timeout(
			std::time::Duration::from_secs(1),
			stop_daemon_with_wait(&paths, std::time::Duration::from_millis(100), false),
		)
		.await;
		tx.send(()).unwrap();
		server.join().unwrap();
		let error = result.expect("the stop deadline").unwrap_err();
		assert!(error.to_string().contains("jobs request"), "{error}");
	}

	#[tokio::test]
	async fn daemon_stop_ignores_a_silent_socket_after_shutdown() {
		use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

		let home = tempfile::tempdir().unwrap();
		let paths = Paths::from_home(home.path());
		paths.ensure().unwrap();
		let mut listener = sc_transport::local::Listener::bind(&paths.socket()).unwrap();
		let (stop_tx, mut stop_rx) = tokio::sync::oneshot::channel::<()>();
		let server = tokio::spawn(async move {
			// Connection 1: Jobs, then Shutdown after connection 2 (idle) connects.
			let c1 = listener.accept().await.unwrap();
			let (r1, mut w1) = sc_transport::local::split(c1);
			let mut r1 = BufReader::new(r1);
			let mut line = String::new();
			r1.read_line(&mut line).await.unwrap();
			assert!(line.contains(r#""op":"jobs""#), "{line}");
			w1.write_all(b"{\"type\":\"job_list\",\"jobs\":[]}\n").await.unwrap();
			let idle = listener.accept().await.unwrap();
			line.clear();
			r1.read_line(&mut line).await.unwrap();
			assert!(line.contains(r#""op":"shutdown""#), "{line}");
			w1.write_all(b"{\"type\":\"ok\"}\n").await.unwrap();
			drop(idle);
			// Keep the listening socket accepting silently, as a dying daemon can before exit.
			let mut silent = Vec::new();
			loop {
				tokio::select! {
					r = listener.accept() => match r {
						Ok(s) => silent.push(s),
						Err(_) => break,
					},
					_ = &mut stop_rx => break,
				}
			}
			drop(silent);
			drop(listener);
		});

		let answering = tokio::time::timeout(
			std::time::Duration::from_secs(3),
			stop_daemon_with_wait(&paths, std::time::Duration::from_secs(2), false),
		)
		.await
		.expect("stop finishes inside its bound")
		.unwrap();
		let _ = stop_tx.send(());
		server.await.unwrap();
		assert!(!answering, "stop treated a silent socket as a new answering daemon");
	}

	#[test]
	fn sizes() {
		assert_eq!(parse_size("16G"), Ok(16384));
		assert_eq!(parse_size("512M"), Ok(512));
		assert_eq!(parse_size("2048"), Ok(2048));
		assert_eq!(parse_size("1.5g"), Ok(1536));
		assert_eq!(parse_size("1T"), Ok(1 << 20));
		assert_eq!(parse_size("20GB"), Ok(20480));
		assert_eq!(parse_size("8GiB"), Ok(8192));
		assert_eq!(parse_size("100k"), Ok(1));
		assert!(parse_size("").is_err() && parse_size("0").is_err() && parse_size("-1G").is_err());
		assert!(parse_size("lots").is_err() && parse_size("G").is_err());
	}

	fn parse(args: &[&str]) -> Cli {
		Cli::try_parse_from(std::iter::once("shared-compute").chain(args.iter().copied())).unwrap()
	}

	#[test]
	fn agent_args() {
		let Cmd::Agent {
			on,
			agent,
			timeout,
			raw,
			prompt,
		} = parse(&["agent", "--on", "server", "fix", "the", "--help", "text"]).cmd
		else {
			panic!("not agent")
		};
		assert_eq!((on.as_deref(), agent.as_str(), raw), (Some("server"), "claude", false));
		assert_eq!(timeout, sc_agents::AGENT_TIMEOUT_S);
		assert_eq!(prompt, ["fix", "the", "--help", "text"], "the prompt may hold flags");
	}

	#[test]
	fn run_args() {
		let Cmd::Run(r) = parse(&[
			"run",
			"--needs",
			"gpu/nvidia",
			"--mem",
			"16G",
			"--",
			"cargo",
			"test",
			"--release",
		])
		.cmd
		else {
			panic!("not run")
		};
		assert_eq!(r.needs, ["gpu/nvidia"]);
		assert_eq!(r.mem, Some(16384));
		assert_eq!(r.cmd, ["cargo", "test", "--release"]);
		// Without `--`, everything from the first word on is the command.
		let Cmd::Run(r) = parse(&["run", "--on", "beta", "make", "-j4", "--dry-run"]).cmd else {
			panic!("not run")
		};
		assert_eq!((r.on.as_deref(), r.dry_run), (Some("beta"), false));
		assert_eq!(r.cmd, ["make", "-j4", "--dry-run"]);
		assert!(
			Cli::try_parse_from(["shared-compute", "run", "--needs", "x"]).is_err(),
			"a command is required"
		);
	}

	#[test]
	fn send_args() {
		let Cmd::Send(s) = parse(&["send", "claude:ab@beta", "hello", "there"]).cmd else {
			panic!("not send")
		};
		assert_eq!(
			(s.reply, s.words),
			(None, vec!["claude:ab@beta".into(), "hello".into(), "there".into()])
		);
		let Cmd::Send(s) = parse(&["send", "--reply", "0a1b", "thanks"]).cmd else {
			panic!("not send")
		};
		assert_eq!(
			(s.reply.as_deref(), s.words),
			(Some("0a1b"), vec!["thanks".to_string()])
		);
		let Cmd::Send(s) = parse(&["send", "@beta", "look", "--attach", "/a.png", "/b.pdf"]).cmd else {
			panic!()
		};
		assert_eq!(s.attach, [PathBuf::from("/a.png"), PathBuf::from("/b.pdf")]);
		assert_eq!(s.words, ["@beta", "look"]);
	}

	#[test]
	fn group_targets() {
		let some = |g: &str, a: Option<&str>| Some((g.to_string(), a.map(String::from)));
		assert_eq!(group_target("@group:team").unwrap(), some("team", None));
		assert_eq!(
			group_target("claude@group:hack-2").unwrap(),
			some("hack-2", Some("claude"))
		);
		for plain in ["@beta", "claude@beta", "claude:ab@beta", "all", "@group"] {
			assert_eq!(group_target(plain).unwrap(), None, "{plain}");
		}
		for bad in [
			"claude:ab@group:team",
			"@group:",
			"@group:Team",
			"@group:a/b",
			"x@y@group:team",
		] {
			assert!(group_target(bad).is_err(), "{bad}");
		}
		let Cmd::Run(r) = parse(&["run", "--group", "team", "--on", "beta", "make"]).cmd else {
			panic!("not run")
		};
		assert_eq!((r.group.as_deref(), r.on.as_deref()), (Some("team"), Some("beta")));
		let Cmd::Where { group, needs, .. } = parse(&["where", "--group", "team", "gpu/nvidia"]).cmd else {
			panic!("not where")
		};
		assert_eq!(
			(group.as_deref(), needs),
			(Some("team"), vec!["gpu/nvidia".to_string()])
		);
		let Cmd::Sessions { all, group } = parse(&["sessions", "--group", "team"]).cmd else {
			panic!("not sessions")
		};
		assert_eq!((all, group.as_deref()), (false, Some("team")));
		let Cmd::Nodes { group } = parse(&["nodes", "--group", "team"]).cmd else {
			panic!("not nodes")
		};
		assert_eq!(group.as_deref(), Some("team"));
	}

	#[test]
	fn other_args() {
		assert!(parse(&["status", "--json"]).json);
		let Cmd::Peer(PeerCmd::Add(a)) = parse(&[
			"peer",
			"add",
			"gamma",
			"mldsa87-ed448:x",
			"--allow",
			"message,jobs",
			"--ssh",
			"ssh gamma",
			"--addr",
			"a",
		])
		.cmd
		else {
			panic!()
		};
		assert_eq!(
			(a.allow, a.dial.ssh.as_deref(), a.addrs),
			(
				vec!["message".into(), "jobs".into()],
				Some("ssh gamma"),
				vec!["a".into()]
			)
		);
		assert!(Cli::try_parse_from(["shared-compute", "peer", "add", "a", "k", "--ssh", "x", "--tcp", "y"]).is_err());
		assert_eq!(parse_grants(&[]).unwrap(), ALL_GRANTS);
		assert!(parse_grants(&["none".into()]).unwrap().is_empty());
		assert_eq!(parse_grants(&["notify".into()]).unwrap(), [Grant::Notify]);
		assert!(parse_grants(&["none".into(), "jobs".into()]).is_err() && parse_grants(&["all".into()]).is_err());
		assert!(Cli::try_parse_from(["shared-compute", "notify", "t", "--urgency", "loud"]).is_err());
		assert!(Cli::try_parse_from(["shared-compute", "daemon", "--foreground", "--detach"]).is_err());
		assert!(Cli::try_parse_from(["shared-compute", "daemon", "--restart", "--stop"]).is_err());
		assert!(Cli::try_parse_from(["shared-compute", "daemon", "--restart", "--detach"]).is_err());
		assert!(matches!(
			parse(&["daemon", "--reload"]).cmd,
			Cmd::Daemon { reload: true, .. }
		));
		for other in ["--foreground", "--detach", "--stop", "--restart"] {
			assert!(
				Cli::try_parse_from(["shared-compute", "daemon", "--reload", other]).is_err(),
				"--reload must conflict with {other}"
			);
		}
		let Cmd::Presence { active } = parse(&["presence", "--active"]).cmd else {
			panic!()
		};
		assert!(active);
		let Cmd::Inbox { wait, session, .. } = parse(&["inbox", "--wait", "5", "--session", "codex:1@b"]).cmd else {
			panic!()
		};
		assert_eq!((wait, session.as_deref()), (Some(5), Some("codex:1@b")));
		let Cmd::Fetch { output, .. } = parse(&["fetch", "https://x/y", "-o", "z"]).cmd else {
			panic!()
		};
		assert_eq!(output.as_deref(), Some("z"));
	}

	#[test]
	fn team_args() {
		assert_eq!((parse_duration("90s"), parse_duration("10m")), (Ok(90), Ok(600)));
		assert_eq!((parse_duration("2h"), parse_duration("300")), (Ok(7200), Ok(300)));
		assert!(parse_duration("0m").is_err() && parse_duration("soon").is_err() && parse_duration("").is_err());
		let invite = |args: &[&str]| match parse(args).cmd {
			Cmd::Invite {
				group,
				ttl,
				uses,
				listen,
				..
			} => (group, ttl, uses, listen),
			_ => panic!(),
		};
		assert_eq!(invite(&["invite"]), ("team".into(), 600, 1, None));
		assert_eq!(
			invite(&["invite", "--listen", "--uses", "2"]),
			("team".into(), 600, 2, Some(String::new()))
		);
		assert_eq!(
			invite(&["invite", "--listen", "127.0.0.1:0", "--uses", "32"])
				.3
				.as_deref(),
			Some("127.0.0.1:0")
		);
		let no_mdns = |args: &[&str]| matches!(parse(args).cmd, Cmd::Invite { no_mdns: true, .. });
		assert!(no_mdns(&["invite", "--no-mdns"]) && !no_mdns(&["invite"]));
		for bad in ["0", "33", "x"] {
			assert!(
				Cli::try_parse_from(["shared-compute", "invite", "--uses", bad]).is_err(),
				"{bad}"
			);
		}
		assert!(matches!(
			parse(&["nodes", "--group", "hack"]).cmd,
			Cmd::Nodes { group: Some(g) } if g == "hack"
		));
		assert!(matches!(
			parse(&["group", "kick", "hack", "b"]).cmd,
			Cmd::Group(GroupCmd::Kick { name, peer }) if name == "hack" && peer == "b"
		));
		assert!(matches!(
			parse(&["group", "set", "hack", "--max-jobs", "1"]).cmd,
			Cmd::Group(GroupCmd::Set { name, .. }) if name == "hack"
		));
		let Cmd::Join { code, at, name, group } = parse(&["join", "7-crystal-orbit", "--at", "10.0.0.2:7810"]).cmd
		else {
			panic!()
		};
		assert_eq!(
			(code.as_str(), at.as_deref(), name, group),
			("7-crystal-orbit", Some("10.0.0.2:7810"), None, None)
		);
		let Cmd::Join { group, .. } = parse(&["join", "7-crystal-orbit", "--group", "hack"]).cmd else {
			panic!()
		};
		assert_eq!(group.as_deref(), Some("hack"));
		let Cmd::Peer(PeerCmd::Add(a)) = parse(&["peer", "add", "x", "mldsa87-ed448:k", "--group", "hack"]).cmd else {
			panic!()
		};
		assert_eq!(a.group.as_deref(), Some("hack"));
		assert!(
			matches!(parse(&["group", "leave", "hack"]).cmd, Cmd::Group(GroupCmd::Leave { name }) if name == "hack")
		);
	}

	#[test]
	fn peer_allow_and_config_args() {
		let Cmd::Peer(PeerCmd::Allow { name, changes }) = parse(&["peer", "allow", "beta", "-jobs", "+store"]).cmd
		else {
			panic!("not peer allow")
		};
		assert_eq!(
			(name.as_str(), changes),
			("beta", vec!["-jobs".to_string(), "+store".into()])
		);
		assert!(Cli::try_parse_from(["shared-compute", "peer", "allow", "beta"]).is_err());
		let Cmd::Config(settings::ConfigCmd::Set { key, value }) =
			parse(&["config", "set", "workspace.folders", "[\"~/src\"]"]).cmd
		else {
			panic!("not config set")
		};
		assert_eq!((key.as_str(), value.as_str()), ("workspace.folders", "[\"~/src\"]"));
		assert!(matches!(
			parse(&["--json", "config", "get"]).cmd,
			Cmd::Config(settings::ConfigCmd::Get { key: None })
		));
	}

	#[test]
	fn session_addresses() {
		let a = parse_addr("claude:abc@beta", "here").unwrap();
		assert_eq!(
			(a.agent.as_str(), a.id.as_str(), a.node.as_str()),
			("claude", "abc", "beta")
		);
		assert_eq!(parse_addr("codex:1", "here").unwrap().node, "here");
		assert!(parse_addr("claude", "here").is_err() && parse_addr(":x@y", "h").is_err());
	}
}
