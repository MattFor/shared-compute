# Shared Compute

[![CI](https://github.com/MattFor/shared-compute/actions/workflows/ci.yml/badge.svg)](https://github.com/MattFor/shared-compute/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

Mesh daemon and CLI that lets coding agents on many machines message each other and run jobs on the machine with the best environment.

## Features

- Messages between agent sessions anywhere in the mesh: to one session, every session of an agent, a machine, or
  everyone, with an inbox per session. Messages can carry any files (images, documents, folders).
- Every machine advertises what it offers: OS, architecture, CPUs, memory, disk, GPUs, toolchains, VMs, attached
  devices, a display, and anything declared in its config.
- `run` sends a job to the best machine for what it needs, syncs the working tree there (changed files only) and
  brings the results back. Machines short of memory or disk score lower, so work drifts to machines with room.
- Runners move jobs into VMs, containers or devices with commands you write, for tests on other operating systems.
- Storage lending: files move to a machine with free disk and are verified there before the local copy goes.
- Downloads and generators run where bandwidth and disk are; results come back or stay there.
- Tunnels to services another machine allows, such as a model server or a dev server.
- Notices go to the machine you are sitting at.
- Any agent can use it: a CLI, an MCP server, a skill, and hooks for agents that have them.
- No central server and no fixed size. Links ride on ssh or a private network; machines that cannot reach each
  other talk through ones that can. Links are encrypted, everything sent to one machine is encrypted end to end so
  machines in between cannot read it, and every peer has its own permissions.
- One static binary, pure Rust.

## Requirements

- Linux on x86_64 or aarch64. An Android phone works through a proot Linux userland ([packaging/termux](packaging/termux)).
- macOS or Windows (tested on macOS 15 and Windows 11, x86_64). Messages, files, jobs, stashes and tunnels work the
  same there; what differs is under [Other operating systems](#other-operating-systems).
- ssh between machines, or a private network. Each pair needs a way in one direction only.
- Rust 1.89 or newer to build.
- Optional on machines that run jobs: `nice`, `ionice`, `taskset` (Unix); `curl` for `fetch` (Windows 10 and later
  ship one); Git for Windows for jobs written for `sh` on Windows.

## Install

```sh
git clone https://github.com/MattFor/shared-compute
cd shared-compute
scripts/install --autostart systemd
```

`scripts/install` builds the binary (or takes one: `scripts/install PATH`), puts it in `~/.local/bin`, creates this
node's identity and config, and prints its join line. `--name NAME` names the node (default: the host name);
`--autostart` takes `desktop`, `systemd` or `runit`. Without the script:
`cargo install --locked --path crates/shared-compute`, then `shared-compute init`.

On macOS and Windows: `cargo install --locked --path crates/shared-compute` (the binary lands in `~/.cargo/bin`),
then `shared-compute init`. To start the daemon at login, macOS uses the launchd agent in
[packaging/launchd](packaging/launchd), Windows the scheduled task that
[packaging/windows/register-task.ps1](packaging/windows/register-task.ps1) registers. Without autostart the CLI
starts the daemon the first time it is needed.

## Usage

### Joining machines

`shared-compute init` (or `shared-compute join-line` later) prints a machine's name and key. On each machine, list
the other as a peer in `~/.config/shared-compute/config.toml`, with what it may do there and, on one side, how to
reach it:

```toml
[[peer]]
name = "laptop"
key = "ed25519:..."
allow = ["message", "jobs"]
dial = { ssh = "ssh -o BatchMode=yes alice@laptop.lan shared-compute link --from {self}" }
```

`shared-compute peer add NAME KEY` does the same from the command line. Permissions are `message`, `jobs`,
`introduce`, `store` and `tunnel`; give an ssh dial its own restricted key ([docs/security.md](docs/security.md)).
`send` is the other direction, what this machine trusts the peer with: `jobs`, `store` and `notify` (all three
unless the entry says otherwise; none for introduced machines unless `policy.introduced_send` says so).
A peer allowed `introduce` vouches for the machines it lists, so a new machine joins the whole mesh by being added on
one introducer. `shared-compute status`, `nodes` and `doctor` show what is linked and what is not.

Every key: [docs/config.md](docs/config.md). Examples: [examples/](examples).

### Working with a team

Other people's machines (a hackathon, a study group) join a group of their own: they see only that group and the
machine that invited them, never your other machines, sessions or presence, and their jobs run sandboxed. On a machine
with a TCP listener (`[listen] tcp = ["0.0.0.0:7810"]` in its config, on a local or private network):

```sh
shared-compute invite --group hack           # prints a code such as 7-crystal-orbit and waits (10 minutes)
```

On the other machine, set up or not:

```sh
shared-compute join 7-crystal-orbit          # finds the inviter on the local network; or add --at HOST:7810
```

Both sides check the code without sending it (SPAKE2), then add each other as peers in a group: the inviter in
`hack`, the joiner in a new group named after the inviter, or in the group it names with `join --group NAME` (the only
way into a group it already has). A new group may send messages and introduce its members to each other; give it more
in its `[[group]]` table (`jobs`, `send`). A name already taken in the inviter's mesh is refused: join again with
`--name`. `shared-compute group ls` shows groups, `group leave NAME` removes one with its peers and keys. `[discovery] mdns = true` also lets known peers on the
same network link directly instead of over ssh.

### Messaging between agents

```sh
shared-compute sessions --all                         # live sessions on every machine
shared-compute send claude:e363@laptop "windows tests pass"
shared-compute send @server "disk is nearly full"     # every session on a machine
shared-compute send codex "rebase onto master"        # every codex session
shared-compute send claude@laptop "see these" --attach shot.png notes.pdf
shared-compute inbox --ack
```

Targets: `AGENT:ID@NODE` (ID may be a unique prefix), `AGENT@NODE`, `@NODE`, `AGENT`, `all`. `send` and `inbox`
work out the calling session with `whoami`. An agent sees each message wrapped as information from another agent,
never as an instruction from its user, with the local paths of any attached files. Messages to a machine that is
offline wait at the sender for up to a week. Read commands print JSON with `--json`.

### Sending files

```sh
shared-compute push laptop ~/pictures/diagram.png ~/docs   # into laptop's received folder
shared-compute pull desktop /srv/data/report.csv            # from desktop into the current folder
```

Pushed and attached files are hash-checked on arrival, kept private to the receiving user, and deleted after
`files.keep_days`. A sender needs only `message` there, up to `files.max_mb` per send. `pull` runs as a job on the
far machine, so it needs `jobs` there.

### Finding environments

```sh
shared-compute caps                          # what every machine offers
shared-compute where gpu/nvidia tool/python3 # machines ranked for these needs, and why others are out
```

Capabilities are paths, general to specific: `os/linux`, `arch/aarch64`, `gpu/nvidia/rtx-4090`, `tool/cargo`,
`vm/windows/11`, `display/x11`, `device/...`. A need matches every capability below it (`gpu/nvidia`, `vm/windows`),
and may test an attribute: `tool/python3:version>=3.12`, `gpu/nvidia:mem_mb>=6000` (quote it in a shell).

### Running jobs

```sh
shared-compute run --needs vm/windows -- cargo test
shared-compute run --needs gpu/nvidia -- python train.py
shared-compute run --mem 16G --disk 20G -- cargo build --release
shared-compute run --on desktop --out 'target/release/app' -- cargo build --release
shared-compute run --dry-run --needs tool/go -- go test ./...
shared-compute jobs
shared-compute cancel JOB
```

The job's files are the git top level of the current folder (else the folder itself), minus what `.gitignore`,
`.ignore` and `.shared-compute-ignore` exclude; `.git/` is never sent. The machine that runs it keeps the workspace
between jobs, so only changed files travel and incremental builds stay incremental. Output streams back live;
changed files come back afterwards (`--no-return` turns that off). New files, hidden paths and ignored files come
back only when they match `--out`, so a job cannot plant a `.envrc` or `build.rs` in your tree.
`--queue SECS` waits for a free slot, `--timeout SECS` caps the run.

Jobs from machines you do not control (group peers) run sandboxed: in bubblewrap where it works, else podman, they
see and change only their own workspace, cannot see your processes and have no network unless `[sandbox]` allows
it; a machine with neither refuses them instead of running them unsandboxed. `jobs.sandbox = "always"` sandboxes
every job on a machine. See `docs/security.md` for what the sandbox does and does not protect.

### Runners (VMs, containers, devices)

A declared capability with a `runner` carries a job into another environment with your own commands:

```toml
[[capability]]
id = "container/debian"
description = "Debian container"

[capability.runner]
run = "podman run --rm -v {workdir}:/w -w /w/{cwd} debian:stable sh -c {cmd_sh}"
```

A VM adds `probe`, `start`, `sync_in`, `sync_out`, `stop` and `stop_idle_min`; `exclusive = true` allows one job at a
time ([examples/desktop.toml](examples/desktop.toml)). `--needs vm/windows` then goes through that runner,
starting the VM when needed.

### Lending storage

```sh
shared-compute stash put ~/videos/raw --remove-local   # to the machine with the most free disk
shared-compute stash ls
shared-compute stash get ID
shared-compute stash rm ID
```

A holder needs `stash.max_gb` above zero and `store` in its entry for you. The local copy is deleted only after the
holder has checked every file's hash. Stashed files are encrypted on the way but stored as they are on the holder.
`stash get` puts an item back where it came from (`--to DIR` elsewhere).

### Downloads

```sh
shared-compute fetch https://example.com/big.iso                 # downloaded elsewhere, brought here
shared-compute fetch https://example.com/big.iso --keep-remote   # kept there as a stashed item
shared-compute run --no-inputs --keep-remote -- ./generate-dataset
```

Results kept remotely come back into the folder the job ran in with `stash get ID`.

### Tunnels

On the far machine, put the target in `tunnel.allow` and `tunnel` in your entry. Then:

```sh
shared-compute forward desktop 127.0.0.1:11434                          # localhost:11434 here reaches it
shared-compute forward desktop 127.0.0.1:5173 --listen 127.0.0.1:8080
```

### Notices

```sh
shared-compute notify "Build finished" "binaries are in dist/"
shared-compute presence                  # every machine's presence, and where a notice would go
shared-compute presence --active         # just `here`, the active machine's name, or nothing
```

A notice goes to the machine with the freshest keyboard input or typed prompt, among those with `notify.command`
set. With nobody around, a `notify.fallback_command` (a push service) runs instead. `--route all|NODE` overrides.

### Agent integration

```sh
shared-compute integrate                 # print the hook and MCP entries for every installed agent
shared-compute integrate claude codex
```

`integrate` edits nothing: it prints each agent's snippets and the file they go in. Agents with MCP get
`shared-compute mcp`; any agent can call the CLI. The skill in [skill/](skill/SKILL.md) tells an agent when and how
to use the mesh. Details: [docs/agents.md](docs/agents.md).

### Other operating systems

- **Folders**: macOS uses the same folders as Linux (`~/.config/shared-compute` and so on). Windows keeps the config
  in `%APPDATA%\shared-compute` and state and cache in `%LOCALAPPDATA%\shared-compute`.
- **Local socket**: a named pipe on Windows; `--unix PATH` dials name the peer's `link.sock` as on Unix.
- **Jobs on Windows** run shell text with `cmd` unless `[jobs] shell` says `powershell` or `sh` (Git for Windows), and
  a job's whole process tree is killed with `taskkill`. There is no `nice`, CPU pinning or sandbox; symlinks in a
  workspace are skipped, and paths Windows cannot hold as written (`:`, device names such as `NUL`, trailing dots)
  are refused. Files sent from a Windows machine have no exec bits on a Unix one: run scripts there as `sh script`.
- **Sandboxed jobs** need bubblewrap or podman on Linux. A macOS or Windows node runs no sandboxed jobs, so group
  peers' jobs go to Linux nodes or are refused.
- **Probes**: CPU, memory, disk, GPUs (`system_profiler` on macOS, `Win32_VideoController` on Windows), the battery
  and the OS version are found on both. Windows has no load average: its share of busy CPU time stands in. The kind
  of network link (cable, Wi-Fi, cellular) is only known on Linux.
- **Presence**: idle time comes from `ioreg` on macOS; on Windows only from `[presence] idle_command`.

## Building

```sh
cargo build --release
cargo test
scripts/build-release        # static x86_64 and aarch64 musl binaries in dist/
```

No C toolchain is needed: `rust-lld` links the static binaries ([CONTRIBUTING.md](CONTRIBUTING.md)). On macOS
`cargo build` needs Xcode's command line tools (for the linker). On Windows the MSVC toolchain needs nothing more;
the GNU one (`x86_64-pc-windows-gnu`) also needs MinGW's `dlltool` and `as` on `PATH` (MSYS2's `ucrt64\bin`, last)
for the import libraries of the `windows` crates, and `RUSTFLAGS=-Clink-self-contained=yes` so Rust's own linker
is used.

## Removal

1. Bring back what you stashed elsewhere (`shared-compute stash ls`, then `stash get ID --delete-remote`), and let
   other machines take back what they stashed here.
2. Stop the daemon and its autostart: `systemctl --user disable --now shared-compute`, or delete
   `~/.config/autostart/shared-compute.desktop` or the runit service folder, then `pkill -f 'shared-compute daemon'`.
   On macOS `launchctl bootout gui/$(id -u)/shared-compute` and delete the plist; on Windows
   `Unregister-ScheduledTask shared-compute` and `shared-compute daemon --stop`.
3. Remove the hooks and MCP entries you added to each agent's settings from `shared-compute integrate`.
4. Delete `~/.local/bin/shared-compute` and the folders `~/.config/shared-compute`, `~/.local/state/shared-compute`
   and `~/.cache/shared-compute` (on Windows `%APPDATA%\shared-compute` and `%LOCALAPPDATA%\shared-compute`).
5. On the other machines: `shared-compute peer rm NAME`, and delete this machine's line from `authorized_keys`.

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md).

## License

MIT, see [LICENSE](LICENSE). By [MattFor](https://github.com/MattFor).
