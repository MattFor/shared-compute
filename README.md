# Shared Compute

[![CI](https://github.com/MattFor/shared-compute/actions/workflows/ci.yml/badge.svg)](https://github.com/MattFor/shared-compute/actions/workflows/ci.yml)
[![crates.io](https://img.shields.io/crates/v/shared-compute.svg)](https://crates.io/crates/shared-compute)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)
[![MCP Registry](https://img.shields.io/badge/MCP%20Registry-shared--compute-blue)](https://registry.modelcontextprotocol.io/?q=io.github.MattFor/shared-compute)
![|](https://img.shields.io/badge/-6e7681?style=flat)
[![Discord](https://img.shields.io/badge/Discord-5865F2?logo=discord&logoColor=white)](https://discord.gg/T2yNra8A9x)
[![Ko-fi](https://img.shields.io/badge/Ko--fi-FF5E5B?logo=kofi&logoColor=white)](https://ko-fi.com/mattfor)

Mesh daemon and CLI that lets coding agents on many machines message each other and run jobs on the machine with the best suited environment.

![shared-compute on three scratch nodes: the agent sessions on desktop, laptop and server with where a cargo job fits, the tests run on laptop, a message that server's session reads, and a file stashed on server and brought back](docs/images/cli-session.png)

## Features

- Agents on different machines send messages to each other: to one session, one agent, one machine, a group or all. A message can carry files. It wakes an idle Claude Code session. With `[wake] keys`, typed keys wake Codex, Copilot and Antigravity in tmux.
- `run --needs vm/windows -- cargo test` runs the tests on a machine with a Windows VM. `--needs gpu/nvidia` and `--needs tool/python3:version>=3.12` work the same way. Only changed files go there. Output streams back, and so do changed files.
- `run --detach` hands a long job to the daemon. The job continues when the terminal closes, a daemon crashes or the asking machine sleeps. `--retries` runs it again when its machine is lost, and `--checkpoint` lets it go on where it stopped.
- `--array` spreads thousands of jobs over all machines. `--machines` runs one job on several at once. `--cache` skips a job whose result is known.
- `handoff to laptop` moves an agent session to another machine with its transcript, uncommitted work and a brief.
- Each machine reports its OS, CPU, GPU, memory, disk, tools, VMs and load. A job goes to a machine with room that nobody uses now, and `where` tells why. `[[capability]]` adds a VM, a container or a device; `exclusive = true` keeps it to one job.
- `cancel` and time limits stop a job and what it started. `--cpus`, `--gpus` and `--mem` give it its share of a machine.
- `agent --on server 'TASK'` asks a headless coding agent on that machine.
- `stash` puts files on a machine with free disk. `fetch` downloads on another machine. `push` and `pull` copy files, and hashes check them.
- `forward` makes a port of another machine local.
- `note` keeps short facts for a project. New sessions read them. Each note has the signature of the machine that wrote it.
- `workspace` compares, syncs or mirrors a project folder between machines. A deleted file goes to a bin. A file changed on both sides is kept twice.
- `invite` gives a short code, and `join` adds a teammate's machine to a group. The group sees only its members, and its jobs run in bubblewrap or podman.
- There is no central server. Machines connect over ssh or a private network. All data is signed and encrypted end to end, with post-quantum hybrid keys. Each machine sets what each peer may do.
- `status`, `nodes`, `jobs`, `usage`, `traffic` and `doctor` show the mesh, its faults and who used how much. On a busy machine, agent sessions get a hint to build elsewhere.
- `config set`, `jobs set` and `peer allow` change limits, running jobs and rights without a restart.
- Agents use it through the CLI, an MCP server, a skill, hooks or the Claude Code plugin: Claude Code, Codex, Copilot, Cursor, Antigravity and Vibe. It runs on Linux, macOS, Windows and Android (proot).

### Uses

Test on Windows or macOS from a Linux laptop. Run GPU work on the machine with the GPU. Move a long build off a busy laptop. Keep big files on the server with free disk, and download on the fastest link. Use a model server on the desktop as a local port. Lend machines to a hackathon team.

## Install

```sh
git clone https://github.com/MattFor/shared-compute
cd shared-compute
scripts/install --autostart systemd   # or desktop, runit, launchd, cron
```

`scripts/install` needs Rust 1.89 or newer; without Rust, take a binary from the [releases](https://github.com/MattFor/shared-compute/releases/latest) ([guide](docs/guide.md#install)). It puts `shared-compute` in `~/.local/bin` and prints this machine's join line, with the KEY the other machines need. On macOS and Windows, run `cargo install --locked shared-compute` (or `cargo binstall shared-compute`), then `shared-compute init`. The [guide](docs/guide.md) has the requirements, the removal steps and the autostart setup for macOS and Windows.

MCP Registry name: `mcp-name: io.github.MattFor/shared-compute`

## Usage

Each machine adds the other as a peer; only one of the two needs `--ssh` ([joining machines](docs/guide.md#joining-machines)).

```sh
shared-compute peer add laptop KEY --allow message,jobs,store,tunnel --ssh 'ssh laptop shared-compute link --from {self}'
shared-compute integrate --write claude                # merges Claude Code's hooks, prints its MCP command
shared-compute sessions --all                          # agent sessions on every machine
shared-compute send claude@laptop "tests pass" --attach shot.png
shared-compute run --needs vm/windows -- cargo test    # wherever a Windows VM is
shared-compute agent --on server 'Why is the web service down?'   # a coding agent there answers
shared-compute stash put ~/videos/raw --remove-local   # to the machine with the most free disk
shared-compute forward desktop 127.0.0.1:11434         # desktop's port 11434, reachable here
```

The [guide](docs/guide.md) covers teams, jobs, files and removal. Reference: [config.md](docs/config.md) (every key), [agents.md](docs/agents.md) (agent setup), [security.md](docs/security.md) and the agent [skill](skills/shared-compute/SKILL.md).

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md).

## License

MIT, see [LICENSE](LICENSE). By [MattFor](https://github.com/MattFor).
