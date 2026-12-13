# Shared Compute

[![CI](https://github.com/MattFor/shared-compute/actions/workflows/ci.yml/badge.svg)](https://github.com/MattFor/shared-compute/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

Mesh daemon and CLI that lets coding agents on many machines message each other and run jobs on the machine with the best suited environment.

![A terminal session against three scratch nodes on one machine: agent sessions on desktop, laptop and server, a cargo test placed on laptop, and a message that server's session reads](docs/images/cli-session.png)

## Features

- Agents on different machines send messages to each other, to one session or to all of them, with files attached.
- `run --needs vm/windows -- cargo test` runs the tests on a machine that has a Windows VM. `--needs gpu/nvidia` finds a machine with a GPU. Only changed files go there, and changed files come back.
- Agents share short notes per project, and a project folder can be compared or kept in step between your own machines.
- A machine with little free disk can stash files on another machine. Large downloads can run on a machine with a faster connection.
- Machines connect over ssh or a private network, with no central server. Data sent to a machine is end-to-end encrypted, and each machine sets what the others can do on it.
- Teammates join with a short code, and one code can admit several machines. They see only their own group, their jobs run in a sandbox, and each group has its own rights and limits.
- Any agent can use it through the CLI, an MCP server, a skill, hooks or the Claude Code plugin. It runs on Linux, macOS and Windows.

## Install

```sh
git clone https://github.com/MattFor/shared-compute
cd shared-compute
scripts/install --autostart systemd   # or desktop, runit
```

`scripts/install` needs Rust 1.89 or newer; without Rust, take a binary from the [releases](https://github.com/MattFor/shared-compute/releases/latest) ([guide](docs/guide.md#install)). It puts `shared-compute` in `~/.local/bin` and prints this machine's join line, with the KEY the other machines need. On macOS and Windows, run `cargo install --locked --path crates/shared-compute`, then `shared-compute init`. The [guide](docs/guide.md) has the requirements, the removal steps and the autostart setup for macOS and Windows.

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
