# Shared Compute

[![CI](https://github.com/MattFor/shared-compute/actions/workflows/ci.yml/badge.svg)](https://github.com/MattFor/shared-compute/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

Mesh daemon and CLI that lets coding agents on many machines message each other and run jobs on the machine with the best environment.

## Features

- Agents on different machines send messages to each other, to one session or to all of them, with files attached.
- `run --needs vm/windows -- cargo test` runs the tests on a machine that has a Windows VM. `--needs gpu/nvidia` finds a machine with a GPU. Only changed files go there, and changed files come back.
- A machine with little free disk can stash files on another machine. Large downloads can run on a machine with a faster connection.
- Machines connect over ssh or a private network, with no central server. Data sent to a machine is end-to-end encrypted, and each machine sets what the others can do on it.
- Teammates join with a one-time code. They see only their own group, and their jobs run in a sandbox.
- Any agent can use it through the CLI, an MCP server, a skill or hooks. It runs on Linux, macOS and Windows.

## Install

```sh
git clone https://github.com/MattFor/shared-compute
cd shared-compute
scripts/install --autostart systemd   # or desktop, runit
```

`scripts/install` needs Rust 1.89 or newer. It puts `shared-compute` in `~/.local/bin` and shows this machine's join line. The other machines need this line. On macOS and Windows, run `cargo install --locked --path crates/shared-compute`, then `shared-compute init`. The [guide](docs/guide.md) has the requirements, the removal steps and the autostart setup for macOS and Windows.

## Usage

On each machine, add the other machine with `shared-compute peer add NAME KEY --allow message,jobs`. On one of the two, also give `--ssh` and the command that connects to the other machine. `stash` also needs `store`, and `forward` needs `tunnel` ([joining machines](docs/guide.md#joining-machines)). Then:

```sh
shared-compute sessions --all                          # agent sessions on every machine
shared-compute send claude@laptop "tests pass" --attach shot.png
shared-compute run --needs vm/windows -- cargo test    # wherever a Windows VM is
shared-compute run --needs gpu/nvidia -- python train.py
shared-compute agent --on server 'Why is the web service down?'   # a coding agent there answers
shared-compute stash put ~/videos/raw --remove-local   # to the machine with the most free disk
shared-compute forward desktop 127.0.0.1:11434         # desktop's port 11434, reachable here
```

`shared-compute integrate` shows the hook and MCP entries for your agents. The [skill](skills/shared-compute/SKILL.md) tells agents when to use the mesh. The [guide](docs/guide.md) has all other usage. Each config key is in [config.md](docs/config.md), the agent setup is in [agents.md](docs/agents.md), and the security model is in [security.md](docs/security.md).

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md).

## License

MIT, see [LICENSE](LICENSE). By [MattFor](https://github.com/MattFor).
