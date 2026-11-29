# Shared Compute

[![CI](https://github.com/MattFor/shared-compute/actions/workflows/ci.yml/badge.svg)](https://github.com/MattFor/shared-compute/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

Mesh daemon and CLI that lets coding agents on many machines message each other and run jobs on the machine with the best environment.

## Features

- Agents message each other across machines: one session, every session of an agent, a machine, or everyone, with files attached.
- `run` sends a job to the machine that fits it (a GPU, a Windows or macOS VM, free memory) and syncs only changed files both ways.
- Spare disk, bandwidth and services elsewhere: stash files, download big things, tunnel to a model server.
- Teammates join with a one-time code; they see only their group, and their jobs run sandboxed.
- No server: links over ssh or a private network, end-to-end encrypted, with permissions per machine.
- Works with any agent through its CLI, an MCP server, a skill and hooks. Pure Rust, one binary, Linux, macOS and Windows.

## Install

```sh
git clone https://github.com/MattFor/shared-compute
cd shared-compute
scripts/install --autostart systemd   # or desktop, runit
```

This builds it (Rust 1.89 or newer), creates the machine's key and prints its join line. On macOS and Windows: `cargo install --locked --path crates/shared-compute`, then `shared-compute init`. Requirements, autostart on macOS and Windows, and removal: [docs/guide.md](docs/guide.md).

## Usage

Add each machine to the other with `shared-compute peer add NAME KEY` (the key is in its join line), then:

```sh
shared-compute sessions --all                          # agent sessions on every machine
shared-compute send claude@laptop "tests pass" --attach shot.png
shared-compute run --needs vm/windows -- cargo test    # wherever a Windows VM is
shared-compute run --needs gpu/nvidia -- python train.py
shared-compute stash put ~/videos/raw --remove-local   # to the machine with the most free disk
shared-compute forward desktop 127.0.0.1:11434         # another machine's model server, here
```

`shared-compute integrate` prints the hook and MCP entries for your agents; the [skill](skill/SKILL.md) tells them when to use the mesh.

More: [guide](docs/guide.md), [configuration](docs/config.md), [agents](docs/agents.md), [security](docs/security.md).

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md).

## License

MIT, see [LICENSE](LICENSE). By [MattFor](https://github.com/MattFor).
