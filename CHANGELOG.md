# Changelog

## [Unreleased]

### Added

- A daemon on each machine and the `shared-compute` CLI. Machines link over ssh or a private network, with no
  central server. Data sent to a machine is signed and end-to-end encrypted, with post-quantum hybrid keys.
- Messages between coding agent sessions on any machine: to one session, an agent, a machine, a group or all of
  them, with files attached. An idle Claude Code session wakes when one arrives. Codex, Copilot and Antigravity
  sessions in tmux can be woken by typed keys (`[wake] keys`).
- `run` sends a command to the machine that meets its needs (`--needs gpu/nvidia`, `vm/windows`,
  `tool/python3:version>=3.12`) and has room for it. Only changed files travel, output streams back, and changed
  files come back.
- `agent` asks a headless coding agent on another machine and prints its answer.
- `stash` lends disk on another machine, `fetch` runs a download on another machine, and `push` and `pull` copy
  files. Stashed and pushed files are checked by their hashes.
- `forward` makes a TCP port of another machine reachable here.
- `note` keeps short facts for a project or for the whole mesh. New sessions see them when they start.
- `workspace` compares a project folder between two of your own machines, syncs it, or keeps the two in step.
  A removed file goes into a bin, and a file changed on both sides is kept twice. Only the folders in
  `workspace.folders` take part, and none does by default.
- `config get`, `config set` and `config unset` show and change a machine's limits, intervals, switches and folder
  lists, within bounds. `peer allow NAME +RIGHT -RIGHT` changes what one peer may do. Peers, groups and rights stay
  out of `config set`.
- `run`, `fetch`, `push` and `pull` stay out of the hidden folders of the home folder unless you add `--hidden` and
  confirm at a terminal. A linked git work tree there stays open, so agents can work in one.
- Teams: `invite` prints a short code, and `join` adds a machine to a group that sees only its own members. Their
  jobs run in a sandbox, within the group's rights and limits.
- Notices go to the machine the person is using, or to a fallback command when nobody is there.
- Hooks, an MCP server and a skill for Claude Code, Codex, Copilot, Cursor, Antigravity and Vibe, and a Claude Code
  plugin. `integrate` merges the hooks and MCP entries into each agent's files, or prints the agent's own command.
- Runs on Linux, macOS and Windows, and on an Android phone through a proot Linux userland.
