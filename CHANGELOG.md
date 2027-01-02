# Changelog

## [Unreleased]

### Added

- Detached jobs: `run --detach` hands a job to the daemon and returns at once.
  - The job goes on when its terminal or agent session ends, when a daemon crashes, restarts or is updated, and while
    the machine that asked for it sleeps or is off (up to a day, `jobs.detach_grace_s`). Podman and Windows jobs end
    with the daemon of their machine.
  - `jobs log JOB [--follow]` shows its output. `jobs wait JOB...` waits and returns its exit code.
  - `cancel JOB` ends it. `daemon --stop` leaves the jobs of this machine that run on it alone.
  - `--retries N` runs it again after a lost machine or a broken transfer, never after a failure of the command itself.
  - `--after JOB` starts it when other jobs have succeeded.
  - `--priority N` puts it before others. Within one priority, the agent sessions take turns.
  - The agent session that started it gets a message when it ends. `--quiet` turns that off.
- Job arrays: `run --detach --array N` or `--each FILE` starts up to 10,000 jobs, spread over every machine with room.
  Each has `SC_ITEM`, `SC_INDEX` and `SC_COUNT`, and `{}` in the command stands for the item. `jobs items JOB --failed`
  lists the items that failed, for another run.
- `run --detach --machines N` runs one job on several own machines at once, for example a training over two GPU machines.
  All start together or none does, and the first failure ends all. Each has its number in `SC_RANK`. Programs reach the
  first one at `SC_MASTER_ADDR:SC_MASTER_PORT`, also from another network.
- `run --cache` does not run a job whose result is known: same command, files and settings, and an exit code of 0 in the
  last 7 days (`--cache=AGE` for another limit). The kept output and files come back at once. While the same job still
  runs, the second one follows it. `jobs cache` lists the kept results, `jobs cache clear` removes them, and
  `jobs.cache_gb` limits them.
- `run --detach --checkpoint` lets a long job go on where it stopped, on any machine. The command saves its state in the
  folder `$SC_CHECKPOINT`, and the next run gets the last copy. `--checkpoint-from JOB` starts a new job from the copy of
  an older one. `jobs.checkpoint_s` and `jobs.checkpoint_max_mb` set how often and how much.
- `jobs set JOB` changes a job while it runs: retries, priority, time limit, jobs at once, and how long it waits for a
  silent machine.
- `handoff to NODE` hands one agent session over to another own machine: transcript, uncommitted work, unread messages
  and a brief for the successor. With the name of the machine itself it opens a fresh successor there.
  - Until the successor has opened, nothing changes for the old session. An error names the step that failed.
  - A Claude Code session in tmux ends by itself once its successor works. This holds for `handoff now` and the move at
    a low battery too, unless the session works or a person types in it. `--keep`, `handoff keep` or
    `handoff.end_old = false` leaves it open.
  - `--model` picks the model of the successor. `--wait` sets how long a silent machine is waited for.
  - For 7 days, messages to the old session go to the successor.
  - A Codex session keeps its history when it moves.
- `run --cpus N` and `--gpus N` give a job its share of a big machine. `jobs.max_cpus_per_job` sets the most.
- `group set NAME --max-gpus N` limits the GPUs that all jobs of a group hold at once.
- `usage` shows who used how much: jobs, run time, CPU time, GPU time and peak memory by session, machine, group,
  command or day. `--all` asks the other own machines too.
- `run --shared` runs jobs of the same files side by side in one copy of the folder.
- `drain` stops a machine from taking new jobs before maintenance. `--wait SECS` waits for the running ones.
- `jobs.enforce_mem` holds a job to its `--mem` on Linux with systemd. Off by default.
- `run`, `jobs` and the MCP results show the CPU time and peak memory of a job on Linux.
- A daemon that fails starts again by itself. `status` and `doctor` say when, why, and which jobs were lost.
- MCP: `adjust_job` changes a running job, and `settings` reads and changes the limits and waiting times of this machine.
  `usage` gives the report. `run_job` takes `detach`, `retries`, `items`, `parallel`, `after`, `lost_after_s`,
  `priority`, `cpus`, `gpus`, `shared`, `cache`, `checkpoint` and `machines`.

### Changed

- `config set` applies every key at once. No key needs a restart of the daemon any more.
- Large job inputs and outputs move about four times as fast on a fast link.
- Plain output of a job arrives several times as fast.
- A new file that no `--out` names stays on the other machine. Before, its content travelled and was thrown away.
- A machine with several equal GPUs runs one GPU job on each. Before, it ran one at a time, or all on the same GPU.
- A paused terminal or a slow disk slows a job down. Before, the job stopped at 64 MiB of waiting data.
- `handoff now` waits until everything has arrived, and tries the next machine when one cannot open the session.
- Tunnels and `jobs wait` give up on a silent machine sooner.
- A member of a group can introduce 64 machines, up from 32.
- `jobs` shows why a job waits or failed.
- The daemon and its jobs may have up to 10,240 files open. Before, macOS gave them 256 and systemd 1,024.
- The systemd unit keeps jobs alive when the daemon fails. `scripts/install PATH --autostart systemd` updates it.

### Fixed

- `run` no longer waits without end when the daemon of the other machine restarts.
- An internal error in one job or link no longer stops the daemon.
- Results of two jobs that change one file at the same moment no longer replace each other without a note.
- A damaged state file or a full disk no longer stops the daemon from starting. The file moves to `damaged` in the state
  folder.
- One slow machine no longer holds up the traffic to all others, and no longer blocks messages through a relay.
- A second daemon on the same identity key stops with a clear error. Before, the two closed each other's links.
- Windows machines no longer offer to take agent sessions, which they cannot open.
- A handover says when the files of the folder stayed behind, and why. Before, only the new session was told.
- Large files of a job no longer block the other work of the daemon.
- The daemon no longer keeps a little memory for each job without input files.
- Jobs no longer fail with `taskset: failed to set pid's affinity` while a virtual machine or another program has some of
  the CPUs for itself.

## [1.1.1] - 21:26 CET 27-12-2026

### Added

- Official MCP Registry manifest (`io.github.MattFor/shared-compute`).

### Fixed

- `presence --active` and notices follow a person, not an agent:
  - On X11 the idle time comes from the keyboards and mice of the machine. Input that programs inject (XTEST) and resets
    of the screen saver no longer count. Where that is known, a typed prompt does not count as a second sign.
  - A prompt counts only with a key pressed in a terminal that shows the session, at the time of that key. Task reports,
    messages between agents, schedules, headless runs and `tmux send-keys` do not count. In tmux it counts for the
    machine that the tmux client is on. On macOS and Windows outside tmux, a scheduled prompt still counts.
  - The idle time of another machine counts on after its last report.
  - Two machines with equally fresh signs: `presence --active` prints nothing, and a notice goes to a fallback command.
    With no such command, `priority` decides as before.
  - A prompt typed over ssh from an address of no peer no longer marks the machine it arrives at as in use.

## [1.1.0] - 05:37 CET 22-12-2026

### Added

- Machines on different networks join with one code: `invite --hub HOST` prints one like
  `48213-crystal-orbit-maple@hub.example.org`. Somebody runs `shared-compute hub` on a machine with an address on the
  internet; nobody else opens a port. The hub cannot read what it carries. Older versions cannot use such a code, and
  1.0.6 does not start with a config that names a hub in a `dial`.
- Agents set up machines by themselves: `where` names a machine that lacks only a tool, a job installs it there, and the
  machine offers it as soon as the job ends. `find_environment` (MCP) lists it as `missing`, and the skill says how.
- Machines say what an agent needs to set them up: `caps` lists each package manager with its install command
  (`pkg/NAME`), and on Linux the distribution and C library.
- Root for jobs, where you allow it, on Linux, macOS and Windows: `shared-compute allow-root` prints the steps for your
  system (sudo, doas or a scheduled task). The machine then offers `root/METHOD`. Off by default; agents cannot turn it
  on. A cancel and the time limit stop such commands too.
- `shared-compute as-admin COMMAND` (Windows) runs a command as administrator without a prompt, once you allowed it.
- `scripts/install` needs no bash, comes with the release archives, and starts the daemon with launchd or cron too
  (`--autostart launchd`, `cron`), so it works with any init system.
- `where` and `run --dry-run` end with the machine the job goes to now.
- `rea` (REA) is a default job tool, so `where tool/rea` finds the machines that have it.
- Release files have a build attestation. `gh attestation verify FILE -R MattFor/shared-compute` checks one.

### Changed

- `join` goes on when the network drops it: it tries again for a minute and finishes a join that was cut off half-way.
  A lost connection no longer counts as a wrong code, three of which close an invite.
- Machines of a team find each other again after an address changed or a laptop moved to another network. While a
  machine has a team and listens, it tells the local network its name and a fingerprint of its key (mDNS).
  `[discovery] group_mdns = false` turns that off.
- A laptop that changes networks has its links back in seconds, not after a minute.
- `invite --listen` works on every network the machine joins later, so port 7810 is open there too. It listens only on
  private addresses, as before. `invite --listen ADDR` opens one address only. 1.0.6 does not start with the entry it
  writes (`private:7810` in `[listen] tcp`).
- `[listen] tcp` and `[discovery]` follow `daemon --reload`: a listener opens and closes without a restart.
- `join CODE --name NAME` also renames a machine that no other machine knows yet, such as one just refused for its name.
- `status` and `doctor` show the start of a machine's key, not all 3,500 characters. `status --json` and `join-line`
  keep the whole key.
- `daemon --reload`, `config set`, `status` and `doctor` name the settings that wait for a restart of the daemon.
- The daemon uses far less CPU on a machine with many agent sessions: it reads each session file once per look.
- The inbox file stays small: that a session read a message no longer writes the message again.

### Fixed

- Programs installed while the daemon runs are found without a restart, on Windows too: jobs get a fresh `PATH`.
- Jobs also look for `python`, `git`, `swift` and `pwsh`. A config from an older version keeps its own list: delete its
  `probe_tools` line to get the new one.
- Windows: jobs start programs that are `.cmd` files, such as those of npm, and find the `sh` of Git.
- Windows no longer offers `python` when it is only the Microsoft Store's placeholder, nor macOS `gcc` when it is clang.
- Sandboxed jobs can read the program stores of NixOS and Guix.
- `send --reply ID` also answers a message that came before the daemon restarted.
- The daemon no longer freezes, or hangs at its start, while the X server or the session bus does not answer. It waits a
  second at most.
- Reading a folder's uncommitted work for a handoff runs no clean filter with an unusual name either. When git cannot
  list every filter, the work is not read.
- Machines of a group no longer learn which of your own machines take handoffs.
- A sender's agent name can no longer put words next to a message: the message then shows as from the machine only.
- An old announcement, sent again, no longer lets unsigned notes in under the name of a machine that signs its notes.
- The output of a job that still runs is marked as data, not instructions, like that of a finished job (MCP
  `job_result`).
- A neighbour hears at once that a machine has room again, also when the room changed twice in a short time.
- The battery of a wireless mouse or headset no longer counts as the machine's own. It made a laptop on mains power
  rank lower for jobs.
- Jobs: a run ends with the reason when the other machine stopped its job while this one slept, or when the daemon
  there crashed. It waited until its time limit.
- Jobs: a time limit or a cancel ends a job also while its output or its files wait on a link that does not take them.
- Jobs: the last output of a command arrives whole on a slow link. What waited over 2 seconds was dropped, and nothing
  said so. A cancel during that wait counts as a cancel.
- Jobs: a file that got lost on the way back is reported. The run said nothing.
- Jobs: a folder that became a file or a link no longer blocks every later run of the project on the other machine.
- Jobs: an idle VM or container is not stopped while a job of its own machine runs on it, and a job that comes during
  the stop starts it again.
- Jobs: `run --queue` with `--mem` waits for memory on a machine that measures its room. It was refused.
- Handoff: a session that changed its folder moves with its conversation. It arrived as a new session.
- Handoff: a session that went on on both machines keeps both conversations, and its record names the second one.
  Coming back, the shorter one was overwritten.
- Handoff: a session does not open a second time when a machine gets two stop signals, or on a machine where it still
  runs.
- Workspaces: every version that a pass replaces goes into the bin, not only deleted files. A project cloned again to
  the same path could cost the other machine its uncommitted work.
- Workspaces: a pass between a full and an empty folder removes nothing and says so.
- Workspaces: a new ignore rule no longer moves the file to the bin on the other machine.
- Workspaces: a file is safely on disk before the other machine counts it as delivered, a full bin empties its oldest
  passes, and a conflict that cannot complete no longer leaves a new copy at every pass.

## [1.0.6] - 02:20 CET 20-12-2026

### Fixed

- Reading a folder's uncommitted work for a handoff runs no clean filter (such as Git LFS). 1.0.5 could run one on a
  changed file that names it.

## [1.0.5] - 01:21 CET 20-12-2026

### Added

- Agent sessions can move when a machine shuts down (`[handoff]`, off by default). Each live session opens again in
  tmux on the best other own machine. Claude Code resumes its conversation there, in that machine's own default
  permission mode or the one `[handoff] claude_permission_mode` names. This is tested between machines whose home
  folders have the same path. Other agents start fresh with a record of what the session was doing, and the
  uncommitted work waits there as a patch.
  With `tmux` in `tell`, a session that ran in a tmux session opens as a new window of the tmux session of the same
  name. The person gets a notice, a push, a message or a command of their own, as they choose.
  `shared-compute handoff now` and a low battery open the sessions on the other machine too, while the originals
  keep running.

### Fixed

- A notice forwarded to a machine shows as a popup after the person logs in again there, not only as a sound.

## [1.0.4] - 00:27 CET 14-12-2026

### Fixed

- A relay whose write to a closing machine fails no longer drops a message it was halfway through reading.

## [1.0.3] - 23:38 CET 13-12-2026

### Fixed

- A machine that relays between two others now passes on the last messages of a link that one of them closes. Before,
  a stop could still lose a job's cancel on the way.

## [1.0.2] - 22:56 CET 13-12-2026

### Fixed

- The 1.0.1 fix now holds over ssh and exec links too: a stop no longer cuts off the last messages on them, so a job
  on another machine gets its cancel.

## [1.0.1] - 22:11 CET 13-12-2026

### Fixed

- A job on another machine now stops when the daemon that asked for it stops. Before, a job placed just before the
  stop could miss its cancel and run on until `jobs.orphan_grace_s` (60 s by default) ended it.

## [1.0.0] - 18:01 CET 13-12-2026

### Added

- A daemon on each machine and the `shared-compute` CLI. Machines link over ssh or a private network, with no
  central server. Data sent to a machine is signed and end-to-end encrypted, with post-quantum hybrid keys.
- Messages between coding agent sessions on any machine: to one session, an agent, a machine, a group or all of
  them, with files attached. An idle Claude Code session wakes when one arrives. Codex, Copilot and Antigravity
  sessions in tmux can be woken by typed keys (`[wake] keys`).
- `run` sends a command to the machine that meets its needs (`--needs gpu/nvidia`, `vm/windows`,
  `tool/python3:version>=3.12`) and has room for it. Only changed files travel, output streams back, and changed
  files come back. A job on another machine goes on when the daemon that asked for it restarts or crashes: `run`
  connects again, and no output is lost or shown twice (`jobs.resume`, on by default).
- A machine takes jobs by free slots, or by its load (`admit = "load"`): then it starts a job while CPU and memory
  have room. `[[capability]]` declares what a machine offers and how a job starts in it, such as a VM or a
  container; `exclusive = true` allows one job at a time there.
- `status`, `nodes`, `caps`, `where`, `jobs`, `traffic` and `doctor` show the mesh: its links, what each machine
  offers, where a job would run and why, and what is wrong. When this machine is busy, an agent session gets a hint
  to run builds elsewhere.
- `agent` asks a headless coding agent on another machine and prints its answer.
- `stash` lends disk on another machine, `fetch` runs a download on another machine, and `push` and `pull` copy
  files. Stashed and pushed files are checked by their hashes.
- `forward` makes a TCP port of another machine reachable here.
- `note` keeps short facts for a project or for the whole mesh. New sessions see them when they start. Each note
  carries the signature of the machine that wrote it, so no machine can pass one on under another's name.
- `workspace` compares a project folder between two of your own machines, syncs it, or keeps the two in step.
  A removed file goes into a bin, and a file changed on both sides is kept twice. Only the folders in
  `workspace.folders` take part, and none does by default.
- `config get`, `config set` and `config unset` show and change a machine's limits, intervals, switches and folder
  lists, within bounds. `peer allow NAME +RIGHT -RIGHT` changes what one peer may do. Peers, groups and rights stay
  out of `config set`. `daemon --reload` applies a hand edit of `config.toml` without stopping jobs.
- `run`, `fetch`, `push` and `pull` stay out of the hidden folders of the home folder unless you add `--hidden` and
  confirm at a terminal. A linked git work tree there stays open, so agents can work in one.
- Teams: `invite` prints a short code, and `join` adds a machine to a group that sees only its own members. Their
  jobs run in a sandbox (bubblewrap or podman), within the group's rights and limits.
- `cancel` and a time limit end a job with everything it started. Where systemd delegates cgroups to the user, each
  command of a job runs in a cgroup of its own, and the kill ends what it started there; `doctor` says whether that
  is in use. A daemon that a job starts with `daemon --detach` survives the job on purpose.
- Notices go to the machine the person is using, or to a fallback command when nobody is there.
- Hooks, an MCP server and a skill for Claude Code, Codex, Copilot, Cursor, Antigravity and Vibe, and a Claude Code
  plugin. `integrate` merges the hooks and MCP entries into each agent's files, or prints the agent's own command.
- Runs on Linux, macOS and Windows, and on an Android phone through a proot Linux userland.

[1.1.1]: https://github.com/MattFor/shared-compute/releases/tag/v1.1.1
[1.1.0]: https://github.com/MattFor/shared-compute/releases/tag/v1.1.0
[1.0.6]: https://github.com/MattFor/shared-compute/releases/tag/v1.0.6
[1.0.5]: https://github.com/MattFor/shared-compute/releases/tag/v1.0.5
[1.0.4]: https://github.com/MattFor/shared-compute/releases/tag/v1.0.4
[1.0.3]: https://github.com/MattFor/shared-compute/releases/tag/v1.0.3
[1.0.2]: https://github.com/MattFor/shared-compute/releases/tag/v1.0.2
[1.0.1]: https://github.com/MattFor/shared-compute/releases/tag/v1.0.1
[1.0.0]: https://github.com/MattFor/shared-compute/releases/tag/v1.0.0
