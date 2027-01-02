# Configuration

Each node reads `config.toml` from its config folder (see [Files](#files)). `shared-compute init` writes one with
the node's name; every other key below is optional and takes its default when left out. Unknown keys are ignored,
so check spelling against this page. Commented examples: [`examples/`](../examples).

After editing `config.toml` by hand, run `shared-compute daemon --reload` to apply changes without stopping running
jobs. If the file fails to load or changes `name`, the daemon prints the error and keeps its previous config.
`[[capability]]`, `stash.dir`, `[tunnel]`, `[env]`, `listen.handshakes_per_minute` and `listen.max_pending` are read only
at the start: they need `shared-compute daemon --restart`, and `shared-compute status` says so.

## Top level

| key    | type   | default                                                     | meaning                                                     |
|--------|--------|-------------------------------------------------------------|-------------------------------------------------------------|
| `name` | string | the host name, lowercased, other characters turned into `-` | This node's name: lowercase kebab-case, unique in the mesh. |

## `[mesh]`

| key           | type    | default  | meaning                                                                                                                                                                                                                  |
|---------------|---------|----------|--------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| `gossip_s`    | integer | `15`     | Heartbeat interval, in seconds; twice that on a metered uplink, but at least twice in each `offline_s`.                                                                                                                  |
| `offline_s`   | integer | `60`     | A node is offline after this many seconds without news; one reached only through relays gets 10 minutes more (DESIGN.md, Routing).                                                                                       |
| `outbox_days` | integer | `7`      | Undelivered messages are dropped after this many days.                                                                                                                                                                   |
| `compression` | string  | `"auto"` | End-to-end compression of what this node sends: `auto` (per body, from the path: `lz4` on fast links, brotli on slow, far, metered or relayed ones, nothing for small or incompressible bodies), `off`, `lz4`, `brotli`. |

## `[policy]`

| key                | type                                | default       | meaning                                                                                                                                                     |
|--------------------|-------------------------------------|---------------|-------------------------------------------------------------------------------------------------------------------------------------------------------------|
| `introduced_allow` | list of [permissions](#permissions) | `["message"]` | What nodes introduced by an introducer may do here.                                                                                                         |
| `introduced_send`  | list of [grants](#grants)           | `[]`          | What this node may send to nodes introduced by an introducer.                                                                                               |
| `node_info_kb`     | integer                             | `960`         | Most KiB of a node's description this node takes or sends, 16 to 960. One introduced name costs about 2.7 KiB: `64` refuses a node with more than about 15. |

## `[jobs]`

| key                   | type            | default   | meaning                                                                                                                                                                                                                                                                                                                                                                           |
|-----------------------|-----------------|-----------|-----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| `admit`               | string          | `"slots"` | How this node decides it can start one more job: `slots` (at most `max_jobs` at once, each on CPUs of its own) or `load` (as many as its measured CPU and memory room allows, within `max_jobs`; see [How many jobs a machine takes](guide.md#how-many-jobs-a-machine-takes)). An unknown value is a config error.                                                                |
| `max_jobs`            | integer         | unset     | Most jobs at once here; `0` never runs jobs. Unset: `2` with `admit = "slots"`, the CPU count with `admit = "load"`. A config written by an older `init` holds `max_jobs = 2`: with `admit = "load"`, delete that line or raise it.                                                                                                                                               |
| `pending_per_origin`  | integer         | `32`      | Most jobs from one origin gathering their manifest or waiting to start. `0` refuses every submission.                                                                                                                                                                                                                                                                             |
| `pending_jobs`        | integer         | `64`      | Most jobs from all origins gathering their manifest or waiting to start. `0` refuses every submission.                                                                                                                                                                                                                                                                            |
| `pending_manifest_mb` | integer         | `256`     | Most estimated manifest data held for jobs that have not started, in MB. The estimate includes 128 bytes per entry plus its path, hash and link text. `0` permits only empty manifests.                                                                                                                                                                                           |
| `cpus_per_job`        | integer         | `0`       | CPUs each job is pinned to; `0` means half the CPUs.                                                                                                                                                                                                                                                                                                                              |
| `max_cpus_per_job`    | integer         | `0`       | Most CPUs a job may ask for with `run --cpus`; `0` means `cpus_per_job`.                                                                                                                                                                                                                                                                                                          |
| `enforce_mem`         | boolean         | `false`   | Hold each job to the memory it asked for (`run --mem`): the kernel ends a job that uses more. Needs jobs in systemd scopes with a memory controller; `doctor` says when it has no effect.                                                                                                                                                                                         |
| `nice`                | integer         | `10`      | Niceness of jobs (Unix; Windows has no `nice`, `ionice` or `taskset`, so jobs there run at normal priority on any CPU).                                                                                                                                                                                                                                                           |
| `auto_place`          | boolean         | `true`    | Whether placement may choose this node without `--on`.                                                                                                                                                                                                                                                                                                                            |
| `workdir`             | string          | `""`      | Workspace root; empty means `<cache>/ws`. A leading `~/` or `$HOME/` is expanded.                                                                                                                                                                                                                                                                                                 |
| `max_upload_mb`       | integer         | `2048`    | Most data sent per job, in MB; a bigger upload is refused.                                                                                                                                                                                                                                                                                                                        |
| `max_download_mb`     | integer         | `2048`    | Most data one job brings back here, in MB, with at most `files.max_files` entries; files past either are skipped, and kept results (`--keep-remote`) over either are not recorded.                                                                                                                                                                                                |
| `orphan_grace_s`      | integer         | `60`      | Kill a job whose origin has been unreachable this many seconds. The same time bounds a restart of the origin (DESIGN.md, Jobs, Restarts): how long an ended job keeps its slot here (from its end; no `max_runtime_s` covers it), how long a new daemon keeps a taken-up job for its client, and how long `run` and the MCP server wait for a new daemon.                         |
| `lost_after_s`        | integer         | `300`     | Seconds without a word from its node after which a detached job with a retry left runs again elsewhere (0: at once). One without a retry left waits up to `detach_grace_s`. `jobs set` changes it for one job.                                                                                                                                                                    |
| `detach_grace_s`      | integer         | `86400`   | The same for a detached job (`run --detach`) of a node outside groups, and how long its results wait here for that node. Such a job that runs here goes on this long while no daemon runs.                                                                                                                                                                                        |
| `gather_s`            | integer         | `120`     | Seconds the machines of one job (`run --machines`) may take to get a slot, the files and the GPUs. When not all are ready by then, all let go, and the job tries again after a pause.                                                                                                                                                                                             |
| `detach_log_mb`       | integer         | `1024`    | Most output kept of one detached job, in MB, on the node that asked and on the one that runs it. Output past it is dropped, and the job goes on. In an array it is for each job: 100 jobs may keep 100 times as much.                                                                                                                                                             |
| `checkpoint_s`        | integer         | `300`     | How often the checkpoint of a job that runs here (`run --checkpoint`) goes to its origin, in seconds, when it changed.                                                                                                                                                                                                                                                            |
| `checkpoint_max_mb`   | integer         | `1024`    | Largest checkpoint of one job, in MB, kept here for a job of this node or sent from here. Past it the older copy stays. `0`: no such job starts or runs here.                                                                                                                                                                                                                     |
| `detach_held_jobs`    | integer         | `256`     | Most detached jobs that ended here and wait for a node that is away. While so many wait, this node takes no new detached job.                                                                                                                                                                                                                                                     |
| `detach_min_free_gb`  | integer         | `5`       | While such a job waits, this node takes no new detached job with less free disk than this, in GB.                                                                                                                                                                                                                                                                                 |
| `detach_days`         | integer         | `14`      | Days a detached job that ended stays listed, with its output.                                                                                                                                                                                                                                                                                                                     |
| `cache_gb`            | integer         | `5`       | Most kept results of `run --cache`, in GB; the oldest go first. A result over a quarter of it is not kept. 0 keeps none.                                                                                                                                                                                                                                                          |
| `usage_days`          | integer         | `90`      | Days that `usage` looks back, in whole months of files of at most 32 MB together. 0 keeps nothing and removes what is there.                                                                                                                                                                                                                                                      |
| `resume`              | boolean         | `true`    | Keep this node's jobs across a restart of either daemon (DESIGN.md, Jobs, Restarts). Both nodes need it. A group peer's job is never kept.                                                                                                                                                                                                                                        |
| `max_runtime_s`       | integer         | `21600`   | Hard ceiling on any job's command, in seconds; the return of its results does not count.                                                                                                                                                                                                                                                                                          |
| `min_mem_mb`          | integer         | `0`       | Refuse a new job while less memory than this is available here, in MB (`MemAvailable` on Linux); `0` never refuses. A running job is not stopped. With `admit = "load"` it is also the least memory kept free from jobs.                                                                                                                                                          |
| `max_load`            | float           | `0.0`     | Refuse a new job while the 1-minute load average here is above this; `0` never refuses. Windows has no load average, and Android hides it (proot-distro shows a fixed value), so there only `min_mem_mb` applies. With `admit = "load"` the CPUs busy over the last seconds stand in where there is no load average.                                                              |
| `weight`              | float           | `1.0`     | Relative per-CPU speed advertised to placement.                                                                                                                                                                                                                                                                                                                                   |
| `probe_tools`         | list of strings | see below | Programs probed as `tool/NAME` with their versions.                                                                                                                                                                                                                                                                                                                               |
| `workspace_max_gb`    | integer         | `50`      | After each job, workspaces beyond this total size are removed, least recently used first; never one in use.                                                                                                                                                                                                                                                                       |
| `sandbox`             | string          | `"group"` | Which jobs run in a sandbox (how: [`[sandbox]`](#sandbox)): `group` (jobs flagged `sandbox`: from a peer with `sandbox = true` or whose group sandboxes, or asked for by their origin), `always` (every job, this node's own in-place runs included), `never` (no sandbox: unflagged jobs run plainly, flagged ones are refused). An unknown value is a config error.             |
| `mcp_here`            | boolean         | `false`   | Whether jobs that MCP tools start (`run_job`, `fetch_url`, `pull_path`) may run on this node. With `false` placement leaves this node out of them and `on` naming it is refused, so a model cannot run commands here through the daemon, outside its own client's permission prompts. `run_agent` never runs on its own node.                                                     |
| `root`                | boolean         | `false`   | Offer `root/METHOD` where a job can run commands as root (Windows: as administrator) without a question ([guide.md](guide.md#root)). It allows nothing by itself: the rule that `shared-compute allow-root` describes does. Never for a sandboxed job or one from a group. Only a person changes it, in this file.                                                                |
| `shell`               | string          | `"auto"`  | What runs a job given as shell text on Windows: `auto` or `cmd` (`cmd /D /S /C`, the text as written), `powershell` (`powershell -NoProfile -NonInteractive -Command`), `sh` (a `sh` on `PATH`, else Git for Windows' `C:\Program Files\Git\bin\sh.exe`). On Unix shell text always runs with `sh -c`. Jobs given as a command line (`run -- PROG ARGS`) run directly everywhere. |

`probe_tools` defaults to `cargo`, `rustc`, `python3`, `node`, `bun`, `deno`, `go`, `java`, `dotnet`, `gcc`,
`clang`, `swift`, `cmake`, `make`, `git`, `pwsh`, `docker`, `podman`, `ollama`, `php`, `uv`, `curl`, `rea`, and
`python` (the name on Windows). Setting it replaces the whole list; keep `curl` in it, or `fetch` finds no node. Package
managers are found without it, as `pkg/NAME`. `init` writes the list into the file, so a config from an older version
keeps its shorter one: delete the line to get the default.

## `[sandbox]`

How sandboxed jobs are contained: they see and change nothing here but their workspace (see `docs/security.md`,
Sandboxed jobs, for what that does and does not cover).

| key        | type            | default                                  | meaning                                                                                                                                                                                                                                                                                                                                                                                                                                              |
|------------|-----------------|------------------------------------------|------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| `backend`  | string          | `"auto"`                                 | `bwrap` (bubblewrap), `podman`, `none` (refuse sandboxed jobs) or `auto` (bubblewrap, then podman). A backend is used only when this node's probe found it working (it then advertises `sandbox/bwrap` or `sandbox/podman`; podman needs cgroup v2 with the `memory`, `pids` and `cpu` controllers delegated, a systemd user session, and `[sandbox] image` already pulled locally); without one, sandboxed jobs are refused, never run unsandboxed. |
| `network`  | boolean         | `false`                                  | Let sandboxed jobs use the network: bubblewrap shares this machine's (loopback services included); podman uses its default network (pasta with podman 5), which reaches the internet, the LAN and this machine's services on other addresses than loopback, but not loopback-only ones.                                                                                                                                                              |
| `ro_binds` | list of strings | system folders, see below                | Paths bound read-only into a bubblewrap sandbox; missing ones are skipped. Absolute, or starting with `~/`. Add toolchains that live in the home folder (`~/.rustup`, `~/.cargo/bin`) here: nothing else of it is visible.                                                                                                                                                                                                                           |
| `image`    | string          | `"docker.io/library/debian:stable-slim"` | podman image for sandboxed jobs. It must contain the toolchains the jobs need and be pulled on this node first (`podman run` uses `--pull=never`, and a node without it lists `sandbox/podman` as down).                                                                                                                                                                                                                                             |
| `mem_mb`   | integer         | `0`                                      | Memory cap in MB; `0` means half of this machine's memory. With bubblewrap it is each process's address space (`prlimit --as`), not the job's total; with podman, the container's total memory, plus as much again in swap (podman's default).                                                                                                                                                                                                       |
| `pids`     | integer         | `4096`                                   | Most processes and threads in one sandboxed job (`prlimit --nproc` inside bubblewrap, `--pids-limit` with podman); `0` means no limit.                                                                                                                                                                                                                                                                                                               |

`ro_binds` defaults to `/usr`, `/bin`, `/sbin`, `/lib`, `/lib32`, `/lib64`, `/libx32` and, from `/etc`, `alternatives`,
`ca-certificates`, `group`, `hosts`, `ld.so.cache`, `ld.so.conf`, `ld.so.conf.d`, `localtime`, `nsswitch.conf`,
`os-release`, `passwd`, `pki`, `profile.d`, `resolv.conf`, `ssl`. Setting it replaces the whole list. The two caps
need `prlimit` (util-linux) and `env` on a bound path (the job's variables are set after the limits, through `env`);
without them bubblewrap jobs run uncapped.

## `[stash]`

| key           | type    | default | meaning                                                                                     |
|---------------|---------|---------|---------------------------------------------------------------------------------------------|
| `max_gb`      | integer | `0`     | Most this node holds for others, in GB; `0` holds nothing.                                  |
| `min_free_gb` | integer | `20`    | Refuse a stash that would leave less free disk than this, in GB.                            |
| `dir`         | string  | `""`    | Folder for held files; empty means `<cache>/stash`. A leading `~/` or `$HOME/` is expanded. |

## `[files]`

Files sent here with a message (`send --attach`) or by `push`. They land in `<cache>/received/<node>/<id>/`, readable
only by the daemon's user.

| key         | type    | default | meaning                                                                                    |
|-------------|---------|---------|--------------------------------------------------------------------------------------------|
| `max_mb`    | integer | `256`   | Largest set of files one send may bring here, in MB. Needs only `message` from the sender. |
| `max_files` | integer | `10000` | Most entries (files, folders, links) one send may bring here.                              |
| `keep_days` | integer | `30`    | Received files older than this many days are deleted; `0` keeps them.                      |

## `[tunnel]`

| key     | type            | default | meaning                                                                                         |
|---------|-----------------|---------|-------------------------------------------------------------------------------------------------|
| `allow` | list of strings | `[]`    | `host:port` targets that peers allowed `tunnel` may reach through this node; empty allows none. |

## `[network]`

| key               | type            | default | meaning                                                                                                                                                                                                                                                                                                                      |
|-------------------|-----------------|---------|------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| `metered`         | string          | `""`    | Whether this node's uplink costs by the byte: empty or `auto` (the system's view: NetworkManager where present, cellular interfaces otherwise), `yes`, `no`. A metered end makes paths to and from this node use the strongest compression, placement avoid moving much data over them, and heartbeats go out half as often. |
| `cellular_ifaces` | list of strings | `[]`    | Interface names or prefixes to treat as cellular or a phone hotspot, for systems that cannot tell (`wwan`, `rmnet`, `usb` and `ccmni` always are).                                                                                                                                                                           |

## `[presence]`

| key              | type            | default                                                   | meaning                                                                                                                                                                                                                                                                                                      |
|------------------|-----------------|-----------------------------------------------------------|--------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| `source`         | string          | `"x11"` on Linux, `"ioreg"` on macOS, `"none"` on Windows | How idle time is read: `x11` (idle time of the machine's own keyboards and mice, and the focused window, from the X server), `ioreg` (macOS: `HIDIdleTime` from `ioreg -c IOHIDSystem`), `command` (`idle_command` prints idle milliseconds), `none`. Windows has no built-in source; `command` works there. |
| `idle_command`   | string          | `""`                                                      | Shell command (`cmd` on Windows) that prints milliseconds since the last input, with `source = "command"`.                                                                                                                                                                                                   |
| `active_s`       | integer         | `300`                                                     | A node counts as active when its input or prompt is younger than this many seconds. Notices go to an active node; jobs keep more CPUs free on one (see `[jobs] admit`).                                                                                                                                      |
| `remote_clients` | list of strings | `[]`                                                      | Window classes of remote-desktop clients (lowercase substrings). While one has focus, this node is viewing another.                                                                                                                                                                                          |
| `priority`       | integer         | `0`                                                       | Which node gets a notice when two are equally active and no fallback command takes it, and which fallback runs first (higher wins).                                                                                                                                                                          |

## `[notify]`

| key                | type    | default | meaning                                                                                           |
|--------------------|---------|---------|---------------------------------------------------------------------------------------------------|
| `command`          | string  | `""`    | Shell command that shows a notice here; empty means this node never shows notices.                |
| `fallback_command` | string  | `""`    | Shell command run on the node a notice starts from when no node is active (a push service, mail). |
| `on_agent_finish`  | boolean | `false` | Send an `agent-finished` notice when an agent's stop hook fires on this node.                     |

Both commands run with the notice in environment variables, never pasted into the command text: `SC_TOPIC`,
`SC_TITLE`, `SC_BODY`, `SC_URGENCY`, `SC_ICON`, `SC_FROM`, `SC_SESSION`, `SC_CWD`, `SC_ACTION` (what clicking it
should open, from `notify --action`). On Unix they run in `sh -c`: quote the values (`"$SC_BODY"`). On Windows they
run in Windows PowerShell (`powershell -NoProfile -EncodedCommand`), not `cmd`, because `cmd` pastes `%SC_BODY%`
into the command line before parsing it, so a notice's text could run commands. Read the values as `$env:SC_BODY`
(`%SC_BODY%` is plain text there), and never hand them to `Invoke-Expression`, `cmd /c` or `Start-Process` arguments
built as one string:

```toml
command = 'Add-Content -LiteralPath "$HOME\notices.log" -Value ($env:SC_TITLE + ": " + $env:SC_BODY)'
```

## `[limits]`

What each other node may cost this one; traffic over a limit is dropped (the sender's custody still ends: a message
arrived and was refused, it was not lost).

| key                  | type    | default | meaning                                                                                                         |
|----------------------|---------|---------|-----------------------------------------------------------------------------------------------------------------|
| `chat_per_hour`      | integer | `600`   | Chat messages accepted from one node per hour.                                                                  |
| `chat_mb_per_hour`   | integer | `16`    | Chat bytes accepted from one node per hour, in MB.                                                              |
| `chat_text_kb`       | integer | `64`    | Longest chat text accepted, in KB; `send` refuses longer text here too.                                         |
| `unread_per_node`    | integer | `200`   | Unread messages kept from one node; more are dropped until some are read.                                       |
| `unread_per_group`   | integer | `1000`  | Unread messages kept from all members of one group together; more are dropped until some are read.              |
| `files_mb_per_node`  | integer | `2048`  | Drops (attachments, pushes) kept here from one node, in MB, until they expire or are deleted; more are refused. |
| `notices_per_minute` | integer | `10`    | Notices shown for one node per minute.                                                                          |
| `notify_commands`    | integer | `2`     | Notify commands running at once; a notice that finds them all busy is dropped. Read at start.                   |

All members of one group together get one node's `chat_per_hour` and `chat_mb_per_hour`. Their messages kept here,
read or not, stay within `unread_per_group`: the oldest read ones go to make room, unread ones always stay.

Each entry of a drop counts at least one 4 KiB block toward `files_mb_per_node` and a group's `files_total_mb`, and so
does the drop's folder. A node also keeps at most 4096 drops from one node, and 4096 from all members of one group
together, until older ones expire (fixed limits).

`notify.fallback_command` runs for a notice from another node only when that node is a `[[peer]]` whose `send` has
`notify`.

## `[wake]`

How a message wakes an idle agent session on this node: the session starts a turn by itself and sees it. A wake
spends this machine's agent tokens with nobody watching, so the limits below always apply. Only a message from
another session on this node or from a `[[peer]]` without `group` wakes a session, and with `from_groups` one from a
member of this node's groups. For a message that an own node passes on from a session that was handed over, its first
sender counts. A session's own message never wakes it, nor does one from a node known only by
introduction and in none of this node's groups. [agents.md](agents.md#wake) has the details.

| key           | type    | default | meaning                                                                                                                                                                                                                        |
|---------------|---------|---------|--------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| `native`      | boolean | `true`  | Wake Claude Code sessions with their own background hook (`shared-compute hook claude EVENT+wait`, registered by `integrate`).                                                                                                 |
| `keys`        | list    | `[]`    | Agents (`codex`, `copilot`, `antigravity`) whose idle session is woken by typing one fixed line into its tmux pane. Off until the agent is named. Codex under its app server: one UI per folder ([agents.md](agents.md#wake)). |
| `notice`      | boolean | `true`  | Send a notice (topic `agent-message`, route `active`) for an idle session that no other method woke. It names the session and the sender, no text.                                                                             |
| `min_gap_s`   | integer | `60`    | Shortest time between two wakes of one session, in seconds (at most 3600 counts).                                                                                                                                              |
| `per_hour`    | integer | `20`    | Most wakes of one session in any hour; `0` turns every wake off.                                                                                                                                                               |
| `unattended`  | integer | `50`    | Most wakes of one session in a row with no prompt typed by a person; after that, notices only until one. `0`: no cap.                                                                                                          |
| `from_groups` | boolean | `false` | Let members of this node's groups wake sessions too.                                                                                                                                                                           |

A wake the limits hold back waits until they allow it, and its woken text then says so. The last wake before the
`unattended` cap says that it is the last one, and the notices after it say why. The default of `unattended` (50) is
a proposal: change it to suit how long agents here may talk to each other unattended. The counts live in the
daemon's memory:
after a restart every session counts as woken at that moment (`min_gap_s`), and the hourly and `unattended` counts
start again. No hook and no MCP tool can change this section.

## `[handoff]`

Move the live agent sessions of this node to another own machine when this one shuts down, and tell the person.
Off by default. [DESIGN.md](DESIGN.md#handoff) has the details: what counts as a shutdown, what is sent beforehand,
how the target is chosen and what it checks. `shared-compute handoff to NODE` needs it only on `NODE`, and not at all
for a successor on this node.

| key                      | type            | default      | meaning                                                                                                                                                                                                                                                                                             |
|--------------------------|-----------------|--------------|-----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| `enabled`                | boolean         | `false`      | Take part: stage this node's sessions on the best own peer, move them at a shutdown, and open sessions other own nodes move here.                                                                                                                                                                   |
| `battery_percent`        | integer         | `0`          | Also move the sessions when a battery discharges to this level or below (Linux), once per discharge. `0`: never. The sessions here keep running.                                                                                                                                                    |
| `tell`                   | list of strings | `["notice"]` | How the person learns of a moved session, any of `notice`, `tmux`, `push`, `session`, `command` (below). Read on the node the session moves to.                                                                                                                                                     |
| `tmux_session`           | string          | `"handoff"`  | tmux session for a moved session that did not run in tmux, or for every one when `tell` lacks `tmux`. Made when missing.                                                                                                                                                                            |
| `session`                | string          | `""`         | With `session` in `tell`: the address that gets a message per moved session (`claude@laptop`, `AGENT:ID@NODE`).                                                                                                                                                                                     |
| `command`                | string          | `""`         | With `command` in `tell`: a shell command run per moved session, with the notice in the `SC_*` variables of `[notify]` (`SC_TOPIC` is `session-moved`).                                                                                                                                             |
| `claude_permission_mode` | string          | `"settings"` | The permission mode a moved Claude Code session starts in: `settings` (the default mode of this machine's Claude Code), or one of `default` (called `manual` in newer releases), `manual`, `plan`, `acceptEdits`, `auto`, `dontAsk` and `bypassPermissions`. Read on the node the session moves to. |
| `wait_s`                 | integer         | `15`         | Seconds without a sign of life of the other machine after which `handoff to` stops (5 to 55). `--wait` sets it for one call.                                                                                                                                                                        |
| `follow_days`            | integer         | `7`          | Days in which messages for a session that was handed over go to its successor, counted from the handover (1 to 90).                                                                                                                                                                                 |
| `transcript_mb`          | integer         | `64`         | Longest transcript this node sends or takes, in MB (1 to 512). It is held in memory while it goes. With a longer one the successor starts new; `handoff to` of a Claude Code session then needs `--fresh`.                                                                                          |
| `end_old`                | boolean         | `true`       | End the Claude Code session here once its successor works, after every move but a shutdown. `--keep` leaves it open for one call.                                                                                                                                                                   |

With `end_old` on, a Claude Code session ends after `handoff to`, `handoff now` and a move at a low battery. It ends only
once its successor works, its own turn is over and no unsent text waits in it ([guide](guide.md#handing-a-session-over)).
After a shutdown nothing is ended.

What each value of `tell` does, on the node the session moves to:

- `notice`: a notice by the `active` route of `[notify]`, so it shows where the person is. It names the agent, the
  folder, the source and the tmux window (`SC_ACTION` is `tmux:SESSION:WINDOW`).
- `tmux`: the session opens as a new window in the tmux session of the same name as on the source, made when
  missing. Without `tmux` (and for a session that did not run in tmux) it opens in `tmux_session`. A successor on the
  same node always opens beside the session it takes over from. The agent always
  runs in tmux: a moved session needs a terminal, and tmux is how the person reaches it.
- `push`: the same notice by the `fallback` route: this node's `notify.fallback_command`, or the first node that has
  one.
- `session`: a message to the session address `session`, wrapped as every message is.
- `command`: `command`, run in `sh -c` (PowerShell on Windows) with the notice in the environment.

With `settings`, a moved Claude Code session opens in the mode this machine's user settings name. When it opens the
session, the daemon reads `permissions.defaultMode` from `~/.claude/settings.json`, or from the folder in
`CLAUDE_CONFIG_DIR` when the daemon's own environment sets it. Project and managed settings are not read. It takes
the value only when it is one of the modes above. When the file is missing, unreadable, over 1 MiB or not JSON, or
names no such mode, the session opens in `default`. The daemon's log and the session's `record.md` then say why.
Nothing the source sends sets the mode.

The daemon gives the mode to Claude Code on the command line. Without it, a resumed session would take the mode its
transcript recorded on the source (tested with Claude Code 2.1.353). To approve each tool call by hand in moved
sessions, set `claude_permission_mode = "default"`. Any other named mode applies to every moved session. The other
agents start fresh with no permission flags, so their own settings on this machine apply.

A moved Codex session resumes with the `sandbox_mode`, `approval_policy` and `approvals_reviewer` at the top level of this
machine's Codex `config.toml`. Without them, or with `default_permissions` or `profile` there, it gets `read-only`,
`on-request` and `user`, never what it had on the source.

For example, a session that ran in tmux session `master` opens as a window in `master` on the target, plus a notice
where the person is:

```toml
[handoff]
enabled = true
tell = ["tmux", "notice"]
```

The target needs tmux and the agent's command on `PATH`, and must list this node in its own way: a `[[peer]]` entry
without `group`, with `jobs` in `allow` and no `sandbox`, and `[handoff] enabled`. This node must send it jobs
(`send` has `jobs`). Agents may change `battery_percent`, `wait_s`, `follow_days`, `transcript_mb` and `end_old` of their
own node ([Settings on the go](#settings-on-the-go)); the rest stays with the person.

What it costs while on, per live session (computed from the design, not measured): an idle session sends nothing. A
working session sends its new transcript lines to the best peer each round (every 10 to 30 s), a record of about
7 KB to each candidate when the record changes, and its uncommitted work at most once a minute, only the bytes after
the first change (up to 16 MiB). git reads the session's folder at most once a minute. After a restart nothing is
sent again that the peer holds, except the patch, which goes once whole. Every 10 minutes each candidate also gets
the list of live sessions, about 7 KB.

## `[hints]`

Lines a hook adds for its agent, built from this node's own numbers. [agents.md](agents.md#pressure-hint) has the
details.

| key        | type    | default | meaning                                                                                                                                                              |
|------------|---------|---------|----------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| `pressure` | boolean | `true`  | Tell a session, at most every 15 minutes, when this machine is busy or short of memory or disk and placement ranks another node first. `status` shows the same line. |

## `[notes]`

Short facts agents save for a project or the whole mesh, kept on every own machine that takes notes.
[DESIGN.md](DESIGN.md#notes) has the details. Notes go only between config peers outside groups whose `allow` has
`notes`, on both ends; that right is the switch for sharing. Live notes past a cap go oldest first.

| key              | type    | default | meaning                                                                                                   |
|------------------|---------|---------|-----------------------------------------------------------------------------------------------------------|
| `enabled`        | boolean | `true`  | Keep, share and show notes here. `false`: no note command, tool or hook works, and peers send none here.  |
| `per_project`    | integer | `100`   | Live notes kept per project; the whole mesh's notes count as one project. At most 10000.                  |
| `total`          | integer | `1000`  | Live notes kept in all. At most 10000.                                                                    |
| `tombstones`     | integer | `1000`  | Removals kept, so a removed note does not come back from a machine that was away. At most 10000.          |
| `tombstone_days` | integer | `90`    | Days a removal is kept. A machine away for longer can bring a removed note back.                          |
| `per_peer_hour`  | integer | `2000`  | Notes and removals taken from one peer per hour, catch-up included; the rest comes with a later catch-up. |

## `[workspace]`

A project's folder on several own machines ([DESIGN.md](DESIGN.md#workspaces)). By default a session is told when
another machine holds other work for its project, and nothing moves. `workspace sync` brings two folders in step
once; `workspace mirror` keeps them in step while both machines are online. Both nodes must have `workspace` in
each other's `allow`.

| key             | type    | default | meaning                                                                                                   |
|-----------------|---------|---------|-----------------------------------------------------------------------------------------------------------|
| `hint`          | boolean | `true`  | Tell a starting session, once, which own machines hold other work for its project. `false`: no hint here. |
| `interval_s`    | integer | `60`    | Seconds between a mirror's passes while both nodes are online. A mirror also runs when its peer comes up. |
| `max_file_mb`   | integer | `256`   | Larger files are skipped and listed, on both sides.                                                       |
| `max_files`     | integer | `20000` | A folder with more files is refused whole.                                                                |
| `max_total_mb`  | integer | `4096`  | A bigger folder is refused whole.                                                                         |
| `bin_days`      | integer | `14`    | Days a file that a pass removed or replaced stays in `workspace-bin/` in the cache folder.                |
| `bin_mb`        | integer | `4096`  | Most the bin holds; the oldest passes make room. A file that never fits stays as it is, and is listed.    |
| `conflicts_max` | integer | `100`   | Conflicts one pass keeps twice; the rest wait, listed, for the next pass.                                 |
| `folders`       | list    | `[]`    | Folders a project must be in, on both sides. Empty: none. `["~"]`: every folder not hidden. See below.    |

`folders` holds `~/x` or absolute paths. A node takes part in a status, a pass or a mirror only for a project
folder inside one of them; hidden folders and shared-compute's own folders stay refused. Set it with
`shared-compute config set workspace.folders '["~/projects"]'`. A reload applies it: passes open on a folder that
left the list end, and a mirror of it stops (`workspace unmirror` still removes it).

## `[daemon]`

| key          | type   | default | meaning                                                                                                                                                                                                                                                                                                                 |
|--------------|--------|---------|-------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| `spawn`      | string | `""`    | Shell command (`cmd` on Windows) that starts the daemon detached; empty means `<this executable> daemon --detach`. Override it where children die with their parent (see `examples/phone-proot.toml`).                                                                                                                  |
| `log`        | string | `""`    | Log filter (`info`, `debug`, `sc_mesh=trace`, ...); empty keeps the daemon's default.                                                                                                                                                                                                                                   |
| `socket_dir` | string | `""`    | Folder for `daemon.sock` and `link.sock` instead of the state folder (made mode 700; refused when another user owns it), where real paths are too long for a unix socket (about 100 bytes), as under proot on Android. A leading `~/` is expanded. On Windows the two files hold the names of the daemon's named pipes. |

## `[env]`

| key    | type   | default | meaning                                                                                                                                                                                                                   |
|--------|--------|---------|---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| `path` | string | `""`    | `PATH` for probes and jobs; empty means the login shell's `PATH` (Windows: the registry's) plus the folders of common installers, looked up again while the daemon runs. Folders are separated by `:`, on Windows by `;`. |

## `[listen]`

TCP ports that take mesh links (the same encrypted, authenticated handshake as every link) and invite joins. The
daemon follows `tcp` at a reload (`shared-compute daemon --reload`), and the machine to other networks: it closes a
listener whose address is gone and opens it again when the address is back. The other two keys need a restart.
`shared-compute invite --listen [ADDR]` opens one more at once and adds it to `tcp`. Without ADDR it adds
`private:7810`. To close a listener, remove it from `tcp` and reload.

| key                     | type            | default | meaning                                                                                                                                                                                                                                                                                  |
|-------------------------|-----------------|---------|------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| `tcp`                   | list of strings | `[]`    | `host:port` addresses to listen on, such as a LAN address or `0.0.0.0:7810` (every interface). `private:7810` is that port on each private address (`10.x`, `172.16-31.x`, `192.168.x`, `fc00::/7`) of the network the machine is on now. Empty listens nowhere. Never a public address. |
| `handshakes_per_minute` | integer         | `30`    | New connections taken from one source address per minute; more are closed at once.                                                                                                                                                                                                       |
| `max_pending`           | integer         | `32`    | Connections that have not finished their handshake at once, from all addresses together (one source, an IPv6 one by its /64, holds at most 4).                                                                                                                                           |

## `[hub]`

A hub is one address on the internet where machines on different networks meet. Somebody runs `shared-compute hub`
there. [guide.md](guide.md#machines-on-different-networks) shows how, [security.md](security.md#through-a-hub) what a
hub can see. The daemon follows a change at a reload.

| key  | type   | default | meaning                                                                                                                                                                            |
|------|--------|---------|------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| `at` | string | `""`    | `HOST` or `HOST:PORT` (7811 when left out) of the hub where this node waits for peers and joiners. Empty: none. `shared-compute invite --hub HOST` sets it; `config set` does not. |

## `[discovery]`

| key           | type    | default | meaning                                                                                                                                                                                                                                                                                                                                                                  |
|---------------|---------|---------|--------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| `mdns`        | boolean | `false` | Advertise the first `[listen]` port on the local network (mDNS, `_shared-compute._tcp`: this node's name and a fingerprint of its key, nothing else) and dial peers found there directly, before their own `dial`, falling back to it when that fails; nodes introduced into a group are dialed at their address too, once their record's fingerprint matches their key. |
| `group_mdns`  | boolean | `true`  | The same while this node has a peer in a group, for the machines of its groups only, whatever `mdns` says. Machines of a team then find each other again when an address changes. `false` keeps the node quiet.                                                                                                                                                          |
| `invite_mdns` | boolean | `true`  | Advertise an open invite on the local network while it lasts, whatever `mdns` says, so `join` can find it. `false` (or `invite --no-mdns`, for one invite) keeps it off: the joiner runs `join --at HOST:PORT`.                                                                                                                                                          |

## `[[group]]`

A group of peers that see only each other and this node: a team, a hackathon. They never learn about this node's
other peers, its sessions (unless `share_sessions`) or its presence, and what they introduce stays in the group.

| key                | type                                | default                    | meaning                                                                                                                                                                      |
|--------------------|-------------------------------------|----------------------------|------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| `name`             | string                              | required                   | Group name, lowercase kebab-case.                                                                                                                                            |
| `allow`            | list of [permissions](#permissions) | `["message", "introduce"]` | What its peers may do here. The owner may add any permission except `notes`.                                                                                                 |
| `send`             | list of [grants](#grants)           | `[]`                       | What this node may send to its peers. The owner may add any grant.                                                                                                           |
| `sandbox`          | boolean                             | `true`                     | Require a sandbox for its members' jobs. `false` removes this group rule; `[jobs] sandbox = "always"`, an origin request or a peer's `sandbox = true` can still require one. |
| `share_sessions`   | boolean                             | `false`                    | Its members see this node's agent sessions.                                                                                                                                  |
| `introduced_allow` | list of [permissions](#permissions) | unset                      | What the nodes its peers introduce may do here. Unset: `policy.introduced_allow`. Always narrowed to `allow`.                                                                |
| `introduced_send`  | list of [grants](#grants)           | unset                      | What this node may send to the nodes its peers introduce. Unset: `policy.introduced_send`. Always narrowed to `send`.                                                        |
| `max_jobs`         | integer                             | `0`                        | Most jobs of the group's members running here at once, counted inside `jobs.max_jobs`. 0: only `jobs.max_jobs`.                                                              |
| `cpus_per_job`     | integer                             | `0`                        | CPUs for each of the members' jobs. 0: `jobs.cpus_per_job`. Only ever lowers it.                                                                                             |
| `max_gpus`         | integer                             | `0`                        | GPUs that all jobs of the members may hold here at once. 0: no limit but the GPUs of the node.                                                                               |
| `max_runtime_s`    | integer                             | `0`                        | Longest run of one of the members' jobs, in seconds; also caps a job's own `--timeout`. 0: `jobs.max_runtime_s`. Only ever lowers it.                                        |
| `files_max_mb`     | integer                             | `0`                        | Largest drop (`send --attach`, `push`) one member may send here, in MB. 0: `files.max_mb`. Only ever lowers it.                                                              |
| `stash_max_gb`     | integer                             | `0`                        | Space all members together may fill with stashed files and kept job results here, in GB. 0: only `stash.max_gb`.                                                             |
| `files_total_mb`   | integer                             | `0`                        | Drops all members together may keep here, in MB, counted by the group each arrived for. 0: `limits.files_mb_per_node`. Only ever lowers it.                                  |
| `deny`             | list of strings                     | `[]`                       | Keys kicked from the group (SHA3-256 in hex): no member introduces them into it again, and no invite lets them join it. `group kick` adds to it.                             |

Its members are its peers and the nodes they introduce. `invite` and `join` make a group with these defaults when the
config has none of that name (`join` joins an existing group only when named with `--group`, or when the inviter is in
it already; otherwise it makes a new one named after the inviter).

`allow` can grant jobs, file storage and tunnels to services in `[tunnel] allow`. `send` can let this node place jobs,
store files and route notices to group peers. `share_sessions = true` shows members this node's live agent sessions.
Each peer's own `allow` and `send` lists still narrow the group settings. Group members never get `notes`.

`shared-compute group create NAME [OPTIONS]` adds one; `group set NAME [OPTIONS]` changes only the keys it names. Each
key above is an option: `--allow`, `--send`, `--sandbox true|false`, `--share-sessions true|false`,
`--introduced-allow`, `--introduced-send`, `--max-jobs`, `--cpus-per-job`, `--max-runtime` (seconds),
`--files-max-mb`, `--stash-max-gb`, `--files-total-mb`. Lists are comma-separated, `none` for an empty one; `default` unsets an
`introduced_*` key, and 0 unsets a limit. Both edit `config.toml` in place (comments stay) and reload the daemon: no
restart is needed. Its peers follow the group's `allow` and `send` unless their own lists narrow them; `group set`
names each peer that keeps narrower rights.

The `introduced_*` keys give the introduced members their rights: a team shares compute among all its machines only
with `jobs` in both `allow` and `introduced_allow`. If a group requires sandboxing while `[jobs] sandbox = "never"`,
the job is refused. The error names `[jobs] sandbox` and the group's `sandbox = false` setting.
The limits apply to all members together, on this node, keyed on the group this node puts the member in (never on
what the member says). A job over `max_jobs` is refused with a reason that names the group's limit, or waits with
`--queue`. A stash offer is refused when what the group holds here, plus what its offers still arriving promise,
would pass `stash_max_gb`; an item counts for the group it was stored for. A drop is refused when the drops kept from
the group, plus those still arriving, would pass `files_total_mb`. Kept job results of a member need `stash.max_gb`
above 0 and room within it and `stash_max_gb`. A job or offer from a group this config no
longer has is refused. The limits are read from the config each time, so a reload applies them to the next job.

## `[[peer]]`

One table per known node.

| key       | type                                | default                       | meaning                                                                                                                                                                                                                  |
|-----------|-------------------------------------|-------------------------------|--------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| `name`    | string                              | required                      | Its node name.                                                                                                                                                                                                           |
| `key`     | string                              | required                      | Its identity key, `mldsa87-ed448:BASE64` (3532 characters), from its `shared-compute join-line`.                                                                                                                         |
| `allow`   | list of [permissions](#permissions) | `["message"]`                 | What it may do here.                                                                                                                                                                                                     |
| `send`    | list of [grants](#grants)           | `["jobs", "store", "notify"]` | What this node may send to it.                                                                                                                                                                                           |
| `dial`    | table                               | none                          | How to open a link to it; absent means this node never dials it (it may still dial in).                                                                                                                                  |
| `wake`    | string                              | none                          | Shell command that wakes it (Wake-on-LAN, a power switch), run when a job needs it while it is offline.                                                                                                                  |
| `addrs`   | list of strings                     | `[]`                          | Addresses its connections come from, to tell which node an ssh session was opened from (presence).                                                                                                                       |
| `group`   | string                              | none                          | The [`[[group]]`](#group) it is in. Its `allow` and `send` then default to the group's, and its own lists may only narrow them.                                                                                          |
| `sandbox` | bool                                | `false`                       | Its jobs run in the [sandbox](#sandbox), whatever they ask for, as a sandboxed group's do. For a machine of yours that is easier to break into than this one, such as a server or a phone. `peer add --sandbox` sets it. |

`dial` takes exactly one of:

| form                       | meaning                                                                                                                                  |
|----------------------------|------------------------------------------------------------------------------------------------------------------------------------------|
| `{ ssh = "COMMAND" }`      | A command line whose stdin and stdout are the link, usually `ssh ... shared-compute link --from {self}`.                                 |
| `{ exec = "COMMAND" }`     | Any local command whose stdin and stdout are the link (wrappers, tests).                                                                 |
| `{ tcp = "HOST:PORT" }`    | Straight over TCP to the peer's `[listen]` port (the link is encrypted and authenticated like any other), on a local or private network. |
| `{ unix = "PATH" }`        | Frames straight over a unix socket.                                                                                                      |
| `{ hub = "HOST:PORT/ID" }` | Through a [hub](#hub) where the peer waits; `shared-compute status` on the peer shows this address. A join through a hub writes it.      |

`ssh` and `exec` are split with shell rules and run directly, not through a shell. Templates may use `{self}` (this
node's name), `{peer}` (the peer's name) and `{config}` (this node's config folder).

### Permissions

| permission  | the peer may                                                                      |
|-------------|-----------------------------------------------------------------------------------|
| `message`   | send messages and gossip here, and relay through here                             |
| `jobs`      | run jobs here                                                                     |
| `introduce` | vouch for other nodes, which become known here with `policy.introduced_allow`     |
| `store`     | stash files here, within `stash.max_gb` and `stash.min_free_gb`                   |
| `tunnel`    | open tunnels to the targets in `tunnel.allow`                                     |
| `notes`     | send notes and removals here, and get this node's ([`[notes]`](#notes))           |
| `workspace` | compare, read and write this node's project folders ([`[workspace]`](#workspace)) |

`notes` and `workspace` are only for a config peer outside groups: the config check refuses them in a group's
`allow` and in every `introduced_allow`, and `peer add --group` refuses them. `workspace` also does nothing for a
peer with `sandbox = true`, and `peer add --sandbox` refuses it. It is a standing right to change files: see
[security.md](security.md#workspaces).

### Grants

The other direction: what this node trusts the peer with. A node's own claims (capabilities, load, free disk,
presence) count only among the nodes granted here; `--on` cannot reach past it.

| grant    | this node may                                                                   |
|----------|---------------------------------------------------------------------------------|
| `jobs`   | place jobs there (the working tree and job env go with them; results come back) |
| `store`  | stash files there, freeing the local copy on its word with `--remove-local`     |
| `notify` | route notices there, and run `notify.fallback_command` when it asks             |

## `[[capability]]`

Declared capabilities: VMs, devices, anything a built-in probe cannot find.

| key           | type             | default  | meaning                                                                                                                                                                                                                                     |
|---------------|------------------|----------|---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| `id`          | string           | required | Path id of lowercase segments joined by `/`, general to specific (`vm/windows/11`, `device/usb-serial`), so `--needs vm/windows` matches any Windows VM.                                                                                    |
| `description` | string           | `""`     | One line for people.                                                                                                                                                                                                                        |
| `version`     | string           | none     | Version to advertise.                                                                                                                                                                                                                       |
| `attrs`       | table of strings | `{}`     | Extra attributes to advertise, matched by `--needs ID:ATTR=VALUE` or `ATTR>=NUMBER`.                                                                                                                                                        |
| `probe`       | string           | none     | Shell command; exit 0 means ready now. Absent: always ready.                                                                                                                                                                                |
| `exclusive`   | boolean          | `false`  | One job at a time.                                                                                                                                                                                                                          |
| `sandbox_ok`  | boolean          | `false`  | Sandboxed jobs may use its runner, because the environment is a sandbox itself (a VM). Its stages then run without the job's variables, and a runner whose stages use `{cmd}` is refused. Ignored on Windows, which runs no sandboxed jobs. |
| `runner`      | table            | none     | Commands that move a job into this environment and back.                                                                                                                                                                                    |

### `[capability.runner]`

| key             | type    | default  | meaning                                                 |
|-----------------|---------|----------|---------------------------------------------------------|
| `start`         | string  | none     | Bring the environment up, when `probe` says it is down. |
| `sync_in`       | string  | none     | Copy the synced workspace into the environment.         |
| `run`           | string  | required | Run the job; its output and exit code are the job's.    |
| `sync_out`      | string  | none     | Copy results back into `{workdir}`.                     |
| `stop`          | string  | none     | Bring the environment down.                             |
| `stop_idle_min` | integer | none     | Run `stop` after this many idle minutes.                |

Placeholders in every stage: `{workdir}` (absolute workspace path on this node), `{name}` (a short slug unique to the
workspace, safe as a folder name anywhere), `{cwd}` (relative, `/`-separated; only `A-Z a-z 0-9 . _ -` in each part,
a job in any other folder is refused), `{cmd}` (the command as one string, unquoted), `{cmd_sh}` (the command quoted
as one word for POSIX `sh -c`). Stages run through `sh -c` (on Windows `cmd /D /S /C`, like `probe`), so `{cmd}` is
shell text from the job's origin: pass the command as `{cmd_sh}` (`sh -c {cmd_sh}`, or one argument to your own tool)
and never put `{cmd}` inside quotes.

## Settings on the go

`shared-compute config set KEY VALUE` changes one of the keys below in this node's `config.toml`, and
`config unset KEY` puts it back to its default. Both keep comments, refuse a value outside the bounds or a file that
would not load. A running daemon applies the change at once, and no job ends: a job that waits is judged again, a wait
under way takes the new time, and a job that runs keeps its CPUs, memory, niceness and time limit. `config get [KEY]`
shows each key's value, default and bounds. Any other key is refused, with the command that changes it: `peer`, `group`, `invite`, or the file.

Agents may change these keys on their own node: each one is a count, size, time, rate, a switch of a feature of this
node, or a folder list. Peers, groups, listeners, rights, commands and addresses stay with the person. A value that
turns a protection off is outside the bounds; `jobs.cpus_per_job`, `jobs.min_mem_mb`, `jobs.max_load` and
`files.keep_days` still take `0`, with the meaning given above. On another own machine, run it as a job there:
`shared-compute run --on NODE --no-inputs --no-return -- shared-compute config set KEY VALUE` (this needs `jobs` on that
node, and edits its config, not this one's). A job keeps only `HOME`, `LANG`, `TERM` and `PATH`: this works when that
node's daemon uses the default folders (no `SHARED_COMPUTE_HOME`, no `XDG_*_HOME`), `shared-compute` is on its
`[env] path`, and its jobs run without a sandbox.

MCP's `settings` does not change a key that is off (`0` or `false`): only `config set` switches it on again. The `0` of
`jobs.cpus_per_job`, `jobs.max_cpus_per_job`, `jobs.nice`, `jobs.lost_after_s`, `jobs.min_mem_mb`, `jobs.max_load`,
`files.keep_days` and `notes.tombstones`, and the `false` of `jobs.enforce_mem`, do not mean off.

VALUE is TOML (`4096`, `true`, `'["~/src"]'`) or a bare word; a list may also be given as names joined by commas.
After editing `config.toml` by hand, run `shared-compute daemon --reload` (on an error the running daemon keeps its previous config).

- `jobs.admit`: slots, load
- `jobs.max_jobs`: 0 to 1024
- `jobs.pending_per_origin`: 0 to 1024
- `jobs.pending_jobs`: 0 to 4096
- `jobs.pending_manifest_mb`: 0 to 4096
- `jobs.cpus_per_job`: 0 to 1024
- `jobs.max_cpus_per_job`: 0 to 1024
- `jobs.enforce_mem`: true or false
- `jobs.nice`: 0 to 19
- `jobs.auto_place`: true or false
- `jobs.max_upload_mb`: 0 to 65536
- `jobs.max_download_mb`: 0 to 65536
- `jobs.orphan_grace_s`: 10 to 86400
- `jobs.lost_after_s`: 0 to 604800
- `jobs.detach_grace_s`: 60 to 604800
- `jobs.gather_s`: 10 to 3600
- `jobs.detach_log_mb`: 1 to 65536
- `jobs.checkpoint_s`: 30 to 86400
- `jobs.checkpoint_max_mb`: 0 to 65536
- `jobs.detach_held_jobs`: 1 to 65536
- `jobs.detach_min_free_gb`: 1 to 65536
- `jobs.detach_days`: 1 to 3650
- `jobs.cache_gb`: 0 to 65536
- `jobs.usage_days`: 0 to 3650
- `jobs.resume`: true or false
- `jobs.max_runtime_s`: 60 to 604800
- `jobs.weight`: 0.1 to 100
- `jobs.workspace_max_gb`: 0 to 16384
- `jobs.min_mem_mb`: 0 to 1048576
- `jobs.max_load`: 0 to 4096
- `limits.chat_per_hour`: 0 to 100000
- `limits.chat_mb_per_hour`: 0 to 1024
- `limits.chat_text_kb`: 1 to 1024
- `limits.unread_per_node`: 0 to 100000
- `limits.unread_per_group`: 0 to 100000
- `limits.files_mb_per_node`: 0 to 65536
- `limits.notices_per_minute`: 0 to 600
- `limits.notify_commands`: 1 to 16
- `handoff.battery_percent`: 0 to 100
- `handoff.wait_s`: 5 to 55
- `handoff.follow_days`: 1 to 90
- `handoff.transcript_mb`: 1 to 512
- `handoff.end_old`: true or false
- `files.max_mb`: 0 to 65536
- `files.max_files`: 0 to 1000000
- `files.keep_days`: 0 to 3650
- `stash.max_gb`: 0 to 65536
- `stash.min_free_gb`: 1 to 65536
- `notes.enabled`: true or false
- `notes.per_project`: 0 to 10000
- `notes.total`: 0 to 10000
- `notes.tombstones`: 0 to 10000
- `notes.tombstone_days`: 1 to 3650
- `notes.per_peer_hour`: 0 to 100000
- `workspace.hint`: true or false
- `workspace.folders`: a list of folders: ~, ~/... or absolute, none hidden
- `workspace.interval_s`: 10 to 86400
- `workspace.max_file_mb`: 0 to 65536
- `workspace.max_files`: 0 to 1000000
- `workspace.max_total_mb`: 0 to 1048576
- `workspace.bin_days`: 1 to 365
- `workspace.bin_mb`: 0 to 1048576
- `workspace.conflicts_max`: 0 to 10000
- `wake.notice`: true or false
- `wake.min_gap_s`: 10 to 3600
- `wake.per_hour`: 0 to 120
- `wake.unattended`: 1 to 1000
- `hints.pressure`: true or false
- `notify.on_agent_finish`: true or false
- `presence.source`: x11, ioreg, command, none
- `presence.active_s`: 10 to 86400
- `presence.remote_clients`: a list of names: letters, digits, - _ .
- `presence.priority`: -100 to 100
- `network.metered`: "", auto, yes, no
- `network.cellular_ifaces`: a list of names: letters, digits, - _ .
- `policy.node_info_kb`: 16 to 960

## Files

| variable                                              | effect                                                                                                                                                                                                                 |
|-------------------------------------------------------|------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| `SHARED_COMPUTE_HOME`                                 | Put all three folders inside this one, as `config/`, `state/`, `cache/` (tests, several nodes on one machine).                                                                                                         |
| `XDG_CONFIG_HOME`, `XDG_STATE_HOME`, `XDG_CACHE_HOME` | Otherwise, on Linux and macOS, the folders are `shared-compute/` inside these, else inside `~/.config`, `~/.local/state`, `~/.cache` (macOS too, like most command-line tools, so the paths in these docs hold there). |
| `APPDATA`, `LOCALAPPDATA`                             | On Windows the config folder is `%APPDATA%\shared-compute` (it roams with the profile) and state and cache are `%LOCALAPPDATA%\shared-compute\state` and `\cache` (this machine only).                                 |
| `SHARED_COMPUTE_NO_AUTOSTART=1`                       | The CLI does not start the daemon when it is not running.                                                                                                                                                              |

- config: `config.toml`, `identity.key` (mode 600: the private key's 32-byte seed in hex), `identity.lock` (held by the
  daemon that runs on that key).
- config also holds `prekeys/` (mode 700): the private halves of this node's encryption prekeys, deleted after 8
  days.
- state: `daemon.sock`, `link.sock` (both in `daemon.socket_dir` when set), `daemon.lock`, `daemon.log`,
  `inbox.jsonl`, `outbox.jsonl`, `seen.jsonl`, `jobs.jsonl`, `stash.jsonl` (what this node stashed elsewhere),
  `notes.jsonl` (notes and removals), `mirrors.json`, `workspace/` (the last common state of each project and peer)
  `detached/` (mode 700: detached jobs, with their output, and until their end with their whole command),
  `spool/` (mode 700: detached jobs that run here, with the output their node does not have yet), `checkpoints/`
  (mode 700: the saved state of jobs with `--checkpoint`), `results/` (mode 700: what `run --cache` kept) and `given-up/`
  (runs on a node that went silent, until it is heard again).
- cache: `ws/` (workspaces), `stash/` (files held for others), `received/` (files sent here), `hashes.jsonl`,
  `workspace-bin/` (files a workspace pass removed or replaced); mode 700.
- Windows has no file modes: the folders take the profile's permissions, which let only this user (and
  administrators) in. `daemon.sock` and `link.sock` are small files naming the daemon's named pipes.
