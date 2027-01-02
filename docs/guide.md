# Guide

Every config key is in [config.md](config.md) and the security model in [security.md](security.md). [agents.md](agents.md) shows how each agent is set up.

## Install

Requirements:

- Linux on x86_64 or aarch64. An Android phone works through a proot Linux userland ([packaging/termux](../packaging/termux)).
- macOS or Windows (tested on macOS 15 and Windows 11, x86_64). Messages, files, jobs, stashes and tunnels work the
  same there; what differs is under [Other operating systems](#other-operating-systems).
- ssh between machines, or a private network. Each pair needs a way in one direction only.
- Rust 1.89 or newer to build from source.
- Optional on machines that run jobs: `nice`, `ionice`, `taskset` (Unix); `curl` 7.20.2 or newer for `fetch` (Windows 10
  and later ship one); Git for Windows for jobs written for `sh` on Windows.

`scripts/install` builds the binary (or takes one: `scripts/install PATH`), puts it in `~/.local/bin`, creates this
node's identity and config, and prints its join line. `--name NAME` names the node (default: the host name);
`--autostart` takes `desktop`, `systemd`, `runit`, `launchd` (macOS) or `cron`, which works with every other init system
(OpenRC, dinit, s6) and on a server where nobody logs in. Without the script: `cargo install --locked shared-compute` from
crates.io (`cargo binstall shared-compute` takes the release binary), or `cargo install --locked --path
crates/shared-compute` from a checkout, then `shared-compute init`.

Prebuilt binaries are available from [GitHub Releases](https://github.com/MattFor/shared-compute/releases/latest).
Choose the archive for your OS and architecture. Linux binaries are static, so they run on every distribution, musl
ones too. Releases also include a `SHA256SUMS` file. On Linux or macOS, unpack the archive, and in its folder run
`scripts/install ./shared-compute`, with the options above. On Windows, put `shared-compute.exe` in a directory on
`PATH` and run `shared-compute init`.

On macOS and Windows: `cargo install --locked shared-compute` (the binary lands in `~/.cargo/bin`),
then `shared-compute init`. To start the daemon at login, macOS uses the launchd agent in
[packaging/launchd](../packaging/launchd), Windows the scheduled task that
[register-task.ps1](../packaging/windows/register-task.ps1) registers (also in the release archive). Without autostart
the CLI starts the daemon the first time it is needed.

A daemon that fails starts again by itself, whatever started it. `shared-compute status` and `doctor` then say for a
week when it ended, why, and which jobs were lost. They also name state files that did not read: those are kept in
`damaged/` in the state folder. After 6 failures in a row, each within a minute of its start, the daemon stays down;
`doctor` and `daemon.log` say why. After an update of shared-compute, `doctor` warns when the installed systemd unit is
older than the shipped one: `scripts/install PATH --autostart systemd` replaces it.

## Joining machines

`shared-compute init` (or `shared-compute join-line` later) prints a machine's name and key. On each machine, list
the other as a peer in `~/.config/shared-compute/config.toml`, with what it may do there and, on one side, how to
reach it:

```toml
[[peer]]
name = "laptop"
key = "mldsa87-ed448:..."
allow = ["message", "jobs"]
dial = { ssh = "ssh -o BatchMode=yes alice@laptop.lan shared-compute link --from {self}" }
```

`shared-compute peer add NAME KEY` does the same from the command line. Permissions are `message`, `jobs`,
`introduce`, `store`, `tunnel` and `notes`; give an ssh dial its own restricted key ([security.md](security.md)).
`send` is the other direction, what this machine trusts the peer with: `jobs`, `store` and `notify` (all three
unless the entry says otherwise; none for introduced machines unless `policy.introduced_send` says so).
A peer allowed `introduce` vouches for the machines it lists, so a new machine joins the whole mesh by being added on
one introducer. `shared-compute status`, `nodes` and `doctor` show what is linked and what is not. Keep clocks
within 5 minutes of each other: a machine whose clock is more than 5 minutes plus `mesh.offline_s` slow shows as
offline everywhere, even on a direct link.

`shared-compute peer allow laptop +workspace -jobs` changes what one peer may do here later; it prints the list before
and after, and reloads the daemon.

Every key: [config.md](config.md). Examples: [examples/](../examples).

## Changing settings

`shared-compute config get` lists the keys an agent may change: caps, intervals, switches of this node's own features,
and folder lists. `config set KEY VALUE` edits `config.toml` (comments stay), and a running daemon applies it at once; no
job ends. `config unset KEY` goes back to the default. A value outside the bounds, or any other key, is refused; peers, groups, listeners and
rights stay with you ([config.md](config.md#settings-on-the-go)). After editing `config.toml` by hand, run
`shared-compute daemon --reload` to apply the file without stopping running jobs. If the file fails to load or changes
the node name, the daemon prints the error and keeps its previous config. `status` names the parts of the file that need
`shared-compute daemon --restart`. On another of your machines, run `config set` as a job there:

```sh
shared-compute run --on desktop --no-inputs --no-return -- shared-compute config set jobs.max_download_mb 4096
```

This needs `jobs` there, `shared-compute` on that machine's `[env] path`, jobs without a sandbox, and the daemon there
in its default folders: a job keeps only `HOME`, `LANG`, `TERM` and `PATH`.

## Working with a team

Other people's machines (a hackathon, a study group) join a group of their own. They see only that group and the
machine that invited them. They see its sessions only when `share_sessions = true`. Their jobs run sandboxed unless
the group sets `sandbox = false`.

A hackathon in five commands: `desktop` invites the laptops `alice` and `bob` on the same network.

```sh
shared-compute init                          # desktop: identity and config
shared-compute invite --listen --uses 2      # desktop: opens port 7810 on its LAN address, prints a code such as 7-crystal-orbit
shared-compute join 7-crystal-orbit          # alice: sets the machine up and joins
shared-compute join 7-crystal-orbit          # bob: the same code, its second use
shared-compute group show team               # desktop: alice and bob, online and linked
```

- `invite` prints the code, then one `join` line per address of the machine, such as `join CODE --at 192.168.1.20:7810`
  for a network without mDNS. It reports each machine that joins and the uses left. It closes after its last
  use, its time (`--ttl`, 10 minutes), three wrong codes, or Ctrl-C.
- `join` tries again for a minute when the network fails, and says why. A wrong code ends it at once. If it still
  fails, run the same line again: joining twice does no harm.
- `--listen` opens a TCP listener and keeps it in `[listen] tcp` as `private:7810`: port 7810 on each private address
  of the machine (`10.x`, `172.16-31.x`, `192.168.x`, IPv6 `fc00::/7`), on every network it joins later too.
  `--listen ADDR` opens ADDR instead, for any other address, such as a VPN's `100.x` address. Without `--listen`,
  `invite` on a machine with no listener stops and says so: nothing opens a port unasked. To close it, remove it there
  and run `shared-compute daemon --reload`.
- Both sides check the code without sending it (SPAKE2) and add each other as peers. On `desktop` they go into `team`
  (`invite --group NAME` picks another). Each joiner puts `desktop` in a new group named after it, or in the one it
  names with `join --group NAME`. A name already taken in the inviter's mesh is refused: join again with
  `join CODE --name NAME`, which renames a machine that has no peers yet.
  Joining again from the same machine changes nothing and takes no use.
- `alice` and `bob` learn of each other through `desktop`'s introduction and talk through it. On the same network, a
  machine that listens is found by the others (mDNS: its name and a fingerprint of its key), so they link directly and
  find each other again after an address changed. `[discovery] group_mdns = false` turns that off.

New groups let members send messages and introduce each other. The owner may grant more rights in `allow` and `send`,
turn off the sandbox, or share sessions. `group set` changes only the keys it names. Each machine decides for itself:
`allow` is what others may do on it, `send` is what it sends them. For `alice` to run jobs on `desktop`, both sides
say so:

```sh
shared-compute group set team --allow message,introduce,jobs --max-jobs 2    # desktop: members may run 2 jobs here
shared-compute group set desktop --send jobs                                 # alice: may send jobs to desktop
```

`group set` says in one line what members can now do here, and names each peer that keeps narrower rights of its own.
For `alice` and `bob` to run jobs on each other as well, each adds
`--allow message,introduce,jobs --introduced-allow message,jobs --introduced-send jobs` on its group for `desktop`.
`group create NAME` makes a group before any invite. `group ls` lists groups with their member counts
and limits. `nodes --group team` keeps only its members. `group kick team bob` removes one peer, its key and the nodes
it introduced, and keeps that key out of the group (`deny`); `group leave team` removes the group with all its peers.
Every `[[group]]` key: [config.md](config.md).

### Machines on different networks

A code normally works on one network. When friends sit at home, on a phone hotspot or behind a router they do not
control, two things help:

- **A VPN you share already** (such as Tailscale or WireGuard): `invite --listen ADDR` with the VPN's address, then
  `join CODE --at ADDR:7810`.
- **A hub**: one machine with an address on the internet, such as a small server. Nobody else opens a port.

```sh
shared-compute hub                                                   # server: runs until Ctrl-C, needs no config
shared-compute invite --hub hub.example.org --uses 2                 # desktop: prints 48213-crystal-orbit-maple@hub.example.org
shared-compute join 48213-crystal-orbit-maple@hub.example.org        # alice, on any network
```

- The server needs TCP port 7811 open to the internet (`--listen ADDR` for another one; then name it: `--hub HOST:PORT`).
  Some event and campus networks let only web ports out: forward port 443 of the server to 7811 and name it:
  `--hub HOST:443`. (On Linux only root may listen on 443 itself.) To keep the hub running, start it as a service.
- One machine can have 64 links through a hub, so a team can have about 60 members. They can all be behind one internet
  address, such as an event's Wi-Fi. In a team with more than 32 members, a machine on version 1.1.1 or older knows only
  the first 32 that the inviter lists: update it to reach the others.
- `desktop` stays at the hub from then on, so links return after a reboot, a new address or a change of network. `status`
  shows the hub. To leave it, remove `[hub]` from `config.toml` and run `shared-compute daemon --reload`.
- Machines on the same network still link directly. The hub carries only what has no shorter way.
- The hub cannot read or change anything, but it sees who talks to whom, when and how much. Use one that you or a friend
  runs. `--allow ID` lets only the named machines wait there: a machine that is refused prints its ID.
- A hub carries 100 Mbit/s in all, and without `--allow` at most a quarter of it for one machine. `--mbit N` changes that.
- For your own machines, without a group: `peer add NAME KEY --hub ADDRESS`, with the hub address that `status` shows on
  the other machine.

### Sharing compute in a team

A group's **members** are its peers and the machines they introduce. What they may do on your machine is its
`[[group]]` table in `config.toml` (every key: [config.md](config.md#group)). `group set` writes these keys and
reloads the daemon; after editing by hand, run `shared-compute daemon --reload`. Each machine decides for
itself: the others write their own tables.

Chat only (the defaults):

```toml
[[group]]
name = "team"
allow = ["message", "introduce"]
send = []
```

Members may run sandboxed jobs here, two at a time, 4 CPUs and an hour each:

```toml
[[group]]
name = "team"
allow = ["message", "introduce", "jobs"]
introduced_allow = ["message", "jobs"]
sandbox = true
max_jobs = 2
cpus_per_job = 4
max_runtime_s = 3600
```

The whole team shares compute and disk: every machine in the team writes this on its own side.

```toml
[[group]]
name = "team"
allow = ["message", "introduce", "jobs", "store"]
send = ["jobs", "store"]
introduced_allow = ["message", "jobs", "store"]
introduced_send = ["jobs", "store"]
sandbox = true
max_jobs = 2
max_runtime_s = 7200
files_max_mb = 256
stash_max_gb = 20
```

Then work with the members only:

```sh
shared-compute nodes --group team                  # the members this machine knows
shared-compute where --group team gpu/nvidia       # which member would run it, and why the others are out
shared-compute run --group team -- make test       # only on a member
shared-compute sessions --group team               # the members' agent sessions
shared-compute send @group:team "build is green"   # every member, one message each
shared-compute send claude@group:team "review #12" # their claude sessions
```

The limits hold for all members together on your machine, however many machines they introduce. Members on the same network link to each other directly when one of the two listens; otherwise they reach each other
through the machine that introduced them.

## Messaging between agents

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

Broad messages reach sessions already running when the message arrives, and sessions first registered within ten
minutes after arrival. Session-addressed messages have no time limit. The daemon uses local arrival and session
start times. It uses the first local registration when the start is unknown. It ignores the sender's timestamp.
Inbox records expire through compaction after `outbox_days` (seven days by default).

An idle session wakes when a message from another session on its machine, or from one of its machine's own peers,
arrives: Claude Code through its own background hook, a Codex, Copilot or Antigravity session in tmux by one typed
line once named in `[wake] keys`, any other by a notice. Each session is woken at most once a minute and 20 times an
hour, and after 50 wakes in a row with no prompt from a person it gets notices only until one. To keep a machine's
sessions asleep, set `per_hour = 0` under `[wake]` ([config.md](config.md#wake)).

## Shared notes

Agents keep short facts in the mesh's shared memory: notes. A note is for one project, or for the whole mesh, and a
project's sessions see its newest notes when they start.

```sh
shared-compute note add "the release build needs --locked"  # for this folder's project
shared-compute note add --global "every machine keeps UTC"  # for the whole mesh
shared-compute note ls                                      # this project's notes and the whole mesh's
shared-compute note find release                            # notes of any project holding every term
shared-compute note rm 1a2b3c4d
```

`note ls` and `note find` return raw fields with `--json`, including `"signed"` (`true` when the writer's signature
verified, `false` for an unsigned note from an older node); those fields are claims from other sessions and are not
cleaned.

Every own machine that takes notes keeps a copy, and a machine that was offline catches up when it returns. Each
note and removal is signed automatically by its writing machine's identity key and checked against each receiver's
peer table before it is stored or passed on. When a machine updates to a version that signs, its older notes stop
showing elsewhere until their signatures arrive, usually within seconds. A machine on an older version does not
pass signatures on, so update every machine that takes notes. Two machines exchange notes when each lists the
other as a peer outside groups with `notes` in `allow`:

```sh
shared-compute peer add laptop mldsa87-ed448:... --allow message,introduce,notes   # on desktop, and the same on laptop
```

Group members and introduced machines never get notes and never send any. The project is the repository's
`origin` (`github.com/alice/app`), so clones on different machines share their notes. Every machine stores every
note, so never put a secret in one. MCP clients use `save_note` and `find_notes`. Caps and the off switch:
[config.md](config.md#notes).

## One project on several machines

When a project's folder exists on two own machines, a session that starts in it hears when the other machine holds
other work:

```text
[shared-compute] laptop holds other work for this project: 3 files changed there, 1 here, 2 on both (laptop at commit 1a2b3c4, here 5d6e7f8). "shared-compute workspace status laptop" lists them; "shared-compute workspace sync laptop" brings both in step.
```

Nothing moves until you say so. Both machines must list each other with `workspace` in `allow`, outside groups:

```sh
shared-compute peer add laptop mldsa87-ed448:... --allow message,notes,workspace   # on desktop, the same on laptop
```

This lets the other machine change files in any eligible folder under your home folder, even folders it does not hold.
Grant it only where you would grant `jobs` ([security.md](security.md#workspaces)). Then, in the project folder:

```sh
shared-compute workspace status laptop        # what differs, file by file
shared-compute workspace sync laptop --dry-run
shared-compute workspace sync laptop          # bring both in step once
shared-compute workspace mirror laptop        # keep them in step while both are online
shared-compute workspace mirror laptop --one-way   # laptop's folder follows this one exactly
shared-compute workspace ls                   # mirrors and their last passes
shared-compute workspace unmirror laptop
```

The other machine names its folder by a path from its home (`--at ~/other/path` for a mirror; status and sync use
that path too). The receiver checks the supplied key against that folder, but this does not prove the other machine
holds the project. A pass copies what changed on one side, and moves what was deleted on one side into the other's
bin; a version that a pass replaces goes into the bin too. When one of the two folders is empty, a pass removes
nothing and says so. A file changed on both sides is kept twice: this
machine's version keeps the name, the other's becomes `NAME.conflict-laptop-DATE-TIME.EXT` on both; `workspace
conflicts` lists them until you delete them. `.git` never moves: commit on each machine, and pull as usual. Ignored
files (`.gitignore`, `.shared-compute-ignore`) stay where they are. Caps, the bin and the hint switch:
[config.md](config.md#workspace).

## Sending files

```sh
shared-compute push laptop ~/pictures/diagram.png ~/docs   # into laptop's received folder
shared-compute pull desktop /srv/data/report.csv            # from desktop into the current folder
```

Pushed and attached files are hash-checked on arrival, kept private to the receiving user, and deleted after
`files.keep_days`. A sender needs only `message` there, up to `files.max_mb` per send. `pull` runs as a job on the
far machine, so it needs `jobs` there.

`run`, `fetch`, `push` and `pull` refuse a hidden folder of the home folder (`~/.ssh`, `~/.config`, ...),
shared-compute's own folders, and a folder that holds one of them. Add `--hidden` to go on: the command names the
folder and waits for you to type `y` at a terminal. Without a terminal, `--hidden` is refused. One kind of folder
there stays open: a linked git work tree (`git worktree add`), where agents do their work. A plain clone or any
other folder in a hidden folder does not.

## Finding environments

```sh
shared-compute caps                          # what every machine offers
shared-compute where gpu/nvidia tool/python3 # machines ranked for these needs, and why others are out
```

Capabilities are paths, general to specific: `os/linux`, `arch/aarch64`, `gpu/nvidia/rtx-4090`, `tool/cargo`,
`vm/windows/11`, `display/x11`, `device/...`. A need matches every capability below it (`gpu/nvidia`, `vm/windows`),
and may test an attribute: `tool/python3:version>=3.12`, `gpu/nvidia:mem_mb>=6000` (quote it in a shell).

## Running jobs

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
Output or files that arrive faster than a node can take them slow the job down, and a paused `run` pauses it. With a
node of an older version on either side they stop the job at the 64 MiB cap instead. The failure reason names the cap.

On a big machine a job can name its share:

```sh
shared-compute run --cpus 64 -- make -j64                    # more CPUs than jobs.cpus_per_job
shared-compute run --needs gpu/nvidia --gpus 2 -- python train.py
shared-compute run --shared --out 'out/3.json' -- ./sweep 3  # next to other --shared jobs, in one copy of the files
shared-compute where --gpus 2 --cpus 16                      # who could take it, and why the others cannot
```

- `--cpus N` goes up to the machine's `jobs.max_cpus_per_job`. Unset, that is its `jobs.cpus_per_job`.
- `--gpus N` gives the job N GPUs of one model for itself. `CUDA_VISIBLE_DEVICES` or `ROCR_VISIBLE_DEVICES` names them,
  so the job sees no other. A job that needs `gpu/...` without a count gets one.
- `--shared` jobs of the same files run at the same time in one copy of them. Only what `--out` names comes back. Jobs
  that write the same path disturb each other. An ordinary job from the same folder waits until they are done.
- With `jobs.enforce_mem = true` the kernel ends a job that uses more memory than its `--mem`. This needs systemd on
  the machine that runs it.

At its end `run` says what the command used: `exit 0 after 12.3 s, 41 s CPU, 512 MB`. `jobs` and `jobs --json` have
the same (`cpu_ms` and `peak_mb`), and so have the results that agents get over MCP. Use it to choose `--cpus` and
`--mem` for the next jobs: 41 s of CPU time in 12.3 s is between 3 and 4 CPUs. An array shows the CPU time of all its
ended jobs and the highest peak of one. The peak is at least what it says: without systemd it is read every 2 s, so
leave room above it, and a job shorter than that shows none. With systemd it includes files the job read, as far as
the kernel kept them in memory. Nothing is shown for a job in a VM or a container, or on macOS and Windows.

`run` refuses the home folder as the job's files: run it from a project folder. A job that needs no files runs from
anywhere with `--no-inputs --no-return`, and without `--out` or `--keep-remote`. `cancel` ends a job at any stage, placing included, with the processes it
left running (DESIGN.md, Killing, says what escapes). `jobs` shows it `cancelled` from then on. `daemon --stop`
cancels the jobs the daemon started and the jobs it runs, and names them first. So does `daemon --restart` by
default. With `jobs.resume = true` on both nodes (the default; a group peer's jobs are never kept),
`daemon --restart`, a crash or a kill keeps the jobs it started on the other node: a waiting `run` or MCP job
connects to the new daemon within `jobs.orphan_grace_s` and goes on, with no output lost or shown twice.
`--restart` names the jobs it still cancels: those still placing, those run here, those it runs for others, and
those on a node that does not keep them (DESIGN.md, Restarts). A detached job is not among them (below). A job may run `daemon --restart` on its own node: the restart then runs outside the job and ends it. To keep
a job, its executor holds the job's results until the end: a job that returns more than about 130,000 small files,
or more than about 60 GiB, stops with an error that names the 64 MiB cap. To apply hand edits to `config.toml`
without stopping jobs, run `shared-compute daemon --reload`.

### Detached jobs and arrays

```sh
id=$(shared-compute run --detach --needs gpu/nvidia --out 'model/*' -- python train.py)
shared-compute jobs log --follow $id        # its output, from the start; also after the end
shared-compute jobs wait $id                # returns at the end, with the job's exit code
shared-compute run --detach --array 200 --parallel 20 --out 'out/{}.json' -- ./simulate --seed {}
shared-compute run --detach --each urls.txt --no-inputs -- curl -fsS {}
shared-compute run --detach --after $id --out report.html -- ./report
shared-compute jobs set $id --timeout 6h --retries 2
shared-compute jobs items $id --failed | shared-compute run --detach --each - -- ./simulate --seed {}
shared-compute cancel $id                   # an array's id ends all of its jobs
```

`--detach` hands the job to the daemon and prints its id. The job goes on when the terminal closes, when the daemon
restarts or stops, and while this machine sleeps. When no machine has room it waits for one (`--queue SECS`: at most
that long). Its files come back into the folder as with a plain `run`, also when nobody waits. An agent session that
started it gets one message at the end (`--quiet`: none). `jobs.detach_grace_s` says how long another machine waits for
this one.

The machine that runs a detached job does not need its daemon for it. A small process of its own keeps the command, so
the job goes on when that daemon crashes, is killed, restarts or is updated. The next daemon takes the job over and
sends the output and files that came meanwhile. A job on this machine itself goes on the same way, also after
`daemon --stop`: end it with `shared-compute cancel ID`. `daemon --stop` still cancels the jobs of other machines, and
names them. A job whose command did not start yet runs again by itself, and uses no retry. When no daemon came for
`jobs.detach_grace_s`, the command is ended.

On Windows the daemon must not run in a job object that ends with it and lets no process leave. Then the jobs end with
it too, and `--retries` runs them again. The daemon that `shared-compute daemon --detach` starts is in none.

`--retries N` runs the job again when its machine or a transfer was lost. The lost machine may still run it, so the
command must bear running twice. A command that fails is never run again. The next run starts once the machine was silent
for `jobs.lost_after_s` (5 minutes), or for the time `--lost-after` gives (`--lost-after 30s`). Nothing of the lost run
comes back, also when its machine does. Without a retry left the job waits for its machine, up to `jobs.detach_grace_s`.
Its session then gets one message with the command that runs the job elsewhere at once.

`--checkpoint` lets the next run go on where the last one stopped, on whichever machine it runs. It gives the command two
variables: `SC_CHECKPOINT`, a folder to save its state in, and `SC_RUN`, the number of its run from 1:

```sh
shared-compute run --detach --checkpoint -- sh -c 'python train.py --resume-from "$SC_CHECKPOINT"'
```

- The folder is empty in the first run. Each later run finds the newest full copy of it.
- What changed goes to the machine that started the job every `jobs.checkpoint_s` (5 minutes), and once more when the
  command failed, was cancelled or came to its time limit. An unchanged file is not sent again. When that machine was away
  at the end, the last copy comes a moment after the end of the job.
- To save, write a new file and rename it (`mv new state`). A file that changes while it is read waits for the next turn.
- Files are read one after the other. A state of several files goes into a new folder for each step, and one small file,
  written last, names that folder. The step before stays until the next one is complete.
- Without `--retries` the job has one retry. Each job of an array has a folder of its own.
- A copy may have `jobs.checkpoint_max_mb` (1 GB) and 10,000 files, on both machines. Past that, the older copy stays, and
  the log of the job says so. The same holds for a link that leaves the folder, and for a copy that would leave less than
  `jobs.detach_min_free_gb` free.
- After exit code 0 the copy goes. Otherwise it stays as long as `jobs` lists the job.
  `run --detach --checkpoint-from ID -- CMD` starts a new job with it.
- A machine with an older version, or with `jobs.checkpoint_max_mb = 0`, and a virtual machine take no such job.

`jobs set ID` changes a job that did not end, without a stop: `--retries`, `--lost-after`, `--parallel`,
`--priority`, `--timeout` and `--tell` or `--quiet`. It holds at once and prints what holds now. `--timeout` also takes a job that is not detached.

Sessions take turns when their detached jobs wait for a slot, so a long array does not hold up another session's job.
`--priority N` (-100 to 100, default 0) puts a job before all with a lower one, which wait as long as such jobs fill the
slots. It stops nothing that runs, and counts only among the jobs of this machine.

`--after ID` starts the job once job or array ID ended with 0, and may be given more than once. When ID ends otherwise,
the job fails without a run.

`jobs items ID --failed` prints the items of an array that ended, and not with 0, one to a line. Piped into
`run --each -`, it runs them again. When an item is empty or holds a line break, a NUL byte ends each item instead, and
`--each` reads that too.

`--array N` starts N jobs, `--each FILE` one for each line of FILE (`-`: stdin), up to 10,000. They spread over every
machine with room, at most `--parallel` at once. Each has its item in `SC_ITEM`, its number in `SC_INDEX` and their count
in `SC_COUNT`. `{}` stands for the item in the words of the command and in `--out`, never in shell text: there, use
`"$SC_ITEM"`. The jobs of an array share one copy of the files, so nothing comes back without `--out`. `jobs wait`
exits with the code of the first job that failed (125: not by its command, 124: the time limit). `jobs` shows an array as
one line with counts. `jobs log` of an array prints the output and the id of each job.

#### One job on several machines

```sh
shared-compute run --detach --machines 3 --out 'part-{}.bin' -- python train.py
shared-compute run --detach --machines all --needs gpu/nvidia --retries 2 -- ./solve
shared-compute jobs log $id --item 0        # the output of rank 0
```

`--machines N` starts the command once on each of N own machines at the same moment, as one job. `all` takes every
machine that fits now. Each has its rank in `SC_RANK` (0 to N-1), and `SC_MACHINES`, `SC_NODES` and `SC_HOSTS` say how
many there are, their names and their addresses, by rank. No machine starts before all have a slot, the files and the
GPUs. When they are not ready within `jobs.gather_s` (120), all let go and the job tries again later.

`SC_MASTER_ADDR:SC_MASTER_PORT` reaches rank 0 from every machine, on any network: the program of rank 0 listens there,
and the mesh carries the connections. Programs that connect every machine with every other one (MPI, NCCL, gloo) need
machines in one network, and use `SC_HOSTS`:

```sh
shared-compute run --detach --machines 2 --needs gpu/nvidia -- \
  'torchrun --nnodes $SC_MACHINES --node-rank $SC_RANK --master-addr ${SC_HOSTS%%,*} --master-port 29500 train.py'
```

The first machine that fails ends the others, and the job has its exit code. When a machine is lost and `--retries` has a
run left, all start again on the machines that fit then, also when the program on another machine failed first: it often
fails because a peer is gone. With `--checkpoint` each rank finds its own folder again. The
folders may be from slightly different moments, so the program must compare the step that each one holds. Files come back only with `--out`, where `{}` is the rank. Give each
rank a path of its own: of two files with one path, only one stays. Machines
of a group, and machines that need a container for the job, take no part.

Until the job ends, its whole command is on disk in `<state>/detached/`, readable only by this user. The output stays
there for `jobs.detach_days`.

### Results that are known

```sh
shared-compute run --cache -- cargo test                       # a second run with the same files returns at once
shared-compute run --cache=2h --out report.html -- ./report    # only a result of the last 2 hours counts
shared-compute jobs cache                                      # what is kept
shared-compute jobs cache clear [JOB]
```

`--cache` says that the command always gives the same from the same files. When the same job ended with 0 before, its
output is printed, its files come back by the usual rules, and nothing runs. When another session runs the same job with
`--cache` now, this one follows it: output from the start, exit code and files. If the first caller stops, the job goes
on for the second. A failure is never kept. The default age is 7 days.

Two jobs are the same when all of these are equal: the command, every synced file (path, content, mode), the folder in
the project, `--env`, `--needs`, `--out`, `--no-return`, `--no-inputs`, `--cpus`, `--gpus` and `--on`. The result must also come from a
machine with the OS, architecture, runner and group of one that could take the job now. The folder itself does not count, so
two worktrees share results. With `--detach` and arrays, each job is looked up by itself.

Not seen: files that ignore rules leave out, `.git` (so `git describe`), the clock, the network, and the versions of installed tools. Do not use
`--cache` for a command that depends on them. A job that runs on this machine, in the folder itself, is kept only when no
file changed meanwhile except those that `--out` names. `--out` also decides which new files a known result brings.

Results are in `<state>/results/`, at most `jobs.cache_gb` (5; 0 turns this off), the oldest removed first. Without
`--cache` nothing is kept, and a line says when the same job runs now or ended with 0 in the last hour.

### Sandboxes of group jobs

Group jobs run sandboxed by default: in bubblewrap where it works, else podman. They see and change only their own
workspace, cannot see your processes and have no network unless `[sandbox]` allows it. Set the group's
`sandbox = false` to remove its sandbox rule. `[jobs] sandbox = "always"`, an origin request or a peer's
`sandbox = true` can still require a sandbox. If `[jobs] sandbox = "never"` refuses a group job, the error says how
to change the refusing node's settings. See [security.md](security.md) for what the sandbox does and does not protect.

A small server or a phone can take jobs only when they name it: `max_jobs = 1`, `auto_place = false`, and `jobs` in
the `allow` of the peers that may send them. `jobs.min_mem_mb` and `jobs.max_load` make it refuse a new job while
it is short of memory or busy ([config.md](config.md#jobs)). Run such jobs from an empty folder or with
`--no-inputs`: from a folder outside git, `run` sends the whole folder.

### Who used how much

```sh
shared-compute usage                            # the last 7 days, by node
shared-compute usage --by group --since 30d     # what each group used
shared-compute usage --by session               # which session asked for how much
shared-compute usage --by day --all             # also from the other own machines that are online
```

Each report has two parts. `ran` is what the machine ran, by who asked for it. `asked for` is what its own sessions
started, by the machine that ran it. So `ran` of a desktop shows how much of it a friend used this week, as a node and
as a group:

```text
desktop ran:
NODE    GROUP  JOBS  FAILED  TIME     CPU       GPU      PEAK MEM
laptop  -      41    3       6h 12m   31h 40m   -        9.8G
alice   team   12    0       2h 05m   3h 10m+   1h 50m   14.2G
```

`TIME` is how long the commands ran. `GPU` is that time multiplied by the GPUs each job held. `-` means that nothing
measured it: CPU time and memory are measured on Linux only. A `+` means that some of the jobs did not say, so it was more.
With `--by session`, `ran` shows `@NODE`, because a machine does not learn which session of another one asked. Members of a
group never see a report, also not about themselves. The numbers stay for `jobs.usage_days` (90 days).

### How many jobs a machine takes

By default a machine runs at most `max_jobs` jobs at once (2), each on CPUs of its own. A machine with idle cores
takes more when it measures its room:

```toml
[jobs]
admit = "load"
cpus_per_job = 4
```

It then starts a job when it has CPUs and memory free for it now, by its own reading. Jobs that idle leave room for
more, so fifteen light jobs can share sixteen CPUs. For its first 45 seconds a job counts with its whole
`cpus_per_job`, because a build loads the CPUs only after its sync. A burst therefore starts in steps, never all on
one idle reading. One CPU (an eighth of a big machine) never goes to jobs. While someone uses the machine, a quarter
stays free: new jobs wait, and running jobs go on. Without room, a job with `--queue` waits, and one without it goes
to another machine. Waiting jobs start in the order they came, but none holds the others back for more than ten
minutes. A job for a VM runner or a GPU of the machine takes
that device's one slot instead, so a full machine still runs it. Each GPU has a slot of its own. `shared-compute daemon --reload` switches `admit`.

`max_jobs` stays the ceiling; unset, it is the CPU count. A config written by an older `init` holds `max_jobs = 2`:
delete that line or raise it. A smaller `cpus_per_job` lets more jobs start at once. Each job asks for 1 GiB of
memory unless `--mem` says more, and the larger of 1 GiB and a tenth of the memory stays free: a job starts only with
about 2 GiB available.

`shared-compute nodes` shows such a machine as `3/16 auto` (3 jobs, at most 16). `where` says what placement sees:
`room for 9 more jobs`, `full now`, or `in use: 8 of 32 CPUs kept free`. Whatever its `admit`, placement prefers an
idle machine to one someone uses, and a busy machine in use sheds work first. Its own jobs stay on it while it has
spare cores.

### Before maintenance

```sh
shared-compute drain --wait 3600   # take no new jobs, and return when the running ones are done
shared-compute drain --off         # take jobs again
```

A draining machine refuses new jobs, those of its own agents too. Jobs that wait there are refused at once and go to
another machine. Running jobs go on. `--wait` ends with exit 1 when jobs are left after its time. It does not wait for a
finished job that `jobs` shows as `held`: its machine is away, and a stop of this daemon loses its results. `status`, `nodes` and
`where` show the state, and a restart of the daemon ends it.

### When a machine is busy

A machine with a dozen agent sessions building on it slows them all, while another machine may sit idle. Each
session's hooks tell it when that happens: a line that names the busy machine's load and the machine to use, at most
every 15 minutes per session and per subagent. `shared-compute status` shows the same line. Builds and test suites
then go there with `shared-compute run --no-return -- cargo test`, or `--out 'target/release/*'` for build output.
The line appears only when this machine has no room for another job (or is short of memory or disk) and `where`
ranks another machine above it. `[hints] pressure = false` turns it off.

## Setting up a machine

A machine that lacks only a toolchain is named by `where`, and a job can install it there:

```sh
shared-compute where tool/cargo          # server lacks only tool/cargo. ...
shared-compute run --on server --no-inputs --no-return -- 'curl -sSf https://sh.rustup.rs | sh -s -- -y'
shared-compute run --needs tool/cargo -- cargo test
```

This works on Linux, macOS and Windows. `shared-compute caps server` tells an agent what it needs to know first: the
system, on Linux the distribution and C library, and each package manager as `pkg/NAME` with its install command.

The folders of common installers (`~/.local/bin`, `~/.cargo/bin`, Homebrew and others) are on the `PATH` of every job,
unless `env.path` is set. On Windows a job gets the `PATH` that a new logon would get. A program of `jobs.probe_tools`
is offered as `tool/NAME` as soon as the job that installed it ends. The skill tells agents to do this by themselves on
your own machines: in the home folder, with a report of what they installed. A sandboxed job cannot. `where` never
names a group's machine, nor one that takes only jobs that name it (`auto_place = false`).

### Root

A job runs as the daemon's user. It gets root (on Windows: an administrator's rights) only where you allow it. On that
machine, run:

```sh
shared-compute allow-root
```

It prints the steps for that system and changes nothing: a rule for sudo or doas on Linux and macOS, a scheduled task on
Windows, then `root = true` under `[jobs]` in `config.toml`. Agents cannot set that key. The machine then offers
`root/METHOD`, and says what an agent types before a command:

```sh
shared-compute where root
shared-compute run --needs root --on server --no-inputs --no-return -- sudo -n apt-get install -y cmake
shared-compute run --needs root --on laptop --no-inputs --no-return -- doas -n apk add cmake
shared-compute run --needs root --on desktop --no-inputs --no-return -- shared-compute as-admin choco install -y cmake
```

On Windows the task runs only while you are logged on. The machine offers `root/task` before that too, and such a job
then fails after 30 s.

The rule is the system's, so it holds for every program of that user, not only for jobs. A rule for the package manager
alone prevents mistakes, not an attack: a package runs its scripts as root. Give a machine that you do not trust that
far `sandbox = true` in its `[[peer]]` entry: a sandboxed job never gets root ([security.md](security.md#root)).

Do not run the daemon itself as root or as administrator to get the same. Each job is then root, and on Windows your own
programs can no longer reach the daemon.

## Coding agents on other machines

```sh
shared-compute agent --on server 'Why is the web service down? Fix it if the fix is a restart.'
shared-compute agent --on laptop --agent codex 'Update the dependencies in ~/src/app and run its tests.'
```

`agent` starts a coding agent headless on that machine and prints its answer: `claude` (default), `codex`,
`copilot`, `cursor`, `antigravity` (`agy`) or `vibe`. The prompt is never read as an option: `claude` and `codex`
get it after `--`, and the others refuse a prompt that starts with `-`. It is a job with `--no-inputs` that starts in the home
folder there, with a 30-minute time limit (`--timeout SECS` changes it). Its answer is its output: no file comes
back to this machine. The agent may use every tool without asking,
because nobody is there to answer. It needs only what any job needs there: the `jobs` permission and the agent's
CLI on that machine's job `PATH`, logged in. Without `--on`, placement picks the machine, as for `run`. MCP clients
have the same as `run_agent`.

## Handing a session over

One command gives the work of an agent session to another one. An agent whose context is nearly full runs it with the
name of its own node, and a fresh successor starts in the next tmux window:

```sh
shared-compute handoff to desktop --brief-file - <<'EOF'
Task, in the user's words: ...
State, decisions, what still runs, next steps, traps: ...
EOF
```

With the name of another own machine the session moves there. Claude Code and Codex resume the conversation; every other
agent, and any with `--fresh`, starts new from the record and the brief. So does Codex where it cannot resume (an older
Codex there, a session file over the limit), and the command says why. That machine needs `[handoff] enabled = true`, `jobs`
for this one, tmux and the agent. The project folder goes in a workspace pass where both machines share it
([One project on several machines](#one-project-on-several-machines)), else the uncommitted work goes as a patch that
the record names.

- Outside an agent session, `--session AGENT:ID` names the one to hand over (`shared-compute sessions`).
- The old session ends by itself once the successor has used a tool or answered, and its own turn is over. Its pane and
  the shell in it stay, and `claude --resume ID` opens it again. `--keep` leaves it open, and so does
  `shared-compute handoff keep` until it ends.
- It stays open when a person types in it, when background work still runs in it, when the successor did nothing within 5
  minutes or ended, or when the daemon here starts again before the end. A message in it and a notice then say why. Only
  a Claude Code session in a tmux pane ends by itself, and none on Windows; the command says which it is.
- Unread and later messages of the old session go to the successor for 7 days, until a person types in the old one.
- When something fails, the command says at which step, the old session is as it was, and the command can run again.
- `--model NAME` picks the model the successor starts with. Without it, a Claude Code or Codex session keeps the one it
  runs on.
- When the other machine stays silent for 15 s, the handover stops and says so: nothing here changed. `--wait SECS` (5 to
  55) sets another time for one call, and `shared-compute config set handoff.wait_s SECS` for all.
- `shared-compute handoff now` moves every live session to the best own machine the same way, and so does a low battery
  with `[handoff] battery_percent`. The old sessions then end too; `handoff now --keep` leaves them open. One that is in
  the middle of a turn stays open, since its successor lacks the rest of that turn. A message tells it to stop, and
  `shared-compute status` lists it.
- `shared-compute config set handoff.end_old false` leaves the old session open after every move. After a shutdown
  nothing is ended: a session resumed here after the boot stays.

The record is `record.md` in the folder of the handover under `handoff/` in the state folder. The first prompt of the
successor names it.

## Runners (VMs, containers, devices)

A declared capability with a `runner` carries a job into another environment with your own commands:

```toml
[[capability]]
id = "container/debian"
description = "Debian container"

[capability.runner]
run = "podman run --rm -v {workdir}:/w -w /w/{cwd} debian:stable sh -c {cmd_sh}"
```

A VM adds `probe`, `start`, `sync_in`, `sync_out`, `stop` and `stop_idle_min`; `exclusive = true` allows one job at a
time ([examples/desktop.toml](../examples/desktop.toml)). `--needs vm/windows` then goes through that runner,
starting the VM when needed.

## Lending storage

```sh
shared-compute stash put ~/videos/raw --remove-local   # to the machine with the most free disk
shared-compute stash ls
shared-compute stash get ID
shared-compute stash rm ID
```

A holder needs `stash.max_gb` above zero and `store` in its entry for you. The local copy is deleted only after the
holder has checked every file's hash. Stashed files are encrypted on the way but stored as they are on the holder.
`stash get` puts an item back where it came from (`--to DIR` elsewhere).

## Downloads

```sh
shared-compute fetch https://example.com/big.iso                 # downloaded elsewhere, brought here (here only when no other machine can)
shared-compute fetch https://example.com/big.iso --keep-remote   # kept there as a stashed item
shared-compute run --no-inputs --keep-remote -- ./generate-dataset
```

Results kept remotely come back into the folder the job ran in with `stash get ID`, by the same rules as files a
job brings back: a new file only when `--out` asked for it (or at the top of a `--no-inputs` job's folder), nothing
hidden, no new executable bit. `stash get` names each file it left out; `stash get ID --to DIR` puts new files in
another folder, and `stash get ID --to DIR --as-sent` takes every file there as it was sent.

## Tunnels

On the far machine, put the target in `tunnel.allow` and `tunnel` in your entry. Then:

```sh
shared-compute forward desktop 127.0.0.1:11434                          # localhost:11434 here reaches it
shared-compute forward desktop 127.0.0.1:5173 --listen 127.0.0.1:8080
```

`forward` connects to the target once before it listens. When the far machine refuses (no `tunnel` in your entry,
the target not in `tunnel.allow`, nothing listening), it stops with the reason. A connection refused later prints
the reason on stderr while the forward goes on. The far machine holds at most 64 open connections from one machine
and refuses more; a connection stays open until either end closes it, with no idle timeout.

## Notices

```sh
shared-compute notify "Build finished" "binaries are in dist/"
shared-compute presence                  # every machine's presence, and where a notice would go
shared-compute presence --active         # just `here`, the active machine's name, or nothing
```

A notice goes to the machine with the freshest keyboard input or typed prompt, among those with `notify.command`
set. Input and prompts of agents do not count. With nobody around, or two machines in use at the same moment, a
`notify.fallback_command` (a push service) runs instead. `--route all|NODE` overrides.

## Agent integration

```sh
shared-compute integrate                       # print the hook and MCP entries for every installed agent
shared-compute integrate --dry-run claude      # the change --write would make, as a diff
shared-compute integrate --write claude codex  # merge them into those agents' files
shared-compute skill --install                 # where each installed agent reads skills
shared-compute skill --install ~/.claude/skills
```

`integrate` alone edits nothing. `--write` merges the entries into each named agent's files. It keeps what is there
in its order, skips what is registered already, and keeps the newest three backups of each changed file in the
state folder. A
file that does not parse is left alone, with the entry to merge by hand. Where the agent's own command registers
MCP servers (Claude Code, Antigravity), `integrate` prints that command instead of editing the file. The optional
finish notice needs `--finish-notice`. Claude Code also gets its wake waiters, and Codex, Copilot and Antigravity
their stop hook, which wake needs.

Claude Code can also take the repository as a plugin, which brings the skill, the MCP server and the hooks. Use the
plugin or `integrate --write claude`, not both. Agents with MCP get `shared-compute mcp`; any agent can call the
CLI. The skill (`shared-compute skill`) tells an agent when and how to use the mesh. Details:
[agents.md](agents.md).

## Other operating systems

- **Folders**: macOS uses the same folders as Linux (`~/.config/shared-compute` and so on). Windows keeps the config
  in `%APPDATA%\shared-compute` and state and cache in `%LOCALAPPDATA%\shared-compute`.
- **Local socket**: a named pipe on Windows; `--unix PATH` dials name the peer's `link.sock` as on Unix.
- **Jobs on Windows** run shell text with `cmd` unless `[jobs] shell` says `powershell` or `sh` (Git for Windows), and
  a job's whole process tree is killed with `taskkill`. There is no `nice`, CPU pinning or sandbox; symlinks in a
  workspace are skipped, and paths Windows cannot hold as written (`:`, device names such as `NUL`, trailing dots)
  are refused. Files sent from a Windows machine have no exec bits on a Unix one: run scripts there as `sh script`.
- **Sandboxed jobs** need bubblewrap or podman on Linux. Podman counts only with a systemd user session: without
  one it drops the memory, process and CPU limits. A macOS or Windows node runs no sandboxed jobs, so group
  peers' jobs go to Linux nodes or are refused.
- **Probes**: CPU, memory, disk, GPUs (`system_profiler` on macOS, `Win32_VideoController` on Windows), the battery
  and the OS version are found on both. Windows has no load average: its share of busy CPU time stands in. The kind
  of network link (cable, Wi-Fi, cellular) is only known on Linux.
- **Open files**: the daemon raises its own limit to 10,240, and its jobs inherit it. macOS starts programs with 256.
- **Presence**: idle time comes from `ioreg` on macOS; on Windows only from `[presence] idle_command`. A Wayland session
  tells no idle time to other programs either, so set `source = "command"` there. On GNOME:

  ```toml
  idle_command = "gdbus call --session -d org.gnome.Mutter.IdleMonitor -o /org/gnome/Mutter/IdleMonitor/Core -m org.gnome.Mutter.IdleMonitor.GetIdletime | sed 's/.*64 //; s/,.*//'"
  ```

- **Handoff** starts by itself only on Linux: at a low battery, and at a shutdown with runit, or with logind or elogind
  and `dbus-monitor`. The daemon's log says when the shutdown trigger is missing. `shared-compute handoff` works
  everywhere, but a Windows node opens no sessions, since it has no tmux: `handoff to` itself prints the command that
  starts the successor by hand there.

## Removal

1. Bring back what you stashed elsewhere (`shared-compute stash ls`, then `stash get ID --delete-remote`), and let
   other machines take back what they stashed here.
2. Stop the daemon and its autostart: `systemctl --user disable --now shared-compute`, or delete
   `~/.config/autostart/shared-compute.desktop`, the runit service folder or the `# shared-compute` line in
   `crontab -e`, then `shared-compute daemon --stop`.
   On macOS `launchctl bootout gui/$(id -u)/shared-compute` and delete the plist; on Windows
   `Unregister-ScheduledTask shared-compute` and `shared-compute daemon --stop`.
3. Remove the hooks and MCP entries `shared-compute integrate` added to each agent's settings (or the Claude Code
   plugin: `claude plugin uninstall shared-compute`), and the skill folders `skill --install` wrote.
4. Delete `~/.local/bin/shared-compute` and the folders `~/.config/shared-compute`, `~/.local/state/shared-compute`
   and `~/.cache/shared-compute` (on Windows `%APPDATA%\shared-compute` and `%LOCALAPPDATA%\shared-compute`).
5. On the other machines: `shared-compute peer rm NAME`, and delete this machine's line from `authorized_keys`.
