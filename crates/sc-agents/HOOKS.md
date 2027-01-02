# Agent hooks and session state

What each built-in adapter relies on: where the agent keeps its live sessions, which hook events it has, what a
hook receives and prints, and whether the printed text reaches the model. `shared-compute hook AGENT EVENT`
reads the input, and `hook_output` prints the output.

"How verified" names what was read. Claude Code was checked end to end. For the other five, the formats come
from the installed build's own schema, source or documentation. Codex, Copilot and Antigravity hooks were later
seen running live (see Wake). Versions are the ones examined. Recheck an agent after a major update.

## Summary

| agent                      | adapter       | events registered                                    | injects text | output shape                                                           |
|----------------------------|---------------|------------------------------------------------------|--------------|------------------------------------------------------------------------|
| Claude Code                | `claude`      | `SessionStart`, `UserPromptSubmit`, `PostToolUse`    | yes          | `{"hookSpecificOutput": {"hookEventName": E, "additionalContext": T}}` |
| OpenAI Codex CLI           | `codex`       | `SessionStart`, `UserPromptSubmit`, `PostToolUse`    | yes          | same as Claude Code                                                    |
| GitHub Copilot CLI         | `copilot`     | `sessionStart`, `userPromptSubmitted`, `postToolUse` | yes          | `{"additionalContext": T}`                                             |
| Cursor (`cursor-agent`)    | `cursor`      | `sessionStart`, `beforeSubmitPrompt`, `postToolUse`  | yes          | `{"additional_context": T}`                                            |
| Mistral Vibe               | `vibe`        | `session_start`, `pre_agent`, `post_tool`            | yes          | `{"hook_specific_output": {"additional_context": T}}`                  |
| Google Antigravity (`agy`) | `antigravity` | `SessionStart`, `PreInvocation`                      | yes          | `{"injectSteps": [{"systemMessage": {"systemMessage": T}}]}`           |

`hook_output` returns `None` for any other event and when there are no messages: the hook then prints nothing.
`T` holds the pressure hint, the project's new notes and the messages, in that order; on these events only.

Not registered by `hook_events`, offered separately by `integrate`:

| agent       | `prompt_events` (user sent a prompt)                      | `stop_events` (turn finished) | JSON required on stdout                            |
|-------------|-----------------------------------------------------------|-------------------------------|----------------------------------------------------|
| claude      | `UserPromptSubmit`                                        | `Stop`                        | no                                                 |
| codex       | `UserPromptSubmit`                                        | `Stop`                        | no                                                 |
| copilot     | `userPromptSubmitted`                                     | `agentStop`                   | no                                                 |
| cursor      | `beforeSubmitPrompt`                                      | `stop`                        | no (an empty reply blocks only `failClosed` hooks) |
| vibe        | `pre_agent`                                               | `post_agent`                  | no (empty stdout is a no-op)                       |
| antigravity | none (`PreInvocation` also fires after every tool result) | `Stop`                        | yes, every event: print `{}`                       |

## Wake

How each adapter wakes an idle session (DESIGN.md, Agents, Wake). `wake_events` are the events whose background
hook runs the waiter (`shared-compute hook AGENT EVENT+wait`); `prompt_marker` is the text that shows an empty
prompt with no dialog open, looked for in the last two non-empty lines of the pane. After typing, Enter needs the
marker gone: all three markers vanish once the composer holds text (measured).

| agent              | method        | `wake_events` / `prompt_marker` | how verified                                                                                                                                                               |
|--------------------|---------------|---------------------------------|----------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| Claude Code        | `native`      | `Stop`, `SessionStart` / none   | measured on 2.1.346: with hand-made `asyncRewake` hooks, and with the waiter against a scratch daemon (see below); 2.1.341 wakes the same way                              |
| Codex 0.177.1      | `keys`        | none / `? for shortcuts`        | measured: a line typed with `send-keys -l`, Enter 300 ms later, started a turn, and the prompt hook showed the message. Without the pause nothing was submitted            |
| Copilot 1.0.125    | `keys`        | none / `/ commands`             | measured by hand on 1.0.124, the same way as Codex; through the daemon on 1.0.125 (see below)                                                                              |
| Antigravity 1.5.30 | `keys`        | none / `? for shortcuts`        | measured by hand, the same way as Codex; through the daemon (see below)                                                                                                    |
| Vibe 3.2.3         | `notice` only | none / none                     | submission measured (marker `← sessions`), turn not measured: the account's plan refused the model                                                                         |
| Cursor             | `notice` only | none / none                     | not measured: `cursor-agent` on the machine measured started Grok Build 2.0.15, whose composer took the line (the account was out of usage, and no positive marker exists) |

- **The waiter's lifetime.** Claude Code ends an `asyncRewake` hook at its `timeout` (default 600 s, silently).
  Measured: `"timeout": 3600` and a 660 s sleep woke the session; no `timeout` and a 700 s
  sleep ended the hook at about 610 s with no wake. Measured on 2.1.346: a `Stop` hook with
  `"timeout": 4000` and a 3720 s sleep started at 16:01:13.94 UTC and woke the session at 17:03:13.96, 62 minutes
  later. That is the longest wait measured so far.
  `integrate` registers the waiter with `timeout` 608400 (a week and an hour), and the waiter ends by itself after
  a week. A background hook was measured to live 7 hours and then wake the session; a week is not measured.
- **Foreground or background.** 2.1.341 and 2.1.346 run an `asyncRewake` hook in the background and wake on its
  exit 2 (both measured). A Claude Code without it would run the `Stop` hook in the foreground and wait on the
  waiter. So a stop waiter stays only when the session record says `kind: "interactive"` and a `version` of
  2.1.341 or later; else it ends at once, and `doctor` says native wake is off for that session. The record's
  `status` cannot tell the two apart: while a foreground `Stop` hook runs it stays `busy` (measured), but a real
  session that waited for several background agents also kept `busy` for hours, over turn ends whose stop hooks
  ran in the background. A session with one short background agent showed `idle`. A background hook otherwise
  shows `idle`, or `shell` when the turn left a background command running. A `SessionStart` hook never blocks
  the prompt.
- **Who wrote a prompt.** Claude Code 2.1.358 runs `UserPromptSubmit` for its own prompts too, and the input has no
  field for the source (measured: `session_id`, `transcript_path`, `cwd`, `prompt_id`, `permission_mode`,
  `hook_event_name`, `prompt`). The transcript has one (`origin.kind`, `promptSource`), but it is written after the hook
  runs. Read there: a task's report starts with `<task-notification>`, a subagent's with `<agent-message`, another
  session's with `Another Claude session sent a message:`; a scheduled prompt has no mark. The inputs of Codex, Copilot
  and Cursor have no such field either (their sections below). So presence asks the session's terminal
  (`last_key`), and `person_prompt` knows only these marks.
- **Wakes in a row.** A rewake fires `UserPromptSubmit`, and its `prompt` starts with `<task-notification>`; a
  person's prompt does not (measured). So the prompt hook tells the daemon whether a person prompted the session,
  and `[wake] unattended` counts the wakes since. Antigravity has no prompt event, so its count never starts again
  until the daemon restarts.
- **Measured live** (Claude Code 2.1.346, haiku, two scratch nodes; screens and transcript lines
  kept with the work notes). A message from the peer node woke an idle session 80 ms after `send`, with the text
  wrapped as from a hook. The `Stop` waiter started after a woken turn woke it again 72 s later. A second message
  30 s after a wake was held, then woke the session exactly 60 s after the first, its text opening with the
  wake-limit line. `/clear` gives the same process a new session id in `sessions/<pid>.json` and starts a new
  `SessionStart` waiter; the old session's waiter lives on, so the daemon ends it when the record names another
  session. With that, the old waiter was gone 11 s after `/clear` and a message woke the new session. The daemon
  reads the record under its own home folder, so it must run as the same user with the same `HOME` (or
  `CLAUDE_CONFIG_DIR`). `/exit` ended both waiters at once.
- **Headless Claude Code waits for its background hooks** (measured, 2.1.346). `claude -p` with the waiter hooks
  did not start its turn until the `SessionStart` waiter ended, and did not exit until the `Stop` waiter ended.
  Its session record has `"entrypoint": "sdk-cli"` (`cli` for the terminal UI), so the waiter ends at once there:
  with that check, the same run took 2 to 5 s. At start the record may not yet name the session when the
  `SessionStart` hooks run (measured: a check at once failed), so a start waiter reads it again for up to its 2 s
  start delay. With that, three fresh starts kept their start waiter, and a message woke the session 56 ms after
  `send`.
- **The waiter needs a real Claude Code above it.** On this machine `cursor-agent` and `agent` start "Grok Build
  2.0.15", which ran Claude Code's hooks from Claude's settings file and registered as a `claude` session with no
  pid (measured). An agent that runs Claude's hooks without knowing `asyncRewake` would wait
  for the waiter at every stop. So the waiter ends at once, silently, unless the nearest `claude` process above it
  has a session record (`~/.claude/sessions/<pid>.json`) naming the hook's `session_id` with `entrypoint` `cli`,
  and no `-p` argument. The Cursor adapter
  above was examined against cursor-agent 2026.11 and is unverified against this build.
- **Keys agents need their stop hook.** The daemon learns that a Codex, Copilot or Antigravity session is idle
  only from its stop event (`Stop`, `agentStop`, `Stop`). `integrate` registers it with the other hooks, and
  `doctor` says when it is missing. Codex passes `TMUX` and `TMUX_PANE` to its hooks only as an inference (the
  Codex process has them); when a hook lacks them, the pane comes from the agent process's own environment.
- **Codex's app server.** Measured by the keys agent on 2026-12-12 (terminal UI 0.177.1, app-server package
  0.177.3). `codex` in a tmux pane is one native process with no arguments: the npm launcher replaces itself through
  `process.execve`. On a Node without `execve` the launcher stays as the parent, on the same terminal. The UI talks
  over a Unix socket to `codex app-server --listen`, a child of `codex app-server daemon` (parent pid 1). Neither
  server has a terminal. Hooks run under `--listen` with the environment the daemon started with: its `TMUX` and
  `TMUX_PANE` named the pane that first started it, in a tmux server gone long before. Earlier builds registered
  the session with the server's pid and that pane. So keys found no pane that runs the agent: a real session named
  in `[wake] keys` got no line in 60 s. `whoami` can identify the thread from `CODEX_THREAD_ID`. The daemon keeps
  the hook's folder, hooks flag and pane.
- **Nothing ties the Codex terminal UI to its session id** (measured, same session). Not its arguments: none for a
  new session (`codex resume ID` would name one). Not its open files: its tty, sockets and Codex's SQLite
  databases. The server, not the UI, holds the rollout and `thread-writer-locks/<id>.lock`. Not its environment:
  no thread id. Not its socket: it goes to the server, the same for every thread. Of the files Codex writes,
  `tui-thread-reference-capabilities/<id>` is an empty file made at thread start and held by no process. The
  `threads` table of `state_5.sqlite` has no pid. In `logs_2.sqlite` the server's rows tie thread ids to its own
  connection numbers, and the UI's rows carry its pid but no thread id. The daemon reads no SQLite in any case.
- **So one narrow rule.** The agent process above a hook may run sessions for other clients (Codex: its first
  argument is `app-server`). Then the hook looks for `codex` processes of this user, other than servers, whose
  working folder is the hook's `cwd`. It takes the one terminal they hold in the foreground. A launcher and its
  binary on one terminal count once. That terminal's process is the session's agent process, and its own `TMUX`
  and `TMUX_PANE` name the pane, never the hook's. None, or several: the hook names no process and no pane, and
  the session gets notices. Each hook event names the pane anew. Measured on the real Codex: the UI's working
  folder is the session's `cwd`, and it holds its pane's terminal in the foreground. The server's working folder
  was that folder too, so the server is skipped by its argument, not by its folder. Proven on the real Codex
  (terminal UI 0.177.1 under the 0.177.3 app server): the session registered with the UI's process, and a message
  sent by its exact id made the daemon type the fixed line into its idle pane; Codex started a turn and read the
  message.
- **Limits of the rule.** Two Codex terminal UIs in one folder get no keys. The server runs the turn, so a hook
  can fire for a session with no terminal UI of its own in the foreground. That session may belong to an editor
  extension, its UI may have quit or been suspended mid-turn, or it may be a thread the turn spawned with an id of
  its own. Then it is tied to the one other terminal UI in its folder. A UI that started a new session (`/new`)
  keeps the older session's keys until the new one's first hook event. From then the daemon gives keys only to the
  session that last reported the process. On macOS the process table does not say which process holds a terminal,
  so such a session gets notices there.
- **Before the first prompt.** The terminal UI makes its thread at start (`tui-thread-reference-capabilities/<id>`
  appeared then) but writes no rollout and fires no hook until the first prompt. The server's log shows three hook
  runs after the first `turn/start` and none before; two `SessionStart` commands and one `UserPromptSubmit` were
  registered, so `SessionStart` runs at the first turn (inferred from the count: the log names no event). Until
  then, discovery finds the UI process and takes the newest rollout with its folder, an older session's. So
  `sessions` lists the UI under the old id with no hooks. After the first prompt the hooks register the new id.
  Discovery cannot do better: no file ties the UI to its thread.
- Codex asks the person to review a new or changed hook ("Hooks need review") and runs it only once trusted.
- **Keys on a real Copilot and Antigravity** (measured on 2026-12-12: Copilot 1.0.125 with
  Copilot Fusion, Antigravity 1.5.30 with Claude Sonnet 5.5, each in a tmux pane; a scratch daemon; the installed
  hooks, plus the stop hook in the folder's own hook file). An idle session after one turn got the fixed line
  within a second of `send`. Each started a turn, and its hook showed the message:
  Copilot's `userPromptSubmitted`, Antigravity's `PreInvocation`. Antigravity's model named the message's code
  word in that turn. Copilot's answered that it saw no request; asked by a person next, it quoted the message.
  Both registered with the pid of the agent process in the pane, and its pane.
- **The stop hook comes before the prompt** (measured on Copilot 1.0.125). Copilot ran `agentStop` about 0.2 s
  before it drew `/ commands` again (two turns). Keys planned at that event found the turn's last screen, failed
  the marker check, and the message got a notice and no wake. So the daemon looks for the marker again until 3 s
  after the stop event, and a hook event ends the wait. With that, a message sent mid-turn woke the session after
  the turn. Antigravity's prompt was back in time: a mid-turn message woke it after the turn without the wait.
- **The prompt hook comes after the turn shows.** Copilot ran its `userPromptSubmitted` hook about 1.85 s after
  Enter, and showed `Working` within 0.5 s of Enter. A message in that gap finds the session still stopped, but
  no marker, so no keys; the prompt hook then shows the message in that turn (measured).
  Antigravity, right after Enter, once showed its empty composer and `? for shortcuts` before `Generating...`.
  A wake in that moment would type the line into a turn that is starting.
- **Refusals measured on both.** Text in the composer: no marker, nothing typed, a notice. Mid-turn: nothing
  typed. The agent suspended with Ctrl+Z (both support it) and `cat` in the foreground under a copy of the
  marker: "the agent does not hold the pane's terminal", and `cat` read nothing.
- **The stop hook must be installed.** The installed hooks of Copilot and Antigravity on the machine measured had
  no stop hook (`doctor`: "no stop hook"), so no session of theirs ever counted as idle. The proof
  added it in the folder's own hook file: `.github/hooks/*.json` for Copilot, `.agents/hooks.json` for
  Antigravity. Both load a folder's hooks only once the folder is trusted (by their help and changelog).
- **Dialogs.** Codex shows an update dialog a few seconds after start (Enter installs) and a trust dialog (Enter
  saves). Neither shows the marker, so keys never answer them. The pane is read at the moment of typing.

## Claude Code (`claude`)

- Examined: 2.1.x.
- Processes: `claude`. Commands it runs get `CLAUDE_CODE_SESSION_ID`.
- Live sessions: `~/.claude/sessions/<pid>.json` (or under `$CLAUDE_CONFIG_DIR`), with `sessionId`, `cwd` and
  `startedAt` (ms).
- Hook config: `~/.claude/settings.json`, `"hooks": {"SessionStart": [{"hooks": [{"type": "command", "command":
  "..."}]}]}`. Tool events take a `matcher`.
- Ending one (measured, 2.1.358): at SIGTERM an idle session completes its transcript, removes its record and ends in
  0.5 s; the shell in its pane stays, and `claude --resume ID` goes on from it. The `Stop` input lists `background_tasks`
  and `session_crons`; a waiter that ended is not among them. The record's `status` is `busy`, `idle`, or `shell` while a
  background command runs after the turn.
- A turn that failed (measured, 2.1.358, a model that does not exist): `UserPromptSubmit`, then `StopFailure` with
  `error` (`model_not_found`) and no `Stop`. While Claude Code tries a request again (no network), no hook fires.
- Composer (measured, 2.1.358): a line `❯` and a no-break space between two rules, `!` in its place for a shell command. A
  suggestion is dim (SGR 2); the hint for a command's argument has a colour of its own.
- Input: `session_id`, `cwd`, `hook_event_name`, `transcript_path`, plus fields for each event. A hook that fires
  inside a subagent also gets `agent_id` and `agent_type`, with the parent's `session_id` (the 2.1.346 binary's
  schema text). Measured on 2.1.346: two subagents each got the pressure hint from their first
  `PostToolUse`, in their own transcript, after the main thread had it from `SessionStart`.
- Output: `hookSpecificOutput.additionalContext` reaches the model on `SessionStart`, `UserPromptSubmit` and
  `PostToolUse`.
- How verified: checked end to end on a live install.

## OpenAI Codex CLI (`codex`)

- Examined: 0.172.0. The `hooks` feature is `stable` and on by default (`codex features list`).
- Processes: `codex`. The npm launcher (`node .../codex`) wraps the native binary. Commands it runs get
  `CODEX_THREAD_ID` (inferred from the binary's strings, not seen in a live shell). A `codex app-server` process
  hosts threads for several clients, so discovery skips it and `whoami` relies on `CODEX_THREAD_ID`, with no pid.
  Hooks may run under it: then the session's process is its terminal UI (see Wake).
- Live sessions: `~/.codex/sessions/YYYY/MM/DD/rollout-<time>-<id>.jsonl` (or under `$CODEX_HOME`). Its first
  line is `{"type": "session_meta", "payload": {"id", "cwd", ...}}`, and `payload.id` equals the hook's
  `session_id`. No file names the pid, so discovery takes the newest rollout whose cwd matches the process's.
- Resuming a copied session file (measured on 0.180.0): `codex resume ID` finds a `rollout-*-ID.jsonl` that none of its
  SQLite files know, shows its history and appends to it. It sends the history with the next prompt (seen by a stand-in
  model on localhost). The recorded permissions win over `config.toml`; `-s` and `-a` overrule them. The recorded
  `runtime_workspace_roots` stay writable and the recorded `approvals_reviewer` stays, unless a later
  `thread_settings_applied` line names others. With another folder in the file Codex asks which one to use; `-C` answers.
  Another `model_provider` than the configured one is an error.
- Hook config: `~/.codex/hooks.json`, in the same shape as Claude Code's `hooks` object.
- Events: `SessionStart`, `UserPromptSubmit`, `PreToolUse`, `PostToolUse`, `PermissionRequest`, `PreCompact`,
  `PostCompact`, `SubagentStart`, `SubagentStop`, `Stop`, `SessionEnd`.
- Input: `session_id`, `cwd`, `hook_event_name`, `transcript_path`, `model`, `permission_mode`, plus `source`
  (`SessionStart`) or `prompt` and `turn_id` (`UserPromptSubmit`). The 0.177.1 schemas also have `agent_id` and
  `agent_type` (read in `post-tool-use.command.input`; not seen live).
- Output: `hookSpecificOutput` with `hookEventName` and `additionalContext` on `SessionStart`,
  `UserPromptSubmit` and `PostToolUse` (also `PreToolUse` and `SubagentStart`). The schemas have
  `additionalProperties: false`, so print nothing else inside `hookSpecificOutput`.
- How verified: read the JSON schemas built into the binary (`session-start.command.input`,
  `user-prompt-submit.command.output`, ...).

## GitHub Copilot CLI (`copilot`)

- Examined: 1.0.117; hooks and keys seen live on 1.0.125.
- Processes: `copilot`. A supervisor process may run the CLI as a child of the same name. Commands it runs get no
  session variable. 1.0.125 started from a shell was one process with `argv[0]` `copilot` and `comm`
  `MainThread`.
- Live sessions: `~/.copilot/session-state/<id>/` (or under `$COPILOT_HOME`). `workspace.yaml` there has `id:`
  and `cwd:`. A running CLI holds an `inuse.<pid>.lock` file in the folder (seen live on 1.0.125, beside
  `inuse.<pid>.hold`). Discovery uses the lock, else the newest `workspace.yaml` with a matching cwd. Discovery
  listed a new session under the id its hooks later used, before its first hook.
- Events seen live on 1.0.125: `sessionStart` fires at the first prompt, not at launch, with `source: "new"` and
  `initialPrompt`. `agentStop` has `stopReason` (`end_turn`) and `stop_hook_active`.
- Hook config: any `*.json` in `~/.copilot/hooks/`: `{"version": 1, "hooks": {"sessionStart": [{"type":
  "command", "bash": "..."}]}}` (`command` sets the commands for every OS). Default timeout 30 s.
- Copilot also runs the same `hooks` object from `~/.copilot/settings.json`, with no `hooks/` folder at all
  (seen live with 1.0.117: a `copilot -p` run's `sessionStart` hook there reached the mesh). `doctor` counts
  both places.
- Events (camelCase): `sessionStart`, `sessionEnd`, `userPromptSubmitted`, `preToolUse`, `postToolUse`,
  `postToolUseFailure`, `agentStop`, `subagentStart`, `permissionRequest`, `notification`, ... Claude Code's
  PascalCase names also work, but those hooks get Claude Code's snake_case field names.
- Input (camelCase events): `sessionId`, `timestamp`, `cwd`, plus fields for each event (`prompt`, `toolName`,
  `toolArgs`). The 1.0.125 SDK's `BaseHookInput` adds `agentId` for a subagent, and child tool hooks carry the
  child's own `sessionId` (read in `types.d.ts`; whether command hooks get the same fields is not seen live).
- Output: a top-level `additionalContext`, injected on `sessionStart`, `userPromptSubmitted`, `postToolUse` and
  `preToolUse`.
- How verified: `copilot help hooks`, the SDK's `types.d.ts` (`SessionStartHookOutput`,
  `UserPromptSubmittedHookOutput`, `PostToolUseHookOutput`) and the changelog, all in the installed package.
- Note: Copilot also loads hooks from a repository's `.claude/settings.json`.

## Cursor (`cursor`)

- Examined: cursor-agent 2026.11.
- Processes: the launcher runs `exec -a "$0" node .../index.js`, so `argv[0]` is `cursor-agent` or `agent` and
  `comm` is `node`. `agent` is a common name, so the adapter also needs `cursor` in the command line. Commands
  it runs get `CURSOR_AGENT=1` and `CURSOR_CONVERSATION_ID`.
- Live sessions: `chats/<md5 of cwd>/<chat id>/meta.json` under `$CURSOR_CONFIG_DIR`, else
  `$XDG_CONFIG_HOME/cursor`, else `~/.cursor`. Older builds always used `~/.cursor`. `meta.json` has `cwd`,
  `createdAtMs` and `updatedAtMs`. No file names the pid, so discovery takes the newest chat whose cwd matches.
- Hook config: `~/.cursor/hooks.json`, `{"version": 1, "hooks": {"sessionStart": [{"type": "command",
  "command": "..."}]}}`. There is also a project `.cursor/hooks.json` and an enterprise file.
- Events: `sessionStart`, `sessionEnd`, `beforeSubmitPrompt`, `preToolUse`, `postToolUse`, `postToolUseFailure`,
  `beforeShellExecution`, `afterShellExecution`, `beforeMCPExecution`, `afterMCPExecution`, `beforeReadFile`,
  `afterFileEdit`, `afterAgentResponse`, `afterAgentThought`, `preCompact`, `subagentStart`, `subagentStop`,
  `stop`.
- Input: `conversation_id`, `session_id` (equal to the conversation id), `generation_id`, `hook_event_name`,
  `workspace_roots` (no `cwd`), `cursor_version`, `transcript_path`, and `user_email`, which is never stored.
- Output: a top-level `additional_context` on `sessionStart`, `beforeSubmitPrompt`, `preToolUse`, `postToolUse`
  and `postToolUseFailure`. There is a length limit, and an oversized text is dropped.
- How verified: read the bundled source (`HOOK_STEPS_SUPPORTING_ADDITIONAL_CONTEXT`, `executeHookForStep`).
- Note: Cursor's hook loader also lists Claude Code's `~/.claude/settings.json` as a config path (a
  compatibility mode; whether it is on by default is not known). If it is on, a Claude hook command can run
  under Cursor, so the agent name a hook was registered under is not proof of which agent runs it.

## Mistral Vibe (`vibe`)

- Examined: 3.1.5.
- Processes: `vibe` (a Python launcher) execs `vibe-rs` (the TUI). That starts `vibe-app-server` (Python, `comm`
  `vibe-app-server`), which runs the agent and the commands. Commands get `VIBE_SESSION=1` and no id.
- Live sessions: a lease `~/.vibe/logs/session/active/<id>.lock.json` (or under `$VIBE_HOME`), with
  `process_id` (the app server) and `session_id`. The cwd is in `logs/session/unified/<id>/meta.json` as
  `environment.working_directory`. A custom session log folder in Vibe's config is not followed.
- Hook config: `~/.vibe/hooks.toml`, `[[hooks]]` with `name`, `type`, `command`, `match`, `timeout`.
- Events (`type`): `session_start`, `session_end`, `pre_agent` (before each user message reaches the model),
  `post_agent`, `pre_tool`, `post_tool`, `pre_llm`, `post_llm`, `notification`.
- Input: `hook_event_name`, `session_id`, `cwd`, `transcript_path`, `parent_session_id`, plus fields for each
  event (`source` for `session_start`).
- Output: `hook_specific_output.additional_context`. On `session_start` it is added to the next user message,
  on `pre_agent` after the message, and on `post_tool` to the tool result.
- How verified: read the installed Python source (`app_server/_host_hooks.py`, `_foreign_hooks.py` in the local
  harness).

## Google Antigravity (`antigravity`)

- Examined: agy 1.5.19; hooks and keys seen live on 1.5.30.
- Processes: `agy`. Commands it runs get `ANTIGRAVITY_CONVERSATION_ID`.
- Live sessions: `~/.gemini/antigravity-cli/conversations/<id>.db` (SQLite, not read) and
  `presence/<id>.lock`. Lock files stay behind after a session ends, so they are not proof of life. Discovery
  takes the conversation whose lock or database the process holds open (from `/proc/<pid>/fd`). Otherwise it
  takes the newest entry in `history.jsonl` (`conversationId`, `workspace`, `timestamp`; the prompt text is
  never kept) whose `workspace` matches the process's cwd. A live 1.5.30 held `presence/<id>.lock` open, from its
  first prompt; before it, no conversation existed. The fallback has not been seen working.
- Events seen live on 1.5.30: `SessionStart` at the first prompt. `PreInvocation`, `PostInvocation` and `Stop` in
  each turn; `Stop` has `continuationActive`.
- Hook config: `~/.gemini/config/hooks.json`, one entry per hook name: `{"name": {"SessionStart": [{"type":
  "command", "command": "...", "timeout": 30}], "PreToolUse": [{"matcher": "...", "hooks": [...]}]}}`.
  `SessionStart`, `PreInvocation`, `PostInvocation` and `Stop` take a flat list. The tool events take
  `matcher` groups.
- Events: `SessionStart`, `PreInvocation` (before every model call), `PostInvocation`, `PreToolUse`,
  `PostToolUse`, `Stop`.
- Input (camelCase): `conversationId`, `workspacePaths`, `cwd`, `hookEventName`, `transcriptPath`,
  `artifactDirectoryPath`, `modelName`, `lastUserInput`, plus fields for each event.
- Output: `injectSteps` with `{"systemMessage": {"systemMessage": T}}` on `SessionStart`, `PreInvocation` and
  `PostInvocation`. `PostToolUse` expects `{}`, so it is not used. The reference names no user-role step, so
  messages reach Antigravity as a system message, opened by the "not from your user" line like everywhere else.
- How verified: read the hooks reference built into the binary ("Lifecycle Hooks (`hooks.json`)") and
  `agy changelog`.
