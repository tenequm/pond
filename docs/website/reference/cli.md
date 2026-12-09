---
description: pond CLI reference - init, sync, search, serve, get, copy, sql, storage, creds and schedule commands for ingesting and searching your AI agent sessions.
---

# CLI commands

```sh
pond <command> --help   # full flags for any command
```

## Setup
- `pond init` - guided setup-and-repair: storage, adapters, MCP + agent skill, schedule
- `pond adapters list|discover|enable|disable` - manage which adapters sync ingests
- `pond storage check|use` - probe a destination; switch the active store
- `pond creds add|list|delete` - manage URL-scoped credential sets
- `pond schedule start|stop|status|logs` - manage the automatic sync schedule (launchd on macOS, systemd user timers or a fenced crontab block on Linux, Task Scheduler on Windows)
- `pond dream list|run [KEY]` - [inspect or run scheduled operator commands](#scheduled-operator-commands)
- `pond config show|path|schema` - inspect resolved configuration

## Data
- `pond sync [<adapter>]` - import and fold indexes (embedding inline when enabled); `--dry-run` preview, `--no-wait` skip if locked, `--verify` reconcile, `--format json`
- `pond optimize` - fold the indexes and embed the backlog (when embeddings are enabled), reporting the expensive conditions it leaves alone with their heal cost; `--full` heals those too; `--only` / `--skip <stage>`
- `pond copy --from <x> --to <y>` - move data between stores, `.pond` archives, JSONL; `--verify-only`
- `pond resume <ID> --to <adapter>` - write a stored session back out as that client's own files so you can open it there. Restores the session with its child sessions; never overwrites (an existing target fails the whole operation and names it). `--out-dir` is the root the client's own layout is written under (`~/.pi/agent` for pi-coding-agent); `--format json` for the file list

## Query
- `pond search <query>` - search (`--mode fts|vector`, `--sort-by relevance|recency`, `--from-date` / `--to-date` bounds as `YYYY-MM-DD`); `fts` is the default and `vector` needs [semantic search enabled](/docs/reference/configuration#embeddings); `--explain` for the query plan
- `pond get-session <ID>` - fetch a session
- `pond get-message <ID>` - fetch a message
- `pond sql <query>` - one read-only SQL query over the corpus ([worked queries](/docs/guides/sql-analytics))
- `pond status` - health, row counts, index readiness, schedule state; `--hosts` fleet view, `--include-subagents` count subagents separately

### `pond status --format json`

One machine-readable document for scripting. Top-level keys: `initialized` (whether the store has been set up), `pond_version` (the producing binary's version, so consumers can pin the format), `storage`, `corpus`, `indexes`, `embedding` (null-valued when semantic search is off), `source_agents` (count of distinct source agents in the store), `local` (this host's adapters + pending-sync counts, last sync, next scheduled run, and configured dreams keyed by dream key), `hosts`, and `schedule` (`{active, backend, every}`).

`local.dreams` is always present. It has the same keyed rows as `dreams` in [`pond dream list --format json`](#scheduled-operator-commands). It is `{}` when no dreams are configured.

## Scheduled operator commands

Define one executable per dream in `config.toml`. The key uses 1-64 lowercase ASCII letters, digits, hyphens or underscores and starts with a letter or digit. The name defaults to the key. The description is optional.

```toml
[dreams.journal]
name = "Work journal"
description = "Update my work journal from recent sessions"
schedule = "*/30 9-22 * * 1-5"
command = "~/bin/dream-journal"
```

Use a five-field cron expression in local time. Supply a path to an executable that takes no arguments. The command path supports the same home and environment variable expansion as other config paths. Relative paths resolve beside the config file. Put arguments or pipelines inside your own executable. On Windows use a native `.exe` or `.com`.

```sh
pond dream list                  # next local slot, last result, config errors
pond dream run journal           # run this dream now and wait
pond dream run                   # dispatch due dreams and return
pond dream list --format json
pond dream run --format json
```

In JSON, `list` and `run` both return a `dreams` object keyed by dream key. It is `{}` when no dreams are configured. Each listing row has a `last_run` field that is null until a run starts on this host. After that it contains `last_started_at`, `last_finished_at`, `outcome` and `duration_secs` (seconds, including fractions). The latter three are null until the supervisor records a finish. All timestamps, including `next_slot`, are in UTC. Outcomes have a `kind` tag, for example `{"kind":"ok"}` or `{"kind":"exit_code","code":13}`.

When present, `detail` is always an object. For `finished`, it holds the same four last-run fields. For `error`, it holds `{"error":"..."}`. All other statuses omit `detail`.

For a key with no saved state, the first tick records when it saw the dream. Scheduling begins at the next cron slot. Reusing a key resumes its saved schedule history. Later ticks claim each due dream once, start a separate supervisor for it, and exit. Missed slots coalesce into one run. Slots during a supervised run are skipped. A long run leaves later ticks free to dispatch other dreams.

In text mode the tick prints one line per dispatch and reports each per-dream error once on stderr. A tick with only idle or busy dreams is silent. JSON lists every dream. Use `pond dream list` for the eventual result, including a failure to start, an exit code, a signal, a timeout or an interruption. A manual run waits and prints its result and duration, for example `journal: ok in 5s`. A failed run prints its per-dream summary once on stderr. A manual run exits non-zero if the command fails or the dream is already running. A tick skips a busy dream successfully. A tick exits non-zero if any dream reports an error, such as an invalid schedule or a missing executable, after dispatching the others. Neither queues a second run.

Each supervisor enforces a one-hour limit. On Unix, a timeout or a supervisor receiving SIGHUP, SIGQUIT, SIGTERM or SIGINT sends TERM to the command's process group, then KILL after a short grace period. When the command exits on its own, the supervisor kills any background children still in its group. A supervisor killed with SIGKILL cannot clean up its group. On Windows a timeout terminates the command's own process; its descendants can survive. Forcibly stopping a Windows supervisor can also leave its command running. After a forced stop, the dream shows as abandoned and the next due slot can start a second copy. Check for the command before running it again.

The command inherits the tick's environment plus `POND_DREAM` (key), `POND_STORAGE_PATH` (resolved storage URL), `POND_CONFIG_FILE` (absolute config path) and `XDG_STATE_HOME` (resolved state root). It reads EOF on stdin. Both output streams append to `dream-<key>.log`, with a UTC timestamp for each run. Before a run, a log larger than 10 MiB is renamed to `dream-<key>.log.1`, replacing the previous backup. Dream logs, JSON records and lock files live under `$XDG_STATE_HOME/pond` or `~/.local/state/pond` on Unix, and directly under `$XDG_STATE_HOME` on Windows (default `%LOCALAPPDATA%\pond\state`). Run `pond status` for the latest outcomes.

### Schedule the tick

Register the tick separately from the sync schedule. On Unix, replace the pond binary path in these examples with the absolute path from `command -v pond`. Set the same config and state locations you use interactively if they differ from the defaults.

On Windows, create a Task Scheduler trigger that repeats every minute indefinitely. Set the action's program to the absolute path to `pondw.exe` and use these arguments, replacing the paths with your own:

```text
--log "C:\pond\tick.log" -- "C:\pond\pond.exe" --config-file "C:\pond\config.toml" --state-dir "C:\pond\state" dream run
```

On macOS each supervisor starts in its own process group, so the dispatcher can use the default launchd process-group cleanup. Save it as `~/Library/LaunchAgents/local.pond.dream.plist`:

```xml
<?xml version="1.0" encoding="UTF-8"?>
<plist version="1.0">
<dict>
  <key>Label</key><string>local.pond.dream</string>
  <key>ProgramArguments</key>
  <array><string>/opt/homebrew/bin/pond</string><string>dream</string><string>run</string></array>
  <key>StartInterval</key><integer>60</integer>
  <key>RunAtLoad</key><true/>
</dict>
</plist>
```

```sh
launchctl bootstrap "gui/$(id -u)" ~/Library/LaunchAgents/local.pond.dream.plist
```

On Linux, set `KillMode=process` so stopping the one-shot dispatcher leaves its supervisors running. With the default kill mode, systemd terminates the whole service control group. [systemd.kill(5)](https://www.freedesktop.org/software/systemd/man/latest/systemd.kill.html)

Save the service as `~/.config/systemd/user/pond-dream.service`:

```ini
[Unit]
Description=Dispatch due pond dreams

[Service]
Type=oneshot
ExecStart=/usr/local/bin/pond dream run
KillMode=process
```

Save the timer beside it as `pond-dream.timer`:

```ini
[Unit]
Description=Check pond dreams every minute

[Timer]
OnCalendar=minutely
AccuracySec=1s
Persistent=true

[Install]
WantedBy=timers.target
```

```sh
systemctl --user daemon-reload
systemctl --user enable --now pond-dream.timer
```

## Serve
- `pond serve --transport http|stdio` - run the API (HTTP default)
- `pond serve --host 0.0.0.0 --allowed-host <name>` - serve on a reachable address; `/mcp` answers only to loopback plus the `Host` names listed here (repeat the flag, or set `POND_ALLOWED_HOSTS`), `/v1/*` is ungated
- `pond mcp` - alias for `pond serve --transport stdio`
- `pond completions <shell>` - shell completion scripts
- `pond skill` - print the bundled agent-onboarding SKILL.md

## Copy endpoints
`local` local default dir · `@` configured store · `*.pond` archive · `*.jsonl` or `-` JSONL wire stream.
