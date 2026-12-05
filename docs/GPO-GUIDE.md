# GPO visual guide

A picture-first companion to the [README](../README.md) (the authoritative
reference). Everything here is local: Unix sockets, SQLite, and `goose run`
child processes. Nothing listens on a network.

## 1. Architecture

```text
 MCP client (Goose, Claude Code, ...)
        │  stdio
        ▼
 ┌─────────────┐   Unix socket    ┌──────────────────────────────────────────┐
 │  mcp-shim   │ ───────────────▶ │ orchestrator --listen                    │
 │ (per client)│  raw byte relay  │                                          │
 └─────────────┘                  │  MCP tools ─▶ scheduler ─▶ runner        │
   auto-starts the orchestrator   │                 │            │           │
   on first connect               │            SQLite tasks   goose run ...  │
                                  │            (--db)         (own process   │
                                  └────────────────────────── group) ────────┘
                                                                 │
                                       runs/<task>/  stdout.raw, stderr, inputs/,
                                                     recipe.rendered.yaml (ACP only)
```

Closing a client only ends its shim. Tasks keep running and stay
cancellable from any later connection.

## 2. Task lifecycle

```text
 spawn ─▶ queued ─▶ starting ─▶ running ─┬─▶ succeeded
          (waits for              │      ├─▶ failed
           --max-concurrent)      │      ├─▶ timed_out   (timeout_seconds hit)
                                  │      └─▶ cancelled   (cancel)
                                  └─ orchestrator restart ─▶ interrupted / unknown
```

`status` is the status of the *process*. `outcome` is GPO's own judgement of
how it ended:

| `outcome` | Meaning |
|---|---|
| `completed` | stream's `complete` event was seen (the only confirmed success) |
| `process_failed` | non-zero exit; read `exit_code`, `stderr_tail` |
| `stalled_max_turns` | Goose stopped on its turn limit |
| `no_complete_event` | ended, but success cannot be confirmed |

## 3. Quick start

```sh
go build -o ~/.local/bin/goose-orchestrator ./cmd/orchestrator
go build -o ~/.local/bin/goose-mcp-shim     ./cmd/mcp-shim

goose-mcp-shim --socket ~/.local/state/gpo/orchestrator.sock \
  --orchestrator-binary ~/.local/bin/goose-orchestrator \
  --recipe-root ./recipes --db ~/.local/state/gpo/gpo.db \
  --runs-dir ~/.local/state/gpo/runs
```

Wiring it into Goose as an extension: [goose-extension-setup.md](goose-extension-setup.md).
Restart the orchestrator after upgrading; migrations apply at startup.

## 4. Using the tools

Typical flow:

```text
 server_info ─▶ spawn ─▶ wait ─▶ result / status ─▶ (logs, progress to inspect)
                  │
                  └─▶ cancel (only when intended)
```

**spawn** with parameters and guarantees:

```json
{
  "recipe": "gen-plan.yaml",
  "idempotency_key": "ENG-123:plan",
  "parameters": {"persona": "none"},
  "file_parameters": {"spec": "long\nmulti-line text goes here"},
  "max_turns": 30,
  "timeout_seconds": 1800,
  "expect_recipe_sha256": "<sha256 of the recipe file>",
  "expect_provider": "claude-acp",
  "expect_model": "claude-sonnet-5-5"
}
```

| Input | What it does |
|---|---|
| `parameters` | string values → `--params key=value` (no secrets; no newlines, ≤ 4 KiB) |
| `file_parameters` | larger text; GPO writes `runs/<id>/inputs/<key>` and passes its path |
| `idempotency_key` | same key + same request → same task ID; different request → conflict |
| `max_turns` | clamped to `--max-turns-ceiling`; best-effort for ACP providers |
| `timeout_seconds` | hard wall-clock bound → status `timed_out` |
| `expect_*` | fail the task on recipe hash / provider / model mismatch |
| `inbox_policy` | mailbox policy (`controller_only` default, or `open`) |

**wait** blocks server-side (up to 280 s) for 1–32 tasks:

```json
{"ids": ["t1", "t2"], "mode": "all", "timeout_seconds": 240}
```

`timed_out: true` in the reply means "still running", not failure.

**logs** pages raw output with a cursor:

```json
{"id": "t1", "stream": "stdout", "cursor": 0, "max_bytes": 4096}
```
Resume with the returned `next_cursor` until `more_available` is false.

**list** rediscovers lost IDs: `{"key_prefix": "ENG-123:", "status": "running"}`.

## 5. Recipe instructions on ACP providers (new)

Goose drops a recipe's `instructions` for `claude-acp` and `codex-acp`; so does
`--system`. GPO therefore folds them into the prompt for listed providers.

```text
 spawn(recipe, parameters)
        │
        ▼
 goose run --recipe R --params ... --render-recipe     (same substitution as the worker)
        │
        ▼
   rendered settings.goose_provider ∈ --instructions-providers ?
        │                         │
       yes                        no
        │                         │
        ▼                         ▼
 write runs/<id>/recipe.rendered.yaml      run original recipe unchanged
   prompt = instructions + "---" + prompt   instructions_mechanism = native
   (no instructions, no parameters)         (or "none" if recipe has none)
 run it WITH the task's --params (declared parameters
 survive in the rendered file, so wrappers such as
 goose-sandboxed still see e.g. repo_root)
 instructions_mechanism = prompt-prefix
```

- Flag: `--instructions-providers` (default `claude-acp,codex-acp`, `none`
  disables). `mcp-shim` forwards it to an orchestrator it auto-starts.
- Task parameters are passed to `goose run` as `--params key=value` on both the
  native and the fold path. The fold path used to omit them, which hid
  `repo_root` from a sandbox wrapper; it no longer does.
- The original recipe file, its hash, and the allowlist are untouched.
- Provider comes from the rendered `settings.goose_provider`, else `GOOSE_PROVIDER`.
- `--instructions-fold-unpinned` (default off): when no provider resolves, fold
  recipes that have instructions anyway (`prompt-prefix`). A resolved provider is
  still matched against the list. Use only if workers always run claude-acp/codex-acp.
- Check it without a model call: `status.instructions_mechanism`
  (`prompt-prefix` | `native` | `none`; absent if disabled/unrecorded).
- Probe: a recipe whose only rule is in `instructions` ("begin every reply with
  ZEBRA-4417"); spawn with `{provider, model}` and the reply must start with it.
- Caveats: relative recipe paths and literal `{{` in parameter values may break
  the derived copy; remove a provider from the list if Goose later honors
  `instructions` for it, to avoid double-applying.

### Shim flags vs a running daemon

A shim's flags only configure a daemon it auto-starts. If one is already
listening, `mcp-shim` compares its own flags with the daemon's `server_info`
(`goose_binary`, `instructions_providers`, `instructions_fold_unpinned`,
`workdir`, `max_turns_ceiling`, `timeout_ceiling_seconds`, `db_path`, ...) and
prints one stderr line per differing flag; the daemon's values still apply.
`--require-flags-match` makes the shim exit non-zero instead. `server_info`
now reports every effective start-up flag, so you can also check by hand.

**Replacing a stale idle daemon (`--replace-stale-idle`).** Installing a new
orchestrator binary does nothing to a daemon that is already running. With
`--replace-stale-idle` (default off) the shim, before relaying, reads the
installed binary's `vcs.revision` from `--orchestrator-binary` and compares it
with the daemon's `gpo_commit`. If they differ, it SIGTERMs the daemon (by the
`pid` the daemon reports, after checking `/proc` shows that pid is this
orchestrator binary serving this socket; never by name, never SIGKILL) and
starts the new one on the same socket.

- **It never changes flags.** The replacement is started with the *daemon's own*
  effective flags rebuilt from `server_info`, not the shim's, and the shim
  verifies the new daemon's `gpo_commit` and every flag afterwards (non-zero
  exit on any mismatch). A stale or differently configured shim can change the
  daemon's binary, never its configuration. Environment is inherited from the
  shim that performs the replacement, as with any auto-start.
- **It refuses when busy.** With any queued or running task (re-checked right
  before the stop), a dirty (`vcs.modified=true`) or unreadable binary, a daemon
  too old to report every flag or its `pid`, or a failed pid check, it warns on
  stderr and relays to the existing daemon unchanged. Tasks are never drained
  or cancelled.
- **Concurrent shims** serialize on an exclusive `flock` of `<socket>.replace.lock`;
  the loser re-reads `server_info` and skips if the daemon is already current.
- **Manual fallback.** When refused for being busy, let the tasks finish (or
  cancel them), then run `mcp-shim --socket S --orchestrator-binary B --recipe-root R --restart-daemon`
  (a plain restart on unchanged flags, idle only; prints before/after
  `gpo_commit` and `daemon_started_at`, exits non-zero if refused). Add
  `--if-stale` to restart only when the build differs.

Recommended Goose extension args: your usual shim args plus `--replace-stale-idle`.

## 6. Dispatch guarantees at a glance

```text
 admission ──▶ queued ──▶ launch ──▶ running ──▶ exit
   │ params valid?         │ hash re-check       │ expect_provider/model vs stream
   │ recipe has prompt?    │ render (ACP only)   │ timeout watchdog
   │ expect hash match?    │                     │ leftover-process scan (Linux)
```

`status`/`wait`/`result` report `recipe_sha256`, `provider`, `model`,
`goose_version`, `timeout_seconds`, `leftover_pids`, `leftover_detection`,
`instructions_mechanism`. `leftover_detection` is `unavailable` for a task
with no recorded process identity.

Tasks never stay in `starting`/`running` with no process: the daemon records
each worker's process identity before `running`, and a sweeper ends a task with
no live process after ~30 s (`succeeded` if stdout holds a `complete` event,
else `failed` / `process_failed`). `cancel` on such a task ends it `cancelled`
within a few seconds.

## 7. Optional features

| Feature | Enable | Doc |
|---|---|---|
| Mailbox (`send_message`) | `--mailbox-extension-binary` + `--mailbox-socket` | README "Task mailbox" |
| Run retention | `--runs-max-age`, `--runs-max-count` | README "Run-directory retention" |
| Sandbox | point `--goose-binary` at a wrapper | README "Sandboxing workers" |
| Output cap | `--output-limit` (8 MiB/stream) | README |

## 8. Troubleshooting

| Symptom | Likely cause |
|---|---|
| spawn rejected: key not declared | `parameters` key not in the recipe's `parameters:` list |
| `recipe_sha256_mismatch` | recipe file changed since you hashed it |
| `stalled_max_turns` | raise `max_turns` (≤ ceiling) or fix the recipe loop |
| `instructions_mechanism` missing | older orchestrator not restarted, or feature disabled |
| launch fails with "render recipe" | `goose run --render-recipe` failed; run it by hand with the same `--params` |
| `mcp-shim: warning: not replacing the daemon: daemon is busy ...` | `--replace-stale-idle` refused; finish/cancel tasks, then `mcp-shim --restart-daemon` |
| `unknown` status after restart | process identity could not be verified; pid is never signalled |
