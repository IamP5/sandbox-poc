# Runner protocol (sandbox <-> control plane)

The contract types are in `src/aidlc/contracts.py`. This page fixes the transport: URLs, env, files, exit codes.

## Start

The reconciler starts the runner once per attempt with one execd background command through the OpenSandbox server proxy:

```
python -m aidlc.runner daemon
```

| Env var | Value |
|---|---|
| `AIDLC_GRANT` | Signed `AttemptGrant`. It is the only credential, and it is never written to disk by the runner |
| `INGEST_URL` | `http://dispatch-api.aidlc-system:8081` |
| `GATEWAY_URL` | `http://llm-gateway.aidlc-system:8080` |
| `GIT_URL` | `http://git-server.aidlc-system:8080` (read-only clone) |
| `EGRESS_PROXY_URL` | Set only for vendor-key agents (Kiro): `http://egress-proxy.aidlc-system:3128` |
| `HOME` | `/workspace/home` |
| `WORKSPACE` | `/workspace/repo` |

The task and attempt come from the grant body, so the runner needs no other input.

## Files the runner owns in the sandbox

- `/workspace/.aidlc-runner/lock` holds a `flock`. A second `daemon` in the same sandbox cannot take it and exits `5` (DUPLICATE) at once, without touching ingest.
- `/workspace/.aidlc-runner/state.json` is written atomically (temp file plus rename):
  - `{"pid": <pid>, "exit_code": null}` while it runs.
  - `{"pid": <pid>, "exit_code": <code>}` right before it exits.
- `python -m aidlc.runner status` prints a `RunnerState` JSON (`{"running": bool, "exit_code": int|null}`) and exits 0. `running` is true iff the state file's pid is alive and its `exit_code` is null. If the pid is dead and `exit_code` is null, it prints `{"running": false, "exit_code": -1}`. The reconciler's ProbeRunner runs this as a foreground execd command.

## Ingest endpoints

Base `INGEST_URL/internal/v1/attempts/{task_id}/{attempt_no}`, with header `Authorization: Bearer <grant>`. The grant's `task_id` and `attempt_no` must match the path.

| Call | Body or answer | Notes |
|---|---|---|
| `GET /input` | `RunnerInput` | Fixed for the attempt |
| `GET /inbox?current=<turn_no or 0>&ready=<0 or 1>` | One `Directive` JSON (`run`, `interrupt`, `close`, `wait`) | Long poll: ingest holds it for up to 20 s and answers `wait` if nothing changes. Every poll is the heartbeat. `ready=1` once the repo is cloned. `current` is the turn the runner is executing right now (0 = none) |
| `POST /events` | `{"events": [RunnerEvent, ...]}` | Idempotent on `seq` |
| `PUT /turns/{turn_no}/report` | `TurnReport` | Idempotent upsert until the turn is published |
| `PUT /report` | `FinalReport` | Once, right before exit |

Answers:
- `401`: bad or expired grant.
- `410`: this attempt is no longer the task's live attempt. The runner stops at once, sends no FinalReport, and exits `0`.
- `5xx` or a connection error: retry with backoff.

## Lifecycle inside the daemon

1. Take the lock and write `state.json`. Emit `runner.started`.
2. `GET /input`. Clone `GIT_URL/<repo>.git` and check out `start_sha` if set, else `base_ref`. Write `.aidlc/context/*` and `.aidlc/TASK.md`. Add `.aidlc/` and the test caches to `.git/info/exclude`. Emit `repo.cloned`. The commit checked out is the attempt's `base_sha`. A clone failure means FinalReport `infra` and exit `4`.
3. Poll `inbox` in a loop, and keep polling while a turn runs, with `current=<turn_no>`. Directives:
   - `run`: if `current` already equals this turn, ignore it. Otherwise start the turn in a background task. A turn has these steps:
     1. Emit `turn.started`.
     2. Run the agent CLI through its adapter, mapping its JSONL lines to `agent.*` events tagged with `turn_no`.
     3. Make the cumulative patch (`git add -A`, then `git diff --binary --cached base_sha -- . ':(exclude).aidlc'`).
     4. If the agent succeeded, run the verify commands, and fail the turn if one fails.
     5. Emit `turn.finished`, then PUT the TurnReport.
     6. The turn's soft deadline is `timeout_s`. On it, the agent's process group gets SIGINT, then SIGKILL after 10 s, and the turn reports `timed_out` with the partial patch.
     7. When `history` is non-empty, prefix the prompt with the earlier turns' briefs.
     8. Continue the agent's own session with its resume flag when the previous turn in this daemon returned an `agent_session_ref`.
   - `interrupt`: stop the running turn the same way, and report it `interrupted` with the partial patch.
   - `close`: no turn is running when this arrives. Snapshot the work tree, which may hold terminal edits made after the last turn. PUT a FinalReport with digest `closed` and exit `0`.
   - `wait`: poll again.
4. A TurnReport with status `infra` (the agent could not reach the gateway, or the CLI is missing) makes the daemon PUT a FinalReport with digest `infra` and exit `4`. The next attempt runs that turn again.
5. On SIGTERM, stop the agent, write `state.json` with `143` and exit. There is no FinalReport, because the sandbox is being deleted.

## Agent adapters

`AGENTS[kind].adapter` names a class in `aidlc.runner.adapters`. Each adapter is pure apart from one generic subprocess driver:

- `argv(ctx, turn) -> list[str]`
- `env(ctx) -> dict[str, str]`, which adds to a minimal base env (`PATH`, `HOME`, `LANG`) and never the runner's own env, so `AIDLC_GRANT` does not leak
- `parse(line) -> list[(EventType, data)]`
- `finish(exit_code, parsed state) -> TurnOutcome(status, reason, summary, session_ref, num_turns, cost_usd)`

The exact argv, env and event shapes per CLI are in `docs/research/08-agent-clis.md` (adapter recommendations). Each one is verified there against a fake gateway, and Claude, Copilot and Codex also ran against our keyless gateway. Key points:

- **Claude.** `is_error` decides success, not `subtype`.
- **Codex.** Run with stdin closed. It needs a writable `CODEX_HOME` that already exists.
- **Copilot.** BYOK `anthropic`, with `COPILOT_OFFLINE=true` and no `/v1` on the base URL.
- **Kiro.** Fetch the key with `GET GATEWAY_URL/v1/vendor-credentials/kiro` using the grant, then set it as `KIRO_API_KEY` for the child only. Set `HTTPS_PROXY=EGRESS_PROXY_URL`. Without a key it tries a browser login and exits 1, so a missing key must report `infra` with a clear reason before starting the CLI.
- **Stub.** `python -m aidlc.runner.stub_cli`, a fake CLI that prints Claude stream-json. It uses the Claude adapter's parser. Per-turn behaviour is set by a marker in the instruction:
  - `[stub:fail]`: agent failure.
  - `[stub:hang]`: never finishes.
  - `[stub:infra]`: cannot reach the gateway.
  - none: success. It makes one gateway call, then writes `src/<slug>_t<turn>.py` and a test for it, so the verify commands pass.
