# Current system: how a session works today (grounding)

Produced by a read-only walkthrough of the repo on 2026-10-25. Paths are repo-relative.

## Overview
- An outside app talks only to dispatch-api: `POST /v1/runs`, `/turns`, `/close`, `/cancel`, `/terminal`, and an SSE event stream.
- dispatch-api writes intent to Postgres and NOTIFYs. It never calls into a sandbox.
- The runner daemon in the sandbox pulls everything. It long-polls `/inbox` (the poll is also its heartbeat), POSTs events in batches, and PUTs one TurnReport per turn and one FinalReport per attempt.
- The reconciler publishes each report as a commit.
- Terminals go a separate way, through dispatch-attach, which holds the OpenSandbox key.
- Today the session is strictly turn-by-turn: one CLI process per turn, stdin closed, every permission prompt switched off, and the only live output is batched, truncated events.

## Key concepts
- **Task = session. Turn = one instruction.** Turns run in order, one at a time. A turn run is a turn handed to an attempt. An attempt is one sandbox running one runner. A checkpoint is a report's cumulative patch, published as one commit (DESIGN.md:66-76).
- **Directive** (contracts.py:416-446): `RunTurn{turn_no, instruction, timeout_s, history}`, `Interrupt{turn_no}`, `Close{reason}`, `Wait`.
- **RunnerEvent** (contracts.py:528-536): `{v, seq, ts, type, turn_no, data}`, idempotent on `(task_id, attempt_no, seq)`.
- **EventType** (contracts.py:514-525) is a closed Literal: `runner.started`, `repo.cloned`, `turn.started`, `agent.message`, `agent.tool_use`, `agent.usage`, `verify.finished`, `turn.finished`, `runner.finished`, `runner.error`. No partial-token, tool-result or approval events.
- **AGENTS** (contracts.py:151-167): adapter path, wire, credential, egress profile, default model, install check, `native_caps`, `experimental`.
- **AgentSpec** (contracts.py:333-371): kind, auth (gateway or subscription), model, caps, stub fields. Derives `.subscription` and `.route` (the pool).
- **TurnReport / FinalReport** (contracts.py:467-511) are checkpoints. `TurnStatus`: succeeded, agent_failed, capped, timed_out, interrupted, infra, blocked.

## How it works

### Runner daemon
- Boot: one execd background command through the OpenSandbox proxy, grant in its env (opensandbox_backend.py:154-156). `daemon()` takes an flock and writes `state.json` (daemon.py:442-472). `attempt()` emits `runner.started`, fetches `/input`, clones, enters `serve()` (daemon.py:402-439).
- Serve loop (daemon.py:296-337) waits on the parked inbox poll, the running turn's task, or seat changes. `apply()` (daemon.py:274-294): RunTurn starts a background `run_turn` only if nothing runs; Interrupt sets `running.stop`; Close stops stragglers and runs `final()`.
- Turn (daemon.py:204-247): emit `turn.started`, build `TurnContext(resume_ref=session_ref)`, `drive()` the CLI, snapshot patch, verify, redact (`withhold_secrets`, `clip_patch`), emit `turn.finished`, `sink.flush(5)`, PUT TurnReport, keep `session_ref`.
- Driver (driver.py:38-106): CLI with `stdin=DEVNULL`, own process group, 32 MB line limit. `pump_stdout` feeds `adapter.parse(line)` into `emit`. Interrupt and timeout share `stop_group`: SIGINT, 10 s, SIGKILL.
- Adapter interface `CliAdapter` (adapters.py:130-180): `prepare()`, `argv()`, `own_env()`, `env()`, `parse()`/`on_event()`, `finish(exit_code, stderr_tail) -> TurnOutcome`, `failure()`, `blocker()`. One instance per turn.
- Permission bypass today: Claude `--permission-mode bypassPermissions --permission-prompts none` (+`--bare` in gateway mode) (adapters.py:206-209). Copilot `--allow-all --no-ask-user` (adapters.py:309). Codex `--dangerously-bypass-approvals-and-sandbox` (adapters.py:390). Kiro `--no-interactive --trust-all-tools` (adapters.py:491). The prompt file says "You run unattended. Nobody will answer questions." (daemon.py:395).
- Resume within a daemon: Claude `--resume`, Copilot `--resume=`, Codex `exec resume <ref>`, Kiro `--resume-id` (adapters.py:204, 305, 392, 489). A new attempt starts cold with `history` briefs on its first turn (domain.py `_run`; adapters.py:68-76).
- Events (events.py:102-174): `emit` is synchronous, redacts, clips strings to 2000 chars and lists to 50, assigns gapless `seq` from 0 per daemon. `_pump` sends batches of up to 100 every 0.5 s or on flush.

### Events path
- Ingest `POST …/events` (api.py:894-904) checks the grant and that the attempt is live, then `store.append_events` (store.py:702-723): per-run advisory lock, `ON CONFLICT DO NOTHING`, `pg_notify('task_events')`.
- `event` table: bigserial `id` is the SSE id; unique `(task_id, attempt_no, seq)` (schema.sql:116-126). Only `aidlc_api` inserts `event`, `turn`, `turn_run` (schema.sql:276-310).
- SSE `GET /v1/tasks/{id}/events` (api.py:784-842): cursor from `Last-Event-ID`; a `state` snapshot first (no id), then replay `events_after` in pages of 500, then NOTIFY-driven through `Hub` (api.py:283-324) on `task_changed`, `task_status`, `task_events`, `attempt_inbox`. Queue overflow sends a resync. Keepalive every 15 s.
- Latency: runner pump (up to 0.5 s), POST, transaction, NOTIFY, re-SELECT. Text arrives only as whole `agent.message` blocks, cut at 2000 chars.

### Directives
- Inbox (api.py:876-892): `store.poll` records heartbeat, `ready`, `signed_in`, runs `directive_for`, records hand-outs (store.py:609-654). `Wait` parks on `hub.wait_for('attempt_inbox', task, 20 s)`.
- `directive_for` (domain.py:879-917) is pure: Interrupt if a later turn has `interrupt=true` or the close reason is DEADLINE; re-hand the running turn if `current` mismatches; else Close, Wait (not signed in), retry an unblocked blocked turn, or the next turn.
- Follow-up and interrupt both go through `POST /v1/tasks/{id}/turns {instruction, interrupt}` (api.py:562-578). `store.add_turn` locks the task row, dedupes, checks `accepts_follow_up`, inserts, NOTIFYs (store.py:396-430). Measured 0.34 s POST to `turn.started`.
- No bare interrupt. Interrupt means "stop, then run this new instruction", and waits for the interrupted turn's report.

### Terminal path (attach.py)
- `POST /v1/tasks/{id}/terminal` authorizes (TERMINAL_CONTROL or VIEW, plus TAKEOVER) and stores a hashed single-use 60 s ticket (api.py:623-640).
- The browser's first frame is `{"type":"auth","ticket"}` (attach.py:141-151). Redeem, `live_attempt`, `authorize` again (attach.py:153-167).
- Controller lease in `terminal_lease` (4409 if held, takeover NOTIFY, renew every 10 s, 4410 on eviction) (store.py:944-961; attach.py:173-242). Viewers connect upstream with `?mode=viewer`, and their frames are dropped.
- PTY through `/sandboxes/{id}/proxy/44772/pty…` with the OpenSandbox key header (attach.py:42-77). One shared PTY per attempt. Audit records counts only.
- The terminal is a separate shell, not the agent's stdin.

### Network
- Egress per pool (egress_render.py:116-138; contracts.py:100-112): DNS, git-server :8080, dispatch-api :8081 always; `llm-gateway` where `gateway=True`; one egress-proxy port; `credential-broker` where `broker=True`.
- Ingress to a sandbox: only OpenSandbox reaches execd :44772 and task-executor :5758 (deploy/opensandbox/10-sandboxes.yaml:16-25). The OpenSandbox server is reachable only from the reconciler and attach.
- Consequence: no outside app and no dispatch-api can open a connection into the runner. Live control must ride the runner's outbound connections or the key-holding attach/proxy path.

## Gotchas
- `seq` restarts at 0 per daemon. Order by `event.id`.
- `_clip` truncates strings over 2000 chars (events.py:34-41).
- `agent.tool_use` carries only `input_summary`. No tool results or diffs.
- Claude runs without `--include-partial-messages`. Kiro's parser is a guess (adapters.py:455).
- `post_events` makes one try per batch and drops a batch on a 4xx other than 410.
- `apply()` ignores a RunTurn while another runs (daemon.py:283-284). No queue in the runner.
- A person can type in the terminal while a turn runs; the edits land in the next checkpoint.
- SSE `state` frames carry no id. Resume replays events; the snapshot recovers everything else.

## Seams a live-interaction redesign must change
1. **CLI process model.** One process per turn with stdin closed. Live messages and approvals need a long-lived process (Claude `--input-format stream-json`, Codex app-server, an SDK host, or an ACP agent). The adapter needs `send(msg)` and `respond(request_id, decision)`. Turn boundaries become result events, not process exit.
2. **Permission flags** become per-task policy, with a permission callback that emits an approval event and blocks. The "unattended" prompt becomes conditional, because batch keeps bypassing.
3. **EventType and RunnerEvent** need `agent.delta`, `agent.tool_result`, `approval.requested/resolved`, `user.message`. Deltas need their own clip and storage policy.
4. **Sink latency.** Token streaming probably needs a fan-out that is not a Postgres row per delta, or a streaming upload, with durable rows for coarse events only.
5. **Directive channel.** One long poll that returns one directive. Approvals and mid-turn messages need a duplex stream or new directive kinds with ids and acks, projected by `directive_for` from new tables.
6. **API surface.** `POST …/interrupt`, `…/approvals/{id}`, `…/messages`, each an `Act` in `SUBSCRIPTION_RULES`.
7. **A driver concept for agent input.** SSE is already multi-reader. Copy `terminal_lease`: one input owner, viewers read-only, takeover by NOTIFY.
8. **Daemon gating.** "Close only between turns" and "ignore RunTurn while running" need rethinking.

## Invariants to keep
- Single writers enforced by column grants. New tables (approvals, messages) need one owner each.
- Nothing calls into the sandbox except the reconciler and attach through OpenSandbox. dispatch-api never holds the OpenSandbox key.
- Idempotency: events on `(task, attempt, seq)`, turns on `Idempotency-Key`, frozen report upserts, directives re-handed on `current` mismatch. Approval answers and messages need ids that survive replay and attempt retry.
- Grant-scoped, attempt-live checks on every ingest call, 410 for zombies. One live attempt per task.
- Owner-only rules for subscription tasks; every new act goes through `authorize`.
- Checkpoints as deterministic commits; each turn boundary still yields a TurnReport.
- Credential hygiene: the grant stays out of the CLI env, every event passes the redactor, deltas included.
- `domain` stays pure and is checked by the crash simulator.
- Batch works with nobody present: an approval with no human must not hang. It needs a policy default and a timeout.
