# Interactive agent sessions on OpenSandbox: candidate B

Sketch: `sketch/` (types, signatures, schema, Pool and NetworkPolicy manifests; `py_compile` clean, imports and registry argv checked). Nothing here is built.

## Problem

Today a task is run-to-completion: one Job, one attempt, a termination message, then a branch. The product now needs a tech lead to start a task with an agent, watch it, send follow-ups, open a terminal into the same sandbox (several watch, one drives), and get `aidlc/<task_id>` updated after every turn, with the old fan-out still working. OpenSandbox gives us warm sandboxes (about 350 ms claim to first exec), execd with PTYs, and nothing else we can lean on: sandbox ids are server-generated with no idempotency key, the proxy hides PTY 409s, execd is unauthenticated on the pod IP, pool mode takes no per-request volumes or network policy, and a sandbox has no "exited with code" to observe.

Constraints that shaped the answer: the API holds no cluster credential and the reconciler is the only provider writer; the OpenSandbox key never reaches a browser or sandbox; the sandbox holds a per-attempt grant only; Kiro cannot use the gateway; every guarantee must be checkable on kind with the stub agent.

## Usage (caller's view)

Batch is unchanged: no `session` field means `oneshot`, which is a session that closes itself after turn 1.

```python
# 1. Start an interactive task. Same endpoint, same Idempotency-Key semantics.
run = await dispatch.post("/v1/runs", headers={"Idempotency-Key": f"{task.id}:start:1"}, json={"tasks": [{
    "key": task.slug, "repo": {"name": "demo"}, "instruction": task.brief, "context": task.context_files(),
    "verify_commands": ["python -m pytest -q"], "agent": {"kind": "claude_code"},
    "session": {"mode": "interactive", "idle_timeout_s": 900}}]})
task_id = run["tasks"][0]["id"]

# 2. Follow it. One stream per task: state snapshots, agent.message, agent.tool_use, turn.started/finished, verify.finished.
async for ev in sse(f"/v1/tasks/{task_id}/events"):          # Last-Event-ID resumes; snapshot first
    ui.render(ev)

# 3. Follow-up. 202 immediately; the agent starts within ~100 ms because the runner is long-polling this same process.
await dispatch.post(f"/v1/tasks/{task_id}/turns", headers={"Idempotency-Key": msg.id, "X-Aidlc-User": user.id},
                    json={"instruction": "Also handle refunds."})

# 4. Terminal. Mint a 30 s single-use ticket (authorization happens here), then the browser dials the attach service.
t = await dispatch.post(f"/v1/tasks/{task_id}/terminal", headers={"X-Aidlc-User": user.id},
                        json={"mode": "control", "takeover": False})   # 409 body names the current controller
ui.open_terminal(f"{t['url']}?ticket={t['ticket']}")                  # viewers: mode "view", any number

# 5. Done: graceful close (finish turn, checkpoint hand edits, publish, stop). Cancel stays the abrupt end.
await dispatch.post(f"/v1/tasks/{task_id}/close")
```

`GET /v1/tasks/{id}` now reads `{"state": "idle", "gen": 1, "turns": [{"turn_no": 1, "state": "succeeded", "published_sha": "9f2..."}, {"turn_no": 2, "state": "running"}], "terminal": {"available": true, "controller": "alice"}, "caps": {"terminal": true}, "result": {"branch": "aidlc/01jbx...", "head_sha": "9f2..."}}`. `result` appears as soon as any turn is published, so the branch is visible while the session idles.

## Shape

```mermaid
flowchart LR
  app["AIDLC app / browser"] -- "runs, turns, close, events, ticket" --> api["dispatch-api :8080<br/>ingest :8081"]
  app -- "WS ?ticket=" --> att["dispatch-attach :8082<br/>(OpenSandbox key)"]
  api --> pg[("Postgres")]
  att --> pg
  rec["dispatch-reconciler<br/>(OpenSandbox key, grant signing key)"] --> pg
  rec -- "claim, StartRunner, delete" --> os["OpenSandbox server"]
  att -- "PTY via proxy" --> os
  os --> pod["warm pooled sandbox (gVisor)<br/>runner session"]
  pod -- "sync (long poll), events, reports" --> api
  pod -- "LLM, grant as key" --> gw["llm-gateway"]
  rec -- "push aidlc/&lt;task&gt;" --> git["git-server"]
```

### Domain model: the task is the session

| Thing | What it is | Owner (only writer) |
|---|---|---|
| **Task** | The AIDLC task and its session. Immutable `spec` (now with `session`: mode, idle and turn timeouts). `phase`: `queued, starting, running, idle, closing`, then `succeeded, failed, timed_out, cancelled` | api: `cancel_requested_at`, `close_requested_at`. reconciler: `phase` |
| **Turn** | One instruction and the unit of publish. Turn 1 is created with the run. Follow-ups come from the API; a `checkpoint` turn (hand edits found at drain) from ingest. State is **derived** (`pending, running, succeeded, failed, capped, interrupted, skipped`), never stored | api: row and `interrupt_requested_at`. ingest: `started_gen`, `report`. reconciler: `published_sha` |
| **Sandbox** (was attempt) | A disposable lease on one box, `(task, gen)`. At most one alive (unique partial index). `provider_id` set once. Lost box: next gen, same task | reconciler |
| Presence | Last `/sync`, drain sent, drained | ingest |
| Terminal lease, ticket, audit | Who controls the PTY, who may attach, who did what | api mints tickets; attach owns the rest |

Redesign choices that fall out:

- **`decide` stays the one lifecycle function**, same signature shape, same "snapshot in, ordered actions out, every crash point converges" contract. Its inputs change: turns, presence, activity and admission join the snapshot. Its vocabulary shrinks: a sandbox is `pending, running, stopped, failed, gone`. Completion is no longer observed from the sandbox at all. A **turn** is complete when its report is stored; the **session** ends when `decide` says so and the runner said bye. The digest, exit codes and termination message are gone.
- **Batch is a session that closes after turn 1** (`close_reason` returns `oneshot done`). One path, no `if batch`. The old terminal states are reproduced by `session_outcome`: turn 1 `succeeded` gives `succeeded`, `interrupted` gives `timed_out`, `agent_failed` or `capped` gives `failed`.
- **Close vs cancel.** Close is graceful and is what idle expiry, the lease deadline and oneshot completion all do: the running turn finishes, the runner checkpoints hand edits, every succeeded turn is published, then the sandbox stops. Cancel kills the running turn and discards it. A failed or interrupted turn in an interactive session returns it to `idle`; it does not end it. Unpublished failed work stays in the work tree and rides along in the next turn's cumulative patch.
- **Retry** is a sandbox concept: `runner_lost`, `provider_failed`, `lost` only, as gen n+1, up to `max_attempts`. The new runner clones the last published commit and the unreported turn is simply re-offered (`started_gen < gen`), so no "requeue" action exists. Agent failure, caps and queue timeout stay terminal. A pending cancel or close stops retries.
- **Timeouts.** Queue: `created_at` to first runner sync. Turn: the runner's soft deadline in the offer, then ingest asks for interrupt, then `TURN_OVERDUE_S` later the runner is declared lost. Lease: `deadline_at`; the close is scheduled `DRAIN_GRACE_S` early so a deadline closes gracefully, a running turn gets a soft deadline that fits, and the provider TTL (deadline plus 2 min) is only a backstop. Idle: `idle_timeout_s` without a turn, a controller lease renewal or input.
- **Publish** keeps its rule (deterministic commit, force push, `succeeded` only after) with one change: tree = `report.base_sha` plus the cumulative patch, parent = the previous turn's commit. Updated after each turn, and a re-publish is a no-op.

Invariants I1 to I6 are in `decide`'s docstring. I1 and I4 are also in the schema: `sandbox_one_live` is a unique partial index, and `set_task_phase` refuses a terminal phase while a succeeded turn is unpublished.

### The runner: pull, not push

The reconciler makes exactly one call into a sandbox after it is Running: `StartRunner`, an execd `/command` (background) running `python -m aidlc.runner session` with the grant in that request's `envs`. Not in a CR, a Secret, a file or the image. A `flock` makes a repeat start a no-op. From then on the runner **pulls**: `POST .../sync` is heartbeat, long-poll for work, and interrupt delivery in one endpoint, and its answer is `directive_for(...)`, a pure function in `domain.py` that `decide` shares facts with.

**Follow-up turn.** API inserts the `turn` row and NOTIFYs `turn_ready`. The ingest handler parked in `/sync` (same process) wakes, claims the row (`started_gen = gen`), returns `RunTurn`. The runner builds the prompt, runs the agent subprocess, streams events to ingest, PUTs a cumulative-patch report. The report NOTIFY wakes the reconciler, which publishes `aidlc/<task_id>` (turn commit on the previous turn's commit) and flips the phase back to `idle`. No exec per turn, no command ids to track.

**Outcome without a termination message.** Turn done: report in Postgres. Runner dead: `/sync` goes stale (`RUNNER_STALE_S`) while the provider still says Running, so `decide` terminates and retries. Box dead: the provider says `failed` or `gone`. Session done: drain handshake. The runner is told `drain` (only with no turn running), snapshots, POSTs a `checkpoint` turn if the tree differs from its last report (hand edits), POSTs `bye`, and `decide` terminates the sandbox. Without `bye` within `DRAIN_TIMEOUT_S` it is stopped anyway and only the unsynced hand edits are lost.

This is what makes the Job backend nearly free: a Job pod can run the same `session` command, so interactive follow-ups work on it too. Only the terminal needs execd.

### Terminal attach

A third entrypoint of the dispatch image, **`dispatch-attach`** (own Deployment, role `aidlc_attach`, the only holder of the OpenSandbox key besides the reconciler). It deviates from "the WebSocket goes through dispatch-api" on purpose: the public API parses tenant JSON and must stay unable to run commands in sandboxes. The public surface is still dispatch-api: it authorizes and mints the ticket.

1. `POST /v1/tasks/{id}/terminal`: tenant token, task in tenant, `caps.terminal`, sandbox attachable, `mode=control` only if `tenant.terminal_control`, `X-Aidlc-User` required. Inserts `terminal_ticket` (sha256 only, 30 s), returns the plaintext once. The app, not dispatch, decides which of its users may ask for control; dispatch enforces exclusivity and records who.
2. The browser opens `wss://attach/attach?ticket=`. Attach redeems the ticket with one `UPDATE ... used_at IS NULL AND expires_at > now() RETURNING` (single use), resolves the sandbox from Postgres, gets or creates the shared PTY, and pumps frames to `.../sandboxes/{id}/proxy/44772/pty/{pty}/ws` with the server key.
3. **Exclusivity is a Postgres lease**, because the proxy hides execd's 409 (spike). One row per task, taken by one `INSERT ... ON CONFLICT DO UPDATE ... WHERE expired OR mine OR takeover`, renewed every 10 s, expired after 30 s. Viewers attach upstream with `?mode=viewer` and their stdin is dropped twice (by us, by execd). Takeover evicts the old controller with close code 4410 and an audit row; the shell keeps running and the new controller gets execd's replay.
4. **Audit** (`terminal_audit`, append-only): attach, detach with byte counts, takeover, denied, and the controller's stdin by line (capped). Controller activity counts toward the idle timer; viewers do not. The PTY id is minted by execd and stored by `INSERT ... ON CONFLICT DO NOTHING`; losing that race leaks an unused shell that dies with the sandbox, which is why it needs no fence.
5. **Reachability.** `execd-from-server-only` NetworkPolicy lets only the OpenSandbox server pods reach 44772 (and its controller 5758) in `aidlc-os-sandboxes`. The PTY shell is started by execd, not by the runner, so it does not inherit the grant. It can still read `/proc/<runner>/environ`; see tradeoffs.

### Idempotency against server-generated sandbox ids

Our key is `SandboxRef.name = t-<task>-g<gen>` (31 chars, label-valid), stored as OpenSandbox metadata `aidlc.io/sandbox`. The server turns metadata into Kubernetes labels and lists by label against the apiserver, so a CR that exists is listable. The **claim protocol**:

1. `decide` inserts the `sandbox` row first (intent), then `ClaimSandbox`.
2. **Fence.** `try_fence` is a database CAS on `claim_attempted_at`, written *before* the provider call: succeed only if never attempted or older than `CLAIM_SETTLE_S`. It guards creation only.
3. **List first, always.** `backend.claim` lists by the name label. Found: adopt the earliest-created. Adoption is always safe.
4. Not found and fenced: create with the label. Pool exhausted (429): `busy`, release the fence, retry next tick. Timeout or 5xx: outcome unknown, fence stays, and the next claim (after settle) lists first.
5. `set_provider_id` is a set-once CAS with a unique index. Two replicas that adopt concurrently both choose the earliest-created, so they agree.
6. **Reap relative to the database.** Only once the row has a `provider_id`, `decide` emits `ReapDuplicates(keep=provider_id)` if the observation shows other ids with the name. Never reap while the DB has none, otherwise two reconcilers could delete each other's winner.
7. A late-landing create for a task that went terminal shows up labelled; the terminal-task tidy path terminates it as `orphan`. Unlabelled-by-row leftovers (restored database) are swept after 5 min by `sweep_unknown`.

| Crash point | What the next tick does |
|---|---|
| after `InsertSandbox`, before the provider call | `phase is None`, `provider_id is None`: `ClaimSandbox` again |
| mid-create or after create, before `set_provider_id` | fence holds off a second create; the label lookup adopts it |
| two replicas both created | CAS keeps one id; `ReapDuplicates` deletes the other. The extra was never provisioned, so it ran nothing |
| after claim, before `StartRunner` or before `set_started_runner` | observed Running with no runner: `StartRunner`, flock makes it idempotent |
| runner dies mid-turn | stale presence, `RUNNER_LOST`, publish earlier turns, gen n+1, turn re-offered |
| after report stored, before publish or before `set_published` | `Publish` again: same sha, forced push, no-op |
| after `Terminate` reason, before provider delete | reason is persisted first; classification is the same on every tick |
| after `Finalize`, before the terminal phase | `_after_outcome` runs on the finalized row |
| cancel at any point | cancel is a column; `terminate_reason` is persisted before the provider is told |

### Agents and credentials

An agent is a subprocess. `sketch/agents.py` is the only list: `AGENTS: {kind: AgentProfile}` with pure `build(ctx) -> argv/env`, `parse_line(line) -> events`, `finish(exit, last) -> verdict`, a `credential` mode, `resume`, and an `install_check`. The API validates `agent.kind` against it, the runner executes through one generic subprocess loop (the stub is a subprocess too, `aidlc.agents.stub_cli`), the image build iterates it for the install check. A sixth agent is one profile plus a fixtures directory.

| Agent | Credential in the sandbox | Route | Resume |
|---|---|---|---|
| `stub` | grant (still calls the gateway) | `/v1/messages` | none |
| `claude_code` | grant as `ANTHROPIC_AUTH_TOKEN` | `/v1/messages` | `--resume` |
| `copilot` | grant as BYOK bearer, `COPILOT_OFFLINE=true`, anthropic type | `/v1/messages` | `--resume` |
| `codex` | grant as `GW_TOKEN` via custom provider | `/v1/responses` (new gateway route, OpenAI key held only by the gateway) | `exec resume` |
| `kiro` | **a real vendor key** | none | `--resume-id` |

**Kiro.** It has no base URL, so the exception is explicit and contained instead of faked:
- Off by default. The API answers `422 agent_unavailable` unless `tenant.own_key_agents` contains `kiro` and a per-tenant key exists in Secret `agent-keys` (reconciler only).
- The key travels in the env of the single `StartRunner` call, never at rest in any Kubernetes object, and the runner puts it only in the Kiro child's env.
- Kiro tasks claim from a separate Pool `runner-kiro`, labelled `aidlc.io/egress: kiro`. Its NetworkPolicy allows DNS, git, ingest, and one `egress-proxy:3128` (CONNECT allowlist for `*.kiro.dev`, `q.*.amazonaws.com`, the Kiro auth host; no TLS interception, the proxy never sees the key). Nothing else is reachable, including the gateway.
- The adapter is `experimental`: its event schema has never been captured, so `parse_line` is tolerant and success is the exit code. Cap enforcement is the runner's wall clock.
- Honest residue: a controller of that task's terminal can read the key from `/proc`. Dedicated per-tenant subscription key, audit rows, and the opt-in are the containment. No TLS-intercepting key-swap proxy: unverified and a CA in the sandbox.

### Backends and choice

Seam: `claim(spec, may_create)`, `start_runner`, `terminate`, `delete`, `reap`, `observe_all`, plus `caps`. The **Job backend stays**, demoted: it needs four small changes (listed in `backend.py`) and then runs the same `session` runner. `tenant.backend` (`opensandbox` or `k8s_job`) picks it, copied onto `sandbox.backend` at insert and immutable. Not per request, so no request can ask for a capability its backend lacks; `caps.terminal` is on the task view and the ticket endpoint answers `409 terminal_unsupported` for Job tenants.

Admission moves into the database for both backends: `tenant.max_live_sandboxes`, oldest first, computed in `load()` as `snapshot.admitted`. Warm-pool exhaustion then is back-pressure rather than a thundering herd of blocked creates. Kueue remains node-level protection for Job tenants.

### Verifiable on kind with the stub agent

| Guarantee | Check |
|---|---|
| idempotent dispatch, replay, 422 on changed body | existing e2e, unchanged |
| claim protocol | failpoint `AIDLC_FAILPOINT=after_create` kills the reconciler after create; restart; assert exactly 1 sandbox with that label and the task reaches `succeeded`. Second case: hand-create a duplicate labelled sandbox; assert it is reaped and the winner is the recorded id |
| one live sandbox per task | assert the unique index rejects a second live row; list-by-label count never exceeds 1 after convergence |
| follow-up, close, idle | two stub turns, assert two commits on `aidlc/<id>` with parent chain; close; idle timeout at `idle_timeout_s=60` ends `succeeded` |
| retry, runner lost | kill the runner process via exec; assert gen 2, the turn re-run, branch still correct |
| cancel, queue timeout, deadline | as today plus `deadline` with `timeout_s=90` |
| publish only after report | stub `fail` mode never publishes; `succeeded` row has `published_sha` |
| terminal exclusivity and audit | `scripts/spikes/os_pty.py` grown into a check: viewer stdin ignored, second controller gets 4409, takeover gets 4410 on the old, audit rows present, ticket reuse fails |
| execd unreachable | `check-isolation.sh`: probe pod in `aidlc-system` and a second sandbox both fail to reach `:44772`; the proxy path works |
| no key in sandbox or browser | `env` and `/proc/*/environ` in a stub PTY contain no `OPEN_SANDBOX_*`; ticket response has no key |
| Kiro refused by default | `422` for a tenant without `own_key_agents` |
| agents extensible | `pytest tests/agents/`: every profile's argv and fixtures; `python -m aidlc.agents --check` in the image build |

### Interface depth

The app learns six verbs (`runs`, `turns`, `close`, `cancel`, `terminal`, `events`). It never sees a sandbox, a pool, a gen, an exec, a PTY id or a provider key. The backend seam hides the claim protocol, label scheme, proxy paths and state mapping behind six methods. The agent registry hides argv, env, event schemas, credentials and resume behind one dataclass. `decide` hides every lifecycle rule behind one function; `directive_for` is its only sibling and shares its types.

## Synthesis decision

Left for arena.

## Tradeoffs accepted

- We accept a pull runner that needs ingest to answer `/sync` in exchange for no per-turn exec, no command ids, instant follow-ups, and a Job backend that works unchanged. Cost: one long-lived request per live sandbox on dispatch-api.
- We accept a third deployment, `dispatch-attach`, in exchange for keeping the OpenSandbox key out of the public API. It deviates from the brief's "through dispatch-api".
- We accept losing hand edits made since the last drain when a box dies mid-session, in exchange for no auto-commit noise in the branch while a human is typing. Checkpoints happen at drain only.
- We accept that a retried sandbox restarts the agent without its conversation (history preamble instead of `--resume`), in exchange for sandboxes being disposable.
- We accept that the grant and any Kiro key sit in the runner's `/proc` environ, readable by a terminal controller, in exchange for never writing them to a CR, Secret or file. The grant is per-session, budgeted and expiring.
- We accept a fresh lease clock per retry gen, in exchange for one simple deadline rule.
- We accept up to `RUNNER_STALE_S` (30 s) to notice a dead runner, in exchange for no termination channel.
- We accept breaking the task vocabulary (`scheduled` becomes `starting`, `publishing` disappears into turn state) in a PoC, in exchange for a model that does not carry attempt-era names.
- We accept Kiro as a partly contained exception rather than building an unverified intercepting proxy.

## Alternatives considered

- **Push model: reconciler execs each turn and watches `/command/status`.** Shallow: the control plane needs a command id, which is a second server-generated id with its own crash window, and every follow-up waits on a tick. Rejected.
- **Separate `session` table above tasks and attempts.** Tasks are already 1:1 with sessions; a table would duplicate `phase`, deadline and cancel ownership (split ownership). Rejected.
- **Keep `attempt` and add a "turn runner" beside it.** Two lifecycles for one box and two completion paths (exit code and report). Rejected; this is the bolt-on the brief warns about.
- **Idempotency with a pre-created pool of pre-named sandboxes, or storing ids from a sidecar.** Pre-naming is impossible (ids are server-side). A reconciler-side id registry is what `provider_id` plus the label already is. Rejected.
- **Delete the Job backend.** Loses Kueue fair-share for large fan-out, the only verified path, and the fallback if OpenSandbox's 0.1.0 lifecycle API moves. Keeping it costs about 40 changed lines because the runner is pull-based. Revisit after the OpenSandbox path has run in production.
- **Attach inside dispatch-api.** Simplest URL, but puts the key that can exec in any sandbox into the internet-facing process. Rejected.
- **Controller exclusivity by execd's own lock.** The proxy hides the 409 (measured); only a database lease is authoritative and shareable across attach replicas.
- **Auto-commit hand edits on terminal detach.** Needs the attach service to talk to the runner; rejected for noise and coupling.

## Open questions and risks

- Does `POST /command` with `background: true` return promptly through the server proxy, and does the process survive the proxy request ending? Specced, not spiked. A failing answer moves `StartRunner` to the Pool's per-allocation entrypoint.
- Warm pods idle at `bufferMin: 3` cost memory around the clock. Who sizes `poolMax` against the sum of `max_live_sandboxes` over tenants?
- Does `observe_all` listing every managed sandbox each 2 s stay cheap at a few hundred sandboxes? The server filters in Python after a full list.
- Should end-user identity be stronger than the app-asserted `X-Aidlc-User`? Audit is only as good as the app's header.
- Is storing controller keystrokes acceptable under the team's policy, or should audit record only metadata?
- Codex's flag position after `resume`, Kiro's stream-json schema, and Copilot's anthropic path are research-grade facts to confirm by the install check and one real run each.
- Does the gVisor admission policy need to cover `aidlc-os-sandboxes`? The Pool template sets the class, but nothing stops a different pod there.

## Next implementation step

Land `schema.sql` plus `domain.decide` with its table and property tests (including a random-crash-history test of the claim protocol against an in-memory fake backend), because every other piece is a thin shell around it.
