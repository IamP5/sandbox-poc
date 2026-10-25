# Candidate A: interactive agent sessions on OpenSandbox

Sketch: `sketch/` (schema, contracts, domain, backend, OpenSandbox backend, reconciler, api, attach, runner, gateway, pools, network).

## Problem

The Job PoC runs one agent once per attempt and reads the result off a termination message. The product now needs a session: start a task with one of five agents, follow it live, steer it with follow-up instructions, open a terminal into the same sandbox (many watch, one types), see `aidlc/<task_id>` move after every turn, and close it (or have it close on idle or deadline). Batch fan-out must keep working.

The constraints that shape the answer:

- **OpenSandbox ids are server-generated and create has no idempotency key.** The Job backend's "the name is the dedup" trick is gone. Create also blocks until a pool pod is allocated, so a lost response is a normal event, not an edge case.
- **Pool mode rejects per-request volumes and networkPolicy.** No per-attempt Secret mount, so input and grant need another path. Egress per agent has to be a pool, not a request field.
- **execd is unauthenticated on the pod IP, and the server proxy needs the server key, which is not scoped.** Whoever relays a terminal holds a key that can create, exec into, and delete every sandbox.
- **The proxy hides execd's single-controller 409** (measured). Exclusivity is ours to enforce.
- Kept guarantees: idempotent dispatch, at most one live sandbox per task, cancel, queue and run timeouts, infra-only retry, `succeeded` only after publish, every crash point converges, the API holds no cluster credential, the reconciler is the only writer to the sandbox provider.

## Usage (caller's view)

One entry point for batch and interactive. A session is a task with `"interactive": true`.

```http
POST /v1/runs                         Idempotency-Key: aidlc-task-4711:start:1
{"tasks": [{"key": "orders", "repo": {"name": "demo"}, "interactive": true,
            "instruction": "Implement the orders unit per .aidlc/context/spec.md",
            "agent": {"kind": "codex", "model": "gpt-5.5-codex"},
            "limits": {"turn_timeout_s": 1800, "idle_timeout_s": 1800, "session_timeout_s": 14400}}]}
-> 201 {"id": "01jc...", "tasks": [{"id": "01jd...", "state": "queued", ...}]}
```

| Call | What it does |
|---|---|
| `GET /v1/tasks/{id}/events` (SSE) | State snapshot on connect, then `state` changes and runner events, each with `turn_no`. `Last-Event-ID` resumes. The run-level stream is unchanged |
| `POST /v1/tasks/{id}/turns` `{instruction, actor, interrupt?}` + `Idempotency-Key` | Queues a follow-up. `interrupt: true` stops the running turn (its partial work is kept) and runs this one next. 409 for batch or finished tasks |
| `POST /v1/tasks/{id}/terminal` `{actor, mode: control\|view, takeover?}` | Mints a 60 s single-use ticket. Returns `{url, ticket}` |
| `wss://.../v1/terminal`, first frame `{"type":"auth","ticket":...}` | execd's PTY protocol, unchanged: binary stdout/stderr/replay frames out, JSON `stdin`/`resize`/`signal` in |
| `POST /v1/tasks/{id}/close` | Graceful. The running turn finishes, queued turns are dropped, the final snapshot (terminal edits included) is published, then `succeeded` |
| `POST /v1/tasks/{id}/cancel` | Hard stop, unchanged. What is already published stays on the branch |
| `GET /v1/tasks/{id}` | `state`, `current_turn`, `queued_turns`, `branch {name, head_sha}` (as soon as one turn is published), `terminal {controller, viewers}` |

States: `queued` (no sandbox yet), `starting`, `working` (a turn is running), `idle` (waiting for you), `closing`, then `succeeded`, `failed`, `timed_out`, `cancelled`. Terminal states never change.

The app's session page, in its own backend:

```python
task = (await dispatch.post("/v1/runs", headers=idem(f"{t.id}:start:{n}"), json=session_body(t, agent)))["tasks"][0]

async for ev in sse(f"/v1/tasks/{task['id']}/events"):          # reconnect-safe: snapshot first
    ui.push(ev)                                                  # turn.started, agent.tool_use, verify.finished, state

await dispatch.post(f"/v1/tasks/{tid}/turns", headers=idem(msg.id),
                    json={"instruction": msg.text, "actor": user.id, "interrupt": msg.stop_first})

ticket = await dispatch.post(f"/v1/tasks/{tid}/terminal", json={"actor": user.id, "mode": "control"})
return {"ws": ticket["url"], "ticket": ticket["ticket"]}           # browser: new WebSocket(ws); send auth frame
```

Batch is the same call with `interactive` omitted. The fan-out caller from the PoC keeps working: it watches for `succeeded` and reads `branch.head_sha`. The only break is the renamed non-terminal states (`scheduled`/`running`/`publishing` become `starting`/`working`/`closing`).

## Shape

### Domain model

```
Task (the session, owns aidlc/<task_id>)
 ├─ Turn 1..n        API-owned request queue. Turn 1 = spec.instruction. Strictly ordered, one at a time.
 └─ Attempt 1..m     One sandbox incarnation running one runner daemon. Retry = attempt n+1.
     └─ TurnRun      Reconciler's assignment of a turn to an attempt, plus the runner's TurnReport.
Checkpoint = a TurnReport or an attempt's FinalReport: a cumulative patch -> one deterministic commit.
```

The branch is the durable state and the sandbox is cattle. Attempt n+1 clones the published head, so an infra failure loses only the turn in flight, which the next attempt re-runs. A cold attempt gets earlier turns' briefs in its first `RunTurn`, because the agent's native session died with the old sandbox.

Batch is a policy, not a second lifecycle: `interactive: false` means "Close as soon as turn 1 is done, publish only if it succeeded". Its terminal state comes from turn 1's status, which keeps today's batch semantics (`agent_failed` fails, `capped` fails, soft deadline times out).

`decide(snapshot, now) -> [Action]` still fits and still holds every per-task rule. The one cross-task rule, tenant fairness, is a second pure function, `admit()`, whose result enters the snapshot as a boolean. Its snapshot gains turns, turn runs, every sandbox labelled with the task, an `admitted` flag, and the terminal lease. Its actions gain `StartRunner`, `ProbeRunner`, `AssignTurn`, `InterruptTurn`, `RequestClose`, `Publish(checkpoint)` and `DeleteSandbox(sandbox_id)`. The second pure function, `directive_for`, is the runner's mailbox: a projection of rows the reconciler wrote, never a rule of its own. Both live in `domain.py`.

| Concern | Mechanism |
|---|---|
| Admission | `admit()`: FIFO per tenant up to `tenant.max_concurrent` live attempts. Pool `poolMax` is the cluster cap; a pool miss makes create wait (measured 1.7-3.4 s), and a 429 leaves the attempt queued |
| Queue timeout | Unbound attempt older than `queue_timeout_s` -> `QUEUE_TIMEOUT` |
| Turn timeout | Runner soft deadline -> turn `timed_out` with partial patch. No report by +60 s -> `Terminate(TURN_DEADLINE)` |
| Idle | Interactive, no turn outstanding or queued, no live controller lease, `idle_timeout_s` since last activity -> `RequestClose(idle)` |
| Session deadline | `created_at + session_timeout_s` -> interrupt the running turn, then `RequestClose(deadline)`; +120 s without a FinalReport -> `Terminate`. The sandbox's own OpenSandbox `timeout` is the backstop |
| Cancel | Hard: `Terminate(CANCELLED)` deletes the sandbox; no further publish |
| Close | Graceful: after the running turn, `Close` directive -> runner snapshots and PUTs its FinalReport -> publish -> `succeeded` |
| Retry | Attempt `INFRA_FAILED` or `LOST`, below `max_attempts`, no cancel or close -> publish backlog first, then attempt n+1 from the head. A turn reported `infra` makes the runner exit INFRA, so it becomes an attempt retry |
| Publish | After every turn (interactive) or on success (batch). Each commit's parent is the previous checkpoint, its tree is base + cumulative patch, its author and date are fixed. Same inputs, same sha, so re-publishing is a no-op. One `Publish` per tick, in order. No empty commits |
| Result | `succeeded` only once the publish queue is empty (I4) |

### Idempotency against server-generated ids

Make the duplicate harmless instead of impossible. Every create carries metadata `aidlc.io/attempt=t-<task>-a<n>`. `ensure()` lists by that label and creates only when it finds nothing. The list is informer-cached, so after a lost create response a second create can happen. What closes the race:

1. **The bind is set-once.** `UPDATE attempt SET sandbox_id = $id WHERE sandbox_id IS NULL`. Two reconcilers, or a late duplicate, cannot both win.
2. **Only the bound sandbox ever gets a grant.** The grant is minted at `StartRunner`, after the bind, and it names the `sandbox_id`. A duplicate is an idle pool pod running execd and nothing of ours: no grant, no runner, no input, no LLM access.
3. **`strays()` reaps every labelled sandbox that is not the bound one** (or belongs to an old attempt, or a terminal task). An unbound attempt's sandboxes are never strays, so the reaper cannot race the bind.

The invariant becomes "at most one bound sandbox per task, and only it holds a credential". That is the guarantee that matters, and it has no timing assumption. Duplicates live for about one tick.

| Crash point | Next tick |
|---|---|
| After create, before bind | List finds it, `ensure` returns it, bind. Or a duplicate gets claimed, one is bound, the other is reaped |
| After bind, before StartRunner | `runner_command_id IS NULL` -> StartRunner |
| After StartRunner, before recording the command id | StartRunner again; the second daemon hits the flock and exits DUPLICATE |
| Runner crashed mid-turn | Heartbeat stale (60 s) -> ProbeRunner -> exit code recorded -> `INFRA_FAILED` -> retry from head, turn re-run |
| After AssignTurn, before NOTIFY | The runner's long poll times out (20 s) and re-reads |
| Report stored, before Publish | Publish (deterministic) |
| After push, before `published_sha` stored | Publish again: same sha, no-op push |
| OpenSandbox server down | `observe_all` raises `BackendUnavailable` and the tick stops. An empty list is never read as "gone". A bound sandbox not yet in the list is also not gone within 15 s of the bind (`LIST_LAG_GRACE`) |

### How the runner runs in a sandbox

Push turns versus pull turns is the load-bearing choice. Here **the runner pulls**:

1. The reconciler claims a pool sandbox with no entrypoint (the server's default per-allocation task: bootstrap plus execd, idle) and binds it.
2. `StartRunner`: one execd background command through the server proxy, `python -m aidlc.runner daemon`, with `AIDLC_GRANT` and URLs in the command `envs`. The grant is never in the BatchSandbox CR.
3. The daemon takes a flock, `GET`s its input from ingest (this replaces the Secret mount, which pool mode cannot do), and starts long-polling `GET .../inbox?after_turn=k&ready=0|1`. Each poll is also the heartbeat.
4. It clones `start_sha` (or `base_ref`), then loops on directives: `RunTurn`, `Interrupt`, `Close`, `Wait`.
5. Completion is reported, not observed. Each turn ends in a `TurnReport` PUT (cumulative patch, status, native session ref). A graceful exit always PUTs a `FinalReport` with the digest. Only a crash is classified from the outside, from the execd exit code that `ProbeRunner` reads when the heartbeat goes stale. There is no termination message.

**A follow-up turn, end to end.** `POST /turns` inserts turn k and NOTIFYs `task_changed`. The reconciler wakes and decide emits `AssignTurn(k)`, which inserts the `turn_run` and NOTIFYs `attempt_inbox`. Ingest's pending long poll wakes and returns `RunTurn(k)`. The runner runs `codex exec resume <thread_id> "<instruction>"`, streams events, makes the patch, verifies, and PUTs the report. The reconciler publishes commit k on `aidlc/<task_id>`, and SSE shows the `state` and the new `branch.head_sha`. Steady-state latency is two NOTIFY hops plus CLI start. Nothing calls into the sandbox per turn, so a turn has no create-twice window. Assignment is a row with a primary key.

**Interrupt.** A queued turn with `interrupt: true` makes decide set `interrupt_sent_at` on the running turn. The runner's poller, which keeps polling during a turn, gets `Interrupt(k)`. It sends SIGINT to the CLI's process group, waits 10 s, then SIGKILLs it, and reports `interrupted` with the partial patch. Then the next turn runs.

### Progress and terminal I/O

**Progress.** Same path as today: runner -> ingest (events, idempotent on `(task, attempt, seq)`) -> Postgres -> NOTIFY -> SSE. New: `turn.started`/`turn.finished` events, `event.turn_no`, and a per-task SSE route. State changes are reconciler phase updates, pushed as `state` snapshots.

**Terminal attach.** The browser opens a WebSocket to dispatch-attach. dispatch-attach opens a WebSocket with the server key to opensandbox-server's proxy, which connects to execd's PTY.

`dispatch-attach` is a new process: same image, one route, role `aidlc_attach`. It holds the OpenSandbox key because the proxy demands it. It is separate because dispatch-api serves ingest, the one port sandboxes can reach, and that process must not hold a key that can exec into every sandbox. dispatch-attach accepts no traffic from sandboxes and does not import `SandboxBackend`. It can only build PTY URLs.

1. The app's backend calls `POST /v1/tasks/{id}/terminal` with the tenant token, naming its authenticated user. dispatch-api stores `sha256(ticket)`, the actor, the mode and a 60 s expiry. The browser never holds the tenant token or any OpenSandbox credential. The ticket travels in the first frame, never in a URL.
2. dispatch-attach redeems the ticket with a CAS on `used_at`, then checks the task is live and its attempt is bound.
3. **Controller exclusivity** is a Postgres lease, so it holds across replicas: `terminal_lease(task_id PK, conn_id, actor, lease_until)`, taken with an upsert that succeeds only if the lease expired, is ours, or `takeover` is set. A refused controller gets close code 4409 with the holder's name. A takeover NOTIFYs, and the evicted connection closes with 4410 at once. The lease is heartbeated every 10 s and lasts 30 s.
4. There is one shared PTY per attempt (`terminal` row, created under an advisory lock), so viewers and the controller see the same screen. execd does the fan-out and the replay buffer, so dispatch-attach holds no state and a client reconnect just works. Viewers connect upstream with `?mode=viewer`, which execd enforces (measured). dispatch-attach also drops every viewer frame except ping.
5. **Audit.** `terminal_audit` records attached, detached, denied, took_over and evicted, with the actor and mode, plus input byte and line counts per connection. It never records the keystrokes themselves, which may contain secrets.

A live controller lease counts as activity for the idle timer. Viewers do not, so a forgotten browser tab cannot keep a sandbox alive forever. Edits made by hand land on the branch at the next checkpoint, or at close through the FinalReport snapshot.

### Agents and credentials

`contracts.AGENTS` is the one registry, shared by the control plane and the runner. Each entry has an adapter path, a wire API, a credential mode, and an egress profile (which picks the pool). A test checks `set(AGENTS) == set(AgentKind)` and that every adapter path imports. An adapter is `argv`, `env` and `parse`. One `drive_cli` runs any adapter, and one pure `turn_status` classifies every turn. Adding a sixth agent is one entry plus one module. Its argv, env and parse are golden-tested against captured JSONL with no process.

| Agent | Wire to llm-gateway | Credential in sandbox | Pool / egress |
|---|---|---|---|
| stub | Anthropic Messages (canned without a key) | grant | `aidlc-runner` / gateway only |
| claude_code | `ANTHROPIC_BASE_URL`, `ANTHROPIC_AUTH_TOKEN=grant` | grant | same |
| copilot | BYOK `COPILOT_PROVIDER_TYPE=anthropic`, base URL without `/v1`, `COPILOT_OFFLINE=true` | grant | same |
| codex | custom provider, `wire_api="responses"`; gateway gains `POST /v1/responses` with `OPENAI_API_KEY` | grant | same |
| kiro | none | `KIRO_API_KEY`, fetched at runtime | `aidlc-runner-vendor` / egress-proxy allowlist |

The stub is a fake CLI that prints Claude stream-json and inherits Claude's parser, so the kind e2e exercises the real driver, the real parser, resume, and interrupt. Per-turn behaviour is set in the instruction (`[stub:hang]`, `[stub:infra-once]`), so one session can test a follow-up after a failure.

The gateway now also checks the grant's agent against the route's wire. A Codex grant cannot spend through `/v1/messages`.

**Kiro is an explicit, contained exception, off by default.** It needs its vendor key in the sandbox and direct egress, and there is no way around that in 1.1.1. Credential Vault needs the egress sidecar, which OpenSandbox rejects with both gVisor and pool mode. The containment:

- Tenant opt-in (`tenant.allow_vendor_keys`). The reconciler mints `vendor_key: true` only for that tenant and agent.
- The key lives only in llm-gateway, next to every provider key. The runner fetches it with the grant from `GET /v1/vendor-credentials/kiro`, holds it in memory, and passes it to `kiro-cli` as env. It is never in a CR, a Secret in the sandbox namespace, or a log.
- A dedicated pool whose pod label selects a NetworkPolicy allowing only `egress-proxy:3128`. The proxy CONNECT-allowlists the hosts in `AGENTS[kiro].egress_hosts` (rendered by up.sh, not hand-copied) and denies the rest.
- `agent_available()` answers 422 unless the gateway holds the key and the tenant opted in.

The residual risk is stated, not hidden: the agent, or anyone at the terminal, can read the key and write it into the patch or reach the allowlisted hosts with it.

### Backend choice: the Job backend goes

There is one backend per deployment (`SANDBOX_BACKEND=opensandbox`). `k8s_backend.py`, Kueue, and the per-attempt Secret are deleted in the same change, once the e2e suite passes on OpenSandbox. A Job cannot host a terminal, so keeping it would gate every interactive feature on "which backend is this task on". That is two lifecycles to observe and two ways to run a task (red flag: two ways to do one task). Kueue cannot gate pool claims anyway, because pool pods exist before any task does. `admit()` replaces it at about 20 lines. KEDA stays on llm-gateway; `keda_active_attempts` still counts live attempts, so idle sessions keep the gateway warm.

The `SandboxBackend` seam stays and gets narrower: `observe_all`, `ensure -> sandbox_id`, `start_runner`, `runner_status`, `delete`. Because the runner pulls its work, a future backend (E2B, AgentCore, a revived Job backend for bulk lanes) only has to start one process with env and report liveness. Terminals need a `TerminalUpstream` from that backend, or that backend has no terminals.

### Isolation and keys

| Secret or surface | Who holds or reaches it |
|---|---|
| OpenSandbox server key | reconciler, dispatch-attach. Not dispatch-api, not sandboxes, not browsers. NetworkPolicy: only those two pods reach opensandbox-server |
| execd :44772, task-executor :5758 | Ingress only from opensandbox-server and opensandbox-controller pods. Default deny in `aidlc-os-sandboxes` |
| Provider keys (Anthropic, OpenAI), vendor key (Kiro) | llm-gateway only. The Kiro key leaves it only for opted-in Kiro grants |
| Grant (per attempt, names the sandbox id) | The bound sandbox only, via the execd command env |
| Git push token | reconciler's publisher |
| Tenant token | The app's backend. The browser gets single-use tickets |

The gVisor admission policy (`55-require-gvisor`) extends to `aidlc-os-sandboxes`, and PSS `restricted` is enforced there.

### Verification on kind (stub agent)

| Guarantee | Check |
|---|---|
| Idempotent dispatch | e2e: replay `POST /v1/runs` -> same run (unchanged) |
| One bound sandbox, duplicates reaped | e2e fault `after_create` (reconciler exits before bind) converges to one sandbox. e2e creates an extra sandbox with the task's labels through the OpenSandbox API and sees it deleted within 2 ticks. Every event comes from one `sandbox_id` |
| Follow-up and branch per turn | e2e interactive: turn 2 -> two commits on `aidlc/<id>`, parent chain intact, re-publish gives the same sha |
| Interrupt | `[stub:hang]` turn 1, then turn 2 with `interrupt` -> turn 1 `interrupted`, turn 2 `succeeded` |
| Terminal | Viewer stdin not echoed. A second controller gets 4409. A takeover gets 4410 for the first. A reused ticket gets 4401. Audit rows exist. `echo x > HUMAN.md` then close -> final commit contains `HUMAN.md` |
| Idle, deadline, queue timeout, cancel, retry | `idle_timeout_s: 30` -> `succeeded (closed: idle)`. `[stub:hang]` batch -> `timed_out`. `max_concurrent: 1` with 2 tasks and a 10 s queue timeout -> `timed_out`. Cancel mid-turn -> `cancelled`, no new commit. `[stub:infra-once]` -> attempt 2 resumes from head |
| Crash-safe reconciler | Existing kill test, plus faults `after_start_runner` and kill-runner-process (probe path) |
| execd unreachable | check-isolation: from dispatch-api and from another sandbox, TCP to sandbox `podIP:44772` and `:5758` fails. The positive control (the server proxy) succeeds |
| No keys where they must not be | check-isolation: dispatch-api pod cannot reach opensandbox-server and has no key mount. `kubectl get batchsandbox -o yaml` contains no grant. The runner env (via execd `env`) has no provider or OpenSandbox key |
| Kiro containment | check-isolation: a vendor-pool probe reaches only egress-proxy, and the proxy refuses a non-allowlisted CONNECT. Gateway unit tests cover `vendor_key_allowed` and `route_allowed`. No real Kiro run |
| Agents | Unit: argv, env and parse golden tests per adapter. Image build runs `claude --version`, `codex --version`, `copilot --version` and `kiro-cli --version` |

## Synthesis decision

*Filled in by arena.*

## Tradeoffs accepted

- We accept losing Kueue's fair sharing and preemption in exchange for one backend and one lifecycle. `admit()` gives FIFO per-tenant quotas, and nothing more.
- We accept that a duplicate pool pod can exist for about one tick after a lost create response, in exchange for a dedup with no timing assumption.
- We accept a 60 s detection time for a runner that crashed without reporting, in exchange for no per-tick execd calls. Graceful failures report at once.
- We accept that a retried attempt starts the agent cold (briefs instead of the native session), in exchange for sandboxes that hold no state worth saving.
- We accept one commit per turn on `aidlc/<task_id>`, force-pushed by the publisher, in exchange for the branch always matching the last checkpoint.
- We accept an extra Deployment (dispatch-attach) in exchange for the OpenSandbox key staying out of the process sandboxes can reach.
- We accept that idle interactive sessions count against the tenant quota and keep the gateway up. They hold a sandbox, so they should.
- We accept Kiro's key inside its sandbox, opt-in and egress-allowlisted, rather than not offering Kiro.
- We accept CLIs for every agent (the Claude Agent SDK goes) in exchange for one driver, one parser contract, and resume that works the same way everywhere.

## Alternatives considered

- **Push turns: the reconciler execs each turn through execd.** Rejected. Every turn gains a create-twice window: a crash after `POST /command`, before recording, runs the turn twice. It puts the reconciler and the OpenSandbox server on the hot path of every follow-up, and it ties the runner to execd. Pull makes assignment a primary-key row.
- **Long-lived agent processes fed over stdin or ACP.** Rejected. Only Claude has a plain stdin channel, and ACP differs per vendor. Per-turn `--resume` is uniform across all four and survives a runner restart.
- **Keep the Job backend for batch, use OpenSandbox for interactive.** Rejected. Two observation paths, and every interactive feature gated by backend. Kueue cannot gate pool claims anyway. It is revivable later behind the narrowed seam, because the runner pulls its work.
- **Dedup by intent row plus a quiet period before re-creating.** Rejected. It is still timing-based against an informer-cached list. The set-once bind plus grant-after-bind is race-free.
- **A reverse terminal tunnel from the runner to dispatch-api.** It would keep the OpenSandbox key in the reconciler alone. Rejected: the byte streams need replica affinity, and it rebuilds execd's replay, viewer mode and lock.
- **dispatch-api relays terminals itself.** Rejected. It puts an unscoped exec-anything key in the process that every sandbox can reach.
- **A separate `session` table above attempts.** Rejected. The task already is the session the user sees, and the attempt already is the sandbox incarnation. Adding turns is the only new noun, which keeps the diff and the ingest paths stable.
- **Kiro through TLS interception (Credential Vault).** Rejected. It needs the egress sidecar, which 1.1.1 rejects with gVisor and with pool mode.

## Open questions and risks

- Should a human be allowed to type in the terminal while a turn is running? This design allows it and warns in the UI. The alternative is to refuse the controller lease while the phase is `working`.
- Can a closed session be reopened? Today that is a new task with `base_ref: aidlc/<old_task_id>`. Is that enough for the product?
- The OpenSandbox server is single-active and its API is 0.1.0. With it down, nothing starts or attaches, but nothing is wrongly failed either (`BackendUnavailable`). Is that availability acceptable for the PoC's successor?
- Does execd log command `envs`? If it does, the grant shows up in sandbox logs. It needs checking before relying on it. The fallback is uploading the grant to a 0400 file through execd `/files/upload`.
- Does a Pool with `poolMin: 0, bufferMin: 0` (the Kiro pool) grow on demand? Not measured. The fallback is `poolMin: 1`.
- In production, should OpenSandbox's ingress gateway with `secureAccess` per-sandbox tokens replace the server proxy? dispatch-attach would then hold no global key. Not spiked.
- Codex and Kiro have no native turn or budget caps. Is the gateway's budget metering against `grant.max_budget_usd` needed before they ship? Kiro's spend never passes the gateway at all.
- The chart's pod labels for opensandbox-server and opensandbox-controller need checking before the NetworkPolicies are applied.

## Next implementation step

Write `domain.decide`, `strays`, `admit`, `publish_queue` and `directive_for` with table and property tests (random crash histories, duplicates injected into `sandboxes`), before any OpenSandbox code.
