# Candidate A: KEDA dispatch. The queue rings the bell, the ledger keeps the books.

## Problem

The AIDLC app reaches Construction step 3.5 (Code Generation) and has to start one coding agent per Unit, often several at once. Each agent runs in an isolated Kubernetes sandbox against a git repo and returns a patch and a summary. The app needs per-task status, live progress, cancellation, and timeouts. The user fixed Kubernetes plus KEDA, a Python API, and a kind PoC (2 worker nodes labelled `sandbox.aidlc.io/pool=agents`, KEDA 2.21.0, kindnet NetworkPolicy, no `/dev/kvm`, kernel 5.15). There is no API key on the dev machine, so the runner needs a deterministic stub mode, and the real Claude mode has to switch on through a Secret.

This candidate makes **KEDA the dispatcher**. The API persists the run and puts one ticket per task on a Redis stream. A KEDA `ScaledJob` turns the stream's backlog into Jobs, and each pod claims exactly one task. Research 02 lists why this is the weak shape: KEDA names the Jobs, the message is consumed before the pod knows anything, and cancel, status, and dedup all go through an indirection. The design below meets each of those problems with one rule: **Postgres is the only authority on tasks. The Redis ticket is a disposable wake-up signal, and the Job is a disposable worker. The worker learns its task only at claim time, from the API.**

## Usage (caller's view)

### HTTP, as the AIDLC app calls it

```http
POST /v1/runs
Authorization: Bearer <oidc>
Idempotency-Key: construction:261025-checkout:gen-3

{
  "labels": {"intent": "261025-checkout"},
  "tasks": [
    {"key": "orders",
     "repo": {"url": "git://git-daemon.aidlc-system.svc/sample.git", "base_ref": "main"},
     "instruction": "Implement Unit 'orders' per functional-spec.md; make tests pass.",
     "context_files": ["aidlc/spaces/default/intents/261025-checkout/construction/orders/functional-design/functional-spec.md"],
     "concurrency_key": "unit:261025-checkout/orders",
     "agent": {"kind": "stub"},
     "limits": {"timeout_s": 900}},
    {"key": "payments", "repo": {...}, "instruction": "...", "concurrency_key": "unit:261025-checkout/payments"}
  ]
}

201 Created                                  (200 with the same body on replay)
{"run_id": "run_01JB...", "state": "running", "created_at": "...",
 "events_url": "/v1/runs/run_01JB.../events",
 "tasks": [{"task_id": "tsk_01JB...A", "key": "orders",   "state": "queued", "attempt": 0, ...},
           {"task_id": "tsk_01JB...B", "key": "payments", "state": "queued", "attempt": 0, ...}]}
```

| Call | Returns |
|---|---|
| `GET /v1/runs/{run_id}` | `RunView`. Run state is derived from task states: `running`, `succeeded`, `partial`, `failed`, `cancelled`. |
| `GET /v1/tasks/{task_id}` | `TaskView`: `state` ∈ `queued, starting, running, succeeded, failed, timed_out, cancelled`, plus `attempt` and, once terminal, `outcome {cause, summary, patch, usage}`. |
| `GET /v1/runs/{run_id}/events` (or `/v1/tasks/{id}/events`) | SSE. `id:` is a global event id, and `Last-Event-ID` resumes. Event kinds: `task.state`, `task.progress`, `task.log`, then `run.done`. |
| `POST /v1/tasks/{task_id}/cancel`, `POST /v1/runs/{run_id}/cancel` | 202 + view. Idempotent. A queued task becomes `cancelled` synchronously. A running task becomes `cancelled` in the ledger synchronously, and its pod is torn down within seconds. |
| `GET /v1/tasks/{task_id}/artifacts/patch` | `text/x-diff`, which the app (or the publisher) applies to the branch `aidlc/<intent>/<key>`. |

Errors: 400 for a missing `Idempotency-Key`. 422 for the same key with a different body. 409 `concurrency_key busy` (the body holds the live task id). 422 for an unknown profile, a timeout above the profile maximum, or `agent.kind=claude` when the gateway has no key.

```
id: 1042
event: task.state
data: {"task_id":"tsk_01JB...A","attempt":1,"state":"running","prev":"starting"}

id: 1047
event: task.progress
data: {"task_id":"tsk_01JB...A","attempt":1,"type":"agent.tool_use","data":{"tool":"Bash","input_summary":"npm test"}}
```

### Call sites in the AIDLC app (Python)

```python
# 1. Construction 3.5 fan-out: one task per Unit with no unmet dependency edge.
run = await dispatch.create_run(
    idempotency_key=f"construction:{intent.id}:gen-{intent.generation}",
    tasks=[TaskInput(key=u.slug, repo=intent.repo, instruction=u.codegen_instruction(),
                     context_files=u.artifact_paths(), concurrency_key=f"unit:{intent.id}/{u.slug}")
           for u in ready_units],
)

# 2. Drive the UI and the approval gate from one resumable stream.
async for ev in dispatch.run_events(run.run_id, last_event_id=checkpoint.get(run.run_id)):
    ui.push(ev); checkpoint.save(run.run_id, ev.id)
    if ev.kind == "task.state" and ev.data["state"] in TERMINAL:
        gate.offer_for_review(await dispatch.get_task(ev.task_id))   # summary + patch link

# 3. A human rejects the direction mid-flight.
await dispatch.cancel_task(task_id)    # safe to repeat; returns the current view
```

### What the sandbox sees (internal contract, the same for every backend)

```
init container:  POST /internal/v1/claims   Bearer <projected SA token>  -> ClaimGrant{task, attempt, lease, deadline_at, spec} | NoWork
main container:  POST /internal/v1/attempt/events     Bearer <lease>   (batched, seq-numbered, heartbeat every 15 s)
                 PUT  /internal/v1/attempt/artifacts/patch
                 POST /internal/v1/attempt/result
                 any 401 => the attempt is no longer current; stop and exit
```

## Shape

### Components

```mermaid
flowchart LR
  APP[AIDLC app] -- "POST /v1/runs · SSE · cancel" --> API

  subgraph SYS["ns aidlc-system"]
    API["dispatch-api (FastAPI)<br/>:8080 public · :8081 internal<br/>Dispatcher · Ledger · Reconciler"]
    PG[("Postgres<br/>runs · tasks · attempts<br/>events · artifacts")]
    RS[("Redis Streams<br/>tickets:&lt;profile&gt;<br/>group claimers")]
    GW["llm-gateway<br/>only holder of the Anthropic key"]
    GIT["git-daemon (PoC repo source)"]
  end

  subgraph KEDA["ns keda"]
    KO["KEDA operator<br/>redis-streams lagCount"]
  end

  subgraph SBX["ns aidlc-sandboxes · PSS restricted · default-deny egress · no Secrets"]
    SJ["ScaledJob agent-standard<br/>(rendered from profiles.yaml)"]
    POD["Job → Pod<br/>init: claim · main: agent-runner"]
  end

  API -- "tx: run + tasks + events" --> PG
  API -- "XADD ticket / XREADGROUP+XACK on the pod's behalf" --> RS
  KO -- "poll lag every 5 s" --> RS
  KO -- "creates Jobs (only creator)" --> POD
  SJ -.template.-> KO
  POD -- "claim (projected SA token)<br/>events · patch · result (lease)" --> API
  POD -- "LLM calls, lease as api key" --> GW
  GW -- "introspect lease" --> API
  POD -- "git clone (read only)" --> GIT
  API -- "TokenReview · watch Jobs · delete Job" --> K8S[kube-apiserver]
```

### Where state lives and who owns it

| State | Store | Sole writer | Others |
|---|---|---|---|
| Run, Task (state, spec, outcome), Attempt (workload, lease hash, deadline, last_seen), Event, Artifact, idempotency keys | Postgres | `Ledger.apply` (task transitions), `Ledger.ingest` / `put_artifact` (runner data) | HTTP reads; the reconciler reads |
| Tickets: `tickets:<profile>` stream + `tickets:<profile>:index` hash | Redis | `KedaJobBackend` (in dispatch-api) | KEDA reads the lag only |
| Sandbox Jobs and pods | etcd | KEDA creates; `KedaJobBackend.terminate` deletes | The reconciler watches |
| Workspace, clone, agent scratch | pod emptyDir | the pod | lost on exit by design |
| Live fan-out | Postgres `NOTIFY` | `Ledger` | SSE handlers `LISTEN` |

Three rules keep this free of split ownership:

1. **Tickets are derived from tasks.** A `queued` task must have one live ticket (invariant I1), and the reconciler re-derives tickets from the ledger every 10 s. Redis therefore runs without durability, and a Redis wipe costs one sweep of latency.
2. **The Job→task mapping exists in one place: the `attempts` row**, written at claim time (`workload_name`, `workload_uid`, both UNIQUE). No code reads labels off Jobs to find tasks.
3. **Leases are derived, not stored as a flag.** A lease authenticates iff its hash belongs to the task's *current* attempt and the task is active. Every terminal or requeue transition revokes the old lease with no extra write.

### The task lifecycle is one pure function

`lifecycle.decide(snapshot, signal, now, policy) -> Decision | None` holds every rule (`sketch/dispatch/lifecycle.py`). The snapshot is a discriminated union, `Queued | Active | Terminal`, so a queued task has no attempt and a terminal task has an outcome, by type. Every actor turns what it observed into a past-tense signal: `CancelRequested`, `Claimed`, `RunnerStarted`, `ResultPosted`, `WorkloadExited`, `LeaseStale`, `DeadlinePassed`, `QueueTtlPassed`. `Ledger.apply` runs `decide` under `SELECT … FOR UPDATE` and commits the next snapshot, a `task.state` event, and a NOTIFY in one transaction. `None` means a no-op. That single return value is what makes duplicates, late arrivals, zombie attempts (fencing on `attempt`), and anything arriving after a terminal state harmless. Effects (`EnsureStarted`, `Terminate`) run after commit and are idempotent. They can also be re-derived from state, so a crash between commit and effect only delays convergence. Per make-operations-idempotent and encode-lessons-in-structure.

```
queued ──claim──► starting ──runner.started──► running ──result──► succeeded | failed | timed_out
  │                  │                            │
  │                  └──────── pod lost / lease stale ─┴──► queued (attempt+1)  [if attempts left]
  │                                                    └──► failed(infra_lost)  [otherwise]
  ├──cancel──► cancelled ◄──cancel── (starting | running)  + delete Job
  └──queue TTL──► timed_out(queue_ttl)        deadline (runner, API sweep, or Job backstop) ──► timed_out
```

### How one task maps to one sandbox

```mermaid
sequenceDiagram
  participant App as AIDLC app
  participant API as dispatch-api
  participant PG as Postgres
  participant R as Redis stream
  participant K as KEDA
  participant P as Pod (init: claim)
  App->>API: POST /v1/runs (Idempotency-Key)
  API->>PG: tx: run, tasks(queued), events
  API->>R: XADD tickets:standard {task, attempt=1}
  K->>R: lag = 1 (poll, 5 s)
  K->>P: create Job (pending until pod Initialized)
  P->>API: POST /internal/v1/claims (projected SA token)
  API->>API: TokenReview → pod → Job → ScaledJob label → profile
  API->>R: XREADGROUP claimers <pod-uid> COUNT 1
  API->>PG: apply(Claimed{attempt=1, job, pod uid, lease hash})
  API->>R: XACK
  API-->>P: ClaimGrant{task, attempt, lease, deadline_at, spec}
  Note over P: init container exits → pod Initialized → KEDA counts it as running
```

The claim is a server-side operation, and the pod never touches Redis. That choice carries most of the design:

- **Identity is unforgeable and needs no RBAC.** The pod presents a projected ServiceAccount token (audience `dispatch.aidlc.io`, 10 min). The token is mounted *only* into the claim init container, and its SA has zero bindings. The API runs a TokenReview, reads the bound pod name and uid from the token, fetches the pod, follows its owner Job, and reads the Job's `scaledjob.keda.sh/name` label to get the **profile**. A pod cannot ask for another lane.
- **Dead tickets are skipped server-side.** If the popped ticket belongs to a cancelled or already-claimed task, `decide` returns `None`. The API acks the ticket and pops the next one (at most 10 pops). A cancelled-while-queued task therefore doesn't cost a pod.
- **The claim is idempotent per pod.** A retried claim from the same pod uid replays the same attempt with a rotated lease (`grant_for_workload`).
- **The pod spec is static and admission-checked once.** No task data reaches a pod spec, and the API has **no create permission on pods or Jobs**. A bug in the API cannot launch an arbitrary pod. Task data reaches the sandbox only through the claim response.

### What KEDA scales, and the strategy

KEDA scales **sandbox Jobs per profile, from 0 to `max_concurrency`**, on the redis-streams scaler in `lagCount` mode. Lag is the number of tickets not yet delivered to the `claimers` group, which means tasks waiting for a pod. KEDA is the only creator of sandbox workloads. That gives scale-to-zero, a hard per-lane concurrency cap, and a pod spec that no request can change.

- **`scalingStrategy: accurate`.** Lag excludes in-flight work, because popped tickets leave the lag. The `default` strategy assumes the queue length includes running work and subtracts running Jobs again, so it under-scales. `eager` targets consumers that take many messages each. `accurate` computes `lag − pendingJobs`, capped at `max − running`, which is the correct formula for one message per Job.
- **`pendingPodConditions: ["Initialized"]`.** A Job counts as pending until its claim init container finishes, which is exactly "launched but has not taken a ticket yet". `accurate` subtracts these from lag, so a burst does not double-create while images pull. During the brief window after the pop and before the `Initialized` flip, the count is one low, so KEDA under-scales for one poll and never over-scales. When it does over-create (races, dead tickets), the extra pod gets `NoWork` and exits 0 in about a second.
- **`rollout.strategy: gradual`.** Re-applying the ScaledJob must not kill running agents. The default rollout deletes the Jobs it owns.
- **`backoffLimit: 0`.** Kubernetes must never retry the pod, because a retried pod would claim a *different* ticket. Retries are ledger attempts.
- `pollingInterval: 5` sets the cold-start floor (see Tradeoffs). `successfulJobsHistoryLimit: 5` and `failedJobsHistoryLimit: 20` keep etcd small. The reconciler doesn't need finished Jobs to persist.

### Dedup, layer by layer

| Duplicate | Stopped by |
|---|---|
| AIDLC retries `POST /v1/runs` | `idempotency_keys (tenant, key)` plus a request hash. Replay → 200 with the same run; different body → 422. |
| Two runs code the same Unit | Partial unique index on `(tenant, concurrency_key)` over non-terminal tasks → 409 with the live task id. |
| Two tickets for one task (repair raced a slow claim, or the API crashed between XADD and HSET) | `decide(Queued, Claimed(a))` wins only for `a == next_attempt`, under a row lock. The loser is `None`, the ticket is acked, and the pod takes the next one or exits. |
| Init container retries the claim | `grant_for_workload(pod uid)` replays the attempt. `attempts.workload_uid` is UNIQUE. |
| Runner retries an event batch | `UNIQUE (task_id, attempt, runner_seq)`. |
| Runner retries the result, or a zombie attempt posts | The task is already terminal → `None`; a non-current attempt's lease → 401. |

### Status and logs back to the API

The runner is the source of rich status, and the Job watch is only the source of liveness and death (research 02: "status from watches alone loses semantics").

- The runner posts batched NDJSON-envelope events (research 04's runner contract) with per-attempt `seq`, and sends a heartbeat every 15 s. `runner.started` drives `starting → running`. Every post bumps `attempts.last_seen_at`.
- The ledger appends them to `events` and NOTIFYs. SSE handlers page `events_after(id)` and then wait on LISTEN. NOTIFY only signals that something changed, and the table is the record, so a lost notification costs at most the 15 s keepalive.
- The reconciler watches Jobs labelled `scaledjob.keda.sh/name` and maps each to its attempt through `attempts.workload_name`. Job `Failed`, `DeadlineExceeded`, or a vanished Job without a result becomes `WorkloadExited`. Jobs with no attempt row (idle exits) are ignored.
- Raw stdout stays in `kubectl logs` for the PoC. The runner forwards bounded `log` lines (≤ 64 KiB per batch) and uploads the full transcript as an artifact at the end. In prod, a node collector ships stdout to Loki.

### Cancellation

| Task is | What happens |
|---|---|
| `queued` | Synchronous `queued → cancelled`. Its ticket stays in Redis and is skipped at claim (never `XDEL`; see Risks). If KEDA already launched a pod for that lag, the pod takes the next live ticket or exits with `NoWork`. |
| `starting` / `running` | Synchronous `→ cancelled` in the ledger, which kills the lease, then `Terminate` → `DELETE Job (Background)`. The pod gets SIGTERM and has 30 s of grace. The runner stops the agent and exits; any post it attempts gets 401. If the delete call fails, the reconciler's I2 (live workload with no active attempt → terminate) retries every 30 s. |
| terminal | No-op; returns the current view. |

Cancellation is the same ledger transition in every state, and the k8s teardown always follows from state. The race where a cancel and a claim hit the same queued task resolves under the row lock: whichever commits first wins, and the other gets `None`.

### Timeouts

Three layers, one transition, and the first to fire wins. The later ones are no-ops.

1. **Runner (soft):** stops the agent at `deadline_at − 20 s`, uploads the partial patch, and posts `status=timed_out`. The app still gets the work done so far.
2. **API sweep (authoritative):** `now > deadline_at + 30 s` on an active attempt → `DeadlinePassed` → `timed_out` + delete the Job. `deadline_at = claimed_at + limits.timeout_s`, so queue time is not charged. Queue time is bounded separately by `profile.queue_ttl_s` → `timed_out(queue_ttl)`.
3. **Job `activeDeadlineSeconds` (backstop):** `profile.max_timeout_s + claim_slack_s`. It fires even if the API is down, and the watch reports `DeadlineExceeded`. It is per profile, because KEDA builds the Job before the task is known. That is why `limits.timeout_s ≤ profile.max_timeout_s` is validated at POST.

### Crash and redelivery

| Failure | Detected by | Convergence |
|---|---|---|
| Pod dies before claiming | nothing needed | Ticket never left lag; KEDA starts another Job next poll |
| API crashes after XREADGROUP, before the ledger commit | ticket idle in PEL > 30 s while task still `queued` | `ensure_started` (I1) acks the stuck entry and XADDs a fresh ticket |
| API crashes after commit, before XACK | PEL entry for a non-queued task | Sweep acks it; the attempt proceeds |
| Claim response lost | init container retries | Same pod uid → same attempt, rotated lease |
| Pod OOMKilled / evicted / node lost mid-run | Job `Failed` via watch (I6), or lease stale > 90 s (I3) | Attempt < 2 → `queued(attempt+1)`, new ticket, old Job deleted; else `failed(infra_lost)` |
| Runner hangs (no heartbeat, no exit) | lease stale (I3) | Same as above; the hung Job is deleted |
| Agent reports failure / hits caps | result | Terminal `failed(agent_error | agent_capped)`. **Not retried**: re-running a model on the same input is the app's decision |
| Zombie attempt (partitioned, then comes back) | its lease no longer authorizes | Every post → 401 → it exits; it holds no git credential, so it cannot publish anything |
| Redis loses all data | I1 sweep: queued tasks with no live ticket | Tickets rebuilt from the ledger within 10 s |
| dispatch-api down | n/a | Claims retry for 120 s, then the pod exits 1. Lag remains, so KEDA keeps at most `max_concurrency` pods churning. Running agents keep working and buffer events. |

### How output leaves the sandbox

Only as HTTP uploads to the API with the lease: `PUT …/artifacts/patch` (`git diff --binary <base_sha>`, ≤ 10 MiB, sha256), an optional transcript, then `POST …/result` that references the patch sha. The pod holds **no git write credential** and pushes nothing (`Bash(git push *)` is disallowed for the agent as well). Publishing (push `aidlc/<intent>/<key>`, open a draft PR) is an API-side step that runs after `succeeded`, with a GitHub App token that never enters the sandbox namespace. In the PoC the patch is a `bytea` row. In prod the claim grant carries a presigned S3 PUT URL instead.

### Isolation layers: PoC vs prod

| Layer | PoC on kind | Prod |
|---|---|---|
| Runtime | runc. gVisor as stretch unit U9 (`runtime_class: gvisor` on a profile; arm64 `runsc` mounted into kind nodes) | gVisor required (ValidatingAdmissionPolicy rejects sandbox pods without it); Kata lane on KVM nodes for Docker-in-sandbox |
| Pod security | PSS `restricted` enforced on the namespace; non-root 1000, drop ALL, RuntimeDefault seccomp, read-only root, emptyDir workspace with size limits, CPU/mem/ephemeral limits | Same, plus `hostUsers: false` (needs kernel ≥ 6.3; Docker Desktop's 5.15 can't do it, so it's a profile flag), kubelet `podPidsLimit` |
| K8s API | No automounted token; the projected audience-scoped token is only in the init container; SA has zero RBAC; the API itself cannot create pods | Same |
| Network | kindnet NetworkPolicy: no ingress; egress only to DNS, dispatch-api :8081, llm-gateway, git-daemon | Egress proxy with an FQDN allowlist (registries, git host) replaces direct git; Cilium `toFQDNs` optional |
| Credentials | Sandbox namespace holds no Secrets (Redis auth lives in `keda` via ClusterTriggerAuthentication). LLM key only in llm-gateway; the pod holds a per-attempt lease | Same, plus GitHub App installation tokens only in the publisher, Bedrock via IRSA on the gateway |
| Nodes | `nodeSelector sandbox.aidlc.io/pool=agents` | Dedicated tainted, autoscaled pool (Karpenter); tolerations rendered from the profile |
| In-agent | `setting_sources=[]` (bare: ignores the repo's hooks and `.mcp.json`), `dontAsk` + allow/deny tool lists, turn and budget caps | Same |

What kind **cannot** prove: VM-grade isolation (no KVM), user namespaces (kernel 5.15), FQDN egress (kindnet is L3/L4 only), realistic cold-start latency.

### Secrets and egress, the short version

The Anthropic key lives in `Secret/anthropic-credentials`, mounted only into `llm-gateway` (`optional: true`). With no Secret, the gateway's `/healthz` reports `claude=false`, the API rejects `agent.kind=claude` with 422, and the stub path is the only one. That is the "real mode enabled by a Secret" switch. The runner sets `ANTHROPIC_BASE_URL=<gateway>` and `ANTHROPIC_API_KEY=<lease>`. The gateway introspects the lease at `/internal/v1/lease` (cached 30 s), checks the model allowlist and budget, and swaps in the real key. A leaked lease is worth one attempt's remaining LLM budget and dies at the attempt's terminal transition.

### The provider seam

`SandboxBackend` (`sketch/dispatch/backend.py`) is the whole seam: `ensure_started`, `admit`, `terminate`, `observe`. The ledger, the lifecycle, the HTTP layer, and the runner contract do not change when a backend changes.

| | `KedaJobBackend` (PoC) | `E2BBackend` / `AgentCoreBackend` (later) |
|---|---|---|
| `ensure_started` | live ticket on the profile stream | create a sandbox for (task, attempt) if absent; env `TASK_HINT` + HMAC launch token |
| `admit` | TokenReview → pod → Job → profile; offers = popped tickets | verify launch token; offers = the one hinted task |
| `terminate` | delete Job | kill sandbox |
| `observe` | Job watch + relist | poll sandbox list |

The same runner image runs everywhere, because claim, events, artifacts, and result are plain HTTP with a lease. A managed backend would need network reachability to `:8081` (a public ingress with mTLS, or a tunnel). That's the only new infrastructure.

### Module map and interface depth

```
sketch/dispatch/domain.py        wire + ledger types (one home for the contract)
sketch/dispatch/lifecycle.py     decide(): all lifecycle rules, pure
sketch/dispatch/ledger.py        Postgres; only writer; apply = lock → decide → commit
sketch/dispatch/service.py       Dispatcher: writes = ledger.apply then effects; claim loop
sketch/dispatch/backend.py       SandboxBackend protocol (the seam)
sketch/dispatch/keda_backend.py  tickets, TokenReview admit, Job watch, delete
sketch/dispatch/reconciler.py    invariants I1–I6; owns no state
sketch/dispatch/http.py          two FastAPI apps (:8080 public, :8081 internal)
sketch/runner/agent_runner.py    claim / run; StubAdapter, ClaudeAdapter
sketch/schema.sql · sketch/profiles.yaml · sketch/deploy/render_profiles.py · sketch/k8s/*.yaml
```

The public surface is 7 endpoints and the runner surface is 4. Behind them sit idempotent fan-out, ticket repair, identity binding, fencing, three-layer timeouts, and requeue-on-infra-loss. Callers never coordinate two calls for one operation. Any write path is at most three files deep: `http → service → ledger/lifecycle` or `→ keda_backend`. Reads skip the service, because a pass-through would add nothing.

## Synthesis decision

*Filled in by arena.*

## Tradeoffs accepted

- **We accept a cold-start floor of `pollingInterval` (5 s) plus pod start in exchange for KEDA being the only workload creator.** ScaledJob has no push activation. Median time from POST to `starting` on kind is about 5–10 s, and higher on an image-pull miss. Warm pools (agent-sandbox `SandboxWarmPool`) do not compose with this shape; see Open questions.
- **We accept per-profile pod specs instead of per-task ones.** CPU, memory, runtime class, and the hard deadline are fixed per lane, because KEDA builds the Job before the task is known. Variety means more lanes, and each lane is a stream plus a ScaledJob, rendered from `profiles.yaml` so the two can't drift. A request needing a bespoke spec has no path.
- **We accept roughly 300 lines of queue-repair and claim logic the "API creates the Job" shape would not need** (ticket index, PEL repair, trim, server-side claim, TokenReview binding) in exchange for an API that holds no pod-create permission and a dispatch path that scales to zero by itself. That is the honest cost of this shape.
- **We accept the API on the critical path of every start.** If dispatch-api is down, nothing starts. Running agents continue, and up to `max_concurrency` pods churn on claim retries.
- **We accept occasional idle pods** (KEDA races, duplicate tickets). Each costs about a second of a pod and an exit-0 Job in history. The alternative, exact accounting, would need a lock shared with KEDA, which doesn't exist.
- **We accept FIFO per lane with no per-tenant fairness.** Kueue cannot help, because a KEDA Job carries no tenant until after it is admitted and claims. Fair share would need either a lane per tenant or demand tickets (see Alternatives).
- **We accept that retries are ledger attempts, never Kubernetes pod retries** (`backoffLimit: 0`). Only infra losses are retried, at most once by default. Agent failures and timeouts are terminal.
- **We accept Redis without durability.** That's deliberate, not an oversight: tickets are a projection of the ledger, and invariant I1 rebuilds them.
- **We accept that the agent process can read its own lease.** The lease's blast radius is its own attempt: post its own events and result, and spend its own remaining budget. Splitting runner and agent into separate containers would need a cross-container handoff that native sidecars make fragile at exit.

## Alternatives considered

- **Pods read Redis directly (XREADGROUP in the pod, then claim in the DB).** This is the textbook KEDA consumer. It lost because it puts Redis credentials and Redis egress in the sandbox and splits the claim between two stores the pod coordinates. A dead ticket would also cost a whole pod. Server-side claim hides all of that behind one call.
- **Redis list (LPUSH / LMOVE to a processing list) with the `listLength` scaler.** It works with `accurate` too. It lost because list entries aren't addressable: "does task X still have a live ticket?" becomes an `LPOS` scan, and the stuck-claim window has no PEL, so the API would need its own processing-list reaper. Streams make I1 a point lookup.
- **NATS JetStream.** Its strongest features (msg-id dedup window, ack-wait redelivery, max-deliver) duplicate what the ledger already owns. Its KEDA scaler is community-maintained and reads the monitoring port (8222). That's more infrastructure for redundant guarantees.
- **Demand tickets, where the queue is a counter and the API picks the task at claim with `SELECT … FOR UPDATE SKIP LOCKED`.** This is the most interesting alternative. It gives fairness, priorities, and per-tenant quotas at claim time for free. It lost for the PoC because repair becomes count-based ("lag + pending pods ≈ claimable tasks"), which is fuzzy, while the per-task invariant ("each queued task has one live ticket") can be checked crisply. Since the claim is already server-side, switching later changes only `KedaJobBackend.ensure_started` and `offers`. Nothing above the seam moves.
- **Cooperative cancel (the runner polls, or event-post responses carry `cancel: true`) instead of Job deletion.** It lost as the primary mechanism because a hung runner never polls. The 401 on a dead lease gives the cooperative benefit anyway, without a second protocol.

## Open questions and risks

- Is the 5–10 s cold start acceptable for the AIDLC review loop? If it isn't, should we spend effort on KEDA's external-push scaler (gRPC `external-push`) to cut the polling floor, or accept that this shape cannot use warm pools?
- Should agent failures (`agent_error`) ever auto-retry, or is a retry always a human or app decision at the 3.5 approval gate? The sketch says never.
- Does the AIDLC app need per-tenant fairness in v1? If it does, does that tip us toward demand tickets now?
- **Risk: lag validity.** `XDEL` of an undelivered entry makes the group's `lag` NULL. We never `XDEL`, and we trim only below `min(oldest PEL, last-delivered-id)`. How KEDA 2.21 treats a NULL lag is unverified; U2 should probe it deliberately.
- **Risk: `pendingPodConditions: ["Initialized"]`** is a valid pod condition, but its interplay with `accurate` in 2.21 (the v2.19 pending-job fix) has to be observed in U3: burst 8 tasks at `max=4` and count Jobs.
- **Risk: TokenReview pod claims.** Bound tokens carry `authentication.kubernetes.io/pod-name` and `pod-uid` in `user.extra` on current Kubernetes. Verify on kind 1.36 in U3 before relying on it.
- Where do artifacts live in prod (per-tenant bucket, retention), and does the publisher push branches or only open PRs from patches?
- Who owns the `concurrency_key` namespace: the app (free-form) or the platform (derived from intent and Unit)?

## PoC build plan (each unit ends in a check runnable on kind)

| # | Unit | Check |
|---|---|---|
| U0 | Namespaces, PSS, Postgres, Redis, git-daemon with a seeded `sample.git`, Secrets (`redis-auth` in `aidlc-system` and `keda`, `postgres-auth`) | `kubectl -n aidlc-system rollout status deploy/redis sts/postgres deploy/git-daemon`; `kubectl run -n aidlc-sandboxes probe --image=busybox --privileged` is **rejected** by PSS |
| U1 | `domain.py`, `lifecycle.decide`, `schema.sql`; table tests for every row of the transition table and each crash-matrix row | `pytest tests/test_lifecycle.py`: zero cluster dependencies, all races are deterministic |
| U2 | Ledger + `POST/GET /v1/runs` + `KedaJobBackend.bootstrap/ensure_started` | `curl -XPOST :8080/v1/runs` with 3 tasks → `redis-cli XINFO GROUPS tickets:standard` shows `lag=3`. Replay with the same key → 200, same `run_id`, lag still 3. Different body → 422. `FLUSHALL` Redis → within 10 s lag is 3 again (I1). |
| U3 | Runner image (stub), claim endpoint with TokenReview, ScaledJob `agent-standard` rendered from `profiles.yaml` | POST 3 stub tasks → 3 Jobs within ~10 s. `SELECT count(*), count(DISTINCT workload_uid) FROM attempts` = 3, 3; all tasks `succeeded`; `GET …/artifacts/patch` returns a diff. Burst 8 tasks at `max=4` → never more than 4 active Jobs, all 8 succeed, `attempts` = 8. |
| U4 | Runner events + SSE | `curl -N :8080/v1/runs/<id>/events` shows `queued → starting → running → succeeded` plus progress. Reconnect with `Last-Event-ID: <n>` resumes with no gaps or dups. |
| U5 | Cancel | `max=1`, 2 tasks with `stub: slow, stub_sleep_s: 120`. Cancel the queued one → `cancelled` immediately, and it never gets an `attempts` row. Cancel the running one → its Job is gone within 5 s (`kubectl get jobs -n aidlc-sandboxes`), state `cancelled`, and the runner's next post gets 401 in the API log. |
| U6 | Timeouts, crash, redelivery | `slow` 600 s with `timeout_s: 60` → `timed_out` with a partial patch. `stub: crash` → attempt 1 lost, attempt 2 `succeeded` (still crashing on attempt 2 → `failed(infra_lost)`). `stub: hang` → lease stale at ~90 s → requeued. Fault flag `DISPATCH_FAULT=crash_after_pop` → ticket re-issued within 40 s, task completes once. |
| U7 | Isolation checks | From a stub task with `instruction: "probe"`: TCP to `redis:6379`, `postgres:5432`, `1.1.1.1:443`, and `dispatch-api:8080` all **fail**; `:8081` works. `kubectl auth can-i --as=system:serviceaccount:aidlc-sandboxes:sandbox-runner list pods -n aidlc-sandboxes` → `no`. `kubectl get secrets -n aidlc-sandboxes` → none. The main container has no `/var/run/secrets/dispatch`. |
| U8 | llm-gateway + ClaudeAdapter | Without `anthropic-credentials`: `agent.kind=claude` → 422. With it (on a machine that has a key): one real task → `succeeded` with `usage.cost_usd_estimate > 0`, and `kubectl exec` env in the pod shows no `sk-ant` value. |
| U9 (stretch) | gVisor lane: runsc in kind nodes, RuntimeClass `gvisor`, profile `standard-gvisor` | A pod in that lane prints gVisor's `dmesg` banner; U3's checks pass on the gVisor lane |
| U10 (stretch) | Publisher: apply the patch, push `aidlc/<intent>/<key>` to git-daemon (receive-pack enabled for the publisher only) | `git ls-remote` shows the branch at the expected sha |

U0–U7 is the one-day core. U8 depends on a key, and U9–U10 are stretch.

## Next implementation step

Write `lifecycle.decide` with its table tests (U1), because every other module in this design leans on its no-op semantics being right.
