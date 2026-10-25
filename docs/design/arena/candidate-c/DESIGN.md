# Candidate C: the task is a Kubernetes object, the reconciler is one pure function

## Problem

The AIDLC app finishes Construction stage 3.5 for several Units and must run one coding agent per Unit, in parallel, each in an isolated sandbox on a repo, getting back a branch plus a summary. It needs per-task status, cancel, and timeout, and it must tolerate retried HTTP calls and crashed processes without losing or doubling a task. Constraints that shaped this: Kubernetes + KEDA (kind PoC, 2 workers labeled `sandbox.aidlc.io/pool=agents`, no KVM, kernel 5.15), a Python API, no `ANTHROPIC_API_KEY` locally (so a deterministic stub agent), and a team small enough that every moving part must earn its keep. The research (`docs/research/01..05`) leans on Postgres + a queue + Jobs + KEDA. That is four places that can disagree. This design keeps the research's resource model (Run -> Task, GitHub-style states, `Idempotency-Key`, SSE, runner contract, git-as-output) and removes the disagreement: one store, one writer per field.

## Usage (caller's view)

The AIDLC app only speaks HTTP. A run is "these N units"; each unit has a stable `client_ref` (the Unit name). The `Idempotency-Key` is whatever the app already uses to identify the dispatch (for example intent + stage).

```http
POST /v1/runs
Authorization: Bearer <tenant token>
Idempotency-Key: cons-261025-checkout-3.5

{ "tasks": [
    { "client_ref": "orders",  "repo": {"url": "git://git-server.aidlc-system.svc/demo.git", "base_branch": "main"},
      "instruction": "Implement Unit 'orders' per functional-spec.md; make tests pass.",
      "context": [{"path": "construction/orders/functional-spec.md", "content": "..."}],
      "verify": ["npm ci", "npm test"], "agent": "claude", "profile": "claude",
      "limits": {"timeout_seconds": 1800, "max_budget_usd": 10} },
    { "client_ref": "billing", "...": "..." } ] }

201 Created            (200 OK on replay with the same key and payload; 422 if the payload differs)
{ "run_id": "run-k3q9x2m7p4ab", "state": "queued", "complete": true,
  "counts": {"queued": 2},
  "tasks": [ {"task_id": "run-k3q9x2m7p4ab-orders", "client_ref": "orders", "state": "queued", "seq": 1, ...}, ... ] }
```

```http
GET  /v1/runs/run-k3q9x2m7p4ab/events        # SSE: `event: task` with a full TaskView on each change, snapshot first
POST /v1/tasks/run-k3q9x2m7p4ab-orders/cancel   -> 202 {"state": "running", "cancel_requested": true, ...}
POST /v1/runs/run-k3q9x2m7p4ab/cancel           -> 202 (cancels every non-terminal task)
GET  /v1/tasks/run-k3q9x2m7p4ab-orders
  -> { "state": "succeeded", "reason": "Completed", "seq": 5,
       "result": { "status": "succeeded", "branch": "aidlc/run-k3q9x2m7p4ab/orders", "head_sha": "3fa1...",
                   "files_changed": 17, "verification_passed": true, "summary": "...", "cost_usd": 6.12 } }
GET  /v1/tasks/{id}/logs?follow=true            # NDJSON while the pod exists
```

The app's loop, in its own code:

```python
run = await dispatch.post_run(key=f"{intent_id}:3.5", tasks=[unit_to_task(u) for u in ready_units])   # safe to retry blindly
async for t in dispatch.watch(run.run_id):                  # SSE; on disconnect just call watch() again, it starts with a snapshot
    if t.state == "succeeded": open_pr_and_gate(t.result.branch, t.result.summary)   # AIDLC owns the approval gate and the PR
    elif t.state in ("failed", "timed_out"): flag_unit(t.client_ref, t.reason)
```

Seven endpoints (create run, get run, cancel run, get task, cancel task, run events, task logs). There is no retry endpoint: a retry is a new run with a new key, because a task is immutable.

## Shape

### The core decision: AgentTask custom resource as the single record

```
AgentTask (agents.aidlc.io/v1alpha1)            owner of each field
  metadata.name   = <run_id>-<client_ref>        derived from request, so create is the dedup lock
  spec.task       = TaskSpec (fully resolved)    API, once, immutable (CEL: self == oldSelf)
  spec.cancel     = false -> true latch          API only (CEL: !oldSelf || self)
  status          = phase, reason, seq, result   reconciler only (status subresource), terminal immutable (CEL + advance())
Job + input Secret + Pod                          reconciler; disposable; ownerReferences -> AgentTask
```

There is no Postgres, no queue, no outbox. The CR set is the queue (`phase=queued`, FIFO by `creationTimestamp`), the status store, and the audit record until retention GC. A Run is not stored: it is a label (`aidlc.io/run-id`) and `RunView` is a pure reduce over its tasks. Per `separate-before-serializing-shared-state`: spec and status have different single writers by construction, so nothing is serialized.

One task = one Job = N pod incarnations (`backoffLimit`, infra crashes only). There is no "attempt" entity. Agent-level failure is a terminal task state (exit 64/65 -> `FailJob`, never re-run, never re-billed); a user-level retry is a new task.

### Data flow, by signature

```
HTTP -> dispatch.build_run (pure) -> store.create (409 = already there)         API process, no sandbox rights
                                          |  AgentTask CR
 reconciler tick: store.list_all + backend.observe_all  ->  planner.plan (pure) ->  apply: backend.ensure / store.patch_status / backend.destroy
                                                                                  Reconciler process, no HTTP
 sandbox: runner reads /input -> clone -> agent -> verify -> push branch -> /dev/termination-log (ResultEnvelope)
 backend.observe_all parses it -> planner copies it into status.result -> API serves it
```

`planner.plan(snapshot, now, cfg) -> list[Plan]` is the whole lifecycle policy: queued gets a slot, cancel, timeout, startup timeout, result mapping, sandbox lost, retention. Inputs are values (stored spec/status, observation, clock). It holds three invariants, each with a row in `tests/test_planner_table.py`:

- **I1** a task is declared terminal only when its sandbox is confirmed exited or absent, so a terminal task cannot still push.
- **I2** terminal is immutable (no out-edges in `contracts.EDGES`, mirrored by a CEL rule on the CRD).
- **I3** the sandbox's own outcome wins races: finished-then-cancelled is `succeeded`.

### Component diagram

```mermaid
flowchart LR
  APP[AIDLC app] -- "POST /v1/runs, SSE, cancel" --> API

  subgraph SYS[aidlc-system]
    API["dispatch-api (x2, stateless)<br/>RBAC: AgentTask create/get/patch-cancel, pods/log"]
    REC["dispatch-reconciler (x1)<br/>pure plan() + thin apply()<br/>RBAC: jobs, secrets:create, agenttasks/status"]
    GIT[git-server / git proxy]
    GW["egress-gateway (stateless)<br/>holds LLM key, verifies task token"]
    KEDA{{KEDA ScaledObject}}
  end

  subgraph TEN["tenant-demo (PSS restricted, default-deny NetworkPolicy, ResourceQuota)"]
    CR[("AgentTask CRs<br/>= the only durable state")]
    JOB["Job (1 per task)<br/>+ input Secret"]
    POD["sandbox pod: agent-runner<br/>no SA token, ro rootfs, no secrets"]
  end

  API -- "create / cancel latch / read" --> CR
  REC -- "list + status writes" --> CR
  REC -- "ensure / observe / destroy (SandboxBackend)" --> JOB
  JOB --> POD
  POD -- "push aidlc/* branch only" --> GIT
  POD -- "LLM calls (token, no key)" --> GW
  POD -. "ResultEnvelope via termination message" .-> JOB
  API -. "pods/log follow" .-> POD
  KEDA -- "metrics-api: live_sandboxes" --> API
  KEDA -- "scales" --> GW
```

### State machine (stored in `status.phase`, also the API `state`)

```mermaid
stateDiagram-v2
  [*] --> queued: API creates AgentTask
  queued --> scheduled: reconciler ensure() granted a slot
  queued --> cancelled: cancel latch, no sandbox ever created
  scheduled --> running: observed process running (started_at set)
  running --> succeeded: result.status=succeeded
  running --> failed: agent_failed / capped / no_result / sandbox_lost / retries exhausted
  scheduled --> timed_out: startup_timeout
  running --> timed_out: timeout / k8s deadline backstop
  scheduled --> cancelled: cancel and sandbox absent
  running --> cancelled: cancel and sandbox absent
  succeeded --> [*]
  failed --> [*]
  timed_out --> [*]
  cancelled --> [*]
```

### Required answers

| Question | Answer |
|---|---|
| Where state lives, who owns it | etcd, in `AgentTask`. API owns `spec`, reconciler owns `status`; each has one writer and the CRD enforces it (CEL + status subresource + RBAC). Job/Pod are derived execution state, never read for intent. Git holds the code; there is no other copy of anything. |
| One task -> one sandbox | CR name `<run_id>-<client_ref>` = Job name = branch suffix (`aidlc/<run_id>/<client_ref>`). Sandbox is keyed by CR **uid**, so a reused name after GC cannot adopt a stale Job. |
| Dispatch dedup | Three layers, all by determinism, none by lookup table: (1) `run_id = H(tenant, Idempotency-Key)`, `task_id = run_id-client_ref`; create-409 is the lock; a half-finished POST is completed by replaying it; `request_hash` on every task gives the 422. (2) Job and Secret are created by deterministic name, AlreadyExists = success, so two reconcilers cannot double-launch. (3) Side effects: the branch is derived and force-with-lease pushed; stub output is byte-reproducible. |
| Status and logs back | Status: reconciler copies Job/pod observation into `status` (tick 3s). API serves `GET` and SSE from CR list/watch, snapshot-first, `seq` for client dedup. Logs: NDJSON from the pod (`pods/log`) while it exists; durable logs are a prod log shipper (see risks). |
| Cancel | API sets the `spec.cancel` latch (202). Reconciler: no sandbox -> `cancelled` at once; else foreground-delete the Job, and declare `cancelled` only when the sandbox is gone (I1). Cancelling a finished task is a no-op (I3). |
| Timeout | Three clocks, each independent of the others. Precise: reconciler compares `now - started_at` with `limits.timeout_seconds` (agent time only, not image pull). Startup: `scheduled_at` vs `startup_timeout_seconds`. Backstop: Job `activeDeadlineSeconds = startup + timeout + grace`, so the cluster still enforces a limit with the reconciler down. All are computed from stored timestamps, not memory. |
| What KEDA scales and why | See next section. |
| Isolation, PoC vs prod | Table below. |
| Secrets and egress | No long-lived secret in a sandbox pod: no SA token, no registry or git credential, no LLM key. The pod gets a per-task HMAC token (`tokens.py`) that the git proxy accepts only for `refs/heads/<its branch>` and the LLM gateway accepts only for LLM calls; the gateway holds the real key (a Secret mounted only there; absent in the PoC = stub-only). Egress: default-deny + two tiers (`none`: DNS + git; `trusted`: + gateway). The agent never has push rights: the runner pushes after the agent exits, with the token removed from the agent's env. |
| How output leaves the sandbox | Two channels, both outbound-only and size-bounded: (1) `git push` of the derived branch through the proxy; (2) `ResultEnvelope` (<= 3.8 KB, enforced by `to_termination_message`) in the kubelet termination message, copied to `status.result` by the reconciler. Prod adds presigned-PUT URIs for large artifacts (`artifact_uris`). The app opens the PR and owns the approval gate. |
| Provider seam | `SandboxBackend`: `ensure(spec)`, `observe_all()`, `destroy(key)` plus `Capabilities.max_runtime_seconds`, and a read-only `LogReader` held by the API. Everything k8s (Job, securityContext, labels, termination parsing) is behind `JobBackend`; E2B/AgentCore/agent-sandbox are sibling classes. The planner, CRD and HTTP API do not change. The seam sits at "run this task to a terminal outcome", not at exec/files, because both k8s and managed providers can implement that cheaply and it keeps git I/O out of the provider (research 03 rule). |

### What KEDA scales and why

KEDA does **not** dispatch sandboxes here. Reasoning, since the constraint says KEDA is in the stack:

- A fan-out is tens of object writes, not a stream. The scarce resources are node capacity and LLM rate, and both are governed by admission (the planner's cap now, Kueue in prod), not by "pods follow queue length".
- ScaledJob pods are interchangeable consumers. Our tasks are not: each has its own repo, limits, deadline, cancel target and result. Making a pod claim its task after start puts a claim credential inside the sandbox and loses per-task `activeDeadlineSeconds`, deterministic naming and delete-to-cancel (see Alternatives).

KEDA earns its place on the **stateless shared tier that scales with live sandboxes**: a `ScaledObject` on `egress-gateway` using the `metrics-api` scaler against `dispatch-api /internal/load` (`live_sandboxes`, 5 per replica, min 1, max 6). That is real load (every LLM call and registry fetch from every sandbox goes through it), the signal is cheap, and it is demonstrable on kind. It is an optimisation: deleting the ScaledObject changes cost, not correctness. Tripwires to bring KEDA into dispatch: a bulk lane of uniform, uncancellable, spec-less jobs (eval sweeps), or a managed queue becoming the system of record.

### Isolation layers

| Layer | PoC on kind | Prod |
|---|---|---|
| Kernel boundary | runc (shared Docker Desktop VM kernel). Optional unit U10: gVisor if the kind cluster is rebuilt with arm64 `runsc` mounted. | `runtime_class: gvisor` (Kata where KVM + Docker-in-sandbox needed), enforced by `ValidatingAdmissionPolicy` so a bad render cannot omit it |
| Pod hardening | PSS `restricted` enforced on namespace; non-root 10001, drop ALL, RuntimeDefault seccomp, ro rootfs, emptyDir workspace, no SA token, `enableServiceLinks: false`, CPU/mem/ephemeral limits | same + `hostUsers: false` where kernel >= 6.3, kubelet `podPidsLimit`, dedicated tainted node pool |
| Network | default-deny + two NetworkPolicy tiers (kindnet enforces; verify in U0). No RFC1918, metadata IP or apiserver reachable. | same + gateway-enforced per-task host allowlist (task token claim) or Cilium `toFQDNs`; TLS-terminating proxy if domain fronting is in the threat model |
| Credentials | per-task HMAC token, git push limited to one ref; LLM key only in gateway | same + short-lived GitHub App token minted behind the git proxy, IRSA for Bedrock |
| Control-plane blast radius | API cannot create Jobs or read Secrets; reconciler can create-only Secrets | same + Lease-based HA, audit logging on the CRD |
| What kind cannot prove | Kernel-escape resistance, AppArmor, userns, node-pool separation (both workers share one VM kernel), FQDN enforcement. The PoC proves the *policy plumbing* (refusals, deny rules, token scope), not the kernel boundary. | |

### Interface depth

The public surface is seven HTTP endpoints and one Python seam of three verbs. Behind them: deterministic identity and replay convergence, the CRD ownership model, the full lifecycle policy, pod hardening, termination-message parsing, token scoping. Callers cannot pass an image, env, security context, runtime class or branch name (they choose a `profile`; `work_branch` is derived). Nothing above `backend.py` imports a Kubernetes type; `store.py` is the one dict-to-typed boundary (per `boundary-discipline`). Honest pass-through: `TaskView` is close to `TaskRecord`; I kept it because it is the wire contract and it is a projection, not a second model.

### Production path (no rewrite)

1. Profile gets `runtime_class: gvisor`; apply the VAP and RuntimeClass (`k8s/prod-runtime-and-admission.yaml`). Zero code change.
2. Replace the planner's soft cap with Kueue: `render_job` adds `suspend: true` + queue label, the planner stops allocating slots, `observe` maps "suspended" to `PENDING(detail=queued by Kueue)`. The startup clock must start at admission, not at create (one-line change in `decide_one`).
3. Git/LLM proxies become real token-verifying services; Cilium or the gateway enforces FQDNs; OIDC replaces the static bearer map.
4. History, quota ledger, billing: a **projector** (watch AgentTasks -> Postgres). It is a read model; ownership of live state stays in the CR. Add it when someone needs queries etcd cannot answer; shorten CR retention afterwards.
5. Durable logs: Fluent Bit/Vector -> Loki/S3; `LogReader` gets a second implementation; `result.artifact_uris` gets presigned PUTs.
6. HA reconciler: 2 replicas are already safe; add a `Lease` only to remove the one-tick cap overshoot.
7. Warm-pool latency: `SandboxClaimBackend` (agent-sandbox) as a second backend selected by profile. Managed provider: `E2BBackend`/AgentCore, same protocol.
8. Temporal only if a task becomes a multi-step workflow with human-in-the-loop mid-run (it would own the run; the CR would become its child record).

## PoC build plan

Order is dependency order; each unit ends in a check you can run on the existing kind cluster. U0-U6 is the day; U7-U9 is the half-day after.

| Unit | Build | Check (runnable on kind) |
|---|---|---|
| U0 Guardrails | `00-namespaces`, `30-networkpolicy`, `20-rbac` | `kubectl apply --dry-run=server`; a privileged pod in `tenant-demo` is rejected; a pod labeled `aidlc.io/egress=none` can resolve DNS but `curl 1.1.1.1` and the kube-apiserver time out. |
| U1 CRD + contracts + store | `10-crd`, `contracts.py`, `K8sTaskStore` | `kubectl apply -f example-agenttask.yaml`; second apply with edited `spec.task` is rejected (CEL); setting `cancel: false` after `true` is rejected; patching `status.phase` from `succeeded` to `running` is rejected. |
| U2 Planner (pure) | `planner.py`, `advance()`, table tests + two hypothesis properties | `pytest tests/test_planner_table.py` passes with no cluster: every row of the table, terminal immutability, plan-idempotence. |
| U3 Runner + stub + git | `runner.py`, `StubAdapter`, `aidlc-git` image, seed `demo.git` | `kind load docker-image`; apply `example-rendered-job.yaml` by hand: `kubectl get pod -o jsonpath='{..terminated.message}'` shows a ResultEnvelope; run it twice: identical `head_sha`. Confirms the termination message works with `readOnlyRootFilesystem`. |
| U4 JobBackend + reconciler | `render_job` (golden test vs `example-rendered-job.yaml`), `parse_observation`, `Reconciler` | `kubectl apply` an AgentTask: reaches `succeeded` with `status.result`; `kubectl delete pod` mid-run: Job retries, task still succeeds with `attempts: 2`, same `head_sha`; `kubectl rollout restart` the reconciler mid-run: converges; `kubectl delete job` mid-run: task becomes `failed/SandboxLost`. |
| U5 API + idempotent create | `dispatch.py`, `api.py` (create/get), `Profiles` | `POST /v1/runs` with 3 tasks -> 3 `succeeded`; replay same key: 200, `kubectl get jobs` count unchanged; same key + edited payload: 422; fault-inject a crash after task 1 of 3 (env `FAULT_AFTER_CREATES=1`), replay: 3 tasks, 3 Jobs, no duplicates. |
| U6 Cancel + timeout | cancel endpoints; `mode: hang` stub | cancel a hanging task: `cancelled` within 2 ticks, Job and pod gone, no branch on the remote; `timeout_seconds: 30` hang: `timed_out/Timeout`; cancel a `queued` task: immediate `cancelled`; cancel a just-finished task: stays `succeeded`. Scale the reconciler to 0 with a short-backstop test profile and wait past the deadline: the Job dies on its own, and after scale-up the task becomes `timed_out/DeadlineBackstop`. |
| U7 Fan-out + cap | `PlannerConfig` cap | 20 tasks (`sleep_seconds: 30`), cap 6: `kubectl get pods -w` never shows more than 6 sandboxes; all 20 finish; FIFO order visible in `started_at`. |
| U8 SSE + logs | `run_events`, `K8sLogReader` | `curl -N .../events` prints a snapshot then transitions; kill the curl, reconnect: snapshot again, `seq` monotonic; `logs?follow=true` streams runner NDJSON; after Job TTL: 410. |
| U9 Gateway + KEDA | `egress-gateway` (stub passthrough), `ScaledObject`, `/internal/load` | Launch 12 sleeping tasks: `kubectl get hpa,scaledobject -n aidlc-system` shows gateway replicas 1 -> 3 -> back to 1 after the cooldown; sandbox with tier `trusted` can reach the gateway and nothing else. |
| U10 optional: gVisor | rebuild kind with arm64 `runsc` mounts; profile `sandboxed` | `kubectl exec` into a task pod shows gVisor's `dmesg`. Skip if rebuilding the cluster is unwanted; nothing else depends on it. |
| U11 optional: real Claude | `ClaudeAdapter`, `anthropic-api-key` Secret in the gateway | One tiny task with `profile: claude` produces a branch; the sandbox pod's env and filesystem contain no key (`kubectl exec env`). |

## Synthesis decision

*Filled in by arena.*

## Tradeoffs accepted

- We accept etcd as the database in exchange for one store, no dual writes and no migrations. Cost: no ad-hoc queries, a ~1 MiB object cap (inline context is capped at 512 KB, larger goes by `bundle_uri` in prod), and short retention. The projector in the production path is the escape hatch, and it does not move ownership.
- We accept polling reconciliation (3s tick) in exchange for a function that is trivially testable and restart-safe. Status lags real events by up to a tick; a watch can wake the loop earlier later without changing correctness.
- We accept that KEDA is outside the dispatch path in exchange for per-task pod specs, deterministic names and delete-to-cancel. The constraint's "KEDA" is honoured on the gateway tier, and we say plainly that it is an optimisation there.
- We accept no `retry` endpoint and immutable tasks in exchange for no attempt entity and no re-entrant state machine. The app re-dispatches with a new key.
- We accept a soft capacity cap in exchange for no leader election: with 2 reconcilers it can overshoot by one tick. ResourceQuota is the hard backstop; Kueue replaces both in prod.
- We accept snapshot-only SSE (no replay log) in exchange for no event store. Fine-grained agent events are logs, not durable state, until the log shipper exists.
- We accept that a cancelled task shows `running` + `cancel_requested: true` for a tick or two, in exchange for the guarantee that `cancelled` means no live process (I1). This can look like a bug in a UI; it is deliberate.
- We accept the custom CRD as an extra API surface to version, in exchange for CEL-enforced ownership and immutability that a plain Job or DB row cannot give.

## Alternatives considered

1. **KEDA ScaledJob as dispatch (queue of task ids, pods claim one).** Interface exposed to callers is small, but the complexity hides in the wrong place: per-task repo/limits/deadline cannot be in the static pod template, so the pod must claim and fetch config after start (credential inside the sandbox, no per-task `activeDeadlineSeconds`); cancel needs a task-to-pod map that only the pod can write; duplicate and orphan pods are normal (KEDA creates per poll, counts differ per scaler and strategy). Loses on correctness-per-line. Would win only for uniform, uncancellable batch lanes.
2. **API-owned Jobs + Postgres (the research baseline; also the B direction).** Correct and familiar, but three stores must agree (rows, queue/Jobs, Job status), which forces an outbox, a reconciler anyway (to copy status back), and a story for "Job created but row not updated". The CR design has the same reconciler and none of the dual writes. It wins if the org already mandates Postgres for audit and billing, which is why the projector exists.
3. **Long-lived supervisor Deployment scaled by KEDA, one supervisor per task with leases.** KEDA earns its place cleanly here (scale on in-flight count), but we then own leases, handoff on scale-down, and re-attach logic that the level-triggered reconciler gets for free. Per-task supervision is exactly what SSE already does per client, on demand.
4. **agent-sandbox `Sandbox`/`SandboxClaim` as the PoC backend.** Right primitive for warm pools, pause/resume and interactive sessions; wrong for a run-to-completion task, where Job gives `backoffLimit`, `podFailurePolicy`, deadline and TTL for free, and it adds a controller to install. Kept as `SandboxClaimBackend` behind the seam for when claim latency matters.
5. **Temporal above k8s now.** Right answer once tasks become multi-step with human gates mid-run; today there is one step and the gate is the PR, owned by the app. Adds a server and a worker fleet for no current requirement.
6. **A Kopf/Go operator instead of a tick loop.** Fine plumbing, but the part that matters is the pure `plan()`, which is the same either way. Revisit if the tick loop's list volume becomes a problem (it is 3 list calls per tick).

## Open questions and risks

- Does the org accept etcd as the system of record for task history, or is Postgres a hard audit requirement from day one? (If yes, ship the projector in U5, not later.)
- Is 3 seconds of status lag acceptable for the AIDLC UI, or should the first version include the CR/Job watch wake-up?
- Do we need durable logs in the PoC, or is "logs only while the pod exists" fine until the shipper lands?
- Who opens the PR: the app (assumed, keeps the approval gate and the write credential out of the sandbox) or the runner?
- Python Kubernetes client: lightkube, kr8s or kubernetes_asyncio? The store/backend boundary isolates the choice, but custom-resource watch resume semantics differ.
- Risk: `/dev/termination-log` under `readOnlyRootFilesystem` (and later gVisor) is assumed to work; U3 verifies it. Fallback: `terminationMessagePolicy: FallbackToLogsOnError` with the envelope as the last log line.
- Risk: Job TTL expiring before a long reconciler outage ends loses the result. Mitigation: TTL 1h vs outage budget; status `NoResult` is explicit, never silent.
- Risk: CEL transition rules on `status.phase` and `spec.cancel` are untested here; U1 is the check, and `advance()` already enforces the same rules if CEL turns out awkward.
- Is a 512 KB inline context cap enough for the AIDLC artifacts of one Unit, or does `bundle_uri` need to ship in v1?
- Can the kind cluster be rebuilt for gVisor (U10), or is "policy plumbing only" the PoC's isolation claim?

## Next implementation step

Write `contracts.py` (including `advance()` and `ResultEnvelope.to_termination_message`), `10-crd-agenttask.yaml`, and the planner table tests, so U1 and U2 pass before any process exists.
