# AIDLC coding-agent dispatch: design

Status: synthesized from the arena (`docs/design/arena/`), PoC target is the local kind cluster.

## Problem

The AIDLC app finishes Construction for some Units and needs one coding agent per Unit, many at once. Each agent runs in an isolated Kubernetes sandbox on a git repo and returns a branch plus a summary. The app needs per-task status, live progress, cancel and timeout, and must never see a task lost or run twice.

Constraints: Kubernetes and KEDA, a Python API, a kind PoC on macOS arm64 (no `/dev/kvm`, kernel 5.15), and no Anthropic key on the dev machine. Measured on this cluster before design: kindnet enforces NetworkPolicy, gVisor (`runsc` release-20261019.0) runs in the kind workers, the termination message works under gVisor with a read-only root, and Kueue 0.20.3 (`v1beta2`) accepts `pods` as a quota resource.

## Usage (the AIDLC app's view)

```http
POST /v1/runs
Authorization: Bearer <tenant token>
Idempotency-Key: intent-261025-checkout:codegen:rev3

{"labels": {"aidlc.intent": "261025-checkout"},
 "tasks": [
   {"key": "orders",
    "repo": {"name": "demo", "base_ref": "main"},
    "instruction": "Implement Unit 'orders' per the functional spec; make tests pass.",
    "context": [{"path": "construction/orders/functional-spec.md", "content": "..."}],
    "verify_commands": ["python -m pytest -q"],
    "agent": {"kind": "stub"},
    "limits": {"timeout_s": 900}},
   {"key": "payments", "...": "..."}]}

201 Created   (200 on replay with the same key and body, 422 if the body differs)
{"id": "01jbx2...", "state": "running",
 "tasks": [{"id": "01jbx3...", "key": "orders", "state": "queued", "attempt": null, "result": null}, ...]}
```

| Call | Returns |
|---|---|
| `GET /v1/runs/{id}` | Run view; run state derived from task states |
| `GET /v1/tasks/{id}` | Task view: `state`, `reason`, `attempt`, `cancelling`, and once succeeded `result {branch, head_sha, summary, files_changed, verification_passed}` |
| `GET /v1/runs/{id}/events` | SSE. A `state` snapshot per task on every connect, then `state` changes and runner events. `Last-Event-ID` resumes runner events |
| `POST /v1/tasks/{id}/cancel`, `POST /v1/runs/{id}/cancel` | 202 with the view; 200 and no change if already terminal |
| `GET /v1/tasks/{id}/patch` | The reported diff |

States: `queued` (waiting for Kueue), `scheduled`, `running`, `publishing`, then `succeeded`, `failed`, `timed_out` or `cancelled`. Terminal states never change.

```python
run = await dispatch.post("/v1/runs", headers={"Idempotency-Key": f"{intent.id}:codegen:{rev}"}, json=body)
async for ev in sse(f"/v1/runs/{run['id']}/events"):          # reconnect is safe: snapshot first
    if ev.event == "state" and ev.data["state"] == "succeeded":
        await approval_gate.offer(ev.data["key"], ev.data["result"]["branch"])
```

## Shape

```mermaid
flowchart LR
  app["AIDLC app"] -- "POST /v1/runs, SSE, cancel" --> api["dispatch-api :8080<br/>ingest :8081"]
  api -- "INSERT run/task, cancel, NOTIFY" --> pg[("Postgres<br/>source of truth")]
  rec["dispatch-reconciler<br/>only k8s writer, publisher"] -- "attempts, task.phase" --> pg
  rec -- "Job + Secret per attempt, delete" --> k8s["kube-apiserver"]
  kueue["Kueue"] -- "admit = unsuspend" --> k8s
  k8s --> pod["sandbox pod (gVisor)<br/>agent-runner"]
  pod -- "clone (read only)" --> git["git-server"]
  pod -- "LLM calls, grant as key" --> gw["llm-gateway"]
  pod -- "events + report + patch, grant" --> api
  rec -- "push aidlc/&lt;task&gt; (token)" --> git
  keda["KEDA"] -- "SELECT n FROM keda_active_attempts" --> pg
  keda -- "scale 0..N" --> gw
```

### State and its single owner

| State | Owner (only writer) | Where |
|---|---|---|
| Run, task spec, `cancel_requested_at` | dispatch-api (role `aidlc_api`) | Postgres |
| Waiting line, admission | Kueue | Workload objects; the reconciler sees Job `suspend` |
| Sandbox running or exited, and how | Kubernetes Job controller | Job status, pod termination message |
| Attempts, `task.phase` | dispatch-reconciler (role `aidlc_reconciler`) | Postgres |
| Runner events and report (with patch) | ingest, inside dispatch-api (role `aidlc_api`) | Postgres |
| Work product | reconciler's publisher | git branch `aidlc/<task_id>` |

Postgres column grants enforce it (`db/schema.sql`). The API holds no cluster credential. The sandbox holds no git write credential and no LLM key.

### Identity and dedup

`AttemptRef(task_id, attempt_no).name = t-<task>-a<n>` is the attempt's primary key, the Job name, the Secret name and the grant subject. A request is deduped by `UNIQUE(tenant, idempotency_key)` plus a body hash. An attempt is deduped by its primary key. A sandbox is deduped by its Job name: the apiserver answers 409 and the backend treats it as success.

### Lifecycle

`domain.decide(snapshot, now) -> [Action]` holds every rule (`src/aidlc/dispatch/domain.py`). The reconciler loads a snapshot per non-terminal task each tick (2 s, or sooner on NOTIFY), does one list of Jobs and pods per tick (`observe_all`), and applies the actions in order. Invariants: one live attempt per task, terminal is immutable, completion beats cancel, and `succeeded` only after the branch is published.

| Concern | Mechanism |
|---|---|
| Admission | Job created `suspend: true` with `kueue.x-k8s.io/queue-name`. ClusterQueue `pods` quota is the tenant's max concurrent tasks |
| Cancel | API sets `cancel_requested_at` and NOTIFYs. Reconciler: no attempt yet, then `cancelled`. Live attempt, then set `terminate_reason` once and delete the Job (foreground). Exited OK with a report already, then it stays a success |
| Timeout | Queue wait: reconciler, from `attempt.created_at`. Run time: runner soft deadline (partial report), then Job `activeDeadlineSeconds` (Kubernetes restarts it at admission) |
| Retry | Only `infra_failed` and `lost`, as attempt n+1, up to `max_attempts`. Agent failure and caps are terminal |
| Result | Runner PUTs a report (patch, summary) to ingest and writes an `OutcomeDigest` to the termination message. A success needs both an OK exit and a stored report |
| Publish | Reconciler applies the patch onto `base_ref` with a fixed author and date and pushes `aidlc/<task_id>`. Same patch gives the same sha, so re-publishing is a no-op |
| Cleanup | Reconciler deletes the Job after recording the outcome. `ttlSecondsAfterFinished: 3600` is the backstop |

### Where KEDA earns its place

KEDA scales `llm-gateway` from 0 to N on `SELECT n FROM keda_active_attempts` (postgresql scaler). The count rises when the attempt row is inserted, before Kueue admits, so the gateway is warm before the agent starts. Scale-to-zero is a security property: with no live attempts, no process holding the provider key is reachable from the sandbox network. KEDA is not the dispatcher. See Alternatives.

### Isolation layers

| Layer | PoC on kind | Prod |
|---|---|---|
| Runtime | gVisor (`runtimeClassName: gvisor`), verified. A ValidatingAdmissionPolicy rejects any pod in `aidlc-sandboxes` without it | Same, plus Kata on KVM pools for Docker-in-sandbox |
| Pod | PSS `restricted` on the namespace, uid 10001, drop ALL, RuntimeDefault seccomp, read-only root, emptyDir workspace with size limit, CPU/memory limits, no SA token, `enableServiceLinks: false` | Same, plus `hostUsers: false` (kernel 6.3+), `podPidsLimit`, tainted node pool |
| Network | Default deny. Egress only to DNS, git-server :8080, llm-gateway :8080, dispatch-api ingest :8081 | Same, plus FQDN allowlist at the gateway or Cilium for package registries |
| Credentials | One Ed25519-signed grant per attempt. LLM key only in llm-gateway (stub mode without it). Git push token only in the reconciler | Same, plus GitHub App tokens in the publisher, Bedrock through workload identity on the gateway |
| Agent | Stub, or Claude Agent SDK with no setting sources, `dontAsk`, tool allowlist, turn and budget caps | Same |

kind cannot prove VM-grade isolation, user namespaces, or FQDN egress.

### Provider seam

`SandboxBackend`: `ensure(spec)`, `terminate(ref)`, `delete(ref)`, `observe_all() -> {name: Observation}`. The seam is "run one attempt of the runner image to completion and tell me what you observe". The API, the store, `decide`, the runner contract and the gateway do not change when E2B, AgentCore or agent-sandbox warm pools replace the Job backend.

## Synthesis decision

Base: **candidate B** (Postgres intent, reconciler-owned Jobs, Kueue admission, KEDA on the gateway). Fable's cross-judge picked B (A 22, B 23, C 22). I initially leaned to C and changed my pick. B is the only shape that survives audit and multi-tenancy without a rewrite, and it enforces ownership in the database.

Grafts:
- From A: the sandbox uploads a patch and never pushes. The publisher in the reconciler pushes. This removes B's ref-checking git proxy and the push-capable grant beside the agent.
- From C: one `observe_all` list per tick, the tiered egress policy, the self-shrinking termination digest, and table plus property tests on `decide`.
- Fix to B: no Job finalizer. Fable flagged (suspected) that the TTL controller deletes pods while a finalizer holds the Job, which loses the digest anyway. The ingest report is the primary result and the digest is the fallback.

Rejected: A's KEDA ScaledJob dispatch, which costs per-lane pod specs, no per-tenant fairness, a 5 s polling floor and about 300 lines of ticket repair. C's etcd-as-database, which needs a projector for audit.

## Tradeoffs accepted

- We accept a cold start (pod scheduling plus image pull) per attempt in exchange for no warm pool to size or secure.
- We accept a Python reconciler (tick plus NOTIFY) instead of an informer-grade operator, in exchange for one language and shared Pydantic contracts. Correctness rests on idempotent writes.
- We accept Kueue on day one in exchange for not rebuilding fair sharing and preemption.
- We accept that a grant stays valid until it expires even after cancel. Its blast radius is one attempt's events and LLM budget.
- We accept that retries restart from base, in exchange for independent attempts.
- We accept KEDA off the dispatch path, against the initial preference, in exchange for per-task pod specs, deterministic names and delete-to-cancel.

## Alternatives considered

- **KEDA ScaledJob as dispatcher** (candidate A, fully designed in `arena/candidate-a/`). Works with a server-side claim, but pod specs are fixed per lane, fairness needs a lane per tenant, and every start waits on a poll. Worth revisiting for uniform bulk lanes such as eval sweeps.
- **AgentTask CRD as the only store** (candidate C). The smallest system, but etcd is a poor audit log.
- **agent-sandbox SandboxClaim with warm pools.** Right for interactive sessions and sub-second starts. A second backend behind the seam when latency matters.
- **Temporal above the reconciler.** Right once tasks become multi-step with human gates mid-run.

## Open questions and risks

- Is a grant revocation list needed, or are short expiry and pod death enough?
- How long do events and patches stay in Postgres before moving to object storage?
- Should prod run one namespace per tenant for NetworkPolicy and quota blast radius?
- gVisor slows heavy small-file I/O (research 01). Do real repos' test suites stay inside the timeout?

## As built: differences from the sketch above

- The publisher applies the patch onto the commit the runner cloned (`report.base_sha`), not the current tip of `base_ref`. A moved base branch would otherwise change the commit sha, and re-publishing would stop being a no-op.
- A soft-deadline exit (digest `interrupted`, no terminate reason of ours) is `timed_out`, not `infra_failed`. A partial patch is never published.
- A pending cancel stops retries. An infra failure with a cancel pending ends `cancelled`.
- When `decide` first sees a live Job, it re-runs `EnsureSandbox`. That covers a crash between creating the Job and creating its Secret.
- A report that can never become a commit (base missing, or the patch does not apply) fails the task as `publish_failed`. The reconciler sets this outside `decide`, because no column records it.
- Once an attempt has an outcome, ingest answers `409` to a different report and `204` to the same one.
- Sandbox pods request only cpu and memory. Kueue refuses to admit a pod that requests a resource its ClusterQueue does not cover.
- The `cryptography` package is pinned below 47. Linux arm64 wheels from 47.0.0 through 50.0.2 crash with SIGILL inside the Docker Desktop VM.
- Kueue preemption is not handled yet. The queue timeout counts from `attempt.created_at`, so a Job that Kueue preempts after a long run would time out at once. The fix is an `attempt.admitted_at` column, set once, that the timeout counts from.

## PoC build plan

| Unit | Check on kind |
|---|---|
| 0 Cluster: kind, KEDA, Kueue, gVisor | done: all measured above |
| 1 `decide` and `classify` with table tests | `uv run pytest` passes with no cluster |
| 2 Platform manifests: namespaces, PSS, Postgres, git-server, NetworkPolicy, Kueue queues | privileged pod rejected; probe pod cannot reach the internet or apiserver |
| 3 Runner image, stub agent, hand-made Job | report and digest produced under gVisor |
| 4 API: create, get, cancel, idempotency | replay returns the same run; changed body gets 422 |
| 5 Reconciler, Job backend, publisher | 3 tasks reach `succeeded` with 3 branches on git-server, one Job per attempt |
| 6 Cancel, timeout, retry, crash | each stub mode lands in its expected state; killing the reconciler mid-run converges |
| 7 SSE | snapshot then transitions; reconnect resumes |
| 8 llm-gateway with KEDA | gateway 0 to 1 to 0 around a run |
| 9 Real Claude mode | needs a key: Secret enables `claude_code`; without it the API answers 422 |
