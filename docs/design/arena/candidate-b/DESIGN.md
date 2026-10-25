# Candidate B: the control plane owns each task's sandbox directly

## Problem

The AIDLC app reaches Construction 3.5 (code generation) and needs to fan out N coding agents, one per Unit, each in an isolated Kubernetes sandbox that clones a repo, works, and returns a branch, a patch and a summary. The app needs per-task status, cancel and timeout, and must never see a task lost or run twice. The constraints that shape the design:

- KEDA is fixed by the user, but research 02 shows that its natural dispatch shape (ScaledJob draining a queue) is weak at exactly what this app needs: per-task identity, cancel and dedup. KEDA has to go somewhere it earns its place.
- The dispatch API is Python (research 05).
- The PoC runs on kind on macOS arm64: no `/dev/kvm` (no Kata or Firecracker), gVisor only after a smoke test, kernel 5.15 (no `hostUsers: false`). NetworkPolicy is enforced by kindnet (verified).
- There is no `ANTHROPIC_API_KEY`, so the runner needs a deterministic stub mode, with real Claude enabled by a Secret.
- A managed provider (E2B, AgentCore, ...) must be able to replace the k8s backend later without touching the API or the AIDLC app.

The design question that makes this non-obvious is the one the rubric names: who owns which state. A task has state in Postgres, in Kubernetes and in Kueue. If two of those can disagree and both are "the truth", tasks get lost or doubled.

## Usage (caller's view)

The AIDLC app talks HTTP to `dispatch-api`. It never sees Kubernetes, Jobs, Kueue or attempts beyond a number.

**Start code generation for three Units (one call, idempotent):**

```http
POST /v1/runs
Authorization: Bearer <OIDC token, tenant=acme>
Idempotency-Key: intent-261025-checkout:cg:rev3

{ "labels": {"aidlc.intent": "261025-checkout"},
  "tasks": [
    { "key": "orders",
      "repo": {"url": "demo", "base_ref": "main"},
      "instruction": "Implement Unit 'orders' per construction/orders/functional-design/functional-spec.md; make tests pass.",
      "context_files": ["construction/orders/functional-design/functional-spec.md"],
      "agent": {"kind": "stub"},
      "limits": {"timeout_s": 1800} },
    { "key": "payments", "...": "..." },
    { "key": "catalog",  "...": "..." } ] }

201 Created
{ "id": "01jbx2...", "state": "running", "counts": {"queued": 3},
  "tasks": [ {"id": "01jbx3...", "key": "orders", "state": "queued", "cancelling": false,
              "attempt": null, "result": null, ...}, ... ] }
```

Replaying the same key and body returns `200` with the run's current state. The same key with a different body returns `422`. `agent.kind: "claude_code"` returns `422 agent_unavailable` unless the `llm-provider` Secret is installed.

**Follow progress (SSE, resumable):**

```http
GET /v1/runs/01jbx2.../events
Last-Event-ID: 01jbx3...:1:41

event: state
data: {"id":"01jbx3...","key":"orders","state":"running","cancelling":false,"attempt":1,...}

id: 01jbx3...:1:42
event: agent.tool_use
data: {"tool":"Bash","input_summary":"npm test"}
```

Every (re)connect first gets one `state` snapshot per task, then runner events after `Last-Event-ID`. State is a snapshot, not a log, so the client never has to replay transitions.

**Cancel one task, or the whole run:**

```http
POST /v1/tasks/01jbx3.../cancel     -> 202 {"state":"running","cancelling":true,...}
POST /v1/runs/01jbx2.../cancel      -> 202
```

Later, the `state` event shows `cancelled`. If the task had already finished, the call returns `200` with the terminal view, and nothing changes.

**Read the result:**

```http
GET /v1/tasks/01jbx3...
{ "state": "succeeded", "attempt": 1,
  "result": { "branch": "aidlc/01jbx3...", "head_sha": "9f2c...", "files_changed": 3,
              "summary": "Implemented OrderService ...", "patch_url": "/v1/tasks/01jbx3.../patch",
              "artifacts": ["code-summary.md", "traceability.json"] } }
```

States: `queued` (waiting for admission), `scheduled` (admitted, pod starting), `running`, then one of `succeeded`, `failed`, `timed_out`, `cancelled`. Terminal states never change. `POST /v1/tasks/{id}/retry` (with an `Idempotency-Key`) makes a new single-task run from a failed, timed-out or cancelled task.

**Call site in the AIDLC app (Python):**

```python
async def start_code_generation(intent: Intent, units: list[Unit]) -> str:
    r = await dispatch.post("/v1/runs",
        headers={"Idempotency-Key": f"{intent.id}:cg:{intent.revision}"},
        json={"labels": {"aidlc.intent": intent.id},
              "tasks": [unit_to_task(u) for u in units if u.ready_for_codegen]})
    r.raise_for_status()                      # 200 on replay is fine: same run
    return r.json()["id"]

async def watch(run_id: str) -> None:
    async for ev in sse(f"/v1/runs/{run_id}/events"):     # reconnects with Last-Event-ID
        if ev.event == "state":
            await units.update_status(ev.data["key"], ev.data["state"], ev.data.get("result"))
        if await units.all_terminal(run_id):
            await approval_gate.open(run_id)  # AIDLC 3.5 human gate reviews branches + summaries
            return
```

## Shape

### Component diagram

```mermaid
flowchart LR
  app["AIDLC app"] -- "POST /v1/runs, cancel, GET, SSE" --> api["dispatch-api (FastAPI)<br/>:8080 public, :8081 ingest"]
  api -- "INSERT run/task, cancel flag, NOTIFY" --> pg[("Postgres<br/>source of truth")]
  rec["dispatch-reconciler<br/>(only k8s writer)"] -- "LISTEN; attempts; task.phase" --> pg
  rec -- "create/delete Job+Secret, watch Jobs, drop finalizer" --> kapi["kube-apiserver"]
  kueue["Kueue"] -- "admit = unsuspend Job" --> kapi
  kapi --> pod["Job t-&lt;task&gt;-a&lt;n&gt;<br/>runner pod (stub / Claude)"]
  pod -- "LLM + git, auth = grant" --> gw["agent-gateway<br/>(stateless)"]
  pod -- "events + report, auth = grant" --> api
  gw -- "real key injected" --> llm["Anthropic API"]
  gw -- "token injected; push only aidlc/&lt;task&gt;" --> git["git remote<br/>(PoC: in-cluster git-server)"]
  keda["KEDA"] -- "SELECT n FROM keda_active_attempts" --> pg
  keda -- "scale 0..N" --> gw
```

### Data structures first

```
Tenant ─ kueue_queue, sandbox_profile, caps
 └─ Run      (idempotency_key UNIQUE per tenant; membership immutable)
     └─ Task (key UNIQUE per run; spec immutable; cancel_requested_at; phase)
         └─ Attempt n=1..max_attempts  ──►  exactly one Job + one Secret named t-<task>-a<n>
              ├─ attempt_report   (runner's payload)
              └─ event            (runner's NDJSON, PK (task, attempt, seq))
```

The load-bearing type is `AttemptRef(task_id, attempt_no)`, whose `.name` is derived and is never stored separately (`dispatch/domain.py`). It is the primary key of the attempt row, the Job name, the Secret name, the grant subject and the ingest URL segment. Every layer dedups on the same value without anything syncing it.

Dominant access patterns traced through the structure:
- **"What should happen to task X now?"** One task row, its attempt rows (one to three), and the backend's cached observation of the latest attempt go into the pure `decide()`. No index or cache needs adding.
- **"Stream task X to the UI."** A state snapshot comes from the task row plus the latest attempt. Events come from `event` by PK range after the `(attempt, seq)` cursor. NOTIFY wakes the per-process SSE hub.
- **"How many agents are live?"** (KEDA) uses `keda_active_attempts`, a view over `attempt WHERE outcome IS NULL`.

### Who owns what (single writer per piece of state)

| State | Owner (only writer) | Where | Everyone else |
|---|---|---|---|
| Run, task spec, `cancel_requested_at` (the intent) | dispatch-api (DB role `api`) | Postgres | reads |
| Which suspended Job runs next (the waiting line) | Kueue | Workload objects | reconciler observes via Job `suspend` |
| Whether the sandbox is running or exited, and how (execution truth) | Kubernetes Job controller | Job status + pod termination state | reconciler observes |
| Attempt rows, `task.phase` (the recorded lifecycle) | dispatch-reconciler (role `reconciler`) | Postgres | API reads |
| Runner events and report (the agent's account) | ingest (role `ingest`) | Postgres | reconciler reads the report's digest as a fallback |
| Work product | runner, through the gateway | git branch `aidlc/<task_id>` | API links to it |

Postgres enforces this with column-level `GRANT UPDATE` per role (`sketch/schema.sql`), and the code enforces it by giving each process only its own writer class (`dispatch/store.py`). The API process has no Kubernetes token at all. Per separate-before-serializing-shared-state, the three actors that produce task information (API, reconciler, runner) each write their own rows, and `derive_status` merges them at the read boundary. Task status is never a field two processes race on.

`task.phase` is a mirror, not a second owner. Only the reconciler writes it, only from observations, and only to support list and filter queries. Kubernetes stays the truth for execution, and the mirror is rebuilt by the next reconcile.

### Flow through the signatures

1. `api.create_run` validates the wire `TaskRequest` into the domain `TaskSpec` (per boundary-discipline), calls `ApiWrites.create_run` (one transaction: run, then tasks, then `NOTIFY task_changed`) and returns.
2. `Reconciler` is woken by NOTIFY, the Job watch or a 60 s resync. It runs `reconcile(task_id)`: snapshot, then `domain.decide(snapshot, now)`, then `_apply` for each action in order.
3. `decide` returns `InsertAttempt(a1)`, `EnsureSandbox(a1)`, `SetTaskPhase(queued)`. The DB row is written before the Job, so a Job without a row can only come from outside (the orphan sweep handles that).
4. `K8sJobBackend.ensure` creates Job `t-<task>-a1` (`suspend: true`, Kueue queue label, finalizer `aidlc.io/outcome-recorded`) and then Secret `t-<task>-a1` (task.json and grant, ownerRef to the Job). A 409 on either is success.
5. Kueue admits by unsuspending, and the pod runs `agent-runner`. The runner clones and pushes through the gateway, streams events and PUTs its report to ingest, writes an `OutcomeDigest` to `/dev/termination-log`, and exits with a contract exit code.
6. The watch sees `Complete` or `Failed`. `to_observation` reads the pod's termination message once. `decide` calls `classify` and then returns `Finalize` (DB), `Release` (drop the finalizer) and either `SetTaskPhase(terminal)` or attempt n+1 if the failure is retryable.

### Lifecycle answers (the explicit list from TASK.md)

| Question | Answer |
|---|---|
| **Where state lives, who owns it** | See the ownership table above: Postgres for intent and record, Kueue for the waiting line, k8s Jobs for execution truth, git for the work product. One writer each. |
| **One task to one sandbox** | A task has 1..`max_attempts` attempts, and each attempt is exactly one Job and one Secret. At most one attempt per task is live, because attempt n+1 is inserted in the same action list that finalizes attempt n. Attempts share one branch, and each attempt starts from base and force-pushes with lease. |
| **Dedup** | There are three layers, all on natural keys. A request is deduped by `UNIQUE(tenant, idempotency_key)` plus a body hash. An attempt is deduped by `PK(task_id, attempt_no)`. The sandbox is deduped by the Job name derived from that PK, so the apiserver returns 409 and `ensure()` treats it as success. A duplicate reconciler, a replayed action or a crash-and-retry therefore cannot create a second sandbox. |
| **Status back** | Job watch, then reconciler, then `attempt` + `task.phase`, then `NOTIFY task_status`, then the SSE hub pushes a `state` snapshot. Job conditions are the liveness and terminal truth. The runner's digest and report carry semantics (pushed? capped? summary). |
| **Logs back** | The runner emits NDJSON events (research 04 envelope) and POSTs them in batches to ingest. Inserts are idempotent on `(task, attempt, seq)`, so batch retries are free, and they go out over SSE. Raw stdout is available through `kubectl logs` in the PoC and through Fluent Bit to Loki in prod. Raw logs are never parsed for status (`terminationMessagePolicy: File`, not `FallbackToLogsOnError`, because logs are untrusted agent output). |
| **Cancel** | The API sets `cancel_requested_at` (set-once) and NOTIFYs, then returns 202. If no attempt exists yet, the reconciler marks the task `cancelled`. If an attempt is live, it calls `mark_terminating(CANCELLED)` and then deletes the Job with foreground propagation. The pod gets SIGTERM, and the runner stops the agent, does not push, writes `interrupted` and exits 143. The finalizer holds the Job until the reconciler records `CANCELLED`. If the Job had already completed when the cancel was processed, completion wins and the task stays `succeeded`. Run cancel cascades to all non-terminal tasks. |
| **Timeout** | There are three clocks with one owner each. The queue timeout (default 30 min, never-admitted attempts only) belongs to the reconciler and ends in `timed_out` with reason `queue_timeout`. The soft deadline (`timeout_s - 60`) belongs to the runner, which stops the agent, pushes partial work and reports. The hard deadline is `activeDeadlineSeconds = timeout_s`, owned by Kubernetes, and gives `DeadlineExceeded`, which maps to `timed_out`. The k8s clock starts at admission and restarts on Kueue resume, so queue time and preemption never eat run time. |
| **Crash recovery** | See the crash table below. Correctness never depends on the reconciler being the only one running. |
| **What KEDA scales** | It scales `agent-gateway` on live-attempt count, from 0 to N. See "Where KEDA earns its place". |
| **Isolation PoC vs prod** | See the isolation table. |
| **Secrets and egress** | The sandbox holds exactly one credential, an Ed25519-signed `AttemptGrant` scoped to one attempt, one repo, one push ref, an LLM budget and an expiry. The gateway swaps it for the real LLM key and git token. Sandbox egress is DNS, the gateway and ingest only (NetworkPolicy). The provider key exists only in the gateway pod, and the signing key only in the reconciler. |
| **How output leaves** | (1) The git branch `aidlc/<task_id>` is pushed through the gateway, which rejects any other ref. (2) A digest of 4 KiB or less goes in the termination message and is read by the reconciler from pod status, so it needs no network path. (3) The report (summary, patch up to 1 MB, AIDLC 3.5 artifacts) is PUT to ingest. (1) and (2) are enough to classify an attempt, and (3) enriches it. |
| **Provider seam** | `SandboxBackend` (`dispatch/backends/base.py`) plus the runner contract (`contract/runner_contract.py`). See below. |

### Crash and race table

| Failure | What happens | Why it converges |
|---|---|---|
| API dies mid-POST | The transaction rolls back. The client retries with the same key and gets the same run. | The unique key, and the API is the only writer of runs |
| Reconciler dies after `InsertAttempt`, before the Job exists | On restart: an attempt row with `phase=NULL` and no observation leads to `EnsureSandbox` | `decide` handles that snapshot explicitly |
| Dies after the Job, before the Secret | `ensure` re-creates the missing Secret. The pod waits in ContainerCreating meanwhile. | Per-object idempotent create |
| Dies between `mark_terminating` and the delete | `terminate_reason` is set and the Job is still live, so `Terminate` is re-issued | The reason is set-once and the delete is idempotent |
| Down for longer than `ttlSecondsAfterFinished` | The TTL controller marks the Job for deletion. The finalizer holds it, and the outcome is recorded on return. | Kubernetes cannot GC an unrecorded outcome |
| Two reconcilers running (lock lost) | Both create the same name (one gets a 409), both delete (one gets a 404), finalize is `WHERE outcome IS NULL` | Every write is idempotent. The lock only saves work. |
| Node lost or drained during a run | The pod gets `DisruptionTarget`, and `podFailurePolicy: Ignore` makes a replacement pod for the same attempt | The runner restarts from base and pushes with lease |
| Kueue preempts a running attempt | The Job is re-suspended and the phase goes back to `queued`. The deadline clock resets, and the queue timeout does not re-arm. | `admitted_at` is set-once |
| Gateway down or scaled to 0 at pod start | The runner retries for 120 s, then exits `INFRA`, which is retried as attempt 2 | `INFRA_FAILED` is retryable |
| Report PUT lost | The digest in the termination message still classifies. The result has no summary. | Two channels, either one is enough |
| Termination message lost | `classify` falls back to `report.digest`. If both are lost, the Job condition alone gives `INFRA_FAILED` or `TIMED_OUT`. | Graceful degradation, never `succeeded` without evidence |
| Postgres down | The API returns 503. Running Jobs continue and outcomes wait behind finalizers. KEDA `fallback` holds the gateway at 2. | Kubernetes keeps execution truth while the record is unavailable |
| A Job deleted out of band | It is observed `GONE` without our reason, which gives `LOST` and a retry | Never silently "running forever" |

### Where KEDA earns its place (and where it doesn't)

KEDA has exactly one job in the PoC: it scales `agent-gateway` on `SELECT n FROM keda_active_attempts`, from 0 up to 6 (`manifests/30-gateway-keda.yaml`). That job earns its place for three reasons:
- **It scales on the right load signal.** Gateway load is the number of live agents (long streaming LLM calls, clone and push). For an I/O-bound proxy, CPU is a lagging and weak signal. The attempt count leads: it rises when the attempt row is inserted, before Kueue admits and before the image starts.
- **Scale to zero is a security property.** When nothing runs, no process that holds the provider key or the git token is reachable from the sandbox network. HPA cannot go to zero.
- **It reads one contract.** The trigger uses a view and a SELECT-only role, so KEDA depends on one named query, not on the table layout.

Where KEDA was rejected (see Alternatives): as the dispatcher (ScaledJob), to scale the reconciler, and to scale the API. In prod there is one optional addition: a second ScaledObject on a low-priority capacity "balloon" Deployment, driven by the count of pending-admission attempts, so the node autoscaler adds sandbox nodes before Kueue admits. The kind PoC cannot demonstrate it because it has no node autoscaler.

### Admission and concurrency

Kueue owns the waiting line. Each tenant has a ClusterQueue whose `pods` quota is the "max concurrent tasks" count and whose cpu and memory quotas protect the cluster. All tenants share one cohort, which allows borrowing and `reclaimWithinCohort` (`manifests/10-kueue.yaml`). The reconciler creates every attempt's Job immediately, suspended, and never gates admission itself. So "queued" has one owner, and the Job (the dedup point) exists from the first second. The app-level checks in the API (tasks per run, max timeout, `claude_code` available) are request validation, not admission. A namespace `ResourceQuota` (`count/jobs.batch: 200`) is a backstop against a runaway reconciler.

### Isolation layers

| Layer | PoC on kind (what it can prove) | Prod |
|---|---|---|
| Runtime | runc. gVisor `RuntimeClass` only if the arm64 smoke test passes (unit 9). Kata/Firecracker are impossible (no `/dev/kvm`). | gVisor by default, Kata on KVM nodes for higher trust. Enforced by `ValidatingAdmissionPolicy` (`70-isolation-prod.yaml`). |
| Pod security | PSS `restricted` on the namespace. Non-root 1000, drop ALL, RuntimeDefault seccomp, read-only root, emptyDir workspace with size limits, CPU/mem/ephemeral limits | Same, plus `hostUsers: false` (kernel 6.3 or later; the kind VM runs 5.15) and a kubelet `podPidsLimit` |
| k8s API | `automountServiceAccountToken: false`, zero-RBAC SA, `enableServiceLinks: false` | Same, also enforced by VAP |
| Network | Default-deny. Egress only to DNS, the gateway and ingest (kindnet, verified). No ingress. | Same, plus DNS pinned (hostAliases, no DNS egress) and the gateway's own FQDN allowlist (Cilium or an egress proxy) |
| Credentials | The grant only. The provider key and git token live in the gateway. The signing key lives in the reconciler only. | Same, plus GitHub App per-repo tokens, the signing key in KMS, and LLM via a Bedrock/Vertex workload identity on the gateway |
| Nodes | Workers labeled `sandbox.aidlc.io/pool=agents` and tainted in unit 0. Kueue's flavor pins sandboxes there. | Dedicated tainted pool with node autoscaling, never shared with the control plane |
| Agent | Stub: no LLM. Claude mode: `--bare` equivalent (`setting_sources=[]`), `dontAsk`, `git push` disallowed, max turns and budget | Same, plus a gateway-side spend cap shared across replicas |

The PoC can prove: no egress outside the allowlist, no API access, no credential in the pod (`kubectl exec env` and `cat /etc/aidlc/grant` show only the grant), deterministic naming, and the lifecycle. It cannot prove kernel-escape resistance. On kind that layer is runc unless gVisor works.

### The provider seam

```python
class SandboxBackend(Protocol):
    capabilities: BackendCapabilities          # atomic_named_create, native_admission, max deadline
    async def start(self) -> None
    async def ensure(self, spec: AttemptSpec) -> None       # idempotent on spec.ref.name
    async def terminate(self, ref: AttemptRef) -> None
    async def release(self, ref: AttemptRef) -> None
    def observe(self, ref: AttemptRef) -> Observation | None
    def changes(self) -> AsyncIterator[AttemptRef]
```

The seam is **run one attempt of the runner image to completion, under your own admission, and tell me what you observe.** It is not a session API with exec, files and expose. Things that stay put when a provider changes: the API, the store, `domain.decide`, the runner image and its contract, the grant, and the gateway. What a provider backend must supply is listed in `backends/managed_example.py`: launch by name, observe, terminate, its own admission, and a digest from a file instead of a termination message. When `atomic_named_create=False` (E2B and most providers), the reconciler refuses to run without the leader lock, because dedup then depends on list-before-create. That one difference is surfaced as a capability rather than buried.

The interface is deep. `K8sJobBackend` hides manifest rendering, Kueue labels, suspend, the finalizer protocol, list+watch+relist with 410 handling, tombstones, mapping conditions to observations, termination-message parsing, and foreground deletion. The reconciler learns none of that.

### What the design deliberately does not do

- **No message queue.** Postgres plus NOTIFY carries the intent, and Kueue holds the waiting line. Adding Redis or NATS would create a third place that thinks it knows what is queued.
- **No agent-sandbox CRDs in the task path.** See Alternatives. They come back as a second backend if warm-pool latency ever matters.
- **No Temporal.** Each task is one step, and `decide` plus deterministic Jobs already give durable ownership. Temporal becomes worth it when tasks turn into multi-step HITL workflows.
- **No PR creation in the sandbox.** The sandbox pushes a branch. Opening the PR is a control-plane or AIDLC concern after the 3.5 approval gate.
- **No interactive `waiting_for_user` state** in v1.

## Synthesis decision

*Filled in by arena.*

## Tradeoffs accepted

- We accept a cold start of pod scheduling plus image pull (seconds) on every attempt, in exchange for having no warm pool to size, refill or secure. Agent tasks run for minutes to an hour, so the cold start is noise.
- We accept a hand-written controller in Python (watch, relist, work queue, about 300 lines) instead of a Go operator, in exchange for one language and shared Pydantic contracts. Its correctness rests on idempotent writes, not on informer-grade caching.
- We accept Kueue as one more component on day one, in exchange for not reimplementing fair sharing, borrowing and preemption, and for "queued" having exactly one owner.
- We accept that a grant stays valid until it expires (deadline plus slack) even after its sandbox dies, in exchange for stateless verification in a gateway that scales to zero. Blast radius is one branch and one LLM budget.
- We accept that attempts restart from base on retry or preemption (no resume), in exchange for attempts being independent and the branch being force-pushed with lease.
- We accept Postgres LISTEN/NOTIFY as the fan-out bus, in exchange for having no Redis. It is fine to roughly hundreds of concurrent SSE clients. Past that, swap the SSE hub's source and nothing else changes.
- We accept that, while the reconciler is down, `task.phase` in the DB lags reality. Execution continues, and finalizers guarantee that nothing is lost.
- We accept that manual retry creates a new run rather than reopening a terminal task. Terminal-is-immutable is worth one extra id for the caller to follow.

## Alternatives considered

- **KEDA ScaledJob as the dispatcher (API writes to a Redis stream, KEDA spawns Jobs that pop a message).** Job names are KEDA-generated, so dedup moves to message level. Cancel becomes "find the Job that popped my message". Waiting work is split across the queue, KEDA's counting and the pod, and polling adds up to 30 s of lag. The interface is about the same size, but it exposes queue semantics (ack, PEL, `accurate` strategy) to the control plane while hiding less. Rejected as the core path, per research 02.
- **agent-sandbox `SandboxClaim` per attempt, from a `SandboxWarmPool`.** Its strengths are sub-second claims and interactive sessions, and neither applies here. Its weaknesses for run-to-completion work: no `activeDeadlineSeconds`-style terminal condition (Job gives `DeadlineExceeded` for free), terminal states that are less crisp than `Complete`/`Failed`, a warm pod that cannot receive task.json as an immutable mount at creation (so it needs exec or file push, which means a session API), and Kueue support only through scheduling gates. It also makes warm pods hold credentials longer (research 01). It stays a credible second `SandboxBackend` when latency matters, and the seam already fits it.
- **App-level admission in the reconciler instead of Kueue** (create a Job only when the tenant has a free slot). It is simpler on kind and portable across providers, but it reimplements fair sharing, borrowing and preemption, and has no view of cluster resources. It is kept only for backends without native admission (`native_admission=False`), where it lives inside that backend, not in the reconciler.
- **The API creates Jobs synchronously in `POST /v1/runs`** (with the reconciler only repairing). This saves one NOTIFY hop (milliseconds) but adds a second k8s writer, gives the API a cluster token, and creates a crash window that the reconciler must repair anyway. With one writer, the API holds no cluster credential.
- **KEDA scaling the reconciler.** The reconciler is a single leader by design, and its throughput is bounded by the apiserver, not by workers. Scaling it would only add lock contention.

## Open questions and risks

- Does Kueue 0.20 on kind accept `pods` as a covered resource, and which `apiVersion` does it serve (v1beta1 or v1beta2)? If `pods` is not accepted, should per-tenant concurrency become cpu-only quota (requests 500m means a 2-CPU quota allows 4 tasks)?
- Should the grant be revocable early (a deny-list in the gateway fed by cancel), or are short `exp` and pod death enough for the threat model?
- The runner holds a push-capable grant while the agent runs in the same container, and `Bash(git push *)` being disallowed is a policy, not a boundary. Should prod move the push into the gateway (the runner uploads a bundle and the gateway pushes), so the sandbox never holds push rights?
- The gateway LLM spend cap is per replica in the PoC. Is a per-attempt cap enforced in Postgres acceptable for prod latency, or is Redis needed?
- Does gVisor's `runsc` work inside Docker Desktop's arm64 kind nodes (systrap)? It is unverified upstream, and unit 9 answers it.
- Is a namespace per tenant required from day one in prod (NetworkPolicy and quota blast radius), or can a shared namespace with LocalQueue per tenant survive the first production tenants?
- With an emptyDir workspace, a node loss restarts the attempt from zero. Is that acceptable for hour-long tasks, or should prod use an ephemeral PVC with checkpoint pushes to a WIP ref?
- Retention: how long do events and reports live in Postgres before they move to object storage?

## Next implementation step

Implement `domain.classify` and `domain.decide` with a table-driven unit test, one row per line of the crash and race table, before any Kubernetes code exists.

## PoC build plan (each unit ends in a check runnable on this kind cluster)

| # | Unit | Done when (check) |
|---|---|---|
| 0 | **Cluster prep.** Taint the workers `sandbox.aidlc.io/pool=agents:NoSchedule`. `helm install kueue` 0.20.x. Apply `00-namespaces.yaml` and `10-kueue.yaml`. | `kubectl get clusterqueue cq-acme -o jsonpath='{.status.conditions[?(@.type=="Active")].status}'` prints `True` (this proves `pods` is an accepted resource). A hand-written suspended Job with `queue-name: tenant-globex` and a second one: one runs and one stays `suspend: true`. |
| 1 | **Postgres + schema + roles.** Apply the StatefulSet, load `schema.sql`, create roles api/reconciler/ingest/keda with column grants. | `psql -U reconciler -c "UPDATE task SET cancel_requested_at=now()"` fails with a permission error, and `psql -U keda -c "SELECT n FROM keda_active_attempts"` returns 0. |
| 2 | **Network lockdown + git-server.** A small nginx + git-http-backend Deployment with seeded `demo.git`. Apply `40-networkpolicy.yaml`. | A probe pod in `aidlc-sandboxes` fails `wget -T3 https://example.com` and `wget -T3 http://git-server.aidlc-system:8080`, and fails to reach `kubernetes.default`. |
| 3 | **Grant + gateway (git route only).** The `dispatch` image with entrypoint `gateway`, the signing keypair Secret, and a CLI `mint-grant` for tests. Scale to 1 manually for now. | From the probe pod: `git ls-remote http://x:<grant>@agent-gateway.aidlc-system:8080/git/demo.git` works, a bad or expired grant returns 401, and a push to `refs/heads/main` with a valid grant returns 403. |
| 4 | **Runner (stub) + hand-made Job.** Build `agent-runner`, `kind load docker-image`, apply `60-job-attempt.example.yaml` with a minted grant, edited to `suspend: false` with no Kueue label and no finalizer. | The branch `aidlc/<id>` exists in `demo.git`, and `kubectl get pod -l job-name=... -o jsonpath='{..state.terminated.message}'` prints a valid `OutcomeDigest` with `head_sha`. |
| 5 | **dispatch-api (no reconciler).** POST, GET and cancel endpoints, idempotency, NodePort 30080. | `curl -XPOST localhost:8080/v1/runs -H 'Idempotency-Key: k1'` twice gives the same `id` (201 then 200). The same key with a different body gives 422. Tasks are `queued`. |
| 6 | **Reconciler + K8sJobBackend + Kueue.** Implement the pure `decide`/`classify` with table tests first, then the shell. | A POST of 3 stub tasks (`[stub:sleep=20]`) to tenant globex (pods quota 1) produces 3 Jobs, with 2 `suspend: true` at first. All 3 end `succeeded` with distinct branches, and `kubectl get jobs -l aidlc.io/task-id=<id> --no-headers \| wc -l` is 1 for each task. |
| 7 | **Cancel, timeout, retry, crash.** | `[stub:sleep=600]` then cancel: the task is `cancelled` within 35 s and the Job is gone. `timeout_s=60` with `[stub:sleep=600]` gives `timed_out`. `[stub:infra]` gives attempt 2, then `failed` (both attempts visible). `kubectl delete pod -l app=dispatch-reconciler` mid-run still ends every task terminal, with no duplicate Jobs. `kubectl delete job <name>` (out of band) gives `LOST` and attempt 2. |
| 8 | **Ingest + SSE.** Runner event batches and the report, plus the SSE hub on LISTEN. | `curl -N localhost:8080/v1/runs/<id>/events` shows state snapshots and runner events. Reconnecting with `Last-Event-ID` resumes with no duplicates. `GET /v1/tasks/<id>/patch` returns the stub diff. |
| 9 | **KEDA on the gateway.** Apply `30-gateway-keda.yaml` (removing the manual scale). | Idle: `kubectl get deploy agent-gateway` shows 0/0. Within about 10 s of a POST it shows 1/1, tasks succeed (the runner's retry covers the cold start), and about 120 s after the last task ends it is back to 0. |
| 10 | *(optional)* **gVisor spike.** Mount the arm64 `runsc` into the nodes per research 01, apply the RuntimeClass, and switch a tenant to profile `poc-gvisor`. | `dmesg` inside a sandbox shows the gVisor banner, and the unit 6 check passes under gVisor. |
| 11 | *(optional)* **Real Claude mode.** Create Secret `llm-provider` (key plus `enabled=true`). | Without the Secret, `agent.kind=claude_code` returns 422 `agent_unavailable`. With it, a task on `demo` ends `succeeded` and `kubectl exec` env shows no provider key in the sandbox. |

Units 0 to 9 are the one-day core: about 1,200 lines of Python plus manifests, with the stub runner making every lifecycle path deterministic.
