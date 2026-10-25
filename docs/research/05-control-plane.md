# 05 - Control-plane API: stack choice and dispatch API design

Researched 2026-10-25. Tags: **[S]** = taken from a source listed at the end. **[I]** = my own inference or engineering judgment.

## TL;DR

1. **Use Python (FastAPI + Pydantic v2 + asyncio) for the dispatch API.** The Claude Agent SDK is officially Python and TypeScript only [S1]. kubernetes-sigs/agent-sandbox ships a Python client, `k8s-agent-sandbox` [S2]. The sandbox images, the agent harness, and the control plane can all live in one language and share Pydantic models [I].
2. **The Java side is stronger at Kubernetes, but that's the wrong layer to optimize.** fabric8 has mature SharedIndexInformers (7.x reached 7.9, and 8.0 is next) [S5][S6]. The Python options are thinner: the official client is sync only, `kubernetes_asyncio` and lightkube offer async, and none has a first-class shared informer [S4][S7]. A dispatch API mostly does create-Job, watch-by-label, and delete, which a single async watch loop handles [I].
3. **Postgres is the source of truth and Kubernetes objects are execution state.** Store Run and Task rows (with an outbox) in Postgres, use Redis Streams or NATS JetStream only as the work queue, and treat Job, Pod, and Sandbox objects as disposable. A reconciler copies Kubernetes status back into Postgres [I]. etcd isn't a database for history, quotas, or audit [I].
4. **Use a Run → Task resource model with a GitHub-style state enum.** Copilot's agent-tasks API uses `queued, in_progress, completed, failed, idle, waiting_for_user, timed_out, cancelled` [S8]. Copy that shape rather than inventing one, and add `scheduled` and `waiting_for_user` for human-in-the-loop [I].
5. **Contract details.** Require an `Idempotency-Key` on POST, following the IETF draft-08 semantics: 409 while in flight, 422 on payload mismatch [S9]. Stream status and logs over SSE, with optional HMAC-signed webhooks for server-to-server callers. Cancel with `POST .../cancel` and an async 202. Authenticate users with OIDC and pods with Kubernetes workload identity [I].

## Stack comparison

| Criterion | Python: FastAPI + kr8s/lightkube/kubernetes_asyncio | Spring Boot 3.5/4 + fabric8 (or official Java client) |
|---|---|---|
| K8s client maturity | Adequate. Official client is sync only and verbose. kr8s and lightkube offer sync and async, and lightkube is typed [S4]. No production-grade shared informer, and the official client leaves local caches to you [S7]. Raw `watch` with resourceVersion and relist is enough at PoC scale [I]. | **Strong.** fabric8 has SharedIndexInformer with resync, and fixes are still landing (7.8.0 fixed resync stalls) [S5][S6]. Java Operator SDK is built on it [S6]. The official Java client is at 28.0.0-SNAPSHOT and includes Spring modules [S10]. |
| Queue clients | redis-py async and nats-py are fine. KEDA scales on queue depth either way [I][S11]. | Lettuce/Redisson and jnats are mature [I]. |
| AI/agent ecosystem | **Best fit.** Claude Agent SDK in Python and TS [S1]. agent-sandbox Python SDK [S2]. OpenHands SDK and E2B SDK are Python-first [S3][S12]. | No Agent SDK. Docs say to shell out to the CLI with `-p --output-format json` instead [S1]. Spring AI exists, but nothing in it fits this harness [I]. |
| Image size / startup | python-slim plus deps is about 150-250 MB, starting in about 1-2 s [I]. | JVM image is about 250-350 MB, starting in about 3-8 s. GraalVM native can reach under 100 ms, but reflection config adds friction [I][S13, anecdotal]. |
| PoC speed | **Fastest.** One language end to end, and OpenAPI comes for free from Pydantic [I]. | Slower to bootstrap, faster if the team is already Java-heavy [I]. |
| Enterprise operability | Good: OTel, Prometheus, and uvicorn workers. Async and GIL pitfalls need discipline [I]. | **Best in class.** Actuator, Micrometer, Spring Security OIDC, and virtual threads give simple blocking code at scale [I][S13]. |
| Long-term controller work | If you later need a real operator, write it in Go or Java, or use agent-sandbox's controller [I]. | Can host an operator in-process with JOSDK [I]. |

**Recommendation: Python.** The control plane is a thin CRUD-plus-dispatch service, and its hard parts are agent semantics, which live in Python and TS. Don't write your own operator. Use agent-sandbox's controller (Sandbox, SandboxTemplate, SandboxWarmPool, SandboxClaim CRDs) or plain Jobs, so the API never needs informer-grade caching [S2][I]. **Choose Spring Boot instead only if** the org mandates the JVM, already runs Spring Security/OIDC platforms, and the agents stay in separate Python images behind a queue. That split works fine, because the queue message is the only contract [I].

## Recommended resource model

```
Tenant (org/project)  ─ quota: max_concurrent_tasks, max_task_seconds, monthly_budget
 └─ Run  (one "run agents for these N tasks" request; idempotency_key, created_by, labels)
     └─ Task  (one agent execution; repo, ref, prompt, agent_profile, template, timeout_s, retries)
         ├─ Attempt  (one pod/sandbox incarnation; k8s_name, node, exit_code, started/finished)
         ├─ Event    (append-only: state changes, tool calls, log chunks; seq number)
         └─ Artifact (diff/patch, PR URL, transcript, cost/tokens)
```

- **Run status is derived from its tasks**: `running` if any task is non-terminal, `succeeded` if all succeeded, otherwise `partial`, `failed`, or `cancelled` [I]. This matches Temporal's parent/child pattern, but you don't need Temporal for a PoC. Add it later if tasks become multi-step workflows that must survive pod eviction mid-step [S11][I].
- **Where state lives** [I]:
  - **Postgres** holds Tenant, Run, Task, Attempt, and Event, plus an outbox table. It's authoritative for the API, quotas, billing, and audit.
  - **The queue** (Redis Streams or NATS JetStream) holds task IDs only. Consumers are KEDA-scaled dispatchers, or the API creates Jobs directly when the queue is skipped.
  - **Kubernetes** holds a Job, or a Sandbox/SandboxClaim, per Attempt. Label it `aidlc/task-id` and `aidlc/tenant` and give it `ownerReferences`. Use `activeDeadlineSeconds` as the hard timeout and `ttlSecondsAfterFinished` for GC.
  - **Redis pub/sub or NATS subjects** carry live log fan-out to SSE subscribers, while Postgres or object storage keeps the durable copy.
- **The reconciler** watches pods and Jobs by label and maps phases to Task states. A periodic relist repairs anything missed, which is the informer pattern done by hand [I].

## Task state machine

```
queued ──► scheduled ──► running ──► succeeded
  │            │            ├──────► failed      (exit≠0, retries exhausted)
  │            │            ├──────► timed_out   (activeDeadlineSeconds / wall clock)
  │            │            └──────► waiting_for_user ─► running   (optional HITL)
  └────────────┴────────────┴──────► cancelled   (from any non-terminal state)
failed (retryable) ──► queued   (new Attempt; attempt_no++)
```

- `scheduled` means a Kubernetes object exists but no container is running yet. The pod may be pending, pulling an image, or claiming from a warm pool. Keep this state separate so dashboards can tell capacity waits from agent time [I].
- Terminal states are immutable. Every transition writes an Event row with a monotonic `seq` in the same transaction as the outbox [I].
- The enum lines up with GitHub's (`in_progress`↔`running`, `completed`↔`succeeded`) [S8].

## Endpoints (v1)

| Method | Path | Notes |
|---|---|---|
| POST | `/v1/runs` | Body: `{tasks:[...], defaults, labels, callback_url?}`. Requires `Idempotency-Key`. Returns 201 with Run and Task IDs, or the cached response on replay. Returns 409 if the original is in flight and 422 on payload mismatch [S9]. Returns 429 or 403 on quota breach. |
| GET | `/v1/runs/{id}` | Run plus a summary of task counts. |
| GET | `/v1/runs?state=&label=&cursor=` | Cursor pagination, filtered by `state` (comma list, as in GitHub [S8]). |
| POST | `/v1/runs/{id}/cancel` | Returns 202 and cascades to non-terminal tasks. |
| GET | `/v1/tasks/{id}` | Task, attempts, artifacts. |
| POST | `/v1/tasks/{id}/cancel` | Returns 202. Dispatcher deletes the Job or Sandbox with foreground propagation, and the state becomes `cancelled` once the pod is gone. |
| POST | `/v1/tasks/{id}/retry` | New Attempt. Only allowed from `failed` or `timed_out`. |
| POST | `/v1/tasks/{id}/input` | Resumes a `waiting_for_user` task (HITL). |
| GET | `/v1/tasks/{id}/events` | **SSE** (`text/event-stream`). Event `id` = seq, and `Last-Event-ID` resumes the stream. Types: `state`, `log`, `tool`, `artifact`. |
| GET | `/v1/runs/{id}/events` | SSE multiplexed across all tasks in the run. |
| GET | `/v1/tasks/{id}/logs?since_seq=` | Paged durable logs (non-streaming). |
| GET | `/v1/tasks/{id}/artifacts` | Patch, PR URL, transcript, usage. |
| GET | `/v1/tenants/{id}/usage` | Current concurrency and spend versus quota. |
| — | Webhooks | Optional `callback_url` per run. POSTs `task.state_changed` and `run.completed` with an HMAC-SHA256 signature header, retries with backoff, and has the receiver dedupe on `event_id` [I]. |

**SSE versus webhooks** [I]: the AIDLC UI and CLI consume SSE. It's plain HTTP, proxy-friendly, and resumable through `Last-Event-ID`, which makes it simpler than WebSockets for one-way streams. Webhooks are for other backends. OpenHands uses WebSocket for interactive conversations [S3]. Use WebSocket only if you add interactive steering.

**Auth and multi-tenancy** [I]:
- Users and services call the API with OIDC JWT bearer tokens. Map the `tenant` claim to rows and enforce it on every query, using row-level security or an explicit filter.
- Use a namespace per tenant, or a shared namespace with labels, plus ResourceQuota/LimitRange. App-level quotas are checked transactionally at POST and enforced again at dispatch.
- Each pod's ServiceAccount maps to cloud workload identity (IRSA, GKE WI, Azure WI). Model API keys and Git tokens are short-lived, minted per task by the dispatcher or a secrets broker, and never stored in the Run body.
- The API's own ServiceAccount gets RBAC limited to create/get/list/watch/delete on Jobs and Pods (and the agent-sandbox CRDs) in the tenant namespaces.

**Prior art checked**:
- E2B: API key in `X-API-Key`, per-sandbox timeout that can be reset, kill, auto-pause/resume, metadata filtering on list [S12][S14].
- GitHub agent tasks: `POST /agents/repos/{o}/{r}/tasks` with a required `prompt`, list filtered by state, page/per_page pagination [S8].
- OpenHands runtime API: API key, image-based provisioning, positioned for evaluation at scale rather than production [S3].
- agent-sandbox: claim-from-warm-pool pattern, v1beta1, still pre-stable [S2].

## Sources

- [S1] Claude Agent SDK overview: https://code.claude.com/docs/en/agent-sdk/overview
- [S2] kubernetes-sigs/agent-sandbox: https://github.com/kubernetes-sigs/agent-sandbox
- [S3] OpenHands API sandbox (APIRemoteWorkspace): https://docs.openhands.dev/sdk/guides/agent-server/api-sandbox
- [S4] kr8s alternatives comparison (vendor-authored): https://docs.kr8s.org/en/stable/alternatives.html
- [S5] fabric8 7.8.0 release notes: https://newreleases.io/project/github/fabric8io/kubernetes-client/release/v7.8.0
- [S6] fabric8 7.9 announcement (last 7.x minor, 8.0 next): https://blog.marcnuri.com/fabric8-kubernetes-client-7-9 ; JOSDK PR: https://github.com/operator-framework/java-operator-sdk/pull/2938
- [S7] kubernetes-client/python informer issue: https://github.com/kubernetes-client/python/issues/868
- [S8] GitHub REST agent tasks: https://docs.github.com/en/rest/agent-tasks/agent-tasks
- [S9] IETF draft-ietf-httpapi-idempotency-key-header-08: https://datatracker.ietf.org/doc/draft-ietf-httpapi-idempotency-key-header/
- [S10] kubernetes-client/java: https://github.com/kubernetes-client/java
- [S11] Temporal + KEDA durable agent tutorial: https://www.freecodecamp.org/news/how-to-build-a-durable-autoscaling-ai-agent-with-temporal-composio-keda-and-kubernetes/
- [S12] E2B API reference: https://docs.e2b.dev/api-reference
- [S13] Spring Boot 4 / native and virtual-thread commentary (blogs, anecdotal): https://medium.com/@praveengaddam319/spring-boot-4-0-spring-framework-7-the-biggest-upgrade-in-a-decade-707f00ecba93 ; https://dev.to/onepoint/supercharge-your-spring-boot-app-with-java-21-and-native-image-439k
- [S14] E2B sandbox lifecycle: https://docs.e2b.dev/sandbox

Gaps: I found no public endpoint schema for the OpenHands Kubernetes Runtime API (its enterprise Kubernetes install is available on request only). The Spring Boot 4 release date and startup figures were not checked against official Spring sources. The image-size and startup numbers above are estimates.
