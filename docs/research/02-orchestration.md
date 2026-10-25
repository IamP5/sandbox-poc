# 02 — Orchestration patterns for dispatching ephemeral agent runs on Kubernetes

Researched 2026-10-25. Tags: **[S]** means the claim comes from a source listed at the end. **[I]** means it is my inference or design judgment.

## TL;DR

1. **Have the dispatcher API create one `batch/v1` Job per run, and put Kueue in front of it for admission and per-tenant quotas.** You get deterministic naming for dedup, direct cancellation (delete the Job), and Job status watches, without the counting heuristics of a queue scaler. [I, building on S: Job API, Kueue docs]
2. **KEDA ScaledJob works, but it fits "drain a queue" better than "run this exact task and let me cancel it".** It creates N Jobs from a queue-length metric, and each Job pops its own message. That indirection makes per-run cancellation, status, and dedup harder. KEDA is at **v2.21.0** (2026-09-23) and is tested on Kubernetes 1.34–1.36. [S: KEDA releases, deploy docs]
3. **If you do use KEDA, choose the scaler and strategy as a pair.** With a Redis list, popped items leave the list. With the `redis-streams` scaler in `lagCount` mode (Redis 7+, the only mode that scales to zero), only undelivered entries are counted. Either way, in-flight work is excluded, so use `accurate` (or `eager`), not `default`. [S: scaler docs, ScaledJob spec; pairing is I]
4. **agent-sandbox (v1.0.8, `agents.x-k8s.io/v1beta1`) is the right primitive once you need warm pools, sub-second claim, gVisor/Kata, or long-lived interactive sandboxes.** SandboxWarmPool + SandboxClaim covers cold start. Since v1.0.7 it respects Kueue scheduling gates. [S: agent-sandbox README/releases]
5. **For production, put durable orchestration such as Temporal above the k8s layer.** The workflow owns the run (retries, heartbeats, cancellation, human approval). An activity creates or claims the sandbox or Job. Cursor reported going from about 90% to more than 99% success after moving cloud agents to Temporal. Argo and Tekton fit DAG and CI shapes, not interactive agent runs. [S: Temporal changelog, ZenML case study; recommendation is I]

## Comparison

| Concern | (1) KEDA ScaledJob + queue | (2) API → Job (+ Kueue) | (3) agent-sandbox Sandbox/Claim | (4) Argo / Tekton | (5) Temporal → Job/Sandbox |
|---|---|---|---|---|---|
| Dispatch unit | Queue message; KEDA spawns `ceil(queue/target)` Jobs per poll, capped by `maxReplicaCount` (default 100) [S] | One Job per run, created by your API [S] | One Sandbox (pod + stable identity + PVC) per run, or claimed from a pool [S] | Workflow/PipelineRun of steps [I] | Workflow per run; activity creates the Job/Sandbox [I] |
| Idempotency / dedup | Weak: message-level only (stream IDs, JetStream msg-id dedup). Job names are KEDA-generated [I] | Strong: `metadata.name = run-<runId>`, so a duplicate create returns 409 AlreadyExists [I] | Strong: claim name = runId [I] | Medium: workflow name = runId [I] | Strong: workflow ID = runId; Standalone Activities ship dedup [S] |
| Ack / retry | Job must XACK / ack itself; a crash leaves the entry in the PEL and needs XAUTOCLAIM. Job `backoffLimit` also retries the pod [S/I] | `backoffLimit`, `podFailurePolicy` (GA 1.31: FailJob/Ignore/Count/FailIndex), `activeDeadlineSeconds` overrides backoff [S] | Controller-managed; you own retry semantics [I] | Per-step retryStrategy [I] | Activity retry policy + heartbeats [S] |
| Status back to the app | Indirect: correlate Job to message via labels/env, or agent callback [I] | Informer watch on Jobs (label `run-id`) + agent callback for rich progress [I] | Watch Sandbox/Claim conditions (`Ready`, `Finished`) [S] | Argo API/events [I] | Workflow query/signal; visibility API [I] |
| Cancellation | Hard: the message is already consumed; delete the Job by label [I] | `kubectl delete job` (foreground) or `suspend: true` [S] | Delete the claim/Sandbox [I] | `argo stop/terminate` [I] | Cancel the workflow → activity deletes the Job [S/I] |
| Timeouts | Job template `activeDeadlineSeconds` [S] | `activeDeadlineSeconds`, giving `reason: DeadlineExceeded` [S] | Sandbox has lifecycle/shutdown settings; check the docs [I] | `activeDeadlineSeconds` per template [I] | Start-to-close / heartbeat timeouts [S] |
| Per-tenant concurrency | One ScaledJob per tenant queue, `maxReplicaCount` per tenant [I] | Kueue LocalQueue per tenant namespace → ClusterQueue quotas, cohorts, fair sharing, preemption [S] | Kueue via scheduling gates [S]; pool size per template [I] | Semaphores / parallelism [I] | Task-queue rate limits, priority/fairness [S] |
| Cold start | Poll interval (default 30s) + image pull + pod start [S] | Pod start + image pull; pre-pull images [I] | Warm pool removes most of it [S] | Same as Jobs, plus controller overhead [I] | Same as the underlying primitive [I] |
| Scale to zero | Yes (no messages → no Jobs) [S] | Yes, nothing runs when idle [I] | Warm pool costs idle pods, a deliberate trade [I] | Yes [I] | Workers always on (small), sandboxes zero [I] |
| PoC effort on kind | Medium (Redis + KEDA + consumer logic) | **Low** (client-go/Python k8s client) | Medium (CRDs + controller; runtimes optional on kind) | Medium-high | High (Temporal server + workers) |

## Recommendation

### PoC on kind (Mac)

- **Path: the API creates the Job directly.** Write a small dispatcher service (Go or Python) that:
  - Accepts `POST /runs` (with an `Idempotency-Key` header) and creates `Job run-<runId>` in the tenant namespace.
  - Labels each Job `aidlc.io/run-id`, `aidlc.io/tenant`, `kueue.x-k8s.io/queue-name`.
  - Sets `ttlSecondsAfterFinished: 3600`, `activeDeadlineSeconds: 3600`, `backoffLimit: 1`, and `restartPolicy: Never`.
  - Sets a `podFailurePolicy` with `Ignore` on `DisruptionTarget` and `FailJob` on the agent's "task failed, do not retry" exit code. [S for fields, I for values]
- **Status:** run a shared informer on Jobs filtered by label. Map `Complete`/`Failed`/`SuspendedByKueue` to run states and push them to the AIDLC app over an SSE/WebSocket channel. The agent also POSTs structured progress to a callback endpoint with a per-run token. Logs: stream `pods/log?follow=true` for the PoC. [I]
- **Concurrency:** install Kueue 0.20.3 with one ClusterQueue (CPU/mem quota sized for the laptop) and one LocalQueue per tenant namespace, so parallel fan-out queues without overcommitting kind. [S version, I design]
- **Install KEDA only if you want to compare.** Use the Redis list scaler with `scalingStrategy: accurate` as an A/B experiment. Do not make it the core path. [I]
- **Spike agent-sandbox in week 2:** SandboxTemplate + SandboxWarmPool (size 2) + SandboxClaim per run, and measure claim-to-ready time against a cold Job. Use runc on kind; gVisor/Kata are a production concern. [S/I]

Commands (verified from docs) [S]:

```bash
# KEDA 2.21 (chart from kedacore repo)
helm repo add kedacore https://kedacore.github.io/charts && helm repo update
helm install keda kedacore/keda --namespace keda --create-namespace
# Kueue 0.20.3
helm install kueue oci://registry.k8s.io/kueue/charts/kueue --version=0.20.3 \
  --namespace kueue-system --create-namespace --wait --timeout 300s
# agent-sandbox (core + extensions)
kubectl apply -f https://github.com/kubernetes-sigs/agent-sandbox/releases/latest/download/sandbox-with-extensions.yaml
```

Use a kind node image of **v1.34+** to stay inside KEDA's tested range and get `podReplacementPolicy` GA. `managedBy` is GA in 1.35. [S]

### Production path

1. Keep the same dispatcher contract, but move run ownership into **Temporal**: one workflow per run (ID = runId).
2. A `ProvisionSandbox` activity creates a Job, or claims from an agent-sandbox warm pool.
3. A `RunAgent` activity heartbeats while it watches status.
4. Cancellation is a workflow cancel that deletes the k8s object.
5. Human-in-the-loop AIDLC gates become signals. [I, modelled on the Cursor pattern S]
6. Run Kueue with cohorts and fair sharing for tenant quotas, plus preemption by priority class. [S]
7. Ship logs through a node-level collector (Fluent Bit/Vector → Loki/OpenSearch) instead of the pod log API. Persist agent transcripts to object storage plus a Redis stream for live UI, the same decoupling Cursor uses. [I/S]
8. Isolation: use RuntimeClass gVisor or Kata via agent-sandbox, NetworkPolicy default-deny with an egress allowlist, and a separate node pool with Karpenter/cluster-autoscaler for scale-to-zero of the compute. [S runtimes, I rest]
9. Keep KEDA for what it fits: scaling the **dispatcher/Temporal worker Deployments**, or a bulk "batch evaluate N tasks" lane. [I]

## Gotchas

- **ScaledJob `default` strategy assumes queue length includes in-flight messages** (as RabbitMQ's does). Redis LIST pops and stream-lag both exclude in-flight work, so `default` subtracts running jobs twice and under-scales. Use `accurate`. v2.19 fixed `accurate` to account for pending jobs. [S strategy text/release note; applying it to Redis is I]
- **redis-streams `pendingEntriesCount` counts delivered-but-unacked entries (XPENDING),** not the backlog. For one-job-per-message, use `lagCount` (Redis 7+) or plain `streamLength` without a group. [S modes; I consequence]
- **KEDA creates Jobs per polling interval, not per message event.** Bursts lag by up to `pollingInterval` (30s default). Set `pendingPodConditions: [Ready, PodScheduled]` so pulling-image pods count as pending and don't trigger over-creation. [S]
- **History limits:** ScaledJob keeps 100 successful and 100 failed Jobs by default. Lower these to avoid etcd bloat. [S]
- **`podFailurePolicy` requires `restartPolicy: Never`,** and it forces `podReplacementPolicy: Failed`. [S]
- **`activeDeadlineSeconds` beats `backoffLimit`.** No new retries start after the deadline. [S]
- **Job deletion defaults to orphaning pods with some clients.** Use `propagationPolicy: Foreground` or `Background` when cancelling. [I, standard k8s behavior]
- **Status from watches alone loses semantics.** Exit code 0 doesn't mean "PR opened". Have the agent post a structured result, and treat the Job watch as liveness and terminal truth only. [I]
- **Dedup belongs at the dispatcher.** Queues give at-least-once delivery, so the agent must also be idempotent on side effects (branch names derived from runId, check before opening a PR). [I]
- **Warm pools cost idle pods** and need refill tuning. agent-sandbox's performance guide covers API Priority and Fairness so claim traffic isn't starved by refills. [S]
- **The JetStream KEDA scaler is community-maintained** and reads the NATS monitoring endpoint (port 8222), which is an extra exposed surface. [S]

## Sources

- KEDA releases: https://github.com/kedacore/keda/releases
- KEDA ScaledJob spec (v2.21): https://keda.sh/docs/latest/reference/scaledjob-spec/
- KEDA deploy/Helm: https://keda.sh/docs/latest/deploy/
- KEDA scaling Jobs concept: https://keda.sh/docs/latest/concepts/scaling-jobs/
- KEDA Redis Streams scaler: https://keda.sh/docs/latest/scalers/redis-streams/
- KEDA Redis Lists scaler: https://keda.sh/docs/latest/scalers/redis-lists/
- KEDA NATS JetStream scaler: https://keda.sh/docs/latest/scalers/nats-jetstream/
- Kubernetes Job concepts: https://kubernetes.io/docs/concepts/workloads/controllers/job/
- Kueue overview: https://kueue.sigs.k8s.io/docs/overview/
- Kueue installation: https://kueue.sigs.k8s.io/docs/getting-started/installation/
- Kueue releases: https://github.com/kubernetes-sigs/kueue/releases
- agent-sandbox repo: https://github.com/kubernetes-sigs/agent-sandbox
- agent-sandbox releases: https://github.com/kubernetes-sigs/agent-sandbox/releases
- Argo Workflows releases (v4.1.6, 2026-10-22): https://github.com/argoproj/argo-workflows/releases
- Temporal Standalone Activities GA (2026-09-15): https://temporal.io/changelog/standalone-activities-durable-job-processing-ga
- Cursor on Temporal (ZenML LLMOps DB): https://www.zenml.io/llmops-database/building-and-operating-agentic-ai-coding-products-at-scale-with-temporal
- GMI Cloud, k8s agent orchestration (secondary): https://www.gmicloud.ai/en/blog/kubernetes-ai-agent-orchestration

Not read directly: Tekton docs. Its row is inferred from general knowledge.
