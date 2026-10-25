# Runtime contract (names every component agrees on)

One table per process. Change a name here first, then in code and manifests.

## Namespaces and labels

| Name | Value |
|---|---|
| Control plane namespace | `aidlc-system` |
| Sandbox namespace | `aidlc-sandboxes` (PSS `restricted` enforced) |
| Job/Secret name | `AttemptRef.name` = `t-<task_id>-a<n>` |
| Labels on Job and pod template | `app.kubernetes.io/managed-by=aidlc-dispatch`, `aidlc.io/task-id=<task_id>`, `aidlc.io/attempt=<n>`, `aidlc.io/run-id=<run_id>`, `aidlc.io/egress=sandbox`, `kueue.x-k8s.io/queue-name=<tenant.kueue_queue>` |
| RuntimeClass | `gvisor` (env `SANDBOX_RUNTIME_CLASS`, empty = runc) |
| ServiceAccount for sandboxes | `sandbox-runner` (no RBAC, `automountServiceAccountToken: false`) |

## Images (loaded into kind with `kind load docker-image`)

| Image | Built from | Entrypoints |
|---|---|---|
| `aidlc/dispatch:dev` | `deploy/images/dispatch.Dockerfile`, package extras `server` | `python -m aidlc.dispatch.api`, `python -m aidlc.dispatch.reconciler`, `python -m aidlc.gateway.app` |
| `aidlc/runner:dev` | `deploy/images/runner.Dockerfile`, package extras `runner`, plus git | `python -m aidlc.runner` |
| `aidlc/git-server:dev` | `deploy/images/git-server.Dockerfile` | serves `/repos/<name>.git` over smart HTTP |

## Services (all in `aidlc-system`)

| Service | Port | Who calls it |
|---|---|---|
| `dispatch-api` | 8080 public API (NodePort 30080, host 8080) | AIDLC app |
| `dispatch-api` | 8081 ingest | sandboxes (grant auth) |
| `llm-gateway` | 8080 | sandboxes (grant auth); Anthropic Messages API shape |
| `git-server` | 8080 | sandboxes clone (no auth, read only); reconciler pushes (Basic auth `publisher:<GIT_PUSH_TOKEN>`) |
| `postgres` | 5432 | api, reconciler, KEDA |

## Secrets

| Secret (ns) | Keys | Mounted into |
|---|---|---|
| `grant-signing` (aidlc-system) | `grant-signing.pem` | reconciler only |
| `grant-verify` (aidlc-system) | `grant-verify.pem` | api (ingest), llm-gateway |
| `postgres-auth` (aidlc-system) | `superuser`, `api`, `reconciler`, `keda` (passwords) | postgres, api, reconciler, KEDA TriggerAuthentication |
| `git-push` (aidlc-system) | `token` | git-server, reconciler |
| `anthropic` (aidlc-system), optional | `api-key` | llm-gateway only. Absent = stub LLM |
| `t-<task>-a<n>` (aidlc-sandboxes), per attempt | `task.json` (RunnerInput), `grant` | the attempt's pod at `/etc/aidlc` (read only) |

## Environment

### dispatch-api
| Var | Example |
|---|---|
| `DATABASE_URL` | `postgresql://aidlc_api:<pw>@postgres:5432/aidlc` |
| `GRANT_VERIFY_KEY_FILE` | `/etc/grant/grant-verify.pem` |
| `CLAUDE_AVAILABLE_URL` | `http://llm-gateway:8080/healthz` (API answers 422 for `claude_code` unless it reports `{"claude": true}`) |

### dispatch-reconciler
| Var | Example |
|---|---|
| `DATABASE_URL` | `postgresql://aidlc_reconciler:<pw>@postgres:5432/aidlc` |
| `GRANT_SIGNING_KEY_FILE` | `/etc/grant/grant-signing.pem` |
| `SANDBOX_NAMESPACE` | `aidlc-sandboxes` |
| `RUNNER_IMAGE` | `aidlc/runner:dev` |
| `SANDBOX_RUNTIME_CLASS` | `gvisor` |
| `GATEWAY_URL` | `http://llm-gateway.aidlc-system:8080` |
| `INGEST_URL` | `http://dispatch-api.aidlc-system:8081` |
| `GIT_URL` | `http://git-server.aidlc-system:8080` |
| `GIT_PUSH_TOKEN` | from `git-push` |
| `TICK_SECONDS` | `2` |

### llm-gateway
| Var | Example |
|---|---|
| `GRANT_VERIFY_KEY_FILE` | `/etc/grant/grant-verify.pem` |
| `ANTHROPIC_API_KEY` | from optional Secret `anthropic`; unset = stub responses |
| `UPSTREAM_URL` | `https://api.anthropic.com` |

### runner (inside the sandbox)
| Var | Value |
|---|---|
| `AIDLC_INPUT_DIR` | `/etc/aidlc` |
| `GATEWAY_URL`, `INGEST_URL`, `GIT_URL` | as above |
| `HOME` | `/workspace/home` (emptyDir; root FS is read only) |
| `WORKSPACE` | `/workspace/repo` |

## Ingest endpoints (port 8081, `Authorization: Bearer <grant>`)

| Call | Body |
|---|---|
| `POST /internal/v1/attempts/{task_id}/{attempt_no}/events` | `{"events": [RunnerEvent, ...]}`; idempotent on seq |
| `PUT /internal/v1/attempts/{task_id}/{attempt_no}/report` | `RunnerReport`; idempotent upsert |

The grant's `task_id` and `attempt_no` must match the path, or 403.

## llm-gateway

`POST /v1/messages` with `x-api-key: <grant>` (what the Claude Agent SDK sends when `ANTHROPIC_API_KEY=<grant>` and `ANTHROPIC_BASE_URL=<gateway>`), or `Authorization: Bearer <grant>`. With a real key it forwards to `UPSTREAM_URL` with the real key swapped in, streaming included. Without one it returns a canned Messages API response. `GET /healthz` returns `{"ok": true, "claude": <bool>}`.
