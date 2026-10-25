# Runtime contract (names every component agrees on)

One table per process. Change a name here first, then in code and manifests. The sandbox side of the transport (runner env, state file, ingest calls) is in [RUNNER-PROTOCOL.md](RUNNER-PROTOCOL.md).

## Namespaces and labels

| Name | Value |
|---|---|
| Control plane namespace | `aidlc-system` (PSS `restricted`) |
| OpenSandbox namespace | `opensandbox-system` (server, controller; Helm release `opensandbox`) |
| Sandbox namespace | `aidlc-os-sandboxes` (PSS `restricted`, default deny, gVisor required by admission policy) |
| Pools | `aidlc-runner` (label `aidlc.io/egress=sandbox`), `aidlc-runner-vendor` (label `aidlc.io/egress=sandbox-vendor`) |
| Sandbox metadata | `aidlc.io/attempt=t-<task_id>-a<n>` (`AttemptRef.name`), `aidlc.io/managed=true` |
| RuntimeClass | `gvisor` in the Pool template |

## Images (loaded into kind with `kind load docker-image`)

| Image | Built from | Entrypoints |
|---|---|---|
| `aidlc/dispatch:dev` | `deploy/images/dispatch.Dockerfile`, extras `server` | `python -m aidlc.dispatch.api`, `aidlc.dispatch.reconciler`, `aidlc.dispatch.attach`, `aidlc.gateway.app`, `aidlc.egress_proxy` |
| `aidlc/agent-sandbox:dev` | `deploy/images/agent-sandbox.Dockerfile`, extras `runner` | the Pool image: `python -m aidlc.runner daemon` and `status`, plus `claude`, `copilot`, `codex`, `kiro-cli` |
| `aidlc/git-server:dev` | `deploy/images/git-server.Dockerfile` | serves `/repos/<name>.git` over smart HTTP |
| `docker.io/opensandbox/*:release-1.1.1` | upstream | server, controller, execd, task-executor |

## Services

| Service | Port | Who calls it |
|---|---|---|
| `dispatch-api` (aidlc-system) | 8080 public API (NodePort 30080, host 8080) | AIDLC app |
| `dispatch-api` | 8081 ingest | sandboxes (grant auth) |
| `dispatch-attach` (aidlc-system) | 8082 terminal WebSocket (NodePort 30082, host 8082) | browsers, with a ticket from dispatch-api |
| `llm-gateway` (aidlc-system) | 8080 | sandboxes (grant auth); Anthropic Messages and OpenAI Responses |
| `egress-proxy` (aidlc-system) | 3128 | the vendor pool only; CONNECT to allowlisted hosts on 443 |
| `git-server` (aidlc-system) | 8080 | sandboxes clone (read only); reconciler pushes (Basic auth `publisher:<GIT_PUSH_TOKEN>`) |
| `postgres` (aidlc-system) | 5432 | api, reconciler, attach, KEDA |
| `opensandbox-server` (opensandbox-system) | 80, `/v1` | reconciler and attach only (NetworkPolicy `server-clients`) |
| execd in each sandbox | 44772 | OpenSandbox server proxy only |
| task-executor in each sandbox | 5758 | OpenSandbox controller only |

## Secrets

| Secret (ns) | Keys | Mounted into |
|---|---|---|
| `grant-signing` (aidlc-system) | `grant-signing.pem` | reconciler only |
| `grant-verify` (aidlc-system) | `grant-verify.pem` | api (ingest), llm-gateway |
| `postgres-auth` (aidlc-system) | `superuser`, `api`, `reconciler`, `keda`, `attach`, `demo-token-sha256` | postgres, api, reconciler, attach, KEDA |
| `git-push` (aidlc-system) | `token` | git-server, reconciler |
| `opensandbox-api-key` (aidlc-system and opensandbox-system) | `api-key` | reconciler, attach, OpenSandbox server |
| `provider-keys` (aidlc-system), optional | `anthropic`, `openai`, `kiro` | llm-gateway only |

Nothing is mounted into a sandbox. The grant reaches it only in the env of the runner's execd start command.

## Environment

### dispatch-api
| Var | Example |
|---|---|
| `DATABASE_URL` | `postgresql://aidlc_api:<pw>@postgres:5432/aidlc` |
| `GRANT_VERIFY_KEY_FILE` | `/etc/grant/grant-verify.pem` |
| `GATEWAY_CAPABILITIES_FILE` | `/etc/gateway/capabilities.json`, from ConfigMap `gateway-capabilities` that `up.sh` writes (booleans only). The API answers 422 for an agent the gateway cannot serve. It is a file, not a probe, because KEDA scales the gateway to zero |
| `ATTACH_URL` | `ws://localhost:8082/v1/terminal`, returned with each terminal ticket |

### dispatch-reconciler
| Var | Example |
|---|---|
| `DATABASE_URL` | `postgresql://aidlc_reconciler:<pw>@postgres:5432/aidlc` |
| `GRANT_SIGNING_KEY_FILE` | `/etc/grant/grant-signing.pem` |
| `OPENSANDBOX_URL` | `http://opensandbox-server.opensandbox-system/v1` |
| `OPENSANDBOX_API_KEY_FILE` | `/etc/opensandbox/api-key` |
| `GATEWAY_URL`, `INGEST_URL`, `GIT_URL`, `EGRESS_PROXY_URL` | passed to each runner |
| `GIT_PUSH_TOKEN` | from `git-push` |
| `TICK_SECONDS` | `2` |

The reconciler has no Kubernetes credential.

### dispatch-attach
| Var | Example |
|---|---|
| `DATABASE_URL` | `postgresql://aidlc_attach:<pw>@postgres:5432/aidlc` |
| `OPENSANDBOX_URL`, `OPENSANDBOX_API_KEY_FILE` | as for the reconciler |

### llm-gateway
| Var | Example |
|---|---|
| `GRANT_VERIFY_KEY_FILE` | `/etc/grant/grant-verify.pem` |
| `ANTHROPIC_API_KEY`, `OPENAI_API_KEY`, `KIRO_API_KEY` | from optional `provider-keys`; unset = canned answers (Kiro: unavailable) |
| `UPSTREAM_URL`, `OPENAI_UPSTREAM_URL` | `https://api.anthropic.com`, `https://api.openai.com` |
| `GATEWAY_CANNED_AVAILABLE` | `true` on kind: canned answers count as available so the real CLIs run end to end |

## Public API (port 8080, `Authorization: Bearer <tenant token>`)

| Call | Returns |
|---|---|
| `POST /v1/runs` + `Idempotency-Key` | 201 run (200 on replay, 422 on a changed body or an unavailable agent) |
| `GET /v1/runs/{id}`, `GET /v1/tasks/{id}` | views; a task carries `state`, `turns`, `branch`, `terminal`, `caps`, `result` |
| `POST /v1/tasks/{id}/turns` + `Idempotency-Key`, `{instruction, actor, interrupt}` | 202 `{turn_no, task}`; 409 for batch or closing tasks |
| `POST /v1/tasks/{id}/close` | 202; graceful |
| `POST /v1/tasks/{id}/cancel`, `POST /v1/runs/{id}/cancel` | 202; hard stop |
| `POST /v1/tasks/{id}/terminal`, `{actor, mode: control or view, takeover}` | 201 `{url, ticket, expires_in_s}`; 409 without a live sandbox, 403 control for a view-only tenant |
| `GET /v1/tasks/{id}/patch` | the newest cumulative patch |
| `GET /v1/runs/{id}/events`, `GET /v1/tasks/{id}/events` | SSE: `state` snapshots, then runner events with `turn_no`; `Last-Event-ID` resumes |

Task states: `queued`, `starting`, `working`, `idle`, `closing`, then `succeeded`, `failed`, `timed_out`, `cancelled`.

## Terminal WebSocket (port 8082)

First frame `{"type": "auth", "ticket": "<ticket>"}`. Then execd's PTY protocol unchanged: binary `0x01` stdout, `0x02` stderr, `0x03` replay (8-byte offset, then bytes) out; JSON `stdin`, `resize`, `signal` (or binary `0x00` stdin) in. Close codes: 4401 bad ticket, 4403 view only, 4404 no live sandbox, 4409 controlled by someone else (reason names them), 4410 evicted by a takeover.

## llm-gateway

`POST /v1/messages` (and `/count_tokens`) and `POST /v1/responses`, with the grant as `x-api-key` or `Authorization: Bearer`. A grant may call only its agent's wire API. `GET /v1/vendor-credentials/kiro` returns the Kiro key to a grant with `agent=kiro` and `vendor_key=true`. `GET /healthz` returns `GatewayHealth`: `{"ok", "upstreams": {wire: bool}, "vendor_keys": {agent: bool}}`.
