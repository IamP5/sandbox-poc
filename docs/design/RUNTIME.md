# Runtime contract (names every component agrees on)

One table per process. Change a name here first, then in code and manifests. The sandbox side of the transport (runner env, state file, ingest calls) is in [RUNNER-PROTOCOL.md](RUNNER-PROTOCOL.md).

## Namespaces and labels

| Name | Value |
|---|---|
| Control plane namespace | `aidlc-system` (PSS `restricted`) |
| OpenSandbox namespace | `opensandbox-system` (server, controller; Helm release `opensandbox`) |
| Sandbox namespace | `aidlc-os-sandboxes` (PSS `restricted`, default deny, gVisor required by admission policy) |
| Pools | One per `EgressProfile`, rendered from `contracts.EGRESS` into `deploy/opensandbox/20-pools.yaml`: `aidlc-runner` (label `aidlc.io/egress=sandbox`), `aidlc-runner-vendor` (`sandbox-vendor`, Kiro in both modes), `aidlc-runner-anthropic` (`sandbox-anthropic`), `aidlc-runner-openai` (`sandbox-openai`), `aidlc-runner-github` (`sandbox-github`), `aidlc-runner-stub` (`sandbox-stub`) |
| Sandbox metadata | `aidlc.io/attempt=t-<task_id>-a<n>` (`AttemptRef.name`), `aidlc.io/managed=true` |
| RuntimeClass | `gvisor` in the Pool template |

## Images (loaded into kind with `kind load docker-image`)

| Image | Built from | Entrypoints |
|---|---|---|
| `aidlc/dispatch:dev` | `deploy/images/dispatch.Dockerfile`, extras `server` | `python -m aidlc.dispatch.api`, `aidlc.dispatch.reconciler`, `aidlc.dispatch.attach`, `aidlc.egress_proxy`, `aidlc.broker.app` |
| `aidlc/agent-sandbox:dev` | `deploy/images/agent-sandbox.Dockerfile`, extras `runner` | the Pool image: `python -m aidlc.runner daemon` and `status`, plus `claude`, `copilot`, `codex`, `kiro-cli`, and `aidlc-stub-login` for the stub's sign-in at the terminal. The live path's ACP agents: `claude-agent-acp` 0.95.0 and `codex-acp` 2.2.2 (npm, global, each running the image's pinned CLI instead of the copy its package carries), `/opt/aidlc/copilot-acp/index.js` (ours, over `@github/copilot-sdk` 1.0.26), `kiro-cli acp`, and `python -m aidlc.runner.stub_acp` |
| `aidlc/git-server:dev` | `deploy/images/git-server.Dockerfile` | serves `/repos/<name>.git` over smart HTTP |
| `docker.io/nginxinc/nginx-unprivileged:1.30.6-alpine` | upstream | `package-mirror`, configured by the ConfigMap in `deploy/k8s/40-package-mirror.yaml` |
| `docker.io/opensandbox/*:release-1.1.1` | upstream | server, controller, execd, task-executor |

## Services

| Service | Port | Who calls it |
|---|---|---|
| `dispatch-api` (aidlc-system) | 8080 public API (NodePort 30080, host 8080), including the `aidlc.session.v1` socket | AIDLC app, browsers with a live ticket, local clients (`aidlc attach`, `aidlc acp`) |
| `dispatch-api` | 8081 ingest: `GET .../input`, the runner link `WS /internal/v1/attempts/{task_id}/{attempt_no}/link`, the report PUTs | runners: every call carries the grant and the attempt's link key |
| `dispatch-attach` (aidlc-system) | 8082 terminal WebSocket (NodePort 30082, host 8082) | browsers, with a ticket from dispatch-api |
| `egress-proxy` (aidlc-system) | 3128 Kiro, 3129 anthropic, 3130 openai, 3131 github; the Service is rendered from `EGRESS` into `deploy/opensandbox/30-egress.yaml` | each vendor pool on its own port only; CONNECT on 443 to that port's allowlisted hosts |
| `credential-broker` (aidlc-system) | 8083, TLS from the CA `up.sh` generates | runners in the pools whose `EGRESS` rule has `broker` (vendor, openai, github, stub), with the attempt grant. The browser posts a pasted key to `/v1/deposit`, through a port-forward on kind |
| `git-server` (aidlc-system) | 8080 | sandboxes clone (read only); reconciler pushes (Basic auth `publisher:<GIT_PUSH_TOKEN>`) |
| `package-mirror` (aidlc-system) | 8080: `/npm/` (registry.npmjs.org), `/maven2/` (repo.maven.apache.org/maven2), `/initializr/` (start.spring.io, not cached). Any other path is 404 | every sandbox pool (`egress_render.network_policy`). A caching nginx with its cache on the PVC `package-mirror-cache`. npm metadata is cached 10 min, keyed by `Accept`, and keeps its registry.npmjs.org tarball URLs, so lockfiles stay portable (npm's default `replace-registry-host` fetches them here); tarballs and Maven artifacts for a year, `maven-metadata.xml` 10 min. A stale copy is served while upstream fails |
| `postgres` (aidlc-system) | 5432 | api, reconciler, attach, credential-broker |
| `opensandbox-server` (opensandbox-system) | 80, `/v1` | reconciler and attach only (NetworkPolicy `server-clients`) |
| execd in each sandbox | 44772 | OpenSandbox server proxy only |
| task-executor in each sandbox | 5758 | OpenSandbox controller only |

## Secrets

| Secret (ns) | Keys | Mounted into |
|---|---|---|
| `grant-signing` (aidlc-system) | `grant-signing.pem` | reconciler only |
| `grant-verify` (aidlc-system) | `grant-verify.pem` | api (ingest), credential-broker |
| `postgres-auth` (aidlc-system) | `superuser`, `api`, `reconciler`, `attach`, `broker`, `demo-token-sha256` | postgres, api, reconciler, attach, credential-broker |
| `broker-kek` (aidlc-system) | `kek`, 32 random bytes | credential-broker only |
| `broker-tls` (aidlc-system) | `tls.crt`, `tls.key`, `ca.crt` | credential-broker only |
| `git-push` (aidlc-system) | `token` | git-server, reconciler |
| `opensandbox-api-key` (aidlc-system and opensandbox-system) | `api-key` | reconciler, attach, OpenSandbox server |

No model key exists anywhere: every real agent runs on its owner's own plan. No Secret is mounted into a sandbox. The grant and the link key reach it only in the env of the runner's execd start command, and the link key only in the attempt's first one. The pools that reach the broker mount the ConfigMap `broker-ca` (aidlc-os-sandboxes) at `/etc/aidlc/broker/ca.crt`. It holds only the public CA certificate.

## Environment

### dispatch-api
| Var | Example |
|---|---|
| `DATABASE_URL` | `postgresql://aidlc_api:<pw>@postgres:5432/aidlc` |
| `GRANT_VERIFY_KEY_FILE` | `/etc/grant/grant-verify.pem` |
| `ATTACH_URL` | `ws://localhost:8082/v1/terminal`, returned with each terminal ticket |
| `BROKER_DEPOSIT_URL` | `https://localhost:8083/v1/deposit`, returned with each deposit ticket. On kind it needs `kubectl -n aidlc-system port-forward svc/credential-broker 8083` |

### dispatch-reconciler
| Var | Example |
|---|---|
| `DATABASE_URL` | `postgresql://aidlc_reconciler:<pw>@postgres:5432/aidlc` |
| `GRANT_SIGNING_KEY_FILE` | `/etc/grant/grant-signing.pem` |
| `OPENSANDBOX_URL` | `http://opensandbox-server.opensandbox-system/v1` |
| `OPENSANDBOX_API_KEY_FILE` | `/etc/opensandbox/api-key` |
| `INGEST_URL`, `GIT_URL` | passed to each runner |
| `GIT_PUSH_TOKEN` | from `git-push` |
| `TICK_SECONDS` | `2` |

The reconciler has no Kubernetes credential. The rest of a runner's env comes from `egress_render.runner_env(rule)` for the attempt's pool, the same function the pool template's shell env is rendered from: `EGRESS_PROXY_URL` for its own proxy port, and `BROKER_URL` and `BROKER_CA_FILE` only where the rule allows the broker. [RUNNER-PROTOCOL.md](RUNNER-PROTOCOL.md) lists the runner's env.

### dispatch-attach
| Var | Example |
|---|---|
| `DATABASE_URL` | `postgresql://aidlc_attach:<pw>@postgres:5432/aidlc` |
| `OPENSANDBOX_URL`, `OPENSANDBOX_API_KEY_FILE` | as for the reconciler |

### credential-broker
| Var | Example |
|---|---|
| `DATABASE_URL` | `postgresql://aidlc_broker:<pw>@postgres:5432/aidlc` |
| `BROKER_KEK_FILE` | `/etc/broker-kek/kek` |
| `GRANT_VERIFY_KEY_FILE` | `/etc/grant/grant-verify.pem` |
| `BROKER_TLS_CERT`, `BROKER_TLS_KEY` | `/etc/broker-tls/tls.crt`, `/etc/broker-tls/tls.key`; unset = plain HTTP |
| `BROKER_PORT` | `8083` |
| `BROKER_CORS_ORIGINS` | comma-separated origins allowed to post a deposit from a browser; unset on kind |

### Sandbox toolchains (agent image)

The image sets these, and lists their names in `AIDLC_TOOLCHAIN_ENV`. The runner passes exactly those names to the agent and the verify commands, beneath its own and the vendor's env (`Config.tool_env`). The owner's terminal gets them as container env.

| Var | Value |
|---|---|
| `NPM_CONFIG_REGISTRY` | `http://package-mirror.aidlc-system:8080/npm/` |
| `MVNW_REPOURL` | `http://package-mirror.aidlc-system:8080/maven2`, where the Maven Wrapper fetches Maven |
| `MAVEN_ARGS` | `-gs /etc/maven/settings.xml -Dmaven.repo.local=/workspace/home/.m2/repository`: a mirror of `*` to `/maven2`, for `mvn` and for the Maven a wrapper downloads, and a local repository inside the workspace volume (Java takes its home from passwd, not `$HOME`) |
| `NPM_CONFIG_UPDATE_NOTIFIER` | `false`: no update notice on every npm command |
| `SPRING_INITIALIZR_URL` | `http://package-mirror.aidlc-system:8080/initializr` |
| `JAVA_HOME` | `/opt/java/openjdk` (Temurin 25) |
| `CHROME_BIN` | `/usr/local/bin/google-chrome`, a wrapper that runs Playwright's headless Chromium with `--no-sandbox` |
| `PLAYWRIGHT_BROWSERS_PATH` | `/opt/ms-playwright` |
| `NODE_PATH` | `/usr/local/lib/node_modules`, so a script can `require('playwright')` |
| `NG_CLI_ANALYTICS` | `false` |

What agents read about it is `deploy/images/sandbox-environment.md`, at `/etc/aidlc/ENVIRONMENT.md` and as Claude Code's managed memory `/etc/claude-code/CLAUDE.md`. TASK.md points at it.

## Public API (port 8080, `Authorization: Bearer <tenant token>`)

`X-Actor: <person>` names the person behind a call, and `X-Actor-Admin: true` marks a tenant admin. Without `X-Actor` the caller is the app itself. A subscription task obeys owner-only rules (`domain.SUBSCRIPTION_RULES`): follow-up, interrupt, resume and every terminal act are the owner's alone, close and cancel are the owner's or an admin's, and reads are open to the tenant. Others get 403 `not_owner`.

| Call | Returns |
|---|---|
| `POST /v1/runs` + `Idempotency-Key` | 201 run (200 on replay, 422 on a changed body, or on a real agent with `"auth": "none"`: we hold no model key). A task may carry `live: {mode, permission_timeout_s}`: the first mode (default `ask` when interactive, `auto` for batch) and how long a request waits on a person (30 s to 8 h, default what the turn has left) |
| `GET /v1/tasks?owner=me&limit=50` | `{tasks}`: the X-Actor's work tasks, newest first, `limit` 1 to 200. Each is a summary: `id`, `run_id`, `key`, `owner`, `state`, `needs`, `blocker`, `agent{kind, auth, stub_in_session}`, the desired `mode`, `title` (turn 1's first line, at most 120 characters), `turns`, `created_at`, `updated_at`, `finished_at`, `branch`. `owner=me` is the only filter |
| `GET /v1/runs/{id}`, `GET /v1/tasks/{id}` | views; a task carries `owner`, `state`, `turns`, `branch`, `terminal`, `caps`, `result`, `blocker`, and `needs: "answer"` while the agent waits on a person. `caps.live` is the agent's `LiveCaps`, or null for an enrollment |
| `POST /v1/tasks/{id}/live`, `{}` | 201 `{url, ticket, expires_in_s: 60}`: a single-use ticket for a browser's session socket. Needs READ |
| `WS /v1/tasks/{id}/live`, subprotocol `aidlc.session.v1` | the live session socket, below |
| `POST /v1/tasks/{id}/commands`, `{id, cmd}` | 202 with the `Receipt`, or the refusal's status with `{error, detail, receipt}`: 403 `not_owner`; 409 `not_driver`, `batch`, `refused`, `not_running`, `already_answered`, `expired`; 422 `steer_unsupported`, `unsupported`, `bad_answer`; 404 `unknown_request`. Resending a command id returns the same receipt |
| `POST /v1/tasks/{id}/turns` + `Idempotency-Key`, `{instruction, interrupt}` | 202 `{turn_no, task}`. An alias of the `send` command with `queue` or `interrupt`, the key as its command id, so it also takes the driver lease and gets the same refusals |
| `POST /v1/tasks/{id}/resume` | 202; the owner re-runs a blocked turn now; 409 once the task is finished |
| `POST /v1/tasks/{id}/close` | 202; graceful |
| `POST /v1/tasks/{id}/cancel`, `POST /v1/runs/{id}/cancel` | 202; hard stop |
| `POST /v1/tasks/{id}/terminal`, `{mode: control or view, takeover}` | 201 `{url, ticket, expires_in_s}`; 409 without a live sandbox, 403 control for a view-only tenant |
| `GET /v1/tasks/{id}/patch` | the newest cumulative patch |
| `GET /v1/runs/{id}/events`, `GET /v1/tasks/{id}/events` | SSE: `state` snapshots, then runner events with `turn_no`; `Last-Event-ID` resumes |
| `PUT /v1/admin/subscriptions/{agent}`, `{enabled, allow_batch, attest_anthropic_commercial_terms}` | 200; admin only. Enabling `claude_code` needs the attestation |
| `GET /v1/subscriptions` | the actor's card per agent: connect method, whether the tenant enabled it, consent, seat state, generation, the last four characters of a pasted key. Never a value |
| `GET /v1/subscriptions/{agent}/disclosure` | `{version, bullets, vendor_terms_url, stored, batch, max_live}` |
| `PUT /v1/subscriptions/{agent}/consent`, `{version}` | 200; 409 `stale_disclosure` for an old version |
| `POST /v1/subscriptions/{agent}/enroll` + `Idempotency-Key` | 201 task; a session with no repo and no turn where the owner runs the vendor's login (Codex, stub) |
| `POST /v1/subscriptions/{agent}/deposit-ticket` | 201 `{url, ticket, expires_in_s: 300}`; the browser posts `{ticket, value}` to `url` (Copilot, Kiro) |
| `DELETE /v1/subscriptions/{agent}[?owner=]` | 202 `{shredded, cancelled}`; shreds the sealed row and hard-cancels the owner's live tasks of that agent. An admin names any `owner` |
| `GET /v1/subscriptions/{agent}/audit[?owner=]` | the seat's `credential_audit` rows, never values |

A subscription task the API refuses to start gets `{"error": code}`: 422 `subscription_needs_user`, 403 `subscription_disabled` or `batch_disabled`, 409 `consent_required`, `seat_not_connected` or `seat_expired`.

Task states: `queued`, `starting`, `awaiting_credential`, `working`, `blocked`, `idle`, `closing`, then `succeeded`, `failed`, `timed_out`, `cancelled`. `awaiting_credential` and `blocked` occur only on a subscription.

## Live session socket (port 8080)

`wss://<api>/v1/tasks/{task_id}/live`, offered with subprotocol `aidlc.session.v1`. The frames are pydantic models in `src/aidlc/live_protocol.py`.

- **Auth.** A browser sends `{"type": "auth", "ticket": "<ticket>"}` first, with a ticket from `POST /v1/tasks/{id}/live`. A non-browser client sends `Authorization: Bearer <tenant token>` and `X-Actor` on the upgrade.
- **Subscribe.** `{"type": "subscribe", "after": <cursor or null>, "client_id": "..."}`. The server answers one `snapshot` (a `SessionSnapshot` as of `high_water`), every durable `event` after the cursor up to `high_water`, then `synced`. Each request in the snapshot carries `tool_kind` and `rule_prefix`, so a client that never saw its `request.opened` can still say what an "allow always" stores, or leave it out when `rule_prefix` is null. More than 10,000 events behind, it sends the snapshot and `error lagged` instead of the replay. The client then shows an elision mark (`…`) where a text stream skips history, and goes on from what arrives.
- **Live frames.** `event` (a durable row, with `id` as the cursor), `delta` (ephemeral text, merged with `agent.text` and `agent.thought` by `(stream, offset)`), `state` (the task view), `control` (the driver lease changed hands), `receipt` (one per command), `error`, `pong`.
- **Commands.** `{"type": "command", "id": "<ULID>", "cmd": {...}}`, where `cmd.kind` is `send` (`dispatch`: `queue`, `steer` or `interrupt`), `answer` (`option_id` or `decision`: `allow_once`, `allow_always`, `deny` with a `reason`, or `answer` with `values`), `interrupt`, `configure` (`mode`, `model`), `take_control` or `release`. A receipt means the intent is committed, not acted on. The agent's action shows up as an event.
- **Driver lease.** Every command but `release` needs the lease. A free or expired lease goes to the sender. It lasts 30 s, renewed by each of the holder's commands and every 10 s by any of their open sockets. `take_control` needs the TAKEOVER act and moves it.
- **Close codes.** 4400 a bad frame or the wrong subprotocol, 4401 a bad ticket or token, 4403 not allowed to read this task, 4404 unknown task. A finished task does not close the socket.

`GET /v1/tasks/{id}/events` stays the SSE feed of the durable lane, without deltas.

## Tables for live sessions

Each table has one writer, enforced by column grants in `db/schema.sql`.

| Table or column | Writer | What it holds |
|---|---|---|
| `task.settings`, `task.settings_rev` | api | the `LiveSettings` a person wants, and a rev bumped by each change |
| `attempt.settings_applied_rev` | ingest | the highest rev the runner reported applied (`session.settings`) |
| `attempt.link_key_sha256` | reconciler | the SHA-256 of the link key it put in the runner's env at StartRunner. Ingest checks every call against it |
| `attempt.link_epoch` | ingest | bumped by each runner link. An older link closes 4409 |
| `turn.interrupt_requested_at` | api | a bare interrupt of that turn |
| `steer` | api inserts, ingest sets `delivered_at`, `delivered_attempt` | a message for the running turn |
| `permission_request` | ingest | `request.opened` and `request.resolved`, projected in the same transaction as the event rows. Its fate (`pending`, `answered`, `resolved`, `expired`) is derived, never stored |
| `permission_answer` | api, append-only | a person's answer, keyed by request, so the first answer wins |
| `allow_rule` | api, append-only | a person's "allow always", kept across attempts: `tool_kind`, and in `title_prefix` the request's `rule_prefix` (its command, path or URL) |
| `driver_lease` | api | who drives the task, and until when |
| `live_command` | api, append-only | every command, accepted or refused: its receipt, actor and client id |
| `live_ticket` | api | single-use 60 s session-socket tickets, hash only |

Two NOTIFY channels are new: `task_live` carries deltas across replicas (one delta of up to 4096 characters per payload), and `driver_lease` tells sockets and dispatch-attach that the driver changed.

## Terminal WebSocket (port 8082)

First frame `{"type": "auth", "ticket": "<ticket>"}`. Then execd's PTY protocol unchanged: binary `0x01` stdout, `0x02` stderr, `0x03` replay (8-byte offset, then bytes) out; JSON `stdin`, `resize`, `signal` (or binary `0x00` stdin) in. Close codes: 4401 bad ticket, 4403 view only or not allowed for this person (attach runs `authorize` again at redeem, and refuses control while another person holds the driver lease), 4404 no live sandbox, 4409 controlled by someone else (reason names them), 4410 evicted by a takeover or because the driver lease moved to another person.

## credential-broker (port 8083, TLS)

The only process that can decrypt a stored seat credential. It never calls a vendor. The seat always comes from the grant or the deposit ticket, never from a parameter.

| Call | Auth | Returns |
|---|---|---|
| `POST /v1/seat/checkout` | the attempt grant as `Authorization: Bearer` | `{generation, state, material}`; 409 `seat_busy`, `seat_not_connected`, `seat_expired` or `seat_revoked`; 410 `attempt_not_live` |
| `POST /v1/seat/checkin`, `{base_generation, material}` | grant | `{generation}`; 409 `stale_generation` or `not_holder` |
| `POST /v1/seat/expired`, `{generation}` | grant | `{generation, state}` |
| `POST /v1/deposit`, `{ticket, value}` | the single-use deposit ticket | 201 `{agent, state, generation}`; 401 `invalid_ticket`, 410 `ticket_used` or `ticket_expired` |
| `GET /healthz` | none | `{"ok": true}` |

It refuses a grant for `claude_code`, or for any profile whose storage is not `sealed`, before it touches the database.
