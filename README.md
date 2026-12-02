# AIDLC cloud agents: coding agents in isolated Kubernetes sandboxes

A proof of concept that runs Claude Code, GitHub Copilot, Codex and Kiro as live, steerable sessions in gVisor sandboxes on Kubernetes, with a network allowlist per vendor and no model key held by the platform.

AIDLC is a collaborative app where a team keeps its specs and tasks, modeled on AWS AI-DLC ([awslabs/aidlc-workflows](https://github.com/awslabs/aidlc-workflows)). This repository is the cloud-agent backend for that app. A tech lead or developer starts a task with one of the four agent CLIs, follows the agent live, sends follow-up instructions, and opens a terminal into the same sandbox. Every turn lands as a commit on the branch `aidlc/<task_id>`, and batch fan-out with nobody watching uses the same API. Everything runs on a local kind cluster, and scripts prove each isolation layer on that cluster.

## Architecture

```mermaid
flowchart LR
  client["AIDLC app, aidlc CLI, or Zed over ACP"] -- "REST, SSE, WS aidlc.session.v1" --> api["dispatch-api<br/>public :8080, ingest :8081"]
  term["browser terminal"] -- "WS + single-use ticket" --> att["dispatch-attach :8082"]
  api --> pg[("Postgres<br/>one role per writer")]
  att --> pg
  rec["dispatch-reconciler<br/>lifecycle and publisher"] --> pg
  rec -- "claim warm sandbox, start runner, delete" --> os["OpenSandbox server"]
  att -- "PTY" --> os
  subgraph pools["Sandbox pools: gVisor, default-deny NetworkPolicy, one pool per egress profile"]
    box["runner daemon + agent CLI<br/>Claude Code, Copilot, Codex, Kiro"]
  end
  os -- "execd" --> box
  box -- "link WS, turn reports" --> api
  box -- "npm, Maven" --> mirror["package-mirror"]
  box -. "vendor pools only, one port each" .-> px["egress-proxy<br/>CONNECT allowlist"]
  px -. "the owner's plan, 443" .-> vendor["agent vendor"]
  box -. "stored seats only, TLS" .-> br["credential-broker<br/>AES-256-GCM, KEK"]
  br --> pg
  rec -- "one commit per turn" --> git["git-server<br/>branch aidlc/task_id"]
```

The full set of diagrams, with sequence flows and the secret map, is one page: [docs/architecture/index.html](docs/architecture/index.html). [docs/design/DESIGN.md](docs/design/DESIGN.md) explains each choice.

## Technical highlights

- **gVisor is enforced at admission, not just configured.** Every pool template sets `runtimeClassName: gvisor`, and a ValidatingAdmissionPolicy ([deploy/k8s/55-require-gvisor.yaml](deploy/k8s/55-require-gvisor.yaml)) rejects any pod in `aidlc-os-sandboxes` without it. Pods run under Pod Security `restricted` as uid 10001, with all capabilities dropped, the RuntimeDefault seccomp profile, and no service account token.
- **Each sandbox pool has its own network allowlist.** Six pools, one per egress profile, get default-deny NetworkPolicies generated from `EGRESS` in [src/aidlc/contracts.py](src/aidlc/contracts.py) by `python -m aidlc.egress_render`, and `up.sh` refuses to deploy files that drifted. A vendor pool leaves the cluster only through its own allowlisting CONNECT port on `egress-proxy`. Packages come from a caching `package-mirror` that answers any other path with 404.
- **The platform holds no model key.** Every real agent runs on its owner's own vendor plan. Stored credentials are sealed by `credential-broker` with AES-256-GCM envelope encryption, and the seat is bound as AAD, so a row copied to another seat does not decrypt. A Claude sign-in is typed at the sandbox terminal each session and never stored, and the `aidlc-runner-anthropic` pool has no route to the broker. The runner makes itself undumpable, so the agent's uid cannot read the runner's link key.
- **Isolation is tested from inside the sandboxes.** [scripts/check-isolation.sh](scripts/check-isolation.sh) prints `PASS` or `FAIL` for each guardrail: admission rejects privileged and non-gVisor pods, a sandbox cannot reach another sandbox's execd, the OpenSandbox server, Postgres, the apiserver or the internet, and each vendor pool reaches only that vendor's hosts.
- **The lifecycle survives crashes and duplicate creates.** OpenSandbox generates sandbox ids and has no idempotency key, so the reconciler lists by label before it creates, binds a sandbox once, mints the credential only after the bind, and deletes strays. All lifecycle rules are pure functions, and a property-based simulator ([tests/test_domain_sim.py](tests/test_domain_sim.py)) drives them through random crashes, lost create responses and list lag.
- **An end-to-end suite runs against the real cluster.** [scripts/e2e.py](scripts/e2e.py) covers fan-out under quota, interactive sessions, terminals with takeover and audit, a reconciler crash, a sandbox lost mid-turn, live permission prompts, and the subscription flows through credential-broker. Each turn report becomes a commit with a fixed tree, parent, author and date, so publishing again is a no-op.

## Tech stack

- Python 3.12, FastAPI, uvicorn, asyncpg, Pydantic, and `cryptography`
- PostgreSQL 17
- Kubernetes on kind, gVisor, OpenSandbox 1.1.1 from its Helm chart, NetworkPolicies, and ValidatingAdmissionPolicy
- Agent Client Protocol (ACP) to drive the agent CLIs, and a WebSocket session protocol, `aidlc.session.v1`
- Angular 22 and TypeScript for the demo web app in `web/app/`
- pytest with Hypothesis for unit and property tests

## Design documents

- Architecture diagrams, one page to open in a browser: [docs/architecture/index.html](docs/architecture/index.html). `node scripts/check_diagrams.mjs` renders each one.
- Design and the reasons behind it: [docs/design/DESIGN.md](docs/design/DESIGN.md)
- Names, ports, Secrets, env vars and the API: [docs/design/RUNTIME.md](docs/design/RUNTIME.md)
- The sandbox's side of the protocol: [docs/design/RUNNER-PROTOCOL.md](docs/design/RUNNER-PROTOCOL.md)
- Research and spikes: [docs/research/](docs/research/). `08` covers the agent CLIs, and `09` covers OpenSandbox as measured on this cluster.
- Agents on each developer's own vendor plan: [docs/design/SUBSCRIPTIONS.md](docs/design/SUBSCRIPTIONS.md)
- The design arenas and how each shape was picked: [docs/design/arena-opensandbox/](docs/design/arena-opensandbox/), and for live sessions [docs/design/arena-live/SYNTHESIS.md](docs/design/arena-live/SYNTHESIS.md)
- Decision log for the build: [decisions.tsv](decisions.tsv)

## Run the PoC on kind

You need Docker Desktop (6 CPUs and 8 GB of memory are enough), `kind`, `kubectl`, `helm`, and `uv`.

1. Start everything:

   ```bash
   ./scripts/up.sh
   ```

   The script does the following, and you can run it again after any code change:
   - Creates the `agent-sandbox` cluster.
   - Installs gVisor, and OpenSandbox 1.1.1 from its pinned Helm chart.
   - Builds and loads the images. The agent image carries all four CLIs.
   - Generates Secrets into `.local/`, including credential-broker's KEK and a TLS CA only this cluster trusts.
   - Deploys the stack with one sandbox pool per egress profile. Pools, their NetworkPolicies and the proxy ports are rendered from `EGRESS` in `src/aidlc/contracts.py`. After changing `EGRESS` or `deploy/opensandbox/pool-template.yaml`, run `uv run python -m aidlc.egress_render`; `up.sh` refuses to deploy files that drifted.
   - Prints the API URL, the terminal URL, and the demo tenant token.

2. Check the sandbox guardrails:

   ```bash
   ./scripts/check-isolation.sh
   ```

   Every line reads `PASS`. The script checks these guardrails:
   - Pod Security and an admission policy reject privileged pods and pods without gVisor.
   - A sandbox reaches only DNS, git-server, ingest and package-mirror, plus its own pool's proxy port and credential-broker where its pool allows. It cannot reach another sandbox's execd, the OpenSandbox server, Postgres, the apiserver or the internet.
   - Every pool gets npm metadata from package-mirror, and the mirror answers any other path 404, so it is no open proxy.
   - A sandbox cannot open the live client socket: not on the public API, not on its NodePort, and ingest has no such route.
   - Only the reconciler can reach the OpenSandbox server.
   - The Kiro pool gets out only through the allowlisting egress proxy.
   - Each subscription pool reaches only its own proxy port, and only that vendor's hosts through it. The anthropic pool cannot reach credential-broker.

3. Run the end-to-end suite:

   ```bash
   uv run --with websockets python scripts/e2e.py
   ```

   The suite covers these scenarios:
   - Fan-out under the tenant quota, and warm-pool start latency.
   - Idempotent dispatch.
   - A full interactive session: live events, a follow-up, a terminal with a viewer, takeover and audit, then close.
   - Interrupt, cancel, timeout, agent and infra failures, a reconciler crash, and a sandbox lost mid-turn.
   - `plan_only`: a real agent with no plan behind it is refused, since we hold no model key.
   - `toolchains`: in a sandbox, the verify step creates, builds, tests and serves an Angular app and screenshots it with Playwright, then builds, tests and runs a Spring Boot app from Spring Initializr. Every package comes through package-mirror. It prints `INFO  toolchains:` timings, which drop sharply once the mirror's cache is warm.
   - Live sessions with the stub over the `aidlc.session.v1` socket. Each scenario's tasks are cancelled when it ends, pass or fail, so none leaks into the next:
     - `live_stream`: deltas arrive before the turn ends and add up to the durable text.
     - `live_permission`: a prompt survives a reconnect, is answered once, and a deny writes nothing.
     - `live_interrupt` and `live_stuck`: interrupt within 2 s, and the kill-and-respawn of an agent that ignores it.
     - `live_steer` and `live_settings`: a steer lands in the turn's commit, and plan mode writes nothing.
     - `live_driver`: one driver, `take_control`, and the terminal following the lease.
     - `live_cp_restart` and `live_lost`: a prompt that survives a dispatch-api restart, and one that expires with a lost sandbox.
     - `live_batch`, `live_timeout` and `live_leaks`: batch on the same path, a prompt nobody answers, and a split secret that stays redacted.
     - `live_local_client` and `live_acp_bridge`: `aidlc attach --plain` and `aidlc acp` drive a turn and answer its prompt.

     The run ends with `INFO  timing:` lines for the measured latencies.
   - Subscriptions with the stub profiles: enroll at the terminal, checkout and rotation through credential-broker, a limit and an expired sign-in that block and re-run, owner-only rules, the Claude-shaped sign-in that must reach nothing of ours, and revoke.

   The last line reads `all checks passed`. To run one scenario, name it: `uv run --with websockets python scripts/e2e.py interactive`.

   To run only the subscription checks, name their scenarios. They need no vendor account:

   ```bash
   uv run --with websockets python scripts/e2e.py broker_tls sub_enroll sub_work sub_in_session sub_revoke
   ```

   Each run uses a new person as the seat owner. `sub_work`, `sub_in_session` and `sub_revoke` run `sub_enroll` first when that person has no connected seat, so each one also runs alone.

4. Run the unit tests. The Postgres-backed tests need a database on port 55432:

   ```bash
   docker run -d --rm --name aidlc-pg-test -e POSTGRES_PASSWORD=pw -p 55432:5432 postgres:17-alpine
   ```

   ```bash
   uv run pytest -q
   ```

## Start and steer a session by hand

```bash
TOKEN=$(cat .local/demo-token)
```

```bash
curl -s localhost:8080/v1/runs -H "Authorization: Bearer $TOKEN" -H "Idempotency-Key: demo-1" -H 'Content-Type: application/json' -d '{"tasks":[{"key":"orders","repo":{"name":"demo"},"instruction":"Add an orders module with a test.","verify_commands":["python -m pytest -q"],"interactive":true,"agent":{"kind":"claude_code"}}]}'
```

Follow it, with the task `id` from the response:

```bash
curl -N localhost:8080/v1/tasks/<task-id>/events -H "Authorization: Bearer $TOKEN"
```

Send a follow-up:

```bash
curl -s localhost:8080/v1/tasks/<task-id>/turns -H "Authorization: Bearer $TOKEN" -H "Idempotency-Key: msg-1" -H "X-Actor: alice" -H 'Content-Type: application/json' -d '{"instruction":"Also add refunds."}'
```

Ask for a terminal ticket. The response has the WebSocket URL and a single-use ticket, which the client sends as its first frame, `{"type":"auth","ticket":"..."}`:

```bash
curl -s localhost:8080/v1/tasks/<task-id>/terminal -H "Authorization: Bearer $TOKEN" -H "X-Actor: alice" -H 'Content-Type: application/json' -d '{"mode":"control"}'
```

Close the session. Its final snapshot, edits made in the terminal included, becomes the last commit:

```bash
curl -s -X POST localhost:8080/v1/tasks/<task-id>/close -H "Authorization: Bearer $TOKEN"
```

Leave out `interactive` for a batch task: it closes itself after turn 1 and publishes only if that turn succeeded.

## Drive a session live

Install the local client, then save the server, the token and your name. On kind, dispatch-api trusts the name as `X-Actor`:

```bash
uv tool install '.[client]'
aidlc login --server http://localhost:8080 --token @.local/demo-token --actor alice
```

Start an interactive task as above, then attach to it. Type to send a turn. Digits answer a permission prompt, Esc interrupts, Shift-Tab cycles the mode, and `/help` lists the rest:

```bash
aidlc attach <task-id>
```

`aidlc attach <task-id> --watch` only watches. `--plain` reads commands from stdin and prints lines, for scripts.

Open the task sandbox's shell in your terminal, the same shell the agent works in. On a subscription task, this is where you sign in, for example with `claude auth login --claudeai`. Ctrl-] detaches and leaves the shell running:

```bash
aidlc shell <task-id>
```

`--view` only watches, and `--takeover` takes control from another of your own terminals.

To drive the task from Zed or another ACP editor, add a custom agent that runs `aidlc acp`. In Zed's `settings.json`:

```json
{
  "agent_servers": {
    "AIDLC": { "type": "custom", "command": "aidlc", "args": ["acp", "<task-id>"], "env": {} }
  }
}
```

The bridge replays the task's history when the editor loads the session, and it shows the agent's permission prompts as the editor's own. The app uses the same protocol, `aidlc.session.v1`, through `POST /v1/tasks/{id}/live` and `WS /v1/tasks/{id}/live` ([RUNTIME.md](docs/design/RUNTIME.md)).

## Run a task on a subscription with the stub

The stub has two subscription profiles. With `"auth": "subscription"` it is a stored, enrolled seat, like Codex. With `"stub_in_session": true` as well, it signs in at the terminal and stores nothing, like Claude. Every call names a person in `X-Actor`.

1. Switch the stub on as a tenant admin:

   ```bash
   curl -s -X PUT localhost:8080/v1/admin/subscriptions/stub -H "Authorization: Bearer $TOKEN" -H "X-Actor: admin" -H "X-Actor-Admin: true" -H 'Content-Type: application/json' -d '{"enabled":true}'
   ```

2. Read the disclosure version, then accept it as the owner:

   ```bash
   curl -s localhost:8080/v1/subscriptions/stub/disclosure -H "Authorization: Bearer $TOKEN" -H "X-Actor: alice"
   ```

   ```bash
   curl -s -X PUT localhost:8080/v1/subscriptions/stub/consent -H "Authorization: Bearer $TOKEN" -H "X-Actor: alice" -H 'Content-Type: application/json' -d '{"version":"<version>"}'
   ```

3. Start an enrollment. The response is a task that waits in `awaiting_credential`:

   ```bash
   curl -s -X POST localhost:8080/v1/subscriptions/stub/enroll -H "Authorization: Bearer $TOKEN" -H "X-Actor: alice" -H "Idempotency-Key: enroll-1"
   ```

4. Open that task's terminal as `alice`, as in the section above, and sign in with a fake token. The enrollment ends itself once credential-broker has sealed it:

   ```bash
   echo stub-rt-FAKE-1234 | aidlc-stub-login --enroll
   ```

5. Start work on the seat with `"agent": {"kind": "stub", "auth": "subscription"}` and `X-Actor: alice`. The markers `[stub:limit]`, `[stub:401]` and `[stub:rotate]` make the stub hit its plan's limit, refuse the sign-in, or rotate its credential.

For the Claude-shaped profile, do steps 1 and 2, skip the enrollment, and start the task with `"agent": {"kind": "stub", "auth": "subscription", "stub_in_session": true}`. Turn 1 waits in `awaiting_credential` until you sign in at the task's terminal:

```bash
echo sk-ant-oat-FAKE-1234 | aidlc-stub-login
```

Revoke the seat with `curl -s -X DELETE localhost:8080/v1/subscriptions/stub -H "Authorization: Bearer $TOKEN" -H "X-Actor: alice"`.

## Run spec tasks from a web page (PACO demo)

`web/app/` is a PACO-style Angular app. You pick a task from the spec's backlog, or write your own, and pick who runs it: Claude Code, GitHub Copilot, Codex, Kiro, or the stub. Each task becomes a live cloud session in auto mode, listed in a t3code-style sidebar, with a chat per session at `/s/<task id>`. The chat streams the agent's text and thoughts, folds its tool calls into work rows with diffs and command output, and shows plans, permission prompts, questions, mode and model switches, steers (Enter while a turn runs), queued messages (Cmd/Ctrl+Enter) and interrupts.

Build it once with Node 22 or later, then start the demo server:

```bash
(cd web/app && npm ci && npm run build)
uv run python scripts/paco_demo.py
```

Open http://localhost:8090. The server serves `web/app/dist/app/browser` and forwards `/api/*` to dispatch-api with the demo token and `X-Actor: alice`, so neither reaches the browser. It adds `X-Actor-Admin: true` only on `/api/v1/admin/*`, which the page calls when you switch a vendor on for the tenant. The page opens each session's socket and terminal itself, with single-use tickets. Pass `--actor bob --port 8092` to watch the same sessions as a second person and take control of one.

To work on the app, keep the demo server running and serve the app with live reload on http://localhost:4200. `proxy.conf.json` sends `/api`, `/deposit`, `/whoami` and `/stub-oauth` to the demo server:

```bash
(cd web/app && npm start)
```

`npm test -- --watch=false` runs the unit tests: the session reducer, the timeline rows, the terminal sign-in parser, markdown blocks, and the chat page over a scripted socket.

Each provider connects its own way, as its `Connect` kind in `SUBSCRIPTIONS` says:

- **Claude Code** signs in per session. Once the session waits in `awaiting_credential`, **Connect** runs `claude auth login --claudeai` in the task's sandbox terminal and shows Anthropic's sign-in link. Paste the code Anthropic shows you, and the page types it into that CLI through the terminal relay. The code never reaches PACO's API, and the sign-in stays in the sandbox.
- **Codex** enrolls once. The page starts an enrollment session, runs `codex login --device-auth` in its terminal, and shows OpenAI's device page with the one-time code. The runner seals the result in credential-broker.
- **Copilot** and **Kiro** take a pasted key. The page gets a deposit ticket from the API and sends the key with it to credential-broker. The real app posts it from the browser straight to the broker. The broker's TLS comes from a CA only the cluster trusts (`.local/broker-ca.pem`), so here the demo server relays it on `/deposit` and neither logs nor keeps it. Port-forward the broker first: `kubectl -n aidlc-system port-forward svc/credential-broker 8083`.

A provider whose tenant switch is off offers **Enable for tenant** (Claude asks you to attest Anthropic's commercial terms), then its disclosure to consent to. To rehearse without an account, pick a stub: **Stub agent** needs no sign-in, **Stub · fake plan** signs in at the terminal like Claude (`/stub-oauth` on the demo server plays Anthropic's page), and **Stub · enrolled seat** enrolls like Codex with any fake token. The stubs add `[stub:stream] [stub:slow] [stub:ask]` to the instruction, so a session streams, takes about 30 s, and asks before it writes when the mode asks.

## Agents and keys

`agent.kind` accepts `stub`, `claude_code`, `copilot`, `codex` and `kiro`.

- The **stub** is a fake ACP agent (`stub_acp`). By default (`"auth": "none"`) it calls no model and needs no sign-in. Markers in the instruction pick its behaviour, such as `[stub:fail]`, `[stub:ask]`, `[stub:stream]` or `[stub:slow]`. [RUNNER-PROTOCOL.md](docs/design/RUNNER-PROTOCOL.md) lists them all. With `"auth": "subscription"` it rehearses a plan: enrolled and stored like Codex, or, with `"stub_in_session": true`, signed in at the terminal like Claude.
- **Claude Code, Copilot, Codex and Kiro** run only on the task owner's own plan (`"auth": "subscription"`, the default for them). We hold no model key and proxy no model traffic: each agent talks to its vendor through its own pool's allowlisting `egress-proxy` port. The tenant switches each vendor on, and each person consents and connects their plan. [SUBSCRIPTIONS.md](docs/design/SUBSCRIPTIONS.md) has the flows. No real Kiro run was made during the build, so its dialect is unverified.

## What a sandbox can build

The agent image carries Node 22 with the Angular CLI, Temurin JDK 25 with Maven 3.9, and Playwright with headless Chromium. A sandbox has no internet, so packages come from `package-mirror` in `aidlc-system`. It is a caching nginx in front of npm, Maven Central and Spring Initializr, and every pool's NetworkPolicy allows it. The image points npm, Maven and the Maven Wrapper at it, so `npm install`, `ng new`, `mvn` and `./mvnw` work unchanged. Gradle does not: its wrapper downloads from a host the mirror does not serve.

The runner passes only the env vars the image names in `AIDLC_TOOLCHAIN_ENV` to the agent and the verify commands. Agents read `/etc/aidlc/ENVIRONMENT.md` ([deploy/images/sandbox-environment.md](deploy/images/sandbox-environment.md)): how to scaffold, build, test, run a dev server in the background and look at it with Playwright. [RUNTIME.md](docs/design/RUNTIME.md) lists the mirror's routes and the env.

## Repository layout

| Path | Contents |
|---|---|
| `src/aidlc/contracts.py` | The runner contract and the agent registry (`AGENTS`) |
| `src/aidlc/dispatch/domain.py` | The lifecycle as pure functions: `decide`, `directives_for`, `turn_deadline`, `admit` |
| `src/aidlc/dispatch/live_domain.py` | The live session's pure rules: `plan_command`, `ingest_rows`, request and steer fates, `allow_rule_for` |
| `src/aidlc/dispatch/` | `store.py`, `live_store.py` (the live session's SQL and ingest's side of the link), `api.py` (public API, ingest and the `Hub`), `live.py` (the runner link and the session socket), `reconciler.py`, `opensandbox_backend.py`, `attach.py` (terminals), `publisher.py` |
| `src/aidlc/runner/` | The sandbox daemon, the link, the ACP driver and vendor dialects, the permission broker, and the stub agent and its login |
| `src/aidlc/live_protocol.py`, `src/aidlc/client/` | The `aidlc.session.v1` protocol, and the `aidlc` client: `login`, `attach`, `acp` |
| `src/aidlc/egress_proxy.py` | The allowlisting CONNECT proxy, one listener per vendor pool |
| `src/aidlc/egress_render.py` | Renders pools, their NetworkPolicies and the proxy Service from `EGRESS` |
| `src/aidlc/seats.py` | Seat rules as pure functions: the start gate, checkout, check-in, expiry, deposit |
| `src/aidlc/broker/` | credential-broker: sealing, the seat store, and its HTTP doors |
| `db/schema.sql` | Tables, plus one Postgres role per writer |
| `deploy/` | kind config, gVisor installer, Dockerfiles, OpenSandbox values and pools, manifests |
| `scripts/` | `up.sh`, `check-isolation.sh`, `e2e.py` (the scenario table, and the batch, terminal and subscription scenarios), `e2e_live.py` (the live session scenarios), `e2e_kit.py` (the helpers and the PASS and FAIL ledger both share), and the OpenSandbox spikes |
