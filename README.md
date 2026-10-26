# AIDLC cloud agents PoC

This PoC runs coding agents for the AIDLC app in isolated OpenSandbox sandboxes on Kubernetes. A tech lead or developer starts a task with Claude Code, GitHub Copilot, Codex or Kiro. They follow the agent live, send it follow-up instructions, and open a terminal into the same sandbox. Every turn lands as a commit on the branch `aidlc/<task_id>`. Batch fan-out with nobody watching uses the same API. Everything runs on a local kind cluster.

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
   - Installs KEDA 2.21.0, gVisor, and OpenSandbox 1.1.1 from its pinned Helm chart.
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
   - A sandbox reaches only DNS, git-server, the LLM gateway and ingest. It cannot reach another sandbox's execd, the OpenSandbox server, Postgres, the apiserver or the internet.
   - A sandbox cannot open the live client socket: not on the public API, not on its NodePort, and ingest has no such route.
   - Only the reconciler can reach the OpenSandbox server.
   - The Kiro pool gets out only through the allowlisting egress proxy.
   - Each subscription pool reaches only its own proxy port, and only that vendor's hosts through it. The anthropic pool cannot reach credential-broker, and no subscription pool but the shared Kiro pool can reach `llm-gateway`.

3. Run the end-to-end suite:

   ```bash
   uv run --with websockets python scripts/e2e.py
   ```

   The suite covers these scenarios:
   - Fan-out under the tenant quota, and warm-pool start latency.
   - Idempotent dispatch.
   - A full interactive session: live events, a follow-up, a terminal with a viewer, takeover and audit, then close.
   - Interrupt, cancel, timeout, agent and infra failures, a reconciler crash, and a sandbox lost mid-turn.
   - The real Claude Code, Copilot and Codex CLIs in the sandbox, the Kiro opt-in gate, and KEDA scaling the gateway back to zero.
   - Live sessions with the stub over the `aidlc.session.v1` socket. Each scenario's tasks are cancelled when it ends, pass or fail, so none leaks into `gateway_idle`:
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

`web/paco/` is a PACO-style page. You pick tasks from a spec, run them on your Claude plan or the company key, connect Claude per task, and drive each live session: streamed text, tool calls, permission prompts, and messages, steers and interrupts.

```bash
uv run python scripts/paco_demo.py
```

Open http://localhost:8090. The server forwards `/api/*` to dispatch-api with the demo token and `X-Actor: alice`, so neither reaches the browser. The page opens the live socket and the terminal itself, with single-use tickets.

**Connect Claude** runs `claude auth login --claudeai` in the task's sandbox terminal and shows Anthropic's sign-in link. Paste the code Anthropic shows you, and the page types it into that CLI through the terminal relay. The code never reaches PACO's API, and the sign-in stays in the sandbox. Each task needs its own sign-in.

On a plan, the tenant must have Claude switched on, and you must have consented to its disclosure (steps 1 and 2 above, with `claude_code`, and `"attest_anthropic_commercial_terms": true` in step 1's body). To rehearse without an account, pick "Rehearse with the stub agent on a fake plan". The stub prints the same sign-in shapes, and `/stub-oauth` on the demo server plays Anthropic's page.

## Agents and keys

`agent.kind` accepts `stub`, `claude_code`, `copilot`, `codex` and `kiro`.

- The **stub** is a fake ACP agent (`stub_acp`) on the live path, and a fake CLI that prints Claude's event stream on the turn-by-turn path. It needs no key. Markers in the instruction pick its behaviour, such as `[stub:fail]`, `[stub:ask]`, `[stub:stream]` or `[stub:slow]`. [RUNNER-PROTOCOL.md](docs/design/RUNNER-PROTOCOL.md) lists them all.
- **Claude Code, Copilot and Codex** reach the model only through `llm-gateway`, using a per-attempt grant as their key. The gateway holds the provider keys. Copilot uses BYOK in offline mode, so no GitHub token is involved.
  - Without keys, on kind, the gateway answers with canned responses (`GATEWAY_CANNED_AVAILABLE=true`). The real CLIs still run end to end that way.
  - To use real models, export the keys before `up.sh`:

    ```bash
    ANTHROPIC_API_KEY=sk-ant-... OPENAI_API_KEY=sk-... ./scripts/up.sh
    ```

- **Kiro** has no custom endpoint, so it needs its own key inside the sandbox. It is off unless the tenant opts in (`tenant.allow_vendor_keys`) and `KIRO_API_KEY` is set for `up.sh`. Kiro sandboxes run in their own pool, which gets out only through `egress-proxy`. No real Kiro run was made during the build, so its adapter is experimental.

## Repository layout

| Path | Contents |
|---|---|
| `src/aidlc/contracts.py` | The runner contract and the agent registry (`AGENTS`) |
| `src/aidlc/dispatch/domain.py` | The lifecycle as pure functions: `decide`, `directives_for`, `turn_deadline`, `admit` |
| `src/aidlc/dispatch/live_domain.py` | The live session's pure rules: `plan_command`, `ingest_rows`, request and steer fates, `allow_rule_for` |
| `src/aidlc/dispatch/` | `store.py`, `live_store.py` (the live session's SQL and ingest's side of the link), `api.py` (public API, ingest and the `Hub`), `live.py` (the runner link and the session socket), `reconciler.py`, `opensandbox_backend.py`, `attach.py` (terminals), `publisher.py` |
| `src/aidlc/runner/` | The sandbox daemon, the link, the ACP driver and vendor dialects, the permission broker, the CLI adapters, and the stub agents |
| `src/aidlc/live_protocol.py`, `src/aidlc/client/` | The `aidlc.session.v1` protocol, and the `aidlc` client: `login`, `attach`, `acp` |
| `src/aidlc/gateway/` | The LLM gateway: Anthropic Messages, OpenAI Responses, and vendor credentials |
| `src/aidlc/egress_proxy.py` | The allowlisting CONNECT proxy, one listener per vendor pool |
| `src/aidlc/egress_render.py` | Renders pools, their NetworkPolicies and the proxy Service from `EGRESS` |
| `src/aidlc/seats.py` | Seat rules as pure functions: the start gate, checkout, check-in, expiry, deposit |
| `src/aidlc/broker/` | credential-broker: sealing, the seat store, and its HTTP doors |
| `db/schema.sql` | Tables, plus one Postgres role per writer |
| `deploy/` | kind config, gVisor installer, Dockerfiles, OpenSandbox values and pools, manifests |
| `scripts/` | `up.sh`, `check-isolation.sh`, `e2e.py` (the scenario table, and the batch, terminal and subscription scenarios), `e2e_live.py` (the live session scenarios), `e2e_kit.py` (the helpers and the PASS and FAIL ledger both share), and the OpenSandbox spikes |
