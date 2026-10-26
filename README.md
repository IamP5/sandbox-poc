# AIDLC cloud agents PoC

This PoC runs coding agents for the AIDLC app in isolated OpenSandbox sandboxes on Kubernetes. A tech lead or developer starts a task with Claude Code, GitHub Copilot, Codex or Kiro. They follow the agent live, send it follow-up instructions, and open a terminal into the same sandbox. Every turn lands as a commit on the branch `aidlc/<task_id>`. Batch fan-out with nobody watching uses the same API. Everything runs on a local kind cluster.

- Design and the reasons behind it: [docs/design/DESIGN.md](docs/design/DESIGN.md)
- Names, ports, Secrets, env vars and the API: [docs/design/RUNTIME.md](docs/design/RUNTIME.md)
- The sandbox's side of the protocol: [docs/design/RUNNER-PROTOCOL.md](docs/design/RUNNER-PROTOCOL.md)
- Research and spikes: [docs/research/](docs/research/). `08` covers the agent CLIs, and `09` covers OpenSandbox as measured on this cluster.
- The design arena and how the shape was picked: [docs/design/arena-opensandbox/](docs/design/arena-opensandbox/)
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
   - Subscriptions with the stub profiles: enroll at the terminal, checkout and rotation through credential-broker, a limit and an expired sign-in that block and re-run, owner-only rules, the Claude-shaped sign-in that must reach nothing of ours, and revoke.

   The last line reads `all checks passed`. To run one scenario, name it: `uv run --with websockets python scripts/e2e.py interactive`.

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

## Agents and keys

`agent.kind` accepts `stub`, `claude_code`, `copilot`, `codex` and `kiro`.

- The **stub** is a fake CLI that prints Claude's event stream. It needs no key. Markers in the instruction pick its behaviour: `[stub:fail]`, `[stub:hang]`, `[stub:infra]`.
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
| `src/aidlc/dispatch/domain.py` | The lifecycle as pure functions: `decide`, `directive_for`, `admit` |
| `src/aidlc/dispatch/` | `store.py`, `api.py` (public API and ingest), `reconciler.py`, `opensandbox_backend.py`, `attach.py` (terminals), `publisher.py` |
| `src/aidlc/runner/` | The sandbox daemon, the subprocess driver, the agent adapters, and the stub CLI |
| `src/aidlc/gateway/` | The LLM gateway: Anthropic Messages, OpenAI Responses, and vendor credentials |
| `src/aidlc/egress_proxy.py` | The allowlisting CONNECT proxy for vendor-key agents |
| `db/schema.sql` | Tables, plus one Postgres role per writer |
| `deploy/` | kind config, gVisor installer, Dockerfiles, OpenSandbox values and pools, manifests |
| `scripts/` | `up.sh`, `check-isolation.sh`, `e2e.py`, and the OpenSandbox spikes |
