# AIDLC coding-agent dispatch PoC

This PoC is a Python service that takes "run coding agents for these N tasks" from an AIDLC app. It runs each task in its own gVisor sandbox on Kubernetes and hands back a git branch per task. It runs on a local kind cluster.

- Design and the reasons behind it: [docs/design/DESIGN.md](docs/design/DESIGN.md)
- Names, ports, Secrets, and env vars shared by every component: [docs/design/RUNTIME.md](docs/design/RUNTIME.md)
- Research that fed the design: [docs/research/](docs/research/)
- The three competing designs and how the final one was picked: [docs/design/arena/](docs/design/arena/)
- Decision log for this build: [decisions.tsv](decisions.tsv)

## Run the PoC on kind

You need Docker Desktop (6 CPUs and 8 GB of memory are enough), `kind`, `kubectl`, `helm`, and `uv`.

1. Start everything:

   ```bash
   ./scripts/up.sh
   ```

   The script creates the `agent-sandbox` cluster and installs KEDA 2.21.0, Kueue 0.20.3, and gVisor. It builds and loads the images, generates Secrets into `.local/`, and deploys the stack. It prints the API URL and the demo tenant token. You can run it again after any code change.

2. Check the sandbox guardrails:

   ```bash
   ./scripts/check-isolation.sh
   ```

   Every line reads `PASS`. The script proves that Pod Security rejects privileged pods and that an admission policy rejects pods without gVisor. It also proves a sandbox reaches only DNS, git-server, the LLM gateway, and ingest, has no ServiceAccount token, and runs under gVisor.

3. Run the end-to-end suite:

   ```bash
   uv run python scripts/e2e.py
   ```

   The suite covers fan-out under the Kueue quota, KEDA scaling the gateway from zero and back, branch publishing, idempotent dispatch, cancel, timeout, retry, a reconciler crash, SSE, and the Claude gate. The last line reads `all checks passed`. To run one scenario, name it: `uv run python scripts/e2e.py cancel`.

4. Run the unit tests. The Postgres-backed tests need a database on port 55432:

   ```bash
   docker run -d --rm --name aidlc-pg-test -e POSTGRES_PASSWORD=pw -p 55432:5432 postgres:17-alpine
   ```

   ```bash
   uv run pytest -q
   ```

## Dispatch tasks by hand

```bash
TOKEN=$(cat .local/demo-token)
```

```bash
curl -s localhost:8080/v1/runs -H "Authorization: Bearer $TOKEN" -H "Idempotency-Key: demo-1" -H 'Content-Type: application/json' -d '{"tasks":[{"key":"orders","repo":{"name":"demo"},"instruction":"Add an orders module with a test.","verify_commands":["python -m pytest -q"],"agent":{"kind":"stub","stub_sleep_s":5}},{"key":"payments","repo":{"name":"demo"},"instruction":"Add a payments module with a test.","agent":{"kind":"stub"}}]}'
```

Follow the run with the `id` from the response:

```bash
curl -N localhost:8080/v1/runs/<run-id>/events -H "Authorization: Bearer $TOKEN"
```

`agent.kind` accepts `stub` and `claude_code`. The stub agent is deterministic and needs no API key. `stub_mode` can be `ok`, `fail`, `infra`, or `hang`, which exercise success, agent failure, retry, and cancel or timeout.

## Use the real Claude agent

The sandbox never sees the Anthropic key. Only `llm-gateway` holds it, and the gateway swaps it in for the per-attempt grant the sandbox sends.

1. Export the key and rerun `up.sh`. The script stores the key in the `anthropic` Secret:

   ```bash
   ANTHROPIC_API_KEY=sk-ant-... ./scripts/up.sh
   ```

2. Allow the gateway to reach `api.anthropic.com`. The PoC does not restrict egress from `aidlc-system`, so this works on kind as-is.

3. Send tasks with `"agent": {"kind": "claude_code", "model": "claude-sonnet-5-5", "max_turns": 40, "max_budget_usd": 5}`.

Without the Secret, the API answers `422` for `claude_code`. This path has unit tests only. No real Claude call ran during the build.

## Repository layout

| Path | Contents |
|---|---|
| `src/aidlc/contracts.py` | The runner contract shared by the control plane and the sandbox |
| `src/aidlc/grant.py` | Ed25519 per-attempt grants |
| `src/aidlc/dispatch/` | `domain.py` (the lifecycle as pure functions), `store.py`, `api.py`, `reconciler.py`, `k8s_backend.py`, and `publisher.py` |
| `src/aidlc/runner/` | The sandbox entrypoint, with stub and Claude Agent SDK adapters |
| `src/aidlc/gateway/` | The LLM gateway |
| `db/schema.sql` | Tables, plus one Postgres role per writer |
| `deploy/` | kind config, gVisor installer, Dockerfiles, git-server, and manifests |
| `scripts/` | `up.sh`, `check-isolation.sh`, and `e2e.py` |
