# OpenSandbox on our kind cluster: spike results (2026-10-25)

Tags: [O] observed on the `agent-sandbox` kind cluster, [S: path] read in the OpenSandbox source at tag `release-1.1.1`, [I] inferred.

## Install

- The `opensandbox` umbrella chart 1.1.1 installs from the repo's `manifests/charts/opensandbox` with images from `docker.io/opensandbox/*`. Controller and server run on arm64 [O]. Values are in `deploy/opensandbox/values.yaml`.
- The server will not start while `server.api_key` is empty, unless `OPENSANDBOX_INSECURE_SERVER=YES` is set. We pass the key from Secret `opensandbox-api-key` as `OPENSANDBOX_SERVER_API_KEY` [O].
- The server chart asks for 4 Gi of memory by default. 256 Mi requested and 1 Gi limit is enough here [O].
- Sandboxes live in their own namespace, `aidlc-os-sandboxes` (server config `[kubernetes] namespace`) [O].

## Warm pool of our own image

- A `Pool` CR whose template is our runner image works as uid 10001 with drop ALL, RuntimeDefault seccomp, no SA token, and `runtimeClassName: gvisor` [O]. Spike manifest: `scratchpad/pool-spike.yaml` (moved into `deploy/` by the implementation).
- The template has to provide the execution path itself. Init containers copy `task-executor` and `execd` plus `bootstrap.sh` into an emptyDir. The main container runs `task-executor -listen-addr=0.0.0.0:5758` [S: docs/examples/code-interpreter.md].
- task-executor writes under `/var/lib/sandbox/tasks`. A non-root pod needs an emptyDir there, or the container exits 1 with no log [O] [S: kubernetes/internal/task-executor/config].
- Claim is `POST /v1/sandboxes {"timeout": N, "extensions": {"poolRef": "<pool>"}, "metadata": {...}}`. The response carries a server-generated id [O].

## Start latency (claim to first exec through the server proxy)

| Case | create returns | state Running | first command completes | Evidence |
|---|---|---|---|---|
| runc, 10 serial claims, pool warm | 28-97 ms | 38-112 ms | 316-397 ms | `.local/spike-claim-serial.jsonl` |
| gVisor, 6 serial claims, pool warm | 37-103 ms | 44-110 ms | 346-410 ms | `.local/spike-claim-gvisor.jsonl` |
| runc, 4 concurrent, `bufferMin: 2` | 2 at about 60 ms, 2 at 1.7-3.4 s | same | 2 at about 350 ms, 2 at 2.0-3.8 s | `.local/spike-claim-conc4.jsonl` |

The client is on the Mac host behind `kubectl port-forward`, so every number includes that hop.

- About 280 ms of each warm start comes after the sandbox reads Running. The first exec retries until execd answers. In pool mode the controller sends a per-allocation task to task-executor, which starts execd, so this gap is that start [I, from the docs and the retry loop in `scripts/spikes/os_claim.py`].
- A pool miss is not an error. The create call blocks until the pool grows a pod, which took 1.7-3.4 s here. No 429 was seen at 4 concurrent [O].
- The warm hit rate is set by `bufferMin`/`bufferMax`, not by the API.

## Interactive terminal

- execd has PTY sessions: `POST /pty {"cwd"}` returns `session_id`, and `GET /pty/{id}/ws` attaches [S: components/execd/pkg/web/router.go].
- Frames are binary with a one-byte channel: 0x00 stdin, 0x01 stdout, 0x02 stderr, 0x03 replay (8-byte offset, then bytes). Text JSON frames carry `connected`, `exit`, `error`, plus `stdin`/`resize`/`signal` from the client [S: model/pty_ws.go].
- `?mode=viewer` attaches read-only. Through the server proxy a viewer received the replay and the live output, and its stdin was refused [O: `.local/spike-pty.txt`].
- One controller holds the session lock. A second controller gets 409, or `?takeover=1` evicts the holder. The shell keeps running, and a re-attach gets a replay [S: controller/pty_ws.go].
- Through the server proxy, opening two controllers at once did not surface the 409 to the client. Both handshakes succeeded [O]. So single-controller exclusivity has to be enforced by whoever fronts the proxy.
- The server proxy at `/v1/sandboxes/{id}/proxy/{port}` carries HTTP, SSE, and WebSocket. In our single-tenant deploy it does not check the server API key. From the `dispatch-attach` pod, `GET /v1/sandboxes/{id}/proxy/44772/files/info?path=/workspace` answered 200 with the same data with and without `OPEN-SANDBOX-API-KEY` [O: [grounding/opensandbox.md](../design/arena-live/grounding/opensandbox.md)]. The server skips auth on proxy paths when no tenant provider is configured [S: middleware/auth.py:82]. The NetworkPolicy that lets only the reconciler and dispatch-attach reach the server is the only barrier. A browser must still not reach the proxy, so the dispatch API has to front it.

## Commands

- `POST /command {"command", "cwd", "envs", "timeout", "background"}` streams SSE JSON lines: `ping`, `stdout`, `stderr`, `execution_complete` (with `execution_time`) [O].
- The commands ran as the image's uid 10001 with git 2.47.3 on aarch64 [O].

## Not spiked, decided instead

- Egress sidecar (`dns+nft`). OpenSandbox rejects gVisor combined with `networkPolicy` [S: validators.py]. Pool mode also rejects per-request `networkPolicy` [S]. On kind we keep gVisor plus Kubernetes NetworkPolicy on `aidlc-os-sandboxes`, the posture `check-isolation.sh` already proves. The sidecar is for Kata or Firecracker pools on KVM hosts, configured in the Pool template.
- Kata and Firecracker. There is no `/dev/kvm` in Docker Desktop. They are wired as a Pool `runtimeClassName` only.
