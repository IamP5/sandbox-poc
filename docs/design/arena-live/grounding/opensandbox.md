# OpenSandbox: what it gives us for remote interactive agent sessions (2026-10-25)

Tags: [S: path-or-url:line] sourced, [O] observed, [I] inferred.
Repo paths are relative to a fresh `--depth 1` clone of opensandbox-group/OpenSandbox `main` at 59a8b17 (2026-10-26 +0800), in `scratchpad/src/opensandbox`. Where I say "1.1.1" or "rc.2", I checked that tag with `gh api .../contents?ref=<tag>`.
This adds to 06, 07, 09 and subscriptions/opensandbox.md and does not repeat them.

## 1. How the examples talk to agents

None of the coding-agent examples has a live session. Each one calls a blocking `sandbox.commands.run(...)` (foreground SSE, collected into a result) and parses stdout when the command exits.
- **claude-code:** runs `claude "..."`, then `claude -p ... --output-format json`, then `--resume <session_id>` [S: examples/claude-code/main.py:87-118].
- **codex-cli:** runs `codex exec --json` and pulls `thread_id` out of the JSONL `thread.started` event, then `codex exec resume <id>` [S: examples/codex-cli/main.py:93-120].
- **copilot:** runs `copilot -sp <prompt>` one-shot [S: examples/github-copilot-cli-sandbox/main.py:86-90].
- **opencode, gemini, qwen, kimi:** the same one-shot pattern [O].
- **Site page:** it only *mentions* `--output-format stream-json --verbose --include-partial-messages` for token streaming. It says `-p` denies prompts, and that the interactive REPL "renders its UI, including permission prompts, on a terminal", which needs a PTY session [S: https://open-sandbox.ai/examples/claude-code; docs/examples/claude-code.md:70-79]. Nothing in the examples does mid-turn input, approvals or interrupt [O].

The examples that serve a UI from the pod all follow one pattern. They start a server with `commands.run(..., background=True)`, call `get_endpoint(port)`, and print a URL:
- **vscode:** `code-server --bind-addr 0.0.0.0:8443 --auth none`, then the URL `http://{endpoint}/`. The UI has no auth at all [S: examples/vscode/main.py:63-70].
- **desktop:** Xvfb, xfce, x11vnc and websockify/noVNC on 6080, served through `get_endpoint(6080)` [S: examples/desktop/main.py:92-131].
  - Its helper says outright that browsers can't authenticate to the server proxy: "Browsers cannot attach OPEN-SANDBOX-API-KEY to noVNC HTTP or WebSocket requests ... use a trusted authenticated reverse proxy that injects the tenant key" [S: examples/desktop/novnc_url.py, `browser_proxy_auth_warning`].
  - It also requires `use_server_proxy` when the API is HTTPS, because "direct sandbox endpoints do not terminate TLS" [S: same, `validate_connection_mode`].
- **chrome:** exposes execd 44772, VNC 5901 and DevTools 9222 through `get_endpoint` [S: examples/chrome/main.py:34-42].
- **openclaw:** an agent gateway that runs as the entrypoint, waits on a health check against `get_endpoint(port)`, then prints the endpoint [S: examples/openclaw/main.py:47-104]. This is the one "agent serves its own HTTP" example.

## 2. Exposing a pod port to the outside

**Endpoint API.**
- Call: `GET /v1/sandboxes/{id}/endpoints/{port}?use_server_proxy=bool&expires=<unix_s>`, which returns `Endpoint{endpoint: "host[:port]/path", headers?: {..}}` [S: server/opensandbox_server/api/lifecycle.py:534-600; api/schema.py:1461-1472].
- Combining `use_server_proxy` with `expires` returns 400 [S: lifecycle.py:571-581].
- `headers` carries any routing header, the secure-access token, and the egress auth token [S: services/k8s/kubernetes_service.py:1740-1745].
- The endpoint takes one of three forms, depending on the server's `[ingress]` config:
  1. pod IP:port, with no auth beyond what the app does;
  2. a gateway route;
  3. a server-proxy URL `/{v1}/sandboxes/{id}/proxy/{port}` [S: docs/architecture/control-plane/server.md:46].

**Server proxy** (`/sandboxes/{id}/proxy/{port}[/{path}]`, HTTP and WS) [S: api/proxy.py:681-770].
- **Single-tenant mode does not authenticate it.** `AuthMiddleware` returns early for proxy-shaped paths when there is no tenant provider: `if self._is_proxy_path(...) and not self._is_multi_tenant: return await call_next(request)` [S: middleware/auth.py:82].
  - The WS handler checks the API key only when a tenant provider exists [S: api/proxy.py:260-270].
  - This is deliberate (PR #250 "skip auth for proxy-to-sandbox paths") and has tests [S: server/tests/test_auth_middleware.py:67,77]. It is the same at release-1.1.1 (auth.py:82) and rc.2 [O: gh api].
  - Our deploy is single-tenant, with one `server.api_key` from a Secret and no tenants [S: agent-sandbox deploy/opensandbox/values.yaml:12-21].
  - So 09-spikes' "It needs the server API key [O]" looks wrong for our config [I]. Anyone who can reach the server Service and knows a sandbox id can reach any port in that sandbox, including execd 44772 [I]. Our NetworkPolicy (server reachable only from the reconciler and attach) is the only barrier.
  - Not verified on the cluster. **Re-test with curl without the header.**
- **Multi-tenant mode** (OSEP-0014) requires `OPEN-SANDBOX-API-KEY` on HTTP and WS proxy calls [S: auth.py:82-101; proxy.py:271-292].
- **Secure-access header.** The proxy enforces the static `OpenSandbox-Secure-Access` header when the sandbox has one. It does not accept signed URLs [S: proxy.py:336-366,385,611].
- **Pass-through.** Subprotocols and Origin are forwarded, and the payload is not capped at 1 MiB [S: proxy.py:625-640].
- **Fixes in rc.2** [S: release-1.2.0-rc.2 notes]:
  - raw-path forwarding (#2228);
  - endpoint lookup moved off the event loop; before that, a slow lookup froze every stream on the server (#2268);
  - the SDK no longer sends the tenant key into the sandbox as `X-EXECD-ACCESS-TOKEN` (#2274).

**Ingress gateway** (Go, chart `manifests/charts/ingress-gateway`) [S: docs/architecture/network/ingress.md].
- **Routing modes:**
  - header mode (default) uses `OpenSandbox-Ingress-To: <id>-<port>`, or the host label `<id>-<port>.<domain>` (wildcard);
  - URI mode uses `/<id>/<port>/<path>` [S: ingress.md:14-17].
- **Lookup.** The gateway reads the BatchSandbox CR (endpoint annotation, and `opensandbox.io/secure-access-token`) by sandbox id [S: components/ingress/pkg/sandbox/batchsandbox_provider.go:130-160].
- **WebSocket:**
  - RFC 6455 over HTTP/1.1 only; WS over h2 (RFC 8441) is rejected;
  - subprotocols, Set-Cookie and close codes pass through;
  - messages up to 64 MiB;
  - a 45 s backend handshake budget;
  - no TLS, so put an L7 in front with `h2` removed from ALPN [S: ingress.md:35-57].
- **Unauthenticated without secureAccess.** The gateway checks auth only when the sandbox's annotation is set (`if !in.Secure { return nil }`) [S: components/ingress/pkg/signature/ingress_access.go:77-80; pkg/proxy/host.go:107-120].

**`secureAccess`** (OSEP-0011) [S: docs/guides/secure-access.md].
- **Requirements:** a K8s runtime and `[ingress] mode="gateway"`. Create with `"secureAccess": true` [S: :15-19,101; kubernetes_service.py:665-680].
  - The server mints a per-sandbox opaque token and stores it as a CR annotation [S: services/k8s/create_helpers.py:76-79].
- **Pool mode works** [I, from code]:
  - `_ensure_pool_mode_compatible` rejects only `networkPolicy` and `credentialProxy` [S: kubernetes_service.py:611-641];
  - the poolRef BatchSandbox manifest carries the annotations [S: services/k8s/batchsandbox_provider.py:389-419].
  - Untested here.
- **Static token.**
  - `GetEndpoint` returns it in `headers` as `OpenSandbox-Secure-Access: <token>`.
  - It covers every port of that sandbox, it lives as long as the sandbox, and any caller holding the lifecycle key can read it [S: guide:34-42; endpoint_resolver.py:64].
  - A header mismatch returns 401, with no fallback to a signed URL [S: ingress_access.go:83-88].
- **Signed URL.**
  - Request it with `?expires=<unix_s>`. The token is `{id}-{port}-{expires_b36}-{8hex sig}{key_id}`, an HMAC over (sandbox_id, port, expires) with a cluster-wide key from `[ingress.secure_access]` or `OPENSANDBOX_SECURE_ACCESS_KEYS` [S: guide:44-66,95; kubernetes_service.py:1755-1778].
  - Where the token goes, per mode: wildcard puts it in the Host label, header mode in the routing header, URI mode in a path prefix `/{id}/{port}/{exp}/{sig}/...` [S: guide:58-64].
  - The gateway strips the token before forwarding [S: guide:145-147].
  - It is scoped to one port. It is a bearer token, not single-use, and has no per-token revocation, only key rotation [S: guide:97].
  - The server checks only that `expires > now`, and the maximum is uint64, so it puts **no cap on lifetime** [S: kubernetes_service.py:1700-1730].
  - The server mints a signed URL for any sandbox id, but the gateway enforces it only for sandboxes created with `secureAccess` [S: host.go:96-120].
- **Browser fit:**
  - Wildcard host mode with a signed token is the only mode where an unmodified browser app works. Every subresource and WS goes to the same host, so the credential rides along automatically [I].
  - URI mode needs an app that tolerates a path prefix, using relative URLs only [I].
  - Header mode and the static header token can't be used from a browser navigation or WS [I].

**Through execd.** execd's own `/proxy/{port}/...` reverse-proxies to `127.0.0.1:{port}` (HTTP, SSE with a 200 ms flush, and WS) behind execd's token middleware [S: components/execd/pkg/web/proxy.go:30-90; router.go:50].
- So a UI bound to pod loopback can be reached via `endpoints/44772` plus `/proxy/<port>` without opening another port in our NetworkPolicy [I].
- The flip side is that every loopback service in the pod is reachable by anyone who can reach execd [I].

## 3. execd for interactive agents

- **`/command` foreground** streams SSE (`stdout`, `stderr`, `execution_complete` with `exit_code`; `error.exit_code` is new in rc.2) [S: docs/architecture/data-plane/execd.md:48-60].
- **`/command` background** returns at once. You poll `GET /command/status/{id}` and `GET /command/{id}/logs?cursor=N` [S: execd/pkg/web/controller/command.go:132-170].
- **Commands get no stdin.** Both foreground and background commands run with stdin set to `/dev/null` ("so interactive programs exit immediately") [S: execd/pkg/runtime/command.go:413-417].
  - Interrupt is `DELETE /command?id=` [S: router.go:109; controller/codeinterpreting.go:494].
  - `/session/{id}/run` takes a whole command per call and is not a stdin stream [S: router.go:99-103].
- **The PTY session is the one way to write stdin to a long-running process.** [S: router.go:120-125; model/pty.go:17-20; runtime/pty_session.go:239-247; controller/pty_ws.go:136-150]
  - `POST /pty {"cwd","command"}` runs `bash -c <command>`. Without `command` you get an interactive shell.
  - Attach with `GET /pty/{id}/ws?pty=0` to run in **pipe mode**: no TTY, with separate stdout and stderr channels.
  - So `POST /pty {"command":"claude -p --input-format stream-json --output-format stream-json"}` or `{"command":"codex app-server"}` or an ACP agent (`claude-agent-acp`, `codex-acp`), attached with `?pty=0`, gives a bidirectional JSON-RPC/NDJSON pipe over a WebSocket.
  - The frames are binary: 0x00 stdin, 0x01 stdout, 0x02 stderr, 0x03 replay (per 09-spikes). JSON `signal` frames can send SIGINT [S: model/pty_ws.go:27] [I, not tested in pipe mode].
- **Session and lock limits:**
  - one controller, so a second one gets 409 and `?takeover=1` evicts the holder;
  - `?mode=viewer` attaches read-only;
  - `?since=<offset>` replays from an offset;
  - the replay ring is **1 MiB** [S: runtime/replay_buffer.go:19]. A long stream-json session overflows it, so replay can't stand in for a durable event log [I];
  - the process survives a WS disconnect (09-spikes [O]);
  - rc.2 keeps PTY output buffered when the shell exits (#2362) [S: gh pr list].
- **New on main, not released** (8559ab2, 2026-10-22, after rc.2): **browser WS auth for `GET /pty/{id}/ws` only.**
  - The browser offers subprotocols `["opensandbox-pty", "base64url.bearer.execd.opensandbox.<b64url(token)>"]` [S: docs/architecture/data-plane/execd.md:81-95].
  - The doc warns that this "is a sandbox-wide credential, not a restricted terminal ticket". It also says a signed ingress URL "does not replace execd authentication".
  - The PTY upgrader's CheckOrigin accepts any origin [S: controller/pty_ws.go:40], so the browser-origin policy has to be enforced at the gateway.
- **The execd token is moot on our path.** `EXECD_ACCESS_TOKEN` is env-only [S: execd/pkg/flag/parser.go:31,63]. The per-allocation `RuntimeBinding` (`AccessTokenHash`) is set via `/internal/init` [S: execd/pkg/binding/binding.go:38-52], but nothing in `server/` or `kubernetes/` calls it [O: grep], so it looks fast-sandbox-only [I]. On our Pool path execd stays unauthenticated unless our Pool template sets the env var [I].
- **Upstream CLI precedent:** rc.2 added `osb terminal <id>`, which attaches over the PTY WS in both direct and server-proxy modes [S: release-1.2.0-rc.2, #2313].

## 4. Agent SDK / ACP / Codex integrations

- The repo has no integration with the Claude Agent SDK, the Codex SDK, `codex app-server` or ACP. The only hit for my search terms (ACP, agent SDKs, `app-server`, `stream-json`) is the stream-json mention in docs/examples/claude-code.md [O].
- **Issue #1287** (open since 2026-07-13) asks for a "first-class agent runtime inside a sandbox (spawn / stream / stop)" [S: https://github.com/opensandbox-group/OpenSandbox/issues/1287].
  - Maintainer Pangjiping, 2026-09-07: "We're likely to plan support for a managed agent runtime", and "Alibaba internally has been running a similar practice built on the ACP (Agent Client Protocol)".
  - Next step: an OSEP. **No OSEP exists yet.** oseps/ ends at 0024 [O].
  - A contributor's comment proposes ACP stdio children managed by execd, with a cancel ladder of `session/cancel`, then a deadline, then a PTY/process kill [S: #1287 comments].
- **PR #1327** is a draft OSEP for "human-in-the-loop approval gates" covering execd commands and new-domain egress. It is open and stale since 2026-07-21 [S: gh pr view 1327]. It is not agent tool approvals.
- **Web console** (#2129 merged, admin #2131 in rc.2):
  - It is a FastAPI BFF with httpOnly sessions in front of a React SPA.
  - PR #2233 (open) adds a browser shell: xterm, then a BFF WS, then execd PTY. "The tenant API key and the execd access token stay on the BFF" [S: gh pr view 2233].
  - This is the same pattern as our dispatch-attach.

## 5. Versions

- **Stable: 1.1.1** (2026-10-09). Pre-releases: 1.2.0-rc.1 (10-15) and rc.2 (10-21). The SDK and CLI packages ship only at 1.2.0 stable [O: gh release list; rc notes].
- **Relevant since 1.1.1:**
  - **rc.1:**
    - OSEP-0024 auto-pause and wake-on-access in the gateway, for fast sandboxes only;
    - the first slice of the web console.
  - **rc.2:**
    - proxy raw-path and event-loop fixes;
    - #2274, which stops the SDK sending the tenant key into the sandbox;
    - `osb terminal`;
    - `TERM=xterm-256color` set by default for PTYs;
    - `error.exit_code`;
    - the Credential Vault server API, but only for fsb with a non-pool sidecar (see subscriptions/opensandbox.md).
  - **main, unreleased:** browser PTY WS auth via subprotocol (8559ab2).

## What this means for the design

**(a) Control-plane relay (Option A). Viable today on 1.1.1, and it is the stronger path.**
- **Transport:** dispatch-attach, or a new `dispatch-session` relay, opens `WS /v1/sandboxes/{id}/proxy/44772/pty/{sid}/ws?pty=0` through the server proxy, which is the same hop we already use for terminals.
- **Agent process:** started with `POST /pty {"command": "<agent in stream-json / app-server / ACP mode>"}`.
- **What the relay speaks:** NDJSON or JSON-RPC over the 0x00 and 0x01 frames.
  - Streaming, approvals (can_use_tool, or ACP `session/request_permission`), mid-turn user messages and interrupt (`session/cancel` / control_request) all ride that stdin/stdout pipe.
  - SIGINT via the `signal` frame is the hard floor [I].
- **The runner daemon could own the agent child instead**, and expose one local port that the relay reaches through execd `/proxy/<port>`. That keeps the protocol adapter in our code and leaves execd as a dumb pipe [I].
- **Auth:**
  - The browser or app authenticates to dispatch-api (ticket, first frame, owner-only rules).
  - dispatch-attach alone reaches the OpenSandbox server.
  - Execd inside the pod stays unauthenticated, behind NetworkPolicy.
- **Risks:**
  - **Proxy auth.** The single-tenant server proxy needs no key [S: auth.py:82]. The NetworkPolicy on the server is therefore load-bearing. Either move to a tenant provider (then the proxy requires the key) or front it as we do now [I]. Verify on the cluster.
  - **PTY semantics.** The 1 MiB replay ring means the relay must persist events itself to support reconnect or resume.
  - **One controller per session.** The proxy hides the 409 (09-spikes), so the relay enforces it.
  - **Proxy capacity.** The server proxy is a single-active Python process. rc.2 #2268 shows it could stall every stream. Plan to move to the gateway at scale [I].

**(b) Pod-served UI opened directly in a browser (Option B). Possible only with the ingress gateway plus `secureAccess`, and weaker.**
- **Transport:** install the ingress-gateway chart, set `[ingress] mode="gateway"` with wildcard routing (`*.sbx.<domain>`), and put a TLS L7 in front with h2 off for WS.
- **Grant:** create sandboxes with `secureAccess: true`. dispatch-api, holding the key, calls `GET /endpoints/<ui-port>?expires=now+N` and hands out `https://{id}-{port}-{exp}-{sig}.sbx.<domain>/`.
- **Auth:** the signed host label, scoped to one port and short-lived by our own choice. The gateway strips it before the app sees it.
- **Risks:**
  - The link is a bearer capability: not single-use, not bound to a user, not revocable except by rotating the cluster-wide key. OpenSandbox caps neither its lifetime nor who it binds to [S: kubernetes_service.py:1700-1730].
  - The UI in the pod then has to do its own user auth (e.g. code-server `--auth none` in the example) or trust the link.
  - The UI runs inside the untrusted sandbox, next to the agent that could tamper with it.
  - Owner-only, audit and takeover rules would be bypassed unless the UI enforces them.
  - Pool + `secureAccess` is untested.
  - Our NetworkPolicy must admit the gateway pods to the UI port.
  - Without `secureAccess`, the gateway route is open to anyone who knows `id-port`.
- **Safer variant of B:** serve the UI from our control plane, which is Option A with our own frontend. Use direct pod links only for low-stakes things like code-server or noVNC previews, with short expiries. The upstream console (#2233) made the same choice and keeps all keys on its BFF.

**Do not build on:**
- execd browser-token WS auth: unreleased, and a sandbox-wide credential;
- an OpenSandbox agent runtime or ACP: #1287 has no OSEP yet;
- the HITL OSEP (#1327): stalled.
- If #1287 lands, check whether it is just execd-managed ACP stdio. Then it would replace only our runner's process plumbing, not the relay [I].

## Measured on the kind cluster (2026-10-26, by the orchestrator)

- From the `dispatch-attach` pod, `GET /v1/sandboxes/{id}/proxy/44772/files/info?path=/workspace` returned 200 with directory data **without** the `OPEN-SANDBOX-API-KEY` header, the same as with it [O]. The single-tenant server proxy does not authenticate. `docs/research/09-opensandbox-spikes.md:40` ("It needs the server API key") is wrong for our deploy.
- From the `dispatch-api` pod, a plain GET to `opensandbox-server.opensandbox-system` timed out [O]. The NetworkPolicy `server-clients` is the only barrier, and it holds.
- Design constraint: any new component that can reach the OpenSandbox server Service can exec into every sandbox, key or no key. A design must not widen who reaches that Service, and should not depend on the server API key as an auth boundary.
- Nested proxy on 1.1.1 (2026-10-26): from `dispatch-attach`, `GET /v1/sandboxes/{id}/proxy/44772/proxy/47321/hello.txt` reached a `python3 -m http.server` bound to the sandbox's `127.0.0.1:47321` and returned 200 [O]. A WebSocket to `ws://…/proxy/44772/proxy/47323/live` reached a loopback WS echo server and got `echo:hi` back [O]. The execd loopback proxy carries both HTTP and WebSocket through the server proxy, with no new NetworkPolicy edge.
