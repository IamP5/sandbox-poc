# OpenSandbox and per-user subscription credentials

Question: can OpenSandbox 1.1.1 let each developer run Claude Code, Codex, Copilot CLI and Kiro on their own subscription sign-in, in our setup (Kubernetes, gVisor, warm `Pool` CRs)?

Short answer: no. OpenSandbox has a per-sandbox Credential Vault for static header or placeholder injection. It has no notion of users, no OAuth or subscription support, and no rotation of its own. The server also refuses the vault on both gVisor and `poolRef` sandboxes, which are the only kind we run.

Tags: [S: path-or-url] sourced, [O] observed, [I] inferred. Repo paths are relative to the OpenSandbox checkout at `release-1.1.1` (commit 531700c).

## 1. Credential Vault

**What it is.** It is a credential broker that lives in the egress sidecar. It is not a secret manager [S: oseps/0012-credential-vault.md Non-Goals 1]. The host-side caller writes real values to the sidecar. The workload holds fake values, and the sidecar's transparent mitmproxy injects auth on matching outbound HTTPS requests [S: docs/guides/credential-vault.md "How It Works"]. Status: `implemented` [S: oseps/0012].

**API** (egress sidecar on port 18080, reached through the lifecycle endpoint API with the per-sandbox `OPENSANDBOX-EGRESS-AUTH` header) [S: oseps/0012 "Runtime Credential Mutations"; server/opensandbox_server/services/constants.py:36,42]:
- `POST /credential-vault` creates the vault with its initial `credentials[]` and `bindings[]`.
- `PATCH /credential-vault` makes one atomic add, replace or delete change, guarded by `expectedRevision`.
- `DELETE /credential-vault` removes the vault.
- `GET` on the vault and on `/credentials[/{name}]` and `/bindings[/{name}]` returns sanitized metadata only. Values are write-only.
- Create-time opt-in: `credentialProxy.enabled` on `CreateSandboxRequest` [S: server/opensandbox_server/api/schema.py:535].
- In 1.2.0-rc.2 the server also proxies `POST|GET|PATCH|DELETE /v1/sandboxes/{id}/credential-vault` [S: https://github.com/opensandbox-group/OpenSandbox/releases/tag/release-1.2.0-rc.2, PR #2263].

**Data model.**
- `Credential{name, source}`. The only source is `inline` [S: components/egress/pkg/credentialvault/source_inline.go]. The HTTP source PR #1188 was closed unmerged [S: gh pr view 1188].
- `CredentialBinding{name, match{schemes, hosts, methods, paths}, auth}`.
- Auth types: `bearer`, `basic` (the caller pre-encodes the value), `apiKey` (named header), `customHeaders` and `passthrough` [S: docs/guides/credential-vault.md "Auth Types"].
- Scoped placeholder `substitutions` can rewrite the path, query, headers or a UTF-8 body [S: same, "Scoped Placeholder Substitutions"].

**Scope.**
- The vault is per sandbox: one in-memory store per egress sidecar.
- Policies apply to the whole sandbox. Per-process scoping is a non-goal [S: oseps/0012 Non-Goals 5].
- Nothing ties a vault to a user.

**Lifecycle.**
- Create and patch return only after the proxy acknowledges the new revision.
- Rotation is the caller sending a PATCH that replaces the credential. OpenSandbox has no rotation logic, and "Secret lifecycle management" is a non-goal [S: oseps/0012 Non-Goals 2].
- Revoking means deleting the binding. That stops future injection but does not revoke tokens already sent upstream [S: oseps/0012:738].
- State lives only in memory. A pause/resume or sidecar restart empties the vault, and the caller has to re-create it [S: docs/guides/credential-vault.md "Persistence Across Pause and Resume"].
- Durable, sealed vault state exists only for fast-sandbox (Firecracker) in 1.2.0-rc.2 [S: release-1.2.0-rc.2 notes, OSEP-0022].

**How a credential reaches the workload.** It never does. The workload sends a request with a fake key, and the sidecar adds the real header. Redaction covers response headers only. Response bodies pass through unchanged [S: oseps/0012:166].

**Requirements and limits** [S: docs/guides/credential-vault.md "Requirements"; server/opensandbox_server/services/validators.py:553-618; server/opensandbox_server/services/k8s/kubernetes_service.py:595-630]:
- Server `[egress].mode = "dns+nft"`, otherwise create returns 400.
- An outbound `networkPolicy`, with `defaultAction=deny` recommended. Default-allow is deprecated and only logs a warning.
- Ports 80 and 443 only. `match.ports` is deprecated [S: guide "Migrating From ports"].
- No service-mesh sidecar in the pod.
- The private active-vault socket is a fail-closed dependency for all intercepted traffic.
- **gVisor:** `networkPolicy` is rejected with 400 because gVisor's netstack has no iptables nat table. The vault requires a network policy, so it is unavailable on gVisor. This is unchanged on upstream main [S: validators.py:585-615; checked via `gh api` on main].
- **Pool mode:** the server rejects both `networkPolicy` and `credentialProxy.enabled` together with `extensions.poolRef` ("pooled pods are pre-created"). This is unchanged on main [S: kubernetes_service.py:613-640; main checked]. PR #2283 ("forward credential_proxy through sandbox pools") applies to the SDK's client-side pool (OSEP-0005), not to the `Pool` CRD [S: PR #2283 body].

## 2. Multi-tenancy and identity

- **Tenants exist; users do not.**
  - OSEP-0014 (`implemented`) maps API keys to tenants. Each tenant is a Kubernetes namespace [S: oseps/0014-multi-tenancy.md Summary].
  - Tenants come from `tenants.toml` with hot reload, or from an HTTP `TenantProvider` [S: server/opensandbox_server/tenants/provider.py, http_provider.py].
  - create, get, list, delete and proxy calls are confined to the caller's tenant namespace.
  - The model holds tenant name, namespace and keys. It has no user identity [S: tenants/*.py, no user or owner fields; O].
- **Auth.**
  - Lifecycle API: `OPEN-SANDBOX-API-KEY`, either a single `server.api_key` or per-tenant keys. Each key is all-powerful within its scope.
  - Data plane: a per-sandbox egress auth token and `secureAccess` ingress tokens [S: constants.py; docs/guides/secure-access.md].
- **Can a credential be limited to one user's sandboxes?** Only by construction. The orchestrator writes a user's credential only into that user's sandbox vault. The maintainers say this outright in #1275: tenant isolation is "enforced per sandbox", and access control on the provisioning side "owned by the orchestrator" [S: https://github.com/opensandbox-group/OpenSandbox/issues/1275#issuecomment, Pangjiping 2026-09-07].
- **Issue #1275** asks for per-user credential management: storage, provisioning, rotation and offboarding. It is open.
  - The near-term answer is to document an `http` credential-source contract. That source has not shipped.
  - A server-side per-user credential store is "not in near-term scope". It waits on RFC #1594 (vault persistence, also open) [S: #1275 comment; gh issue view 1594].

## 3. Subscriptions, OAuth, vendor integrations

- **OAuth.** The repo has no OAuth sign-in, device-code flow, token refresh, or subscription support for any vendor. Searching for oauth, device code, refresh token, setup-token, `CLAUDE_CODE_OAUTH`, chatgpt and kiro finds only dependency names and one test path, `/oauth/token` [O: grep over the repo; S: components/egress/pkg/credentialvault/vault_test.go:203].
- **Kiro.** No example and no mention anywhere [O].
- **The agent examples all pass a vendor API key as plain sandbox env.** None of them uses the vault [S: the `main.py` in each example below]:
  - claude-code: `ANTHROPIC_AUTH_TOKEN`
  - codex-cli: `OPENAI_API_KEY`
  - github-copilot-cli-sandbox: `GH_TOKEN`/`GITHUB_TOKEN` (a PAT)
  - gemini-cli, kimi-cli, opencode, qwen-code: their own keys
- **The vault guide's one agent recipe** is Claude Code with a static Anthropic **API key**. It injects `x-api-key` on `api.anthropic.com/v1/*` [S: docs/guides/credential-vault.md "Claude Code With Anthropic"].
- **What a subscription token would need** [I]:
  - A static bearer token could in principle be bound the same way, for example a Claude OAuth token, a ChatGPT access token on Codex's backend host, or a GitHub OAuth token for Copilot.
  - Every subscription CLI refreshes tokens or exchanges them (Copilot swaps the GitHub token for a short-lived Copilot token). The new token comes back in a **response body**, which the vault does not redact. The workload would then see the real token.
  - The other option is holding refresh tokens outside the sandbox and PATCHing the vault on every refresh. OpenSandbox has nothing for that.

## 4. Gaps

- **Blocking for our setup.** The vault cannot be used at all with gVisor or with `poolRef`, and we use both [S: validators.py, kubernetes_service.py]. Getting it would mean one of these:
  - Leave Pool mode and gVisor for template-mode sandboxes on runc or Kata. That loses the ~350 ms warm claim and gVisor on kind.
  - Fast-sandbox pools (Firecracker, which needs KVM; kind has none). In 1.2.0-rc.2 these are the only pooled path with a vault [S: release-1.2.0-rc.2].
  - Hand-build an egress sidecar into the Pool template. The server would not wire `credentialProxy`, the MITM transparent env or the egress token for it, so it is unsupported [I].
- **What we would build either way:**
  - A per-user credential store: encrypted, auditable, with offboarding.
  - A sign-in UX for each vendor: Claude, ChatGPT/Codex device code, GitHub OAuth for Copilot, and Kiro / AWS Builder ID.
  - A refresh service that keeps refresh tokens out of the sandbox.
  - Re-injection after pause, resume or sidecar restart.
  - A user-to-sandbox binding in the orchestrator.
  - Policy checks that a subscription's terms allow automated or shared use [I].
- **Kiro.** It talks only to its own service (DESIGN.md), and OpenSandbox has no Kiro support at all.

## Implications for our design

- Treat OpenSandbox as having no subscription support. Per-user credentials belong in our control plane (dispatch plus the gateway), which already owns grants and provider keys (DESIGN.md "Agents and credentials").
- The natural home for subscription tokens is the **llm-gateway**. Per user it would store the token, refresh it, and inject it upstream, keyed by the grant's `actor`. That keeps our gVisor pools and warm claims, and the sandbox sees only the grant, the same pattern the vault uses but outside the pod [I].
- Revisit the Credential Vault only if we move to Kata or Firecracker pools on KVM. Even then, check that 1.2.x lifts the `poolRef` + `credentialProxy` rejection (it is still present on main) or use fast-sandbox pools. Account also for refresh responses leaking tokens through unredacted bodies [I].
- Follow #1275 (the http credential-source contract) and #1594 (vault persistence). Do not build on them until they ship [S].
- Kiro stays the exception. Any subscription token for it would end up inside the sandbox, the same residual risk DESIGN.md already states for its vendor key [I].
