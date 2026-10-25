# GitHub Copilot CLI on a developer's own subscription

Status as of 2026-10-25. CLI version tested: `@github/copilot@1.0.103` (darwin-arm64 binary). Tags: [S: url] source, [O] observed here, [I] inferred.

All [O] results come from a local lab. Fake tokens only (`github_pat_FAKE…`, `ghu_FAKE…`). `HOME` and `COPILOT_HOME` pointed at a scratch dir. `HTTPS_PROXY` pointed at a local Python proxy that never forwards upstream. It either refuses `CONNECT` or MITMs with a throwaway CA (`SSL_CERT_FILE` + `NODE_EXTRA_CA_CERTS`) and returns canned JSON. No real GitHub endpoint was contacted.

## 1. Auth

- **Precedence.** `COPILOT_GITHUB_TOKEN` > `GH_TOKEN` > `GITHUB_TOKEN` > keychain OAuth token (`copilot-cli` service) > `gh auth token` [O: `copilot help environment`; S: https://docs.github.com/en/copilot/how-tos/copilot-cli/set-up-copilot-cli/authenticate-copilot-cli]. An env token "silently overrides" a stored login. Exception: the `GITHUB_TOKEN` that Codespaces injects [S: same].
- **Accepted token types** [S: same]:
  - `gho_` OAuth token, the default from `copilot login` or `/login`. The flow is device code when headless.
  - `github_pat_` fine-grained PAT. It must be user-owned and carry the "Copilot Requests" account permission.
  - `ghu_` GitHub App user-to-server token.
  - Classic `ghp_` is refused locally before any network call: "Classic Personal Access Tokens (ghp_) are not supported by Copilot" [O].
  - A token without a known prefix (`PLACEHOLDER`) is rejected locally as "No authentication information found" [O]. So any placeholder must look like a real token (`ghu_…` or `github_pat_…`).
- **GitHub App user tokens.** The Copilot SDK docs describe multi-user apps. These apps obtain `gho_`/`ghu_` tokens through a GitHub OAuth App or GitHub App, and "Copilot usage is billed to each user's subscription" [S: https://docs.github.com/en/copilot/how-tos/copilot-sdk/set-up-copilot-sdk/github-oauth]. So an org-owned GitHub App can get a user token the CLI accepts [S]. A fake `ghu_` token was accepted locally and run end to end [O]. Which app permission the user token needs is not documented. My guess is the "Copilot Requests" user permission [I, unverified].
- **Lifetimes.**
  - `ghu_` tokens expire after 8 h. The `ghr_` refresh token lasts 6 months and rotates on each use. App owners can turn expiry off [S: https://docs.github.com/en/apps/creating-github-apps/authenticating-with-a-github-app/refreshing-user-access-tokens].
  - `gho_` tokens from the OAuth device flow do not expire on a timer [I: standard GitHub OAuth behaviour].
  - Fine-grained PATs expire on a date the user sets. Org policy can cap it.
  - `/logout` does not revoke anything. To revoke, remove the authorization in GitHub settings [S: authenticate doc]. The SDK "doesn't manage the OAuth lifecycle", so the host app refreshes the token [S: github-oauth doc].
- **Org-billed alternatives (not the user's subscription):**
  - GitHub App installation token (`ghs_`, 1 h) with the org permission "Copilot Requests". The org must allow Copilot requests from app installations, and the org is billed [S: https://docs.github.com/en/copilot/how-tos/copilot-sdk/auth/server-to-server-tokens].
  - In Actions, the built-in `GITHUB_TOKEN` with `permissions: copilot-requests: write`, plus the org policy "Allow use of Copilot CLI billed to the organization". No PAT is needed since 2026-07-02. In personal repos, usage goes to the owner's seat [S: https://docs.github.com/en/copilot/how-tos/copilot-cli/use-copilot-cli-in-actions; https://github.blog/changelog/2026-07-02-copilot-cli-no-longer-needs-a-personal-access-token-in-github-actions/].
- **Copilot coding agent.** It runs on Actions runners, consumes Actions minutes plus the license holder's premium requests or credits, and charges one request per session [S: https://docs.github.com/en/billing/concepts/product-billing/github-copilot-premium-requests]. The docs I found don't say which token the agent uses internally.

## 2. Can the credential stay outside the sandbox?

- **No token exchange.** `copilot_internal/v2/token` appears only in SDK schema text. The 1.0.103 CLI never called it [O]. The same long-lived GitHub token is sent raw as `Authorization: Bearer <github token>` to both hosts:
  - `api.github.com`
  - the Copilot API host, including `POST /chat/completions` [O, 11 of 11 authenticated requests]
  - So no short-lived Copilot session token exists for a broker to hand out.
- **Hosts and calls in a `-p` run** [O]:
  - `api.github.com`:
    - `GET /copilot_internal/user` (plan, quota snapshot, `endpoints.api`)
    - `GET /copilot_internal/managed_settings` (org policy)
    - `GET /copilot_internal/team_customizations`
    - `GET /repos/github/copilot-cli/releases` (update check, sent as `token …`)
  - `endpoints.api` from `/copilot_internal/user`: `GET /models`, `POST /auto`, `POST /models/session`, `POST /chat/completions`, and `POST /mcp/readonly` (GitHub MCP server).
    - Returning `api.business.githubcopilot.com` moved all inference there [O]. The value is cached in `COPILOT_HOME`.
  - `telemetry.<plan>.githubcopilot.com/telemetry`, sent without auth [O].
  - Identifying headers: `Copilot-Integration-Id: copilot-developer-cli`, `Editor-Version: copilot/1.0.103`, `X-GitHub-Api-Version: 2026-08-01`, `Openai-Intent: conversation-agent`, `X-Initiator`, `X-Interaction-Id`, `X-Agent-Task-Id` [O].
- **Proxy behaviour.**
  - `HTTPS_PROXY` and `HTTP_PROXY` are honored. The HTTP stack is Rust (reqwest) [O: error text and log tags].
  - It trusts a custom CA given via `SSL_CERT_FILE` (set together with `NODE_EXTRA_CA_CERTS`) [O].
  - When the proxy refused `CONNECT`, it retried quickly (about 75 `CONNECT`s in 1 s), then exited 1 with "token found but could not be validated" [O].
- **Viable pattern: egress MITM injection** [O in lab, I for production].
  - The sandbox gets a dummy `ghu_PLACEHOLDER…` or `github_pat_PLACEHOLDER…` plus the platform CA.
  - A proxy outside the sandbox terminates TLS for `api.github.com` and `*.githubcopilot.com`. It replaces `Authorization` (both the `Bearer` and `token` schemes) with the user's real token, held in a broker.
  - The lab confirmed that the CLI runs end to end with a placeholder whose header a proxy controls.
  - Not verified: whether GitHub pins anything or binds tokens to clients. No sign of pinning was seen [O].
- **Not viable:** handing the sandbox a "short-lived Copilot token". Next best: give it a `ghu_` token (8 h) from a minimal-permission org GitHub App, refreshed by the broker. That token still leaves the GitHub token inside the sandbox [I].
- **Turn off what you don't proxy.** The GitHub MCP server (`/mcp/readonly`) and web tools use the same token. Decide whether to allow them or block them with flags or policy [I].

## 3. Terms and policy

- **Which terms apply.** Business and Enterprise bought directly use the GitHub Generative AI Services Terms. All other users fall under ToS Section J [S: https://docs.github.com/en/site-policy/github-terms/github-terms-for-additional-products-and-features]. The Generative AI Services Terms put the customer "solely responsible for any application or agent you create" [S: https://github.com/customer-terms/github-generative-ai-services-terms].
- **Seat and login sharing: disallowed.** "Your login may only be used by one person" [S: https://docs.github.com/en/site-policy/github-terms/github-terms-of-service, B.3]. "You may not share API tokens to exceed GitHub's rate limitations" [S: same, H]. So one developer's token may serve only that developer's own sessions. No pooling.
- **Acting for the user through a third-party platform: allowed, with conditions.** GitHub documents exactly this for SDK hosts, where users authenticate via OAuth or a GitHub App and are billed individually [S: github-oauth doc]. Enterprise managed user (EMU) policies such as IP allow lists and SAML "are enforced by GitHub automatically" [S: same]. An IP allow list could block the cluster's egress IP [I].
- **Automation: unclear, leaning allowed.**
  - Headless use (`-p`, env tokens, CI) is a documented use case [S: authenticate doc].
  - The AUP forbids "excessive automated bulk activity" [S: https://docs.github.com/en/site-policy/acceptable-use-policies/github-acceptable-use-policies, §4]. It also forbids reselling the Service [S: same, §6].
  - The rate-limit doc flags "rapid-fire completions or large-scale usage" [S: https://docs.github.com/en/copilot/concepts/rate-limits].
  - I found no clause banning automated agents on a user's own seat.
- **Org controls (Business/Enterprise).**
  - A "Copilot CLI" client policy can disable the CLI for a seat. Enterprise can override the org setting [S: https://docs.github.com/en/copilot/concepts/enterprise/policies]. A new "Default policy for new features" has applied since 2026-10-22 [S: https://github.blog/changelog/2026-09-24-default-enablement-of-copilot-features-for-copilot-business-and-enterprise].
  - Model and MCP policies arrive at runtime via `/copilot_internal/managed_settings` [O]. The CLI printed "Third-party MCP servers are disabled by your organization's Copilot policy" [O, on fake data].
  - Usage on a Business or Enterprise seat bills to the org's seat allowance. It is not the employee's personal money [S: plans page].
- **Personal Pro/Pro+ for company work: unclear.** I found no clause on it. Company code may be sent to a seat without the org's data-handling terms, which is an internal-policy question [I].

## 4. Limits

- **Billing changed on 2026-06-01** from premium requests to GitHub AI Credits ($0.01 each). Legacy request-based billing remains only for some annual Pro/Pro+ plans [S: https://docs.github.com/en/copilot/reference/copilot-billing/request-based-billing-legacy/github-copilot-premium-requests].
- **Monthly credits per plan** [S: https://docs.github.com/en/copilot/get-started/plans]. The CLI is included in all plans.

  | Plan | Price | Credits per month |
  |---|---|---|
  | Free, Student | free | a small allowance (no figure given) |
  | Pro | $10 | 1,500 (1,000 base + 500 flex) |
  | Pro+ | $39 | 7,000 |
  | Max | $100 | 20,000 |
  | Business | $19/seat | 1,900 |
  | Enterprise | $39/seat | 3,900 |

  Extra usage needs a budget or an upgrade [S: rate-limits doc].
- **Rate limits.** Session and weekly (7-day) limits for Pro, Pro+ and student plans started on 2026-04-20 [S: https://docs.github.com/en/copilot/reference/copilot-billing/request-based-billing-legacy/copilot-requests, via search]. No numbers or concurrency caps are published [S: rate-limits doc]. Parallel sessions on one seat share these limits [I].
- **CLI caps.** `--max-ai-credits <n>` (minimum 30, soft) [O: 08-agent-clis.md]. The final `result.usage.premiumRequests` value and `--usage-output-file` support accounting [O].
- **Error shapes (from the fake server)** [O]:
  - HTTP 402 → `session.error{errorType:"quota", statusCode:402, errorCode:<server code>}`. Fails fast and exits 1.
  - HTTP 429 → `session.error{errorType:"rate_limit", statusCode:429, errorCode:"rate_limited", eligibleForAutoSwitch:false}` with the CLI's own text "You've hit your rate limit…". Six retries over about 48 s, then exit 1.
  - The real server's status codes and bodies were not observed. `/copilot_internal/user` returns `quota_snapshots` for a preflight check [I: SDK schema text].

## Implications for a platform

- Copilot BYOS (bring your own subscription) works headless with a per-user `gho_`, `ghu_` or fine-grained PAT. GitHub explicitly supports multi-user hosts billing each user, so this path is the most clearly sanctioned of the agent vendors.
- No short-lived Copilot token exists, because the GitHub token itself is the inference bearer. To keep it out of the sandbox, extend the egress proxy to MITM `api.github.com` and `*.githubcopilot.com` and inject `Authorization`. The sandbox gets a prefixed placeholder plus the platform CA (`SSL_CERT_FILE`). The lab shows this works with 1.0.103.
- Prefer an org-owned GitHub App with user-to-server tokens over PATs. Tokens last 8 h with a refresh token, the app gets minimal permissions, the org can revoke centrally, and the broker owns refresh. Bind each token to exactly one developer's sessions: no pooling, by ToS.
- Read the user's plan and quota from `/copilot_internal/user` in the broker before launch. Map `errorType: quota` and `rate_limit` to distinct attempt failures (not retryable versus back off). Pass `--max-ai-credits` per attempt.
- On Business/Enterprise seats, org policy (CLI enablement, models, MCP, IP allow lists) applies at runtime. Check `managed_settings` and egress IP allow-listing per tenant. For company-paid work, the cleaner option may be org-billed `ghs_` installation tokens or Actions `copilot-requests: write` rather than personal seats.
- Biggest open question: which permission a `ghu_` token needs to make Copilot requests, and whether GitHub accepts tokens relayed from cluster IPs at agent concurrency. This needs one real-account test, done by a human.
