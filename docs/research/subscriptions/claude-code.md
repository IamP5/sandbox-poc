# Claude Code on a Claude subscription

As of 2026-10-25, Claude Code 2.1.305. Tags: [S: url] sourced, [O] observed on this Mac with fake tokens against a local fake server, [I] inferred.

Wire tests used a scratch `HOME`/`CLAUDE_CONFIG_DIR`, `env -i`, `ANTHROPIC_BASE_URL=http://127.0.0.1:18555`, and the same port as `HTTPS_PROXY`, which logged and refused every `CONNECT`. No real credential was read and no request reached Anthropic. Scripts are in the session scratchpad (`subs-claude/bin/fake.py`, `run.sh`).

## 1. Auth mechanisms

- **`/login` (browser OAuth).** This is the default for Pro, Max, Team and Enterprise, and it is last in the precedence list [S: https://code.claude.com/docs/en/authentication]. It stores to the macOS Keychain. If the Keychain write fails, it falls back to `~/.claude/.credentials.json` (mode 0600). On Linux it always uses that file. Both are keyed to `CLAUDE_CONFIG_DIR` [S: same]. The login refreshes itself. If refresh fails, requests fail with `Login expired · Please run /login`, and a warning appears 3 days before expiry [S: same]. Concurrent refreshes can collide: "another Claude Code process is refreshing it" [S: https://code.claude.com/docs/en/errors]. `/logout` "removes and revokes" the credential [S: authentication].
- **`claude setup-token`.** It runs the same browser flow and prints a one-year OAuth token without saving it. You pass that token as `CLAUDE_CODE_OAUTH_TOKEN`. It needs a Pro, Max, Team or Enterprise plan [S: authentication]. The token "can only make model requests": no Remote Control and no claude.ai connectors. `--bare` mode ignores it [S: same]. The binary says these tokens default to `user:inference` only, "limited to inference-only for security reasons" [O: binary strings]. Full logins also carry `user:profile`, `user:mcp_servers`, `user:sessions:claude_code` and `user:file_upload` [O: strings]. I found no documented per-token revocation UI for setup-tokens, so treat revocation as unclear [I].
- **Precedence:** cloud provider > `ANTHROPIC_AUTH_TOKEN` (Bearer) > `ANTHROPIC_API_KEY` (x-api-key) > `apiKeyHelper` > `CLAUDE_CODE_OAUTH_TOKEN` > Anthropic profile > `/login` [S: authentication]. `apiKeyHelper` returns an *API key* or gateway token, never a subscription credential. While it or `ANTHROPIC_AUTH_TOKEN` is active, "the subscription's usage limits don't apply" and billing is per token [S: https://code.claude.com/docs/en/llm-gateway].
- **Admin controls.** `forceLoginMethod` and `allowedProviders` can stop setup-token from minting at all. The error reads "setup-token creates a long-lived Claude.ai subscription token, which this policy does not permit" [O: strings; S: authentication].
- **GitHub Actions.** It uses the `claude_code_oauth_token` input, taking a secret made by `claude setup-token` or `/install-github-app`. For org-shared secrets Anthropic recommends an API key, because "an OAuth token is tied to the subscription" of the person who minted it [S: https://code.claude.com/docs/en/github-actions].
- **Claude Code on the web / cloud sessions.** These "always use your subscription credentials", and env API keys do not override them. They do not call `apiKeyHelper` [S: authentication].

## 2. Can the credential stay outside the sandbox?

**Wire level: yes.** The OAuth token is sent to whatever `ANTHROPIC_BASE_URL` points at.

- With `CLAUDE_CODE_OAUTH_TOKEN` set, the CLI sent `POST /v1/messages?beta=true` to the local base URL [O]. The request carried:
  - `Authorization: Bearer <token>`
  - `anthropic-beta` containing `oauth-2025-04-20` and `claude-code-20250219`
  - `anthropic-version: 2023-06-01`, `x-app: cli`, `X-Claude-Code-Session-Id`
  - a first system block `x-anthropic-billing-header: cc_version=…; cc_entrypoint=sdk-cli`

  It did not refuse or warn about the custom base URL [O]. The docs confirm that a claude.ai login keeps working through a base-URL-only gateway, and that gateways "must forward the OAuth capability in `anthropic-beta`" or get 401 [S: https://code.claude.com/docs/en/llm-gateway-protocol].
- **No prefix check.** `CLAUDE_CODE_OAUTH_TOKEN=grant-abc123` was accepted and sent verbatim as a Bearer token with the oauth beta [O]. A sandbox could therefore hold a per-attempt grant in that variable, and the gateway could swap in the user's real `sk-ant-oat…` token.
- **`ANTHROPIC_AUTH_TOKEN` does not work for this.** With it set, the CLI sends the same Bearer but drops `oauth-2025-04-20` (and `extended-cache-ttl`) [O]. The gateway would have to add the beta itself [I].
- **Side traffic.** Even with a custom base URL, the OAuth session attempted 3+3 direct `CONNECT api.anthropic.com:443` (non-inference calls). The `ANTHROPIC_AUTH_TOKEN` session attempted 2. `CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC=1` removed them, and inference still succeeded [O]. Without it, an egress allow on api.anthropic.com would leak the grant there [I].
- **Token binding.** Nothing documented binds a token to a device or IP. GitHub Actions runners use it from arbitrary IPs [S: github-actions; I]. Anthropic "reserves the right to take measures to enforce" its rules "without prior notice" [S: legal-and-compliance]. Server-side detection is unknown.
- **Remote Control** refuses non-api.anthropic.com base URLs [S: errors]. It doesn't matter here.

**Policy level: a gateway holding the user's token is disallowed for a product** (see 3).

## 3. Terms and policy

Source: https://code.claude.com/docs/en/legal-and-compliance, unless noted.

- **Which terms apply.** Consumer Terms cover Free, Pro and Max. Commercial Terms cover Team, Enterprise and the API.
- **Allowed.** Running Claude Code "in hosted sandboxes or other agent infrastructure" is allowed if you accept the Commercial Terms and meet two conditions:
  - The binary must be unmodified, and you can't remove its auth methods.
  - "Each end user must authenticate with their own" API key, subscription or 3P credential.

  The page also says the policy doesn't prevent an end user signing in to the unmodified binary with their own subscription, "including where a platform hosts Claude Code".
- **Disallowed.**
  - Developers may not "route requests through Free, Pro, or Max plan credentials on behalf of their users".
  - "developers may not collect, store, or intermediate Claude.ai credentials or session tokens".
  - Customers may not "pay for, resell, or intermediate Claude usage".
  - Sign-in "must complete through Anthropic's own flow".

  A gateway vault of users' setup-tokens is plainly "store/intermediate" [I].
- **Usage expectations.** OAuth is for "ordinary use of Claude Code and other native Anthropic applications". Advertised Pro and Max limits "assume ordinary, individual usage".
- **Consumer Terms (eff. 2025-10-08).** They bar automated access "except when you are accessing our Services via an Anthropic API Key". They also say "You also may not make your Account available to anyone else" [S: https://www.anthropic.com/legal/consumer-terms]. Headless Claude Code under the user's own login is the documented setup-token use case [S: authentication]. How it squares with the automation clause on Pro and Max is unclear [I].
- **2026 enforcement.**
  - Feb 2026: docs updated to restrict OAuth to native apps [S: https://gigazine.net/gsc_news/en/20260220-anthropic-third-party-block].
  - 2026-04-04: third-party harnesses (OpenClaw first) stopped drawing on subscription limits and now need paid extra usage. This "applies to all third-party harnesses" [S: https://www.infoworld.com/article/4154435/anthropic-cuts-openclaw-access-from-claude-subscriptions-offers-credits-to-ease-transition.html].
  - Claude Code itself remains covered [S: same].
- **Team and Enterprise.** Seats are per member. Admins can enable usage credits ("extra usage") past seat limits, with spend caps per org, tier or member [S: https://support.claude.com/en/articles/12005970]. Shared org secrets should use API keys [S: github-actions]. I found no explicit rule on one seat driving a company platform, so this is unclear and should be checked with Anthropic sales [I].

## 4. Limits

- **Limit windows.** Pro and Max have a 5-hour session limit and a weekly limit. Max has an extra weekly limit for Fable. These are "shared across Claude and Claude Code" [S: https://support.claude.com/en/articles/11145838-using-claude-code-with-your-pro-or-max-plan]. There are also per-family Opus and Sonnet limits [S: errors]. Exact numbers are not published. Third-party reports say 5-hour limits doubled on 2026-05-06 [S: https://www.ai-toolbox.co/claude-management-and-productivity/claude-usage-limits-2026].
- **Concurrency.** I found no documented per-subscription concurrency cap. Parallel sandboxes all drain the same 5-hour and weekly pools, so N agents exhaust it N times faster [I].
- **When exhausted.** The CLI reads the `anthropic-ratelimit-unified-*` response headers [S: llm-gateway-protocol]. A fake 429 with `rate_limit_error` plus those headers gave [O]:
  - exit code 1
  - `-p --output-format json` with `is_error:true`, `api_error_status:429`, `terminal_reason:"api_error"`
  - `result: "You've hit your session limit · resets 4:33am (America/Sao_Paulo)"`

  A 429 without unified headers is treated as a throttle and retried [S: errors]. An expired token (fake 401) gave exit 1, `api_error_status:401`, and "Failed to authenticate. API Error: 401 OAuth token has expired" [O]. Interactive sessions can wait for the reset and resume, but `-p` does not [S: errors].
- **Models.** Model access follows the plan. With the fake token the CLI defaulted to `claude-sonnet-5-5` [O]. Fable on Max has its own weekly cap [S: support 11145838].

## Implications for a platform

- **Compliant path.** Each developer's own `CLAUDE_CODE_OAUTH_TOKEN` (from their own `claude setup-token`) is injected into *their* sandbox, the binary is unmodified, and the company accepts the Commercial Terms. This breaks today's "sandbox never holds a provider key" invariant for this mode [I].
- **Gateway swap is technically trivial but contrary to the docs.** The pattern is a grant in `CLAUDE_CODE_OAUTH_TOKEN` that the gateway swaps for the stored real token, and it works on the wire [O]. The docs forbid developers who "collect, store, or intermediate" subscription tokens. Don't build it without written OK from Anthropic.
- **Prefer seats with admin controls.** If the company buys Team or Enterprise seats, the credential is still per member, but admins get usage credits, spend caps and `forceLoginOrgUUID` controls. API keys or Workload Identity Federation remain the only clean option for a gateway-held credential.
- **Lock down egress.** Set `CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC=1` and allow egress only to the gateway, so a token in the sandbox can't be used elsewhere. Remember that inference runs over plain Bearer, so a token in a compromised sandbox can be stolen and used for a year [I].
- **Handle limits as failures.** Map exit 1 + `api_error_status:429` + "hit your … limit" to a non-retryable "subscription exhausted" outcome with a reset time. Retrying burns nothing but wastes attempts. Treat 401 as needs-reauth [O].
- **No refresh to manage.** Setup-tokens don't refresh, so there is no refresh-token rotation to coordinate. Never copy a `/login` `.credentials.json` into sandboxes, because parallel refreshes race [S: errors; I].
