# Arena task: run agents on each developer's own subscription

## Goal

A developer connects their own Claude, ChatGPT (Codex), GitHub Copilot or Kiro subscription once in the AIDLC app. Then the tasks they start run on that subscription instead of company API keys, both interactive sessions and, where the vendor allows it, unattended batch tasks. API-key mode through `llm-gateway` keeps working for teams that prefer it.

## Read first

- `docs/design/DESIGN.md`, `docs/design/RUNTIME.md`, `docs/design/RUNNER-PROTOCOL.md`: the session platform as built (OpenSandbox warm gVisor pools, per-attempt grant, gateway, attach terminals with tickets and a controller lease, the egress-proxy, `contracts.AGENTS`).
- `docs/research/subscriptions/claude-code.md`, `codex.md`, `copilot.md`, `kiro.md`, `opensandbox.md`: what each vendor supports and permits. These are fixed constraints.

## Hard constraints (from the research; not up for debate)

- **Vendor sign-in flows only.** A user authenticates through the vendor's own flow or with a credential the vendor issues to that user for headless use (Claude `/login` or `setup-token`, `codex login` or device auth, a GitHub user token with Copilot Requests, a Kiro API key). The platform never offers its own login for a vendor account.
- **Claude: never collect, store or relay a Claude.ai credential.** Anthropic's terms forbid it. A Claude subscription credential exists only inside that user's own sandbox, entered by the user through Anthropic's flow, and dies with the sandbox. Hosting Claude Code requires the company to accept Anthropic's Commercial Terms and to run the binary unmodified.
- **No interception of vendor TLS** and no swapping of subscription tokens at our gateway or proxy. The vendor CLI talks to the vendor directly, through the existing CONNECT-only allowlisting egress-proxy.
- **One person per credential.** A credential is used only for its owner's tasks. No pooling, no sharing a seat, no using one person's subscription for someone else's work.
- **Codex: one job at a time per sign-in** (refresh-token rotation; OpenAI's CI guidance). A stored Codex credential needs a single refresher.
- OpenSandbox has no user concept and its Credential Vault is unavailable on gVisor pools. The per-user layer is ours.

## What to decide

1. The domain: who owns a task (the requesting user), how a subscription connection is modelled per user and vendor, and how `AgentSpec`/`contracts.AGENTS` express "API key via gateway" vs "user subscription".
2. How a user connects each vendor: in-session sign-in through the terminal for every session, a stored user-issued credential (only where the vendor permits a third party to keep it), or both. The UX for interactive vs batch.
3. If anything is stored: where (a separate broker process, envelope encryption, KMS), how it reaches only its owner's sandbox (never a CR, a file in the work tree, or a log), refresh (single refresher), revoke, expiry handling (a distinct `credential_expired` outcome, not infra retry), and audit.
4. Owner-only interaction: who may send follow-ups, attach as controller, or view a session that runs on someone's personal subscription; how the current takeover and viewer rules change.
5. Network: which pool and egress profile subscription mode uses (direct vendor hosts through the CONNECT allowlist), and what the gateway still does.
6. Limits: subscription usage caps and errors (429 / limit reached) surfaced to the user; per-user concurrency (Codex 1).
7. Compliance switches: per-tenant enablement per vendor, admin controls, what the company must sign (Anthropic Commercial Terms), and what is surfaced to the user before they connect.

## Output

Write only inside your candidate directory:
- `DESIGN.md` per the architect rationale template (`/Users/tuba/.claude/plugins/cache/cursor-plugins/pstack/0.15.25/skills/architect/references/rationale-template.md`), usage first, under about 350 lines, with a per-vendor table and an "alternatives rejected" list.
- `sketch/`: Python and SQL with real types and signatures and `raise NotImplementedError` bodies: schema changes, contract and domain types, the broker interface if any, API endpoints, runner changes.
