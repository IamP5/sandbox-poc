"""What an owner reads before connecting a plan, per agent and disclosure version. People review this text, so it is
data: one entry per (agent, version), never assembled in a handler. A new SubscriptionProfile.disclosure_version
needs its own entry here, and every owner consents again.
"""
from __future__ import annotations

from collections.abc import Mapping
from types import MappingProxyType

from aidlc.contracts import AgentKind

_ONLY_YOU = ("Only you can drive these sessions, watch them, or open their terminal. Teammates can read a session's "
             "state, events and patch; an admin can stop a session but not drive it.")
_ONE_PLAN = "Every session you run on this plan draws on the same plan limits, so parallel sessions use them up faster."
_LIMITS = ("When the vendor says a limit is reached, the turn stops and waits in the same session. It runs again when the "
           "limit resets, or when you resume it. We never retry against the vendor on our own.")
_BATCH = "Unattended runs use this plan only where your admin allows them."
_TERMINAL = "The agent, and anyone at your terminal, which is only you, can read it there."

DISCLOSURES: Mapping[tuple[AgentKind, str], tuple[str, ...]] = MappingProxyType({
    (AgentKind.CLAUDE_CODE, "2026-10-25.1"): (
        "You sign in with Anthropic's own login in the session terminal, every session. We never receive, store or "
        "forward your Claude credential.",
        f"While the session runs, the sign-in lives in your sandbox at ~/.claude/.credentials.json. {_TERMINAL} It is "
        "deleted with the sandbox.",
        _ONLY_YOU,
        _ONE_PLAN,
        _LIMITS,
        "There are no unattended Claude runs on a personal plan: every session needs you to sign in. Use company mode "
        "for large fan-outs.",
        "Use a Claude Team or Enterprise seat where you can, rather than a personal Pro or Max plan.",
        "To revoke: end your sessions here, then sign out of active sessions in your Claude account settings.",
    ),
    (AgentKind.CLAUDE_CODE, "2026-10-26.1"): (
        "You sign in with Anthropic's own login in the session terminal, every session. We never receive, store or "
        "forward your Claude credential.",
        f"While the session runs, the sign-in lives in your sandbox at ~/.claude/.credentials.json. {_TERMINAL} It is "
        "deleted with the sandbox.",
        "Live sessions run Claude Code through Anthropic's Agent SDK on your sign-in, so you can stream, steer and "
        "answer its prompts. Anthropic may treat this as a third-party harness: it may bill these sessions as extra "
        "usage instead of drawing on your plan limits, and its terms for Agent SDK products apply to your account.",
        _ONLY_YOU,
        _ONE_PLAN,
        _LIMITS,
        "There are no unattended Claude runs on a personal plan: every session needs you to sign in. Use company mode "
        "for large fan-outs.",
        "Use a Claude Team or Enterprise seat where you can, rather than a personal Pro or Max plan.",
        "To revoke: end your sessions here, then sign out of active sessions in your Claude account settings.",
    ),
    (AgentKind.CLAUDE_CODE, "2026-10-26.2"): (
        "You sign in with Anthropic's own login in the session terminal, every session. We never receive, store or "
        "forward your Claude credential.",
        f"While the session runs, the sign-in lives in your sandbox at ~/.claude/.credentials.json. {_TERMINAL} It is "
        "deleted with the sandbox.",
        "Live sessions run Claude Code through Anthropic's Agent SDK on your sign-in, so you can stream, steer and "
        "answer its prompts. Anthropic may treat this as a third-party harness: it may bill these sessions as extra "
        "usage instead of drawing on your plan limits, and its terms for Agent SDK products apply to your account.",
        _ONLY_YOU,
        _ONE_PLAN,
        _LIMITS,
        "There are no unattended Claude runs and no company key to fall back on: every Claude session runs on a "
        "person's own plan and needs that person to sign in.",
        "Use a Claude Team or Enterprise seat where you can, rather than a personal Pro or Max plan.",
        "To revoke: end your sessions here, then sign out of active sessions in your Claude account settings.",
    ),
    (AgentKind.CODEX, "2026-10-25.1"): (
        "You connect once by running `codex login --device-auth` in an enrollment session. Our credential broker keeps "
        "the resulting auth.json encrypted for your seat alone and hands it only to your own sessions.",
        f"In each session the sign-in is written to ~/.codex/auth.json in your sandbox. {_TERMINAL}",
        "Codex rotates its sign-in, so one of your sessions holds it at a time and the others queue. If a sandbox dies "
        "right after a rotation, you may need to sign in again.",
        _ONLY_YOU,
        _ONE_PLAN,
        _LIMITS,
        _BATCH,
        "To revoke: disconnect here, which deletes our copy and cancels your live Codex sessions, then sign the device "
        "out in your ChatGPT security settings.",
    ),
    (AgentKind.COPILOT, "2026-10-25.1"): (
        "You paste a fine-grained GitHub token with the Copilot Requests permission (github_pat_...). Your browser sends "
        "it straight to our credential broker, which keeps it encrypted for your seat alone.",
        f"In each session the token is in the Copilot CLI's environment inside your sandbox. {_TERMINAL}",
        _ONLY_YOU,
        _ONE_PLAN,
        _LIMITS,
        _BATCH,
        "To revoke: disconnect here, which deletes our copy and cancels your live Copilot sessions, then delete the "
        "token in your GitHub developer settings.",
    ),
    (AgentKind.KIRO, "2026-10-25.1"): (
        "You paste a Kiro API key (ksk_..., paid plans). Your browser sends it straight to our credential broker, which "
        "keeps it encrypted for your seat alone.",
        f"In each session the key is in the Kiro CLI's environment inside your sandbox. {_TERMINAL}",
        _ONLY_YOU,
        _ONE_PLAN,
        _LIMITS,
        _BATCH,
        "To revoke: disconnect here, which deletes our copy and cancels your live Kiro sessions, then delete the key in "
        "your Kiro account.",
    ),
    (AgentKind.STUB, "2026-10-25.1"): (
        "The stub agent's fake plan, for testing the subscription path. Nothing here reaches a vendor.",
        _ONLY_YOU,
        _LIMITS,
    ),
})
