"""What each vendor CLI says when the owner's plan, not our infrastructure, stopped a turn.

Subscription mode only: in gateway mode a 401 means the gateway refused our grant, which is infra. The strings come
from fakes and binary strings in docs/research/subscriptions/; each needs one real-account pass (SUBSCRIPTIONS.md
open question 4).
"""
from __future__ import annotations

import re
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from aidlc.contracts import AgentKind, Blocker, BlockerKind

Reset = Callable[[str, datetime], datetime | None]

WINDOWS: tuple[tuple[re.Pattern[str], str], ...] = (
    (re.compile(r"session|5-hour|five-hour", re.I), "session"),
    (re.compile(r"weekly|7-day", re.I), "weekly"),
    (re.compile(r"credit|quota", re.I), "credits"),
)


def no_reset(_text: str, _now: datetime) -> datetime | None:
    return None


@dataclass(frozen=True)
class Signals:
    """One vendor's refusals. The HTTP status wins over text, because text can quote anything."""

    expired: re.Pattern[str] | None
    limit: re.Pattern[str] | None
    not_entitled: re.Pattern[str] | None = None
    expired_status: frozenset[int] = frozenset({401})
    limit_status: frozenset[int] = frozenset({402, 429})
    not_entitled_status: frozenset[int] = frozenset()
    reset: Reset = no_reset

    def kind(self, status: int | None, text: str) -> BlockerKind | None:
        by_status: tuple[tuple[frozenset[int], BlockerKind], ...] = (
            (self.limit_status, "limit_reached"), (self.expired_status, "credential_expired"),
            (self.not_entitled_status, "not_entitled"))
        for statuses, kind in by_status:
            if status in statuses:
                return kind
        by_text: tuple[tuple[re.Pattern[str] | None, BlockerKind], ...] = (
            (self.limit, "limit_reached"), (self.expired, "credential_expired"), (self.not_entitled, "not_entitled"))
        return next((kind for pattern, kind in by_text if pattern is not None and pattern.search(text)), None)

    def classify(self, status: int | None, text: str, now: datetime) -> Blocker | None:
        kind = self.kind(status, text)
        if kind is None:
            return None
        detail = text.strip()[:500]
        if kind != "limit_reached":
            return Blocker(kind=kind, detail=detail)
        window = "credits" if status == 402 else next((w for p, w in WINDOWS if p.search(text)), "unknown")
        return Blocker(kind=kind, window=window, resets_at=self.reset(text, now), detail=detail)


# "You've hit your session limit · resets 4:33am (America/Sao_Paulo)" (claude-code.md, Limits). The stub prints an
# ISO time instead, so kind can re-hand a turn seconds later.
CLAUDE_RESET = re.compile(
    r"resets\s+(?:(?P<iso>\d{4}-\d\d-\d\dT[\d:.]+(?:Z|[+-]\d\d:\d\d))"
    r"|(?P<h>\d{1,2})(?::(?P<m>\d\d))?\s*(?P<ampm>[ap]m)(?:\s*\((?P<tz>[^)]+)\))?)", re.I)


def claude_reset(text: str, now: datetime) -> datetime | None:
    """The next such wall time after `now` in the zone the message names. No date is on the wire."""
    match = CLAUDE_RESET.search(text)
    if match is None:
        return None
    if match["iso"]:
        return datetime.fromisoformat(match["iso"].replace("Z", "+00:00"))
    try:
        zone = ZoneInfo(match["tz"]) if match["tz"] else UTC
    except (ZoneInfoNotFoundError, ValueError):
        zone = UTC
    hour = int(match["h"]) % 12 + (12 if match["ampm"].lower() == "pm" else 0)
    local = now.astimezone(zone)
    at = local.replace(hour=hour, minute=int(match["m"] or 0), second=0, microsecond=0)
    return (at if at > local else at + timedelta(days=1)).astimezone(UTC)


# "Authentication required" is ACP's authRequired, which claude-agent-acp sends in place of the CLI's own text.
CLAUDE = Signals(
    expired=re.compile(r"Login expired|OAuth token has expired|Failed to authenticate|Authentication required", re.I),
    limit=re.compile(r"hit your \w+ limit", re.I), reset=claude_reset)

SIGNALS: dict[AgentKind, Signals] = {
    AgentKind.CLAUDE_CODE: CLAUDE,
    AgentKind.STUB: CLAUDE,  # the stub prints Claude's shapes
    AgentKind.CODEX: Signals(
        expired=re.compile(r"\b401\b|unauthorized", re.I),
        limit=re.compile(r"usage_limit_reached|hit your usage limit", re.I)),
    # "token found but could not be validated" is also what a refused CONNECT produces (copilot.md, Proxy behaviour),
    # so it stays infra rather than expiring a good token. 403 as not_entitled is unverified.
    AgentKind.COPILOT: Signals(
        expired=None, limit=re.compile(r"\bquota\b|rate_limit", re.I), not_entitled_status=frozenset({403})),
    AgentKind.KIRO: Signals(
        expired=re.compile(r"\b401\b|unauthori[sz]ed", re.I),
        limit=re.compile(r"ThrottlingException|AdminJustInTimeThrottling|MONTHLY_REQUEST_COUNT"),
        not_entitled=re.compile(r"GetProfile(?! succeeded)")),
}
