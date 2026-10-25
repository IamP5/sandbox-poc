"""Delta to src/aidlc/dispatch/domain.py and src/aidlc/grant.py. Still pure: no I/O.

Added:
  Principal + authorize   the owner-only table, used by the API and re-checked by attach.
  Scope admission         `admit` generalised from tenant quota to any set of scopes per attempt,
                          so "one live Codex-subscription task per owner" is the same rule as tenant FIFO.
  Blocked turns           credential_expired / usage_limited: not done, not retried, re-handed by
                          directive_for on resume or after resets_at. TaskPhase.BLOCKED mirrors it.
"""
from __future__ import annotations

from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum

from pydantic import BaseModel, ConfigDict

from .contracts import AGENTS, BLOCKED_STATUSES, AgentKind, Plan

# --------------------------------------------------------------------------- grant (aidlc/grant.py)


class AttemptGrant(BaseModel):
    """Two fields added. The gateway refuses plan=subscription; the broker requires owner to match."""

    model_config = ConfigDict(frozen=True)
    task_id: str
    attempt_no: int
    sandbox_id: str
    tenant: str
    owner: str  # run.owner: the only person whose credential this attempt may receive
    agent: AgentKind
    plan: Plan
    max_budget_usd: float
    exp: int


# --------------------------------------------------------------------------- who may do what


@dataclass(frozen=True)
class Principal:
    """Resolved once at the API boundary (`principal_of`). PoC: X-AIDLC-User and X-AIDLC-Admin under the
    tenant token. Prod: a verified OIDC subject and role claim, in the same function."""

    tenant: str
    user: str | None  # None = the app itself, with no person (company plan only)
    admin: bool = False


class Act(StrEnum):
    READ = "read"  # task view, events, patch, branch
    FOLLOW_UP = "follow_up"
    RESUME = "resume"
    CONTROL = "control"  # terminal control, including takeover
    VIEW_TERMINAL = "view_terminal"
    CLOSE = "close"
    CANCEL = "cancel"


DRIVES_OR_SEES_CREDENTIAL = frozenset({Act.FOLLOW_UP, Act.RESUME, Act.CONTROL, Act.VIEW_TERMINAL})
STOPS = frozenset({Act.CLOSE, Act.CANCEL})


def authorize(p: Principal, task_tenant: str, owner: str, plan: Plan, act: Act, terminal_control: bool) -> str | None:
    """Why `p` may not do `act` on the task, or None.

    Company plan: the tenant's rules as today (control also needs terminal_control).
    Subscription plan: anything that drives the owner's credential or shows the owner's terminal is
    owner-only; stopping is owner or tenant admin; reading the work product is tenant-wide.
    """
    if p.tenant != task_tenant:
        return "not found"
    if plan is Plan.COMPANY:
        if act is Act.CONTROL and not terminal_control:
            return "this tenant may only view terminals"
        return None
    if act in DRIVES_OR_SEES_CREDENTIAL and p.user != owner:
        return "this session runs on its owner's personal subscription"
    if act in STOPS and p.user != owner and not p.admin:
        return "only the owner or an admin can stop a subscription session"
    return None


# --------------------------------------------------------------------------- admission by scopes


Scope = tuple[str, ...]  # ("tenant", t) | ("owner", t, owner, agent)


@dataclass(frozen=True)
class Waiting:
    task_id: str
    created_at: datetime
    scopes: tuple[Scope, ...]  # every scope this attempt would consume once bound


def scopes_for(tenant: str, owner: str, agent: AgentKind, plan: Plan) -> tuple[Scope, ...]:
    """Tenant scope always; an owner scope for every subscription route (the cap differs per route)."""
    if plan is Plan.COMPANY:
        return (("tenant", tenant),)
    return (("tenant", tenant), ("owner", tenant, owner, agent.value))


def owner_cap(agent: AgentKind, tenant_subscription_max_live: int) -> int:
    """min(route.max_live_per_owner, tenant setting). Codex is always 1."""
    route_cap = AGENTS[agent].route(Plan.SUBSCRIPTION).max_live_per_owner
    return min(route_cap, tenant_subscription_max_live) if route_cap else tenant_subscription_max_live


def admit(waiting: Iterable[Waiting], live: Mapping[Scope, int], caps: Mapping[Scope, int]) -> frozenset[str]:
    """FIFO by created_at; an attempt is admitted iff every scope it consumes has room, and admitting it
    takes one unit from each. A scope missing from `caps` has no room (fail closed)."""
    room = {scope: cap - live.get(scope, 0) for scope, cap in caps.items()}
    admitted: set[str] = set()
    for w in sorted(waiting, key=lambda w: w.created_at):
        if all(room.get(s, 0) > 0 for s in w.scopes):
            admitted.add(w.task_id)
            for s in w.scopes:
                room[s] -= 1
    return frozenset(admitted)


# --------------------------------------------------------------------------- blocked turns


class TaskPhase(StrEnum):
    QUEUED = "queued"
    STARTING = "starting"
    WORKING = "working"
    IDLE = "idle"
    BLOCKED = "blocked"  # new: the current turn is credential_expired or usage_limited; waiting for the owner or a reset
    CLOSING = "closing"
    SUCCEEDED = "succeeded"
    FAILED = "failed"
    TIMED_OUT = "timed_out"
    CANCELLED = "cancelled"


class TurnRunRow(BaseModel):
    """Ingest-owned. `tries` added: a blocked run handed out again resets report and started_at."""

    turn_no: int
    attempt_no: int
    started_at: datetime
    tries: int = 1
    report: object | None = None  # TurnReport
    received_at: datetime | None = None


def is_blocked(run: TurnRunRow) -> bool:
    return run.report is not None and run.report.status in BLOCKED_STATUSES  # type: ignore[attr-defined]


def done_turns(runs: Iterable[TurnRunRow]) -> dict[int, TurnRunRow]:
    """Changed: neither infra nor a blocked report finishes a turn."""
    return {r.turn_no: r for r in runs if r.report is not None and r.report.status != "infra" and not is_blocked(r)}  # type: ignore[attr-defined]


def blocked_run(latest_attempt_no: int, runs: Iterable[TurnRunRow]) -> TurnRunRow | None:
    """The latest attempt's blocked run, if any. At most one: a blocked turn stops the queue."""
    return next((r for r in runs if r.attempt_no == latest_attempt_no and is_blocked(r)), None)


def unblocked(run: TurnRunRow, now: datetime, resume_requested_at: datetime | None) -> bool:
    """A resume newer than the blocked report, or a usage limit whose reset time has passed.
    credential_expired never unblocks by time: someone must sign in again or reconnect."""
    assert run.report is not None and run.received_at is not None
    if resume_requested_at is not None and resume_requested_at > run.received_at:
        return True
    resets_at = run.report.resets_at  # type: ignore[attr-defined]
    return run.report.status == "usage_limited" and resets_at is not None and now >= resets_at  # type: ignore[attr-defined]


@dataclass(frozen=True)
class Handout:
    """What ingest must record with the directive. retry=True resets the blocked turn_run row (CAS on its
    blocked status, tries + 1) instead of inserting one."""

    turn_no: int
    retry: bool


def directive_for(spec, attempt, turns, runs, current: int | None, now: datetime,
                  resume_requested_at: datetime | None):  # -> tuple[Directive, Handout | None]
    """Changed order, everything else as today:
      1. a running turn: interrupt / re-send / wait (unchanged)
      2. close_reason set: Close (a blocked turn never delays a close)
      3. a blocked run: RunTurn(same turn_no) + Handout(retry=True) if `unblocked`, else Wait
      4. the next undone, unhanded turn: RunTurn + Handout(retry=False)
    """
    raise NotImplementedError


def last_activity(s, latest) -> datetime:
    """Changed: a blocked usage_limited run's resets_at counts as activity, so the idle clock starts at the
    reset, not at the 429. credential_expired runs use their received_at: the owner has to act."""
    raise NotImplementedError


def close_phase(s, why: str = "") -> tuple[TaskPhase, str]:
    """Changed for batch: a turn 1 that is blocked when the session closes gives
    FAILED with reason '<status>: <reason>' (and resets_at for usage_limited), never 'closed before turn 1'."""
    raise NotImplementedError


# decide(): unchanged except the phase mirror: BLOCKED when blocked_run(...) is not None and nothing is
# running (checked before WORKING). A blocked turn never ends an attempt, so retries and max_attempts are
# untouched, and pending_turns() skips the blocked turn so later turns wait behind it (I3 holds).
