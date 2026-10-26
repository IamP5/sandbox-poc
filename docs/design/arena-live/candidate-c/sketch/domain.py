"""Changes to src/aidlc/dispatch/domain.py. Still pure: no I/O, no clock reads, checked by the crash simulator.

What does not change: Task, Turn, TurnRun, Attempt, Checkpoint, `decide`, `admit`, the publish chain, I1..I5.
A live session adds no lifecycle. The new things are:

  SessionConfig  desired mode and model, API-owned rows (config_change), projected to the runner by directive_for.
  Session lease  the existing terminal lease, generalized to a channel: one driver per task, epoch-fenced.
  Approval view  derived at read time from coarse events plus the attempt's outcome. No row, no writer.

The pending permission request itself is owned by the runner, inside the running turn. That is the design's
central bet: a request cannot outlive the agent process waiting on it, so storing its liveness anywhere else would
be a copy that can only go stale.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta
from enum import StrEnum

from pydantic import BaseModel, ConfigDict, Field

from .contracts_live import LIVE_CAPS, AgentKind, Configure, Mode, SessionConfig

APP_ACTOR = "app"


# --------------------------------------------------------------------------- spec additions


class Limits(BaseModel):
    """Existing fields elided. approval_timeout_s must not exceed turn_timeout_s: the turn's soft deadline counts
    the wait, and a deadline that can never fire is a lie in the UI."""

    model_config = ConfigDict(frozen=True)
    turn_timeout_s: int = Field(1800, ge=30, le=8 * 3600)
    approval_timeout_s: int = Field(900, ge=10, le=8 * 3600)


# AgentSpec gains `mode: Mode = Mode.AUTO` (rev 0 of the session config).
# TaskSpec._subscription_rules gains:
#     if not self.interactive and self.agent.mode is not Mode.AUTO: raise ValueError("batch runs in auto mode")
#     if self.limits.approval_timeout_s > self.limits.turn_timeout_s: raise ValueError(...)
#     if LIVE_CAPS[kind].modes[self.agent.mode] == "no": raise ValueError("unsupported_mode")
# so a batch task can never raise a prompt nobody answers, and every interactive one has a bounded wait.


class ConfigChange(BaseModel):
    """API-owned, insert-only (table config_change). rev = previous + 1 under the task row lock."""

    model_config = ConfigDict(frozen=True)
    rev: int = Field(ge=1)
    mode: Mode | None  # None = unchanged
    model: str | None  # None = unchanged
    actor: str
    at: datetime


def current_config(initial_mode: Mode, initial_model: str | None, changes: tuple[ConfigChange, ...]) -> SessionConfig:
    """Fold the changes over rev 0. Derived, never stored, so the API and ingest cannot disagree on it."""
    cfg = SessionConfig(rev=0, mode=initial_mode, model=initial_model)
    for c in sorted(changes, key=lambda c: c.rev):
        cfg = SessionConfig(rev=c.rev, mode=c.mode or cfg.mode, model=c.model or cfg.model)
    return cfg


def config_refusal(agent: AgentKind, interactive: bool, mode: Mode | None, model: str | None) -> str | None:
    """Why PUT /config is refused (422), or None."""
    caps = LIVE_CAPS[agent]
    if not interactive:
        return "batch tasks run in auto mode"
    if mode is not None and caps.modes[mode] == "no":
        return f"unsupported_mode: {agent.value} has no {mode.value} mode"
    if model is not None and not caps.model_switch:
        return f"unsupported: {agent.value} cannot switch model in session"
    return None


# --------------------------------------------------------------------------- who may do what


class Act(StrEnum):
    # existing: CREATE, FOLLOW_UP, INTERRUPT, RESUME, TERMINAL_CONTROL, TERMINAL_VIEW, TAKEOVER, CLOSE, CANCEL,
    #           READ, REVOKE_SEAT, READ_AUDIT
    DRIVE = "drive"  # hold the session lease: answer, interrupt, steer
    WATCH = "watch"  # the live stream; redacted in the sandbox like every event
    CONFIGURE = "configure"  # mode and model


# SUBSCRIPTION_RULES additions. DRIVE and CONFIGURE spend the owner's plan; WATCH shows what READ already shows.
#   Act.DRIVE: Who.OWNER, Act.CONFIGURE: Who.OWNER, Act.WATCH: Who.TENANT


class Channel(StrEnum):
    TERMINAL = "terminal"  # the shared PTY, unchanged
    SESSION = "session"  # the agent's input


@dataclass(frozen=True)
class LeaseView:
    """One control_lease row as the API and the reconciler read it."""

    channel: Channel
    actor: str
    epoch: int
    until: datetime


@dataclass(frozen=True)
class Denied:
    code: str
    why: str


def driver_denied(leases: tuple[LeaseView, ...], actor: str, now: datetime) -> Denied | None:
    """The API's check on every act that drives through HTTP (follow-up, interrupt-with-instruction, configure,
    resume). While someone holds the live session lease, only that person drives, the app included. Without a
    live lease the old rules hold, so batch and apps that never open a live session are unaffected."""
    live = next((l for l in leases if l.channel is Channel.SESSION and l.until > now), None)
    if live is None or live.actor == actor:
        return None
    return Denied("not_driver", f"{live.actor} is driving this session")


def control_until(leases: tuple[LeaseView, ...]) -> datetime | None:
    """Replaces TaskSnapshot.controller_until: a live driver, like a live terminal controller, is activity
    for the idle timer. A watcher is not."""
    return max((l.until for l in leases), default=None)


# --------------------------------------------------------------------------- the runner's poll


def directive_for(
    spec,  # TaskSpec
    attempt,  # AttemptRow
    turns: tuple,  # TurnRow
    runs: tuple,  # TurnRunRow
    current: int | None,
    *,
    config: SessionConfig,  # current_config(...) of the task
    applied_rev: int,  # the runner's poll param `config`: the rev it runs with (0 at boot)
    now: datetime,
    resume_requested_at: datetime | None,
):
    """Today's projection plus one rule: a runner behind on config gets Configure. Order:

      running turn:  Interrupt (deadline, or a later turn with interrupt=true)
                     > re-hand RunTurn if `current` mismatches
                     > Configure if applied_rev < config.rev   (a mode switch mid-turn, where the agent allows it)
                     > Wait
      no turn:       Close if closing
                     > Configure if behind                       (before the turn, so it starts in the right mode)
                     > Wait if a subscription is not signed in
                     > re-run an unblocked blocked turn, or the next turn
                     > Wait

    Configure carries the whole config, not a delta, so applying it twice is a no-op and a runner that lost
    the answer gets the same directive on its next poll. A fresh attempt n+1 polls with rev 0 and converges.
    The live channel never changes these rows: steer, answer and live interrupt do not create or end turns.
    """
    raise NotImplementedError


def _configure_if_behind(config: SessionConfig, applied_rev: int) -> Configure | None:
    return Configure(config=config) if applied_rev < config.rev else None


# --------------------------------------------------------------------------- read side: approvals


@dataclass(frozen=True)
class ApprovalView:
    item_id: str
    attempt_no: int
    turn_no: int | None
    title: str
    status: str  # pending | allowed | denied | expired
    by: str | None
    requested_at: datetime


def approval_view(events: tuple, live_attempt_no: int | None) -> tuple[ApprovalView, ...]:
    """Fold approval.requested / approval.resolved coarse events (ordered by event.id). A request without a
    resolution is pending only while its attempt is the live one; otherwise it is expired, because the agent
    process that waited on it is gone. Derived at read time, so no process has to remember to expire anything.

    The task view uses it for `needs: "approval"`, so the app's task list can say "waiting for you" from SSE
    alone, without a live socket open. Answering still needs the live socket (a DRIVE ticket)."""
    raise NotImplementedError


def needs(phase: str, approvals: tuple[ApprovalView, ...], awaiting_credential: bool) -> str | None:
    """The one field a list view needs to show a badge: "approval", "sign_in" or None. Not a TaskPhase:
    the reconciler has no rule that depends on it, so it must not become a second lifecycle."""
    if awaiting_credential:
        return "sign_in"
    return "approval" if any(a.status == "pending" for a in approvals) else None


def approval_deadline(requested_at: datetime, turn_started_at: datetime, approval_timeout_s: int,
                      turn_timeout_s: int) -> datetime:
    """When the runner answers deny by itself: the earlier of the approval timeout and the turn's soft deadline.
    Pure so the runner, the UI countdown and the tests compute the same instant."""
    return min(requested_at + timedelta(seconds=approval_timeout_s), turn_started_at + timedelta(seconds=turn_timeout_s))
