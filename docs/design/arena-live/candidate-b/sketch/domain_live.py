"""Domain additions for live sessions. Pure: no I/O, no ACP framing, no SQL. Extends aidlc/dispatch/domain.py.

The task is still the session, and the ACP sessionId *is* the task id. Nothing new has a lifecycle of its own:

  Prompt         an ACP session/prompt is a turn. It is inserted like POST /turns and runs strictly in order (I3).
                 A prompt sent while a turn runs is a queued turn. `dispatch=interrupt` is today's interrupt=true.
  Cancel         session/cancel stamps cancel_requested_at on the running turn and on every queued turn. A queued
                 turn cancelled before it ran is *withdrawn*: it counts as finished and never reaches a runner.
  Steer          `_session/steering` adds text to the running turn. It is a row, delivered at most once. A steer the
                 agent never applied before its turn ended is promoted to a queued turn: nothing typed is lost.
  Agent request  a permission prompt or a question from the agent. A row per (attempt, request_key). Resolved once,
                 by the driver, a stored allow-always rule, the batch policy, or a timeout. Its pending state is
                 derived: pending iff unresolved and its attempt has no outcome. A lost sandbox needs no write.
  Setting        mode or model, as desired-state revisions. The runner applies the newest; a new attempt starts with it.
  Driver         one connection per task drives (prompt, cancel, steer, answer, set). A lease, shaped like the
                 terminal lease but its own table, because the gateway (role aidlc_api) and attach are separate writers.

`decide` changes in three places only (see `turn_deadline`, `last_activity_live`, `_close_why` note). `directive_for`
returns a RunnerPlan instead of one Directive: the lifecycle directive as today, plus the idempotent items the
runner link must carry (answers, resolutions, steers, a settings revision, steer promotions).
"""
from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime, timedelta
from enum import StrEnum
from types import MappingProxyType

from pydantic import BaseModel, ConfigDict

from aidlc.contracts import Directive, RunTurn
from aidlc.dispatch.domain import (
    SUBSCRIPTION_RULES,
    Act,
    Actor,
    AttemptRow,
    Denied,
    Handout,
    Limits,
    TaskPhase,
    TaskSnapshot,
    TaskSpec,
    TurnRow,
    TurnRunRow,
    Who,
)

from .contracts_live import CanonicalMode, ContentBlock, Decision, Json, LiveCaps, RequestKind

# --------------------------------------------------------------------------- limits and acts


class LiveLimits(Limits):
    """Limits gains one field. A request waits this long for a person, then the policy answers it.
    The turn's own deadline is paused while a request waits (see turn_deadline)."""

    request_timeout_s: int = 1800


class LiveAct(StrEnum):
    """New acts. Each goes through `authorize`, at the gateway on every method, and again at ticket redeem."""

    DRIVE = "drive"  # prompt, cancel, steer, set mode or model
    ANSWER = "answer"  # answer a permission prompt or a question
    WATCH = "watch"  # session/load and live updates; the same rule as READ


# A subscription's agent acts with the owner's plan, so driving and answering are the owner's alone. Watching is
# reading, which is the tenant's (events are redacted in the sandbox).
LIVE_SUBSCRIPTION_RULES: Mapping[str, Who] = MappingProxyType({
    **SUBSCRIPTION_RULES,
    LiveAct.DRIVE: Who.OWNER,
    LiveAct.ANSWER: Who.OWNER,
    LiveAct.WATCH: Who.TENANT,
})


def authorize_live(spec: TaskSpec, actor: Actor, act: Act | LiveAct) -> Denied | None:
    """`domain.authorize` over the extended rule table. Gateway-mode tasks keep today's rule: anyone in the tenant
    may drive, as anyone may send a follow-up today. The driver lease, not authorize, makes it one at a time."""
    raise NotImplementedError


# --------------------------------------------------------------------------- rows


class LiveTurnRow(TurnRow):
    """turn gains: the ACP prompt blocks, where it came from, and a bare cancel. `instruction` stays the text
    flattening of `prompt`, so briefs, history and the batch path read it unchanged."""

    prompt: tuple[ContentBlock, ...] = ()
    source: str = "api"  # api | acp | steer (a promoted steer)
    cancel_requested_at: datetime | None = None  # API, set once


class AgentRequestRow(BaseModel):
    """Ingest-owned (role aidlc_api, the gateway's runner link). One per agent request per attempt.
    resolved_* are set once, by compare-and-set on resolved_at IS NULL: the first answer wins."""

    model_config = ConfigDict(frozen=True)
    attempt_no: int
    request_key: str  # the runner's JSON-RPC id, stable across its reconnects
    turn_no: int
    kind: RequestKind
    body: Json  # the ACP params verbatim (toolCall, options; or the elicitation schema), redacted
    tool_name: str | None  # from the adapter, for allow-always rules; None when the vendor does not say
    requested_at: datetime
    resolved_at: datetime | None = None
    decision: Decision | None = None


class SteerRow(BaseModel):
    """API-owned insert; applied_at is ingest's (the runner said the agent accepted it)."""

    steer_no: int
    turn_no: int  # the turn it was sent into
    content: tuple[ContentBlock, ...]
    actor: str
    created_at: datetime
    applied_at: datetime | None = None
    promoted_turn_no: int | None = None  # derived from turn rows with source=steer and key steer:<n>


class SettingRow(BaseModel):
    """API-owned, append-only revisions of what the driver chose. The newest wins."""

    rev: int
    mode: CanonicalMode | None
    model: str | None
    actor: str
    created_at: datetime


class AllowRule(BaseModel):
    """API-owned: an allow_always answer, kept for the task so a retried attempt does not ask again."""

    tool_name: str
    option_hint: str  # the vendor's allow_always optionId for this tool, if it repeats; else the kind
    actor: str
    created_at: datetime


@dataclass(frozen=True)
class LiveSnapshot:
    """TaskSnapshot plus the live rows. The reconciler loads it as before; ingest loads the attempt's slice."""

    base: TaskSnapshot
    requests: tuple[AgentRequestRow, ...]
    steers: tuple[SteerRow, ...]
    settings: tuple[SettingRow, ...]
    rules: tuple[AllowRule, ...]
    driver_until: datetime | None  # the driver lease; a live driver counts as activity, like controller_until


# --------------------------------------------------------------------------- derived state


class RequestState(StrEnum):
    PENDING = "pending"
    RESOLVED = "resolved"
    EXPIRED = "expired"  # its attempt ended first (sandbox lost, runner died, cancel). Derived, never written


def request_state(r: AgentRequestRow, attempt: AttemptRow) -> RequestState:
    raise NotImplementedError  # resolved_at set -> RESOLVED; attempt.outcome set -> EXPIRED; else PENDING


def withdrawn(t: LiveTurnRow, runs: tuple[TurnRunRow, ...]) -> bool:
    """A queued turn cancelled before any attempt ran it. It finishes without a report and publishes nothing."""
    raise NotImplementedError  # t.cancel_requested_at is not None and no run has t.turn_no


def turn_deadline(run: TurnRunRow, requests: tuple[AgentRequestRow, ...], limits: LiveLimits, now: datetime) -> datetime:
    """The hard deadline `decide` compares with (TURN_DEADLINE). The turn clock stops while the agent waits on a
    person: started_at + turn_timeout_s + TURN_GRACE + the summed wait of this run's requests (open ones up to now).
    The runner computes the same soft deadline from the requests it forwarded."""
    raise NotImplementedError


def last_activity_live(s: LiveSnapshot, latest: AttemptRow) -> datetime:
    """`last_activity` plus: the driver lease, each request's resolved_at, each steer's created_at, each setting.
    A pending request does not need a term: its turn is running, and a running turn is never idle."""
    raise NotImplementedError


# decide(): the other change is in `_close_why` and `pending_turns`: both treat withdrawn turns as finished. A graceful
# close still waits for the running turn; a pending request inside it is part of that turn and ends by its timeout.


# --------------------------------------------------------------------------- prompts, cancels, steers (API side)


@dataclass(frozen=True)
class Placement:
    """Where an accepted prompt goes. The gateway inserts the turn row under the task row lock."""

    turn_no: int
    queued: bool  # a turn is running, so this one waits; the client's prompt response comes when it finishes
    interrupts: int | None  # dispatch=interrupt: the running turn that gets cancel_requested_at in the same tx


def place_prompt(
    spec: TaskSpec, phase: TaskPhase, turns: tuple[LiveTurnRow, ...], running: int | None, dispatch: str,
    cancel_requested: bool, close_requested: bool, closing: bool,
) -> Placement | str:
    """A placement, or why the session refuses (accepts_follow_up's reasons, unchanged). Turn 1 of an interactive task
    may now be absent: an interactive TaskSpec may omit `instruction`, and then the first prompt is turn 1."""
    raise NotImplementedError


def place_steer(caps: LiveCaps | None, running: int | None) -> int | str:
    """The running turn the steer joins, or why not: no turn running (send a prompt), or caps.steer is False."""
    raise NotImplementedError


def cancel_targets(turns: tuple[LiveTurnRow, ...], runs: tuple[TurnRunRow, ...]) -> tuple[int, ...]:
    """session/cancel: the running turn and every queued one. ACP says cancel ends "all ongoing operations",
    and a v1 client holds one open prompt request per queued turn, all of which must now answer `cancelled`."""
    raise NotImplementedError


def promotions(steers: tuple[SteerRow, ...], finished: Mapping[int, TurnRunRow]) -> tuple[int, ...]:
    """Steers to turn into queued turns now: never applied, and their turn has finished. The gateway inserts each
    with Idempotency-Key steer:<steer_no>, so running this twice inserts once."""
    raise NotImplementedError


def stop_reason(run: TurnRunRow | None, turn: LiveTurnRow, withdrawn_: bool) -> str | None:
    """The ACP stopReason that answers this turn's session/prompt, or None while it must stay open.

    succeeded/agent_failed -> end_turn (agent_failed adds _meta.aidlc.status), interrupted -> cancelled,
    capped -> max_turn_requests, timed_out -> cancelled (+status), withdrawn -> cancelled.
    infra and blocked -> None: the turn is not finished. It runs again (next attempt, or after the blocker clears)
    and the client's prompt stays open across a lost sandbox. The answer always follows done_turns, never the
    runner's own session/prompt response, which is transport only."""
    raise NotImplementedError


# --------------------------------------------------------------------------- agent requests


@dataclass(frozen=True)
class Resolution:
    """A decision the policy makes without a person. Ingest records it (CAS), then it is an Answer."""

    request_key: str
    decision: Decision


def resolve_without_person(
    spec: TaskSpec, limits: LiveLimits, r: AgentRequestRow, rules: tuple[AllowRule, ...], now: datetime,
) -> Resolution | None:
    """The one request policy. First match wins:

      batch (interactive=False)        permission -> the allow_once option (what bypass flags give today: the sandbox
                                       is the boundary); elicitation -> cancelled. via=policy
      a stored AllowRule for tool_name -> its allow_always option if offered, else allow_once. via=rule
      now >= requested_at + request_timeout_s
                                       permission -> reject_once (reason "nobody answered within N s");
                                       elicitation -> cancelled. via=timeout
      otherwise                        None: it waits for the driver
    """
    raise NotImplementedError


def answer_from_driver(r: AgentRequestRow, response: Json, actor: Actor) -> Decision | str:
    """Validate a driver's ACP response against the request's own options (optionId must be one of them), pick out
    `_meta.aidlc.reason`, and build the Decision. A string is a refusal (unknown option). Pure."""
    raise NotImplementedError


def rule_from(r: AgentRequestRow, d: Decision) -> AllowRule | None:
    """An allow_always answer on a request whose adapter named the tool becomes a task rule."""
    raise NotImplementedError


# --------------------------------------------------------------------------- directive_for, extended


@dataclass(frozen=True)
class RunnerView:
    """What the runner last said in Hello or Status. Replaces the poll's query parameters."""

    current: int | None
    ready: bool
    signed_in: bool | None
    open_requests: frozenset[str]
    steers_applied: frozenset[int]
    settings_rev: int


@dataclass(frozen=True)
class Answer:
    request_key: str
    decision: Decision


@dataclass(frozen=True)
class SteerCmd:
    steer_no: int
    turn_no: int
    content: tuple[ContentBlock, ...]


@dataclass(frozen=True)
class RunnerPlan:
    """Everything the runner link must carry right now. Every item is idempotent by its own id, so the gateway can
    send the whole plan again after any reconnect and the runner drops what it already has."""

    lifecycle: Directive  # RunTurn | Interrupt | Close | Wait, exactly today's meaning
    handout: Handout | None  # what ingest records with a RunTurn, unchanged
    resolutions: tuple[Resolution, ...]  # ingest records each (CAS), then sends it as an Answer
    answers: tuple[Answer, ...]  # resolved requests the runner still holds open (lost delivery or reconnect)
    steers: tuple[SteerCmd, ...]  # unapplied steers into the running turn
    settings: SettingRow | None  # the newest revision, when newer than RunnerView.settings_rev
    promote: tuple[int, ...]  # steer_nos to insert as queued turns


def directive_for_live(
    spec: TaskSpec, limits: LiveLimits, attempt: AttemptRow, turns: tuple[LiveTurnRow, ...], runs: tuple[TurnRunRow, ...],
    requests: tuple[AgentRequestRow, ...], steers: tuple[SteerRow, ...], settings: tuple[SettingRow, ...],
    rules: tuple[AllowRule, ...], view: RunnerView, *, now: datetime, resume_requested_at: datetime | None,
) -> RunnerPlan:
    """Pure projection of rows onto the runner link. Evaluated on hello, on every attempt_inbox NOTIFY, and on a
    5 s tick (the tick replaces the 20 s parked poll and is what fires request timeouts).

    lifecycle  domain.directive_for(spec, attempt, turns, runs, view.current, ...) with two changes:
               - a running turn with cancel_requested_at -> Interrupt (a bare interrupt, new)
               - withdrawn turns count as finished when picking the next turn
               RunTurn carries the turn's ACP prompt blocks (LiveRunTurn).
    resolutions [resolve_without_person(r) for r pending in this attempt]
    answers    [r resolved, r.request_key in view.open_requests]
    steers     [s for s unapplied, s.turn_no == the running turn, s.steer_no not in view.steers_applied]
    settings   newest setting if newest.rev > view.settings_rev
    promote    promotions(steers, done_turns)
    """
    raise NotImplementedError


class LiveRunTurn(RunTurn):
    """RunTurn gains the ACP blocks; `instruction` stays their text. The runner prefixes history briefs as a text
    block, as adapters do today."""

    prompt: tuple[ContentBlock, ...] = ()
    actor: str = "app"


# --------------------------------------------------------------------------- the driver


@dataclass(frozen=True)
class DriverLease:
    task_id: str
    conn_id: str
    actor: str
    lease_until: datetime


def may_take(lease: DriverLease | None, actor: Actor, spec: TaskSpec, takeover: bool, now: datetime) -> bool | Denied:
    """Free or expired: take it. Held: only with takeover, and on a subscription only between the owner's own
    connections (LiveAct.DRIVE is the owner's). Same shape as attach's terminal lease, its own table."""
    raise NotImplementedError


DRIVER_LEASE_S = timedelta(seconds=30)  # renewed every 10 s by the gateway while the socket lives
