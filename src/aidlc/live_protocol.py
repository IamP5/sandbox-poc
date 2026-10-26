"""aidlc.session.v1: what a client outside the cluster speaks to dispatch-api to drive a live session.

One WebSocket per task, wss://<api>/v1/tasks/{task_id}/live, offered with subprotocol PROTOCOL.
  browser:     the first frame is Auth with a ticket from POST /v1/tasks/{id}/live (single use, 60 s)
  non-browser: credentials on the upgrade
The same model without a socket: GET /v1/tasks/{id}/events is SSE of the durable lane (no deltas), and
POST /v1/tasks/{id}/commands takes one CommandFrame's {id, cmd} and answers a Receipt.

Catch-up: the server subscribes to notifications first, then sends one Snapshot as of high_water, every durable
event with after < id <= high_water, then Synced, then live frames. A client drops any EventFrame whose id is at or
below its cursor, and merges DeltaFrame with agent.text and agent.thought by (stream, offset).

Text offsets (DeltaFrame.offset, agent.text and agent.thought offsets) count Unicode code points of the redacted
text, the way Python's len counts them. A JavaScript client must not use UTF-16 indices (String.length, slice):
count with Array.from(text), or an emoji shifts every later offset by one.
"""
from __future__ import annotations

from collections.abc import Mapping
from datetime import datetime
from types import MappingProxyType
from typing import Annotated, Literal

from pydantic import BaseModel, ConfigDict, Field, model_validator

from aidlc.contracts import (
    Decision,
    DeltaKind,
    EventType,
    LiveCaps,
    LiveSettings,
    Mode,
    RequestOption,
    ToolKind,
)

PROTOCOL = "aidlc.session.v1"

# Close codes, aligned with the terminal's.
CLOSE_BAD_FRAME = 4400  # a bad frame, or the wrong subprotocol
CLOSE_BAD_CREDENTIAL = 4401  # a bad ticket or token
CLOSE_FORBIDDEN = 4403  # not allowed to read this task
CLOSE_UNKNOWN_TASK = 4404
# A finished task does not close the socket: the client sees the terminal state frame and closes itself.

# --------------------------------------------------------------------------- commands (a person's intent)


class Send(BaseModel):
    kind: Literal["send"] = "send"
    text: str = Field(min_length=1, max_length=50_000)
    dispatch: Literal["queue", "steer", "interrupt"] = "queue"
    # queue     a new turn after the ones ahead of it
    # steer     join the running turn; refused when nothing runs or the agent cannot steer
    # interrupt a new turn, and stop the running one so the queue moves on


class AnswerRequest(BaseModel):
    """Answer by the agent's own option_id, or by a decision the API maps to one of the request's options."""

    kind: Literal["answer"] = "answer"
    request_id: str = Field(min_length=1, max_length=200)
    option_id: str | None = Field(None, min_length=1, max_length=200)
    decision: Decision | None = None
    values: dict | None = None  # a question's answer, with decision "answer"
    reason: str = Field("", max_length=2000)  # a deny's reason

    @model_validator(mode="after")
    def _one_choice(self) -> AnswerRequest:
        if (self.option_id is None) == (self.decision is None):
            raise ValueError("answer with an option_id or a decision, not both")
        if (self.decision == "answer") != (self.values is not None):
            raise ValueError("a question's answer carries values, and only it does")
        return self


class InterruptTurn(BaseModel):
    """Stop the running turn and keep the session. The queue behind it runs next."""

    kind: Literal["interrupt"] = "interrupt"
    turn_no: int | None = None  # None = whatever runs now; a number guards against stopping the next turn


class Configure(BaseModel):
    kind: Literal["configure"] = "configure"
    mode: Mode | None = None
    model: str | None = Field(None, min_length=1, max_length=200)

    @model_validator(mode="after")
    def _changes_something(self) -> Configure:
        if self.mode is None and self.model is None:
            raise ValueError("configure a mode, a model, or both")
        return self


class TakeControl(BaseModel):
    kind: Literal["take_control"] = "take_control"


class Release(BaseModel):
    kind: Literal["release"] = "release"


Command = Annotated[Send | AnswerRequest | InterruptTurn | Configure | TakeControl | Release, Field(discriminator="kind")]

DenialCode = Literal[
    "not_owner",  # a subscription task: only its owner drives it
    "not_driver",  # another person holds the driver lease; take_control first
    "batch",  # a batch task has nobody to drive it
    "refused",  # the session takes no turn now (closing, finished, an enrollment)
    "not_running",  # nothing runs to steer or interrupt
    "steer_unsupported",
    "unsupported",  # a mode or model switch this agent cannot do, or no live agent at all
    "unknown_request",
    "already_answered",
    "expired",  # the agent that asked is gone
    "bad_answer",  # the answer does not fit the request
    "id_taken",  # another person's command already has this id
]

# POST /commands answers a denied Receipt with this status; an accepted one is 202.
DENIAL_STATUS: Mapping[DenialCode, int] = MappingProxyType({
    "not_owner": 403,
    "not_driver": 409,
    "batch": 409,
    "refused": 409,
    "not_running": 409,
    "steer_unsupported": 422,
    "unsupported": 422,
    "unknown_request": 404,
    "already_answered": 409,
    "expired": 409,
    "bad_answer": 422,
    "id_taken": 409,
})

# --------------------------------------------------------------------------- client -> server


class Auth(BaseModel):
    type: Literal["auth"] = "auth"
    ticket: str


class Subscribe(BaseModel):
    type: Literal["subscribe"] = "subscribe"
    after: int | None = None  # the last durable event id this client holds; None = the whole history
    client_id: str = Field(min_length=1, max_length=200)  # stable per tab or local install; named in the audit


class CommandFrame(BaseModel):
    type: Literal["command"] = "command"
    id: str = Field(min_length=1, max_length=64)  # client-minted ULID; resending it returns the same Receipt
    cmd: Command


class Ping(BaseModel):
    type: Literal["ping"] = "ping"


ClientFrame = Annotated[Auth | Subscribe | CommandFrame | Ping, Field(discriminator="type")]

# --------------------------------------------------------------------------- server -> client

RequestFate = Literal["pending", "answered", "resolved", "expired"]
"""Derived, never stored (live_domain.request_fate). answered = a person's answer is on its way to the agent;
expired = the attempt that asked ended with it open, so nothing can answer it."""


class RequestView(BaseModel):
    request_id: str
    attempt: int
    kind: Literal["permission", "question"]
    turn_no: int
    tool_call_id: str | None
    title: str
    tool_kind: ToolKind | None
    rule_prefix: str | None  # what an allow always stores (RequestOpened.rule_prefix); None = it stores no rule
    options: tuple[RequestOption, ...]
    question_schema: dict | None
    opened_at: datetime
    deadline: datetime | None
    fate: RequestFate


class DriverView(BaseModel):
    actor: str | None  # None = nobody drives; the first command takes the lease
    until: datetime | None
    you: Literal["driver", "watcher"]


class SessionSnapshot(BaseModel):
    """What a client needs beyond the durable log, built in one read transaction as of high_water."""

    task: dict  # dispatch-api's TaskView, unchanged
    attempt: int | None
    caps: LiveCaps | None  # None = this session runs turn by turn, with no live agent
    settings: LiveSettings  # desired
    settings_rev: int
    settings_applied_rev: int  # what the agent runs with; lower while a change is in flight
    running_turn: int | None
    queued_turns: tuple[int, ...]
    requests: tuple[RequestView, ...]  # the open ones, and the last attempt's expired ones
    missed_steers: tuple[str, ...]  # steer ids whose turn ended before delivery: offer to send them as a turn
    driver: DriverView
    high_water: int  # the durable event id the snapshot is consistent with


class SnapshotFrame(BaseModel):
    type: Literal["snapshot"] = "snapshot"
    snapshot: SessionSnapshot


class EventFrame(BaseModel):
    """One durable event row. data is the payload model EVENT_PAYLOADS names for its type."""

    type: Literal["event"] = "event"
    id: int
    attempt: int
    turn_no: int | None
    ts: datetime
    event: EventType
    data: dict


class DeltaFrame(BaseModel):
    type: Literal["delta"] = "delta"
    attempt: int
    turn_no: int
    stream: str
    kind: DeltaKind
    offset: int
    text: str


class Synced(BaseModel):
    type: Literal["synced"] = "synced"
    high_water: int


class StateFrame(BaseModel):
    """The task's phase changed. Carries no id, like the SSE state frame."""

    type: Literal["state"] = "state"
    task: dict


class ControlFrame(BaseModel):
    """The driver lease changed hands. A watcher's UI disables its inputs."""

    type: Literal["control"] = "control"
    driver: DriverView


class Receipt(BaseModel):
    """The intent is committed (or refused), not acted on: the agent's action shows up as an event."""

    model_config = ConfigDict(frozen=True)
    type: Literal["receipt"] = "receipt"
    id: str
    ok: bool
    error: DenialCode | None = None
    detail: str = ""
    turn_no: int | None = None  # send queue or interrupt: the new turn; steer: the turn it joins

    @model_validator(mode="after")
    def _refusal_has_code(self) -> Receipt:
        if self.ok == (self.error is not None):
            raise ValueError("a refused receipt carries an error code, and only a refused one does")
        return self


class Error(BaseModel):
    """A protocol problem with this socket. lagged = the server dropped frames for a slow reader: subscribe again
    with your cursor. internal = the server failed on this frame and the socket stays open: a command may be resent
    with the same id."""

    type: Literal["error"] = "error"
    code: Literal["bad_frame", "not_subscribed", "lagged", "internal"]
    detail: str = ""


class Pong(BaseModel):
    type: Literal["pong"] = "pong"


ServerFrame = Annotated[
    SnapshotFrame | EventFrame | DeltaFrame | Synced | StateFrame | ControlFrame | Receipt | Error | Pong,
    Field(discriminator="type"),
]
