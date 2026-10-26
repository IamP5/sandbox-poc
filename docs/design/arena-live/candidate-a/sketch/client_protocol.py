"""The AIDLC session protocol: what a client outside the cluster speaks to dispatch-api. Documented, versioned,
plain JSON. Shared by the server, our Python clients (local_client.py) and the web app's generated TS types.

One WebSocket per task:   wss://<api>/v1/tasks/{task_id}/live
  browser:     the first frame is {"type": "auth", "ticket": ...}, from POST /v1/tasks/{id}/live (single use, 60 s)
  non-browser: Authorization on the upgrade (tenant token + X-Actor on kind; a verified OIDC token in prod)
The same frames without a socket, for backends:
  GET  /v1/tasks/{id}/events     SSE of the durable lane only (no deltas), Last-Event-ID resumes. Unchanged URL.
  POST /v1/tasks/{id}/commands   one Command, body {"id": <client ULID>, "cmd": {...}}, answers a Receipt.
Both transports call the same LiveService.submit; there is one command model and one event model.

Catch-up (copied from t3code): the server subscribes to notifications first, then sends one Snapshot as of
high_water, then every durable event with after < id <= high_water, then Synced, then live Event and Delta frames.
The client drops any Event with id <= its cursor and merges Delta and agent.text by (stream, offset).
"""
from __future__ import annotations

from datetime import datetime
from typing import Annotated, Literal

from pydantic import BaseModel, Field

from live_contracts import AgentCaps, Mode, RequestOption, SessionSettings
from live_domain import Command

PROTOCOL = "aidlc.session.v1"  # offered as the WS subprotocol; a mismatch closes 4400

# --------------------------------------------------------------------------- client -> server


class Auth(BaseModel):
    type: Literal["auth"] = "auth"
    ticket: str


class Subscribe(BaseModel):
    type: Literal["subscribe"] = "subscribe"
    after: int | None = None  # the last durable event id this client holds; None = full history
    client_id: str  # stable per browser tab or local client install; names the connection in receipts


class CommandFrame(BaseModel):
    type: Literal["command"] = "command"
    id: str  # client-minted ULID. Re-sending the same id returns the same Receipt and does nothing else
    cmd: Command


class Ping(BaseModel):
    type: Literal["ping"] = "ping"


ClientFrame = Annotated[Auth | Subscribe | CommandFrame | Ping, Field(discriminator="type")]

# --------------------------------------------------------------------------- server -> client


class PendingRequestView(BaseModel):
    request_id: str
    kind: Literal["permission", "question"]
    turn_no: int
    tool_call_id: str | None
    title: str
    options: tuple[RequestOption, ...]
    question_schema: dict | None
    opened_at: datetime
    deadline: datetime | None
    fate: Literal["pending", "answered", "expired"]  # answered = an answer is on its way to the agent


class DriverView(BaseModel):
    actor: str | None  # None = nobody drives; the first command takes the lease
    until: datetime | None
    you: Literal["driver", "watcher"]


class SessionSnapshot(BaseModel):
    """Everything a client needs that is not in the durable log, or that the log would make it fold itself.
    Built in one read transaction at high_water."""

    task: dict  # api.TaskView, unchanged (state, turns, branch, terminal, result, blocker)
    attempt: int | None
    caps: AgentCaps
    settings: SessionSettings  # desired
    settings_rev: int
    settings_applied_rev: int  # what the agent runs with; differs while a change is in flight
    running_turn: int | None
    queued_turns: tuple[int, ...]
    pending_requests: tuple[PendingRequestView, ...]  # includes expired ones of the last attempt, once
    missed_steers: tuple[str, ...]  # steer ids whose turn ended before delivery: offer "send as next turn"
    driver: DriverView
    high_water: int  # durable event id the snapshot is consistent with


class SnapshotFrame(BaseModel):
    type: Literal["snapshot"] = "snapshot"
    snapshot: SessionSnapshot


class EventFrame(BaseModel):
    """One durable event: the row from `event`, payload = a live_contracts model by `event`."""

    type: Literal["event"] = "event"
    id: int
    attempt: int
    turn_no: int | None
    ts: datetime
    event: str  # LiveEventType
    data: dict


class DeltaFrame(BaseModel):
    type: Literal["delta"] = "delta"
    attempt: int
    turn_no: int
    stream: str
    kind: Literal["text", "thought", "tool_output"]
    offset: int
    text: str


class Synced(BaseModel):
    type: Literal["synced"] = "synced"
    high_water: int


class Receipt(BaseModel):
    """Ack = the intent is committed, not that the agent acted. The agent's action shows up as an event."""

    type: Literal["receipt"] = "receipt"
    id: str
    ok: bool
    error: str | None = None  # not_driver | not_owner | not_running | steer_unsupported | already_answered |
    #                           expired | refused | unsupported_mode | batch
    detail: str = ""
    turn_no: int | None = None  # send queue/interrupt: the new turn; send steer: the target turn


class ControlFrame(BaseModel):
    """Pushed when the driver lease changes hands. A watcher's UI disables its inputs."""

    type: Literal["control"] = "control"
    driver: DriverView


class StateFrame(BaseModel):
    """The task's phase changed (today's SSE `state`). Carries no id, as today."""

    type: Literal["state"] = "state"
    task: dict


class Resync(BaseModel):
    """The server dropped frames for this client (slow consumer). Re-subscribe with your cursor."""

    type: Literal["resync"] = "resync"


class Pong(BaseModel):
    type: Literal["pong"] = "pong"


ServerFrame = Annotated[
    SnapshotFrame | EventFrame | DeltaFrame | Synced | Receipt | ControlFrame | StateFrame | Resync | Pong,
    Field(discriminator="type"),
]

# Close codes, aligned with the terminal's: 4400 bad frame or protocol, 4401 bad ticket or token, 4403 not allowed
# to read this task, 4404 unknown task, 4429 too many sockets for this actor. A finished task does not close the
# socket: the client sees the terminal state frame and closes itself.

MODES: tuple[Mode, ...] = ("plan", "ask", "edits", "auto")
