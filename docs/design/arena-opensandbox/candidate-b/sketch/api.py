"""dispatch-api: public API on :8080, sandbox ingest on :8081, one process, role aidlc_api. It holds no cluster
credential and no OpenSandbox key. It writes intent to Postgres and NOTIFYs; the reconciler acts.

Unchanged from today: POST /v1/runs (TaskSpec gains `session`), GET /v1/runs/{id}, GET /v1/tasks/{id},
POST /v1/tasks/{id}/cancel, POST /v1/runs/{id}/cancel, GET /v1/tasks/{id}/patch, the run SSE stream and its Hub.
New or changed is below.
"""
from __future__ import annotations

from datetime import datetime
from typing import Literal

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse, StreamingResponse
from pydantic import BaseModel, ConfigDict, Field

from aidlc.backend import BackendCaps
from aidlc.contracts import CheckpointRequest, Directive, SessionInput, SyncRequest, TurnReport
from aidlc.domain import TaskPhase, TurnState


# --------------------------------------------------------------------------- public wire models


class TurnRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    instruction: str = Field(min_length=1, max_length=50_000)


class TurnView(BaseModel):
    turn_no: int
    kind: Literal["agent", "checkpoint"]
    state: TurnState
    instruction: str
    summary: str | None  # from the report
    created_by: str
    created_at: datetime
    finished_at: datetime | None
    published_sha: str | None  # the branch head after this turn, once published


class TerminalView(BaseModel):
    available: bool  # backend.caps.terminal and a sandbox is Running
    controller: str | None  # who holds the lease now
    controller_since: datetime | None


class TaskView(BaseModel):
    """Today's TaskView plus: `state` has the new phases, `turns`, `terminal`, `caps`, and `result` appears as soon as
    any turn is published (the branch is live while the session is idle), with `head_sha` = the newest published commit."""

    id: str
    run_id: str
    key: str
    state: TaskPhase
    reason: str
    gen: int | None
    closing: bool
    turns: list[TurnView]
    terminal: TerminalView
    caps: BackendCaps
    result: dict | None


class TerminalTicketRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    mode: Literal["view", "control"] = "view"
    takeover: bool = False  # control only: evict the current controller (they are told and audited)


class TerminalTicket(BaseModel):
    url: str  # wss://<attach host>/attach
    ticket: str  # opaque, single use, 30 s. Sent as ?ticket= on the WebSocket URL
    expires_at: datetime
    mode: Literal["view", "control"]
    controller: str | None


# --------------------------------------------------------------------------- public routes


def add_session_routes(app: FastAPI, deps) -> None:
    @app.post("/v1/tasks/{task_id}/turns", status_code=202)
    async def send_turn(task_id: str, body: TurnRequest, request: Request) -> JSONResponse:
        """Follow-up instruction. Requires Idempotency-Key (1..200 chars); X-Aidlc-User is recorded.
        404 unknown task (tenant-scoped); 409 `session_closed` when phase is not accepts_turns, close/cancel is
        requested, or session.max_turns is reached; 409 `not_interactive` for a oneshot task; replay of the same
        key and body returns the existing turn with 200; same key, different body 422.
        One transaction: lock the task row, allocate turn_no = max + 1, INSERT turn, NOTIFY task_changed + turn_ready.
        The long-polling runner is woken in this same process, so the agent starts within milliseconds."""
        raise NotImplementedError

    @app.get("/v1/tasks/{task_id}/turns")
    async def list_turns(task_id: str, request: Request) -> JSONResponse:
        raise NotImplementedError

    @app.post("/v1/tasks/{task_id}/turns/{turn_no}/interrupt", status_code=202)
    async def interrupt_turn(task_id: str, turn_no: int, request: Request) -> JSONResponse:
        """Sets turn.interrupt_requested_at once. The runner learns it on its next /sync (<= 5 s while a turn runs),
        kills the agent's process group and reports `interrupted`. The session returns to idle (interactive) or ends
        (oneshot, via session_outcome). 200 and no change if the turn already has a report."""
        raise NotImplementedError

    @app.post("/v1/tasks/{task_id}/close", status_code=202)
    async def close_task(task_id: str, request: Request) -> JSONResponse:
        """Graceful end: sets close_requested_at once. The running turn finishes, hand edits are checkpointed, every
        succeeded turn is published, then the sandbox stops and the task becomes succeeded. Idempotent.
        `cancel` stays the abrupt end: it kills the running turn and discards it."""
        raise NotImplementedError

    @app.post("/v1/tasks/{task_id}/terminal", status_code=201)
    async def mint_terminal_ticket(task_id: str, body: TerminalTicketRequest, request: Request) -> JSONResponse:
        """Authorization is decided here, once. 401 unknown tenant. 404 task not in tenant. 409 `terminal_unsupported`
        (backend.caps.terminal false) or `no_sandbox` (phase not starting/running/idle/closing; `control` is also refused
        while closing, because the drain checkpoint must see a quiet tree). 403 when mode == control and not
        tenant.terminal_control. X-Aidlc-User is required: it is the lease holder and the audit
        subject. Inserts a terminal_ticket (sha256 only), expiry now()+30 s, and returns the plaintext once.
        The response says who controls now so the app can offer 'take over'. No OpenSandbox key is involved."""
        raise NotImplementedError

    @app.get("/v1/tasks/{task_id}/events")
    async def task_events(task_id: str, request: Request) -> StreamingResponse:
        """SSE for one task: same stream and Last-Event-ID semantics as the run stream, filtered to the task, plus
        `state` snapshots whenever the view changes (phase, turn state, terminal controller)."""
        raise NotImplementedError


# --------------------------------------------------------------------------- ingest routes (grant auth)


def add_ingest_routes(app: FastAPI, deps) -> None:
    """Every route: Authorization: Bearer <grant>; the grant's (task_id, gen) must equal the path or 403. A grant for
    a gen that is not the task's latest live sandbox gets 410 (a retried-away runner must stop)."""

    @app.get("/internal/v1/sessions/{task_id}/{gen}/input")
    async def get_input(task_id: str, gen: int, request: Request) -> SessionInput:
        raise NotImplementedError("spec + context from task row; last_published_sha = newest turn.published_sha")

    @app.post("/internal/v1/sessions/{task_id}/{gen}/sync")
    async def sync(task_id: str, gen: int, body: SyncRequest, request: Request) -> Directive:
        """
        upsert runner_presence(last_seen_at = now)
        loop until body.wait_s elapsed:
            d = directive_for(task, turns, gen, body.running_turn, now)   # domain.py
            RunTurn  -> claim in the same transaction: UPDATE turn SET started_gen = gen, started_at = now()
                        WHERE report IS NULL AND (started_gen IS NULL OR started_gen < gen) -- one row, SKIP LOCKED
            Drain    -> set runner_presence.drain_sent_at once
            anything but Idle, or body.running_turn is set -> return d
            await hub.wait(task_id, channels=(turn_ready, task_changed, task_status), timeout=remaining)
        return Idle"""
        raise NotImplementedError

    @app.post("/internal/v1/sessions/{task_id}/{gen}/events", status_code=204)
    async def post_events(task_id: str, gen: int, request: Request) -> None:
        raise NotImplementedError("as today, keyed (task_id, gen, seq); ON CONFLICT DO NOTHING; NOTIFY task_events")

    @app.put("/internal/v1/sessions/{task_id}/{gen}/turns/{turn_no}/report", status_code=204)
    async def put_report(task_id: str, gen: int, turn_no: int, body: TurnReport, request: Request) -> None:
        """Set-once. Same body: 204. Different body: 409. Turn not started by this gen: 409. NOTIFY task_changed."""
        raise NotImplementedError

    @app.post("/internal/v1/sessions/{task_id}/{gen}/checkpoint", status_code=204)
    async def checkpoint(task_id: str, gen: int, body: CheckpointRequest, request: Request) -> None:
        """Insert a `checkpoint` turn (turn_no = max + 1, created_by 'runner', started_gen = gen) with its report.
        The partial unique index makes it once per gen, so a retried POST is a no-op."""
        raise NotImplementedError

    @app.post("/internal/v1/sessions/{task_id}/{gen}/bye", status_code=204)
    async def bye(task_id: str, gen: int, request: Request) -> None:
        """Only valid after `drain` was sent. Sets runner_presence.drained_at once; NOTIFY task_changed."""
        raise NotImplementedError
