"""dispatch-api (candidate A): public API :8080 and sandbox ingest :8081, role aidlc_api.

Unchanged rule: the API never talks to the sandbox provider. It holds no kube credential and, new and
deliberate, no OpenSandbox key: this is the process that sandboxes can reach (ingest), so it must not hold
the key that can create, exec into, or delete any sandbox. Terminals go through dispatch-attach.
"""
from __future__ import annotations

from datetime import datetime
from typing import Literal

from fastapi import FastAPI
from pydantic import BaseModel, ConfigDict, Field

from aidlc.contracts import Directive, FinalReport, RunnerEvent, RunnerInput, TurnReport, TurnStatus
from aidlc.dispatch.domain import TaskPhase, TaskSpec

# --------------------------------------------------------------------------- public wire models


class CreateRunRequest(BaseModel):
    """Unchanged shape. A task with "interactive": true is a session; turn 1 = its instruction."""

    model_config = ConfigDict(extra="forbid")
    labels: dict[str, str] = {}
    tasks: list[TaskSpec] = Field(min_length=1, max_length=100)


class CreateTurnRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    instruction: str = Field(min_length=1, max_length=50_000)
    actor: str = Field(min_length=1, max_length=200)  # the app's user id; recorded, shown in events
    interrupt: bool = False  # stop the running turn (partial work kept) and run this next


class TurnView(BaseModel):
    turn_no: int
    actor: str
    state: Literal["queued", "running", "done", "dropped"]  # dropped = queued when the session closed
    status: TurnStatus | None  # once done
    summary: str | None
    commit: str | None  # published sha of this turn's checkpoint
    created_at: datetime


class BranchView(BaseModel):
    name: str  # aidlc/<task_id>
    head_sha: str  # latest published checkpoint; present as soon as one is published, in any phase


class TerminalView(BaseModel):
    controller: str | None  # actor holding the lease, if any
    viewers: int


class TaskView(BaseModel):
    id: str
    run_id: str
    key: str
    interactive: bool
    state: TaskPhase  # queued | starting | working | idle | closing | succeeded | failed | timed_out | cancelled
    reason: str
    attempt: int | None
    current_turn: int | None
    queued_turns: int
    cancelling: bool
    closing: bool
    branch: BranchView | None
    terminal: TerminalView | None
    created_at: datetime
    finished_at: datetime | None


class TerminalTicketRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    actor: str = Field(min_length=1, max_length=200)
    mode: Literal["control", "view"] = "view"
    takeover: bool = False  # control only: evict the current controller (audited)


class TerminalTicket(BaseModel):
    url: str  # wss://<attach host>/v1/terminal ; the ticket goes in the first frame, never the URL
    ticket: str  # 32 random bytes, b64url; stored as sha256; single use; 60 s
    expires_at: datetime


# --------------------------------------------------------------------------- public routes


def build_public_app(deps) -> FastAPI:
    app = FastAPI(title="aidlc dispatch")

    # POST /v1/runs                       unchanged (201/200/422). Inserts turn 1 per task in the same transaction.
    #                                     422 agent_unavailable via contracts.agent_available(kind, gateway health, tenant)
    # GET  /v1/runs/{id}, /v1/tasks/{id}  TaskView
    # GET  /v1/runs/{id}/events           SSE, unchanged (state snapshot on connect, then state + runner events)
    # GET  /v1/tasks/{id}/events          SSE for one task: same stream, filtered. What a session page opens.
    # GET  /v1/tasks/{id}/turns           [TurnView]
    # GET  /v1/tasks/{id}/patch           latest checkpoint's cumulative patch
    # GET  /v1/tasks/{id}/terminal/audit  terminal_audit rows (attach, detach, takeover, input byte counts)

    @app.post("/v1/tasks/{task_id}/turns")
    async def create_turn(task_id: str, body: CreateTurnRequest) -> TurnView:
        """Idempotency-Key required. 202 with the turn; 200 on replay; 422 on replay with a different body.
        409 if the task is batch, terminal, cancelling or closing.
        INSERT turn (turn_no = max+1 under the task row lock) ; NOTIFY task_changed."""
        raise NotImplementedError

    @app.post("/v1/tasks/{task_id}/close")
    async def close_task(task_id: str) -> TaskView:
        """202; sets close_requested_at once; NOTIFY task_changed. 200 and no change if terminal or already closing.
        The running turn finishes; queued turns are dropped; the final snapshot (incl. terminal edits) is published."""
        raise NotImplementedError

    # POST /v1/tasks/{id}/cancel, /v1/runs/{id}/cancel   unchanged: hard stop, nothing further published.

    @app.post("/v1/tasks/{task_id}/terminal")
    async def terminal_ticket(task_id: str, body: TerminalTicketRequest) -> TerminalTicket:
        """Called by the app's backend with the tenant token, after the app has authenticated its user.
        409 unless the task is interactive and in starting | working | idle | closing with a bound sandbox.
        INSERT attach_ticket(sha256(ticket), task, tenant, actor, mode, takeover, now()+60 s). The browser gets
        url + ticket; it never sees the tenant token or any OpenSandbox credential."""
        raise NotImplementedError

    return app


# --------------------------------------------------------------------------- ingest (:8081, grant auth)


def build_ingest_app(deps) -> FastAPI:
    app = FastAPI(title="aidlc ingest")

    # Every route: verify grant; (grant.task_id, grant.attempt_no) must match the path, else 403. Unchanged.

    @app.get("/internal/v1/attempts/{task_id}/{attempt_no}/input")
    async def runner_input(task_id: str, attempt_no: int) -> RunnerInput:
        """Rendered from task.spec and attempt.start_sha. Replaces the per-attempt Secret mount."""
        raise NotImplementedError

    @app.get("/internal/v1/attempts/{task_id}/{attempt_no}/inbox")
    async def inbox(task_id: str, attempt_no: int, after_turn: int, ready: bool, wait_s: int = 20) -> Directive:
        """Long poll. Every call: UPDATE attempt SET runner_seen_at = now(), runner_ready_at = coalesce(...,
        CASE WHEN ready THEN now() END); NOTIFY task_changed on the first ready.
        Then loop: d = domain.directive_for(rows...); if d is not Wait: return d;
        wait on NOTIFY attempt_inbox for this task, up to wait_s; return Wait."""
        raise NotImplementedError

    # POST /internal/v1/attempts/{task}/{n}/events   unchanged; RunnerEvent now carries turn_no (stored in event.turn_no)

    @app.put("/internal/v1/attempts/{task_id}/{attempt_no}/turns/{turn_no}/report", status_code=204)
    async def put_turn_report(task_id: str, attempt_no: int, turn_no: int, report: TurnReport) -> None:
        """Idempotent upsert; 409 for a different body once published. 404 unless a turn_run assigns this turn
        to this attempt. NOTIFY task_changed."""
        raise NotImplementedError

    @app.put("/internal/v1/attempts/{task_id}/{attempt_no}/report", status_code=204)
    async def put_final_report(task_id: str, attempt_no: int, report: FinalReport) -> None:
        """Unchanged semantics (attempt_report): idempotent until the attempt has an outcome, then 409 if different."""
        raise NotImplementedError

    return app
