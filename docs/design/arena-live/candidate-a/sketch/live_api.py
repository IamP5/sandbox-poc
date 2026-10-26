"""Control-plane side of live sessions. Lands in src/aidlc/dispatch/live.py, served by the dispatch-api process
(public :8080 for clients, ingest :8081 for runners). No new Deployment, no new key, no new NetworkPolicy edge:
the runner dials ingest, which sandboxes already reach, and dispatch-api still never holds the OpenSandbox key.

Fan-out across dispatch-api replicas rides the existing Hub (Postgres LISTEN/NOTIFY):
  task_events   durable rows inserted (exists)          -> client sockets read events_after(cursor)
  task_live     one Delta frame, inline payload (new)   -> client sockets forward it; never stored
  attempt_inbox a row behind directives changed (exists) -> the runner link recomputes its DirectiveSet
  driver_lease  the lease changed hands (new)           -> client sockets push a ControlFrame; attach evicts
On one replica (kind) the Hub publishes in process first and skips its own NOTIFY echo by origin id.
"""
from __future__ import annotations

from collections.abc import AsyncIterator
from dataclasses import dataclass
from datetime import datetime
from typing import Protocol

from fastapi import FastAPI, Request, WebSocket

from aidlc.dispatch.domain import Actor
from client_protocol import Receipt, ServerFrame, SessionSnapshot
from live_contracts import DirectiveSet, RunnerFrame
from live_domain import AttemptView, Command, CommandContext, Effect, RowEffect

# --------------------------------------------------------------------------- store (Postgres, role aidlc_api)


class LiveStore(Protocol):
    """New ApiStore methods. Each is one transaction."""

    async def command_context(self, task_id: str) -> CommandContext:
        """SELECT ... FOR UPDATE on the task row, then the lease, the live attempt, its running turn and open
        requests. Held until apply_command commits."""

    async def apply_command(self, tenant_id: str, task_id: str, command_id: str, actor: str, client_id: str | None,
                            kind: str, effects: list[Effect], receipt: Receipt) -> Receipt:
        """INSERT live_command (task_id, command_id) ON CONFLICT DO NOTHING RETURNING. A conflict returns the
        stored receipt and applies nothing (a resent command). Otherwise apply the effects (turn, steer,
        turn.interrupt_requested_at, permission_answer, task.settings/settings_rev, driver_lease), store the
        receipt, and NOTIFY attempt_inbox (and driver_lease when it changed). A denied command is stored too:
        the receipt table is the audit of who tried what."""

    async def attempt_view(self, task_id: str, attempt_no: int) -> AttemptView: ...

    async def record_link(self, task_id: str, attempt_no: int, current: int | None, ready: bool,
                          signed_in: bool | None) -> None:
        """Today's poll bookkeeping (runner_seen_at, runner_ready_at, signed_in, signed_in_changed_at)."""

    async def record_handout(self, task_id: str, attempt_no: int, view: AttemptView, handout: object) -> bool:
        """Today's poll hand-out logic, unchanged (insert turn_run, or the compare-and-set re-hand of a blocked
        run). False when the CAS lost; the caller recomputes."""

    async def append_live_events(self, task_id: str, attempt_no: int, rows: list[tuple], effects: list[RowEffect]) -> int:
        """Today's append_events plus the row projection, in one transaction: event rows ON CONFLICT DO NOTHING,
        then permission_request / steer.delivered_at / attempt.settings_applied_rev, then NOTIFY task_events and,
        when a projected row changed, attempt_inbox. Returns the highest committed seq for the Ack."""

    async def snapshot(self, task_id: str, actor: Actor) -> SessionSnapshot: ...

    async def events_after(self, task_id: str, cursor: int, limit: int = 500) -> list[dict]: ...


# --------------------------------------------------------------------------- the one command path


@dataclass
class LiveService:
    store: LiveStore

    async def submit(self, tenant_id: str, task_id: str, actor: Actor, client_id: str | None, command_id: str,
                     cmd: Command, now: datetime) -> Receipt:
        """Both transports land here: the WS CommandFrame and POST /commands.
          1. authorize(spec, actor, act) for every act in acts_for(cmd)    -> Receipt(ok=False, error="not_owner")
          2. ctx = store.command_context(task_id)                          (row lock)
          3. effects, denied = plan_command(ctx, actor, cmd, now)          (pure)
          4. store.apply_command(...)                                      (receipt first: idempotent)
        Latency budget: one transaction plus one NOTIFY. Measured today: a follow-up reaches turn.started in
        0.34 s through the long poll; the pushed DirectiveSet removes the re-poll, so expect tens of ms."""
        raise NotImplementedError


# --------------------------------------------------------------------------- runner link (ingest :8081)


async def runner_link(ws: WebSocket, task_id: str, attempt_no: int, store: LiveStore, hub: object) -> None:
    """One socket per live attempt. Pseudocode:

        grant = verify(Authorization) ; check_live(task, attempt)        # 401 / 410 before accept
        accept ; hello = receive Hello                                   # 4400 if anything else comes first
        record_link(hello.current, hello.ready, hello.signed_in)
        last_sent = None
        with hub.subscribe() as q:
            loop:
                view = attempt_view(task, attempt)
                dset, handout = directives_for(view, current, now=now)
                if handout and not record_handout(...): continue        # lost the CAS: recompute
                if dset != last_sent: send Directives(dset); last_sent = dset
                wait for the first of: a runner frame, attempt_inbox(task) on q, a 10 s tick
                  Events  -> rows, effects = ..., ingest_effects(...) ; upto = append_live_events(...) ; send Ack(upto)
                  Delta   -> hub.publish_live(task, attempt, delta)     # NOTIFY task_live, never a row
                  State   -> current = ...; record_link(...)
                  ping    -> record_link (throttled to 5 s): the heartbeat decide reads
                on each tick: check_live, and close 4410 if the attempt is no longer live
    A second socket for the same attempt (runner reconnect racing the old one) wins; the old one is closed 4409.
    Nothing here decides lifecycle: close, deadlines and retries stay in decide/directives_for."""
    raise NotImplementedError


# --------------------------------------------------------------------------- client socket (public :8080)


async def client_socket(ws: WebSocket, task_id: str, service: LiveService, store: LiveStore, hub: object) -> None:
    """Pseudocode:

        accept(subprotocol=PROTOCOL) ; actor = from ticket (first frame) or upgrade headers
        authorize(spec, actor, READ)                                     # 4403
        sub = receive Subscribe
        with hub.subscribe() as q:                                       # before reading: no gap
            snap = snapshot(task, actor) ; send SnapshotFrame(snap)
            cursor = sub.after if sub.after is not None else 0
            for page in events_after(task, cursor): send EventFrame ...; cursor = last id
            send Synced(high_water = max(cursor, snap.high_water))
            loop over q and the socket:
                task_events            -> events_after(cursor), send, advance cursor
                task_live              -> send DeltaFrame (no cursor)
                task_status            -> send StateFrame
                driver_lease           -> send ControlFrame
                "*" (Hub overflow)     -> send Resync
                CommandFrame           -> send service.submit(...)
                every 10 s, if this actor holds the lease and the socket is live: renew it
    Watchers and the driver use the same socket; the lease decides which commands succeed."""
    raise NotImplementedError


def live_routes(app: FastAPI, service: LiveService, store: LiveStore, hub: object) -> None:
    """Public routes. Every one goes through `caller` (tenant + ActorVerifier) and `authorize`.

      POST /v1/tasks/{id}/live      {client_id}            -> 201 {url, ticket, expires_in_s: 60}. Act READ
      WS   /v1/tasks/{id}/live                             -> client_socket
      POST /v1/tasks/{id}/commands  {id, cmd}              -> 202 Receipt (409 not_driver, 403 not_owner,
                                                              409 refused/not_running/already_answered/expired)
      GET  /v1/tasks/{id}/events                           -> SSE, unchanged URL; new event types; no deltas
      GET  /v1/tasks/{id}/live/snapshot                    -> SessionSnapshot (for SSE clients that want one)

    Removed: POST /v1/tasks/{id}/turns. Its two forms are Send{queue} and Send{interrupt}. Batch callers never used
    it (batch tasks refuse follow-ups), so only the app's follow-up call changes shape.

    Ingest:
      WS   /internal/v1/attempts/{task}/{n}/link           -> runner_link
      GET  /internal/v1/attempts/{task}/{n}/input          unchanged; RunnerInput gains `live: LivePolicy`
      PUT  .../turns/{turn_no}/report, PUT .../report      unchanged
      Removed: GET .../inbox, POST .../events."""
    raise NotImplementedError


async def sse_frames(store: LiveStore, task_id: str, cursor: int) -> AsyncIterator[ServerFrame]:
    """The SSE endpoint's generator, rebuilt on the same snapshot/event/state frames (minus deltas and
    receipts), so SSE and WS cannot drift."""
    raise NotImplementedError
    yield  # pragma: no cover


def _unused(_: Request, __: DirectiveSet, ___: RunnerFrame) -> None:  # keeps the imports honest for the sketch
    return None
