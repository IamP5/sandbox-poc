"""Live sessions on dispatch-api: the runner link on ingest :8081, and the aidlc.session.v1 client socket on :8080.

The runner dials one WebSocket per attempt (contracts.LINK_PATH) with its grant and its link key on the upgrade.
Ingest answers 401 or 403 for a bad grant, 401 for a missing or wrong link key (the agent holds the grant, never the
key), and 410 when the attempt is not the task's live one, before accepting. Then:

  runner -> ingest   Hello first (else 4400), LinkState on change, Events batches, Delta frames
  ingest -> runner   Directives (the whole DirectiveSet) after Hello, after every LinkState, and whenever a row
                     behind it changes; Ack{upto_seq} after each Events batch is committed

An Events batch is judged one event at a time (live_domain.ingest_rows) and stored with append_events (deduped on
(task, attempt, seq)) together with the rows it projects into. An event ingest or Postgres refuses is stored as a
runner.error at its seq, so the loss is in the log, and the batch is acked: resending it would be refused again. A
Delta is never stored: it rides NOTIFY task_live to the client sockets of every replica. A new link takes the
attempt's next link_epoch; the older socket, on any replica, hears attempt_inbox, sees the epoch move on and closes
LINK_SUPERSEDED. Every LINK_CHECK_S the link re-checks that the attempt is live (LINK_GONE otherwise).
runner_seen_at moves only when the runner sent a frame since the last write: an open socket to a wedged runner is not
a heartbeat, and the runner sends LinkState every 10 s while idle.

The client socket (live_protocol.py) subscribes to the Hub first, then sends a Snapshot as of high_water, the
durable events after the client's cursor up to high_water (or Error lagged and none when that is more than
REPLAY_MAX), and Synced. From then on: event frames on task_events, delta frames on task_live, state frames on
task_status and task_changed, control frames on driver_lease, and a Receipt for every command, which goes through
LiveStore.submit like POST /commands. A frame the server fails on is answered Error internal and the socket stays
open. While the socket's person holds the driver lease, the socket renews it every LEASE_RENEW_S.
"""
from __future__ import annotations

import asyncio
import contextlib
import logging
from collections.abc import Callable, Iterable
from contextlib import AbstractContextManager
from datetime import UTC, datetime
from typing import Protocol

import asyncpg
from fastapi import WebSocket, WebSocketDisconnect
from pydantic import TypeAdapter, ValidationError

from aidlc.contracts import (
    LINK_GONE,
    LINK_SUPERSEDED,
    Ack,
    Delta,
    Directives,
    DirectiveSet,
    Events,
    Hello,
    LinkState,
    RunnerFrame,
)
from aidlc.dispatch.domain import Actor, DriverLease
from aidlc.dispatch.live_domain import ingest_rows, refused_row, request_fate, steer_fate
from aidlc.dispatch.live_store import LiveStore, SessionRows
from aidlc.dispatch.store import AttemptGone, EventRecord, LinkSuperseded, TaskRecord, UnknownTask
from aidlc.live_protocol import (
    CLOSE_BAD_FRAME,
    CLOSE_UNKNOWN_TASK,
    ClientFrame,
    CommandFrame,
    ControlFrame,
    DeltaFrame,
    DriverView,
    Error,
    EventFrame,
    Ping,
    Pong,
    RequestView,
    SessionSnapshot,
    SnapshotFrame,
    StateFrame,
    Subscribe,
    Synced,
)

log = logging.getLogger(__name__)
HELLO_TIMEOUT_S = 10.0
LINK_CHECK_S = 10.0
HEARTBEAT_WRITE_S = 20.0  # a frame since the last write moves runner_seen_at at most this often; stale after 60 s
NOTIFY_MAX_BYTES = 7000  # Postgres caps a NOTIFY payload at 8000 bytes, the prefix included
REPLAY_MAX = 10_000  # durable events a subscribe replays; further behind, the client gets the snapshot and lagged
LEASE_RENEW_S = 10.0

_runner_frame: TypeAdapter[RunnerFrame] = TypeAdapter(RunnerFrame)


class Notes(Protocol):
    """api.Hub as the link and the socket use it: a queue of (channel, payload) for the tasks named."""

    def subscribe(self, task_ids: Iterable[str] | None = None) -> AbstractContextManager[asyncio.Queue[tuple[str, str]]]: ...


class BadFrame(Exception):
    pass


def _parse(message: dict) -> RunnerFrame:
    if message.get("text") is None:
        raise BadFrame("frames are JSON text")
    try:
        return _runner_frame.validate_json(message["text"])
    except ValidationError as exc:
        raise BadFrame(str(exc)[:200]) from None


def notify_payloads(delta: Delta) -> list[str]:
    """One Delta as NOTIFY-sized pieces. Text that encodes too long splits in two, the second half at the offset
    where the first ends, so a client sees the same characters at the same offsets."""
    body = delta.model_dump_json()
    if len(body.encode()) <= NOTIFY_MAX_BYTES or len(delta.text) == 1:
        return [body]
    half = len(delta.text) // 2
    head = delta.model_copy(update={"text": delta.text[:half]})
    tail = delta.model_copy(update={"text": delta.text[half:], "offset": delta.offset + half})
    return notify_payloads(head) + notify_payloads(tail)


class _Link:
    def __init__(self, ws: WebSocket, store: LiveStore, task_id: str, attempt_no: int, epoch: int, hello: Hello) -> None:
        self.ws, self.store, self.task_id, self.attempt_no, self.epoch = ws, store, task_id, attempt_no, epoch
        self.current = hello.current
        self.sent: DirectiveSet | None = None
        self.heard = self.seen_written = self.checked = asyncio.get_running_loop().time()

    def due(self) -> float:
        """Seconds until the next liveness check, which a busy link must not postpone."""
        return max(0.0, self.checked + LINK_CHECK_S - asyncio.get_running_loop().time())

    async def push(self, always: bool = False) -> None:
        """Recompute the set, which also checks liveness and the epoch, and send it if it changed."""
        self.checked = asyncio.get_running_loop().time()
        dset = await self.store.link_directives(self.task_id, self.attempt_no, self.epoch, self.current, datetime.now(UTC))
        if always or dset != self.sent:
            await self.ws.send_text(Directives(set=dset).model_dump_json())
            self.sent = dset

    async def state(self, frame: Hello | LinkState) -> None:
        self.current = frame.current
        await self.store.record_link(self.task_id, self.attempt_no, frame.ready, frame.signed_in)
        self.seen_written = asyncio.get_running_loop().time()

    def heard_from(self) -> None:
        self.heard = asyncio.get_running_loop().time()

    async def heartbeat(self) -> None:
        """Write runner_seen_at for frames heard since the last write, never for the socket merely being open."""
        now = asyncio.get_running_loop().time()
        if self.heard > self.seen_written and now - self.seen_written >= HEARTBEAT_WRITE_S:
            await self.store.touch_link(self.task_id, self.attempt_no)
            self.seen_written = now

    async def events(self, frame: Events) -> None:
        """Store the batch, then Ack it. When Postgres refuses the batch (a NUL in jsonb), store it one event at a
        time so only the events it refuses become runner.error rows."""
        now = datetime.now(UTC)
        rows = ingest_rows(self.attempt_no, frame.events, now)
        try:
            await self.store.append_events(self.task_id, self.attempt_no, rows)
        except asyncpg.DataError as exc:
            log.warning("task %s/%s: postgres refused a batch (%s); storing it one event at a time", self.task_id,
                        self.attempt_no, exc)
            for row in rows:
                try:
                    await self.store.append_events(self.task_id, self.attempt_no, [row])
                except asyncpg.DataError as exc:
                    refused = refused_row(row.seq, row.type, row.turn_no, f"postgres refused it: {exc}", now)
                    await self.store.append_events(self.task_id, self.attempt_no, [refused])
        await self.ws.send_text(Ack(upto_seq=max(e.seq for e in frame.events)).model_dump_json())

    async def delta(self, frame: Delta) -> None:
        for payload in notify_payloads(frame):
            await self.store.publish_delta(self.task_id, self.attempt_no, payload)


def _wakes(note: tuple[str, str], task_id: str) -> bool:
    channel, payload = note
    return channel == "*" or (channel == "attempt_inbox" and payload == task_id)


async def serve_link(ws: WebSocket, store: LiveStore, hub: Notes, task_id: str, attempt_no: int) -> None:
    """One runner link, after the upgrade passed the grant and liveness checks."""
    await ws.accept()
    try:
        message = await asyncio.wait_for(ws.receive(), HELLO_TIMEOUT_S)
        hello = _parse(message) if message["type"] == "websocket.receive" else None
    except (TimeoutError, BadFrame):
        hello = None
    if not isinstance(hello, Hello):
        await _close(ws, CLOSE_BAD_FRAME, "send hello first")
        return
    with hub.subscribe([task_id]) as queue:
        frames = notes = None
        try:
            link = _Link(ws, store, task_id, attempt_no, await store.open_link(task_id, attempt_no), hello)
            await link.state(hello)
            await link.push(always=True)
            frames = asyncio.create_task(ws.receive())
            notes = asyncio.create_task(queue.get())
            while True:
                done, _ = await asyncio.wait({frames, notes}, timeout=link.due(), return_when=asyncio.FIRST_COMPLETED)
                recompute, always = link.due() == 0, False
                if notes in done:
                    recompute |= _wakes(notes.result(), task_id)
                    while not queue.empty():
                        recompute |= _wakes(queue.get_nowait(), task_id)
                    notes = asyncio.create_task(queue.get())
                if frames in done:
                    message = frames.result()
                    if message["type"] == "websocket.disconnect":
                        return
                    frame = _parse(message)
                    link.heard_from()
                    frames = asyncio.create_task(ws.receive())
                    match frame:
                        case Hello() | LinkState():
                            await link.state(frame)
                            recompute = always = True
                        case Events():
                            await link.events(frame)
                        case Delta():
                            await link.delta(frame)
                await link.heartbeat()
                if recompute:
                    await link.push(always)
        except BadFrame as exc:
            await _close(ws, CLOSE_BAD_FRAME, str(exc))
        except (AttemptGone, UnknownTask):
            await _close(ws, LINK_GONE, "attempt is no longer live")
        except LinkSuperseded:
            await _close(ws, LINK_SUPERSEDED, "a newer link took over")
        except WebSocketDisconnect:
            return
        finally:
            for t in (frames, notes):
                if t is not None:
                    t.cancel()


async def _close(ws: WebSocket, code: int, reason: str) -> None:
    with contextlib.suppress(Exception):  # the peer may be gone already
        await ws.close(code, reason[:120])


# --------------------------------------------------------------------------- the client socket (public :8080)

_client_frame: TypeAdapter[ClientFrame] = TypeAdapter(ClientFrame)


def driver_view(lease: DriverLease | None, actor: Actor, now: datetime) -> DriverView:
    if lease is None or lease.until <= now:
        return DriverView(actor=None, until=None, you="watcher")
    return DriverView(actor=lease.actor, until=lease.until, you="driver" if lease.actor == actor.id else "watcher")


def session_snapshot(rows: SessionRows, actor: Actor, view: Callable[[TaskRecord], dict], now: datetime) -> SessionSnapshot:
    by_request = {a.request_id: a for a in rows.answers}
    requests = tuple(
        RequestView(request_id=r.request_id, attempt=r.attempt_no, kind=r.kind, turn_no=r.turn_no,
                    tool_call_id=r.tool_call_id, title=r.title, tool_kind=r.tool_kind, rule_prefix=r.rule_prefix,
                    options=r.options, question_schema=r.question_schema,
                    opened_at=r.opened_at, deadline=r.deadline,
                    fate=request_fate(r, by_request.get(r.request_id), r.attempt_no == rows.live_attempt))
        for r in rows.requests
    )
    return SessionSnapshot(
        task=view(rows.task), attempt=rows.task.attempt_no, caps=rows.task.live_caps, settings=rows.settings,
        settings_rev=rows.settings_rev, settings_applied_rev=rows.settings_applied_rev, running_turn=rows.running_turn,
        queued_turns=tuple(t.turn_no for t in rows.task.turns if t.state == "pending"), requests=requests,
        missed_steers=tuple(s.steer_id for s in rows.steers if steer_fate(s, rows.runs) == "missed"),
        driver=driver_view(rows.driver, actor, now), high_water=rows.high_water,
    )


def event_frame(e: EventRecord) -> EventFrame:
    return EventFrame(id=e.id, attempt=e.attempt_no, turn_no=e.turn_no, ts=e.ts, event=e.type, data=e.data)


class _Client:
    def __init__(self, ws: WebSocket, store: LiveStore, tenant_id: str, task_id: str, actor: Actor,
                 view: Callable[[TaskRecord], dict]) -> None:
        self.ws, self.store, self.tenant_id, self.task_id, self.actor, self.view = ws, store, tenant_id, task_id, actor, view
        self.run_id = ""
        self.cursor: int | None = None  # None until subscribed
        self.client_id = ""
        self.driving = False  # this person holds the driver lease, as of the last snapshot or control frame

    async def send(self, frame) -> None:
        await self.ws.send_text(frame.model_dump_json())

    async def subscribe(self, sub: Subscribe) -> None:
        rows = await self.store.session_rows(self.tenant_id, self.task_id)
        if rows is None:
            raise UnknownTask(self.task_id)
        self.run_id, self.client_id = rows.task.run_id, sub.client_id
        snapshot = session_snapshot(rows, self.actor, self.view, datetime.now(UTC))
        self.driving = snapshot.driver.you == "driver"
        await self.send(SnapshotFrame(snapshot=snapshot))
        cursor = sub.after or 0
        if await self.store.count_events(self.task_id, cursor, rows.high_water) > REPLAY_MAX:
            await self.send(Error(code="lagged", detail=f"more than {REPLAY_MAX} events behind; the snapshot stands in"))
            cursor = rows.high_water
        self.cursor = cursor
        await self.events(upto=rows.high_water)
        self.cursor = max(self.cursor, rows.high_water)
        await self.send(Synced(high_water=self.cursor))

    async def events(self, upto: int | None = None) -> None:
        while batch := await self.store.events_after(self.run_id, self.cursor, self.task_id):
            for e in batch:
                if upto is not None and e.id > upto:
                    return
                await self.send(event_frame(e))
                self.cursor = e.id

    async def state(self) -> None:
        task = await self.store.task(self.tenant_id, self.task_id)
        if task is not None:
            await self.send(StateFrame(task=self.view(task)))

    async def control(self) -> None:
        driver = driver_view(await self.store.driver(self.task_id), self.actor, datetime.now(UTC))
        self.driving = driver.you == "driver"
        await self.send(ControlFrame(driver=driver))

    async def note(self, channel: str, payload: str) -> None:
        if self.cursor is None:
            return
        if channel == "*":
            await self.events()
            await self.state()
            await self.control()
        elif channel == "task_live":
            task_id, attempt_no, body = payload.split(" ", 2)
            if task_id == self.task_id:
                delta = Delta.model_validate_json(body)
                await self.send(DeltaFrame(attempt=int(attempt_no), **delta.model_dump(exclude={"type"})))
        elif payload != self.task_id:
            return
        elif channel == "task_events":
            await self.events()
        elif channel in ("task_status", "task_changed"):
            await self.state()
        elif channel == "driver_lease":
            await self.control()

    async def frame(self, text: str | None) -> None:
        try:
            frame = _client_frame.validate_json(text or "")
        except ValidationError as exc:
            await self.send(Error(code="bad_frame", detail=str(exc)[:200]))
            return
        try:
            await self._handle(frame)
        except (UnknownTask, WebSocketDisconnect):
            raise
        except Exception:
            log.exception("task %s: a %s frame failed", self.task_id, frame.type)
            await self.send(Error(code="internal", detail=f"the server failed on this {frame.type}; resend it"))

    async def _handle(self, frame: ClientFrame) -> None:
        match frame:
            case Ping():
                await self.send(Pong())
            case Subscribe():
                await self.subscribe(frame)
            case CommandFrame() if self.cursor is None:
                await self.send(Error(code="not_subscribed", detail="subscribe before sending commands"))
            case CommandFrame():
                await self.send(await self.store.submit(self.tenant_id, self.task_id, self.actor, self.client_id, frame.id,
                                                        frame.cmd, datetime.now(UTC)))
            case _:
                await self.send(Error(code="bad_frame", detail="already authenticated"))


async def serve_client(ws: WebSocket, store: LiveStore, hub: Notes, tenant_id: str, task_id: str, actor: Actor,
                       view: Callable[[TaskRecord], dict]) -> None:
    """One person's socket on one task, already accepted and authorized to READ it."""
    client = _Client(ws, store, tenant_id, task_id, actor, view)
    loop = asyncio.get_running_loop()
    renew_at = loop.time() + LEASE_RENEW_S
    with hub.subscribe([task_id]) as queue:
        frames = asyncio.create_task(ws.receive())
        notes = asyncio.create_task(queue.get())
        try:
            while True:
                done, _ = await asyncio.wait({frames, notes}, timeout=max(0.0, renew_at - loop.time()),
                                             return_when=asyncio.FIRST_COMPLETED)
                if notes in done:
                    await client.note(*notes.result())
                    notes = asyncio.create_task(queue.get())
                if frames in done:
                    message = frames.result()
                    if message["type"] == "websocket.disconnect":
                        return
                    await client.frame(message.get("text"))
                    frames = asyncio.create_task(ws.receive())
                if loop.time() >= renew_at:
                    if client.driving:
                        await store.renew_driver(task_id, actor.id)
                    renew_at = loop.time() + LEASE_RENEW_S
        except UnknownTask:
            await _close(ws, CLOSE_UNKNOWN_TASK, "task not found")
        except WebSocketDisconnect:
            return
        finally:
            frames.cancel()
            notes.cancel()
