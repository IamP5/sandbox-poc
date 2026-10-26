"""Live sessions on dispatch-api: the runner link on ingest :8081.

The runner dials one WebSocket per attempt (contracts.LINK_PATH) with its grant on the upgrade. Ingest answers
401 or 403 for a bad grant and 410 when the attempt is not the task's live one, before accepting. Then:

  runner -> ingest   Hello first (else 4400), LinkState on change, Events batches, Delta frames
  ingest -> runner   Directives (the whole DirectiveSet) after Hello, after every LinkState, and whenever a row
                     behind it changes; Ack{upto_seq} after each Events batch is committed

An Events batch is stored with append_events (deduped on (task, attempt, seq)) together with the rows it
projects into (domain.ingest_effects). A Delta is never stored: it rides NOTIFY task_live to the client sockets
of every replica. A new link takes the attempt's next link_epoch; the older socket, on any replica, hears
attempt_inbox, sees the epoch move on and closes LINK_SUPERSEDED. Every LINK_CHECK_S the link re-checks that the
attempt is live (LINK_GONE otherwise) and writes the heartbeat.
"""
from __future__ import annotations

import asyncio
import contextlib
import logging
from datetime import UTC, datetime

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
from aidlc.dispatch.domain import ingest_effects
from aidlc.dispatch.store import ApiStore, AttemptGone, LinkSuperseded, UnknownTask
from aidlc.live_protocol import CLOSE_BAD_FRAME

log = logging.getLogger(__name__)
HELLO_TIMEOUT_S = 10.0
LINK_CHECK_S = 10.0
HEARTBEAT_WRITE_S = 20.0  # runner_seen_at is written at most this often; decide calls a runner stale after 60 s
MAX_EVENTS_PER_BATCH = 500
NOTIFY_MAX_BYTES = 7000  # Postgres caps a NOTIFY payload at 8000 bytes, the prefix included

_runner_frame: TypeAdapter[RunnerFrame] = TypeAdapter(RunnerFrame)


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
    def __init__(self, ws: WebSocket, store: ApiStore, task_id: str, attempt_no: int, epoch: int, hello: Hello) -> None:
        self.ws, self.store, self.task_id, self.attempt_no, self.epoch = ws, store, task_id, attempt_no, epoch
        self.current = hello.current
        self.sent: DirectiveSet | None = None
        self.touched = asyncio.get_running_loop().time()

    async def push(self, always: bool = False) -> None:
        dset = await self.store.link_directives(self.task_id, self.attempt_no, self.epoch, self.current, datetime.now(UTC))
        if always or dset != self.sent:
            await self.ws.send_text(Directives(set=dset).model_dump_json())
            self.sent = dset

    async def state(self, frame: Hello | LinkState) -> None:
        self.current = frame.current
        await self.store.record_link(self.task_id, self.attempt_no, frame.ready, frame.signed_in)
        self.touched = asyncio.get_running_loop().time()

    async def heartbeat(self) -> None:
        now = asyncio.get_running_loop().time()
        if now - self.touched >= HEARTBEAT_WRITE_S:
            await self.store.touch_link(self.task_id, self.attempt_no)
            self.touched = now

    async def events(self, frame: Events) -> None:
        """Store the batch, then Ack it. A batch ingest refuses is acked too, as the long poll's 4xx dropped it: the
        runner would otherwise resend it on every reconnect."""
        events = frame.events
        upto = max(e.seq for e in events)
        try:
            if len(events) > MAX_EVENTS_PER_BATCH:
                raise ValueError(f"more than {MAX_EVENTS_PER_BATCH} events in one batch")
            rows = [(e.seq, datetime.fromisoformat(e.ts), e.type, e.turn_no, e.data) for e in events]
            if any(ts.tzinfo is None for _, ts, _, _, _ in rows):
                raise ValueError("event ts needs a UTC offset")
            effects = ingest_effects(self.attempt_no, events, datetime.now(UTC))
        except ValueError as exc:
            log.warning("task %s/%s: dropped events up to seq %d: %s", self.task_id, self.attempt_no, upto, exc)
        else:
            await self.store.append_events(self.task_id, self.attempt_no, rows, effects)
        await self.ws.send_text(Ack(upto_seq=upto).model_dump_json())

    async def delta(self, frame: Delta) -> None:
        for payload in notify_payloads(frame):
            await self.store.publish_delta(self.task_id, self.attempt_no, payload)


def _wakes(note: tuple[str, str], task_id: str) -> bool:
    channel, payload = note
    return channel == "*" or (channel == "attempt_inbox" and payload == task_id)


async def serve_link(ws: WebSocket, store: ApiStore, hub, task_id: str, attempt_no: int) -> None:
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
    with hub.subscribe() as queue:
        frames = notes = None
        try:
            link = _Link(ws, store, task_id, attempt_no, await store.open_link(task_id, attempt_no), hello)
            await link.state(hello)
            await link.push(always=True)
            frames = asyncio.create_task(ws.receive())
            notes = asyncio.create_task(queue.get())
            while True:
                done, _ = await asyncio.wait({frames, notes}, timeout=LINK_CHECK_S, return_when=asyncio.FIRST_COMPLETED)
                recompute, always = not done, False
                if notes in done:
                    recompute = _wakes(notes.result(), task_id)
                    while not queue.empty():
                        recompute |= _wakes(queue.get_nowait(), task_id)
                    notes = asyncio.create_task(queue.get())
                if frames in done:
                    message = frames.result()
                    if message["type"] == "websocket.disconnect":
                        return
                    frame = _parse(message)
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
