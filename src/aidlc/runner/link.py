from __future__ import annotations

import asyncio
import contextlib
import logging
from collections.abc import Callable
from dataclasses import replace
from datetime import UTC, datetime

from pydantic import TypeAdapter, ValidationError
from websockets.asyncio.client import ClientConnection, connect
from websockets.exceptions import ConnectionClosed, InvalidHandshake, InvalidStatus

from aidlc.contracts import (
    DELTA_MAX_CHARS,
    EVENTS_PER_BATCH_MAX,
    GRANT_HEADER,
    LINK_GONE,
    LINK_HEARTBEAT_S,
    LINK_KEY_HEADER,
    LINK_PATH,
    LINK_SUPERSEDED,
    Ack,
    Delta,
    DirectiveSet,
    Events,
    EventType,
    Hello,
    IngestFrame,
    LinkState,
    RunnerEvent,
)

from .events import Gone, IngestFailed, IngestUnreachable, _clip
from .streams import TextDelta

log = logging.getLogger("aidlc.runner")

EVENT_WINDOW_S = 0.25
DELTA_WINDOW_S = 0.05
PING_INTERVAL_S = 10.0
HEARTBEAT_S = LINK_HEARTBEAT_S
LINK_BUFFER_EVENTS = 20_000
RECONNECT_REASON = "reconnect"
URGENT: frozenset[str] = frozenset({"user.message", "session.settings", "agent.restarted"})
INGEST_FRAME: TypeAdapter[IngestFrame] = TypeAdapter(IngestFrame)


def link_url(ingest_url: str, task_id: str, attempt_no: int) -> str:
    base = ingest_url.rstrip("/")
    scheme, sep, rest = base.partition("://")
    ws = {"http": "ws", "https": "wss"}.get(scheme, scheme)
    return f"{ws}{sep}{rest}{LINK_PATH.format(task_id=task_id, attempt_no=attempt_no)}"


def split_delta(d: TextDelta) -> list[Delta]:
    return [Delta(turn_no=d.turn_no, stream=d.stream, kind=d.kind, offset=d.offset + i,
                  text=d.text[i:i + DELTA_MAX_CHARS]) for i in range(0, len(d.text), DELTA_MAX_CHARS)]


def urgent(type_: EventType) -> bool:
    return type_ in URGENT or type_.startswith(("request.", "turn."))


class Link:
    def __init__(self, ingest_url: str, task_id: str, attempt_no: int, grant: str, link_key: str,
                 scrub: Callable[[object], object], retry_s: float = 300) -> None:
        self.url = link_url(ingest_url, task_id, attempt_no)
        self.retry_s = retry_s
        self.gone = asyncio.Event()
        self.ended: Exception | None = None
        self._headers = {GRANT_HEADER: f"Bearer {grant}", LINK_KEY_HEADER: link_key}
        self._scrub = scrub
        self._seq = 0
        self._unacked: list[RunnerEvent] = []
        self._sent = -1
        self._deltas: list[TextDelta] = []
        self._state: tuple[int | None, bool, bool | None] = (None, False, None)
        self._state_sent = self._state
        self._sent_at = 0.0
        self._ws: ClientConnection | None = None
        self._wake_writer = asyncio.Event()
        self._timer: asyncio.TimerHandle | None = None
        self._set: DirectiveSet | None = None
        self._set_ready = asyncio.Event()
        self._ended = asyncio.Event()
        self._drained = asyncio.Event()
        self._drained.set()
        self._task: asyncio.Task[None] | None = None

    def start(self) -> None:
        self._task = asyncio.create_task(self._run())

    def emit(self, type: EventType, data: dict | None = None, turn_no: int | None = None) -> None:
        ts = datetime.now(UTC).isoformat().replace("+00:00", "Z")
        self._unacked.append(RunnerEvent(seq=self._seq, ts=ts, type=type, turn_no=turn_no,
                                         data=_clip(self._scrub(data or {}))))
        self._seq += 1
        self._drained.clear()
        if len(self._unacked) > LINK_BUFFER_EVENTS:
            self._finish(IngestUnreachable(f"link: over {LINK_BUFFER_EVENTS} events unacknowledged"))
        self._soon(0 if urgent(type) else EVENT_WINDOW_S)

    def delta(self, d: TextDelta) -> None:
        if self._ws is None or not d.text:
            return
        last = self._deltas[-1] if self._deltas else None
        if (last is not None and (last.turn_no, last.stream, last.kind) == (d.turn_no, d.stream, d.kind)
                and last.offset + len(last.text) == d.offset):
            self._deltas[-1] = replace(last, text=last.text + d.text)
        else:
            self._deltas.append(d)
        self._soon(DELTA_WINDOW_S)

    def set_state(self, current: int | None, ready: bool, signed_in: bool | None) -> None:
        self._state = (current, ready, signed_in)
        if self._state != self._state_sent:
            self._soon(0)

    async def next_set(self) -> DirectiveSet:
        while not self._set_ready.is_set():
            if self._ended.is_set():
                raise self.ended or IngestFailed("link closed")
            waits = [asyncio.ensure_future(self._set_ready.wait()), asyncio.ensure_future(self._ended.wait())]
            try:
                await asyncio.wait(waits, return_when=asyncio.FIRST_COMPLETED)
            finally:
                for w in waits:
                    w.cancel()
        self._set_ready.clear()
        assert self._set is not None
        return self._set

    async def flush(self, within_s: float) -> None:
        self._soon(0)
        waits = [asyncio.ensure_future(self._drained.wait()), asyncio.ensure_future(self._ended.wait())]
        try:
            await asyncio.wait(waits, timeout=within_s, return_when=asyncio.FIRST_COMPLETED)
        finally:
            for w in waits:
                w.cancel()

    async def close(self, within_s: float) -> None:
        await self.flush(within_s)
        if self._unacked:
            log.warning("dropping %d unacknowledged events", len(self._unacked))
        self._finish(None)
        if self._ws is not None:
            with contextlib.suppress(Exception):
                await asyncio.wait_for(self._ws.close(), 5)
        self.abort()

    def abort(self) -> None:
        if self._task:
            self._task.cancel()

    def _soon(self, delay: float) -> None:
        if delay <= 0:
            self._wake_writer.set()
        elif self._timer is None:
            self._timer = asyncio.get_running_loop().call_later(delay, self._wake_writer.set)

    def _finish(self, end: Exception | None) -> None:
        if self._ended.is_set():
            return
        self.ended = end
        if isinstance(end, Gone):
            self.gone.set()
        self._ended.set()

    async def _run(self) -> None:
        try:
            await self._dial()
        except Exception as exc:
            log.exception("link failed")
            self._finish(IngestFailed(f"link failed: {type(exc).__name__}: {exc}"[:500]))

    async def _dial(self) -> None:
        loop = asyncio.get_running_loop()
        delay, give_up = 0.25, loop.time() + self.retry_s
        while not self._ended.is_set():
            try:
                async with connect(self.url, additional_headers=self._headers, proxy=None, max_size=None,
                                   open_timeout=10, ping_interval=PING_INTERVAL_S, ping_timeout=2 * PING_INTERVAL_S,
                                   ) as ws:
                    code, reason = await self._serve(ws)
                if self._ended.is_set():
                    return
                delay, give_up = 0.25, loop.time() + self.retry_s
                if code == LINK_GONE or (code == LINK_SUPERSEDED and reason != RECONNECT_REASON):
                    self._finish(Gone(f"link closed {code}"))
                    return
                log.warning("link closed %s %s; reconnecting", code, reason)
            except InvalidStatus as exc:
                status = exc.response.status_code
                if status == 410:
                    self._finish(Gone("link: HTTP 410"))
                    return
                if 400 <= status < 500 and status != 429:
                    self._finish(IngestFailed(f"link: HTTP {status}"))
                    return
                log.warning("link: HTTP %s", status)
            except (OSError, TimeoutError, InvalidHandshake) as exc:
                log.warning("link unreachable: %s", type(exc).__name__)
            if loop.time() + delay > give_up:
                self._finish(IngestUnreachable("link: ingest unreachable"))
                return
            await asyncio.sleep(delay)
            delay = min(delay * 2, 5.0)

    async def _serve(self, ws: ClientConnection) -> tuple[int | None, str]:
        current, ready, signed_in = self._state
        tasks: list[asyncio.Task] = []
        try:
            await ws.send(Hello(current=current, ready=ready, signed_in=signed_in).model_dump_json())
            self._ws, self._sent, self._state_sent = ws, -1, (current, ready, signed_in)
            self._wake_writer.set()
            tasks = [asyncio.create_task(self._write(ws)), asyncio.create_task(self._read(ws))]
            await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
        except ConnectionClosed:
            pass
        finally:
            self._ws = None
            self._deltas.clear()
            for task in tasks:
                task.cancel()
            ended = await asyncio.gather(*tasks, return_exceptions=True)
        for result in ended:
            if isinstance(result, Exception) and not isinstance(result, ConnectionClosed):
                raise result
        return ws.close_code, ws.close_reason or ""

    async def _read(self, ws: ClientConnection) -> None:
        async for raw in ws:
            self._receive(raw)

    async def _write(self, ws: ClientConnection) -> None:
        loop = asyncio.get_running_loop()
        self._sent_at = loop.time()
        while True:
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(self._wake_writer.wait(), max(0.0, self._sent_at + HEARTBEAT_S - loop.time()))
            self._wake_writer.clear()
            if self._timer is not None:
                self._timer.cancel()
                self._timer = None
            if self._state != self._state_sent or loop.time() >= self._sent_at + HEARTBEAT_S:
                state = self._state
                await self._send(ws, LinkState(current=state[0], ready=state[1], signed_in=state[2]))
                self._state_sent = state
            unsent = [e for e in self._unacked if e.seq > self._sent]
            for i in range(0, len(unsent), EVENTS_PER_BATCH_MAX):
                batch = unsent[i:i + EVENTS_PER_BATCH_MAX]
                await self._send(ws, Events(events=tuple(batch)))
                self._sent = batch[-1].seq
            deltas, self._deltas = self._deltas, []
            for d in deltas:
                for frame in split_delta(d):
                    await self._send(ws, frame)

    async def _send(self, ws: ClientConnection, frame: LinkState | Events | Delta) -> None:
        await ws.send(frame.model_dump_json())
        self._sent_at = asyncio.get_running_loop().time()

    def _receive(self, raw: str | bytes) -> None:
        try:
            frame = INGEST_FRAME.validate_json(raw)
        except ValidationError:
            log.warning("link: dropping a frame that does not parse")
            return
        if isinstance(frame, Ack):
            self._unacked = [e for e in self._unacked if e.seq > frame.upto_seq]
            if not self._unacked:
                self._drained.set()
        else:
            self._set = frame.set
            self._set_ready.set()
