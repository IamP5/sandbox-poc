"""The link: the live runner's one WebSocket to ingest, dialed out with the grant and the link key on the upgrade.

Up: Hello on every connect, LinkState on change and as the heartbeat, Events (the durable lane) and Delta
(ephemeral). Down:
Directives (the attempt's whole desired state) and Ack. GET /input and the report PUTs stay plain HTTP.

  durable   Every event gets the next gapless seq and stays buffered until an Ack covers it. After a reconnect
            the runner resends every unacked event; ingest dedupes on (task, attempt, seq). request.*, turn.*,
            user.message, session.settings and agent.restarted go at once, the rest within EVENT_WINDOW_S.
  delta     Coalesced for DELTA_WINDOW_S, split at DELTA_MAX_CHARS with advancing offsets, never resent, and
            dropped while the link is down: the durable chunk covering the same offsets follows.
  liveness  Ingest marks the runner seen on each frame it receives, so a link with nothing else to send sends its
            LinkState, changed or not, once HEARTBEAT_S passed since its last frame. The WebSocket ping every
            PING_INTERVAL_S stays, for the connection itself.
  ends      HTTP 410 at the upgrade, or close code LINK_GONE: the attempt is not live, so stop without a
            FinalReport (Gone). LINK_SUPERSEDED: a newer link holds the attempt, which no reconnect of ours can
            win, so it is Gone too, unless the close reason is "reconnect". 401 or another 4xx at the upgrade:
            IngestFailed. Anything else reconnects with backoff, and ingest_retry_s without a connection is
            IngestUnreachable.
"""
from __future__ import annotations

import asyncio
import contextlib
import logging
from collections.abc import Callable
from datetime import UTC, datetime

from pydantic import TypeAdapter, ValidationError
from websockets.asyncio.client import ClientConnection, connect
from websockets.exceptions import ConnectionClosed, InvalidHandshake, InvalidStatus

from aidlc.contracts import (
    DELTA_MAX_CHARS,
    EVENTS_PER_BATCH_MAX,
    GRANT_HEADER,
    LINK_GONE,
    LINK_KEY_HEADER,
    LINK_PATH,
    LINK_SUPERSEDED,
    Ack,
    Delta,
    DeltaKind,
    DirectiveSet,
    Events,
    EventType,
    Hello,
    IngestFrame,
    LinkState,
    RunnerEvent,
)

from .events import Gone, IngestFailed, IngestUnreachable, _clip

log = logging.getLogger("aidlc.runner")

EVENT_WINDOW_S = 0.25
DELTA_WINDOW_S = 0.05
PING_INTERVAL_S = 10.0
HEARTBEAT_S = 10.0
LINK_BUFFER_EVENTS = 20_000  # unacked durable events kept across a reconnect; beyond it the attempt fails infra
RECONNECT_REASON = "reconnect"
URGENT: frozenset[str] = frozenset({"user.message", "session.settings", "agent.restarted"})
INGEST_FRAME: TypeAdapter[IngestFrame] = TypeAdapter(IngestFrame)


def link_url(ingest_url: str, task_id: str, attempt_no: int) -> str:
    base = ingest_url.rstrip("/")
    scheme, sep, rest = base.partition("://")
    ws = {"http": "ws", "https": "wss"}.get(scheme, scheme)
    return f"{ws}{sep}{rest}{LINK_PATH.format(task_id=task_id, attempt_no=attempt_no)}"


def split_delta(turn_no: int, stream: str, kind: DeltaKind, offset: int, text: str) -> list[Delta]:
    return [Delta(turn_no=turn_no, stream=stream, kind=kind, offset=offset + i, text=text[i:i + DELTA_MAX_CHARS])
            for i in range(0, len(text), DELTA_MAX_CHARS)]


def urgent(type_: EventType) -> bool:
    return type_ in URGENT or type_.startswith(("request.", "turn."))


class Link:
    def __init__(self, ingest_url: str, task_id: str, attempt_no: int, grant: str, link_key: str,
                 scrub: Callable[[object], object], retry_s: float = 300) -> None:
        self.url = link_url(ingest_url, task_id, attempt_no)
        self.retry_s = retry_s
        self.gone = asyncio.Event()
        self.ended: Exception | None = None  # Gone, IngestFailed or IngestUnreachable once the link gave up
        self._headers = {GRANT_HEADER: f"Bearer {grant}", LINK_KEY_HEADER: link_key}
        self._scrub = scrub  # the redactor: no credential value the runner knows leaves in an event
        self._seq = 0
        self._unacked: list[RunnerEvent] = []
        self._sent = -1  # the highest seq sent on the current connection
        self._deltas: list[list] = []  # [turn_no, stream, kind, offset, text], merged while contiguous
        self._state: tuple[int | None, bool, bool | None] = (None, False, None)
        self._state_sent = self._state
        self._sent_at = 0.0  # loop time of the last frame on the current connection
        self._ws: ClientConnection | None = None
        self._kick = asyncio.Event()
        self._timer: asyncio.TimerHandle | None = None
        self._set: DirectiveSet | None = None
        self._set_ready = asyncio.Event()
        self._ended = asyncio.Event()
        self._drained = asyncio.Event()  # set while every emitted event is acknowledged
        self._drained.set()
        self._task: asyncio.Task[None] | None = None

    # ------------------------------------------------------------------ what the session calls

    def start(self) -> None:
        self._task = asyncio.create_task(self._run())

    def emit(self, type: EventType, data: dict | None = None, turn_no: int | None = None) -> None:
        """Durable. Never waits on the network."""
        ts = datetime.now(UTC).isoformat().replace("+00:00", "Z")
        self._unacked.append(RunnerEvent(seq=self._seq, ts=ts, type=type, turn_no=turn_no,
                                         data=_clip(self._scrub(data or {}))))
        self._seq += 1
        self._drained.clear()
        if len(self._unacked) > LINK_BUFFER_EVENTS:
            self._finish(IngestUnreachable(f"link: over {LINK_BUFFER_EVENTS} events unacknowledged"))
        self._soon(0 if urgent(type) else EVENT_WINDOW_S)

    def delta(self, turn_no: int, stream: str, kind: DeltaKind, offset: int, text: str) -> None:
        """Ephemeral. Dropped while the link is down."""
        if self._ws is None or not text:
            return
        last = self._deltas[-1] if self._deltas else None
        if last is not None and last[:3] == [turn_no, stream, kind] and last[3] + len(last[4]) == offset:
            last[4] += text
        else:
            self._deltas.append([turn_no, stream, kind, offset, text])
        self._soon(DELTA_WINDOW_S)

    def set_state(self, current: int | None, ready: bool, signed_in: bool | None) -> None:
        self._state = (current, ready, signed_in)
        if self._state != self._state_sent:
            self._soon(0)

    async def next_set(self) -> DirectiveSet:
        """The newest DirectiveSet not yet taken. Each is the whole desired state, so an older one never matters
        once a newer one came. Raises the link's end (Gone, IngestFailed) once it gave up."""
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
        """Wait until ingest acknowledged every event, giving up after `within_s`."""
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

    # ------------------------------------------------------------------ the connection

    def _soon(self, delay: float) -> None:
        if delay <= 0:
            self._kick.set()
        elif self._timer is None:
            self._timer = asyncio.get_running_loop().call_later(delay, self._kick.set)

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
        except Exception as exc:  # the session waits on the link's end, so even a bug here must end it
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
        """One connection: the writer and the reader until either ends. A crash in either is raised, not lost."""
        current, ready, signed_in = self._state
        tasks: list[asyncio.Task] = []
        try:
            await ws.send(Hello(current=current, ready=ready, signed_in=signed_in).model_dump_json())
            self._ws, self._sent, self._state_sent = ws, -1, (current, ready, signed_in)
            self._kick.set()  # resend every unacked event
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
        self._sent_at = loop.time()  # the Hello
        while True:
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(self._kick.wait(), max(0.0, self._sent_at + HEARTBEAT_S - loop.time()))
            self._kick.clear()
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
                for frame in split_delta(*d):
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
