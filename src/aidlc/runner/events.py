"""Batched, retrying event upload. `emit` never waits on the network."""
from __future__ import annotations

import asyncio
import logging
from datetime import UTC, datetime

import httpx

from aidlc.contracts import EventType, RunnerEvent, RunnerReport

log = logging.getLogger("aidlc.runner")

MAX_BATCH = 100
MAX_TEXT = 2000


def _clip(value: object) -> object:
    if isinstance(value, str) and len(value) > MAX_TEXT:
        return value[:MAX_TEXT] + "...[truncated]"
    if isinstance(value, dict):
        return {k: _clip(v) for k, v in value.items()}
    if isinstance(value, list):
        return [_clip(v) for v in value[:50]]
    return value


class Ingest:
    """Client for the attempt's ingest endpoints. The grant is the only credential."""

    def __init__(self, http: httpx.AsyncClient, base_url: str, task_id: str, attempt_no: int, grant: str) -> None:
        self._http = http
        self._base = f"{base_url.rstrip('/')}/internal/v1/attempts/{task_id}/{attempt_no}"
        self._headers = {"Authorization": f"Bearer {grant}"}

    async def post_events(self, events: list[RunnerEvent]) -> httpx.Response:
        body = {"events": [e.model_dump(mode="json") for e in events]}
        return await self._http.post(f"{self._base}/events", json=body, headers=self._headers)

    async def put_report(self, report: RunnerReport, within_s: float) -> bool:
        """Retry 5xx and connection errors until `within_s` elapses. A 4xx is final."""
        body = report.model_dump(mode="json")
        return await _retry(lambda: self._http.put(f"{self._base}/report", json=body, headers=self._headers), within_s)


async def _retry(call, within_s: float) -> bool:
    loop = asyncio.get_running_loop()
    give_up = loop.time() + within_s
    delay = 0.25
    while True:
        try:
            resp = await call()
            if resp.status_code < 300:
                return True
            if resp.status_code < 500 and resp.status_code != 429:
                log.warning("ingest rejected request: HTTP %s", resp.status_code)
                return False
        except httpx.HTTPError as exc:
            log.warning("ingest unreachable: %s", type(exc).__name__)
        if loop.time() + delay > give_up:
            return False
        await asyncio.sleep(delay)
        delay = min(delay * 2, 5.0)


class EventSink:
    """Assigns gapless seq at emit time and uploads in order from a background task.

    Ingest is idempotent on seq, so a batch is resent until acknowledged and only then dropped.
    """

    def __init__(self, ingest: Ingest) -> None:
        self._ingest = ingest
        self._pending: list[RunnerEvent] = []
        self._seq = 0
        self._wake = asyncio.Event()
        self._closing = False
        self._task: asyncio.Task[None] | None = None

    def start(self) -> None:
        self._task = asyncio.create_task(self._pump())

    def emit(self, type: EventType, data: dict | None = None) -> None:
        ts = datetime.now(UTC).isoformat().replace("+00:00", "Z")
        self._pending.append(RunnerEvent(seq=self._seq, ts=ts, type=type, data=_clip(data or {})))
        self._seq += 1
        if len(self._pending) >= MAX_BATCH:
            self._wake.set()

    async def close(self, within_s: float) -> None:
        """Flush what is pending, giving up after `within_s`."""
        self._closing = True
        self._wake.set()
        if self._task is None:
            return
        try:
            await asyncio.wait_for(self._task, within_s)
        except TimeoutError:
            log.warning("dropping %d unsent events", len(self._pending))

    async def _pump(self) -> None:
        delay = 0.25
        while True:
            if not self._pending:
                if self._closing:
                    return
                self._wake.clear()
                try:
                    await asyncio.wait_for(self._wake.wait(), 0.5)
                except TimeoutError:
                    pass
                continue
            batch = self._pending[:MAX_BATCH]
            try:
                resp = await self._ingest.post_events(batch)
                ok, final = resp.status_code < 300, 400 <= resp.status_code < 500 and resp.status_code != 429
            except httpx.HTTPError:
                ok, final = False, False
            if ok or final:
                if final:
                    log.warning("ingest rejected %d events: HTTP %s", len(batch), resp.status_code)
                del self._pending[: len(batch)]
                delay = 0.25
            else:
                await asyncio.sleep(delay)
                delay = min(delay * 2, 5.0)
