"""The ingest client and the batched event uploader. `emit` never waits on the network."""
from __future__ import annotations

import asyncio
import logging
from collections.abc import Callable
from datetime import UTC, datetime

import httpx
from pydantic import BaseModel, TypeAdapter

from aidlc.contracts import GRANT_HEADER, Directive, EventType, FinalReport, RunnerEvent, RunnerInput, TurnReport

log = logging.getLogger("aidlc.runner")

MAX_BATCH = 100
MAX_TEXT = 2000
POLL_TIMEOUT_S = 40  # ingest holds a poll for up to 20 s
DIRECTIVE = TypeAdapter(Directive)


class Gone(Exception):
    """410: this attempt is no longer the task's live attempt."""


class IngestFailed(Exception):
    """401 or another 4xx."""


class IngestUnreachable(IngestFailed):
    """5xx or connection errors for the whole retry budget."""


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

    def __init__(self, http: httpx.AsyncClient, base_url: str, task_id: str, attempt_no: int, grant: str,
                 retry_s: float = 300) -> None:
        self._http = http
        self._base = f"{base_url.rstrip('/')}/internal/v1/attempts/{task_id}/{attempt_no}"
        self._headers = {GRANT_HEADER: f"Bearer {grant}"}
        self.retry_s = retry_s
        self.gone = asyncio.Event()

    async def _call(self, method: str, path: str, *, within_s: float | None = None, body: BaseModel | dict | None = None,
                    params: dict | None = None, timeout: float = 30) -> httpx.Response:
        """Retry 5xx, 429 and connection errors for `within_s`. 410 raises Gone, other 4xx IngestFailed."""
        payload = body.model_dump(mode="json") if isinstance(body, BaseModel) else body
        loop = asyncio.get_running_loop()
        give_up = loop.time() + (self.retry_s if within_s is None else within_s)
        delay = 0.25
        while True:
            try:
                resp = await self._http.request(method, f"{self._base}{path}", json=payload, params=params,
                                                headers=self._headers, timeout=timeout)
                if resp.status_code == 410:
                    self.gone.set()
                    raise Gone(path)
                if resp.status_code < 300:
                    return resp
                if resp.status_code < 500 and resp.status_code != 429:
                    raise IngestFailed(f"{method} {path}: HTTP {resp.status_code}")
                log.warning("ingest %s %s: HTTP %s", method, path, resp.status_code)
            except httpx.HTTPError as exc:
                log.warning("ingest unreachable: %s", type(exc).__name__)
            if loop.time() + delay > give_up:
                raise IngestUnreachable(f"{method} {path}: ingest unreachable")
            await asyncio.sleep(delay)
            delay = min(delay * 2, 5.0)

    async def get_input(self) -> RunnerInput:
        return RunnerInput.model_validate_json((await self._call("GET", "/input")).content)

    async def poll(self, current: int, ready: bool, signed_in: bool | None = None) -> Directive:
        """`signed_in` only on a subscription: whether a usable sign-in is in the sandbox right now."""
        params = {"current": current, "ready": int(ready)}
        if signed_in is not None:
            params["signed_in"] = int(signed_in)
        resp = await self._call("GET", "/inbox", params=params, timeout=POLL_TIMEOUT_S)
        return DIRECTIVE.validate_json(resp.content)

    async def post_events(self, events: list[RunnerEvent]) -> None:
        await self._call("POST", "/events", within_s=0, body={"events": [e.model_dump(mode="json") for e in events]})

    async def put_turn_report(self, report: TurnReport) -> None:
        await self._call("PUT", f"/turns/{report.turn_no}/report", body=report)

    async def put_final_report(self, report: FinalReport, within_s: float = 120) -> None:
        await self._call("PUT", "/report", body=report, within_s=within_s)


class EventSink:
    """Assigns gapless seq at emit time and uploads in order from a background task.

    Ingest is idempotent on seq, so a batch is resent until acknowledged and only then dropped.
    """

    def __init__(self, ingest: Ingest, scrub: Callable[[object], object]) -> None:
        self._ingest = ingest
        self._scrub = scrub  # the redactor: no credential value the runner knows leaves in an event
        self._pending: list[RunnerEvent] = []
        self._seq = 0
        self._wake = asyncio.Event()
        self._closing = False
        self._task: asyncio.Task[None] | None = None

    def start(self) -> None:
        self._task = asyncio.create_task(self._pump())

    def emit(self, type: EventType, data: dict | None = None, turn_no: int | None = None) -> None:
        ts = datetime.now(UTC).isoformat().replace("+00:00", "Z")
        data = _clip(self._scrub(data or {}))
        self._pending.append(RunnerEvent(seq=self._seq, ts=ts, type=type, turn_no=turn_no, data=data))
        self._seq += 1
        if len(self._pending) >= MAX_BATCH:
            self._wake.set()

    async def flush(self, within_s: float) -> None:
        """Send what is pending, giving up after `within_s`. The pump keeps running."""
        self._wake.set()
        loop = asyncio.get_running_loop()
        give_up = loop.time() + within_s
        while self._pending and loop.time() < give_up and not self._ingest.gone.is_set():
            await asyncio.sleep(0.05)

    async def close(self, within_s: float) -> None:
        self._closing = True
        self._wake.set()
        if self._task is None:
            return
        try:
            await asyncio.wait_for(self._task, within_s)
        except TimeoutError:
            log.warning("dropping %d unsent events", len(self._pending))

    def abort(self) -> None:
        if self._task:
            self._task.cancel()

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
                await self._ingest.post_events(batch)
            except Gone:
                return
            except IngestUnreachable:
                await asyncio.sleep(delay)
                delay = min(delay * 2, 5.0)
                continue
            except IngestFailed as exc:
                log.warning("ingest rejected %d events: %s", len(batch), exc)
            del self._pending[: len(batch)]
            delay = 0.25
