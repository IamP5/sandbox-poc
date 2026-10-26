"""The ingest client for what stays plain HTTP: the attempt's input and its reports. Events and directives ride
the link (link.py)."""
from __future__ import annotations

import asyncio
import logging

import httpx
from pydantic import BaseModel

from aidlc.contracts import GRANT_HEADER, LINK_KEY_HEADER, FinalReport, RunnerInput, TurnReport

log = logging.getLogger("aidlc.runner")

MAX_BATCH = 100
MAX_TEXT = 2000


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
    """Client for the attempt's ingest endpoints. Every call carries the grant and the link key: the agent holds
    the grant too, so the grant alone could forge a report."""

    def __init__(self, http: httpx.AsyncClient, base_url: str, task_id: str, attempt_no: int, grant: str,
                 link_key: str, retry_s: float = 300) -> None:
        self._http = http
        self._base = f"{base_url.rstrip('/')}/internal/v1/attempts/{task_id}/{attempt_no}"
        self._headers = {GRANT_HEADER: f"Bearer {grant}", LINK_KEY_HEADER: link_key}
        self.retry_s = retry_s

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

    async def put_turn_report(self, report: TurnReport) -> None:
        await self._call("PUT", f"/turns/{report.turn_no}/report", body=report)

    async def put_final_report(self, report: FinalReport, within_s: float = 120) -> None:
        await self._call("PUT", "/report", body=report, within_s=within_s)
