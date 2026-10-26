"""Changes to src/aidlc/dispatch/api.py (public :8080). dispatch-api still never reaches a sandbox.

New:
  POST /v1/tasks/{id}/session        {role: drive | watch, takeover: bool}
       201 {url, ticket, expires_in_s: 60, role}; 409 no live sandbox; 403 not_owner (subscription DRIVE).
       url = ATTACH_URL + "/v1/session". The browser sends {"type": "auth", "ticket"} first, as for terminals.
  POST /v1/tasks/{id}/session/link   {role: drive | watch}
       201 {url: LINK_ORIGIN + "/s/{id}/ui/index.html#t=<ticket>", expires_in_s: 120}
       The ticket is in the fragment, so it never reaches a server log or a Referer. Single use, like every ticket.
  PUT  /v1/tasks/{id}/config         {mode?, model?} + Idempotency-Key
       202 {rev, config}; 422 config_refusal; 409 not_driver while someone else drives; Act.CONFIGURE.
       Inserts config_change rev n+1 under the task row lock, then NOTIFY attempt_inbox (Configure in ~0.3 s).

Changed:
  POST /v1/tasks/{id}/turns          also checks driver_denied: while a live session lease is held, only its
                                     holder adds turns (the app's own calls included). Same body, same 202.
                                     This is the queue: "send while a turn runs, for the next turn".
  POST /v1/tasks/{id}/resume         also checks driver_denied.
  GET  /v1/tasks/{id}                view gains config, live {available, caps, driver}, needs (approval | sign_in)
                                     and approvals (approval_view of the live attempt's coarse events).
  GET  /v1/tasks/{id}/events (SSE)   unchanged transport; new event types (approval.*, user.steer, session.config).

Unchanged: runs, close, cancel, terminal, patch, subscriptions, and all of ingest except the poll's `config` param.
"""
from __future__ import annotations

from typing import Literal

from pydantic import BaseModel, Field

from ..contracts_live import Mode, Role


class SessionTicketRequest(BaseModel):
    role: Role = Role.WATCH
    takeover: bool = False


class LinkRequest(BaseModel):
    role: Role = Role.WATCH


class ConfigRequest(BaseModel):
    mode: Mode | None = None
    model: str | None = Field(None, min_length=1, max_length=100)


class LiveView(BaseModel):
    available: bool  # a live attempt with a ready runner exists
    caps: dict  # LiveCaps of the task's agent
    driver: str | None  # holder of the live session lease, if any


class TaskViewAdditions(BaseModel):
    config: dict  # SessionConfig
    live: LiveView
    needs: Literal["approval", "sign_in"] | None
    approvals: list[dict]  # ApprovalView rows of the live attempt


# Ingest: GET /internal/v1/attempts/{task}/{n}/inbox gains `config=<applied rev>` and may answer
# {"kind": "configure", "config": {...}}. store.poll loads config_change rows in the same transaction as turns.
