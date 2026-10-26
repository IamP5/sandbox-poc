"""The ACP gateway, inside dispatch-api. New module aidlc/dispatch/acp_gateway.py, mounted on both apps:

  public :8080   WS  /v1/acp                                  any ACP client (web app, aidlc-acp shim for Zed)
                 POST /v1/acp/tickets                         mint the first-frame ticket (tenant token + X-Actor)
  ingest :8081   WS  /internal/v1/attempts/{task}/{n}/acp     the runner dials out here with its grant

It replaces the runner's GET /inbox long poll and POST /events. GET /input, PUT .../turns/{n}/report and PUT .../report
stay HTTP: they are big, idempotent and not session traffic. dispatch-api never holds the OpenSandbox key and never
opens a connection into a sandbox; the runner's socket rides the egress edge sandboxes already have (:8081).

Toward clients the gateway is an ACP agent; toward runners it is an ACP client. It owns what ACP v1 lacks: auth,
replay after a cursor, fan-out to many clients, one driver, request persistence and policy, and continuity across
attempts. It is the only code that rewrites ACP; REWRITES lists every rewrite and why the result is still ACP.

Several replicas: a runner's socket lands on one replica (its "home"). Commands are rows plus NOTIFY attempt_inbox,
the channel parked polls use today, so the home re-projects directive_for_live and pushes. Agent output fans out to
local client sockets at once, and to other replicas by NOTIFY acp_live (the frame inline when under 7.5 KB, else a
cursor they read after task_events). Clients detect a gap by cursor (seq is gapless per attempt) and re-read.
"""
from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Mapping
from dataclasses import dataclass, field
from types import MappingProxyType

from fastapi import FastAPI, Request, WebSocket

from .contracts_live import Cursor, Frame, Hello, InitializeMeta, Json, JsonRpcId, LiveCaps, Role
from .domain_live import AgentRequestRow, RunnerPlan

# --------------------------------------------------------------------------- what the gateway rewrites

REWRITES: Mapping[str, str] = MappingProxyType({
    # client -> gateway
    "initialize": "Consumes _meta.aidlc (ticket, role). Answers with the gateway's own capabilities: loadSession "
                  "true (served from our log even if the vendor cannot load), sessionCapabilities list/resume/close, "
                  "authMethods []. An agent is free to advertise what it serves.",
    "session/new": "Only with _meta.aidlc {idempotency_key, task}: becomes POST /v1/runs (interactive). cwd and "
                   "mcpServers are ignored: the workspace is the pod's, and a client's MCP servers (and their secrets) "
                   "never enter a sandbox. The new sessionId is the task id.",
    "session/load": "Never forwarded. Replays the task's log, compacted, then re-issues pending requests to the "
                    "driver. With _meta.aidlc.after, replays only the tail. Load semantics are the agent's to define.",
    "session/resume": "Never forwarded. Attaches the connection with no replay, as the spec says.",
    "session/list": "Never forwarded. The actor's readable tasks from the task table.",
    "session/prompt": "Becomes a turn row (queued while another runs). The JSON-RPC response is deferred until that "
                      "turn finishes (stop_reason); infra and blocked keep it open. Ids are per connection.",
    "session/cancel": "Becomes cancel_requested_at on the running and queued turns; open permission requests to "
                      "this client are answered cancelled for it, as ACP requires of the client.",
    "session/set_config_option": "Driver only, values filtered by policy, stored as a setting revision; forwarded.",
    "session/set_mode": "Mapped onto the canonical `mode` config option (v1 clients that only know modes).",
    "_session/steering": "Driver only, if caps.steer. Becomes a steer row; forwarded.",
    # agent -> client
    "session/update": "sessionId becomes the task id; _meta.aidlc {cursor, turn_no, actor} added; configOptions "
                      "filtered by policy. Content is never altered except by the runner's redactor.",
    "session/request_permission": "Sent to the driver only, with a gateway id per connection, re-issued on "
                                  "reconnect and driver change. Watchers get a tool_call_update (status pending) with "
                                  "_meta.aidlc.request instead, so no stock client shows a button that does nothing.",
    "elicitation/create": "Same routing as permission requests.",
    "$/cancel_request": "Sent to a driver that lost the lease, for each request it held open.",
    "fs/*, terminal/*": "Never cross. The runner advertises fs and terminal false to the agent and answers -32601. "
                        "So an agent can never read a developer's laptop through Zed.",
    "authenticate": "Never forwarded. The vendor's login methods (claude-ai-login) are hidden by the runner.",
})


# --------------------------------------------------------------------------- per connection state (lost on restart)


@dataclass
class ClientConn:
    """One client socket. All of this is transport state: a restart drops it and the client reconnects."""

    conn_id: str
    tenant: str
    actor: str
    role: Role
    wants_events: bool
    sessions: set[str] = field(default_factory=set)  # task ids this connection loaded or resumed
    prompts: dict[int, list[JsonRpcId]] = field(default_factory=dict)  # turn_no -> this client's open prompt ids
    requests: dict[str, JsonRpcId] = field(default_factory=dict)  # request_key -> the id we used toward this client
    next_id: int = 0
    cursor: Cursor | None = None  # last cursor sent; live frames at or below it are dropped


@dataclass
class RunnerLink:
    """The one runner socket of a live attempt. A newer hello for the same attempt closes this one (4409)."""

    task_id: str
    attempt_no: int
    conn_id: str  # written to attempt.runner_conn by ingest; the old home sees NOTIFY and closes its socket
    view: Hello
    sent: set[str] = field(default_factory=set)  # plan item ids sent on this socket; reset on reconnect
    tail: list[Frame] = field(default_factory=list)  # received, fanned out, not yet committed (part of replay)


# --------------------------------------------------------------------------- the gateway


class AcpGateway:
    def __init__(self, store, hub, verifier) -> None:
        self.store = store  # LiveStore: SQL for the new tables, under role aidlc_api
        self.hub = hub  # the existing Hub (Postgres LISTEN fan-out), plus channel acp_live
        self.verifier = verifier  # ActorVerifier, as the REST API uses
        self.clients: dict[str, set[ClientConn]] = {}  # task_id -> local client sockets
        self.links: dict[str, RunnerLink] = {}  # task_id -> the runner socket, if this replica is home

    # ---------------------------------------------------------------- clients

    async def mint_ticket(self, request: Request, role: Role, takeover: bool) -> Json:
        """POST /v1/acp/tickets. Tenant token + X-Actor through the ActorVerifier. Single use, 60 s, hash stored
        (acp_ticket). Returns {url, ticket, expires_in_s}. No task in it: each session/load is authorized."""
        raise NotImplementedError

    async def serve_client(self, ws: WebSocket) -> None:
        """WS /v1/acp. Origin allowlisted. The first frame must be `initialize` with _meta.aidlc.ticket (4401
        otherwise, within 10 s). Then a JSON-RPC loop: each method goes to `on_client`, validated against the
        pinned schema first (parse at the boundary, domain types inside)."""
        raise NotImplementedError

    async def on_initialize(self, ws: WebSocket, params: Json) -> tuple[ClientConn, Json]:
        """Redeem the ticket, build ClientConn. Capabilities answered are the gateway's (REWRITES[initialize])."""
        raise NotImplementedError

    async def on_load(self, conn: ClientConn, params: Json, *, replay: bool) -> Json:
        """session/load and session/resume.

        1. authorize_live(spec, actor, WATCH); else NOT_ALLOWED.
        2. If conn.role == driver: take the driver lease (may_take); on refusal answer as watcher and send _aidlc/role.
        3. Subscribe to live frames for the task *before* reading, so nothing falls between replay and live.
        4. replay: for frame in compact(log_after(task, after)): send session/update with _meta.aidlc.cursor.
           Then the home's uncommitted tail, if this replica is home. Then queued prompts that never started, as
           user_message_chunk with _meta.aidlc.queued (derived from turn rows, not stored in the log).
        5. For each pending agent request: to the driver, a fresh session/request_permission (or elicitation/create)
           with _meta.aidlc.request_id; to a watcher, the pending tool_call_update.
        6. Answer with the session's configOptions (policy-filtered) and modes, as ACP load/resume responses do.
        Live frames with cursor <= conn.cursor are dropped (dedupe the overlap)."""
        raise NotImplementedError

    async def on_prompt(self, conn: ClientConn, rpc_id: JsonRpcId, params: Json) -> None:
        """Driver only. place_prompt under the task row lock; insert the turn (Idempotency-Key from
        _meta.aidlc.idempotency_key, so a resend after reconnect lands on the same turn); NOTIFY task_changed and
        attempt_inbox. Register rpc_id under conn.prompts[turn_no]; send _aidlc/accepted to clients that want events.
        No response now: `settle_prompts` answers when stop_reason(turn) is not None."""
        raise NotImplementedError

    async def on_cancel(self, conn: ClientConn, params: Json) -> None:
        """Driver only. cancel_targets -> UPDATE turn SET cancel_requested_at (one tx), NOTIFY attempt_inbox.
        Answer this client's open permission requests `cancelled` locally (the spec makes that the client's duty);
        the agent requests themselves resolve when the runner's cancel reaches the agent."""
        raise NotImplementedError

    async def on_answer(self, conn: ClientConn, request_key: str, response: Json) -> None:
        """A driver's response to a request we re-issued. answer_from_driver; CAS resolve the row with actor, option
        and reason; insert an allow rule if allow_always; NOTIFY attempt_inbox so the home delivers it. A second answer
        (another tab, a stale driver) loses the CAS and is ignored. The row is the audit: who, what, when, why."""
        raise NotImplementedError

    async def on_steer(self, conn: ClientConn, rpc_id: JsonRpcId, params: Json) -> None:
        """Driver only, caps.steer. place_steer; insert the steer row; NOTIFY. Respond when the runner reports it
        applied (steers_applied), or with UNSUPPORTED / CLOSING."""
        raise NotImplementedError

    async def on_set_config(self, conn: ClientConn, rpc_id: JsonRpcId, params: Json) -> None:
        """Driver only. Canonical mode or model, checked against caps and the tenant policy; insert a setting
        revision; respond with the policy-filtered configOptions; the agent's config_option_update follows live."""
        raise NotImplementedError

    async def on_take_control(self, conn: ClientConn, rpc_id: JsonRpcId, params: Json) -> None:
        """_aidlc/take_control {takeover}. may_take; NOTIFY driver_lease so the old driver's replica sends it
        $/cancel_request for every request it held, then _aidlc/role. The new driver gets the pending requests."""
        raise NotImplementedError

    async def settle_prompts(self, task_id: str) -> None:
        """On task_changed (a report arrived) and on load: answer every open prompt id whose turn has a stop_reason."""
        raise NotImplementedError

    # ---------------------------------------------------------------- runners

    async def serve_runner(self, ws: WebSocket, task_id: str, attempt_no: int) -> None:
        """WS on ingest. Authorization: Bearer <grant> header (the runner is not a browser). grant_for() as every
        ingest call: signature, path match, attempt live, else close 4410 (the runner's Gone).

        The gateway sends `initialize` (as ACP client, fs and terminal false), then `session/resume {sessionId:
        task_id}` to bind the socket to the attempt's one session. The runner sends `_aidlc/hello`; ingest records
        runner_conn, runner_seen_at, runner_ready_at, signed_in, agent_caps (the poll's writes, same columns), and
        answers Welcome with what it has committed. Then three loops:
          inbound   session/update and _aidlc/event -> fan out now, append to tail, LogWriter.add
                    session/request_permission, elicitation/create -> upsert the row (ON CONFLICT DO NOTHING on
                    (task, attempt, request_key)); if already resolved, answer at once (lost delivery)
                    _aidlc/status -> the poll's attempt writes; responses to our requests -> mark items done
          outbound  on hello, attempt_inbox NOTIFY, and every 5 s: plan = directive_for_live(...); record the plan's
                    handout and resolutions; push plan items not in link.sent (to_runner_frames)
          liveness  WS ping every 10 s; runner_seen_at at most every 20 s (HEARTBEAT_STALE stays 60 s)"""
        raise NotImplementedError

    def to_runner_frames(self, plan: RunnerPlan, link: RunnerLink) -> list[tuple[str, Frame]]:
        """(item id, frame) pairs. RunTurn -> session/prompt id turn:<n>:<tries>; Interrupt -> session/cancel;
        Close -> session/close; Answer -> the JSON-RPC response to the runner's request id (= request_key);
        SteerCmd -> _session/steering id steer:<n>; settings -> session/set_config_option id set:<rev>. Pure."""
        raise NotImplementedError


class LogWriter:
    """Commits a runner's frames in batches (every 100 ms or 50 frames) as event rows, type "acp:<kind>" or the
    lifecycle type, idempotent on (task, attempt, seq). After each commit: Ack{through} to the runner, drop the
    committed part of link.tail, NOTIFY task_events. Live fan-out never waits for this; durability does."""

    async def add(self, link: RunnerLink, frame: Frame) -> None:
        raise NotImplementedError


def compact(frames: list[Frame]) -> list[Frame]:
    """Replay compaction, so replay costs entities, not deltas. Still valid ACP v1:
      - adjacent agent_message_chunk / agent_thought_chunk with one messageId merge into one chunk
      - a tool_call and its tool_call_updates fold into one tool_call carrying the final fields
      - plan, config_option_update, current_mode_update, usage_update: only the last of a run is kept
    Pure and deterministic; a finished turn's compaction may be cached by (task, turn_no)."""
    raise NotImplementedError


async def log_after(store, task_id: str, after: Cursor | None) -> AsyncIterator[Frame]:
    """Rows ordered by (attempt_no, seq) after the cursor, as session/update or _aidlc/event frames."""
    raise NotImplementedError
    yield {}


def mount(public: FastAPI, ingest: FastAPI, gw: AcpGateway) -> None:
    """Routes on the two existing apps. Nothing else in api.py changes; POST /turns stays for REST callers and
    writes the same turn rows, so batch fan-out and the web app share one path."""
    raise NotImplementedError


_ = (asyncio, AgentRequestRow, InitializeMeta, LiveCaps)  # names the signatures above refer to in prose
