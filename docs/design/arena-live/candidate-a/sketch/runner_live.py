"""The runner daemon, live. Lands in src/aidlc/runner/daemon.py (Session) and src/aidlc/runner/link.py (Link,
replacing events.py's Ingest.poll/post_events and EventSink's POST pump). Clone, seat, verify, snapshot, redaction
of reports, TurnReport and FinalReport stay as they are.

What changes in the daemon:
  - One agent process per attempt (AcpDriver), started after the clone and the sign-in gate, not one CLI per turn.
  - Directives arrive pushed, as a whole DirectiveSet, over one outbound WebSocket. The runner applies each item
    once, keyed by its id. Losing the socket loses nothing: the next set after reconnect is the full truth.
  - Events go out on the same socket in two lanes: durable (seq, acked, resent after reconnect) and delta
    (ephemeral, dropped while disconnected, because the durable chunk covers it).
  - The runner owns every pending request while it waits: the Future, the deadline, the policy. The control plane
    owns the answer row. Neither keeps a copy of the other's state.
"""
from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from dataclasses import dataclass, field
from datetime import datetime

from aidlc.contracts import Close, Interrupt, RunnerEvent, RunTurn, TurnReport
from agent_driver import AcpDriver, AgentRequest, AgentUpdate, RequestAnswer
from live_contracts import Answer, ApplySettings, Delta, DirectiveSet, Hello, LivePolicy, Mode, SessionSettings, Steer

LINK_BUFFER_EVENTS = 20_000  # unacked durable events kept across a reconnect; beyond it the attempt fails infra
DELTA_WINDOW_S = 0.05
CHUNK_WINDOW_S = 0.25
DURABLE_FLUSH_S = 0.1

# --------------------------------------------------------------------------- the link


class Link:
    """The runner's only connection to the control plane besides GET /input and the report PUTs.

    connect(): ws://<INGEST_URL>/internal/v1/attempts/{task}/{n}/link with Authorization: Bearer <grant>; send
    Hello(next_seq, current, ready, signed_in); resend every unacked durable event (ingest dedupes on seq). Backoff
    0.25 s doubling to 5 s; give up after ingest_retry_s (today's 300 s) -> IngestUnreachable -> exit INFRA.
    HTTP 410 at the upgrade, or close 4410 -> Gone -> exit 0 without a FinalReport, as today."""

    def __init__(self, ingest_url: str, task_id: str, attempt_no: int, grant: str) -> None:
        self._unacked: list[RunnerEvent] = []
        self._seq = 0

    async def connect(self, hello: Hello) -> None:
        raise NotImplementedError

    def emit(self, type_: str, data: dict, turn_no: int | None = None, *, urgent: bool = False) -> None:
        """Durable. Assign seq, scrub, clip, buffer, and send within DURABLE_FLUSH_S (at once when urgent:
        request.*, turn.*, user.message). Never awaits the network, like today's EventSink.emit."""
        raise NotImplementedError

    def delta(self, frame: Delta) -> None:
        """Ephemeral. Sent if the socket is up, dropped if not."""
        raise NotImplementedError

    def state(self, current: int, ready: bool, signed_in: bool | None) -> None:
        raise NotImplementedError

    async def directive_sets(self) -> AsyncIterator[DirectiveSet]:
        """Each Directives frame, in order. Acks are handled inside (they trim _unacked)."""
        raise NotImplementedError
        yield  # pragma: no cover

    async def flush(self, within_s: float) -> None:
        """Wait until every durable event is acked, or give up. Called before each TurnReport PUT, as today."""
        raise NotImplementedError


# --------------------------------------------------------------------------- streams: redaction and coalescing


class StreamRedactor:
    """Redaction that holds across chunk boundaries. Today's Redactor.text works on whole strings; a secret split
    over two deltas would pass it. Per stream, keep back the shortest tail that could still become a secret: a
    suffix that is a prefix of a known value, or a partial match of the Claude token shapes. Usually that tail
    is empty, so nothing waits. At block end, flush the rest through Redactor.text. Offsets count redacted text,
    so deltas and durable chunks share one coordinate system."""

    def __init__(self, redactor: object) -> None:
        self._held: dict[str, str] = {}
        self._emitted: dict[str, int] = {}

    def push(self, stream: str, text: str) -> tuple[int, str]:
        """(offset, safe text to emit now). The safe text may be empty."""
        raise NotImplementedError

    def end(self, stream: str) -> tuple[int, str]:
        raise NotImplementedError


class TextStreams:
    """Turns TextChunks into the two lanes. Mints a stream id per block ("m:<ulid>"): a new block starts when
    the kind flips (text <-> thought), when the ACP messageId changes, or when a tool call starts between
    chunks. Each block yields deltas every DELTA_WINDOW_S and a durable agent.text every CHUNK_WINDOW_S
    covering everything since the previous durable chunk, then agent.message{chars} at block end.
    Tool output (ToolOutput) gets "t:<tool_call_id>" streams on the delta lane only; the tool's final status
    event carries a clipped result."""

    def __init__(self, link: Link, redact: StreamRedactor) -> None: ...

    def feed(self, turn_no: int, update: AgentUpdate) -> None:
        raise NotImplementedError

    def close_all(self, turn_no: int) -> None:
        """Turn end: end every open block, so the log never holds a block without its agent.message."""
        raise NotImplementedError


# --------------------------------------------------------------------------- pending requests


@dataclass
class Pending:
    request_id: str
    turn_no: int
    request: AgentRequest
    future: asyncio.Future[RequestAnswer]
    deadline: datetime | None


@dataclass
class PermissionBroker:
    """Owns every request the agent is blocked on, for this attempt. One place decides "ask or not":

      policy(mode, request)   auto -> allow (allow_always if offered, so the agent stops asking) or decline a
                              question; edits -> allow read/search/think/edit; ask -> allow read/search/think;
                              plan -> allow read/search/think. Everything else asks a person.
      ask                     emit request.opened (urgent), park on a Future until an Answer directive, the
                              deadline (permission_timeout_s, else the turn's soft deadline) or turn end.
      resolve                 emit request.resolved(by=person|policy|timeout|turn_end) exactly once per id.

    A mode switch re-runs policy over open requests, so switching to auto releases them, as in Claude Code.
    Answers are keyed by request_id: a second Answer for a resolved id is ignored."""

    mode: Mode
    policy: LivePolicy
    link: Link
    open: dict[str, Pending] = field(default_factory=dict)
    resolved: set[str] = field(default_factory=set)
    _n: int = 0

    async def on_request(self, turn_no: int, request: AgentRequest) -> RequestAnswer:
        raise NotImplementedError

    def answer(self, a: Answer) -> None:
        raise NotImplementedError

    def set_mode(self, mode: Mode) -> None:
        raise NotImplementedError

    def end_turn(self, turn_no: int) -> None:
        """Cancel every Future of this turn; resolved by "turn_end"."""
        raise NotImplementedError


# --------------------------------------------------------------------------- the attempt


@dataclass
class Running:
    turn: RunTurn
    task: asyncio.Task[TurnReport]
    stopped_by: str | None = None  # "interrupt" | "deadline"


class LiveSession:
    """Replaces daemon.Session.serve/apply/run_turn. The rest of Session (clone, snapshot, verify, seat,
    withhold_secrets, final) is kept as is.

    serve():
        link.connect(Hello(...))
        wait for the sign-in gate (subscription) as today, reported through link.state
        driver = AcpDriver(DIALECTS[kind], ctx, on_update=streams.feed, on_request=broker.on_request)
        session_ref = await driver.start(settings_from_first_set)    # agent boots once per attempt
        async for dset in link.directive_sets(): await self.apply(dset)
    """

    def __init__(self) -> None:
        self.running: Running | None = None
        self.reported: set[int] = set()  # today's
        self.steered: set[str] = set()
        self.applied_rev = -1
        self.interrupted: set[int] = set()

    async def apply(self, dset: DirectiveSet) -> int | None:
        """Apply in order; every branch is a no-op when already applied. Returns an exit code when closed.
          ApplySettings rev > applied_rev  -> driver.configure; broker.set_mode; emit session.settings(rev, applied)
                                              (deferred to the turn's end when the agent refuses a mid-turn change)
          Answer                            -> broker.answer
          Steer for the running turn, new   -> driver.steer(text); emit user.message(source="steer", steer_id)
                                              when the agent took it; a refusal emits nothing (the turn ended)
          Interrupt for the running turn    -> stopped_by="interrupt"; driver.cancel()   (once per turn_no)
          RunTurn, nothing running, new     -> start run_turn
          Close                             -> today's: stop a straggler, final(OK, "closed", reason)
        """
        raise NotImplementedError

    async def run_turn(self, turn: RunTurn) -> TurnReport:
        """emit user.message(source="turn") and turn.started; result = driver.prompt(prompt_text(turn)) under the
        soft deadline (on expiry: stopped_by="deadline", driver.cancel(), SIGKILL after KILL_GRACE_S if the prompt
        does not return); streams.close_all; broker.end_turn; status = map_stop(result, stopped_by); then today's
        tail: snapshot, verify, clip, withhold secrets, emit turn.finished, link.flush(5), PUT TurnReport.
        If the agent process died mid-turn: report the turn agent_failed ("agent exited"), then driver.restart()
        before the next turn; when restart() is False, the next prompt carries history briefs, as a retry does."""
        raise NotImplementedError

    def prompt_text(self, turn: RunTurn) -> str:
        """Today's TurnContext.prompt: briefs (cold start only, i.e. after a retry or a lost session) + the
        instruction + TASK_POINTER. TASK.md says "You run unattended" only in auto mode; otherwise it says a
        person may answer questions and approve actions."""
        raise NotImplementedError


def _unused(_: Interrupt, __: Close, ___: Steer, ____: ApplySettings, _____: SessionSettings) -> None:
    return None
