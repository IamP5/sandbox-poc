"""The client-side fold of one task's aidlc.session.v1 frames. Pure: frames in, Changes out, no IO.

Every local client renders from Changes, so they agree on what is new. Text from deltas and from durable
agent.text chunks is merged by (stream, offset): a reconnect replays durable chunks a client already showed from
deltas, and only the characters past what it holds come out as new. Tool calls are last-write-wins by
tool_call_id. A request is pending from request.opened (or a snapshot that lists it pending) until
request.resolved (or a snapshot that no longer does).
"""
from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime
from typing import Literal

from pydantic import TypeAdapter, ValidationError

from aidlc.contracts import (
    AgentPlan,
    AgentRestarted,
    AgentText,
    AgentToolCall,
    LiveCaps,
    LiveSettings,
    RequestOpened,
    RequestResolved,
    SessionSettingsApplied,
    UserMessage,
)
from aidlc.live_protocol import (
    ControlFrame,
    DeltaFrame,
    DriverView,
    Error,
    EventFrame,
    RequestView,
    ServerFrame,
    SessionSnapshot,
    SnapshotFrame,
    StateFrame,
    Synced,
)

TERMINAL = frozenset({"succeeded", "failed", "timed_out", "cancelled"})
TextKind = Literal["text", "thought"]
SHOWN: frozenset[str] = frozenset(TextKind.__args__)
_frame: TypeAdapter[ServerFrame] = TypeAdapter(ServerFrame)


def parse(raw: str | bytes) -> ServerFrame | None:
    """None for a frame this client does not know, so a newer server does not break it."""
    try:
        return _frame.validate_json(raw)
    except ValidationError:
        return None


# --------------------------------------------------------------------------- changes
# history = it came with the first subscribe's catch-up, before the first Synced. A reconnect's catch-up is news.


@dataclass(frozen=True)
class Text:
    stream: str
    kind: TextKind
    turn_no: int | None
    added: str
    history: bool = False


@dataclass(frozen=True)
class Tool:
    call: AgentToolCall
    history: bool = False


@dataclass(frozen=True)
class Plan:
    plan: AgentPlan
    history: bool = False


@dataclass(frozen=True)
class UserText:
    turn_no: int | None
    message: UserMessage
    history: bool = False


@dataclass(frozen=True)
class Prompt:
    """A request. pending = a person can answer it now; False = shown as history."""

    request: RequestView
    pending: bool
    history: bool = False


@dataclass(frozen=True)
class PromptClosed:
    request_id: str
    resolved: RequestResolved | None  # None = it stopped being pending without a resolution yet (answered, expired)
    history: bool = False


@dataclass(frozen=True)
class TurnStarted:
    turn_no: int
    history: bool = False


@dataclass(frozen=True)
class TurnFinished:
    turn_no: int
    status: str
    reason: str
    files_changed: int
    history: bool = False


@dataclass(frozen=True)
class Settings:
    applied: SessionSettingsApplied
    history: bool = False


@dataclass(frozen=True)
class Notice:
    text: str
    history: bool = False


@dataclass(frozen=True)
class Snapshot:
    snapshot: SessionSnapshot
    first: bool


@dataclass(frozen=True)
class Caught:
    """Synced: everything up to high_water is in."""

    high_water: int
    first: bool


@dataclass(frozen=True)
class Control:
    driver: DriverView


@dataclass(frozen=True)
class Phase:
    task: dict

    @property
    def terminal(self) -> bool:
        return self.task.get("state") in TERMINAL


Change = (Text | Tool | Plan | UserText | Prompt | PromptClosed | TurnStarted | TurnFinished | Settings | Notice
          | Snapshot | Caught | Control | Phase)


# --------------------------------------------------------------------------- the fold


@dataclass
class Block:
    """One stream's text, contiguous from offset 0, and pieces that arrived past a hole."""

    kind: TextKind
    turn_no: int | None
    text: str = ""
    ahead: dict[int, str] = field(default_factory=dict)

    def merge(self, offset: int, piece: str) -> str:
        """Add one piece at its offset; the characters that are new, in order."""
        before = len(self.text)
        if offset > before:
            if len(piece) > len(self.ahead.get(offset, "")):
                self.ahead[offset] = piece
            return ""
        self._extend(offset, piece)
        while ready := [o for o in self.ahead if o <= len(self.text)]:
            for o in sorted(ready):
                self._extend(o, self.ahead.pop(o))
        return self.text[before:]

    def _extend(self, offset: int, piece: str) -> None:
        if offset + len(piece) > len(self.text):
            self.text += piece[len(self.text) - offset:]


@dataclass
class Transcript:
    cursor: int | None = None  # the last durable event id held; what a reconnect subscribes after
    snapshot: SessionSnapshot | None = None
    task: dict = field(default_factory=dict)
    driver: DriverView | None = None
    settings: LiveSettings | None = None  # desired; what a mode cycle starts from
    applied: SessionSettingsApplied | None = None  # what the agent last reported running with
    running_turn: int | None = None
    blocks: dict[str, Block] = field(default_factory=dict)
    tools: dict[str, AgentToolCall] = field(default_factory=dict)
    requests: dict[str, RequestView] = field(default_factory=dict)  # pending ones, oldest first
    synced_once: bool = False
    _catching_up: bool = False
    _listed: frozenset[str] = frozenset()  # what the current snapshot lists pending

    @property
    def caps(self) -> LiveCaps | None:
        return self.snapshot.caps if self.snapshot else None

    @property
    def pending(self) -> list[RequestView]:
        return list(self.requests.values())

    @property
    def driving(self) -> bool:
        return self.driver is not None and self.driver.you == "driver"

    @property
    def terminal(self) -> bool:
        return self.task.get("state") in TERMINAL

    def apply(self, frame: ServerFrame) -> list[Change]:
        match frame:
            case SnapshotFrame():
                return self._snapshot(frame.snapshot)
            case EventFrame():
                if self.cursor is not None and frame.id <= self.cursor:
                    return []
                self.cursor = frame.id
                return self._event(frame)
            case DeltaFrame() if frame.kind in SHOWN:
                return self._text(frame.stream, frame.kind, frame.turn_no, frame.offset, frame.text, False)
            case Synced():
                first, self.synced_once, self._catching_up = not self.synced_once, True, False
                self.cursor = max(self.cursor or 0, frame.high_water)
                # Announced after the catch-up, under the history they belong to; again on every reconnect.
                return [Prompt(r, pending=True) for r in self.requests.values()] + [Caught(frame.high_water, first)]
            case StateFrame():
                self.task = frame.task
                return [Phase(frame.task)]
            case ControlFrame():
                self.driver = frame.driver
                return [Control(frame.driver)]
            case Error(code="lagged"):
                return [Notice(f"more history than the server replays; showing from now ({frame.detail})")]
            case Error():
                return [Notice(f"server: {frame.code} {frame.detail}".rstrip())]
        return []

    @property
    def _history(self) -> bool:
        return self._catching_up and not self.synced_once

    def _snapshot(self, snap: SessionSnapshot) -> list[Change]:
        first = self.snapshot is None
        self.snapshot, self.task, self.driver, self.settings = snap, snap.task, snap.driver, snap.settings
        self.running_turn = snap.running_turn
        self._catching_up = True
        listed = {r.request_id: r for r in snap.requests if r.fate == "pending"}
        self._listed = frozenset(listed)
        out: list[Change] = [Snapshot(snap, first)]
        for rid in [rid for rid in self.requests if rid not in listed]:
            del self.requests[rid]
            out.append(PromptClosed(rid, None))
        self.requests.update(listed)
        return out

    def _event(self, e: EventFrame) -> list[Change]:
        h, data = self._history, e.data
        try:
            match e.event:
                case "agent.text" | "agent.thought":
                    chunk = AgentText.model_validate(data)
                    kind = "text" if e.event == "agent.text" else "thought"
                    return self._text(chunk.stream, kind, e.turn_no, chunk.offset, chunk.text, h)
                case "agent.message":  # the turn-by-turn CLI path: one whole block per event
                    text = str(data.get("text", ""))
                    return [Text(f"e:{e.id}", "text", e.turn_no, text, h)] if text else []
                case "agent.tool_call":
                    call = AgentToolCall.model_validate(data)
                    self.tools[call.tool_call_id] = call
                    return [Tool(call, h)]
                case "agent.tool_use":
                    call = AgentToolCall(tool_call_id=str(data.get("id") or e.id), title=str(data.get("tool", "")),
                                         kind="other", status="completed",
                                         input_summary=str(data.get("input_summary", "")))
                    self.tools[call.tool_call_id] = call
                    return [Tool(call, h)]
                case "agent.plan":
                    return [Plan(AgentPlan.model_validate(data), h)]
                case "user.message":
                    return [UserText(e.turn_no, UserMessage.model_validate(data), h)]
                case "turn.started":
                    self.running_turn = e.turn_no
                    return [TurnStarted(e.turn_no, h)] if e.turn_no is not None else []
                case "turn.finished":
                    if self.running_turn == e.turn_no:
                        self.running_turn = None
                    return [TurnFinished(e.turn_no or 0, str(data.get("status", "")), str(data.get("reason", "")),
                                         int(data.get("files_changed") or 0), h)]
                case "request.opened":
                    return self._opened(e, RequestOpened.model_validate(data))
                case "request.resolved":
                    resolved = RequestResolved.model_validate(data)
                    self.requests.pop(resolved.request_id, None)
                    return [PromptClosed(resolved.request_id, resolved, h)]
                case "session.settings":
                    self.applied = SessionSettingsApplied.model_validate(data)
                    return [Settings(self.applied, h)]
                case "agent.restarted":
                    restarted = AgentRestarted.model_validate(data)
                    return [Notice(f"the agent restarted: {restarted.reason}", h)]
                case "runner.error":
                    return [Notice(f"runner error: {data.get('message') or data.get('reason') or data}", h)]
        except ValidationError:
            return [Notice(f"skipped a {e.event} event this client cannot read", h)]
        return []

    def _opened(self, e: EventFrame, opened: RequestOpened) -> list[Change]:
        # In the first catch-up, the snapshot (as of high_water) says whether it is still open; live, it is.
        pending = not self._catching_up or opened.request_id in self._listed
        request = RequestView(
            request_id=opened.request_id, attempt=e.attempt, kind=opened.kind, turn_no=e.turn_no or 0,
            tool_call_id=opened.tool_call_id, title=opened.title, options=opened.options,
            question_schema=opened.question_schema, opened_at=e.ts if isinstance(e.ts, datetime) else datetime.now(),
            deadline=None, fate="pending" if pending else "resolved")
        if pending:
            self.requests.setdefault(opened.request_id, request)
            if self._catching_up:
                return []  # Synced announces it
        return [Prompt(request, pending, self._history)]

    def _text(self, stream: str, kind, turn_no: int | None, offset: int, piece: str, history: bool) -> list[Change]:
        block = self.blocks.get(stream)
        if block is None:
            block = self.blocks[stream] = Block(kind, turn_no)
        added = block.merge(offset, piece)
        return [Text(stream, kind, turn_no, added, history)] if added else []
