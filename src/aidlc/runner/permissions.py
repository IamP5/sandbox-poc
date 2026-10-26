"""Who answers what the live agent asks: the mode policy, the allow rules, or a person.

The runner owns every pending request while it waits (the Future, the deadline, the policy). The control plane
owns the person's answer row. Each request resolves exactly once, and only an asked one is ever announced.
"""
from __future__ import annotations

import asyncio
import math
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass, field
from types import MappingProxyType
from typing import Literal

from aidlc.contracts import (
    AllowRule,
    Answer,
    EventType,
    Mode,
    OptionKind,
    RequestOpened,
    RequestOption,
    RequestResolved,
    ResolvedBy,
    ToolKind,
)

Emit = Callable[[EventType, dict, int | None], None]


@dataclass(frozen=True)
class AgentRequest:
    """session/request_permission or elicitation/create, as the runner sees it."""

    kind: Literal["permission", "question"]
    title: str
    tool_kind: ToolKind | None = None
    tool_call_id: str | None = None
    options: tuple[RequestOption, ...] = ()
    question_schema: dict | None = None
    rule_prefix: str | None = None


@dataclass(frozen=True)
class Reply:
    """What the agent hears back. `reason` is a deny's reason; the dialect decides how it reaches the agent."""

    outcome: Literal["selected", "cancelled", "accepted", "declined"]
    option_id: str | None = None
    values: dict | None = None
    reason: str = ""


CANCELLED = Reply("cancelled")

# What runs without asking anyone, per mode. auto runs everything; plan changes nothing on its own.
FREE: Mapping[Mode, frozenset[ToolKind]] = MappingProxyType({
    "ask": frozenset({"read", "search", "think"}),
    "edits": frozenset({"read", "search", "think", "edit"}),
    "plan": frozenset({"read", "search", "think"}),
})

Verdict = Literal["allow", "decline", "ask"]


def verdict(mode: Mode, rules: Iterable[AllowRule], req: AgentRequest) -> Verdict:
    """The policy, before any person. A question in auto is declined: batch has nobody to ask."""
    if req.kind == "question":
        return "decline" if mode == "auto" else "ask"
    if mode == "auto" or req.tool_kind in FREE[mode] or any(r.matches(req.tool_kind, req.title) for r in rules):
        return "allow"
    return "ask"


def pick(options: Iterable[RequestOption], prefer: tuple[OptionKind, ...]) -> RequestOption | None:
    by_kind = {o.kind: o for o in reversed(tuple(options))}
    return next((by_kind[k] for k in prefer if k in by_kind), None)


ALLOW_STICKY: tuple[OptionKind, ...] = ("allow_always", "allow_once")  # the agent stops asking for it
ALLOW_ONCE: tuple[OptionKind, ...] = ("allow_once", "allow_always")
REJECT: tuple[OptionKind, ...] = ("reject_once", "reject_always")


def allowed(req: AgentRequest, prefer: tuple[OptionKind, ...]) -> Reply:
    option = pick(req.options, prefer)
    return Reply("selected", option.option_id) if option else CANCELLED


def denied(req: AgentRequest, reason: str = "", option_id: str | None = None) -> Reply:
    if req.kind == "question":
        return Reply("declined", reason=reason)
    if option_id is None and (option := pick(req.options, REJECT)) is not None:
        option_id = option.option_id
    return Reply("selected", option_id, reason=reason) if option_id else Reply("cancelled", reason=reason)


def paused_s(waits: Iterable[tuple[float, float | None, float | None]], started: float, now: float) -> float:
    """Seconds the turn's clock stood still: domain.turn_deadline's rule, on the runner's monotonic clock.
    Each wait is (opened, resolved or None while open, its own deadline or None). Overlaps count once."""
    spans = sorted((max(opened, started), min(t for t in (resolved if resolved is not None else now, deadline)
                                              if t is not None))
                   for opened, resolved, deadline in waits)
    paused, until = 0.0, started
    for start, end in spans:
        start = max(start, until)
        if end > start:
            paused += end - start
            until = end
    return paused


@dataclass
class Pending:
    request_id: str
    turn_no: int
    request: AgentRequest
    future: asyncio.Future[Reply]
    timer: asyncio.TimerHandle | None


@dataclass
class Wait:
    opened: float
    deadline: float | None
    resolved: float | None = None


@dataclass(frozen=True)
class Denial:
    """A deny this turn's agent heard: Codex can only answer one by ending the turn."""

    request_id: str | None  # None: the policy declined it before anyone was asked
    title: str
    by: ResolvedBy
    actor: str | None

    def ended_turn(self) -> str:
        who = self.actor or {"policy": "the mode policy", "timeout": "the request timeout"}.get(self.by, self.by)
        asked = f"{self.request_id} " if self.request_id else ""
        return f'{asked}"{self.title}" denied by {who}; the agent ended the turn'


@dataclass
class PermissionBroker:
    attempt_no: int
    mode: Mode
    emit: Emit
    timeout_s: int | None = None  # LivePolicy.permission_timeout_s; None = what the turn has left when asked
    rules: tuple[AllowRule, ...] = ()
    open: dict[str, Pending] = field(default_factory=dict)
    waits: dict[int, dict[str, Wait]] = field(default_factory=dict)  # per turn, for the turn's clock
    denials: dict[int, Denial] = field(default_factory=dict)  # per turn, the latest
    _n: int = 0

    async def ask(self, turn_no: int, req: AgentRequest, turn_left_s: float) -> Reply:
        match verdict(self.mode, self.rules, req):
            case "allow":
                return allowed(req, ALLOW_STICKY if self.mode == "auto" else ALLOW_ONCE)
            case "decline":
                self.denials[turn_no] = Denial(None, req.title, "policy", None)
                return denied(req)
        self._n += 1
        request_id = f"r{self.attempt_no}-{self._n}"
        timeout = self.timeout_s or max(1, math.ceil(turn_left_s))
        loop = asyncio.get_running_loop()
        future: asyncio.Future[Reply] = loop.create_future()
        timer = loop.call_later(timeout, self._expire, request_id)
        self.open[request_id] = Pending(request_id, turn_no, req, future, timer)
        self.waits.setdefault(turn_no, {})[request_id] = Wait(loop.time(), loop.time() + timeout)
        opened = RequestOpened(request_id=request_id, kind=req.kind, title=req.title, tool_call_id=req.tool_call_id,
                               tool_kind=req.tool_kind, rule_prefix=req.rule_prefix, options=req.options,
                               question_schema=req.question_schema, timeout_s=timeout)
        self.emit("request.opened", opened.model_dump(mode="json"), turn_no)
        return await future

    def answer(self, a: Answer) -> None:
        """A person's answer. A second one, or one for a request already resolved, changes nothing."""
        p = self.open.get(a.request_id)
        if p is None:
            return
        req = p.request
        option_id = a.option_id if any(o.option_id == a.option_id for o in req.options) else None
        if a.decision == "answer" and req.kind == "question":
            self._resolve(p, Reply("accepted", values=a.values or {}), "answered", "person", a)
        elif a.decision in ("allow_once", "allow_always") and req.kind == "permission":
            prefer = ALLOW_STICKY if a.decision == "allow_always" else ALLOW_ONCE
            reply = Reply("selected", option_id) if option_id else allowed(req, prefer)
            self._resolve(p, reply, "allowed" if reply.outcome == "selected" else "cancelled", "person", a)
        else:
            self._resolve(p, denied(req, a.reason, option_id), "denied", "person", a)

    def set_mode(self, mode: Mode) -> None:
        self.mode = mode
        self._release()

    def set_rules(self, rules: tuple[AllowRule, ...]) -> None:
        if rules != self.rules:
            self.rules = rules
            self._release()

    def end_turn(self, turn_no: int) -> None:
        """The turn ended or is being cancelled: ACP has the client answer each open request cancelled."""
        for p in [p for p in self.open.values() if p.turn_no == turn_no]:
            self._resolve(p, CANCELLED, "cancelled", "turn_end")

    def turn_waits(self, turn_no: int) -> list[tuple[float, float | None, float | None]]:
        return [(w.opened, w.resolved, w.deadline) for w in self.waits.get(turn_no, {}).values()]

    def asking(self, turn_no: int) -> bool:
        return any(p.turn_no == turn_no for p in self.open.values())

    def _release(self) -> None:
        """A mode switch or a new rule re-runs the policy over what is still open."""
        for p in list(self.open.values()):
            if verdict(self.mode, self.rules, p.request) == "allow":
                reply = allowed(p.request, ALLOW_STICKY if self.mode == "auto" else ALLOW_ONCE)
                self._resolve(p, reply, "allowed" if reply.outcome == "selected" else "cancelled", "policy")

    def _expire(self, request_id: str) -> None:
        if (p := self.open.get(request_id)) is not None:
            self._resolve(p, denied(p.request), "denied", "timeout")

    def _resolve(self, p: Pending, reply: Reply, outcome: Literal["allowed", "denied", "answered", "cancelled"],
                 by: ResolvedBy, a: Answer | None = None) -> None:
        del self.open[p.request_id]
        if p.timer is not None:
            p.timer.cancel()
        self.waits[p.turn_no][p.request_id].resolved = asyncio.get_running_loop().time()
        if outcome == "denied":
            self.denials[p.turn_no] = Denial(p.request_id, p.request.title, by, a.actor if a else None)
        resolved = RequestResolved(request_id=p.request_id, outcome=outcome, option_id=reply.option_id, by=by,
                                   answer_id=a.answer_id if a else None, actor=a.actor if a else None)
        self.emit("request.resolved", resolved.model_dump(mode="json"), p.turn_no)
        if not p.future.done():
            p.future.set_result(reply)
