"""`aidlc attach <task>`: a terminal UI on one live session, and `--plain`, its line-oriented twin for scripts.

Both read the same input language. A line of text sends it: a new turn when the agent is idle, a steer into the
running turn when the agent can take one, else a turn queued behind it. A digit answers the pending prompt with
that option. Slash commands do the rest (/help lists them). The TUI adds keys: Esc interrupts, Shift-Tab cycles
the mode, a digit answers the prompt.
"""
from __future__ import annotations

import asyncio
import contextlib
import difflib
import shutil
import sys
from collections.abc import AsyncIterator
from dataclasses import dataclass, replace
from typing import Literal

from aidlc.contracts import MODES, AgentToolCall, DiffContent, TextContent
from aidlc.live_protocol import AnswerRequest, Configure, InterruptTurn, Receipt, Release, Send, TakeControl

from .connection import Connected, Disconnected, LiveClient
from .transcript import (
    Caught,
    Change,
    Control,
    Notice,
    Phase,
    Plan,
    Prompt,
    PromptClosed,
    Settings,
    Snapshot,
    Text,
    Tool,
    Transcript,
    TurnFinished,
    TurnStarted,
    UserText,
)

HELP = """\
  text            send: a new turn when idle; joins the running turn when the agent can steer, else queues
  1-9             answer the pending prompt with that option
  /deny [reason]  reject the pending prompt, telling the agent why
  /queue <text>   queue a turn even while one runs     /steer <text>  join the running turn
  /interrupt      stop the running turn (Esc)          /mode [m]      set or cycle the mode (Shift-Tab)
  /model <m>      switch the model                     /take, /release  take or hand back control
  /quit           leave; the session goes on without you"""
DIFF_LINES = 40
STATUS_MARK = {"completed": "done", "failed": "failed", "cancelled": "cancelled"}

# --------------------------------------------------------------------------- input


@dataclass(frozen=True)
class SendText:
    text: str
    how: Literal["auto", "queue", "steer"] = "auto"


@dataclass(frozen=True)
class Answer:
    option: int | None = None  # 1-based index into the prompt's options
    deny: bool = False
    reason: str = ""


@dataclass(frozen=True)
class Simple:
    what: Literal["quit", "help", "interrupt", "take", "release"]


@dataclass(frozen=True)
class SetMode:
    mode: str | None  # None = the next one


@dataclass(frozen=True)
class SetModel:
    model: str


Action = SendText | Answer | Simple | SetMode | SetModel


def parse_line(line: str, prompt_open: bool) -> Action | str | None:
    """An action, a usage message, or None for a blank line."""
    line = line.strip()
    if not line:
        return None
    if line.isdigit():
        return Answer(option=int(line)) if prompt_open else "no prompt is waiting (/queue <text> sends a bare number)"
    if not line.startswith("/"):
        return SendText(line)
    word, _, rest = line[1:].partition(" ")
    rest = rest.strip()
    match word:
        case "quit" | "exit":
            return Simple("quit")
        case "help" | "?":
            return Simple("help")
        case "interrupt" | "stop":
            return Simple("interrupt")
        case "take":
            return Simple("take")
        case "release":
            return Simple("release")
        case "mode":
            return SetMode(rest or None)
        case "model":
            return SetModel(rest) if rest else "usage: /model <name>"
        case "queue" | "steer":
            return SendText(rest, word) if rest else f"usage: /{word} <text>"
        case "deny":
            return Answer(deny=True, reason=rest)
        case "allow":
            return Answer(option=int(rest)) if rest.isdigit() else Answer(option=1)
    return f"unknown command /{word}; /help lists them"


# --------------------------------------------------------------------------- what an action does


class Controls:
    """Actions against the session. A watcher never sends a command, so it never takes the driver lease."""

    def __init__(self, client: LiveClient, watch: bool) -> None:
        self.client, self.watch = client, watch
        self.mine: set[int] = set()  # turns this client sent or steered that have not finished
        self.quit = asyncio.Event()
        self.eof = False  # stdin ended: leave once this client's own turns finish

    @property
    def t(self) -> Transcript:
        return self.client.transcript

    async def do(self, action: Action) -> str | None:
        """Run one action; a line to show the person, or None."""
        if isinstance(action, Simple) and action.what == "quit":
            self.quit.set()
            return None
        if isinstance(action, Simple) and action.what == "help":
            return HELP
        if self.watch:
            return "watching: this client never drives the session (attach without --watch to drive it)"
        match action:
            case SendText():
                return await self._send(action)
            case Answer():
                return await self._answer(action)
            case Simple(what="interrupt"):
                if self.t.running_turn is None:
                    return "nothing is running"
                return refusal(await self.client.command(InterruptTurn(turn_no=self.t.running_turn)), self.t)
            case Simple(what="take"):
                return refusal(await self.client.command(TakeControl()), self.t) or "you have control"
            case Simple(what="release"):
                return refusal(await self.client.command(Release()), self.t) or "control released"
            case SetMode():
                return await self._mode(action.mode)
            case SetModel():
                receipt = await self.client.command(Configure(model=action.model))
                return refusal(receipt, self.t) or f"model {action.model} requested"
        return None

    async def _send(self, action: SendText) -> str | None:
        caps, running = self.t.caps, self.t.running_turn
        how = action.how
        if how == "auto":
            how = "steer" if running is not None and caps is not None and caps.steer else "queue"
        receipt = await self.client.command(Send(text=action.text, dispatch=how))
        if not receipt.ok and receipt.error == "not_running" and action.how == "auto":
            receipt = await self.client.command(Send(text=action.text, dispatch="queue"))  # the turn ended meanwhile
            how = "queue"
        if receipt.ok and receipt.turn_no is not None:
            self.mine.add(receipt.turn_no)
            if how == "steer":
                return f"steering turn {receipt.turn_no}"
            if running is not None:
                return f"queued as turn {receipt.turn_no}"
        return refusal(receipt, self.t)

    async def _answer(self, action: Answer) -> str | None:
        pending = self.t.pending
        if not pending:
            return "no prompt is waiting"
        request = pending[0]
        if action.deny:
            cmd = AnswerRequest(request_id=request.request_id, decision="deny", reason=action.reason)
        elif request.kind == "question":
            return "this prompt is a question: answer it in the AIDLC app"
        elif action.option is None or not 1 <= action.option <= len(request.options):
            return f"pick an option from 1 to {len(request.options)}"
        else:
            cmd = AnswerRequest(request_id=request.request_id, option_id=request.options[action.option - 1].option_id)
        return refusal(await self.client.command(cmd), self.t)

    async def _mode(self, mode: str | None) -> str | None:
        caps, current = self.t.caps, self.t.settings
        if caps is None:
            return "this session runs turn by turn: it has no modes"
        offered = [m for m in MODES if m in caps.modes]
        if mode is None:
            at = offered.index(current.mode) if current and current.mode in offered else -1
            mode = offered[(at + 1) % len(offered)]
        if mode not in offered:
            return f"mode {mode} is not offered; pick one of {', '.join(offered)}"
        receipt = await self.client.command(Configure(mode=mode))
        if receipt.ok and current is not None:
            self.t.settings = current.model_copy(update={"mode": mode})
        return refusal(receipt, self.t)  # the agent's session.settings confirms it

    def finished(self, turn_no: int) -> None:
        self.mine.discard(turn_no)


def refusal(receipt: Receipt, t: Transcript) -> str | None:
    if receipt.ok:
        return None
    hint = {
        "not_driver": f"{t.driver.actor if t.driver and t.driver.actor else 'another person'} drives this session; "
                      "/take to take control",
        "not_owner": "only the task's owner drives a subscription session",
        "steer_unsupported": "this agent cannot take a steer; /queue it instead",
        "not_running": "nothing is running",
        "already_answered": "someone answered it already",
    }.get(receipt.error or "", "")
    detail = hint or receipt.detail
    return f"refused ({receipt.error})" + (f": {detail}" if detail else "")


# --------------------------------------------------------------------------- how a change reads


class Style:
    def __init__(self, color: bool) -> None:
        self.color = color

    def __call__(self, text: str, code: str) -> str:
        return f"\x1b[{code}m{text}\x1b[0m" if self.color and text else text

    def dim(self, text: str) -> str:
        return self(text, "2")


def diff_lines(d: DiffContent, s: Style) -> list[str]:
    old = (d.old_text or "").splitlines()
    new = d.new_text.splitlines()
    lines = list(difflib.unified_diff(old, new, f"a/{d.path}" if d.old_text is not None else "/dev/null",
                                      f"b/{d.path}", lineterm="", n=2))
    out = []
    for line in lines[:DIFF_LINES]:
        code = "32" if line.startswith("+") and not line.startswith("+++") else (
            "31" if line.startswith("-") and not line.startswith("---") else "2")
        out.append("    " + s(line, code))
    if len(lines) > DIFF_LINES:
        out.append(s.dim(f"    ... {len(lines) - DIFF_LINES} more lines"))
    return out


def tool_lines(call: AgentToolCall, seen: dict[str, str], s: Style) -> list[str]:
    """A tool shows once when first seen and once when it ends, with its diffs and output."""
    before = seen.get(call.tool_call_id)
    seen[call.tool_call_id] = call.status
    out = []
    if before is None:
        detail = f" {s.dim(call.input_summary)}" if call.input_summary and call.input_summary not in call.title else ""
        out.append(f"{s('⏺', '36')} {s(call.title or call.kind, '1')}{detail}")
    if call.status in STATUS_MARK and before != call.status:
        mark = s(STATUS_MARK[call.status], "32" if call.status == "completed" else "31")
        out.append(f"  ⎿ {mark}" + (f" {s.dim(call.title)}" if before is not None else ""))
        for content in call.content:
            if isinstance(content, DiffContent):
                out.extend(diff_lines(content, s))
            elif isinstance(content, TextContent):
                out.extend("    " + s.dim(line) for line in content.text.splitlines()[:DIFF_LINES])
    return out


def prompt_lines(p: Prompt, t: Transcript, watch: bool, s: Style) -> list[str]:
    r = p.request
    if not p.pending:
        return [s.dim(f"? {r.kind}: {r.title}")]
    head = f"{s('?', '33;1')} {s(r.kind, '33;1')} {r.title}"
    if r.kind == "question":
        return [head, s.dim("  a question: answer it in the AIDLC app")]
    options = "   ".join(f"{s(str(i), '1')}. {o.label or o.kind}" for i, o in enumerate(r.options, 1))
    lines = [head, f"  {options}"]
    if watch:
        lines.append(s.dim("  watching: the driver answers"))
    elif t.driver and t.driver.actor and t.driver.you != "driver":
        lines.append(s.dim(f"  {t.driver.actor} drives; /take to answer it yourself"))
    else:
        lines.append(s.dim(f"  press 1-{len(r.options)}, or /deny <reason>"))
    return lines


class View:
    """Turns Changes into lines, keeping what it needs to show each thing once."""

    def __init__(self, client: LiveClient, controls: Controls, watch: bool, color: bool) -> None:
        self.client, self.controls, self.watch, self.s = client, controls, watch, Style(color)
        self.tools: dict[str, str] = {}
        self.driver_actor: str | None = None

    @property
    def t(self) -> Transcript:
        return self.client.transcript

    def header(self, snap) -> list[str]:
        task, s = snap.task, self.s
        role = "watching" if self.watch else ("driving" if snap.driver.you == "driver" else "attached")
        mode = f" · mode {snap.settings.mode}" if snap.caps else " · turn by turn"
        model = f" · model {snap.settings.model}" if snap.settings.model else ""
        lines = [s(f"aidlc · task {task['id']} · {task['state']} · {self.client.cfg.actor} {role}{mode}{model}", "1")]
        if snap.driver.actor and snap.driver.you != "driver":
            lines.append(s.dim(f"  {snap.driver.actor} drives this session"))
        return lines

    def lines(self, change: Change | Connected | Disconnected) -> list[str]:
        s = self.s
        match change:
            case Snapshot(first=True):
                self.driver_actor = change.snapshot.driver.actor
                return self.header(change.snapshot)
            case Connected(again=True):
                return [s.dim("reconnected")]
            case Disconnected():
                return [s.dim(f"{change.reason}; reconnecting in {change.retry_in:.1f}s")]
            case UserText():
                who = "" if change.message.actor == self.client.cfg.actor else f"{change.message.actor}: "
                tag = " (steer)" if change.message.source == "steer" else ""
                return [s(f"> {who}{change.message.text}{tag}", "1;37")]
            case Tool():
                return tool_lines(change.call, self.tools, s)
            case Plan():
                marks = {"completed": "☒", "in_progress": "◐", "pending": "☐"}
                return [f"{s('⏺', '36')} plan"] + [f"  {marks[e.status]} {e.content}" for e in change.plan.entries]
            case Prompt():
                return prompt_lines(change, self.t, self.watch, s)
            case PromptClosed(resolved=None):
                return []
            case PromptClosed():
                r = change.resolved
                by = r.actor or {"policy": "the mode's policy", "timeout": "timeout", "turn_end": "the turn's end"}.get(r.by, r.by)
                return [s.dim(f"  ⎿ {r.outcome} by {by}")]
            case TurnStarted():
                return [s.dim(f"── turn {change.turn_no}")]
            case TurnFinished():
                self.controls.finished(change.turn_no)
                reason = f" · {change.reason}" if change.reason and change.status != "succeeded" else ""
                color = "32" if change.status == "succeeded" else "33"
                return [s(f"── turn {change.turn_no} {change.status}{reason}", color)]
            case Settings(history=False):
                a = change.applied
                if a.applied:
                    return [s.dim(f"mode {a.settings.mode}" + (f" · model {a.settings.model}" if a.settings.model else ""))]
                return [s(f"settings not applied: {a.reason}", "33")]
            case Control():
                actor = change.driver.actor
                if actor == self.driver_actor:
                    return []
                self.driver_actor = actor
                if actor is None:
                    return [s.dim("nobody drives now")]
                return [s.dim("you drive now" if change.driver.you == "driver" else f"{actor} drives now")]
            case Phase():
                state = change.task.get("state")
                if change.terminal:
                    return [s(f"task {state}" + (f": {change.task.get('reason')}" if change.task.get("reason") else ""), "1")]
                if state == "blocked" and change.task.get("blocker"):
                    return [s(f"blocked: {change.task['blocker'].get('detail') or change.task['blocker'].get('kind')}", "33")]
                return []
            case Notice():
                return [s(f"! {change.text}", "33")]
        return []


# --------------------------------------------------------------------------- plain: lines on stdout, commands on stdin


class PlainOut:
    def __init__(self, stream=None) -> None:
        self.stream = stream or sys.stdout
        self.open: str | None = None
        self.newlines = 0  # held back until more text comes, so a block never ends on an indented blank line

    def text(self, change: Text) -> None:
        if change.kind == "tool_output":
            return
        if change.stream != self.open:
            self.end()
            self.stream.write("⏺ " if change.kind == "text" else "✻ ")
            self.open = change.stream
            change = replace(change, added=change.added.lstrip())
        body = change.added.rstrip("\n")
        if body:
            self.stream.write("\n  " * self.newlines + body.replace("\n", "\n  "))
            self.newlines = 0
        self.newlines += len(change.added) - len(body)
        self.stream.flush()

    def line(self, line: str) -> None:
        self.end()
        self.stream.write(line + "\n")
        self.stream.flush()

    def end(self) -> None:
        if self.open is not None:
            self.stream.write("\n")
            self.open, self.newlines = None, 0


async def stdin_lines() -> AsyncIterator[str]:
    """stdin's lines until EOF. The pipe's reader lives in this generator's frame: StreamReaderProtocol holds it
    only weakly, so a reader left to a task nobody references is collected with that task."""
    loop = asyncio.get_running_loop()
    reader = asyncio.StreamReader()
    try:
        await loop.connect_read_pipe(lambda: asyncio.StreamReaderProtocol(reader), sys.stdin)
    except ValueError:  # a regular file: read it in a thread that never blocks exit
        import threading

        queue: asyncio.Queue[str | None] = asyncio.Queue()

        def pump() -> None:
            for line in sys.stdin:
                loop.call_soon_threadsafe(queue.put_nowait, line)
            loop.call_soon_threadsafe(queue.put_nowait, None)

        threading.Thread(target=pump, daemon=True).start()
        while (line := await queue.get()) is not None:
            yield line
        return
    while line := await reader.readline():
        yield line.decode(errors="replace")


async def run_plain(client: LiveClient, watch: bool) -> int:
    controls = Controls(client, watch)
    view, out = View(client, controls, watch, color=False), PlainOut()
    synced = asyncio.Event()
    done = asyncio.Event()

    async def render() -> None:
        while True:
            change = await client.events.get()
            if isinstance(change, Text):
                out.text(change)
            else:
                for line in view.lines(change):
                    out.line(line)
            if isinstance(change, Caught):
                synced.set()
            if client.transcript.terminal and synced.is_set():
                done.set()
            if isinstance(change, TurnFinished) and controls.eof and not controls.mine:
                done.set()

    async def read() -> None:
        await synced.wait()
        async for line in stdin_lines():
            action = parse_line(line, bool(client.transcript.pending))
            if isinstance(action, str):
                out.line(action)
            elif action is not None:
                if (said := await controls.do(action)) is not None:
                    out.line(said)
            if controls.quit.is_set():
                done.set()
                return
        controls.eof = True
        if not watch and not controls.mine:
            done.set()

    return await _serve(client, done, render(), read())


async def _serve(client: LiveClient, done: asyncio.Event, *work) -> int:
    runner = asyncio.create_task(client.run())
    tasks = [asyncio.create_task(w) for w in work]
    waiter = asyncio.create_task(done.wait())
    try:
        await asyncio.wait([runner, waiter, *tasks], return_when=asyncio.FIRST_COMPLETED)
        if runner.done() and (exc := runner.exception()) is not None:
            print(f"aidlc: {exc}", file=sys.stderr)
            return 1
        for task in tasks:
            if task.done() and task.exception() is not None:
                raise task.exception()
        return 0
    finally:
        await client.stop()
        for task in [runner, waiter, *tasks]:
            task.cancel()
        with contextlib.suppress(BaseException):
            await asyncio.gather(runner, waiter, *tasks, return_exceptions=True)


# --------------------------------------------------------------------------- the TUI


class TuiOut:
    """Whole lines print above the input line; the line still streaming shows in the status area until it ends
    or fills the terminal's width."""

    def __init__(self, s: Style) -> None:
        self.s = s
        self.open: str | None = None
        self.partial = ""
        self.thought = False

    def width(self) -> int:
        return max(20, shutil.get_terminal_size().columns - 1)

    def text(self, change: Text) -> None:
        if change.kind == "tool_output":
            return
        if change.stream != self.open:
            self.end()
            self.open = change.stream
            self.partial = self.s("⏺ ", "37") if change.kind == "text" else self.s("✻ ", "35")
            self.thought = change.kind == "thought"
            change = replace(change, added=change.added.lstrip())
        self.partial += change.added
        while "\n" in self.partial or len(self.partial) > self.width() + 12:
            head, sep, tail = self.partial.partition("\n")
            if not sep:
                cut = self.partial.rfind(" ", 0, self.width() + 11)
                cut = cut if cut > 12 else self.width() + 11
                head, tail = self.partial[:cut], self.partial[cut:].lstrip(" ")
            self._print(head)
            self.partial = "  " + tail

    def _print(self, line: str) -> None:
        print(self.s.dim(line) if self.thought else line, flush=True)

    def line(self, line: str) -> None:
        self.end()
        print(line, flush=True)

    def end(self) -> None:
        if self.open is not None:
            if self.partial.strip():
                self._print(self.partial)
            self.open, self.partial = None, ""


async def run_tui(client: LiveClient, watch: bool) -> int:
    from prompt_toolkit import PromptSession
    from prompt_toolkit.filters import Condition
    from prompt_toolkit.formatted_text import ANSI
    from prompt_toolkit.key_binding import KeyBindings
    from prompt_toolkit.patch_stdout import patch_stdout

    controls = Controls(client, watch)
    s = Style(color=True)
    view, out = View(client, controls, watch, color=True), TuiOut(s)
    t = client.transcript
    done = asyncio.Event()
    state = {"conn": "connecting", "ctrl_c": 0.0}
    kb = KeyBindings()
    loop = asyncio.get_running_loop()

    def act(action: Action) -> None:
        async def go() -> None:
            if (said := await controls.do(action)) is not None:
                out.line(s.dim(said))
            if controls.quit.is_set():
                done.set()
                session.app.exit(result=None)
        asyncio.ensure_future(go())

    prompt_open = Condition(lambda: bool(t.pending) and not session.default_buffer.text and not watch)

    @kb.add("escape", eager=True)
    def _(event) -> None:
        if t.running_turn is not None:
            act(Simple("interrupt"))

    @kb.add("c-c")
    def _(event) -> None:
        buf = event.app.current_buffer
        if t.running_turn is not None and not watch:
            act(Simple("interrupt"))
        elif buf.text:
            buf.reset()
        elif loop.time() - state["ctrl_c"] < 2:
            controls.quit.set()
            done.set()
            event.app.exit(result=None)
        else:
            state["ctrl_c"] = loop.time()
            out.line(s.dim("press Ctrl-C again to leave"))

    @kb.add("c-d")
    def _(event) -> None:
        if not event.app.current_buffer.text:
            controls.quit.set()
            done.set()
            event.app.exit(result=None)

    @kb.add("s-tab")
    def _(event) -> None:
        act(SetMode(None))

    for digit in "123456789":
        @kb.add(digit, filter=prompt_open)
        def _(event, digit=digit) -> None:
            act(Answer(option=int(digit)))

    def toolbar():
        parts = []
        if out.partial:
            parts.append(out.partial[-(out.width() - 1):] + "\n")
        if state["conn"] != "live":
            parts.append(s(f"{state['conn']} ", "33"))
        if watch:
            parts.append(s("watching ", "2"))
        if t.pending:
            mine = not watch and (t.driving or not (t.driver and t.driver.actor))
            n = len(t.pending[0].options)
            parts.append(s(f"waiting on you: 1-{n} answers · " if mine else "waiting on the driver · ", "33;1"))
        if t.running_turn is not None:
            parts.append(s(f"turn {t.running_turn} running", "36") + s(" · esc to interrupt · ", "2"))
        elif t.task:
            parts.append(s(f"{t.task.get('state', '')} · ", "2"))
        if t.caps and t.settings:
            parts.append(s(f"mode {t.settings.mode}", "1") + s(" (shift-tab)", "2"))
        if t.settings and t.settings.model:
            parts.append(s(f" · {t.settings.model}", "2"))
        if t.driver:
            who = "you drive" if t.driver.you == "driver" else (f"{t.driver.actor} drives" if t.driver.actor else "nobody drives")
            parts.append(s(f" · {who}", "2"))
        return ANSI("".join(parts))

    session = PromptSession(key_bindings=kb, bottom_toolbar=toolbar, refresh_interval=1.0, erase_when_done=True)
    session.app.ttimeoutlen = 0.05

    async def render() -> None:
        while True:
            change = await client.events.get()
            if isinstance(change, Connected):
                state["conn"] = "live"
            elif isinstance(change, Disconnected):
                state["conn"] = "reconnecting"
            if isinstance(change, Text):
                out.text(change)
            else:
                for line in view.lines(change):
                    out.line(line)
            session.app.invalidate()

    async def read() -> None:
        while not done.is_set():
            line = await session.prompt_async(ANSI(s("› ", "1")))
            if line is None:
                return
            action = parse_line(line, bool(t.pending))
            if isinstance(action, str):
                out.line(s.dim(action))
            elif action is not None:
                act(action)

    with patch_stdout(raw=True):
        return await _serve(client, done, render(), read())


async def attach(client: LiveClient, watch: bool, plain: bool) -> int:
    return await (run_plain(client, watch) if plain else run_tui(client, watch))
