from __future__ import annotations

import asyncio
import re
import uuid
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Literal

from aidlc.contracts import AgentText, DeltaKind, EventType

from .events import MAX_TEXT
from .seat import CLAUDE_FIELD, CLAUDE_FIELD_KEYS, CLAUDE_TOKEN, CLAUDE_TOKEN_PREFIX, Redactor

CHUNK_WINDOW_S = 0.25
FIELD_KEYS = tuple(f'"{key}"' for key in CLAUDE_FIELD_KEYS)
TOKEN_TAIL = re.compile(re.escape(CLAUDE_TOKEN_PREFIX) + r"[A-Za-z0-9_-]*\Z")
FIELD_TAIL = re.compile(r'"(?:' + "|".join(CLAUDE_FIELD_KEYS) + r')"\s*(?::\s*(?:"(?:[^"\\]|\\.)*\\?|\{[^{}]*)?)?\Z')


def _open_prefix(text: str, word: str) -> int | None:
    for i in range(max(0, len(text) - len(word) + 1), len(text)):
        if text[i] == word[0] and word.startswith(text[i:]):
            return i
    return None


class StreamRedactor:
    def __init__(self, redactor: Redactor) -> None:
        self._redactor = redactor
        self._held = ""
        self.offset = 0

    def push(self, text: str) -> tuple[int, str]:
        buf = self._held + text
        cut = self._safe_cut(buf)
        self._held = buf[cut:]
        return self._out(buf[:cut])

    def end(self) -> tuple[int, str]:
        buf, self._held = self._held, ""
        return self._out(buf)

    def _out(self, raw: str) -> tuple[int, str]:
        offset, text = self.offset, self._redactor.text(raw) if raw else ""
        self.offset += len(text)
        return offset, text

    def _safe_cut(self, buf: str) -> int:
        values = self._redactor.values
        starts = [_open_prefix(buf, w) for w in (*values, CLAUDE_TOKEN_PREFIX, *FIELD_KEYS)]
        starts += [m.start() for m in (TOKEN_TAIL.search(buf), FIELD_TAIL.search(buf)) if m is not None]
        cut = min((s for s in starts if s is not None), default=len(buf))
        spans = [(m.start(), m.end()) for p in (CLAUDE_TOKEN, CLAUDE_FIELD) for m in p.finditer(buf)]
        spans += [(m.start(), m.end()) for v in values for m in re.finditer(re.escape(v), buf)]
        moved = True
        while moved:
            moved = False
            for start, end in spans:
                if start < cut < end:
                    cut, moved = start, True
        return cut


@dataclass
class Block:
    stream: str
    kind: Literal["text", "thought"]
    message_id: str | None
    redact: StreamRedactor
    chunk: str = ""
    chunk_offset: int = 0
    text: list[str] = field(default_factory=list)


@dataclass(frozen=True)
class TextDelta:
    turn_no: int
    stream: str
    kind: DeltaKind
    offset: int
    text: str


Emit = Callable[[EventType, dict, int | None], None]


class TextStreams:
    def __init__(self, redactor: Redactor, emit: Emit, delta: Callable[[TextDelta], None]) -> None:
        self._redactor = redactor
        self._emit = emit
        self._delta = delta
        self._block: Block | None = None
        self._turn_no = 0
        self._timer: asyncio.TimerHandle | None = None
        self.last_text = ""

    def text(self, turn_no: int, kind: Literal["text", "thought"], text: str, message_id: str | None = None) -> None:
        b = self._block
        if b is None or b.kind != kind or (message_id is not None and b.message_id not in (None, message_id)):
            self.break_block()
            b = self._block = Block(f"m:{uuid.uuid4().hex[:16]}", kind, message_id, StreamRedactor(self._redactor))
            self._turn_no = turn_no
        self._take(b, *b.redact.push(text))
        if b.chunk and self._timer is None:
            self._timer = asyncio.get_running_loop().call_later(CHUNK_WINDOW_S, self._flush)

    def break_block(self) -> None:
        b, self._block = self._block, None
        if b is None:
            return
        self._take(b, *b.redact.end())
        self._chunk(b, final=True)
        if b.kind == "text":
            self.last_text = "".join(b.text)

    def start_turn(self) -> None:
        self.break_block()
        self.last_text = ""

    def _take(self, b: Block, offset: int, text: str) -> None:
        if not text:
            return
        self._delta(TextDelta(self._turn_no, b.stream, b.kind, offset, text))
        b.chunk += text
        b.text.append(text)

    def _flush(self) -> None:
        self._timer = None
        if self._block is not None:
            self._chunk(self._block, final=False)

    def _chunk(self, b: Block, final: bool) -> None:
        if self._timer is not None and final:
            self._timer.cancel()
            self._timer = None
        event: EventType = "agent.text" if b.kind == "text" else "agent.thought"
        while len(b.chunk) > MAX_TEXT or (b.chunk and not final):
            piece, b.chunk = b.chunk[:MAX_TEXT], b.chunk[MAX_TEXT:]
            self._emit(event, AgentText(stream=b.stream, offset=b.chunk_offset, text=piece).model_dump(), self._turn_no)
            b.chunk_offset += len(piece)
        if final:
            data = AgentText(stream=b.stream, offset=b.chunk_offset, text=b.chunk, final=True).model_dump()
            self._emit(event, data, self._turn_no)
            b.chunk_offset += len(b.chunk)
            b.chunk = ""
