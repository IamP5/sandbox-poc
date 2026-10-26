"""Agent text as two lanes: ephemeral deltas and durable agent.text chunks, both in redacted characters.

A block is one run of text or thought, addressed as stream "m:<id>". Its text passes one StreamRedactor, and
both lanes cut pieces from that one redacted sequence, so a delta and the durable chunk covering the same
offsets hold the same characters.
"""
from __future__ import annotations

import asyncio
import re
import uuid
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Literal

from aidlc.contracts import AgentText, DeltaKind, EventType

from .events import MAX_TEXT
from .seat import CLAUDE_FIELD, CLAUDE_TOKEN, Redactor

CHUNK_WINDOW_S = 0.25
FIELD_KEYS = ('"claudeAiOauth"', '"accessToken"', '"refreshToken"')
# The tail of a text that could still grow into a CLAUDE_TOKEN or CLAUDE_FIELD match.
TOKEN_TAIL = re.compile(r"s(?:k(?:-(?:a(?:n(?:t(?:-[A-Za-z0-9_-]*)?)?)?)?)?)?\Z")
FIELD_TAIL = re.compile(r'"(?:claudeAiOauth|accessToken|refreshToken)"\s*(?::\s*(?:"(?:[^"\\]|\\.)*\\?|\{[^{}]*)?)?\Z')


def _open_prefix(text: str, word: str) -> int | None:
    """Where the longest suffix of `text` that is a proper prefix of `word` starts."""
    for i in range(max(0, len(text) - len(word) + 1), len(text)):
        if text[i] == word[0] and word.startswith(text[i:]):
            return i
    return None


class StreamRedactor:
    """Redactor.text over a stream that arrives in pieces. It holds back only the tail that could still become a
    secret: a proper prefix of a known value, or a Claude token or credential field still growing. It never cuts
    inside a match, so a secret split over two pieces is redacted whole, and the pieces it emits concatenate to
    what Redactor.text gives the whole text."""

    def __init__(self, redactor: Redactor) -> None:
        self._redactor = redactor
        self._held = ""
        self.offset = 0  # redacted characters emitted so far

    def push(self, text: str) -> tuple[int, str]:
        """(offset of the safe text, the safe text). The safe text may be empty."""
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
        starts = [_open_prefix(buf, w) for w in (*values, *FIELD_KEYS)]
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
    chunk: str = ""  # redacted text not yet in a durable chunk
    chunk_offset: int = 0
    text: list[str] = field(default_factory=list)  # the whole redacted block, for the turn's summary


Delta = Callable[[int, str, DeltaKind, int, str], None]  # (turn_no, stream, kind, offset, text)
Emit = Callable[[EventType, dict, int | None], None]


class TextStreams:
    """One open block at a time: a new one starts when the kind flips, the agent's messageId changes, or a tool
    call comes between chunks. Deltas go out as text arrives (the link coalesces them); a durable chunk covers
    everything since the previous one, every CHUNK_WINDOW_S and at block end."""

    def __init__(self, redactor: Redactor, emit: Emit, delta: Delta) -> None:
        self._redactor = redactor
        self._emit = emit
        self._delta = delta
        self._block: Block | None = None
        self._turn_no = 0
        self._timer: asyncio.TimerHandle | None = None
        self.last_text = ""  # the turn's last text block, redacted: the TurnReport summary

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
        """End the open block: its last durable chunk is final."""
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
        self._delta(self._turn_no, b.stream, b.kind, offset, text)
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
        # Each chunk stays under the event clip, so no chunk loses characters and offsets stay exact.
        while len(b.chunk) > MAX_TEXT or (b.chunk and not final):
            piece, b.chunk = b.chunk[:MAX_TEXT], b.chunk[MAX_TEXT:]
            self._emit(event, AgentText(stream=b.stream, offset=b.chunk_offset, text=piece).model_dump(), self._turn_no)
            b.chunk_offset += len(piece)
        if final:
            data = AgentText(stream=b.stream, offset=b.chunk_offset, text=b.chunk, final=True).model_dump()
            self._emit(event, data, self._turn_no)
            b.chunk_offset += len(b.chunk)
            b.chunk = ""
