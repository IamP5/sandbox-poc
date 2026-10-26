"""The stub as an ACP agent. Lands in src/aidlc/runner/stub_acp.py and replaces stub_cli.py's stream-json printer
(stub_cli's `login` subcommand stays). Python, deterministic, keyless: the e2e suite proves the live loop with it.

It speaks the same ACP v1 subset the real adapters do: initialize (agentCapabilities.loadSession, _meta.steering),
session/new, session/load (replays its transcript), session/prompt, session/cancel, session/set_mode,
session/set_config_option (model), _session/steering. It writes the same files as today, so verify passes.

Markers in the turn's instruction (the runner's prompt text carries them; history briefs strip them):
  (none)          stream a reply in ~20 chunks over stub_sleep_s, one gateway call in gateway mode as today,
                  then a tool call "Write src/<slug>_t<n>.py" (kind edit) with diff content, then end_turn
  [stub:ask]      before the write, session/request_permission with allow_once / allow_always / reject_once.
                  Allowed: write. Rejected: skip the write, say so, end_turn (the turn still succeeds; verify
                  fails if the test file is missing, which the e2e checks)
  [stub:question] elicitation/create with a one-field form; the answer is echoed into the reply
  [stub:slow]     stream 200 chunks over 60 s; honour session/cancel within one chunk (stopReason cancelled)
  [stub:fail] [stub:hang] [stub:infra] [stub:limit] [stub:401] [stub:rotate]   today's meanings, mapped:
                  fail -> prompt result is a JSON-RPC error the stub dialect classifies agent_failed; hang ->
                  never answers the prompt; infra -> error "gateway unreachable" -> infra; limit and 401 -> the
                  vendor wording signals.SIGNALS already classifies -> blocked
A steer during a turn is echoed into the stream ("steered: <text>") and appended to the file it writes, so the
e2e can see it in the commit. In plan mode it writes nothing and returns a plan update instead.
"""
from __future__ import annotations

import asyncio
from dataclasses import dataclass, field


@dataclass
class StubSession:
    session_id: str
    mode: str = "ask"
    model: str = "claude-sonnet-5-5"
    transcript: list[dict] = field(default_factory=list)  # replayed as session/update on session/load
    steers: list[str] = field(default_factory=list)
    cancel: asyncio.Event = field(default_factory=asyncio.Event)


class StubAgent:
    async def initialize(self, params: dict) -> dict:
        raise NotImplementedError

    async def new_session(self, params: dict) -> dict:
        raise NotImplementedError

    async def load_session(self, params: dict) -> dict:
        raise NotImplementedError

    async def prompt(self, params: dict) -> dict:
        raise NotImplementedError

    async def cancel(self, params: dict) -> None:
        raise NotImplementedError

    async def steering(self, params: dict) -> dict:
        raise NotImplementedError

    async def set_mode(self, params: dict) -> dict:
        raise NotImplementedError

    async def set_config_option(self, params: dict) -> dict:
        raise NotImplementedError


def main(argv: list[str]) -> int:
    """python -m aidlc.runner.stub_acp --slug S --sleep N --gateway-wait W [--subscription none|sealed --credential P]"""
    raise NotImplementedError
