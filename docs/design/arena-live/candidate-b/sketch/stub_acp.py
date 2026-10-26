"""The stub as an ACP agent over stdio: aidlc/runner/stub_acp.py. Deterministic, keyless, Python only.

It replaces stub_cli for live sessions and keeps its markers, so the existing e2e cases still pass. In gateway mode
it makes one canned gateway call per turn, as today. New markers prove the live loop on kind with no LLM key:

  [stub:stream]    10 agent_message_chunk of one messageId, 20 ms apart, then end_turn   (first-token latency)
  [stub:think]     agent_thought_chunk before the text
  [stub:ask]       a tool_call (kind edit, diff content for src/<slug>_t<n>.py) and session/request_permission with
                   allow_once / allow_always / reject_once; writes the file only on allow; end_turn either way
  [stub:ask2]      two requests in one turn (proves ordering and re-issue on reconnect)
  [stub:question]  elicitation/create with a one-field form; echoes the answer as text
  [stub:slow]      a chunk every 200 ms for 120 s; honours session/cancel at the next chunk -> stopReason cancelled
  [stub:stuck]     ignores session/cancel (proves the respawn ladder and agent.restarted)
  [stub:steer]     runs 5 s and echoes any _session/steering text it receives into the turn
  [stub:secret]    streams a known redaction value split across two chunks (proves StreamRedactor)
  [stub:fsread]    calls fs/read_text_file on the client (proves the runner answers -32601 and nothing leaves)
  [stub:fail] [stub:hang] [stub:infra] [stub:limit] [stub:401] [stub:rotate]   as today

Config options: `mode` (plan, ask, auto) and `model` (stub-a, stub-b), each echoed by config_option_update.
In plan mode it never writes; in auto mode [stub:ask] writes without asking. Capabilities: loadSession true (it
replays its own turns from a file under HOME, so the respawn ladder's native load is testable), steering true.
"""
from __future__ import annotations

from .contracts_live import Json

MARKERS = ("stream", "think", "ask", "ask2", "question", "slow", "stuck", "steer", "secret", "fsread",
           "fail", "hang", "infra", "limit", "401", "rotate")


async def serve_stdio(subscription: bool) -> int:
    """ACP agent loop: initialize, session/new, session/load, session/prompt, session/cancel, session/close,
    session/set_config_option, _session/steering. One JSON object per line on stdout."""
    raise NotImplementedError


async def run_prompt(session: Json, prompt: list[Json]) -> str:
    """Pick the marker from the prompt text and play its script. Returns the stopReason."""
    raise NotImplementedError
