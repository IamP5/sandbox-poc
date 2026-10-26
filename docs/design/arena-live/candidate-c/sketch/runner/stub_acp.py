"""A deterministic ACP agent for kind. New module: src/aidlc/runner/stub_acp.py. Python, no keys.

It replaces stub_cli as the stub's agent and reuses stub_cli's helpers (the gateway call, the deterministic files,
the subscription credential file and its 401/limit/rotate behaviours), so every existing marker keeps its meaning.
`aidlc-stub-login` stays in stub_cli.

Every prompt streams its reply as agent_message_chunk notifications (one word per 20 ms) and one thought chunk,
emits a tool_call `edit` with `diff` content for the file it writes, and ends with stopReason end_turn.

Markers (in the instruction, read by the stub itself because ACP has no per-turn argv):
  existing  [stub:fail] [stub:hang] [stub:infra] [stub:limit] [stub:401] [stub:rotate]
  [stub:ask]    before the write, session/request_permission for the edit (options allow_once, allow_always,
                reject_once). Rejected: no file, reply "denied", end_turn. Proves the prompt and the answer.
  [stub:slow]   stream 1 chunk per 100 ms for stub_sleep_s seconds. session/cancel stops it within one chunk with
                stopReason cancelled. Proves interrupt latency.
  [stub:plan]   in mode plan, ask to leave plan mode (an ExitPlanMode-style request with the plan as content).
Always on: _session/steering appends "Steered: <text>" to the stream and to the file it writes, so the e2e suite
can see a steer land inside the same turn and the same commit. session/set_mode accepts auto | ask | plan;
in auto it never asks. session/load replays the transcript it keeps in memory (caps.reload).
"""
from __future__ import annotations


async def serve_stdio() -> int:
    """The ACP agent side: initialize, session/new|load|prompt|cancel|set_mode|set_config_option, _session/steering."""
    raise NotImplementedError


def main() -> int:
    raise NotImplementedError
