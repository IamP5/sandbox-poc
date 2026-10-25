"""llm-gateway changes (candidate A). Still the only process holding provider keys; now also vendor keys.

Routes (grant auth, as today):
  POST /v1/messages, /v1/messages/count_tokens   Anthropic upstream. Claude Code, Copilot (BYOK anthropic), stub.
  POST /v1/responses                             NEW. OpenAI Responses upstream (OPENAI_API_KEY). Codex.
                                                 Without the key: canned Responses stream (unit-tested only).
  GET  /v1/vendor-credentials/{agent}            NEW. Returns {"key": ...} iff grant.vendor_key and grant.agent == agent
                                                 and the gateway holds that vendor key (KIRO_API_KEY). Logged with
                                                 task/attempt. The one place a real credential leaves the control plane.
  GET  /healthz                                  GatewayHealth {ok, upstreams{wire: bool}, vendor_keys{agent: bool}}

Grant scoping added: a route whose wire differs from AGENTS[grant.agent].wire answers 403, so a Codex grant
cannot spend Anthropic budget through a hand-crafted call and vice versa.
"""
from __future__ import annotations

from aidlc.contracts import AGENTS, AgentKind, AttemptGrant, Wire


def route_allowed(grant: AttemptGrant, wire: Wire) -> bool:
    """Pure. Stub may use ANTHROPIC_MESSAGES. Others: AGENTS[grant.agent].wire == wire."""
    raise NotImplementedError


def vendor_key_allowed(grant: AttemptGrant, agent: AgentKind, have_key: bool) -> bool:
    """Pure. grant.vendor_key and grant.agent == agent and AGENTS[agent].credential is VENDOR_KEY and have_key."""
    raise NotImplementedError
