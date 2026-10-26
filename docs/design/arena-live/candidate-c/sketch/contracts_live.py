"""Additions to src/aidlc/contracts.py for live sessions (candidate C).

The pod owns the live session. The control plane owns durable intent. This module holds the data both sides
read: the session port, the relay token the pod checks, the mode a session runs in, the per-vendor live
capability table, the new directive, and the new coarse event types that still go through ingest.

Rule of thumb that decides every placement below:
  anything that must outlive the pod goes through dispatch-api into Postgres (turns, close, cancel, config);
  anything that only makes sense while this pod lives goes over the live channel (answers, interrupt, steer).
"""
from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from enum import StrEnum
from types import MappingProxyType
from typing import Final, Literal

from pydantic import BaseModel, ConfigDict, Field

# Real code imports these from aidlc.contracts; the sketch redeclares the one it needs.
class AgentKind(StrEnum):
    STUB = "stub"
    CLAUDE_CODE = "claude_code"
    COPILOT = "copilot"
    CODEX = "codex"
    KIRO = "kiro"


# --------------------------------------------------------------------------- where the session lives

SESSION_PORT: Final = 47321
"""The runner's session server. Bound to 127.0.0.1 only, so the pod IP never exposes it, and NetworkPolicy
admits only execd (44772) anyway. dispatch-attach reaches it as execd /proxy/47321 through the OpenSandbox
server proxy. The port is a constant on both sides, never a request parameter: execd would proxy any loopback
port, including whatever dev server the agent binds."""

SESSION_PATH: Final = "/session"  # WebSocket
UI_PATH: Final = "/ui/"  # static pod UI, read-only image files, no auth (public bundle)
UI_DIR: Final = "/opt/aidlc/ui"  # in the image; the pod's root filesystem is read-only
RELAY_VERIFY_FILE: Final = "/etc/aidlc/relay/relay-verify.pem"  # ConfigMap mounted by every Pool, like broker-ca


class Role(StrEnum):
    DRIVE = "drive"  # may answer, interrupt, steer. Holds the session lease
    WATCH = "watch"  # read only


class RelayToken(BaseModel):
    """Signed by dispatch-attach (Ed25519, key `relay-signing`, held by attach alone), verified by the runner with
    the public key mounted into the pool. It is the session server's only credential check.

    Why it exists: the OpenSandbox server proxy does not authenticate in our single-tenant deploy, execd does
    not either, and the agent's own tool processes share the pod's loopback and uid. A token the agent cannot
    mint is what stops a tool call from opening 127.0.0.1:47321 and answering its own permission prompt.
    The runner holds only the public key, so reading the runner's memory or env gains nothing."""

    model_config = ConfigDict(frozen=True)
    task_id: str
    attempt_no: int
    sandbox_id: str  # the runner compares with its own grant's sandbox_id
    actor: str  # the verified person; every answer and steer is attributed to it in the live log and events
    role: Role
    epoch: int  # session lease epoch (a global sequence). DRIVE frames with a lower epoch than seen are refused
    nonce: str  # single use: the runner keeps nonces until exp
    exp: int  # unix seconds; 30 s after minting. It authenticates the handshake, not the connection's life


# --------------------------------------------------------------------------- session config (API-owned, durable)


class Mode(StrEnum):
    """What the agent may do without asking. Batch is always AUTO (TaskSpec validator)."""

    AUTO = "auto"  # never ask. The vendor's bypass mode where it has one; the runner answers allow otherwise
    ASK = "ask"  # ask before edits and commands; reads are the vendor's call
    PLAN = "plan"  # read-only planning; leaving it is a permission prompt (Claude ExitPlanMode)


class SessionConfig(BaseModel):
    """The desired mode and model. rev 0 comes from the TaskSpec; every PUT /config inserts rev n+1.
    It is desired state: the agent may leave PLAN itself after an approved plan, and the runner reports that
    as a session.config event, but it does not write it back (the API is this row's only writer)."""

    model_config = ConfigDict(frozen=True)
    rev: int = Field(0, ge=0)
    mode: Mode = Mode.AUTO
    model: str | None = None  # None = AgentSpec.resolved_model at rev 0, else unchanged


class Configure(BaseModel):
    """New directive. Handed out whenever the runner's applied rev (poll param `config`) is behind. Re-handed
    on mismatch like RunTurn, so a lost answer or a fresh attempt n+1 converges to the latest config."""

    kind: Literal["configure"] = "configure"
    config: SessionConfig


# Directive = Annotated[RunTurn | Interrupt | Configure | Close | Wait, Field(discriminator="kind")]


# --------------------------------------------------------------------------- live capabilities (data, per vendor)

ModeSupport = Literal["vendor", "runner", "no"]
"""vendor = the agent has the mode and the runner switches it (ACP set_mode or a config option).
runner = the agent lacks it, the runner implements it by answering every permission request itself.
no = not offered; PUT /config answers 422."""


@dataclass(frozen=True)
class LiveCaps:
    """What the UI may offer. Features branch on these flags, never on the agent's name. Each value is what the
    pinned adapter does today, from grounding/acp.md section 6, not what the protocol could express."""

    stream_text: bool
    stream_thought: bool
    tool_diffs: bool  # ACP tool_call `diff` content
    permission_prompts: bool  # the agent waits for our answer (false would make an approve button a lie)
    interrupt: bool
    steer: bool  # a message into the running turn; otherwise the client queues it as the next turn
    model_switch: bool
    modes: Mapping[Mode, ModeSupport]
    questions: bool  # ACP elicitation (AskUserQuestion, Codex requestUserInput)
    reload: bool  # session/load after the agent process restarts inside the same pod


_ALL_MODES = MappingProxyType({Mode.AUTO: "vendor", Mode.ASK: "vendor", Mode.PLAN: "vendor"})

LIVE_CAPS: Mapping[AgentKind, LiveCaps] = MappingProxyType({
    # Python ACP agent, deterministic. It must cover everything the e2e suite proves.
    AgentKind.STUB: LiveCaps(True, True, True, True, True, True, True, _ALL_MODES, True, True),
    # claude-agent-acp 0.95.x pinned to ACP v1 (steering is v1 only). Modes default/acceptEdits/plan/bypassPermissions.
    AgentKind.CLAUDE_CODE: LiveCaps(True, True, True, True, True, True, True, _ALL_MODES, True, True),
    # codex-acp 2.2.x over codex app-server. Plan is the `collaboration_mode` config option. ASK under gVisor is
    # unverified: Codex's own sandbox may not start there, so ASK runs with sandbox off and approvals on.
    AgentKind.CODEX: LiveCaps(True, True, True, True, True, True, True, _ALL_MODES, True, True),
    # Our Node shim over @github/copilot-sdk, which speaks ACP to the runner. Not `copilot --acp`: it auto-approves
    # (#4537). No plan mode in the SDK we can rely on; ASK and AUTO are the runner's own policy.
    AgentKind.COPILOT: LiveCaps(True, False, False, True, True, True, True,
                                MappingProxyType({Mode.AUTO: "runner", Mode.ASK: "runner", Mode.PLAN: "no"}),
                                True, True),
    # kiro-cli acp (V3). Experimental: its update shapes were never captured from a real run. Planning is a slash
    # command, not a mode, so PLAN is not offered.
    AgentKind.KIRO: LiveCaps(True, False, False, True, True, True, True,
                             MappingProxyType({Mode.AUTO: "runner", Mode.ASK: "vendor", Mode.PLAN: "no"}),
                             False, True),
})


# --------------------------------------------------------------------------- coarse events (still through ingest)

LiveEventType = Literal[
    # existing: runner.started, repo.cloned, turn.started, agent.message, agent.tool_use, agent.usage,
    #           verify.finished, turn.finished, runner.finished, runner.error
    "approval.requested",  # {item_id, tool_call_id, title, kind, deadline}
    "approval.resolved",  # {item_id, decision, by: actor | "policy:auto" | "policy:timeout" | "agent", reason}
    "user.steer",  # {item_id, by, chars}; the text itself is in agent-visible history, redacted like any event
    "session.config",  # {rev, mode, model, by: "directive" | "agent"}: what the agent actually runs with
]
"""Every coarse event carries the live item's `item_id`, so a client merging SSE (durable, coarse) with the live
stream (pod, fine) dedupes by id. agent.message now carries the whole final text of a message (clip 20 000),
agent.tool_use the final status and per-file diff stats. No delta is ever a Postgres row."""
