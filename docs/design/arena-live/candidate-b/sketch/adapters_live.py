"""One live adapter per vendor: aidlc/runner/live_adapters.py. The only code that knows a vendor's ACP dialect.

An adapter turns the vendor's agent into an AIDLC-profile ACP agent: canonical `mode` option, `_session/steering`,
tool names in `_meta.aidlc.tool`, and errors classified into TurnOutcome and Blocker by the existing SIGNALS table.
Most of it is the Dialect data in contracts_live.LIVE. Code exists only where data cannot say it.

Env rules are today's CliAdapter rules, kept: a minimal base env plus the adapter's own vars plus the seat's ENV
artifacts, never os.environ, so the grant stays in the runner. Gateway-mode prepare() still waits for llm-gateway.

Gaps, stated where they live (the capability matrix in DESIGN.md repeats them):
  Claude (gateway)       none that matter. Steering is v1-only in the adapter, so we pin CLAUDE_AGENT_ACP_PROTOCOL=v1.
  Claude (subscription)  ours: the translator must build ACP diffs from Edit/Write tool inputs and has no plan/todo
                         mapping beyond TodoWrite. Verify the CLI's control protocol in Phase D (it is what the Agent
                         SDK itself speaks to the CLI, but we read it from the SDK, not from documentation).
  Codex                  plan is a second option (collaboration_mode, wrongly un-prefixed category); no `ask` mode
                         beyond workspace-write's own approvals; queueing is ours (the gateway), not the vendor's.
  Copilot                via our Node agent over @github/copilot-sdk: no plan mode; usage from assistant.usage only.
                         `copilot --acp` is not used: it auto-approves (#4537).
  Kiro                   experimental: `_session/steer` renamed; permission options in `_meta.kiro.consent`; no
                         model list we have seen; usage only through `_kiro/account/getUsage`, polled after a turn.
  Stub                   complete by construction; it exists to prove the loop.
"""
from __future__ import annotations

from aidlc.runner.adapters import TurnContext, TurnOutcome

from .contracts_live import CanonicalMode, Frame, Json, LiveCaps, LiveProfile


class AgentRpcError(Exception):
    def __init__(self, code: int, message: str, data: Json | None = None) -> None:
        super().__init__(message)
        self.code, self.data = code, data


class LiveAdapter:
    """One instance per attempt (the child lives for the attempt; today's CliAdapter lived for one turn)."""

    profile: LiveProfile

    def __init__(self, ctx: TurnContext) -> None:
        self.ctx = ctx  # TurnContext minus the turn: inp, workspace, home, grant, gateway_url, seat_env, proxy

    async def prepare(self) -> None:
        """As CliAdapter.prepare: wait for the gateway in gateway mode; Kiro fetches its key here."""
        raise NotImplementedError

    def argv(self) -> list[str]:
        raise NotImplementedError  # self.profile.command[auth] plus per-vendor flags

    def env(self) -> dict[str, str]:
        raise NotImplementedError  # CliAdapter.env rules, plus the adapter's own vars

    def new_session_meta(self, interactive: bool) -> Json:
        """`_meta` for session/new: batch asks for the vendor's bypass mode here, so batch keeps asking nothing."""
        raise NotImplementedError

    def caps(self, init: Json, new_session: Json) -> LiveCaps:
        """Read agentCapabilities, configOptions and the vendor's _meta (steering.supported, extensionMethods)."""
        raise NotImplementedError

    def up(self, method: str, params: Json) -> list[tuple[str, Frame]]:
        """Vendor -> profile. Rename steering updates, rewrite the vendor's mode options into the canonical `mode`
        option, put the tool name in _meta.aidlc.tool, drop vendor-only noise. Default: unchanged."""
        return [(method, params)]

    def down(self, method: str, params: Json) -> list[tuple[str, Frame]]:
        """Profile -> vendor. Canonical mode -> the vendor's set_config_option calls (or set_mode); steering ->
        the vendor's method; an answer's _meta.aidlc.reason -> the vendor's field if it has one."""
        return [(method, params)]

    def set_mode(self, mode: CanonicalMode) -> list[tuple[str, Frame]]:
        raise NotImplementedError

    def outcome(self, stop_reason: str | None, error: AgentRpcError | None, stderr_tail: str) -> TurnOutcome:
        """end_turn -> succeeded, cancelled -> interrupted, max_turn_requests/max_tokens -> capped, refusal ->
        agent_failed; a JSON-RPC error -> infra or agent_failed by the vendor's words (CLAUDE_UNREACHABLE,
        CODEX_INFRA, ...), then CliAdapter.blocker's SIGNALS classification on a subscription."""
        raise NotImplementedError


class ClaudeAcp(LiveAdapter):
    """claude-agent-acp 0.95 (Agent SDK underneath), gateway mode. Env: ANTHROPIC_BASE_URL, ANTHROPIC_AUTH_TOKEN
    (the grant, as today), IS_SANDBOX=1, CLAUDE_AGENT_ACP_PROTOCOL=v1. Batch: _meta.claudeCode.options
    {permissionMode: bypassPermissions, maxTurns, maxBudgetUsd}. The claude-ai-login auth method is hidden.
    AskUserQuestion arrives as elicitation/create because we advertise elicitation.form."""


class ClaudeStreamJson(LiveAdapter):
    """Claude on a subscription. In process: the runner spawns `claude -p --input-format stream-json --output-format
    stream-json --verbose --include-partial-messages --permission-prompt-tool stdio` (no --bare, the owner's login)
    and translates both ways. stream_event deltas -> agent_message_chunk / agent_thought_chunk; assistant tool_use ->
    tool_call (Edit/Write inputs -> ACP diff content); user tool_result -> tool_call_update; control_request
    can_use_tool -> session/request_permission (options allow_once, allow_always, reject_once); result -> the prompt's
    stopReason. Cancel -> control_request interrupt. Mode and model -> control_request set_permission_mode / set_model.
    Steering -> a user message written to stdin while the turn runs (the CLI queues it into the running turn)."""

    def translate_out(self, line: Json) -> list[tuple[str, Frame]]:
        raise NotImplementedError

    def translate_in(self, method: str, params: Json) -> list[Json]:
        raise NotImplementedError


class CodexAcp(LiveAdapter):
    """codex-acp 2.2 over `codex app-server`. Gateway mode: the custom provider through config (CODEX_HOME/config.toml,
    written in prepare, as today's -c flags). Subscription: cli_auth_credentials_store="file". Plan = the
    collaboration_mode option; ask = workspace-write; auto = agent; batch = agent-full-access. Steering via
    _session/steering -> turn/steer. The adapter's bundled codex must equal the image's codex (one binary)."""


class CopilotSdkAcp(LiveAdapter):
    """Our Node ACP agent (copilot_acp.ts) over @github/copilot-sdk, which drives the installed copilot runtime.
    Gateway mode keeps BYOK offline env (COPILOT_PROVIDER_*). Permission via onPermissionRequest, steering via
    send({mode: "immediate"}), queue is the gateway's, cancel via abort(), model via setModel(). No plan mode."""


class KiroAcp(LiveAdapter):
    """`kiro-cli acp` (V3). KIRO_API_KEY from the gateway (company) or the seat (subscription), HTTPS_PROXY as today.
    Dialect: _session/steer and its steering_queued/injected/cleared updates -> _session/steering and an applied ack
    on `steering_injected`; `_meta.kiro.consent` options -> standard options. Batch: --trust-all-tools if `acp`
    accepts it, else the agent config's allowed tools [unverified]."""


class StubAcp(LiveAdapter):
    """python -m aidlc.runner.stub_acp. Markers in the prompt pick the behaviour (stub_acp.MARKERS)."""
