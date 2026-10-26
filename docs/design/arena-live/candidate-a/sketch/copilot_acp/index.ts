// aidlc-copilot-acp: an ACP v1 agent over @github/copilot-sdk, so Copilot joins the runner's one protocol.
// Lands in deploy/images/copilot-acp/ and is installed into the agent image at /opt/aidlc/copilot-acp.
//
// Why ours and not `copilot --acp`: on 1.0.103 the native ACP server auto-approves tool calls (#4537, a
// regression since 1.0.81), has no steering (#5198), and exposes no model option (#4880). The SDK has all three:
// onPermissionRequest, send({mode: "immediate"}), setModel(). The shim is a translator with no policy of its own:
// it forwards every permission request to the runner, whose PermissionBroker applies the mode.
//
// Cost: ~400 lines, @agentclientprotocol/sdk (v1 entrypoint) and @github/copilot-sdk pinned. It drives the
// `copilot` binary already in the image through the SDK's stdio transport, with today's BYOK env (gateway mode)
// or COPILOT_GITHUB_TOKEN (subscription). Open: the SDK runtime must honour the same COPILOT_PROVIDER_* env as
// the CLI; an e2e against the keyless gateway proves it before Copilot goes live.

import type { Agent, AgentSideConnection } from "@agentclientprotocol/sdk";
import type { CopilotClient, CopilotSession } from "@github/copilot-sdk";

type Mode = "ask" | "auto";

interface ShimSession {
  acpSessionId: string;
  copilot: CopilotSession;
  mode: Mode;
  running: AbortController | null; // the in-flight prompt, for session/cancel
}

export class CopilotAcpAgent implements Partial<Agent> {
  constructor(private conn: AgentSideConnection, private client: CopilotClient) {}

  // initialize: protocolVersion 1, agentCapabilities {loadSession: false}, _meta.steering.supported = true.
  async initialize(_params: unknown): Promise<unknown> {
    throw new Error("not implemented");
  }

  // session/new: client.createSession({workingDirectory: cwd, model}); return modes ask|auto and a "model"
  // config option listing the models the runtime reports.
  async newSession(_params: unknown): Promise<unknown> {
    throw new Error("not implemented");
  }

  // session/prompt: session.send({prompt, mode: "enqueue"}), then map events until session idle:
  //   assistant.message_delta -> agent_message_chunk; assistant.reasoning_delta -> agent_thought_chunk
  //   tool.execution_start -> tool_call (status in_progress); tool.execution_complete -> tool_call_update
  //   assistant.usage -> usage_update; session.error -> JSON-RPC error with the vendor's words (for SIGNALS)
  // Resolves {stopReason: "end_turn"}, or "cancelled" after session/cancel.
  async prompt(_params: unknown): Promise<unknown> {
    throw new Error("not implemented");
  }

  // session/cancel: session.abort(). The SDK path does not hit #4555 (that is the ACP server's prompt handler).
  async cancel(_params: unknown): Promise<void> {
    throw new Error("not implemented");
  }

  // _session/steering: session.send({prompt, mode: "immediate"}); false when nothing runs.
  async extMethod(_method: string, _params: unknown): Promise<unknown> {
    throw new Error("not implemented");
  }

  // session/set_mode: "auto" makes onPermissionRequest approve locally; "ask" forwards every request.
  async setSessionMode(_params: unknown): Promise<unknown> {
    throw new Error("not implemented");
  }

  // session/set_config_option {configId: "model"}: session.setModel(value).
  async setSessionConfigOption(_params: unknown): Promise<unknown> {
    throw new Error("not implemented");
  }
}

// onPermissionRequest(req) -> conn.requestPermission({sessionId, toolCall: {toolCallId, title, kind}, options:
// [allow_once, allow_always, reject_once]}) -> the SDK's approve / approve-for-session / deny.
// onUserInputRequest(req) -> conn.elicitation (form) when the runner advertised elicitation.form.
export function main(): void {
  throw new Error("not implemented");
}

export type { Mode, ShimSession };
