// aidlc-copilot-acp: an ACP agent over @github/copilot-sdk, shipped in the sandbox image (bin on PATH).
// Why it exists: `copilot --acp` 1.0.103 auto-approves tool calls (#4537), has no steering (#5198), no model
// option (#4880) and kills sub-agents on prompt (#4555). The SDK has onPermissionRequest, send({mode}), abort(),
// setModel(). When GitHub fixes --acp, this file is deleted and LIVE[copilot] points at `copilot --acp`.
// Cost: @github/copilot-sdk + @agentclientprotocol/sdk, a few MB; Node and the copilot runtime are already in the image.
// Sketch only: names follow the SDK READMEs read for grounding; bodies throw.

import { agent, methods, ndJsonStream } from "@agentclientprotocol/sdk";
import type * as acp from "@agentclientprotocol/sdk";
import { CopilotClient } from "@github/copilot-sdk"; // forStdio() spawns the installed copilot runtime

type Canonical = "ask" | "auto"; // no plan mode: the SDK exposes none we can map honestly

interface Live {
  session: unknown; // the SDK session
  mode: Canonical;
  running: AbortController | null;
  pendingPermission: Map<string, (granted: boolean) => void>;
}

const live: Live = { session: null, mode: "ask", running: null, pendingPermission: new Map() };

const app = agent({ name: "aidlc-copilot-acp" })
  .onRequest(methods.agent.initialize, async (_p: acp.InitializeRequest): Promise<acp.InitializeResponse> => {
    // agentCapabilities: loadSession true (resumeSession), _meta.steering.supported true; no auth methods
    throw new Error("not implemented");
  })
  .onRequest(methods.agent.session.new, async (_p: acp.NewSessionRequest): Promise<acp.NewSessionResponse> => {
    // CopilotClient.forStdio(); createSession({ workingDirectory, model, onPermissionRequest });
    // onPermissionRequest(req) -> live.mode === "auto" ? allow : ctx.request(session/request_permission, ...)
    // _meta.aidlc.batch -> mode "auto" (today's --allow-all)
    // configOptions: mode [ask, auto], model [from the SDK's model list]
    throw new Error("not implemented");
  })
  .onRequest(methods.agent.session.prompt, async (_p: acp.PromptRequest): Promise<acp.PromptResponse> => {
    // session.send({ prompt, mode: "enqueue" }); map typed session events to session/update:
    //   assistant.message_delta -> agent_message_chunk; tool.execution_start -> tool_call;
    //   tool.execution_complete -> tool_call_update; assistant.usage -> usage_update
    // resolve with stopReason end_turn on idle, cancelled after abort()
    throw new Error("not implemented");
  })
  .onNotification(methods.agent.session.cancel, async (_p: acp.CancelNotification) => {
    // live.running?.abort(); answer every pending permission with "cancelled"
    throw new Error("not implemented");
  })
  .onRequest(methods.agent.session.setConfigOption, async (_p: acp.SetSessionConfigOptionRequest) => {
    // mode -> live.mode; model -> session.setModel(value)
    throw new Error("not implemented");
  });
// `_session/steering` -> session.send({ prompt, mode: "immediate" }), registered as an extension method.

app.connect(ndJsonStream(/* stdout */ undefined as never, /* stdin */ undefined as never));
