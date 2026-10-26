// aidlc-copilot-acp: an ACP agent over stdio, built on @github/copilot-sdk 1.0.x. Ships in the sandbox image.
//
// Why ours: `copilot --acp` (1.0.103) auto-approves tool calls again (#4537), has no steering (#5198), and no model
// option (#4880). The SDK has onPermissionRequest, send({mode: "immediate"}), abort() and setModel(). Writing a
// ~300-line ACP face on it keeps the runner on one protocol and keeps Copilot's quirks in this file.
//
// Mapping (ACP <- -> Copilot SDK):
//   initialize                -> agentCapabilities {loadSession: true, _meta: {steering: {supported: true}}}
//   session/new {cwd}         -> client.createSession({workingDirectory: cwd, model, onPermissionRequest, ...})
//   session/load {sessionId}  -> client.resumeSession(sessionId)
//   session/prompt            -> session.send({prompt, mode: "enqueue"}); resolve on the idle event with
//                                stopReason end_turn, or cancelled after abort()
//   _session/steering {text}  -> session.send({prompt: text, mode: "immediate"})
//   session/cancel            -> session.abort()   (caveat: may also cancel background sub-agents, as #4555 does)
//   session/set_config_option {configId: "model"} -> session.setModel(value)
//   assistant.message_delta   -> session/update agent_message_chunk
//   tool.execution_start|complete -> session/update tool_call / tool_call_update (no diff content: the SDK event
//                                has no before/after text, so LiveCaps.tool_diffs is false; the runner's git
//                                snapshot still shows the turn's diff)
//   onPermissionRequest(req)  -> session/request_permission; the runner's answer decides; options allow_once,
//                                allow_always (remembered here, per tool kind, for this session), reject_once
//   onUserInputRequest(req)   -> elicitation/create (form)
// Env and auth are the runner's (BYOK anthropic to llm-gateway with COPILOT_OFFLINE=true, or COPILOT_GITHUB_TOKEN on a
// subscription), passed through to the SDK's runtime, which runs the installed `copilot` binary.

export interface ShimConfig {
  cwd: string;
  model?: string;
  copilotPath: string; // the image's copilot binary, so the SDK does not fetch its own
}

export async function serveStdio(cfg: ShimConfig): Promise<void> {
  throw new Error("not implemented");
}
