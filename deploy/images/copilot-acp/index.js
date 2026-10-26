#!/usr/bin/env node
// aidlc-copilot-acp: an ACP v1 agent over @github/copilot-sdk, with the runner as its one client.
// `copilot --acp` approves tool calls itself (github/copilot-cli#4537). Here, in ask, every permission the Copilot
// runtime asks becomes a session/request_permission, so the runner's broker decides it; in auto the shim approves it
// once, as the other vendors' native auto modes do.
import { Readable, Writable } from "node:stream";
import * as acp from "@agentclientprotocol/sdk";
import { CopilotClient } from "@github/copilot-sdk";

const STEER = "_session/steering";
const MODES = ["auto", "ask"];
const env = process.env;

const TOOL_KINDS = {
  bash: "execute", shell: "execute", powershell: "execute", write_bash: "execute",
  view: "read", read: "read", read_file: "read", ls: "read",
  edit: "edit", create: "edit", str_replace: "edit", apply_patch: "edit", write: "edit",
  grep: "search", glob: "search", rg: "search",
  web_fetch: "fetch", fetch: "fetch",
  think: "think", report_intent: "think",
};

function compact(obj) {
  return Object.fromEntries(Object.entries(obj).filter(([, v]) => v !== undefined && v !== ""));
}

// BYOK from the same COPILOT_PROVIDER_* env the CLI reads, so the batch adapter and this agent configure alike.
function providerFromEnv() {
  if (!env.COPILOT_PROVIDER_BASE_URL) return undefined;
  return compact({
    type: env.COPILOT_PROVIDER_TYPE, baseUrl: env.COPILOT_PROVIDER_BASE_URL,
    bearerToken: env.COPILOT_PROVIDER_BEARER_TOKEN, apiKey: env.COPILOT_PROVIDER_API_KEY,
    wireApi: env.COPILOT_PROVIDER_WIRE_API,
  });
}

function describe(req) {
  switch (req.kind) {
    case "shell": return { kind: "execute", title: req.fullCommandText || "shell", rawInput: { command: req.fullCommandText } };
    case "write": return { kind: "edit", title: `Write ${req.fileName}`, rawInput: { path: req.fileName } };
    case "read": return { kind: "read", title: `Read ${req.path}`, rawInput: { path: req.path } };
    case "url": return { kind: "fetch", title: `Fetch ${req.url}`, rawInput: { url: req.url } };
    case "mcp": return { kind: req.readOnly ? "read" : "other", title: `${req.serverName}.${req.toolName}`, rawInput: req.args };
    default: return { kind: "other", title: req.kind };
  }
}

class Turn {
  constructor() {
    this.cancelled = false;
    this.error = null;
    this.streamed = new Set();  // message ids that arrived as deltas, so the whole message is not sent again
    this.done = new Promise((resolve) => { this.end = resolve; });
  }
}

class Session {
  constructor(id, conn) {
    this.id = id;
    this.conn = conn;
    this.sdk = null;
    this.mode = "ask";
    this.turn = null;
    this.context = {};  // the latest session.usage_info
  }

  update(update) {
    this.conn.sessionUpdate({ sessionId: this.id, update }).catch(() => {});
  }

  // Never "approve-for-session": the runtime would stop asking for that action class, and a later switch to ask could
  // not take it back. An allow always is the runner's own rule, which it applies to every request it is asked.
  async permission(req) {
    if (this.mode === "auto") return { kind: "approve-once" };
    const { kind, title, rawInput } = describe(req);
    const options = [{ optionId: "allow_once", name: "Allow", kind: "allow_once" },
      { optionId: "reject_once", name: "Reject", kind: "reject_once" }];
    const toolCall = compact({ toolCallId: req.toolCallId || `perm-${Date.now()}`, title, kind, status: "pending", rawInput });
    let res;
    try {
      res = await this.conn.requestPermission({ sessionId: this.id, toolCall, options });
    } catch {
      return { kind: "user-not-available" };
    }
    const outcome = res?.outcome;
    if (outcome?.outcome !== "selected") return { kind: "user-not-available" };
    if (outcome.optionId === "allow_once") return { kind: "approve-once", approvedInteractively: true };
    return compact({ kind: "reject", feedback: res?._meta?.aidlc?.reason });
  }

  // The turn ends on idle, on an error, and when the runtime goes away; otherwise its prompt would never answer.
  endTurn(error) {
    const turn = this.turn;
    if (!turn) return;
    if (error && !turn.error) turn.error = error;
    turn.end();
  }

  onEvent(e) {
    const d = e.data || {};
    const turn = this.turn;
    if (e.agentId && (e.type === "session.error" || e.type === "session.idle")) return;  // a subagent's, not the turn's
    switch (e.type) {
      case "assistant.message_delta":
        if (d.parentToolCallId || !d.deltaContent) return;
        turn?.streamed.add(d.messageId);
        return this.update({ sessionUpdate: "agent_message_chunk", messageId: d.messageId,
          content: { type: "text", text: d.deltaContent } });
      case "assistant.message":
        if (d.parentToolCallId || !d.content || turn?.streamed.has(d.messageId)) return;
        return this.update({ sessionUpdate: "agent_message_chunk", messageId: d.messageId,
          content: { type: "text", text: d.content } });
      case "assistant.reasoning_delta":
        if (!d.deltaContent) return;
        return this.update({ sessionUpdate: "agent_thought_chunk", content: { type: "text", text: d.deltaContent } });
      case "tool.execution_start":
        if (d.parentToolCallId) return;
        return this.update(compact({ sessionUpdate: "tool_call", toolCallId: d.toolCallId,
          title: d.toolTitle || d.toolName, kind: TOOL_KINDS[d.toolName] || "other", status: "in_progress",
          rawInput: d.arguments && typeof d.arguments === "object" ? d.arguments : undefined }));
      case "tool.execution_complete": {
        if (d.parentToolCallId) return;
        const text = d.success ? d.result?.content : d.error?.message;
        return this.update(compact({ sessionUpdate: "tool_call_update", toolCallId: d.toolCallId,
          status: d.success ? "completed" : "failed",
          content: typeof text === "string" && text ? [{ type: "content", content: { type: "text", text } }] : undefined }));
      }
      case "session.usage_info":
        this.context = d;
        return;
      case "assistant.usage":
        return this.update({ sessionUpdate: "usage_update", used: this.context.currentTokens ?? 0,
          size: this.context.tokenLimit ?? 0,
          _meta: { copilot: compact({ model: d.model, inputTokens: d.inputTokens, outputTokens: d.outputTokens,
            cacheReadTokens: d.cacheReadTokens, cost: d.cost }) } });
      case "session.error":
        return this.endTurn(d);
      case "session.idle":
        return this.endTurn();
      default:
    }
  }
}

class CopilotAcpAgent {
  constructor(conn) {
    this.conn = conn;
    this.client = null;
    this.sessions = new Map();
  }

  async runtime(cwd) {
    if (!this.client) {
      this.client = new CopilotClient(compact({ workingDirectory: cwd, baseDirectory: env.COPILOT_HOME, logLevel: "error" }));
      await this.client.start();
    }
    return this.client;
  }

  session(id) {
    const s = this.sessions.get(id);
    if (!s) throw acp.RequestError.invalidParams(undefined, `unknown session ${id}`);
    return s;
  }

  async initialize() {
    return {
      protocolVersion: acp.PROTOCOL_VERSION,
      agentCapabilities: { loadSession: false, promptCapabilities: { image: false, audio: false, embeddedContext: false } },
      authMethods: [],
      agentInfo: { name: "aidlc-copilot-acp", version: "1.0.0" },
      _meta: { steering: { supported: true } },
    };
  }

  async authenticate() {
    return {};
  }

  async newSession({ cwd }) {
    const client = await this.runtime(cwd);
    let session;
    const sdk = await client.createSession(compact({
      model: env.COPILOT_MODEL, provider: providerFromEnv(), workingDirectory: cwd, streaming: true,
      onPermissionRequest: (req) => session.permission(req),
    }));
    session = new Session(sdk.sessionId, this.conn);
    session.sdk = sdk;
    sdk.on((e) => session.onEvent(e));
    sdk._setOnDisconnected?.(() => this.runtimeGone("the copilot runtime disconnected"));
    this.sessions.set(session.id, session);
    return {
      sessionId: session.id,
      modes: { currentModeId: session.mode, availableModes: [{ id: "auto", name: "Auto" }, { id: "ask", name: "Ask" }] },
    };
  }

  async setSessionMode({ sessionId, modeId }) {
    const s = this.session(sessionId);
    if (!MODES.includes(modeId)) throw acp.RequestError.invalidParams(undefined, `unknown mode ${modeId}`);
    s.mode = modeId;
    s.update({ sessionUpdate: "current_mode_update", currentModeId: modeId });
    return {};
  }

  // The runtime is this agent's whole engine: end what runs, then exit, so the runner sees the agent die and
  // respawns it instead of prompting a session that can no longer answer.
  runtimeGone(reason) {
    for (const s of this.sessions.values()) s.endTurn({ message: reason });
    process.stderr.write(`aidlc-copilot-acp: ${reason}\n`);
    setTimeout(() => process.exit(1), 200);
  }

  // No model list is advertised: under BYOK the gateway decides which model names exist.
  async setSessionConfigOption({ sessionId, configId, value }) {
    if (configId !== "model") throw acp.RequestError.invalidParams(undefined, `unknown config option ${configId}`);
    await this.session(sessionId).sdk.setModel(String(value));
    return { configOptions: [] };
  }

  async prompt({ sessionId, prompt }) {
    const s = this.session(sessionId);
    if (s.turn) throw acp.RequestError.invalidRequest(undefined, "a turn is already running");
    const text = (prompt || []).filter((b) => b.type === "text").map((b) => b.text).join("\n");
    const turn = (s.turn = new Turn());
    try {
      await s.sdk.send({ prompt: text });
      await turn.done;
    } finally {
      s.turn = null;
    }
    if (turn.cancelled) return { stopReason: "cancelled" };
    if (turn.error) {
      const err = turn.error;
      throw new acp.RequestError(-32603, String(err.message || err.errorType || "copilot error"),
        compact({ api_error_status: err.statusCode, error_type: err.errorType, error_code: err.errorCode }));
    }
    return { stopReason: "end_turn" };
  }

  async cancel({ sessionId }) {
    const s = this.sessions.get(sessionId);
    if (!s?.turn) return;
    s.turn.cancelled = true;
    await s.sdk.abort().catch(() => {});
  }

  async extMethod(method, params) {
    if (method !== STEER && method !== STEER.slice(1)) throw acp.RequestError.methodNotFound(method);
    const s = this.session(params.sessionId);
    if (!s.turn) throw acp.RequestError.invalidRequest(undefined, "no turn is running");
    const text = (params.prompt || []).filter((b) => b.type === "text").map((b) => b.text).join("\n");
    await s.sdk.send({ prompt: text, mode: "immediate" });
    return {};
  }
}

const stream = acp.ndJsonStream(Writable.toWeb(process.stdout), Readable.toWeb(process.stdin));
const connection = new acp.AgentSideConnection((conn) => new CopilotAcpAgent(conn), stream);
connection.closed.then(() => process.exit(0));  // the runner went away: nobody is left to answer a prompt
