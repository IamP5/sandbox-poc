// The AIDLC web app's live view, on @agentclientprotocol/sdk 2.0 (stable v1 entry point). Call sites, not a UI.
// The app renders ACP shapes directly: the same types Zed renders. Our additions ride in _meta.aidlc.

import { client, createWebSocketStream, methods } from "@agentclientprotocol/sdk";
import type * as acp from "@agentclientprotocol/sdk";

type Ticket = { url: string; ticket: string; expires_in_s: number };

export async function openLive(taskId: string, ui: Ui, cursor: string | null) {
  // 1. The app backend mints the ticket (tenant token + X-Actor stay server side).
  const t: Ticket = await ui.backend.post(`/live-ticket`, { role: "driver" }); // -> POST /v1/acp/tickets

  const app = client({ name: "aidlc-web" })
    .onNotification(methods.client.session.update, (n: acp.SessionNotification) => ui.apply(n)) // dedupe by _meta.aidlc.cursor
    .onRequest(methods.client.session.requestPermission, async (r: acp.RequestPermissionRequest) => {
      const pick = await ui.askPermission(r); // allow once | allow always | deny with reason; survives reloads by request_id
      return { outcome: { outcome: "selected", optionId: pick.optionId }, _meta: { aidlc: { reason: pick.reason } } };
    })
    .onRequest(methods.client.elicitation.create, async (r) => ui.askQuestion(r))
    .onNotification("_aidlc/role" as never, (n: { driver: string | null; you: "driver" | "watcher" }) => ui.setRole(n))
    .onNotification("_aidlc/event" as never, (e: { type: string; turn_no: number; data: object }) => ui.lifecycle(e));

  const conn = app.connect(createWebSocketStream(t.url));
  const init = await conn.agent.request(methods.agent.initialize, {
    protocolVersion: 1,
    clientCapabilities: { fs: { readTextFile: false, writeTextFile: false }, terminal: false, elicitation: { form: {} } },
    _meta: { aidlc: { ticket: t.ticket, role: "driver", events: true } },
  });
  // init.agentCapabilities._meta.aidlc.caps: LiveCaps (steer, modes, models, permissions). The UI branches on these.

  // 2. Replay only what this tab has not seen; a fresh tab passes null and gets the compacted history.
  await conn.agent.request(methods.agent.session.load, {
    sessionId: taskId, cwd: "/workspace/repo", mcpServers: [], _meta: { aidlc: { after: cursor } },
  });
  return { conn, init };
}

export const send = (conn: Conn, taskId: string, text: string, msgId: string, interrupt = false) =>
  conn.agent.request(methods.agent.session.prompt, {
    sessionId: taskId, prompt: [{ type: "text", text }],
    _meta: { aidlc: { idempotency_key: msgId, dispatch: interrupt ? "interrupt" : "queue" } },
  }); // resolves with stopReason when *this* turn finishes; queued turns resolve in order

export const stop = (conn: Conn, taskId: string) => conn.agent.notify(methods.agent.session.cancel, { sessionId: taskId });

export const steer = (conn: Conn, taskId: string, text: string, msgId: string) =>
  conn.agent.request("_session/steering" as never, {
    sessionId: taskId, prompt: [{ type: "text", text }], _meta: { aidlc: { idempotency_key: msgId } },
  });

export const setMode = (conn: Conn, taskId: string, mode: "plan" | "ask" | "auto") =>
  conn.agent.request(methods.agent.session.setConfigOption, { sessionId: taskId, configId: "mode", type: "select", value: mode } as never);

export const takeControl = (conn: Conn) => conn.agent.request("_aidlc/take_control" as never, { takeover: true });

// Types the sketch leaves abstract.
type Conn = ReturnType<ReturnType<typeof client>["connect"]>;
interface Ui {
  backend: { post(path: string, body: object): Promise<Ticket> };
  apply(n: acp.SessionNotification): void;
  askPermission(r: acp.RequestPermissionRequest): Promise<{ optionId: string; reason?: string }>;
  askQuestion(r: unknown): Promise<never>;
  setRole(n: object): void;
  lifecycle(e: object): void;
}
