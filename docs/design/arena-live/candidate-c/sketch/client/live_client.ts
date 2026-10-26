// @aidlc/live-client: the one client of session protocol v1. The AIDLC web app imports it, and the pod UI is a
// thin page built from it and shipped read-only in the sandbox image (/opt/aidlc/ui). Same code, two hosts.
//
// It hides the one split in the design: durable intent goes to dispatch-api over HTTP (new turns, queued
// messages, mode and model), live-only commands go over the socket (answer, interrupt, steer).

export type Role = "drive" | "watch";
export type Mode = "auto" | "ask" | "plan";

export interface LiveCaps {
  stream_text: boolean; stream_thought: boolean; tool_diffs: boolean; permission_prompts: boolean;
  interrupt: boolean; steer: boolean; model_switch: boolean; questions: boolean; reload: boolean;
  modes: Record<Mode, "vendor" | "runner" | "no">;
}

// Items mirror sketch/wire.py. Every event is a whole-item upsert; render by id.
export type Item =
  | { kind: "turn"; id: string; turn_no: number; instruction: string; actor: string; status: string }
  | { kind: "user_message"; id: string; turn_no: number; text: string; actor: string; via: "turn" | "steer" }
  | { kind: "agent_message" | "thought"; id: string; turn_no: number; text: string; done: boolean }
  | { kind: "tool_call"; id: string; turn_no: number; tool: string; title: string; input_summary: string;
      status: "pending" | "running" | "completed" | "failed"; output: string;
      diffs: { path: string; old_text: string | null; new_text: string; truncated: boolean }[] }
  | { kind: "approval"; id: string; turn_no: number; tool_call_id: string | null; title: string; detail: string;
      options: ("allow_once" | "allow_always" | "deny")[];
      status: "pending" | "allowed" | "denied" | "expired" | "cancelled"; by: string | null; deadline: string }
  | { kind: "question"; id: string; turn_no: number; prompt: string; fields: object[]; status: string; deadline: string }
  | { kind: "plan"; id: string; turn_no: number; entries: object[] }
  | { kind: "session"; id: "session"; agent: string; mode: Mode; model: string | null; config_rev: number;
      running_turn: number | null; driver: string | null; watchers: number; caps: LiveCaps };

export type ServerFrame =
  | { type: "welcome"; protocol: 1; epoch: string; role: Role; actor: string; high_water: number }
  | { type: "event"; seq: number; item: Item }
  | { type: "synced"; seq: number }
  | { type: "ack"; command_id: string; ok: boolean; error?: string }
  | { type: "bye"; code: number; reason: string };

export type ClientFrame =
  | { type: "auth"; ticket: string }
  | { type: "hello"; epoch: string | null; after_seq: number }
  | { type: "answer"; command_id: string; request_id: string; decision?: "allow_once" | "allow_always" | "deny";
      answers?: object; reason?: string }
  | { type: "interrupt"; command_id: string; turn_no: number }
  | { type: "steer"; command_id: string; turn_no: number; text: string }
  | { type: "ping" };

/** How the app reaches dispatch-api. In the app it is the app's backend; in the pod UI there is none, so the pod
 *  UI can watch and answer but sends new turns only through the app (send() reports "needs_app"). */
export interface Api {
  sessionTicket(taskId: string, role: Role, takeover?: boolean): Promise<{ url: string; ticket: string }>;
  addTurn(taskId: string, text: string, idempotencyKey: string): Promise<{ turn_no: number }>;
  setConfig(taskId: string, change: { mode?: Mode; model?: string }, idempotencyKey: string): Promise<{ rev: number }>;
}

export class LiveSession {
  /** Items by id; the cursor is saved with them, only after a frame is applied (t3code's rule). */
  readonly items = new Map<string, Item>();
  epoch: string | null = null;
  lastSeq = 0;

  private constructor(private api: Api | null, readonly taskId: string, readonly role: Role) {}

  /** Mint a ticket, open the socket, auth, hello{epoch, after_seq}. Reconnects itself with jittered backoff
   *  (cap 30 s) and the same cursor: a laptop lid closed for an hour comes back to the same items, including a
   *  pending approval, provided the pod still runs. A new epoch (attempt n+1) clears the items. */
  static async open(api: Api | null, taskId: string, role: Role, link?: { url: string; ticket: string }):
    Promise<LiveSession> { throw new Error("not implemented"); }

  on(what: "item" | "synced" | "closed", fn: (x: unknown) => void): void { throw new Error("not implemented"); }

  /** idle            -> POST /turns (a new turn, durable, survives a lost pod)
   *  running, steer  -> steer frame (into the running turn), when caps.steer and mode === "steer"
   *  running, queue  -> POST /turns (runs after the current turn; the turn queue is the message queue) */
  async send(text: string, mode: "steer" | "queue" = "steer"): Promise<{ via: "turn" | "steer" } | "needs_app"> {
    throw new Error("not implemented");
  }

  async answer(requestId: string, decision: "allow_once" | "allow_always" | "deny", reason?: string): Promise<void> {
    throw new Error("not implemented");
  }

  async interrupt(): Promise<void> { throw new Error("not implemented"); }

  async setMode(mode: Mode): Promise<void> { throw new Error("not implemented"); }  // PUT /config, via the API
}
