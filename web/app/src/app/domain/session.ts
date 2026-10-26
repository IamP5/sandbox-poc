import {
  AgentCommand, AppliedSettings, DriverView, EventFrame, LiveCaps, LiveSettings, PlanEntry, RequestFate, RequestInfo,
  RequestView, ServerFrame, TaskId, TaskView, ToolCall, ToolStatus, Usage,
} from './wire';

// One live session's thread, as the pure reducer `apply` folds it from the aidlc.session.v1 frames. Every timeline
// item has a stable id from the protocol (stream, tool_call_id, request_id, turn, steer_id), so a replayed or
// resent frame updates its item in place instead of adding a copy.

/** open = a person can answer it; answered = an answer is on its way; expired = nobody can answer it any more. */
export type RequestStatus = 'open' | 'answered' | 'expired' | 'resolved';
const STATUS_RANK: Record<RequestStatus, number> = { open: 0, answered: 1, expired: 2, resolved: 3 };
const FATE_STATUS: Record<RequestFate, RequestStatus> = { pending: 'open', answered: 'answered', resolved: 'resolved', expired: 'expired' };

export interface Resolution {
  readonly outcome: 'allowed' | 'denied' | 'answered' | 'cancelled';
  readonly by: 'person' | 'policy' | 'timeout' | 'turn_end';
  readonly actor: string | null;
}

export type TimelineItem =
  | { readonly kind: 'user'; readonly id: string; readonly turn: number | null; readonly source: 'turn' | 'steer'; readonly actor: string; readonly text: string; readonly at: string }
  /** agent.text / agent.thought and their deltas: one block, its code points addressed by offset. */
  | { readonly kind: 'text'; readonly id: string; readonly turn: number | null; readonly role: 'assistant' | 'thought'; readonly chars: readonly (string | undefined)[]; readonly final: boolean; readonly at: string }
  /** doneAt: the frame time the call first reached a terminal status, kept once set. */
  | { readonly kind: 'tool'; readonly id: string; readonly turn: number | null; readonly call: ToolCall; readonly at: string; readonly doneAt: string | null }
  | { readonly kind: 'request'; readonly id: string; readonly turn: number | null; readonly request: RequestInfo; readonly status: RequestStatus; readonly resolution: Resolution | null; readonly at: string }
  | { readonly kind: 'plan'; readonly id: string; readonly turn: number | null; readonly entries: readonly PlanEntry[]; readonly at: string }
  | { readonly kind: 'turn'; readonly id: string; readonly turn: number; readonly startedAt: string | null; readonly finishedAt: string | null; readonly status: string | null; readonly reason: string; readonly filesChanged: number }
  | { readonly kind: 'notice'; readonly id: string; readonly turn: number | null; readonly tone: 'info' | 'error'; readonly text: string; readonly at: string };

export type ItemKind = TimelineItem['kind'];

export interface Banner {
  readonly tone: 'info' | 'error';
  readonly text: string;
}

export interface SessionState {
  readonly taskId: TaskId;
  readonly task: TaskView | null;
  /** The last durable event id this client holds; subscribe resumes after it. */
  readonly cursor: number | null;
  /** Catch-up is over: everything up to the snapshot's high_water is applied. */
  readonly synced: boolean;
  readonly caps: LiveCaps | null;
  readonly desired: LiveSettings | null;
  readonly applied: AppliedSettings | null;
  readonly runningTurn: number | null;
  readonly queuedTurns: readonly number[];
  readonly driver: DriverView | null;
  readonly missedSteers: readonly string[];
  readonly items: Readonly<Record<string, TimelineItem>>;
  readonly order: readonly string[];
  /** The snapshot's requests, by id, until synced: what catch-up says about each one. */
  readonly listed: Readonly<Record<string, RequestView>> | null;
  readonly commands: readonly AgentCommand[];
  readonly agentMode: string | null;
  readonly title: string | null;
  readonly usage: Usage | null;
  readonly banner: Banner | null;
}

export function initialSession(taskId: TaskId): SessionState {
  return {
    taskId, task: null, cursor: null, synced: false, caps: null, desired: null, applied: null, runningTurn: null,
    queuedTurns: [], driver: null, missedSteers: [], items: {}, order: [], listed: null, commands: [], agentMode: null,
    title: null, usage: null, banner: null,
  };
}

// ------------------------------------------------------------------------------------------------- reducer

export function apply(state: SessionState, frame: ServerFrame): SessionState {
  switch (frame.type) {
    case 'snapshot': {
      const s = frame.snapshot;
      const listed = Object.fromEntries(s.requests.map((r) => [r.request_id, r]));
      // A request we hold as open that the snapshot no longer lists ended while we were away (its attempt ended).
      let next: SessionState = {
        ...state, task: s.task, caps: s.caps, desired: s.settings, runningTurn: s.running_turn,
        queuedTurns: s.queued_turns, driver: s.driver, missedSteers: s.missed_steers, listed, synced: false,
      };
      for (const id of state.order) {
        const item = state.items[id];
        if (item?.kind !== 'request') continue;
        const view = listed[item.request.request_id];
        next = upsert(next, { ...item, status: merge(item.status, view ? FATE_STATUS[view.fate] : 'expired') });
      }
      return next;
    }
    case 'event':
      if (state.cursor !== null && frame.id <= state.cursor) return state;
      return event({ ...state, cursor: frame.id }, frame);
    case 'delta':
      return text(state, frame.stream, frame.kind === 'thought' ? 'thought' : 'assistant', frame.offset, frame.text, false, frame.turn_no, '');
    case 'synced': {
      let next: SessionState = { ...state, cursor: Math.max(state.cursor ?? 0, frame.high_water), synced: true, listed: null };
      // After a lagged catch-up the opening event of a still-open request may not have been replayed.
      for (const r of Object.values(state.listed ?? {})) {
        if (r.fate !== 'pending' && r.fate !== 'answered') continue;
        if (next.items[requestKey(r.request_id)] === undefined) {
          next = upsert(next, { kind: 'request', id: requestKey(r.request_id), turn: r.turn_no, request: r, status: FATE_STATUS[r.fate], resolution: null, at: r.opened_at });
        }
      }
      return next;
    }
    case 'state':
      return { ...state, task: frame.task };
    case 'control':
      return { ...state, driver: frame.driver };
    case 'receipt':
      return frame.ok ? state : { ...state, banner: { tone: 'error', text: refusalText(frame.error, frame.detail) } };
    case 'error':
      if (frame.code === 'lagged') {
        return upsert(state, { kind: 'notice', id: `lagged:${state.order.length}`, turn: null, tone: 'info', text: 'Older events were skipped. The session view starts here.', at: '' });
      }
      return { ...state, banner: { tone: 'error', text: `Session error: ${frame.code}${frame.detail ? ` (${frame.detail})` : ''}` } };
    case 'pong':
      return state;
  }
}

/** The banner is the one piece of the thread that is not a server frame: the page sets and dismisses it. */
export function setBanner(state: SessionState, banner: Banner | null): SessionState {
  return state.banner === banner ? state : { ...state, banner };
}

function event(state: SessionState, f: EventFrame): SessionState {
  const e = f.event;
  const turn = f.turn_no;
  switch (e.name) {
    case 'user.message': {
      const id = e.data.source === 'steer' ? `steer:${e.data.steer_id}` : `user:${turn}`;
      return upsert(state, { kind: 'user', id, turn, source: e.data.source, actor: e.data.actor, text: e.data.text, at: f.ts });
    }
    case 'agent.text':
    case 'agent.thought':
      return text(state, e.data.stream, e.name === 'agent.thought' ? 'thought' : 'assistant', e.data.offset, e.data.text, e.data.final, turn, f.ts);
    case 'agent.tool_call': {
      const id = `tool:${e.data.tool_call_id}`;
      const prev = state.items[id];
      const doneAt = (prev?.kind === 'tool' ? prev.doneAt : null) ?? (isDone(e.data.status) ? f.ts : null);
      return upsert(state, { kind: 'tool', id, turn, call: e.data, at: prev?.kind === 'tool' ? prev.at : f.ts, doneAt });
    }
    case 'agent.plan':
      return upsert(state, { kind: 'plan', id: `plan:${turn}`, turn, entries: e.data.entries, at: f.ts });
    case 'request.opened': {
      const id = requestKey(e.data.request_id);
      const prev = state.items[id];
      // During catch-up, a request the snapshot does not list as still open was answered or expired while away.
      const listed = state.listed?.[e.data.request_id];
      const status: RequestStatus = state.synced || state.listed === null ? 'open' : listed ? FATE_STATUS[listed.fate] : 'expired';
      return upsert(state, {
        kind: 'request', id, turn, request: e.data, status: prev?.kind === 'request' ? merge(prev.status, status) : status,
        resolution: prev?.kind === 'request' ? prev.resolution : null, at: prev?.kind === 'request' ? prev.at : f.ts,
      });
    }
    case 'request.resolved': {
      const id = requestKey(e.data.request_id);
      const prev = state.items[id];
      const request: RequestInfo = prev?.kind === 'request' ? prev.request : {
        request_id: e.data.request_id, kind: 'permission', title: 'a request', tool_call_id: null, tool_kind: null,
        rule_prefix: null, options: [], question_schema: null,
      };
      return upsert(state, {
        kind: 'request', id, turn: prev?.turn ?? turn, request, status: 'resolved',
        resolution: { outcome: e.data.outcome, by: e.data.by, actor: e.data.actor }, at: prev?.kind === 'request' ? prev.at : f.ts,
      });
    }
    case 'session.settings': {
      const next = { ...state, applied: e.data };
      if (e.data.applied) return next;
      return upsert(next, { kind: 'notice', id: `n:${f.id}`, turn, tone: 'error', text: `The agent kept its settings: ${e.data.reason || 'not applied'}`, at: f.ts });
    }
    case 'agent.restarted':
      return upsert(state, { kind: 'notice', id: `n:${f.id}`, turn, tone: 'info', text: `The agent restarted: ${e.data.reason}${e.data.reloaded ? '' : ' (history resent)'}`, at: f.ts });
    case 'runner.error':
      return upsert(state, { kind: 'notice', id: `n:${f.id}`, turn, tone: 'error', text: `Runner error: ${e.data.message}`, at: f.ts });
    case 'turn.started': {
      if (turn === null) return state;
      const prev = state.items[`turn:${turn}`];
      return upsert({ ...state, runningTurn: turn }, {
        kind: 'turn', id: `turn:${turn}`, turn, startedAt: f.ts, finishedAt: null, status: null, reason: '', filesChanged: 0,
        ...(prev?.kind === 'turn' && prev.finishedAt ? { finishedAt: prev.finishedAt, status: prev.status, reason: prev.reason, filesChanged: prev.filesChanged } : {}),
      });
    }
    case 'turn.finished': {
      if (turn === null) return state;
      const prev = state.items[`turn:${turn}`];
      return upsert({ ...state, runningTurn: state.runningTurn === turn ? null : state.runningTurn }, {
        kind: 'turn', id: `turn:${turn}`, turn, startedAt: prev?.kind === 'turn' ? prev.startedAt : null, finishedAt: f.ts,
        status: e.data.status, reason: e.data.reason, filesChanged: e.data.files_changed,
      });
    }
    case 'verify.finished':
      return upsert(state, {
        kind: 'tool', id: `verify:${f.id}`, turn, at: f.ts, doneAt: f.ts,
        call: {
          tool_call_id: `verify:${f.id}`, title: e.data.command, kind: 'execute', status: e.data.exit_code === 0 ? 'completed' : 'failed',
          input_summary: e.data.command, input: {}, locations: [], content: [], output: `${e.data.output_tail}${e.data.exit_code === 0 ? '' : `\nexit ${e.data.exit_code}`}`,
          parent_tool_call_id: null,
        },
      });
    case 'agent.usage':
      return { ...state, usage: e.data };
    case 'agent.commands':
      return { ...state, commands: e.data.commands };
    case 'agent.mode':
      return { ...state, agentMode: e.data.mode_id };
    case 'agent.session_info':
      return { ...state, title: e.data.title }; // null clears it
    case 'agent.message':
      return upsert(state, { kind: 'text', id: `msg:${f.id}`, turn, role: 'assistant', chars: Array.from(e.data.text), final: true, at: f.ts });
    case 'agent.tool_use':
      return upsert(state, {
        kind: 'tool', id: `tool:${e.data.id || f.id}`, turn, at: f.ts, doneAt: f.ts,
        call: { tool_call_id: e.data.id, title: e.data.tool, kind: 'other', status: 'completed', input_summary: e.data.input_summary, input: {}, locations: [], content: [], output: '', parent_tool_call_id: null },
      });
    case 'unreadable':
      return upsert(state, { kind: 'notice', id: `n:${f.id}`, turn, tone: 'info', text: `Skipped a ${e.event} event this page cannot read.`, at: f.ts });
    case 'ignored':
      return state;
  }
}

function text(state: SessionState, stream: string, role: 'assistant' | 'thought', offset: number, piece: string, final: boolean, turn: number | null, at: string): SessionState {
  const id = `text:${stream}`;
  const prev = state.items[id];
  const chars = prev?.kind === 'text' ? [...prev.chars] : [];
  const add = Array.from(piece); // the protocol counts code points, never UTF-16 units
  for (let i = 0; i < add.length; i++) chars[offset + i] = add[i];
  return upsert(state, {
    kind: 'text', id, turn: prev?.kind === 'text' ? prev.turn : turn, role, chars,
    final: (prev?.kind === 'text' && prev.final) || final, at: prev?.kind === 'text' && prev.at ? prev.at : at,
  });
}

function upsert(state: SessionState, item: TimelineItem): SessionState {
  const known = state.items[item.id] !== undefined;
  return { ...state, items: { ...state.items, [item.id]: item }, order: known ? state.order : [...state.order, item.id] };
}

function merge(a: RequestStatus, b: RequestStatus): RequestStatus {
  return STATUS_RANK[a] >= STATUS_RANK[b] ? a : b;
}

const DONE: ReadonlySet<ToolStatus> = new Set(['completed', 'failed', 'cancelled']);
export const isDone = (status: ToolStatus): boolean => DONE.has(status);

const requestKey = (requestId: string): string => `request:${requestId}`;

const REFUSALS: Record<string, string> = {
  not_owner: 'Only the task owner can drive this session.',
  not_driver: 'Someone else is driving this session. Take control first.',
  refused: 'The session takes no message now.',
  not_running: 'Nothing is running to steer or stop.',
  steer_unsupported: 'This agent cannot take a message mid-turn.',
  unsupported: 'This agent cannot do that.',
  already_answered: 'That request was already answered.',
  expired: 'That request expired: the agent that asked is gone.',
  bad_answer: 'The answer does not fit the request.',
};

function refusalText(code: string | null, detail: string): string {
  const base = (code && REFUSALS[code]) ?? `Refused: ${code ?? 'unknown'}`;
  return detail ? `${base} ${detail}` : base;
}

// ------------------------------------------------------------------------------------------------- selectors

/** A text block's text. A gap in the offsets (a delta lost while the link was down) shows as one ellipsis. */
export function blockText(chars: readonly (string | undefined)[]): string {
  let out = '';
  let gap = false;
  for (let i = 0; i < chars.length; i++) {
    const c = chars[i];
    if (c === undefined) {
      if (!gap) out += '…';
      gap = true;
    } else {
      out += c;
      gap = false;
    }
  }
  return out;
}

export function timeline(state: SessionState): TimelineItem[] {
  return state.order.map((id) => state.items[id]).filter((i): i is TimelineItem => i !== undefined);
}

export type OpenRequest = Extract<TimelineItem, { kind: 'request' }>;

export function openRequests(state: SessionState): OpenRequest[] {
  return timeline(state).filter((i): i is OpenRequest => i.kind === 'request' && i.status === 'open');
}

/** Whether a person can send this session anything now. */
export function isLive(state: SessionState): boolean {
  const t = state.task;
  return state.caps !== null && t !== null && !['succeeded', 'failed', 'timed_out', 'cancelled', 'awaiting_credential'].includes(t.state);
}
