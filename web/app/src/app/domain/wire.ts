// The dispatch API's shapes, as src/aidlc/live_protocol.py, src/aidlc/contracts.py and dispatch/api.py define
// them. Everything from the network is `unknown` until a parse function here turns it into these types.

export type TaskId = string & { readonly __brand: 'TaskId' };

export const MODES = ['auto', 'ask', 'edits', 'plan'] as const;
export type Mode = (typeof MODES)[number];

export const AGENT_KINDS = ['stub', 'claude_code', 'copilot', 'codex', 'kiro'] as const;
export type AgentKind = (typeof AGENT_KINDS)[number];

export const TASK_PHASES = [
  'queued', 'starting', 'awaiting_credential', 'working', 'blocked', 'idle', 'closing',
  'succeeded', 'failed', 'timed_out', 'cancelled',
] as const;
export type TaskPhase = (typeof TASK_PHASES)[number];
const TERMINAL: ReadonlySet<TaskPhase> = new Set(['succeeded', 'failed', 'timed_out', 'cancelled']);
export const isTerminal = (phase: TaskPhase): boolean => TERMINAL.has(phase);

export type ToolKind = 'read' | 'edit' | 'delete' | 'move' | 'search' | 'execute' | 'think' | 'fetch' | 'other';
export type ToolStatus = 'pending' | 'awaiting_answer' | 'in_progress' | 'completed' | 'failed' | 'cancelled';
export type OptionKind = 'allow_once' | 'allow_always' | 'reject_once' | 'reject_always';
export type Decision = 'allow_once' | 'allow_always' | 'deny' | 'answer';
export type RequestFate = 'pending' | 'answered' | 'resolved' | 'expired';

export interface LiveCaps {
  readonly modes: readonly Mode[];
  readonly steer: boolean;
  readonly model_switch: boolean;
  readonly questions: boolean;
  readonly diffs: boolean;
  readonly usage: boolean;
  readonly reload: boolean;
  readonly deny_reason: 'native' | 'steer' | 'none';
}

export interface LiveSettings {
  readonly mode: Mode;
  readonly model: string | null;
}

export interface Blocker {
  readonly kind: 'credential_expired' | 'credential_required' | 'limit_reached' | 'not_entitled';
  readonly window?: string | null;
  readonly resets_at?: string | null;
  readonly detail: string;
}

export interface BranchView {
  readonly name: string;
  readonly head_sha: string;
}

export interface TaskView {
  readonly id: TaskId;
  readonly run_id: string;
  readonly key: string;
  readonly owner: string;
  readonly interactive: boolean;
  readonly state: TaskPhase;
  readonly reason: string;
  readonly attempt: number | null;
  readonly cancelling: boolean;
  readonly closing: boolean;
  readonly created_at: string;
  readonly finished_at: string | null;
  readonly branch: BranchView | null;
  readonly terminal: { readonly available: boolean; readonly controller: string | null };
  readonly caps: { readonly follow_up: boolean; readonly terminal: boolean; readonly live: LiveCaps | null };
  readonly blocker: Blocker | null;
  readonly needs: 'answer' | null;
}

export interface AgentRef {
  readonly kind: AgentKind;
  readonly auth: 'none' | 'subscription';
  readonly stub_in_session: boolean;
}

/** One row of GET /v1/tasks?owner=me (CONTRACT.md). */
export interface TaskSummary {
  readonly id: TaskId;
  readonly run_id: string;
  readonly key: string;
  readonly owner: string;
  readonly state: TaskPhase;
  readonly needs: 'answer' | null;
  readonly blocker: Blocker | null;
  readonly agent: AgentRef;
  readonly mode: Mode;
  readonly title: string;
  readonly turns: number;
  readonly created_at: string;
  readonly updated_at: string;
  readonly finished_at: string | null;
  readonly branch: BranchView | null;
}

export interface RequestOption {
  readonly option_id: string;
  readonly kind: OptionKind;
  readonly label: string;
}

export interface QuestionSchema {
  readonly type?: string;
  readonly title?: string;
  readonly description?: string;
  readonly properties?: Readonly<Record<string, QuestionProperty>>;
  readonly required?: readonly string[];
}

export interface QuestionProperty {
  readonly type?: 'string' | 'number' | 'integer' | 'boolean';
  readonly title?: string;
  readonly description?: string;
  readonly enum?: readonly string[];
  readonly oneOf?: readonly { readonly const: string; readonly title?: string }[];
  readonly default?: unknown;
}

export interface RequestInfo {
  readonly request_id: string;
  readonly kind: 'permission' | 'question';
  readonly title: string;
  readonly tool_call_id: string | null;
  readonly tool_kind: ToolKind | null;
  readonly rule_prefix: string | null;
  readonly options: readonly RequestOption[];
  readonly question_schema: QuestionSchema | null;
}

export interface RequestView extends RequestInfo {
  readonly attempt: number;
  readonly turn_no: number;
  readonly opened_at: string;
  readonly deadline: string | null;
  readonly fate: RequestFate;
}

export interface DriverView {
  readonly actor: string | null;
  readonly until: string | null;
  readonly you: 'driver' | 'watcher';
}

export interface SessionSnapshot {
  readonly task: TaskView;
  readonly attempt: number | null;
  readonly caps: LiveCaps | null;
  readonly settings: LiveSettings;
  readonly settings_rev: number;
  readonly settings_applied_rev: number;
  readonly running_turn: number | null;
  readonly queued_turns: readonly number[];
  readonly requests: readonly RequestView[];
  readonly missed_steers: readonly string[];
  readonly driver: DriverView;
  readonly high_water: number;
}

export interface DiffContent {
  readonly type: 'diff';
  readonly path: string;
  readonly old_text: string | null;
  readonly new_text: string;
  readonly truncated: boolean;
}

export interface TextContent {
  readonly type: 'text';
  readonly text: string;
}

export interface ToolCall {
  readonly tool_call_id: string;
  readonly title: string;
  readonly kind: ToolKind;
  readonly status: ToolStatus;
  readonly input_summary: string;
  /** The tool's raw input, as the agent sent it: `subagent_type`, `run_in_background`, and the like. */
  readonly input: Readonly<Record<string, unknown>>;
  readonly locations: readonly string[];
  readonly content: readonly (DiffContent | TextContent)[];
  readonly output: string;
  /** The subagent call (Claude Code's Task/Agent) that made this one; null for the session's own calls. */
  readonly parent_tool_call_id: string | null;
}

export interface PlanEntry {
  readonly content: string;
  readonly status: 'pending' | 'in_progress' | 'completed';
  readonly priority: 'high' | 'medium' | 'low';
}

export interface AgentCommand {
  readonly name: string;
  readonly description: string;
  readonly hint: string | null;
}

export interface AppliedSettings {
  readonly rev: number;
  readonly settings: LiveSettings;
  readonly applied: boolean;
  readonly reason: string;
  readonly available_modes: readonly Mode[];
  readonly available_models: readonly string[];
}

/** ACP's usage_update, as the runner forwards it: tokens used of the context window, and the cost so far. */
export interface Usage {
  readonly used: number | null;
  readonly size: number | null;
  readonly cost: { readonly amount: number; readonly currency: string } | null;
}

export type SessionEvent =
  | { readonly name: 'user.message'; readonly data: { readonly source: 'turn' | 'steer'; readonly steer_id: string | null; readonly actor: string; readonly text: string } }
  | { readonly name: 'agent.text' | 'agent.thought'; readonly data: { readonly stream: string; readonly offset: number; readonly text: string; readonly final: boolean } }
  | { readonly name: 'agent.tool_call'; readonly data: ToolCall }
  | { readonly name: 'agent.plan'; readonly data: { readonly entries: readonly PlanEntry[] } }
  | { readonly name: 'request.opened'; readonly data: RequestInfo }
  | { readonly name: 'request.resolved'; readonly data: { readonly request_id: string; readonly outcome: 'allowed' | 'denied' | 'answered' | 'cancelled'; readonly option_id: string | null; readonly by: 'person' | 'policy' | 'timeout' | 'turn_end'; readonly actor: string | null } }
  | { readonly name: 'session.settings'; readonly data: AppliedSettings }
  | { readonly name: 'agent.restarted'; readonly data: { readonly reason: string; readonly reloaded: boolean } }
  | { readonly name: 'runner.error'; readonly data: { readonly message: string } }
  | { readonly name: 'turn.started'; readonly data: Record<string, never> }
  | { readonly name: 'turn.finished'; readonly data: { readonly status: string; readonly reason: string; readonly files_changed: number; readonly verification_passed: boolean | null } }
  | { readonly name: 'verify.finished'; readonly data: { readonly command: string; readonly exit_code: number; readonly output_tail: string } }
  | { readonly name: 'agent.usage'; readonly data: Usage }
  | { readonly name: 'agent.commands'; readonly data: { readonly commands: readonly AgentCommand[] } }
  | { readonly name: 'agent.mode'; readonly data: { readonly mode_id: string } }
  | { readonly name: 'agent.session_info'; readonly data: { readonly title: string | null } }
  | { readonly name: 'agent.message'; readonly data: { readonly text: string } }
  | { readonly name: 'agent.tool_use'; readonly data: { readonly tool: string; readonly id: string; readonly input_summary: string } }
  /** An event this client does not show (runner.started, repo.cloned, ...). It still moves the cursor. */
  | { readonly name: 'ignored'; readonly event: string }
  /** A known event whose payload did not parse. */
  | { readonly name: 'unreadable'; readonly event: string };

export type DenialCode =
  | 'not_owner' | 'not_driver' | 'batch' | 'refused' | 'not_running' | 'steer_unsupported' | 'unsupported'
  | 'unknown_request' | 'already_answered' | 'expired' | 'bad_answer' | 'id_taken';

export interface Receipt {
  readonly type: 'receipt';
  readonly id: string;
  readonly ok: boolean;
  readonly error: DenialCode | null;
  readonly detail: string;
  readonly turn_no: number | null;
}

export interface EventFrame {
  readonly type: 'event';
  readonly id: number;
  readonly attempt: number;
  readonly turn_no: number | null;
  readonly ts: string;
  readonly event: SessionEvent;
}

export interface DeltaFrame {
  readonly type: 'delta';
  readonly attempt: number;
  readonly turn_no: number;
  readonly stream: string;
  readonly kind: 'text' | 'thought';
  readonly offset: number;
  readonly text: string;
}

export type ServerFrame =
  | { readonly type: 'snapshot'; readonly snapshot: SessionSnapshot }
  | EventFrame
  | DeltaFrame
  | { readonly type: 'synced'; readonly high_water: number }
  | { readonly type: 'state'; readonly task: TaskView }
  | { readonly type: 'control'; readonly driver: DriverView }
  | Receipt
  | { readonly type: 'error'; readonly code: 'bad_frame' | 'not_subscribed' | 'lagged' | 'internal'; readonly detail: string }
  | { readonly type: 'pong' };

export type Command =
  | { readonly kind: 'send'; readonly text: string; readonly dispatch: 'queue' | 'steer' | 'interrupt' }
  | { readonly kind: 'answer'; readonly request_id: string; readonly option_id?: string; readonly decision?: Decision; readonly values?: Record<string, unknown>; readonly reason?: string }
  | { readonly kind: 'interrupt'; readonly turn_no?: number }
  | { readonly kind: 'configure'; readonly mode?: Mode; readonly model?: string }
  | { readonly kind: 'take_control' }
  | { readonly kind: 'release' };

// ------------------------------------------------------------------------------------------------- parsing

class ParseError extends Error {}

type Obj = Readonly<Record<string, unknown>>;

function obj(v: unknown, what: string): Obj {
  if (typeof v !== 'object' || v === null || Array.isArray(v)) throw new ParseError(`${what}: not an object`);
  return v as Obj;
}
function str(o: Obj, k: string): string {
  const v = o[k];
  if (typeof v !== 'string') throw new ParseError(`${k}: not a string`);
  return v;
}
function optStr(o: Obj, k: string, fallback = ''): string {
  const v = o[k];
  return typeof v === 'string' ? v : fallback;
}
function nullStr(o: Obj, k: string): string | null {
  const v = o[k];
  return typeof v === 'string' ? v : null;
}
function int(o: Obj, k: string): number {
  const v = o[k];
  if (typeof v !== 'number' || !Number.isFinite(v)) throw new ParseError(`${k}: not a number`);
  return v;
}
function nullInt(o: Obj, k: string): number | null {
  const v = o[k];
  return typeof v === 'number' && Number.isFinite(v) ? v : null;
}
function bool(o: Obj, k: string, fallback = false): boolean {
  const v = o[k];
  return typeof v === 'boolean' ? v : fallback;
}
function plain(v: unknown): Obj {
  return typeof v === 'object' && v !== null && !Array.isArray(v) ? (v as Obj) : {};
}
function arr(o: Obj, k: string): readonly unknown[] {
  const v = o[k];
  return Array.isArray(v) ? v : [];
}
function oneOf<T extends string>(o: Obj, k: string, allowed: readonly T[]): T {
  const v = str(o, k);
  if (!(allowed as readonly string[]).includes(v)) throw new ParseError(`${k}: unexpected ${v}`);
  return v as T;
}

const modes = (v: readonly unknown[]): Mode[] => v.filter((m): m is Mode => (MODES as readonly unknown[]).includes(m));

function parseCaps(v: unknown): LiveCaps | null {
  if (v === null || v === undefined) return null;
  const o = obj(v, 'caps');
  return {
    modes: modes(arr(o, 'modes')), steer: bool(o, 'steer'), model_switch: bool(o, 'model_switch'),
    questions: bool(o, 'questions'), diffs: bool(o, 'diffs'), usage: bool(o, 'usage'), reload: bool(o, 'reload'),
    deny_reason: (optStr(o, 'deny_reason', 'none') as LiveCaps['deny_reason']),
  };
}

function parseSettings(v: unknown): LiveSettings {
  const o = obj(v, 'settings');
  return { mode: oneOf(o, 'mode', MODES), model: nullStr(o, 'model') };
}

function parseBlocker(v: unknown): Blocker | null {
  if (v === null || v === undefined) return null;
  const o = obj(v, 'blocker');
  return { kind: str(o, 'kind') as Blocker['kind'], window: nullStr(o, 'window'), resets_at: nullStr(o, 'resets_at'), detail: optStr(o, 'detail') };
}

function parseBranch(v: unknown): BranchView | null {
  if (v === null || v === undefined) return null;
  const o = obj(v, 'branch');
  return { name: str(o, 'name'), head_sha: str(o, 'head_sha') };
}

export function parseTaskView(v: unknown): TaskView {
  const o = obj(v, 'task');
  const caps = obj(o['caps'] ?? {}, 'caps');
  const terminal = obj(o['terminal'] ?? {}, 'terminal');
  return {
    id: str(o, 'id') as TaskId, run_id: optStr(o, 'run_id'), key: optStr(o, 'key'), owner: optStr(o, 'owner'),
    interactive: bool(o, 'interactive'), state: oneOf(o, 'state', TASK_PHASES), reason: optStr(o, 'reason'),
    attempt: nullInt(o, 'attempt'), cancelling: bool(o, 'cancelling'), closing: bool(o, 'closing'),
    created_at: optStr(o, 'created_at'), finished_at: nullStr(o, 'finished_at'), branch: parseBranch(o['branch']),
    terminal: { available: bool(terminal, 'available'), controller: nullStr(terminal, 'controller') },
    caps: { follow_up: bool(caps, 'follow_up'), terminal: bool(caps, 'terminal'), live: parseCaps(caps['live']) },
    blocker: parseBlocker(o['blocker']), needs: o['needs'] === 'answer' ? 'answer' : null,
  };
}

export function parseTaskSummary(v: unknown): TaskSummary {
  const o = obj(v, 'task');
  const agent = obj(o['agent'] ?? {}, 'agent');
  return {
    id: str(o, 'id') as TaskId, run_id: optStr(o, 'run_id'), key: optStr(o, 'key'), owner: optStr(o, 'owner'),
    state: oneOf(o, 'state', TASK_PHASES), needs: o['needs'] === 'answer' ? 'answer' : null,
    blocker: parseBlocker(o['blocker']),
    agent: {
      kind: oneOf(agent, 'kind', AGENT_KINDS), auth: agent['auth'] === 'subscription' ? 'subscription' : 'none',
      stub_in_session: bool(agent, 'stub_in_session'),
    },
    mode: (MODES as readonly unknown[]).includes(o['mode']) ? (o['mode'] as Mode) : 'auto',
    title: optStr(o, 'title'), turns: nullInt(o, 'turns') ?? 0, created_at: optStr(o, 'created_at'),
    updated_at: optStr(o, 'updated_at') || optStr(o, 'created_at'), finished_at: nullStr(o, 'finished_at'),
    branch: parseBranch(o['branch']),
  };
}

/** GET /v1/tasks?owner=me. A row that does not parse is dropped, not fatal: one odd task must not hide the rest. */
export function parseTaskList(v: unknown): TaskSummary[] {
  const rows = arr(obj(v, 'list'), 'tasks');
  const out: TaskSummary[] = [];
  for (const row of rows) {
    try {
      out.push(parseTaskSummary(row));
    } catch {
      // dropped
    }
  }
  return out;
}

function parseOption(v: unknown): RequestOption {
  const o = obj(v, 'option');
  return { option_id: str(o, 'option_id'), kind: str(o, 'kind') as OptionKind, label: optStr(o, 'label') };
}

function parseRequestInfo(o: Obj): RequestInfo {
  const schema = o['question_schema'];
  return {
    request_id: str(o, 'request_id'), kind: oneOf(o, 'kind', ['permission', 'question'] as const), title: optStr(o, 'title'),
    tool_call_id: nullStr(o, 'tool_call_id'), tool_kind: nullStr(o, 'tool_kind') as ToolKind | null,
    rule_prefix: nullStr(o, 'rule_prefix'), options: arr(o, 'options').map(parseOption),
    question_schema: typeof schema === 'object' && schema !== null ? (schema as QuestionSchema) : null,
  };
}

function parseRequestView(v: unknown): RequestView {
  const o = obj(v, 'request');
  return {
    ...parseRequestInfo(o), attempt: nullInt(o, 'attempt') ?? 0, turn_no: nullInt(o, 'turn_no') ?? 0,
    opened_at: optStr(o, 'opened_at'), deadline: nullStr(o, 'deadline'),
    fate: oneOf(o, 'fate', ['pending', 'answered', 'resolved', 'expired'] as const),
  };
}

function parseDriver(v: unknown): DriverView {
  const o = obj(v, 'driver');
  return { actor: nullStr(o, 'actor'), until: nullStr(o, 'until'), you: o['you'] === 'driver' ? 'driver' : 'watcher' };
}

function parseSnapshot(v: unknown): SessionSnapshot {
  const o = obj(v, 'snapshot');
  return {
    task: parseTaskView(o['task']), attempt: nullInt(o, 'attempt'), caps: parseCaps(o['caps']),
    settings: parseSettings(o['settings']), settings_rev: nullInt(o, 'settings_rev') ?? 0,
    settings_applied_rev: nullInt(o, 'settings_applied_rev') ?? 0, running_turn: nullInt(o, 'running_turn'),
    queued_turns: arr(o, 'queued_turns').filter((n): n is number => typeof n === 'number'),
    requests: arr(o, 'requests').map(parseRequestView),
    missed_steers: arr(o, 'missed_steers').filter((s): s is string => typeof s === 'string'),
    driver: parseDriver(o['driver']), high_water: int(o, 'high_water'),
  };
}

function parseToolCall(o: Obj): ToolCall {
  const content = arr(o, 'content').flatMap((c): (DiffContent | TextContent)[] => {
    if (typeof c !== 'object' || c === null) return [];
    const p = c as Obj;
    if (p['type'] === 'diff') {
      return [{ type: 'diff', path: optStr(p, 'path'), old_text: nullStr(p, 'old_text'), new_text: optStr(p, 'new_text'), truncated: bool(p, 'truncated') }];
    }
    if (p['type'] === 'text') return [{ type: 'text', text: optStr(p, 'text') }];
    return [];
  });
  return {
    tool_call_id: str(o, 'tool_call_id'), title: optStr(o, 'title'), kind: (optStr(o, 'kind', 'other') as ToolKind),
    status: (optStr(o, 'status', 'pending') as ToolStatus), input_summary: optStr(o, 'input_summary'), input: plain(o['input']),
    locations: arr(o, 'locations').filter((s): s is string => typeof s === 'string'), content, output: optStr(o, 'output'),
    parent_tool_call_id: nullStr(o, 'parent_tool_call_id'),
  };
}

function parseUsage(o: Obj): Usage {
  const cost = o['cost'];
  const c = typeof cost === 'object' && cost !== null ? (cost as Obj) : null;
  return {
    used: nullInt(o, 'used'), size: nullInt(o, 'size'),
    cost: c && typeof c['amount'] === 'number' ? { amount: c['amount'], currency: optStr(c, 'currency', 'USD') } : null,
  };
}

const IGNORED_EVENTS = new Set(['runner.started', 'repo.cloned', 'runner.finished']);

export function parseEvent(name: string, raw: unknown): SessionEvent {
  if (IGNORED_EVENTS.has(name)) return { name: 'ignored', event: name };
  try {
    const d = obj(raw, name);
    switch (name) {
      case 'user.message':
        return { name, data: { source: d['source'] === 'steer' ? 'steer' : 'turn', steer_id: nullStr(d, 'steer_id'), actor: optStr(d, 'actor'), text: str(d, 'text') } };
      case 'agent.text':
      case 'agent.thought':
        return { name, data: { stream: str(d, 'stream'), offset: int(d, 'offset'), text: optStr(d, 'text'), final: bool(d, 'final') } };
      case 'agent.tool_call':
        return { name, data: parseToolCall(d) };
      case 'agent.plan':
        return {
          name, data: {
            entries: arr(d, 'entries').map((e) => {
              const p = obj(e, 'entry');
              return { content: optStr(p, 'content'), status: (optStr(p, 'status', 'pending') as PlanEntry['status']), priority: (optStr(p, 'priority', 'medium') as PlanEntry['priority']) };
            }),
          },
        };
      case 'request.opened':
        return { name, data: parseRequestInfo(d) };
      case 'request.resolved':
        return {
          name, data: {
            request_id: str(d, 'request_id'), outcome: str(d, 'outcome') as 'allowed', option_id: nullStr(d, 'option_id'),
            by: str(d, 'by') as 'person', actor: nullStr(d, 'actor'),
          },
        };
      case 'session.settings':
        return {
          name, data: {
            rev: int(d, 'rev'), settings: parseSettings(d['settings']), applied: bool(d, 'applied'), reason: optStr(d, 'reason'),
            available_modes: modes(arr(d, 'available_modes')),
            available_models: arr(d, 'available_models').filter((m): m is string => typeof m === 'string'),
          },
        };
      case 'agent.restarted':
        return { name, data: { reason: optStr(d, 'reason'), reloaded: bool(d, 'reloaded') } };
      case 'runner.error': {
        const message = optStr(d, 'message') || optStr(d, 'reason') || JSON.stringify(d);
        return { name, data: { message } };
      }
      case 'turn.started':
        return { name, data: {} };
      case 'turn.finished':
        return {
          name, data: {
            status: optStr(d, 'status'), reason: optStr(d, 'reason'), files_changed: nullInt(d, 'files_changed') ?? 0,
            verification_passed: typeof d['verification_passed'] === 'boolean' ? d['verification_passed'] : null,
          },
        };
      case 'verify.finished':
        return { name, data: { command: optStr(d, 'command'), exit_code: nullInt(d, 'exit_code') ?? 0, output_tail: optStr(d, 'output_tail') } };
      case 'agent.usage':
        return { name, data: parseUsage(d) };
      case 'agent.commands':
        return {
          name, data: {
            commands: arr(d, 'commands').map((c) => {
              const p = obj(c, 'command');
              return { name: str(p, 'name'), description: optStr(p, 'description'), hint: nullStr(p, 'hint') };
            }),
          },
        };
      case 'agent.mode':
        return { name, data: { mode_id: str(d, 'mode_id') } };
      case 'agent.session_info':
        return { name, data: { title: nullStr(d, 'title') } };
      case 'agent.message':
        return { name, data: { text: optStr(d, 'text') } };
      case 'agent.tool_use':
        return { name, data: { tool: optStr(d, 'tool'), id: optStr(d, 'id'), input_summary: optStr(d, 'input_summary') } };
      default:
        return { name: 'ignored', event: name };
    }
  } catch (e) {
    if (e instanceof ParseError) return { name: 'unreadable', event: name };
    throw e;
  }
}

/** One text frame from the session socket. null = not a frame this client understands; the caller drops it. */
export function parseServerFrame(text: string): ServerFrame | null {
  let raw: unknown;
  try {
    raw = JSON.parse(text);
  } catch {
    return null;
  }
  try {
    const o = obj(raw, 'frame');
    switch (o['type']) {
      case 'snapshot':
        return { type: 'snapshot', snapshot: parseSnapshot(o['snapshot']) };
      case 'event':
        return {
          type: 'event', id: int(o, 'id'), attempt: nullInt(o, 'attempt') ?? 0, turn_no: nullInt(o, 'turn_no'),
          ts: optStr(o, 'ts'), event: parseEvent(str(o, 'event'), o['data']),
        };
      case 'delta':
        return {
          type: 'delta', attempt: nullInt(o, 'attempt') ?? 0, turn_no: int(o, 'turn_no'), stream: str(o, 'stream'),
          kind: o['kind'] === 'thought' ? 'thought' : 'text', offset: int(o, 'offset'), text: str(o, 'text'),
        };
      case 'synced':
        return { type: 'synced', high_water: int(o, 'high_water') };
      case 'state':
        return { type: 'state', task: parseTaskView(o['task']) };
      case 'control':
        return { type: 'control', driver: parseDriver(o['driver']) };
      case 'receipt':
        return {
          type: 'receipt', id: str(o, 'id'), ok: bool(o, 'ok'), error: nullStr(o, 'error') as DenialCode | null,
          detail: optStr(o, 'detail'), turn_no: nullInt(o, 'turn_no'),
        };
      case 'error':
        return { type: 'error', code: str(o, 'code') as 'lagged', detail: optStr(o, 'detail') };
      case 'pong':
        return { type: 'pong' };
      default:
        return null;
    }
  } catch (e) {
    if (e instanceof ParseError) return null;
    throw e;
  }
}
