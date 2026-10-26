import { blockText, Resolution, SessionState, timeline, TimelineItem } from './session';
import { between, duration } from './time';
import { PlanEntry, RequestInfo, ToolCall, ToolKind } from './wire';

// The timeline as the chat view draws it, t3code-style: user bubbles, assistant prose, and the agent's work
// (tools, thoughts, requests) gathered into work groups that collapse to one summary line once finished.

export type WorkIcon = 'read' | 'edit' | 'command' | 'search' | 'web' | 'tool' | 'agent' | 'reasoning' | 'question' | 'error';

export type WorkEntry =
  | { readonly kind: 'tool'; readonly id: string; readonly icon: WorkIcon; readonly label: string; readonly failed: boolean; readonly running: boolean; readonly call: ToolCall; readonly work: WorkRow | null }
  | { readonly kind: 'thought'; readonly id: string; readonly icon: 'reasoning'; readonly label: string; readonly failed: false; readonly running: boolean; readonly text: string }
  | { readonly kind: 'request'; readonly id: string; readonly icon: 'question'; readonly label: string; readonly failed: boolean; readonly running: boolean; readonly request: RequestInfo; readonly outcome: string };

export type Row =
  | { readonly kind: 'user'; readonly id: string; readonly text: string; readonly label: string; readonly at: string }
  | { readonly kind: 'assistant'; readonly id: string; readonly text: string; readonly streaming: boolean; readonly at: string }
  | { readonly kind: 'work'; readonly id: string; readonly entries: readonly WorkEntry[]; readonly live: boolean; readonly summary: string; readonly icon: WorkIcon }
  | { readonly kind: 'plan'; readonly id: string; readonly entries: readonly PlanEntry[]; readonly done: number }
  | { readonly kind: 'turn-end'; readonly id: string; readonly text: string; readonly failed: boolean }
  | { readonly kind: 'notice'; readonly id: string; readonly tone: 'info' | 'error'; readonly text: string };

export type WorkRow = Extract<Row, { kind: 'work' }>;
type ToolItem = Extract<TimelineItem, { kind: 'tool' }>;

const ICON: Record<ToolKind, WorkIcon> = {
  read: 'read', edit: 'edit', delete: 'edit', move: 'edit', search: 'search', execute: 'command', think: 'reasoning', fetch: 'web', other: 'tool',
};

type Category = 'read' | 'edit' | 'command' | 'web' | 'search' | 'tool' | 'agent' | 'reasoning' | 'question';
const CATEGORY_COPY: Record<Category, (n: number) => string> = {
  read: (n) => `Read ${n} file${n === 1 ? '' : 's'}`,
  edit: (n) => `Changed ${n} file${n === 1 ? '' : 's'}`,
  command: (n) => `Ran ${n} command${n === 1 ? '' : 's'}`,
  web: (n) => `Searched the web ${n} time${n === 1 ? '' : 's'}`,
  search: (n) => `Searched code ${n} time${n === 1 ? '' : 's'}`,
  tool: (n) => `Used ${n} tool${n === 1 ? '' : 's'}`,
  agent: (n) => `Ran ${n} subagent${n === 1 ? '' : 's'}`,
  reasoning: (n) => (n === 1 ? 'Thought' : `Thought (×${n})`),
  question: (n) => `Answered ${n} request${n === 1 ? '' : 's'}`,
};

const VERB: Record<ToolKind, string> = {
  read: 'Reading', edit: 'Editing', delete: 'Deleting', move: 'Moving', search: 'Searching', execute: 'Running', think: 'Thinking', fetch: 'Fetching', other: 'Using',
};

function category(e: WorkEntry): Category {
  if (e.kind === 'thought') return 'reasoning';
  if (e.kind === 'request') return 'question';
  const icon = e.icon;
  return icon === 'error' ? 'tool' : (icon as Category);
}

/** "Read 2 files and ran 3 commands", "Changed 1 file, ran 2 commands, and performed 3 other actions". */
export function summarize(entries: readonly WorkEntry[]): string {
  const counts = new Map<Category, number>();
  for (const e of entries) counts.set(category(e), (counts.get(category(e)) ?? 0) + 1);
  if (counts.size === 1 && counts.has('reasoning')) return CATEGORY_COPY.reasoning(counts.get('reasoning') ?? 0);
  counts.delete('reasoning');
  const ranked = [...counts.entries()].sort((a, b) => b[1] - a[1]);
  const parts = ranked.slice(0, 2).map(([c, n]) => CATEGORY_COPY[c](n));
  const rest = ranked.slice(2).reduce((sum, [, n]) => sum + n, 0);
  if (rest > 0) parts.push(`Performed ${rest} other action${rest === 1 ? '' : 's'}`);
  const lower = parts.map((p, i) => (i === 0 ? p : p.charAt(0).toLowerCase() + p.slice(1)));
  if (lower.length <= 1) return lower[0] ?? '';
  if (lower.length === 2) return `${lower[0]} and ${lower[1]}`;
  return `${lower.slice(0, -1).join(', ')}, and ${lower[lower.length - 1]}`;
}

function outcomeText(status: string, r: Resolution | null): string {
  if (r) {
    const who = r.by === 'person' ? (r.actor ?? 'a person') : r.by === 'turn_end' ? 'the turn ending' : r.by;
    return `${r.outcome} by ${who}`;
  }
  return status === 'open' ? 'waiting for you' : status === 'answered' ? 'answer sent' : 'no longer open';
}

/** Claude Code's Task/Agent tool, which starts a subagent, carries `subagent_type`. */
export function isSubagentCall(call: ToolCall): boolean {
  return typeof call.input['subagent_type'] === 'string';
}

function toolEntry(item: ToolItem, running: boolean, work: WorkRow | null): WorkEntry {
  const failed = item.call.status === 'failed';
  const live = item.call.status === 'in_progress' || item.call.status === 'pending' || item.call.status === 'awaiting_answer';
  const label = live && running ? `${VERB[item.call.kind]} ${item.call.title}` : item.call.title || item.call.input_summary || item.call.kind;
  const icon = failed ? 'error' : isSubagentCall(item.call) ? 'agent' : ICON[item.call.kind];
  return { kind: 'tool', id: item.id, icon, label, failed, running: live && running, call: item.call, work };
}

function workRow(entries: readonly WorkEntry[]): WorkRow {
  const last = entries[entries.length - 1];
  return {
    kind: 'work', id: `work:${entries[0]?.id}`, entries, live: entries.some((e) => e.running && e.kind !== 'request'),
    summary: entries.length === 1 && last ? last.label : summarize(entries), icon: entries.length === 1 && last ? last.icon : 'tool',
  };
}

const isRunning = (state: SessionState, item: TimelineItem) => item.turn !== null && item.turn === state.runningTurn;

/**
 * Each subagent's own tool calls as one work row, by the tool_call_id of the call that started it. A call whose
 * parent is not in the timeline stays the session's own, so nothing the agent did goes unshown.
 */
export function subagentWork(state: SessionState, items: readonly TimelineItem[] = timeline(state)): Map<string, WorkRow> {
  const calls = new Set(items.flatMap((i) => (i.kind === 'tool' ? [i.call.tool_call_id] : [])));
  const byParent = new Map<string, WorkEntry[]>();
  for (const item of items) {
    const parent = item.kind === 'tool' ? item.call.parent_tool_call_id : null;
    if (item.kind !== 'tool' || parent === null || !calls.has(parent)) continue;
    const entries = byParent.get(parent) ?? [];
    entries.push(toolEntry(item, isRunning(state, item), null));
    byParent.set(parent, entries);
  }
  return new Map([...byParent].map(([parent, entries]) => [parent, workRow(entries)]));
}

function workEntry(item: TimelineItem, running: boolean, nested: ReadonlyMap<string, WorkRow>): WorkEntry | null {
  switch (item.kind) {
    case 'tool':
      return toolEntry(item, running, nested.get(item.call.tool_call_id) ?? null);
    case 'text':
      if (item.role !== 'thought') return null;
      return { kind: 'thought', id: item.id, icon: 'reasoning', label: running && !item.final ? 'Thinking' : 'Thought', failed: false, running: running && !item.final, text: blockText(item.chars) };
    case 'request': {
      const prefix = item.request.kind === 'question' ? 'Question' : 'Approval';
      return {
        kind: 'request', id: item.id, icon: 'question', label: `${prefix}: ${item.request.title}`, failed: item.resolution?.outcome === 'denied',
        running: item.status === 'open', request: item.request, outcome: outcomeText(item.status, item.resolution),
      };
    }
    default:
      return null;
  }
}

function turnEnd(item: Extract<TimelineItem, { kind: 'turn' }>, now: number): Row | null {
  if (item.status === null) return null;
  const took = between(item.startedAt, item.finishedAt, now);
  const d = took === null ? '' : duration(took);
  const files = item.filesChanged ? ` · ${item.filesChanged} file${item.filesChanged === 1 ? '' : 's'} changed` : '';
  const why = item.reason ? `: ${item.reason}` : '';
  const text =
    item.status === 'succeeded' ? `Worked for ${d || 'a moment'}${files}`
      : item.status === 'interrupted' ? `You stopped after ${d || 'a moment'}${files}`
        : item.status === 'blocked' ? `Blocked${why}`
          : `Turn ${item.turn} ${item.status.replace('_', ' ')}${why}${files}`;
  return { kind: 'turn-end', id: item.id, text, failed: !['succeeded', 'interrupted'].includes(item.status) };
}

export function rows(state: SessionState, now: number): Row[] {
  const out: Row[] = [];
  let group: WorkEntry[] = [];
  let groupTurn: number | null = null;
  const flush = () => {
    if (group.length === 0) return;
    out.push(workRow(group));
    group = [];
  };
  // A turn's item sits where it started; its closing line belongs after the last thing the turn did.
  const ends: Row[] = [];
  let endTurn = -1;
  const closeTurns = (turn: number | null) => {
    if (turn === null || turn <= endTurn || ends.length === 0) return;
    flush();
    out.push(...ends.splice(0));
  };
  const items = timeline(state);
  // A subagent's calls fold under the call that started it.
  const nested = subagentWork(state, items);
  for (const item of items) {
    if (item.kind === 'tool' && item.call.parent_tool_call_id !== null && nested.has(item.call.parent_tool_call_id)) continue;
    closeTurns(item.turn);
    const running = isRunning(state, item);
    const entry = workEntry(item, running, nested);
    if (entry) {
      // Requests stand alone: a person's answer is worth its own line. Work never spans turns.
      if (entry.kind === 'request' || groupTurn !== item.turn) flush();
      group.push(entry);
      groupTurn = item.turn;
      if (entry.kind === 'request') flush();
      continue;
    }
    if (item.kind === 'turn') {
      const end = turnEnd(item, now);
      if (end) {
        ends.push(end);
        endTurn = Math.max(endTurn, item.turn);
      }
      continue;
    }
    flush();
    switch (item.kind) {
      case 'user':
        out.push({ kind: 'user', id: item.id, text: item.text, label: item.source === 'steer' ? `${item.actor} · steer` : item.actor, at: item.at });
        break;
      case 'text':
        out.push({ kind: 'assistant', id: item.id, text: blockText(item.chars), streaming: running && !item.final, at: item.at });
        break;
      case 'plan':
        out.push({ kind: 'plan', id: item.id, entries: item.entries, done: item.entries.filter((e) => e.status === 'completed').length });
        break;
      case 'notice':
        out.push({ kind: 'notice', id: item.id, tone: item.tone, text: item.text });
        break;
    }
  }
  flush();
  out.push(...ends);
  return out;
}

