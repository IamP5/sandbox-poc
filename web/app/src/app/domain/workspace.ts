import { diffStat, DiffLine, lineDiff } from './diff';
import { isSubagentCall, subagentWork, WorkRow } from './rows';
import { SessionState, timeline, TimelineItem } from './session';
import { between, duration } from './time';
import { DiffContent, ToolCall, ToolStatus } from './wire';

// What the session did to the workspace, as the side panel shows it: the files it changed, the files it touched,
// the subagents it started, and the commands it ran. Pure selectors over the session state the page already holds.

export const PANEL_TABS = ['changes', 'files', 'agents', 'tasks'] as const;
export type PanelTab = (typeof PANEL_TABS)[number];
export type DiffScope = { readonly kind: 'all' } | { readonly kind: 'turn'; readonly turn: number };
export type RunStatus = 'running' | 'done' | 'failed' | 'stopped';

/** One path, folded over every completed diff in scope, in timeline order. */
export interface FileChange {
  readonly path: string;
  /** added when the first diff in scope had no old text. */
  readonly status: 'added' | 'modified';
  readonly before: string | null;
  readonly after: string;
  readonly lines: readonly DiffLine[];
  readonly added: number;
  readonly removed: number;
  readonly truncated: boolean;
  readonly turns: readonly number[];
}

export type Touch = 'read' | 'modified' | 'added';

export type FileNode =
  | { readonly kind: 'dir'; readonly name: string; readonly path: string; readonly children: readonly FileNode[] }
  | { readonly kind: 'file'; readonly name: string; readonly path: string; readonly touch: Touch };

export interface AgentRun {
  readonly id: string;
  readonly title: string;
  readonly agentType: string;
  readonly prompt: string;
  /** The tool calls the subagent made, as the chat draws a work group; null until it makes one. */
  readonly work: WorkRow | null;
  readonly status: RunStatus;
  readonly turn: number | null;
  readonly startedAt: string;
  readonly doneAt: string | null;
  readonly output: string;
}

export interface CommandRun {
  readonly id: string;
  readonly command: string;
  readonly status: RunStatus;
  readonly background: boolean;
  readonly turn: number | null;
  readonly startedAt: string;
  readonly doneAt: string | null;
  readonly output: string;
}

type ToolItem = Extract<TimelineItem, { kind: 'tool' }>;

/**
 * Whether two states hold the same work for these selectors. Streaming text replaces the state on every token; this
 * lets a computed over it skip the line diffs until a tool call or a turn changes.
 */
export function sameWork(a: SessionState, b: SessionState): boolean {
  if (a.taskId !== b.taskId || a.runningTurn !== b.runningTurn || a.order.length !== b.order.length) return false;
  return a.order.every((id) => {
    const x = a.items[id];
    return x === b.items[id] || (x?.kind === 'text' && b.items[id]?.kind === 'text');
  });
}

const tools = (state: SessionState): ToolItem[] => timeline(state).filter((i): i is ToolItem => i.kind === 'tool');

// ------------------------------------------------------------------------------------------------- changes

// A failed or still-pending edit carries the diff it proposed, not one it made.
function diffs(state: SessionState, scope: DiffScope): { diff: DiffContent; turn: number | null }[] {
  return tools(state).flatMap((t) => {
    if (t.call.status !== 'completed' || (scope.kind === 'turn' && t.turn !== scope.turn)) return [];
    return t.call.content.flatMap((c) => (c.type === 'diff' ? [{ diff: c, turn: t.turn }] : []));
  });
}

export function changes(state: SessionState, scope: DiffScope): FileChange[] {
  const byPath = new Map<string, { first: DiffContent; last: DiffContent; truncated: boolean; turns: Set<number> }>();
  for (const { diff, turn } of diffs(state, scope)) {
    const seen = byPath.get(diff.path);
    const entry = seen ?? { first: diff, last: diff, truncated: false, turns: new Set<number>() };
    entry.last = diff;
    entry.truncated ||= diff.truncated;
    if (turn !== null) entry.turns.add(turn);
    if (!seen) byPath.set(diff.path, entry);
  }
  return [...byPath.entries()]
    .sort(([a], [b]) => a.localeCompare(b))
    .map(([path, e]) => {
      const lines = lineDiff(e.first.old_text, e.last.new_text);
      return {
        path, status: e.first.old_text === null ? 'added' : 'modified', before: e.first.old_text, after: e.last.new_text, lines,
        ...diffStat(lines), truncated: e.truncated, turns: [...e.turns].sort((a, b) => a - b),
      };
    });
}

export function changeTotals(changes: readonly FileChange[]): { files: number; added: number; removed: number } {
  return changes.reduce((t, c) => ({ files: t.files + 1, added: t.added + c.added, removed: t.removed + c.removed }), { files: 0, added: 0, removed: 0 });
}

/** The turns that changed a file, newest first. */
export function changedTurns(state: SessionState): number[] {
  const turns = new Set(diffs(state, { kind: 'all' }).flatMap((d) => (d.turn === null ? [] : [d.turn])));
  return [...turns].sort((a, b) => b - a);
}

// ------------------------------------------------------------------------------------------------- files

const TOUCH_RANK: Record<Touch, number> = { read: 0, modified: 1, added: 2 };

interface DirBuild {
  readonly dirs: Map<string, DirBuild & { readonly path: string }>;
  readonly files: Map<string, { readonly path: string; touch: Touch }>;
}

/** Every path a tool call named or changed, as a tree: dirs first, then files, and single-dir chains as one row. */
export function fileTree(state: SessionState): FileNode[] {
  const touched = new Map<string, Touch>();
  const touch = (path: string, t: Touch) => {
    const was = touched.get(path);
    if (was === undefined || TOUCH_RANK[t] > TOUCH_RANK[was]) touched.set(path, t);
  };
  for (const t of tools(state)) for (const path of t.call.locations) touch(path, 'read');
  for (const c of changes(state, { kind: 'all' })) touch(c.path, c.status);

  const root: DirBuild = { dirs: new Map(), files: new Map() };
  for (const [path, t] of touched) {
    const parts = path.split('/');
    let dir = root;
    for (let i = 0; i < parts.length - 1; i++) {
      const name = parts[i];
      if (!name) continue;
      let next = dir.dirs.get(name);
      if (!next) {
        next = { path: parts.slice(0, i + 1).join('/'), dirs: new Map(), files: new Map() };
        dir.dirs.set(name, next);
      }
      dir = next;
    }
    const name = parts[parts.length - 1];
    if (name) dir.files.set(name, { path, touch: t });
  }
  return nodes(root);
}

function nodes(dir: DirBuild): FileNode[] {
  const byName = (a: [string, unknown], b: [string, unknown]) => a[0].localeCompare(b[0]);
  const dirs = [...dir.dirs.entries()].sort(byName).map(([name, d]): FileNode => {
    let label = name;
    let at = d;
    // t3code's flattenEmptyDirectories: a dir whose only child is a dir shows as one `a/b` row.
    while (at.files.size === 0 && at.dirs.size === 1) {
      const [childName, child] = at.dirs.entries().next().value!;
      label = `${label}/${childName}`;
      at = child;
    }
    return { kind: 'dir', name: label, path: at.path, children: nodes(at) };
  });
  const files = [...dir.files.entries()].sort(byName).map(([name, f]): FileNode => ({ kind: 'file', name, path: f.path, touch: f.touch }));
  return [...dirs, ...files];
}

// ------------------------------------------------------------------------------------------------- runs

const RUN_STATUS: Record<ToolStatus, RunStatus> = {
  pending: 'running', awaiting_answer: 'running', in_progress: 'running', completed: 'done', failed: 'failed', cancelled: 'stopped',
};

type RunKind = 'agent' | 'command';

/** Which runs a tool call is: a subagent's Task/Agent call, or a command (`execute`). */
function runKind(call: ToolCall): RunKind | null {
  if (isSubagentCall(call)) return 'agent';
  if (call.kind === 'execute') return 'command';
  return null;
}

interface RunBase {
  readonly id: string;
  readonly status: RunStatus;
  readonly turn: number | null;
  readonly startedAt: string;
  readonly doneAt: string | null;
  readonly output: string;
}

// A call left unfinished when its turn ended (the runner died, the turn was stopped) will never finish.
function runBase(state: SessionState, t: ToolItem): RunBase {
  const live = RUN_STATUS[t.call.status] === 'running';
  const orphaned = live && (t.turn === null || t.turn !== state.runningTurn);
  const turnItem = t.turn === null ? undefined : state.items[`turn:${t.turn}`];
  const turnEnd = turnItem?.kind === 'turn' ? turnItem.finishedAt : null;
  const texts = t.call.content.flatMap((c) => (c.type === 'text' && c.text ? [c.text] : []));
  return {
    id: t.id, status: orphaned ? 'stopped' : RUN_STATUS[t.call.status], turn: t.turn, startedAt: t.at,
    doneAt: t.doneAt ?? (orphaned ? turnEnd : null), output: t.call.output || texts.join('\n\n'),
  };
}

/** Running first, then the newest first. */
function byRecency<T extends { readonly status: RunStatus }>(runs: T[]): T[] {
  return runs.map((r, i) => ({ r, i })).sort((a, b) => Number(b.r.status === 'running') - Number(a.r.status === 'running') || b.i - a.i).map(({ r }) => r);
}

/**
 * How long a run took, or has taken so far: "12s", "1m 05s". Empty when its end is not known, or when it was first
 * reported already finished, so its start is not known either.
 */
export function elapsed(run: { readonly status: RunStatus; readonly startedAt: string; readonly doneAt: string | null }, now: number): string {
  if (run.status !== 'running' && run.doneAt === run.startedAt) return '';
  const ms = run.status === 'running' ? between(run.startedAt, null, now) : run.doneAt ? between(run.startedAt, run.doneAt, now) : null;
  return ms === null ? '' : duration(ms);
}

const text = (v: unknown): string | null => (typeof v === 'string' && v ? v : null);

export function agents(state: SessionState): AgentRun[] {
  const work = subagentWork(state);
  return byRecency(tools(state).flatMap((t) => {
    if (runKind(t.call) !== 'agent') return [];
    const input = t.call.input;
    return [{
      ...runBase(state, t), title: text(input['description']) ?? t.call.title, agentType: text(input['subagent_type']) ?? '',
      prompt: text(input['prompt']) ?? '', work: work.get(t.call.tool_call_id) ?? null,
    }];
  }));
}

export function commands(state: SessionState): CommandRun[] {
  return byRecency(tools(state).flatMap((t) => {
    if (runKind(t.call) !== 'command') return [];
    return [{ ...runBase(state, t), command: t.call.input_summary || t.call.title, background: t.call.input['run_in_background'] === true }];
  }));
}
