import { openRequests, SessionState } from './session';
import { TaskPhase } from './wire';

// The one status word the sidebar shows per session, t3code-style, in priority order.
export type StatusKind = 'approval' | 'input' | 'sign_in' | 'working' | 'blocked' | 'failed' | 'done' | 'idle';

export interface SessionStatus {
  readonly kind: StatusKind;
  readonly label: string;
  /** For working: when it started, so the label can tick. */
  readonly since: string | null;
}

const FAILED: ReadonlySet<TaskPhase> = new Set(['failed', 'timed_out', 'cancelled']);

/**
 * From the list row, and from the live thread when this page holds one (fresher: it knows whether an open request
 * is a question, and when the running turn started).
 */
export function sessionStatus(
  row: { state: TaskPhase; needs: 'answer' | null; updated_at: string },
  live: SessionState | null,
): SessionStatus {
  const state = live?.task?.state ?? row.state;
  const open = live?.synced ? openRequests(live) : [];
  const needs = live?.synced ? (open.length > 0 ? 'answer' : null) : (live?.task?.needs ?? row.needs);
  if (needs === 'answer') {
    const question = open.length > 0 && open.every((r) => r.request.kind === 'question');
    return question ? { kind: 'input', label: 'Input', since: null } : { kind: 'approval', label: 'Approval', since: null };
  }
  if (state === 'awaiting_credential') return { kind: 'sign_in', label: 'Needs sign-in', since: null };
  if (state === 'working' || state === 'starting' || state === 'queued') {
    const turn = live?.runningTurn != null ? live.items[`turn:${live.runningTurn}`] : undefined;
    const since = turn?.kind === 'turn' && turn.startedAt ? turn.startedAt : row.updated_at;
    return { kind: 'working', label: 'Working', since };
  }
  if (state === 'blocked') return { kind: 'blocked', label: 'Blocked', since: null };
  if (FAILED.has(state)) return { kind: 'failed', label: state === 'cancelled' ? 'Cancelled' : 'Failed', since: null };
  if (state === 'succeeded' || state === 'closing') return { kind: 'done', label: 'Done', since: null };
  return { kind: 'idle', label: 'Idle', since: null };
}
