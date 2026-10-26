import { apply, blockText, initialSession, openRequests, SessionState, timeline } from './session';
import { parseServerFrame, ServerFrame, TaskId } from './wire';

const TASK = 'tsk1' as TaskId;

// Frames are written as the server sends them (JSON text) and go through the boundary parser, like the socket.
function frame(raw: object): ServerFrame {
  const f = parseServerFrame(JSON.stringify(raw));
  if (f === null) throw new Error(`unparsed frame ${JSON.stringify(raw)}`);
  return f;
}

const fold = (frames: object[], from: SessionState = initialSession(TASK)): SessionState =>
  frames.map(frame).reduce(apply, from);

const taskView = (state = 'working') => ({
  id: TASK, run_id: 'run1', key: 'refunds', owner: 'alice', interactive: true, state, reason: '', attempt: 1,
  cancelling: false, closing: false, created_at: '2026-10-26T10:00:00Z', finished_at: null, branch: null,
  turns: [], terminal: { available: true, controller: null },
  caps: { follow_up: true, terminal: true, live: null }, result: null, blocker: null, needs: null,
});

const snapshot = (high_water: number, requests: object[] = []) => ({
  type: 'snapshot',
  snapshot: {
    task: taskView(), attempt: 1, caps: { modes: ['auto', 'ask', 'edits', 'plan'], steer: true, model_switch: true, questions: true, diffs: true, usage: true, reload: true, deny_reason: 'native' },
    settings: { mode: 'auto', model: null }, settings_rev: 1, settings_applied_rev: 1, running_turn: 1, queued_turns: [],
    requests, missed_steers: [], driver: { actor: 'alice', until: null, you: 'driver' }, high_water,
  },
});

let nextId = 0;
const ev = (event: string, data: object, id = ++nextId, turn_no: number | null = 1) =>
  ({ type: 'event', id, attempt: 1, turn_no, ts: '2026-10-26T10:00:01Z', event, data });

const permission = { request_id: 'r1', kind: 'permission', title: 'Write src/refunds.py', tool_call_id: 'tc1', tool_kind: 'edit', rule_prefix: 'src/refunds.py', options: [{ option_id: 'yes', kind: 'allow_once', label: 'Allow' }, { option_id: 'no', kind: 'reject_once', label: 'Reject' }] };

const textOf = (s: SessionState, stream: string) => {
  const item = s.items[`text:${stream}`];
  return item?.kind === 'text' ? blockText(item.chars) : undefined;
};

describe('session reducer', () => {
  beforeEach(() => (nextId = 0));

  it('merges deltas and durable chunks of one block by code point offset, without doubling', () => {
    const s = fold([
      { type: 'delta', attempt: 1, turn_no: 1, stream: 'm:1', kind: 'text', offset: 0, text: 'Hé😀 ' },
      { type: 'delta', attempt: 1, turn_no: 1, stream: 'm:1', kind: 'text', offset: 4, text: 'there' },
      ev('agent.text', { stream: 'm:1', offset: 0, text: 'Hé😀 there', final: false }),
      ev('agent.text', { stream: 'm:1', offset: 9, text: '!', final: true }),
    ]);
    expect(textOf(s, 'm:1')).toBe('Hé😀 there!');
    expect(timeline(s).filter((i) => i.kind === 'text')).toHaveLength(1);
  });

  it('shows a gap left by a lost delta as one ellipsis until the durable chunk fills it', () => {
    const gappy = fold([
      { type: 'delta', attempt: 1, turn_no: 1, stream: 'm:1', kind: 'text', offset: 0, text: 'ab' },
      { type: 'delta', attempt: 1, turn_no: 1, stream: 'm:1', kind: 'text', offset: 5, text: 'fg' },
    ]);
    expect(textOf(gappy, 'm:1')).toBe('ab…fg');
    expect(textOf(fold([ev('agent.text', { stream: 'm:1', offset: 0, text: 'abcdefg', final: true })], gappy), 'm:1')).toBe('abcdefg');
  });

  it('keeps thoughts apart from the reply', () => {
    const s = fold([
      { type: 'delta', attempt: 1, turn_no: 1, stream: 'm:t', kind: 'thought', offset: 0, text: 'hmm' },
      { type: 'delta', attempt: 1, turn_no: 1, stream: 'm:a', kind: 'text', offset: 0, text: 'done' },
    ]);
    expect(timeline(s).map((i) => (i.kind === 'text' ? i.role : i.kind))).toEqual(['thought', 'assistant']);
  });

  it('upserts a tool call by tool_call_id, the latest one being the truth, in its first position', () => {
    const s = fold([
      ev('agent.tool_call', { tool_call_id: 'tc1', title: 'Run pytest', kind: 'execute', status: 'in_progress', input_summary: 'python -m pytest -q' }),
      ev('agent.text', { stream: 'm:2', offset: 0, text: 'running', final: true }),
      ev('agent.tool_call', { tool_call_id: 'tc1', title: 'Run pytest', kind: 'execute', status: 'completed', input_summary: 'python -m pytest -q', output: '3 passed' }),
    ]);
    const items = timeline(s);
    expect(items.map((i) => i.kind)).toEqual(['tool', 'text']);
    const tool = s.items['tool:tc1'];
    expect(tool?.kind === 'tool' && [tool.call.status, tool.call.output]).toEqual(['completed', '3 passed']);
  });

  it('keeps a tool call\'s raw input, and the time it first finished', () => {
    const at = (ts: string, data: object) => ({ ...ev('agent.tool_call', data), ts });
    const call = { tool_call_id: 'tc1', title: 'Explore', kind: 'other', input: { subagent_type: 'Explore', prompt: 'look' } };
    const s = fold([
      at('2026-10-26T10:00:01Z', { ...call, status: 'in_progress' }),
      at('2026-10-26T10:00:09Z', { ...call, status: 'completed' }),
      at('2026-10-26T10:00:30Z', { ...call, status: 'completed', output: 'found it' }),
    ]);
    const tool = s.items['tool:tc1'];
    expect(tool?.kind === 'tool' && [tool.call.input, tool.at, tool.doneAt]).toEqual([
      { subagent_type: 'Explore', prompt: 'look' }, '2026-10-26T10:00:01Z', '2026-10-26T10:00:09Z',
    ]);
    const odd = fold([ev('agent.tool_call', { tool_call_id: 'tc2', title: 'x', kind: 'other', status: 'pending', input: ['not', 'an', 'object'] })]);
    const t2 = odd.items['tool:tc2'];
    expect(t2?.kind === 'tool' && [t2.call.input, t2.doneAt]).toEqual([{}, null]);
  });

  it('opens a permission request live and closes it when it is resolved', () => {
    const opened = fold([snapshot(0), { type: 'synced', high_water: 0 }, ev('request.opened', permission)]);
    expect(openRequests(opened).map((r) => r.request.request_id)).toEqual(['r1']);
    const resolved = fold([ev('request.resolved', { request_id: 'r1', outcome: 'allowed', option_id: 'yes', by: 'person', answer_id: 'c1', actor: 'alice' })], opened);
    expect(openRequests(resolved)).toEqual([]);
    const item = resolved.items['request:r1'];
    expect(item?.kind === 'request' && item.resolution).toEqual({ outcome: 'allowed', by: 'person', actor: 'alice' });
  });

  it('during catch-up, keeps open only the requests the snapshot lists as pending', () => {
    const s = fold([
      snapshot(3, [{ ...permission, request_id: 'r2', attempt: 1, turn_no: 1, opened_at: '', deadline: null, fate: 'pending' }]),
      ev('request.opened', permission, 1),
      ev('request.opened', { ...permission, request_id: 'r2' }, 2),
      { type: 'synced', high_water: 3 },
    ]);
    expect(openRequests(s).map((r) => r.request.request_id)).toEqual(['r2']);
    expect(s.items['request:r1']?.kind === 'request' && s.items['request:r1'].status).toBe('expired');
  });

  it('shows a pending request whose opening was skipped by a lagged catch-up', () => {
    const s = fold([
      snapshot(500, [{ ...permission, attempt: 1, turn_no: 1, opened_at: '', deadline: null, fate: 'pending' }]),
      { type: 'error', code: 'lagged', detail: 'more than 1000 events behind' },
      { type: 'synced', high_water: 500 },
    ]);
    expect(openRequests(s).map((r) => r.request.request_id)).toEqual(['r1']);
    expect(s.cursor).toBe(500);
  });

  it('replaying the same snapshot and events after a reconnect changes nothing', () => {
    const frames = [
      snapshot(4),
      ev('user.message', { source: 'turn', actor: 'alice', text: 'Add refunds' }, 1),
      ev('turn.started', { instruction: 'Add refunds' }, 2),
      ev('agent.text', { stream: 'm:1', offset: 0, text: 'On it.', final: true }, 3),
      ev('agent.tool_call', { tool_call_id: 'tc1', title: 'Write', kind: 'edit', status: 'completed' }, 4),
      { type: 'synced', high_water: 4 },
    ];
    const once = fold(frames);
    const twice = fold(frames, once);
    expect(timeline(twice)).toEqual(timeline(once));
    expect(twice.cursor).toBe(4);
  });

  it('resumes from its cursor: an event at or below it is dropped, a later one applies', () => {
    const s = fold([snapshot(2), ev('user.message', { source: 'turn', actor: 'alice', text: 'one' }, 2), { type: 'synced', high_water: 2 }]);
    const again = fold([ev('user.message', { source: 'steer', steer_id: 's1', actor: 'alice', text: 'old' }, 1), ev('user.message', { source: 'steer', steer_id: 's2', actor: 'alice', text: 'new' }, 3)], s);
    expect(timeline(again).filter((i) => i.kind === 'user').map((i) => (i.kind === 'user' ? i.text : ''))).toEqual(['one', 'new']);
    expect(again.cursor).toBe(3);
  });

  it('tracks the running turn and records how it finished', () => {
    const s = fold([ev('turn.started', {}, 1, 2), ev('turn.finished', { status: 'interrupted', reason: 'stopped by alice', files_changed: 1 }, 2, 2)]);
    expect(s.runningTurn).toBeNull();
    const turn = s.items['turn:2'];
    expect(turn?.kind === 'turn' && [turn.status, turn.filesChanged]).toEqual(['interrupted', 1]);
  });

  it('turns a refused receipt into a banner and keeps the thread', () => {
    const s = fold([{ type: 'receipt', id: 'c1', ok: false, error: 'not_running', detail: '' }]);
    expect(s.banner?.tone).toBe('error');
    expect(s.order).toEqual([]);
  });

  it('records agent commands, mode, title and usage from the new event kinds', () => {
    const s = fold([
      ev('agent.commands', { commands: [{ name: 'review', description: 'Review the diff', hint: null }] }),
      ev('agent.mode', { mode_id: 'acceptEdits' }),
      ev('agent.session_info', { title: 'Refunds module' }),
      ev('agent.usage', { used: 84000, size: 200000 }),
    ]);
    expect(s.commands.map((c) => c.name)).toEqual(['review']);
    expect([s.agentMode, s.title, s.usage?.used, s.usage?.size]).toEqual(['acceptEdits', 'Refunds module', 84000, 200000]);
  });
});
