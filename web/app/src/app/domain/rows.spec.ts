import { rows } from './rows';
import { apply, initialSession } from './session';
import { parseServerFrame, TaskId } from './wire';

let id = 0;
const ev = (event: string, data: object, turn_no = 1, ts = '2026-10-26T10:00:00Z') =>
  parseServerFrame(JSON.stringify({ type: 'event', id: ++id, attempt: 1, turn_no, ts, event, data }))!;
const tool = (tool_call_id: string, kind: string, status = 'completed', extra: object = {}) =>
  ev('agent.tool_call', { tool_call_id, title: tool_call_id, kind, status, ...extra });

describe('timeline rows', () => {
  it('collapses a finished turn into one work summary and closes it with how long it took', () => {
    const s = [
      ev('turn.started', {}, 1, '2026-10-26T10:00:00Z'),
      ev('user.message', { source: 'turn', actor: 'alice', text: 'Add refunds' }),
      tool('a', 'read'), tool('b', 'read'), tool('c', 'execute'), tool('d', 'edit'), tool('e', 'fetch'),
      ev('agent.text', { stream: 'm:1', offset: 0, text: 'Done.', final: true }),
      ev('turn.finished', { status: 'succeeded', reason: '', files_changed: 2 }, 1, '2026-10-26T10:01:12Z'),
      ev('user.message', { source: 'turn', actor: 'alice', text: 'Thanks' }, 2),
    ].reduce(apply, initialSession('t' as TaskId));
    const r = rows(s, Date.parse('2026-10-26T10:05:00Z'));
    expect(r.map((x) => x.kind)).toEqual(['user', 'work', 'assistant', 'turn-end', 'user']);
    expect(r[1]?.kind === 'work' && r[1].summary).toBe('Read 2 files, ran 1 command, and performed 2 other actions');
    expect(r[3]?.kind === 'turn-end' && r[3].text).toBe('Worked for 1m 12s · 2 files changed');
  });

  it('folds a subagent\'s calls under the call that started it, and keeps a call of an unknown parent', () => {
    const s = [
      ev('turn.started', {}),
      tool('task', 'think', 'in_progress', { title: 'Find refunds', input: { subagent_type: 'Explore' } }),
      tool('r1', 'read', 'completed', { parent_tool_call_id: 'task' }),
      tool('c1', 'execute', 'in_progress', { parent_tool_call_id: 'task' }),
      tool('lost', 'read', 'completed', { parent_tool_call_id: 'gone' }),
    ].reduce(apply, initialSession('t' as TaskId));
    const [work, ...rest] = rows(s, 0);
    expect(rest).toEqual([]);
    expect(work?.kind === 'work' && work.entries.map((e) => e.id)).toEqual(['tool:task', 'tool:lost']);
    expect(work?.kind === 'work' && work.summary).toBe('Ran 1 subagent and read 1 file');
    const task = work?.kind === 'work' ? work.entries[0] : undefined;
    const nested = task?.kind === 'tool' ? task.work : null;
    expect([task?.icon, nested?.entries.map((e) => e.id), nested?.live]).toEqual(['agent', ['tool:r1', 'tool:c1'], true]);
  });

  it('labels the running tool with what it is doing', () => {
    const s = [ev('turn.started', {}), tool('pytest', 'execute', 'in_progress')].reduce(apply, initialSession('t' as TaskId));
    const work = rows(s, 0)[0];
    expect(work?.kind === 'work' && [work.live, work.summary]).toEqual([true, 'Running pytest']);
  });
});
