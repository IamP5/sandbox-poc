import { apply, initialSession, SessionState } from './session';
import { parseServerFrame, ServerFrame, TaskId } from './wire';
import { agents, changedTurns, changes, changeTotals, commands, elapsed, fileTree, FileNode, sameWork } from './workspace';

const TASK = 'tsk1' as TaskId;

function frame(raw: object): ServerFrame {
  const f = parseServerFrame(JSON.stringify(raw));
  if (f === null) throw new Error(`unparsed frame ${JSON.stringify(raw)}`);
  return f;
}

const fold = (frames: object[]): SessionState => frames.map(frame).reduce(apply, initialSession(TASK));

let nextId = 0;
const ev = (event: string, data: object, turn_no: number | null = 1, ts = '2026-10-26T10:00:01Z') =>
  ({ type: 'event', id: ++nextId, attempt: 1, turn_no, ts, event, data });

const tool = (id: string, extra: object, turn = 1, ts?: string) =>
  ev('agent.tool_call', { tool_call_id: id, title: id, kind: 'other', status: 'completed', ...extra }, turn, ts);
const edit = (id: string, path: string, old_text: string | null, new_text: string, turn = 1, status = 'completed') =>
  tool(id, { kind: 'edit', status, locations: [path], content: [{ type: 'diff', path, old_text, new_text, truncated: false }] }, turn);
const turnStarted = (turn: number) => ev('turn.started', {}, turn);
const turnFinished = (turn: number, ts = '2026-10-26T10:05:00Z') =>
  ev('turn.finished', { status: 'succeeded', reason: '', files_changed: 0, verification_passed: null }, turn, ts);

const shape = (nodes: readonly FileNode[]): unknown[] =>
  nodes.map((n) => (n.kind === 'dir' ? { [n.name]: shape(n.children) } : `${n.name}:${n.touch}`));

describe('workspace selectors', () => {
  beforeEach(() => (nextId = 0));

  it('folds two edits of one file into one change, from the first before to the last after', () => {
    const s = fold([
      edit('e1', 'src/a.ts', 'one\ntwo\n', 'one\nTWO\n', 1),
      edit('e2', 'src/a.ts', 'one\nTWO\n', 'one\nTWO\nthree\n', 2),
    ]);
    const [change, ...rest] = changes(s, { kind: 'all' });
    expect(rest).toEqual([]);
    expect(change).toMatchObject({ path: 'src/a.ts', status: 'modified', before: 'one\ntwo\n', after: 'one\nTWO\nthree\n', added: 2, removed: 1, turns: [1, 2] });
    expect(changeTotals(changes(s, { kind: 'all' }))).toEqual({ files: 1, added: 2, removed: 1 });
  });

  it('scopes changes to one turn, and lists the changing turns newest first', () => {
    const s = fold([
      edit('e1', 'src/a.ts', 'a', 'b', 1),
      edit('e2', 'src/b.ts', null, 'new', 2),
      edit('e3', 'src/a.ts', 'b', 'c', 3),
    ]);
    expect(changedTurns(s)).toEqual([3, 2, 1]);
    const turn3 = changes(s, { kind: 'turn', turn: 3 });
    expect(turn3.map((c) => [c.path, c.before, c.after])).toEqual([['src/a.ts', 'b', 'c']]);
    expect(changes(s, { kind: 'all' }).map((c) => c.path)).toEqual(['src/a.ts', 'src/b.ts']);
  });

  it('marks a file added when its first diff in scope had no old text, and modified otherwise', () => {
    const s = fold([edit('e1', 'new.ts', null, 'x', 1), edit('e2', 'new.ts', 'x', 'y', 2), edit('e3', 'old.ts', 'p', 'q', 1)]);
    expect(changes(s, { kind: 'all' }).map((c) => [c.path, c.status])).toEqual([['new.ts', 'added'], ['old.ts', 'modified']]);
    expect(changes(s, { kind: 'turn', turn: 2 }).map((c) => [c.path, c.status])).toEqual([['new.ts', 'modified']]);
  });

  it('leaves out the diff of an edit that failed or is still waiting', () => {
    const s = fold([turnStarted(1), edit('e1', 'a.ts', 'a', 'b', 1, 'failed'), edit('e2', 'b.ts', 'a', 'b', 1, 'in_progress')]);
    expect(changes(s, { kind: 'all' })).toEqual([]);
    expect(changedTurns(s)).toEqual([]);
  });

  it('builds the file tree with the strongest touch per path, dirs first, and single-dir chains collapsed', () => {
    const s = fold([
      tool('r1', { kind: 'read', locations: ['src/app/domain/session.ts', 'README.md'] }),
      tool('r2', { kind: 'read', locations: ['src/app/domain/wire.ts'] }),
      edit('e1', 'src/app/domain/wire.ts', 'a', 'b'),
      edit('e2', 'src/app/domain/new.ts', null, 'n'),
      edit('e3', 'src/app/domain/new.ts', 'n', 'm'),
      tool('r3', { kind: 'read', locations: ['src/app/domain/new.ts', 'docs/guide/intro.md', 'docs/notes.md'] }),
    ]);
    expect(shape(fileTree(s))).toEqual([
      { docs: [{ guide: ['intro.md:read'] }, 'notes.md:read'] },
      { 'src/app/domain': ['new.ts:added', 'session.ts:read', 'wire.ts:modified'] },
      'README.md:read',
    ]);
    const src = fileTree(s)[1];
    expect(src?.kind === 'dir' && [src.path, src.children[0]?.path]).toEqual(['src/app/domain', 'src/app/domain/new.ts']);
  });

  it('classifies a call with subagent_type as an agent run and an execute call as a command', () => {
    const s = fold([
      turnStarted(1),
      tool('task', { title: 'Task', status: 'in_progress', input: { subagent_type: 'Explore', description: 'Find the refund code', prompt: 'Look for refunds' } }),
      tool('bash', { kind: 'execute', status: 'in_progress', input_summary: 'npm run dev', input: { command: 'npm run dev', run_in_background: true } }),
      tool('read', { kind: 'read', input: { file_path: 'a.ts' } }),
      tool('typed', { kind: 'execute', input: { subagent_type: 7 } }),
    ]);
    expect(agents(s)).toEqual([{
      id: 'tool:task', title: 'Find the refund code', agentType: 'Explore', prompt: 'Look for refunds', work: null, status: 'running', turn: 1,
      startedAt: '2026-10-26T10:00:01Z', doneAt: null, output: '',
    }]);
    expect(commands(s).map((c) => [c.id, c.command, c.background, c.status])).toEqual([
      ['tool:bash', 'npm run dev', true, 'running'],
      ['tool:typed', 'typed', false, 'done'],
    ]);
  });

  it('nests each subagent\'s own calls under its run, in the order it made them', () => {
    const s = fold([
      turnStarted(1),
      tool('t1', { status: 'in_progress', input: { subagent_type: 'Explore', description: 'Find refunds' } }),
      tool('t2', { status: 'completed', input: { subagent_type: 'Plan', description: 'Plan it' } }),
      tool('r1', { kind: 'read', title: 'Read refunds.py', parent_tool_call_id: 't1' }),
      tool('own', { kind: 'read', title: 'Read README.md' }),
      tool('g1', { kind: 'search', title: 'grep refund', parent_tool_call_id: 't1' }),
      tool('c1', { kind: 'execute', title: 'make plan', parent_tool_call_id: 't2' }),
    ]);
    const work = new Map(agents(s).map((a) => [a.id, a.work?.entries.map((e) => e.label)]));
    expect(work).toEqual(new Map([['tool:t1', ['Read refunds.py', 'grep refund']], ['tool:t2', ['make plan']]]));
    expect(agents(s)[0]?.work?.summary).toBe('Read 1 file and searched code 1 time');
    expect(commands(s).map((c) => c.id)).toEqual(['tool:c1']);
  });

  it('orders runs running first, then newest first, and maps tool status to run status', () => {
    const s = fold([
      turnStarted(1),
      tool('c1', { kind: 'execute', status: 'completed' }, 1, '2026-10-26T10:00:01Z'),
      tool('c2', { kind: 'execute', status: 'in_progress' }, 1, '2026-10-26T10:00:02Z'),
      tool('c3', { kind: 'execute', status: 'failed' }, 1, '2026-10-26T10:00:03Z'),
      tool('c4', { kind: 'execute', status: 'cancelled' }, 1, '2026-10-26T10:00:04Z'),
      tool('c5', { kind: 'execute', status: 'pending' }, 1, '2026-10-26T10:00:05Z'),
    ]);
    expect(commands(s).map((c) => [c.id, c.status])).toEqual([
      ['tool:c5', 'running'], ['tool:c2', 'running'], ['tool:c4', 'stopped'], ['tool:c3', 'failed'], ['tool:c1', 'done'],
    ]);
    expect(commands(s).find((c) => c.id === 'tool:c1')?.doneAt).toBe('2026-10-26T10:00:01Z');
  });

  it('counts a run its turn left unfinished as stopped, ended when the turn did', () => {
    const s = fold([turnStarted(1), tool('c1', { kind: 'execute', status: 'in_progress' }), turnFinished(1, '2026-10-26T10:05:00Z')]);
    expect(commands(s).map((c) => [c.status, c.doneAt])).toEqual([['stopped', '2026-10-26T10:05:00Z']]);
  });

  it('reads elapsed time from the clock while running and from doneAt once finished', () => {
    const now = Date.parse('2026-10-26T10:01:05Z');
    expect(elapsed({ status: 'running', startedAt: '2026-10-26T10:00:00Z', doneAt: null }, now)).toBe('1m 05s');
    expect(elapsed({ status: 'done', startedAt: '2026-10-26T10:00:00Z', doneAt: '2026-10-26T10:00:12Z' }, now)).toBe('12s');
    expect(elapsed({ status: 'stopped', startedAt: '2026-10-26T10:00:00Z', doneAt: null }, now)).toBe('');
    expect(elapsed({ status: 'done', startedAt: '2026-10-26T10:00:00Z', doneAt: '2026-10-26T10:00:00Z' }, now)).toBe('');
  });

  it('treats a streamed token as the same work, and a tool call update as new work', () => {
    const base = fold([turnStarted(1), tool('c1', { kind: 'execute', status: 'in_progress' })]);
    const streamed = [frame({ type: 'delta', attempt: 1, turn_no: 1, stream: 'm:1', kind: 'text', offset: 0, text: 'hi' })].reduce(apply, base);
    const more = [frame({ type: 'delta', attempt: 1, turn_no: 1, stream: 'm:1', kind: 'text', offset: 2, text: '!' })].reduce(apply, streamed);
    const finished = [frame(tool('c1', { kind: 'execute', status: 'completed' }))].reduce(apply, more);
    expect([sameWork(base, streamed), sameWork(streamed, more), sameWork(more, finished)]).toEqual([false, true, false]);
  });
});
