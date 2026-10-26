import { provideHttpClient } from '@angular/common/http';
import { HttpTestingController, provideHttpClientTesting } from '@angular/common/http/testing';
import { TestBed } from '@angular/core/testing';
import { provideRouter } from '@angular/router';
import { LIVE_TRANSPORT } from '../../data/live-transport';
import { FakeLiveTransport } from '../../testing/fake-live';
import { TEXT_REVEAL_ENABLED } from '../markdown/reveal';
import { ChatPage } from './chat-page';

class NoResizeObserver {
  observe(): void {}
  disconnect(): void {}
}

const TASK = 'tsk1';
const caps = { modes: ['auto', 'ask', 'edits', 'plan'], steer: true, model_switch: true, questions: true, diffs: true, usage: true, reload: true, deny_reason: 'native' };
const task = (state: string) => ({
  id: TASK, run_id: 'run1', key: 'refunds', owner: 'alice', interactive: true, state, reason: '', attempt: 1, cancelling: false, closing: false,
  created_at: '2026-10-26T10:00:00Z', finished_at: null, branch: null, turns: [], terminal: { available: true, controller: null },
  caps: { follow_up: true, terminal: true, live: caps }, result: null, blocker: null, needs: null,
});
let id = 0;
const ev = (event: string, data: object) => ({ type: 'event', id: ++id, attempt: 1, turn_no: 1, ts: '2026-10-26T10:00:01Z', event, data });

describe('ChatPage over a scripted live session', () => {
  let transport: FakeLiveTransport;

  beforeEach(() => {
    id = 0;
    globalThis.ResizeObserver ??= NoResizeObserver as unknown as typeof ResizeObserver;
    transport = new FakeLiveTransport();
    TestBed.configureTestingModule({
      providers: [
        provideRouter([]), provideHttpClient(), provideHttpClientTesting(),
        { provide: LIVE_TRANSPORT, useValue: transport }, { provide: TEXT_REVEAL_ENABLED, useValue: false },
      ],
    });
  });

  /** Render, answer the session list the page asks for, and let the socket open. */
  async function settle(fixture: { detectChanges(): void }) {
    fixture.detectChanges();
    await new Promise((r) => setTimeout(r, 0));
    for (const r of TestBed.inject(HttpTestingController).match(() => true)) r.flush({ tasks: [] });
    fixture.detectChanges();
  }

  async function open() {
    const fixture = TestBed.createComponent(ChatPage);
    fixture.componentRef.setInput('taskId', TASK);
    await settle(fixture);
    await settle(fixture);
    return fixture;
  }

  const q = (el: HTMLElement, sel: string) => el.querySelector<HTMLElement>(sel);

  it('subscribes with its ticket, streams the reply, and answers a permission by the agent option id', async () => {
    const fixture = await open();
    const socket = transport.last;
    expect(socket.sent.slice(0, 2)).toEqual([{ type: 'auth', ticket: 'ticket-1' }, { type: 'subscribe', after: null, client_id: `paco-web-${TASK}` }]);

    socket.push(
      { type: 'snapshot', snapshot: { task: task('working'), attempt: 1, caps, settings: { mode: 'ask', model: null }, settings_rev: 1, settings_applied_rev: 1, running_turn: 1, queued_turns: [], requests: [], missed_steers: [], driver: { actor: 'alice', until: null, you: 'driver' }, high_water: 0 } },
      { type: 'synced', high_water: 0 },
      ev('turn.started', {}),
      ev('user.message', { source: 'turn', actor: 'alice', text: 'Add refunds' }),
      { type: 'delta', attempt: 1, turn_no: 1, stream: 'm:1', kind: 'text', offset: 0, text: 'Writing **refunds**' },
      ev('request.opened', { request_id: 'r1', kind: 'permission', title: 'Write src/refunds.py', tool_kind: 'edit', rule_prefix: 'src/refunds.py', options: [{ option_id: 'ok-1', kind: 'allow_once', label: 'Allow' }, { option_id: 'no-1', kind: 'reject_once', label: 'Reject' }] }),
    );
    await settle(fixture);
    const el = fixture.nativeElement as HTMLElement;
    expect(q(el, '[data-role=user-message]')?.textContent).toContain('Add refunds');
    expect(q(el, '[data-role=assistant-message] strong')?.textContent).toBe('refunds');
    expect(q(el, '[data-role=approval]')?.textContent).toContain('File change approval');

    q(el, '[data-action=approve]')?.click();
    const [command] = socket.commands();
    expect(command?.cmd).toEqual({ kind: 'answer', request_id: 'r1', option_id: 'ok-1' });

    socket.push({ type: 'receipt', id: command?.id, ok: true, error: null, detail: '', turn_no: null }, ev('request.resolved', { request_id: 'r1', outcome: 'allowed', option_id: 'ok-1', by: 'person', answer_id: command?.id, actor: 'alice' }));
    await settle(fixture);
    expect(q(el, '[data-role=approval]')).toBeNull();
  });

  it('steers the running turn on Enter and queues on Cmd+Enter', async () => {
    const fixture = await open();
    const socket = transport.last;
    socket.push(
      { type: 'snapshot', snapshot: { task: task('working'), attempt: 1, caps, settings: { mode: 'auto', model: null }, settings_rev: 1, settings_applied_rev: 1, running_turn: 1, queued_turns: [], requests: [], missed_steers: [], driver: { actor: null, until: null, you: 'watcher' }, high_water: 0 } },
      { type: 'synced', high_water: 0 },
      ev('turn.started', {}),
    );
    await settle(fixture);
    const box = q(fixture.nativeElement, '[data-role=prompt]') as HTMLTextAreaElement;
    const type = async (text: string, meta: boolean) => {
      box.value = text;
      box.dispatchEvent(new Event('input'));
      await settle(fixture);
      box.dispatchEvent(new KeyboardEvent('keydown', { key: 'Enter', metaKey: meta }));
      await settle(fixture);
    };
    await type('also log it', false);
    await type('then export CSV', true);
    expect(socket.commands().map((c) => c.cmd)).toEqual([
      { kind: 'send', text: 'also log it', dispatch: 'steer' },
      { kind: 'send', text: 'then export CSV', dispatch: 'queue' },
    ]);
  });

  it('resumes after its cursor when the socket drops', async () => {
    const fixture = await open();
    vi.useFakeTimers({ toFake: ['setTimeout'] });
    try {
      const first = transport.last;
      first.push(
        { type: 'snapshot', snapshot: { task: task('idle'), attempt: 1, caps, settings: { mode: 'auto', model: null }, settings_rev: 1, settings_applied_rev: 1, running_turn: null, queued_turns: [], requests: [], missed_steers: [], driver: { actor: null, until: null, you: 'watcher' }, high_water: 7 } },
        { ...ev('user.message', { source: 'turn', actor: 'alice', text: 'hi' }), id: 7 },
        { type: 'synced', high_water: 7 },
      );
      first.onclose?.(1006, '');
      await vi.advanceTimersByTimeAsync(600);
      vi.useRealTimers();
      await settle(fixture);
      expect(transport.sockets).toHaveLength(2);
      expect(transport.last.sent[1]).toEqual({ type: 'subscribe', after: 7, client_id: `paco-web-${TASK}` });
    } finally {
      vi.useRealTimers();
    }
  });
});
