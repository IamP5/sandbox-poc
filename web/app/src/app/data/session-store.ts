import { Signal, signal, WritableSignal } from '@angular/core';
import { apply, initialSession, setBanner, SessionState } from '../domain/session';
import { Command, isTerminal, parseServerFrame, Receipt, TaskId, TaskView } from '../domain/wire';
import { ApiError, newId } from './api';
import { LiveSocket, LiveTransport } from './live-transport';

/** The socket's own condition, apart from the thread it carries. */
export type LinkStatus =
  | { readonly kind: 'idle' }
  | { readonly kind: 'connecting' }
  | { readonly kind: 'live' }
  | { readonly kind: 'retrying'; readonly why: string }
  | { readonly kind: 'refused'; readonly why: string }
  | { readonly kind: 'finished' };

/**
 * One task's live session: the thread `apply` folds from its frames, and the socket that feeds it. The thread
 * outlives the socket: detach closes the socket and keeps the thread, and attach resumes after its cursor.
 */
export class SessionStore {
  private readonly thread: WritableSignal<SessionState>;
  private readonly status = signal<LinkStatus>({ kind: 'idle' });
  readonly state: Signal<SessionState>;
  readonly link = this.status.asReadonly();

  /** What the person is typing here, kept while they look at another session. */
  readonly draft = signal('');
  /** Work groups the person opened. */
  readonly expanded = signal<ReadonlySet<string>>(new Set());

  private socket: LiveSocket | null = null;
  private retry = 0;
  private timer: ReturnType<typeof setTimeout> | null = null;
  private attached = false;
  /** Bumped by every attach and detach: an await that returns to a stale generation drops its result. */
  private generation = 0;
  private readonly receipts = new Map<string, (r: Receipt) => void>();

  constructor(
    readonly taskId: TaskId,
    private readonly transport: LiveTransport,
    private readonly onTask: (task: TaskView) => void,
  ) {
    this.thread = signal(initialSession(taskId));
    this.state = this.thread.asReadonly();
  }

  attach(): void {
    if (this.attached) return;
    this.attached = true;
    if (this.status().kind !== 'finished') void this.open();
  }

  detach(): void {
    this.attached = false;
    this.generation++;
    this.stopSocket();
    if (this.status().kind !== 'finished') this.status.set({ kind: 'idle' });
  }

  /** Send one command. Never rejects: a refusal, or no connection, resolves a refused receipt and shows a banner. */
  command(cmd: Command): Promise<Receipt> {
    const id = newId();
    if (!this.socket?.open) {
      const receipt: Receipt = { type: 'receipt', id, ok: false, error: null, detail: 'not connected to the session yet', turn_no: null };
      this.thread.update((s) => setBanner(s, { tone: 'error', text: 'Not connected to the session yet.' }));
      return Promise.resolve(receipt);
    }
    return new Promise((resolve) => {
      this.receipts.set(id, resolve);
      this.socket?.send(JSON.stringify({ type: 'command', id, cmd }));
    });
  }

  dismissBanner(): void {
    this.thread.update((s) => setBanner(s, null));
  }

  toggle(groupId: string): void {
    this.expanded.update((set) => {
      const next = new Set(set);
      if (!next.delete(groupId)) next.add(groupId);
      return next;
    });
  }

  private async open(): Promise<void> {
    const generation = ++this.generation;
    this.status.set(this.retry === 0 ? { kind: 'connecting' } : { kind: 'retrying', why: 'reconnecting' });
    let ticket;
    try {
      ticket = await this.transport.ticket(this.taskId);
    } catch (e) {
      if (generation !== this.generation) return;
      if (e instanceof ApiError && e.status >= 400 && e.status < 500) {
        this.status.set({ kind: 'refused', why: `the live session is not available: ${e.message}` });
        return;
      }
      return this.again(`ticket: ${e instanceof Error ? e.message : String(e)}`);
    }
    if (generation !== this.generation) return;
    const ws = this.transport.connect(ticket.url);
    this.socket = ws;
    ws.onopen = () => {
      ws.send(JSON.stringify({ type: 'auth', ticket: ticket.ticket }));
      ws.send(JSON.stringify({ type: 'subscribe', after: this.thread().cursor, client_id: `paco-web-${this.taskId}` }));
      this.retry = 0;
      this.status.set({ kind: 'live' });
    };
    ws.onmessage = (data) => {
      if (this.socket === ws) this.frame(data);
    };
    ws.onclose = (code, reason) => {
      if (this.socket !== ws) return;
      this.socket = null;
      this.failPending('the connection closed');
      if (code >= 4400 && code < 4500) {
        this.status.set({ kind: 'refused', why: `the live session refused this page (${code} ${reason})` });
        return;
      }
      this.again('connection lost');
    };
  }

  private again(why: string): void {
    if (!this.attached || this.status().kind === 'finished') return;
    const delay = Math.min(10_000, 500 * 2 ** this.retry++);
    this.status.set({ kind: 'retrying', why });
    this.timer = setTimeout(() => {
      this.timer = null;
      void this.open();
    }, delay);
  }

  private frame(data: string): void {
    const frame = parseServerFrame(data);
    if (frame === null) return;
    const next = apply(this.thread(), frame);
    this.thread.set(next);
    if (frame.type === 'receipt') {
      const done = this.receipts.get(frame.id);
      this.receipts.delete(frame.id);
      done?.(frame);
    }
    if ((frame.type === 'snapshot' || frame.type === 'state') && next.task) this.onTask(next.task);
    // A finished task's socket stays open until its history is replayed, then this page closes it.
    if (next.synced && next.task && isTerminal(next.task.state)) {
      this.stopSocket();
      this.status.set({ kind: 'finished' });
    }
  }

  private stopSocket(): void {
    if (this.timer !== null) clearTimeout(this.timer);
    this.timer = null;
    const ws = this.socket;
    this.socket = null;
    ws?.close(1000);
    this.failPending('the page left the session');
  }

  private failPending(detail: string): void {
    for (const [id, done] of this.receipts) done({ type: 'receipt', id, ok: false, error: null, detail, turn_no: null });
    this.receipts.clear();
  }
}
