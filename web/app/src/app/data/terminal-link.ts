import { signal } from '@angular/core';
import { Api } from './api';
import { TaskId } from '../domain/wire';

const STDIN = 0x00;
const STDOUT = 0x01;
const STDERR = 0x02;

/**
 * A task sandbox's terminal through dispatch-attach, for a vendor sign-in. What the page types reaches the CLI as
 * keystrokes, never PACO's API. Output replayed from before this attach (channel 0x03) is skipped, so an earlier
 * attempt's link is never read as this one's.
 */
export class TerminalLink {
  readonly output = signal('');
  readonly closed = signal<{ code: number; reason: string } | null>(null);
  readonly error = signal<string | null>(null);
  private readonly decoder = new TextDecoder();

  private constructor(private readonly ws: WebSocket) {}

  static async open(api: Api, taskId: TaskId): Promise<TerminalLink> {
    const t = (await api.call('POST', `/v1/tasks/${taskId}/terminal`, { mode: 'control' })) as { url?: unknown; ticket?: unknown };
    if (typeof t.url !== 'string' || typeof t.ticket !== 'string') throw new Error('the terminal ticket has no url');
    const ws = new WebSocket(t.url);
    ws.binaryType = 'arraybuffer';
    const link = new TerminalLink(ws);
    const ticket = t.ticket;
    await new Promise<void>((resolve, reject) => {
      ws.onopen = () => {
        ws.send(JSON.stringify({ type: 'auth', ticket }));
        ws.send(JSON.stringify({ type: 'resize', cols: 400, rows: 50 })); // wide, so a link prints on one line
        resolve();
      };
      ws.onerror = () => reject(new Error('the terminal did not open'));
    });
    ws.onmessage = (m) => link.receive(m.data);
    ws.onclose = (e) => link.closed.set({ code: e.code, reason: e.reason });
    return link;
  }

  type(text: string): void {
    const bytes = new TextEncoder().encode(text);
    const frame = new Uint8Array(bytes.length + 1);
    frame[0] = STDIN;
    frame.set(bytes, 1);
    if (this.ws.readyState === WebSocket.OPEN) this.ws.send(frame);
  }

  close(): void {
    this.ws.close(1000);
  }

  private receive(data: unknown): void {
    if (typeof data === 'string') {
      try {
        const msg = JSON.parse(data) as { type?: string; error?: string; code?: string };
        if (msg.type === 'error') this.error.set(msg.error || msg.code || 'terminal error');
      } catch {
        // not a control frame
      }
      return;
    }
    if (!(data instanceof ArrayBuffer)) return;
    const bytes = new Uint8Array(data);
    if (bytes[0] !== STDOUT && bytes[0] !== STDERR) return;
    const piece = this.decoder.decode(bytes.subarray(1), { stream: true });
    this.output.update((o) => (o + piece).slice(-64_000));
  }
}
