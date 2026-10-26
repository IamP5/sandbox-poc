import { LiveSocket, LiveTicket, LiveTransport } from '../data/live-transport';
import { TaskId } from '../domain/wire';

/** A session socket that plays scripted server frames and records what the page sends, for component tests. */
export class FakeSocket implements LiveSocket {
  onopen: (() => void) | null = null;
  onmessage: ((data: string) => void) | null = null;
  onclose: ((code: number, reason: string) => void) | null = null;
  open = false;
  readonly sent: unknown[] = [];

  send(data: string): void {
    this.sent.push(JSON.parse(data));
  }

  close(): void {
    this.open = false;
  }

  /** Server frames, as the server would write them. */
  push(...frames: object[]): void {
    for (const f of frames) this.onmessage?.(JSON.stringify(f));
  }

  commands(): { id: string; cmd: Record<string, unknown> }[] {
    return this.sent.filter((f): f is { type: 'command'; id: string; cmd: Record<string, unknown> } => (f as { type?: string }).type === 'command');
  }
}

export class FakeLiveTransport implements LiveTransport {
  readonly sockets: FakeSocket[] = [];

  async ticket(taskId: TaskId): Promise<LiveTicket> {
    return { url: `ws://test/v1/tasks/${taskId}/live`, ticket: 'ticket-1' };
  }

  connect(): LiveSocket {
    const socket = new FakeSocket();
    this.sockets.push(socket);
    queueMicrotask(() => {
      socket.open = true;
      socket.onopen?.();
    });
    return socket;
  }

  get last(): FakeSocket {
    const s = this.sockets[this.sockets.length - 1];
    if (!s) throw new Error('no socket yet');
    return s;
  }
}
