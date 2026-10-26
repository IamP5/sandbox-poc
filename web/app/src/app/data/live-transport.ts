import { inject, Injectable, InjectionToken } from '@angular/core';
import { Api } from './api';
import { TaskId } from '../domain/wire';

export const PROTOCOL = 'aidlc.session.v1';

/** The part of a WebSocket a session uses, so a test can stand in a scripted one. */
export interface LiveSocket {
  onopen: (() => void) | null;
  onmessage: ((data: string) => void) | null;
  onclose: ((code: number, reason: string) => void) | null;
  send(data: string): void;
  close(code?: number, reason?: string): void;
  readonly open: boolean;
}

export interface LiveTicket {
  readonly url: string;
  readonly ticket: string;
}

export interface LiveTransport {
  /** POST /v1/tasks/{id}/live: a single-use 60 s ticket for the session socket. */
  ticket(taskId: TaskId): Promise<LiveTicket>;
  connect(url: string): LiveSocket;
}

@Injectable({ providedIn: 'root' })
export class BrowserLiveTransport implements LiveTransport {
  private readonly api = inject(Api);

  async ticket(taskId: TaskId): Promise<LiveTicket> {
    const t = (await this.api.call('POST', `/v1/tasks/${taskId}/live`, {})) as Partial<LiveTicket>;
    if (typeof t.url !== 'string' || typeof t.ticket !== 'string') throw new Error('the live ticket has no url');
    return { url: t.url, ticket: t.ticket };
  }

  connect(url: string): LiveSocket {
    const ws = new WebSocket(url, PROTOCOL);
    const socket: LiveSocket = {
      onopen: null, onmessage: null, onclose: null,
      send: (data) => ws.send(data),
      close: (code, reason) => ws.close(code, reason),
      get open() {
        return ws.readyState === WebSocket.OPEN;
      },
    };
    ws.onopen = () => socket.onopen?.();
    ws.onmessage = (m) => typeof m.data === 'string' && socket.onmessage?.(m.data);
    ws.onclose = (e) => socket.onclose?.(e.code, e.reason);
    return socket;
  }
}

export const LIVE_TRANSPORT = new InjectionToken<LiveTransport>('LIVE_TRANSPORT', {
  factory: () => inject(BrowserLiveTransport),
});
