import { Injectable } from '@angular/core';

export class ApiError extends Error {
  constructor(readonly status: number, readonly code: string, readonly detail: string) {
    super(detail ? `${code}: ${detail}` : code);
  }
}

/**
 * Writes to dispatch-api through the demo server's /api proxy, which adds the tenant token and the actor. Reads
 * that the page shows go through httpResource instead. Every answer is `unknown` until a parse function types it.
 */
@Injectable({ providedIn: 'root' })
export class Api {
  async call(method: 'GET' | 'POST' | 'PUT' | 'DELETE', path: string, body?: unknown, headers: Record<string, string> = {}): Promise<unknown> {
    let res: Response;
    try {
      res = await fetch(`/api${path}`, {
        method,
        headers: { 'Content-Type': 'application/json', ...headers },
        body: body === undefined ? undefined : JSON.stringify(body),
      });
    } catch (e) {
      throw new ApiError(0, 'unreachable', e instanceof Error ? e.message : String(e));
    }
    const data: unknown = await res.json().catch(() => ({}));
    if (!res.ok) throw toError(res.status, data);
    return data;
  }
}

export function toError(status: number, data: unknown): ApiError {
  const o = typeof data === 'object' && data !== null ? (data as Record<string, unknown>) : {};
  const detail = typeof o['detail'] === 'string' ? o['detail'] : o['detail'] === undefined ? '' : JSON.stringify(o['detail']);
  return new ApiError(status, typeof o['error'] === 'string' ? o['error'] : String(status), detail);
}

export const newId = (): string => crypto.randomUUID().replaceAll('-', '');
