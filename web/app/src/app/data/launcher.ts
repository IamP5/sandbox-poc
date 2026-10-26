import { inject, Injectable } from '@angular/core';
import { Provider } from '../domain/providers';
import { SPEC } from '../domain/spec-tasks';
import { parseTaskView, TaskView } from '../domain/wire';
import { Api, ApiError, newId, toError } from './api';
import { Sessions } from './sessions';

/** Starting sessions and connecting seats: the calls a provider pick makes, in order. */
@Injectable({ providedIn: 'root' })
export class Launcher {
  private readonly api = inject(Api);
  private readonly sessions = inject(Sessions);

  /** One interactive task in a run of its own, live in auto mode, on the picked provider. */
  async start(p: Provider, key: string, title: string, instruction: string): Promise<TaskView> {
    const body = {
      tasks: [{
        key, repo: { name: SPEC.repo }, instruction: instruction + p.markers, verify_commands: [...SPEC.verify],
        interactive: true, agent: p.agent, live: { mode: 'auto' },
      }],
    };
    const run = (await this.api.call('POST', '/v1/runs', body, { 'Idempotency-Key': `paco-${newId()}` })) as { tasks?: unknown[] };
    const first = run.tasks?.[0];
    if (first === undefined) throw new ApiError(0, 'no_task', 'the run came back without its task');
    const task = parseTaskView(first);
    this.sessions.add(task, p, title);
    return task;
  }

  /** POST enroll: a work-less session where the person runs the vendor's own login at the terminal. */
  async enroll(p: Provider): Promise<TaskView> {
    return parseTaskView(await this.api.call('POST', `/v1/subscriptions/${p.seat}/enroll`, undefined, { 'Idempotency-Key': `enroll-${newId()}` }));
  }

  async task(id: string): Promise<TaskView> {
    return parseTaskView(await this.api.call('GET', `/v1/tasks/${id}`));
  }

  async cancel(id: string): Promise<void> {
    await this.api.call('POST', `/v1/tasks/${id}/cancel`);
  }

  async close(id: string): Promise<void> {
    await this.api.call('POST', `/v1/tasks/${id}/close`);
  }

  /**
   * A pasted key: a deposit ticket from the API, then the key to credential-broker with it. The real app posts
   * the key from the browser straight to the broker URL the ticket names. The broker's TLS comes from a CA only the
   * kind cluster trusts, so this demo's server relays it (/deposit) with that CA. The key never reaches the API.
   */
  async deposit(p: Provider, value: string): Promise<{ brokerUrl: string }> {
    const t = (await this.api.call('POST', `/v1/subscriptions/${p.seat}/deposit-ticket`)) as { url?: unknown; ticket?: unknown };
    if (typeof t.ticket !== 'string') throw new ApiError(0, 'no_ticket', 'the deposit ticket is missing');
    const res = await fetch('/deposit', {
      method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ ticket: t.ticket, value }),
    }).catch((e: unknown) => {
      throw new ApiError(0, 'unreachable', e instanceof Error ? e.message : String(e));
    });
    if (!res.ok) throw toError(res.status, await res.json().catch(() => ({})));
    return { brokerUrl: typeof t.url === 'string' ? t.url : '' };
  }
}
