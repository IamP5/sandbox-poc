import { httpResource } from '@angular/common/http';
import { computed, inject, Injectable } from '@angular/core';
import { parseSeats, Seat } from '../domain/providers';
import { AgentKind } from '../domain/wire';
import { Api } from './api';

export interface Disclosure {
  readonly version: string;
  readonly bullets: readonly string[];
  readonly vendor_terms_url: string;
  readonly stored: boolean;
  readonly max_live: number;
}

/** The person's subscription cards, and the calls that change them. */
@Injectable({ providedIn: 'root' })
export class Seats {
  private readonly api = inject(Api);
  private readonly resource = httpResource(() => '/api/v1/subscriptions', { parse: parseSeats });
  readonly byAgent = computed(() => new Map<AgentKind, Seat>((this.resource.value() ?? []).map((s) => [s.agent, s])));
  readonly loading = this.resource.isLoading;
  readonly error = this.resource.error;

  reload(): void {
    this.resource.reload();
  }

  /** The demo server adds X-Actor-Admin only to /api/v1/admin/*: the tenant switch is an admin's act. */
  async enable(agent: AgentKind, attest: boolean): Promise<void> {
    await this.api.call('PUT', `/v1/admin/subscriptions/${agent}`, { enabled: true, ...(attest ? { attest_anthropic_commercial_terms: true } : {}) });
    this.reload();
  }

  async disclosure(agent: AgentKind): Promise<Disclosure> {
    const d = (await this.api.call('GET', `/v1/subscriptions/${agent}/disclosure`)) as Partial<Disclosure>;
    return {
      version: String(d.version ?? ''), bullets: Array.isArray(d.bullets) ? d.bullets.map(String) : [],
      vendor_terms_url: String(d.vendor_terms_url ?? ''), stored: d.stored === true, max_live: Number(d.max_live ?? 1),
    };
  }

  async consent(agent: AgentKind, version: string): Promise<void> {
    await this.api.call('PUT', `/v1/subscriptions/${agent}/consent`, { version });
    this.reload();
  }

  /** Fresh from the API, for a wait on a seat to become connected. */
  async fetch(agent: AgentKind): Promise<Seat | undefined> {
    return parseSeats(await this.api.call('GET', '/v1/subscriptions')).find((s) => s.agent === agent);
  }
}
