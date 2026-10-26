import { AgentKind } from './wire';

// What each "run with" choice starts and how its sign-in works. A new agent is one row here: the picker, the
// sign-in steps and the session's Connect panel read this table instead of branching on the kind.

export type ProviderId = 'claude_code' | 'copilot' | 'codex' | 'kiro' | 'stub' | 'stub_plan' | 'stub_seat';

/** The one way a vendor credential comes to exist (contracts.Connect), with what the page needs to drive it. */
export type ConnectRecipe =
  | { readonly kind: 'none' }
  /** Signed in at the task's own terminal, every session; nothing is stored (Claude). */
  | { readonly kind: 'in_session'; readonly login: string; readonly linkHosts: readonly string[] }
  /** A work-less enrollment session where the owner runs the vendor login once; the runner captures it (Codex). */
  | { readonly kind: 'enroll'; readonly login: string; readonly linkHosts: readonly string[]; readonly prompt: 'device_code' | 'token' }
  /** A vendor-issued key, pasted once and sealed by credential-broker (Copilot, Kiro). */
  | { readonly kind: 'paste'; readonly prefix: string; readonly keyName: string; readonly helpUrl: string };

export interface AgentSpec {
  readonly kind: AgentKind;
  readonly auth?: 'subscription';
  readonly stub_in_session?: boolean;
}

export interface Provider {
  readonly id: ProviderId;
  readonly label: string;
  readonly vendor: string;
  readonly monogram: string;
  readonly agent: AgentSpec;
  /** The subscription card (GET /v1/subscriptions) whose tenant switch and consent govern it; null = keyless. */
  readonly seat: AgentKind | null;
  readonly connect: ConnectRecipe;
  /** What a tenant admin attests when switching it on. */
  readonly attestation: 'anthropic_commercial_terms' | null;
  /** Stub markers appended to every instruction, so a rehearsal streams, takes time and asks. */
  readonly markers: string;
  readonly experimental: boolean;
  readonly rehearsal: boolean;
}

const STUB_MARKERS = ' [stub:stream] [stub:slow] [stub:ask]';

export const PROVIDERS: readonly Provider[] = [
  {
    id: 'claude_code', label: 'Claude Code', vendor: 'Anthropic', monogram: 'CC', agent: { kind: 'claude_code', auth: 'subscription' },
    seat: 'claude_code', connect: { kind: 'in_session', login: 'claude auth login --claudeai', linkHosts: ['claude.com', 'claude.ai', 'console.anthropic.com'] },
    attestation: 'anthropic_commercial_terms', markers: '', experimental: false, rehearsal: false,
  },
  {
    id: 'copilot', label: 'GitHub Copilot', vendor: 'GitHub', monogram: 'GH', agent: { kind: 'copilot', auth: 'subscription' }, seat: 'copilot',
    connect: { kind: 'paste', prefix: 'github_pat_', keyName: 'fine-grained personal access token', helpUrl: 'https://github.com/settings/personal-access-tokens/new' },
    attestation: null, markers: '', experimental: false, rehearsal: false,
  },
  {
    id: 'codex', label: 'Codex', vendor: 'OpenAI', monogram: 'CX', agent: { kind: 'codex', auth: 'subscription' }, seat: 'codex',
    connect: { kind: 'enroll', login: 'codex login --device-auth', linkHosts: ['auth.openai.com'], prompt: 'device_code' },
    attestation: null, markers: '', experimental: false, rehearsal: false,
  },
  {
    id: 'kiro', label: 'Kiro', vendor: 'Kiro', monogram: 'KI', agent: { kind: 'kiro', auth: 'subscription' }, seat: 'kiro',
    connect: { kind: 'paste', prefix: 'ksk_', keyName: 'API key', helpUrl: 'https://kiro.dev/' },
    attestation: null, markers: '', experimental: true, rehearsal: false,
  },
  {
    id: 'stub', label: 'Stub agent', vendor: 'Stub', monogram: 'ST', agent: { kind: 'stub' }, seat: null, connect: { kind: 'none' },
    attestation: null, markers: STUB_MARKERS, experimental: false, rehearsal: true,
  },
  {
    id: 'stub_plan', label: 'Stub · fake plan', vendor: 'Stub', monogram: 'SP',
    agent: { kind: 'stub', auth: 'subscription', stub_in_session: true }, seat: 'stub',
    connect: { kind: 'in_session', login: 'aidlc-stub-login --oauth', linkHosts: ['localhost'] },
    attestation: null, markers: STUB_MARKERS, experimental: false, rehearsal: true,
  },
  {
    id: 'stub_seat', label: 'Stub · enrolled seat', vendor: 'Stub', monogram: 'SE', agent: { kind: 'stub', auth: 'subscription' }, seat: 'stub',
    connect: { kind: 'enroll', login: 'aidlc-stub-login --enroll', linkHosts: [], prompt: 'token' },
    attestation: null, markers: STUB_MARKERS, experimental: false, rehearsal: true,
  },
];

const BY_ID: ReadonlyMap<ProviderId, Provider> = new Map(PROVIDERS.map((p) => [p.id, p]));

export function provider(id: ProviderId): Provider {
  const p = BY_ID.get(id);
  if (!p) throw new Error(`unknown provider ${id}`);
  return p;
}

/** The provider a task runs with, from the agent block GET /v1/tasks returns. */
export function providerOf(agent: { kind: AgentKind; auth: 'none' | 'subscription'; stub_in_session: boolean }): Provider {
  if (agent.kind !== 'stub') return provider(agent.kind);
  if (agent.auth === 'none') return provider('stub');
  return provider(agent.stub_in_session ? 'stub_plan' : 'stub_seat');
}

/** One card of GET /v1/subscriptions (dispatch api SeatView). */
export interface Seat {
  readonly agent: AgentKind;
  readonly connect: 'in_session' | 'enroll' | 'paste';
  readonly enabled: boolean;
  readonly consented: boolean;
  readonly state: 'not_connected' | 'connected' | 'expired' | 'revoked';
  readonly hint: string | null;
}

export function parseSeats(v: unknown): Seat[] {
  const list = typeof v === 'object' && v !== null ? (v as { subscriptions?: unknown }).subscriptions : undefined;
  if (!Array.isArray(list)) return [];
  return list.flatMap((s: Record<string, unknown>) => (typeof s?.['agent'] === 'string' ? [{
    agent: s['agent'] as AgentKind, connect: (s['connect'] as Seat['connect']) ?? 'paste', enabled: s['enabled'] === true,
    consented: s['consented'] === true, state: (s['state'] as Seat['state']) ?? 'not_connected', hint: typeof s['hint'] === 'string' ? s['hint'] : null,
  }] : []));
}

/** What stands between picking a provider and starting its session, first one first. */
export type Step = 'enable' | 'consent' | 'connect' | 'start';

export function nextStep(p: Provider, seat: Seat | undefined): Step {
  if (p.seat === null) return 'start';
  if (!seat?.enabled) return 'enable';
  if (!seat.consented) return 'consent';
  // An in-session sign-in happens inside the session itself, once it starts.
  if (p.connect.kind !== 'in_session' && seat.state !== 'connected') return 'connect';
  return 'start';
}

export type ProviderStatus = 'ready' | 'connected' | 'per_session' | 'needs_sign_in' | 'expired' | 'needs_consent' | 'disabled';

export const STATUS_LABEL: Record<ProviderStatus, string> = {
  ready: 'Ready', connected: 'Connected', per_session: 'Signs in per session', needs_sign_in: 'Needs sign-in',
  expired: 'Sign-in expired', needs_consent: 'Needs consent', disabled: 'Disabled for tenant',
};

export function providerStatus(p: Provider, seat: Seat | undefined): ProviderStatus {
  if (p.seat === null) return 'ready';
  if (!seat?.enabled) return 'disabled';
  if (!seat.consented) return 'needs_consent';
  if (p.connect.kind === 'in_session') return 'per_session';
  if (seat.state === 'connected') return 'connected';
  return seat.state === 'expired' ? 'expired' : 'needs_sign_in';
}

/** A title as people read it: the stub's behaviour markers are for the stub, not for the sidebar. */
export function displayTitle(title: string): string {
  return title.replace(/\s*\[stub:[a-z0-9]+\]/g, '').replace(/\s*\[stub(:[a-z0-9]*)?$/, '').trim();
}
