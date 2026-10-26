import { ChangeDetectionStrategy, Component, computed, DestroyRef, effect, inject, Injector, input, OnInit, output, signal } from '@angular/core';
import { ApiError } from '../../data/api';
import { Launcher } from '../../data/launcher';
import { Disclosure, Seats } from '../../data/seats';
import { Provider } from '../../domain/providers';
import { TaskView } from '../../domain/wire';
import { Icon } from '../icon';
import { TerminalSignIn } from './terminal-signin';

const message = (e: unknown): string => (e instanceof ApiError ? e.message : e instanceof Error ? e.message : String(e));

/** The tenant switch is off: a tenant admin turns the vendor on (and attests its terms where it has any). */
@Component({
  selector: 'app-enable-step',
  template: `
    <div class="step-box" data-role="enable-step">
      <p>Your tenant has not switched <b>{{ provider().label }}</b> on. A tenant admin turns each vendor on once for everyone.</p>
      @if (provider().attestation) {
        <label class="option-row selected"><input type="checkbox" [checked]="attest()" (change)="attest.set($any($event.target).checked)" />
          <span>I attest that our use of Claude Code runs under Anthropic's commercial terms.</span></label>
      }
      <p class="note-text">This demo acts as the tenant admin for this one call: its server adds <span class="mono">X-Actor-Admin: true</span> only to <span class="mono">/api/v1/admin/*</span>.</p>
      @if (error()) { <p class="error-text">{{ error() }}</p> }
      <div class="step-actions">
        <button type="button" class="btn primary sm" [disabled]="busy() || (!!provider().attestation && !attest())" (click)="enable()" data-action="enable-tenant">Enable for tenant</button>
      </div>
    </div>
  `,
  changeDetection: ChangeDetectionStrategy.OnPush,
})
export class EnableStep {
  readonly provider = input.required<Provider>();
  readonly done = output<void>();
  private readonly seats = inject(Seats);
  protected readonly attest = signal(false);
  protected readonly busy = signal(false);
  protected readonly error = signal('');

  protected async enable(): Promise<void> {
    const seat = this.provider().seat;
    if (!seat) return;
    this.busy.set(true);
    this.error.set('');
    try {
      await this.seats.enable(seat, this.provider().attestation !== null);
      this.done.emit();
    } catch (e) {
      this.error.set(message(e));
    } finally {
      this.busy.set(false);
    }
  }
}

/** What running on your own plan means, from the API's disclosure, and your consent to its version. */
@Component({
  selector: 'app-consent-step',
  template: `
    <div class="step-box" data-role="consent-step">
      @if (disclosure(); as d) {
        <p>Before {{ provider().label }} runs on your own plan:</p>
        <ul>@for (b of d.bullets; track $index) { <li>{{ b }}</li> }</ul>
        @if (d.vendor_terms_url) { <p class="note-text"><a [href]="d.vendor_terms_url" target="_blank" rel="noopener noreferrer">{{ provider().vendor }} terms</a> · disclosure {{ d.version }}</p> }
        @if (error()) { <p class="error-text">{{ error() }}</p> }
        <div class="step-actions">
          <button type="button" class="btn primary sm" [disabled]="busy()" (click)="consent(d.version)" data-action="consent">I agree</button>
        </div>
      } @else if (error()) {
        <p class="error-text">{{ error() }}</p>
      } @else {
        <p class="muted">Loading the disclosure…</p>
      }
    </div>
  `,
  changeDetection: ChangeDetectionStrategy.OnPush,
})
export class ConsentStep implements OnInit {
  readonly provider = input.required<Provider>();
  readonly done = output<void>();
  private readonly seats = inject(Seats);
  protected readonly disclosure = signal<Disclosure | null>(null);
  protected readonly busy = signal(false);
  protected readonly error = signal('');

  async ngOnInit(): Promise<void> {
    const seat = this.provider().seat;
    if (!seat) return;
    try {
      this.disclosure.set(await this.seats.disclosure(seat));
    } catch (e) {
      this.error.set(message(e));
    }
  }

  protected async consent(version: string): Promise<void> {
    const seat = this.provider().seat;
    if (!seat) return;
    this.busy.set(true);
    try {
      await this.seats.consent(seat, version);
      this.done.emit();
    } catch (e) {
      this.error.set(message(e));
    } finally {
      this.busy.set(false);
    }
  }
}

/**
 * Enroll a stored seat (Codex, the stub's enrolled profile): a work-less session where the vendor's own login runs
 * in the sandbox terminal. The runner checks the result in to credential-broker; the seat then reads connected.
 */
@Component({
  selector: 'app-enroll-step',
  imports: [Icon],
  template: `
    <div class="step-box" data-role="enroll-step">
      <p>{{ provider().label }} signs in once. Its own login runs in a short sign-in session in your sandbox, and
        credential-broker keeps the result sealed for your later sessions.</p>
      @switch (phase().phase) {
        @case ('idle') {
          <div class="step-actions"><button type="button" class="btn primary sm" [disabled]="busy()" (click)="start()" data-action="enroll">Start sign-in</button></div>
        }
        @case ('device') {
          <div class="connect-row">
            <a class="btn sm primary" [href]="link()" target="_blank" rel="noopener noreferrer">Open {{ provider().vendor }}'s page <app-icon name="external-link" [size]="12" /></a>
            @if (userCode()) { <span>and enter</span><span class="device-code" data-role="device-code">{{ userCode() }}</span> }
          </div>
          <p class="muted">Waiting for the sign-in to finish…</p>
        }
        @case ('token') {
          <form class="connect-row" (submit)="$event.preventDefault(); send()">
            <input class="input" type="password" style="max-width:18rem" [value]="token()" (input)="token.set($any($event.target).value)" placeholder="A fake token, e.g. stub-rt-FAKE-1234" autocomplete="off" aria-label="Token" data-role="token" />
            <button type="submit" class="btn sm primary" [disabled]="!token().trim()">Sign in</button>
          </form>
        }
        @case ('code_sent') { <p class="muted">Signed in at the terminal. Waiting for the seat to be sealed…</p> }
        @case ('connected') { <p class="muted">Connected.</p> }
        @case ('failed') {
          <p class="error-text">Could not connect: {{ why() }}</p>
          <div class="step-actions"><button type="button" class="btn sm" (click)="start()">Start again</button></div>
        }
        @default { <p class="muted">{{ waitText() }}</p> }
      }
      @if (error()) { <p class="error-text">{{ error() }}</p> }
      @if (log()) { <details class="term-log"><summary>Sandbox terminal output</summary><pre>{{ log() }}</pre></details> }
    </div>
  `,
  changeDetection: ChangeDetectionStrategy.OnPush,
})
export class EnrollStep {
  readonly provider = input.required<Provider>();
  readonly done = output<void>();
  private readonly launcher = inject(Launcher);
  private readonly seats = inject(Seats);
  private readonly injector = inject(Injector);
  private readonly current = signal<TerminalSignIn | null>(null);
  private readonly connected = signal(false);
  private readonly enrolling = signal<TaskView | null>(null);
  protected readonly busy = signal(false);
  protected readonly error = signal('');
  protected readonly token = signal('');
  protected readonly phase = computed(() => this.current()?.phase() ?? { phase: this.busy() ? ('opening' as const) : ('idle' as const) });
  protected readonly log = computed(() => this.current()?.log() ?? '');
  protected readonly link = computed(() => {
    const p = this.phase();
    return p.phase === 'device' ? p.link : null;
  });
  protected readonly userCode = computed(() => {
    const p = this.phase();
    return p.phase === 'device' ? p.userCode : null;
  });
  protected readonly why = computed(() => {
    const p = this.phase();
    return p.phase === 'failed' ? p.why : '';
  });
  protected readonly waitText = computed(() => (this.enrolling() ? 'Starting the sign-in session in a sandbox…' : 'Opening the sandbox terminal…'));
  private stopped = false;

  constructor() {
    effect(() => {
      if (this.connected()) {
        this.current()?.connected();
        this.done.emit();
      }
    });
    inject(DestroyRef).onDestroy(() => (this.stopped = true));
  }

  protected async start(): Promise<void> {
    const connect = this.provider().connect;
    if (connect.kind !== 'enroll') return;
    this.busy.set(true);
    this.error.set('');
    try {
      const task = this.enrolling() ?? (await this.launcher.enroll(this.provider()));
      this.enrolling.set(task);
      // The terminal opens once the enrollment's sandbox is up.
      let view = task;
      while (!view.caps.terminal && !this.stopped) {
        if (['succeeded', 'failed', 'timed_out', 'cancelled'].includes(view.state)) throw new Error(`the sign-in session ended (${view.state})`);
        await new Promise((r) => setTimeout(r, 1500));
        view = await this.launcher.task(task.id);
      }
      if (this.stopped) return;
      const signIn = TerminalSignIn.create(this.injector, { login: connect.login, linkHosts: connect.linkHosts, expects: connect.prompt === 'token' ? 'token' : 'device_code' }, () => this.connected());
      this.current.set(signIn);
      await signIn.start(task.id);
      void this.waitForSeat();
    } catch (e) {
      this.error.set(message(e));
      this.enrolling.set(null);
    } finally {
      this.busy.set(false);
    }
  }

  protected send(): void {
    this.current()?.send(this.token());
    this.token.set('');
  }

  private async waitForSeat(): Promise<void> {
    const agent = this.provider().seat;
    while (agent && !this.stopped && !this.connected()) {
      await new Promise((r) => setTimeout(r, 2000));
      try {
        if ((await this.seats.fetch(agent))?.state === 'connected') this.connected.set(true);
      } catch {
        // the next poll tries again
      }
    }
    this.seats.reload();
  }
}

/**
 * Paste a vendor key (Copilot, Kiro). The key goes to credential-broker with a one-time deposit ticket; the API
 * never sees it, and this page neither logs nor keeps it.
 */
@Component({
  selector: 'app-paste-step',
  template: `
    <form class="step-box" (submit)="$event.preventDefault(); deposit()" data-role="paste-step">
      @if (connect(); as c) {
        <p>Paste a {{ provider().vendor }} {{ c.keyName }} (it starts with <span class="mono">{{ c.prefix }}</span>).
          <a [href]="c.helpUrl" target="_blank" rel="noopener noreferrer">Create one</a>.</p>
        <input class="input mono" type="password" [value]="key()" (input)="key.set($any($event.target).value)" [placeholder]="c.prefix + '…'" autocomplete="off" spellcheck="false" aria-label="Key" data-role="key" />
      }
      <p class="note-text">The real app posts the key from your browser straight to credential-broker. The broker's certificate
        comes from a CA only the kind cluster trusts, so this demo relays it through its own server (<span class="mono">/deposit</span>),
        which neither logs nor stores it.</p>
      @if (error()) { <p class="error-text">{{ error() }}</p> }
      <div class="step-actions"><button type="submit" class="btn primary sm" [disabled]="busy() || !key().trim()" data-action="deposit">Connect</button></div>
    </form>
  `,
  changeDetection: ChangeDetectionStrategy.OnPush,
})
export class PasteStep {
  readonly provider = input.required<Provider>();
  readonly done = output<void>();
  private readonly launcher = inject(Launcher);
  protected readonly key = signal('');
  protected readonly busy = signal(false);
  protected readonly error = signal('');
  protected readonly connect = computed(() => {
    const c = this.provider().connect;
    return c.kind === 'paste' ? c : null;
  });

  protected async deposit(): Promise<void> {
    const value = this.key().trim();
    const c = this.connect();
    if (!value || !c) return;
    if (!value.startsWith(c.prefix)) {
      this.error.set(`That key does not start with ${c.prefix}.`);
      return;
    }
    this.busy.set(true);
    this.error.set('');
    try {
      await this.launcher.deposit(this.provider(), value);
      this.key.set('');
      this.done.emit();
    } catch (e) {
      this.error.set(message(e));
    } finally {
      this.busy.set(false);
    }
  }
}
