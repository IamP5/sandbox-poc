import { ChangeDetectionStrategy, Component, computed, effect, inject, Injector, input, signal } from '@angular/core';
import { SessionStore } from '../../data/session-store';
import { Provider } from '../../domain/providers';
import { Icon } from '../icon';
import { TerminalSignIn } from './terminal-signin';

/**
 * Connect a provider that signs in per session (Claude, and the stub's rehearsal of it). The vendor's own CLI runs
 * in this task's sandbox terminal; the person signs in on the vendor's page and pastes the code back, which reaches
 * the CLI as keystrokes through the terminal relay, never PACO's API. The sign-in stays in the sandbox.
 */
@Component({
  selector: 'app-in-session-connect',
  imports: [Icon],
  template: `
    <div class="attached approval" role="region" [attr.aria-label]="'Connect ' + provider().label" data-role="connect">
      <div class="attached-head"><app-icon name="key" [size]="14" class="title" /><span class="title">{{ provider().label }} needs sign-in</span></div>
      <p class="note-text">This session runs on your own {{ provider().vendor }} plan. You sign in on the {{ provider().vendor }} page, and the
        sign-in stays in this task's sandbox. PACO never sees it.</p>
      <div class="connect-steps">
        @switch (phase().phase) {
          @case ('idle') {
            <div class="connect-row"><button type="button" class="btn sm primary" (click)="start()" data-action="connect">Connect {{ provider().label }}</button></div>
          }
          @case ('opening') { <p class="muted">Opening the sandbox terminal…</p> }
          @case ('waiting_link') { <p class="muted">Starting the sign-in in the sandbox…</p> }
          @case ('waiting_code') {
            <div class="connect-row">
              <a class="btn sm primary" [href]="link()" target="_blank" rel="noopener noreferrer" data-action="sign-in-link">Sign in <app-icon name="external-link" [size]="12" /></a>
              <span class="note-text">Opens the {{ provider().vendor }} sign-in in a new tab. It shows you a code.</span>
            </div>
            <form class="connect-row" (submit)="$event.preventDefault(); send()">
              <input class="input" style="max-width:20rem" [value]="code()" (input)="code.set($any($event.target).value)" placeholder="Paste the code" autocomplete="off" spellcheck="false" aria-label="Sign-in code" data-role="code" />
              <button type="submit" class="btn sm" [disabled]="!code().trim()">Connect</button>
            </form>
          }
          @case ('code_sent') { <p class="muted">Code sent to the sandbox. Waiting for the session to see the sign-in…</p> }
          @case ('connected') { <p class="muted">Connected. The agent is starting.</p> }
          @case ('failed') {
            <p class="error-text">Could not connect: {{ why() }}</p>
            <div class="connect-row"><button type="button" class="btn sm" (click)="start()">Start again</button></div>
          }
        }
        @if (log()) {
          <details class="term-log"><summary>Sandbox terminal output</summary><pre>{{ log() }}</pre></details>
        }
      </div>
    </div>
  `,
  changeDetection: ChangeDetectionStrategy.OnPush,
})
export class InSessionConnect {
  readonly store = input.required<SessionStore>();
  readonly provider = input.required<Provider>();
  private readonly injector = inject(Injector);
  private signIn: TerminalSignIn | null = null;
  private readonly current = signal<TerminalSignIn | null>(null);
  protected readonly code = signal('');
  private readonly waiting = computed(() => this.store().state().task?.state === 'awaiting_credential');

  protected readonly phase = computed(() => this.current()?.phase() ?? { phase: 'idle' as const });
  protected readonly log = computed(() => this.current()?.log() ?? '');
  protected readonly link = computed(() => {
    const p = this.phase();
    return p.phase === 'waiting_code' ? p.link : null;
  });
  protected readonly why = computed(() => {
    const p = this.phase();
    return p.phase === 'failed' ? p.why : '';
  });

  constructor() {
    effect(() => {
      if (!this.waiting()) this.signIn?.connected();
    });
  }

  protected start(): void {
    const connect = this.provider().connect;
    if (connect.kind !== 'in_session') return;
    this.signIn ??= TerminalSignIn.create(this.injector, { login: connect.login, linkHosts: connect.linkHosts, expects: 'paste_code' }, () => !this.waiting());
    this.current.set(this.signIn);
    this.code.set('');
    void this.signIn.start(this.store().taskId);
  }

  protected send(): void {
    this.signIn?.send(this.code());
    this.code.set('');
  }
}
