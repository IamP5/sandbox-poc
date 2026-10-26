import { afterRenderEffect, ChangeDetectionStrategy, Component, computed, effect, ElementRef, input, linkedSignal, signal, viewChild } from '@angular/core';
import { SessionStore } from '../../data/session-store';
import { answer, matchCommands } from '../../domain/commands';
import { isLive, openRequests } from '../../domain/session';
import { Mode } from '../../domain/wire';
import { Icon } from '../icon';
import { AccessPicker, ModelPicker, UsageRing } from './composer-controls';

type SendKind = 'default' | 'queue';

/**
 * The message box. Enter sends; while a turn runs Enter steers it and Cmd/Ctrl+Enter queues the message as the
 * next turn, as t3code does. One button is Send, or Stop while a turn runs and the box is empty.
 */
@Component({
  selector: 'app-composer',
  imports: [Icon, AccessPicker, ModelPicker, UsageRing],
  template: `
    @if (slash().length > 0) {
      <div class="attached slash-menu" role="listbox" aria-label="Commands" data-role="slash-menu">
        @for (c of slash(); track c.name; let i = $index) {
          <button type="button" class="slash-item" role="option" [class.active]="i === slashIndex()" [attr.aria-selected]="i === slashIndex()" (mousedown)="$event.preventDefault(); pickCommand(c.name)">
            <app-icon name="terminal" [size]="14" /><b class="truncate">/{{ c.name }}</b><span class="truncate">{{ c.description }}</span>
          </button>
        }
      </div>
    }
    <form class="composer" [class.disabled]="!live()" (submit)="$event.preventDefault(); submit('default')">
      <div class="composer-body">
        <label class="sr-only" for="prompt">Message the agent</label>
        <textarea #box id="prompt" rows="1" [value]="draft()" (input)="onInput($event)" (keydown)="onKey($event)"
          [placeholder]="placeholder()" [disabled]="!live() || watching()" data-role="prompt"></textarea>
      </div>
      <div class="composer-foot">
        <div class="foot-left">
          @if (modes().length > 1) {
            <app-access-picker [mode]="accessMode()" [modes]="modes()" [pending]="pendingMode() !== null" [disabled]="!canDrive()" (picked)="setMode($event)" />
          }
          @if (canPlan()) {
            <button type="button" class="ctl" [attr.aria-pressed]="mode() === 'plan'" [disabled]="!canDrive()" (click)="togglePlan()" data-action="plan-toggle"
              [attr.title]="mode() === 'plan' ? 'Plan mode. Click to return to normal build mode' : 'Default mode. Click to enter plan mode'">
              <app-icon [name]="mode() === 'plan' ? 'pencil-ruler' : 'bot'" />{{ mode() === 'plan' ? 'Plan' : 'Build' }}
            </button>
          }
          @if (models().length > 0) {
            <app-model-picker [model]="model()" [models]="models()" [disabled]="!canDrive()" (picked)="setModel($event)" />
          }
        </div>
        <div class="foot-right">
          @if (usage(); as u) { <app-usage-ring [usage]="u" /> }
          @if (showStop()) {
            <button type="button" class="send stop" aria-label="Stop generation" title="Interrupt" (click)="interrupt()" data-action="stop">
              <svg width="12" height="12" viewBox="0 0 12 12" aria-hidden="true"><rect x="2" y="2" width="8" height="8" rx="1.5" fill="currentColor" /></svg>
            </button>
          } @else {
            <button type="submit" class="send" [disabled]="!canSend()" [attr.aria-label]="sendLabel()" [attr.title]="sendTitle()" (click)="sendClick($event)" data-action="send">
              @if (sendIcon() === 'arrow') {
                <svg width="14" height="14" viewBox="0 0 14 14" fill="none" aria-hidden="true"><path d="M7 11.5V2.5M7 2.5L3 6.5M7 2.5L11 6.5" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round" /></svg>
              } @else {
                <app-icon [name]="sendIcon() === 'steer' ? 'corner-up-right' : 'list-plus'" [size]="14" />
              }
            </button>
          }
        </div>
      </div>
    </form>
  `,
  changeDetection: ChangeDetectionStrategy.OnPush,
})
export class Composer {
  readonly store = input.required<SessionStore>();
  private readonly box = viewChild.required<ElementRef<HTMLTextAreaElement>>('box');

  private readonly state = computed(() => this.store().state());
  protected readonly draft = computed(() => this.store().draft());
  protected readonly live = computed(() => isLive(this.state()));
  protected readonly running = computed(() => this.state().runningTurn !== null);
  protected readonly watching = computed(() => {
    const d = this.state().driver;
    return d !== null && d.you === 'watcher' && d.actor !== null;
  });
  protected readonly canDrive = computed(() => this.live() && !this.watching());
  private readonly approval = computed(() => openRequests(this.state()).find((r) => r.request.kind === 'permission') ?? null);
  private readonly caps = computed(() => this.state().caps);
  protected readonly modes = computed<readonly Mode[]>(() => {
    const caps = this.caps()?.modes ?? [];
    const offered = this.state().applied?.available_modes ?? [];
    return offered.length > 0 ? caps.filter((m) => offered.includes(m)) : caps;
  });
  /** A mode switch sent and not yet applied; forgotten when the composer shows another session. */
  protected readonly pendingMode = linkedSignal<SessionStore, Mode | null>({ source: this.store, computation: () => null });
  protected readonly mode = computed<Mode>(() => this.pendingMode() ?? this.state().applied?.settings.mode ?? this.state().desired?.mode ?? 'auto');
  /** What the access picker shows: the mode, or the one Build returns to while in plan. */
  private readonly lastAccess = signal<Mode>('auto');
  protected readonly accessMode = computed(() => (this.mode() === 'plan' ? this.lastAccess() : this.mode()));
  protected readonly canPlan = computed(() => this.modes().includes('plan'));
  protected readonly models = computed(() => (this.caps()?.model_switch ? this.state().applied?.available_models ?? [] : []));
  protected readonly model = computed(() => this.state().applied?.settings.model ?? this.state().desired?.model ?? null);
  protected readonly usage = computed(() => this.state().usage);

  private readonly slashOpen = linkedSignal<SessionStore, boolean>({ source: this.store, computation: () => true });
  protected readonly slashIndex = signal(0);
  protected readonly slash = computed(() => {
    const m = this.draft().match(/^\/(\S*)$/);
    if (!m || !this.slashOpen() || !this.live()) return [];
    return matchCommands(this.state().commands, m[1] ?? '').slice(0, 12);
  });

  protected readonly hasText = computed(() => this.draft().trim().length > 0);
  protected readonly showStop = computed(() => this.running() && !this.hasText() && this.live() && !this.watching());
  protected readonly canSend = computed(() => this.live() && !this.watching() && this.hasText());
  protected readonly sendIcon = computed(() => (!this.running() || this.approval() ? 'arrow' : this.caps()?.steer ? 'steer' : 'queue'));
  protected readonly sendLabel = computed(() => (this.approval() ? 'Decline with feedback' : this.sendIcon() === 'steer' ? 'Steer message' : this.sendIcon() === 'queue' ? 'Queue message' : 'Submit message'));
  protected readonly sendTitle = computed(() => (this.sendIcon() === 'steer' ? 'Click to steer, ⌘-click or ⌘↵ to queue' : null));
  protected readonly placeholder = computed(() => {
    const t = this.state().task;
    if (t?.state === 'awaiting_credential') return 'Sign in to start this session';
    if (!this.live()) return t && ['succeeded', 'failed', 'timed_out', 'cancelled'].includes(t.state) ? 'This session has ended' : 'Connecting to the session…';
    if (this.watching()) return 'Someone else is driving this session';
    if (this.approval()) return 'Send feedback to decline this request';
    if (this.running()) return this.caps()?.steer ? 'Steer the running turn, or ⌘↵ to queue the next' : 'Queue the next message';
    return 'Ask anything. / commands';
  });

  constructor() {
    // The access mode Build returns to, and the switch in flight until the agent reports it applied.
    effect(() => {
      const m = this.state().applied?.settings.mode ?? this.state().desired?.mode;
      if (m && m !== 'plan') this.lastAccess.set(m);
      if (m && m === this.pendingMode()) this.pendingMode.set(null);
    });
    afterRenderEffect(() => {
      this.draft();
      const el = this.box().nativeElement;
      el.style.height = 'auto';
      el.style.height = `${el.scrollHeight}px`;
    });
  }

  protected onInput(e: Event): void {
    this.store().draft.set((e.target as HTMLTextAreaElement).value);
    this.slashOpen.set(true);
    this.slashIndex.set(0);
  }

  protected onKey(e: KeyboardEvent): void {
    const menu = this.slash();
    if (menu.length > 0) {
      if (e.key === 'ArrowDown' || e.key === 'ArrowUp') {
        e.preventDefault();
        this.slashIndex.update((i) => (i + (e.key === 'ArrowDown' ? 1 : menu.length - 1)) % menu.length);
        return;
      }
      if ((e.key === 'Enter' && !e.shiftKey && !e.isComposing) || e.key === 'Tab') {
        e.preventDefault();
        const pick = menu[this.slashIndex()];
        if (pick) this.pickCommand(pick.name);
        return;
      }
      if (e.key === 'Escape') {
        e.preventDefault();
        this.slashOpen.set(false);
        return;
      }
    }
    if (e.key === 'Enter' && !e.shiftKey && !e.altKey && !e.isComposing) {
      e.preventDefault();
      this.submit(e.metaKey || e.ctrlKey ? 'queue' : 'default');
    }
  }

  protected sendClick(e: MouseEvent): void {
    if (e.metaKey || e.ctrlKey) {
      e.preventDefault();
      this.submit('queue');
    }
  }

  // [value] only writes when the bound value changes; typing then Enter before a render leaves it at the old value,
  // so a set back to it would not reach the element.
  private setDraft(text: string): void {
    this.store().draft.set(text);
    this.box().nativeElement.value = text;
  }

  protected pickCommand(name: string): void {
    this.setDraft(`/${name} `);
    this.slashOpen.set(false);
    this.box().nativeElement.focus();
  }

  protected async submit(kind: SendKind): Promise<void> {
    const text = this.draft().trim();
    if (!text || !this.canSend()) return;
    const store = this.store();
    const approval = this.approval();
    // Typing while a permission waits declines it, with the text as the reason the agent reads.
    const cmd = approval && kind === 'default'
      ? answer(approval.request, 'deny', text)
      : { kind: 'send' as const, text, dispatch: this.running() && kind === 'default' && this.caps()?.steer ? ('steer' as const) : ('queue' as const) };
    this.setDraft('');
    const receipt = await store.command(cmd);
    if (receipt.ok || store.draft() !== '') return;
    if (this.store() === store) this.setDraft(text);
    else store.draft.set(text);
  }

  protected interrupt(): void {
    void this.store().command({ kind: 'interrupt' });
  }

  protected async setMode(mode: Mode): Promise<void> {
    this.pendingMode.set(mode);
    const receipt = await this.store().command({ kind: 'configure', mode });
    if (!receipt.ok) this.pendingMode.set(null);
  }

  protected togglePlan(): void {
    void this.setMode(this.mode() === 'plan' ? this.lastAccess() : 'plan');
  }

  protected setModel(model: string): void {
    void this.store().command({ kind: 'configure', model });
  }
}
