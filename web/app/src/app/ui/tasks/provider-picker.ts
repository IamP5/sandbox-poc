import { afterNextRender, ChangeDetectionStrategy, Component, computed, ElementRef, inject, input, output, signal, viewChild } from '@angular/core';
import { Router } from '@angular/router';
import { ApiError } from '../../data/api';
import { Launcher } from '../../data/launcher';
import { Seats } from '../../data/seats';
import { nextStep, Provider, PROVIDERS, providerStatus, ProviderStatus, STATUS_LABEL, Step } from '../../domain/providers';
import { ConsentStep, EnableStep, EnrollStep, PasteStep } from '../connect/steps';
import { Icon } from '../icon';

export interface TaskToRun {
  readonly key: string;
  readonly title: string;
  readonly instruction: string;
}

const STATUS_TONE: Record<ProviderStatus, string> = {
  ready: 'badge ok', connected: 'badge ok', per_session: 'badge info', needs_sign_in: 'badge warn', expired: 'badge warn',
  needs_consent: 'badge warn', disabled: 'badge',
};

/**
 * Pick who runs a task. Each provider shows where it stands; picking one walks its remaining steps (tenant switch,
 * consent, sign-in) and then starts the session, live in auto mode, and opens it.
 */
@Component({
  selector: 'app-provider-picker',
  imports: [Icon, EnableStep, ConsentStep, EnrollStep, PasteStep],
  template: `
    <dialog #dlg class="picker" (close)="closed.emit()" (cancel)="closed.emit()" aria-labelledby="picker-title" data-role="provider-picker">
      <div class="picker-head">
        @if (chosen(); as p) {
          <button type="button" class="icon-btn" aria-label="Back" (click)="back()"><app-icon name="chevron-right" style="transform:rotate(180deg)" /></button>
          <span class="monogram lg">{{ p.monogram }}</span>
        }
        <div class="grow">
          <h2 id="picker-title">{{ chosen()?.label ?? 'Run with' }}</h2>
          <p class="truncate">{{ task().title }}</p>
        </div>
        <button type="button" class="icon-btn" aria-label="Close" (click)="dlg.close()"><app-icon name="x" /></button>
      </div>
      <div class="picker-body">
        @if (chosen(); as p) {
          @switch (step()) {
            @case ('enable') { <app-enable-step [provider]="p" (done)="advance()" /> }
            @case ('consent') { <app-consent-step [provider]="p" (done)="advance()" /> }
            @case ('connect') {
              @if (p.connect.kind === 'enroll') { <app-enroll-step [provider]="p" (done)="advance()" /> }
              @else { <app-paste-step [provider]="p" (done)="advance()" /> }
            }
            @default { <p class="muted">{{ starting() ? 'Starting the session…' : 'Checking ' + p.label + '…' }}</p> }
          }
          @if (error()) { <p class="error-text" role="alert">{{ error() }}</p> }
        } @else {
          @for (c of cards(); track c.provider.id) {
            <button type="button" class="provider-card" (click)="choose(c.provider)" [attr.data-provider]="c.provider.id">
              <span class="monogram lg">{{ c.provider.monogram }}</span>
              <span class="grow">
                <span class="name">{{ c.provider.label }}</span>
                @if (c.provider.experimental) { <span class="badge warn" style="margin-left:0.375rem"><app-icon name="flask" [size]="11" />Experimental</span> }
                <span class="sub" style="display:block">{{ c.sub }}</span>
              </span>
              <span [class]="c.tone">{{ c.label }}</span>
            </button>
          }
          @if (seatsError()) { <p class="note-text">Could not read your subscriptions; statuses may be stale.</p> }
        }
      </div>
    </dialog>
  `,
  changeDetection: ChangeDetectionStrategy.OnPush,
})
export class ProviderPicker {
  readonly task = input.required<TaskToRun>();
  readonly closed = output<void>();
  protected readonly dialog = viewChild.required<ElementRef<HTMLDialogElement>>('dlg');
  private readonly seats = inject(Seats);
  private readonly launcher = inject(Launcher);
  private readonly router = inject(Router);

  protected readonly chosen = signal<Provider | null>(null);
  protected readonly step = signal<Step | 'checking'>('checking');
  protected readonly starting = signal(false);
  protected readonly error = signal('');
  protected readonly seatsError = this.seats.error;
  private generation = 0;

  protected readonly cards = computed(() => {
    const seats = this.seats.byAgent();
    return PROVIDERS.map((p) => {
      const status = providerStatus(p, p.seat ? seats.get(p.seat) : undefined);
      const sub = p.rehearsal ? 'Rehearsal: no vendor account, streams, asks and takes its time'
        : p.connect.kind === 'in_session' ? `Your ${p.vendor} plan · sign in each session`
          : p.connect.kind === 'enroll' ? `Your ${p.vendor} plan · sign in once`
            : `Your ${p.vendor} plan · paste a key once`;
      return { provider: p, label: STATUS_LABEL[status], tone: STATUS_TONE[status], sub };
    });
  });

  constructor() {
    this.seats.reload();
    afterNextRender(() => this.dialog().nativeElement.showModal());
  }

  protected choose(p: Provider): void {
    this.chosen.set(p);
    void this.advance();
  }

  protected back(): void {
    this.generation++;
    this.chosen.set(null);
    this.error.set('');
    this.step.set('checking');
  }

  /** Read the seat as it is now and do whatever stands next; start the session once nothing does. */
  protected async advance(): Promise<void> {
    const p = this.chosen();
    if (!p) return;
    const generation = ++this.generation;
    this.step.set('checking');
    this.error.set('');
    try {
      const seat = p.seat ? await this.seats.fetch(p.seat) : undefined;
      if (generation !== this.generation) return;
      const step = nextStep(p, seat);
      if (step !== 'start') {
        this.step.set(step);
        return;
      }
      this.starting.set(true);
      const t = this.task();
      const task = await this.launcher.start(p, t.key, t.title, t.instruction);
      if (generation !== this.generation) return;
      this.seats.reload();
      this.dialog().nativeElement.close();
      await this.router.navigate(['/s', task.id]);
    } catch (e) {
      if (generation === this.generation) this.error.set(`Could not start: ${e instanceof ApiError ? e.message : String(e)}`);
    } finally {
      this.starting.set(false);
    }
  }
}
