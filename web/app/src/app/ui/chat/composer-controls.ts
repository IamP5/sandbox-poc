import { ChangeDetectionStrategy, Component, computed, input, output, signal } from '@angular/core';
import { ACCESS_MODES } from '../../domain/commands';
import { Mode, Usage } from '../../domain/wire';
import { Icon } from '../icon';

/** The access mode (our ask / edits / auto, in t3code's words), limited to what the agent can do. */
@Component({
  selector: 'app-access-picker',
  imports: [Icon],
  template: `
    <div class="menu">
      <button type="button" class="ctl" [attr.aria-expanded]="open()" (click)="open.set(!open())" [disabled]="disabled()" aria-label="Access mode" data-action="access-mode">
        <app-icon [name]="current().icon" />{{ current().label }}@if (pending()) {<span class="muted">…</span>}<app-icon name="chevron-down" [size]="14" />
      </button>
      @if (open()) {
        <div class="menu-pop up" role="menu">
          @for (m of options(); track m.mode) {
            <button type="button" class="menu-item" role="menuitemradio" [attr.aria-checked]="m.mode === mode()" (click)="pick(m.mode)">
              <app-icon [name]="m.icon" [size]="14" />
              <span><b>{{ m.label }}</b><small>{{ m.description }}</small></span>
              @if (m.mode === mode()) { <app-icon name="check" [size]="14" class="check" /> }
            </button>
          }
        </div>
      }
    </div>
  `,
  changeDetection: ChangeDetectionStrategy.OnPush,
})
export class AccessPicker {
  readonly mode = input.required<Mode>();
  readonly modes = input.required<readonly Mode[]>();
  readonly pending = input(false);
  readonly disabled = input(false);
  readonly picked = output<Mode>();
  protected readonly open = signal(false);
  protected readonly options = computed(() => ACCESS_MODES.filter((m) => this.modes().includes(m.mode)));
  protected readonly current = computed(() => ACCESS_MODES.find((m) => m.mode === this.mode()) ?? ACCESS_MODES.find((m) => m.mode === 'auto')!);

  protected pick(mode: Mode): void {
    this.open.set(false);
    if (mode !== this.mode()) this.picked.emit(mode);
  }
}

/** The models the agent offers, when it can switch. */
@Component({
  selector: 'app-model-picker',
  imports: [Icon],
  template: `
    <div class="menu">
      <button type="button" class="ctl" [attr.aria-expanded]="open()" (click)="open.set(!open())" [disabled]="disabled()" aria-label="Model" data-action="model">
        <app-icon name="cpu" />{{ model() ?? 'Default model' }}<app-icon name="chevron-down" [size]="14" />
      </button>
      @if (open()) {
        <div class="menu-pop up" role="menu">
          @for (m of models(); track m) {
            <button type="button" class="menu-item" role="menuitemradio" [attr.aria-checked]="m === model()" (click)="pick(m)">
              <span class="mono">{{ m }}</span>
              @if (m === model()) { <app-icon name="check" [size]="14" class="check" /> }
            </button>
          }
        </div>
      }
    </div>
  `,
  changeDetection: ChangeDetectionStrategy.OnPush,
})
export class ModelPicker {
  readonly model = input<string | null>(null);
  readonly models = input.required<readonly string[]>();
  readonly disabled = input(false);
  readonly picked = output<string>();
  protected readonly open = signal(false);

  protected pick(model: string): void {
    this.open.set(false);
    if (model !== this.model()) this.picked.emit(model);
  }
}

/** The context window as a ring, from agent.usage. */
@Component({
  selector: 'app-usage-ring',
  template: `
    <span class="ring" [attr.title]="title()" role="img" [attr.aria-label]="title()" data-role="usage">
      <svg width="20" height="20" viewBox="0 0 24 24">
        <circle class="track" cx="12" cy="12" r="9.75" />
        <circle class="fill" [class.hot]="fraction() > 0.9" cx="12" cy="12" r="9.75" [attr.stroke-dasharray]="dash()" />
      </svg>
    </span>
  `,
  changeDetection: ChangeDetectionStrategy.OnPush,
})
export class UsageRing {
  readonly usage = input.required<Usage>();
  protected readonly fraction = computed(() => {
    const u = this.usage();
    return u.used !== null && u.size ? Math.min(1, u.used / u.size) : 0;
  });
  protected readonly dash = computed(() => {
    const c = 2 * Math.PI * 9.75;
    return `${(c * this.fraction()).toFixed(2)} ${c.toFixed(2)}`;
  });
  protected readonly title = computed(() => {
    const u = this.usage();
    const k = (n: number) => (n >= 1000 ? `${Math.round(n / 1000)}k` : String(n));
    const window = u.used !== null && u.size ? `Context window · ${Math.round(this.fraction() * 100)}% · ${k(u.used)}/${k(u.size)}` : 'Context window';
    return u.cost ? `${window} · ${u.cost.amount.toFixed(2)} ${u.cost.currency}` : window;
  });
}
