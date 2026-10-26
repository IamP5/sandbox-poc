import { afterNextRender, ChangeDetectionStrategy, Component, computed, effect, ElementRef, inject, Injector, input, signal, untracked } from '@angular/core';
import { SessionState } from '../../domain/session';
import { changedTurns, changes, changeTotals, DiffScope } from '../../domain/workspace';
import { FileDiffView } from '../file-diff';
import { Icon } from '../icon';

/** Every file the session changed, as one diff per file, for the whole session or one turn. */
@Component({
  selector: 'app-changes-pane',
  imports: [FileDiffView, Icon],
  template: `
    <div class="pane" data-role="changes-pane">
      @if (files().length === 0 && turns().length === 0) {
        <div class="panel-empty">No file changes yet.</div>
      } @else {
        <div class="pane-head">
          <select class="pane-select" aria-label="Which changes" [value]="scopeValue()" (change)="setScope($any($event.target).value)" data-role="changes-scope">
            <option value="all">All changes</option>
            @for (turn of turns(); track turn) { <option [value]="turn">Turn {{ turn }}</option> }
          </select>
          <span class="grow"></span>
          <span class="mono stat-add">+{{ totals().added }}</span><span class="mono stat-del">−{{ totals().removed }}</span>
          <button type="button" class="icon-btn" [attr.aria-label]="anyOpen() ? 'Collapse all' : 'Expand all'" [attr.title]="anyOpen() ? 'Collapse all' : 'Expand all'" (click)="toggleAll()" data-action="toggle-all-diffs">
            <app-icon [name]="anyOpen() ? 'chevrons-down-up' : 'chevrons-up-down'" [size]="14" />
          </button>
        </div>
        <div class="pane-scroll">
          <ul class="change-list">
            @for (file of files(); track file.path) {
              <li>
                <button type="button" class="change-row" (click)="scrollTo(file.path)" [attr.title]="file.path" data-role="change-row">
                  <span class="mono truncate grow">{{ file.path }}</span>
                  <span class="touch" [class]="file.status">{{ file.status === 'added' ? 'A' : 'M' }}</span>
                  <span class="mono stat-add">+{{ file.added }}</span><span class="mono stat-del">−{{ file.removed }}</span>
                </button>
              </li>
            } @empty {
              <li class="panel-empty">No file changes in this turn.</li>
            }
          </ul>
          <div class="change-cards">
            @for (file of files(); track file.path) {
              <app-file-diff [file]="file" [collapsible]="true" [open]="!collapsed().has(file.path)" (openChange)="setOpen(file.path, $event)" />
            }
          </div>
        </div>
      }
    </div>
  `,
  changeDetection: ChangeDetectionStrategy.OnPush,
})
export class ChangesPane {
  readonly state = input.required<SessionState>();
  /** Scroll to this file's diff, showing it if it is out of scope or folded. */
  readonly reveal = input<{ readonly path: string } | null>(null);
  private readonly host = inject<ElementRef<HTMLElement>>(ElementRef).nativeElement;
  private readonly injector = inject(Injector);

  protected readonly scope = signal<DiffScope>({ kind: 'all' });
  protected readonly collapsed = signal<ReadonlySet<string>>(new Set());
  protected readonly turns = computed(() => changedTurns(this.state()));
  protected readonly files = computed(() => changes(this.state(), this.scope()));
  protected readonly totals = computed(() => changeTotals(this.files()));
  protected readonly scopeValue = computed(() => {
    const s = this.scope();
    return s.kind === 'all' ? 'all' : String(s.turn);
  });
  protected readonly anyOpen = computed(() => this.files().some((f) => !this.collapsed().has(f.path)));

  constructor() {
    effect(() => {
      const target = this.reveal();
      if (!target) return;
      untracked(() => {
        if (!this.files().some((f) => f.path === target.path)) this.scope.set({ kind: 'all' });
        this.setOpen(target.path, true);
        this.scrollTo(target.path);
      });
    });
  }

  protected setScope(value: string): void {
    this.scope.set(value === 'all' ? { kind: 'all' } : { kind: 'turn', turn: Number(value) });
  }

  protected setOpen(path: string, open: boolean): void {
    this.collapsed.update((s) => {
      const next = new Set(s);
      if (open) next.delete(path);
      else next.add(path);
      return next;
    });
  }

  protected toggleAll(): void {
    this.collapsed.set(this.anyOpen() ? new Set(this.files().map((f) => f.path)) : new Set());
  }

  protected scrollTo(path: string): void {
    afterNextRender(() => {
      const card = [...this.host.querySelectorAll<HTMLElement>('app-file-diff [data-path]')].find((el) => el.dataset['path'] === path);
      card?.scrollIntoView?.({ block: 'start' });
    }, { injector: this.injector });
  }
}
