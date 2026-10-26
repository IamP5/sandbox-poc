import { DOCUMENT } from '@angular/common';
import { ChangeDetectionStrategy, Component, computed, DestroyRef, ElementRef, inject, input, signal } from '@angular/core';
import { Prefs } from '../../data/prefs';
import { SessionState } from '../../domain/session';
import { agents, changes, commands, PANEL_TABS, PanelTab } from '../../domain/workspace';
import { Icon, IconName } from '../icon';
import { AgentsPane } from './agents-pane';
import { ChangesPane } from './changes-pane';
import { FilesPane } from './files-pane';
import { TasksPane } from './tasks-pane';

const TAB: Record<PanelTab, { readonly label: string; readonly icon: IconName }> = {
  changes: { label: 'Changes', icon: 'file-diff' },
  files: { label: 'Files', icon: 'list-tree' },
  agents: { label: 'Agents', icon: 'bot' },
  tasks: { label: 'Tasks', icon: 'terminal' },
};

const MIN_WIDTH = 360;
const SHEET_QUERY = '(max-width: 979px)';

/** The session's side panel: what it changed, the files it touched, its subagents, and its commands, in four tabs. */
@Component({
  selector: 'app-side-panel',
  imports: [Icon, ChangesPane, FilesPane, AgentsPane, TasksPane],
  host: { '(document:keydown.escape)': 'sheet() && prefs.closePanel()' },
  template: `
    @if (sheet()) { <div class="panel-scrim" (click)="prefs.closePanel()" data-action="close-sheet"></div> }
    <aside class="side-panel" [class.sheet]="sheet()" [style.--panel-width.px]="width()" aria-label="Session panel" data-role="side-panel">
      @if (!sheet()) {
        <div class="panel-resize" role="separator" aria-orientation="vertical" aria-label="Resize panel" (pointerdown)="resizeStart($event)"
          (pointermove)="resizeMove($event)" (pointerup)="resizeEnd($event)" (pointercancel)="resizeEnd($event)"></div>
      }
      <header class="panel-header">
        <div class="panel-tabs grow" role="tablist">
          @for (tab of tabs(); track tab.id) {
            <button type="button" role="tab" class="panel-tab" [attr.aria-selected]="tab.id === active()" (click)="prefs.showPanel(tab.id)" [attr.data-tab]="tab.id">
              <app-icon [name]="tab.icon" [size]="12" />{{ tab.label }}
              @if (tab.count > 0) {
                <span class="panel-count">@if (tab.live) { <span class="live-dot pulse"></span> }{{ tab.count }}</span>
              }
            </button>
          }
        </div>
        <button type="button" class="icon-btn" aria-label="Close panel" title="Close panel" (click)="prefs.closePanel()" data-action="close-panel">
          <app-icon name="x" [size]="14" />
        </button>
      </header>
      @switch (active()) {
        @case ('changes') { <app-changes-pane [state]="state()" [reveal]="reveal()" /> }
        @case ('files') { <app-files-pane [state]="state()" (opened)="showChange($event)" /> }
        @case ('agents') { <app-agents-pane [state]="state()" /> }
        @case ('tasks') { <app-tasks-pane [state]="state()" /> }
      }
    </aside>
  `,
  changeDetection: ChangeDetectionStrategy.OnPush,
})
export class SidePanel {
  readonly state = input.required<SessionState>();
  protected readonly prefs = inject(Prefs);
  private readonly host = inject<ElementRef<HTMLElement>>(ElementRef).nativeElement;

  protected readonly active = computed(() => this.prefs.panel().tab);
  /** A path the Changes pane should scroll to; a new object each time, so asking twice scrolls twice. */
  protected readonly reveal = signal<{ readonly path: string } | null>(null);

  protected readonly tabs = computed(() => {
    const s = this.state();
    const running = (runs: readonly { status: string }[]) => runs.filter((r) => r.status === 'running').length;
    const counts: Record<PanelTab, { count: number; live: boolean }> = {
      changes: { count: changes(s, { kind: 'all' }).length, live: false },
      files: { count: 0, live: false },
      agents: { count: running(agents(s)), live: true },
      tasks: { count: running(commands(s)), live: true },
    };
    return PANEL_TABS.map((id) => ({ id, ...TAB[id], ...counts[id] }));
  });

  protected readonly sheet = signal(false);
  private readonly dragWidth = signal<number | null>(null);
  protected readonly width = computed(() => this.dragWidth() ?? this.prefs.panel().width);
  private drag: { readonly x: number; readonly width: number } | null = null;

  constructor() {
    const media = inject(DOCUMENT).defaultView?.matchMedia?.(SHEET_QUERY);
    this.sheet.set(media?.matches ?? false);
    const follow = (e: MediaQueryListEvent) => this.sheet.set(e.matches);
    media?.addEventListener('change', follow);
    inject(DestroyRef).onDestroy(() => media?.removeEventListener('change', follow));
  }

  protected showChange(path: string): void {
    this.prefs.showPanel('changes');
    this.reveal.set({ path });
  }

  protected resizeStart(e: PointerEvent): void {
    (e.target as HTMLElement).setPointerCapture(e.pointerId);
    this.drag = { x: e.clientX, width: this.width() };
  }

  protected resizeMove(e: PointerEvent): void {
    if (this.drag) this.dragWidth.set(this.clamp(this.drag.width + this.drag.x - e.clientX));
  }

  protected resizeEnd(e: PointerEvent): void {
    if (!this.drag) return;
    this.prefs.setPanelWidth(this.clamp(this.drag.width + this.drag.x - e.clientX));
    this.drag = null;
    this.dragWidth.set(null);
  }

  private clamp(width: number): number {
    const row = this.host.parentElement?.clientWidth ?? window.innerWidth;
    const max = Math.min(window.innerWidth * 0.7, row - MIN_WIDTH);
    return Math.max(MIN_WIDTH, Math.min(max, width));
  }
}
