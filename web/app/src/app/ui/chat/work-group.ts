import { NgComponentOutlet } from '@angular/common';
import { ChangeDetectionStrategy, Component, computed, input, output, signal, Type } from '@angular/core';
import { Row, WorkEntry, WorkIcon } from '../../domain/rows';
import { Icon, IconName } from '../icon';
import { cardFor } from './tool-cards';

const ICON: Record<WorkIcon, IconName> = {
  read: 'eye', edit: 'square-pen', command: 'terminal', search: 'search', web: 'globe', tool: 'wrench', reasoning: 'brain',
  question: 'message-circle', error: 'circle-alert',
};

interface EntryView {
  readonly id: string;
  readonly icon: IconName;
  readonly label: string;
  readonly failed: boolean;
  readonly running: boolean;
  readonly open: boolean;
  readonly card: Type<unknown> | null;
  readonly inputs: Record<string, unknown>;
  readonly text: string;
}

type WorkRow = Extract<Row, { kind: 'work' }>;

/** The agent's work between two messages: one line per group, opened on demand to its entries and their cards. */
@Component({
  selector: 'app-work-group',
  imports: [Icon, NgComponentOutlet],
  template: `
    <div class="work row">
      <button type="button" class="work-line" [class.failed]="failed()" [attr.aria-expanded]="open()" (click)="toggled.emit()">
        <span class="slot">
          @if (row().live) { <app-icon name="loader" [size]="14" class="spin" /> } @else { <app-icon [name]="icon()" /> }
        </span>
        <span class="grow truncate" [class.shine]="row().live">{{ row().summary }}</span>
        @if (failed()) { <app-icon name="x" [size]="12" /> }
        <app-icon name="chevron-right" [size]="12" class="chev" />
      </button>
      @if (open()) {
        <div class="work-body" [class.single]="single()">
          @for (entry of entries(); track entry.id) {
            @if (!single()) {
              <button type="button" class="work-line" [class.failed]="entry.failed" [attr.aria-expanded]="entry.open" (click)="toggleEntry(entry.id)">
                <span class="slot"><app-icon [name]="entry.icon" /></span>
                <span class="grow truncate" [class.shine]="entry.running">{{ entry.label }}</span>
                <app-icon name="chevron-right" [size]="12" class="chev" />
              </button>
            }
            @if (entry.open) {
              @if (entry.card) {
                <ng-container *ngComponentOutlet="entry.card; inputs: entry.inputs" />
              } @else if (entry.text) {
                <pre class="detail-pre">{{ entry.text }}</pre>
              }
            }
          }
        </div>
      }
    </div>
  `,
  changeDetection: ChangeDetectionStrategy.OnPush,
})
export class WorkGroup {
  readonly row = input.required<WorkRow>();
  readonly open = input(false);
  readonly toggled = output<void>();
  private readonly openEntries = signal<ReadonlySet<string>>(new Set());

  protected readonly single = computed(() => this.row().entries.length === 1);
  protected readonly icon = computed(() => ICON[this.row().icon]);
  protected readonly failed = computed(() => this.row().entries.some((e) => e.failed));
  protected readonly entries = computed<EntryView[]>(() => {
    const single = this.single();
    const opened = this.openEntries();
    return this.row().entries.map((e) => view(e, single || opened.has(e.id)));
  });

  protected toggleEntry(id: string): void {
    this.openEntries.update((s) => {
      const next = new Set(s);
      if (!next.delete(id)) next.add(id);
      return next;
    });
  }
}

function view(e: WorkEntry, open: boolean): EntryView {
  const base = { id: e.id, icon: ICON[e.icon], label: e.label, failed: e.failed, running: e.running, open };
  switch (e.kind) {
    case 'tool':
      return { ...base, card: cardFor(e.call.kind), inputs: { call: e.call }, text: '' };
    case 'thought':
      return { ...base, card: null, inputs: {}, text: e.text };
    case 'request':
      return { ...base, card: null, inputs: {}, text: `${e.request.title}\n\n${e.outcome}` };
  }
}
