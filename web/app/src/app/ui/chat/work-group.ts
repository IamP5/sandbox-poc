import { NgComponentOutlet } from '@angular/common';
import { ChangeDetectionStrategy, Component, computed, input, output, signal, Type } from '@angular/core';
import { WorkEntry, WorkIcon, WorkRow } from '../../domain/rows';
import { Icon, IconName } from '../icon';
import { cardFor } from './tool-cards';

const ICON: Record<WorkIcon, IconName> = {
  read: 'eye', edit: 'square-pen', command: 'terminal', search: 'search', web: 'globe', tool: 'wrench', agent: 'bot', reasoning: 'brain',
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
  /** A subagent's own calls, drawn as a work group of their own. */
  readonly work: WorkRow | null;
}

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
              @if (entry.work) {
                <app-work-group [row]="entry.work" [open]="!closedWork().has(entry.id)" (toggled)="toggleWork(entry.id)" data-role="subagent-work" />
              }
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
  /** A subagent's work shows as soon as its call opens, the way Claude Code shows a subagent's transcript. */
  protected readonly closedWork = signal<ReadonlySet<string>>(new Set());

  protected readonly single = computed(() => this.row().entries.length === 1);
  protected readonly icon = computed(() => ICON[this.row().icon]);
  protected readonly failed = computed(() => this.row().entries.some((e) => e.failed));
  protected readonly entries = computed<EntryView[]>(() => {
    const single = this.single();
    const opened = this.openEntries();
    return this.row().entries.map((e) => view(e, single || opened.has(e.id)));
  });

  protected toggleEntry(id: string): void {
    this.openEntries.update((s) => toggled(s, id));
  }

  protected toggleWork(id: string): void {
    this.closedWork.update((s) => toggled(s, id));
  }
}

export function toggled(s: ReadonlySet<string>, id: string): ReadonlySet<string> {
  const next = new Set(s);
  if (!next.delete(id)) next.add(id);
  return next;
}

function view(e: WorkEntry, open: boolean): EntryView {
  const base = { id: e.id, icon: ICON[e.icon], label: e.label, failed: e.failed, running: e.running, open };
  switch (e.kind) {
    case 'tool':
      return { ...base, card: cardFor(e.call.kind), inputs: { call: e.call }, text: '', work: e.work };
    case 'thought':
      return { ...base, card: null, inputs: {}, text: e.text, work: null };
    case 'request':
      return { ...base, card: null, inputs: {}, text: `${e.request.title}\n\n${e.outcome}`, work: null };
  }
}
