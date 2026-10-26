import { ChangeDetectionStrategy, Component, computed, inject, input, output } from '@angular/core';
import { Clock } from '../../data/clock';
import { SessionStore } from '../../data/session-store';
import { Row, rows } from '../../domain/rows';
import { between, duration } from '../../domain/time';
import { Icon } from '../icon';
import { Markdown } from '../markdown/markdown';
import { WorkGroup } from './work-group';

type RowView = Exclude<Row, { kind: 'work' }> | (Extract<Row, { kind: 'work' }> & { readonly open: boolean });

/** The thread's rows, in order, and a working line while a turn runs. */
@Component({
  selector: 'app-timeline',
  imports: [Markdown, WorkGroup, Icon],
  template: `
    <div class="chat-lane" data-role="timeline">
      @for (row of rows(); track row.id) {
        @if (row.kind === 'user') {
          <div class="row user" data-role="user-message">
            <div class="bubble">{{ row.text }}</div>
            <div class="bubble-meta">{{ row.label }}</div>
          </div>
        } @else if (row.kind === 'assistant') {
          <div class="row assistant" data-role="assistant-message"><app-markdown [text]="row.text" [streaming]="row.streaming" /></div>
        } @else if (row.kind === 'work') {
          <app-work-group [row]="row" [open]="row.open" (toggled)="toggle(row.id)" data-role="work" />
        } @else if (row.kind === 'plan') {
          <section class="plan-card" data-role="plan">
            <h3><span class="badge">Plan</span> {{ row.done }}/{{ row.entries.length }} done</h3>
            <ol>
              @for (entry of row.entries; track $index) {
                <li [class]="entry.status">
                  <app-icon [name]="entry.status === 'completed' ? 'circle-check' : entry.status === 'in_progress' ? 'circle-dot-dashed' : 'circle-dashed'" [size]="14" />
                  <span>{{ entry.content }}</span>
                </li>
              }
            </ol>
          </section>
        } @else if (row.kind === 'turn-end') {
          <div class="turn-end" [class.failed]="row.failed" data-role="turn-end">{{ row.text }}</div>
        } @else if (row.kind === 'notice') {
          <div class="divider" [class.error]="row.tone === 'error'" data-role="notice"><span>{{ row.text }}</span></div>
        }
      } @empty {
        @if (empty(); as text) { <div class="empty-thread">{{ text }}</div> }
      }
      @if (working(); as w) {
        <div class="working" data-role="working"><span class="pulse">{{ w }}</span></div>
      }
    </div>
  `,
  changeDetection: ChangeDetectionStrategy.OnPush,
})
export class Timeline {
  readonly store = input.required<SessionStore>();
  /** The person opened a group: the scroller should stop following. */
  readonly opened = output<void>();
  private readonly clock = inject(Clock);

  protected readonly rows = computed<RowView[]>(() => {
    const open = this.store().expanded();
    return rows(this.store().state(), Date.now()).map((r) => (r.kind === 'work' ? { ...r, open: open.has(r.id) } : r));
  });
  protected readonly empty = computed(() => {
    const s = this.store().state();
    if (!s.synced) return null;
    if (s.task?.state === 'awaiting_credential') return 'The first turn starts once you sign in.';
    if (s.task?.state === 'queued' || s.task?.state === 'starting') return 'Starting the sandbox…';
    return 'Send a message to start the conversation.';
  });
  protected readonly working = computed(() => {
    const s = this.store().state();
    if (s.runningTurn === null) return s.task?.state === 'starting' || s.task?.state === 'queued' ? 'Starting the sandbox…' : null;
    const turn = s.items[`turn:${s.runningTurn}`];
    const took = turn?.kind === 'turn' ? between(turn.startedAt, null, this.clock.now()) : null;
    return took === null ? 'Working…' : `Working for ${duration(took)}`;
  });

  protected toggle(id: string): void {
    if (!this.store().expanded().has(id)) this.opened.emit();
    this.store().toggle(id);
  }
}
