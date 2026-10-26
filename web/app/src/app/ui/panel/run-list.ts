import { ChangeDetectionStrategy, Component, computed, inject, input, signal } from '@angular/core';
import { Clock } from '../../data/clock';
import { WorkRow } from '../../domain/rows';
import { elapsed, RunStatus } from '../../domain/workspace';
import { Follow } from '../chat/follow';
import { toggled, WorkGroup } from '../chat/work-group';
import { Icon, IconName } from '../icon';

/** One row of the Agents or Tasks pane, as the pane words it. */
export interface RunView {
  readonly id: string;
  readonly title: string;
  readonly mono: boolean;
  readonly badge: string | null;
  readonly status: RunStatus;
  readonly startedAt: string;
  readonly doneAt: string | null;
  /** What the run was asked, shown above its output. */
  readonly ask: string;
  /** The tool calls the run made, as the chat draws them: a subagent's transcript. */
  readonly work: WorkRow | null;
  readonly output: string;
}

const STATUS_LABEL: Record<RunStatus, string> = { running: 'Running', done: 'Done', failed: 'Failed', stopped: 'Stopped' };

/** Runs in two groups, running and finished; a row opens to what it was asked and its output, following the tail. */
@Component({
  selector: 'app-run-list',
  imports: [Icon, Follow, WorkGroup],
  template: `
    @for (group of groups(); track group.label) {
      <div class="run-group-head">
        <span>{{ group.label }} · {{ group.rows.length }}</span>
        @if (group.failed) { <span class="badge err">{{ group.failed }} failed</span> }
      </div>
      @for (run of group.rows; track run.id) {
        <button type="button" class="run-row" [attr.aria-expanded]="opened().has(run.id)" (click)="toggle(run.id)" data-role="run-row" [attr.data-status]="run.status">
          <span class="run-icon"><app-icon [name]="icon()" [size]="14" /><span class="run-dot" [class]="run.status"></span></span>
          <span class="sr-only">{{ label[run.status] }}</span>
          <span class="truncate grow" [class.mono]="run.mono">{{ run.title }}</span>
          @if (run.badge) { <span class="badge">{{ run.badge }}</span> }
          <span class="run-time">{{ run.elapsed }}</span>
        </button>
        @if (opened().has(run.id)) {
          <div class="run-body">
            @if (run.ask) { <pre class="detail-pre">{{ run.ask }}</pre> }
            @if (run.work) {
              <app-work-group [row]="run.work" [open]="!closedWork().has(run.id)" (toggled)="toggleWork(run.id)" data-role="subagent-work" />
            }
            @if (run.output) {
              <pre class="cmd-output" [appFollow]="run.output">{{ run.output }}</pre>
            } @else {
              <div class="note-text">{{ run.status === 'running' ? 'No output yet.' : 'No output.' }}</div>
            }
          </div>
        }
      }
    }
  `,
  changeDetection: ChangeDetectionStrategy.OnPush,
})
export class RunList {
  readonly runs = input.required<readonly RunView[]>();
  readonly icon = input.required<IconName>();
  /** The heading over finished runs: "Previous agents". */
  readonly finishedLabel = input.required<string>();
  private readonly clock = inject(Clock);
  protected readonly label = STATUS_LABEL;
  protected readonly opened = signal<ReadonlySet<string>>(new Set());
  protected readonly closedWork = signal<ReadonlySet<string>>(new Set());

  protected readonly groups = computed(() => {
    const now = this.clock.now();
    const rows = this.runs().map((r) => ({ ...r, elapsed: elapsed(r, now) }));
    const running = rows.filter((r) => r.status === 'running');
    const finished = rows.filter((r) => r.status !== 'running');
    return [
      { label: 'Running', rows: running, failed: 0 },
      { label: this.finishedLabel(), rows: finished, failed: finished.filter((r) => r.status === 'failed').length },
    ].filter((g) => g.rows.length > 0);
  });

  protected toggle(id: string): void {
    this.opened.update((s) => toggled(s, id));
  }

  protected toggleWork(id: string): void {
    this.closedWork.update((s) => toggled(s, id));
  }
}
