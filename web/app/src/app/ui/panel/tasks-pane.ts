import { ChangeDetectionStrategy, Component, computed, input } from '@angular/core';
import { SessionState } from '../../domain/session';
import { commands } from '../../domain/workspace';
import { RunList, RunView } from './run-list';

/** The commands the session ran, background ones included: running ones first. */
@Component({
  selector: 'app-tasks-pane',
  imports: [RunList],
  template: `
    <div class="pane" data-role="tasks-pane">
      @if (runs().length === 0) {
        <div class="panel-empty">No commands have run yet.</div>
      } @else {
        <div class="pane-scroll"><app-run-list [runs]="runs()" icon="terminal" finishedLabel="Finished" /></div>
      }
    </div>
  `,
  changeDetection: ChangeDetectionStrategy.OnPush,
})
export class TasksPane {
  readonly state = input.required<SessionState>();
  protected readonly runs = computed<RunView[]>(() =>
    commands(this.state()).map((c) => ({
      id: c.id, title: `$ ${c.command}`, mono: true, badge: c.background ? 'background' : null, status: c.status, startedAt: c.startedAt,
      doneAt: c.doneAt, ask: '', work: null, output: c.output,
    })),
  );
}
