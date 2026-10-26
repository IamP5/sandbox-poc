import { ChangeDetectionStrategy, Component, computed, input } from '@angular/core';
import { SessionState } from '../../domain/session';
import { agents } from '../../domain/workspace';
import { RunList, RunView } from './run-list';

/** The subagents the session started (Claude Code's Task tool): running ones first. */
@Component({
  selector: 'app-agents-pane',
  imports: [RunList],
  template: `
    <div class="pane" data-role="agents-pane">
      @if (runs().length === 0) {
        <div class="panel-empty">No subagents in this session.</div>
      } @else {
        <div class="pane-scroll"><app-run-list [runs]="runs()" icon="bot" finishedLabel="Previous agents" /></div>
      }
    </div>
  `,
  changeDetection: ChangeDetectionStrategy.OnPush,
})
export class AgentsPane {
  readonly state = input.required<SessionState>();
  protected readonly runs = computed<RunView[]>(() =>
    agents(this.state()).map((a) => ({
      id: a.id, title: a.title, mono: false, badge: a.agentType || null, status: a.status, startedAt: a.startedAt, doneAt: a.doneAt,
      ask: a.prompt, work: a.work, output: a.output,
    })),
  );
}
