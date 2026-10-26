import { ChangeDetectionStrategy, Component, signal } from '@angular/core';
import { newId } from '../../data/api';
import { customKey, SPEC, SPEC_TASKS } from '../../domain/spec-tasks';
import { Icon } from '../icon';
import { ProviderPicker, TaskToRun } from './provider-picker';

/** The spec's backlog, plus a free-text task. Running one opens the provider picker. */
@Component({
  selector: 'app-tasks-page',
  imports: [Icon, ProviderPicker],
  host: { class: 'main' },
  template: `
    <div class="tasks-page">
      <div class="chat-lane">
        <div class="hero">
          <h1>What should we build in <b>{{ spec.name }}</b>?</h1>
          <p>Repository <span class="mono">{{ spec.repo }}</span> · each task runs as its own agent session in the cloud and lands on its own branch.</p>
        </div>
        <p class="section-label">Backlog</p>
        <div class="task-list">
          @for (t of tasks; track t.key) {
            <div class="task-card" [attr.data-task]="t.key">
              <div class="grow">
                <h3>{{ t.title }}</h3>
                <p>{{ t.instruction }}</p>
                <span class="task-key">{{ t.key }}</span>
              </div>
              <button type="button" class="btn sm primary" (click)="run(t)" data-action="run-task"><app-icon name="play" [size]="12" />Run</button>
            </div>
          }
        </div>
        <p class="section-label">Something else</p>
        <form class="task-card" style="flex-direction:column;align-items:stretch" (submit)="$event.preventDefault(); runCustom()">
          <label class="sr-only" for="custom">Instruction</label>
          <textarea id="custom" class="input" rows="3" placeholder="Describe a task for the agent, e.g. Add a discounts module with a percentage discount and tests." [value]="custom()" (input)="custom.set($any($event.target).value)" data-role="custom-instruction"></textarea>
          <div class="step-actions"><button type="submit" class="btn sm primary" [disabled]="!custom().trim()" data-action="run-custom"><app-icon name="play" [size]="12" />Run</button></div>
        </form>
      </div>
    </div>
    @if (picking(); as t) { <app-provider-picker [task]="t" (closed)="picking.set(null)" /> }
  `,
  changeDetection: ChangeDetectionStrategy.OnPush,
})
export class TasksPage {
  protected readonly spec = SPEC;
  protected readonly tasks = SPEC_TASKS;
  protected readonly custom = signal('');
  protected readonly picking = signal<TaskToRun | null>(null);

  protected run(t: TaskToRun): void {
    this.picking.set(t);
  }

  protected runCustom(): void {
    const instruction = this.custom().trim();
    if (!instruction) return;
    const title = instruction.split('\n')[0]?.slice(0, 120) ?? instruction;
    this.picking.set({ key: customKey(instruction, newId()), title, instruction });
  }
}
