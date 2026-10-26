import { ChangeDetectionStrategy, Component, computed, input, linkedSignal, signal } from '@angular/core';
import { SessionStore } from '../../data/session-store';
import { answer, approvalTitle, canAlwaysAllow, Choice, questionAnswer, questionFields } from '../../domain/commands';
import { OpenRequest } from '../../domain/session';
import { Icon } from '../icon';
import { Markdown } from '../markdown/markdown';

/** A permission the agent waits on, attached above the composer: Decline, Approve, or Always allow. */
@Component({
  selector: 'app-approval-panel',
  imports: [Icon],
  template: `
    <div class="attached approval" role="region" aria-label="Approval" data-role="approval">
      <div class="attached-head">
        <app-icon name="shield" [size]="14" class="title" />
        <span class="title">{{ title() }}</span>
        @if (count() > 1) { <span style="margin-left:auto">1/{{ count() }}</span> }
      </div>
      <div class="approval-body">
        <div class="approval-detail">{{ detail() }}</div>
        <div class="approval-actions">
          <button type="button" class="btn xs" [disabled]="busy()" (click)="decide('deny')" data-action="decline">Decline</button>
          <button type="button" class="btn xs primary" [disabled]="busy()" (click)="decide('allow_once')" data-action="approve">Approve</button>
          @if (always()) {
            <div class="menu">
              <button type="button" class="icon-btn" aria-label="More approval options" [attr.aria-expanded]="more()" (click)="more.set(!more())"><app-icon name="ellipsis" /></button>
              @if (more()) {
                <div class="menu-pop up-right" role="menu">
                  <button type="button" class="menu-item" role="menuitem" (click)="decide('allow_always')" data-action="always-allow">
                    <span><b>Always allow</b><small class="mono">{{ ruleText() }}</small></span>
                  </button>
                </div>
              }
            </div>
          }
        </div>
      </div>
    </div>
  `,
  changeDetection: ChangeDetectionStrategy.OnPush,
})
export class ApprovalPanel {
  readonly store = input.required<SessionStore>();
  readonly request = input.required<OpenRequest>();
  readonly count = input(1);
  protected readonly busy = linkedSignal<OpenRequest, boolean>({ source: this.request, computation: () => false });
  protected readonly more = signal(false);
  protected readonly title = computed(() => approvalTitle(this.request().request));
  protected readonly always = computed(() => canAlwaysAllow(this.request().request));
  protected readonly ruleText = computed(() => this.request().request.rule_prefix ?? 'this request, for this session');
  protected readonly detail = computed(() => {
    const r = this.request().request;
    const tool = r.tool_call_id ? this.store().state().items[`tool:${r.tool_call_id}`] : undefined;
    const input = tool?.kind === 'tool' && tool.call.input_summary && tool.call.input_summary !== r.title ? `\n${tool.call.input_summary}` : '';
    return `${r.title}${input}`;
  });

  protected async decide(choice: Choice): Promise<void> {
    this.more.set(false);
    this.busy.set(true);
    const receipt = await this.store().command(answer(this.request().request, choice));
    if (!receipt.ok) this.busy.set(false);
  }
}

/** A question the agent asks (a form elicitation): its fields, and Submit. */
@Component({
  selector: 'app-question-panel',
  imports: [Markdown],
  template: `
    <form class="attached question" role="region" aria-label="Question" data-role="question" (submit)="$event.preventDefault(); submit()" (keydown)="digit($event)">
      <div class="attached-head"><span class="title">Question</span></div>
      <app-markdown [text]="request().request.title" />
      @for (f of fields(); track f.name) {
        @if (f.type === 'choice') {
          <fieldset style="border:0;padding:0;margin:0.5rem 0 0">
            <legend class="note-text">{{ f.label }}</legend>
            @for (o of f.options; track o.value; let i = $index) {
              <label class="option-row" [class.selected]="values()[f.name] === o.value">
                <input type="radio" [name]="f.name" [value]="o.value" [checked]="values()[f.name] === o.value" (change)="set(f.name, o.value)" />
                <span class="grow"><span style="font-weight:500">{{ o.label }}</span></span>
                @if (i < 9) { <span class="kbd">{{ i + 1 }}</span> }
              </label>
            }
          </fieldset>
        } @else if (f.type === 'boolean') {
          <label class="option-row"><input type="checkbox" [checked]="values()[f.name] === true" (change)="set(f.name, $any($event.target).checked)" /> {{ f.label }}</label>
        } @else {
          <label class="field" style="margin-top:0.5rem">{{ f.label }}
            <input class="input" [type]="f.type === 'number' ? 'number' : 'text'" [value]="values()[f.name] ?? ''" (input)="set(f.name, $any($event.target).value)" />
          </label>
        }
      }
      <div class="step-actions" style="margin-top:0.625rem">
        <button type="button" class="btn xs" [disabled]="busy()" (click)="skip()">Skip</button>
        <button type="submit" class="btn xs primary pill" [disabled]="busy()" data-action="submit-answer">{{ busy() ? 'Submitting…' : 'Submit answer' }}</button>
      </div>
    </form>
  `,
  changeDetection: ChangeDetectionStrategy.OnPush,
})
export class QuestionPanel {
  readonly store = input.required<SessionStore>();
  readonly request = input.required<OpenRequest>();
  protected readonly fields = computed(() => questionFields(this.request().request.question_schema));
  protected readonly values = linkedSignal<OpenRequest, Record<string, string | boolean>>({ source: this.request, computation: () => ({}) });
  protected readonly busy = linkedSignal<OpenRequest, boolean>({ source: this.request, computation: () => false });

  protected set(name: string, value: string | boolean): void {
    this.values.update((v) => ({ ...v, [name]: value }));
  }

  protected async submit(): Promise<void> {
    this.busy.set(true);
    const receipt = await this.store().command(questionAnswer(this.request().request, this.fields(), this.values()));
    if (!receipt.ok) this.busy.set(false);
  }

  /** 1-9 pick an option of the first choice field. */
  protected digit(e: KeyboardEvent): void {
    const n = Number(e.key);
    const field = this.fields().find((f) => f.type === 'choice');
    const option = field && n >= 1 && n <= 9 ? field.options[n - 1] : undefined;
    if (!field || !option || (e.target as HTMLElement).tagName === 'INPUT' && (e.target as HTMLInputElement).type === 'text') return;
    e.preventDefault();
    this.set(field.name, option.value);
  }

  protected async skip(): Promise<void> {
    this.busy.set(true);
    const receipt = await this.store().command(answer(this.request().request, 'deny'));
    if (!receipt.ok) this.busy.set(false);
  }
}
