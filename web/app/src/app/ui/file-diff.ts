import { NgTemplateOutlet } from '@angular/common';
import { ChangeDetectionStrategy, Component, input, model } from '@angular/core';
import { FileChange } from '../domain/workspace';
import { Icon } from './icon';

export type FileDiff = Pick<FileChange, 'path' | 'status' | 'lines' | 'added' | 'removed' | 'truncated'>;

/** One file's diff, folded around the changed lines: the chat's edit card and the Changes pane draw it the same. */
@Component({
  selector: 'app-file-diff',
  imports: [Icon, NgTemplateOutlet],
  template: `
    <div class="tool-card" [attr.data-path]="file().path">
      @if (collapsible()) {
        <button type="button" class="tool-card-head file-head" [attr.aria-expanded]="open()" (click)="open.set(!open())">
          <app-icon name="chevron-right" [size]="12" class="chev" />
          <ng-container *ngTemplateOutlet="head" />
        </button>
      } @else {
        <div class="tool-card-head"><ng-container *ngTemplateOutlet="head" /></div>
      }
      <ng-template #head>
        <span class="mono truncate grow">{{ file().path }}</span>
        @if (file().status === 'added') { <span class="badge ok">new</span> }
        <span class="mono stat-add">+{{ file().added }}</span><span class="mono stat-del">−{{ file().removed }}</span>
      </ng-template>
      @if (open()) {
        <div class="diff">
          @for (line of file().lines; track $index) {
            @if (line.kind === 'skip') {
              <div class="diff-skip">{{ line.count }} unchanged lines</div>
            } @else {
              <div class="diff-line" [class.add]="line.kind === 'add'" [class.del]="line.kind === 'del'">
                <span class="ln">{{ line.new ?? line.old }}</span><span class="sign">{{ line.kind === 'add' ? '+' : line.kind === 'del' ? '−' : ' ' }}</span><span>{{ line.text }}</span>
              </div>
            }
          }
        </div>
        @if (file().truncated) { <div class="diff-skip">Cut at 64 KB. The turn's commit has the whole change.</div> }
      }
    </div>
  `,
  changeDetection: ChangeDetectionStrategy.OnPush,
})
export class FileDiffView {
  readonly file = input.required<FileDiff>();
  readonly collapsible = input(false);
  readonly open = model(true);
}
