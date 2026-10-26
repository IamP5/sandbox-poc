import { ChangeDetectionStrategy, Component, computed, input, Type } from '@angular/core';
import { diffStat, DiffLine, lineDiff } from '../../domain/diff';
import { ToolCall, ToolKind } from '../../domain/wire';

const OUTPUT_CAP = 16_000; // the runner keeps the tail of longer output

/** A command: its command line and output, the way a terminal would show them. */
@Component({
  selector: 'app-command-card',
  template: `
    <div class="tool-card">
      <div class="tool-card-body">
        <div class="cmdline">$ {{ command() }}</div>
        @if (truncated()) { <div class="note-text">Earlier output not shown</div> }
        @if (call().output) {
          <pre class="cmd-output">{{ call().output }}</pre>
        } @else if (finished()) {
          <div class="note-text">No output.</div>
        }
      </div>
    </div>
  `,
  changeDetection: ChangeDetectionStrategy.OnPush,
})
export class CommandCard {
  readonly call = input.required<ToolCall>();
  protected readonly command = computed(() => this.call().input_summary || this.call().title);
  protected readonly truncated = computed(() => this.call().output.length >= OUTPUT_CAP);
  protected readonly finished = computed(() => ['completed', 'failed', 'cancelled'].includes(this.call().status));
}

interface FileDiff {
  readonly path: string;
  readonly lines: readonly DiffLine[];
  readonly added: number;
  readonly removed: number;
  readonly created: boolean;
  readonly truncated: boolean;
}

/** A file change: each file's diff, folded around the changed lines. */
@Component({
  selector: 'app-diff-card',
  template: `
    @for (file of files(); track file.path) {
      <div class="tool-card">
        <div class="tool-card-head">
          <span class="mono truncate grow">{{ file.path }}</span>
          @if (file.created) { <span class="badge ok">new</span> }
          <span class="mono stat-add">+{{ file.added }}</span><span class="mono stat-del">−{{ file.removed }}</span>
        </div>
        <div class="diff">
          @for (line of file.lines; track $index) {
            @if (line.kind === 'skip') {
              <div class="diff-skip">{{ line.count }} unchanged lines</div>
            } @else {
              <div class="diff-line" [class.add]="line.kind === 'add'" [class.del]="line.kind === 'del'">
                <span class="ln">{{ line.new ?? line.old }}</span><span class="sign">{{ line.kind === 'add' ? '+' : line.kind === 'del' ? '−' : ' ' }}</span><span>{{ line.text }}</span>
              </div>
            }
          }
        </div>
        @if (file.truncated) { <div class="diff-skip">Cut at 64 KB. The turn's commit has the whole change.</div> }
      </div>
    }
    @for (text of texts(); track $index) { <pre class="detail-pre">{{ text }}</pre> }
    @if (files().length === 0 && texts().length === 0 && call().input_summary) { <pre class="detail-pre">{{ call().input_summary }}</pre> }
  `,
  changeDetection: ChangeDetectionStrategy.OnPush,
})
export class DiffCard {
  readonly call = input.required<ToolCall>();
  protected readonly files = computed<FileDiff[]>(() =>
    this.call().content.flatMap((c) => {
      if (c.type !== 'diff') return [];
      const lines = lineDiff(c.old_text, c.new_text);
      return [{ path: c.path, lines, ...diffStat(lines), created: c.old_text === null, truncated: c.truncated }];
    }),
  );
  protected readonly texts = computed(() => this.call().content.flatMap((c) => (c.type === 'text' && c.text ? [c.text] : [])));
}

/** Any other tool: what it was asked, what it said, and its output. */
@Component({
  selector: 'app-tool-card',
  template: `
    @if (call().input_summary) { <pre class="detail-pre">{{ call().input_summary }}</pre> }
    @for (text of texts(); track $index) { <pre class="detail-pre">{{ text }}</pre> }
    @if (call().output) { <pre class="cmd-output">{{ call().output }}</pre> }
    @if (call().locations.length) { <div class="note-text mono">{{ locations() }}</div> }
  `,
  changeDetection: ChangeDetectionStrategy.OnPush,
})
export class ToolCard {
  readonly call = input.required<ToolCall>();
  protected readonly texts = computed(() => this.call().content.flatMap((c) => (c.type === 'text' && c.text ? [c.text] : c.type === 'diff' ? [`${c.path}\n${c.new_text}`] : [])));
  protected readonly locations = computed(() => this.call().locations.join('  '));
}

/** Which card draws a tool call, by its kind. A kind with no card of its own gets the fallback. */
export const TOOL_CARDS: Partial<Record<ToolKind, Type<{ call: unknown }>>> = {
  execute: CommandCard,
  edit: DiffCard,
  delete: DiffCard,
  move: DiffCard,
};

export function cardFor(kind: ToolKind): Type<{ call: unknown }> {
  return TOOL_CARDS[kind] ?? ToolCard;
}
