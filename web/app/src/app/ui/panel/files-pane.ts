import { ChangeDetectionStrategy, Component, computed, input, output, signal } from '@angular/core';
import { SessionState } from '../../domain/session';
import { FileNode, fileTree, Touch } from '../../domain/workspace';
import { Icon } from '../icon';

const TOUCH_LETTER: Record<Touch, string> = { read: 'R', modified: 'M', added: 'A' };

interface TreeRow {
  readonly node: FileNode;
  readonly depth: number;
  readonly open: boolean;
}

/** The files the session read or changed, as a tree. A changed file opens its diff. */
@Component({
  selector: 'app-files-pane',
  imports: [Icon],
  template: `
    <div class="pane" data-role="files-pane">
      @if (tree().length === 0) {
        <div class="panel-empty">The agent has not opened any files yet.</div>
      } @else {
        <div class="pane-head">
          <label class="pane-search grow"><app-icon name="search" [size]="12" />
            <input placeholder="Filter files" aria-label="Filter files" [value]="query()" (input)="query.set($any($event.target).value)" data-role="files-filter" />
          </label>
          <button type="button" class="icon-btn" [attr.aria-label]="allOpen() ? 'Collapse all' : 'Expand all'" [attr.title]="allOpen() ? 'Collapse all' : 'Expand all'" (click)="toggleAll()" data-action="toggle-all-dirs">
            <app-icon [name]="allOpen() ? 'chevrons-down-up' : 'chevrons-up-down'" [size]="14" />
          </button>
        </div>
        <div class="pane-note">Files this session read or changed</div>
        <div class="pane-scroll" role="tree" aria-label="Files">
          @for (row of rows(); track row.node.path + row.node.kind) {
            @if (row.node.kind === 'dir') {
              <button type="button" class="tree-row" role="treeitem" [attr.aria-expanded]="row.open" [style.padding-left.rem]="0.5 + row.depth * 0.875" (click)="toggle(row.node.path)">
                <app-icon name="chevron-right" [size]="12" class="chev" /><app-icon [name]="row.open ? 'folder-open' : 'folder'" [size]="14" class="muted" />
                <span class="truncate grow">{{ row.node.name }}</span>
              </button>
            } @else {
              <button type="button" class="tree-row file" role="treeitem" [class.read]="row.node.touch === 'read'" [style.padding-left.rem]="1.25 + row.depth * 0.875"
                [attr.title]="row.node.path" [disabled]="row.node.touch === 'read'" (click)="opened.emit(row.node.path)" data-role="file-row">
                <app-icon name="file-text" [size]="14" class="muted" /><span class="truncate grow">{{ row.node.name }}</span>
                <span class="touch" [class]="row.node.touch">{{ letter[row.node.touch] }}</span>
              </button>
            }
          } @empty {
            <div class="panel-empty">No files match.</div>
          }
        </div>
      }
    </div>
  `,
  changeDetection: ChangeDetectionStrategy.OnPush,
})
export class FilesPane {
  readonly state = input.required<SessionState>();
  /** A changed file the person picked: show its diff. */
  readonly opened = output<string>();
  protected readonly letter = TOUCH_LETTER;
  protected readonly query = signal('');
  private readonly closed = signal<ReadonlySet<string>>(new Set());

  protected readonly tree = computed(() => fileTree(this.state()));
  private readonly dirs = computed(() => dirPaths(this.tree()));
  protected readonly allOpen = computed(() => this.closed().size === 0);
  protected readonly rows = computed(() => flatten(this.tree(), 0, this.query().trim().toLowerCase(), this.closed()));

  protected toggle(path: string): void {
    this.closed.update((s) => {
      const next = new Set(s);
      if (!next.delete(path)) next.add(path);
      return next;
    });
  }

  protected toggleAll(): void {
    this.closed.set(this.allOpen() ? new Set(this.dirs()) : new Set());
  }
}

function dirPaths(nodes: readonly FileNode[]): string[] {
  return nodes.flatMap((n) => (n.kind === 'dir' ? [n.path, ...dirPaths(n.children)] : []));
}

/** The rows to draw: a filter shows each matching file under its dirs, all open. */
function flatten(nodes: readonly FileNode[], depth: number, query: string, closed: ReadonlySet<string>): TreeRow[] {
  return nodes.flatMap((node): TreeRow[] => {
    if (node.kind === 'file') return !query || node.path.toLowerCase().includes(query) ? [{ node, depth, open: false }] : [];
    const open = query ? true : !closed.has(node.path);
    const children = open ? flatten(node.children, depth + 1, query, closed) : [];
    if (query && children.length === 0) return [];
    return [{ node, depth, open }, ...children];
  });
}
