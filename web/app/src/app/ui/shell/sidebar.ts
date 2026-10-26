import { ChangeDetectionStrategy, Component, computed, inject, signal } from '@angular/core';
import { NavigationEnd, Router, RouterLink } from '@angular/router';
import { httpResource } from '@angular/common/http';
import { Clock } from '../../data/clock';
import { Prefs } from '../../data/prefs';
import { Sessions } from '../../data/sessions';
import { displayTitle, providerOf } from '../../domain/providers';
import { sessionStatus, StatusKind } from '../../domain/status';
import { duration, relativeTime } from '../../domain/time';
import { isTerminal } from '../../domain/wire';
import { Icon, IconName } from '../icon';

const STATUS_ICON: Record<StatusKind, IconName> = {
  approval: 'shield-question', input: 'message-question', sign_in: 'key', working: 'circle-dashed', blocked: 'circle-alert',
  failed: 'circle-alert', done: 'circle-check', idle: 'circle-dot-dashed',
};

interface RowView {
  readonly id: string;
  readonly title: string;
  readonly monogram: string;
  readonly provider: string;
  readonly status: string;
  readonly statusKind: StatusKind;
  readonly icon: IconName;
  readonly age: string;
  readonly branch: string | null;
  readonly unread: boolean;
  readonly active: boolean;
  readonly settled: boolean;
}

/** The sessions, t3code-style: one flat list with a status word each, finished ones on a shelf at the bottom. */
@Component({
  selector: 'app-sidebar',
  imports: [RouterLink, Icon],
  template: `
    <nav class="sidebar" aria-label="Sessions">
      <div class="sidebar-top">
        <span class="wordmark">PACO <span>Orders service</span></span>
        <span class="grow"></span>
        <a class="icon-btn" routerLink="/" aria-label="New session" title="New session" data-action="new-session"><app-icon name="square-pen" /></a>
      </div>
      <div class="sidebar-actions">
        <label class="search-pill"><app-icon name="search" /><input placeholder="Search" [value]="query()" (input)="query.set($any($event.target).value)" aria-label="Search sessions" /></label>
      </div>
      <div class="session-list">
        <ul>
          @for (row of active(); track row.id) {
            <li class="session-row">
              <a class="session-card" [class.active]="row.active" [class.unread]="row.unread" [routerLink]="['/s', row.id]" [attr.aria-current]="row.active ? 'page' : null" data-role="session-row">
                <div class="session-line1">
                  <span class="monogram">{{ row.monogram }}</span><span class="truncate grow">{{ row.provider }}</span>
                  <span class="status" [class]="row.statusKind" data-role="session-status">
                    <app-icon [name]="row.icon" [size]="14" [class.pulse]="row.statusKind === 'working'" />{{ row.status }}
                  </span>
                </div>
                <div class="session-title truncate">{{ row.title }}</div>
                <div class="session-line3">
                  @if (row.unread) { <span class="unread-dot" aria-label="unread"></span> }
                  @if (row.branch) { <span class="truncate mono">{{ row.branch }}</span> }
                  <span style="margin-left:auto">{{ row.age }}</span>
                </div>
              </a>
            </li>
          } @empty {
            <li class="list-note">{{ emptyNote() }}</li>
          }
        </ul>
        @if (settled().length > 0) {
          <button type="button" class="shelf-head bottom" [class.closed]="!shelfOpen()" (click)="shelfOpen.set(!shelfOpen())" [attr.aria-expanded]="shelfOpen()">
            Settled <span class="muted">{{ settled().length }}</span><app-icon name="chevron-down" [size]="12" />
          </button>
          @if (shelfOpen()) {
            <ul>
              @for (row of settled(); track row.id) {
                <li class="session-row">
                  <a class="session-card" [class.active]="row.active" [class.unread]="row.unread" [routerLink]="['/s', row.id]" data-role="session-row">
                    <div class="session-line1">
                      <span class="monogram">{{ row.monogram }}</span><span class="truncate grow" style="color:var(--sidebar-foreground)">{{ row.title }}</span>
                      <span class="status" [class]="row.statusKind" data-role="session-status"><app-icon [name]="row.icon" [size]="14" />{{ row.status }}</span>
                    </div>
                  </a>
                </li>
              }
            </ul>
          }
        }
      </div>
      <div class="sidebar-foot">
        <span class="grow truncate">{{ who() }}</span>
        <button type="button" class="icon-btn" (click)="prefs.cycleTheme()" [attr.aria-label]="'Theme: ' + prefs.theme()" [attr.title]="'Theme: ' + prefs.theme()" data-action="theme">
          <app-icon [name]="themeIcon()" />
        </button>
      </div>
    </nav>
  `,
  changeDetection: ChangeDetectionStrategy.OnPush,
})
export class Sidebar {
  private readonly sessions = inject(Sessions);
  private readonly clock = inject(Clock);
  protected readonly prefs = inject(Prefs);
  private readonly router = inject(Router);
  private readonly whoami = httpResource<{ actor?: string }>(() => '/whoami');
  protected readonly who = computed(() => (this.whoami.value()?.actor ? `Signed in as ${this.whoami.value()?.actor}` : ''));
  protected readonly query = signal('');
  protected readonly shelfOpen = signal(false);
  private readonly url = signal(this.router.url);
  protected readonly themeIcon = computed<IconName>(() => ({ light: 'sun', dark: 'moon', system: 'monitor' } as const)[this.prefs.theme()]);

  private readonly rows = computed<RowView[]>(() => {
    const now = this.clock.now();
    const seen = this.prefs.seen();
    const activeId = this.url().match(/^\/s\/([^/?#]+)/)?.[1] ?? null;
    const q = this.query().trim().toLowerCase();
    return this.sessions.rows().flatMap((r) => {
      const live = this.sessions.peek(r.id)?.state() ?? null;
      const title = displayTitle(live?.title ?? r.title ?? '') || r.key;
      if (q && !`${title} ${r.key}`.toLowerCase().includes(q)) return [];
      const p = providerOf(r.agent);
      const status = sessionStatus(r, live);
      const label = status.kind === 'working' && status.since ? `${status.label} ${duration(now - Date.parse(status.since))}` : status.label;
      const active = r.id === activeId;
      return [{
        id: r.id, title: title || r.key, monogram: p.monogram, provider: p.label, status: label, statusKind: status.kind, icon: STATUS_ICON[status.kind],
        age: relativeTime(r.updated_at, now), branch: live?.task?.branch?.name ?? r.branch?.name ?? null,
        unread: !active && (seen[r.id] ?? '') < r.updated_at, active, settled: isTerminal(live?.task?.state ?? r.state),
      }];
    });
  });
  protected readonly active = computed(() => this.rows().filter((r) => !r.settled));
  protected readonly settled = computed(() => this.rows().filter((r) => r.settled));
  protected readonly emptyNote = computed(() => {
    const err = this.sessions.listError();
    if (err) return 'The session list is not available yet. Sessions you start here still show.';
    return this.query() ? 'No matching sessions.' : 'No sessions yet. Run a task to start one.';
  });

  constructor() {
    this.router.events.subscribe((e) => e instanceof NavigationEnd && this.url.set(e.urlAfterRedirects));
  }
}
