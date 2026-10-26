import { ChangeDetectionStrategy, Component, computed, effect, inject, input, signal, untracked } from '@angular/core';
import { ApiError } from '../../data/api';
import { Launcher } from '../../data/launcher';
import { Prefs } from '../../data/prefs';
import { Sessions } from '../../data/sessions';
import { displayTitle, providerOf } from '../../domain/providers';
import { isLive, openRequests } from '../../domain/session';
import { isTerminal, TaskId } from '../../domain/wire';
import { changes, changeTotals, sameWork } from '../../domain/workspace';
import { InSessionConnect } from '../connect/in-session-connect';
import { Icon } from '../icon';
import { SidePanel } from '../panel/side-panel';
import { Composer } from './composer';
import { Follow, HeightVar } from './follow';
import { ApprovalPanel, QuestionPanel } from './request-panels';
import { Timeline } from './timeline';

/** One session at /s/:taskId: its thread, what waits on the person, and the composer. */
@Component({
  selector: 'app-chat-page',
  imports: [Timeline, Composer, ApprovalPanel, QuestionPanel, InSessionConnect, Icon, Follow, HeightVar, SidePanel],
  host: { class: 'chat-page', '(document:keydown)': 'shortcut($event)' },
  template: `
    <div class="main">
      <header class="chat-header">
        <div class="crumb grow">
          @if (provider(); as p) { <span class="monogram">{{ p.monogram }}</span><span class="project truncate">{{ p.label }}</span><span class="muted">/</span> }
          <h2 class="truncate" data-role="session-title">{{ title() }}</h2>
        </div>
        <div class="header-meta">
          @if (branch(); as b) { <span class="badge mono branch" [attr.title]="b"><span class="truncate">{{ b }}</span></span> }
          <span [class]="linkBadge().tone" data-role="link-status">{{ linkBadge().label }}</span>
          @if (driving()) {
            <button type="button" class="btn ghost xs" (click)="release()" title="Let someone else drive" data-action="release">Release</button>
          }
          @if (closable()) {
            <button type="button" class="btn ghost xs" (click)="close()" data-action="close-session">Close session</button>
          }
          @if (totals().files > 0) {
            <button type="button" class="btn ghost xs mono" (click)="prefs.showPanel('changes')" [attr.title]="totals().files + ' changed files'" data-action="open-changes">
              <span class="stat-add">+{{ totals().added }}</span><span class="stat-del">−{{ totals().removed }}</span>
            </button>
          }
          <button type="button" class="icon-btn" [attr.aria-pressed]="prefs.panel().open" aria-label="Toggle side panel" title="Toggle side panel" (click)="prefs.togglePanel()" data-action="toggle-panel">
            <app-icon name="panel-right" />
          </button>
        </div>
      </header>

      <div class="banner-lane">
        @if (linkAlert(); as a) { <div class="alert" [class]="a.tone" role="status"><app-icon name="info" />{{ a.text }}</div> }
        @if (banner(); as b) {
          <div class="alert error" role="alert" data-role="banner">
            <app-icon name="circle-alert" /><span class="grow">{{ b.text }}</span>
            <button type="button" class="icon-btn" aria-label="Dismiss error" (click)="store().dismissBanner()"><app-icon name="x" [size]="14" /></button>
          </div>
        }
        @if (blocker(); as b) { <div class="alert warning" role="status"><app-icon name="circle-alert" />{{ b }}</div> }
        @if (pageError(); as e) {
          <div class="alert error" role="alert"><span class="grow">{{ e }}</span>
            <button type="button" class="icon-btn" aria-label="Dismiss error" (click)="pageError.set(null)"><app-icon name="x" [size]="14" /></button></div>
        }
      </div>

      <div class="timeline" role="log" aria-live="off" aria-label="Session transcript" [appFollow]="store().state()" #follow="follow">
        <app-timeline [store]="store()" (opened)="follow.pause()" />
      </div>
      @if (!follow.atEnd()) {
        <button type="button" class="scroll-end" (click)="follow.resume()" data-action="scroll-end"><app-icon name="chevron-down" [size]="14" />Scroll to end</button>
      }
      <div class="sr-only" role="status" aria-live="polite">{{ liveStatus() }}</div>

      <div class="composer-lane" appHeightVar="--composer-height">
        <div class="composer-stack">
          @if (signIn(); as p) {
            <app-in-session-connect [store]="store()" [provider]="p" />
          } @else if (approval(); as r) {
            <app-approval-panel [store]="store()" [request]="r" [count]="approvals()" />
          } @else if (question(); as r) {
            <app-question-panel [store]="store()" [request]="r" />
          }
          @if (watcher(); as who) {
            <div class="attached watch-bar" data-role="watching">
              <app-icon name="hand" /><span class="grow">{{ who }} is driving this session.</span>
              <button type="button" class="btn xs primary" (click)="takeControl()" data-action="take-control">Take control</button>
            </div>
          }
          <app-composer [store]="store()" />
        </div>
      </div>
    </div>
    @if (prefs.panel().open) { <app-side-panel [state]="work()" /> }
  `,
  changeDetection: ChangeDetectionStrategy.OnPush,
})
export class ChatPage {
  /** From the route, /s/:taskId. */
  readonly taskId = input.required<string>();
  private readonly sessions = inject(Sessions);
  private readonly launcher = inject(Launcher);
  protected readonly prefs = inject(Prefs);

  protected readonly store = computed(() => this.sessions.store(this.taskId() as TaskId));
  private readonly state = computed(() => this.store().state());
  private readonly work = computed(() => this.state(), { equal: sameWork });
  protected readonly totals = computed(() => changeTotals(changes(this.work(), { kind: 'all' })));
  private readonly row = computed(() => this.sessions.rows().find((r) => r.id === this.taskId()));
  protected readonly provider = computed(() => {
    const row = this.row();
    return row ? providerOf(row.agent) : null;
  });
  protected readonly title = computed(() => displayTitle(this.state().title ?? this.row()?.title ?? '') || this.state().task?.key || 'Session');
  protected readonly branch = computed(() => this.state().task?.branch?.name ?? null);
  protected readonly banner = computed(() => this.state().banner);
  protected readonly pageError = signal<string | null>(null);

  private readonly open = computed(() => openRequests(this.state()));
  protected readonly approval = computed(() => this.open().find((r) => r.request.kind === 'permission') ?? null);
  protected readonly approvals = computed(() => this.open().filter((r) => r.request.kind === 'permission').length);
  protected readonly question = computed(() => this.open().find((r) => r.request.kind === 'question') ?? null);
  protected readonly signIn = computed(() => {
    const p = this.provider();
    return this.state().task?.state === 'awaiting_credential' && p?.connect.kind === 'in_session' ? p : null;
  });
  protected readonly watcher = computed(() => {
    const d = this.state().driver;
    return d && d.you === 'watcher' && d.actor && isLive(this.state()) ? d.actor : null;
  });
  protected readonly driving = computed(() => this.state().driver?.you === 'driver' && isLive(this.state()));
  protected readonly closable = computed(() => {
    const t = this.state().task;
    return t !== null && !isTerminal(t.state) && !t.closing;
  });

  protected readonly linkBadge = computed(() => {
    const t = this.state().task;
    if (t && isTerminal(t.state)) return { label: t.state === 'succeeded' ? 'Done' : t.state.replace('_', ' '), tone: t.state === 'succeeded' ? 'badge ok' : 'badge err' };
    switch (this.store().link().kind) {
      case 'live': return this.state().synced ? { label: 'Live', tone: 'badge ok' } : { label: 'Catching up', tone: 'badge info' };
      case 'retrying': return { label: 'Reconnecting', tone: 'badge warn' };
      case 'refused': return { label: 'Unavailable', tone: 'badge err' };
      default: return { label: 'Connecting', tone: 'badge' };
    }
  });
  protected readonly linkAlert = computed(() => {
    const link = this.store().link();
    if (link.kind === 'retrying') return { tone: 'info', text: `${link.why}; reconnecting…` };
    if (link.kind === 'refused') return { tone: 'error', text: link.why };
    return null;
  });
  protected readonly blocker = computed(() => {
    const b = this.state().task?.blocker;
    if (!b || this.state().task?.state === 'awaiting_credential') return null;
    const when = b.resets_at ? ` It resets at ${new Date(b.resets_at).toLocaleTimeString()}.` : '';
    return `${b.kind.replaceAll('_', ' ')}: ${b.detail || 'the agent cannot go on now'}.${when}`;
  });
  protected readonly liveStatus = computed(() => {
    const s = this.state();
    if (s.task?.state === 'awaiting_credential') return 'The session needs your sign-in';
    if (this.approval()) return 'The agent is waiting for your approval';
    if (this.question()) return 'The agent asked you a question';
    if (s.runningTurn !== null) return 'The agent is working';
    if (s.task && isTerminal(s.task.state)) return 'The session has ended';
    return s.synced ? 'The agent is idle' : '';
  });

  constructor() {
    // One live socket at a time: the session on screen. Leaving it keeps its thread and cursor for the return.
    effect((onCleanup) => {
      const store = this.store();
      untracked(() => store.attach()); // attach writes the link status; this effect must not follow it
      onCleanup(() => untracked(() => store.detach()));
    });
    effect(() => {
      const row = this.row();
      if (row) this.prefs.markSeen(row.id, row.updated_at);
    });
  }

  protected async close(): Promise<void> {
    const id = this.taskId();
    try {
      await this.launcher.close(id);
    } catch (e) {
      if (id === this.taskId()) this.pageError.set(`Could not close the session: ${e instanceof ApiError ? e.message : String(e)}`);
    }
  }

  /** mod+alt+B toggles the side panel. By code: alt changes the key a Mac reports. */
  protected shortcut(e: KeyboardEvent): void {
    if (e.code === 'KeyB' && e.altKey && (e.metaKey || e.ctrlKey)) {
      e.preventDefault();
      this.prefs.togglePanel();
    }
  }

  protected takeControl(): void {
    void this.store().command({ kind: 'take_control' });
  }

  protected release(): void {
    void this.store().command({ kind: 'release' });
  }
}
