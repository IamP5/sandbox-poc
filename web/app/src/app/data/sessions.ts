import { httpResource } from '@angular/common/http';
import { DestroyRef, inject, Injectable, linkedSignal } from '@angular/core';
import { Provider } from '../domain/providers';
import { parseTaskList, TaskId, TaskSummary, TaskView } from '../domain/wire';
import { LIVE_TRANSPORT } from './live-transport';
import { SessionStore } from './session-store';

const REFRESH_MS = 5000;

/**
 * The person's sessions: GET /v1/tasks?owner=me as a cache the page patches with what it learns live (a task it
 * created, a state frame from an open session), so a send never waits on a refetch. A slow refresh picks up the
 * sessions this page holds no socket for.
 */
@Injectable({ providedIn: 'root' })
export class Sessions {
  private readonly list = httpResource(() => '/api/v1/tasks?owner=me&limit=50', { parse: parseTaskList });

  /** Newest first. The API lists work tasks only, never an enrollment. */
  readonly rows = linkedSignal<TaskSummary[] | undefined, TaskSummary[]>({
    source: () => this.list.value(),
    computation: (fresh, previous) => {
      const base = fresh ?? previous?.value ?? [];
      // A task created here a moment ago may not be in a list fetched before it existed.
      const extra = (previous?.value ?? []).filter((r) => !base.some((b) => b.id === r.id) && Date.now() - Date.parse(r.created_at) < 60_000);
      return sortRows([...base, ...extra]);
    },
  });
  readonly listError = this.list.error;

  private readonly transport = inject(LIVE_TRANSPORT);
  private readonly stores = new Map<TaskId, SessionStore>();

  constructor() {
    const timer = setInterval(() => this.list.reload(), REFRESH_MS);
    inject(DestroyRef).onDestroy(() => clearInterval(timer));
  }

  /** The one store per task, created on first use and kept, so switching back resumes from its cursor. */
  store(id: TaskId): SessionStore {
    let store = this.stores.get(id);
    if (!store) {
      store = new SessionStore(id, this.transport, (task) => this.patch(task));
      this.stores.set(id, store);
    }
    return store;
  }

  peek(id: TaskId): SessionStore | undefined {
    return this.stores.get(id);
  }

  row(id: TaskId): TaskSummary | undefined {
    return this.rows().find((r) => r.id === id);
  }

  /** A task this page just created, before any list has it. */
  add(task: TaskView, provider: Provider, title: string): void {
    const row: TaskSummary = {
      id: task.id, run_id: task.run_id, key: task.key, owner: task.owner, state: task.state, needs: task.needs, blocker: task.blocker,
      agent: { kind: provider.agent.kind, auth: provider.agent.auth ?? 'none', stub_in_session: provider.agent.stub_in_session ?? false },
      mode: 'auto', title, turns: 1, created_at: task.created_at || new Date().toISOString(), updated_at: new Date().toISOString(),
      finished_at: task.finished_at, branch: task.branch,
    };
    this.rows.update((rows) => sortRows([row, ...rows.filter((r) => r.id !== row.id)]));
  }

  private patch(task: TaskView): void {
    this.rows.update((rows) => rows.map((r) => (r.id !== task.id || (r.state === task.state && r.needs === task.needs && r.branch?.head_sha === task.branch?.head_sha) ? r : {
      ...r, state: task.state, needs: task.needs, blocker: task.blocker, branch: task.branch, finished_at: task.finished_at, updated_at: new Date().toISOString(),
    })));
  }

  refresh(): void {
    this.list.reload();
  }
}

function sortRows(rows: TaskSummary[]): TaskSummary[] {
  return [...rows].sort((a, b) => b.created_at.localeCompare(a.created_at));
}
