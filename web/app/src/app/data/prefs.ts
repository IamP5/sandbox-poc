import { DOCUMENT } from '@angular/common';
import { effect, inject, Injectable, signal } from '@angular/core';
import { TaskId } from '../domain/wire';

function load<T>(key: string, fallback: T): T {
  try {
    const raw = localStorage.getItem(key);
    return raw === null ? fallback : (JSON.parse(raw) as T);
  } catch {
    return fallback;
  }
}

function save(key: string, value: unknown): void {
  try {
    localStorage.setItem(key, JSON.stringify(value));
  } catch {
    // storage off: the preference lasts this page
  }
}

export type Theme = 'light' | 'dark' | 'system';

/** Per-browser conveniences: the theme, and which session updates the person has seen. */
@Injectable({ providedIn: 'root' })
export class Prefs {
  readonly theme = signal<Theme>(load<Theme>('paco.theme', 'system'));
  /** taskId -> the updated_at the person last saw. */
  readonly seen = signal<Readonly<Record<string, string>>>(load('paco.seen', {}));

  constructor() {
    const doc = inject(DOCUMENT);
    const media = doc.defaultView?.matchMedia?.('(prefers-color-scheme: dark)');
    const systemDark = signal(media?.matches ?? false);
    media?.addEventListener('change', (e) => systemDark.set(e.matches));
    effect(() => {
      const theme = this.theme();
      save('paco.theme', theme);
      doc.documentElement.classList.toggle('dark', theme === 'dark' || (theme === 'system' && systemDark()));
    });
    effect(() => save('paco.seen', this.seen()));
  }

  markSeen(id: TaskId, updatedAt: string): void {
    if (this.seen()[id] !== updatedAt) this.seen.update((s) => ({ ...s, [id]: updatedAt }));
  }

  cycleTheme(): void {
    this.theme.update((t) => (t === 'system' ? 'light' : t === 'light' ? 'dark' : 'system'));
  }
}
