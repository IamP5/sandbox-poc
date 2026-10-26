import { DOCUMENT } from '@angular/common';
import { effect, inject, Injectable, signal } from '@angular/core';
import { TaskId } from '../domain/wire';
import { PANEL_TABS, PanelTab } from '../domain/workspace';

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

export interface PanelPrefs {
  readonly open: boolean;
  readonly tab: PanelTab;
  readonly width: number;
}

const PANEL_DEFAULT: PanelPrefs = { open: false, tab: 'changes', width: 540 };

function loadPanel(): PanelPrefs {
  const raw = load<Partial<Record<keyof PanelPrefs, unknown>> | null>('paco.panel', null) ?? {};
  return {
    open: typeof raw.open === 'boolean' ? raw.open : PANEL_DEFAULT.open,
    tab: PANEL_TABS.find((t) => t === raw.tab) ?? PANEL_DEFAULT.tab,
    width: typeof raw.width === 'number' && Number.isFinite(raw.width) ? raw.width : PANEL_DEFAULT.width,
  };
}

/** Per-browser conveniences: the theme, which session updates the person has seen, and the side panel. */
@Injectable({ providedIn: 'root' })
export class Prefs {
  readonly theme = signal<Theme>(load<Theme>('paco.theme', 'system'));
  /** taskId -> the updated_at the person last saw. */
  readonly seen = signal<Readonly<Record<string, string>>>(load('paco.seen', {}));
  readonly panel = signal<PanelPrefs>(loadPanel());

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
    effect(() => save('paco.panel', this.panel()));
  }

  togglePanel(): void {
    this.panel.update((p) => ({ ...p, open: !p.open }));
  }

  closePanel(): void {
    this.panel.update((p) => ({ ...p, open: false }));
  }

  showPanel(tab: PanelTab): void {
    this.panel.update((p) => ({ ...p, open: true, tab }));
  }

  setPanelWidth(width: number): void {
    this.panel.update((p) => ({ ...p, width: Math.round(width) }));
  }

  markSeen(id: TaskId, updatedAt: string): void {
    if (this.seen()[id] !== updatedAt) this.seen.update((s) => ({ ...s, [id]: updatedAt }));
  }

  cycleTheme(): void {
    this.theme.update((t) => (t === 'system' ? 'light' : t === 'light' ? 'dark' : 'system'));
  }
}
