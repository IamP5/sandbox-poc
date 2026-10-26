import { DestroyRef, effect, inject, InjectionToken, Signal, signal, untracked } from '@angular/core';

/** Whether streamed text is revealed frame by frame. Tests turn it off so the DOM shows what the store holds. */
export const TEXT_REVEAL_ENABLED = new InjectionToken<boolean>('TEXT_REVEAL_ENABLED', { factory: () => true });

const MIN_CHARS_PER_MS = 0.12;
const MAX_CHARS_PER_MS = 0.6;
const FULL_SPEED_BACKLOG = 1200;
const DEFAULT_FRAME_MS = 16;

/**
 * Reveals `source` at a steady pace instead of in the chunks the agent sends, faster the further behind it is, and
 * catching up by elapsed time when the tab's frames are throttled. Only text that is still streaming when this
 * starts is revealed: a finished thread reopened later shows at once. The result is always a prefix of the source;
 * a source that no longer continues it restarts the reveal. Call in an injection context.
 */
export function revealText(source: Signal<string>, streaming: boolean): Signal<string> {
  if (!streaming || !inject(TEXT_REVEAL_ENABLED) || globalThis.matchMedia?.('(prefers-reduced-motion: reduce)').matches) {
    return source;
  }
  const shown = signal('');
  let frame: number | undefined;
  let lastFrameAt: number | undefined;

  const step = (now: number): void => {
    frame = undefined;
    const elapsed = lastFrameAt === undefined ? DEFAULT_FRAME_MS : Math.max(0, now - lastFrameAt);
    lastFrameAt = now;
    const target = untracked(source);
    const current = untracked(shown);
    const kept = target.startsWith(current) ? current : '';
    if (kept.length === target.length) {
      if (kept !== current) shown.set(kept);
      lastFrameAt = undefined;
      return;
    }
    const backlog = target.length - kept.length;
    const speed = Math.min(MAX_CHARS_PER_MS, Math.max(MIN_CHARS_PER_MS, (MAX_CHARS_PER_MS * backlog) / FULL_SPEED_BACKLOG));
    shown.set(target.slice(0, kept.length + Math.max(1, Math.round(speed * elapsed))));
    schedule();
  };
  const schedule = (): void => {
    if (frame === undefined) frame = requestAnimationFrame(step);
  };
  effect(() => {
    source();
    schedule();
  });
  inject(DestroyRef).onDestroy(() => frame !== undefined && cancelAnimationFrame(frame));
  return shown.asReadonly();
}
