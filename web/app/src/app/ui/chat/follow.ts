import { afterNextRender, afterRenderEffect, DestroyRef, Directive, ElementRef, inject, input, signal, untracked } from '@angular/core';

const NEAR_END_PX = 32;

/**
 * Keeps a scroller pinned to its end while the person is there. Scrolling up (by direction, not by position, so
 * growing content never counts) stops following; coming back within 32px of the end resumes it. Content changes
 * and layout changes (a ResizeObserver on the content) re-follow by setting scrollTop directly: a smooth scroll
 * restarted on every token lags behind.
 */
@Directive({ selector: '[appFollow]', exportAs: 'follow' })
export class Follow {
  /** Anything that changes when the content does. */
  readonly appFollow = input<unknown>();
  readonly atEnd = signal(true);
  private readonly el = inject<ElementRef<HTMLElement>>(ElementRef).nativeElement;
  private lastTop = 0;
  private lastHeight = 0;

  constructor() {
    const onScroll = (): void => {
      const top = this.el.scrollTop;
      const height = this.el.scrollHeight;
      // Content that shrank (a finished turn folding its work) clamps scrollTop: that is not the person scrolling.
      if (top < this.lastTop - 1 && height >= this.lastHeight) this.atEnd.set(false);
      if (height - top - this.el.clientHeight <= NEAR_END_PX) this.atEnd.set(true);
      this.lastTop = top;
      this.lastHeight = height;
    };
    this.el.addEventListener('scroll', onScroll, { passive: true });
    // Work in the next frame: a change inside the callback would trip the observer's loop detection.
    const resize = new ResizeObserver(() => requestAnimationFrame(() => untracked(this.atEnd) && this.toEnd()));
    resize.observe(this.el);
    // The content renders after this directive is created: observe it once it exists.
    afterNextRender(() => {
      const content = this.el.firstElementChild;
      if (content) resize.observe(content);
    });
    inject(DestroyRef).onDestroy(() => {
      resize.disconnect();
      this.el.removeEventListener('scroll', onScroll);
    });
    afterRenderEffect(() => {
      this.appFollow();
      if (untracked(this.atEnd)) this.toEnd();
    });
  }

  toEnd(): void {
    this.el.scrollTop = this.el.scrollHeight;
    this.lastTop = this.el.scrollTop;
    this.lastHeight = this.el.scrollHeight;
  }

  /** The person opened something to read: stop following so it does not jump away. */
  pause(): void {
    this.atEnd.set(false);
  }

  resume(): void {
    this.atEnd.set(true);
    this.toEnd();
  }
}

/** Writes this element's height into a CSS variable on its parent, so the transcript pads for the composer. */
@Directive({ selector: '[appHeightVar]' })
export class HeightVar {
  readonly appHeightVar = input.required<string>();

  constructor() {
    const el = inject<ElementRef<HTMLElement>>(ElementRef).nativeElement;
    const observer = new ResizeObserver(() => requestAnimationFrame(() => {
      el.parentElement?.style.setProperty(this.appHeightVar(), `${Math.ceil(el.offsetHeight)}px`);
    }));
    observer.observe(el);
    inject(DestroyRef).onDestroy(() => observer.disconnect());
  }
}
