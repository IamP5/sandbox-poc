import { ChangeDetectionStrategy, Component, computed, inject, input, Injector, OnInit, runInInjectionContext, Signal, signal } from '@angular/core';
import { DomSanitizer, SafeHtml } from '@angular/platform-browser';
import { completePartial, splitBlocks } from './blocks';
import { renderBlock } from './render';
import { revealText } from './reveal';

interface Block {
  readonly html: SafeHtml;
}

/**
 * Agent prose as markdown, one block at a time: finished blocks keep the same HTML object, so only the streaming
 * tail block changes in the DOM, and text selection elsewhere survives. Sanitised by DOMPurify in renderBlock.
 */
@Component({
  selector: 'app-markdown',
  template: `
    <div class="chat-markdown" [attr.data-streaming]="streaming() ? '' : null" (click)="copy($event)">
      @for (block of blocks(); track $index) {
        <div class="md-block" [innerHTML]="block.html"></div>
      }
    </div>
  `,
  changeDetection: ChangeDetectionStrategy.OnPush,
})
export class Markdown implements OnInit {
  readonly text = input.required<string>();
  readonly streaming = input(false);
  private readonly sanitizer = inject(DomSanitizer);
  private readonly injector = inject(Injector);
  private readonly safe = new Map<string, SafeHtml>();
  /** The text as revealed so far; the whole text until ngOnInit knows whether it streams. */
  private readonly shown = signal<Signal<string>>(this.text);

  protected readonly blocks = computed<Block[]>(() => {
    const text = this.shown()();
    const streaming = this.streaming();
    const parts = splitBlocks(text);
    return parts.map((part, i) => {
      const tail = streaming && i === parts.length - 1;
      return { html: this.trusted(renderBlock(tail ? completePartial(part) : part, !tail)) };
    });
  });

  ngOnInit(): void {
    // Only text that is streaming when it first shows is revealed; a finished reply shows at once.
    this.shown.set(runInInjectionContext(this.injector, () => revealText(this.text, this.streaming())));
  }

  private trusted(html: string): SafeHtml {
    let s = this.safe.get(html);
    if (!s) {
      s = this.sanitizer.bypassSecurityTrustHtml(html); // already sanitised by DOMPurify
      if (this.safe.size > 500) this.safe.clear();
      this.safe.set(html, s);
    }
    return s;
  }

  protected copy(event: MouseEvent): void {
    const button = (event.target as HTMLElement).closest<HTMLButtonElement>('button[data-copy]');
    const code = button?.closest('.code-frame')?.querySelector('code')?.textContent;
    if (!button || code === undefined || code === null) return;
    void navigator.clipboard?.writeText(code).then(() => {
      button.textContent = 'Copied';
      setTimeout(() => (button.textContent = 'Copy'), 1200);
    });
  }
}
