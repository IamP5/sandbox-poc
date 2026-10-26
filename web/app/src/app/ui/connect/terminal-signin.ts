import { DestroyRef, effect, inject, Injector, runInInjectionContext, signal, untracked } from '@angular/core';
import { Api } from '../../data/api';
import { TerminalLink } from '../../data/terminal-link';
import { codeSent, LoginPhase, LoginRecipe, readOutput, shownLog } from '../../domain/terminal-login';
import { TaskId } from '../../domain/wire';

/** The grace after the CLI is back at the shell: the runner checks for a sign-in every few seconds, then the reconciler ticks. */
const SIGN_IN_GRACE_MS = 20_000;

/**
 * One sign-in attempt at a task's terminal, shared by the in-session Connect panel and the enrollment step. It owns
 * the terminal link and the LoginPhase machine; the caller says when the sign-in counted (the task or seat moved).
 */
export class TerminalSignIn {
  readonly phase = signal<LoginPhase>({ phase: 'idle' });
  readonly log = signal('');
  private link: TerminalLink | null = null;
  private masks: string[] = [];
  private grace: ReturnType<typeof setTimeout> | null = null;
  private attempt = 0;

  constructor(private readonly api: Api, private readonly injector: Injector, private readonly recipe: LoginRecipe, private readonly counted: () => boolean) {
    inject(DestroyRef).onDestroy(() => this.stop());
  }

  static create(injector: Injector, recipe: LoginRecipe, counted: () => boolean): TerminalSignIn {
    return runInInjectionContext(injector, () => new TerminalSignIn(inject(Api), injector, recipe, counted));
  }

  async start(taskId: TaskId): Promise<void> {
    this.stop();
    const attempt = ++this.attempt;
    this.masks = [];
    this.phase.set({ phase: 'opening' });
    let link: TerminalLink;
    try {
      link = await TerminalLink.open(this.api, taskId);
    } catch (e) {
      if (attempt === this.attempt) this.fail(`the terminal was refused: ${e instanceof Error ? e.message : String(e)}`);
      return;
    }
    if (attempt !== this.attempt) return link.close();
    this.link = link;
    // Ctrl-C first: an earlier attempt's CLI may still wait at its prompt and would take the command as a code.
    link.type('\x03');
    setTimeout(() => attempt === this.attempt && link.type(`${this.recipe.login}\r`), 400);
    this.phase.set({ phase: 'waiting_link' });
    runInInjectionContext(this.injector, () => {
      const watch = effect(() => {
        if (attempt !== this.attempt) return watch.destroy();
        const output = link.output();
        this.log.set(shownLog(output, this.masks));
        const before = untracked(this.phase);
        const next = readOutput(before, this.recipe, output);
        if (next !== before) this.phase.set(next);
        if (next.phase === 'code_sent' && next.back) this.armGrace(attempt);
        const closed = link.closed();
        const err = link.error();
        const now = untracked(this.phase).phase;
        // After the code, the CLI's own exit (or an enrollment ending itself once sealed) closes the terminal:
        // only the grace timer, or the caller seeing the sign-in, decides then.
        if (closed && now === 'code_sent') {
          this.armGrace(attempt);
          return;
        }
        if ((closed || err) && !['connected', 'failed'].includes(now)) {
          this.fail(err ?? (closed?.code === 4409 ? 'another terminal of yours controls this sandbox; close it and try again' : `the terminal closed (${closed?.code} ${closed?.reason ?? ''})`));
        }
      });
    });
  }

  /** A code from the vendor page, or a token: typed into the CLI as keystrokes, and masked in the shown log. */
  send(code: string): void {
    const value = code.trim();
    if (!value || !this.link) return;
    this.masks.push(value);
    const output = this.link.output();
    this.link.type(`${value}\r`);
    this.phase.set(codeSent(this.phase(), this.recipe, output));
  }

  connected(): void {
    if (this.phase().phase === 'idle' || this.phase().phase === 'connected') return;
    this.phase.set({ phase: 'connected' });
    this.stop(false);
  }

  stop(bump = true): void {
    if (bump) this.attempt++;
    if (this.grace !== null) clearTimeout(this.grace);
    this.grace = null;
    this.link?.close();
    this.link = null;
  }

  private armGrace(attempt: number): void {
    if (this.grace !== null) return;
    this.grace = setTimeout(() => {
      if (attempt === this.attempt && this.phase().phase === 'code_sent' && !untracked(this.counted)) {
        this.fail('the session saw no sign-in. Start again and use the newest code');
      }
    }, SIGN_IN_GRACE_MS);
  }

  private fail(why: string): void {
    this.phase.set({ phase: 'failed', why });
    this.stop();
  }
}
