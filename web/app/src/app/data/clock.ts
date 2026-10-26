import { Injectable, signal } from '@angular/core';

/** One second tick for live durations ("Working for 12s") and ages ("5m"). */
@Injectable({ providedIn: 'root' })
export class Clock {
  readonly now = signal(Date.now());

  constructor() {
    setInterval(() => this.now.set(Date.now()), 1000);
  }
}
