import { ChangeDetectionStrategy, Component, inject } from '@angular/core';
import { RouterOutlet } from '@angular/router';
import { Prefs } from './data/prefs';
import { Sidebar } from './ui/shell/sidebar';

@Component({
  selector: 'app-root',
  imports: [RouterOutlet, Sidebar],
  template: '<app-sidebar /><router-outlet />',
  changeDetection: ChangeDetectionStrategy.OnPush,
})
export class App {
  // The theme applies from the first frame.
  protected readonly prefs = inject(Prefs);
}
