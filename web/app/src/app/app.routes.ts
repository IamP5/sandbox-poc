import { Routes } from '@angular/router';

export const routes: Routes = [
  { path: '', loadComponent: () => import('./ui/tasks/tasks-page').then((m) => m.TasksPage), title: 'PACO · Orders service' },
  { path: 's/:taskId', loadComponent: () => import('./ui/chat/chat-page').then((m) => m.ChatPage), title: 'PACO · Session' },
  { path: '**', redirectTo: '' },
];
