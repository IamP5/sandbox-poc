import { ChangeDetectionStrategy, Component, effect, ElementRef, inject, input } from '@angular/core';
import {
  ArrowUp, Bot, Brain, Check, ChevronDown, ChevronRight, ChevronsDownUp, ChevronsUpDown, CircleAlert, CircleCheck, CircleDashed,
  CircleDotDashed, Copy, CornerUpRight, Cpu, Ellipsis, ExternalLink, Eye, FileDiff, FileText, FlaskConical, Folder, FolderOpen, Globe, Hand,
  IconNode, Info, KeyRound, ListPlus, ListTree, LoaderCircle, Lock, LockOpen, MessageCircle, MessageCircleQuestion, Monitor, Moon,
  PanelRight, PencilRuler, PenLine, Play, Plus, Power, Search, Shield, ShieldQuestion, Square, SquarePen, Sun, Terminal, Wrench, X,
} from 'lucide';

const ICONS = {
  'arrow-up': ArrowUp, bot: Bot, brain: Brain, check: Check, 'chevron-down': ChevronDown, 'chevron-right': ChevronRight,
  'chevrons-down-up': ChevronsDownUp, 'chevrons-up-down': ChevronsUpDown, 'circle-alert': CircleAlert, 'circle-check': CircleCheck, 'circle-dashed': CircleDashed, 'circle-dot-dashed': CircleDotDashed, copy: Copy,
  'corner-up-right': CornerUpRight, cpu: Cpu, ellipsis: Ellipsis, 'external-link': ExternalLink, eye: Eye, 'file-diff': FileDiff, 'file-text': FileText,
  flask: FlaskConical, folder: Folder, 'folder-open': FolderOpen, globe: Globe,
  hand: Hand, info: Info, key: KeyRound, 'list-plus': ListPlus, 'list-tree': ListTree, loader: LoaderCircle, lock: Lock, 'lock-open': LockOpen,
  'message-circle': MessageCircle, 'message-question': MessageCircleQuestion, monitor: Monitor, moon: Moon, 'panel-right': PanelRight, 'pencil-ruler': PencilRuler,
  'pen-line': PenLine, play: Play, plus: Plus, power: Power, search: Search, shield: Shield, 'shield-question': ShieldQuestion,
  square: Square, 'square-pen': SquarePen, sun: Sun, terminal: Terminal, wrench: Wrench, x: X,
} satisfies Record<string, IconNode>;

export type IconName = keyof typeof ICONS;

const SVG = 'http://www.w3.org/2000/svg';

/** A lucide icon, drawn from its node list. Decorative: the control that holds it carries the label. */
@Component({
  selector: 'app-icon',
  template: '',
  host: { 'aria-hidden': 'true' },
  changeDetection: ChangeDetectionStrategy.OnPush,
})
export class Icon {
  readonly name = input.required<IconName>();
  readonly size = input(16);
  private readonly host = inject<ElementRef<HTMLElement>>(ElementRef).nativeElement;

  constructor() {
    effect(() => {
      const svg = document.createElementNS(SVG, 'svg');
      const size = String(this.size());
      for (const [k, v] of Object.entries({ width: size, height: size, viewBox: '0 0 24 24', fill: 'none', stroke: 'currentColor', 'stroke-linecap': 'round', 'stroke-linejoin': 'round' })) {
        svg.setAttribute(k, v);
      }
      for (const [tag, attrs] of ICONS[this.name()]) {
        const el = document.createElementNS(SVG, tag);
        for (const [k, v] of Object.entries(attrs)) if (v !== undefined) el.setAttribute(k, String(v));
        svg.append(el);
      }
      this.host.replaceChildren(svg);
    });
  }
}
