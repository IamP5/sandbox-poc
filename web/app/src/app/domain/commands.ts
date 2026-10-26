import { Command, Mode, OptionKind, QuestionSchema, RequestInfo } from './wire';

export type Choice = 'allow_once' | 'allow_always' | 'deny';

const OPTION_KINDS: Record<Choice, readonly OptionKind[]> = {
  allow_once: ['allow_once'],
  allow_always: ['allow_always'],
  deny: ['reject_once', 'reject_always'],
};

/** An answer by the agent's own option id when it offered one of that kind, else by the decision the API maps. */
export function answer(request: RequestInfo, choice: Choice, reason = ''): Command {
  const option = request.options.find((o) => OPTION_KINDS[choice].includes(o.kind));
  const why = choice === 'deny' && reason ? { reason } : {};
  return option
    ? { kind: 'answer', request_id: request.request_id, option_id: option.option_id, ...why }
    : { kind: 'answer', request_id: request.request_id, decision: choice, ...why };
}

/** Whether "Always allow" means anything for this request: the agent offers it, or the API can store a rule. */
export function canAlwaysAllow(request: RequestInfo): boolean {
  return request.rule_prefix !== null || request.options.some((o) => o.kind === 'allow_always');
}

export function approvalTitle(request: RequestInfo): string {
  switch (request.tool_kind) {
    case 'execute': return 'Command approval';
    case 'edit': case 'delete': case 'move': return 'File change approval';
    case 'read': return 'File read approval';
    case 'fetch': return 'Web access approval';
    default: return 'Approval';
  }
}

/** The fields of a question's form elicitation, in schema order. */
export interface QuestionField {
  readonly name: string;
  readonly label: string;
  readonly description: string;
  readonly type: 'choice' | 'text' | 'number' | 'boolean';
  readonly options: readonly { readonly value: string; readonly label: string }[];
  readonly required: boolean;
}

export function questionFields(schema: QuestionSchema | null): QuestionField[] {
  const props = schema?.properties ?? {};
  const required = new Set(schema?.required ?? []);
  return Object.entries(props).map(([name, p]) => {
    const options = p.oneOf?.map((o) => ({ value: o.const, label: o.title ?? o.const })) ?? p.enum?.map((v) => ({ value: v, label: v })) ?? [];
    const type: QuestionField['type'] = options.length > 0 ? 'choice'
      : p.type === 'boolean' ? 'boolean' : p.type === 'number' || p.type === 'integer' ? 'number' : 'text';
    return { name, label: p.title ?? name, description: p.description ?? '', type, options, required: required.has(name) };
  });
}

export function questionAnswer(request: RequestInfo, fields: readonly QuestionField[], raw: Readonly<Record<string, string | boolean>>): Command {
  const values: Record<string, unknown> = {};
  for (const f of fields) {
    const v = raw[f.name];
    if (v === undefined || v === '') continue;
    values[f.name] = f.type === 'number' ? Number(v) : f.type === 'boolean' ? v === true : v;
  }
  return { kind: 'answer', request_id: request.request_id, decision: 'answer', values };
}

/** Our modes in t3code's words: the access picker shows these, and plan is its own toggle. */
export const ACCESS_MODES: readonly { readonly mode: Mode; readonly label: string; readonly description: string; readonly icon: 'lock' | 'pen-line' | 'lock-open' }[] = [
  { mode: 'ask', label: 'Supervised', description: 'Ask before commands and file changes.', icon: 'lock' },
  { mode: 'edits', label: 'Auto-accept edits', description: 'Auto-approve edits, ask before other actions.', icon: 'pen-line' },
  { mode: 'auto', label: 'Full access', description: 'Allow commands and edits without prompts.', icon: 'lock-open' },
];

/** The slash commands that match what follows "/", best first: exact, prefix, word start, then substring. */
export function matchCommands<T extends { readonly name: string; readonly description: string }>(commands: readonly T[], query: string): T[] {
  const q = query.toLowerCase();
  const score = (c: T): number => {
    const n = c.name.toLowerCase();
    if (n === q) return 0;
    if (n.startsWith(q)) return 1;
    if (n.split(/[-_:\s]/).some((w) => w.startsWith(q))) return 2;
    if (n.includes(q)) return 3;
    return c.description.toLowerCase().includes(q) ? 4 : 9;
  };
  return commands.map((c) => ({ c, s: score(c) })).filter((x) => x.s < 9).sort((a, b) => a.s - b.s).map((x) => x.c);
}
