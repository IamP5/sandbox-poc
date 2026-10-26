export type DiffLine =
  | { readonly kind: 'ctx' | 'add' | 'del'; readonly text: string; readonly old: number | null; readonly new: number | null }
  | { readonly kind: 'skip'; readonly count: number };

const MAX_CELLS = 4_000_000;
const CONTEXT = 3;

/** A line diff of a tool call's old and new text, with long unchanged runs folded. A new file is all additions. */
export function lineDiff(oldText: string | null, newText: string): DiffLine[] {
  const a = oldText === null ? [] : oldText.split('\n');
  const b = newText.split('\n');
  const raw: { kind: 'ctx' | 'add' | 'del'; text: string; old: number | null; new: number | null }[] = [];
  if (a.length * b.length > MAX_CELLS) {
    a.forEach((t, i) => raw.push({ kind: 'del', text: t, old: i + 1, new: null }));
    b.forEach((t, i) => raw.push({ kind: 'add', text: t, old: null, new: i + 1 }));
    return raw;
  }
  // LCS table from the end, so the walk below goes forward.
  const n = a.length;
  const m = b.length;
  const w = m + 1;
  const lcs = new Uint32Array((n + 1) * w);
  for (let i = n - 1; i >= 0; i--) {
    for (let j = m - 1; j >= 0; j--) {
      lcs[i * w + j] = a[i] === b[j] ? (lcs[(i + 1) * w + j + 1] ?? 0) + 1 : Math.max(lcs[(i + 1) * w + j] ?? 0, lcs[i * w + j + 1] ?? 0);
    }
  }
  let i = 0;
  let j = 0;
  while (i < n || j < m) {
    if (i < n && j < m && a[i] === b[j]) {
      raw.push({ kind: 'ctx', text: a[i] ?? '', old: i + 1, new: j + 1 });
      i++;
      j++;
    } else if (j < m && (i >= n || (lcs[i * w + j + 1] ?? 0) >= (lcs[(i + 1) * w + j] ?? 0))) {
      raw.push({ kind: 'add', text: b[j] ?? '', old: null, new: j + 1 });
      j++;
    } else {
      raw.push({ kind: 'del', text: a[i] ?? '', old: i + 1, new: null });
      i++;
    }
  }
  const out: DiffLine[] = [];
  let k = 0;
  while (k < raw.length) {
    if (raw[k]?.kind !== 'ctx') {
      out.push(raw[k]!);
      k++;
      continue;
    }
    let end = k;
    while (end < raw.length && raw[end]?.kind === 'ctx') end++;
    const run = raw.slice(k, end);
    const head = k === 0 ? 0 : CONTEXT;
    const tail = end === raw.length ? 0 : CONTEXT;
    if (run.length > head + tail + 1) {
      out.push(...run.slice(0, head), { kind: 'skip', count: run.length - head - tail }, ...run.slice(run.length - tail));
    } else {
      out.push(...run);
    }
    k = end;
  }
  return out;
}

export function diffStat(lines: readonly DiffLine[]): { added: number; removed: number } {
  let added = 0;
  let removed = 0;
  for (const l of lines) {
    if (l.kind === 'add') added++;
    else if (l.kind === 'del') removed++;
  }
  return { added, removed };
}
