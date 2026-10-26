// Streamed markdown is rendered block by block: a finished block's source never changes again, so its HTML is
// built once and only the tail block is re-rendered as text arrives.

/** Top-level blocks: separated by blank lines, never inside a fenced code block. Concatenated, they give the text. */
export function splitBlocks(text: string): string[] {
  const blocks: string[] = [];
  let current: string[] = [];
  let fence: string | null = null;
  for (const line of text.split('\n')) {
    const marker = line.match(/^\s{0,3}(`{3,}|~{3,})/)?.[1];
    if (fence === null && marker) fence = marker;
    else if (fence !== null && marker && marker[0] === fence[0] && marker.length >= fence.length && line.trim() === marker) fence = null;
    if (fence === null && line.trim() === '' && current.length > 0 && !marker) {
      blocks.push(current.join('\n'));
      current = [];
      continue;
    }
    if (line.trim() === '' && current.length === 0) continue;
    current.push(line);
  }
  if (current.length > 0) blocks.push(current.join('\n'));
  return blocks;
}

/** Close what a half-streamed block left open, so the parser draws the text so far instead of raw syntax. */
export function completePartial(block: string): string {
  let out = block;
  const fences = out.match(/^\s{0,3}(`{3,}|~{3,})/gm) ?? [];
  if (fences.length % 2 === 1) {
    const open = fences[fences.length - 1]?.trim() ?? '```';
    return `${out}\n${open}`;
  }
  // An unfinished link: "[text](http://exa" -> drop the half URL; "[text" -> plain text.
  out = out.replace(/\[([^\]\n]*)\]\([^)\n]*$/, '$1').replace(/\[([^\]\n]*)$/, '$1');
  const ticks = (out.match(/`/g) ?? []).length;
  if (ticks % 2 === 1) out += '`';
  const bold = (out.match(/\*\*/g) ?? []).length;
  if (bold % 2 === 1) out += '**';
  return out;
}
