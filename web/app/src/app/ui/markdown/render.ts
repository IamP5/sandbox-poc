import DOMPurify from 'dompurify';
import hljs from 'highlight.js/lib/core';
import bash from 'highlight.js/lib/languages/bash';
import css from 'highlight.js/lib/languages/css';
import diff from 'highlight.js/lib/languages/diff';
import ini from 'highlight.js/lib/languages/ini';
import javascript from 'highlight.js/lib/languages/javascript';
import json from 'highlight.js/lib/languages/json';
import markdown from 'highlight.js/lib/languages/markdown';
import python from 'highlight.js/lib/languages/python';
import shell from 'highlight.js/lib/languages/shell';
import sql from 'highlight.js/lib/languages/sql';
import typescript from 'highlight.js/lib/languages/typescript';
import xml from 'highlight.js/lib/languages/xml';
import yaml from 'highlight.js/lib/languages/yaml';
import { Marked, Tokens } from 'marked';

for (const [name, lang] of Object.entries({ bash, css, diff, ini, javascript, json, markdown, python, shell, sql, typescript, xml, yaml })) {
  hljs.registerLanguage(name, lang);
}
hljs.registerAliases(['sh', 'zsh', 'console'], { languageName: 'bash' });
hljs.registerAliases(['py'], { languageName: 'python' });
hljs.registerAliases(['ts'], { languageName: 'typescript' });
hljs.registerAliases(['js'], { languageName: 'javascript' });
hljs.registerAliases(['html'], { languageName: 'xml' });
hljs.registerAliases(['toml'], { languageName: 'ini' });

let hooked = false;
function purify(html: string): string {
  if (!hooked) {
    DOMPurify.addHook('afterSanitizeAttributes', (node) => {
      if (node.tagName === 'A') {
        node.setAttribute('target', '_blank');
        node.setAttribute('rel', 'noopener noreferrer');
      }
    });
    hooked = true;
  }
  return DOMPurify.sanitize(html, { ADD_ATTR: ['target', 'data-copy'] });
}

const escape = (s: string): string =>
  s.replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;').replace(/"/g, '&quot;');

function parser(highlight: boolean): Marked {
  return new Marked({
    gfm: true,
    breaks: true,
    renderer: {
      code({ text, lang }: Tokens.Code): string {
        const language = (lang ?? '').trim().split(/\s+/)[0] ?? '';
        const body = highlight && language && hljs.getLanguage(language)
          ? hljs.highlight(text, { language, ignoreIllegals: true }).value
          : escape(text);
        return `<div class="code-frame"><div class="code-head"><span>${escape(language || 'text')}</span>`
          + `<button type="button" class="code-copy" data-copy="1" aria-label="Copy code">Copy</button></div>`
          + `<pre><code class="hljs">${body}</code></pre></div>`;
      },
      html({ text }: Tokens.HTML | Tokens.Tag): string {
        return escape(text); // the agent's raw HTML shows as text, never as markup
      },
    },
  });
}

const plainParser = parser(false);
const highlightParser = parser(true);
const cache = new Map<string, string>();
const CACHE_MAX = 2000;

/**
 * One block's sanitised HTML. A finished block is highlighted and kept in a cache keyed by its source, so a
 * re-render of the message reuses it. The streaming tail is drawn plain, without highlighting.
 */
export function renderBlock(source: string, finished: boolean): string {
  const key = `${finished ? 'f' : 's'}\u0000${source}`;
  const hit = cache.get(key);
  if (hit !== undefined) return hit;
  const html = purify((finished ? highlightParser : plainParser).parse(source, { async: false }));
  if (finished) {
    if (cache.size >= CACHE_MAX) cache.delete(cache.keys().next().value as string);
    cache.set(key, html);
  }
  return html;
}
