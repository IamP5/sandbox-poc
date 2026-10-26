import { completePartial, splitBlocks } from './blocks';
import { renderBlock } from './render';

describe('markdown blocks', () => {
  it('splits on blank lines but keeps a fenced block whole', () => {
    const text = 'Intro line\n\n```py\nx = 1\n\ny = 2\n```\n\n- a\n- b';
    expect(splitBlocks(text)).toEqual(['Intro line', '```py\nx = 1\n\ny = 2\n```', '- a\n- b']);
  });

  it('closes an open fence, an unfinished link and inline code while streaming', () => {
    expect(completePartial('```py\nx = 1')).toBe('```py\nx = 1\n```');
    expect(completePartial('see [the docs](https://exa')).toBe('see the docs');
    expect(completePartial('run `pytest')).toBe('run `pytest`');
  });

  it('renders sanitised html: scripts and event handlers are gone, links open in a new tab', () => {
    const html = renderBlock('hi <img src=x onerror="alert(1)"><script>alert(2)</script> [x](https://example.com)', false);
    const box = document.createElement('div');
    box.innerHTML = html;
    expect(box.querySelector('img, script, [onerror]')).toBeNull();
    expect(box.querySelector('a')?.getAttribute('target')).toBe('_blank');
  });

  it('highlights a finished code block and gives it a copy button', () => {
    const html = renderBlock('```python\ndef f():\n    return 1\n```', true);
    expect(html).toContain('hljs-keyword');
    expect(html).toContain('data-copy');
  });
});
