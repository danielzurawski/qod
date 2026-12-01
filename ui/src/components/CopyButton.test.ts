import { describe, expect, it } from 'vitest';
import { createElement } from 'react';
import { renderToStaticMarkup } from 'react-dom/server';
import CopyButton from './CopyButton';

describe('CopyButton', () => {
  it('is an icon-only button named for what it copies', () => {
    const html = renderToStaticMarkup(createElement(CopyButton, { text: 'abc', label: 'Copy token' }));
    expect(html).toMatch(/^<button type="button" class="icon-btn copy-icon-btn"[^>]*><svg/);
    expect(html).toContain('aria-label="Copy token"');
    expect(html).toContain('title="Copy"');
    expect(html).not.toMatch(/>Copy</);
  });

  it('takes an extra class for its placement', () => {
    const html = renderToStaticMarkup(createElement(CopyButton, { text: 'abc', label: 'Copy', className: 'snip-copy' }));
    expect(html).toContain('class="icon-btn copy-icon-btn snip-copy"');
  });
});
