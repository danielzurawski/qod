import { describe, expect, it } from 'vitest';
import { createElement } from 'react';
import { renderToStaticMarkup } from 'react-dom/server';
import ConnectTabs from './ConnectTabs';

const cfg = { flightSqlHost: 'qod.example', flightSqlPort: 31338, flightSqlTls: true };
const render = (who: { superuser: boolean; staff: boolean }, extra: Record<string, unknown> = {}) =>
  renderToStaticMarkup(createElement(ConnectTabs, {
    token: 'qod_pat_TEST', tenant: 'acme', origin: 'https://qod.example',
    pools: [{ tenant: 'acme', tenantDb: 'acme_db', pool: 'default', status: 'ok' }],
    scope: {}, clientConfig: cfg, who, ...extra,
  }));
const tenantUser = { superuser: false, staff: false };

describe('ConnectTabs', () => {
  it('gives a tenant user 8 tabs, Claude Code selected with the token', () => {
    const html = render({ superuser: false, staff: false });
    expect(html.match(/role="tab"/g)).toHaveLength(8);
    expect(html).toMatch(/role="tab"[^>]*aria-selected="true"[^>]*>Claude Code</);
    expect(html).toContain('role="tabpanel"');
    expect(html).toContain('claude mcp add');
    expect(html).toContain('qod_pat_TEST');
    expect(html).toContain('Skip certificate verification');
  });
  it('puts a copy icon on each setup snippet, after its code', () => {
    const html = render(tenantUser);
    const snips = [...html.matchAll(/<div class="connect-snip">(.*?)<\/div><\/div>/g)].map(m => m[1]);
    expect(snips.length).toBeGreaterThan(0);
    for (const s of snips) {
      expect(s).toMatch(/<div class="snip-box"><pre>.*<\/pre><button [^>]*class="icon-btn copy-icon-btn snip-copy"[^>]*aria-label="Copy [^"]+"/s);
    }
  });
  it('gives a superuser only the 4 MCP tabs and no SQL controls', () => {
    const html = render({ superuser: true, staff: false });
    expect(html.match(/role="tab"/g)).toHaveLength(4);
    expect(html).not.toContain('Skip certificate verification');
  });
  it('renders nothing for staff', () => {
    expect(render({ superuser: false, staff: true })).toBe('');
  });
  it('offers a pool select when no pool is given', () => {
    expect(render(tenantUser)).toContain('<label>Pool<select');
  });
  it('uses a given pool for the setups and offers no pool select', () => {
    const html = render(tenantUser, { pool: 'etl', initialTool: 'cli' });
    expect(html).not.toContain('<label>Pool<select');
    expect(html).toContain('--pool etl');
    expect(html).toContain('Skip certificate verification');
  });
  it('notes on dbt that a read-only token cannot write, and only there', () => {
    const note = 'This token is read-only: dbt models and loads need a read-and-write token.';
    expect(render(tenantUser, { readOnly: true, initialTool: 'dbt' })).toContain(note);
    expect(render(tenantUser, { readOnly: false, initialTool: 'dbt' })).not.toContain(note);
    expect(render(tenantUser, { readOnly: true, initialTool: 'cursor' })).not.toContain(note);
    expect(render(tenantUser, { readOnly: true })).not.toContain(note);
  });
});
