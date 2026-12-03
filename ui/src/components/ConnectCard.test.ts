import { describe, expect, it } from 'vitest';
import { createElement } from 'react';
import { renderToStaticMarkup } from 'react-dom/server';
import { MemoryRouter } from 'react-router-dom';
import type { PatEntry } from '../api/types';
import ConnectCard, { type ConnectCardProps } from './ConnectCard';

const noop = () => {};
const TWO = [
  { name: 'acme_default', tableCount: 3, pools: ['default', 'etl'] },
  { name: 'sales', tableCount: 1, pools: ['reports'] },
  { name: 'empty', tableCount: 0, pools: ['p'] },
  { name: 'x', pools: ['q'] },
];
const TOKENS: PatEntry[] = [
  { id: 'pat-ci', name: 'ci', createdAt: '2026-11-20T00:00:00Z', revoked: false, scope: { verbCeiling: 'RO' } },
  { id: 'pat-dbt', name: 'dbt laptop', createdAt: '2026-11-10T00:00:00Z', revoked: false, scope: null },
];
const props = (over: Partial<ConnectCardProps> = {}): ConnectCardProps => ({
  databases: TWO, db: 'acme_default', pool: 'etl',
  tokens: TOKENS, tokenId: '', name: 'my laptop', nameTaken: false, readOnly: true,
  token: null, error: null, busy: false,
  tenant: 'acme', origin: 'https://qod.example',
  clientConfig: { flightSqlHost: 'qod.example', flightSqlPort: 31338, flightSqlTls: true },
  onDb: noop, onPool: noop, onToken: noop, onName: noop, onReadOnly: noop, onCreate: noop,
  ...over,
});
const render = (over: Partial<ConnectCardProps> = {}) =>
  renderToStaticMarkup(createElement(MemoryRouter, null, createElement(ConnectCard, props(over))));

/** The option texts of the select labelled `label`. */
function options(html: string, label: string): string[] {
  const m = new RegExp(`<label>${label}<select[^>]*>(.*?)</select>`).exec(html);
  if (!m) throw new Error(`no ${label} select in ${html}`);
  return [...m[1].matchAll(/<option[^>]*>(.*?)<\/option>/g)].map(o => o[1]);
}

describe('ConnectCard', () => {
  it('is a card titled Connect a tool, with a database select labelled by table count', () => {
    const html = render();
    expect(html).toContain('class="card');
    expect(html).toContain('Connect a tool');
    expect(options(html, 'Database')).toEqual([
      'acme_default (3 tables)', 'sales (1 table)', 'empty (no tables yet)', 'x',
    ]);
  });

  it('shows the database select even for a single database', () => {
    expect(options(render({ databases: [TWO[1]], db: 'sales', pool: 'reports' }), 'Database'))
      .toEqual(['sales (1 table)']);
  });

  it('lists only the pools of the selected database, the chosen one selected', () => {
    const html = render();
    expect(options(html, 'Pool')).toEqual(['default', 'etl']);
    expect(html).toMatch(/<option value="etl" selected="">etl<\/option>/);
    expect(options(render({ db: 'sales', pool: 'reports' }), 'Pool')).toEqual(['reports']);
  });

  it('offers a new token first, then your tokens open to this database and pool', () => {
    const html = render();
    expect(options(html, 'Token')).toEqual(['New token', 'ci (read only)', 'dbt laptop']);
    expect(html).toMatch(/<option value="" selected="">New token<\/option>/);
    expect(options(render({ tokens: [] }), 'Token')).toEqual(['New token']);
  });

  it('asks a new token for its name', () => {
    const html = render({ name: '' });
    expect(html).toMatch(/<label class="cred-wide">Name<input type="text"[^>]*required=""/);
    expect(html).toMatch(/<button[^>]*disabled=""[^>]*>Create token<\/button>/);
    expect(render({ name: '   ' })).toMatch(/<button[^>]*disabled=""[^>]*>Create token<\/button>/);
    expect(render({ name: 'my laptop' })).toMatch(/<button type="button">Create token<\/button>/);
  });

  it('refuses a name one of your tokens already holds', () => {
    const html = render({ name: ' ci ', nameTaken: true });
    expect(html).toContain('You already have a token named &quot;ci&quot;: pick another name.');
    expect(html).toContain('aria-invalid="true"');
    expect(html).toMatch(/<button[^>]*disabled=""[^>]*>Create token<\/button>/);
    expect(render()).not.toContain('You already have a token named');
  });

  it('shows the setups of an existing token with a placeholder for its secret, and no creation', () => {
    const html = render({ tokenId: 'pat-ci' });
    expect(html).toMatch(/<option value="pat-ci" selected="">ci \(read only\)<\/option>/);
    expect(html).toContain('The secret of <strong>ci</strong> was shown only once');
    expect(html).toContain('&lt;YOUR_TOKEN&gt;');
    expect(html.match(/role="tab"/g)).toHaveLength(8);
    expect(html).not.toMatch(/>Create token</);
    expect(html).not.toContain('<legend>Access</legend>');
    expect(html).not.toMatch(/>Name<input/);
    expect(html).not.toContain("won't be shown again");
  });

  it('offers Read only (the default) and Read and write', () => {
    const html = render();
    expect(html).toMatch(/<input type="radio"[^>]*checked=""[^>]*\/> Read only/);
    expect(html).toContain('Read and write');
    expect(render({ readOnly: false })).toMatch(/<input type="radio"[^>]*checked=""[^>]*\/> Read and write/);
  });

  it('offers Create token and no token before one is created', () => {
    const html = render();
    expect(html).toMatch(/<button[^>]*>Create token<\/button>/);
    expect(html).not.toContain("won't be shown again");
    expect(html).not.toContain('role="tablist"');
  });

  it('disables Create token while creating, and for a database with no pool', () => {
    expect(render({ busy: true })).toMatch(/<button[^>]*disabled=""[^>]*>Creating\.\.\.<\/button>/);
    const html = render({ databases: [{ name: 'idle', tableCount: 0, pools: [] }], db: 'idle', pool: '' });
    expect(html).toMatch(/<button[^>]*disabled=""[^>]*>Create token<\/button>/);
    expect(html).toContain('No pool of this database is open to you.');
  });

  it('shows the token once with the warning, then every tool setup for the chosen pool', () => {
    const html = render({ token: 'qod_pat_NEW' });
    expect(html).toContain('Copy your token now: it won&#x27;t be shown again.');
    expect(html).toMatch(/<code>qod_pat_NEW<\/code>/);
    expect(html.match(/role="tab"/g)).toHaveLength(8);
    expect(html).toContain('claude mcp add');
    // The pool is chosen above: the setups do not offer another pool select.
    expect(options(html, 'Pool')).toEqual(['default', 'etl']);
    expect(html.match(/<label>Pool<select/g)).toHaveLength(1);
  });

  it('copies the token with an icon on the right of the field, not a Copy button below it', () => {
    const html = render({ token: 'qod_pat_NEW' });
    const field = html.match(/<div class="token-field">(.*?)<\/div>/)?.[1] ?? '';
    // The field first, then the icon button: the icon sits on its right.
    expect(field).toMatch(/^<code>qod_pat_NEW<\/code><button [^>]*class="icon-btn copy-icon-btn"[^>]*><svg/);
    expect(field).toContain('aria-label="Copy token"');
    expect(field).toContain('title="Copy"');
    expect(html).not.toMatch(/>Copy<\/button>/);
  });

  it('shows the token warning in the page text color, not as a green success notice', () => {
    const html = render({ token: 'qod_pat_NEW' });
    expect(html).toContain('<div class="token-warning">Copy your token now: it won&#x27;t be shown again.</div>');
    expect(html).not.toContain('login-notice');
  });

  it('a failed creation shows the error with Try again and no token', () => {
    const html = render({ error: 'pat store down' });
    expect(html).toContain('pat store down');
    expect(html).toMatch(/<button[^>]*>Try again<\/button>/);
    expect(html).not.toContain('qod_pat');
  });

  it('links to the Access tokens page', () => {
    expect(render()).toMatch(/<a href="\/settings\/profile\/tokens"[^>]*>Manage access tokens<\/a>/);
  });

  it('says so when there is no database to connect to', () => {
    const html = render({ databases: [], db: '', pool: '' });
    expect(html).toContain('No database is open to you yet.');
    expect(html).not.toMatch(/>Create token</);
    expect(html).toContain('Manage access tokens');
  });
});
