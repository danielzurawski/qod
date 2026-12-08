import { describe, expect, it } from 'vitest';
import type { ConsoleLinkView } from '../api/types';
import { createElement } from 'react';
import { renderToStaticMarkup } from 'react-dom/server';
import { MemoryRouter, Route, Routes } from 'react-router-dom';
import LinkPanel from '../modules/LinkPanel';
import { consoleLinkItems, groupedLinkItems, linkFor, linkPanelPath, linksFor, linkViewer, withGroupLinks } from './consoleLinks';
import { NAV, visibleNav, type NavCtx } from './navModel';

const links: ConsoleLinkView[] = [
  { module: 'hosted', id: 'portal', label: 'Portal', href: '/portal/', audience: 'tenant' },
  { module: 'hosted', id: 'ops', label: 'Operations', href: '/portal/ops/', audience: 'staff' },
  { module: 'docs', id: 'help', label: 'Help', href: '/help/', audience: 'everyone' },
  { module: 'hosted', id: 'billing', label: 'Billing', href: '/portal/billing', audience: 'tenant', group: 'audit' },
];

const ctx: NavCtx = { superuser: false, admin: true, telemetry: true, fleet: false, starlake: false, scope: { kind: 'all' } };

describe('linkViewer', () => {
  it('treats staff and superusers as staff, everyone else as a tenant user', () => {
    expect(linkViewer({ superuser: true, staff: false })).toBe('staff');
    expect(linkViewer({ superuser: false, staff: true })).toBe('staff');
    expect(linkViewer({ superuser: false, staff: false })).toBe('tenant');
  });
});

describe('consoleLinkItems', () => {
  it("keeps the viewer's links and everyone's, in the manager's order", () => {
    expect(consoleLinkItems(links, 'tenant').map(i => i.id)).toEqual(['link-hosted-portal', 'link-docs-help']);
    expect(consoleLinkItems(links, 'staff').map(i => i.id)).toEqual(['link-hosted-ops', 'link-docs-help']);
  });

  it('is empty with no links', () => {
    expect(consoleLinkItems([], 'tenant')).toEqual([]);
  });

  it('resolves to enabled top-level entries that open the link in a console panel', () => {
    const [portal] = visibleNav(consoleLinkItems(links, 'tenant'), ctx);
    expect(portal).toEqual({
      id: 'link-hosted-portal',
      label: 'Portal',
      icon: 'link',
      to: '/link/hosted/portal',
      disabled: false,
      disabledReason: null,
      children: [],
    });
  });
});

describe('groupedLinkItems / withGroupLinks', () => {
  it('splits the audit links from the top ones', () => {
    expect(groupedLinkItems(links, 'tenant')).toEqual({
      audit: [{ id: 'link-hosted-billing', label: 'Billing', icon: 'link', path: '/link/hosted/billing' }],
    });
    expect(groupedLinkItems(links, 'staff')).toEqual({});
  });

  it('appends the audit link under the audit group and leaves NAV untouched', () => {
    const before = JSON.stringify(NAV);
    const nav = withGroupLinks(NAV, groupedLinkItems(links, 'tenant'));
    expect(nav.find(n => n.id === 'audit')?.children?.map(c => c.id)).toEqual(
      ['control-plane', 'statements', 'usage', 'link-hosted-billing']);
    expect(JSON.stringify(NAV)).toBe(before);
    expect(withGroupLinks(NAV, {})).toEqual(NAV);
  });

  it('lists the link last in a tenant admin audit group with telemetry, and nowhere without it', () => {
    const nav = withGroupLinks(NAV, groupedLinkItems(links, 'tenant'));
    const audit = visibleNav(nav, ctx).find(n => n.id === 'audit');
    expect(audit?.children.map(c => c.label)).toEqual(['Control Plane', 'Statements', 'Usage', 'Billing']);
    expect(audit?.children[3].to).toBe('/link/hosted/billing');
    const off = visibleNav(nav, { ...ctx, telemetry: false });
    expect(off.find(n => n.id === 'audit')).toBeUndefined();
    expect(JSON.stringify(off)).not.toContain('Billing');
  });
});

describe('linkPanelPath / linksFor', () => {
  it('puts each link under /link/<module>/<id>', () => {
    expect(linkPanelPath(links[0])).toBe('/link/hosted/portal');
  });
  it("keeps only the viewer's links and everyone's", () => {
    expect(linksFor(links, 'tenant').map(l => l.id)).toEqual(['portal', 'help', 'billing']);
  });
});

describe('linkFor', () => {
  it('finds the link a panel URL names, and nothing for another', () => {
    expect(linkFor(links, 'hosted', 'portal')?.label).toBe('Portal');
    expect(linkFor(linksFor(links, 'tenant'), 'hosted', 'ops')).toBeUndefined();
    expect(linkFor(links, undefined, undefined)).toBeUndefined();
  });
});

describe('LinkPanel', () => {
  it("shows the link's page in a frame, and nothing that leaves the console", () => {
    const html = renderToStaticMarkup(
      createElement(MemoryRouter, { initialEntries: ['/link/hosted/portal'] },
        createElement(Routes, null,
          createElement(Route, { path: '/link/:module/:id', element: createElement(LinkPanel, { links, landing: '/' }) }))),
    );
    expect(html).toContain('<h2>Portal</h2>');
    expect(html).toContain('<iframe class="link-panel-frame" src="/portal/" title="Portal"></iframe>');
    expect(html).not.toContain('target="_blank"');
    expect(html).not.toContain('new tab');
  });
});
