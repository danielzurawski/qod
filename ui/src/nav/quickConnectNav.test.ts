import { describe, expect, it } from 'vitest';
import { ALL } from './scope';
import { visibleNav, type NavCtx } from './navModel';
import { staffNavCtx } from './platformNav';
import { CONNECT_PATH, QUICK_CONNECT_NAV, adminCatchAll, profileLanding } from './quickConnectNav';

const acme = { kind: 'tenant', tenant: 'acme' } as const;
const base = { telemetry: true, fleet: true, starlake: false };
const tenantAdmin: NavCtx = { ...base, superuser: false, admin: true, scope: acme };
const tenantUser: NavCtx = { ...base, superuser: false, admin: false, scope: { kind: 'all' } };
const superuser: NavCtx = { ...base, superuser: true, admin: true, scope: ALL };

describe('Quick Connect nav entry', () => {
  it('shows to a tenant admin and a tenant user, at /connect', () => {
    for (const ctx of [tenantAdmin, tenantUser]) {
      expect(visibleNav(QUICK_CONNECT_NAV, ctx)).toEqual([{
        id: 'connect', label: 'Quick Connect', icon: 'link', to: '/connect',
        disabled: false, disabledReason: null, children: [],
      }]);
    }
  });
  it('is hidden from a superuser and from staff, who have no tenant to connect to', () => {
    expect(visibleNav(QUICK_CONNECT_NAV, superuser)).toEqual([]);
    expect(visibleNav(QUICK_CONNECT_NAV, staffNavCtx())).toEqual([]);
  });
});

describe('landing', () => {
  it('lands a tenant user on Quick Connect', () => {
    expect(profileLanding()).toBe(CONNECT_PATH);
    expect(CONNECT_PATH).toBe('/connect');
  });
  it('lands a tenant admin on Quick Connect after signing in, with or without ?tenant=', () => {
    expect(adminCatchAll('/', '', acme, false)).toBe('/connect');
    expect(adminCatchAll('', '', acme, false)).toBe('/connect');
    expect(adminCatchAll('/', '?tenant=acme', acme, false)).toBe('/connect');
  });
  it("sends a tenant admin's unknown path to Quick Connect, and an old bookmark still to its page", () => {
    expect(adminCatchAll('/no/such/page', '', acme, false)).toBe('/connect');
    expect(adminCatchAll('/pool/acme/acme_db/bi', '', acme, false)).toBe('/t/acme/pools/acme_db/bi');
    expect(adminCatchAll('/nodes', '?tenant=acme', acme, false)).toBe('/t/acme/dashboard');
  });
  it('keeps a superuser on the dashboard', () => {
    expect(adminCatchAll('/', '', ALL, true)).toBe('/all/dashboard');
    expect(adminCatchAll('/no/such/page', '', ALL, true)).toBe('/all/dashboard');
    expect(adminCatchAll('/', '?tenant=acme', ALL, true)).toBe('/t/acme/dashboard');
  });
});
