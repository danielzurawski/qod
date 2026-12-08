import { describe, expect, it } from 'vitest';
import { ALL } from './scope';
import { NAV, visibleNav, type NavCtx, type ResolvedNavItem } from './navModel';

const acme = { kind: 'tenant', tenant: 'acme' } as const;
const superCtx: NavCtx = { superuser: true, admin: true, telemetry: true, fleet: true, starlake: true, scope: acme };

function flat(items: ResolvedNavItem[]): ResolvedNavItem[] {
  return items.flatMap(i => [i, ...flat(i.children)]);
}
const ids = (ctx: NavCtx) => flat(visibleNav(NAV, ctx)).map(i => i.id);
const byId = (ctx: NavCtx, id: string) => flat(visibleNav(NAV, ctx)).find(i => i.id === id);

describe('visibleNav', () => {
  it('shows the full tree to a superuser with every feature on, in order', () => {
    expect(ids(superCtx)).toEqual([
      'dashboard', 'servers',
      'tenant', 'databases', 'pools', 'maintenance', 'branches', 'auth-provider', 'access-control',
      'access', 'users', 'groups', 'roles',
      'audit', 'control-plane', 'statements', 'usage',
      'profile', 'profile-account', 'profile-password', 'profile-tokens', 'profile-s3', 'profile-usage',
      'profile-statements', 'config', 'security-audit', 'staff',
    ]);
  });
  it('shows the security audit to a superuser at its path', () => {
    expect(byId(superCtx, 'security-audit')?.to).toBe('/settings/security-audit');
  });
  it('builds scoped and absolute targets', () => {
    expect(byId(superCtx, 'pools')?.to).toBe('/t/acme/pools');
    expect(byId(superCtx, 'statements')?.to).toBe('/t/acme/audit/statements');
    expect(byId(superCtx, 'servers')?.to).toBe('/servers');
    expect(byId(superCtx, 'tenant')?.to).toBeNull();
  });
  it('has no Catalog or Workbench entry (the catalog is shown inside Databases)', () => {
    for (const ctx of [superCtx, { ...superCtx, superuser: false }]) {
      expect(ids(ctx)).not.toContain('catalog');
      expect(ids(ctx)).not.toContain('workbench');
    }
  });
  it('hides superuser-only entries from a tenant admin', () => {
    const got = ids({ ...superCtx, superuser: false });
    expect(got).not.toContain('servers');
    expect(got).not.toContain('config');
    expect(got).not.toContain('security-audit');
    expect(got).not.toContain('staff');
    expect(got).toContain('profile-account');
  });
  it('lists each Profile section under Profile, at its own path', () => {
    const profile = visibleNav(NAV, { ...superCtx, superuser: false }).find(i => i.id === 'profile');
    expect(profile?.label).toBe('Profile');
    expect(profile?.children.map(c => [c.label, c.to])).toEqual([
      ['Account', '/settings/profile/account'],
      ['Change password', '/settings/profile/password'],
      ['Access tokens', '/settings/profile/tokens'],
      ['S3 credentials', '/settings/profile/s3'],
      ['Recover tables', '/settings/profile/recover'],
      ['Usage', '/settings/profile/usage'],
      ['Recent statements', '/settings/profile/statements'],
    ]);
  });
  it('hides Recover tables from a superuser and every data-plane section from staff', () => {
    expect(ids(superCtx)).not.toContain('profile-recover');
    const staff = ids({ ...superCtx, superuser: false, admin: false, staff: true });
    expect(staff.filter(i => i.startsWith('profile-'))).toEqual(['profile-account', 'profile-password', 'profile-tokens']);
  });
  it('hides fleet servers outside fleet mode, audit without telemetry', () => {
    expect(ids({ ...superCtx, fleet: false })).not.toContain('servers');
    const noTel = ids({ ...superCtx, telemetry: false });
    expect(noTel).not.toContain('audit');
    expect(noTel).not.toContain('statements');
  });
  it('disables, not hides, tenant-only entries under All tenants', () => {
    const ctx = { ...superCtx, scope: ALL };
    expect(byId(ctx, 'pools')).toMatchObject({ disabled: true, to: '/all/pools' });
    expect(byId(ctx, 'groups')?.disabled).toBe(true);
    expect(byId(ctx, 'users')?.disabled).toBe(false);
    expect(byId(ctx, 'dashboard')?.disabled).toBe(false);
  });
  it('names the tenant sign-in and permission pages Authentication and Authorization', () => {
    expect(byId(superCtx, 'auth-provider')?.label).toBe('Authentication');
    expect(byId(superCtx, 'access-control')?.label).toBe('Authorization');
  });
  it('says why a tenant-only entry is disabled under All tenants', () => {
    expect(byId({ ...superCtx, scope: ALL }, 'pools')?.disabledReason).toBe('Pick a tenant first');
  });
  it('reduces a profile-only session to its Profile sections', () => {
    const ctx: NavCtx = { superuser: false, admin: false, telemetry: true, fleet: true, starlake: true, scope: acme };
    expect(ids(ctx)).toEqual([
      'profile', 'profile-account', 'profile-password', 'profile-tokens', 'profile-s3', 'profile-recover',
      'profile-usage', 'profile-statements',
    ]);
  });
});
