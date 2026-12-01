import { describe, expect, it } from 'vitest';
import {
  QUICK_TOKEN_DAYS, connectDbs, dbLabel, dbtNote, loadConnectDbs, poolAfterDbChange, poolsOf,
  quickTokenRequest, selectedPool,
} from './quickConnect';

const pools = [
  { tenant: 'acme', tenantDb: 'acme_default', pool: 'default', status: 'ready' },
  { tenant: 'acme', tenantDb: 'acme_default', pool: 'etl', status: 'ready' },
  { tenant: 'acme', tenantDb: 'sales', pool: 'reports', status: 'ready' },
  { tenant: 'globex', tenantDb: 'sales', pool: 'gx', status: 'ready' },
  { tenant: 'acme', tenantDb: 'acme_default__br_0123abcd', pool: '__br_0123abcd', status: 'ready' },
];

describe('dbLabel', () => {
  it('reads the table count in words', () => {
    expect(dbLabel({ name: 'acme_default', tableCount: 3 })).toBe('acme_default (3 tables)');
    expect(dbLabel({ name: 'sales', tableCount: 1 })).toBe('sales (1 table)');
    expect(dbLabel({ name: 'empty', tableCount: 0 })).toBe('empty (no tables yet)');
  });
  it('shows the bare name when the count is unknown', () => {
    expect(dbLabel({ name: 'x' })).toBe('x');
    expect(dbLabel({ name: 'x', tableCount: null })).toBe('x');
    // A node-held catalog (duckdb-file, memory) is not counted.
    expect(dbLabel({ name: 'x', tableCount: -1 })).toBe('x');
  });
});

describe('connectDbs', () => {
  const dbs = [
    { name: 'acme_default', tableCount: 3 },
    { name: 'sales', tableCount: 1 },
    { name: 'acme_default__br_0123abcd', tableCount: 3, branchOf: 'td-1' },
    { name: 'idle', tableCount: 0 },
  ];
  it("gives each database its own tenant's pools, in order, and hides branches", () => {
    expect(connectDbs(dbs, pools, 'acme')).toEqual([
      { name: 'acme_default', tableCount: 3, pools: ['default', 'etl'] },
      { name: 'sales', tableCount: 1, pools: ['reports'] },
      { name: 'idle', tableCount: 0, pools: [] },
    ]);
  });
  it('keeps an unknown count unknown', () => {
    expect(connectDbs([{ name: 'x' }], [], 'acme')).toEqual([{ name: 'x', tableCount: undefined, pools: [] }]);
  });
});

describe('pools of a database', () => {
  const dbs = connectDbs([{ name: 'acme_default' }, { name: 'sales' }, { name: 'idle' }], pools, 'acme');
  it('lists only the pools of the selected database', () => {
    expect(poolsOf(dbs, 'acme_default')).toEqual(['default', 'etl']);
    expect(poolsOf(dbs, 'sales')).toEqual(['reports']);
    expect(poolsOf(dbs, 'nope')).toEqual([]);
  });
  it("refills with the new database's first pool on a database change", () => {
    expect(poolAfterDbChange(dbs, 'sales')).toBe('reports');
    expect(poolAfterDbChange(dbs, 'acme_default')).toBe('default');
    expect(poolAfterDbChange(dbs, 'idle')).toBe('');
  });
  it('keeps a chosen pool of the database, else falls back to its first', () => {
    expect(selectedPool(dbs, 'acme_default', 'etl')).toBe('etl');
    expect(selectedPool(dbs, 'acme_default', 'reports')).toBe('default');
    expect(selectedPool(dbs, 'idle', 'etl')).toBe('');
  });
});

describe('quickTokenRequest', () => {
  const now = new Date('2026-12-01T10:00:00Z');
  it('asks for one read-only token scoped to the database, named after it and the day', () => {
    expect(quickTokenRequest('acme_default', true, now)).toEqual({
      name: 'acme_default · 2026-12-01',
      databases: ['acme_default'],
      verbCeiling: 'RO',
      dropAdmin: true,
      expiresAt: '2027-03-01T10:00:00.000Z',
    });
  });
  it('sends no verb ceiling for read and write', () => {
    const req = quickTokenRequest('sales', false, now);
    expect(req).toEqual({
      name: 'sales · 2026-12-01',
      databases: ['sales'],
      dropAdmin: true,
      expiresAt: '2027-03-01T10:00:00.000Z',
    });
    expect('verbCeiling' in req).toBe(false);
  });
  it('expires after 90 days', () => {
    expect(QUICK_TOKEN_DAYS).toBe(90);
  });
});

describe('dbtNote', () => {
  it('warns on dbt that a read-only token cannot write, and only there', () => {
    expect(dbtNote('dbt', true)).toBe('This token is read-only: dbt models and loads need a read-and-write token.');
    expect(dbtNote('dbt', false)).toBeNull();
    expect(dbtNote('cursor', true)).toBeNull();
  });
});

describe('loadConnectDbs', () => {
  const calls: string[] = [];
  const src = {
    adminDbs: async (t: string) => { calls.push(`admin:${t}`); return [{ name: 'acme_default', tableCount: 3 }, { name: 'sales', tableCount: 1 }]; },
    memberDbs: async () => {
      calls.push('member');
      return [
        { tenant: 'acme', tenantDb: 'sales', tableCount: 1 },
        { tenant: 'globex', tenantDb: 'globex_main', tableCount: 9 },
      ];
    },
    pools: async () => { calls.push('pools'); return pools; },
  };
  it("reads a tenant admin's databases from the database list", async () => {
    calls.length = 0;
    expect(await loadConnectDbs(true, 'acme', src)).toEqual([
      { name: 'acme_default', tableCount: 3, pools: ['default', 'etl'] },
      { name: 'sales', tableCount: 1, pools: ['reports'] },
    ]);
    expect(calls.sort()).toEqual(['admin:acme', 'pools']);
  });
  it("reads a tenant user's from the member route, its own tenant only", async () => {
    calls.length = 0;
    expect(await loadConnectDbs(false, 'acme', src)).toEqual([
      { name: 'sales', tableCount: 1, pools: ['reports'] },
    ]);
    expect(calls.sort()).toEqual(['member', 'pools']);
  });
});
