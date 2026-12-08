import { describe, expect, it } from 'vitest';
import type { PatEntry } from '../api/types';
import {
  QUICK_TOKEN_DAYS, connectDbs, createdEntry, dbLabel, dbtNote, loadConnectDbs, poolAfterDbChange,
  poolsOf, quickTokenRequest, selectedPool, selectedToken, tokenLabel, tokenNameTaken, tokenReadOnly,
  usableTokens,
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
  it('asks for one read-only token scoped to the database, under the name typed', () => {
    expect(quickTokenRequest('dbt laptop', 'acme_default', true, now)).toEqual({
      name: 'dbt laptop',
      databases: ['acme_default'],
      verbCeiling: 'RO',
      dropAdmin: true,
      expiresAt: '2027-03-01T10:00:00.000Z',
    });
  });
  it('trims the name', () => {
    expect(quickTokenRequest('  ci  ', 'sales', true, now).name).toBe('ci');
  });
  it('sends no verb ceiling for read and write', () => {
    const req = quickTokenRequest('etl', 'sales', false, now);
    expect(req).toEqual({
      name: 'etl',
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

const pat = (over: Partial<PatEntry> & Pick<PatEntry, 'id' | 'name'>): PatEntry => ({
  createdAt: '2026-11-01T00:00:00Z', expiresAt: null, revoked: false, scope: null, ...over,
});

describe('tokenNameTaken', () => {
  const tokens = [pat({ id: 'a', name: 'dbt laptop' }), pat({ id: 'b', name: 'old', revoked: true })];
  it('finds a name already held, trimmed and ignoring case', () => {
    expect(tokenNameTaken('dbt laptop', tokens)).toBe(true);
    expect(tokenNameTaken('  DBT Laptop ', tokens)).toBe(true);
    expect(tokenNameTaken('dbt desktop', tokens)).toBe(false);
  });
  it('counts a revoked token, still listed under its name', () => {
    expect(tokenNameTaken('old', tokens)).toBe(true);
  });
  it('never calls a blank name taken', () => {
    expect(tokenNameTaken('   ', [pat({ id: 'c', name: ' ' })])).toBe(false);
  });
});

describe('usableTokens', () => {
  const now = new Date('2026-12-01T10:00:00Z');
  const tokens = [
    pat({ id: 'any', name: 'any', createdAt: '2026-10-01T00:00:00Z' }),
    pat({ id: 'sales', name: 'sales', createdAt: '2026-11-20T00:00:00Z', scope: { databases: ['sales'] } }),
    pat({ id: 'etl', name: 'etl only', createdAt: '2026-11-10T00:00:00Z', scope: { databases: ['acme_default'], pools: ['etl'] } }),
    pat({ id: 'revoked', name: 'revoked', revoked: true }),
    pat({ id: 'expired', name: 'expired', expiresAt: '2026-11-30T00:00:00Z' }),
    pat({ id: 'later', name: 'later', createdAt: '2026-11-15T00:00:00Z', expiresAt: '2027-01-01T00:00:00Z' }),
  ];
  const ids = (db: string, pool: string) => usableTokens(tokens, db, pool, now).map(t => t.id);
  it('offers the live tokens open to the database and the pool, newest first', () => {
    expect(ids('acme_default', 'etl')).toEqual(['later', 'etl', 'any']);
    expect(ids('acme_default', 'default')).toEqual(['later', 'any']);
    expect(ids('sales', 'reports')).toEqual(['sales', 'later', 'any']);
  });
  it('leaves out revoked and expired tokens', () => {
    expect(ids('sales', 'reports')).not.toContain('revoked');
    expect(ids('sales', 'reports')).not.toContain('expired');
  });
});

describe('an existing token', () => {
  it('reads as read only when its verb ceiling is RO', () => {
    expect(tokenReadOnly(pat({ id: 'a', name: 'a', scope: { verbCeiling: 'RO' } }))).toBe(true);
    expect(tokenReadOnly(pat({ id: 'a', name: 'a', scope: { verbCeiling: 'RW' } }))).toBe(false);
    expect(tokenReadOnly(pat({ id: 'a', name: 'a' }))).toBe(false);
    expect(tokenLabel(pat({ id: 'a', name: 'ci', scope: { verbCeiling: 'RO' } }))).toBe('ci (read only)');
    expect(tokenLabel(pat({ id: 'a', name: 'ci' }))).toBe('ci');
  });
  it('stays picked only while it is offered', () => {
    const offered = [pat({ id: 'a', name: 'a' })];
    expect(selectedToken(offered, 'a')).toBe('a');
    expect(selectedToken(offered, 'gone')).toBe('');
    expect(selectedToken(offered, '')).toBe('');
  });
});

describe('createdEntry', () => {
  it('lists a just-created token with its name, database and access', () => {
    const now = new Date('2026-12-01T10:00:00Z');
    const req = quickTokenRequest('ci', 'sales', true, now);
    const entry = createdEntry({ id: 'pat-1', name: 'ci', token: 'qod_pat_X', expiresAt: req.expiresAt }, req, now);
    expect(entry).toEqual({
      id: 'pat-1', name: 'ci', createdAt: '2026-12-01T10:00:00.000Z', expiresAt: '2027-03-01T10:00:00.000Z',
      revoked: false, scope: { databases: ['sales'], verbCeiling: 'RO', dropAdmin: true },
    });
    expect(usableTokens([entry], 'sales', 'reports', now).map(t => t.id)).toEqual(['pat-1']);
    expect(usableTokens([entry], 'acme_default', 'etl', now)).toEqual([]);
    expect(tokenNameTaken('CI', [entry])).toBe(true);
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
