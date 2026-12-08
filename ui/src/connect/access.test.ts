import { describe, expect, it } from 'vitest';
import { flightSqlUrlFor, poolChoices, setupToolsFor } from './access';

describe('setupToolsFor', () => {
  it('gives a tenant user every tool, Claude Code first', () => {
    const ids = setupToolsFor({ superuser: false, staff: false });
    expect(ids).toHaveLength(8);
    expect(ids[0]).toBe('claude-code');
  });
  it('gives a superuser only the MCP tools', () => {
    expect(setupToolsFor({ superuser: true, staff: false })).toEqual(['claude-code', 'claude-desktop', 'cursor', 'mcp']);
  });
  it('gives staff none', () => {
    expect(setupToolsFor({ superuser: false, staff: true })).toEqual([]);
  });
});

describe('poolChoices', () => {
  const pools = [
    { tenant: 'acme', tenantDb: 'acme_a', pool: 'p1', status: 'ok' },
    { tenant: 'acme', tenantDb: 'acme_b', pool: 'p2', status: 'ok' },
    { tenant: 'acme', tenantDb: 'acme_b', pool: 'p3', status: 'ok' },
  ];
  it('uses the token pools axis when set', () => {
    expect(poolChoices(pools, { pools: ['x', 'y'] })).toEqual(['x', 'y']);
  });
  it('uses every profile pool when unrestricted', () => {
    expect(poolChoices(pools, {})).toEqual(['p1', 'p2', 'p3']);
    expect(poolChoices(pools, undefined)).toEqual(['p1', 'p2', 'p3']);
  });
  it('narrows to the databases axis', () => {
    expect(poolChoices(pools, { databases: ['acme_b'] })).toEqual(['p2', 'p3']);
  });
  it('is empty when nothing matches', () => {
    expect(poolChoices(pools, { databases: ['nope'] })).toEqual([]);
    expect(poolChoices(pools, { pools: [] })).toEqual([]);
  });
});

describe('flightSqlUrlFor', () => {
  it('uses the configured host', () => {
    expect(flightSqlUrlFor({ flightSqlHost: 'db.example', flightSqlPort: 31338, flightSqlTls: true }, 'ui.example'))
      .toBe('grpc+tls://db.example:31338');
  });
  it('falls back to the page host when empty or 0.0.0.0', () => {
    expect(flightSqlUrlFor({ flightSqlHost: '', flightSqlPort: 1, flightSqlTls: false }, 'ui.example')).toBe('grpc://ui.example:1');
    expect(flightSqlUrlFor({ flightSqlHost: '0.0.0.0', flightSqlPort: 2, flightSqlTls: true }, 'ui.example')).toBe('grpc+tls://ui.example:2');
  });
});
