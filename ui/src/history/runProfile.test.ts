import { describe, expect, it } from 'vitest';
import { exchangeKindLabel, exchangeTitle, formatBytes, formatMs, formatRange, parseProfile } from './runProfile';

const ok = {
  v: 1,
  wallMs: 1400,
  stages: [
    { id: 0, tasks: 2, final: false, ops: [{ label: 'Scan lineitem', estimate: 10 }], cuts: [] },
    { id: 1, tasks: 1, final: true, ops: [], cuts: [] },
  ],
  exchanges: [{ id: 0, kind: 'gather', from: 0, readers: [1], partitions: 1, keys: [], bytes: 64 }],
  tasks: [{ stage: 0, task: 0, node: 'n0', startMs: 0, durationMs: 900, status: 'ok' }],
};

describe('parseProfile', () => {
  it('reads a version 1 profile', () => {
    expect(parseProfile(ok)?.stages.length).toBe(2);
  });

  it('refuses another version, no stages, and a task or exchange naming no stage', () => {
    expect(parseProfile({ ...ok, v: 2 })).toBeNull();
    expect(parseProfile({ ...ok, stages: [] })).toBeNull();
    expect(parseProfile({ ...ok, tasks: [{ ...ok.tasks[0], stage: 9 }] })).toBeNull();
    expect(parseProfile({ ...ok, exchanges: [{ ...ok.exchanges[0], readers: [7] }] })).toBeNull();
    expect(parseProfile(null)).toBeNull();
    expect(parseProfile('x')).toBeNull();
  });

  it('takes an exchange with or without its wire bytes, and refuses wire bytes that are not a number', () => {
    expect(parseProfile({ ...ok, exchanges: [{ ...ok.exchanges[0], wireBytes: 32 }] })?.exchanges[0].wireBytes).toBe(32);
    expect(parseProfile(ok)?.exchanges[0].wireBytes).toBeUndefined();
    expect(parseProfile({ ...ok, exchanges: [{ ...ok.exchanges[0], wireBytes: '32' }] })).toBeNull();
  });
});

describe('exchanges', () => {
  it('labels a range exchange with its partitions and shows wire bytes in its title', () => {
    const e = { id: 0, kind: 'range', from: 0, readers: [1], partitions: 8, keys: ['o_orderkey'], bytes: 4e9, wireBytes: 1e9 };
    expect(exchangeKindLabel(e)).toBe('range ×8');
    expect(exchangeTitle(e)).toBe(`range ×8 on o_orderkey · ${formatBytes(4e9)} · ${formatBytes(1e9)} on the wire`);
    expect(exchangeTitle({ ...e, kind: 'gather', partitions: 1, keys: [], wireBytes: undefined })).toBe(`gather · ${formatBytes(4e9)}`);
  });

  it('labels a hash exchange with its partitions, a broadcast or a gather by its kind alone', () => {
    const e = { id: 0, kind: 'hash', from: 0, readers: [1], partitions: 4, keys: ['k'], bytes: 10 };
    expect(exchangeKindLabel(e)).toBe('hash ×4');
    expect(exchangeKindLabel({ ...e, kind: 'broadcast' })).toBe('broadcast');
    expect(exchangeTitle({ ...e, wireBytes: 0 })).toBe(`hash ×4 on k · ${formatBytes(10)} · ${formatBytes(0)} on the wire`);
  });
});

describe('formatting', () => {
  it('writes bytes, durations and ranges', () => {
    expect(formatBytes(120)).toBe('120 B');
    expect(formatBytes(64 * 1024 * 1024)).toBe('64.0 MB');
    expect(formatBytes(312 * 1024 * 1024)).toBe('312 MB');
    expect(formatMs(850)).toBe('850 ms');
    expect(formatMs(5900)).toBe('5.9 s');
    expect(formatMs(125_000)).toBe('2 min 05 s');
    expect(formatRange({ hi: '7501', nulls: true })).toBe('[.., 7501) + nulls');
    expect(formatRange({ lo: '1', hi: '9', nulls: false })).toBe('[1, 9)');
  });
});
