import { describe, expect, it } from 'vitest';
import { formatBytes, formatMs, formatRange, parseProfile } from './runProfile';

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
