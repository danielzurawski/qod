import { describe, expect, it } from 'vitest';
import { crossings, layoutGraph } from './graphLayout';
import type { ProfileExchange, ProfileStage } from './runProfile';

const stage = (id: number, final = false): ProfileStage => ({ id, tasks: 1, final, ops: [], cuts: [] });
const ex = (id: number, from: number, readers: number[]): ProfileExchange =>
  ({ id, kind: 'hash', from, readers, partitions: 4, keys: [], bytes: 0 });

describe('layoutGraph', () => {
  it('places each stage at its longest path from a leaf, the final stage last', () => {
    // 0 -> 2, 1 -> 2, 2 -> 3 (final), 0 -> 3
    const l = layoutGraph([stage(0), stage(1), stage(2), stage(3, true)], [ex(0, 0, [2, 3]), ex(1, 1, [2]), ex(2, 2, [3])]);
    expect([0, 1, 2, 3].map(id => l.cells.get(id)!.col)).toEqual([0, 0, 1, 2]);
    expect(l.columns).toEqual([[0, 1], [2], [3]]);
  });

  it('puts the final stage in its own last column even when it reads only leaves', () => {
    const l = layoutGraph([stage(0), stage(1), stage(2, true), stage(3)], [ex(0, 0, [2]), ex(1, 1, [3])]);
    expect(l.cells.get(2)!.col).toBe(2);
    expect(l.cells.get(3)!.col).toBe(1);
  });

  it('orders a column by the stages it reads, so arrows do not cross', () => {
    // 0 -> 3, 1 -> 2: by id the second column reads [2, 3] and the arrows cross.
    const l = layoutGraph([stage(0), stage(1), stage(2), stage(3), stage(4, true)], [
      ex(0, 0, [3]), ex(1, 1, [2]), ex(2, 2, [4]), ex(3, 3, [4]),
    ]);
    expect(l.columns[1]).toEqual([3, 2]);
    expect(crossings(l)).toBe(0);
  });

  it('draws one edge per reader of an exchange', () => {
    const l = layoutGraph([stage(0), stage(1), stage(2), stage(3, true)], [ex(0, 0, [1, 2]), ex(1, 1, [3]), ex(2, 2, [3])]);
    expect(l.edges.filter(e => e.exchange === 0).map(e => e.to)).toEqual([1, 2]);
  });
});
