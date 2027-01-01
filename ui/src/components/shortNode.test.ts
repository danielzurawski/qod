import { describe, expect, it } from 'vitest';
import { shortNode } from './shortNode';

describe('shortNode', () => {
  it('shows the pool and index', () => {
    expect(shortNode('quack--acme--tpch--bi--3')).toBe('…bi--3');
  });

  it('leaves a node protocol out', () => {
    expect(shortNode('quack--acme--tpch--bi--p17--3')).toBe('…bi--3');
  });

  it('keeps a pool that reads like a protocol', () => {
    expect(shortNode('quack--acme--tpch--p17--3')).toBe('…p17--3');
  });
});
