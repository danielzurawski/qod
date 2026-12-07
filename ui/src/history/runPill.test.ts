import { describe, expect, it } from 'vitest';
import { ranDistributed, runPill } from './runPill';

describe('runPill', () => {
  it('says nothing of a statement that ran on one node', () => {
    expect(runPill({ runMode: 'one_node', fragments: null })).toBeNull();
    expect(runPill({})).toBeNull();
    expect(ranDistributed({})).toBe(false);
  });

  it('names the stages and the mode of a distributed run', () => {
    expect(runPill({ runMode: 'engine', fragments: 3 })).toBe('3 stages · engine');
    expect(runPill({ runMode: 'engine', fragments: 1 })).toBe('1 stage · engine');
    expect(ranDistributed({ runMode: 'engine' })).toBe(true);
  });

  it('says a run reran on one node', () => {
    expect(runPill({ runMode: 'engine_rerun', fragments: 3 })).toBe('reran on one node');
  });

  it('names the mode alone when the shape was withheld', () => {
    expect(runPill({ runMode: 'engine', fragments: null })).toBe('distributed');
  });
});
