import { describe, expect, it } from 'vitest';
import { avgTaskMs, tasksShown } from './nodeTasks';

describe('tasksShown', () => {
  it('shows the counters only when the manager and the pool both split', () => {
    expect(tasksShown(true, true)).toBe(true);
    expect(tasksShown(true, false)).toBe(false);
    expect(tasksShown(false, true)).toBe(false);
    expect(tasksShown(false, false)).toBe(false);
  });

  it('hides them when an older manager or pool says nothing', () => {
    expect(tasksShown(undefined, true)).toBe(false);
    expect(tasksShown(true, undefined)).toBe(false);
  });
});

describe('avgTaskMs', () => {
  it('divides the task time by the tasks run', () => {
    expect(avgTaskMs({ tasksRun: 4, taskTimeMs: 1000 })).toBe(250);
  });

  it('is null before the first task, or from an older manager', () => {
    expect(avgTaskMs({ tasksRun: 0, taskTimeMs: 0 })).toBeNull();
    expect(avgTaskMs({})).toBeNull();
  });
});
