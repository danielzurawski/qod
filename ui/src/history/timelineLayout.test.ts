import { describe, expect, it } from 'vitest';
import { layoutTimeline, niceTicks } from './timelineLayout';
import type { ProfileStage, ProfileTask } from './runProfile';

const stages: ProfileStage[] = [
  { id: 0, tasks: 3, final: false, ops: [], cuts: [] },
  { id: 1, tasks: 1, final: true, ops: [], cuts: [] },
];
const task = (stage: number, t: number, node: string, startMs: number, durationMs: number): ProfileTask =>
  ({ stage, task: t, node, startMs, durationMs, status: 'ok' });

describe('layoutTimeline', () => {
  it('gives a lane per node sorted by name and tags the coordinator', () => {
    const l = layoutTimeline([task(0, 0, 'n2', 0, 100), task(0, 1, 'n1', 0, 100), task(1, 0, 'n1', 120, 10)], stages, 130);
    expect(l.lanes.map(x => [x.node, x.coordinator])).toEqual([['n1', true], ['n2', false]]);
  });

  it('stacks tasks that overlap on one node and reuses a free sub-row', () => {
    const l = layoutTimeline([
      task(0, 0, 'n1', 0, 100),
      task(0, 1, 'n1', 50, 100),
      task(0, 2, 'n1', 120, 10),
    ], stages, 200);
    const lane = l.lanes[0];
    expect(lane.rows).toBe(2);
    expect(lane.bars.map(b => b.row)).toEqual([0, 1, 0]);
  });

  it('marks the slowest task of each stage', () => {
    const l = layoutTimeline([task(0, 0, 'n1', 0, 100), task(0, 1, 'n2', 0, 300), task(1, 0, 'n1', 310, 5)], stages, 320);
    const marked = l.lanes.flatMap(x => x.bars).filter(b => b.slowest).map(b => [b.task.stage, b.task.task]);
    expect(marked).toEqual([[1, 0], [0, 1]]);
  });

  it('stretches the axis to the last task when it ends after the wall time', () => {
    expect(layoutTimeline([task(0, 0, 'n1', 0, 500)], stages, 400).axisMs).toBe(500);
  });
});

describe('niceTicks', () => {
  it('steps by 1, 2 or 5 times a power of ten', () => {
    expect(niceTicks(18_400)).toEqual([0, 5000, 10000, 15000]);
    expect(niceTicks(1400)).toEqual([0, 500, 1000]);
    expect(niceTicks(100)).toEqual([0, 20, 40, 60, 80, 100]);
    expect(niceTicks(0)).toEqual([0]);
  });
});
