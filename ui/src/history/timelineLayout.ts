import type { ProfileStage, ProfileTask } from './runProfile';

export interface TimelineBar { task: ProfileTask; row: number; slowest: boolean }
export interface TimelineLane { node: string; coordinator: boolean; rows: number; bars: TimelineBar[] }
export interface TimelineLayout { lanes: TimelineLane[]; axisMs: number; ticks: number[] }

/** One lane per node, sorted by name, the node of the final stage's task tagged coordinator; tasks
 * that overlap on a node stack in sub-rows (each task in the first sub-row free at its start); the
 * slowest task of each stage marked; an axis from 0 to the run's wall time with round ticks. */
export function layoutTimeline(tasks: ProfileTask[], stages: ProfileStage[], wallMs: number): TimelineLayout {
  const finalStage = stages.find(s => s.final)?.id;
  const coordinators = new Set(tasks.filter(t => t.stage === finalStage).map(t => t.node));

  const slowest = new Map<number, ProfileTask>();
  for (const t of tasks) {
    const cur = slowest.get(t.stage);
    if (!cur || t.durationMs > cur.durationMs) slowest.set(t.stage, t);
  }

  const byNode = new Map<string, ProfileTask[]>();
  for (const t of tasks) {
    const list = byNode.get(t.node) ?? [];
    list.push(t);
    byNode.set(t.node, list);
  }
  const lanes: TimelineLane[] = [...byNode.keys()].sort().map(node => {
    const sorted = [...byNode.get(node)!].sort((a, b) => a.startMs - b.startMs || a.stage - b.stage || a.task - b.task);
    const ends: number[] = [];
    const bars = sorted.map(task => {
      let row = ends.findIndex(end => end <= task.startMs);
      if (row < 0) { row = ends.length; ends.push(0); }
      ends[row] = task.startMs + task.durationMs;
      return { task, row, slowest: slowest.get(task.stage) === task };
    });
    return { node, coordinator: coordinators.has(node), rows: Math.max(1, ends.length), bars };
  });

  const axisMs = Math.max(wallMs, ...tasks.map(t => t.startMs + t.durationMs), 1);
  return { lanes, axisMs, ticks: niceTicks(axisMs) };
}

/** Round ticks from 0 to at most `max`: a step of 1, 2 or 5 times a power of ten, about `target` of them. */
export function niceTicks(max: number, target = 6): number[] {
  if (!(max > 0)) return [0];
  const raw = max / target;
  const pow = 10 ** Math.floor(Math.log10(raw));
  const step = [1, 2, 5, 10].map(m => m * pow).find(s => s >= raw)!;
  const ticks: number[] = [];
  for (let t = 0; t <= max + 1e-9; t += step) ticks.push(Math.round(t * 1e6) / 1e6);
  return ticks;
}
