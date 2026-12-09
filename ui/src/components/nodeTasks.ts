import type { NodeInfo } from '../api/types';

/** Whether a node's task counters are shown: distributed queries can run on this manager
  * (`QOD_SPLIT_ENABLED`) and on the node's pool (its split setting). Anywhere else they would
  * read 0, or a count left from before split was turned off. */
export function tasksShown(managerSplit: boolean | undefined, poolSplit: boolean | undefined): boolean {
  return managerSplit === true && poolSplit === true;
}

/** A node's average task time in ms, or null before its first task. */
export function avgTaskMs(n: Pick<NodeInfo, 'tasksRun' | 'taskTimeMs'>): number | null {
  const runs = n.tasksRun ?? 0;
  return runs > 0 ? (n.taskTimeMs ?? 0) / runs : null;
}
