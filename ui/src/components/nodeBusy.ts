import type { NodeInfo } from '../api/types';

type Load = Pick<NodeInfo, 'inFlight' | 'runClaims'>;

/** Whether a node works on something: a statement of its own in flight, or a task of a
  * distributed run that claimed it. */
export function nodeBusy(n: Load): boolean {
  return n.inFlight > 0 || (n.runClaims ?? 0) > 0;
}

/** How many nodes are busy, each counted once. */
export function busyCount(nodes: Load[]): number {
  return nodes.filter(nodeBusy).length;
}
