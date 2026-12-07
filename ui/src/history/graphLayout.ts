import type { ProfileExchange, ProfileStage } from './runProfile';

/** A stage's place in the graph: its column (left to right) and its row within the column. */
export interface StageCell { id: number; col: number; row: number }

/** One arrow: an exchange from its producing stage to one of its readers. */
export interface GraphEdge { exchange: number; from: number; to: number }

export interface GraphLayout {
  cells: Map<number, StageCell>;
  columns: number[][]; // stage ids per column, top to bottom
  edges: GraphEdge[];
}

/** Passes of barycenter ordering within columns. */
const Passes = 3;

/** Columns left to right, a stage's column its longest path from a stage reading no exchange, the
 * final stage alone in the last column; within a column, stages ordered by the mean row of the
 * stages they read, over three passes, so arrows cross as little as that finds. An exchange with
 * several readers gives one edge per reader. */
export function layoutGraph(stages: ProfileStage[], exchanges: ProfileExchange[]): GraphLayout {
  const ids = stages.map(s => s.id);
  const known = new Set(ids);
  const edges: GraphEdge[] = exchanges.flatMap(e =>
    e.readers
      .filter(r => known.has(r) && known.has(e.from) && r !== e.from)
      .map(r => ({ exchange: e.id, from: e.from, to: r })),
  );
  const preds = new Map<number, number[]>(ids.map(id => [id, []]));
  for (const e of edges) preds.get(e.to)!.push(e.from);

  const col = new Map<number, number>();
  const visiting = new Set<number>();
  const colOf = (id: number): number => {
    const known = col.get(id);
    if (known !== undefined) return known;
    if (visiting.has(id)) return 0; // a cycle: no graph the planner makes, but never loop
    visiting.add(id);
    const ps = preds.get(id) ?? [];
    const c = ps.length === 0 ? 0 : 1 + Math.max(...ps.map(colOf));
    visiting.delete(id);
    col.set(id, c);
    return c;
  };
  ids.forEach(colOf);

  const final = stages.find(s => s.final)?.id;
  if (final !== undefined) {
    const others = ids.filter(id => id !== final).map(id => col.get(id)!);
    const last = others.length === 0 ? 0 : Math.max(...others) + 1;
    col.set(final, Math.max(col.get(final)!, last));
  }

  const width = Math.max(...ids.map(id => col.get(id)!)) + 1;
  const columns: number[][] = Array.from({ length: width }, () => []);
  for (const id of [...ids].sort((a, b) => a - b)) columns[col.get(id)!].push(id);

  const rowOf = new Map<number, number>();
  const index = () => columns.forEach(c => c.forEach((id, r) => rowOf.set(id, r)));
  index();
  for (let pass = 0; pass < Passes; pass++) {
    for (let c = 1; c < width; c++) {
      const bary = new Map<number, number>();
      for (const id of columns[c]) {
        const ps = preds.get(id)!;
        bary.set(id, ps.length === 0 ? rowOf.get(id)! : ps.reduce((a, p) => a + rowOf.get(p)!, 0) / ps.length);
      }
      columns[c].sort((a, b) => bary.get(a)! - bary.get(b)! || a - b);
      index();
    }
  }

  const cells = new Map<number, StageCell>(ids.map(id => [id, { id, col: col.get(id)!, row: rowOf.get(id)! }]));
  return { cells, columns, edges };
}

/** How many edge pairs cross between adjacent columns (for tests and a sanity check). */
export function crossings(layout: GraphLayout): number {
  let n = 0;
  const { edges, cells } = layout;
  for (let i = 0; i < edges.length; i++) {
    for (let j = i + 1; j < edges.length; j++) {
      const a = edges[i];
      const b = edges[j];
      const af = cells.get(a.from)!, at = cells.get(a.to)!, bf = cells.get(b.from)!, bt = cells.get(b.to)!;
      if (af.col !== bf.col || at.col !== bt.col) continue;
      if ((af.row - bf.row) * (at.row - bt.row) < 0) n++;
    }
  }
  return n;
}
