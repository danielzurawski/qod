import type { StatementHistoryRowEntry } from '../api/types';

type Row = Partial<Pick<StatementHistoryRowEntry, 'runMode' | 'fragments'>>;

/** The pill the statement list shows beside a distributed run's duration: `N stages · <mode>`,
 * `reran on one node`, or `distributed` when the run's shape was withheld (a principal holding
 * column or row policies). Null for a statement that ran on one node. */
export function runPill(row: Row): string | null {
  const runMode = row.runMode ?? 'one_node';
  if (runMode === 'one_node') return null;
  if (runMode.endsWith('_rerun')) return 'reran on one node';
  const stages = row.fragments;
  if (stages == null) return 'distributed';
  return `${stages} ${stages === 1 ? 'stage' : 'stages'} · ${runMode}`;
}

/** Whether a row may have a run profile to fetch. */
export function ranDistributed(row: Row): boolean {
  return (row.runMode ?? 'one_node') !== 'one_node';
}
