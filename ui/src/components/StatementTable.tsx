import type { StatementHistoryRowEntry } from '../api/types';
import { runPill } from '../history/runPill';

export function shortTs(iso: string): string {
  try {
    const d = new Date(iso);
    return d.toLocaleDateString() + ' ' + d.toLocaleTimeString();
  } catch { return iso; }
}

export function StmtStatusBadge({ status }: { status: string }) {
  const cls = status === 'ok' ? 'good'
    : status === 'denied' || status === 'transient' || status === 'killed' ? 'warn'
    : 'bad';
  return <span className={`badge ${cls}`}>{status}</span>;
}

/** Which identity columns a list shows: the admin list all of them, a user's own list the pool alone. */
export interface StatementColumns { user: boolean; tenant: boolean; node: boolean }

/** A list of statements, one line each: the SQL on one line with an ellipsis, the duration with a
 * pill for a distributed run. A click selects a row (the drawer opens on it), a second click on it
 * clears the selection. */
export function StatementTable({
  rows,
  columns,
  selectedId,
  onSelect,
  emptyText,
}: {
  rows: StatementHistoryRowEntry[];
  columns: StatementColumns;
  selectedId: string | null;
  onSelect: (id: string | null) => void;
  emptyText: string;
}) {
  const span = 4 + (columns.user ? 1 : 0) + (columns.tenant ? 1 : 0) + (columns.node ? 1 : 0) + 1;
  return (
    <table className="stmt-table">
      <thead>
        <tr>
          <th>Time</th>
          {columns.user && <th>User</th>}
          {columns.tenant && <th>Tenant</th>}
          <th>Pool</th>
          {columns.node && <th>Node</th>}
          <th style={{ textAlign: 'right' }}>Duration</th>
          <th>Status</th>
          <th>SQL</th>
        </tr>
      </thead>
      <tbody>
        {rows.length === 0 ? (
          <tr><td colSpan={span} className="empty">{emptyText}</td></tr>
        ) : rows.map(h => {
          const selected = selectedId === h.id;
          const pill = runPill(h);
          return (
            <tr
              key={h.id}
              className={selected ? 'selected' : undefined}
              aria-selected={selected}
              onClick={() => onSelect(selected ? null : h.id)}
              style={{ cursor: 'pointer' }}
            >
              <td className="subtle" style={{ whiteSpace: 'nowrap' }}><code title={h.ts}>{shortTs(h.ts)}</code></td>
              {columns.user && <td>{h.username}</td>}
              {columns.tenant && <td>{h.tenant}</td>}
              <td>{h.pool}</td>
              {columns.node && <td><code>{h.nodeId}</code></td>}
              <td style={{ textAlign: 'right', whiteSpace: 'nowrap' }}>
                {h.durationMs} ms
                {pill && <span className="run-pill">{pill}</span>}
              </td>
              <td><StmtStatusBadge status={h.status} /></td>
              <td className="stmt-sql"><code title={h.sql}>{h.sql.trim().replace(/\s+/g, ' ')}</code></td>
            </tr>
          );
        })}
      </tbody>
    </table>
  );
}
