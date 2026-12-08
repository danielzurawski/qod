import { useEffect, useMemo, useState } from 'react';
import type { StatementHistoryRowEntry } from '../api/types';
import { ApiError } from '../api/client';
import SqlHighlight from './SqlHighlight';
import { StmtStatusBadge, shortTs } from './StatementTable';
import { RunGraph, type RunSelection } from './RunGraph';
import { RunTimeline, taskFacts } from './RunTimeline';
import { formatSql } from '../history/formatSql';
import { ranDistributed } from '../history/runPill';
import {
  formatBytes,
  formatCount,
  formatMs,
  formatRange,
  parseProfile,
  type RunProfile,
  type StatementRunResponse,
} from '../history/runProfile';

type RunState =
  | { kind: 'none' }
  | { kind: 'loading' }
  | { kind: 'missing' }
  | { kind: 'withheld' }
  | { kind: 'unreadable' }
  | { kind: 'error'; message: string }
  | { kind: 'ok'; profile: RunProfile };

/** The detail of one statement, over the right of the page: who ran it and how long it took, its
 * error, its SQL as sent (laid out on several lines once "show as sent" is cleared) and, for a
 * distributed run, how it ran (the stage graph and the node timeline, linked). Esc clears a
 * selection in the diagram first, then closes; Up and Down move to the previous and next statement
 * of the list. */
export function StatementDrawer({
  row,
  fetchRun,
  onClose,
  onPrev,
  onNext,
}: {
  row: StatementHistoryRowEntry;
  fetchRun: (id: string) => Promise<StatementRunResponse>;
  onClose: () => void;
  onPrev?: () => void;
  onNext?: () => void;
}) {
  const [run, setRun] = useState<RunState>({ kind: 'none' });
  const [selection, setSelection] = useState<RunSelection>(null);
  const [asSent, setAsSent] = useState(true);
  const [copied, setCopied] = useState(false);

  useEffect(() => {
    setSelection(null);
    setCopied(false);
    if (!ranDistributed(row)) { setRun({ kind: 'none' }); return; }
    let live = true;
    setRun({ kind: 'loading' });
    fetchRun(row.id)
      .then(r => {
        if (!live) return;
        if (!r.shapeShown) setRun({ kind: 'withheld' });
        else if (r.profile == null) setRun({ kind: 'missing' });
        else {
          const p = parseProfile(r.profile);
          setRun(p ? { kind: 'ok', profile: p } : { kind: 'unreadable' });
        }
      })
      .catch(e => {
        if (!live) return;
        if (e instanceof ApiError && e.status === 404) setRun({ kind: 'missing' });
        else setRun({ kind: 'error', message: e instanceof Error ? e.message : String(e) });
      });
    return () => { live = false; };
  }, [row.id, row.runMode, fetchRun]);

  useEffect(() => {
    const onKey = (ev: KeyboardEvent) => {
      const t = ev.target as HTMLElement | null;
      if (t && (t.tagName === 'INPUT' || t.tagName === 'TEXTAREA' || t.tagName === 'SELECT')) return;
      if (ev.key === 'Escape') {
        ev.preventDefault();
        if (selection) setSelection(null);
        else onClose();
      } else if (ev.key === 'ArrowDown' && onNext) {
        ev.preventDefault();
        onNext();
      } else if (ev.key === 'ArrowUp' && onPrev) {
        ev.preventDefault();
        onPrev();
      }
    };
    window.addEventListener('keydown', onKey);
    return () => window.removeEventListener('keydown', onKey);
  }, [selection, onClose, onNext, onPrev]);

  const sql = useMemo(() => formatSql(row.sql), [row.sql]);
  const shown = sql.formatted && !asSent ? sql.text : row.sql.trim();
  const rerun = (row.runMode ?? '').endsWith('_rerun');

  const copy = () => {
    navigator.clipboard?.writeText(shown).then(() => setCopied(true), () => setCopied(false));
  };

  return (
    <aside className="stmt-drawer" aria-label="Statement detail">
      <header className="stmt-drawer-head">
        <div className="stmt-drawer-title">
          <StmtStatusBadge status={row.status} />
          <code title={row.ts}>{shortTs(row.ts)}</code>
          <span>{row.username}</span>
          <span className="muted">{row.tenant} / {row.pool}</span>
        </div>
        <button type="button" className="link-button" onClick={onClose} aria-label="Close">Close</button>
      </header>
      <dl className="stmt-drawer-facts">
        <dt>{ranDistributed(row) ? 'Coordinator' : 'Node'}</dt><dd><code>{row.nodeId}</code></dd>
        <dt>Wall</dt><dd>{formatMs(row.durationMs)}</dd>
        {row.computeMs != null && (<><dt>Compute</dt><dd>{formatMs(row.computeMs)}</dd></>)}
        {row.prepareMs != null && (<><dt>Prepare</dt><dd>{formatMs(row.prepareMs)}</dd></>)}
        {row.bytesRead != null && (<><dt>Read</dt><dd>{formatBytes(row.bytesRead)}</dd></>)}
      </dl>

      {row.error && <pre className="stmt-drawer-error">{row.error}</pre>}

      <section>
        <div className="stmt-drawer-section-head">
          <h4>SQL</h4>
          <div style={{ display: 'flex', gap: 12 }}>
            {sql.formatted && (
              <label className="subtle" style={{ display: 'flex', gap: 6, alignItems: 'center', margin: 0 }}>
                <input type="checkbox" checked={asSent} onChange={e => setAsSent(e.target.checked)} />
                show as sent
              </label>
            )}
            <button type="button" className="link-button" onClick={copy}>{copied ? 'Copied' : 'Copy'}</button>
          </div>
        </div>
        <pre className="stmt-drawer-sql"><SqlHighlight sql={shown} /></pre>
      </section>

      <section>
        <h4>How it ran</h4>
        {run.kind === 'none' && <p className="muted">Ran on one node <code>{row.nodeId}</code>.</p>}
        {run.kind === 'loading' && <p className="muted">Loading the run detail...</p>}
        {run.kind === 'missing' && <p className="muted">No run detail recorded.</p>}
        {run.kind === 'withheld' && (
          <p className="muted">Distributed, details withheld (column or row policies).</p>
        )}
        {run.kind === 'unreadable' && <p className="muted">Run detail unreadable.</p>}
        {run.kind === 'error' && <p className="login-err">{run.message}</p>}
        {run.kind === 'ok' && (
          <RunDetail
            profile={run.profile}
            rerun={rerun ? row.splitReason ?? 'other' : null}
            selection={selection}
            onSelect={setSelection}
          />
        )}
      </section>
    </aside>
  );
}

function RunDetail({
  profile,
  rerun,
  selection,
  onSelect,
}: {
  profile: RunProfile;
  rerun: string | null;
  selection: RunSelection;
  onSelect: (s: RunSelection) => void;
}) {
  const picked = selection
    ? profile.tasks.filter(t => t.stage === selection.stage && (selection.task === undefined || t.task === selection.task))
    : [];
  return (
    <>
      {rerun && <p className="run-banner">Reran on one node: {rerun}. The attempt is shown below.</p>}
      <RunGraph profile={profile} selection={selection} onSelect={onSelect} />
      {selection && (
        <div className="run-picked">
          {picked.length === 0 ? (
            <p className="muted">No task detail for stage {selection.stage}.</p>
          ) : (
            <table>
              <thead>
                <tr><th>Task</th><th>Node</th><th>Range</th><th style={{ textAlign: 'right' }}>Rows</th>
                  <th style={{ textAlign: 'right' }}>Bytes</th><th style={{ textAlign: 'right' }}>Duration</th><th>Status</th></tr>
              </thead>
              <tbody>
                {picked.map(t => (
                  <tr key={`${t.stage}-${t.task}`} title={taskFacts(t)}>
                    <td>{t.stage}.{t.task}</td>
                    <td><code>{t.node}</code></td>
                    <td><code>{formatRange(t.range)}</code></td>
                    <td style={{ textAlign: 'right' }}>{t.rows != null ? formatCount(t.rows) : ''}</td>
                    <td style={{ textAlign: 'right' }}>{t.bytes != null ? formatBytes(t.bytes) : ''}</td>
                    <td style={{ textAlign: 'right' }}>{formatMs(t.durationMs)}</td>
                    <td>{t.status}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          )}
        </div>
      )}
      <h4 style={{ marginTop: 16 }}>Timeline</h4>
      {profile.tasks.length > 0 ? (
        <RunTimeline profile={profile} selection={selection} onSelect={onSelect} />
      ) : (
        <p className="muted">
          {profile.tasksDropped
            ? `Task detail not kept: ${profile.tasksDropped} tasks did not fit the run detail's size limit.`
            : 'No task detail.'}
        </p>
      )}
    </>
  );
}
