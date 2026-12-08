import { useState } from 'react';
import type { ClientConfigResponse, PatScope, ProfilePool } from '../api/types';
import { flightSqlUrlFor, poolChoices, setupToolsFor } from '../connect/access';
import { dbtNote } from '../connect/quickConnect';
import { setupFor } from '../connect/setups';
import { isMcp, labelOf, type ToolId } from '../connect/tools';
import CopyButton from './CopyButton';

interface Props {
  token: string;
  tenant: string;
  origin: string;
  pools: ProfilePool[];
  /** The new token's restrictions, narrowing the pool choices. */
  scope: Pick<PatScope, 'pools' | 'databases'>;
  clientConfig: Pick<ClientConfigResponse, 'flightSqlHost' | 'flightSqlPort' | 'flightSqlTls'> | null;
  who: { superuser: boolean; staff: boolean };
  /** The pool the setups use, chosen by the caller (Quick Connect): no pool select is offered. */
  pool?: string;
  /** Whether the token is read only, for the notes a tool's setup carries. */
  readOnly?: boolean;
  /** The tab selected first; Claude Code when absent. */
  initialTool?: ToolId;
}

/** One tab per tool, each a finished connection setup using the just-created token. */
export default function ConnectTabs({
  token, tenant, origin, pools, scope, clientConfig, who, pool: fixedPool, readOnly = false, initialTool,
}: Props) {
  const tools = setupToolsFor(who);
  const [selected, setSelected] = useState<ToolId>(initialTool ?? 'claude-code');
  const [poolPick, setPoolPick] = useState('');
  const [skipVerify, setSkipVerify] = useState(true);
  if (tools.length === 0) return null;

  const choices = fixedPool != null ? [fixedPool].filter(Boolean) : poolChoices(pools, scope);
  const pool = choices.includes(poolPick) ? poolPick : (choices[0] ?? '');
  const hasSql = tools.some(t => !isMcp(t));
  const tls = clientConfig?.flightSqlTls === true;
  const current = tools.includes(selected) ? selected : tools[0];
  const sql = !isMcp(current);
  const note = dbtNote(current, readOnly);
  const flightSqlUrl = clientConfig
    ? flightSqlUrlFor(clientConfig, typeof window === 'undefined' ? 'localhost' : window.location.hostname)
    : 'grpc://localhost:31338';
  const snips = sql && !pool ? [] : setupFor(current, {
    origin, flightSqlUrl, tenant, pool, token, tlsVerify: !(tls && skipVerify),
  });

  return (
    <div className="tabs connect-tabs">
      {hasSql && (fixedPool == null || tls) && (
        <div className="cred-grid">
          {fixedPool == null && <label>
            Pool
            <select value={pool} onChange={e => setPoolPick(e.target.value)} disabled={choices.length === 0}>
              {choices.map(p => <option key={p} value={p}>{p}</option>)}
            </select>
          </label>}
          {tls && (
            <label className="checkbox-label cred-check">
              <input type="checkbox" checked={skipVerify} onChange={e => setSkipVerify(e.target.checked)} />
              {' '}Skip certificate verification (self-signed server)
            </label>
          )}
        </div>
      )}
      <div className="tab-bar" role="tablist">
        {tools.map(t => (
          <button key={t} type="button" role="tab" aria-selected={t === current}
            className={t === current ? 'tab active' : 'tab'} onClick={() => setSelected(t)}>
            {labelOf(t)}
          </button>
        ))}
      </div>
      <div role="tabpanel" className="tab-body">
        {note && <div className="subtle connect-note">{note}</div>}
        {sql && !pool ? (
          <div className="subtle">No pool is available to this token.</div>
        ) : snips.map(s => (
          <div key={s.title} className="connect-snip">
            <div className="subtle">{s.title}</div>
            <div className="snip-box"><pre>{s.code}</pre><CopyButton text={s.code} label={`Copy ${s.title}`} className="snip-copy" /></div>
          </div>
        ))}
      </div>
    </div>
  );
}
