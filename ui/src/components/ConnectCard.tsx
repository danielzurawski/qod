import { useState } from 'react';
import { Link } from 'react-router-dom';
import type { ClientConfigResponse } from '../api/types';
import { dbLabel, poolsOf, type ConnectDb } from '../connect/quickConnect';
import { profileSectionPath } from '../pages/profileSections';
import ConnectTabs from './ConnectTabs';

export interface ConnectCardProps {
  databases: ConnectDb[];
  /** The selected database and pool (one of its pools, '' when it has none). */
  db: string;
  pool: string;
  readOnly: boolean;
  /** The token just created for this database and access; null before, and once either changed. */
  token: string | null;
  /** Why the last creation failed. */
  error: string | null;
  busy: boolean;
  tenant: string;
  origin: string;
  clientConfig: Pick<ClientConfigResponse, 'flightSqlHost' | 'flightSqlPort' | 'flightSqlTls'> | null;
  onDb: (db: string) => void;
  onPool: (pool: string) => void;
  onReadOnly: (readOnly: boolean) => void;
  onCreate: () => void;
}

/** Quick Connect's card: pick a database and one of its pools, create one personal access token,
 *  copy the setup of any tool. Stateless but for the Copy feedback; `QuickConnect` holds the rest. */
export default function ConnectCard(p: ConnectCardProps) {
  const [copied, setCopied] = useState(false);
  const pools = poolsOf(p.databases, p.db);

  async function copy() {
    if (!p.token) return;
    try {
      await navigator.clipboard.writeText(p.token);
      setCopied(true);
    } catch {
      // Clipboard can be unavailable (http origin); the token stays selectable.
    }
  }

  return (
    <div className="card quick-connect">
      <div className="card-title">Connect a tool</div>
      <p className="subtle">
        Pick a database and a pool, create a personal access token, then copy the setup of your tool.
      </p>
      {p.databases.length === 0 ? (
        <div className="empty">No database is open to you yet.</div>
      ) : (
        <>
          <div className="cred-grid">
            <label>Database<select value={p.db} onChange={e => { setCopied(false); p.onDb(e.target.value); }}>
              {p.databases.map(d => <option key={d.name} value={d.name}>{dbLabel(d)}</option>)}
            </select></label>
            <label>Pool<select value={p.pool} onChange={e => p.onPool(e.target.value)} disabled={pools.length === 0}>
              {pools.map(name => <option key={name} value={name}>{name}</option>)}
            </select></label>
          </div>
          {pools.length === 0 && <div className="subtle quick-connect-row">No pool of this database is open to you.</div>}
          <fieldset className="quick-connect-access">
            <legend>Access</legend>
            <label className="checkbox-label">
              <input type="radio" name="quick-connect-access" checked={p.readOnly}
                onChange={() => { setCopied(false); p.onReadOnly(true); }} /> Read only
            </label>
            <label className="checkbox-label">
              <input type="radio" name="quick-connect-access" checked={!p.readOnly}
                onChange={() => { setCopied(false); p.onReadOnly(false); }} /> Read and write
            </label>
          </fieldset>
          <div className="cred-form-actions">
            <button type="button" disabled={p.busy || pools.length === 0} onClick={() => { setCopied(false); p.onCreate(); }}>
              {p.busy ? 'Creating...' : 'Create token'}
            </button>
          </div>
          {p.error && (
            <div className="login-err quick-connect-row">
              {p.error}
              <div className="cred-form-actions">
                <button type="button" className="secondary" disabled={p.busy} onClick={p.onCreate}>Try again</button>
              </div>
            </div>
          )}
          {p.token && (
            <div className="login-notice cred-minted quick-connect-row">
              <div>Copy your token now: it won't be shown again.</div>
              <code>{p.token}</code>
              <div className="cred-form-actions" style={{ marginTop: 0 }}>
                <button type="button" onClick={() => { void copy(); }}>{copied ? 'Copied' : 'Copy'}</button>
              </div>
              <ConnectTabs token={p.token} tenant={p.tenant} origin={p.origin}
                pools={[]} scope={{ databases: [p.db], pools: [p.pool] }} pool={p.pool}
                readOnly={p.readOnly} clientConfig={p.clientConfig}
                who={{ superuser: false, staff: false }} />
            </div>
          )}
        </>
      )}
      <p className="quick-connect-row"><Link to={profileSectionPath('tokens')}>Manage access tokens</Link></p>
    </div>
  );
}
