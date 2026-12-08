import { Link } from 'react-router-dom';
import type { ClientConfigResponse, PatEntry } from '../api/types';
import {
  TOKEN_PLACEHOLDER, dbLabel, poolsOf, tokenLabel, tokenReadOnly, type ConnectDb,
} from '../connect/quickConnect';
import { profileSectionPath } from '../pages/profileSections';
import ConnectTabs from './ConnectTabs';
import CopyButton from './CopyButton';

export interface ConnectCardProps {
  databases: ConnectDb[];
  /** The selected database and pool (one of its pools, '' when it has none). */
  db: string;
  pool: string;
  /** The caller's tokens a tool can use on this database and pool, offered in the Token select. */
  tokens: PatEntry[];
  /** The id of the chosen existing token (one of `tokens`), '' for a new one. */
  tokenId: string;
  /** The new token's name, as typed. */
  name: string;
  /** Whether `name` is already the name of one of the caller's tokens. */
  nameTaken: boolean;
  /** The new token's access. */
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
  onToken: (id: string) => void;
  onName: (name: string) => void;
  onReadOnly: (readOnly: boolean) => void;
  onCreate: () => void;
}

/** Quick Connect's card: pick a database and one of its pools, then one of your tokens or a new one
 *  you name, and copy the setup of any tool. Stateless: `QuickConnect` holds the state. */
export default function ConnectCard(p: ConnectCardProps) {
  const pools = poolsOf(p.databases, p.db);
  const existing = p.tokens.find(t => t.id === p.tokenId) ?? null;
  const nameMissing = p.name.trim() === '';

  return (
    <div className="card quick-connect">
      <div className="card-title">Connect a tool</div>
      <p className="subtle">
        Pick a database and a pool, use one of your access tokens or create one, then copy the setup
        of your tool.
      </p>
      {p.databases.length === 0 ? (
        <div className="empty">No database is open to you yet.</div>
      ) : (
        <>
          <div className="cred-grid">
            <label>Database<select value={p.db} onChange={e => { p.onDb(e.target.value); }}>
              {p.databases.map(d => <option key={d.name} value={d.name}>{dbLabel(d)}</option>)}
            </select></label>
            <label>Pool<select value={p.pool} onChange={e => p.onPool(e.target.value)} disabled={pools.length === 0}>
              {pools.map(name => <option key={name} value={name}>{name}</option>)}
            </select></label>
            <label>Token<select value={existing ? existing.id : ''} onChange={e => { p.onToken(e.target.value); }}
              disabled={pools.length === 0}>
              <option value="">New token</option>
              {p.tokens.map(t => <option key={t.id} value={t.id}>{tokenLabel(t)}</option>)}
            </select></label>
          </div>
          {pools.length === 0 && <div className="subtle quick-connect-row">No pool of this database is open to you.</div>}
          {existing ? (
            <div className="quick-connect-row">
              <div className="subtle">
                The secret of <strong>{existing.name}</strong> was shown only once, when it was created:
                replace <code>{TOKEN_PLACEHOLDER}</code> below with it.
              </div>
              <ConnectTabs key={existing.id} token={TOKEN_PLACEHOLDER} tenant={p.tenant} origin={p.origin}
                pools={[]} scope={{ databases: [p.db], pools: [p.pool] }} pool={p.pool}
                readOnly={tokenReadOnly(existing)} clientConfig={p.clientConfig}
                who={{ superuser: false, staff: false }} />
            </div>
          ) : (
            <>
              <div className="cred-grid quick-connect-row">
                <label className="cred-wide">Name<input type="text" value={p.name} required
                  placeholder="e.g. dbt on my laptop" aria-invalid={p.nameTaken}
                  onChange={e => { p.onName(e.target.value); }} /></label>
              </div>
              {p.nameTaken && (
                <div className="login-err quick-connect-row">
                  You already have a token named "{p.name.trim()}": pick another name.
                </div>
              )}
              <fieldset className="quick-connect-access">
                <legend>Access</legend>
                <label className="checkbox-label">
                  <input type="radio" name="quick-connect-access" checked={p.readOnly}
                    onChange={() => { p.onReadOnly(true); }} /> Read only
                </label>
                <label className="checkbox-label">
                  <input type="radio" name="quick-connect-access" checked={!p.readOnly}
                    onChange={() => { p.onReadOnly(false); }} /> Read and write
                </label>
              </fieldset>
              <div className="cred-form-actions">
                <button type="button" disabled={p.busy || pools.length === 0 || nameMissing || p.nameTaken}
                  onClick={() => { p.onCreate(); }}>
                  {p.busy ? 'Creating...' : 'Create token'}
                </button>
              </div>
              {p.error && (
                <div className="login-err quick-connect-row">
                  {p.error}
                  <div className="cred-form-actions">
                    <button type="button" className="secondary" disabled={p.busy || nameMissing || p.nameTaken}
                      onClick={p.onCreate}>Try again</button>
                  </div>
                </div>
              )}
              {p.token && (
                <div className="cred-minted quick-connect-row">
                  <div className="token-warning">Copy your token now: it won't be shown again.</div>
                  <div className="token-field"><code>{p.token}</code><CopyButton key={p.token} text={p.token} label="Copy token" /></div>
                  <ConnectTabs token={p.token} tenant={p.tenant} origin={p.origin}
                    pools={[]} scope={{ databases: [p.db], pools: [p.pool] }} pool={p.pool}
                    readOnly={p.readOnly} clientConfig={p.clientConfig}
                    who={{ superuser: false, staff: false }} />
                </div>
              )}
            </>
          )}
        </>
      )}
      <p className="quick-connect-row"><Link to={profileSectionPath('tokens')}>Manage access tokens</Link></p>
    </div>
  );
}
