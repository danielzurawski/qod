import { useEffect, useState } from 'react';
import { api, errorMessage } from '../api/client';
import type { PatEntry } from '../api/types';
import { useAuth } from '../auth/AuthContext';
import ConnectCard from '../components/ConnectCard';
import {
  createdEntry, loadConnectDbs, poolAfterDbChange, quickTokenRequest, selectedPool, selectedToken,
  tokenNameTaken, usableTokens, type ConnectDb,
} from '../connect/quickConnect';

/** Quick Connect (`/connect`): a tenant member's fastest way to start querying. One database, one
 *  of its pools, one of the caller's personal access tokens or a new one, the setup of any tool. */
export default function QuickConnect() {
  const { tenant, role, manageableTenants, clientConfig } = useAuth();
  const admin = role?.toLowerCase() === 'admin';
  const t = tenant ?? manageableTenants[0] ?? '';
  const [dbs, setDbs] = useState<ConnectDb[] | null>(null);
  const [pats, setPats] = useState<PatEntry[] | null>(null);
  const [loadErr, setLoadErr] = useState<string | null>(null);
  const [db, setDb] = useState('');
  const [pool, setPool] = useState('');
  const [tokenId, setTokenId] = useState('');
  const [name, setName] = useState('');
  const [readOnly, setReadOnly] = useState(true);
  const [token, setToken] = useState<string | null>(null);
  const [err, setErr] = useState<string | null>(null);
  const [busy, setBusy] = useState(false);

  useEffect(() => {
    let live = true;
    loadConnectDbs(admin, t, {
      adminDbs: tn => api.listTenantDbs(tn).then(r => r.tenantDbs),
      memberDbs: () => api.profileDatabases().then(r => r.databases),
      pools: () => api.profilePools().then(r => r.pools),
    }).then(list => {
      if (!live) return;
      setDbs(list);
      setDb(list[0]?.name ?? '');
      setPool(poolAfterDbChange(list, list[0]?.name ?? ''));
    }).catch(e => { if (live) { setDbs([]); setLoadErr(errorMessage(e)); } });
    return () => { live = false; };
  }, [admin, t]);

  // The caller's own tokens: the ones a tool can use are offered, and a new one's name must be none
  // of theirs. Unreadable, none is offered and the name is not checked.
  useEffect(() => {
    let live = true;
    api.listPats()
      .then(r => { if (live) setPats(r.tokens); })
      .catch(e => { if (live) { setPats([]); setLoadErr(errorMessage(e)); } });
    return () => { live = false; };
  }, []);

  async function create() {
    setErr(null);
    setToken(null);
    setBusy(true);
    try {
      const now = new Date();
      const req = quickTokenRequest(name, db, readOnly, now);
      const made = await api.createPat(req);
      setToken(made.token);
      // The new token now holds this name, and is offered the next time a token is picked.
      setName('');
      setPats(ps => [createdEntry(made, req, now), ...(ps ?? [])]);
    } catch (e) {
      setErr(errorMessage(e));
    } finally {
      setBusy(false);
    }
  }

  const loaded = dbs != null && pats != null;
  const thePool = loaded ? selectedPool(dbs, db, pool) : '';
  const tokens = loaded ? usableTokens(pats, db, thePool, new Date()) : [];

  return (
    <>
      <h2>Quick Connect</h2>
      {loadErr && <div className="login-err">{loadErr}</div>}
      {!loaded ? <div className="loading">Loading databases...</div> : (
        <ConnectCard
          databases={dbs} db={db} pool={thePool}
          tokens={tokens} tokenId={selectedToken(tokens, tokenId)}
          name={name} nameTaken={tokenNameTaken(name, pats)} readOnly={readOnly}
          token={token} error={err} busy={busy}
          tenant={t} origin={window.location.origin} clientConfig={clientConfig}
          // The new token is scoped to the database and its access: either change needs a new one.
          onDb={n => { setDb(n); setPool(poolAfterDbChange(dbs, n)); setToken(null); setErr(null); }}
          // The pool only picks the compute the setups point at: the token stays valid.
          onPool={setPool}
          // Picking a token leaves the new one: its secret, already shown, goes.
          onToken={id => { setTokenId(id); setToken(null); setErr(null); }}
          onName={setName}
          onReadOnly={ro => { setReadOnly(ro); setToken(null); setErr(null); }}
          onCreate={() => { void create(); }}
        />
      )}
    </>
  );
}
