import { useEffect, useState } from 'react';
import { api, errorMessage } from '../api/client';
import { useAuth } from '../auth/AuthContext';
import ConnectCard from '../components/ConnectCard';
import {
  loadConnectDbs, poolAfterDbChange, quickTokenRequest, selectedPool, type ConnectDb,
} from '../connect/quickConnect';

/** Quick Connect (`/connect`): a tenant member's fastest way to start querying. One database, one
 *  of its pools, one personal access token, the setup of any tool. */
export default function QuickConnect() {
  const { tenant, role, manageableTenants, clientConfig } = useAuth();
  const admin = role?.toLowerCase() === 'admin';
  const t = tenant ?? manageableTenants[0] ?? '';
  const [dbs, setDbs] = useState<ConnectDb[] | null>(null);
  const [loadErr, setLoadErr] = useState<string | null>(null);
  const [db, setDb] = useState('');
  const [pool, setPool] = useState('');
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

  async function create() {
    setErr(null);
    setToken(null);
    setBusy(true);
    try {
      setToken((await api.createPat(quickTokenRequest(db, readOnly, new Date()))).token);
    } catch (e) {
      setErr(errorMessage(e));
    } finally {
      setBusy(false);
    }
  }

  return (
    <>
      <h2>Quick Connect</h2>
      {loadErr && <div className="login-err">{loadErr}</div>}
      {dbs == null ? <div className="loading">Loading databases...</div> : (
        <ConnectCard
          databases={dbs} db={db} pool={selectedPool(dbs, db, pool)} readOnly={readOnly}
          token={token} error={err} busy={busy}
          tenant={t} origin={window.location.origin} clientConfig={clientConfig}
          // The token is scoped to the database and its access: either change needs a new one.
          onDb={name => { setDb(name); setPool(poolAfterDbChange(dbs, name)); setToken(null); setErr(null); }}
          // The pool only picks the compute the setups point at: the token stays valid.
          onPool={setPool}
          onReadOnly={ro => { setReadOnly(ro); setToken(null); setErr(null); }}
          onCreate={() => { void create(); }}
        />
      )}
    </>
  );
}
