import type {
  PatCreateRequest, PatCreateResponse, PatEntry, ProfileDatabase, ProfilePool,
} from '../api/types';
import type { ToolId } from './tools';

/** A database as the Quick Connect page reads it, from `/api/database/list` (a tenant admin) or
 *  `/api/profile/databases` (anyone else). `tableCount` is absent or null when the catalog could not
 *  be read, -1 for a node-held catalog (not counted); `branchOf` is set on a branch. */
export interface DbSource { name: string; tableCount?: number | null; branchOf?: string | null }

/** A database offered on the page, with the pools of it the caller may connect to. */
export interface ConnectDb { name: string; tableCount?: number | null; pools: string[] }

/** How long a Quick Connect token lives: the Access tokens form sets no default, so 90 days. */
export const QUICK_TOKEN_DAYS = 90;
const DAY_MS = 24 * 60 * 60 * 1000;

const tablesText = (n: number) => (n === 0 ? 'no tables yet' : n === 1 ? '1 table' : `${n} tables`);

/** `name (N tables)`, `name (1 table)`, `name (no tables yet)`, or `name` when the count is unknown. */
export function dbLabel(d: Pick<DbSource, 'name' | 'tableCount'>): string {
  return d.tableCount == null || d.tableCount < 0 ? d.name : `${d.name} (${tablesText(d.tableCount)})`;
}

/** The databases of `tenant` the page offers, branches left out, each with its pools from `pools`
 *  (the caller's own, `/api/profile/pools`) in their listed order. */
export function connectDbs(dbs: DbSource[], pools: ProfilePool[], tenant: string): ConnectDb[] {
  return dbs
    .filter(d => d.branchOf == null)
    .map(d => ({
      name: d.name,
      tableCount: d.tableCount,
      pools: pools.filter(p => p.tenant === tenant && p.tenantDb === d.name).map(p => p.pool),
    }));
}

/** Where the page reads its databases and pools. */
export interface ConnectSources {
  /** A tenant admin's database list (`/api/database/list`), which carries `tableCount`. */
  adminDbs: (tenant: string) => Promise<DbSource[]>;
  /** The member route (`/api/profile/databases`): only the databases the caller may connect to. */
  memberDbs: () => Promise<ProfileDatabase[]>;
  /** The caller's pools (`/api/profile/pools`). */
  pools: () => Promise<ProfilePool[]>;
}

/** The databases of `tenant` the page offers. A tenant user cannot read the database list, so it
 *  reads the member route. */
export async function loadConnectDbs(admin: boolean, tenant: string, src: ConnectSources): Promise<ConnectDb[]> {
  const dbs: Promise<DbSource[]> = admin
    ? src.adminDbs(tenant)
    : src.memberDbs().then(ds => ds
      .filter(d => d.tenant === tenant)
      .map(d => ({ name: d.tenantDb, tableCount: d.tableCount, branchOf: d.branchOf })));
  const [list, pools] = await Promise.all([dbs, src.pools()]);
  return connectDbs(list, pools, tenant);
}

/** The pools of database `db`. */
export function poolsOf(dbs: ConnectDb[], db: string): string[] {
  return dbs.find(d => d.name === db)?.pools ?? [];
}

/** The pool a database change selects: the new database's first pool, '' when it has none. */
export function poolAfterDbChange(dbs: ConnectDb[], db: string): string {
  return poolsOf(dbs, db)[0] ?? '';
}

/** `pool` when it is a pool of `db`, else that database's first pool ('' for none). */
export function selectedPool(dbs: ConnectDb[], db: string, pool: string): string {
  const ps = poolsOf(dbs, db);
  return ps.includes(pool) ? pool : (ps[0] ?? '');
}

/** The personal access token the page creates: named `name` (trimmed), scoped to `db`, living
 *  [[QUICK_TOKEN_DAYS]] days, read only (`verbCeiling: 'RO'`) unless writes are allowed. It never
 *  carries the creator's admin standing: a token handed to a tool queries, it does not administer
 *  the tenant (the Access tokens form is where an admin token is made on purpose). */
export function quickTokenRequest(name: string, db: string, readOnly: boolean, now: Date): PatCreateRequest {
  return {
    name: name.trim(),
    databases: [db],
    ...(readOnly ? { verbCeiling: 'RO' as const } : {}),
    dropAdmin: true,
    expiresAt: new Date(now.getTime() + QUICK_TOKEN_DAYS * DAY_MS).toISOString(),
  };
}

/** The list entry of a token just created from `req`, as `/api/auth/pat/list` would read it, so the
 *  page offers it and checks names against it without reading the list again. */
export function createdEntry(made: PatCreateResponse, req: PatCreateRequest, now: Date): PatEntry {
  return {
    id: made.id,
    name: made.name,
    createdAt: now.toISOString(),
    expiresAt: made.expiresAt ?? null,
    revoked: false,
    scope: { databases: req.databases ?? null, verbCeiling: req.verbCeiling ?? null, dropAdmin: req.dropAdmin ?? null },
  };
}

/** Whether `name` is already the name of one of the caller's tokens, trimmed and ignoring case.
 *  Every listed token counts, a revoked or expired one included: the Access tokens page lists it
 *  under that name until it is deleted. */
export function tokenNameTaken(name: string, tokens: Pick<PatEntry, 'name'>[]): boolean {
  const n = name.trim().toLowerCase();
  return n !== '' && tokens.some(t => t.name.trim().toLowerCase() === n);
}

/** The caller's tokens a tool can use on `db` through `pool`: neither revoked nor expired at `now`,
 *  and not restricted away from that database or that pool. Newest first. */
export function usableTokens(tokens: PatEntry[], db: string, pool: string, now: Date): PatEntry[] {
  const allows = (axis: string[] | null | undefined, v: string) => axis == null || axis.includes(v);
  return tokens
    .filter(t => !t.revoked && (t.expiresAt == null || new Date(t.expiresAt) > now))
    .filter(t => allows(t.scope?.databases, db) && allows(t.scope?.pools, pool))
    .sort((a, b) => Date.parse(b.createdAt) - Date.parse(a.createdAt));
}

/** Whether a token can only read (its verb ceiling is RO). */
export function tokenReadOnly(t: Pick<PatEntry, 'scope'>): boolean {
  return t.scope?.verbCeiling === 'RO';
}

/** `name (read only)` for a read-only token, else the bare name. */
export function tokenLabel(t: Pick<PatEntry, 'name' | 'scope'>): string {
  return tokenReadOnly(t) ? `${t.name} (read only)` : t.name;
}

/** `id` when it is one of `tokens`, else '' (a new token). */
export function selectedToken(tokens: Pick<PatEntry, 'id'>[], id: string): string {
  return tokens.some(t => t.id === id) ? id : '';
}

/** What an existing token's setups show in place of its secret, which was shown only once. */
export const TOKEN_PLACEHOLDER = '<YOUR_TOKEN>';

/** The note a tool's setup carries for this token: dbt cannot build models with a read-only one. */
export function dbtNote(tool: ToolId, readOnly: boolean): string | null {
  return tool === 'dbt' && readOnly
    ? 'This token is read-only: dbt models and loads need a read-and-write token.'
    : null;
}
