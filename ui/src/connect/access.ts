import type { ClientConfigResponse, PatScope, ProfilePool } from '../api/types';
import { isMcp, TOOLS, type ToolId } from './tools';

/** The tools whose setup a viewer sees: a tenant user all of them; a superuser only the MCP ones
 *  (FlightSQL refuses a tenant-less owner's tokens, /mcp admits them); staff none. */
export function setupToolsFor(who: { superuser: boolean; staff: boolean }): ToolId[] {
  if (who.staff) return [];
  const ids = TOOLS.map(t => t.id);
  return who.superuser ? ids.filter(isMcp) : ids;
}

/** The pool names a new token may use for the SQL setups. */
export function poolChoices(pools: ProfilePool[], scope: Pick<PatScope, 'pools' | 'databases'> | null | undefined): string[] {
  if (scope?.pools != null) return scope.pools;
  const dbs = scope?.databases;
  return pools.filter(p => dbs == null || dbs.includes(p.tenantDb)).map(p => p.pool);
}

/** `grpc[+tls]://host:port` of the FlightSQL edge; an empty or wildcard host means the page's host. */
export function flightSqlUrlFor(
  cfg: Pick<ClientConfigResponse, 'flightSqlHost' | 'flightSqlPort' | 'flightSqlTls'>,
  pageHost: string,
): string {
  const host = !cfg.flightSqlHost || cfg.flightSqlHost === '0.0.0.0' ? pageHost : cfg.flightSqlHost;
  return `${cfg.flightSqlTls ? 'grpc+tls' : 'grpc'}://${host}:${cfg.flightSqlPort}`;
}
