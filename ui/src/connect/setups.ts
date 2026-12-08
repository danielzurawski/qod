import type { ToolId } from './tools';

/** `tlsVerify` false: the edge's certificate is not trusted (a dev self-signed one), so each SQL
 *  setup tells its tool to skip verification. */
export interface SetupInput { origin: string; flightSqlUrl: string; tenant: string; pool: string; token: string; tlsVerify: boolean }
export interface Snip { title: string; code: string }

const SAMPLE = 'SELECT n_name FROM nation ORDER BY n_name LIMIT 5';

/** `grpc+tls://host:port` as host and port; 31338 when the port is absent. */
export function hostPort(url: string): { host: string; port: string; tls: boolean } {
  const m = /:\/\/([^:/]+)(?::(\d+))?/.exec(url);
  return { host: m?.[1] ?? 'localhost', port: m?.[2] ?? '31338', tls: url.startsWith('grpc+tls://') };
}

/** The finished setup of `tool`, every value filled in. */
export function setupFor(tool: ToolId, s: SetupInput): Snip[] {
  const mcpUrl = `${s.origin}/mcp`;
  const bearer = `Authorization: Bearer ${s.token}`;
  const { host, port, tls } = hostPort(s.flightSqlUrl);
  switch (tool) {
    case 'claude-code':
      return [{ title: 'Run in a terminal', code: `claude mcp add --transport http qod ${mcpUrl} --header "${bearer}"` }];
    case 'cursor':
    case 'mcp':
      return [{
        title: tool === 'cursor' ? 'Add to ~/.cursor/mcp.json' : 'MCP server settings',
        code: JSON.stringify({ mcpServers: { qod: { url: mcpUrl, headers: { Authorization: `Bearer ${s.token}` } } } }, null, 2),
      }];
    case 'claude-desktop':
      return [{
        title: 'Add to claude_desktop_config.json',
        code: JSON.stringify({ mcpServers: { qod: { command: 'npx', args: ['-y', 'mcp-remote', mcpUrl, '--header', bearer] } } }, null, 2),
      }];
    case 'python':
      return [
        { title: 'Install', code: 'pip install adbc-driver-flightsql pyarrow' },
        {
          title: 'Connect and query',
          code: [
            'import adbc_driver_flightsql.dbapi as flight_sql',
            'from adbc_driver_flightsql import DatabaseOptions',
            '',
            'hdr = DatabaseOptions.RPC_CALL_HEADER_PREFIX.value',
            'conn = flight_sql.connect(',
            `    uri="${tls ? 'grpc+tls' : 'grpc'}://${host}:${port}",`,
            '    db_kwargs={',
            '        "username": "token",',
            `        "password": "${s.token}",`,
            `        hdr + "tenant": "${s.tenant}",`,
            `        hdr + "pool": "${s.pool}",`,
            ...(s.tlsVerify ? [] : ['        DatabaseOptions.TLS_SKIP_VERIFY.value: "true",']),
            '    },',
            ')',
            'cur = conn.cursor()',
            `cur.execute("${SAMPLE}")`,
            'print(cur.fetchall())',
          ].join('\n'),
        },
      ];
    case 'jdbc':
      return [
        { title: 'JDBC URL', code: `jdbc:arrow-flight-sql://${host}:${port}/?useEncryption=${tls}&token=${s.token}&tenant=${s.tenant}&pool=${s.pool}${s.tlsVerify ? '' : '&disableCertificateVerification=true'}` },
        {
          title: 'In DBeaver',
          code: [
            '1. Database > New Database Connection, search "Flight", pick Arrow Flight SQL (not DuckDB)',
            '2. Connect by URL and paste the JDBC URL above (leave user and password empty)',
            `   If DBeaver asks for credentials, use user "token" and the token as the password`,
            `3. Test Connection, then run: ${SAMPLE}`,
          ].join('\n'),
        },
      ];
    case 'dbt':
      return [
        { title: 'Install', code: 'pip install dbt-qod' },
        {
          title: '~/.dbt/profiles.yml',
          code: [
            'qod:',
            '  target: dev',
            '  outputs:',
            '    dev:',
            '      type: qod',
            `      host: ${host}`,
            `      port: ${port}`,
            `      tenant: ${s.tenant}`,
            `      pool: ${s.pool}`,
            '      username: token',
            `      password: ${s.token}`,
            `      use_tls: ${tls}`,
            ...(s.tlsVerify ? [] : ['      tls_skip_verify: true']),
            '      schema: main',
          ].join('\n'),
        },
        { title: 'Check it', code: `dbt debug && dbt show --inline "${SAMPLE}"` },
      ];
    case 'cli':
      return [{
        title: 'Run in a terminal',
        code: [
          `export QOD_MANAGER_URL=${s.origin}`,
          // Always set: the CLI's own default is not to verify.
          `export QOD_HOST=${host} QOD_PORT=${port} QOD_TLS=${tls} QOD_TLS_VERIFY=${s.tlsVerify}`,
          `export QOD_TOKEN=${s.token}`,
          'export QOD_USER=token QOD_PASSWORD="$QOD_TOKEN"',
          `uvx qod sql --tenant ${s.tenant} --pool ${s.pool} "${SAMPLE}"`,
        ].join('\n'),
      }];
  }
}
