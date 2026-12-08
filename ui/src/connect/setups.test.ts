import { describe, expect, it } from 'vitest';
import { setupFor } from './setups';

const input = {
  origin: 'https://qod.example',
  flightSqlUrl: 'grpc+tls://qod.example:31338',
  tenant: 'acme',
  pool: 'default',
  token: 'qod_pat_TEST',
  tlsVerify: true,
};
describe('setupFor', () => {
  const all = (tool: Parameters<typeof setupFor>[0]) => setupFor(tool, input).map(s => s.code).join('\n');
  it('fills every value in, leaving no placeholder', () => {
    for (const tool of ['claude-code', 'claude-desktop', 'cursor', 'mcp', 'python', 'jdbc', 'dbt', 'cli'] as const) {
      const text = all(tool);
      expect(text, tool).toContain('qod_pat_TEST');
      expect(text, tool).not.toMatch(/<[a-z]+>/);
    }
  });
  it('points MCP clients at /mcp with the bearer header', () => {
    expect(all('claude-code')).toContain(
      'claude mcp add --transport http qod https://qod.example/mcp --header "Authorization: Bearer qod_pat_TEST"',
    );
    expect(all('cursor')).toContain('"url": "https://qod.example/mcp"');
    expect(all('claude-desktop')).toContain('mcp-remote');
  });
  it('connects SQL tools to the FlightSQL edge with tenant and pool', () => {
    expect(all('jdbc')).toContain(
      'jdbc:arrow-flight-sql://qod.example:31338/?useEncryption=true&token=qod_pat_TEST&tenant=acme&pool=default',
    );
    expect(all('python')).toContain('"username": "token"');
    expect(all('dbt')).toContain('username: token');
    expect(all('cli')).toContain('export QOD_TOKEN=qod_pat_TEST');
  });
  it('gives the CLI its real settings', () => {
    const cli = all('cli');
    expect(cli).toContain('export QOD_MANAGER_URL=https://qod.example');
    expect(cli).toContain('QOD_HOST=qod.example QOD_PORT=31338 QOD_TLS=true');
    expect(cli).toContain('export QOD_USER=token QOD_PASSWORD="$QOD_TOKEN"');
    expect(cli).toContain('--tenant acme --pool default');
  });
  it('follows the configured edge for TLS', () => {
    const plain = { ...input, flightSqlUrl: 'grpc://localhost:31338' };
    const text = (tool: Parameters<typeof setupFor>[0]) => setupFor(tool, plain).map(s => s.code).join('\n');
    expect(text('jdbc')).toContain('useEncryption=false');
    expect(text('dbt')).toContain('use_tls: false');
    expect(text('python')).toContain('uri="grpc://localhost:31338"');
    expect(text('cli')).toContain('QOD_TLS=false');
  });
  it('verifies the edge certificate by default', () => {
    expect(all('jdbc')).not.toContain('disableCertificateVerification');
    expect(all('python')).not.toContain('TLS_SKIP_VERIFY');
    expect(all('dbt')).not.toContain('tls_skip_verify');
    // The CLI's own default is not to verify, so it is told to.
    expect(all('cli')).toContain('QOD_TLS=true QOD_TLS_VERIFY=true');
  });
  it('skips certificate verification when the deployment says so', () => {
    const skip = { ...input, tlsVerify: false };
    const text = (tool: Parameters<typeof setupFor>[0]) => setupFor(tool, skip).map(s => s.code).join('\n');
    expect(text('jdbc')).toContain(
      'jdbc:arrow-flight-sql://qod.example:31338/?useEncryption=true&token=qod_pat_TEST&tenant=acme&pool=default&disableCertificateVerification=true',
    );
    expect(text('python')).toContain('DatabaseOptions.TLS_SKIP_VERIFY.value: "true",');
    expect(text('dbt')).toContain('      tls_skip_verify: true');
    expect(text('cli')).toContain('QOD_TLS=true QOD_TLS_VERIFY=false');
  });
  it('ends each setup with a query on the sample data', () => {
    for (const tool of ['python', 'jdbc', 'dbt', 'cli'] as const) {
      expect(all(tool), tool).toContain('nation');
    }
  });
});
