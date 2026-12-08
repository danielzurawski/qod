export type ToolId = 'claude-code' | 'claude-desktop' | 'cursor' | 'mcp' | 'python' | 'jdbc' | 'dbt' | 'cli';

export interface Tool { id: ToolId; label: string; group: 'AI assistants (MCP)' | 'SQL and code' }

export const TOOLS: Tool[] = [
  { id: 'claude-code', label: 'Claude Code', group: 'AI assistants (MCP)' },
  { id: 'claude-desktop', label: 'Claude Desktop', group: 'AI assistants (MCP)' },
  { id: 'cursor', label: 'Cursor', group: 'AI assistants (MCP)' },
  { id: 'mcp', label: 'Other MCP client', group: 'AI assistants (MCP)' },
  { id: 'python', label: 'Python / notebook', group: 'SQL and code' },
  { id: 'jdbc', label: 'DBeaver / JDBC', group: 'SQL and code' },
  { id: 'dbt', label: 'dbt', group: 'SQL and code' },
  { id: 'cli', label: 'qod CLI', group: 'SQL and code' },
];

export const isMcp = (id: ToolId): boolean => TOOLS.find(t => t.id === id)?.group === 'AI assistants (MCP)';
export const labelOf = (id: ToolId): string => TOOLS.find(t => t.id === id)?.label ?? id;
