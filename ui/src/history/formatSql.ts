import { format } from 'sql-formatter';

/** A statement laid out on several lines (DuckDB dialect, 2-space indent, upper-case keywords).
 * `formatted` is false when the formatter refused it (history keeps the first 500 characters of a
 * statement, so a long one may be cut mid-token): the text is then the statement as sent. */
export function formatSql(sql: string): { text: string; formatted: boolean } {
  const trimmed = sql.trim();
  try {
    const text = format(trimmed, { language: 'duckdb', keywordCase: 'upper', tabWidth: 2 });
    return { text, formatted: text !== trimmed };
  } catch {
    return { text: trimmed, formatted: false };
  }
}
