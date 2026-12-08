import { describe, expect, it } from 'vitest';
import { formatSql } from './formatSql';

describe('formatSql', () => {
  it('lays a statement out on several lines with upper-case keywords', () => {
    const out = formatSql('select a, b from t where x = 1 group by a');
    expect(out.formatted).toBe(true);
    expect(out.text.split('\n')).toEqual(['SELECT', '  a,', '  b', 'FROM', '  t', 'WHERE', '  x = 1', 'GROUP BY', '  a']);
  });

  it('falls back on the statement as sent when the formatter refuses it', () => {
    const cut = "select 'unterminated from t where";
    const out = formatSql(cut);
    expect(out).toEqual({ text: cut, formatted: false });
  });
});
