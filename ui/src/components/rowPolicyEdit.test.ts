import { describe, expect, it } from 'vitest';
import type { RowPolicyDto } from '../api/types';
import { rowPolicyUpdate } from './rowPolicyEdit';

const stored: RowPolicyDto = {
  id: 'p1', roleId: 'r1', catalogName: '*', schemaName: 's', tableName: 't',
  predicateSql: '  a = 1  ', command: 'ALL', name: 'pol',
};
const same = { predicate: '  a = 1  ', name: 'pol', roleId: 'r1' };

describe('rowPolicyUpdate', () => {
  it('sends nothing when nothing changed', () => {
    expect(rowPolicyUpdate(stored, same)).toBeNull();
  });
  it('sends only the name', () => {
    expect(rowPolicyUpdate(stored, { ...same, name: 'other' })).toEqual({ id: 'p1', name: 'other' });
  });
  it('sends only the role', () => {
    expect(rowPolicyUpdate(stored, { ...same, roleId: 'r2' })).toEqual({ id: 'p1', roleId: 'r2' });
  });
  it('does not resend a stored predicate that differs only by surrounding whitespace', () => {
    expect(rowPolicyUpdate(stored, { ...same, predicate: 'a = 1', name: 'x' })).toEqual({ id: 'p1', name: 'x' });
  });
});
