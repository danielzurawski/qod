import type { RowPolicyDto, UpdateRowPolicyRequest } from '../api/types';

/** The update request for an edit of `stored`, holding only the fields the form changed
  * (a field is compared trimmed), or null when nothing changed: an update naming none of its
  * fields is refused by the server, so the caller sends nothing. */
export function rowPolicyUpdate(
  stored: RowPolicyDto,
  form: { predicate: string; name: string; roleId: string },
): UpdateRowPolicyRequest | null {
  const req: UpdateRowPolicyRequest = { id: stored.id };
  const predicate = form.predicate.trim();
  const name = form.name.trim();
  if (predicate !== stored.predicateSql.trim()) req.predicateSql = predicate;
  if (name !== stored.name.trim()) req.name = name;
  if (form.roleId !== stored.roleId) req.roleId = form.roleId;
  return req.predicateSql === undefined && req.name === undefined && req.roleId === undefined
    ? null
    : req;
}
