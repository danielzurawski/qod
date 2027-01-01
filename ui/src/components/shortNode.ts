/** A node id is long (`quack--acme--tpch--bi--3`): show its pool and index (the full id is in the
 * lane's tooltip). A node protocol before the index (`…--bi--p17--3`) is left out, so the pool
 * stays in view. */
export function shortNode(node: string): string {
  const parts = node
    .split('--')
    .filter((part, i, all) => !(all.length > 5 && i === all.length - 2 && /^p\d+$/.test(part)));
  const tail = parts.length > 2 ? '…' + parts.slice(-2).join('--') : node;
  return tail.length <= 16 ? tail : '…' + tail.slice(-15);
}
