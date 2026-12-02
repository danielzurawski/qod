package ai.starlake.quack.ondemand.rbac

import ai.starlake.quack.ondemand.state.{ControlPlaneStore, RbacRole, RoleColumnPolicy}

/** The boot report of roles holding stored policies whose names DuckDB reads as one object
  * ([[PolicyScope]]: ASCII letters folded, nothing else). Writes compared names exactly before, so
  * a create or a `CREATE OR REPLACE` naming a table in another case added a second policy where it
  * meant to replace one; the node applies them all, column policies with a deny winning and two
  * masks refused. Row policies are not reported: several named row policies of one role on one
  * table are legal, all applied (ORed), which is intended. Writes now refuse a new collision; the
  * stored ones are reported for an operator to resolve. One line per role and scope, on stderr (the
  * logger's default level is ERROR), naming the tenant, the role and the policy ids, never a
  * predicate or a mask.
  */
object PolicyScopeCollisionReport:

  /** The WARN line of every set of colliding column policies, sorted. */
  def lines(roles: List[RbacRole], columnPolicies: List[RoleColumnPolicy]): List[String] =
    val byId = roles.map(r => r.id -> r).toMap
    def line(roleId: String, ids: List[String], how: String): Option[String] =
      byId.get(roleId).map { r =>
        s"WARN: tenant '${r.tenantId}' role '${r.name}': the column policies " +
          s"${ids.mkString(", ")} " +
          s"name one column as DuckDB binds names (ASCII letters folded), so all of them apply, " +
          s"$how. Drop all but one (POST /api/role/column-policy/delete by id), or replace them " +
          "with one CREATE OR REPLACE, which keeps one."
      }
    PolicyScope
      .collisions(columnPolicies)(_.roleId, PolicyScope.of)
      .flatMap(ps =>
        line(
          ps.head.roleId,
          ps.map(_.id).sorted,
          "a deny winning over a mask and two different masks refusing every read"
        )
      )
      .sorted

  /** [[lines]] of every tenant's roles in `store`. */
  def linesOf(store: ControlPlaneStore): List[String] =
    val roles = store.listTenants().flatMap(t => store.listRoles(t.id))
    val ids   = roles.map(_.id).toSet
    lines(roles, store.listAllColumnPolicies().filter(p => ids.contains(p.roleId)))

  /** Prints [[linesOf]] `store` on stderr. */
  def report(store: ControlPlaneStore): Unit = linesOf(store).foreach(System.err.println)
