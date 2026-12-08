package ai.starlake.quack.ondemand.state

/** A row in `qodstate_role_row_policy`. Attaches one row-filter predicate on
  * `catalogName.schemaName.tableName` to a role. Catalog / schema / table accept `*` for wildcards
  * (same convention as [[RolePermission]] / [[RoleColumnPolicy]]). `predicateSql` is a boolean SQL
  * expression that may embed identity substitution tokens (`${user}`, `${tenant}`, `${tenantId}`,
  * `${groups}`, `${roles}`) filled at rewrite time. `command` says which statements the policy
  * covers (PostgreSQL's `FOR <command>`); `name` identifies it within its tenant and table. Every
  * stored policy has a non-blank name; the default serves policies built in memory by tests of the
  * enforcement paths, which never read it.
  */
final case class RoleRowPolicy(
    id: String,
    roleId: String,
    catalogName: String,
    schemaName: String,
    tableName: String,
    predicateSql: String,
    command: RowPolicyCommand = RowPolicyCommand.All,
    name: String = ""
)

object RoleRowPolicy:
  val Wildcard: String = "*"

/** A row policy as an alter read it, under its tenant's lock on row-policy names, and as it wrote
  * it: what differs is that alter's own change, whatever another writer changed before it.
  */
final case class RowPolicyAltered(before: RoleRowPolicy, after: RoleRowPolicy):

  /** The audit detail of the alter: the policy's id and name, then the old and new role (`roleName`
    * of each role id) when it moved the policy, and the old and new name when it renamed it.
    */
  def auditDetail(roleName: String => String): Map[String, String] =
    val moved =
      if before.roleId == after.roleId then Map.empty
      else Map("oldRole" -> roleName(before.roleId), "newRole" -> roleName(after.roleId))
    val renamed =
      if before.name == after.name then Map.empty
      else Map("oldName" -> before.name, "newName" -> after.name)
    Map("id" -> after.id, "name" -> after.name) ++ moved ++ renamed
