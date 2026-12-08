package ai.starlake.quack.ondemand.rbac

import ai.starlake.quack.ondemand.state.{RoleColumnPolicy, RolePermission, RoleRowPolicy}
import ai.starlake.sql.IdentifierFold

/** When two column policies of one role cover the same objects. A row policy's key is its table
  * plus its name, whatever the role (`rowPolicyKey`). The node matches a policy's catalog, schema,
  * table (and column) names as DuckDB binds names, folding ASCII letters and nothing else
  * (`IdentifierFold`), and applies every policy that matches: row policies combined with OR, column
  * policies with a deny winning and two masks refused. So `Sales.Orders` and `sales.orders` are one
  * scope, and a role holding a policy on each has both applied; `"Clés"` and `"clÉs"` stay two. A
  * wildcard `*` is a name like any other here: it equals only another `*`.
  */
object PolicyScope:

  /** The table key, for grants and row-policy matching by table: its three names folded. */
  def rowKey(catalog: String, schema: String, table: String): List[String] =
    List(catalog, schema, table).map(IdentifierFold.fold)

  /** The scope key of a column policy: its three names and its column folded. */
  def columnKey(catalog: String, schema: String, table: String, column: String): List[String] =
    List(catalog, schema, table, column).map(IdentifierFold.fold)

  /** The scope key of a row policy: its table's three names and its own name, folded. A name is
    * unique per tenant and table, whatever the role and the command, as in PostgreSQL.
    */
  def rowPolicyKey(catalog: String, schema: String, table: String, name: String): List[String] =
    rowKey(catalog, schema, table) :+ IdentifierFold.fold(name)

  def of(p: RoleRowPolicy): List[String] =
    rowPolicyKey(p.catalogName, p.schemaName, p.tableName, p.name)

  /** The policy of `policies` named `name` on `catalog`.`schema`.`table`, compared folded. */
  def namedRow(
      policies: List[RoleRowPolicy],
      catalog: String,
      schema: String,
      table: String,
      name: String
  ): Option[RoleRowPolicy] =
    val key = rowPolicyKey(catalog, schema, table, name)
    policies.find(p => of(p) == key)

  /** The scope key of a table grant, which matches tables as a row policy does. */
  def of(p: RolePermission): List[String] = rowKey(p.catalogName, p.schemaName, p.tableName)

  def of(p: RoleColumnPolicy): List[String] =
    columnKey(p.catalogName, p.schemaName, p.tableName, p.columnName)

  /** The policies of `policies` whose scope folds to `catalog`.`schema`.`table`.`column`, the one
    * spelled exactly so first, then by id.
    */
  def matchingColumns(
      policies: List[RoleColumnPolicy],
      catalog: String,
      schema: String,
      table: String,
      column: String
  ): List[RoleColumnPolicy] =
    val key   = columnKey(catalog, schema, table, column)
    val exact = List(catalog, schema, table, column)
    policies
      .filter(p => of(p) == key)
      .sortBy(p => (List(p.catalogName, p.schemaName, p.tableName, p.columnName) != exact, p.id))

  /** Every set of two or more of `items` one role holds on one scope, each set in input order, the
    * sets ordered by their first member's position.
    */
  def collisions[A](items: List[A])(roleOf: A => String, keyOf: A => List[String]): List[List[A]] =
    val indexed = items.zipWithIndex
    indexed
      .groupBy((a, _) => (roleOf(a), keyOf(a)))
      .values
      .filter(_.size > 1)
      .toList
      .sortBy(_.head._2)
      .map(_.sortBy(_._2).map(_._1))
