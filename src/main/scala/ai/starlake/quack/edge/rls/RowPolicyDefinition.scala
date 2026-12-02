package ai.starlake.quack.edge.rls

import ai.starlake.quack.ondemand.state.RowPolicyCommand

/** One definition contract for row-policy writes: the interactive create and both manifest paths
  * (the full import and the RBAC-only import) validate with it before anything is written, and the
  * manifest apply stores the canonical predicate it returns.
  *
  * A catalog, schema or table left blank (after trim) matches no table (`PolicyCoverage.covers`
  * compares names; only "*" is a wildcard), so such a policy would be stored and never apply: the
  * table it was meant to filter would be read unfiltered.
  */
object RowPolicyDefinition:

  /** The scope fields of `catalog`, `schema` and `table` that are blank after trim, in that order.
    */
  def blankScopeFields(catalog: String, schema: String, table: String): List[String] =
    List("catalogName" -> catalog, "schemaName" -> schema, "tableName" -> table)
      .collect { case (name, value) if value == null || value.trim.isEmpty => name }

  /** The refusal of every policy that would govern a write, until governed writes ship. */
  val GovernedWritesRefusal: String =
    "FOR INSERT, FOR UPDATE, FOR DELETE and WITH CHECK need governed writes, which this release does not have"

  /** Right(the canonical USING predicate) or Left(the reason the definition is refused). */
  def validate(
      catalog: String,
      schema: String,
      table: String,
      command: RowPolicyCommand,
      usingSql: Option[String],
      withCheckSql: Option[String]
  ): Either[String, String] =
    val blank = blankScopeFields(catalog, schema, table)
    val using = usingSql.map(_.trim).filter(_.nonEmpty)
    if blank.nonEmpty then
      Left(
        s"${blank.mkString(", ")} must not be blank: a blank name matches no table (use '*' to match every one)"
      )
    else if (command != RowPolicyCommand.All && command != RowPolicyCommand.Select) ||
      withCheckSql.isDefined
    then Left(GovernedWritesRefusal)
    else
      using match
        case None      => Left(s"FOR ${command.sql} needs USING (...)")
        case Some(sql) =>
          RowPredicateValidator.validate(sql) match
            case RowPredicateValidator.Valid(canonical) => Right(canonical)
            case RowPredicateValidator.Invalid(reason)  => Left(s"invalid predicateSql: $reason")
