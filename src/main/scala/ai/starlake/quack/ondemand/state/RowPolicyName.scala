package ai.starlake.quack.ondemand.state

import java.util.Locale

/** A row policy's name, as PostgreSQL's `CREATE POLICY <name>`: unique per tenant and table
  * (`PolicyScope.rowPolicyKey`), compared as DuckDB binds identifiers.
  */
object RowPolicyName:
  val MaxChars = 128

  def validate(name: String): Either[String, String] =
    if name == null || name.trim.isEmpty then Left("a row policy needs a name")
    else if name.length > MaxChars then Left(s"a row policy name is at most $MaxChars characters")
    else if name.exists(_.isControl) then Left("a row policy name holds no control character")
    else Right(name)

  /** The longest role part of a generated name, in code points. */
  val MaxRolePart = 50

  /** `<role part>_<command>`, then `_2`, `_3`, ... until `taken` refuses none. The role part is the
    * role name lowercased, each control character replaced by `_`, cut to its first [[MaxRolePart]]
    * code points (never splitting a surrogate pair), so every generated name passes [[validate]].
    * `taken` is asked about whole candidate names and must compare them as
    * `PolicyScope.rowPolicyKey` does (folded with `IdentifierFold`), never exactly. Liquibase 0062
    * names stored policies following the same rule, lowercasing with Postgres' `lower()`, which
    * agrees with `Locale.ROOT` on ASCII letters.
    */
  def generated(roleName: String, command: RowPolicyCommand, taken: String => Boolean): String =
    val lowered = roleName.toLowerCase(Locale.ROOT)
    val clean   = lowered.map(c => if c.isControl then '_' else c)
    val cut     =
      if clean.codePointCount(0, clean.length) <= MaxRolePart then clean
      else clean.substring(0, clean.offsetByCodePoints(0, MaxRolePart))
    val base = s"${cut}_${command.sql.toLowerCase(Locale.ROOT)}"
    Iterator.from(1).map(i => if i == 1 then base else s"${base}_$i").find(n => !taken(n)).get
