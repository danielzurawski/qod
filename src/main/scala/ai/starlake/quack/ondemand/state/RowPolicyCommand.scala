package ai.starlake.quack.ondemand.state

/** Which statements a row policy covers, as PostgreSQL's `CREATE POLICY ... FOR <command>`. `All`
  * covers reads and every write; `Select` reads only. Writes (`Insert`, `Update`, `Delete`) are
  * refused at creation until governed writes ship.
  */
enum RowPolicyCommand(val sql: String):
  case All    extends RowPolicyCommand("ALL")
  case Select extends RowPolicyCommand("SELECT")
  case Insert extends RowPolicyCommand("INSERT")
  case Update extends RowPolicyCommand("UPDATE")
  case Delete extends RowPolicyCommand("DELETE")

object RowPolicyCommand:
  def parse(s: String): Option[RowPolicyCommand] =
    val u = Option(s).map(_.trim.toUpperCase(java.util.Locale.ROOT)).getOrElse("")
    values.find(_.sql == u)
