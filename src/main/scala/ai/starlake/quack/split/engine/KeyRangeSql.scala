package ai.starlake.quack.split.engine

import ai.starlake.quack.edge.adapter.EngineCell
import ai.starlake.quack.split.{Bound, SplitType}

import java.nio.charset.StandardCharsets

/** The key range read: one statement the decider runs on the coordinator as the system principal,
  * one `SELECT` per ask joined by `UNION ALL`, each answering the ask's index, the least and the
  * greatest key as text and how many keys it counted: `SELECT i AS ask, CAST(system.main.min(k) AS
  * VARCHAR) AS lo, CAST(system.main.max(k) AS VARCHAR) AS hi, system.main.count(k) AS n FROM <gets>
  * WHERE <equalities> AND <terms>`. The aggregates are qualified because a macro a superuser
  * creates in the session's default catalog shadows an unqualified built-in, and a shadowed one
  * could answer a range that drops rows the run must keep. Every name is quoted; every constant is
  * written `CAST('<text>' AS <type>)`, its quotes doubled and its type one of
  * [[KeyRanges.ReadTypes]]. A DuckLake read names each table `AT (VERSION => N)`, the snapshot the
  * run reads, so the range holds the keys the run's tasks meet.
  */
object KeyRangeSql:

  /** How a read names a table: pinned to a snapshot under its catalog and schema, or by its bare
    * name (the differential test's in-memory tables).
    */
  enum Naming:
    case Pinned(snapshot: Long)
    case Plain

  /** The longest read the decider sends. */
  val MaxSqlBytes: Int = 64 * 1024

  val Union: String = "\nUNION ALL\n"

  /** The longest prefix of `asks` whose selects render, within [[MaxSqlBytes]], and its text; None
    * when not even the first does.
    */
  def render(facts: PlanFacts, asks: List[KeyAsk], naming: Naming): Option[(List[KeyAsk], String)] =
    val kept  = List.newBuilder[KeyAsk]
    val parts = List.newBuilder[String]
    var bytes = 0
    var going = true
    val each  = asks.zipWithIndex.iterator
    while going && each.hasNext do
      val (ask, i) = each.next()
      select(facts, ask, i, naming) match
        case Some(text) =>
          val more =
            text.getBytes(StandardCharsets.UTF_8).length + (if i == 0 then 0 else Union.length)
          if bytes + more <= MaxSqlBytes then
            kept += ask
            parts += text
            bytes += more
          else going = false
        case None => going = false
    val done = kept.result()
    Option.when(done.nonEmpty)(done -> parts.result().mkString(Union))

  /** The select of `ask` at `index`; None when one of its gets is not a get of `facts`, a column it
    * names is not of one of its gets, or a term is not [[KeyRanges.readable]].
    */
  def select(facts: PlanFacts, ask: KeyAsk, index: Int, naming: Naming): Option[String] =
    val tables = ask.gets.map(op =>
      facts.operators.lift(op).map(_.body).collect { case g: OpBody.Get => table(g, op, naming) }
    )
    val columns = ask.key :: ask.equalities.flatMap((a, b) => List(a, b)) ++ ask.terms.map(_.column)
    val ofGets  = columns.forall(c => ask.gets.contains(c.op))
    Option.when(
      ask.gets.nonEmpty && tables.forall(_.isDefined) && ofGets &&
        ask.terms.forall(KeyRanges.readable)
    ) {
      val key   = column(ask.key)
      val where =
        ask.equalities.map((a, b) => s"${column(a)} = ${column(b)}") ++ ask.terms.map(term)
      s"SELECT $index AS ask, CAST(system.main.min($key) AS VARCHAR) AS lo, " +
        s"CAST(system.main.max($key) AS VARCHAR) AS hi, " +
        s"system.main.count($key) AS n FROM ${tables.flatten.mkString(", ")} " +
        s"WHERE ${if where.isEmpty then "true" else where.mkString(" AND ")}"
    }

  /** Each answered row read by its ask's index: no keys for a count of 0, else the least and the
    * greatest when both read as keys of the fact column's type, in order. A row of another shape,
    * an index outside `asks` or one answered twice reads nothing for it.
    */
  def read(rows: List[List[EngineCell]], asks: List[KeyAsk]): Map[Int, KeyRange] =
    rows
      .collect { case row @ (EngineCell.Num(i) :: _) => i -> row }
      .groupBy(_._1)
      .toList
      .flatMap {
        case (i, List((_, row))) if i >= 0 && i < asks.size =>
          rangeOf(row, asks(i.toInt).splitType).map(i.toInt -> _)
        case _ => None
      }
      .toMap

  private def rangeOf(row: List[EngineCell], splitType: SplitType): Option[KeyRange] =
    row match
      case List(_, EngineCell.Null, EngineCell.Null, EngineCell.Num(0L)) => Some(KeyRange.NoKeys)
      case List(_, EngineCell.Text(lo), EngineCell.Text(hi), EngineCell.Num(n)) if n > 0 =>
        for
          l <- splitType.key(lo)
          h <- splitType.key(hi)
          if l <= h
        yield KeyRange.Within(Bound(l, lo), Bound(h, hi))
      case _ => None

  def ident(name: String): String = "\"" + name.replace("\"", "\"\"") + "\""

  def literal(value: String, typeName: String): String =
    s"CAST('${value.replace("'", "''")}' AS $typeName)"

  private def table(g: OpBody.Get, op: Int, naming: Naming): String =
    naming match
      case Naming.Pinned(snapshot) =>
        s"${ident(g.catalog)}.${ident(g.schema)}.${ident(g.table)} AS t$op AT (VERSION => $snapshot)"
      case Naming.Plain => s"${ident(g.table)} AS t$op"

  private def column(c: GetColumn): String = s"t${c.op}.${ident(c.column)}"

  private def term(t: ReadTerm): String =
    if t.op == "in" then
      s"${column(t.column)} IN (${t.values.map(literal(_, t.typeName)).mkString(", ")})"
    else s"${column(t.column)} ${t.op} ${literal(t.values.head, t.typeName)}"
