package ai.starlake.quack.split.engine

import scala.collection.mutable

/** An operator a test built: its id and its output columns. */
final case class Node(op: Int, cols: List[Int])

/** Builds plan facts by hand, in post-order (children first), as qod-node describes a plan:
  * pass-through operators keep their input's column ids, a projection and an aggregate make new
  * ones (`from` naming the column a bare reference copies), a get's columns name their table
  * column.
  */
final class FactsBuilder:
  private val ops  = mutable.ArrayBuffer[FactOp]()
  private val cols = mutable.ArrayBuffer[FactColumn]()

  def typeOf(col: Int): String = cols(col).typeName

  private def column(
      typeName: String,
      name: Option[String] = None,
      from: Option[Int] = None,
      source: Option[ColumnSource] = None
  ): Int =
    val id = cols.size
    cols += FactColumn(id, typeName, name, virtual = false, partial = false, from, source)
    id

  private def add(children: List[Node], estimate: Long, output: List[Int], body: OpBody): Node =
    val id = ops.size
    ops += FactOp(id, children.map(_.op), estimate, output, body)
    Node(id, output)

  /** A get of `table`'s `columns` (name, DuckDB type). */
  def get(
      table: String,
      columns: List[(String, String)],
      estimate: Long,
      catalog: String = "memory",
      kind: String = "ducklake",
      masked: List[String] = Nil,
      filters: List[GetFilter] = Nil,
      rowFiltered: Boolean = false
  ): Node =
    val id  = ops.size
    val out = columns.map((n, t) => column(t, Some(n), source = Some(ColumnSource(id, n))))
    add(
      Nil,
      estimate,
      out,
      OpBody.Get(catalog, "main", table, kind, masked, filters, columns.map(_._1), rowFiltered)
    )

  /** A comparison join on `on` (left column, right column) pairs, each compared with `op`. */
  def join(
      joinType: String,
      left: Node,
      right: Node,
      on: List[(Int, Int)],
      estimate: Long,
      op: String = "=",
      nullAware: Boolean = false
  ): Node =
    val conditions = on.map { (l, r) =>
      Condition(op, Some(FactKey.Col(l, None)), Some(FactKey.Col(r, None)), Some(typeOf(l)), Nil)
    }
    joinOn(joinType, left, right, conditions, estimate, nullAware)

  /** A comparison join on `conditions` as written (a key may be cast; `hashType` is the type of the
    * left key, as qod-node writes it).
    */
  def joinOn(
      joinType: String,
      left: Node,
      right: Node,
      conditions: List[Condition],
      estimate: Long,
      nullAware: Boolean = false
  ): Node =
    val (output, mark) = joinType match
      case "semi" | "anti"             => (left.cols, None)
      case "right_semi" | "right_anti" => (right.cols, None)
      case "mark"                      =>
        val m = column("BOOLEAN")
        (left.cols :+ m, Some(m))
      case _ => (left.cols ++ right.cols, None)
    add(List(left, right), estimate, output, OpBody.Join(joinType, conditions, mark, nullAware))

  /** An aggregate grouping on `groups` and computing `calls` (function, argument column, distinct),
    * each with an ORDER BY when `orderBy` (qod-node writes only the flag: the order's keys are not
    * among the arguments), over the grouping `sets` when given (positions in `groups`) and with one
    * `GROUPING()` call of every group when `grouping`.
    */
  def aggregate(
      child: Node,
      groups: List[Int],
      calls: List[(String, Option[Int], Boolean)],
      estimate: Long,
      orderBy: Boolean = false,
      sets: Option[List[List[Int]]] = None,
      grouping: Boolean = false
  ): Node =
    val written = calls.map { (function, arg, distinct) =>
      val t = if function.startsWith("count") then "BIGINT" else arg.map(typeOf).getOrElse("BIGINT")
      (function, arg.toList.map(FactKey.Col(_, None)), t, distinct)
    }
    aggregateOf(child, groups, written, estimate, orderBy, sets, grouping)

  /** An aggregate grouping on `groups` and computing `calls` as qod-node describes them (function,
    * arguments, result type, distinct): a constant argument is an expression over no column. With
    * `sets` (positions in `groups`) or `grouping`, as [[aggregate]].
    */
  def aggregateOf(
      child: Node,
      groups: List[Int],
      calls: List[(String, List[FactKey], String, Boolean)],
      estimate: Long,
      orderBy: Boolean = false,
      sets: Option[List[List[Int]]] = None,
      grouping: Boolean = false
  ): Node =
    // A rolled-up group is NULL in the sets that leave it out: no pass-through (plan_facts.cpp).
    val rolled = sets.exists(_.size > 1) || grouping
    val keys   = groups.map(g =>
      if rolled then GroupKey(column(typeOf(g)), FactKey.Col(g, None))
      else
        GroupKey(column(typeOf(g), from = Some(g), source = cols(g).source), FactKey.Col(g, None))
    )
    val aggs = calls.map { (function, args, t, distinct) =>
      AggregateCall(column(t), function, distinct, false, orderBy, args)
    }
    val groupingCalls =
      Option.when(grouping)(GroupingCall(column("BIGINT"), groups.indices.toList)).toList
    add(
      List(child),
      estimate,
      keys.map(_.column) ++ aggs.map(_.column) ++ groupingCalls.map(_.column),
      OpBody.Aggregate(keys, aggs, sets.getOrElse(List(groups.indices.toList)), groupingCalls)
    )

  def limit(child: Node, n: Long, offset: Option[Long] = None): Node =
    add(List(child), math.min(n, ops(child.op).estimate), child.cols, OpBody.Limit(Some(n), offset))

  /** A filter keeping `estimate` rows of its input, with its `terms` (columns of `child`); it keeps
    * its input's column ids.
    */
  def filter(child: Node, estimate: Long, terms: List[FilterTerm] = Nil): Node =
    add(List(child), estimate, child.cols, OpBody.Filter(terms))

  private def ascending(cols: List[Int]): List[FactOrder] =
    cols.map(c => FactOrder(FactKey.Col(c, None), "ASCENDING", "NULLS_LAST"))

  /** An order by `by`, ascending. */
  def order(child: Node, by: List[Int]): Node =
    add(List(child), ops(child.op).estimate, child.cols, OpBody.Order(ascending(by)))

  /** A top-n: the first `n` rows past `offset` in the order of `by`, ascending. */
  def topN(child: Node, by: List[Int], n: Long, offset: Long = 0L): Node =
    add(
      List(child),
      math.min(n, ops(child.op).estimate),
      child.cols,
      OpBody.TopN(ascending(by), n, offset)
    )

  /** A window computing, for each of `partitions`, `row_number()` partitioned by those columns: its
    * input's columns, then one BIGINT column per call.
    */
  def window(child: Node, partitions: List[List[Int]]): Node =
    val calls = partitions.map { keys =>
      WindowCall(
        column("BIGINT"),
        "WINDOW_ROW_NUMBER",
        keys.map(FactKey.Col(_, None)),
        Nil,
        false,
        false
      )
    }
    add(
      List(child),
      ops(child.op).estimate,
      child.cols ++ calls.map(_.column),
      OpBody.Window(calls)
    )

  /** A `distinct` on `on` (every column of the input, for a plain DISTINCT) or a `distinct_on`. */
  def distinct(child: Node, distinctType: String, on: List[Int], estimate: Long): Node =
    add(
      List(child),
      estimate,
      child.cols,
      OpBody.Distinct(distinctType, on.map(FactKey.Col(_, None)), Nil)
    )

  /** A reference to CTE `cteId` defined by `definition`: new columns of the definition's types,
    * each naming its definition column's source when `sourced` (qod-node writes none there, and
    * [[PlanFacts.check]] admits one).
    */
  def cteRef(cteId: Int, definition: Node, sourced: Boolean = false): Node =
    add(
      Nil,
      ops(definition.op).estimate,
      definition.cols.map(c =>
        column(typeOf(c), source = if sourced then cols(c).source else None)
      ),
      OpBody.CteRef(cteId)
    )

  /** The materialized CTE `cteId`: `definition` (built before every reference to it) and `body`. */
  def materializedCte(cteId: Int, definition: Node, body: Node): Node =
    add(
      List(definition, body),
      ops(body.op).estimate,
      body.cols,
      OpBody.MaterializedCte(cteId)
    )

  /** A projection copying `columns` of its input. */
  def projection(child: Node, columns: List[Int]): Node =
    val out = columns.map(c => column(typeOf(c), from = Some(c), source = cols(c).source))
    add(List(child), ops(child.op).estimate, out, OpBody.Projection)

  /** A projection copying `columns` of its input, then one column of `first`'s type merging `first`
    * and `second` (facts v6 `merge`: the first non-NULL of the two, as COALESCE gives a full join's
    * two keys): its last column.
    */
  def merged(child: Node, first: Int, second: Int, columns: List[Int]): Node =
    val out = columns.map(c => column(typeOf(c), from = Some(c), source = cols(c).source))
    val id  = column(typeOf(first))
    cols(id) = cols(id).copy(merge = List(first, second))
    add(List(child), ops(child.op).estimate, out :+ id, OpBody.Projection)

  /** A set operation (`union`, `except`, `intersect`) over `children`, whose outputs have the same
    * types; it makes new columns.
    */
  def setOperation(setOp: String, all: Boolean, children: List[Node], estimate: Long): Node =
    val out = children.head.cols.map(c => column(typeOf(c)))
    add(children, estimate, out, OpBody.SetOperation(setOp, all))

  /** A delim get (the reference side of a delim join), which the planner refuses. */
  def delimGet(types: List[String], estimate: Long): Node =
    add(Nil, estimate, types.map(column(_)), OpBody.DelimGet(0))

  /** A projection outputting `consumer`'s own columns (a share's compensation root): no new column.
    * `from` names, per position, the column of `child` it copies; answered with the node.
    */
  def compensation(
      child: Node,
      consumer: Node,
      from: List[Option[Int]]
  ): (Node, List[Option[Int]]) =
    add(List(child), ops(consumer.op).estimate, consumer.cols, OpBody.Projection) -> from

  /** The facts, `root` (the last operator built) their root. */
  def build(root: Node): PlanFacts =
    val facts = unchecked(root)
    PlanFacts.check(facts).foreach(problem => throw new IllegalStateException(problem))
    facts

  /** The facts, `root` their statement's root and `shares` built after it, checked. */
  def buildShared(root: Node, shares: List[Share]): PlanFacts =
    val facts = uncheckedShared(root, shares)
    PlanFacts.check(facts).foreach(problem => throw new IllegalStateException(problem))
    facts

  /** [[buildShared]] without the check. */
  def uncheckedShared(root: Node, shares: List[Share]): PlanFacts =
    unchecked(root).copy(shares = shares)

  /** The facts as built, whether or not they keep [[PlanFacts.check]]: for the planner's own
    * refusal of facts that do not.
    */
  def unchecked(root: Node): PlanFacts =
    PlanFacts(
      root.op,
      ops.toVector,
      cols.toVector,
      root.cols.map(c => SchemaColumn(s"c$c", typeOf(c))),
      root.cols,
      None,
      "",
      Nil
    )
