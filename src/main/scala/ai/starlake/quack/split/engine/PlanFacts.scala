package ai.starlake.quack.split.engine

import io.circe.{Decoder, DecodingFailure, HCursor, Json}

/** A get column a column comes from: the get's operator id and the table column's name. */
final case class ColumnSource(op: Int, column: String)

/** One column of the plan (plan facts v2, "columns"). */
final case class FactColumn(
    id: Int,
    typeName: String,
    name: Option[String],
    virtual: Boolean,
    partial: Boolean,
    from: Option[Int],
    source: Option[ColumnSource]
)

/** A key: one column, possibly cast (hashed and partitioned on the cast value), or any other
  * expression, opaque to the planner.
  */
enum FactKey:
  case Col(col: Int, cast: Option[String])
  case Expr(cols: List[Int], typeName: String)

/** A join condition: a comparison of two keys, or (`op` "expr") any other expression over `cols`.
  */
final case class Condition(
    op: String,
    left: Option[FactKey],
    right: Option[FactKey],
    hashType: Option[String],
    cols: List[Int]
):
  /** `=` or `IS NOT DISTINCT FROM`: rows can be partitioned on it. */
  def equality: Boolean = op == "=" || op == "not_distinct"

/** A filter a get pushed into its scan: `column op value`, or `column in values`. */
final case class GetFilter(column: String, op: String, typeName: String, values: List[String])

/** A conjunct of a filter operator: `column op value`, or `column in values`, the column an id of
  * the filter child's output and the constants as DuckDB renders them, typed `typeName` (plan facts
  * v4, "terms"). Only column-against-constant conjuncts; any other form (an OR) adds none.
  */
final case class FilterTerm(column: Int, op: String, typeName: String, values: List[String])

final case class AggregateCall(
    column: Int,
    function: String,
    distinct: Boolean,
    filter: Boolean,
    orderBy: Boolean,
    args: List[FactKey]
)

final case class GroupKey(column: Int, key: FactKey)

/** A `GROUPING()` call of a grouping-sets aggregate: its output column and the positions, in the
  * aggregate's groups, of its arguments.
  */
final case class GroupingCall(column: Int, groups: List[Int])

final case class FactOrder(key: FactKey, order: String, nulls: String)

final case class WindowCall(
    column: Int,
    function: String,
    partitions: List[FactKey],
    orders: List[FactOrder],
    distinct: Boolean,
    filter: Boolean
)

final case class SchemaColumn(name: String, typeName: String)

/** What every clock read of the statement folds from (plan facts v2, "clock"). */
final case class Clock(start: Long, timeZone: String, calendar: String)

/** An operator's own members, by type (plan facts v2, the operator table). */
enum OpBody:

  /** A get: its table, its catalog's kind, its masked columns, the filters pushed into its scan,
    * its key columns, and whether a row policy of the caller covers its table (`rowFiltered`, which
    * the facts' hash leaves out).
    */
  case Get(
      catalog: String,
      schema: String,
      table: String,
      kind: String,
      masked: List[String],
      filters: List[GetFilter],
      keys: List[String],
      rowFiltered: Boolean
  )

  /** A filter: its column-against-constant conjuncts ([[FilterTerm]]). */
  case Filter(terms: List[FilterTerm])
  case Projection

  /** An aggregate: its groups, its calls, its grouping sets (positions in `groups`; one set of
    * every group for a plain GROUP BY) and its `GROUPING()` calls.
    */
  case Aggregate(
      groups: List[GroupKey],
      aggregates: List[AggregateCall],
      sets: List[List[Int]],
      groupingCalls: List[GroupingCall]
  )
  case Join(joinType: String, conditions: List[Condition], mark: Option[Int], nullAware: Boolean)
  case DelimJoin(
      joinType: String,
      conditions: List[Condition],
      delimId: Int,
      flipped: Boolean,
      delimKeys: List[FactKey]
  )
  case DelimGet(delimId: Int)
  case AnyJoin(joinType: String, cols: List[Int])
  case CrossProduct
  case Window(windows: List[WindowCall])
  case Order(orders: List[FactOrder])
  case TopN(orders: List[FactOrder], limit: Long, offset: Long)
  case Limit(limit: Option[Long], offset: Option[Long])
  case Distinct(distinctType: String, on: List[FactKey], orders: List[FactOrder])
  case SetOperation(setOp: String, all: Boolean)
  case MaterializedCte(cteId: Int)
  case CteRef(cteId: Int)
  case EmptyResult
  case DummyScan

extension (a: OpBody.Aggregate)
  /** More than one grouping set, or a `GROUPING()` call: a set's rows hold NULL for the groups it
    * leaves out, and a coarser set's row sums every task's rows.
    */
  def rolled: Boolean = a.sets.size > 1 || a.groupingCalls.nonEmpty

/** One operator: its post-order id, its children (a join's `children(1)` is its build side),
  * DuckDB's cardinality estimate and its output columns.
  */
final case class FactOp(
    id: Int,
    children: List[Int],
    estimate: Long,
    output: List[Int],
    body: OpBody
)

/** A described statement (plan facts v2): operators and columns indexed by id, the root last. */
final case class PlanFacts(
    root: Int,
    operators: Vector[FactOp],
    columns: Vector[FactColumn],
    schema: List[SchemaColumn],
    result: List[Int],
    clock: Option[Clock],
    hash: String
):
  def op(id: Int): FactOp         = operators(id)
  def column(id: Int): FactColumn = columns(id)
  def gets: Vector[FactOp]        = operators.filter(_.body.isInstanceOf[OpBody.Get])

  /** The materialized CTE of `cteId`. */
  def cteOf(cteId: Int): Option[FactOp] =
    operators.find(_.body match
      case OpBody.MaterializedCte(id) => id == cteId
      case _                          => false)

/** The facts call's answer: one refusal code, or the facts. */
enum FactsAnswer:
  case Refused(code: String)
  case Described(facts: PlanFacts)

object PlanFacts:

  /** The plan facts version this manager reads (qod-node's kPlanFactsVersion). */
  val Version = 4

  /** How deep the facts' JSON may nest. The deepest member of the format (a window's order key that
    * is an expression: document, operators, operator, windows, window, orders, order, key, cols) is
    * 9 levels down, the deepest of the 22 TPC-H goldens 8. Past this the text is not read: circe's
    * printer and its `Json` equality recurse per level, so a document nested thousands deep would
    * overflow the stack of whatever printed or compared it.
    */
  val MaxNesting = 64

  /** How deep a plan may be: its operators (a CTE reference counting its definition below it, as
    * the planner walks it) and the lineage of its columns (each `from` one level). The deepest of
    * the 22 TPC-H plans is 21 operators deep (Q22) and 4 columns (Q2, Q7, Q9, Q13, Q20, Q22). The
    * planner's walks recurse per level: filter and projection chains at the bound plan on a 256 KiB
    * stack, a chain with an exchange at every level (join, then aggregate on a new key) needs about
    * 384 KiB, and the default 1 MiB thread stack leaves a margin of about 2.5x even then.
    */
  val MaxDepth = 128

  /** The refusal of a plan past [[MaxDepth]]: [[check]]'s answer for it, and the code the planner
    * answers. The statement stays on one node.
    */
  val TooDeep = "plan_too_deep"

  /** The most conditions one join may hold: the planner's time grows with the square of a join's
    * conditions (2,000 take 0.9 s, 4,000 take 3.8 s), so facts past it are refused before planning.
    */
  val MaxJoinConditions = 256

  /** The most UTF-8 bytes the facts' text may take: 16 MiB, the FlightSQL edge's default message
    * limit (`PROXY_MAX_INBOUND_MESSAGE_BYTES`). The text grows with the statement and the views it
    * reads; past this it is not parsed.
    */
  val MaxTextBytes: Int = 16 * 1024 * 1024

  /** The refusal of facts whose text is past [[MaxTextBytes]] or that hold a join past
    * [[MaxJoinConditions]].
    */
  val TooLarge = "facts_too_large"

  /** Whether a join of `f` holds more than [[MaxJoinConditions]] conditions. */
  def tooLarge(f: PlanFacts): Boolean =
    f.operators.exists(o => conditionsOf(o.body).sizeCompare(MaxJoinConditions) > 0)

  /** The answer in `text` (the facts call's one VARCHAR value), or why it cannot be read. Text past
    * [[MaxTextBytes]] is not parsed and reads as the refusal [[TooLarge]]; text that nests past
    * [[MaxNesting]] is not parsed either.
    */
  def read(text: String): Either[String, FactsAnswer] =
    if utf8Exceeds(text, MaxTextBytes) then Right(FactsAnswer.Refused(TooLarge))
    else if nestsTooDeep(text) then Left(s"the facts nest deeper than $MaxNesting levels")
    else io.circe.parser.parse(text).left.map(_.getMessage).flatMap(read)

  /** Whether `text` takes more than `limit` bytes in UTF-8, counted without encoding it and stopped
    * once past: a character below U+0080 takes 1 byte, below U+0800 2, a surrogate pair 4, any
    * other 3 (a lone surrogate, which no decoded UTF-8 holds, included).
    */
  private[engine] def utf8Exceeds(text: String, limit: Int): Boolean =
    if text.length > limit then true
    else if text.length.toLong * 3 <= limit then false
    else
      var bytes = 0L
      var i     = 0
      while bytes <= limit && i < text.length do
        val c = text.charAt(i)
        if c < 0x80 then bytes += 1
        else if c < 0x800 then bytes += 2
        else if Character.isHighSurrogate(c) && i + 1 < text.length &&
          Character.isLowSurrogate(text.charAt(i + 1))
        then
          bytes += 4
          i += 1
        else bytes += 3
        i += 1
      bytes > limit

  /** The answer in `json`, or why it cannot be read: a version other than [[Version]], a member
    * missing or of the wrong type, an operator type outside the closed list, or facts that break
    * the format's invariants ([[check]]). Facts past [[MaxDepth]] read as the refusal [[TooDeep]].
    */
  def read(json: Json): Either[String, FactsAnswer] =
    val c      = json.hcursor
    val answer = for
      v <- c.get[Int]("v")
      _ <- Either.cond(
        v == Version,
        (),
        DecodingFailure(s"plan facts version $v, expected $Version", c.history)
      )
      refusal <- c.get[String]("refusal")
      out     <-
        if refusal.nonEmpty then Right(FactsAnswer.Refused(refusal))
        else facts(c).map(FactsAnswer.Described(_))
    yield out
    answer.left.map(failure).flatMap {
      case d @ FactsAnswer.Described(f) =>
        check(f) match
          case Some(TooDeep) => Right(FactsAnswer.Refused(TooDeep))
          case Some(problem) => Left(problem)
          case None          => Right(d)
      case refused => Right(refused)
    }

  /** A decoding failure as its path and what was expected there, never the value found: circe's own
    * message prints that value, recursively, and the value is the node's.
    */
  private def failure(f: DecodingFailure): String =
    val what = f.reason match
      case DecodingFailure.Reason.WrongTypeExpectation(expected, _) => s"expected $expected"
      case DecodingFailure.Reason.MissingField                      => "missing required field"
      case DecodingFailure.Reason.CustomReason(message)             => message
    s"DecodingFailure at ${f.pathToRootString.getOrElse("")}: $what"

  /** Whether `text` opens more than [[MaxNesting]] arrays or objects at once, read as
    * `BoundedBody`'s scanner reads a body (its own is private and bound to its limit): strings as a
    * JSON parser reads them, so on any text a parser accepts the two agree, and a closer with
    * nothing open banks nothing. One pass, no recursion.
    */
  private[engine] def nestsTooDeep(text: String): Boolean =
    var i        = 0
    var depth    = 0
    var inString = false
    var deep     = false
    while !deep && i < text.length do
      text.charAt(i) match
        case '\\' if inString => i += 1
        case '"'              => inString = !inString
        case _ if inString    => ()
        case '[' | '{'        =>
          if depth == MaxNesting then deep = true else depth += 1
        case ']' | '}' => depth = math.max(depth - 1, 0)
        case _         => ()
      i += 1
    deep

  private def facts(c: HCursor): Decoder.Result[PlanFacts] =
    for
      root      <- c.get[Int]("root")
      operators <- c.downField("operators").as[Vector[FactOp]]
      columns   <- c.downField("columns").as[Vector[FactColumn]]
      schema    <- c.get[List[SchemaColumn]]("schema")
      result    <- c.get[List[Int]]("result")
      clock     <- c.get[Option[Clock]]("clock")
      hash      <- c.get[String]("hash")
    yield PlanFacts(root, operators, columns, schema, result, clock, hash)

  given Decoder[ColumnSource] = Decoder.forProduct2("op", "column")(ColumnSource.apply)

  given Decoder[FactColumn] = Decoder.instance { c =>
    for
      id      <- c.get[Int]("id")
      t       <- c.get[String]("type")
      name    <- c.get[Option[String]]("name")
      virtual <- c.get[Option[Boolean]]("virtual")
      partial <- c.get[Option[Boolean]]("partial")
      from    <- c.get[Option[Int]]("from")
      source  <- c.get[Option[ColumnSource]]("source")
    yield FactColumn(id, t, name, virtual.contains(true), partial.contains(true), from, source)
  }

  given Decoder[FactKey] = Decoder.instance { c =>
    c.get[Option[Boolean]]("expr").flatMap {
      case Some(true) =>
        for
          cols <- c.get[List[Int]]("cols")
          t    <- c.get[String]("type")
        yield FactKey.Expr(cols, t)
      case _ =>
        for
          col  <- c.get[Int]("col")
          cast <- c.get[Option[String]]("cast")
        yield FactKey.Col(col, cast)
    }
  }

  given Decoder[Condition] = Decoder.instance { c =>
    c.get[String]("op").flatMap {
      case "expr" => c.get[List[Int]]("cols").map(Condition("expr", None, None, None, _))
      case op     =>
        for
          left     <- c.get[FactKey]("left")
          right    <- c.get[FactKey]("right")
          hashType <- c.get[String]("hashType")
        yield Condition(op, Some(left), Some(right), Some(hashType), Nil)
    }
  }

  given Decoder[GetFilter] = Decoder.instance { c =>
    for
      column <- c.get[String]("column")
      op     <- c.get[String]("op")
      t      <- c.get[String]("type")
      values <-
        if op == "in" then c.get[List[String]]("values") else c.get[String]("value").map(List(_))
    yield GetFilter(column, op, t, values)
  }

  given Decoder[FilterTerm] = Decoder.instance { c =>
    for
      column <- c.get[Int]("col")
      op     <- c.get[String]("op")
      t      <- c.get[String]("type")
      values <-
        if op == "in" then c.get[List[String]]("values") else c.get[String]("value").map(List(_))
    yield FilterTerm(column, op, t, values)
  }

  given Decoder[AggregateCall] =
    Decoder.forProduct6("column", "function", "distinct", "filter", "orderBy", "args")(
      AggregateCall.apply
    )
  given Decoder[GroupKey]     = Decoder.forProduct2("column", "key")(GroupKey.apply)
  given Decoder[GroupingCall] = Decoder.forProduct2("column", "groups")(GroupingCall.apply)
  given Decoder[FactOrder]    = Decoder.forProduct3("key", "order", "nulls")(FactOrder.apply)
  given Decoder[WindowCall]   =
    Decoder.forProduct6("column", "function", "partitions", "orders", "distinct", "filter")(
      WindowCall.apply
    )
  given Decoder[SchemaColumn] = Decoder.forProduct2("name", "type")(SchemaColumn.apply)
  given Decoder[Clock]        = Decoder.forProduct3("start", "timeZone", "calendar")(Clock.apply)

  given Decoder[FactOp] = Decoder.instance { c =>
    for
      id       <- c.get[Int]("id")
      t        <- c.get[String]("type")
      children <- c.get[List[Int]]("children")
      estimate <- c.get[Long]("estimate")
      output   <- c.get[List[Int]]("output")
      body     <- bodyOf(t, c)
    yield FactOp(id, children, estimate, output, body)
  }

  private def bodyOf(t: String, c: HCursor): Decoder.Result[OpBody] =
    t match
      case "get" =>
        for
          catalog     <- c.get[String]("catalog")
          schema      <- c.get[String]("schema")
          table       <- c.get[String]("table")
          kind        <- c.get[String]("kind")
          masked      <- c.get[List[String]]("masked")
          filters     <- c.get[List[GetFilter]]("filters")
          keys        <- c.get[List[String]]("keys")
          rowFiltered <- c.get[Boolean]("rowFiltered")
        yield OpBody.Get(catalog, schema, table, kind, masked, filters, keys, rowFiltered)
      case "filter"     => c.get[List[FilterTerm]]("terms").map(OpBody.Filter(_))
      case "projection" => Right(OpBody.Projection)
      case "aggregate"  =>
        for
          groups        <- c.get[List[GroupKey]]("groups")
          aggregates    <- c.get[List[AggregateCall]]("aggregates")
          sets          <- c.getOrElse[List[List[Int]]]("sets")(List(groups.indices.toList))
          groupingCalls <- c.getOrElse[List[GroupingCall]]("groupingCalls")(Nil)
        yield OpBody.Aggregate(groups, aggregates, sets, groupingCalls)
      case "comparison_join" =>
        for
          joinType   <- c.get[String]("joinType")
          conditions <- c.get[List[Condition]]("conditions")
          mark       <- c.get[Option[Int]]("mark")
          nullAware  <- c.get[Option[Boolean]]("nullAware")
        yield OpBody.Join(joinType, conditions, mark, nullAware.contains(true))
      case "delim_join" =>
        for
          joinType   <- c.get[String]("joinType")
          conditions <- c.get[List[Condition]]("conditions")
          delimId    <- c.get[Int]("delimId")
          flipped    <- c.get[Boolean]("flipped")
          delimKeys  <- c.get[List[FactKey]]("delimKeys")
        yield OpBody.DelimJoin(joinType, conditions, delimId, flipped, delimKeys)
      case "delim_get" => c.get[Int]("delimId").map(OpBody.DelimGet(_))
      case "any_join"  =>
        for
          joinType <- c.get[String]("joinType")
          cols     <- c.get[List[Int]]("cols")
        yield OpBody.AnyJoin(joinType, cols)
      case "cross_product" => Right(OpBody.CrossProduct)
      case "window"        => c.get[List[WindowCall]]("windows").map(OpBody.Window(_))
      case "order"         => c.get[List[FactOrder]]("orders").map(OpBody.Order(_))
      case "top_n"         =>
        for
          orders <- c.get[List[FactOrder]]("orders")
          limit  <- c.get[Long]("limit")
          offset <- c.get[Long]("offset")
        yield OpBody.TopN(orders, limit, offset)
      case "limit" =>
        for
          limit  <- c.get[Option[Long]]("limit")
          offset <- c.get[Option[Long]]("offset")
        yield OpBody.Limit(limit, offset)
      case "distinct" =>
        for
          distinctType <- c.get[String]("distinctType")
          on           <- c.get[List[FactKey]]("on")
          orders       <- c.get[List[FactOrder]]("orders")
        yield OpBody.Distinct(distinctType, on, orders)
      case "set_operation" =>
        for
          setOp <- c.get[String]("setOp")
          all   <- c.get[Boolean]("all")
        yield OpBody.SetOperation(setOp, all)
      case "materialized_cte" => c.get[Int]("cteId").map(OpBody.MaterializedCte(_))
      case "cte_ref"          => c.get[Int]("cteId").map(OpBody.CteRef(_))
      case "empty_result"     => Right(OpBody.EmptyResult)
      case "dummy_scan"       => Right(OpBody.DummyScan)
      case other              => Left(DecodingFailure(s"unknown operator type $other", c.history))

  /** How many children an operator of each body has: exactly this many, but for a set operation,
    * which has at least two (DuckDB binds `a UNION ALL b UNION ALL c` as one with three).
    */
  private def arity(body: OpBody): Int =
    body match
      case _: OpBody.Get | _: OpBody.DelimGet | _: OpBody.CteRef | OpBody.EmptyResult |
          OpBody.DummyScan =>
        0
      case _: OpBody.Join | _: OpBody.DelimJoin | _: OpBody.AnyJoin | OpBody.CrossProduct |
          _: OpBody.SetOperation | _: OpBody.MaterializedCte =>
        2
      case _ => 1

  private def arityOk(o: FactOp): Boolean =
    o.body match
      case _: OpBody.SetOperation => o.children.size >= 2
      case body                   => o.children.size == arity(body)

  /** Every column id a body's members name. */
  private def columnsNamed(body: OpBody): List[Int] =
    def key(k: FactKey): List[Int] = k match
      case FactKey.Col(col, _)   => List(col)
      case FactKey.Expr(cols, _) => cols
    def condition(c: Condition): List[Int] =
      c.left.toList.flatMap(key) ++ c.right.toList.flatMap(key) ++ c.cols
    body match
      case OpBody.Aggregate(groups, aggregates, _, groupingCalls) =>
        groups.flatMap(g => g.column :: key(g.key)) ++
          aggregates.flatMap(a => a.column :: a.args.flatMap(key)) ++ groupingCalls.map(_.column)
      case OpBody.Join(_, conditions, mark, _)           => conditions.flatMap(condition) ++ mark
      case OpBody.DelimJoin(_, conditions, _, _, delims) =>
        conditions.flatMap(condition) ++ delims.flatMap(key)
      case OpBody.AnyJoin(_, cols) => cols
      case OpBody.Window(windows)  =>
        windows.flatMap(w =>
          w.column :: w.partitions.flatMap(key) ++ w.orders.flatMap(o => key(o.key))
        )
      case OpBody.Order(orders)        => orders.flatMap(o => key(o.key))
      case OpBody.TopN(orders, _, _)   => orders.flatMap(o => key(o.key))
      case OpBody.Distinct(_, on, ord) => on.flatMap(key) ++ ord.flatMap(o => key(o.key))
      case OpBody.Filter(terms)        => terms.map(_.column)
      case _                           => Nil

  /** The format's invariants, as the first one broken: ids equal positions, children before their
    * parent and each op but the root the child of exactly one, the root last, every column named
    * exists, a column coming from a column before it (so lineage never loops), a get column's
    * source a get, the schema as long as the result, every CTE reference naming a materialized CTE
    * whose definition has as many output columns and comes before the reference, each CTE id
    * materialized once, a join condition's left key reading its left child's output and its right
    * key its right child's (an expression condition either), a key's type the condition's hash type
    * (a cast's target, else its column's), every input of a set operation as wide as its output, an
    * aggregate's grouping sets and `GROUPING()` calls naming positions in its groups, each call's
    * column among its output, a filter's terms naming columns of its child's output. Then the
    * plan's depth: past [[MaxDepth]], [[TooDeep]].
    */
  def check(f: PlanFacts): Option[String] =
    val ops            = f.operators
    val colCount       = f.columns.size
    def colOk(id: Int) = id >= 0 && id < colCount
    val parents        = ops.flatMap(_.children).groupBy(identity).view.mapValues(_.size).toMap
    val checks: List[() => Option[String]] = List(
      () => Option.when(ops.isEmpty)("no operators"),
      () =>
        ops.zipWithIndex.collectFirst { case (o, i) if o.id != i => s"operator $i has id ${o.id}" },
      () =>
        f.columns.zipWithIndex.collectFirst {
          case (c, i) if c.id != i => s"column $i has id ${c.id}"
        },
      () => Option.when(f.root != ops.size - 1)(s"root ${f.root} is not the last operator"),
      () =>
        ops.collectFirst {
          case o if o.children.exists(c => c < 0 || c >= o.id) =>
            s"operator ${o.id} has a child after it"
        },
      () =>
        ops.collectFirst {
          case o if o.id != f.root && !parents.get(o.id).contains(1) =>
            s"operator ${o.id} is not the child of exactly one operator"
        },
      () => Option.when(parents.contains(f.root))("the root is a child"),
      () =>
        ops.collectFirst {
          case o if !arityOk(o) =>
            s"operator ${o.id} has ${o.children.size} children"
        },
      () =>
        ops.collectFirst {
          case o if !(o.output ++ columnsNamed(o.body)).forall(colOk) =>
            s"operator ${o.id} names an unknown column"
        },
      () =>
        ops.collectFirst {
          case o @ FactOp(_, List(child), _, _, OpBody.Filter(terms))
              if terms.exists(t => !ops(child).output.contains(t.column)) =>
            s"filter ${o.id} has a term on a column its child does not output"
        },
      () =>
        f.columns.collectFirst {
          case c if c.from.exists(!colOk(_)) => s"column ${c.id} comes from an unknown column"
          case c if c.from.exists(_ >= c.id) => s"column ${c.id} comes from a column not before it"
          case c if c.source.exists(s => s.op < 0 || s.op >= ops.size || !isGet(ops(s.op))) =>
            s"column ${c.id} has a source that is not a get"
        },
      () =>
        Option.when(f.result.size != f.schema.size || !f.result.forall(colOk))(
          "the result does not match the schema"
        ),
      () =>
        ops.collectFirst {
          case o @ FactOp(_, _, _, _, OpBody.CteRef(cteId))
              if cteDefinitionWidth(f, cteId) != Some(o.output.size) =>
            s"cte_ref ${o.id} does not match a materialized CTE $cteId"
        },
      () =>
        ops.collectFirst {
          case o @ FactOp(_, _, _, _, OpBody.CteRef(cteId))
              if f.cteOf(cteId).exists(cte => o.id <= cte.children.head) =>
            s"cte_ref ${o.id} comes before the definition of CTE $cteId"
        },
      () =>
        ops
          .collect { case FactOp(_, _, _, _, OpBody.MaterializedCte(cteId)) => cteId }
          .groupBy(identity)
          .collectFirst {
            case (cteId, ids) if ids.size > 1 => s"CTE $cteId is materialized twice"
          },
      () =>
        ops.collectFirst {
          case o if conditionsOf(o.body).exists(c => !conditionReadsChildren(f, o, c)) =>
            s"operator ${o.id} has a condition reading a column outside its children's output"
          case o if conditionsOf(o.body).exists(c => !keysTyped(f, c)) =>
            s"operator ${o.id} has a key whose type is not its condition's hash type"
        },
      () =>
        ops.collectFirst {
          case o @ FactOp(_, children, _, output, _: OpBody.SetOperation)
              if children.exists(c => ops(c).output.size != output.size) =>
            s"set operation ${o.id} has an input whose width is not its own"
        },
      () =>
        ops.iterator
          .collect { case FactOp(id, _, _, output, a: OpBody.Aggregate) =>
            groupingProblem(a, output).map(p => s"aggregate $id $p")
          }
          .collectFirst { case Some(p) => p },
      () => Option.when(tooDeep(f))(TooDeep)
    )
    checks.iterator.map(_()).collectFirst { case Some(p) => p }

  /** What breaks an aggregate's grouping sets or `GROUPING()` calls: no set (qod-node writes one
    * set of every group when DuckDB lists none), a position outside its groups, or a call's column
    * outside its output.
    */
  private def groupingProblem(a: OpBody.Aggregate, output: List[Int]): Option[String] =
    def inGroups(positions: List[Int]): Boolean =
      positions.forall(p => p >= 0 && p < a.groups.size)
    if a.sets.isEmpty then Some("has no grouping set")
    else if !a.sets.forall(inGroups) then Some("has a grouping set naming no group")
    else if !a.groupingCalls.forall(c => inGroups(c.groups)) then
      Some("has a GROUPING() call naming no group")
    else
      a.groupingCalls.collectFirst {
        case c if !output.contains(c.column) => s"does not output its GROUPING() column ${c.column}"
      }

  private def conditionsOf(body: OpBody): List[Condition] =
    body match
      case OpBody.Join(_, conditions, _, _)         => conditions
      case OpBody.DelimJoin(_, conditions, _, _, _) => conditions
      case _                                        => Nil

  private def keyColumns(k: FactKey): List[Int] =
    k match
      case FactKey.Col(col, _)   => List(col)
      case FactKey.Expr(cols, _) => cols

  /** A comparison's left key reads the left child's output, its right key the right child's; an
    * expression condition reads either.
    */
  private def conditionReadsChildren(f: PlanFacts, o: FactOp, c: Condition): Boolean =
    val left  = f.op(o.children(0)).output.toSet
    val right = f.op(o.children(1)).output.toSet
    if c.op == "expr" then c.cols.forall(col => left(col) || right(col))
    else
      c.left.toList.flatMap(keyColumns).forall(left) &&
      c.right.toList.flatMap(keyColumns).forall(right)

  /** Each column key of a comparison has the condition's hash type: its cast's target, or its
    * column's type when not cast ([[KeyPair.plain]] and every hash on a key rely on it).
    */
  private def keysTyped(f: PlanFacts, c: Condition): Boolean =
    c.hashType.forall { hashType =>
      (c.left.toList ++ c.right.toList).forall {
        case FactKey.Col(col, cast) => cast.getOrElse(f.column(col).typeName) == hashType
        case _: FactKey.Expr        => true
      }
    }

  /** Whether the plan is deeper than [[MaxDepth]]: one pass over the operators (children come
    * before their parent, a CTE's definition before its references) and one over the columns (each
    * comes from a column before it), so no recursion follows the plan's depth.
    */
  private def tooDeep(f: PlanFacts): Boolean =
    val definitionOf = f.operators.collect {
      case FactOp(_, children, _, _, OpBody.MaterializedCte(cteId)) => cteId -> children.head
    }.toMap
    val opDepth = new Array[Int](f.operators.size)
    f.operators.foreach { o =>
      val below = o.body match
        case OpBody.CteRef(cteId) => definitionOf.get(cteId).map(opDepth(_)).getOrElse(0)
        case _                    => o.children.map(opDepth(_)).maxOption.getOrElse(0)
      opDepth(o.id) = below + 1
    }
    val lineage = new Array[Int](f.columns.size)
    f.columns.foreach(c => lineage(c.id) = c.from.map(lineage(_)).getOrElse(0) + 1)
    opDepth.exists(_ > MaxDepth) || lineage.exists(_ > MaxDepth)

  private def isGet(o: FactOp): Boolean = o.body.isInstanceOf[OpBody.Get]

  private def cteDefinitionWidth(f: PlanFacts, cteId: Int): Option[Int] =
    f.cteOf(cteId).map(cte => f.op(cte.children.head).output.size)
