package ai.starlake.quack.split.engine

import ai.starlake.quack.split.*
import ai.starlake.sql.IdentifierFold

/** A column of a get: the get's operator id and the table column's name. */
final case class GetColumn(op: Int, column: String)

/** A conjunct a key range read repeats on a column of its dimension: `column op value`, or
  * `column in values`, the constants as DuckDB renders them, typed `typeName`.
  */
final case class ReadTerm(column: GetColumn, op: String, typeName: String, values: List[String])

/** One key range to read: the fact get `fact` and its key column (`factColumn`, cut as
  * `splitType`), the join `join` that keeps only the fact rows whose key the dimension key `key`
  * matches, and the dimension subtree the read repeats: its `gets`, the `equalities` its inner
  * joins hold and the `terms` its filters hold. The read answers the least and the greatest `key`
  * of the rows the subtree keeps; a fact row outside them never reaches the answer.
  */
final case class KeyAsk(
    fact: Int,
    factColumn: CatalogColumn,
    splitType: SplitType,
    join: Int,
    key: GetColumn,
    gets: List[Int],
    equalities: List[(GetColumn, GetColumn)],
    terms: List[ReadTerm]
)

/** What a key range read found: no key at all, or the least and the greatest. */
enum KeyRange:
  case NoKeys
  case Within(lo: Bound, hi: Bound)

/** The range a fact's column is kept to. */
final case class ColumnRange(column: CatalogColumn, splitType: SplitType, range: KeyRange)

/** Key ranges (design: TPC-DS speedups, phase 2): before the search, the planner reads from a small
  * filtered dimension the range of the join keys it keeps, narrows the fact's files to that range
  * and keeps only its rows in every task. An ask is made only where the plan proves that a fact row
  * outside the range never reaches the answer:
  *
  *   - the restricting join is an `inner` join (the fact on either side), a `semi` join with the
  *     fact in child 0 or a `right_semi` join with the fact in child 1, with no mark column and not
  *     null-aware, and one of its conditions is `=` (never `not_distinct`, which matches NULLs)
  *     between two plain columns of one type, each a get's column through its lineage;
  *   - the fact is a get past `smallTableBytes`, its key neither masked (the caller's statement
  *     compares masked values) nor of a type the planner does not cut, and the way up from it to
  *     the join passes only operators each of whose output rows carries one fact row's key:
  *     filters, projections, cross products, inner joins, the preserved side of a left or right
  *     join, the kept side of a semi, anti or mark join, and aggregates that roll nothing up;
  *   - the dimension is a get no row policy covers (a read as the system principal would see rows
  *     the policy hides, and its answer would change a decision the caller sees), its key not
  *     masked, at most `dimensionMaxBytes`; the subtree climbs from it through filters, projections
  *     and inner equality joins of plain unmasked columns over such gets, the bytes of its gets at
  *     most the bound; above it, up to the join, only operators that pass a subset of its key
  *     values or NULL (which `=` never matches);
  *   - the subtree holds a term the read can repeat (leaving one out only widens the range), and
  *     the fact's key cuts its files well ([[ColumnChoice]]): otherwise a range prunes no file.
  */
object KeyRanges:

  /** The most asks one read holds. */
  val MaxAsks = 8

  /** The most constants of one term a read repeats. */
  val MaxValues = 1000

  /** The types a read writes a constant as (`CAST('<text>' AS <type>)`). */
  val ReadTypes: scala.util.matching.Regex =
    """TINYINT|SMALLINT|INTEGER|BIGINT|HUGEINT|UTINYINT|USMALLINT|UINTEGER|UBIGINT|UHUGEINT|DATE|VARCHAR|DECIMAL\(\d{1,2},\d{1,2}\)""".r

  private val Ops      = Set("=", "<", "<=", ">", ">=", "in")
  private val CutKinds = Set(SplitType.Kind.Integral, SplitType.Kind.Decimal, SplitType.Kind.Date)

  /** Whether a read repeats `term`: an operator and a type it writes, text compared only by `=` and
    * `in` (an order of text would follow a collation), one constant but for `in`, at most
    * [[MaxValues]], none holding a NUL.
    */
  def readable(term: ReadTerm): Boolean =
    Ops(term.op) && ReadTypes.matches(term.typeName) &&
      (term.typeName != "VARCHAR" || term.op == "=" || term.op == "in") &&
      term.values.nonEmpty && term.values.size <= MaxValues &&
      (term.op == "in" || term.values.size == 1) &&
      term.values.forall(v => !v.contains('\u0000'))

  /** The asks of `facts`, measured as `leaves` on `nodes` nodes: none when `dimensionMaxBytes` is
    * 0; else at most [[MaxAsks]], every ask whose fact the statement's own plan reads before every
    * ask whose fact a share's cover reads (a cover runs only when the planner shares it, so its ask
    * never takes the place of one the statement's own plan needs), and among each the largest facts
    * first.
    */
  def asks(
      facts: PlanFacts,
      leaves: Leaves,
      catalog: SplitCatalogReads,
      nodes: Int,
      settings: EngineSettings
  ): List[KeyAsk] =
    if settings.dimensionMaxBytes <= 0 then Nil
    else
      val parents = parentsOf(facts)
      facts.operators.toList
        .flatMap(r =>
          sides(r).flatMap(askOf(facts, leaves, catalog, nodes, settings, parents, r, _))
        )
        .distinct
        .sortBy(a =>
          (
            !facts.inStatement(a.fact),
            -leaves.byOp(a.fact).bytes,
            a.fact,
            a.factColumn.id,
            a.key.op,
            a.key.column
          )
        )
        .take(MaxAsks)

  /** For each ask's position in `asks` that `ranges` answers, the asks of one fact column
    * intersected; by fact.
    */
  def byFact(asks: List[KeyAsk], ranges: Map[Int, KeyRange]): Map[Int, List[ColumnRange]] =
    asks.zipWithIndex
      .flatMap((ask, i) => ranges.get(i).map(ask -> _))
      .groupBy((ask, _) => (ask.fact, ask.factColumn.id))
      .toList
      .map { case ((fact, _), found) =>
        val ask = found.head._1
        fact -> ColumnRange(ask.factColumn, ask.splitType, found.map(_._2).reduce(intersect))
      }
      .groupMap(_._1)(_._2)
      .map((fact, ranges) => fact -> ranges.sortBy(_.column.id))

  /** The keeps every read of each fact carries: its ranges' bounds as the read wrote them, or no
    * row at all for a range holding no key.
    */
  def keepsOf(byFact: Map[Int, List[ColumnRange]]): Map[Int, List[KeepSpec]] =
    byFact.map { (fact, ranges) =>
      fact -> ranges.map { r =>
        r.range match
          case KeyRange.NoKeys         => KeepSpec(r.column.name, r.splitType.duckdb, None, None)
          case KeyRange.Within(lo, hi) =>
            KeepSpec(r.column.name, r.splitType.duckdb, Some(lo.text), Some(hi.text))
      }
    }

  /** The keys both ranges hold. */
  def intersect(a: KeyRange, b: KeyRange): KeyRange =
    (a, b) match
      case (KeyRange.Within(alo, ahi), KeyRange.Within(blo, bhi)) =>
        val lo = if alo.key >= blo.key then alo else blo
        val hi = if ahi.key <= bhi.key then ahi else bhi
        if lo.key > hi.key then KeyRange.NoKeys else KeyRange.Within(lo, hi)
      case _ => KeyRange.NoKeys

  /** A restricting join's sides: (the fact's slot, the fact's key column, the dimension's key
    * column) for each `=` condition of plain columns and each slot the join type keeps the fact by.
    */
  private def sides(r: FactOp): List[(Int, Int, Int)] =
    r.body match
      case OpBody.Join(joinType, conditions, None, false) =>
        val slots = joinType match
          case "inner"      => List(0, 1)
          case "semi"       => List(0)
          case "right_semi" => List(1)
          case _            => Nil
        conditions.flatMap { c =>
          (c.op, c.left, c.right) match
            case ("=", Some(FactKey.Col(l, None)), Some(FactKey.Col(rc, None))) =>
              slots.map(slot => if slot == 0 then (0, l, rc) else (1, rc, l))
            case _ => Nil
        }
      case _ => Nil

  private def askOf(
      facts: PlanFacts,
      leaves: Leaves,
      catalog: SplitCatalogReads,
      nodes: Int,
      settings: EngineSettings,
      parents: Map[Int, (Int, Int)],
      r: FactOp,
      side: (Int, Int, Int)
  ): Option[KeyAsk] =
    val (factSlot, factCol, dimCol) = side
    for
      f <- facts.column(factCol).source
      d <- facts.column(dimCol).source
      if facts.column(factCol).typeName == facts.column(dimCol).typeName
      fact <- leaves.byOp.get(f.op)
      if fact.bytes > settings.smallTableBytes && !masked(facts, f)
      column    <- fact.columns.find(c => IdentifierFold.same(c.name, f.column))
      splitType <- SplitType.of(column.ducklakeType)
      if CutKinds(splitType.kind)
      factWay <- wayUp(f.op, r.id, parents)
      if factWay._2 == factSlot && factWay._1.forall((op, slot) =>
        factStep(facts.op(op).body, slot)
      )
      dim <- leaves.byOp.get(d.op)
      if !rowFiltered(facts, d.op) && !masked(facts, d) && dim.bytes <= settings.dimensionMaxBytes
      (subtree, root) = climb(facts, leaves, settings, parents, d.op, r.id)
      dimWay <- wayUp(root, r.id, parents)
      if dimWay._2 == 1 - factSlot && dimWay._1.forall((op, _) => dimStep(facts.op(op).body))
      terms = termsOf(facts, subtree)
      if terms.nonEmpty && cutsWell(fact, column, splitType, catalog, nodes, settings)
    yield KeyAsk(
      f.op,
      column,
      splitType,
      r.id,
      GetColumn(d.op, d.column),
      subtree.toList.filter(isGet(facts, _)).sorted,
      equalitiesOf(facts, subtree),
      terms
    )

  /** Each operator's parent and the slot it fills there; an operator with no parent, or several,
    * has none.
    */
  private def parentsOf(facts: PlanFacts): Map[Int, (Int, Int)] =
    facts.operators.toList
      .flatMap(o => o.children.zipWithIndex.map((child, slot) => child -> (o.id, slot)))
      .groupMap(_._1)(_._2)
      .collect { case (child, List(parent)) => child -> parent }

  /** The way up from `from` to `to`: each operator strictly between, with the slot the way enters
    * it by, and the slot it enters `to` by; None when `to` is not above `from`. A loop, as a way is
    * as long as the plan is deep.
    */
  private def wayUp(
      from: Int,
      to: Int,
      parents: Map[Int, (Int, Int)]
  ): Option[(List[(Int, Int)], Int)] =
    var at                   = from
    var way                  = List.empty[(Int, Int)]
    var arrived: Option[Int] = None
    var lost                 = false
    while arrived.isEmpty && !lost do
      parents.get(at) match
        case Some((parent, slot)) if parent == to => arrived = Some(slot)
        case Some((parent, slot))                 =>
          way = (parent, slot) :: way
          at = parent
        case None => lost = true
    arrived.map(slot => (way.reverse, slot))

  /** Whether each output row of `body`, entered by `slot` on the fact's way, carries the key of one
    * fact row (or of a group of rows sharing it).
    */
  private def factStep(body: OpBody, slot: Int): Boolean =
    body match
      case _: OpBody.Filter | OpBody.Projection | OpBody.CrossProduct => true
      case OpBody.Join(joinType, _, _, _)                             =>
        joinType match
          case "inner"                               => true
          case "left" | "semi" | "anti" | "mark"     => slot == 0
          case "right" | "right_semi" | "right_anti" => slot == 1
          case _                                     => false
      case a: OpBody.Aggregate => !a.rolled
      case _                   => false

  /** Whether `body` passes, of the dimension's key, only values it reads or NULL. */
  private def dimStep(body: OpBody): Boolean =
    body match
      case _: OpBody.Filter | OpBody.Projection | OpBody.CrossProduct | _: OpBody.Join |
          _: OpBody.Window | _: OpBody.Order | _: OpBody.TopN | _: OpBody.Limit |
          _: OpBody.Distinct =>
        true
      case a: OpBody.Aggregate => !a.rolled
      case _                   => false

  /** The subtree a read repeats, climbing from the get `d` while the parent is below `r` and keeps
    * it within the rules; its operators and its root.
    */
  private def climb(
      facts: PlanFacts,
      leaves: Leaves,
      settings: EngineSettings,
      parents: Map[Int, (Int, Int)],
      d: Int,
      r: Int
  ): (Set[Int], Int) =
    var ops   = Set(d)
    var root  = d
    var bytes = leaves.byOp(d).bytes
    var going = true
    while going do
      parents.get(root) match
        case Some((parent, slot)) if parent != r =>
          facts.op(parent).body match
            case _: OpBody.Filter | OpBody.Projection =>
              ops += parent
              root = parent
            case j: OpBody.Join if innerEquality(facts, j) =>
              val other = below(facts, facts.op(parent).children(1 - slot))
              val more  = other.toList.flatMap(leaves.byOp.get).map(_.bytes).sum
              if other.forall(o =>
                  repeatable(facts, o)
                ) && bytes + more <= settings.dimensionMaxBytes
              then
                ops = ops ++ other + parent
                root = parent
                bytes += more
              else going = false
            case _ => going = false
        case _ => going = false
    (ops, root)

  /** Every operator at or under `top`. */
  private def below(facts: PlanFacts, top: Int): Set[Int] =
    var found   = Set.empty[Int]
    var pending = List(top)
    while pending.nonEmpty do
      val id = pending.head
      pending = pending.tail
      found += id
      pending = facts.op(id).children ++ pending
    found

  /** An operator a read may repeat: a get no row policy covers, a filter, a projection, an inner
    * equality join of plain unmasked columns.
    */
  private def repeatable(facts: PlanFacts, op: Int): Boolean =
    facts.op(op).body match
      case g: OpBody.Get                        => !g.rowFiltered
      case _: OpBody.Filter | OpBody.Projection => true
      case j: OpBody.Join                       => innerEquality(facts, j)
      case _                                    => false

  private def innerEquality(facts: PlanFacts, j: OpBody.Join): Boolean =
    j.joinType == "inner" && j.mark.isEmpty && !j.nullAware && j.conditions.nonEmpty &&
      j.conditions.forall(c => pairOf(facts, c).isDefined)

  /** A condition's two get columns, when it is `=` of plain unmasked columns of one type. */
  private def pairOf(facts: PlanFacts, c: Condition): Option[(GetColumn, GetColumn)] =
    (c.op, c.left, c.right) match
      case ("=", Some(FactKey.Col(l, None)), Some(FactKey.Col(r, None)))
          if facts.column(l).typeName == facts.column(r).typeName =>
        for
          ls <- facts.column(l).source
          rs <- facts.column(r).source
          if !masked(facts, ls) && !masked(facts, rs)
        yield (GetColumn(ls.op, ls.column), GetColumn(rs.op, rs.column))
      case _ => None

  private def equalitiesOf(facts: PlanFacts, subtree: Set[Int]): List[(GetColumn, GetColumn)] =
    subtree.toList.sorted.flatMap { op =>
      facts.op(op).body match
        case j: OpBody.Join => j.conditions.flatMap(pairOf(facts, _))
        case _              => Nil
    }

  /** The terms of the subtree a read can repeat: its gets' filters, and its filters' terms whose
    * column comes from one of its gets; none on a masked column.
    */
  private def termsOf(facts: PlanFacts, subtree: Set[Int]): List[ReadTerm] =
    val ops    = subtree.toList.sorted
    val ofGets = ops.flatMap { op =>
      facts.op(op).body match
        case g: OpBody.Get =>
          g.filters.map(f => ReadTerm(GetColumn(op, f.column), f.op, f.typeName, f.values))
        case _ => Nil
    }
    val ofFilters = ops.flatMap { op =>
      facts.op(op).body match
        case OpBody.Filter(terms) =>
          terms.flatMap { t =>
            facts.column(t.column).source.filter(s => subtree(s.op)).map { s =>
              ReadTerm(GetColumn(s.op, s.column), t.op, t.typeName, t.values)
            }
          }
        case _ => Nil
    }
    (ofGets ++ ofFilters)
      .filter(t => !masked(facts, ColumnSource(t.column.op, t.column.column)) && readable(t))
      .distinct

  /** Whether the fact's key cuts its files (after its own filters) well: else a range prunes none.
    */
  private def cutsWell(
      leaf: Leaf,
      column: CatalogColumn,
      splitType: SplitType,
      catalog: SplitCatalogReads,
      nodes: Int,
      settings: EngineSettings
  ): Boolean =
    val stats = catalog.columnStats(leaf.tableId, List(column.id), leaf.kept)
    val spans = FileSpan.of(leaf.kept, stats.getOrElse(column.id, Nil), splitType)
    ColumnChoice
      .choose(
        List(Candidate(column, splitType, spans, false, false, false)),
        Leaves.tasksFor(leaf, nodes),
        settings.maxOverlap
      )
      .isDefined

  private def masked(facts: PlanFacts, c: ColumnSource): Boolean =
    facts.op(c.op).body match
      case g: OpBody.Get => g.masked.exists(IdentifierFold.same(_, c.column))
      case _             => true

  private def rowFiltered(facts: PlanFacts, op: Int): Boolean =
    facts.op(op).body match
      case g: OpBody.Get => g.rowFiltered
      case _             => true

  private def isGet(facts: PlanFacts, op: Int): Boolean = facts.op(op).body.isInstanceOf[OpBody.Get]
