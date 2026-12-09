package ai.starlake.quack.split.engine

import ai.starlake.quack.split.*
import ai.starlake.sql.IdentifierFold

/** A get measured at the snapshot: its table, columns, the files its filters leave, the bytes of
  * its rows inlined in the catalog, the bytes it reads (the files left and the inlined rows), and
  * its table's partition columns (by id) and sort expressions, read once with the rest so that
  * finding its cuts again ([[Leaves.narrowed]]) reads no catalog row twice.
  */
final case class Leaf(
    op: Int,
    tableId: Long,
    columns: List[CatalogColumn],
    kept: List[DataFileInfo],
    inlinedBytes: Long,
    bytes: Long,
    partitionColumns: List[Long],
    sortExpressions: List[String]
)

/** One way to cut a get by range: the cut column, its type, the bounds (shared by every get of the
  * family), the bytes each range reads and the column of the get's output holding the cut value
  * (None when the get does not output it).
  */
final case class LeafCut(
    family: Int,
    column: CatalogColumn,
    splitType: SplitType,
    bounds: Vector[Bound],
    rangeBytes: Vector[Long],
    outputColumn: Option[Int]
):
  def tasks: Int = bounds.size + 1

  /** The cut as the stage graph spells it. */
  def spec: CutSpec =
    CutSpec(
      column.name,
      splitType.duckdb,
      Cutting.ranges(bounds).map(r => RangeSpec(r.lo.map(_.text), r.hi.map(_.text), r.nulls))
    )

/** Every get measured, and the cuts each may be read by. */
final case class Leaves(byOp: Map[Int, Leaf], cuts: Map[Int, List[LeafCut]]):
  def bytesRead: Long = byOp.values.map(_.bytes).sum

  /** The bytes of the gets the statement's own plan reads: a share's cover is a way to run the
    * statement, not part of what one node reads.
    */
  def statementBytes(facts: PlanFacts): Long =
    byOp.collect { case (op, leaf) if facts.inStatement(op) => leaf.bytes }.sum

object Leaves:

  /** Measures every get of `facts` (each must be a DuckLake table of the catalog `catalogAlias`
    * names, else `unknown_size`; gets in several catalogs are `multi_catalog`) and finds its cuts
    * for `nodes` nodes: the co-cut families first (one set of bounds for every get whose column an
    * equality join pairs with another's, cut from the family's largest get), then each get's own
    * best cut, as plan B chooses it. A failure of the catalog is not one of those answers: it
    * throws, for the caller to map.
    */
  def measure(
      facts: PlanFacts,
      catalog: SplitCatalogReads,
      catalogAlias: String,
      snapshot: Long,
      nodes: Int,
      settings: EngineSettings
  ): Either[String, Leaves] =
    val gets = facts.gets.toList.map(o => o.id -> getOf(o))
    if gets.isEmpty || gets.exists(_._2.kind != "ducklake") then Left("unknown_size")
    else if gets.map(g => IdentifierFold.fold(g._2.catalog)).distinct.size > 1 then
      Left("multi_catalog")
    else if gets.exists(g => !IdentifierFold.same(g._2.catalog, catalogAlias)) then
      Left("unknown_size")
    else
      gets
        .foldLeft(Right(Nil): Either[String, List[Leaf]]) { case (acc, (op, get)) =>
          acc.flatMap { done =>
            catalog
              .tableId(get.schema, get.table, snapshot)
              .map(id => measureOne(op, get, id, catalog, snapshot))
              .toRight("unknown_size")
              .map(_ :: done)
          }
        }
        .map { measured =>
          val byOp = measured.map(l => l.op -> l).toMap
          Leaves(byOp, cutsOf(facts, byOp, catalog, nodes, settings))
        }

  /** `leaves` with each fact of `byFact` kept to its key ranges: no file at all when one range
    * holds no key, else the files whose statistics may hold a key in every range (a file with no
    * statistics on a range's column stays, as do the rows inlined in the catalog); every cut found
    * again over the files left, from each table's partition columns and sort expressions as
    * [[measure]] read them, so only the narrowed facts' column statistics are read. With no range,
    * `leaves` itself.
    */
  def narrowed(
      facts: PlanFacts,
      leaves: Leaves,
      byFact: Map[Int, List[ColumnRange]],
      catalog: SplitCatalogReads,
      nodes: Int,
      settings: EngineSettings
  ): Leaves =
    if byFact.isEmpty then leaves
    else
      val byOp =
        leaves.byOp.map((op, leaf) => op -> byFact.get(op).fold(leaf)(narrow(leaf, _, catalog)))
      Leaves(byOp, cutsOf(facts, byOp, catalog, nodes, settings))

  private def narrow(leaf: Leaf, ranges: List[ColumnRange], catalog: SplitCatalogReads): Leaf =
    if ranges.exists(_.range == KeyRange.NoKeys) then
      leaf.copy(kept = Nil, inlinedBytes = 0L, bytes = 0L)
    else
      val within = ranges.collect { case ColumnRange(column, splitType, KeyRange.Within(lo, hi)) =>
        (column, splitType, lo, hi)
      }
      val stats   = catalog.columnStats(leaf.tableId, within.map(_._1.id), leaf.kept)
      val filters = within.flatMap { (column, splitType, lo, hi) =>
        val spans =
          FileSpan
            .of(leaf.kept, stats.getOrElse(column.id, Nil), splitType)
            .map(s => s.fileId -> s)
            .toMap
        List(spans -> KeyFilter(">=", List(lo.key)), spans -> KeyFilter("<=", List(hi.key)))
      }
      val kept = Pruning.prune(leaf.kept, filters)
      leaf.copy(kept = kept, bytes = kept.map(_.sizeBytes).sum + leaf.inlinedBytes)

  /** The most tasks a cut of `leaf` may have on `nodes` nodes: no more than its files, nor than a
    * stage may hold.
    */
  def tasksFor(leaf: Leaf, nodes: Int): Int = List(nodes, leaf.kept.size, StageGraph.MaxTasks).min

  private def getOf(o: FactOp): OpBody.Get = o.body.asInstanceOf[OpBody.Get]

  private def measureOne(
      op: Int,
      get: OpBody.Get,
      tableId: Long,
      catalog: SplitCatalogReads,
      snapshot: Long
  ): Leaf =
    val columns = catalog.columns(tableId, snapshot)
    val files   = catalog.files(tableId, snapshot)
    val keyed   = get.filters.flatMap { filter =>
      for
        column    <- columns.find(c => IdentifierFold.same(c.name, filter.column))
        splitType <- SplitType.of(column.ducklakeType)
        key       <- Pruning.keyed(
          TableFilter(filter.column, filter.op, filter.typeName, filter.values),
          splitType
        )
      yield (column, splitType, key)
    }
    val stats   = catalog.columnStats(tableId, keyed.map(_._1.id), files)
    val filters = keyed.map { (column, splitType, key) =>
      val spans = FileSpan.of(files, stats.getOrElse(column.id, Nil), splitType)
      (spans.map(s => s.fileId -> s).toMap, key)
    }
    val kept    = Pruning.prune(files, filters)
    val inlined = Pruning.inlinedBytes(files, catalog.tableStats(tableId), columns.size)
    Leaf(
      op,
      tableId,
      columns,
      kept,
      inlined,
      kept.map(_.sizeBytes).sum + inlined,
      catalog.partitionColumns(tableId, snapshot),
      catalog.sortExpressions(tableId, snapshot)
    )

  /** A get's column, by the name the facts give it. */
  private final case class Member(op: Int, name: String)

  private def cutsOf(
      facts: PlanFacts,
      leaves: Map[Int, Leaf],
      catalog: SplitCatalogReads,
      nodes: Int,
      settings: EngineSettings
  ): Map[Int, List[LeafCut]] =
    val families      = familiesOf(facts)
    var nextFamily    = 0
    def family(): Int =
      nextFamily += 1
      nextFamily - 1
    // A cut column of a get: the catalog column, its split type and its files seen through it,
    // never a masked column, only a type the planner can cut on.
    def through(member: Member): Option[(CatalogColumn, SplitType, List[FileSpan])] =
      val leaf = leaves(member.op)
      val get  = getOf(facts.op(member.op))
      for
        column <- leaf.columns.find(c => IdentifierFold.same(c.name, member.name))
        if !get.masked.exists(IdentifierFold.same(_, column.name))
        splitType <- SplitType.of(column.ducklakeType)
      yield
        val stats = catalog.columnStats(leaf.tableId, List(column.id), leaf.kept)
        (column, splitType, FileSpan.of(leaf.kept, stats.getOrElse(column.id, Nil), splitType))
    def outputOf(op: Int, name: String): Option[Int] =
      facts.op(op).output.find { c =>
        val col = facts.column(c)
        !col.virtual && !col.partial && col.name.exists(IdentifierFold.same(_, name))
      }
    def cutOf(
        f: Int,
        member: Member,
        column: CatalogColumn,
        splitType: SplitType,
        spans: List[FileSpan],
        bounds: Vector[Bound]
    ): LeafCut =
      val leaf = leaves(member.op)
      LeafCut(
        f,
        column,
        splitType,
        bounds,
        Cutting.ranges(bounds).map(r => Cutting.bytesIn(spans, r) + leaf.inlinedBytes),
        outputOf(member.op, column.name)
      )
    val familyCuts = families.flatMap { members =>
      val measured = members.flatMap(m => through(m).map(m -> _))
      val types    = measured.map(_._2._2.duckdb).distinct
      if measured.size < 2 || types.size != 1 then Nil
      else
        val (anchor, (column, splitType, spans)) = measured.maxBy(m => leaves(m._1.op).bytes)
        val candidate = Candidate(column, splitType, spans, false, false, false)
        ColumnChoice.choose(
          List(candidate),
          tasksFor(leaves(anchor.op), nodes),
          settings.maxOverlap
        ) match
          case None      => Nil
          case Some(cut) =>
            val f = family()
            measured.collect {
              case (m, (c, t, s))
                  if Cutting.cutsWell(
                    Cutting.score(s, cut.bounds),
                    cut.fragments,
                    settings.maxOverlap
                  ) =>
                m.op -> cutOf(f, m, c, t, s, cut.bounds)
            }
    }
    val ownCuts = leaves.values.toList.flatMap { leaf =>
      val get                                             = getOf(facts.op(leaf.op))
      val partitions                                      = leaf.partitionColumns.toSet
      val sortNames                                       = leaf.sortExpressions.map(unquote)
      def named(names: List[String]): List[CatalogColumn] =
        names.flatMap(n => leaf.columns.find(c => IdentifierFold.same(c.name, n)))
      val chosen =
        (leaf.columns.filter(c => partitions(c.id)) ++ named(sortNames) ++ named(get.keys))
          .distinctBy(_.id)
          .take(ColumnChoice.MaxCandidates)
          .flatMap(c => through(Member(leaf.op, c.name)).map(c -> _))
      val candidates = chosen.map { case (c, (_, splitType, spans)) =>
        Candidate(
          c,
          splitType,
          spans,
          partition = partitions(c.id),
          sortKey = sortNames.exists(IdentifierFold.same(_, c.name)),
          groupKey = false
        )
      }
      ColumnChoice.choose(candidates, tasksFor(leaf, nodes), settings.maxOverlap).toList.map { cut =>
        leaf.op -> cutOf(
          family(),
          Member(leaf.op, cut.column.name),
          cut.column,
          cut.splitType,
          cut.files,
          cut.bounds
        )
      }
    }
    (familyCuts ++ ownCuts).groupMap(_._1)(_._2)

  /** The co-cut families: get columns that equality join conditions pair, both sides a plain column
    * of a get (through its lineage) and of one type, merged across joins; only families of two or
    * more distinct members.
    */
  private def familiesOf(facts: PlanFacts): List[List[Member]] =
    val pairs = facts.operators.toList.flatMap { o =>
      o.body match
        case OpBody.Join(_, conditions, _, _) =>
          conditions.filter(_.equality).flatMap { c =>
            (c.left, c.right) match
              case (Some(FactKey.Col(l, None)), Some(FactKey.Col(r, None))) =>
                for
                  ls <- facts.column(l).source
                  rs <- facts.column(r).source
                  if facts.column(l).typeName == facts.column(r).typeName
                yield (Member(ls.op, ls.column), Member(rs.op, rs.column))
              case _ => None
          }
        case _ => Nil
    }
    val parent = scala.collection.mutable.Map[Member, Member]()
    // The root of `m`'s set, every member on the way then pointing at it. Loops, not recursion: a
    // chain of pairs through a CTE definition's columns is as long as the facts allow, whatever
    // the plan's depth.
    def find(m: Member): Member =
      var root = m
      var up   = parent.getOrElse(root, root)
      while up != root do
        root = up
        up = parent.getOrElse(root, root)
      var at = m
      while at != root do
        val next = parent(at)
        parent(at) = root
        at = next
      root
    pairs.foreach { (a, b) =>
      val (ra, rb) = (find(a), find(b))
      if ra != rb then parent(ra) = rb
    }
    val members = pairs.flatMap((a, b) => List(a, b)).distinct
    members
      .groupBy(find)
      .values
      .toList
      .map(_.sortBy(m => (m.op, m.name)))
      .filter(_.size >= 2)
      .sortBy(ms => (ms.head.op, ms.head.name))

  /** A sort expression as a column name: `"d"` reads as d; anything else as written. */
  private def unquote(expression: String): String =
    val e = expression.trim
    if e.length >= 2 && e.startsWith("\"") && e.endsWith("\"") then
      e.substring(1, e.length - 1).replace("\"\"", "\"")
    else e
