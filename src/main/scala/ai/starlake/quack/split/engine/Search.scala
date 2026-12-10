package ai.starlake.quack.split.engine

import ai.starlake.quack.split.ShapeStats

import scala.collection.mutable

/** How a subtree is built: operators of the open stage, a get it reads, an exchange closing the
  * stage below it (run in `tasks` tasks) that the cost model priced at `bytes`, or a CTE reference
  * reading its definition's exchange. An exchange is a `subset`'s when it hashes on a strict subset
  * of its operator's keys, offered because another operator partitions on them ([[Search]]).
  */
enum PNode:
  case Op(op: Int, mode: OpMode, children: List[PNode])
  case Read(get: Int, cut: Option[LeafCut])
  case Move(
      kind: ExchangeKind,
      keys: List[ExchangeKey],
      partitions: Int,
      tasks: Int,
      below: PNode,
      bytes: Double,
      cut: Option[ExchangeCut] = None,
      subset: Boolean = false
  )
  case CteRead(
      ref: Int,
      cteId: Int,
      kind: ExchangeKind,
      keys: List[ExchangeKey],
      partitions: Int,
      subset: Boolean = false
  )

  /** How many of this plan's exchanges are a subset's: on equal cost, the search keeps the plan
    * with fewer (skew is not priced, so a coarser partitioning only where it costs less). Counted
    * once per node, below first, as the search builds plans from its children's.
    */
  lazy val subsetMoves: Int =
    this match
      case Op(_, _, children) => children.map(_.subsetMoves).sum
      case _: Read            => 0
      case m: Move            => m.below.subsetMoves + (if m.subset then 1 else 0)
      case r: CteRead         => if r.subset then 1 else 0

/** One way to build a subtree: where its rows are, the seconds of the stages it closed, the bytes
  * the busiest node of its open stage reads from inputs aligned with the stage's tasks (`work`),
  * the bytes every task of the open stage reads whole (`replicated`), and how it is built.
  */
final case class Alt(dist: Dist, closedSec: Double, work: Double, replicated: Double, plan: PNode)

/** A CTE definition's plan, its task count and its seconds through its own last stage. */
final case class CteDef(alt: Alt, tasks: Int, seconds: Double)

/** The cost model's inputs: the shape's rate, the exchange throughput of one node and the fixed
  * cost of a stage.
  */
final case class CostModel(
    secPerGib: Double,
    exchangeBytesPerSec: Double = CostModel.DefaultExchangeBytesPerSec,
    stageOverheadSec: Double = CostModel.DefaultStageOverheadSec
)

object CostModel:

  /** What one node sends or receives per second until the pool's producer tasks teach its own
    * ([[ExchangeRates]]).
    */
  val DefaultExchangeBytesPerSec: Double = 256.0 * 1024 * 1024

  /** The fixed cost of a stage: its statements bound and started on every node. */
  val DefaultStageOverheadSec: Double = 0.25

  /** The most groups an aggregate is assumed to hold when DuckDB's estimate of its groups is
    * unknown ([[groupsUnknown]]): the bound each task's partial is expected to send, weighted by
    * [[UnknownGroupsWeight]] against the most its input allows ([[partialRows]]), so the exchange
    * and the final stage are priced mostly as if the partials shrank the data. A key that is nearly
    * unique has as many groups as rows: its partials shrink nothing, every row crosses the
    * exchange, and the run may take longer than one node would.
    */
  val AssumedGroups: Double = 100000

  /** The weight of the most rows an aggregate's partials can send when DuckDB does not know its
    * groups: their expected rows are the [[AssumedGroups]] bound plus this share of the gap up to
    * the most the input allows (Chu, Halpern and Seshadri, PODS 1999: the plan of least expected
    * cost). A plan that gathers the partials into one task then pays for the chance that the groups
    * do not shrink; owner decision, 2026-12-09.
    */
  val UnknownGroupsWeight: Double = 0.01

  /** Whether `groups`, DuckDB's estimate of an aggregate's groups over `inputRows` rows, is
    * unknown: at least half the input, the half rounded down as DuckDB rounds it. DuckDB estimates
    * so when it has no count of a key's distinct values (an expression, or any key on a DuckLake
    * table, whose statistics hold none): half its input for an expression, all of it for a column.
    * An estimate under half is DuckDB's count and is used as it is.
    */
  def groupsUnknown(groups: Double, inputRows: Double): Boolean =
    groups >= math.floor(inputRows / 2)

  /** The rows the partials of an aggregate send together, from `tasks` tasks over `inputRows` rows:
    * each task at most its own rows and at most the aggregate's groups. With the groups DuckDB's
    * estimate, that is the figure. With the groups unknown ([[groupsUnknown]]), it is the expected
    * rows: [[AssumedGroups]] per task, plus [[UnknownGroupsWeight]] of the gap up to the most the
    * input allows (`groups` per task).
    */
  def partialRows(groups: Double, inputRows: Double, tasks: Int): Double =
    val most = math.min(inputRows, groups * tasks)
    if !groupsUnknown(groups, inputRows) then most
    else
      val bound = math.min(inputRows, math.min(groups, AssumedGroups) * tasks)
      bound + UnknownGroupsWeight * (most - bound)

/** The planner's search ("Planner" in the design): bottom-up over the operators (ids are
  * post-order), each keeping its cheapest alternative per distribution; the root's cheapest
  * alternative in one task wins. The facts' shares in `shared` run (design, "Search"): each
  * consumer of one takes its compensation's alternatives, and its cover is planned once, as a CTE
  * definition its compensations read, its seconds counted once at the root.
  */
final class Search(
    facts: PlanFacts,
    leaves: Leaves,
    settings: EngineSettings,
    cost: CostModel,
    nodes: Int,
    shared: Set[Int]
):
  import Search.*

  require(
    shared.forall(id => facts.share(id).isDefined),
    s"shares the facts do not offer: ${shared.filterNot(facts.share(_).isDefined).toList.sorted}"
  )

  private val table = mutable.Map[Int, List[Alt]]()
  private val ctes  = mutable.Map[Int, CteDef]()

  /** The shares the plan runs. */
  private val sharedShares: List[Share] = facts.shares.filter(s => shared(s.id))

  /** Each consumer of a share in `shared`, by its operator: the root of its compensation. */
  private val replacedBy: Map[Int, Int] =
    sharedShares.flatMap(_.consumers.map(c => c.op -> c.replacement)).toMap

  /** For a compensation root: its output columns and the child columns each copies. */
  private val shareEdges: Map[Int, List[(Int, Int)]] =
    facts.shares
      .flatMap(_.consumers.map { c =>
        c.replacement -> facts
          .op(c.replacement)
          .output
          .zip(c.from)
          .collect { case (o, Some(from)) => from -> o }
      })
      .toMap

  /** Each column a compensation root outputs, and the child columns it copies. */
  private val shareFrom: Map[Int, List[Int]] =
    shareEdges.values.flatten.toList.groupMap(_._2)(_._1)

  /** Each column a compensation root's child outputs, and the root's columns that copy it. */
  private val shareTo: Map[Int, List[Int]] =
    shareEdges.values.flatten.toList.groupMap(_._1)(_._2)

  /** Every operator under a cover or a compensation root of a share in `shared`, those roots
    * included: a walk with an explicit stack, so no recursion follows the plan's depth.
    */
  private val reachedFromShared: Set[Int] =
    val reached = mutable.Set[Int]()
    var pending = sharedShares.flatMap(s => s.cover :: s.consumers.map(_.replacement))
    while pending.nonEmpty do
      val id = pending.head
      pending = pending.tail
      if reached.add(id) then pending = facts.op(id).children ++ pending
    reached.toSet

  /** The share operators of `shared` (each cover and compensation, children first), then the
    * statement's own: a consumer of a shared share takes its compensation's alternatives, and the
    * operators under it are planned and left unread.
    */
  private def order: List[FactOp] =
    val sharedOps = facts.operators.filter(o => !facts.inStatement(o.id) && reachedFromShared(o.id))
    (sharedOps ++ facts.operators.filter(o => facts.inStatement(o.id))).toList

  /** The cheapest plan in one task and every CTE definition it reads, or why none is planned. */
  def run(): Either[String, (Alt, Map[Int, CteDef])] =
    order
      .foldLeft(Right(()): Either[String, Unit]) { (acc, op) =>
        acc.flatMap(_ =>
          replacedBy.get(op.id) match
            case Some(r) => Right(table(op.id) = table(r))
            case None    => alternatives(op).map(alts => table(op.id) = prune(alts))
        )
      }
      .flatMap { _ =>
        val covers = sharedShares.flatMap(s => ctes.get(s.cteId)).map(_.seconds).sum
        table(facts.root)
          .map(a => a.copy(closedSec = a.closedSec + covers))
          .collect {
            case a if a.dist == Dist.Single     => a
            case a if a.dist == Dist.Replicated => asSingle(a)
          }
          .sortBy(rank)
          .headOption
          .toRight("no_plan")
          .map(best => (best, ctes.toMap))
      }

  /** The predicted seconds of a plan in one task: every stage it closed and its own. */
  def total(a: Alt): Double = a.closedSec + stageSec(a)

  /** The alternatives the search kept for operator `op` (each distribution's cheapest), once
    * [[run]] has planned it; none before. For the planner trace (tests only).
    */
  private[engine] def alternativesOf(op: Int): List[Alt] = table.getOrElse(op, Nil)

  // ---- cost ----

  private def tasksOf(d: Dist): Int =
    d match
      case Dist.Spread(tasks, _) => tasks
      case _                     => 1

  private def stageSec(a: Alt): Double =
    val perNode = a.work + a.replicated * math.ceil(tasksOf(a.dist).toDouble / nodes)
    perNode / ShapeStats.Gib * cost.secPerGib + cost.stageOverheadSec

  private def rows(op: FactOp): Double = math.max(op.estimate, 1L).toDouble

  private def typeOf(col: Int): String = facts.column(col).typeName

  private def width(cols: List[Int]): Double =
    math.max(1, cols.map(c => Widths.of(typeOf(c))).sum).toDouble

  private def bytes(op: FactOp): Double = rows(op) * width(op.output)

  private def transferSec(b: Double): Double = b / cost.exchangeBytesPerSec

  /** Partitions of a hash exchange of `b` bytes: ceil(b / target), at least N, at most 4N and
    * [[StageGraph.MaxTasks]].
    */
  private def partitions(b: Double): Int =
    val wanted = math.ceil(b / settings.targetPartitionBytes).toLong
    math.min(StageGraph.MaxTasks.toLong, math.max(nodes.toLong, math.min(4L * nodes, wanted))).toInt

  // ---- pruning ----

  /** The order the search ranks alternatives in: the cheapest first; on equal cost, the plan with
    * fewer exchanges hashed on a strict subset of their operator's keys ([[PNode.subsetMoves]]: a
    * hash on fewer keys costs what one on all of them costs, but may be more skewed), then by
    * distribution.
    */
  private def rank(a: Alt): (Double, Int, String) =
    (total(a), a.plan.subsetMoves, a.dist.toString)

  private def prune(alts: List[Alt]): List[Alt] =
    val best = alts
      .groupBy(_.dist)
      .values
      .map(_.minBy(rank))
      .toList
      .sortBy(rank)
    val (kept, spread) = best.partition(a => a.dist == Dist.Single || a.dist == Dist.Replicated)
    kept ++ spread.take(MaxAlts - kept.size)

  private def cheapest(alts: Iterable[Alt]): Option[Alt] =
    alts.toList.sortBy(rank).headOption

  // ---- exchanges ----

  private def asSingle(a: Alt): Alt =
    a.copy(dist = Dist.Single, work = a.work + a.replicated, replicated = 0)

  /** `a` closed into an exchange of `b` bytes of the given kind. A partitioned move places its rows
    * by `placement` (by default a hash of `keys`); a range move sends by `cut`. `subset`: a hash on
    * a strict subset of its operator's keys ([[PNode.Move]]).
    */
  private def move(
      a: Alt,
      b: Double,
      kind: ExchangeKind,
      keys: List[ExchangeKey],
      p: Int,
      cut: Option[ExchangeCut] = None,
      placement: Option[Placement] = None,
      subset: Boolean = false
  ): Alt =
    require(
      kind != ExchangeKind.Range || (cut.isDefined && placement.isDefined),
      "a range move needs its cut and placement"
    )
    val tasks = tasksOf(a.dist)
    val plan  =
      PNode.Move(kind, keys, if kind.partitioned then p else 1, tasks, a.plan, b, cut, subset)
    kind match
      case ExchangeKind.Gather =>
        Alt(Dist.Single, total(a) + transferSec(b), b, 0, plan)
      case ExchangeKind.Broadcast =>
        Alt(Dist.Replicated, total(a) + transferSec(b), 0, b, plan)
      case ExchangeKind.Hash | ExchangeKind.Range =>
        Alt(
          Dist.Spread(p, placement.getOrElse(hashPlacement(keys))),
          total(a) + transferSec(b / nodes),
          b / p * math.ceil(p.toDouble / nodes),
          0,
          plan
        )

  private def hashPlacement(keys: List[ExchangeKey]): Placement =
    Placement.Hash(keys.map(k => HashKey(Set(k.col), k.typeName)))

  private def isCteRef(op: FactOp): Boolean = op.body.isInstanceOf[OpBody.CteRef]

  /** `c`'s rows in one task. */
  private def single(c: FactOp): Option[Alt] =
    if isCteRef(c) then cteRead(c, ExchangeKind.Gather, Nil, 1)
    else
      cheapest(table(c.id).map { a =>
        a.dist match
          case Dist.Single     => a
          case Dist.Replicated => asSingle(a)
          case _               => move(a, bytes(c), ExchangeKind.Gather, Nil, 1)
      })

  /** Every way to have `c`'s rows in every task: its cheapest alternative already in every task (a
    * small get read whole by each task), and a broadcast exchange of its rows when they are under
    * the broadcast limit. The join prices each: a table read whole is read once per task, which a
    * stage of more tasks than nodes pays several times per node, where a broadcast sends only the
    * columns the plan needs, once.
    */
  private def replicated(c: FactOp): List[Alt] =
    val already   = table(c.id).filter(_.dist == Dist.Replicated).sortBy(total).headOption
    val broadcast =
      if bytes(c) > settings.broadcastMaxBytes then None
      else if isCteRef(c) then cteRead(c, ExchangeKind.Broadcast, Nil, 1)
      else cheapest(table(c.id).map(a => move(a, bytes(c), ExchangeKind.Broadcast, Nil, 1)))
    already.toList ++ broadcast.toList

  /** `c`'s rows hashed on `keys` into `p` partitions: already, or through a hash exchange, a
    * `subset`'s when `keys` are a strict subset of the reading operator's ([[PNode.Move]]).
    */
  private def hashed(
      c: FactOp,
      keys: List[ExchangeKey],
      p: Int,
      subset: Boolean = false
  ): Option[Alt] =
    if isCteRef(c) then cteRead(c, ExchangeKind.Hash, keys, p, subset)
    else
      cheapest(table(c.id).map { a =>
        a.dist match
          case Dist.Spread(t, Placement.Hash(ks)) if t == p && sameKeys(ks, keys) => a
          case _ => move(a, bytes(c), ExchangeKind.Hash, keys, p, subset = subset)
      })

  /** `c`'s rows hashed on `keys` into `p` partitions through an exchange of their own, right below
    * the operator reading `c`, never a placement they already have: what qod-node's writer requires
    * below a lone count of distinct values (stage_sql.cpp's CheckPartialAggregate reads only the
    * exchange at the aggregate's own input). Reusing the placement of an inner join hashed on the
    * counted column, as [[hashed]] would, or reading a CTE reference hashed (its exchange feeds the
    * reference, not the aggregate), plans a graph the writer refuses, and the statement runs on one
    * node. None for a CTE reference.
    */
  private def freshlyHashed(c: FactOp, keys: List[ExchangeKey], p: Int): Option[Alt] =
    if isCteRef(c) then None
    else cheapest(table(c.id).map(a => move(a, bytes(c), ExchangeKind.Hash, keys, p)))

  /** The cut of `family` (every leaf of a family shares its bounds), if the plan reads one. */
  private def familyCut(family: Int): Option[LeafCut] =
    leaves.cuts.valuesIterator.flatten.find(_.family == family)

  /** `other`'s rows moved into the ranges `kept` sits in, when `kept` is spread by a range cut on
    * one side of a plain pair of `pairs` (`leftSide`: `kept` is the join's left input): each row to
    * the task whose range holds its value of the pair's other column, NULLs to the first. Priced by
    * [[move]] as a hash move into as many partitions. None for a CTE reference, a cast pair, or a
    * column of another type than the cut's.
    */
  private def rangeMoved(
      kept: Alt,
      other: FactOp,
      pairs: List[KeyPair],
      leftSide: Boolean
  ): Option[Alt] =
    kept.dist match
      case Dist.Spread(t, Placement.Range(family, cols)) if !isCteRef(other) =>
        for
          cut <- familyCut(family).filter(_.tasks == t)
          spec = cut.spec
          pair <- pairs.find(p => p.plain && cols(if leftSide then p.left else p.right))
          col = if leftSide then pair.right else pair.left
          if typeOf(col) == spec.typeName
          moved <- cheapest(table(other.id).map { a =>
            move(
              a,
              bytes(other),
              ExchangeKind.Range,
              List(ExchangeKey(col, spec.typeName)),
              t,
              cut = Some(ExchangeCut(spec.typeName, spec.ranges)),
              placement = Some(Placement.Range(family, Set(col)))
            )
          })
        yield moved
      case _ => None

  private def sameKeys(ks: List[HashKey], keys: List[ExchangeKey]): Boolean =
    ks.size == keys.size && ks.zip(keys).forall((k, e) => k.cols(e.col) && k.typeName == e.typeName)

  // ---- CTEs ----

  /** The definition of `cteId` (a materialized CTE's, or a share's cover), planned once: its
    * cheapest alternative through its own stage.
    */
  private def cteDef(cteId: Int): CteDef =
    ctes.getOrElseUpdate(
      cteId, {
        val definition = facts.cteDefinition(cteId).get
        val best       = table(definition).sortBy(total).head
        CteDef(best, tasksOf(best.dist), total(best))
      }
    )

  /** A CTE reference reading its definition through an exchange: `keys` name the reference's
    * columns, the exchange the definition's at the same positions. None when a key is not one of
    * the reference's columns (facts naming another column there): no such exchange exists.
    * `subset`: a hash on a strict subset of the reading operator's keys ([[PNode.CteRead]]).
    */
  private def cteRead(
      ref: FactOp,
      kind: ExchangeKind,
      keys: List[ExchangeKey],
      p: Int,
      subset: Boolean = false
  ): Option[Alt] =
    val cteId = ref.body.asInstanceOf[OpBody.CteRef].cteId
    cteDef(cteId)
    val definition = facts.op(facts.cteDefinition(cteId).get)
    val position   = ref.output.zipWithIndex.toMap
    val defKeys    =
      keys.flatMap(k => position.get(k.col).map(i => k.copy(col = definition.output(i))))
    Option.when(defKeys.size == keys.size) {
      val plan =
        PNode.CteRead(ref.id, cteId, kind, defKeys, if kind.partitioned then p else 1, subset)
      val b = bytes(ref)
      kind match
        case ExchangeKind.Gather    => Alt(Dist.Single, transferSec(b), b, 0, plan)
        case ExchangeKind.Broadcast => Alt(Dist.Replicated, transferSec(b), 0, b, plan)
        case ExchangeKind.Range     =>
          sys.error(s"a CTE reference (op ${ref.id}) is never read through a range exchange")
        case ExchangeKind.Hash =>
          Alt(
            Dist.Spread(p, hashPlacement(keys)),
            transferSec(b / nodes),
            b / p * math.ceil(p.toDouble / nodes),
            0,
            plan
          )
    }

  /** The key columns `o` names: an equality join's columns, a group's input column, a window
    * partition's and a distinct's columns (what a CTE reference offers hashes on, [[keyColumns]]).
    */
  private def directKeys(o: FactOp): Set[Int] =
    o.body match
      case OpBody.Join(_, conditions, _, _) =>
        conditions
          .filter(_.equality)
          .flatMap(c => c.left.toList.flatMap(colsOfKey) ++ c.right.toList.flatMap(colsOfKey))
          .toSet
      case OpBody.Aggregate(groups, _, _, _) => groups.flatMap(g => colsOfKey(g.key)).toSet
      case OpBody.Window(windows)    => windows.flatMap(_.partitions.flatMap(colsOfKey)).toSet
      case OpBody.Distinct(_, on, _) => on.flatMap(colsOfKey).toSet
      case _                         => Set.empty

  /** A key's column, when it is one (an expression key names none). */
  private def colsOfKey(k: FactKey): List[Int] =
    k match
      case FactKey.Col(c, _) => List(c)
      case _                 => Nil

  /** Each column of a plain equality pair of an inner join, with the other sides of its pairs. */
  private lazy val pairPartners: Map[Int, List[Int]] =
    facts.operators.toList
      .flatMap { o =>
        o.body match
          case OpBody.Join("inner", conditions, _, false) =>
            pairsOf(conditions)
              .filter(_.plain)
              .flatMap(p => List(p.left -> p.right, p.right -> p.left))
          case _ => Nil
      }
      .groupMap(_._1)(_._2)

  /** `cols` and every column they come from: back through `from`, a compensation's copies and a
    * merged column's two columns, and, with `partners`, across each plain equality pair of an inner
    * join to its other side. An explicit stack and a visited set: no recursion follows the
    * lineage's depth, and no column is walked twice (a merge has two parents).
    */
  private def lineage(cols: Set[Int], partners: Boolean): Set[Int] =
    val seen    = mutable.Set[Int]()
    var pending = cols.toList
    while pending.nonEmpty do
      val c = pending.head
      pending = pending.tail
      if seen.add(c) then
        val column = facts.column(c)
        pending = column.from.toList ++ shareFrom.getOrElse(c, Nil) ++ column.merge ++
          (if partners then pairPartners.getOrElse(c, Nil) else Nil) ++ pending
    seen.toSet

  /** Columns some operator partitions on, and every column one of them comes from ([[lineage]]): a
    * consumer's output column comes from the column of its compensation's child it copies, a merged
    * column from its two columns.
    */
  private lazy val keyColumns: Set[Int] =
    lineage(facts.operators.toList.flatMap(directKeys).toSet, partners = false)

  /** The key columns `o` partitions on as the search plans it: an equality join's pairs, none when
    * it only broadcasts or gathers (a null-aware join, or one of no known type); a plain
    * aggregate's group columns, none for a grouping-sets aggregate (its partials always gather);
    * the column keys a window hashes on ([[windowKeys]]); a distinct's columns.
    */
  private def partitionKeys(o: FactOp): Set[Int] =
    o.body match
      case OpBody.Join(joinType, conditions, _, nullAware) =>
        if nullAware || !KnownJoins(joinType) then Set.empty
        else pairsOf(conditions).flatMap(p => List(p.left, p.right)).toSet
      case agg: OpBody.Aggregate =>
        if agg.rolled then Set.empty else agg.groups.flatMap(g => colsOfKey(g.key)).toSet
      case OpBody.Window(windows)    => windowKeys(windows).flatMap(colsOfKey).toSet
      case OpBody.Distinct(_, on, _) => on.flatMap(colsOfKey).toSet
      case _                         => Set.empty

  /** Each operator that partitions, with the columns its keys come from ([[partitionKeys]], then
    * [[lineage]] across inner join pairs too): an operator below that hashes on just those of its
    * keys leaves its rows where this one needs them (Selinger et al.'s interesting orders, as
    * partitionings).
    */
  private lazy val wanted: List[(Int, Set[Int])] =
    facts.operators.toList.flatMap { o =>
      val keys = partitionKeys(o)
      Option.when(keys.nonEmpty)(o.id -> lineage(keys, partners = true))
    }

  /** The nonempty strict subsets of operator `id`'s `keys`, each in `keys`'s order, holding the
    * keys whose columns (`colsOf`) another operator's keys come from ([[wanted]]): at most
    * [[MaxSubsets]], the larger first, then by their first positions. Each is one alternative more,
    * priced as any (Zhou, Larson and Chaiken, ICDE 2010: a partitioning on some of an operator's
    * keys meets its need).
    */
  private def subsets[A](id: Int, keys: List[A], colsOf: A => List[Int]): List[List[A]] =
    import scala.math.Ordering.Implicits.seqOrdering
    wanted
      .collect { case (other, from) if other != id => keys.filter(k => colsOf(k).exists(from)) }
      .filter(s => s.nonEmpty && s.size < keys.size)
      .distinct
      .sortBy(s => (-s.size, s.map(keys.indexOf)))
      .take(MaxSubsets)

  // ---- operators ----

  private def alternatives(op: FactOp): Either[String, List[Alt]] =
    op.body match
      case _: OpBody.Get                                   => Right(get(op))
      case _: OpBody.Filter | OpBody.Projection            => Right(passThrough(op))
      case a: OpBody.Aggregate                             => Right(aggregate(op, a))
      case OpBody.Join(joinType, conditions, _, nullAware) =>
        val pairs = if nullAware || !KnownJoins(joinType) then Nil else pairsOf(conditions)
        Right(join(op, joinType, pairs))
      case OpBody.AnyJoin(joinType, _)              => Right(join(op, joinType, Nil))
      case OpBody.CrossProduct                      => Right(join(op, "inner", Nil))
      case _: OpBody.DelimJoin | _: OpBody.DelimGet => Left("delim_join")
      case OpBody.Window(windows)                   => Right(window(op, windows))
      case OpBody.Order(_)                          => Right(order(op))
      case OpBody.TopN(_, limit, offset) => Right(splitInTwo(op, Some(plus(limit, offset))))
      case OpBody.Limit(limit, offset)   =>
        Right(splitInTwo(op, limit.map(plus(_, offset.getOrElse(0L)))))
      case OpBody.Distinct(_, on, _)             => Right(distinct(op, on))
      case OpBody.SetOperation(setOp, all)       => Right(setOperation(op, setOp == "union" && all))
      case OpBody.MaterializedCte(cteId)         => Right(materialized(op, cteId))
      case OpBody.CteRef(_)                      => Right(cteRef(op))
      case OpBody.EmptyResult | OpBody.DummyScan =>
        val plan = PNode.Op(op.id, OpMode.Whole, Nil)
        Right(List(Alt(Dist.Single, 0, 0, 0, plan), Alt(Dist.Replicated, 0, 0, 0, plan)))

  /** `op` run whole over `a`. An operator over rows every task holds runs in every task only when
    * each task's run gives the same rows ([[stable]]); else it runs once, in one task.
    */
  private def whole(op: FactOp, a: Alt, dist: Dist): Alt =
    val plan = PNode.Op(op.id, OpMode.Whole, List(a.plan))
    if dist == Dist.Replicated && !stable(op) then asSingle(a).copy(plan = plan)
    else a.copy(dist = dist, plan = plan)

  /** Whether every task running `op` over the same rows gets the same rows: not a limit, a top-n or
    * a window (ties and scan order pick rows), a `DISTINCT ON`, nor an aggregate whose value
    * depends on the order it reads rows in (anything but counts, extremes, boolean folds, and sums
    * and averages of exact types).
    */
  private def stable(op: FactOp): Boolean =
    op.body match
      case _: OpBody.TopN | _: OpBody.Limit | _: OpBody.Window => false
      case OpBody.Distinct(distinctType, _, _)                 => distinctType == "distinct"
      case OpBody.Aggregate(_, calls, _, _)                    =>
        calls.forall { call =>
          Stable(call.function) || (Exact(call.function) && call.args.forall {
            case FactKey.Col(col, cast) => !Inexact(cast.getOrElse(typeOf(col)))
            case FactKey.Expr(_, t)     => !Inexact(t)
          })
        }
      case _ => true

  private def carried(op: FactOp, d: Dist, edges: Iterable[(Int, Int)]): Dist =
    d match
      case Dist.Spread(t, p) =>
        Dist.Spread(t, Placement.carry(p, op.output.toSet, edges, mergedOf(op)))
      case other => other

  /** `op`'s output columns that merge two columns (facts v6 `merge`), each with its pair. */
  private def mergedOf(op: FactOp): List[(Int, (Int, Int))] =
    op.output.flatMap { o =>
      facts.column(o).merge match
        case List(a, b) => Some(o -> (a, b))
        case _          => None
    }

  /** The columns `op` copies, each paired with its output column: a compensation root's from its
    * share's consumer, any other operator's from its columns' lineage.
    */
  private def fromEdges(op: FactOp): List[(Int, Int)] =
    shareEdges.getOrElse(op.id, op.output.flatMap(o => facts.column(o).from.map(_ -> o)))

  private def get(op: FactOp): List[Alt] =
    val leaf  = leaves.byOp(op.id)
    val read  = PNode.Read(op.id, None)
    val whole = Alt(Dist.Single, 0, leaf.bytes.toDouble, 0, read)
    val small =
      Option.when(leaf.bytes <= settings.smallTableBytes)(
        Alt(Dist.Replicated, 0, 0, leaf.bytes.toDouble, read)
      )
    val cuts = leaves.cuts.getOrElse(op.id, Nil).map { cut =>
      val placement =
        cut.outputColumn.fold(Placement.Opaque)(c => Placement.Range(cut.family, Set(c)))
      Alt(
        Dist.Spread(cut.tasks, placement),
        0,
        cut.rangeBytes.max.toDouble,
        0,
        PNode.Read(op.id, Some(cut))
      )
    }
    whole :: small.toList ++ cuts

  /** A filter or a projection: where its input is. On the result's spine, also over its input
    * gathered, so the root has a plan in one task.
    */
  private def passThrough(op: FactOp): List[Alt] =
    val edges    = fromEdges(op)
    val kept     = table(op.children.head).map(a => whole(op, a, carried(op, a.dist, edges)))
    val gathered =
      if spine(op.id) then single(facts.op(op.children.head)).map(whole(op, _, Dist.Single)).toList
      else Nil
    kept ++ gathered

  /** The operators whose output is the statement's result: the root and, below a materialized CTE
    * on it, the CTE's body.
    */
  private lazy val spine: Set[Int] =
    def down(id: Int): List[Int] =
      facts.op(id).body match
        case OpBody.MaterializedCte(_) => id :: down(facts.op(id).children(1))
        case _                         => List(id)
    down(facts.root).toSet

  /** The equality pairs a join can partition on: `=` or `IS NOT DISTINCT FROM` between two columns,
    * possibly cast, hashed as a type with no collation.
    */
  private def pairsOf(conditions: List[Condition]): List[KeyPair] =
    conditions.filter(_.equality).flatMap { c =>
      (c.left, c.right, c.hashType) match
        case (Some(FactKey.Col(l, lc)), Some(FactKey.Col(r, rc)), Some(t))
            if Placement.hashable(t) =>
          Some(KeyPair(l, lc, r, rc, t))
        case _ => None
    }

  /** A join (design, "Operators"): co-located inputs, one input in every task when the join never
    * emits that input's unmatched rows, both hashed on the pairs (or one hashed to match the other,
    * or moved into the other's cut ranges), or both in one task. Both are also hashed on each
    * subset of its pairs another operator partitions on ([[subsets]]), a cast pair by its uncast
    * side. `pairs` is empty for a join with no equality, a cross product and a null-aware mark
    * join, which then only broadcasts or gathers.
    */
  private def join(op: FactOp, joinType: String, pairs: List[KeyPair]): List[Alt] =
    val l        = facts.op(op.children(0))
    val r        = facts.op(op.children(1))
    val repLeft  = replicable(joinType, leftSide = true)
    val repRight = replicable(joinType, leftSide = false)
    def placed(left: Option[Placement], right: Option[Placement]): Placement =
      val kept = joinType match
        case "inner" =>
          val merged = (left, right) match
            case (Some(Placement.Hash(lk)), Some(Placement.Hash(rk))) =>
              Placement.Hash(
                lk.zip(rk)
                  .map((a, b) => a.copy(cols = a.cols ++ b.cols, merges = a.merges ++ b.merges))
              )
            case (Some(Placement.Range(f, lc)), Some(Placement.Range(_, rc))) =>
              Placement.Range(f, lc ++ rc)
            case (Some(p), None) => p
            case (None, Some(p)) => p
            case _               => Placement.Opaque
          Placement.joined(merged, pairs)
        case "left" | "semi" | "anti" | "mark" | "single" => left.getOrElse(Placement.Opaque)
        case "right" | "right_semi" | "right_anti"        => right.getOrElse(Placement.Opaque)
        case "full"                                       =>
          (left, right) match
            case (Some(lp), Some(rp)) => Placement.fullJoined(lp, rp, pairs)
            case _                    => Placement.Opaque
        case _ => Placement.Opaque
      Placement.carry(kept, op.output.toSet, Nil)
    def both(a: Alt, b: Alt, dist: Dist): Alt =
      Alt(
        dist,
        a.closedSec + b.closedSec,
        a.work + b.work,
        a.replicated + b.replicated,
        PNode.Op(op.id, OpMode.Whole, List(a.plan, b.plan))
      )
    def combine(a: Alt, b: Alt): Option[Alt] =
      (a.dist, b.dist) match
        case (Dist.Spread(t1, p1), Dist.Spread(t2, p2))
            if t1 == t2 && pairs.nonEmpty && Placement.colocated(p1, p2, pairs) =>
          Some(both(a, b, Dist.Spread(t1, placed(Some(p1), Some(p2)))))
        case (Dist.Spread(t, p), Dist.Replicated) if repRight =>
          Some(both(a, b, Dist.Spread(t, placed(Some(p), None))))
        case (Dist.Replicated, Dist.Spread(t, p)) if repLeft =>
          Some(both(a, b, Dist.Spread(t, placed(None, Some(p)))))
        case (Dist.Replicated, Dist.Replicated) => Some(both(a, b, Dist.Replicated))
        case (Dist.Single | Dist.Replicated, Dist.Single | Dist.Replicated) =>
          Some(both(a, b, Dist.Single))
        case _ => None
    val la     = table(l.id)
    val ra     = table(r.id)
    val direct = for a <- la; b <- ra; c <- combine(a, b) yield c
    val p      = partitions(bytes(l) + bytes(r))

    def hashedOn(ps: List[KeyPair], subset: Boolean): List[Alt] =
      (
        hashed(l, ps.map(k => ExchangeKey(k.left, k.hashType)), p, subset),
        hashed(r, ps.map(k => ExchangeKey(k.right, k.hashType)), p, subset)
      ) match
        case (Some(a), Some(b)) => combine(a, b).toList
        case _                  => Nil
    // The sides of a pair whose own type is its hash type, the uncast ones (a cast targets that
    // type): a hash on a cast pair keeps rows of one value together for those sides only (covers).
    def uncast(k: KeyPair): List[Int] =
      (if k.leftCast.isEmpty then List(k.left) else Nil) ++
        (if k.rightCast.isEmpty then List(k.right) else Nil)
    val hashedBoth =
      if pairs.isEmpty then Nil
      else
        hashedOn(pairs, subset = false) ++
          subsets(op.id, pairs, uncast).flatMap(hashedOn(_, subset = true))
    val oneSided =
      if pairs.isEmpty then Nil
      else
        val leftKept = la.flatMap { a =>
          a.dist match
            case Dist.Spread(t, ph: Placement.Hash) =>
              Placement
                .matchingPairs(ph, pairs, leftSide = true)
                .flatMap(ps => hashed(r, ps.map(k => ExchangeKey(k.right, k.hashType)), t))
                .flatMap(combine(a, _))
            case _ => None
        }
        val rightKept = ra.flatMap { b =>
          b.dist match
            case Dist.Spread(t, ph: Placement.Hash) =>
              Placement
                .matchingPairs(ph, pairs, leftSide = false)
                .flatMap(ps => hashed(l, ps.map(k => ExchangeKey(k.left, k.hashType)), t))
                .flatMap(combine(_, b))
            case _ => None
        }
        val leftRanged =
          la.flatMap(a => rangeMoved(a, r, pairs, leftSide = true).flatMap(combine(a, _)))
        val rightRanged =
          ra.flatMap(b => rangeMoved(b, l, pairs, leftSide = false).flatMap(combine(_, b)))
        leftKept ++ rightKept ++ leftRanged ++ rightRanged
    val broadcastRight =
      if repRight then replicated(r).flatMap(b => la.flatMap(combine(_, b))) else Nil
    val broadcastLeft =
      if repLeft then replicated(l).flatMap(a => ra.flatMap(combine(a, _))) else Nil
    val gathered = (single(l), single(r)) match
      case (Some(a), Some(b)) => combine(a, b).toList
      case _                  => Nil
    direct ++ hashedBoth ++ oneSided ++ broadcastRight ++ broadcastLeft ++ gathered

  private def aggregate(op: FactOp, agg: OpBody.Aggregate): List[Alt] =
    if agg.rolled then rolledUp(op, agg) else grouped(op, agg.groups, agg.aggregates)

  /** A grouping-sets aggregate. A set that leaves a group out sums the rows of every value of that
    * group, so no task holding part of the rows can make its rows: it runs whole, over rows one
    * task holds or every task holds (kept replicated only when [[stable]]), else gathered; or, when
    * its calls decompose, split at its finest grouping, every task's partial results gathered into
    * one final task that makes the sets (never hashed: a coarser set needs every task's rows). The
    * split is priced as any GROUP BY at its finest grouping: DuckDB estimates a rolled aggregate at
    * about its input rows, so at the expected rows of [[CostModel.partialRows]]. The final's work
    * over every set is not priced, so a rollup over a nearly unique key tuple (TPC-DS q67) gathers
    * about every row into one task and may be slower than one node.
    */
  private def rolledUp(op: FactOp, agg: OpBody.Aggregate): List[Alt] =
    val c          = facts.op(op.children.head)
    val decomposes = agg.aggregates.forall(a => decomposable(a) && !a.distinct && !a.orderBy)
    val fromInput  = table(c.id).flatMap { a =>
      a.dist match
        case Dist.Single | Dist.Replicated => List(whole(op, a, a.dist))
        case Dist.Spread(t, _)             =>
          if decomposes then split(op, c, agg.groups, a, t, hashedToo = false) else Nil
    }
    fromInput ++ single(c).map(whole(op, _, Dist.Single)).toList

  /** An aggregate: whole where its input already keeps each group in one task; partial per task,
    * then hashed on the groups or gathered, then final, when every call decomposes; the input
    * hashed on the group keys; a lone `count(DISTINCT x)` with no group hashed on x, its counts
    * summed on the gather; else gathered. The partials and the input are also hashed on each subset
    * of its groups another operator partitions on ([[subsets]]).
    */
  private def grouped(op: FactOp, groups: List[GroupKey], calls: List[AggregateCall]): List[Alt] =
    val c          = facts.op(op.children.head)
    val plainInput = groups.collect {
      // One guard with the filters in covers and partitioned (no collated column): keep all three.
      case GroupKey(_, FactKey.Col(col, None)) if Placement.hashable(typeOf(col)) => col
    }.toSet
    val edges      = groups.collect { case GroupKey(out, FactKey.Col(col, None)) => col -> out }
    val decomposes = calls.forall(a => decomposable(a) && !a.distinct && !a.orderBy)
    val fewer      = subsets(op.id, groups, (g: GroupKey) => List(g.column))
    def within(p: Placement): Boolean = covers(p, plainInput)
    val fromInput                     = table(c.id).flatMap { a =>
      a.dist match
        case Dist.Single | Dist.Replicated => List(whole(op, a, a.dist))
        case Dist.Spread(t, p)             =>
          val kept = Option.when(groups.nonEmpty && within(p))(
            whole(op, a, Dist.Spread(t, Placement.carry(p, op.output.toSet, edges)))
          )
          kept.toList ++
            (if decomposes && kept.isEmpty then split(op, c, groups, a, t, hashedToo = true, fewer)
             else Nil)
    }
    def rehashedOn(gs: List[GroupKey], subset: Boolean): Option[Alt] =
      keysOf(gs.map(_.key)).flatMap { keys =>
        hashed(c, keys, partitions(bytes(c)), subset).map { a =>
          val placement =
            Placement.Hash(gs.zip(keys).map((g, k) => HashKey(Set(g.column), k.typeName)))
          whole(op, a, Dist.Spread(tasksOf(a.dist), placement))
        }
      }
    val rehashed =
      if groups.isEmpty then Nil
      else rehashedOn(groups, subset = false).toList ++ fewer.flatMap(rehashedOn(_, subset = true))
    val countDistinct = (groups, calls) match
      case (Nil, List(AggregateCall(_, "count", true, false, false, List(FactKey.Col(x, cast))))) =>
        keysOf(List(FactKey.Col(x, cast))).toList.flatMap { keys =>
          freshlyHashed(c, keys, partitions(bytes(c))).toList.map { a =>
            val partial = a.copy(plan = PNode.Op(op.id, OpMode.Partial, List(a.plan)))
            val counts  = math.min(rows(c), tasksOf(a.dist).toDouble) * width(op.output)
            val m       = move(partial, counts, ExchangeKind.Gather, Nil, 1)
            m.copy(plan = PNode.Op(op.id, OpMode.Final, List(m.plan)))
          }
        }
      case _ => Nil
    fromInput ++ rehashed ++ countDistinct ++ single(c).map(whole(op, _, Dist.Single)).toList

  /** `op` split over `a`'s `tasks` tasks: partial results gathered into one final task and, when
    * `hashedToo` and every group hashes, partial results hashed on the groups into final tasks,
    * and, with `hashedToo`, on each of `fewer`, subsets of the groups an operator above partitions
    * on, in the groups' order.
    */
  private def split(
      op: FactOp,
      c: FactOp,
      groups: List[GroupKey],
      a: Alt,
      tasks: Int,
      hashedToo: Boolean,
      fewer: List[List[GroupKey]] = Nil
  ): List[Alt] =
    val partialBytes         = CostModel.partialRows(rows(op), rows(c), tasks) * width(op.output)
    val partial              = a.copy(plan = PNode.Op(op.id, OpMode.Partial, List(a.plan)))
    def finalOf(m: Alt): Alt = m.copy(plan = PNode.Op(op.id, OpMode.Final, List(m.plan)))
    val gathered             = finalOf(move(partial, partialBytes, ExchangeKind.Gather, Nil, 1))
    def outputKeys(gs: List[GroupKey]): List[ExchangeKey] =
      gs.map(g => ExchangeKey(g.column, typeOf(g.column)))
    val hashedOut =
      if !hashedToo || groups.isEmpty then Nil
      else
        ((groups -> false) :: fewer.map(_ -> true))
          .map((gs, subset) => outputKeys(gs) -> subset)
          .filter(_._1.forall(k => Placement.hashable(k.typeName)))
          .map { (keys, subset) =>
            val p = partitions(partialBytes)
            finalOf(move(partial, partialBytes, ExchangeKind.Hash, keys, p, subset = subset))
          }
    gathered :: hashedOut

  /** The keys as exchange keys (each column cast to the key's type), when every key is a column
    * hashed as a type with no collation.
    */
  private def keysOf(keys: List[FactKey]): Option[List[ExchangeKey]] =
    val out = keys.collect {
      case FactKey.Col(col, cast) if Placement.hashable(cast.getOrElse(typeOf(col))) =>
        ExchangeKey(col, cast.getOrElse(typeOf(col)))
    }
    Option.when(keys.nonEmpty && out.size == keys.size)(out)

  /** Whether a placement keeps every row sharing the values of `cols` in one task: each hashed key,
    * or the range, holds one of them. A column of a collated type keeps nothing together: rows
    * equal under its collation may differ in value. A hashed key holds a column only when hashed as
    * the column's own type: values equal as the column's type may differ once cast (DuckDB groups
    * -0.0 with 0.0, and '1 month' with '30 days', whose VARCHAR casts differ).
    */
  private def covers(p: Placement, cols: Set[Int]): Boolean =
    // One guard with the filters in aggregate and partitioned (no collated column): keep all three.
    val keyed = cols.filter(c => Placement.hashable(typeOf(c)))
    p match
      case Placement.Hash(keys) =>
        keys.forall(k => k.cols.exists(c => keyed(c) && typeOf(c) == k.typeName))
      case Placement.Range(_, rang) => rang.exists(keyed)
      case Placement.Opaque         => false

  /** An operator that needs every row sharing the values of `keys` in one task (a window's
    * partitions, a distinct's targets): whole where its input keeps them so, its input hashed on
    * them, else gathered. Its input is also hashed on each subset of its keys another operator
    * partitions on ([[subsets]]).
    */
  private def partitioned(op: FactOp, keys: List[FactKey]): List[Alt] =
    val c     = facts.op(op.children.head)
    val plain = keys.collect {
      // One guard with the filters in aggregate and covers (no collated column): keep all three.
      case FactKey.Col(col, None) if Placement.hashable(typeOf(col)) => col
    }.toSet
    val edges     = fromEdges(op)
    val fromInput = table(c.id).flatMap { a =>
      a.dist match
        case Dist.Single | Dist.Replicated                          => Some(whole(op, a, a.dist))
        case Dist.Spread(_, p) if keys.nonEmpty && covers(p, plain) =>
          Some(whole(op, a, carried(op, a.dist, edges)))
        case _ => None
    }
    val rehashed =
      ((keys -> false) :: subsets(op.id, keys, colsOfKey).map(_ -> true))
        .flatMap((ks, subset) => keysOf(ks).map(_ -> subset))
        .flatMap { (ks, subset) =>
          hashed(c, ks, partitions(bytes(c)), subset)
            .map(a => whole(op, a, carried(op, a.dist, edges)))
        }
    fromInput ++ rehashed ++ single(c).map(whole(op, _, Dist.Single)).toList

  /** A window: hashed on its partition keys when every call has the same; else on the column keys
    * every call partitions on, when they share any; else gathered.
    */
  private def window(op: FactOp, windows: List[WindowCall]): List[Alt] =
    partitioned(op, windowKeys(windows))

  /** The keys a window hashes on: its calls' partition keys when every call has the same; else the
    * column keys every call partitions on, none when they share none (it then gathers).
    */
  private def windowKeys(windows: List[WindowCall]): List[FactKey] =
    windows.map(_.partitions).distinct match
      case List(keys) if keys.nonEmpty => keys
      case lists                       =>
        lists.headOption.toList.flatMap(_.filter {
          case k: FactKey.Col => lists.forall(_.contains(k))
          case _              => false
        })

  private def distinct(op: FactOp, on: List[FactKey]): List[Alt] = partitioned(op, on)

  /** An order by: in one task (a range exchange is a later sub-project). */
  private def order(op: FactOp): List[Alt] =
    val c = facts.op(op.children.head)
    table(c.id).collect { case a if a.dist == Dist.Replicated => whole(op, a, Dist.Replicated) } ++
      single(c).map(whole(op, _, Dist.Single)).toList

  /** A top-n or a limit: per task keeping its first `keep` rows, gathered, then again; or whole in
    * one task. A limit with no row count (`keep` None) only gathers.
    */
  private def splitInTwo(op: FactOp, keep: Option[Long]): List[Alt] =
    val c         = facts.op(op.children.head)
    val fromInput = table(c.id).flatMap { a =>
      a.dist match
        case Dist.Single | Dist.Replicated => List(whole(op, a, a.dist))
        case Dist.Spread(t, _)             =>
          keep.toList.map { k =>
            val partial = a.copy(plan = PNode.Op(op.id, OpMode.Partial, List(a.plan)))
            val b       = math.min(rows(c), k.toDouble * t) * width(op.output)
            val m       = move(partial, b, ExchangeKind.Gather, Nil, 1)
            m.copy(plan = PNode.Op(op.id, OpMode.Final, List(m.plan)))
          }
    }
    fromInput ++ single(c).map(whole(op, _, Dist.Single)).toList

  /** A set operation over its inputs (two or more): all of them in every task, all in one task, a
    * `UNION ALL` of inputs spread over as many tasks concatenated, or any set operation over inputs
    * hashed alike on every column. Costs add up input by input, so each input's cheapest
    * alternative of the wanted distribution makes the cheapest whole.
    */
  private def setOperation(op: FactOp, unionAll: Boolean): List[Alt] =
    val inputs                              = op.children.map(facts.op)
    val types                               = op.output.map(typeOf)
    def all(as: List[Alt], dist: Dist): Alt =
      Alt(
        dist,
        as.map(_.closedSec).sum,
        as.map(_.work).sum,
        as.map(_.replicated).sum,
        PNode.Op(op.id, OpMode.Whole, as.map(_.plan))
      )
    def each(pick: FactOp => Option[Alt]): Option[List[Alt]] =
      val picked = inputs.map(pick)
      Option.when(picked.forall(_.isDefined))(picked.flatten)
    def spreadOver(t: Int)(d: Dist): Boolean =
      d match
        case Dist.Spread(u, _) => u == t
        case _                 => false
    val everywhere =
      each(c => cheapest(table(c.id).filter(_.dist == Dist.Replicated)))
        .map(all(_, Dist.Replicated))
    val gathered     = each(single).map(all(_, Dist.Single))
    val concatenated =
      if !unionAll then Nil
      else
        val counts = inputs.flatMap(c => table(c.id).map(_.dist)).collect {
          case Dist.Spread(t, _) => t
        }
        counts.distinct.flatMap { t =>
          each(c => cheapest(table(c.id).filter(a => spreadOver(t)(a.dist))))
            .map(all(_, Dist.Spread(t, Placement.Opaque)))
        }
    val alike =
      inputs.forall(c => c.output.map(typeOf) == types) && types.forall(Placement.hashable)
    val hashedAll =
      if !alike then None
      else
        val p         = partitions(inputs.map(bytes).sum)
        val placement = Placement.Hash(op.output.zip(types).map((o, t) => HashKey(Set(o), t)))
        each(c => hashed(c, c.output.map(col => ExchangeKey(col, typeOf(col))), p))
          .map(all(_, Dist.Spread(p, placement)))
    everywhere.toList ++ gathered.toList ++ concatenated ++ hashedAll.toList

  /** A materialized CTE: its body, with its definition's stages counted once. Its definition runs
    * in its own stages, feeding its references; a CTE no reference reads is left out.
    */
  private def materialized(op: FactOp, cteId: Int): List[Alt] =
    val body = table(op.children(1))
    ctes.get(cteId) match
      case Some(d) => body.map(a => a.copy(closedSec = a.closedSec + d.seconds))
      case None    => body

  /** A CTE reference: its definition gathered, broadcast when small enough, or hashed on each of
    * its columns some operator partitions on.
    */
  private def cteRef(op: FactOp): List[Alt] =
    val gathered  = cteRead(op, ExchangeKind.Gather, Nil, 1)
    val broadcast =
      if bytes(op) <= settings.broadcastMaxBytes then cteRead(op, ExchangeKind.Broadcast, Nil, 1)
      else None
    val p      = partitions(bytes(op))
    val hashes = op.output.filter(c => keyColumnsFrom(c) && Placement.hashable(typeOf(c))).flatMap {
      c => cteRead(op, ExchangeKind.Hash, List(ExchangeKey(c, typeOf(c))), p)
    }
    gathered.toList ++ broadcast.toList ++ hashes

  /** Whether `col`, or a column that comes from it (a compensation root's copy of it included), is
    * a key some operator partitions on.
    */
  private def keyColumnsFrom(col: Int): Boolean =
    keyColumns(col) || facts.columns.exists(c => c.from.contains(col) && keyColumnsFrom(c.id)) ||
      shareTo.getOrElse(col, Nil).exists(keyColumnsFrom)

object Search:

  /** Alternatives kept per operator: the best in one task, in every task, and this many spread. */
  val MaxAlts = 16

  /** The most subsets of its keys an operator also hashes on ([[Search.subsets]]). */
  val MaxSubsets = 8

  /** The join types whose matches need equal keys, so rows can be partitioned on them; any other
    * (`other`) joins only in one task or over inputs every task holds.
    */
  val KnownJoins: Set[String] =
    Set(
      "inner",
      "left",
      "right",
      "full",
      "semi",
      "anti",
      "mark",
      "single",
      "right_semi",
      "right_anti"
    )

  /** Aggregates whose value never depends on the order rows are read in. */
  val Stable: Set[String] = Set("count", "count_star", "min", "max", "bool_and", "bool_or")

  /** Aggregates whose value is exact over an exact type, whatever the order. */
  val Exact: Set[String] = Set("sum", "avg")

  /** Types whose sums depend on the order they are added in. */
  def Inexact(typeName: String): Boolean =
    val t = typeName.trim.toUpperCase(java.util.Locale.ROOT)
    t == "FLOAT" || t == "DOUBLE" || t == "REAL"

  /** Aggregates that split into a partial per task and a final over the partials. */
  val Decomposable: Set[String] =
    Set("sum", "count", "count_star", "min", "max", "avg", "any_value", "bool_and", "bool_or")

  /** Whether `call` is the overload of a [[Decomposable]] aggregate that the final half merges, by
    * its arguments: `count_star` none, `count` at most one, the others exactly one. DuckDB 2.0.1
    * also registers `min(arg, n)` and `max(arg, n)`, which answer the n smallest or largest as a
    * list: a min or max of the partial lists keeps one task's list. qod-node's writer also requires
    * a `min` or `max` typed as its argument (stage_sql.cpp's Decomposable).
    */
  def decomposable(call: AggregateCall): Boolean =
    call.function match
      case "count_star" => call.args.isEmpty
      case "count"      => call.args.size <= 1
      case f            => Decomposable(f) && call.args.size == 1

  /** `a + b` for a row count and an offset, at most Long.MaxValue (qod-node writes each in
    * 0..Long.MaxValue, so their sum can pass it).
    */
  private def plus(a: Long, b: Long): Long =
    if b > 0 && a > Long.MaxValue - b then Long.MaxValue else a + b

  /** Which input of a join may sit whole in every task while the other is spread: one whose
    * unmatched rows the join never emits, and never the side a semi, anti, mark or single join
    * returns.
    */
  def replicable(joinType: String, leftSide: Boolean): Boolean =
    joinType match
      case "inner"                                      => true
      case "left" | "semi" | "anti" | "mark" | "single" => !leftSide
      case "right" | "right_semi" | "right_anti"        => leftSide
      case _                                            => false

/** Bytes per value of a DuckDB type, for intermediate sizes (estimated rows times row width). */
object Widths:
  private val Decimal = """DECIMAL\((\d+),\s*\d+\)""".r

  def of(typeName: String): Int =
    typeName.trim.toUpperCase(java.util.Locale.ROOT) match
      case Decimal(p) =>
        // The precision is the node's text: past an Int it is wider than any DECIMAL.
        val precision = p.toIntOption.getOrElse(Int.MaxValue)
        if precision <= 4 then 2
        else if precision <= 9 then 4
        else if precision <= 18 then 8
        else 16
      case "BOOLEAN" | "TINYINT" | "UTINYINT"                               => 1
      case "SMALLINT" | "USMALLINT"                                         => 2
      case "INTEGER" | "UINTEGER" | "FLOAT" | "DATE"                        => 4
      case "BIGINT" | "UBIGINT" | "DOUBLE" | "TIME" | "TIME WITH TIME ZONE" => 8
      case "HUGEINT" | "UHUGEINT" | "INTERVAL" | "UUID"                     => 16
      case "VARCHAR"                                                        => 24
      case t if t.startsWith("TIMESTAMP")                                   => 8
      case _                                                                => 32
