package ai.starlake.quack.split.engine

import ai.starlake.quack.split.{ShapeStats, SplitCatalogReads}

/** A distributed plan: its stage graph, the seconds the cost model predicts for it, the bytes it
  * priced each exchange at by exchange id ([[Assembly.plannedBytes]]; none for an exchange a CTE
  * definition feeds), which the run holds every gather closing a partial aggregate to
  * ([[GatherGuard]]), and `readBytes`, the bytes of files the distributed run reads: those of the
  * gets its plan reaches ([[EnginePlanner.readBytes]]: the statement's own, a chosen share's cover
  * in place of its consumers) in the leaves its search ran over, after pruning and after its key
  * ranges, which the guard judges those gathers' share against. With no share and no range, that is
  * [[EnginePlanning.bytesRead]].
  */
final case class EnginePlan(
    graph: StageGraph,
    predictedSec: Double,
    plannedBytes: Map[Int, Double],
    readBytes: Long
)

/** The planner's answer: the predicted seconds on one node (None when the statement's tables could
  * not be measured), the bytes the statement's own gets read after pruning and before any key range
  * ([[Leaves.statementBytes]]), what one node reads (None likewise), and the plan, or why there is
  * none: a refusal code of the facts, `facts_unreadable` (an answer that could not be read, or
  * facts that break the format's invariants), `plan_too_deep` (operators or column lineage deeper
  * than [[PlanFacts.MaxDepth]]), `facts_too_large` (text past [[PlanFacts.MaxTextBytes]], or a join
  * past [[PlanFacts.MaxJoinConditions]] conditions), `nodes_busy`, `unknown_size`, `multi_catalog`,
  * `delim_join`, `no_plan`, `too_many_stages`, `invalid_graph` (a graph breaking the format's rules
  * or not running the facts whole) or `one_node_cheaper`. Each is a refusal: the statement stays on
  * one node. `rangedRefusal`: when the answer is the plan with no key range because the plan its
  * ranges narrowed was refused ([[EnginePlanner.finish]]), that refusal, so that an `invalid_graph`
  * only a range's keeps bring is still reported. `sharedRefusal`: likewise when the answer is the
  * plan with no share because the plan running the chosen shares was refused.
  */
final case class EnginePlanning(
    oneNodeSec: Option[Double],
    outcome: Either[String, EnginePlan],
    bytesRead: Option[Long] = None,
    rangedRefusal: Option[String] = None,
    sharedRefusal: Option[String] = None
)

/** What the planner measured before the key range read: the checked facts, their gets measured at
  * `snapshot` for `nodes` nodes (already capped at `maxWorkers`), the asks the read holds (in its
  * order) and what the search needs.
  */
final case class Prepared(
    facts: PlanFacts,
    leaves: Leaves,
    asks: List[KeyAsk],
    catalog: SplitCatalogReads,
    snapshot: Long,
    nodes: Int,
    settings: EngineSettings,
    cost: CostModel
)

/** The planner's first step: an answer already (a refusal), or the gets measured, with the key
  * range read to run before [[EnginePlanner.finish]] when the plan asks one.
  */
enum EngineStep:
  case Done(planning: EnginePlanning)
  case Measured(prepared: Prepared, sql: Option[String])

/** The distributed SELECT engine's planner (design: distributed SELECT engine, "Planner"). */
object EnginePlanner:

  /** Plans `answer` (the facts call's answer, read by [[PlanFacts.read]]) on `nodes` idle nodes of
    * the pool, the gets measured in `catalog` at `snapshot`, with no key range: [[prepare]], then
    * [[finish]] with none. Facts that break [[PlanFacts.check]] are `facts_unreadable` (or
    * `plan_too_deep`), however they were built. A failure of the catalog is not an answer: it
    * throws out of [[Leaves.measure]], for the caller to map.
    */
  def plan(
      answer: Either[String, FactsAnswer],
      catalog: SplitCatalogReads,
      catalogAlias: String,
      snapshot: Long,
      nodes: Int,
      settings: EngineSettings,
      cost: CostModel
  ): EnginePlanning =
    prepare(answer, catalog, catalogAlias, snapshot, nodes, settings, cost) match
      case EngineStep.Done(planning) => planning
      case EngineStep.Measured(p, _) => finish(p, Map.empty)

  /** The first step of [[plan]]: the refusals, or the gets measured and the key range read the plan
    * asks ([[KeyRanges.asks]]), its tables pinned to `snapshot`. A failure of the catalog throws,
    * as in [[plan]].
    */
  def prepare(
      answer: Either[String, FactsAnswer],
      catalog: SplitCatalogReads,
      catalogAlias: String,
      snapshot: Long,
      nodes: Int,
      settings: EngineSettings,
      cost: CostModel
  ): EngineStep =
    prepareNamed(
      answer,
      catalog,
      catalogAlias,
      snapshot,
      nodes,
      settings,
      cost,
      KeyRangeSql.Naming.Pinned(snapshot)
    )

  /** [[prepare]], the read naming its tables by `naming` (the differential test reads bare names).
    * Not for the decider: a read that does not name its tables `Pinned` reads past the snapshot the
    * run pins.
    */
  private[engine] def prepareNamed(
      answer: Either[String, FactsAnswer],
      catalog: SplitCatalogReads,
      catalogAlias: String,
      snapshot: Long,
      nodes: Int,
      settings: EngineSettings,
      cost: CostModel,
      naming: KeyRangeSql.Naming
  ): EngineStep =
    answer match
      case Left(_) => EngineStep.Done(EnginePlanning(None, Left("facts_unreadable")))
      case Right(FactsAnswer.Refused(code))    => EngineStep.Done(EnginePlanning(None, Left(code)))
      case Right(FactsAnswer.Described(facts)) =>
        PlanFacts.check(facts) match
          case Some(PlanFacts.TooDeep) =>
            EngineStep.Done(EnginePlanning(None, Left(PlanFacts.TooDeep)))
          case Some(_) => EngineStep.Done(EnginePlanning(None, Left("facts_unreadable")))
          case None if PlanFacts.tooLarge(facts) =>
            EngineStep.Done(EnginePlanning(None, Left(PlanFacts.TooLarge)))
          case None =>
            measured(facts, catalog, catalogAlias, snapshot, nodes, settings, cost, naming)

  private def measured(
      facts: PlanFacts,
      catalog: SplitCatalogReads,
      catalogAlias: String,
      snapshot: Long,
      nodes: Int,
      settings: EngineSettings,
      cost: CostModel,
      naming: KeyRangeSql.Naming
  ): EngineStep =
    val n = math.min(nodes, settings.maxWorkers)
    if n < 2 then EngineStep.Done(EnginePlanning(None, Left("nodes_busy")))
    else
      Leaves.measure(facts, catalog, catalogAlias, snapshot, n, settings) match
        case Left(reason)  => EngineStep.Done(EnginePlanning(None, Left(reason)))
        case Right(leaves) =>
          val read =
            KeyRangeSql.render(facts, KeyRanges.asks(facts, leaves, catalog, n, settings), naming)
          EngineStep.Measured(
            Prepared(facts, leaves, read.fold(Nil)(_._1), catalog, snapshot, n, settings, cost),
            read.map(_._2)
          )

  /** The second step: the facts' leaves narrowed to the key ranges `ranges` answers (by the ask's
    * position in `prepared.asks`, as [[KeyRangeSql.read]] answers), searched and judged, every read
    * of a fact keeping its ranges; one node's seconds and the bytes read are those of the
    * statement's own gets in the unnarrowed leaves (what one node reads,
    * [[Leaves.statementBytes]]), the plan's [[EnginePlan.readBytes]] those of the gets its plan
    * reaches in the narrowed leaves (what the distributed run reads, [[readBytes]]). With no range
    * it searches the leaves as measured and no read keeps anything. A key range never makes a plan
    * worse than none: when `ranges` holds one and the narrowed plan is refused (any reason) while
    * the plan with no range splits, it answers the plan with no range, exactly as
    * `finish(prepared, Map.empty)` answers it (no read keeping anything, its `readBytes` read in
    * the unnarrowed leaves), since the search prices the work after a narrowed read on DuckDB's
    * unnarrowed estimates and can then find one task cheapest, a graph no node runs. That answer
    * carries the narrowed plan's refusal as its `rangedRefusal`, so that the caller still reports
    * an `invalid_graph` only the ranges' keeps bring. When both are refused it answers the narrowed
    * plan's refusal. A failure of the catalog while narrowing is not an answer: it throws out of
    * [[Leaves.narrowed]], for the caller to map.
    */
  def finish(prepared: Prepared, ranges: Map[Int, KeyRange]): EnginePlanning =
    val ranged = finishWith(prepared, ranges)
    if ranges.isEmpty || ranged.outcome.isRight then ranged
    else
      val unranged = finishWith(prepared, Map.empty)
      if unranged.outcome.isRight then unranged.copy(rangedRefusal = ranged.outcome.left.toOption)
      else ranged

  /** The predicted seconds on one node: the statement's own gets as measured
    * ([[Leaves.statementBytes]]: a share's cover is a way to run the statement, not part of what
    * one node reads), before any key range, at the pool's rate. Every answer of [[finish]] for
    * `prepared` carries it, whatever the ranges.
    */
  def oneNodeSec(prepared: Prepared): Double =
    prepared.leaves.statementBytes(prepared.facts) / ShapeStats.Gib * prepared.cost.secPerGib

  /** [[finish]] over exactly `ranges`, with no key range fallback: the shares chosen as the
    * settings say ([[searchOver]]), each set searched over the narrowed leaves, and the chosen plan
    * judged. When it runs a share and is refused (any reason: a cover's stage can take a plan past
    * `maxStages`) while the plan with no share splits, that plan is the answer, carrying the chosen
    * plan's refusal as its `sharedRefusal`; when both are refused, the chosen plan's refusal is the
    * answer.
    */
  private def finishWith(prepared: Prepared, ranges: Map[Int, KeyRange]): EnginePlanning =
    val p       = prepared
    val oneNode = oneNodeSec(p)
    val byFact  = KeyRanges.byFact(p.asks, ranges)
    val keeps   = KeyRanges.keepsOf(byFact)
    val leaves  =
      Leaves.narrowed(p.facts, p.leaves, byFact, p.catalog, p.nodes, p.settings)
    def judged(s: Shared): Either[String, EnginePlan] =
      judge(
        p.facts,
        Assembly.graph(s.best.plan, s.ctes, keeps, s.shared),
        s.seconds,
        oneNode,
        p.settings,
        Assembly.plannedBytes(s.best.plan, s.ctes, keeps),
        readBytes(p.facts, leaves, s.shared)
      )
    val (outcome, sharedRefusal) = searchOver(p, leaves) match
      case Left(reason) => (Left(reason), None)
      case Right(c)     =>
        val chosen = judged(c.chosen)
        if chosen.isRight || c.chosen.shared.isEmpty then (chosen, None)
        else
          val unshared = judged(c.unshared)
          if unshared.isRight then (unshared, chosen.left.toOption) else (chosen, None)
    EnginePlanning(
      Some(oneNode),
      outcome,
      Some(p.leaves.statementBytes(p.facts)),
      sharedRefusal = sharedRefusal
    )

  /** The leaves [[finish]] searches over for `ranges`. A failure of the catalog throws, for the
    * caller to map.
    */
  def narrowedLeaves(prepared: Prepared, ranges: Map[Int, KeyRange]): Leaves =
    val p = prepared
    Leaves.narrowed(
      p.facts,
      p.leaves,
      KeyRanges.byFact(p.asks, ranges),
      p.catalog,
      p.nodes,
      p.settings
    )

  /** The statement's search over `leaves`: the shares it runs, chosen as the settings say
    * ([[Sharing.choose]]), each set priced by a search of its own, with the plan running no share
    * beside them. [[finish]] plans with it, and the planner trace (tests) reads the same searches.
    */
  private[engine] def searchOver(p: Prepared, leaves: Leaves): Either[String, Choice] =
    Sharing.choose(
      p.facts,
      p.settings.shareChoice,
      shared => new Search(p.facts, leaves, p.settings, p.cost, p.nodes, shared)
    )

  /** What follows assembly, in this order: too many stages; a graph of fewer than two stages
    * ([[StageGraph.tooFewStages]], which qod-node refuses), `one_node_cheaper` whatever it costs (a
    * plan of one stage is one node's own plan, and it can cost less than one node only when a key
    * range narrowed its fact); a graph that does not run the facts whole or breaks the graph's own
    * rules (a final stage that is not the last among them), `invalid_graph`; a plan no cheaper than
    * one node.
    */
  private[engine] def judge(
      facts: PlanFacts,
      graph: StageGraph,
      predictedSec: Double,
      oneNodeSec: Double,
      settings: EngineSettings,
      plannedBytes: Map[Int, Double],
      readBytes: Long
  ): Either[String, EnginePlan] =
    if graph.stages.size > settings.maxStages then Left("too_many_stages")
    else if StageGraph.tooFewStages(graph) then Left("one_node_cheaper")
    else if StageGraph.check(graph).isDefined || runsWhole(facts, graph).isDefined then
      Left("invalid_graph")
    else if predictedSec >= oneNodeSec then Left("one_node_cheaper")
    else Right(EnginePlan(graph, predictedSec, plannedBytes, readBytes))

  /** The operators a plan running the facts' shares `shared` (each one the facts offer) reaches:
    * the root's subtree, a materialized CTE contributing its body only, a consumer of a share in
    * `shared` its compensation instead (the consumer itself not reached), and a reference its CTE's
    * definition (a share's cover for a share's CTE). Assumes facts that keep [[PlanFacts.check]].
    */
  private[engine] def reached(facts: PlanFacts, shared: Iterable[Int]): Set[Int] =
    val replaced = shared
      .flatMap(facts.share(_).toList)
      .flatMap(_.consumers.map(c => c.op -> c.replacement))
      .toMap
    val found    = scala.collection.mutable.Set[Int]()
    val readCtes = scala.collection.mutable.Set[Int]()
    var pending  = List(facts.root)
    while pending.nonEmpty do
      val id = pending.head
      pending = pending.tail
      val op = facts.op(id)
      op.body match
        case _ if replaced.contains(id) => pending = replaced(id) :: pending
        case OpBody.MaterializedCte(_)  => pending = op.children(1) :: pending
        case OpBody.CteRef(cteId)       =>
          found += id
          if readCtes.add(cteId) then pending = facts.cteDefinition(cteId).toList ++ pending
        case _ =>
          found += id
          pending = op.children ++ pending
    found.toSet

  /** The bytes a plan running the facts' shares `shared` reads: those of the gets it [[reached]],
    * as `leaves` holds them (after pruning, and after the key ranges `leaves` were narrowed to). A
    * shared plan reads each chosen cover's gets in place of its consumers'.
    */
  private[engine] def readBytes(facts: PlanFacts, leaves: Leaves, shared: Iterable[Int]): Long =
    reached(facts, shared).iterator.flatMap(leaves.byOp.get).map(_.bytes).sum

  /** Whether `graph` runs the facts whole, as the first gap: every share it names is one the facts
    * offer; every operator the plan running those shares reaches ([[reached]]) runs in exactly one
    * stage whole, or partial in one stage and final in a later one; nothing else runs (no
    * materialized CTE, nor an operator of a definition no staged reference reads, nor a consumer of
    * a share the graph names); and each staged CTE reference reads, at its slot 0, an exchange fed
    * by the stage whose root is its CTE's definition. Assumes facts that keep [[PlanFacts.check]].
    */
  private[engine] def runsWhole(facts: PlanFacts, graph: StageGraph): Option[String] =
    graph.shared.find(facts.share(_).isEmpty) match
      case Some(id) => Some(s"the graph shares $id, which the facts do not offer")
      case None     => runsReached(facts, graph, reached(facts, graph.shared))

  /** [[runsWhole]] once the graph's shares are known to be the facts' own, `reached` the operators
    * its plan reaches.
    */
  private def runsReached(facts: PlanFacts, graph: StageGraph, reached: Set[Int]): Option[String] =
    def definitionOf(cteId: Int): Option[Int] = facts.cteDefinition(cteId)
    val runs                                  = graph.stages
      .flatMap(s => s.ops.map(o => o.op -> (o.mode, s.id)))
      .groupMap(_._1)(_._2)
    def once(uses: List[(OpMode, Int)]): Boolean = uses match
      case List((OpMode.Whole, _)) => true
      case List(_, _)              =>
        (for
          p <- uses.find(_._1 == OpMode.Partial)
          f <- uses.find(_._1 == OpMode.Final)
        yield f._2 > p._2).getOrElse(false)
      case _ => false
    def cteStaged(stage: Stage, ref: Int, cteId: Int): Boolean =
      stage.inputs.exists { i =>
        i.op == ref && i.slot == 0 && graph.exchanges.lift(i.exchange).exists { e =>
          graph.stages.lift(e.from).exists(from => definitionOf(cteId).contains(from.root))
        }
      }
    val refs = graph.stages.flatMap { s =>
      s.ops.flatMap { o =>
        facts.operators.lift(o.op).map(_.body).collect { case OpBody.CteRef(cteId) =>
          (s, o.op, cteId)
        }
      }
    }
    reached.toList.sorted
      .collectFirst {
        case op if !runs.get(op).exists(once) =>
          s"operator $op runs neither once whole nor as a partial and a later final"
      }
      .orElse(runs.keys.toList.sorted.collectFirst {
        case op if !reached(op) => s"operator $op runs although the statement does not reach it"
      })
      .orElse(refs.collectFirst {
        case (s, ref, cteId) if !cteStaged(s, ref, cteId) =>
          s"cte_ref $ref reads no stage running the definition of CTE $cteId"
      })
