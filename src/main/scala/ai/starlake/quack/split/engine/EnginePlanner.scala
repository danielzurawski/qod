package ai.starlake.quack.split.engine

import ai.starlake.quack.split.{ShapeStats, SplitCatalogReads}

/** A distributed plan: its stage graph, the seconds the cost model predicts for it, and the bytes
  * it priced each exchange at by exchange id ([[Assembly.plannedBytes]]; none for an exchange a CTE
  * definition feeds), which the run holds every gather closing a partial aggregate to
  * ([[GatherGuard]]).
  */
final case class EnginePlan(graph: StageGraph, predictedSec: Double, plannedBytes: Map[Int, Double])

/** The planner's answer: the predicted seconds on one node (None when the statement's tables could
  * not be measured), the bytes its gets read after pruning (None likewise), and the plan, or why
  * there is none: a refusal code of the facts, `facts_unreadable` (an answer that could not be
  * read, or facts that break the format's invariants), `plan_too_deep` (operators or column lineage
  * deeper than [[PlanFacts.MaxDepth]]), `facts_too_large` (text past [[PlanFacts.MaxTextBytes]], or
  * a join past [[PlanFacts.MaxJoinConditions]] conditions), `nodes_busy`, `unknown_size`,
  * `multi_catalog`, `delim_join`, `no_plan`, `too_many_stages`, `invalid_graph` (a graph breaking
  * the format's rules or not running the facts whole) or `one_node_cheaper`. Each is a refusal: the
  * statement stays on one node.
  */
final case class EnginePlanning(
    oneNodeSec: Option[Double],
    outcome: Either[String, EnginePlan],
    bytesRead: Option[Long] = None
)

/** The distributed SELECT engine's planner (design: distributed SELECT engine, "Planner"). */
object EnginePlanner:

  /** Plans `answer` (the facts call's answer, read by [[PlanFacts.read]]) on `nodes` idle nodes of
    * the pool, the gets measured in `catalog` at `snapshot`. Facts that break [[PlanFacts.check]]
    * are `facts_unreadable` (or `plan_too_deep`), however they were built. A failure of the catalog
    * is not an answer: it throws out of [[Leaves.measure]], for the caller to map.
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
    answer match
      case Left(_)                             => EnginePlanning(None, Left("facts_unreadable"))
      case Right(FactsAnswer.Refused(code))    => EnginePlanning(None, Left(code))
      case Right(FactsAnswer.Described(facts)) =>
        PlanFacts.check(facts) match
          case Some(PlanFacts.TooDeep)           => EnginePlanning(None, Left(PlanFacts.TooDeep))
          case Some(_)                           => EnginePlanning(None, Left("facts_unreadable"))
          case None if PlanFacts.tooLarge(facts) => EnginePlanning(None, Left(PlanFacts.TooLarge))
          case None => planChecked(facts, catalog, catalogAlias, snapshot, nodes, settings, cost)

  private def planChecked(
      facts: PlanFacts,
      catalog: SplitCatalogReads,
      catalogAlias: String,
      snapshot: Long,
      nodes: Int,
      settings: EngineSettings,
      cost: CostModel
  ): EnginePlanning =
    val n = math.min(nodes, settings.maxWorkers)
    if n < 2 then EnginePlanning(None, Left("nodes_busy"))
    else
      Leaves.measure(facts, catalog, catalogAlias, snapshot, n, settings) match
        case Left(reason)  => EnginePlanning(None, Left(reason))
        case Right(leaves) =>
          val oneNode = leaves.bytesRead / ShapeStats.Gib * cost.secPerGib
          val search  = new Search(facts, leaves, settings, cost, n)
          val outcome = search.run().flatMap { (best, ctes) =>
            val graph     = Assembly.graph(best.plan, ctes)
            val predicted = search.total(best)
            judge(
              facts,
              graph,
              predicted,
              oneNode,
              settings,
              Assembly.plannedBytes(best.plan, ctes)
            )
          }
          EnginePlanning(Some(oneNode), outcome, Some(leaves.bytesRead))

  /** What follows assembly, in this order: too many stages, a graph that does not run the facts
    * whole or breaks the graph's own rules, a plan no cheaper than one node.
    */
  private[engine] def judge(
      facts: PlanFacts,
      graph: StageGraph,
      predictedSec: Double,
      oneNodeSec: Double,
      settings: EngineSettings,
      plannedBytes: Map[Int, Double]
  ): Either[String, EnginePlan] =
    if graph.stages.size > settings.maxStages then Left("too_many_stages")
    else if StageGraph.check(graph).isDefined || runsWhole(facts, graph).isDefined then
      Left("invalid_graph")
    else if predictedSec >= oneNodeSec then Left("one_node_cheaper")
    else Right(EnginePlan(graph, predictedSec, plannedBytes))

  /** Whether `graph` runs the facts whole, as the first gap: every operator the statement reaches
    * runs in exactly one stage whole, or partial in one stage and final in a later one; nothing
    * else runs (no materialized CTE, nor an operator of a definition no staged reference reads);
    * and each staged CTE reference reads, at its slot 0, an exchange fed by the stage whose root is
    * its CTE's definition. The operators reached are the root's subtree, a materialized CTE
    * contributing its body only, and a reference its CTE's definition. Assumes facts that keep
    * [[PlanFacts.check]].
    */
  private[engine] def runsWhole(facts: PlanFacts, graph: StageGraph): Option[String] =
    def definitionOf(cteId: Int): Option[Int] = facts.cteOf(cteId).map(_.children.head)
    val reached                               = scala.collection.mutable.Set[Int]()
    val readCtes                              = scala.collection.mutable.Set[Int]()
    var pending                               = List(facts.root)
    while pending.nonEmpty do
      val id = pending.head
      pending = pending.tail
      val op = facts.op(id)
      op.body match
        case OpBody.MaterializedCte(_) => pending = op.children(1) :: pending
        case OpBody.CteRef(cteId)      =>
          reached += id
          if readCtes.add(cteId) then pending = definitionOf(cteId).toList ++ pending
        case _ =>
          reached += id
          pending = op.children ++ pending
    val runs = graph.stages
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
