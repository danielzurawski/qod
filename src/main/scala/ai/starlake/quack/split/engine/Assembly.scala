package ai.starlake.quack.split.engine

import scala.collection.mutable

/** Cuts the planner's chosen plan into stages: every [[PNode.Move]] closes the stage below it into
  * a stage of its own, feeding an exchange its parent's stage reads; every CTE definition a
  * reference reads is one stage, feeding one exchange per distribution its readers ask for. Stage
  * ids are in graph order (each stage after the stages it reads), the final stage last. Every read
  * of a get carries the keeps the planner found for it.
  */
object Assembly:

  /** The stage graph of `root`, every read of get `op` keeping `keeps(op)` (none for a get `keeps`
    * does not name), running the facts' shares `shared`: the shares the search that built `root`
    * ran, whose covers `ctes` defines and whose compensations `root` reads in their consumers'
    * places. A cover is a CTE definition, staged as one.
    */
  def graph(
      root: PNode,
      ctes: Map[Int, CteDef],
      keeps: Map[Int, List[KeepSpec]],
      shared: Set[Int]
  ): StageGraph =
    built(root, ctes, keeps).result().copy(shared = shared.toList.sorted)

  /** The bytes the planner priced each exchange of [[graph]]'s answer at, by exchange id: every
    * exchange a [[PNode.Move]] closes (a broadcast [[graph]] turns into a gather keeps its figure).
    * An exchange a CTE definition feeds has none. Built as [[graph]] builds, with the same `keeps`,
    * so the ids are the graph's (the keeps only fill the reads; no id depends on them).
    */
  def plannedBytes(
      root: PNode,
      ctes: Map[Int, CteDef],
      keeps: Map[Int, List[KeepSpec]]
  ): Map[Int, Double] =
    built(root, ctes, keeps).planned.toMap

  private def built(root: PNode, ctes: Map[Int, CteDef], keeps: Map[Int, List[KeepSpec]]): Builder =
    val b = new Builder(ctes, keeps)
    b.stage(root, 1)
    b

  private final case class Open(
      id: Int,
      root: Int,
      tasks: Int,
      ops: List[StageOp],
      reads: List[StageRead],
      inputs: List[StageInput]
  )

  private final class Builder(ctes: Map[Int, CteDef], keeps: Map[Int, List[KeepSpec]]):
    private val stages      = mutable.ArrayBuffer[Open]()
    private val exchanges   = mutable.ArrayBuffer[Exchange]()
    private val cteStages   = mutable.Map[Int, Int]()
    private val cteExchange = mutable.Map[(Int, ExchangeKind, List[ExchangeKey], Int), Int]()
    val planned             = mutable.Map[Int, Double]()

    /** Builds the stage running `plan` in `tasks` tasks after every stage it reads; its id. */
    def stage(plan: PNode, tasks: Int): Int =
      val ops                                                 = mutable.ListBuffer[StageOp]()
      val reads                                               = mutable.ListBuffer[StageRead]()
      val inputs                                              = mutable.ListBuffer[StageInput]()
      def walk(node: PNode, parent: Option[(Int, Int)]): Unit =
        node match
          case PNode.Op(op, mode, children) =>
            ops += StageOp(op, mode)
            // A loop, not a foreach: one frame per plan level (see PlanFacts.MaxDepth for the
            // stack a plan as deep as the bound needs).
            var rest = children
            var slot = 0
            while rest.nonEmpty do
              walk(rest.head, Some(op -> slot))
              rest = rest.tail
              slot += 1
          case PNode.Read(get, cut) =>
            ops += StageOp(get, OpMode.Whole)
            reads += StageRead(get, cut.map(_.spec), keeps.getOrElse(get, Nil))
          case PNode.Move(kind, keys, partitions, belowTasks, below, bytes, cut, _) =>
            val (op, slot) = parent.getOrElse(sys.error("an exchange with no operator above it"))
            val from       = stage(below, belowTasks)
            val ex         = exchange(kind, from, keys, partitions, cut)
            planned(ex) = bytes
            inputs += StageInput(ex, op, slot)
          case PNode.CteRead(ref, cteId, kind, keys, partitions, _) =>
            val d    = ctes(cteId)
            val from = cteStages.getOrElseUpdate(cteId, stage(d.alt.plan, d.tasks))
            val ex   = cteExchange.getOrElseUpdate(
              (cteId, kind, keys, partitions),
              exchange(kind, from, keys, partitions, None)
            )
            ops += StageOp(ref, OpMode.Whole)
            inputs += StageInput(ex, ref, 0)
      walk(plan, None)
      val id = stages.size
      stages += Open(
        id,
        rootOf(plan),
        tasks,
        ops.sortBy(_.op).toList,
        reads.sortBy(_.op).toList,
        inputs.toList
      )
      inputs.map(_.exchange).distinct.foreach { e =>
        exchanges(e) = exchanges(e).copy(readers = exchanges(e).readers :+ id)
      }
      id

    private def exchange(
        kind: ExchangeKind,
        from: Int,
        keys: List[ExchangeKey],
        partitions: Int,
        cut: Option[ExchangeCut]
    ): Int =
      val id = exchanges.size
      exchanges += Exchange(id, kind, from, keys, partitions, Nil, cut)
      id

    private def rootOf(plan: PNode): Int =
      plan match
        case PNode.Op(op, _, _)                => op
        case PNode.Read(get, _)                => get
        case PNode.CteRead(ref, _, _, _, _, _) => ref
        case _: PNode.Move                     => sys.error("a stage whose root is an exchange")

    def result(): StageGraph =
      // A broadcast every reader of which runs one task is a gather.
      exchanges.indices.foreach { e =>
        val x = exchanges(e)
        if x.kind == ExchangeKind.Broadcast && x.readers.forall(stages(_).tasks == 1) then
          exchanges(e) = x.copy(kind = ExchangeKind.Gather)
      }
      val outputs = exchanges.toList.groupMap(_.from)(_.id)
      val built   = stages.toList.map { s =>
        Stage(s.id, s.root, s.tasks, s.ops, s.reads, s.inputs, outputs.getOrElse(s.id, Nil))
      }
      StageGraph(built, exchanges.toList, built.size - 1, Nil)
