package ai.starlake.quack.split.engine

/** Holds a run's gathers that close a partial aggregate to what the plan priced them at: the
  * aggregate split at its finest grouping, its partials gathered into the one task that runs the
  * final. That reader is one task, so such a gather far past its price means the plan was chosen
  * for work it does not have: that task would do alone what the plan meant to spread. A gather of a
  * result its producer runs whole (a join, a filter, a projection, a final already spread) is never
  * judged. TPC-DS q67 at scale factor 1000: its rollup, split at its finest grouping and priced at
  * [[CostModel.AssumedGroups]], planned 0.12 GiB for the gather and sent about 80 GiB, and its one
  * final task outlasted the whole statement on one node. The run ends at the first producer answer
  * that takes such a gather past its [[limit]], logged at WARN, and the statement runs on one node
  * (`gather_overrun`, which cools the shape).
  */
object GatherGuard:

  /** How far past its planned bytes a gather may grow: only a misestimate is judged, never a gather
    * the planner priced large and chose anyway.
    */
  val Slack: Double = 8

  /** What any gather may hold: a small gather is never worth a rerun. A constant, not
    * `broadcastMaxBytes` (its default), so a profile that shrinks broadcasts does not shrink it.
    */
  val FloorBytes: Long = 1L << 30

  /** The share of the bytes the distributed plan reads (its files' bytes after pruning and after
    * its key ranges, [[EnginePlan.readBytes]]) any gather may hold: past it, the one task reading
    * the gather holds a large share of the run's whole input. A gather of narrow keys that do not
    * shrink (TPC-DS q97) stays well under it and keeps its gain. Not the statement's unnarrowed
    * bytes ([[EnginePlanning.bytesRead]]): a key range keeping a quarter of a fact or less would
    * put that share past everything the run reads, and the guard would never end it.
    */
  val ReadShare: Double = 0.25

  /** The most bytes (as DuckDB holds them) a gather planned at `planned` bytes may receive, in a
    * plan that reads `bytesRead` bytes of files (after pruning and after its key ranges).
    */
  def limit(planned: Double, bytesRead: Long): Double =
    math.max(FloorBytes.toDouble, math.max(planned * Slack, bytesRead * ReadShare))

  /** A gather past its limit: what its producers sent so far against the limit they passed. */
  final case class Overrun(exchange: Int, sent: Long, limit: Double)

  /** The first gather of `graph` closing a partial aggregate, by id, whose producers sent past its
    * [[limit]], with what they sent and that limit: `sent` is what they reported so far, by
    * exchange ([[RunState.exchangeBytes]]). Only a gather whose producing stage's root runs in
    * [[OpMode.Partial]] is judged: never one whose producer's root runs whole, nor one `planned`
    * holds no figure for (one a CTE definition feeds), nor any gather when the bytes read are
    * unknown, nor a hash, range or broadcast exchange. `bytesRead` is what the plan reads, after
    * its key ranges ([[EnginePlan.readBytes]]).
    */
  def overrun(
      graph: StageGraph,
      planned: Map[Int, Double],
      bytesRead: Option[Long],
      sent: Map[Int, Long]
  ): Option[Overrun] =
    bytesRead.flatMap { read =>
      graph
        .exchangesOf(ExchangeKind.Gather)
        .filter(closesPartial(graph, _))
        .flatMap(e =>
          planned.get(e.id).map(p => Overrun(e.id, sent.getOrElse(e.id, 0L), limit(p, read)))
        )
        .find(o => o.sent.toDouble > o.limit)
    }

  /** Whether `e`'s producing stage runs its root as an aggregate's partial. */
  private def closesPartial(graph: StageGraph, e: Exchange): Boolean =
    val producer = graph.stage(e.from)
    producer.ops.exists(o => o.op == producer.root && o.mode == OpMode.Partial)
