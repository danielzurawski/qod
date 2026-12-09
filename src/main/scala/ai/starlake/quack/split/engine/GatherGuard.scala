package ai.starlake.quack.split.engine

/** Holds a run's gathers to what the plan priced them at. A gather's reader is one task, so a
  * gather far past its price means the plan was chosen for work it does not have: that task would
  * do alone what the plan meant to spread. TPC-DS q67 at scale factor 1000: its rollup, split at
  * its finest grouping and priced at [[CostModel.AssumedGroups]], planned 0.12 GiB for the gather
  * and sent about 80 GiB, and its one final task outlasted the whole statement on one node. The run
  * ends at the first producer answer that takes a gather past its [[limit]], and the statement runs
  * on one node (`gather_overrun`, which cools the shape).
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

  /** The share of the statement's bytes read (its files' bytes after pruning) any gather may hold:
    * past it, the one task reading the gather holds a large share of the statement's whole input. A
    * gather of narrow keys that do not shrink (TPC-DS q97) stays well under it and keeps its gain.
    */
  val ReadShare: Double = 0.25

  /** The most bytes (as DuckDB holds them) a gather planned at `planned` bytes may receive, in a
    * statement that reads `bytesRead` bytes of files.
    */
  def limit(planned: Double, bytesRead: Long): Double =
    math.max(FloorBytes.toDouble, math.max(planned * Slack, bytesRead * ReadShare))

  /** The first gather of `graph`, by id, whose producers sent past its [[limit]]: `sent` is what
    * they reported so far, by exchange ([[RunState.exchangeBytes]]). A gather `planned` holds no
    * figure for (one a CTE definition feeds) is never judged, nor is any gather when the bytes read
    * are unknown, nor a hash, range or broadcast exchange.
    */
  def overrun(
      graph: StageGraph,
      planned: Map[Int, Double],
      bytesRead: Option[Long],
      sent: Map[Int, Long]
  ): Option[Int] =
    bytesRead.flatMap { read =>
      graph
        .exchangesOf(ExchangeKind.Gather)
        .map(_.id)
        .find(e => planned.get(e).exists(p => sent.getOrElse(e, 0L).toDouble > limit(p, read)))
    }
