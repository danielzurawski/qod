package ai.starlake.quack.split.engine

/** What a producer task said it sent: `rows` rows, `bytes` bytes (as DuckDB held them) to partition
  * `partition` of exchange `exchange`, `wire` of them on the wire (after compression; 0 for rows
  * that stayed on the node). One row of its answer, summed over its threads by the task's own SQL.
  */
final case class SentRows(exchange: Int, partition: Int, rows: Long, bytes: Long, wire: Long = 0L)

/** A run's progress over its [[Schedule]] (design: "Scheduling" and "The barrier"): the tasks done,
  * running and waiting, and the rows each node sent each partition (`sent`, by exchange, partition
  * and node) and the bytes each exchange received (`exchangeBytes`, as DuckDB held them, which the
  * run holds every gather closing a partial aggregate to: [[GatherGuard]]). A stage is ready once
  * every producer task of each exchange it reads has answered; the final stage is never handed out
  * here, the run relays it through the caller's door once [[remaining]] is empty. Each task runs
  * once: one that is running or done is never handed out again, so no node sends a partition the
  * same rows twice in a run, which its count, the sum of its tasks' answers, could not tell from
  * rows that arrived twice. Immutable: each step answers the next state.
  */
final case class RunState(
    schedule: Schedule,
    running: Set[(Int, Int)],
    done: Set[(Int, Int)],
    busy: Set[Int],
    sent: Map[(Int, Int, Int), Long],
    bytes: Long,
    exchangeBytes: Map[Int, Long]
):
  private def graph = schedule.graph

  /** Whether every task of stage `s` answered. */
  def complete(s: Int): Boolean = (0 until graph.stage(s).tasks).forall(t => done((s, t)))

  /** Whether stage `s` may start: every exchange it reads complete. */
  def ready(s: Int): Boolean =
    graph.stage(s).inputs.forall(i => complete(graph.exchange(i.exchange).from))

  /** The stages' tasks still to answer, the final stage's excepted. */
  def remaining: Int =
    graph.stages.filter(_.id != graph.finalStage).map(_.tasks).sum - done.size

  /** The next task node `n` may run, when it runs none of this run: the first waiting task pinned
    * to it of a ready stage, else the first waiting task of a ready stage that may run anywhere,
    * stage order first. None when it runs one, or when nothing it may run is ready.
    */
  def next(n: Int): Option[(Int, Int)] =
    if busy(n) then None
    else
      val waiting = for
        s <- graph.stages if s.id != graph.finalStage && ready(s.id)
        t <- 0 until s.tasks if !running((s.id, t)) && !done((s.id, t))
      yield (s.id, t)
      waiting
        .find((s, t) => schedule.pins(s)(t).contains(n))
        .orElse(waiting.find((s, t) => schedule.pins(s)(t).isEmpty))

  /** Task `(s, t)` started on node `n`. */
  def start(s: Int, t: Int, n: Int): RunState =
    copy(running = running + ((s, t)), busy = busy + n)

  /** Task `(s, t)` of node `n` answered `answer`, or Left when that answer is not one its stage can
    * give: an exchange the stage does not feed, a partition past its exchange's count, a negative
    * count, a partition twice.
    */
  def finish(s: Int, t: Int, n: Int, answer: List[SentRows]): Either[String, RunState] =
    val outputs = graph.stage(s).outputs.toSet
    val keys    = answer.map(r => (r.exchange, r.partition))
    val bad     = answer.exists(r =>
      !outputs(r.exchange) || r.partition < 0 ||
        r.partition >= graph.exchange(r.exchange).partitions ||
        r.rows < 0 || r.bytes < 0 || r.wire < 0
    )
    if bad || keys.distinct.size != keys.size then Left("a producer's answer")
    else
      Right(
        copy(
          running = running - ((s, t)),
          done = done + ((s, t)),
          busy = busy - n,
          sent = answer.foldLeft(sent)((m, r) =>
            m.updated(
              (r.exchange, r.partition, n),
              m.getOrElse((r.exchange, r.partition, n), 0L) + r.rows
            )
          ),
          bytes = bytes + answer.map(_.bytes).sum,
          exchangeBytes = answer.foldLeft(exchangeBytes)((m, r) =>
            m.updated(r.exchange, m.getOrElse(r.exchange, 0L) + r.bytes)
          )
        )
      )

  /** The nodes whose producer tasks answered for partition `p` of exchange `e`, in node order, each
    * with the rows its tasks sent there together (plan 4: a sender is a node, not a task).
    */
  def senders(e: Int, p: Int): List[(Int, Long)] =
    sent.collect { case ((`e`, `p`, n), rows) => n -> rows }.toList.sortBy(_._1)

  /** What task `t` of stage `s` reads: each exchange it reads once, partition `t` of a hash or
    * range exchange and the one partition of a broadcast or a gather, with the nodes that sent
    * there.
    */
  def reads(s: Int, t: Int): List[(Int, Int, List[(Int, Long)])] =
    graph
      .stage(s)
      .inputs
      .map(_.exchange)
      .distinct
      .sorted
      .map { e =>
        val p = if graph.exchange(e).kind.partitioned then t else 0
        (e, p, senders(e, p))
      }

object RunState:
  def start(schedule: Schedule): RunState =
    RunState(schedule, Set.empty, Set.empty, Set.empty, Map.empty, 0L, Map.empty)
