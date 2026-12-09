package ai.starlake.quack.split.engine

import ai.starlake.quack.edge.FlightSqlRouter
import ai.starlake.quack.edge.adapter.{EngineCell, NodeHold, SystemRows}
import ai.starlake.quack.edge.authz.NodePrincipal
import ai.starlake.quack.model.RunningNode
import cats.effect.IO

import scala.concurrent.duration.FiniteDuration

/** How a producer task ended: what it sent (one row per exchange and partition it fed), why the run
  * cannot go on ([[EngineReasons.ofTask]]), or a cancel of its statement on the node
  * ([[EngineReasons.interrupted]]), which ends the run as a kill does: never a failed task, never
  * run again.
  */
enum TaskAnswer:
  case Sent(rows: List[SentRows])
  case Ended(reason: String)
  case Interrupted

/** The node side of a run ([[ai.starlake.quack.edge.quack.QuackEngineNodes]] in production). */
trait EngineNodes:

  /** An idle node of the pool, held for the run; None when it runs anything. */
  def claim(nodeId: String): Option[NodeHold]

  /** One statement of the manager's own on `node`, as the system principal, after `use` on the same
    * connection when set: the writer, an exchange's open and close.
    */
  def system(
      node: RunningNode,
      use: Option[String],
      sql: String,
      within: FiniteDuration
  ): IO[SystemRows]

  /** A producer task: `sql` on `node` as `principal`, the caller holding the task's stage
    * directive. Runs until it answers; cancel it to stop it, which cancels the node's statement.
    */
  def task(node: RunningNode, principal: NodePrincipal, sql: String): IO[TaskAnswer]

/** Why a run ends before its answer, besides the decider's reasons: the run's fallback reasons,
  * which history and `qod_split_fallback_total` read.
  */
object EngineReasons:
  val TaskFailed         = "task_failed"
  val TaskRefused        = "task_refused"
  val ExchangeIncomplete = "exchange_incomplete"
  val ExchangeSendFailed = "exchange_send_failed"
  val ExchangeType       = "exchange_type"
  val NoExchange         = "no_exchange"
  val ExchangeOpen       = "exchange_open_failed"
  val PlanDrift          = "plan_drift"

  /** A call past its own bound (the writer's, an open's): load, which cools nothing. */
  val Timeout = "timeout"

  /** `QOD_ENGINE_RUN_TIMEOUT_SEC` spent before the answer's first byte: the run itself too slow,
    * which cools the shape, since its next run would spend the same time before its rerun.
    */
  val RunTimeout = "run_timeout"

  /** A gather past its limit ([[GatherGuard]]): its one-task reader would do far more than the plan
    * was chosen for. Cools the shape, since its next run would pay its producers' time again before
    * its rerun.
    */
  val GatherOverrun = "gather_overrun"

  /** Whether a node's error text is DuckDB's interrupt: a cancel of the statement on its node,
    * which a send blocked on a peer surfaces too (plan 4: a cancelled send stays an interrupt,
    * never `exchange_send_failed`). Read on the text's prefix, the exception type the wire carries
    * ([[ai.starlake.quack.edge.quack.QuackWire.decodeErrorText]]).
    */
  def interrupted(message: String): Boolean =
    Option(message).exists(_.startsWith("INTERRUPT Error:"))

  /** A node's error text for a stage task as a reason. The exchange's own refusals first, as they
    * read `QoD: ` too: a lost or short stream, a failed send (any receiver refusal, `QoD: exchange
    * stream refused: ...`, a peer that does not answer on its derived exchange port, or a
    * credential that expired, all after `QoD: exchange_send_failed: <node>: `), a column the
    * exchange cannot carry, a node without the exchange. Each is read on its prefix, right after
    * DuckDB's `<type> Error: `: plan 4's texts are plain, never DuckDB's JSON. Then a refusal of
    * the caller's statement (`task_refused`, never a denial), anything else `task_failed`. An
    * interrupt is no reason ([[interrupted]]). The text is read here only, never shown or logged.
    */
  def ofTask(message: String): String =
    val m    = Option(message).getOrElse("")
    val text = afterType(m)
    if text.startsWith("QoD: exchange_incomplete") then ExchangeIncomplete
    else if text.startsWith("QoD: exchange_send_failed: ") then ExchangeSendFailed
    else if text.startsWith("QoD: qod_exchange_send cannot carry a column of type ") then
      ExchangeType
    else if text.startsWith("QoD: no_exchange") then NoExchange
    else if FlightSqlRouter.isNodeRefusal(m, verifiedUnavailable = false) then TaskRefused
    else TaskFailed

  /** `m` past DuckDB's `<type> Error: ` (a type holds no colon), or `m` itself without one. */
  private def afterType(m: String): String =
    val i = m.indexOf(" Error: ")
    if i > 0 && !m.substring(0, i).contains(':') then m.substring(i + " Error: ".length) else m

  /** A producer task's rows as [[SentRows]], or None when one is not `(exchange, partition, rows,
    * bytes, wire)` of five integers, the ids within an int.
    */
  def sent(rows: List[List[EngineCell]]): Option[List[SentRows]] =
    val read = rows.map {
      case List(
            EngineCell.Num(e),
            EngineCell.Num(p),
            EngineCell.Num(n),
            EngineCell.Num(b),
            EngineCell.Num(w)
          ) if e.isValidInt && p.isValidInt =>
        Some(SentRows(e.toInt, p.toInt, n, b, w))
      case _ => None
    }
    if read.contains(None) then None else Some(read.flatten)
