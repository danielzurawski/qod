package ai.starlake.quack.edge.quack

import ai.starlake.quack.edge.adapter.{
  EngineRows,
  NodeHold,
  NodeLoadTracker,
  QuackArrowImport,
  QuackNativeBridge,
  QuackTransport,
  SystemRows
}
import ai.starlake.quack.edge.authz.NodePrincipal
import ai.starlake.quack.model.RunningNode
import ai.starlake.quack.split.SplitDecider
import ai.starlake.quack.split.engine.{EngineNodes, EngineReasons, TaskAnswer, TaskBooking}
import cats.effect.{IO, Outcome, Resource}
import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.vector.ipc.ArrowReader

import scala.concurrent.duration.*

/** The node side of an engine run over the manager's raw Quack links ([[QuackNodeLink]]): idle
  * nodes claimed through the load tracker (`held`, which routing ignores), the manager's own
  * statements through the adapter, and each producer task on a cancelable link of its own.
  *
  * A task's link follows session handles of the task's principal (the caller with the task's stage
  * directive), one handle per task: the task's statement names every table in full and reads every
  * input through `qod_input`, so it needs no USE. Its answer (one row per exchange and partition it
  * fed) is decoded here through the native bridge, never relayed. The link heartbeats every third
  * of `nodeLeaseSec` while the task runs; a heartbeat not answered within its bound, or refused,
  * fails the task. On every end but a clean answer, a cancel included, the link sends a
  * CANCEL_REQUEST, then closes with a DISCONNECT, each bounded by [[QuackEngineNodes.EndWithin]];
  * the open is bounded by the lease. Nothing of a node's error leaves this class but its reason
  * ([[EngineReasons.ofTask]]). Once its link opened, each task is booked in its node's task
  * counters from its send to its answer ([[TaskBooking]]); a link that never opened books nothing,
  * and the CANCEL_REQUEST and DISCONNECT fall outside the booked time.
  */
final class QuackEngineNodes(
    tracker: NodeLoadTracker,
    authorizer: (RunningNode, NodePrincipal) => () => String,
    systemRows: (RunningNode, Option[String], String, FiniteDuration, Throwable => Unit) => IO[
      SystemRows
    ],
    transport: QuackTransport,
    stillServes: RunningNode => Boolean,
    nodeLeaseSec: Int,
    allocator: BufferAllocator,
    failureLog: SplitDecider.FailureLog
) extends EngineNodes:

  private val hello = QuackEngineNodes.hello(nodeLeaseSec)
  private val lease = nodeLeaseSec.seconds
  private val Cq    = 1L

  def claim(nodeId: String): Option[NodeHold] = tracker.tryClaimIdle(nodeId)

  def system(
      node: RunningNode,
      use: Option[String],
      sql: String,
      within: FiniteDuration
  ): IO[SystemRows] =
    systemRows(node, use, sql, within, e => failureLog("engine_system_call", e))

  def task(node: RunningNode, principal: NodePrincipal, sql: String): IO[TaskAnswer] =
    link(node, principal).use {
      case Left(_)  => IO.pure(TaskAnswer.Ended(EngineReasons.TaskFailed))
      case Right(l) =>
        TaskBooking
          .timed(ms => tracker.recordTask(node.nodeId, ms))(
            IO.race(heartbeats(l), collect(l, sql)).map(_.merge)
          )
          .guaranteeCase {
            case Outcome.Succeeded(answer) =>
              answer.flatMap {
                case TaskAnswer.Sent(_) => IO.unit
                case _                  => l.cancel(QuackEngineNodes.EndWithin)
              }
            case _ => l.cancel(QuackEngineNodes.EndWithin)
          }
    }

  private def collect(l: QuackNodeLink, sql: String): IO[TaskAnswer] =
    l.collect(sql, Cq, QuackEngineNodes.MaxAnswerBytes).map {
      case Left(LinkFailure.Permanent(message)) => answerOf(message)
      case Left(_)                              => TaskAnswer.Ended(EngineReasons.TaskFailed)
      case Right(Left(error))                   => answerOf(error)
      case Right(Right(messages))               =>
        decoded(messages).flatMap(EngineReasons.sent) match
          case Some(rows) => TaskAnswer.Sent(rows)
          case None       => TaskAnswer.Ended(EngineReasons.TaskFailed)
    }

  /** A task's error as its answer: DuckDB's interrupt a cancel, anything else a reason. */
  private def answerOf(message: String): TaskAnswer =
    if EngineReasons.interrupted(message) then TaskAnswer.Interrupted
    else TaskAnswer.Ended(EngineReasons.ofTask(message))

  /** The rows of a task's response messages (a PREPARE_RESPONSE, then FETCH_RESPONSEs). */
  private def decoded(
      messages: List[Array[Byte]]
  ): Option[List[List[ai.starlake.quack.edge.adapter.EngineCell]]] =
    val readers = scala.collection.mutable.ListBuffer.empty[ArrowReader]
    try
      messages.foreach { m =>
        readers += QuackArrowImport.importStream(allocator, QuackNativeBridge.extractArrowStream(m))
      }
      EngineRows.readAll(readers.toList).toOption
    catch
      case scala.util.control.NonFatal(e) =>
        failureLog("engine_task_answer", e)
        None
    finally readers.foreach(r => scala.util.Try(r.close()))

  /** A cancelable link to `node`, its handles `principal`'s. The open is bounded by the lease; the
    * close by [[QuackEngineNodes.EndWithin]].
    */
  private def link(
      node: RunningNode,
      principal: NodePrincipal
  ): Resource[IO, Either[LinkFailure, QuackNodeLink]] =
    Resource.makeFull[IO, Either[LinkFailure, QuackNodeLink]](poll =>
      poll(
        QuackNodeLink
          .open(
            transport,
            node,
            hello,
            QuackWire.InvalidIndex,
            authorizer(node, principal),
            NodeHold.none,
            () => stillServes(node),
            cancelable = true
          )
          .map(_.map(_._1))
          .timeoutTo(
            lease,
            IO.pure(Left(LinkFailure.Transient("no answer to the connection request")))
          )
      )
    )(
      _.fold(
        _ => IO.unit,
        _.close().timeoutTo(QuackEngineNodes.EndWithin, IO.unit).handleError(_ => ())
      )
    )

  /** The link's liveness while its task runs: a beat [[QuackEngineNodes.beatEvery]] after the
    * previous one answered, each bounded by [[QuackEngineNodes.beatBound]]. The first beat not
    * answered in time, or refused, ends the task as failed; it never ends otherwise.
    */
  private def heartbeats(l: QuackNodeLink): IO[TaskAnswer] =
    val every = QuackEngineNodes.beatEvery(lease)
    val bound = QuackEngineNodes.beatBound(lease)
    (IO.sleep(every) *>
      l.heartbeat()
        .timeoutTo(bound, IO.pure(Left(LinkFailure.Transient("no answer to a heartbeat"))))
        .map(_.isRight))
      .iterateWhile(identity)
      .as(TaskAnswer.Ended(EngineReasons.TaskFailed))

object QuackEngineNodes:

  /** The most bytes of a task's answer the manager reads: a few rows per exchange and partition. */
  val MaxAnswerBytes: Long = 4L * 1024 * 1024

  /** The least interval between two heartbeats of a link: below any lease. */
  val MinBeatEvery: FiniteDuration = 250.millis

  /** What a heartbeat's bound leaves of the lease after the interval: the next beat's way there. */
  val BeatSlack: FiniteDuration = 50.millis

  /** The least bound of a heartbeat. */
  val MinBeatBound: FiniteDuration = 100.millis

  /** The interval between a link's heartbeats at `lease`: a third of it, at least [[MinBeatEvery]].
    */
  def beatEvery(lease: FiniteDuration): FiniteDuration = (lease / 3).max(MinBeatEvery)

  /** One heartbeat's bound at `lease`: the lease less [[beatEvery]] and [[BeatSlack]], at least
    * [[MinBeatBound]].
    */
  def beatBound(lease: FiniteDuration): FiniteDuration =
    (lease - beatEvery(lease) - BeatSlack).max(MinBeatBound)

  /** The bound of a link's CANCEL and of its DISCONNECT. */
  val EndWithin: FiniteDuration = 2.seconds

  /** The hello of a manager link: protocol 3, the manager's lease. */
  def hello(nodeLeaseSec: Int): QuackWire.ConnectionRequest =
    QuackWire.ConnectionRequest(
      "",
      "v2.0.1",
      "qod-manager",
      QuackFrontDoor.ProtocolVersion,
      QuackFrontDoor.ProtocolVersion,
      "qod-engine",
      nodeLeaseSec.toLong
    )
