package ai.starlake.quack.edge.adapter

import ai.starlake.quack.model.RunningNode
import ai.starlake.quack.route.NodeUnhealthy
import cats.effect.{Fiber, IO}
import cats.syntax.foldable.*
import com.typesafe.scalalogging.LazyLogging

import scala.concurrent.duration.FiniteDuration

/** `afterTick` receives, after every tick, the ids of the nodes that tick listed (and pinged): the
  * owner prunes its per-node maps to them ([[EngineStatsTracker.retain]],
  * [[SchemaInitFlags.retain]]). The probe is the only writer of those maps and writes them for
  * listed nodes only (the loop's, and [[checkNow]]'s, which checks nodes listed under the same
  * ids), so pruning to its own list cannot drop a live node's entry, and it runs on every replica,
  * so a node removed by a peer leaves them too. Required: a probe whose maps are never pruned keeps
  * every node it ever saw.
  */
final class HealthProbe(
    tracker: NodeLoadTracker,
    pingFn: RunningNode => IO[ProbeVerdict],
    // Whether every node the backend starts carries a pid (QuackBackend.recordsPids): a failing node
    // whose row has none is then another runtime's leftover, and says so (NodeUnhealthy.leftover).
    recordsPids: Boolean,
    interval: FiniteDuration,
    afterTick: Set[String] => Unit,
    onHealthy: RunningNode => IO[Unit] = _ => IO.unit
) extends LazyLogging:

  /** [[start]], a node counting as listed while `nodes()` lists its process. */
  def start(nodes: () => List[RunningNode]): IO[Fiber[IO, Throwable, Unit]] =
    start(nodes, n => nodes().exists(_.sameProcessAs(n)))

  /** Starts a background fiber that, every `interval`, queries `nodes()` and pings each, pushing
    * the result into the tracker as measured on the node's process ([[NodeLoadTracker.probed]]):
    * healthy, or unhealthy with why ([[ProbeVerdict.cause]]), the local-files hold
    * ([[ProbeVerdict.localFilesHold]]) and the time of the answer. An answer is recorded only while
    * `listed` says its node still runs as the process it asked: a peer can restart the node
    * elsewhere under the same id while the probe of the old address is out. A node that pings
    * healthy then gets `onHealthy` (e.g. the DuckDB engine-stats scrape); its errors are logged and
    * never affect the health flag. Errors from `pingFn` are caught so a single bad node doesn't
    * kill the loop, and so are `listed`'s, `afterTick`'s and the tick's own (a failing `nodes()`):
    * the loop logs them and goes on. Returns the fiber so callers can cancel during shutdown /
    * scale-down.
    */
  def start(
      nodes: () => List[RunningNode],
      listed: RunningNode => Boolean
  ): IO[Fiber[IO, Throwable, Unit]] =
    val tick: IO[Unit] =
      IO.delay(nodes())
        .flatMap { ns =>
          logger.debug(s"HealthProbe tick: ${ns.size} nodes")
          ns.traverse_(check(_, listed, followUp = true)) *>
            IO.delay(afterTick(ns.iterator.map(_.nodeId).toSet)).attempt.map {
              case Left(t)  => logger.warn(s"HealthProbe afterTick threw: ${t.getMessage}")
              case Right(_) => ()
            }
        }
        .handleErrorWith(t => IO.delay(logger.warn(s"HealthProbe tick failed: ${t.getMessage}"))) *>
        IO.sleep(interval)
    tick.foreverM.void.start

  /** Checks `ns` now, outside the loop, and records each answer as [[start]]'s loop does, without
    * `onHealthy`, which the next tick runs. For the nodes a peer restarted as another process: this
    * replica reads them as not checked ([[NodeLoadTracker.snapshot]]) until its probe asks the new
    * process, and the loop may be busy with other nodes.
    */
  def checkNow(ns: List[RunningNode], listed: RunningNode => Boolean): IO[Unit] =
    ns.traverse_(check(_, listed, followUp = false))

  private def check(n: RunningNode, listed: RunningNode => Boolean, followUp: Boolean): IO[Unit] =
    pingFn(n).attempt.flatMap { result =>
      // A lookup that fails records the answer anyway: the tracker keeps it as measured on the
      // process it asked, which routing never reads as another process's.
      IO.delay(listed(n)).handleError(_ => true).flatMap {
        case true  => record(n, result, followUp)
        case false =>
          IO.delay(logger.debug(s"HealthProbe ${n.nodeId}: dropped a result of a past placement"))
      }
    }

  private def record(
      n: RunningNode,
      result: Either[Throwable, ProbeVerdict],
      followUp: Boolean
  ): IO[Unit] =
    result match
      case Right(verdict) =>
        val ok = verdict.healthy
        IO.delay {
          logger.debug(s"HealthProbe ${n.nodeId} -> healthy=$ok")
          val failure = ProbeVerdict
            .cause(n, verdict)
            .map(c => NodeUnhealthy.leftover(n, recordsPids).getOrElse(c))
          tracker.probed(
            n,
            System.currentTimeMillis(),
            failure,
            ProbeVerdict.localFilesHold(verdict)
          )
        } *> {
          if ok && followUp then
            onHealthy(n).attempt.map {
              case Left(t) =>
                logger.debug(s"HealthProbe ${n.nodeId} onHealthy threw: ${t.getMessage}")
              case Right(_) => ()
            }
          else IO.unit
        }
      case Left(t) =>
        IO.delay {
          logger.warn(s"HealthProbe ${n.nodeId} pingFn threw: ${t.getMessage}")
          tracker.probed(
            n,
            System.currentTimeMillis(),
            Some(NodeUnhealthy.leftover(n, recordsPids).getOrElse(NodeUnhealthy.ProbeError))
          )
        }
