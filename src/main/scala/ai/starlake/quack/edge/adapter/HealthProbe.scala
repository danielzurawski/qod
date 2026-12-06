package ai.starlake.quack.edge.adapter

import ai.starlake.quack.model.RunningNode
import ai.starlake.quack.route.NodeUnhealthy
import cats.effect.std.{Semaphore, Supervisor}
import cats.effect.{Fiber, IO, Resource}
import cats.syntax.all.*
import com.typesafe.scalalogging.LazyLogging

import java.util.concurrent.ConcurrentHashMap
import scala.concurrent.duration.{DurationInt, FiniteDuration}

/** `afterTick` receives, after every tick, the ids of the nodes that tick listed: the owner prunes
  * its per-node maps to them ([[EngineStatsTracker.retain]], [[SchemaInitFlags.retain]]). The probe
  * is the only writer of those maps and writes them for listed nodes only, so pruning to its own
  * list cannot drop a live node's entry, and it runs on every replica, so a node removed by a peer
  * leaves them too; a check still running when its node leaves the list can write it once more,
  * which the next tick prunes. Required: a probe whose maps are never pruned keeps every node it
  * ever saw.
  *
  * Checks run on fibers of their own, at most `maxConcurrent` at once, and at most one at a time
  * for a node's process, so a node that is slow to answer delays no other node's check and is not
  * asked again while its check is out. A check always ends by itself: every request it sends is
  * bounded by the node lease ([[QuackHttpAdapter.probe]], [[QuackHttpAdapter.systemRead]]), and
  * `pingFn` and `onHealthy` must keep to that.
  */
final class HealthProbe(
    tracker: NodeLoadTracker,
    pingFn: RunningNode => IO[ProbeVerdict],
    // Whether every node the backend starts carries a pid (QuackBackend.recordsPids): a failing node
    // whose row has none is then another runtime's leftover, and says so (NodeUnhealthy.leftover).
    recordsPids: Boolean,
    interval: FiniteDuration,
    afterTick: Set[String] => Unit,
    onHealthy: RunningNode => IO[Unit] = _ => IO.unit,
    maxConcurrent: Int = HealthProbe.MaxConcurrentChecks,
    firstCheckEvery: FiniteDuration = HealthProbe.FirstCheckEvery
) extends LazyLogging:

  /** The checks out now, by node id and process. */
  private val running = ConcurrentHashMap.newKeySet[(String, RunningNode.Process)]()

  /** [[start]], a node counting as listed while `nodes()` lists its process. */
  def start(nodes: () => List[RunningNode]): IO[Fiber[IO, Throwable, Unit]] =
    start(nodes, n => nodes().exists(_.sameProcessAs(n)))

  /** Starts a background fiber running two loops over `nodes()`, each check pushing its answer into
    * the tracker as measured on the node's process ([[NodeLoadTracker.probed]]): healthy, or
    * unhealthy with why ([[ProbeVerdict.cause]]), the local-files hold
    * ([[ProbeVerdict.localFilesHold]]) and the time of the answer.
    *
    *   - Every `interval`, a check of every node, which on a healthy answer goes on to `onHealthy`
    *     (e.g. the DuckDB engine-stats scrape; its errors are logged and never affect the health
    *     flag), then `afterTick`.
    *   - Every `firstCheckEvery`, a check of every node the tracker has no answer for as the
    *     process it runs as ([[NodeLoadTracker.awaitsCheck]]): a node just started or adopted, one
    *     a peer restarted elsewhere under the same id, every node when the manager starts. Routing
    *     holds such a node out until it is checked ([[NodeLoadTracker.snapshot]]), so it waits
    *     about this long rather than a whole `interval`. No `onHealthy`: the next tick runs it.
    *
    * A check asks `listed` whether its node still runs as the process it asks once it holds its
    * slot, and sends nothing when it does not: a check that waited for a slot while a peer moved
    * the node would otherwise spend it on a dead address. An answer is recorded only while `listed`
    * still says so: a peer can restart the node elsewhere under the same id while the probe of the
    * old address is out. The tracker drops it too when the new process was checked after that
    * lookup ([[NodeLoadTracker.probed]]'s `listedAt`), so an answer that was out across the move
    * cannot undo the new process's check, and a dropped answer runs no `onHealthy`. Errors from
    * `pingFn`, thrown or raised, are caught so a single bad node doesn't kill the loop or keep its
    * check marked as out, and so are `listed`'s, `afterTick`'s and a loop's own (a failing
    * `nodes()`): the loop logs them and goes on, and a loop that stops any other way than by cancel
    * is started again. Cancelling the fiber cancels the checks still out, each once its current
    * request ends. Returns the fiber so callers can cancel during shutdown.
    */
  def start(
      nodes: () => List[RunningNode],
      listed: RunningNode => Boolean
  ): IO[Fiber[IO, Throwable, Unit]] =
    (Supervisor[IO](await = false), Resource.eval(Semaphore[IO](maxConcurrent.toLong))).tupled.use {
      case (checks, slots) =>
        def launchAll(ns: List[RunningNode], followUp: Boolean): IO[Unit] =
          ns.traverse_(launch(checks, slots, _, listed, followUp))
        val tick: IO[Unit] =
          IO.delay(nodes()).flatMap { ns =>
            logger.debug(s"HealthProbe tick: ${ns.size} nodes")
            launchAll(ns, followUp = true) *>
              IO.delay(afterTick(ns.iterator.map(_.nodeId).toSet)).attempt.map {
                case Left(t)  => logger.warn(s"HealthProbe afterTick threw: ${t.getMessage}")
                case Right(_) => ()
              }
          }
        val firstChecks: IO[Unit] =
          IO.delay(nodes().filter(tracker.awaitsCheck)).flatMap(launchAll(_, followUp = false))
        (
          keepRunning("tick", tick, interval),
          keepRunning("first-check", firstChecks, firstCheckEvery)
        ).parTupled.void
    }.start

  /** `step` then a sleep of `every`, forever: a step's error is logged and the next one runs, and a
    * loop that ends anyway is logged and started again.
    */
  private def keepRunning(name: String, step: IO[Unit], every: FiniteDuration): IO[Unit] =
    val loop =
      (step.handleErrorWith(t =>
        IO.delay(logger.warn(s"HealthProbe $name failed: ${t.getMessage}"))
      ) *>
        IO.sleep(every)).foreverM
    def guarded: IO[Unit] =
      loop.handleErrorWith { t =>
        IO.delay(logger.error(s"HealthProbe $name loop stopped, starting it again: $t")) *>
          IO.sleep(every) *> guarded
      }
    guarded

  /** Starts a check of `n` on a fiber of `checks`, unless one of its process is out. It waits for
    * one of the `slots` before it sends anything.
    */
  private def launch(
      checks: Supervisor[IO],
      slots: Semaphore[IO],
      n: RunningNode,
      listed: RunningNode => Boolean,
      followUp: Boolean
  ): IO[Unit] =
    val key     = (n.nodeId, n.process)
    val release = IO.delay { running.remove(key); () }
    IO.uncancelable { _ =>
      IO.delay(running.add(key)).flatMap {
        case false => IO.unit
        case true  =>
          // Deferred, so a `pingFn` that throws as it builds its effect fails inside the check,
          // which then records it and is released like any other.
          checks
            .supervise(
              IO.defer(slots.permit.surround(check(n, listed, followUp))).guarantee(release)
            )
            .void
            .handleErrorWith(t =>
              release *> IO.delay(logger.warn(s"HealthProbe ${n.nodeId}: not started: $t"))
            )
      }
    }

  /** Visible for tests: one check of `n` as the loops run it, without `onHealthy`. */
  private[adapter] def checkOnce(n: RunningNode, listed: RunningNode => Boolean): IO[Unit] =
    check(n, listed, followUp = false)

  private def check(n: RunningNode, listed: RunningNode => Boolean, followUp: Boolean): IO[Unit] =
    // A lookup that fails counts as listed: the tracker keeps what it records as measured on the
    // process it asked, which routing never reads as another process's.
    def stillListed = IO.delay(listed(n)).handleError(_ => true)
    stillListed.flatMap {
      case false =>
        IO.delay(logger.debug(s"HealthProbe ${n.nodeId}: not sent, the node was placed again"))
      case true =>
        IO.defer(pingFn(n)).attempt.flatMap { result =>
          // The mark first: any other process measured after it was listed after this lookup.
          IO.delay(tracker.mark()).flatMap { listedAt =>
            stillListed.flatMap {
              case true  => record(n, result, followUp, listedAt)
              case false =>
                IO.delay(
                  logger.debug(s"HealthProbe ${n.nodeId}: dropped a result of a past placement")
                )
            }
          }
        }
    }

  private def record(
      n: RunningNode,
      result: Either[Throwable, ProbeVerdict],
      followUp: Boolean,
      listedAt: Long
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
            ProbeVerdict.localFilesHold(verdict),
            listedAt = listedAt,
            enforcing = ProbeVerdict.enforcing(verdict)
          )
        }.flatMap { recorded =>
          if ok && followUp && recorded then
            IO.defer(onHealthy(n)).attempt.map {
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
            Some(NodeUnhealthy.leftover(n, recordsPids).getOrElse(NodeUnhealthy.ProbeError)),
            listedAt = listedAt,
            enforcing = None
          )
          ()
        }

object HealthProbe:

  /** Checks out at once, each a blocking thread and a node connection at most. */
  val MaxConcurrentChecks: Int = 32

  /** How often the probe looks for nodes it has not checked yet as the process they run as. A look
    * reads the supervisor's node list and the tracker, both in memory.
    */
  val FirstCheckEvery: FiniteDuration = 250.millis
