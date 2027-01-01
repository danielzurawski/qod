package ai.starlake.quack.boot

import ai.starlake.quack.ondemand.ha.HaCoordinator
import cats.effect.{IO, Resource}
import com.typesafe.scalalogging.LazyLogging
import io.micrometer.core.instrument.MeterRegistry

import scala.concurrent.duration.FiniteDuration

/** The manager's HA composition, shared by Main and its wiring spec. The coordinator and runner
  * share one wake, so acquiring the lock starts the new term's duties without waiting for the
  * topology refresh interval. The duties and the reconcile gate follow the node leadership of this
  * release; the purge of the shared store follows the one manager leadership (see HaCoordinator).
  * Supervisor and store operations are supplied as effects: exercising this wiring needs a real
  * coordinator, but no listeners or worker processes.
  */
final class HaRuntimeWiring private (
    val coordinator: Option[HaCoordinator],
    runner: LeaderDutiesRunner
) extends LazyLogging:

  def bindMetrics(registry: MeterRegistry): Unit = runner.bindMetrics(registry)

  /** Builds the duties once: their bootstrap restore mark must survive a retry. The same replica
    * sync runs before serving and on every HA refresh; only the current leader purges expired
    * denylist rows on a refresh. A single manager runs its duties before serving instead.
    */
  def prepare(
      bootstrap: IO[Unit],
      restoreMark: IO[Long],
      restore: Long => IO[Boolean],
      provision: IO[Unit],
      planDuckLakeInit: IO[Unit],
      initDuckLake: (() => Boolean) => IO[Unit],
      discover: IO[Unit],
      reconcile: IO[Unit],
      seedRevoked: IO[Unit],
      restoreReplica: IO[Unit],
      purgeExpiredRevoked: IO[Unit],
      reconcileLoop: (() => Boolean) => IO[Unit],
      refreshPeriod: FiniteDuration
  ): HaRuntimeWiring.Runtime =
    val duties = LeaderDuties.inOrder(
      bootstrap = bootstrap,
      restoreMark = restoreMark,
      restore = restore,
      provision = provision,
      planDuckLakeInit = planDuckLakeInit,
      initDuckLake = initDuckLake,
      discover = discover,
      reconcile = reconcile,
      seedRevoked = seedRevoked
    )
    val replicaSync = restoreReplica *> seedRevoked
    val beforeServe = IO.blocking(coordinator.foreach(_.tickNow())) *>
      runner.beforeServe(
        duties,
        IO.delay {
          if coordinator.exists(_.leadsNodes) then
            logger.info("ha: leading at boot; leader duties run once REST is up")
          else logger.info("ha: booting as follower; leader owns bootstrap/init/reconcile")
        } *> replicaSync
      )
    val refresh = (replicaSync *> IO.defer {
      if coordinator.exists(_.isLeader) then purgeExpiredRevoked else IO.unit
    }).handleErrorWith(t =>
      IO.delay(logger.warn(s"ha refresh: pass failed, continuing: ${t.getMessage}"))
    )
    // Keep the callback live: capturing reconcileMayRun's value here strands a follower after
    // promotion, or lets a demoted replica keep reconciling.
    val reconcilePasses = IO.defer(reconcileLoop(() => runner.reconcileMayRun))
    val coordinatorLoop = coordinator.fold(IO.unit)(_.loop)
    val refreshLoop     =
      coordinator.fold(IO.unit)(_ => runner.refreshLoop(duties, refresh, refreshPeriod))
    new HaRuntimeWiring.Runtime(beforeServe, reconcilePasses, coordinatorLoop, refreshLoop)

object HaRuntimeWiring:

  /** The factory receives the acquisition callback so it cannot wire a different wake to the
    * coordinator. None selects single-manager boot and leaves both HA loops inactive.
    */
  def apply(buildCoordinator: (() => Unit) => Option[HaCoordinator]): HaRuntimeWiring =
    val wake        = new LeaderWake
    val coordinator = buildCoordinator(() => wake.signal())
    val runner      = coordinator.fold(LeaderDutiesRunner.singleManager)(c =>
      LeaderDutiesRunner.highlyAvailable(() => c.nodeLeaderTerm, wake)
    )
    new HaRuntimeWiring(coordinator, runner)

  final class Runtime private[HaRuntimeWiring] (
      val beforeServe: IO[Unit],
      reconcileLoop: IO[Unit],
      coordinatorLoop: IO[Unit],
      refreshLoop: IO[Unit]
  ):

    /** Start after the listeners are up: a fleet leader's duties may need server heartbeats. All
      * three fibers are canceled on release, including a partial startup. The coordinator starts
      * first so that it stops last: release ends the reconcile loop, then the refresh loop, and
      * only then the coordinator, so this replica keeps renewing its lock while either still runs
      * leader work. Stopped first, its lease would lapse under a pass in flight and another replica
      * could take the lead meanwhile. The manager's shutdown coordinator still owns closing the HA
      * JDBC session.
      */
    def background: Resource[IO, Unit] =
      for
        _ <- Resource.make(coordinatorLoop.start)(_.cancel)
        _ <- Resource.make(refreshLoop.start)(_.cancel)
        _ <- Resource.make(reconcileLoop.start)(_.cancel)
      yield ()
