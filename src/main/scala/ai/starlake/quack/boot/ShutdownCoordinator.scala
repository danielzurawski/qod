package ai.starlake.quack.boot

import ai.starlake.quack.edge.FlightEdgeServer
import ai.starlake.quack.edge.adapter.NodeLoadTracker
import ai.starlake.quack.ondemand.ha.HaCoordinator
import ai.starlake.quack.ondemand.module.ModuleEventBus
import ai.starlake.quack.ondemand.runtime.QuackBackend
import ai.starlake.quack.ondemand.state.{PatStore, PostgresControlPlaneStore, UserStore}
import ai.starlake.quack.ondemand.telemetry.{EventJournal, TelemetryStore}
import cats.effect.IO
import cats.effect.unsafe.implicits.global
import cats.syntax.foldable.*
import com.typesafe.scalalogging.LazyLogging

/** Manager teardown, extracted from Main.bootManager: the graceful cats-effect finalizer chain plus
  * the belt-and-braces JVM shutdown hook.
  *
  * The JVM hook is a FALLBACK, not a parallel teardown: when the JVM is told to exit (SIGTERM in
  * containers; user Ctrl-C at the terminal) we want every spawned child Quack node killed before we
  * let the process die, even if cats-effect's own cancellation finalizer never runs. The hook first
  * waits for `gracefulShutdown` (the finalizer chain) to terminate. Running both concurrently
  * killed nodes and closed the control-plane pools mid-drain, and let the not-yet-cancelled
  * reconcile fiber respawn "dead" nodes after the hook's cleanup - orphaning them past JVM exit.
  * The latch fires on any termination of the graceful chain (success, error, or cancellation); the
  * bounded wait keeps the hook a real backstop when the runtime is wedged. The hook's own cleanup
  * pass is idempotent so running it after a completed graceful chain stays safe.
  */
final class ShutdownCoordinator(
    edge: FlightEdgeServer,
    backend: QuackBackend,
    quackFrontDoor: Option[ai.starlake.quack.edge.quack.QuackFrontDoorServer] = None,
    coordinator: Option[HaCoordinator],
    eventJournal: EventJournal,
    telemetryStore: TelemetryStore,
    store: PostgresControlPlaneStore,
    userStore: UserStore,
    patStore: PatStore,
    catalogReaders: CatalogReaders,
    tracker: NodeLoadTracker,
    modules: List[ai.starlake.quack.spi.ManagerModule],
    moduleEventBus: ModuleEventBus,
    drainTimeoutSec: Int
) extends LazyLogging:

  private val gracefulDone = new java.util.concurrent.CountDownLatch(1)

  def installJvmHook(): Unit =
    val shutdownHook = new Thread(
      { () =>
        val finished =
          try
            gracefulDone.await(
              drainTimeoutSec.toLong + 15L,
              java.util.concurrent.TimeUnit.SECONDS
            )
          catch case _: InterruptedException => false
        if !finished then
          logger.warn(
            "shutdown hook: graceful shutdown did not finish in time; forcing teardown"
          )
        try edge.stop()
        catch case _: Throwable => ()
        try quackFrontDoor.foreach(_.stop())
        catch case _: Throwable => ()
        try backend.cleanup().unsafeRunSync()
        catch case _: Throwable => ()
          // Release the leader lock + LISTEN connection. Terminal +
          // idempotent; safe to run before the pools are drained.
        try coordinator.foreach(_.close())
        catch case _: Throwable => ()
          // Drain the audit event journal and close the telemetry store
          // before the control-plane pool shuts down.
        try eventJournal.drainNow()
        catch case _: Throwable => ()
        try telemetryStore.close()
        catch case _: Throwable => ()
          // Drain the JDBC connection pools. Both close()s are
          // idempotent + no-op if already closed.
        try store.close()
        catch case _: Throwable => ()
        try userStore.close()
        catch case _: Throwable => ()
        try patStore.close()
        catch case _: Throwable => ()
          // Stop the idle-eviction sweeper, then close every cached
          // catalog reader's Hikari pool.
        try catalogReaders.closeAllAndShutdown()
        catch case _: Throwable => ()
      },
      "qod-shutdown-hook"
    )
    Runtime.getRuntime.addShutdownHook(shutdownHook)

  /** In-flight work: statements a node still runs, plus FlightSQL calls still running (a statement
    * whose node answered can still be streaming its result).
    */
  private val inFlight: IO[Int] =
    IO.delay(tracker.snapshotAll.values.map(_.inFlight).sum + edge.callsInProgress)

  /** Graceful drain on cancellation, run once the duty fibers are cancelled: an HA leader releases
    * the leader lock first, so another replica takes over the duties while this one drains (#414);
    * then the FlightSQL edge refuses new calls while its running ones go on, the in-flight work is
    * awaited for up to `drainTimeoutSec` from this point (#413), then the edge stops; SPI modules
    * stop next (after the edge has drained but before the control-plane pools close, so a module's
    * stop can still reach its qodhosted_* tables; a stop failure is logged, not fatal), then child
    * Quack nodes get SIGTERM via `backend.cleanup()`. The native front door still stops at once,
    * closing its sessions' node connections (#221).
    */
  def gracefulShutdown: IO[Unit] =
    (ShutdownCoordinator
      .drainPhase(
        coordinator,
        stopIntake =
          IO.delay(logger.info("graceful shutdown: FlightSQL edge refusing new calls")) *>
            IO.delay(edge.refuseNewCalls()) *>
            IO.delay(quackFrontDoor.foreach(_.stop())) *>
            IO.delay(
              logger.info(
                s"graceful shutdown: awaiting in-flight statements (up to ${drainTimeoutSec}s)"
              )
            ),
        inFlight = inFlight,
        timeout = scala.concurrent.duration.DurationInt(drainTimeoutSec).seconds
      )
      .flatMap {
        case Some(left) =>
          IO.delay(
            logger.warn(
              s"graceful shutdown: $left statement(s) still in-flight " +
                s"after ${drainTimeoutSec}s; proceeding"
            )
          )
        case None => IO.unit
      } *>
      IO.delay(logger.info("graceful shutdown: stopping FlightSQL edge")) *>
      IO.delay(edge.stop()) *>
      IO.delay(logger.info("graceful shutdown: stopping modules")) *>
      modules.traverse_(m =>
        m.stop.handleErrorWith(t =>
          IO(logger.warn(s"module ${m.name}: stop failed: ${t.getMessage}"))
        )
      ) *>
      IO.delay(moduleEventBus.shutdown()) *>
      IO.delay(logger.info("graceful shutdown: stopping child Quack nodes")) *>
      backend.cleanup() *>
      IO.delay(logger.info("graceful shutdown: complete")))
      // Release the JVM shutdown hook whichever way the WHOLE chain
      // ends (success, error, cancellation); otherwise the hook's
      // fallback wait runs its full timeout before forcing teardown.
      .guaranteeCase(_ => IO.delay(gracefulDone.countDown()))

object ShutdownCoordinator extends LazyLogging:

  private val PollEvery = scala.concurrent.duration.DurationInt(200).millis

  /** The drain itself: release HA leadership, stop taking new work, then await the in-flight work.
    * Leadership goes first because nothing this replica still does needs it (its duty fibers and
    * its LISTEN loop are cancelled by then), while a drain holding it would leave the cluster with
    * no leader for as long as the drain lasts. Answers what was still in flight at the deadline, or
    * None once drained.
    */
  private[boot] def drainPhase(
      coordinator: Option[HaCoordinator],
      stopIntake: IO[Unit],
      inFlight: IO[Int],
      timeout: scala.concurrent.duration.FiniteDuration
  ): IO[Option[Int]] =
    releaseLeadership(coordinator) *> stopIntake *> awaitDrain(inFlight, timeout)

  private def releaseLeadership(coordinator: Option[HaCoordinator]): IO[Unit] =
    coordinator match
      case Some(c) =>
        IO.delay(
          if c.isLeader then logger.info("graceful shutdown: releasing HA leadership")
        ) *> IO.blocking(c.close())
      case None => IO.unit

  /** Poll `inFlight` until it reads 0 or `timeout` has passed. The deadline is read when the
    * returned IO runs, never when it is built: Main builds the shutdown chain at boot, and a
    * deadline taken then had passed for any manager up longer than the timeout, so the drain waited
    * for nothing (#413). Answers the count still in flight at the deadline, or None once drained.
    */
  private[boot] def awaitDrain(
      inFlight: IO[Int],
      timeout: scala.concurrent.duration.FiniteDuration,
      pollEvery: scala.concurrent.duration.FiniteDuration = PollEvery
  ): IO[Option[Int]] =
    IO.monotonic.flatMap { start =>
      val deadline              = start + timeout
      def tick: IO[Option[Int]] =
        inFlight.flatMap { n =>
          if n <= 0 then IO.pure(None)
          else
            IO.monotonic.flatMap { now =>
              if now >= deadline then IO.pure(Some(n))
              else IO.sleep(pollEvery) *> tick
            }
        }
      tick
    }
