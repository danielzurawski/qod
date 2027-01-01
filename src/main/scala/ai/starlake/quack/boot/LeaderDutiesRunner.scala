package ai.starlake.quack.boot

import cats.effect.IO
import com.typesafe.scalalogging.LazyLogging
import io.micrometer.core.instrument.{Gauge, MeterRegistry}

import java.util.concurrent.atomic.{AtomicLong, AtomicReference}
import scala.concurrent.duration.FiniteDuration

/** Runs the [[LeaderDuties]] once per leadership term. `term` is the replica's current term of the
  * node leadership of its release (`HaCoordinator.nodeLeaderTerm`), None while it follows. A
  * replica that is demoted and wins the lock again is in a new term, so it runs the duties again.
  * `wake` ends the HA refresh loop's wait when the replica wins a lock.
  */
final class LeaderDutiesRunner private (
    term: () => Option[Long],
    highlyAvailable: Boolean,
    wake: LeaderWake
) extends LazyLogging:

  private val prerequisitesDoneFor = new AtomicLong(0L)
  // How many of the prerequisites, from the first, completed in a term: a retry tick of that term
  // resumes after them. A step that completed is not run again in its term: `bootstrap` would take
  // a newer restore mark, and a restore the snapshot refresh completed since the first mark would
  // no longer count (see LeaderDuties.inOrder).
  private val prerequisiteSteps = new AtomicReference(StepsDone(term = 0L, count = 0))
  private val dutiesDoneFor     = new AtomicLong(0L)
  private val failedTicks       = new AtomicReference(FailedTicks(term = 0L, count = 0))

  /** The reconcile gate: this replica leads and the [[LeaderDuties.prerequisites]] completed for
    * its current term. It does not wait for the rest of the duties, so a failing later step does
    * not stop the periodic healing of every pool, and the DuckLake inits, a later step, hold back
    * only the pools of the databases they have not reached yet (`PoolSupervisor.reconcile`).
    */
  def reconcileMayRun: Boolean = term().contains(prerequisitesDoneFor.get())

  /** This replica leads and the [[LeaderDuties.prerequisites]] of its current term have not
    * completed, so periodic reconcile waits.
    */
  def reconcileWaiting: Boolean = term().exists(_ != prerequisitesDoneFor.get())

  /** Registers `qod_ha_reconcile_waiting` (1 while [[reconcileWaiting]], else 0) and
    * `qod_ha_leader_term` (this replica's current term, 0 while it follows; a single manager's is
    * 1), both read on each scrape. A term is this replica's own count of the times it won the node
    * lock since it started, so two replicas' terms are not comparable.
    */
  def bindMetrics(registry: MeterRegistry): Unit =
    Gauge
      .builder(
        LeaderDutiesRunner.ReconcileWaitingMetric,
        () => java.lang.Double.valueOf(if reconcileWaiting then 1.0 else 0.0): Number
      )
      .description(
        "1 while this replica leads and the prerequisites of its current term's leader duties, " +
          "which periodic reconcile waits for, have not completed, else 0"
      )
      .register(registry)
    Gauge
      .builder(
        LeaderDutiesRunner.LeaderTermMetric,
        () => java.lang.Long.valueOf(term().getOrElse(0L)): Number
      )
      .description(
        "This replica's current node leadership term (how many times it has won its node lock " +
          "since it started; not comparable across replicas), 0 while it follows"
      )
      .register(registry)

  /** A single manager runs the duties before its listeners are up, so dead nodes are respawned
    * before the edge serves; a step that fails there fails the boot, nothing retries it (the log
    * line, shared with HA, still reads "retried next tick"). An HA replica only runs `replicaSync`:
    * a fleet claim waits for the server's heartbeat, which reaches a manager only through the REST
    * listener, so its duties run in [[refreshLoop]] once that listener is up.
    */
  def beforeServe(duties: LeaderDuties, replicaSync: IO[Unit]): IO[Unit] =
    if highlyAvailable then replicaSync else forCurrentTerm(duties)

  /** The leadership is read on every tick, the first one as soon as the loop starts, so a replica
    * that leads runs the duties at once. A tick comes every `period`, and at once when the replica
    * wins the lock (`wake`), so a promoted replica runs its new term's duties without waiting for
    * the period; a promotion while a run is in progress gets one more tick right after it. A
    * failure is logged and the next tick retries the steps the term has not completed: a failed
    * prerequisite and the ones after it (never one that completed in the term), or, once the
    * prerequisites completed, every later step. While the prerequisites fail, reconcile waits: the
    * first failed tick of a term logs an ERROR, as the default log level shows nothing below it,
    * each later one a WARN, and every [[LeaderDutiesRunner.StalledAfterTicks]] consecutive ones in
    * the same term an ERROR.
    */
  def refreshLoop(duties: LeaderDuties, refresh: IO[Unit], period: FiniteDuration): IO[Unit] =
    (IO.delay(wake.take()) *> forCurrentTerm(duties).handleError(_ => ()) *> refresh *>
      wake.await(period)).foreverM.void

  /** One run of the duties for the current term `t`. Before each step it checks that `t` is still
    * the current term (a demoted replica's is None, one that won the lock again is in a later term)
    * and stops the run there when it is not, with one INFO naming the term and the step it did not
    * start, so a replica demoted while a long step runs (a DuckLake init) starts no later step for
    * the term it lost; the next term runs them all again. A single manager's term never changes.
    * The prerequisites resume at the first one that has not completed in `t`
    * ([[prerequisiteSteps]]).
    */
  private def forCurrentTerm(duties: LeaderDuties): IO[Unit] =
    IO.defer(term() match
      case Some(t) if dutiesDoneFor.get() != t =>
        val inTerm: () => Boolean = () => term().contains(t)
        val prerequisites         =
          if prerequisitesDoneFor.get() == t then IO.pure(true)
          else
            val done = prerequisiteSteps.get() match
              case StepsDone(`t`, count) => count
              case _                     => 0
            IO.delay(prerequisiteSteps.set(StepsDone(t, done))) *>
              inOrder(
                t,
                inTerm,
                duties.prerequisites.drop(done),
                completed = () =>
                  // Counted for term `t` only: a later term's run may have reset the count.
                  prerequisiteSteps.updateAndGet(s =>
                    if s.term == t then s.copy(count = s.count + 1) else s
                  )
                  ()
              )
                .onError(e => IO.delay(prerequisitesFailed(t, e)))
                .flatTap(ran => IO.delay(if ran then prerequisitesCompleted(t)))
        prerequisites.flatMap(ran =>
          if !ran then IO.unit
          else
            inOrder(t, inTerm, duties.afterPrerequisites, completed = () => ())
              .onError(e =>
                IO.delay(
                  logger.warn(
                    s"ha: the leader duty ${stepOf(e)} failed in term $t; retried next tick"
                  )
                )
              )
              .flatMap(ran => IO.delay(if ran then dutiesDoneFor.set(t)))
        )
      case _ => IO.unit)

  /** Runs `steps` one after the other while term `t` lasts, calling `completed` after each step
    * that completed: true when every step ran, false when the run stopped before one because the
    * term ended.
    */
  private def inOrder(
      t: Long,
      inTerm: () => Boolean,
      steps: List[LeaderDuty],
      completed: () => Unit
  ): IO[Boolean] =
    steps match
      case Nil          => IO.pure(true)
      case step :: rest =>
        IO.defer(
          if inTerm() then
            step.run(inTerm) *> IO.delay(completed()) *> inOrder(t, inTerm, rest, completed)
          else
            IO.delay(
              logger.info(
                s"ha: term $t ended while its leader duties ran; the leader duty " +
                  s"'${step.step}' and the ones after it did not start"
              )
            ).as(false)
        )

  private def prerequisitesFailed(t: Long, e: Throwable): Unit =
    val count =
      failedTicks.updateAndGet(f => FailedTicks(t, if f.term == t then f.count + 1 else 1)).count
    val waits =
      s"ha: reconcile waits in term $t: the leader duty ${stepOf(e)} failed (tick $count); " +
        "retried next tick"
    if count % LeaderDutiesRunner.StalledAfterTicks == 0 then
      logger.error(
        s"ha: reconcile stalled in term $t: the leader duty ${stepOf(e)} failed on $count " +
          "consecutive ticks; retried next tick",
        e
      )
    else if count == 1 then logger.error(waits, e)
    else logger.warn(waits)

  private def prerequisitesCompleted(t: Long): Unit =
    prerequisitesDoneFor.set(t)
    val before = failedTicks.getAndSet(FailedTicks(t, 0))
    if before.term == t && before.count > 0 then
      logger.info(
        s"ha: reconcile open in term $t after ${before.count} failed ticks of the leader duties"
      )

  private def stepOf(e: Throwable): String = e match
    case LeaderDutyFailed(step, cause) =>
      s"'$step' (${Option(cause.getMessage).getOrElse(cause.getClass.getName)})"
    case other => s"(${Option(other.getMessage).getOrElse(other.getClass.getName)})"

/** The consecutive failed ticks of the prerequisites in one term. */
private final case class FailedTicks(term: Long, count: Int)

/** How many prerequisites, from the first, completed in one term. */
private final case class StepsDone(term: Long, count: Int)

object LeaderDutiesRunner:

  /** Ten ticks of the HA refresh loop: about five minutes at its default 30 s
    * (`QOD_TOPOLOGY_REFRESH_SEC`).
    */
  val StalledAfterTicks: Int = 10

  val ReconcileWaitingMetric: String = "qod_ha_reconcile_waiting"
  val LeaderTermMetric: String       = "qod_ha_leader_term"

  /** A single manager leads in one term for its whole life and runs no refresh loop, so nothing
    * wakes it.
    */
  def singleManager: LeaderDutiesRunner =
    new LeaderDutiesRunner(() => Some(1L), false, new LeaderWake)

  /** `wake` is the one the coordinator signals when it wins the lock. */
  def highlyAvailable(term: () => Option[Long], wake: LeaderWake): LeaderDutiesRunner =
    new LeaderDutiesRunner(term, true, wake)
