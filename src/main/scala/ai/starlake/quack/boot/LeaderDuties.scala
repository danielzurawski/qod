package ai.starlake.quack.boot

import cats.effect.IO

import java.util.concurrent.atomic.AtomicReference

/** The leader's duties (a single manager's at boot, the HA node leader's once per leadership term),
  * in their one order. Under HA each node protocol has its own node leader, so while two releases
  * share the control plane two replicas run them. Their order:
  *   1. `bootstrap` (DemoBootstrapHook) writes the store directly, so it precedes `restore`;
  *   2. `restore` loads the store into the supervisor's caches;
  *   3. `provision` (ServeProvisionHook) creates through the supervisor, so it follows `restore`;
  *   4. `planDuckLakeInit`, `initDuckLake`, `discover` and `reconcile` then see what `provision`
  *      created: a new database is initialized and a new pool spawned in the same boot;
  *   5. `seedRevoked` reloads the revoked session ids.
  *
  * `prerequisites` are the steps periodic reconcile waits for in a term: on a stale cache it misses
  * pools. They end with `planDuckLakeInit`, which only lists the databases whose DuckLake init this
  * term still owes. `initDuckLake` runs those inits once the gate is open, and the supervisor holds
  * back the pools of each listed database until an init of its row's current configuration ran
  * (before it, the pools of a database the init would block would be retried). The inits run one at
  * a time, so a slow catalog holds back its own pools and those of every database planned after it
  * until its init ends. `discover` is not a prerequisite either. Reconcile lists each pool's live
  * nodes itself (`QuackBackend.liveNodeIds`, failing open) and takes node rows and their tokens
  * from the store, so it adopts nothing through discovery. On Kubernetes discovery refills a token
  * cache, removes per-pool Secrets no pod reads and warns about missing ones; on a fleet it
  * releases claims a crashed manager left, and a start of the same node id replaces such a claim
  * anyway, except an earlier release's on an upgraded server, which reconcile releases too.
  *
  * Each step is a [[LeaderDuty]] of its own, so that [[LeaderDutiesRunner]] can stop a run between
  * two of them once the term it started in has ended.
  */
final case class LeaderDuties(
    prerequisites: List[LeaderDuty],
    afterPrerequisites: List[LeaderDuty]
)

/** One step of the [[LeaderDuties]]. `body` is handed the run's term check, true while the term the
  * run started in is still this replica's current one: a step that loops over many items (the
  * DuckLake inits, one database at a time) reads it between items and stops once it is false.
  */
final case class LeaderDuty(step: String, body: (() => Boolean) => IO[Unit]):

  /** Runs the step; a failure fails as a [[LeaderDutyFailed]] that names it. */
  def run(inTerm: () => Boolean): IO[Unit] =
    IO.defer(body(inTerm)).adaptError { case t => LeaderDutyFailed(step, t) }

object LeaderDuty:

  /** A step that runs to its end once started. */
  def of(step: String, duty: IO[Unit]): LeaderDuty = LeaderDuty(step, _ => duty)

object LeaderDuties:

  /** The `bootstrap` step takes `restoreMark` once `bootstrap` completed
    * (`PoolSupervisor.restoreMark`) and keeps it for the `restore` step, which answers whether the
    * caches now hold the store as it was at that mark or later (`PoolSupervisor.tryRestoreSince`):
    * a restore another path completed counts when it read the store after the mark, never one that
    * read it before, as bootstrap writes the store outside the versions lock. A restore that did
    * not (`restore` answers false) fails the prerequisites: the steps after it would act on a stale
    * cache. The runner records each prerequisite that completed in a term and resumes a retry tick
    * at the first one that did not ([[LeaderDutiesRunner]]), so a retried `restore` reuses the
    * term's mark and is met by a restore the snapshot refresh completed after it; only a new term
    * runs `bootstrap` again, which takes a new mark. A failing step fails as a [[LeaderDutyFailed]]
    * that names it. `initDuckLake` is handed the run's term check ([[LeaderDuty]]).
    */
  def inOrder(
      bootstrap: IO[Unit],
      restoreMark: IO[Long],
      restore: Long => IO[Boolean],
      provision: IO[Unit],
      planDuckLakeInit: IO[Unit],
      initDuckLake: (() => Boolean) => IO[Unit],
      discover: IO[Unit],
      reconcile: IO[Unit],
      seedRevoked: IO[Unit]
  ): LeaderDuties =
    // The mark of the last bootstrap step that completed. The runner runs `restore` only after
    // a `bootstrap` that completed in the same term, and each `bootstrap` clears the mark before
    // it starts, so `restore` always reads its own term's mark.
    val mark             = new AtomicReference[Option[Long]](None)
    val bootstrapAndMark =
      IO.delay(mark.set(None)) *> bootstrap *> restoreMark.flatMap(m => IO.delay(mark.set(Some(m))))
    val completeRestore = IO.delay(mark.get()).flatMap {
      case None    => IO.raiseError(new IllegalStateException("bootstrap took no restore mark"))
      case Some(m) =>
        restore(m).flatMap(complete =>
          IO.raiseUnless(complete)(new IllegalStateException("deferred by a local mutation"))
        )
    }
    LeaderDuties(
      prerequisites = List(
        LeaderDuty.of("bootstrap", bootstrapAndMark),
        LeaderDuty.of("restore", completeRestore),
        LeaderDuty.of("provision", provision),
        LeaderDuty.of("planDuckLakeInit", planDuckLakeInit)
      ),
      afterPrerequisites = List(
        LeaderDuty("initDuckLake", initDuckLake),
        LeaderDuty.of("discover", discover),
        LeaderDuty.of("reconcile", reconcile),
        LeaderDuty.of("seedRevoked", seedRevoked)
      )
    )

/** A leader duty that failed, with the name of its step in [[LeaderDuties.inOrder]]. */
final case class LeaderDutyFailed(step: String, cause: Throwable)
    extends RuntimeException(
      s"$step: ${Option(cause.getMessage).getOrElse(cause.getClass.getName)}",
      cause
    )
