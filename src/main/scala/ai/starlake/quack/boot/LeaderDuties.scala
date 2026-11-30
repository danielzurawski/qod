package ai.starlake.quack.boot

import cats.effect.IO

/** The leader's duties (a single manager's at boot, the HA leader's once per leadership term), in
  * their one order:
  *   1. `bootstrap` (DemoBootstrapHook) writes the store directly, so it precedes `restore`;
  *   2. `restore` loads the store into the supervisor's caches;
  *   3. `provision` (ServeProvisionHook) creates through the supervisor, so it follows `restore`;
  *   4. `initDuckLake`, `discover` and `reconcile` then see what `provision` created: a new
  *      database is initialized and a new pool spawned in the same boot;
  *   5. `seedRevoked` reloads the revoked session ids.
  *
  * `prerequisites` are the steps periodic reconcile waits for in a term: on a stale cache it misses
  * pools, and before the DuckLake init it retries the pools of a blocked database. `discover` is
  * not one of them. Reconcile lists each pool's live nodes itself (`QuackBackend.liveNodeIds`,
  * failing open) and takes node rows and their tokens from the store, so it adopts nothing through
  * discovery. On Kubernetes discovery refills a token cache, removes old-named Secrets and warns
  * about missing ones; on a fleet it releases claims a crashed manager left, and a start of the
  * same node id replaces such a claim anyway.
  */
final case class LeaderDuties(prerequisites: IO[Unit], afterPrerequisites: IO[Unit])

object LeaderDuties:

  /** A restore that could not run now (`restore` answers false) fails the prerequisites: the steps
    * after it would act on a stale cache. A failing step fails as a [[LeaderDutyFailed]] that names
    * it.
    */
  def inOrder(
      bootstrap: IO[Unit],
      restore: IO[Boolean],
      provision: IO[Unit],
      initDuckLake: IO[Unit],
      discover: IO[Unit],
      reconcile: IO[Unit],
      seedRevoked: IO[Unit]
  ): LeaderDuties =
    val completeRestore = restore.flatMap(complete =>
      IO.raiseUnless(complete)(new IllegalStateException("deferred by a local mutation"))
    )
    LeaderDuties(
      prerequisites = named("bootstrap", bootstrap) *> named("restore", completeRestore) *>
        named("provision", provision) *> named("initDuckLake", initDuckLake),
      afterPrerequisites = named("discover", discover) *> named("reconcile", reconcile) *>
        named("seedRevoked", seedRevoked)
    )

  private def named(step: String, duty: IO[Unit]): IO[Unit] =
    duty.adaptError { case t => LeaderDutyFailed(step, t) }

/** A leader duty that failed, with the name of its step in [[LeaderDuties.inOrder]]. */
final case class LeaderDutyFailed(step: String, cause: Throwable)
    extends RuntimeException(
      s"$step: ${Option(cause.getMessage).getOrElse(cause.getClass.getName)}",
      cause
    )
