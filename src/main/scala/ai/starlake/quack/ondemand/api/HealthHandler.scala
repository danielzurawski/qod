package ai.starlake.quack.ondemand.api

import ai.starlake.quack.model.{RunningNode, StatementKind}
import ai.starlake.quack.ondemand.{PoolState, PoolSupervisor}
import ai.starlake.quack.ondemand.state.OtherServing
import ai.starlake.quack.route.{NodeLoad, RoleMatcher}
import cats.effect.IO
import com.typesafe.scalalogging.LazyLogging
import sttp.model.StatusCode

import java.util.concurrent.atomic.{AtomicBoolean, AtomicReference}
import scala.concurrent.duration.FiniteDuration
import scala.util.control.NonFatal

/** `servesPool` is asked by [[readyNodes]] once the database answers (see [[NodeReadiness]] and
  * [[ReleaseTakeover]]).
  */
final class HealthHandler(
    sup: PoolSupervisor,
    dbHealthy: () => Boolean,
    servesPool: () => Boolean
):

  private def snapshot: HealthResponse =
    val pools = sup.list()
    HealthResponse("ok", pools.size, pools.map(_.size).sum)

  /** Liveness probe: always 200 while the JVM is alive. No Postgres gate. */
  def health: IO[Either[StatusCode, HealthResponse]] = IO.delay(Right(snapshot))

  /** Readiness probe: 503 until Postgres is reachable. Anyone can call it, and `dbHealthy` can wait
    * on the database, so it runs off the compute threads.
    */
  def ready: IO[Either[StatusCode, HealthResponse]] = readyIf(dbHealthy())

  /** [[ready]], and 503 also while no pool can take a query. */
  def readyNodes: IO[Either[StatusCode, HealthResponse]] = readyIf(dbHealthy() && servesPool())

  private def readyIf(ok: => Boolean): IO[Either[StatusCode, HealthResponse]] = IO.blocking {
    if ok then Right(snapshot)
    else Left(StatusCode.ServiceUnavailable)
  }

/** Whether at least one pool in use can take a query: one with a node routing can pick
  * ([[NodeLoad.routable]]), a suspended one, which a query wakes, or one woken less than `wakeHold`
  * ago, which holds its queries until its node serves. With no pool in use the answer is yes.
  */
final class NodeReadiness(
    sup: PoolSupervisor,
    loadOf: RunningNode => NodeLoad,
    wakeHold: FiniteDuration
):

  def servesPool(): Boolean =
    val inUse = sup.list().filter(NodeReadiness.inUse(sup, _))
    inUse.isEmpty || inUse.exists { p =>
      p.suspended || sup.wokenWithin(p.key, wakeHold) || p.nodes.exists(n => loadOf(n).routable)
    }

object NodeReadiness:

  /** A pool queries are meant to reach: enabled, its tenant too, with a target over zero. */
  def inUse(sup: PoolSupervisor, pool: PoolState): Boolean =
    !pool.disabled && pool.distribution.total > 0 && !sup.tenantDisabled(pool.key.tenant)

object ReleaseTakeover:

  /** What other managers serve. Without HA there is none: a manager upgraded in place is the only
    * one, and the rows an earlier release left are not served by anyone.
    */
  def servedByOthers(
      ha: Boolean,
      read: () => Map[String, OtherServing]
  ): () => Map[String, OtherServing] =
    () => if ha then read() else Map.empty

  /** Whether presence can be trusted. It says something about other managers only, so without HA
    * nothing waits for it.
    */
  def presenceSettled(ha: Boolean, read: () => Boolean): () => Boolean = () => !ha || read()

/** Whether this manager serves: `serves` holds, and it has taken over from the other releases
  * sharing the control plane, so that an upgrade may stop them. Taken over is: every pool in use
  * and not suspended has as many routable nodes of this release for reads, and for writes, as the
  * others serve (`otherServing`, by pool id, with the stored target), its target at most. It is
  * judged only while `serves` holds, and once met it stays so for the life of the process.
  *
  * The answer is final, and one census can mislead: a late heartbeat hides a node that serves, a
  * node this replica counts has just stopped, a presence row is about to be renewed. So once the
  * census named a pool, serving or not, every check has to say yes for `steadyNanos` before it
  * counts, and that time starts again when the others have a new node: it may not count as serving
  * yet. A manager that never saw another release does not wait. Presence says nothing right after a
  * break in this manager's own writes, so none counts until `settled`, asked again after the
  * census.
  *
  * Anyone can call the probe asking, so `otherServing` is read by one caller at a time, about once
  * per `ttlNanos` ([[CachedCheck]]). A read that fails, or a pool this replica has not restored
  * yet, is not taken over.
  */
final class ReleaseTakeover(
    sup: PoolSupervisor,
    loadOf: RunningNode => NodeLoad,
    serves: () => Boolean,
    otherServing: () => Map[String, OtherServing],
    settled: () => Boolean,
    ttlNanos: Long = 1000000000L,
    nanoTime: () => Long = () => System.nanoTime(),
    steadyNanos: Long = 30000000000L
) extends LazyLogging:

  private val latched = new AtomicBoolean(false)
  private val latest  = new CachedCheck(() => caughtUp(), ttlNanos, nanoTime)

  // Written by the one check that runs at a time.
  @volatile private var yesSince: Option[Long] = None
  // The ids of the other releases' nodes at the last census; None until one named any.
  @volatile private var others: Option[Set[String]] = None

  def ready(): Boolean =
    if !latched.get() && latest.healthy() then latched.set(true)
    latched.get() && serves()

  private def caughtUp(): Boolean =
    var since = yesSince
    yesSince = None
    try
      serves() && settled() && {
        val serving = otherServing()
        val nodes   = serving.values.flatMap(_.nodes).toSet
        if !nodes.subsetOf(others.getOrElse(Set.empty)) then since = None
        if others.isDefined || nodes.nonEmpty then others = Some(nodes)
        takenOver(serving) && settled()
      } && {
        val now  = nanoTime()
        val from = since.getOrElse(now)
        yesSince = Some(from)
        others.isEmpty || now - from >= steadyNanos
      }
    catch
      case NonFatal(e) =>
        logger.warn(s"readiness: reading what other releases serve failed: ${e.getMessage}")
        false

  private def takenOver(serving: Map[String, OtherServing]): Boolean =
    serving.isEmpty || {
      val pools = sup.list().flatMap(p => sup.poolId(p.key).map(_ -> p)).toMap
      serving.forall((id, theirs) => pools.get(id).exists(matches(_, theirs)))
    }

  private def matches(pool: PoolState, theirs: OtherServing): Boolean =
    !theirs.inUse || {
      val mine = pool.nodes.filter(loadOf(_).routable)
      // As routing counts them: a dual node serves reads and writes alike.
      List(StatementKind.Select, StatementKind.Dml).forall { kind =>
        val roles = RoleMatcher.preferred(kind)
        mine.count(n => roles.contains(n.role)) >=
          roles.map(theirs.serving.countFor).sum.min(roles.map(theirs.target.countFor).sum)
      }
    }

/** The last answer of a readiness check, such as whether the database answered lately. Anyone can
  * call that probe, and a stalled database makes a ping wait for seconds. So one ping runs at a
  * time, about once per `ttlNanos`, and every other caller gets the last answer at once: false
  * until there is one, and false once a `true` is twice `ttlNanos` old, so that a slow ping cannot
  * keep a dead database ready. `ping` must bound its own time: while it runs, no other ping starts.
  */
final class CachedCheck(
    ping: () => Boolean,
    ttlNanos: Long = 5000000000L,
    nanoTime: () => Long = () => System.nanoTime()
):
  private val last    = new AtomicReference[Option[(Long, Boolean)]](None)
  private val pinging = new AtomicBoolean(false)

  def healthy(): Boolean =
    val known = last.get()
    val now   = nanoTime()
    if known.exists((at, _) => now - at < ttlNanos) || !pinging.compareAndSet(false, true) then
      known.exists((at, answer) => answer && now - at < 2 * ttlNanos)
    else
      try
        val answer = ping()
        last.set(Some((now, answer)))
        answer
      finally pinging.set(false)
