package ai.starlake.quack.ondemand

import ai.starlake.quack.edge.adapter.NodeLoadTracker
import ai.starlake.quack.model.{
  NodeSpec,
  Pool,
  PoolKey,
  RoleDistribution,
  RunningNode,
  Tenant,
  TenantDbKind
}
import ai.starlake.quack.ondemand.runtime.QuackBackend
import ai.starlake.quack.ondemand.state.InMemoryControlPlaneStore
import cats.effect.{IO, Outcome}
import cats.effect.unsafe.implicits.global
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.sql.SQLException
import java.time.Instant
import java.util.concurrent.atomic.AtomicInteger
import scala.collection.concurrent.TrieMap
import scala.concurrent.duration.*

/** A node a start returned is recorded by its row or stopped (#409). When its row cannot be
  * written, or the caller is cancelled while nodes start, the node is stopped: no node keeps
  * running that no row records, and the next reconcile pass starts the slot again, which on
  * Kubernetes fails while a pod of the same id still runs. A cancellation that arrives once every
  * start has returned waits for the rows and the cache.
  */
class NodePublicationFailureSpec extends AnyFlatSpec with Matchers:

  /** Kubernetes-like: one runtime object per node id, so a start under an id still running fails (a
    * pod create's conflict); a fresh token per start; the pool's running ids listed with authority.
    * A start is uncancelable once begun, as a pod create is; `onStart` runs inside it.
    */
  private final class Backend extends QuackBackend:
    private val starts                          = new AtomicInteger(0)
    val running                                 = TrieMap.empty[String, RunningNode]
    @volatile var onStart: NodeSpec => IO[Unit] = _ => IO.unit
    def allowsLocalFiles                        = true
    def start(spec: NodeSpec): IO[RunningNode]  = IO.uncancelable { _ =>
      onStart(spec) *> IO {
        if running.contains(spec.nodeId) then
          throw new IllegalStateException(s"pod ${spec.nodeId} already exists")
        val n = RunningNode(
          spec.nodeId,
          spec.poolKey,
          spec.role,
          s"${spec.nodeId}.svc",
          8080,
          s"tok-${spec.nodeId}-${starts.incrementAndGet()}",
          None,
          Some(spec.nodeId),
          Instant.EPOCH,
          maxConcurrent = spec.maxConcurrent
        )
        running.put(spec.nodeId, n)
        n
      }
    }
    def stop(key: PoolKey, id: String): IO[Unit]                    = IO { running.remove(id); () }
    def isAlive(id: String): Boolean                                = running.contains(id)
    def discoverExisting(): IO[List[RunningNode]]                   = IO.pure(Nil)
    def cleanup(): IO[Unit]                                         = IO.unit
    override def liveNodeIds(key: PoolKey): IO[Option[Set[String]]] =
      IO(Some(running.values.filter(_.poolKey == key).map(_.nodeId).toSet))

  /** Fails the next row write of each node id in `failRowOf`, and the next pool row write once
    * `failPoolRow` is set, as a lost connection to the control plane would.
    */
  private final class Store extends InMemoryControlPlaneStore:
    @volatile var failRowOf: Set[String]                              = Set.empty
    @volatile var failPoolRow: Boolean                                = false
    @volatile var beforePublish: RunningNode => Unit                  = _ => ()
    override def publishNode(n: RunningNode, poolId: String): Boolean =
      beforePublish(n)
      if failRowOf.contains(n.nodeId) then
        failRowOf -= n.nodeId
        throw new SQLException("I/O error: connection lost", "08006")
      super.publishNode(n, poolId)
    override def upsertPool(p: Pool): Unit =
      if failPoolRow then
        failPoolRow = false
        throw new SQLException("I/O error: connection lost", "08006")
      super.upsertPool(p)

  private final class Fx:
    val backend = new Backend
    val store   = new Store
    val sup     =
      new PoolSupervisor(backend, new NodeLoadTracker, store, locks = new CountingPoolLocker)
    val key = PoolKey("acme", "acme_db", "bi")
    sup.createTenant(Tenant("acme")).unsafeRunSync()
    sup
      .createTenantDb("acme", "db", TenantDbKind.InMemory, Map.empty, "", writerTrusted = true)
      .unsafeRunSync()

    def id(i: Int): String      = PoolSupervisor.nodeId(key, i)
    def rows: List[RunningNode] = store.listNodes(sup.poolId(key).get)
    def rowIds: List[String]    = rows.map(_.nodeId).sorted
    def runningIds: Set[String] = backend.running.keySet.toSet
    def cacheIds: List[String]  = sup.get(key).toList.flatMap(_.nodes.map(_.nodeId)).sorted

    /** The cache holds exactly the nodes the rows record, by id and token. */
    def cacheMatchesRows(): Unit =
      sup.get(key).toList.flatMap(_.nodes.map(n => (n.nodeId, n.token))).toSet shouldBe
        rows.map(n => (n.nodeId, n.token)).toSet

    /** Running nodes no row records, by id and token. */
    def unrecorded: Set[(String, String)] =
      backend.running.values.map(n => (n.nodeId, n.token)).toSet --
        rows.map(n => (n.nodeId, n.token)).toSet

    def create(total: Int): List[RunningNode] =
      sup.createPool(key, RoleDistribution(0, 0, total)).unsafeRunSync()

    /** Every slot of a pool of `total` nodes runs, and each one's row records it. */
    def healed(total: Int): Unit =
      runningIds shouldBe (1 to total).map(id).toSet
      unrecorded shouldBe empty
      rowIds shouldBe (1 to total).map(id).sorted
      cacheIds shouldBe (1 to total).map(id).sorted

  "a create whose node rows cannot all be written" should
    "stop the nodes it did not record, and the next pass starts them" in {
      val fx = new Fx
      fx.store.failRowOf = Set(fx.id(2))
      a[SQLException] should be thrownBy fx.create(3)
      fx.store.failRowOf shouldBe empty
      fx.unrecorded shouldBe empty
      fx.runningIds shouldBe Set(fx.id(1))
      fx.rowIds shouldBe List(fx.id(1))
      fx.sup.reconcile().unsafeRunSync()
      fx.healed(3)
    }

  "a scale-up whose node rows cannot all be written" should
    "stop the nodes it did not record, and the next pass starts them" in {
      val fx = new Fx
      fx.create(1)
      fx.store.failRowOf = Set(fx.id(3))
      a[SQLException] should be thrownBy
        fx.sup.scale(fx.key, 3, RoleDistribution(0, 0, 3), force = true).unsafeRunSync()
      fx.store.failRowOf shouldBe empty
      fx.unrecorded shouldBe empty
      fx.runningIds shouldBe Set(fx.id(1), fx.id(2))
      fx.sup.reconcile().unsafeRunSync()
      fx.healed(3)
    }

  "a scale-up whose new target cannot be written" should
    "stop the nodes it started, and leave the pool at its stored target" in {
      val fx = new Fx
      fx.create(1)
      fx.store.failPoolRow = true
      a[SQLException] should be thrownBy
        fx.sup.scale(fx.key, 2, RoleDistribution(0, 0, 2), force = true).unsafeRunSync()
      fx.store.failPoolRow shouldBe false
      fx.unrecorded shouldBe empty
      fx.runningIds shouldBe Set(fx.id(1))
      fx.sup.reconcile().unsafeRunSync()
      fx.healed(1)
    }

  "a resume whose node rows cannot be written" should
    "stop the nodes it did not record, and the next pass starts them" in {
      val fx = new Fx
      fx.sup.createPool(fx.key, RoleDistribution(0, 0, 2), startSuspended = true).unsafeRunSync()
      fx.store.failRowOf = Set(fx.id(1))
      val answer = fx.sup.resumePool(fx.key, "rest").attempt.unsafeRunSync()
      answer.toOption.flatMap(_.toOption) shouldBe None
      fx.store.failRowOf shouldBe empty
      fx.unrecorded shouldBe empty
      fx.runningIds shouldBe empty
      fx.sup.reconcile().unsafeRunSync()
      fx.healed(2)
    }

  "a reconcile fill whose node row cannot be written" should
    "stop the node, and the next pass starts it" in {
      val fx = new Fx
      fx.create(2)
      // -2's pod and row are gone: a missing slot, which the fill starts.
      fx.backend.running.remove(fx.id(2))
      fx.store.deleteNode(fx.id(2))
      fx.store.failRowOf = Set(fx.id(2))
      fx.sup.reconcile().unsafeRunSync()
      fx.store.failRowOf shouldBe empty
      fx.unrecorded shouldBe empty
      fx.runningIds shouldBe Set(fx.id(1))
      fx.sup.reconcile().unsafeRunSync()
      fx.healed(2)
    }

  "a respawn whose node row cannot be written" should
    "stop the replacement, and the next pass starts it again" in {
      val fx = new Fx
      fx.create(1)
      val old = fx.rows.head
      // The pod died: the next pass respawns it, and its row cannot be written.
      fx.backend.running.remove(fx.id(1))
      fx.store.failRowOf = Set(fx.id(1))
      fx.sup.reconcile().unsafeRunSync()
      fx.store.failRowOf shouldBe empty
      fx.unrecorded shouldBe empty
      fx.runningIds shouldBe empty
      fx.rows.map(_.token) shouldBe List(old.token)
      fx.sup.reconcile().unsafeRunSync()
      fx.healed(1)
      fx.rows.map(_.token) should not be List(old.token)
    }

  "a restart whose replacement's row cannot be written" should
    "stop the replacement, and the next pass starts it again" in {
      val fx = new Fx
      fx.create(1)
      fx.store.failRowOf = Set(fx.id(1))
      a[SQLException] should be thrownBy fx.sup.restartNode(fx.key, fx.id(1)).unsafeRunSync()
      fx.store.failRowOf shouldBe empty
      fx.unrecorded shouldBe empty
      fx.runningIds shouldBe empty
      fx.sup.reconcile().unsafeRunSync()
      fx.healed(1)
    }

  // A cancellation (a request timeout, a shutdown) that arrives while a start runs is observed
  // once it returns: the node it started is recorded or stopped all the same. One that arrives
  // after the last start waits for the rows and the cache; when nothing cancelable follows, the
  // operation then completes, so its outcome is either, and never an error.

  private def notErrored(o: cats.effect.OutcomeIO[?]): Unit =
    o should not matchPattern { case Outcome.Errored(_) => }

  "a create cancelled during a node's start" should "leave no node it started running" in {
    val fx = new Fx
    fx.backend.onStart = spec => if spec.nodeId == fx.id(2) then IO.canceled else IO.unit
    fx.sup
      .createPool(fx.key, RoleDistribution(0, 0, 3))
      .start
      .flatMap(_.join)
      .unsafeRunSync() shouldBe Outcome.Canceled()
    fx.unrecorded shouldBe empty
    fx.runningIds shouldBe empty
    fx.rows shouldBe empty
  }

  "a restart cancelled during its replacement's start" should
    "record and cache the replacement it started" in {
      val fx = new Fx
      fx.create(1)
      val old = fx.rows.head
      fx.backend.onStart = _ => IO.canceled
      notErrored(fx.sup.restartNode(fx.key, fx.id(1)).start.flatMap(_.join).unsafeRunSync())
      fx.unrecorded shouldBe empty
      fx.runningIds shouldBe Set(fx.id(1))
      fx.rows.map(_.token) should not be List(old.token)
      fx.cacheMatchesRows()
    }

  "a respawn cancelled during its replacement's start" should
    "record the replacement it started" in {
      val fx = new Fx
      fx.create(1)
      fx.backend.running.remove(fx.id(1))
      fx.backend.onStart = _ => IO.canceled
      fx.sup.reconcile().start.flatMap(_.join).unsafeRunSync() shouldBe Outcome.Canceled()
      fx.unrecorded shouldBe empty
      fx.runningIds shouldBe Set(fx.id(1))
    }

  "a create cancelled while it writes its node rows" should
    "record and cache every node it started" in {
      val fx    = new Fx
      val ready = new java.util.concurrent.CountDownLatch(1)
      val fiber = new java.util.concurrent.atomic.AtomicReference[
        cats.effect.FiberIO[List[RunningNode]]
      ]()
      // Inside -2's row write, the create is cancelled. The pause lets the cancellation be
      // requested before the write returns; it then waits for the other rows and the cache, so the
      // new pool is not left out of this replica's cache.
      fx.store.beforePublish = n =>
        if n.nodeId == fx.id(2) then
          fx.store.beforePublish = _ => ()
          fiber.get.cancel.unsafeToFuture()
          Thread.sleep(300)
      val running = (IO.blocking(ready.await()) *>
        fx.sup.createPool(fx.key, RoleDistribution(0, 0, 3))).start.unsafeRunSync()
      fiber.set(running)
      ready.countDown()
      notErrored(running.join.timeout(10.seconds).unsafeRunSync())
      fx.healed(3)
      fx.cacheMatchesRows()
    }
