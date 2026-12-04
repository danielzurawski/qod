package ai.starlake.quack.ondemand

import ai.starlake.quack.edge.adapter.NodeLoadTracker
import ai.starlake.quack.model.{
  NodeSpec,
  PoolKey,
  RoleDistribution,
  RunningNode,
  Tenant,
  TenantDbKind
}
import ai.starlake.quack.ondemand.runtime.QuackBackend
import ai.starlake.quack.ondemand.state.{ControlPlaneStore, InMemoryControlPlaneStore}
import cats.effect.IO
import cats.effect.unsafe.implicits.global
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.time.Instant
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.atomic.AtomicInteger
import scala.concurrent.duration.*
import scala.jdk.CollectionConverters.*

/** `setMaxConcurrent` runs under the pool's lock, as a single manager wires it (the in-process
  * locker): a set issued while a create or a restart holds the lock waits for it and then applies
  * to the node the pool holds by then, in its row and in the pool cache alike.
  */
class SetMaxConcurrentPublicationSpec extends AnyFlatSpec with Matchers:

  /** Mints a new token per start, as every real backend does, and runs `onStart` inside a start. */
  private final class Backend extends QuackBackend:
    private val starts                          = new AtomicInteger(0)
    @volatile var onStart: NodeSpec => IO[Unit] = _ => IO.unit
    def allowsLocalFiles                        = true
    def start(spec: NodeSpec): IO[RunningNode]  =
      onStart(spec) *> IO(
        RunningNode(
          spec.nodeId,
          spec.poolKey,
          spec.role,
          "10.0.0.1",
          21900,
          s"tok-${spec.nodeId}-${starts.incrementAndGet()}",
          None,
          None,
          Instant.EPOCH,
          maxConcurrent = spec.maxConcurrent
        )
      )
    def stop(key: PoolKey, id: String): IO[Unit]  = IO.unit
    def isAlive(id: String): Boolean              = true
    def discoverExisting(): IO[List[RunningNode]] = IO.pure(Nil)
    def cleanup(): IO[Unit]                       = IO.unit

  /** Records, in order, every node row publication and every max concurrency write (whether a row
    * matched), and runs hooks just before and just after a publication's write.
    */
  private final class RecordingStore extends ControlPlaneStore:
    val inner = new InMemoryControlPlaneStore()
    export inner.{publishNode as _, setNodeMaxConcurrent as _, *}
    val events                                               = new ConcurrentLinkedQueue[String]()
    @volatile var beforePublish: RunningNode => Unit         = _ => ()
    @volatile var afterPublish: RunningNode => Unit          = _ => ()
    def publishNode(n: RunningNode, poolId: String): Boolean =
      beforePublish(n)
      val written = inner.publishNode(n, poolId)
      events.add(s"publish ${n.token}")
      afterPublish(n)
      written
    def setNodeMaxConcurrent(nodeId: String, max: Int): Boolean =
      val matched = inner.setNodeMaxConcurrent(nodeId, max)
      events.add(s"set $max ${if matched then "row" else "no row"}")
      matched
    def log: List[String] = events.asScala.toList

  private final class Fx:
    val backend = new Backend
    val store   = new RecordingStore
    val locker  = new CountingPoolLocker
    val sup     = new PoolSupervisor(backend, new NodeLoadTracker, store, locks = locker)
    val key     = PoolKey("acme", "acme_db", "bi")
    sup.createTenant(Tenant("acme")).unsafeRunSync()
    sup
      .createTenantDb("acme", "db", TenantDbKind.InMemory, Map.empty, "", writerTrusted = true)
      .unsafeRunSync()

    def rows: List[RunningNode]  = store.listNodes(sup.poolId(key).get)
    def cache: List[RunningNode] = sup.get(key).get.nodes

    def setsDuring(nodeId: String, maxes: Int*): List[QueuedSets.Answer] =
      QueuedSets.during(sup, locker, key, nodeId, maxes*)
    def answers(fibers: List[QueuedSets.Answer]): List[Either[SupervisorError, Int]] =
      QueuedSets.answers(fibers)

  "setMaxConcurrent" should "wait for a node's publication and then change its row and cache" in {
    val fx               = new Fx
    @volatile var queued = List.empty[QueuedSets.Answer]
    fx.store.beforePublish = n =>
      fx.store.beforePublish = _ => ()
      queued = fx.setsDuring(n.nodeId, 7)
    fx.sup.createPool(fx.key, RoleDistribution(0, 0, 1), maxConcurrentPerNode = 2).unsafeRunSync()
    fx.answers(queued) shouldBe List(Right(7))
    val token = fx.cache.head.token
    // The set ran once the publication was done, on the row it wrote: nothing to catch up.
    fx.store.log shouldBe List(s"publish $token", "set 7 row")
    fx.rows.map(_.maxConcurrent) shouldBe List(7)
    fx.cache.map(_.maxConcurrent) shouldBe List(7)
  }

  it should "leave row and cache at the same value when two sets land during a restart" in {
    val fx = new Fx
    fx.sup.createPool(fx.key, RoleDistribution(0, 0, 1), maxConcurrentPerNode = 4).unsafeRunSync()
    val old = fx.cache.head
    fx.store.events.clear()
    @volatile var queued = List.empty[QueuedSets.Answer]
    fx.backend.onStart = spec =>
      IO.blocking {
        fx.backend.onStart = _ => IO.unit
        queued = fx.setsDuring(spec.nodeId, 7, 11)
      }
    fx.sup.restartNode(fx.key, old.nodeId).unsafeRunSync() shouldBe Right(())
    fx.answers(queued).toSet shouldBe Set(Right(7), Right(11))
    val replacement = fx.cache.head
    replacement.token should not be old.token
    // Row and cache name the replacement with the same value, one of the two sets'.
    fx.cache.map(n => (n.token, n.maxConcurrent)) shouldBe
      fx.rows.map(n => (n.token, n.maxConcurrent))
    fx.rows.map(_.token) shouldBe List(replacement.token)
    Set(7, 11) should contain(fx.rows.head.maxConcurrent)
    // Both sets came after the replacement's row, one after the other; the later one holds.
    val log = fx.store.log
    log.head shouldBe s"publish ${replacement.token}"
    log.tail.toSet shouldBe Set("set 7 row", "set 11 row")
    fx.rows.head.maxConcurrent shouldBe log.last.split(' ')(1).toInt
  }

  it should "apply a set made inside a restart's publication to the replacement afterwards" in {
    val fx = new Fx
    fx.sup.createPool(fx.key, RoleDistribution(0, 0, 1), maxConcurrentPerNode = 4).unsafeRunSync()
    val old = fx.cache.head
    fx.store.events.clear()
    @volatile var queued = List.empty[QueuedSets.Answer]
    // Right after the replacement's row is written, before the restart puts the pool cache.
    fx.store.afterPublish = n =>
      fx.store.afterPublish = _ => ()
      queued = fx.setsDuring(n.nodeId, 1)
    fx.sup.restartNode(fx.key, old.nodeId).unsafeRunSync() shouldBe Right(())
    fx.answers(queued) shouldBe List(Right(1))
    val replacement = fx.cache.head
    replacement.token should not be old.token
    fx.store.log shouldBe List(s"publish ${replacement.token}", "set 1 row")
    fx.rows.map(n => (n.token, n.maxConcurrent)) shouldBe List((replacement.token, 1))
    fx.cache.map(n => (n.token, n.maxConcurrent)) shouldBe List((replacement.token, 1))
  }

  it should "answer not found, changing nothing, for a node the cache holds without a row" in {
    val fx = new Fx
    fx.sup.createPool(fx.key, RoleDistribution(0, 0, 1), maxConcurrentPerNode = 2).unsafeRunSync()
    val nodeId = fx.cache.head.nodeId
    fx.store.inner.deleteNode(nodeId)
    fx.store.events.clear()
    fx.sup.setMaxConcurrent(fx.key, nodeId, 7).timeout(10.seconds).unsafeRunSync() match
      case Left(SupervisorError.NotFound(m)) => m should include("has no node row")
      case other                             => fail(s"expected NotFound, got $other")
    fx.cache.map(_.maxConcurrent) shouldBe List(2)
    fx.rows shouldBe Nil
    fx.store.log shouldBe List("set 7 no row")
  }

  it should "be kept by a scale queued behind it during a restart" in {
    val fx = new Fx
    fx.sup.createPool(fx.key, RoleDistribution(0, 0, 1), maxConcurrentPerNode = 4).unsafeRunSync()
    val old               = fx.cache.head
    @volatile var queued  = List.empty[QueuedSets.Answer]
    @volatile var scaling = Option.empty[cats.effect.FiberIO[List[RunningNode]]]
    fx.backend.onStart = spec =>
      IO.blocking {
        fx.backend.onStart = _ => IO.unit
        queued = fx.setsDuring(spec.nodeId, 7)
        // Then a scale to two nodes, issued while the restart still holds the lock.
        val before = fx.locker.reached.get()
        val done   = new AtomicInteger(0)
        scaling = Some(
          fx.sup
            .scale(fx.key, 2, RoleDistribution(0, 0, 2), force = true)
            .guarantee(IO(done.incrementAndGet()).void)
            .start
            .unsafeRunSync()
        )
        val deadline = System.nanoTime() + 5.seconds.toNanos
        while fx.locker.reached.get() == before && done.get() == 0 &&
          System.nanoTime() < deadline
        do Thread.sleep(5)
        if fx.locker.reached.get() == before && done.get() == 0 then
          throw new AssertionError("the scale neither reached the pool's lock nor answered in 5 s")
      }
    fx.sup.restartNode(fx.key, old.nodeId).unsafeRunSync() shouldBe Right(())
    fx.answers(queued) shouldBe List(Right(7))
    scaling.get.joinWithNever.timeout(10.seconds).unsafeRunSync().size shouldBe 2
    def first(nodes: List[RunningNode]) =
      nodes.find(_.nodeId == old.nodeId).map(n => (n.token, n.maxConcurrent))
    // The scale read the pool once it held the lock: it keeps the replacement and its value.
    first(fx.cache) shouldBe first(fx.rows)
    first(fx.cache).map(_._1) should not be Some(old.token)
    first(fx.cache).map(_._2) shouldBe Some(7)
    fx.cache.map(_.nodeId).sorted shouldBe fx.rows.map(_.nodeId).sorted
    fx.cache should have size 2
  }

  "restartNode" should "start the replacement with its row's max concurrency, newer than the cache" in {
    val fx = new Fx
    fx.sup.createPool(fx.key, RoleDistribution(0, 0, 1), maxConcurrentPerNode = 4).unsafeRunSync()
    val old = fx.cache.head
    // A peer replica's set committed; this replica's cache has not been restored yet.
    fx.store.inner.setNodeMaxConcurrent(old.nodeId, 9) shouldBe true
    fx.cache.map(_.maxConcurrent) shouldBe List(4)
    fx.sup.restartNode(fx.key, old.nodeId).unsafeRunSync() shouldBe Right(())
    val replacement = fx.cache.head
    replacement.token should not be old.token
    fx.rows.map(n => (n.token, n.maxConcurrent)) shouldBe List((replacement.token, 9))
    fx.cache.map(n => (n.token, n.maxConcurrent)) shouldBe List((replacement.token, 9))
  }
