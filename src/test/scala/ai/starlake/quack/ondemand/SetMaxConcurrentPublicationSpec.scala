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

/** A max concurrency set while a started node is still being published ends up in its row. */
class SetMaxConcurrentPublicationSpec extends AnyFlatSpec with Matchers:

  private final class Backend extends QuackBackend:
    def allowsLocalFiles                       = true
    def start(spec: NodeSpec): IO[RunningNode] = IO.pure(
      RunningNode(
        spec.nodeId,
        spec.poolKey,
        spec.role,
        "10.0.0.1",
        21900,
        s"tok-${spec.nodeId}",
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

  /** Runs `beforePublish` inside the node-row publication, before the row is written. */
  private final class PublicationHookStore extends ControlPlaneStore:
    val inner = new InMemoryControlPlaneStore()
    export inner.{publishNode as _, *}
    @volatile var beforePublish: RunningNode => Unit                  = _ => ()
    override def publishNode(n: RunningNode, poolId: String): Boolean =
      beforePublish(n)
      inner.publishNode(n, poolId)

  "setMaxConcurrent" should "keep its value when the node's row is published after it" in {
    val store = new PublicationHookStore
    val sup   = new PoolSupervisor(new Backend, new NodeLoadTracker, store)
    sup.createTenant(Tenant("acme")).unsafeRunSync()
    sup
      .createTenantDb("acme", "db", TenantDbKind.InMemory, Map.empty, "", writerTrusted = true)
      .unsafeRunSync()
    val key = PoolKey("acme", "acme_db", "bi")
    store.beforePublish = n =>
      store.beforePublish = _ => ()
      sup.setMaxConcurrent(key, n.nodeId, 7).unsafeRunSync().map(_.maxConcurrent) shouldBe Some(7)
    sup.createPool(key, RoleDistribution(0, 0, 1), maxConcurrentPerNode = 2).unsafeRunSync()
    store.listNodes(sup.poolId(key).get).map(_.maxConcurrent) shouldBe List(7)
    sup.get(key).get.nodes.map(_.maxConcurrent) shouldBe List(7)
  }
