package ai.starlake.quack.ondemand.api

import ai.starlake.quack.edge.adapter.NodeLoadTracker
import ai.starlake.quack.model.{PoolKey, Role, RoleDistribution, Tenant, TenantDbKind}
import ai.starlake.quack.ondemand.PoolSupervisor
import ai.starlake.quack.ondemand.runtime.testkit.StubQuackBackend
import ai.starlake.quack.ondemand.state.{InMemoryControlPlaneStore, OtherServing}
import cats.effect.unsafe.implicits.global
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

class ReleaseTakeoverSpec extends AnyFlatSpec with Matchers:

  private val sales = PoolKey("acme", "acme_default", "sales")
  private val ops   = PoolKey("acme", "acme_default", "ops")

  private class Fixture(ttlNanos: Long = 0L, steadyNanos: Long = 0L):
    val tracker = new NodeLoadTracker(unchecked = NodeLoadTracker.Unchecked.Routed)
    val store   = new InMemoryControlPlaneStore()
    val sup     = new PoolSupervisor(
      new StubQuackBackend(tokenFor = StubQuackBackend.PerNodeToken),
      tracker,
      store
    )
    sup.createTenant(Tenant("acme")).unsafeRunSync()
    sup
      .createTenantDb("acme", "default", TenantDbKind.InMemory, Map.empty, "", writerTrusted = true)
      .unsafeRunSync()

    // Nodes the other releases serve, by pool.
    var theirs: Map[PoolKey, Int] = Map.empty
    var broken                    = false
    var reads                     = 0
    var settled                   = true
    var serves                    = true
    var breaksOnRead              = false
    // What the others serve, by role; `theirs` counts dual nodes.
    var theirRoles: Map[PoolKey, RoleDistribution] = Map.empty
    // The ids of the others' nodes, where not one per node that serves, or one that does not.
    var theirNodes: Map[PoolKey, Set[String]] = Map.empty
    var now                                   = 0L

    private def nodesOf(key: PoolKey, serving: RoleDistribution) =
      theirNodes.getOrElse(key, (1 to serving.total.max(1)).map(i => s"${key.pool}-$i").toSet)

    def rows = store
      .listTenants()
      .flatMap(t => store.listTenantDbs(t.id).map(t -> _))
      .flatMap((t, db) => store.listPools(db.id).map(t -> _))

    // As the store answers: the target and the flags are the stored ones.
    private def census(key: PoolKey, roles: RoleDistribution): (String, OtherServing) =
      sup.poolId(key).fold(key.pool -> OtherServing(roles, nodesOf(key, roles), roles, true)) {
        id =>
          val (tenant, row) = rows.find(_._2.id == id).get
          val inUse         = !tenant.disabled && !row.disabled && !row.suspended &&
            row.distribution.total > 0
          id -> OtherServing(roles, nodesOf(key, roles), row.distribution, inUse)
      }

    val takeover = new ReleaseTakeover(
      sup,
      tracker.snapshot,
      () => serves,
      () => {
        reads += 1
        if breaksOnRead then settled = false
        if broken then throw new RuntimeException("database down")
        (theirs.map((key, n) => key -> RoleDistribution(0, 0, n)) ++ theirRoles)
          .map(census(_, _))
      },
      () => settled,
      ttlNanos,
      () => now,
      steadyNanos
    )

    def pool(key: PoolKey, dual: Int): Unit =
      sup.createPool(key, RoleDistribution(0, 0, dual)).unsafeRunSync()
      ()

    def healthy(key: PoolKey, count: Int): Unit =
      sup.get(key).get.nodes.zipWithIndex.foreach { (n, i) =>
        tracker.setHealthy(n.nodeId, i < count)
      }

  "a manager with no other release serving" should "have taken over" in {
    val f = new Fixture
    f.pool(sales, dual = 1)
    f.healthy(sales, 0)
    f.takeover.ready() shouldBe true
  }

  it should "wait until every pool has as many routable nodes as the others serve" in {
    val f = new Fixture
    f.pool(sales, dual = 2)
    f.pool(ops, dual = 1)
    f.theirs = Map(sales -> 2, ops -> 1)
    f.healthy(sales, 1)
    f.takeover.ready() shouldBe false
    f.healthy(sales, 2)
    f.healthy(ops, 0)
    f.takeover.ready() shouldBe false
    f.healthy(ops, 1)
    f.takeover.ready() shouldBe true
  }

  it should "stay taken over once it has, reading no more" in {
    val f = new Fixture
    f.pool(sales, dual = 1)
    f.theirs = Map(sales -> 1)
    f.takeover.ready() shouldBe true
    val reads = f.reads
    f.healthy(sales, 0)
    f.broken = true
    f.takeover.ready() shouldBe true
    f.reads shouldBe reads
  }

  it should "not ask for more than the pool's target" in {
    val f = new Fixture
    f.pool(sales, dual = 1)
    f.theirs = Map(sales -> 3)
    f.takeover.ready() shouldBe true
  }

  it should "not wait for a suspended pool" in {
    val f = new Fixture
    f.pool(sales, dual = 1)
    f.theirs = Map(sales -> 1)
    f.sup.suspendPool(sales, "test").unsafeRunSync().isRight shouldBe true
    f.takeover.ready() shouldBe true
  }

  it should "not take over on a stored target its cache has not caught up with" in {
    val f = new Fixture
    f.pool(sales, dual = 1)
    val row = f.rows.head._2
    f.store.upsertPool(row.copy(distribution = RoleDistribution(0, 0, 0)))
    f.sup.restore()
    f.store.upsertPool(row)
    f.theirs = Map(sales -> 1)
    f.healthy(sales, 0)
    f.takeover.ready() shouldBe false
    f.sup.restore()
    f.healthy(sales, 1)
    f.takeover.ready() shouldBe true
  }

  it should "not take over on a tenant enabled in the store and not yet in its cache" in {
    val f = new Fixture
    f.pool(sales, dual = 1)
    f.sup.setTenantDisabled("acme", true).unsafeRunSync().isRight shouldBe true
    val tenant = f.rows.head._1
    f.store.upsertTenant(tenant.copy(disabled = false))
    f.theirs = Map(sales -> 1)
    f.takeover.ready() shouldBe false
  }

  it should "take over only once every check has said yes for the steady time" in {
    val f = new Fixture(steadyNanos = 30L)
    f.pool(sales, dual = 1)
    f.theirs = Map(sales -> 1)
    f.takeover.ready() shouldBe false
    f.now = 29L
    f.takeover.ready() shouldBe false
    f.now = 30L
    f.takeover.ready() shouldBe true
  }

  it should "start the steady time again after a no, a failed read or a gap in serving" in
    List[Fixture => Unit](
      f => f.healthy(sales, 0),
      f => f.broken = true,
      f => f.settled = false,
      f => f.serves = false
    ).foreach { interrupt =>
      val f = new Fixture(steadyNanos = 30L)
      f.pool(sales, dual = 1)
      f.theirs = Map(sales -> 1)
      f.takeover.ready() shouldBe false
      f.now = 20L
      interrupt(f)
      f.takeover.ready() shouldBe false
      f.healthy(sales, 1)
      f.broken = false
      f.settled = true
      f.serves = true
      f.now = 40L
      f.takeover.ready() shouldBe false
      f.now = 69L
      f.takeover.ready() shouldBe false
      f.now = 70L
      f.takeover.ready() shouldBe true
    }

  it should "not trust a census that misses, for a moment, a pool it has seen served" in {
    val f = new Fixture(steadyNanos = 30L)
    f.pool(sales, dual = 1)
    f.healthy(sales, 0)
    f.theirs = Map(sales -> 1)
    f.takeover.ready() shouldBe false
    f.theirs = Map.empty
    f.now = 100L
    f.takeover.ready() shouldBe false
    f.theirs = Map(sales -> 1)
    f.now = 105L
    f.takeover.ready() shouldBe false
    f.now = 200L
    f.takeover.ready() shouldBe false
  }

  it should "wait the steady time when its first census finds another release that serves nothing" in {
    val f = new Fixture(steadyNanos = 30L)
    f.pool(sales, dual = 1)
    f.healthy(sales, 0)
    f.theirs = Map(sales -> 0)
    f.takeover.ready() shouldBe false
    f.theirs = Map(sales -> 1)
    f.now = 100L
    f.takeover.ready() shouldBe false
    f.theirs = Map(sales -> 0)
    f.now = 200L
    f.takeover.ready() shouldBe false
    f.now = 230L
    f.takeover.ready() shouldBe true
  }

  it should "start the steady time again when another release starts a node" in {
    val f = new Fixture(steadyNanos = 30L)
    f.pool(sales, dual = 1)
    f.pool(ops, dual = 1)
    f.healthy(ops, 0)
    f.theirs = Map(sales -> 1)
    f.takeover.ready() shouldBe false
    // Runs there, but a late report hides it.
    f.theirs = Map(sales -> 1, ops -> 0)
    f.theirNodes = Map(ops -> Set("ops-1"))
    f.now = 30L
    f.takeover.ready() shouldBe false
    f.theirs = Map(sales -> 1, ops -> 1)
    f.now = 60L
    f.takeover.ready() shouldBe false
    f.healthy(ops, 1)
    f.takeover.ready() shouldBe false
    // One node fewer there hides nothing.
    f.theirs = Map(sales -> 1)
    f.theirNodes = Map.empty
    f.now = 90L
    f.takeover.ready() shouldBe true
  }

  it should "start the steady time again when a node of theirs takes the place of another" in {
    val f = new Fixture(steadyNanos = 30L)
    f.pool(sales, dual = 1)
    f.healthy(sales, 0)
    f.theirs = Map(sales -> 0)
    f.theirNodes = Map(sales -> Set("retired"))
    f.takeover.ready() shouldBe false
    f.theirNodes = Map(sales -> Set("late"))
    f.now = 30L
    f.takeover.ready() shouldBe false
    f.now = 60L
    f.takeover.ready() shouldBe true
  }

  it should "not wait the steady time when no other release has nodes" in {
    val f = new Fixture(steadyNanos = 30L)
    f.pool(sales, dual = 1)
    f.takeover.ready() shouldBe true
  }

  it should "wait for a pool it has not restored" in {
    val f = new Fixture
    f.theirs = Map(sales -> 1)
    f.takeover.ready() shouldBe false
  }

  it should "not have taken over while the read fails" in {
    val f = new Fixture
    f.broken = true
    f.takeover.ready() shouldBe false
    f.broken = false
    f.takeover.ready() shouldBe true
  }

  it should "read at most once per ttl, however often it is asked" in {
    val f = new Fixture(ttlNanos = 1000L)
    f.theirs = Map(sales -> 1)
    (1 to 5).foreach(_ => f.takeover.ready())
    f.reads shouldBe 1
    f.now = 1000L
    f.takeover.ready()
    f.reads shouldBe 2
  }

  it should "not wait for a disabled pool, nor for a disabled tenant's" in {
    val f = new Fixture
    f.pool(sales, dual = 1)
    f.healthy(sales, 0)
    f.theirs = Map(sales -> 1)
    f.takeover.ready() shouldBe false
    f.sup.setPoolDisabled(sales, true).unsafeRunSync().isRight shouldBe true
    f.takeover.ready() shouldBe true

    val g = new Fixture
    g.pool(sales, dual = 1)
    g.healthy(sales, 0)
    g.theirs = Map(sales -> 1)
    g.sup.setTenantDisabled("acme", true).unsafeRunSync().isRight shouldBe true
    g.takeover.ready() shouldBe true
  }

  it should "not take over until the presence is settled, though nothing else serves" in {
    val f = new Fixture
    f.settled = false
    f.takeover.ready() shouldBe false
    f.settled = true
    f.takeover.ready() shouldBe true
  }

  it should "latch nothing when the presence breaks during the census" in {
    val f = new Fixture
    f.breaksOnRead = true
    f.takeover.ready() shouldBe false
    f.breaksOnRead = false
    f.takeover.ready() shouldBe false
    f.settled = true
    f.takeover.ready() shouldBe true
  }

  "servedByOthers" should "read nothing without HA: a manager upgraded in place is the only one" in {
    var reads = 0
    val one   = RoleDistribution(0, 0, 1)
    val other = OtherServing(one, Set("n"), one, true)
    val read  = () => { reads += 1; Map("p1" -> other) }
    ReleaseTakeover.servedByOthers(ha = false, read)() shouldBe empty
    reads shouldBe 0
    ReleaseTakeover.servedByOthers(ha = true, read)() shouldBe Map("p1" -> other)
  }

  "presenceSettled" should "not wait without HA: nothing else reads or writes presence" in {
    val f = new Fixture
    f.settled = false
    ReleaseTakeover.presenceSettled(ha = true, () => f.settled)() shouldBe false
    val alone = ReleaseTakeover.presenceSettled(ha = false, () => f.settled)
    new ReleaseTakeover(f.sup, f.tracker.snapshot, () => true, () => Map.empty, alone)
      .ready() shouldBe true
  }

  it should "latch nothing while this manager serves nothing, whatever the census says" in {
    val f = new Fixture
    f.serves = false
    f.takeover.ready() shouldBe false
    // An empty census while no pool served did not latch: what the others serve still counts.
    f.pool(sales, dual = 1)
    f.healthy(sales, 0)
    f.serves = true
    f.theirs = Map(sales -> 1)
    f.takeover.ready() shouldBe false
    f.healthy(sales, 1)
    f.takeover.ready() shouldBe true
    f.serves = false
    f.takeover.ready() shouldBe false
  }

  it should "compare what serves reads and what serves writes, a dual node doing both" in {
    def readyWith(mine: RoleDistribution, others: RoleDistribution) =
      val f = new Fixture
      f.sup.createPool(sales, mine).unsafeRunSync()
      f.healthy(sales, mine.total)
      f.theirRoles = Map(sales -> others)
      f.takeover.ready()

    val writer = RoleDistribution(1, 0, 0)
    val reader = RoleDistribution(0, 1, 0)
    val dual   = RoleDistribution(0, 0, 1)
    val both   = RoleDistribution(1, 1, 0)
    readyWith(dual, reader) shouldBe true
    readyWith(dual, both) shouldBe true
    readyWith(both, dual) shouldBe true
    // Its target asks for no reader: nothing to wait for.
    readyWith(writer, reader) shouldBe true
  }

  it should "not count a writer as the reader another release serves" in {
    val f = new Fixture
    f.sup.createPool(sales, RoleDistribution(1, 1, 0)).unsafeRunSync()
    val writers = f.sup.get(sales).get.nodes.filter(_.role == Role.WriteOnly)
    f.healthy(sales, 0)
    writers.foreach(n => f.tracker.setHealthy(n.nodeId, true))
    f.theirRoles = Map(sales -> RoleDistribution(0, 1, 0))
    f.takeover.ready() shouldBe false
    f.healthy(sales, 2)
    f.takeover.ready() shouldBe true
  }
