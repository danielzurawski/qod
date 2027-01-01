package ai.starlake.quack.ondemand

import ai.starlake.quack.FleetConfig
import ai.starlake.quack.edge.adapter.NodeLoadTracker
import ai.starlake.quack.model.{
  NodeSpec,
  PoolKey,
  Role,
  RoleDistribution,
  RunningNode,
  Tenant,
  TenantDbKind
}
import ai.starlake.quack.ondemand.ha.PoolLocker
import ai.starlake.quack.ondemand.runtime.{FleetQuackBackend, QuackBackend}
import ai.starlake.quack.ondemand.runtime.testkit.StubQuackBackend
import ai.starlake.quack.ondemand.state.{InMemoryControlPlaneStore, InMemoryFleetServerStore}
import cats.effect.IO
import cats.effect.unsafe.implicits.global
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.time.Instant
import scala.collection.mutable.ListBuffer

/** What the supervisor does with its node protocol, and with the nodes of other releases. */
class NodeOwnershipSupervisorSpec extends AnyFlatSpec with Matchers:

  private val Key = PoolKey("acme", "acme_db", "bi")
  private val Ops = PoolKey("acme", "acme_db", "ops")

  /** What was stopped and which rows went, in the order it happened. */
  private final class Journal:
    private val entries           = ListBuffer.empty[String]
    def add(entry: String): Unit  = synchronized { entries += entry; () }
    def all: List[String]         = synchronized(entries.toList)
    def stopped: List[String]     = all.collect { case s"stop $id" => id }
    def cleared: List[String]     = all.collect { case s"clear $id" => id }
    def deletedRows: List[String] = all.collect { case s"delete $id" => id }
    def clear(): Unit             = synchronized(entries.clear())

  private final class JournalingBackend(journal: Journal) extends QuackBackend:
    private val stub                       = new StubQuackBackend()
    @volatile var failStop: Set[String]    = Set.empty
    override def liveNodeIds(key: PoolKey) = IO.pure(Some(Set.empty[String]))
    // A node of another release that no row names: its manager was killed while it started it.
    @volatile var unrecorded: Set[String]               = Set.empty
    override def liveNodeIdsOfAllReleases(key: PoolKey) = IO(Some(unrecorded))
    // The pods that exist under whatever labels; None fails the lookup.
    @volatile var pods: Option[Set[String]]             = Some(Set.empty)
    override def removeAbsent(key: PoolKey, id: String) =
      IO(pods.getOrElse(sys.error("cannot look the pod up"))).flatMap { found =>
        if found(id) then IO.pure(false)
        else if failStop(id) then IO.raiseError(new RuntimeException(s"cannot clear $id"))
        else IO(journal.add(s"clear $id")).as(true)
      }
    override def releaseAbandonedClaims() = IO(journal.add("abandoned"))
    // When set, stops go to the fleet backend, whose own failure behaviour is then under test.
    @volatile var fleet: Option[FleetQuackBackend] = None
    def allowsLocalFiles                           = true
    def start(spec: NodeSpec)                      = stub.start(spec)

    override def stopOrFail(key: PoolKey, id: String) =
      fleet.fold(stop(key, id))(_.stopOrFail(key, id) *> IO(journal.add(s"stop $id")))

    def stop(key: PoolKey, id: String) = fleet.fold(plainStop(key, id))(_.stop(key, id))

    private def plainStop(key: PoolKey, id: String) = IO.defer {
      if failStop(id) then IO.raiseError(new RuntimeException(s"cannot stop $id"))
      else IO(journal.add(s"stop $id")) *> stub.stop(key, id)
    }
    def isAlive(id: String): Boolean = true
    def discoverExisting()           = stub.discoverExisting()
    def cleanup()                    = stub.cleanup()

  /** The in-memory store, plus the node rows of other releases, which `listNodes` never returns. */
  private final class SharedStore(journal: Journal, owner: Option[Int])
      extends InMemoryControlPlaneStore:
    override def nodeOwner: Option[Int] = owner

    @volatile var others: Map[String, List[(Int, RunningNode)]] = Map.empty
    // Node ids reported gone, read by read: the last answer repeats.
    @volatile var gone: List[List[(PoolKey, Option[Int], RunningNode)]] = Nil

    override def otherReleaseNodes(poolId: String): Map[Option[Int], List[RunningNode]] =
      others.getOrElse(poolId, Nil).groupMap((owner, _) => Option(owner))(_._2)

    override def goneReleaseNodes(
        serverDeadAfterSec: Option[Long],
        graceSec: Int
    ): List[(PoolKey, Option[Int], RunningNode)] =
      synchronized {
        val now = gone.headOption.getOrElse(Nil)
        if gone.size > 1 then gone = gone.tail
        now
      }

    @volatile var failRemove = false
    override def removeGoneServerNode(id: String, dead: Option[Long], graceSec: Int): Boolean =
      if failRemove then sys.error(s"cannot remove $id")
      goneReleaseNodes(dead, graceSec).exists(_._3.nodeId == id) && {
        journal.add(s"remove $id")
        true
      }

    override def deleteNode(nodeId: String): Unit =
      journal.add(s"delete $nodeId")
      others = others.view.mapValues(_.filterNot(_._2.nodeId == nodeId)).toMap
      super.deleteNode(nodeId)

    override def deleteNodesForPool(poolId: String): Unit =
      others = others - poolId
      super.deleteNodesForPool(poolId)

  private final class Fixture(
      owner: Option[Int] = Some(17),
      locks: PoolLocker = PoolLocker.noop
  ):
    val journal = new Journal
    val backend = new JournalingBackend(journal)
    val store   = new SharedStore(journal, owner)
    val sup     = new PoolSupervisor(backend, new NodeLoadTracker, store, locks = locks)
    sup.createTenant(Tenant("acme")).unsafeRunSync()
    sup
      .createTenantDb("acme", "db", TenantDbKind.InMemory, Map.empty, "", writerTrusted = true)
      .unsafeRunSync()

    def pool(key: PoolKey = Key, dual: Int = 1): Unit =
      sup.createPool(key, RoleDistribution(0, 0, dual)).unsafeRunSync()
      journal.clear()

    def ids(key: PoolKey = Key): List[String] = sup.get(key).get.nodes.map(_.nodeId).sorted

    def theirs(key: PoolKey, indexes: Int*): List[String] =
      val nodes = indexes.toList.map(i => other(key, i))
      val pid   = sup.poolId(key).get
      store.others = store.others.updated(pid, nodes.map(18 -> _))
      nodes.map(_.nodeId)

    def other(key: PoolKey, index: Int): RunningNode =
      RunningNode(
        PoolSupervisor.nodeId(key, index, Some(18)),
        key,
        Role.Dual,
        "10.0.0.7",
        21900,
        "tok",
        None,
        None,
        Instant.EPOCH
      )

    def gone(key: PoolKey, index: Int): (PoolKey, Option[Int], RunningNode) =
      (key, Some(18), other(key, index))

  "nodeId" should "name the node protocol before the index, only when there is one" in {
    PoolSupervisor.nodeId(Key, 3) shouldBe "quack--acme--acme-db--bi--3"
    PoolSupervisor.nodeId(Key, 3, Some(17)) shouldBe "quack--acme--acme-db--bi--p17--3"
  }

  it should "stay within 63 characters, one id per protocol, with a long name" in {
    // The last pool name whose plain id still fits without a protocol.
    val exact = PoolKey("acme", "acme_db", "p" * (63 - "quack--acme--acme-db----1".length))
    PoolSupervisor.nodeId(exact, 1).length shouldBe 63
    val long = PoolKey("acme", "acme_db", "p" * 80)
    for key <- List(exact, long) do
      val ids = List(None, Some(17), Some(18)).map(PoolSupervisor.nodeId(key, 1, _))
      ids.distinct should have size 3
      ids.foreach(_.length should be <= 63)
      ids.foreach(_ should fullyMatch regex "[a-z0-9]([-a-z0-9]*[a-z0-9])?")
      ids.foreach(_ should endWith("-1"))
  }

  "a supervisor with a node protocol" should "compose the ids of its nodes with it" in {
    val f = new Fixture
    f.pool(dual = 2)
    f.ids() shouldBe List(
      "quack--acme--acme-db--bi--p17--1",
      "quack--acme--acme-db--bi--p17--2"
    )
    f.sup.scale(Key, 3, RoleDistribution(0, 0, 3), force = true).unsafeRunSync()
    f.ids() should contain("quack--acme--acme-db--bi--p17--3")
  }

  "a supervisor without one" should "compose ids as before, and stop nothing of others" in {
    val f = new Fixture(owner = None)
    f.pool(dual = 2)
    f.ids() shouldBe List("quack--acme--acme-db--bi--1", "quack--acme--acme-db--bi--2")
    f.sup.reconcile().unsafeRunSync()
    f.journal.all.filterNot(_ == "abandoned") shouldBe empty
  }

  "deletePool" should "stop a node of another release that no row names, a repair pass not" in {
    val f = new Fixture
    f.pool()
    f.backend.unrecorded = Set("left")
    f.sup.reconcile().unsafeRunSync()
    f.journal.stopped should not contain "left"
    f.sup.deletePool(Key, force = true).unsafeRunSync()
    f.journal.stopped should contain("left")
  }

  "scale" should "stop another release's surplus over the new target and delete its rows" in {
    val f = new Fixture
    f.pool(dual = 3)
    val others = f.theirs(Key, 1, 2, 3)
    f.sup.scale(Key, 1, RoleDistribution(0, 0, 1), force = true).unsafeRunSync()
    f.journal.stopped should contain allOf (others(1), others(2))
    f.journal.stopped should not contain others.head
    f.journal.deletedRows should contain allOf (others(1), others(2))
    f.journal.deletedRows should not contain others.head
  }

  it should "stop it when none of this release's nodes changes" in {
    val f = new Fixture
    f.pool(dual = 1)
    val others = f.theirs(Key, 1, 2)
    f.sup.scale(Key, 1, RoleDistribution(0, 0, 1), force = true).unsafeRunSync()
    f.journal.stopped shouldBe List(others(1))
    f.journal.deletedRows shouldBe List(others(1))
  }

  "stopPool" should "stop every other release's node too" in {
    val f = new Fixture
    f.pool(dual = 1)
    val mine   = f.ids()
    val others = f.theirs(Key, 1, 2)
    f.sup.stopPool(Key, force = true).unsafeRunSync()
    f.journal.stopped should contain theSameElementsAs mine ++ others
    f.journal.deletedRows should contain allElementsOf others
  }

  it should "stop them when the pool is suspended" in {
    val f = new Fixture
    f.pool(dual = 1)
    f.sup.suspendPool(Key, "test").unsafeRunSync().isRight shouldBe true
    f.journal.clear()
    val others = f.theirs(Key, 1)
    f.sup.stopPool(Key, force = true).unsafeRunSync()
    f.journal.stopped shouldBe others
    f.journal.deletedRows shouldBe others
  }

  "deletePool" should "stop every release's nodes" in {
    val f = new Fixture
    f.pool(dual = 1)
    val mine   = f.ids()
    val others = f.theirs(Key, 1, 2)
    f.sup.deletePool(Key, force = true).unsafeRunSync()
    f.journal.stopped should contain theSameElementsAs mine ++ others
    f.journal.deletedRows should contain allElementsOf others
  }

  it should "leave another release's surplus running when told not to trim it" in {
    val f = new Fixture
    f.pool(dual = 2)
    val others = f.theirs(Key, 1, 2)
    f.sup
      .scale(Key, 1, RoleDistribution(0, 0, 1), force = true, trimOtherReleases = false)
      .unsafeRunSync()
    f.journal.stopped.intersect(others) shouldBe empty
    f.store.otherReleaseNodes(f.sup.poolId(Key).get).values.flatten.map(_.nodeId) should
      contain theSameElementsAs others
  }

  "reconcile" should "clear an absent gone release's node before its row goes, stopping nothing" in {
    val f = new Fixture
    f.pool()
    val id = f.theirs(Key, 1).head
    f.store.gone = List(List(f.gone(Key, 1)))
    f.sup.reconcile().unsafeRunSync()
    f.journal.all.filter(_.endsWith(id)) shouldBe List(s"clear $id", s"delete $id")
  }

  it should "release what an earlier release abandoned, at each pass" in {
    val f = new Fixture
    f.pool()
    f.sup.reconcile().unsafeRunSync()
    f.sup.reconcile().unsafeRunSync()
    f.journal.all shouldBe List("abandoned", "abandoned")
  }

  it should "leave a silent release's pod that still runs, and remove the row of an absent one" in {
    val f = new Fixture
    f.pool()
    val List(running, absent) = f.theirs(Key, 1, 2): @unchecked
    f.store.gone = List(List(f.gone(Key, 1), f.gone(Key, 2)))
    f.backend.pods = Some(Set(running))
    f.sup.reconcile().unsafeRunSync()
    f.journal.cleared shouldBe List(absent)
    f.journal.deletedRows shouldBe List(absent)
    f.journal.stopped shouldBe empty
  }

  it should "keep every row with no server while the runtime cannot look its pods up" in {
    val f = new Fixture
    f.pool()
    f.theirs(Key, 1)
    f.store.gone = List(List(f.gone(Key, 1)))
    f.backend.pods = None
    f.sup.reconcile().unsafeRunSync()
    f.journal.all.filterNot(_ == "abandoned") shouldBe empty
  }

  it should "keep the row of a node it could not clear, and go on with the other pools" in {
    val f = new Fixture
    f.pool()
    f.pool(Ops)
    val stuck = f.other(Key, 1).nodeId
    val other = f.other(Ops, 1).nodeId
    f.store.gone = List(List(f.gone(Key, 1), f.gone(Ops, 1)))
    f.backend.failStop = Set(stuck)
    f.sup.reconcile().unsafeRunSync()
    f.journal.deletedRows shouldBe List(other)
  }

  it should "remove a fleet node in one store step, and keep it while the store cannot" in {
    val f = new Fixture
    f.pool()
    val id          = f.theirs(Key, 1).head
    val (key, p, n) = f.gone(Key, 1)
    f.store.gone = List(List((key, p, n.copy(serverName = Some("srv")))))
    f.store.failRemove = true
    f.sup.reconcile().unsafeRunSync()
    f.journal.all.filterNot(_ == "abandoned") shouldBe empty
    f.store.failRemove = false
    f.sup.reconcile().unsafeRunSync()
    f.journal.all.filterNot(_ == "abandoned") shouldBe List(s"remove $id")
  }

  it should "leave a release that is back by the time the pool's lock is held" in {
    val f = new Fixture
    f.pool()
    f.store.gone = List(List(f.gone(Key, 1)), Nil)
    f.sup.reconcile().unsafeRunSync()
    f.journal.all.filterNot(_ == "abandoned") shouldBe empty
  }

  it should "look again before each node: a release back between two keeps the second" in {
    val f = new Fixture
    f.pool()
    val two = List(f.gone(Key, 1), f.gone(Key, 2))
    f.store.gone = List(two, two, Nil)
    f.sup.reconcile().unsafeRunSync()
    f.journal.cleared shouldBe List(f.other(Key, 1).nodeId)
  }

  it should "leave a pool whose lock another operation holds" in {
    var busy  = Set.empty[PoolKey]
    val locks = new PoolLocker:
      def withLock[A](key: PoolKey)(io: IO[A]): IO[A]                     = io
      override def tryWithLock[A](key: PoolKey)(io: IO[A]): IO[Option[A]] =
        if busy(key) then IO.pure(None) else io.map(Some(_))
    val f = new Fixture(locks = locks)
    f.pool()
    f.pool(Ops)
    busy = Set(Key)
    f.store.gone = List(List(f.gone(Key, 1), f.gone(Ops, 1)))
    f.sup.reconcile().unsafeRunSync()
    f.journal.cleared shouldBe List(f.other(Ops, 1).nodeId)
  }

  "suspendPool" should "leave another release's nodes to that release's reconcile" in {
    val f = new Fixture
    f.pool()
    val mine = f.ids()
    f.theirs(Key, 1)
    f.sup.suspendPool(Key, "test").unsafeRunSync().isRight shouldBe true
    f.journal.stopped shouldBe mine
    f.store.otherReleaseNodes(f.sup.poolId(Key).get).values.flatten should have size 1
  }

  "resumePool" should "compose the ids of the nodes with the node protocol" in {
    val f = new Fixture
    f.pool(dual = 2)
    f.sup.suspendPool(Key, "test").unsafeRunSync().isRight shouldBe true
    f.sup.resumePool(Key, "test").unsafeRunSync().isRight shouldBe true
    f.ids() shouldBe List(
      "quack--acme--acme-db--bi--p17--1",
      "quack--acme--acme-db--bi--p17--2"
    )
  }

  "setMaxConcurrent" should "not reach another release's node" in {
    val f = new Fixture
    f.pool()
    val id = f.theirs(Key, 1).head
    f.sup.setMaxConcurrent(Key, id, 3).unsafeRunSync().left.map(_.getClass) shouldBe
      Left(classOf[SupervisorError.NotFound])
    f.store.otherReleaseNodes(f.sup.poolId(Key).get).values.flatten.map(_.maxConcurrent) should
      not contain 3
  }

  "collectUnreadCredentials" should "collect each pool's under its lock, skipping a busy one" in {
    var held      = Set.empty[PoolKey]
    var collected = List.empty[(PoolKey, Boolean)]
    val maint     = PoolKey("acme", "acme_db", "__maint")
    val locks     = new PoolLocker:
      def withLock[A](key: PoolKey)(io: IO[A]): IO[A] =
        IO(held += key) *> io.guarantee(IO(held -= key))
      override def tryWithLock[A](key: PoolKey)(io: IO[A]): IO[Option[A]] =
        if key == Ops then IO.pure(None) else withLock(key)(io).map(Some(_))
    val backend = new QuackBackend:
      private val stub                                    = new StubQuackBackend()
      def allowsLocalFiles                                = true
      def start(spec: NodeSpec)                           = stub.start(spec)
      def stop(key: PoolKey, id: String)                  = stub.stop(key, id)
      def isAlive(id: String): Boolean                    = stub.isAlive(id)
      def discoverExisting()                              = stub.discoverExisting()
      def cleanup()                                       = stub.cleanup()
      override def unreadCredentialPools()                = IO.pure(Set(Key, Ops, maint))
      override def collectUnreadCredentials(key: PoolKey) =
        IO { collected = collected :+ (key -> held(key)) }
    val sup = new PoolSupervisor(
      backend,
      new NodeLoadTracker,
      new InMemoryControlPlaneStore,
      locks = locks
    )
    // However often it is found busy, it is never waited for: Ops's lock is only ever tried.
    (1 to 5).foreach(_ => sup.collectUnreadCredentials().unsafeRunSync())
    collected.distinct should contain theSameElementsAs List(Key -> true, maint -> true)
  }

  private def fleetThatCannotRelease(): (InMemoryFleetServerStore, FleetQuackBackend) =
    val store = new InMemoryFleetServerStore()
    val fleet = new FleetQuackBackend(
      store,
      FleetConfig(joinToken = "j"),
      nodeFiles = ai.starlake.quack.NodeFilesConfig()
    )
    store.failRelease = true
    (store, fleet)

  "another release's node whose claim the fleet cannot release" should
    "keep its row through a scale, which does not fail for it" in {
      val f = new Fixture
      f.pool()
      val others     = f.theirs(Key, 1, 2)
      val (_, fleet) = fleetThatCannotRelease()
      f.backend.fleet = Some(fleet)
      f.sup.scale(Key, 1, RoleDistribution(0, 0, 1), force = true).unsafeRunSync()
      f.journal.deletedRows shouldBe empty
      f.store.otherReleaseNodes(f.sup.poolId(Key).get).values.flatten.map(_.nodeId) should
        contain theSameElementsAs others
    }
