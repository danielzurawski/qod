package ai.starlake.quack.ondemand.state

import ai.starlake.quack.FleetConfig
import ai.starlake.quack.edge.adapter.NodeLoadTracker
import ai.starlake.quack.model.{
  Pool,
  PoolKey,
  Role,
  RoleDistribution,
  RunningNode,
  Tenant,
  TenantDb,
  TenantDbKind
}
import ai.starlake.quack.ondemand.PoolSupervisor
import ai.starlake.quack.ondemand.ha.{HaCoordinator, LockSession}
import ai.starlake.quack.ondemand.runtime.FleetQuackBackend
import ai.starlake.quack.ondemand.runtime.testkit.StubQuackBackend
import ai.starlake.quack.ondemand.state.testkit.TestPostgres
import cats.effect.unsafe.implicits.global
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.sql.{Connection, DriverManager}
import java.time.Instant
import scala.concurrent.{Await, ExecutionContext, Future}
import scala.concurrent.duration.*
import scala.util.{Try, Using}

/** Node rows by node protocol: two releases on one control plane. */
class NodeOwnershipStoreSpec extends AnyFlatSpec with Matchers:

  TestPostgres.dropStrayTestDatabases("qodown")

  private val Mine   = 17
  private val Theirs = 18
  private val Key    = PoolKey("t1", "db", "bi")

  /** One database with a pool, and a store per node protocol on it. */
  private final class Cluster(val url: String):
    private var opened = List.empty[PostgresControlPlaneStore]
    // The managers' monotonic clock: presence steadiness is measured on it.
    private var nanos = 0L

    def pass(seconds: Int): Unit = nanos += seconds.seconds.toNanos

    /** Writes presence every 10 s of the managers' clock, for `seconds`. */
    def beat(s: PostgresControlPlaneStore, seconds: Int): Unit =
      s.touchPresence()
      (1 to seconds / 10).foreach { _ =>
        pass(10)
        s.touchPresence()
      }

    def store(owner: Option[Int], timeoutMs: Int = 10000): PostgresControlPlaneStore =
      val s = new PostgresControlPlaneStore(
        url,
        TestPostgres.pgUser,
        TestPostgres.pgPass,
        poolSize = 2,
        nodeOwner = owner,
        releaseTimeoutMs = timeoutMs,
        nanoTime = () => nanos
      )
      opened = s :: opened
      s

    val mine: PostgresControlPlaneStore       = store(Some(Mine))
    val theirs: PostgresControlPlaneStore     = store(Some(Theirs))
    val unfiltered: PostgresControlPlaneStore = store(None)

    def sql(statement: String): Unit =
      Using.resource(DriverManager.getConnection(url, TestPostgres.pgUser, TestPostgres.pgPass)) {
        c => Using.resource(c.createStatement())(_.execute(statement)): Unit
      }

    /** A fleet server whose last heartbeat was `silentSec` ago and reported `protocol`, holding the
      * claim of `holds` and reporting it as `state`.
      */
    def server(
        name: String,
        protocol: Option[Int],
        silentSec: Int = 0,
        holds: Option[String] = None,
        state: String = "running"
    ): String =
      unfiltered.recordHeartbeat(
        Heartbeat(
          name,
          s"$name.local",
          21900,
          None,
          None,
          None,
          None,
          None,
          NodeReport(0, None, "none", None, None, None),
          sourceAddr = Some("127.0.0.1"),
          autoApprove = true,
          nodeProtocol = protocol
        )
      )
      sql(
        "UPDATE qodstate_fleet_heartbeat SET last_heartbeat_at = " +
          s"now() - interval '$silentSec seconds' WHERE name = '$name'"
      )
      // The heartbeat stores a state only for a claim already made: write both as they read back.
      holds.foreach { id =>
        sql(s"UPDATE qodstate_fleet_server SET assigned_node_id = '$id' WHERE name = '$name'")
        sql(s"UPDATE qodstate_fleet_heartbeat SET node_state = '$state' WHERE name = '$name'")
      }
      name

    def presenceAged(protocol: Int, sec: Int): Unit =
      sql(
        "UPDATE qodstate_release_presence SET last_seen_at = " +
          s"now() - interval '$sec seconds' WHERE node_protocol = $protocol"
      )

    /** The node_protocol column of each row, by node id. */
    def written(): Map[String, Option[Int]] =
      Using.resource(DriverManager.getConnection(url, TestPostgres.pgUser, TestPostgres.pgPass)) {
        c =>
          val rs =
            c.createStatement().executeQuery("SELECT node_id, node_protocol FROM qodstate_node")
          Iterator
            .continually(rs)
            .takeWhile(_.next())
            .map(r => r.getString(1) -> Option(r.getObject(2)).map(_.asInstanceOf[Number].intValue))
            .toMap
      }

    def close(): Unit = opened.foreach(_.close())

  private def withCluster(test: Cluster => Unit): Unit =
    TestPostgres.ensureReachable()
    val dbName = s"qodown_test_${System.nanoTime()}"
    TestPostgres.psql("postgres", s"""CREATE DATABASE "$dbName"""")
    try
      val url = TestPostgres.dbUrl(dbName)
      new LiquibaseRunner(url, TestPostgres.pgUser, TestPostgres.pgPass).run()
      val cluster = new Cluster(url)
      try
        seed(cluster.unfiltered)
        test(cluster)
      finally cluster.close()
    finally Try(TestPostgres.dropDatabase(dbName))

  private def seed(store: PostgresControlPlaneStore): Unit =
    store.upsertTenant(Tenant(id = "t1", displayName = "acme"))
    store.upsertTenantDb(
      TenantDb("td1", "t1", "db", TenantDbKind.InMemory, Map.empty, dataPath = "")
    )
    store.upsertPool(
      Pool(
        id = "p1",
        tenantId = "t1",
        tenantDbId = "td1",
        name = "bi",
        size = 1,
        distribution = RoleDistribution(0, 0, 1),
        maxConcurrentPerNode = 0
      )
    )

  private def node(id: String, server: Option[String] = None): RunningNode =
    RunningNode(
      id,
      Key,
      Role.Dual,
      "10.0.0.7",
      21900,
      "tok",
      None,
      None,
      Instant.EPOCH,
      serverName = server
    )

  private def ids(nodes: List[RunningNode]): List[String] = nodes.map(_.nodeId)

  private def assignment(nodeId: String, protocol: Int): FleetAssignment =
    FleetAssignment(
      1L,
      nodeId,
      Key,
      21900,
      "tok",
      "memory",
      Map.empty,
      objectStoreSql = "",
      extraSetupSql = "",
      nodeProtocol = Some(protocol)
    )

  private def otherIds(store: PostgresControlPlaneStore): Map[Option[Int], List[String]] =
    store.otherReleaseNodes("p1").view.mapValues(ids).toMap

  /** What `store` calls gone once its own presence has been steady long enough. */
  private def gone(
      c: Cluster,
      store: PostgresControlPlaneStore,
      deadAfterSec: Option[Long] = Some(600)
  ): List[(PoolKey, Option[Int], String)] =
    c.beat(store, 130)
    store.goneReleaseNodes(deadAfterSec).map((key, owner, n) => (key, owner, n.nodeId))

  private def serving(store: PostgresControlPlaneStore): Map[String, Int] =
    counts(store, Some(30))

  private def counts(
      store: PostgresControlPlaneStore,
      deadAfterSec: Option[Long]
  ): Map[String, Int] =
    store.otherReleaseServing(deadAfterSec).view.mapValues(_.serving.total).filter(_._2 > 0).toMap

  "A store with a node protocol" should "write it and list only its own rows" in withCluster { c =>
    c.mine.upsertNode(node("mine"), "p1")
    c.theirs.upsertNode(node("theirs"), "p1")
    c.written() shouldBe Map("mine" -> Some(Mine), "theirs" -> Some(Theirs))
    ids(c.mine.listNodes("p1")) shouldBe List("mine")
    ids(c.mine.snapshot().nodes) shouldBe List("mine")
    ids(c.theirs.listNodes("p1")) shouldBe List("theirs")
    ids(c.theirs.snapshot().nodes) shouldBe List("theirs")
    otherIds(c.mine) shouldBe Map(Some(Theirs) -> List("theirs"))
  }

  it should "reach another release's row by node id" in withCluster { c =>
    c.theirs.upsertNode(node("theirs"), "p1")
    c.mine.nodeExists("theirs") shouldBe true
    c.mine.setNodeMaxConcurrent("theirs", 3) shouldBe true
    c.mine.setNodeQuarantined("theirs", true)
    c.mine.listQuarantinedNodeIds() shouldBe Set("theirs")
    c.mine.deleteNodesForPool("p1")
    c.written() shouldBe empty
  }

  it should "own a row without a protocol by what its server reports" in withCluster { c =>
    val earlier = c.unfiltered
    earlier.upsertNode(node("on-mine", Some(c.server("a", Some(Mine)))), "p1")
    earlier.upsertNode(node("on-theirs", Some(c.server("b", Some(Theirs)))), "p1")
    earlier.upsertNode(node("on-silent-about-it", Some(c.server("d", None))), "p1")
    ids(c.mine.listNodes("p1")) shouldBe List("on-mine")
    ids(c.mine.snapshot().nodes) shouldBe List("on-mine")
    otherIds(c.mine) shouldBe
      Map(Some(Theirs) -> List("on-theirs"), None -> List("on-silent-about-it"))
  }

  it should "adopt a row with neither a protocol nor a server" in withCluster { c =>
    c.unfiltered.upsertNode(node("pod"), "p1")
    ids(c.mine.listNodes("p1")) shouldBe List("pod")
    ids(c.theirs.listNodes("p1")) shouldBe List("pod")
    ids(c.mine.snapshot().nodes) shouldBe List("pod")
    c.mine.otherReleaseNodes("p1") shouldBe empty
    serving(c.mine) shouldBe empty
    gone(c, c.mine) shouldBe empty
  }

  "A store without a node protocol" should "write NULL and filter nothing" in withCluster { c =>
    c.theirs.upsertNode(node("theirs"), "p1")
    c.unfiltered.upsertNode(node("local"), "p1")
    c.written()("local") shouldBe None
    c.unfiltered.upsertNode(node("theirs"), "p1")
    c.written()("theirs") shouldBe None
    c.theirs.upsertNode(node("theirs"), "p1")
    ids(c.unfiltered.listNodes("p1")) shouldBe List("local", "theirs")
    ids(c.unfiltered.snapshot().nodes) shouldBe List("local", "theirs")
    c.unfiltered.otherReleaseNodes("p1") shouldBe empty
    serving(c.unfiltered) shouldBe empty
    gone(c, c.unfiltered) shouldBe empty
    c.unfiltered.touchPresence()
    // No presence row was written: the other release's pod reads as gone.
    gone(c, c.mine).map(_._3) shouldBe List("theirs")
  }

  "reconcileView" should "list the rows listNodes lists" in withCluster { c =>
    c.mine.upsertNode(node("mine"), "p1")
    c.theirs.upsertNode(node("theirs"), "p1")
    c.unfiltered.upsertNode(node("earlier"), "p1")
    c.mine.reconcileView().get.nodes shouldBe Map("p1" -> c.mine.listNodes("p1"))
    c.mine.listNodes("p1").map(_.nodeId) shouldBe List("earlier", "mine")
  }

  "otherReleaseServing" should "count another release's fleet nodes that run on live servers" in
    withCluster { c =>
      def node2(id: String, protocol: Option[Int], silentSec: Int = 0, state: String = "running") =
        c.server(s"srv-$id", protocol, silentSec, holds = Some(id), state = state)
      c.theirs.upsertNode(node("live", Some(node2("live", Some(Theirs)))), "p1")
      c.theirs.upsertNode(node("silent", Some(node2("silent", Some(Theirs), 40))), "p1")
      c.theirs.upsertNode(node("replaced", Some(node2("replaced", Some(Mine)))), "p1")
      c.theirs.upsertNode(
        node("failed", Some(node2("failed", Some(Theirs), state = "failed"))),
        "p1"
      )
      // Its server's claim is released: the row is left over.
      c.theirs.upsertNode(node("released", Some(c.server("free", Some(Theirs)))), "p1")
      c.unfiltered.upsertNode(node("earlier", Some(node2("earlier", Some(16)))), "p1")
      c.mine.upsertNode(node("mine", Some(node2("mine", Some(Mine)))), "p1")
      // Neither release has a presence row: counted.
      serving(c.mine) shouldBe Map("p1" -> 2)
      // Silent for 40 s: counted until the fleet calls its server dead, never called so by None.
      counts(c.mine, Some(600)) shouldBe Map("p1" -> 3)
      counts(c.mine, None) shouldBe Map("p1" -> 3)
      c.theirs.setNodeQuarantined("live", quarantined = true)
      serving(c.mine) shouldBe Map("p1" -> 1)
    }

  it should "list a pool whose nodes elsewhere do not serve, with zero" in withCluster { c =>
    val server = c.server("a", Some(Theirs), holds = Some("late"), state = "none")
    c.theirs.upsertNode(node("late", Some(server)), "p1")
    c.mine.upsertNode(node("mine"), "p1")
    c.mine.otherReleaseServing(Some(30)).view.mapValues(o => (o.serving, o.nodes)).toMap shouldBe
      Map("p1" -> (RoleDistribution(0, 0, 0), Set("late")))
    c.theirs.otherReleaseServing(Some(30)).view.mapValues(_.serving.total).toMap shouldBe
      Map("p1" -> 1)
  }

  it should "count them by role" in withCluster { c =>
    c.theirs.upsertNode(node("r1").copy(role = Role.ReadOnly), "p1")
    c.theirs.upsertNode(node("r2").copy(role = Role.ReadOnly), "p1")
    c.theirs.upsertNode(node("w").copy(role = Role.WriteOnly), "p1")
    c.theirs.upsertNode(node("d"), "p1")
    c.mine.otherReleaseServing(Some(30)).view.mapValues(_.serving).toMap shouldBe
      Map("p1" -> RoleDistribution(1, 2, 1))
  }

  it should "follow the owner's presence row when it has one" in withCluster { c =>
    c.theirs.upsertNode(
      node("fleet", Some(c.server("a", Some(Theirs), holds = Some("fleet")))),
      "p1"
    )
    c.theirs.upsertNode(node("pod"), "p1")
    serving(c.mine) shouldBe Map("p1" -> 2)
    c.theirs.touchPresence()
    serving(c.mine) shouldBe Map("p1" -> 2)
    c.presenceAged(Theirs, 100)
    serving(c.mine) shouldBe Map("p1" -> 2)
    c.presenceAged(Theirs, 121)
    serving(c.mine) shouldBe empty
    c.theirs.touchPresence()
    serving(c.mine) shouldBe Map("p1" -> 2)
  }

  it should "carry the pool's stored target and whether it is in use" in withCluster { c =>
    c.theirs.upsertNode(node("pod"), "p1")
    def read = c.mine.otherReleaseServing(None)("p1")
    read.target shouldBe RoleDistribution(0, 0, 1)
    read.inUse shouldBe true
    def inUseAfter(set: String, unset: String): Boolean =
      c.sql(set)
      val inUse = read.inUse
      c.sql(unset)
      inUse
    for (table, flag) <- List(
        "qodstate_tenant" -> "disabled",
        "qodstate_pool"   -> "disabled",
        "qodstate_pool"   -> "suspended"
      )
    do
      inUseAfter(
        s"UPDATE $table SET $flag = true",
        s"UPDATE $table SET $flag = false"
      ) shouldBe false
    inUseAfter(
      "UPDATE qodstate_pool SET dist_dual = 0",
      "UPDATE qodstate_pool SET dist_dual = 1"
    ) shouldBe false
  }

  it should "give a row without a protocol to the release of the claim that moved it" in
    withCluster { c =>
      def moved(id: String, protocol: Int): Unit =
        c.unfiltered.upsertNode(node(id, Some(s"removed-$id")), "p1")
        c.server(s"new-$id", Some(protocol), holds = Some(id))
        c.unfiltered.setAssignment(s"new-$id", assignment(id, protocol))
      moved("to-mine", Mine)
      moved("to-theirs", Theirs)
      ids(c.mine.listNodes("p1")) shouldBe List("to-mine")
      ids(c.theirs.listNodes("p1")) shouldBe List("to-theirs")
      otherIds(c.mine) shouldBe Map(Some(Theirs) -> List("to-theirs"))
    }

  "a restore and a reconcile" should "rewrite the row of a node moved to another server" in
    withCluster { c =>
      c.unfiltered.upsertNode(node("n", Some("removed")), "p1")
      c.server("b", Some(Mine), holds = Some("n"))
      c.mine.setAssignment("b", assignment("n", Mine))
      val backend = new FleetQuackBackend(
        c.mine,
        FleetConfig(joinToken = "j"),
        nodeFiles = ai.starlake.quack.NodeFilesConfig()
      )
      backend.nodeRowExists = c.mine.nodeExists
      val sup = new PoolSupervisor(backend, new NodeLoadTracker, c.mine)
      sup.restore()
      sup.reconcile().unsafeRunSync()
      c.mine.listNodes("p1").map(n => n.nodeId -> n.serverName) shouldBe List("n" -> Some("b"))
      sup.list().flatMap(_.nodes.map(n => n.nodeId -> n.serverName)) shouldBe List("n" -> Some("b"))
      c.mine.get("b").flatMap(_.assignedNodeId) shouldBe Some("n")
    }

  "goneReleaseNodes" should "name a fleet node of a server silent longer than the fleet allows" in
    withCluster { c =>
      c.theirs.upsertNode(node("within", Some(c.server("a", Some(Theirs), 500))), "p1")
      c.theirs.upsertNode(node("past", Some(c.server("b", Some(Theirs), 700))), "p1")
      // An earlier release writes no presence, and its managers may still use a silent server.
      gone(c, c.mine) shouldBe empty
      c.theirs.touchPresence()
      c.presenceAged(Theirs, 130)
      // No manager of that release is left, yet the server runs: not gone.
      gone(c, c.mine) shouldBe List((Key, Some(Theirs), "past"))
      gone(c, c.mine, Some(300)).map(_._3) shouldBe List("past", "within")
      // A fleet that never calls a server dead: silence alone tells nothing.
      gone(c, c.mine, None) shouldBe empty
    }

  it should "name a fleet node whose server reports another protocol, or is not known" in
    withCluster { c =>
      c.theirs.upsertNode(node("to-mine", Some(c.server("a", Some(Mine)))), "p1")
      c.theirs.upsertNode(node("to-none", Some(c.server("b", None))), "p1")
      c.theirs.upsertNode(node("removed", Some("no-such-server")), "p1")
      gone(c, c.mine, None).map(_._3) shouldBe List("removed", "to-mine", "to-none")
    }

  it should "leave every row of a release whose presence is fresh to that release" in withCluster {
    c =>
      c.theirs.upsertNode(node("to-mine", Some(c.server("a", Some(Mine)))), "p1")
      c.theirs.upsertNode(node("silent", Some(c.server("b", Some(Theirs), 700))), "p1")
      c.theirs.upsertNode(node("removed", Some("no-such-server")), "p1")
      c.theirs.touchPresence()
      gone(c, c.mine) shouldBe empty
      c.presenceAged(Theirs, 130)
      gone(c, c.mine).map(_._3) shouldBe List("removed", "silent", "to-mine")
  }

  it should "leave this release's own nodes alone" in withCluster { c =>
    c.mine.upsertNode(node("silent", Some(c.server("a", Some(Mine), 900))), "p1")
    c.mine.upsertNode(node("pod"), "p1")
    gone(c, c.mine) shouldBe empty
  }

  it should "name a node with no server once its release's presence is missing or old" in withCluster {
    c =>
      c.theirs.upsertNode(node("pod"), "p1")
      gone(c, c.mine) shouldBe List((Key, Some(Theirs), "pod"))
      c.theirs.touchPresence()
      gone(c, c.mine) shouldBe empty
      c.presenceAged(Theirs, 100)
      gone(c, c.mine) shouldBe empty
      c.presenceAged(Theirs, 130)
      gone(c, c.mine) shouldBe List((Key, Some(Theirs), "pod"))
  }

  private def silentNode(c: Cluster): Unit =
    c.theirs.touchPresence()
    c.presenceAged(Theirs, 900)
    c.theirs.upsertNode(node("n", Some(c.server("a", Some(Theirs), 700, holds = Some("n")))), "p1")
    c.beat(c.mine, 130)
    c.mine.goneReleaseNodes(Some(600)).map(_._3.nodeId) shouldBe List("n")

  private def kept(c: Cluster): (Option[String], Boolean) =
    (c.mine.get("a").flatMap(_.assignedNodeId), c.mine.nodeExists("n"))

  "removeGoneServerNode" should "release the claim and delete the row of a silent server's node" in
    withCluster { c =>
      silentNode(c)
      c.mine.removeGoneServerNode("n", Some(600)) shouldBe true
      kept(c) shouldBe ((None, false))
    }

  it should "keep both when the server has reported again" in withCluster { c =>
    silentNode(c)
    c.sql("UPDATE qodstate_fleet_heartbeat SET last_heartbeat_at = now() WHERE name = 'a'")
    c.mine.removeGoneServerNode("n", Some(600)) shouldBe false
    kept(c) shouldBe ((Some("n"), true))
  }

  it should "keep both when another server holds the claim" in withCluster { c =>
    silentNode(c)
    c.sql("UPDATE qodstate_fleet_server SET assigned_node_id = NULL WHERE name = 'a'")
    c.server("b", Some(Theirs), 1, holds = Some("n"))
    c.mine.goneReleaseNodes(Some(600)) shouldBe Nil
    c.mine.removeGoneServerNode("n", Some(600)) shouldBe false
    c.mine.get("b").flatMap(_.assignedNodeId) shouldBe Some("n")
    c.mine.nodeExists("n") shouldBe true
  }

  it should "release an untagged claim whose holder reports this release's protocol" in withCluster {
    c =>
      silentNode(c)
      c.sql("UPDATE qodstate_fleet_server SET assigned_node_id = NULL WHERE name = 'a'")
      c.server("b", Some(Mine), 1, holds = Some("n"))
      c.mine.removeGoneServerNode("n", Some(600)) shouldBe true
      c.mine.get("b").flatMap(_.assignedNodeId) shouldBe None
      c.mine.nodeExists("n") shouldBe false
  }

  it should "keep both when the holder's claim was made by this release" in withCluster { c =>
    silentNode(c)
    c.sql("UPDATE qodstate_fleet_server SET assigned_node_id = NULL WHERE name = 'a'")
    c.server("b", Some(Mine), 1, holds = Some("n"))
    c.mine.setAssignment("b", assignment("n", Mine))
    c.mine.removeGoneServerNode("n", Some(600)) shouldBe false
    c.mine.get("b").flatMap(_.assignedNodeId) shouldBe Some("n")
    c.mine.nodeExists("n") shouldBe true
  }

  "releaseOrphanClaim" should "release a running claim only when an earlier release made it" in
    withCluster { c =>
      def claimed(name: String, protocol: Int, assignment: String): FleetClaim =
        c.server(name, Some(protocol), holds = Some(s"node-$name"))
        c.sql(
          "UPDATE qodstate_fleet_server SET claimed_at = now() - interval '900 seconds', " +
            s"assignment = '$assignment' WHERE name = '$name'"
        )
        FleetClaim(name, s"node-$name", "t")
      def released(claim: FleetClaim) = c.mine.releaseOrphanClaim(claim, 120, Some(600))
      released(claimed("tagged", Mine, s"""{"token": "t", "nodeProtocol": $Mine}""")) shouldBe false
      released(claimed("old-server", Theirs, """{"token": "t"}""")) shouldBe false
      released(claimed("upgraded", Mine, """{"token": "t"}""")) shouldBe true
    }

  it should "keep both when the release's presence has been renewed" in withCluster { c =>
    silentNode(c)
    c.theirs.touchPresence()
    c.mine.removeGoneServerNode("n", Some(600)) shouldBe false
    kept(c) shouldBe ((Some("n"), true))
  }

  /** Returns once `n` statements of this database wait on a lock, as `c` sees them. */
  private def awaitWaiting(c: Connection, n: Int): Unit =
    def waiting(): Int =
      Using.resource(c.createStatement()) { st =>
        st.execute("SELECT pg_stat_clear_snapshot()")
        val rs = st.executeQuery(
          "SELECT count(*) FROM pg_stat_activity " +
            "WHERE datname = current_database() AND wait_event_type = 'Lock'"
        )
        rs.next()
        rs.getInt(1)
      }
    val deadline = System.nanoTime() + 5.seconds.toNanos
    while waiting() < n && System.nanoTime() < deadline do Thread.sleep(20)
    waiting() shouldBe n

  it should "wait for a report being written, and then keep both" in withCluster { c =>
    silentNode(c)
    Using.resource(DriverManager.getConnection(c.url, TestPostgres.pgUser, TestPostgres.pgPass)) {
      blocker =>
        given ExecutionContext = ExecutionContext.global
        blocker.setAutoCommit(false)
        Using.resource(blocker.createStatement())(
          _.execute("UPDATE qodstate_fleet_heartbeat SET last_heartbeat_at = now()")
        )
        val removal = Future(c.mine.removeGoneServerNode("n", Some(600)))
        awaitWaiting(blocker, 1)
        blocker.commit()
        Await.result(removal, 10.seconds) shouldBe false
    }
    kept(c) shouldBe ((Some("n"), true))
  }

  it should "hold a heartbeat until the claim is gone" in withCluster { c =>
    silentNode(c)
    Using.resource(DriverManager.getConnection(c.url, TestPostgres.pgUser, TestPostgres.pgPass)) {
      blocker =>
        blocker.setAutoCommit(false)
        // Holds the removal between its release and its row delete.
        Using.resource(blocker.createStatement())(
          _.execute("SELECT 1 FROM qodstate_node WHERE node_id = 'n' FOR UPDATE")
        )
        given ExecutionContext = ExecutionContext.global
        val removal            = Future(c.mine.removeGoneServerNode("n", Some(600)))
        awaitWaiting(blocker, 1)
        val beat = Future(
          c.unfiltered.recordHeartbeat(
            Heartbeat(
              "a",
              "a.local",
              21900,
              None,
              None,
              None,
              None,
              None,
              NodeReport(0, Some("n"), "running", None, None, None),
              sourceAddr = Some("127.0.0.1"),
              autoApprove = true,
              nodeProtocol = Some(Theirs)
            )
          ) -> c.unfiltered.get("a").flatMap(_.assignedNodeId)
        )
        awaitWaiting(blocker, 2)
        beat.isCompleted shouldBe false
        blocker.rollback()
        Await.result(removal, 10.seconds) shouldBe true
        Await.result(beat, 10.seconds)._2 shouldBe None
    }
  }

  private def nodeLeader(c: Cluster, protocol: Int): HaCoordinator =
    val coordinator = new HaCoordinator(
      c.url,
      TestPostgres.pgUser,
      TestPostgres.pgPass,
      LockSession(3),
      handlers = Map.empty,
      onAcquired = () => (),
      nodeProtocol = protocol
    )
    coordinator.tickNow()
    coordinator.leadsNodes shouldBe true
    coordinator

  /** A protocol whose node lock key hashes below zero, and one above: pg_locks shows the two halves
    * unsigned.
    */
  private def protocolsOfBothSigns(c: Cluster): List[Int] =
    Using.resource(DriverManager.getConnection(c.url, TestPostgres.pgUser, TestPostgres.pgPass)) {
      connection =>
        val rs = connection
          .createStatement()
          .executeQuery(
            s"SELECT min(p) FROM generate_series(100, 200) p " +
              s"GROUP BY hashtext('${HaCoordinator.NodeLockKeyPrefix}' || p) < 0"
          )
        Iterator.continually(rs).takeWhile(_.next()).map(_.getInt(1)).toList
    }

  "A release whose node lock is held" should "be present however old its presence row is" in
    withCluster { c =>
      val protocols = protocolsOfBothSigns(c)
      protocols should have size 2
      protocols.foreach { p =>
        val release = c.store(Some(p))
        release.upsertNode(node(s"n$p"), "p1")
        release.touchPresence()
        c.presenceAged(p, 900)
      }
      val names = protocols.map(p => s"n$p").sorted
      gone(c, c.mine).map(_._3) shouldBe names
      serving(c.mine) shouldBe empty
      val leaders = protocols.map(nodeLeader(c, _))
      try
        gone(c, c.mine) shouldBe empty
        serving(c.mine) shouldBe Map("p1" -> 2)
      finally leaders.foreach(_.close())
      // The server drops a closed session's locks a moment after the close.
      val deadline = System.nanoTime() + 5.seconds.toNanos
      while gone(c, c.mine).size < 2 && System.nanoTime() < deadline do Thread.sleep(20)
      gone(c, c.mine).map(_._3) shouldBe names
      serving(c.mine) shouldBe empty
    }

  it should "not count for another protocol" in withCluster { c =>
    c.theirs.upsertNode(node("pod"), "p1")
    c.theirs.touchPresence()
    c.presenceAged(Theirs, 900)
    val other = nodeLeader(c, Theirs + 100)
    try
      gone(c, c.mine).map(_._3) shouldBe List("pod")
      serving(c.mine) shouldBe empty
    finally other.close()
  }

  // After a database outage every timestamp the other release wrote is old, though it runs.
  "a manager" should "call nothing gone before its own presence has been steady for two minutes" in
    withCluster { c =>
      c.theirs.upsertNode(node("fleet", Some(c.server("a", Some(Theirs), 900))), "p1")
      c.theirs.upsertNode(node("pod"), "p1")
      c.theirs.touchPresence()
      c.presenceAged(Theirs, 900)
      def now = c.mine.goneReleaseNodes(Some(600)).map(_._3.nodeId)
      now shouldBe empty
      c.beat(c.mine, 110)
      now shouldBe empty
      c.beat(c.mine, 10)
      now shouldBe List("fleet", "pod")
      // A pause breaks it.
      c.pass(31)
      now shouldBe empty
    }

  it should "not be settled after a break until its writes are steady again" in withCluster { c =>
    c.mine.presenceSettled shouldBe true
    c.mine.touchPresence()
    c.mine.presenceSettled shouldBe true
    c.pass(31)
    c.mine.presenceSettled shouldBe false
    c.beat(c.mine, 20)
    c.mine.presenceSettled shouldBe false
    c.beat(c.mine, 10)
    c.mine.presenceSettled shouldBe true
  }

  "the release statements" should "give up when the database does not answer" in withCluster { c =>
    val quick = c.store(Some(Mine), timeoutMs = 500)
    Using.resource(DriverManager.getConnection(c.url, TestPostgres.pgUser, TestPostgres.pgPass)) {
      blocker =>
        blocker.setAutoCommit(false)
        Using.resource(blocker.createStatement())(
          _.execute("LOCK TABLE qodstate_release_presence IN ACCESS EXCLUSIVE MODE")
        )
        Try(quick.touchPresence()).isFailure shouldBe true
        Try(serving(quick)).isFailure shouldBe true
        blocker.rollback()
    }
    // The break is remembered, and the next beat records the presence.
    quick.presenceSettled shouldBe false
    quick.touchPresence()
    serving(quick) shouldBe empty
  }

  "touchPresence" should "say nothing once the store is closed" in withCluster { c =>
    val closed = c.store(Some(Mine))
    closed.close()
    noException should be thrownBy closed.touchPresence()
  }

  "stopPool" should "stop this release's own nodes of a pool another release suspended" in
    withCluster { c =>
      val pool    = PoolKey("globex", "globex_db", "sales")
      val backend = new StubQuackBackend()
      val mine    = new PoolSupervisor(backend, new NodeLoadTracker, c.mine)
      mine.createTenant(Tenant("globex")).unsafeRunSync()
      mine
        .createTenantDb("globex", "db", TenantDbKind.InMemory, Map.empty, "", writerTrusted = true)
        .unsafeRunSync()
      mine.createPool(pool, RoleDistribution(0, 0, 1)).unsafeRunSync()
      val ids    = mine.get(pool).get.nodes.map(_.nodeId)
      val theirs = new PoolSupervisor(new StubQuackBackend(), new NodeLoadTracker, c.theirs)
      theirs.restore()
      // The other release suspends: it drains its own nodes, none here, and sets the flag.
      theirs.suspendPool(pool, "test").unsafeRunSync().isRight shouldBe true
      ids.map(backend.isAlive) shouldBe List(true)
      mine.stopPool(pool, force = true).unsafeRunSync()
      ids.map(backend.isAlive) shouldBe List(false)
      c.mine.listNodes(mine.poolId(pool).get) shouldBe empty
    }
