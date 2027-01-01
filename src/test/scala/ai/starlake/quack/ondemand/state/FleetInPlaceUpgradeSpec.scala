package ai.starlake.quack.ondemand.state

import ai.starlake.quack.{FleetConfig, NodeAuthzLimitsConfig, NodeFilesConfig}
import ai.starlake.quack.edge.adapter.NodeLoadTracker
import ai.starlake.quack.edge.authz.NodeKeys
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
import ai.starlake.quack.ondemand.api.{FleetHandlers, FleetHeartbeatRequest, FleetNodeReportDto}
import ai.starlake.quack.ondemand.runtime.{FleetQuackBackend, QodNodeBinary}
import ai.starlake.quack.ondemand.state.testkit.TestPostgres
import cats.effect.unsafe.implicits.global
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.net.InetAddress
import java.nio.charset.StandardCharsets
import java.security.MessageDigest
import java.sql.DriverManager
import java.time.Instant
import java.util.HexFormat
import scala.concurrent.Await
import scala.concurrent.duration.*
import scala.util.{Try, Using}

/** A fleet of 0.20.0, whose claims name no node protocol, after its manager was upgraded: each `qod
  * fleet join` comes back on this release under its own name. The manager, its store and its
  * heartbeat route are the real ones; only the join processes are played.
  */
class FleetInPlaceUpgradeSpec extends AnyFlatSpec with Matchers:

  TestPostgres.dropStrayTestDatabases("qodupg")

  private val Current = QodNodeBinary.Protocol
  private val Earlier = Current - 1
  private val Key     = PoolKey("t1", "db", "bi")
  private val Size    = 2

  /** The `qod fleet join` of this release on `name`: reports what it runs, runs what it is given.
    */
  private final class Join(val name: String):
    @volatile private var runs: Option[(Long, String, String)] = None
    def nodeId: Option[String]                                 = runs.map(_._2)

    def beat(handlers: FleetHandlers): Unit =
      val report = runs match
        case None                     => FleetNodeReportDto(0, None, "none", None, None, None)
        case Some((epoch, id, token)) =>
          val digest = MessageDigest
            .getInstance("SHA-256")
            .digest(token.getBytes(StandardCharsets.UTF_8))
          FleetNodeReportDto(
            epoch,
            Some(id),
            "running",
            Some(1L),
            None,
            Some(Instant.now().toString),
            tokenSha256 = Some(HexFormat.of().formatHex(digest))
          )
      val answer = handlers
        .heartbeat(
          FleetHeartbeatRequest(
            name,
            s"$name.local",
            21900,
            None,
            None,
            None,
            None,
            None,
            report,
            nodeProtocol = Some(Current)
          ),
          Some("secret"),
          Some(InetAddress.getLoopbackAddress),
          None
        )
        .unsafeRunSync()
      runs = answer.toOption.get.assignment.map(a => (a.epoch, a.nodeId, a.token))

  private final class Fleet(url: String):
    private def store(owner: Option[Int]) =
      new PostgresControlPlaneStore(
        url,
        TestPostgres.pgUser,
        TestPostgres.pgPass,
        poolSize = 4,
        nodeOwner = owner
      )
    // Writes as 0.20.0 does: no node protocol on a row nor in a claim.
    private val earlier = store(None)
    private val current = store(Some(Current))
    private val cfg = FleetConfig(joinToken = "secret", heartbeatSec = 1, startupTimeoutSec = 20)
    private val backend =
      new FleetQuackBackend(
        current,
        cfg,
        pollInterval = 50.millis,
        nodeFiles = NodeFilesConfig()
      )
    backend.nodeRowExists = current.nodeExists

    earlier.upsertTenant(Tenant(id = "t1", displayName = "acme"))
    earlier.upsertTenantDb(
      TenantDb("td1", "t1", "db", TenantDbKind.InMemory, Map.empty, dataPath = "")
    )
    earlier.upsertPool(
      Pool(
        id = "p1",
        tenantId = "t1",
        tenantDbId = "td1",
        name = "bi",
        size = Size,
        distribution = RoleDistribution(0, 0, Size),
        maxConcurrentPerNode = 0
      )
    )

    private lazy val sup =
      val s = new PoolSupervisor(backend, new NodeLoadTracker, current)
      s.restore()
      s
    private val handlers = new FleetHandlers(
      current,
      cfg,
      backend = Some(backend),
      nodeKeys = NodeKeys.ephemeral(),
      nodeAuthzLimits = NodeAuthzLimitsConfig(),
      nodeFiles = NodeFilesConfig(),
      readEnv = _ => None
    )
    private var joins = List.empty[Join]

    private def sql(statement: String): Unit =
      Using.resource(DriverManager.getConnection(url, TestPostgres.pgUser, TestPostgres.pgPass)) {
        c => Using.resource(c.createStatement())(_.execute(statement)): Unit
      }

    /** A server of 0.20.0, with the node it runs when given one. */
    def earlierServer(name: String, runs: Option[String] = None): Unit =
      earlier.recordHeartbeat(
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
          nodeProtocol = Some(Earlier)
        )
      )
      runs.foreach { id =>
        // This store claims only servers of its own protocol, so the claim is written by hand.
        sql(
          s"UPDATE qodstate_fleet_server SET assigned_node_id = '$id', assignment_epoch = 1, " +
            s"claimed_at = now() - interval '1 hour' WHERE name = '$name'"
        )
        earlier.setAssignment(
          name,
          FleetAssignment(
            1L,
            id,
            Key,
            21900,
            s"tok-$name",
            "memory",
            Map.empty,
            objectStoreSql = "",
            extraSetupSql = ""
          )
        )
        sql(s"UPDATE qodstate_fleet_heartbeat SET node_state = 'running' WHERE name = '$name'")
        earlier.upsertNode(
          RunningNode(
            id,
            Key,
            Role.Dual,
            s"$name.local",
            21900,
            s"tok-$name",
            None,
            None,
            Instant.EPOCH,
            serverName = Some(name)
          ),
          "p1"
        )
      }

    /** One reconcile pass, every upgraded join heartbeating meanwhile. */
    def reconcile(): Unit =
      val pass = sup.reconcile().unsafeToFuture()
      val end  = 60.seconds.fromNow
      while !pass.isCompleted && end.hasTimeLeft() do
        joins.foreach(_.beat(handlers))
        Thread.sleep(50)
      Await.result(pass, 1.second)

    /** Restarts the join of `name` on this release, then lets reconcile run. */
    def upgrade(name: String): Join =
      val join = new Join(name)
      join.beat(handlers)
      joins = joins :+ join
      reconcile()
      join

    def nodes: Int = current.listNodes("p1").size

    def close(): Unit =
      earlier.close()
      current.close()

  private def withFleet(test: Fleet => Unit): Unit =
    TestPostgres.ensureReachable()
    val dbName = s"qodupg_test_${System.nanoTime()}"
    TestPostgres.psql("postgres", s"""CREATE DATABASE "$dbName"""")
    try
      val url = TestPostgres.dbUrl(dbName)
      new LiquibaseRunner(url, TestPostgres.pgUser, TestPostgres.pgPass).run()
      val fleet = new Fleet(url)
      try
        fleet.earlierServer("w1", runs = Some("quack--t1--db--bi--1"))
        fleet.earlierServer("w2", runs = Some("quack--t1--db--bi--2"))
        test(fleet)
      finally fleet.close()
    finally Try(TestPostgres.dropDatabase(dbName))

  "A fleet of 0.20.0 upgraded in place" should "keep its free server free, whichever join restarts first" in
    withFleet { fleet =>
      fleet.earlierServer("w3")
      // The pool has no node of this release yet, so the free server takes one.
      val w3 = fleet.upgrade("w3")
      w3.nodeId should not be empty
      val joins = List(w3, fleet.upgrade("w1"), fleet.upgrade("w2"))
      fleet.reconcile()
      fleet.nodes shouldBe Size
      joins.count(_.nodeId.isDefined) shouldBe Size
    }

  it should "run a node on each server again at the next reconcile when none was free" in
    withFleet { fleet =>
      val w1 = fleet.upgrade("w1")
      w1.nodeId should not be empty
      val w2 = fleet.upgrade("w2")
      w2.nodeId should not be empty
      fleet.reconcile()
      fleet.nodes shouldBe Size
      List(w1, w2).count(_.nodeId.isDefined) shouldBe Size
    }

  "An old server back on this release" should "add no node to a pool new servers already serve" in
    withFleet { fleet =>
      val serving = List(fleet.upgrade("n1"), fleet.upgrade("n2"))
      serving.count(_.nodeId.isDefined) shouldBe Size
      val back = List(fleet.upgrade("w1"), fleet.upgrade("w2"))
      fleet.reconcile()
      fleet.nodes shouldBe Size
      serving.count(_.nodeId.isDefined) shouldBe Size
      back.flatMap(_.nodeId) shouldBe Nil
    }
