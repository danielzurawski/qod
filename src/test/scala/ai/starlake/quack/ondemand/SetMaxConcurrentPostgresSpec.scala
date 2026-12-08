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
import ai.starlake.quack.ondemand.state.{
  FleetAssignment,
  Heartbeat,
  LiquibaseRunner,
  NodeReport,
  PostgresControlPlaneStore
}
import ai.starlake.quack.ondemand.state.testkit.TestPostgres
import cats.effect.IO
import cats.effect.unsafe.implicits.global
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.time.Instant
import scala.concurrent.duration.*
import scala.util.Try

/** The node concurrency operation changes a node row that publication wrote; it never writes the
  * row itself, and answers not found when there is none. Runs on Postgres with a second connection
  * in the role of the orphan release.
  */
class SetMaxConcurrentPostgresSpec extends AnyFlatSpec with Matchers:

  TestPostgres.dropStrayTestDatabases("qodmaxc")

  /** Claims a fleet server for each node it starts, as the fleet backend does. */
  private final class ClaimingBackend(store: PostgresControlPlaneStore) extends QuackBackend:
    def allowsLocalFiles                       = true
    def start(spec: NodeSpec): IO[RunningNode] = IO.blocking {
      val token = s"tok-${spec.nodeId}"
      val row   = store
        .claim(
          FleetAssignment(
            0,
            spec.nodeId,
            spec.poolKey,
            21900,
            token,
            "memory",
            Map.empty,
            "",
            "",
            ""
          ),
          30,
          None
        )
        .toOption
        .get
      RunningNode(
        spec.nodeId,
        spec.poolKey,
        spec.role,
        row.advertiseHost,
        row.nodePort,
        token,
        None,
        None,
        Instant.EPOCH,
        maxConcurrent = spec.maxConcurrent,
        serverName = Some(row.name)
      )
    }
    def stop(key: PoolKey, id: String): IO[Unit]  = IO.unit
    def isAlive(id: String): Boolean              = true
    def discoverExisting(): IO[List[RunningNode]] = IO.pure(Nil)
    def cleanup(): IO[Unit]                       = IO.unit

  private def withSupervisor(
      test: (PostgresControlPlaneStore, PoolSupervisor, PoolKey, String, String) => Unit
  ): Unit =
    if !TestPostgres.reachable then cancel("local Postgres not reachable (SL_TEST_PG_* envs)")
    val dbName = s"qodmaxc_test_${System.nanoTime()}"
    TestPostgres.psql("postgres", s"""CREATE DATABASE "$dbName"""")
    try
      val url = TestPostgres.dbUrl(dbName)
      new LiquibaseRunner(url, TestPostgres.pgUser, TestPostgres.pgPass).run()
      val store = new PostgresControlPlaneStore(url, TestPostgres.pgUser, TestPostgres.pgPass)
      try
        store.recordHeartbeat(
          Heartbeat(
            "a",
            "10.0.0.1",
            21900,
            Some("t"),
            Some("linux"),
            Some("1.5"),
            Some(8),
            None,
            NodeReport(0, None, "none", None, None, None),
            sourceAddr = Some("10.0.0.1"),
            autoApprove = true
          )
        )
        val sup = new PoolSupervisor(new ClaimingBackend(store), new NodeLoadTracker, store)
        sup.createTenant(Tenant("acme")).unsafeRunSync()
        sup
          .createTenantDb(
            "acme",
            "db",
            TenantDbKind.InMemory,
            Map.empty,
            dataPath = "",
            writerTrusted = true
          )
          .unsafeRunSync()
        val key = PoolKey("acme", "acme_db", "bi")
        sup.createPool(key, RoleDistribution(0, 0, 1)).unsafeRunSync()
        val nodeId = store.listNodes(sup.poolId(key).get).map(_.nodeId).head
        test(store, sup, key, nodeId, url)
      finally store.close()
    finally Try(TestPostgres.dropDatabase(dbName))

  "setMaxConcurrent" should
    "answer not found and write no row for a node whose claim an orphan release clears meanwhile" in withSupervisor {
      (store, sup, key, nodeId, url) =>
        val release =
          java.sql.DriverManager.getConnection(url, TestPostgres.pgUser, TestPostgres.pgPass)
        try
          val st = release.createStatement()
          // The node is in the supervisor's cache but has no row yet, as while its batch starts.
          st.executeUpdate(s"DELETE FROM qodstate_node WHERE node_id = '$nodeId'")
          // Then the order of the orphan release: it locks the server row, reads no node row, and
          // only then clears the claim and commits.
          release.setAutoCommit(false)
          st.executeQuery("SELECT 1 FROM qodstate_fleet_server WHERE name = 'a' FOR UPDATE").close()
          val seen =
            st.executeQuery(s"SELECT count(*) FROM qodstate_node WHERE node_id = '$nodeId'")
          seen.next(); seen.getInt(1) shouldBe 0; seen.close()
          // Bounded: the set runs on a fiber of its own and only the wait for its answer times
          // out, as its JDBC call cannot be interrupted. A set that waited on the server row the
          // release holds fails here; closing the release connection below then frees it.
          sup
            .setMaxConcurrent(key, nodeId, 7)
            .start
            .flatMap(_.joinWithNever.timeout(10.seconds))
            .unsafeRunSync() match
            case Left(SupervisorError.NotFound(m)) => m should include("has no node row")
            case other                             => fail(s"expected NotFound, got $other")
          sup.get(key).get.nodes.map(_.maxConcurrent) shouldBe List(0)
          st.executeUpdate(
            "UPDATE qodstate_fleet_server SET assigned_node_id = NULL, assignment = NULL, " +
              "claimed_at = NULL, assignment_epoch = assignment_epoch + 1 WHERE name = 'a'"
          )
          release.commit()
        finally release.close()
        store.nodeExists(nodeId) shouldBe false
    }

  it should "change the max concurrency of a node row that exists" in withSupervisor {
    (store, sup, key, nodeId, _) =>
      sup.setMaxConcurrent(key, nodeId, 7).unsafeRunSync().map(_.maxConcurrent) shouldBe Right(7)
      store.listNodes(sup.poolId(key).get).map(n => (n.nodeId, n.maxConcurrent)) shouldBe
        List((nodeId, 7))
  }
