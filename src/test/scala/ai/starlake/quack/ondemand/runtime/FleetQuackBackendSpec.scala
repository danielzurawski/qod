package ai.starlake.quack.ondemand.runtime

import ai.starlake.quack.FleetConfig
import ai.starlake.quack.model.{NodePlacement, NodeSpec, NodeToleration, PoolKey, Role}
import ai.starlake.quack.ondemand.fleet.ServerLiveness
import ai.starlake.quack.ondemand.runtime.testkit.LogCapture
import ai.starlake.quack.ondemand.state.{
  ClaimMiss,
  FleetAssignment,
  FleetClaim,
  FleetServerRow,
  FleetServerStore,
  Heartbeat,
  InMemoryFleetServerStore,
  NodeReport
}
import cats.effect.{IO, Ref}
import cats.effect.unsafe.implicits.global
import ch.qos.logback.classic.Level
import org.scalatest.concurrent.{Signaler, ThreadSignaler, TimeLimitedTests}
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import org.scalatest.time.{Seconds, Span}

import java.time.Instant
import java.util.concurrent.TimeoutException
import scala.concurrent.duration._

class FleetQuackBackendSpec extends AnyFlatSpec with Matchers with TimeLimitedTests:

  // Most tests freeze the clock and move it by hand, so a start whose wait never ends would hang
  // the suite: every test fails after a minute instead (the thread running it is interrupted).
  override val timeLimit: Span               = Span(60, Seconds)
  override val defaultTestSignaler: Signaler = ThreadSignaler

  /** The one movable instant behind both the store's clock and the backend's deadline clock. A
    * FakeAgent beat moves it one second forward first, so a heartbeat is always strictly later than
    * the claim it answers (the backend only trusts reports from after the claim).
    */
  @volatile private var clockNow: Instant = Instant.EPOCH

  private val pk               = PoolKey("acme", "db", "bi")
  private def spec(id: String) =
    NodeSpec(
      pk,
      id,
      Role.Dual,
      Map("pgHost" -> "h", "pgPassword" -> "pw"),
      Map.empty,
      kindWire = "memory"
    )

  /** A fake agent: heartbeats for `name`, and once assigned reports the state the test dictates. */
  private final class FakeAgent(
      store: InMemoryFleetServerStore,
      name: String,
      host: String = "10.0.0.1",
      memoryBytes: Option[Long] = Some(64L << 30),
      labels: Map[String, String] = Map.empty,
      protocol: Option[Int] = Some(
        ai.starlake.quack.ondemand.state.FleetServerStore.RequiredNodeProtocol
      )
  ):
    @volatile var reportAs: String = "running"
    // An agent older than the token digest reports none.
    @volatile var sendsTokenDigest: Boolean = true
    // Like the real agent: once unassigned, it keeps reporting `stopped` with the epoch and node
    // id of the assignment it last ran (never the server row's bumped epoch).
    @volatile private var lastRun: Option[FleetAssignment]   = None
    private def digestOf(a: FleetAssignment): Option[String] =
      Option.when(sendsTokenDigest)(FleetClaim.tokenSha256(a.token))
    def beat(): Unit =
      clockNow = clockNow.plusSeconds(1)
      val node = store.get(name).flatMap(_.assignment) match
        case Some(a) =>
          lastRun = Some(a)
          NodeReport(
            a.epoch,
            Some(a.nodeId),
            reportAs,
            Some(1L),
            if reportAs == "failed" then Some("boom") else None,
            Some(Instant.EPOCH),
            tokenSha256 = digestOf(a)
          )
        case None =>
          lastRun match
            case Some(a) =>
              NodeReport(
                a.epoch,
                Some(a.nodeId),
                "stopped",
                None,
                None,
                None,
                tokenSha256 = digestOf(a)
              )
            case None => NodeReport(0, None, "none", None, None, None)
      store.recordHeartbeat(
        Heartbeat(
          name,
          host,
          21900,
          Some("t"),
          Some("linux"),
          Some("1.5"),
          Some(8),
          memoryBytes,
          node,
          // The handler only auto-approves a known source; an unknown one would leave an
          // unbound approval that the next heartbeat refuses (approval_unbound).
          sourceAddr = Some(host),
          autoApprove = true,
          nodeProtocol = protocol,
          labels = Some(labels)
        )
      )

  /** Both the store's clock and the backend's deadline clock are the same movable instant. */
  private def fixture(
      cfg: FleetConfig = FleetConfig(joinToken = "j", startupTimeoutSec = 2, stopTimeoutSec = 1),
      nodeOwner: Option[Int] = None
  ) =
    clockNow = Instant.parse("2026-09-25T10:00:00Z")
    val store   = new InMemoryFleetServerStore(clock = () => clockNow, nodeOwner = nodeOwner)
    val backend =
      new FleetQuackBackend(
        store,
        cfg,
        clock = () => clockNow,
        pollInterval = 20.millis,
        nodeFiles = ai.starlake.quack.NodeFilesConfig()
      )
    (store, backend, (t: Instant) => clockNow = t, () => clockNow)

  /** Advances the shared clock one second every 50ms while it runs. */
  private val ticker: IO[Nothing] =
    (IO.sleep(50.millis) *> IO.delay { clockNow = clockNow.plusSeconds(1) }).foreverM

  /** Start `id` in a fiber, wait for its claim to land, then have `agent` beat exactly once. */
  private def startThenBeatOnce(
      store: InMemoryFleetServerStore,
      backend: FleetQuackBackend,
      agent: FakeAgent,
      server: String,
      id: String
  ): IO[ai.starlake.quack.model.RunningNode] =
    val claimed             = IO.blocking(store.get(server).flatMap(_.assignedNodeId).contains(id))
    def waitClaim: IO[Unit] =
      claimed.flatMap(c => if c then IO.unit else IO.sleep(10.millis) *> waitClaim)
    backend.start(spec(id)).start.flatMap { fib =>
      waitClaim *> IO.blocking(agent.beat()) *> fib.joinWithNever
    }

  /** Run `io` while a fake agent keeps beating every 30ms in the background. */
  private def withAgent[A](agent: FakeAgent)(io: IO[A]): A =
    val beats = IO.blocking(agent.beat()).flatMap(_ => IO.sleep(30.millis)).foreverM
    beats.background.use(_ => io).unsafeRunSync()

  "start" should "claim a free server, wait for running and return the server's address" in {
    val (store, backend, _, _) = fixture()
    val agent                  = new FakeAgent(store, "srv-1", host = "10.0.0.7"); agent.beat()
    val n                      = withAgent(agent)(backend.start(spec("quack-acme-db-bi-1")))
    (n.host, n.port, n.serverName, n.pid) shouldBe ("10.0.0.7", 21900, Some("srv-1"), None)
    store.get("srv-1").get.assignment.map(a => (a.nodeId, a.env("pgPassword"), a.port)) shouldBe
      Some(("quack-acme-db-bi-1", "pw", 21900))
    n.token should not be empty
  }

  it should "stamp the start time to the microsecond, so the node row round-trips it exactly" in {
    val (store, backend, setClock, _) = fixture()
    setClock(Instant.parse("2026-10-31T12:00:00.999999500Z"))
    val agent = new FakeAgent(store, "srv-1", host = "10.0.0.7"); agent.beat()
    val n     = withAgent(agent)(backend.start(spec("quack-acme-db-bi-1")))
    // The shared clock moves in whole seconds meanwhile: the sub-second part is the stamp's.
    n.startedAt.getNano shouldBe 999999000
  }

  it should "send the pool's cpu/memory as DuckDB SETs apart from the tenant's initSql" in {
    val (store, backend, _, _) = fixture()
    val small = new FakeAgent(store, "small", memoryBytes = Some(512L << 20)); small.beat()
    val big   = new FakeAgent(store, "big", memoryBytes = Some(64L << 30)); big.beat()
    val sized =
      spec("n1").copy(
        cpu = Some("2"),
        memory = Some("1Gi"),
        tenantDbInitSql = "SET threads = 8;",
        tenantPoolInitSql = "SET threads = 4;",
        tenantPoolInitTrusted = true
      )
    val n = withAgent(big)(backend.start(sized))
    n.serverName shouldBe Some("big")
    val a = store.get("big").get.assignment.get
    a.resourceSql shouldBe "SET threads = 2;\nSET memory_limit = '1024MiB';\n"
    (a.tenantDbInitSql, a.tenantDbInitTrusted) shouldBe ("SET threads = 8;", false)
    (a.tenantPoolInitSql, a.tenantPoolInitTrusted) shouldBe ("SET threads = 4;", true)
  }

  it should "hand servers the node-facing Postgres address of the managed metastore" in {
    clockNow = Instant.parse("2026-09-25T10:00:00Z")
    val store = new InMemoryFleetServerStore(clock = () => clockNow)
    val cfg   = FleetConfig(
      joinToken = "j",
      startupTimeoutSec = 2,
      stopTimeoutSec = 1,
      nodePgHost = "host.docker.internal",
      nodePgPort = "15432"
    )
    val backend = new FleetQuackBackend(
      store,
      cfg,
      clock = () => clockNow,
      pollInterval = 20.millis,
      defaultPgHost = "postgres",
      defaultPgPort = "5432",
      nodeFiles = ai.starlake.quack.NodeFilesConfig()
    )
    val agent   = new FakeAgent(store, "srv-1"); agent.beat()
    val managed =
      spec("n1").copy(metastore =
        Map("pgHost" -> "postgres", "pgPort" -> "5432", "pgPassword" -> "pw")
      )
    withAgent(agent)(backend.start(managed))
    store.get("srv-1").get.assignment.map(a => (a.env("pgHost"), a.env("pgPort"))) shouldBe
      Some(("host.docker.internal", "15432"))
  }

  // SEC-1: a tenant-db's metastore is tenant-admin input, and `qod fleet join` lays the
  // assignment's env over the spawn script's environment. Only TenantDb.NodeEnvKeys and the
  // metastore's own secrets (which the join process writes to files) travel; the SQL the manager
  // sets keeps its own fields.
  it should "hand servers only TenantDb.NodeEnvKeys and the metastore's own secrets" in {
    val (store, backend, _, _) = fixture()
    val agent                  = new FakeAgent(store, "srv-1"); agent.beat()
    val allowed                = Map(
      "pgHost"       -> "h",
      "pgPort"       -> "5432",
      "pgUser"       -> "u",
      "dbName"       -> "lake",
      "catalogAlias" -> "lake",
      "schemaName"   -> "main",
      "dataPath"     -> "s3://lake/acme",
      "encrypted"    -> "true"
    )
    val hostile = Map(
      "BASH_ENV"                 -> "/nonexistent/sec1-marker-bash-env",
      "PATH"                     -> "/nonexistent/sec1-marker-path",
      "QOD_NODE_BIN"             -> "/nonexistent/sec1-marker-node-bin",
      "lockdownSql"              -> "SELECT 'sec1-marker-lockdown';",
      "extraSetupSql"            -> "SELECT 'sec1-marker-extra';",
      "QOD_S3_SECRET_ACCESS_KEY" -> "sec1-marker-s3-secret",
      "QOD_NODE_TOKEN"           -> "sec1-marker-token",
      "sec1Unknown"              -> "sec1-marker-unknown"
    )
    val sec1        = spec("n1").copy(metastore = allowed ++ hostile + ("PgPassword" -> "pw"))
    val (_, logged) =
      LogCapture.logged(classOf[FleetQuackBackend].getName)(withAgent(agent)(backend.start(sec1)))
    // Each dropped key named once, at ERROR, never with its value.
    LogCapture.droppedKeyLines(logged) shouldBe
      hostile.keys.toList.sorted.map((Level.ERROR, pk.toString, _))
    withClue("a metastore marker in the backend's log: ")(
      logged.exists(_.getFormattedMessage.contains("sec1-marker")) shouldBe false
    )
    val a = store.get("srv-1").get.assignment.get
    a.env shouldBe allowed + ("PgPassword" -> "pw")
    // Nor does any other field of the assignment (its SQL, kind, identity) carry a hostile value.
    withClue("a metastore marker in the assignment: ")(
      a.productIterator.exists(_.toString.contains("sec1-marker")) shouldBe false
    )
  }

  it should "raise NoFreeServer with a reason" in {
    val (store, backend, _, _) = fixture()
    the[NoFreeServer] thrownBy backend.start(spec("n1")).unsafeRunSync() should have message
      "no fleet server for acme/db/bi/n1 (none_free)"
    val small = new FakeAgent(store, "small", memoryBytes = Some(512L << 20)); small.beat()
    (the[NoFreeServer] thrownBy backend
      .start(spec("n1").copy(memory = Some("8Gi")))
      .unsafeRunSync()).reason shouldBe "none_fits"
  }

  it should "explain the miss in NoFreeServer.detail" in {
    val (store, backend, _, _) = fixture()
    (the[NoFreeServer] thrownBy backend.start(spec("n1")).unsafeRunSync()).detail shouldBe
      Some("no server has joined the fleet: run qod fleet join on a server")
    val small = new FakeAgent(store, "small", memoryBytes = Some(512L << 20)); small.beat()
    (the[NoFreeServer] thrownBy backend
      .start(spec("n1").copy(memory = Some("8Gi")))
      .unsafeRunSync()).detail shouldBe
      Some(
        "needs 8.0 GiB; the largest free server (small) reports 0.5 GiB: add a server with " +
          "more memory or lower the pool's memory request"
      )
  }

  "supportsPlacement" should "be on: a cohort nodeSelector steers the claim" in {
    val (_, backend, _, _) = fixture()
    backend.supportsPlacement shouldBe true
  }

  "start (placement)" should "claim only a server that carries the cohort's nodeSelector" in {
    val (store, backend, _, _) = fixture()
    // The plain server joined first and has fewer labels: without the selector it would win.
    val plain = new FakeAgent(store, "plain"); plain.beat()
    val ssd   = new FakeAgent(store, "ssd", labels = Map("disktype" -> "ssd")); ssd.beat()
    val n     = withAgent(ssd)(
      backend.start(spec("n1").copy(placement = NodePlacement(Map("disktype" -> "ssd"))))
    )
    n.serverName shouldBe Some("ssd")
    store.get("plain").get.assignedNodeId shouldBe None
  }

  it should "raise NoFreeServer with none_match when no free server carries the selector" in {
    val (store, backend, _, _) = fixture()
    val plain = new FakeAgent(store, "plain", labels = Map("tier" -> "highmem")); plain.beat()
    // Bounded: a claim that ignored the selector would take `plain` and wait on a clock no
    // agent moves.
    val miss = the[NoFreeServer] thrownBy backend
      .start(spec("n1").copy(placement = NodePlacement(Map("disktype" -> "ssd"))))
      .timeout(10.seconds)
      .unsafeRunSync()
    miss.reason shouldBe "none_match"
    miss.detail shouldBe Some(
      "needs labels disktype=ssd; no free server has them (free: plain [tier=highmem]): run " +
        "qod fleet join --label disktype=ssd on a server, or restart a free one with that label"
    )
    store.get("plain").get.assignedNodeId shouldBe None
  }

  it should "raise NoFreeServer with none_upgraded when no free server runs this release" in {
    val (store, backend, _, _) = fixture()
    val old                    = new FakeAgent(store, "old", protocol = Some(1)); old.beat()
    val silent                 = new FakeAgent(store, "silent", protocol = None); silent.beat()
    val miss                   = the[NoFreeServer] thrownBy backend
      .start(spec("n1"))
      .timeout(10.seconds)
      .unsafeRunSync()
    miss.reason shouldBe "none_upgraded"
    val wanted = ai.starlake.quack.ondemand.state.FleetServerStore.RequiredNodeProtocol
    miss.detail shouldBe Some(
      s"no free server runs this release's qod fleet join (node protocol $wanted): old (qod t, " +
        "node protocol 1), silent (qod t, node protocol not reported): upgrade qod on a server " +
        "and restart its qod fleet join, or join a server that runs this release"
    )
    store.list().flatMap(_.assignedNodeId) shouldBe Nil
  }

  // Review Focus 5: a pool exported from Kubernetes with tolerations and no nodeSelector runs on
  // any fleet server, with one WARN per pool, never a refusal.
  it should "ignore tolerations, warning once per pool" in {
    val (store, backend, _, _) = fixture()
    val a1                     = new FakeAgent(store, "srv-1"); a1.beat()
    val a2                     = new FakeAgent(store, "srv-2"); a2.beat()
    val a3                     = new FakeAgent(store, "srv-3"); a3.beat()
    val tolerated              = NodePlacement(
      tolerations = List(
        NodeToleration("dedicated", "Equal", Some("db"), Some("NoSchedule")),
        NodeToleration("spot", "Exists")
      )
    )
    val other         = PoolKey("acme", "db", "etl")
    val (started, ev) = LogCapture.logged(classOf[FleetQuackBackend].getName) {
      List(
        withAgent(a1)(backend.start(spec("n1").copy(placement = tolerated))),
        withAgent(a2)(backend.start(spec("n2").copy(placement = tolerated))),
        withAgent(a3)(backend.start(spec("n3").copy(poolKey = other, placement = tolerated)))
      )
    }
    started.flatMap(_.serverName) shouldBe List("srv-1", "srv-2", "srv-3")
    ev.filter(_.getLevel == Level.WARN).map(_.getFormattedMessage) shouldBe List(
      s"$pk: ignoring 2 toleration(s) of a cohort placement: fleet servers have no taints, " +
        "only labels a nodeSelector can match",
      s"$other: ignoring 2 toleration(s) of a cohort placement: fleet servers have no taints, " +
        "only labels a nodeSelector can match"
    )
  }

  it should "release the claim and raise FleetStartTimeout when the agent never reports running" in {
    val (store, backend, setNow, now) = fixture()
    val agent = new FakeAgent(store, "srv-1"); agent.reportAs = "starting"; agent.beat()
    // The deadline clock must advance while the poll loop runs; tick it from a background fiber.
    val ticker = (IO.sleep(50.millis) *> IO.delay(setNow(now().plusSeconds(1)))).foreverM
    a[FleetStartTimeout] should be thrownBy ticker.background
      .use(_ => IO.delay(withAgent(agent)(backend.start(spec("n1")))))
      .unsafeRunSync()
    store.get("srv-1").get.assignedNodeId shouldBe None
  }

  it should "fail fast with the agent's error on a failed report" in {
    val (store, backend, _, _) = fixture()
    val agent = new FakeAgent(store, "srv-1"); agent.reportAs = "failed"; agent.beat()
    val e     = the[FleetNodeFailed] thrownBy withAgent(agent)(backend.start(spec("n1")))
    e.error shouldBe "boom"
    store.get("srv-1").get.assignedNodeId shouldBe None
  }

  it should "release a stale assignment of the same node id before claiming another server" in {
    val (store, backend, setNow, now) =
      fixture(FleetConfig(joinToken = "j", startupTimeoutSec = 2, reassignAfterSec = 60))
    val old = new FakeAgent(store, "old"); old.beat()
    withAgent(old)(backend.start(spec("n1"))).serverName shouldBe Some("old")
    setNow(now().plusSeconds(120)) // old is now Dead (silent 120s > 60s grace)
    val fresh = new FakeAgent(store, "fresh"); fresh.beat()
    withAgent(fresh)(backend.start(spec("n1"))).serverName shouldBe Some("fresh")
    store.get("old").get.assignedNodeId shouldBe None
  }

  it should "release a drained holder of the same node id before claiming another server" in {
    val (store, backend, _, _) = fixture()
    val a                      = new FakeAgent(store, "a"); a.beat()
    withAgent(a)(backend.start(spec("n1")))
    store.setUnschedulable("a", true)
    val b = new FakeAgent(store, "b"); b.beat()
    withAgent(b)(backend.start(spec("n1"))).serverName shouldBe Some("b")
    store.get("a").get.assignedNodeId shouldBe None
  }

  it should "re-claim a reachable stale holder of the same node id in place with a new epoch" in {
    // The two agents move the clock two seconds each round, so the fixture's two second deadline
    // could pass before the start read its server's report.
    val (store, backend, _, _) =
      fixture(FleetConfig(joinToken = "j", startupTimeoutSec = 600, stopTimeoutSec = 1))
    val a = new FakeAgent(store, "a"); a.beat()
    val b = new FakeAgent(store, "b"); b.beat()
    // A crash orphan: claimed and running on `a`, no node row, `a` reachable and schedulable.
    val first = withAgent(a)(backend.start(spec("n1")))
    first.serverName shouldBe Some("a")
    store.get("a").get.nodeState shouldBe "running"
    val epochBefore = store.get("a").get.assignmentEpoch
    val beats       = (IO.blocking { a.beat(); b.beat() } *> IO.sleep(30.millis)).foreverM
    val n           = beats.background.use(_ => backend.start(spec("n1"))).unsafeRunSync()
    store.list().count(_.assignedNodeId.contains("n1")) shouldBe 1
    // Released and re-claimed in one transaction: `a` is the oldest free reachable server again.
    n.serverName shouldBe Some("a")
    store.get("a").get.assignmentEpoch shouldBe epochBefore + 2
    n.token should not be first.token
    store.get("b").get.assignedNodeId shouldBe None
  }

  it should "leave the existing holder assigned when no server is free" in {
    val (store, backend, setNow, now) =
      fixture(FleetConfig(joinToken = "j", startupTimeoutSec = 2, reassignAfterSec = 60))
    val old = new FakeAgent(store, "old"); old.beat()
    withAgent(old)(backend.start(spec("n1"))).serverName shouldBe Some("old")
    val epochBefore = store.get("old").get.assignmentEpoch
    setNow(now().plusSeconds(120)) // old is now Dead (silent 120s > 60s grace), nothing else free
    val miss = the[NoFreeServer] thrownBy backend.start(spec("n1")).unsafeRunSync()
    (miss.reason, miss.heldBy) shouldBe ("none_free", Some("old"))
    // The dead holder keeps its assignment: if its server returns first it resumes its node.
    store.get("old").get.assignedNodeId shouldBe Some("n1")
    store.get("old").get.assignmentEpoch shouldBe epochBefore
    // A drained holder (a crash between drain's two statements left it assigned) is not reported
    // as a holder to keep for: the store rolls back, but heldBy is None, so the supervisor drops
    // the row and releases it instead of keeping the node on a drained server forever.
    val (store2, backend2, _, _) = fixture()
    val d                        = new FakeAgent(store2, "d"); d.beat()
    withAgent(d)(backend2.start(spec("n2")))
    store2.setUnschedulable("d", true)
    val drained = the[NoFreeServer] thrownBy backend2.start(spec("n2")).unsafeRunSync()
    (drained.reason, drained.heldBy) shouldBe ("none_free", None)
    store2.get("d").get.assignedNodeId shouldBe Some("n2")
  }

  it should "fail fast with FleetClaimLost when the claim is taken away while waiting" in {
    val (store, backend, _, _) =
      fixture(FleetConfig(joinToken = "j", startupTimeoutSec = 600, stopTimeoutSec = 1))
    val agent   = new FakeAgent(store, "srv-1"); agent.reportAs = "starting"; agent.beat()
    val claimed = IO.blocking(store.get("srv-1").flatMap(_.assignedNodeId).isDefined)
    def waitClaim: IO[Unit] =
      claimed.flatMap(c => if c then IO.unit else IO.sleep(10.millis) *> waitClaim)
    // A drain releases the assignment under the waiting start. Without the fast fail the wait
    // runs to the 600s deadline (18s of wall time at one beat per 30ms); 5s is the ceiling.
    val run = backend.start(spec("n1")).start.flatMap { fib =>
      waitClaim *> IO.blocking {
        store.setUnschedulable("srv-1", true); store.release("n1")
      } *> fib.joinWithNever
    }
    val e = the[FleetClaimLost] thrownBy withAgent(agent)(run.timeout(5.seconds))
    (e.server, e.nodeId) shouldBe ("srv-1", "n1")
    store.get("srv-1").get.assignedNodeId shouldBe None
  }

  "stop" should "release and return even when the server is unreachable" in {
    val (store, backend, setNow, now) = fixture()
    val agent                         = new FakeAgent(store, "srv-1"); agent.beat()
    withAgent(agent)(backend.start(spec("n1")))
    setNow(now().plusSeconds(3600))
    backend.stop(pk, "n1").unsafeRunSync()
    store.get("srv-1").get.assignedNodeId shouldBe None
  }

  it should "return as soon as the agent reports stopped" in {
    val (store, backend, _, now) =
      fixture(FleetConfig(joinToken = "j", startupTimeoutSec = 2, stopTimeoutSec = 600))
    val agent = new FakeAgent(store, "srv-1"); agent.beat()
    withAgent(agent)(backend.start(spec("n1")))
    val before = now()
    val wall0  = System.nanoTime()
    // The agent beats every 30ms (one simulated second each): running the 600s deadline out
    // would take 18s of wall time and 600 simulated seconds.
    withAgent(agent)(backend.stop(pk, "n1"))
    val wallMs = (System.nanoTime() - wall0) / 1000000
    java.time.Duration.between(before, now()).getSeconds should be < 10L
    wallMs should be < 3000L
    store.get("srv-1").get.nodeState shouldBe "stopped"
    store.get("srv-1").get.assignedNodeId shouldBe None
  }

  "a server on another node protocol" should "run none of this manager's nodes, nor one reporting none" in {
    def afterReporting(owner: Option[Int], protocol: Option[Int]) =
      val (store, backend, _, _) = fixture(nodeOwner = owner)
      val a                      = new FakeAgent(store, "a"); a.beat()
      withAgent(a)(backend.start(spec("quack-acme-db-bi-1")))
      new FakeAgent(store, "a", protocol = protocol).beat()
      (backend.isAlive("quack-acme-db-bi-1"), backend.liveNodeIds(pk).unsafeRunSync())

    val ours   = Some(ai.starlake.quack.ondemand.state.FleetServerStore.RequiredNodeProtocol)
    val runs   = (true, Some(Set("quack-acme-db-bi-1")))
    val notOur = (false, Some(Set.empty[String]))
    afterReporting(ours, ours) shouldBe runs
    afterReporting(ours, Some(16)) shouldBe notOur
    afterReporting(ours, None) shouldBe notOur
    // A store with no node protocol has nothing to tell apart.
    afterReporting(None, None) shouldBe runs
  }

  it should "keep its claim, whatever it reports, and be listed for a pool delete only" in {
    val ours = ai.starlake.quack.ondemand.state.FleetServerStore.RequiredNodeProtocol
    val (store, backend, _, _) =
      fixture(FleetConfig(joinToken = "j", startupTimeoutSec = 30), nodeOwner = Some(ours))
    backend.nodeRowExists = _ => false
    def heldAfterDiscovery(server: String, protocol: Int): Option[String] =
      val agent = new FakeAgent(store, server, protocol = Some(protocol)); agent.beat()
      // A maintenance node of the server's release: it never has a row.
      store.forceAssignment(
        server,
        FleetAssignment(
          epoch = 1,
          nodeId = s"job-$server",
          poolKey = pk,
          port = 21900,
          token = "t",
          kind = "memory",
          env = Map.empty,
          objectStoreSql = "",
          extraSetupSql = "",
          nodeProtocol = Some(protocol)
        )
      )
      store.backdateClaim(server, 60)
      backend.discoverExisting().unsafeRunSync()
      store.get(server).flatMap(_.assignedNodeId)
    heldAfterDiscovery("a", ours) shouldBe None
    heldAfterDiscovery("b", ours + 1) shouldBe Some("job-b")
    backend.liveNodeIds(pk).unsafeRunSync() shouldBe Some(Set.empty)
    backend.liveNodeIdsOfAllReleases(pk).unsafeRunSync() shouldBe Some(Set("job-b"))
  }

  it should "report when the fleet calls a server dead" in {
    val (_, backend, _, _) = fixture(
      FleetConfig(joinToken = "j", heartbeatTimeoutSec = 40, reassignAfterSec = 90)
    )
    backend.serverDeadAfterSec shouldBe Some(90)
    val (_, never, _, _) = fixture(FleetConfig(joinToken = "j", reassignAfterSec = -1))
    never.serverDeadAfterSec shouldBe None
  }

  "liveNodeIds" should "include nodes on reachable and grace-window servers, exclude dead ones, filter on the pool key" in {
    val (store, backend, setNow, now) =
      fixture(FleetConfig(joinToken = "j", startupTimeoutSec = 2, reassignAfterSec = 60))
    val a = new FakeAgent(store, "a"); a.beat()
    withAgent(a)(backend.start(spec("quack-acme-db-bi-1")))
    val b = new FakeAgent(store, "b"); b.beat()
    withAgent(b)(backend.start(spec("quack-acme-db-bi-2")))
    setNow(now().plusSeconds(45)); a.beat() // b silent 45s: unreachable, inside grace
    backend.liveNodeIds(pk).unsafeRunSync() shouldBe Some(
      Set("quack-acme-db-bi-1", "quack-acme-db-bi-2")
    )
    setNow(now().plusSeconds(30)); a.beat() // b silent 75s: dead
    backend.liveNodeIds(pk).unsafeRunSync() shouldBe Some(Set("quack-acme-db-bi-1"))
    backend.liveNodeIds(PoolKey("acme", "db", "bi-x")).unsafeRunSync() shouldBe Some(Set.empty)
  }

  "releaseAbandonedClaims" should "free the only server from an earlier release's running claim" in {
    clockNow = Instant.EPOCH
    val mine    = FleetServerStore.RequiredNodeProtocol
    val store   = new InMemoryFleetServerStore(() => clockNow, Some(mine))
    val backend = new FleetQuackBackend(
      store,
      FleetConfig(joinToken = "j", startupTimeoutSec = 30),
      clock = () => clockNow,
      nodeFiles = ai.starlake.quack.NodeFilesConfig()
    )
    val agent                                      = new FakeAgent(store, "a")
    def claimedBy(nodeProtocol: Option[Int]): Unit =
      agent.beat()
      store.forceAssignment(
        "a",
        FleetAssignment(
          epoch = 1,
          nodeId = "quack-acme-db-bi-1",
          poolKey = pk,
          port = 21900,
          token = "old",
          kind = "memory",
          env = Map.empty,
          objectStoreSql = "",
          extraSetupSql = "",
          nodeProtocol = nodeProtocol
        )
      )
      agent.beat()
    def held: Option[String] = store.get("a").flatMap(_.assignedNodeId)
    backend.nodeRowExists = _ => false
    claimedBy(None)
    backend.releaseAbandonedClaims().unsafeRunSync()
    held shouldBe defined // younger than the startup timeout
    store.backdateClaim("a", 60)
    backend.nodeRowExists = _ => true
    backend.releaseAbandonedClaims().unsafeRunSync()
    held shouldBe defined
    backend.nodeRowExists = _ => false
    backend.releaseAbandonedClaims().unsafeRunSync()
    held shouldBe None
    withAgent(agent)(backend.start(spec("quack-acme-db-bi-p17-1"))).serverName shouldBe Some("a")

    claimedBy(Some(mine))
    store.backdateClaim("a", 60)
    backend.releaseAbandonedClaims().unsafeRunSync()
    held shouldBe defined
  }

  "discoverExisting" should "release claims older than the startup timeout that never reached running and have no node row" in {
    val (store, backend, setNow, now) = fixture()
    val agent = new FakeAgent(store, "srv-1"); agent.reportAs = "starting"; agent.beat()
    store.claim(
      FleetAssignment(0, "orphan", pk, 21900, "t", "memory", Map.empty, "", "", ""),
      30,
      None
    )
    setNow(now().plusSeconds(10)); agent.beat()
    // Until Main wires nodeRowExists, every claim counts as backed by a node row: release nothing.
    backend.discoverExisting().unsafeRunSync() shouldBe Nil
    store.get("srv-1").get.assignedNodeId shouldBe Some("orphan")
    backend.nodeRowExists = _ => false
    backend.discoverExisting().unsafeRunSync() shouldBe Nil
    store.get("srv-1").get.assignedNodeId shouldBe None
  }

  it should "leave a claim that another manager made after the rows were read" in {
    val (inner, _, setNow, now) = fixture()
    val agent  = new FakeAgent(inner, "srv-1"); agent.reportAs = "starting"; agent.beat()
    val orphan = FleetAssignment(0, "orphan", pk, 21900, "t", "memory", Map.empty, "", "", "")
    inner.claim(orphan, 30, None)
    setNow(now().plusSeconds(10)); agent.beat()
    // The scan reads the rows; another manager then claims the node again before the release.
    final class ReclaimedAfterScan(underlying: InMemoryFleetServerStore) extends FleetServerStore:
      export underlying.{list as _, *}
      def list(): List[FleetServerRow] =
        val observed = underlying.list()
        underlying.claimReplacing(orphan.copy(token = "t2"), 30, None)
        observed
    val backend = new FleetQuackBackend(
      new ReclaimedAfterScan(inner),
      FleetConfig(joinToken = "j", startupTimeoutSec = 2, stopTimeoutSec = 1),
      clock = () => clockNow,
      pollInterval = 20.millis,
      nodeFiles = ai.starlake.quack.NodeFilesConfig()
    )
    backend.nodeRowExists = _ => false
    backend.discoverExisting().unsafeRunSync() shouldBe Nil
    inner.byNodeId("orphan").flatMap(_.assignment).map(_.token) shouldBe Some("t2")
  }

  it should "leave an expired claim whose node reports running after the rows were read" in {
    val (inner, _, setNow, now) = fixture()
    val agent = new FakeAgent(inner, "srv-1"); agent.reportAs = "starting"; agent.beat()
    // A maintenance node: no node row, by design.
    val maint = FleetAssignment(
      0,
      "quack-acme-db-bi__maint-1",
      pk,
      21900,
      "t",
      "memory",
      Map.empty,
      "",
      "",
      ""
    )
    inner.claim(maint, 30, None)
    setNow(now().plusSeconds(10)); agent.beat()
    final class RunningAfterScan(underlying: InMemoryFleetServerStore) extends FleetServerStore:
      export underlying.{list as _, *}
      def list(): List[FleetServerRow] =
        val observed = underlying.list()
        agent.reportAs = "running"; agent.beat()
        observed
    val backend = new FleetQuackBackend(
      new RunningAfterScan(inner),
      FleetConfig(joinToken = "j", startupTimeoutSec = 2, stopTimeoutSec = 1),
      clock = () => clockNow,
      pollInterval = 20.millis,
      nodeFiles = ai.starlake.quack.NodeFilesConfig()
    )
    backend.nodeRowExists = _ => false
    backend.discoverExisting().unsafeRunSync() shouldBe Nil
    inner.get("srv-1").get.assignedNodeId shouldBe Some("quack-acme-db-bi__maint-1")
  }

  it should "leave an expired claim whose node row is written after the rows were read" in {
    val (inner, _, setNow, now) = fixture()
    val agent = new FakeAgent(inner, "srv-1"); agent.reportAs = "starting"; agent.beat()
    inner.claim(
      FleetAssignment(0, "n1", pk, 21900, "t", "memory", Map.empty, "", "", ""),
      30,
      None
    )
    setNow(now().plusSeconds(10)); agent.beat()
    // The scan has judged the claim an orphan; the start then returns, its supervisor writes the
    // node row, and the node fails and starts its retry before the release.
    final class TrackedBeforeRelease(underlying: InMemoryFleetServerStore) extends FleetServerStore:
      export underlying.{releaseOrphanClaim as _, *}
      def releaseOrphanClaim(
          claim: FleetClaim,
          olderThanSec: Long,
          deadAfterSec: Option[Long]
      ): Boolean =
        underlying.readNodeRowsFrom(_ == claim.nodeId)
        agent.reportAs = "failed"; agent.beat()
        underlying.releaseOrphanClaim(claim, olderThanSec, deadAfterSec)
    val backend = new FleetQuackBackend(
      new TrackedBeforeRelease(inner),
      FleetConfig(joinToken = "j", startupTimeoutSec = 2, stopTimeoutSec = 1),
      clock = () => clockNow,
      pollInterval = 20.millis,
      nodeFiles = ai.starlake.quack.NodeFilesConfig()
    )
    backend.nodeRowExists = _ => false
    backend.discoverExisting().unsafeRunSync() shouldBe Nil
    inner.get("srv-1").get.assignedNodeId shouldBe Some("n1")
  }

  it should "measure claim age on the store clock, not on a manager clock running ahead" in {
    val (store, _, setNow, now) = fixture()
    val agent = new FakeAgent(store, "srv-1"); agent.reportAs = "starting"; agent.beat()
    store.claim(
      FleetAssignment(0, "fresh", pk, 21900, "t", "memory", Map.empty, "", "", ""),
      30,
      None
    )
    // The server reports on the claim at once (`starting`, the claim's digest): from here only the
    // claim's age decides. The beat moves the store clock one second.
    agent.beat()
    // A newly promoted manager whose JVM clock runs an hour ahead of the database: the claim is
    // two seconds old on the store clock, not past the 2 s startup timeout, so another replica may
    // still be starting it.
    val ahead = new FleetQuackBackend(
      store,
      FleetConfig(joinToken = "j", startupTimeoutSec = 2, stopTimeoutSec = 1),
      clock = () => now().plusSeconds(3600),
      pollInterval = 20.millis,
      nodeFiles = ai.starlake.quack.NodeFilesConfig()
    )
    ahead.nodeRowExists = _ => false
    setNow(now().plusSeconds(1))
    ahead.discoverExisting().unsafeRunSync() shouldBe Nil
    store.get("srv-1").get.assignedNodeId shouldBe Some("fresh")
    // Past the startup timeout on the store clock it is an orphan, whatever the JVM clock says.
    setNow(now().plusSeconds(10))
    ahead.discoverExisting().unsafeRunSync() shouldBe Nil
    store.get("srv-1").get.assignedNodeId shouldBe None
  }

  it should "leave a running claim with no node row alone" in {
    val (store, backend, setNow, now) = fixture()
    val agent                         = new FakeAgent(store, "srv-1"); agent.beat()
    // An ephemeral maintenance/merge node: claimed and running, never given a node row.
    withAgent(agent)(backend.start(spec("quack-acme-db-bi__maint-1")))
    setNow(now().plusSeconds(3600)); agent.beat() // far past the startup timeout, still reachable
    backend.nodeRowExists = _ => false
    backend.discoverExisting().unsafeRunSync() shouldBe Nil
    store.get("srv-1").get.assignedNodeId shouldBe Some("quack-acme-db-bi__maint-1")
  }

  it should "release a running claim with no node row once its server is dead" in {
    val (store, backend, setNow, now) = fixture()
    val agent                         = new FakeAgent(store, "srv-1"); agent.beat()
    withAgent(agent)(backend.start(spec("quack-acme-db-bi__maint-1")))
    // Silent past reassignAfterSec (600 s by default): the fleet calls the server dead, and its
    // last report, `running`, no longer keeps a claim nothing else would release.
    setNow(now().plusSeconds(700))
    backend.nodeRowExists = _ => false
    backend.discoverExisting().unsafeRunSync() shouldBe Nil
    store.get("srv-1").get.assignedNodeId shouldBe None
  }

  "start (stale reports)" should "not confirm on a report of the claim it replaced in place" in {
    val (inner, _, _, _) = fixture()
    val agent            = new FakeAgent(inner, "srv-1"); agent.beat()
    inner.claim(
      FleetAssignment(0, "n1", pk, 21900, "t-old", "memory", Map.empty, "", "", ""),
      30,
      None
    )
    agent.beat()
    // The replacement's transaction takes its now() first; the old node's heartbeat then reads the
    // row before the replacement commits and is stamped later than the new claim.
    final class OldReportStampedLater(underlying: InMemoryFleetServerStore)
        extends FleetServerStore:
      export underlying.{claimReplacing as _, get as _, *}
      @volatile private var claimed = false
      def claimReplacing(
          assignment: FleetAssignment,
          reachableWithinSec: Int,
          requiredMemoryBytes: Option[Long],
          selector: Map[String, String]
      ): Either[ClaimMiss, FleetServerRow] =
        val began = clockNow
        agent.beat()
        val reportedAt = clockNow
        clockNow = began
        val result =
          underlying.claimReplacing(assignment, reachableWithinSec, requiredMemoryBytes, selector)
        clockNow = reportedAt
        claimed = true
        result
      // After one poll, the start's deadline passes.
      def get(name: String): Option[FleetServerRow] =
        val row = underlying.get(name)
        if claimed then clockNow = clockNow.plusSeconds(60)
        row
    val backend = new FleetQuackBackend(
      new OldReportStampedLater(inner),
      FleetConfig(joinToken = "j", startupTimeoutSec = 2, stopTimeoutSec = 1),
      clock = () => clockNow,
      pollInterval = 20.millis,
      nodeFiles = ai.starlake.quack.NodeFilesConfig()
    )
    a[FleetStartTimeout] should be thrownBy backend.start(spec("n1")).unsafeRunSync()
  }

  it should "confirm on the claim's own report from an agent that sends no token digest" in {
    val (store, backend, _, _) = fixture()
    val agent                  = new FakeAgent(store, "srv-1"); agent.sendsTokenDigest = false
    agent.beat()
    withAgent(agent)(backend.start(spec("n1"))).serverName shouldBe Some("srv-1")
  }

  "start (stale reports)" should "ignore a failed state left by the previous assignment" in {
    val (store, backend, _, _) = fixture()
    val agent                  = new FakeAgent(store, "srv-1"); agent.reportAs = "failed"
    agent.beat()
    a[FleetNodeFailed] should be thrownBy
      startThenBeatOnce(store, backend, agent, "srv-1", "n1").unsafeRunSync()
    // Precondition: the server row still carries the old failure, and nobody beats again.
    store.get("srv-1").get.nodeState shouldBe "failed"
    a[FleetStartTimeout] should be thrownBy
      ticker.background.use(_ => backend.start(spec("n2"))).unsafeRunSync()
    store.get("srv-1").get.assignedNodeId shouldBe None
  }

  it should "not return on a running state left by the previous assignment" in {
    val (store, backend, _, _) = fixture()
    val agent                  = new FakeAgent(store, "srv-1"); agent.beat()
    startThenBeatOnce(store, backend, agent, "srv-1", "n1").unsafeRunSync()
    // stop runs out its deadline: no agent confirms, the state stays "running".
    ticker.background.use(_ => backend.stop(pk, "n1")).unsafeRunSync()
    store.get("srv-1").get.nodeState shouldBe "running"
    val result = (for
      done  <- Ref.of[IO, Option[String]](None)
      fib   <- backend.start(spec("n2")).flatTap(n => done.set(n.serverName)).start
      _     <- IO.sleep(300.millis)
      early <- done.get
      _     <- IO.blocking(store.get("srv-1").get.assignedNodeId shouldBe Some("n2"))
      _     <- IO.blocking(agent.beat())
      n     <- fib.joinWithNever
    yield (early, n.serverName)).unsafeRunSync()
    result shouldBe (None, Some("srv-1"))
  }

  "start (claim safety)" should "release the claim when the poll fails after the claim" in {
    val (inner, _, _, _) = fixture()
    final class ThrowingGet(underlying: InMemoryFleetServerStore) extends FleetServerStore:
      export underlying.{get as _, *}
      def get(name: String): Option[FleetServerRow] = throw new RuntimeException("pg down")
    val backend = new FleetQuackBackend(
      new ThrowingGet(inner),
      FleetConfig(joinToken = "j", startupTimeoutSec = 2, stopTimeoutSec = 1),
      clock = () => clockNow,
      pollInterval = 20.millis,
      nodeFiles = ai.starlake.quack.NodeFilesConfig()
    )
    new FakeAgent(inner, "srv-1").beat()
    (the[RuntimeException] thrownBy backend.start(spec("n1")).unsafeRunSync()).getMessage shouldBe
      "pg down"
    inner.get("srv-1").get.assignedNodeId shouldBe None
  }

  it should "fail as a lost claim when another claim replaces it on the same server" in {
    val (inner, _, _, _) = fixture()
    val agent            = new FakeAgent(inner, "srv-1"); agent.reportAs = "starting"; agent.beat()
    val replacement      =
      FleetAssignment(0, "n1", pk, 21900, "t2", "memory", Map.empty, "", "", "")
    // On the start's first poll, another manager re-claims the node in place and that node runs.
    final class ReplacedInPlace(underlying: InMemoryFleetServerStore) extends FleetServerStore:
      export underlying.{get as _, *}
      @volatile private var replaced                = false
      def get(name: String): Option[FleetServerRow] =
        if !replaced then
          replaced = true
          underlying.claimReplacing(replacement, 30, None)
          agent.reportAs = "running"; agent.beat()
        underlying.get(name)
    val backend = new FleetQuackBackend(
      new ReplacedInPlace(inner),
      FleetConfig(joinToken = "j", startupTimeoutSec = 2, stopTimeoutSec = 1),
      clock = () => clockNow,
      pollInterval = 20.millis,
      nodeFiles = ai.starlake.quack.NodeFilesConfig()
    )
    // The clock moves on its own: a start that missed the replacement would wait out its 2 s
    // deadline and fail with FleetStartTimeout, not hang.
    a[FleetClaimLost] should be thrownBy
      ticker.background.use(_ => backend.start(spec("n1"))).unsafeRunSync()
    inner.get("srv-1").flatMap(_.assignment).map(_.token) shouldBe Some("t2")
  }

  it should "leave a claim that another manager made while the failed start was waiting" in {
    val (inner, _, _, _) = fixture()
    new FakeAgent(inner, "srv-1").beat()
    // The start's poll fails after another manager re-claimed the node.
    final class ReclaimedThenFails(underlying: InMemoryFleetServerStore) extends FleetServerStore:
      export underlying.{get as _, *}
      def get(name: String): Option[FleetServerRow] =
        underlying.claimReplacing(
          FleetAssignment(0, "n1", pk, 21900, "t2", "memory", Map.empty, "", "", ""),
          30,
          None
        )
        throw new RuntimeException("pg down")
    val backend = new FleetQuackBackend(
      new ReclaimedThenFails(inner),
      FleetConfig(joinToken = "j", startupTimeoutSec = 2, stopTimeoutSec = 1),
      clock = () => clockNow,
      pollInterval = 20.millis,
      nodeFiles = ai.starlake.quack.NodeFilesConfig()
    )
    (the[RuntimeException] thrownBy backend.start(spec("n1")).unsafeRunSync()).getMessage shouldBe
      "pg down"
    inner.byNodeId("n1").flatMap(_.assignment).map(_.token) shouldBe Some("t2")
  }

  it should "release the claim when the start is cancelled" in {
    val (store, backend, _, _) =
      fixture(FleetConfig(joinToken = "j", startupTimeoutSec = 600, stopTimeoutSec = 1))
    val agent = new FakeAgent(store, "srv-1"); agent.reportAs = "starting"; agent.beat()
    a[TimeoutException] should be thrownBy
      withAgent(agent)(backend.start(spec("n1")).timeout(200.millis))
    store.get("srv-1").get.assignedNodeId shouldBe None
  }

  "stop" should "never fail, even when the store does" in {
    val (inner, _, _, _) = fixture()
    final class ThrowingRelease(underlying: InMemoryFleetServerStore) extends FleetServerStore:
      export underlying.{release as _, *}
      def release(nodeId: String): Option[String] = throw new RuntimeException("pg down")
    val backend = new FleetQuackBackend(
      new ThrowingRelease(inner),
      FleetConfig(joinToken = "j"),
      nodeFiles = ai.starlake.quack.NodeFilesConfig()
    )
    noException should be thrownBy backend.stop(pk, "n1").unsafeRunSync()
  }
