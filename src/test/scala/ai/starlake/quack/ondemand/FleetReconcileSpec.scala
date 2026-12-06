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
import ai.starlake.quack.ondemand.auth.SessionScope
import ai.starlake.quack.ondemand.runtime.{NoFreeServer, QuackBackend}
import ai.starlake.quack.ondemand.state.InMemoryControlPlaneStore
import cats.effect.IO
import cats.effect.unsafe.implicits.global
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.time.Instant
import scala.collection.concurrent.TrieMap

class FleetReconcileSpec extends AnyFlatSpec with Matchers:

  /** Fleet-like double: a finite count of free servers; `start` raises NoFreeServer when none is
    * left. Nodes are pid-less, so liveness comes from `liveNodeIds` as for the fleet backend.
    */
  private final class FleetLikeBackend extends QuackBackend:
    def allowsLocalFiles = true

    val nodes                      = TrieMap.empty[String, RunningNode]
    @volatile var freeServers: Int = 0
    // The explanation a miss carries (NoFreeServer.detail).
    @volatile var missDetail: Option[String] = None
    // When set, `start` raises this instead of claiming (a non-NoFreeServer failure).
    @volatile var failWith: Option[Throwable] = None
    // Node ids whose start raises a non-NoFreeServer failure, free server or not.
    @volatile var failIds: Set[String]         = Set.empty
    val liveIds                                = scala.collection.mutable.Set.empty[String]
    def start(spec: NodeSpec): IO[RunningNode] = IO.defer {
      if failWith.isDefined then IO.raiseError(failWith.get)
      else if failIds(spec.nodeId) then IO.raiseError(new RuntimeException(s"boom ${spec.nodeId}"))
      else if freeServers <= 0 then
        // A node id this double started is still held by its (possibly dead) server.
        IO.raiseError(
          NoFreeServer(
            spec.poolKey,
            spec.nodeId,
            "none_free",
            nodes.get(spec.nodeId).flatMap(_.serverName),
            missDetail
          )
        )
      else
        freeServers -= 1
        val n = RunningNode(
          spec.nodeId,
          spec.poolKey,
          spec.role,
          "10.0.0." + nodes.size,
          21900,
          "tok",
          None,
          None,
          Instant.EPOCH,
          maxConcurrent = spec.maxConcurrent,
          serverName = Some("srv-" + nodes.size)
        )
        nodes.put(spec.nodeId, n); liveIds += spec.nodeId; IO.pure(n)
    }
    def stop(key: PoolKey, id: String): IO[Unit] =
      IO { nodes.remove(id); liveIds -= id; freeServers += 1 }
    def isAlive(id: String): Boolean                                = nodes.contains(id)
    def discoverExisting(): IO[List[RunningNode]]                   = IO.pure(Nil)
    def cleanup(): IO[Unit]                                         = IO.unit
    override def liveNodeIds(key: PoolKey): IO[Option[Set[String]]] = IO.pure(Some(liveIds.toSet))

  /** Tenant `acme` + in-memory tenant-db `db` (slug `acme_db`), pool `bi`. */
  private def fixture(): (FleetLikeBackend, PoolSupervisor, InMemoryControlPlaneStore, PoolKey) =
    val b   = new FleetLikeBackend
    val st  = new InMemoryControlPlaneStore()
    val sup = new PoolSupervisor(b, new NodeLoadTracker, st)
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
    (b, sup, st, PoolKey("acme", "acme_db", "bi"))

  private def id(n: Int) = s"quack--acme--acme-db--bi--$n"

  private def storedIds(sup: PoolSupervisor, st: InMemoryControlPlaneStore, key: PoolKey) =
    st.listNodes(sup.poolId(key).get).map(_.nodeId).sorted

  "createPool" should "accept a size the fleet cannot satisfy and leave the rest pending" in {
    val (b, sup, st, key) = fixture(); b.freeServers = 1
    sup.createPool(key, RoleDistribution(0, 0, 3)).unsafeRunSync()
    sup.get(key).get.nodes.map(_.nodeId) shouldBe List(id(1))
    storedIds(sup, st, key) shouldBe List(id(1))
    sup.pendingCount(key) shouldBe 2
    sup.pendingReason(key) shouldBe Some("none_free")
  }

  "pendingDetail" should "carry the backend's explanation of the last miss, and clear with it" in {
    val (b, sup, _, key) = fixture(); b.freeServers = 0
    b.missDetail = Some("1 server: 1 drained (a): qod fleet undrain a, or join another server")
    sup.createPool(key, RoleDistribution(0, 0, 1)).unsafeRunSync()
    sup.pendingDetail(key) shouldBe b.missDetail
    b.freeServers = 1
    sup.reconcile().unsafeRunSync()
    sup.pendingDetail(key) shouldBe None
  }

  "spawnAll" should "record a batch's miss even when a later slot fails and rolls it back" in {
    val (b, sup, _, key) = fixture(); b.freeServers = 1
    b.missDetail = Some("first")
    sup.createPool(key, RoleDistribution(0, 0, 3)).unsafeRunSync()
    sup.pendingDetail(key) shouldBe Some("first")
    // The next fill: -2 misses (nothing free), then -3 fails otherwise, which fails the batch.
    // The miss before it still lands, as the per-slot write it replaced did.
    b.missDetail = Some("second")
    b.failIds = Set(id(3))
    sup.reconcile().attempt.unsafeRunSync()
    sup.pendingCount(key) shouldBe 2
    sup.pendingDetail(key) shouldBe Some("second")
  }

  "reconcile" should "fill pending slots as servers join" in {
    val (b, sup, st, key) = fixture(); b.freeServers = 1
    sup.createPool(key, RoleDistribution(0, 0, 3)).unsafeRunSync()
    b.freeServers = 5
    sup.reconcile().unsafeRunSync()
    sup.get(key).get.nodes.map(_.nodeId).sorted shouldBe List(id(1), id(2), id(3))
    storedIds(sup, st, key) shouldBe List(id(1), id(2), id(3))
    sup.pendingCount(key) shouldBe 0
    sup.pendingReason(key) shouldBe None
  }

  it should "keep a dead node's row when nothing is free and move it once a server is free" in {
    val (b, sup, st, key) = fixture(); b.freeServers = 1
    sup.createPool(key, RoleDistribution(0, 0, 1)).unsafeRunSync()
    val before = sup.get(key).get.nodes.head
    b.liveIds.clear() // server went dead past the grace
    sup.reconcile().unsafeRunSync()
    // Owner policy: with no free server the dead holder keeps its row (and its assignment).
    sup.get(key).get.nodes shouldBe List(before)
    storedIds(sup, st, key) shouldBe List(id(1))
    sup.pendingCount(key) shouldBe 0 // a node on an unreachable server, not a missing slot
    sup.pendingReason(key) shouldBe Some("none_free")
    b.freeServers = 1
    sup.reconcile().unsafeRunSync()
    sup.get(key).get.nodes.map(_.nodeId) shouldBe List(id(1))
    sup.get(key).get.nodes.head should not be theSameInstanceAs(before)
    storedIds(sup, st, key) shouldBe List(id(1))
    sup.pendingCount(key) shouldBe 0
    sup.pendingReason(key) shouldBe None
  }

  it should "leave a local-style pool at target untouched" in {
    val (b, sup, _, key) = fixture(); b.freeServers = 2
    sup.createPool(key, RoleDistribution(0, 0, 2)).unsafeRunSync()
    val before = sup.get(key).get.nodes
    sup.reconcile().unsafeRunSync()
    sup.get(key).get.nodes shouldBe before
    sup.pendingCount(key) shouldBe 0
    sup.pendingReason(key) shouldBe None
  }

  "stopPool" should "zero the distribution of an all-pending pool so reconcile spawns nothing" in {
    val (b, sup, st, key) = fixture(); b.freeServers = 0
    sup.createPool(key, RoleDistribution(0, 0, 3)).unsafeRunSync()
    sup.get(key).get.nodes shouldBe Nil
    sup.pendingCount(key) shouldBe 3
    sup.stopPool(key, force = true).unsafeRunSync()
    sup.get(key).get.distribution.total shouldBe 0
    sup.poolEntity(sup.poolId(key).get).get.distribution.total shouldBe 0
    sup.pendingCount(key) shouldBe 0
    b.freeServers = 5
    sup.reconcile().unsafeRunSync()
    sup.get(key).get.nodes shouldBe Nil
    storedIds(sup, st, key) shouldBe Nil
  }

  "scale" should "persist a scale-down that moves no node when slots are pending" in {
    val (b, sup, _, key) = fixture(); b.freeServers = 1
    sup.createPool(key, RoleDistribution(0, 0, 3)).unsafeRunSync()
    sup.pendingCount(key) shouldBe 2
    sup.scale(key, 1, RoleDistribution(0, 0, 1), force = true).unsafeRunSync()
    sup.get(key).get.distribution shouldBe RoleDistribution(0, 0, 1)
    val row = sup.poolEntity(sup.poolId(key).get).get
    row.distribution shouldBe RoleDistribution(0, 0, 1)
    row.size shouldBe 1
    sup.pendingCount(key) shouldBe 0
    sup.pendingReason(key) shouldBe None
    b.freeServers = 5
    sup.reconcile().unsafeRunSync()
    sup.get(key).get.nodes.map(_.nodeId) shouldBe List(id(1))
  }

  it should "keep a dead node's id when scaling up and number new nodes above it" in {
    val (b, sup, st, key) = fixture(); b.freeServers = 3
    sup.createPool(key, RoleDistribution(0, 0, 3)).unsafeRunSync()
    b.liveIds -= id(2) // -2's server died; no server is free to respawn it
    sup.reconcile().unsafeRunSync()
    sup.get(key).get.nodes.map(_.nodeId) shouldBe List(id(1), id(2), id(3))
    b.freeServers = 2
    sup.scale(key, 4, RoleDistribution(0, 0, 4), force = true).unsafeRunSync()
    val ids = sup.get(key).get.nodes.map(_.nodeId)
    ids.sorted shouldBe List(id(1), id(2), id(3), id(4))
    ids.distinct.size shouldBe ids.size
    storedIds(sup, st, key) shouldBe List(id(1), id(2), id(3), id(4))
  }

  it should "remove the node with the highest slot index on a scale-down, not the last id as text" in {
    val (b, sup, st, key) = fixture(); b.freeServers = 10
    sup.createPool(key, RoleDistribution(0, 0, 10)).unsafeRunSync()
    storedIds(sup, st, key) should have size 10
    sup.scale(key, 9, RoleDistribution(0, 0, 9), force = true).unsafeRunSync()
    // As text, `--10` sorts before `--9`: -10 is the one to go.
    b.nodes.keySet should not contain id(10)
    storedIds(sup, st, key) shouldBe (1 to 9).map(id).toList.sorted
    sup.get(key).get.nodes.map(_.nodeId).sorted shouldBe (1 to 9).map(id).toList.sorted
  }

  "pendingCount" should "be 0 for a suspended pool" in {
    val (b, sup, _, key) = fixture(); b.freeServers = 2
    sup.createPool(key, RoleDistribution(0, 0, 2)).unsafeRunSync()
    sup.suspendPool(key, "rest").unsafeRunSync().isRight shouldBe true
    sup.get(key).get.nodes shouldBe Nil
    sup.pendingCount(key) shouldBe 0
    sup.pendingReason(key) shouldBe None
  }

  "createPool" should "still fail on a start error that is not NoFreeServer" in {
    val (b, sup, _, key) = fixture(); b.freeServers = 3
    b.failWith = Some(new RuntimeException("boom"))
    val err = intercept[RuntimeException] {
      sup.createPool(key, RoleDistribution(0, 0, 1)).unsafeRunSync()
    }
    err.getMessage should include("boom")
  }

/** PoolSupervisor over the REAL FleetQuackBackend and InMemoryFleetServerStore, with fake fleet
  * join processes beating from a background ticker, so the supervisor/backend interactions
  * (release-and-claim in one step, a dead holder kept when nothing is free, drain, remove) run end
  * to end without Postgres or processes.
  */
class FleetReconcileRealBackendSpec extends AnyFlatSpec with Matchers:
  import ai.starlake.quack.FleetConfig
  import ai.starlake.quack.ondemand.api.{FleetHandlers, FleetServerOpRequest}
  import ai.starlake.quack.ondemand.ha.PoolLocker
  import ai.starlake.quack.ondemand.runtime.{FleetNodeFailed, FleetQuackBackend}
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
  import scala.concurrent.Await
  import scala.concurrent.duration._

  /** Shared movable clock: the store's (silentSeconds, claimedAt) and the backend's deadlines. */
  @volatile private var clockNow: Instant = Instant.parse("2026-09-25T10:00:00Z")

  private val cfg = FleetConfig(
    joinToken = "j",
    heartbeatTimeoutSec = 30,
    reassignAfterSec = 60,
    startupTimeoutSec = 30,
    stopTimeoutSec = 30
  )

  /** Store wrapper with a hook run before `claimReplacing`, to land a heartbeat inside the window
    * between a reconcile pass's `liveNodeIds` read and the backend's claim.
    */
  private final class HookedStore(u: InMemoryFleetServerStore) extends FleetServerStore:
    export u.{claimReplacing as _, get as _, *}
    @volatile var beforeClaimReplacing: String => Unit = _ => ()
    // Run before each read of a server row: lets a test answer a start's poll synchronously.
    @volatile var beforeGet: String => Unit                = _ => ()
    override def get(name: String): Option[FleetServerRow] =
      beforeGet(name)
      u.get(name)
    override def claimReplacing(
        a: FleetAssignment,
        reachableWithinSec: Int,
        requiredMemoryBytes: Option[Long],
        selector: Map[String, String]
    ): Either[ClaimMiss, FleetServerRow] =
      beforeClaimReplacing(a.nodeId)
      u.claimReplacing(a, reachableWithinSec, requiredMemoryBytes, selector)

  /** The in-memory control plane, fenced by the fleet store, with a hook run inside a node row's
    * publication before the row is written (the node's start has returned by then), and the node
    * ids whose max concurrency was written after their publication returned.
    */
  private final class HookedControlPlane extends InMemoryControlPlaneStore:
    @volatile var beforePublish: RunningNode => Unit                  = _ => ()
    private val published                                             = TrieMap.empty[String, Unit]
    val maxConcurrentAfterPublication                                 = TrieMap.empty[String, Int]
    override def publishNode(n: RunningNode, poolId: String): Boolean =
      beforePublish(n)
      val written = super.publishNode(n, poolId)
      published.put(n.nodeId, ())
      written
    override def setNodeMaxConcurrent(nodeId: String, max: Int): Boolean =
      if published.contains(nodeId) then maxConcurrentAfterPublication.put(nodeId, max)
      super.setNodeMaxConcurrent(nodeId, max)

  /** A fake `qod fleet join` process: reports the assignment it holds as running; once unassigned,
    * reports `stopped` under the epoch and node id it last ran, like the real join process.
    */
  private final class Agent(
      store: FleetServerStore,
      val name: String,
      host: String,
      autoApprove: Boolean,
      labels: Map[String, String]
  ):
    @volatile var paused: Boolean = false
    // When set, the agent reports its assignment `failed` instead of `running`.
    @volatile var failing: Boolean = false
    // When set, the agent reports its assignment `starting` forever (a slow node start).
    @volatile var starting: Boolean                          = false
    @volatile private var lastRun: Option[FleetAssignment]   = None
    private def digestOf(a: FleetAssignment): Option[String] = Some(FleetClaim.tokenSha256(a.token))
    def beat(): Unit                                         =
      val node = store.get(name).flatMap(_.assignment) match
        case Some(a) if failing =>
          lastRun = Some(a)
          NodeReport(
            a.epoch,
            Some(a.nodeId),
            "failed",
            None,
            Some("boom"),
            None,
            tokenSha256 = digestOf(a)
          )
        case Some(a) if starting =>
          lastRun = Some(a)
          NodeReport(
            a.epoch,
            Some(a.nodeId),
            "starting",
            None,
            None,
            None,
            tokenSha256 = digestOf(a)
          )
        case Some(a) =>
          lastRun = Some(a)
          NodeReport(
            a.epoch,
            Some(a.nodeId),
            "running",
            Some(1L),
            None,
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
          None,
          node,
          sourceAddr = Some(host),
          autoApprove = autoApprove,
          labels = Some(labels)
        )
      )

  private final class Fx(locker: PoolLocker = PoolLocker.noop):
    clockNow = Instant.parse("2026-09-25T10:00:00Z")
    val inner   = new InMemoryFleetServerStore(clock = () => clockNow)
    val store   = new HookedStore(inner)
    val backend = new FleetQuackBackend(
      store,
      cfg,
      clock = () => clockNow,
      10.millis,
      nodeFiles = ai.starlake.quack.NodeFilesConfig()
    )
    val cp = new HookedControlPlane
    // As Main wires them: a fleet node's row is written only while its claim holds, and an orphan
    // release reads the node rows.
    cp.fenceFleetNodesWith(inner)
    backend.nodeRowExists = cp.nodeExists
    val tracker = new NodeLoadTracker
    // What the federation blob resolver answers; tests change it between passes.
    @volatile var fedBlob: Option[String] = None
    val sup                               =
      new PoolSupervisor(
        backend,
        tracker,
        cp,
        locks = locker,
        federationBlobOf = _ => IO(fedBlob)
      )
    val key    = PoolKey("acme", "acme_db", "bi")
    val agents = TrieMap.empty[String, Agent]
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

    // Held by each tick and by every change a test makes to the clock or to which agents beat, so
    // a tick never runs half before and half after such a change: a tick that had read an agent
    // as unpaused would otherwise beat it after the test paused it and backdated its heartbeat,
    // and the server would read as alive again.
    private val tickLock = new Object

    /** Joins a server (one immediate beat, one second apart, so join order is deterministic). */
    def join(
        name: String,
        autoApprove: Boolean = true,
        labels: Map[String, String] = Map.empty
    ): Agent = tickLock.synchronized {
      val a = new Agent(store, name, s"10.0.0.${agents.size + 1}", autoApprove, labels)
      agents.put(name, a); clockNow = clockNow.plusSeconds(1); a.beat(); a
    }

    /** Every 10ms: one simulated second passes and every unpaused agent beats. */
    private val ticker: IO[Nothing] =
      (IO.sleep(10.millis) *> IO.blocking {
        tickLock.synchronized {
          clockNow = clockNow.plusSeconds(1)
          agents.values.filterNot(_.paused).foreach(_.beat())
        }
      }).foreverM

    def run[A](body: => A): A =
      val cancel = ticker.unsafeRunCancelable()
      try body
      finally Await.result(cancel(), 5.seconds)

    def holder(nodeId: String): List[String] =
      inner.list().filter(_.assignedNodeId.contains(nodeId)).map(_.name)
    def rowIds: List[String] = cp.listNodes(sup.poolId(key).get).map(_.nodeId).sorted
    def rowServer(nodeId: String): Option[String] =
      cp.listNodes(sup.poolId(key).get).find(_.nodeId == nodeId).flatMap(_.serverName)

    /** Kills a server: its agent stops beating and its heartbeat is backdated past the grace. */
    def kill(name: String): Unit = silence(name, 3600)

    /** Silences a server: its agent stops beating and its last heartbeat is `seconds` old. */
    def silence(name: String, seconds: Long): Unit = tickLock.synchronized {
      agents(name).paused = true; inner.backdate(name, seconds)
    }

    /** Pauses or resumes a server's agent, between two ticks. */
    def setPaused(name: String, paused: Boolean): Unit = tickLock.synchronized {
      agents(name).paused = paused
    }

    /** Waits (wall clock) for `cond`, at most 5s. */
    def eventually(cond: => Boolean): Unit =
      val deadline = System.nanoTime() + 5.seconds.toNanos
      while !cond && System.nanoTime() < deadline do Thread.sleep(10)
      cond shouldBe true

  private def id(n: Int) = s"quack--acme--acme-db--bi--$n"

  "an HA manager that booted as a follower" should
    "reconcile after its promotion and move a lost server's node without a node restart" in {
      val fx = new Fx
      // No ticker: a server beats when the backend reads its row, one simulated second later, so
      // a start is confirmed by the next poll and nothing depends on wall-clock timing.
      val beating = new ThreadLocal[Boolean]:
        override def initialValue(): Boolean = false
      fx.store.beforeGet = name =>
        if !beating.get then
          fx.agents.get(name).filterNot(_.paused).foreach { a =>
            beating.set(true)
            try
              clockNow = clockNow.plusSeconds(1)
              a.beat()
            finally beating.set(false)
          }
      fx.join("a"); fx.join("b")
      fx.sup.createPool(fx.key, RoleDistribution(0, 0, 1)).unsafeRunSync()
      fx.holder(id(1)) shouldBe List("a")

      val term   = new java.util.concurrent.atomic.AtomicReference[Option[Long]](None)
      val runner = ai.starlake.quack.boot.LeaderDutiesRunner
        .highlyAvailable(() => term.get, new ai.starlake.quack.boot.LeaderWake)
      val duties = ai.starlake.quack.boot.LeaderDuties.inOrder(
        bootstrap = IO.unit,
        restoreMark = IO.pure(0L),
        restore = _ => IO.pure(true),
        provision = IO.unit,
        planDuckLakeInit = IO.unit,
        initDuckLake = _ => IO.unit,
        discover = IO.unit,
        reconcile = fx.sup.reconcile(),
        seedRevoked = IO.unit
      )
      // Each reconcile pass reads the gate once, at its start: a read means the pass before it
      // has finished. The test waits on those reads, never on time.
      val openReads           = new java.util.concurrent.Semaphore(0)
      val closedReads         = new java.util.concurrent.Semaphore(0)
      val gate: () => Boolean = () =>
        val mayRun = runner.reconcileMayRun
        if mayRun then openReads.release() else closedReads.release()
        mayRun
      def awaitReads(reads: java.util.concurrent.Semaphore, n: Int): Unit =
        reads.tryAcquire(n, 30, java.util.concurrent.TimeUnit.SECONDS) shouldBe true

      runner.beforeServe(duties, replicaSync = IO.unit).unsafeRunSync()
      runner
        .refreshLoop(duties, refresh = IO.unit, period = 5.millis)
        .background
        .flatMap(_ => fx.sup.reconcileLoop(5.millis, gate).background)
        .use(_ =>
          IO.blocking {
            awaitReads(closedReads, 3)
            term.set(Some(1L))
            awaitReads(openReads, 1)
            fx.kill("a")
            // The first open read after the kill starts a pass that sees it; the second one comes
            // after that pass.
            openReads.drainPermits()
            awaitReads(openReads, 2)
            (fx.holder(id(1)), fx.rowServer(id(1))) shouldBe (List("b"), Some("b"))
          }
        )
        .unsafeRunSync()
    }

  "reconcile (real fleet backend)" should "move a drained server's node to another server" in {
    val fx = new Fx
    fx.join("a"); fx.join("b")
    fx.run {
      fx.sup.createPool(fx.key, RoleDistribution(0, 0, 1)).unsafeRunSync()
      fx.holder(id(1)) shouldBe List("a")
      val h = new FleetHandlers(
        fx.store,
        cfg,
        backend = Some(fx.backend),
        nodeKeys = ai.starlake.quack.edge.authz.NodeKeys.ephemeral(),
        nodeAuthzLimits = ai.starlake.quack.NodeAuthzLimitsConfig(),
        nodeFiles = ai.starlake.quack.NodeFilesConfig(),
        readEnv = _ => None
      )
      h.drain(FleetServerOpRequest("a"), None)(_ => SessionScope.Superuser)
        .unsafeRunSync() shouldBe Right(())
      fx.sup.reconcile().unsafeRunSync()
      fx.holder(id(1)) shouldBe List("b")
      fx.rowIds shouldBe List(id(1))
      fx.rowServer(id(1)) shouldBe Some("b")
      fx.inner.get("a").get.assignedNodeId shouldBe None
    }
  }

  it should "drop the row and leave the slot pending when a drained server's node has nowhere to go" in {
    val fx = new Fx
    fx.join("a")
    fx.run {
      fx.sup.createPool(fx.key, RoleDistribution(0, 0, 1)).unsafeRunSync()
      val h = new FleetHandlers(
        fx.store,
        cfg,
        backend = Some(fx.backend),
        nodeKeys = ai.starlake.quack.edge.authz.NodeKeys.ephemeral(),
        nodeAuthzLimits = ai.starlake.quack.NodeAuthzLimitsConfig(),
        nodeFiles = ai.starlake.quack.NodeFilesConfig(),
        readEnv = _ => None
      )
      h.drain(FleetServerOpRequest("a"), None)(_ => SessionScope.Superuser)
        .unsafeRunSync() shouldBe Right(())
      fx.sup.reconcile().unsafeRunSync()
      // Nothing holds the node any more (the drain released it): no server to keep it for, so
      // the row goes and the slot is pending, unlike a dead server that still holds it.
      fx.rowIds shouldBe Nil
      fx.sup.pendingCount(fx.key) shouldBe 1
      fx.sup.pendingReason(fx.key) shouldBe Some("none_free")
      fx.inner.get("a").get.assignedNodeId shouldBe None
      h.undrain(FleetServerOpRequest("a"), None)(_ => SessionScope.Superuser)
        .unsafeRunSync() shouldBe Right(())
      fx.sup.reconcile().unsafeRunSync()
      fx.rowIds shouldBe List(id(1))
      fx.holder(id(1)) shouldBe List("a")
    }
  }

  it should "report the most pressing reason of a batch whose slots miss for different reasons" in {
    import ai.starlake.quack.model.{NodePlacement, PoolCohort}
    val fx = new Fx
    fx.join("plain")
    fx.run {
      // Spawn order is cohort order: -1 (ssd) misses on labels while `plain` is free, -2 takes
      // `plain`, -3 then finds no free server. The last miss (none_free) must not hide the one
      // only an operator can fix.
      fx.sup
        .createPool(
          fx.key,
          RoleDistribution(0, 0, 3),
          cohorts = List(
            PoolCohort(NodePlacement(Map("disktype" -> "ssd")), RoleDistribution(0, 0, 1)),
            PoolCohort(NodePlacement.empty, RoleDistribution(0, 0, 2))
          )
        )
        .unsafeRunSync()
      fx.rowIds shouldBe List(id(2))
      fx.sup.pendingCount(fx.key) shouldBe 2
      fx.sup.pendingReason(fx.key) shouldBe Some("none_match")
      fx.sup.pendingDetail(fx.key).get should startWith("needs labels disktype=ssd;")
      // An ssd server joins: the next pass refills the ssd slot (as -4, home 1) on it, and the
      // plain slot -3 then misses on a free server only. The earlier pass's none_match must not
      // outrank this pass's fresh reason.
      fx.join("fast", labels = Map("disktype" -> "ssd"))
      fx.sup.reconcile().unsafeRunSync()
      fx.rowIds shouldBe List(id(2), id(4))
      fx.holder(id(4)) shouldBe List("fast")
      fx.sup.pendingCount(fx.key) shouldBe 1
      fx.sup.pendingReason(fx.key) shouldBe Some("none_free")
    }
  }

  it should "refill a pending cohort slot only on a server carrying its labels" in {
    import ai.starlake.quack.model.{NodePlacement, PoolCohort}
    val fx = new Fx
    fx.join("plain-1")
    fx.run {
      fx.sup
        .createPool(
          fx.key,
          RoleDistribution(0, 0, 3),
          cohorts = List(
            PoolCohort(NodePlacement(Map("disktype" -> "ssd")), RoleDistribution(0, 0, 2)),
            PoolCohort(NodePlacement.empty, RoleDistribution(0, 0, 1))
          )
        )
        .unsafeRunSync()
      fx.rowIds shouldBe List(id(3))
      fx.sup.pendingCount(fx.key) shouldBe 2
      // A plain server frees up: the refilled ids (above -3) must still be ssd slots, so it
      // stays free and the slots stay pending on labels.
      fx.join("plain-2")
      fx.sup.reconcile().unsafeRunSync()
      fx.inner.get("plain-2").get.assignedNodeId shouldBe None
      fx.rowIds shouldBe List(id(3))
      fx.sup.pendingReason(fx.key) shouldBe Some("none_match")
      // ssd servers join, one per pass: each takes one ssd slot, plain-2 never does.
      fx.join("ssd-1", labels = Map("disktype" -> "ssd"))
      fx.sup.reconcile().unsafeRunSync()
      fx.holder(id(4)) shouldBe List("ssd-1")
      fx.sup.pendingCount(fx.key) shouldBe 1
      fx.join("ssd-2", labels = Map("disktype" -> "ssd"))
      fx.sup.reconcile().unsafeRunSync()
      fx.holder(id(5)) shouldBe List("ssd-2")
      fx.rowIds shouldBe List(id(3), id(4), id(5))
      fx.sup.pendingCount(fx.key) shouldBe 0
      fx.inner.get("plain-2").get.assignedNodeId shouldBe None
    }
  }

  it should "fill another cohort's pending slot while a stranded node misses on labels" in {
    import ai.starlake.quack.model.{NodePlacement, PoolCohort}
    val fx = new Fx
    fx.join("ssd", labels = Map("disktype" -> "ssd"))
    fx.join("plain-1")
    fx.run {
      fx.sup
        .createPool(
          fx.key,
          RoleDistribution(0, 0, 3),
          cohorts = List(
            PoolCohort(NodePlacement(Map("disktype" -> "ssd")), RoleDistribution(0, 0, 1)),
            PoolCohort(NodePlacement.empty, RoleDistribution(0, 0, 2))
          )
        )
        .unsafeRunSync()
      fx.holder(id(1)) shouldBe List("ssd")
      fx.holder(id(2)) shouldBe List("plain-1")
      fx.sup.pendingCount(fx.key) shouldBe 1
      // The ssd server dies with no other ssd server free: -1 is kept on it (stranded). A plain
      // server joins: the respawn of -1 misses on labels, which says nothing about the plain
      // slot, so the same pass must fill that slot on plain-2.
      fx.kill("ssd")
      fx.join("plain-2")
      fx.sup.reconcile().unsafeRunSync()
      fx.holder(id(1)) shouldBe List("ssd")
      fx.inner.get("plain-2").get.assignedNodeId should not be empty
      fx.rowIds should have size 3
      fx.sup.pendingCount(fx.key) shouldBe 0
      fx.sup.pendingReason(fx.key) shouldBe Some("none_match")
    }
  }

  it should "keep a respawn's label miss over a later respawn's free-server miss in one pass" in {
    import ai.starlake.quack.model.{NodePlacement, PoolCohort}
    val fx = new Fx
    fx.join("ssd", labels = Map("disktype" -> "ssd"))
    fx.join("plain-1"); fx.join("plain-2")
    fx.run {
      fx.sup
        .createPool(
          fx.key,
          RoleDistribution(0, 0, 3),
          cohorts = List(
            PoolCohort(NodePlacement(Map("disktype" -> "ssd")), RoleDistribution(0, 0, 1)),
            PoolCohort(NodePlacement.empty, RoleDistribution(0, 0, 2))
          )
        )
        .unsafeRunSync()
      fx.rowIds should have size 3
      // Every server dies and one plain server joins. Respawn order is -1, -2, -3: -1 misses on
      // labels while plain-3 is free, -2 takes plain-3, -3 then finds no free server. The last
      // miss (none_free) must not hide the label miss.
      fx.kill("ssd"); fx.kill("plain-1"); fx.kill("plain-2")
      fx.join("plain-3")
      fx.sup.reconcile().unsafeRunSync()
      fx.holder(id(2)) shouldBe List("plain-3")
      fx.sup.pendingReason(fx.key) shouldBe Some("none_match")
    }
  }

  it should "keep a respawn's label miss over the fill's free-server miss in one pass" in {
    import ai.starlake.quack.model.{NodePlacement, PoolCohort}
    val fx = new Fx
    fx.join("ssd", labels = Map("disktype" -> "ssd"))
    fx.join("plain-1")
    fx.run {
      fx.sup
        .createPool(
          fx.key,
          RoleDistribution(0, 0, 4),
          cohorts = List(
            PoolCohort(NodePlacement(Map("disktype" -> "ssd")), RoleDistribution(0, 0, 1)),
            PoolCohort(NodePlacement.empty, RoleDistribution(0, 0, 3))
          )
        )
        .unsafeRunSync()
      fx.sup.pendingCount(fx.key) shouldBe 2
      // The ssd server dies and one plain server joins: the respawn of -1 misses on labels, the
      // fill places one plain slot on plain-2 and the other misses on a free server. The fill's
      // miss must not overwrite the respawn's.
      fx.kill("ssd")
      fx.join("plain-2")
      fx.sup.reconcile().unsafeRunSync()
      fx.inner.get("plain-2").get.assignedNodeId should not be empty
      fx.sup.pendingCount(fx.key) shouldBe 1
      fx.sup.pendingReason(fx.key) shouldBe Some("none_match")
    }
  }

  it should "free a dead server that returns mid-respawn instead of leaving it an untracked slot" in {
    val fx = new Fx
    fx.join("a"); fx.join("b")
    fx.run {
      fx.sup.createPool(fx.key, RoleDistribution(0, 0, 2)).unsafeRunSync()
      (fx.holder(id(1)), fx.holder(id(2))) shouldBe (List("a"), List("b"))
      fx.kill("a")
      // `a` comes back inside the window between the pass's liveNodeIds read (which saw it
      // dead) and the respawn's start: its next beat lands right before the backend's claim.
      fx.store.beforeClaimReplacing = nodeId =>
        if nodeId == id(1) then
          fx.store.beforeClaimReplacing = _ => ()
          fx.setPaused("a", false)
          fx.agents("a").beat()
      fx.sup.reconcile().unsafeRunSync()
      fx.sup.reconcile().unsafeRunSync()
      // Before the fix: the returning `a` kept -1 (reachable at the respawn's lookup, so not
      // released), the respawn found no free server, the -1 row was dropped and the fill
      // renumbered the slot -3, which nobody could claim: `a` held an assignment no node row
      // tracks, forever. Now `a` is freed and serves the pool again, whichever slot id it gets.
      fx.rowIds.size shouldBe 2
      fx.sup.pendingCount(fx.key) shouldBe 0
      val assigned = fx.inner.list().flatMap(_.assignedNodeId).sorted
      assigned shouldBe fx.rowIds
      fx.inner.get("a").get.assignedNodeId.isDefined shouldBe true
    }
  }

  it should "re-claim a crash orphan (reachable stale holder) in place with a new epoch" in {
    val fx = new Fx
    fx.run {
      // No server yet: the pool is created all-pending.
      fx.sup.createPool(fx.key, RoleDistribution(0, 0, 1)).unsafeRunSync()
      fx.sup.pendingCount(fx.key) shouldBe 1
      // A manager claimed -1 on `a` and died before writing the node row; the agent runs it.
      fx.join("a")
      val orphan = fx.inner
        .claim(
          FleetAssignment(0, id(1), fx.key, 0, "t", "memory", Map.empty, "", "", ""),
          30,
          None
        )
        .toOption
        .get
      fx.eventually(fx.inner.get("a").get.nodeState == "running")
      fx.join("b")
      noException should be thrownBy fx.sup.reconcile().unsafeRunSync()
      fx.rowIds shouldBe List(id(1))
      // Released and re-claimed in one transaction: `a` (oldest, reachable) keeps the slot under
      // a new epoch and token; `b` stays free.
      fx.holder(id(1)) shouldBe List("a")
      fx.inner.get("a").get.assignmentEpoch shouldBe orphan.assignmentEpoch + 2
      fx.inner.get("a").get.assignment.map(_.token) should not be Some("t")
      fx.inner.get("b").get.assignedNodeId shouldBe None
      fx.rowServer(id(1)) shouldBe Some("a")
      fx.sup.pendingCount(fx.key) shouldBe 0
    }
  }

  it should "fill a pending slot only once the waiting server is approved" in {
    val fx = new Fx
    fx.run {
      fx.join("a", autoApprove = false)
      fx.sup.createPool(fx.key, RoleDistribution(0, 0, 1)).unsafeRunSync()
      fx.sup.pendingCount(fx.key) shouldBe 1
      fx.sup.pendingReason(fx.key) shouldBe Some("none_free")
      fx.holder(id(1)) shouldBe Nil
      fx.inner.approve("a", "admin") shouldBe
        ai.starlake.quack.ondemand.state.ApproveResult.Approved
      fx.sup.reconcile().unsafeRunSync()
      fx.holder(id(1)) shouldBe List("a")
      fx.rowServer(id(1)) shouldBe Some("a")
      fx.sup.pendingCount(fx.key) shouldBe 0
    }
  }

  it should "rewrite a live node's row when its assignment moved to another server without the row" in {
    val fx = new Fx
    fx.run {
      fx.join("a")
      fx.sup.createPool(fx.key, RoleDistribution(0, 0, 1)).unsafeRunSync()
      fx.rowServer(id(1)) shouldBe Some("a")
      // `a` dies; a respawn moves -1 to `b` (new token), and the manager dies before writing the
      // node row: the row still names `a`, its address and its token.
      fx.kill("a")
      fx.join("b")
      val moved = fx.inner.get("a").get.assignment.get.copy(token = "moved")
      fx.inner.claimReplacing(moved, 30, None).isRight shouldBe true
      fx.eventually(fx.inner.get("b").get.nodeState == "running")
      fx.holder(id(1)) shouldBe List("b")
      fx.sup.reconcile().unsafeRunSync()
      // Live on `b`, so adopted, but at `b`'s address and token rather than the stale row's.
      val b    = fx.inner.get("b").get
      val row  = fx.cp.listNodes(fx.sup.poolId(fx.key).get).find(_.nodeId == id(1)).get
      val live = fx.sup.get(fx.key).get.nodes.find(_.nodeId == id(1)).get
      for n <- List(row, live) do
        n.serverName shouldBe Some("b")
        (n.host, n.port) shouldBe (b.advertiseHost, b.nodePort)
        n.token shouldBe "moved"
      fx.holder(id(1)) shouldBe List("b") // adopted in place: no respawn, no new claim
    }
  }

  it should "no free server: the dead node keeps its row and assignment; when its server returns before capacity appears the node is adopted and serves again (same epoch, no restart)" in {
    val fx = new Fx
    fx.join("a")
    fx.run {
      fx.sup.createPool(fx.key, RoleDistribution(0, 0, 1)).unsafeRunSync()
      fx.holder(id(1)) shouldBe List("a")
      val epoch  = fx.inner.get("a").get.assignmentEpoch
      val before = fx.sup.get(fx.key).get.nodes.head
      fx.kill("a")
      fx.sup.reconcile().unsafeRunSync()
      fx.rowIds shouldBe List(id(1))
      fx.rowServer(id(1)) shouldBe Some("a")
      fx.holder(id(1)) shouldBe List("a")
      fx.inner.get("a").get.assignmentEpoch shouldBe epoch
      fx.sup.get(fx.key).get.nodes shouldBe List(before)
      fx.sup.pendingCount(fx.key) shouldBe 0
      fx.sup.pendingReason(fx.key) shouldBe Some("none_free")
      // A second pass while it is still dead changes nothing.
      fx.sup.reconcile().unsafeRunSync()
      fx.holder(id(1)) shouldBe List("a")
      fx.inner.get("a").get.assignmentEpoch shouldBe epoch
      // The server returns: its agent still runs the node under the same epoch.
      fx.setPaused("a", false)
      fx.agents("a").beat()
      fx.sup.reconcile().unsafeRunSync()
      fx.holder(id(1)) shouldBe List("a")
      fx.inner.get("a").get.assignmentEpoch shouldBe epoch
      fx.inner.get("a").get.nodeState shouldBe "running"
      val after = fx.sup.get(fx.key).get.nodes
      after.map(n => (n.nodeId, n.token, n.serverName)) shouldBe
        List((before.nodeId, before.token, before.serverName))
      fx.rowIds shouldBe List(id(1))
      fx.sup.pendingReason(fx.key) shouldBe None
    }
  }

  it should "keep a kept dead node's tracker state (unroutable, counters) across passes" in {
    val fx = new Fx
    fx.join("a")
    fx.run {
      fx.sup.createPool(fx.key, RoleDistribution(0, 0, 1)).unsafeRunSync()
      fx.tracker.onStart(id(1)); fx.tracker.onFinish(id(1), 5L)
      fx.tracker.snapshot(id(1)).totalServed shouldBe 1L
      fx.kill("a")
      fx.tracker.setHealthy(id(1), false) // the health probe marked it down
      fx.sup.reconcile().unsafeRunSync()
      fx.sup.reconcile().unsafeRunSync()
      fx.sup.reconcile().unsafeRunSync()
      fx.holder(id(1)) shouldBe List("a")
      // Before the fix every pass reset the entry to NodeLoad.empty (healthy = true): routable
      // again until the next probe tick, counters lost.
      fx.tracker.snapshot(id(1)).healthy shouldBe false
      fx.tracker.snapshot(id(1)).routable shouldBe false
      fx.tracker.snapshot(id(1)).totalServed shouldBe 1L
    }
  }

  it should "no free server, then a server joins: the respawn moves the node there and the returning old server is told to stop" in {
    val fx = new Fx
    fx.join("a")
    fx.run {
      fx.sup.createPool(fx.key, RoleDistribution(0, 0, 1)).unsafeRunSync()
      fx.kill("a")
      fx.sup.reconcile().unsafeRunSync()
      fx.holder(id(1)) shouldBe List("a")
      fx.sup.pendingReason(fx.key) shouldBe Some("none_free")
      // The federation blob changes while the node is kept: the move is a spawn and must carry
      // the blob resolved at the pass that moves it, not the one from when it was first kept.
      fx.fedBlob = Some("ATTACH 'fed_v2.db' AS fed_v2;")
      fx.join("b")
      fx.sup.reconcile().unsafeRunSync()
      fx.holder(id(1)) shouldBe List("b")
      fx.inner.get("b").get.assignment.map(_.extraSetupSql).get should include("fed_v2")
      fx.rowIds shouldBe List(id(1))
      fx.rowServer(id(1)) shouldBe Some("b")
      fx.inner.get("a").get.assignedNodeId shouldBe None
      fx.sup.pendingReason(fx.key) shouldBe None
      // The old server returns: no assignment any more, so its agent stops the orphan node.
      fx.setPaused("a", false)
      fx.eventually(fx.inner.get("a").exists(_.nodeState == "stopped"))
      fx.inner.get("a").get.assignedNodeId shouldBe None
      fx.sup.reconcile().unsafeRunSync()
      fx.holder(id(1)) shouldBe List("b")
      fx.rowIds shouldBe List(id(1))
    }
  }

  it should "stay consistent after removing an unreachable server that holds a node" in {
    val fx = new Fx
    fx.join("a"); fx.join("b")
    fx.run {
      fx.sup.createPool(fx.key, RoleDistribution(0, 0, 1)).unsafeRunSync()
      fx.holder(id(1)) shouldBe List("a")
      fx.silence("a", 40) // unreachable (> 30s), inside the 60s grace
      val h = new FleetHandlers(
        fx.store,
        cfg,
        backend = Some(fx.backend),
        nodeKeys = ai.starlake.quack.edge.authz.NodeKeys.ephemeral(),
        nodeAuthzLimits = ai.starlake.quack.NodeAuthzLimitsConfig(),
        nodeFiles = ai.starlake.quack.NodeFilesConfig(),
        readEnv = _ => None
      )
      h.remove(FleetServerOpRequest("a"), None)(_ => SessionScope.Superuser)
        .unsafeRunSync() shouldBe Right(())
      fx.sup.reconcile().unsafeRunSync()
      fx.rowIds shouldBe List(id(1))
      fx.holder(id(1)) shouldBe List("b")
      fx.rowServer(id(1)) shouldBe Some("b")
      // The removed agent comes back: it re-joins as a fresh, free server, and its old node is
      // not the pool's any more (a removed-but-running agent may rejoin).
      fx.setPaused("a", false)
      fx.eventually(fx.inner.get("a").exists(_.nodeState == "stopped"))
      fx.inner.get("a").get.assignedNodeId shouldBe None
      fx.sup.reconcile().unsafeRunSync()
      fx.rowIds shouldBe List(id(1))
      fx.holder(id(1)) shouldBe List("b")
    }
  }

  it should "roll back the second start when the third fails: no new assignment left on any server, rows and distribution unchanged" in {
    val fx = new Fx
    fx.join("a"); fx.join("b"); fx.join("c")
    fx.run {
      fx.sup.createPool(fx.key, RoleDistribution(0, 0, 1)).unsafeRunSync()
      fx.holder(id(1)) shouldBe List("a")
      // `c` (the last free server, so -3 lands there) reports every node it gets as failed.
      fx.agents("c").failing = true
      val err = intercept[FleetNodeFailed] {
        fx.sup.scale(fx.key, 3, RoleDistribution(0, 0, 3), force = true).unsafeRunSync()
      }
      err.nodeId shouldBe id(3)
      // -2 was started on `b` before -3 failed: it must be released, not left running on a
      // server that the fill would never ask for again (the distribution is still 1).
      fx.inner.list().flatMap(_.assignedNodeId) shouldBe List(id(1))
      fx.holder(id(1)) shouldBe List("a")
      fx.rowIds shouldBe List(id(1))
      fx.sup.get(fx.key).get.distribution shouldBe RoleDistribution(0, 0, 1)
      fx.sup.poolEntity(fx.sup.poolId(fx.key).get).get.distribution shouldBe
        RoleDistribution(0, 0, 1)
    }
  }

  it should "cancelling a scale after node 2 is running and while node 3 is starting releases node 2 and node 3, keeps node 1, rows and distribution unchanged" in {
    val fx = new Fx
    fx.join("a"); fx.join("b"); fx.join("c")
    fx.run {
      fx.sup.createPool(fx.key, RoleDistribution(0, 0, 1)).unsafeRunSync()
      fx.holder(id(1)) shouldBe List("a")
      // `c` (where -3 lands) never gets past `starting`.
      fx.agents("c").starting = true
      val scaling = fx.sup
        .scale(fx.key, 3, RoleDistribution(0, 0, 3), force = true)
        .start
        .unsafeRunSync()
      fx.eventually(
        fx.inner.get("b").exists(r => r.assignedNodeId.contains(id(2)) && r.nodeState == "running")
          && fx.holder(id(3)) == List("c")
      )
      // Request timeout, resume hold timeout, shutdown: the scale fiber is cancelled.
      scaling.cancel.unsafeRunSync()
      scaling.join.unsafeRunSync().isCanceled shouldBe true
      fx.inner.list().flatMap(_.assignedNodeId) shouldBe List(id(1))
      fx.holder(id(1)) shouldBe List("a")
      fx.rowIds shouldBe List(id(1))
      fx.sup.get(fx.key).get.nodes.map(_.nodeId) shouldBe List(id(1))
      fx.sup.get(fx.key).get.distribution shouldBe RoleDistribution(0, 0, 1)
      fx.sup.poolEntity(fx.sup.poolId(fx.key).get).get.distribution shouldBe
        RoleDistribution(0, 0, 1)
    }
  }

  it should "not resurrect a node a concurrent scale to 0 is stopping (in-process pool lock)" in {
    val fx = new Fx(PoolLocker.inProcess())
    fx.join("a")
    fx.run {
      fx.sup.createPool(fx.key, RoleDistribution(0, 0, 1)).unsafeRunSync()
      fx.holder(id(1)) shouldBe List("a")
      // The agent is slow to confirm the stop: the scale-down releases -1, then waits.
      fx.setPaused("a", true)
      val scaling = fx.sup
        .scale(fx.key, 0, RoleDistribution(0, 0, 0), force = true)
        .start
        .unsafeRunSync()
      fx.eventually(fx.holder(id(1)).isEmpty)
      // A reconcile tick lands in that window. Unserialized, it reads -1 as dead (no server
      // holds it) and respawns it on the pre-scale target of 1.
      val reconciling = fx.sup.reconcile().start.unsafeRunSync()
      Thread.sleep(200)
      fx.setPaused("a", false) // the agent confirms the stop (or runs a respawned -1)
      scaling.joinWithNever.unsafeRunSync()
      reconciling.joinWithNever.unsafeRunSync()
      fx.sup.reconcile().unsafeRunSync()
      fx.sup.get(fx.key).get.distribution.total shouldBe 0
      fx.rowIds shouldBe Nil
      fx.inner.list().flatMap(_.assignedNodeId) shouldBe Nil
    }
  }

  /** Forwards every call to `u` and records the node ids `stop` is called with. */
  private final class StopRecording(u: QuackBackend) extends QuackBackend:
    val stopped = new java.util.concurrent.ConcurrentLinkedQueue[String]()
    def start(spec: NodeSpec): IO[RunningNode]       = u.start(spec)
    def stop(key: PoolKey, nodeId: String): IO[Unit] =
      IO(stopped.add(nodeId)) *> u.stop(key, nodeId)
    def isAlive(nodeId: String): Boolean                            = u.isAlive(nodeId)
    def discoverExisting(): IO[List[RunningNode]]                   = u.discoverExisting()
    def cleanup(): IO[Unit]                                         = u.cleanup()
    def allowsLocalFiles: Boolean                                   = u.allowsLocalFiles
    override def supportsPlacement: Boolean                         = u.supportsPlacement
    override def isFleet: Boolean                                   = u.isFleet
    override def recordsPids: Boolean                               = u.recordsPids
    override def adopt(node: RunningNode): IO[Unit]                 = u.adopt(node)
    override def stopStray(node: RunningNode): IO[Unit]             = u.stopStray(node)
    override def reservePorts(nodes: List[RunningNode]): IO[Unit]   = u.reservePorts(nodes)
    override def located(node: RunningNode): IO[RunningNode]        = u.located(node)
    override def liveNodeIds(key: PoolKey): IO[Option[Set[String]]] = u.liveNodeIds(key)
    def stoppedIds: List[String]                                    =
      import scala.jdk.CollectionConverters.*
      stopped.asScala.toList.sorted

  /** A second replica of `fx`'s manager: its own fleet backend (stops recorded) and tracker over
    * the same control plane and fleet store, sharing `locker`. Its cache is filled once, here, and
    * never again: no NOTIFY reaches it, as when a peer's restore has not landed yet.
    */
  private def peerOf(
      fx: Fx,
      locker: PoolLocker,
      tracker: NodeLoadTracker
  ): (PoolSupervisor, StopRecording) =
    val backend = new StopRecording(
      new FleetQuackBackend(
        fx.store,
        cfg,
        clock = () => clockNow,
        10.millis,
        nodeFiles = ai.starlake.quack.NodeFilesConfig()
      )
    )
    val peer =
      new PoolSupervisor(
        backend,
        tracker,
        fx.cp,
        locks = locker,
        federationBlobOf = _ => IO(None)
      )
    peer.restore()
    (peer, backend)

  /** The pool of `fx` at one node, then a peer replica whose cache holds that node, then a scale to
    * two nodes on `fx`'s supervisor, which the peer's cache does not see; `body` gets the peer.
    */
  private def peerWithStaleCache(body: (Fx, PoolSupervisor, StopRecording) => Unit): Unit =
    val locker = PoolLocker.inProcess()
    val fx     = new Fx(locker)
    fx.join("a"); fx.join("b"); fx.join("c"); fx.join("d")
    fx.run {
      fx.sup.createPool(fx.key, RoleDistribution(0, 0, 1)).unsafeRunSync()
      val (peer, peerBackend) = peerOf(fx, locker, new NodeLoadTracker)
      peer.get(fx.key).get.nodes.map(_.nodeId) shouldBe List(id(1))
      fx.sup.scale(fx.key, 2, RoleDistribution(0, 0, 2), force = true).unsafeRunSync()
      fx.rowIds shouldBe List(id(1), id(2))
      fx.holder(id(2)) should have size 1
      // The peer still reads one node: the scale's restore has not landed there.
      peer.get(fx.key).get.nodes.map(_.nodeId) shouldBe List(id(1))
      body(fx, peer, peerBackend)
    }

  private def assignedIds(fx: Fx): List[String] = fx.inner.list().flatMap(_.assignedNodeId).sorted

  "a pool delete on a replica whose cache lags a peer's scale" should
    "stop every node the pool's rows name, forced, and leave no assignment" in
    peerWithStaleCache { (fx, peer, backend) =>
      peer.deletePool(fx.key, force = true).timeout(30.seconds).unsafeRunSync()
      backend.stoppedIds shouldBe List(id(1), id(2))
      assignedIds(fx) shouldBe Nil
      fx.cp.nodeExists(id(1)) shouldBe false
      fx.cp.nodeExists(id(2)) shouldBe false
      peer.get(fx.key) shouldBe None
    }

  it should "drain and stop the node only a row names, not forced, and leave no assignment" in
    peerWithStaleCache { (fx, peer, backend) =>
      peer.deletePool(fx.key, force = false).timeout(30.seconds).unsafeRunSync()
      backend.stoppedIds shouldBe List(id(1), id(2))
      assignedIds(fx) shouldBe Nil
      fx.cp.nodeExists(id(1)) shouldBe false
      fx.cp.nodeExists(id(2)) shouldBe false
    }

  "a scale on a replica whose cache lags a peer's scale" should
    "stop and forget every node the rows name when it scales to zero" in
    peerWithStaleCache { (fx, peer, backend) =>
      peer
        .scale(fx.key, 0, RoleDistribution(0, 0, 0), force = true)
        .timeout(30.seconds)
        .unsafeRunSync() shouldBe Nil
      backend.stoppedIds shouldBe List(id(1), id(2))
      assignedIds(fx) shouldBe Nil
      fx.rowIds shouldBe Nil
      peer.get(fx.key).get.nodes shouldBe Nil
    }

  it should "count the node only a row names and start new nodes above it when it scales up" in
    peerWithStaleCache { (fx, peer, backend) =>
      val holder2 = fx.holder(id(2)).head
      val token2  = fx.inner.get(holder2).flatMap(_.assignment).map(_.token)
      peer
        .scale(fx.key, 3, RoleDistribution(0, 0, 3), force = true)
        .timeout(30.seconds)
        .unsafeRunSync()
        .map(_.nodeId)
        .sorted shouldBe List(id(1), id(2), id(3))
      backend.stoppedIds shouldBe Nil
      // The peer's node -2 runs on as it was: one holder, the same claim.
      fx.holder(id(2)) shouldBe List(holder2)
      fx.inner.get(holder2).flatMap(_.assignment).map(_.token) shouldBe token2
      assignedIds(fx) shouldBe List(id(1), id(2), id(3))
      fx.rowIds shouldBe List(id(1), id(2), id(3))
      peer.get(fx.key).get.nodes.map(_.nodeId).sorted shouldBe List(id(1), id(2), id(3))
    }

  it should "drop a cached node a peer removed from its cache and its tracker" in {
    val locker = PoolLocker.inProcess()
    val fx     = new Fx(locker)
    fx.join("a"); fx.join("b")
    fx.run {
      fx.sup.createPool(fx.key, RoleDistribution(0, 0, 2)).unsafeRunSync()
      val tracker   = new NodeLoadTracker
      val (peer, _) = peerOf(fx, locker, tracker)
      tracker.snapshotAll.keySet should contain(id(2))
      // A scales to one node; the peer's cache still holds -2.
      fx.sup.scale(fx.key, 1, RoleDistribution(0, 0, 1), force = true).unsafeRunSync()
      fx.rowIds shouldBe List(id(1))
      peer.get(fx.key).get.nodes.map(_.nodeId).sorted shouldBe List(id(1), id(2))
      // The peer's scale to one moves no node, and still forgets -2.
      peer
        .scale(fx.key, 1, RoleDistribution(0, 0, 1), force = true)
        .timeout(30.seconds)
        .unsafeRunSync()
        .map(_.nodeId) shouldBe List(id(1))
      peer.get(fx.key).get.nodes.map(_.nodeId) shouldBe List(id(1))
      tracker.snapshotAll.keySet should not contain id(2)
    }
  }

  /** The pool's row as the control plane holds it. */
  private def storedPool(fx: Fx): ai.starlake.quack.model.Pool =
    val poolId = fx.sup.poolId(fx.key).get
    fx.cp.snapshot().pools.find(_.id == poolId).get

  "a scale on a replica whose cache lags a peer's scale to pending slots" should
    "persist its target against the stored pool, so capacity arriving later starts no extra node" in {
      val locker = PoolLocker.inProcess()
      val fx     = new Fx(locker)
      fx.join("a"); fx.join("b")
      fx.run {
        fx.sup.createPool(fx.key, RoleDistribution(0, 0, 2)).unsafeRunSync()
        val (peer, backend) = peerOf(fx, locker, new NodeLoadTracker)
        // A scales to three: two nodes run, the third waits for a server.
        fx.sup.scale(fx.key, 3, RoleDistribution(0, 0, 3), force = true).unsafeRunSync()
        fx.rowIds shouldBe List(id(1), id(2))
        storedPool(fx).distribution.total shouldBe 3
        // The peer still reads a target of two, and scales the pool to two.
        peer.get(fx.key).get.distribution.total shouldBe 2
        peer
          .scale(fx.key, 2, RoleDistribution(0, 0, 2), force = true)
          .timeout(30.seconds)
          .unsafeRunSync()
          .map(_.nodeId)
          .sorted shouldBe List(id(1), id(2))
        backend.stoppedIds shouldBe Nil
        storedPool(fx).distribution.total shouldBe 2
        storedPool(fx).size shouldBe 2
        peer.get(fx.key).get.distribution.total shouldBe 2
        peer.get(fx.key).get.nodes.map(_.nodeId).sorted shouldBe List(id(1), id(2))
        // A server joins. A's next pass, once the peer's change reached it, starts nothing.
        fx.join("c")
        fx.sup.restore()
        fx.sup.reconcile().timeout(30.seconds).unsafeRunSync()
        fx.rowIds shouldBe List(id(1), id(2))
        assignedIds(fx) shouldBe List(id(1), id(2))
      }
    }

  it should "keep a peer's disable when it persists its target" in {
    val locker = PoolLocker.inProcess()
    val fx     = new Fx(locker)
    fx.join("a"); fx.join("b")
    fx.run {
      fx.sup.createPool(fx.key, RoleDistribution(0, 0, 2)).unsafeRunSync()
      val (peer, _) = peerOf(fx, locker, new NodeLoadTracker)
      fx.sup.setPoolDisabled(fx.key, disabled = true).unsafeRunSync().isRight shouldBe true
      storedPool(fx).disabled shouldBe true
      peer.get(fx.key).get.disabled shouldBe false
      peer
        .scale(fx.key, 1, RoleDistribution(0, 0, 1), force = true)
        .timeout(30.seconds)
        .unsafeRunSync()
        .map(_.nodeId) shouldBe List(id(1))
      storedPool(fx).disabled shouldBe true
      storedPool(fx).distribution.total shouldBe 1
      peer.get(fx.key).get.disabled shouldBe true
    }
  }

  it should "start nothing for a pool a peer suspended, and stop it as a suspended pool" in {
    val locker = PoolLocker.inProcess()
    val fx     = new Fx(locker)
    fx.join("a"); fx.join("b"); fx.join("c")
    fx.run {
      fx.sup.createPool(fx.key, RoleDistribution(0, 0, 1)).unsafeRunSync()
      val (peer, _) = peerOf(fx, locker, new NodeLoadTracker)
      fx.sup.suspendPool(fx.key, "rest").unsafeRunSync().isRight shouldBe true
      fx.rowIds shouldBe Nil
      peer.get(fx.key).get.suspended shouldBe false
      val refused = peer
        .scale(fx.key, 2, RoleDistribution(0, 0, 2), force = true)
        .timeout(30.seconds)
        .attempt
        .unsafeRunSync()
      refused.left.map(_.getClass) shouldBe Left(classOf[PoolSupervisor.PoolSuspended])
      fx.rowIds shouldBe Nil
      assignedIds(fx) shouldBe Nil
      storedPool(fx).suspended shouldBe true
      // A stop on that cache is the stop of a suspended pool: zeroed, and no longer suspended.
      peer.stopPool(fx.key, force = true).timeout(30.seconds).unsafeRunSync()
      storedPool(fx).suspended shouldBe false
      storedPool(fx).distribution.total shouldBe 0
      peer.get(fx.key).get.suspended shouldBe false
      assignedIds(fx) shouldBe Nil
    }
  }

  /** `body`'s result and the supervisor's WARN lines saying a node lost its claim before its row.
    */
  private def lostClaimWarnings[A](body: => A): (A, List[String]) =
    val (a, events) = ai.starlake.quack.ondemand.runtime.testkit.LogCapture
      .logged(classOf[PoolSupervisor].getName)(body)
    (
      a,
      events
        .filter(e =>
          e.getLevel == ch.qos.logback.classic.Level.WARN &&
            e.getFormattedMessage.contains("lost its claim")
        )
        .map(_.getFormattedMessage)
    )

  "a fleet node whose claim goes before its row is written" should
    "get no row, leave the pool cache and the answer, and be started again by the next pass" in {
      val locker = new CountingPoolLocker
      val fx     = new Fx(locker)
      fx.join("a"); fx.join("b"); fx.join("c")
      fx.run {
        // -1's start on a has returned; inside its publication, before the row is written, a is
        // drained (its claim released) and a max concurrency is set for -1. The create holds the
        // pool's lock, so the set waits for it.
        @volatile var queued = List.empty[QueuedSets.Answer]
        fx.cp.beforePublish = n =>
          if n.nodeId == id(1) then
            fx.cp.beforePublish = _ => ()
            fx.inner.drainServer("a") shouldBe Some(id(1))
            queued = QueuedSets.during(fx.sup, locker, fx.key, id(1), 7)
        val (answer, warnings) =
          lostClaimWarnings(fx.sup.createPool(fx.key, RoleDistribution(0, 0, 2)).unsafeRunSync())
        answer.map(_.nodeId) shouldBe List(id(2))
        warnings shouldBe List(
          s"fleet: ${id(1)} lost its claim on a before its node row was written; " +
            "reconcile starts it again"
        )
        fx.rowIds shouldBe List(id(2))
        // Then the set finds no -1 in the pool and writes nothing.
        QueuedSets.answers(queued) match
          case List(Left(SupervisorError.NotFound(_))) => succeed
          case other                                   => fail(s"expected NotFound, got $other")
        fx.cp.maxConcurrentAfterPublication.keySet should not contain id(1)
        fx.rowIds shouldBe List(id(2))
        fx.sup.get(fx.key).get.nodes.map(_.nodeId) shouldBe List(id(2))
        fx.sup.pendingCount(fx.key) shouldBe 1
        // The next pass claims the slot afresh, on the only free server.
        fx.sup.reconcile().unsafeRunSync()
        fx.holder(id(3)) shouldBe List("c")
        fx.rowIds shouldBe List(id(2), id(3))
        fx.sup.get(fx.key).get.nodes.map(_.nodeId).sorted shouldBe List(id(2), id(3))
        fx.sup.pendingCount(fx.key) shouldBe 0
      }
    }

  it should "stay out of the pool when it is a reconcile fill's" in {
    val fx = new Fx
    fx.join("a")
    fx.run {
      fx.sup.createPool(fx.key, RoleDistribution(0, 0, 2)).unsafeRunSync()
      fx.rowIds shouldBe List(id(1))
      // The fill starts -2 on b; b is drained inside -2's publication.
      fx.join("b")
      fx.cp.beforePublish = n =>
        if n.nodeId == id(2) then
          fx.cp.beforePublish = _ => ()
          fx.inner.drainServer("b") shouldBe Some(id(2))
      val (_, warnings) = lostClaimWarnings(fx.sup.reconcile().unsafeRunSync())
      warnings should have size 1
      fx.rowIds shouldBe List(id(1))
      fx.sup.get(fx.key).get.nodes.map(_.nodeId) shouldBe List(id(1))
      fx.sup.pendingCount(fx.key) shouldBe 1
      fx.join("c")
      fx.sup.reconcile().unsafeRunSync()
      fx.holder(id(2)) shouldBe List("c")
      fx.rowIds shouldBe List(id(1), id(2))
      fx.sup.get(fx.key).get.nodes.map(_.nodeId) shouldBe List(id(1), id(2))
    }
  }

  it should "drop its stale row when it is a respawn's, and the slot is started again" in {
    val fx = new Fx
    fx.join("a")
    fx.run {
      fx.sup.createPool(fx.key, RoleDistribution(0, 0, 1)).unsafeRunSync()
      fx.holder(id(1)) shouldBe List("a")
      // a dies; the respawn moves -1 to b, and b is drained inside the respawn's publication.
      fx.kill("a")
      fx.join("b")
      fx.cp.beforePublish = n =>
        if n.nodeId == id(1) then
          fx.cp.beforePublish = _ => ()
          fx.inner.drainServer("b") shouldBe Some(id(1))
      val (_, warnings) = lostClaimWarnings(fx.sup.reconcile().unsafeRunSync())
      warnings should have size 1
      fx.rowIds shouldBe Nil
      fx.sup.get(fx.key).get.nodes shouldBe Nil
      fx.sup.pendingCount(fx.key) shouldBe 1
      fx.join("c")
      fx.sup.reconcile().unsafeRunSync()
      fx.holder(id(1)) shouldBe List("c")
      fx.rowIds shouldBe List(id(1))
      fx.sup.get(fx.key).get.nodes.map(_.nodeId) shouldBe List(id(1))
    }
  }

  "a node restart whose replacement loses its claim before its row is written" should
    "answer claim_lost, keep the quarantine and the cache, and be respawned by the next pass" in {
      val fx = new Fx
      fx.join("a"); fx.join("b")
      fx.run {
        fx.sup.createPool(fx.key, RoleDistribution(0, 0, 1)).unsafeRunSync()
        fx.holder(id(1)) shouldBe List("a")
        val old = fx.sup.get(fx.key).get.nodes.head
        // An operator quarantine, as NodeHandlers writes it.
        fx.cp.setNodeQuarantined(id(1), true)
        fx.tracker.setQuarantined(id(1), true)
        // The restart stops -1 and starts its replacement; the replacement's server is drained
        // inside its publication, before the row is written.
        @volatile var replacement: Option[RunningNode] = None
        fx.cp.beforePublish = n =>
          if n.nodeId == id(1) then
            fx.cp.beforePublish = _ => ()
            replacement = Some(n)
            fx.inner.drainServer(n.serverName.get) shouldBe Some(id(1))
        val (answer, warnings) =
          lostClaimWarnings(fx.sup.restartNode(fx.key, id(1)).unsafeRunSync())
        answer match
          case Left(SupervisorError.ClaimLost(m)) => m should include("retry the restart")
          case other                              => fail(s"expected ClaimLost, got $other")
        warnings should have size 1
        val drained = replacement.flatMap(_.serverName).get
        replacement.get.token should not be old.token
        // Quarantine stays, in the store and the tracker; the stopped node is not routed to.
        fx.cp.listQuarantinedNodeIds() should contain(id(1))
        fx.tracker.snapshot(id(1)).quarantined shouldBe true
        fx.tracker.snapshot(id(1)).healthy shouldBe false
        fx.tracker.snapshot(id(1)).unhealthy.map(_.code) shouldBe Some("unreachable")
        // The cache and the row still name the stopped node, never the replacement.
        fx.sup.get(fx.key).get.nodes.map(_.token) shouldBe List(old.token)
        fx.cp.listNodes(fx.sup.poolId(fx.key).get).map(_.token) shouldBe List(old.token)
        fx.holder(id(1)) shouldBe Nil
        // The next pass finds it dead and respawns it on the server left, quarantine kept.
        fx.sup.reconcile().unsafeRunSync()
        val other = List("a", "b").filterNot(_ == drained)
        fx.holder(id(1)) shouldBe other
        fx.rowServer(id(1)) shouldBe other.headOption
        val respawned = fx.sup.get(fx.key).get.nodes
        respawned.map(_.nodeId) shouldBe List(id(1))
        respawned.map(_.token) should not contain old.token
        fx.cp.listQuarantinedNodeIds() should contain(id(1))
        fx.tracker.snapshot(id(1)).quarantined shouldBe true
      }
    }
