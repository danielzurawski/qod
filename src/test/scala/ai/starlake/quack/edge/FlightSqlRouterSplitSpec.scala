package ai.starlake.quack.edge

import ai.starlake.quack.edge.adapter._
import ai.starlake.quack.edge.meta.MetadataFilterRewriter
import ai.starlake.quack.model.{
  NodeSpec,
  PoolKey,
  RoleDistribution,
  RunningNode,
  StatementKind,
  Tenant,
  TenantDbKind
}
import ai.starlake.quack.ondemand.PoolSupervisor
import ai.starlake.quack.ondemand.runtime.QuackBackend
import ai.starlake.quack.ondemand.state.InMemoryControlPlaneStore
import ai.starlake.quack.ondemand.telemetry.{EventJournal, StatementEvent, StatementQuery}
import ai.starlake.quack.ondemand.telemetry.testkit.RecordingTelemetryStore
import ai.starlake.quack.split.{ShapeFingerprint, SplitDecision, SplitDecisions, SplitRequest}
import cats.effect.IO
import cats.effect.unsafe.implicits.global
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.time.Instant
import java.util.concurrent.ConcurrentLinkedQueue
import scala.collection.concurrent.TrieMap
import scala.jdk.CollectionConverters.*

/** The split decision on the router's live path (plan C): asked for a recorded statement of a
  * split-on pool, recorded on its history row, told how it ended, and never in the way of the
  * statement, which runs on the node the router picked whatever the decision says.
  */
class FlightSqlRouterSplitSpec extends AnyFlatSpec with Matchers {

  private val poolKey: PoolKey = PoolKey("acme", "acme_default", "sales")
  private val Sql              = "SELECT * FROM t WHERE d = DATE '2024-01-01'"

  private final class StubDecisions(
      answer: IO[Option[SplitDecision]],
      on: Boolean = true,
      wantsThrows: Boolean = false,
      learnThrows: Boolean = false
  ) extends SplitDecisions {
    val requests = new ConcurrentLinkedQueue[SplitRequest]()
    val learned  = new ConcurrentLinkedQueue[(Option[String], String, SplitDecision)]()
    def wants(key: PoolKey): Boolean =
      if wantsThrows then throw new IllegalStateException("wants") else on
    def decide(request: SplitRequest): IO[Option[SplitDecision]] =
      IO(requests.add(request)) *> answer
    def learn(
        key: PoolKey,
        shape: Option[String],
        status: String,
        durationMs: Long,
        decision: SplitDecision
    ): Unit =
      if learnThrows then throw new IllegalStateException("learn")
      else learned.add((shape, status, decision)): Unit
  }

  private def buildSupervisor(
      dist: RoleDistribution = RoleDistribution(0, 0, 1),
      tracker: NodeLoadTracker = new NodeLoadTracker(unchecked = NodeLoadTracker.Unchecked.Routed)
  ): PoolSupervisor = {
    val backend = new QuackBackend {
      def allowsLocalFiles = true

      private val n          = TrieMap.empty[String, RunningNode]
      def start(s: NodeSpec) = IO {
        val r = RunningNode(
          s.nodeId,
          s.poolKey,
          s.role,
          "127.0.0.1",
          21500 + n.size,
          "tok",
          Some(1L),
          None,
          Instant.EPOCH,
          maxConcurrent = s.maxConcurrent
        )
        n.put(s.nodeId, r); r
      }
      def stop(key: PoolKey, id: String) = IO { n.remove(id); () }
      def isAlive(id: String)            = n.contains(id)
      def discoverExisting()             = IO.pure(n.values.toList)
      def cleanup()                      = IO(n.clear())
    }
    val sup = new PoolSupervisor(backend, tracker, new InMemoryControlPlaneStore())
    sup.createTenant(Tenant(poolKey.tenant)).unsafeRunSync()
    sup
      .createTenantDb(
        poolKey.tenant,
        poolKey.tenantDb,
        TenantDbKind.InMemory,
        Map.empty,
        "",
        writerTrusted = true
      )
      .unsafeRunSync()
    sup.createPool(poolKey, dist).unsafeRunSync()
    sup
  }

  private def setup(
      decisions: SplitDecisions,
      dist: RoleDistribution = RoleDistribution(0, 0, 1),
      tracker: NodeLoadTracker = new NodeLoadTracker(unchecked = NodeLoadTracker.Unchecked.Routed)
  ): (FlightSqlRouter, EventJournal, RecordingTelemetryStore, PoolSupervisor) = {
    val sup     = buildSupervisor(dist, tracker)
    val store   = new RecordingTelemetryStore
    val journal = new EventJournal(store)
    val client  = new QuackHttpClient(TestArrow.sharedAllocator) {
      override def query(
          endpoint: String,
          token: String,
          sql: String,
          session: Option[String],
          authorize: () => String
      ) = IO.pure(TestArrow.okResponse())
    }
    val adapter =
      new QuackHttpAdapter(client, tracker, ai.starlake.quack.edge.authz.NodeKeys.ephemeral())
    val router = new FlightSqlRouter(
      sup,
      new SessionRegistry,
      tracker,
      adapter,
      journal = journal,
      metadataFilterRewriter = new MetadataFilterRewriter(enabled = true),
      protectedWriteGuard = ai.starlake.quack.edge.policy.ProtectedWriteGuard.disabled,
      splitDecisions = decisions
    )
    (router, journal, store, sup)
  }

  private def onlyRow(journal: EventJournal, store: RecordingTelemetryStore): StatementEvent = {
    journal.drainNow()
    val rows = store.searchStatements(StatementQuery())
    rows should have size 1
    rows.head.event
  }

  "FlightSqlRouter's split decision" should
    "record its reason and the bytes it measured on the statement's history row" in {
      val decisions = new StubDecisions(
        IO.pure(
          Some(
            SplitDecision
              .oneNode("not_worth_it", Some("default_rate"), Some(4096L), pipelineBreaker = true)
          )
        )
      )
      val (router, journal, store, sup) = setup(decisions)
      router.execute("split-1", "alice", poolKey, Sql).unsafeRunSync().isRight shouldBe true
      val e = onlyRow(journal, store)
      e.status shouldBe "ok"
      e.splitReason shouldBe Some("not_worth_it")
      e.bytesRead shouldBe Some(4096L)
      e.runMode shouldBe "one_node"
      e.fragments shouldBe None
      e.pipelineBreaker shouldBe true
      e.tenantDb shouldBe Some(poolKey.tenantDb)
      e.shape should not be empty
      e.shape shouldBe ShapeFingerprint.of(Sql)
      val asked = decisions.requests.asScala.toList
      asked should have size 1
      val r = asked.head
      r.sql shouldBe Sql
      r.kind shouldBe StatementKind.Select
      r.user shouldBe "alice"
      r.shape shouldBe ShapeFingerprint.of(Sql)
      r.txOpen shouldBe false
      r.multiStatement shouldBe false
      r.node.poolKey shouldBe poolKey
      r.use shouldBe sup.get(poolKey).flatMap(FlightSqlRouter.usePath).map(p => s"USE $p")
    }

  it should "record no bytes on a policy holder's row: they were measured before its policies" in {
    val decisions = new StubDecisions(
      IO.pure(
        Some(
          SplitDecision.oneNode(
            "not_worth_it",
            Some("default_rate"),
            Some(4096L),
            pipelineBreaker = true
          )
        )
      )
    )
    val mask = ai.starlake.quack.ondemand.state
      .RoleColumnPolicy("cp-1", "r-1", "*", "*", "t", "v", "mask", Some("'***'"))
    val plain = ai.starlake.quack.ondemand.rbac.EffectiveSet(
      ai.starlake.quack.ondemand.state
        .RbacUser("u-1", Some(poolKey.tenant), "alice", kind = "user"),
      Nil,
      Nil,
      Nil,
      Nil,
      Nil
    )
    val row = ai.starlake.quack.ondemand.state
      .RoleRowPolicy("rp-1", "r-1", "*", "*", "t", "d > DATE '2000-01-01'")
    List(
      ("a column policy", plain.copy(columnPolicies = List(mask)), None),
      ("a row policy", plain.copy(rowPolicies = List(row)), None),
      ("no policy", plain, Some(4096L))
    ).foreach { (what, set, bytes) =>
      withClue(what) {
        val (router, journal, store, _) = setup(decisions)
        router
          .execute(s"split-$what", "alice", poolKey, Sql, effectiveSet = Some(set))
          .unsafeRunSync()
          .isRight shouldBe true
        val e = onlyRow(journal, store)
        e.splitReason shouldBe Some("not_worth_it")
        e.bytesRead shouldBe bytes
      }
    }
  }

  it should "tell the decision how the statement ended, for its shape to learn" in {
    val decision          = SplitDecision.oneNode("not_worth_it", Some("default_rate"), Some(4096L))
    val decisions         = new StubDecisions(IO.pure(Some(decision)))
    val (router, _, _, _) = setup(decisions)
    router.execute("split-2", "alice", poolKey, Sql).unsafeRunSync().isRight shouldBe true
    decisions.learned.asScala.toList shouldBe List((ShapeFingerprint.of(Sql), "ok", decision))
  }

  it should "ask nothing of a pool whose split is off, and still record the statement's shape" in {
    val decisions                   = new StubDecisions(IO.pure(None), on = false)
    val (router, journal, store, _) = setup(decisions)
    router.execute("split-3", "alice", poolKey, Sql).unsafeRunSync().isRight shouldBe true
    decisions.requests.isEmpty shouldBe true
    decisions.learned.isEmpty shouldBe true
    val e = onlyRow(journal, store)
    e.tenantDb shouldBe Some(poolKey.tenantDb)
    e.shape shouldBe ShapeFingerprint.of(Sql)
    e.splitReason shouldBe None
    e.bytesRead shouldBe None
    e.pipelineBreaker shouldBe false
  }

  it should "run the statement when the decision fails" in {
    val decisions = new StubDecisions(IO.raiseError(new IllegalStateException("boom")))
    val (router, journal, store, _) = setup(decisions)
    router.execute("split-4", "alice", poolKey, Sql).unsafeRunSync().isRight shouldBe true
    val e = onlyRow(journal, store)
    e.status shouldBe "ok"
    e.splitReason shouldBe None
  }

  it should "run a statement it would split on the node the router picked, until plan E" in {
    val decisions = new StubDecisions(
      IO.pure(
        Some(
          SplitDecision(
            SplitDecision.Split,
            SplitDecision.WouldSplit,
            Some("default_rate"),
            Some(8L << 30),
            None
          )
        )
      )
    )
    val tracker = new NodeLoadTracker(unchecked = NodeLoadTracker.Unchecked.Routed)
    val (router, journal, store, sup) = setup(decisions, RoleDistribution(0, 0, 2), tracker)
    val nodes                         = sup.snapshot(poolKey).get.nodes
    nodes should have size 2
    tracker.onStart(nodes.head.nodeId) // load on the first node: the router picks the other
    val routed = router.execute("split-5", "alice", poolKey, Sql).unsafeRunSync()
    routed.isRight shouldBe true
    val e = onlyRow(journal, store)
    e.status shouldBe "ok"
    e.splitReason shouldBe Some("would_split")
    e.runMode shouldBe "one_node"
    e.nodeId shouldBe routed.toOption.get.nodeId
    e.nodeId should not be nodes.head.nodeId
    decisions.requests.asScala.toList.map(_.node.nodeId) shouldBe List(e.nodeId)
  }

  it should "run the statement when wants throws, with no decision recorded" in {
    val decisions                   = new StubDecisions(IO.pure(None), wantsThrows = true)
    val (router, journal, store, _) = setup(decisions)
    router.execute("split-7", "alice", poolKey, Sql).unsafeRunSync().isRight shouldBe true
    val e = onlyRow(journal, store)
    e.status shouldBe "ok"
    e.splitReason shouldBe None
  }

  it should "answer the statement's rows when learn throws, and still record it" in {
    val decision  = SplitDecision.oneNode("not_worth_it", Some("default_rate"), Some(4096L))
    val decisions = new StubDecisions(IO.pure(Some(decision)), learnThrows = true)
    val (router, journal, store, _) = setup(decisions)
    router.execute("split-8", "alice", poolKey, Sql).unsafeRunSync().isRight shouldBe true
    val e = onlyRow(journal, store)
    e.status shouldBe "ok"
    e.splitReason shouldBe Some("not_worth_it")
  }

  it should "ask nothing for a statement it does not record (the FlightSQL prepare probe)" in {
    val decisions         = new StubDecisions(IO.pure(None))
    val (router, _, _, _) = setup(decisions)
    router
      .execute("split-6", "alice", poolKey, Sql, recordExecution = false)
      .unsafeRunSync()
      .isRight shouldBe true
    decisions.requests.isEmpty shouldBe true
  }
}
