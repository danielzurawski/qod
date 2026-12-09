package ai.starlake.quack.edge

import ai.starlake.quack.edge.adapter._
import ai.starlake.quack.edge.meta.MetadataFilterRewriter
import ai.starlake.quack.model.{
  NodeSpec,
  PoolKey,
  RoleDistribution,
  RunningNode,
  Tenant,
  TenantDbKind
}
import ai.starlake.quack.ondemand.PoolSupervisor
import ai.starlake.quack.ondemand.runtime.QuackBackend
import ai.starlake.quack.ondemand.state.InMemoryControlPlaneStore
import ai.starlake.quack.ondemand.telemetry.{
  EventJournal,
  StatementEvent,
  StatementQuery,
  StatementTask
}
import ai.starlake.quack.ondemand.telemetry.testkit.RecordingTelemetryStore
import ai.starlake.quack.edge.authz.{
  ExchangeCompression,
  NodePrincipal,
  StageClock,
  StageDirective,
  StageReceive,
  StageSender
}
import ai.starlake.quack.split.*
import ai.starlake.quack.split.engine.{
  EnginePlan,
  EnginePlanned,
  EngineReasons,
  EngineRun,
  EngineRunRequest,
  EngineRunning,
  ScheduleSpec,
  TpchStageGraphsSpec
}
import cats.effect.{Deferred, FiberIO, IO}
import cats.effect.kernel.DeferredSource
import cats.effect.unsafe.implicits.global
import org.apache.arrow.vector.ipc.ArrowReader
import org.apache.arrow.vector.types.pojo.Schema
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.time.Instant
import java.util.concurrent.{ConcurrentLinkedQueue, CountDownLatch, TimeUnit}
import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger, AtomicReference}
import scala.collection.concurrent.TrieMap
import scala.concurrent.duration.*
import scala.jdk.CollectionConverters.*

/** A statement the decision splits, on the router's live path: answered by the engine run's final
  * stage, rerun on the picked node as written, or run there with the run's reason; recorded and
  * taught accordingly, and killable while it runs. A statement the decision is asked of holds its
  * slot on its node from the pick (decision 24).
  */
class FlightSqlRouterEngineRunSpec extends AnyFlatSpec with Matchers {

  private val poolKey: PoolKey = PoolKey("acme", "acme_default", "sales")
  private val Sql              = "SELECT k, sum(v) AS s FROM t GROUP BY k"
  private val Combine          = "SELECT * FROM qod_combined"

  private val Plan = EnginePlanned(
    TpchStageGraphsSpec.facts("q01"),
    EnginePlan(ScheduleSpec.golden("q01"), 1.0, Map.empty, 2L << 30),
    Some(7L),
    2
  )

  /** The final stage's directive: it reads the one partition of exchange 0. */
  private val Directive = StageDirective(
    StageClock(1761200000000000L, "UTC", "gregorian"),
    "00112233445566778899aabbccddeeff",
    Nil,
    List(StageReceive(0, 0, List(StageSender("n-1", 1L)))),
    ExchangeCompression.Lz4
  )
  private val Decision = SplitDecision(
    SplitDecision.Split,
    SplitDecision.WouldSplit,
    Some("default_rate"),
    Some(2L << 30),
    Some(Plan),
    pipelineBreaker = true
  )
  private val Record = SplitRecord(
    2,
    List(
      StatementTask("n1", EngineRun.StageTask, 40L, StatementTask.Ok),
      StatementTask("n2", EngineRun.StageTask, 60L, StatementTask.Failed)
    )
  )

  private class StubDecisions(answer: Option[SplitDecision]) extends SplitDecisions {
    val learned = new ConcurrentLinkedQueue[(Option[String], String, SplitDecision)]()
    val asked   = new ConcurrentLinkedQueue[SplitRequest]()
    def wants(key: PoolKey): Boolean                             = true
    def decide(request: SplitRequest): IO[Option[SplitDecision]] =
      IO(asked.add(request)).as(answer)
    def learn(
        key: PoolKey,
        shape: Option[String],
        status: String,
        durationMs: Long,
        decision: SplitDecision
    ): Unit = learned.add((shape, status, decision)): Unit
  }

  /** A run that sends `Combine` as its final stage, as the caller under [[Directive]] and with
    * `interrupt` as its interrupt, and answers with it, or answers `result`.
    */
  private final class StubRunner(
      result: EngineRunRequest => IO[SplitRunResult[Nothing]],
      combines: Boolean = false
  ) extends EngineRunning {
    val requests  = new ConcurrentLinkedQueue[EngineRunRequest]()
    val interrupt = Deferred.unsafe[IO, Unit]
    def run[A](
        request: EngineRunRequest,
        finalStage: EngineRunning.FinalStage[A]
    ): IO[SplitRunResult[A]] =
      IO(requests.add(request)) *> {
        if combines then
          finalStage(request.preferred, Combine, request.principal.forStage(Directive), interrupt)
            .map {
              case NodeOutcome.Ok(value, latency, close) =>
                SplitRunResult.Answered(value, close, request.preferred, latency, Record)
              case _ => SplitRunResult.Rerun(EngineReasons.TaskFailed, Record)
            }
        else result(request)
      }
  }

  private def buildSupervisor(tracker: NodeLoadTracker, nodes: Int): PoolSupervisor = {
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
    // The router's tracker: the pick reads the loads the router's slots write.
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
    sup.createPool(poolKey, RoleDistribution(0, 0, nodes)).unsafeRunSync()
    sup
  }

  private final case class Setup(
      router: FlightSqlRouter,
      journal: EventJournal,
      store: RecordingTelemetryStore,
      sup: PoolSupervisor,
      sent: ConcurrentLinkedQueue[String],
      tracker: NodeLoadTracker,
      /** The interrupt of each statement sent with one: a run's final stage. */
      interrupts: ConcurrentLinkedQueue[DeferredSource[IO, Unit]]
  )

  private def setup(
      decisions: SplitDecisions,
      runner: EngineRunning,
      nodes: Int = 1,
      answer: () => QuackResponse = () => TestArrow.okResponse(),
      guard: ai.starlake.quack.edge.policy.ProtectedWriteGuard =
        ai.starlake.quack.edge.policy.ProtectedWriteGuard.disabled,
      history: StatementHistoryStore = new StatementHistoryStore()
  ): Setup = {
    val tracker    = new NodeLoadTracker(unchecked = NodeLoadTracker.Unchecked.Routed)
    val sup        = buildSupervisor(tracker, nodes)
    val store      = new RecordingTelemetryStore
    val journal    = new EventJournal(store)
    val sent       = new ConcurrentLinkedQueue[String]()
    val interrupts = new ConcurrentLinkedQueue[DeferredSource[IO, Unit]]()
    val client     = new QuackHttpClient(TestArrow.sharedAllocator) {
      override def query(
          endpoint: String,
          token: String,
          sql: String,
          session: Option[String],
          authorize: () => String
      ) = IO(sent.add(sql)) *> IO.pure(answer())
      override def queryInterruptible(
          endpoint: String,
          token: String,
          sql: String,
          authorize: () => String,
          interrupt: DeferredSource[IO, Unit]
      ) = IO(interrupts.add(interrupt)) *> query(endpoint, token, sql, None, authorize)
    }
    val adapter =
      new QuackHttpAdapter(client, tracker, ai.starlake.quack.edge.authz.NodeKeys.ephemeral())
    val router = new FlightSqlRouter(
      sup,
      new SessionRegistry,
      tracker,
      adapter,
      history = history,
      journal = journal,
      metadataFilterRewriter = new MetadataFilterRewriter(enabled = true),
      protectedWriteGuard = guard,
      splitDecisions = decisions,
      splitRunner = runner
    )
    Setup(router, journal, store, sup, sent, tracker, interrupts)
  }

  private def onlyRow(s: Setup): StatementEvent = {
    s.journal.drainNow()
    val rows = s.store.searchStatements(StatementQuery())
    rows should have size 1
    rows.head.event
  }

  "FlightSqlRouter's engine run" should
    "answer a split statement with the run's final stage, recorded as an engine run" in {
      val decisions = new StubDecisions(Some(Decision))
      val runner    = new StubRunner(_ => IO.never, combines = true)
      val s         = setup(decisions, runner)
      val routed    = s.router.execute("run-1", "alice", poolKey, Sql).unsafeRunSync()
      routed.isRight shouldBe true
      s.sent.asScala.toList shouldBe List(Combine)
      s.router.registry.list() should have size 1
      routed.toOption.get.close()
      s.router.registry.list() shouldBe empty
      val e = onlyRow(s)
      e.status shouldBe "ok"
      e.runMode shouldBe EngineRun.RunMode
      e.fragments shouldBe Some(2)
      e.tasks shouldBe Record.tasks
      e.computeMs shouldBe Some(100L)
      e.splitReason shouldBe None
      e.bytesRead shouldBe Some(2L << 30)
      e.nodeId shouldBe routed.toOption.get.nodeId
      decisions.learned shouldBe empty
    }

  it should "hand the run's interrupt to the node call of its final stage, and to no other" in {
    val runner = new StubRunner(_ => IO.never, combines = true)
    val s      = setup(new StubDecisions(Some(Decision)), runner)
    s.router.execute("run-i", "alice", poolKey, Sql).unsafeRunSync().foreach(_.close())
    s.sent.asScala.toList shouldBe List(Combine)
    s.interrupts.asScala.toList.map(_ eq runner.interrupt) shouldBe List(true)
    // A statement that does not split goes out with none.
    val one = setup(new StubDecisions(None), new StubRunner(_ => IO.never))
    one.router.execute("run-j", "alice", poolKey, Sql).unsafeRunSync().foreach(_.close())
    one.sent.asScala.toList should have size 1
    one.interrupts shouldBe empty
  }

  it should "rerun the statement as written on the picked node after a run that ended before its first byte" in {
    val decisions = new StubDecisions(Some(Decision))
    val runner    =
      new StubRunner(_ => IO.pure(SplitRunResult.Rerun(EngineReasons.TaskFailed, Record)))
    val s = setup(decisions, runner)
    s.router.execute("run-2", "alice", poolKey, Sql).unsafeRunSync().isRight shouldBe true
    s.sent.asScala.toList should have size 1
    s.sent.asScala.head should include(Sql)
    s.sent.asScala.head should not include Combine
    val e = onlyRow(s)
    e.status shouldBe "ok"
    e.runMode shouldBe EngineRun.RerunMode
    e.splitReason shouldBe Some(EngineReasons.TaskFailed)
    e.fragments shouldBe Some(2)
    e.tasks shouldBe Record.tasks
    e.computeMs shouldBe Some(100L + e.durationMs)
    decisions.learned.asScala.toList.map(l => (l._2, l._3.reason)) shouldBe
      List(("ok", EngineReasons.TaskFailed))
  }

  it should "run the statement on the picked node with the run's reason when no fragment launched" in {
    val decisions = new StubDecisions(Some(Decision))
    val runner    = new StubRunner(_ => IO.pure(SplitRunResult.NotStarted(SplitDecider.NodesBusy)))
    val s         = setup(decisions, runner)
    s.router.execute("run-3", "alice", poolKey, Sql).unsafeRunSync().isRight shouldBe true
    val e = onlyRow(s)
    e.runMode shouldBe "one_node"
    e.splitReason shouldBe Some(SplitDecider.NodesBusy)
    e.tasks shouldBe Nil
    e.computeMs shouldBe None
  }

  it should "run on one node under the decision's own reason when no runner is wired" in {
    val s = setup(new StubDecisions(Some(Decision)), EngineRunning.Off)
    s.router.execute("run-4", "alice", poolKey, Sql).unsafeRunSync().isRight shouldBe true
    val e = onlyRow(s)
    e.runMode shouldBe "one_node"
    e.splitReason shouldBe Some(SplitDecision.WouldSplit)
  }

  it should "hand the run the caller, the pool's USE, the facts call's text, its shape and the decision" in {
    val runner    = new StubRunner(_ => IO.pure(SplitRunResult.NotStarted(SplitDecider.NodesBusy)))
    val decisions = new StubDecisions(Some(Decision))
    val s         = setup(decisions, runner)
    s.router.execute("run-5", "alice", poolKey, Sql).unsafeRunSync().isRight shouldBe true
    val r = runner.requests.asScala.toList match
      case List(one) => one
      case other     => fail(s"asked ${other.size} times")
    r.user shouldBe "alice"
    r.principal.system shouldBe false
    r.poolKey shouldBe poolKey
    r.preferred.poolKey shouldBe poolKey
    r.use shouldBe s.sup.get(poolKey).flatMap(FlightSqlRouter.usePath).map(p => s"USE $p")
    r.shape shouldBe ShapeFingerprint.of(Sql)
    r.decision shouldBe Decision
    r.planned shouldBe Plan
    r.sql shouldBe Sql
    // The writer binds the run's text as the system principal, with no parse screen and no verdict
    // (plan 3): it must be the text the decider's facts call sent as the caller.
    decisions.asked.asScala.toList.map(_.sql) shouldBe List(r.sql)
    r.slot.nodeId shouldBe r.preferred.nodeId
    // Given back by the send that answered the statement on its node, the run having not started.
    r.slot.open shouldBe false
  }

  it should "stop the run when the statement is killed, and answer it killed" in {
    val runner   = new StubRunner(r => r.killed.as(SplitRunResult.Killed(Record)))
    val s        = setup(new StubDecisions(Some(Decision)), runner)
    val fiber    = s.router.execute("run-6", "alice", poolKey, Sql).start.unsafeRunSync()
    val deadline = System.nanoTime() + 5_000_000_000L
    // The statement's one entry, held from its decision to the run's end.
    while runner.requests.isEmpty && System.nanoTime() < deadline do Thread.sleep(10)
    val running = s.router.registry.list()
    running should have size 1
    s.router.registry.kill(running.head.id).isDefined shouldBe true
    fiber.joinWithNever.unsafeRunSync() shouldBe
      Left(RouterFailure.AccessDenied(FlightSqlRouter.KilledReason))
    s.sent.isEmpty shouldBe true
    val e = onlyRow(s)
    e.status shouldBe "permanent"
    e.runMode shouldBe EngineRun.RunMode
    val id = s.sup.snapshot(poolKey).get.nodes.head.nodeId
    s.tracker.snapshot(id).inFlight shouldBe 0
  }

  it should "hold the statement's slot on its node from the pick, so a statement picked while it is decided goes to another" in {
    val gate      = cats.effect.Deferred.unsafe[IO, Unit]
    val decisions = new StubDecisions(None) {
      override def decide(request: SplitRequest): IO[Option[SplitDecision]] =
        IO.defer {
          asked.add(request)
          if asked.size == 1 then gate.get.as(Option.empty[SplitDecision])
          else IO.pure(Option.empty[SplitDecision])
        }
    }
    val s        = setup(decisions, EngineRunning.Off, nodes = 2)
    val first    = s.router.execute("slot-1", "alice", poolKey, Sql).start.unsafeRunSync()
    val deadline = System.nanoTime() + 5_000_000_000L
    while decisions.asked.isEmpty && System.nanoTime() < deadline do Thread.sleep(10)
    val picked = decisions.asked.peek().node.nodeId
    // The decision reads the pick's snapshot, taken before the slot: its node counts idle there.
    decisions.asked.peek().snapshot.loadOf(picked).idle shouldBe true
    s.tracker.snapshot(picked).inFlight shouldBe 1
    val second = s.router.execute("slot-2", "alice", poolKey, Sql).unsafeRunSync().toOption.get
    second.nodeId should not be picked
    second.close()
    gate.complete(()).unsafeRunSync()
    val answered = first.joinWithNever.unsafeRunSync().toOption.get
    answered.nodeId shouldBe picked
    answered.close()
    val ids = s.sup.snapshot(poolKey).get.nodes.map(_.nodeId)
    ids.map(id => s.tracker.snapshot(id).inFlight) shouldBe List(0, 0)
    ids.map(id => s.tracker.snapshot(id).totalServed).sum shouldBe 2L
  }

  it should "list the statement while it is decided, and end it there as killed when an admin kills it" in {
    val gate      = cats.effect.Deferred.unsafe[IO, Unit]
    val decisions = new StubDecisions(Some(Decision)) {
      override def decide(request: SplitRequest): IO[Option[SplitDecision]] =
        IO(asked.add(request)) *> gate.get.as(Some(Decision))
    }
    val runner   = new StubRunner(_ => IO.never, combines = true)
    val s        = setup(decisions, runner)
    val fiber    = s.router.execute("decide-1", "alice", poolKey, Sql).start.unsafeRunSync()
    val deadline = System.nanoTime() + 5_000_000_000L
    while decisions.asked.isEmpty && System.nanoTime() < deadline do Thread.sleep(10)
    // Decided for 200 ms at least before the kill, which the row's duration counts (M14b.2).
    Thread.sleep(200)
    val deciding = s.router.registry.list()
    deciding should have size 1
    deciding.head.user shouldBe "alice"
    s.router.registry.kill(deciding.head.id).isDefined shouldBe true
    fiber.joinWithNever.unsafeRunSync() shouldBe
      Left(RouterFailure.AccessDenied(FlightSqlRouter.KilledReason))
    runner.requests.isEmpty shouldBe true
    s.sent.isEmpty shouldBe true
    s.router.registry.list() shouldBe empty
    val e = onlyRow(s)
    e.status shouldBe "permanent"
    e.error shouldBe Some(FlightSqlRouter.KilledReason)
    e.durationMs should be >= 200L
    val id = s.sup.snapshot(poolKey).get.nodes.head.nodeId
    s.tracker.snapshot(id).inFlight shouldBe 0
    gate.complete(()).unsafeRunSync()
  }

  it should "give the slot back when the decision fails or the statement is cancelled while decided, and book a combine's answer on it once" in {
    def load(s: Setup): (Int, Long) = {
      val id = s.sup.snapshot(poolKey).get.nodes.head.nodeId
      (s.tracker.snapshot(id).inFlight, s.tracker.snapshot(id).totalServed)
    }
    val failing = setup(
      new StubDecisions(None) {
        override def decide(request: SplitRequest): IO[Option[SplitDecision]] =
          IO.raiseError(new RuntimeException("planning failed"))
      },
      EngineRunning.Off
    )
    failing.router.execute("slot-3", "alice", poolKey, Sql).unsafeRunSync().toOption.get.close()
    load(failing) shouldBe ((0, 1L))
    val hanging = setup(
      new StubDecisions(None) {
        override def decide(request: SplitRequest): IO[Option[SplitDecision]] = IO.never
      },
      EngineRunning.Off
    )
    hanging.router
      .execute("slot-4", "alice", poolKey, Sql)
      .timeoutTo(200.millis, IO.pure(Left(RouterFailure.Internal("cancelled"))))
      .unsafeRunSync()
    load(hanging) shouldBe ((0, 0L))
    hanging.sent.isEmpty shouldBe true
    val combined =
      setup(new StubDecisions(Some(Decision)), new StubRunner(_ => IO.never, combines = true))
    combined.router.execute("slot-5", "alice", poolKey, Sql).unsafeRunSync().toOption.get.close()
    load(combined) shouldBe ((0, 1L))
  }

  /** A reader whose first batch fails as a node's error does past the first byte, quoting
    * `message`.
    */
  private def failingReader(message: String): ArrowReader =
    new ArrowReader(TestArrow.sharedAllocator) {
      override def loadNextBatch(): Boolean          = throw QuackWireError.Permanent(message)
      override def bytesRead(): Long                 = 0L
      override protected def closeReadSource(): Unit = ()
      override protected def readSchema(): Schema    = new Schema(java.util.List.of())
    }

  it should "withhold DuckDB's excerpt of the final stage from an error past its first byte, whoever the caller" in {
    val message =
      "Invalid Input Error: overflow\nLINE 1: SELECT * FROM qod_combined\n                      ^"
    val s = setup(
      new StubDecisions(Some(Decision)),
      new StubRunner(_ => IO.never, combines = true),
      answer = () => QuackResponse.Ok(failingReader(message), 1L, () => ())
    )
    // alice holds no policy: a statement of her own keeps its excerpt; the final stage's text,
    // sent as her under its stage directive, is the writer's.
    val routed = s.router.execute("excerpt-1", "alice", poolKey, Sql).unsafeRunSync().toOption.get
    val thrown = intercept[QuackWireError.Permanent](routed.rows.loadNextBatch())
    thrown.getMessage shouldBe "Invalid Input Error: overflow"
    routed.close()
  }

  /** Waits for the run to be asked, then kills the statement's one listed entry: the run's own. */
  private def killTheRun(s: Setup, asked: () => Boolean): Unit = {
    val deadline = System.nanoTime() + 5_000_000_000L
    while !asked() && System.nanoTime() < deadline do Thread.sleep(10)
    asked() shouldBe true
    val running = s.router.registry.list()
    running should have size 1
    s.router.registry.kill(running.head.id).isDefined shouldBe true
  }

  private def inFlight(s: Setup): Int =
    s.tracker.snapshot(s.sup.snapshot(poolKey).get.nodes.head.nodeId).inFlight

  private val Killed = Left(RouterFailure.AccessDenied(FlightSqlRouter.KilledReason))

  // History of a statement killed as its run ended (decision 11): a run that ended before its
  // first byte keeps its run and its reason, one that never launched reads one node with its
  // reason. Each run lasts 200 ms at least, which its row's duration counts (M14b.2).
  List(
    (
      "a run that ended before its first byte",
      (r: EngineRunRequest) =>
        IO.sleep(200.millis) *> r.killed.as(
          SplitRunResult.Rerun(EngineReasons.ExchangeIncomplete, Record)
        ),
      EngineRun.RunMode,
      Record.tasks,
      Some(EngineReasons.ExchangeIncomplete)
    ),
    (
      "a run that never launched",
      (r: EngineRunRequest) =>
        IO.sleep(200.millis) *> r.killed.as(SplitRunResult.NotStarted(SplitDecider.NodesBusy)),
      "one_node",
      Nil,
      Some(SplitDecider.NodesBusy)
    )
  ).foreach { (what, answer, mode, tasks, reason) =>
    it should s"never run a killed statement on one node after $what" in {
      val runner = new StubRunner(answer)
      val s      = setup(new StubDecisions(Some(Decision)), runner)
      val fiber  = s.router.execute("kill-rerun", "alice", poolKey, Sql).start.unsafeRunSync()
      killTheRun(s, () => !runner.requests.isEmpty)
      fiber.joinWithNever.timeout(5.seconds).unsafeRunSync() shouldBe Killed
      s.sent.isEmpty shouldBe true
      s.router.registry.list() shouldBe empty
      val e = onlyRow(s)
      e.status shouldBe "permanent"
      e.error shouldBe Some(FlightSqlRouter.KilledReason)
      e.runMode shouldBe mode
      e.tasks shouldBe tasks
      e.splitReason shouldBe reason
      e.durationMs should be >= 200L
      inFlight(s) shouldBe 0
    }
  }

  it should "record a statement killed at the writer as run on one node, with no task" in {
    val runner = new StubRunner(r => r.killed.as(SplitRunResult.Killed(SplitRecord(0, Nil))))
    val s      = setup(new StubDecisions(Some(Decision)), runner)
    val fiber  = s.router.execute("kill-writer", "alice", poolKey, Sql).start.unsafeRunSync()
    killTheRun(s, () => !runner.requests.isEmpty)
    fiber.joinWithNever.timeout(5.seconds).unsafeRunSync() shouldBe Killed
    s.sent.isEmpty shouldBe true
    val e = onlyRow(s)
    e.status shouldBe "permanent"
    e.runMode shouldBe "one_node"
    e.fragments shouldBe None
    e.tasks shouldBe Nil
    e.computeMs shouldBe None
    // Not the decision's would_split: the statement never ran, split or not (decision 11).
    e.splitReason shouldBe None
  }

  it should "close a run's answer once when the statement is cancelled as the run answers, so its caller can split again" in {
    val callers = new SplitCallers
    val closes  = new AtomicInteger(0)
    val started = cats.effect.Deferred.unsafe[IO, EngineRunRequest]
    val gate    = cats.effect.Deferred.unsafe[IO, Unit]
    // A run that answers whatever happens once it holds the caller: as the real one does when a
    // cancel lands during its combine. Its answer's close gives the caller back.
    val runner = new EngineRunning {
      def run[A](
          r: EngineRunRequest,
          finalStage: EngineRunning.FinalStage[A]
      ): IO[SplitRunResult[A]] =
        IO.uncancelable { _ =>
          IO(callers.acquire(r.poolKey.tenant, r.user)) *> started.complete(r) *>
            IO.race(r.killed, gate.get) *> finalStage(
              r.preferred,
              Combine,
              r.principal.forStage(Directive),
              Deferred.unsafe[IO, Unit]
            ).map {
              case NodeOutcome.Ok(value, latency, close) =>
                val closeAll: () => Unit = () => {
                  closes.incrementAndGet()
                  close()
                  callers.release(r.poolKey.tenant, r.user)
                }
                SplitRunResult.Answered(value, closeAll, r.preferred, latency, Record)
              case _ => SplitRunResult.Rerun(EngineReasons.TaskFailed, Record)
            }
        }
    }
    val s      = setup(new StubDecisions(Some(Decision)), runner)
    val fiber  = s.router.execute("cancel-1", "alice", poolKey, Sql).start.unsafeRunSync()
    val r      = started.get.timeout(5.seconds).unsafeRunSync()
    val cancel = fiber.cancel.start.unsafeRunSync()
    // The cancel reaches the run as its kill signal; a run that answers anyway hands its answer
    // back, closed by the router.
    r.killed.timeoutTo(500.millis, IO.unit).unsafeRunSync()
    gate.complete(()).unsafeRunSync()
    cancel.joinWithNever.timeout(5.seconds).unsafeRunSync()
    closes.get shouldBe 1
    callers.acquire(poolKey.tenant, "alice") shouldBe true
    s.router.registry.list() shouldBe empty
    inFlight(s) shouldBe 0
  }

  it should "answer killed a statement killed just as its decision answers, sending nothing" in {
    val router    = new AtomicReference[FlightSqlRouter]()
    val decisions = new StubDecisions(Some(Decision)) {
      override def decide(request: SplitRequest): IO[Option[SplitDecision]] =
        IO {
          asked.add(request)
          val registry = router.get.registry
          registry.list().foreach(a => registry.kill(a.id))
          Some(Decision)
        }
    }
    val runner = new StubRunner(_ => IO.never, combines = true)
    val s      = setup(decisions, runner)
    router.set(s.router)
    s.router.execute("decide-kill", "alice", poolKey, Sql).unsafeRunSync() shouldBe Killed
    runner.requests.isEmpty shouldBe true
    s.sent.isEmpty shouldBe true
    s.router.registry.list() shouldBe empty
    inFlight(s) shouldBe 0
  }

  it should "close, never stream, a run's answer whose statement was killed while it combined" in {
    val router = new AtomicReference[FlightSqlRouter]()
    val closes = new AtomicInteger(0)
    val runner = new EngineRunning {
      def run[A](
          r: EngineRunRequest,
          finalStage: EngineRunning.FinalStage[A]
      ): IO[SplitRunResult[A]] =
        finalStage(r.preferred, Combine, r.principal.forStage(Directive), Deferred.unsafe[IO, Unit])
          .flatMap {
            case NodeOutcome.Ok(value, latency, close) =>
              IO {
                val registry = router.get.registry
                registry.list().foreach(a => registry.kill(a.id))
                val closeAll: () => Unit = () => { closes.incrementAndGet(); close() }
                SplitRunResult.Answered(value, closeAll, r.preferred, latency, Record)
              }
            case _ => IO.pure(SplitRunResult.Rerun(EngineReasons.TaskFailed, Record))
          }
    }
    val s = setup(new StubDecisions(Some(Decision)), runner)
    router.set(s.router)
    s.router.execute("combine-kill", "alice", poolKey, Sql).unsafeRunSync() shouldBe Killed
    closes.get shouldBe 1
    s.sent.asScala.toList shouldBe List(Combine)
    s.router.registry.list() shouldBe empty
    val e = onlyRow(s)
    e.status shouldBe "permanent"
    e.error shouldBe Some(FlightSqlRouter.KilledReason)
    e.runMode shouldBe EngineRun.RunMode
    e.tasks shouldBe Record.tasks
    e.splitReason shouldBe None
    inFlight(s) shouldBe 0
  }

  it should "take no slot for a statement inside a client transaction, and never split it" in {
    val tracker   = new AtomicReference[NodeLoadTracker]()
    val loads     = new ConcurrentLinkedQueue[Int]()
    val decisions = new StubDecisions(Some(Decision)) {
      override def decide(request: SplitRequest): IO[Option[SplitDecision]] =
        IO {
          asked.add(request)
          loads.add(tracker.get.snapshot(request.node.nodeId).inFlight)
          Some(Decision)
        }
    }
    val runner = new StubRunner(_ => IO.never, combines = true)
    val s      = setup(decisions, runner)
    tracker.set(s.tracker)
    val nodeId = s.sup.snapshot(poolKey).get.nodes.head.nodeId
    s.router.sessions.open("tx-1", "alice", poolKey)
    s.router.sessions.onStatement("tx-1", ai.starlake.quack.model.StatementKind.Begin, nodeId)
    val routed = s.router.execute("tx-1", "alice", poolKey, Sql).unsafeRunSync().toOption.get
    routed.close()
    decisions.asked.asScala.toList.map(_.txOpen) shouldBe List(true)
    loads.asScala.toList shouldBe List(0)
    runner.requests.isEmpty shouldBe true
    s.sent.asScala.toList should have size 1
    s.sent.asScala.head should include(Sql)
    onlyRow(s).runMode shouldBe "one_node"
    inFlight(s) shouldBe 0
  }

  it should "hand a policy holder's statement to the run as written, the node judging each of its tasks" in {
    val runner = new StubRunner(_ => IO.pure(SplitRunResult.NotStarted(SplitDecider.NodesBusy)))
    val guard  = new ai.starlake.quack.edge.policy.ProtectedWriteGuard(
      new ai.starlake.quack.edge.cls.ColumnCatalog.MapCatalog(),
      clsEnabled = true,
      rlsEnabled = true
    )
    val s    = setup(new StubDecisions(Some(Decision)), runner, guard = guard)
    val mask = ai.starlake.quack.ondemand.state
      .RoleColumnPolicy("cp-1", "r-1", "*", "*", "t", "v", "mask", Some("'***'"))
    val eff = ai.starlake.quack.ondemand.rbac.EffectiveSet(
      ai.starlake.quack.ondemand.state
        .RbacUser("u-1", Some(poolKey.tenant), "alice", kind = "user"),
      Nil,
      Nil,
      Nil,
      Nil,
      List(mask)
    )
    s.router
      .execute("guard-1", "alice", poolKey, Sql, effectiveSet = Some(eff))
      .unsafeRunSync()
      .isRight shouldBe true
    val r = runner.requests.asScala.toList match
      case List(one) => one
      case other     => fail(s"asked ${other.size} times")
    // No gateway check of its own: a stage task's reads at the pin are the node's to refuse
    // (task_refused, then a rerun on one node).
    r.sql shouldBe Sql
    r.principal.name shouldBe "alice"
  }

  it should "keep only a policy holder's run mode and compute time in history" in {
    val mask = ai.starlake.quack.ondemand.state
      .RoleColumnPolicy("cp-1", "r-1", "*", "*", "t", "v", "mask", Some("'***'"))
    val holder = ai.starlake.quack.ondemand.rbac.EffectiveSet(
      ai.starlake.quack.ondemand.state
        .RbacUser("u-1", Some(poolKey.tenant), "alice", kind = "user"),
      Nil,
      Nil,
      Nil,
      Nil,
      List(mask)
    )
    val plain = holder.copy(columnPolicies = Nil)
    def guard = new ai.starlake.quack.edge.policy.ProtectedWriteGuard(
      new ai.starlake.quack.edge.cls.ColumnCatalog.MapCatalog(),
      clsEnabled = true,
      rlsEnabled = true
    )
    List(
      ("answered", new StubRunner(_ => IO.never, combines = true), EngineRun.RunMode, 100L),
      (
        "rerun",
        new StubRunner(_ => IO.pure(SplitRunResult.Rerun(EngineReasons.TaskFailed, Record))),
        EngineRun.RerunMode,
        100L
      )
    ).foreach { (what, runner, mode, taskMs) =>
      withClue(what) {
        val s      = setup(new StubDecisions(Some(Decision)), runner, guard = guard)
        val routed = s.router
          .execute(s"policy-$what", "alice", poolKey, Sql, effectiveSet = Some(holder))
          .unsafeRunSync()
        routed.toOption.get.close()
        runner.requests.asScala.toList.map(_.shapeShown) shouldBe List(false)
        val e = onlyRow(s)
        e.runMode shouldBe mode
        e.fragments shouldBe None
        e.tasks shouldBe Nil
        e.bytesRead shouldBe None
        e.computeMs.getOrElse(0L) should be >= taskMs
      }
    }
    val runner = new StubRunner(_ => IO.never, combines = true)
    val s      = setup(new StubDecisions(Some(Decision)), runner, guard = guard)
    s.router
      .execute("policy-none", "alice", poolKey, Sql, effectiveSet = Some(plain))
      .unsafeRunSync()
      .toOption
      .get
      .close()
    runner.requests.asScala.toList.map(_.shapeShown) shouldBe List(true)
    val e = onlyRow(s)
    e.fragments shouldBe Some(2)
    e.bytesRead shouldBe Decision.bytesRead
  }

  // One registry entry from the decision to the call that answers (decision 11): a kill between
  // two stages finds the statement, and the next stage then sends nothing.
  List(
    ("a run that ended before its first byte", Some(Decision), Some(EngineReasons.TaskFailed)),
    ("a run that never launched", Some(Decision), None),
    ("a decision that does not split", None, None)
  ).foreach { (what, decision, rerun) =>
    it should s"keep the statement's one registry entry from its decision to its send after $what" in {
      val router                      = new AtomicReference[FlightSqlRouter]()
      val seen                        = new ConcurrentLinkedQueue[(String, List[String])]()
      def listed(stage: String): Unit =
        seen.add(stage -> router.get.registry.list().map(_.id)): Unit
      val decisions = new StubDecisions(decision) {
        override def decide(request: SplitRequest): IO[Option[SplitDecision]] =
          IO { asked.add(request); listed("decide"); decision }
      }
      val runner = new StubRunner(_ =>
        IO {
          listed("run")
          rerun.fold(SplitRunResult.NotStarted(SplitDecider.NodesBusy))(
            SplitRunResult.Rerun(_, Record)
          )
        }
      )
      val s = setup(
        decisions,
        runner,
        answer = () => { listed("send"); TestArrow.okResponse() }
      )
      router.set(s.router)
      val routed = s.router.execute("one-entry", "alice", poolKey, Sql).unsafeRunSync().toOption.get
      listed("answered")
      routed.close()
      val stages = seen.asScala.toList
      stages.map(_._1) shouldBe
        (List("decide") ++ decision.map(_ => "run") ++ List("send", "answered"))
      stages.map(_._2).distinct match
        case List(List(_)) => ()
        case other         => fail(s"not one entry throughout: $other")
      s.router.registry.list() shouldBe empty
    }
  }

  /** Requests `fiber`'s cancel on this thread, so it is set before the test goes on (the fiber
    * runs, so it is acted on at the fiber's next step); the rest of the cancel, the wait for the
    * fiber's end, is returned.
    */
  private def cancelNow[A](fiber: FiberIO[A]): IO[Unit] =
    fiber.cancel.syncStep(Int.MaxValue).unsafeRunSync() match
      case Left(rest) => rest
      case Right(_)   => IO.unit

  /** A history store holding its first row, the router's record of the statement's answer, until
    * `gate` opens, once `entered` says it holds it: the answer is built and not yet out of the
    * router, whose next step then sees a cancel requested meanwhile. (Past the StatementExecuted
    * event only plain continuations remain in the router, so a cancel requested there takes effect
    * in the door's frame, which closes the answer itself: QuackFrontDoorSpec.)
    */
  private def holding(entered: CountDownLatch, gate: CountDownLatch): StatementHistoryStore = {
    val armed = new AtomicBoolean(true)
    new StatementHistoryStore(serverOf = _ => {
      if armed.getAndSet(false) then
        entered.countDown()
        gate.await(5, TimeUnit.SECONDS)
      None
    })
  }

  it should "close a run's answer once when the statement is cancelled on its way out of the router, so its caller can split again" in {
    val callers = new SplitCallers
    val closes  = new AtomicInteger(0)
    val runner  = new EngineRunning {
      def run[A](
          r: EngineRunRequest,
          finalStage: EngineRunning.FinalStage[A]
      ): IO[SplitRunResult[A]] =
        IO(callers.acquire(r.poolKey.tenant, r.user)) *> finalStage(
          r.preferred,
          Combine,
          r.principal.forStage(Directive),
          Deferred.unsafe[IO, Unit]
        ).map {
          case NodeOutcome.Ok(value, latency, close) =>
            val closeAll: () => Unit = () => {
              closes.incrementAndGet()
              close()
              callers.release(r.poolKey.tenant, r.user)
            }
            SplitRunResult.Answered(value, closeAll, r.preferred, latency, Record)
          case _ => SplitRunResult.Rerun(EngineReasons.TaskFailed, Record)
        }
    }
    val entered = new CountDownLatch(1)
    val gate    = new CountDownLatch(1)
    val s       = setup(new StubDecisions(Some(Decision)), runner, history = holding(entered, gate))
    val fiber   = s.router.execute("handed-1", "alice", poolKey, Sql).start.unsafeRunSync()
    entered.await(3, TimeUnit.SECONDS) shouldBe true
    // The run answered and the router records it: the answer is no caller's yet.
    closes.get shouldBe 0
    val rest = cancelNow(fiber)
    gate.countDown()
    rest.timeout(5.seconds).unsafeRunSync()
    closes.get shouldBe 1
    callers.acquire(poolKey.tenant, "alice") shouldBe true
    s.router.registry.list() shouldBe empty
    inFlight(s) shouldBe 0
  }

  it should "close a statement's answer on one node when it is cancelled on its way out of the router" in {
    val closes  = new AtomicInteger(0)
    val entered = new CountDownLatch(1)
    val gate    = new CountDownLatch(1)
    val s       = setup(
      new StubDecisions(None),
      EngineRunning.Off,
      answer = () =>
        QuackResponse.Ok(TestArrow.oneRowReader(), 5L, () => { closes.incrementAndGet(); () }),
      history = holding(entered, gate)
    )
    val fiber = s.router.execute("handed-2", "alice", poolKey, Sql).start.unsafeRunSync()
    entered.await(3, TimeUnit.SECONDS) shouldBe true
    s.router.registry.list() should have size 1
    val rest = cancelNow(fiber)
    gate.countDown()
    rest.timeout(5.seconds).unsafeRunSync()
    closes.get shouldBe 1
    s.router.registry.list() shouldBe empty
    inFlight(s) shouldBe 0
  }

  it should "close a stamped write's answer on the retry node, sending no COMMIT, when it is cancelled on its way out of the router" in {
    val closes  = new AtomicInteger(0)
    val commits = new AtomicInteger(0)
    val calls   = new AtomicInteger(0)
    val entered = new CountDownLatch(1)
    val gate    = new CountDownLatch(1)
    val s       = setup(new StubDecisions(None), EngineRunning.Off, nodes = 2)
    // A stamped write's answer as the client builds it: its close COMMITs unless it was disarmed.
    val armed             = new AtomicBoolean(true)
    val answer            = new CommitOnClose { def disarm(): Unit = armed.set(false) }
    val close: () => Unit = () => {
      closes.incrementAndGet()
      if armed.getAndSet(false) then commits.incrementAndGet()
      ()
    }
    // The first node fails before sending; the retry node answers at the end of a masked region,
    // as a real node call does (the client's hand-over, the load tracker's bookkeeping), so the
    // cancel requested meanwhile is seen only once the router holds the answer.
    val send: FlightSqlRouter.NodeSend[CommitOnClose] = (_, _, _, _, _, _) =>
      if calls.getAndIncrement() == 0 then
        IO.pure(NodeOutcome.Transient("no connection", 1L, notSent = true))
      else
        IO.uncancelable(_ =>
          IO {
            entered.countDown()
            gate.await(5, TimeUnit.SECONDS)
          } *> IO.pure(NodeOutcome.Ok(answer, 5L, close))
        )
    val fiber = s.router
      .executeWith(
        "handed-retry",
        "alice",
        poolKey,
        Sql,
        None,
        send,
        purpose = ai.starlake.quack.edge.authz.DecidePurpose.Live
      )
      .start
      .unsafeRunSync()
    entered.await(3, TimeUnit.SECONDS) shouldBe true
    val rest = cancelNow(fiber)
    gate.countDown()
    rest.timeout(5.seconds).unsafeRunSync()
    calls.get shouldBe 2
    closes.get shouldBe 1
    commits.get shouldBe 0
    s.router.registry.list() shouldBe empty
  }

  /** A stamped write's answer as the client builds it (`QuackHttpClient.queryStamped`): its close
    * COMMITs, counted in `commits`, unless it was disarmed first.
    */
  private def stampedAnswer(commits: AtomicInteger): QuackResponse =
    val armed  = new AtomicBoolean(true)
    val reader = new ArrowReader(TestArrow.sharedAllocator) with CommitOnClose {
      def disarm(): Unit                             = armed.set(false)
      override def loadNextBatch(): Boolean          = false
      override def bytesRead(): Long                 = 0L
      override protected def closeReadSource(): Unit =
        if armed.getAndSet(false) then commits.incrementAndGet()
      override protected def readSchema(): Schema = new Schema(java.util.List.of())
    }
    QuackResponse.Ok(reader, 5L, () => reader.close())

  it should "roll a stamped write's answer back on its first node, sending no COMMIT, when it is cancelled on its way out of the router" in {
    val commits = new AtomicInteger(0)
    val entered = new CountDownLatch(1)
    val gate    = new CountDownLatch(1)
    val s       = setup(
      new StubDecisions(None),
      EngineRunning.Off,
      answer = () => stampedAnswer(commits),
      history = holding(entered, gate)
    )
    val fiber = s.router.execute("handed-3", "alice", poolKey, Sql).start.unsafeRunSync()
    entered.await(3, TimeUnit.SECONDS) shouldBe true
    val rest = cancelNow(fiber)
    gate.countDown()
    rest.timeout(5.seconds).unsafeRunSync()
    commits.get shouldBe 0
    s.router.registry.list() shouldBe empty
    inFlight(s) shouldBe 0
    // The same answer, taken by its caller, COMMITs at its close.
    val taken =
      setup(new StubDecisions(None), EngineRunning.Off, answer = () => stampedAnswer(commits))
    taken.router.execute("handed-4", "alice", poolKey, Sql).unsafeRunSync().toOption.get.close()
    commits.get shouldBe 1
  }
}
