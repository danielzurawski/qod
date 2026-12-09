package ai.starlake.quack.split.engine

import ai.starlake.quack.{EngineConfig, SplitConfig}
import ai.starlake.quack.edge.adapter.{
  EngineCell,
  NodeHold,
  NodeLoadTracker,
  NodeOutcome,
  SystemRows
}
import ai.starlake.quack.edge.authz.{ExchangeOpening, NodePrincipal, StageReceive, StageSender}
import ai.starlake.quack.model.{PoolKey, Role, RunningNode}
import ai.starlake.quack.observability.metrics.{EngineInstruments, SplitInstruments}
import ai.starlake.quack.ondemand.state.InMemorySplitPinStore
import ai.starlake.quack.ondemand.telemetry.StatementTask
import ai.starlake.quack.route.PoolSnapshot
import ai.starlake.quack.split.*
import cats.effect.IO
import cats.effect.kernel.DeferredSource
import cats.effect.unsafe.implicits.global
import ch.qos.logback.classic.Logger as LogbackLogger
import ch.qos.logback.classic.spi.ILoggingEvent
import ch.qos.logback.core.read.ListAppender
import io.micrometer.core.instrument.simple.SimpleMeterRegistry
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import org.slf4j.LoggerFactory

import java.time.Instant
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.atomic.AtomicLong
import scala.concurrent.duration.*
import scala.jdk.CollectionConverters.*

/** [[EngineRunner]] over fake nodes: what it claims, the order of its calls (writer, opens, tasks,
  * final stage, closes), the directives each task runs under, and how every end gives back the
  * nodes, the caller and the pin, closes every node and records what it taught.
  */
class EngineRunnerSpec extends AnyFlatSpec with Matchers:

  private val Key   = PoolKey("acme", "acme_lake", "bi")
  private val Sql   = "SELECT l_returnflag, sum(l_quantity) FROM lineitem GROUP BY 1"
  private val RunId = "0123456789abcdef0123456789abcdef"
  private val Alice =
    NodePrincipal("u-1", "alice", Some("acme"), superuser = false, system = false)

  // q01: stage 0 (8 tasks, any node) -> hash e0 (8 partitions) -> stage 1 (8 tasks, task t on node
  // t % N) -> gather e1 -> stage 2, the final stage, on the coordinator.
  private val Graph = ScheduleSpec.golden("q01")
  private val Facts = TpchStageGraphsSpec.facts("q01")

  // q03: stage 0 (5 tasks) -> broadcast e0 -> stage 1 (8 tasks), whose root is its aggregate's
  // partial -> gather e1 -> stage 2, the aggregate's final, on the coordinator. q01's gather e1 is
  // fed by a stage run whole, which the gather guard never judges.
  private val Partials      = ScheduleSpec.golden("q03")
  private val PartialsFacts = TpchStageGraphsSpec.facts("q03")

  private def node(i: Int): RunningNode =
    RunningNode(s"n$i", Key, Role.Dual, "127.0.0.1", 21900 + i, "tok", None, None, Instant.EPOCH)

  private val Decision = SplitDecision(
    SplitDecision.Split,
    SplitDecision.WouldSplit,
    Some("default_rate"),
    Some(4L << 30),
    None,
    pipelineBreaker = true
  )

  /** The writer's rows for `graph`: `S<stage>T<task>` for each task, in graph order. */
  private def written(graph: StageGraph): List[List[EngineCell]] =
    graph.stages.toList.flatMap(s =>
      (0 until s.tasks).map(t =>
        List(EngineCell.Num(s.id), EngineCell.Num(t), EngineCell.Text(s"S${s.id}T$t"))
      )
    )

  /** The writer's rows for [[Graph]]. */
  private val Written: List[List[EngineCell]] = written(Graph)

  /** What a task answers when it sends one row of `bytes` bytes to every partition of each exchange
    * its directive sends to, a quarter of them on the wire.
    */
  private def sending(p: NodePrincipal, bytes: Long): TaskAnswer =
    TaskAnswer.Sent(
      p.stage.toList
        .flatMap(_.sends)
        .flatMap(s =>
          (0 until s.partitions).map(part => SentRows(s.exchange, part, 1L, bytes, bytes / 4))
        )
    )

  /** What a task answers by default: one row of 1 MiB to every partition of each exchange its
    * directive sends to, 256 KiB of it on the wire.
    */
  private def sentAll(p: NodePrincipal): TaskAnswer = sending(p, 1L << 20)

  /** Names each text, and keeps every expiry it was asked to sign. */
  private final class Signer(expiries: ConcurrentLinkedQueue[java.lang.Long])
      extends ExchangeSigner:
    def open(node: String, run: String, exchanges: List[ExchangeOpening], expires: Long): String =
      expiries.add(expires)
      s"open:$node:${exchanges.map(_.exchange).mkString(",")}"
    def credential(
        receiver: String,
        sender: String,
        run: String,
        exchange: Int,
        partitions: List[Int],
        expires: Long
    ): String =
      expiries.add(expires)
      s"cred:$receiver:$sender:$exchange"

  private final class Nodes(
      val tracker: NodeLoadTracker,
      writer: IO[SystemRows],
      open: String => IO[SystemRows],
      task: (String, NodePrincipal, String) => IO[TaskAnswer]
  ) extends EngineNodes:
    val systemCalls = new ConcurrentLinkedQueue[(String, Option[String], String)]()
    val taskCalls   = new ConcurrentLinkedQueue[(String, NodePrincipal, String)]()
    def claim(nodeId: String): Option[NodeHold] = tracker.tryClaimIdle(nodeId)
    def system(
        node: RunningNode,
        use: Option[String],
        sql: String,
        within: FiniteDuration
    ): IO[SystemRows] =
      IO(systemCalls.add((node.nodeId, use, sql))) *>
        (if sql.contains("qod_plan_write(") then writer
         else if sql.contains("qod_exchange_open(") then open(node.nodeId)
         else IO.pure(SystemRows.Answered(List(List(EngineCell.Text(RunId), EngineCell.Num(0))))))
    def task(node: RunningNode, principal: NodePrincipal, sql: String): IO[TaskAnswer] =
      IO(taskCalls.add((node.nodeId, principal, sql))) *> task(node.nodeId, principal, sql)
    def calls(fn: String): List[String] =
      systemCalls.asScala.toList.filter(_._3.contains(s"$fn(")).map(_._1)

  private final class Harness(
      writer: IO[SystemRows] = IO.pure(SystemRows.Answered(Written)),
      open: String => IO[SystemRows] = _ => IO.pure(SystemRows.Answered(Nil)),
      task: (String, NodePrincipal, String) => IO[TaskAnswer] = (_, p, _) => IO.pure(sentAll(p)),
      /** The final stage's answer, given the interrupt the run hands its node call. */
      finalAnswer: DeferredSource[IO, Unit] => IO[NodeOutcome[String]] = _ =>
        IO.pure(NodeOutcome.Ok("rows", 15L, () => ())),
      killed: IO[Unit] = IO.never,
      nodeCount: Int = 3,
      exchangeOf: RunningNode => Option[String] = n => Some(s"127.0.0.1:${n.port + 1}"),
      engine: EngineConfig = EngineConfig(),
      snapshot: Option[Long] = Some(7L),
      plannedNodes: Option[Int] = None,
      shapeShown: Boolean = true,
      plannedBytes: Map[Int, Double] = Map.empty,
      bytesRead: Option[Long] = Some(4L << 30),
      /** The bytes the plan reads ([[EnginePlan.readBytes]]); None: the decision's `bytesRead`, as
        * a plan no key range narrowed reads.
        */
      readBytes: Option[Long] = None,
      graph: StageGraph = Graph,
      facts: PlanFacts = Facts
  ):
    val tracker       = new NodeLoadTracker
    val nodes         = new Nodes(tracker, writer, open, task)
    val callers       = new SplitCallers
    val pins          = new InMemorySplitPinStore()
    val stats         = new ShapeStats()
    val registry      = new SimpleMeterRegistry
    val rates         = new ExchangeRates()
    val finalSent     = new ConcurrentLinkedQueue[(String, String, NodePrincipal)]()
    val pinned        = new ConcurrentLinkedQueue[String]()
    val pinsAtFinal   = new java.util.concurrent.atomic.AtomicReference[Set[String]](Set.empty)
    val expiries      = new ConcurrentLinkedQueue[java.lang.Long]()
    private val ticks = new AtomicLong(0L)
    val runner        = new EngineRunner(
      split = SplitConfig(),
      engine = engine,
      nodes = nodes,
      signer = new Signer(expiries),
      exchangeAddress = exchangeOf,
      callers = callers,
      pins = new ai.starlake.quack.ondemand.state.SplitPinStore:
        def pin(runId: String, tenant: String, tenantDb: String, s: Long, leaseSec: Int): Unit =
          pinned.add(runId); pins.pin(runId, tenant, tenantDb, s, leaseSec)
        def renew(runId: String, leaseSec: Int): Unit             = pins.renew(runId, leaseSec)
        def unpin(runId: String): Unit                            = pins.unpin(runId)
        def floor(tenant: String, tenantDb: String): Option[Long] = pins.floor(tenant, tenantDb)
        def sweep(): Int                                          = pins.sweep()
      ,
      feedback = new SplitFeedback(stats, SplitConfig()),
      rates = rates,
      instruments = new EngineInstruments(registry),
      splitInstruments = new SplitInstruments(registry),
      // Every reading a second after the last, so each task lasts a second.
      clock = () => ticks.addAndGet(1000L),
      newRunId = () => RunId
    )
    val pool = PoolSnapshot(Key, (0 until nodeCount).map(node).toList, Map.empty)

    def run(preferred: RunningNode = node(0)): SplitRunResult[String] =
      val slot = tracker.tryReserve(preferred.nodeId).getOrElse(fail("no slot"))
      runner
        .run(
          EngineRunRequest(
            Key,
            pool,
            preferred,
            slot,
            Alice,
            "alice",
            Some("USE lake.main"),
            Some("shape"),
            Sql,
            Decision.copy(bytesRead = bytesRead),
            EnginePlanned(
              facts,
              EnginePlan(graph, 1.0, plannedBytes, readBytes.orElse(bytesRead).getOrElse(0L)),
              snapshot,
              plannedNodes.getOrElse(nodeCount)
            ),
            killed,
            shapeShown
          ),
          (n, sql, p, interrupt) =>
            IO(finalSent.add((n.nodeId, sql, p))) *> IO(pinsAtFinal.set(pins.runIds)) *>
              finalAnswer(interrupt)
        )
        .unsafeRunSync()

    def allReleased: Boolean =
      (0 until nodeCount).forall(i => tracker.snapshot(s"n$i").held == 0)
    def runs(outcome: String): Double =
      registry
        .counter(EngineInstruments.Runs, "tenant", "acme", "pool", "bi", "outcome", outcome)
        .count()
    def tasks(outcome: String): Double =
      registry
        .counter(EngineInstruments.Tasks, "tenant", "acme", "pool", "bi", "outcome", outcome)
        .count()
    def cooled: Boolean                    = stats.coolingDown(Key, "shape")
    def meters(name: String): List[String] =
      registry.getMeters.asScala.toList.map(_.getId.getName).filter(_ == name)

  private def eventually(check: => Unit): Unit =
    val deadline        = System.nanoTime() + 5.seconds.toNanos
    var last: Throwable = null
    var ok              = false
    while !ok && System.nanoTime() < deadline do
      try
        check
        ok = true
      catch
        case e: org.scalatest.exceptions.TestFailedException =>
          last = e
          Thread.sleep(20)
    if !ok then throw last

  "EngineRunner" should "write, open, run every task as the caller, relay the final stage and close every node" in {
    val h = new Harness()
    h.run() match
      case SplitRunResult.Answered(value, close, coordinator, latency, record) =>
        value shouldBe "rows"
        coordinator.nodeId shouldBe "n0"
        latency shouldBe 15L
        // The writer on the coordinator after the pool's USE; every other call with none.
        val system = h.nodes.systemCalls.asScala.toList
        system.head._1 shouldBe "n0"
        system.head._2 shouldBe Some("USE lake.main")
        system.head._3 should startWith("SELECT stage, task, sql FROM system.main.qod_plan_write(")
        system.tail.map(_._2).distinct shouldBe List(None)
        // Every node receives e0's partitions it owns; the coordinator also receives the gather.
        h.nodes.calls("qod_exchange_open").sorted shouldBe List("n0", "n1", "n2")
        val opens = system.filter(_._3.contains("qod_exchange_open(")).map(c => c._1 -> c._3).toMap
        opens("n0") should include("'open:n0:0,1'")
        opens("n1") should include("'open:n1:0'")
        opens("n2") should include("'open:n2:0'")
        // Sixteen tasks, each once, as the caller holding its stage's directive.
        val tasks = h.nodes.taskCalls.asScala.toList
        tasks.map(_._3).sorted shouldBe
          ((0 until 8).map(t => s"S0T$t") ++ (0 until 8).map(t => s"S1T$t")).sorted
        tasks.map(_._2.copy(stage = None)).distinct shouldBe List(Alice)
        tasks.forall(_._2.stage.exists(_.run == RunId)) shouldBe true
        // Stage 1's task t runs where partition t of e0 is received, and reads what each node sent
        // there: one row per leaf task it ran, its tasks' answers added.
        val leafs = tasks.filter(_._3.startsWith("S0")).groupMapReduce(_._1)(_ => 1L)(_ + _)
        leafs.values.sum shouldBe 8L
        val leafSenders = leafs.toList.sorted.map((n, rows) => StageSender(n, rows))
        tasks.filter(_._3.startsWith("S1")).foreach { (n, p, sql) =>
          val t = sql.drop(3).toInt
          n shouldBe s"n${t % 3}"
          p.stage.get.reads shouldBe List(StageReceive(0, t, leafSenders))
        }
        h.finalSent.asScala.toList.map(f => (f._1, f._2)) shouldBe List("n0" -> "S2T0")
        h.finalSent.asScala.head._3.stage.get.reads shouldBe List(
          StageReceive(
            1,
            0,
            List(StageSender("n0", 3L), StageSender("n1", 3L), StageSender("n2", 2L))
          )
        )
        record.fragments shouldBe 3
        record.tasks.count(_.mode == EngineRun.StageTask) shouldBe 16
        record.tasks.last shouldBe StatementTask("n0", EngineRun.FinalTask, 15L, StatementTask.Ok)
        h.allReleased shouldBe true
        // The snapshot stays pinned while the final stage scans its tables and its answer is open.
        h.pinned.asScala.toList shouldBe List(RunId)
        h.pinsAtFinal.get shouldBe Set(RunId)
        h.pins.runIds shouldBe Set(RunId)
        // The workers close once the stages end; the coordinator holds the answer's rows.
        h.nodes.calls("qod_exchange_close").sorted shouldBe List("n1", "n2")
        h.callers.busy("acme", "alice") shouldBe true
        close()
        h.callers.busy("acme", "alice") shouldBe false
        eventually(h.nodes.calls("qod_exchange_close").sorted shouldBe List("n0", "n1", "n2"))
        eventually(h.pins.runIds shouldBe empty)
        h.runs(EngineInstruments.Completed) shouldBe 1.0
        h.tasks(StatementTask.Ok) shouldBe 17.0
      case other => fail(s"not answered: $other")
  }

  it should "record a profile of the run: every task under a stage of the graph, the final task last" in {
    val h = new Harness()
    h.run() match
      case SplitRunResult.Answered(_, close, _, _, record) =>
        close()
        val p = record.profile.getOrElse(fail("no profile"))
        p.stages.map(s => (s.id, s.tasks, s.isFinal)) shouldBe
          Graph.stages.map(s => (s.id, s.tasks, s.id == Graph.finalStage))
        p.tasks.size shouldBe 17
        p.tasks.map(_.stage).toSet shouldBe Set(0, 1, 2)
        p.tasks.last.stage shouldBe Graph.finalStage
        p.tasks.last.rows shouldBe None
        p.tasks.filter(_.stage != Graph.finalStage).forall(_.rows.isDefined) shouldBe true
        p.tasks.forall(t => t.startMs >= 0L && t.durationMs > 0L) shouldBe true
        p.tasks.forall(_.status == StatementTask.Ok) shouldBe true
        // Every producer sends 1 MiB to each partition it writes: e0 has 8 partitions per leaf
        // task, e1 one per stage 1 task.
        p.exchanges.map(_.bytes) shouldBe List(64L << 20, 8L << 20)
        p.exchanges.map(_.wireBytes) shouldBe List(Some(16L << 20), Some(2L << 20))
        p.wallMs should be > 0L
        RunProfile.json(p) should not include Sql
      case other => fail(s"not answered: $other")
  }

  it should "record no profile for a policy holder" in {
    val h = new Harness(shapeShown = false)
    h.run() match
      case SplitRunResult.Answered(_, close, _, _, record) =>
        close()
        record.profile shouldBe None
      case other => fail(s"not answered: $other")
  }

  it should "record the cancelled tasks of a killed run in its profile" in {
    val h = new Harness(task = (_, _, _) => IO.never, killed = IO.sleep(100.millis))
    h.run() match
      case SplitRunResult.Killed(record) =>
        val p = record.profile.getOrElse(fail("no profile"))
        p.tasks should not be empty
        p.tasks.map(_.status).distinct shouldBe List(StatementTask.Cancelled)
        p.tasks.forall(_.startMs >= 0L) shouldBe true
      case other => fail(s"not killed: $other")
  }

  it should "end with plan_drift or plan_refused when the writer refuses, logging only the codes that mean a bad spec" in {
    val appender = new ListAppender[ILoggingEvent]
    val logger   = LoggerFactory.getLogger(classOf[EngineRunner]).asInstanceOf[LogbackLogger]
    appender.start()
    logger.addAppender(appender)
    try
      val drift = new Harness(writer = IO.pure(SystemRows.Refused("QoD: plan_drift: secret")))
      drift.run() shouldBe SplitRunResult.NotStarted(EngineReasons.PlanDrift)
      val bad = new Harness(writer = IO.pure(SystemRows.Refused("QoD: bad spec: secret")))
      bad.run() shouldBe SplitRunResult.NotStarted(SplitDecider.PlanRefused)
      for h <- List(drift, bad) do
        h.nodes.calls("qod_exchange_open") shouldBe empty
        h.nodes.taskCalls shouldBe empty
        h.allReleased shouldBe true
        h.callers.busy("acme", "alice") shouldBe false
        h.pinned shouldBe empty
      val logged = appender.list.asScala.toList.map(_.getFormattedMessage)
      logged shouldBe List("engine run: the writer refused the manager's spec: bad_spec")
      bad.registry
        .counter(
          EngineInstruments.WriterRefusals,
          "tenant",
          "acme",
          "pool",
          "bi",
          "code",
          "bad_spec"
        )
        .count() shouldBe 1.0
      drift.cooled shouldBe false
      bad.cooled shouldBe true
    finally logger.detachAppender(appender)
  }

  it should "end with timeout, never cooling the shape, when the writer outlasts its bound" in {
    val h = new Harness(writer = IO.pure(SystemRows.TimedOut))
    h.run() shouldBe SplitRunResult.NotStarted(SplitDecider.Timeout)
    h.nodes.calls("qod_exchange_open") shouldBe empty
    h.allReleased shouldBe true
    h.cooled shouldBe false
  }

  it should "stop at the writer when the statement is killed" in {
    val h = new Harness(writer = IO.never, killed = IO.sleep(50.millis))
    h.run() shouldBe SplitRunResult.Killed(SplitRecord(0, Nil))
    h.nodes.calls("qod_exchange_open") shouldBe empty
    h.allReleased shouldBe true
    h.callers.busy("acme", "alice") shouldBe false
    h.runs(EngineInstruments.Failed) shouldBe 1.0
  }

  it should "end with exchange_open_failed when a node does not open, closing every node" in {
    val h = new Harness(open =
      n =>
        IO.pure(
          if n == "n2" then SystemRows.Refused("QoD: exchange open refused: secret")
          else SystemRows.Answered(Nil)
        )
    )
    h.run() shouldBe SplitRunResult.Rerun(EngineReasons.ExchangeOpen, SplitRecord(3, Nil))
    h.nodes.taskCalls shouldBe empty
    h.nodes.calls("qod_exchange_close").sorted shouldBe List("n0", "n1", "n2")
    h.allReleased shouldBe true
    h.pins.runIds shouldBe empty
    h.callers.busy("acme", "alice") shouldBe false
    h.cooled shouldBe true
    h.runs(EngineInstruments.Rerun) shouldBe 1.0
  }

  it should "end with timeout, never cooling the shape, when an open outlasts its bound, unless another node refused" in {
    val slow = new Harness(open =
      n => IO.pure(if n == "n2" then SystemRows.TimedOut else SystemRows.Answered(Nil))
    )
    slow.run() shouldBe SplitRunResult.Rerun(EngineReasons.Timeout, SplitRecord(3, Nil))
    slow.nodes.taskCalls shouldBe empty
    slow.nodes.calls("qod_exchange_close").sorted shouldBe List("n0", "n1", "n2")
    slow.allReleased shouldBe true
    slow.cooled shouldBe false
    val refused = new Harness(open =
      n =>
        IO.pure(n match
          case "n1" => SystemRows.TimedOut
          case "n2" => SystemRows.Refused("QoD: exchange open refused: secret")
          case _    => SystemRows.Answered(Nil))
    )
    refused.run() shouldBe SplitRunResult.Rerun(EngineReasons.ExchangeOpen, SplitRecord(3, Nil))
    refused.cooled shouldBe true
  }

  it should "end at the first task that does not answer, cancelling the tasks still running" in {
    val h = new Harness(task =
      (n, p, sql) =>
        if sql == "S0T1" then
          IO.sleep(50.millis).as(TaskAnswer.Ended(EngineReasons.ExchangeIncomplete))
        else if sql == "S0T0" then IO.pure(sentAll(p))
        else IO.never
    )
    h.run() match
      case SplitRunResult.Rerun(reason, record) =>
        reason shouldBe EngineReasons.ExchangeIncomplete
        // S0T0 answered and its node took S0T3; S0T2 and S0T3 were still running.
        record.tasks.map(_.status).sorted shouldBe
          List(
            StatementTask.Cancelled,
            StatementTask.Cancelled,
            StatementTask.Failed,
            StatementTask.Ok
          )
      case other => fail(s"not a rerun: $other")
    h.finalSent shouldBe empty
    h.nodes.calls("qod_exchange_close").sorted shouldBe List("n0", "n1", "n2")
    h.allReleased shouldBe true
    h.callers.busy("acme", "alice") shouldBe false
    h.cooled shouldBe true
    h.tasks(StatementTask.Cancelled) shouldBe 2.0
  }

  it should "end with task_refused, never cooling the shape, when the node refuses the caller" in {
    val h = new Harness(task = (_, _, _) => IO.pure(TaskAnswer.Ended(EngineReasons.TaskRefused)))
    h.run() match
      case SplitRunResult.Rerun(EngineReasons.TaskRefused, record) =>
        record.tasks.map(_.status) should contain(StatementTask.Refused)
      case other => fail(s"not a refusal: $other")
    h.cooled shouldBe false
  }

  it should "end with run_timeout, cooling the shape, when the stages outlast QOD_ENGINE_RUN_TIMEOUT_SEC" in {
    val h = new Harness(task = (_, _, _) => IO.never, engine = EngineConfig(runTimeoutSec = 1))
    h.run() match
      case SplitRunResult.Rerun(EngineReasons.RunTimeout, record) =>
        record.tasks.map(_.status).distinct shouldBe List(StatementTask.Cancelled)
      case other => fail(s"not a run timeout: $other")
    h.nodes.calls("qod_exchange_close").sorted shouldBe List("n0", "n1", "n2")
    h.allReleased shouldBe true
    h.cooled shouldBe true
  }

  /** A run of [[Partials]], whose gather closes a partial aggregate. */
  private def partials(
      task: (String, NodePrincipal, String) => IO[TaskAnswer] = (_, p, _) => IO.pure(sentAll(p)),
      plannedBytes: Map[Int, Double] = Map.empty,
      bytesRead: Option[Long] = Some(4L << 30),
      readBytes: Option[Long] = None,
      engine: EngineConfig = EngineConfig()
  ): Harness =
    new Harness(
      writer = IO.pure(SystemRows.Answered(written(Partials))),
      task = task,
      plannedBytes = plannedBytes,
      bytesRead = bytesRead,
      readBytes = readBytes,
      engine = engine,
      graph = Partials,
      facts = PartialsFacts
    )

  it should "end with gather_overrun, cooling the shape and logging a WARN, at the first answer taking a gather closing a partial aggregate past its limit" in {
    // e1, the gather of stage 1's partials into the final stage, priced at 1 MB in a statement
    // reading 4 GiB: its limit is the 1 GiB floor. Stage 1's first task sends e1 2 GiB, its others
    // never answer. e0, a broadcast, is never judged. A short run timeout ends a run the guard
    // misses with run_timeout, which fails the match.
    val appender = new ListAppender[ILoggingEvent]
    val logger   = LoggerFactory.getLogger(classOf[EngineRunner]).asInstanceOf[LogbackLogger]
    val level    = logger.getLevel
    appender.start()
    logger.addAppender(appender)
    logger.setLevel(ch.qos.logback.classic.Level.WARN)
    try
      val h = partials(
        task = (_, p, sql) =>
          if sql.startsWith("S0") then IO.pure(sentAll(p))
          else if sql == "S1T0" then IO.pure(sending(p, 2L << 30))
          else IO.never,
        plannedBytes = Map(0 -> 1.0e6, 1 -> 1.0e6),
        engine = EngineConfig(runTimeoutSec = 2)
      )
      h.run() match
        case SplitRunResult.Rerun(EngineReasons.GatherOverrun, record) =>
          record.tasks.count(_.status == StatementTask.Ok) shouldBe 6
          record.tasks.count(_.status == StatementTask.Cancelled) shouldBe 2
          record.tasks.map(_.mode).distinct shouldBe List(EngineRun.StageTask)
        case other => fail(s"not a gather overrun: $other")
      h.finalSent shouldBe empty
      h.nodes.calls("qod_exchange_close").sorted shouldBe List("n0", "n1", "n2")
      h.allReleased shouldBe true
      h.callers.busy("acme", "alice") shouldBe false
      h.cooled shouldBe true
      val warned =
        appender.list.asScala.toList.filter(_.getLevel == ch.qos.logback.classic.Level.WARN)
      warned.map(_.getFormattedMessage) shouldBe List(
        s"engine run $RunId: gather 1 received ${2L << 30} bytes, past its limit of ${1L << 30}" +
          " bytes; the statement reruns on one node"
      )
    finally
      logger.detachAppender(appender)
      logger.setLevel(level)
  }

  it should "never judge a gather its producer runs whole, however far past its plan" in {
    // q01's gather e1 is fed by stage 1, which runs its aggregate's final whole: 8 x 2 GiB into it,
    // priced at 1 MB, still answers.
    val h = new Harness(
      task = (_, p, _) => IO.pure(sending(p, 2L << 30)),
      plannedBytes = Map(0 -> 1.0e6, 1 -> 1.0e6)
    )
    h.run() shouldBe a[SplitRunResult.Answered[?]]
    h.finalSent.size shouldBe 1
  }

  it should "answer when every gather stays within its limit, however far past its plan" in {
    // e1 receives eight answers of 1 MiB: 8 MiB, far past 8 x 1 byte, within the 1 GiB floor.
    val h = partials(plannedBytes = Map(0 -> 1.0, 1 -> 1.0))
    h.run() shouldBe a[SplitRunResult.Answered[?]]
    h.finalSent.size shouldBe 1
  }

  it should "answer when a gather holds less than a quarter of the bytes the plan reads" in {
    // 8 x 2 GiB = 16 GiB into e1 against the 128 GiB the plan reads: within its 32 GiB limit.
    val h = partials(
      task = (_, p, _) => IO.pure(sending(p, 2L << 30)),
      plannedBytes = Map(1 -> 1.0e6),
      readBytes = Some(128L << 30)
    )
    h.run() shouldBe a[SplitRunResult.Answered[?]]
  }

  it should "judge a gather by the bytes its plan reads, which a key range narrowed, not the whole facts" in {
    // The decision measured 128 GiB, the whole facts; the plan, narrowed by a key range, reads 16
    // GiB: e1's limit is a quarter of the 16 GiB, 4 GiB, not of the 128 GiB (32 GiB). Stage 1's
    // first task sends e1 5 GiB, its others never answer. A short run timeout ends a run the guard
    // misses with run_timeout, which fails the match.
    val appender = new ListAppender[ILoggingEvent]
    val logger   = LoggerFactory.getLogger(classOf[EngineRunner]).asInstanceOf[LogbackLogger]
    val level    = logger.getLevel
    appender.start()
    logger.addAppender(appender)
    logger.setLevel(ch.qos.logback.classic.Level.WARN)
    try
      val h = partials(
        task = (_, p, sql) =>
          if sql.startsWith("S0") then IO.pure(sentAll(p))
          else if sql == "S1T0" then IO.pure(sending(p, 5L << 30))
          else IO.never,
        plannedBytes = Map(0 -> 1.0e6, 1 -> 1.0e6),
        bytesRead = Some(128L << 30),
        readBytes = Some(16L << 30),
        engine = EngineConfig(runTimeoutSec = 2)
      )
      h.run() match
        case SplitRunResult.Rerun(EngineReasons.GatherOverrun, _) => ()
        case other => fail(s"not a gather overrun: $other")
      h.cooled shouldBe true
      appender.list.asScala.toList
        .filter(_.getLevel == ch.qos.logback.classic.Level.WARN)
        .map(_.getFormattedMessage) shouldBe List(
        s"engine run $RunId: gather 1 received ${5L << 30} bytes, past its limit of ${4L << 30}" +
          " bytes; the statement reruns on one node"
      )
    finally
      logger.detachAppender(appender)
      logger.setLevel(level)
  }

  it should "never judge a gather the plan holds no figure for" in {
    val h = partials(task = (_, p, _) => IO.pure(sending(p, 2L << 30)))
    h.run() shouldBe a[SplitRunResult.Answered[?]]
  }

  it should "read a send that fails at the run's limit as run_timeout, and one well before it as itself" in {
    // A send's deadline on its node is its credential's expiry, the run's own limit: a send blocked
    // on a peer fails at the very instant the limit does.
    val late = new Harness(
      task =
        (_, _, _) => IO.sleep(300.millis).as(TaskAnswer.Ended(EngineReasons.ExchangeSendFailed)),
      engine = EngineConfig(runTimeoutSec = 1)
    )
    late.run() match
      case SplitRunResult.Rerun(EngineReasons.RunTimeout, _) => ()
      case other                                             => fail(s"not a run timeout: $other")
    late.cooled shouldBe true
    val early =
      new Harness(task = (_, _, _) => IO.pure(TaskAnswer.Ended(EngineReasons.ExchangeSendFailed)))
    early.run() match
      case SplitRunResult.Rerun(EngineReasons.ExchangeSendFailed, _) => ()
      case other => fail(s"not a failed send: $other")
  }

  it should "end with run_timeout when the final stage answers past QOD_ENGINE_RUN_TIMEOUT_SEC, closing its answer" in {
    val closed = new java.util.concurrent.atomic.AtomicBoolean(false)
    val h      = new Harness(
      finalAnswer =
        _ => IO.sleep(1500.millis).as(NodeOutcome.Ok("rows", 1L, () => closed.set(true))),
      engine = EngineConfig(runTimeoutSec = 1)
    )
    h.run() match
      case SplitRunResult.Rerun(EngineReasons.RunTimeout, record) =>
        closed.get shouldBe true
        record.tasks.last.mode shouldBe EngineRun.FinalTask
      case other => fail(s"not a run timeout: $other")
    h.nodes.calls("qod_exchange_close").sorted shouldBe List("n0", "n1", "n2")
    h.callers.busy("acme", "alice") shouldBe false
  }

  /** A final stage that runs until its interrupt completes, then answers as a node does once it
    * interrupted the statement, or answers rows after `otherwise`; `interrupted` says which.
    */
  private def stalled(
      interrupted: java.util.concurrent.atomic.AtomicBoolean,
      otherwise: FiniteDuration = 4.seconds
  ): DeferredSource[IO, Unit] => IO[NodeOutcome[String]] =
    i =>
      IO.race(i.get, IO.sleep(otherwise)).flatMap {
        case Left(_) =>
          IO(interrupted.set(true)).as(NodeOutcome.Permanent("INTERRUPT Error: Interrupted!", 1L))
        case Right(_) => IO.pure(NodeOutcome.Ok("rows", 1L, () => ()))
      }

  it should "interrupt a final stage still running at QOD_ENGINE_RUN_TIMEOUT_SEC, ending with run_timeout" in {
    val interrupted = new java.util.concurrent.atomic.AtomicBoolean(false)
    val h           = new Harness(
      finalAnswer = stalled(interrupted),
      engine = EngineConfig(runTimeoutSec = 1)
    )
    val t0 = System.nanoTime()
    h.run() match
      case SplitRunResult.Rerun(EngineReasons.RunTimeout, record) =>
        interrupted.get shouldBe true
        record.tasks.last.mode shouldBe EngineRun.FinalTask
        record.tasks.last.status shouldBe StatementTask.Cancelled
      case other => fail(s"not a run timeout: $other")
    (System.nanoTime() - t0).nanos should be < 3.seconds
    h.nodes.calls("qod_exchange_close").sorted shouldBe List("n0", "n1", "n2")
    h.pins.runIds shouldBe empty
    h.callers.busy("acme", "alice") shouldBe false
  }

  it should "interrupt a final stage still running when the statement is killed, ending as killed" in {
    val interrupted = new java.util.concurrent.atomic.AtomicBoolean(false)
    val h           = new Harness(finalAnswer = stalled(interrupted), killed = IO.sleep(100.millis))
    val t0          = System.nanoTime()
    h.run() match
      case SplitRunResult.Killed(record) =>
        interrupted.get shouldBe true
        record.tasks.last.mode shouldBe EngineRun.FinalTask
        record.tasks.last.status shouldBe StatementTask.Cancelled
      case other => fail(s"not killed: $other")
    (System.nanoTime() - t0).nanos should be < 3.seconds
    h.nodes.calls("qod_exchange_close").sorted shouldBe List("n0", "n1", "n2")
    h.pins.runIds shouldBe empty
    h.callers.busy("acme", "alice") shouldBe false
    h.cooled shouldBe false
    h.runs(EngineInstruments.Rerun) shouldBe 0.0
  }

  it should "cut an answer still open at QOD_ENGINE_RUN_TIMEOUT_SEC, never running it again" in {
    val closed = new java.util.concurrent.atomic.AtomicBoolean(false)
    val h      = new Harness(
      finalAnswer = _ => IO.pure(NodeOutcome.Ok("rows", 1L, () => closed.set(true))),
      engine = EngineConfig(runTimeoutSec = 1)
    )
    h.run() match
      case SplitRunResult.Answered(value, _, _, _, _) =>
        value shouldBe "rows"
        closed.get shouldBe false
        eventually(closed.get shouldBe true)
        h.callers.busy("acme", "alice") shouldBe false
        eventually(h.nodes.calls("qod_exchange_close").sorted shouldBe List("n0", "n1", "n2"))
        eventually(h.pins.runIds shouldBe empty)
      case other => fail(s"not answered: $other")
  }

  it should "sign every text to expire at the run's start plus QOD_ENGINE_RUN_TIMEOUT_SEC" in {
    val h = new Harness(engine = EngineConfig(runTimeoutSec = 90))
    h.run()
    // The harness's clock reads 1000 first (the run's start); every text expires 90 s after it.
    h.expiries.asScala.toList.map(_.toLong).distinct shouldBe List(1000L + 90 * 1000L)
  }

  it should "keep a policy holder's stage count and task outcomes out of the meters" in {
    val h = new Harness(shapeShown = false)
    h.run() match
      case SplitRunResult.Answered(_, close, _, _, record) =>
        close()
        record.computeMs should be > 0L
      case other => fail(s"not answered: $other")
    h.runs(EngineInstruments.Completed) shouldBe 1.0
    h.meters(EngineInstruments.Stages) shouldBe empty
    h.meters(EngineInstruments.Tasks) shouldBe empty
    val shown = new Harness()
    shown.run()
    shown.meters(EngineInstruments.Stages) should not be empty
    shown.meters(EngineInstruments.Tasks) should not be empty
  }

  it should "stop the stages when the statement is killed, and close every node" in {
    val h = new Harness(task = (_, _, _) => IO.never, killed = IO.sleep(100.millis))
    h.run() match
      case SplitRunResult.Killed(record) =>
        record.tasks.map(_.status).distinct shouldBe List(StatementTask.Cancelled)
      case other => fail(s"not killed: $other")
    h.finalSent shouldBe empty
    h.nodes.calls("qod_exchange_close").sorted shouldBe List("n0", "n1", "n2")
    h.allReleased shouldBe true
    h.callers.busy("acme", "alice") shouldBe false
    h.cooled shouldBe false
  }

  it should "cancel every task it started when a kill lands while it hands tasks out" in
    // The kill fires from inside the first task, while the run is still starting the others: a
    // task started but not yet kept for the run's cleanup would run on after the run ended.
    (1 to 200).foreach { round =>
      val kill      = cats.effect.Deferred.unsafe[IO, Unit]
      val started   = new java.util.concurrent.atomic.AtomicInteger(0)
      val cancelled = new java.util.concurrent.atomic.AtomicInteger(0)
      // A task counts as started only where its cancel is counted too: one cancelled before
      // either counts as neither.
      val h = new Harness(
        task = (_, _, sql) =>
          IO.uncancelable { poll =>
            IO(started.incrementAndGet()) *>
              (if sql == "S0T0" then kill.complete(()).void else IO.unit) *>
              poll(IO.never[TaskAnswer]).onCancel(IO(cancelled.incrementAndGet()).void)
          },
        killed = kill.get
      )
      withClue(s"round $round") {
        h.run() shouldBe a[SplitRunResult.Killed]
        eventually(cancelled.get shouldBe started.get)
      }
    }

  it should "end with the final stage's reason when it does not answer" in {
    val h = new Harness(finalAnswer =
      _ => IO.pure(NodeOutcome.Permanent("Invalid Input Error: QoD: exchange_incomplete: e1", 3L))
    )
    h.run() match
      case SplitRunResult.Rerun(reason, record) =>
        reason shouldBe EngineReasons.ExchangeIncomplete
        record.tasks.last.mode shouldBe EngineRun.FinalTask
        record.tasks.last.status shouldBe StatementTask.Failed
      case other => fail(s"not a rerun: $other")
    h.pinsAtFinal.get shouldBe Set(RunId)
    h.pins.runIds shouldBe empty
    h.nodes.calls("qod_exchange_close").sorted shouldBe List("n0", "n1", "n2")
    h.callers.busy("acme", "alice") shouldBe false
  }

  it should "close the answer of a final stage a kill caught in flight" in {
    val closed = new java.util.concurrent.atomic.AtomicBoolean(false)
    val k      = new Harness(
      finalAnswer =
        _ => IO.sleep(300.millis).as(NodeOutcome.Ok("rows", 1L, () => closed.set(true))),
      killed = IO.sleep(100.millis)
    )
    k.run() match
      case SplitRunResult.Killed(record) =>
        closed.get shouldBe true
        record.tasks.last.mode shouldBe EngineRun.FinalTask
      case other => fail(s"not killed: $other")
    k.callers.busy("acme", "alice") shouldBe false
    k.pins.runIds shouldBe empty
    eventually(k.nodes.calls("qod_exchange_close").sorted shouldBe List("n0", "n1", "n2"))
  }

  it should "end as killed, never running again or cooling the shape, when a node interrupts a task" in {
    val h = new Harness(task =
      (_, p, sql) =>
        if sql == "S0T1" then IO.sleep(50.millis).as(TaskAnswer.Interrupted)
        else if sql == "S0T0" then IO.pure(sentAll(p))
        else IO.never
    )
    h.run() match
      case SplitRunResult.Killed(record) =>
        record.tasks.map(_.status).distinct.sorted shouldBe
          List(StatementTask.Cancelled, StatementTask.Ok)
      case other => fail(s"not killed: $other")
    h.finalSent shouldBe empty
    h.nodes.calls("qod_exchange_close").sorted shouldBe List("n0", "n1", "n2")
    h.allReleased shouldBe true
    h.callers.busy("acme", "alice") shouldBe false
    h.cooled shouldBe false
    h.runs(EngineInstruments.Rerun) shouldBe 0.0
  }

  it should "end as killed, never running again, when the node interrupts the final stage" in {
    val h =
      new Harness(finalAnswer =
        _ => IO.pure(NodeOutcome.Permanent("INTERRUPT Error: Interrupted!", 3L))
      )
    h.run() match
      case SplitRunResult.Killed(record) =>
        record.tasks.last.mode shouldBe EngineRun.FinalTask
        record.tasks.last.status shouldBe StatementTask.Cancelled
      case other => fail(s"not killed: $other")
    h.nodes.calls("qod_exchange_close").sorted shouldBe List("n0", "n1", "n2")
    h.callers.busy("acme", "alice") shouldBe false
    h.cooled shouldBe false
  }

  it should "not start without a node that exchanges or a second idle one, or with the caller busy" in {
    val none = new Harness(exchangeOf = _ => None)
    none.run() shouldBe SplitRunResult.NotStarted(EngineReasons.NoExchange)
    val alone = new Harness(exchangeOf = n => Option.when(n.nodeId == "n0")("127.0.0.1:1"))
    alone.run() shouldBe SplitRunResult.NotStarted(SplitDecider.NodesBusy)
    for h <- List(none, alone) do
      h.allReleased shouldBe true
      h.callers.busy("acme", "alice") shouldBe false
      h.nodes.systemCalls shouldBe empty
    val busy = new Harness()
    busy.callers.acquire("acme", "alice")
    busy.run() shouldBe SplitRunResult.NotStarted(SplitDecider.CallerBusy)
    busy.callers.busy("acme", "alice") shouldBe true
  }

  it should "run on the nodes that exchange only, and on no more than the plan was made for" in {
    val h = new Harness(nodeCount = 4, exchangeOf = n => Option.when(n.nodeId != "n2")("h:1"))
    h.run() shouldBe a[SplitRunResult.Answered[?]]
    h.nodes.taskCalls.asScala.map(_._1).toSet shouldBe Set("n0", "n1", "n3")
    val two = new Harness(nodeCount = 4, plannedNodes = Some(2))
    two.run() shouldBe a[SplitRunResult.Answered[?]]
    two.nodes.taskCalls.asScala.map(_._1).toSet shouldBe Set("n0", "n1")
    two.nodes.calls("qod_exchange_open").sorted shouldBe List("n0", "n1")
  }

  it should "record each stream's rate, its bytes over its task's time, once it outgrows one window" in {
    val big = new Harness(task =
      (_, p, _) =>
        IO.pure(
          TaskAnswer.Sent(
            p.stage.toList.flatMap(_.sends).map(s => SentRows(s.exchange, 0, 1L, 128L << 20))
          )
        )
    )
    big.run()
    val rates = big.registry
      .get(EngineInstruments.StreamRate)
      .tags("tenant", "acme", "pool", "bi")
      .summary()
    rates.count() should be > 0L
    // Each task lasts a whole number of the harness's seconds, so at most 128 MiB a second.
    rates.max() should (be > 0.0 and be <= 128.0 * 1024 * 1024)
    // 1 MiB a stream fits one window of the exchange, which no round trip slows: not recorded.
    val small = new Harness()
    small.run()
    small.meters(EngineInstruments.StreamRate) shouldBe empty
    // A policy holder's streams follow its stage graph, which the meters keep out: not recorded.
    val held = new Harness(
      task = (_, p, _) =>
        IO.pure(
          TaskAnswer.Sent(
            p.stage.toList.flatMap(_.sends).map(s => SentRows(s.exchange, 0, 1L, 128L << 20))
          )
        ),
      shapeShown = false
    )
    held.run()
    held.meters(EngineInstruments.StreamRate) shouldBe empty
  }

  it should "learn the pool's exchange throughput from the producers that sent enough to measure" in {
    val big = new Harness(task =
      (_, p, _) =>
        IO.pure(
          TaskAnswer.Sent(
            p.stage.toList.flatMap(_.sends).map(s => SentRows(s.exchange, 0, 1L, 128L << 20))
          )
        )
    )
    big.run()
    // Each task lasts a whole number of the harness's seconds, so at most 128 MiB a second.
    big.rates.of(Key) should (be > 0.0 and be <= 128.0 * 1024 * 1024)
    val small = new Harness()
    small.run()
    small.rates.of(Key) shouldBe CostModel.DefaultExchangeBytesPerSec
  }
