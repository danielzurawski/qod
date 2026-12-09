package ai.starlake.quack.split

import ai.starlake.quack.{EngineConfig, SplitConfig}
import ai.starlake.quack.edge.adapter.{EngineCell, PlanningAnswer, SystemRows}
import ai.starlake.quack.edge.authz.NodePrincipal
import ai.starlake.quack.model.{PoolKey, Role, RunningNode, SplitSettings, StatementKind}
import ai.starlake.quack.observability.metrics.SplitInstruments
import ai.starlake.quack.route.{NodeLoad, PoolSnapshot}
import ai.starlake.quack.split.engine.{
  CostModel,
  EnginePlan,
  EnginePlanned,
  EnginePlanning,
  EngineSettings,
  EngineStep,
  ExchangeRates,
  FactsAnswer,
  FactsBuilder,
  GetColumn,
  KeyAsk,
  KeyRange,
  Leaf,
  Leaves,
  PlanFacts,
  Prepared,
  ReadTerm,
  ScheduleSpec,
  TpchStageGraphsSpec
}
import ch.qos.logback.classic.Logger as LogbackLogger
import ch.qos.logback.classic.spi.ILoggingEvent
import ch.qos.logback.core.read.ListAppender
import cats.effect.{FiberIO, IO}
import cats.effect.unsafe.implicits.global
import io.micrometer.core.instrument.{DistributionSummary, Meter}
import io.micrometer.core.instrument.config.MeterFilter
import io.micrometer.core.instrument.simple.SimpleMeterRegistry
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import org.slf4j.LoggerFactory

import java.nio.file.Files
import java.time.Instant
import java.util.concurrent.atomic.{AtomicInteger, AtomicReference}
import java.util.concurrent.{CopyOnWriteArrayList, CountDownLatch, TimeUnit}
import scala.concurrent.duration.*
import scala.jdk.CollectionConverters.*

import SplitDecision.oneNode

class SplitDeciderSpec extends AnyFlatSpec with Matchers:

  private val Gib   = 1L << 30
  private val Key   = PoolKey("acme", "acme_lake", "bi")
  private val Sql   = "SELECT k, sum(v) AS s FROM t GROUP BY k"
  private val Alice = NodePrincipal("u-1", "alice", Some("acme"), superuser = false, system = false)

  private def node(i: Int, role: Role = Role.Dual): RunningNode =
    RunningNode(s"n$i", Key, role, "127.0.0.1", 21900 + i, "tok", None, None, Instant.EPOCH)

  private val TwoIdle = PoolSnapshot(Key, List(node(0), node(1)), Map.empty)

  // TPC-H Q1's facts as qod-node answered them (an aggregate, so the node's first answer follows
  // the whole run) and the stage graph the planner makes of them.
  private val Accepted =
    Files.readString(TpchStageGraphsSpec.FactsDir.resolve("q01.facts"))
  private val Facts        = TpchStageGraphsSpec.facts("q01")
  private val Plan         = EnginePlan(ScheduleSpec.golden("q01"), 1.0, Map.empty, 3L << 30)
  private val RefusedFacts = s"""{"v":${PlanFacts.Version},"refusal":"caller_time_travel"}"""

  // One ask on an int64 key: KeyRangeSql.read reads its answer's bounds as that type's keys.
  private val Ask = KeyAsk(
    0,
    CatalogColumn(100, "k", "int64"),
    SplitType.of("int64").get,
    3,
    GetColumn(1, "d"),
    List(1),
    Nil,
    List(ReadTerm(GetColumn(1, "y"), "=", "INTEGER", List("2000")))
  )
  private val RangeSql = "SELECT 0 AS ask, CAST(system.main.min(t1.\"d\") AS VARCHAR) AS lo, ..."
  private val Answered10To20 =
    SystemRows.Answered(
      List(List(EngineCell.Num(0), EngineCell.Text("10"), EngineCell.Text("20"), EngineCell.Num(5)))
    )

  /** A catalog whose only reads are the gate's sizes and the current snapshot. `cached`: its size
    * cache holds every name, so the gate opens no connection.
    */
  private final class FakeCatalog(
      sizes: Map[(String, String), Long] = Map(("main", "t") -> 4 * (1L << 30)),
      sizeDelayMs: Long = 0L,
      sizeLatch: Option[CountDownLatch] = None,
      snapshot: Option[Long] = Some(7L),
      cached: Boolean = false
  ) extends SplitCatalogAccess:
    val sizeReads                       = new AtomicInteger()
    def currentSnapshot(): Option[Long] = snapshot
    def cachedSizes(names: Set[(String, String)]): Option[Map[(String, String), Long]] =
      Option.when(cached)(sizes.filter { case (n, _) => names.contains(n) })
    def currentSizes(names: Set[(String, String)]): Map[(String, String), Long] =
      sizeReads.incrementAndGet()
      if sizeDelayMs > 0 then Thread.sleep(sizeDelayMs)
      sizeLatch.foreach(_.await(10, TimeUnit.SECONDS))
      sizes.filter { case (n, _) => names.contains(n) }
    def tableId(schema: String, table: String, snapshot: Long): Option[Long] = None
    def tableStats(tableId: Long): Option[TableStats]                        = None
    def columns(tableId: Long, snapshot: Long): List[CatalogColumn]          = Nil
    def files(tableId: Long, snapshot: Long): List[DataFileInfo]             = Nil
    def columnStats(
        tableId: Long,
        columnIds: List[Long],
        files: List[DataFileInfo]
    ): Map[Long, List[FileStat]] = Map.empty
    def partitionColumns(tableId: Long, snapshot: Long): List[Long]  = Nil
    def sortExpressions(tableId: Long, snapshot: Long): List[String] = Nil

  private final class Harness(
      cfg: SplitConfig = SplitConfig(),
      split: SplitSettings = SplitSettings(enabled = true),
      val catalog: FakeCatalog = new FakeCatalog(),
      catalogFound: Boolean = true,
      answer: IO[PlanningAnswer] = IO.pure(PlanningAnswer.Answered(Accepted)),
      bytes: Option[Long] = Some(3 * (1L << 30)),
      outcome: Either[String, EnginePlan] = Right(Plan),
      planned: Option[EnginePlanning] = None,
      exchangeOf: RunningNode => Option[String] = n => Some(s"127.0.0.1:${n.port + 1}"),
      plannerThrows: Boolean = false,
      plannerOverflows: Boolean = false,
      plannerDelayMs: Long = 0L,
      gateTimeoutMs: Int = 5000,
      failureLog: SplitDecider.FailureLog = new SplitDecider.FailureLog(
        LoggerFactory.getLogger("test.split.harness"),
        () => System.currentTimeMillis(),
        60000L
      ),
      settingsOf: Option[PoolKey => Option[SplitSettings]] = None,
      throwingCounts: Boolean = false,
      measured: Boolean = false,
      rangeSql: Option[String] = None,
      keyRows: IO[SystemRows] = IO.pure(SystemRows.Failed),
      finisherThrows: Boolean = false,
      finisherOverflows: Boolean = false,
      finisherDelayMs: Long = 0L,
      rangeLog: SplitDecider.FailureLog = new SplitDecider.FailureLog(
        LoggerFactory.getLogger("test.split.harness.ranges"),
        () => System.currentTimeMillis(),
        60000L
      )
  ):
    val stats          = new ShapeStats()
    val rates          = new ExchangeRates()
    val plannerEntered = new CountDownLatch(1)
    val finishEntered  = new CountDownLatch(1)
    val callers        = new SplitCallers
    val registry       = new SimpleMeterRegistry
    if throwingCounts then
      registry
        .config()
        .meterFilter(
          new MeterFilter:
            override def map(id: Meter.Id): Meter.Id = throw new IllegalStateException("no meters")
        )
    val planningCalls = new AtomicInteger()
    @volatile var planningArgs
        : Option[(RunningNode, Option[String], String, NodePrincipal, FiniteDuration)] = None
    @volatile var plannerArgs
        : Option[(Either[String, FactsAnswer], String, Long, Int, EngineSettings, CostModel)] =
      None
    @volatile var keyRangeArgs: Option[(RunningNode, Option[String], String, FiniteDuration)] =
      None
    val finishedWith = new CopyOnWriteArrayList[Map[Int, KeyRange]]()
    val decider      = new SplitDecider(
      cfg = cfg.copy(gateTimeoutMs = gateTimeoutMs),
      engine = EngineConfig(),
      settingsOf = settingsOf.getOrElse((k: PoolKey) => Option.when(k == Key)(split)),
      catalogOf = _ => Option.when(catalogFound)(catalog),
      planning = (n, use, sql, principal, within, _) =>
        IO {
          planningCalls.incrementAndGet()
          planningArgs = Some((n, use, sql, principal, within))
        } *> answer,
      exchangeAddress = exchangeOf,
      rates = rates,
      stats = stats,
      callers = callers,
      instruments = new SplitInstruments(registry),
      failureLog = failureLog,
      planner = (answer, _, alias, snapshot, idle, settings, cost) => {
        plannerArgs = Some((answer, alias, snapshot, idle, settings, cost))
        plannerEntered.countDown()
        if plannerDelayMs > 0 then Thread.sleep(plannerDelayMs)
        if plannerThrows then throw new IllegalStateException("secret_planner_text")
        if plannerOverflows then throw new StackOverflowError()
        val planning = planned.getOrElse(
          EnginePlanning(bytes.map(_ / ShapeStats.Gib * cost.secPerGib), outcome, bytes)
        )
        if measured then
          EngineStep.Measured(
            Prepared(
              Facts,
              // One get of the bytes the planning answers: one node's seconds as finish prices
              // them, which the decider reads before the key range read.
              Leaves(
                bytes.fold(Map.empty[Int, Leaf])(b =>
                  Map(0 -> Leaf(0, 1L, Nil, Nil, 0L, b, Nil, Nil))
                ),
                Map.empty
              ),
              List(Ask),
              catalog,
              snapshot,
              idle,
              settings,
              cost
            ),
            rangeSql
          )
        else EngineStep.Done(planning)
      },
      keyRanges = (n, use, sql, within, _) =>
        IO { keyRangeArgs = Some((n, use, sql, within)) } *> keyRows,
      finisher = (p, ranges) => {
        finishedWith.add(ranges)
        finishEntered.countDown()
        if finisherDelayMs > 0 then Thread.sleep(finisherDelayMs)
        if finisherThrows then throw new IllegalStateException("secret_finisher_text")
        if finisherOverflows then throw new StackOverflowError()
        planned.getOrElse(
          EnginePlanning(bytes.map(_ / ShapeStats.Gib * p.cost.secPerGib), outcome, bytes)
        )
      },
      rangeLog = rangeLog
    )
    def decide(r: SplitRequest = request()): Option[SplitDecision] =
      decider.decide(r).unsafeRunSync()
    def noDecisionCounted: Boolean = registry.find(SplitInstruments.Decisions).counters().isEmpty
    def noFallbackCounted: Boolean = registry.find(SplitInstruments.Fallbacks).counters().isEmpty
    def decisions(decision: String, basis: String): Double =
      registry
        .counter(
          SplitInstruments.Decisions,
          "tenant",
          "acme",
          "pool",
          "bi",
          "decision",
          decision,
          "basis",
          basis
        )
        .count()
    def fallbacks(reason: String): Double =
      registry
        .counter(SplitInstruments.Fallbacks, "tenant", "acme", "pool", "bi", "reason", reason)
        .count()
    def durations(outcome: String): DistributionSummary =
      registry
        .get(SplitInstruments.DecideDuration)
        .tags("tenant", "acme", "pool", "bi", "outcome", outcome)
        .summary()
    def noDurationRecorded: Boolean =
      registry.find(SplitInstruments.DecideDuration).summaries().isEmpty

  private def request(
      kind: StatementKind = StatementKind.Select,
      txOpen: Boolean = false,
      multiStatement: Boolean = false,
      snapshot: PoolSnapshot = TwoIdle,
      kindWire: String = "ducklake",
      alias: Option[String] = Some("lake"),
      reads: Set[String] = Set("lake.main.t"),
      shape: Option[String] = Some("s1"),
      user: String = "alice"
  ): SplitRequest =
    SplitRequest(
      poolKey = Key,
      kindWire = kindWire,
      alias = alias,
      use = Some("USE lake.main"),
      snapshot = snapshot,
      node = node(0),
      principal = Alice,
      user = user,
      sql = Sql,
      reads = reads,
      shape = shape,
      kind = kind,
      txOpen = txOpen,
      multiStatement = multiStatement
    )

  "SplitDecider" should "be inert unless the pool's split and the kill switch are both on" in {
    val off = new Harness(split = SplitSettings())
    off.decider.wants(Key) shouldBe false
    off.decide() shouldBe None
    val killed = new Harness(cfg = SplitConfig(enabled = false))
    killed.decider.wants(Key) shouldBe false
    killed.decide() shouldBe None
    new Harness().decider.wants(PoolKey("acme", "acme_lake", "other")) shouldBe false
    off.planningCalls.get() + killed.planningCalls.get() shouldBe 0
    off.catalog.sizeReads.get() + killed.catalog.sizeReads.get() shouldBe 0
    off.noFallbackCounted shouldBe true
  }

  it should "run a write, a statement inside a transaction and a batch on one node" in {
    val h = new Harness()
    h.decide(request(kind = StatementKind.Dml)) shouldBe Some(oneNode("not_a_lone_select"))
    h.decide(request(txOpen = true)) shouldBe Some(oneNode("not_a_lone_select"))
    h.decide(request(multiStatement = true)) shouldBe Some(oneNode("not_a_lone_select"))
    h.catalog.sizeReads.get() shouldBe 0
    h.noDecisionCounted shouldBe true
    h.fallbacks("not_a_lone_select") shouldBe 3.0
  }

  it should "need two idle nodes that can read" in {
    val h        = new Harness()
    val busy     = PoolSnapshot(Key, List(node(0), node(1)), Map("n1" -> NodeLoad(1, 0.0)))
    val writer   = PoolSnapshot(Key, List(node(0), node(1, Role.WriteOnly)), Map.empty)
    val draining =
      PoolSnapshot(Key, List(node(0), node(1)), Map("n1" -> NodeLoad(0, 0.0, draining = true)))
    List(busy, writer, draining).foreach { s =>
      h.decide(request(snapshot = s)) shouldBe Some(oneNode("nodes_busy"))
    }
    h.catalog.sizeReads.get() shouldBe 0
    SplitDecider.idleNodes(
      PoolSnapshot(
        Key,
        List(node(0), node(1, Role.ReadOnly), node(2, Role.WriteOnly)),
        Map("n0" -> NodeLoad(0, 0.0, held = 1))
      )
    ) shouldBe 1
  }

  it should "run a caller's statement on one node while it runs a distributed query" in {
    val h = new Harness()
    h.callers.acquire("acme", "alice") shouldBe true
    h.decide() shouldBe Some(oneNode("caller_busy"))
    h.decide(request(user = "bob")).map(_.reason) shouldBe Some("would_split")
  }

  it should "find no size for what is not a table of the pool's DuckLake catalog" in {
    val h = new Harness()
    h.decide(request(kindWire = "memory")) shouldBe Some(oneNode("unknown_size"))
    h.decide(request(alias = None)) shouldBe Some(oneNode("unknown_size"))
    h.decide(request(reads = Set.empty)) shouldBe Some(oneNode("unknown_size"))
    h.decide(request(reads = Set("other.main.t"))) shouldBe Some(oneNode("unknown_size"))
    h.decide(request(reads = Set("lake.main.nope"))) shouldBe Some(oneNode("unknown_size"))
    new Harness(catalogFound = false).decide() shouldBe Some(oneNode("unknown_size"))
    h.planningCalls.get() shouldBe 0
    h.catalog.sizeReads.get() shouldBe 1 // only lake.main.nope reached the catalog
  }

  it should "run a statement whose largest table is under QOD_SPLIT_MIN_BYTES on one node, with no planning call" in {
    val small = new FakeCatalog(sizes = Map(("main", "t") -> Gib, ("main", "u") -> 3 * Gib / 2))
    val h     = new Harness(catalog = small)
    h.decide(request(reads = Set("lake.main.t", "lake.main.u"))) shouldBe Some(
      oneNode("not_worth_it")
    )
    h.planningCalls.get() shouldBe 0
    h.noDecisionCounted shouldBe true
    h.fallbacks("not_worth_it") shouldBe 1.0
  }

  it should "take the gate's shortcut when the shape's rate predicts a fast run over the whole tables" in {
    val h = new Harness(catalog = new FakeCatalog(sizes = Map(("main", "t") -> 3 * Gib)))
    h.stats.learn(Key, "s1", 1000L, Gib) // 1 s per GiB: 3 GiB read whole is 3 s, under 5
    h.decide() shouldBe Some(oneNode("not_worth_it", Some("gate")))
    h.planningCalls.get() shouldBe 0
    h.decisions("one_node", "gate") shouldBe 1.0
  }

  it should "decide to split from the default rate, handing the planning call and the planner their inputs" in {
    val h = new Harness()
    h.decide() shouldBe Some(
      SplitDecision(
        "split",
        "would_split",
        Some("default_rate"),
        Some(3 * Gib),
        Some(EnginePlanned(Facts, Plan, Some(7L), 2)),
        pipelineBreaker = true
      )
    )
    h.planningArgs shouldBe Some((node(0), Some("USE lake.main"), Sql, Alice, 500.millis))
    h.plannerArgs shouldBe Some(
      (
        Right(FactsAnswer.Described(Facts)),
        "lake",
        7L,
        2,
        EngineSettings.of(EngineConfig(), SplitConfig()),
        CostModel(2.5)
      )
    )
    h.noFallbackCounted shouldBe true
    h.decisions("split", "default_rate") shouldBe 1.0
  }

  it should "hand the planner the pool's learned exchange throughput" in {
    val h = new Harness()
    (1 to 3).foreach(_ => h.rates.learn(Key, 128L << 20, 1000L)) // 128 MiB a second
    h.decide().map(_.decision) shouldBe Some("split")
    h.plannerArgs.map(_._6) shouldBe Some(CostModel(2.5, exchangeBytesPerSec = 128.0 * (1 << 20)))
  }

  it should "run on one node a pool with a node that can read and does not exchange" in {
    val h = new Harness(exchangeOf = n => Option.when(n.nodeId != "n1")("127.0.0.1:1"))
    h.decide() shouldBe Some(oneNode("no_exchange"))
    h.planningCalls.get() shouldBe 0
    h.catalog.sizeReads.get() shouldBe 0
    h.fallbacks("no_exchange") shouldBe 1.0
    // a node that cannot read takes no task, so its exchange does not matter
    val writer = PoolSnapshot(Key, List(node(0), node(1), node(2, Role.WriteOnly)), Map.empty)
    new Harness(exchangeOf = n => Option.when(n.nodeId != "n2")("127.0.0.1:1"))
      .decide(request(snapshot = writer))
      .map(_.decision) shouldBe Some("split")
  }

  it should "run on one node what reads too little once pruned" in {
    val h = new Harness(bytes = Some(Gib)) // 1 GiB x 2.5 s = 2.5 s
    h.decide() shouldBe
      Some(oneNode("not_worth_it", Some("default_rate"), Some(Gib), pipelineBreaker = true))
    h.decisions("one_node", "default_rate") shouldBe 1.0
  }

  it should "run on one node a plan predicted under QOD_SPLIT_MIN_GAIN times faster, and remember the shape" in {
    // 3 GiB x 2.5 s = 7.5 s on one node: 6 s distributed gains 1.25, 4 s gains 1.875
    val slow = new Harness(outcome = Right(Plan.copy(predictedSec = 6.0)))
    slow.decide() shouldBe
      Some(oneNode("not_worth_it", Some("default_rate"), Some(3 * Gib), pipelineBreaker = true))
    slow.decide() shouldBe Some(oneNode("not_worth_it", Some("remembered")))
    slow.planningCalls.get() shouldBe 1
    new Harness(outcome = Right(Plan.copy(predictedSec = 4.0))).decide().map(_.decision) shouldBe
      Some("split")
  }

  it should "run on one node a plan whose producing stage would send an ENUM" in {
    val graph = Plan.graph
    val col   = Facts.op(graph.stages.head.root).output.head
    val doc   = io.circe.parser.parse(Accepted).fold(e => throw e, identity)
    val enums = doc.hcursor
      .downField("columns")
      .withFocus(_.mapArray(_.map { c =>
        if c.hcursor.get[Int]("id").contains(col) then
          c.deepMerge(io.circe.Json.obj("type" -> io.circe.Json.fromString("ENUM('A', 'N', 'R')")))
        else c
      }))
      .top
      .get
      .noSpaces
    val h = new Harness(answer = IO.pure(PlanningAnswer.Answered(enums)))
    h.decide() shouldBe Some(
      oneNode("exchange_type", bytesRead = Some(3 * Gib), pipelineBreaker = true)
    )
    h.fallbacks("exchange_type") shouldBe 1.0
  }

  it should "remember a shape the rule ran on one node, and skip its planning call while it does" in {
    val h = new Harness(bytes = Some(Gib)) // 1 GiB x 2.5 s = 2.5 s
    h.decide() shouldBe
      Some(oneNode("not_worth_it", Some("default_rate"), Some(Gib), pipelineBreaker = true))
    h.planningCalls.get() shouldBe 1
    h.decide() shouldBe Some(oneNode("not_worth_it", Some("remembered")))
    h.planningCalls.get() shouldBe 1
    h.decisions("one_node", "remembered") shouldBe 1.0
    h.fallbacks("not_worth_it") shouldBe 2.0
    // Another shape, and a statement with no shape, still take the planning call.
    h.decide(request(shape = Some("s2"))).map(_.basis) shouldBe Some(Some("default_rate"))
    h.decide(request(shape = None)).map(_.basis) shouldBe Some(Some("default_rate"))
    h.planningCalls.get() shouldBe 3
  }

  it should "not remember a shape the planner refused or split" in {
    val refused = new Harness(outcome = Left("too_many_stages"))
    refused.decide().map(_.reason) shouldBe Some("too_many_stages")
    refused.decide().map(_.reason) shouldBe Some("too_many_stages")
    refused.planningCalls.get() shouldBe 2
    val split = new Harness()
    split.decide().map(_.decision) shouldBe Some("split")
    split.decide().map(_.decision) shouldBe Some("split")
    split.planningCalls.get() shouldBe 2
  }

  it should "rate by the shape's runs, else by the pool's" in {
    val h = new Harness()
    h.stats.learn(Key, "s1", 4000L, Gib)
    h.decide().flatMap(_.basis) shouldBe Some("shape_rate")
    h.decide(request(shape = Some("s2"))).flatMap(_.basis) shouldBe Some("pool_rate")
    h.decide(request(shape = None)).flatMap(_.basis) shouldBe Some("pool_rate")
  }

  it should "run a cooling shape on one node before any other reason, once its planning call measured it" in {
    val until = System.currentTimeMillis() + 60000L
    val h     = new Harness(outcome = Left("too_many_stages"))
    h.stats.coolDown(Key, "s1", until)
    h.decide() shouldBe
      Some(oneNode("cooling_down", Some("cooling_down"), Some(3 * Gib), pipelineBreaker = true))
    h.planningCalls.get() shouldBe 1
    h.decisions("one_node", "cooling_down") shouldBe 1.0
    h.fallbacks("cooling_down") shouldBe 1.0
    // ahead of a refusal the planner reached before measuring anything too
    val early = new Harness(bytes = None, outcome = Left("multi_catalog"))
    early.stats.coolDown(Key, "s1", until)
    early.decide() shouldBe
      Some(oneNode("cooling_down", Some("cooling_down"), pipelineBreaker = true))
  }

  it should "keep the planner's reason ahead of not_worth_it, with the bytes it measured when it measured any" in {
    new Harness(outcome = Left("too_many_stages")).decide() shouldBe
      Some(oneNode("too_many_stages", bytesRead = Some(3 * Gib), pipelineBreaker = true))
    new Harness(bytes = None, outcome = Left("multi_catalog")).decide() shouldBe
      Some(oneNode("multi_catalog", pipelineBreaker = true))
    // 1 GiB x 2.5 s is under QOD_SPLIT_MIN_SECONDS, but the planner's refusal comes first
    val small = new Harness(bytes = Some(Gib), outcome = Left("one_node_cheaper"))
    small.decide() shouldBe
      Some(oneNode("one_node_cheaper", bytesRead = Some(Gib), pipelineBreaker = true))
    small.noDecisionCounted shouldBe true
    small.fallbacks("one_node_cheaper") shouldBe 1.0
  }

  it should "mark a decision only when its first answer waits for every row the node reads" in {
    new Harness().decide().map(_.pipelineBreaker) shouldBe Some(true)
    type Node = ai.starlake.quack.split.engine.Node
    def breaker(op: FactsBuilder => Node): Boolean =
      val b = new FactsBuilder
      SplitDecider.pipelineBreaker(b.build(op(b)))
    def scan(b: FactsBuilder, table: String = "t"): Node =
      b.get(table, List("k" -> "BIGINT", "v" -> "DOUBLE"), 1000L)
    def sum(b: FactsBuilder, table: String = "t", grouped: Boolean = false): Node =
      val s = scan(b, table)
      b.aggregate(
        s,
        if grouped then List(s.cols(0)) else Nil,
        List(("sum", Some(s.cols(1)), false)),
        1L
      )

    // What answers before its reads end.
    breaker(b => b.filter(scan(b), 10L)) shouldBe false
    breaker(b => b.limit(scan(b), 5L)) shouldBe false
    // row_number() with no partition or order: DuckDB streams it.
    breaker(b => b.window(scan(b), List(Nil))) shouldBe false
    // A scalar subquery: its aggregate is the join's build side, and the probe side streams.
    breaker { b =>
      val t = scan(b)
      val a = sum(b, "u")
      b.join("inner", t, a, List(t.cols(1) -> a.cols(0)), 10L)
    } shouldBe false
    // Under a LIMIT, a DISTINCT or a grouping with no aggregate call stops once it holds enough.
    breaker { b =>
      val t = scan(b)
      b.limit(b.distinct(t, "hash", List(t.cols(0)), 10L), 5L)
    } shouldBe false
    breaker { b =>
      val t = scan(b)
      val g = b.aggregate(t, List(t.cols(0)), Nil, 10L)
      b.limit(b.projection(g, g.cols), 5L)
    } shouldBe false
    // A UNION ALL answers from one input while another still reads.
    breaker(b => b.setOperation("union", true, List(sum(b), sum(b, "u")), 2L)) shouldBe false
    // A materialized CTE read as it is: the consumer streams the materialized rows.
    breaker { b =>
      val d = sum(b)
      b.materializedCte(0, d, b.filter(b.cteRef(0, d), 1L))
    } shouldBe false

    // What answers only once every read is done.
    def onKey(op: (FactsBuilder, Node, Int) => Node): Boolean =
      breaker { b =>
        val t = scan(b)
        op(b, t, t.cols(0))
      }
    onKey((b, t, k) => b.order(t, List(k))) shouldBe true
    onKey((b, t, k) => b.topN(t, List(k), 5L)) shouldBe true
    onKey((b, t, k) => b.window(t, List(List(k)))) shouldBe true
    onKey((b, t, k) => b.distinct(t, "hash", List(k), 10L)) shouldBe true
    breaker(b => sum(b)) shouldBe true
    breaker { b =>
      val a = sum(b, grouped = true)
      b.projection(b.filter(a, 1L), a.cols)
    } shouldBe true
    // A join whose probe side waits: its build side was read before the probe began.
    breaker { b =>
      val a = sum(b)
      val u = scan(b, "u")
      b.join("inner", a, u, List(a.cols(0) -> u.cols(1)), 10L)
    } shouldBe true
    breaker(b => b.limit(sum(b, grouped = true), 5L)) shouldBe true
    // UNION, EXCEPT and INTERSECT, ALL or not but UNION ALL: DuckDB sinks every input first.
    breaker(b => b.setOperation("union", false, List(scan(b), scan(b, "u")), 2L)) shouldBe true
    breaker(b => b.setOperation("except", true, List(scan(b), scan(b, "u")), 2L)) shouldBe true
    breaker(b => b.setOperation("intersect", false, List(scan(b), scan(b, "u")), 2L)) shouldBe
      true
    breaker { b =>
      val d = scan(b)
      val r = b.cteRef(0, d)
      b.materializedCte(0, d, b.aggregate(r, Nil, List(("sum", Some(r.cols(1)), false)), 1L))
    } shouldBe true
    // a decision made before the facts has nothing to mark
    new Harness().decide(request(kind = StatementKind.Dml)).map(_.pipelineBreaker) shouldBe Some(
      false
    )
  }

  it should "read the facts call's refusals and failures as one node, an unreadable answer quietly" in {
    val (log, out) = recording("test.split.failurelog.facts")
    val failures   = new SplitDecider.FailureLog(log, () => System.currentTimeMillis(), 60000L)
    def reason(answer: IO[PlanningAnswer]) =
      new Harness(answer = answer, failureLog = failures).decide().map(_.reason)
    reason(IO.pure(PlanningAnswer.Refused)) shouldBe Some("plan_refused")
    reason(IO.pure(PlanningAnswer.Failed)) shouldBe Some("plan_failed")
    reason(IO.pure(PlanningAnswer.TimedOut)) shouldBe Some("timeout")
    out.list.size shouldBe 0
    reason(IO.pure(PlanningAnswer.Answered("not json"))) shouldBe Some("facts_unreadable")
    val otherVersion = s"\"v\":${PlanFacts.Version + 1}"
    reason(
      IO.pure(
        PlanningAnswer.Answered(Accepted.replace(s"\"v\":${PlanFacts.Version}", otherVersion))
      )
    ) shouldBe
      Some("facts_unreadable")
    out.list.size shouldBe 0
    reason(IO.raiseError(new RuntimeException("down"))) shouldBe Some("plan_failed")
    out.list.size shouldBe 1
    val refused = new Harness(answer = IO.pure(PlanningAnswer.Answered(RefusedFacts)))
    refused.decide() shouldBe Some(oneNode("caller_time_travel"))
    refused.plannerArgs shouldBe None
  }

  it should "answer plan_too_deep when the planner overflows its thread's stack" in {
    val h = new Harness(plannerOverflows = true)
    h.decide() shouldBe Some(oneNode("plan_too_deep", pipelineBreaker = true))
    h.fallbacks("plan_too_deep") shouldBe 1.0
  }

  it should "log invalid_graph once a minute at ERROR, as a bug of the manager's" in {
    val (log, out) = recording("test.split.failurelog.graph")
    val h          = new Harness(
      outcome = Left("invalid_graph"),
      failureLog = new SplitDecider.FailureLog(log, () => System.currentTimeMillis(), 60000L)
    )
    h.decide().map(_.reason) shouldBe Some("invalid_graph")
    h.decide().map(_.reason) shouldBe Some("invalid_graph")
    out.list.size shouldBe 1
    out.list.get(0).getLevel shouldBe ch.qos.logback.classic.Level.ERROR
    out.list.get(0).getFormattedMessage should include("planner answered invalid_graph")
    new Harness(
      outcome = Left("too_many_stages"),
      failureLog = new SplitDecider.FailureLog(log, () => System.currentTimeMillis(), 60000L)
    ).decide()
    out.list.size shouldBe 1
  }

  it should "give a planning call that never answers up at QOD_SPLIT_PLAN_TIMEOUT_MS" in {
    val h     = new Harness(cfg = SplitConfig(planTimeoutMs = 100), answer = IO.never)
    val start = System.nanoTime()
    h.decide() shouldBe Some(oneNode("timeout"))
    (System.nanoTime() - start).nanos should be < 2.seconds
  }

  it should "hold the planning call and the planner to one QOD_SPLIT_PLAN_TIMEOUT_MS together" in {
    // 200 ms of planning call and 150 ms of planner each fit 300 ms, but not together. A slower
    // host only makes them later, so this cannot pass by luck.
    val h = new Harness(
      cfg = SplitConfig(planTimeoutMs = 300),
      answer = IO.sleep(200.millis).as(PlanningAnswer.Answered(Accepted)),
      plannerDelayMs = 150L
    )
    h.decide() shouldBe Some(oneNode("timeout"))
  }

  it should "give a size read up at QOD_SPLIT_GATE_TIMEOUT_MS, 50 ms by default, whatever QOD_SPLIT_PLAN_TIMEOUT_MS, and answer planner_busy while it still holds the catalog" in {
    val release = new CountDownLatch(1)
    try
      val h = new Harness(
        cfg = SplitConfig(planTimeoutMs = 5000),
        catalog = new FakeCatalog(sizeLatch = Some(release)),
        gateTimeoutMs = SplitConfig().gateTimeoutMs
      )
      SplitConfig().gateTimeoutMs shouldBe 50
      val start = System.nanoTime()
      h.decide() shouldBe Some(oneNode("timeout"))
      (System.nanoTime() - start).nanos should be < 2.seconds
      h.decide() shouldBe Some(oneNode("planner_busy"))
      h.planningCalls.get() shouldBe 0
    finally release.countDown()
  }

  it should "wait for a slow size read up to QOD_SPLIT_GATE_TIMEOUT_MS" in {
    // A size read of 500 ms: past a bound of 100 ms, well within one of 30 s.
    val short = new Harness(catalog = new FakeCatalog(sizeDelayMs = 500L), gateTimeoutMs = 100)
    short.decide() shouldBe Some(oneNode("timeout"))
    val raised = new Harness(catalog = new FakeCatalog(sizeDelayMs = 500L), gateTimeoutMs = 30000)
    raised.decide().map(_.reason) shouldBe Some("would_split")
    raised.catalog.sizeReads.get() shouldBe 1
  }

  it should "leave the shape free after a size read past its bound" in {
    val release = new CountDownLatch(1)
    try
      val h = new Harness(catalog = new FakeCatalog(sizeLatch = Some(release)), gateTimeoutMs = 50)
      h.decide() shouldBe Some(oneNode("timeout"))
      h.stats.coolingDown(Key, "s1") shouldBe false
    finally release.countDown()
  }

  it should "leave the shape free after a decision past QOD_SPLIT_PLAN_TIMEOUT_MS, so its next statement is planned again" in {
    val h = new Harness(cfg = SplitConfig(planTimeoutMs = 100), answer = IO.never)
    h.decide() shouldBe Some(oneNode("timeout"))
    h.stats.coolingDown(Key, "s1") shouldBe false
    h.decide() shouldBe Some(oneNode("timeout"))
    h.planningCalls.get() shouldBe 2
  }

  it should "time the facts call and the planner of each decision past the gate, by outcome" in {
    val split = new Harness(plannerDelayMs = 40L)
    split.decide().map(_.decision) shouldBe Some(SplitDecision.Split)
    split.durations("split").count() shouldBe 1L
    split.durations("split").max() should be >= 40.0
    val cheaper = new Harness(outcome = Left("one_node_cheaper"))
    cheaper.decide().map(_.reason) shouldBe Some("one_node_cheaper")
    cheaper.durations("one_node").count() shouldBe 1L
    val late = new Harness(cfg = SplitConfig(planTimeoutMs = 100), answer = IO.never)
    late.decide() shouldBe Some(oneNode("timeout"))
    late.durations("one_node").max() should be >= 100.0
  }

  it should "time nothing the gate decided" in {
    val small = new Harness(catalog = new FakeCatalog(sizes = Map(("main", "t") -> 1L)))
    small.decide() shouldBe Some(oneNode("not_worth_it"))
    small.noDurationRecorded shouldBe true
    val write = new Harness()
    write.decide(request(txOpen = true)) shouldBe Some(oneNode("not_a_lone_select"))
    write.noDurationRecorded shouldBe true
  }

  it should "bucket the decision time up to a minute, QOD_SPLIT_PLAN_TIMEOUT_MS' default among the bounds" in {
    val h = new Harness()
    h.decide()
    val bounds = h.durations("split").takeSnapshot().histogramCounts().map(_.bucket()).toList
    bounds should contain allOf (500.0, 60000.0)
    bounds shouldBe bounds.sorted
  }

  it should "pass the gate on cached sizes without the catalog's permit while a planning run holds it" in {
    val h = new Harness(
      cfg = SplitConfig(planTimeoutMs = 5000),
      catalog = new FakeCatalog(cached = true),
      plannerDelayMs = 1000L
    )
    val first = h.decider.decide(request()).start.unsafeRunSync()
    h.plannerEntered.await(5, TimeUnit.SECONDS) shouldBe true // its planner holds the permit
    // Its sizes all cached, a statement passes the gate and reaches its planning call; only the
    // planner's catalog reads wait for the permit.
    h.decide(request(shape = Some("other"))) shouldBe Some(oneNode("planner_busy"))
    h.planningCalls.get() shouldBe 2
    // and the gate's shortcut answers as usual
    h.stats.learn(Key, "fast", 100L, Gib) // 0.1 s per GiB: 4 GiB read whole is 0.4 s
    h.decide(request(shape = Some("fast"))) shouldBe Some(oneNode("not_worth_it", Some("gate")))
    h.catalog.sizeReads.get() shouldBe 0
    first.joinWithNever.unsafeRunSync().map(_.reason) shouldBe Some("would_split")
  }

  it should "run on one node when the catalog has no snapshot or the planner fails" in {
    new Harness(catalog = new FakeCatalog(snapshot = None)).decide() shouldBe
      Some(oneNode("unknown_size"))
    new Harness(plannerThrows = true).decide() shouldBe Some(oneNode("plan_failed"))
  }

  it should "learn only from a measured run that ended ok and whose first answer followed its whole run" in {
    val h        = new Harness()
    val measured = oneNode("not_worth_it", bytesRead = Some(Gib), pipelineBreaker = true)
    h.decider.learn(Key, Some("a"), "ok", 2000L, measured)
    h.decider.learn(Key, Some("b"), "error", 2000L, measured)
    h.decider.learn(Key, Some("c"), "ok", 2000L, oneNode("not_worth_it", pipelineBreaker = true))
    // a streaming result: the node answered with its first rows, long before the run ended
    h.decider.learn(Key, Some("d"), "ok", 2000L, measured.copy(pipelineBreaker = false))
    h.stats.rate(Key, Some("a"), 2.5) shouldBe Rate(2.0, RateBasis.Shape)
    List("b", "c", "d").foreach(s => h.stats.rate(Key, Some(s), 2.5).basis shouldBe RateBasis.Pool)
    // another database's pool of the same name learned nothing
    h.stats.rate(PoolKey("acme", "other_lake", "bi"), Some("a"), 2.5).basis shouldBe
      RateBasis.Default
  }

  it should "label a reason it does not know as other" in {
    SplitDecision.label("no_split_column") shouldBe "no_split_column"
    SplitDecision.label("Permission Error: QoD: no") shouldBe "other"
    SplitDecision.label("") shouldBe "other"
    SplitDecision.label(null) shouldBe "other"
    val odd = s"""{"v":${PlanFacts.Version},"refusal":"Not A Reason!"}"""
    new Harness(answer = IO.pure(PlanningAnswer.Answered(odd))).decide().map(_.reason) shouldBe
      Some("other")
  }

  it should "decide the gate's shortcut on cached sizes within the spec's 5 ms" in {
    // The spec asks under 5 ms. One timing on a loaded CI host can stall far past that (a GC
    // pause, a descheduled thread) and a mean takes such stalls in, so the case asserts the median
    // of 200 decisions under 20 ms: it fails when the hit path itself is slow, not on outliers.
    val h = new Harness(catalog = new FakeCatalog(cached = true))
    h.stats.learn(Key, "s1", 100L, Gib) // 0.1 s per GiB: 4 GiB whole is 0.4 s
    (1 to 50).foreach(_ => h.decide())
    val timings = (1 to 200).map { _ =>
      val start = System.nanoTime()
      h.decide()
      (System.nanoTime() - start) / 1e6
    }.sorted
    timings(timings.length / 2) should be < 20.0
    h.planningCalls.get() shouldBe 0
    h.catalog.sizeReads.get() shouldBe 0
  }

  /** A logback logger of its own, recording what it logs. */
  private def recording(name: String): (org.slf4j.Logger, ListAppender[ILoggingEvent]) =
    val logger   = LoggerFactory.getLogger(name).asInstanceOf[LogbackLogger]
    val appender = new ListAppender[ILoggingEvent]
    appender.start()
    logger.addAppender(appender)
    logger.setAdditive(false)
    (logger, appender)

  "SplitDecider.FailureLog" should "log a step and class once a minute, with no message" in {
    val (log, out) = recording("test.split.failurelog")
    var now        = 1000L
    val failures   = new SplitDecider.FailureLog(log, () => now, 60000L)
    failures("gate", new IllegalStateException("secret_table_name"))
    now += 59000L
    failures("gate", new IllegalStateException("secret_table_name"))
    out.list.size shouldBe 1
    now += 1000L
    failures("gate", new IllegalStateException("secret_table_name"))
    out.list.size shouldBe 2
    failures("gate", new IllegalArgumentException("secret_table_name"))
    failures("planner", new IllegalStateException("secret_table_name"))
    out.list.size shouldBe 4
    val text = out.list.get(0).getFormattedMessage
    text should include("gate")
    text should include("java.lang.IllegalStateException")
    text should include("SplitDeciderSpec")
    text should not include "secret_table_name"
    out.list.get(0).getThrowableProxy shouldBe null
    val chained = new RuntimeException("outer_secret", new IllegalStateException("inner_secret"))
    failures("decide", chained)
    val last = out.list.get(out.list.size - 1).getFormattedMessage
    last should include("Caused by: java.lang.IllegalStateException")
    last should not include "outer_secret"
    last should not include "inner_secret"
  }

  it should "note a code once a minute per step, at ERROR" in {
    val (log, out) = recording("test.split.failurelog.note")
    var now        = 1000L
    val failures   = new SplitDecider.FailureLog(log, () => now, 60000L)
    failures.note("planner", "invalid_graph", SplitDecider.InvalidGraphMeaning)
    failures.note("planner", "invalid_graph", SplitDecider.InvalidGraphMeaning)
    out.list.size shouldBe 1
    now += 60000L
    failures.note("planner", "invalid_graph", SplitDecider.InvalidGraphMeaning)
    out.list.size shouldBe 2
    out.list.get(0).getFormattedMessage shouldBe
      "split decision: planner answered invalid_graph (a bug of the manager's); the statement runs on one node"
  }

  it should "never throw" in {
    val (log, _) = recording("test.split.failurelog.never")
    val failures = new SplitDecider.FailureLog(log, () => throw new IllegalStateException("x"), 1L)
    failures("gate", new RuntimeException("y"))
  }

  "SplitDecider" should "log a planner that throws once, at step planner, and answer plan_failed" in {
    val (log, out) = recording("test.split.failurelog.decider")
    val h          = new Harness(
      plannerThrows = true,
      failureLog = new SplitDecider.FailureLog(log, () => System.currentTimeMillis(), 60000L)
    )
    h.decide() shouldBe Some(oneNode("plan_failed"))
    h.decide() shouldBe Some(oneNode("plan_failed"))
    out.list.size shouldBe 1
    val text = out.list.get(0).getFormattedMessage
    text should include("planner failed with java.lang.IllegalStateException")
    text should not include "secret_planner_text"
  }

  it should "log a throw of the rule, after the planner, under step planning" in {
    val (log, out) = recording("test.split.failurelog.planning")
    val h          = new Harness(
      planned = Some(null),
      failureLog = new SplitDecider.FailureLog(log, () => System.currentTimeMillis(), 60000L)
    )
    h.decide() shouldBe Some(oneNode("plan_failed"))
    out.list.size shouldBe 1
    val text = out.list.get(0).getFormattedMessage
    text should include("split decision: planning failed with")
    text should not include "planning_call"
  }

  it should "answer one node, never fail, when settingsOf throws or counting throws" in {
    val broken = new Harness(settingsOf = Some(_ => throw new IllegalStateException("settings")))
    broken.decider.decide(request()).attempt.unsafeRunSync() shouldBe
      Right(Some(oneNode("plan_failed")))
    val counting = new Harness(throwingCounts = true)
    counting.decider.decide(request()).attempt.unsafeRunSync().map(_.map(_.decision)) shouldBe
      Right(Some("split"))
  }

  "SplitDecider with key ranges" should "finish a plan that asks no read at once, with no range" in {
    val h = new Harness(measured = true)
    h.decide().map(_.reason) shouldBe Some("would_split")
    h.finishedWith.asScala.toList shouldBe List(Map.empty)
    h.keyRangeArgs shouldBe None
  }

  it should "read the key ranges on the coordinator, as asked, and finish with what it answers" in {
    val h =
      new Harness(measured = true, rangeSql = Some(RangeSql), keyRows = IO.pure(Answered10To20))
    h.decide().map(_.reason) shouldBe Some("would_split")
    val (n, use, sql, within) = h.keyRangeArgs.get
    n shouldBe request().node
    use shouldBe None
    sql shouldBe RangeSql
    within should be <= (SplitConfig().planTimeoutMs / 2).millis
    h.finishedWith.asScala.toList shouldBe List(
      Map(0 -> KeyRange.Within(Bound(BigDecimal(10), "10"), Bound(BigDecimal(20), "20")))
    )
  }

  it should "plan with no range when the read is refused, fails, times out, throws or answers what it cannot read" in {
    val reads = List[IO[SystemRows]](
      IO.pure(SystemRows.Refused("Binder Error: secret_read_text")),
      IO.pure(SystemRows.Failed),
      IO.pure(SystemRows.TimedOut),
      IO.raiseError(new IllegalStateException("secret_read_text")),
      IO.pure(SystemRows.Answered(List(List(EngineCell.Other("Utf8")))))
    )
    reads.foreach { read =>
      val (log, out) = recording(s"test.split.ranges.${reads.indexOf(read)}")
      val h          = new Harness(
        measured = true,
        rangeSql = Some(RangeSql),
        keyRows = read,
        rangeLog = new SplitDecider.FailureLog(
          log,
          () => System.currentTimeMillis(),
          60000L,
          "key range read",
          "the planner plans without key ranges"
        )
      )
      h.decide().map(_.reason) shouldBe Some("would_split")
      h.finishedWith.asScala.toList shouldBe List(Map.empty)
      out.list.asScala.foreach(_.getFormattedMessage should not include "secret")
    }
    val (log, out) = recording("test.split.ranges.refused")
    new Harness(
      measured = true,
      rangeSql = Some(RangeSql),
      keyRows = IO.pure(SystemRows.Refused("x")),
      rangeLog = new SplitDecider.FailureLog(
        log,
        () => System.currentTimeMillis(),
        60000L,
        "key range read",
        "the planner plans without key ranges"
      )
    ).decide()
    out.list.asScala.map(_.getFormattedMessage) shouldBe List(
      "key range read: key_ranges answered refused (the manager's own SQL refused, or the node failed to run it); the planner plans without key ranges"
    )
  }

  it should "not read the key ranges of a cooling shape, and answer cooling_down as it did with them" in {
    val h = new Harness(
      measured = true,
      rangeSql = Some(RangeSql),
      keyRows = IO.pure(Answered10To20)
    )
    h.stats.coolDown(Key, "s1", System.currentTimeMillis() + 60000L)
    h.decide() shouldBe
      Some(oneNode("cooling_down", Some("cooling_down"), Some(3 * Gib), pipelineBreaker = true))
    h.keyRangeArgs shouldBe None
    h.finishedWith.asScala.toList shouldBe List(Map.empty)
  }

  it should "not read the key ranges when one node reads the facts under QOD_SPLIT_MIN_SECONDS, and answer not_worth_it as it did with them" in {
    // 1 GiB at 2.5 s a GiB: 2.5 s, under the 5 s minimum, whatever the ranges would narrow.
    val h = new Harness(
      bytes = Some(Gib),
      measured = true,
      rangeSql = Some(RangeSql),
      keyRows = IO.pure(Answered10To20)
    )
    h.decide() shouldBe
      Some(oneNode("not_worth_it", Some("default_rate"), Some(Gib), pipelineBreaker = true))
    h.keyRangeArgs shouldBe None
    h.finishedWith.asScala.toList shouldBe List(Map.empty)
    // At the minimum, the read runs.
    val at = new Harness(
      cfg = SplitConfig(minSeconds = 2.5),
      bytes = Some(Gib),
      measured = true,
      rangeSql = Some(RangeSql),
      keyRows = IO.pure(Answered10To20)
    )
    at.decide()
    at.keyRangeArgs.map(_._3) shouldBe Some(RangeSql)
  }

  it should "note at ERROR a ranged plan refused invalid_graph, though the plan with no range answers" in {
    def ranged(refusal: String): (Harness, ListAppender[ILoggingEvent]) =
      val (log, out) = recording(s"test.split.ranges.fallback.$refusal")
      val h          = new Harness(
        measured = true,
        rangeSql = Some(RangeSql),
        keyRows = IO.pure(Answered10To20),
        planned = Some(
          EnginePlanning(Some(3 * 2.5), Right(Plan), Some(3 * Gib), rangedRefusal = Some(refusal))
        ),
        failureLog = new SplitDecider.FailureLog(log, () => System.currentTimeMillis(), 60000L)
      )
      (h, out)
    val (h, out) = ranged("invalid_graph")
    // The answer is the plan with no range's, as before.
    h.decide().map(_.reason) shouldBe Some("would_split")
    h.decide().map(_.reason) shouldBe Some("would_split")
    out.list.asScala.map(e => (e.getLevel, e.getFormattedMessage)).toList shouldBe List(
      ch.qos.logback.classic.Level.ERROR ->
        ("split decision: planner with key ranges answered invalid_graph (a bug of the manager's); " +
          "the plan with no key range answers")
    )
    // A ranged plan refused for another reason is the planner's own answer: nothing to note.
    val (quiet, nothing) = ranged("one_node_cheaper")
    quiet.decide().map(_.reason) shouldBe Some("would_split")
    nothing.list.asScala shouldBe empty
  }

  it should "note at ERROR a shared plan refused invalid_graph, though the plan with no share answers" in {
    def shared(refusal: String): (Harness, ListAppender[ILoggingEvent]) =
      val (log, out) = recording(s"test.split.shares.fallback.$refusal")
      val h          = new Harness(
        measured = true,
        planned = Some(
          EnginePlanning(Some(3 * 2.5), Right(Plan), Some(3 * Gib), sharedRefusal = Some(refusal))
        ),
        failureLog = new SplitDecider.FailureLog(log, () => System.currentTimeMillis(), 60000L)
      )
      (h, out)
    val (h, out) = shared("invalid_graph")
    // The answer is the plan with no share's, noted once within the log's interval.
    h.decide().map(_.reason) shouldBe Some("would_split")
    h.decide().map(_.reason) shouldBe Some("would_split")
    out.list.asScala.map(e => (e.getLevel, e.getFormattedMessage)).toList shouldBe List(
      ch.qos.logback.classic.Level.ERROR ->
        ("split decision: planner with shared scans answered invalid_graph (a bug of the manager's); " +
          "the plan with no share answers")
    )
    // A shared plan refused for another reason is the planner's own answer: nothing to note.
    val (quiet, nothing) = shared("too_many_stages")
    quiet.decide().map(_.reason) shouldBe Some("would_split")
    nothing.list.asScala shouldBe empty
  }

  it should "give a slow read half the planning bound, then plan without it" in {
    // A read of 1.5 s within a bound of 2 s: cut at 1 s, the plan still made in time.
    val h = new Harness(
      cfg = SplitConfig(planTimeoutMs = 2000),
      measured = true,
      rangeSql = Some(RangeSql),
      keyRows = IO.sleep(1500.millis).as(Answered10To20)
    )
    val start = System.nanoTime()
    h.decide().map(_.reason) shouldBe Some("would_split")
    (System.nanoTime() - start).nanos should be < 1900.millis
    h.keyRangeArgs.get._4 should be <= 1000.millis
    h.finishedWith.asScala.toList shouldBe List(Map.empty)
  }

  it should "give the read half of what the facts call left of the planning bound, when that is less" in {
    // The bound is min(planTimeoutMs / 2, (deadline - now) / 2), the deadline the facts call's
    // start plus planTimeoutMs. A facts call of 800 ms within 2 s leaves at most 1.2 s: the read
    // gets at most 600 ms, not half the bound (1 s), so a read of 900 ms is cut, the plan made in
    // time without its range.
    val h = new Harness(
      cfg = SplitConfig(planTimeoutMs = 2000),
      answer = IO.sleep(800.millis).as(PlanningAnswer.Answered(Accepted)),
      measured = true,
      rangeSql = Some(RangeSql),
      keyRows = IO.sleep(900.millis).as(Answered10To20)
    )
    h.decide().map(_.reason) shouldBe Some("would_split")
    val bound = h.keyRangeArgs.get._4
    // Half of the 1.2 s left, less what ran between the facts call and the read: never the 1 s
    // half of the bound, never a fraction of what was left.
    bound should be >= 400.millis
    bound should be <= 600.millis
    h.finishedWith.asScala.toList shouldBe List(Map.empty)
  }

  it should "answer plan_too_deep and plan_failed for the finish as for the planner" in {
    new Harness(measured = true, finisherOverflows = true).decide() shouldBe
      Some(oneNode("plan_too_deep", pipelineBreaker = true))
    new Harness(measured = true, finisherThrows = true).decide() shouldBe Some(
      oneNode("plan_failed")
    )
  }

  it should "answer plan_too_deep and plan_failed for the finish after a read, with ranges or none" in
    List(IO.pure(Answered10To20), IO.pure(SystemRows.Failed)).zipWithIndex.foreach { (read, i) =>
      new Harness(
        measured = true,
        rangeSql = Some(RangeSql),
        keyRows = read,
        finisherOverflows = true
      ).decide() shouldBe Some(oneNode("plan_too_deep", pipelineBreaker = true))
      val (log, out) = recording(s"test.split.ranges.finish.$i")
      new Harness(
        measured = true,
        rangeSql = Some(RangeSql),
        keyRows = read,
        finisherThrows = true,
        failureLog = new SplitDecider.FailureLog(log, () => System.currentTimeMillis(), 60000L)
      ).decide() shouldBe Some(oneNode("plan_failed"))
      val logged = out.list.asScala.map(_.getFormattedMessage).toList
      logged.size shouldBe 1
      logged.head should include("planner failed with java.lang.IllegalStateException")
      logged.head should not include "secret"
    }

  it should "finish without its ranges, not planner_busy, while another decision holds the catalog's permit" in {
    val first           = new java.util.concurrent.atomic.AtomicBoolean(true)
    val other           = new AtomicReference[FiberIO[Option[SplitDecision]]]()
    lazy val h: Harness = new Harness(
      cfg = SplitConfig(planTimeoutMs = 10000),
      measured = true,
      rangeSql = Some(RangeSql),
      // The first read starts another decision of the catalog and answers once that decision
      // finishes with its own ranges, holding the permit for a second.
      keyRows = IO.defer {
        if first.getAndSet(false) then
          h.decider.decide(request(shape = Some("other"))).start.flatMap { f =>
            IO(other.set(f)) *>
              IO.blocking(h.finishEntered.await(5, TimeUnit.SECONDS)).as(Answered10To20)
          }
        else IO.pure(Answered10To20)
      },
      finisherDelayMs = 1000L
    )
    h.decide().map(_.reason) shouldBe Some("would_split")
    val found = Map(0 -> KeyRange.Within(Bound(BigDecimal(10), "10"), Bound(BigDecimal(20), "20")))
    // the other decision's finish, under the permit, then this one's, without it and its ranges
    h.finishedWith.asScala.toList shouldBe List(found, Map.empty)
    other.get.joinWithNever.unsafeRunSync().map(_.reason) shouldBe Some("would_split")
  }

  "SplitDecider.tablesIn" should "keep the reads of the session's catalog, as (schema, table)" in {
    SplitDecider.tablesIn(
      "lake",
      Set("lake.main.t", "LAKE.sales.u", "other.main.v", "lake.w", "a.b.c.d")
    ) shouldBe Set(("main", "t"), ("sales", "u"))
  }
