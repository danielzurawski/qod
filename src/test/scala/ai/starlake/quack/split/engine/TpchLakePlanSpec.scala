package ai.starlake.quack.split.engine

import ai.starlake.acl.model.Config
import ai.starlake.quack.{EngineConfig, SplitConfig}
import ai.starlake.quack.edge.adapter.{PlanningAnswer, SystemRows}
import ai.starlake.quack.edge.authz.NodePrincipal
import ai.starlake.quack.model.{PoolKey, Role, RunningNode, SplitSettings, StatementKind}
import ai.starlake.quack.observability.metrics.SplitInstruments
import ai.starlake.quack.route.{PoolSnapshot, RoutingRefs}
import ai.starlake.quack.split.{
  ShapeStats,
  SplitCallers,
  SplitCatalogAccess,
  SplitDecider,
  SplitDecision,
  SplitRequest
}
import cats.effect.IO
import cats.effect.unsafe.implicits.global
import io.circe.parser.parse
import io.micrometer.core.instrument.simple.SimpleMeterRegistry
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.nio.file.{Files, Path, Paths}
import java.time.Instant
import java.util.concurrent.atomic.AtomicReference

/** The split decision, planner included, over TPC-H facts and catalogs recorded on DuckLake, with
  * no node and no Postgres: the 22 queries and the shapes of [[TpchLake.Shapes]], under the default
  * settings and under the end to end tests' settings that split whatever the planner can cut, on
  * idle pools. Two recordings: the layout of [[TpchLake]] at scale factor 1 on the end to end's
  * four nodes ([[TpchLakeRecordingSpec]]), and a user's scale factor 1000 in its two schemas
  * ([[TpchSf1000]]) on the benchmark's eight nodes, and on four beside them. Every answer, with the
  * planner's predicted times, is pinned in each recording's `outcomes.txt`;
  * `QOD_UPDATE_RECORDINGS=1` writes them instead. The headline answers are also checked here, so a
  * file rewritten by mistake cannot hide them.
  */
class TpchLakePlanSpec extends AnyFlatSpec with Matchers:
  import TpchLakePlans.*

  private lazy val sf1 = outcomes(Dir, "sf1", "USE lake.main", Sf1Nodes)

  private lazy val sf1000: Map[String, List[String]] = TpchSf1000.Schemas
    .map(s => s -> outcomes(TpchSf1000.Dir.resolve(s), s"sf1000 $s", s"USE lake.$s", Sf1000Nodes))
    .toMap

  private def answers(
      lines: List[String],
      label: String,
      profile: String,
      names: List[String]
  ): List[String] =
    names.map(n =>
      lines.find(_.startsWith(s"$n $label $profile ")).getOrElse(fail(s"$n $label missing"))
    )

  private def pin(dir: Path, lines: List[String]): Unit =
    val pinned = dir.resolve("outcomes.txt")
    if sys.env.get("QOD_UPDATE_RECORDINGS").contains("1") then
      Files.writeString(pinned, lines.mkString("", "\n", "\n"))
    Files.readString(pinned).linesIterator.toList shouldBe lines

  "the split decision over TPC-H on DuckLake" should "answer every statement as pinned" in {
    pin(Dir, sf1)
    TpchSf1000.Schemas.foreach(s => pin(TpchSf1000.Dir.resolve(s), sf1000(s)))
  }

  it should "split every TPC-H query at scale factor 1 under the end to end settings" in {
    all(answers(sf1, "sf1 n4", "forced", TpchLake.Queries)) should include(" split stages=")
  }

  it should "keep every TPC-H query on one node at scale factor 1 by default" in {
    // QOD_SPLIT_MIN_BYTES (2 GiB) is past lineitem's 0.2 GB.
    all(answers(sf1, "sf1 n4", "default", TpchLake.Queries)) should include(
      " one_node not_worth_it"
    )
  }

  it should "distribute at scale factor 1000 on eight nodes by default every TPC-H query but those it pins to one node" in
    TpchSf1000.Schemas.foreach { s =>
      val onOne = OneNodeAtSf1000(s)
      val label = s"sf1000 $s n$BenchmarkNodes"
      val lines = answers(sf1000(s), label, "default", TpchLake.Queries)
      lines
        .filter(_.contains(" one_node "))
        .map(_.split(' ').head) shouldBe onOne.keys.toList.sorted
      onOne.foreach((q, reason) =>
        lines.find(_.startsWith(s"$q $label default ")).get should
          startWith(s"$q $label default one_node $reason ")
      )
      all(lines.filterNot(_.contains(" one_node "))) should include(" split stages=")
    }

  it should "distribute at scale factor 1000 on eight nodes under the end to end settings every TPC-H query" in
    TpchSf1000.Schemas.foreach { s =>
      all(answers(sf1000(s), s"sf1000 $s n$BenchmarkNodes", "forced", TpchLake.Queries)) should
        include(" split stages=")
    }

  it should "keep on four nodes by default the TPC-H queries it predicts gain less" in {
    // On four nodes q09 and q11 gain less than QOD_SPLIT_MIN_GAIN (1.5) in both schemas, and q05
    // and q08 on by_date, where lineitem is cut by date only: the comparison that set the benchmark
    // at eight. On by_key q05 and q08 split, since lineitem stays in its order key ranges and the
    // joins' other sides move into them by range exchanges instead of hashing lineitem.
    val gainLess =
      Map("by_key" -> List("q09", "q11"), "by_date" -> List("q05", "q08", "q09", "q11"))
    TpchSf1000.Schemas.foreach { s =>
      answers(sf1000(s), s"sf1000 $s n4", "default", TpchLake.Queries)
        .filter(_.contains(" one_node "))
        .map(_.split(' ').toList)
        .collect { case q :: _ :: _ :: _ :: _ :: _ :: reason :: _ => q -> reason }
        .toMap shouldBe OneNodeAtSf1000(s) ++ gainLess(s).map(_ -> SplitDecider.NotWorthIt)
    }
  }

  it should "broadcast supplier and keep lineitem in its order key ranges for q05 at scale factor 1000" in {
    val dir     = TpchSf1000.Dir.resolve("by_key")
    val catalog =
      new RecordedCatalog(RecordedCatalog.read(Files.readString(dir.resolve("catalog.json"))))
    val facts  = Files.readString(dir.resolve("q05.facts"))
    val (d, _) =
      decide(
        catalog,
        facts,
        "q05",
        "USE lake.by_key",
        SplitConfig(),
        EngineConfig(),
        BenchmarkNodes
      )
    val g = d.plan.getOrElse(fail("q05 not planned")).plan.graph
    // Each get's table by its operator id, as the facts name it.
    val tables: Map[Int, String] = parse(facts)
      .fold(e => throw e, identity)
      .hcursor
      .downField("operators")
      .focus
      .flatMap(_.asArray)
      .getOrElse(Vector.empty)
      .flatMap { op =>
        val c = op.hcursor
        for
          id    <- c.get[Int]("id").toOption
          _     <- c.get[String]("type").toOption.filter(_ == "get")
          table <- c.get[String]("table").toOption
        yield id -> table
      }
      .toMap
    def table(r: StageRead): String = tables.getOrElse(r.op, s"op ${r.op}")
    def readsOf(stage: Int)         =
      g.stage(stage).reads.map(r => s"${table(r)}:${r.cut.fold("whole")(_.column)}").mkString(",")
    val shown = g.exchanges
      .map(e =>
        s"${e.id} ${e.kind.wire} from=${e.from} keys=${e.keys.map(_.col).mkString(",")} " +
          s"reads=${readsOf(e.from)}"
      )
      .mkString("\n")
    withClue(s"q05's exchanges:\n$shown\n") {
      val broadcasts = g.exchanges.filter(_.kind == ExchangeKind.Broadcast)
      broadcasts should not be empty
      all(broadcasts.map(e => g.stage(e.from).reads.map(table))) should contain("supplier")
      g.exchanges.map(_.kind) should contain(ExchangeKind.Range)
      val lineitemStages = g.stages
        .filter(
          _.reads.exists(r => table(r) == "lineitem" && r.cut.exists(_.column == "l_orderkey"))
        )
        .map(_.id)
        .toSet
      lineitemStages should not be empty
      all(g.exchanges.filter(e => lineitemStages(e.from)).map(_.kind)) shouldBe ExchangeKind.Gather
    }
  }

object TpchLakePlans:

  /** The recording: `catalog.json`, one `<name>.facts` per statement and `outcomes.txt`. */
  val Dir: Path = Paths.get("src/test/resources/engine/tpch-lake")

  /** The pool sizes each recording is planned on: the end to end's four nodes at scale factor 1; at
    * scale factor 1000 the benchmark's eight, then four for comparison.
    */
  val Sf1Nodes: List[Int]    = List(4)
  val BenchmarkNodes: Int    = 8
  val Sf1000Nodes: List[Int] = List(BenchmarkNodes, 4)

  /** The settings each answer is planned under: the defaults, and the end to end tests' (split
    * whatever the planner can cut, small partitions and broadcasts). Their values are
    * `EngineExecutionE2ESpec.EngineHocon`'s.
    */
  val Profiles: List[(String, SplitConfig, EngineConfig)] = List(
    ("default", SplitConfig(), EngineConfig()),
    (
      "forced",
      SplitConfig(
        minBytes = 0,
        minSeconds = 0,
        defaultSecPerGib = 1000000,
        minGain = 1,
        smallTableBytes = 4096,
        cooldownMin = 0,
        planTimeoutMs = 30000
      ),
      EngineConfig(broadcastMaxBytes = 4096, targetPartitionBytes = 65536)
    )
  )

  /** What the defaults keep on one node at scale factor 1000 on the benchmark's eight nodes, per
    * schema: query to reason. On `by_date`, q14's month of `lineitem` lies in 12 of its 946
    * date-sorted files, so one node reads little, and `lineitem` cuts by date only: a distributed
    * plan hashes both sides on the part key, `part` whole (200 million rows). Under the default
    * cost model its cheapest plan is one task, priced over one node.
    */
  val OneNodeAtSf1000: Map[String, Map[String, String]] = Map(
    "by_key"  -> Map.empty,
    "by_date" -> Map("q14" -> "one_node_cheaper")
  )

  /** Every recorded statement: the 22 queries, then the shapes. */
  def names: List[String] = TpchLake.Queries ++ TpchLake.Shapes.map(_._1)

  /** One line per pool size in `nodeCounts`, statement of `statements` (TPC-H's by default) and
    * profile of the recording in `dir`, its session path `use`: `<name> <label> n<nodes> <profile>
    * split stages=S tasks=T`, or `... one_node <reason>`, then what the planner predicted
    * (`one_node_sec`, `split_sec`, `gain`) when it measured the tables. A statement whose text
    * `texts` holds reads the tables the router finds in it; any other, the tables of its facts.
    * Each key range read the planner asks is answered by `ranges` from its text (by default it
    * fails, so nothing is narrowed).
    */
  def outcomes(
      dir: Path,
      label: String,
      use: String,
      nodeCounts: List[Int],
      statements: List[String] = names,
      texts: Map[String, String] = Map.empty,
      ranges: String => SystemRows = _ => SystemRows.Failed
  ): List[String] =
    val catalog = new RecordedCatalog(
      RecordedCatalog.read(Files.readString(dir.resolve("catalog.json")))
    )
    for
      nodes                    <- nodeCounts
      name                     <- statements
      (profile, split, engine) <- Profiles
    yield
      val facts          = Files.readString(dir.resolve(s"$name.facts"))
      val (d, predicted) =
        decide(catalog, facts, name, use, split, engine, nodes, texts.get(name), ranges)
      s"$name $label n$nodes $profile ${describe(d)}${predicted.fold("")(" " + _.shown)}"

  def describe(d: SplitDecision): String =
    d.plan match
      case Some(p) if d.decision == SplitDecision.Split =>
        s"split stages=${p.plan.graph.stages.size} tasks=${p.plan.graph.taskCount}"
      case _ => s"one_node ${d.reason}"

  /** An outcome line without what moves with a recording's file sizes: the tasks and the
    * predictions. The live recording specs compare these.
    */
  def decisionOnly(line: String): String =
    line.replaceAll(" tasks=[0-9]+", "").replaceAll(" (one_node_sec|split_sec|gain)=[0-9.]+", "")

  /** What the planner predicted: the seconds on one node, and distributed when its search found a
    * plan, also one it judged no cheaper than one node.
    */
  final case class Predicted(oneNodeSec: Double, splitSec: Option[Double]):
    def gain: Option[Double] = splitSec.filter(_ > 0).map(oneNodeSec / _)

    def shown: String =
      def f(digits: Int, x: Double) = s"%.${digits}f".formatLocal(java.util.Locale.ROOT, x)
      (s"one_node_sec=${f(1, oneNodeSec)}" ::
        splitSec.map(s => s"split_sec=${f(1, s)}").toList ++
        gain.map(g => s"gain=${f(2, g)}").toList).mkString(" ")

  private val Key   = PoolKey("t", "t_lake", "bi")
  private val Alice = NodePrincipal("u-1", "alice", Some("t"), superuser = false, system = false)

  private def idle(nodes: Int): List[RunningNode] = (0 until nodes).toList.map(i =>
    RunningNode(
      s"n$i",
      Key,
      Role.Dual,
      "127.0.0.1",
      21900 + 2 * i,
      "tok",
      None,
      None,
      Instant.EPOCH
    )
  )

  /** The tables of the session catalog `lake` that `facts` reads, as the router names them. */
  def reads(facts: String): Set[String] =
    val doc = parse(facts).fold(e => throw e, identity)
    doc.hcursor
      .downField("operators")
      .focus
      .flatMap(_.asArray)
      .getOrElse(Vector.empty)
      .flatMap { op =>
        val c = op.hcursor
        for
          _      <- c.get[String]("type").toOption.filter(_ == "get")
          schema <- c.get[String]("schema").toOption
          table  <- c.get[String]("table").toOption
        yield s"lake.$schema.$table"
      }
      .toSet

  /** The tables `text` reads, as the router names them for the decider: what it finds in the text
    * under the session path of `use` (`USE <catalog>.<schema>`), so also the tables of a statement
    * whose facts the node refused, which name none.
    */
  def routedReads(text: String, use: String): Set[String] =
    use.stripPrefix("USE ").split('.').toList match
      case List(catalog, schema) =>
        RoutingRefs.extract(text, Config.forDuckDB(catalog, schema)).reads
      case _ => sys.error(s"not a session path: $use")

  /** The decider's answer for `facts` on `nodes` idle nodes that serve the exchange, its catalog
    * `catalog`, its session path `use`, the facts call answering `facts` and the planner the
    * engine's own, with what that planner predicted. The tables it reads are those the router finds
    * in `text` when given ([[routedReads]]), else those of `facts`. The key range read is answered
    * by `ranges` from the read's text; the default reads nothing, so the planner plans with no
    * range.
    */
  def decide(
      catalog: SplitCatalogAccess,
      facts: String,
      name: String,
      use: String,
      split: SplitConfig,
      engine: EngineConfig,
      nodes: Int,
      text: Option[String] = None,
      ranges: String => SystemRows = _ => SystemRows.Failed
  ): (SplitDecision, Option[Predicted]) =
    val predicted                     = new AtomicReference[Option[Predicted]](None)
    val planner: SplitDecider.Planner = (answer, cat, alias, snapshot, n, settings, cost) =>
      val step = EnginePlanner.prepare(answer, cat, alias, snapshot, n, settings, cost)
      step match
        case EngineStep.Done(planning) => predicted.set(planning.oneNodeSec.map(Predicted(_, None)))
        case _                         => ()
      step
    val finisher: SplitDecider.Finisher = (prepared, found) =>
      val planning = EnginePlanner.finish(prepared, found)
      val splitSec = planning.outcome match
        case Right(plan)              => Some(plan.predictedSec)
        case Left("one_node_cheaper") => searched(prepared, found)
        case Left(_)                  => None
      predicted.set(planning.oneNodeSec.map(Predicted(_, splitSec)))
      planning
    val pool    = idle(nodes)
    val decider = new SplitDecider(
      cfg = split,
      engine = engine,
      settingsOf = _ => Some(SplitSettings(enabled = true)),
      catalogOf = _ => Some(catalog),
      planning = (_, _, _, _, _, _) => IO.pure(PlanningAnswer.Answered(facts)),
      exchangeAddress = n => Some(s"127.0.0.1:${n.port + 1}"),
      rates = new ExchangeRates(),
      stats = new ShapeStats(),
      callers = new SplitCallers,
      instruments = new SplitInstruments(new SimpleMeterRegistry),
      keyRanges = (_, _, sql, _, _) => IO.pure(ranges(sql)),
      planner = planner,
      finisher = finisher
    )
    val request = SplitRequest(
      poolKey = Key,
      kindWire = "ducklake",
      alias = Some("lake"),
      use = Some(use),
      snapshot = PoolSnapshot(Key, pool, Map.empty),
      node = pool.head,
      principal = Alice,
      user = "alice",
      sql = name,
      reads = text.fold(reads(facts))(routedReads(_, use)),
      shape = Some(name),
      kind = StatementKind.Select,
      txOpen = false,
      multiStatement = false
    )
    val d = decider.decide(request).unsafeRunSync().getOrElse(sys.error(s"$name: no decision"))
    (d, predicted.get)

  /** The seconds the planner's search predicts for its cheapest plan, which the planner then judged
    * no cheaper than one node and so does not return: the same narrowed leaves and search.
    */
  private def searched(prepared: Prepared, found: Map[Int, KeyRange]): Option[Double] =
    val leaves = EnginePlanner.narrowedLeaves(prepared, found)
    val search =
      new Search(
        prepared.facts,
        leaves,
        prepared.settings,
        prepared.cost,
        prepared.nodes,
        Set.empty
      )
    search.run().toOption.map((best, _) => search.total(best))
