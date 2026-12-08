package ai.starlake.quack.split.engine

import io.circe.Json
import io.circe.parser.parse
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.nio.file.{Files, Path, Paths}
import scala.jdk.CollectionConverters.*

/** The 22 TPC-H stage graphs qod-node's composition test runs (`native/qod-node/tests/golden/
  * stage-sql/qNN.graph`, plan 3) are the ones this planner chooses: for each query's facts as
  * qod-node answers them over dbgen's SF0.01 (`src/test/resources/engine/tpch-stage-facts`, written
  * by `stage_sql_tpch_test --write-facts`), on eight nodes at the default settings and 2.5 s/GiB,
  * the estimates times 10000 and the gets read as DuckLake gets of a catalog with TpchSf100's sizes
  * and SF0.01's key ranges (plan 3, Appendix A). A planner change that moves a graph fails here,
  * naming the query: regenerate the graphs with [[WriteTpchStageGraphs]] and run qod-node's
  * `stage_sql_tpch` again.
  */
class TpchStageGraphsSpec extends AnyFlatSpec with Matchers:
  import TpchStageGraphsSpec.*

  "the planner" should "choose plan 3's stage graph for every TPC-H query" in {
    val moved = TpchFacts.Names.flatMap { name =>
      val (hash, graph)       = checkedIn(name)
      val (factsHash, chosen) = planned(name)
      withClue(s"$name: the facts were written by another qod-node than the graph's: ") {
        factsHash shouldBe hash
      }
      Option.when(StageGraph.json(chosen) != graph)(name)
    }
    moved shouldBe empty
  }

  it should "split q01's aggregate when DuckDB estimates its groups as on a DuckLake table" in {
    // DuckLake keeps no count of a column's distinct values: DuckDB estimates q01's groups, and the
    // projection and order above them, at its input's rows, where the native tables give 5.
    val p = planning("q01", groupsAsRows = true)
    p.outcome match
      case Right(plan) =>
        plan.graph.stages.flatMap(_.ops.filter(_.op == 1).map(_.mode)) shouldBe
          List(OpMode.Partial, OpMode.Final)
      case Left(reason) => fail(s"q01 not planned: $reason")
  }

object TpchStageGraphsSpec:
  val FactsDir: Path  = Paths.get("src/test/resources/engine/tpch-stage-facts")
  val GraphsDir: Path = Paths.get("native/qod-node/tests/golden/stage-sql")

  private val Sf001Keys = Map(
    "lineitem" -> 60000L,
    "orders"   -> 60000L,
    "partsupp" -> 2000L,
    "customer" -> 1500L,
    "part"     -> 2000L,
    "supplier" -> 100L
  )

  val catalog: FakeCatalog = new FakeCatalog(
    FakeCatalog.TpchSf100.tables.map(t => Sf001Keys.get(t.name).fold(t)(k => t.copy(keys = k)))
  )

  /** A checked-in graph file: its facts hash and its graph's JSON. */
  def checkedIn(name: String): (String, String) =
    val lines = Files.readAllLines(GraphsDir.resolve(s"$name.graph")).asScala.toList
    def field(key: String): String =
      lines.collectFirst { case l if l.startsWith(key + " ") => l.drop(key.length + 1) }.get
    (field("hash"), field("graph"))

  /** A query's facts as qod-node answered them, read. */
  def facts(name: String): PlanFacts =
    PlanFacts.read(Files.readString(FactsDir.resolve(s"$name.facts"))) match
      case Right(FactsAnswer.Described(f)) => f
      case other                           => throw new IllegalStateException(s"$name: $other")

  /** The facts' hash and the graph the planner chooses for them. */
  def planned(name: String): (String, StageGraph) =
    val doc = parse(Files.readString(FactsDir.resolve(s"$name.facts"))).fold(e => throw e, identity)
    val hash = doc.hcursor.get[String]("hash").fold(e => throw e, identity)
    (hash, planning(name).outcome.fold(r => throw new IllegalStateException(s"$name: $r"), _.graph))

  /** The planner's answer for a query's facts, the estimates times 10000. With `groupsAsRows`, the
    * first aggregate and every operator after it (ids are post-order: for q01, the projection and
    * the order above it) are estimated at the aggregate's input rows, as DuckDB estimates them over
    * a DuckLake table, which holds no count of distinct values.
    */
  def planning(name: String, groupsAsRows: Boolean = false): EnginePlanning =
    val doc = parse(Files.readString(FactsDir.resolve(s"$name.facts"))).fold(e => throw e, identity)
    val operators = doc.hcursor.downField("operators").focus.flatMap(_.asArray).get.map(_.hcursor)
    def field[A: io.circe.Decoder](c: io.circe.HCursor, key: String): A =
      c.get[A](key).fold(e => throw e, identity)
    val aggregate = operators.find(c => field[String](c, "type") == "aggregate")
    val asRows    = aggregate.filter(_ => groupsAsRows).map { a =>
      val input = field[List[Int]](a, "children").head
      field[Int](a, "id") -> operators
        .find(c => field[Int](c, "id") == input)
        .map(field[Long](_, "estimate"))
        .get
    }
    val scaled = doc.hcursor
      .downField("operators")
      .withFocus(_.mapArray(_.map { op =>
        val c        = op.hcursor
        val id       = field[Int](c, "id")
        val estimate = asRows match
          case Some((aggregateId, rows)) if id >= aggregateId => rows
          case _                                              => field[Long](c, "estimate")
        val out = op.deepMerge(Json.obj("estimate" -> Json.fromLong(estimate * 10000L)))
        if c.get[String]("type").toOption.contains("get") then
          out.deepMerge(Json.obj("kind" -> Json.fromString("ducklake")))
        else out
      }))
      .top
      .get
    EnginePlanner.plan(
      PlanFacts.read(scaled),
      catalog,
      "memory",
      1L,
      8,
      EngineSettings.Default,
      CostModel(2.5)
    )

  /** Writes every query's graph file as the planner chooses it now, for qod-node's test. */
  def write(dir: Path): Unit =
    Files.createDirectories(dir)
    TpchFacts.Names.foreach { name =>
      val (hash, graph) = planned(name)
      Files.writeString(
        dir.resolve(s"$name.graph"),
        s"hash $hash\ngraph ${StageGraph.json(graph)}\n"
      )
    }

/** Writes the 22 graph files as the planner chooses them now ([[TpchStageGraphsSpec.write]]), into
  * the directory given, else qod-node's `native/qod-node/tests/golden/stage-sql`:
  * `sbt "Test/runMain ai.starlake.quack.split.engine.WriteTpchStageGraphs"`.
  */
object WriteTpchStageGraphs:
  def main(args: Array[String]): Unit =
    val dir = args.headOption.fold(TpchStageGraphsSpec.GraphsDir)(Paths.get(_))
    TpchStageGraphsSpec.write(dir)
    println(s"wrote ${TpchFacts.Names.size} graphs to $dir")
