package ai.starlake.quack.split.engine

import ai.starlake.quack.ondemand.runtime.QodNodeTestBinary
import io.circe.Json
import io.circe.parser.parse
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.nio.file.{Files, Path, Paths}
import scala.sys.process.{Process, ProcessLogger}

/** The differential test of the distributed engine, a gate before it ships: queries generated from
  * a seed ([[DifferentialQueries]]) over dbgen's scale factor 0.01, each planned by this planner
  * from the facts qod-node answers for it, its graph composed by qod-node's `stage_sql_diff_test`
  * (every task on one DuckDB, through the in-process exchange) and compared with the query's own
  * answer: in order when the query orders every column, else as multisets; a DOUBLE or FLOAT cell
  * within a relative 1e-9 (summed in another order), every other cell exactly. Planned as
  * [[TpchStageGraphsSpec]] plans the 22 (the estimates times 10000, the gets read as DuckLake gets
  * of a catalog with TPC-H SF100's sizes and SF0.01's key ranges, eight nodes) under two profiles:
  * the defaults, and `eager`, which splits whatever the planner can cut, into small partitions and
  * with no broadcast past 4 KiB.
  *
  * `QOD_DIFF_SEED` (default 1) and `QOD_DIFF_COUNT` (default 160) pick the queries. Needs
  * `stage_sql_diff_test` (a qod-node build with `-DQOD_NODE_TESTS=ON`: beside `QOD_NODE_BIN`, or
  * `QOD_NODE_DIFF_TEST`) and DuckDB's `tpch` extension; cancels without them.
  */
class EngineDifferentialSpec extends AnyFlatSpec with Matchers:
  import EngineDifferentialSpec.*

  private lazy val seed  = sys.env.get("QOD_DIFF_SEED").map(_.toLong).getOrElse(1L)
  private lazy val count = sys.env.get("QOD_DIFF_COUNT").map(_.toInt).getOrElse(160)

  private lazy val queries = DifferentialQueries.generate(seed, count)

  "the generated queries" should "be the same for a seed, uniquely named, of every family" in {
    DifferentialQueries.generate(seed, count) shouldBe queries
    queries.map(_.name).distinct.size shouldBe count
    queries.map(_.family).toSet shouldBe DifferentialQueries.Families.toSet
    all(queries.map(_.sql)) should not include "\n"
    all(queries.map(_.sql)) should not include "\t"
  }

  they should "all bind, each answering its facts" in withFacts { (_, dir) =>
    val refused = queries.filter(q => Files.exists(dir.resolve(s"${q.name}.nofacts")))
    withClue(
      refused
        .map(q =>
          s"${q.name}: ${Files.readString(dir.resolve(s"${q.name}.nofacts")).trim}\n  ${q.sql}"
        )
        .mkString("\n", "\n", "\n")
    ) {
      refused shouldBe empty
    }
  }

  Profiles.foreach { (profile, settings, cost, kinds) =>
    they should s"answer, composed from the planner's stages, what each answers alone ($profile)" in
      withFacts { (tsv, dir) =>
        val out     = Files.createDirectories(dir.resolve(profile))
        val planned = queries.map(q =>
          q -> plan(Files.readString(dir.resolve(s"${q.name}.facts")), settings, cost)
        )
        planned.foreach {
          case (q, Right((hash, graph))) =>
            Files.writeString(
              out.resolve(s"${q.name}.graph"),
              s"hash $hash\ngraph ${StageGraph.json(graph)}\n"
            )
          case _ => ()
        }
        val split         = planned.collect { case (q, Right((_, g))) => q -> g }
        val (code, lines) = compose(tsv, out)
        val differs       = lines.filter(_.startsWith("DIFFERS ")).toList
        info(s"$profile: ${split.size} of ${queries.size} split; " + coverage(split.map(_._2)))
        withClue(
          lines
            .filter(l => l.startsWith("DIFFERS") || l.startsWith("  "))
            .mkString("\n", "\n", "\n")
        ) {
          differs shouldBe empty
        }
        lines.last shouldBe s"stage_sql_diff: composed ${split.size}, differ 0"
        code shouldBe 0
        // The gate is only as good as what it splits: most queries, every exchange kind the profile
        // allows (`eager` broadcasts nothing past 4 KiB) and both halves of an aggregate.
        split.size should be >= queries.size * 8 / 10
        val graphs = split.map(_._2)
        graphs.flatMap(_.exchanges.map(_.kind)).toSet shouldBe kinds
        graphs.flatMap(_.stages.flatMap(_.ops.map(_.mode))).toSet shouldBe OpMode.values.toSet
      }
  }

  /** The queries file and their facts, written once per run by `--facts`. */
  private lazy val facts: Either[String, (Path, Path)] =
    binary.toRight("stage_sql_diff_test (a qod-node build with -DQOD_NODE_TESTS=ON)").flatMap {
      bin =>
        val dir = Files.createTempDirectory("qod-engine-diff").toRealPath()
        val tsv = dir.resolve("queries.tsv")
        Files.writeString(tsv, DifferentialQueries.tsv(queries))
        val (code, lines) = diffTest(bin, "--facts", tsv, dir)
        code match
          case 0  => Right((tsv, dir))
          case 77 => Left("DuckDB's tpch extension")
          case _  =>
            throw new IllegalStateException(s"--facts exited $code:\n${lines.mkString("\n")}")
    }

  private def withFacts(test: (Path, Path) => Any): Any =
    facts match
      case Left(missing)     => cancel(s"the differential test needs $missing")
      case Right((tsv, dir)) => test(tsv, dir)

  private def compose(tsv: Path, dir: Path): (Int, Vector[String]) =
    diffTest(binary.get, "--compose", tsv, dir)

object EngineDifferentialSpec:

  /** The planner's settings and cost model per profile, and the exchange kinds its graphs hold. */
  val Profiles: List[(String, EngineSettings, CostModel, Set[ExchangeKind])] = List(
    ("default", EngineSettings.Default, CostModel(2.5), ExchangeKind.values.toSet),
    (
      "eager",
      EngineSettings.Default.copy(
        broadcastMaxBytes = 4096,
        targetPartitionBytes = 65536,
        smallTableBytes = 4096
      ),
      CostModel(1000000),
      Set(ExchangeKind.Hash, ExchangeKind.Gather, ExchangeKind.Range)
    )
  )

  /** `stage_sql_diff_test`: `QOD_NODE_DIFF_TEST`, else beside the qod-node build. */
  lazy val binary: Option[Path] =
    sys.env
      .get("QOD_NODE_DIFF_TEST")
      .filter(_.nonEmpty)
      .map(Paths.get(_))
      .orElse(QodNodeTestBinary.path.map(_.resolveSibling("stage_sql_diff_test")))
      .filter(Files.isExecutable(_))

  /** Runs `bin` with `mode` over `tsv` and `dir`: its exit code and its output lines. */
  def diffTest(bin: Path, mode: String, tsv: Path, dir: Path): (Int, Vector[String]) =
    val lines = Vector.newBuilder[String]
    val code  = Process(Seq(bin.toString, mode, tsv.toString, dir.toString))
      .!(ProcessLogger(l => lines.synchronized(lines += l), l => lines.synchronized(lines += l)))
    (code, lines.result())

  /** A query's facts as qod-node answered them, planned on eight nodes: the facts' hash and the
    * graph, or the planner's reason. The estimates are multiplied by 10000 and the gets read as
    * DuckLake gets, as [[TpchStageGraphsSpec]] reads the 22.
    */
  def plan(
      text: String,
      settings: EngineSettings,
      cost: CostModel
  ): Either[String, (String, StageGraph)] =
    val doc    = parse(text).fold(e => throw e, identity)
    val hash   = doc.hcursor.get[String]("hash").fold(e => throw e, identity)
    val scaled = doc.hcursor
      .downField("operators")
      .withFocus(_.mapArray(_.map { op =>
        val c        = op.hcursor
        val estimate = c.get[Long]("estimate").fold(e => throw e, identity)
        val out      = op.deepMerge(Json.obj("estimate" -> Json.fromLong(estimate * 10000L)))
        if c.get[String]("type").toOption.contains("get") then
          out.deepMerge(Json.obj("kind" -> Json.fromString("ducklake")))
        else out
      }))
      .top
      .get
    EnginePlanner
      .plan(PlanFacts.read(scaled), TpchStageGraphsSpec.catalog, "memory", 1L, 8, settings, cost)
      .outcome
      .map(p => (hash, p.graph))

  /** What `graphs` cover: their stage, task and exchange counts by kind. */
  def coverage(graphs: List[StageGraph]): String =
    val kinds =
      graphs.flatMap(_.exchanges.map(_.kind.wire)).groupBy(identity).view.mapValues(_.size)
    s"stages ${graphs.map(_.stages.size).sum}, tasks ${graphs.map(_.taskCount).sum}, exchanges " +
      kinds.toList.sorted.map((k, n) => s"$k $n").mkString(", ")
