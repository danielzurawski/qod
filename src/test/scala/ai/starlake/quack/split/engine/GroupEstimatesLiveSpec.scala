package ai.starlake.quack.split.engine

import ai.starlake.quack.edge.adapter.{
  NodeLoadTracker,
  PlanningAnswer,
  QuackHttpAdapter,
  QuackHttpClient
}
import ai.starlake.quack.edge.authz.{NodeKeys, NodePrincipal, PolicyVersions, ReadOnlyCatalogs}
import ai.starlake.quack.ondemand.runtime.{LiveQodNode, QodNodeTestBinary, StubDecideServer}
import ai.starlake.quack.ondemand.state.testkit.TestPostgres
import ai.starlake.quack.split.{
  DataFileInfo,
  ShapeStats,
  SplitCatalog,
  SplitCatalogReads,
  TableStats
}
import cats.effect.unsafe.implicits.global
import io.circe.Json
import io.circe.parser.parse
import org.apache.arrow.memory.RootAllocator
import org.postgresql.ds.PGSimpleDataSource
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.nio.file.Files
import java.sql.DriverManager
import scala.concurrent.duration.*

/** The planner over DuckLake's own estimates of plan E's group-by shapes (deviation 8 of plan 5):
  * the facts qod-node answers for each statement over a DuckLake catalog and the catalog's files,
  * scaled to sizes no test writes, planned on three nodes at the default settings and 2.5 s/GiB.
  * DuckLake keeps no count of a key's distinct values, so DuckDB estimates a group on an expression
  * at half its input and on a text column at all of it; the planner then reads them as unknown
  * ([[CostModel.groupsUnknown]]) and prices the partials at their expected rows
  * ([[CostModel.partialRows]]). An INTEGER column DuckDB counts from its range (`g`, 5 groups) is
  * the control. Each statement's answer at each scale is pinned. Needs a qod-node build, the test
  * Postgres and the `ducklake`, `postgres` and `tpch` extensions.
  */
class GroupEstimatesLiveSpec extends AnyFlatSpec with Matchers:
  import GroupEstimatesLiveSpec.*

  private val db = s"qod_groups_${java.lang.Long.toHexString(System.nanoTime() & 0xffffffL)}"

  "the planner" should "answer each group-by shape at each scale as pinned" in {
    assume(QodNodeTestBinary.path.nonEmpty, "no qod-node build (QOD_NODE_BIN)")
    assume(TestPostgres.reachable, "the test Postgres is not reachable")
    val admin =
      DriverManager.getConnection(TestPostgres.adminUrl, TestPostgres.pgUser, TestPostgres.pgPass)
    try admin.createStatement().execute(s"CREATE DATABASE $db")
    finally admin.close()
    val dir    = Files.createTempDirectory("qod-groups").toRealPath()
    val secret = NodeKeys.randomSecret()
    val decide = StubDecideServer.start(secret)
    val keys   = new NodeKeys(
      secret,
      decide.url,
      readOnlyCatalogs = ReadOnlyCatalogs.none,
      versions = PolicyVersions.zero
    )
    val node =
      LiveQodNode.start(dir, init(db, dir.toString), nodeId = "quack--g--lake--g--0", keys = keys)
    val alloc = new RootAllocator()
    try
      val adapter = new QuackHttpAdapter(new QuackHttpClient(alloc), new NodeLoadTracker, keys)
      val ds      = new PGSimpleDataSource()
      ds.setURL(TestPostgres.dbUrl(db))
      ds.setUser(TestPostgres.pgUser)
      ds.setPassword(TestPostgres.pgPass)
      val catalog  = new SplitCatalog(ds, db)
      val snapshot = catalog.currentSnapshot().get
      val su       = NodePrincipal("u-0", "admin", None, superuser = true, system = false)
      val misses   = Shapes.flatMap { shape =>
        val text = adapter
          .factsCall(node.node, Some("USE lake.main"), shape.sql, su, 60.seconds, _ => ())
          .unsafeRunSync() match
          case PlanningAnswer.Answered(t) => t
          case other                      => fail(s"${shape.name}: no facts: $other")
        val unknown = groupsUnknown(scaled(text, 1))
        info(s"${shape.name}: groups unknown $unknown")
        val estimate =
          if unknown == shape.unknown then Nil
          else List(s"${shape.name}: groups unknown $unknown, pinned ${shape.unknown}")
        estimate ++ Scales.zip(shape.expected).flatMap { (k, pinned) =>
          val facts    = scaled(text, k)
          val cat      = new ScaledCatalog(catalog, k)
          val planning = EnginePlanner.plan(
            Right(FactsAnswer.Described(facts)),
            cat,
            "lake",
            snapshot,
            Nodes,
            EngineSettings.Default,
            Cost
          )
          val answer = planning.outcome.fold(identity, _ => Split)
          info(
            f"${shape.name} x$k: one node ${planning.oneNodeSec.getOrElse(0.0)}%.4f s, " +
              f"predicted ${predicted(facts, cat, snapshot).fold(identity, s => f"$s%.4f s")}: $answer"
          )
          if answer == pinned then None else Some(s"${shape.name} x$k: $answer, pinned $pinned")
        }
      }
      misses shouldBe empty
    finally
      node.stop()
      decide.stop()
      alloc.close()
      TestPostgres.dropDatabase(db)
  }

object GroupEstimatesLiveSpec:

  /** One statement, whether DuckDB's estimate of its groups is unknown
    * ([[CostModel.groupsUnknown]]) and its pinned answer at each of [[Scales]]: [[Split]] or the
    * planner's reason.
    */
  final case class Shape(name: String, sql: String, unknown: Boolean, expected: List[String])

  val Split = "split"
  val Nodes = 3
  val Cost  = CostModel(2.5)

  /** How many times the data the facts and the catalog are scaled to. */
  val Scales: List[Long] = List(1L, 10L, 100L, 1000L, 10000L, 100000L)

  private val Cheaper = "one_node_cheaper"

  val Shapes: List[Shape] = List(
    Shape(
      "GROUP BY g (INTEGER, counted)",
      "SELECT g, count(*), sum(d) FROM facts GROUP BY g",
      unknown = false,
      List(Cheaper, Cheaper, Cheaper, Split, Split, Split)
    ),
    Shape(
      "GROUP BY k % 7",
      "SELECT k % 7 AS m, count(*), sum(d) FROM facts GROUP BY k % 7",
      unknown = true,
      List(Cheaper, Cheaper, Cheaper, Split, Split, Split)
    ),
    Shape(
      "GROUP BY cat (8000 rows)",
      "SELECT cat, sum(amount), count(*) FROM events GROUP BY cat",
      unknown = true,
      // x10000 now runs on one node: an unknown aggregate's partials are priced at their expected
      // rows ([[CostModel.partialRows]]), 1,097,000 of its 80,000,000 over three tasks.
      List(Cheaper, Cheaper, Cheaper, Cheaper, Cheaper, Split)
    ),
    Shape(
      "GROUP BY label",
      "SELECT label, count(*) FROM facts GROUP BY label",
      unknown = true,
      List(Cheaper, Cheaper, Cheaper, Split, Split, Split)
    ),
    Shape(
      "GROUP BY date_trunc on lineitem",
      "SELECT date_trunc('month', l_shipdate) AS m, count(*), sum(l_extendedprice) FROM lineitem " +
        "GROUP BY date_trunc('month', l_shipdate)",
      unknown = true,
      List(Cheaper, Cheaper, Cheaper, Split, Split, Split)
    ),
    Shape(
      "q01's groups on lineitem",
      "SELECT l_returnflag, l_linestatus, count(*), sum(l_extendedprice) FROM lineitem " +
        "GROUP BY l_returnflag, l_linestatus",
      unknown = true,
      List(Cheaper, Cheaper, Cheaper, Split, Split, Split)
    )
  )

  /** The node's init SQL: a DuckLake catalog in the test Postgres database `db` holding the end to
    * end test's `facts` (30,001 rows in 7 files, a few deleted) and `events` (8,000 rows in 4
    * files), and TPC-H's `lineitem` at SF0.01 (60,175 rows in 8 files, by order key).
    */
  def init(db: String, dataDir: String): String =
    val pg =
      s"dbname=$db host=${TestPostgres.pgHost} port=${TestPostgres.pgPort} " +
        s"user=${TestPostgres.pgUser} password=${TestPostgres.pgPass}"
    val factsRows =
      "SELECT k, (k % 5)::INTEGER, (k % 8)::INTEGER, (k % 1000) * 0.5 - 100.25, " +
        "((k % 997) * 1.25)::DECIMAL(12,2), DATE '2026-01-01' + (k % 30)::INTEGER, 'l' || (k % 500), " +
        "CASE WHEN k % 11 = 0 THEN NULL ELSE (k % 13)::INTEGER END, " +
        "TIMESTAMPTZ '2026-01-01 00:00:00+00' + to_seconds(k) FROM range"
    val facts  = (0 until 6).map(i => (i * 5000L, (i + 1) * 5000L)) :+ (30000L, 30001L)
    val events = (0 until 4).map { i =>
      "INSERT INTO lake.main.events SELECT TIMESTAMPTZ '2026-02-01 00:00:00+00' + " +
        s"to_hours(${i * 2000} + j), (j % 100)::DECIMAL(12,2), 'c' || (j % 4) FROM range(0, 2000) t(j)"
    }
    val lineitem = (0 until 8).map { i =>
      "INSERT INTO lake.main.lineitem SELECT * FROM memory.main.lineitem " +
        s"WHERE l_orderkey > ${i * 7500} AND l_orderkey <= ${(i + 1) * 7500} ORDER BY l_orderkey"
    }
    (List(
      "LOAD ducklake",
      "LOAD postgres",
      "LOAD tpch",
      s"ATTACH 'ducklake:postgres:$pg' AS lake (DATA_PATH '$dataDir/data/')",
      "CALL lake.set_option('data_inlining_row_limit', 10)",
      "CREATE TABLE lake.main.facts (k BIGINT, g INTEGER, dim_id INTEGER, v DOUBLE, " +
        "d DECIMAL(12,2), day DATE, label VARCHAR, n INTEGER, ts TIMESTAMPTZ)",
      "ALTER TABLE lake.main.facts SET SORTED BY (k)"
    ) ++ facts.map((from, to) => s"INSERT INTO lake.main.facts $factsRows($from, $to) t(k)") ++
      List(
        "DELETE FROM lake.main.facts WHERE k % 97 = 0",
        "CREATE TABLE lake.main.events (ts TIMESTAMPTZ, amount DECIMAL(12,2), cat VARCHAR)",
        "ALTER TABLE lake.main.events SET SORTED BY (ts)"
      ) ++ events ++ List(
        "CALL dbgen(sf = 0.01)",
        "CREATE TABLE lake.main.lineitem AS SELECT * FROM memory.main.lineitem LIMIT 0",
        "ALTER TABLE lake.main.lineitem SET SORTED BY (l_orderkey)"
      ) ++ lineitem).map(_ + ";\n").mkString

  /** The facts in `text` as DuckDB would estimate them over `k` times the rows: every estimate
    * times `k`, but an aggregate DuckDB estimated at half its input (rounded down) at half its
    * scaled input, as DuckDB halves the input it is given.
    */
  def scaled(text: String, k: Long): PlanFacts =
    val original = PlanFacts.read(text) match
      case Right(FactsAnswer.Described(f)) => f
      case other                           => throw new IllegalStateException(s"facts: $other")
    def halved(id: Int): Boolean =
      val op = original.op(id)
      op.body.isInstanceOf[OpBody.Aggregate] && op.children.size == 1 &&
      op.estimate == original.op(op.children.head).estimate / 2
    val doc = parse(text).fold(e => throw e, identity)
    val out = doc.hcursor
      .downField("operators")
      .withFocus(_.mapArray(_.map { op =>
        val c        = op.hcursor
        val id       = c.get[Int]("id").fold(e => throw e, identity)
        val estimate = c.get[Long]("estimate").fold(e => throw e, identity)
        val now      =
          if halved(id) then original.op(original.op(id).children.head).estimate * k / 2
          else estimate * k
        op.deepMerge(Json.obj("estimate" -> Json.fromLong(now)))
      }))
      .top
      .get
    PlanFacts.read(out) match
      case Right(FactsAnswer.Described(f)) => f
      case other                           => throw new IllegalStateException(s"scaled: $other")

  /** Whether the first aggregate of `facts` has groups DuckDB does not know. */
  def groupsUnknown(facts: PlanFacts): Boolean =
    val aggregate = facts.operators.find(_.body.isInstanceOf[OpBody.Aggregate]).get
    CostModel.groupsUnknown(
      aggregate.estimate.toDouble,
      facts.op(aggregate.children.head).estimate.toDouble
    )

  /** The seconds of the planner's cheapest plan, the one-task plan included, or why it has none. */
  def predicted(
      facts: PlanFacts,
      catalog: SplitCatalogReads,
      snapshot: Long
  ): Either[String, Double] =
    Leaves.measure(facts, catalog, "lake", snapshot, Nodes, EngineSettings.Default).flatMap {
      leaves =>
        val search = new Search(facts, leaves, EngineSettings.Default, Cost, Nodes, Set.empty)
        search.run().map((best, _) => search.total(best))
    }

  /** `c` with `k` times the rows and bytes in every file and table, and `k` times the NULLs. */
  final class ScaledCatalog(c: SplitCatalogReads, k: Long) extends SplitCatalogReads:
    def tableId(schema: String, table: String, snapshot: Long) = c.tableId(schema, table, snapshot)
    def tableStats(tableId: Long)                              =
      c.tableStats(tableId).map(s => TableStats(s.recordCount * k, s.fileSizeBytes * k))
    def columns(tableId: Long, snapshot: Long) = c.columns(tableId, snapshot)
    def files(tableId: Long, snapshot: Long)   =
      c.files(tableId, snapshot)
        .map(f => f.copy(sizeBytes = f.sizeBytes * k, recordCount = f.recordCount * k))
    def columnStats(tableId: Long, columnIds: List[Long], files: List[DataFileInfo]) =
      c.columnStats(tableId, columnIds, files)
        .view
        .mapValues(_.map(s => s.copy(nullCount = s.nullCount.map(_ * k))))
        .toMap
    def partitionColumns(tableId: Long, snapshot: Long) = c.partitionColumns(tableId, snapshot)
    def sortExpressions(tableId: Long, snapshot: Long)  = c.sortExpressions(tableId, snapshot)
