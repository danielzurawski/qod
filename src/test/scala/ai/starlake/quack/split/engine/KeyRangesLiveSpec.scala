package ai.starlake.quack.split.engine

import ai.starlake.quack.edge.adapter.{
  NodeLoadTracker,
  PlanningAnswer,
  QuackHttpAdapter,
  QuackHttpClient,
  SystemRows
}
import ai.starlake.quack.edge.authz.{NodeKeys, NodePrincipal, PolicyVersions, ReadOnlyCatalogs}
import ai.starlake.quack.model.RunningNode
import ai.starlake.quack.ondemand.runtime.{LiveQodNode, QodNodeTestBinary, StubDecideServer}
import ai.starlake.quack.ondemand.state.testkit.TestPostgres
import ai.starlake.quack.split.{Bound, SplitCatalog}
import cats.effect.unsafe.implicits.global
import org.apache.arrow.memory.RootAllocator
import org.postgresql.ds.PGSimpleDataSource
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.nio.file.{Files, LinkOption, Path}
import java.sql.DriverManager
import scala.concurrent.duration.*

/** The key range read on a live qod-node over a DuckLake catalog: a fact `sales` of ten files
  * sorted by its day key, six of them inside the keys 1000 to 1099, a dimension `days` whose year
  * 2000 holds those keys, then one more year-2000 day (key 5000) committed after the snapshot the
  * plan reads. The read the planner asks, run as the system principal, answers [1000, 1099] at that
  * snapshot (and 5000 at the next, so the pin is what keeps it out), the range narrows `sales` to
  * its six files, the plan still cuts them over the nodes (a range that narrowed the fact to fewer
  * files than nodes would leave a plan of one stage, and `finish` would answer the plan with no
  * range), and every read of `sales` in it keeps that range (that the stage writer adds a read's
  * keep to each of its tasks is the native tests' and the differential test's). Needs a qod-node
  * build, the test Postgres and the `ducklake` and `postgres` extensions; its database and its
  * temporary directory are removed whatever happens once they exist.
  */
class KeyRangesLiveSpec extends AnyFlatSpec with Matchers:

  private val db = s"qod_ranges_${java.lang.Long.toHexString(System.nanoTime() & 0xffffffL)}"

  "the key range read" should "read the run's snapshot on a live node and be kept by every read of the fact" in {
    assume(QodNodeTestBinary.path.nonEmpty, "no qod-node build (QOD_NODE_BIN)")
    assume(TestPostgres.reachable, "the test Postgres is not reachable")
    val admin =
      DriverManager.getConnection(TestPostgres.adminUrl, TestPostgres.pgUser, TestPostgres.pgPass)
    try admin.createStatement().execute(s"CREATE DATABASE $db")
    finally admin.close()
    try
      val dir = Files.createTempDirectory("qod-ranges").toRealPath()
      try
        val secret = NodeKeys.randomSecret()
        val decide = StubDecideServer.start(secret)
        try
          val keys = new NodeKeys(
            secret,
            decide.url,
            readOnlyCatalogs = ReadOnlyCatalogs.none,
            versions = PolicyVersions.zero
          )
          val node =
            LiveQodNode.start(
              dir,
              init(db, dir.toString),
              nodeId = "quack--r--lake--r--0",
              keys = keys
            )
          try
            val alloc = new RootAllocator()
            try check(node.node, keys, alloc)
            finally alloc.close()
          finally node.stop()
        finally decide.stop()
      finally deleteTree(dir)
    finally TestPostgres.dropDatabase(db)
  }

  /** The case itself, on the started node: the read, its pin, the narrowing and the plan's keeps.
    */
  private def check(node: RunningNode, keys: NodeKeys, alloc: RootAllocator): Unit =
    val adapter = new QuackHttpAdapter(new QuackHttpClient(alloc), new NodeLoadTracker, keys)
    val ds      = new PGSimpleDataSource()
    ds.setURL(TestPostgres.dbUrl(db))
    ds.setUser(TestPostgres.pgUser)
    ds.setPassword(TestPostgres.pgPass)
    val catalog = new SplitCatalog(ds, db)
    // The last init statement inserted key 5000 alone, one commit: the plan reads the one before.
    val snapshot = catalog.currentSnapshot().get - 1
    val su       = NodePrincipal("u-0", "admin", None, superuser = true, system = false)
    val text     = adapter
      .factsCall(node, Some("USE lake.main"), Statement, su, 60.seconds, _ => ())
      .unsafeRunSync() match
      case PlanningAnswer.Answered(t) => t
      case other                      => fail(s"no facts: $other")
    val settings = EngineSettings.Default.copy(smallTableBytes = 1024)
    val cost     = CostModel(1000000)
    val (p, sql) =
      EnginePlanner.prepare(
        PlanFacts.read(text),
        catalog,
        "lake",
        snapshot,
        3,
        settings,
        cost
      ) match
        case EngineStep.Measured(p, Some(sql)) => (p, sql)
        case other                             => fail(s"no key range read: $other")
    sql should include(s"AT (VERSION => $snapshot)")
    def run(read: String): Map[Int, KeyRange] =
      adapter.systemRows(node, None, read, 30.seconds, _ => ()).unsafeRunSync() match
        case SystemRows.Answered(rows) => KeyRangeSql.read(rows, p.asks)
        case other                     => fail(s"the read: $other")
    val ranges = run(sql)
    ranges.values.toList shouldBe List(
      KeyRange.Within(Bound(BigDecimal(1000), "1000"), Bound(BigDecimal(1099), "1099"))
    )
    val (_, later) =
      KeyRangeSql.render(p.facts, p.asks, KeyRangeSql.Naming.Pinned(snapshot + 1)).get
    run(later).values.toList shouldBe List(
      KeyRange.Within(Bound(BigDecimal(1000), "1000"), Bound(BigDecimal(5000), "5000"))
    )
    val sales = p.asks.head.fact
    p.leaves.byOp(sales).kept should have size 10
    EnginePlanner.narrowedLeaves(p, ranges).byOp(sales).kept should have size 6
    val graph = EnginePlanner.finish(p, ranges).outcome.fold(r => fail(s"not split: $r"), _.graph)
    val reads = graph.stages.flatMap(_.reads).filter(_.op == sales)
    info(
      s"${graph.stages.size} stages; reads of sales: " +
        reads.map(_.cut.fold("whole")(c => s"${c.column} x${c.ranges.size}")).mkString(", ")
    )
    reads should not be empty
    all(reads.map(_.cut)) shouldBe defined
    all(reads.map(_.keep)) shouldBe List(KeepSpec("s_day", "INTEGER", Some("1000"), Some("1099")))

  /** Removes `dir`, the spec's own temporary directory, and everything under it, following no link.
    */
  private def deleteTree(dir: Path): Unit =
    if Files.exists(dir, LinkOption.NOFOLLOW_LINKS) then
      val paths = Files.walk(dir)
      try paths.sorted(java.util.Comparator.reverseOrder[Path]()).forEach(p => Files.delete(p))
      finally paths.close()

  private val Statement =
    "SELECT count(*) AS n, sum(s_v) AS v FROM sales, days WHERE s_day = d_key AND d_year = 2000"

  /** The day keys each file of `sales` holds, in order: two below year 2000, six that split its
    * keys 1000 to 1099 between them, two above.
    */
  private val SalesSpans: List[(Int, Int)] =
    List((1, 500), (501, 999)) ++
      (0 until 6).map(i => (1000 + i * 100 / 6, 1000 + (i + 1) * 100 / 6 - 1)) ++
      List((1100, 2000), (2001, 3000))

  /** The node's init: the catalog, `days` (keys 1 to 3000, a hundred per year from 1990), `sales`
    * (ten files of 20000 rows, one per span of [[SalesSpans]]), then the late day.
    */
  private def init(db: String, dataDir: String): String =
    val pg =
      s"dbname=$db host=${TestPostgres.pgHost} port=${TestPostgres.pgPort} " +
        s"user=${TestPostgres.pgUser} password=${TestPostgres.pgPass}"
    val sales = SalesSpans.map { (lo, hi) =>
      s"INSERT INTO lake.main.sales SELECT $lo + (j % ${hi - lo + 1}), j FROM range(0, 20000) t(j) " +
        "ORDER BY 1"
    }
    (List(
      "LOAD ducklake",
      "LOAD postgres",
      s"ATTACH 'ducklake:postgres:$pg' AS lake (DATA_PATH '$dataDir/data/')",
      "CALL lake.set_option('data_inlining_row_limit', 10)",
      "CREATE TABLE lake.main.days (d_key INTEGER, d_year INTEGER)",
      "INSERT INTO lake.main.days SELECT k, 1990 + k // 100 FROM range(1, 3001) t(k)",
      "CREATE TABLE lake.main.sales (s_day INTEGER, s_v DOUBLE)",
      "ALTER TABLE lake.main.sales SET SORTED BY (s_day)"
    ) ++ sales :+ "INSERT INTO lake.main.days VALUES (5000, 2000)").map(_ + ";\n").mkString
