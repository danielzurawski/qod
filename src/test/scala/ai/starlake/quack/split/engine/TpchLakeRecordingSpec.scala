package ai.starlake.quack.split.engine

import ai.starlake.quack.edge.adapter.{
  NodeLoadTracker,
  PlanningAnswer,
  QuackHttpAdapter,
  QuackHttpClient
}
import ai.starlake.quack.edge.authz.{NodeKeys, NodePrincipal, PolicyVersions, ReadOnlyCatalogs}
import ai.starlake.quack.ondemand.CatalogPgSecret
import ai.starlake.quack.ondemand.runtime.{LiveQodNode, QodNodeTestBinary, StubDecideServer}
import ai.starlake.quack.ondemand.state.testkit.TestPostgres
import ai.starlake.quack.split.SplitCatalog
import cats.effect.unsafe.implicits.global
import org.apache.arrow.memory.RootAllocator
import org.postgresql.ds.PGSimpleDataSource
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.nio.file.{Files, Path}
import java.sql.DriverManager
import scala.concurrent.duration.*

/** Records what [[TpchLakePlanSpec]] plans over: TPC-H at scale factor 1 loaded into a DuckLake
  * catalog on the test Postgres in [[TpchLake]]'s layout, each statement's facts as a live qod-node
  * answers them for a superuser, and the catalog as the planner reads it
  * ([[RecordedCatalog.record]]). With `QOD_UPDATE_RECORDINGS=1` it writes them, and the pinned
  * answers, into [[TpchLakePlans.Dir]]; otherwise it records into a temporary folder and checks
  * that the planner answers the fresh recording as pinned, the task counts aside (a file's bytes
  * may differ by platform), so a change of qod-node's facts or of DuckLake's estimates that moves a
  * plan fails here. Needs a qod-node build (`QOD_NODE_BIN`), the test Postgres and the `tpch`,
  * `ducklake` and `postgres` extensions; cancels without them.
  */
class TpchLakeRecordingSpec extends AnyFlatSpec with Matchers:
  import TpchLakePlans.*

  private val db = s"qod_tpch_lake_${java.lang.Long.toHexString(System.nanoTime() & 0xffffffL)}"

  private val updating = sys.env.get("QOD_UPDATE_RECORDINGS").contains("1")

  "the TPC-H recording on DuckLake" should "plan as pinned" in {
    assume(QodNodeTestBinary.path.nonEmpty, "no qod-node build (QOD_NODE_BIN)")
    assume(TestPostgres.reachable, "the test Postgres is not reachable")
    assume(TpchLake.extensionsLoad, "DuckDB cannot load tpch, ducklake and postgres")
    val admin =
      DriverManager.getConnection(TestPostgres.adminUrl, TestPostgres.pgUser, TestPostgres.pgPass)
    try admin.createStatement().execute(s"CREATE DATABASE $db")
    finally admin.close()
    val dir    = Files.createTempDirectory("qod-tpch-lake").toRealPath()
    val data   = Files.createDirectories(dir.resolve("data"))
    val secret = NodeKeys.randomSecret()
    val decide = StubDecideServer.start(secret)
    val keys   = new NodeKeys(
      secret,
      decide.url,
      readOnlyCatalogs = ReadOnlyCatalogs.none,
      versions = PolicyVersions.zero
    )
    val alloc = new RootAllocator()
    try
      TpchLake.load(db, data.toString, 1.0)
      val node =
        LiveQodNode.start(dir, init(db, data), nodeId = "quack--r--lake--r--0", keys = keys)
      try
        val adapter = new QuackHttpAdapter(new QuackHttpClient(alloc), new NodeLoadTracker, keys)
        val su      = NodePrincipal("u-0", "admin", None, superuser = true, system = false)
        val out     = if updating then Files.createDirectories(Dir) else dir.resolve("recording")
        Files.createDirectories(out)
        val texts = TpchLake.Queries.map(q => q -> TpchLake.query(q)) ++ TpchLake.Shapes
        texts.foreach { (name, sql) =>
          adapter
            .factsCall(node.node, Some("USE lake.main"), sql, su, 120.seconds, _ => ())
            .unsafeRunSync() match
            case PlanningAnswer.Answered(t) => Files.writeString(out.resolve(s"$name.facts"), t)
            case other                      => fail(s"$name: no facts: $other")
        }
        val ds = new PGSimpleDataSource()
        ds.setURL(TestPostgres.dbUrl(db))
        ds.setUser(TestPostgres.pgUser)
        ds.setPassword(TestPostgres.pgPass)
        val record = RecordedCatalog.record(
          new SplitCatalog(ds, db),
          TpchLake.Tables.map(t => ("main", t.table))
        )
        Files.writeString(out.resolve("catalog.json"), RecordedCatalog.write(record))
        val fresh = outcomes(out, "sf1", "USE lake.main", Sf1Nodes)
        if updating then
          Files.writeString(out.resolve("outcomes.txt"), fresh.mkString("", "\n", "\n"))
        val pinned = Files.readString(Dir.resolve("outcomes.txt")).linesIterator.toList
        withClue("the recording moved: rerun with QOD_UPDATE_RECORDINGS=1 and review the diff\n") {
          fresh.map(decisionOnly) shouldBe pinned.map(decisionOnly)
        }
      finally node.stop()
    finally
      decide.stop()
      alloc.close()
      TestPostgres.dropDatabase(db)
  }

  /** The node's init SQL: the catalog attached as `lake`, its password through a temporary secret,
    * in UTC so the recorded facts carry no machine's time zone.
    */
  private def init(db: String, data: Path): String =
    val path =
      CatalogPgSecret.connstr(
        TestPostgres.pgHost,
        TestPostgres.pgPort.toString,
        db,
        TestPostgres.pgUser
      )
    List(
      "SET GLOBAL TimeZone = 'UTC'",
      "LOAD ducklake",
      "LOAD postgres",
      CatalogPgSecret.createSql(CatalogPgSecret.Name, TestPostgres.pgPass),
      s"ATTACH '${path.replace("'", "''")}' AS lake (DATA_PATH '$data/', " +
        s"${CatalogPgSecret.metadataParameters(CatalogPgSecret.Name)})",
      CatalogPgSecret.dropSql(CatalogPgSecret.Name)
    ).map(_ + ";\n").mkString
