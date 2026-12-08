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
import ai.starlake.quack.split.SplitCatalog
import cats.effect.unsafe.implicits.global
import org.apache.arrow.memory.RootAllocator
import org.postgresql.ds.PGSimpleDataSource
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.nio.file.{Files, Paths}
import scala.concurrent.duration.*

/** Records what [[TpcdsLakePlanSpec]] plans at scale factor 1000 ([[TpcdsSf1000]]): the catalog of
  * the `pg_dump --format=custom` file `QOD_TPCDS_SF1000_DUMP` restored into a new database on the
  * test Postgres, its data path moved to a folder that does not exist ([[TpchSf1000.withoutData]]),
  * so a statement that read data would fail here rather than reach the store; then, for each
  * schema, the facts a live qod-node answers for a superuser to each of the 99 queries and the
  * catalog as the planner reads it. With `QOD_UPDATE_RECORDINGS=1` it writes them, and the pinned
  * answers, into [[TpcdsSf1000.Dir]]; otherwise it checks that a fresh recording plans as pinned,
  * the task counts aside. The database is dropped at the end. Cancels without the dump,
  * `pg_restore`, a qod-node build or the test Postgres. The dump, the store and its keys never
  * enter the repository: the recording holds neither the data path nor a file's path.
  */
class TpcdsSf1000RecordingSpec extends AnyFlatSpec with Matchers:
  import TpchLakePlans.*

  private val db = s"qod_tpcds1000_${java.lang.Long.toHexString(System.nanoTime() & 0xffffffL)}"

  private val updating = sys.env.get("QOD_UPDATE_RECORDINGS").contains("1")

  "the TPC-DS recording at scale factor 1000" should "plan as pinned" in {
    val dump =
      sys.env.get("QOD_TPCDS_SF1000_DUMP").map(Paths.get(_)).filter(Files.isRegularFile(_))
    assume(dump.nonEmpty, "QOD_TPCDS_SF1000_DUMP names no pg_dump file")
    assume(QodNodeTestBinary.path.nonEmpty, "no qod-node build (QOD_NODE_BIN)")
    assume(TestPostgres.reachable, "the test Postgres is not reachable")
    assume(
      scala.util.Try(scala.sys.process.Process(Seq("pg_restore", "--version")).!!).isSuccess,
      "no pg_restore on PATH"
    )
    val dir    = Files.createTempDirectory("qod-tpcds-sf1000").toRealPath()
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
      TpchSf1000.restore(dump.get, db)
      TpchSf1000.withoutData(db, dir.resolve("no-data").toString + "/")
      val node =
        LiveQodNode.start(
          dir,
          TpchSf1000.init(db),
          nodeId = "quack--r--tpcds1000--r--0",
          keys = keys
        )
      try
        val adapter = new QuackHttpAdapter(new QuackHttpClient(alloc), new NodeLoadTracker, keys)
        val su      = NodePrincipal("u-0", "admin", None, superuser = true, system = false)
        val ds      = new PGSimpleDataSource()
        ds.setURL(TestPostgres.dbUrl(db))
        ds.setUser(TestPostgres.pgUser)
        ds.setPassword(TestPostgres.pgPass)
        TpcdsSf1000.Schemas.foreach { schema =>
          val out =
            if updating then Files.createDirectories(TpcdsSf1000.Dir.resolve(schema))
            else Files.createDirectories(dir.resolve("recording").resolve(schema))
          TpcdsSf1000.Queries.foreach { name =>
            adapter
              .factsCall(
                node.node,
                Some(s"USE lake.$schema"),
                TpcdsSf1000.Texts(name),
                su,
                120.seconds,
                _ => ()
              )
              .unsafeRunSync() match
              case PlanningAnswer.Answered(t) => Files.writeString(out.resolve(s"$name.facts"), t)
              case other                      => fail(s"$schema $name: no facts: $other")
          }
          val record = RecordedCatalog.record(
            new SplitCatalog(ds, db),
            TpcdsSf1000.Tables.map(t => (schema, t))
          )
          Files.writeString(out.resolve("catalog.json"), RecordedCatalog.write(record))
          val label = s"sf1000 $schema"
          val fresh =
            outcomes(
              out,
              label,
              s"USE lake.$schema",
              Sf1000Nodes,
              TpcdsSf1000.Queries,
              TpcdsSf1000.Texts
            )
          if updating then
            Files.writeString(out.resolve("outcomes.txt"), fresh.mkString("", "\n", "\n"))
          val pinned =
            Files.readString(TpcdsSf1000.Dir.resolve(schema).resolve("outcomes.txt")).linesIterator
          withClue(s"$label moved: rerun with QOD_UPDATE_RECORDINGS=1 and review the diff\n") {
            fresh.map(decisionOnly) shouldBe pinned.toList.map(decisionOnly)
          }
        }
      finally node.stop()
    finally
      decide.stop()
      alloc.close()
      TestPostgres.dropDatabase(db)
  }
