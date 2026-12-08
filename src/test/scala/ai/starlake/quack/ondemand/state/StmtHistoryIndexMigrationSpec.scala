package ai.starlake.quack.ondemand.state

import ai.starlake.quack.ondemand.state.testkit.TestPostgres
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.sql.{Connection, DriverManager}
import scala.concurrent.duration.*
import scala.concurrent.{Await, ExecutionContext, Future}
import scala.util.Try

/** Liquibase 0065's index of measured one-node runs (`idx_qodstate_stmt_history_measured`, which
  * `ShapeStats.load` reads) is built CONCURRENTLY, in no transaction: on a control plane whose
  * statement history is large, a plain CREATE INDEX holds every statement's history insert for the
  * whole build. A build that a crash left INVALID is dropped and built again, and a control plane
  * that ran the earlier text, which built the index in the columns' changeSet, boots and keeps that
  * index. Needs the local Postgres of TestPostgres.
  */
class StmtHistoryIndexMigrationSpec extends AnyFlatSpec with Matchers:
  TestPostgres.dropStrayTestDatabases("qodidx")

  private given ExecutionContext = ExecutionContext.global

  private val Index   = "idx_qodstate_stmt_history_measured"
  private val Columns = "0065-qodstate-stmt-history-split"
  private val Built   = "0065-qodstate-stmt-history-measured"

  /** What the first changeSet's earlier text, the columns and the index in one, recorded. */
  private val EarlierChecksum = "9:116304f0d5fdf2cd3e423506156267a5"

  private def exec(c: Connection)(sqls: String*): Unit =
    sqls.foreach { sql =>
      val st = c.createStatement()
      try st.execute(sql)
      finally st.close()
    }

  /** The first column of `sql`'s first row, as text. */
  private def one(c: Connection, sql: String): String =
    val st = c.createStatement()
    try
      val rs = st.executeQuery(sql)
      if rs.next() then rs.getString(1) else "no row"
    finally st.close()

  private def migrate(url: String): Unit =
    new LiquibaseRunner(url, TestPostgres.pgUser, TestPostgres.pgPass).run()

  private def connect(url: String): Connection =
    DriverManager.getConnection(url, TestPostgres.pgUser, TestPostgres.pgPass)

  /** A control plane Liquibase brought up to date, and a connection to it. */
  private def withControlPlane(body: (String, Connection) => Unit): Unit =
    TestPostgres.ensureReachable()
    val dbName = s"qodidx_test_${java.util.UUID.randomUUID().toString.take(8)}"
    TestPostgres.psql("postgres", s"""CREATE DATABASE "$dbName"""")
    try
      val url = TestPostgres.dbUrl(dbName)
      migrate(url)
      val c = connect(url)
      try body(url, c)
      finally c.close()
    finally Try(TestPostgres.dropDatabase(dbName))

  /** Whether the index is valid, and its definition; None when there is none. */
  private def index(c: Connection): Option[(Boolean, String)] =
    val st = c.createStatement()
    try
      val rs = st.executeQuery(
        "SELECT i.indisvalid, pg_get_indexdef(i.indexrelid) FROM pg_index i " +
          s"JOIN pg_class x ON x.oid = i.indexrelid WHERE x.relname = '$Index'"
      )
      if rs.next() then Some((rs.getBoolean(1), rs.getString(2))) else None
    finally st.close()

  private def isTheMeasuredIndex(c: Connection): Unit =
    val (valid, definition) = index(c).getOrElse(fail(s"no $Index"))
    valid shouldBe true
    definition should not include "UNIQUE"
    definition should include("(tenant, tenant_db, pool, shape, ts DESC, id DESC)")
    definition should include("pipeline_breaker")

  private val History =
    "INSERT INTO qodstate_stmt_history (ts, username, tenant, pool, node_id, sql, status, " +
      "duration_ms) VALUES (now(), 'alice', 'acme', 'bi', 'n-1', 'SELECT 1', 'ok', 1)"

  "0065" should "build the measured index while statements record their history" in
    withControlPlane { (url, c) =>
      // Back to a control plane before 0065: no columns, no index, no record of either.
      exec(c)(
        s"DROP INDEX $Index",
        "ALTER TABLE qodstate_stmt_history DROP COLUMN tenant_db, DROP COLUMN shape, " +
          "DROP COLUMN run_mode, DROP COLUMN fragments, DROP COLUMN bytes_read, " +
          "DROP COLUMN split_reason, DROP COLUMN pipeline_breaker",
        "DELETE FROM databasechangelog WHERE id LIKE '0065-%'"
      )
      // A transaction holding a snapshot, on another table: a concurrent build waits for its end.
      val open      = connect(url)
      val migration =
        try
          open.setAutoCommit(false)
          exec(open)("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
          one(open, "SELECT count(*) FROM qodstate_tenant")
          val running = Future(migrate(url))
          val waiting =
            "SELECT count(*) FROM pg_stat_activity WHERE wait_event = 'virtualxid' AND " +
              "position('CREATE INDEX CONCURRENTLY' IN query) > 0"
          val deadline = System.nanoTime() + 20.seconds.toNanos
          while !running.isCompleted && one(c, waiting) == "0" && System.nanoTime() < deadline do
            Thread.sleep(100)
          withClue("the build waits for the open transaction: ") {
            running.isCompleted shouldBe false
            one(c, waiting) shouldBe "1"
          }
          // Meanwhile a statement's history is recorded at once.
          exec(c)("SET lock_timeout = '2s'", History)
          one(c, "SELECT count(*) FROM qodstate_stmt_history") shouldBe "1"
          running
        finally
          Try(open.rollback())
          open.close()
      Await.result(migration, 60.seconds)
      isTheMeasuredIndex(c)
      one(c, s"SELECT count(*) FROM databasechangelog WHERE id IN ('$Columns', '$Built')") shouldBe
        "2"
    }

  it should "drop and build again an index a crashed build left invalid" in
    withControlPlane { (url, c) =>
      // What an interrupted CREATE INDEX CONCURRENTLY leaves: an INVALID index under the name.
      exec(c)(s"DROP INDEX $Index", History, History)
      an[Exception] should be thrownBy exec(c)(
        s"CREATE UNIQUE INDEX CONCURRENTLY $Index ON qodstate_stmt_history ((1))"
      )
      index(c).map(_._1) shouldBe Some(false)
      exec(c)(s"DELETE FROM databasechangelog WHERE id = '$Built'")
      migrate(url)
      isTheMeasuredIndex(c)
    }

  // Changed before release: a control plane that ran the earlier text boots, and only that text.
  it should "accept the checksum of its earlier text on a control plane that ran it" in
    withControlPlane { (url, c) =>
      def ranWith(md5: String): Unit = exec(c)(
        s"UPDATE databasechangelog SET md5sum = '$md5' WHERE id = '$Columns'",
        s"DELETE FROM databasechangelog WHERE id = '$Built'"
      )
      val earlier = one(c, s"SELECT '$Index'::regclass::oid")
      ranWith(EarlierChecksum)
      noException should be thrownBy migrate(url)
      isTheMeasuredIndex(c)
      one(c, s"SELECT count(*) FROM databasechangelog WHERE id = '$Built'") shouldBe "1"
      withClue("the valid index the earlier text built is kept: ") {
        one(c, s"SELECT '$Index'::regclass::oid") shouldBe earlier
      }
      ranWith("9:11111111111111111111111111111111")
      an[Exception] should be thrownBy migrate(url)
    }
