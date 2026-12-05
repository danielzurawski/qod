package ai.starlake.quack.ondemand.state

import ai.starlake.quack.ondemand.state.testkit.TestPostgres
import com.zaxxer.hikari.{HikariConfig, HikariDataSource}
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.nio.file.{Files, Path, Paths}
import java.sql.{Connection, DriverManager, SQLException}
import scala.jdk.CollectionConverters.*
import scala.util.{Try, Using}

/** Control-plane connections run at READ COMMITTED whatever the server's default isolation is
  * (#416). Each case runs on a database whose `default_transaction_isolation` is REPEATABLE READ.
  */
class ReadCommittedSpec extends AnyFlatSpec with Matchers:
  TestPostgres.dropStrayTestDatabases("qodrc")

  import TestPostgres.{pgPass, pgUser}

  private def withRepeatableReadDb(test: String => Unit): Unit =
    TestPostgres.ensureReachable()
    val dbName = s"qodrc_test_${java.util.UUID.randomUUID().toString.take(8)}"
    TestPostgres.psql("postgres", s"""CREATE DATABASE "$dbName"""")
    try
      TestPostgres.psql(
        "postgres",
        s"""ALTER DATABASE "$dbName" SET default_transaction_isolation = 'repeatable read'"""
      )
      val url = TestPostgres.dbUrl(dbName)
      Using.resource(DriverManager.getConnection(url, pgUser, pgPass)) { c =>
        isolationOf(c) shouldBe "repeatable read"
        Using.resource(c.createStatement()) { st =>
          st.execute("CREATE TABLE counter (id INT PRIMARY KEY, v INT NOT NULL)")
          st.execute("INSERT INTO counter VALUES (1, 0)")
        }
      }
      test(url)
    finally Try(TestPostgres.dropDatabase(dbName))

  private def isolationOf(c: Connection): String =
    Using.resource(c.createStatement()) { st =>
      val rs = st.executeQuery("SHOW transaction_isolation")
      rs.next()
      rs.getString(1)
    }

  private def exec(c: Connection, sql: String): Unit =
    Using.resource(c.createStatement())(_.execute(sql))

  /** A transaction on `c` reads the row, another session updates it and commits, then the
    * transaction updates it too: fine under READ COMMITTED, a serialization failure under
    * REPEATABLE READ.
    */
  private def updateAfterConcurrentCommit(url: String, c: Connection): Unit =
    c.setAutoCommit(false)
    try
      exec(c, "SELECT v FROM counter WHERE id = 1")
      Using.resource(DriverManager.getConnection(url, pgUser, pgPass)) { other =>
        exec(other, "UPDATE counter SET v = v + 1 WHERE id = 1")
      }
      exec(c, "UPDATE counter SET v = v + 1 WHERE id = 1")
      c.commit()
    catch
      case t: Throwable =>
        Try(c.rollback())
        throw t
    finally c.setAutoCommit(true)

  "the control-plane store's pool" should "run at READ COMMITTED on a REPEATABLE READ database" in
    withRepeatableReadDb { url =>
      // The database default fails the pattern the control plane relies on...
      val refused = intercept[SQLException] {
        Using.resource(DriverManager.getConnection(url, pgUser, pgPass)) { c =>
          updateAfterConcurrentCommit(url, c)
        }
      }
      refused.getSQLState shouldBe "40001"
      // ...and the store's pool runs it.
      val store = new PostgresControlPlaneStore(url, pgUser, pgPass)
      try
        Using.resource(store.jdbcDataSource.getConnection) { c =>
          isolationOf(c) shouldBe "read committed"
          updateAfterConcurrentCommit(url, c)
        }
      finally store.close()
    }

  "a pinned pool" should "give READ COMMITTED back after a caller changed its connection" in
    withRepeatableReadDb { url =>
      val hc = new HikariConfig()
      hc.setJdbcUrl(url)
      hc.setUsername(pgUser)
      hc.setPassword(pgPass)
      hc.setMaximumPoolSize(1)
      val ds = new HikariDataSource(ReadCommitted.pin(hc))
      try
        Using.resource(ds.getConnection) { c =>
          c.setTransactionIsolation(Connection.TRANSACTION_REPEATABLE_READ)
          isolationOf(c) shouldBe "repeatable read"
        }
        Using.resource(ds.getConnection)(c => isolationOf(c) shouldBe "read committed")
      finally ds.close()
    }

  "a pinned connection" should "run at READ COMMITTED on a REPEATABLE READ database" in
    withRepeatableReadDb { url =>
      Using.resource(ReadCommitted.pin(DriverManager.getConnection(url, pgUser, pgPass))) { c =>
        isolationOf(c) shouldBe "read committed"
        updateAfterConcurrentCommit(url, c)
      }
    }

  "every pool the manager builds" should "pin READ COMMITTED" in {
    // The DuckLake catalog reader's pools read a tenant's catalog database, not the control plane.
    val notControlPlane = Set("DuckLakeCatalogReader.scala")
    val sources         =
      Using.resource(Files.walk(Paths.get("src/main/scala"))) { paths =>
        paths.iterator.asScala.filter(_.toString.endsWith(".scala")).toList
      }
    val building = sources.filter(p => Files.readString(p).contains("new HikariConfig()"))
    building.map(_.getFileName.toString) should contain("PostgresControlPlaneStore.scala")
    val unpinned = building.filterNot { (p: Path) =>
      notControlPlane.contains(p.getFileName.toString) ||
      Files.readString(p).contains("ReadCommitted.pin(hc)")
    }
    unpinned shouldBe empty
  }
