package ai.starlake.quack.ondemand.state

import ai.starlake.quack.ondemand.state.testkit.TestPostgres
import ai.starlake.quack.ondemand.state.testkit.TestPostgres.*
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.sql.DriverManager
import scala.util.Try

/** The pins of running distributed queries in Postgres (`qodstate_split_pin`, changeset 0066). */
class SplitPinStoreSpec extends AnyFlatSpec with Matchers:

  TestPostgres.dropStrayTestDatabases("qodpin")

  private def withStore(test: PostgresSplitPinStore => Unit): Unit =
    if !TestPostgres.reachable then cancel("local Postgres not reachable")
    val dbName = s"qodpin_test_${System.nanoTime()}"
    psql("postgres", s"""CREATE DATABASE "$dbName"""")
    try
      val url = dbUrl(dbName)
      new LiquibaseRunner(url, pgUser, pgPass).run()
      test(new PostgresSplitPinStore(() => DriverManager.getConnection(url, pgUser, pgPass)))
    finally Try(psql("postgres", s"""DROP DATABASE IF EXISTS "$dbName" WITH (FORCE)"""))

  "PostgresSplitPinStore" should "hold the oldest live pin of a database as its floor until unpinned" in withStore {
    s =>
      s.floor("acme", "acme_lake") shouldBe None
      s.pin("r1", "acme", "acme_lake", 12L, 120)
      s.pin("r2", "acme", "acme_lake", 9L, 120)
      s.pin("r3", "acme", "acme_other", 3L, 120)
      s.pin("r4", "globex", "acme_lake", 1L, 120)
      s.floor("acme", "acme_lake") shouldBe Some(9L)
      s.unpin("r2")
      s.floor("acme", "acme_lake") shouldBe Some(12L)
      s.unpin("r1")
      s.floor("acme", "acme_lake") shouldBe None
  }

  it should "ignore an expired pin, keep a renewed one and sweep the expired" in withStore { s =>
    s.pin("old", "acme", "acme_lake", 5L, 0)
    s.pin("kept", "acme", "acme_lake", 7L, 0)
    s.renew("kept", 120)
    s.floor("acme", "acme_lake") shouldBe Some(7L)
    s.sweep() shouldBe 1
    s.floor("acme", "acme_lake") shouldBe Some(7L)
    s.unpin("kept")
    s.sweep() shouldBe 0
  }
