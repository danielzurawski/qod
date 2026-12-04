package ai.starlake.quack.ondemand.bootstrap

import ai.starlake.quack.model.Tenant
import ai.starlake.quack.ondemand.state.{LiquibaseRunner, PostgresControlPlaneStore}
import ai.starlake.quack.ondemand.state.testkit.TestPostgres
import cats.effect.unsafe.implicits.global
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.sql.SQLException
import java.util.concurrent.{CountDownLatch, TimeUnit}
import scala.concurrent.duration.{DurationInt, FiniteDuration}
import scala.concurrent.{blocking, Await, ExecutionContext, Future}
import scala.util.{Success, Try}

/** The demo bootstrap imports only into a store without tenants, and that decision must hold until
  * the import commits: a tenant another transaction creates meanwhile must stop it, never be
  * overwritten by it. It waits for that transaction only while the store looks empty, and for a
  * bounded time, so a leader duty fails instead of hanging. Runs on Postgres, where the
  * transactions are real.
  */
class DemoBootstrapHookPostgresSpec extends AnyFlatSpec with Matchers:

  TestPostgres.dropStrayTestDatabases("qodboot")
  private given ExecutionContext = ExecutionContext.global

  private val Manifest =
    """|apiVersion: quack-on-demand/v1
       |kind: ConfigManifest
       |exportedAt: '1970-01-01T00:00:00Z'
       |exportedFrom: { managerVersion: 'test', hostname: 'spec' }
       |tenants:
       |  - name: acme
       |  - name: globex
       |""".stripMargin

  private def withStore(test: (PostgresControlPlaneStore, String) => Unit): Unit =
    if !TestPostgres.reachable then cancel("local Postgres not reachable (SL_TEST_PG_* envs)")
    val dbName = s"qodboot_test_${System.nanoTime()}"
    TestPostgres.psql("postgres", s"""CREATE DATABASE "$dbName"""")
    try
      val url = TestPostgres.dbUrl(dbName)
      new LiquibaseRunner(url, TestPostgres.pgUser, TestPostgres.pgPass).run()
      val store = new PostgresControlPlaneStore(url, TestPostgres.pgUser, TestPostgres.pgPass)
      try test(store, url)
      finally store.close()
    finally Try(TestPostgres.dropDatabase(dbName))

  private def bootstrap(store: PostgresControlPlaneStore, lockTimeout: FiniteDuration): Unit =
    DemoBootstrapHook
      .run(
        env = k => Option.when(k == "QOD_BOOTSTRAP_YAML")("/demo.yaml"),
        readFile = _ => Success(Manifest),
        store = store,
        requireEncryption = false,
        lockTimeout = lockTimeout
      )
      .unsafeRunSync()

  /** Runs `body` while another transaction holds an uncommitted tenant write, then commits it.
    * Every wait is bounded: a write that fails, or never gets a connection, fails the test with its
    * cause instead of hanging it, and the open transaction commits after a minute at most.
    */
  private def whileTenantWriteOpen(store: PostgresControlPlaneStore, write: => Unit)(
      body: => Unit
  ): Unit =
    val written = new CountDownLatch(1)
    val commit  = new CountDownLatch(1)
    val writing = Future(store.atomically {
      write
      written.countDown()
      blocking(commit.await(60, TimeUnit.SECONDS))
    })
    if !written.await(30, TimeUnit.SECONDS) then
      fail(s"the tenant write did not happen within 30 s: ${writing.value}")
    try body
    finally
      commit.countDown()
      Await.result(writing, 30.seconds)

  "DemoBootstrapHook.run" should
    "fail, without importing, while another transaction creates the first tenant" in withStore {
      (store, _) =>
        whileTenantWriteOpen(store, store.upsertTenant(Tenant(id = "initech"))) {
          val e = the[SQLException] thrownBy Await.result(
            Future(bootstrap(store, lockTimeout = 200.millis)),
            30.seconds
          )
          e.getSQLState shouldBe "55P03"
        }
        store.listTenants().map(_.id).toSet shouldBe Set("initech")
    }

  // Not the race of the test above (the hook before the fix passes this too, as it took no lock
  // at all): it pins the fix's own pre-check, that the import's lock is taken only while the store
  // looks empty, so a store that holds a tenant never waits behind a tenant write. Taking the lock
  // there would wait out the 20 s lock timeout and fail with it.
  it should "not take the import's lock on a store that holds a tenant" in withStore { (store, _) =>
    store.upsertTenant(Tenant(id = "initech"))
    whileTenantWriteOpen(store, store.upsertTenant(Tenant(id = "initech", displayName = "I"))) {
      Await.result(Future(bootstrap(store, lockTimeout = 20.seconds)), 30.seconds)
    }
    store.listTenants().map(_.id).toSet shouldBe Set("initech")
  }

  it should "import into a store without tenants" in withStore { (store, _) =>
    bootstrap(store, DemoBootstrapHook.LockTimeout)
    store.listTenants().map(_.id).toSet shouldBe Set("acme", "globex")
  }
