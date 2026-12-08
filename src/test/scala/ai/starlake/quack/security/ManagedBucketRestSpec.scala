package ai.starlake.quack.security

import ai.starlake.quack.ManagedObjectStoreConfig
import ai.starlake.quack.edge.StatementRecord
import ai.starlake.quack.ondemand.telemetry.StatementEvent
import ai.starlake.quack.ondemand.telemetry.testkit.RecordingTelemetryStore
import ai.starlake.quack.model.{PoolKey, RoleDistribution, TenantDbKind}
import ai.starlake.quack.ondemand.auth.PatAuthenticator
import ai.starlake.quack.ondemand.state.testkit.TestPostgres
import ai.starlake.quack.ondemand.state.{LiquibaseRunner, PatStore, UserGrant, UserStore}
import cats.effect.unsafe.implicits.global
import org.scalatest.BeforeAndAfterAll
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.time.Instant

/** The operator's managed bucket over the real REST listener: a tenant admin reads the display
  * bucket in every answer, structured fields and free text alike, and never the operator's bucket,
  * endpoint or access key; a superuser reads the real values.
  */
class ManagedBucketRestSpec
    extends AnyFlatSpec
    with Matchers
    with SecurityHttpHelpers
    with BeforeAndAfterAll:

  TestPostgres.dropStrayTestDatabases("qodmaskpat")
  private val dbName           = s"qodmaskpat_test_${System.nanoTime()}"
  private var users: UserStore = null
  private var pats: PatStore   = null

  override def beforeAll(): Unit =
    if TestPostgres.reachable then
      TestPostgres.psql("postgres", s"""CREATE DATABASE "$dbName"""")
      val url = TestPostgres.dbUrl(dbName)
      new LiquibaseRunner(url, TestPostgres.pgUser, TestPostgres.pgPass).run()
      users = new UserStore(url, TestPostgres.pgUser, TestPostgres.pgPass)
      pats = new PatStore(url, TestPostgres.pgUser, TestPostgres.pgPass)
      users.upsertUser(None, SecurityFixtures.RootUsername, SecurityFixtures.RootPassword, "admin")

  override def afterAll(): Unit =
    if pats != null then pats.close()
    if users != null then users.close()
    if TestPostgres.reachable then scala.util.Try(TestPostgres.dropDatabase(dbName))
    ()

  private val managedCfg = ManagedObjectStoreConfig(
    enabled = true,
    endpoint = "http://127.0.0.1:19000",
    bucket = "qod-managed",
    accessKeyId = "AKOPERATOR",
    secretAccessKey = "SKOPERATOR"
  )

  private val defaults = Map(
    "pgHost"     -> "h",
    "pgPort"     -> "0",
    "pgUser"     -> "u",
    "pgPassword" -> "s",
    "schemaName" -> "main"
  )

  /** A harness with managed storage on, one managed database `acme_lake` with a pool `lake`, and a
    * statement history row whose error names the managed bucket path-style. Answers the harness and
    * the database's real data path.
    */
  private def boot(
      withPats: Boolean = false,
      cfg: ManagedObjectStoreConfig = managedCfg
  ): (ManagerServerHarness.Harness, String) =
    val fix = SecurityFixtures.freshStore()
    val h   =
      if withPats then
        ManagerServerHarness.boot(
          fix.store,
          supervisorDefaults = defaults,
          managedStore = Some(cfg),
          telemetryStore = new RecordingTelemetryStore,
          patStore = Some(pats),
          patUserOf =
            Some((tenant, username) => users.userIdOf(tenant, username).flatMap(users.userById)),
          patAuth = Some(
            new PatAuthenticator(
              pats,
              users.userById,
              u => List(UserGrant(u.tenant, u.kind)),
              tenantDisabled = _ => false
            )
          )
        )
      else
        ManagerServerHarness.boot(
          fix.store,
          supervisorDefaults = defaults,
          managedStore = Some(cfg),
          telemetryStore = new RecordingTelemetryStore
        )
    val td = h.supervisor
      .createTenantDb(
        SecurityFixtures.TenantId,
        "lake",
        TenantDbKind.DuckLake,
        Map.empty,
        "",
        managedStorage = true,
        writerTrusted = true
      )
      .unsafeRunSync()
      .fold(e => fail(e.message), identity)
    h.supervisor
      .createPool(
        PoolKey(SecurityFixtures.TenantId, td.name, "lake"),
        RoleDistribution(0, 0, 1),
        startSuspended = true
      )
      .unsafeRunSync()
    val prefix = td.dataPath.stripPrefix("s3://qod-managed/")
    h.stmtHistory.record(
      StatementRecord(
        Instant.parse("2026-12-01T10:00:01Z"),
        SecurityFixtures.BobUsername,
        SecurityFixtures.TenantId,
        "lake",
        "n1",
        "SELECT * FROM t",
        3L,
        "permanent",
        Some(
          s"HTTP Error: HTTP GET error reading 's3://qod-managed/${prefix}t.parquet' " +
            "(HTTP 404 Not Found)\n\nNoSuchKey: The specified key does not exist. " +
            "Could not establish connection to 127.0.0.1:19000"
        )
      )
    )
    h.stmtHistory.record(
      StatementRecord(
        Instant.parse("2026-12-01T10:00:00Z"),
        SecurityFixtures.AliceUsername,
        SecurityFixtures.TenantId,
        "lake",
        "n1",
        "SELECT * FROM t",
        3L,
        "permanent",
        Some(s"IO Error: HTTP GET error on 'http://127.0.0.1:19000/qod-managed/${prefix}t.parquet'")
      )
    )
    // The profile's statement list reads history (the telemetry store): the same two rows there.
    h.telemetryStore.appendStatements(
      h.stmtHistory
        .snapshot(10)
        .map(r =>
          StatementEvent(
            r.ts,
            r.user,
            r.tenant,
            r.pool,
            r.nodeId,
            r.sql,
            r.durationMs,
            None,
            r.status,
            r.error
          )
        )
    )
    (h, td.dataPath)

  private def alice(h: ManagerServerHarness.Harness): String =
    h.mintToken(
      SecurityFixtures.AliceUsername,
      SecurityFixtures.AlicePassword,
      Some(SecurityFixtures.TenantId)
    )

  private def shouldNotLeak(body: String): Unit =
    body should not include "qod-managed"
    body should not include "127.0.0.1:19000"
    body should not include "AKOPERATOR"

  private val tenant = SecurityFixtures.TenantId

  "A tenant admin" should "read the display bucket in the database list, with no operator store" in {
    val (h, real) = boot()
    try
      val resp = get(h.httpClient, s"${h.baseUrl}/api/database/list?tenant=$tenant", Some(alice(h)))
      withClue(resp.body()) {
        resp.statusCode() shouldBe 200
        shouldNotLeak(resp.body())
        resp.body() should include(real.replace("s3://qod-managed/", "s3://managed-storage/"))
      }
    finally h.shutdown()
  }

  it should "read the display bucket in the pool list and status" in {
    val (h, real) = boot()
    try
      val token = alice(h)
      for url <- List(
          s"${h.baseUrl}/api/pool/list",
          s"${h.baseUrl}/api/pool/$tenant/${tenant}_lake/lake/status"
        )
      do
        val resp = get(h.httpClient, url, Some(token))
        withClue(s"$url: ${resp.body()}") {
          resp.statusCode() shouldBe 200
          shouldNotLeak(resp.body())
          resp.body() should include(real.replace("s3://qod-managed/", "s3://managed-storage/"))
        }
    finally h.shutdown()
  }

  it should "read the display bucket in a 200 answer's free text (statement history)" in {
    val (h, real) = boot()
    try
      val resp = get(h.httpClient, s"${h.baseUrl}/api/node/statements", Some(alice(h)))
      withClue(resp.body()) {
        resp.statusCode() shouldBe 200
        shouldNotLeak(resp.body())
        resp.body() should include(
          real.replace("s3://qod-managed/", "s3://managed-storage/") + "t.parquet"
        )
      }
    finally h.shutdown()
  }

  it should "read a statement's own text as it was written, a correct guess like a wrong one" in {
    val (h, _) = boot()
    try
      val guesses = List("s3://qod-managed/x", "s3://not-it-at/x")
      for (guess, i) <- guesses.zipWithIndex do
        val sql = s"SELECT CAST('$guess' AS INT)"
        h.stmtHistory.record(
          StatementRecord(
            Instant.parse(s"2026-12-01T10:00:1${i}Z"),
            SecurityFixtures.AliceUsername,
            SecurityFixtures.TenantId,
            "lake",
            "n1",
            sql,
            1L,
            "permanent",
            Some(s"Conversion Error: Could not convert string '$guess' to INT32\n\nLINE 1: $sql")
          )
        )
      val resp = get(h.httpClient, s"${h.baseUrl}/api/node/statements", Some(alice(h)))
      withClue(resp.body()) {
        resp.statusCode() shouldBe 200
        for guess <- guesses do
          resp.body() should include(s"SELECT CAST('$guess' AS INT)")
          resp.body() should include(s"Could not convert string '$guess' to INT32")
        resp.body() should not include "http://127.0.0.1:19000/qod-managed/"
      }
    finally h.shutdown()
  }

  "A superuser" should "read the real bucket, endpoint and key" in {
    val (h, real) = boot()
    try
      val token = h.superuserSession()
      val dbs   = get(h.httpClient, s"${h.baseUrl}/api/database/list?tenant=$tenant", Some(token))
      withClue(dbs.body()) {
        dbs.statusCode() shouldBe 200
        dbs.body() should include(real)
        dbs.body() should include("AKOPERATOR")
        dbs.body() should not include "SKOPERATOR"
      }
      val history = get(h.httpClient, s"${h.baseUrl}/api/node/statements", Some(token))
      withClue(history.body()) {
        history.body() should include("http://127.0.0.1:19000/qod-managed/")
      }
    finally h.shutdown()
  }

  "A tenant user" should "read the display bucket in their own statement history" in {
    val (h, real) = boot()
    try
      val bob = h.mintToken(
        SecurityFixtures.BobUsername,
        SecurityFixtures.BobPassword,
        Some(SecurityFixtures.TenantId)
      )
      val resp = get(h.httpClient, s"${h.baseUrl}/api/profile/statements", Some(bob))
      withClue(resp.body()) {
        resp.statusCode() shouldBe 200
        shouldNotLeak(resp.body())
        resp.body() should include(
          real.replace("s3://qod-managed/", "s3://managed-storage/") + "t.parquet"
        )
        resp.body() should include("Could not establish connection to managed-storage")
      }
    finally h.shutdown()
  }

  "A superuser personal access token" should "read the real bucket, as a superuser session does" in {
    assume(TestPostgres.reachable, "Postgres unreachable: the PAT store needs it")
    val (h, real) = boot(withPats = true)
    try
      val pat = h.superuserPat()
      val dbs = get(h.httpClient, s"${h.baseUrl}/api/database/list?tenant=$tenant", Some(pat))
      withClue(dbs.body()) {
        dbs.statusCode() shouldBe 200
        dbs.body() should include(real)
        dbs.body() should include("AKOPERATOR")
      }
      val history = get(h.httpClient, s"${h.baseUrl}/api/node/statements", Some(pat))
      withClue(history.body()) {
        history.body() should include("http://127.0.0.1:19000/qod-managed/")
      }
    finally h.shutdown()
  }

  "A tenant's own store on the managed provider" should "read as it is, not as the managed one" in {
    // Managed storage on a shared provider host with no port (Wasabi, B2, DO Spaces, ...), and a
    // tenant database on the tenant's own bucket there.
    val wasabi = managedCfg.copy(endpoint = "s3.wasabisys.com")
    val (h, _) = boot(cfg = wasabi)
    try
      val ownSql =
        "CREATE OR REPLACE SECRET own (TYPE s3, KEY_ID 'AKTENANT', SECRET 'SKT', ENDPOINT " +
          "'s3.wasabisys.com'); SELECT 1 FROM 'https://example.com/qod-managed/f.csv'"
      h.supervisor
        .createTenantDb(
          SecurityFixtures.TenantId,
          "own",
          TenantDbKind.DuckLake,
          Map.empty,
          "s3://alice-lake/own/",
          objectStore = Map(
            "s3_access_key_id"     -> "AKTENANT",
            "s3_secret_access_key" -> "SKT",
            "s3_endpoint"          -> "s3.wasabisys.com",
            "s3_url_style"         -> "path"
          ),
          initSql = ownSql,
          initSqlTrusted = true,
          writerTrusted = true
        )
        .unsafeRunSync()
        .fold(e => fail(e.message), identity)
      val resp = get(h.httpClient, s"${h.baseUrl}/api/database/list?tenant=$tenant", Some(alice(h)))
      withClue(resp.body()) {
        resp.statusCode() shouldBe 200
        resp.body() should include(""""s3_endpoint":"s3.wasabisys.com"""")
        resp.body() should include("ENDPOINT 's3.wasabisys.com'")
        resp.body() should include("https://example.com/qod-managed/f.csv")
        resp.body() should include("s3://alice-lake/own/")
      }
    finally h.shutdown()
  }
