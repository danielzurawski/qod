package ai.starlake.quack.ondemand.api

import ai.starlake.quack.edge.adapter.NodeLoadTracker
import ai.starlake.quack.model.{DuckDbCatalogs, PoolKey, Tenant}
import ai.starlake.quack.ondemand.PoolSupervisor
import ai.starlake.quack.ondemand.auth.SessionScope
import ai.starlake.quack.ondemand.initsql.{InitSqlChecker, InitSqlRefusal, InitSqlVerdict}
import ai.starlake.quack.ondemand.manifest.{
  ConfigManifest,
  ExportedFrom,
  ManifestImporter,
  ManifestPool,
  ManifestRoleDistribution,
  ManifestTenant,
  ManifestTenantDb
}
import ai.starlake.quack.ondemand.runtime.testkit.{LogCapture, StubQuackBackend}
import ai.starlake.quack.ondemand.state.InMemoryControlPlaneStore
import cats.effect.IO
import cats.effect.unsafe.implicits.global
import ch.qos.logback.classic.Level
import io.circe.yaml.v12.parser
import org.scalatest.OptionValues
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

/** `__qod_` names the catalogs QoD keeps for itself (decision 15): no new database's catalog alias
  * (its catalogAlias, else its dbName) and no new federated source alias may start with it, in any
  * case, `400 reserved_name` on create and update, for every caller. Since no node attaches such a
  * catalog (node protocol 13), a stored database alias blocks its database until an update moves
  * it; the row keeps taking updates that leave it alone, and a manifest import keeps it with one
  * ERROR line, so a backup always restores. A stored federated source alias does not block its
  * database (every node skips its ATTACH): boot reports it among its problems. The federated
  * sources' REST side is in [[FederatedSourceHandlersSpec]].
  */
class ReservedCatalogAliasSpec extends AnyFlatSpec with Matchers with OptionValues:

  private val superuser: SessionScope.Resolver   = _ => SessionScope.Superuser
  private val tenantAdmin: SessionScope.Resolver = _ => SessionScope(false, Set("acme"))

  private val fileMeta = Map("dbName" -> "acme_lake", "schemaName" -> "main")

  private def fixture() =
    val store = new InMemoryControlPlaneStore()
    val sup   = new PoolSupervisor(new StubQuackBackend(), new NodeLoadTracker, store)
    sup.createTenant(Tenant("acme")).unsafeRunSync()
    (store, sup, new TenantDbHandlers(sup, requireEncryption = false))

  private def createFile(h: TenantDbHandlers, metastore: Map[String, String]) =
    h.createTenantDb(
      TenantDbRequest(
        tenant = "acme",
        name = "lake",
        kind = "duckdb-file",
        metastore = metastore,
        dataPath = "/nonexistent/ddb/acme_lake.duckdb"
      ),
      None
    )(superuser)
      .unsafeRunSync()

  private def assertReserved(res: Either[(sttp.model.StatusCode, ErrorResponse), ?]): Unit =
    val (status, err) = res.left.toOption.value
    status.code shouldBe 400
    err.error shouldBe "reserved_name"
    err.message should include(DuckDbCatalogs.ReservedPrefix)

  private def stored(store: InMemoryControlPlaneStore, name: String) =
    store.snapshot().tenantDbs.find(_.name == name)

  "DuckDbCatalogs.isReserved" should "match the prefix in any ASCII case, and nothing else" in {
    List("__qod_split", "__QOD_split", "__Qod_x", "__qod_").foreach(a =>
      withClue(a)(DuckDbCatalogs.isReserved(a) shouldBe true)
    )
    List("_qod_x", "qod_x", "__qodx", "x__qod_", "__ducklake_metadata_x", "").foreach(a =>
      withClue(a)(DuckDbCatalogs.isReserved(a) shouldBe false)
    )
  }

  "database/create" should "refuse a reserved catalogAlias or dbName, writing nothing" in {
    for meta <- List(
        fileMeta + ("catalogAlias" -> "__qod_split"),
        fileMeta + ("catalogAlias" -> "__QOD_mine"),
        Map("dbName" -> "__qod_lake", "schemaName" -> "main")
      )
    do
      val (store, sup, h) = fixture()
      withClue(meta)(assertReserved(createFile(h, meta)))
      stored(store, "acme_lake") shouldBe None
      sup.findTenantDb("acme", "acme_lake") shouldBe None
    // The premise: the same create with another alias goes through.
    val (_, _, h) = fixture()
    createFile(h, fileMeta + ("catalogAlias" -> "sales")).isRight shouldBe true
  }

  it should "refuse a tenant admin's reserved alias before initSql's check starts a process" in {
    val asked                   = new java.util.concurrent.atomic.AtomicInteger(0)
    val checker: InitSqlChecker = _ =>
      asked.incrementAndGet()
      IO.pure(InitSqlVerdict.Checked(1, List(InitSqlRefusal(1, "refused"))))
    val (store, sup, _) = fixture()
    val h = new TenantDbHandlers(sup, requireEncryption = false, initSqlChecker = checker)
    def create(alias: String) =
      h.createTenantDb(
        TenantDbRequest(
          tenant = "acme",
          name = "mem",
          kind = "memory",
          metastore = Map("catalogAlias" -> alias),
          initSql = "SET threads = 2;"
        ),
        None
      )(tenantAdmin)
        .unsafeRunSync()
    assertReserved(create("__qod_mine"))
    asked.get shouldBe 0
    stored(store, "acme_mem") shouldBe None
    // The premise: the same create with another alias reaches the check.
    create("mine").left.toOption.value._2.error shouldBe "init_sql_refused"
    asked.get shouldBe 1
  }

  // A tenant admin meets the same check (it sits in the supervisor, for every writer): on create
  // above, ahead of initSql's check, and on update here.
  "database/update" should "refuse moving the catalog alias to a reserved one, leaving the row" in {
    val (store, _, h) = fixture()
    createFile(h, fileMeta).isRight shouldBe true
    for scope <- List(superuser, tenantAdmin) do
      assertReserved(
        h.update(
          UpdateTenantDbRequest(
            "acme",
            "acme_lake",
            metastore = Some(fileMeta + ("catalogAlias" -> "__qod_split"))
          ),
          None
        )(scope)
          .unsafeRunSync()
      )
    stored(store, "acme_lake").value.metastore shouldBe fileMeta
  }

  it should "refuse a tenant admin's move to a reserved alias before initSql's check starts a process" in {
    val asked                   = new java.util.concurrent.atomic.AtomicInteger(0)
    val checker: InitSqlChecker = _ =>
      asked.incrementAndGet()
      IO.pure(InitSqlVerdict.Checked(1, Nil))
    val (store, sup, plain) = fixture()
    createFile(plain, fileMeta).isRight shouldBe true
    val h = new TenantDbHandlers(sup, requireEncryption = false, initSqlChecker = checker)
    def update(alias: String) =
      h.update(
        UpdateTenantDbRequest(
          "acme",
          "acme_lake",
          metastore = Some(fileMeta + ("catalogAlias" -> alias)),
          initSql = Some("SET threads = 2;")
        ),
        None
      )(tenantAdmin)
        .unsafeRunSync()
    assertReserved(update("__qod_mine"))
    asked.get shouldBe 0
    stored(store, "acme_lake").value.metastore shouldBe fileMeta
    // The premise: the same update with another alias reaches the check.
    update("mine").isRight shouldBe true
    asked.get shouldBe 1
  }

  it should "keep taking updates that leave a stored reserved alias as it is" in {
    val (store, sup, h) = fixture()
    createFile(h, fileMeta).isRight shouldBe true
    val reserved = fileMeta + ("catalogAlias" -> "__qod_old")
    store.upsertTenantDb(stored(store, "acme_lake").value.copy(metastore = reserved))
    sup.restore()
    h.update(UpdateTenantDbRequest("acme", "acme_lake", defaultSchema = Some("main")), None)(
      superuser
    ).unsafeRunSync()
      .isRight shouldBe true
    // Sent again as stored, in another case: the same catalog, still accepted.
    h.update(
      UpdateTenantDbRequest(
        "acme",
        "acme_lake",
        metastore = Some(fileMeta + ("catalogAlias" -> "__QOD_OLD"))
      ),
      None
    )(superuser)
      .unsafeRunSync()
      .isRight shouldBe true
    // Moving it to another reserved alias is a new reserved alias: refused.
    assertReserved(
      h.update(
        UpdateTenantDbRequest(
          "acme",
          "acme_lake",
          metastore = Some(fileMeta + ("catalogAlias" -> "__qod_new"))
        ),
        None
      )(superuser)
        .unsafeRunSync()
    )
    // Moving it away from the reserved prefix is the fix.
    h.update(
      UpdateTenantDbRequest(
        "acme",
        "acme_lake",
        metastore = Some(fileMeta + ("catalogAlias" -> "sales"))
      ),
      None
    )(superuser)
      .unsafeRunSync()
      .isRight shouldBe true
    stored(store, "acme_lake").value.metastore.get("catalogAlias") shouldBe Some("sales")
  }

  "a stored reserved catalog alias" should "block its database on every surface, until an update moves it" in {
    val store   = new InMemoryControlPlaneStore()
    val backend = new StubQuackBackend()
    val tracker = new NodeLoadTracker
    val sup     = new PoolSupervisor(backend, tracker, store)
    val stored  = ConfigManifest(
      ConfigManifest.ApiVersion,
      ConfigManifest.Kind,
      java.time.Instant.EPOCH,
      ExportedFrom("test", "test"),
      tenants = List(
        ManifestTenant(
          name = "acme",
          tenantDbs = List(
            ManifestTenantDb(
              name = "acme_lake",
              kind = "duckdb-file",
              dataPath = "/nonexistent/ddb/acme_lake.duckdb",
              metastore = fileMeta + ("catalogAlias" -> "__QOD_Old")
            )
          ),
          pools = List(ManifestPool("bi", "acme_lake", ManifestRoleDistribution(0, 0, 1)))
        )
      )
    )
    ManifestImporter.apply(
      stored,
      store,
      requireEncryption = false,
      tenantFilesRoot = None
    ) shouldBe
      Right(())
    sup.restore()
    sup.reconcile().unsafeRunSync()
    backend.discoverExisting().unsafeRunSync() shouldBe empty

    val key = PoolKey("acme", "acme_lake", "bi")
    sup.poolBlockReason(key).value should include("__QOD_Old")
    sup.poolBlockReason(key).value should include("catalogAlias")
    val problems = sup.startupProblems()
    problems.map(p => (p.tenant, p.database, p.kind)) shouldBe
      List(("acme", "acme_lake", PoolSupervisor.StartupProblem.Kind.Blocked))
    problems.head.reason should include(DuckDbCatalogs.ReservedPrefix)
    problems.head.pools shouldBe List("bi")
    val listed = new PoolHandlers(sup, tracker)
      .listPools(None)(superuser)
      .unsafeRunSync()
      .toOption
      .value
      .pools
    listed.map(p => (p.pool, p.status)) shouldBe List(("bi", "blocked"))
    listed.head.statusDetail.value should include("__QOD_Old")

    // The fix: an alias of its own. The block ends, and reconcile starts the pool.
    new TenantDbHandlers(sup, requireEncryption = false)
      .update(
        UpdateTenantDbRequest(
          "acme",
          "acme_lake",
          metastore = Some(fileMeta + ("catalogAlias" -> "sales"))
        ),
        None
      )(superuser)
      .unsafeRunSync()
      .isRight shouldBe true
    sup.poolBlockReason(key) shouldBe None
    sup.startupProblems() shouldBe Nil
    sup.reconcile().unsafeRunSync()
    backend.discoverExisting().unsafeRunSync().map(_.poolKey) shouldBe List(key)
  }

  "a stored federated source alias that starts with __qod_" should "be reported among the boot problems, its database left running" in {
    val store   = new InMemoryControlPlaneStore()
    val backend = new StubQuackBackend()
    val aliases = new java.util.concurrent.atomic.AtomicReference[List[(String, String)]](Nil)
    val sup     = new PoolSupervisor(
      backend,
      new NodeLoadTracker,
      store,
      federatedSourceAliases = () => aliases.get()
    )
    val stored = ConfigManifest(
      ConfigManifest.ApiVersion,
      ConfigManifest.Kind,
      java.time.Instant.EPOCH,
      ExportedFrom("test", "test"),
      tenants = List(
        ManifestTenant(
          name = "acme",
          tenantDbs = List(
            ManifestTenantDb(
              name = "acme_lake",
              kind = "duckdb-file",
              dataPath = "/nonexistent/ddb/acme_lake.duckdb",
              metastore = fileMeta
            )
          ),
          pools = List(ManifestPool("bi", "acme_lake", ManifestRoleDistribution(0, 0, 1)))
        )
      )
    )
    ManifestImporter.apply(
      stored,
      store,
      requireEncryption = false,
      tenantFilesRoot = None
    ) shouldBe
      Right(())
    sup.restore()
    val id = sup.findTenantDb("acme", "acme_lake").value.id
    aliases.set(List(id -> "fedok", id -> "__QOD_Fed"))

    val key = PoolKey("acme", "acme_lake", "bi")
    sup.reconcile().unsafeRunSync()
    backend.discoverExisting().unsafeRunSync().map(_.poolKey) shouldBe List(key)
    sup.poolBlockReason(key) shouldBe None
    val problems = sup.startupProblems()
    problems.map(p => (p.tenant, p.database, p.kind, p.pools)) shouldBe
      List(("acme", "acme_lake", PoolSupervisor.StartupProblem.Kind.Federation, List("bi")))
    problems.head.reason should include("__QOD_Fed")
    problems.head.reason should include(DuckDbCatalogs.ReservedPrefix)
    problems.head.reason should not include "fedok"
    problems.head.fixes.head should include("create it again under an alias")
    // The source recreated under another alias: nothing to report.
    aliases.set(List(id -> "fedok", id -> "fed"))
    sup.startupProblems() shouldBe Nil
  }

  // ---------- manifest import ----------

  private val manifest: String =
    s"""apiVersion: quack-on-demand/v1
       |kind: ConfigManifest
       |exportedAt: '2026-12-03T00:00:00Z'
       |exportedFrom: { managerVersion: test, hostname: host }
       |tenants:
       |  - name: acme
       |    tenantDbs:
       |      - name: acme_lake
       |        kind: duckdb-file
       |        dataPath: /nonexistent/ddb/acme_lake.duckdb
       |        metastore:
       |          "dbName": "acme_lake"
       |          "schemaName": "main"
       |          "catalogAlias": "__qod_old"
       |        federatedSources:
       |          - alias: __qod_fed
       |            setupSql: "SELECT 1"
       |          - alias: fedok
       |            setupSql: "SELECT 1"
       |""".stripMargin

  private def manifestHandlers(store: InMemoryControlPlaneStore): ManifestHandlers =
    val sup = new PoolSupervisor(StubQuackBackend.noop(), new NodeLoadTracker, store)
    new ManifestHandlers(
      store,
      sup,
      managerVersion = "test",
      hostname = "host",
      requireEncryption = false
    )

  "a manifest import" should "keep a stored reserved catalog alias, with one ERROR line" in {
    val noSources = manifest.linesIterator.takeWhile(!_.contains("federatedSources")).mkString("\n")
    val store     = new InMemoryControlPlaneStore()
    val (result, events) = LogCapture.logged(ManifestImporter.getClass.getName)(
      manifestHandlers(store).importYaml(noSources + "\n", None)(superuser).unsafeRunSync()
    )
    result.isRight shouldBe true
    stored(store, "acme_lake").value.metastore.get("catalogAlias") shouldBe Some("__qod_old")
    val lines = events
      .filter(_.getLevel == Level.ERROR)
      .map(_.getFormattedMessage)
      .filter(_.contains(DuckDbCatalogs.ReservedPrefix))
    lines.size shouldBe 1
    lines.head should include("'acme_lake'")
    lines.head should include("'acme'")
  }

  "ManifestImporter.reservedAliases" should "name each catalog and source alias, once each" in {
    val m     = parser.parse(manifest).flatMap(_.as[ConfigManifest]).toOption.value
    val lines = ManifestImporter.reservedAliases(m)
    lines.size shouldBe 2
    lines.exists(l => l.contains("'acme_lake'") && l.contains("'__qod_old'")) shouldBe true
    lines.exists(l => l.contains("'acme_lake'") && l.contains("'__qod_fed'")) shouldBe true
    lines.exists(_.contains("fedok")) shouldBe false
    lines.foreach(_ should include("imported as it is"))
  }
