package ai.starlake.quack.ondemand.manifest

import ai.starlake.quack.model.Tenant
import ai.starlake.quack.ondemand.state.{
  ControlPlaneStore,
  LiquibaseRunner,
  PostgresControlPlaneStore,
  RoleRowPolicy,
  RowPolicyCommand
}
import ai.starlake.quack.ondemand.state.testkit.TestPostgres
import io.circe.yaml.v12.parser
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.time.Instant
import scala.io.Source
import scala.util.{Try, Using}

/** A manifest import with row policies on real Postgres: migration 0062's CHECK refuses a blank
  * name, so an entry without one (an old backup) must be named by the importer.
  */
class ManifestRowPolicyPostgresSpec extends AnyFlatSpec with Matchers:
  TestPostgres.dropStrayTestDatabases("qodrowpol")

  private def withStore(test: PostgresControlPlaneStore => Unit): Unit =
    TestPostgres.ensureReachable()
    val dbName = s"qodrowpol_test_${java.util.UUID.randomUUID().toString.take(8)}"
    TestPostgres.psql("postgres", s"""CREATE DATABASE "$dbName"""")
    try
      val url = TestPostgres.dbUrl(dbName)
      new LiquibaseRunner(url, TestPostgres.pgUser, TestPostgres.pgPass).run()
      val store = new PostgresControlPlaneStore(url, TestPostgres.pgUser, TestPostgres.pgPass)
      try test(store)
      finally store.close()
    finally Try(TestPostgres.dropDatabase(dbName))

  private def manifest(policies: List[ManifestRoleRowPolicy]) = ConfigManifest(
    apiVersion = ConfigManifest.ApiVersion,
    kind = ConfigManifest.Kind,
    exportedAt = Instant.EPOCH,
    exportedFrom = ExportedFrom("0.2.0", "test"),
    tenants = List(ManifestTenant(name = "acme")),
    roles = List(ManifestRole(tenant = "acme", name = "analyst", rowPolicies = policies))
  )

  private def bundled(resource: String): ConfigManifest =
    val stream = getClass.getClassLoader.getResourceAsStream(resource)
    val yaml   = Using.resource(Source.fromInputStream(stream, "UTF-8"))(_.mkString)
    parser.parse(yaml).flatMap(_.as[ConfigManifest]).toOption.get

  "A manifest import on Postgres" should "store an unnamed and a named row policy" in withStore {
    store =>
      val unnamed = ManifestRoleRowPolicy("*", "main", "docs", "owner = ${user}")
      val named   = ManifestRoleRowPolicy(
        "*",
        "main",
        "docs",
        "true",
        command = "select",
        name = Some("docs_read")
      )
      ManifestImporter.apply(
        manifest(List(unnamed, named)),
        store,
        requireEncryption = false
      ) shouldBe Right(())
      val role     = store.listRoles("acme").find(_.name == "analyst").get
      val policies = store.listRowPolicies(role.id)
      policies.map(p => (p.name, p.command)).toSet shouldBe
        Set(("analyst_all", RowPolicyCommand.All), ("docs_read", RowPolicyCommand.Select))
  }

  it should "import the minimal demo bootstrap manifest" in withStore { store =>
    ManifestImporter.apply(
      bundled("bootstrap-demo-minimal.yaml"),
      store,
      requireEncryption = false
    ) shouldBe Right(())
    val role = store.listRoles("acme").find(_.name == "analyst").get
    store.listRowPolicies(role.id).map(_.name) shouldBe List("analyst_all")
  }

  // Every writer of row-policy names holds the tenant's name lock while it checks and writes. The
  // import takes it first in its transaction and checks rules 4 and 5 again under it, so a policy
  // committed after validation, or one tenant named two ways, never gives a table two policies of
  // one name.

  private val docs = ManifestRoleRowPolicy("*", "main", "docs", "true")

  /** Tenant acme, shown as "Acme Corp", with role other, which holds no policy; answers its id. */
  private def seedOther(store: PostgresControlPlaneStore): String =
    ManifestImporter.apply(
      manifest(Nil).copy(
        tenants = List(ManifestTenant(name = "acme", displayName = "Acme Corp")),
        roles = List(ManifestRole(tenant = "acme", name = "other"))
      ),
      store,
      requireEncryption = false
    ) shouldBe Right(())
    store.listRoles("acme").find(_.name == "other").get.id

  private def interactiveX(roleId: String) =
    RoleRowPolicy("rp-x", roleId, "*", "main", "docs", "true", RowPolicyCommand.All, "x")

  private def policiesOnDocs(store: PostgresControlPlaneStore) =
    store.listTenantRowPolicies("acme").filter(_.tableName == "docs").map(p => (p.roleId, p.name))

  "The import's name lock" should
    "refuse a name an interactive create committed after validation, writing nothing" in
    withStore { store =>
      val other = seedOther(store)
      val m     = manifest(List(docs.copy(name = Some("x")))).copy(
        tenants = List(ManifestTenant(name = "acme", displayName = "Renamed"))
      )
      ManifestImporter.validate(m, store) shouldBe Right(())
      // The interactive create commits after validation, before the import's transaction opens.
      val racing = new ControlPlaneStore:
        export store.{atomically as _, *}
        private var raced             = false
        def atomically[A](f: => A): A =
          if !raced then
            raced = true
            store.insertRowPolicyIfNameFree(interactiveX(other), "acme").isRight shouldBe true
          store.atomically(f)
      val result = ManifestImporter.apply(m, racing, requireEncryption = false)
      result.left.toOption.get.exists(
        _.contains("row policy x on *.main.docs is held by role 'other'")
      ) shouldBe true
      store.listTenants().find(_.id == "acme").map(_.displayName) shouldBe Some("Acme Corp")
      store.listRoles("acme").exists(_.name == "analyst") shouldBe false
      policiesOnDocs(store) shouldBe List((other, "x"))
    }

  it should "make an interactive create wait from the import's first write until it commits" in
    withStore { store =>
      val other   = seedOther(store)
      val started = new java.util.concurrent.atomic.AtomicBoolean(false)
      val create  = new java.util.concurrent.FutureTask[Either[RoleRowPolicy, RoleRowPolicy]](() =>
        store.insertRowPolicyIfNameFree(interactiveX(other), "acme")
      )
      // The tenant's update is the import's first write and holds the tenant's row, which the
      // create's policy-version trigger updates. Once it is written, an interactive create of the
      // name starts on another connection, and the import goes on only when that create waits for
      // the name lock. Were the lock taken after that write, the create would hold the lock while
      // waiting for the row, and the import would then wait for the lock: a deadlock.
      val pausing = new ControlPlaneStore:
        export store.{upsertTenant as _, *}
        def upsertTenant(t: Tenant): Unit =
          store.upsertTenant(t)
          if started.compareAndSet(false, true) then
            new Thread(create).start()
            TestPostgres.awaitAdvisoryLockWaiter(store.jdbcDataSource)
      ManifestImporter.apply(
        manifest(List(docs.copy(name = Some("x")))).copy(
          tenants = List(ManifestTenant(name = "acme", displayName = "Renamed"))
        ),
        pausing,
        requireEncryption = false
      ) shouldBe Right(())
      started.get shouldBe true
      create.get(30, java.util.concurrent.TimeUnit.SECONDS).left.map(_.name) shouldBe Left("x")
      store.listTenants().find(_.id == "acme").map(_.displayName) shouldBe Some("Renamed")
      val analyst = store.listRoles("acme").find(_.name == "analyst").get.id
      policiesOnDocs(store) shouldBe List((analyst, "x"))
    }

  "Rules 4 and 5" should "group a tenant named by its id and by its display name as one" in
    withStore { store =>
      seedOther(store)
      val m = manifest(Nil).copy(
        tenants = Nil,
        roles = List(
          ManifestRole(
            tenant = "acme",
            name = "a",
            rowPolicies = List(docs.copy(name = Some("x")))
          ),
          ManifestRole(
            tenant = "Acme Corp",
            name = "b",
            rowPolicies = List(docs.copy(name = Some("X")))
          )
        )
      )
      val errs = ManifestImporter.validate(m, store).left.toOption.get
      errs.exists(_.contains("tenant 'acme': two row policies named")) shouldBe true
      ManifestImporter.apply(m, store, requireEncryption = false).isLeft shouldBe true
      store.listTenantRowPolicies("acme") shouldBe Nil
    }
