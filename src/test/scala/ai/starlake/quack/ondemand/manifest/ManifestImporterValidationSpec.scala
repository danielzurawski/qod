// src/test/scala/ai/starlake/quack/ondemand/manifest/ManifestImporterValidationSpec.scala
package ai.starlake.quack.ondemand.manifest

import ai.starlake.quack.model.Tenant
import ai.starlake.quack.ondemand.state.InMemoryControlPlaneStore
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.time.Instant

class ManifestImporterValidationSpec extends AnyFlatSpec with Matchers:

  private def emptyStore = new InMemoryControlPlaneStore()

  private def baseManifest = ConfigManifest(
    apiVersion = ConfigManifest.ApiVersion,
    kind = ConfigManifest.Kind,
    exportedAt = Instant.EPOCH,
    exportedFrom = ExportedFrom("0.2.0", "test")
  )

  "ManifestImporter.validate" should "reject an unknown apiVersion" in {
    val m   = baseManifest.copy(apiVersion = "quack-on-demand/v0")
    val err = ManifestImporter.validate(m, emptyStore).left.toOption.get
    err.head should include("apiVersion")
  }

  it should "reject a user whose tenant is neither in the YAML nor the DB" in {
    val m =
      baseManifest.copy(users = List(ManifestUser(tenant = Some("ghost"), username = "alice")))
    val err = ManifestImporter.validate(m, emptyStore).left.toOption.get
    err.exists(_.contains("ghost")) shouldBe true
  }

  it should "accept a DB tenant referenced by its id when the display name differs" in {
    // The exporter writes tenant ids; a partial manifest (users only) must still validate
    // against a DB tenant whose display name is not its id.
    val store = emptyStore
    store.upsertTenant(Tenant(id = "acme", displayName = "Acme Corporation"))
    val m = baseManifest.copy(users = List(ManifestUser(tenant = Some("acme"), username = "alice")))
    ManifestImporter.validate(m, store) shouldBe Right(())
  }

  it should "reject duplicate (tenant, username) pairs" in {
    val m = baseManifest.copy(users =
      List(
        ManifestUser(tenant = None, username = "admin"),
        ManifestUser(tenant = None, username = "admin")
      )
    )
    val err = ManifestImporter.validate(m, emptyStore).left.toOption.get
    err.exists(_.contains("duplicate")) shouldBe true
  }

  it should "reject a user-role reference that doesn't resolve" in {
    val m = baseManifest.copy(
      tenants = List(ManifestTenant(name = "tpch")),
      users = List(ManifestUser(tenant = Some("tpch"), username = "alice", roles = List("ghost")))
    )
    val err = ManifestImporter.validate(m, emptyStore).left.toOption.get
    err.exists(_.contains("ghost")) shouldBe true
  }

  it should "accept a valid empty manifest" in {
    ManifestImporter.validate(baseManifest, emptyStore) shouldBe Right(())
  }
  // ------------------------------------------------------------------
  // Pool grants name a pool that exists: a name that resolves to nothing must never be stored
  // as `poolId = None`, which reads as "every pool in the tenant".
  // ------------------------------------------------------------------

  private def tenantWithPool = ManifestTenant(
    name = "acme",
    tenantDbs = List(ManifestTenantDb(name = "acme_db", kind = "memory")),
    pools = List(
      ManifestPool(
        name = "sales",
        tenantDb = "acme_db",
        roleDistribution = ManifestRoleDistribution(writeonly = 0, readonly = 0, dual = 1)
      )
    )
  )

  it should "reject a user pool grant naming a pool the tenant does not have" in {
    val m = baseManifest.copy(
      tenants = List(tenantWithPool),
      users = List(
        ManifestUser(
          tenant = Some("acme"),
          username = "alice",
          poolGrants = List(ManifestPoolGrant(pool = Some("saels")))
        )
      )
    )
    val err = ManifestImporter.validate(m, emptyStore).left.toOption.get
    err.exists(e => e.contains("alice") && e.contains("saels")) shouldBe true
  }

  it should "reject a user pool grant whose pool exists in the DB but the manifest drops it" in {
    // The tenant is in the manifest, so apply() replaces its pools with the manifest's: a pool
    // only the DB still has is gone by the time the grant is written.
    val store = emptyStore
    store.upsertTenant(Tenant(id = "acme"))
    val m = baseManifest.copy(
      tenants = List(tenantWithPool),
      users = List(
        ManifestUser(
          tenant = Some("acme"),
          username = "alice",
          poolGrants = List(ManifestPoolGrant(pool = Some("legacy")))
        )
      )
    )
    val err = ManifestImporter.validate(m, store).left.toOption.get
    err.exists(_.contains("legacy")) shouldBe true
  }

  it should "accept a user pool grant naming a pool of the manifest, and a tenant-wide one" in {
    val m = baseManifest.copy(
      tenants = List(tenantWithPool),
      users = List(
        ManifestUser(
          tenant = Some("acme"),
          username = "alice",
          poolGrants = List(ManifestPoolGrant(pool = Some("sales")), ManifestPoolGrant(None))
        )
      )
    )
    ManifestImporter.validate(m, emptyStore) shouldBe Right(())
  }

  it should "reject a pool grant whose tenant qualifier names an unknown tenant" in {
    val m = baseManifest.copy(
      tenants = List(tenantWithPool),
      users = List(
        ManifestUser(
          tenant = None,
          username = "root",
          kind = "admin",
          poolGrants = List(ManifestPoolGrant(pool = Some("sales"), tenant = Some("ghost")))
        )
      )
    )
    val err = ManifestImporter.validate(m, emptyStore).left.toOption.get
    err.exists(e => e.contains("root") && e.contains("ghost")) shouldBe true
  }

  it should "reject a tenant user's pool grant into another tenant" in {
    val m = baseManifest.copy(
      tenants = List(tenantWithPool, ManifestTenant(name = "globex")),
      users = List(
        ManifestUser(
          tenant = Some("globex"),
          username = "bob",
          poolGrants = List(ManifestPoolGrant(pool = Some("sales"), tenant = Some("acme")))
        )
      )
    )
    val err = ManifestImporter.validate(m, emptyStore).left.toOption.get
    err.exists(e => e.contains("bob") && e.contains("acme")) shouldBe true
  }

  it should "reject a superuser pool grant with no tenant qualifier" in {
    val m = baseManifest.copy(
      tenants = List(tenantWithPool),
      users = List(
        ManifestUser(
          tenant = None,
          username = "root",
          kind = "admin",
          poolGrants = List(ManifestPoolGrant(pool = Some("sales")))
        )
      )
    )
    val err = ManifestImporter.validate(m, emptyStore).left.toOption.get
    err.exists(_.contains("root")) shouldBe true
  }

  it should "reject a group pool grant naming a pool the tenant does not have" in {
    val m = baseManifest.copy(
      tenants = List(tenantWithPool),
      groups = List(
        ManifestGroup(
          tenant = "acme",
          name = "analysts",
          poolGrants = List(ManifestPoolGrant(pool = Some("saels")))
        )
      )
    )
    val err = ManifestImporter.validate(m, emptyStore).left.toOption.get
    err.exists(e => e.contains("analysts") && e.contains("saels")) shouldBe true
  }

  it should "reject a group pool grant into another tenant" in {
    val m = baseManifest.copy(
      tenants = List(tenantWithPool, ManifestTenant(name = "globex")),
      groups = List(
        ManifestGroup(
          tenant = "globex",
          name = "analysts",
          poolGrants = List(ManifestPoolGrant(pool = Some("sales"), tenant = Some("acme")))
        )
      )
    )
    val err = ManifestImporter.validate(m, emptyStore).left.toOption.get
    err.exists(e => e.contains("analysts") && e.contains("acme")) shouldBe true
  }

  it should "reject a built-in group that carries pool grants" in {
    val m = baseManifest.copy(
      tenants = List(tenantWithPool),
      groups = List(
        ManifestGroup(
          tenant = "acme",
          name = "qod_no_pools",
          poolGrants = List(ManifestPoolGrant(pool = Some("sales")))
        )
      )
    )
    val err = ManifestImporter.validate(m, emptyStore).left.toOption.get
    err.exists(_.contains("qod_no_pools")) shouldBe true
  }

  // ------------------------------------------------------------------
  // Platform roles and staff users (issue #274)
  // ------------------------------------------------------------------

  private def errorsOf(m: ConfigManifest): List[String] =
    ManifestImporter.validate(m, emptyStore).left.toOption.getOrElse(Nil)

  it should "reject platform roles on a tenant user" in {
    val m = baseManifest.copy(
      tenants = List(ManifestTenant(name = "acme")),
      platformRoles = List(ManifestPlatformRole("support")),
      users = List(
        ManifestUser(tenant = Some("acme"), username = "alice", platformRoles = List("support"))
      )
    )
    errorsOf(m) shouldBe List(
      "user 'alice': platform roles are held only by a tenant-less staff user"
    )
  }

  it should "reject platform roles on a tenant-less user that is not staff" in {
    val m = baseManifest.copy(
      platformRoles = List(ManifestPlatformRole("support")),
      users = List(
        ManifestUser(
          tenant = None,
          username = "root",
          kind = "admin",
          platformRoles = List("support")
        )
      )
    )
    errorsOf(m) shouldBe List(
      "user 'root': platform roles are held only by a tenant-less staff user"
    )
  }

  it should "reject a staff user with a tenant" in {
    val m = baseManifest.copy(
      tenants = List(ManifestTenant(name = "acme")),
      users = List(ManifestUser(tenant = Some("acme"), username = "sam", kind = "staff"))
    )
    errorsOf(m) shouldBe List("user 'sam': a staff user has no tenant")
  }

  it should "reject a staff user naming a platform role the manifest does not define" in {
    val m = baseManifest.copy(
      platformRoles = List(ManifestPlatformRole("support")),
      users = List(
        ManifestUser(tenant = None, username = "sam", kind = "staff", platformRoles = List("ghost"))
      )
    )
    errorsOf(m) shouldBe List(
      "user 'sam' references platform role 'ghost', which the manifest's platformRoles do not define"
    )
  }

  it should "resolve a staff user's platform role ignoring case" in {
    val m = baseManifest.copy(
      platformRoles = List(ManifestPlatformRole("Support")),
      users = List(
        ManifestUser(
          tenant = None,
          username = "sam",
          kind = "staff",
          platformRoles = List("support")
        )
      )
    )
    errorsOf(m) shouldBe Nil
  }

  it should "reject two platform roles whose names differ only by case" in {
    val m = baseManifest.copy(
      platformRoles = List(ManifestPlatformRole("support"), ManifestPlatformRole("Support"))
    )
    errorsOf(m) shouldBe List(
      "platform roles 'Support' and 'support': names are unique ignoring case"
    )
  }

  it should "reject the reserved platform role name in any case" in {
    val m = baseManifest.copy(platformRoles = List(ManifestPlatformRole("SuperUser")))
    errorsOf(m) shouldBe List(
      "platform role 'SuperUser': the name 'superuser' is reserved: superusers hold every permission"
    )
  }

  it should "reject a blank or padded platform role name" in {
    val m = baseManifest.copy(
      platformRoles = List(ManifestPlatformRole(" "), ManifestPlatformRole(" support"))
    )
    errorsOf(m) shouldBe List(
      "platform role ' ': a platform role needs a name",
      "platform role ' support': the name has leading or trailing spaces"
    )
  }

  it should "admit a permission no loaded module declares" in {
    val m = baseManifest.copy(
      platformRoles = List(ManifestPlatformRole("support", permissions = List("gone.module.x")))
    )
    errorsOf(m) shouldBe Nil
  }

  it should "reject invalid column policies before an import writes any role or tenant" in {
    val valid = ManifestRoleColumnPolicy("memory", "main", "docs", "secret", "mask", Some("'***'"))
    val invalid = List(
      valid.copy(transformSql = Some("CAST(secret AS INTEGER)")),
      valid.copy(column = "*"),
      valid.copy(catalog = ""),
      valid.copy(action = "unknown"),
      valid.copy(action = "deny"),
      valid.copy(transformSql = None)
    )
    invalid.foreach { policy =>
      val store    = emptyStore
      val manifest = baseManifest.copy(
        tenants = List(ManifestTenant(name = "acme")),
        roles = List(ManifestRole(tenant = "acme", name = "masked", columnPolicies = List(policy)))
      )
      ManifestImporter.validate(manifest, store).isLeft shouldBe true
      ManifestImporter.apply(manifest, store, requireEncryption = false).isLeft shouldBe true
      store.listTenants() shouldBe empty
      store.listRoles("acme") shouldBe empty
    }
  }

  it should "canonicalize a valid imported mask using the definition validator" in {
    val store  = emptyStore
    val policy = ManifestRoleColumnPolicy(
      "memory",
      "main",
      "docs",
      "secret",
      "mask",
      Some("  upper(secret)  ")
    )
    val manifest = baseManifest.copy(
      tenants = List(ManifestTenant(name = "acme")),
      roles = List(ManifestRole(tenant = "acme", name = "masked", columnPolicies = List(policy)))
    )
    ManifestImporter.apply(manifest, store, requireEncryption = false).isRight shouldBe true
    val role = store.listRoles("acme").find(_.name == "masked").get
    store.listColumnPolicies(role.id).head.transformSql shouldBe Some("upper(secret)")
  }
  // Row policies are named now: one role may hold several on a table, whatever its spelling.
  it should "accept a role holding two row policies whose scopes fold alike" in {
    val manifest = baseManifest.copy(
      tenants = List(ManifestTenant("acme")),
      roles = List(
        ManifestRole(
          "acme",
          "analyst",
          rowPolicies = List(
            ManifestRoleRowPolicy("Lake", "Sales", "Orders", "true"),
            ManifestRoleRowPolicy("lake", "sales", "orders", "region = 'EU'")
          )
        )
      )
    )
    val store = emptyStore
    ManifestImporter.validate(manifest, store) shouldBe a[Right[?, ?]]
    ManifestImporter.apply(manifest, store, requireEncryption = false) shouldBe a[Right[?, ?]]
    val role = store.listRoles("acme").find(_.name == "analyst").get
    store.listRowPolicies(role.id).map(_.name).sorted shouldBe List("analyst_all", "analyst_all_2")
  }

  it should "reject a role holding two column policies whose scopes fold alike" in {
    val manifest = baseManifest.copy(
      tenants = List(ManifestTenant("acme")),
      roles = List(
        ManifestRole(
          "acme",
          "analyst",
          columnPolicies = List(
            ManifestRoleColumnPolicy("*", "main", "users", "Email", "deny"),
            ManifestRoleColumnPolicy("*", "MAIN", "users", "email", "mask", Some("'***'"))
          )
        )
      )
    )
    val errs = ManifestImporter.validate(manifest, emptyStore).left.toOption.get
    errs.exists(e => e.contains("column policies") && e.contains("*.main.users.email")) shouldBe
      true
  }

  it should "accept policies whose names differ by a non-ASCII letter's case or by role" in {
    val manifest = baseManifest.copy(
      tenants = List(ManifestTenant("acme")),
      roles = List(
        ManifestRole(
          "acme",
          "analyst",
          rowPolicies = List(
            ManifestRoleRowPolicy("*", "main", "Clés", "true"),
            ManifestRoleRowPolicy("*", "main", "ClÉs", "true")
          ),
          columnPolicies = List(
            ManifestRoleColumnPolicy("*", "main", "users", "email", "deny"),
            ManifestRoleColumnPolicy("*", "main", "users", "phone", "deny")
          )
        ),
        ManifestRole(
          "acme",
          "auditor",
          rowPolicies = List(ManifestRoleRowPolicy("*", "MAIN", "CLéS", "true"))
        )
      )
    )
    ManifestImporter.validate(manifest, emptyStore) shouldBe Right(())
  }

  it should "reject unsupported row policies before manifest writes begin" in
    List("owner = ${typo}", "getvariable('owner') = owner", "row_number() OVER () = 1").foreach {
      predicate =>
        val manifest = baseManifest.copy(
          tenants = List(ManifestTenant("acme")),
          roles = List(
            ManifestRole(
              "acme",
              "analyst",
              rowPolicies = List(ManifestRoleRowPolicy("*", "main", "docs", predicate))
            )
          )
        )
        val store = emptyStore
        ManifestImporter
          .validate(manifest, store)
          .left
          .toOption
          .get
          .exists(_.contains("invalid row policy")) shouldBe true
        store.listTenants() shouldBe Nil
    }
