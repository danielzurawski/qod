package ai.starlake.quack.ondemand.manifest

import ai.starlake.quack.edge.rls.RowPolicyDefinition
import ai.starlake.quack.ondemand.state.{InMemoryControlPlaneStore, RoleRowPolicy, RowPolicyCommand}
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.time.Instant

/** A row policy whose catalog, schema or table is blank after trim matches no table, so the table
  * it was meant to filter would be read unfiltered. Both imports refuse it in validation, before
  * any row is written, so the policies already stored stay in force; a valid import stores the
  * canonical predicate, as the interactive create does.
  */
class ManifestRowPolicyScopeSpec extends AnyFlatSpec with Matchers:

  private val Acme = "acme"

  private def manifest(policies: List[ManifestRoleRowPolicy]) = ConfigManifest(
    apiVersion = ConfigManifest.ApiVersion,
    kind = ConfigManifest.Kind,
    exportedAt = Instant.EPOCH,
    exportedFrom = ExportedFrom("0.2.0", "test"),
    tenants = List(ManifestTenant(name = Acme)),
    roles = List(ManifestRole(tenant = Acme, name = "analyst", rowPolicies = policies))
  )

  private val good = ManifestRoleRowPolicy("*", "main", "docs", "owner = ${user}")

  private val blankScopes = List(
    good.copy(schema = "   "),
    good.copy(table = " \t "),
    good.copy(catalog = "  ")
  )

  private def rowPolicies(store: InMemoryControlPlaneStore): List[RoleRowPolicy] =
    store.listRoles(Acme).filter(_.name == "analyst").flatMap(r => store.listRowPolicies(r.id))

  private def seeded(): (InMemoryControlPlaneStore, List[RoleRowPolicy]) =
    val store = new InMemoryControlPlaneStore()
    ManifestImporter.apply(manifest(List(good)), store, requireEncryption = false) shouldBe Right(
      ()
    )
    val before = rowPolicies(store)
    before.map(_.schemaName) shouldBe List("main")
    (store, before)

  "A full manifest import" should "refuse a row policy with a blank scope and keep the prior ones" in
    blankScopes.foreach { bad =>
      val (store, before) = seeded()
      val result          = ManifestImporter.apply(
        manifest(List(good.copy(table = "other"), bad)),
        store,
        requireEncryption = false
      )
      result.isLeft shouldBe true
      result.left.toOption.get.exists(_.contains("must not be blank")) shouldBe true
      rowPolicies(store) shouldBe before
    }

  it should "refuse a blank scope in validation alone" in
    blankScopes.foreach { bad =>
      ManifestImporter
        .validate(manifest(List(bad)), new InMemoryControlPlaneStore())
        .isLeft shouldBe true
    }

  it should "store the canonical predicate" in {
    val store = new InMemoryControlPlaneStore()
    ManifestImporter.apply(
      manifest(List(good.copy(predicateSql = "   owner = ${user}   "))),
      store,
      requireEncryption = false
    ) shouldBe Right(())
    rowPolicies(store).map(_.predicateSql) shouldBe List("owner = ${user}")
  }

  "An RBAC-only import" should "refuse a row policy with a blank scope and keep the prior ones" in
    blankScopes.foreach { bad =>
      val (store, before) = seeded()
      val bundle          = RbacManifest(roles =
        List(ManifestRole(tenant = Acme, name = "analyst", rowPolicies = List(bad)))
      )
      val result = ManifestImporter.applyRbac(bundle, Acme, store)
      result.isLeft shouldBe true
      result.left.toOption.get.exists(_.contains("must not be blank")) shouldBe true
      rowPolicies(store) shouldBe before
    }

  "Named row policies" should "import names and commands, and export them" in {
    val store = new InMemoryControlPlaneStore()
    ManifestImporter.apply(
      manifest(List(good.copy(name = Some("docs_owner"), command = "select"))),
      store,
      requireEncryption = false
    ) shouldBe Right(())
    rowPolicies(store).map(p => (p.name, p.command)) shouldBe
      List(("docs_owner", RowPolicyCommand.Select))
    val exported = ManifestExporter.build(store, Instant.EPOCH, "0.0.0", "test").toOption.get
    exported.roles
      .filter(_.name == "analyst")
      .flatMap(_.rowPolicies.map(p => (p.name, p.command))) shouldBe
      List((Some("docs_owner"), "SELECT"))
  }

  it should "name an entry without a name <role>_<command>, numbered on a clash" in {
    val store = new InMemoryControlPlaneStore()
    ManifestImporter.apply(
      manifest(List(good, good.copy(predicateSql = "false"))),
      store,
      requireEncryption = false
    ) shouldBe Right(())
    rowPolicies(store).map(_.name).sorted shouldBe List("analyst_all", "analyst_all_2")
  }

  it should "refuse an unknown command, a write command, WITH CHECK and a duplicate name" in {
    def errors(ps: List[ManifestRoleRowPolicy]) =
      ManifestImporter
        .apply(manifest(ps), new InMemoryControlPlaneStore(), requireEncryption = false)
        .left
        .toOption
        .get
    errors(List(good.copy(command = "UPSERT")))
      .exists(_.contains("unknown command UPSERT")) shouldBe true
    errors(List(good.copy(command = "INSERT", withCheckSql = Some("true"))))
      .exists(_.contains(RowPolicyDefinition.GovernedWritesRefusal)) shouldBe true
    errors(List(good.copy(name = Some("x")), good.copy(table = "DOCS", name = Some("X"))))
      .exists(_.contains("two row policies named")) shouldBe true
  }

  it should "refuse an invalid explicit name" in {
    val errs = ManifestImporter
      .validate(manifest(List(good.copy(name = Some("a\u0001b")))), new InMemoryControlPlaneStore())
      .left
      .toOption
      .get
    errs.exists(e => e.contains("role 'analyst': row policy on *.main.docs:")) shouldBe true
  }

  it should "refuse one name on one table in two roles of a tenant" in {
    val m = manifest(List(good.copy(name = Some("x")))).copy(roles =
      List(
        ManifestRole(tenant = Acme, name = "a", rowPolicies = List(good.copy(name = Some("x")))),
        ManifestRole(tenant = Acme, name = "b", rowPolicies = List(good.copy(name = Some("X"))))
      )
    )
    ManifestImporter
      .validate(m, new InMemoryControlPlaneStore())
      .left
      .toOption
      .get
      .exists(_.contains("two row policies named")) shouldBe true
  }

  private def storedWithOther(): InMemoryControlPlaneStore =
    val store = new InMemoryControlPlaneStore()
    val other = ManifestRole(
      tenant = Acme,
      name = "other",
      rowPolicies = List(good.copy(name = Some("analyst_all")))
    )
    ManifestImporter.apply(
      manifest(Nil).copy(roles = List(other)),
      store,
      requireEncryption = false
    ) shouldBe Right(())
    store

  "Rule 5" should "refuse, in a full import, a name an unlisted role holds" in {
    val store = storedWithOther()
    val errs  = ManifestImporter
      .validate(manifest(List(good.copy(name = Some("ANALYST_ALL")))), store)
      .left
      .toOption
      .get
    errs.exists(e => e.contains("is held by role 'other'")) shouldBe true
  }

  it should "skip a stored name of an unlisted role and another role's explicit name when generating" in {
    val store = storedWithOther()
    val m     = manifest(List(good)).copy(roles =
      List(
        ManifestRole(tenant = Acme, name = "analyst", rowPolicies = List(good)),
        ManifestRole(
          tenant = Acme,
          name = "peer",
          rowPolicies = List(good.copy(name = Some("analyst_all_2")))
        )
      )
    )
    ManifestImporter.apply(m, store, requireEncryption = false) shouldBe Right(())
    rowPolicies(store).map(_.name) shouldBe List("analyst_all_3")
  }

  it should "let an RBAC-only bundle rename the role holding a named policy" in {
    val store  = storedWithOther()
    val bundle = RbacManifest(roles =
      List(
        ManifestRole(
          tenant = Acme,
          name = "renamed",
          rowPolicies = List(good.copy(name = Some("analyst_all")))
        )
      )
    )
    ManifestImporter.applyRbac(bundle, Acme, store) shouldBe Right(())
    val role = store.listRoles(Acme).find(_.name == "renamed").get
    store.listRowPolicies(role.id).map(_.name) shouldBe List("analyst_all")
    store.listRoles(Acme).exists(_.name == "other") shouldBe false
  }
