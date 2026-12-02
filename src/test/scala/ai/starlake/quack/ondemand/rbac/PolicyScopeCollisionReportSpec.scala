package ai.starlake.quack.ondemand.rbac

import ai.starlake.quack.model.Tenant
import ai.starlake.quack.ondemand.state.{InMemoryControlPlaneStore, RbacRole, RoleColumnPolicy}
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.nio.file.{Files, Paths}

/** A role holding stored policies whose names DuckDB reads as one object (ASCII letters folded,
  * nothing else) has every one of them applied, its column policies with a deny winning: each such
  * role is reported at boot, naming tenant, role and policy ids, never a predicate or a mask. Row
  * policies are never reported: several named ones are legal.
  */
class PolicyScopeCollisionReportSpec extends AnyFlatSpec with Matchers:

  private val analyst = RbacRole("r-1", "acme", "analyst")
  private val auditor = RbacRole("r-2", "globex", "auditor")

  "lines" should "name the tenant, the role and the ids of each set of colliding policies" in {
    val lines = PolicyScopeCollisionReport.lines(
      List(analyst, auditor),
      List(
        RoleColumnPolicy("c-1", "r-2", "*", "main", "users", "Email", "mask", Some("'TOPSECRET'")),
        RoleColumnPolicy("c-2", "r-2", "*", "MAIN", "users", "email", "deny", None),
        RoleColumnPolicy("c-3", "r-2", "*", "main", "users", "phone", "deny", None)
      )
    )
    lines.size shouldBe 1
    lines.foreach(_ should startWith("WARN: tenant '"))
    val col = lines.find(_.contains("column policies")).get
    col should include("tenant 'globex' role 'auditor'")
    col should include("c-1")
    col should include("c-2")
    col should not include "c-3"
    val all = lines.mkString("\n")
    all should not include "TOPSECRET"
  }

  "linesOf" should "read every tenant's roles from the store" in {
    val store = new InMemoryControlPlaneStore()
    store.upsertTenant(Tenant("acme"))
    store.upsertRole(analyst)
    store.insertColumnPolicy(RoleColumnPolicy("c-1", "r-1", "*", "main", "t", "C", "deny", None))
    store.insertColumnPolicy(RoleColumnPolicy("c-2", "r-1", "*", "main", "t", "c", "deny", None))
    PolicyScopeCollisionReport.linesOf(store).size shouldBe 1
  }

  it should "run at every boot" in {
    val main = new String(
      Files.readAllBytes(Paths.get("src/main/scala/ai/starlake/quack/Main.scala")),
      java.nio.charset.StandardCharsets.UTF_8
    )
    main should include("PolicyScopeCollisionReport.report(store)")
  }
