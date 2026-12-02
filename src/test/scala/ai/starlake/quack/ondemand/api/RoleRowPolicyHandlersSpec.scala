package ai.starlake.quack.ondemand.api

import ai.starlake.quack.edge.adapter.NodeLoadTracker
import ai.starlake.quack.model.Tenant
import ai.starlake.quack.ondemand.PoolSupervisor
import ai.starlake.quack.ondemand.auth.SessionScope
import ai.starlake.quack.ondemand.runtime.testkit.StubQuackBackend
import ai.starlake.quack.ondemand.state.InMemoryControlPlaneStore
import ai.starlake.quack.ondemand.telemetry.{AuditActions, AuditRecorder}
import ai.starlake.quack.ondemand.telemetry.testkit.RecordingTelemetryStore
import cats.effect.unsafe.implicits.global
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import sttp.model.StatusCode

/** A row policy is named, as PostgreSQL's `CREATE POLICY`: its name is unique per tenant and table,
  * whatever the role, the table's names and the name compared as DuckDB binds names (ASCII letters
  * folded only), so a create naming a table one of the tenant's policies already covers under the
  * same name is refused.
  */
class RoleRowPolicyHandlersSpec extends AnyFlatSpec with Matchers:

  private def freshSetup(): (RoleRowPolicyHandlers, PoolSupervisor, String) =
    val store = new InMemoryControlPlaneStore()
    val sup   = new PoolSupervisor(new StubQuackBackend(), new NodeLoadTracker, store)
    sup.createTenant(Tenant("acme")).unsafeRunSync()
    val roleId = sup.createRole("acme", "analyst").unsafeRunSync().toOption.get.id
    (new RoleRowPolicyHandlers(sup), sup, roleId)

  private val superuserScope: SessionScope.Resolver = _ => SessionScope.Superuser

  private def req(
      roleId: String,
      catalog: String,
      schema: String,
      table: String,
      pred: String,
      name: String = "p"
  ) =
    CreateRowPolicyRequest(
      roleId = roleId,
      name = name,
      catalogName = catalog,
      schemaName = schema,
      tableName = table,
      predicateSql = pred
    )

  "create" should "409 policy_exists for a name a stored policy holds on a table named in another case" in {
    val (h, sup, roleId) = freshSetup()
    val Right(first)     =
      h.create(req(roleId, "Lake", "Sales", "Orders", "true"), None)(superuserScope)
        .unsafeRunSync(): @unchecked
    val result =
      h.create(req(roleId, "lake", "sales", "orders", "region = 'EU'"), None)(superuserScope)
        .unsafeRunSync()
    val Left((code, err)) = result: @unchecked
    code shouldBe StatusCode.Conflict
    err.error shouldBe "policy_exists"
    err.message should include(first.id)
    sup.listRowPoliciesByRole(roleId).unsafeRunSync().map(_.id) shouldBe List(first.id)
  }

  it should "keep the wildcard literal and a non-ASCII letter of another case apart" in {
    val (h, sup, roleId) = freshSetup()
    List(
      req(roleId, "*", "sales", "orders", "true"),
      req(roleId, "lake", "sales", "orders", "true"),
      req(roleId, "lake", "sales", "Ordrés", "true"),
      req(roleId, "lake", "sales", "OrdrÉs", "true")
    ).foreach(r => h.create(r, None)(superuserScope).unsafeRunSync() shouldBe a[Right[?, ?]])
    sup.listRowPoliciesByRole(roleId).unsafeRunSync() should have size 4
  }

  it should "let another role hold a policy of another name on the same table" in {
    val (h, sup, roleId) = freshSetup()
    val other            = sup.createRole("acme", "auditor").unsafeRunSync().toOption.get.id
    h.create(req(roleId, "*", "s", "t", "true"), None)(superuserScope).unsafeRunSync() shouldBe
      a[Right[?, ?]]
    h.create(req(other, "*", "S", "T", "true", "q"), None)(superuserScope).unsafeRunSync() shouldBe
      a[Right[?, ?]]
  }

  "a named policy" should "store and list its name and command" in {
    val (h, _, roleId) = freshSetup()
    val created        = h
      .create(
        req(roleId, "sales", "public", "orders", "region = 'EMEA'", "emea_rows")
          .copy(command = "select"),
        None
      )(
        superuserScope
      )
      .unsafeRunSync()
    created.map(d => (d.name, d.command)) shouldBe Right(("emea_rows", "SELECT"))
    h.list(roleId, None)(superuserScope).unsafeRunSync().map(_.policies.map(_.name)) shouldBe
      Right(List("emea_rows"))
  }

  it should "refuse an unknown command, a write command, WITH CHECK and a blank name with 400 invalid_policy" in {
    val (h, _, roleId)                  = freshSetup()
    def code(r: CreateRowPolicyRequest) =
      h.create(r, None)(superuserScope).unsafeRunSync().left.map(e => (e._1, e._2.error))
    val base = req(roleId, "sales", "public", "orders", "true", "p")
    code(base.copy(command = "UPSERT")) shouldBe Left((StatusCode.BadRequest, "invalid_policy"))
    code(base.copy(command = "INSERT")) shouldBe Left((StatusCode.BadRequest, "invalid_policy"))
    code(base.copy(withCheckSql = Some("true"))) shouldBe Left(
      (StatusCode.BadRequest, "invalid_policy")
    )
    code(base.copy(name = " ")) shouldBe Left((StatusCode.BadRequest, "invalid_policy"))
  }

  it should "let two named policies of one role share a table, and refuse a taken name" in {
    val (h, _, roleId) = freshSetup()
    h.create(req(roleId, "sales", "public", "orders", "true", "a"), None)(superuserScope)
      .unsafeRunSync()
      .isRight shouldBe true
    h.create(req(roleId, "sales", "public", "orders", "false", "b"), None)(superuserScope)
      .unsafeRunSync()
      .isRight shouldBe true
    h.create(req(roleId, "SALES", "public", "orders", "true", "A"), None)(superuserScope)
      .unsafeRunSync()
      .left
      .map(e => (e._1, e._2.error)) shouldBe Left((StatusCode.Conflict, "policy_exists"))
  }

  "update" should "rename, move to another role of the tenant and change USING" in {
    val (h, sup, roleId) = freshSetup()
    val other            = sup.createRole("acme", "manager").unsafeRunSync().toOption.get.id
    val Right(p)         = h
      .create(req(roleId, "sales", "public", "orders", "true", "a"), None)(superuserScope)
      .unsafeRunSync(): @unchecked
    h.update(
      UpdateRowPolicyRequest(
        p.id,
        predicateSql = Some("x = 1"),
        name = Some("b"),
        roleId = Some(other)
      ),
      None
    )(superuserScope)
      .unsafeRunSync() shouldBe Right(())
    sup.listRowPoliciesByRole(other).unsafeRunSync().map(r => (r.name, r.predicateSql)) shouldBe
      List(("b", "x = 1"))
    h.update(UpdateRowPolicyRequest(p.id), None)(superuserScope)
      .unsafeRunSync()
      .left
      .map(_._1) shouldBe
      Left(StatusCode.BadRequest)
  }

  it should "409 policy_exists for a rename into a name another policy holds on the table" in {
    val (h, sup, roleId) = freshSetup()
    val other            = sup.createRole("acme", "manager").unsafeRunSync().toOption.get.id
    h.create(req(roleId, "sales", "public", "orders", "true", "a"), None)(superuserScope)
      .unsafeRunSync()
      .isRight shouldBe true
    val Right(b) = h
      .create(req(other, "sales", "public", "orders", "false", "b"), None)(superuserScope)
      .unsafeRunSync(): @unchecked
    h.update(UpdateRowPolicyRequest(b.id, name = Some("A")), None)(superuserScope)
      .unsafeRunSync()
      .left
      .map(e => (e._1, e._2.error)) shouldBe Left((StatusCode.Conflict, "policy_exists"))
    sup.listRowPoliciesByRole(other).unsafeRunSync().map(_.name) shouldBe List("b")
  }

  it should "refuse a role of another tenant" in {
    val (h, sup, roleId) = freshSetup()
    sup.createTenant(ai.starlake.quack.model.Tenant("globex")).unsafeRunSync()
    val foreign  = sup.createRole("globex", "analyst").unsafeRunSync().toOption.get.id
    val Right(p) = h
      .create(req(roleId, "sales", "public", "orders", "true", "a"), None)(superuserScope)
      .unsafeRunSync(): @unchecked
    h.update(UpdateRowPolicyRequest(p.id, roleId = Some(foreign)), None)(superuserScope)
      .unsafeRunSync()
      .left
      .map(_._1) shouldBe Left(StatusCode.BadRequest)
  }

  it should "answer a tenant admin 403 tenant_forbidden for a role of a tenant it does not manage" in {
    val (h, sup, roleId) = freshSetup()
    sup.createTenant(ai.starlake.quack.model.Tenant("globex")).unsafeRunSync()
    val foreign  = sup.createRole("globex", "analyst").unsafeRunSync().toOption.get.id
    val Right(p) = h
      .create(req(roleId, "sales", "public", "orders", "true", "a"), None)(superuserScope)
      .unsafeRunSync(): @unchecked
    val acmeAdmin =
      (_: Option[String]) => SessionScope(superuser = false, manageableTenants = Set("acme"))
    h.update(UpdateRowPolicyRequest(p.id, roleId = Some(foreign)), None)(acmeAdmin)
      .unsafeRunSync()
      .left
      .map(e => (e._1, e._2.error)) shouldBe Left((StatusCode.Forbidden, "tenant_forbidden"))
    sup.listRowPoliciesByRole(roleId).unsafeRunSync().map(_.id) shouldBe List(p.id)
  }

  it should "audit the policy's id and name, and the role and name it moved from and to" in {
    val store = new InMemoryControlPlaneStore()
    val sup   = new PoolSupervisor(new StubQuackBackend(), new NodeLoadTracker, store)
    sup.createTenant(Tenant("acme")).unsafeRunSync()
    val analyst   = sup.createRole("acme", "analyst").unsafeRunSync().toOption.get.id
    val manager   = sup.createRole("acme", "manager").unsafeRunSync().toOption.get.id
    val telemetry = new RecordingTelemetryStore
    val h         = new RoleRowPolicyHandlers(sup, new AuditRecorder(telemetry, _ => None))
    val Right(p)  = h
      .create(req(analyst, "sales", "public", "orders", "true", "a"), None)(superuserScope)
      .unsafeRunSync(): @unchecked
    def lastSet() = telemetry.events.filter(_.action == AuditActions.RoleRowPolicySet).last
    h.update(UpdateRowPolicyRequest(p.id, name = Some("b"), roleId = Some(manager)), None)(
      superuserScope
    ).unsafeRunSync() shouldBe Right(())
    lastSet().target shouldBe Some(p.id)
    lastSet().detail shouldBe Map(
      "table"   -> "orders",
      "id"      -> p.id,
      "name"    -> "b",
      "oldRole" -> "analyst",
      "newRole" -> "manager",
      "oldName" -> "a",
      "newName" -> "b"
    )
    h.update(UpdateRowPolicyRequest(p.id, predicateSql = Some("x = 1")), None)(superuserScope)
      .unsafeRunSync() shouldBe Right(())
    lastSet().detail shouldBe Map("table" -> "orders", "id" -> p.id, "name" -> "b")
  }
