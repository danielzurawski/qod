package ai.starlake.quack.security

import ai.starlake.quack.ondemand.state.{
  RbacGroup,
  RbacRole,
  RoleColumnPolicy,
  RolePermission,
  RoleRowPolicy
}
import ai.starlake.quack.security.SecurityFixtures.GlobexTenantId
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.net.http.HttpResponse

/** The tenant that owns a role, a group, a role permission or a policy is read from the control
  * plane, never from the replica's RBAC cache. A row the store holds but the cache does not (a
  * `restore()` in progress, a peer's NOTIFY not yet arrived) used to resolve to "not found", and
  * the scope gate admits a missing id so that the handler can answer 404: a tenant-A admin then
  * reached the mutation, which acts on the persisted id. Here every tenant-B row is written to the
  * store after the supervisor loaded its caches, so the cache never holds it.
  */
class RbacOwnerLookupSpec extends AnyFlatSpec with Matchers with SecurityHttpHelpers:

  private val RoleId   = "r-globexlate"
  private val PermId   = "rp-globexlate"
  private val GroupId  = "g-globexlate"
  private val ColPolId = "cp-globexlate"
  private val RowPolId = "rp-rowglobexlate"

  /** Boots with tenant B known to the supervisor but with none of its RBAC rows in the cache. */
  private def boot(): (ManagerServerHarness.Harness, SecurityFixtures.Fixture) =
    val fix = SecurityFixtures.freshStore()
    SecurityFixtures.addTenantB(fix)
    val h = ManagerServerHarness.boot(fix.store)
    val s = fix.store
    s.upsertRole(RbacRole(RoleId, GlobexTenantId, "late", None))
    s.insertRolePermission(RolePermission(PermId, RoleId, "*", "*", "*", "ALL"))
    s.upsertGroup(RbacGroup(GroupId, GlobexTenantId, "lateops", None))
    s.insertColumnPolicy(
      RoleColumnPolicy(ColPolId, RoleId, "*", "*", "orders", "card", "deny", None)
    )
    s.insertRowPolicy(RoleRowPolicy(RowPolId, RoleId, "*", "*", "orders", "region = 'eu'"))
    h.supervisor.rbacResolver.role(RoleId) shouldBe None
    h.supervisor.rbacResolver.group(GroupId) shouldBe None
    (h, fix)

  private def aliceToken(h: ManagerServerHarness.Harness): String =
    h.mintToken(
      SecurityFixtures.AliceUsername,
      SecurityFixtures.AlicePassword,
      Some(SecurityFixtures.TenantId)
    )

  private def expectForbidden(resp: HttpResponse[String], context: String): Unit =
    withClue(s"$context body: ${resp.body()}") {
      resp.statusCode() shouldBe 403
      errorCode(resp.body()) shouldBe Some("tenant_forbidden")
    }

  private def refused(path: String, body: String)(
      check: SecurityFixtures.Fixture => Unit
  ): Unit =
    val (h, fix) = boot()
    try
      val resp = post(h.httpClient, s"${h.baseUrl}/api/$path", body, apiKey = Some(aliceToken(h)))
      expectForbidden(resp, s"tenant-A admin -> /api/$path on an uncached tenant-B row")
      check(fix)
    finally h.shutdown()

  "an uncached tenant-B role" should "refuse a tenant-A admin's delete" in
    refused("role/delete", s"""{"id":"$RoleId"}""")(_.store.getRole(RoleId) shouldBe defined)

  it should "refuse a tenant-A admin's permission grant" in
    refused("role/permission/grant", s"""{"roleId":"$RoleId","verb":"ALL"}""")(
      _.store.listRolePermissions(RoleId).map(_.id) shouldBe List(PermId)
    )

  it should "refuse a tenant-A admin's column policy create" in
    refused(
      "role/column-policy/create",
      s"""{"roleId":"$RoleId","tableName":"orders","columnName":"other","action":"deny"}"""
    )(_.store.listColumnPolicies(RoleId).map(_.id) shouldBe List(ColPolId))

  it should "refuse a tenant-A admin's row policy create" in
    refused(
      "role/row-policy/create",
      s"""{"roleId":"$RoleId","name":"p","tableName":"orders","predicateSql":"1 = 1"}"""
    )(_.store.listRowPolicies(RoleId).map(_.id) shouldBe List(RowPolId))

  "an uncached tenant-B role permission" should "refuse a tenant-A admin's revoke" in
    refused("role/permission/revoke", s"""{"id":"$PermId"}""")(
      _.store.getRolePermission(PermId) shouldBe defined
    )

  "an uncached tenant-B group" should "refuse a tenant-A admin's delete" in
    refused("group/delete", s"""{"id":"$GroupId"}""")(_.store.getGroup(GroupId) shouldBe defined)

  it should "refuse a tenant-A admin's group-role edge" in
    refused("membership/group-role/add", s"""{"groupId":"$GroupId","roleId":"$RoleId"}""")(
      _.store.listRolesForGroup(GroupId) shouldBe Nil
    )

  "an uncached tenant-B column policy" should "refuse a tenant-A admin's update" in
    refused(
      "role/column-policy/update",
      s"""{"id":"$ColPolId","action":"mask","transformSql":"'x'"}"""
    )(
      _.store.getColumnPolicy(ColPolId).map(_.action) shouldBe Some("deny")
    )

  it should "refuse a tenant-A admin's delete" in
    refused("role/column-policy/delete", s"""{"id":"$ColPolId"}""")(
      _.store.getColumnPolicy(ColPolId) shouldBe defined
    )

  "an uncached tenant-B row policy" should "refuse a tenant-A admin's update" in
    refused("role/row-policy/update", s"""{"id":"$RowPolId","predicateSql":"1 = 1"}""")(
      _.store.getRowPolicy(RowPolId).map(_.predicateSql) shouldBe Some("region = 'eu'")
    )

  it should "refuse a tenant-A admin's delete" in
    refused("role/row-policy/delete", s"""{"id":"$RowPolId"}""")(
      _.store.getRowPolicy(RowPolId) shouldBe defined
    )

  "a missing id" should "still answer 404 to a tenant-A admin" in {
    val (h, _) = boot()
    try
      val token = aliceToken(h)
      List(
        "role/delete"               -> """{"id":"r-nosuch"}""",
        "group/delete"              -> """{"id":"g-nosuch"}""",
        "role/row-policy/delete"    -> """{"id":"rp-nosuch"}""",
        "role/column-policy/delete" -> """{"id":"cp-nosuch"}""",
        "role/permission/revoke"    -> """{"id":"rp-nosuchperm"}"""
      ).foreach { case (path, body) =>
        val resp = post(h.httpClient, s"${h.baseUrl}/api/$path", body, apiKey = Some(token))
        withClue(s"/api/$path body: ${resp.body()}")(resp.statusCode() shouldBe 404)
      }
    finally h.shutdown()
  }

  "a superuser" should "act on an uncached role and group" in {
    val (h, fix) = boot()
    try
      val token = h.mintToken(SecurityFixtures.RootUsername, SecurityFixtures.RootPassword)
      val edge  = post(
        h.httpClient,
        s"${h.baseUrl}/api/membership/group-role/add",
        s"""{"groupId":"$GroupId","roleId":"$RoleId"}""",
        apiKey = Some(token)
      )
      withClue(s"group-role add body: ${edge.body()}")(edge.statusCode() shouldBe 200)
      fix.store.listRolesForGroup(GroupId) shouldBe List(RoleId)
      val del =
        post(h.httpClient, s"${h.baseUrl}/api/role/delete", s"""{"id":"$RoleId"}""", Some(token))
      withClue(s"role delete body: ${del.body()}")(del.statusCode() shouldBe 200)
      fix.store.getRole(RoleId) shouldBe None
    finally h.shutdown()
  }
