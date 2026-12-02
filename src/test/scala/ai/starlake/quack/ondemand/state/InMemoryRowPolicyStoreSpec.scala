package ai.starlake.quack.ondemand.state

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

class InMemoryRowPolicyStoreSpec extends AnyFlatSpec with Matchers:

  private def policy(id: String, roleId: String) = RoleRowPolicy(
    id,
    roleId,
    catalogName = "*",
    schemaName = "tpch1",
    tableName = "orders",
    predicateSql = "region = ${tenant}"
  )

  "InMemoryControlPlaneStore" should "insert, list by role, get, delete row policies" in {
    val s = new InMemoryControlPlaneStore()
    s.insertRowPolicy(policy("rp-1", "r-1"))
    s.insertRowPolicy(policy("rp-2", "r-2").copy(tableName = "lineitem"))
    s.listRowPolicies("r-1").map(_.id) shouldBe List("rp-1")
    s.getRowPolicy("rp-1").map(_.tableName) shouldBe Some("orders")
    s.deleteRowPolicy("rp-1") shouldBe true
    s.listRowPolicies("r-1") shouldBe Nil
  }

  it should "include row policies in snapshot()" in {
    val s = new InMemoryControlPlaneStore()
    s.insertRowPolicy(policy("rp-9", "r-9"))
    s.snapshot().rowPolicies.map(_.id) shouldBe List("rp-9")
  }

  it should "compose alters of one policy, each writing only the field it changes" in {
    val s = new InMemoryControlPlaneStore()
    s.upsertRole(RbacRole("r-1", "acme", "rep"))
    s.upsertRole(RbacRole("r-2", "acme", "mgr"))
    s.insertRowPolicyIfNameFree(policy("rp-1", "r-1").copy(name = "emea"), "acme")
    s.insertRowPolicyIfNameFree(policy("rp-2", "r-1").copy(name = "apac"), "acme")
    s.alterRowPolicyIfNameFree("rp-1", "acme", Some("europe"), None, None).isRight shouldBe true
    s.alterRowPolicyIfNameFree("rp-1", "acme", None, None, Some("x = 1")).isRight shouldBe true
    s.alterRowPolicyIfNameFree("rp-1", "acme", None, Some("r-2"), None) shouldBe
      Right(
        Some(
          RowPolicyAltered(
            policy("rp-1", "r-1").copy(name = "europe", predicateSql = "x = 1"),
            policy("rp-1", "r-2").copy(name = "europe", predicateSql = "x = 1")
          )
        )
      )
    s.getRowPolicy("rp-1").map(p => (p.roleId, p.name, p.predicateSql)) shouldBe
      Some(("r-2", "europe", "x = 1"))
    s.alterRowPolicyIfNameFree("rp-1", "acme", Some("APAC"), None, None).left.map(_.id) shouldBe
      Left("rp-2")
    s.getRowPolicy("rp-1").map(_.name) shouldBe Some("europe")
    s.alterRowPolicyIfNameFree("rp-9", "acme", Some("x"), None, None) shouldBe Right(None)
  }
