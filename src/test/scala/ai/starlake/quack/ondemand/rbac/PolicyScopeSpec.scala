package ai.starlake.quack.ondemand.rbac

import ai.starlake.quack.ondemand.state.{RoleRowPolicy, RowPolicyCommand}
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

class PolicyScopeSpec extends AnyFlatSpec with Matchers:

  private def rp(id: String, table: String, name: String, role: String = "r-1") =
    RoleRowPolicy(id, role, "sales", "public", table, "true", RowPolicyCommand.All, name)

  "RowPolicyCommand.parse" should "read the five commands in any case and nothing else" in {
    RowPolicyCommand.parse("select") shouldBe Some(RowPolicyCommand.Select)
    RowPolicyCommand.parse(" ALL ") shouldBe Some(RowPolicyCommand.All)
    RowPolicyCommand.parse("UPSERT") shouldBe None
    RowPolicyCommand.values.map(_.sql).toList shouldBe
      List("ALL", "SELECT", "INSERT", "UPDATE", "DELETE")
  }

  "PolicyScope.of a row policy" should "be the folded table and the folded name, not the role" in {
    PolicyScope.of(rp("a", "Orders", "EMEA_Rows")) shouldBe PolicyScope.of(
      rp("b", "orders", "emea_rows", "r-2")
    )
    PolicyScope.of(rp("a", "orders", "emea_rows")) should not be PolicyScope.of(
      rp("b", "orders", "apac_rows")
    )
    PolicyScope.of(rp("a", "orders", "clés")) should not be PolicyScope.of(
      rp("b", "orders", "clÉs")
    )
  }

  "PolicyScope.namedRow" should "find a policy by folded table and name" in {
    val ps = List(rp("a", "orders", "emea_rows"), rp("b", "orders", "apac_rows"))
    PolicyScope.namedRow(ps, "SALES", "public", "ORDERS", "Apac_Rows").map(_.id) shouldBe Some("b")
    PolicyScope.namedRow(ps, "sales", "public", "lineitem", "apac_rows") shouldBe None
  }
