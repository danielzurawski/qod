package ai.starlake.quack.edge.rls

import ai.starlake.quack.ondemand.state.RowPolicyCommand
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

class RowPolicyDefinitionSpec extends AnyFlatSpec with Matchers:
  import RowPolicyCommand.*

  private def v(cmd: RowPolicyCommand, using: Option[String], check: Option[String] = None) =
    RowPolicyDefinition.validate("sales", "public", "orders", cmd, using, check)

  "validate" should "accept FOR ALL and FOR SELECT with USING" in {
    v(All, Some("region = 'EMEA'")).isRight shouldBe true
    v(Select, Some("region = 'EMEA'")).isRight shouldBe true
  }

  it should "refuse every write command and any WITH CHECK until governed writes ship" in {
    v(Insert, None, Some("region = 'EMEA'")) shouldBe Left(
      RowPolicyDefinition.GovernedWritesRefusal
    )
    v(Update, Some("true")) shouldBe Left(RowPolicyDefinition.GovernedWritesRefusal)
    v(Delete, Some("true")) shouldBe Left(RowPolicyDefinition.GovernedWritesRefusal)
    v(All, Some("true"), Some("true")) shouldBe Left(RowPolicyDefinition.GovernedWritesRefusal)
    RowPolicyDefinition.GovernedWritesRefusal shouldBe
      "FOR INSERT, FOR UPDATE, FOR DELETE and WITH CHECK need governed writes, which this release does not have"
  }

  it should "refuse a policy with no USING" in {
    v(Select, None) shouldBe Left("FOR SELECT needs USING (...)")
    v(All, Some("   ")) shouldBe Left("FOR ALL needs USING (...)")
  }

  it should "keep the blank-scope and predicate rules" in {
    RowPolicyDefinition
      .validate(" ", "public", "orders", All, Some("true"), None)
      .left
      .toOption
      .get should
      startWith("catalogName must not be blank")
    v(All, Some("region IN (SELECT 1)")).left.toOption.get should startWith("invalid predicateSql:")
  }
