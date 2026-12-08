package ai.starlake.quack.ondemand.state

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

class RowPolicyNameSpec extends AnyFlatSpec with Matchers:

  "validate" should "accept a name and refuse blank, long and control-character names" in {
    RowPolicyName.validate("emea_rows") shouldBe Right("emea_rows")
    RowPolicyName.validate("  ") shouldBe Left("a row policy needs a name")
    RowPolicyName.validate("x" * 129) shouldBe Left("a row policy name is at most 128 characters")
    RowPolicyName.validate("a\nb") shouldBe Left("a row policy name holds no control character")
  }

  "generated" should "be <role>_<command>, numbered past the names taken" in {
    RowPolicyName.generated("Analyst", RowPolicyCommand.All, _ => false) shouldBe "analyst_all"
    RowPolicyName.generated("analyst", RowPolicyCommand.Select, Set("analyst_select")) shouldBe
      "analyst_select_2"
    RowPolicyName.generated(
      "analyst",
      RowPolicyCommand.All,
      Set("analyst_all", "analyst_all_2")
    ) shouldBe "analyst_all_3"
  }

  it should "bound the role part so every generated name passes validate" in {
    val long = RowPolicyName.generated("x" * 300, RowPolicyCommand.Select, _ => false)
    long shouldBe "x" * 50 + "_select"
    RowPolicyName.validate(long) shouldBe Right(long)
    RowPolicyName.generated("A\u0007b", RowPolicyCommand.All, _ => false) shouldBe "a_b_all"
    val astral = "\uD835\uDC00" * 80
    val n      = RowPolicyName.generated(astral, RowPolicyCommand.All, _ => false)
    RowPolicyName.validate(n) shouldBe Right(n)
    n.codePointCount(0, n.indexOf("_all")) shouldBe 50
  }

  "validate" should "accept a name of exactly 128 characters" in {
    RowPolicyName.validate("x" * 128) shouldBe Right("x" * 128)
  }
