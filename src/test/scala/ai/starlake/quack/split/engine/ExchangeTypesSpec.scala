package ai.starlake.quack.split.engine

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

/** What the exchange cannot carry, judged before a run: an ENUM a producing stage would send. */
class ExchangeTypesSpec extends AnyFlatSpec with Matchers:

  private val Facts = TpchStageGraphsSpec.facts("q01")
  private val Graph = ScheduleSpec.golden("q01")

  /** Q1's facts with column `col` typed `typeName`. */
  private def typed(col: Int, typeName: String): PlanFacts =
    Facts.copy(columns =
      Facts.columns.map(c => if c.id == col then c.copy(typeName = typeName) else c)
    )

  /** The output columns of `stage`'s root. */
  private def outputOf(stage: Int): List[Int] = Facts.op(Graph.stages(stage).root).output

  "ExchangeTypes.uncarried" should "pass Q1, which sends text, decimals and counts" in {
    ExchangeTypes.uncarried(Facts, Graph) shouldBe None
  }

  it should "find an ENUM in the output of every producing stage, nested or not" in {
    val first  = outputOf(0).head
    val second = outputOf(1).last
    ExchangeTypes.uncarried(typed(first, "ENUM('A', 'N', 'R')"), Graph) shouldBe
      Some("ENUM('A', 'N', 'R')")
    ExchangeTypes.uncarried(typed(second, "STRUCT(f enum('x'))[]"), Graph) shouldBe
      Some("STRUCT(f enum('x'))[]")
  }

  it should "leave alone a column no producing stage sends, and a type that only names an ENUM" in {
    // Q1's scan columns feed the partial aggregate inside stage 0; only its output travels.
    val scanned = Facts.op(0).output.head
    outputOf(0) should not contain scanned
    ExchangeTypes.uncarried(typed(scanned, "ENUM('x')"), Graph) shouldBe None
    ExchangeTypes.uncarried(typed(outputOf(0).head, "mood"), Graph) shouldBe None
    ExchangeTypes.namesEnum("VARCHAR") shouldBe false
    ExchangeTypes.namesEnum("Enum('a')") shouldBe true
  }
