package ai.starlake.quack.split.engine

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

class GatherGuardSpec extends AnyFlatSpec with Matchers:

  // q01: stage 0 -> hash e0 (8 partitions) -> stage 1 -> gather e1 -> the final stage.
  private val Graph = ScheduleSpec.golden("q01")
  private val Gib   = 1L << 30

  "a gather's limit" should "be the most of 1 GiB, eight times its planned bytes and a quarter of the bytes read" in {
    GatherGuard.limit(1000.0, Gib) shouldBe Gib.toDouble
    GatherGuard.limit(Gib.toDouble, Gib) shouldBe 8.0 * Gib
    GatherGuard.limit(1000.0, 64 * Gib) shouldBe 16.0 * Gib
  }

  "a gather" should "overrun once its producers sent past its limit, never at it" in {
    GatherGuard.overrun(Graph, Map(1 -> 1000.0), Some(Gib), Map(1 -> Gib)) shouldBe None
    GatherGuard.overrun(Graph, Map(1 -> 1000.0), Some(Gib), Map(1 -> (Gib + 1))) shouldBe Some(1)
    GatherGuard.overrun(Graph, Map(1 -> Gib.toDouble), Some(Gib), Map(1 -> 8 * Gib)) shouldBe None
    GatherGuard.overrun(Graph, Map(1 -> Gib.toDouble), Some(Gib), Map(1 -> (8 * Gib + 1))) shouldBe
      Some(1)
  }

  it should "stay within a quarter of the bytes the statement reads, however far past its plan" in {
    // q97 at SF1000: two BIGINT keys that do not shrink, at most about 17 GiB against 237.5 GiB read.
    GatherGuard.overrun(Graph, Map(1 -> 1000.0), Some(237L * Gib), Map(1 -> 17 * Gib)) shouldBe None
    // q67: about 80 GiB against 135 GiB read.
    GatherGuard.overrun(Graph, Map(1 -> 1.28e8), Some(135L * Gib), Map(1 -> 34 * Gib)) shouldBe
      Some(1)
  }

  it should "never be judged without a planned figure, a figure of the bytes read, or bytes sent" in {
    GatherGuard.overrun(Graph, Map.empty, Some(Gib), Map(1 -> 100 * Gib)) shouldBe None
    GatherGuard.overrun(Graph, Map(1 -> 1000.0), None, Map(1 -> 100 * Gib)) shouldBe None
    GatherGuard.overrun(Graph, Map(1 -> 1000.0), Some(Gib), Map.empty) shouldBe None
  }

  "a hash exchange" should "never be judged, however far past its plan" in {
    GatherGuard.overrun(Graph, Map(0 -> 1000.0), Some(Gib), Map(0 -> 100 * Gib)) shouldBe None
  }
