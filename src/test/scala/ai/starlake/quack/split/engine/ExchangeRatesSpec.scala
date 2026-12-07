package ai.starlake.quack.split.engine

import ai.starlake.quack.model.PoolKey
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

/** Each pool's learned exchange throughput: the median of its last 32 measurable producer tasks. */
class ExchangeRatesSpec extends AnyFlatSpec with Matchers:

  private val A   = PoolKey("acme", "acme_lake", "bi")
  private val B   = PoolKey("acme", "acme_lake", "etl")
  private val MiB = 1024L * 1024

  "ExchangeRates" should "start at the default and keep each pool's own" in {
    val r = new ExchangeRates()
    r.of(A) shouldBe CostModel.DefaultExchangeBytesPerSec
    r.learn(A, 100 * MiB, 1000L)
    r.of(A) shouldBe 100.0 * MiB
    r.of(B) shouldBe CostModel.DefaultExchangeBytesPerSec
    r.model(A, 2.5) shouldBe CostModel(2.5, exchangeBytesPerSec = 100.0 * MiB)
  }

  it should "take the median, odd and even" in {
    val r = new ExchangeRates()
    List(100L, 300L, 200L).foreach(m => r.learn(A, m * MiB, 1000L))
    r.of(A) shouldBe 200.0 * MiB
    r.learn(A, 400 * MiB, 1000L)
    r.of(A) shouldBe 250.0 * MiB
  }

  it should "count no task under 64 MiB or without a duration" in {
    val r = new ExchangeRates()
    r.learn(A, 64 * MiB - 1, 1L)
    r.learn(A, 640 * MiB, 0L)
    r.of(A) shouldBe CostModel.DefaultExchangeBytesPerSec
    r.learn(A, 64 * MiB, 1000L)
    r.of(A) shouldBe 64.0 * MiB
  }

  it should "keep the last 32 only" in {
    val r = new ExchangeRates()
    (1 to 32).foreach(_ => r.learn(A, 1000 * MiB, 1000L))
    (1 to 32).foreach(_ => r.learn(A, 100 * MiB, 1000L))
    r.of(A) shouldBe 100.0 * MiB
  }

  it should "stay at the default when learning is off" in {
    val r = new ExchangeRates(learning = false)
    r.learn(A, 640 * MiB, 1000L)
    r.of(A) shouldBe CostModel.DefaultExchangeBytesPerSec
  }
