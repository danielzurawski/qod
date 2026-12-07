package ai.starlake.quack.split

import ai.starlake.quack.model.PoolKey
import ai.starlake.quack.ondemand.telemetry.MeasuredRun
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

class ShapeStatsSpec extends AnyFlatSpec with Matchers:

  private val Gib  = 1L << 30
  private val Pool = PoolKey("acme", "tpch", "bi")

  "ShapeStats" should "rate a shape by the median of its last 20 runs, in seconds per GiB" in {
    val stats = new ShapeStats()
    (1 to 25).foreach(s => stats.learn(Pool, "a", s * 1000L, Gib))
    stats.rate(Pool, Some("a"), 2.5) shouldBe Rate(15.5, RateBasis.Shape)
  }

  it should "learn nothing from a run that measured no bytes" in {
    val stats = new ShapeStats()
    stats.learn(Pool, "a", 1000L, 0L)
    stats.rate(Pool, Some("a"), 2.5) shouldBe Rate(2.5, RateBasis.Default)
  }

  it should "learn nothing from a run that read less than its floor" in {
    val stats = new ShapeStats()
    stats.learn(Pool, "a", 1000L, ShapeStats.LearnFloorBytes - 1)
    stats.rate(Pool, Some("a"), 2.5) shouldBe Rate(2.5, RateBasis.Default)
    stats.learn(Pool, "a", 1000L, ShapeStats.LearnFloorBytes)
    stats.rate(Pool, Some("a"), 2.5).basis shouldBe RateBasis.Shape
  }

  it should "keep a shape quiet for its window, each pool on its own" in {
    var now   = 0L
    val stats = new ShapeStats(clock = () => now)
    stats.quieted(Pool, "a") shouldBe false
    stats.quiet(Pool, "a", forMs = 5000L)
    stats.quieted(Pool, "a") shouldBe true
    stats.quieted(PoolKey("acme", "tpch", "other"), "a") shouldBe false
    stats.quieted(Pool, "b") shouldBe false
    // quiet teaches no rate
    stats.rate(Pool, Some("a"), 2.5) shouldBe Rate(2.5, RateBasis.Default)
    now = 5000L
    stats.quieted(Pool, "a") shouldBe false
    stats.quiet(Pool, "a")
    now = 5000L + ShapeStats.QuietMs - 1
    stats.quieted(Pool, "a") shouldBe true
  }

  it should "fall back to the pool's median across its shapes' runs, then to the default" in {
    val stats = new ShapeStats()
    stats.learn(Pool, "a", 2000L, Gib)
    stats.learn(Pool, "b", 6000L, Gib)
    stats.rate(Pool, Some("c"), 2.5) shouldBe Rate(4.0, RateBasis.Pool)
    stats.rate(Pool, None, 2.5) shouldBe Rate(4.0, RateBasis.Pool)
    stats.rate(PoolKey("acme", "tpch", "other"), Some("a"), 2.5) shouldBe Rate(
      2.5,
      RateBasis.Default
    )
    // another database's pool of the same name is another pool
    stats.rate(PoolKey("acme", "sales", "bi"), Some("a"), 2.5) shouldBe Rate(2.5, RateBasis.Default)
  }

  it should "recompute the pool's rate at most every 10 seconds" in {
    var now   = 0L
    val stats = new ShapeStats(clock = () => now)
    stats.learn(Pool, "a", 2000L, Gib)
    stats.rate(Pool, Some("c"), 2.5).secPerGib shouldBe 2.0
    stats.learn(Pool, "b", 6000L, Gib)
    stats.learn(Pool, "b", 6000L, Gib)
    now = 9999L
    stats.rate(Pool, Some("c"), 2.5).secPerGib shouldBe 2.0
    now = 10000L
    stats.rate(Pool, Some("c"), 2.5).secPerGib shouldBe 6.0
  }

  it should "keep a pool's most recently used shapes only" in {
    val stats = new ShapeStats(maxShapesPerPool = 2)
    stats.learn(Pool, "a", 1000L, Gib)
    stats.learn(Pool, "b", 2000L, Gib)
    stats.rate(Pool, Some("a"), 2.5).basis shouldBe RateBasis.Shape // a used last
    stats.learn(Pool, "c", 3000L, Gib)                              // b dropped
    stats.rate(Pool, Some("b"), 2.5).basis shouldBe RateBasis.Pool
    stats.rate(Pool, Some("a"), 2.5) shouldBe Rate(1.0, RateBasis.Shape)
    stats.rate(Pool, Some("c"), 2.5) shouldBe Rate(3.0, RateBasis.Shape)
  }

  it should "hold a shape's cool-down and shuffle mark until their times" in {
    var now   = 0L
    val stats = new ShapeStats(clock = () => now)
    stats.coolingDown(Pool, "a") shouldBe false
    stats.coolDown(Pool, "a", untilMs = 5000L)
    stats.markShuffle(Pool, "b", untilMs = 3000L)
    stats.coolingDown(Pool, "a") shouldBe true
    stats.markedForShuffle(Pool, "b") shouldBe true
    stats.markedForShuffle(Pool, "a") shouldBe false
    // a cool-down teaches no rate
    stats.rate(Pool, Some("a"), 2.5) shouldBe Rate(2.5, RateBasis.Default)
    now = 3000L
    stats.markedForShuffle(Pool, "b") shouldBe false
    stats.coolingDown(Pool, "a") shouldBe true
    now = 5000L
    stats.coolingDown(Pool, "a") shouldBe false
  }

  it should "load measured runs, oldest first, as if it had run them, each under its own pool" in {
    val stats = new ShapeStats()
    stats.load(
      List(
        MeasuredRun("acme", "tpch", "bi", "a", 2000L, Gib),
        MeasuredRun("acme", "tpch", "bi", "a", 4000L, Gib),
        MeasuredRun("acme", "tpch", "bi", "z", 9000L, 0L),
        MeasuredRun("acme", "sales", "bi", "a", 6000L, Gib),
        MeasuredRun("globex", "tpch", "bi", "a", 8000L, Gib)
      )
    )
    stats.rate(Pool, Some("a"), 2.5) shouldBe Rate(3.0, RateBasis.Shape)
    stats.rate(Pool, Some("z"), 2.5).basis shouldBe RateBasis.Pool
    stats.rate(PoolKey("acme", "sales", "bi"), Some("a"), 2.5) shouldBe Rate(6.0, RateBasis.Shape)
    stats.rate(PoolKey("globex", "tpch", "bi"), Some("a"), 2.5) shouldBe Rate(8.0, RateBasis.Shape)
  }

  it should "learn nothing, from runs or from history, when learning is off" in {
    val stats = new ShapeStats(learning = false)
    stats.learn(Pool, "a", 1000L, Gib)
    stats.load(List(MeasuredRun("acme", "tpch", "bi", "b", 2000L, Gib)))
    stats.rate(Pool, Some("a"), 2.5) shouldBe Rate(2.5, RateBasis.Default)
    stats.rate(Pool, Some("b"), 2.5) shouldBe Rate(2.5, RateBasis.Default)
  }
