package ai.starlake.quack.split

import ai.starlake.quack.SplitConfig
import ai.starlake.quack.model.PoolKey
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

/** What a distributed run teaches the shape statistics (spec: "Feedback"), on a fixed clock. */
class SplitFeedbackSpec extends AnyFlatSpec with Matchers:

  private val Key   = PoolKey("acme", "acme_lake", "bi")
  private val Gib   = ShapeStats.Gib.toLong
  private var now   = 1000000L
  private def fresh = new ShapeStats(clock = () => now)
  private val Cfg   = SplitConfig(minGain = 1.5, cooldownMin = 60, defaultSecPerGib = 2.0)

  private val CooldownMs = 60L * 60000L

  "baseline" should "be none for a shape with no rate of its own" in {
    val fb = new SplitFeedback(fresh, Cfg, () => now)
    fb.baseline(Key, Some("s"), 4 * Gib) shouldBe None
    fb.baseline(Key, None, 4 * Gib) shouldBe None
  }

  it should "predict a one-node run from the shape's learned rate, none for no bytes" in {
    val stats = fresh
    stats.learn(Key, "s", 8000L, 4 * Gib)
    val fb = new SplitFeedback(stats, Cfg, () => now)
    fb.baseline(Key, Some("s"), 4 * Gib) shouldBe Some(8.0)
    fb.baseline(Key, Some("s"), 0L) shouldBe None
  }

  "completed" should "answer the gain, teach the fragments' rate and leave a profitable shape alone" in {
    val stats = fresh
    val fb    = new SplitFeedback(stats, Cfg, () => now)
    fb.completed(
      Key,
      Some("s"),
      2000L,
      Some(8.0),
      fragmentMs = 8000L,
      fragmentBytes = 4 * Gib
    ) shouldBe
      Some(4.0)
    stats.rate(Key, Some("s"), 99.0).secPerGib shouldBe 2.0 +- 1e-9
    stats.rate(Key, Some("s"), 99.0).basis shouldBe RateBasis.Shape
    stats.coolingDown(Key, "s") shouldBe false
  }

  it should "cool a shape down for QOD_SPLIT_COOLDOWN_MIN when the gain is under QOD_SPLIT_MIN_GAIN" in {
    val stats = fresh
    val fb    = new SplitFeedback(stats, Cfg, () => now)
    fb.completed(Key, Some("s"), 6000L, Some(8.0), 8000L, 4 * Gib) shouldBe Some(8.0 / 6.0)
    stats.coolingDown(Key, "s") shouldBe true
    now += CooldownMs - 1
    stats.coolingDown(Key, "s") shouldBe true
    now += 1
    stats.coolingDown(Key, "s") shouldBe false
  }

  it should "judge a run with no shape baseline against its fragments' summed durations" in {
    val stats = fresh
    val fb    = new SplitFeedback(stats, Cfg, () => now)
    fb.completed(Key, Some("s"), 2000L, None, 8000L, 4 * Gib) shouldBe Some(4.0)
    stats.coolingDown(Key, "s") shouldBe false
    val slow = fresh
    new SplitFeedback(slow, Cfg, () => now)
      .completed(Key, Some("t"), 6000L, None, 8000L, 4 * Gib) shouldBe Some(8.0 / 6.0)
    slow.coolingDown(Key, "t") shouldBe true
  }

  it should "prefer the shape's own baseline over the fragments' sum" in {
    val stats = fresh
    val fb    = new SplitFeedback(stats, Cfg, () => now)
    fb.completed(Key, Some("s"), 4000L, Some(20.0), 8000L, 4 * Gib) shouldBe Some(5.0)
  }

  it should "cool a shape whose baseline is under QOD_SPLIT_MIN_SECONDS even with a high gain" in {
    val stats = fresh
    val fb    = new SplitFeedback(stats, Cfg.copy(minSeconds = 5.0), () => now)
    fb.completed(Key, Some("s"), 500L, Some(4.0), 4000L, Gib) shouldBe Some(8.0)
    stats.coolingDown(Key, "s") shouldBe true
    val viaFragments = fresh
    new SplitFeedback(viaFragments, Cfg.copy(minSeconds = 5.0), () => now)
      .completed(Key, Some("t"), 500L, None, 4000L, Gib) shouldBe Some(8.0)
    viaFragments.coolingDown(Key, "t") shouldBe true
  }

  it should "teach the rate but judge no gain, and not cool, with no baseline at all" in {
    val stats = fresh
    val fb    = new SplitFeedback(stats, Cfg, () => now)
    fb.completed(Key, Some("s"), 6000L, None, 0L, 4 * Gib) shouldBe None
    stats.coolingDown(Key, "s") shouldBe false
  }

  "ended" should "cool a shape down on a failure, a writer refusal, a failed exchange, a run past its time limit or a gather past its plan, never on a refusal of the caller or a call past its bound" in {
    for reason <- List(
        engine.EngineReasons.TaskFailed,
        SplitDecider.PlanRefused,
        SplitDecider.PlanFailed,
        engine.EngineReasons.ExchangeIncomplete,
        engine.EngineReasons.ExchangeSendFailed,
        engine.EngineReasons.ExchangeOpen,
        engine.EngineReasons.ExchangeType,
        engine.EngineReasons.RunTimeout,
        engine.EngineReasons.GatherOverrun
      )
    do
      val stats = fresh
      new SplitFeedback(stats, Cfg, () => now).ended(Key, Some("s"), reason)
      withClue(reason)(stats.coolingDown(Key, "s") shouldBe true)
      now += CooldownMs - 1
      withClue(reason)(stats.coolingDown(Key, "s") shouldBe true)
      now += 1
      withClue(reason)(stats.coolingDown(Key, "s") shouldBe false)
    for reason <- List(
        SplitDecider.Timeout,
        engine.EngineReasons.TaskRefused,
        engine.EngineReasons.NoExchange,
        engine.EngineReasons.PlanDrift,
        SplitDecider.NodesBusy,
        SplitDecider.CallerBusy
      )
    do
      val stats = fresh
      new SplitFeedback(stats, Cfg, () => now).ended(Key, Some("s"), reason)
      withClue(reason)(stats.coolingDown(Key, "s") shouldBe false)
  }

  it should "do nothing for a statement with no shape, or with no cool-down configured" in {
    val stats = fresh
    new SplitFeedback(stats, Cfg, () => now).ended(Key, None, engine.EngineReasons.TaskFailed)
    new SplitFeedback(stats, Cfg.copy(cooldownMin = 0), () => now)
      .ended(Key, Some("s"), engine.EngineReasons.TaskFailed)
    stats.coolingDown(Key, "s") shouldBe false
  }

  "SplitRun.newRunId" should "be 32 lowercase hex digits, fresh each time" in {
    val a = SplitRun.newRunId()
    a should fullyMatch regex "[0-9a-f]{32}"
    SplitRun.newRunId() should not be a
  }
