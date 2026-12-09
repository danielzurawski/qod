package ai.starlake.quack.split

import ai.starlake.quack.SplitConfig
import ai.starlake.quack.model.PoolKey

/** What a distributed run teaches this replica's [[ShapeStats]] (spec: "Feedback"). A completed run
  * teaches its fragments' work rate (their durations summed over the bytes they read, as a one-node
  * run's would be), and its gain over a baseline judges it: the predicted one-node time from the
  * shape's own rate as it stood before the run or, for a shape without one, the sum of the
  * fragments' durations. Under `QOD_SPLIT_MIN_GAIN`, or with a baseline under
  * `QOD_SPLIT_MIN_SECONDS`, the shape runs on one node for `QOD_SPLIT_COOLDOWN_MIN`. A run that
  * failed or whose spec the writer refused cools the shape down too; a refusal of the caller (a
  * task or the time-travel check), busy nodes or caller, and a call past its bound (`timeout`,
  * owner ruling: load, not the shape) do not; a run past `QOD_ENGINE_RUN_TIMEOUT_SEC`
  * (`run_timeout`) does.
  */
final class SplitFeedback(
    stats: ShapeStats,
    cfg: SplitConfig,
    clock: () => Long = () => System.currentTimeMillis()
):

  /** The predicted one-node seconds of a statement reading `bytesRead`, from the shape's own rate
    * as it stands before the run; None when the shape has none (a default or pool-wide rate is no
    * baseline) or no bytes.
    */
  def baseline(pool: PoolKey, shape: Option[String], bytesRead: Long): Option[Double] =
    val rate = stats.rate(pool, shape, cfg.defaultSecPerGib)
    Option.when(bytesRead > 0 && rate.basis == RateBasis.Shape)(
      rate.secPerGib * bytesRead / ShapeStats.Gib
    )

  /** A run whose combine answered `runMs` after the run started: the gain over `baselineSec` (the
    * shape's predicted one-node time) or, with none, over the fragments' summed durations, when
    * either exists. Teaches the shape the fragments' rate; cools it down under the minimum gain or
    * when the baseline is under the minimum seconds.
    */
  def completed(
      pool: PoolKey,
      shape: Option[String],
      runMs: Long,
      baselineSec: Option[Double],
      fragmentMs: Long,
      fragmentBytes: Long
  ): Option[Double] =
    val base = baselineSec.filter(_ > 0).orElse(Option.when(fragmentMs > 0)(fragmentMs / 1000.0))
    val gain = base.map(b => b * 1000.0 / math.max(runMs, 1L).toDouble)
    shape.foreach { s =>
      stats.learn(pool, s, fragmentMs, fragmentBytes)
      if gain.exists(_ < cfg.minGain) || base.exists(_ < cfg.minSeconds) then coolDown(pool, s)
    }
    gain

  /** A run that ended before the result's first byte, or never launched, for `reason`. */
  def ended(pool: PoolKey, shape: Option[String], reason: String): Unit =
    if SplitFeedback.CoolingReasons.contains(reason) then shape.foreach(coolDown(pool, _))

  private def coolDown(pool: PoolKey, shape: String): Unit =
    if cfg.cooldownMin > 0 then stats.coolDown(pool, shape, clock() + cfg.cooldownMin * 60000L)

object SplitFeedback:

  /** The reasons that cool a shape down: failures, the writer's refusal, an exchange that failed. A
    * refused task (`task_refused`) is not one: it says something about the caller, not the shape.
    * Nor is `timeout` (owner ruling): a call past its bound says the host is loaded, so the shape's
    * next statement is decided again. A run past its time limit (`run_timeout`) is one: its next
    * run would spend that time again before its rerun. So is a gather past its limit
    * (`gather_overrun`): its next run would pay its producers' time again.
    */
  val CoolingReasons: Set[String] = Set(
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
