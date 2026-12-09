package ai.starlake.quack.observability.metrics

import io.micrometer.core.instrument.{DistributionSummary, MeterRegistry}

/** The split decision's meters (spec: "Configuration and metrics"), with tenant and pool labels:
  * `qod_split_decisions_total{decision, basis}` for a decision judged by a rate (basis
  * `shape_rate`, `pool_rate`, `default_rate`, `gate`, `cooling_down` or `remembered`),
  * `qod_split_fallback_total{reason}` for every statement that ran on one node, decided so or after
  * its run ended, `qod_split_gain` for a completed engine run with a baseline, and
  * `qod_split_decide_duration_ms{outcome}` (`split` or `one_node`), the milliseconds a decision
  * past the gate spent in its facts call, key range read and planner together, none for one the
  * gate decided (Prometheus exports its `_bucket`, `_count`, `_sum` and `_max`). The engine run's
  * own meters are [[EngineInstruments]]'. Reasons arrive labelled by their callers
  * ([[ai.starlake.quack.split.SplitDecision.label]]), so the label sets stay bounded.
  */
final class SplitInstruments(registry: MeterRegistry):

  def decision(tenant: String, pool: String, decision: String, basis: String): Unit =
    registry
      .counter(
        SplitInstruments.Decisions,
        "tenant",
        tenant,
        "pool",
        pool,
        "decision",
        decision,
        "basis",
        basis
      )
      .increment()

  def fallback(tenant: String, pool: String, reason: String): Unit =
    registry
      .counter(SplitInstruments.Fallbacks, "tenant", tenant, "pool", pool, "reason", reason)
      .increment()

  def gain(tenant: String, pool: String, gain: Double): Unit =
    summary(SplitInstruments.Gain, tenant, pool).record(gain)

  def decideDuration(tenant: String, pool: String, outcome: String, ms: Double): Unit =
    DistributionSummary
      .builder(SplitInstruments.DecideDuration)
      .tag("tenant", tenant)
      .tag("pool", pool)
      .tag("outcome", outcome)
      .serviceLevelObjectives(SplitInstruments.DecideBucketsMs*)
      .register(registry)
      .record(ms)

  private def summary(name: String, tenant: String, pool: String): DistributionSummary =
    DistributionSummary.builder(name).tag("tenant", tenant).tag("pool", pool).register(registry)

object SplitInstruments:
  val Decisions = "qod_split_decisions_total"
  val Fallbacks = "qod_split_fallback_total"
  val Gain      = "qod_split_gain"

  val DecideDuration = "qod_split_decide_duration_ms"

  /** The decision time's bucket bounds, in milliseconds: a decision takes tens of milliseconds,
    * `QOD_SPLIT_PLAN_TIMEOUT_MS` (500 by default) ends it, and the bound can be raised to a minute.
    */
  val DecideBucketsMs: Array[Double] =
    Array(1, 5, 10, 25, 50, 100, 250, 500, 1000, 2500, 5000, 15000, 60000).map(_.toDouble)

  /** No-op twin backed by an empty CompositeMeterRegistry, as AuthzInstruments.noop. */
  val noop: SplitInstruments =
    new SplitInstruments(new io.micrometer.core.instrument.composite.CompositeMeterRegistry())
