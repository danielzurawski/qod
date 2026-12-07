package ai.starlake.quack.observability.metrics

import io.micrometer.core.instrument.simple.SimpleMeterRegistry
import io.micrometer.prometheusmetrics.{
  PrometheusConfig as MmPrometheusConfig,
  PrometheusMeterRegistry
}
import scala.jdk.CollectionConverters.*

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

class SplitInstrumentsSpec extends AnyFlatSpec with Matchers:

  "SplitInstruments" should "count decisions by basis and one-node runs by reason, per tenant and pool" in {
    val reg = new SimpleMeterRegistry
    val si  = new SplitInstruments(reg)
    si.decision("acme", "bi", "split", "shape_rate")
    si.decision("acme", "bi", "split", "shape_rate")
    si.decision("acme", "bi", "one_node", "gate")
    si.fallback("acme", "bi", "not_worth_it")
    reg
      .counter(
        SplitInstruments.Decisions,
        "tenant",
        "acme",
        "pool",
        "bi",
        "decision",
        "split",
        "basis",
        "shape_rate"
      )
      .count() shouldBe 2.0
    reg
      .counter(
        SplitInstruments.Decisions,
        "tenant",
        "acme",
        "pool",
        "bi",
        "decision",
        "one_node",
        "basis",
        "gate"
      )
      .count() shouldBe 1.0
    reg
      .counter(SplitInstruments.Fallbacks, "tenant", "acme", "pool", "bi", "reason", "not_worth_it")
      .count() shouldBe 1.0
  }

  it should "export both counters under the spec's Prometheus names" in {
    val prom = new PrometheusMeterRegistry(MmPrometheusConfig.DEFAULT)
    val si   = new SplitInstruments(prom)
    si.decision("acme", "bi", "one_node", "cooling_down")
    si.fallback("acme", "bi", "cooling_down")
    val lines = prom.scrape().linesIterator.toList
    lines.exists(_.startsWith("qod_split_decisions_total{")) shouldBe true
    lines.exists(_.startsWith("qod_split_fallback_total{")) shouldBe true
  }

  it should "take counts through noop without a registry" in {
    noException should be thrownBy SplitInstruments.noop.fallback("acme", "bi", "timeout")
  }

  it should "record a completed run's gain per tenant and pool, exported under its Prometheus name" in {
    val prom = new PrometheusMeterRegistry(MmPrometheusConfig.DEFAULT)
    val si   = new SplitInstruments(prom)
    si.gain("acme", "bi", 3.0)
    si.gain("acme", "bi", 2.0)
    val summary = prom.find(SplitInstruments.Gain).tags("tenant", "acme", "pool", "bi").summary()
    Option(summary).map(_.totalAmount()) shouldBe Some(5.0)
    prom.scrape().linesIterator.exists(_.startsWith("qod_split_gain_count{")) shouldBe true
  }

  it should "export the decision time per tenant, pool and outcome as a Prometheus histogram" in {
    val prom = new PrometheusMeterRegistry(MmPrometheusConfig.DEFAULT)
    val si   = new SplitInstruments(prom)
    si.decideDuration("acme", "bi", "split", 12.0)
    si.decideDuration("acme", "bi", "split", 30.0)
    si.decideDuration("acme", "bi", "one_node", 500.0)
    val lines = prom.scrape().linesIterator.toList
    val split = """{outcome="split",pool="bi",tenant="acme"}"""
    lines should contain(s"qod_split_decide_duration_ms_count$split 2")
    lines should contain(s"qod_split_decide_duration_ms_sum$split 42.0")
    lines should contain(s"qod_split_decide_duration_ms_max$split 30.0")
    lines.exists(l =>
      l.startsWith("qod_split_decide_duration_ms_bucket{") && l.contains("le=\"500.0\"") &&
        l.contains("outcome=\"one_node\"") && l.endsWith(" 1")
    ) shouldBe true
  }
