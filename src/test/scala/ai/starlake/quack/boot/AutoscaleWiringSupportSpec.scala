package ai.starlake.quack.boot

import ai.starlake.quack.ondemand.state.InMemoryControlPlaneStore
import java.time.Instant
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

class AutoscaleWiringSupportSpec extends AnyFlatSpec with Matchers:
  private val minuteMs = 60_000L
  private val minuteM  = Instant.parse("2024-03-10T12:05:00Z").toEpochMilli

  "windowFrom" should "start at the beginning of the minute W minutes before the current one" in:
    val now = minuteM + 40_123L
    AutoscaleWiringSupport.windowFrom(now, 5) shouldBe Instant.ofEpochMilli(minuteM - 5 * minuteMs)

  it should "not move while the clock stays inside one minute" in:
    AutoscaleWiringSupport.windowFrom(minuteM, 5) shouldBe
      AutoscaleWiringSupport.windowFrom(minuteM + 59_999L, 5)

  it should "hold exactly W closed minute buckets at any offset in the minute" in:
    for
      w      <- List(1, 2, 5, 10)
      offset <- List(0L, 1L, 30_000L, 59_999L)
    do
      val store = new InMemoryControlPlaneStore()
      (1 to w + 1).foreach { ago =>
        store.addPoolLoad("p", Instant.ofEpochMilli(minuteM - ago * minuteMs), 1L, minuteMs)
      }
      val from = AutoscaleWiringSupport.windowFrom(minuteM + offset, w)
      store.poolLoadWindow(from)("p")._2 shouldBe w * minuteMs

  "utilization" should "read 1.0 for a window of W fully busy closed minutes on one slot" in:
    for w <- List(1, 2, 5) do
      AutoscaleWiringSupport.utilization(Some(w * minuteMs), w, 1) shouldBe Some(1.0)

  it should "read a non-zero value at W=1 for a busy closed minute" in:
    AutoscaleWiringSupport.utilization(Some(minuteMs), 1, 2) shouldBe Some(0.5)

  it should "read 1.0 for a saturated pool of several slots" in:
    AutoscaleWiringSupport.utilization(Some(2 * 2 * minuteMs), 2, 2) shouldBe Some(1.0)

  it should "read 0.0 when the pool has no bucket in the window" in:
    AutoscaleWiringSupport.utilization(None, 5, 2) shouldBe Some(0.0)

  it should "be unknown when the capacity is not positive" in:
    AutoscaleWiringSupport.utilization(Some(minuteMs), 5, 0) shouldBe None
