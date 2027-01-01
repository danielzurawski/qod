package ai.starlake.quack.ondemand.ha

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import scala.concurrent.duration.DurationInt

class PresenceSteadinessSpec extends AnyFlatSpec with Matchers:

  private class Fixture:
    private var now = 0L
    val presence    = new PresenceSteadiness(() => now)

    def pass(seconds: Int): Unit = now += seconds.seconds.toNanos

    def beatEvery10s(seconds: Int): Unit =
      (1 to seconds / 10).foreach { _ =>
        pass(10)
        presence.succeeded()
      }

  "PresenceSteadiness" should "be steady for as long as writes have gone on without a break" in {
    val f = new Fixture
    f.presence.steadyFor(120.seconds) shouldBe false
    f.presence.succeeded()
    f.beatEvery10s(110)
    f.presence.steadyFor(120.seconds) shouldBe false
    f.beatEvery10s(10)
    f.presence.steadyFor(120.seconds) shouldBe true
  }

  it should "start over after a failed write" in {
    val f = new Fixture
    f.presence.succeeded()
    f.beatEvery10s(200)
    f.presence.failed()
    f.presence.steadyFor(1.second) shouldBe false
    f.presence.succeeded()
    f.beatEvery10s(110)
    f.presence.steadyFor(120.seconds) shouldBe false
  }

  it should "start over after more than 20 s between two writes, or since the last one" in {
    val f = new Fixture
    f.presence.succeeded()
    f.beatEvery10s(200)
    f.pass(20)
    f.presence.steadyFor(120.seconds) shouldBe true
    f.pass(1)
    f.presence.steadyFor(1.second) shouldBe false
    f.presence.succeeded()
    f.presence.steadyFor(120.seconds) shouldBe false
  }

  it should "need no wait while nothing broke, and half a minute after a break" in {
    val f = new Fixture
    f.presence.unbrokenOrSteadyFor(30.seconds) shouldBe true
    f.presence.succeeded()
    f.presence.unbrokenOrSteadyFor(30.seconds) shouldBe true
    f.presence.failed()
    f.presence.unbrokenOrSteadyFor(30.seconds) shouldBe false
    f.presence.succeeded()
    f.beatEvery10s(20)
    f.presence.unbrokenOrSteadyFor(30.seconds) shouldBe false
    f.beatEvery10s(10)
    f.presence.unbrokenOrSteadyFor(30.seconds) shouldBe true
  }
