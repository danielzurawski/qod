package ai.starlake.quack.ondemand.ha

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.util.concurrent.{CountDownLatch, TimeUnit}
import java.util.concurrent.atomic.AtomicInteger
import scala.concurrent.duration.DurationInt

class PresenceHeartbeatSpec extends AnyFlatSpec with Matchers:

  "PresenceHeartbeat" should "touch before it returns, then every period, past a failure" in {
    val calls = new AtomicInteger
    val third = new CountDownLatch(3)
    val beat  = PresenceHeartbeat.start(
      () =>
        val n = calls.incrementAndGet()
        third.countDown()
        if n == 2 then sys.error("the store is unreachable")
      ,
      period = 20.millis
    )
    try
      calls.get should be >= 1
      third.await(5, TimeUnit.SECONDS) shouldBe true
    finally beat.close()
  }

  it should "keep its schedule past an error that is not an exception" in {
    val calls = new AtomicInteger
    val third = new CountDownLatch(3)
    val beat  = PresenceHeartbeat.start(
      () =>
        val n = calls.incrementAndGet()
        third.countDown()
        if n == 2 then throw new LinkageError("a class did not load")
      ,
      period = 20.millis
    )
    try third.await(5, TimeUnit.SECONDS) shouldBe true
    finally beat.close()
  }

  it should "fail when the first touch fails" in {
    an[IllegalStateException] should be thrownBy
      PresenceHeartbeat.start(() => throw new IllegalStateException("no store"))
  }
