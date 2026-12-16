package ai.starlake.quack.route

import ai.starlake.quack.model.PoolKey
import ai.starlake.quack.route.PoolLoadStats.Sample
import ai.starlake.quack.spi.{ManagerEvent, ManagerEventSink}
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

class PoolLoadStatsSpec extends AnyFlatSpec with Matchers:
  private val key: PoolKey = PoolKey("t", "db", "p")

  /** Wall and monotonic clocks that move together, as they do without a clock step. */
  private final class TestClock(var wallMs: Long):
    var monoMs: Long            = 0L
    def advance(ms: Long): Unit =
      wallMs += ms
      monoMs += ms
    def stepWallOnly(ms: Long): Unit = wallMs += ms
    def stats                        = new PoolLoadStats(() => wallMs, () => monoMs * 1_000_000L)

  "PoolLoadStats" should "accumulate statements and duration per minute bucket" in:
    val clock = new TestClock(120_000L)
    val stats = clock.stats
    val a     = stats.begin(key)
    clock.advance(500L)
    stats.end(a)
    val b = stats.begin(key)
    clock.advance(1500L)
    stats.end(b)
    clock.advance(78_000L) // next minute: bucket 120000 is now closed
    stats.drainClosed() shouldBe Map((key, 120_000L) -> Sample(2L, 2000L))
    stats.drainClosed() shouldBe Map.empty // drain removes

  it should "keep the open bucket" in:
    val clock = new TestClock(120_000L)
    val stats = clock.stats
    val token = stats.begin(key)
    clock.advance(500L)
    stats.end(token)
    stats.drainClosed() shouldBe Map.empty // current minute still open

  it should "split a statement that crosses a minute boundary and count it where it ended" in:
    val clock = new TestClock(119_000L)
    val stats = clock.stats
    val token = stats.begin(key)
    clock.advance(2000L)
    stats.end(token)
    clock.advance(60_000L)
    stats.drainClosed() shouldBe Map(
      (key, 60_000L)  -> Sample(0L, 1000L),
      (key, 120_000L) -> Sample(1L, 1000L)
    )

  it should "attribute a running statement to each closed minute and never twice" in:
    val clock = new TestClock(60_000L)
    val stats = clock.stats
    val token = stats.begin(key)
    clock.advance(60_000L)
    stats.drainClosed() shouldBe Map((key, 60_000L) -> Sample(0L, 60_000L))
    clock.advance(60_000L)
    stats.drainClosed() shouldBe Map((key, 120_000L) -> Sample(0L, 60_000L))
    clock.advance(60_000L)
    stats.drainClosed() shouldBe Map((key, 180_000L) -> Sample(0L, 60_000L))
    clock.advance(30_000L)
    stats.end(token)
    clock.advance(30_000L)
    stats.drainClosed() shouldBe Map((key, 240_000L) -> Sample(1L, 30_000L))

  it should "add only the remainder when a statement ends after a drain" in:
    val clock = new TestClock(100_000L)
    val stats = clock.stats
    val token = stats.begin(key)
    clock.advance(30_000L) // 130 000: minute 60 000 closed with 20 000 ms
    stats.drainClosed() shouldBe Map((key, 60_000L) -> Sample(0L, 20_000L))
    clock.advance(5_000L)
    stats.end(token)
    clock.advance(60_000L)
    stats.drainClosed() shouldBe Map((key, 120_000L) -> Sample(1L, 15_000L))

  it should "ignore an unknown or a repeated token" in:
    val clock = new TestClock(120_000L)
    val stats = clock.stats
    stats.end(42L)
    val token = stats.begin(key)
    clock.advance(1_000L)
    stats.end(token)
    stats.end(token)
    clock.advance(60_000L)
    stats.drainClosed() shouldBe Map((key, 120_000L) -> Sample(1L, 1_000L))

  it should "sum the overlap of parallel statements in a minute" in:
    val clock = new TestClock(120_000L)
    val stats = clock.stats
    val a     = stats.begin(key)
    val b     = stats.begin(key)
    clock.advance(60_000L)
    stats.drainClosed() shouldBe Map((key, 120_000L) -> Sample(0L, 120_000L))
    stats.end(a)
    stats.end(b)

  it should "keep pools apart" in:
    val clock = new TestClock(120_000L)
    val stats = clock.stats
    val other = PoolKey("t", "db", "q")
    val a     = stats.begin(key)
    val b     = stats.begin(other)
    clock.advance(10_000L)
    stats.end(a)
    stats.end(b)
    clock.advance(60_000L)
    stats.drainClosed() shouldBe Map(
      (key, 120_000L)   -> Sample(1L, 10_000L),
      (other, 120_000L) -> Sample(1L, 10_000L)
    )

  it should "not record a negative duration when the wall clock steps back" in:
    val clock = new TestClock(120_000L)
    val stats = clock.stats
    val token = stats.begin(key)
    clock.monoMs += 5_000L
    clock.wallMs -= 3_600_000L
    stats.end(token)
    clock.wallMs += 3_600_000L + 60_000L
    val drained = stats.drainClosed()
    drained.values.map(_.totalDurationMs).sum shouldBe 0L
    drained.values.map(_.statements).sum shouldBe 1L

  it should "add no busy time for a forward step of the wall clock" in:
    val clock = new TestClock(120_000L)
    val stats = clock.stats
    val token = stats.begin(key)
    clock.advance(2_000L)
    clock.stepWallOnly(3_600_000L)
    stats.end(token)
    stats.drainClosed().values.map(_.totalDurationMs).sum shouldBe 2_000L

  it should "add no busy time to a running statement for a forward step of the wall clock" in:
    val clock = new TestClock(120_000L)
    val stats = clock.stats
    val token = stats.begin(key)
    clock.advance(2_000L)
    clock.stepWallOnly(3_600_000L)
    val drained = stats.drainClosed()
    drained.values.map(_.totalDurationMs).sum shouldBe 2_000L
    clock.advance(1_000L)
    stats.end(token)
    stats.drainClosed().values.map(_.totalDurationMs).sum shouldBe 1_000L

  it should "lose no time when threads begin and end while a drain runs" in:
    val wall      = new java.util.concurrent.atomic.AtomicLong(0L)
    val stats     = new PoolLoadStats(() => wall.get(), () => wall.get() * 1_000_000L)
    val workers   = 8
    val perWorker = 2_000
    val done      = new java.util.concurrent.CountDownLatch(workers)
    val drained   = new java.util.concurrent.ConcurrentLinkedQueue[Map[(PoolKey, Long), Sample]]()
    val ticker    = new Thread(() =>
      while done.getCount > 0 do
        wall.addAndGet(997L)
        drained.add(stats.drainClosed())
    )
    val sentinelKey = PoolKey("t", "db", "sentinel")
    val sentinel    = stats.begin(sentinelKey)
    ticker.start()
    val threads = (1 to workers).map { _ =>
      new Thread(() =>
        (1 to perWorker).foreach { _ =>
          val token = stats.begin(key)
          Thread.`yield`()
          stats.end(token)
        }
        done.countDown()
      )
    }
    threads.foreach(_.start())
    threads.foreach(_.join())
    ticker.join()
    wall.addAndGet(120_000L)
    val sentinelEndMs = wall.get()
    stats.end(sentinel)
    wall.addAndGet(120_000L)
    drained.add(stats.drainClosed())
    val all = scala.jdk.CollectionConverters.IterableHasAsScala(drained).asScala.toList.flatten
    all.filter(_._1._1 == key).map(_._2.statements).sum shouldBe (workers * perWorker).toLong
    all.filter(_._1._1 == sentinelKey).map(_._2.totalDurationMs).sum shouldBe sentinelEndMs

  it should "return a slice that lands in a bucket a drain already removed on the next drain" in:
    val clock = new TestClock(100_000L)
    val stats = clock.stats
    val token = stats.begin(key)
    clock.advance(30_000L)
    stats.drainClosed() shouldBe Map((key, 60_000L) -> Sample(0L, 20_000L))
    clock.advance(1_000L)
    stats.end(token)
    clock.advance(60_000L)
    stats.drainClosed().values.map(_.totalDurationMs).sum shouldBe 11_000L

  it should "book a refusal as a fixed charge in the minute it happened" in:
    val clock = new TestClock(120_000L)
    val stats = clock.stats
    stats.refused(key)
    clock.advance(78_000L)
    stats.drainClosed() shouldBe Map((key, 120_000L) -> Sample(0L, PoolLoadStats.RefusalChargeMs))
    stats.drainClosed() shouldBe Map.empty

  it should "keep the open bucket of a refusal" in:
    val clock = new TestClock(120_000L)
    val stats = clock.stats
    stats.refused(key)
    stats.drainClosed() shouldBe Map.empty

  it should "sum refusals with the statements of the same minute" in:
    val clock = new TestClock(120_000L)
    val stats = clock.stats
    stats.refused(key)
    val running = stats.begin(key)
    stats.refused(key)
    clock.advance(500L)
    stats.end(running)
    stats.refused(key)
    clock.advance(78_000L)
    stats.drainClosed() shouldBe Map((key, 120_000L) -> Sample(1L, 3500L))

  it should "keep the refusals of one pool apart from another" in:
    val clock = new TestClock(120_000L)
    val stats = clock.stats
    val other = PoolKey("t", "db", "q")
    stats.refused(key)
    stats.refused(other)
    stats.refused(other)
    clock.advance(78_000L)
    stats.drainClosed() shouldBe Map(
      (key, 120_000L)   -> Sample(0L, 1000L),
      (other, 120_000L) -> Sample(0L, 2000L)
    )

  "ManagerEventSink.fanout" should "deliver to every sink" in:
    var a                     = 0
    var b                     = 0
    val fan: ManagerEventSink =
      ManagerEventSink.fanout((_: ManagerEvent) => a += 1, (_: ManagerEvent) => b += 1)
    fan.emit(ManagerEvent.TenantCreated("t"))
    a shouldBe 1
    b shouldBe 1
