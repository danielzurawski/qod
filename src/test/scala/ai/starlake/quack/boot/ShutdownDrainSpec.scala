package ai.starlake.quack.boot

import ai.starlake.quack.ondemand.ha.{HaCoordinator, LockSession}
import ai.starlake.quack.ondemand.state.testkit.TestPostgres
import cats.effect.IO
import cats.effect.unsafe.implicits.global
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.util.concurrent.atomic.AtomicInteger
import scala.concurrent.duration.*

/** The graceful drain of `ShutdownCoordinator`: its deadline runs from the shutdown, not from the
  * boot that built it (#413), and an HA leader hands over leadership before it drains (#414).
  */
class ShutdownDrainSpec extends AnyFlatSpec with Matchers:

  "awaitDrain" should "wait for in-flight work when it runs later than the timeout after it was built" in {
    val polls = new AtomicInteger(0)
    // Busy for the first three polls, then drained.
    val inFlight = IO.delay(if polls.incrementAndGet() <= 3 then 1 else 0)
    // Built at "boot", run after the timeout has passed, as Main builds the chain at boot.
    val drain = ShutdownCoordinator.awaitDrain(inFlight, 1.second, pollEvery = 100.millis)
    val left  = (IO.sleep(1500.millis) *> drain).unsafeRunSync()
    left shouldBe None
    polls.get() shouldBe 4
  }

  it should "give up at the deadline and answer what is still in flight" in {
    val drain   = ShutdownCoordinator.awaitDrain(IO.pure(2), 300.millis, pollEvery = 50.millis)
    val started = System.nanoTime()
    val left    = drain.unsafeRunSync()
    val tookMs  = (System.nanoTime() - started) / 1_000_000L
    left shouldBe Some(2)
    tookMs should be >= 300L
  }

  it should "answer at once when nothing is in flight" in {
    ShutdownCoordinator.awaitDrain(IO.pure(0), 0.seconds).unsafeRunSync() shouldBe None
  }

  "drainPhase" should "stop taking work before it awaits the in-flight work" in {
    val events = new java.util.concurrent.ConcurrentLinkedQueue[String]()
    val left   = ShutdownCoordinator
      .drainPhase(
        coordinator = None,
        stopIntake = IO.delay(events.add("intake stopped")).void,
        inFlight = IO.delay { events.add("polled"); 0 },
        timeout = 1.second
      )
      .unsafeRunSync()
    left shouldBe None
    events.toArray.toList shouldBe List("intake stopped", "polled")
  }

  it should "let another replica lead while this one still drains" in {
    if !TestPostgres.reachable then
      cancel(
        s"local Postgres not reachable at ${TestPostgres.pgHost}:${TestPostgres.pgPort} " +
          "(SL_TEST_PG_* envs); skipping"
      )
    import TestPostgres.{pgHost, pgPass, pgPort, pgUser}
    val url    = s"jdbc:postgresql://$pgHost:$pgPort/postgres"
    val leader = new HaCoordinator(url, pgUser, pgPass, LockSession(1), Map.empty, () => ())
    val other  = new HaCoordinator(url, pgUser, pgPass, LockSession(1), Map.empty, () => ())
    try
      leader.tickNow()
      other.tickNow()
      leader.isLeader shouldBe true
      other.isLeader shouldBe false
      // A statement stays in flight until the other replica leads: the drain ends only if the
      // lock was released before it, else it runs to its deadline.
      val inFlight = IO.blocking {
        other.tickNow()
        if other.isLeader then 0 else 1
      }
      val left = ShutdownCoordinator
        .drainPhase(Some(leader), IO.unit, inFlight, 10.seconds)
        .unsafeRunSync()
      left shouldBe None
      other.isLeader shouldBe true
      leader.isLeader shouldBe false
    finally
      leader.close()
      other.close()
  }
