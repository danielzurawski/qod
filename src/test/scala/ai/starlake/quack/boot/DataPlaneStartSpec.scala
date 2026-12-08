package ai.starlake.quack.boot

import ai.starlake.quack.ondemand.ha.{HaCoordinator, LockSession}
import ai.starlake.quack.ondemand.state.testkit.TestPostgres
import cats.effect.IO
import cats.effect.unsafe.implicits.global
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.util.concurrent.atomic.AtomicInteger
import scala.concurrent.duration.*

/** A manager whose data plane (the FlightSQL edge, the Quack front door) fails to start gives up
  * the HA leader lock, stops its child nodes and fails its boot, so the process exits non-zero:
  * parked with the lock and REST up, it stopped every leader duty of the cluster while staying
  * ready (#406).
  */
class DataPlaneStartSpec extends AnyFlatSpec with Matchers:

  private val boom = new RuntimeException("Address already in use")

  private def requirePg(): Unit =
    if !TestPostgres.reachable then
      cancel(
        s"local Postgres not reachable at ${TestPostgres.pgHost}:${TestPostgres.pgPort} " +
          "(SL_TEST_PG_* envs); skipping"
      )

  private def coordinators(): (HaCoordinator, HaCoordinator) =
    import TestPostgres.{pgHost, pgPass, pgPort, pgUser}
    val url = s"jdbc:postgresql://$pgHost:$pgPort/postgres"
    (
      new HaCoordinator(url, pgUser, pgPass, LockSession(1), Map.empty, () => ()),
      new HaCoordinator(url, pgUser, pgPass, LockSession(1), Map.empty, () => ())
    )

  "a data plane that fails to start" should "release the leader lock, so another replica leads" in {
    requirePg()
    val (leader, other) = coordinators()
    try
      leader.tickNow()
      other.tickNow()
      leader.isLeader shouldBe true
      other.isLeader shouldBe false
      DataPlaneStart.failed(boom, Some(leader), IO.unit).attempt.unsafeRunSync()
      leader.isLeader shouldBe false
      other.tickNow()
      other.isLeader shouldBe true
    finally
      leader.close()
      other.close()
  }

  it should "fail the boot with the start's own error" in {
    DataPlaneStart.failed(boom, None, IO.unit).attempt.unsafeRunSync() shouldBe Left(boom)
  }

  it should "stop this manager's child nodes" in {
    val stops = new AtomicInteger(0)
    DataPlaneStart
      .failed(boom, None, IO.delay(stops.incrementAndGet()).void)
      .attempt
      .unsafeRunSync()
    stops.get() shouldBe 1
  }

  it should "release the lock and keep its own error when stopping the nodes fails" in {
    requirePg()
    val (leader, other) = coordinators()
    try
      leader.tickNow()
      leader.isLeader shouldBe true
      val stopFails = IO.raiseError[Unit](new IllegalStateException("kill failed"))
      DataPlaneStart.failed(boom, Some(leader), stopFails).attempt.unsafeRunSync() shouldBe
        Left(boom)
      other.tickNow()
      other.isLeader shouldBe true
    finally
      leader.close()
      other.close()
  }
