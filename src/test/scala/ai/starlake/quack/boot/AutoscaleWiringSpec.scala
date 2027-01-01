package ai.starlake.quack.boot

import ai.starlake.quack.AutoscaleConfig
import ai.starlake.quack.edge.adapter.NodeLoadTracker
import ai.starlake.quack.model.{PoolKey, RoleDistribution, Tenant, TenantDbKind}
import ai.starlake.quack.ondemand.PoolSupervisor
import ai.starlake.quack.ondemand.autoscale.{AutoscaleAction, AutoscaleView}
import ai.starlake.quack.ondemand.runtime.testkit.StubQuackBackend
import ai.starlake.quack.ondemand.state.{InMemoryControlPlaneStore, OtherServing}
import cats.effect.IO
import cats.effect.unsafe.implicits.global
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

class AutoscaleWiringSpec extends AnyFlatSpec with Matchers:
  private val poolKey = PoolKey("t", "db", "p")
  private val cfg     = AutoscaleConfig(outStreak = 1) // act on the first hot sweep
  private def hotView =
    AutoscaleView(poolKey, 1, 3, RoleDistribution(0, 1, 0), false, false, Some(0.9))

  "sweep" should "flush local buckets on every replica but only decide as leader" in:
    var flushed = 0
    var scaled  = 0
    val w       = new AutoscaleWiring(
      cfg,
      views = () => List(hotView),
      flushLocal = () => flushed += 1,
      purge = () => (),
      scale = _ => IO { scaled += 1; Right(()) },
      isLeader = () => false
    )
    w.sweep().unsafeRunSync()
    flushed shouldBe 1
    scaled shouldBe 0

  it should "apply a scale-out decision as leader" in:
    var applied = List.empty[AutoscaleAction]
    val w       = new AutoscaleWiring(
      cfg,
      views = () => List(hotView),
      flushLocal = () => (),
      purge = () => (),
      scale = a => IO { applied = applied :+ a; Right(()) },
      isLeader = () => true
    )
    w.sweep().unsafeRunSync()
    applied shouldBe List(AutoscaleAction.ScaleOut(poolKey, 2, RoleDistribution(0, 2, 0)))

  it should "back off a pool after 3 consecutive failures and recover after the window" in:
    var calls = 0
    val w     = new AutoscaleWiring(
      cfg.copy(failureBackoffSweeps = 2, scaleOutCooldownSec = 0),
      views = () => List(hotView),
      flushLocal = () => (),
      purge = () => (),
      scale = _ => IO { calls += 1; Left("boom") },
      isLeader = () => true
    )
    w.sweep().unsafeRunSync() // fail 1
    w.sweep().unsafeRunSync() // fail 2
    w.sweep().unsafeRunSync() // fail 3 -> backoff starts
    calls shouldBe 3
    w.sweep().unsafeRunSync() // backoff sweep 1: skipped
    w.sweep().unsafeRunSync() // backoff sweep 2: skipped
    calls shouldBe 3
    w.sweep().unsafeRunSync() // retry
    calls shouldBe 4

  it should "decide a pool whose scale found it busy again on the next sweep, counting no failure" in:
    // A drain holds the pool's lock: the scale was not attempted, so neither its cooldown nor a
    // failure is booked against the pool.
    var calls = 0
    val w     = new AutoscaleWiring(
      cfg,
      views = () => List(hotView),
      flushLocal = () => (),
      purge = () => (),
      scale = _ =>
        IO(calls += 1) *> IO.defer {
          if calls == 1 then
            IO.raiseError(new ai.starlake.quack.ondemand.PoolSupervisor.PoolBusy(poolKey, "test"))
          else IO.pure(Right(()))
        },
      isLeader = () => true
    )
    w.sweep().unsafeRunSync()
    w.failuresForTest shouldBe empty
    w.backoffForTest shouldBe empty
    w.sweep().unsafeRunSync()
    calls shouldBe 2

  it should "not let a scale error kill the sweep" in:
    val w = new AutoscaleWiring(
      cfg.copy(scaleOutCooldownSec = 0),
      views = () => List(hotView),
      flushLocal = () => (),
      purge = () => (),
      scale = _ => IO.raiseError(new RuntimeException("quota")),
      isLeader = () => true
    )
    noException should be thrownBy w.sweep().unsafeRunSync()

  it should "flush even when the leader's decide pass throws" in:
    var flushed = 0
    val w       = new AutoscaleWiring(
      cfg,
      views = () => throw new RuntimeException("store down"),
      flushLocal = () => flushed += 1,
      purge = () => (),
      scale = _ => IO.pure(Right(())),
      isLeader = () => true
    )
    an[RuntimeException] should be thrownBy w.sweep().unsafeRunSync()
    flushed shouldBe 1

  it should "re-evaluate the leader gate on every run, not just once when sweep() is constructed" in:
    var leader  = false
    var applied = List.empty[AutoscaleAction]
    val w       = new AutoscaleWiring(
      cfg,
      views = () => List(hotView),
      flushLocal = () => (),
      purge = () => (),
      scale = a => IO { applied = applied :+ a; Right(()) },
      isLeader = () => leader
    )
    val s = w.sweep()
    s.unsafeRunSync() // not leader yet: no decision
    applied shouldBe Nil
    leader = true
    s.unsafeRunSync() // same bound IO, now leader: must decide fresh
    applied shouldBe List(AutoscaleAction.ScaleOut(poolKey, 2, RoleDistribution(0, 2, 0)))

  it should "survive a scale that throws synchronously and still count the failure toward backoff" in:
    val w = new AutoscaleWiring(
      cfg.copy(failureBackoffSweeps = 2, scaleOutCooldownSec = 0),
      views = () => List(hotView),
      flushLocal = () => (),
      purge = () => (),
      scale = _ => throw new RuntimeException("boom-sync"),
      isLeader = () => true
    )
    noException should be thrownBy w.sweep().unsafeRunSync() // fail 1
    noException should be thrownBy w.sweep().unsafeRunSync() // fail 2
    noException should be thrownBy w.sweep().unsafeRunSync() // fail 3 -> backoff starts
    w.backoffForTest.get(poolKey) shouldBe Some(2)

  it should "reset the failure streak after a success" in:
    var calls = 0
    val w     = new AutoscaleWiring(
      cfg.copy(failureBackoffSweeps = 5, scaleOutCooldownSec = 0),
      views = () => List(hotView),
      flushLocal = () => (),
      purge = () => (),
      scale = _ =>
        IO {
          calls += 1
          if calls % 3 == 0 then Right(()) else Left("boom")
        },
      isLeader = () => true
    )
    (1 to 6).foreach(_ => w.sweep().unsafeRunSync())
    // Two failures then a success on every third sweep: the counter never
    // reaches 3, so no pool ever enters backoff.
    calls shouldBe 6
    w.backoffForTest.isEmpty shouldBe true

  it should "scale several pools side by side, at most MaxInParallel at a time, booking each" in:
    val keys     = (1 to 10).map(i => PoolKey("t", "db", s"p$i")).toList
    val inFlight = new java.util.concurrent.atomic.AtomicInteger(0)
    val most     = new java.util.concurrent.atomic.AtomicInteger(0)
    val w        = new AutoscaleWiring(
      cfg,
      views = () => keys.map(k => hotView.copy(key = k)),
      flushLocal = () => (),
      purge = () => (),
      scale = a =>
        IO(most.accumulateAndGet(inFlight.incrementAndGet(), math.max)) *>
          IO.sleep(scala.concurrent.duration.DurationInt(300).millis) *>
          IO(inFlight.decrementAndGet()) *> IO.defer {
            a match
              case AutoscaleAction.ScaleOut(k, _, _) if k.pool == "p1" => IO.pure(Left("boom"))
              case AutoscaleAction.ScaleOut(k, _, _) if k.pool == "p2" =>
                IO.raiseError(new ai.starlake.quack.ondemand.PoolSupervisor.PoolBusy(k, "test"))
              case _ => IO.pure(Right(()))
          },
      isLeader = () => true
    )
    w.sweep().unsafeRunSync()
    most.get shouldBe ai.starlake.quack.ondemand.PoolSupervisor.MaxInParallel
    // The failure is booked for its pool alone, and the busy pool is decided again next sweep.
    w.failuresForTest shouldBe Map(keys.head -> 1)
    w.stateForTest.contains(keys(1)) shouldBe false
    keys.drop(2).foreach(k => w.stateForTest.contains(k) shouldBe true)

  "servedElsewhere" should "name the pools another release serves, not those it only has rows of" in:
    val sup = new PoolSupervisor(
      new StubQuackBackend(tokenFor = StubQuackBackend.PerNodeToken),
      new NodeLoadTracker(),
      new InMemoryControlPlaneStore()
    )
    sup.createTenant(Tenant("acme")).unsafeRunSync()
    sup
      .createTenantDb("acme", "default", TenantDbKind.InMemory, Map.empty, "", writerTrusted = true)
      .unsafeRunSync()
    val key = PoolKey("acme", "acme_default", "sales")
    val one = RoleDistribution(0, 0, 1)
    sup.createPool(key, one).unsafeRunSync()
    def elsewhere(serving: RoleDistribution) =
      val others = Map(sup.poolId(key).get -> OtherServing(serving, Set("n"), one, true))
      AutoscaleWiringSupport.servedElsewhere(sup, others)
    elsewhere(one) shouldBe Set(key)
    elsewhere(RoleDistribution(0, 0, 0)) shouldBe empty

  // The disabled fiber completes instead of looping. Main keys the PoolLoadStats
  // sink off the same flag, because this sweep is the sink's sole drainer.
  "fiber" should "start no loop when autoscale is disabled" in:
    var flushed = 0
    val w       = new AutoscaleWiring(
      cfg.copy(enabled = false),
      views = () => List(hotView),
      flushLocal = () => flushed += 1,
      purge = () => (),
      scale = _ => IO.pure(Right(())),
      isLeader = () => true
    )
    w.fiber.flatMap(_.join).unsafeRunSync().isSuccess shouldBe true
    flushed shouldBe 0

  it should "take no decision for a pool another release serves, and say so once per change" in:
    var applied = 0
    var held    = Set(poolKey)
    var reads   = 0
    val w       = new AutoscaleWiring(
      cfg.copy(scaleOutCooldownSec = 0),
      views = () => List(hotView),
      flushLocal = () => (),
      purge = () => (),
      scale = _ => IO { applied += 1; Right(()) },
      isLeader = () => true,
      servedElsewhere = () => { reads += 1; held }
    )
    val (_, events) = ai.starlake.quack.ondemand.runtime.testkit.LogCapture
      .logged(classOf[AutoscaleWiring].getName) {
        w.sweep().unsafeRunSync()
        w.sweep().unsafeRunSync()
      }
    (applied, reads) shouldBe (0, 2)
    val said = events.filter(_.getFormattedMessage.contains("paused"))
    said.map(e =>
      (e.getLevel.toString, e.getFormattedMessage.contains("stop its servers or delete its pods"))
    ) shouldBe
      List(("WARN", true))
    held = Set.empty
    w.sweep().unsafeRunSync()
    applied shouldBe 1
    w.pausedForTest shouldBe empty

  it should "take no decision while presence is not settled" in:
    var applied = 0
    var settled = false
    val w       = new AutoscaleWiring(
      cfg,
      views = () => List(hotView),
      flushLocal = () => (),
      purge = () => (),
      scale = _ => IO { applied += 1; Right(()) },
      isLeader = () => true,
      presenceSettled = () => settled
    )
    w.sweep().unsafeRunSync()
    applied shouldBe 0
    settled = true
    w.sweep().unsafeRunSync()
    applied shouldBe 1
