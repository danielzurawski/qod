package ai.starlake.quack.boot

import cats.effect.IO
import cats.syntax.all.*
import cats.effect.unsafe.implicits.global
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import ai.starlake.quack.ondemand.runtime.testkit.LogCapture
import ch.qos.logback.classic.Level
import ch.qos.logback.classic.spi.ILoggingEvent
import io.micrometer.core.instrument.simple.SimpleMeterRegistry

import java.util.concurrent.CountDownLatch
import java.util.concurrent.atomic.{AtomicInteger, AtomicReference}
import scala.collection.mutable.ListBuffer
import scala.concurrent.duration.DurationInt

/** The leader's duties run in one order: serve provisioning after the supervisor has loaded the
  * store, and before DuckLake init, pod discovery and reconcile, so what it creates is initialized
  * and spawned in the same boot. The runner runs them once per leadership term and opens the
  * reconcile gate when the steps before reconcile have completed.
  */
class LeaderDutiesSpec extends AnyFlatSpec with Matchers:

  "LeaderDuties" should "run serve provisioning after restore and before reconcile" in {
    val ran                          = ListBuffer.empty[String]
    def duty(name: String): IO[Unit] = IO(ran += name).void
    val duties                       = LeaderDuties.inOrder(
      bootstrap = duty("bootstrap"),
      restoreMark = duty("restoreMark").as(7L),
      restore = mark => duty(s"restore since $mark").as(true),
      provision = duty("provision"),
      planDuckLakeInit = duty("planDuckLakeInit"),
      initDuckLake = _ => duty("initDuckLake"),
      discover = duty("discover"),
      reconcile = duty("reconcile"),
      seedRevoked = duty("seedRevoked")
    )
    (duties.prerequisites ++ duties.afterPrerequisites).traverse_(_.run(() => true)).unsafeRunSync()
    ran.toList shouldBe List(
      "bootstrap",
      "restoreMark",
      "restore since 7",
      "provision",
      "planDuckLakeInit",
      "initDuckLake",
      "discover",
      "reconcile",
      "seedRevoked"
    )
  }

  it should "stop the prerequisites at a restore that could not run now" in {
    val ran                          = ListBuffer.empty[String]
    def duty(name: String): IO[Unit] = IO(ran += name).void
    val duties                       = LeaderDuties.inOrder(
      bootstrap = duty("bootstrap"),
      restoreMark = duty("restoreMark").as(7L),
      restore = mark => duty(s"restore since $mark").as(false),
      provision = duty("provision"),
      planDuckLakeInit = duty("planDuckLakeInit"),
      initDuckLake = _ => duty("initDuckLake"),
      discover = duty("discover"),
      reconcile = duty("reconcile"),
      seedRevoked = duty("seedRevoked")
    )
    duties.prerequisites.traverse_(_.run(() => true)).attempt.unsafeRunSync().isLeft shouldBe true
    ran.toList shouldBe List("bootstrap", "restoreMark", "restore since 7")
  }

  "LeaderDutiesRunner.beforeServe" should "run the duties of a single manager before it serves" in {
    val runner = LeaderDutiesRunner.singleManager
    val ran    = new Steps
    val sync   = new AtomicInteger
    runner
      .beforeServe(duties = ran.duties, replicaSync = IO(sync.incrementAndGet()).void)
      .unsafeRunSync()
    (ran.prerequisites.get, ran.afterPrerequisites.get, sync.get) shouldBe (1, 1, 0)
    runner.reconcileMayRun shouldBe true
  }

  it should "only sync an HA replica that leads, whose duties run on the first refresh tick" in {
    val runner = LeaderDutiesRunner.highlyAvailable(() => Some(1L), new LeaderWake)
    val ran    = new Steps
    val sync   = new AtomicInteger
    runner
      .beforeServe(duties = ran.duties, replicaSync = IO(sync.incrementAndGet()).void)
      .unsafeRunSync()
    (ran.prerequisites.get, sync.get, runner.reconcileMayRun) shouldBe (0, 1, false)
    val ticks = new AtomicInteger
    runner
      .refreshLoop(
        duties = ran.duties,
        refresh = tick(ticks),
        period = 1.hour
      )
      .background
      .use(_ =>
        IO.blocking {
          awaitTicks(ticks, 1)
          (ran.prerequisites.get, ran.afterPrerequisites.get, runner.reconcileMayRun) shouldBe (
            1,
            1,
            true
          )
        }
      )
      .unsafeRunSync()
  }

  "LeaderDutiesRunner.refreshLoop" should "run the duties once, after a follower is promoted" in {
    val term   = new AtomicReference[Option[Long]](None)
    val runner = LeaderDutiesRunner.highlyAvailable(() => term.get, new LeaderWake)
    val ran    = new Steps
    val ticks  = new AtomicInteger
    refreshing(runner, ran.duties, ticks) {
      awaitTicks(ticks, 3)
      ran.afterPrerequisites.get shouldBe 0
      runner.reconcileMayRun shouldBe false
      term.set(Some(1L))
      awaitTicks(ticks, ticks.get + 3)
      (ran.prerequisites.get, ran.afterPrerequisites.get, runner.reconcileMayRun) shouldBe
        (1, 1, true)
    }
  }

  it should "run the duties again when the replica leads again after a demotion" in {
    val term   = new AtomicReference[Option[Long]](Some(1L))
    val runner = LeaderDutiesRunner.highlyAvailable(() => term.get, new LeaderWake)
    val ran    = new Steps
    val ticks  = new AtomicInteger
    refreshing(runner, ran.duties, ticks) {
      awaitTicks(ticks, 2)
      term.set(None)
      awaitTicks(ticks, ticks.get + 2)
      runner.reconcileMayRun shouldBe false
      term.set(Some(2L))
      awaitTicks(ticks, ticks.get + 2)
      (ran.prerequisites.get, ran.afterPrerequisites.get) shouldBe (2, 2)
    }
  }

  it should "run the duties again when the lock is lost and won back between two ticks" in {
    val term   = new AtomicReference[Option[Long]](Some(1L))
    val runner = LeaderDutiesRunner.highlyAvailable(() => term.get, new LeaderWake)
    val ran    = new Steps
    val ticks  = new AtomicInteger
    refreshing(runner, ran.duties, ticks) {
      awaitTicks(ticks, 2)
      term.set(Some(2L))
      awaitTicks(ticks, ticks.get + 2)
      (ran.prerequisites.get, ran.afterPrerequisites.get) shouldBe (2, 2)
    }
  }

  it should "start no later duty once the replica is demoted during the DuckLake init" in {
    val term        = new AtomicReference[Option[Long]](Some(1L))
    val runner      = LeaderDutiesRunner.highlyAvailable(() => term.get, new LeaderWake)
    val steps       = new CountedSteps(holdAt = "initDuckLake")
    val ticks       = new AtomicInteger
    val (_, events) = LogCapture.logged(classOf[LeaderDutiesRunner].getName)(
      try
        refreshing(runner, steps.duties, ticks) {
          await("the DuckLake init to be held")(steps.entered.getCount == 0)
          term.set(None) // the coordinator's tick lost the lock while the init ran
          val before = ticks.get
          steps.release.countDown()
          // The run in flight ends, then one more tick, a follower's, runs nothing.
          awaitTicks(ticks, before + 2)
          steps.counts shouldBe Map(
            "bootstrap"        -> 1,
            "restore"          -> 1,
            "provision"        -> 1,
            "planDuckLakeInit" -> 1,
            "initDuckLake"     -> 1
          )
          runner.reconcileMayRun shouldBe false
          // Promoted again: a new term runs every duty, from the first.
          term.set(Some(2L))
          await("term 2's duties")(steps.count("seedRevoked") == 1)
          steps.counts shouldBe Map(
            "bootstrap"        -> 2,
            "restore"          -> 2,
            "provision"        -> 2,
            "planDuckLakeInit" -> 2,
            "initDuckLake"     -> 2,
            "discover"         -> 1,
            "reconcile"        -> 1,
            "seedRevoked"      -> 1
          )
          runner.reconcileMayRun shouldBe true
        }
      finally steps.release.countDown()
    )
    runnerLines(events).filter(_._2.contains("ended")) shouldBe List(
      Level.INFO -> ("ha: term 1 ended while its leader duties ran; the leader duty 'discover' " +
        "and the ones after it did not start")
    )
  }

  it should "start no later duty of a term lost and won back during a prerequisite" in {
    val term        = new AtomicReference[Option[Long]](Some(1L))
    val runner      = LeaderDutiesRunner.highlyAvailable(() => term.get, new LeaderWake)
    val steps       = new CountedSteps(holdAt = "provision")
    val ticks       = new AtomicInteger
    val (_, events) = LogCapture.logged(classOf[LeaderDutiesRunner].getName)(
      try
        refreshing(runner, steps.duties, ticks) {
          await("provisioning to be held")(steps.entered.getCount == 0)
          term.set(Some(2L))
          steps.release.countDown()
          await("term 2's duties")(steps.count("seedRevoked") == 1)
          // Term 1 stopped after provision; term 2 ran every duty once.
          steps.counts shouldBe Map(
            "bootstrap"        -> 2,
            "restore"          -> 2,
            "provision"        -> 2,
            "planDuckLakeInit" -> 1,
            "initDuckLake"     -> 1,
            "discover"         -> 1,
            "reconcile"        -> 1,
            "seedRevoked"      -> 1
          )
          runner.reconcileMayRun shouldBe true
        }
      finally steps.release.countDown()
    )
    runnerLines(events).filter(_._2.contains("ended")).map(_._2) shouldBe List(
      "ha: term 1 ended while its leader duties ran; the leader duty 'planDuckLakeInit' and the " +
        "ones after it did not start"
    )
  }

  it should "hand the DuckLake init the run's term check" in {
    val term   = new AtomicReference[Option[Long]](Some(1L))
    val runner = LeaderDutiesRunner.highlyAvailable(() => term.get, new LeaderWake)
    val seen   = new java.util.concurrent.ConcurrentLinkedQueue[Boolean]
    val ticks  = new AtomicInteger
    val duties = LeaderDuties.inOrder(
      bootstrap = IO.unit,
      restoreMark = IO.pure(0L),
      restore = _ => IO.pure(true),
      provision = IO.unit,
      planDuckLakeInit = IO.unit,
      initDuckLake = inTerm =>
        IO {
          seen.add(inTerm())
          term.set(None)
          seen.add(inTerm())
        }.void,
      discover = IO.unit,
      reconcile = IO.unit,
      seedRevoked = IO.unit
    )
    refreshing(runner, duties, ticks) {
      await("the init to read its term check twice")(seen.size == 2)
    }
    seen.toArray.toList shouldBe List(true, false)
  }

  it should "open the reconcile gate once the prerequisites completed, not before" in {
    val term     = new AtomicReference[Option[Long]](Some(1L))
    val runner   = LeaderDutiesRunner.highlyAvailable(() => term.get, new LeaderWake)
    val started  = new AtomicInteger
    val releases = Vector.fill(2)(new CountDownLatch(1))
    def blocking(step: Int): IO[Unit] = IO.defer {
      started.incrementAndGet()
      IO.interruptible(releases(step).await())
    }
    val duties = twoSteps(prerequisites = blocking(0), afterPrerequisites = blocking(1))
    val ticks  = new AtomicInteger
    refreshing(runner, duties, ticks) {
      await("the prerequisites to start")(started.get == 1)
      runner.reconcileMayRun shouldBe false
      releases(0).countDown()
      await("the steps from reconcile to start")(started.get == 2)
      runner.reconcileMayRun shouldBe true
      releases(1).countDown()
      awaitTicks(ticks, 1)
      runner.reconcileMayRun shouldBe true
    }
  }

  it should "keep the reconcile gate open and retry only the later steps when they fail" in {
    val runner   = LeaderDutiesRunner.highlyAvailable(() => Some(1L), new LeaderWake)
    val prereqs  = new AtomicInteger
    val attempts = new AtomicInteger
    val duties   = twoSteps(
      prerequisites = IO(prereqs.incrementAndGet()).void,
      afterPrerequisites = IO {
        if attempts.incrementAndGet() == 1 then throw new RuntimeException("reconcile failed")
      }
    )
    val ticks = new AtomicInteger
    runner
      .refreshLoop(
        duties = duties,
        refresh = tick(ticks),
        period = 5.millis
      )
      .background
      .use(_ =>
        IO.blocking {
          awaitTicks(ticks, 1)
          runner.reconcileMayRun shouldBe true
          awaitTicks(ticks, 4)
          (prereqs.get, attempts.get) shouldBe (1, 2)
        }
      )
      .unsafeRunSync()
  }

  it should "keep the reconcile gate closed while the prerequisites fail, and retry them" in {
    val runner   = LeaderDutiesRunner.highlyAvailable(() => Some(1L), new LeaderWake)
    val failing  = new java.util.concurrent.atomic.AtomicBoolean(true)
    val attempts = new AtomicInteger
    val duties   = twoSteps(
      prerequisites = IO {
        attempts.incrementAndGet()
        if failing.get then throw new RuntimeException("discovery failed")
      },
      afterPrerequisites = IO.unit
    )
    val ticks = new AtomicInteger
    runner
      .refreshLoop(
        duties = duties,
        refresh = tick(ticks),
        period = 5.millis
      )
      .background
      .use(_ =>
        IO.blocking {
          awaitTicks(ticks, 3)
          (attempts.get >= 3, runner.reconcileMayRun) shouldBe (true, false)
          failing.set(false)
          awaitTicks(ticks, ticks.get + 2)
          runner.reconcileMayRun shouldBe true
        }
      )
      .unsafeRunSync()
  }

  it should "resume a retry tick at the restore with the term's mark, met by a refresh restore" in {
    val runner     = LeaderDutiesRunner.highlyAvailable(() => Some(1L), new LeaderWake)
    val restores   = new RestoreClock
    val bootstraps = new AtomicInteger
    val provisions = new AtomicInteger
    val duties     = LeaderDuties.inOrder(
      bootstrap = IO(bootstraps.incrementAndGet()).void,
      restoreMark = restores.restoreMark,
      restore = restores.dutyRestore,
      provision = IO(provisions.incrementAndGet()).void,
      planDuckLakeInit = IO.unit,
      initDuckLake = _ => IO.unit,
      discover = IO.unit,
      reconcile = IO.unit,
      seedRevoked = IO.unit
    )
    // Each tick's refresh completes a restore after the duties: what can succeed between ticks.
    val stepped = new SteppedRefresh(beforePark = () => restores.refreshRestore())
    stepped.run(runner, duties) {
      stepped.awaitTicks(1)
      // Tick 1: bootstrap took mark 1, the duty's restore timed out; the refresh then restored.
      (bootstraps.get, restores.marks, runner.reconcileMayRun) shouldBe (1, List(1L), false)
      stepped.release(1)
      stepped.awaitTicks(2)
      // Tick 2 resumed at the restore with mark 1, which the refresh's restore met.
      (bootstraps.get, restores.marks, provisions.get, runner.reconcileMayRun) shouldBe
        (1, List(1L, 1L), 1, true)
    }
  }

  it should "start a new term's prerequisites over from bootstrap, with a new mark" in {
    val term       = new AtomicReference[Option[Long]](Some(1L))
    val runner     = LeaderDutiesRunner.highlyAvailable(() => term.get, new LeaderWake)
    val restores   = new RestoreClock
    val bootstraps = new AtomicInteger
    val duties     = LeaderDuties.inOrder(
      bootstrap = IO(bootstraps.incrementAndGet()).void,
      restoreMark = restores.restoreMark,
      restore = restores.dutyRestore,
      provision = IO.unit,
      planDuckLakeInit = IO.unit,
      initDuckLake = _ => IO.unit,
      discover = IO.unit,
      reconcile = IO.unit,
      seedRevoked = IO.unit
    )
    val stepped = new SteppedRefresh(beforePark = () => restores.refreshRestore())
    stepped.run(runner, duties) {
      stepped.awaitTicks(1) // term 1: mark 1, restore timed out; the refresh restored (2)
      term.set(Some(2L))
      stepped.release(1)
      stepped.awaitTicks(2) // term 2: bootstrap again, mark 3; the refresh's restore was before it
      (bootstraps.get, restores.marks, runner.reconcileMayRun) shouldBe (2, List(1L, 3L), false)
      stepped.release(1)
      stepped.awaitTicks(3) // term 2 resumes at the restore with mark 3, met by the refresh's (4)
      (bootstraps.get, restores.marks, runner.reconcileMayRun) shouldBe
        (2, List(1L, 3L, 3L), true)
    }
  }

  it should "resume after the prerequisites that completed when a later one fails" in {
    val runner = LeaderDutiesRunner.highlyAvailable(() => Some(1L), new LeaderWake)
    val ran    = new java.util.concurrent.ConcurrentHashMap[String, AtomicInteger]
    def count(step: String): Int =
      ran.computeIfAbsent(step, _ => new AtomicInteger).incrementAndGet()
    def counted(step: String): Int = Option(ran.get(step)).fold(0)(_.get)
    val duties                     = LeaderDuties.inOrder(
      bootstrap = IO(count("bootstrap")).void,
      restoreMark = IO(count("restoreMark")).map(_.toLong),
      restore = _ => IO(count("restore")).as(true),
      provision = IO(count("provision")).void,
      planDuckLakeInit = IO(count("planDuckLakeInit")).flatMap(n =>
        IO.raiseWhen(n == 1)(new RuntimeException("cache read failed"))
      ),
      initDuckLake = _ => IO(count("initDuckLake")).void,
      discover = IO.unit,
      reconcile = IO.unit,
      seedRevoked = IO.unit
    )
    val stepped = new SteppedRefresh
    stepped.run(runner, duties) {
      stepped.awaitTicks(1)
      runner.reconcileMayRun shouldBe false
      stepped.release(1)
      stepped.awaitTicks(2)
      runner.reconcileMayRun shouldBe true
      List("bootstrap", "restoreMark", "restore", "provision", "planDuckLakeInit", "initDuckLake")
        .map(counted) shouldBe List(1, 1, 1, 1, 2, 1)
    }
  }

  "LeaderDutiesRunner.refreshLoop with a wake" should
    "run a promoted replica's duties at once, without waiting for the refresh period" in {
      val term   = new AtomicReference[Option[Long]](None)
      val wake   = new LeaderWake
      val runner = LeaderDutiesRunner.highlyAvailable(() => term.get, wake)
      val ran    = new Steps
      val ticks  = new AtomicInteger
      runner
        .refreshLoop(duties = ran.duties, refresh = tick(ticks), period = 1.hour)
        .background
        .use(_ =>
          IO.blocking {
            awaitTicks(ticks, 1) // the follower's first tick ran nothing; the next is an hour away
            ran.prerequisites.get shouldBe 0
            term.set(Some(1L)) // the coordinator's tick won the lock ...
            wake.signal()      // ... and signals the wake
            await("the new term's duties")(ran.afterPrerequisites.get == 1)
            (ran.prerequisites.get, runner.reconcileMayRun) shouldBe (1, true)
          }
        )
        .unsafeRunSync()
    }

  it should "run once more after a run during which the lock was won, however many wakes came" in {
    val term   = new AtomicReference[Option[Long]](Some(1L))
    val wake   = new LeaderWake
    val runner = LeaderDutiesRunner.highlyAvailable(() => term.get, wake)
    val steps  = new CountedSteps(holdAt = "provision")
    val ticks  = new AtomicInteger
    try
      runner
        .refreshLoop(duties = steps.duties, refresh = tick(ticks), period = 1.hour)
        .background
        .use(_ =>
          IO.blocking {
            await("provisioning to be held")(steps.entered.getCount == 0)
            term.set(Some(2L)) // lost and won back while term 1's run is held
            (1 to 3).foreach(_ => wake.signal())
            steps.release.countDown()
            await("term 2's duties")(steps.count("seedRevoked") == 1)
            awaitTicks(ticks, 2)
            // The three wakes coalesced into one more tick: a fourth would mean they stacked.
            // Nothing signals that no tick comes, so this one check waits a fixed 300 ms.
            Thread.sleep(300)
            (ticks.get, steps.count("bootstrap")) shouldBe (2, 2)
          }
        )
        .unsafeRunSync()
    finally steps.release.countDown()
  }

  "LeaderDutiesRunner.bindMetrics" should
    "read reconcile waiting while a prerequisite of the term runs, and not once it completed" in {
      val term     = new AtomicReference[Option[Long]](Some(4L))
      val runner   = LeaderDutiesRunner.highlyAvailable(() => term.get, new LeaderWake)
      val registry = new SimpleMeterRegistry
      runner.bindMetrics(registry)
      def waiting  = registry.get(LeaderDutiesRunner.ReconcileWaitingMetric).gauge().value()
      def termRead = registry.get(LeaderDutiesRunner.LeaderTermMetric).gauge().value()
      val steps    = new CountedSteps(holdAt = "provision")
      val ticks    = new AtomicInteger
      try
        runner
          .refreshLoop(duties = steps.duties, refresh = tick(ticks), period = 1.hour)
          .background
          .use(_ =>
            IO.blocking {
              await("provisioning to be held")(steps.entered.getCount == 0)
              (waiting, termRead) shouldBe (1.0, 4.0)
              steps.release.countDown()
              await("the reconcile gate to open")(runner.reconcileMayRun)
              (waiting, termRead) shouldBe (0.0, 4.0)
              term.set(None) // demoted: a follower waits for nothing and holds no term
              (waiting, termRead) shouldBe (0.0, 0.0)
            }
          )
          .unsafeRunSync()
      finally steps.release.countDown()
    }

  it should "read 0 on a follower, and on a single manager once its duties ran" in {
    val follower = LeaderDutiesRunner.highlyAvailable(() => None, new LeaderWake)
    val single   = LeaderDutiesRunner.singleManager
    val regF     = new SimpleMeterRegistry
    val regS     = new SimpleMeterRegistry
    follower.bindMetrics(regF)
    single.bindMetrics(regS)
    def read(r: SimpleMeterRegistry) =
      (
        r.get(LeaderDutiesRunner.ReconcileWaitingMetric).gauge().value(),
        r.get(LeaderDutiesRunner.LeaderTermMetric).gauge().value()
      )
    read(regF) shouldBe (0.0, 0.0)
    read(regS) shouldBe (1.0, 1.0)
    single.beforeServe(duties = new Steps().duties, replicaSync = IO.unit).unsafeRunSync()
    read(regS) shouldBe (0.0, 1.0)
  }

  "LeaderDutiesRunner logging" should
    "log the first failed tick as an error, then warn, and an error every tenth tick" in {
      val n       = LeaderDutiesRunner.StalledAfterTicks
      val runner  = LeaderDutiesRunner.highlyAvailable(() => Some(3L), new LeaderWake)
      val stepped = new SteppedRefresh
      val duties  =
        failingAt(planDuckLakeInit = IO.raiseError(new RuntimeException("cache read failed")))

      val (_, events) = LogCapture.logged(classOf[LeaderDutiesRunner].getName)(
        stepped.run(runner, duties)(stepped.awaitFailedTicks(n + 1))
      )
      val lines = runnerLines(events)
      // The first failed tick of the term is an ERROR, once: the default level hides a WARN.
      lines.head._1 shouldBe Level.ERROR
      lines.head._2 should include("(tick 1)")
      lines.slice(1, n - 1).map(_._1).distinct shouldBe List(Level.WARN)
      lines.take(n - 1).foreach { case (_, msg) =>
        msg should (
          include("'planDuckLakeInit'") and include("term 3") and include("cache read failed")
        )
      }
      lines.take(n - 1).map(_._2).distinct.size shouldBe n - 1
      lines(n - 1)._1 shouldBe Level.ERROR
      lines(n - 1)._2 should (
        include("'planDuckLakeInit'") and include("term 3") and include(s"$n consecutive ticks")
      )
      lines(n)._1 shouldBe Level.WARN
    }

  it should "log once at info when the prerequisites complete after failed ticks" in {
    val runner  = LeaderDutiesRunner.highlyAvailable(() => Some(1L), new LeaderWake)
    val failing = new java.util.concurrent.atomic.AtomicBoolean(true)
    val stepped = new SteppedRefresh

    val (_, events) = LogCapture.logged(classOf[LeaderDutiesRunner].getName)(
      stepped.run(runner, failingAt(restore = IO(!failing.get))) {
        stepped.awaitFailedTicks(3)
        failing.set(false)
        stepped.release(1)
        stepped.awaitTicks(4)
        runner.reconcileMayRun shouldBe true
        stepped.release(2)
        stepped.awaitTicks(6)
      }
    )
    val lines = runnerLines(events)
    lines.map(_._1) shouldBe List(Level.ERROR, Level.WARN, Level.WARN, Level.INFO)
    lines.filter(_._1 == Level.INFO).map(_._2) shouldBe List(
      "ha: reconcile open in term 1 after 3 failed ticks of the leader duties"
    )
  }

  it should "count the failed ticks of each term on their own" in {
    val n       = LeaderDutiesRunner.StalledAfterTicks
    val term    = new AtomicReference[Option[Long]](Some(1L))
    val runner  = LeaderDutiesRunner.highlyAvailable(() => term.get, new LeaderWake)
    val stepped = new SteppedRefresh
    val duties  =
      failingAt(planDuckLakeInit = IO.raiseError(new RuntimeException("cache read failed")))

    val (_, events) = LogCapture.logged(classOf[LeaderDutiesRunner].getName)(
      stepped.run(runner, duties) {
        stepped.awaitFailedTicks(n - 1)
        term.set(Some(2L))
        stepped.awaitFailedTicks(2 * n - 1)
      }
    )
    val lines = runnerLines(events)
    // Each term's first failed tick is an ERROR; the rest WARN until the term's tenth.
    lines.zipWithIndex.collect { case ((Level.ERROR, msg), i) => (i, msg) }.map(_._1) shouldBe
      List(0, n - 1, 2 * n - 2)
    lines.head._2 should (include("term 1") and include("(tick 1)"))
    lines(n - 1)._2 should (include("term 2") and include("(tick 1)"))
    lines(2 * n - 2)._2 should (include("term 2") and include(s"$n consecutive ticks"))
  }

  it should "keep reconcile open while discovery fails on every tick, and warn without a stall" in {
    val n       = LeaderDutiesRunner.StalledAfterTicks
    val runner  = LeaderDutiesRunner.highlyAvailable(() => Some(2L), new LeaderWake)
    val stepped = new SteppedRefresh
    val duties  = failingAt(discover = IO.raiseError(new RuntimeException("pod list timed out")))

    val (_, events) = LogCapture.logged(classOf[LeaderDutiesRunner].getName)(
      stepped.run(runner, duties) {
        stepped.awaitFailedTicks(1)
        runner.reconcileMayRun shouldBe true
        stepped.awaitFailedTicks(n + 1)
        runner.reconcileMayRun shouldBe true
      }
    )
    val lines = runnerLines(events)
    lines.map(_._1).distinct shouldBe List(Level.WARN)
    lines.size shouldBe n + 1
    lines.head._2 should (include("'discover'") and include("term 2"))
  }

  /** The supervisor's restore order, controlled: the duty's own restore always times out (a local
    * mutation holds the versions lock), so it is met only by a restore the snapshot refresh
    * completed after the duty's mark, as `PoolSupervisor.tryRestoreSince` decides.
    */
  private final class RestoreClock:
    private val clock      = new java.util.concurrent.atomic.AtomicLong
    private val restoredAt = new java.util.concurrent.atomic.AtomicLong
    private val seen       = new java.util.concurrent.ConcurrentLinkedQueue[Long]

    /** The marks the duty's restore was handed, in order. */
    def marks: List[Long] = seen.toArray.toList.map(_.asInstanceOf[Long])

    def restoreMark: IO[Long] = IO(clock.incrementAndGet())

    def dutyRestore(mark: Long): IO[Boolean] = IO {
      seen.add(mark)
      restoredAt.get() > mark
    }

    /** A restore that reads the store now and completes, as the snapshot refresh runs. */
    def refreshRestore(): Unit = restoredAt.set(clock.incrementAndGet())

  /** Duties of one prerequisite step and one later step. */
  private def twoSteps(prerequisites: IO[Unit], afterPrerequisites: IO[Unit]): LeaderDuties =
    LeaderDuties(
      prerequisites = List(LeaderDuty.of("prerequisites", prerequisites)),
      afterPrerequisites = List(LeaderDuty.of("afterPrerequisites", afterPrerequisites))
    )

  /** Duties whose prerequisites fail at the step given a failing IO. */
  private def failingAt(
      restore: IO[Boolean] = IO.pure(true),
      planDuckLakeInit: IO[Unit] = IO.unit,
      discover: IO[Unit] = IO.unit
  ): LeaderDuties =
    LeaderDuties.inOrder(
      bootstrap = IO.unit,
      restoreMark = IO.pure(0L),
      restore = _ => restore,
      provision = IO.unit,
      planDuckLakeInit = planDuckLakeInit,
      initDuckLake = _ => IO.unit,
      discover = discover,
      reconcile = IO.unit,
      seedRevoked = IO.unit
    )

  private def runnerLines(events: List[ILoggingEvent]): List[(Level, String)] =
    events.map(e => (e.getLevel, e.getFormattedMessage)).filter(_._2.startsWith("ha: "))

  /** A refresh that parks the loop after each tick until the test releases it: `parked` counts the
    * ticks whose duties are done and logged, so the test knows how many ran.
    */
  private final class SteppedRefresh(beforePark: () => Unit = () => ()):
    private val permits = new java.util.concurrent.Semaphore(0)
    private val parked  = new AtomicInteger

    def run(runner: LeaderDutiesRunner, duties: LeaderDuties)(check: => Unit): Unit =
      runner
        .refreshLoop(
          duties = duties,
          refresh = IO.defer {
            beforePark()
            parked.incrementAndGet()
            IO.interruptible(permits.acquire())
          },
          period = 1.millis
        )
        .background
        .use(_ => IO.blocking(check))
        .unsafeRunSync()

    def release(ticks: Int): Unit = permits.release(ticks)

    def awaitTicks(n: Int): Unit = await(s"$n ticks")(parked.get >= n)

    /** Lets the loop run, one tick at a time, until `n` ticks are done. */
    def awaitFailedTicks(n: Int): Unit =
      while parked.get < n do
        val before = parked.get
        if before > 0 then release(1)
        awaitTicks(before + 1)

  /** The duties of [[LeaderDuties.inOrder]], each counting its runs; the run of `holdAt` that runs
    * first waits (bounded) for `release` once it has counted `entered` down.
    */
  private final class CountedSteps(holdAt: String):
    val entered     = new CountDownLatch(1)
    val release     = new CountDownLatch(1)
    private val ran = new java.util.concurrent.ConcurrentHashMap[String, AtomicInteger]

    def count(step: String): Int = Option(ran.get(step)).fold(0)(_.get)

    def counts: Map[String, Int] =
      import scala.jdk.CollectionConverters.*
      ran.asScala.view.mapValues(_.get).toMap

    private def step(name: String): IO[Unit] = IO.defer {
      val n = ran.computeIfAbsent(name, _ => new AtomicInteger).incrementAndGet()
      if name == holdAt && n == 1 then
        entered.countDown()
        IO.interruptible(release.await(10, java.util.concurrent.TimeUnit.SECONDS)).void
      else IO.unit
    }

    val duties: LeaderDuties = LeaderDuties.inOrder(
      bootstrap = step("bootstrap"),
      restoreMark = IO.pure(0L),
      restore = _ => step("restore").as(true),
      provision = step("provision"),
      planDuckLakeInit = step("planDuckLakeInit"),
      initDuckLake = _ => step("initDuckLake"),
      discover = step("discover"),
      reconcile = step("reconcile"),
      seedRevoked = step("seedRevoked")
    )

  /** Counts the runs of each part of the duties. */
  private final class Steps:
    val prerequisites      = new AtomicInteger
    val afterPrerequisites = new AtomicInteger
    val duties             = twoSteps(
      prerequisites = IO(prerequisites.incrementAndGet()).void,
      afterPrerequisites = IO(afterPrerequisites.incrementAndGet()).void
    )

  private def tick(ticks: AtomicInteger): IO[Unit] = IO(ticks.incrementAndGet()).void

  private def refreshing(runner: LeaderDutiesRunner, duties: LeaderDuties, ticks: AtomicInteger)(
      check: => Unit
  ): Unit =
    runner
      .refreshLoop(
        duties = duties,
        refresh = tick(ticks),
        period = 5.millis
      )
      .background
      .use(_ => IO.blocking(check))
      .unsafeRunSync()

  private def awaitTicks(ticks: AtomicInteger, n: Int): Unit =
    await(s"$n refresh ticks")(ticks.get >= n)

  private def await(what: String)(cond: => Boolean): Unit =
    val deadlineNs = System.nanoTime() + 10_000_000_000L
    while !cond && System.nanoTime() < deadlineNs do Thread.sleep(2)
    withClue(s"waited 10 s for $what: ")(cond shouldBe true)
