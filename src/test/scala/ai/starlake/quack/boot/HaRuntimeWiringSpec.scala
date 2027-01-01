package ai.starlake.quack.boot

import ai.starlake.quack.ondemand.ha.{HaCoordinator, LockSession}
import ai.starlake.quack.ondemand.runtime.QodNodeBinary
import cats.effect.{Deferred, IO, Resource}
import cats.effect.std.Queue
import cats.effect.unsafe.implicits.global
import cats.syntax.all.*
import io.zonky.test.db.postgres.embedded.EmbeddedPostgres
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.util.UUID
import java.util.concurrent.{CountDownLatch, TimeUnit}
import java.util.concurrent.atomic.AtomicInteger
import scala.concurrent.duration.*
import scala.util.Using

/** Exercises the composition Main uses, with real advisory locks and only the supervisor work
  * stubbed. In particular, the tests never select a runner, construct its duties, or supply their
  * own reconcile gate or promotion wake.
  */
class HaRuntimeWiringSpec extends AnyFlatSpec with Matchers:

  "HaRuntimeWiring" should "promote a follower and reread the reconcile gate on every pass" in
    postgres
      .use { pg =>
        (replica(pg), replica(pg, holdPrerequisites = true, holdInitialization = true)).tupled
          .use { (first, follower) =>
            for
              _ <- first.runtime.beforeServe
              _ <- follower.runtime.beforeServe
              _ <- IO {
                first.coordinator.isLeader shouldBe true
                follower.coordinator.isLeader shouldBe false
                List(first, follower).foreach { r =>
                  r.sup.bootstraps.get shouldBe 0
                  r.sup.dutyReconciles.get shouldBe 0
                  r.sup.restores.get shouldBe 1
                  r.sup.seeds.get shouldBe 1
                }
              }
              _ <- (first.runtime.background *> follower.runtime.background).use { _ =>
                for
                  _ <- first.sup.awaitPurges(1)
                  _ <- follower.sup.awaitSeeds(2)
                  _ <- first.sup.pass.flatMap(allowed => IO(allowed shouldBe true))
                  _ <- follower.sup.pass.flatMap(allowed => IO(allowed shouldBe false))
                  _ <- IO {
                    first.sup.dutyReconciles.get shouldBe 1
                    first.sup.periodicReconciles.get shouldBe 1
                    follower.sup.bootstraps.get shouldBe 0
                    follower.sup.periodicReconciles.get shouldBe 0
                    follower.sup.purges.get shouldBe 0
                  }
                  _ <- first.demote
                  _ <- first.sup.pass.flatMap(allowed => IO(allowed shouldBe false))
                  // The production coordinator loop acquires the freed lock. The hour-long refresh
                  // period makes this depend on the production promotion wake, not a timer tick.
                  _ <- follower.sup.planStarted.get
                  _ <- IO(follower.coordinator.isLeader shouldBe true)
                  _ <- follower.sup.pass.flatMap(allowed => IO(allowed shouldBe false))
                  _ <- follower.sup.pass.flatMap(allowed => IO(allowed shouldBe false))
                  _ <- follower.sup.allowPlan.complete(())
                  _ <- follower.sup.initStarted.get
                  _ <- follower.sup.pass.flatMap(allowed => IO(allowed shouldBe true))
                  _ <- follower.sup.pass.flatMap(allowed => IO(allowed shouldBe true))
                  _ <- IO {
                    follower.sup.dutyReconciles.get shouldBe 0
                    follower.sup.periodicReconciles.get shouldBe 2
                  }
                  _ <- follower.sup.allowInit.complete(())
                  _ <- follower.sup.awaitPurges(1)
                  _ <- IO {
                    follower.sup.bootstraps.get shouldBe 1
                    follower.sup.dutyReconciles.get shouldBe 1
                    follower.sup.restores.get shouldBe 3
                    follower.sup.seeds.get shouldBe 4
                  }
                  _ <- follower.demote
                  _ <- follower.sup.pass.flatMap(allowed => IO(allowed shouldBe false))
                  _ <- follower.sup.pass.flatMap(allowed => IO(allowed shouldBe false))
                  _ <- IO {
                    first.sup.periodicReconciles.get shouldBe 1
                    follower.sup.periodicReconciles.get shouldBe 2
                  }
                yield ()
              }
              _ <- IO {
                first.sup.loopCancellations.get shouldBe 1
                follower.sup.loopCancellations.get shouldBe 1
              }
            yield ()
          }
          .timeout(15.seconds)
      }
      .unsafeRunSync()

  it should "keep refreshing a follower after a failed cache restore without running leader duties" in
    postgres
      .use { pg =>
        (replica(pg), replica(pg, refreshPeriod = 20.millis)).tupled
          .use { (first, follower) =>
            for
              _ <- first.runtime.beforeServe
              _ <- follower.runtime.beforeServe
              _ <- IO(follower.sup.restoreFailures.set(1))
              _ <- (first.runtime.background *> follower.runtime.background).use { _ =>
                for
                  _ <- first.sup.awaitPurges(1)
                  _ <- follower.sup.awaitRestores(3)
                  _ <- follower.sup.awaitSeeds(2)
                  _ <- follower.sup.pass.flatMap(allowed => IO(allowed shouldBe false))
                  _ <- IO {
                    first.coordinator.isLeader shouldBe true
                    follower.coordinator.isLeader shouldBe false
                    follower.sup.bootstraps.get shouldBe 0
                    follower.sup.dutyReconciles.get shouldBe 0
                    follower.sup.purges.get shouldBe 0
                    follower.sup.restoreFailures.get shouldBe 0
                  }
                yield ()
              }
            yield ()
          }
          .timeout(15.seconds)
      }
      .unsafeRunSync()

  it should "run the duties on its release's node leader, and the purge on the manager leader only" in
    postgres
      .use { pg =>
        (replica(pg), replica(pg, nodeProtocol = 9001)).tupled
          .use { (manager, release) =>
            for
              _ <- manager.runtime.beforeServe
              _ <- release.runtime.beforeServe
              _ <- IO {
                release.coordinator.isLeader shouldBe false
                release.coordinator.leadsNodes shouldBe true
              }
              _ <- release.runtime.background.use { _ =>
                for
                  _ <- release.sup.initStarted.get
                  _ <- release.sup.awaitSeeds(3)
                  _ <- release.sup.pass.flatMap(allowed => IO(allowed shouldBe true))
                  _ <- IO {
                    release.sup.bootstraps.get shouldBe 1
                    release.sup.dutyReconciles.get shouldBe 1
                    release.sup.purges.get shouldBe 0
                  }
                yield ()
              }
            yield ()
          }
          .timeout(15.seconds)
      }
      .unsafeRunSync()

  it should "stop the reconcile loop while the coordinator still renews its lock" in {
    // The coordinator dispatches a NOTIFY on its next tick, so a handled one proves its loop runs.
    val ticked = new CountDownLatch(1)
    postgres
      .use { pg =>
        (Deferred[IO, Unit], Deferred[IO, Unit], Deferred[IO, Unit]).tupled.flatMap {
          (passRunning, cancelStarted, finishCancel) =>
            // A pass in flight: its cancel ends only when the test lets it. The finalizer is
            // registered before the pass says it runs: a fiber canceled before its first step runs
            // no finalizer, so releasing before that would never start the cancel.
            val passInFlight: (() => Boolean) => IO[Unit] =
              _ =>
                (passRunning.complete(()) *> IO.never[Unit])
                  .onCancel(cancelStarted.complete(()).void *> finishCancel.get)
            replica(
              pg,
              handlers = Map(TickChannel -> HaCoordinator.Handler.Latest(_ => ticked.countDown())),
              reconcileLoop = Some(passInFlight)
            ).use { leader =>
              (for
                _       <- leader.runtime.beforeServe
                _       <- IO(leader.coordinator.isLeader shouldBe true)
                release <- leader.runtime.background.allocated.map(_._2)
                _       <- passRunning.get
                stopped <- release.start
                _       <- cancelStarted.get
                _       <- sendNotify(pg, TickChannel)
                handled <- IO.blocking(ticked.await(5, TimeUnit.SECONDS))
                _       <- IO {
                  withClue("the coordinator loop stopped before the reconcile loop: ") {
                    handled shouldBe true
                  }
                  leader.coordinator.isLeader shouldBe true
                }
                _ <- finishCancel.complete(())
                _ <- stopped.joinWithNever
              yield ()).guarantee(finishCancel.complete(()).void)
            }
        }
      }
      .timeout(15.seconds)
      .unsafeRunSync()
  }

  it should "complete single-manager duties before serving and leave periodic reconcile open" in
    (for
      sup <- StubSupervisor.create(holdPrerequisites = false, holdInitialization = false)
      wiring  = HaRuntimeWiring(_ => None)
      runtime = prepare(wiring, sup, 1.hour)
      _ <- runtime.beforeServe
      _ <- IO {
        sup.bootstraps.get shouldBe 1
        sup.dutyReconciles.get shouldBe 1
        sup.restores.get shouldBe 0
        sup.seeds.get shouldBe 1
      }
      _ <- runtime.background.use { _ =>
        sup.pass.flatMap(allowed => IO(allowed shouldBe true))
      }
      _ <- IO {
        sup.restores.get shouldBe 0
        sup.purges.get shouldBe 0
        sup.loopCancellations.get shouldBe 1
      }
    yield ()).timeout(5.seconds).unsafeRunSync()

  // The bundled PostgreSQL is isolated per test and never silently skipped for a missing local
  // service. The JDBC clients use TCP; no Unix-domain socket or external psql is needed.
  private def postgres: Resource[IO, EmbeddedPostgres] =
    Resource.make(
      IO.blocking(
        EmbeddedPostgres.builder().setServerConfig("unix_socket_directories", "").start()
      )
    )(pg => IO.blocking(pg.close()))

  private final case class Replica(
      coordinator: HaCoordinator,
      runtime: HaRuntimeWiring.Runtime,
      sup: StubSupervisor,
      demote: IO[Unit]
  )

  private def replica(
      pg: EmbeddedPostgres,
      holdPrerequisites: Boolean = false,
      holdInitialization: Boolean = false,
      refreshPeriod: FiniteDuration = 1.hour,
      handlers: Map[String, HaCoordinator.Handler] = Map.empty,
      reconcileLoop: Option[(() => Boolean) => IO[Unit]] = None,
      nodeProtocol: Int = QodNodeBinary.Protocol
  ): Resource[IO, Replica] =
    Resource
      .make(
        IO.blocking {
          val role = "qod_ha_" + UUID.randomUUID().toString.replace("-", "")
          Using.resource(pg.getPostgresDatabase.getConnection) { c =>
            Using.resource(c.createStatement())(_.execute(s"CREATE ROLE $role LOGIN"))
          }
          val wiring = HaRuntimeWiring(onAcquired =>
            Some(
              new HaCoordinator(
                pg.getJdbcUrl(role, "postgres"),
                role,
                "",
                LockSession(1),
                handlers = handlers,
                onAcquired = onAcquired,
                nodeProtocol = nodeProtocol
              )
            )
          )
          (wiring, role)
        }
      ) { (wiring, _) =>
        IO.blocking(wiring.coordinator.foreach(_.close()))
      }
      .evalMap { (wiring, role) =>
        StubSupervisor.create(holdPrerequisites, holdInitialization).map { sup =>
          Replica(
            wiring.coordinator.get,
            prepare(wiring, sup, refreshPeriod, reconcileLoop),
            sup,
            demote(pg, role, wiring.coordinator.get)
          )
        }
      }

  // Fence this replica's reconnect before ending its lock session. The production loop observes
  // the loss itself; neither a concurrent tickNow nor close can race the coordinator's tick.
  private def demote(pg: EmbeddedPostgres, role: String, coordinator: HaCoordinator): IO[Unit] =
    IO.blocking {
      Using.resource(pg.getPostgresDatabase.getConnection) { c =>
        Using.resource(c.createStatement())(_.execute(s"ALTER ROLE $role NOLOGIN"))
        Using.resource(
          c.prepareStatement(
            "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE usename = ?"
          )
        ) { st =>
          st.setString(1, role)
          Using.resource(st.executeQuery()) { rs =>
            while rs.next() do ()
          }
        }
      }
    } *> awaitDemotion(coordinator)

  private def awaitDemotion(coordinator: HaCoordinator): IO[Unit] =
    IO.defer {
      if coordinator.isLeader then IO.sleep(10.millis) *> awaitDemotion(coordinator)
      else IO.unit
    }

  private val TickChannel = "qod_test_tick"

  private def sendNotify(pg: EmbeddedPostgres, channel: String): IO[Unit] =
    IO.blocking {
      Using.resource(pg.getPostgresDatabase.getConnection) { c =>
        Using.resource(c.createStatement())(_.execute(s"NOTIFY $channel"))
      }
    }.void

  private def prepare(
      wiring: HaRuntimeWiring,
      sup: StubSupervisor,
      refreshPeriod: FiniteDuration,
      reconcileLoop: Option[(() => Boolean) => IO[Unit]] = None
  ): HaRuntimeWiring.Runtime =
    wiring.prepare(
      bootstrap = IO(sup.bootstraps.incrementAndGet()).void,
      restoreMark = IO.pure(0L),
      restore = _ => IO.pure(true),
      provision = IO.unit,
      planDuckLakeInit = sup.planStarted.complete(()).void *> sup.allowPlan.get,
      initDuckLake = _ => sup.initStarted.complete(()).void *> sup.allowInit.get,
      discover = IO.unit,
      reconcile = IO(sup.dutyReconciles.incrementAndGet()).void,
      seedRevoked = sup.seed,
      restoreReplica = sup.restore,
      purgeExpiredRevoked = sup.purge,
      reconcileLoop = reconcileLoop.getOrElse(sup.reconcileLoop),
      refreshPeriod = refreshPeriod
    )

  private final class StubSupervisor(
      requests: Queue[IO, Deferred[IO, Boolean]],
      restoreEvents: Queue[IO, Int],
      seedEvents: Queue[IO, Int],
      purgeEvents: Queue[IO, Int],
      val planStarted: Deferred[IO, Unit],
      val allowPlan: Deferred[IO, Unit],
      val initStarted: Deferred[IO, Unit],
      val allowInit: Deferred[IO, Unit]
  ):
    val bootstraps         = new AtomicInteger
    val dutyReconciles     = new AtomicInteger
    val periodicReconciles = new AtomicInteger
    val restores           = new AtomicInteger
    val seeds              = new AtomicInteger
    val purges             = new AtomicInteger
    val restoreFailures    = new AtomicInteger
    val loopCancellations  = new AtomicInteger

    val restore: IO[Unit] =
      IO(restores.incrementAndGet()).flatMap(restoreEvents.offer) *>
        IO.defer {
          if restoreFailures.getAndUpdate(n => math.max(0, n - 1)) > 0 then
            IO.raiseError(new RuntimeException("transient replica restore failure"))
          else IO.unit
        }
    val seed: IO[Unit]  = IO(seeds.incrementAndGet()).flatMap(seedEvents.offer)
    val purge: IO[Unit] = IO(purges.incrementAndGet()).flatMap(purgeEvents.offer)

    // Requests stand in for the supervisor's periodic ticks. Acknowledging each pass makes gate
    // assertions deterministic, including the first pass after a coordinator loses its lock.
    def reconcileLoop(gate: () => Boolean): IO[Unit] =
      requests.take
        .flatMap(reply =>
          IO(gate())
            .flatTap(allowed => IO(periodicReconciles.incrementAndGet()).void.whenA(allowed))
            .flatMap(reply.complete)
            .void
        )
        .foreverM
        .void
        .onCancel(IO(loopCancellations.incrementAndGet()).void)

    def pass: IO[Boolean] =
      Deferred[IO, Boolean].flatMap(reply => requests.offer(reply) *> reply.get)

    def awaitRestores(n: Int): IO[Unit] = awaitCount(restoreEvents, n)
    def awaitSeeds(n: Int): IO[Unit]    = awaitCount(seedEvents, n)
    def awaitPurges(n: Int): IO[Unit]   = awaitCount(purgeEvents, n)

    private def awaitCount(events: Queue[IO, Int], expected: Int): IO[Unit] =
      events.take.flatMap(n => if n >= expected then IO.unit else awaitCount(events, expected))

  private object StubSupervisor:
    def create(
        holdPrerequisites: Boolean,
        holdInitialization: Boolean
    ): IO[StubSupervisor] =
      for
        requests    <- Queue.unbounded[IO, Deferred[IO, Boolean]]
        restores    <- Queue.unbounded[IO, Int]
        seeds       <- Queue.unbounded[IO, Int]
        purges      <- Queue.unbounded[IO, Int]
        planStarted <- Deferred[IO, Unit]
        allowPlan   <- Deferred[IO, Unit]
        initStarted <- Deferred[IO, Unit]
        allowInit   <- Deferred[IO, Unit]
        _           <- allowPlan.complete(()).unlessA(holdPrerequisites)
        _           <- allowInit.complete(()).unlessA(holdInitialization)
      yield new StubSupervisor(
        requests,
        restores,
        seeds,
        purges,
        planStarted,
        allowPlan,
        initStarted,
        allowInit
      )
