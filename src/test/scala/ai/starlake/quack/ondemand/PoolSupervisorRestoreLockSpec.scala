package ai.starlake.quack.ondemand

import ai.starlake.quack.boot.{LeaderDuties, LeaderDutiesRunner, LeaderWake}
import ai.starlake.quack.edge.adapter.NodeLoadTracker
import ai.starlake.quack.model.{Tenant, TenantAcl, TenantAclPatch}
import ai.starlake.quack.ondemand.runtime.testkit.{LogCapture, StubQuackBackend}
import ai.starlake.quack.ondemand.state.{ControlPlaneSnapshot, InMemoryControlPlaneStore}
import cats.effect.IO
import cats.effect.unsafe.implicits.global
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.util.concurrent.{CountDownLatch, TimeUnit}
import java.util.concurrent.locks.LockSupport
import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger, AtomicReference}
import scala.concurrent.{blocking, Await, ExecutionContext, Future}
import scala.concurrent.duration.{DurationInt, DurationLong}
import scala.util.Try

/** A restore (a peer's NOTIFY) and a local mutation on the same replica (Phase C re-review I4-R1):
  * the restore must not swap the caches to a snapshot read before the local commit while that
  * commit's refresh publishes a newer policy version over them. A restore never publishes without
  * the versions lock (amendment A7): it waits for running mutations, and one it cannot run now is
  * skipped and retried, never run unlocked.
  */
class PoolSupervisorRestoreLockSpec extends AnyFlatSpec with Matchers:

  private given ExecutionContext = ExecutionContext.global

  private val Opa =
    TenantAclPatch(mode = Some("opa"), opaUrl = Some("http://opa.internal:8181"))

  /** Counts the snapshots read (a restore reads one before it swaps the caches) and, once armed,
    * holds the snapshot it read until `release`: the restore reading it is then caught between its
    * snapshot and its cache swap. Its ACL write bumps the tenant's version, as the Liquibase 0050
    * trigger does on the ACL columns, then runs `onAclWrite` (inside the supervisor's mutation).
    */
  private final class SlowSnapshotStore extends InMemoryControlPlaneStore:
    val armed      = new AtomicBoolean(false)
    val entered    = new CountDownLatch(1)
    val release    = new CountDownLatch(1)
    val snapshots  = new AtomicInteger(0)
    val onAclWrite = new AtomicReference[() => Unit](() => ())

    override def snapshot(): ControlPlaneSnapshot =
      val snap = super.snapshot()
      snapshots.incrementAndGet()
      if armed.compareAndSet(true, false) then
        entered.countDown()
        release.await(10, TimeUnit.SECONDS)
      snap

    override def updateTenantAcl(tenantId: String, acl: TenantAcl): Unit =
      super.updateTenantAcl(tenantId, acl)
      bumpPolicyVersion(tenantId)
      onAclWrite.get()()

  private def supervisor(store: SlowSnapshotStore): PoolSupervisor =
    val sup = new PoolSupervisor(StubQuackBackend.noop(), new NodeLoadTracker, store)
    sup.restore()
    sup.createTenant(Tenant("acme")).unsafeRunSync()
    sup

  "a local ACL change during a restore" should "leave the caches and the version in step" in {
    val store = new SlowSnapshotStore
    val sup   = supervisor(store)
    store.armed.set(true)
    val restoring = Future(sup.restore())
    store.entered.await(10, TimeUnit.SECONDS) shouldBe true
    val mutating = Future(sup.setTenantAcl("acme", Opa, "", "qod").unsafeRunSync())
    // Without the lock the mutation commits, updates the caches and publishes its version while
    // the restore still holds the snapshot from before it; with the lock it waits for the restore.
    Try(Await.ready(mutating, 2.seconds))
    store.release.countDown()
    Await.result(restoring, 10.seconds)
    Await.result(mutating, 10.seconds).isRight shouldBe true
    // The published version is the store's, and the caches hold the change it vouches for.
    sup.policyVersions.current("acme") shouldBe store.policyVersions()("acme")
    sup.getTenant("acme").flatMap(_.acl.mode) shouldBe Some("opa")
  }

  "a restore with no local mutation running" should "not wait for the lock" in {
    val store = new SlowSnapshotStore
    val sup   = supervisor(store)
    val t0    = System.nanoTime()
    sup.restore()
    (System.nanoTime() - t0) / 1000000L should be < 1000L
  }

  "a restore that cannot take the lock in time" should
    "publish nothing, say so, and run once the mutation is done" in {
      val store = new SlowSnapshotStore
      val sup   = supervisor(store)
      val held  = new CountDownLatch(1)
      val go    = new CountDownLatch(1)
      store.onAclWrite.set { () =>
        held.countDown()
        go.await(30, TimeUnit.SECONDS)
        ()
      }
      val before   = sup.policyVersions.current("acme")
      val mutating = Future(sup.setTenantAcl("acme", Opa, "", "qod").unsafeRunSync())
      held.await(10, TimeUnit.SECONDS) shouldBe true
      // The ACL write has committed (and moved the version) but its mutation still holds a permit.
      store.policyVersions()("acme") should be > before
      val snapsBefore  = store.snapshots.get()
      val t0           = System.nanoTime()
      val (_, events)  = LogCapture.logged(classOf[PoolSupervisor].getName)(sup.restore())
      val waitedMs     = (System.nanoTime() - t0) / 1000000L
      val snapsSkipped = store.snapshots.get()
      go.countDown()
      Await.result(mutating, 10.seconds).isRight shouldBe true
      waitedMs should be >= PoolSupervisor.RestoreLockWaitMs
      // Skipped: no snapshot read, no cache swap, no version published.
      snapsSkipped shouldBe snapsBefore
      events.map(_.getFormattedMessage).filter(_.startsWith("restore:")) shouldBe List(
        s"restore: a local mutation held the versions lock past ${PoolSupervisor.RestoreLockWaitMs}" +
          " ms; skipped, the next NOTIFY, snapshot refresh or local mutation runs it"
      )
      // Retried as the mutation gave its permit back: the caches and the version agree.
      store.snapshots.get() should be > snapsBefore
      sup.policyVersions.current("acme") shouldBe store.policyVersions()("acme")
      sup.getTenant("acme").flatMap(_.acl.mode) shouldBe Some("opa")
    }

  it should "answer false from tryRestore while it is owed, and true once it ran" in {
    val store = new SlowSnapshotStore
    val sup   = supervisor(store)
    val held  = new CountDownLatch(1)
    val go    = new CountDownLatch(1)
    store.onAclWrite.set { () =>
      held.countDown()
      go.await(30, TimeUnit.SECONDS)
      ()
    }
    val mutating = Future(sup.setTenantAcl("acme", Opa, "", "qod").unsafeRunSync())
    held.await(10, TimeUnit.SECONDS) shouldBe true
    val skipped = sup.tryRestore()
    go.countDown()
    Await.result(mutating, 10.seconds).isRight shouldBe true
    skipped shouldBe false
    sup.tryRestore() shouldBe true
  }

  it should "publish nothing before the timeout either" in {
    val store = new SlowSnapshotStore
    val sup   = supervisor(store)
    val held  = new CountDownLatch(1)
    val go    = new CountDownLatch(1)
    store.onAclWrite.set { () =>
      held.countDown()
      go.await(30, TimeUnit.SECONDS)
      ()
    }
    val before   = sup.policyVersions.current("acme")
    val mutating = Future(sup.setTenantAcl("acme", Opa, "", "qod").unsafeRunSync())
    held.await(10, TimeUnit.SECONDS) shouldBe true
    val snapsBefore = store.snapshots.get()
    val restoring   = Future(sup.restore())
    // Half the wait: the restore is still waiting for the permit, and has published nothing.
    Try(Await.ready(restoring, (PoolSupervisor.RestoreLockWaitMs / 2).millis))
    restoring.isCompleted shouldBe false
    store.snapshots.get() shouldBe snapsBefore
    sup.policyVersions.current("acme") shouldBe before
    go.countDown()
    Await.result(mutating, 10.seconds).isRight shouldBe true
    Await.result(restoring, 10.seconds)
    sup.policyVersions.current("acme") shouldBe store.policyVersions()("acme")
  }

  "a restore asked for inside a mutation" should
    "publish nothing there, not wait, and run once the mutation is done" in {
      val store  = new SlowSnapshotStore
      val sup    = supervisor(store)
      val seen   = new AtomicReference[Option[(Long, Int, Long)]](None)
      val before = sup.policyVersions.current("acme")
      store.onAclWrite.set { () =>
        // On the mutation's own thread, holding its permit: what a same-supervisor NOTIFY handler
        // or a failing nested mutation's recovery does.
        val snaps = store.snapshots.get()
        val t0    = System.nanoTime()
        sup.restore()
        seen.set(
          Some(
            (
              (System.nanoTime() - t0) / 1000000L,
              store.snapshots.get() - snaps,
              sup.policyVersions.current("acme")
            )
          )
        )
      }
      val snapsBefore = store.snapshots.get()
      sup.setTenantAcl("acme", Opa, "", "qod").unsafeRunSync().isRight shouldBe true
      val Some((waitedMs, snapsThere, versionThere)) = seen.get(): @unchecked
      waitedMs should be < 1000L
      // Deferred: no snapshot read and no version published while the permit was held.
      snapsThere shouldBe 0
      versionThere shouldBe before
      // Run as the mutation gave its permit back.
      store.snapshots.get() should be > snapsBefore
      sup.policyVersions.current("acme") shouldBe store.policyVersions()("acme")
      sup.getTenant("acme").flatMap(_.acl.mode) shouldBe Some("opa")
    }

  /** Local mutations (ACL writes) relayed across two threads: each holds its permit until the next
    * one has entered its store write, or [[HandOffMs]] passed, so while they relay a permit is held
    * at every instant. `stop` ends the relay; `start` answers once both loops are done.
    */
  private final class Relay(sup: PoolSupervisor, store: SlowSnapshotStore):
    val HandOffMs = 1_000L
    val entered   = new AtomicInteger(0)
    val handOffs  = new AtomicInteger(0)
    val stop      = new AtomicBoolean(false)

    store.onAclWrite.set { () =>
      val me         = entered.incrementAndGet()
      val deadlineNs = System.nanoTime() + HandOffMs * 1_000_000L
      while entered.get == me && !stop.get && System.nanoTime() < deadlineNs do
        LockSupport.parkNanos(100_000L)
      if entered.get != me then handOffs.incrementAndGet()
      ()
    }

    def start(): Future[Unit] =
      def loop(mode: String): Future[Unit] = Future {
        while !stop.get do
          sup
            .setTenantAcl("acme", TenantAclPatch(mode = Some(mode)), "", "qod")
            .unsafeRunSync()
            .isRight shouldBe true
      }
      loop("qod").zip(loop("qod")).map(_ => ())

    /** Waits until `n` mutations handed their permit to the next one. */
    def awaitHandOffs(n: Int): Unit =
      awaitThat(s"$n hand-offs between overlapping mutations")(handOffs.get >= n)

  private def awaitThat(what: String)(cond: => Boolean): Unit =
    val deadlineNs = System.nanoTime() + 10_000_000_000L
    while !cond && System.nanoTime() < deadlineNs do Thread.sleep(2)
    withClue(s"waited 10 s for $what: ")(cond shouldBe true)

  "a restore queued behind overlapping mutations" should
    "hold new mutations back, so it runs and the term's reconcile gate opens" in {
      val store  = new SlowSnapshotStore
      val sup    = supervisor(store)
      val relay  = new Relay(sup, store)
      val runner = LeaderDutiesRunner.highlyAvailable(() => Some(1L), new LeaderWake)
      val duties = LeaderDuties.inOrder(
        bootstrap = IO.unit,
        restoreMark = IO.delay(sup.restoreMark()),
        restore = mark => IO.blocking(sup.tryRestoreSince(mark)),
        provision = IO.unit,
        planDuckLakeInit = IO.unit,
        initDuckLake = _ => IO.unit,
        discover = IO.unit,
        reconcile = IO.unit,
        seedRevoked = IO.unit
      )
      val relaying = relay.start()
      try
        // The mutations overlap: each one waited for the next to start before it gave its permit
        // back, so without the preference the restore never had every permit (one tick fails
        // after RestoreLockWaitMs, and the next is an hour away).
        relay.awaitHandOffs(4)
        val snaps = store.snapshots.get()
        runner
          .refreshLoop(duties = duties, refresh = IO.unit, period = 1.hour)
          .background
          .use(_ => IO.blocking(awaitThat("the reconcile gate to open")(runner.reconcileMayRun)))
          .unsafeRunSync()
        // The duty's own restore ran: the relay let it in rather than the restore giving up.
        store.snapshots.get() should be > snaps
        // The relay goes on once the restore is done.
        val after = relay.handOffs.get()
        relay.awaitHandOffs(after + 2)
      finally relay.stop.set(true)
      Await.result(relaying, 10.seconds)
    }

  "a mutation nested in another while a restore is queued" should
    "get its permit at once, and the restore run once the outer one is done" in {
      val store    = new SlowSnapshotStore
      val sup      = supervisor(store)
      val held     = new CountDownLatch(1)
      val mutating = Future(
        sup.mutationForTest {
          held.countDown()
          // The restore queues for every permit while this thread holds one.
          awaitThat("the restore to queue")(sup.restoresQueuedForTest == 1)
          sup.mutationForTest("nested")
        }
      )
      held.await(10, TimeUnit.SECONDS) shouldBe true
      val restoring = Future(sup.tryRestore())
      // Well inside RestoreLockWaitMs: the nested mutation did not wait for the queued restore.
      Await.result(mutating, 3.seconds) shouldBe "nested"
      Await.result(restoring, 10.seconds) shouldBe true
      sup.restoresQueuedForTest shouldBe 0
    }

  "the term's restore" should
    "count a restore another path completed after the mark, without waiting for the lock" in {
      val store = new SlowSnapshotStore
      val sup   = supervisor(store)
      val mark  = sup.restoreMark()
      sup.restore() // the snapshot refresh, a NOTIFY or an owed restore
      val held = new CountDownLatch(1)
      val go   = new CountDownLatch(1)
      store.onAclWrite.set { () =>
        held.countDown()
        go.await(30, TimeUnit.SECONDS)
        ()
      }
      val mutating = Future(sup.setTenantAcl("acme", Opa, "", "qod").unsafeRunSync())
      try
        held.await(10, TimeUnit.SECONDS) shouldBe true
        val t0       = System.nanoTime()
        val restored = sup.tryRestoreSince(mark)
        val waitedMs = (System.nanoTime() - t0) / 1_000_000L
        (restored, waitedMs < 1_000L) shouldBe (true, true)
      finally go.countDown()
      Await.result(mutating, 10.seconds).isRight shouldBe true
    }

  it should "not count a restore that read the store before the mark, and run its own" in {
    val store = new SlowSnapshotStore
    val sup   = supervisor(store)
    store.armed.set(true)
    val restoring = Future(sup.restore())
    // That restore has read the store and holds its snapshot: what bootstrap writes now is not in
    // it, though it completes after the mark.
    store.entered.await(10, TimeUnit.SECONDS) shouldBe true
    val mark = sup.restoreMark()
    store.release.countDown()
    Await.result(restoring, 10.seconds)
    sup.restoredSince(mark) shouldBe false
    val snaps = store.snapshots.get()
    sup.tryRestoreSince(mark) shouldBe true
    store.snapshots.get() should be > snaps
    sup.restoredSince(mark) shouldBe true
  }

  "a restore that timed out behind one long mutation" should
    "stop holding new mutations back while the long one runs" in {
      val store     = new SlowSnapshotStore
      val sup       = supervisor(store)
      val held      = new CountDownLatch(1)
      val go        = new CountDownLatch(1)
      val stop      = new AtomicBoolean(false)
      val attempted = new AtomicInteger(0)
      // A slow createTenantDb: one mutation holding its permit past every restore's wait. Both
      // bodies below hold a thread: `blocking` lets the global pool add one, so the unrelated
      // write still gets a thread on a runner with two cores.
      val long = Future(blocking(sup.mutationForTest {
        held.countDown()
        go.await(30, TimeUnit.SECONDS)
        ()
      }))
      held.await(10, TimeUnit.SECONDS) shouldBe true
      // Restores attempted one after another, as the NOTIFY handlers and the refresh do.
      val restoring = Future(blocking {
        while !stop.get do
          sup.tryRestore()
          attempted.incrementAndGet()
      })
      try
        awaitThat("the first restore to time out")(attempted.get >= 1)
        awaitThat("the next restore to queue")(sup.restoresQueuedForTest == 1)
        sup.preferenceSuspendedForTest shouldBe true
        // An unrelated write is not held back for that restore's whole wait.
        val t0        = System.nanoTime()
        val unrelated = Future(sup.mutationForTest("unrelated"))
        Await.result(unrelated, 2.seconds) shouldBe "unrelated"
        (System.nanoTime() - t0) / 1_000_000L should be < 1_000L
      finally
        stop.set(true)
        go.countDown()
      Await.result(long, 10.seconds)
      Await.result(restoring, 10.seconds)
      // The mutations admitted before the timeout ended: the preference is back.
      awaitThat("the preference to be re-armed")(!sup.preferenceSuspendedForTest)
    }

  it should "be back once the long mutation ends, though short ones keep overlapping" in {
    val store = new SlowSnapshotStore
    val sup   = supervisor(store)
    val held  = new CountDownLatch(1)
    val go    = new CountDownLatch(1)
    // A slow createTenantDb holds its permit past a restore's wait, which suspends the preference.
    val long = Future(sup.mutationForTest {
      held.countDown()
      go.await(30, TimeUnit.SECONDS)
      ()
    })
    held.await(10, TimeUnit.SECONDS) shouldBe true
    sup.tryRestore() shouldBe false
    sup.preferenceSuspendedForTest shouldBe true
    // A busy leader's load: short writes that overlap with no gap, from before the long one ends
    // to after.
    val relay    = new Relay(sup, store)
    val relaying = relay.start()
    val runner   = LeaderDutiesRunner.highlyAvailable(() => Some(1L), new LeaderWake)
    val duties   = LeaderDuties.inOrder(
      bootstrap = IO.unit,
      restoreMark = IO.delay(sup.restoreMark()),
      restore = mark => IO.blocking(sup.tryRestoreSince(mark)),
      provision = IO.unit,
      planDuckLakeInit = IO.unit,
      initDuckLake = _ => IO.unit,
      discover = IO.unit,
      reconcile = IO.unit,
      seedRevoked = IO.unit
    )
    try
      relay.awaitHandOffs(4)
      go.countDown()
      Await.result(long, 10.seconds)
      runner
        .refreshLoop(duties = duties, refresh = IO.unit, period = 50.millis)
        .background
        .use(_ => IO.blocking(awaitThat("the reconcile gate to open")(runner.reconcileMayRun)))
        .unsafeRunSync()
      sup.preferenceSuspendedForTest shouldBe false
      // The relay goes on once the restore is done.
      val after = relay.handOffs.get()
      relay.awaitHandOffs(after + 2)
    finally
      go.countDown()
      relay.stop.set(true)
    Await.result(relaying, 10.seconds)
  }

  it should "keep the first timeout's cutoff while suspended, so later timeouts cannot keep it off" in {
    val store = new SlowSnapshotStore
    val sup   = supervisor(store)
    // A write that holds its permit until `go`, once `held` says it has it.
    final class Held(name: String):
      val held = new CountDownLatch(1)
      val go   = new CountDownLatch(1)
      // Each body below blocks a thread: `blocking` lets the global pool add one, so a runner
      // with two cores cannot starve them.
      val done = Future(blocking(sup.mutationForTest {
        held.countDown()
        go.await(60, TimeUnit.SECONDS)
        name
      }))
      held.await(10, TimeUnit.SECONDS) shouldBe true
    val a = new Held("a")
    try
      // The first timeout suspends the preference through the writes admitted so far: a.
      sup.tryRestore() shouldBe false
      sup.preferenceSuspendedForTest shouldBe true
      // b is admitted during the suspension; a restore timing out behind a and b must not move
      // the cutoff past b, or a chain of such handoffs never re-arms the preference.
      val b = new Held("b")
      try
        sup.tryRestore() shouldBe false
        sup.preferenceSuspendedForTest shouldBe true
        a.go.countDown()
        Await.result(a.done, 10.seconds) shouldBe "a"
        // Every write admitted before the first timeout ended: re-armed while b still runs.
        sup.preferenceSuspendedForTest shouldBe false
        // b, a long write admitted during the suspension, stalls writes for one restore's wait
        // at most: the next restore holds a new write back, times out behind b, and suspends
        // the preference again, through b.
        val restoring = Future(blocking(sup.tryRestore()))
        awaitThat("the restore to queue")(sup.restoresQueuedForTest == 1)
        val heldBack = Future(blocking(sup.mutationForTest("held back")))
        Thread.sleep(500)
        heldBack.isCompleted shouldBe false
        Await.result(restoring, 10.seconds) shouldBe false
        Await.result(heldBack, 10.seconds) shouldBe "held back"
        sup.preferenceSuspendedForTest shouldBe true
        // While b runs, a restore queued meanwhile holds no write back.
        val queued = Future(blocking(sup.tryRestore()))
        awaitThat("the next restore to queue")(sup.restoresQueuedForTest == 1)
        val t0 = System.nanoTime()
        sup.mutationForTest("passes") shouldBe "passes"
        (System.nanoTime() - t0) / 1_000_000L should be < 1_000L
        b.go.countDown()
        Await.result(queued, 10.seconds) shouldBe true
        Await.result(b.done, 10.seconds) shouldBe "b"
        sup.preferenceSuspendedForTest shouldBe false
      finally b.go.countDown()
    finally a.go.countDown()
  }
