package ai.starlake.quack.edge.adapter

import ai.starlake.quack.edge.authz.NodeKeys
import ai.starlake.quack.model.{PoolKey, Role, RunningNode}
import cats.effect.IO
import cats.effect.unsafe.implicits.global
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.time.Instant
import scala.concurrent.duration._

class HealthProbeSpec extends AnyFlatSpec with Matchers:

  private val key: PoolKey                  = PoolKey("acme", "acme_default", "sales")
  private def node(id: String): RunningNode =
    RunningNode(id, key, Role.Dual, "127.0.0.1", 0, "tok", Some(1L), None, Instant.EPOCH)

  /** Waits, up to 5 s, for `cond`, then asserts it. */
  private def eventually(cond: => Boolean): Unit =
    val until = System.nanoTime() + 5.seconds.toNanos
    while !cond && System.nanoTime() < until do Thread.sleep(10)
    cond shouldBe true

  "HealthProbe" should "mark a healthy node healthy and a failing node unhealthy" in:
    val tracker = new NodeLoadTracker
    val results = Map("ok" -> ProbeVerdict.Ok, "bad" -> ProbeVerdict.Unenforced)
    val probe   = new HealthProbe(
      tracker = tracker,
      recordsPids = false,
      pingFn = n => IO.pure(results(n.nodeId)),
      interval = 50.millis,
      afterTick = _ => ()
    )
    val nodes = () => List(node("ok"), node("bad"))
    val fiber = probe.start(nodes).unsafeRunSync()
    Thread.sleep(200)
    fiber.cancel.unsafeRunSync()
    tracker.snapshot("ok").healthy shouldBe true
    tracker.snapshot("bad").healthy shouldBe false

  it should "run onHealthy only for nodes that ping healthy" in:
    val tracker = new NodeLoadTracker
    val results = Map("ok" -> ProbeVerdict.Ok, "bad" -> ProbeVerdict.Unenforced)
    val seen    = java.util.concurrent.ConcurrentHashMap.newKeySet[String]()
    val probe   = new HealthProbe(
      tracker = tracker,
      recordsPids = false,
      pingFn = n => IO.pure(results(n.nodeId)),
      interval = 50.millis,
      afterTick = _ => (),
      onHealthy = n => IO.delay { seen.add(n.nodeId); () }
    )
    val fiber = probe.start(() => List(node("ok"), node("bad"))).unsafeRunSync()
    Thread.sleep(200)
    fiber.cancel.unsafeRunSync()
    seen.contains("ok") shouldBe true
    seen.contains("bad") shouldBe false

  it should "keep the node healthy when onHealthy throws" in:
    val tracker = new NodeLoadTracker
    val probe   = new HealthProbe(
      tracker = tracker,
      recordsPids = false,
      pingFn = _ => IO.pure(ProbeVerdict.Ok),
      interval = 50.millis,
      afterTick = _ => (),
      onHealthy = _ => IO.raiseError(new RuntimeException("scrape blew up"))
    )
    val fiber = probe.start(() => List(node("ok"))).unsafeRunSync()
    Thread.sleep(200)
    fiber.cancel.unsafeRunSync()
    tracker.snapshot("ok").healthy shouldBe true

  it should "hand afterTick the ids it listed and survive its failure" in:
    val tracker          = new NodeLoadTracker
    val pinged           = java.util.concurrent.ConcurrentHashMap.newKeySet[String]()
    val ticks            = new java.util.concurrent.ConcurrentLinkedQueue[Set[String]]()
    @volatile var listed = List(node("a"), node("b"))
    val probe            = new HealthProbe(
      tracker = tracker,
      recordsPids = false,
      pingFn = n => IO.delay { pinged.add(n.nodeId); ProbeVerdict.Ok },
      interval = 50.millis,
      afterTick = ids => {
        ticks.add(ids)
        throw new RuntimeException("prune blew up")
      }
    )
    val fiber = probe.start(() => listed).unsafeRunSync()
    Thread.sleep(150)
    listed = List(node("b"))
    Thread.sleep(200)
    fiber.cancel.unsafeRunSync()
    import scala.jdk.CollectionConverters.*
    val seen = ticks.asScala.toList
    seen should contain(Set("a", "b"))
    seen.last shouldBe Set("b")
    pinged.asScala shouldBe Set("a", "b")
    // The loop kept ticking although afterTick threw every time.
    seen.size should be >= 3

  it should "record why a node is unhealthy, keep when it began, and clear it on recovery" in:
    val tracker                         = new NodeLoadTracker
    @volatile var verdict: ProbeVerdict =
      ProbeVerdict.Failed(QuackError.Transient("Connection refused", notSent = true))
    val probe = new HealthProbe(
      tracker = tracker,
      recordsPids = false,
      pingFn = _ => IO.delay(verdict),
      interval = 30.millis,
      afterTick = _ => ()
    )
    val n     = node("n").copy(port = 23901)
    val fiber = probe.start(() => List(n)).unsafeRunSync()
    Thread.sleep(120)
    val first = tracker.snapshot("n")
    first.healthy shouldBe false
    first.unhealthy.map(_.code) shouldBe Some("unreachable")
    first.unhealthy.get.detail should include("127.0.0.1:23901")
    first.lastProbeAtMs shouldBe defined
    // Another kind of failure: the latest cause, the same start.
    verdict = ProbeVerdict.Unenforced
    Thread.sleep(120)
    val second = tracker.snapshot("n")
    second.unhealthy.map(_.code) shouldBe Some("unenforced")
    second.unhealthy.map(_.sinceMs) shouldBe first.unhealthy.map(_.sinceMs)
    second.lastProbeAtMs.get should be > first.lastProbeAtMs.get
    verdict = ProbeVerdict.Ok
    Thread.sleep(120)
    fiber.cancel.unsafeRunSync()
    tracker.snapshot("n").healthy shouldBe true
    tracker.snapshot("n").unhealthy shouldBe None

  it should "record probe_error when the probe raises" in:
    val tracker = new NodeLoadTracker
    val probe   = new HealthProbe(
      tracker = tracker,
      recordsPids = false,
      pingFn = _ => IO.raiseError(new RuntimeException("boom")),
      interval = 30.millis,
      afterTick = _ => ()
    )
    val fiber = probe.start(() => List(node("n"))).unsafeRunSync()
    Thread.sleep(100)
    fiber.cancel.unsafeRunSync()
    tracker.snapshot("n").unhealthy.map(_.code) shouldBe Some("probe_error")
    tracker.snapshot("n").unhealthy.get.detail should not include "boom"

  it should "say a failing node whose row has no pid is a fleet leftover on the local runtime" in:
    val tracker  = new NodeLoadTracker
    val refused  = ProbeVerdict.Failed(QuackError.Transient("Connection refused", notSent = true))
    val leftover = node("left").copy(pid = None, port = 23901, serverName = Some("s1"))
    val probe    = new HealthProbe(
      tracker = tracker,
      recordsPids = true,
      pingFn = _ => IO.pure(refused),
      interval = 30.millis,
      afterTick = _ => ()
    )
    val fiber = probe.start(() => List(leftover, node("own"))).unsafeRunSync()
    Thread.sleep(100)
    fiber.cancel.unsafeRunSync()
    val left = tracker.snapshot("left").unhealthy.get
    left.code shouldBe "fleet_leftover"
    left.detail should include("fleet manager (server s1, 127.0.0.1:23901)")
    left.detail should include("reconcile replaces")
    // A row of this backend's own (it carries a pid) fails as any node does.
    tracker.snapshot("own").unhealthy.map(_.code) shouldBe Some("unreachable")

  it should "not call a pid-less row a leftover on a backend that records no pid" in:
    val tracker = new NodeLoadTracker
    val probe   = new HealthProbe(
      tracker = tracker,
      recordsPids = false,
      pingFn = _ => IO.pure(ProbeVerdict.Failed(QuackError.Transient("refused", notSent = true))),
      interval = 30.millis,
      afterTick = _ => ()
    )
    val fiber =
      probe.start(() => List(node("pod").copy(pid = None, podName = Some("p")))).unsafeRunSync()
    Thread.sleep(100)
    fiber.cancel.unsafeRunSync()
    tracker.snapshot("pod").unhealthy.map(_.code) shouldBe Some("unreachable")

  it should "drop the late result of a node's previous placement" in:
    val tracker = new NodeLoadTracker
    val before  = node("moved").copy(port = 23902)
    val after   =
      before.copy(host = "10.0.0.9", port = 23903, startedAt = Instant.EPOCH.plusSeconds(60))
    val oldAnswer        = scala.concurrent.Promise[ProbeVerdict]()
    @volatile var listed = List(before)
    tracker.probed(before, 1L, None, listedAt = tracker.mark(), enforcing = Some(true))
    val probe = new HealthProbe(
      tracker = tracker,
      recordsPids = false,
      pingFn = n =>
        if n.sameProcessAs(before) then IO.fromFuture(IO.pure(oldAnswer.future))
        else IO.pure(ProbeVerdict.Ok),
      interval = 1.hour,
      afterTick = _ => (),
      firstCheckEvery = 20.millis
    )
    val fiber = probe.start(() => listed).unsafeRunSync()
    Thread.sleep(100)
    // A peer restarts the node elsewhere while the probe of its old address is out: the new
    // process is checked on its own, at once.
    listed = List(after)
    eventually(tracker.snapshot(after).lastProbeAtMs.isDefined)
    tracker.snapshot(after).routable shouldBe true
    oldAnswer.success(ProbeVerdict.Failed(QuackError.Transient("timed out", notSent = true)))
    Thread.sleep(150)
    fiber.cancel.unsafeRunSync()
    // The old address's failure is not recorded.
    tracker.snapshot(after).healthy shouldBe true
    tracker.snapshot(after).unhealthy shouldBe None

  it should "drop an answer looked up before the node moved, once the new process is checked" in:
    val tracker = new NodeLoadTracker
    val before  = node("moved").copy(port = 23904)
    val after   =
      before.copy(host = "10.0.0.9", port = 23905, startedAt = Instant.EPOCH.plusSeconds(60))
    @volatile var current = before
    val lookedUp          = new java.util.concurrent.CountDownLatch(1)
    val resume            = new java.util.concurrent.CountDownLatch(1)
    val afterChecks       = new java.util.concurrent.atomic.AtomicInteger(0)
    val probe             = new HealthProbe(
      tracker = tracker,
      recordsPids = false,
      pingFn = n =>
        if n.sameProcessAs(before) then IO.pure(ProbeVerdict.Unenforced)
        else IO(afterChecks.incrementAndGet()).as(ProbeVerdict.Ok),
      interval = 1.hour,
      afterTick = _ => (),
      firstCheckEvery = 20.millis
    )
    // The lookup answers for the process listed at that moment; the old process's check then
    // waits between its second lookup, the one after its ping, and its write.
    val lookups                        = new java.util.concurrent.atomic.AtomicInteger(0)
    val listed: RunningNode => Boolean = n =>
      val is = current.sameProcessAs(n)
      if n.sameProcessAs(before) && lookups.incrementAndGet() == 2 then
        lookedUp.countDown()
        resume.await(5, java.util.concurrent.TimeUnit.SECONDS)
      is
    val fiber = probe.start(() => List(current), listed).unsafeRunSync()
    lookedUp.await(5, java.util.concurrent.TimeUnit.SECONDS) shouldBe true
    current = after
    eventually(tracker.snapshot(after).routable)
    resume.countDown()
    Thread.sleep(200)
    fiber.cancel.unsafeRunSync()
    // The old process's answer was dropped: the new one stayed checked, so nothing asked it again.
    tracker.snapshot(after).routable shouldBe true
    afterChecks.get shouldBe 1
    tracker.snapshot(before).unhealthy.map(_.code) shouldBe Some("not_checked")

  it should "run no onHealthy for an answer the tracker dropped" in:
    val tracker = new NodeLoadTracker
    val before  = node("moved").copy(port = 23906)
    val after   =
      before.copy(host = "10.0.0.9", port = 23907, startedAt = Instant.EPOCH.plusSeconds(60))
    // Checked already, so only the tick, which follows a healthy answer up, asks it.
    tracker.probed(before, 1L, None, listedAt = tracker.mark(), enforcing = Some(true))
    @volatile var current = before
    val lookups           = new java.util.concurrent.atomic.AtomicInteger(0)
    val lookedUp          = new java.util.concurrent.CountDownLatch(1)
    val resume            = new java.util.concurrent.CountDownLatch(1)
    val followedUp        = new java.util.concurrent.ConcurrentLinkedQueue[RunningNode]()
    val listed: RunningNode => Boolean = n =>
      val is = current.sameProcessAs(n)
      if n.sameProcessAs(before) && lookups.incrementAndGet() == 2 then
        lookedUp.countDown()
        resume.await(5, java.util.concurrent.TimeUnit.SECONDS)
      is
    val probe = new HealthProbe(
      tracker = tracker,
      recordsPids = false,
      pingFn = _ => IO.pure(ProbeVerdict.Ok),
      interval = 1.hour,
      afterTick = _ => (),
      onHealthy = n => IO(followedUp.add(n)).void,
      firstCheckEvery = 1.hour
    )
    val fiber = probe.start(() => List(current), listed).unsafeRunSync()
    lookedUp.await(5, java.util.concurrent.TimeUnit.SECONDS) shouldBe true
    current = after
    probe.checkOnce(after, listed).unsafeRunSync()
    tracker.snapshot(after).routable shouldBe true
    resume.countDown()
    Thread.sleep(200)
    fiber.cancel.unsafeRunSync()
    // The old process's healthy answer was dropped, and so was its follow-up: its engine and
    // authorization counters would have been published under the new process's node id.
    followedUp.isEmpty shouldBe true
    tracker.snapshot(after).routable shouldBe true

  it should "send nothing for a check that waited for a slot while its node was placed again" in:
    val tracker = new NodeLoadTracker
    val holder  = node("holder")
    val before  = node("queued").copy(port = 23908)
    val after   =
      before.copy(host = "10.0.0.9", port = 23909, startedAt = Instant.EPOCH.plusSeconds(60))
    @volatile var listed = List(holder)
    val holding          = new java.util.concurrent.CountDownLatch(1)
    val gate             = scala.concurrent.Promise[ProbeVerdict]()
    val asked            = new java.util.concurrent.ConcurrentLinkedQueue[RunningNode]()
    val probe            = new HealthProbe(
      tracker = tracker,
      recordsPids = false,
      pingFn = n =>
        IO(asked.add(n)) *> {
          if n.nodeId == "holder" then
            IO(holding.countDown()) *> IO.fromFuture(IO.pure(gate.future))
          else IO.pure(ProbeVerdict.Ok)
        },
      interval = 1.hour,
      afterTick = _ => (),
      maxConcurrent = 1,
      firstCheckEvery = 20.millis
    )
    val fiber = probe.start(() => listed).unsafeRunSync()
    // The holder takes the only slot; the queued node's check then waits for it.
    holding.await(5, java.util.concurrent.TimeUnit.SECONDS) shouldBe true
    listed = List(holder, before)
    Thread.sleep(100)
    // A peer moves the queued node while its check still waits for the slot.
    listed = List(holder, after)
    gate.success(ProbeVerdict.Ok)
    eventually(tracker.snapshot(after).routable)
    fiber.cancel.unsafeRunSync()
    asked.toArray.toList.collect { case n: RunningNode if n.sameProcessAs(before) => n } shouldBe
      empty

  it should "check a node again after its pingFn threw while building its effect" in:
    val tracker = new NodeLoadTracker
    val calls   = new java.util.concurrent.atomic.AtomicInteger(0)
    val probe   = new HealthProbe(
      tracker = tracker,
      recordsPids = false,
      pingFn = _ =>
        if calls.incrementAndGet() == 1 then throw new RuntimeException("boom")
        else IO.pure(ProbeVerdict.Ok),
      interval = 20.millis,
      afterTick = _ => (),
      firstCheckEvery = 20.millis
    )
    val flaky = node("flaky")
    val fiber = probe.start(() => List(flaky)).unsafeRunSync()
    eventually(tracker.snapshot(flaky).routable)
    fiber.cancel.unsafeRunSync()
    calls.get should be >= 2

  it should "check a node whose enforcement it could not confirm again, until it can" in:
    val tracker = new NodeLoadTracker
    val answers = new java.util.concurrent.atomic.AtomicInteger(0)
    val probe   = new HealthProbe(
      tracker = tracker,
      recordsPids = false,
      pingFn = _ =>
        IO(answers.incrementAndGet()).map(i =>
          if i < 3 then ProbeVerdict.Unverified else ProbeVerdict.Ok
        ),
      interval = 1.hour,
      afterTick = _ => (),
      firstCheckEvery = 20.millis
    )
    val unsure = node("unsure")
    val fiber  = probe.start(() => List(unsure)).unsafeRunSync()
    eventually(answers.get >= 1)
    tracker.snapshot(unsure).routable shouldBe false
    // Asked again by the first-check loop, not left to the next tick an hour away.
    eventually(tracker.snapshot(unsure).routable)
    fiber.cancel.unsafeRunSync()
    answers.get should be >= 3

  it should "keep a node that ran the canary out of routing through a statement it served" in:
    val tracker                        = new NodeLoadTracker
    @volatile var answer: ProbeVerdict = ProbeVerdict.Ok
    val probe                          = new HealthProbe(
      tracker = tracker,
      recordsPids = false,
      pingFn = _ => IO(answer),
      interval = 1.hour,
      afterTick = _ => (),
      firstCheckEvery = 1.hour
    )
    val n                              = node("canary")
    val listed: RunningNode => Boolean = _ => true
    probe.checkOnce(n, listed).unsafeRunSync()
    tracker.snapshot(n).routable shouldBe true
    answer = ProbeVerdict.Unenforced
    probe.checkOnce(n, listed).unsafeRunSync()
    tracker.snapshot(n).routable shouldBe false
    // A statement that was already out on the node succeeds after the probe saw it run the canary.
    tracker.served(n)
    tracker.snapshot(n).routable shouldBe false
    // A probe whose canary tells nothing does not admit it either.
    answer = ProbeVerdict.Unverified
    probe.checkOnce(n, listed).unsafeRunSync()
    tracker.snapshot(n).routable shouldBe false
    answer = ProbeVerdict.Ok
    probe.checkOnce(n, listed).unsafeRunSync()
    tracker.snapshot(n).routable shouldBe true
    // Once its refusal was seen, a canary that tells nothing keeps it routable.
    answer = ProbeVerdict.Unverified
    probe.checkOnce(n, listed).unsafeRunSync()
    tracker.snapshot(n).routable shouldBe true

  it should "keep checking other nodes while one node's follow-up never ends" in:
    // A federated re-attach that hangs, say: it holds its own node's check, nothing else.
    val tracker  = new NodeLoadTracker
    val okChecks = new java.util.concurrent.atomic.AtomicInteger(0)
    val probe    = new HealthProbe(
      tracker = tracker,
      recordsPids = false,
      pingFn = n => IO(if n.nodeId == "ok" then okChecks.incrementAndGet()).as(ProbeVerdict.Ok),
      interval = 20.millis,
      afterTick = _ => (),
      onHealthy = n => if n.nodeId == "repair" then IO.never else IO.unit
    )
    val fiber = probe.start(() => List(node("repair"), node("ok"))).unsafeRunSync()
    Thread.sleep(300)
    fiber.cancel.unsafeRunSync()
    okChecks.get should be >= 5

  it should "check a node it has not checked yet within firstCheckEvery, without onHealthy" in:
    val tracker          = new NodeLoadTracker
    val healthy          = new java.util.concurrent.atomic.AtomicInteger(0)
    @volatile var listed = List.empty[RunningNode]
    val probe            = new HealthProbe(
      tracker = tracker,
      recordsPids = false,
      pingFn = _ => IO.pure(ProbeVerdict.Ok),
      interval = 1.hour,
      afterTick = _ => (),
      onHealthy = _ => IO(healthy.incrementAndGet()).void,
      firstCheckEvery = 20.millis
    )
    val fresh = node("fresh")
    val fiber = probe.start(() => listed).unsafeRunSync()
    Thread.sleep(100)
    // Started after the tick: out of routing until it is checked, long before the next tick.
    listed = List(fresh)
    tracker.snapshot(fresh).awaitsCheck shouldBe true
    eventually(tracker.snapshot(fresh).routable)
    fiber.cancel.unsafeRunSync()
    tracker.snapshot(fresh).lastProbeAtMs shouldBe defined
    // onHealthy is the tick's: a first check sends nothing more.
    healthy.get shouldBe 0
    // An answer about another process of the node that comes in later is not this one's.
    val moved = fresh.copy(port = 23999, startedAt = Instant.EPOCH.plusSeconds(60))
    probe.checkOnce(moved, _.sameProcessAs(fresh)).unsafeRunSync()
    tracker.snapshot(fresh).routable shouldBe true

  it should "check nodes in parallel, never one process twice at once" in:
    val tracker   = new NodeLoadTracker
    val slowAsked = new java.util.concurrent.atomic.AtomicInteger(0)
    val okAsked   = new java.util.concurrent.atomic.AtomicInteger(0)
    val probe     = new HealthProbe(
      tracker = tracker,
      recordsPids = false,
      pingFn = n =>
        if n.nodeId == "slow" then IO(slowAsked.incrementAndGet()) *> IO.never
        else IO(okAsked.incrementAndGet()).as(ProbeVerdict.Ok),
      interval = 20.millis,
      afterTick = _ => ()
    )
    val fiber = probe.start(() => List(node("slow"), node("ok"))).unsafeRunSync()
    Thread.sleep(300)
    fiber.cancel.unsafeRunSync()
    // The node that never answers held no other node's check, and was asked once.
    okAsked.get should be >= 5
    slowAsked.get shouldBe 1
    tracker.snapshot(node("slow")).awaitsCheck shouldBe true

  it should "run at most maxConcurrent checks at once" in:
    val tracker = new NodeLoadTracker
    val now     = new java.util.concurrent.atomic.AtomicInteger(0)
    val most    = new java.util.concurrent.atomic.AtomicInteger(0)
    val probe   = new HealthProbe(
      tracker = tracker,
      recordsPids = false,
      pingFn = _ =>
        IO(most.accumulateAndGet(now.incrementAndGet(), math.max)) *> IO.sleep(30.millis) *>
          IO(now.decrementAndGet()).as(ProbeVerdict.Ok),
      interval = 1.hour,
      afterTick = _ => (),
      maxConcurrent = 2
    )
    val nodes = (1 to 6).toList.map(i => node(s"n$i"))
    val fiber = probe.start(() => nodes).unsafeRunSync()
    eventually(nodes.forall(n => tracker.snapshot(n).routable))
    fiber.cancel.unsafeRunSync()
    most.get shouldBe 2

  it should "keep ticking when listing the nodes fails" in:
    val tracker = new NodeLoadTracker
    val calls   = new java.util.concurrent.atomic.AtomicInteger(0)
    val probe   = new HealthProbe(
      tracker = tracker,
      recordsPids = false,
      pingFn = _ => IO.pure(ProbeVerdict.Ok),
      interval = 20.millis,
      afterTick = _ => ()
    )
    val nodes = () =>
      if calls.incrementAndGet() == 1 then throw new IllegalStateException("listing failed")
      else List(node("later"))
    val fiber = probe.start(nodes).unsafeRunSync()
    Thread.sleep(300)
    fiber.cancel.unsafeRunSync()
    tracker.snapshot("later").lastProbeAtMs shouldBe defined

  it should "check other nodes while one that accepts the probe never answers, and fail it in time" in:
    val silent  = SilentNode()
    val tracker = new NodeLoadTracker
    val adapter = new QuackHttpAdapter(
      new QuackHttpClient(TestArrow.sharedAllocator, nodeLeaseSec = 1),
      tracker,
      NodeKeys.ephemeral()
    )
    try
      val probe = new HealthProbe(
        tracker = tracker,
        recordsPids = false,
        pingFn = n =>
          if n.nodeId == "hung" then adapter.healthProbe(n, "SELECT 1", allowsLocalFiles = true)
          else IO.pure(ProbeVerdict.Ok),
        interval = 1.hour,
        afterTick = _ => ()
      )
      val hung  = node("hung").copy(port = silent.port)
      val fiber = probe.start(() => List(hung, node("ok"))).unsafeRunSync()
      eventually(tracker.snapshot("ok").lastProbeAtMs.isDefined)
      // Checked while the silent node's own check is still out: it is not checked yet.
      tracker.snapshot(hung).awaitsCheck shouldBe true
      // Its check ends by itself, within the 1 s lease.
      eventually(tracker.snapshot(hung).lastProbeAtMs.isDefined)
      fiber.cancel.unsafeRunSync()
      tracker.snapshot(hung).healthy shouldBe false
    finally silent.close()
