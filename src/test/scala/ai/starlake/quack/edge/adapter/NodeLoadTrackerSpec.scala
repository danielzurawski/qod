package ai.starlake.quack.edge.adapter

import ai.starlake.quack.model.{PoolKey, Role, RunningNode}
import ai.starlake.quack.route.{NodeLoad, NodeUnhealthy}
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

class NodeLoadTrackerSpec extends AnyFlatSpec with Matchers:

  // One node id, two processes: `old` before a peer restarted it elsewhere, `moved` after.
  private val old: RunningNode = RunningNode(
    "n1",
    PoolKey("acme", "acme_default", "sales"),
    Role.Dual,
    "10.0.0.1",
    21900,
    "tok",
    None,
    None,
    java.time.Instant.EPOCH
  )
  private val moved: RunningNode =
    old.copy(host = "10.0.0.2", startedAt = java.time.Instant.EPOCH.plusSeconds(60))
  private val down = NodeUnhealthy.unreachable("10.0.0.1", 21900)

  "NodeLoadTracker" should "start each node at empty load" in:
    val t = new NodeLoadTracker
    t.snapshot("n1") shouldBe NodeLoad.empty

  it should "increment in-flight on start, decrement on finish" in:
    val t = new NodeLoadTracker
    t.onStart("n1")
    t.onStart("n1")
    t.snapshot("n1").inFlight shouldBe 2
    t.onFinish("n1", latencyMs = 100)
    t.snapshot("n1").inFlight shouldBe 1

  it should "update EWMA on each finish (alpha=0.3)" in:
    val t = new NodeLoadTracker
    t.onStart("n1"); t.onFinish("n1", 100) // ewma seeded to 100
    t.onStart("n1"); t.onFinish("n1", 200) // 0.7*100 + 0.3*200 = 130
    t.snapshot("n1").ewmaMs shouldBe (130.0 +- 0.0001)

  it should "respect external healthy/draining flags" in:
    val t = new NodeLoadTracker
    t.setHealthy("n1", false)
    t.snapshot("n1").healthy shouldBe false
    t.setHealthy("n1", true); t.setDraining("n1", true)
    t.snapshot("n1").draining shouldBe true
    t.snapshot("n1").routable shouldBe false

  it should "expose a full map for PoolSnapshot construction" in:
    val t = new NodeLoadTracker
    t.onStart("n1"); t.onStart("n2"); t.onStart("n2")
    val all = t.snapshotAll
    all("n1").inFlight shouldBe 1
    all("n2").inFlight shouldBe 2

  it should "drop a removed node's latency ring with its load, keeping the other nodes'" in:
    val t = new NodeLoadTracker
    t.onStart("gone"); t.onFinish("gone", 100)
    t.onStart("live"); t.onFinish("live", 40)
    t.remove("gone")
    t.latencyPercentiles("gone") shouldBe ((0.0, 0.0, 0.0))
    t.trackedNodes shouldBe Set("live")
    t.latencyPercentiles("live")._1 shouldBe 40.0

  it should "create no entry when a node is only read" in:
    val t = new NodeLoadTracker
    t.snapshot("read-only") shouldBe NodeLoad.empty
    t.latencyPercentiles("read-only") shouldBe ((0.0, 0.0, 0.0))
    t.trackedNodes shouldBe empty

  // -- retain: what restore() trims on every replica -----------------------------

  it should "forget, on retain, every node neither live nor written since the mark, ring included" in:
    val t = new NodeLoadTracker
    Seq("a", "b", "c").foreach { n => t.onStart(n); t.onFinish(n, 100) }
    val m = t.mark()
    t.retain(live = Set("a"), since = m)
    t.trackedNodes shouldBe Set("a")
    t.snapshotAll.keySet shouldBe Set("a")
    t.latencyPercentiles("a") shouldBe ((100.0, 100.0, 100.0))
    t.latencyPercentiles("b") shouldBe ((0.0, 0.0, 0.0))

  it should "keep, on retain, a node not yet live whose quarantine was set after the mark" in:
    // restore() takes the mark before it reads the snapshot; a respawn re-applying a quarantine
    // after that read is absent from the snapshot, yet its quarantine must survive the trim.
    val t = new NodeLoadTracker
    t.onStart("old"); t.onFinish("old", 5)
    val m = t.mark()
    t.setQuarantined("fresh", true)
    t.retain(live = Set.empty, since = m)
    t.snapshot("fresh").quarantined shouldBe true
    t.snapshot("fresh").routable shouldBe false
    t.trackedNodes shouldBe Set("fresh")
    // The next trim, with no write since its own mark, forgets a node that never got listed.
    t.retain(live = Set.empty, since = t.mark())
    t.trackedNodes shouldBe empty

  it should "keep, on retain, a node not live while a statement on it is still in flight" in:
    val t = new NodeLoadTracker
    t.onStart("busy")
    t.onStart("idle"); t.onFinish("idle", 5)
    t.retain(live = Set.empty, since = t.mark())
    t.trackedNodes shouldBe Set("busy")
    t.snapshot("busy").inFlight shouldBe 1
    t.onFinish("busy", 7)
    t.retain(live = Set.empty, since = t.mark())
    t.trackedNodes shouldBe empty

  // -- admission: what a drain refuses ---------------------------------------------

  it should "admit a call unless the node is draining, and write nothing when it refuses" in:
    val t = new NodeLoadTracker
    t.tryStart("n1") shouldBe true
    t.snapshot("n1").inFlight shouldBe 1
    t.setDraining("n1", true)
    val m = t.mark()
    t.tryStart("n1") shouldBe false
    t.snapshot("n1").inFlight shouldBe 1
    // A refusal is no write: the node is still untouched since the mark.
    t.onFinish("n1", 5)
    t.retain(live = Set.empty, since = m)
    t.trackedNodes shouldBe Set("n1")
    t.retain(live = Set.empty, since = t.mark())
    t.trackedNodes shouldBe empty

  it should "count a front-door hold until it is released, once, and refuse one on a draining node" in:
    val t = new NodeLoadTracker
    val h = t.tryHold("n1").getOrElse(fail("refused"))
    t.snapshot("n1").held shouldBe 1
    t.snapshot("n1").inFlight shouldBe 0
    t.snapshot("n1").idle shouldBe false
    t.setDraining("n1", true)
    t.tryHold("n1") shouldBe None
    t.snapshot("n1").held shouldBe 1
    h.release()
    h.release()
    t.snapshot("n1").held shouldBe 0
    t.snapshot("n1").idle shouldBe true

  it should "keep, on retain, a node not live while a front-door hold is open on it" in:
    val t = new NodeLoadTracker
    val h = t.tryHold("held").getOrElse(fail("refused"))
    t.retain(live = Set.empty, since = t.mark())
    t.trackedNodes shouldBe Set("held")
    h.release()
    t.retain(live = Set.empty, since = t.mark())
    t.trackedNodes shouldBe empty

  it should "give a forgotten node no entry back when its hold is released" in:
    val t = new NodeLoadTracker
    val h = t.tryHold("gone").getOrElse(fail("refused"))
    t.remove("gone")
    h.release()
    t.trackedNodes shouldBe empty

  it should "read a node listed as another process than the one measured as not checked" in:
    val t = new NodeLoadTracker
    t.probed(old, 1L, Some(down))
    t.snapshot(old).unhealthy.map(_.code) shouldBe Some("unreachable")
    val seen = t.snapshot(moved)
    seen.routable shouldBe false
    seen.unhealthy.map(_.code) shouldBe Some("not_checked")
    seen.unhealthy.map(_.sinceMs) shouldBe Some(moved.startedAt.toEpochMilli)
    seen.lastProbeAtMs shouldBe None
    // Healthy on the old process is no better: nothing asked the new one.
    t.probed(old, 2L, None)
    t.snapshot(moved).routable shouldBe false

  it should "replace another process's health on a probe, keeping the load and the flags" in:
    val t = new NodeLoadTracker
    t.probed(old, 1L, Some(down), hold = Some(Some("on")))
    t.onStart("n1")
    t.tryHold("n1").getOrElse(fail("refused"))
    t.setQuarantined("n1", true)
    t.probed(moved, 5L, None)
    val now = t.snapshot(moved)
    now.healthy shouldBe true
    now.unhealthy shouldBe None
    now.lastProbeAtMs shouldBe Some(5L)
    now.localFilesNotOff shouldBe None
    now.inFlight shouldBe 1
    now.held shouldBe 1
    now.quarantined shouldBe true
    // The new process is the one measured now, so the old one reads as not checked.
    t.snapshot(old).unhealthy.map(_.code) shouldBe Some("not_checked")

  it should "start a run of failures afresh on another process" in:
    val t = new NodeLoadTracker
    t.probed(old, 1L, Some(down))
    t.probed(moved, 7L, Some(NodeUnhealthy.ProbeLost))
    t.snapshot(moved).unhealthy.map(_.sinceMs) shouldBe Some(7L)

  it should "never let a statement's outcome on one process touch another's health" in:
    val t = new NodeLoadTracker
    t.probed(moved, 5L, None)
    t.lost(old, NodeUnhealthy.StatementLost, 6L)
    t.snapshot(moved).healthy shouldBe true
    t.probed(old, 7L, Some(down))
    t.served(moved)
    t.snapshot(old).healthy shouldBe false
    t.snapshot(moved).routable shouldBe false
    // On its own process a statement's outcome counts, as before.
    t.lost(old, NodeUnhealthy.StatementLost, 8L)
    t.snapshot(old).unhealthy.map(_.code) shouldBe Some("statement_failed")
    t.served(old)
    t.snapshot(old).healthy shouldBe true

  it should "take the first process measured for a node whose entry names none" in:
    val t = new NodeLoadTracker
    t.setQuarantined("n1", true)
    t.served(moved)
    t.snapshot(moved).healthy shouldBe true
    t.snapshot(moved).quarantined shouldBe true
    t.snapshot(old).unhealthy.map(_.code) shouldBe Some("not_checked")

  it should "set, lift or keep the local-files hold with the probe's answer" in:
    val t = new NodeLoadTracker
    t.probed(old, 1L, Some(NodeUnhealthy.localFilesOn("on")), hold = Some(Some("on")))
    t.snapshot(old).localFilesNotOff shouldBe Some("on")
    // A probe that failed before the read leaves the hold, and a statement's success lifts nothing.
    t.probed(old, 2L, Some(NodeUnhealthy.ProbeLost), hold = None)
    t.served(old)
    t.snapshot(old).localFilesNotOff shouldBe Some("on")
    t.snapshot(old).routable shouldBe false
    t.probed(old, 3L, None, hold = Some(None))
    t.snapshot(old).routable shouldBe true
