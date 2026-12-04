package ai.starlake.quack.ondemand.state

import ai.starlake.quack.model.{
  Pool,
  PoolKey,
  Role,
  RoleDistribution,
  RunningNode,
  Tenant,
  TenantDb,
  TenantDbKind
}
import ai.starlake.quack.ondemand.state.testkit.TestPostgres
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.nio.file.{Files, Paths}
import java.time.Instant
import java.util.concurrent.{CountDownLatch, Executors}
import scala.concurrent.duration.DurationInt
import scala.concurrent.{Await, ExecutionContext, Future}
import scala.util.Try

/** Test harness over one store: `backdate` moves a server's last heartbeat into the past. */
trait FleetStoreHarness:
  def store: FleetServerStore
  def backdate(name: String, seconds: Long): Unit

  /** Moves a server's claimed_at `seconds` into the past (the store clock advancing on a claim). */
  def backdateClaim(name: String, seconds: Long): Unit

  /** Clears an approved server's source binding, as the 0042 upgrade leaves pre-existing rows. */
  def unbind(name: String): Unit

  /** Writes a node row for `nodeId`, as a supervisor does once a start returns. */
  def trackNode(nodeId: String): Unit

  /** Publishes `n` through the control-plane store this fleet store fences (its publishNode). */
  def publishNode(n: RunningNode): Boolean

  /** Whether the control-plane store holds a node row for `nodeId`. */
  def nodeRowExists(nodeId: String): Boolean

trait FleetServerStoreBehaviour { this: AnyFlatSpec & Matchers =>

  def hb(
      name: String,
      host: String = "10.0.0.1",
      port: Int = 21900,
      memoryBytes: Option[Long] = Some(64L << 30),
      node: NodeReport = NodeReport(0, None, "none", None, None, None),
      autoApprove: Boolean = true,
      source: Option[String] = Some("10.0.0.1")
  ): Heartbeat =
    Heartbeat(
      name,
      host,
      port,
      Some("0.9.7"),
      Some("linux"),
      Some("1.5.5"),
      Some(16),
      memoryBytes,
      node,
      sourceAddr = source,
      autoApprove = autoApprove
    )

  def assignment(nodeId: String): FleetAssignment =
    FleetAssignment(
      0,
      nodeId,
      PoolKey("acme", "db", "bi"),
      21900,
      "tok",
      "memory",
      Map("pgHost" -> "h"),
      "",
      "",
      ""
    )

  /** A started fleet node of the pool acme/db/bi, as a start returns it for `claim`. */
  def startedNode(nodeId: String, server: Option[String], token: String): RunningNode =
    RunningNode(
      nodeId = nodeId,
      poolKey = PoolKey("acme", "db", "bi"),
      role = Role.Dual,
      host = "10.0.0.1",
      port = 21900,
      token = token,
      pid = None,
      podName = None,
      startedAt = Instant.parse("2026-01-01T00:00:00Z"),
      serverName = server
    )

  def storeBehaviour(withStore: (FleetStoreHarness => Unit) => Unit): Unit =

    it should "publishNode write a fleet node's row only while its server holds the node's claim" in
      withStore { h =>
        val s = h.store
        s.recordHeartbeat(hb("a"))
        val token = s.claim(assignment("n1"), 30, None).toOption.get.assignment.get.token
        // Another token is another start of the slot: not this node's claim.
        h.publishNode(startedNode("n1", Some("a"), "another")) shouldBe false
        h.nodeRowExists("n1") shouldBe false
        h.publishNode(startedNode("n1", Some("a"), token)) shouldBe true
        h.nodeRowExists("n1") shouldBe true
      }

    it should "publishNode write nothing for a claim a drain released before the publication" in
      withStore { h =>
        val s = h.store
        s.recordHeartbeat(hb("a"))
        val token = s.claim(assignment("n1"), 30, None).toOption.get.assignment.get.token
        s.drainServer("a") shouldBe Some("n1")
        h.publishNode(startedNode("n1", Some("a"), token)) shouldBe false
        h.nodeRowExists("n1") shouldBe false
      }

    it should "publishNode write nothing for a claim an orphan release cleared" in withStore { h =>
      val s = h.store
      s.recordHeartbeat(hb("a"))
      val row   = s.claim(assignment("n1"), 30, None).toOption.get
      val claim = FleetClaim.of(row).get
      h.backdateClaim("a", 120)
      s.releaseOrphanClaim(claim, olderThanSec = 60, deadAfterSec = Some(600)) shouldBe true
      h.publishNode(startedNode("n1", Some("a"), claim.token)) shouldBe false
      h.nodeRowExists("n1") shouldBe false
    }

    it should "releaseOrphanClaim keep a claim whose node publishNode wrote" in withStore { h =>
      val s = h.store
      s.recordHeartbeat(hb("a"))
      val row   = s.claim(assignment("n1"), 30, None).toOption.get
      val claim = FleetClaim.of(row).get
      h.publishNode(startedNode("n1", Some("a"), claim.token)) shouldBe true
      h.backdateClaim("a", 120)
      s.releaseOrphanClaim(claim, olderThanSec = 60, deadAfterSec = Some(600)) shouldBe false
      s.get("a").get.assignedNodeId shouldBe Some("n1")
    }

    it should "publishNode write a node with no server name without any claim" in withStore { h =>
      h.publishNode(startedNode("n1", None, "tok")) shouldBe true
      h.nodeRowExists("n1") shouldBe true
    }

    it should "insert on the first heartbeat and update afterwards, silentSeconds from the store clock" in withStore {
      h =>
        val s = h.store
        s.recordHeartbeat(hb("a")) shouldBe HeartbeatOutcome.Joined
        val joinedAt = s.get("a").get.joinedAt
        s.recordHeartbeat(hb("a")) shouldBe HeartbeatOutcome.Updated
        val row = s.get("a").get
        row.joinedAt shouldBe joinedAt // an update never moves the join time
        row.nodeState shouldBe "none"
        row.silentSeconds should be < 5L
        row.cpus shouldBe Some(16)
        h.backdate("a", 120)
        s.get("a").get.silentSeconds should be >= 120L
    }

    it should "store the labels of the first heartbeat" in withStore { h =>
      val s = h.store
      s.recordHeartbeat(hb("a").copy(labels = Some(Map("disktype" -> "ssd"))))
      s.get("a").get.labels shouldBe Map("disktype" -> "ssd")
    }

    it should "replace labels when a heartbeat sends a new set, and clear them with an empty one" in withStore {
      h =>
        val s = h.store
        s.recordHeartbeat(hb("a").copy(labels = Some(Map("disktype" -> "ssd"))))
        s.recordHeartbeat(hb("a").copy(labels = Some(Map("zone" -> "eu", "gpu" -> "a100"))))
        s.get("a").get.labels shouldBe Map("zone" -> "eu", "gpu" -> "a100")
        s.recordHeartbeat(hb("a").copy(labels = Some(Map.empty)))
        s.get("a").get.labels shouldBe Map.empty
    }

    it should "leave stored labels untouched when a heartbeat sends none" in withStore { h =>
      val s = h.store
      s.recordHeartbeat(hb("a").copy(labels = Some(Map("disktype" -> "ssd"))))
      s.recordHeartbeat(hb("a").copy(labels = None)) shouldBe HeartbeatOutcome.Updated
      s.get("a").get.labels shouldBe Map("disktype" -> "ssd")
    }

    it should "write no labels on a refused heartbeat" in withStore { h =>
      val s = h.store
      s.recordHeartbeat(hb("a").copy(labels = Some(Map("disktype" -> "ssd"))))
      s.recordHeartbeat(
        hb("a", host = "10.0.0.9").copy(labels = Some(Map("disktype" -> "hdd")))
      ) shouldBe HeartbeatOutcome.AddressChangeRefused
      s.get("a").get.labels shouldBe Map("disktype" -> "ssd")
    }

    it should "keep the assignment and epoch when a busy server is relabeled" in withStore { h =>
      val s = h.store
      s.recordHeartbeat(hb("a").copy(labels = Some(Map("disktype" -> "ssd"))))
      s.claim(assignment("n1"), 30, None).map(_.name) shouldBe Right("a")
      val before = s.get("a").get
      s.recordHeartbeat(hb("a").copy(labels = Some(Map("disktype" -> "hdd"))))
      val after = s.get("a").get
      after.labels shouldBe Map("disktype" -> "hdd")
      (after.assignedNodeId, after.assignmentEpoch) shouldBe
        (before.assignedNodeId, before.assignmentEpoch)
    }

    it should "claim the oldest reachable schedulable free server exactly once under contention" in withStore {
      h =>
        val s = h.store
        s.recordHeartbeat(hb("early")); h.backdate("early", 1) // joined first
        s.recordHeartbeat(hb("late"))
        s.recordHeartbeat(hb("stale")); h.backdate("stale", 120)
        s.recordHeartbeat(hb("drained")); s.setUnschedulable("drained", true) shouldBe true
        val pool           = Executors.newFixedThreadPool(2)
        val latch          = new CountDownLatch(1)
        def go(id: String) = pool.submit { () => latch.await(); s.claim(assignment(id), 30, None) }
        val (f1, f2)       = (go("n1"), go("n2"))
        latch.countDown()
        val claimed = List(f1.get(), f2.get()).flatMap(_.toOption).map(_.name)
        pool.shutdown()
        claimed.toSet shouldBe Set("early", "late")
        s.claim(assignment("n3"), 30, None) shouldBe Left(ClaimMiss.NoneFree)
        s.get("early").get.assignedNodeId should (be(Some("n1")) or be(Some("n2")))
        s.get("early").get.assignmentEpoch shouldBe 1L
        s.get("early").get.assignment.map(_.epoch) shouldBe Some(1L)
        s.get("early").get.claimedAt shouldBe defined
    }

    it should "apply the memory-fit predicate and report NoneFits" in withStore { h =>
      val s = h.store
      s.recordHeartbeat(hb("small", memoryBytes = Some(16L << 30)))
      s.recordHeartbeat(hb("unknown", memoryBytes = None))
      s.claim(assignment("n1"), 30, Some(64L << 30)).map(_.name) shouldBe Right(
        "unknown"
      ) // no capacity = eligible
      s.claim(assignment("n2"), 30, Some(64L << 30)) shouldBe Left(ClaimMiss.NoneFits)
      s.claim(assignment("n2"), 30, Some(8L << 30)).map(_.name) shouldBe Right("small")
    }

    val ssd = Map("disktype" -> "ssd")

    it should "claim only a server whose labels contain the selector" in withStore { h =>
      val s = h.store
      s.recordHeartbeat(hb("plain")); h.backdate("plain", 1) // joined first
      s.recordHeartbeat(hb("ssd").copy(labels = Some(ssd)))
      s.claim(assignment("n1"), 30, None, ssd).map(_.name) shouldBe Right("ssd")
      s.get("plain").get.assignedNodeId shouldBe None
    }

    it should "report NoneMatch when free servers exist but none carries the selector" in withStore {
      h =>
        val s = h.store
        s.recordHeartbeat(hb("plain"))
        s.recordHeartbeat(hb("hdd").copy(labels = Some(Map("disktype" -> "hdd"))))
        s.claim(assignment("n1"), 30, None, ssd) shouldBe Left(ClaimMiss.NoneMatch)
        // The selector is judged before the memory: nothing matching is NoneMatch, not NoneFits.
        s.claim(assignment("n1"), 30, Some(1L << 50), ssd) shouldBe Left(ClaimMiss.NoneMatch)
        s.list().flatMap(_.assignedNodeId) shouldBe Nil
    }

    it should "report NoneFits when servers carry the selector but none has the memory" in withStore {
      h =>
        val s = h.store
        s.recordHeartbeat(hb("small", memoryBytes = Some(8L << 30)).copy(labels = Some(ssd)))
        s.recordHeartbeat(hb("big", memoryBytes = Some(128L << 30))) // fits, but no label
        s.claim(assignment("n1"), 30, Some(64L << 30), ssd) shouldBe Left(ClaimMiss.NoneFits)
        s.claim(assignment("n1"), 30, None, ssd).map(_.name) shouldBe Right("small")
        s.claim(assignment("n2"), 30, None).map(_.name) shouldBe Right("big")
        // Nothing free at all: NoneFree, whatever the selector.
        s.claim(assignment("n3"), 30, None, ssd) shouldBe Left(ClaimMiss.NoneFree)
    }

    it should "prefer the plain server for an unconstrained claim even when a labeled one joined first" in withStore {
      h =>
        val s = h.store
        s.recordHeartbeat(hb("big").copy(labels = Some(Map("tier" -> "highmem"))))
        h.backdate("big", 1) // joined first
        s.recordHeartbeat(hb("plain"))
        s.claim(assignment("n1"), 30, None).map(_.name) shouldBe Right("plain")
        s.claim(assignment("n2"), 30, None).map(_.name) shouldBe Right("big")
    }

    it should "prefer the server with the fewest extra labels for a constrained claim" in withStore {
      h =>
        val s = h.store
        s.recordHeartbeat(hb("a").copy(labels = Some(ssd + ("tier" -> "highmem"))))
        h.backdate("a", 1) // joined first
        s.recordHeartbeat(hb("b").copy(labels = Some(ssd)))
        s.claim(assignment("n1"), 30, None, ssd).map(_.name) shouldBe Right("b")
    }

    it should "match labels case-sensitively" in withStore { h =>
      val s = h.store
      s.recordHeartbeat(hb("upperKey").copy(labels = Some(Map("DiskType" -> "ssd"))))
      s.recordHeartbeat(hb("upperValue").copy(labels = Some(Map("disktype" -> "SSD"))))
      s.claim(assignment("n1"), 30, None, ssd) shouldBe Left(ClaimMiss.NoneMatch)
    }

    it should "claimReplacing rolls back on NoneMatch" in withStore { h =>
      val s = h.store
      s.recordHeartbeat(hb("old").copy(labels = Some(ssd)))
      s.claim(assignment("n1"), 30, None, ssd).map(_.name) shouldBe Right("old")
      h.backdate("old", 120)         // unreachable holder
      s.recordHeartbeat(hb("plain")) // free, but without the label
      s.claimReplacing(assignment("n1"), 30, None, ssd) shouldBe Left(ClaimMiss.NoneMatch)
      // Rolled back: the old holder keeps its assignment, epoch and claim; plain stays free.
      val kept = s.get("old").get
      (kept.assignedNodeId, kept.assignmentEpoch, kept.assignment.map(_.epoch)) shouldBe (
        Some("n1"),
        1L,
        Some(1L)
      )
      kept.claimedAt shouldBe defined
      s.get("plain").get.assignedNodeId shouldBe None
    }

    it should "report claimAgeSeconds from the store clock, None when free" in withStore { h =>
      val s = h.store
      s.recordHeartbeat(hb("a"))
      s.get("a").get.claimAgeSeconds shouldBe None
      s.claim(assignment("n1"), 30, None).isRight shouldBe true
      s.get("a").get.claimAgeSeconds.get should be < 5L
      h.backdateClaim("a", 120)
      s.get("a").get.claimAgeSeconds.get should be >= 120L
      s.byNodeId("n1").get.claimAgeSeconds.get should be >= 120L
      s.list().head.claimAgeSeconds.get should be >= 120L
      s.release("n1") shouldBe Some("a")
      s.get("a").get.claimAgeSeconds shouldBe None
    }

    it should "stamp the server's node_port into the claimed assignment" in withStore { h =>
      val s = h.store
      s.recordHeartbeat(hb("a", port = 21977))
      val claimed = s.claim(assignment("n1").copy(port = 0), 30, None).toOption.get
      claimed.assignment.map(_.port) shouldBe Some(21977)
      s.get("a").get.assignment.map(_.port) shouldBe Some(21977)
    }

    it should "release by node id, bump the epoch and clear claimedAt" in withStore { h =>
      val s = h.store
      s.recordHeartbeat(hb("a"))
      s.claim(assignment("n1"), 30, None).map(_.name) shouldBe Right("a")
      s.release("n1") shouldBe Some("a")
      val row = s.get("a").get
      (row.assignedNodeId, row.assignment, row.assignmentEpoch, row.claimedAt) shouldBe (
        None,
        None,
        2L,
        None
      )
      s.release("n1") shouldBe None
    }

    it should "releaseClaim release only the claim it names" in withStore { h =>
      val s = h.store
      s.recordHeartbeat(hb("a"))
      val first = FleetClaim.of(s.claim(assignment("n1"), 30, None).toOption.get).get
      // Replaced in place: the same server and node id, a new claim.
      val second = FleetClaim
        .of(
          s.claimReplacing(assignment("n1").copy(token = "tok-2"), 30, None).toOption.get
        )
        .get
      second.server shouldBe first.server
      s.releaseClaim(first) shouldBe false
      s.get("a").get.assignedNodeId shouldBe Some("n1")
      s.releaseClaim(second) shouldBe true
      s.get("a").get.assignedNodeId shouldBe None
    }

    it should "releaseClaim leave a claim made after the server was removed and joined again" in
      withStore { h =>
        val s = h.store
        s.recordHeartbeat(hb("a"))
        val before = s.claim(assignment("n1"), 30, None).toOption.get
        s.release("n1")
        s.delete("a") shouldBe true
        s.recordHeartbeat(hb("a"))
        val after = s.claim(assignment("n1").copy(token = "tok-2"), 30, None).toOption.get
        // The epoch restarts with the new row, so (server, node id, epoch) repeats.
        after.assignmentEpoch shouldBe before.assignmentEpoch
        s.releaseClaim(FleetClaim.of(before).get) shouldBe false
        s.get("a").get.assignedNodeId shouldBe Some("n1")
      }

    it should "releaseOrphanClaim release an expired claim only while its node is not running" in
      withStore { h =>
        val s = h.store
        s.recordHeartbeat(hb("a"))
        val row   = s.claim(assignment("n1"), 30, None).toOption.get
        val claim = FleetClaim.of(row).get
        s.releaseOrphanClaim(claim, olderThanSec = 60, deadAfterSec = Some(600)) shouldBe false
        h.backdateClaim("a", 120)
        s.recordHeartbeat(
          hb(
            "a",
            node = NodeReport(row.assignmentEpoch, Some("n1"), "running", Some(1L), None, None)
          )
        )
        s.releaseOrphanClaim(claim, olderThanSec = 60, deadAfterSec = Some(600)) shouldBe false
        s.get("a").get.assignedNodeId shouldBe Some("n1")
        s.recordHeartbeat(
          hb("a", node = NodeReport(row.assignmentEpoch, Some("n1"), "starting", None, None, None))
        )
        s.releaseOrphanClaim(claim, olderThanSec = 60, deadAfterSec = Some(600)) shouldBe true
        s.get("a").get.assignedNodeId shouldBe None
      }

    it should "store the token digest of the latest report" in
      withStore { h =>
        val s      = h.store
        val digest = FleetClaim.tokenSha256("tok")
        s.recordHeartbeat(hb("a"))
        s.get("a").get.nodeTokenSha256 shouldBe None
        s.recordHeartbeat(
          hb(
            "a",
            node =
              NodeReport(1, Some("n1"), "running", None, None, None, tokenSha256 = Some(digest))
          )
        )
        s.get("a").get.nodeTokenSha256 shouldBe Some(digest)
      }

    it should "releaseOrphanClaim keep an expired claim whose node a node row tracks" in
      withStore { h =>
        val s = h.store
        s.recordHeartbeat(hb("a"))
        val row   = s.claim(assignment("n1"), 30, None).toOption.get
        val claim = FleetClaim.of(row).get
        h.backdateClaim("a", 120)
        s.recordHeartbeat(
          hb("a", node = NodeReport(row.assignmentEpoch, Some("n1"), "failed", None, None, None))
        )
        h.trackNode("n1")
        s.releaseOrphanClaim(claim, olderThanSec = 60, deadAfterSec = Some(600)) shouldBe false
        s.get("a").get.assignedNodeId shouldBe Some("n1")
      }

    // A maintenance or merge node has no node row: only the report about its own claim protects
    // it. A late `stopped` about the previous claim on the server must not read as this one's.
    it should "releaseOrphanClaim keep a claim whose stored report names an earlier claim" in
      withStore { h =>
        val s                 = h.store
        def digest(t: String) = Some(FleetClaim.tokenSha256(t))
        s.recordHeartbeat(hb("a"))
        val rowA   = s.claim(assignment("n1").copy(token = "tok-a"), 30, None).toOption.get
        val claimA = FleetClaim.of(rowA).get
        val epochA = rowA.assignmentEpoch
        def reportA(state: String) =
          NodeReport(epochA, Some("n1"), state, None, None, None, tokenSha256 = digest("tok-a"))
        s.recordHeartbeat(hb("a", node = reportA("running")))
        s.recordHeartbeat(hb("a", node = reportA("stopped")))
        s.releaseClaim(claimA) shouldBe true
        val rowB   = s.claim(assignment("n2").copy(token = "tok-b"), 30, None).toOption.get
        val claimB = FleetClaim.of(rowB).get
        def reportB(state: String) = NodeReport(
          rowB.assignmentEpoch,
          Some("n2"),
          state,
          Some(7L),
          None,
          None,
          tokenSha256 = digest("tok-b")
        )
        s.recordHeartbeat(hb("a", node = reportB("running")))
        // A's stop confirmation, sent before B's report and recorded after it.
        s.recordHeartbeat(hb("a", node = reportA("stopped")))
        s.get("a").get.nodeState shouldBe "stopped"
        h.backdateClaim("a", 120)
        s.releaseOrphanClaim(claimB, olderThanSec = 60, deadAfterSec = Some(600)) shouldBe false
        s.get("a").get.assignedNodeId shouldBe Some("n2")
        // B's own failure is about B: the claim goes.
        s.recordHeartbeat(hb("a", node = reportB("failed")))
        s.releaseOrphanClaim(claimB, olderThanSec = 60, deadAfterSec = Some(600)) shouldBe true
        s.get("a").get.assignedNodeId shouldBe None
      }

    // A server reports `none` until its join process has run a node. A `none` recorded before the
    // claim (a heartbeat whose transaction began before it) says nothing about the claim; one
    // recorded after it, once the claim is past its startup window, says the server runs nothing.
    it should "releaseOrphanClaim judge a `none` report only when recorded after the claim" in
      withStore { h =>
        val s = h.store
        s.recordHeartbeat(hb("a"))
        val claim = FleetClaim.of(s.claim(assignment("n1"), 30, None).toOption.get).get
        h.backdateClaim("a", 120)
        h.backdate("a", 200)
        s.get("a").get.nodeState shouldBe "none"
        s.releaseOrphanClaim(claim, olderThanSec = 60, deadAfterSec = Some(600)) shouldBe false
        s.get("a").get.assignedNodeId shouldBe Some("n1")
        s.recordHeartbeat(hb("a"))
        s.releaseOrphanClaim(claim, olderThanSec = 60, deadAfterSec = Some(600)) shouldBe true
        s.get("a").get.assignedNodeId shouldBe None
      }

    // Liveness bound: a report about another claim keeps a claim only while its server lives. Past
    // the silence at which the fleet calls a server dead, the claim goes whatever the report says.
    it should "releaseOrphanClaim release a foreign-report claim once its server is dead" in
      withStore { h =>
        val s = h.store
        s.recordHeartbeat(hb("a"))
        val row   = s.claim(assignment("n1").copy(token = "tok-b"), 30, None).toOption.get
        val claim = FleetClaim.of(row).get
        h.backdateClaim("a", 120)
        s.recordHeartbeat(
          hb(
            "a",
            node = NodeReport(
              row.assignmentEpoch - 1,
              Some("n0"),
              "stopped",
              None,
              None,
              None,
              tokenSha256 = Some(FleetClaim.tokenSha256("tok-old"))
            )
          )
        )
        s.releaseOrphanClaim(claim, olderThanSec = 60, deadAfterSec = Some(600)) shouldBe false
        h.backdate("a", 700)
        s.get("a").get.nodeTokenSha256 shouldBe Some(FleetClaim.tokenSha256("tok-old"))
        // A fleet that never calls a server dead (reassignAfterSec = -1) keeps it.
        s.releaseOrphanClaim(claim, olderThanSec = 60, deadAfterSec = None) shouldBe false
        s.releaseOrphanClaim(claim, olderThanSec = 60, deadAfterSec = Some(800)) shouldBe false
        s.releaseOrphanClaim(claim, olderThanSec = 60, deadAfterSec = Some(600)) shouldBe true
        s.get("a").get.assignedNodeId shouldBe None
      }

    it should "releaseOrphanClaim release a claim on a server silent since before it once dead" in
      withStore { h =>
        val s = h.store
        s.recordHeartbeat(hb("a"))
        val claim = FleetClaim.of(s.claim(assignment("n1"), 30, None).toOption.get).get
        h.backdateClaim("a", 120)
        h.backdate("a", 300)
        s.releaseOrphanClaim(claim, olderThanSec = 60, deadAfterSec = Some(600)) shouldBe false
        h.backdate("a", 700)
        s.releaseOrphanClaim(claim, olderThanSec = 60, deadAfterSec = Some(600)) shouldBe true
        s.get("a").get.assignedNodeId shouldBe None
      }

    it should "releaseOrphanClaim keep a running claim on a server not yet dead" in
      withStore { h =>
        val s = h.store
        s.recordHeartbeat(hb("a"))
        val row   = s.claim(assignment("n1"), 30, None).toOption.get
        val claim = FleetClaim.of(row).get
        h.backdateClaim("a", 120)
        s.recordHeartbeat(
          hb(
            "a",
            node = NodeReport(
              row.assignmentEpoch,
              Some("n1"),
              "running",
              Some(1L),
              None,
              None,
              tokenSha256 = Some(FleetClaim.tokenSha256("tok"))
            )
          )
        )
        h.backdate("a", 500)
        s.releaseOrphanClaim(claim, olderThanSec = 60, deadAfterSec = Some(600)) shouldBe false
        s.get("a").get.assignedNodeId shouldBe Some("n1")
      }

    // A join process of an earlier release sends no digest: its report is judged as before, by
    // its state alone.
    it should "releaseOrphanClaim judge a report without a digest by its state alone" in
      withStore { h =>
        val s = h.store
        s.recordHeartbeat(hb("a"))
        val row   = s.claim(assignment("n1"), 30, None).toOption.get
        val claim = FleetClaim.of(row).get
        h.backdateClaim("a", 120)
        s.recordHeartbeat(
          hb(
            "a",
            node = NodeReport(row.assignmentEpoch - 1, Some("n0"), "stopped", None, None, None)
          )
        )
        s.releaseOrphanClaim(claim, olderThanSec = 60, deadAfterSec = Some(600)) shouldBe true
        s.get("a").get.assignedNodeId shouldBe None
      }

    it should "drainServer mark the server unschedulable and release what it holds" in
      withStore { h =>
        val s = h.store
        s.recordHeartbeat(hb("a"))
        s.recordHeartbeat(hb("b", host = "10.0.0.2", source = Some("10.0.0.2")))
        s.claim(assignment("n1"), 30, None).map(_.name) shouldBe Right("a")
        s.drainServer("a") shouldBe Some("n1")
        s.get("a").map(r => (r.unschedulable, r.assignedNodeId)) shouldBe Some((true, None))
        s.claim(assignment("n1").copy(token = "tok-2"), 30, None).map(_.name) shouldBe Right("b")
        s.drainServer("a") shouldBe None
        s.get("b").get.assignedNodeId shouldBe Some("n1")
        s.drainServer("ghost") shouldBe None
      }

    it should "claimReplacing release the old holder only when a replacement exists" in withStore {
      h =>
        val s = h.store
        s.recordHeartbeat(hb("old"))
        s.claim(assignment("n1"), 30, None).map(_.name) shouldBe Right("old")
        h.backdate("old", 120) // unreachable holder, nothing else free
        s.claimReplacing(assignment("n1"), 30, None) shouldBe Left(ClaimMiss.NoneFree)
        // Rolled back: the old holder keeps its assignment, epoch and claim.
        val kept = s.get("old").get
        (kept.assignedNodeId, kept.assignmentEpoch, kept.assignment.map(_.epoch)) shouldBe (
          Some("n1"),
          1L,
          Some(1L)
        )
        kept.claimedAt shouldBe defined
        // A memory miss rolls back too.
        s.recordHeartbeat(hb("small", memoryBytes = Some(8L << 30)))
        s.claimReplacing(assignment("n1"), 30, Some(64L << 30)) shouldBe Left(ClaimMiss.NoneFits)
        s.get("old").get.assignedNodeId shouldBe Some("n1")
        // A replacement exists: the old holder is released (epoch bumped) and the new one claimed.
        s.recordHeartbeat(hb("fresh"))
        s.claimReplacing(assignment("n1"), 30, Some(16L << 30)).map(_.name) shouldBe Right("fresh")
        val released = s.get("old").get
        (released.assignedNodeId, released.assignment, released.assignmentEpoch) shouldBe (
          None,
          None,
          2L
        )
        released.claimedAt shouldBe None
        s.list().count(_.assignedNodeId.contains("n1")) shouldBe 1
        // With no current holder it is a plain claim.
        s.claimReplacing(assignment("n2"), 30, None).map(_.name) shouldBe Right("small")
    }

    it should "claimReplacing re-claim a reachable stale holder in place with a new epoch" in withStore {
      h =>
        val s = h.store
        s.recordHeartbeat(hb("a")); h.backdate("a", 1) // joined first
        s.claim(assignment("n1"), 30, None).map(_.name) shouldBe Right("a")
        s.recordHeartbeat(hb("a")) // still reachable
        s.recordHeartbeat(hb("b"))
        val row = s.claimReplacing(assignment("n1").copy(token = "tok2"), 30, None).toOption.get
        row.name shouldBe "a"
        row.assignmentEpoch shouldBe 3L // claim 1, release 2, re-claim 3
        row.assignment.map(a => (a.epoch, a.token)) shouldBe Some((3L, "tok2"))
        s.get("b").get.assignedNodeId shouldBe None
        // A drained holder is never re-claimed in place, and keeps the slot with nowhere to go.
        s.setUnschedulable("a", true)
        s.claimReplacing(assignment("n1"), 30, None).map(_.name) shouldBe Right("b")
        s.get("a").get.assignedNodeId shouldBe None
        s.setUnschedulable("b", true)
        s.claimReplacing(assignment("n1"), 30, None) shouldBe Left(ClaimMiss.NoneFree)
        s.get("b").get.assignedNodeId shouldBe Some("n1")
    }

    it should "refuse an address change on any known name unless drained" in withStore { h =>
      val s = h.store
      s.recordHeartbeat(hb("a", host = "10.0.0.1"))
      s.recordHeartbeat(hb("a", host = "10.0.0.9")) shouldBe HeartbeatOutcome.AddressChangeRefused
      s.get("a").get.advertiseHost shouldBe "10.0.0.1"
      s.setUnschedulable("a", true)
      s.recordHeartbeat(hb("a", host = "10.0.0.9")) shouldBe HeartbeatOutcome.Updated
      s.get("a").get.advertiseHost shouldBe "10.0.0.9"
    }

    it should "store the node report, find a row by node id, and mark a stale epoch" in withStore {
      h =>
        val s = h.store
        s.recordHeartbeat(hb("a"))
        s.claim(assignment("n1"), 30, None)
        val t0 = Instant.parse("2026-09-25T10:00:00Z")
        s.recordHeartbeat(
          hb("a", node = NodeReport(1, Some("n1"), "running", Some(42L), None, Some(t0)))
        )
        val row = s.byNodeId("n1").get
        (row.nodeState, row.nodePid, row.nodeStartedAt) shouldBe ("running", Some(42L), Some(t0))
        s.recordHeartbeat(
          hb("a", node = NodeReport(0, Some("n1"), "running", None, None, None))
        ) shouldBe HeartbeatOutcome.Updated
        s.get("a").get.nodeState shouldBe "stale"
    }

    it should "store a failed node's error and suggested action, clearing both on recovery" in withStore {
      h =>
        val s = h.store
        s.recordHeartbeat(hb("a"))
        s.claim(assignment("n1"), 30, None)
        s.recordHeartbeat(
          hb(
            "a",
            node = NodeReport(
              1,
              Some("n1"),
              "failed",
              None,
              Some("Address already in use"),
              None,
              action = Some("another process holds port 21900")
            )
          )
        )
        s.get("a").map(r => (r.nodeError, r.nodeAction)) shouldBe
          Some((Some("Address already in use"), Some("another process holds port 21900")))
        s.recordHeartbeat(
          hb("a", node = NodeReport(1, Some("n1"), "running", Some(7L), None, None))
        )
        s.get("a").map(r => (r.nodeError, r.nodeAction)) shouldBe Some((None, None))
    }

    it should "mark a report for another node id stale even when the epoch matches" in withStore {
      h =>
        val s = h.store
        s.recordHeartbeat(hb("a"))
        s.claim(assignment("n1"), 30, None).map(_.assignmentEpoch) shouldBe Right(1L)
        s.recordHeartbeat(
          hb("a", node = NodeReport(1, Some("other"), "running", Some(7L), None, None))
        ) shouldBe HeartbeatOutcome.Updated
        s.get("a").get.nodeState shouldBe "stale"
    }

    it should "store a stopped report with a stale epoch as stopped" in withStore { h =>
      val s = h.store
      s.recordHeartbeat(hb("a"))
      s.claim(assignment("n1"), 30, None)
      s.recordHeartbeat(hb("a", node = NodeReport(1, Some("n1"), "running", Some(4L), None, None)))
      s.release("n1") shouldBe Some("a") // epoch 2, no node id
      // The join process confirms the stop of the node it last ran, under that node's epoch.
      s.recordHeartbeat(hb("a", node = NodeReport(1, Some("n1"), "stopped", None, None, None)))
      s.get("a").get.nodeState shouldBe "stopped"
    }

    it should "let setAssignment rewrite the json without touching the epoch" in withStore { h =>
      val s = h.store
      s.recordHeartbeat(hb("a"))
      val row = s.claim(assignment("n1"), 30, None).toOption.get
      s.setAssignment("a", row.assignment.get.copy(port = 22000))
      s.get("a").get.assignment.map(_.port) shouldBe Some(22000)
      s.get("a").get.assignmentEpoch shouldBe 1L
    }

    it should "delete (cascading the heartbeat) and list" in withStore { h =>
      val s = h.store
      s.recordHeartbeat(hb("a")); s.recordHeartbeat(hb("b"))
      s.list().map(_.name).sorted shouldBe List("a", "b")
      s.delete("a") shouldBe true
      s.delete("a") shouldBe false
      s.list().map(_.name) shouldBe List("b")
      s.recordHeartbeat(hb("a")) shouldBe HeartbeatOutcome.Joined // re-join after delete
    }

    it should "keep a server joined from outside the auto-approve list pending and never claim it" in withStore {
      h =>
        val s = h.store
        s.recordHeartbeat(hb("p", autoApprove = false)) shouldBe HeartbeatOutcome.Joined
        val row = s.get("p").get
        (row.approved, row.approvedBy, row.approvedAt) shouldBe (false, None, None)
        row.sourceAddr shouldBe Some("10.0.0.1")
        s.claim(assignment("n1"), 30, None) shouldBe Left(ClaimMiss.NoneFree)
    }

    it should "count a pending server as neither free nor fitting (NoneFree, not NoneFits)" in withStore {
      h =>
        val s = h.store
        s.recordHeartbeat(hb("small", memoryBytes = Some(8L << 30), autoApprove = false))
        s.claim(assignment("n1"), 30, Some(64L << 30)) shouldBe Left(ClaimMiss.NoneFree)
    }

    it should "approve a pending server on a later heartbeat whose source is now in the list" in withStore {
      h =>
        val s = h.store
        s.recordHeartbeat(hb("p", autoApprove = false))
        s.recordHeartbeat(hb("p")) shouldBe HeartbeatOutcome.Updated
        val row = s.get("p").get
        (row.approved, row.approvedBy) shouldBe (true, Some("auto"))
        row.approvedAt should not be empty
        s.claim(assignment("n1"), 30, None).map(_.name) shouldBe Right("p")
    }

    it should "never un-approve an approved server" in withStore { h =>
      val s = h.store
      s.recordHeartbeat(hb("a"))
      s.recordHeartbeat(hb("a", autoApprove = false))
      s.get("a").get.approved shouldBe true
    }

    it should "record the latest source address" in withStore { h =>
      val s = h.store
      // Pending throughout (autoApprove = false): an approved, bound row moving to an unknown
      // source is refused instead (see "refuse an approved server heartbeating from another
      // source" below), so a pending server is what exercises plain source tracking down to None.
      s.recordHeartbeat(hb("a", autoApprove = false, source = Some("10.0.0.1")))
      s.recordHeartbeat(hb("a", autoApprove = false, source = Some("10.0.0.2")))
      s.get("a").get.sourceAddr shouldBe Some("10.0.0.2")
      s.recordHeartbeat(hb("a", autoApprove = false, source = None))
      s.get("a").get.sourceAddr shouldBe None
    }

    it should "approve by admin once, keeping the first approver, NotFound for an unknown name" in withStore {
      h =>
        val s = h.store
        s.recordHeartbeat(hb("p", autoApprove = false))
        s.approve("p", "alice") shouldBe ApproveResult.Approved
        val first = s.get("p").get
        (first.approved, first.approvedBy) shouldBe (true, Some("alice"))
        s.approve("p", "bob") shouldBe ApproveResult.AlreadyApproved
        s.get("p").get.approvedBy shouldBe Some("alice")
        s.get("p").get.approvedAt shouldBe first.approvedAt
        s.get("p").get.approvedSource shouldBe first.approvedSource
        s.approve("ghost", "alice") shouldBe ApproveResult.NotFound
    }

    it should "refuse an admin approval while the server's source is unknown" in withStore { h =>
      val s = h.store
      s.recordHeartbeat(hb("p", autoApprove = false, source = None)) shouldBe
        HeartbeatOutcome.Joined
      s.approve("p", "alice") shouldBe ApproveResult.SourceUnknown
      val pending = s.get("p").get
      (pending.approved, pending.approvedBy, pending.approvedAt, pending.approvedSource) shouldBe
        (false, None, None, None)
      // Once a heartbeat carries a known source, the approval binds it.
      s.recordHeartbeat(hb("p", autoApprove = false, source = Some("10.0.0.3")))
      s.approve("p", "alice") shouldBe ApproveResult.Approved
      val row = s.get("p").get
      (row.approved, row.approvedBy, row.approvedSource) shouldBe
        (true, Some("alice"), Some("10.0.0.3"))
    }

    it should "refuse an address change for a pending server like any other" in withStore { h =>
      val s = h.store
      s.recordHeartbeat(hb("p", autoApprove = false))
      s.recordHeartbeat(hb("p", host = "10.0.0.9", autoApprove = false)) shouldBe
        HeartbeatOutcome.AddressChangeRefused
    }

    it should "forget approval on delete: a re-join is judged again" in withStore { h =>
      val s = h.store
      s.recordHeartbeat(hb("a")); s.delete("a")
      s.recordHeartbeat(hb("a", autoApprove = false)) shouldBe HeartbeatOutcome.Joined
      s.get("a").get.approved shouldBe false
    }

    it should "judge again a drained server that re-addresses" in withStore { h =>
      val s = h.store
      s.recordHeartbeat(hb("a", host = "10.0.0.1")) shouldBe HeartbeatOutcome.Joined
      s.get("a").get.approved shouldBe true
      s.setUnschedulable("a", true) shouldBe true
      s.recordHeartbeat(hb("a", host = "10.0.0.9", autoApprove = false)) shouldBe
        HeartbeatOutcome.Updated
      val moved = s.get("a").get
      moved.advertiseHost shouldBe "10.0.0.9"
      moved.approved shouldBe false
      moved.approvedBy shouldBe None
      moved.approvedAt shouldBe None
      s.recordHeartbeat(hb("a", host = "10.0.0.9", autoApprove = true)) shouldBe
        HeartbeatOutcome.Updated
      val again = s.get("a").get
      again.approved shouldBe true
      again.approvedBy shouldBe Some("auto")
    }

    it should "judge again a drained server that changes only its node port" in withStore { h =>
      val s = h.store
      s.recordHeartbeat(hb("a"))
      s.setUnschedulable("a", true)
      s.recordHeartbeat(hb("a", port = 21901, autoApprove = false)) shouldBe
        HeartbeatOutcome.Updated
      val moved = s.get("a").get
      moved.nodePort shouldBe 21901
      moved.approved shouldBe false
      moved.approvedBy shouldBe None
      moved.approvedAt shouldBe None
    }

    it should "keep the approval (and admin approver) of a drained server at its unchanged address" in withStore {
      h =>
        val s = h.store
        s.recordHeartbeat(hb("a", autoApprove = false))
        s.approve("a", "alice") shouldBe ApproveResult.Approved
        s.setUnschedulable("a", true)
        s.recordHeartbeat(hb("a", autoApprove = false)) shouldBe HeartbeatOutcome.Updated
        val row = s.get("a").get
        row.approved shouldBe true
        row.approvedBy shouldBe Some("alice")
    }

    it should "refuse a re-address of a drained server that still holds an assignment" in withStore {
      h =>
        val s = h.store
        s.recordHeartbeat(hb("a", host = "10.0.0.1"))
        s.claim(assignment("n1"), 30, None).isRight shouldBe true
        // drain = setUnschedulable then release: a heartbeat landing in between must not move the
        // server (which would reset its approval while it still holds the node).
        s.setUnschedulable("a", true)
        s.recordHeartbeat(hb("a", host = "10.0.0.9", autoApprove = false)) shouldBe
          HeartbeatOutcome.AddressChangeRefused
        s.recordHeartbeat(hb("a", port = 21901, autoApprove = false)) shouldBe
          HeartbeatOutcome.AddressChangeRefused
        val kept = s.get("a").get
        (kept.advertiseHost, kept.nodePort) shouldBe ("10.0.0.1", 21900)
        (kept.approved, kept.approvedBy) shouldBe (true, Some("auto"))
        kept.assignedNodeId shouldBe Some("n1")
        s.release("n1") shouldBe Some("a")
        s.recordHeartbeat(hb("a", host = "10.0.0.9", autoApprove = false)) shouldBe
          HeartbeatOutcome.Updated
        val moved = s.get("a").get
        moved.advertiseHost shouldBe "10.0.0.9"
        (moved.approved, moved.approvedBy, moved.approvedAt) shouldBe (false, None, None)
    }

    it should "bind an approved server to the source that approved it" in withStore { h =>
      val s = h.store
      s.recordHeartbeat(hb("a", source = Some("10.0.0.1")))
      s.get("a").get.approvedSource shouldBe Some("10.0.0.1")
      // A pending server is not bound; the heartbeat that auto-approves it binds its source.
      s.recordHeartbeat(hb("p", autoApprove = false, source = Some("10.0.0.5")))
      s.get("p").get.approvedSource shouldBe None
      s.recordHeartbeat(hb("p", source = Some("10.0.0.6"))) shouldBe HeartbeatOutcome.Updated
      val p = s.get("p").get
      (p.approved, p.approvedSource) shouldBe (true, Some("10.0.0.6"))
    }

    it should "refuse an approved server heartbeating from another source, row untouched" in withStore {
      h =>
        val s = h.store
        s.recordHeartbeat(hb("a", source = Some("10.0.0.1")))
        s.claim(assignment("n1"), 30, None).isRight shouldBe true
        h.backdate("a", 60)
        val before = s.get("a").get
        s.recordHeartbeat(hb("a", autoApprove = false, source = Some("10.6.6.6"))) shouldBe
          HeartbeatOutcome.SourceChangeRefused
        // An unknown source against a bound row is another source too.
        s.recordHeartbeat(hb("a", autoApprove = false, source = None)) shouldBe
          HeartbeatOutcome.SourceChangeRefused
        val after = s.get("a").get
        (after.approved, after.approvedBy, after.approvedAt) shouldBe
          (true, before.approvedBy, before.approvedAt)
        after.approvedSource shouldBe Some("10.0.0.1")
        after.sourceAddr shouldBe Some("10.0.0.1")
        after.lastHeartbeatAt shouldBe before.lastHeartbeatAt
        after.assignedNodeId shouldBe Some("n1")
        // Drained but still assigned: refused as well.
        s.setUnschedulable("a", true)
        s.recordHeartbeat(hb("a", autoApprove = false, source = Some("10.6.6.6"))) shouldBe
          HeartbeatOutcome.SourceChangeRefused
        // The genuine source is still a normal heartbeat.
        s.recordHeartbeat(hb("a", autoApprove = false, source = Some("10.0.0.1"))) shouldBe
          HeartbeatOutcome.Updated
    }

    it should "rebind an approved server that moves to another source inside the list" in withStore {
      h =>
        val s = h.store
        s.recordHeartbeat(hb("a", source = Some("10.0.0.1")))
        val first = s.get("a").get
        s.recordHeartbeat(hb("a", autoApprove = true, source = Some("10.0.0.2"))) shouldBe
          HeartbeatOutcome.Updated
        val row = s.get("a").get
        (row.approved, row.approvedBy, row.approvedAt) shouldBe
          (true, first.approvedBy, first.approvedAt)
        row.approvedSource shouldBe Some("10.0.0.2")
        s.recordHeartbeat(hb("a", autoApprove = false, source = Some("10.0.0.1"))) shouldBe
          HeartbeatOutcome.SourceChangeRefused
    }

    it should "judge again a drained, unassigned server heartbeating from another source" in withStore {
      h =>
        val s = h.store
        s.recordHeartbeat(hb("a", source = Some("10.0.0.1")))
        s.setUnschedulable("a", true)
        s.recordHeartbeat(hb("a", autoApprove = false, source = Some("10.0.0.7"))) shouldBe
          HeartbeatOutcome.Updated
        val row = s.get("a").get
        (row.approved, row.approvedBy, row.approvedAt, row.approvedSource) shouldBe
          (false, None, None, None)
        row.sourceAddr shouldBe Some("10.0.0.7")
    }

    it should "bind an admin approval to the latest source address" in withStore { h =>
      val s = h.store
      s.recordHeartbeat(hb("a", autoApprove = false, source = Some("10.0.0.7")))
      s.approve("a", "alice") shouldBe ApproveResult.Approved
      s.get("a").get.approvedSource shouldBe Some("10.0.0.7")
      s.approve("a", "bob") shouldBe ApproveResult.AlreadyApproved // keeps the first binding too
      s.get("a").get.approvedSource shouldBe Some("10.0.0.7")
      s.recordHeartbeat(hb("a", autoApprove = false, source = Some("10.0.0.7"))) shouldBe
        HeartbeatOutcome.Updated
      s.recordHeartbeat(hb("a", autoApprove = false, source = Some("10.0.0.8"))) shouldBe
        HeartbeatOutcome.SourceChangeRefused
    }

    it should "bind an unbound approval only to a source inside the list" in withStore { h =>
      val s = h.store
      s.recordHeartbeat(hb("a", source = Some("10.0.0.1")))
      h.unbind("a")
      val first = s.get("a").get
      first.approvedSource shouldBe None
      s.recordHeartbeat(hb("a", autoApprove = true, source = Some("10.0.0.3"))) shouldBe
        HeartbeatOutcome.Updated
      val row = s.get("a").get
      (row.approved, row.approvedBy, row.approvedAt) shouldBe
        (true, first.approvedBy, first.approvedAt)
      row.approvedSource shouldBe Some("10.0.0.3")
      s.recordHeartbeat(hb("a", autoApprove = false, source = Some("10.0.0.4"))) shouldBe
        HeartbeatOutcome.SourceChangeRefused
    }

    it should "refuse an unbound approval heartbeating from outside the list, row untouched" in withStore {
      h =>
        val s = h.store
        s.recordHeartbeat(hb("a", source = Some("10.0.0.1")))
        s.claim(assignment("n1"), 30, None).isRight shouldBe true
        h.unbind("a")
        h.backdate("a", 60)
        val before = s.get("a").get
        // Same name, advertised host and port, from a source outside the list.
        s.recordHeartbeat(hb("a", autoApprove = false, source = Some("10.6.6.6"))) shouldBe
          HeartbeatOutcome.ApprovalUnbound
        // An unknown source never binds. (The caller-judged autoApprove=true, source=None
        // combination is now unrepresentable: Heartbeat itself refuses it, see HeartbeatSpec.)
        s.recordHeartbeat(hb("a", autoApprove = false, source = None)) shouldBe
          HeartbeatOutcome.ApprovalUnbound
        val after = s.get("a").get
        (after.approved, after.approvedBy, after.approvedAt, after.approvedSource) shouldBe
          (true, before.approvedBy, before.approvedAt, None)
        after.sourceAddr shouldBe Some("10.0.0.1")
        after.lastHeartbeatAt shouldBe before.lastHeartbeatAt
        after.assignedNodeId shouldBe Some("n1")
        after.assignmentEpoch shouldBe before.assignmentEpoch
        // Drained but still assigned: refused as well.
        s.setUnschedulable("a", true)
        s.recordHeartbeat(hb("a", autoApprove = false, source = Some("10.6.6.6"))) shouldBe
          HeartbeatOutcome.ApprovalUnbound
        val drained = s.get("a").get
        (drained.approved, drained.approvedSource, drained.assignedNodeId) shouldBe
          (true, None, Some("n1"))
        drained.lastHeartbeatAt shouldBe before.lastHeartbeatAt
    }

    it should "judge again a drained, unassigned unbound approval heartbeating from outside the list" in withStore {
      h =>
        val s = h.store
        s.recordHeartbeat(hb("a", source = Some("10.0.0.1")))
        h.unbind("a")
        // Schedulable (not drained): refused.
        s.recordHeartbeat(hb("a", autoApprove = false, source = Some("10.0.0.7"))) shouldBe
          HeartbeatOutcome.ApprovalUnbound
        s.setUnschedulable("a", true)
        s.recordHeartbeat(hb("a", autoApprove = false, source = Some("10.0.0.7"))) shouldBe
          HeartbeatOutcome.Updated
        val row = s.get("a").get
        (row.approved, row.approvedBy, row.approvedAt, row.approvedSource) shouldBe
          (false, None, None, None)
        row.sourceAddr shouldBe Some("10.0.0.7")
        // Pending now: an admin approval binds the source it is judged from.
        s.approve("a", "alice") shouldBe ApproveResult.Approved
        s.get("a").get.approvedSource shouldBe Some("10.0.0.7")
    }

    it should "clear the source binding when a drained server re-addresses" in withStore { h =>
      val s = h.store
      s.recordHeartbeat(hb("a", source = Some("10.0.0.1")))
      s.setUnschedulable("a", true)
      s.recordHeartbeat(hb("a", host = "10.0.0.9", autoApprove = false, source = Some("10.0.0.9")))
        .shouldBe(HeartbeatOutcome.Updated)
      val row = s.get("a").get
      (row.approved, row.approvedSource) shouldBe (false, None)
    }

    it should "leave approval and sourceAddr untouched on a refused address change" in withStore {
      h =>
        val s = h.store
        s.recordHeartbeat(hb("a", source = Some("10.0.0.1")))
        s.recordHeartbeat(
          hb("a", host = "10.0.0.9", autoApprove = false, source = Some("10.0.0.9"))
        ) shouldBe HeartbeatOutcome.AddressChangeRefused
        val row = s.get("a").get
        row.approved shouldBe true
        row.sourceAddr shouldBe Some("10.0.0.1")
    }
}

/** Outside the shared behaviour: pins the `Heartbeat` invariant itself, not a store's handling of
  * it.
  */
class HeartbeatSpec extends AnyFlatSpec with Matchers:
  "Heartbeat" should "refuse to be built as an auto-approval from an unknown source" in
    intercept[IllegalArgumentException] {
      Heartbeat(
        "a",
        "10.0.0.1",
        21900,
        None,
        None,
        None,
        None,
        None,
        NodeReport(0, None, "none", None, None, None),
        sourceAddr = None,
        autoApprove = true
      )
    }

  // The join process sends this digest (fleet_join._token_sha256) and the start compares it with
  // its own claim's: both sides are held to these constants, and cli/tests/test_fleet_join.py pins
  // the same ones, so neither side can change its encoding alone.
  "FleetClaim.tokenSha256" should "be the lowercase hex SHA-256 of the token's UTF-8 bytes" in {
    FleetClaim.tokenSha256("tok") shouldBe
      "1a7674eb4ee78df7e1ac439a93c3fa8e3c945784d4dec9fd8e3011738b2f1d62"
    FleetClaim.tokenSha256("t\u00f6k") shouldBe
      "2c0edbabf162720a9136d3705445464cb3d57b313c967ee52616084ec8a7e31d"
  }

class InMemoryFleetServerStoreSpec extends AnyFlatSpec with Matchers with FleetServerStoreBehaviour:
  private def withMem(test: FleetStoreHarness => Unit): Unit =
    var now = Instant.parse("2026-09-25T10:00:00Z")
    val mem = new InMemoryFleetServerStore(clock = () => now)
    val cp  = new InMemoryControlPlaneStore()
    cp.fenceFleetNodesWith(mem)
    test(new FleetStoreHarness:
      def store: FleetServerStore                          = mem
      def backdate(name: String, seconds: Long): Unit      = mem.backdate(name, seconds)
      def backdateClaim(name: String, seconds: Long): Unit = mem.backdateClaim(name, seconds)
      def unbind(name: String): Unit                       = mem.unbind(name)
      def trackNode(nodeId: String): Unit                  =
        cp.upsertNode(startedNode(nodeId, None, "tok"), "acme-db-bi")
      def publishNode(n: RunningNode): Boolean   = cp.publishNode(n, "acme-db-bi")
      def nodeRowExists(nodeId: String): Boolean = cp.nodeExists(nodeId))
  "InMemoryFleetServerStore" should behave like storeBehaviour(withMem)

class PostgresFleetServerStoreSpec extends AnyFlatSpec with Matchers with FleetServerStoreBehaviour:
  TestPostgres.dropStrayTestDatabases("qodfs")

  /** A fresh migrated database, its store and its JDBC url, dropped afterwards. */
  private def withDb(test: (PostgresControlPlaneStore, String, String) => Unit): Unit =
    TestPostgres.ensureReachable()
    val dbName = s"qodfs_test_${System.nanoTime()}"
    TestPostgres.psql("postgres", s"""CREATE DATABASE "$dbName"""")
    try
      val url = TestPostgres.dbUrl(dbName)
      new LiquibaseRunner(url, TestPostgres.pgUser, TestPostgres.pgPass).run()
      val pg = new PostgresControlPlaneStore(url, TestPostgres.pgUser, TestPostgres.pgPass)
      try test(pg, url, dbName)
      finally pg.close()
    finally Try(TestPostgres.dropDatabase(dbName))

  private def withFresh(test: FleetStoreHarness => Unit): Unit = withDb { (pg, _, dbName) =>
    test(new FleetStoreHarness:
      def store: FleetServerStore                     = pg
      def backdate(name: String, seconds: Long): Unit =
        TestPostgres.psql(
          dbName,
          // The digest stays the stored report's: its stamp moves with the heartbeat's.
          s"UPDATE qodstate_fleet_heartbeat SET last_heartbeat_at = now() - interval '$seconds seconds', " +
            s"node_token_sha256_at = CASE WHEN node_token_sha256_at = last_heartbeat_at " +
            s"THEN now() - interval '$seconds seconds' ELSE node_token_sha256_at END WHERE name = '$name'; " +
            s"UPDATE qodstate_fleet_server SET joined_at = joined_at - interval '$seconds seconds' WHERE name = '$name'"
        )
      def backdateClaim(name: String, seconds: Long): Unit =
        TestPostgres.psql(
          dbName,
          s"UPDATE qodstate_fleet_server SET claimed_at = claimed_at - interval '$seconds seconds' WHERE name = '$name'"
        )
      def unbind(name: String): Unit =
        TestPostgres.psql(
          dbName,
          s"UPDATE qodstate_fleet_server SET approved_source = NULL WHERE name = '$name'"
        )
      // The pool acme/db/bi a node row hangs on (each upsert leaves an existing row as it is).
      private def seedPool(): Unit =
        pg.upsertTenant(Tenant(id = "acme"))
        pg.upsertTenantDb(
          TenantDb(
            id = "acme-db",
            tenantId = "acme",
            name = "db",
            kind = TenantDbKind.DuckLake,
            metastore = Map("pgHost" -> "h", "schemaName" -> "main"),
            dataPath = "/data/acme"
          )
        )
        pg.upsertPool(
          Pool(
            id = "acme-db-bi",
            tenantId = "acme",
            tenantDbId = "acme-db",
            name = "bi",
            size = 1,
            distribution = RoleDistribution(0, 0, 1)
          )
        )
      def trackNode(nodeId: String): Unit =
        seedPool()
        pg.upsertNode(startedNode(nodeId, None, "tok"), "acme-db-bi")
      def publishNode(n: RunningNode): Boolean =
        seedPool()
        pg.publishNode(n, "acme-db-bi")
      def nodeRowExists(nodeId: String): Boolean = pg.nodeExists(nodeId))
  }

  "PostgresControlPlaneStore as FleetServerStore" should behave like storeBehaviour(withFresh)

  it should "not answer a digest that a heartbeat of an earlier release left behind" in withDb {
    (pg, _, dbName) =>
      pg.recordHeartbeat(hb("a"))
      val row    = pg.claim(assignment("n1"), 30, None).toOption.get
      val digest = FleetClaim.tokenSha256("tok")
      pg.recordHeartbeat(
        hb(
          "a",
          node = NodeReport(
            row.assignmentEpoch,
            Some("n1"),
            "running",
            Some(1L),
            None,
            None,
            tokenSha256 = Some(digest)
          )
        )
      )
      pg.get("a").get.nodeTokenSha256 shouldBe Some(digest)
      // The heartbeat upsert of a manager that predates the digest column, as it runs today.
      TestPostgres.psql(
        dbName,
        """INSERT INTO qodstate_fleet_heartbeat
          |  (name, last_heartbeat_at, qod_version, os, duckdb_version, cpus, memory_bytes,
          |   node_state, node_error, node_pid, node_started_at, source_addr, node_action)
          |VALUES ('a', now(), '0.9.7', 'linux', '1.5.5', 16, 1, 'running', NULL, 2, NULL,
          |  '10.0.0.1', NULL)
          |ON CONFLICT (name) DO UPDATE SET
          |  last_heartbeat_at = now(), qod_version = EXCLUDED.qod_version, os = EXCLUDED.os,
          |  duckdb_version = EXCLUDED.duckdb_version, cpus = EXCLUDED.cpus,
          |  memory_bytes = EXCLUDED.memory_bytes, node_state = EXCLUDED.node_state,
          |  node_error = EXCLUDED.node_error, node_pid = EXCLUDED.node_pid,
          |  node_started_at = EXCLUDED.node_started_at, source_addr = EXCLUDED.source_addr,
          |  node_action = EXCLUDED.node_action""".stripMargin.replace('\n', ' ')
      )
      val after = pg.get("a").get
      (after.nodeState, after.nodePid, after.nodeTokenSha256) shouldBe ("running", Some(2L), None)
  }

  it should "not write the node row of a claim an orphan release clears while it waits" in withDb {
    (pg, url, _) =>
      pg.upsertTenant(Tenant(id = "acme"))
      pg.upsertTenantDb(
        TenantDb(
          id = "acme-db",
          tenantId = "acme",
          name = "db",
          kind = TenantDbKind.DuckLake,
          metastore = Map("pgHost" -> "h", "schemaName" -> "main"),
          dataPath = "/data/acme"
        )
      )
      pg.upsertPool(
        Pool(
          id = "acme-db-bi",
          tenantId = "acme",
          tenantDbId = "acme-db",
          name = "bi",
          size = 1,
          distribution = RoleDistribution(0, 0, 1)
        )
      )
      pg.recordHeartbeat(hb("a"))
      val row  = pg.claim(assignment("n1"), 30, None).toOption.get
      val node = RunningNode(
        nodeId = "n1",
        poolKey = PoolKey("acme", "db", "bi"),
        role = Role.Dual,
        host = "10.0.0.1",
        port = 21900,
        token = row.assignment.get.token,
        pid = None,
        podName = None,
        startedAt = Instant.parse("2026-01-01T00:00:00Z"),
        serverName = Some("a")
      )
      // A second connection does what the orphan release does: it locks the server row, reads no
      // node row, and only then clears the claim and commits. The publication runs in between:
      // the release commits only once Postgres shows the publisher waiting for the row lock, so a
      // publication that checked the claim without locking the row would answer before the wait
      // and fail the test every run, whatever the JVM's warmth.
      val release =
        java.sql.DriverManager.getConnection(url, TestPostgres.pgUser, TestPostgres.pgPass)
      try
        release.setAutoCommit(false)
        val st = release.createStatement()
        st.executeQuery("SELECT 1 FROM qodstate_fleet_server WHERE name = 'a' FOR UPDATE").close()
        val seen = st.executeQuery("SELECT count(*) FROM qodstate_node WHERE node_id = 'n1'")
        seen.next(); seen.getInt(1) shouldBe 0; seen.close()
        val publishing =
          Future(pg.publishNode(node, "acme-db-bi"))(using ExecutionContext.global)
        awaitRowLockWaiter(url, "FROM qodstate_fleet_server WHERE")
        st.executeUpdate(
          "UPDATE qodstate_fleet_server SET assigned_node_id = NULL, assignment = NULL, " +
            "claimed_at = NULL, assignment_epoch = assignment_epoch + 1 WHERE name = 'a'"
        )
        release.commit()
        Await.result(publishing, 30.seconds) shouldBe false
      finally release.close()
      pg.nodeExists("n1") shouldBe false
  }

  // The stale-`none` window on the database itself: a heartbeat whose transaction begins before a
  // claim and commits after it stores a `none` the server sent before it could know the claim.
  // Ordered on Postgres's own lock wait: the heartbeat waits for the heartbeat row a second
  // connection holds, the claim lands, then the holder lets the heartbeat commit.
  it should "keep a claim whose stored `none` comes from a heartbeat begun before the claim" in
    withDb { (pg, url, _) =>
      pg.recordHeartbeat(hb("a"))
      val holder =
        java.sql.DriverManager.getConnection(url, TestPostgres.pgUser, TestPostgres.pgPass)
      val pool = Executors.newSingleThreadExecutor()
      try
        holder.setAutoCommit(false)
        val st = holder.createStatement()
        st.executeQuery("SELECT 1 FROM qodstate_fleet_heartbeat WHERE name = 'a' FOR UPDATE")
          .close()
        val late = pool.submit(() => pg.recordHeartbeat(hb("a")))
        awaitRowLockWaiter(url, "qodstate_fleet_heartbeat")
        val claim = FleetClaim.of(pg.claim(assignment("n1"), 30, None).toOption.get).get
        holder.commit()
        late.get(30, java.util.concurrent.TimeUnit.SECONDS) shouldBe HeartbeatOutcome.Updated
        pg.get("a").get.nodeState shouldBe "none"
        pg.releaseOrphanClaim(claim, olderThanSec = 0, deadAfterSec = Some(600)) shouldBe false
        pg.get("a").get.assignedNodeId shouldBe Some("n1")
        // A `none` begun after the claim says the server runs nothing.
        pg.recordHeartbeat(hb("a"))
        pg.releaseOrphanClaim(claim, olderThanSec = 0, deadAfterSec = Some(600)) shouldBe true
      finally
        holder.close()
        pool.shutdownNow()
    }

  /** Waits until a session of the database at `url` whose statement contains `statement` waits for
    * a row lock (a `transactionid` or `tuple` lock not granted); fails the calling test after
    * `timeoutMs`.
    */
  private def awaitRowLockWaiter(url: String, statement: String, timeoutMs: Long = 10000): Unit =
    awaitLockWaiter(url, Seq("transactionid", "tuple"), statement, timeoutMs)

  /** Waits until a session of the database at `url` whose statement contains `statement` waits for
    * a lock of one of `lockTypes` (`pg_locks` joined to `pg_stat_activity` by pid, limited to this
    * database: a `transactionid` lock records none); fails the calling test after `timeoutMs`.
    */
  private def awaitLockWaiter(
      url: String,
      lockTypes: Seq[String],
      statement: String,
      timeoutMs: Long
  ): Unit =
    val deadline = System.nanoTime() + timeoutMs * 1000000L
    val c = java.sql.DriverManager.getConnection(url, TestPostgres.pgUser, TestPostgres.pgPass)
    try
      def waiting(): Boolean =
        val ps = c.prepareStatement(
          "SELECT count(*) FROM pg_locks w JOIN pg_stat_activity a ON a.pid = w.pid " +
            "WHERE NOT w.granted AND w.locktype = ANY(?) " +
            "AND a.datname = current_database() AND strpos(a.query, ?) > 0"
        )
        try
          ps.setArray(1, c.createArrayOf("text", lockTypes.toArray[AnyRef]))
          ps.setString(2, statement)
          val rs = ps.executeQuery()
          try { rs.next(); rs.getInt(1) > 0 }
          finally rs.close()
        finally ps.close()
      while !waiting() do
        if System.nanoTime() > deadline then
          fail(
            s"no session running '$statement' waited for a ${lockTypes.mkString(" or ")} lock " +
              s"in $timeoutMs ms"
          )
        Thread.sleep(20)
    finally c.close()

  it should "write the node row of a claim its server still holds" in withDb { (pg, _, _) =>
    pg.upsertTenant(Tenant(id = "acme"))
    pg.upsertTenantDb(
      TenantDb(
        id = "acme-db",
        tenantId = "acme",
        name = "db",
        kind = TenantDbKind.DuckLake,
        metastore = Map("pgHost" -> "h", "schemaName" -> "main"),
        dataPath = "/data/acme"
      )
    )
    pg.upsertPool(
      Pool(
        id = "acme-db-bi",
        tenantId = "acme",
        tenantDbId = "acme-db",
        name = "bi",
        size = 1,
        distribution = RoleDistribution(0, 0, 1)
      )
    )
    pg.recordHeartbeat(hb("a"))
    val row  = pg.claim(assignment("n1"), 30, None).toOption.get
    val node = RunningNode(
      nodeId = "n1",
      poolKey = PoolKey("acme", "db", "bi"),
      role = Role.Dual,
      host = "10.0.0.1",
      port = 21900,
      token = row.assignment.get.token,
      pid = None,
      podName = None,
      startedAt = Instant.parse("2026-01-01T00:00:00Z"),
      serverName = Some("a")
    )
    pg.publishNode(node.copy(token = "another"), "acme-db-bi") shouldBe false
    pg.nodeExists("n1") shouldBe false
    pg.publishNode(node, "acme-db-bi") shouldBe true
    pg.nodeExists("n1") shouldBe true
  }

  // The orphan release locks the server row, then the heartbeat row, the order a heartbeat writes
  // them. Ordered on Postgres's own lock waits: a report the server is still writing holds the
  // heartbeat row, so the release waits for it while holding the server row, and a heartbeat that
  // changes labels (it writes the server row first) waits for the release in turn. The release
  // then judges the report that committed, not the one before it.
  it should "releaseOrphanClaim hold the server row while it waits for a report being written" in
    withDb { (pg, url, dbName) =>
      pg.recordHeartbeat(hb("a"))
      val row                   = pg.claim(assignment("n1"), 30, None).toOption.get
      val claim                 = FleetClaim.of(row).get
      val digest                = FleetClaim.tokenSha256(claim.token)
      def report(state: String) =
        hb(
          "a",
          node = NodeReport(
            row.assignmentEpoch,
            Some("n1"),
            state,
            None,
            None,
            None,
            tokenSha256 = Some(digest)
          )
        )
      def release(): Boolean =
        pg.releaseOrphanClaim(claim, olderThanSec = 60, deadAfterSec = Some(600))
      // The server reports the claim starting, and the claim is past the startup timeout: on its
      // own, that report releases it (the control at the end).
      pg.recordHeartbeat(report("starting"))
      TestPostgres.psql(
        dbName,
        "UPDATE qodstate_fleet_server SET claimed_at = claimed_at - interval '120 seconds' " +
          "WHERE name = 'a'"
      )
      val reporter =
        java.sql.DriverManager.getConnection(url, TestPostgres.pgUser, TestPostgres.pgPass)
      val pool = Executors.newFixedThreadPool(2)
      try
        reporter.setAutoCommit(false)
        // The server's next report, `running`, written by its heartbeat but not committed yet.
        reporter
          .createStatement()
          .executeUpdate(
            "UPDATE qodstate_fleet_heartbeat SET node_state = 'running', " +
              s"last_heartbeat_at = now(), node_token_sha256 = '$digest', " +
              "node_token_sha256_at = now() WHERE name = 'a'"
          )
        val releasing = pool.submit(() => release())
        awaitRowLockWaiter(url, "FROM qodstate_fleet_heartbeat h JOIN qodstate_fleet_server s")
        // The release holds the server row by now: a heartbeat changing the labels waits for it.
        val relabel = pool.submit(() =>
          pg.recordHeartbeat(report("running").copy(labels = Some(Map("zone" -> "eu"))))
        )
        awaitRowLockWaiter(url, "SET labels")
        reporter.commit()
        releasing.get(30, java.util.concurrent.TimeUnit.SECONDS) shouldBe false
        relabel.get(30, java.util.concurrent.TimeUnit.SECONDS) shouldBe HeartbeatOutcome.Updated
      finally
        reporter.close()
        pool.shutdownNow()
      pg.get("a").get.assignedNodeId shouldBe Some("n1")
      pg.get("a").get.labels shouldBe Map("zone" -> "eu")
      // The control: once the server reports the claim failed, the same release lets it go.
      pg.recordHeartbeat(report("failed"))
      release() shouldBe true
    }

  // The drain reads the server row under its lock. A claim holding that row when the drain
  // arrives (a claim takes it FOR UPDATE SKIP LOCKED) lands first, and the drain then releases
  // it, so no node is left on a drained server.
  it should "drainServer release an assignment a claim makes while the drain waits for the row" in
    withDb { (pg, url, _) =>
      pg.recordHeartbeat(hb("a"))
      val claimer =
        java.sql.DriverManager.getConnection(url, TestPostgres.pgUser, TestPostgres.pgPass)
      val pool = Executors.newSingleThreadExecutor()
      try
        claimer.setAutoCommit(false)
        val st = claimer.createStatement()
        st.executeQuery("SELECT 1 FROM qodstate_fleet_server WHERE name = 'a' FOR UPDATE").close()
        val draining = pool.submit(() => pg.drainServer("a"))
        awaitRowLockWaiter(url, "SELECT assigned_node_id FROM qodstate_fleet_server")
        st.executeUpdate(
          "UPDATE qodstate_fleet_server SET assigned_node_id = 'n-late', claimed_at = now(), " +
            "assignment_epoch = assignment_epoch + 1 WHERE name = 'a'"
        )
        claimer.commit()
        draining.get(30, java.util.concurrent.TimeUnit.SECONDS) shouldBe Some("n-late")
      finally
        claimer.close()
        pool.shutdownNow()
      val drained = pg.get("a").get
      (drained.unschedulable, drained.assignedNodeId) shouldBe (true, None)
    }

  // The drain flips the server and releases its claim in one transaction, under the row's lock:
  // an undrain waits for both, so a claim made after it is one the drain can no longer release.
  // A gate in the test database holds the drain between its flip and its release: a trigger makes
  // the release wait for an advisory lock the test holds.
  it should "drainServer commit its flip with its release, while an undrain waits for both" in
    withDb { (pg, url, dbName) =>
      pg.recordHeartbeat(hb("a"))
      pg.claim(assignment("n1"), 30, None).map(_.name) shouldBe Right("a")
      TestPostgres.psql(
        dbName,
        """CREATE FUNCTION qod_test_release_gate() RETURNS trigger LANGUAGE plpgsql AS $$
          |BEGIN
          |  IF OLD.assigned_node_id IS NOT NULL AND NEW.assigned_node_id IS NULL THEN
          |    PERFORM pg_advisory_xact_lock(4242);
          |  END IF;
          |  RETURN NEW;
          |END $$;
          |CREATE TRIGGER qod_test_release_gate BEFORE UPDATE ON qodstate_fleet_server
          |  FOR EACH ROW EXECUTE FUNCTION qod_test_release_gate()""".stripMargin
      )
      val gate =
        java.sql.DriverManager.getConnection(url, TestPostgres.pgUser, TestPostgres.pgPass)
      val pool = Executors.newFixedThreadPool(2)
      try
        gate.createStatement().execute("SELECT pg_advisory_lock(4242)")
        val draining = pool.submit(() => pg.drainServer("a"))
        awaitLockWaiter(url, Seq("advisory"), "SET assigned_node_id = NULL", 10000)
        // The drain has flipped the row and waits inside its release: nothing of it is committed.
        val during = pg.get("a").get
        (during.unschedulable, during.assignedNodeId) shouldBe (false, Some("n1"))
        // No claim lands in between: the drain holds the row, which a claim skips (SKIP LOCKED),
        // so it answers at once, and misses.
        pool
          .submit(() => pg.claim(assignment("n-between"), 30, None))
          .get(10, java.util.concurrent.TimeUnit.SECONDS) shouldBe Left(ClaimMiss.NoneFree)
        val undraining = pool.submit(() => pg.setUnschedulable("a", false))
        awaitRowLockWaiter(url, "SET unschedulable")
        gate.createStatement().execute("SELECT pg_advisory_unlock(4242)")
        draining.get(30, java.util.concurrent.TimeUnit.SECONDS) shouldBe Some("n1")
        undraining.get(30, java.util.concurrent.TimeUnit.SECONDS) shouldBe true
      finally
        gate.close()
        pool.shutdownNow()
      pg.claim(assignment("n-after"), 30, None).map(_.name) shouldBe Right("a")
      val after = pg.get("a").get
      (after.unschedulable, after.assignedNodeId) shouldBe (false, Some("n-after"))
    }

  it should "answer NoneFree, not NoneFits, when the only fitting server is locked by a concurrent claim" in withDb {
    (pg, url, _) =>
      pg.recordHeartbeat(hb("big", memoryBytes = Some(128L << 30)))
      pg.recordHeartbeat(hb("small", memoryBytes = Some(8L << 30)))
      // Hold "big" the way an in-flight claim does, from a second connection.
      val other =
        java.sql.DriverManager.getConnection(url, TestPostgres.pgUser, TestPostgres.pgPass)
      try
        other.setAutoCommit(false)
        val lock = other.prepareStatement(
          "SELECT name FROM qodstate_fleet_server WHERE name = 'big' FOR UPDATE"
        )
        lock.executeQuery().next() shouldBe true
        pg.claim(assignment("n1"), 30, Some(64L << 30)) shouldBe Left(ClaimMiss.NoneFree)
        other.rollback()
        lock.close()
      finally other.close()
      pg.claim(assignment("n1"), 30, Some(64L << 30)).map(_.name) shouldBe Right("big")
      pg.claim(assignment("n2"), 30, Some(64L << 30)) shouldBe Left(ClaimMiss.NoneFits)
  }

  // A plain heartbeat must take no lock on the server row (claims rely on that), so only a label
  // change may wait behind a holder of the row lock. Deterministic: the holder keeps the lock for
  // the whole test, and each heartbeat runs on its own thread against a bounded wait.
  it should "take no row lock for unchanged labels, and wait for it only to change them" in withDb {
    (pg, url, _) =>
      val ssd = Map("disktype" -> "ssd")
      pg.recordHeartbeat(hb("a").copy(labels = Some(ssd)))
      val pool  = Executors.newFixedThreadPool(2)
      val other =
        java.sql.DriverManager.getConnection(url, TestPostgres.pgUser, TestPostgres.pgPass)
      try
        other.setAutoCommit(false)
        val lock = other.prepareStatement(
          "SELECT name FROM qodstate_fleet_server WHERE name = 'a' FOR UPDATE"
        )
        lock.executeQuery().next() shouldBe true
        val unchanged = pool.submit(() => pg.recordHeartbeat(hb("a").copy(labels = Some(ssd))))
        unchanged.get(10, java.util.concurrent.TimeUnit.SECONDS) shouldBe HeartbeatOutcome.Updated
        val changed =
          pool.submit(() => pg.recordHeartbeat(hb("a").copy(labels = Some(Map("zone" -> "eu")))))
        Try(changed.get(2, java.util.concurrent.TimeUnit.SECONDS)).failed.get shouldBe a[
          java.util.concurrent.TimeoutException
        ]
        other.rollback()
        lock.close()
        changed.get(10, java.util.concurrent.TimeUnit.SECONDS) shouldBe HeartbeatOutcome.Updated
        pg.get("a").get.labels shouldBe Map("zone" -> "eu")
      finally
        other.close()
        pool.shutdownNow()
  }

  // Only this code writes the column, but a hand edit must not break every listing and claim.
  it should "read a hand-written labels value leniently, skipping non-string values" in withDb {
    (pg, _, dbName) =>
      pg.recordHeartbeat(hb("a"))
      TestPostgres.psql(
        dbName,
        """UPDATE qodstate_fleet_server SET labels = '{"gpus": 2, "disk":"ssd"}'::jsonb WHERE name = 'a'"""
      )
      pg.get("a").get.labels shouldBe Map("disk" -> "ssd")
      pg.list().map(r => (r.name, r.labels)) shouldBe List(("a", Map("disk" -> "ssd")))
      pg.claim(assignment("n1"), 30, None, Map("disk" -> "ssd")).map(_.labels) shouldBe
        Right(Map("disk" -> "ssd"))
  }

  it should "keep servers that joined before 0041 approved (upgrade backfill)" in {
    TestPostgres.ensureReachable()
    val dbName = s"qodfs_test_${System.nanoTime()}"
    TestPostgres.psql("postgres", s"""CREATE DATABASE "$dbName"""")
    try
      val url    = TestPostgres.dbUrl(dbName)
      val master =
        Paths.get(getClass.getResource("/db/changelog/db.changelog-master.yaml").toURI)
      val upTo = master.resolveSibling("master-upto-0040-test.yaml")
      val text = Files.readString(master)
      val cut  = text.indexOf("  - include:\n      file: db/changelog/0041-")
      cut should be > 0
      Files.writeString(upTo, text.substring(0, cut))
      try
        new LiquibaseRunner(
          url,
          TestPostgres.pgUser,
          TestPostgres.pgPass,
          "db/changelog/master-upto-0040-test.yaml"
        ).run()
      finally Files.deleteIfExists(upTo)
      TestPostgres.psql(
        dbName,
        "INSERT INTO qodstate_fleet_server (name, advertise_host, node_port) " +
          "VALUES ('old', '10.0.0.1', 21900); " +
          "INSERT INTO qodstate_fleet_heartbeat (name) VALUES ('old')"
      )
      new LiquibaseRunner(url, TestPostgres.pgUser, TestPostgres.pgPass).run()
      val pg = new PostgresControlPlaneStore(url, TestPostgres.pgUser, TestPostgres.pgPass)
      try
        val row = pg.get("old").get
        (row.approved, row.approvedBy) shouldBe (true, Some("upgrade"))
        row.approvedAt should not be empty
        row.approvedSource shouldBe None
        // No trust on first use: a source outside the list cannot bind the backfilled row.
        pg.recordHeartbeat(hb("old", autoApprove = false, source = Some("10.0.0.2"))) shouldBe
          HeartbeatOutcome.ApprovalUnbound
        val kept = pg.get("old").get
        (kept.approved, kept.approvedBy, kept.approvedSource) shouldBe
          (true, Some("upgrade"), None)
        // One inside the list binds it; another source is then refused as usual.
        pg.recordHeartbeat(hb("old", autoApprove = true, source = Some("10.0.0.1"))) shouldBe
          HeartbeatOutcome.Updated
        pg.get("old").get.approvedSource shouldBe Some("10.0.0.1")
        pg.recordHeartbeat(hb("old", autoApprove = false, source = Some("10.0.0.2"))) shouldBe
          HeartbeatOutcome.SourceChangeRefused
        pg.recordHeartbeat(hb("new", autoApprove = false))
        pg.get("new").get.approved shouldBe false
      finally pg.close()
    finally Try(TestPostgres.dropDatabase(dbName))
  }
