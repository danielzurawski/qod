package ai.starlake.quack.ondemand.api

import ai.starlake.quack.{FleetConfig, NodeFilesConfig}
import ai.starlake.quack.edge.auth.AuthenticatedProfile
import ai.starlake.quack.edge.authz.NodeKeys
import ai.starlake.quack.model.PoolKey
import ai.starlake.quack.ondemand.auth.SessionScope
import ai.starlake.quack.ondemand.fleet.ServerLiveness
import ai.starlake.quack.ondemand.ha.StateChangePublisher
import ai.starlake.quack.ondemand.runtime.{FleetQuackBackend, NodeSecretFiles}
import ai.starlake.quack.ondemand.telemetry.{AuditRecorder, NoopTelemetryStore}
import ai.starlake.quack.ondemand.state.{
  ApproveResult,
  ClaimMiss,
  FleetAssignment,
  FleetClaim,
  FleetServerRow,
  FleetServerStore,
  Heartbeat,
  HeartbeatOutcome,
  InMemoryFleetServerStore,
  NodeReport
}
import cats.effect.unsafe.implicits.global
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import sttp.model.StatusCode

import java.net.InetAddress
import java.time.Instant

class FleetHandlersSpec extends AnyFlatSpec with Matchers:
  private val t0                            = Instant.parse("2026-09-25T10:00:00Z")
  private val hbCfg                         = FleetConfig(joinToken = "secret", heartbeatSec = 7)
  private val loopback: Option[InetAddress] = Some(InetAddress.getByName("127.0.0.1"))
  private def addr(s: String): Option[InetAddress]               = Some(InetAddress.getByName(s))
  private def fixture(nodeKeys: NodeKeys = NodeKeys.ephemeral()) =
    val store   = new InMemoryFleetServerStore(clock = () => t0)
    val backend = new FleetQuackBackend(
      store,
      hbCfg,
      clock = () => t0,
      nodeFiles = ai.starlake.quack.NodeFilesConfig()
    )
    (
      store,
      new FleetHandlers(
        store,
        hbCfg,
        backend = Some(backend),
        nodeKeys = nodeKeys,
        nodeAuthzLimits = ai.starlake.quack.NodeAuthzLimitsConfig(),
        nodeFiles = ai.starlake.quack.NodeFilesConfig(),
        readEnv = _ => None
      )
    )
  private val current = FleetServerStore.RequiredNodeProtocol

  private def req(name: String = "srv-1", host: String = "10.0.0.1") =
    FleetHeartbeatRequest(
      name,
      host,
      21900,
      Some("0.9.7"),
      Some("linux"),
      Some("1.5.5"),
      Some(8),
      Some(64L << 30),
      FleetNodeReportDto(0, None, "none", None, None, None),
      nodeProtocol = Some(ai.starlake.quack.ondemand.state.FleetServerStore.RequiredNodeProtocol)
    )

  "heartbeat" should "400 invalid labels and write nothing" in {
    val (store, h) = fixture()
    val r          = h
      .heartbeat(req().copy(labels = Some(Map("-bad" -> "x"))), Some("secret"), loopback, None)
      .unsafeRunSync()
    r.left.map(e => (e._1, e._2.error)) shouldBe Left((StatusCode.BadRequest, "invalid_labels"))
    // The on-server fix comes first; upgrading qod stays an alternative (a version skew).
    val actions = r.left.toOption.get._2.actions.get
    actions.map(_.where) shouldBe List("server", "server")
    actions.head.command should include("--label / QOD_FLEET_LABELS")
    actions(1).command should include("upgrade qod")
    store.get("srv-1") shouldBe None
  }

  it should "pass labels through to the store" in {
    val (store, h) = fixture()
    h.heartbeat(
      req().copy(labels = Some(Map("disktype" -> "ssd"))),
      Some("secret"),
      loopback,
      None
    ).unsafeRunSync()
      .isRight shouldBe true
    store.get("srv-1").get.labels shouldBe Map("disktype" -> "ssd")
  }

  it should "401 on a wrong or missing token" in {
    val (_, h) = fixture()
    h.heartbeat(req(), Some("nope"), loopback, None)
      .unsafeRunSync()
      .left
      .map(e => (e._1, e._2.error)) shouldBe
      Left((StatusCode.Unauthorized, "fleet_unauthorized"))
    h.heartbeat(req(), None, loopback, None).unsafeRunSync().left.map(_._1) shouldBe Left(
      StatusCode.Unauthorized
    )
    h.heartbeat(req(), Some("secret"), loopback, None).unsafeRunSync().isRight shouldBe true
  }

  it should "tell a server with the wrong token how to fix it, echoing no token" in {
    val (_, h) = fixture()
    val e = h.heartbeat(req(), Some("nope"), loopback, None).unsafeRunSync().left.toOption.get._2
    e.retryable shouldBe Some(false)
    e.actions.toList.flatten.map(_.command) shouldBe
      List("export QOD_FLEET_JOIN_TOKEN=<the manager's QOD_FLEET_JOIN_TOKEN>")
    e.toString should not include "secret"
    e.toString should not include "nope"
  }

  it should "insert on first contact and answer with no assignment and the interval" in {
    val (store, h) = fixture()
    h.heartbeat(req(), Some("secret"), loopback, None).unsafeRunSync() shouldBe
      Right(FleetHeartbeatResponse(7, None, "approved", Some(current)))
    store.get("srv-1").map(r => (r.joinedAt, r.cpus, r.memoryBytes)) shouldBe
      Some((t0, Some(8), Some(64L << 30)))
  }

  it should "return the current assignment" in {
    val keys       = NodeKeys.ephemeral()
    val (store, h) = fixture(keys)
    h.heartbeat(req(), Some("secret"), loopback, None).unsafeRunSync()
    store.claim(
      FleetAssignment(
        0,
        "n1",
        PoolKey("acme", "db", "bi"),
        21900,
        "tok",
        "memory",
        Map("pgHost" -> "h"),
        "",
        "",
        "",
        nodeProtocol = Some(current)
      ),
      30,
      None
    )
    val r = h.heartbeat(req(), Some("secret"), loopback, None).unsafeRunSync().toOption.get
    r.assignment.map(a => (a.nodeId, a.epoch, a.poolKey.tenant, a.env("pgHost"))) shouldBe
      Some(("n1", 1L, "acme", "h"))
    // The node's key is derived from the assignment's node id on every heartbeat, never stored
    // (the check does not echo it).
    r.assignment.map(_.authzKey == keys.keyHex("n1")) shouldBe Some(true)
  }

  it should "refuse other_release to a server of another protocol that holds a claim" in {
    val (store, h) = fixture()
    h.heartbeat(req(), Some("secret"), loopback, None).unsafeRunSync()
    // A claim an earlier release made records no protocol.
    store
      .claim(assignment("n1").copy(nodeProtocol = None), 30, None)
      .map(_.name) shouldBe Right("srv-1")
    for reported <- List(Some(current - 1), None) do
      val r = h
        .heartbeat(req().copy(nodeProtocol = reported), Some("secret"), loopback, None)
        .unsafeRunSync()
      r.left.map(e => (e._1, e._2.error, e._2.retryable)) shouldBe
        Left((StatusCode.Conflict, "other_release", Some(true)))
      // The claim is kept and the heartbeat recorded.
      store.get("srv-1").flatMap(_.assignedNodeId) shouldBe Some("n1")
      store.get("srv-1").flatMap(_.nodeProtocol) shouldBe reported
  }

  it should "release a claim an earlier release made once its server runs this one" in {
    val (store, h) = fixture()
    h.heartbeat(req(), Some("secret"), loopback, None).unsafeRunSync()
    // Such a claim names no protocol.
    store
      .claim(assignment("n1").copy(nodeProtocol = None), 30, None)
      .map(_.name) shouldBe Right("srv-1")
    val epoch = store.get("srv-1").map(_.assignmentEpoch)
    h.heartbeat(req(), Some("secret"), loopback, None).unsafeRunSync() shouldBe Right(
      FleetHeartbeatResponse(7, None, "approved", Some(current))
    )
    store.get("srv-1").flatMap(_.assignedNodeId) shouldBe None
    store.get("srv-1").map(_.assignmentEpoch) shouldBe epoch.map(_ + 1)
  }

  it should "keep the claim of another release whose server still reports that release" in {
    val (store, h) = fixture()
    h.heartbeat(req(), Some("secret"), loopback, None).unsafeRunSync()
    store.claim(
      assignment("n1").copy(nodeProtocol = Some(current - 1)),
      30,
      None
    )
    h.heartbeat(req().copy(nodeProtocol = Some(current - 1)), Some("secret"), loopback, None)
      .unsafeRunSync()
      .left
      .map(_._2.error) shouldBe Left("other_release")
    store.get("srv-1").flatMap(_.assignedNodeId) shouldBe Some("n1")
  }

  it should "not release, by a late answer, a claim made since for another release" in {
    val (store, h) = fixture()
    val older      = req().copy(nodeProtocol = Some(current + 1))
    h.heartbeat(older, Some("secret"), loopback, None).unsafeRunSync()
    // Between this heartbeat's write and its answer, the server moves to another release and is
    // claimed for it.
    store.afterHeartbeat = () => {
      h.heartbeat(req(), Some("secret"), loopback, None).unsafeRunSync()
      store.claim(assignment("n1").copy(nodeProtocol = Some(current)), 30, None)
      ()
    }
    h.heartbeat(older, Some("secret"), loopback, None)
      .unsafeRunSync()
      .left
      .map(_._2.error) shouldBe Left("other_release")
    store.get("srv-1").flatMap(_.assignedNodeId) shouldBe Some("n1")
  }

  it should "release a claim whose server changed binaries under it, and answer unassigned" in {
    for reported <- List(Some(current - 1), Some(current + 1), None) do
      val (store, h) = fixture()
      h.heartbeat(req(), Some("secret"), loopback, None).unsafeRunSync()
      store.claim(assignment("n1").copy(nodeProtocol = Some(current)), 30, None)
      val epoch = store.get("srv-1").map(_.assignmentEpoch)
      h.heartbeat(req().copy(nodeProtocol = reported), Some("secret"), loopback, None)
        .unsafeRunSync() shouldBe Right(
        FleetHeartbeatResponse(7, None, "approved", Some(current))
      )
      store.get("srv-1").flatMap(_.assignedNodeId) shouldBe None
      store.get("srv-1").map(_.assignmentEpoch) shouldBe epoch.map(_ + 1)
  }

  it should "carry the manager's extension policy in the assignment, off by default" in {
    def assigned(h: FleetHandlers, store: FleetServerStore): Option[FleetNodeExtensionsDto] =
      h.heartbeat(req(), Some("secret"), loopback, None).unsafeRunSync()
      store.claim(
        FleetAssignment(
          0,
          "n1",
          PoolKey("acme", "db", "bi"),
          21900,
          "tok",
          "memory",
          Map("pgHost" -> "h"),
          "",
          "",
          "",
          nodeProtocol = Some(current)
        ),
        30,
        None
      )
      h.heartbeat(req(), Some("secret"), loopback, None)
        .unsafeRunSync()
        .toOption
        .flatMap(_.assignment)
        .map(_.nodeExtensions)
    val (store, h) = fixture()
    assigned(h, store) shouldBe Some(FleetNodeExtensionsDto(false, false, false))
    val onStore = new InMemoryFleetServerStore(clock = () => t0)
    val on      = new FleetHandlers(
      onStore,
      hbCfg,
      backend = Some(
        new FleetQuackBackend(
          onStore,
          hbCfg,
          clock = () => t0,
          nodeFiles = ai.starlake.quack.NodeFilesConfig()
        )
      ),
      nodeExtensions = ai.starlake.quack.NodeExtensionsConfig(allowCommunity = true),
      nodeKeys = ai.starlake.quack.edge.authz.NodeKeys.ephemeral(),
      nodeAuthzLimits = ai.starlake.quack.NodeAuthzLimitsConfig(),
      nodeFiles = ai.starlake.quack.NodeFilesConfig(),
      readEnv = _ => None
    )
    assigned(on, onStore) shouldBe Some(FleetNodeExtensionsDto(true, false, false))
  }

  it should "carry the manager's local files setting in the assignment" in {
    def assigned(allowLocal: Boolean): Option[FleetNodeFilesDto] =
      val store = new InMemoryFleetServerStore(clock = () => t0)
      val h     = new FleetHandlers(
        store,
        hbCfg,
        backend = Some(
          new FleetQuackBackend(
            store,
            hbCfg,
            clock = () => t0,
            nodeFiles = ai.starlake.quack.NodeFilesConfig(allowLocal)
          )
        ),
        nodeKeys = ai.starlake.quack.edge.authz.NodeKeys.ephemeral(),
        nodeFiles = ai.starlake.quack.NodeFilesConfig(allowLocal),
        nodeAuthzLimits = ai.starlake.quack.NodeAuthzLimitsConfig(),
        readEnv = _ => None
      )
      h.heartbeat(req(), Some("secret"), loopback, None).unsafeRunSync()
      store.claim(
        FleetAssignment(
          0,
          "n1",
          PoolKey("acme", "db", "bi"),
          21900,
          "tok",
          "memory",
          Map("pgHost" -> "h"),
          "",
          "",
          "",
          nodeProtocol = Some(current)
        ),
        30,
        None
      )
      h.heartbeat(req(), Some("secret"), loopback, None)
        .unsafeRunSync()
        .toOption
        .flatMap(_.assignment)
        .map(_.nodeFiles)
    assigned(allowLocal = true) shouldBe Some(FleetNodeFilesDto(true))
    assigned(allowLocal = false) shouldBe Some(FleetNodeFilesDto(false))
  }

  it should "carry the manager's decide limits in the assignment" in {
    def limits(h: FleetHandlers, store: FleetServerStore): Option[FleetNodeAuthzLimitsDto] =
      h.heartbeat(req(), Some("secret"), loopback, None).unsafeRunSync()
      store.claim(
        FleetAssignment(
          epoch = 0,
          nodeId = "n1",
          poolKey = PoolKey("acme", "db", "bi"),
          port = 21900,
          token = "tok",
          kind = "memory",
          env = Map("pgHost" -> "h"),
          objectStoreSql = "",
          extraSetupSql = "",
          nodeProtocol = Some(current)
        ),
        30,
        None
      )
      h.heartbeat(req(), Some("secret"), loopback, None)
        .unsafeRunSync()
        .toOption
        .flatMap(_.assignment)
        .map(_.authzLimits)
    val (store, h) = fixture()
    limits(h, store) shouldBe Some(FleetNodeAuthzLimitsDto(2000, 10000))
    val setStore = new InMemoryFleetServerStore(clock = () => t0)
    val set      = new FleetHandlers(
      setStore,
      hbCfg,
      backend = Some(
        new FleetQuackBackend(
          setStore,
          hbCfg,
          clock = () => t0,
          nodeFiles = ai.starlake.quack.NodeFilesConfig()
        )
      ),
      nodeKeys = NodeKeys.ephemeral(),
      nodeAuthzLimits = ai.starlake.quack.NodeAuthzLimitsConfig(750, 0),
      nodeFiles = ai.starlake.quack.NodeFilesConfig(),
      readEnv = _ => None
    )
    limits(set, setStore) shouldBe Some(FleetNodeAuthzLimitsDto(750, 0))
  }

  it should "409 an address change on a known name even when idle (no takeover)" in {
    val (store, h) = fixture()
    h.heartbeat(req(), Some("secret"), loopback, None).unsafeRunSync()
    val e = h
      .heartbeat(req(host = "10.0.0.2"), Some("secret"), loopback, None)
      .unsafeRunSync()
      .left
      .toOption
      .get
    (e._1, e._2.error) shouldBe (StatusCode.Conflict, "address_change_refused")
    e._2.message shouldBe "server 'srv-1' is registered at 10.0.0.1:21900; this heartbeat " +
      "reports 10.0.0.2:21900 (not drained, holds no node)"
    e._2.details.map(d => (d("registered"), d("reported"), d("drained"))) shouldBe
      Some(("10.0.0.1:21900", "10.0.0.2:21900", "false"))
    e._2.actions.toList.flatten.map(a => (a.where, a.command)) shouldBe List(
      ("server", "qod fleet join ... --name <another-name>"),
      ("manager", "qod fleet drain srv-1"),
      ("manager", "qod fleet remove srv-1")
    )
    e._2.retryable shouldBe Some(false)
    store.setUnschedulable("srv-1", true)
    h.heartbeat(req(host = "10.0.0.2"), Some("secret"), loopback, None)
      .unsafeRunSync()
      .isRight shouldBe true
    store.get("srv-1").map(_.advertiseHost) shouldBe Some("10.0.0.2")
  }

  it should "400 an unknown node state" in {
    val (_, h) = fixture()
    val bad    = req().copy(node = FleetNodeReportDto(0, None, "sleeping", None, None, None))
    h.heartbeat(bad, Some("secret"), loopback, None).unsafeRunSync().left.map(_._2.error) shouldBe
      Left("invalid_node_state")
  }

  it should "400 a token digest that is not a hex SHA-256" in {
    val (_, h) = fixture()
    val bad    = req().copy(node =
      FleetNodeReportDto(0, None, "none", None, None, None, tokenSha256 = Some("x" * 64))
    )
    h.heartbeat(bad, Some("secret"), loopback, None)
      .unsafeRunSync()
      .left
      .map(e => (e._1, e._2.error)) shouldBe
      Left((StatusCode.BadRequest, "invalid_token_sha256"))
  }

  it should "400 a malformed startedAt instead of failing the request" in {
    val (_, h) = fixture()
    val bad    =
      req().copy(node = FleetNodeReportDto(0, None, "none", None, None, Some("yesterday")))
    h.heartbeat(bad, Some("secret"), loopback, None)
      .unsafeRunSync()
      .left
      .map(e => (e._1, e._2.error)) shouldBe
      Left((StatusCode.BadRequest, "invalid_started_at"))
  }

  it should "map a raised store error to 502 backend_error (the server retries next beat)" in {
    val failing = new FleetServerStore:
      def recordHeartbeat(hb: Heartbeat): HeartbeatOutcome =
        throw new IllegalStateException("server row vanished")
      def claim(
          assignment: FleetAssignment,
          reachableWithinSec: Int,
          requiredMemoryBytes: Option[Long],
          selector: Map[String, String]
      ): Either[ClaimMiss, FleetServerRow] = Left(ClaimMiss.NoneFree)
      def claimReplacing(
          assignment: FleetAssignment,
          reachableWithinSec: Int,
          requiredMemoryBytes: Option[Long],
          selector: Map[String, String]
      ): Either[ClaimMiss, FleetServerRow] = Left(ClaimMiss.NoneFree)
      def setAssignment(name: String, a: FleetAssignment): Unit = ()
      def release(nodeId: String): Option[String]               = None
      def releaseClaim(claim: FleetClaim): Boolean              = false
      def releaseOrphanClaim(
          claim: FleetClaim,
          olderThanSec: Long,
          deadAfterSec: Option[Long]
      ): Boolean =
        false
      def drainServer(server: String): Option[String]             = None
      def get(name: String): Option[FleetServerRow]               = None
      def list(): List[FleetServerRow]                            = Nil
      def byNodeId(nodeId: String): Option[FleetServerRow]        = None
      def setUnschedulable(name: String, value: Boolean): Boolean = false
      def delete(name: String): Boolean                           = false
      def approve(name: String, by: String): ApproveResult        = ApproveResult.NotFound
    val h = new FleetHandlers(
      failing,
      hbCfg,
      backend = Some(
        new FleetQuackBackend(
          failing,
          hbCfg,
          clock = () => t0,
          nodeFiles = ai.starlake.quack.NodeFilesConfig()
        )
      ),
      nodeKeys = ai.starlake.quack.edge.authz.NodeKeys.ephemeral(),
      nodeAuthzLimits = ai.starlake.quack.NodeAuthzLimitsConfig(),
      nodeFiles = ai.starlake.quack.NodeFilesConfig(),
      readEnv = _ => None
    )
    val e = h.heartbeat(req(), Some("secret"), loopback, None).unsafeRunSync().left.toOption.get
    (e._1, e._2.error) shouldBe (StatusCode.BadGateway, "backend_error")
    // A fixed message: the cause goes to the manager log, never to the caller.
    e._2.message shouldBe "fleet store error, see manager log"
    e._2.retryable shouldBe Some(true)
    e._2.message should not include "vanished"
  }

  it should "400 fleet_disabled and write no server row when the manager is not in fleet mode" in {
    val store = new InMemoryFleetServerStore(clock = () => t0)
    val h     = new FleetHandlers(
      store,
      hbCfg,
      backend = None,
      nodeKeys = ai.starlake.quack.edge.authz.NodeKeys.ephemeral(),
      nodeAuthzLimits = ai.starlake.quack.NodeAuthzLimitsConfig(),
      nodeFiles = ai.starlake.quack.NodeFilesConfig(),
      readEnv = _ => None
    )
    h.heartbeat(req(), Some("secret"), loopback, None)
      .unsafeRunSync()
      .left
      .map(e => (e._1, e._2.error)) shouldBe
      Left((StatusCode.BadRequest, "fleet_disabled"))
    h.heartbeat(req(), Some("secret"), loopback, None)
      .unsafeRunSync()
      .left
      .map(_._2.retryable) shouldBe Left(Some(false))
    store.list() shouldBe Nil
  }

  private def approvalFixture(autoApprove: String, trustedProxies: String = "") =
    val cfg = FleetConfig(
      joinToken = "secret",
      heartbeatSec = 7,
      autoApprove = autoApprove,
      trustedProxies = trustedProxies
    )
    val store   = new InMemoryFleetServerStore(clock = () => t0)
    val backend = new FleetQuackBackend(
      store,
      cfg,
      clock = () => t0,
      nodeFiles = ai.starlake.quack.NodeFilesConfig()
    )
    (
      store,
      new FleetHandlers(
        store,
        cfg,
        backend = Some(backend),
        nodeKeys = ai.starlake.quack.edge.authz.NodeKeys.ephemeral(),
        nodeAuthzLimits = ai.starlake.quack.NodeAuthzLimitsConfig(),
        nodeFiles = ai.starlake.quack.NodeFilesConfig(),
        readEnv = _ => None
      )
    )

  "heartbeat approval" should "leave a server joined from outside the list pending" in {
    val (store, h) = approvalFixture("10.0.0.0/8")
    val r          = h.heartbeat(req(), Some("secret"), addr("192.168.1.5"), None).unsafeRunSync()
    r shouldBe Right(FleetHeartbeatResponse(7, None, "pending", Some(current)))
    val row = store.get("srv-1").get
    (row.approved, row.sourceAddr) shouldBe (false, Some("192.168.1.5"))
  }

  it should "approve a server joined from inside the list" in {
    val (store, h) = approvalFixture("10.0.0.0/8")
    h.heartbeat(req(), Some("secret"), addr("10.1.2.3"), None)
      .unsafeRunSync()
      .map(_.approval) shouldBe
      Right("approved")
    store.get("srv-1").get.approvedBy shouldBe Some("auto")
  }

  it should "approve nobody automatically with an empty list" in {
    val (store, h) = approvalFixture("")
    h.heartbeat(req(), Some("secret"), loopback, None).unsafeRunSync().map(_.approval) shouldBe
      Right("pending")
  }

  it should "ignore X-Forwarded-For from a peer that is not a trusted proxy" in {
    val (store, h) = approvalFixture("10.0.0.0/8")
    h.heartbeat(req(), Some("secret"), addr("192.168.1.5"), Some("10.0.0.9"))
      .unsafeRunSync()
      .map(_.approval) shouldBe Right("pending")
    store.get("srv-1").get.sourceAddr shouldBe Some("192.168.1.5")
  }

  it should "believe X-Forwarded-For behind a trusted proxy" in {
    val (store, h) = approvalFixture("10.0.0.0/8", trustedProxies = "192.168.1.0/24")
    h.heartbeat(req(), Some("secret"), addr("192.168.1.1"), Some("10.0.0.9"))
      .unsafeRunSync()
      .map(_.approval) shouldBe Right("approved")
    store.get("srv-1").get.sourceAddr shouldBe Some("10.0.0.9")
  }

  it should "leave an unknown address pending behind a trusted proxy" in {
    val (store, h) = approvalFixture("0.0.0.0/0,::/0", trustedProxies = "192.168.1.0/24")
    h.heartbeat(req(), Some("secret"), addr("192.168.1.1"), Some("garbage"))
      .unsafeRunSync()
      .map(_.approval) shouldBe Right("pending")
    store.get("srv-1").get.sourceAddr shouldBe None
  }

  it should "approve a waiting server once the list is widened (manager restart)" in {
    val (store, strict) = approvalFixture("10.0.0.0/8")
    strict.heartbeat(req(), Some("secret"), addr("192.168.1.5"), None).unsafeRunSync()
    val widened = new FleetHandlers(
      store,
      FleetConfig(joinToken = "secret", heartbeatSec = 7),
      backend = Some(
        new FleetQuackBackend(
          store,
          hbCfg,
          clock = () => t0,
          nodeFiles = ai.starlake.quack.NodeFilesConfig()
        )
      ),
      nodeKeys = ai.starlake.quack.edge.authz.NodeKeys.ephemeral(),
      nodeAuthzLimits = ai.starlake.quack.NodeAuthzLimitsConfig(),
      nodeFiles = ai.starlake.quack.NodeFilesConfig(),
      readEnv = _ => None
    )
    widened
      .heartbeat(req(), Some("secret"), addr("192.168.1.5"), None)
      .unsafeRunSync()
      .map(_.approval) shouldBe Right("approved")
  }

  it should "never hand an assignment to a pending server, even one that holds it" in {
    val (store, h) = approvalFixture("10.0.0.0/8")
    h.heartbeat(req(), Some("secret"), addr("192.168.1.5"), None).unsafeRunSync()
    store.forceAssignment(
      "srv-1",
      FleetAssignment(
        1,
        "n1",
        PoolKey("acme", "db", "bi"),
        21900,
        "tok",
        "memory",
        Map("pgPassword" -> "p"),
        "",
        "",
        "",
        nodeProtocol = Some(current)
      )
    )
    h.heartbeat(req(), Some("secret"), addr("192.168.1.5"), None).unsafeRunSync() shouldBe
      Right(FleetHeartbeatResponse(7, None, "pending", Some(current)))
  }

  it should "409 source_change_refused for a heartbeat impersonating an approved server" in {
    val (store, h) = approvalFixture("10.0.0.0/8")
    h.heartbeat(req(), Some("secret"), addr("10.1.2.3"), None).unsafeRunSync()
    store.claim(
      FleetAssignment(
        0,
        "n1",
        PoolKey("acme", "db", "bi"),
        21900,
        "tok",
        "memory",
        Map("pgPassword" -> "p"),
        "",
        "",
        "",
        nodeProtocol = Some(current)
      ),
      30,
      None
    )
    // Same name, advertised host and port, from a source outside the list.
    val e = h
      .heartbeat(req(), Some("secret"), addr("192.168.1.5"), None)
      .unsafeRunSync()
      .left
      .toOption
      .get
    (e._1, e._2.error) shouldBe (StatusCode.Conflict, "source_change_refused")
    e._2.message shouldBe "server 'srv-1' is approved from 10.1.2.3; this heartbeat comes from " +
      "192.168.1.5, outside QOD_FLEET_AUTO_APPROVE"
    e._2.details.map(d => (d("approvedSource"), d("source"), d("autoApprove"))) shouldBe
      Some(("10.1.2.3", "192.168.1.5", "10.0.0.0/8"))
    e._2.actions.toList.flatten.map(_.command).head shouldBe "qod fleet drain srv-1"
    e._2.retryable shouldBe Some(false)
    val row = store.get("srv-1").get
    (row.approved, row.approvedSource, row.sourceAddr) shouldBe
      (true, Some("10.1.2.3"), Some("10.1.2.3"))
    // The genuine server keeps its assignment.
    h.heartbeat(req(), Some("secret"), addr("10.1.2.3"), None)
      .unsafeRunSync()
      .map(_.assignment.map(_.nodeId)) shouldBe Right(Some("n1"))
  }

  it should "409 approval_unbound for a heartbeat from outside the list on an unbound approval" in {
    val (store, h) = approvalFixture("10.0.0.0/8")
    h.heartbeat(req(), Some("secret"), addr("10.1.2.3"), None).unsafeRunSync()
    store.claim(
      FleetAssignment(
        0,
        "n1",
        PoolKey("acme", "db", "bi"),
        21900,
        "tok",
        "memory",
        Map("pgPassword" -> "p"),
        "",
        "",
        "",
        nodeProtocol = Some(current)
      ),
      30,
      None
    )
    // As the 0042 upgrade leaves a server that joined before the source was recorded.
    store.unbind("srv-1")
    // Same name, advertised host and port, from a source outside the list.
    val e = h
      .heartbeat(req(), Some("secret"), addr("192.168.1.5"), None)
      .unsafeRunSync()
      .left
      .toOption
      .get
    (e._1, e._2.error) shouldBe (StatusCode.Conflict, "approval_unbound")
    e._2.message shouldBe "server 'srv-1' was approved before its source address was recorded, " +
      "and this heartbeat comes from 192.168.1.5, outside QOD_FLEET_AUTO_APPROVE"
    val first = e._2.actions.toList.flatten.head
    first.command shouldBe "qod fleet drain srv-1"
    first.note.get should include("qod fleet undrain srv-1")
    e._2.retryable shouldBe Some(false)
    e._2.message should not include "\u2014"
    val row = store.get("srv-1").get
    (row.approved, row.approvedSource, row.sourceAddr) shouldBe (true, None, Some("10.1.2.3"))
    // A heartbeat from inside the list binds the approval and gets the assignment.
    h.heartbeat(req(), Some("secret"), addr("10.1.2.3"), None)
      .unsafeRunSync()
      .map(_.assignment.map(_.nodeId)) shouldBe Right(Some("n1"))
    store.get("srv-1").get.approvedSource shouldBe Some("10.1.2.3")
  }

  // --- Admin surface (Task 8) ----------------------------------------------------------------

  // The approver an approval records is the calling user, resolved like the audit actor: the token
  // "k" every admin case sends is a superuser session for "root" here.
  private val rootAudit = new AuditRecorder(
    NoopTelemetryStore,
    t =>
      Option.when(t == "k")(
        SessionTokenStore.Session(
          AuthenticatedProfile("root", "admin", Set.empty, Map.empty, "db", None),
          SessionScope.Superuser,
          t0
        )
      )
  )
  private def adminFixture() =
    val store   = new InMemoryFleetServerStore(clock = () => t0)
    val cfg     = FleetConfig(joinToken = "secret", reassignAfterSec = 60)
    val backend = new FleetQuackBackend(
      store,
      cfg,
      clock = () => t0,
      nodeFiles = ai.starlake.quack.NodeFilesConfig()
    )
    val h = new FleetHandlers(
      store,
      cfg,
      backend = Some(backend),
      publish = StateChangePublisher.noop,
      audit = rootAudit,
      nodeKeys = ai.starlake.quack.edge.authz.NodeKeys.ephemeral(),
      nodeAuthzLimits = ai.starlake.quack.NodeAuthzLimitsConfig(),
      nodeFiles = ai.starlake.quack.NodeFilesConfig(),
      readEnv = _ => None
    )
    (store, h)
  private def beat(store: InMemoryFleetServerStore, name: String, host: String) =
    store.recordHeartbeat(
      Heartbeat(
        name,
        host,
        21900,
        None,
        None,
        None,
        Some(4),
        Some(32L << 30),
        NodeReport(0, None, "none", None, None, None),
        // This helper builds an already-approved row for admin-surface tests unrelated to
        // approval binding; the source must be known for an auto-approval to be constructible.
        sourceAddr = Some(host),
        autoApprove = true,
        nodeProtocol = Some(ai.starlake.quack.ondemand.state.FleetServerStore.RequiredNodeProtocol)
      )
    )
  private def assignment(nodeId: String) =
    FleetAssignment(
      0,
      nodeId,
      PoolKey("acme", "db", "bi"),
      21900,
      "t",
      "memory",
      Map.empty,
      "",
      "",
      "",
      nodeProtocol = Some(current)
    )
  private val superuser: SessionScope.Resolver   = _ => SessionScope.Superuser
  private val tenantAdmin: SessionScope.Resolver =
    _ => SessionScope(false, Set("acme"))

  "listServers" should "carry the node's suggested action from the heartbeat" in {
    val (_, h) = adminFixture()
    val failed = req("a").copy(node =
      FleetNodeReportDto(0, None, "failed", None, Some("boom"), None, action = Some("fix it"))
    )
    h.heartbeat(failed, Some("secret"), loopback, None).unsafeRunSync().isRight shouldBe true
    h.listServers(Some("k"))(superuser)
      .unsafeRunSync()
      .toOption
      .get
      .servers
      .map(_.nodeAction) shouldBe List(Some("fix it"))
  }

  "listServers" should "classify liveness and carry the pool key of the assignment" in {
    val (store, h) = adminFixture()
    beat(store, "silent", "10.0.0.2"); store.backdate("silent", 100)
    beat(store, "fresh", "10.0.0.1")
    store.claim(assignment("n1"), 30, None)
    val servers =
      h.listServers(Some("k"))(superuser).unsafeRunSync().toOption.get.servers.sortBy(_.name)
    servers.map(s => (s.name, s.liveness, s.assignedNodeId, s.pool, s.cpus)) shouldBe List(
      ("fresh", "reachable", Some("n1"), Some("bi"), Some(4)),
      ("silent", "dead", None, None, Some(4))
    )
    servers.find(_.name == "silent").get.silentSeconds should be >= 100L
  }

  it should "refuse a tenant admin" in {
    val (_, h) = adminFixture()
    h.listServers(Some("k"))(tenantAdmin).unsafeRunSync().left.map(_._1) shouldBe
      Left(StatusCode.Forbidden)
  }

  "drain" should "mark unschedulable and release the assignment" in {
    val (store, h) = adminFixture()
    beat(store, "a", "10.0.0.1")
    store.claim(assignment("n1"), 30, None)
    h.drain(FleetServerOpRequest("a"), Some("k"))(superuser).unsafeRunSync() shouldBe Right(())
    val row = store.get("a").get
    (row.unschedulable, row.assignedNodeId) shouldBe (true, None)
    h.undrain(FleetServerOpRequest("a"), Some("k"))(superuser).unsafeRunSync() shouldBe Right(())
    store.get("a").get.unschedulable shouldBe false
    h.drain(FleetServerOpRequest("ghost"), Some("k"))(superuser)
      .unsafeRunSync()
      .left
      .map(_._1) shouldBe Left(StatusCode.NotFound)
  }

  it should "name a missing server and point at the listing" in {
    val (_, h) = adminFixture()
    val e      = h
      .drain(FleetServerOpRequest("ghost"), Some("k"))(superuser)
      .unsafeRunSync()
      .left
      .toOption
      .get
    (e._1, e._2.message) shouldBe (StatusCode.NotFound, "no such server 'ghost'")
    e._2.actions.toList.flatten.map(_.command) shouldBe List("qod fleet servers")
  }

  "remove" should "409 while reachable and not drained, then delete" in {
    val (store, h) = adminFixture()
    beat(store, "a", "10.0.0.1")
    h.remove(FleetServerOpRequest("a"), Some("k"))(superuser)
      .unsafeRunSync()
      .left
      .map(_._2.error) shouldBe Left("server_active")
    h.drain(FleetServerOpRequest("a"), Some("k"))(superuser).unsafeRunSync() shouldBe Right(())
    h.remove(FleetServerOpRequest("a"), Some("k"))(superuser).unsafeRunSync() shouldBe Right(())
    store.get("a") shouldBe None
  }

  it should "explain why an active server cannot be removed and how to retire it" in {
    val (store, h) = adminFixture()
    beat(store, "a", "10.0.0.1")
    val e = h
      .remove(FleetServerOpRequest("a"), Some("k"))(superuser)
      .unsafeRunSync()
      .left
      .toOption
      .get
      ._2
    e.message shouldBe "server 'a' is active (reachable, schedulable, holds no node, last " +
      "heartbeat 0s ago): its qod fleet join would re-register it"
    e.actions.toList.flatten.map(a => (a.where, a.command, a.note)) shouldBe List(
      (
        "manager",
        "qod fleet drain a",
        Some("then stop qod fleet join on a, then qod fleet remove a")
      )
    )
    e.retryable shouldBe Some(false)
  }

  it should "remove a reachable, schedulable server that is still pending" in {
    val (store, h) = adminFixture()
    store.recordHeartbeat(
      Heartbeat(
        "p",
        "10.0.0.1",
        21900,
        None,
        None,
        None,
        None,
        None,
        NodeReport(0, None, "none", None, None, None),
        sourceAddr = Some("10.0.0.1"),
        autoApprove = false,
        nodeProtocol = Some(ai.starlake.quack.ondemand.state.FleetServerStore.RequiredNodeProtocol)
      )
    )
    store.get("p").get.unschedulable shouldBe false
    h.remove(FleetServerOpRequest("p"), Some("k"))(superuser).unsafeRunSync() shouldBe Right(())
    store.get("p") shouldBe None
  }

  it should "400 fleet_disabled when the backend is not the fleet one" in {
    val h = new FleetHandlers(
      new InMemoryFleetServerStore(),
      FleetConfig(joinToken = "s"),
      backend = None,
      publish = StateChangePublisher.noop,
      nodeKeys = ai.starlake.quack.edge.authz.NodeKeys.ephemeral(),
      nodeAuthzLimits = ai.starlake.quack.NodeAuthzLimitsConfig(),
      nodeFiles = ai.starlake.quack.NodeFilesConfig(),
      readEnv = _ => None
    )
    h.listServers(Some("k"))(superuser).unsafeRunSync().left.map(_._2.error) shouldBe
      Left("fleet_disabled")
  }

  "approve" should "approve a pending server, idempotently, superuser only, recording the approving user" in {
    val (store, h) = adminFixture()
    store.recordHeartbeat(
      Heartbeat(
        "p",
        "10.0.0.1",
        21900,
        None,
        None,
        None,
        None,
        None,
        NodeReport(0, None, "none", None, None, None),
        sourceAddr = Some("10.0.0.1"),
        autoApprove = false,
        nodeProtocol = Some(ai.starlake.quack.ondemand.state.FleetServerStore.RequiredNodeProtocol)
      )
    )
    h.approve(FleetServerOpRequest("p"), Some("k"))(tenantAdmin)
      .unsafeRunSync()
      .left
      .map(_._1) shouldBe
      Left(StatusCode.Forbidden)
    store.get("p").get.approved shouldBe false
    h.approve(FleetServerOpRequest("p"), Some("k"))(superuser).unsafeRunSync() shouldBe Right(())
    val row = store.get("p").get
    row.approved shouldBe true
    row.approvedBy shouldBe Some("root")
    h.approve(FleetServerOpRequest("p"), Some("k"))(superuser).unsafeRunSync() shouldBe Right(())
    h.approve(FleetServerOpRequest("ghost"), Some("k"))(superuser)
      .unsafeRunSync()
      .left
      .map(e => (e._1, e._2.error)) shouldBe Left((StatusCode.NotFound, "not_found"))
  }

  it should "409 source_unknown for a pending server whose source is unknown" in {
    val (store, h) = adminFixture()
    store.recordHeartbeat(
      Heartbeat(
        "p",
        "10.0.0.1",
        21900,
        None,
        None,
        None,
        None,
        None,
        NodeReport(0, None, "none", None, None, None),
        sourceAddr = None,
        autoApprove = false,
        nodeProtocol = Some(ai.starlake.quack.ondemand.state.FleetServerStore.RequiredNodeProtocol)
      )
    )
    val e =
      h.approve(FleetServerOpRequest("p"), Some("k"))(superuser).unsafeRunSync().left.toOption.get
    (e._1, e._2.error) shouldBe (StatusCode.Conflict, "source_unknown")
    e._2.message shouldBe "server 'p' has no known source address yet (last heartbeat 0s ago); " +
      "approve it after its next heartbeat"
    e._2.actions.toList.flatten.map(_.command) shouldBe List(
      "qod fleet approve p",
      "set QOD_FLEET_TRUSTED_PROXIES to the proxy's address"
    )
    e._2.retryable shouldBe Some(true)
    val row = store.get("p").get
    (row.approved, row.approvedBy, row.approvedSource) shouldBe (false, None, None)
  }

  "listServers" should "carry approval, approver, time and source address" in {
    val (store, h) = adminFixture()
    store.recordHeartbeat(
      Heartbeat(
        "p",
        "10.0.0.1",
        21900,
        None,
        None,
        None,
        None,
        None,
        NodeReport(0, None, "none", None, None, None),
        sourceAddr = Some("192.168.1.5"),
        autoApprove = false,
        nodeProtocol = Some(ai.starlake.quack.ondemand.state.FleetServerStore.RequiredNodeProtocol)
      )
    )
    beat(store, "a", "10.0.0.2")
    val servers =
      h.listServers(Some("k"))(superuser).unsafeRunSync().toOption.get.servers.sortBy(_.name)
    servers.map(s => (s.name, s.approval)) shouldBe List("a" -> "approved", "p" -> "pending")
    servers.find(_.name == "p").get.sourceAddr shouldBe Some("192.168.1.5")
    servers.find(_.name == "a").get.approvedBy shouldBe Some("auto")
    servers.find(_.name == "a").get.approvedAt should not be empty
    servers.find(_.name == "p").get.approvedSource shouldBe None
    h.approve(FleetServerOpRequest("p"), Some("k"))(superuser).unsafeRunSync() shouldBe Right(())
    h.listServers(Some("k"))(superuser)
      .unsafeRunSync()
      .toOption
      .get
      .servers
      .find(_.name == "p")
      .get
      .approvedSource shouldBe Some("192.168.1.5")
  }

  /** Delegating store that records releases and runs hooks around a drain's write. */
  private final class ProbeStore(inner: InMemoryFleetServerStore) extends FleetServerStore:
    var beforeDrainWrite: () => Unit = () => ()
    var afterDrainWrite: () => Unit  = () => ()
    // When set, recordHeartbeat answers this without touching the store (a race stand-in).
    var heartbeatOutcome: Option[HeartbeatOutcome] = None
    val released = scala.collection.mutable.ListBuffer.empty[String]
    def recordHeartbeat(hb: Heartbeat): HeartbeatOutcome =
      heartbeatOutcome.getOrElse(inner.recordHeartbeat(hb))
    def claim(
        assignment: FleetAssignment,
        reachableWithinSec: Int,
        requiredMemoryBytes: Option[Long],
        selector: Map[String, String]
    ): Either[ClaimMiss, FleetServerRow] =
      inner.claim(assignment, reachableWithinSec, requiredMemoryBytes, selector)
    def claimReplacing(
        assignment: FleetAssignment,
        reachableWithinSec: Int,
        requiredMemoryBytes: Option[Long],
        selector: Map[String, String]
    ): Either[ClaimMiss, FleetServerRow] =
      inner.claimReplacing(assignment, reachableWithinSec, requiredMemoryBytes, selector)
    def setAssignment(name: String, a: FleetAssignment): Unit = inner.setAssignment(name, a)
    def release(nodeId: String): Option[String]               =
      released += nodeId
      inner.release(nodeId)
    def releaseClaim(claim: FleetClaim): Boolean = inner.releaseClaim(claim)
    def releaseOrphanClaim(
        claim: FleetClaim,
        olderThanSec: Long,
        deadAfterSec: Option[Long]
    ): Boolean =
      inner.releaseOrphanClaim(claim, olderThanSec, deadAfterSec)
    def drainServer(server: String): Option[String] =
      beforeDrainWrite()
      val id = inner.drainServer(server)
      released ++= id
      afterDrainWrite()
      id
    def get(name: String): Option[FleetServerRow]               = inner.get(name)
    def list(): List[FleetServerRow]                            = inner.list()
    def byNodeId(nodeId: String): Option[FleetServerRow]        = inner.byNodeId(nodeId)
    def setUnschedulable(name: String, value: Boolean): Boolean =
      inner.setUnschedulable(name, value)
    def delete(name: String): Boolean                    = inner.delete(name)
    def approve(name: String, by: String): ApproveResult = inner.approve(name, by)

  private final class CountingPublisher extends StateChangePublisher:
    var topology                = 0
    def topologyChanged(): Unit = topology += 1
    def rbacChanged(): Unit     = ()

  private def probeFixture() =
    val inner   = new InMemoryFleetServerStore(clock = () => t0)
    val probe   = new ProbeStore(inner)
    val cfg     = FleetConfig(joinToken = "secret", reassignAfterSec = 60)
    val backend = new FleetQuackBackend(
      probe,
      cfg,
      clock = () => t0,
      nodeFiles = ai.starlake.quack.NodeFilesConfig()
    )
    val pub = new CountingPublisher
    val h   = new FleetHandlers(
      probe,
      cfg,
      backend = Some(backend),
      publish = pub,
      nodeKeys = ai.starlake.quack.edge.authz.NodeKeys.ephemeral(),
      nodeAuthzLimits = ai.starlake.quack.NodeAuthzLimitsConfig(),
      nodeFiles = ai.starlake.quack.NodeFilesConfig(),
      readEnv = _ => None
    )
    (inner, probe, pub, h)

  "heartbeat" should "not reply with an assignment bound to another source, whatever the store said" in {
    val (inner, probe, _, h) = probeFixture()
    h.heartbeat(req(), Some("secret"), addr("10.1.2.3"), None).unsafeRunSync()
    inner.claim(assignment("n1"), 30, None).isRight shouldBe true
    // A store answer racing a concurrent rebind: the reply is read afresh and bound elsewhere.
    probe.heartbeatOutcome = Some(HeartbeatOutcome.Updated)
    h.heartbeat(req(), Some("secret"), addr("10.9.9.9"), None)
      .unsafeRunSync()
      .map(_.assignment) shouldBe Right(None)
    h.heartbeat(req(), Some("secret"), addr("10.1.2.3"), None)
      .unsafeRunSync()
      .map(_.assignment.map(_.nodeId)) shouldBe Right(Some("n1"))
  }

  "drain" should "release an assignment claimed between its read and its write" in {
    val (inner, probe, _, h) = probeFixture()
    beat(inner, "a", "10.0.0.1")
    // The row handed to drain is idle; the claim lands just before the drain's write.
    probe.beforeDrainWrite = () =>
      probe.beforeDrainWrite = () => ()
      inner.claim(assignment("n-late"), 30, None)
      ()
    h.drain(FleetServerOpRequest("a"), Some("k"))(superuser).unsafeRunSync() shouldBe Right(())
    inner.get("a").map(r => (r.unschedulable, r.assignedNodeId)) shouldBe Some((true, None))
    probe.released.toList shouldBe List("n-late")
  }

  it should "keep a claim made on its server after an undrain that follows it" in {
    val (inner, probe, _, h) = probeFixture()
    beat(inner, "a", "10.0.0.1")
    // The drain has made the server unschedulable; an undrain and a claim then land on it before
    // anything else the drain does.
    probe.afterDrainWrite = () =>
      probe.afterDrainWrite = () => ()
      inner.setUnschedulable("a", false)
      inner.claim(assignment("n-after"), 30, None)
      ()
    h.drain(FleetServerOpRequest("a"), Some("k"))(superuser).unsafeRunSync() shouldBe Right(())
    inner.get("a").flatMap(_.assignedNodeId) shouldBe Some("n-after")
  }

  it should "succeed on an idle server and release nothing" in {
    val (inner, probe, pub, h) = probeFixture()
    beat(inner, "a", "10.0.0.1")
    h.drain(FleetServerOpRequest("a"), Some("k"))(superuser).unsafeRunSync() shouldBe Right(())
    inner.get("a").map(_.unschedulable) shouldBe Some(true)
    probe.released shouldBe empty
    pub.topology shouldBe 1
  }

  "undrain" should "publish topology like drain" in {
    val (inner, _, pub, h) = probeFixture()
    beat(inner, "a", "10.0.0.1")
    h.drain(FleetServerOpRequest("a"), Some("k"))(superuser).unsafeRunSync() shouldBe Right(())
    h.undrain(FleetServerOpRequest("a"), Some("k"))(superuser).unsafeRunSync() shouldBe Right(())
    pub.topology shouldBe 2
  }

  "livenessString" should "name all three liveness classes" in {
    FleetHandlers.livenessString(ServerLiveness.Reachable) shouldBe "reachable"
    FleetHandlers.livenessString(ServerLiveness.Unreachable(42)) shouldBe "unreachable"
    FleetHandlers.livenessString(ServerLiveness.Dead) shouldBe "dead"
  }

  "livenessByName" should "map every server to its liveness in one listing" in {
    val store   = new InMemoryFleetServerStore(clock = () => t0)
    val cfg     = FleetConfig(joinToken = "secret", heartbeatTimeoutSec = 15, reassignAfterSec = 60)
    val backend = new FleetQuackBackend(
      store,
      cfg,
      clock = () => t0,
      nodeFiles = ai.starlake.quack.NodeFilesConfig()
    )
    beat(store, "up", "10.0.0.1")
    beat(store, "late", "10.0.0.2"); store.backdate("late", 30)
    beat(store, "gone", "10.0.0.3"); store.backdate("gone", 100)
    FleetHandlers.livenessByName(store, backend) shouldBe
      Map("up" -> "reachable", "late" -> "unreachable", "gone" -> "dead")
  }

  "a stored assignment" should "decode with a tenantStoreSql an earlier manager wrote" in {
    import FleetAssignment.given
    val json =
      """{"epoch":1,"nodeId":"n1","poolKey":{"tenant":"acme","tenantDb":"db","pool":"bi"},
        |"port":21900,"token":"t","kind":"memory","env":{},"dbInitSql":"","objectStoreSql":"",
        |"extraSetupSql":"","lockdownSql":"","tenantStoreSql":"x"}""".stripMargin
    io.circe.parser.decode[FleetAssignment](json).map(_.nodeId) shouldBe Right("n1")
  }

  // Task 20: an assignment stored before the tenant's initSql travelled apart carried it in
  // dbInitSql, together with the manager's resource SETs. Nothing reads that field any more, so its
  // SQL never runs as the manager's.
  it should "drop the dbInitSql of an earlier manager rather than trust it" in {
    import FleetAssignment.given
    val json =
      """{"epoch":1,"nodeId":"n1","poolKey":{"tenant":"acme","tenantDb":"db","pool":"bi"},
        |"port":21900,"token":"t","kind":"memory","env":{},"dbInitSql":"CREATE VIEW v AS SELECT 1;",
        |"objectStoreSql":"","extraSetupSql":"","lockdownSql":""}""".stripMargin
    val a = io.circe.parser.decode[FleetAssignment](json).toOption.get
    (a.resourceSql, a.tenantDbInitSql, a.tenantDbInitTrusted) shouldBe ("", "", false)
    io.circe.Encoder[FleetAssignment].apply(a).noSpaces should not include "CREATE VIEW"
  }

  // Issue #285: the manager's default-store keys are read for each heartbeat reply, like the
  // node key, and never stored with the assignment.
  private val managerStoreEnv = Map(
    "QOD_S3_ENDPOINT"          -> "fake-store:9000",
    "QOD_S3_ACCESS_KEY_ID"     -> "fake-key-id",
    "QOD_S3_SECRET_ACCESS_KEY" -> "fake-secret-marker",
    "QOD_S3_USE_SSL"           -> "false"
  )
  private val replyStore = NodeSecretFiles.ManagerStore(
    secrets = Map(
      "QOD_S3_ACCESS_KEY_ID"     -> "fake-key-id",
      "QOD_S3_SECRET_ACCESS_KEY" -> "fake-secret-marker"
    ),
    env = Map("QOD_S3_ENDPOINT" -> "fake-store:9000", "QOD_S3_USE_SSL" -> "false")
  )
  private val storedBefore285 =
    """{"epoch":1,"nodeId":"n1","poolKey":{"tenant":"acme","tenantDb":"db","pool":"bi"},
      |"port":21900,"token":"t","kind":"memory","env":{},"resourceSql":"","objectStoreSql":"",
      |"extraSetupSql":""}""".stripMargin

  it should "carry the manager's default store in the reply, read per heartbeat, never stored" in {
    import FleetAssignment.given
    val store = new InMemoryFleetServerStore(clock = () => t0)
    val h     = new FleetHandlers(
      store,
      hbCfg.copy(nodeS3Endpoint = "h:1"),
      backend = Some(
        new FleetQuackBackend(store, hbCfg, clock = () => t0, nodeFiles = NodeFilesConfig())
      ),
      nodeKeys = NodeKeys.ephemeral(),
      nodeAuthzLimits = ai.starlake.quack.NodeAuthzLimitsConfig(),
      nodeFiles = NodeFilesConfig(),
      readEnv = managerStoreEnv.get
    )
    def reply() =
      h.heartbeat(req(), Some("secret"), loopback, None).unsafeRunSync().toOption.get.assignment
    reply()
    store.claim(
      FleetAssignment(
        0,
        "n1",
        PoolKey("acme", "db", "bi"),
        21900,
        "tok",
        "memory",
        Map.empty,
        "",
        "",
        "",
        nodeProtocol = Some(current)
      ),
      30,
      None
    )
    reply().map(a => (a.storeSecrets, a.storeEnv)) shouldBe
      Some((replyStore.secrets, replyStore.env.updated("QOD_S3_ENDPOINT", "h:1")))
    withClue("the stored assignment holds a store secret: ")(
      io.circe.Encoder[FleetAssignment].apply(store.get("srv-1").get.assignment.get).noSpaces should
        not include "fake-secret-marker"
    )
  }

  it should "give a node whose database has its own store none of the manager's" in {
    val store = new InMemoryFleetServerStore(clock = () => t0)
    val h     = new FleetHandlers(
      store,
      hbCfg,
      backend = Some(
        new FleetQuackBackend(store, hbCfg, clock = () => t0, nodeFiles = NodeFilesConfig())
      ),
      nodeKeys = NodeKeys.ephemeral(),
      nodeAuthzLimits = ai.starlake.quack.NodeAuthzLimitsConfig(),
      nodeFiles = NodeFilesConfig(),
      readEnv = managerStoreEnv.get
    )
    h.heartbeat(req(), Some("secret"), loopback, None).unsafeRunSync()
    store.claim(
      FleetAssignment(
        0,
        "n1",
        PoolKey("acme", "db", "bi"),
        21900,
        "tok",
        "ducklake",
        Map.empty,
        objectStoreSql = "CREATE SECRET qod_db_store (TYPE s3);",
        extraSetupSql = "",
        nodeProtocol = Some(current)
      ),
      30,
      None
    )
    h.heartbeat(req(), Some("secret"), loopback, None)
      .unsafeRunSync()
      .toOption
      .get
      .assignment
      .map(a => (a.storeSecrets, a.storeEnv)) shouldBe Some((Map.empty, Map.empty))
  }

  // The upgrade case: an assignment stored before #285 holds no store, and its reply carries the
  // manager's keys all the same.
  it should "carry the manager's store for an assignment stored before it, and its JSON round-trips" in {
    import FleetAssignment.given
    import Dtos.given
    val a   = io.circe.parser.decode[FleetAssignment](storedBefore285).toOption.get
    val dto = FleetHandlers.toDto(
      a,
      "ab" * 32,
      ai.starlake.quack.NodeExtensionsConfig(),
      NodeFilesConfig(),
      ai.starlake.quack.NodeAuthzLimitsConfig(),
      NodeSecretFiles.managerStore(a.objectStoreSql, managerStoreEnv.get, "")
    )
    NodeSecretFiles.ManagerStore(dto.storeSecrets, dto.storeEnv) shouldBe replyStore
    val json = io.circe.Encoder[FleetAssignmentDto].apply(dto)
    json.hcursor.downField("storeSecrets").as[Map[String, String]] shouldBe Right(
      replyStore.secrets
    )
    json.hcursor.downField("storeEnv").as[Map[String, String]] shouldBe Right(replyStore.env)
    io.circe.parser.decode[FleetAssignmentDto](json.noSpaces) shouldBe Right(dto)
  }

  // A row an earlier build of #285 stored with the maps still decodes, and they are dropped.
  it should "decode a stored assignment that holds store maps, and drop them" in {
    import FleetAssignment.given
    val json = storedBefore285.stripSuffix("}") +
      ""","storeSecrets":{"QOD_S3_SECRET_ACCESS_KEY":"fake-secret-marker"},""" +
      """"storeEnv":{"QOD_S3_ENDPOINT":"h:1"}}"""
    val a = io.circe.parser.decode[FleetAssignment](json)
    a.map(_.nodeId) shouldBe Right("n1")
    io.circe.Encoder[FleetAssignment].apply(a.toOption.get).noSpaces should
      (not include "fake-secret-marker" and not include "storeEnv")
  }

  // Phase D: an assignment an earlier manager stored carries lockdownSql. It still decodes, the field
  // is dropped, and no heartbeat hands it on.
  it should "drop the lockdownSql of an earlier manager" in {
    import FleetAssignment.given
    import Dtos.given
    val json =
      """{"epoch":1,"nodeId":"n1","poolKey":{"tenant":"acme","tenantDb":"db","pool":"bi"},
        |"port":21900,"token":"t","kind":"memory","env":{},"resourceSql":"","objectStoreSql":"",
        |"extraSetupSql":"","lockdownSql":"SET disabled_filesystems = 'LocalFileSystem';"}""".stripMargin
    val a = io.circe.parser.decode[FleetAssignment](json).toOption.get
    a.nodeId shouldBe "n1"
    io.circe.Encoder[FleetAssignment].apply(a).noSpaces should not include "lockdownSql"
    val dto = FleetHandlers.toDto(
      a,
      "ab" * 32,
      ai.starlake.quack.NodeExtensionsConfig(),
      ai.starlake.quack.NodeFilesConfig(),
      ai.starlake.quack.NodeAuthzLimitsConfig(),
      NodeSecretFiles.ManagerStore.Empty
    )
    io.circe
      .Encoder[FleetAssignmentDto]
      .apply(dto)
      .noSpaces should not include "disabled_filesystems"
  }
