package ai.starlake.quack.ondemand.api

import ai.starlake.quack.FleetConfig
import ai.starlake.quack.ondemand.auth.SessionScope
import ai.starlake.quack.ondemand.fleet.{Cidr, ClientAddress, FleetLabels, ServerLiveness}
import ai.starlake.quack.ondemand.ha.StateChangePublisher
import ai.starlake.quack.ondemand.runtime.{FleetQuackBackend, NodeSecretFiles}
import ai.starlake.quack.ondemand.state.{
  ApproveResult,
  FleetAssignment,
  FleetClaim,
  FleetServerRow,
  FleetServerStore,
  Heartbeat,
  HeartbeatOutcome,
  NodeReport
}
import ai.starlake.quack.ondemand.telemetry.{AuditActions, AuditRecorder}
import cats.effect.IO
import com.typesafe.scalalogging.LazyLogging
import sttp.model.StatusCode

import java.net.InetAddress
import java.nio.charset.StandardCharsets
import java.security.MessageDigest
import java.time.Instant
import scala.util.Try

/** Fleet surface. The heartbeat (from `qod fleet join`) is machine-to-machine: `X-Fleet-Token` is
  * the credential (constant-time compare against the join token), never a session or a personal
  * access token. No clock here: every timestamp is the store's.
  *
  * The admin server endpoints (list / drain / undrain / remove / approve) are superuser only and
  * answer `400 fleet_disabled` when `backend` is None (runtimeType is not fleet).
  */
final class FleetHandlers(
    store: FleetServerStore,
    cfg: FleetConfig,
    backend: Option[FleetQuackBackend] = None,
    publish: StateChangePublisher = StateChangePublisher.noop,
    audit: AuditRecorder = AuditRecorder.noop,
    // Required: the keys each assignment's node key derives from (the manager's).
    nodeKeys: ai.starlake.quack.edge.authz.NodeKeys,
    nodeExtensions: ai.starlake.quack.NodeExtensionsConfig =
      ai.starlake.quack.NodeExtensionsConfig(),
    // Required (Main passes the manager's): a default would leave a node's local files on whatever
    // the manager was told.
    nodeFiles: ai.starlake.quack.NodeFilesConfig,
    // Required (Main passes the manager's): a default would silently run qod-node's own limits.
    nodeAuthzLimits: ai.starlake.quack.NodeAuthzLimitsConfig,
    // Required (Main passes the manager's environment): where the manager's default-store keys
    // (QOD_S3_* and the like) are read for each reply, never stored with the assignment.
    readEnv: String => Option[String]
) extends LazyLogging:
  type Out[A] = IO[Either[(StatusCode, ErrorResponse), A]]

  private val ValidStates = Set("none", "starting", "running", "failed", "stopped")
  private val Sha256Hex   = "[0-9a-f]{64}".r

  // Parsed once; FleetConfig validated both at boot.
  private val autoApproveList = cfg.autoApproveCidrs
  private val trustedProxies  = cfg.trustedProxyCidrs

  private def tokenOk(provided: Option[String]): Boolean =
    cfg.joinToken.nonEmpty && provided.exists(p =>
      MessageDigest.isEqual(
        p.getBytes(StandardCharsets.UTF_8),
        cfg.joinToken.getBytes(StandardCharsets.UTF_8)
      )
    )

  private val disabled = FleetErrors.disabled

  /** A raised store error becomes `502 backend_error` with a fixed message: the cause (SQL text,
    * constraint names, hosts) is logged at WARN, never echoed to the caller. `onRaised` runs after
    * the log line, e.g. to write an "error" audit row.
    */
  private def storeErrorTo502[A](what: String)(onRaised: Throwable => Unit)(
      io: => Out[A]
  ): Out[A] =
    IO.defer(io).attempt.map {
      case Right(r) => r
      case Left(t)  =>
        logger.warn(s"fleet: $what failed: ${t.getMessage}", t)
        onRaised(t)
        Left(FleetErrors.backendError)
    }

  /** `peer` is the TCP peer; `forwardedFor` is believed only when the peer is a trusted proxy. The
    * resolved address decides auto-approval (QOD_FLEET_AUTO_APPROVE); an unknown one never does.
    */
  def heartbeat(
      req: FleetHeartbeatRequest,
      token: Option[String],
      peer: Option[InetAddress],
      forwardedFor: Option[String]
  ): Out[FleetHeartbeatResponse] =
    val startedAt    = req.node.startedAt.map(s => Try(Instant.parse(s)).toOption)
    val labelProblem = req.labels.flatMap(FleetLabels.validate(_).left.toOption)
    // Not a fleet manager: no server rows may be written, whoever the caller (on a local or K8s
    // manager the route sits behind the API-key guard, so any admitted caller reaches it).
    if backend.isEmpty then IO.pure(Left(disabled))
    else if !tokenOk(token) then IO.pure(Left(FleetErrors.unauthorized))
    else if !ValidStates.contains(req.node.state) then
      IO.pure(Left(FleetErrors.invalidNodeState(req.node.state)))
    else if startedAt.contains(None) then
      IO.pure(Left(FleetErrors.invalidStartedAt(req.node.startedAt.getOrElse(""))))
    else if labelProblem.isDefined then IO.pure(Left(FleetErrors.invalidLabels(labelProblem.get)))
    else if req.node.tokenSha256.exists(d => !Sha256Hex.matches(d)) then
      IO.pure(Left(FleetErrors.invalidTokenSha256))
    else
      val report = NodeReport(
        req.node.assignmentEpoch,
        req.node.nodeId,
        req.node.state,
        req.node.pid,
        req.node.error,
        startedAt.flatten,
        action = req.node.action,
        tokenSha256 = req.node.tokenSha256
      )
      val source = ClientAddress.resolve(peer, forwardedFor, trustedProxies)
      val autoOk = source.exists(a => Cidr.anyContains(autoApproveList, a))
      val hb     = Heartbeat(
        req.name,
        req.advertiseHost,
        req.nodePort,
        req.qodVersion,
        req.os,
        req.duckdbVersion,
        req.cpus,
        req.memoryBytes,
        report,
        sourceAddr = source.map(_.getHostAddress),
        autoApprove = autoOk,
        nodeProtocol = req.nodeProtocol,
        labels = req.labels
      )
      // A refusal writes nothing, so the row read right after it is the one that decided it.
      def refuse(build: Option[FleetServerRow] => FleetErrors.Err): Out[FleetHeartbeatResponse] =
        IO.blocking(store.get(req.name)).map(row => Left(build(row)))
      val record: Out[FleetHeartbeatResponse] =
        IO.blocking(store.recordHeartbeat(hb)).flatMap {
          case HeartbeatOutcome.AddressChangeRefused =>
            refuse(row =>
              FleetErrors.addressChangeRefused(
                req.name,
                s"${req.advertiseHost}:${req.nodePort}",
                row
              )
            )
          case HeartbeatOutcome.SourceChangeRefused =>
            refuse(row =>
              FleetErrors.sourceChangeRefused(req.name, hb.sourceAddr, row, cfg.autoApprove)
            )
          case HeartbeatOutcome.ApprovalUnbound =>
            IO.pure(Left(FleetErrors.approvalUnbound(req.name, hb.sourceAddr, cfg.autoApprove)))
          case outcome =>
            IO.blocking(rowToAnswer(req.name, req.nodeProtocol))
              .map(_.map { row =>
                val approval = if row.exists(_.approved) then "approved" else "pending"
                if outcome == HeartbeatOutcome.Joined then
                  val from = hb.sourceAddr.getOrElse("an unknown address")
                  logger.info(
                    s"fleet: server '${req.name}' joined from $from " +
                      s"(advertises ${req.advertiseHost}:${req.nodePort}): " +
                      (if approval == "approved" then "auto-approved"
                       else "pending approval (source not in QOD_FLEET_AUTO_APPROVE)")
                  )
                  audit.restAs(
                    req.name,
                    "fleet",
                    "control-plane",
                    AuditActions.FleetJoin,
                    "ok",
                    target = Some(req.name),
                    detail = Map("source" -> from, "approval" -> approval)
                  )
                FleetHeartbeatResponse(
                  cfg.heartbeatSec,
                  // Only an approved server is ever handed its assignment (which carries the
                  // node token, the node key and pgPassword). A pending row should hold none,
                  // but a row can be reset to pending while it still holds one (e.g. a
                  // re-address racing a drain); the reply must not leak it then. Likewise only
                  // to the source the approval is bound to: the row is read afresh here, after
                  // the store's check, so a concurrent rebind must not hand the assignment to
                  // the old source. And only to a join process reporting this manager's node
                  // protocol: one of another release (a server downgraded, or replaced under its
                  // name, after its claim) may not know what the assignment carries, and its
                  // spawn script would ignore a metastore key it does not know.
                  row
                    .filter(r =>
                      r.approved && r.approvedSource.forall(b => hb.sourceAddr.contains(b)) &&
                        req.nodeProtocol.contains(FleetServerStore.RequiredNodeProtocol)
                    )
                    .flatMap(_.assignment)
                    .map(a =>
                      FleetHandlers
                        .toDto(
                          a,
                          nodeKeys.keyHex(a.nodeId),
                          nodeExtensions,
                          nodeFiles,
                          nodeAuthzLimits,
                          NodeSecretFiles
                            .managerStore(a.objectStoreSql, readEnv, cfg.nodeS3Endpoint)
                        )
                    ),
                  approval,
                  Some(FleetServerStore.RequiredNodeProtocol)
                )
              })
        }
      // A store error (e.g. the server deleted concurrently, after the store's retry) must not
      // become a bodyless 500: answer 502 backend_error; the server retries.
      storeErrorTo502(s"heartbeat of '${req.name}'")(_ => ())(record)

  /** The server row a recorded heartbeat is answered from. A claim made for another release than
    * the server now runs is released: its binaries changed under it. That is judged against the row
    * read here, not against the request, which may be older than a claim made since.
    */
  private def rowToAnswer(
      name: String,
      reported: Option[Int]
  ): Either[FleetErrors.Err, Option[FleetServerRow]] =
    val row = store.get(name)
    row.flatMap(r => FleetClaim.of(r).zip(r.assignment).map((r, _, _))) match
      case Some((r, claim, a)) if madeForAnotherRelease(a, r) =>
        if store.releaseClaim(claim) then
          logger.warn(
            s"fleet: server '$name' reports node protocol ${r.nodeProtocol.fold("none")(_.toString)}; " +
              s"released its claim of ${claim.nodeId}, made for another release"
          )
        judged(name, reported, store.get(name))
      case _ => judged(name, reported, row)

  /** A claim that names no protocol was made by 0.20.0 or earlier. Its node was not counted as this
    * release's, so others may have been started in its place: handed back once the server runs this
    * release, it would come on top of them.
    */
  private def madeForAnotherRelease(a: FleetAssignment, r: FleetServerRow): Boolean =
    a.nodeProtocol match
      case Some(p) => !r.nodeProtocol.contains(p)
      case None    => r.nodeProtocol.contains(FleetServerStore.RequiredNodeProtocol)

  /** A claim withheld from this caller is a refusal, never an answer with no assignment: the join
    * process stops its node on that. It is withheld from a caller of another protocol than this
    * manager's, or than the one the claim was made for.
    */
  private def judged(
      name: String,
      reported: Option[Int],
      row: Option[FleetServerRow]
  ): Either[FleetErrors.Err, Option[FleetServerRow]] =
    val mine = FleetServerStore.RequiredNodeProtocol
    row.flatMap(_.assignment) match
      case Some(a)
          if !reported.contains(mine) || a.nodeProtocol.exists(p => !reported.contains(p)) =>
        Left(FleetErrors.otherRelease(name, reported, mine))
      case _ => Right(row)

  // --- Admin surface ---------------------------------------------------------------------------

  private def fleetEnabled[A](f: FleetQuackBackend => Out[A]): Out[A] =
    backend match
      case None    => IO.pure(Left(disabled))
      case Some(b) => f(b)

  private def dto(b: FleetQuackBackend, r: FleetServerRow): FleetServerDto =
    FleetServerDto(
      name = r.name,
      advertiseHost = r.advertiseHost,
      nodePort = r.nodePort,
      liveness = FleetHandlers.livenessString(b.livenessOf(r)),
      silentSeconds = r.silentSeconds,
      unschedulable = r.unschedulable,
      assignedNodeId = r.assignedNodeId,
      tenant = r.assignment.map(_.poolKey.tenant),
      tenantDb = r.assignment.map(_.poolKey.tenantDb),
      pool = r.assignment.map(_.poolKey.pool),
      nodeState = r.nodeState,
      nodeError = r.nodeError,
      qodVersion = r.qodVersion,
      duckdbVersion = r.duckdbVersion,
      cpus = r.cpus,
      memoryBytes = r.memoryBytes,
      joinedAt = r.joinedAt.toString,
      lastHeartbeatAt = r.lastHeartbeatAt.toString,
      approval = if r.approved then "approved" else "pending",
      approvedBy = r.approvedBy,
      approvedAt = r.approvedAt.map(_.toString),
      sourceAddr = r.sourceAddr,
      approvedSource = r.approvedSource,
      nodeAction = r.nodeAction,
      labels = r.labels
    )

  def listServers(apiKey: Option[String])(
      scopeOf: SessionScope.Resolver
  ): Out[FleetServerListResponse] =
    SuperuserCheck.reject(apiKey)(scopeOf) match
      case Some(err) => IO.pure(Left(err))
      case None      =>
        fleetEnabled { b =>
          storeErrorTo502("listing servers")(_ => ()) {
            IO.blocking(store.list())
              .map(rows => Right(FleetServerListResponse(rows.map(dto(b, _)))))
          }
        }

  /** Common shape of the server mutations: superuser gate (denied audit row), fleet gate, 404 on an
    * unknown name, then `f` with an ok / error audit row. A raised error maps to 502 with an error
    * audit row.
    */
  private def serverOp(req: FleetServerOpRequest, apiKey: Option[String], action: String)(
      scopeOf: SessionScope.Resolver
  )(f: (FleetQuackBackend, FleetServerRow) => Out[Unit]): Out[Unit] =
    def auditAs(outcome: String): Unit =
      audit.rest(apiKey, "control-plane", action, outcome, target = Some(req.name))
    SuperuserCheck.reject(apiKey)(scopeOf) match
      case Some(err) =>
        auditAs("denied")
        IO.pure(Left(err))
      case None =>
        fleetEnabled { b =>
          storeErrorTo502(s"$action of '${req.name}'")(_ => auditAs("error")) {
            IO.blocking(store.get(req.name)).flatMap {
              case None =>
                IO.pure(Left(FleetErrors.notFound(req.name)))
              case Some(row) =>
                f(b, row).flatTap(r => IO.delay(auditAs(if r.isRight then "ok" else "error")))
            }
          }
        }

  /** Stop scheduling onto the server and release its assignment; the next reconcile respawns the
    * node elsewhere or leaves the slot pending. The router keeps routing to the node until that
    * reconcile tick drops it (up to `reconcileIntervalSec`).
    */
  def drain(req: FleetServerOpRequest, apiKey: Option[String])(
      scopeOf: SessionScope.Resolver
  ): Out[Unit] =
    serverOp(req, apiKey, AuditActions.FleetDrain)(scopeOf) { (_, row) =>
      IO.blocking(store.drainServer(row.name)) *>
        IO.delay(publish.topologyChanged()).as(Right(()))
    }

  def undrain(req: FleetServerOpRequest, apiKey: Option[String])(
      scopeOf: SessionScope.Resolver
  ): Out[Unit] =
    serverOp(req, apiKey, AuditActions.FleetUndrain)(scopeOf) { (_, row) =>
      // Published like drain: the server is schedulable again, peers should see it.
      IO.blocking(store.setUnschedulable(row.name, false)) *>
        IO.delay(publish.topologyChanged()).as(Right(()))
    }

  /** Let a pending server take nodes. Idempotent; the first approver (the calling user, as the
    * audit row names it) and time are kept. The next reconcile pass fills pending slots onto it.
    * Refused (409 source_unknown) while the server's latest heartbeat has no known source address:
    * the approval is bound to that source.
    */
  def approve(req: FleetServerOpRequest, apiKey: Option[String])(
      scopeOf: SessionScope.Resolver
  ): Out[Unit] =
    serverOp(req, apiKey, AuditActions.FleetApprove)(scopeOf) { (_, row) =>
      IO.blocking(store.approve(row.name, audit.actorOf(apiKey)._1)).flatMap {
        case ApproveResult.NotFound =>
          IO.pure(Left(FleetErrors.notFound(row.name)))
        // An approval with no known source would bind to whoever heartbeats first.
        case ApproveResult.SourceUnknown =>
          IO.pure(Left(FleetErrors.sourceUnknown(row, cfg.trustedProxies)))
        case _ => IO.delay(publish.topologyChanged()).as(Right(()))
      }
    }

  /** Refused while an approved server is reachable and still schedulable: a live join process would
    * re-register on its next heartbeat and could be holding a node. A pending server holds no node
    * by construction, so it can be removed at any time (its join process re-joins as pending unless
    * it is stopped).
    */
  def remove(req: FleetServerOpRequest, apiKey: Option[String])(
      scopeOf: SessionScope.Resolver
  ): Out[Unit] =
    serverOp(req, apiKey, AuditActions.FleetRemove)(scopeOf) { (b, row) =>
      if row.approved && b.livenessOf(row) == ServerLiveness.Reachable && !row.unschedulable
      then IO.pure(Left(FleetErrors.serverActive(row, b.livenessOf(row))))
      else IO.blocking(store.delete(row.name)).as(Right(()))
    }

object FleetHandlers:

  /** The fixed message of every fleet `502 backend_error`; the cause is in the manager log. */
  val StoreError = "fleet store error, see manager log"

  /** One store listing, every server's liveness by name (the pool listing's serverState). */
  def livenessByName(store: FleetServerStore, backend: FleetQuackBackend): Map[String, String] =
    store.list().map(r => r.name -> livenessString(backend.livenessOf(r))).toMap

  def livenessString(l: ServerLiveness): String = l match
    case ServerLiveness.Reachable      => "reachable"
    case ServerLiveness.Unreachable(_) => "unreachable"
    case ServerLiveness.Dead           => "dead"

  /** The heartbeat's assignment, with the node key derived for its node id, the manager's extension
    * policy, whether its nodes may open local files, its decide limits and its default store from
    * [[NodeSecretFiles.managerStore]] (none stored).
    */
  def toDto(
      a: FleetAssignment,
      authzKey: String,
      extensions: ai.starlake.quack.NodeExtensionsConfig,
      files: ai.starlake.quack.NodeFilesConfig,
      limits: ai.starlake.quack.NodeAuthzLimitsConfig,
      store: NodeSecretFiles.ManagerStore
  ): FleetAssignmentDto =
    FleetAssignmentDto(
      a.epoch,
      a.nodeId,
      FleetPoolKeyDto(a.poolKey.tenant, a.poolKey.tenantDb, a.poolKey.pool),
      a.port,
      a.token,
      authzKey,
      a.kind,
      a.env,
      a.resourceSql,
      a.objectStoreSql,
      a.extraSetupSql,
      FleetNodeExtensionsDto(
        extensions.allowCommunity,
        extensions.allowUnsigned,
        extensions.autoinstallKnown
      ),
      FleetNodeFilesDto(files.allowLocal),
      FleetNodeAuthzLimitsDto(limits.decideTimeoutMs, limits.cacheEntries),
      a.tenantDbInitSql,
      a.tenantDbInitTrusted,
      a.tenantPoolInitSql,
      a.tenantPoolInitTrusted,
      store.secrets,
      store.env
    )
