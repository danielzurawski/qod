package ai.starlake.quack.ondemand.runtime

import ai.starlake.quack.FleetConfig
import ai.starlake.quack.model.{NodeSpec, PoolKey, RunningNode}
import ai.starlake.quack.ondemand.fleet.{
  FleetLiveness,
  NodePgAddress,
  NodeResourceSql,
  PendingDetail,
  ServerLiveness
}
import ai.starlake.quack.ondemand.state.{
  ClaimMiss,
  FleetAssignment,
  FleetClaim,
  FleetServerRow,
  FleetServerStore
}
import cats.effect.IO
import com.typesafe.scalalogging.LazyLogging
import io.fabric8.kubernetes.api.model.Quantity

import java.time.Instant
import scala.collection.concurrent.TrieMap
import scala.concurrent.duration._
import scala.util.Try

/** No server is free (or none fits, or none carries the cohort's labels) for `nodeId`. `heldBy`
  * names the schedulable server that still holds the node id's assignment (kept, since the
  * replacement claim rolled back), None when nothing holds it or the holder is drained: a drained
  * holder (a crash between drain's release and its flag) must not keep the node forever. `detail`
  * is the operator-facing sentence of [[ai.starlake.quack.ondemand.fleet.PendingDetail]], None when
  * the server listing failed.
  */
final case class NoFreeServer(
    poolKey: PoolKey,
    nodeId: String,
    reason: String,
    heldBy: Option[String] = None,
    detail: Option[String] = None
) extends RuntimeException(s"no fleet server for $poolKey/$nodeId ($reason)")
final case class FleetStartTimeout(server: String, nodeId: String, seconds: Int)
    extends RuntimeException(s"fleet server $server did not report $nodeId running in ${seconds}s")
final case class FleetClaimLost(server: String, nodeId: String)
    extends RuntimeException(
      s"fleet server $server no longer holds $nodeId (drained, removed or released while starting)"
    )
final case class FleetNodeFailed(server: String, nodeId: String, error: String)
    extends RuntimeException(s"fleet server $server reports $nodeId failed: $error")

/** Quack nodes on a dynamically joining fleet of servers, one node per server. Servers are rows in
  * qodstate_fleet_server kept fresh by `qod fleet join` heartbeats in qodstate_fleet_heartbeat;
  * this backend only claims and releases assignments and waits for the server's report. Liveness
  * always comes from the store's clock (`FleetServerRow.silentSeconds`), so HA replicas agree; the
  * injected `clock` is only for this JVM's own deadlines. Design:
  * docs/superpowers/specs/2026-09-25-fleet-backend-design.md.
  */
final class FleetQuackBackend(
    store: FleetServerStore,
    cfg: FleetConfig,
    clock: () => Instant = () => Instant.now(),
    pollInterval: FiniteDuration = 1.second,
    defaultPgHost: String = "",
    defaultPgPort: String = "",
    // The setting FleetHandlers hands each assignment, for the supervisor's block of a local data
    // path. Required: a default would have the supervisor start nodes that cannot serve.
    nodeFiles: ai.starlake.quack.NodeFilesConfig
) extends QuackBackend
    with LazyLogging:

  override val isFleet: Boolean = true

  // A cohort's nodeSelector steers the claim (`labels @> selector`); its tolerations are ignored.
  override val supportsPlacement: Boolean = true

  override val allowsLocalFiles: Boolean = nodeFiles.allowLocal

  def livenessOf(row: FleetServerRow): ServerLiveness =
    FleetLiveness.classify(row.silentSeconds, cfg.heartbeatTimeoutSec, cfg.reassignAfterSec)

  /** Injected by Main so the backend does not depend on the whole ControlPlaneStore. Defaults to
    * "exists" so an unwired backend releases nothing in `discoverExisting` (fail-safe).
    */
  var nodeRowExists: String => Boolean = _ => true

  // Metastore keys that reach no fleet server, named once per pool and key.
  private val droppedKeys = new NodeMetastore.DroppedKeys(logger)

  // Pools whose tolerations were already named. A fleet server has labels but no taints, so a
  // toleration means nothing here; it is ignored, not refused, so a pool exported from Kubernetes
  // imports and runs on a fleet. Once per pool, like droppedKeys: every slot start passes here.
  private val toleratedPools = TrieMap.empty[PoolKey, Unit]

  private def reportTolerations(spec: NodeSpec): Unit =
    val n = spec.placement.tolerations.size
    if n > 0 && toleratedPools.putIfAbsent(spec.poolKey, ()).isEmpty then
      logger.warn(
        s"${spec.poolKey}: ignoring $n toleration(s) of a cohort placement: fleet servers have " +
          "no taints, only labels a nodeSelector can match"
      )

  private def assignmentFor(spec: NodeSpec, token: String): FleetAssignment =
    droppedKeys.report(spec.poolKey, spec.metastore)
    FleetAssignment(
      epoch = 0L, // the store bumps and writes the real epoch
      nodeId = spec.nodeId,
      poolKey = spec.poolKey,
      port = 0, // the store stamps the claimed server's node_port
      token = token,
      kind = spec.kindWire,
      // Only TenantDb.NodeEnvKeys of the metastore and its own secrets (NodeMetastore), which the
      // join process lays over the spawn script's environment and writes to files: the metastore
      // is tenant-admin input, and any other name would reach the fleet server's node launcher.
      // The managed Postgres as servers reach it (QOD_FLEET_NODE_PG_HOST), never the manager's
      // own connection.
      env = NodePgAddress.rewrite(
        NodeMetastore.env(spec.metastore) ++ NodeMetastore.secrets(spec.metastore),
        defaultPgHost,
        defaultPgPort,
        cfg.nodePgHost,
        cfg.nodePgPort
      ),
      // Pool cpu/memory as DuckDB SETs, which the spawn script runs ahead of the tenant-db's own
      // initSql, so an explicit operator SET there still wins (later SET overrides).
      resourceSql = NodeResourceSql.render(spec.cpu, spec.memory),
      objectStoreSql = spec.objectStoreSql,
      extraSetupSql = spec.extraSetupSql,
      tenantDbInitSql = spec.tenantDbInitSql,
      tenantDbInitTrusted = spec.tenantDbInitTrusted,
      tenantPoolInitSql = spec.tenantPoolInitSql,
      tenantPoolInitTrusted = spec.tenantPoolInitTrusted,
      nodeProtocol = Some(QodNodeBinary.Protocol)
    )

  private def requiredMemoryBytes(spec: NodeSpec): Option[Long] =
    spec.memory.filter(_.nonEmpty).flatMap { m =>
      val parsed = Try(Quantity.getAmountInBytes(new Quantity(m)).longValue).toOption
      if parsed.isEmpty then
        logger.warn(
          s"fleet: unparsable memory '$m' for ${spec.nodeId}; claiming without a memory fit"
        )
      parsed
    }

  def start(spec: NodeSpec): IO[RunningNode] =
    IO.uncancelable(poll => claimStart(spec).flatMap(_.run(poll)))

  /** Claims a server for `spec` and leaves the wait for its node to report running. The supervisor
    * claims a pool's slots one after another, in slot order, as each claim takes the server the
    * slots after it no longer get, and waits for several at once.
    */
  override def claimStart(spec: NodeSpec): IO[QuackBackend.ClaimedStart] =
    val token = LocalQuackBackend.randomToken()
    // The supervisor only starts a node id it believes has no live node, so any server still
    // holding this id is stale: a dead or drained server, a crash orphan (claimed and running, but
    // the manager died before writing the node row), or a server that came back between the
    // reconcile pass's read and this start. `claimReplacing` releases that holder and claims in
    // ONE transaction, and only when a replacement claim succeeds:
    //   - on NoFreeServer the holder keeps its assignment (owner policy), so a dead server that
    //     returns before capacity appears resumes its node without a restart;
    //   - a reachable, schedulable stale holder (a crash orphan) is re-claimed in place under a
    //     new epoch and token, and its join process restarts the node on the new assignment identity;
    //   - otherwise the holder's join process sees no assignment on its next heartbeat and stops its node.
    // Releasing first also keeps the unique assigned_node_id from refusing the claim.
    // The claim runs uncancelable and hands its release with it: the caller arms the release
    // before any cancellation can reach it (ClaimedStart.run), so a cancellation between the
    // claim and the wait cannot leak a claimed server. Every non-success outcome after the claim
    // (error, cancellation, failed report, timeout) releases it.
    // The cohort's nodeSelector narrows the claim to servers carrying every pair; an empty one
    // (no cohorts, a maintenance or merge node) takes any server, plain ones first.
    val need     = requiredMemoryBytes(spec)
    val selector = spec.placement.nodeSelector
    IO.uncancelable { _ =>
      IO.blocking {
        reportTolerations(spec)
        store.claimReplacing(assignmentFor(spec, token), cfg.heartbeatTimeoutSec, need, selector)
      }.flatMap {
        case Left(miss) =>
          val reason = miss match
            case ClaimMiss.NoneFree     => "none_free"
            case ClaimMiss.NoneUpgraded => "none_upgraded"
            case ClaimMiss.NoneFits     => "none_fits"
            case ClaimMiss.NoneMatch    => "none_match"
          val holderIO =
            IO.blocking(store.byNodeId(spec.nodeId).filterNot(_.unschedulable).map(_.name))
          // A failed listing must not mask the miss itself: the slot stays pending either way.
          val detailIO =
            IO.blocking(PendingDetail.describe(reason, store.list(), livenessOf, need, selector))
              .attempt
              .map(_.toOption)
          holderIO.flatMap { holder =>
            detailIO.flatMap { detail =>
              IO.raiseError(NoFreeServer(spec.poolKey, spec.nodeId, reason, holder, detail))
            }
          }
        case Right(row) =>
          val claim  = FleetClaim(row.name, spec.nodeId, token)
          val waited = awaitRunning(claim).map { _ =>
            RunningNode(
              nodeId = spec.nodeId,
              poolKey = spec.poolKey,
              role = spec.role,
              host = row.advertiseHost,
              port = row.nodePort,
              token = token,
              pid = None,
              podName = None,
              startedAt = RunningNode.startStamp(clock()),
              maxConcurrent = spec.maxConcurrent,
              serverName = Some(row.name)
            )
          }
          IO.pure(
            QuackBackend.ClaimedStart(
              waited,
              IO.blocking(store.releaseClaim(claim)).attempt.void
            )
          )
      }
    }

  /** True when `row`'s node state answers `claim`: the row still holds that very claim, and the
    * stored report names the claim's token. Claim and release never reset node_state, so a
    * `running` or `failed` left by the previous assignment would otherwise read as the current one;
    * and a heartbeat stamps its row at its transaction's start, so a report about the previous
    * claim can carry a later stamp than this claim. A join process that sends no token digest
    * (older than this release) is judged by time instead: a heartbeat recorded after the claim,
    * both stamps on the store's clock (Postgres now()), so HA replicas agree.
    */
  private def reportsFor(row: FleetServerRow, claim: FleetClaim): Boolean =
    FleetClaim.of(row).contains(claim) && (row.nodeTokenSha256 match
      case Some(digest) => digest == FleetClaim.tokenSha256(claim.token)
      case None         => row.claimedAt.exists(c => row.lastHeartbeatAt.isAfter(c)))

  private def awaitRunning(claim: FleetClaim): IO[Unit] =
    val deadline       = clock().plusSeconds(cfg.startupTimeoutSec.toLong)
    def loop: IO[Unit] =
      IO.blocking(store.get(claim.server)).flatMap {
        case Some(row) if reportsFor(row, claim) && row.nodeState == "running" => IO.unit
        case Some(row) if reportsFor(row, claim) && row.nodeState == "failed"  =>
          IO.raiseError(
            FleetNodeFailed(claim.server, claim.nodeId, row.nodeError.getOrElse("unknown"))
          )
        // The claim was taken away or replaced (drain, remove, a release, a newer claim of the same
        // node): nothing can answer it any more, so fail now instead of holding the per-pool lock
        // to the startup deadline, and never take a newer claim's node for this one. The caller's
        // release on failure is then a no-op.
        case r if !r.flatMap(FleetClaim.of).contains(claim) =>
          IO.raiseError(FleetClaimLost(claim.server, claim.nodeId))
        case _ if !clock().isBefore(deadline) =>
          IO.raiseError(FleetStartTimeout(claim.server, claim.nodeId, cfg.startupTimeoutSec))
        case _ => IO.sleep(pollInterval) *> loop
      }
    loop

  /** Never fails: a store error is logged and swallowed, since callers tear down regardless. */
  def stop(key: PoolKey, nodeId: String): IO[Unit] =
    stopOrFail(key, nodeId).handleErrorWith(e =>
      IO.delay(logger.warn(s"fleet: stop of $nodeId failed: ${e.getMessage}", e))
    )

  override def stopOrFail(key: PoolKey, nodeId: String): IO[Unit] =
    IO.blocking(store.release(nodeId)).flatMap {
      case None         => IO.unit
      case Some(server) =>
        val deadline       = clock().plusSeconds(cfg.stopTimeoutSec.toLong)
        def loop: IO[Unit] =
          IO.blocking(store.get(server)).flatMap {
            case Some(row) if row.nodeState == "stopped" || row.nodeState == "none" => IO.unit
            case Some(row) if livenessOf(row) != ServerLiveness.Reachable           => IO.unit
            case _ if !clock().isBefore(deadline)                                   =>
              IO.delay(
                logger
                  .warn(s"fleet: $server did not confirm stop of $nodeId in ${cfg.stopTimeoutSec}s")
              )
            case _ => IO.sleep(pollInterval) *> loop
          }
        loop
    }

  /** A node no server holds has nothing left to clear. */
  override def removeAbsent(key: PoolKey, nodeId: String): IO[Boolean] =
    IO.blocking(store.byNodeId(nodeId).isEmpty)

  def isAlive(nodeId: String): Boolean =
    store
      .byNodeId(nodeId)
      .exists(r =>
        livenessOf(r) == ServerLiveness.Reachable && r.nodeState == "running" && runsOurProtocol(r)
      )

  // A server on another protocol runs nothing of ours, whatever its claim says: an earlier release's
  // leader can respawn one of our rows on its own server.
  // A server reporting none is of an earlier release too: only a store without a node protocol
  // has it.
  private def runsOurProtocol(row: FleetServerRow): Boolean =
    row.nodeProtocol.fold(store.nodeOwner.isEmpty)(_ == QodNodeBinary.Protocol)

  /** `qod fleet join` runs only a qod-node that serves the exchange, beside the node's port. */
  override def exchangePort(node: RunningNode): Option[Int] = Some(ExchangePort.of(node.port))

  /** The server holding `node`'s assignment is the truth: `start` writes its address and the
    * assignment's token into the node, but a manager that dies between the claim and the node row
    * write leaves the row naming the previous server.
    */
  override def located(node: RunningNode): IO[RunningNode] =
    IO.blocking(locatedOn(store.byNodeId(node.nodeId), node))

  /** [[located]], given the server row holding `node`'s assignment, if any. */
  private def locatedOn(holder: Option[FleetServerRow], node: RunningNode): RunningNode =
    holder.flatMap(r => r.assignment.map(a => (r, a))) match
      case Some((row, a)) =>
        val current = node.copy(
          host = row.advertiseHost,
          port = row.nodePort,
          token = a.token,
          serverName = Some(row.name)
        )
        if current == node then node else current
      case None => node

  /** Filtered on the pool key inside the assignment only; node-id prefixes are ambiguous. */
  override def liveNodeIds(key: PoolKey): IO[Option[Set[String]]] =
    IO.blocking(Some(liveOn(store.list().filter(runsOurProtocol), key)))

  override def liveNodeIdsOfAllReleases(key: PoolKey): IO[Option[Set[String]]] =
    IO.blocking(Some(liveOn(store.list(), key)))

  /** The nodes of `key` that live on `rows`. */
  private def liveOn(rows: List[FleetServerRow], key: PoolKey): Set[String] =
    rows
      .collect {
        case r if r.assignment.exists(_.poolKey == key) && livenessOf(r) != ServerLiveness.Dead =>
          r.assignment.map(_.nodeId)
      }
      .flatten
      .toSet

  /** One read of every server row, answered as [[liveNodeIds]] and [[located]] answer from theirs.
    * A node two rows name as theirs is not taken as where its row says.
    */
  override def liveListing(): IO[Option[QuackBackend.LiveListing]] = IO.blocking {
    val rows = store.list()
    Some(new QuackBackend.LiveListing:
      def live(key: PoolKey): Set[String]        = liveOn(rows.filter(runsOurProtocol), key)
      def atRecorded(node: RunningNode): Boolean =
        rows.filter(_.assignedNodeId.contains(node.nodeId)) match
          case Nil         => true
          case List(owner) => locatedOn(Some(owner), node) eq node
          case _           => false)
  }

  /** The silence past which [[livenessOf]] calls a server dead, for the store's orphan release:
    * None when it never does (`reassignAfterSec = -1`).
    */
  override def serverDeadAfterSec: Option[Long] =
    Option.when(cfg.reassignAfterSec != -1)(
      math.max(cfg.heartbeatTimeoutSec, cfg.reassignAfterSec).toLong
    )

  /** Leader duty at boot / promotion. Nothing to adopt (node rows live in the store already); the
    * useful work is releasing claims a crashed manager left behind before the node row was written.
    *
    * Only claims whose server's stored report says their node does not run are released here,
    * judged by the store at the release (`FleetServerStore.orphanReportReleases`): a report about
    * another claim of the server (a late `stopped` of the previous one, a `none` recorded before
    * the claim) keeps the claim, until the server has been silent longer than the fleet calls a
    * server dead (the larger of `heartbeatTimeoutSec` and `reassignAfterSec`,
    * [[serverDeadAfterSec]], the threshold at which reconcile moves its pool nodes; never with
    * `reassignAfterSec = -1`), past which any claim with no node row is released whatever its last
    * report. A `running` claim with no node row on a server that is not dead is deliberately left
    * alone, for two reasons:
    *   - ephemeral maintenance and merge nodes are claimed, run and released without ever getting a
    *     node row; releasing them here would kill a job in flight. They are safe only because the
    *     release reads `running`, or a report about their own claim, and nothing else, as theirs (a
    *     join process older than the token digest is judged by its state alone, so a late report of
    *     its previous claim can still release one).
    *   - a `running` crash orphan is a pool's, and the next repair pass of that pool stops it under
    *     the pool's lock (`PoolSupervisor.stopUnrecorded`), whatever slot it was started for. When
    *     a start of the same node id comes first, `start` (through `claimReplacing`) releases the
    *     holder and claims in one transaction: a reachable orphan is re-claimed in place under a
    *     new epoch (its join process restarts the node), otherwise its join process stops its node.
    *
    * The exception is an abandoned claim ([[releaseAbandonedClaims]]), released while running. A
    * claim on a server of another release is that release's to judge: its managers may be running a
    * maintenance or merge node there.
    */
  def discoverExisting(): IO[List[RunningNode]] = IO.blocking {
    releaseOrphans(r =>
      r.nodeState != "running" || livenessOf(r) == ServerLiveness.Dead || abandoned(r)
    )
    Nil
  }

  /** [[discoverExisting]] runs once a leadership term, and an upgrade restarts the managers before
    * the servers.
    */
  override def releaseAbandonedClaims(): IO[Unit] = IO.blocking(releaseOrphans(abandoned))

  private def abandoned(r: FleetServerRow): Boolean =
    r.assignment.exists(_.nodeProtocol.isEmpty) && store.nodeOwner.exists(r.nodeProtocol.contains)

  private def releaseOrphans(candidate: FleetServerRow => Boolean): Unit =
    store.list().foreach { r =>
      FleetClaim.of(r).foreach { claim =>
        // A cheap filter only: the store's judgment at the release is the decision. Claim age
        // comes from the store's clock, never this JVM's: a newly promoted manager whose clock
        // runs ahead would otherwise release a fresh claim another replica is still starting. The
        // store judges it again at the release, with the stored report and whether that report is
        // about this claim, so a claim replaced or reported running since this read is kept.
        val orphan = r.claimAgeSeconds.exists(_ > cfg.startupTimeoutSec.toLong) &&
          runsOurProtocol(r) && candidate(r)
        if orphan && !nodeRowExists(claim.nodeId) &&
          store.releaseOrphanClaim(claim, cfg.startupTimeoutSec.toLong, serverDeadAfterSec)
        then
          logger.warn(
            s"fleet: releasing orphan assignment ${claim.nodeId} on ${r.name} " +
              s"(state=${r.nodeState})"
          )
      }
    }

  def cleanup(): IO[Unit] = IO.unit
