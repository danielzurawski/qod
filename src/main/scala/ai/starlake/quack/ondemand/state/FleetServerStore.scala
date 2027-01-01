package ai.starlake.quack.ondemand.state

import ai.starlake.quack.model.PoolKey
import io.circe.Codec
import io.circe.derivation.{Configuration, ConfiguredCodec}
import io.circe.generic.semiauto.deriveCodec
import java.time.Instant

/** What a server's `qod fleet join` process must run. Serialised as JSONB in
  * qodstate_fleet_server.assignment.
  */
final case class FleetAssignment(
    epoch: Long,
    nodeId: String,
    poolKey: PoolKey,
    port: Int,
    token: String,
    kind: String,
    env: Map[String, String],
    // The manager's own pre-attach SQL: the pool's cpu/memory as DuckDB SETs (NodeResourceSql).
    resourceSql: String = "",
    objectStoreSql: String,
    extraSetupSql: String,
    // The tenant-db's and the pool's initSql, each with whether it runs as written (written by a
    // superuser or the manager) or under qod-node's tenant initSql allowlist.
    tenantDbInitSql: String = "",
    tenantDbInitTrusted: Boolean = false,
    tenantPoolInitSql: String = "",
    tenantPoolInitTrusted: Boolean = false,
    // The node protocol of the manager that made the claim; None from an earlier release.
    nodeProtocol: Option[Int] = None
)
object FleetAssignment:
  given Codec[PoolKey] = deriveCodec
  // Defaults for a field a stored assignment lacks: one written before a field existed decodes,
  // and an initSql it carried under an older field name (dbInitSql) is dropped, never trusted.
  private given Configuration  = Configuration.default.withDefaults
  given Codec[FleetAssignment] = ConfiguredCodec.derived

/** One claim of a node on a server. The token is random per claim, so the identity never repeats:
  * not after a release and a new claim of the same node, and not after the server row is deleted
  * and the server joins again, when its assignment epoch restarts.
  */
final case class FleetClaim(server: String, nodeId: String, token: String)

object FleetClaim:
  def of(row: FleetServerRow): Option[FleetClaim] =
    row.assignment.map(a => FleetClaim(row.name, a.nodeId, a.token))

  /** What a join process reports for the claim it runs: the hex SHA-256 of its token. */
  def tokenSha256(token: String): String =
    java.security.MessageDigest
      .getInstance("SHA-256")
      .digest(token.getBytes(java.nio.charset.StandardCharsets.UTF_8))
      .map(b => f"${b & 0xff}%02x")
      .mkString

/** The node block of a heartbeat. */
final case class NodeReport(
    assignmentEpoch: Long,
    nodeId: Option[String],
    state: String, // none | starting | running | failed | stopped
    pid: Option[Long],
    error: Option[String],
    startedAt: Option[Instant],
    // The join process's suggested fix for a failed node; None when healthy or unclassified.
    action: Option[String] = None,
    // The SHA-256 (hex) of the token of the assignment this report is about.
    tokenSha256: Option[String] = None
)

/** One server, joined over its heartbeat row. `silentSeconds` is computed by the store from ITS
  * clock (Postgres `now()`), never by the caller, so every HA replica classifies alike.
  */
final case class FleetServerRow(
    name: String,
    advertiseHost: String,
    nodePort: Int,
    joinedAt: Instant,
    unschedulable: Boolean,
    assignedNodeId: Option[String],
    assignment: Option[FleetAssignment],
    assignmentEpoch: Long,
    claimedAt: Option[Instant],
    // heartbeat side
    lastHeartbeatAt: Instant,
    silentSeconds: Long,
    // Seconds since claimed_at on the store clock (Postgres now()), None when unclaimed. Like
    // silentSeconds, measured by the store so a manager whose JVM clock drifts from the
    // database never misjudges how old a claim is.
    claimAgeSeconds: Option[Long],
    qodVersion: Option[String],
    os: Option[String],
    duckdbVersion: Option[String],
    cpus: Option[Int],
    memoryBytes: Option[Long],
    nodeState: String, // none | starting | running | failed | stopped | stale
    nodeError: Option[String],
    nodePid: Option[Long],
    nodeStartedAt: Option[Instant],
    // Approval (Liquibase 0041): a server takes nodes only once approved. `approvedBy` is `auto`,
    // `upgrade` (joined before approval existed) or the approving admin's username.
    approved: Boolean,
    approvedAt: Option[Instant],
    approvedBy: Option[String],
    // The resolved client address of the latest heartbeat, never the self-reported one.
    sourceAddr: Option[String],
    // The resolved source an approved server is bound to (Liquibase 0042): the heartbeat that
    // auto-approved it, or the latest source when an admin approved it. None while pending, and
    // for an approval whose source was unknown (bound by the next heartbeat with a known source).
    approvedSource: Option[String],
    // The suggested fix for the node's failure (`node_action`, Liquibase 0046), from the report.
    nodeAction: Option[String] = None,
    // The SHA-256 of the token of the assignment the stored node state is about
    // (`node_token_sha256`, Liquibase 0063); None from a join process that does not send it.
    nodeTokenSha256: Option[String] = None,
    // What the server says about itself (Liquibase 0040), matched against a cohort nodeSelector.
    labels: Map[String, String] = Map.empty,
    // The node protocol its latest heartbeat reported (Liquibase 0073); None when it sent none.
    nodeProtocol: Option[Int] = None
)

/** Heartbeat upsert input: everything the join process reports. */
final case class Heartbeat(
    name: String,
    advertiseHost: String,
    nodePort: Int,
    qodVersion: Option[String],
    os: Option[String],
    duckdbVersion: Option[String],
    cpus: Option[Int],
    memoryBytes: Option[Long],
    node: NodeReport,
    // The resolved client address; None when unknown.
    sourceAddr: Option[String],
    // The manager's decision for this heartbeat's source (in QOD_FLEET_AUTO_APPROVE). Approves a
    // server that is not approved yet; ignored for an approved one. Required: a default would
    // silently decide approval for the caller.
    autoApprove: Boolean,
    // The node protocol the join process reports, None when it sends none (an earlier release).
    // Required: a server is claimed only when it reports the manager's own, so a default would
    // decide that for the caller.
    nodeProtocol: Option[Int],
    // None leaves the stored labels alone (an older agent); Some replaces them, Some(empty) clears.
    labels: Option[Map[String, String]] = None
):
  // An auto-approval must bind to the source it was judged from; an unbound approval is exactly
  // the dangerous state the join-approval fix exists to prevent.
  require(
    sourceAddr.isDefined || !autoApprove,
    "a heartbeat can only be auto-approved from a known source address"
  )

sealed trait HeartbeatOutcome
object HeartbeatOutcome:
  case object Joined  extends HeartbeatOutcome // first heartbeat, server row inserted
  case object Updated extends HeartbeatOutcome
  case object AddressChangeRefused
      extends HeartbeatOutcome // known name, other address, not drained or still assigned
  case object SourceChangeRefused
      extends HeartbeatOutcome // approved name, heartbeat from another source than it is bound to
  case object ApprovalUnbound
      extends HeartbeatOutcome // approved name bound to no source, heartbeat from outside the list

/** What an admin [[FleetServerStore.approve]] did. */
enum ApproveResult:
  case Approved        // pending server approved, bound to its latest known source
  case AlreadyApproved // no change: the first approver, time and binding are kept
  case NotFound        // no server by that name
  case SourceUnknown   // pending server whose latest heartbeat has no known source: refused

/** Why a claim found nothing. */
enum ClaimMiss:
  case NoneFree     // no reachable, schedulable, unassigned server
  case NoneUpgraded // some free, none reporting this manager's node protocol
  case NoneFits     // some free, none with memory_bytes >= the requested memory
  case NoneMatch    // some free, none whose labels contain the selector

trait FleetServerStore:

  /** [[ControlPlaneStore.nodeOwner]], for the factories that are handed this view of the store. */
  def nodeOwner: Option[Int] = None

  /** First contact inserts the server row (joined_at from the DB clock). Every call upserts the
    * heartbeat row with last_heartbeat_at = DB now(). A known name reporting a different address is
    * refused unless the server row is `unschedulable` (drained) and holds no assignment: with a
    * shared join token an idle name must not be claimable by another machine, and drain flips the
    * flag before it releases, so a heartbeat in between must not move a server holding a node. A
    * report whose `assignmentEpoch` or node id is not the server row's is stored with node_state =
    * stale, except `none` and `stopped`, which are stored as reported (see
    * `FleetServerStore.effectiveState`).
    *
    * A new server row starts unapproved; `hb.autoApprove` approves it (`approved_by = auto`), on
    * the join or on any later heartbeat while it is still pending. An approved server is never
    * re-judged at its address. An accepted re-address (a drained server reporting a different
    * advertise host or node port) resets approval (approved, approvedAt and approvedBy cleared)
    * before `hb.autoApprove` applies, so the new address is judged on that same heartbeat.
    *
    * An approval is bound to a source (`approvedSource`): the auto-approving heartbeat's, or the
    * latest one on an admin [[approve]]. A heartbeat for an approved row from another source (an
    * unknown one included) is refused (`SourceChangeRefused`, nothing written) unless
    * `hb.autoApprove` (rebind to the new source) or the row is drained and unassigned (approval
    * reset, judged again).
    *
    * An approved row bound to no source (servers approved before Liquibase 0042) binds only to a
    * known source with `hb.autoApprove`. From any other source (an unknown one included) it is
    * refused (`ApprovalUnbound`, nothing written) unless drained and unassigned (approval reset,
    * judged again): whoever heartbeats first with the name must not inherit the approval.
    */
  def recordHeartbeat(hb: Heartbeat): HeartbeatOutcome

  /** Atomically claim one free server: approved, unassigned, schedulable, heartbeat within
    * `reachableWithinSec` of the DB clock, whose latest heartbeat reports
    * [[FleetServerStore.RequiredNodeProtocol]], and (when `requiredMemoryBytes` is set) either no
    * reported capacity or capacity >= the requirement, and whose labels contain every pair of
    * `selector` (exact, case-sensitive key and value; an empty selector matches every server).
    * Among those, the server with the fewest labels outside the selector's keys comes first, then
    * the oldest join: a plain server goes to an unconstrained claim before a labeled one, which is
    * kept for the cohort that asks for its labels. Writes the assignment with a bumped epoch, the
    * server's own node_port and claimed_at = now(); `assignment.epoch` and `assignment.port` in the
    * argument are ignored. Only the server row is locked (FOR UPDATE OF s SKIP LOCKED); heartbeats
    * never block it.
    *
    * A miss is `NoneFree` when nothing is free, else `NoneUpgraded` when no free server reports the
    * node protocol, else `NoneMatch` when none of those carries the selector, else `NoneFits` when
    * none of the matching ones has the memory.
    */
  def claim(
      assignment: FleetAssignment,
      reachableWithinSec: Int,
      requiredMemoryBytes: Option[Long],
      selector: Map[String, String] = Map.empty
  ): Either[ClaimMiss, FleetServerRow]

  /** [[claim]] for a node id a server may still hold, in ONE transaction: release any current
    * holder of `assignment.nodeId` (bump its epoch, clear its assignment and claimed_at), then run
    * the claim. On a miss (`Left`) the whole transaction rolls back, so the old holder keeps its
    * assignment, epoch and claim untouched: a dead server that returns before capacity appears
    * resumes its node. A holder that is itself reachable and schedulable is a legitimate candidate
    * once released, so a reachable stale holder (a crash orphan) is re-claimed in place under a new
    * epoch and token.
    */
  def claimReplacing(
      assignment: FleetAssignment,
      reachableWithinSec: Int,
      requiredMemoryBytes: Option[Long],
      selector: Map[String, String] = Map.empty
  ): Either[ClaimMiss, FleetServerRow]

  /** Rewrite the assignment JSON in place (no epoch change). */
  def setAssignment(name: String, a: FleetAssignment): Unit

  /** Clear the assignment of the server holding `nodeId`, bump the epoch, clear claimed_at. Returns
    * the server name when a row was released.
    */
  def release(nodeId: String): Option[String]

  /** [[release]] of one claim only: nothing when its server no longer holds it (released, or
    * replaced by a newer claim of the same node there or elsewhere). True when it was released.
    */
  def releaseClaim(claim: FleetClaim): Boolean

  /** [[releaseClaim]] of a claim left behind by a start that never finished: only while the stored
    * report says its node does not run, or its server has been silent longer than `deadAfterSec`,
    * or the claim is an earlier release's on an upgraded server
    * (`FleetServerStore.orphanReportReleases`: a report about another claim keeps it), no node row
    * tracks its node and the claim is older than `olderThanSec`, all on the store clock and judged
    * at the write. `deadAfterSec` is the silence past which the fleet calls a server dead (None:
    * never, `reassignAfterSec = -1`); required, as a default would decide liveness for the caller.
    * True when it was released.
    */
  def releaseOrphanClaim(claim: FleetClaim, olderThanSec: Long, deadAfterSec: Option[Long]): Boolean

  /** Mark `server` unschedulable and clear whatever assignment it holds, as [[release]] does, in
    * one step: a claim that lands on the server after an undrain is never released by this drain,
    * and a node that has moved to another server keeps that claim. The released node id, None when
    * the server held none or is unknown.
    */
  def drainServer(server: String): Option[String]

  def get(name: String): Option[FleetServerRow]
  def list(): List[FleetServerRow]
  def byNodeId(nodeId: String): Option[FleetServerRow]
  def setUnschedulable(name: String, value: Boolean): Boolean // false when unknown

  /** Approve a server by name, recording `by` and binding the latest heartbeat's source, read
    * atomically with the write. `SourceUnknown` (nothing written) when that source is unknown: an
    * approval never starts unbound. Idempotent: an approved server keeps its first approver, time
    * and binding (`AlreadyApproved`). `NotFound` when the name is unknown.
    */
  def approve(name: String, by: String): ApproveResult

  def delete(name: String): Boolean // heartbeat row cascades

object FleetServerStore:
  /** The node protocol a server must report to be claimed: this manager's, the protocol of the
    * qod-node its own release ships. A server whose qod fleet join reports another, or none, runs a
    * release that may not know what an assignment carries (an older spawn script ignores a
    * metastore key it does not know), so it gets no new node until it is upgraded.
    */
  val RequiredNodeProtocol: Int = ai.starlake.quack.ondemand.runtime.QodNodeBinary.Protocol

  /** The stale rule both implementations share: a `none` or `stopped` report is stored as is; any
    * other report is stored as `stale` unless both its epoch and its node id match the server
    * row's. The node id matters because epochs restart at 0 after `delete` + re-join, so a server
    * still running a pre-delete node could otherwise match a fresh assignment's epoch.
    *
    * `stopped` is exempt because the join process confirms a stop under the epoch and node id of
    * the node it stopped, while `release` has already bumped the row's epoch and cleared its node
    * id: judged stale, a stop confirmation could never be seen and every manager-driven stop would
    * run out `stopTimeoutSec`. It is safe: nothing waiting on a claim accepts `stopped` (only
    * `running` and `failed` answer a claim), so a late stop confirmation can never satisfy a newer
    * assignment, and the orphan release reads a stored `none` or `stopped` as a claim's own only
    * when it is about that claim ([[orphanReportReleases]]).
    */
  def effectiveState(node: NodeReport, rowEpoch: Long, assignedNodeId: Option[String]): String =
    if node.state == "none" || node.state == "stopped" then node.state
    else if node.assignmentEpoch == rowEpoch && node.nodeId == assignedNodeId then node.state
    else "stale"

  /** The one judgment of [[FleetServerStore.releaseOrphanClaim]] on the stored report, shared by
    * both implementations: true when the report says that `claim`'s node does not run. Because
    * `none` and `stopped` are stored whatever claim they are about (see [[effectiveState]]), a late
    * report about the server's previous claim can overwrite this claim's `running`; a maintenance
    * or merge node has no node row, so reading that report as this claim's would kill a job in
    * flight.
    *
    *   - `none`: the join process has run no node since it started. It is about this claim only
    *     when recorded after the claim (`reportedAfterClaim`: the heartbeat's stamp, the start of
    *     its transaction, strictly after `claimed_at`, both on the store's clock). A heartbeat
    *     whose transaction began before the claim and committed after it says nothing about the
    *     claim. The first heartbeat after the claim still reports `none` (its server learns the
    *     claim from that heartbeat's reply); that window is closed by the claim age the caller also
    *     requires (older than the startup timeout, many heartbeat intervals), since the next
    *     heartbeat names the claim's token.
    *   - a digest (`digest`, the SHA-256 of the reported assignment's token, valid for this very
    *     report): about this claim only when it is the claim token's, and then any state but
    *     `running` releases. A digest of another token keeps the claim.
    *   - no digest (a join process older than the digest, or a heartbeat written by a manager older
    *     than it): judged by the state alone, as before the digest existed: any state but `running`
    *     releases, a late report about the previous claim included.
    *
    * Whatever the report, `silentPastDead` (the server silent longer than the fleet calls a server
    * dead, the larger of `heartbeatTimeoutSec` and `reassignAfterSec`, on the store clock)
    * releases: a server silent since before the claim, or one whose last report is about another
    * claim, would otherwise hold the claim until an operator drains it, and a merge node has no
    * other releaser. Reconcile moves a dead server's pool nodes at that same threshold. A `running`
    * report within it keeps the claim.
    *
    * `abandoned`: the claim names no node protocol while its server reports this manager's, so a
    * manager of an earlier release made it and the server was upgraded since. No start of this
    * release asks for that node id again, so a `running` report releases too. This release tags
    * every claim, its ephemeral nodes' included.
    */
  def orphanReportReleases(
      claim: FleetClaim,
      state: String,
      digest: Option[String],
      reportedAfterClaim: Boolean,
      silentPastDead: Boolean,
      abandoned: Boolean
  ): Boolean =
    if silentPastDead || (abandoned && state == "running") then true
    else if state == "none" then reportedAfterClaim
    else
      digest match
        case Some(d) => d == FleetClaim.tokenSha256(claim.token) && state != "running"
        case None    => state != "running"
