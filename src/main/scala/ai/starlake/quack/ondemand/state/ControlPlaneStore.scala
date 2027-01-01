package ai.starlake.quack.ondemand.state

import ai.starlake.quack.model.{
  Branch,
  BranchMerge,
  BranchStatus,
  MaintenancePolicy,
  MaintenanceRun,
  Pool,
  PoolKey,
  ReapedRun,
  RoleDistribution,
  RunCounters,
  RunningNode,
  SnapshotTag,
  Tenant,
  TenantAcl,
  TenantDb,
  TenantLocation,
  UserS3Credential,
  WorkloadIssuer,
  WorkloadMapping,
  WorkloadMappingView
}
import io.circe.Json

import scala.concurrent.duration.FiniteDuration

/** A pool other releases have nodes of: how many serve, by role, and the ids of all of them, with
  * the pool's stored target and whether it is in use (enabled, its tenant too, not suspended, a
  * target over zero), all read at once.
  */
final case class OtherServing(
    serving: RoleDistribution,
    nodes: Set[String],
    target: RoleDistribution,
    inUse: Boolean
)

object ControlPlaneStore:

  /** A release whose presence row is older than this no longer counts as serving, and counts as
    * gone.
    */
  val PresenceGraceSec = 120

/** Per-entity persistence for the normalized control plane (`qodstate_tenant`,
  * `qodstate_tenant_db`, `qodstate_pool`, `qodstate_node`) plus the RBAC graph (`qodstate_user`,
  * `qodstate_role`, `qodstate_role_permission`, `qodstate_group`, the
  * user_group/user_role/group_role membership edges, and `qodstate_pool_permission`).
  * Implementations are responsible for ordered teardown -- deleting a parent fails when children
  * remain (matches the FK RESTRICT on the Postgres backend for control-plane rows; the RBAC graph
  * uses ON DELETE CASCADE so dropping a tenant takes its roles/groups/permissions with it).
  */
trait ControlPlaneStore:

  /** Insert a tenant, or update an existing one's non-acl columns. The five acl columns are written
    * on INSERT only: an existing row's acl changes ONLY through [[updateTenantAcl]], so a full-row
    * upsert built from a stale read (setTenantAuth, setTenantDisabled, manifest import) can never
    * revert a concurrent acl change.
    *
    * `authClientSecret` is the opposite: it is written in both arms, in the same statement as
    * `auth_config`, and no method writes it on its own. The secret is bound to the `issuerUrl` it
    * was saved with, so the two change together: a stale full row reverts both at once, and no
    * reader ever sees a secret next to an issuer it was not saved for.
    */
  def upsertTenant(t: Tenant): Unit

  /** Column-scoped write of an existing tenant's acl (mode, opaUrl, opaPolicyPath, opaToken,
    * sendStatementText); every other column is untouched. A missing id is a no-op.
    */
  def updateTenantAcl(tenantId: String, acl: TenantAcl): Unit

  /** Column-scoped write of a tenant's maximum token lifetime (None clears it); every other column
    * is untouched, so a concurrent full-row tenant write cannot revert it. A missing id is a no-op.
    * A value under 1 is stored as NULL (cleared), never 0, which would stop every token.
    */
  def updateTenantPatMaxTtl(tenantId: String, sec: Option[Long]): Unit

  /** Column-scoped write of a tenant's MCP OAuth opt-out (`disabled` true: OAuth off). Turned off,
    * every grant of the tenant not revoked yet is revoked as `opt_out`, in the same transaction
    * (the caller's, under [[atomically]]): the ids revoked, for the caller to end their statements
    * and audit them. Turned on, nothing is restored (Q17). A missing id writes nothing.
    */
  def updateTenantMcpOAuthDisabled(tenantId: String, disabled: Boolean): List[String]

  /** Column-scoped write of whether the tenant's statements keep their access record (None: the
    * manager's default). A missing id is a no-op.
    */
  def updateTenantAccessDecisions(tenantId: String, on: Option[Boolean]): Unit
  def listTenants(): List[Tenant]

  /** Every tenant's policy version (tenant id -> version), which Liquibase 0050's triggers bump on
    * every change to the tenant's RBAC rows and ACL settings. Session handles carry it.
    */
  def policyVersions(): Map[String, Long]

  /** Delete the tenant row and its users (`qodstate_user.tenant` = `id`) in one transaction, with
    * everything that cascades from either. Throws, deleting nothing, while tenant-dbs remain.
    */
  def deleteTenant(id: String): Unit

  /** Bootstrap a new tenant atomically: the tenant row plus every [[BuiltinRbac]] row (roles,
    * groups, the role permission, the tenant-wide pool grant) in one transaction, so a partial
    * failure leaves no orphans. Users already stored under the id, which a tenant delete before
    * #265 left behind, are deleted first. Throws on uniqueness violation.
    */
  def createTenantWithBuiltins(tenant: Tenant, builtins: BuiltinRbac.Rows): Unit

  /** Idempotently make `tenantId` carry every [[BuiltinRbac]] row, in one transaction: a
    * NON-built-in role/group already holding a built-in name is renamed `<name>_renamed`, missing
    * built-ins are inserted, a missing `qod_all_tables` permission or `qod_all_pools` pool grant is
    * restored. Safe to run concurrently from several HA replicas. Returns the rows as stored
    * (existing ids preserved), with `changed` set when any row was written.
    */
  def ensureBuiltins(tenantId: String): BuiltinRbac.Rows

  /** Fold a pristine legacy `admin` role (non-built-in, exactly one `* * * ALL` permission, no
    * column or row policy) into the tenant's `qod_all_tables`: its user and group edges move over,
    * then it is deleted. One transaction. Returns true when a role was folded.
    */
  def foldLegacyAdminRole(tenantId: String): Boolean

  def upsertTenantDb(t: TenantDb): Unit
  def listTenantDbs(tenantId: String): List[TenantDb]
  def deleteTenantDb(id: String): Unit

  def upsertPool(p: Pool): Unit

  /** The only writer of a pool's split columns after its INSERT (`upsertPool` leaves them alone on
    * conflict, so a setter writing back a cached row cannot revert a peer's change). True when a
    * row was updated.
    */
  def setPoolSplit(poolId: String, split: ai.starlake.quack.model.SplitSettings): Boolean

  /** The only writer of a pool's statement time limit after its INSERT, as [[setPoolSplit]] is of
    * its split columns. None takes the manager's limit, 0 is none. `bySuperuser`: a superuser set
    * it, so the manager's limit does not cap it ([[ai.starlake.quack.model.Pool]]'s
    * `statementTimeoutBySuperuser`; false whenever `seconds` is None). True when a row was updated.
    */
  def setPoolStatementTimeout(poolId: String, seconds: Option[Int], bySuperuser: Boolean): Boolean

  /** The only writer of a pool's `exports` switch: [[upsertPool]] leaves it alone, and inserts a
    * pool without it. Turning it on turns it off for the database's other pools, in one transaction
    * that takes the database's row first, so of two calls at once, on any replicas, the later one
    * wins and neither fails. True when the pool exists.
    */
  def setPoolExports(poolId: String, enabled: Boolean): Boolean
  def listPools(tenantDbId: String): List[Pool]
  def deletePool(id: String): Unit

  /** Add `statements`/`totalDurationMs` to the 1-minute demand bucket `(poolId, bucketStart)`,
    * creating it if absent. Upsert-add rather than overwrite so concurrent replicas summing
    * counters into the same bucket don't clobber each other.
    */
  def addPoolLoad(
      poolId: String,
      bucketStart: java.time.Instant,
      statements: Long,
      totalDurationMs: Long
  ): Unit

  /** Sum of `(statements, totalDurationMs)` per pool across every bucket `>= from`. Feeds the
    * autoscale sweep's demand signal.
    */
  def poolLoadWindow(from: java.time.Instant): Map[String, (Long, Long)]

  /** Delete every bucket older than `olderThan`. Returns the number of rows removed. */
  def purgePoolLoad(olderThan: java.time.Instant): Int

  /** Advance the pool's last-activity timestamp, never moving it backwards (GREATEST upsert):
    * replicas flush independently and a re-flush of an old value must not shrink the idle window.
    * Feeds the hibernation sweep.
    */
  def upsertPoolActivity(poolId: String, lastStatementAt: java.time.Instant): Unit

  /** Every pool's last-activity timestamp. Rows of deleted pools may linger until purged; the sweep
    * ignores them by joining through the live registry.
    */
  def poolActivity(): Map[String, java.time.Instant]

  /** Delete activity rows older than `olderThan` (a pool silent that long is either suspended
    * already or gone). Returns the number of rows removed.
    */
  def purgePoolActivity(olderThan: java.time.Instant): Int

  // ---------------- Managed prefix (tombstone registry) ------------------
  // Tombstones a data-path prefix carved out of the shared managed object
  // store for a tenant-db. `insertManagedPrefix` runs at tenant-db create
  // time; `markManagedPrefixDeleted` at tenant-db drop time (sets both
  // deletedAt and the retention-window purgeEligibleAt together); the purge
  // sweep polls `dueManagedPrefixes` and stamps `markManagedPrefixPurged`
  // once the underlying objects are gone.

  /** Insert a new tombstone row in the live (not-yet-deleted) state. */
  def insertManagedPrefix(
      id: String,
      tenant: String,
      tenantDbName: String,
      prefix: String,
      createdAt: java.time.Instant
  ): Unit

  /** Stamp `deletedAt` and `purgeEligibleAt` on an existing row. No-op when `id` is unknown. */
  def markManagedPrefixDeleted(
      id: String,
      deletedAt: java.time.Instant,
      purgeEligibleAt: java.time.Instant
  ): Unit

  /** Rows past their retention window and not yet purged, ordered by `purgeEligibleAt` ascending.
    * Feeds the purge sweep.
    */
  def dueManagedPrefixes(now: java.time.Instant): List[ManagedPrefixRow]

  /** Every row whose objects are not purged yet, live or dropped, ordered by id. Feeds the location
    * checker's data-folder deny set (edge.authz.location.LiveLocationRules): a dropped managed
    * database's prefix stays a data folder for its whole retention window.
    */
  def unpurgedManagedPrefixes(): List[ManagedPrefixRow]

  /** Stamp `purgedAt` once the sweep has removed the underlying objects. No-op when `id` is
    * unknown.
    */
  def markManagedPrefixPurged(id: String, purgedAt: java.time.Instant): Unit

  /** Look up a single tombstone row by id. */
  def managedPrefix(id: String): Option[ManagedPrefixRow]

  // ---------------- Tenant authorized locations (Liquibase 0051) ----------------

  /** Insert `l`. False, with nothing written, when its tenant already authorizes that location. */
  def insertTenantLocation(l: TenantLocation): Boolean

  /** Delete location `id` of tenant `tenantId` and return it; None when that tenant has no such
    * location (an id of another tenant included: nothing is deleted).
    */
  def deleteTenantLocation(tenantId: String, id: String): Option[TenantLocation]

  /** `tenantId`'s locations, by location. */
  def listTenantLocations(tenantId: String): List[TenantLocation]

  /** Every tenant's locations, by tenant then location. */
  def listAllTenantLocations(): List[TenantLocation]

  // ---------------- Workload identity (Liquibase 0068) ----------------

  /** Insert `i`. False, with nothing written, when its tenant already holds an issuer of that name
    * (ignoring case) or of that issuer key.
    */
  def insertWorkloadIssuer(i: WorkloadIssuer): Boolean

  /** Set the config and the audience of issuer `id` of tenant `tenantId`; None when that tenant has
    * no such issuer (nothing is written).
    */
  def updateWorkloadIssuer(
      tenantId: String,
      id: String,
      config: Json,
      audience: Option[String],
      updatedAt: Long
  ): Option[WorkloadIssuer]

  /** Delete issuer `id` of tenant `tenantId`, its mappings with it, and return it; None when that
    * tenant has no such issuer.
    */
  def deleteWorkloadIssuer(tenantId: String, id: String): Option[WorkloadIssuer]

  /** `tenantId`'s issuers, by name ignoring case. */
  def listWorkloadIssuers(tenantId: String): List[WorkloadIssuer]

  /** Every tenant's issuers, by tenant then name ignoring case. */
  def listAllWorkloadIssuers(): List[WorkloadIssuer]

  /** Insert `m`. False, with nothing written, when its issuer already maps that subject. */
  def insertWorkloadMapping(m: WorkloadMapping): Boolean

  /** Delete mapping `id` of issuer `issuerId` and return it; None when that issuer has no such
    * mapping.
    */
  def deleteWorkloadMapping(issuerId: String, id: String): Option[WorkloadMapping]

  /** `tenantId`'s mappings with their issuer's and user's names, by issuer name ignoring case, then
    * subject.
    */
  def listWorkloadMappings(tenantId: String): List[WorkloadMappingView]

  /** The mapping of `subject` by issuer `issuerId`, if any. */
  def findWorkloadMapping(issuerId: String, subject: String): Option[WorkloadMapping]

  /** Mapping `id`, if it still exists. */
  def getWorkloadMapping(id: String): Option[WorkloadMapping]

  // ---------------- Users' own S3 credentials (Liquibase 0052) ----------------

  /** Store `c` for its user and scope: a new row with `c`'s id, or, when the user already holds
    * that scope, the existing row with `c`'s keys, its id and `createdAt` kept and its `updatedAt`
    * moved strictly forward (at least 1 ms, so a session handle's digest always changes). Returns
    * the stored row; `c`'s own times are ignored.
    */
  def putUserS3Credential(c: UserS3Credential): UserS3Credential

  /** Delete credential `id` of user `userId` and return it; None when that user has no such
    * credential (an id of another user included: nothing is deleted).
    */
  def deleteUserS3Credential(userId: String, id: String): Option[UserS3Credential]

  /** `userId`'s credentials, by scope. */
  def listUserS3Credentials(userId: String): List[UserS3Credential]

  /** Every user's credentials, by user then scope. */
  def listAllUserS3Credentials(): List[UserS3Credential]

  /** Insert/update a running node under the given pool surrogate id. `RunningNode.poolKey` is a
    * natural key (tenant/pool) carried by the runtime and does not always match a single Postgres
    * row, so the FK to `qodstate_pool.id` is supplied explicitly by the caller.
    */
  def upsertNode(n: RunningNode, poolId: String): Unit

  /** [[upsertNode]] for a node a start returned. A fleet node (`serverName` set) is written only
    * while its server still holds its claim (server, node id, token), judged under that server
    * row's lock in the same transaction as the write: an orphan release holding the lock is waited
    * for, and once it has released the claim nothing is written. False when nothing was written. A
    * node with no `serverName` (the local and Kubernetes runtimes) is written as [[upsertNode]]
    * writes it. Abstract, like [[setNodeMaxConcurrent]], so that no store or wrapper can inherit a
    * write that skips the claim check (Scala 3's `export` does not forward an override of a
    * concrete member).
    */
  def publishNode(n: RunningNode, poolId: String): Boolean

  /** Sets the max concurrency of the node row `nodeId` and nothing else. It never writes a row: a
    * node with no row gets none here (its publication writes the value it was started with). False
    * when no row matched.
    */
  def setNodeMaxConcurrent(nodeId: String, max: Int): Boolean

  /** The node protocol this store's rows are written with and filtered by, on a runtime several
    * managers can share; None owns every row.
    */
  def nodeOwner: Option[Int] = None

  /** The pool's node rows this manager owns: those of its node protocol, a store built without one
    * (the local runtime) owning every row. The owner of a row is the protocol it was written with,
    * else the one the claim of its node names, else the one its server's heartbeat reports. A row
    * with none of them and no server (a Kubernetes row of an earlier release) is owned by every
    * manager. [[snapshot]] lists the same rows. Every method keyed by a node id, and
    * [[deleteNodesForPool]], reaches any release's row.
    */
  def listNodes(poolId: String): List[RunningNode]

  /** Every pool's target and the node rows [[listNodes]] lists, read together, which reconcile
    * reads before it takes any pool's lock. None from a store that cannot answer them in one read:
    * every pool then takes the full repair.
    */
  def reconcileView(): Option[ReconcileView] = None

  /** The pool's node rows of other releases, grouped by their owner (None: a server that reports no
    * node protocol). Empty in a store built without a node protocol.
    */
  def otherReleaseNodes(poolId: String): Map[Option[Int], List[RunningNode]] = Map.empty

  /** Per pool id, the nodes of other releases that still serve, counted by role, and what the pool
    * asks for. A fleet node: its server's heartbeat is younger than `serverDeadAfterSec` (None: of
    * any age, as silence alone never calls a server dead), reports the node running under the
    * protocol the row was written with, and still holds that node's claim. On every runtime, the
    * owner is present: its presence row, when it has one, is younger than
    * [[ControlPlaneStore.PresenceGraceSec]], or one of its managers holds its node lock. An owner
    * with no presence row (an earlier release) is counted. A pool where none serves is listed with
    * zero, so that a report that is wrong for a moment does not hide the other release.
    */
  def otherReleaseServing(serverDeadAfterSec: Option[Long]): Map[String, OtherServing] =
    Map.empty

  /** The node rows of other releases whose node is gone or may be, with their pool and owner. None
    * while the owner's presence row is at most `graceSec` old or one of its managers holds its node
    * lock: that release handles its own nodes. Else a row with no server is a candidate only, and
    * the caller must see that its runtime no longer has the node: silence never proves a pod
    * unused. A fleet row is gone when its server has no heartbeat record, reports another protocol
    * than the row was written with, or has been silent longer than `serverDeadAfterSec` (None:
    * silence alone never tells) and the owner has a presence row: an earlier release writes none,
    * so nothing tells that its managers stopped, and a silent server may still serve theirs. Not
    * gone when another server holds its claim: it was moving there when its manager stopped. That
    * claim protects the row, unless its server reports this manager's protocol and the assignment
    * names none (an earlier release wrote it). A fleet node whose managers are gone but whose
    * server still runs it is not gone, so a rollback finds it running. Empty until this manager's
    * own presence writes have been steady for two minutes.
    */
  def goneReleaseNodes(
      serverDeadAfterSec: Option[Long],
      graceSec: Int = ControlPlaneStore.PresenceGraceSec
  ): List[(PoolKey, Option[Int], RunningNode)] = Nil

  /** Releases the claim of a fleet node and deletes its row, only if [[goneReleaseNodes]] still
    * names it once its server can no longer report: a server back in between keeps both. True when
    * it was removed.
    */
  def removeGoneServerNode(
      nodeId: String,
      serverDeadAfterSec: Option[Long],
      graceSec: Int = ControlPlaneStore.PresenceGraceSec
  ): Boolean = false

  def deleteNode(nodeId: String): Unit

  /** True when a qodstate_node row exists for `nodeId` (any pool). */
  def nodeExists(nodeId: String): Boolean

  /** Delete every node row of `poolId`, including rows no in-memory state knows about (crash
    * orphans, peer-replica writes). Lets deletePool succeed against the FK RESTRICT.
    */
  def deleteNodesForPool(poolId: String): Unit

  /** Operator-initiated quarantine on a single node. Distinct from the probe-managed healthy flag:
    * the probe never writes this, only quarantine/unquarantine do.
    */
  def setNodeQuarantined(nodeId: String, quarantined: Boolean): Unit = ()

  /** Node ids currently operator-quarantined. Seeded into the NodeLoadTracker on restore so
    * quarantine survives manager restarts and reaches HA peers.
    */
  def listQuarantinedNodeIds(): Set[String] = Set.empty

  // ---------------- RBAC: users ------------------------------------------
  // Password upserts still go through [[UserStore]] (bcrypt + ON CONFLICT
  // against the partial unique indexes). The methods here only manipulate
  // the identity row + the FK target for role/group/pool-permission edges.

  /** Upsert a `qodstate_user` row WITHOUT touching the password hash. Use [[UserStore.upsertUser]]
    * to create or rotate a password.
    */
  def upsertUserIdentity(u: RbacUser): Unit

  /** Read the bcrypt password hash for a user identified by `(tenant, username)`. Returns `None`
    * when the user does not exist. Used by [[ai.starlake.quack.ondemand.manifest.ManifestImporter]]
    * to snapshot existing credentials before a per-user replace so that users with no `password:`
    * field in the YAML can be carried forward without rotating the hash.
    */
  def getPasswordHash(tenant: Option[String], username: String): Option[String]

  /** What a console session depends on in the row of `(tenant, username)`, read in one statement;
    * None when there is no such row.
    */
  def accountRow(tenant: Option[String], username: String): Option[AccountRow]

  /** Upsert a user row carrying its bcrypt hash verbatim. Returns the user id (newly generated for
    * inserts, existing for updates). Unlike [[upsertUserIdentity]] this writes the `password_hash`
    * column. The hash is stored as-is -- the caller is responsible for bcrypt-ing the plaintext
    * (see [[ai.starlake.quack.ondemand.manifest.BcryptUtils.toHash]]).
    *
    * `enabled` defaults to `true` so every pre-existing call site (login, RBAC handlers) keeps
    * creating/refreshing an enabled user without change.
    * [[ai.starlake.quack.ondemand.manifest.ManifestImporter]] passes the manifest's `enabled` field
    * through explicitly so a disabled user round-trips.
    *
    * `mustChangePassword` defaults to `false` and mirrors `enabled`: pass `true` to force the user
    * to change their password before they can authenticate again.
    *
    * `email` defaults to `None` (no contact address). Single-level `Option`, not the
    * `Option[Option[String]]` shape used by [[UserStore.upsertUser]]: this path is always fed an
    * explicit value (or `None` to store NULL) rather than needing a "leave unchanged" state, since
    * [[ai.starlake.quack.ondemand.manifest.ManifestImporter]] always carries the manifest's email
    * field through explicitly.
    */
  def upsertUserWithHash(
      tenant: Option[String],
      username: String,
      passwordHash: String,
      kind: String,
      enabled: Boolean = true,
      mustChangePassword: Boolean = false,
      email: Option[String] = None
  ): String

  def getUserById(id: String): Option[RbacUser]
  def findUser(tenant: Option[String], username: String): Option[RbacUser]

  /** `None` lists every user, `Some(t)` returns the principals scoped to tenant `t`. Pass
    * `Some("")` to deliberately match nothing.
    */
  def listUsers(tenant: Option[String]): List[RbacUser]

  /** All `tenant IS NULL` rows -- the superuser set. */
  def listSuperusers(): List[RbacUser]

  /** Login-style lookup: prefer the tenant-scoped row when one exists for `(tenantId, username)`,
    * fall back to the superuser row with `tenant IS NULL AND username = ?` if the tenant-scoped one
    * is absent. Mirrors the [[ai.starlake.quack.edge.auth.DatabaseAuthenticator]] query that the
    * FlightSQL handshake uses to map a Basic credential onto a [[RbacUser]] before the authorize
    * gate runs.
    */
  def findUserForLogin(tenantId: String, username: String): Option[RbacUser]
  def deleteUser(id: String): Unit

  /** Set or clear the SCIM externalId on a user row. Only the /api/scim surface writes this. */
  def setUserExternalId(id: String, externalId: Option[String]): Unit

  /** Column-scoped write of a user's maximum token lifetime (None clears it). A value under 1 is
    * stored as NULL (cleared); a tenant-less row never takes a value (the write leaves it as it is,
    * while a clear applies). A missing id is a no-op.
    */
  def setUserPatMaxTtl(userId: String, sec: Option[Long]): Unit

  /** Adds the token a manifest declares for `userId`, or says why not ([[PatDeclared]]). A token
    * that was revoked is never made live again.
    */
  def declarePat(userId: String, pat: DeclaredPat, ceilingSec: Long): PatDeclared

  /** Every live token with its hash, oldest first; `ceilingSec` is QOD_PAT_MAX_TTL_SEC. */
  def livePatsWithHash(ceilingSec: Long): List[(PatRecord, String)]

  // ---------------- RBAC: roles ------------------------------------------

  def upsertRole(r: RbacRole): Unit
  def listRoles(tenantId: String): List[RbacRole]
  def getRole(id: String): Option[RbacRole]
  def findRole(tenantId: String, name: String): Option[RbacRole]
  def deleteRole(id: String): Unit

  // ---------------- RBAC: role permissions -------------------------------

  /** Insert a permission row, returning the row with its `grantedAt` populated by the database
    * default. Caller is expected to set `id` (use the same `${prefix}-<8 hex>` shape as the other
    * surrogates).
    */
  def insertRolePermission(p: RolePermission): RolePermission
  def listRolePermissions(roleId: String): List[RolePermission]

  /** Look up a single role permission by id. Used by the tenant-scope check to resolve a permission
    * id back to its owning tenant (via the parent role).
    */
  def getRolePermission(id: String): Option[RolePermission]

  /** Bulk fetch -- used by the per-statement validator to expand all effective roles' permissions
    * in one round-trip.
    */
  def listRolePermissionsForRoles(roleIds: Set[String]): List[RolePermission]
  def deleteRolePermission(id: String): Boolean

  // ---------------- RBAC: groups -----------------------------------------

  def upsertGroup(g: RbacGroup): Unit
  def listGroups(tenantId: String): List[RbacGroup]
  def getGroup(id: String): Option[RbacGroup]
  def findGroup(tenantId: String, name: String): Option[RbacGroup]
  def deleteGroup(id: String): Unit

  /** Set or clear the SCIM externalId on a group row. Only the /api/scim surface writes this. */
  def setGroupExternalId(id: String, externalId: Option[String]): Unit

  // ---------------- RBAC: memberships ------------------------------------

  def addUserGroup(userId: String, groupId: String): Unit
  def removeUserGroup(userId: String, groupId: String): Boolean
  def listGroupsForUser(userId: String): List[String]
  def listUsersInGroup(groupId: String): List[String]

  /** Bulk-fetch group ids for a batch of users. Same semantics as [[listDirectRolesByUsers]].
    */
  def listGroupsByUsers(userIds: List[String]): Map[String, Set[String]]

  def addUserRole(userId: String, roleId: String): Unit

  /** Every user->role and user->group edge for a freshly created user, in one transaction. */
  def addUserMemberships(userId: String, roleIds: List[String], groupIds: List[String]): Unit
  def removeUserRole(userId: String, roleId: String): Boolean
  def listDirectRolesForUser(userId: String): List[String]

  // ----- Platform roles (issue #274) -----
  def listPlatformRoles(): List[PlatformRole]
  def getPlatformRole(id: String): Option[PlatformRole]
  def findPlatformRoleByName(name: String): Option[PlatformRole]

  /** A new role with a fresh id. A duplicate name raises (unique constraint). */
  def insertPlatformRole(
      name: String,
      description: Option[String],
      permissions: Set[String]
  ): PlatformRole

  /** Replaces name, description and the whole permission set. None when no such role. */
  def updatePlatformRole(
      id: String,
      name: String,
      description: Option[String],
      permissions: Set[String]
  ): Option[PlatformRole]
  def deletePlatformRole(id: String): Boolean
  def listUserPlatformRoleIds(userId: String): List[String]

  /** Replaces the user's platform roles with exactly `roleIds`, in one transaction. */
  def setUserPlatformRoles(userId: String, roleIds: Set[String]): Unit

  /** The union of the permissions of the user's platform roles. */
  def platformPermissionsOfUser(userId: String): Set[String]

  /** Bulk-fetch direct role ids for a batch of users. Empty input returns `Map.empty`; users with
    * no roles are omitted from the result so callers can `getOrElse(uid, Set.empty)`.
    */
  def listDirectRolesByUsers(userIds: List[String]): Map[String, Set[String]]

  def addGroupRole(groupId: String, roleId: String): Unit
  def removeGroupRole(groupId: String, roleId: String): Boolean
  def listRolesForGroup(groupId: String): List[String]

  // ---------------- RBAC: pool permissions -------------------------------

  /** Insert a pool grant, returning the row with `grantedAt` populated. Caller sets `id`. Exactly
    * one of `userId` / `groupId` must be `Some` -- the table CHECK enforces this.
    */
  def insertPoolPermission(p: PoolPermission): PoolPermission
  def deletePoolPermission(id: String): Boolean

  /** Look up a single pool permission by id. Used by the tenant-scope check to resolve a grant id
    * back to its owning tenant.
    */
  def getPoolPermission(id: String): Option[PoolPermission]

  /** Filter by any subset of tenant / user / group. All-None lists every row. */
  def listPoolPermissions(
      tenantId: Option[String] = None,
      userId: Option[String] = None,
      groupId: Option[String] = None
  ): List[PoolPermission]
  def listPoolPermissionsForUser(userId: String): List[PoolPermission]
  def listPoolPermissionsForGroup(groupId: String): List[PoolPermission]

  /** Bulk-fetch user-scoped pool grants. Map keys are user ids with at least one grant; users with
    * none are omitted.
    */
  def listPoolPermissionsByUsers(userIds: List[String]): Map[String, List[PoolPermission]]

  // ----- Column policies -----
  def insertColumnPolicy(p: RoleColumnPolicy): RoleColumnPolicy
  def updateColumnPolicy(id: String, action: String, transformSql: Option[String]): Boolean
  def deleteColumnPolicy(id: String): Boolean
  def getColumnPolicy(id: String): Option[RoleColumnPolicy]
  def listColumnPolicies(roleId: String): List[RoleColumnPolicy]
  def listAllColumnPolicies(): List[RoleColumnPolicy]

  /** Inserts `p` unless its role already holds a column policy whose scope DuckDB reads as `p`'s
    * (`ai.starlake.quack.ondemand.rbac.PolicyScope`: ASCII letters folded only), answered as `Left`
    * with that policy. The check and the insert run in one transaction holding the role's policy
    * lock, so two writers cannot both insert.
    */
  def insertColumnPolicyIfScopeFree(p: RoleColumnPolicy): Either[RoleColumnPolicy, RoleColumnPolicy]

  /** Writes every field of `p` but its id and role onto the column policy `p.id`; false when none.
    */
  def replaceColumnPolicy(p: RoleColumnPolicy): Boolean

  // ----- Row policies -----
  def insertRowPolicy(p: RoleRowPolicy): RoleRowPolicy

  /** Every row policy of every role of `tenantId`. */
  def listTenantRowPolicies(tenantId: String): List[RoleRowPolicy]

  /** Inserts `p` unless a policy of `tenantId` holds its name on its table (`PolicyScope.of`):
    * Left(that policy). Checked and written atomically.
    */
  def insertRowPolicyIfNameFree(
      p: RoleRowPolicy,
      tenantId: String
  ): Either[RoleRowPolicy, RoleRowPolicy]

  /** Alters row policy `id` under `tenantId`'s lock on row-policy names: reads the row there and
    * writes it back with only the changes given (its name, its role, its USING predicate; never its
    * table or command), so concurrent alters of one policy compose and none reverts a field another
    * changed. Left(that policy) when another policy of `tenantId` holds the resulting name on the
    * row's table (`PolicyScope.of`), Right(None) when no row `id` exists, else Right(Some(the row
    * as read under the lock and as written)). Read, checked and written in one transaction.
    */
  def alterRowPolicyIfNameFree(
      id: String,
      tenantId: String,
      name: Option[String],
      roleId: Option[String],
      predicateSql: Option[String]
  ): Either[RoleRowPolicy, Option[RowPolicyAltered]]

  /** Takes the lock on row-policy names that [[insertRowPolicyIfNameFree]] and
    * [[alterRowPolicyIfNameFree]] take, for each of `tenantIds`, one after another in one fixed
    * order, each held until the calling thread's [[atomically]] transaction ends; outside one a
    * lock would end with its own statement, so it throws. A writer of row-policy names that does
    * not go through those two (the manifest import) takes it first in its transaction, before any
    * write: a write that bumps a tenant's policy version row-locks the tenant, which an interactive
    * writer holding the name lock waits for, so a name lock taken after such a write could deadlock
    * with it.
    */
  def lockRowPolicyNames(tenantIds: Seq[String]): Unit
  def deleteRowPolicy(id: String): Boolean
  def getRowPolicy(id: String): Option[RoleRowPolicy]
  def listRowPolicies(roleId: String): List[RoleRowPolicy]

  /** Load the full topology in one round-trip. Used by the supervisor at boot to seed its in-memory
    * caches. The RBAC graph is included so [[ai.starlake.quack.ondemand.rbac.RbacResolver]] can
    * answer effective_pools / effective_roles without per-request joins.
    */
  def snapshot(): ControlPlaneSnapshot

  /** Runs `f` as one control-plane transaction: every write the calling thread makes through this
    * store inside `f` (and through a [[FederatedSourceStore]] of the same database) commits when
    * `f` returns and rolls back when it throws. Abstract on purpose: a store that cannot honour it
    * must say so in its own implementation rather than inherit a silent no-op.
    */
  def atomically[A](f: => A): A

  /** Whether a bootstrap manifest may still be imported: the store holds no tenant, and no
    * [[bootstrapOnce]] has committed on it. Tenants alone do not tell, as a manifest can hold only
    * users.
    */
  def awaitsBootstrap(): Boolean

  /** Runs `f`, the import of a bootstrap manifest, as one [[atomically]] transaction that also
    * records it, only while the store [[awaitsBootstrap]], and answers None without running it
    * otherwise. No other transaction can create a tenant, or bootstrap, until `f` commits, so the
    * emptiness `f` relies on still holds when its writes land. A store that does not await a
    * bootstrap answers None without taking that lock; waits for the lock and inside `f` are bounded
    * by `lockTimeout`, past which it throws.
    */
  def bootstrapOnce[A](lockTimeout: FiniteDuration)(f: => A): Option[A]

  /** Takes the snapshot-pin lock of (tenant, tenantDb), blocking while another holder has it, until
    * the returned handle is closed. Maintenance's expiry holds it from reading the pinned snapshots
    * through its expire call, and the creation of a protected tag holds it from checking that its
    * snapshot exists through its insert: a snapshot a protected tag names is then never expired.
    * Holds across replicas.
    */
  def lockSnapshotPins(tenant: String, tenantDb: String): AutoCloseable

  // ---- snapshot tags (EPIC P2 / Spec 06) ----

  /** Insert a tag; Left("duplicate") when (tenant, tenantDb, name) already exists. */
  def createSnapshotTag(t: SnapshotTag): Either[String, SnapshotTag]

  /** Delete by scope+name; returns the deleted row so callers can audit its protected flag. */
  def deleteSnapshotTag(tenant: String, tenantDb: String, name: String): Option[SnapshotTag]

  def setSnapshotTagProtected(
      tenant: String,
      tenantDb: String,
      name: String,
      isProtected: Boolean
  ): Option[SnapshotTag]

  def listSnapshotTags(tenant: String, tenantDb: String): List[SnapshotTag]

  def findSnapshotTag(tenant: String, tenantDb: String, name: String): Option[SnapshotTag]

  // ---- branches (Epic 1) ----

  /** Insert a branch; Left("duplicate") when a LIVE branch of the same parent already carries the
    * name (terminal rows keep the name free).
    */
  def createBranch(b: Branch): Either[String, Branch]

  def getBranch(id: String): Option[Branch]

  /** Live or terminal branch by parent tenant-db id and name. With `liveOnly`, terminal rows are
    * ignored (the normal lookup for every user-facing operation).
    */
  def findBranch(parentDbId: String, name: String, liveOnly: Boolean = true): Option[Branch]

  /** Every branch row of a parent, newest first; `statuses` narrows (empty = all). */
  def listBranches(parentDbId: String, statuses: Set[BranchStatus] = Set.empty): List[Branch]

  /** Every branch row of a tenant (all parents), newest first. */
  def listTenantBranches(tenant: String, statuses: Set[BranchStatus] = Set.empty): List[Branch]

  /** Replace the mutable columns (status, expiresAt, purgedAt, updatedAt = now). */
  def updateBranch(b: Branch): Option[Branch]

  def createBranchMerge(m: BranchMerge): BranchMerge

  def getBranchMerge(id: String): Option[BranchMerge]

  /** Merge rows of a branch, newest first. */
  def listBranchMerges(branchId: String): List[BranchMerge]

  /** Replace the mutable columns (status, approver, mainSnapshotAfter, tagName, error, decidedAt,
    * holdWriters, attempts).
    */
  def updateBranchMerge(m: BranchMerge): Option[BranchMerge]

  // ----- Maintenance (EPIC Spec 09) -----

  /** Insert/replace the policy row for the scope tuple carried by `p` (tenant, tenantDb, scopeKind,
    * scopeSchema, scopeTable). At most one row per scope tuple.
    */
  def upsertMaintenancePolicy(p: MaintenancePolicy): MaintenancePolicy

  def deleteMaintenancePolicy(id: String): Boolean

  def findMaintenancePolicy(id: String): Option[MaintenancePolicy]

  def listMaintenancePolicies(tenant: String, tenantDb: String): List[MaintenancePolicy]

  /** Enqueue a new run row in `"queued"` status. */
  def enqueueMaintenanceRun(
      tenant: String,
      tenantDb: String,
      scope: String,
      trigger: String,
      operations: Option[String]
  ): MaintenanceRun

  /** Atomically transition the oldest `"queued"` row queued at least `minAgeSec` seconds ago
    * (database clock) to `"running"` and return it. `None` when no such row exists. `minAgeSec = 0`
    * takes any queued row. Exactly one caller wins the race across concurrent replicas.
    */
  def claimQueuedMaintenanceRun(minAgeSec: Int): Option[MaintenanceRun]

  def findMaintenanceRun(id: Long): Option[MaintenanceRun]

  /** Liveness heartbeat: bump `heartbeatAt` of a `"running"` row. `false` when the row is no longer
    * running (finished by its owner, or reaped).
    */
  def touchMaintenanceRun(id: Long): Boolean

  /** Record the id of the node a `"running"` row is about to start. `false` (nothing written) when
    * the row is no longer running.
    */
  def setMaintenanceRunNode(id: Long, nodeId: String): Boolean

  /** Fail every `"running"` row whose heartbeat is older than `livenessTimeoutSec`
    * ([[MaintenanceRun.ReapedSilent]], `silent = true`), then every remaining `"running"` row
    * started more than `runTimeoutSec` ago ([[MaintenanceRun.ReapedTimeout]]), both on the database
    * clock. Returns the rows as left. A silent row naming a node is also marked as owing a node
    * stop, in the same statement, so the stop survives a failed call and a leader that dies before
    * making it ([[maintenanceRunsAwaitingNodeStop]]).
    */
  def reapMaintenanceRuns(livenessTimeoutSec: Int, runTimeoutSec: Long): List[ReapedRun]

  /** Reaped runs whose node no replica has stopped yet, oldest first. */
  def maintenanceRunsAwaitingNodeStop(): List[MaintenanceRun]

  /** Record that a reaped run's node was stopped, so no later reaper pass stops it again. */
  def clearMaintenanceRunNodeStop(id: Long): Unit

  /** Returns `true` when the row was still `"running"` and got its heartbeat bumped; `false` when a
    * concurrent sweep already failed the row out from under this caller (the run should stop
    * treating itself as live, but callers that only log/ignore the old `Unit` result are
    * unaffected).
    */
  def heartbeatMaintenanceRun(id: Long, counters: RunCounters): Boolean

  /** Returns `true` when the row was still `"running"` and this call transitioned it to its final
    * status; `false` when a concurrent sweep already marked it `"failed"` (stale heartbeat) --
    * callers must not overwrite that outcome (e.g. re-record success audit) in that case.
    */
  def finishMaintenanceRun(
      id: Long,
      status: String,
      counters: RunCounters,
      error: Option[String]
  ): Boolean

  /** Keyset pagination ordered by descending id; `before` excludes ids >= the given cursor. */
  def listMaintenanceRuns(
      tenant: String,
      tenantDb: String,
      limit: Int,
      before: Option[Long]
  ): List[MaintenanceRun]

  def hasActiveMaintenanceRun(tenant: String, tenantDb: String): Boolean

  /** Most recent `queuedAt` among runs not triggered manually -- feeds cadence scheduling. */
  def lastNonManualMaintenanceRunAt(tenant: String, tenantDb: String): Option[java.time.Instant]

  /** Release any pooled connections / heap resources. Default impl is a no-op (in-memory stores
    * hold no I/O resources); [[PostgresControlPlaneStore.close]] drains the Hikari pool. Called
    * from Main's shutdown hook so JVM exit returns connections cleanly to the broker.
    */
  def close(): Unit = ()

  /** HA: JWT revocation rows shared across manager replicas. Defaults are no-ops so in-memory
    * stores and test doubles stay revocation-free.
    */
  def insertRevokedJti(jti: String, expiresAt: java.time.Instant): Unit = ()
  def listRevokedJti(): List[(String, java.time.Instant)]               = Nil
  def purgeExpiredRevokedJti(now: java.time.Instant): Unit              = ()

  /** HA: broadcast a change notification to peer replicas. No-op by default. */
  def notifyListeners(channel: String, payload: String): Unit = ()

  /** Cheap liveness probe for readiness checks. */
  def ping(): Boolean = true

/** [[ControlPlaneStore.reconcileView]]: by pool id, each pool's stored target and its node rows,
  * ordered by node id as [[ControlPlaneStore.listNodes]] orders them. A pool with no node row has
  * no entry in `nodes`.
  */
final case class ReconcileView(
    targets: Map[String, ai.starlake.quack.model.RoleDistribution],
    nodes: Map[String, List[RunningNode]]
)

/** A tombstone row for a managed-object-store prefix carved out for one tenant-db. `deletedAt` /
  * `purgeEligibleAt` are `None` while the tenant-db is live; both get set together when it is
  * dropped, and `purgedAt` is set once the purge sweep has removed the underlying objects.
  */
final case class ManagedPrefixRow(
    id: String,
    tenant: String,
    tenantDbName: String,
    prefix: String,
    createdAt: java.time.Instant,
    deletedAt: Option[java.time.Instant],
    purgeEligibleAt: Option[java.time.Instant],
    purgedAt: Option[java.time.Instant]
)
