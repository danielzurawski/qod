package ai.starlake.quack.ondemand

import ai.starlake.quack.ondemand.initsql.InitSqlTrust
import java.util.Locale
import ai.starlake.quack.edge.adapter.NodeLoadTracker
import ai.starlake.quack.edge.auth.CredentialNames
import ai.starlake.quack.model.{
  BranchStatus,
  DuckDbCatalogs,
  Names,
  NodePlacement,
  NodeSpec,
  Pool,
  PoolCohort,
  PoolKey,
  Role,
  RoleDistribution,
  RunningNode,
  SplitSettings,
  SqlLiterals,
  Tenant,
  TenantDb,
  TenantDbKind,
  TenantLocation,
  TenantLocationRules,
  UserS3Credential,
  UserS3CredentialRules,
  WorkloadIssuer,
  WorkloadMapping,
  WorkloadMappingView,
  WorkloadRules
}
import ai.starlake.quack.ondemand.rbac.{RbacResolver, UserMemberships}
import ai.starlake.quack.ondemand.fleet.{MissingSlots, PendingDetail}
import ai.starlake.quack.ondemand.runtime.{
  InitSql,
  NoFreeServer,
  NodePaths,
  NodeProcess,
  ObjectStoreSecret,
  QuackBackend
}
import ai.starlake.quack.ondemand.state.{
  BuiltinRbac,
  ControlPlaneStore,
  DbAdmin,
  EmailPolicy,
  NoopDbAdmin,
  OtherServing,
  PoolPermission,
  RbacGroup,
  RbacRole,
  RbacUser,
  ReconcileView,
  RolePermission
}
import ai.starlake.quack.ondemand.storage.{ManagedBucketMask, ManagedPrefix}
import ai.starlake.quack.route.{NodeUnhealthy, PoolSnapshot}
import ai.starlake.quack.spi.ManagerEvent
import ai.starlake.quack.edge.authz.FailureText
import cats.effect.{IO, Outcome, Poll, Ref}
import cats.effect.unsafe.implicits.global
import cats.syntax.all._
import com.typesafe.scalalogging.LazyLogging
import io.circe.Json

import scala.collection.concurrent.TrieMap
import scala.concurrent.duration.DurationInt
import scala.util.Try

/** Patch for [[PoolSupervisor.updateTenantDb]]. Absent fields unchanged; present fields replace.
  * Map fields carry over response-redacted keys (`TenantDb.SecretKeys`) the incoming map omits (see
  * [[PoolSupervisor.mergeSecretKeys]]). An empty string clears a scalar Option field.
  */
final case class TenantDbPatch(
    metastore: Option[Map[String, String]] = None,
    objectStore: Option[Map[String, String]] = None,
    defaultDatabase: Option[String] = None,
    defaultSchema: Option[String] = None,
    initSql: Option[String] = None,
    // The writer is a superuser or the manager: a carried initSql is then trusted
    // (InitSqlTrust.afterWrite), and only such a writer may choose what
    // TenantDb.superuserChoiceError guards.
    writerTrusted: Boolean = false
)

/** Result of [[PoolSupervisor.updateTenantDb]]: updated row, restarted node ids, and per-node
  * restart failures (nodeId, message). Failed restarts are collected, not thrown; reconcile heals.
  */
final case class TenantDbUpdateResult(
    td: TenantDb,
    restartedNodes: List[String],
    failedRestarts: List[(String, String)]
)

/** Owns the in-memory topology and mediates every mutation through
  * [[ai.starlake.quack.ondemand.state.ControlPlaneStore ControlPlaneStore]]:
  *   - `Tenant`: ownership umbrella (id, displayName, disabled).
  *   - `TenantDb`: one DuckLake/Postgres database under a tenant; owns (metastore, dataPath,
  *     objectStore). Pools and metastore live here.
  *   - `Pool`: desired compute config under a tenant-db; inherits the tenant-db's metastore +
  *     objectStore.
  *   - `RunningNode`: runtime instance of a pool's compute.
  */
final class PoolSupervisor(
    backend: QuackBackend,
    tracker: NodeLoadTracker,
    store: ControlPlaneStore,
    defaultMetastore: Map[String, String] = Map.empty,
    dbAdmin: DbAdmin = NoopDbAdmin,
    federationBlobOf: String => IO[Option[String]] = _ => IO.pure(None),
    /** Tenant-db ids that have at least one federated source, fetched once per `restore()` call
      * (see below). `None` means "resolve for every tenant-db" (the pre-#101 default, also the
      * degrade-to path when the supplier throws); `Some(ids)` lets restore() skip resolution
      * entirely for a tenant-db outside the set instead of opening a connection for it.
      */
    federatedTenantDbIds: () => Option[Set[String]] = () => None,
    /** The tenant-db id and alias of every enabled federated source, read when [[startupProblems]]
      * runs, so that a stored alias starting with QoD's reserved prefix, whose ATTACH every node
      * skips, is reported there. A supplier that throws reads as none.
      */
    federatedSourceAliases: () => List[(String, String)] = () => Nil,
    /** Upper bound on a single federationBlobOf call during restore(). A stall past this (e.g. a
      * half-dead federation Postgres) degrades to the existing WARN + fallback path instead of
      * hanging restore()/boot; see the resolvedBlobFor comment below.
      */
    blobResolveTimeout: scala.concurrent.duration.FiniteDuration =
      scala.concurrent.duration.DurationInt(15).seconds,
    /** Fired after a tenant-db row is removed ([[deleteTenantDb]] or cascaded via
      * [[deleteTenant]]). Default no-op; Main evicts the
      * [[ai.starlake.quack.ondemand.catalog.DuckLakeCatalogReader]] cache so the per-tenant-db
      * Hikari pool releases its connections on delete.
      */
    onTenantDbDeleted: (String, String) => Unit = (_, _) => (),
    /** Fired from [[updateTenantDb]] when the stored metastore changes (e.g. credential rotation).
      * Main wires the same evict as [[onTenantDbDeleted]] so a stale catalog reader is replaced.
      */
    onTenantDbChanged: (String, String) => Unit = (_, _) => (),
    /** Fired after a pool is torn down ([[stopPool]] / [[suspendPool]] / [[deletePool]]). Default
      * no-op; Main clears the pool's placement-directory and locality-tracker entries so a resumed
      * or recreated pool starts from a clean placement slate instead of routing on assignments
      * keyed to nodes that no longer exist.
      */
    onPoolTeardown: PoolKey => Unit = _ => (),
    /** Module event emission (SPI). Noop by default; Main wires the ModuleEventBus sink. Emit AFTER
      * the store/state mutation succeeds so modules never observe an uncommitted change.
      */
    events: ai.starlake.quack.spi.ManagerEventSink = ai.starlake.quack.spi.ManagerEventSink.noop,
    /** Cross-replica per-pool lock. Non-HA default
      * ([[ai.starlake.quack.ondemand.ha.PoolLocker.noop]]) is pass-through. Under HA a
      * [[ai.starlake.quack.ondemand.ha.PgPoolLocker]] serializes a pool's mutations against the
      * leader's reconcile so neither observes half-written node rows.
      */
    locks: ai.starlake.quack.ondemand.ha.PoolLocker = ai.starlake.quack.ondemand.ha.PoolLocker.noop,
    publish: ai.starlake.quack.ondemand.ha.StateChangePublisher =
      ai.starlake.quack.ondemand.ha.StateChangePublisher.noop,
    /** Managed object storage (QOD_MANAGED_STORE_*), from Main; `None` when the config block is
      * disabled. Present-and-enabled is the precondition for `createTenantDb(managedStorage =
      * true)`: it supplies the bucket the per-incarnation prefix is carved from, the credentials
      * the tenant-db's objectStore is filled with, and the `retainDays` window [[deleteTenantDb]]
      * stamps on the tombstone row.
      */
    managedStore: Option[ai.starlake.quack.ManagedObjectStoreConfig] = None,
    /** The manager's own object-store access key id, `QOD_S3_ACCESS_KEY_ID`: a row holding it signs
      * with the manager's key, so its folder counts against every non-superuser.
      */
    managerS3KeyId: Option[String] = sys.env.get("QOD_S3_ACCESS_KEY_ID"),
    /** The manager's environment, for the Azure credential-chain settings the nodes receive
      * (`AzureCredentialChain`): [[azureAccountBlock]] reads them.
      */
    azureEnv: String => Option[String] = sys.env.get,
    /** The metastore, whether the row is encrypted, and whether a missing catalog database is
      * created (a row of QoD's own server only).
      */
    duckLakeInitializer: (Map[String, String], Boolean, Boolean) => Unit =
      DuckLakeInitializer.initBlocking,
    /** How long after its spawn a pid-carrying (local) node whose process is alive but whose port
      * is still closed counts as starting rather than dead. The local backend returns at fork time,
      * well before DuckDB finishes INSTALL/LOAD + ATTACH and listens, so without this window a
      * reconcile tick in that gap respawns a node that is merely slow to come up. Past it, a node
      * that never listened (an init that hangs, a port taken by a stray) is respawned as before.
      */
    nodeStartupGrace: scala.concurrent.duration.FiniteDuration = PoolSupervisor.NodeStartupGrace,
    /** The policy-version cache Main shares with NodeKeys, which mints every session handle. None
      * (tests) still keeps a real cache, over this supervisor's own store.
      */
    sharedPolicyVersions: Option[ai.starlake.quack.edge.authz.PolicyVersionCache] = None,
    /** The user S3 credential cache Main shares with NodeKeys (handle digests) and the internal
      * credentials endpoint. None (tests) still keeps a real cache, over this supervisor's store.
      */
    sharedUserS3: Option[ai.starlake.quack.edge.authz.UserS3CredentialCache] = None,
    /** The longest a non-force teardown (scale-down, stop, delete, suspend) waits for a draining
      * node to go idle before it stops the node anyway (`QOD_POOL_DRAIN_TIMEOUT_SEC`). Zero stops
      * at once.
      */
    drainTimeout: scala.concurrent.duration.FiniteDuration = PoolSupervisor.DefaultDrainTimeout
) extends LazyLogging:

  private def slotId(key: PoolKey, index: Int): String =
    PoolSupervisor.nodeId(key, index, store.nodeOwner)

  /** Per pool id with nodes of other releases, those that still serve, by role. */
  def otherReleaseServing(): Map[String, OtherServing] =
    store.otherReleaseServing(backend.serverDeadAfterSec)

  /** Removes the per-pool credentials no node reads, each pool's under its lock. A pool another
    * holder has (a maintenance run, a teardown) is left to the next term: this never waits.
    */
  def collectUnreadCredentials(): IO[Unit] =
    backend
      .unreadCredentialPools()
      .flatMap(_.toList.traverse_ { key =>
        locks
          .tryWithLock(key)(backend.collectUnreadCredentials(key))
          .flatMap {
            case Some(_) => IO.unit
            case None    => IO.delay(logger.info(s"credential-cleanup: $key is busy; skipped"))
          }
          .handleErrorWith(t =>
            IO.delay(logger.warn(s"collecting unread credentials of $key failed: ${t.getMessage}"))
          )
      })
      .handleErrorWith(t =>
        IO.delay(logger.warn(s"listing the pools with unread credentials failed: ${t.getMessage}"))
      )

  /** Each tenant's policy version (Liquibase 0050), refreshed after every local RBAC or ACL
    * mutation and on every [[restore]].
    */
  val policyVersions: ai.starlake.quack.edge.authz.PolicyVersionCache =
    sharedPolicyVersions.getOrElse(
      new ai.starlake.quack.edge.authz.PolicyVersionCache(() => store.policyVersions())
    )

  /** Each user's own S3 credentials (Liquibase 0052), as this replica last read them: what session
    * handles digest (`creds`), what the internal credentials endpoint serves a node, and the scopes
    * the location rules admit a user's `s3://` URLs under. Refreshed with the policy versions.
    */
  val userS3: ai.starlake.quack.edge.authz.UserS3CredentialCache =
    sharedUserS3.getOrElse(
      new ai.starlake.quack.edge.authz.UserS3CredentialCache(() => store.listAllUserS3Credentials())
    )

  // Surrogate-id-indexed caches of the persisted state.
  private val tenants   = TrieMap.empty[String, Tenant]   // id -> Tenant
  private val tenantDbs = TrieMap.empty[String, TenantDb] // id -> TenantDb

  /** Moves on every change of [[tenantDbs]] (restore included): [[dataPaths]] derives the data
    * paths again only after one.
    */
  private val tenantDbsVersion = new java.util.concurrent.atomic.AtomicLong(0L)

  /** Held by every change of a [[tenantDbs]] row, by every write to the DuckLake init plan and
    * retry holds ([[plannedDuckLakeInit]], [[retryingDuckLakeInit]], through the state methods that
    * check it is held) and by [[initDuckLake]] while it checks that the row is still the one it
    * initialized and records the outcome, so no init's outcome lands on a row that changed after
    * the check.
    */
  private val tenantDbRowLock = new Object

  private def putTenantDbRow(td: TenantDb): Unit = tenantDbRowLock.synchronized {
    tenantDbs.put(td.id, td)
    tenantDbsVersion.incrementAndGet()
    ()
  }

  /** Removes a row, and with it any retry hold on it: no init can serve a row that is gone. */
  private def removeTenantDbRow(id: String): Unit = tenantDbRowLock.synchronized {
    tenantDbs.remove(id)
    tenantDbsVersion.incrementAndGet()
    releaseRetry(id)
  }
  private val poolRows = TrieMap.empty[String, Pool] // id -> Pool

  // Tenant-db id -> the id of the pool its query exports run on ([[setPoolExports]]). Apart from
  // [[poolRows]], whose rows the other setters copy and put back: moving the switch is one put here,
  // and no setter of another pool can undo it.
  private val exportsPools = TrieMap.empty[String, String]

  // Runtime cache keyed by the natural PoolKey for fast routing.
  private val pools = TrieMap.empty[PoolKey, PoolState]
  // PoolKey -> pool.id, so per-node mutations know the FK to qodstate_pool.
  private val poolIdByKey = TrieMap.empty[PoolKey, String]
  // Why the last spawn attempt left a slot pending (`none_free` | `none_upgraded` | `none_fits` |
  // `none_match`), fed
  // by NoFreeServer. Replica-local: it explains this replica's last attempt, which under HA is the
  // leader's reconcile or the replica that served the scale call. Read via pendingReason.
  private final case class PendingCause(reason: String, detail: Option[String])

  /** What a respawn of one dead node came to in a reconcile pass. */
  private enum Respawned:
    /** A fresh node replaced it, recorded. */
    case Fresh(node: RunningNode)

    /** No server holds it and none is free: its row is gone, its slot pending. */
    case Pending(cause: PendingCause, doomsAll: Boolean)

    /** Its server is dead and none other is free: it stays on that server, row and all. */
    case Stranded(cause: PendingCause, doomsAll: Boolean)

    /** Its replacement's claim went before its row was written: its row is gone. */
    case Gone

  private val pendingReasons = TrieMap.empty[PoolKey, PendingCause]
  // The last wake of each pool as this replica saw it ([[wokenWithin]]): None while a wake it runs
  // is under way, else when it ended, or when a restore first showed a pool a peer had woken, on
  // the monotonic clock. Replica-local, and empty after a restart.
  private val wakes = TrieMap.empty[PoolKey, Option[Long]]

  /** The cause a pool shows once `next` joins the misses kept so far: `best` when it is strictly
    * more pressing ([[PendingDetail.precedence]]), else `next` (the later miss wins a tie, its
    * listing is fresher).
    */
  private def morePressing(best: Option[PendingCause], next: PendingCause): Option[PendingCause] =
    best match
      case Some(b) if PendingDetail.precedence(b.reason) < PendingDetail.precedence(next.reason) =>
        best
      case _ => Some(next)
  // Dead nodes the last reconcile pass KEPT because no other server was free (owner policy: the
  // dead server keeps its assignment and row so it resumes its node if it returns first). They are
  // not pending slots (the row is there) but still explain `pendingReason`. Replica-local, like
  // pendingReasons; rewritten by every reconcile pass of the pool.
  private val strandedNodes = TrieMap.empty[PoolKey, Set[String]]

  /** Every fleet server's liveness by name (`reachable | unreachable | dead`), for the pool
    * listing's NodeInfo.serverState: one batched store read per request. Main sets it in fleet
    * mode; empty everywhere else. May block and may throw: callers run it under IO.blocking and
    * degrade to empty.
    */
  @volatile var serverLivenessAll: () => Map[String, String] = () => Map.empty

  /** The folders no new database of an untrusted writer may overlap: all the location rules know,
    * whoever each counts against, which `Main` wires (`LiveLocationRules.dataFolders`: data paths,
    * those it still remembers, managed prefixes within retention); Left when they cannot be read.
    */
  /** Why a column mask a role of the tenant writes would make its column unreadable on qod-node
    * (its result has another type than the column's), or None, which `Main` wires to
    * `MaskTypeReport.refusalOf` over the tenant's DuckLake catalogs. None too when it cannot tell
    * (no such table yet, a wildcard, a nested type, a catalog that cannot be read): the boot report
    * catches those later.
    */
  @volatile var maskTypeRefusal: (String, state.RoleColumnPolicy) => Option[String] =
    (_, _) => None

  @volatile var dataFolderDenySet: () => Either[String, List[String]] =
    () =>
      Try(dataPaths() ++ store.unpurgedManagedPrefixes().map(_.prefix)).toEither.left
        .map(_ => "the database data folders could not be read")

  // tenant-db.id -> the PreInitMismatchException message that blocked it (a dataPath or an
  // encryption disagreement between the control-plane row and the catalog's own metadata).
  // Populated by ensureDuckLakeInitialized when a pre-init guard refuses at boot; consulted by
  // reconcile() to skip that tenant-db's pools instead of failing every node spawn with the same
  // DuckDB error. Cleared by updateTenantDb (remediation) and deleteTenantDb. In-memory only: a
  // restart also clears it and re-attempts on the next boot.
  private val dataPathBlocked = TrieMap.empty[String, PoolSupervisor.BlockReason]

  // tenant-db.id -> why its federation blob failed to resolve on the last attempt (restore() or a
  // spawn's fresh resolution). Its nodes then come up without some or all of its federation
  // aliases, which nothing else surfaces: reported by [[startupProblems]]. Cleared by the next
  // successful resolution and by deleteTenantDb; in-memory only.
  private val federationFailed = TrieMap.empty[String, String]

  // tenant-db.id -> the CatalogLockTimeoutException message of its last DuckLake init (the one
  // createTenantDb runs, or [[initDuckLake]]'s for the row's current input): a table lock on the
  // catalog was not granted in time (a long read or an open transaction on a node). Transient, so
  // unlike dataPathBlocked it never skips the tenant-db's pools: reconcileLoop just re-runs the
  // init before each pass until it succeeds. Cleared by that success, by a failure of another kind
  // (whose own delay then governs the retries), by deleteTenantDb and by a restore that no longer
  // holds the row; in-memory only, like dataPathBlocked (the next boot re-runs every init anyway).
  private val duckLakeInitPending = TrieMap.empty[String, String]

  // tenant-db.id -> its last DuckLake init's failure of any other kind (the catalog's Postgres
  // unreachable, an extension the manager's DuckDB cannot install or load: a read-only filesystem,
  // no network). Nodes still start: they attach the catalog as it is and never migrate it, so what
  // is lost is what only this initializer does (the AUTOMATIC_MIGRATION of an older catalog, the
  // dataPath and encryption guards). Reported by [[startupProblems]] and retried before reconcile
  // passes with a growing delay ([[PoolSupervisor.InitFailure]]). Cleared by a successful init and
  // by deleteTenantDb; in-memory only.
  private val duckLakeInitFailed = TrieMap.empty[String, PoolSupervisor.InitFailure]

  // tenant-db.id -> the digest of what this process last initialized its catalog with
  // ([[PoolSupervisor.initDigest]] of [[initInputOf]]), recorded by a successful init. A planned
  // pass ([[planDuckLakeInit]]) skips a row whose input is unchanged, so a new leadership term does
  // not initialize every catalog again; a new row, a changed one and one whose last init failed,
  // timed out or was refused are attempted again. A digest, so no second copy of the row's secrets
  // is kept. Dropped by any init that does not succeed, by deleteTenantDb and by a restore that no
  // longer holds the row; in-memory only.
  private val duckLakeInitializedAs = TrieMap.empty[String, String]

  // The tenant-db ids the current DuckLake init pass still owes an attempt, in pass order
  // ([[planDuckLakeInit]]). reconcile() holds back these databases' pools until their own init has
  // run, and only them; an id leaves once an init was attempted with its row's current input,
  // whatever the outcome. An init whose row changed while it ran puts its id back at the end of
  // the plan ([[initPlanned]]). Both happen under [[tenantDbRowLock]], in the same step as the
  // check of the row and the record of the outcome ([[initDuckLake]]).
  private val plannedDuckLakeInit =
    new java.util.concurrent.atomic.AtomicReference[List[String]](Nil)

  // The tenant-db ids whose DuckLake init retry ([[retryPendingDuckLakeInitAt]]) runs, or ran for
  // an earlier row and so still owes an init of the current one. reconcile() holds back their pools
  // as it does a planned database's. An id leaves, under [[tenantDbRowLock]], once an init of its
  // row's current input has run, whatever the outcome, or once its row is gone or no longer one
  // the init serves; in-memory only.
  private val retryingDuckLakeInit = TrieMap.empty[String, Unit]

  // One lock per tenant-db id, held by each DuckLake init attempt ([[initPlanned]], one
  // [[retryCurrent]] round) from its read of the row to the end of its settle step, so attempts
  // for one database never overlap. An attempt that ends with an init of the row's current input
  // may therefore release the database's hold whoever placed it, since no other attempt for it is
  // running then. A retry round waits for the lock and places its hold again when it starts; a
  // planned attempt never waits: finding the lock taken, it leaves the database to the retry that
  // holds it ([[initPlanned]]). Kept for the life of the process (a lock per id ever attempted).
  private val initAttemptLocks =
    TrieMap.empty[String, java.util.concurrent.locks.ReentrantLock]

  private def initAttemptLock(id: String): java.util.concurrent.locks.ReentrantLock =
    initAttemptLocks.getOrElseUpdate(id, new java.util.concurrent.locks.ReentrantLock())

  /** True while an init attempt for `id` waits for another to end ([[initAttemptLocks]]). */
  private[ondemand] def initAttemptWaitingForTest(id: String): Boolean =
    initAttemptLocks.get(id).exists(_.hasQueuedThreads)

  private def withInitAttempt[A](id: String)(body: => A): A =
    val lock = initAttemptLock(id)
    lock.lock()
    try body
    finally lock.unlock()

  // The state methods of the plan and the retry holds: every write to either goes through one of
  // them, under [[tenantDbRowLock]], so it is ordered with every row change and every settle step.
  private def requireRowLock(what: String): Unit =
    if !Thread.holdsLock(tenantDbRowLock) then
      throw new IllegalStateException(s"$what outside the tenant-db row lock")

  private def replacePlan(ids: List[String]): Unit =
    requireRowLock("a DuckLake init plan replaced")
    plannedDuckLakeInit.set(ids)

  private def dequeuePlanned(id: String): Unit =
    requireRowLock("a DuckLake init plan entry removed")
    plannedDuckLakeInit.updateAndGet(_.filterNot(_ == id))
    ()

  private def requeuePlanned(id: String): Unit =
    requireRowLock("a DuckLake init plan entry moved")
    plannedDuckLakeInit.updateAndGet(ids => ids.filterNot(_ == id) :+ id)
    ()

  private def holdRetry(id: String): Unit =
    requireRowLock("a DuckLake init retry hold placed")
    retryingDuckLakeInit.put(id, ())
    ()

  private def releaseRetry(id: String): Unit =
    requireRowLock("a DuckLake init retry hold released")
    retryingDuckLakeInit.remove(id)
    ()

  // Test-only seam: run by [[initDuckLake]] right after it recorded an outcome, under
  // [[tenantDbRowLock]], before the plan or the retry is settled.
  @volatile private[ondemand] var afterInitRecordForTest: String => Unit = _ => ()

  // Test-only seam: run by [[initPlanned]], when it leaves a database to a running retry, between
  // placing the retry hold and removing the id from the plan, under [[tenantDbRowLock]].
  @volatile private[ondemand] var betweenHoldAndDequeueForTest: String => Unit = _ => ()

  // Test-only seams: run by [[updateTenantDb]] right before and right after it writes the row to
  // the cache (and clears the row's block), outside [[tenantDbRowLock]].
  @volatile private[ondemand] var beforeUpdateRowWriteForTest: String => Unit = _ => ()
  @volatile private[ondemand] var afterUpdateRowWriteForTest: String => Unit  = _ => ()

  /** Runs `body` holding [[tenantDbRowLock]], as a row change does (tests only). */
  private[ondemand] def withTenantDbRowLockForTest[A](body: => A): A =
    tenantDbRowLock.synchronized(body)

  /** Module-contributed veto hooks (quota policy). Set once by Main after moduleStart; empty in
    * zero-module boots and in every existing test, so default behavior is unchanged.
    */
  private val mutationGates: cats.effect.Ref[IO, List[ai.starlake.quack.spi.MutationGate]] =
    cats.effect.Ref.unsafe(Nil)

  def setMutationGates(gates: List[ai.starlake.quack.spi.MutationGate]): IO[Unit] =
    mutationGates.set(gates)

  /** First Left wins. A throwing gate refuses (fail closed): a broken quota store must not grant
    * unlimited provisioning. gateBypass short-circuits (superuser callers).
    */
  private def gateCheck(
      m: ai.starlake.quack.spi.StructureMutation,
      bypass: Boolean
  ): IO[Either[String, Unit]] =
    if bypass then IO.pure(Right(()))
    else
      mutationGates.get.flatMap { gates =>
        if gates.isEmpty then IO.pure(Right(()))
        else
          gates.foldLeft(IO.pure(Right(()): Either[String, Unit])) { (acc, g) =>
            acc.flatMap {
              case l @ Left(_) => IO.pure(l)
              case Right(())   =>
                g.check(m).attempt.map {
                  case Left(t)  => Left(s"gate error: ${t.getMessage}")
                  case Right(r) => r
                }
            }
          }
      }

  /** In-memory mirror of the snapshot's RBAC slice. REST handlers and the FlightSQL handshake read
    * effective sets from here without re-joining on every call. Rebuilt at `restore()`, updated
    * incrementally after each RBAC mutation.
    */
  val rbacResolver: RbacResolver = new RbacResolver()

  /** Short-TTL cache for `effectiveSetForUser`: every handshake costs 3 store reads + resolver
    * joins, and the same (userId, JWT claims) tuple repeats under load. Invalidated wholesale on
    * every RBAC mutation and on `restore()`. The key carries the JWT claim sets themselves (not
    * their hash codes, which collide) so a claim flip is reflected immediately even within the TTL.
    */
  private final case class EffectiveCacheKey(
      userId: String,
      jwtRoles: Set[String],
      jwtGroups: Set[String]
  )
  private val EffectiveCacheTtl: scala.concurrent.duration.FiniteDuration =
    scala.concurrent.duration.DurationInt(60).seconds

  /** A cached set and the policy generation (`policyVersions.generation`) read before it was
    * computed.
    */
  private final case class CachedEffective(
      generation: Long,
      set: ai.starlake.quack.ondemand.rbac.EffectiveSet
  )

  /** Caffeine-backed: `expireAfterWrite` handles the TTL, `maximumSize` bounds memory so
    * accumulated (userId, jwtRolesHash, jwtGroupsHash) keys can't leak.
    */
  private val effectiveCache: com.github.benmanes.caffeine.cache.Cache[
    EffectiveCacheKey,
    CachedEffective
  ] =
    com.github.benmanes.caffeine.cache.Caffeine
      .newBuilder()
      .expireAfterWrite(java.time.Duration.ofSeconds(EffectiveCacheTtl.toSeconds))
      .maximumSize(PoolSupervisor.EffectiveCacheMaxEntries)
      .recordStats()
      .build[EffectiveCacheKey, CachedEffective]()

  /** The effective-set cache's size, hits, misses, evictions and capacity under
    * `cache=qod_effective_sets`. A hit counts a lookup that found an entry, also one computed under
    * an older policy generation and so not served.
    */
  def bindEffectiveSetCacheMetrics(registry: io.micrometer.core.instrument.MeterRegistry): Unit =
    ai.starlake.quack.observability.metrics.CacheMetrics.bind(
      registry,
      PoolSupervisor.EffectiveCacheMetricName,
      effectiveCache,
      PoolSupervisor.EffectiveCacheMaxEntries
    )

  @volatile private var declared: List[ai.starlake.quack.ondemand.rbac.DeclaredPermission] = Nil

  /** Set once at boot from the loaded modules' declarations (Main, after ModuleSurfaces). */
  def setDeclaredPermissions(ps: List[ai.starlake.quack.ondemand.rbac.DeclaredPermission]): Unit =
    declared = ps

  def declaredPermissions: List[ai.starlake.quack.ondemand.rbac.DeclaredPermission] = declared

  /** A cached staff lookup and the policy generation read before it was loaded. */
  private final case class CachedStaff(
      generation: Long,
      principal: Option[ai.starlake.quack.ondemand.rbac.StaffPrincipal]
  )

  /** Tenant-less staff rows by user name, with their permissions (issue #274). Cleared with the
    * effective-set cache, so every RBAC or user mutation, a peer's qod_rbac and the snapshot
    * refresh drop it. A row that is missing, disabled or not staff is cached as None. An entry is
    * served only under the generation it was loaded in, as for `effectiveCache`: `invalidateAll()`
    * does not stop a load already in flight, which would otherwise store what it read before a
    * change after that change's invalidation.
    */
  private val staffCache: com.github.benmanes.caffeine.cache.Cache[String, CachedStaff] =
    com.github.benmanes.caffeine.cache.Caffeine
      .newBuilder()
      .expireAfterWrite(java.time.Duration.ofSeconds(EffectiveCacheTtl.toSeconds))
      .maximumSize(PoolSupervisor.EffectiveCacheMaxEntries)
      .build[String, CachedStaff]()

  /** The enabled tenant-less `staff` row named `username` and its permissions, else None. */
  def staffPrincipal(username: String): Option[ai.starlake.quack.ondemand.rbac.StaffPrincipal] =
    val generation = policyVersions.generation
    val cached     = staffCache.getIfPresent(username)
    if cached != null && cached.generation == generation then cached.principal
    else
      val loaded = store
        .findUser(None, username)
        .filter(u =>
          u.tenant.isEmpty && u.enabled &&
            u.kind.equalsIgnoreCase(ai.starlake.quack.ondemand.state.UserKind.Staff)
        )
        .map(u =>
          ai.starlake.quack.ondemand.rbac.StaffPrincipal(u, store.platformPermissionsOfUser(u.id))
        )
      staffCache.put(username, CachedStaff(generation, loaded))
      loaded

  /** A tenant's cached policies and the policy generation read before they were loaded. */
  private final case class CachedTenantPolicies(
      generation: Long,
      policies: ai.starlake.quack.edge.authz.TenantPolicies
  )

  /** Every column and row policy of a tenant's roles, by tenant id: what the node decider keeps a
    * rename from detaching (AuthzDecider, audit "Schema renames"). Cleared with the effective-set
    * cache, so every RBAC mutation (a policy write included), a peer's qod_rbac and the snapshot
    * refresh drop it, and served only under the generation it was loaded in, as `effectiveCache`.
    */
  private val tenantPolicyCache
      : com.github.benmanes.caffeine.cache.Cache[String, CachedTenantPolicies] =
    com.github.benmanes.caffeine.cache.Caffeine
      .newBuilder()
      .expireAfterWrite(java.time.Duration.ofSeconds(EffectiveCacheTtl.toSeconds))
      .maximumSize(PoolSupervisor.EffectiveCacheMaxEntries)
      .build[String, CachedTenantPolicies]()

  /** The column and row policies of every role of `tenantId` (none for an unknown tenant). Reads
    * the control plane on a miss; a store failure is thrown.
    */
  def tenantPolicies(tenantId: String): ai.starlake.quack.edge.authz.TenantPolicies =
    val generation = policyVersions.generation
    val cached     = tenantPolicyCache.getIfPresent(tenantId)
    if cached != null && cached.generation == generation then cached.policies
    else
      val roles  = store.listRoles(tenantId)
      val loaded = ai.starlake.quack.edge.authz.TenantPolicies(
        roles.flatMap(r => store.listColumnPolicies(r.id)),
        roles.flatMap(r => store.listRowPolicies(r.id))
      )
      tenantPolicyCache.put(tenantId, CachedTenantPolicies(generation, loaded))
      loaded

  /** Drop every cached `EffectiveSet` and reload the tenants' policy versions and the users' S3
    * credentials, without broadcasting. Used by [[restore]] and by peer notification handlers:
    * broadcasting from those paths would echo forever across replicas. Every RBAC mutator (the
    * credential writes included) reaches it through [[invalidateEffectiveCache]], so handles minted
    * after a change carry the new version and the new credential digest.
    */
  private def invalidateEffectiveCacheLocal(): Unit =
    invalidateEffectiveCacheLocal(policyVersions.readAfterMutation(), userS3.read())

  /** [[invalidateEffectiveCacheLocal]] publishing versions and credentials read earlier: restore()
    * reads them before its snapshot, so neither vouches for state older than itself.
    */
  private def invalidateEffectiveCacheLocal(
      versions: Option[Map[String, Long]],
      credentials: ai.starlake.quack.edge.authz.UserS3CredentialCache.Loaded
  ): Unit =
    // The policy generation moves first, before the cache is dropped and the versions published.
    // A set is served from the cache only under the generation it was computed in: one computed
    // from grants read before an RBAC mutation, and written after that mutation's invalidation, is
    // never served (a session resolving again under the mutation's new version would keep it until
    // the next change). Open sessions follow the generation too (SessionGrants), so a mutation
    // whose version read failed still reaches this replica's own sessions.
    policyVersions.advance()
    effectiveCache.invalidateAll()
    staffCache.invalidateAll()
    tenantPolicyCache.invalidateAll()
    policyVersions.publish(versions)
    userS3.publish(credentials)

  /** Drop every cached `EffectiveSet` and notify peers, so a freshly-granted role or pool
    * permission takes effect on the next handshake, not after a TTL window.
    */
  private def invalidateEffectiveCache(): Unit =
    invalidateEffectiveCacheLocal()
    publish.rbacChanged()

  /** A tenant-db came, went, or changed its metastore or data path: the database data folders, a
    * deny set every tenant's verdicts depend on, moved, and Liquibase 0054 bumped every tenant's
    * policy version (CONTRACT Addendum 4 item 23). Reloaded here, so this replica's next handles
    * carry the new versions and no node verdict taken before outlives the change. Local only: every
    * caller then publishes `topologyChanged`, whose handler on a peer is [[restore]], which reloads
    * the versions too. A tenant-db write is no RBAC mutation, so nothing goes out on `qod_rbac`.
    */
  private def dataFoldersChanged(): Unit = invalidateEffectiveCacheLocal()

  // ---------- Tenant authorized locations (in-engine authorization) ----------

  /** tenant id -> its authorized locations (Liquibase 0051), by location. Rebuilt by [[restore]]
    * (peer NOTIFYs included), updated in place by this replica's own add and remove.
    */
  private val locationCache = TrieMap.empty[String, List[TenantLocation]]

  /** The locations `tenantId` authorized, as this replica last read them: what local file access is
    * checked against.
    */
  def tenantLocations(tenantId: String): List[TenantLocation] =
    locationCache.getOrElse(tenantId, Nil)

  /** Every running node of `tenantId`'s pools (branch pools included): where a location change is
    * pushed.
    */
  def liveNodesOfTenant(tenantId: String): List[RunningNode] =
    pools.values.filter(_.key.tenant == tenantId).flatMap(_.nodes).toList

  /** Tenant `tenant`'s stored locations, read from the store so another replica's fresh change is
    * listed too.
    */
  def listTenantLocations(tenant: String): Either[SupervisorError, List[TenantLocation]] =
    getTenant(tenant) match
      case None    => Left(SupervisorError.NotFound(s"tenant not found: $tenant"))
      case Some(t) => Right(store.listTenantLocations(t.id))

  /** Authorize `location` for tenant `tenant` ([[TenantLocationRules]]; a refusal is an
    * `InvalidArgument` whose message is `<code>: <text>`, a location already authorized
    * `AlreadyExists`). The caller pushes the change to the tenant's running nodes.
    */
  def addTenantLocation(
      tenant: String,
      location: String,
      filesRoot: Option[String],
      createdBy: Option[String]
  ): IO[Either[SupervisorError, TenantLocation]] = IO.blocking {
    withCacheRecovery("addTenantLocation") {
      getTenant(tenant) match
        case None    => Left(SupervisorError.NotFound(s"tenant not found: $tenant"))
        case Some(t) =>
          TenantLocationRules.validate(t.id, location, filesRoot) match
            case Left((code, msg)) => Left(SupervisorError.InvalidArgument(s"$code: $msg"))
            case Right(accepted)   =>
              val row = TenantLocation(
                id = TenantLocationRules.newId(store.listTenantLocations(t.id).map(_.id)),
                tenantId = t.id,
                kind = accepted.kind,
                location = accepted.location,
                createdAt = System.currentTimeMillis(),
                createdBy = createdBy
              )
              if store.insertTenantLocation(row) then
                locationCache.put(t.id, store.listTenantLocations(t.id))
                // The insert bumped the tenant's policy version (Liquibase 0051); the rbac NOTIFY
                // has peers restore(), which reloads the locations.
                invalidateEffectiveCache()
                Right(row)
              else
                Left(
                  SupervisorError.AlreadyExists(
                    s"tenant '${t.id}' already authorizes ${accepted.location}"
                  )
                )
    }
  }

  /** Remove location `id` of tenant `tenant` and return it. An id of another tenant is `NotFound`:
    * nothing is removed. The caller pushes the change to the tenant's running nodes.
    */
  def removeTenantLocation(
      tenant: String,
      id: String
  ): IO[Either[SupervisorError, TenantLocation]] = IO.blocking {
    withCacheRecovery("removeTenantLocation") {
      getTenant(tenant) match
        case None    => Left(SupervisorError.NotFound(s"tenant not found: $tenant"))
        case Some(t) =>
          store.deleteTenantLocation(t.id, id) match
            case None =>
              Left(SupervisorError.NotFound(s"tenant '${t.id}' has no location $id"))
            case Some(row) =>
              locationCache.put(t.id, store.listTenantLocations(t.id))
              invalidateEffectiveCache()
              Right(row)
    }
  }

  // ---------- Workload identity (Liquibase 0068) ----------

  /** tenant id -> its workload issuers, by name ignoring case. Rebuilt by [[restore]] (peer NOTIFYs
    * included), updated in place by this replica's own writes. The sign-in reads it before any
    * network call; mappings are read from the store once a proof verified, so a mapping is never
    * stale.
    */
  private val workloadIssuerCache = TrieMap.empty[String, List[WorkloadIssuer]]

  /** `tenantId`'s issuers, as this replica last read them. */
  def workloadIssuers(tenantId: String): List[WorkloadIssuer] =
    workloadIssuerCache.getOrElse(tenantId, Nil)

  /** The mapping of `subject` by issuer `issuerId`, read from the store. */
  def findWorkloadMapping(issuerId: String, subject: String): Option[WorkloadMapping] =
    store.findWorkloadMapping(issuerId, subject)

  /** Whether mapping `mappingId` still exists and still signs in as user `userId`. */
  def workloadMappingLive(mappingId: String, userId: String): Boolean =
    store.getWorkloadMapping(mappingId).exists(_.userId == userId)

  /** Tenant `tenant`'s stored issuers, read from the store so a peer's fresh change is listed. */
  def listWorkloadIssuers(tenant: String): Either[SupervisorError, List[WorkloadIssuer]] =
    getTenant(tenant) match
      case None    => Left(SupervisorError.NotFound(s"tenant not found: $tenant"))
      case Some(t) => Right(store.listWorkloadIssuers(t.id))

  private val WorkloadAudienceRequired =
    "audience_required: the deployment sets no workload audience (QOD_WORKLOAD_AUDIENCE), " +
      "so this issuer needs one"

  /** Whether an issuer has an effective audience: its own, else the deployment's. A blank
    * deployment audience (the setting's empty default) is none.
    */
  private def workloadAudienceSet(own: Option[String], deploymentAudience: Option[String]) =
    own.isDefined || deploymentAudience.exists(_.trim.nonEmpty)

  /** Issuer `name` of tenant `tenantId`, ignoring case, read from the store: an issuer of another
    * tenant is never found, so no mapping write reaches another tenant's issuer.
    */
  private def issuerNamed(tenantId: String, name: String): Option[WorkloadIssuer] =
    store.listWorkloadIssuers(tenantId).find(_.name.equalsIgnoreCase(name.trim))

  private def issuerNotFound(tenantId: String, name: String) =
    SupervisorError.NotFound(
      s"issuer_not_found: tenant '$tenantId' has no issuer named ${name.trim}"
    )

  /** A write of this replica: the cache, then every replica's effective sets (the store's trigger
    * moved the tenant's policy version; the rbac NOTIFY has peers restore(), which reloads the
    * issuers). The read and the put are one step, so the put that lands last holds the latest read:
    * two writes to one tenant on this replica each hold only a permit of the versions lock, and an
    * older read put last would keep a narrowed issuer's old regions or audience until the next
    * restore (restore() holds every permit and needs no more).
    */
  private def workloadWritten(tenantId: String): Unit =
    workloadIssuerCache.synchronized {
      workloadIssuerCache.put(tenantId, store.listWorkloadIssuers(tenantId)): Unit
    }
    invalidateEffectiveCache()

  /** Register an issuer for tenant `tenant`. An issuer with no audience of its own needs the
    * deployment's (`deploymentAudience`, `QOD_WORKLOAD_AUDIENCE`).
    */
  def createWorkloadIssuer(
      tenant: String,
      name: String,
      kind: String,
      config: Json,
      audience: Option[String],
      deploymentAudience: Option[String]
  ): IO[Either[SupervisorError, WorkloadIssuer]] = IO.blocking {
    withCacheRecovery("createWorkloadIssuer") {
      getTenant(tenant) match
        case None    => Left(SupervisorError.NotFound(s"tenant not found: $tenant"))
        case Some(t) =>
          val checked = for
            n      <- WorkloadRules.name(name)
            k      <- WorkloadRules.kind(kind)
            stored <- WorkloadRules.config(k, config)
            aud    <- WorkloadRules.audience(audience)
            _      <- Either.cond(
              workloadAudienceSet(aud, deploymentAudience),
              (),
              WorkloadAudienceRequired
            )
          yield (n, k, stored._1, stored._2, aud)
          checked match
            case Left(e)                      => Left(SupervisorError.InvalidArgument(e))
            case Right((n, k, cfg, key, aud)) =>
              val existing = store.listWorkloadIssuers(t.id)
              if existing.exists(_.name.equalsIgnoreCase(n)) then
                Left(
                  SupervisorError.AlreadyExists(
                    s"issuer_exists: tenant '${t.id}' already has an issuer named $n"
                  )
                )
              else
                existing.find(_.issuerKey == key) match
                  case Some(other) =>
                    Left(
                      SupervisorError.Conflict(
                        s"issuer_key_taken: issuer '${other.name}' of this tenant already covers $key; " +
                          "change its config instead"
                      )
                    )
                  case None =>
                    val now = System.currentTimeMillis()
                    val row =
                      WorkloadIssuer(WorkloadRules.newId(), t.id, n, k, cfg, key, aud, now, now)
                    if store.insertWorkloadIssuer(row) then
                      workloadWritten(t.id)
                      Right(row)
                    else
                      Left(
                        SupervisorError.AlreadyExists(
                          s"issuer_exists: tenant '${t.id}' gained an issuer of that name or key meanwhile"
                        )
                      )
    }
  }

  /** Change issuer `name`'s config (None keeps it) or audience (None keeps it, a blank value clears
    * it). The config stays in the issuer's identity space (its key).
    */
  def updateWorkloadIssuer(
      tenant: String,
      name: String,
      config: Option[Json],
      audience: Option[String],
      deploymentAudience: Option[String]
  ): IO[Either[SupervisorError, WorkloadIssuer]] = IO.blocking {
    withCacheRecovery("updateWorkloadIssuer") {
      getTenant(tenant) match
        case None    => Left(SupervisorError.NotFound(s"tenant not found: $tenant"))
        case Some(t) =>
          issuerNamed(t.id, name) match
            case None    => Left(issuerNotFound(t.id, name))
            case Some(i) =>
              val checked = for
                stored <- config.fold[Either[String, (Json, String)]](
                  Right((i.config, i.issuerKey))
                )(WorkloadRules.config(i.kind, _))
                _ <- Either.cond(
                  stored._2 == i.issuerKey,
                  (),
                  s"issuer_key_fixed: the config would move the issuer from ${i.issuerKey} to " +
                    s"${stored._2}; register another issuer for it"
                )
                aud <- audience.fold[Either[String, Option[String]]](Right(i.audience))(a =>
                  WorkloadRules.audience(Some(a))
                )
                _ <- Either.cond(
                  workloadAudienceSet(aud, deploymentAudience),
                  (),
                  WorkloadAudienceRequired
                )
              yield (stored._1, aud)
              checked match
                case Left(e)           => Left(SupervisorError.InvalidArgument(e))
                case Right((cfg, aud)) =>
                  store.updateWorkloadIssuer(t.id, i.id, cfg, aud, System.currentTimeMillis()) match
                    case None      => Left(issuerNotFound(t.id, name))
                    case Some(row) =>
                      workloadWritten(t.id)
                      Right(row)
    }
  }

  /** Delete issuer `name` of tenant `tenant`, its mappings with it; their open sessions are refused
    * at their next statement.
    */
  def deleteWorkloadIssuer(
      tenant: String,
      name: String
  ): IO[Either[SupervisorError, WorkloadIssuer]] = IO.blocking {
    withCacheRecovery("deleteWorkloadIssuer") {
      getTenant(tenant) match
        case None    => Left(SupervisorError.NotFound(s"tenant not found: $tenant"))
        case Some(t) =>
          issuerNamed(t.id, name).flatMap(i => store.deleteWorkloadIssuer(t.id, i.id)) match
            case None      => Left(issuerNotFound(t.id, name))
            case Some(row) =>
              workloadWritten(t.id)
              Right(row)
    }
  }

  /** Tenant `tenant`'s mappings with their issuer's and user's names, read from the store. */
  def listWorkloadMappings(tenant: String): Either[SupervisorError, List[WorkloadMappingView]] =
    getTenant(tenant) match
      case None    => Left(SupervisorError.NotFound(s"tenant not found: $tenant"))
      case Some(t) => Right(store.listWorkloadMappings(t.id))

  /** Map `subject` of issuer `issuer` to user `username` of the same tenant. A user of another
    * tenant and a tenant-less user (a superuser, staff) are not found: the store keys mappings by
    * issuer and does not tie a mapping's user to its issuer's tenant, so this is the check.
    */
  def createWorkloadMapping(
      tenant: String,
      issuer: String,
      subject: String,
      username: String
  ): IO[Either[SupervisorError, WorkloadMappingView]] = IO.blocking {
    withCacheRecovery("createWorkloadMapping") {
      getTenant(tenant) match
        case None    => Left(SupervisorError.NotFound(s"tenant not found: $tenant"))
        case Some(t) =>
          issuerNamed(t.id, issuer) match
            case None    => Left(issuerNotFound(t.id, issuer))
            case Some(i) =>
              WorkloadRules.subject(i.kind, i.issuerKey, subject) match
                case Left(e)  => Left(SupervisorError.InvalidArgument(e))
                case Right(s) =>
                  store.findUser(Some(t.id), username.trim).filter(_.tenant.contains(t.id)) match
                    case None =>
                      Left(
                        SupervisorError.NotFound(
                          s"user_not_found: tenant '${t.id}' has no user named ${username.trim}"
                        )
                      )
                    case Some(u) =>
                      val row =
                        WorkloadMapping(
                          WorkloadRules.newId(),
                          i.id,
                          u.id,
                          s,
                          System.currentTimeMillis()
                        )
                      if store.insertWorkloadMapping(row) then
                        invalidateEffectiveCache()
                        Right(WorkloadMappingView(row, i.name, u.username))
                      else
                        Left(
                          SupervisorError.AlreadyExists(
                            s"mapping_exists: issuer '${i.name}' already maps $s"
                          )
                        )
    }
  }

  /** Remove the mapping of `subject` by issuer `issuer`; its open sessions are refused at their
    * next statement.
    */
  def deleteWorkloadMapping(
      tenant: String,
      issuer: String,
      subject: String
  ): IO[Either[SupervisorError, WorkloadMappingView]] = IO.blocking {
    withCacheRecovery("deleteWorkloadMapping") {
      getTenant(tenant) match
        case None    => Left(SupervisorError.NotFound(s"tenant not found: $tenant"))
        case Some(t) =>
          issuerNamed(t.id, issuer) match
            case None    => Left(issuerNotFound(t.id, issuer))
            case Some(i) =>
              WorkloadRules.subject(i.kind, i.issuerKey, subject) match
                case Left(e)  => Left(SupervisorError.InvalidArgument(e))
                case Right(s) =>
                  store
                    .findWorkloadMapping(i.id, s)
                    .flatMap(m => store.deleteWorkloadMapping(i.id, m.id)) match
                    case None =>
                      Left(
                        SupervisorError.NotFound(
                          s"mapping_not_found: issuer '${i.name}' does not map $s"
                        )
                      )
                    case Some(m) =>
                      invalidateEffectiveCache()
                      val username = store.getUserById(m.userId).map(_.username).getOrElse("")
                      Right(WorkloadMappingView(m, i.name, username))
    }
  }

  // ---------- Users' own S3 credentials (in-engine authorization, decision 23) ----------

  /** User `userId`'s stored credentials, read from the store so another replica's fresh change is
    * listed too.
    */
  def listUserS3Credentials(userId: String): Either[SupervisorError, List[UserS3Credential]] =
    store.getUserById(userId) match
      case None    => Left(SupervisorError.NotFound(s"user not found: $userId"))
      case Some(_) => Right(store.listUserS3Credentials(userId))

  /** Store `accepted` for user `userId` ([[UserS3CredentialRules.validate]] made it, and the caller
    * ran the data-folder check): a new credential, or the replacement of the one the user holds for
    * that scope, which keeps its id. At most [[UserS3Credential.MaxPerUser]] per user: one more is
    * `InvalidArgument("too_many_credentials: ...")`.
    */
  def putUserS3Credential(
      userId: String,
      accepted: UserS3CredentialRules.Accepted
  ): IO[Either[SupervisorError, UserS3Credential]] = IO.blocking {
    withCacheRecovery("putUserS3Credential") {
      store.getUserById(userId) match
        case None    => Left(SupervisorError.NotFound(s"user not found: $userId"))
        case Some(_) =>
          val held = store.listUserS3Credentials(userId)
          if !held.exists(_.scope == accepted.scope) && held.size >= UserS3Credential.MaxPerUser
          then
            Left(
              SupervisorError.InvalidArgument(
                s"too_many_credentials: a user holds at most ${UserS3Credential.MaxPerUser} " +
                  "S3 credentials; remove one first"
              )
            )
          else
            val stored = store.putUserS3Credential(
              UserS3Credential(
                id = UserS3CredentialRules.newId(held.map(_.id)),
                userId = userId,
                scope = accepted.scope,
                accessKeyId = accepted.accessKeyId,
                secretAccessKey = accepted.secretAccessKey,
                sessionToken = accepted.sessionToken,
                region = accepted.region,
                endpoint = accepted.endpoint,
                urlStyle = accepted.urlStyle,
                createdAt = 0L,
                updatedAt = 0L
              )
            )
            // The write bumped the user's tenant's policy version (Liquibase 0052); the rbac
            // NOTIFY has peers restore(), which reloads the credentials.
            invalidateEffectiveCache()
            Right(stored)
    }
  }

  /** Remove credential `id` of user `userId` and return it. An id of another user is `NotFound`:
    * nothing is removed.
    */
  def removeUserS3Credential(
      userId: String,
      id: String
  ): IO[Either[SupervisorError, UserS3Credential]] = IO.blocking {
    withCacheRecovery("removeUserS3Credential") {
      store.getUserById(userId) match
        case None    => Left(SupervisorError.NotFound(s"user not found: $userId"))
        case Some(_) =>
          store.deleteUserS3Credential(userId, id) match
            case None =>
              Left(SupervisorError.NotFound(s"user $userId has no S3 credential $id"))
            case Some(c) =>
              invalidateEffectiveCache()
              Right(c)
    }
  }

  /** Broadcast both channels after a store mutation done OUTSIDE the supervisor's own mutators
    * (e.g. ManifestImporter). restore() never broadcasts, so external writers call this after
    * restore().
    */
  def broadcastStateChanged(): Unit =
    publish.topologyChanged()
    publish.rbacChanged()

  // ---------- Bootstrap / replay ----------

  /** Per-tenant-db naming and data location, resolved per kind on top of [[TenantDb.withDefaults]],
    * which copies the manager's login only onto a row of its own server. The manager default
    * describes the BOOTSTRAP tenant-db (a DuckLake directory plus its own `dbName`), so inheriting
    * it wholesale is wrong for every other kind.
    *
    *   - `ducklake`: each tenant-db is its own Postgres database named after `td.name`, with
    *     parquet alongside at `parent(defaultDataPath)/td.name`. Operators override via
    *     `dbName`/`dataPath` in `td.metastore` or `td.dataPath`.
    *   - `duckdb-file`: `dataPath` is a FILE (the node script runs `ATTACH '$dataPath'`), never the
    *     default DuckLake DIRECTORY, so it comes from `td.dataPath`, else `td.metastore`, else the
    *     key is dropped entirely. `dbName` falls back to `td.name`, never to the default's (which
    *     names an unrelated catalog).
    *   - `memory`: `dataPath` is meaningless and is dropped. `dbName` falls back to DuckDB's
    *     built-in `memory` catalog, so the health probe's `CREATE SCHEMA IF NOT EXISTS
    *     <dbName>.<schemaName>` targets a catalog the node actually has instead of failing on every
    *     tick and leaving the node unroutable.
    *
    * `schemaName` is left as the merge yields it for every kind (the default `main` is correct).
    */
  private def effectiveMetastoreFor(td: TenantDb): Map[String, String] =
    val merged  = TenantDb.withDefaults(td.metastore, defaultMetastore)
    val perKind = td.kind match
      case TenantDbKind.DuckLake =>
        val withDb   = merged.updated("dbName", td.metastore.getOrElse("dbName", td.name))
        val rootData = defaultMetastore.getOrElse("dataPath", "")
        val tdData   =
          if td.dataPath.nonEmpty then td.dataPath
          else if td.metastore.contains("dataPath") then td.metastore("dataPath")
          else if rootData.isEmpty then ""
          else PoolSupervisor.replaceLastSegment(rootData, td.name)
        if tdData.nonEmpty then withDb.updated("dataPath", tdData) else withDb

      case TenantDbKind.DuckDbFile =>
        val withDb = merged.updated("dbName", td.metastore.getOrElse("dbName", td.name))
        val tdData =
          if td.dataPath.nonEmpty then td.dataPath
          else td.metastore.getOrElse("dataPath", "")
        if tdData.nonEmpty then withDb.updated("dataPath", tdData) else withDb.removed("dataPath")

      case TenantDbKind.InMemory =>
        // dataPath is never a catalog for this kind, but when the row carries one it is the
        // object-store SCOPE the per-database CREATE SECRET needs (see the InMemory arm of
        // TenantDb.validate). Inherit nothing from the manager default: only the row's own field
        // counts, or the node would get a DuckLake directory as its secret scope.
        val withDb = merged.updated("dbName", td.metastore.getOrElse("dbName", "memory"))
        if td.dataPath.nonEmpty then withDb.updated("dataPath", td.dataPath)
        else withDb.removed("dataPath")

    // `encrypted` reaches both spawn scripts as a plain env var through the metastore-to-env
    // plumbing every backend has (it is one of TenantDb.NodeEnvKeys), the same indirection
    // `catalogAlias` uses. Stamped from the row's flag, whatever the stored metastore says (no
    // caller may store it: TenantDb.KnownMetastoreKeys). Emitted only when true, and never for
    // InMemory, which has nothing at rest: the scripts treat an absent value as false.
    val stamped =
      if td.encrypted && td.kind != TenantDbKind.InMemory then
        perKind.updated(TenantDb.EncryptedKey, "true")
      else perKind.removed(TenantDb.EncryptedKey)
    val opened =
      if td.readOnly && td.kind == TenantDbKind.DuckDbFile then
        stamped.updated(TenantDb.ReadOnlyKey, "true")
      else stamped.removed(TenantDb.ReadOnlyKey)
    // The same plumbing tells the bash spawn script it may create a missing catalog database: only
    // for a DuckLake row of QoD's own server, whatever the stored metastore says.
    if td.kind == TenantDbKind.DuckLake && TenantDb.onDefaultServer(td.metastore, defaultMetastore)
      && !TenantDb.opensExistingCatalog(td)
    then opened.updated(TenantDb.CreateDatabaseKey, "true")
    else opened.removed(TenantDb.CreateDatabaseKey)

  /** Why `td`'s `defaultDatabase` cannot stand ([[TenantDb.defaultDatabaseError]]): it names
    * another catalog than the one its nodes resolve unqualified names in, read from the row's
    * resolved metastore exactly as `FlightSqlRouter.sessionPath` reads a pool's. Nothing at runtime
    * reads the value (the policy steps qualify with the session path), so a stored one is only
    * reported (`DefaultDatabaseReport`); a write is refused, so no row says what nodes do not do.
    */
  def defaultDatabaseRefusal(td: TenantDb): Option[String] =
    TenantDb.defaultDatabaseError(
      td.defaultDatabase,
      TenantDb.catalogAlias(effectiveMetastoreFor(td))
    )

  /** The row's resolved data path, from the row itself, never a lookup by name (the security
    * audit). Empty when it resolves to none.
    */
  def dataPathOf(td: TenantDb): String = effectiveMetastoreFor(td).getOrElse("dataPath", "")

  /** Why `td` cannot run while nodes have their local file system off
    * (`quack-on-demand.nodeFiles.allowLocal`): its resolved data path is local. None while nodes
    * may open local files. Read from the row each time, so every replica agrees, and an update
    * moving the row to object storage ends it.
    */
  private def localFilesBlock(td: TenantDb): Option[PoolSupervisor.BlockReason] =
    if backend.allowsLocalFiles then None
    else
      ai.starlake.quack.NodeFilesConfig
        .localDataPath(
          td.kind == TenantDbKind.InMemory,
          effectiveMetastoreFor(td).getOrElse("dataPath", "")
        )
        .map(PoolSupervisor.localFilesBlockReason)

  /** Why a database cannot run on this manager's nodes, as [[localFilesBlock]] reads it, for a
    * lifecycle path that starts nodes of its own (a branch's).
    */
  def localFilesBlockOf(td: TenantDb): Option[String] = localFilesBlock(td).map(_.sentence)

  /** [[localFilesBlock]] of `key`'s database, as a sentence. */
  private def localFilesRefusal(key: PoolKey): Option[String] =
    if backend.allowsLocalFiles then None
    else findTenantDb(key.tenant, key.tenantDb).flatMap(localFilesBlockOf)

  /** Why `td`'s nodes could not sign its Azure data path: the credential chain is on with no
    * `QOD_AZURE_ACCOUNT_NAME` and the path names no storage account, so the azure extension would
    * throw an internal error at the first data read or write and invalidate the node's DuckDB
    * (`AzureCredentialChain.accountMissing`). Read from the row and the manager's environment,
    * which every replica shares with the nodes, so every replica agrees.
    */
  private def azureAccountBlock(td: TenantDb): Option[PoolSupervisor.BlockReason] =
    val dataPath = dataPathOf(td)
    runtime.AzureCredentialChain
      .accountMissing(
        dataPath,
        ObjectStoreSecret.sql(td.objectStore, dataPath, td.kind.wireValue).nonEmpty,
        azureEnv
      )
      .map(PoolSupervisor.BlockReason(_, runtime.AzureCredentialChain.AccountMissingFixes))

  /** [[azureAccountBlock]] of `td`, as a sentence, for a lifecycle path that starts nodes of its
    * own (a branch's).
    */
  def azureAccountBlockOf(td: TenantDb): Option[String] = azureAccountBlock(td).map(_.sentence)

  /** [[azureAccountBlock]] of `key`'s database, as a sentence. */
  private def azureAccountRefusal(key: PoolKey): Option[String] =
    findTenantDb(key.tenant, key.tenantDb).flatMap(azureAccountBlock).map(_.sentence)

  /** Why `td` cannot run: its catalog alias (`TenantDb.sessionCatalog`) starts with QoD's reserved
    * prefix, a name no node attaches and every node refuses (node protocol 13). A new create or
    * update cannot give a database one (`TenantDb.reservedAliasError`); a row stored before that
    * rule or imported from a manifest can hold one. Read from the row, so every replica agrees, and
    * an update moving the alias ends it.
    */
  private def reservedAliasBlock(td: TenantDb): Option[PoolSupervisor.BlockReason] =
    Some(TenantDb.sessionCatalog(td.kind, td.name, effectiveMetastoreFor(td)))
      .filter(DuckDbCatalogs.isReserved)
      .map(PoolSupervisor.reservedAliasBlockReason)

  /** What blocks `td`: its local data path, an Azure path no node could sign, a reserved catalog
    * alias, else a pre-init guard's refusal.
    */
  private def blockOf(td: TenantDb): Option[PoolSupervisor.BlockReason] =
    localFilesBlock(td)
      .orElse(azureAccountBlock(td))
      .orElse(reservedAliasBlock(td))
      .orElse(dataPathBlocked.get(td.id))

  /** The id of `key`'s tenant-db, when the pool has a persisted row. */
  private def tenantDbIdOf(key: PoolKey): Option[String] =
    poolIdByKey.get(key).flatMap(poolRows.get).map(_.tenantDbId)

  /** True when `key`'s tenant-db is blocked ([[blockOf]]). False when the pool has no persisted row
    * (InMemory-only test pools): such a pool never wrote to the store, so it can't race a boot-time
    * DuckLakeInitializer failure.
    */
  private def isDataPathBlocked(key: PoolKey): Boolean =
    poolIdByKey
      .get(key)
      .flatMap(poolRows.get)
      .flatMap(p => tenantDbs.get(p.tenantDbId))
      .exists(blockOf(_).isDefined)

  /** Test-only seam: seed [[dataPathBlocked]] directly so specs can assert reconcile()'s skip. */
  private[ondemand] def blockDataPathForTest(
      tenantDbId: String,
      message: String,
      fixes: List[String] = Nil
  ): Unit =
    dataPathBlocked.put(tenantDbId, PoolSupervisor.BlockReason(message, fixes))

  /** Why `key`'s pools are not started, when its tenant-db is blocked: the reason, then the fix
    * when one is known. None for a pool whose tenant-db is not blocked.
    */
  def poolBlockReason(key: PoolKey): Option[String] =
    poolIdByKey
      .get(key)
      .flatMap(poolRows.get)
      .flatMap(p => tenantDbs.get(p.tenantDbId))
      .flatMap(blockOf)
      .map(_.sentence)

  /** [[poolBlockReason]] for a caller who is not a superuser: why it is blocked, and not the fix, a
    * superuser's, which can carry the row's whole metastore.
    */
  def poolBlockReasonForTenant(key: PoolKey): Option[String] =
    poolIdByKey
      .get(key)
      .flatMap(poolRows.get)
      .flatMap(p => tenantDbs.get(p.tenantDbId))
      .flatMap(blockOf)
      .map(b => textForTenant(b.forTenant.getOrElse(b.reason)))

  /** What this replica found wrong while restoring and initializing its databases, for the boot
    * banner: every blocked tenant-db (its pools are never started), every tenant-db whose
    * federation blob failed to resolve (its nodes lack federation aliases) and every enabled
    * federated source whose alias starts with QoD's reserved prefix (its nodes lack that alias, as
    * every node skips its ATTACH; its database is not blocked), all of them for a database that has
    * several, so fixing one never uncovers another later. Sorted by tenant and database, blocked
    * ones first. An HA follower lists only what it reads from the rows (a local data path with
    * local files off, [[localFilesBlock]], a reserved alias) until it leads: it runs no DuckLake
    * init.
    */
  def startupProblems(): List[PoolSupervisor.StartupProblem] =
    import PoolSupervisor.StartupProblem
    def named(id: String) =
      tenantDbs.get(id).map { td =>
        (tenants.get(td.tenantId).map(_.id).getOrElse(td.tenantId), td.name)
      }
    def poolsOf(id: String) = poolRows.values.filter(_.tenantDbId == id).map(_.name).toList.sorted
    val blocked             = tenantDbs.values.toList.flatMap { td =>
      blockOf(td).flatMap(b =>
        named(td.id).map { case (t, db) =>
          StartupProblem(t, db, StartupProblem.Kind.Blocked, b.reason, b.fixes, poolsOf(td.id))
        }
      )
    }
    val federation =
      federationFailed.toList.flatMap { case (id, msg) =>
        named(id).map { case (t, db) =>
          StartupProblem(
            t,
            db,
            StartupProblem.Kind.Federation,
            s"its federation sources did not resolve ($msg), so its nodes start without any of " +
              "its federation aliases",
            List(
              "fix the source or the secret it names (an env: secret is read from the " +
                "manager's own environment), then restart the manager"
            ),
            poolsOf(id)
          )
        }
      }
    val reservedSources =
      Try(federatedSourceAliases()).getOrElse(Nil).sortBy(_._2).flatMap { case (id, alias) =>
        Option
          .when(DuckDbCatalogs.isReserved(alias))(alias)
          .flatMap(a => named(id).map { case (t, db) => (t, db, a) })
          .map { case (t, db, a) =>
            val reason = PoolSupervisor.reservedSourceReason(a)
            StartupProblem(
              t,
              db,
              StartupProblem.Kind.Federation,
              reason.reason,
              reason.fixes,
              poolsOf(id)
            )
          }
      }
    val initFailed =
      duckLakeInitFailed.toList.flatMap { case (id, f) =>
        named(id).map { case (t, db) =>
          StartupProblem(
            t,
            db,
            StartupProblem.Kind.InitFailed,
            s"the manager could not initialize its DuckLake catalog (${f.message}), so its nodes " +
              "attach the catalog as it is: a catalog an older DuckLake wrote is not migrated, " +
              "and the dataPath and encryption checks did not run",
            List(
              "check that the manager reaches the catalog's Postgres and that its DuckDB has the " +
                "ducklake, postgres_scanner and httpfs extensions (pre-installed in its " +
                "~/.duckdb, or a directory named by QOD_DUCKDB_EXTENSION_DIR); the manager " +
                "retries on its own"
            ),
            poolsOf(id)
          )
        }
      }
    blocked.sortBy(p => (p.tenant, p.database)) ++
      (federation ++ reservedSources).sortBy(p => (p.tenant, p.database)) ++
      initFailed.sortBy(p => (p.tenant, p.database))

  /** Test-only seam: record a federation resolution failure as restore() would. */
  private[ondemand] def failFederationForTest(tenantDbId: String, message: String): Unit =
    federationFailed.put(tenantDbId, message)

  /** Test-only seam: read back [[duckLakeInitFailed]]. */
  private[ondemand] def initFailureForTest(tenantDbId: String): Option[PoolSupervisor.InitFailure] =
    duckLakeInitFailed.get(tenantDbId)

  /** Test-only seam: read back [[dataPathBlocked]] membership. */
  private[ondemand] def isDataPathBlockedForTest(tenantDbId: String): Boolean =
    dataPathBlocked.contains(tenantDbId)

  /** Test-only seam: read back [[duckLakeInitPending]] membership. */
  private[ondemand] def isDuckLakeInitPendingForTest(tenantDbId: String): Boolean =
    duckLakeInitPending.contains(tenantDbId)

  /** Test-only seam: run the per-kind metastore resolution without spawning anything. */
  private[ondemand] def effectiveMetastoreForTest(td: TenantDb): Map[String, String] =
    effectiveMetastoreFor(td)

  /** The versions lock (Phase C re-review I4-R1). A local mutation holds one permit across its
    * store write, its cache update and the refresh that publishes the versions and credentials
    * vouching for it ([[mutation]]); [[restore]] takes every permit across its read, snapshot,
    * cache swap and publish, so it never swaps the caches to a snapshot read before a local commit
    * while that commit's refresh publishes the newer version over them. Not fair: a mutation nested
    * in another gets its permit at once even while a restore waits, so a waiting restore never
    * deadlocks a mutation that already holds one. A restore queued for it holds back new outermost
    * mutations instead ([[restoreQueue]]).
    */
  private val versionsLock =
    new java.util.concurrent.Semaphore(PoolSupervisor.VersionsLockPermits, false)

  /** How many [[mutation]]s of this supervisor the current thread is inside, which is how many
    * permits of [[versionsLock]] its mutations hold. A restore takes every permit at depth 0 and
    * must never call a mutation (so a restore hook must not start one): that mutation would wait
    * for a permit the restore itself holds.
    */
  private val mutationDepth: ThreadLocal[Int] = ThreadLocal.withInitial(() => 0)

  /** A [[restore]] was skipped (the lock not had in time) or deferred (asked for inside a
    * mutation): the next local mutation to give its last permit back runs it.
    */
  private val restoreOwed = new java.util.concurrent.atomic.AtomicBoolean(false)

  /** Writer preference for the restore: while a restore waits for every permit of [[versionsLock]]
    * ([[restoresQueued]] > 0), a new outermost mutation (depth 0 on its thread) waits before it
    * takes its permit, so mutations that overlap one another cannot keep a permit held at every
    * instant of the restore's wait (they did: the semaphore lets each new one in ahead of the
    * queued restore). A nested mutation (depth > 0) never waits here and still gets its permit at
    * once, ahead of the restore.
    *
    * The preference only helps while running mutations come and go: a restore gets every permit
    * when they overlap without a gap, never while one mutation holds its permit for the whole wait
    * (a slow `createTenantDb`). So a restore that times out suspends it ([[preferenceSuspended]]):
    * new outermost mutations pass as before, rather than stall every local write for the whole wait
    * of each restore attempted meanwhile (the NOTIFY handlers, the snapshot refresh, the leader
    * duties). It is re-armed once every outermost mutation already admitted when that restore timed
    * out has ended ([[suspendedThrough]]), whatever was admitted since: the one that outlasted the
    * wait is among them, and short writes that keep overlapping after it, as on a busy leader, must
    * not keep it off. Another restore timing out during the suspension keeps that cutoff, for the
    * same reason. A restore that had every permit, or a mutation that sees the lock fully free,
    * re-arms it too. A long mutation admitted during the suspension and still running at the re-arm
    * holds new mutations back for one restore's wait at most: that restore times out behind it and
    * suspends the preference again, through it.
    *
    * It cannot deadlock. A thread that waits here holds no permit of this supervisor (its depth is
    * 0, and the depth counts every permit the thread holds), so the queued restore, which waits for
    * permits only, never waits for it; a thread that holds a permit (depth > 0) never waits here,
    * and the restore runs only once that thread gave its permit back; and a restore never queues on
    * a thread holding a permit ([[tryRestore]] defers it there). The wait is also bounded: a
    * restore stays queued at most [[PoolSupervisor.RestoreLockWaitMs]] (then it is skipped and
    * owed, and dequeues), so even a permit holder that waits for a mutation it started on another
    * thread holds that mutation back for no longer than one restore's wait, as the restore cannot
    * have every permit while the holder keeps its own. What it adds over the semaphore alone is the
    * wait before the permit, never a cycle: while a restore runs, a new mutation already waited for
    * it, at the semaphore.
    */
  private val restoreQueue    = new java.util.concurrent.locks.ReentrantLock()
  private val restoreDequeued = restoreQueue.newCondition()

  /** The restores waiting for every permit of [[versionsLock]], guarded by [[restoreQueue]]. */
  private var restoresQueued = 0

  /** The writer preference is off ([[restoreQueue]]): a restore timed out, and some outermost
    * mutation admitted before the first such timeout ([[suspendedThrough]]) is still running.
    * Written under [[restoreQueue]].
    */
  @volatile private var preferenceSuspended = false

  /** The admission number of each outermost mutation, in order, taken as it passes the gate,
    * guarded by [[restoreQueue]].
    */
  private var admitSeq = 0L

  /** The admission numbers of the outermost mutations running now, guarded by [[restoreQueue]]. */
  private val admittedRunning = new java.util.TreeSet[java.lang.Long]()

  /** [[admitSeq]] when the current suspension began (the first restore to time out while the
    * preference was armed): it ends once no outermost mutation numbered up to it runs any more.
    * Guarded by [[restoreQueue]].
    */
  private var suspendedThrough = 0L

  /** The restore order: every [[restoreMark]] and every restore's read of the store take the next
    * value, so comparing two of them says which came first in this process (monotonic, never the
    * wall clock).
    */
  private val restoreClock = new java.util.concurrent.atomic.AtomicLong(0L)

  /** The [[restoreClock]] value of the latest completed restore's read of the store, whatever ran
    * it (the leader duties, a NOTIFY, the snapshot refresh, an owed restore).
    */
  private val restoredAt = new java.util.concurrent.atomic.AtomicLong(0L)

  /** `body` as one local mutation, holding one permit of [[versionsLock]]. An outermost one first
    * lets a queued restore in ([[restoreQueue]]). Once the outermost mutation of this thread has
    * given its permit back, it runs a [[restore]] still owed if the lock is then free. While
    * another mutation still holds a permit, it leaves the restore owed to that one, which checks it
    * when it gives its own back (a restore holding every permit read the store after this one's
    * writes): the owed restore never waits behind a running mutation on this thread.
    */
  private def mutation[A](body: => A): A =
    // Deliberately not atomic with the acquire: a restore that queues in between lets this one
    // mutation in first, which is harmless (the restore waits for it, as for any running one).
    // Nested mutations take no admission number: only the outermost one's end can re-arm.
    val admitted = if mutationDepth.get() == 0 then admitOutermost() else 0L
    versionsLock.acquireUninterruptibly()
    mutationDepth.set(mutationDepth.get() + 1)
    try body
    finally
      mutationDepth.set(mutationDepth.get() - 1)
      versionsLock.release()
      val free = versionsLock.availablePermits() == PoolSupervisor.VersionsLockPermits
      if admitted > 0L || (free && preferenceSuspended) then outermostEnded(admitted, free)
      if free && mutationDepth.get() == 0 && restoreOwed.compareAndSet(true, false) then
        try restore()
        catch
          case scala.util.control.NonFatal(e) =>
            logger.error(
              s"restore: the restore owed to a local mutation failed: ${e.getMessage}",
              e
            )

  /** Waits, uninterruptibly like the permit itself, while a restore is queued ([[restoreQueue]])
    * and the preference is not suspended, then takes the next admission number ([[admitSeq]]),
    * under the same lock, so a restore timing out sees every mutation admitted before it.
    */
  private def admitOutermost(): Long =
    restoreQueue.lock()
    try
      while restoresQueued > 0 && !preferenceSuspended do restoreDequeued.awaitUninterruptibly()
      admitSeq += 1
      admittedRunning.add(admitSeq)
      admitSeq
    finally restoreQueue.unlock()

  /** An outermost mutation numbered `admitted` ended (0: none, a nested one that saw the lock
    * free): re-arms the preference once no mutation admitted by [[suspendedThrough]] runs, or the
    * lock was `free`.
    */
  private def outermostEnded(admitted: Long, free: Boolean): Unit =
    restoreQueue.lock()
    try
      if admitted > 0L then admittedRunning.remove(admitted)
      if preferenceSuspended && (free || admittedRunning.isEmpty ||
          admittedRunning.first() > suspendedThrough)
      then preferenceSuspended = false
    finally restoreQueue.unlock()

  private def queueRestore(): Unit =
    restoreQueue.lock()
    try restoresQueued += 1
    finally restoreQueue.unlock()

  /** `held`: whether the restore had every permit, which re-arms the preference. One that timed out
    * lets every mutation waiting at it go and, unless the preference is already suspended, suspends
    * it through the mutations admitted so far ([[suspendedThrough]]). A timeout during a suspension
    * keeps its cutoff: moving it past the mutations admitted since would let finite writes that
    * keep overlapping, each admitted before the next timeout, keep it off for good.
    */
  private def dequeueRestore(held: Boolean): Unit =
    restoreQueue.lock()
    try
      restoresQueued -= 1
      if held then preferenceSuspended = false
      else if !preferenceSuspended then
        preferenceSuspended = true
        suspendedThrough = admitSeq
      if restoresQueued == 0 || !held then restoreDequeued.signalAll()
    finally restoreQueue.unlock()

  /** Test-only seam: the restores waiting for the versions lock. */
  private[ondemand] def restoresQueuedForTest: Int =
    restoreQueue.lock()
    try restoresQueued
    finally restoreQueue.unlock()

  /** Test-only seam: whether the writer preference is suspended. */
  private[ondemand] def preferenceSuspendedForTest: Boolean = preferenceSuspended

  /** Test-only seam: `body` as one local mutation of this supervisor, on the calling thread. */
  private[ondemand] def mutationForTest[A](body: => A): A = mutation(body)

  /** Rebuild every cache from the store, under every permit of [[versionsLock]], and never without
    * them (amendment A7): a restore never publishes a version over caches a local mutation is still
    * changing. Asked for on a thread inside a mutation of this supervisor (a failing nested
    * mutation's recovery, a NOTIFY handled on the writer's thread), it is deferred to the moment
    * the outermost one gives its permit back, which waiting here would deadlock. While it waits, no
    * new outermost mutation starts, unless an earlier restore timed out and an outermost mutation
    * admitted before the first timeout of the current suspension still runs ([[restoreQueue]]; a
    * restore that times out during the suspension keeps that cutoff). One that cannot have every
    * permit within [[PoolSupervisor.RestoreLockWaitMs]] (a local mutation running that long) is
    * skipped with a WARN: the next NOTIFY, snapshot refresh or local mutation runs it. A stall is
    * bounded, never a hang.
    */
  def restore(): Unit = tryRestore(): Unit

  /** [[restore]], answering whether it ran now: false when it was deferred or skipped and is owed.
    */
  def tryRestore(): Boolean =
    if mutationDepth.get() > 0 then
      restoreOwed.set(true)
      logger.debug("restore: asked for inside a local mutation; runs once it is done")
      false
    else
      val all = PoolSupervisor.VersionsLockPermits
      queueRestore()
      var held = false
      try
        held = versionsLock.tryAcquire(
          all,
          PoolSupervisor.RestoreLockWaitMs,
          java.util.concurrent.TimeUnit.MILLISECONDS
        )
      catch
        case _: InterruptedException =>
          Thread.currentThread().interrupt()
      finally dequeueRestore(held)
      if held then
        try restoreUnlocked()
        finally versionsLock.release(all)
        true
      else
        restoreOwed.set(true)
        logger.warn(
          "restore: a local mutation held the versions lock past " +
            s"${PoolSupervisor.RestoreLockWaitMs} ms; skipped, the next NOTIFY, snapshot refresh " +
            "or local mutation runs it"
        )
        false

  /** A point in the restore order ([[restoreClock]]): a restore whose read of the store comes later
    * reflects every store write completed before this call. The leader duties take one once their
    * bootstrap step, which writes the store outside the versions lock, has completed.
    */
  def restoreMark(): Long = restoreClock.incrementAndGet()

  /** Whether a restore that read the store after `mark` ([[restoreMark]]) has completed, whatever
    * ran it.
    */
  def restoredSince(mark: Long): Boolean = restoredAt.get() > mark

  /** The caches hold the store as it was at `mark` or later: true when a restore that read the
    * store after `mark` has completed (another path's counts), else after this call's own
    * [[tryRestore]] ran, or another path's completed while it waited. False when none did, and the
    * restore is owed. A caller that must act on a complete cache (the leader duties) retries on
    * false.
    */
  def tryRestoreSince(mark: Long): Boolean =
    restoredSince(mark) || tryRestore() || restoredSince(mark)

  /** Run at the end of every [[restore]], in registration order, a failing one logged and the rest
    * still run: caches kept outside the supervisor that a peer's write can make stale, which the
    * restore a `qod_topology` / `qod_rbac` NOTIFY or the periodic snapshot refresh runs must drop
    * too (Main registers the federated-source caches, Task 11 addendum 7).
    */
  private val restoreHooks = new java.util.concurrent.CopyOnWriteArrayList[() => Unit]()

  /** Runs `hook` at the end of every later [[restore]] ([[restoreHooks]]). */
  def onRestore(hook: () => Unit): Unit = restoreHooks.add(hook)

  private def restoreUnlocked(): Unit =
    // Taken before the first read: this restore reflects every store write completed before it.
    val readAt = restoreClock.incrementAndGet()
    // Read before the snapshot and published once the caches are rebuilt: a version (and a
    // credential digest) must never vouch for state older than itself. A peer's commit between the
    // reads would otherwise publish its new version over the deny sets, ACL modes and grants of
    // before it, and a node would cache that decision under the new version for 60 s; read first,
    // the version is the older one, and the commit's own NOTIFY runs the restore that moves it.
    // This replica's own commits stay out of that window through the versions lock.
    val versions    = policyVersions.read()
    val credentials = userS3.read()
    // The tracker's write mark, also read before the snapshot: the trim below keeps every node
    // written after it, which the snapshot may not list yet (a respawn re-applying a quarantine).
    val trimMark = tracker.mark()
    val snap     = store.snapshot()

    // Diff-aware rehydration: restore() is also driven by peer NOTIFY handlers, so a row a peer
    // DELETED must disappear from this mirror, not just get overwritten. Compute the snapshot key
    // sets, propagate deletions, then upsert. Removing before putting avoids a window where a
    // surviving entry is briefly missing.
    val snapTenantIds   = snap.tenants.iterator.map(_.id).toSet
    val snapTenantDbIds = snap.tenantDbs.iterator.map(_.id).toSet
    val snapPoolIds     = snap.pools.iterator.map(_.id).toSet

    // Rebuild the PoolKey set exactly as the upsert pass below derives it: a pool
    // contributes a key only when its tenant-db and tenant both resolve in the snapshot.
    val tdById                     = snap.tenantDbs.iterator.map(td => td.id -> td).toMap
    val tById                      = snap.tenants.iterator.map(t => t.id -> t).toMap
    val snapPoolKeys: Set[PoolKey] = snap.pools.iterator.flatMap { p =>
      for
        td <- tdById.get(p.tenantDbId)
        t  <- tById.get(td.tenantId)
      yield PoolKey(t.id, td.name, p.name)
    }.toSet

    tenants.keys.toList.filterNot(snapTenantIds).foreach(tenants.remove)
    tenantDbs.keys.toList.filterNot(snapTenantDbIds).foreach(removeTenantDbRow)
    poolRows.keys.toList.filterNot(snapPoolIds).foreach(poolRows.remove)
    // A pool a peer deleted directly in the store leaves this replica holding stale placement /
    // locality state (PlacementDirectory + LocalityTracker never auto-expire), so fire the teardown
    // hook per removed key. Deletions only: suspend keeps the pool row. Boot-time hydration removes
    // nothing, so the hook stays silent there.
    val removedPoolKeys = pools.keys.toList.filterNot(snapPoolKeys)
    removedPoolKeys.foreach(pools.remove)
    removedPoolKeys.foreach(pendingReasons.remove)
    removedPoolKeys.foreach(wakes.remove)
    removedPoolKeys.foreach(strandedNodes.remove)
    removedPoolKeys.foreach(onPoolTeardown)
    poolIdByKey.keys.toList.filterNot(snapPoolKeys).foreach(poolIdByKey.remove)
    // A tenant-db a peer deleted directly in the store can no longer spawn anything, so any
    // dataPath block held for it is moot; drop it rather than leaking it forever.
    dataPathBlocked.keys.toList.filterNot(snapTenantDbIds).foreach(dataPathBlocked.remove)
    duckLakeInitPending.keys.toList.filterNot(snapTenantDbIds).foreach(duckLakeInitPending.remove)
    duckLakeInitFailed.keys.toList.filterNot(snapTenantDbIds).foreach(duckLakeInitFailed.remove)
    // Retry holds on the removed rows went with them (removeTenantDbRow).
    duckLakeInitializedAs.keys.toList
      .filterNot(snapTenantDbIds)
      .foreach(duckLakeInitializedAs.remove)
    federationFailed.keys.toList.filterNot(snapTenantDbIds).foreach(federationFailed.remove)

    snap.tenants.foreach(t => tenants.put(t.id, t))
    snap.tenantDbs.foreach(td => putTenantDbRow(td))
    snap.pools.foreach(p => poolRows.put(p.id, p))
    val exportsNow = snap.pools.filter(_.exports).map(p => p.tenantDbId -> p.id).toMap
    exportsNow.foreach((db, pool) => exportsPools.put(db, pool))
    exportsPools.keys.toList.filterNot(exportsNow.contains).foreach(exportsPools.remove)
    // Federation blob resolution, per tenant-db and cached for the duration of this restore()
    // call: createPool resolves it via federationBlobOf and stores it on PoolState.extraSetupSql,
    // but restore() used to skip that call entirely, so any pool respawned after a manager
    // restart (or an HA replica rehydrating off a qod_topology NOTIFY) came back without its
    // federation ATTACH aliases. Cost is now one set-query (federatedTenantDbIds) per restore()
    // plus 1+N connections (FederationBlobBuilder.assemble) per FEDERATED tenant-db only - a
    // tenant-db with no federated sources never opens a connection. A stall is bounded twice
    // over: socketTimeout at the store (FederatedSourceStore.withTimeouts) and blobResolveTimeout
    // here. The bridge to unsafeRunSync mirrors the established sync-call precedent elsewhere in
    // the edge (FlightSqlRouter, FlightProducerImpl); a resolution failure must never fail
    // restore()/boot.
    //
    // A throwing federatedTenantDbIds supplier degrades to None (resolve for every tenant-db,
    // the pre-#101 behavior) with one WARN, rather than silently skipping everything.
    val fedTds: Option[Set[String]] = scala.util.Try(federatedTenantDbIds()) match
      case scala.util.Success(ids) => ids
      case scala.util.Failure(e)   =>
        logger.warn(
          s"restore: federatedTenantDbIds() failed: ${e.getMessage}; resolving federation " +
            "blobs for every tenant-db this restore instead of just the federated ones"
        )
        None
    val fedBlobCache = scala.collection.mutable.Map.empty[String, scala.util.Try[String]]
    def resolvedBlobFor(td: TenantDb): scala.util.Try[String] =
      fedBlobCache.getOrElseUpdate(
        td.id,
        if fedTds.exists(!_.contains(td.id)) then
          // Not a federated tenant-db (per the just-fetched filter): skip resolution entirely,
          // same fallback path as a resolution failure below, minus the WARN - this is the
          // expected common case, not an error.
          federationFailed.remove(td.id)
          scala.util.Failure(new java.util.NoSuchElementException("not a federated tenant-db"))
        else
          val attempt = scala.util.Try(
            federationBlobOf(td.id).timeout(blobResolveTimeout).unsafeRunSync().getOrElse("")
          )
          if attempt.isSuccess then federationFailed.remove(td.id)
          attempt.failed.foreach { e =>
            val bound = e match
              case _: java.util.concurrent.TimeoutException => s" (bound: $blobResolveTimeout)"
              case _                                        => ""
            // ERROR, not WARN: the default logback root level is ERROR (see logback.xml), so a
            // WARN here is silently swallowed on every install that hasn't raised the level. This
            // failure fails the WHOLE tenant-db's blob (assemble composes all its sources with
            // traverse), not just the one bad source, so every pool of this tenant-db respawned
            // from this state loses EVERY federation alias, not only the offending one, until the
            // cause is fixed and the state re-saved.
            federationFailed.put(td.id, s"${e.getMessage}$bound")
            logger.error(
              s"restore: federation blob resolution failed for tenant-db '${td.name}'$bound: " +
                s"${e.getMessage}; ALL federation aliases for this tenant-db are lost on every " +
                "node respawned from this state (one bad source fails the whole blob), until " +
                "the cause is fixed and the state re-saved"
            )
          }
          attempt
      )
    snap.pools.foreach { p =>
      val opt = for
        td <- tenantDbs.get(p.tenantDbId)
        t  <- tenants.get(td.tenantId)
      yield (td, t)
      opt.foreach { case (td, t) =>
        val key = PoolKey(t.id, td.name, p.name)
        poolIdByKey.put(key, p.id)
        // A node a peer restarted under the same id (another host, port or process) keeps its
        // tracker entry, whose health was measured on the old process: routing reads it as not
        // checked (NodeLoadTracker.snapshot(node)) until this replica's probe asks the new one,
        // which its first-check loop does within a fraction of a second (HealthProbe.start).
        val nodesHere = snap.nodes.filter(_.poolKey == key)
        val merged    = effectiveMetastoreFor(td)
        // On resolution failure, fall back to this supervisor's PREVIOUS in-memory blob for this
        // pool (a warm restore()/NOTIFY replay), else "" (a cold restore() with nothing to fall
        // back on - see the failure-path test in PoolSupervisorSpec).
        val extraSetupSql = resolvedBlobFor(td)
          .getOrElse(pools.get(key).map(_.extraSetupSql).getOrElse(""))
        // A pool this replica held suspended runs again: a peer is waking it, or just did. A wake
        // of this replica's own still under way says when it ends itself.
        if !p.suspended && pools.get(key).exists(_.suspended) then
          wakes.updateWith(key) {
            case underWay @ Some(None) => underWay
            case _                     => Some(Some(System.nanoTime()))
          }
        pools.put(
          key,
          PoolState(
            key = key,
            nodes = nodesHere,
            distribution = p.distribution,
            metastore = merged,
            s3 = td.objectStore,
            kindWire = td.kind.wireValue,
            maxConcurrentPerNode = p.maxConcurrentPerNode,
            disabled = p.disabled,
            suspended = p.suspended,
            dbInitSql = td.initSql,
            dbInitSqlTrusted = td.initSqlTrusted,
            initSql = p.initSql,
            initSqlTrusted = p.initSqlTrusted,
            extraSetupSql = extraSetupSql,
            // The session schema for the USE prelude and the policy rewriters. Omitting it degraded
            // every restored pool to the metastore's schemaName ("main") after a restart / NOTIFY
            // rehydration.
            defaultSchema = td.defaultSchema,
            cpu = p.cpu,
            memory = p.memory,
            podTemplateYaml = p.podTemplateYaml
          )
        )
      }
    }
    // Hand the RBAC graph to the resolver in one shot; later mutations mirror incrementally.
    rbacResolver.replace(snap)
    // Seed operator quarantine flags so a restarted manager or NOTIFY-woken replica keeps refusing
    // to route to quarantined nodes.
    val quarantinedIds = store.listQuarantinedNodeIds()
    pools.values.flatMap(_.nodes).foreach { n =>
      tracker.setQuarantined(n.nodeId, quarantinedIds.contains(n.nodeId))
    }
    // Forget the load and latency ring of every node with no row, on every replica: the
    // supervisor's own removal sites run only on the replica that removed the node, so a peer
    // learns of it here. Nodes written since the mark or with statements in flight stay.
    tracker.retain(snap.nodes.iterator.map(_.nodeId).toSet, trimMark)
    // Authorized locations, diff-aware like the caches above: a tenant a peer emptied drops out.
    val locationsByTenant = store.listAllTenantLocations().groupBy(_.tenantId)
    locationCache.keys.toList.filterNot(locationsByTenant.contains).foreach(locationCache.remove)
    locationsByTenant.foreach((t, ls) => locationCache.put(t, ls.sortBy(_.location)))
    // Workload issuers, the same way.
    val issuersByTenant = store.listAllWorkloadIssuers().groupBy(_.tenantId)
    workloadIssuerCache.keys.toList
      .filterNot(issuersByTenant.contains)
      .foreach(workloadIssuerCache.remove)
    issuersByTenant.foreach((t, is) => workloadIssuerCache.put(t, is))
    // Local-only: restore() is called by peer-notification handlers; broadcasting here
    // would cause infinite echo across replicas.
    invalidateEffectiveCacheLocal(versions, credentials)
    restoreHooks.forEach { hook =>
      try hook()
      catch
        case scala.util.control.NonFatal(e) =>
          logger.warn(s"restore: a restore hook failed: ${e.getMessage}", e)
    }
    restoredAt.accumulateAndGet(readAt, math.max)

  /** Wraps a mutator body so a failure after the store write leaves the caches consistent with the
    * store instead of half-applied. All caches (`tenants`, `tenantDbs`, `poolRows`, `pools`,
    * `poolIdByKey`, `rbacResolver`, tracker quarantine flags, effective-set cache) are DERIVED
    * state, fully rebuildable from `store.snapshot()` via [[restore]]. The body is one local
    * [[mutation]] (one permit of the versions lock). On any exception this best-effort restore()s,
    * once the permit is given back, then rethrows the ORIGINAL exception unchanged (a rebuild
    * failure is logged and swallowed); a mutation nested in another leaves that restore to the
    * outermost one ([[restore]] defers it). `restore()` never spawns / calls `backend` /
    * broadcasts, so it is safe to run under a held `locks.withLock`.
    */
  private def withCacheRecovery[A](op: String)(body: => A): A =
    try mutation(body)
    catch
      case t: Throwable =>
        recover("withCacheRecovery", op, t)
        throw t

  /** [[withCacheRecovery]] for an IO body: recovery runs in the same IO chain (under whatever lock
    * the IO was built with, e.g. `locks.withLock`), then the original error is re-raised. The body
    * holds no permit of the versions lock unless it takes one itself ([[mutation]]): the pool
    * lifecycle bodies publish no version and can run for a node's whole start.
    */
  private def withCacheRecoveryIO[A](op: String)(io: IO[A]): IO[A] =
    io.onError { case t => IO(recover("withCacheRecoveryIO", op, t)) }

  /** The caches rebuilt from the store after `op` failed with `t`, and the WARN saying so. The
    * operations of [[PoolSupervisor.SecretBearingOps]] are named by class and SQLState only (Phase
    * C review C-m4): their failure's message can quote the row they wrote, a secret included.
    */
  private def recover(wrapper: String, op: String, t: Throwable): Unit =
    try restore()
    catch
      case rebuildError: Throwable =>
        logger.error(
          s"$wrapper[$op]: cache rebuild after failed mutation also failed: " +
            s"${rebuildError.getMessage}",
          rebuildError
        )
    val why =
      if PoolSupervisor.SecretBearingOps.contains(op) then
        ai.starlake.quack.edge.authz.FailureText.of(t)
      else t.getMessage
    logger.warn(s"$wrapper[$op]: mutation failed, caches rebuilt from store: $why")

  /** Initialize the DuckLake catalog for every `kind=ducklake` tenant-db that needs it, one
    * controlled session per tenant-db so concurrent node ATTACHes don't race on the
    * `ducklake_metadata` CREATE TABLE: [[planDuckLakeInit]], then [[runPlannedDuckLakeInit]].
    * Idempotent. Runs after [[restore]] (tenant-dbs cache populated). [[reconcile]] holds back the
    * pools of each planned database until its own init was attempted, so nodes find a ready catalog
    * while other databases are reconciled meanwhile; the YAML import path persists tenant-dbs
    * without per-row bootstrap.
    */
  def ensureDuckLakeInitialized(): IO[Unit] =
    planDuckLakeInit() *> runPlannedDuckLakeInit(inTerm = () => true)

  /** Plans a DuckLake init pass: every DuckLake tenant-db a node may serve, except one this process
    * already initialized with the same input ([[duckLakeInitializedAs]]) whose init has not failed,
    * timed out or been refused since. Ordered by name. Until [[runPlannedDuckLakeInit]] has
    * attempted a planned database, [[reconcile]] holds back its pools and
    * [[retryPendingDuckLakeInit]] leaves it to the pass; every other database is reconciled
    * meanwhile. A plan replaces the previous one. It reads only the cache, so it is quick: the
    * leader's prerequisites end with it ([[ai.starlake.quack.boot.LeaderDuties]]).
    */
  def planDuckLakeInit(): IO[Unit] = IO.delay {
    tenantDbRowLock.synchronized {
      val owed = tenantDbs.values.toList
        .filter(td => needsDuckLakeInit(td) && !initializedAsNow(td))
        .sortBy(td => (td.name, td.id))
        .map(_.id)
      replacePlan(owed)
    }
  }

  /** Attempts the planned DuckLake inits ([[planDuckLakeInit]]) one database at a time, each its
    * own blocking step, and releases each database's pools to [[reconcile]] once its own init was
    * attempted, whether it succeeded or not. Run again after a failure, it attempts only what the
    * plan still owes. `inTerm` is read before each database, and again right before each init
    * ([[initPlannedLocked]], which may have waited for [[tenantDbRowLock]]): the leader's run hands
    * its term check ([[ai.starlake.quack.boot.LeaderDuty]]), so a replica demoted during the pass
    * starts no further init and leaves the rest planned (its reconcile is closed, and the next term
    * plans again); a caller outside the leader duties hands `() => true`.
    *
    * The plan is read again before each database, so a database whose row changed while its init
    * ran, which [[initPlanned]] puts back at the end of the plan, is attempted again in the same
    * pass with its current row. Each such attempt follows a change of the row's init input, so the
    * pass does not loop on its own; `inTerm` still ends it.
    */
  def runPlannedDuckLakeInit(inTerm: () => Boolean): IO[Unit] =
    IO.defer(plannedDuckLakeInit.get() match
      case Nil             => IO.unit
      case ids @ (id :: _) =>
        if inTerm() then IO.blocking(initPlanned(id, inTerm)) *> runPlannedDuckLakeInit(inTerm)
        else
          IO.delay(
            logger.info(
              s"ha: the leadership term ended; the DuckLake init pass stops with ${ids.size} " +
                "database(s) not attempted"
            )
          ))

  /** The tenant-db ids the current init pass still owes an attempt. */
  private[ondemand] def plannedDuckLakeInitForTest: List[String] = plannedDuckLakeInit.get()

  /** One planned database's init. Its id then leaves the plan, unless the row changed while the
    * init ran ([[initDuckLake]] dropped the outcome): the id then goes to the end of the plan, so
    * its pools stay held until an init of its current row has run. The check of the row, the record
    * of the outcome and the id's removal or move are one step under [[tenantDbRowLock]], so no row
    * change lands between them. A row deleted, or no longer one the init serves, leaves the plan
    * without an init. When recording the outcome throws, the id stays in the plan, its pools held,
    * and the exception ends the pass: the leader duties run the pass again on the next tick.
    *
    * When a retry of the same database is running (one an earlier term started:
    * [[initAttemptLocks]] is taken), this attempt does not wait for it and runs no init: in one
    * step under [[tenantDbRowLock]] the id leaves the plan and the database gets a retry hold
    * (unless its row is gone or no longer one the init serves), so its pools stay held whether or
    * not that retry has placed its own yet. The retry runs until an init of the current row has
    * run, which ends the hold; a hold left after that retry's last settle is ended by the next
    * retry's init. So a planned attempt never ends a retry's hold while that retry runs.
    *
    * `inTerm` is read again right before the init, after the row is read under [[tenantDbRowLock]]
    * (which it may have waited for): when the term ended, no init runs and the id stays planned,
    * for the next term's plan.
    */
  private def initPlanned(id: String, inTerm: () => Boolean): Unit =
    val lock = initAttemptLock(id)
    if lock.tryLock() then
      try initPlannedLocked(id, inTerm)
      finally lock.unlock()
    else
      val name = tenantDbRowLock.synchronized {
        // The hold first, then the plan entry goes: see reconcilePartition's order rule.
        val td = tenantDbs.get(id).filter(needsDuckLakeInit)
        td.foreach(_ => holdRetry(id))
        betweenHoldAndDequeueForTest(id)
        dequeuePlanned(id)
        td.map(_.name)
      }
      name.foreach(n =>
        logger.info(
          s"ensureDuckLakeInitialized: tenant-db '$n' has a DuckLake init retry running; its " +
            "pools stay held until that retry has initialized its current configuration"
        )
      )

  private def initPlannedLocked(id: String, inTerm: () => Boolean): Unit =
    val row = tenantDbRowLock.synchronized {
      val td = tenantDbs.get(id).filter(needsDuckLakeInit)
      if td.isEmpty then dequeuePlanned(id)
      td
    }
    row match
      case None => ()
      // Read again right before the init: the row lock above may have been waited for. The id
      // stays planned; the pass reads the term again and stops.
      case Some(_) if !inTerm() => ()
      case Some(td)             =>
        initDuckLake(
          td,
          "ensureDuckLakeInitialized",
          System.currentTimeMillis(),
          settled = current => if current then dequeuePlanned(id) else requeuePlanned(id)
        )
        ()

  /** A row the DuckLake init serves: a DuckLake row a node may serve (not one blocked for a local
    * path: a new catalog would record that path for good).
    */
  private def needsDuckLakeInit(td: TenantDb): Boolean =
    td.kind == TenantDbKind.DuckLake && localFilesBlock(td).isEmpty

  /** True when this process's last init of `td` succeeded with exactly the input it would hand the
    * initializer now, and no failure, lock timeout or refusal was recorded for it since.
    */
  private def initializedAsNow(td: TenantDb): Boolean =
    !dataPathBlocked.contains(td.id) && !duckLakeInitPending.contains(td.id) &&
      !duckLakeInitFailed.contains(td.id) &&
      duckLakeInitializedAs
        .get(td.id)
        .exists(done => Try(PoolSupervisor.initDigest(initInputOf(td))).toOption.contains(done))

  /** What [[initDuckLake]] hands the DuckLake initializer for `td`: its effective metastore, its
    * encryption flag and whether its catalog is on the default server. The init-once key is built
    * from exactly this, so any change that would change the init runs it again.
    */
  private def initInputOf(td: TenantDb): PoolSupervisor.InitInput =
    PoolSupervisor.InitInput(
      effectiveMetastoreFor(td),
      td.encrypted,
      TenantDb.onDefaultServer(td.metastore, defaultMetastore) &&
        !TenantDb.opensExistingCatalog(td)
    )

  /** Re-run the DuckLake init of every tenant-db whose last one hit a catalog lock timeout (see
    * [[duckLakeInitPending]]). Run by [[reconcileLoop]] before each pass, behind the same leader
    * gate as reconcile, and handed that `gate`, which it reads again before each attempt; a no-op
    * when nothing is pending.
    */
  def retryPendingDuckLakeInit(gate: () => Boolean): IO[Unit] =
    IO.blocking(retryPendingDuckLakeInitAt(System.currentTimeMillis(), gate))

  /** [[retryPendingDuckLakeInit]] at `nowMs`: every lock-timed-out init, every failed one
    * ([[duckLakeInitFailed]]) whose delay has passed and every retry that has not settled
    * ([[retryingDuckLakeInit]]), except those the current pass still owes
    * ([[plannedDuckLakeInit]]), which it attempts itself. Each one is [[retryCurrent]].
    */
  private[ondemand] def retryPendingDuckLakeInitAt(nowMs: Long, gate: () => Boolean): Unit =
    val planned = plannedDuckLakeInit.get().toSet
    val due     = duckLakeInitPending.keys.toList ++
      duckLakeInitFailed.collect { case (id, f) if f.nextAttemptMs <= nowMs => id } ++
      retryingDuckLakeInit.keys.toList
    due.distinct.filterNot(planned).foreach(retryCurrent(_, nowMs, gate))

  /** One database's retry, held ([[retryingDuckLakeInit]]) from before its init starts until an
    * init of its row's current input has run. A row deleted, or no longer one the init serves (its
    * path became local with local files off, say), is not initialized: its pending mark, failure
    * and hold go. A retry whose row changed while it ran records nothing ([[initDuckLake]]) and
    * runs again at once with the current row, as many times as the row changes, so the database is
    * never left to a later call (or stranded once the term's init pass has finished) with its pools
    * released on a configuration no init has seen. When recording an outcome throws, the hold stays
    * and the exception propagates: the reconcile loop's next pass retries it.
    *
    * `gate` (the reconcile loop's leader gate) is read before each attempt, again once the attempt
    * holds the database's attempt lock (it may have waited for another attempt there), and again
    * right before the init, after the row is read under [[tenantDbRowLock]] (which it may have
    * waited for too): a replica that may no longer lead runs no catalog operation, and leaves what
    * is still owed (the hold, the pending mark or failure) as it is, to the next call its gate
    * opens or to the next term's planned pass. Each attempt waits for any other attempt for the
    * same database to end ([[initAttemptLocks]]).
    */
  @scala.annotation.tailrec
  private def retryCurrent(id: String, nowMs: Long, gate: () => Boolean): Unit =
    val rerun =
      if !gate() then leftOwed(id)
      else
        withInitAttempt(id) {
          if !gate() then leftOwed(id)
          else
            val row = tenantDbRowLock.synchronized {
              val td = tenantDbs.get(id).filter(needsDuckLakeInit)
              if td.isEmpty then
                duckLakeInitPending.remove(id)
                duckLakeInitFailed.remove(id)
                releaseRetry(id)
              else holdRetry(id)
              td
            }
            row match
              case None => false
              // Read again right before the init: the row lock above may have been waited for.
              case Some(_) if !gate() => leftOwed(id)
              case Some(td)           =>
                !initDuckLake(td, "retryPendingDuckLakeInit", nowMs, settled = _ => ())
        }
    if rerun then retryCurrent(id, nowMs, gate)

  /** A retry its gate stopped: nothing changes, and no further round runs (false). */
  private def leftOwed(id: String): Boolean =
    if retryingDuckLakeInit.contains(id) then
      logger.info(
        s"retryPendingDuckLakeInit: this replica may no longer lead; tenant-db " +
          s"'${tenantDbs.get(id).map(_.name).getOrElse(id)}' stays owed a DuckLake init of its " +
          "current configuration, its pools held"
      )
    false

  /** Records a failed DuckLake init of `td` (see [[duckLakeInitFailed]]) and logs it at ERROR, the
    * default level, when its message is new: a repeat of the same failure stays quiet.
    */
  private def recordInitFailure(td: TenantDb, ctx: String, t: Throwable, nowMs: Long): Unit =
    // The first line only: DuckDB's errors go on with lists ("Candidate extensions: ...") that
    // would break the banner's one-line `why`.
    val first =
      Option(t.getMessage).map(_.linesIterator.nextOption().getOrElse("").trim).getOrElse("")
    val message = s"${t.getClass.getSimpleName}: $first"
    val failure = PoolSupervisor.InitFailure.next(duckLakeInitFailed.get(td.id), message, nowMs)
    duckLakeInitFailed.put(td.id, failure)
    if failure.repeats == 0 then
      logger.error(
        s"$ctx: '${td.name}' DuckLake pre-init failed ($message). Its nodes attach the catalog " +
          "as it is, unmigrated and unchecked, until an init succeeds; retried before reconcile " +
          s"passes, next in ${failure.delayMs / 1000}s."
      )

  /** `td`'s init input as [[initDuckLake]] compares it: the digest, or None when the input cannot
    * be built.
    */
  private def initDigestOf(td: TenantDb): Option[String] =
    Try(PoolSupervisor.initDigest(initInputOf(td))).toOption

  /** One tenant-db's DuckLake init with its outcome recorded. The init's own failure never throws:
    * one bad tenant-db must not abort the loop over the others, nor boot.
    *
    * The outcome (success, block, lock timeout, failure) is recorded only when the row this process
    * holds for `td.id` still has the input the init ran with (compared by
    * [[PoolSupervisor.initDigest]], under [[tenantDbRowLock]]). An init that finished for an
    * earlier row (its data path moved while it ran, say) records nothing: neither a success that
    * would clear the newer row's hold or block, nor a block, a pending mark or a failure that would
    * hold back the newer row. False then, so the caller attempts the current row again.
    *
    * `settled` is the caller's part of the same step: run under [[tenantDbRowLock]] right after the
    * check and the record, with whether the row still has the input the init ran with (read again
    * after the record), so a caller's plan or hold moves with the outcome and no row change lands
    * in between. An init of the current input ends the database's retry hold
    * ([[retryingDuckLakeInit]]). When the record throws, neither runs and the exception propagates.
    */
  private def initDuckLake(
      td: TenantDb,
      ctx: String,
      nowMs: Long,
      settled: Boolean => Unit
  ): Boolean =
    duckLakeInitializedAs.remove(td.id)
    val ran                = initDigestOf(td)
    def isCurrent: Boolean =
      tenantDbs.get(td.id).filter(needsDuckLakeInit).map(initDigestOf).contains(ran)
    def settle(record: => Unit): Boolean =
      val current = tenantDbRowLock.synchronized {
        val ranOnCurrent = isCurrent
        if ranOnCurrent then
          record
          afterInitRecordForTest(td.id)
        // Read again, by the row as it stands at the step's end. No record writes a cached row,
        // so this differs from `ranOnCurrent` only if a record changed the row (as the test
        // seam can); the outcome is then recorded and the database stays owed its current row.
        val stillCurrent = ranOnCurrent && isCurrent
        if stillCurrent then releaseRetry(td.id)
        settled(stillCurrent)
        (ranOnCurrent, stillCurrent)
      }
      current match
        case (_, true)     => ()
        case (true, false) =>
          logger.info(
            s"$ctx: tenant-db '${td.name}' changed as its DuckLake init's outcome was recorded; " +
              "that outcome stays recorded and the database stays owed an init of its current " +
              "configuration"
          )
        case (false, _) =>
          logger.info(
            s"$ctx: tenant-db '${td.name}' changed while its DuckLake init ran; that init's " +
              "outcome is dropped and the database stays owed an init of its current configuration"
          )
      current._2
    // The init alone is guarded, so that nothing a record does is ever read as the init's failure.
    val outcome: Either[Throwable, PoolSupervisor.InitInput] =
      try
        val input = initInputOf(td)
        duckLakeInitializer(input.metastore, input.encrypted, input.onDefaultServer)
        Right(input)
      catch case t: Throwable => Left(t)
    outcome match
      case Right(_) =>
        settle {
          dataPathBlocked.remove(td.id)
          duckLakeInitPending.remove(td.id)
          duckLakeInitFailed.remove(td.id)
          // The digest computed before the init, never recomputed here: a record must not throw.
          // With none, the row is not remembered as initialized and the next term plans it again.
          ran.foreach(d => duckLakeInitializedAs.put(td.id, d))
        }
      case Left(t: DuckLakeInitializer.PreInitMismatchException) =>
        // Not transient: every future node spawn hits the same DuckDB DATA_PATH or encryption
        // error, so log loudly and block this tenant-db's pools from reconcile()'s spawns (see
        // isDataPathBlocked). The boot banner and the pool status report it too.
        val block = t match
          case m: DuckLakeInitializer.DataPathMismatchException
              if m.effective.nonEmpty && m.recorded.nonEmpty =>
            PoolSupervisor.dataPathBlockReason(
              td,
              tenants.get(td.tenantId).map(_.id).getOrElse(td.tenantId),
              defaultMetastore.getOrElse("dataPath", ""),
              m.effective,
              m.recorded
            )
          case m: DuckLakeInitializer.MissingCatalogException =>
            PoolSupervisor.BlockReason(m.message, Nil, Some(m.forTenant))
          case m: DuckLakeInitializer.SharedDataPathException =>
            PoolSupervisor.BlockReason(m.message, List(m.fix), Some(m.forTenant))
          case other => PoolSupervisor.BlockReason(other.getMessage, Nil)
        settle {
          dataPathBlocked.put(td.id, block)
          logger.error(s"$ctx: '${td.name}' pools not started: ${block.sentence}")
        }
      case Left(t: DuckLakeInitializer.CatalogLockTimeoutException) =>
        // Transient: the lock holder is a read or a transaction that ends. Retry later rather than
        // block anything; the bounded wait already happened inside the initializer.
        settle {
          duckLakeInitPending.put(td.id, t.getMessage)
          duckLakeInitFailed.remove(td.id)
          logger.warn(s"$ctx: tenant-db '${td.name}': ${t.getMessage}")
        }
      case Left(t) =>
        // A node spawn creates a catalog that does not exist yet, but never migrates one, and runs
        // none of the guards: reported and retried rather than left at a WARN the default log
        // level hides. The failure's own delay governs the retry from now on, so a pending mark
        // left by an earlier attempt goes.
        settle {
          duckLakeInitPending.remove(td.id)
          recordInitFailure(td, ctx, t, nowMs)
        }

  /** One reconcile pass's pools: `blocked` (their database is blocked, [[isDataPathBlocked]] as
    * `blockedNow` reads it), `waiting` (their database's DuckLake init is still owed by the current
    * pass, [[plannedDuckLakeInit]], or by a retry, [[retryingDuckLakeInit]]) and `runnable` (the
    * rest).
    *
    * The plan and the retry holds are read FIRST, before any block. An init writes its block
    * ([[initDuckLake]]) before its id leaves the plan ([[initPlanned]]) or its hold, so a database
    * read as still owed is held, and one read as no longer owed has its block, if any, already
    * written when the block is read. Read the other way round, a pass could read a database as
    * unblocked, its init could then block it and leave the plan, and the pass would start the pools
    * of a database refused for good (an encryption mismatch attaches silently).
    *
    * The plan is read before the holds, and neither read takes [[tenantDbRowLock]]. So the one move
    * between them, from the plan to a hold ([[initPlanned]] leaving a database to a running retry),
    * places the hold before the plan entry goes: a pass that read the entry holds the pools, and
    * one that did not reads the holds after the hold was placed. Removed first, a pass reading
    * between the two writes would see neither and start the pools. No step may move a database from
    * a hold to the plan: whatever the order of its two writes, a pass could read the plan before
    * the entry is placed and the holds after the hold is gone, and see neither.
    */
  private[ondemand] def reconcilePartition(
      blockedNow: PoolKey => Boolean
  ): PoolSupervisor.ReconcilePartition =
    val owedInit             = plannedDuckLakeInit.get().toSet ++ retryingDuckLakeInit.keySet
    val (blocked, unblocked) = pools.toList.partition { case (key, _) => blockedNow(key) }
    val (waiting, runnable)  = unblocked.partition { case (key, _) =>
      owedInit.nonEmpty && tenantDbIdOf(key).exists(owedInit)
    }
    PoolSupervisor.ReconcilePartition(blocked, waiting, runnable)

  /** Removes the nodes of releases that are gone ([[ControlPlaneStore.goneReleaseNodes]]), under
    * each pool's lock. It stops no pod: a row with no server goes only once the runtime finds no
    * pod of its name ([[QuackBackend.removeAbsent]]), and a fleet node's claim and row go together,
    * only if it is still gone then ([[ControlPlaneStore.removeGoneServerNode]]). A node that could
    * not be removed keeps its row and is tried again next pass. Never fails: a pool's failure holds
    * back no other pool, nor the reconcile.
    */
  private def removeGoneReleaseNodes(): IO[Unit] =
    val goneNodes =
      IO.blocking(store.goneReleaseNodes(backend.serverDeadAfterSec))
    goneNodes
      .flatMap(_.groupMap(_._1)(_._3).toList.traverse_ { (key, candidates) =>
        lockFor(key, PoolSupervisor.OnBusy.Skip("release-cleanup")) {
          // Read again before each node: its release may be back, after the lock wait or the removal
          // of the node before, or a teardown may have taken the rows meanwhile.
          candidates.traverse_(candidate =>
            goneNodes.flatMap(
              _.find((pool, _, n) => pool == key && n.nodeId == candidate.nodeId)
                .traverse_((_, owner, n) => removeGoneReleaseNode(key, owner, n))
            )
          )
        }.recover { case _: PoolSupervisor.PoolBusy => () }
          .handleErrorWith(t =>
            IO.delay(
              logger
                .warn(s"reconcile: removing gone releases' nodes of $key failed: ${t.getMessage}")
            )
          )
      })
      .handleErrorWith(t =>
        IO.delay(logger.warn(s"reconcile: reading gone releases' nodes failed: ${t.getMessage}"))
      )

  private def removeGoneReleaseNode(key: PoolKey, owner: Option[Int], n: RunningNode): IO[Unit] =
    n.serverName
      .fold(
        backend
          .removeAbsent(key, n.nodeId)
          .flatTap(absent => IO.whenA(absent)(IO.blocking(store.deleteNode(n.nodeId))))
      )(_ => IO.blocking(store.removeGoneServerNode(n.nodeId, backend.serverDeadAfterSec)))
      .flatMap(removed =>
        IO.whenA(removed)(IO.delay {
          events.emit(
            ManagerEvent
              .NodeStopped(key.tenant, key.tenantDb, key.pool, n.nodeId, "release-gone")
          )
          tracker.remove(n.nodeId)
          logger.warn(
            s"reconcile: removed $key/${n.nodeId}: no manager of its release (node protocol " +
              s"${owner.fold("unknown")(_.toString)}) runs it any more"
          )
        })
      )
      .handleErrorWith(t =>
        IO.delay(
          logger.warn(
            s"reconcile: $key/${n.nodeId} of a gone release could not be removed, retried next " +
              s"pass: ${t.getMessage}"
          )
        )
      )

  /** Re-check every persisted node; respawn dead ones. Pools are repaired side by side, at most
    * [[PoolSupervisor.MaxInParallel]] at a time, and the pass ends once every pool's has.
    */
  def reconcile(): IO[Unit] =
    removeGoneReleaseNodes() *>
      backend
        .releaseAbandonedClaims()
        .handleErrorWith(t =>
          IO.delay(logger.warn(s"reconcile: releasing abandoned claims failed: ${t.getMessage}"))
        ) *>
      reconcileOwnNodes()

  private def reconcileOwnNodes(): IO[Unit] = IO.defer {
    // A dataPath-blocked tenant-db must not have its pools' spawns retried every pass (that
    // reproduces the per-node DATA_PATH noise this guard eliminates). Skip those pools; the guard
    // only re-runs at boot/create/update, never per tick. The pools of a database the current
    // DuckLake init pass has not reached yet wait for it (a dataPath or encryption refusal would
    // block them); every other pool is reconciled now.
    val PoolSupervisor.ReconcilePartition(blocked, waiting, runnable) =
      reconcilePartition(isDataPathBlocked)
    val waitLog = waiting
      .groupBy { case (key, _) => key.tenantDb }
      .toList
      .foldLeft(IO.unit) { case (acc, (tenantDbName, ps)) =>
        acc *> IO.delay(
          logger.info(
            s"reconcile: holding ${ps.size} pool(s) of tenant-db '$tenantDbName' until its " +
              "DuckLake init has run"
          )
        )
      }
    val skipLog = blocked
      .groupBy { case (key, _) => key.tenantDb }
      .toList
      .foldLeft(IO.unit) { case (acc, (tenantDbName, ps)) =>
        acc *> IO.delay(
          logger.warn(
            s"reconcile: skipping ${ps.size} pool(s) of tenant-db '$tenantDbName': " +
              "its database is blocked; see the boot banner or the pool's statusDetail"
          )
        )
      }
    IO.delay(
      logger.info(
        s"reconcile: checking ${runnable.size} pool(s), " +
          s"${runnable.map(_._2.nodes.size).sum} node(s)"
      )
    ) *> skipLog *> waitLog *>
      backend.reservePorts(pools.values.toList.flatMap(_.nodes)).handleErrorWith { t =>
        IO.delay(logger.warn(s"reconcile: reserving leftover node ports failed: ${t.getMessage}"))
      } *>
      // Side by side, at most MaxInParallel pools at a time: a pool whose repair is stuck (a node
      // start that waits its whole timeout) holds one place, not the pass. Each pool's failure is
      // its own, as before.
      needingRepair(runnable).flatMap { repair =>
        PoolSupervisor.boundedParallel(PoolSupervisor.MaxInParallel)(repair) { (key, state) =>
          reconcilePool(key, state).void.handleErrorWith(reportReconcileFailure(key, _))
        }
      }
  }

  /** The pools of `runnable` this pass repairs under their lock: all but those whose node rows
    * agree with their stored target and with the backend's listing ([[agrees]]), both read once,
    * before any lock, the listing first: a backend with none, as the local one, costs no read of
    * the store. For such a pool the full repair would read the same rows, find every node live
    * where its row says, adopt each where it runs (which does nothing on a backend that answers a
    * listing, [[QuackBackend.liveListing]]), start nothing and change nothing; it would also end
    * the pool's record of nodes kept on a dead server, of a failed repair and of skips of its lock,
    * which is done here. When the store or the backend cannot answer, every pool is repaired as
    * before.
    */
  private def needingRepair(
      runnable: List[(PoolKey, PoolState)]
  ): IO[List[(PoolKey, PoolState)]] =
    backend
      .liveListing()
      .flatMap {
        case None          => IO.pure(None)
        case Some(listing) => IO.blocking(store.reconcileView()).map(_.map(view => (view, listing)))
      }
      .attempt
      .flatMap {
        case Right(Some((view, listing))) =>
          val (healthy, rest) = runnable.partition((key, _) => agrees(key, view, listing))
          IO.delay {
            healthy.foreach { (key, _) =>
              strandedNodes.remove(key)
              reconcileFailures.remove(key)
              leaderSkips.remove((PoolSupervisor.ReconcileDuty, key))
            }
            rest
          }
        case Right(_) => IO.pure(runnable)
        case Left(t)  =>
          IO.delay(
            logger.warn(
              s"reconcile: reading every pool's nodes at once failed: ${t.getMessage}; " +
                "repairing each pool under its lock"
            )
          ).as(runnable)
      }

  /** Whether `key`'s pool needs nothing of this pass: its tenant enabled, the pool not suspended,
    * node rows that fill its stored target slot for slot, none carrying a pid (whose liveness is
    * the process's, not the listing's), each node live in `listing` where its row says, and no
    * other node of the pool live there ([[stopUnrecorded]]).
    */
  private def agrees(
      key: PoolKey,
      view: ReconcileView,
      listing: QuackBackend.LiveListing
  ): Boolean =
    !backend.recordsPids && !tenantDisabled(key.tenant) && pools.get(key).exists(!_.suspended) &&
      poolIdByKey.get(key).exists { pid =>
        view.targets.get(pid).exists { target =>
          val rows = view.nodes.getOrElse(pid, Nil)
          rows.nonEmpty && rows.size == target.total && rows.forall(_.pid.isEmpty) &&
          missingSlots(key, target, rows).isEmpty && {
            val live = listing.live(key)
            live == rows.map(_.nodeId).toSet && rows.forall(listing.atRecorded)
          }
        }
      }

  /** The last failure each pool's reconcile reported, so a pool that keeps failing the same way
    * logs it at ERROR once, then at INFO each pass, until it heals or fails otherwise.
    */
  private val reconcileFailures = TrieMap.empty[PoolKey, String]

  /** One pool's failed reconcile ends that pool's pass only: every other pool is still reconciled,
    * and a boot's reconcile, which runs before the REST server binds, does not stop the manager.
    * Logged at ERROR (the default level) when new, as nothing else says a pool cannot heal; the
    * next pass tries again.
    */
  private def reportReconcileFailure(key: PoolKey, t: Throwable): IO[Unit] = IO.delay {
    val reason = Option(t.getMessage).filter(_.nonEmpty).getOrElse(t.getClass.getName)
    val msg    = s"reconcile: $key could not be reconciled, retried next pass: $reason"
    if reconcileFailures.put(key, reason).contains(reason) then logger.info(msg)
    else logger.error(msg, t)
  }

  /** Run [[reconcile]] forever, sleeping `interval` between passes, so a node that dies while the
    * manager is up is respawned on the next tick. A throwing tick is logged and swallowed so one
    * bad pass doesn't kill the loop. Started as a cancelable fiber by `Main`; cancellation is
    * normal shutdown. Drained pools (zero distribution) are left alone. Each pass first retries the
    * DuckLake inits a catalog lock timeout left pending ([[retryPendingDuckLakeInit]]). `gate` is
    * read at the start of each pass, not once, so an HA replica starts reconciling on the first
    * tick after it may lead and stops on the first tick after it may not.
    */
  def reconcileLoop(
      interval: scala.concurrent.duration.FiniteDuration,
      gate: () => Boolean = () => true
  ): IO[Unit] =
    (IO
      .defer(if gate() then retryPendingDuckLakeInit(gate) *> reconcile() else IO.unit)
      .handleErrorWith { t =>
        IO.delay(logger.warn(s"reconcile loop: pass failed, continuing: ${t.getMessage}"))
      } *> IO.sleep(interval)).foreverM.void

  /** A pool whose lock another holder has (a teardown draining it) is skipped this pass: the next
    * pass takes it again ([[lockFor]]).
    */
  private def reconcilePool(key: PoolKey, state: PoolState): IO[PoolState] =
    lockFor(key, PoolSupervisor.OnBusy.Skip(PoolSupervisor.ReconcileDuty)) {
      reconcilePoolUnlocked(key, state)
    }.flatTap(_ => IO.delay(reconcileFailures.remove(key)).void)
      .recover { case _: PoolSupervisor.PoolBusy => state }

  /** Consecutive skips per (leader duty, pool), for [[lockFor]]'s bound. */
  private val leaderSkips = TrieMap.empty[(String, PoolKey), Int]

  /** Take the pool's lock for a mutation. `Wait` queues for it, as every user-initiated mutation
    * does. `Skip(duty)` is a leader duty's: it tries the lock and, when another holder has it,
    * raises [[PoolSupervisor.PoolBusy]] at once without running `io`, so a teardown draining one
    * pool (up to the drain timeout) does not hold up the duty's pass over every other pool. After
    * [[PoolSupervisor.MaxLeaderSkips]] consecutive skips of the same pool the duty queues for it
    * instead, so a pool drained back to back is not skipped forever: it waits at most one drain
    * then.
    */
  private def lockFor[A](key: PoolKey, onBusy: PoolSupervisor.OnBusy)(io: IO[A]): IO[A] =
    onBusy match
      case PoolSupervisor.OnBusy.Wait       => locks.withLock(key)(io)
      case PoolSupervisor.OnBusy.Skip(duty) =>
        IO.defer {
          val streak = (duty, key)
          if leaderSkips.getOrElse(streak, 0) >= PoolSupervisor.MaxLeaderSkips then
            IO(
              logger.info(
                s"$duty: $key skipped ${PoolSupervisor.MaxLeaderSkips} times in a row; " +
                  "waiting for its lock"
              )
            ) *> locks.withLock(key)(io).guarantee(IO(leaderSkips.remove(streak)).void)
          else
            locks.tryWithLock(key)(io).flatMap {
              case Some(a) => IO(leaderSkips.remove(streak)).as(a)
              case None    =>
                IO {
                  val n = leaderSkips.updateWith(streak)(c => Some(c.getOrElse(0) + 1))
                  logger.info(s"$duty: $key is busy (skip ${n.getOrElse(1)}); retried next tick")
                } *> IO.raiseError(new PoolSupervisor.PoolBusy(key, duty))
            }
        }

  private def reconcilePoolUnlocked(key: PoolKey, state: PoolState): IO[PoolState] =
    // Refresh BOTH halves of the pool's state INSIDE the advisory lock so a second lock holder acts
    // on the first holder's committed writes, not the pre-lock PoolState the fold captured:
    //   1. the in-memory PoolState (suspend/resume mutate `pools` under the same lock) -- acting on
    //      the captured `state` could let the heal arm below drain a pool that resumed between the
    //      pass snapshot and this pool's turn, on its stale suspended=true;
    //   2. the persisted node rows, on top of that fresh state.
    // Deferred via IO.blocking so the reads run when withLock's bracket executes (after the lock is
    // acquired), not at IO-construction time. A pool this replica no longer lists, or whose row the
    // store no longer holds, was deleted since the pass began, here or by a peer: `state` must not
    // start it again. Nodes no row lists fall back to the cached ones.
    IO.blocking {
      pools.get(key).flatMap(lockedState(key, _))
    }.flatMap {
      case None =>
        IO.delay(logger.info(s"reconcile: $key was deleted meanwhile; nothing to repair")).as(state)
      case Some(fresh) =>
        stopUnrecorded(
          key,
          backend.liveNodeIds(key),
          fresh.nodes,
          "reconcile-stray"
        ) *> reconcilePoolUnlockedWith(key, fresh)
    }

  /** Stops every node of `key`'s pool that is in `running` and none of `known`, its node rows read
    * under the lock and the nodes this replica caches: a manager killed while it started the pool's
    * nodes left it. Nothing else would ever stop it, and on Kubernetes its pod keeps the name, so a
    * start of the same slot fails for good. A node is started and its row written under the pool's
    * lock, so to whoever holds that lock a node without a row is no start under way. Call it there
    * only. One whose row is another pool's is left alone: pools whose names read alike once shared
    * an id.
    *
    * Does nothing when the backend cannot list what runs (the local one, whose own sweeps find a
    * left process, or a failed listing), or when this replica knows no row for the pool. A
    * maintenance or a merge node, which never has a row, runs under a pool key of its own.
    */
  private def stopUnrecorded(
      key: PoolKey,
      running: IO[Option[Set[String]]],
      known: List[RunningNode],
      reason: String
  ): IO[Unit] =
    if poolId(key).isEmpty then IO.unit
    else
      running
        .map(live => (live.getOrElse(Set.empty) -- known.map(_.nodeId)).toList.sorted)
        .flatMap(ids =>
          if ids.isEmpty then IO.pure(Nil) else IO.blocking(ids.filterNot(store.nodeExists))
        )
        .flatMap { left =>
          if left.isEmpty then IO.unit
          else
            IO.delay(
              logger.warn(
                s"$key: stopping ${left.size} node(s) that no row records, left by a start that was " +
                  s"cut short: ${left.mkString(", ")}"
              )
            ) *> PoolSupervisor.boundedParallel(PoolSupervisor.MaxInParallel)(left)(
              stopNodeBestEffort(key, _, reason)
            )
        }

  /** `current`, the cached state of `key`'s pool, with the node rows and the target the store holds
    * now, or None when the store no longer holds the pool's row. Reads the store: call it under the
    * pool's lock, in a blocking context.
    */
  private def lockedState(key: PoolKey, current: PoolState): Option[PoolState] =
    poolId(key) match
      case None      => Some(current)
      case Some(pid) =>
        val rows      = store.listNodes(pid)
        val withNodes = if rows.nonEmpty then current.copy(nodes = rows) else current
        poolRows.get(pid).map(_.tenantDbId) match
          case None             => Some(withNodes)
          case Some(tenantDbId) =>
            // The distribution rides the in-memory `pools` cache, which can lag the persisted row
            // (stale-low on a peer replica's fresh scale-up, or after a restore race). A too-small
            // cached distribution makes the heal below compute a too-small target, pruning a dead
            // row the true target would have respawned instead: the row's own is taken.
            store
              .listPools(tenantDbId)
              .find(_.id == pid)
              .map(row => withNodes.copy(distribution = row.distribution))

  /** The tenant-db's CURRENT federation blob, or `None` when one could not be produced - the caller
    * then keeps its last-known-good value rather than spawning without federation.
    *
    * Mirrors `restore()`'s `resolvedBlobFor` (the `federatedTenantDbIds` pre-filter, the
    * [[blobResolveTimeout]] bound, the ERROR-level log because the default logback root level is
    * ERROR) with one deliberate difference: a tenant-db the filter reports as NOT federated
    * resolves to `Some("")`, not to "could not resolve". That answer is authoritative - the store
    * says there are no enabled sources, which is exactly the empty blob
    * `FederationBlobBuilder.assemble` would return - and it is what makes DELETING the last
    * federated source take effect on the next spawn instead of pinning its ATTACH forever.
    *
    * Stays in IO rather than borrowing restore()'s `unsafeRunSync` bridge: every caller here is
    * already in an IO chain.
    */
  private def freshFederationBlob(tenantDbId: String, ctx: String): IO[Option[String]] =
    IO.blocking(federatedTenantDbIds())
      .handleErrorWith { e =>
        IO.delay(
          logger.warn(
            s"$ctx: federatedTenantDbIds() failed: ${e.getMessage}; resolving the federation " +
              "blob for this tenant-db anyway"
          )
        ).as(None)
      }
      .flatMap { fedTds =>
        if fedTds.exists(!_.contains(tenantDbId)) then
          IO.delay(federationFailed.remove(tenantDbId)).as(Some(""))
        else
          federationBlobOf(tenantDbId).timeout(blobResolveTimeout).attempt.flatMap {
            case Right(blobOpt) =>
              IO.delay(federationFailed.remove(tenantDbId)).as(Some(blobOpt.getOrElse("")))
            case Left(e) =>
              val bound = e match
                case _: java.util.concurrent.TimeoutException => s" (bound: $blobResolveTimeout)"
                case _                                        => ""
              IO.delay(federationFailed.put(tenantDbId, s"${e.getMessage}$bound")) *>
                IO.delay(
                  logger.error(
                    s"$ctx: federation blob resolution failed$bound: ${e.getMessage}; spawning " +
                      "with this pool's last-known-good federation blob, which may predate the " +
                      "most recent federated-source edit (one bad source fails the whole blob)"
                  )
                ).as(None)
          }
      }

  /** `state` with its federation blob re-resolved from the store, for a spawn about to happen.
    *
    * [[PoolState.extraSetupSql]] is a CACHE of a derived value: `createPool` fills it and only
    * `restore()` refreshes it. A federated source created, edited, disabled or deleted after a
    * pool's nodes first spawned therefore never reached a node respawned from that cached state -
    * manual restart, reconcile respawn, scale-up addition, resume - until a full manager boot. That
    * contradicted the documented contract ("edits take effect on the next spawn"), and it is
    * silent: with no blob a `sql` source is simply absent, no error anywhere.
    *
    * Re-resolving at the moment of use (rather than invalidating this cache when a federation
    * mutation commits) also covers an HA replica that missed the mutation: federation writes do
    * send `qod_topology` (`FederatedSourceHandlers`), but a NOTIFY can be missed and a restore
    * skipped under the versions lock, and the fresh read does not depend on either.
    *
    * Fallback direction is deliberate: on ANY failure to produce a fresh blob the node spawns with
    * the last-known-good one, never with an empty one - a default that silently disables federation
    * is worse than running one commit behind. See [[freshFederationBlob]].
    */
  private def stateWithFreshBlob(key: PoolKey, state: PoolState): IO[PoolState] =
    poolIdByKey.get(key).flatMap(poolRows.get).map(_.tenantDbId) match
      case None =>
        IO.delay(
          logger.warn(
            s"$key: no pool row to resolve a tenant-db id from (control-plane out of sync); " +
              "spawning with this pool's last-known-good federation blob"
          )
        ).as(state)
      case Some(tenantDbId) =>
        freshFederationBlob(tenantDbId, s"spawn $key").map {
          case Some(fresh) => state.copy(extraSetupSql = fresh)
          case None        => state
        }

  /** The full NodeSpec for one slot of a pool, from its PoolState. Shared by every spawn path
    * (createPool, scaleUnlocked, spawnFromDistribution, respawn) so the contract can't drift.
    *
    * `state.extraSetupSql` is taken as authoritative here. Every path that spawns from a CACHED
    * PoolState must therefore put it through [[stateWithFreshBlob]] first; `createPool` is the one
    * exception, having just resolved the blob itself. A new spawn path that forgets this
    * reintroduces the stale-federation-blob defect [[stateWithFreshBlob]] documents.
    */
  private def specFromState(
      key: PoolKey,
      state: PoolState,
      nodeId: String,
      role: ai.starlake.quack.model.Role,
      placement: NodePlacement,
      maxConcurrent: Int
  ): NodeSpec =
    NodeSpec(
      poolKey = key,
      nodeId = nodeId,
      role = role,
      metastore = state.metastore,
      s3 = state.s3,
      maxConcurrent = maxConcurrent,
      kindWire = state.kindWire,
      extraSetupSql = state.extraSetupSql,
      tenantDbInitSql = state.dbInitSql,
      tenantDbInitTrusted = state.dbInitSqlTrusted,
      tenantPoolInitSql = state.initSql,
      tenantPoolInitTrusted = state.initSqlTrusted,
      objectStoreSql = ObjectStoreSecret.sql(
        state.s3,
        state.metastore.getOrElse("dataPath", ""),
        state.kindWire
      ),
      placement = placement,
      cpu = Option(state.cpu).filter(_.nonEmpty),
      memory = Option(state.memory).filter(_.nonEmpty),
      podTemplateYaml = Option(state.podTemplateYaml).filter(_.nonEmpty)
    )

  /** Starts `specs` of `key`, at most [[PoolSupervisor.MaxInParallel]] at a time, and hands `up`
    * each node that started, with its position in `specs`, as soon as it is up.
    *
    * First, for each slot in turn, `before`, then the start's ordered part
    * ([[QuackBackend.claimStart]]): on the fleet the claim, as which server a slot gets depends on
    * the claims before it. A [[NoFreeServer]] goes to `missed` with the slot's position, and the
    * slots after it are claimed as before. Then the rest of each start runs, side by side.
    *
    * `up` runs in the same uncancelable step as the end of its start, so a node that started is
    * never lost to a cancellation: `up` records it or stops it. A start that fails, an `up` that
    * fails, or a cancellation of the caller, cancels the starts still running and waits for them,
    * releases every ordered part whose start did not run or did not succeed, then propagates. When
    * several starts or `up`s fail, the error raised is that of the lowest position that failed.
    */
  private def startNodes(
      key: PoolKey,
      specs: List[NodeSpec],
      before: (Int, NodeSpec) => IO[Unit],
      missed: (Int, NoFreeServer) => IO[Unit],
      up: (Int, RunningNode) => IO[Unit]
  ): IO[Unit] =
    (
      Ref.of[IO, Map[Int, QuackBackend.ClaimedStart]](Map.empty),
      Ref.of[IO, Map[Int, Throwable]](Map.empty)
    ).flatMapN { (open, failed) =>
      def take(i: Int): IO[Option[QuackBackend.ClaimedStart]] =
        open.modify(m => (m - i, m.get(i)))
      val releaseOpen: IO[Unit] =
        open.getAndSet(Map.empty).flatMap(_.toList.sortBy(_._1).traverse_(_._2.release))
      val claims: IO[Unit] = specs.zipWithIndex.traverse_ { (spec, i) =>
        (before(i, spec) *> refuseWhenTenantDisabled(key) *>
          IO.uncancelable(_ => backend.claimStart(spec).flatMap(c => open.update(_.updated(i, c)))))
          .recoverWith { case m: NoFreeServer => missed(i, m) }
      }
      val finishes: IO[Unit] = open.get.flatMap { claimed =>
        PoolSupervisor.boundedParallel(PoolSupervisor.MaxInParallel)(claimed.keys.toList.sorted) {
          i =>
            IO.uncancelable { poll =>
              take(i)
                .flatMap(_.traverse_ { c =>
                  c.run(poll)
                    .flatTap(n =>
                      IO(
                        events.emit(
                          ManagerEvent.NodeStarted(key.tenant, key.tenantDb, key.pool, n.nodeId)
                        )
                      )
                    )
                    .flatMap(n => up(i, n))
                    .recoverWith { case m: NoFreeServer => missed(i, m) }
                })
                .onError { case t => failed.update(_.updated(i, t)) }
            }
        }
      }
      (claims *> finishes)
        .guaranteeCase {
          case Outcome.Succeeded(_) => IO.unit
          case _                    => IO.uncancelable(_ => releaseOpen)
        }
        .handleErrorWith(t =>
          failed.get.flatMap(f => IO.raiseError(f.toList.minByOption(_._1).fold(t)(_._2)))
        )
    }

  /** The most pressing of `misses`, ranked in slot order after `seed` ([[morePressing]]), so the
    * answer does not depend on which start ended first.
    */
  private def mostPressing(
      seed: Option[PendingCause],
      misses: Map[Int, PendingCause]
  ): Option[PendingCause] =
    misses.toList.sortBy(_._1).map(_._2).foldLeft(seed)(morePressing)

  private def pendingCauseOf(key: PoolKey, m: NoFreeServer): IO[PendingCause] =
    IO.delay(logger.info(s"fleet: slot ${m.nodeId} of $key pending (${m.reason})"))
      .as(PendingCause(m.reason, m.detail))

  /** Start `specs` ([[startNodes]]: at most [[PoolSupervisor.MaxInParallel]] at a time, the ordered
    * part of each in slot order), clearing any stale NodeLoadTracker entry first (a reused node id
    * must not inherit a lingering draining=true flag), then write each started node's row
    * ([[publishNode]]) under `poolId`, then hand `recorded` the nodes whose row was written, in
    * slot order; a node whose fleet claim went before its write is left out (its server stops it).
    * With no `poolId` (the control plane out of sync) no row is written and `recorded` gets every
    * started node. `beforeRows` runs once every start has succeeded, before the first row: a write
    * the caller makes together with the nodes (a scale's new target). `recorded` is where the
    * caller puts the nodes in its cache. A create and a scale-up use it: they are one unit, as they
    * answer an error. A wake and reconcile use [[spawnListed]].
    *
    * A [[NoFreeServer]] (fleet backend: no server free, none fits or none carries the cohort's
    * labels) leaves that slot pending instead of failing the operation; reconcile fills it once
    * capacity appears. The pool shows one reason: the most pressing of this call's misses
    * ([[PendingDetail.precedence]]), written once when the call ends, whatever its outcome. `seed`
    * is a miss the caller already had in the same pass (a reconcile respawn's), ranked with this
    * call's own so the single write keeps the most pressing of all of them.
    *
    * A node is recorded or stopped (#409). Every other failure, a start's, `beforeRows`' or a row
    * write's, AND a cancellation of the calling fiber (request timeout, resume hold timeout,
    * shutdown), first stops (best effort) every node this call started whose row it has not
    * written, then propagates unchanged: a node left running would be capacity no row tracks (a
    * fleet server kept assigned, a pod or process leaked), and on Kubernetes the next start of its
    * id would conflict with its pod on every reconcile pass. A row already written stays, with its
    * node: reconcile reads it.
    *
    * Cancellation safety: each start stays cancelable (the backend's ordered part is released when
    * its start does not succeed), but a completed start is recorded in `started` in the same
    * uncancelable step ([[startNodes]]). Once every start has returned, the rest is one
    * uncancelable step: `beforeRows`, every row and `recorded`. So a cancellation either reaches
    * the starts, and every started node is stopped before any row is written, or waits for the
    * nodes to be recorded and cached: none is left with a row the caller's cache does not hold,
    * which for a new pool would keep it out of the cache, unserved and never reconciled, on this
    * replica. A node leaves `started` in the step that writes its row, so the rollback of a failure
    * sees exactly the nodes no row records. The rollback stops run in parallel (each releases its
    * own claim) so the pool lock is held about one stop timeout at worst.
    */
  private def spawnAll[A](
      key: PoolKey,
      specs: List[NodeSpec],
      poolId: Option[String],
      seed: Option[PendingCause] = None,
      beforeRows: IO[Unit] = IO.unit
  )(recorded: List[RunningNode] => IO[A]): IO[A] =
    (
      Ref.of[IO, Vector[(Int, RunningNode)]](Vector.empty),
      Ref.of[IO, Map[Int, PendingCause]](Map.empty),
      Ref.of[IO, Boolean](false)
    ).flatMapN { (started, missed, recording) =>
      // Slots of different cohorts can miss for different reasons (one on labels, the next on
      // a free server once an earlier slot took the last one), but a pool shows one. Keep the
      // most pressing miss of THIS batch (the later slot on a tie, its listing is fresher) and
      // write it once below: a per-slot write would let the last miss hide a label miss only
      // an operator can fix, and merging with the stored entry would let a reason from an
      // earlier pass outrank this one's.
      val startEach: IO[Unit] = startNodes(
        key,
        specs,
        before = (_, spec) => IO.delay(tracker.remove(spec.nodeId)),
        missed = (i, m) => pendingCauseOf(key, m).flatMap(c => missed.update(_.updated(i, c))),
        up = (i, n) => started.update(_ :+ (i -> n))
      )
      // Written on every outcome, as the per-slot write it replaces was: a later slot failing on
      // another error (which rolls the batch back below) or a cancellation still leaves the
      // earlier misses recorded.
      val recordMissed: IO[Unit] =
        missed.get.flatMap(m => IO.delay(mostPressing(seed, m).foreach(pendingReasons.put(key, _))))
      val recordEach: IO[A] = IO.uncancelable { _ =>
        recording.set(true) *> beforeRows *> started.get.flatMap { found =>
          val nodes                          = found.sortBy(_._1).map(_._2).toList
          val written: IO[List[RunningNode]] = poolId match
            case None      => IO.pure(nodes)
            case Some(pid) =>
              nodes.foldLeft(IO.pure(List.empty[RunningNode])) { (acc, n) =>
                acc.flatMap { kept =>
                  publishNode(n, pid)
                    .flatTap(_ => started.update(_.filterNot(_._2 eq n)))
                    .map(w => if w then kept :+ n else kept)
                }
              }
          written.flatMap(recorded)
        }
      }
      def rollback(cause: String): IO[Unit] = started.get.map(_.map(_._2)).flatMap { rs =>
        if rs.isEmpty then IO.unit
        else
          IO.delay(
            logger.warn(
              s"spawn in $key $cause; stopping ${rs.size} node(s) it started that no row " +
                s"records: ${rs.map(_.nodeId).mkString(", ")}"
            )
          ) *> rs.parTraverse_(n => stopNodeBestEffort(key, n.nodeId, "spawn-rollback"))
      }
      (startEach.guarantee(recordMissed) *> recordEach).guaranteeCase {
        case Outcome.Succeeded(_) => IO.unit
        case Outcome.Errored(t)   =>
          // A control-plane write's failure is named by class and SQLState only: pgjdbc quotes
          // the failing row in its message, the node's token included.
          IO.uncancelable(_ =>
            recording.get.flatMap { r =>
              rollback(
                if r then s"could not be recorded (${FailureText.of(t)})"
                else s"failed (${t.getMessage})"
              )
            }
          )
        case Outcome.Canceled() => IO.uncancelable(_ => rollback("was cancelled"))
      }
    }

  /** Start `specs` as [[spawnAll]] does, but record each node as soon as it is up: its row is
    * written ([[publishNode]]) and `listed` gets every node recorded so far, in slot order, so the
    * caller lists it and the pool serves from its first node. A wake and reconcile use it; a create
    * and a scale-up stay one unit ([[spawnAll]]), as they answer an error. Answers the recorded
    * nodes in slot order.
    *
    * A node is recorded or stopped (#409): a node whose row cannot be written is stopped before the
    * failure propagates, and a failure or a cancellation stops the starts still running
    * ([[startNodes]]). The nodes recorded before it keep their rows and stay listed, which is what
    * reconcile reads. A node whose fleet claim went before its write is left out (its server stops
    * it). With no `poolId` no row is written. Misses are written once at the end, as in
    * [[spawnAll]], ranked after `seed`.
    */
  private def spawnListed(
      key: PoolKey,
      specs: List[NodeSpec],
      poolId: Option[String],
      seed: Option[PendingCause],
      listed: List[RunningNode] => IO[Unit]
  ): IO[List[RunningNode]] =
    (
      Ref.of[IO, Vector[(Int, RunningNode)]](Vector.empty),
      Ref.of[IO, Map[Int, PendingCause]](Map.empty)
    ).flatMapN { (recorded, missed) =>
      def inOrder(rs: Vector[(Int, RunningNode)]): List[RunningNode] =
        rs.sortBy(_._1).map(_._2).toList
      PoolSupervisor.listedInTurn(recorded, rs => listed(inOrder(rs))).flatMap { record =>
        def up(i: Int, n: RunningNode): IO[Unit] =
          recordOne(key, n, poolId).flatMap { written =>
            if written then record(_ :+ (i -> n)) else IO.unit
          }
        val recordMissed: IO[Unit] =
          missed.get
            .flatMap(m => IO.delay(mostPressing(seed, m).foreach(pendingReasons.put(key, _))))
        startNodes(
          key,
          specs,
          before = (_, spec) => IO.delay(tracker.remove(spec.nodeId)),
          missed = (i, m) => pendingCauseOf(key, m).flatMap(c => missed.update(_.updated(i, c))),
          up = up
        ).guarantee(recordMissed) *> recorded.get.map(inOrder)
      }
    }

  /** [[spawnListed]] with no earlier miss to rank, for the specs of this package. */
  private[ondemand] def spawnListedAnew(
      key: PoolKey,
      specs: List[NodeSpec],
      poolId: Option[String],
      listed: List[RunningNode] => IO[Unit]
  ): IO[List[RunningNode]] =
    spawnListed(key, specs, poolId, seed = None, listed = listed)

  /** Writes the row of `n`, a node a start just returned, under `poolId`, and answers whether it
    * was written; a row that cannot be written stops the node before the failure propagates, so the
    * node is recorded or stopped (#409). With no `poolId` (the control plane out of sync) no row is
    * written and the node counts as recorded.
    */
  private def recordOne(key: PoolKey, n: RunningNode, poolId: Option[String]): IO[Boolean] =
    poolId match
      case None      => IO.pure(true)
      case Some(pid) =>
        publishNode(n, pid).onError { case t =>
          IO.delay(
            logger.warn(
              s"spawn of $key/${n.nodeId} could not be recorded (${FailureText.of(t)}); " +
                "stopping the node it started"
            )
          ) *> stopNodeBestEffort(key, n.nodeId, "spawn-rollback")
        }

  /** Lists `nodes` as `key`'s nodes in this replica's cache, with the target and the federation
    * blob of `from`, what the batch that started them read. Every other field stays as the cache
    * holds it now: a setter that takes no pool lock (disabled, resources, template) may have
    * changed it meanwhile. With no entry, `from` stands for it. Answers the entry written.
    */
  private def cacheNodes(key: PoolKey, from: PoolState, nodes: List[RunningNode]): PoolState =
    pools
      .updateWith(key) { now =>
        Some(
          now
            .fold(from)(
              _.copy(distribution = from.distribution, extraSetupSql = from.extraSetupSql)
            )
            .copy(nodes = nodes)
        )
      }
      .getOrElse(from.copy(nodes = nodes))

  /** The one refusal of a start in a disabled tenant: every pool node start passes here (create,
    * scale-up, resume, restart, reconcile's respawns).
    */
  private def refuseWhenTenantDisabled(key: PoolKey): IO[Unit] =
    if tenantDisabled(key.tenant) then
      IO.raiseError(
        new PoolSupervisor.TenantDisabledOff(PoolSupervisor.tenantDisabledMessage(key.tenant))
      )
    else IO.unit

  /** Start one node and emit [[ManagerEvent.NodeStarted]]. Every `backend.start` call site routes
    * through here so module event emission can't drift out of sync with a new spawn path. Only the
    * start runs under `poll`: called inside an uncancelable region, a start that returns is not
    * lost to a cancellation that arrived while it ran, so the caller records the node or stops it.
    */
  private def startNodeEmitting(key: PoolKey, spec: NodeSpec, poll: Poll[IO]): IO[RunningNode] =
    // A disabled tenant runs no node.
    refuseWhenTenantDisabled(key) *>
      poll(backend.start(spec)).flatTap(n =>
        IO(events.emit(ManagerEvent.NodeStarted(key.tenant, key.tenantDb, key.pool, n.nodeId)))
      )

  /** Start one node, write its row ([[publishNode]]) under `poolId` and hand `recorded` the node,
    * or None when its fleet claim went before the write (its server stops it), as one step, as
    * [[spawnAll]] does for a batch: a cancellation reaches the start only, and a row that cannot be
    * written stops the node before the failure propagates, so the node is recorded or stopped
    * (#409). With no `poolId` (the control plane out of sync) no row is written. `recorded` is
    * where the caller puts the node in its cache.
    */
  private def startRecorded[A](
      key: PoolKey,
      spec: NodeSpec,
      poolId: Option[String]
  )(recorded: Option[RunningNode] => IO[A]): IO[A] =
    IO.uncancelable { poll =>
      startNodeEmitting(key, spec, poll).flatMap { n =>
        recordOne(key, n, poolId).map(w => Option.when(w)(n)).flatMap(recorded)
      }
    }

  /** Stop one node and emit [[ManagerEvent.NodeStopped]] with `reason`. Every `backend.stop` call
    * site routes through here, as with [[startNodeEmitting]].
    */
  private def stopNodeEmitting(key: PoolKey, nodeId: String, reason: String): IO[Unit] =
    backend.stop(key, nodeId) <*
      IO(events.emit(ManagerEvent.NodeStopped(key.tenant, key.tenantDb, key.pool, nodeId, reason)))

  /** Stops a node of another release, failing if the backend could not: only its row names it, so
    * the row goes after a stop that did not fail.
    */
  private def stopOtherReleaseNode(key: PoolKey, nodeId: String, reason: String): IO[Unit] =
    backend.stopOrFail(key, nodeId) <*
      IO(events.emit(ManagerEvent.NodeStopped(key.tenant, key.tenantDb, key.pool, nodeId, reason)))

  /** Writes the node row of a node a start returned, and answers whether it was written. A fleet
    * claim released meanwhile (an orphan release, a drain) gets no row: its server stops the node,
    * and reconcile starts the slot again. Every caller puts a node in the pool cache only once its
    * row is written ([[spawnAll]], [[recordOne]], [[startRecorded]]), so a refused node never
    * enters it.
    *
    * Every caller holds the pool's lock from the start to this write (createPool, scale, reconcile,
    * resumePool, restartNode), and so does [[setMaxConcurrent]], so no set lands between them: the
    * row carries the max concurrency the node was started with.
    */
  private def publishNode(n: RunningNode, poolId: String): IO[Boolean] =
    IO.blocking(store.publishNode(n, poolId)).flatTap { written =>
      if written then IO.unit
      else
        IO.delay {
          logger.warn(
            s"fleet: ${n.nodeId} lost its claim on ${n.serverName.getOrElse("?")} before its node " +
              "row was written; reconcile starts it again"
          )
        }
    }

  /** Reconcile's end for a node whose new claim went before its row was written (the publication of
    * its respawn, or of its relocated row, was refused): no server holds the slot any more, so its
    * stale row and tracker entry go and the pass leaves it out, as for a node no server holds when
    * none is free. The pass's fill then claims the slot afresh.
    */
  private def forgetUnclaimed(n: RunningNode): IO[Unit] =
    IO.blocking(store.deleteNode(n.nodeId)) *> IO.delay(tracker.remove(n.nodeId))

  /** [[stopNodeEmitting]] that degrades a backend failure to a loud warn instead of raising:
    * teardown paths must never let a dead pod (or an apiserver blip) block registry cleanup. The
    * row deletion that follows at every call site stays strict - Postgres failures surface.
    */
  private def stopNodeBestEffort(key: PoolKey, nodeId: String, reason: String): IO[Unit] =
    stopNodeEmitting(key, nodeId, reason).handleErrorWith { t =>
      IO.delay(
        logger.warn(
          s"stop of $key/$nodeId failed: ${t.getMessage}; " +
            "removing registry row anyway (possible leaked pod)"
        )
      )
    }

  /** [[stopNodeBestEffort]] for each of `nodes`, at most [[PoolSupervisor.MaxInParallel]] at a
    * time. Inside an uncancelable region it stays so: a cancellation of the caller does not stop
    * it, as it did not stop the stops one after another.
    */
  private def stopNodesBestEffort(
      key: PoolKey,
      nodes: List[RunningNode],
      reason: String
  ): IO[Unit] =
    PoolSupervisor.boundedParallel(PoolSupervisor.MaxInParallel)(nodes)(n =>
      stopNodeBestEffort(key, n.nodeId, reason)
    )

  private def respawnSpec(key: PoolKey, state: PoolState, n: RunningNode): NodeSpec =
    specFromState(key, state, n.nodeId, n.role, placementForNodeId(key, n.nodeId), n.maxConcurrent)

  /** NodeSpec for an ephemeral Spec 09 maintenance node. Never registered in the Router or
    * NodeLoadTracker; the caller owns the full lifecycle. Borrows a serving pool's resolved config
    * (metastore, s3, kindWire, init SQL) so it ATTACHes the same catalog the same way; falls back
    * to the effective metastore + the tenant-db's own `objectStore` and `kind` when the tenant-db
    * has no pool yet, so a per-db-credentialed bucket still authors its `CREATE SECRET` and a
    * duckdb-file / memory tenant-db still spawns with its own wire kind on a donor-less run. The
    * pool segment is the reserved name `__maint` so node ids can't collide with a serving pool's.
    *
    * Deliberately does NOT go through [[stateWithFreshBlob]], unlike every serving spawn path: a
    * maintenance (or merge) node only ever touches the tenant-db's OWN DuckLake catalog, so the
    * donor's federation aliases are decoration there - being one commit behind on them changes
    * nothing it does. Staying synchronous also keeps the branch-merge and maintenance-scheduler
    * callers unchanged.
    *
    * None for a database whose data path a node cannot open ([[localFilesBlock]]), and so for its
    * merge node too: such a node could only start and fail.
    */
  def maintenanceNodeSpec(tenantName: String, tenantDbName: String): Option[NodeSpec] =
    findTenantDb(tenantName, tenantDbName)
      .filter(td => localFilesBlock(td).isEmpty && azureAccountBlock(td).isEmpty)
      .map { td =>
        val key = PoolKey(tenantName, td.name, "__maint")
        // A pod and Service name on Kubernetes, as nodeId below: no underscore, 63 characters at most.
        val nodeId = s"maint-${td.name.replace('_', '-').take(36)}-${System.nanoTime()}"
        // Borrow a serving pool's resolved config when one exists (s3 creds, kindWire, initSql).
        val donor = pools.values.find(s => s.key.tenant == key.tenant && s.key.tenantDb == td.name)
        val metastore = donor.map(_.metastore).getOrElse(effectiveMetastoreFor(tenantName, td.name))
        val s3        = donor.map(_.s3).getOrElse(td.objectStore)
        val dataPath  = metastore.getOrElse("dataPath", "")
        val kindWire  = donor.map(_.kindWire).getOrElse(td.kind.wireValue)
        NodeSpec(
          poolKey = key,
          nodeId = nodeId,
          role = Role.Dual,
          metastore = metastore,
          s3 = s3,
          maxConcurrent = 1,
          kindWire = kindWire,
          extraSetupSql = donor.map(_.extraSetupSql).getOrElse(""),
          tenantDbInitSql = donor.map(_.dbInitSql).getOrElse(""),
          tenantDbInitTrusted = donor.exists(_.dbInitSqlTrusted),
          tenantPoolInitSql = donor.map(_.initSql).getOrElse(""),
          tenantPoolInitTrusted = donor.exists(_.initSqlTrusted),
          objectStoreSql = ObjectStoreSecret.sql(s3, dataPath, kindWire)
        )
      }

  // ---------- Branches (Epic 1) ----------

  /** Cross-replica lock, exposed so the branch service can serialize merges per parent db. */
  def poolLocks: ai.starlake.quack.ondemand.ha.PoolLocker = locks

  /** The Postgres provisioner, exposed so the branch service can create / drop branch databases
    * next to the parent's.
    */
  def databaseAdmin: DbAdmin = dbAdmin

  def defaultMetastoreMap: Map[String, String] = defaultMetastore

  /** Register an already-provisioned branch catalog as a tenant-db row. Unlike [[createTenantDb]]
    * this neither creates the Postgres database nor runs the DuckLake pre-init: the branch cloner
    * did both, and the row carries `branchOf` plus the parent's `catalogAlias`. Injection safety is
    * still validated (the metastore is interpolated into the spawn script).
    */
  def registerBranchTenantDb(td: TenantDb): Either[SupervisorError, TenantDb] =
    withCacheRecovery("registerBranchTenantDb") {
      require(td.branchOf.nonEmpty, "registerBranchTenantDb: branchOf must be set")
      TenantDb.validateSafety(td) match
        case Some(msg) => Left(SupervisorError.InvalidArgument(msg))
        case None      =>
          if tenantDbs.values.exists(o => o.tenantId == td.tenantId && o.name == td.name) then
            Left(SupervisorError.AlreadyExists(s"tenant-db '${td.name}' already exists"))
          else
            store.upsertTenantDb(td)
            putTenantDbRow(td)
            dataFoldersChanged()
            publish.topologyChanged()
            events.emit(ManagerEvent.TenantDbCreated(td.tenantId, td.name))
            Right(td)
    }

  /** Whether `(tenant, tenantDb)` names a branch catalog. */
  def isBranchTenantDb(tenantName: String, tenantDbName: String): Boolean =
    findTenantDb(tenantName, tenantDbName).exists(_.branchOf.nonEmpty)

  /** Pool ids serving the PARENT of a branch tenant-db (empty for a non-branch), the set a branch
    * pool inherits its connect permission from.
    */
  private def parentPoolIdsOf(tenantId: String, tenantDbName: String): Set[String] =
    tenantDbs.values
      .find(td => td.tenantId == tenantId && td.name == tenantDbName)
      .flatMap(_.branchOf)
      .map(parentId => poolRows.values.filter(_.tenantDbId == parentId).map(_.id).toSet)
      .getOrElse(Set.empty)

  /** Pool names of a branch pool's parent tenant-db (empty for a non-branch pool). Feeds the OPA
    * input's `parentPool`, mirroring the pool-grant inheritance in authorizeHandshake.
    */
  def parentPoolNamesOf(key: PoolKey): List[String] =
    if !ai.starlake.quack.ondemand.branch.BranchNames.isBranchPool(key.pool) then Nil
    else
      tenantDbs.values
        .find(td => td.tenantId == key.tenant && td.name == key.tenantDb)
        .flatMap(_.branchOf)
        .map(parentId => poolRows.values.filter(_.tenantDbId == parentId).map(_.name).toList.sorted)
        .getOrElse(Nil)

  /** NodeSpec for the ephemeral merge node (design section 4.5): the parent's maintenance-node
    * shape (same catalog ATTACH and secrets) plus the branch catalog attached read-only as
    * [[ai.starlake.quack.ondemand.branch.BranchMergeSql.BranchAlias]]. The object-store secret is
    * scoped to the common parent prefix so it covers the parent's files AND the branch's. Pool
    * segment `__merge`, never registered in the router.
    */
  def mergeNodeSpec(
      tenantName: String,
      parentDbName: String,
      branchDbName: String,
      branchDataPath: String
  ): Option[NodeSpec] =
    maintenanceNodeSpec(tenantName, parentDbName).map { base =>
      val key   = PoolKey(tenantName, parentDbName, "__merge")
      val m     = base.metastore
      val alias = ai.starlake.quack.ondemand.branch.BranchMergeSql.BranchAlias
      // The branch is a clone of the parent's catalog, so it carries the same encryption flag
      // (BranchService inherits parent.encrypted onto the branch row). Resolved from the
      // TenantDb row, not the metastore map: the map at this call site does not carry the
      // derived "encrypted" stamp. Scoped by tenant, not just by name: TenantDb.name is only
      // unique WITHIN a tenant (Names.normalizeTenantDbName can compose the same string from
      // two different tenants), so an unscoped scan could match an unrelated tenant's db.
      val parentEncrypted =
        findTenantDb(tenantName, parentDbName).exists(_.encrypted)
      // The merge node runs in an empty directory of its own: a relative branch prefix is attached
      // by its absolute path, overriding the relative spelling DuckLake recorded (this attach only).
      val dataPathOpt =
        s"DATA_PATH ${SqlLiterals.duckdbLiteral(NodePaths.resolve(branchDataPath))}, READ_ONLY" +
          (if NodePaths.isRelativeLocal(branchDataPath) then ", OVERRIDE_DATA_PATH true" else "")
      val encryptedOpt = if parentEncrypted then ", ENCRYPTED" else ""
      // The branch row's own: the parent's may have changed since the clone.
      val schemaOpt = CatalogPgSecret.metadataSchemaOption(
        TenantDb.metadataSchema(
          findTenantDb(tenantName, branchDbName).fold(m)(_.metastore)
        )
      )
      val opts = s"$dataPathOpt$encryptedOpt$schemaOpt"
      // Same unquoted connection-string shape as spawn-quack-node.sh: every value passed
      // TenantDb.validateSafety (no quote, semicolon, backslash or newline). The password rides
      // a temporary secret dropped right after the ATTACH, never the attach path, which
      // duckdb_databases() prints ([[CatalogPgSecret]]); the node's own catalog secret is already
      // dropped by the time this runs, hence a second name.
      val secret = CatalogPgSecret.BranchName
      val attach =
        s"${CatalogPgSecret.createSql(secret, m.getOrElse("pgPassword", ""))};\n" +
          s"ATTACH 'ducklake:postgres:host=${m.getOrElse("pgHost", "localhost")} " +
          s"port=${m.getOrElse("pgPort", "5432")} dbname=$branchDbName " +
          s"user=${m.getOrElse("pgUser", "postgres")}' " +
          s"AS $alias ($opts, ${CatalogPgSecret.metadataParameters(secret)});\n" +
          s"${CatalogPgSecret.dropSql(secret)};"
      base.copy(
        poolKey = key,
        nodeId = s"merge-${branchDbName.takeRight(8)}-${System.nanoTime()}",
        extraSetupSql = PoolSupervisor.joinInitAndBlob(base.extraSetupSql, attach),
        objectStoreSql = ObjectStoreSecret.sql(base.s3, branchDataPath, base.kindWire)
      )
    }

  private def reconcilePoolUnlockedWith(key: PoolKey, state: PoolState): IO[PoolState] =
    if tenantDisabled(key.tenant) then
      // A disabled tenant's pool runs no node: they are stopped and forgotten like a suspend's,
      // without touching the pool's own suspended flag or distribution, so re-enabling the tenant
      // brings each pool back as it was. Nothing is spawned while the tenant stays disabled.
      if state.nodes.isEmpty then IO.pure(state)
      else
        IO.delay(
          logger.info(
            s"reconcile: tenant of $key is disabled; stopping ${state.nodes.size} node(s)"
          )
        ) *> drainAndForgetNodes(key, state.nodes) *>
          IO.delay {
            val updated = state.copy(nodes = Nil)
            pools.put(key, updated)
            publish.topologyChanged()
            updated
          }
    else if state.suspended && state.nodes.nonEmpty then
      // Crash-mid-suspend heal: suspendPool persists suspended=true BEFORE draining, so a crash in
      // that window reloads a suspended pool whose nodes are still alive. Drain-forget them the way
      // suspendPool would. No PoolSuspended re-emission (already announced); per-node NodeStopped
      // events still flow through drainAndStop on each successful stop.
      drainAndForgetNodes(key, state.nodes) *>
        IO.delay {
          val updated = state.copy(nodes = Nil)
          pools.put(key, updated)
          publish.topologyChanged()
          updated
        }
    else if state.nodes.isEmpty && state.distribution.total > 0 && !state.suspended then
      // Pool persisted with zero running nodes (fresh YAML bootstrap: ManifestImporter writes the
      // pool row but spawns no nodes). Spawn the full distribution via createPool's NodeSpec path.
      spawnFromDistribution(key, state)
    else
      backend.liveNodeIds(key).flatMap { live =>
        // pid-carrying nodes (local backend) are live when the row's process is still the node's
        // (NodeProcess: pid alive AND its start instant matches startedAt) and it either is inside
        // its startup window or accepts a connection; pid-less nodes (k8s) are live iff the labeled
        // pod list contains them. live=None means the backend can't enumerate (local mode /
        // apiserver blip): treat as alive, heal nothing. On a backend whose every node carries a
        // pid (local), a pid-less row is another runtime's leftover (a fleet run against the same
        // control plane) that nothing here runs: dead, so it is replaced, never left unhealthy.
        def podAlive(n: RunningNode): Boolean = n.pid match
          case Some(_) => NodeProcess.of(n).isDefined && (isStarting(n) || isReachable(n))
          case None if backend.recordsPids => false
          case None                        => live.fold(true)(_.contains(n.nodeId))

        // Heal to target: rows beyond distribution.total are pruned, but ONLY rows whose pod is
        // authoritatively absent. Two guards, both deliberate:
        //   1. pruning needs an authoritative membership answer, so it runs only when the backend
        //      could enumerate the pool (live.isDefined). A pid+socket probe is far weaker evidence
        //      - a local node still binding its port reads as dead - and must never DELETE a row;
        //      those keep the pre-existing respawn treatment.
        //   2. a LIVE node over target is never deleted here. Under HA this replica's cached
        //      distribution can lag a scale-up another replica just committed, and deleting a
        //      healthy pod on that stale target would take serving capacity down. A live overage
        //      therefore leaks by design and is warned about once per pass; scale() owns removing
        //      live nodes.
        // Dead rows within target are not pruned either: they respawn in the fold below.
        val target      = state.distribution.total
        val excessCount = if live.isEmpty then 0 else (state.nodes.size - target).max(0)
        val excess      = state.nodes.filterNot(podAlive).take(excessCount)
        val keep        = state.nodes.filterNot(n => excess.exists(_.nodeId == n.nodeId))
        val liveOverage = excessCount - excess.size

        val overageWarn =
          if liveOverage > 0 then
            IO.delay(
              logger.warn(
                s"reconcile: $key has $liveOverage live node(s) beyond target=$target; " +
                  "excess live nodes retained; scale the pool or stop the strays"
              )
            )
          else IO.unit

        val pruneIO = excess.foldLeft(overageWarn) { (acc, n) =>
          acc *>
            IO.delay(
              logger.warn(s"reconcile: pruning dead node row $key/${n.nodeId} (target=$target)")
            ) *>
            stopNodeBestEffort(key, n.nodeId, "reconcile-prune") *>
            IO.blocking(store.deleteNode(n.nodeId)) *>
            IO.delay(tracker.remove(n.nodeId))
        }

        // Re-resolve the federation blob only when this pass is actually going to respawn: the
        // loop runs every tick on every pool, and a pass that adopts everything must not cost a
        // federation round trip. Resolved ONCE here, not per dead node, so a multi-node heal makes
        // one call inside the advisory lock. This includes a pass that only retries nodes an earlier
        // pass kept on their dead server: a retry that finds a free server IS a spawn and must carry
        // the current blob, so the round trip is paid on every such pass.
        val alreadyKept                   = strandedNodes.get(key)
        val blobRefreshed                 = keep.exists(n => !podAlive(n))
        val respawnStateIO: IO[PoolState] =
          if blobRefreshed then stateWithFreshBlob(key, state) else IO.pure(state)

        // Live nodes are adopted where they run, in order. Dead ones are started again through
        // [[startNodes]]: their claims one after another in order, their starts side by side, each
        // recorded and listed as soon as it is up. The pass ends with (surviving nodes, whether a
        // respawn miss dooms every other claim of the pool this pass, the dead nodes kept on their
        // server for lack of a free one, the most pressing respawn miss). Respawn misses are ranked
        // like a batch's in spawnAll and written once after the fill, so a later `none_free` cannot
        // hide an earlier label miss.
        pruneIO *> respawnStateIO.flatMap { spawnState =>
          val poolId = poolIdByKey.get(key)
          IO.blocking(keep.filter(podAlive).map(_.nodeId).toSet)
            .flatMap { aliveNow =>
              val dead = keep.filterNot(n => aliveNow(n.nodeId)).toVector
              val adoptLive: IO[Map[String, RunningNode]] =
                keep
                  .filter(n => aliveNow(n.nodeId))
                  .foldLeft(IO.pure(Map.empty[String, RunningNode])) { (acc, n) =>
                    acc.flatMap { found =>
                      backend.located(n).flatMap { at =>
                        // Live elsewhere than its row says (a fleet claim whose row write was
                        // lost): rewrite the row, and route to where the node actually runs.
                        val rewrite: IO[Boolean] =
                          if at eq n then IO.pure(true)
                          else
                            IO.delay(
                              logger.warn(
                                s"reconcile: $key/${n.nodeId} runs at ${at.host}:${at.port} on " +
                                  s"${at.serverName.getOrElse("?")}, not its recorded " +
                                  s"${n.host}:${n.port}; rewriting its row"
                              )
                            ) *> poolId.fold(IO.pure(true))(pid => publishNode(at, pid))
                        rewrite.ifM(
                          backend.adopt(at).as(found.updated(n.nodeId, at)),
                          // Its claim went before the rewrite: its server stops it.
                          forgetUnclaimed(n).as(found)
                        )
                      }
                    }
                  }
              adoptLive.flatMap { live =>
                (
                  Ref.of[IO, Map[Int, Respawned]](Map.empty),
                  Ref.of[IO, Map[Int, Boolean]](Map.empty)
                ).flatMapN { (outcomes, quarantined) =>
                  def nodesWith(done: Map[Int, Respawned]): List[RunningNode] =
                    keep.flatMap { n =>
                      if aliveNow(n.nodeId) then live.get(n.nodeId).toList
                      else
                        done.get(dead.indexWhere(_.nodeId == n.nodeId)) match
                          case Some(Respawned.Fresh(f))       => List(f)
                          case Some(Respawned.Stranded(_, _)) => List(n)
                          case Some(Respawned.Pending(_, _))  => Nil
                          case Some(Respawned.Gone)           => Nil
                          // Still starting: listed as it was, unhealthy, until replaced.
                          case None => List(n)
                    }
                  // Whether a respawn miss says a claim for any other slot of the pool would miss
                  // too: true for `none_free` (nothing is free at all), and for any reason when the
                  // claim had no selector (every slot then shares its candidates and memory
                  // request). A label miss, or a memory miss among one cohort's servers, says
                  // nothing about another cohort's slots: those still get the fill.
                  def doomsAll(spec: NodeSpec, reason: String): Boolean =
                    reason == "none_free" || spec.placement.nodeSelector.isEmpty
                  val specs = dead.toList.map(n => respawnSpec(key, spawnState, n))
                  def before(i: Int, spec: NodeSpec): IO[Unit] =
                    val n = dead(i)
                    IO.delay {
                      // A row another runtime wrote says where it came from, so the log tells a
                      // fleet leftover from a node that died here, at ERROR (the default level):
                      // it is replaced once, and it explains a node that was unhealthy until now.
                      val leftover = NodeUnhealthy.leftover(n, backend.recordsPids)
                      val msg      = leftover.fold(
                        s"reconcile: $key/${n.nodeId} (pid=${n.pid.getOrElse("?")} " +
                          s"port=${n.port}) is dead; respawning"
                      )(c => s"reconcile: $key/${n.nodeId}: ${c.detail}")
                      // Already kept on its dead server by an earlier pass: a per-pass retry.
                      if alreadyKept.exists(_.contains(n.nodeId)) then logger.info(msg)
                      else if leftover.isDefined then logger.error(msg)
                      else logger.warn(msg)
                      // The tracker entry is cleared only when a fresh node replaces this one (or
                      // its row goes): a kept node keeps its full state, healthy = false included,
                      // so it stays unroutable and keeps its counters and an operator draining flag.
                      tracker.snapshot(n.nodeId).quarantined
                    }.flatMap(q => quarantined.update(_.updated(i, q))) *> backend.stopStray(n)
                  def missed(i: Int, m: NoFreeServer): IO[Unit] =
                    val n     = dead(i)
                    val cause = PendingCause(m.reason, m.detail)
                    val dooms = doomsAll(specs(i), m.reason)
                    m.heldBy match
                      case None =>
                        // Fleet: no server holds the node any more (drained, removed or
                        // released) and no other is free. Drop the row; the missing-slot fill of
                        // a later pass recreates it when capacity appears. The stop is a no-op
                        // release, kept as the row deletion's own guarantee that no server is
                        // left assigned to an id no row tracks. A miss that does not doom the pool
                        // (a label miss) lets this pass's fill retry the slot at once; it misses
                        // the same way unless a matching server freed meanwhile.
                        IO.delay {
                          logger.warn(
                            s"fleet: $key/${n.nodeId} has no server and none is free " +
                              s"(${m.reason}); slot pending"
                          )
                        } *> stopNodeBestEffort(key, n.nodeId, "reconcile-pending") *>
                          IO.blocking(store.deleteNode(n.nodeId)) *>
                          IO.delay(tracker.remove(n.nodeId)) *>
                          outcomes.update(_.updated(i, Respawned.Pending(cause, dooms)))
                      case Some(_) =>
                        // Fleet, owner policy: the node's server is dead and no other is free.
                        // KEEP the row and the assignment (claimReplacing rolled back, so the dead
                        // server still holds it): if that server returns first, its join process
                        // still runs the node under the same epoch, liveNodeIds lists it again and
                        // the next pass adopts it with no restart. If capacity appears first, the
                        // next respawn's claimReplacing moves it and the returning server stops
                        // its orphan. Kept as the same instance, so the pass reports no change for
                        // it; the row keeps the slot's index, so the fill never renumbers it; the
                        // router skips it (its probe fails).
                        IO.delay {
                          logger.info(
                            s"fleet: $key/${n.nodeId} is dead and no other server is free " +
                              s"(${m.reason}); keeping it on its server until one frees or it returns"
                          )
                        } *>
                          outcomes.update(
                            _.updated(i, Respawned.Stranded(cause, dooms))
                          )
                  // The replacement's row is written as soon as it is up ([[recordOne]]): a
                  // replacement whose row cannot be written is stopped, and the row keeps naming the
                  // dead node, so the next pass starts it again. Its tracker entry is reset first
                  // (a reused id must not inherit its health, counters or draining flag), then the
                  // quarantine is put back, so an operator quarantine survives a node crash, and
                  // only then is it listed. Only automatic reconcile respawn preserves it;
                  // restartNode clears it.
                  val listFresh = PoolSupervisor.listedInTurn(
                    outcomes,
                    done =>
                      IO.delay {
                        cacheNodes(key, spawnState, nodesWith(done))
                        publish.topologyChanged()
                      }
                  )
                  listFresh.flatMap { record =>
                    def up(i: Int, fresh: RunningNode): IO[Unit] =
                      recordOne(key, fresh, poolId).flatMap { written =>
                        if written then
                          IO.delay(tracker.remove(fresh.nodeId)) *>
                            quarantined.get.flatMap { q =>
                              if q.getOrElse(i, false) then
                                IO.delay(tracker.setQuarantined(fresh.nodeId, true))
                              else IO.unit
                            } *>
                            record(_.updated(i, Respawned.Fresh(fresh)))
                        else
                          // Its claim went before the publication: its server stops it.
                          forgetUnclaimed(dead(i)) *>
                            outcomes.update(_.updated(i, Respawned.Gone))
                      }
                    startNodes(key, specs, before, missed, up) *> outcomes.get.map { done =>
                      val misses = done.toList.sortBy(_._1).collect {
                        case (_, Respawned.Pending(c, d))  => (c, d)
                        case (_, Respawned.Stranded(c, d)) => (c, d)
                      }
                      val stranded = done.collect { case (i, Respawned.Stranded(_, _)) =>
                        dead(i).nodeId
                      }.toSet
                      (
                        nodesWith(done),
                        misses.exists(_._2),
                        stranded,
                        misses.map(_._1).foldLeft(Option.empty[PendingCause])(morePressing)
                      )
                    }
                  }
                }
              }
            }
            .flatMap { case (newNodes, noFree, stranded, best) =>
              if stranded.isEmpty then strandedNodes.remove(key)
              else strandedNodes.put(key, stranded)
              // Fill (index, role) slots the distribution wants but no row holds: fleet slots left
              // pending by a NoFreeServer, or a row genuinely missing on any backend. Skipped when
              // a respawn miss already dooms every claim of the pool this pass (see doomsAll): a
              // second claim would fail too. The respawns' most pressing miss is written once:
              // here when the fill does not run (or fails before it starts), else by the fill's
              // spawnAll, which ranks it with the fill's own misses.
              val recordBest: IO[Unit] = IO.delay(best.foreach(pendingReasons.put(key, _)))
              val afterHeal            = spawnState.copy(nodes = newNodes)
              val missing              = missingSlots(key, afterHeal.distribution, newNodes)
              val fillIO: IO[List[RunningNode]] =
                if missing.isEmpty || afterHeal.suspended || noFree then recordBest.as(Nil)
                else
                  val freshIO =
                    if blobRefreshed then IO.pure(afterHeal) else stateWithFreshBlob(key, afterHeal)
                  freshIO.onError { case _ => recordBest }.flatMap { fresh =>
                    val specs = missing.map { case (idx, role) =>
                      val id = slotId(key, idx)
                      specFromState(
                        key,
                        fresh,
                        id,
                        role,
                        placementForNodeId(key, id),
                        fresh.maxConcurrentPerNode
                      )
                    }
                    // Only the recorded nodes join the pool: a refused one's slot stays missing.
                    // Each is listed as soon as it is up.
                    def list(added: List[RunningNode]): IO[Unit] =
                      IO.delay {
                        cacheNodes(key, afterHeal, newNodes ++ added)
                        publish.topologyChanged()
                      }
                    spawnListed(key, specs, poolIdByKey.get(key), seed = best, listed = list)
                  }
              fillIO.flatMap { added =>
                val all     = newNodes ++ added
                val changed = excess.nonEmpty || added.nonEmpty || newNodes.size != keep.size ||
                  newNodes.zip(keep).exists((a, b) => a ne b)
                if changed then
                  IO.delay {
                    val updated = cacheNodes(key, afterHeal, all)
                    publish.topologyChanged()
                    updated
                  }
                else IO.pure(state)
              }
            }
        }
      }

  /** Spawn the full distribution for a pool whose persisted state has no nodes yet: a wake, or a
    * pool whose rows hold no node. Mirrors createPool's spawn block on an existing PoolState, but
    * records and lists each node as soon as it is up ([[spawnListed]]): a node that failed to start
    * leaves the others serving, and reconcile starts its slot again. Cohort placement is recovered
    * from the pool's authored cohorts when present; otherwise nodes spawn placement-less.
    */
  private def spawnFromDistribution(key: PoolKey, state: PoolState): IO[PoolState] =
    val poolEntity = poolIdByKey.get(key).flatMap(poolRows.get)
    val cohortPlan: List[(ai.starlake.quack.model.Role, NodePlacement)] = poolEntity match
      case Some(p) =>
        p.effectiveCohorts.flatMap(c => c.distribution.asRoleList.map(r => (r, c.placement)))
      case None =>
        state.distribution.asRoleList.map(r => (r, NodePlacement.empty))
    // The cohort plan rides the poolRows cache, which can lag `state.distribution` (refreshed
    // in-lock, authoritatively, by reconcilePoolUnlocked). A stale cohort plan whose total
    // disagrees with the target would otherwise spawn the wrong node count - including zero -
    // and log a misleading "spawned 0 node(s)". Fall back to the flat, placement-less
    // distribution when they disagree: the gate (this method firing at all) and the plan it
    // builds must share one source of truth.
    val plan: List[(ai.starlake.quack.model.Role, NodePlacement)] =
      if cohortPlan.size == state.distribution.total then cohortPlan
      else state.distribution.asRoleList.map(r => (r, NodePlacement.empty))
    stateWithFreshBlob(key, state).flatMap { spawnState =>
      val specs = plan.zipWithIndex.map { case ((role, placement), i) =>
        specFromState(
          key,
          spawnState,
          slotId(key, i + 1),
          role,
          placement,
          spawnState.maxConcurrentPerNode
        )
      }
      // Each node is listed as soon as it is up, so the pool serves from its first node.
      def list(nodes: List[RunningNode]): IO[Unit] =
        IO.delay { cacheNodes(key, spawnState, nodes); publish.topologyChanged() }
      spawnListed(key, specs, poolIdByKey.get(key), seed = None, listed = list).flatMap { running =>
        IO.delay {
          val updated = cacheNodes(key, spawnState, running)
          logger.info(s"reconcile: spawned ${running.size} node(s) for empty pool $key")
          publish.topologyChanged()
          updated
        }
      }
    }

  /** The pool's creation layout ([[MissingSlots.layoutOf]]) when it has explicit cohorts, else
    * None. Read from the poolRows cache, as every cohort plan is.
    */
  private def cohortLayout(key: PoolKey): Option[List[(Role, NodePlacement)]] =
    poolIdByKey
      .get(key)
      .flatMap(poolRows.get)
      .filter(_.cohorts.nonEmpty)
      .map(p => MissingSlots.layoutOf(p.cohorts))

  /** Slots reconcile fills for `present` to reach `dist`. A pool with cohorts refills by layout
    * position ([[MissingSlots.computeInLayout]]): a refilled id runs above the high-water mark, and
    * counting by role alone would number it past the layout, where it has no cohort and so no
    * placement (a pending ssd slot landing on any fleet server). A layout whose per-role counts
    * disagree with `dist` ([[MissingSlots.layoutFits]]: a lagging cache, as in
    * [[spawnFromDistribution]], including a same-size role swap) falls back to the flat count,
    * which a pool without cohorts always uses.
    */
  private def missingSlots(
      key: PoolKey,
      dist: RoleDistribution,
      present: List[RunningNode]
  ): List[(Int, Role)] =
    cohortLayout(key).filter(MissingSlots.layoutFits(_, dist)) match
      case Some(layout) => MissingSlots.computeInLayout(layout, present)
      case None         => MissingSlots.compute(dist, present)

  /** Cohort placement owning the node at 1-based `index`: its home position's in the pool's
    * creation layout ([[MissingSlots.placementAt]]), so a refilled id above the layout keeps its
    * cohort. [[NodePlacement.empty]] when there are no explicit cohorts or the id has no index.
    * Used to respawn a dead node onto the same nodeSelector as the original, and by the refill.
    *
    * Known limit, by design: a node refilled before cohort-aware refill (numbered by role alone,
    * above the layout size) gets its HOME position's placement here, which can differ from the
    * position [[MissingSlots.computeInLayout]] counts it against. In layout `[ssd W, plain W, plain
    * W]`, such a plain refill `-4` (home 1) respawns as an ssd node, and may then sit pending on
    * `none_match` or take an ssd server, for as long as that id lives. Only pools refilled before
    * the upgrade carry such ids.
    */
  private def placementForNodeId(key: PoolKey, nodeId: String): NodePlacement =
    (nodeId.split('-').lastOption.flatMap(_.toIntOption), cohortLayout(key)) match
      case (Some(i), Some(layout)) => MissingSlots.placementAt(layout, i)
      case _                       => NodePlacement.empty

  /** True while `n` is inside its startup window ([[nodeStartupGrace]] from `startedAt`): its
    * verified process may not listen yet, and reconcile must not respawn it. Judged without a
    * socket probe, so a node still binding its port is never declared dead. A negative elapsed time
    * (the wall clock stepped back) counts as expired: the window must stay bounded, and replacing a
    * node early is safe now that the replacement stops it first.
    */
  private def isStarting(n: RunningNode): Boolean =
    val elapsed = java.time.Duration.between(n.startedAt, java.time.Instant.now())
    !elapsed.isNegative && elapsed.compareTo(
      java.time.Duration.ofNanos(nodeStartupGrace.toNanos)
    ) < 0

  private def isReachable(n: RunningNode): Boolean =
    val sock = new java.net.Socket()
    try { sock.connect(new java.net.InetSocketAddress(n.host, n.port), 250); true }
    catch case _: Throwable => false
    finally
      try sock.close()
      catch case _: Throwable => ()

  // ---------- Read API ----------

  /** True when the [[ai.starlake.quack.ondemand.runtime.QuackBackend QuackBackend]] honors
    * placement hints (K8s nodeSelector / tolerations). Exposed so `/client-config` can flag the UI
    * to hide cohort controls in local mode.
    */
  def supportsPlacement: Boolean = backend.supportsPlacement

  /** True when the runtime backend is fleet. Exposed so `/client-config` can flag the UI to show
    * the Fleet servers page only where servers can exist.
    */
  def fleetEnabled: Boolean = backend.isFleet

  def get(key: PoolKey): Option[PoolState] = pools.get(key)

  /** Slots the distribution wants that no node row fills (fleet: waiting for a free server). A dead
    * node kept on its unreachable server (no other free) has a row, so it is not pending here;
    * [[pendingReason]] still explains it.
    */
  def pendingCount(key: PoolKey): Int =
    pools
      .get(key)
      .filterNot(_.suspended) // suspended keeps its distribution with no nodes: not pending
      .map(s => (s.distribution.total - s.nodes.size).max(0))
      .getOrElse(0)

  /** Why the last spawn attempt left a slot of `key` pending (`none_free` | `none_fits` |
    * `none_match`, the most pressing of a batch by [[PendingDetail.precedence]]), or left a dead
    * node on its unreachable server for lack of a free one; None (and the entry cleared) once
    * neither holds.
    */
  def pendingReason(key: PoolKey): Option[String] = pendingCause(key).map(_.reason)

  /** The operator-facing sentence behind [[pendingReason]]: what every server is doing and the next
    * command. Same lifetime and replica-locality as the reason.
    */
  def pendingDetail(key: PoolKey): Option[String] = pendingCause(key).flatMap(_.detail)

  private def pendingCause(key: PoolKey): Option[PendingCause] =
    if pendingCount(key) > 0 || hasStrandedNode(key) then pendingReasons.get(key)
    else
      pendingReasons.remove(key)
      None

  /** True when the last reconcile pass kept a dead node of `key` on its server (no other free) and
    * that node is still one of the pool's.
    */
  private def hasStrandedNode(key: PoolKey): Boolean =
    strandedNodes
      .get(key)
      .exists(ids => pools.get(key).exists(_.nodes.exists(n => ids.contains(n.nodeId))))

  /** Surface the internal `qodstate_pool.id` for a (tenant, tenantDb, pool) triple so the RBAC
    * pool-grant UI can submit the id the grant endpoint expects. None until the pool is hydrated.
    */
  def poolId(key: PoolKey): Option[String] = poolIdByKey.get(key)

  /** The persisted [[ai.starlake.quack.model.Pool Pool]] row by id, for fields the runtime
    * [[PoolState]] doesn't carry (the cohorts placement plan).
    */
  def poolEntity(id: String): Option[Pool]         = poolRows.get(id)
  def list(): List[PoolState]                      = pools.values.toList
  def snapshot(key: PoolKey): Option[PoolSnapshot] =
    pools
      .get(key)
      .map(p =>
        PoolSnapshot(
          p.key,
          p.nodes,
          p.nodes.iterator.map(n => n.nodeId -> tracker.snapshot(n)).toMap
        )
      )

  def listTenants(): List[Tenant] = tenants.values.toList.sortBy(_.displayName)

  /** Each tenant's `policy_version`, read from the store rather than the edge's cached copy. */
  def currentPolicyVersions(): Map[String, Long] = store.policyVersions()
  def getTenant(name: String): Option[Tenant]    =
    val n = name.toLowerCase(Locale.ROOT)
    tenants.values.find(_.id == n)

  /** Lookup by surrogate id (`qodstate_tenant.id`). The `tenants` map is keyed by id: a direct hit.
    */
  def getTenantById(id: String): Option[Tenant] = tenants.get(id)

  /** True while `tenantId`'s tenant is disabled: its pools hold no node. Reconcile stops theirs,
    * and [[startNodeEmitting]], where every pool node starts, refuses
    * [[PoolSupervisor.TenantDisabledOff]].
    */
  def tenantDisabled(tenantId: String): Boolean =
    tenants.get(tenantId.toLowerCase(Locale.ROOT)).exists(_.disabled)

  /** Lookup by surrogate id (`qodstate_tenant_db.id`). The `tenantDbs` map is keyed by id: a direct
    * hit.
    */
  def getTenantDbById(id: String): Option[TenantDb] = tenantDbs.get(id)

  def listPoolsOfTenant(name: String): List[String] =
    pools.values.filter(_.key.tenant == name.toLowerCase(Locale.ROOT)).map(_.key.pool).toList.sorted

  /** Every cached tenant-db row, branches included, by tenant id then name. */
  def listAllTenantDbs(): List[TenantDb] =
    tenantDbs.values.toList.sortBy(td => (td.tenantId, td.name))

  /** Every cached pool row, the manager's own (`__merge`, `__br_<id8>`, ...) included. */
  def listAllPoolRows(): List[Pool] =
    poolRows.values.toList.sortBy(p => (p.tenantId, p.tenantDbId, p.name))

  def listTenantDbsByTenant(tenantName: String): List[TenantDb] =
    getTenant(tenantName)
      .map(t => tenantDbs.values.filter(_.tenantId == t.id).toList.sortBy(_.name))
      .getOrElse(Nil)

  /** Every data path a node of this control plane may hold data at. Per tenant-db: the data path
    * its nodes get ([[effectiveMetastoreFor]], the spawn's own derivation, so a DuckLake row with
    * no path of its own counts at `parent(default)/<name>`), plus its stored `dataPath` and
    * metastore `dataPath` as written. A DuckLake or duckdb-file row whose nodes get none (the spawn
    * scripts refuse to start such a node; an earlier one picked a folder of its own, where data may
    * still lie), or one the derivation fails on, counts as
    * [[ai.starlake.quack.edge.authz.location.DataFolders.Unplaced]], and is named once in a WARN. A
    * duckdb-file row's path also comes with
    * [[ai.starlake.quack.edge.authz.location.DataFolders.NamePrefixMarker]], which denies every
    * name beginning with the file's. Then the default metastore's own path. Branch rows are
    * tenant-db rows. Feeds the location checker's data-folder deny set
    * (edge.authz.location.LiveLocationRules), which adds the managed prefixes still within their
    * retention window. In memory, so HA replicas stay fresh through the topology refresh; derived
    * again only after a tenant-db change (the same list until then).
    */
  def dataPaths(): List[String] = derivedDataPaths()._2

  /** [[dataPaths]] with who holds each: a row's tenant at the path its nodes get when it holds
    * complete keys of its own there ([[holdsItsFolder]]), and no tenant, so every non-superuser,
    * for anything else: a path the row merely states, an unplaced row, the default metastore's
    * path.
    */
  def dataPathHolders(): List[ai.starlake.quack.edge.authz.location.DataPathHolder] =
    derivedDataPaths()._1

  private def derivedDataPaths()
      : (List[ai.starlake.quack.edge.authz.location.DataPathHolder], List[String]) =
    val version          = tenantDbsVersion.get()
    val (at, got, paths) = dataPathsMemo
    if at == version then (got, paths)
    else
      val fresh = deriveDataPaths()
      val named = fresh.map(_.path).distinct
      dataPathsMemo = (version, fresh, named)
      (fresh, named)

  @volatile private var dataPathsMemo
      : (Long, List[ai.starlake.quack.edge.authz.location.DataPathHolder], List[String]) =
    (-1L, Nil, Nil)

  /** Whether `td` signs `path`, the one its nodes get, with keys of its own that are neither QoD's
    * managed store's, the manager's own, nor a branch's of a row that does not. Whether its path is
    * one of managed storage is the location rules' to read, from the managed prefixes.
    */
  private def holdsItsFolder(td: TenantDb, path: String): Boolean =
    TenantDb.holdsOwnKeys(path, td.objectStore) &&
      !(managedStore.map(_.accessKeyId).toList ++ managerS3KeyId)
        .map(_.trim)
        .filter(_.nonEmpty)
        .exists(key => td.objectStore.get("s3_access_key_id").exists(_.trim == key)) &&
      td.branchOf.forall(id =>
        tenantDbs.get(id).exists(parent => TenantDb.holdsOwnKeys(path, parent.objectStore))
      )

  /** The unplaced tenant-dbs already named in a WARN: once per row while it stays unplaced. */
  private val unplacedWarned = TrieMap.empty[String, Unit]

  private def deriveDataPaths(): List[ai.starlake.quack.edge.authz.location.DataPathHolder] =
    import ai.starlake.quack.edge.authz.location.DataPathHolder
    val folders  = ai.starlake.quack.edge.authz.location.DataFolders
    val unplaced = folders.Unplaced
    val rows     = tenantDbs.values.toList
    val perRow   = rows.map { td =>
      val effective =
        try
          effectiveMetastoreFor(td).get("dataPath").map(_.trim).filter(_.nonEmpty) match
            // A database file: every name beginning with its own is denied too, since its secret,
            // scoped to the file's path, would sign them (DataFolders.NamePrefixMarker).
            case Some(p) if td.kind == TenantDbKind.DuckDbFile =>
              Right(List(p, p + folders.NamePrefixMarker))
            case Some(p)                                  => Right(List(p))
            case None if td.kind == TenantDbKind.InMemory => Right(Nil)
            case None                                     =>
              Left(
                "its nodes get no data path (no dataPath of its own and none in the default " +
                  "metastore), so they cannot start (an earlier spawn script gave such a node " +
                  "a folder of its own, which may still hold data)"
              )
        catch
          case scala.util.control.NonFatal(e) =>
            Left(s"its data path cannot be derived (${e.getClass.getSimpleName})")
      td -> effective
    }
    val unplacedNow = perRow.collect { case (td, Left(_)) => td.id }.toSet
    unplacedWarned.filterInPlace((id, _) => unplacedNow.contains(id))
    perRow.foreach {
      case (td, Left(why)) if unplacedWarned.putIfAbsent(td.id, ()).isEmpty =>
        logger.warn(
          s"location rules: tenant-db ${td.tenantId}/${td.name} (${td.id}): $why. Every " +
            "tenant's local file locations are refused until it gets a data path " +
            s"(${folders.UnplacedReason})"
        )
      case _ => ()
    }
    val holders = perRow.flatMap { (td, effective) =>
      val nodes = effective.toOption.flatMap(_.headOption).map(_.trim)
      (effective.getOrElse(List(unplaced)) ++ (td.dataPath :: td.metastore.get("dataPath").toList))
        .map(_.trim)
        .filter(_.nonEmpty)
        .distinct
        .map { p =>
          val itself = p.stripSuffix(folders.NamePrefixMarker)
          DataPathHolder(
            p,
            Option.when(nodes.contains(itself) && holdsItsFolder(td, itself))(td.tenantId)
          )
        }
    }
    val default = defaultMetastore
      .get("dataPath")
      .map(_.trim)
      .filter(_.nonEmpty)
      .map(DataPathHolder.ofEveryone)
    (holders ++ default).distinct

  /** The databases whose data path is `path` as [[dataPaths]] lists it (a duckdb-file path's
    * name-prefix entry included), and the default metastore when it is its path: what a log line
    * about that path names.
    */
  def dataPathOwners(path: String): List[String] =
    val p =
      path.trim.stripSuffix(ai.starlake.quack.edge.authz.location.DataFolders.NamePrefixMarker)
    val rows = tenantDbs.values.toList.filter { td =>
      val effective =
        try effectiveMetastoreFor(td).get("dataPath").toList
        catch case scala.util.control.NonFatal(_) => Nil
      (effective ++ (td.dataPath :: td.metastore.get("dataPath").toList)).map(_.trim).contains(p)
    }
    rows.map(td => s"tenant-db ${td.tenantId}/${td.name} (${td.id})") ++
      Option.when(defaultMetastore.get("dataPath").map(_.trim).contains(p))("the default metastore")

  def findTenantDb(tenantName: String, tenantDbName: String): Option[TenantDb] =
    getTenant(tenantName).flatMap { t =>
      val nm = tenantDbName.toLowerCase(Locale.ROOT)
      tenantDbs.values.find(td => td.tenantId == t.id && td.name == nm)
    }

  /** Find the tenant-db of `tenantId` that `catalog` names: its `TenantDb.name`, or for a DuckLake
    * row the name its nodes ATTACH it under ([[TenantDb.catalogAlias]] of the effective metastore),
    * which is the session catalog a statement on its pools is qualified against. Used by the CLS
    * rewriter's column-catalog fetcher, for the asking principal's own tenant: another tenant's
    * catalog is not looked at, whatever a statement or an attach alias names.
    *
    * A branch answers to its own name only, since it is attached under its parent's alias. `None`
    * if no tenant-db matches, or if several do (an alias is free text and can repeat, or equal
    * another row's name): the caller then has no column list, which fails closed, where picking one
    * would match policies against another database's columns.
    */
  def findTenantDbByCatalogName(tenantId: String, catalog: String): Option[TenantDb] =
    if catalog == null || catalog.isEmpty then None
    else
      tenantDbsAnsweringTo(tenantId, catalog) match
        case td :: Nil => Some(td)
        case _         => None

  private def tenantDbsAnsweringTo(tenantId: String, catalog: String): List[TenantDb] =
    def attachedAs(td: TenantDb): Boolean =
      td.kind == TenantDbKind.DuckLake && td.branchOf.isEmpty &&
        TenantDb.catalogAlias(effectiveMetastoreFor(td)).equalsIgnoreCase(catalog)
    tenantDbs.values
      .filter(td =>
        td.tenantId == tenantId && (td.name.equalsIgnoreCase(catalog) || attachedAs(td))
      )
      .toList

  /** The refusal of a row with a `metadataSchema` whose name in SQL another database of the tenant
    * has: grants and policies go by that name, so one would cover both.
    */
  private def takenCatalogName(td: TenantDb): Option[String] =
    val name = TenantDb.catalogAlias(td.metastore, td.name)
    Option
      .when(TenantDb.opensExistingCatalog(td))(tenantDbsAnsweringTo(td.tenantId, name))
      .flatMap(_.find(_.id != td.id))
      .map(o =>
        s"database '${o.name}' is already called '$name' in SQL. Set catalogAlias to another name."
      )

  /** Fleet mode: the server currently hosting `nodeId`, from the in-memory topology. None for an
    * unknown id and on every other runtime.
    */
  def serverOfNode(nodeId: String): Option[String] =
    pools.values.iterator.flatMap(_.nodes).find(_.nodeId == nodeId).flatMap(_.serverName)

  /** Resolve `(tenant, poolName) -> PoolKey` so the edge can route a connection addressing only
    * `tenant` + `pool`. Pool names are unique within a tenant, so at most one match exists.
    */
  def findPoolKeyByTenantAndPoolName(tenant: String, poolName: String): Option[PoolKey] =
    val t = tenant.toLowerCase(Locale.ROOT)
    pools.keys.find(k => k.tenant == t && k.pool == poolName)

  /** Effective metastore for a tenant-db (defaults + td params + per-tenant-db naming). Used by the
    * catalog browser and for catalog aliases. An unknown pair gets the defaults without QoD's login
    * and without its `dbName`: its alias is the name asked for, and no reader can be built on it.
    */
  def effectiveMetastoreFor(tenantName: String, tenantDbName: String): Map[String, String] =
    findTenantDb(tenantName, tenantDbName)
      .map(effectiveMetastoreFor)
      .getOrElse(defaultMetastore -- TenantDb.LoginKeys - "dbName")

  /** The manager-wide metastore defaults (`quack-on-demand.defaultMetastore`), raw. Backing for the
    * REST `database/metastore-defaults` endpoint; response surfaces must never include
    * `pgPassword`.
    */
  def metastoreDefaults: Map[String, String] = defaultMetastore

  /** What a caller who is not a superuser reads in place of the managed bucket's location
    * ([[ManagedBucketMask]]): [[ManagedBucketMask.Noop]] when managed storage is off.
    */
  val managedBucketMask: ManagedBucketMask = ManagedBucketMask.of(managedStore)

  /** Whether `td` keeps its data in the managed bucket: it signs with the operator's managed key,
    * its data path is in the managed bucket, or it is a managed database or a branch of one (a
    * branch holds its parent's objectStore). The cheap checks first; false when managed storage is
    * off.
    */
  def isManagedRow(td: TenantDb): Boolean =
    !managedBucketMask.isNoop && (
      managedStore.exists(c =>
        c.accessKeyId.nonEmpty && td.objectStore.get("s3_access_key_id").contains(c.accessKeyId)
      ) || managedBucketMask.mask(td.dataPath) != td.dataPath ||
        store.managedPrefix(td.branchOf.getOrElse(td.id)).isDefined
    )

  /** An error's text as a caller who is not a superuser reads it: nothing of QoD's Postgres server
    * ([[TenantDb.textShownToTenant]]) and nothing of the managed bucket ([[managedBucketMask]]).
    */
  def textForTenant(text: String): String =
    managedBucketMask.maskError(TenantDb.textShownToTenant(text, defaultMetastore))

  // ---------- Tenant-of-resource lookups (RBAC scope check) ----------

  /** Tenant id owning a `qodstate_user` row. Outer `Option` distinguishes "not found" from
    * "superuser" (`Some(None)`).
    */
  def tenantForUser(userId: String): Option[Option[String]] =
    store.getUserById(userId).map(_.tenant)

  /** Full user row by id; the lock guardrails need role + enabled, not just the tenant. */
  def findUserById(userId: String): Option[RbacUser] =
    store.getUserById(userId)

  /** Full user row by (tenant, username); resolves a session identity to its row. */
  def findUser(tenant: Option[String], username: String): Option[RbacUser] =
    store.findUser(tenant, username)

  /** All tenant-NULL rows, for the last-enabled-superuser floor (cheaper than listUsers). */
  def listSuperusers(): List[RbacUser] =
    store.listSuperusers()

  /** The owner lookups below read the control plane, never [[rbacResolver]]: `TenantScopeCheck`
    * admits an id these answer None for (so that the handler answers 404), and the replica's cache
    * can lack a row the store holds (a `restore()` in progress, a peer's NOTIFY not yet arrived),
    * which would let another tenant's admin reach the mutation of a persisted row.
    */
  def tenantForRole(roleId: String): Option[String] =
    store.getRole(roleId).map(_.tenantId)

  def tenantForGroup(groupId: String): Option[String] =
    store.getGroup(groupId).map(_.tenantId)

  /** Resolve a role-permission id to its owning tenant via the parent role. */
  def tenantForRolePermission(id: String): Option[String] =
    store.getRolePermission(id).flatMap(p => tenantForRole(p.roleId))

  def tenantForPoolPermission(id: String): Option[String] =
    store.getPoolPermission(id).map(_.tenantId)

  // ---------- Tenant API ----------

  def createTenant(t: Tenant): IO[Either[SupervisorError, Tenant]] = IO.blocking {
    withCacheRecovery("createTenant") {
      // The tenant id is a normalized lowercase slug; displayName is a free-form label (falls back
      // to the id when blank). Every creating path but a manifest import reaches this function, a
      // module's direct call included, so the rule on a new tenant's name lives here.
      Names.normalizeTenantId(t.id) match
        case Left(err) => Left(SupervisorError.InvalidName(err))
        case Right(id) =>
          if tenants.values.exists(_.id == id) then
            Left(SupervisorError.AlreadyExists(s"tenant already exists: $id"))
          else
            val withId = t.copy(
              id = id,
              displayName = if t.displayName.trim.nonEmpty then t.displayName.trim else id
            )
            // Every new tenant gets the four protected built-ins (BuiltinRbac), in the same
            // transaction as the tenant row so a partial failure leaves no orphans.
            val builtins = BuiltinRbac.rowsFor(withId.id)
            store.createTenantWithBuiltins(withId, builtins)
            tenants.put(withId.id, withId)
            builtins.roles.foreach(rbacResolver.putRole)
            builtins.groups.foreach(rbacResolver.putGroup)
            builtins.permissions.foreach(rbacResolver.putRolePermission)
            builtins.poolGrants.foreach(rbacResolver.putPoolPermission)
            invalidateEffectiveCache()
            publish.topologyChanged()
            events.emit(ManagerEvent.TenantCreated(withId.id))
            Right(withId)
    }
  }

  /** Disable or enable a tenant. Disabled, its pools run no node and start none (reconcile stops
    * them, [[tenantDisabled]]), its data-plane sessions are refused at the handshake and, through
    * the policy version the flag moves (Liquibase 0060), an open one on its next statement. The
    * pools are reconciled here at once, each under its lock, so the nodes stop (or, on enable,
    * start again) without waiting for the leader's next pass; a pool that fails is left to it.
    */
  def setTenantDisabled(name: String, disabled: Boolean): IO[Either[SupervisorError, Tenant]] =
    IO.blocking {
      withCacheRecovery("setTenantDisabled") {
        getTenant(name) match
          case None    => Left(SupervisorError.NotFound(s"tenant not found: $name"))
          case Some(t) =>
            val updated = t.copy(disabled = disabled)
            store.upsertTenant(updated)
            tenants.put(updated.id, updated)
            if t.disabled != disabled then
              // As for the ACL columns: the generation first, so this replica's open sessions
              // run their gates again even when the version read fails.
              policyVersions.advance()
              policyVersions.publish(policyVersions.readAfterMutation())
            publish.topologyChanged()
            Right(updated)
      }
    }.flatTap {
      case Right(t) =>
        pools.toList
          .filter { case (key, _) => key.tenant == t.id }
          .foldLeft(IO.unit) { case (acc, (key, state)) =>
            acc *> reconcilePool(key, state).void.handleErrorWith(e =>
              IO.delay(
                logger.warn(
                  s"setTenantDisabled: reconciling $key failed, left to reconcile: ${e.getMessage}"
                )
              )
            )
          }
      case Left(_) => IO.unit
    }

  /** Store the tenant's sign-in state as given: provider, provider config and client secret, the
    * complete state [[ai.starlake.quack.ondemand.auth.TenantSignInWrite]] computed in the REST
    * handler, which owns the write rules so the supervisor stays storage-only (the provider is
    * still checked here). Existing users/roles/groups unchanged. `authClientSecret` has no default:
    * a caller that forgot it would silently clear a stored secret.
    */
  def setTenantAuth(
      name: String,
      authProvider: String,
      authConfig: Map[String, String],
      authClientSecret: Option[String]
  ): IO[Either[SupervisorError, Tenant]] = IO.blocking {
    withCacheRecovery("setTenantAuth") {
      if !Tenant.ValidAuthProviders.contains(authProvider) then
        Left(
          SupervisorError.InvalidArgument(
            s"authProvider must be one of ${Tenant.ValidAuthProviders.toList.sorted.mkString(", ")}"
          )
        )
      else
        getTenant(name) match
          case None    => Left(SupervisorError.NotFound(s"tenant not found: $name"))
          case Some(t) =>
            val updated = t.copy(
              authProvider = authProvider,
              authConfig = authConfig,
              authClientSecret = authClientSecret
            )
            store.upsertTenant(updated)
            tenants.put(updated.id, updated)
            publish.topologyChanged()
            Right(updated)
    }
  }

  /** Patch a tenant's data-access authorization settings. Omitted field = keep, "" = clear. The
    * mode must be exactly `qod` or `opa` (or "" for the manager default); opa mode with no
    * effective URL (tenant's or `managerUrl`) is refused. A refusal is an `InvalidArgument` whose
    * message is `<code>: <text>`. Fires topologyChanged so HA replicas reload the row (the OPA
    * decision cache keys on the settings fingerprint, so no explicit flush is needed).
    */
  def setTenantAcl(
      name: String,
      patch: ai.starlake.quack.model.TenantAclPatch,
      managerUrl: String,
      managerMode: String
  ): IO[Either[SupervisorError, Tenant]] = IO.blocking {
    import ai.starlake.quack.model.TenantAcl
    withCacheRecovery("setTenantAcl") {
      getTenant(name) match
        case None    => Left(SupervisorError.NotFound(s"tenant not found: $name"))
        case Some(t) =>
          def trimmed(v: Option[String], cur: Option[String]): Option[String] =
            v.fold(cur)(s => Option(s).map(_.trim).filter(_.nonEmpty))
          val opaUrl = trimmed(patch.opaUrl, t.acl.opaUrl)
          // The stored bearer was issued for the stored URL: it never follows a URL change.
          // A new URL keeps a token only when the same patch supplies it.
          val keptToken = if opaUrl == t.acl.opaUrl then t.acl.opaToken else None
          val acl       = t.acl.copy(
            // Not trimmed: the mode is matched exactly, so " opa" is refused, not normalized.
            mode = patch.mode.fold(t.acl.mode)(s => Option(s).filter(_.nonEmpty)),
            opaUrl = opaUrl,
            opaPolicyPath = trimmed(patch.opaPolicyPath, t.acl.opaPolicyPath),
            opaToken = patch.opaToken.fold(keptToken)(s => Option(s).filter(_.nonEmpty)),
            sendStatementText = patch.sendStatementText.getOrElse(t.acl.sendStatementText)
          )
          val invalid: Option[(String, String)] =
            if acl.mode.exists(m => !TenantAcl.ValidModes.contains(m)) then
              Some(
                "invalid_acl_mode" ->
                  "mode must be one of qod, opa (or empty for the manager default)"
              )
            else if acl.opaUrl.exists(u => !TenantAcl.validUrl(u)) then
              Some("invalid_opa_url" -> TenantAcl.InvalidUrlMessage)
            else if acl.opaPolicyPath.exists(p => !TenantAcl.validPolicyPath(p)) then
              Some(
                "invalid_opa_policy_path" ->
                  "opaPolicyPath must be slash-separated identifiers, e.g. qod/authz"
              )
            else if acl.isOpa(managerMode) && acl.effectiveUrl(managerUrl).isEmpty then
              Some(
                "opa_url_required" ->
                  "opa mode needs an opaUrl on the tenant or QOD_OPA_URL on the manager"
              )
            else None
          invalid match
            case Some((code, msg)) => Left(SupervisorError.InvalidArgument(s"$code: $msg"))
            case None              =>
              val updated = t.copy(acl = acl)
              // Column-scoped: the acl write and a concurrent full-row tenant write
              // (setTenantAuth / setTenantDisabled) can never revert each other.
              store.updateTenantAcl(updated.id, acl)
              tenants.put(updated.id, updated)
              // The ACL columns bump the tenant's policy version (Liquibase 0050). The generation
              // moves first: open sessions re-run their pool gate (QoD grants or OPA) even when
              // the version read fails.
              policyVersions.advance()
              policyVersions.publish(policyVersions.readAfterMutation())
              publish.topologyChanged()
              Right(updated)
    }
  }

  /** Set (Some) or clear (None) a tenant's maximum personal access token lifetime. The caller
    * validated the value (`PatLifetime.valueError`); a value under 1 clears, as the store writes
    * it. Column-scoped, so it never reverts a concurrent tenant write. Moves no policy version: a
    * token's lifetime changes no node verdict. Fires topologyChanged so HA replicas reload the row
    * (only responses read it there: the token checks read the column in SQL).
    */
  def setTenantPatMaxTtl(name: String, sec: Option[Long]): IO[Either[SupervisorError, Tenant]] =
    IO.blocking {
      withCacheRecovery("setTenantPatMaxTtl") {
        getTenant(name) match
          case None    => Left(SupervisorError.NotFound(s"tenant not found: $name"))
          case Some(t) =>
            val stored = sec.filter(_ > 0)
            store.updateTenantPatMaxTtl(t.id, stored)
            val updated = t.copy(patMaxTtlSec = stored)
            tenants.put(updated.id, updated)
            publish.topologyChanged()
            Right(updated)
      }
    }

  /** Whether `tenantId`'s statements keep their access record: its own setting, else the manager's
    * `default`. Read from the cached row on every statement.
    */
  def recordsAccessDecisions(tenantId: String, default: Boolean): Boolean =
    getTenantById(tenantId).flatMap(_.accessDecisions).getOrElse(default)

  /** Set whether a tenant's statements keep their access record (None: the manager's default).
    * Moves no policy version: it changes no verdict. The other replicas reload the row.
    */
  def setTenantAccessDecisions(
      name: String,
      on: Option[Boolean]
  ): IO[Either[SupervisorError, Tenant]] =
    IO.blocking {
      withCacheRecovery("setTenantAccessDecisions") {
        getTenant(name) match
          case None    => Left(SupervisorError.NotFound(s"tenant not found: $name"))
          case Some(t) =>
            store.updateTenantAccessDecisions(t.id, on)
            // Atomic, so a concurrent write of another field of the row is not lost.
            val updated = tenants.updateWith(t.id)(_.map(_.copy(accessDecisions = on)))
            publish.topologyChanged()
            Right(updated.getOrElse(t.copy(accessDecisions = on)))
      }
    }

  /** The tenant's MCP OAuth opt-out was written (by `tenant/setMcpOAuth`): the cached row takes it,
    * in one atomic update so a concurrent write of another field of the row is not lost, and the
    * other replicas reload theirs. Moves no policy version: the opt-out changes no node verdict,
    * and every token check reads the column in SQL.
    */
  def mcpOAuthOptOutChanged(tenantId: String, disabled: Boolean): Unit =
    withCacheRecovery("mcpOAuthOptOutChanged") {
      val _ = tenants.updateWith(tenantId)(_.map(_.copy(mcpOAuthDisabled = disabled)))
      publish.topologyChanged()
    }

  /** Tenant-scoped user lookup, same query as handshake gate 2 (superuser rows included). */
  def findUserForLogin(
      tenantId: String,
      username: String
  ): Option[ai.starlake.quack.ondemand.state.RbacUser] =
    store.findUserForLogin(tenantId, username)

  def deleteTenant(name: String): IO[Either[SupervisorError, Unit]] = IO.blocking {
    withCacheRecovery("deleteTenant") {
      getTenant(name) match
        case None    => Left(SupervisorError.NotFound(s"tenant not found: $name"))
        case Some(t) =>
          val tdbs = tenantDbs.values.filter(_.tenantId == t.id).toList
          // Symmetric with deleteTenantDb's guard: the in-memory poolRows cache alone can miss a
          // DB-only stray pool row (crash orphan, or a peer replica's fresh pool the LISTEN/NOTIFY
          // hasn't propagated yet), which would otherwise pass this guard and then hit
          // store.deleteTenantDb's FK RESTRICT partway through the per-tenant-db delete loop below
          // - a bodyless 500 AND a non-atomic partial deletion. Union both sources across every
          // tenant-db and fail closed. Same TOCTOU caveat as deleteTenantDb: read-then-delete is
          // not transacted.
          val activePoolIds =
            tdbs.flatMap(td => poolRows.values.filter(_.tenantDbId == td.id).map(_.id)).toSet ++
              tdbs.flatMap(td => store.listPools(td.id).map(_.id)).toSet
          if activePoolIds.nonEmpty then
            Left(
              SupervisorError.Conflict(
                s"tenant '$name' has ${activePoolIds.size} pool(s); stop them first"
              )
            )
          else
            tdbs.foreach { td =>
              store.deleteTenantDb(td.id)
              // Same tombstone stamp as deleteTenantDb: a cascaded delete must not strand a
              // managed prefix un-eligible, or its objects would be billed forever.
              stampManagedPrefixDeleted(td.id, td.name, purgeManagedData = false)
              removeTenantDbRow(td.id)
              try onTenantDbDeleted(name.toLowerCase(Locale.ROOT), td.name)
              catch case _: Throwable => ()
              dropCatalogDatabase(td, "deleteTenant")
              events.emit(ManagerEvent.TenantDbDeleted(name, td.name))
            }
            if tdbs.nonEmpty then dataFoldersChanged()
            // Deletes the tenant's users too, with their tokens and S3 credentials (#265).
            store.deleteTenant(t.id)
            invalidateEffectiveCache()
            tenants.remove(t.id)
            // The store cascaded the tenant's locations away, and its workload issuers.
            locationCache.remove(t.id)
            workloadIssuerCache.remove(t.id)
            publish.topologyChanged()
            events.emit(ManagerEvent.TenantDeleted(name))
            Right(())
    }
  }

  // ---------- TenantDb API ----------

  /** The Postgres database of a deleted row, on QoD's own server. Only a DuckLake row of that
    * server has one there: a create makes none for any other kind, and a catalog on another server
    * is its owner's, so what is left in place is logged where the default log level shows it. The
    * control-plane database is never dropped, whatever a row is named.
    */
  private def dropCatalogDatabase(td: TenantDb, ctx: String): Unit =
    if td.kind == TenantDbKind.DuckLake then
      if !TenantDb.onDefaultServer(td.metastore, defaultMetastore) then
        logger.error(
          s"$ctx: tenant-db row '${td.name}' removed; its catalog database lies on its own server, " +
            "where QoD drops nothing: drop it there once it is no longer wanted"
        )
      else if defaultMetastore.get("dbName").contains(td.name) then
        logger.error(
          s"$ctx: tenant-db row '${td.name}' removed; it is named after the control-plane " +
            "database, which stays"
        )
      else
        stillUsed(td) match
          case Some(why) =>
            val db = td.metastore.getOrElse("dbName", td.name)
            logger.error(
              s"$ctx: tenant-db row '${td.name}' removed; no Postgres database is dropped, as " +
                s"$why. Its catalog stays in database '$db', and a later create that names it " +
                "opens it"
            )
          case None =>
            dbAdmin.dropDatabase(td.name) match
              case Right(_)  => ()
              case Left(err) =>
                logger.warn(
                  s"$ctx: control-plane row removed but DROP DATABASE \"${td.name}\" failed: $err"
                )

  /** Why a removed row's Postgres database is not QoD's to drop. A branch's database is the
    * manager's own copy of its parent's, and goes whole.
    */
  private def stillUsed(td: TenantDb): Option[String] =
    if td.branchOf.isDefined then None
    else if TenantDb.metadataSchema(td.metastore).isDefined then
      Some("it opened a catalog that was already there (metadataSchema)")
    else if td.metastore.get("dbName").exists(n => n.nonEmpty && n != td.name) then
      Some("its catalog is in a database of another name")
    else if tenantDbs.values.exists(o =>
        o.id != td.id && o.kind == TenantDbKind.DuckLake &&
          TenantDb.onDefaultServer(o.metastore, defaultMetastore) &&
          o.metastore.getOrElse("dbName", o.name) == td.name
      )
    then Some("another database row uses it")
    else
      dbAdmin.catalogSchemas(td.name) match
        case Left(err)  => Some(s"its schemas could not be read: $err")
        case Right(all) =>
          val others = all.filterNot(_ == TenantDb.catalogSchema(td.metastore))
          Option.when(others.nonEmpty)(
            s"it holds a DuckLake catalog in ${others.map(s => s"'$s'").mkString(", ")}"
          )

  /** Where a new DuckLake row that names no data path lies, stored on the row so that it cannot
    * move: beside the manager's default data path, under its own composed name. A deployment with
    * no default to place it by is refused, and so is a place another row's folder overlaps, naming
    * no one.
    */
  private def derivedDataPath(name: String): Either[SupervisorError, String] =
    defaultMetastore
      .get("dataPath")
      .map(_.trim)
      .filter(_.nonEmpty)
      .flatMap(PoolSupervisor.siblingDataPath(_, name)) match
      case None =>
        Left(
          SupervisorError.InvalidArgument(
            "no data path named, and this deployment has no default data path to place one by: " +
              "use managed storage, or ask a superuser to name one"
          )
        )
      case Some(path) =>
        if dataPaths().exists(ai.starlake.quack.edge.authz.location.DataFolders.overlap(path, _))
        then
          Left(
            SupervisorError.DataPathTaken(
              s"the data folder of database name '$name' is taken on this server: choose another " +
                "name"
            )
          )
        else Right(path)

  /** Why a path an untrusted writer names cannot be theirs: it lies at, under or above a folder the
    * location rules deny, naming no one. Unreadable, the set refuses.
    */
  private def namedDataPathTaken(path: String): Option[SupervisorError] =
    dataFolderDenySet() match
      case Left(why)      => Some(SupervisorError.Internal(why))
      case Right(folders) =>
        Option.when(
          folders.exists(ai.starlake.quack.edge.authz.location.DataFolders.overlap(path, _))
        )(
          SupervisorError.DataPathTaken(
            "the data path named overlaps a folder another database holds on this server: " +
              "choose another path"
          )
        )

  /** Why the data folder of `td`, a row a trusted writer makes or moves, cannot be its own: it lies
    * at, under or above that of another database, or of a dropped managed one not purged yet. The
    * orphan step of a DuckLake database's maintenance deletes every file under its data path that
    * its own catalog does not know, so two duckdb-file rows are not compared. The default data path
    * and the folder of a dropped database do not count, unlike in [[namedDataPathTaken]]: a
    * superuser may use the first, and take the second over.
    */
  private def ownFolderTaken(td: TenantDb): Option[SupervisorError] =
    import ai.starlake.quack.edge.authz.location.{DataFolders, LocalRealPath}
    def folderOf(o: TenantDb): Option[String] = Option(dataPathOf(o).trim).filter(_.nonEmpty)
    val lake                                  = td.kind == TenantDbKind.DuckLake
    folderOf(td).filter(_ => td.kind != TenantDbKind.InMemory).flatMap { folder =>
      val rows = tenantDbs.values.toList
        .filter(o => o.id != td.id && o.kind != TenantDbKind.InMemory)
        .filter(o => lake || o.kind == TenantDbKind.DuckLake)
        .flatMap(o => folderOf(o).map(s"database '${o.name}'" -> _))
      val dropped = store
        .unpurgedManagedPrefixes()
        .filterNot(p => p.id == td.id || tenantDbs.contains(p.id))
        .map(p => s"the dropped database '${p.tenantDbName}'" -> p.prefix)
      (rows ++ dropped).collectFirst {
        case (who, other) if DataFolders.overlap(folder, other, LocalRealPath.of) =>
          SupervisorError.DataPathTaken(
            s"the data path overlaps the folder of $who: choose another path, as maintenance on " +
              "one would delete the other's files"
          )
      }
    }

  /** The Postgres database of a new DuckLake row of QoD's own server. A create that may adopt keeps
    * whatever is there; any other refuses a database already held by another tenant's row, or
    * holding anything at all, and reuses an empty one: what a crash between the create and the
    * row's write leaves. The refusal names no one. Its reads are not atomic with the create: two
    * creates composing one name, which only an older tenant holding `_` can do, may both pass.
    */
  private def provisionCatalogDatabase(
      name: String,
      tenantId: String,
      adoptExistingDatabase: Boolean
  ): Either[SupervisorError, Unit] =
    val taken: Either[String, Boolean] =
      if adoptExistingDatabase then Right(false)
      else if tenantDbs.values.exists(o => o.name == name && o.tenantId != tenantId) then
        Right(true)
      else dbAdmin.holdsAnything(name)
    val failed = (err: String) =>
      SupervisorError.Internal(s"failed to provision Postgres database '$name': $err")
    taken match
      case Left(err)   => Left(failed(err))
      case Right(true) =>
        Left(
          SupervisorError.DatabaseNameTaken(
            s"database name '$name' is taken on this server: choose another name"
          )
        )
      case Right(false) => dbAdmin.createDatabase(name).left.map(failed)

  def createTenantDb(
      tenantName: String,
      suffix: String,
      kind: TenantDbKind,
      metastore: Map[String, String],
      dataPath: String,
      objectStore: Map[String, String] = Map.empty,
      defaultDatabase: Option[String] = None,
      defaultSchema: Option[String] = None,
      initSql: String = "",
      /** Whether a superuser or the manager wrote `initSql` (nodes run it as written) rather than a
        * tenant admin (nodes run it under the tenant initSql allowlist). An empty `initSql` is
        * stored trusted whatever this says ([[InitSqlTrust.onCreate]]).
        */
      initSqlTrusted: Boolean = false,
      /** Carve this database's storage out of the operator-managed bucket: the caller supplies
        * neither `dataPath` nor `objectStore`, and both are resolved here from [[managedStore]]
        * (prefix keyed by the freshly minted surrogate id, credentials from the config block).
        * Refused when managed storage is not configured. The REST layer additionally refuses it
        * together with a caller-supplied dataPath/objectStore and on non-DuckLake kinds.
        */
      managedStorage: Boolean = false,
      /** Encrypt this database's data at rest. For `kind=ducklake` the flag alone is enough:
        * DuckLake mints a key per Parquet file into its own catalog. For `kind=duckdb-file` a
        * single key is needed on every ATTACH, so one is minted here when the caller supplied none,
        * and stored in the metastore map where `TenantDb.SecretKeys` keeps it out of every
        * response. Create-time only: neither engine can encrypt an existing database in place.
        */
      encrypted: Boolean = false,
      /** Attach the file read-only on every node. `kind=duckdb-file` only, create-time only. */
      readOnly: Boolean = false,
      gateBypass: Boolean = false,
      /** Whether a superuser or the manager writes this row: it may then take over a Postgres
        * database that already holds something, and choose what [[TenantDb.superuserChoiceError]]
        * guards, as `TenantDbPatch.writerTrusted` says on an update. No default: every caller
        * states it. A manifest import does not come here, and adopts by writing its rows.
        */
      writerTrusted: Boolean
  ): IO[Either[SupervisorError, TenantDb]] =
    gateCheck(
      ai.starlake.quack.spi.StructureMutation.CreateTenantDb(tenantName.toLowerCase(Locale.ROOT)),
      gateBypass
    ).flatMap {
      case Left(reason) => IO.pure(Left(SupervisorError.QuotaExceeded(reason)))
      case Right(())    =>
        IO.blocking {
          withCacheRecovery("createTenantDb") {
            // The rule judges the name made here, not the tenant's part: a tenant made before the
            // rule goes on making databases of legal names.
            val tn       = tenantName.toLowerCase(Locale.ROOT)
            val composed = Names.normalizeTenantDbName(tenantName, suffix).flatMap { full =>
              Names.databaseNameRefusal(tn, full).toLeft(full)
            }
            composed match
              case Left(err)   => Left(SupervisorError.InvalidName(err))
              case Right(full) =>
                // What only a superuser chooses, for a writer stating it is not one. REST and MCP
                // have asked already (TenantDbHandlers.createRefusal), so that a refused write
                // never reaches their initSql check.
                val choice = Option
                  .when(!writerTrusted)(
                    TenantDb.superuserChoiceError(
                      None,
                      kind,
                      dataPath,
                      metastore,
                      objectStore,
                      metastore,
                      objectStore,
                      managedRow = false
                    )
                  )
                  .flatten
                lazy val namedTaken = namedDataPathTaken(dataPath)
                // A DuckLake row that names no path anywhere: QoD's to place, for every caller.
                lazy val placed: Option[Either[SupervisorError, String]] = Option.when(
                  kind == TenantDbKind.DuckLake && dataPath.isEmpty && !managedStorage &&
                    !metastore.get("dataPath").exists(_.trim.nonEmpty)
                )(derivedDataPath(full))
                getTenant(tn) match
                  case None => Left(SupervisorError.NotFound(s"tenant not found: $tn"))
                  case Some(_) if managedStorage && managedStore.forall(!_.enabled) =>
                    Left(
                      SupervisorError.InvalidArgument(
                        "managed storage is not configured: set QOD_MANAGED_STORE_ENABLED " +
                          "and its credentials"
                      )
                    )
                  case Some(t)
                      if tenantDbs.values.exists(td => td.tenantId == t.id && td.name == full) =>
                    Left(
                      SupervisorError.AlreadyExists(
                        s"tenant-db '$full' already exists in tenant '$tn'"
                      )
                    )
                  case Some(_) if choice.isDefined =>
                    Left(SupervisorError.SuperuserChoice(choice.get))
                  case Some(_) if !writerTrusted && dataPath.nonEmpty && namedTaken.isDefined =>
                    Left(namedTaken.get)
                  case Some(_) if placed.exists(_.isLeft) =>
                    Left(placed.flatMap(_.left.toOption).get)
                  case Some(t) =>
                    // Per-kind prep. DuckLake auto-injects dbName and pre-provisions the Postgres
                    // database + metadata tables; DuckDbFile and InMemory skip both.
                    val effectiveMeta = kind match
                      // With a metadataSchema the lake is already there, in whatever database
                      // the superuser names.
                      case TenantDbKind.DuckLake =>
                        if TenantDb.metadataSchema(metastore).isDefined &&
                          metastore.get("dbName").exists(_.nonEmpty)
                        then metastore
                        else metastore.updated("dbName", full)
                      case TenantDbKind.DuckDbFile =>
                        // A DuckDB file needs the same key on every ATTACH forever. Mint one when
                        // the caller supplied none (path A); keep theirs when they did (path B).
                        // Validation has already refused a key without `encrypted`, and refused a
                        // key carrying a literal-breaking metacharacter.
                        if encrypted && !metastore
                            .get(TenantDb.EncryptionKeyName)
                            .exists(_.nonEmpty)
                        then metastore.updated(TenantDb.EncryptionKeyName, EncryptionKeyGen.mint())
                        else metastore
                      case TenantDbKind.InMemory => metastore

                    // Minted up front: a managed prefix is keyed by this id, so a recreated
                    // database of the same name never lands on its predecessor's data.
                    val id         = newId("td")
                    val managedCfg =
                      if managedStorage then managedStore.filter(_.enabled) else None
                    // `full` is `<tenant>_<suffix>` and ManagedPrefix.dataPath re-joins its
                    // (tenant, dbName) arguments with an underscore, so the db-name piece fed
                    // here is `full` minus its tenant prefix. Result: the spec's shape
                    // `s3://<bucket>/<tenant>_<dbname>-<id8>/`.
                    val effectiveDataPath = managedCfg.fold(
                      placed.flatMap(_.toOption).getOrElse(dataPath)
                    ) { cfg =>
                      ManagedPrefix.dataPath(cfg.bucket, tn, full.stripPrefix(s"${tn}_"), id)
                    }
                    val effectiveObjectStore =
                      managedCfg.fold(objectStore)(ManagedPrefix.objectStoreFor)

                    /** Tombstone row for the managed prefix, written with the tenant-db row so no
                      * managed create can leave storage carved out with nothing to purge it. No-op
                      * for BYO / default-path databases.
                      */
                    def recordManagedPrefix(): Unit =
                      managedCfg.foreach { _ =>
                        store.insertManagedPrefix(
                          id,
                          tn,
                          full,
                          effectiveDataPath,
                          java.time.Instant.now().truncatedTo(java.time.temporal.ChronoUnit.MICROS)
                        )
                      }

                    val td = TenantDb(
                      id = id,
                      tenantId = t.id,
                      name = full,
                      kind = kind,
                      metastore = effectiveMeta,
                      dataPath = effectiveDataPath,
                      objectStore = effectiveObjectStore,
                      defaultDatabase = defaultDatabase,
                      defaultSchema = defaultSchema,
                      initSql = initSql,
                      initSqlTrusted = InitSqlTrust.onCreate(initSql, initSqlTrusted),
                      encrypted = encrypted,
                      readOnly = readOnly
                    )

                    // A row of another server: no CREATE DATABASE anywhere, its catalog is its
                    // owner's to manage.
                    val onDefault = TenantDb.onDefaultServer(effectiveMeta, defaultMetastore)
                    def invalid(msg: String): SupervisorError =
                      SupervisorError.InvalidArgument(s"invalid kind=${kind.wireValue}: $msg")
                    // A value that breaks a connection string says so, before the login rule reads
                    // it as another server. `validate` then adds what only a create requires.
                    val refused: Option[SupervisorError] =
                      TenantDb
                        .validateSafety(td)
                        .map(invalid)
                        .orElse(
                          TenantDb
                            .reservedAliasError(td.metastore)
                            .map(SupervisorError.ReservedName(_))
                        )
                        .orElse(
                          Option
                            .when(kind == TenantDbKind.DuckLake)(
                              TenantDb.ownLoginError(effectiveMeta, defaultMetastore)
                            )
                            .flatten
                            .map(SupervisorError.OwnLoginRequired(_))
                        )
                        .orElse(TenantDb.validate(td, defaultMetastore).map(invalid))
                        .orElse(takenCatalogName(td).map(invalid))
                        .orElse(
                          defaultDatabaseRefusal(td).map(SupervisorError.DefaultDatabaseMismatch(_))
                        )
                        .orElse(localFilesCreateRefusal(td))
                        .orElse(Option.when(writerTrusted)(ownFolderTaken(td)).flatten)
                    refused match
                      case Some(err) => Left(err)
                      case None      =>
                        kind match
                          case TenantDbKind.DuckLake =>
                            val makesDatabase =
                              onDefault && !TenantDb.opensExistingCatalog(td)
                            (if makesDatabase then
                               provisionCatalogDatabase(full, t.id, writerTrusted)
                             else Right(())) match
                              case Left(err) => Left(err)
                              case Right(_)  =>
                                // Pre-init the ducklake_* metadata tables so the first pool nodes
                                // don't race on `CREATE TABLE __ducklake_metadata`.
                                try
                                  duckLakeInitializer(
                                    TenantDb
                                      .withDefaults(effectiveMeta, defaultMetastore)
                                      .updated("dataPath", effectiveDataPath),
                                    encrypted,
                                    makesDatabase
                                  )
                                  store.upsertTenantDb(td)
                                  recordManagedPrefix()
                                  putTenantDbRow(td)
                                  dataFoldersChanged()
                                  publish.topologyChanged()
                                  events.emit(ManagerEvent.TenantDbCreated(tenantName, td.name))
                                  Right(td)
                                catch
                                  case t: DuckLakeInitializer.CatalogDatabaseMissingException =>
                                    Left(SupervisorError.CatalogDatabaseMissing(t.getMessage))
                                  case t: DuckLakeInitializer.PreInitMismatchException =>
                                    // Not transient: retrying reproduces the DATA_PATH or
                                    // encryption error on every future node spawn, so refuse to
                                    // create the tenant-db instead of the swallow-and-retry
                                    // handling below.
                                    logger.error(
                                      s"createTenantDb: DuckLake pre-init for '$full' refused: " +
                                        t.getMessage
                                    )
                                    Left(SupervisorError.Internal(t.getMessage))
                                  case t: Throwable =>
                                    store.upsertTenantDb(td)
                                    // The row is committed: the row and its pending mark or
                                    // failure go to the cache in one step (a retry drops the
                                    // mark of a row it does not find cached), even when the
                                    // managed prefix write then fails, whose error the create
                                    // still answers.
                                    try recordManagedPrefix()
                                    finally
                                      tenantDbRowLock.synchronized {
                                        putTenantDbRow(td)
                                        t match
                                          case _: DuckLakeInitializer.CatalogLockTimeoutException =>
                                            logger.warn(
                                              s"createTenantDb: DuckLake pre-init for '$full' " +
                                                s"failed; retried later. Cause: ${t.getMessage}"
                                            )
                                            duckLakeInitPending.put(td.id, t.getMessage)
                                          case _ =>
                                            recordInitFailure(
                                              td,
                                              "createTenantDb",
                                              t,
                                              System.currentTimeMillis()
                                            )
                                      }
                                    dataFoldersChanged()
                                    publish.topologyChanged()
                                    events.emit(ManagerEvent.TenantDbCreated(tenantName, td.name))
                                    Right(td)
                          case TenantDbKind.DuckDbFile | TenantDbKind.InMemory =>
                            store.upsertTenantDb(td)
                            recordManagedPrefix()
                            putTenantDbRow(td)
                            dataFoldersChanged()
                            publish.topologyChanged()
                            events.emit(ManagerEvent.TenantDbCreated(tenantName, td.name))
                            Right(td)
          }
        }
    }

  /** The refusal of a write that would leave a row [[localFilesBlock]] blocks: for every caller, on
    * a path the row names or one QoD derives. A manifest import does not come here: it writes the
    * row, and the row is blocked, so a backup always restores.
    */
  private def localFilesCreateRefusal(td: TenantDb): Option[SupervisorError] =
    localFilesBlock(td)
      .map(b => SupervisorError.LocalFilesOff(s"this database cannot run: ${b.sentence}"))
      .orElse(
        azureAccountBlock(td).map(b =>
          SupervisorError.AzureAccountRequired(s"this database cannot run: ${b.sentence}")
        )
      )

  /** Stamp the deleted tenant-db's managed-prefix tombstone: `deletedAt` now, `purgeEligibleAt`
    * `retainDays` later (or now when the caller asked for an immediate purge). The retention window
    * falls back to the config default when managed storage is not wired on this replica, so a row
    * written by another replica is never stranded permanently un-eligible. Already-stamped rows are
    * left alone: re-stamping would silently extend or shorten a window the purge worker may already
    * be acting on.
    */
  private def stampManagedPrefixDeleted(
      tenantDbId: String,
      tenantDbName: String,
      purgeManagedData: Boolean
  ): Unit =
    store.managedPrefix(tenantDbId) match
      case Some(row) if row.deletedAt.isEmpty =>
        val now        = java.time.Instant.now().truncatedTo(java.time.temporal.ChronoUnit.MICROS)
        val retainDays = managedStore.map(_.retainDays).getOrElse(7)
        val eligible   =
          if purgeManagedData then now
          else now.plus(retainDays.toLong, java.time.temporal.ChronoUnit.DAYS)
        store.markManagedPrefixDeleted(tenantDbId, now, eligible)
      case Some(_) => ()
      case None    =>
        if purgeManagedData then
          logger.warn(s"purgeManagedData ignored: '$tenantDbName' has no managed prefix")

  /** `purgeManagedData` makes a managed database's storage eligible for the purge worker
    * immediately instead of after `managedStore.retainDays`; the objects themselves are removed
    * asynchronously, so the call still returns as fast as a plain delete. Ignored with a WARN on a
    * BYO / default-path database, which has no managed prefix to purge.
    */
  def deleteTenantDb(
      tenantName: String,
      tenantDbName: String,
      purgeManagedData: Boolean = false
  ): IO[Either[SupervisorError, Unit]] =
    IO.blocking {
      withCacheRecovery("deleteTenantDb") {
        val tn = tenantName.toLowerCase(Locale.ROOT)
        getTenant(tn) match
          case None    => Left(SupervisorError.NotFound(s"tenant not found: $tn"))
          case Some(t) =>
            tenantDbs.values.find(td => td.tenantId == t.id && td.name == tenantDbName) match
              case None =>
                Left(
                  SupervisorError.NotFound(s"tenant-db '$tenantDbName' not found in tenant '$tn'")
                )
              case Some(td) =>
                // The store is the authoritative source, not just the in-memory cache: a DB-only
                // stray pool row (crash orphan, or a peer replica's fresh pool the LISTEN/NOTIFY
                // hasn't propagated yet) would pass an in-memory-only guard and then blow up on
                // store.deleteTenantDb's FK RESTRICT (qodstate_pool.tenant_db_id) as a bodyless
                // 500. Union both sources and fail closed - a DB-only row may be a live peer's
                // pool, never sweep it here. This read-then-delete pair is not transacted, so a
                // microseconds-wide TOCTOU window against a concurrent pool insert remains by
                // design; the FK RESTRICT is the backstop if that window is ever hit.
                val activePoolIds =
                  poolRows.values.filter(_.tenantDbId == td.id).map(_.id).toSet ++
                    store.listPools(td.id).map(_.id).toSet
                val liveBranches = store.listBranches(td.id, BranchStatus.Live)
                if liveBranches.nonEmpty then
                  Left(
                    SupervisorError.Conflict(
                      s"tenant-db '$tenantDbName' has ${liveBranches.size} live branch(es) " +
                        s"(${liveBranches.map(_.name).sorted.mkString(", ")}); discard or merge them first"
                    )
                  )
                else if activePoolIds.nonEmpty then
                  Left(
                    SupervisorError.Conflict(
                      s"tenant-db '$tenantDbName' has ${activePoolIds.size} pool(s); stop them first"
                    )
                  )
                else
                  store.deleteTenantDb(td.id)
                  stampManagedPrefixDeleted(td.id, tenantDbName, purgeManagedData)
                  removeTenantDbRow(td.id)
                  dataFoldersChanged()
                  dataPathBlocked.remove(td.id)
                  duckLakeInitPending.remove(td.id)
                  duckLakeInitFailed.remove(td.id)
                  duckLakeInitializedAs.remove(td.id)
                  // Its retry hold went with the row (removeTenantDbRow).
                  federationFailed.remove(td.id)
                  try onTenantDbDeleted(tn, tenantDbName)
                  catch case _: Throwable => ()
                  dropCatalogDatabase(td, "deleteTenantDb")
                  publish.topologyChanged()
                  events.emit(ManagerEvent.TenantDbDeleted(tenantName, tenantDbName))
                  Right(())
      }
    }

  /** Merge a patch into a tenant-db, persist, refresh caches, and restart every node of its pools
    * when node-affecting fields (metastore, objectStore, initSql) changed. Restart is all-at-once
    * via restartNode's path; per-node failures are collected, not thrown (reconcile heals).
    * Response-redacted keys (`TenantDb.SecretKeys`) and `metadataSchema` are preserved when
    * omitted; an empty value removes the key. For DuckLake on QoD's own server, clearing a required
    * key such as `pgPassword` reverts that key to the manager default at runtime. A metastore
    * naming another server brings its own login, a preserved password does not follow a change of
    * server, a row moving onto QoD's own server meets the rule of a create there, and only a
    * trusted writer chooses what [[TenantDb.superuserChoiceError]] guards.
    */
  def updateTenantDb(
      tenantName: String,
      dbName: String,
      patch: TenantDbPatch
  ): IO[Either[SupervisorError, TenantDbUpdateResult]] =
    IO.blocking {
      findTenantDb(tenantName, dbName).map { td =>
        // A branch holds its parent's objectStore.
        val managedRow = !patch.writerTrusted && patch.objectStore.isDefined &&
          store.managedPrefix(td.branchOf.getOrElse(td.id)).isDefined
        (td, managedRow)
      }
    }.flatMap {
      case None =>
        IO.pure(Left(SupervisorError.NotFound(s"tenant-db $tenantName/$dbName not found")))
      case Some((td, managedRow)) =>
        // What a writer who is not a superuser is not shown of QoD's own server, left out, stays.
        val unshown =
          if !patch.writerTrusted && TenantDb.onDefaultServer(td.metastore, defaultMetastore) then
            td.metastore.filter((k, _) => TenantDb.isServerAddressKey(k))
          else Map.empty[String, String]
        val merged = td.copy(
          metastore = patch.metastore
            .fold(td.metastore)(sent =>
              TenantDb.withMetadataSchemaKept(
                td.metastore,
                sent,
                unshown ++ mergeSecretKeys(td.metastore, sent)
              )
            ),
          objectStore = patch.objectStore.fold(td.objectStore)(mergeSecretKeys(td.objectStore, _)),
          defaultDatabase = patch.defaultDatabase.fold(td.defaultDatabase)(nonBlank),
          defaultSchema = patch.defaultSchema.fold(td.defaultSchema)(nonBlank),
          initSql = patch.initSql.getOrElse(td.initSql),
          initSqlTrusted = InitSqlTrust.afterWrite(
            td.initSql,
            td.initSqlTrusted,
            patch.initSql,
            patch.writerTrusted
          )
        )
        // What only a superuser chooses comes first, whatever else the update holds.
        val choice: Option[SupervisorError] =
          Option
            .when(!patch.writerTrusted)(
              Option
                .when(TenantDb.onDefaultServer(td.metastore, defaultMetastore))(
                  TenantDb.unshownServerKeyError(patch.metastore.getOrElse(Map.empty))
                )
                .flatten
                .orElse(
                  TenantDb.superuserChoiceError(
                    Some(td),
                    td.kind,
                    merged.dataPath,
                    merged.metastore,
                    merged.objectStore,
                    patch.metastore.getOrElse(Map.empty),
                    patch.objectStore.getOrElse(Map.empty),
                    managedRow
                  )
                )
            )
            .flatten
            .map(SupervisorError.SuperuserChoice(_))
        // The stored row's result is what is judged: a secret the update leaves out is kept.
        val refused: Option[SupervisorError] =
          Option
            .when(merged.kind == TenantDbKind.DuckLake)(patch.metastore)
            .flatten
            .flatMap { sent =>
              // Not reached while `choice` above refuses an untrusted writer's change of dbName
              // first, so REST and MCP never answer this: a second line under that rule.
              Option
                .when(!patch.writerTrusted)(TenantDb.dbNameChangeError(td, merged.metastore))
                .flatten
                .map(SupervisorError.DbNameFixed(_))
                .orElse(
                  // A row whose server this update leaves as it is stays as it was, an old row
                  // with no login included.
                  TenantDb
                    .movedPasswordError(td.metastore, merged.metastore, sent, defaultMetastore)
                    .orElse(
                      Option
                        .when(
                          TenantDb
                            .changedServerKeys(Some(td), td.kind, merged.metastore, sent)
                            .nonEmpty
                        )(TenantDb.ownLoginError(merged.metastore, defaultMetastore))
                        .flatten
                    )
                    .map(SupervisorError.OwnLoginRequired(_))
                )
            }
        // An update that leaves a row as blocked as it found it stays open: it may be the fix.
        val blockedByUpdate =
          if localFilesBlock(td).orElse(azureAccountBlock(td)).isDefined then None
          else localFilesCreateRefusal(merged)
        // A defaultDatabase the row would hold that names another catalog than its nodes resolve
        // in: refused when the update sends one, or when it moves the catalog away from a stored
        // value that matched. A row stored with such a value keeps taking updates that leave both
        // alone, as nothing reads the value (`defaultDatabaseRefusal`).
        val defaultDatabaseMismatch =
          defaultDatabaseRefusal(merged)
            .filter(_ => patch.defaultDatabase.isDefined || defaultDatabaseRefusal(td).isEmpty)
            .map(SupervisorError.DefaultDatabaseMismatch(_))
        // A catalog alias the update moves to QoD's reserved prefix (decision 15); a stored one the
        // update leaves as it is, in any case, keeps taking updates.
        val aliasMoved =
          ai.starlake.sql.IdentifierFold.fold(TenantDb.catalogAlias(merged.metastore)) !=
            ai.starlake.sql.IdentifierFold.fold(TenantDb.catalogAlias(td.metastore))
        val reservedAlias =
          TenantDb
            .reservedAliasError(merged.metastore)
            .filter(_ => aliasMoved)
            .map(SupervisorError.ReservedName(_))
        // Only a row the update moves: one stored in a shared folder keeps taking other updates.
        lazy val folderTaken =
          Option.when(dataPathOf(merged) != dataPathOf(td))(ownFolderTaken(merged)).flatten
        val takenAlias =
          takenCatalogName(merged)
            .filter(_ => aliasMoved)
            .map(msg => SupervisorError.InvalidArgument(s"invalid: $msg"))
        (
          choice,
          TenantDb.validateSafety(merged),
          TenantDb
            .metadataSchemaChangeError(td, merged)
            .map(msg => SupervisorError.InvalidArgument(s"invalid: $msg"))
            .orElse(refused)
            .orElse(reservedAlias)
            .orElse(takenAlias)
            .orElse(defaultDatabaseMismatch)
            .orElse(blockedByUpdate)
            .orElse(folderTaken)
        ) match
          case (Some(err), _, _) => IO.pure(Left(err))
          case (_, Some(msg), _) =>
            IO.pure(Left(SupervisorError.InvalidArgument(s"invalid: $msg")))
          case (_, _, Some(err))  => IO.pure(Left(err))
          case (None, None, None) =>
            // Keys the manager config can stand in for: dropping one of these from a
            // ducklake row is "revert to default", not a contract violation. duckdb-file
            // has no default-merge contract on create, so it keeps the strict guard.
            val defaultedKeys =
              if merged.kind == TenantDbKind.DuckLake then
                TenantDb.defaultedMetastoreKeys(
                  TenantDb.inheritedDefaults(merged.metastore, defaultMetastore)
                )
              else Set.empty[String]
            val droppedRequired =
              (td.metastore.keySet & TenantDb.requiredMetastoreKeys(merged.kind)) --
                merged.metastore.keySet -- defaultedKeys
            // A duckdb-file database is encrypted with ONE key, fixed when the file was created,
            // and neither DuckDB nor the manager can re-key or decrypt it in place: a row whose
            // stored key no longer matches the file's is a file nobody can ever open again.
            // mergeSecretKeys preserves the key when the incoming map omits it (that is how a
            // redacted round-trip survives), but a supplied value overwrites it and a supplied
            // EMPTY value drops it entirely, both silently. Refuse either, here rather than in
            // validateSafety, which only sees the merged row and cannot tell a rotation from the
            // create that first set the key.
            val storedEncryptionKey = encryptionKeyOf(td.metastore)
            val mergedEncryptionKey = encryptionKeyOf(merged.metastore)
            if droppedRequired.nonEmpty then
              IO.pure(
                Left(
                  SupervisorError.InvalidArgument(
                    s"invalid: metastore update drops required key(s) ${droppedRequired.mkString(", ")}; " +
                      "send the full map (pgPassword may be omitted, it is preserved)"
                  )
                )
              )
            else if storedEncryptionKey.isDefined && mergedEncryptionKey != storedEncryptionKey then
              IO.pure(
                Left(
                  SupervisorError.InvalidArgument(
                    "invalid: encryptionKey cannot be changed on an existing database: the file " +
                      "was encrypted with the stored key when it was created and neither engine " +
                      "can re-key or decrypt it in place, so a new or empty value would leave it " +
                      "permanently unopenable. Omit encryptionKey to keep the stored one; to use " +
                      "a different key, create a new database and copy the data."
                  )
                )
              )
            else {
              val nodeAffecting = PoolSupervisor.nodeAffectingChange(td, merged)
              // The one IO mutator that changes a decision input (the data-folder deny set): its
              // store block holds a permit of the versions lock, as every withCacheRecovery body.
              val refresh = withCacheRecoveryIO("updateTenantDb") {
                IO.blocking(mutation {
                  store.upsertTenantDb(merged)
                  // Node-affecting edit is the documented remediation for a boot-time
                  // DataPathMismatchException, so clear any block rather than skipping this
                  // tenant-db's pools forever. Optimistic: a wrong fix re-blocks on the next boot.
                  // Cleared in one step with the row write, under the row lock, so the block an
                  // init of the new row records afterwards stands.
                  // Decided against the row in the cache when the new one replaces it, not the one
                  // read before the update: a concurrent update may have published this very row
                  // already, and an init of it recorded its block since.
                  beforeUpdateRowWriteForTest(merged.id)
                  tenantDbRowLock.synchronized {
                    val changesNodes =
                      tenantDbs.get(merged.id).forall(PoolSupervisor.nodeAffectingChange(_, merged))
                    putTenantDbRow(merged)
                    if changesNodes then dataPathBlocked.remove(merged.id)
                  }
                  afterUpdateRowWriteForTest(merged.id)
                  if merged.metastore != td.metastore || merged.dataPath != td.dataPath ||
                    merged.objectStore != td.objectStore
                  then dataFoldersChanged()
                  // Unlocked read-modify-write; self-heals via restore()/NOTIFY.
                  pools.foreach { case (key, state) =>
                    if key.tenant == tenantName.toLowerCase(
                        Locale.ROOT
                      ) && key.tenantDb == merged.name
                    then
                      pools.put(
                        key,
                        state.copy(
                          metastore = effectiveMetastoreFor(merged),
                          s3 = merged.objectStore,
                          dbInitSql = merged.initSql,
                          dbInitSqlTrusted = merged.initSqlTrusted,
                          defaultSchema = merged.defaultSchema
                        )
                      )
                  }
                  if merged.metastore != td.metastore then
                    try onTenantDbChanged(tenantName.toLowerCase(Locale.ROOT), merged.name)
                    catch case _: Throwable => ()
                  publish.topologyChanged()
                })
              }
              val restarts =
                if !nodeAffecting then IO.pure((List.empty[String], List.empty[(String, String)]))
                else
                  IO.delay {
                    pools.toList.collect {
                      case (key, state)
                          if key.tenant == tenantName.toLowerCase(
                            Locale.ROOT
                          ) && key.tenantDb == merged.name =>
                        state.nodes.map(n => (key, n.nodeId))
                    }.flatten
                  }.flatMap { targets =>
                    targets.foldLeft(IO.pure((List.empty[String], List.empty[(String, String)]))) {
                      case (acc, (key, nodeId)) =>
                        acc.flatMap { case (ok, failed) =>
                          restartNode(key, nodeId).attempt.map {
                            case Right(Right(())) => (ok :+ nodeId, failed)
                            case Right(Left(msg)) => (ok, failed :+ (nodeId -> msg.message))
                            case Left(t)          =>
                              (ok, failed :+ (nodeId -> Option(t.getMessage).getOrElse(t.toString)))
                          }
                        }
                    }
                  }
              // A row moving onto QoD's own server meets the rule of a create there: the last check,
              // since it may create the database.
              val movesOntoQodServer = merged.kind == TenantDbKind.DuckLake &&
                !TenantDb.onDefaultServer(td.metastore, defaultMetastore) &&
                TenantDb.onDefaultServer(merged.metastore, defaultMetastore) &&
                !TenantDb.opensExistingCatalog(merged)
              val provisioned: IO[Either[SupervisorError, Unit]] =
                if movesOntoQodServer then
                  IO.blocking(
                    provisionCatalogDatabase(
                      merged.metastore.getOrElse("dbName", merged.name),
                      merged.tenantId,
                      adoptExistingDatabase = patch.writerTrusted
                    )
                  )
                else IO.pure(Right(()))
              provisioned.flatMap {
                case Left(err) => IO.pure(Left(err))
                case Right(_)  =>
                  refresh *> restarts.map { case (ok, failed) =>
                    Right(TenantDbUpdateResult(merged, ok, failed))
                  }
              }
            }
    }

  /** The stored `encryptionKey` of a metastore map, matched case-insensitively like every other
    * site that reasons about [[TenantDb.SecretKeys]]. An empty value reads as no key at all.
    */
  private def encryptionKeyOf(metastore: Map[String, String]): Option[String] =
    metastore.collectFirst {
      case (k, v) if k.equalsIgnoreCase(TenantDb.EncryptionKeyName) && v.nonEmpty => v
    }

  /** Empty patch value clears an Option field; non-blank sets it. */
  private def nonBlank(s: String): Option[String] =
    val t = s.trim
    if t.isEmpty then None else Some(t)

  /** Replace-the-map, except keys redacted from API responses ([[TenantDb.SecretKeys]]:
    * `pgPassword` plus object-store secrets) are carried from the stored map when the incoming map
    * lacks them (no client can round-trip a value it never sees). An incoming redacted key with an
    * EMPTY value removes it.
    */
  private def mergeSecretKeys(
      stored: Map[String, String],
      incoming: Map[String, String]
  ): Map[String, String] =
    val secretKeys = stored.keys.filter(TenantDb.isSecretKey).toList
    val carried    = secretKeys.collect {
      case k if !incoming.keys.exists(_.equalsIgnoreCase(k)) => k -> stored(k)
    }
    val explicit = incoming.filter { case (k, v) =>
      !(TenantDb.isSecretKey(k) && v.isEmpty)
    }
    explicit ++ carried

  // ---------- Pool API ----------

  /** Create a pool under an existing tenant-db. The tenant-db's metastore + objectStore are the
    * only storage config (no per-pool override). The caller must have created the tenant-db first.
    */
  def createPool(
      key: PoolKey,
      dist: RoleDistribution,
      maxConcurrentPerNode: Int = 0,
      cohorts: List[PoolCohort] = Nil,
      // Persist disabled=true: the edge refuses fresh handshakes until the operator enables the
      // pool. Nodes are still spawned (same as setPoolDisabled(true) right after create).
      disabled: Boolean = false,
      // Persist suspended=true and spawn NO nodes: the pool exists in the control plane (catalog
      // init still runs) and cold-starts on the first statement or explicit resume. Signup's
      // mass-provisioning depends on this being cheap.
      startSuspended: Boolean = false,
      // Free-form per-pool SQL, shipped as NodeSpec.tenantPoolInitSql. It runs before any
      // federation source's ATTACH, so PRAGMAs are in effect by then.
      initSql: String = "",
      // Whether a superuser or the manager wrote `initSql` (see createTenantDb's initSqlTrusted).
      initSqlTrusted: Boolean = false,
      cpu: String = "",
      memory: String = "",
      podTemplateYaml: String = "",
      // Owner-declared scale-out band, persisted at create time. Both None = fixed size.
      minNodes: Option[Int] = None,
      maxNodes: Option[Int] = None,
      // Per-pool hibernation window in seconds, persisted at create time. None = inherit the
      // manager-wide default; 0 = explicit opt-out; positive = idle window (5-minute floor
      // applied by the sweep).
      idleTimeoutSec: Option[Int] = None,
      // Distributed-query settings, persisted at create time (off by default).
      split: SplitSettings = SplitSettings.Default,
      gateBypass: Boolean = false,
      /** The manager's own name, made by its own path (a branch's pool, `__br_<id8>`): no naming
        * rule applies to it, and no other pool can read like it. Never from a request.
        */
      internalName: Boolean = false
  ): IO[List[RunningNode]] =
    gateCheck(
      ai.starlake.quack.spi.StructureMutation
        .CreatePool(key.tenant, key.tenantDb, dist.total, cpu, memory),
      gateBypass
    ).flatMap {
      case Left(reason) =>
        IO.raiseError(new ai.starlake.quack.spi.QuotaExceededException(reason))
      case Right(()) =>
        underCreateLock(key, internalName)(withCacheRecoveryIO("createPool")(IO.defer {
          val size = dist.total
          require(
            dist.writeonly >= 0 && dist.readonly >= 0 && dist.dual >= 0,
            s"role distribution must be non-negative: $dist"
          )
          require(size > 0, s"role distribution must sum to at least 1: $dist")
          require(dist.isValidFor(size), s"role distribution does not sum to $size")
          // Cohorts are always persisted as authored so a local-defined pool can be exported and
          // replayed on K8s with placement intact. K8s reads `NodeSpec.placement`; local backends
          // ignore it (the UI warns before submit).
          if cohorts.nonEmpty && !backend.supportsPlacement then
            logger.info(
              s"backend ${backend.getClass.getSimpleName} does not honor node placement; " +
                s"persisting ${cohorts.size} cohort(s) for pool $key but they will be " +
                "ignored at runtime"
            )
          // Per-cohort distributions must sum to `dist`; reject mismatches up-front so the persisted
          // row never disagrees with the spawned nodes.
          cohorts.foreach { c =>
            require(
              c.distribution.writeonly >= 0 && c.distribution.readonly >= 0 && c.distribution.dual >= 0,
              s"cohort distribution must be non-negative: ${c.distribution}"
            )
          }
          if cohorts.nonEmpty then
            val summed = cohorts.map(_.distribution).foldLeft(RoleDistribution(0, 0, 0)) { (a, b) =>
              RoleDistribution(a.writeonly + b.writeonly, a.readonly + b.readonly, a.dual + b.dual)
            }
            require(
              summed == dist,
              s"cohort distributions sum to $summed but pool distribution is $dist"
            )

          findTenantDb(key.tenant, key.tenantDb) match
            case None =>
              IO.raiseError(
                new IllegalStateException(
                  s"tenant-db '${key.tenant}/${key.tenantDb}' not found; create it first"
                )
              )
            case Some(td) if localFilesBlock(td).isDefined =>
              IO.raiseError(
                new PoolSupervisor.LocalFilesOff(localFilesBlockOf(td).getOrElse(""))
              )
            case Some(td) if azureAccountBlock(td).isDefined =>
              IO.raiseError(
                new PoolSupervisor.AzureAccountRequired(
                  azureAccountBlock(td).map(_.sentence).getOrElse("")
                )
              )
            case Some(td)
                if pools.keys.exists(k =>
                  k.tenant == key.tenant && k.pool == key.pool && k.tenantDb != key.tenantDb
                ) =>
              // Pool names are unique within a tenant (qodstate_pool UNIQUE (tenant_id, name)). The
              // edge resolves (tenant, pool) -> PoolKey at handshake, so the same name in two
              // tenant-dbs under one tenant would make that lookup ambiguous.
              IO.raiseError(new PoolSupervisor.PoolNameTaken(key))
            case Some(td) =>
              val merged   = effectiveMetastoreFor(td)
              val kindWire = td.kind.wireValue
              federationBlobOf(td.id).flatMap { blobOpt =>
                // The pool's initSql runs before the federation blob's ATTACHes, as its own value
                // (NodeSpec.tenantPoolInitSql): state.extraSetupSql keeps the federation blob ONLY.
                val fedBlob    = blobOpt.getOrElse("")
                val poolEntity = Pool(
                  id = newId("p"),
                  tenantId = td.tenantId,
                  tenantDbId = td.id,
                  name = key.pool,
                  size = size,
                  distribution = dist,
                  maxConcurrentPerNode = maxConcurrentPerNode,
                  disabled = disabled,
                  suspended = startSuspended,
                  cohorts = cohorts,
                  initSql = initSql,
                  initSqlTrusted = InitSqlTrust.onCreate(initSql, initSqlTrusted),
                  cpu = cpu,
                  memory = memory,
                  podTemplateYaml = podTemplateYaml,
                  minNodes = minNodes,
                  maxNodes = maxNodes,
                  idleTimeoutSec = idleTimeoutSec,
                  split = split
                )
                IO.blocking(store.upsertPool(poolEntity)) *> IO.delay {
                  poolRows.put(poolEntity.id, poolEntity)
                  poolIdByKey.put(key, poolEntity.id)
                } *> IO.defer {
                  // Deferred: the specs are built once the IO.delay above has put the pool row and
                  // its id.
                  // Walk cohorts in order; empty `cohorts` falls back to one placement-less cohort
                  // carrying `dist`.
                  val plan: List[(ai.starlake.quack.model.Role, NodePlacement)] =
                    poolEntity.effectiveCohorts.flatMap { c =>
                      c.distribution.asRoleList.map(role => (role, c.placement))
                    }
                  // Pool state sans nodes; spawned nodes fold back in below before it is published.
                  val preState = PoolState(
                    key,
                    Nil,
                    dist,
                    merged,
                    td.objectStore,
                    maxConcurrentPerNode,
                    disabled = disabled,
                    suspended = startSuspended,
                    kindWire = kindWire,
                    // Federation blob only: the pool's initSql travels on its own.
                    extraSetupSql = fedBlob,
                    dbInitSql = td.initSql,
                    dbInitSqlTrusted = td.initSqlTrusted,
                    initSql = initSql,
                    initSqlTrusted = poolEntity.initSqlTrusted,
                    defaultSchema = td.defaultSchema,
                    cpu = cpu,
                    memory = memory,
                    podTemplateYaml = podTemplateYaml
                  )
                  val specs = plan.zipWithIndex.map { case ((role, placement), i) =>
                    specFromState(
                      key,
                      preState,
                      slotId(key, i + 1),
                      role,
                      placement,
                      maxConcurrentPerNode
                    )
                  }
                  // The pool lists only the recorded nodes: reconcile starts a refused one's slot.
                  def cached(published: List[RunningNode]): IO[List[RunningNode]] = IO.delay {
                    pools.put(key, preState.copy(nodes = published))
                    publish.topologyChanged()
                    events.emit(ManagerEvent.PoolCreated(key.tenant, key.tenantDb, key.pool))
                    published
                  }
                  if startSuspended then cached(Nil)
                  else spawnAll(key, specs, Some(poolEntity.id))(cached)
                }
              }
        }))
    }

  /** Run a pool's create under its lock, past the naming rule. A new name the rule refuses goes no
    * further. Otherwise the create takes the lock every mutation of the pool takes and, first, the
    * one on its converted name, so that two replicas creating `eu-west` and `eu_west` at once queue
    * up and the second finds what the first wrote ([[refuseReadAlike]]). The manager's own names
    * skip all this: they cannot read like a pool a user can make.
    */
  private def underCreateLock[A](key: PoolKey, internalName: Boolean)(io: IO[A]): IO[A] =
    if internalName then locks.withLock(key)(io)
    else
      Names.poolNameRefusal(key.pool) match
        case Some(message) => IO.raiseError(new PoolSupervisor.InvalidPoolName(message))
        case None          =>
          val converted = PoolKey(key.tenant, key.tenantDb, Names.reading(key.pool))
          val checked   = refuseReadAlike(key) *> io
          if converted == key then locks.withLock(key)(checked)
          else locks.withLock(converted)(locks.withLock(key)(checked))

  /** Refuse a new pool that reads the same as another of its database once `_` becomes `-`: the two
    * would share a node id and Secrets. Read from the store, since another replica's pool may not
    * be in this one's memory yet.
    */
  private def refuseReadAlike(key: PoolKey): IO[Unit] =
    IO.blocking {
      findTenantDb(key.tenant, key.tenantDb).flatMap { td =>
        store
          .listPools(td.id)
          .map(_.name)
          .find(name => name != key.pool && Names.reading(name) == Names.reading(key.pool))
      }
    }.flatMap {
      case Some(other) => IO.raiseError(new PoolSupervisor.PoolReadsAlike(key, other))
      case None        => IO.unit
    }

  def setPoolDisabled(key: PoolKey, disabled: Boolean): IO[Either[SupervisorError, Pool]] =
    IO.blocking {
      withCacheRecovery("setPoolDisabled") {
        pools.get(key) match
          case None        => Left(SupervisorError.NotFound(s"pool not found: $key"))
          case Some(state) =>
            poolIdByKey.get(key).flatMap(poolRows.get) match
              case None =>
                Left(
                  SupervisorError.Internal(
                    s"pool entity missing for $key (control-plane out of sync)"
                  )
                )
              case Some(p) =>
                val updated = p.copy(disabled = disabled)
                store.upsertPool(updated)
                poolRows.put(updated.id, updated)
                pools.put(key, state.copy(disabled = disabled))
                publish.topologyChanged()
                Right(updated)
      }
    }

  /** The owner-declared scale-out band, resolved from the persisted row (the band stays out of
    * PoolState on purpose). None = pool unknown OR fixed size.
    */
  def autoscaleBand(key: PoolKey): Option[(Int, Int)] =
    poolIdByKey.get(key).flatMap(poolRows.get).flatMap(p => p.minNodes.zip(p.maxNodes))

  /** The pool's distributed-query settings, from its row (like the band, outside PoolState). None
    * when the pool is unknown.
    */
  def splitSettings(key: PoolKey): Option[SplitSettings] =
    poolIdByKey.get(key).flatMap(poolRows.get).map(_.split)

  /** Applies `update` to the pool's stored settings under the pool's advisory lock and publishes a
    * topology change, so every replica reads the new settings from the pool's next statement. It
    * applies `update` to the stored settings, not this replica's cache, which may not have seen a
    * peer's change yet.
    */
  def setPoolSplit(
      key: PoolKey,
      update: SplitSettings => SplitSettings
  ): IO[Either[SupervisorError, Pool]] =
    locks.withLock(key) {
      IO.blocking {
        withCacheRecovery("setPoolSplit") {
          pools.get(key) match
            case None    => Left(SupervisorError.NotFound(s"pool not found: $key"))
            case Some(_) =>
              poolIdByKey.get(key).flatMap(poolRows.get) match
                case None =>
                  Left(
                    SupervisorError.Internal(
                      s"pool entity missing for $key (control-plane out of sync)"
                    )
                  )
                case Some(cached) =>
                  store.listPools(cached.tenantDbId).find(_.id == cached.id) match
                    case None =>
                      Left(
                        SupervisorError.Internal(
                          s"pool entity missing for $key (control-plane out of sync)"
                        )
                      )
                    case Some(p) =>
                      val newSplit = update(p.split)
                      if !store.setPoolSplit(p.id, newSplit) then
                        Left(
                          SupervisorError.Internal(
                            s"pool entity missing for $key (control-plane out of sync)"
                          )
                        )
                      else
                        val updated = p.copy(split = newSplit)
                        poolRows.put(updated.id, updated)
                        publish.topologyChanged()
                        Right(updated)
        }
      }
    }

  /** The pool's own statement time limit, from its row (like the band, outside PoolState): None
    * when the pool is unknown or sets none (the manager's `QOD_STATEMENT_TIMEOUT_SEC` applies), 0
    * for no limit, else seconds ([[ai.starlake.quack.edge.FlightSqlRouter.statementLimit]]).
    */
  def statementTimeoutSec(key: PoolKey): Option[Int] =
    poolIdByKey.get(key).flatMap(poolRows.get).flatMap(_.statementTimeoutSec)

  /** Whether a superuser set the pool's own statement time limit: one a tenant admin set never runs
    * past the manager's ([[ai.starlake.quack.model.Pool]]'s `statementTimeoutBySuperuser`).
    */
  def statementTimeoutBySuperuser(key: PoolKey): Boolean =
    poolIdByKey.get(key).flatMap(poolRows.get).exists(_.statementTimeoutBySuperuser)

  /** Sets the pool's statement time limit (None: the manager's; 0: none) under the pool's advisory
    * lock and publishes a topology change, so every replica applies it from the pool's next
    * statement, as [[setPoolSplit]] does. `bySuperuser`, required: whether a superuser sets it,
    * else the manager's limit caps it when a statement runs. Does not judge the value: the handler
    * does.
    */
  def setPoolStatementTimeout(
      key: PoolKey,
      seconds: Option[Int],
      bySuperuser: Boolean
  ): IO[Either[SupervisorError, Pool]] =
    locks.withLock(key) {
      IO.blocking {
        withCacheRecovery("setPoolStatementTimeout") {
          val missing =
            SupervisorError.Internal(s"pool entity missing for $key (control-plane out of sync)")
          pools.get(key) match
            case None    => Left(SupervisorError.NotFound(s"pool not found: $key"))
            case Some(_) =>
              poolIdByKey.get(key).flatMap(poolRows.get) match
                case None         => Left(missing)
                case Some(cached) =>
                  store.listPools(cached.tenantDbId).find(_.id == cached.id) match
                    case None    => Left(missing)
                    case Some(p) =>
                      if !store.setPoolStatementTimeout(p.id, seconds, bySuperuser) then
                        Left(missing)
                      else
                        val updated = p.copy(
                          statementTimeoutSec = seconds,
                          statementTimeoutBySuperuser = seconds.isDefined && bySuperuser
                        )
                        poolRows.put(updated.id, updated)
                        publish.topologyChanged()
                        Right(updated)
        }
      }
    }

  /** Whether every query export of the pool's database runs on this pool ([[setPoolExports]]). */
  def isExportsPool(key: PoolKey): Boolean =
    poolIdByKey
      .get(key)
      .flatMap(poolRows.get)
      .exists(p => exportsPools.get(p.tenantDbId).contains(p.id))

  /** The pool every query export of `(tenant, tenantDb)` runs on; None when no pool of the database
    * has the switch.
    */
  def exportsPool(tenant: String, tenantDb: String): Option[PoolKey] =
    pools.keys.find(k => k.tenant == tenant && k.tenantDb == tenantDb && isExportsPool(k))

  /** Makes every query export of the pool's database run on this pool, or ends that. On, it moves
    * the switch from the pool that had it: the store does both in one transaction, and here the
    * switch is one entry per database. One call at a time on this replica, so that its cache keeps
    * the last one the store took; a peer reads the store on the topology change. Refused on a
    * branch's pool, as a branch goes with its pool. An export that runs stays on its pool.
    */
  def setPoolExports(key: PoolKey, enabled: Boolean): IO[Either[SupervisorError, Unit]] =
    IO.blocking {
      withCacheRecovery("setPoolExports") {
        exportsPools.synchronized {
          if ai.starlake.quack.ondemand.branch.BranchNames.isBranchPool(key.pool) then
            Left(SupervisorError.InvalidArgument("a branch's pool cannot be the pool for exports"))
          else
            poolIdByKey.get(key).flatMap(poolRows.get) match
              case None    => Left(SupervisorError.NotFound(s"pool not found: $key"))
              case Some(p) =>
                if !store.setPoolExports(p.id, enabled) then
                  Left(
                    SupervisorError.Internal(
                      s"pool entity missing for $key (control-plane out of sync)"
                    )
                  )
                else
                  if enabled then exportsPools.put(p.tenantDbId, p.id)
                  else exportsPools.remove(p.tenantDbId, p.id)
                  publish.topologyChanged()
                  Right(())
        }
      }
    }

  /** The pool's hibernation override, resolved from the persisted row (stays out of PoolState on
    * purpose, like the band). None = pool unknown OR no override; 0 = explicit opt-out; a positive
    * value is the pool's idle window in seconds (see HibernationWiringSupport.idleFor).
    */
  def idleTimeoutSec(key: PoolKey): Option[Int] =
    poolIdByKey.get(key).flatMap(poolRows.get).flatMap(_.idleTimeoutSec)

  /** Persists under the pool's advisory lock so the write serializes with reconcile's respawn (same
    * lock). Does NOT validate the band shape (min < max, size inside the band, hardCap): that is
    * the handler's job via `AutoscaleBand.validate`. Some sets the band, None clears it back to
    * fixed size.
    */
  def setPoolAutoscale(
      key: PoolKey,
      band: Option[(Int, Int)]
  ): IO[Either[SupervisorError, Pool]] =
    locks.withLock(key) {
      IO.blocking {
        withCacheRecovery("setPoolAutoscale") {
          pools.get(key) match
            case None    => Left(SupervisorError.NotFound(s"pool not found: $key"))
            case Some(_) =>
              poolIdByKey.get(key).flatMap(poolRows.get) match
                case None =>
                  Left(
                    SupervisorError.Internal(
                      s"pool entity missing for $key (control-plane out of sync)"
                    )
                  )
                case Some(p) =>
                  val updated = p.copy(minNodes = band.map(_._1), maxNodes = band.map(_._2))
                  store.upsertPool(updated)
                  poolRows.put(updated.id, updated)
                  publish.topologyChanged()
                  Right(updated)
        }
      }
    }

  def setPoolResources(
      key: PoolKey,
      cpu: String,
      memory: String,
      gateBypass: Boolean = false
  ): IO[Either[SupervisorError, Pool]] =
    val current  = get(key)
    val mutation = ai.starlake.quack.spi.StructureMutation.SetPoolResources(
      key.tenant,
      key.tenantDb,
      key.pool,
      nodes = current.map(_.distribution.total).getOrElse(0),
      fromCpu = current.map(_.cpu).getOrElse(""),
      fromMemory = current.map(_.memory).getOrElse(""),
      toCpu = cpu,
      toMemory = memory
    )
    gateCheck(mutation, gateBypass).flatMap {
      case Left(reason) => IO.pure(Left(SupervisorError.QuotaExceeded(reason)))
      case Right(())    =>
        IO.blocking {
          withCacheRecovery("setPoolResources") {
            pools.get(key) match
              case None        => Left(SupervisorError.NotFound(s"pool not found: $key"))
              case Some(state) =>
                poolIdByKey.get(key).flatMap(poolRows.get) match
                  case None =>
                    Left(
                      SupervisorError.Internal(
                        s"pool entity missing for $key (control-plane out of sync)"
                      )
                    )
                  case Some(p) =>
                    val updated = p.copy(cpu = cpu, memory = memory)
                    store.upsertPool(updated)
                    poolRows.put(updated.id, updated)
                    pools.put(key, state.copy(cpu = cpu, memory = memory))
                    publish.topologyChanged()
                    Right(updated)
          }
        }
    }

  /** Replace a pool's initSql (CONTRACT Addendum 4 item 27), its trust set by the writer
    * ([[InitSqlTrust.afterWrite]]: a superuser's write is trusted, a tenant admin's change is not,
    * a tenant admin's unchanged resend keeps the flag). Like every pool initSql edit, it takes
    * effect on the next node spawn (scale-up, restart, crash recovery); running nodes keep their
    * setup.
    */
  def setPoolInitSql(
      key: PoolKey,
      initSql: String,
      writerTrusted: Boolean
  ): IO[Either[SupervisorError, Pool]] =
    locks.withLock(key)(IO.blocking {
      withCacheRecovery("setPoolInitSql") {
        pools.get(key) match
          case None        => Left(SupervisorError.NotFound(s"pool not found: $key"))
          case Some(state) =>
            poolIdByKey.get(key).flatMap(poolRows.get) match
              case None =>
                Left(
                  SupervisorError.Internal(
                    s"pool entity missing for $key (control-plane out of sync)"
                  )
                )
              case Some(p) =>
                val trusted =
                  InitSqlTrust.afterWrite(p.initSql, p.initSqlTrusted, Some(initSql), writerTrusted)
                val updated = p.copy(initSql = initSql, initSqlTrusted = trusted)
                store.upsertPool(updated)
                poolRows.put(updated.id, updated)
                pools.put(key, state.copy(initSql = initSql, initSqlTrusted = trusted))
                publish.topologyChanged()
                Right(updated)
      }
    })

  def setPoolTemplate(key: PoolKey, yaml: String): IO[Either[SupervisorError, Pool]] =
    IO.blocking {
      withCacheRecovery("setPoolTemplate") {
        pools.get(key) match
          case None        => Left(SupervisorError.NotFound(s"pool not found: $key"))
          case Some(state) =>
            poolIdByKey.get(key).flatMap(poolRows.get) match
              case None =>
                Left(
                  SupervisorError.Internal(
                    s"pool entity missing for $key (control-plane out of sync)"
                  )
                )
              case Some(p) =>
                val updated = p.copy(podTemplateYaml = yaml)
                store.upsertPool(updated)
                poolRows.put(updated.id, updated)
                pools.put(key, state.copy(podTemplateYaml = yaml))
                publish.topologyChanged()
                Right(updated)
      }
    }

  /** Sets one node's max concurrent statements, in its row and then in the pool cache. It runs
    * under the pool's lock, as a pool's create, scale, reconcile pass, restart, resume, suspend and
    * delete do, so it is ordered against them and against their node publications: it waits for the
    * lock, which a restart, a scale or a reconcile pass holds for a node's whole start (up to the
    * backend's startup timeout), and then applies to the node the pool holds by then (a restart's
    * replacement included). NotFound, with nothing changed, when the pool cache holds no such node,
    * or when the node has no row (a start not recorded yet, or a node removed meanwhile, as a peer
    * replica's cache can still show).
    */
  def setMaxConcurrent(
      key: PoolKey,
      nodeId: String,
      max: Int
  ): IO[Either[SupervisorError, RunningNode]] =
    locks.withLock(key)(IO.blocking {
      withCacheRecovery("setMaxConcurrent") {
        pools.get(key).flatMap(_.nodes.find(_.nodeId == nodeId)) match
          case None    => Left(SupervisorError.NotFound(s"node $nodeId not found in $key"))
          case Some(n) =>
            if !store.setNodeMaxConcurrent(nodeId, max) then
              Left(
                SupervisorError.NotFound(
                  s"node $nodeId in $key has no node row (not recorded yet, or removed); " +
                    "nothing was changed"
                )
              )
            else
              val u = n.copy(maxConcurrent = max)
              pools.get(key).foreach { state =>
                pools.put(
                  key,
                  state.copy(nodes = state.nodes.map(x => if x.nodeId == nodeId then u else x))
                )
              }
              publish.topologyChanged()
              Right(u)
      }
    })

  /** Scales the pool to `newDist`, stopping the other releases' nodes over it too unless
    * `trimOtherReleases` is false. Autoscale passes false: it decides before the pool's lock is
    * held, so another release may serve the pool by the time it acts.
    */
  def scale(
      key: PoolKey,
      targetSize: Int,
      newDist: RoleDistribution,
      force: Boolean,
      gateBypass: Boolean = false,
      reason: String = "manual",
      onBusy: PoolSupervisor.OnBusy = PoolSupervisor.OnBusy.Wait,
      trimOtherReleases: Boolean = true
  ): IO[List[RunningNode]] =
    scaleWith(
      key,
      targetSize,
      newDist,
      force,
      gateBypass,
      reason,
      onBusy,
      stops = false,
      trimOtherReleases
    )

  /** [[scale]], or with `stops` [[stopPool]]'s scale to zero ([[scaleUnlocked]]). */
  private def scaleWith(
      key: PoolKey,
      targetSize: Int,
      newDist: RoleDistribution,
      force: Boolean,
      gateBypass: Boolean,
      reason: String,
      onBusy: PoolSupervisor.OnBusy,
      stops: Boolean,
      trimOtherReleases: Boolean = true
  ): IO[List[RunningNode]] =
    require(newDist.isValidFor(targetSize), "role distribution does not sum to targetSize")
    val st    = get(key)
    val from  = st.map(_.distribution.total).getOrElse(0)
    val shape = st.map(s => (s.cpu, s.memory)).getOrElse(("", ""))
    gateCheck(
      ai.starlake.quack.spi.StructureMutation.ResizePool(
        key.tenant,
        key.tenantDb,
        key.pool,
        from,
        targetSize,
        shape._1,
        shape._2
      ),
      gateBypass
    ).flatMap {
      case Left(reason) =>
        IO.raiseError(new ai.starlake.quack.spi.QuotaExceededException(reason))
      case Right(()) =>
        lockFor(key, onBusy) {
          // Deferred: the pool state is read once the lock is held, never before, so a restart or a
          // max concurrency set that held the lock first is not put back by this scale.
          withCacheRecoveryIO("scale")(
            IO.defer(scaleUnlocked(key, targetSize, newDist, force, stops, trimOtherReleases))
          )
        }
          .flatTap { nodes =>
            IO(
              events.emit(
                ManagerEvent
                  .PoolScaled(key.tenant, key.tenantDb, key.pool, from, nodes.size, reason)
              )
            )
          }
    }

  /** The scale, under the pool's lock. The pool is read from the store here, never from this
    * replica's cache alone ([[storedPool]]): under HA the cache can lag a peer's scale, suspend or
    * disable whose restore has not landed here. `stops` is [[stopPool]]'s: a pool the store holds
    * suspended is then stopped as such ([[stopSuspended]]), where any other scale of one is
    * refused.
    */
  private def scaleUnlocked(
      key: PoolKey,
      targetSize: Int,
      newDist: RoleDistribution,
      force: Boolean,
      stops: Boolean,
      trimOtherReleases: Boolean = true
  ): IO[List[RunningNode]] =
    pools.get(key) match
      case None         => IO.raiseError(new NoSuchElementException(s"pool not found: $key"))
      case Some(cached) =>
        IO.blocking(storedPool(key, cached)).flatMap {
          case None =>
            // A peer deleted the pool: its row is gone.
            IO.raiseError(new NoSuchElementException(s"pool not found: $key"))
          case Some(stored) if stored.state.suspended =>
            if stops then stopSuspended(key, stored).as(Nil)
            else
              // Scaling a hibernated pool would spawn nodes while suspended stays true, and the
              // next reconcile heal pass would drain them right back. The REST handler pre-checks
              // the cache; this raise covers other callers and a cache that missed the suspend,
              // which the handler answers with the same 409.
              IO.raiseError(
                new PoolSupervisor.PoolSuspended(PoolSupervisor.poolSuspendedMessage(key))
              )
          case Some(stored) =>
            // A cached node with no row is gone (a peer removed it): it leaves the cache and the
            // tracker, as a restore would drop it.
            IO.delay {
              val ids  = stored.state.nodes.iterator.map(_.nodeId).toSet
              val gone = cached.nodes.filterNot(n => ids.contains(n.nodeId))
              if gone.nonEmpty then
                pools.put(key, cached.copy(nodes = cached.nodes.filterNot(gone.contains)))
                gone.foreach(n => tracker.remove(n.nodeId))
            } *> scaleNodes(key, stored, newDist, force, trimOtherReleases)
        }

  /** A pool as [[storedPool]] reads it: its row, None for a pool this replica holds no row id for,
    * and its state with that row's target and flags and the nodes its node rows name.
    */
  private final case class StoredPool(row: Option[Pool], state: PoolState)

  /** The pool as the store holds it now: its row (its distribution, size, suspended and disabled
    * flags) and its node rows, over `cached` for the rest. Read under the pool's lock, in a
    * blocking context, so a scale diffs and persists against what the store holds, never against
    * this replica's cache: the nodes a peer's scale started, the target it set, a peer's suspend or
    * disable. None when the pool's row is gone; `cached` as it is for a pool with no row id.
    */
  private def storedPool(key: PoolKey, cached: PoolState): Option[StoredPool] =
    poolIdByKey.get(key) match
      case None         => Some(StoredPool(None, cached))
      case Some(poolId) =>
        poolRows
          .get(poolId)
          .flatMap(p => store.listPools(p.tenantDbId).find(_.id == poolId))
          .map { row =>
            // No node row is trusted as none, unlike reconcile's fallback to the cache: under HA
            // an empty row set means a peer scaled the pool to zero, deliberately.
            StoredPool(
              Some(row),
              cached.copy(
                nodes = store.listNodes(poolId),
                distribution = row.distribution,
                disabled = row.disabled,
                suspended = row.suspended
              )
            )
          }

  /** [[stopPool]] of a pool the store holds suspended: the nodes its rows still name are stopped,
    * its distribution is zeroed and the flag cleared, persisted from the row just read, so that it
    * stays down instead of auto-waking on the next query.
    */
  private def stopSuspended(key: PoolKey, stored: StoredPool): IO[Unit] =
    // A release drains its suspended pool's nodes itself, but no longer once the flag is cleared:
    // neither another release nor this one, when another did the suspend and this one has not
    // drained yet.
    drainAndForgetNodes(key, stored.state.nodes) *>
      removeOtherReleaseSurplus(key, RoleDistribution(0, 0, 0)) *> (stored.row match
        case None    => IO.unit
        case Some(p) =>
          val zero    = RoleDistribution(0, 0, 0)
          val updated = p.copy(size = 0, distribution = zero, cohorts = Nil, suspended = false)
          IO.blocking {
            store.upsertPool(updated)
            poolRows.put(updated.id, updated)
            pools.put(
              key,
              stored.state.copy(nodes = Nil, distribution = zero, suspended = false)
            )
            publish.topologyChanged()
          })

  /** Of `nodes`, those over `dist` for their role, highest slot index first out. Ordered by the
    * index the id ends with, never by the id as text, where `--10` sorts before `--9`.
    */
  private def surplusOf(nodes: List[RunningNode], dist: RoleDistribution): List[RunningNode] =
    RoleDistribution.spawnOrder.flatMap { role =>
      val have = nodes
        .filter(_.role == role)
        .sortBy(n => MissingSlots.indexOf(n.nodeId).getOrElse(0))
      val excess = have.size - dist.countFor(role)
      if excess > 0 then have.takeRight(excess) else Nil
    }

  /** Stops the nodes each other release holds over `dist` and deletes their rows: no reconcile
    * removes a live node over its target, so no other manager would. They are not drained, as this
    * replica sees none of their statements. Call it under the pool's lock.
    */
  private def removeOtherReleaseSurplus(key: PoolKey, dist: RoleDistribution): IO[Unit] =
    IO.blocking(poolIdByKey.get(key).map(store.otherReleaseNodes).getOrElse(Map.empty))
      .flatMap { byOwner =>
        val surplus = byOwner.values.toList.flatMap(surplusOf(_, dist))
        if surplus.isEmpty then IO.unit
        else
          surplus.traverse_(n =>
            stopOtherReleaseNode(key, n.nodeId, "scale-down").attempt.flatMap {
              case Right(_) => IO.blocking(store.deleteNode(n.nodeId))
              case Left(t)  =>
                IO.delay(
                  logger.warn(
                    s"stop of $key/${n.nodeId} of another release failed, its row is kept: " +
                      t.getMessage
                  )
                )
            }
          ) *> IO.delay(publish.topologyChanged())
      }

  /** Persists `dist` as the pool's target, from `row`, the row [[storedPool]] read under the lock,
    * never from the cached [[poolRows]] entry: a peer's write since this replica's last restore (a
    * disable, say) is kept. Scale changes the distribution out from under any cohort plan, so
    * cohorts are cleared whenever a scale writes the target (a scale to the stored target with no
    * node to move writes nothing and keeps them); recreate with cohorts is the supported way to
    * change placement after the fact. Nothing for a pool with no row.
    */
  private def persistTarget(row: Option[Pool], dist: RoleDistribution): Unit =
    row.foreach { p =>
      val updated = p.copy(size = dist.total, distribution = dist, cohorts = Nil)
      store.upsertPool(updated)
      poolRows.put(updated.id, updated)
    }

  /** [[scaleUnlocked]] of a pool that is not suspended, as [[storedPool]] read it: the nodes its
    * rows name are diffed against `newDist`, and the target is compared with and persisted over its
    * row.
    */
  private def scaleNodes(
      key: PoolKey,
      stored: StoredPool,
      newDist: RoleDistribution,
      force: Boolean,
      trimOtherReleases: Boolean
  ): IO[List[RunningNode]] =
    val state  = stored.state
    val poolId = poolIdByKey.getOrElse(key, "")

    // Reconcile per role against the ACTUAL roles of the running nodes, never a positional slice
    // of `newDist.asRoleList` (which is ordered [WriteOnly, ReadOnly, Dual], so a positional
    // diff mis-assigns roles). Per-role diffing also lets one operation both add and remove
    // (e.g. swap a ReadOnly for a WriteOnly at constant size). Counts read by name via
    // `newDist.countFor`.

    // Surplus nodes of each over-provisioned role, and the deficit roles to spawn.
    val toRemove: List[RunningNode] = surplusOf(state.nodes, newDist)
    val rolesToAdd: List[Role]      = RoleDistribution.spawnOrder.flatMap { role =>
      List.fill((newDist.countFor(role) - state.nodes.count(_.role == role)).max(0))(role)
    }
    // A new node could only start and fail: refused before any node stops, nothing written. A
    // scale that starts none still goes through.
    val localFilesOff = if rolesToAdd.isEmpty then None else localFilesRefusal(key)
    val azureOff      = if rolesToAdd.isEmpty then None else azureAccountRefusal(key)
    val trimOthers    = IO.whenA(trimOtherReleases)(removeOtherReleaseSurplus(key, newDist))

    if localFilesOff.isDefined then
      IO.raiseError(new PoolSupervisor.LocalFilesOff(localFilesOff.getOrElse("")))
    else if azureOff.isDefined then
      IO.raiseError(new PoolSupervisor.AzureAccountRequired(azureOff.getOrElse("")))
    else if toRemove.isEmpty && rolesToAdd.isEmpty then
      if newDist == state.distribution then
        // Nothing to move or persist: the stored target is the one asked for. The cache takes the
        // pool as the store holds it.
        trimOthers *> IO.delay { pools.put(key, state); state.nodes }
      else
        // No node moves, but the target changed: pending slots (fleet) were added or dropped.
        // Persist it, or a stop / scale-down of pending slots is lost and the next reconcile
        // spawns them back once a server frees up.
        trimOthers *> IO.blocking {
          pools.put(key, state.copy(distribution = newDist))
          persistTarget(stored.row, newDist)
          publish.topologyChanged()
          state.nodes
        }
    else
      // Fresh ids start above the current high-water mark (highest present index, never below
      // the node count) so they never collide with survivors during a mixed add/remove, nor
      // with a live node left above a dropped mid-index row. Scaling clears authored cohorts
      // (persistTarget below), so new nodes spawn placement-less by design.
      val baseIndex = MissingSlots.nextIndexBase(state.nodes)
      // A pure scale-DOWN adds no node, so it must not pay a federation round trip inside the
      // advisory lock; the cached state is only ever handed to specFromState when something
      // actually spawns.
      val spawnStateIO: IO[PoolState] =
        if rolesToAdd.isEmpty then IO.pure(state) else stateWithFreshBlob(key, state)
      val survivors = state.nodes.filterNot(n => toRemove.exists(_.nodeId == n.nodeId))

      val stopRemoved =
        if force then stopNodesBestEffort(key, toRemove, "scale-down")
        else drainAndStop(key, toRemove, waitForHolds = true)
      val deleteRemoved =
        // Drop both the store row and the tracker entry now the node is stopped. setDraining
        // (force=false above) created the entry; without this remove it lingers in snapshotAll
        // with draining=true forever.
        toRemove.foldLeft(IO.unit) { (acc, n) =>
          acc *> IO.blocking(store.deleteNode(n.nodeId)) *> IO.delay(tracker.remove(n.nodeId))
        }

      trimOthers *> stopRemoved *> deleteRemoved *> spawnStateIO.flatMap { spawnState =>
        val specs = rolesToAdd.zipWithIndex.map { case (role, i) =>
          specFromState(
            key,
            spawnState,
            slotId(key, baseIndex + i + 1),
            role,
            NodePlacement.empty,
            spawnState.maxConcurrentPerNode
          )
        }
        // The new target is written with the nodes, inside spawnAll's rollback: a target that
        // cannot be written stops the nodes started for it, and the pool stays at its stored one.
        // A refused node is left out of the cache and the answer.
        spawnAll(
          key,
          specs,
          Option(poolId).filter(_.nonEmpty),
          beforeRows = IO.blocking(persistTarget(stored.row, newDist))
        ) { added =>
          IO.delay {
            val combined = survivors ++ added
            pools.put(key, spawnState.copy(nodes = combined, distribution = newDist))
            publish.topologyChanged()
            combined
          }
        }
      }

  /** Stop every node but KEEP the pool registered: the row survives and in-memory state stays with
    * empty nodes + zero distribution, so the pool is scaled to 0 and stays drained across a restart
    * (reconcile only respawns non-zero distributions). Use [[deletePool]] to remove it.
    * `force=true` kills immediately; `force=false` drains first. On a suspended pool (nodes already
    * gone) the same end state is persisted directly: distribution zeroed and the suspended flag
    * cleared, so it stays down instead of auto-waking on the next query.
    */
  def stopPool(key: PoolKey, force: Boolean): IO[Unit] =
    val zero           = RoleDistribution(0, 0, 0)
    val work: IO[Unit] = pools.get(key) match
      case None                   => IO.unit
      case Some(s) if s.suspended =>
        // A suspended pool has no nodes: its stop is persisted under the lock, as the store then
        // holds it ([[scaleUnlocked]] with `stops`), distribution zeroed and flag cleared, so it
        // stays down instead of auto-waking on the next query. A pool a resume woke meanwhile is
        // scaled to zero instead.
        locks.withLock(key)(withCacheRecoveryIO("stopPool")(IO.defer {
          if pools.contains(key) then scaleUnlocked(key, 0, zero, force, stops = true).void
          else IO.unit
        }))
      case Some(_) =>
        scaleWith(
          key,
          0,
          zero,
          force,
          gateBypass = false,
          reason = "manual",
          onBusy = PoolSupervisor.OnBusy.Wait,
          stops = true
        ).void
    work.flatTap(_ => IO(onPoolTeardown(key)))

  /** Scale-to-zero: set suspended=true, then drain-stop every node while KEEPING the persisted
    * distribution (unlike [[stopPool]], which zeroes it). Reconcile never respawns suspended pools
    * (and drains any live nodes a crash in the flag-persist/drain window left); the edge (or
    * [[resumePool]]) wakes them. Idempotent. The flag is set FIRST so a query racing the drain sees
    * suspended=true and re-wakes the pool once the lock frees.
    */
  def suspendPool(
      key: PoolKey,
      reason: String,
      onBusy: PoolSupervisor.OnBusy = PoolSupervisor.OnBusy.Wait
  ): IO[Either[SupervisorError, Pool]] =
    lockFor(key, onBusy)(withCacheRecoveryIO("suspendPool")(IO.defer {
      pools.get(key) match
        case None        => IO.pure(Left(SupervisorError.NotFound(s"pool not found: $key")))
        case Some(state) =>
          poolIdByKey.get(key).flatMap(poolRows.get) match
            case None =>
              IO.pure(
                Left(
                  SupervisorError.Internal(
                    s"pool entity missing for $key (control-plane out of sync)"
                  )
                )
              )
            case Some(p) =>
              val updated = p.copy(suspended = true)
              val flagIO  = IO.blocking {
                store.upsertPool(updated)
                poolRows.put(updated.id, updated)
                pools.put(key, state.copy(suspended = true))
                publish.topologyChanged()
              }
              flagIO *> drainAndForgetNodes(key, state.nodes) *> IO
                .delay {
                  pools.put(key, state.copy(nodes = Nil, suspended = true))
                  publish.topologyChanged()
                  events.emit(
                    ManagerEvent.PoolSuspended(key.tenant, key.tenantDb, key.pool, reason)
                  )
                }
                .as(Right(updated))
    }))
      .flatTap {
        case Right(_) => IO(onPoolTeardown(key))
        case Left(_)  => IO.unit
      }

  /** Wake a suspended pool: clear the flag, respawn to the stored distribution (via
    * [[spawnFromDistribution]], the same path reconcile uses). Idempotent; resuming a non-suspended
    * pool is a no-op success. Returns once spawning is initiated; callers observe readiness via
    * [[snapshot]].
    */
  def resumePool(key: PoolKey, reason: String): IO[Either[SupervisorError, Pool]] =
    locks.withLock(key)(withCacheRecoveryIO("resumePool")(IO.defer {
      pools.get(key) match
        case None => IO.pure(Left(SupervisorError.NotFound(s"pool not found: $key")))
        // It stays suspended: a node of it could only start and fail.
        case Some(_) if localFilesRefusal(key).isDefined =>
          IO.pure(Left(SupervisorError.LocalFilesOff(localFilesRefusal(key).getOrElse(""))))
        case Some(_) if azureAccountRefusal(key).isDefined =>
          IO.pure(
            Left(SupervisorError.AzureAccountRequired(azureAccountRefusal(key).getOrElse("")))
          )
        case Some(state) =>
          poolIdByKey.get(key).flatMap(poolRows.get) match
            case None =>
              IO.pure(
                Left(
                  SupervisorError.Internal(
                    s"pool entity missing for $key (control-plane out of sync)"
                  )
                )
              )
            case Some(p) if !state.suspended => IO.pure(Right(p))
            case Some(p)                     =>
              val updated = p.copy(suspended = false)
              val cleared = state.copy(suspended = false)
              (IO.blocking {
                // Before the pool reads as running, which it does from here with no node yet.
                wakes.put(key, None)
                store.upsertPool(updated)
                poolRows.put(updated.id, updated)
                pools.put(key, cleared)
                publish.topologyChanged()
              } *>
                (if state.nodes.isEmpty && state.distribution.total > 0 then
                   spawnFromDistribution(key, cleared).void
                 else IO.unit) *>
                IO.delay(
                  events.emit(ManagerEvent.PoolResumed(key.tenant, key.tenantDb, key.pool, reason))
                ).as(Right(updated)))
                .guarantee(IO.delay { wakes.put(key, Some(System.nanoTime())); () })
    }))

  /** Whether the pool is waking, or woke less than `window` ago, as this replica saw it: while a
    * wake it runs is under way, and from the end of that wake, or from the restore that showed a
    * peer's. The nodes of such a pool may not be listed yet, or be listed and not serve yet, so the
    * edge holds a statement for them rather than refuse it (`FlightSqlRouter.resolveSnapshot`). A
    * pool that never slept, as far as this replica saw, did not wake.
    */
  def wokenWithin(key: PoolKey, window: scala.concurrent.duration.FiniteDuration): Boolean =
    wakes.get(key).exists(_.forall(ended => System.nanoTime() - ended < window.toNanos))

  /** Remove the pool entirely: stop every node, then delete the pool and its node rows and forget
    * it in memory. The only path that deletes a pool; [[stopPool]] merely scales it to 0.
    */
  def deletePool(key: PoolKey, force: Boolean): IO[Unit] =
    locks
      .withLock(key) {
        // Deferred: the nodes to stop are read once the lock is held, so a node a scale or a
        // restart started meanwhile is stopped too.
        withCacheRecoveryIO("deletePool")(IO.defer(deletePoolUnlocked(key, force)))
      }
      .flatTap(_ => IO(onPoolTeardown(key)))

  private def deletePoolUnlocked(key: PoolKey, force: Boolean): IO[Unit] =
    pools.get(key) match
      case None        => IO.unit
      case Some(state) =>
        // Every node a row of the pool names, read under the lock, and every cached node no row
        // names: under HA this replica's cache can miss a node a peer started (a scale whose
        // restore has not landed here), and deleting that node's row without a stop would leave
        // it running, holding its fleet assignment, with nothing left to find it.
        IO.blocking(rowsAndCached(key, state.nodes)).flatMap { nodes =>
          // A node only a row names has no load in this replica's tracker, so the drain reads it
          // as idle and stops it at once: like every drain, it waits for this replica's statements
          // only.
          val stopAll =
            if force then stopNodesBestEffort(key, nodes, "pool-delete")
            else drainAndStop(key, nodes, waitForHolds = true)
          // Once the pool is gone, no repair pass looks for a node it left.
          stopAll *>
            stopUnrecorded(
              key,
              backend.liveNodeIdsOfAllReleases(key),
              nodes,
              "pool-delete"
            ) *> deletePoolRows(key, nodes)
        }

  /** The pool's node rows (the authoritative list), every release's, followed by each node of
    * `cached` that no row names, by node id. Reads the store: call it under the pool's lock, in a
    * blocking context.
    */
  private def rowsAndCached(key: PoolKey, cached: List[RunningNode]): List[RunningNode] =
    val rows = poolIdByKey.get(key).toList.flatMap { pid =>
      store.listNodes(pid) ++ store.otherReleaseNodes(pid).values.flatten
    }
    val ids = rows.iterator.map(_.nodeId).toSet
    rows ++ cached.filterNot(n => ids.contains(n.nodeId))

  /** [[deletePool]]'s end, once every node is stopped: the node rows, the pool row and every cache
    * entry of the pool.
    */
  private def deletePoolRows(key: PoolKey, nodes: List[RunningNode]): IO[Unit] =
    nodes.foldLeft(IO.unit)((acc, n) =>
      // Store row and tracker entry both go now the node is stopped, so a drained-then-deleted
      // node leaves nothing behind in snapshotAll.
      acc *> IO.blocking(store.deleteNode(n.nodeId)) *> IO.delay(tracker.remove(n.nodeId))
    ) *>
      IO.blocking {
        poolIdByKey.get(key).foreach { pid =>
          // Sweep any row the read under the lock did not return, so the pool-row delete can't
          // hit the FK RESTRICT. Every node row is written under the pool's lock, so none is
          // expected; one that is loses its row without a stop, and reconcile or a manual sweep
          // reaps its node.
          store.deleteNodesForPool(pid)
          store.deletePool(pid)
          poolRows.remove(pid).foreach(p => exportsPools.remove(p.tenantDbId, pid))
        }
        pools.remove(key)
        pendingReasons.remove(key)
        wakes.remove(key)
        poolIdByKey.remove(key)
        leaderSkips.keys.filter(_._2 == key).foreach(leaderSkips.remove)
        publish.topologyChanged()
        events.emit(ManagerEvent.PoolDeleted(key.tenant, key.tenantDb, key.pool))
      }

  /** Drain `nodes`, then stop them: mark them all draining at once, wait until none has work left,
    * then stop each. A scale-down passes only the nodes it removes, so the others keep serving; a
    * stop, delete or suspend passes the whole pool, so new statements fail at once ("no fallback
    * node") while the drain waits, since the pool is going away. The work waited for is the
    * statements in flight and, with `waitForHolds`, the native front door's held connections too
    * ([[ai.starlake.quack.route.NodeLoad.idle]]): results the client still fetches, open client
    * transactions. A suspend passes `waitForHolds = false`: the pool is marked suspended first, so
    * a held transaction's next statement would wake it, and the resume waits for this teardown's
    * lock: waiting for the transaction would always run to the timeout and lose it anyway.
    *
    * The wait is bounded by `drainTimeout` (`QOD_POOL_DRAIN_TIMEOUT_SEC`): past it the nodes are
    * stopped anyway, with a warning naming what was still running, so a client that never finishes
    * (an open transaction left idle, a result never fetched) cannot hold a teardown, and the pool
    * lock it runs under, forever. The leader's duties skip a pool whose lock is held ([[lockFor]]).
    *
    * The wait sees this replica's statements only: under HA, another replica's are not waited for.
    * Cancelling the wait clears the draining flags, so the nodes stay routable. Once the wait ends
    * the stops run uncancelable, side by side ([[stopNodesBestEffort]]): no cancellation gap can
    * leave a stopped node routable again.
    */
  private def drainAndStop(
      key: PoolKey,
      nodes: List[RunningNode],
      waitForHolds: Boolean,
      reason: String = "drain"
  ): IO[Unit] =
    def busy: List[(String, ai.starlake.quack.route.NodeLoad)] =
      nodes
        .map(n => n.nodeId -> tracker.snapshot(n.nodeId))
        .filter { case (_, l) => if waitForHolds then !l.idle else l.inFlight > 0 }
    def awaitIdle: IO[Unit] = IO.defer {
      if busy.isEmpty then IO.unit else IO.sleep(25.millis) *> awaitIdle
    }
    val bounded =
      if drainTimeout <= scala.concurrent.duration.Duration.Zero then IO.unit
      else
        awaitIdle.timeoutTo(
          drainTimeout,
          IO.delay {
            val left = busy
              .map { case (id, l) => s"$id (in flight ${l.inFlight}, held ${l.held})" }
              .mkString(", ")
            if left.nonEmpty then
              logger.warn(
                s"drain of $key timed out after $drainTimeout; stopping anyway: $left"
              )
          }
        )
    if nodes.isEmpty then IO.unit
    else
      // Install cancellation cleanup before exposing the draining flags.
      IO.uncancelable { poll =>
        IO.delay(nodes.foreach(n => tracker.setDraining(n.nodeId, true))) *>
          poll(bounded).onCancel(
            IO.delay(nodes.foreach(n => tracker.setDraining(n.nodeId, false)))
          ) *>
          stopNodesBestEffort(key, nodes, reason)
      }

  /** Drain-stop then forget `nodes` ([[drainAndStop]] with reason "suspend", in-flight statements
    * only, then delete the store rows + tracker entries). Shared by [[suspendPool]] and reconcile's
    * suspended-pool heal so the sequence can't drift.
    */
  private def drainAndForgetNodes(key: PoolKey, nodes: List[RunningNode]): IO[Unit] =
    val forgetIO = nodes.foldLeft(IO.unit) { (acc, n) =>
      acc *> IO.blocking(store.deleteNode(n.nodeId)) *> IO.delay(tracker.remove(n.nodeId))
    }
    drainAndStop(key, nodes, waitForHolds = false, reason = "suspend") *> forgetIO

  /** Operator restart of a single node: stop it (in-flight statements fail to their clients),
    * respawn through reconcile's NodeSpec path, clear any quarantine so the fresh node is routable,
    * broadcast. Left(message) when pool or node is unknown.
    *
    * A fleet replacement whose claim went before its row was written (the publication was refused,
    * see [[publishNode]], which logs the one WARN) is [[SupervisorError.ClaimLost]]: the pool
    * cache, the row and its quarantine flag stay as they were, the stopped node's tracker entry
    * keeps the quarantine and reads unhealthy (nothing answers at its address any more), and no
    * topology change is published. Reconcile then finds the node dead and respawns it as for any
    * lost claim, re-applying the quarantine as it does for a crash.
    */
  def restartNode(key: PoolKey, nodeId: String): IO[Either[SupervisorError, Unit]] =
    locks.withLock(key) {
      withCacheRecoveryIO("restartNode") {
        IO.delay(pools.get(key)).flatMap {
          case None => IO.pure(Left(SupervisorError.NotFound(s"pool $key not found")))
          // Before the stop: its replacement could only start and fail.
          case Some(_) if localFilesRefusal(key).isDefined =>
            IO.pure(Left(SupervisorError.LocalFilesOff(localFilesRefusal(key).getOrElse(""))))
          case Some(_) if azureAccountRefusal(key).isDefined =>
            IO.pure(
              Left(SupervisorError.AzureAccountRequired(azureAccountRefusal(key).getOrElse("")))
            )
          case Some(state) =>
            state.nodes.find(_.nodeId == nodeId) match
              case None =>
                IO.pure(Left(SupervisorError.NotFound(s"node $nodeId not found in $key")))
              case Some(n) =>
                // Read before the stop clears the entry: a refused publication puts it back.
                val wasQuarantined = tracker.snapshot(n.nodeId).quarantined
                for
                  // The replacement takes the max concurrency of the node's row: a set a peer
                  // replica committed may not have reached this replica's cache yet.
                  rowMax <- IO.blocking(
                    poolIdByKey
                      .get(key)
                      .flatMap(pid => store.listNodes(pid).find(_.nodeId == nodeId))
                      .map(_.maxConcurrent)
                  )
                  _          <- stopNodeEmitting(key, n.nodeId, "respawn")
                  _          <- IO.delay(tracker.remove(n.nodeId))
                  spawnState <- stateWithFreshBlob(key, state)
                  // A replacement whose row cannot be written is stopped before the failure
                  // propagates: the row keeps naming the stopped node, and reconcile respawns it.
                  // One written is cached in the same step, whatever cancels the restart.
                  result <- startRecorded(
                    key,
                    respawnSpec(key, spawnState, rowMax.fold(n)(m => n.copy(maxConcurrent = m))),
                    poolIdByKey.get(key)
                  ) {
                    case Some(fresh) =>
                      IO.blocking(store.setNodeQuarantined(nodeId, false)) *>
                        IO.delay {
                          tracker.setQuarantined(nodeId, false)
                          val updated = spawnState.copy(
                            nodes =
                              spawnState.nodes.map(x => if x.nodeId == nodeId then fresh else x)
                          )
                          pools.put(key, updated)
                          publish.topologyChanged()
                        }.as[Either[SupervisorError, Unit]](Right(()))
                    case None =>
                      // The cache and the row still name the stopped node; reconcile respawns
                      // it. Its tracker entry says what holds now: the quarantine it had, and
                      // nothing answering where it ran, so it is not routed to meanwhile.
                      IO.delay {
                        tracker.setQuarantined(nodeId, wasQuarantined)
                        tracker.setUnhealthy(
                          nodeId,
                          NodeUnhealthy.unreachable(n.host, n.port),
                          System.currentTimeMillis()
                        )
                      }.as[Either[SupervisorError, Unit]](
                        Left(
                          SupervisorError.ClaimLost(
                            s"restart of $nodeId in $key: its replacement lost its fleet claim " +
                              "before it was recorded; the node is stopped, any quarantine is " +
                              "kept for now, and reconcile starts it again; retry the restart"
                          )
                        )
                      )
                  }
                yield result
        }
      }
    }

  // ---------- RBAC: users ----------

  /** Persist a new (tenant, username) principal with its bcrypt hash, and register it with the
    * resolver so role grants can FK to it. Returns the persisted
    * [[ai.starlake.quack.ondemand.state.RbacUser RbacUser]]. `tenant = None` creates a superuser,
    * `Some(id)` a user of the tenant with that id (never a display name).
    * `mustChangePassword = true` marks `password` as temporary: the principal cannot log in until
    * it is swapped through the self-service change-password path.
    */
  def createUser(
      tenant: Option[String],
      username: String,
      password: String,
      kind: String = "user",
      userStore: ai.starlake.quack.ondemand.state.UserStore,
      // Required, no default: every creation path states whether the built-in defaults apply
      // (Requested) or membership is left to an IdP (IdpManaged).
      memberships: UserMemberships,
      mustChangePassword: Boolean = false,
      email: Option[String] = None,
      // enabled = false persists the row disabled from the first write (SCIM
      // creates with active: false), atomically -- no enabled window.
      enabled: Boolean = true,
      // failIfExists = true makes this a true CREATE: an existing (tenant,
      // username) row is refused untouched (no password rotation, no kind
      // change) instead of upserted. SCIM provisioning retries depend on it.
      failIfExists: Boolean = false,
      // Platform role names for a `staff` row (issue #274), matched ignoring case; refused on any
      // other kind. Empty grants nothing, and on an upsert over a staff row leaves its roles as
      // they are.
      platformRoles: List[String] = Nil
  ): IO[Either[SupervisorError, RbacUser]] = IO.blocking {
    withCacheRecovery("createUser") {
      ai.starlake.quack.ondemand.state.UserKind.normalize(kind) match
        case Left(msg)             => Left(SupervisorError.InvalidArgument(msg))
        case Right(normalizedKind) =>
          createUserOfKind(
            tenant,
            username,
            password,
            normalizedKind,
            userStore,
            memberships,
            mustChangePassword,
            email,
            enabled,
            failIfExists,
            platformRoles
          )
    }
  }

  private def createUserOfKind(
      tenant: Option[String],
      username: String,
      password: String,
      kind: String,
      userStore: ai.starlake.quack.ondemand.state.UserStore,
      memberships: UserMemberships,
      mustChangePassword: Boolean,
      email: Option[String],
      enabled: Boolean,
      failIfExists: Boolean,
      platformRoles: List[String]
  ): Either[SupervisorError, RbacUser] = {
    val staff = kind == ai.starlake.quack.ondemand.state.UserKind.Staff
    // Refused before anything is written: the store's CHECK would otherwise answer a staff row
    // with a tenant as a raw failure.
    val platformIds: Either[SupervisorError, Set[String]] =
      if staff && tenant.isDefined then
        Left(SupervisorError.InvalidMembership("invalid_kind", "a staff user has no tenant"))
      else if !staff && platformRoles.nonEmpty then
        Left(
          SupervisorError.InvalidMembership(
            "invalid_kind",
            "platform roles apply to staff users only"
          )
        )
      else if staff then resolvePlatformRoles(platformRoles)
      else Right(Set.empty[String])
    if username.isEmpty || password.isEmpty then
      Left(SupervisorError.InvalidArgument("username and password are required"))
    else if platformIds.isLeft then Left(platformIds.left.toOption.get)
    else
      tenant match
        case Some(t) if t.isEmpty =>
          Left(
            SupervisorError.InvalidArgument("tenant must be non-empty (use None for superuser)")
          )
        // An id, never a display name: one tenant's display name can be another tenant's id, and
        // the caller checked its scope on the id it resolved (`HandlerResolvers.resolveTenantId`).
        case Some(t) if !tenants.contains(t) =>
          Left(SupervisorError.NotFound(s"tenant not found: $t"))
        case _ =>
          val resolvedTenantId = tenant
          // An email-format username IS its own email: derive/verify it here so a
          // conflicting supplied value is refused instead of persisted.
          EmailPolicy.resolve(username, email) match
            case Left(msg)       => Left(SupervisorError.InvalidEmail(msg))
            case Right(effEmail) =>
              // An upsert over an existing row (REST create without failIfExists) attaches
              // only the lists the caller named: the built-in defaults are for a fresh user
              // and must never widen an existing user's access, so they are not even
              // resolved for an existing row (a tenant missing a built-in cannot refuse it).
              val prior = store.findUser(resolvedTenantId, username)
              // A credential QoD mints is never a new user's name (issue #496): a new row so named
              // is refused before anything is written. A row that exists keeps its name, and a
              // manifest import and the boot seeding write through the store, unjudged, so a
              // backup holding such a name still restores.
              if prior.isEmpty && CredentialNames.isCredential(username) then
                Left(SupervisorError.InvalidArgument(CredentialNames.ReservedNameRefusal))
              else
                val existedBefore = !failIfExists && prior.isDefined
                // An upsert over a staff row that moves it to another kind takes its platform
                // roles away before the kind write; a row that becomes staff gets exactly the
                // roles named (none included) after it, so edges left from an earlier stint never
                // come back. An upsert over a staff row naming none leaves its roles.
                val wasStaff = prior.exists(
                  _.kind.equalsIgnoreCase(ai.starlake.quack.ondemand.state.UserKind.Staff)
                )
                val clearBefore                        = existedBefore && wasStaff && !staff
                val platformWrite: Option[Set[String]] =
                  platformIds.toOption.filter(ids => staff && (ids.nonEmpty || !wasStaff))
                // An upsert never moves a superuser to another kind: that would demote it and
                // replace its password past user/update's self and last-superuser guards. Refused
                // before anything is written.
                val keepsSuperuser: Either[SupervisorError, Unit] =
                  val demotes = existedBefore && resolvedTenantId.isEmpty &&
                    prior.exists(_.isSuperuser) &&
                    !ai.starlake.quack.ondemand.state.UserKind.isSuperuser(resolvedTenantId, kind)
                  if demotes then
                    Left(
                      SupervisorError.NameTaken(
                        s"a superuser named '$username' already exists; demote it with user/update"
                      )
                    )
                  else Right(())
                // Names are resolved before anything is written: a refused membership leaves
                // no user row behind.
                keepsSuperuser
                  .flatMap(_ =>
                    resolveMemberships(
                      resolvedTenantId,
                      memberships,
                      applyDefaults = !existedBefore
                    )
                  )
                  .flatMap { resolved =>
                    prior
                      .filter(_ => clearBefore)
                      .foreach(p => store.setUserPlatformRoles(p.id, Set.empty))
                    // Create always sets email, even to None (clearing is not meaningful on a
                    // brand-new row, but a fresh insert with no email is the common case).
                    val out = userStore.upsertUser(
                      resolvedTenantId,
                      username,
                      password,
                      kind,
                      mustChangePassword = Some(mustChangePassword),
                      email = Some(effEmail),
                      enabled = Option.when(!enabled)(false),
                      insertOnly = failIfExists
                    )
                    if failIfExists && !out.inserted then
                      Left(SupervisorError.InvalidArgument(s"user already exists: $username"))
                    else
                      // Race guards: a row seen as existing but deleted meanwhile is a fresh
                      // insert and gets its defaults now; a row seen as fresh but created
                      // concurrently keeps only the explicit lists.
                      val toAttach: Either[SupervisorError, (List[RbacRole], List[RbacGroup])] =
                        if out.inserted && existedBefore then
                          resolveMemberships(resolvedTenantId, memberships, applyDefaults = true)
                        else if out.inserted then Right(resolved)
                        else
                          memberships match
                            case UserMemberships.Requested(r, g) =>
                              Right(
                                (
                                  if r.isDefined then resolved._1 else Nil,
                                  if g.isDefined then resolved._2 else Nil
                                )
                              )
                            case UserMemberships.IdpManaged => Right((Nil, Nil))
                      val attached: Either[SupervisorError, (List[RbacRole], List[RbacGroup])] =
                        toAttach.flatMap { case (attachRoles, attachGroups) =>
                          if attachRoles.isEmpty && attachGroups.isEmpty then
                            Right((attachRoles, attachGroups))
                          else
                            Try(
                              store.addUserMemberships(
                                out.id,
                                attachRoles.map(_.id),
                                attachGroups.map(_.id)
                              )
                            ).toEither.left
                              .map { t =>
                                logger.error(
                                  s"createUser: could not attach memberships to user ${out.id}",
                                  t
                                )
                                SupervisorError.Internal("could not attach memberships")
                              }
                              .map(_ => (attachRoles, attachGroups))
                        }
                      val withPlatform: Either[SupervisorError, (List[RbacRole], List[RbacGroup])] =
                        attached.flatMap { r =>
                          platformWrite match
                            case None      => Right(r)
                            case Some(ids) =>
                              Try(store.setUserPlatformRoles(out.id, ids)).toEither.left
                                .map { t =>
                                  logger.error(
                                    s"createUser: could not set the platform roles of user ${out.id}",
                                    t
                                  )
                                  SupervisorError.Internal("could not set platform roles")
                                }
                                .map(_ => r)
                        }
                      withPlatform match
                        case Left(err) =>
                          // The row's kind, password or platform roles may have moved (an upsert
                          // over an existing row, or one becoming staff): what is cached of it goes,
                          // its open sessions included.
                          if !out.inserted || staff || wasStaff then invalidateEffectiveCache()
                          // User rows and edges live in two connection pools, so they cannot
                          // share a transaction: undo the user row we just inserted.
                          if out.inserted then
                            Try(store.deleteUser(out.id)).failed.foreach(e =>
                              logger.error(
                                s"createUser: could not remove user ${out.id} after a failed " +
                                  s"membership attach: ${e.getMessage}",
                                e
                              )
                            )
                          Left(err)
                        case Right((attachRoles, attachGroups)) =>
                          // A staff row, or one that was, also drops the staff cache: it may hold
                          // a miss for this name, or the row's former permissions. An upsert over
                          // an existing row may have changed its kind and its password, which ends
                          // its open sessions (AccountStanding).
                          if !out.inserted || attachRoles.nonEmpty || attachGroups.nonEmpty ||
                            staff || wasStaff
                          then invalidateEffectiveCache()
                          val u = RbacUser(
                            out.id,
                            resolvedTenantId,
                            username,
                            kind,
                            enabled = enabled,
                            mustChangePassword = mustChangePassword,
                            email = effEmail
                          )
                          store.upsertUserIdentity(u)
                          Right(u)
                  }
  }

  /** Names -> rows for a user create, before anything is written. */
  private def resolveMemberships(
      tenantId: Option[String],
      m: UserMemberships,
      // false for an existing row: an omitted list then attaches nothing, so its default is
      // not resolved (and cannot be refused).
      applyDefaults: Boolean
  ): Either[SupervisorError, (List[RbacRole], List[RbacGroup])] =
    m match
      case UserMemberships.IdpManaged               => Right((Nil, Nil))
      case UserMemberships.Requested(roles, groups) =>
        tenantId match
          case None =>
            if roles.isDefined || groups.isDefined then
              Left(
                SupervisorError.InvalidMembership(
                  "memberships_not_applicable",
                  "roles and groups do not apply to a tenant-less account"
                )
              )
            else Right((Nil, Nil))
          case Some(tid) =>
            def names(requested: Option[List[String]], defaults: List[String]): List[String] =
              requested.getOrElse(if applyDefaults then defaults else Nil).distinct
            val roleNames  = names(roles, BuiltinRbac.DefaultRoles)
            val groupNames = names(groups, BuiltinRbac.DefaultGroups)
            // Only an explicit empty list is refused (the defaults are never empty).
            if roles.exists(_.isEmpty) then
              Left(
                SupervisorError.InvalidMembership(
                  "roles_required",
                  "a tenant user needs at least one role"
                )
              )
            else if groups.exists(_.isEmpty) then
              Left(
                SupervisorError.InvalidMembership(
                  "groups_required",
                  "a tenant user needs at least one group"
                )
              )
            else
              val byRole  = store.listRoles(tid).map(r => r.name -> r).toMap
              val byGroup = store.listGroups(tid).map(g => g.name -> g).toMap
              val badRole = roleNames.filterNot(byRole.contains)
              val badGrp  = groupNames.filterNot(byGroup.contains)
              if badRole.nonEmpty then
                Left(
                  SupervisorError.InvalidMembership(
                    "unknown_role",
                    s"unknown role(s) in tenant '$tid': ${badRole.mkString(", ")}"
                  )
                )
              else if badGrp.nonEmpty then
                Left(
                  SupervisorError.InvalidMembership(
                    "unknown_group",
                    s"unknown group(s) in tenant '$tid': ${badGrp.mkString(", ")}"
                  )
                )
              else Right((roleNames.map(byRole), groupNames.map(byGroup)))

  def updateUserPassword(
      userId: String,
      password: Option[String],
      kind: Option[String],
      userStore: ai.starlake.quack.ondemand.state.UserStore,
      mustChangePassword: Option[Boolean] = None,
      email: Option[Option[String]] = None,
      enabled: Option[Boolean] = None,
      // Replaces a staff row's platform roles (issue #274), matched ignoring case; None leaves
      // them. Refused unless the row is, or becomes, staff.
      platformRoles: Option[List[String]] = None
  ): IO[Either[SupervisorError, RbacUser]] = IO.blocking {
    withCacheRecovery("updateUserPassword") {
      // mustChangePassword = Some(true) with no password is a legitimate flag-only
      // update (ALTER USER ... REQUIRE PASSWORD CHANGE, edge/admin's
      // RequirePasswordChangeFn seam): the needRewrite branch below persists the flag
      // through the row's EXISTING hash rather than requiring a fresh credential.
      store.getUserById(userId) match
        case None    => Left(SupervisorError.NotFound(s"user not found: $userId"))
        case Some(u) =>
          // email: outer None = unchanged (leave the rule untouched); Some(inner) = a
          // write, resolved against the ROW's username so an email-format user's email
          // stays locked to the username and a conflicting value is refused.
          val emailCheck: Either[SupervisorError, Option[Option[String]]] = email match
            case None        => Right(None)
            case Some(inner) =>
              EmailPolicy.resolve(u.username, inner) match
                case Left(msg)  => Left(SupervisorError.InvalidEmail(msg))
                case Right(eff) => Right(Some(eff))
          val kindCheck: Either[SupervisorError, Option[String]] = kind match
            case None    => Right(None)
            case Some(k) =>
              ai.starlake.quack.ondemand.state.UserKind
                .normalize(k)
                .map(Some(_))
                .left
                .map(SupervisorError.InvalidArgument(_))
          // The platform-role writes the update makes: (clear before the kind write, set after
          // it). A move away from staff clears the roles before the row stops being staff; a row
          // that is or becomes staff gets the roles named after it is staff, and a move to staff
          // naming none writes none, so edges from an earlier stint never come back. Refused
          // before anything is written: the store's CHECK would otherwise answer a staff row
          // with a tenant as a raw failure.
          def platformCheck(
              newKind: String
          ): Either[SupervisorError, (Boolean, Option[Set[String]])] =
            val toStaff  = newKind.equalsIgnoreCase(ai.starlake.quack.ondemand.state.UserKind.Staff)
            val wasStaff = u.kind.equalsIgnoreCase(ai.starlake.quack.ondemand.state.UserKind.Staff)
            if toStaff && u.tenant.isDefined then
              Left(SupervisorError.InvalidMembership("invalid_kind", "a staff user has no tenant"))
            else if !toStaff && platformRoles.isDefined then
              Left(
                SupervisorError.InvalidMembership(
                  "invalid_kind",
                  "platform roles apply to staff users only"
                )
              )
            else
              platformRoles match
                case Some(names) => resolvePlatformRoles(names).map(ids => (false, Some(ids)))
                case None        =>
                  Right(
                    (
                      wasStaff && !toStaff,
                      Option.when(toStaff && !wasStaff)(Set.empty[String])
                    )
                  )
          emailCheck
            .flatMap(e => kindCheck.map(k => (e, k)))
            .flatMap((e, k) => platformCheck(k.getOrElse(u.kind)).map(p => (e, k, p))) match
            case Left(err)                                                          => Left(err)
            case Right((effEmail, normalKind, (clearPlatformRoles, platformWrite))) =>
              val newKind = normalKind.getOrElse(u.kind)
              if clearPlatformRoles then store.setUserPlatformRoles(u.id, Set.empty)
              // A rotation always writes the flag: the requested value, or false when
              // absent -- an unflagged admin reset hands out a normal password and
              // clears any pending must-change state. Kind-only updates leave it alone.
              val newFlag = password.map { pw =>
                val flag = mustChangePassword.getOrElse(false)
                userStore.upsertUser(
                  u.tenant,
                  u.username,
                  pw,
                  newKind,
                  mustChangePassword = Some(flag),
                  email = effEmail
                )
                flag
              }
              // The effective mustChangePassword to persist: `newFlag` (set only when a
              // password rotation happened, already folding in the requested flag with a
              // false default) wins when present; otherwise a flag-only request (no
              // password) uses the caller's `mustChangePassword` argument directly;
              // otherwise the row's existing value is preserved. Without this fallback a
              // flag-only call's `mustChangePassword` argument is silently dropped -
              // `newFlag` is `None` whenever `password` is `None`, regardless of what was
              // requested.
              val effMustChangePassword =
                newFlag.orElse(mustChangePassword).getOrElse(u.mustChangePassword)
              // enabled, mustChangePassword (flag-only, no password), and/or email land
              // via a row rewrite through the control-plane store with the
              // already-persisted hash, so only the intended columns move.
              // upsertUserIdentity below does NOT persist mustChangePassword, so a
              // flag-only request (password empty) MUST go through this rewrite or the
              // flag is silently dropped. The password branch above never writes
              // `enabled`, so a lock rides this rewrite even when a rotation happened
              // in the same request.
              val needRewrite =
                enabled.nonEmpty || mustChangePassword.nonEmpty ||
                  (password.isEmpty && effEmail.nonEmpty)
              val rewriteOk: Either[SupervisorError, Unit] =
                if !needRewrite then Right(())
                else
                  store.getPasswordHash(u.tenant, u.username) match
                    case Some(hash) =>
                      store.upsertUserWithHash(
                        u.tenant,
                        u.username,
                        hash,
                        newKind,
                        enabled = enabled.getOrElse(u.enabled),
                        mustChangePassword = effMustChangePassword,
                        email = effEmail.getOrElse(u.email)
                      )
                      Right(())
                    case None =>
                      // A row with no stored hash cannot be rewritten without inventing
                      // a credential. Refuse loudly rather than answering ok while
                      // writing nothing; unreachable for API-created rows because
                      // password_hash is NOT NULL, so this only ever names corruption.
                      Left(
                        SupervisorError.Internal(
                          s"user ${u.username} has no stored password hash; update refused"
                        )
                      )
              rewriteOk match
                case Left(err) => Left(err)
                case Right(()) =>
                  // upsertUserIdentity only writes (tenant, username, kind) on conflict,
                  // so the flag/email/enabled just persisted above survive; carry them
                  // on the returned value.
                  val updated =
                    u.copy(
                      kind = newKind,
                      mustChangePassword = effMustChangePassword,
                      email = effEmail.getOrElse(u.email),
                      enabled = enabled.getOrElse(u.enabled)
                    )
                  store.upsertUserIdentity(updated)
                  platformWrite.foreach(ids => store.setUserPlatformRoles(u.id, ids))
                  invalidateEffectiveCache()
                  Right(updated)
    }
  }

  def deleteUser(userId: String): IO[Either[SupervisorError, Unit]] = IO.blocking {
    withCacheRecovery("deleteUser") {
      store.getUserById(userId) match
        case None    => Left(SupervisorError.NotFound(s"user not found: $userId"))
        case Some(_) =>
          // ON DELETE CASCADE in qodstate_user_role / user_group / pool_permission cleans up the
          // user's edges automatically.
          store.deleteUser(userId)
          invalidateEffectiveCache()
          Right(())
    }
  }

  /** The users of the tenant whose id is `tenant` (none for an unknown id), or of every tenant for
    * `None`. An id, never a display name: one tenant's display name can be another tenant's id, so
    * a caller resolves what was typed once (`HandlerResolvers.resolveTenantId`) and checks its
    * scope on that id.
    */
  def listUsers(tenant: Option[String]): List[RbacUser] = tenant match
    case Some(t) => if tenants.contains(t) then store.listUsers(Some(t)) else Nil
    case None    => store.listUsers(None)

  // ---------- Platform roles (issue #274) ----------

  def listPlatformRoles(): List[ai.starlake.quack.ondemand.state.PlatformRole] =
    store.listPlatformRoles()

  private def permissionRefusal(ps: Set[String]): Option[SupervisorError] =
    val known   = declared.map(_.name).toSet
    val unknown = ps.diff(known).toList.sorted
    if unknown.isEmpty then None
    else
      Some(
        SupervisorError.InvalidMembership(
          "unknown_permission",
          s"no loaded module declares: ${unknown.mkString(", ")}"
        )
      )

  /** The stored role named `name`, ignoring case: an exact match first, else the first other. */
  private def platformRoleNamed(
      name: String
  ): Option[ai.starlake.quack.ondemand.state.PlatformRole] =
    val all = store.listPlatformRoles()
    all.find(_.name == name).orElse(all.find(_.name.equalsIgnoreCase(name)))

  /** Names are unique ignoring case, so `Support` is taken while `support` exists. */
  private def roleNameRefusal(name: String, exceptId: Option[String]): Option[SupervisorError] =
    val n = name.trim
    if n.isEmpty then Some(SupervisorError.InvalidArgument("a platform role needs a name"))
    else if n.equalsIgnoreCase(ai.starlake.quack.ondemand.rbac.PlatformPermissions.ReservedRoleName)
    then Some(SupervisorError.ReservedName(s"'$n' is reserved: superusers hold every permission"))
    else
      store
        .listPlatformRoles()
        .find(r => r.name.equalsIgnoreCase(n) && !exceptId.contains(r.id))
        .map(r => SupervisorError.NameTaken(s"a platform role named '${r.name}' already exists"))

  /** True when `t`, or a cause of it, is a unique violation (SQLState 23505). */
  private def isUniqueViolation(t: Throwable): Boolean =
    Iterator
      .iterate(t)(_.getCause)
      .takeWhile(_ != null)
      .take(16)
      .exists {
        case e: java.sql.SQLException => e.getSQLState == "23505"
        case _                        => false
      }

  /** `write`, with the database's unique index on `lower(name)` (Liquibase 0061) answering a name
    * another writer took after [[roleNameRefusal]] read the roles as `NameTaken`.
    */
  private def platformRoleWrite[A](name: String)(write: => A): Either[SupervisorError, A] =
    try Right(write)
    catch
      case t: Throwable if isUniqueViolation(t) =>
        Left(SupervisorError.NameTaken(s"a platform role named '$name' already exists"))

  def createPlatformRole(
      name: String,
      description: Option[String],
      permissions: Set[String]
  ): Either[SupervisorError, ai.starlake.quack.ondemand.state.PlatformRole] =
    withCacheRecovery("createPlatformRole") {
      roleNameRefusal(name, None).orElse(permissionRefusal(permissions)) match
        case Some(e) => Left(e)
        case None    =>
          platformRoleWrite(name.trim)(
            store.insertPlatformRole(name.trim, description, permissions)
          ).map { r =>
            invalidateEffectiveCache()
            r
          }
    }

  def updatePlatformRole(
      id: String,
      name: Option[String],
      description: Option[Option[String]],
      permissions: Option[Set[String]]
  ): Either[SupervisorError, ai.starlake.quack.ondemand.state.PlatformRole] =
    withCacheRecovery("updatePlatformRole") {
      store.getPlatformRole(id) match
        case None      => Left(SupervisorError.NotFound(s"platform role not found: $id"))
        case Some(cur) =>
          val newName  = name.map(_.trim).getOrElse(cur.name)
          val newDesc  = description.getOrElse(cur.description)
          val newPerms = permissions.getOrElse(cur.permissions)
          // An unchanged permission set may hold names no module declares any more: keep them.
          val permCheck = permissions.flatMap(p => permissionRefusal(p.diff(cur.permissions)))
          roleNameRefusal(newName, Some(id)).orElse(permCheck) match
            case Some(e) => Left(e)
            case None    =>
              platformRoleWrite(newName)(
                store.updatePlatformRole(id, newName, newDesc, newPerms)
              ).flatMap {
                case None    => Left(SupervisorError.NotFound(s"platform role not found: $id"))
                case Some(r) =>
                  invalidateEffectiveCache()
                  Right(r)
              }
    }

  def deletePlatformRole(id: String): Either[SupervisorError, Unit] =
    withCacheRecovery("deletePlatformRole") {
      if store.deletePlatformRole(id) then
        invalidateEffectiveCache()
        Right(())
      else Left(SupervisorError.NotFound(s"platform role not found: $id"))
    }

  def platformRoleNamesOf(userId: String): List[String] =
    store.listUserPlatformRoleIds(userId).flatMap(store.getPlatformRole).map(_.name).sorted

  /** Replaces a staff user's platform roles by name, matched ignoring case.
    *
    * No per-user lock serializes user mutators, so a kind change landing between the kind check
    * here and the write can leave edges on a row that is no longer staff. They grant nothing
    * ([[staffPrincipal]] reads staff rows only), and every move back to staff rewrites the set
    * ([[createUser]], [[updateUserPassword]]), so they never come back into force.
    */
  def setUserPlatformRoles(userId: String, roleNames: List[String]): Either[SupervisorError, Unit] =
    withCacheRecovery("setUserPlatformRoles") {
      store.getUserById(userId) match
        case None => Left(SupervisorError.NotFound(s"user not found: $userId"))
        case Some(u) if !u.kind.equalsIgnoreCase(ai.starlake.quack.ondemand.state.UserKind.Staff) =>
          Left(
            SupervisorError.InvalidMembership(
              "invalid_kind",
              "platform roles apply to staff users only"
            )
          )
        case Some(u) =>
          resolvePlatformRoles(roleNames).map { ids =>
            store.setUserPlatformRoles(u.id, ids)
            invalidateEffectiveCache()
          }
    }

  /** Platform role names -> ids, ignoring case; refused when any name matches no role. */
  private def resolvePlatformRoles(names: List[String]): Either[SupervisorError, Set[String]] =
    val found   = names.map(_.trim).distinct.map(n => n -> platformRoleNamed(n))
    val missing = found.collect { case (n, None) => n }
    if missing.nonEmpty then
      Left(
        SupervisorError.InvalidMembership(
          "unknown_role",
          s"unknown platform role(s): ${missing.mkString(", ")}"
        )
      )
    else Right(found.flatMap(_._2).map(_.id).toSet)

  // ---------- RBAC: roles ----------

  /** Built-in roles and groups ([[state.BuiltinRbac]]) are frozen: their own definition (delete,
    * permissions, policies, role bindings, pool grants) is refused here, while user memberships
    * stay editable. Each guard runs after the existence check so a missing id still 404s.
    *
    * The decision reads the store row, never the in-memory resolver: under HA a replica whose
    * resolver has not yet refreshed after a peer's createTenant would otherwise see no built-in
    * flag and let the definition be stripped.
    */
  private def builtinRoleError(roleId: String): Option[SupervisorError] =
    store
      .getRole(roleId)
      .filter(_.builtin)
      .map(r =>
        SupervisorError.BuiltinProtected(s"role '${r.name}' is built-in and cannot be modified")
      )

  private def builtinGroupError(groupId: String): Option[SupervisorError] =
    store
      .getGroup(groupId)
      .filter(_.builtin)
      .map(g =>
        SupervisorError.BuiltinProtected(s"group '${g.name}' is built-in and cannot be modified")
      )

  private def reservedNameError(kind: String, name: String): Option[SupervisorError] =
    Option.when(state.BuiltinRbac.isReserved(name))(
      SupervisorError.ReservedName(
        s"$kind name '$name' uses the reserved prefix '${state.BuiltinRbac.ReservedPrefix}'"
      )
    )

  def createRole(
      tenantId: String,
      name: String,
      description: Option[String] = None
  ): IO[Either[SupervisorError, RbacRole]] = IO.blocking {
    withCacheRecovery("createRole") {
      val reserved = reservedNameError("role", name)
      if name.isEmpty then Left(SupervisorError.InvalidArgument("role name must be non-empty"))
      else if !tenants.contains(tenantId) then
        Left(SupervisorError.NotFound(s"tenant not found: $tenantId"))
      else if reserved.isDefined then Left(reserved.get)
      else if store.findRole(tenantId, name).isDefined then
        Left(SupervisorError.AlreadyExists(s"role '$name' already exists in tenant '$tenantId'"))
      else
        val r = RbacRole(newId("r"), tenantId, name, description)
        store.upsertRole(r)
        rbacResolver.putRole(r)
        invalidateEffectiveCache()
        Right(r)
    }
  }

  def deleteRole(id: String): IO[Either[SupervisorError, Unit]] = IO.blocking {
    withCacheRecovery("deleteRole") {
      store.getRole(id) match
        case None    => Left(SupervisorError.NotFound(s"role not found: $id"))
        case Some(_) =>
          builtinRoleError(id) match
            case Some(err) => Left(err)
            case None      =>
              store.deleteRole(id)
              rbacResolver.removeRole(id)
              invalidateEffectiveCache()
              Right(())
    }
  }

  def listRoles(tenantId: String): List[RbacRole] = store.listRoles(tenantId)

  def grantRolePermission(
      roleId: String,
      catalog: String,
      schema: String,
      table: String,
      verb: String
  ): IO[Either[SupervisorError, RolePermission]] = IO.blocking {
    withCacheRecovery("grantRolePermission") {
      val builtin = builtinRoleError(roleId)
      val upper   = verb.toUpperCase(Locale.ROOT)
      if !RolePermission.ValidVerbs.contains(upper) then
        Left(
          SupervisorError.InvalidArgument(
            s"verb must be one of ${RolePermission.ValidVerbs.mkString(", ")}"
          )
        )
      else if store.getRole(roleId).isEmpty then
        Left(SupervisorError.NotFound(s"role not found: $roleId"))
      else if builtin.isDefined then Left(builtin.get)
      else
        val p         = RolePermission(newId("rp"), roleId, catalog, schema, table, upper)
        val persisted = store.insertRolePermission(p)
        rbacResolver.putRolePermission(persisted)
        invalidateEffectiveCache()
        Right(persisted)
    }
  }

  def revokeRolePermission(id: String): IO[Either[SupervisorError, Unit]] = IO.blocking {
    withCacheRecovery("revokeRolePermission") {
      val builtin = store.getRolePermission(id).flatMap(p => builtinRoleError(p.roleId))
      if builtin.isDefined then Left(builtin.get)
      else if store.deleteRolePermission(id) then
        rbacResolver.removeRolePermission(id)
        invalidateEffectiveCache()
        Right(())
      else Left(SupervisorError.NotFound(s"role permission not found: $id"))
    }
  }

  def listRolePermissions(roleId: String): List[RolePermission] =
    store.listRolePermissions(roleId)

  // ---------- RBAC: column policies ----------

  /** Resolve a column-policy id to its owning tenant via the parent role. Used by
    * `TenantScopeCheck` to refuse cross-tenant calls without a separate join.
    */
  def tenantForColumnPolicy(id: String): Option[String] =
    store.getColumnPolicy(id).flatMap(p => tenantForRole(p.roleId))

  /** A policy's catalog, schema or table left blank (after trim) matches no table
    * (`PolicyCoverage.covers` compares names; only "*" is a wildcard), so the policy would be
    * stored and never apply: a mask or row filter its author believes in force. Column policies are
    * judged by `ColumnPolicyDefinition` and row policies by `RowPolicyDefinition`, each shared by
    * the interactive create and by the manifest validation of both imports (the full one and the
    * RBAC-only one), which refuses before anything is written.
    */
  def createColumnPolicy(
      roleId: String,
      catalogName: String,
      schemaName: String,
      tableName: String,
      columnName: String,
      action: String,
      transformSql: Option[String]
  ): IO[Either[SupervisorError, state.RoleColumnPolicy]] = IO.blocking {
    withCacheRecovery("createColumnPolicy") {
      val definition = builtinRoleError(roleId).toLeft(()).flatMap { _ =>
        ai.starlake.quack.edge.cls.ColumnPolicyDefinition
          .validate(
            catalogName,
            schemaName,
            tableName,
            columnName,
            action,
            transformSql
          )
          .left
          .map(SupervisorError.InvalidArgument.apply)
      }
      definition
        .map(canonical =>
          state.RoleColumnPolicy(
            id = newId("cp"),
            roleId = roleId,
            catalogName = catalogName,
            schemaName = schemaName,
            tableName = tableName,
            columnName = columnName,
            action = action,
            transformSql = canonical
          )
        )
        .flatMap(policy => maskTypeError(policy).toLeft(policy))
        .flatMap { policy =>
          store.insertColumnPolicyIfScopeFree(policy).left.map(p => scopeTaken(p.id)).map {
            persisted =>
              invalidateEffectiveCache()
              persisted
          }
        }
    }
  }

  /** The refusal of a column policy create whose names fold to those of the role's policy
    * `existingId` ([[rbac.PolicyScope]]): the node would apply both.
    */
  private def scopeTaken(existingId: String): SupervisorError =
    SupervisorError.PolicyExists(
      s"the role already holds policy $existingId on the same names as DuckDB binds them " +
        s"(ASCII letters folded): update or delete $existingId instead"
    )

  /** The refusal of a row policy write whose name the tenant's policy `p` already holds on the same
    * table, compared as DuckDB binds names ([[rbac.PolicyScope.of]]).
    */
  private def rowPolicyNameTaken(p: state.RoleRowPolicy): SupervisorError =
    SupervisorError.PolicyExists(
      s"a row policy named ${p.name} already exists on ${p.catalogName}.${p.schemaName}.${p.tableName} (${p.id})"
    )

  /** [[updateColumnPolicy]] that also writes the policy's names as given, which must fold to the
    * stored ones ([[rbac.PolicyScope]]): a `CREATE OR REPLACE` spelling the column in another ASCII
    * case rewrites the one policy, spelled the new way.
    */
  def replaceColumnPolicy(
      id: String,
      catalogName: String,
      schemaName: String,
      tableName: String,
      columnName: String,
      action: String,
      transformSql: Option[String]
  ): IO[Either[SupervisorError, Unit]] = IO.blocking {
    withCacheRecovery("replaceColumnPolicy") {
      store
        .getColumnPolicy(id)
        .toRight(SupervisorError.NotFound(s"column policy $id not found"))
        .flatMap { existing =>
          val respelled = existing.copy(
            catalogName = catalogName,
            schemaName = schemaName,
            tableName = tableName,
            columnName = columnName,
            action = action
          )
          builtinRoleError(existing.roleId)
            .orElse(
              Option.when(rbac.PolicyScope.of(respelled) != rbac.PolicyScope.of(existing))(
                SupervisorError.InvalidArgument(s"column policy $id covers another column")
              )
            )
            .toLeft(())
            .flatMap { _ =>
              ai.starlake.quack.edge.cls.ColumnPolicyDefinition
                .validate(catalogName, schemaName, tableName, columnName, action, transformSql)
                .left
                .map(SupervisorError.InvalidArgument.apply)
                .map(canonical => respelled.copy(transformSql = canonical))
                .flatMap(policy => maskTypeError(policy).toLeft(policy))
            }
        }
        .flatMap { policy =>
          if store.replaceColumnPolicy(policy) then
            invalidateEffectiveCache()
            Right(())
          else Left(SupervisorError.NotFound(s"column policy $id not found"))
        }
    }
  }

  def updateColumnPolicy(
      id: String,
      action: String,
      transformSql: Option[String]
  ): IO[Either[SupervisorError, Unit]] = IO.blocking {
    withCacheRecovery("updateColumnPolicy") {
      store
        .getColumnPolicy(id)
        .toRight(SupervisorError.NotFound(s"column policy $id not found"))
        .flatMap { existing =>
          builtinRoleError(existing.roleId).toLeft(()).flatMap { _ =>
            ai.starlake.quack.edge.cls.ColumnPolicyDefinition
              .validate(
                existing.catalogName,
                existing.schemaName,
                existing.tableName,
                existing.columnName,
                action,
                transformSql
              )
              .left
              .map(SupervisorError.InvalidArgument.apply)
              .flatMap(canonical =>
                maskTypeError(existing.copy(action = action, transformSql = canonical))
                  .toLeft(canonical)
              )
          }
        }
        .flatMap { canonical =>
          if store.updateColumnPolicy(id, action, canonical) then
            invalidateEffectiveCache()
            Right(())
          else Left(SupervisorError.NotFound(s"column policy $id not found"))
        }
    }
  }

  /** [[maskTypeRefusal]] for `policy`, as the write's error. */
  private def maskTypeError(policy: state.RoleColumnPolicy): Option[SupervisorError] =
    tenantForRole(policy.roleId)
      .flatMap(tenant => maskTypeRefusal(tenant, policy))
      .map(SupervisorError.InvalidArgument.apply)

  def deleteColumnPolicy(id: String): IO[Either[SupervisorError, Unit]] = IO.blocking {
    withCacheRecovery("deleteColumnPolicy") {
      val builtin = store.getColumnPolicy(id).flatMap(p => builtinRoleError(p.roleId))
      if builtin.isDefined then Left(builtin.get)
      else if store.deleteColumnPolicy(id) then { invalidateEffectiveCache(); Right(()) }
      else Left(SupervisorError.NotFound(s"column policy $id not found"))
    }
  }

  def listColumnPoliciesByRole(roleId: String): IO[List[state.RoleColumnPolicy]] =
    IO.blocking(store.listColumnPolicies(roleId))

  // ---------- RBAC: row policies ----------

  def tenantForRowPolicy(id: String): Option[String] =
    store.getRowPolicy(id).flatMap(p => tenantForRole(p.roleId))

  /** Creates the row policy `name` on `catalogName`.`schemaName`.`tableName` for the statements of
    * `command`, refused when the role is built-in, the name breaks [[state.RowPolicyName]], the
    * definition breaks [[ai.starlake.quack.edge.rls.RowPolicyDefinition]], or a policy of the
    * role's tenant already holds the name on that table.
    */
  def createRowPolicy(
      roleId: String,
      catalogName: String,
      schemaName: String,
      tableName: String,
      name: String,
      command: state.RowPolicyCommand,
      usingSql: Option[String],
      withCheckSql: Option[String]
  ): IO[Either[SupervisorError, state.RoleRowPolicy]] = IO.blocking {
    withCacheRecovery("createRowPolicy") {
      for
        tenant <- tenantForRole(roleId).toRight(SupervisorError.NotFound(s"role $roleId not found"))
        _      <- builtinRoleError(roleId).toLeft(())
        _      <- state.RowPolicyName.validate(name).left.map(SupervisorError.InvalidArgument.apply)
        canon  <- ai.starlake.quack.edge.rls.RowPolicyDefinition
          .validate(catalogName, schemaName, tableName, command, usingSql, withCheckSql)
          .left
          .map(SupervisorError.InvalidArgument.apply)
        persisted <- store
          .insertRowPolicyIfNameFree(
            state.RoleRowPolicy(
              newId("rp"),
              roleId,
              catalogName,
              schemaName,
              tableName,
              canon,
              command,
              name
            ),
            tenant
          )
          .left
          .map(rowPolicyNameTaken)
      yield
        invalidateEffectiveCache()
        persisted
    }
  }

  /** Changes the name, the role or the USING predicate of row policy `id` (never its table or its
    * command), in this order of refusals: the policy exists (404); neither its role nor a new role
    * is built-in; at least one change is given; a new role belongs to the policy's tenant; a new
    * name passes [[state.RowPolicyName]]; the clauses pass
    * [[ai.starlake.quack.edge.rls.RowPolicyDefinition]] with the stored command; the name is free
    * in the tenant and table. Answers the row as the store read it under the tenant's lock and as
    * it wrote it, which is what an audit of the change reads.
    */
  def alterRowPolicy(
      id: String,
      name: Option[String],
      roleId: Option[String],
      usingSql: Option[String],
      withCheckSql: Option[String]
  ): IO[Either[SupervisorError, state.RowPolicyAltered]] = IO.blocking {
    withCacheRecovery("alterRowPolicy") {
      for
        existing <- store
          .getRowPolicy(id)
          .toRight(SupervisorError.NotFound(s"row policy $id not found"))
        tenant <- tenantForRole(existing.roleId)
          .toRight(SupervisorError.NotFound(s"row policy $id not found"))
        _ <- builtinRoleError(existing.roleId).toLeft(())
        _ <- Either.cond(
          name.nonEmpty || roleId.nonEmpty || usingSql.nonEmpty || withCheckSql.nonEmpty,
          (),
          SupervisorError.InvalidArgument(
            "nothing to change: give a name, a role, USING or WITH CHECK"
          )
        )
        newRole <- roleId match
          case None    => Right(existing.roleId)
          case Some(r) =>
            if !tenantForRole(r).contains(tenant) then
              Left(SupervisorError.InvalidArgument(s"role $r is not a role of the policy's tenant"))
            else builtinRoleError(r).toLeft(r)
        newName <- name.fold(Right(existing.name))(n =>
          state.RowPolicyName.validate(n).left.map(SupervisorError.InvalidArgument.apply)
        )
        canon <- ai.starlake.quack.edge.rls.RowPolicyDefinition
          .validate(
            existing.catalogName,
            existing.schemaName,
            existing.tableName,
            existing.command,
            usingSql.orElse(Option(existing.predicateSql)),
            withCheckSql
          )
          .left
          .map(SupervisorError.InvalidArgument.apply)
        // Only the changes the request gave: the store applies them to the row it reads under the
        // tenant's lock, so a concurrent alter of another field is never reverted.
        written <- store
          .alterRowPolicyIfNameFree(
            id,
            tenant,
            name.map(_ => newName),
            roleId.map(_ => newRole),
            usingSql.map(_ => canon)
          )
          .left
          .map(rowPolicyNameTaken)
        altered <- written.toRight(SupervisorError.NotFound(s"row policy $id not found"))
      yield
        invalidateEffectiveCache()
        altered
    }
  }

  def deleteRowPolicy(id: String): IO[Either[SupervisorError, Unit]] = IO.blocking {
    withCacheRecovery("deleteRowPolicy") {
      val builtin = store.getRowPolicy(id).flatMap(p => builtinRoleError(p.roleId))
      if builtin.isDefined then Left(builtin.get)
      else if store.deleteRowPolicy(id) then { invalidateEffectiveCache(); Right(()) }
      else Left(SupervisorError.NotFound(s"row policy $id not found"))
    }
  }

  def listRowPoliciesByRole(roleId: String): IO[List[state.RoleRowPolicy]] =
    IO.blocking(store.listRowPolicies(roleId))

  // ---------- RBAC: groups ----------

  def createGroup(
      tenantId: String,
      name: String,
      description: Option[String] = None
  ): IO[Either[SupervisorError, RbacGroup]] = IO.blocking {
    withCacheRecovery("createGroup") {
      val reserved = reservedNameError("group", name)
      if name.isEmpty then Left(SupervisorError.InvalidArgument("group name must be non-empty"))
      else if !tenants.contains(tenantId) then
        Left(SupervisorError.NotFound(s"tenant not found: $tenantId"))
      else if reserved.isDefined then Left(reserved.get)
      else if store.findGroup(tenantId, name).isDefined then
        Left(SupervisorError.AlreadyExists(s"group '$name' already exists in tenant '$tenantId'"))
      else
        val g = RbacGroup(newId("g"), tenantId, name, description)
        store.upsertGroup(g)
        rbacResolver.putGroup(g)
        invalidateEffectiveCache()
        Right(g)
    }
  }

  def deleteGroup(id: String): IO[Either[SupervisorError, Unit]] = IO.blocking {
    withCacheRecovery("deleteGroup") {
      store.getGroup(id) match
        case None    => Left(SupervisorError.NotFound(s"group not found: $id"))
        case Some(_) =>
          builtinGroupError(id) match
            case Some(err) => Left(err)
            case None      =>
              store.deleteGroup(id)
              rbacResolver.removeGroup(id)
              invalidateEffectiveCache()
              Right(())
    }
  }

  def listGroups(tenantId: String): List[RbacGroup] = store.listGroups(tenantId)

  /** User ids belonging to a group, for the SCIM Group.members projection. */
  def usersInGroup(groupId: String): List[String] = store.listUsersInGroup(groupId)

  /** Batch membership read for the SCIM Groups list: one query for all users' group edges instead
    * of one usersInGroup call per group.
    */
  def groupsByUsers(userIds: List[String]): Map[String, Set[String]] =
    store.listGroupsByUsers(userIds)

  /** SCIM externalId writes: identity metadata only, no effect on the RBAC closure, so no
    * effective-cache invalidation.
    */
  def setUserExternalId(id: String, externalId: Option[String]): Unit =
    store.setUserExternalId(id, externalId)

  /** Set (Some) or clear (None) a user's maximum personal access token lifetime. The caller
    * validated it and refused a tenant-less row (the store also leaves a value off such a row, and
    * stores a value under 1 as cleared). The cached effective sets carry the user row (user
    * responses read it), so they are dropped.
    */
  def setUserPatMaxTtl(userId: String, sec: Option[Long]): Unit =
    store.setUserPatMaxTtl(userId, sec)
    invalidateEffectiveCache()

  def setGroupExternalId(id: String, externalId: Option[String]): Unit =
    store.setGroupExternalId(id, externalId)

  def listRolesForGroup(groupId: String): List[RbacRole] =
    val graph = rbacResolver.graph
    graph.rolesForGroup(groupId).toList.flatMap(graph.role).sortBy(_.name)

  // ---------- RBAC: memberships ----------

  def addUserRole(userId: String, roleId: String): IO[Either[SupervisorError, Unit]] = IO.blocking {
    withCacheRecovery("addUserRole") {
      membershipCheck(userId, roleId, store.getRole(_), _.tenantId, "role") match
        case Some(err) => Left(err)
        case None      =>
          store.addUserRole(userId, roleId)
          invalidateEffectiveCache()
          Right(())
    }
  }

  def removeUserRole(userId: String, roleId: String): IO[Either[SupervisorError, Unit]] =
    IO.blocking {
      withCacheRecovery("removeUserRole") {
        store.removeUserRole(userId, roleId)
        invalidateEffectiveCache()
        Right(())
      }
    }

  def addUserGroup(userId: String, groupId: String): IO[Either[SupervisorError, Unit]] =
    IO.blocking {
      withCacheRecovery("addUserGroup") {
        membershipCheck(userId, groupId, store.getGroup(_), _.tenantId, "group") match
          case Some(err) => Left(err)
          case None      =>
            store.addUserGroup(userId, groupId)
            invalidateEffectiveCache()
            Right(())
      }
    }

  def removeUserGroup(userId: String, groupId: String): IO[Either[SupervisorError, Unit]] =
    IO.blocking {
      withCacheRecovery("removeUserGroup") {
        store.removeUserGroup(userId, groupId)
        invalidateEffectiveCache()
        Right(())
      }
    }

  /** Sets a group's members to exactly `members` and, when `externalId` is given, its externalId,
    * as one write: every joining member is checked (a user of the group's tenant) before anything
    * is written, and the writes run in one control-plane transaction, so a member deleted in the
    * meantime refuses the whole write (or, past the check, fails it on the edge's foreign key and
    * rolls it back) instead of leaving part of it applied. SCIM's group PUT and PATCH.
    */
  def setGroupState(
      groupId: String,
      members: Set[String],
      externalId: Option[Option[String]]
  ): IO[Either[SupervisorError, Unit]] = IO.blocking {
    withCacheRecovery("setGroupState") {
      store.getGroup(groupId) match
        case None    => Left(SupervisorError.NotFound(s"group not found: $groupId"))
        case Some(g) =>
          store.atomically {
            val current = store.listUsersInGroup(groupId).toSet
            val joining = (members -- current).toList.sorted
            joining.find(uid => store.getUserById(uid).forall(!_.tenant.contains(g.tenantId))) match
              case Some(uid) =>
                Left(SupervisorError.InvalidArgument(s"member not found in tenant: $uid"))
              case None =>
                joining.foreach(uid => store.addUserGroup(uid, groupId))
                (current -- members).foreach(uid => store.removeUserGroup(uid, groupId))
                externalId.foreach(e => store.setGroupExternalId(groupId, e))
                Right(())
          } match
            case Left(e)   => Left(e)
            case Right(()) =>
              invalidateEffectiveCache()
              Right(())
    }
  }

  def addGroupRole(groupId: String, roleId: String): IO[Either[SupervisorError, Unit]] =
    IO.blocking {
      withCacheRecovery("addGroupRole") {
        (store.getGroup(groupId), store.getRole(roleId)) match
          case (None, _) => Left(SupervisorError.NotFound(s"group not found: $groupId"))
          case (_, None) => Left(SupervisorError.NotFound(s"role not found: $roleId"))
          case (Some(g), Some(r)) if g.tenantId != r.tenantId =>
            Left(
              SupervisorError.InvalidArgument(
                s"cross-tenant membership not allowed: group tenant ${g.tenantId} " +
                  s"!= role tenant ${r.tenantId}"
              )
            )
          case (Some(_), Some(_)) =>
            builtinGroupError(groupId) match
              case Some(err) => Left(err)
              case None      =>
                store.addGroupRole(groupId, roleId)
                rbacResolver.addGroupRoleEdge(groupId, roleId)
                invalidateEffectiveCache()
                Right(())
      }
    }

  def removeGroupRole(groupId: String, roleId: String): IO[Either[SupervisorError, Unit]] =
    IO.blocking {
      withCacheRecovery("removeGroupRole") {
        builtinGroupError(groupId) match
          case Some(err) => Left(err)
          case None      =>
            store.removeGroupRole(groupId, roleId)
            rbacResolver.removeGroupRoleEdge(groupId, roleId)
            invalidateEffectiveCache()
            Right(())
      }
    }

  /** Validate a user->role or user->group edge before it is written. Beyond existence, enforces
    * TENANT ALIGNMENT: allowed only when user and role/group share a tenant. Roles/groups always
    * carry a non-null `tenantId`; a user's `tenant: Option` is `None` for a superuser. Requires
    * `user.tenant == Some(otherTenant)`:
    *   - same tenant -> allowed;
    *   - tenant-A user + tenant-B role/group -> rejected (the escalation this closes);
    *   - superuser + any tenant-scoped role/group -> rejected (a superuser already bypasses the
    *     pool/ACL gates, so it must not accrue a tenant-scoped role; mirrors
    *     `grantPoolPermission`).
    */
  private def membershipCheck[A](
      userId: String,
      otherId: String,
      lookup: String => Option[A],
      tenantOf: A => String,
      otherLabel: String
  ): Option[SupervisorError] =
    store.getUserById(userId) match
      case None       => Some(SupervisorError.NotFound(s"user not found: $userId"))
      case Some(user) =>
        lookup(otherId) match
          case None        => Some(SupervisorError.NotFound(s"$otherLabel not found: $otherId"))
          case Some(other) =>
            val otherTenant = tenantOf(other)
            if user.tenant.contains(otherTenant) then None
            else
              Some(
                SupervisorError.InvalidArgument(
                  s"cross-tenant membership not allowed: user tenant " +
                    s"${user.tenant.getOrElse("(superuser)")} != $otherLabel tenant $otherTenant"
                )
              )

  // ---------- RBAC: pool permissions ----------

  def grantPoolPermission(
      tenantId: String,
      poolId: Option[String],
      userId: Option[String],
      groupId: Option[String]
  ): IO[Either[SupervisorError, PoolPermission]] = IO.blocking {
    withCacheRecovery("grantPoolPermission") {
      // Short-circuit on the first failing predicate. The tenant-scoping check (principal belongs to
      // the target tenant) is last since it needs the principal lookup to have succeeded.
      val problem: Option[SupervisorError] =
        if !tenants.contains(tenantId) then
          Some(SupervisorError.NotFound(s"tenant not found: $tenantId"))
        else if userId.isDefined == groupId.isDefined then
          Some(SupervisorError.InvalidArgument("exactly one of userId / groupId must be set"))
        else
          poolId
            .flatMap(p =>
              if poolRows.contains(p) then None
              else Some(SupervisorError.NotFound(s"pool not found: $p"))
            )
            .orElse(
              userId.flatMap(u =>
                if store.getUserById(u).isDefined then None
                else Some(SupervisorError.NotFound(s"user not found: $u"))
              )
            )
            .orElse(
              groupId.flatMap(g =>
                if store.getGroup(g).isDefined then None
                else Some(SupervisorError.NotFound(s"group not found: $g"))
              )
            )
            .orElse {
              // Principal must belong to the tenant the grant covers. A superuser (tenant=None)
              // cannot receive a tenant-scoped grant; the resolver's bypass already gives them
              // every pool.
              val ok = userId match
                case Some(u) => store.getUserById(u).exists(_.tenant.contains(tenantId))
                case None    => groupId.flatMap(store.getGroup).exists(_.tenantId == tenantId)
              if ok then None
              else
                Some(
                  SupervisorError.InvalidArgument("principal does not belong to the target tenant")
                )
            }
            .orElse(groupId.flatMap(builtinGroupError))

      problem match
        case Some(err) => Left(err)
        case None      =>
          val pp        = PoolPermission(newId("pp"), tenantId, poolId, userId, groupId)
          val persisted = store.insertPoolPermission(pp)
          rbacResolver.putPoolPermission(persisted)
          invalidateEffectiveCache()
          Right(persisted)
    }
  }

  def revokePoolPermission(id: String): IO[Either[SupervisorError, Unit]] = IO.blocking {
    withCacheRecovery("revokePoolPermission") {
      val builtin =
        store.getPoolPermission(id).flatMap(_.groupId).flatMap(builtinGroupError)
      if builtin.isDefined then Left(builtin.get)
      else if store.deletePoolPermission(id) then
        rbacResolver.removePoolPermission(id)
        invalidateEffectiveCache()
        Right(())
      else Left(SupervisorError.NotFound(s"pool permission not found: $id"))
    }
  }

  def listPoolPermissions(
      tenantId: Option[String] = None,
      userId: Option[String] = None,
      groupId: Option[String] = None
  ): List[PoolPermission] = store.listPoolPermissions(tenantId, userId, groupId)

  // ---------- RBAC: handshake authorization ----------

  @volatile private var opaAccess: Option[ai.starlake.quack.ondemand.rbac.OpaPoolAccess] = None

  /** Wired once at boot by Main. Unwired + an opa-mode tenant = every handshake refused as
    * Unavailable (fail closed), never a fallback to grants.
    */
  def wireOpa(access: ai.starlake.quack.ondemand.rbac.OpaPoolAccess): Unit =
    opaAccess = Some(access)

  /** Whether tenant `tenantId`'s data access is decided by its OPA, as the handshake reads it:
    * `OpaPoolAccess.isOpa` once wired, else the tenant's own mode (anything but exactly `qod`).
    * True for a tenant this replica does not hold, so a caller withholding on it fails closed (the
    * catalog comments of issue #494).
    */
  def isOpaTenant(tenantId: String): Boolean = getTenant(tenantId).forall(opaTenant)

  private def opaTenant(t: Tenant): Boolean =
    opaAccess
      .map(_.isOpa(t))
      .getOrElse(t.acl.mode.exists(_ != ai.starlake.quack.model.TenantAcl.Qod))

  /** Handshake gate with the legacy string-left contract; see [[authorizeHandshakeDetailed]].
    * `superuserAdmissible` has no default: the caller states whether its credential may bind a
    * superuser row (false for a credential validated in a tenant realm).
    */
  def authorizeHandshake(
      tenantName: String,
      poolName: String,
      username: String,
      jwtRoles: Set[String] = Set.empty,
      jwtGroups: Set[String] = Set.empty,
      superuserAdmissible: Boolean
  ): Either[String, ai.starlake.quack.ondemand.rbac.AuthorizedHandshake] =
    authorizeHandshakeDetailed(
      ai.starlake.quack.ondemand.rbac.AuthzRequest(
        tenantName,
        poolName,
        username,
        jwtRoles,
        jwtGroups,
        Map.empty,
        superuserAdmissible = superuserAdmissible,
        edge = ""
      )
    ).left.map(_.message)

  /** End-to-end FlightSQL handshake gate, in order:
    *   1. resolve `(tenant, pool) -> PoolKey` + tenant/pool kill switches
    *   2. lookup the user via
    *      [[ai.starlake.quack.ondemand.state.ControlPlaneStore.findUserForLogin ControlPlaneStore.findUserForLogin]];
    *      reject `enabled = false`. This query ALSO enforces tenant scope (returns `tenant IS NULL`
    *      superusers OR `tenant = <tenantId>`), so no app-layer `user.tenant == tenantRow.id`
    *      re-check. If findUserForLogin ever drops the tenant filter, reinstate the scope check
    *      between gates 2 and 3.
    *   3. compute the effective set (groups, roles, permissions, pool grants), carrying the
    *      request's verified token claims
    *   4. pool-access check (skipped for superusers): QoD pool grants, or the tenant's OPA in opa
    *      mode (see [[ai.starlake.quack.ondemand.rbac.OpaPoolAccess]])
    *
    * Returns [[ai.starlake.quack.ondemand.rbac.AuthorizedHandshake]] on success; a left names the
    * failed gate, `Unavailable` when the deciding OPA could not be reached (or is not wired).
    */
  def authorizeHandshakeDetailed(
      req: ai.starlake.quack.ondemand.rbac.AuthzRequest
  ): Either[
    ai.starlake.quack.ondemand.rbac.HandshakeDenial,
    ai.starlake.quack.ondemand.rbac.AuthorizedHandshake
  ] =
    import ai.starlake.quack.ondemand.rbac.HandshakeDenial
    val tenantName          = req.tenant
    val poolName            = req.pool
    val username            = req.username
    val superuserAdmissible = req.superuserAdmissible
    // 1. Pool + kill switches.
    findPoolKeyByTenantAndPoolName(tenantName, poolName)
      .toRight(
        HandshakeDenial.Denied(s"pool '$poolName' not found in tenant '$tenantName'")
      )
      .flatMap { key =>
        getTenant(key.tenant) match
          case Some(t) if t.disabled =>
            Left(HandshakeDenial.Denied(s"tenant '${key.tenant}' is disabled"))
          case None =>
            Left(HandshakeDenial.Denied(s"tenant '${key.tenant}' is not registered"))
          case Some(tenantRow) =>
            get(key) match
              case Some(s) if s.disabled =>
                Left(
                  HandshakeDenial
                    .Denied(s"pool '${key.pool}' in tenant '${key.tenant}' is disabled")
                )
              case Some(_) =>
                val poolId = poolIdByKey.getOrElse(key, "")
                // 2. User lookup, tenant-scoped at the SQL layer (see scaladoc): any returned user
                //    is admissible.
                store.findUserForLogin(tenantRow.id, username) match
                  case None =>
                    Left(
                      HandshakeDenial.Denied(
                        s"user '$username' is not registered in tenant '${key.tenant}'"
                      )
                    )
                  case Some(user) if user.tenant.isEmpty && !user.isSuperuser =>
                    // A tenant-less row is a data-plane superuser only when its kind is admin. Any
                    // other (a superuser demoted to kind user, a platform staff row) would get the
                    // empty EffectiveSet that bypasses ACL, RLS/CLS and the node decision. Same
                    // message as an unknown user so the refusal is not an existence oracle.
                    logger.warn(
                      s"handshake refused: tenant-less row '$username' of kind '${user.kind}' is " +
                        s"not a superuser (tenant '${key.tenant}')"
                    )
                    Left(
                      HandshakeDenial.Denied(
                        s"user '$username' is not registered in tenant '${key.tenant}'"
                      )
                    )
                  case Some(user) if user.tenant.isEmpty && !superuserAdmissible =>
                    // The credential was validated by a TENANT-scoped authority (per-tenant
                    // OIDC, or the tenant arm of the auth chain), which can only speak for
                    // that tenant's principals. Binding it to a tenant-IS-NULL superuser row
                    // would hand out the empty EffectiveSet that bypasses ACL, RLS/CLS and the
                    // protected-write guard -- a tenant admin minting a token
                    // with the seeded superuser's email on an IdP they control must land
                    // here. Same message as an unknown user so the refusal is not an
                    // existence oracle; the real reason goes to the log.
                    logger.warn(
                      s"handshake refused: tenant-realm credential for superuser row '$username' " +
                        s"on tenant '${key.tenant}' (possible impersonation attempt)"
                    )
                    Left(
                      HandshakeDenial.Denied(
                        s"user '$username' is not registered in tenant '${key.tenant}'"
                      )
                    )
                  case Some(user) if !user.enabled =>
                    Left(HandshakeDenial.Denied(s"user '$username' is disabled"))
                  case Some(user) =>
                    // 3. Effective set. Superusers get an empty set; the node allows their
                    //    statements without a decision. `user.tenant.isEmpty` alone stands for a
                    //    superuser here only because the kind arm above refused every tenant-less
                    //    row whose kind is not admin. Claims are copied in after the cache lookup
                    //    (never part of the effective-set cache key).
                    val resolved =
                      if user.tenant.isEmpty then
                        Some(ai.starlake.quack.ondemand.rbac.EffectiveSet(user, Nil, Nil, Nil, Nil))
                      else effectiveSetForUser(user.id, req.jwtRoles, req.jwtGroups)
                    resolved match
                      case None =>
                        // The row went away between identification and resolution. An empty
                        // set in its place would let an opa tenant's OPA decide without the
                        // user's memberships; refuse as for an unknown user instead.
                        logger.warn(
                          s"handshake refused: user '$username' disappeared before its effective " +
                            s"set was resolved (tenant '${key.tenant}')"
                        )
                        Left(
                          HandshakeDenial.Denied(
                            s"user '$username' is not registered in tenant '${key.tenant}'"
                          )
                        )
                      case Some(eff) =>
                        // A PAT's scope narrows a tenant principal before gate 4, so an opa
                        // tenant's connect decision sees only the token's roles. Never applied to
                        // the superuser set (empty, and never narrowed).
                        val effC =
                          if user.tenant.isEmpty then eff.copy(claims = req.jwtClaims)
                          else
                            ai.starlake.quack.ondemand.rbac.Attenuation
                              .attenuatedBy(eff.copy(claims = req.jwtClaims), req.restriction)
                        val authorized = ai.starlake.quack.ondemand.rbac.AuthorizedHandshake(
                          poolKey = key,
                          tenantId = tenantRow.id,
                          poolId = poolId,
                          user = user,
                          effectiveSet = effC
                        )
                        // 4. Pool-access check. A branch pool (Epic 1) is never granted directly:
                        //    it inherits connect permission from ANY pool of its parent tenant-db.
                        //    An opa tenant ignores grants entirely: its OPA decides.
                        def grantedOn(pid: String): Boolean =
                          effC.poolPerms
                            .exists(p => p.tenantId == tenantRow.id && p.poolId.forall(_ == pid))
                        // Unwired: fail closed, anything but exactly `qod` counts as opa. This
                        // fallback only ever sees the TENANT's own explicit mode -- it has no
                        // access to the manager-wide ACL default (QOD_ACL_MODE), so a tenant with
                        // mode=None on a manager whose default is opa reads as qod here while
                        // unwired. Main always calls wireOpa(...) before either edge starts
                        // accepting connections, so in production this branch is unreachable; it
                        // only fires for a bare PoolSupervisor built directly in a test.
                        val isOpaTenant = opaTenant(tenantRow)
                        if user.tenant.isEmpty then Right(authorized)
                        else if isOpaTenant then
                          opaAccess match
                            case None =>
                              Left(
                                HandshakeDenial.Unavailable(
                                  "OPA authorization is not wired on this manager"
                                )
                              )
                            case Some(o) =>
                              o.connect(
                                tenantRow,
                                key,
                                parentPoolNamesOf(key),
                                user,
                                effC,
                                req.edge
                              ).map(_ => authorized)
                        else
                          val poolOk = grantedOn(poolId) ||
                            (ai.starlake.quack.ondemand.branch.BranchNames.isBranchPool(key.pool) &&
                              parentPoolIdsOf(tenantRow.id, key.tenantDb).exists(grantedOn))
                          if poolOk then Right(authorized)
                          else
                            Left(
                              HandshakeDenial.Denied(
                                s"user '$username' has no access to pool " +
                                  s"'${key.tenant}/${key.pool}'"
                              )
                            )
              case None =>
                Left(
                  HandshakeDenial.Denied(s"pool '${key.pool}' not found in tenant '${key.tenant}'")
                )
      }

  // ---------- RBAC: effective-set closure ----------

  /** Closure of `(roles, groups, permissions, pool grants)` for one user. Combines direct edges
    * (from Postgres) with the cached [[rbacResolver]] graph AND any JWT-claimed role / group names,
    * resolved against `qodstate_role.name` / `qodstate_group.name` in the user's tenant and
    * union-merged before closure. `jwtRoles` / `jwtGroups` are name sets; empty means no claims.
    * Names unknown to the manager are silently dropped.
    */
  def effectiveSetForUser(
      userId: String,
      jwtRoles: Set[String] = Set.empty,
      jwtGroups: Set[String] = Set.empty
  ): Option[ai.starlake.quack.ondemand.rbac.EffectiveSet] =
    val key        = EffectiveCacheKey(userId, jwtRoles, jwtGroups)
    val generation = policyVersions.generation
    val cached     = effectiveCache.getIfPresent(key)
    if cached != null && cached.generation == generation then Some(cached.set)
    else
      computeEffectiveSetForUser(userId, jwtRoles, jwtGroups).map { computed =>
        effectiveCache.put(key, CachedEffective(generation, computed))
        computed
      }

  private def computeEffectiveSetForUser(
      userId: String,
      jwtRoles: Set[String],
      jwtGroups: Set[String]
  ): Option[ai.starlake.quack.ondemand.rbac.EffectiveSet] =
    store.getUserById(userId).map { u =>
      // One generation of the cached graph for the whole closure: a restore() or a mutation
      // publishing a new graph meanwhile cannot leave this principal with a role's table grant
      // and without the group-derived role whose row filter, column deny or mask goes with it.
      val graph              = rbacResolver.graph
      val directRoleIdsLocal = store.listDirectRolesForUser(u.id).toSet
      val groupIdsLocal      = store.listGroupsForUser(u.id).toSet
      // JWT-claim resolution. Only tenant-scoped users carry a tenant id; superusers bypass
      // per-statement validation upstream, so the union is a no-op for them.
      val jwtRoleIds  = u.tenant.toSet.flatMap(t => graph.rolesByNamesInTenant(t, jwtRoles))
      val jwtGroupIds =
        u.tenant.toSet.flatMap(t => graph.groupsByNamesInTenant(t, jwtGroups))
      val directRoleIds  = directRoleIdsLocal ++ jwtRoleIds
      val groupIds       = groupIdsLocal ++ jwtGroupIds
      val groupRoles     = groupIds.map(g => g -> graph.rolesForGroup(g)).toMap
      val allRoleIds     = directRoleIds ++ groupRoles.values.flatten
      val effRoles       = allRoleIds.flatMap(graph.role).toList.sortBy(_.name)
      val effGroups      = groupIds.flatMap(graph.group).toList.sortBy(_.name)
      val effPerms       = graph.permissionsForRoles(allRoleIds)
      val directPools    = store.listPoolPermissionsForUser(u.id)
      val viaGroupPools  = groupIds.toList.flatMap(graph.poolPermissionsForGroup)
      val columnPolicies = allRoleIds.toList.flatMap(store.listColumnPolicies)
      val rowPolicies    = allRoleIds.toList.flatMap(store.listRowPolicies)
      ai.starlake.quack.ondemand.rbac.EffectiveSet(
        u,
        effRoles,
        effGroups,
        effPerms,
        directPools ++ viaGroupPools,
        columnPolicies,
        rowPolicies,
        directRoles = directRoleIdsLocal.toList.flatMap(graph.role).sortBy(_.name),
        groupRoles = groupRoles,
        claimGroups = jwtGroupIds -- groupIdsLocal
      )
    }

  /** Bulk version: one Postgres round-trip per dependency instead of N+1. Keyed by user id; users
    * with no edges are present with empty lists. Used by `/user/list`.
    */
  def effectiveSetsForUsers(
      users: List[RbacUser]
  ): Map[String, ai.starlake.quack.ondemand.rbac.EffectiveSet] =
    if users.isEmpty then Map.empty
    else
      val ids       = users.map(_.id)
      val rolesByU  = store.listDirectRolesByUsers(ids)
      val groupsByU = store.listGroupsByUsers(ids)
      val poolsByU  = store.listPoolPermissionsByUsers(ids)
      val graph     = rbacResolver.graph
      users.iterator.map { u =>
        val directRoleIds = rolesByU.getOrElse(u.id, Set.empty)
        val groupIds      = groupsByU.getOrElse(u.id, Set.empty)
        val viaGroups     = groupIds.flatMap(graph.rolesForGroup)
        val allRoleIds    = directRoleIds ++ viaGroups
        val effRoles      = allRoleIds.flatMap(graph.role).toList.sortBy(_.name)
        val effGroups     = groupIds.flatMap(graph.group).toList.sortBy(_.name)
        val effPerms      = graph.permissionsForRoles(allRoleIds)
        val directPools   = poolsByU.getOrElse(u.id, Nil)
        val viaGroupPools = groupIds.toList.flatMap(graph.poolPermissionsForGroup)
        u.id -> ai.starlake.quack.ondemand.rbac.EffectiveSet(
          u,
          effRoles,
          effGroups,
          effPerms,
          directPools ++ viaGroupPools,
          directRoles = directRoleIds.toList.flatMap(graph.role).sortBy(_.name)
        )
      }.toMap

  // ---------- helpers ----------

  private def newId(prefix: String): String = ai.starlake.quack.model.Names.newSurrogateId(prefix)

object PoolSupervisor:

  /** Whether `after` changes what `before`'s nodes run with: its metastore, its object store, its
    * initSql or the trust of that initSql.
    */
  def nodeAffectingChange(before: TenantDb, after: TenantDb): Boolean =
    after.metastore != before.metastore ||
      after.objectStore != before.objectStore ||
      after.initSql != before.initSql ||
      after.initSqlTrusted != before.initSqlTrusted

  /** Why a tenant-db's pools are not started: what disagrees, and the operator's ways out, most
    * likely first (none when the reason carries its own, as an encryption mismatch does).
    */
  final case class BlockReason(
      reason: String,
      fixes: List[String],
      /** [[reason]] without what only a superuser is told. */
      forTenant: Option[String] = None
  ):
    def sentence: String =
      if fixes.isEmpty then reason else s"$reason. Fix: ${fixes.mkString("; or ")}"

  /** The REST code of a database whose data path is local while nodes have local files off. */
  val LocalFilesOffCode: String = "local_files_off"

  /** The REST code of a database whose Azure data path no node could sign: the credential chain is
    * on, `QOD_AZURE_ACCOUNT_NAME` is not set and the path names no storage account.
    */
  val AzureAccountRequiredCode: String = "azure_account_required"

  /** A node of a database [[AzureAccountRequiredCode]] describes would have to start: no node was
    * started. `reason` is the block's sentence.
    */
  final class AzureAccountRequired(reason: String) extends RuntimeException(reason)

  val PoolSuspendedCode: String = "pool_suspended"

  def poolSuspendedMessage(key: PoolKey): String =
    s"pool $key is suspended; resume it before scaling"

  /** A scale of a pool whose stored row is suspended, a peer's suspend included that this replica's
    * cache has not seen yet: nothing was started or persisted. REST answers it `409
    * pool_suspended`, as for a cache that shows the suspend.
    */
  final class PoolSuspended(reason: String) extends RuntimeException(reason)

  val TenantDisabledCode: String = "tenant_disabled"

  def tenantDisabledMessage(tenant: String): String =
    s"tenant '$tenant' is disabled: its pools run no node until a superuser enables it"

  /** A node start of a disabled tenant's pool ([[PoolSupervisor.tenantDisabled]]); REST answers a
    * pool create or scale-up so refused `409 tenant_disabled`.
    */
  final class TenantDisabledOff(reason: String) extends RuntimeException(reason)

  /** A node of a database whose data path is local would have to start with local files off
    * (`quack-on-demand.nodeFiles.allowLocal`), and could only fail: no node was started. `reason`
    * is [[localFilesBlockReason]]'s sentence.
    */
  final class LocalFilesOff(reason: String) extends RuntimeException(reason)

  /** Why a database on a local data path is blocked while nodes have local files off, with the two
    * ways out. `path` empty: a row that names none and has no default to derive one from.
    */
  def localFilesBlockReason(path: String): BlockReason =
    val where =
      if path.isEmpty then "it has no data path, which leaves it on the local file system"
      else s"its data path $path is on the local file system"
    BlockReason(
      s"$where, and ${ai.starlake.quack.NodeFilesConfig.AllowLocalEnv}=false turns local files off " +
        "on every node",
      List(
        "move its data to object storage and point the database there",
        s"unset ${ai.starlake.quack.NodeFilesConfig.AllowLocalEnv} and restart the manager"
      )
    )

  /** Why a database whose catalog alias starts with QoD's reserved prefix is blocked, with the way
    * out. Grants name the catalog, so they follow the new alias only when given again.
    */
  def reservedAliasBlockReason(alias: String): BlockReason =
    BlockReason(
      s"its catalog alias $alias (catalogAlias, else dbName) starts with " +
        s"${DuckDbCatalogs.ReservedPrefix}, which names QoD's own catalogs: no node attaches it",
      List(
        s"set the database's catalogAlias to a name that does not start with " +
          s"${DuckDbCatalogs.ReservedPrefix}, then grant its tables under that name"
      )
    )

  /** Why an enabled federated source whose alias starts with QoD's reserved prefix is a boot
    * problem, with the way out: no new alias can take the prefix, a stored one keeps it until the
    * source is created again under another, and grants name the alias.
    */
  def reservedSourceReason(alias: String): BlockReason =
    BlockReason(
      s"its federated source $alias starts with ${DuckDbCatalogs.ReservedPrefix}, which names " +
        "QoD's own catalogs: every node skips its ATTACH, so its nodes start without that alias",
      List(
        s"delete the source and create it again under an alias that does not start with " +
          s"${DuckDbCatalogs.ReservedPrefix}, then grant its tables under that name"
      )
    )

  /** Something boot found wrong that leaves the manager up but a database degraded, as the boot
    * banner reports it: `Blocked` (its pools are never started), `Federation` (its nodes start
    * without its federation aliases, or without one of them) or `InitFailed`.
    */
  final case class StartupProblem(
      tenant: String,
      database: String,
      kind: StartupProblem.Kind,
      reason: String,
      fixes: List[String],
      pools: List[String]
  )
  object StartupProblem:
    enum Kind:
      case Blocked, Federation, InitFailed

  /** The pools of one reconcile pass, by what the pass does with them
    * ([[PoolSupervisor.reconcilePartition]]).
    */
  private[ondemand] final case class ReconcilePartition(
      blocked: List[(PoolKey, PoolState)],
      waiting: List[(PoolKey, PoolState)],
      runnable: List[(PoolKey, PoolState)]
  )

  /** What the DuckLake initializer is handed for one tenant-db: its effective metastore (which
    * holds the catalog password, so `toString` names no value), its encryption flag and whether its
    * catalog is on the default server.
    */
  private[ondemand] final case class InitInput(
      metastore: Map[String, String],
      encrypted: Boolean,
      onDefaultServer: Boolean
  ):
    override def toString: String =
      s"InitInput(keys=${metastore.keys.toList.sorted.mkString(",")}, encrypted=$encrypted, " +
        s"onDefaultServer=$onDefaultServer)"

  /** A SHA-256 digest of `input`, every entry length-prefixed so that no two inputs encode alike:
    * what [[PoolSupervisor]] remembers of a successful init, rather than the secrets themselves.
    */
  private[ondemand] def initDigest(input: InitInput): String =
    def field(s: String): String = s"${s.length}:$s"
    val text                     = input.metastore.toList.sorted
      .map { case (k, v) => field(k) + field(v) }
      .mkString("m", "", s"e${input.encrypted}d${input.onDefaultServer}")
    java.security.MessageDigest
      .getInstance("SHA-256")
      .digest(text.getBytes(java.nio.charset.StandardCharsets.UTF_8))
      .map(b => f"${b & 0xff}%02x")
      .mkString

  /** A tenant-db's last failed DuckLake init (not a lock timeout, not a refusal): its message, when
    * the next attempt is due, the delay that led there and how many attempts in a row failed with
    * this same message (0 for a new one).
    */
  final case class InitFailure(message: String, nextAttemptMs: Long, delayMs: Long, repeats: Int)
  object InitFailure:
    val FirstDelayMs: Long = 60_000L
    val MaxDelayMs: Long   = 15 * 60_000L

    /** The failure after `previous` failed again with `message` at `nowMs`: the delay doubles up to
      * [[MaxDelayMs]] while the message repeats, and starts over at [[FirstDelayMs]] when it
      * changes.
      */
    def next(previous: Option[InitFailure], message: String, nowMs: Long): InitFailure =
      previous.filter(_.message == message) match
        case Some(p) =>
          val delay = math.min(p.delayMs * 2, MaxDelayMs)
          InitFailure(message, nowMs + delay, delay, p.repeats + 1)
        case None => InitFailure(message, nowMs + FirstDelayMs, FirstDelayMs, 0)

  /** A new pool's name the naming rule refuses (`Names.poolNameRefusal`). */
  final class InvalidPoolName(message: String) extends IllegalArgumentException(message)

  /** A new pool whose name reads the same as another pool's of its database once `_` becomes `-`.
    */
  /** A new pool whose name another database of its tenant already gives a pool: pool names are
    * unique per tenant (`qodstate_pool` UNIQUE (tenant_id, name)), since the edge resolves (tenant,
    * pool) at handshake. Answered 409 `pool_name_taken`, nothing written.
    */
  final class PoolNameTaken(val key: PoolKey)
      extends IllegalStateException(
        s"pool '${key.pool}' already exists under tenant '${key.tenant}' in another database; " +
          "pool names are unique per tenant: choose another name"
      )

  final class PoolReadsAlike(val key: PoolKey, val other: String)
      extends IllegalStateException(
        s"pool '${key.pool}' reads the same as pool '$other' of database '${key.tenantDb}' once " +
          "'_' becomes '-', so the two would share a node id and Secrets: choose another name"
      )

  private def lastSegment(path: String): String =
    val trimmed = path.stripSuffix("/")
    trimmed.substring(trimmed.lastIndexOf('/') + 1)

  /** A shell word: single-quoted unless made only of characters a shell leaves alone. */
  private[ondemand] def shellWord(s: String): String =
    if s.nonEmpty && s.forall(c => c.isLetterOrDigit || "_-./:=@%+,".contains(c)) then s
    else "'" + s.replace("'", "'\\''") + "'"

  /** The operator-facing reason and fix for a DuckLake catalog whose recorded data_path differs
    * from the one the control plane resolves for `td` (see `effectiveMetastoreFor`). The fix
    * depends on where that path came from:
    *   - derived from the manager default (`quack-on-demand.defaultMetastore.dataPath`, env
    *     `QOD_DUCKLAKE_DATA_PATH`; the row names none): restarting with the default that derives
    *     the recorded path, when one does (the recorded last segment is the database name), or
    *     pinning the row to the recorded path;
    *   - the row's metastore `dataPath`: pointing it at the recorded path;
    *   - the row's create-time `dataPath`, which no update changes: separate control planes.
    * Two installations sharing one control plane with different data roots (a dev checkout and the
    * qod launcher) is the usual cause, so every variant names it.
    */
  def dataPathBlockReason(
      td: TenantDb,
      tenant: String,
      rootDataPath: String,
      effective: String,
      recorded: String
  ): BlockReason =
    val shared =
      "if two installations share this control plane (a dev checkout and the qod launcher), give " +
        "each its own with QOD_PG_DBNAME"
    val plainMetastore                 = td.metastore.filterNot((k, _) => TenantDb.isSecretKey(k))
    def pin(keys: Map[String, String]) =
      val args = (keys + ("dataPath" -> recorded)).toList.sortBy(_._1).map { (k, v) =>
        s"--metastore ${shellWord(s"$k=$v")}"
      }
      s"qod database update --tenant ${shellWord(tenant)} --name ${shellWord(td.name)} " +
        args.mkString(" ")
    val in =
      TenantDb.metadataSchema(td.metastore).fold("")(s => s" in Postgres schema '$s'")
    val derived =
      td.dataPath.isEmpty && !td.metastore.contains("dataPath") && rootDataPath.nonEmpty
    if derived then
      val reason =
        s"its dataPath $effective, derived from the manager's default data path " +
          s"(QOD_DUCKLAKE_DATA_PATH = $rootDataPath), is not the path its DuckLake catalog$in " +
          s"recorded, $recorded"
      val viaEnv =
        if lastSegment(recorded) == td.name then
          val root = replaceLastSegment(recorded.stripSuffix("/"), lastSegment(rootDataPath))
          Some(s"restart the manager with QOD_DUCKLAKE_DATA_PATH=${shellWord(root)}")
        else None
      val viaRow = s"pin this database to its catalog's path: ${pin(plainMetastore)}"
      BlockReason(reason, viaEnv.toList :+ viaRow :+ shared)
    else if td.dataPath.isEmpty then
      BlockReason(
        s"its metastore dataPath $effective is not the path its DuckLake catalog$in recorded, " +
          recorded,
        List(s"if the data moved, point the database at it: ${pin(plainMetastore)}", shared)
      )
    else
      BlockReason(
        s"its dataPath $effective, set when it was created, is not the path its DuckLake " +
          s"catalog$in recorded, $recorded",
        List(shared)
      )

  /** Default [[PoolSupervisor]] `nodeStartupGrace`: the same 120 s the K8s and fleet backends give
    * a node to become ready (`QOD_K8S_STARTUP_TIMEOUT_SEC`, `QOD_FLEET_STARTUP_TIMEOUT_SEC`).
    */
  val NodeStartupGrace: scala.concurrent.duration.FiniteDuration =
    scala.concurrent.duration.DurationInt(120).seconds

  /** What a pool mutation does when another holder has the pool's lock (a teardown draining it):
    * `Wait` queues for it, as every user-initiated mutation does; `Skip` is a leader duty's
    * (reconcile, autoscale, hibernation), named by `duty`, which leaves the pool to its next tick.
    */
  enum OnBusy:
    case Wait
    case Skip(duty: String)

  /** A leader duty skipped a pool whose lock another holder has ([[OnBusy.Skip]]): nothing ran, the
    * caller tries again on its next tick.
    */
  final class PoolBusy(val key: PoolKey, val duty: String)
      extends RuntimeException(s"$duty: pool $key is busy (its lock is held); retried next tick")

  /** Default [[PoolSupervisor]] `drainTimeout`: `QOD_POOL_DRAIN_TIMEOUT_SEC`'s own default, below
    * the CLI's 30 s REST timeout so a `qod pool stop` facing an idle transaction still gets its
    * answer.
    */
  val DefaultDrainTimeout: scala.concurrent.duration.FiniteDuration =
    scala.concurrent.duration.DurationInt(20).seconds

  /** Consecutive skips of a busy pool after which a leader duty queues for its lock instead. */
  val MaxLeaderSkips: Int = 3

  /** At most this many nodes of one pool start, or stop, at a time, and at most this many pools are
    * repaired, scaled or suspended at a time by the reconcile loop and the autoscale and
    * hibernation sweeps.
    */
  val MaxInParallel: Int = 8

  /** The leader duty name reconcile takes pool locks under ([[OnBusy.Skip]]). */
  private val ReconcileDuty: String = "reconcile"

  /** Runs `f` over `items`, at most `n` at a time. The first to fail cancels the others, waits
    * until each of them has ended, then is raised; a cancellation of the caller cancels them all
    * and waits for them likewise. Each cancellation is sent at once and awaited, so a step that
    * cannot be cancelled (a node start in an uncancelable region) ends before this does. A step
    * that cancels itself cancels the caller, as it would have had it run on the caller's fiber.
    * Library's `parTraverseN` is not used: it can answer before a step that cannot be cancelled has
    * ended, and a node that step starts would then be left out of what the caller records.
    */
  private[quack] def boundedParallel[A](n: Int)(items: List[A])(f: A => IO[Unit]): IO[Unit] =
    (cats.effect.std.Semaphore[IO](n.toLong), cats.effect.Deferred[IO, Throwable]).flatMapN {
      (slots, firstFailure) =>
        IO.uncancelable { poll =>
          items
            .traverse(a =>
              // The cede lets a step that cancelled itself in an uncancelable region end
              // cancelled: its fiber could otherwise end before it looks at its own state.
              (slots.permit.surround(f(a)) *> IO.cede).onError { case t =>
                firstFailure.complete(t).void
              }.start
            )
            .flatMap { fibers =>
              val stopAll: IO[Unit] =
                fibers.traverse(_.cancel.start).flatMap(_.traverse_(_.join))
              poll(IO.race(firstFailure.get, fibers.traverse(_.join)))
                .onCancel(stopAll)
                .flatMap {
                  case Left(t)         => stopAll *> IO.raiseError(t)
                  case Right(outcomes) =>
                    firstFailure.tryGet.flatMap {
                      case Some(t) => IO.raiseError(t)
                      case None    => IO.pure(outcomes.exists(_.isCanceled))
                    }
                }
            }
          // Outside the region: a cancellation asked for inside it could end with the caller's
          // fiber, never seen, when nothing follows this.
        }.flatMap(cancelled => if cancelled then IO.canceled else IO.unit)
    }

  /** A function that applies its argument to `ref` and hands what `ref` then holds to `list`, one
    * call at a time. Nodes that come up together are listed in turn: the list of the one that came
    * up later is never put before the older list of the other, which would then hide it.
    */
  private def listedInTurn[A](ref: Ref[IO, A], list: A => IO[Unit]): IO[(A => A) => IO[Unit]] =
    cats.effect.std
      .Mutex[IO]
      .map(lock => f => lock.lock.surround(ref.updateAndGet(f).flatMap(list)))

  /** Effective sets kept at most, one per (user, JWT roles, JWT groups). */
  val EffectiveCacheMaxEntries: Long = 10_000L

  /** The `cache` tag of the effective-set cache's meters. */
  val EffectiveCacheMetricName: String = "qod_effective_sets"

  /** The permits of the versions lock: one per local mutation, every one for a restore. */
  val VersionsLockPermits: Int = 1 << 20

  /** How long a restore waits for running local mutations before it skips (amendment A7). */
  val RestoreLockWaitMs: Long = 5_000L

  /** The mutators whose failure's message can quote a secret they wrote (pgjdbc's "Failing row
    * contains (...)"): their recovery WARN names the failure by class and SQLState only.
    */
  val SecretBearingOps: Set[String] = Set("putUserS3Credential", "removeUserS3Credential")

  /** Two fragments of the manager's own SQL as one `extraSetupSql` (a merge node's federation blob
    * and its branch attach), `first` FIRST, closed by a `;` on a line of its own between two
    * non-empty fragments ([[InitSql.join]]: a blob ending in a `sql` source's text with no final
    * `;` would otherwise swallow the attach's first statement). Fragments are trimmed and empty
    * ones dropped. Never for a tenant's initSql, which travels on its own
    * ([[ai.starlake.quack.model.NodeSpec.tenantPoolInitSql]]) so qod-node can tell it apart.
    */
  def joinInitAndBlob(first: String, second: String): String =
    InitSql.join(List(first, second).map(f => Option(f).getOrElse("").trim))

  /** The most characters a composed node id holds: on Kubernetes it is a Service name (an RFC 1035
    * label) and the value of the `quack-node-id` label, 63 characters each.
    */
  private val NodeIdMaxChars: Int = 63

  /** A pool's names as they read in a node id and a per-pool Secret's name, `--` between them. */
  def poolReading(key: PoolKey): String =
    List(key.tenant, key.tenantDb, key.pool).map(Names.reading).mkString("--")

  /** Hex characters of the hash in a node id that had to be cut: 64 bits, so a million such ids in
    * one control plane collide with a probability of about 3 in 100 million.
    */
  private val NodeIdHashChars: Int = 16

  /** Compose a node id safe as a Kubernetes pod + service name:
    * `quack--<tenant>--<db>--<pool>--<i>`, each name lowercase with `_` as `-`. The Postgres names
    * are unchanged; this only sanitizes the node-id surface.
    *
    * `--` between fields makes two pools read alike only if a name holds it or an end of a name
    * touches it, which `Names`' rule refuses for a new name, so a plain id can be split back into
    * its key. `pool/create` refuses the one case left, two pools of a database with one reading
    * (`eu-west`, `eu_west`). Past [[NodeIdMaxChars]], or with a name the rule refuses
    * ([[Names.newCreateCouldMake]]: made before it, brought by a manifest, or by the manager,
    * `__br_<id8>`), an id keeps its start and ends `-<hash>-<index>`. A plain id has `--` before
    * its index and a hashed one a hex digit, so the two never meet. The index stays last, since
    * [[MissingSlots]] and `placementForNodeId` read it.
    *
    * With a `nodeOwner` (a runtime several managers share) a plain id names the node protocol
    * before the index, `--p<protocol>--<i>`, and a hashed one hashes it, so two releases never
    * compose one id for a slot.
    *
    * The hash covers the names as given, joined by a NUL, which no name can hold: a pool made
    * before the rule can hold anything else, but Postgres stores no NUL. So a hashed id's start
    * need only be readable, and it reads anything outside `[a-z0-9-]` as `-`, which a Service name
    * and `NodeCalls.NodeIdText` both take. Pure, on every runtime: each replica composes the same
    * id. Only a fresh slot is composed: a node with a row keeps the id in it, so one an earlier
    * release started keeps its form, `-` between fields and possibly past the limit.
    */
  def nodeId(
      key: ai.starlake.quack.model.PoolKey,
      index: Int,
      nodeOwner: Option[Int] = None
  ): String =
    val protocol = nodeOwner.map(p => s"p$p")
    val stem     = s"quack--${poolReading(key)}"
    val whole    = (stem :: protocol.toList ::: List(index.toString)).mkString("--")
    val plain    = whole.length <= NodeIdMaxChars &&
      Names.newCreateCouldMake(key.tenant, key.tenantDb, key.pool)
    if plain then whole
    else
      val names =
        (List(key.tenant, key.tenantDb, key.pool, index.toString) ++ protocol).mkString("\u0000")
      val digest = java.security.MessageDigest
        .getInstance("SHA-256")
        .digest(names.getBytes(java.nio.charset.StandardCharsets.UTF_8))
      val tail = s"-${java.util.HexFormat.of().formatHex(digest).take(NodeIdHashChars)}-$index"
      stem.replaceAll("[^a-z0-9-]", "-").take(NodeIdMaxChars - tail.length) + tail

  /** Replace the last segment of a dataPath with `newSegment`, to derive a per-tenant-db dataPath
    * alongside the root. URI-style paths (`<scheme>://...`) are string-handled so `Paths.get`
    * doesn't collapse the scheme's `//` to `/` (which DuckLake's `data_path` check then rejects on
    * re-ATTACH); filesystem paths fall through to NIO.
    *
    * Examples: ./ducklake/tpch + acme_tpch -> ./ducklake/acme_tpch; s3://qod-ducklake/tpch +
    * acme_tpch -> s3://qod-ducklake/acme_tpch.
    */
  /** [[replaceLastSegment]] for a new database's own folder; None when `root` has no parent to
    * share: a bucket's root, where the name would become a bucket.
    */
  private[ondemand] def siblingDataPath(root: String, name: String): Option[String] =
    val schemeRe = """^[a-zA-Z][a-zA-Z0-9+\-.]*://(.*)$""".r
    root match
      case schemeRe(rest) if !rest.stripSuffix("/").contains('/') => None
      case _ => Some(replaceLastSegment(root, name))

  private[ondemand] def replaceLastSegment(path: String, newSegment: String): String =
    // Strict URI scheme: a leading letter then letters/digits/+/-/. then `://`.
    val schemeRe = """^([a-zA-Z][a-zA-Z0-9+\-.]*://)(.*)$""".r
    path match
      case schemeRe(prefix, rest) =>
        val trimmed = rest.stripSuffix("/")
        val i       = trimmed.lastIndexOf('/')
        if i < 0 then prefix + newSegment
        else prefix + trimmed.substring(0, i) + "/" + newSegment
      case _ =>
        val p      = java.nio.file.Paths.get(path)
        val parent = p.getParent
        if parent == null then newSegment else parent.resolve(newSegment).toString
