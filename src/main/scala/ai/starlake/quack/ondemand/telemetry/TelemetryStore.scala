package ai.starlake.quack.ondemand.telemetry

import ai.starlake.quack.model.PoolKey

import java.util.Locale
import java.time.Instant

/** One audit event. Construction rejects detail keys that look like secrets so passwords, tokens,
  * and secret values can never be persisted by accident (audit-log spec section 5).
  */
final case class AuditEvent(
    ts: Instant,
    family: String,     // "control-plane" | "auth" | "data-denial" | "data-write"
    actor: String,      // username; "anonymous" when the caller is unresolved
    actorRealm: String, // "system" | "tenant"
    tenant: Option[String],
    action: String, // dotted verb, e.g. "role.create", "auth.login.failure", "sql.denied"
    target: Option[String],
    outcome: String, // "ok" | "denied" | "error"
    origin: String,  // "rest" | "flightsql"
    detail: Map[String, String],
    /** The `qodstate_pat` id of the token that acted, when the caller authenticated with a personal
      * access token. `None` for session-authenticated callers, which is the overwhelming majority
      * of rows and the default for every existing call site.
      */
    patId: Option[String] = None
):
  require(
    !detail.keys.exists(AuditEvent.forbiddenKey),
    s"audit detail contains a forbidden key: ${detail.keys.filter(AuditEvent.forbiddenKey).mkString(", ")}"
  )

object AuditEvent:
  private val Forbidden                  = List("password", "secret", "token", "jwt", "credential")
  def forbiddenKey(key: String): Boolean =
    val k = key.toLowerCase(Locale.ROOT)
    Forbidden.exists(k.contains)

/** Filterable audit read. `tenants = None` means no tenant restriction (superuser);
  * `includeNullTenant = false` hides tenant-less rows from tenant admins.
  */
final case class AuditQuery(
    family: Option[String] = None,
    tenants: Option[Set[String]] = None,
    includeNullTenant: Boolean = true,
    actor: Option[String] = None,
    action: Option[String] = None,
    q: Option[String] = None,
    from: Option[Instant] = None,
    to: Option[Instant] = None,
    limit: Int = 50,
    beforeId: Option[Long] = None,
    /** Ascending keyset cursor: rows with a greater id, oldest first. Exclusive with `beforeId`. */
    afterId: Option[Long] = None
)

final case class AuditRow(id: Long, event: AuditEvent)

// ---------------------------------------------------------------------------
// Statement history models
// ---------------------------------------------------------------------------

/** One task of a distributed run, as statement history keeps it: the node, the mode (`stage`, a
  * producer task of a stage, or `final`, the final stage the caller reads), the duration and how it
  * ended (`ok`, `failed`, `refused`, `cancelled`). Never the task's SQL or error.
  */
final case class StatementTask(node: String, mode: String, durationMs: Long, status: String)

object StatementTask:
  // The modes of a distributed run's tasks.
  val Stage = "stage"
  val Final = "final"

  // How a task ended.
  val Ok        = "ok"
  val Failed    = "failed"
  val Refused   = "refused"
  val Cancelled = "cancelled"

  given io.circe.Encoder[StatementTask] = io.circe.generic.semiauto.deriveEncoder
  given io.circe.Decoder[StatementTask] = io.circe.generic.semiauto.deriveDecoder

  /** The JSON `qodstate_stmt_history.tasks` holds; None for no task. */
  def toJson(tasks: List[StatementTask]): Option[String] =
    Option.when(tasks.nonEmpty)(io.circe.syntax.EncoderOps(tasks).asJson.noSpaces)

  /** The tasks a row holds; none for NULL or a value that does not read. */
  def fromJson(text: Option[String]): List[StatementTask] =
    text.flatMap(t => io.circe.parser.decode[List[StatementTask]](t).toOption).getOrElse(Nil)

/** One executed-statement event captured by the FlightSQL router after execution. The caller is
  * expected to cap `sql` and `error` at 500 characters before constructing.
  */
final case class StatementEvent(
    ts: Instant,
    username: String,
    tenant: String,
    pool: String,
    nodeId: String,
    sql: String, // caller caps at 500 chars before offer
    durationMs: Long,
    prepareMs: Option[Long],
    status: String,        // same enum as the ring: "ok" | "denied" | "error" | ...
    error: Option[String], // caller caps at 500 chars before offer
    /** The `qodstate_pat` id of the token that ran the statement, when the caller authenticated
      * with a personal access token. `None` for session-authenticated callers.
      */
    patId: Option[String] = None,
    /** The pool's tenant-db (`PoolKey.tenantDb`), so that two databases' pools of one name stay
      * apart; None on rows before 0065 and for events no pool records.
      */
    tenantDb: Option[String] = None,
    /** The statement's shape ([[ai.starlake.quack.split.ShapeFingerprint]]): None for a statement
      * the admin dialect claims, a text past the fingerprint's bound, and rows before 0065.
      */
    shape: Option[String] = None,
    /** How it ran: `one_node`, `engine` (a distributed run that answered, or was killed) or
      * `engine_rerun` (a distributed run that ended before its first byte, the statement then run
      * on one node).
      */
    runMode: String = "one_node",
    /** The stage count of a distributed run (the column predates the engine); None for a run on one
      * node.
      */
    fragments: Option[Int] = None,
    /** The bytes the split decision measured it reads after pruning, when it measured them. */
    bytesRead: Option[Long] = None,
    /** The split decision's reason (`would_split` for a statement the decision split that ran on
      * one node all the same), or why a run ended without its answer, on a statement of a pool
      * whose `split` is on.
      */
    splitReason: Option[String] = None,
    /** True when the split decision found an aggregate, an ORDER BY or a window: the only runs
      * whose latency teaches a rate ([[ai.starlake.quack.split.ShapeStats]]).
      */
    pipelineBreaker: Boolean = false,
    /** A distributed run's tasks; empty for a statement that ran on one node. */
    tasks: List[StatementTask] = Nil,
    /** A distributed run's compute time, its tasks' durations summed (a rerun's included), which
      * metering counts in place of `durationMs`; None for a statement that ran on one node.
      */
    computeMs: Option[Long] = None,
    /** A distributed run's profile for the console's diagram, as JSON
      * ([[ai.starlake.quack.split.engine.RunProfile]]); None for a statement that ran on one node,
      * a run that started no task and a policy holder's run. Written with the row; read back only
      * by [[TelemetryStore.statementById]], never by [[TelemetryStore.searchStatements]].
      */
    runProfile: Option[String] = None
)

/** One measured one-node run of a pipeline breaker, as the shape statistics learn from it at boot.
  */
final case class MeasuredRun(
    tenant: String,
    tenantDb: String,
    pool: String,
    shape: String,
    durationMs: Long,
    bytesRead: Long
):
  def poolKey: PoolKey = PoolKey(tenant, tenantDb, pool)

/** Keyset-pageable filter for [[TelemetryStore.searchStatements]].
  *
  * `tenants = None` means no tenant restriction (superuser context). `tenants = Some(emptySet)`
  * means no rows (used by tenant-scoped callers with no tenant). `limit` is clamped to [1, 500] by
  * the store.
  */
final case class StatementQuery(
    tenants: Option[Set[String]] = None,
    pool: Option[String] = None,
    user: Option[String] = None,
    status: Option[String] = None,
    q: Option[String] = None, // substring match on sql
    from: Option[Instant] = None,
    to: Option[Instant] = None,
    limit: Int = 50,
    beforeId: Option[Long] = None,
    /** Ascending keyset cursor: rows with a greater id, oldest first. Exclusive with `beforeId`. */
    afterId: Option[Long] = None
)

/** One row returned by [[TelemetryStore.searchStatements]]. */
final case class StatementRow(id: Long, event: StatementEvent)

// ---------------------------------------------------------------------------
// Rollup models
// ---------------------------------------------------------------------------

/** One aggregated bucket produced by [[TelemetryStore.recomputeRollups]].
  *
  * Hourly buckets set `username = ""` and provide percentile columns. Daily buckets carry a
  * per-user `username` and leave percentile columns as `None`.
  */
final case class RollupBucket(
    bucketStart: Instant,
    granularity: String, // "hour" | "day"
    tenant: String,
    pool: String,
    username: String, // "" on hourly rows
    stmtCount: Long,
    errorCount: Long, // statuses not in (ok, denied)
    deniedCount: Long,
    engineMsSum: Long,
    p50Ms: Option[Double], // hourly only
    p95Ms: Option[Double],
    p99Ms: Option[Double],
    /** The bucket's compute time (plan E): a distributed run's tasks, a one-node statement's
      * duration; `engineMsSum` stays the wall time. Read for the admin usage only.
      */
    computeMsSum: Long = 0L
)

/** Filter for [[TelemetryStore.queryRollups]].
  *
  * `tenants = None` means no tenant restriction (superuser context). `from`/`to` bound
  * `bucketStart` (inclusive lower, exclusive upper).
  */
final case class RollupQuery(
    granularity: String, // "hour" | "day"
    tenants: Option[Set[String]] = None,
    pool: Option[String] = None,
    from: Option[Instant] = None,
    to: Option[Instant] = None
)

// ---------------------------------------------------------------------------
// Usage models
// ---------------------------------------------------------------------------

/** Filter for [[TelemetryStore.queryUsage]]. Aggregates DAILY rollup buckets in the half-open
  * period `[from, to)` grouped by `groupBy`:
  *   - "tenant": one group per tenant
  *   - "pool": one group per (tenant, pool)
  *   - "user": one group per (tenant, username)
  *
  * `tenants = None` means no tenant restriction (superuser context); `Some(emptySet)` means no
  * rows. `groupBy` must be validated by the caller; stores reject unknown values.
  */
final case class UsageQuery(
    groupBy: String, // "tenant" | "pool" | "user"
    tenants: Option[Set[String]] = None,
    pool: Option[String] = None,
    from: Instant,
    to: Instant
)

/** Per-day sub-total inside a usage group (feeds the stacked bar chart). */
final case class UsageDay(
    day: Instant,
    statements: Long,
    errors: Long,
    engineMs: Long,
    computeMs: Long = 0L
)

/** One usage group: totals over the period plus per-day sub-totals (ascending by day). `pool` is
  * Some only for groupBy=pool, `username` Some only for groupBy=user.
  */
final case class UsageGroup(
    tenant: String,
    pool: Option[String],
    username: Option[String],
    statements: Long,
    errors: Long,
    denied: Long,
    engineMs: Long,
    days: List[UsageDay],
    /** Compute time (plan E): a distributed run's tasks, a one-node statement's duration;
      * `engineMs` stays the wall time. Read for the admin usage only.
      */
    computeMs: Long = 0L
)

/** Result of [[TelemetryStore.queryUsage]]. `groups` are sorted by engineMs descending. `dataStart`
  * is the oldest daily bucket visible to the caller's tenant scope regardless of the requested
  * period or pool filter; the UI uses it to mark the retention-truncated edge.
  */
final case class UsageResult(groups: List[UsageGroup], dataStart: Option[Instant])

// ---------------------------------------------------------------------------
// Trait and Noop store
// ---------------------------------------------------------------------------

/** Storage for telemetry-class data (audit events now; statement history and rollups are added by
  * the history-and-trends plan). Telemetry is append-heavy and time-partitioned and may move to a
  * different database class later, so: no foreign keys into qodstate_* control-plane tables,
  * identities stored as denormalized text, and no implementation detail (SQL, cursors) leaks
  * through this trait.
  */
trait TelemetryStore:
  /** False only for NoopTelemetryStore; drives UI page visibility and fiber wiring. */
  def enabled: Boolean
  def appendAudit(events: List[AuditEvent]): Unit

  /** Newest-first, at most `q.limit` rows, rows with id >= beforeId excluded. */
  def listAudit(q: AuditQuery): List[AuditRow]

  /** Delete events with ts < olderThan; returns rows deleted. */
  def purgeAudit(olderThan: Instant): Int
  def close(): Unit = ()

  // --- Statement history -------------------------------------------------- //

  /** Append a batch of statement events. Implementations should be fire-and-forget safe; callers do
    * not check the return value.
    */
  def appendStatements(events: List[StatementEvent]): Unit

  /** Return statement rows matching `q`, newest-first (descending id), limit clamped to [1,500].
    */
  def searchStatements(q: StatementQuery): List[StatementRow]

  /** Delete statement rows with ts < olderThan; returns the number of rows deleted. */
  def purgeStatements(olderThan: Instant): Int

  /** One statement row by id, with its run profile; None when no row has that id. */
  def statementById(id: Long): Option[StatementRow] = None

  /** The latest measured one-node runs, for the shape statistics' boot load: per tenant, tenant-db,
    * pool and shape at most `perShape`, at most `limit` in all, the newest kept, answered oldest
    * first. A run is measured when the split decision measured its bytes (`bytesRead` > 0) and it
    * ended `ok`, and it is a pipeline breaker (`pipelineBreaker`: only those teach a rate); a row
    * with no tenant-db is never one. Nothing for a store that keeps no history.
    */
  def recentMeasuredRuns(perShape: Int, limit: Int): List[MeasuredRun] = Nil

  // --- Rollups ------------------------------------------------------------ //

  /** Return the timestamp of the last completed rollup pass, or None if rollups have never run. */
  def rollupWatermark(): Option[Instant]

  /** Recompute hourly and daily rollup buckets for the time range (fromExclusive, toInclusive].
    * Replaces any existing buckets whose bucketStart falls within that window.
    */
  def recomputeRollups(fromExclusive: Option[Instant], toInclusive: Instant): Unit

  /** Advance the rollup watermark to `to` (persisted so the next incremental pass knows where to
    * start).
    */
  def advanceRollupWatermark(to: Instant): Unit

  /** Return rollup buckets matching `q`, ascending by bucketStart. */
  def queryRollups(q: RollupQuery): List[RollupBucket]

  /** Delete rollup buckets with bucketStart < olderThan for the given granularity; returns the
    * number of rows deleted.
    */
  def purgeRollups(granularity: String, olderThan: Instant): Int

  // --- Usage ---------------------------------------------------------------- //

  /** Aggregate daily rollup buckets in `[q.from, q.to)` into per-group totals with per-day
    * sub-totals. Groups are sorted by engineMs descending. See [[UsageQuery]] for scoping.
    */
  def queryUsage(q: UsageQuery): UsageResult

/** telemetry.store = none: records nothing anywhere, reads return empty. */
object NoopTelemetryStore extends TelemetryStore:
  val enabled                                                                               = false
  def appendAudit(events: List[AuditEvent]): Unit                                           = ()
  def listAudit(q: AuditQuery): List[AuditRow]                                              = Nil
  def purgeAudit(olderThan: Instant): Int                                                   = 0
  override def appendStatements(events: List[StatementEvent]): Unit                         = ()
  override def searchStatements(q: StatementQuery): List[StatementRow]                      = Nil
  override def purgeStatements(olderThan: Instant): Int                                     = 0
  override def rollupWatermark(): Option[Instant]                                           = None
  override def recomputeRollups(fromExclusive: Option[Instant], toInclusive: Instant): Unit = ()
  override def advanceRollupWatermark(to: Instant): Unit                                    = ()
  override def queryRollups(q: RollupQuery): List[RollupBucket]                             = Nil
  override def purgeRollups(granularity: String, olderThan: Instant): Int                   = 0
  override def queryUsage(q: UsageQuery): UsageResult = UsageResult(Nil, None)
