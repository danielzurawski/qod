package ai.starlake.quack.edge

import java.util.Locale
import ai.starlake.quack.edge.adapter._
import ai.starlake.quack.edge.authz.{DecidePurpose, NodeHandles, NodePrincipal}
import ai.starlake.quack.edge.sql.{ComputedLocations, RefusedForms}
import ai.starlake.quack.model.{PoolKey, RunningNode, SqlLiterals, StatementKind, TenantDb}
import ai.starlake.quack.ondemand.{PoolSupervisor, SupervisorError}
import ai.starlake.quack.ondemand.rbac.EffectiveSet
import ai.starlake.quack.ondemand.telemetry.{
  AuditActions,
  AuditEvent,
  EventJournal,
  StatementEvent,
  StatementTask
}
import ai.starlake.quack.route.{
  PoolSnapshot,
  RoleMatcher,
  Router,
  RoutingDecision,
  StatementClassifier
}
import ai.starlake.quack.spi.{ManagerEvent, ManagerEventSink}
import ai.starlake.quack.split.{
  ShapeFingerprint,
  SplitDecision,
  SplitDecisions,
  SplitRecord,
  SplitRequest,
  SplitRunResult
}
import ai.starlake.quack.split.engine.{EnginePlanned, EngineRun, EngineRunRequest, EngineRunning}
import ai.starlake.sql.{SqlCommentStripper, SqlTrivia, TooDeep}

import ai.starlake.quack.observability.metrics.StatementInstruments
import cats.effect.IO
import cats.syntax.parallel.*

import scala.concurrent.duration.*

/** Streaming result; the caller MUST invoke `close()` once all batches are consumed. `nodeId` lets
  * the Flight producer soft-pin a prepared Execute to the Prepare node; `durationMs` is the
  * node-call latency (becomes prepareDurationMs on the Execute record).
  */
final case class QueryResult(
    rows: org.apache.arrow.vector.ipc.ArrowReader,
    close: () => Unit,
    nodeId: String,
    durationMs: Long
)

object QueryResults:

  /** Disarms `answer` when it is a stamped write's reader, so that its close sends no COMMIT and
    * the write rolls back with its connection. Nothing for any other answer.
    */
  def disarm(answer: Any): Unit =
    answer match
      case c: ai.starlake.quack.edge.adapter.CommitOnClose => c.disarm()
      case _                                               => ()

  /** Releases `qr` without letting it take effect: a stamped write's reader is disarmed before the
    * close, so the connection goes without its COMMIT and the write rolls back. For a caller that
    * told its client the statement failed (a timeout) and must not let it land afterwards.
    */
  def abandon(qr: QueryResult): Unit =
    disarm(qr.rows)
    qr.close()

/** Transport-neutral sibling of [[QueryResult]] returned by [[FlightSqlRouter.executeWith]]:
  * `value` is whatever the caller's node call produced (an Arrow reader for the Flight edge, raw
  * response bytes plus the node connection for the native Quack relay). The caller MUST invoke
  * `close()` once done; it also deregisters the statement from the kill registry.
  */
/** A routed statement's answer. `close` releases it and ends its registration; `retire` ends only
  * the registration (its kill handle and deadline), for an answer its front door has served in full
  * but keeps open a while (the native front door's drain grace).
  */
final case class Routed[A](
    value: A,
    close: () => Unit,
    nodeId: String,
    durationMs: Long,
    retire: () => Unit = () => ()
)

/** Routing core extracted from the Arrow Flight surface so it can be unit-tested. The Flight
  * producer is a thin shell around `execute`.
  */
final class FlightSqlRouter(
    val supervisor: PoolSupervisor,
    val sessions: SessionRegistry,
    val tracker: NodeLoadTracker,
    val adapter: QuackHttpAdapter,
    val history: StatementHistoryStore = new StatementHistoryStore(),
    val stmtInstruments: StatementInstruments = StatementInstruments.noop,
    val classifier: StatementClassifier = StatementClassifier.default,
    val registry: ActiveStatementRegistry = new ActiveStatementRegistry(),
    val journal: EventJournal = EventJournal.noop,
    val stampWrites: Boolean = false,
    val attachedCatalogsOf: ai.starlake.quack.model.PoolKey => Set[String] = _ => Set.empty,
    val events: ManagerEventSink = ManagerEventSink.noop,
    val resumeHoldTimeout: FiniteDuration = 60.seconds,
    val resumePollInterval: FiniteDuration = 250.millis,
    val routingRefs: ai.starlake.quack.route.RoutingRefsCache =
      new ai.starlake.quack.route.RoutingRefsCache(),
    val refsConfigFor: PoolKey => ai.starlake.acl.model.Config = _ =>
      ai.starlake.acl.model.Config.forDuckDB(None, None),
    val locality: ai.starlake.quack.route.LocalityTracker =
      new ai.starlake.quack.route.LocalityTracker(),
    val routingInstruments: ai.starlake.quack.observability.metrics.RoutingInstruments =
      ai.starlake.quack.observability.metrics.RoutingInstruments.noop,
    val placement: ai.starlake.quack.route.PlacementDirectory =
      new ai.starlake.quack.route.PlacementDirectory(),
    val cacheAwareRouting: Boolean = true,
    val loadCapFactor: Double = 2.0,
    /** System-catalog filter: narrows a tenant user's catalog listings to the granted objects, and
      * its `narrows` gates the COPY-of-a-listing refusal (D-m1). Required, not defaulted (Phase D
      * decision 31): a default would let a construction site that forgets it narrow nothing. `Main`
      * mounts it always; only a spec isolating the node passes an unmounted one. At the TAIL
      * because `Main` passes the leading arguments positionally, so a mid-list insertion would
      * silently shift `registry` / `journal`; every caller names it.
      */
    val metadataFilterRewriter: ai.starlake.quack.edge.meta.MetadataFilterRewriter,
    /** Protected-write guard: denies a non-SELECT statement whose read side exposes a CLS-masked or
      * RLS-protected table (closes the write-wrapping bypass where a masked or filtered read
      * launders into a CTAS / INSERT ... SELECT), and on every statement of a policy holder the
      * spellings the rewriters cannot read (decision 27). Required, not defaulted (final review
      * I1): a default would let a construction site that forgets it admit every such statement
      * unmasked. Only a spec isolating something else passes [[ProtectedWriteGuard.disabled]]. TAIL
      * param for the same reason as `metadataFilterRewriter`: `Main` passes the leading arguments
      * positionally.
      */
    val protectedWriteGuard: ai.starlake.quack.edge.policy.ProtectedWriteGuard,
    /** SQL admin dialect dispatch: when set, a claimed statement (GRANT/REVOKE/CREATE ROLE/etc, see
      * [[ai.starlake.quack.edge.admin.AdminSqlParser.claims]]) is answered by the manager - or
      * rejected - and is NEVER forwarded to a node. None (the default) leaves every construction
      * site that does not wire it on the pre-dialect routed path. TAIL param for the same reason as
      * `metadataFilterRewriter` / `protectedWriteGuard`: `Main` passes the leading arguments
      * positionally.
      */
    val adminExecutor: Option[ai.starlake.quack.edge.admin.AdminStatementExecutor] = None,
    /** The wake hold's readiness check (see `resolveSnapshot`). None, the default, is the real one,
      * [[QuackHttpAdapter.answers]]; only a spec whose nodes answer through a scripted transport
      * rather than the adapter's client replaces it.
      */
    val nodeAnswers: Option[ai.starlake.quack.model.RunningNode => IO[Boolean]] = None,
    /** How long the wake hold waits for one node's readiness check in one poll round (never past
      * the hold itself); a node that has not answered by then counts as not ready this round. It
      * also bounds each request the check sends, so a check the round stopped waiting for ends.
      */
    val readinessTimeout: FiniteDuration = 5.seconds,
    /** The distributed-query decision: asked for each recorded statement of a pool whose `split` is
      * on, after the router picked its node and before it is registered and sent; its answer goes
      * into history and the shape statistics. [[SplitDecisions.Off]], the default, asks nothing.
      */
    val splitDecisions: SplitDecisions = SplitDecisions.Off,
    /** The engine's run of a statement `splitDecisions` splits: its stages on idle nodes as the
      * caller, its final stage on the coordinator through the door's own node call.
      * [[EngineRunning.Off]], the default, runs nothing, so such a statement runs on its picked
      * node under the decision's reason.
      */
    val splitRunner: EngineRunning = EngineRunning.Off,
    /** The statement time limit of a pool that sets none (`QOD_STATEMENT_TIMEOUT_SEC`,
      * [[FlightSqlRouter.statementLimit]]): past it the statement's registry entry expires
      * ([[ActiveStatementRegistry.expire]]) and its node interrupts it. None, the default, is no
      * limit; `Main` passes the configured one.
      */
    val statementTimeout: Option[FiniteDuration] = None
):

  /** What a statement whose registry entry `id` is gone answers: [[RouterFailure.TimedOut]] when
    * its deadline removed it ([[ActiveStatementRegistry.timedOut]]), else killed. Forgets the
    * timed-out record.
    */
  private def stopped(id: String, limit: Option[FiniteDuration]): RouterFailure =
    val timedOut = registry.timedOut(id)
    registry.deregister(id)
    if timedOut then RouterFailure.TimedOut(FlightSqlRouter.timedOutReason(limit))
    else RouterFailure.AccessDenied(FlightSqlRouter.KilledReason)

  /** What a statement registered as `id` answers once a kill or its deadline removed its entry,
    * [[stopped]] without forgetting anything: its answer's close does that.
    */
  private def stopFailure(id: String, limit: Option[FiniteDuration]): RouterFailure =
    if registry.timedOut(id) then RouterFailure.TimedOut(FlightSqlRouter.timedOutReason(limit))
    else RouterFailure.AccessDenied(FlightSqlRouter.KilledReason)

  /** The registry cancel of `answer`, the node's answer to the statement registered as `id`, once
    * it is handed out (GHSA-5px6-7m8w-p99q). An Arrow answer ([[StoppableReader]]) is stopped in
    * place: the node interrupts the statement and the thread reading it gets the stop's failure,
    * never a clean end, and closes it; one nobody reads is closed with `closeUnread` past
    * [[StoppableReader.UnreadGrace]]. Any other answer (the native front door's relay, which has
    * its own) is disarmed and closed with `release`, as a stamped write's must not COMMIT.
    */
  private def answerStop[B](
      id: String,
      limit: Option[FiniteDuration],
      answer: B,
      release: () => Unit,
      closeUnread: () => Unit
  ): () => Unit =
    answer match
      case reader: StoppableReader =>
        () => StoppableReader.stopAndCloseUnread(reader, stopFailure(id, limit), closeUnread)
      case _ => () => { QueryResults.disarm(answer); release() }

  /** A node call of the statement registered as `id`, handed an interrupt that a kill or the
    * statement's deadline completes (the entry's cancel while the call is in flight), so the node
    * interrupts the statement then rather than run it to its end (GHSA-5px6-7m8w-p99q). Left, with
    * nothing sent, when the entry is already gone, and when it went while the call ran, whatever
    * the node answered: an answer is disarmed and closed, so a stamped write does not COMMIT. A
    * statement so stopped is never retried.
    *
    * Only the call is cancelable. An answer the node gave is handed to `held` (disarmed and closed
    * when run, once) before a cancel can be observed, so a cancel landing between the node's answer
    * and the caller's hand-over closes it rather than drop it (`executeUnguarded`'s `handedOut`).
    * The answer's close is made idempotent, shared by every later use.
    */
  private def stoppable[B](
      id: String,
      limit: Option[FiniteDuration],
      held: (() => Unit) => Unit
  )(
      call: Option[cats.effect.kernel.DeferredSource[IO, Unit]] => IO[NodeOutcome[B]]
  ): IO[Either[RouterFailure, NodeOutcome[B]]] =
    cats.effect.Deferred[IO, Unit].flatMap { stop =>
      registry.attachCancel(
        id,
        () => stop.complete(()).void.unsafeRunAndForget()(using cats.effect.unsafe.implicits.global)
      )
      // A kill or a deadline before the attach removed the entry, or the statement's deadline
      // passed (a long wake hold, a retry late in its time): nothing is sent.
      if !registry.isRegistered(id) || registry.expireIfOverdue(id) then
        IO(Left(stopped(id, limit)))
      else
        IO.uncancelable { poll =>
          poll(call(Some(stop))).flatMap {
            case NodeOutcome.Ok(answer, latency, close) =>
              val closed                = new java.util.concurrent.atomic.AtomicBoolean(false)
              val closeOnce: () => Unit = () => if closed.compareAndSet(false, true) then close()
              val release: () => Unit   = () => { QueryResults.disarm(answer); closeOnce() }
              if registry.isRegistered(id) then
                IO {
                  held(release)
                  Right(NodeOutcome.Ok(answer, latency, closeOnce))
                }
              else IO.blocking(release()).attempt *> IO(Left(stopped(id, limit)))
            case other =>
              IO(if registry.isRegistered(id) then Right(other) else Left(stopped(id, limit)))
          }
        }
    }

  /** Record a statement outcome into history, metrics, and (selectively) the audit journal:
    * "denied" journals as data-denial, "ok" DML/DDL as data-write, all other statuses journal
    * nothing. `realm` is "system" for superuser principals, "tenant" otherwise.
    */
  private def record(
      user: String,
      poolKey: PoolKey,
      nodeId: String,
      sql: String,
      durationMs: Long,
      status: String,
      error: Option[String],
      kind: StatementKind,
      /** The statement ran as the manager's system principal (`EffectiveSet.system`, a module's
        * system SQL): its values and their echo in the error are masked
        * ([[ai.starlake.quack.ondemand.telemetry.StatementValueMask]]), since history and audit are
        * shown to the tenant's admins and the manager's own statements may carry platform
        * credentials. Required, so no record site can leave it out.
        */
      systemPrincipal: Boolean,
      /** Whether the statement's principal sees what the split planner measured of it
        * ([[EngineRun.shapeShown]]): not a principal holding column or row policies, as the planner
        * measures the tables before any row predicate applies. Its row then keeps no bytes read, as
        * it keeps no stage count, tasks or run profile. Required, so no record site can leave it
        * out.
        */
      shapeShown: Boolean,
      realm: String = "tenant",
      prepareDurationMs: Option[Long] = None,
      /** The acting personal-access-token id, when the resolved principal authenticated with one.
        * `None` for session-authenticated callers (and for the raw FlightSQL wire, which has no PAT
        * concept). Threaded into both the statement-history row and the paired audit row (denial or
        * write) so the two always agree on who acted.
        */
      patId: Option[String] = None,
      /** Audit origin of the statement: `"flightsql"` for the Arrow edge, `"quack"` for the native
        * Quack front door. Recorded on the denial and write audit events.
        */
      source: String = "flightsql",
      /** What the manager put into the statement that ran, merged into its denial and write events
        * (the computed file locations it substituted, `locations`). Never a reserved key.
        */
      detail: Map[String, String] = Map.empty,
      /** The split decision taken for it, on a pool whose `split` is on. */
      split: Option[SplitDecision] = None,
      /** The shape of `sql` when the caller computed it already (`executeUnguarded`'s, which the
        * decision and `learn` use too), so that it is computed once per statement; None computes it
        * here.
        */
      knownShape: Option[Option[String]] = None,
      /** The distributed run the statement went through, if any (plan E). */
      ran: Option[FlightSqlRouter.SplitRan] = None
  ): Unit =
    // A claim-shaped statement is redacted before it reaches ANY sink below, whether it was
    // ultimately admitted, denied, or (with the dialect off or adminDispatch=false) simply
    // routed here unanswered: a CREATE/ALTER USER ... PASSWORD statement carries its literal
    // in the raw text, and the routed path is exactly the one an unwired dialect or an
    // adminDispatch=false caller (MCP/preview) falls back to. `error` is redacted alongside
    // `sql`: for a claim-shaped statement admitted by the ACL (dialect off, or
    // adminDispatch=false) and forwarded to a node, DuckDB's own parser error quotes the
    // offending line back verbatim ("LINE 1: CREATE USER alice PASSWORD 'topsecret';"), which
    // would otherwise carry the same literal into history/journal/audit through a different
    // field. A claim-shaped statement's node error is by construction a syntax error quoting
    // the statement, so nothing of diagnostic value survives redacting it anyway.
    val claimed     = ai.starlake.quack.edge.admin.AdminSqlParser.claims(sql)
    val recordedSql =
      if claimed then ai.starlake.quack.edge.admin.AdminSqlParser.RedactedPlaceholder
      else if systemPrincipal then ai.starlake.quack.ondemand.telemetry.StatementValueMask.sql(sql)
      else sql
    val recordedError =
      if claimed then
        error.map(_ => ai.starlake.quack.edge.admin.AdminSqlParser.RedactedPlaceholder)
      else if systemPrincipal then
        error.map(ai.starlake.quack.ondemand.telemetry.StatementValueMask.error(_, sql))
      else error
    // The statement's shape (plan C), from the client's own text, on every row this writes (the
    // gateway's refusals included); none for a claimed statement, whose text is redacted.
    val shape = if claimed then None else knownShape.getOrElse(ShapeFingerprint.of(sql))
    history.record(
      StatementRecord(
        ts = java.time.Instant.now(),
        user = user,
        tenant = poolKey.tenant,
        pool = poolKey.pool,
        nodeId = nodeId,
        sql = recordedSql,
        durationMs = durationMs,
        status = status,
        error = recordedError,
        prepareDurationMs = prepareDurationMs
      )
    )
    stmtInstruments.record(poolKey.tenant, poolKey.pool, status, durationMs)
    // A run that ran to its end says so by its run mode and carries no fallback reason (decision
    // 18), unless it ended without an answer and the statement was killed before its rerun, which
    // keeps the reason it ended for (decision 11). Its compute time is its tasks'; a rerun's adds
    // the rerun's own time to its run's tasks, so the usage rollups meter every task against the
    // statement.
    val completedRun = ran.exists(_.runMode == EngineRun.RunMode)
    journal.offerStatement(
      StatementEvent(
        ts = java.time.Instant.now(),
        username = user,
        tenant = poolKey.tenant,
        pool = poolKey.pool,
        nodeId = nodeId,
        sql = recordedSql.take(500),
        durationMs = durationMs,
        prepareMs = prepareDurationMs,
        status = status,
        error = recordedError.map(_.take(500)),
        patId = patId,
        tenantDb = Some(poolKey.tenantDb),
        shape = shape,
        runMode = ran.fold("one_node")(_.runMode),
        fragments = ran.filter(_.shapeShown).map(_.record.fragments),
        bytesRead = split.filter(_ => shapeShown).flatMap(_.bytesRead),
        splitReason = if completedRun then ran.flatMap(_.reason) else split.map(_.reason),
        pipelineBreaker = split.exists(_.pipelineBreaker),
        tasks = ran.filter(_.shapeShown).fold(List.empty[StatementTask])(_.record.tasks),
        computeMs = ran.map(r => r.record.computeMs + (if completedRun then 0L else durationMs)),
        runProfile = ran
          .filter(_.shapeShown)
          .flatMap(_.record.profile)
          .map(ai.starlake.quack.split.engine.RunProfile.json(_))
      )
    )
    if status == "denied" then
      journal.offer(
        AuditEvent(
          java.time.Instant.now(),
          "data-denial",
          user,
          realm,
          Some(poolKey.tenant),
          AuditActions.SqlDenied,
          None,
          "denied",
          source,
          // QoD's own audit keys always win: a detail key of a reserved name is dropped, never
          // allowed to overwrite (or forge) the recorded sql / reason.
          detail.removedAll(FlightSqlRouter.ReservedAuditKeys) ++
            Map("sql" -> recordedSql.take(500)) ++
            recordedError.map("reason" -> _.take(500)).toMap,
          patId
        )
      )
    else if status == "ok" && (kind == StatementKind.Dml || kind == StatementKind.Ddl) then
      journal.offer(
        AuditEvent(
          java.time.Instant.now(),
          "data-write",
          user,
          realm,
          Some(poolKey.tenant),
          if kind == StatementKind.Ddl then AuditActions.SqlDdl else AuditActions.SqlWrite,
          None,
          "ok",
          source,
          detail.removedAll(FlightSqlRouter.ReservedAuditKeys) ++
            Map("sql" -> recordedSql.take(500), "durationMs" -> durationMs.toString),
          patId
        )
      )

  /** A schema probe (`execute` with `recordExecution = false`: the FlightSQL Prepare, a literal
    * statement's GetFlightInfo or GetSchema, the REST data edge's `SELECT * ... LIMIT 0`) that was
    * refused. A refused probe ends the client's statement, no Execute follows to record it, so its
    * refusal is recorded here, once, as the client's statement (`clientSql`, never the probe's
    * wrapper): history and `sql.denied`, like any other denial (issue #202). Any other failure
    * records nothing, as a probe never did.
    */
  def recordRefusedProbe(
      user: String,
      poolKey: PoolKey,
      clientSql: String,
      effectiveSet: Option[EffectiveSet],
      failure: RouterFailure,
      /** The door, as `execute`'s `source` (the REST data edge records its probes as `rest-data`).
        */
      source: String = "flightsql",
      patId: Option[String] = None
  ): Unit =
    if FlightSqlRouter.failureStatus(failure) == "denied" then
      record(
        user,
        poolKey,
        nodeId = "-",
        clientSql,
        durationMs = 0,
        status = "denied",
        error = Some(failure.reason),
        kind = TooDeep.orElse(StatementKind.Other)(classifier.classify(clientSql)),
        systemPrincipal = effectiveSet.exists(_.system),
        shapeShown = EngineRun.shapeShown(effectiveSet),
        realm = if effectiveSet.exists(_.user.tenant.isEmpty) then "system" else "tenant",
        patId = patId,
        source = source
      )

  /** Statement-history parity for the admin dialect: a claimed statement answered by
    * `adminExecutor` never reaches `routedExecute`'s `record` (see `execute` below), so without
    * this the UI's statement list would show nothing for GRANT/REVOKE/CREATE ROLE/etc. Always
    * redacts to the constant placeholder - every admin-dispatched statement is claim-shaped by
    * construction, so the raw text (which may carry a CREATE/ALTER USER ... PASSWORD literal) must
    * never reach `history`. Deliberately narrower than `record`: no AuditEvent journal entry.
    * `SqlWrite`/`SqlDdl`/`SqlDenied` are the routed data-plane path's vocabulary; the admin
    * dialect's own family-specific [[AuditActions]] (RoleCreate, UserCreate, ...), emitted
    * synchronously from `AdminStatementExecutor`'s mutation arms, are the audit trail for these.
    */
  private def recordAdmin(
      user: String,
      poolKey: PoolKey,
      durationMs: Long,
      status: String
  ): Unit =
    history.record(
      StatementRecord(
        ts = java.time.Instant.now(),
        user = user,
        tenant = poolKey.tenant,
        pool = poolKey.pool,
        nodeId = "manager",
        sql = ai.starlake.quack.edge.admin.AdminSqlParser.RedactedPlaceholder,
        durationMs = durationMs,
        status = status,
        error = None
      )
    )
    stmtInstruments.record(poolKey.tenant, poolKey.pool, status, durationMs)

  /** Author-stamping prelude for a write, or None when stamping does not apply (DML/DDL on ducklake
    * pools outside a client-opened transaction, dbName advertised). Runs as the first PREPARE of
    * the wire bracket; the statement itself follows unmodified. All values are escaped DuckDB
    * literals: the username is client-controlled input.
    *
    * `stampWrites` governs the stamp of client writes (`flightsql <verb>`). A write that names its
    * commit message (`message`: a restore's, an undrop's) is stamped whatever it says, since its
    * commit fence and its lost answers are settled by that message.
    */
  private[edge] def stampPrelude(
      kind: StatementKind,
      kindWire: String,
      poolMeta: Map[String, String],
      txOpen: Boolean,
      user: String,
      tenant: String,
      sql: String,
      // The caller's own commit message (`execute`'s `commitMessage`), in place of the verb's.
      message: Option[String]
  ): Option[String] =
    val isWrite = kind == StatementKind.Dml || kind == StatementKind.Ddl
    if (!stampWrites && message.isEmpty) || !isWrite || kindWire != "ducklake" || txOpen then None
    else
      Option(TenantDb.catalogAlias(poolMeta)).filter(_.nonEmpty).map { db =>
        val author = s"tenant:$tenant/user:$user"
        // Reuses the same first-token reader `StatementClassifier` classified `kind` with (see
        // `SqlTrivia.firstToken`), so a leading or interior trivia character that made `kind`
        // Dml/Ddl in the first place (e.g. `INSERT<NBSP>INTO`) cannot also survive into this
        // verb. Once the classifier started seeing through such trivia, this path became
        // reachable for exactly those statements, and this reader had not caught up: an
        // invisible character leaked into the DuckLake commit ledger's verb field (rendering as
        // `flightsql insert<NBSP>into`) -- a ledger-integrity regression, not an injection risk
        // (`SqlLiterals.duckdbLiteral` below escapes it regardless).
        val verb = SqlTrivia.firstToken(sql).toLowerCase(Locale.ROOT)
        s"BEGIN; CALL ducklake_set_commit_message(" +
          s"${SqlLiterals.duckdbLiteral(db)}, " +
          s"${SqlLiterals.duckdbLiteral(author)}, " +
          s"${SqlLiterals.duckdbLiteral(message.getOrElse(s"flightsql $verb"))})"
      }

  def session(connectionId: String) = sessions.get(connectionId)

  /** Run a statement under the named connection; the caller MUST close the [[QueryResult]].
    *
    * `effectiveSet = None` means no handshake state was attached: the statement binds no principal
    * ([[ai.starlake.quack.edge.authz.NodePrincipal.Unbound]]), so no session handle is minted for
    * it and it never reaches a node.
    *
    * `preferredNode` is a SOFT pin (prepared Prepare + Execute on the same node for warm caches; a
    * native Quack session's catalog reads on one node): a transaction pin still overrides, and a
    * node that vanished, is no longer routable, does not carry a role the statement accepts or is
    * at capacity falls back to the load-aware pick (`Router.softPinUsable`).
    *
    * `recordExecution = false` (the Prepare-time probe) suppresses the history record AND the
    * per-node load / latency bookkeeping, so the UI shows one row per user-visible query and probes
    * don't skew the dashboard; the probe's duration reaches the Execute record via
    * `prepareDurationMs`.
    */
  def execute(
      connectionId: String,
      user: String,
      poolKey: PoolKey,
      sql: String,
      effectiveSet: Option[EffectiveSet] = None,
      preferredNode: Option[String] = None,
      recordExecution: Boolean = true,
      prepareDurationMs: Option[Long] = None,
      /** The acting PAT id, when the resolved principal authenticated with one: a REST or MCP
        * caller's token, or the token a FlightSQL session was opened with
        * (`ConnectionContext.Entry.patId`, which `FlightProducerImpl` passes on every call). `None`
        * for a FlightSQL session opened with a password or another bearer and for every caller that
        * has not been narrowed to one. Threaded straight into the statement-history and paired
        * audit rows; see [[record]]. Also recorded on the ActiveStatementRegistry entry so a token
        * revocation can find and kill the statement (killByPats).
        */
      patId: Option[String] = None,
      /** Gate on top of `adminExecutor` being wired: TAIL param, defaulted `true`. `Main` sets this
        * `false` on the single `fsRouter.execute` call backing `PreviewExecutor` (preview, data
        * diff, restore, undrop, and the MCP `run_sql`/`describe_table` tools all route through that
        * one closure) so a claimed admin statement reaching it still takes the pre-dialect routed
        * path instead of the dialect's authorization, which does not account for PAT attenuation
        * the way the routed ACL path does. `FlightProducerImpl` passes
        * `ConnectionContext.Entry.adminDialect` for the same reason: a FlightSQL session opened
        * with a personal access token or a workload identity never uses the dialect, so its claimed
        * statements (UNDROP TABLE included) go to the node like any other, as on REST and MCP, and
        * a password session keeps it.
        */
      adminDispatch: Boolean = true,
      /** Audit origin recorded on denial and write events and on the SessionOpened module event:
        * `"flightsql"` for the raw wire, `"quack"` for the native Quack front door, `"rest-data"`
        * for the REST data edge (through the routed executor). Independent of `edge` below:
        * metering and audit must not move when a caller only wants to tag the OPA input
        * differently.
        */
      source: String = "flightsql",
      /** Read by nothing: every statement is the node's to decide, and the node's OPA input carries
        * client.edge `node`. Kept so callers need no change.
        */
      edge: String = "",
      /** The DuckLake commit message a stamped write carries in place of `flightsql <verb>` (the
        * author is unchanged): set by a manager handler that must find its own commit afterwards (a
        * restore's commit fence matches it, and a restore's or an undrop's lost answer is settled
        * by it). The router's own stamp prelude carries it, so it is never client SQL. A write that
        * names one is stamped whatever `stampWrites` says, and the stamp is required: a stamp that
        * fails fails the write with nothing sent, and a write no stamp applies to (a pool that is
        * not DuckLake, a transaction open, no recorded execution, no catalog alias) is refused
        * ([[QuackHttpAdapter.sendStampRequired]]). A statement that is not a write leaves it
        * unused.
        */
      commitMessage: Option[String] = None,
      /** The caller's own bound on the statement (a token's `stmtTimeoutMs`, the REST data edge's
        * statement bound): past it, or past its pool's limit when that comes first, the node
        * interrupts it and the statement answers [[RouterFailure.TimedOut]]
        * ([[FlightSqlRouter.statementLimit]]). None leaves only the pool's.
        */
      timeout: Option[FiniteDuration] = None,
      /** When the statement's request arrived: its time limit runs from then, through a pool's wake
        * hold, a computed location's evaluation, its send and a retry, so nothing is sent for it
        * once the limit passed. A caller that bounds its own wait (the routed executor, the REST
        * data edge) passes the instant its wait started, so both end together. None is now.
        */
      arrivedAt: Option[java.time.Instant] = None
  ): IO[Either[RouterFailure, QueryResult]] =
    adminExecutor match
      case Some(exec) if adminDispatch && ai.starlake.quack.edge.admin.AdminSqlParser.claims(sql) =>
        // Claimed admin statements are answered by the manager (or rejected) and are
        // never forwarded to a node - the fail-closed contract of the admin dialect.
        // recordExecution follows the same probe-suppression contract as the routed path
        // (Prepare-time DESCRIBE probes must not show up in the UI's statement list).
        val answered =
          if ai.starlake.quack.edge.admin.AdminSqlParser.isUndrop(sql) &&
            sessions.get(connectionId).exists(_.txOpen)
          then IO.pure(Left(FlightSqlRouter.UndropInTransaction))
          else if !recordExecution then exec.execute(user, poolKey, sql, effectiveSet, connectionId)
          else
            IO.monotonic.flatMap { t0 =>
              exec.execute(user, poolKey, sql, effectiveSet, connectionId).flatMap { result =>
                IO.monotonic.map { t1 =>
                  recordAdmin(
                    user,
                    poolKey,
                    (t1 - t0).toMillis,
                    status = if result.isRight then "ok" else "denied"
                  )
                  result
                }
              }
            }
        answered.map(_.left.map(shownTo(effectiveSet, sql)))
      case _ =>
        // Every request here runs on a node connection of its own (QuackHttpClient), so a
        // transaction exists only within one request: one that opens a transaction it does not
        // end, or ends one it did not open, is refused before anything runs, rather than letting
        // the following statements autocommit while the client believes they are transactional.
        val tx = FlightSqlRouter.transactionControl(sql, classifier.classify)
        tx.refusal match
          case Some(refused) => IO.pure(Left(refused))
          case None          =>
            val run = executeWith(
              connectionId,
              user,
              poolKey,
              sql,
              effectiveSet,
              arrowSendFor(sql, commitMessage),
              source = source,
              edge = edge,
              preferredNode = preferredNode,
              recordExecution = recordExecution,
              prepareDurationMs = prepareDurationMs,
              patId = patId,
              evaluate = Some(adapterEvaluate),
              purpose = DecidePurpose.Live,
              commitMessage = commitMessage,
              timeout = timeout,
              arrivedAt = arrivedAt
            ).map(_.map(r => QueryResult(r.value, r.close, r.nodeId, r.durationMs)))
            // The session state follows the request's first statement: `BEGIN; ...; COMMIT`
            // would leave it "in a transaction" (pinned, writes unstamped) though the request
            // closed it. No transaction outlives a request here.
            if tx.present then run.guarantee(IO(sessions.invalidatePin(connectionId))) else run

  /** One statement as the session `effectiveSet` (its claims, JWT roles and groups), on a
    * connection of its own (`connectionId`), opened before it without a SessionOpened event (it is
    * part of the caller's own session, already metered) and closed after it, whatever the outcome:
    * UNDROP TABLE's CTAS (review N2). Recorded like any statement; never the admin dialect.
    */
  def executeOneShot(
      connectionId: String,
      user: String,
      poolKey: PoolKey,
      sql: String,
      effectiveSet: EffectiveSet,
      // See execute's `commitMessage`: undrop's CTAS finds its own commit by it.
      commitMessage: Option[String] = None
  ): IO[Either[RouterFailure, QueryResult]] =
    // A per-call nonce (review 5 R4): two concurrent calls on one connection get a session each, so
    // the first one's close never drops the second's. Deferred: execute opens (and meters) its
    // session while it is built, before this one exists.
    // The nonce is drawn per run of the returned IO, never once per call to this method.
    IO(s"$connectionId#${java.util.UUID.randomUUID()}").flatMap { oneShot =>
      IO(sessions.open(oneShot, user, poolKey)) *>
        IO.defer(
          execute(
            oneShot,
            user,
            poolKey,
            sql,
            effectiveSet = Some(effectiveSet),
            recordExecution = true,
            adminDispatch = false,
            commitMessage = commitMessage
          )
        ).guarantee(IO(sessions.close(oneShot)))
    }

  /** The Arrow transport as a [[FlightSqlRouter.NodeSend]]: what [[execute]] runs the pipeline
    * around. `session` is always None on the outbound wire.
    */
  private val adapterSend: FlightSqlRouter.NodeSend[org.apache.arrow.vector.ipc.ArrowReader] =
    (node, wrappedSql, prelude, recordLoad, principal, interrupt) =>
      adapter
        .send(
          node,
          wrappedSql,
          principal,
          session = None,
          recordLoad = recordLoad,
          stampPrelude = prelude,
          interrupt = interrupt
        )
        .map(NodeOutcome.fromQuackResponse)

  /** [[adapterSend]] for a write that names its commit message: the stamp is required
    * ([[QuackHttpAdapter.sendStampRequired]]). A stamp that fails is `notSent`, so the retry on
    * another node is as safe as for any statement that never left.
    */
  private val adapterSendStampRequired
      : FlightSqlRouter.NodeSend[org.apache.arrow.vector.ipc.ArrowReader] =
    (node, wrappedSql, prelude, recordLoad, principal, interrupt) =>
      adapter
        .sendStampRequired(node, wrappedSql, principal, prelude, recordLoad, interrupt = interrupt)
        .map(NodeOutcome.fromQuackResponse)

  /** The Arrow transport for `sql`: [[adapterSendStampRequired]] for a write that names its commit
    * message, [[adapterSend]] for every other statement.
    */
  private def arrowSendFor(
      sql: String,
      commitMessage: Option[String]
  ): FlightSqlRouter.NodeSend[org.apache.arrow.vector.ipc.ArrowReader] =
    // Classified only for a statement that names a message (the statement is classified again
    // where it is stamped, by the same classifier on the same text).
    val namesWrite = commitMessage.isDefined && {
      val kind = classifier.classify(sql)
      kind == StatementKind.Dml || kind == StatementKind.Ddl
    }
    val send = if namesWrite then adapterSendStampRequired else adapterSend
    (node, wrappedSql, prelude, recordLoad, principal, interrupt) =>
      send(node, wrappedSql, prelude, recordLoad, principal, interrupt).map {
        // The answer of the system principal (the routed executor's system caller) or of a stage
        // task (an engine run's final stage, run as the caller): the manager's own text, never
        // shown in an excerpt (decision 29).
        case NodeOutcome.Ok(reader, latency, close)
            if principal.system || principal.stage.isDefined =>
          NodeOutcome.Ok(new StoppableReader(new ExcerptWithheldReader(reader)), latency, close)
        // A kill or the statement's limit stops it in place: its reader ends with the stop.
        case NodeOutcome.Ok(reader, latency, close) =>
          NodeOutcome.Ok(new StoppableReader(reader), latency, close)
        case other => other
      }

  /** The Arrow transport reading a small result back for the manager ([[NodeRows]]): the statement
    * runs as [[adapterSend]] runs it, its rows are read and its reader closed inside the call.
    */
  private val adapterEvaluate: FlightSqlRouter.NodeSend[NodeRows] =
    (node, wrappedSql, prelude, recordLoad, principal, interrupt) =>
      adapter
        .send(
          node,
          wrappedSql,
          principal,
          session = None,
          recordLoad = recordLoad,
          interrupt = interrupt
        )
        .flatMap {
          case QuackResponse.Ok(rows, latency, close) =>
            IO.blocking {
              try NodeRows.read(rows)
              finally close()
            }.map {
              case Right(read) => NodeOutcome.Ok(read, latency, () => ())
              case Left(why)   => NodeOutcome.Permanent(why, latency)
            }
          case QuackResponse.Failed(QuackError.Transient(m, notSent), latency) =>
            IO.pure(NodeOutcome.Transient(m, latency, notSent))
          case QuackResponse.Failed(QuackError.Permanent(m), latency) =>
            IO.pure(NodeOutcome.Permanent(m, latency))
        }

  /** The OPA dry run's run (decision 25): `sql` through [[executeWith]] for `effectiveSet`'s
    * principal on a node of `poolKey`, as a live statement runs (the USE prelude, the policy
    * rewriters, the node's parse screen and describer), under a decide context marked
    * [[DecidePurpose.DryRun]]: the decision endpoint never answers its plans an allow (but for the
    * session's own USE prelude), so it runs nothing. That holds only for a tenant user: a node
    * admits a superuser's or the system's statements without asking the decision endpoint, so the
    * context would not stop them, and a dry run for either is refused here
    * ([[FlightSqlRouter.DryRunPrincipalRequired]]) before any snapshot, handle or node call, as
    * [[executeWith]] refuses it too. No history row, no load booked, no computed location
    * evaluated, no pool woken. Answers the router's failure (None only when the node ran the
    * statement, which a dry run allows for a USE of the session's own path alone) and the nonce of
    * every handle minted for it, in mint order.
    */
  def dryRun(
      user: String,
      poolKey: PoolKey,
      sql: String,
      effectiveSet: EffectiveSet
  ): IO[(Option[RouterFailure], List[String])] =
    if !FlightSqlRouter.dryRunnable(Some(effectiveSet)) then
      IO.pure((Some(FlightSqlRouter.dryRunRefused), Nil))
    else dryRunAsTenantUser(user, poolKey, sql, effectiveSet)

  /** [[dryRun]] for a tenant user, the one principal the decide context binds. */
  private def dryRunAsTenantUser(
      user: String,
      poolKey: PoolKey,
      sql: String,
      effectiveSet: EffectiveSet
  ): IO[(Option[RouterFailure], List[String])] =
    val connectionId = s"opa-dry-run-${java.util.UUID.randomUUID()}"
    val nonces       = new java.util.concurrent.ConcurrentLinkedQueue[String]()
    val send: FlightSqlRouter.NodeSend[org.apache.arrow.vector.ipc.ArrowReader] =
      (node, wrappedSql, prelude, recordLoad, principal, interrupt) =>
        adapter
          .send(
            node,
            wrappedSql,
            principal,
            session = None,
            recordLoad = recordLoad,
            stampPrelude = prelude,
            interrupt = interrupt,
            onMint = m => {
              nonces.add(m.nonce)
              ()
            }
          )
          .map(NodeOutcome.fromQuackResponse)
    executeWith(
      connectionId,
      user,
      poolKey,
      sql,
      Some(effectiveSet),
      send,
      source = "dry-run",
      recordExecution = false,
      purpose = DecidePurpose.DryRun
    ).map { routed =>
      routed.foreach(_.close())
      (routed.left.toOption, nonces.toArray(Array.empty[String]).toList)
    }.guarantee(IO(sessions.close(connectionId)))

  /** Run a statement through the whole pipeline (session, client-scan refusal, protected-write
    * guard, CLS, RLS, metadata filter, pool resume, pin and placement, kill registry, history and
    * audit, transient retry) around a caller-supplied node call. This is the transport-neutral
    * core: [[execute]] passes the Arrow adapter, the native Quack front door passes a relay that
    * opens its own node connection and returns the node's raw response bytes.
    *
    * `send` receives the routed node, the fully rewritten and `USE`-prefixed SQL, the author
    * stamping prelude when one applies, whether load should be booked (false for probes), and the
    * principal the statement runs for. The admin dialect is NOT dispatched here: it needs an Arrow
    * renderer, so callers that want it go through [[execute]].
    *
    * `source` is the audit origin recorded on denial and write events and on the SessionOpened
    * module event (`"flightsql"`, `"quack"` or `"rest-data"`). `edge` is read by nothing (see
    * `execute`).
    *
    * `clientDataScans` is set by the native Quack front door alone, the one caller that relays
    * SEND_DATA on the statement's node connection; it lets a DuckDB 2.0 client's
    * scan_data_from_quack_client INSERT past [[FlightSqlRouter.clientDataScanRefusal]] and the
    * protected-write guard. It is deliberately not derived from `source` or `edge`. Every other
    * caller leaves it false.
    */
  def executeWith[A](
      connectionId: String,
      user: String,
      poolKey: PoolKey,
      sql: String,
      effectiveSet: Option[EffectiveSet],
      send: FlightSqlRouter.NodeSend[A],
      source: String = "flightsql",
      preferredNode: Option[String] = None,
      recordExecution: Boolean = true,
      prepareDurationMs: Option[Long] = None,
      patId: Option[String] = None,
      edge: String = "",
      clientDataScans: Boolean = false,
      /** Honor `preferredNode` even when that node is at its `maxConcurrent` cap (it must still be
        * routable and role-compatible). Set by the native front door for its catalog reads, whose
        * two listings are only coherent on one node; see `Router.softPinUsable`.
        */
      softPinOverCapacity: Boolean = false,
      /** How this front door runs a statement for the principal and reads its small result back
        * itself, on its own node connection (inside a client transaction, the transaction's):
        * SUMMARIZE learns its columns this way ([[RefusedForms]]). None (the default) leaves such a
        * statement unchanged, so the node refuses it as before.
        */
      evaluate: Option[FlightSqlRouter.NodeSend[NodeRows]] = None,
      /** Set by a front door whose node connection carries the client's transaction (the native
        * one): inside a client transaction a computed file location fails hard instead of falling
        * back to the unchanged statement (CONTRACT Addendum 4 items 25-25b). The evaluation runs on
        * the transaction's own link (`evaluate`); its failure is answered as its own, prefixed
        * "computing the file location: " (a failure the node answers has aborted the transaction,
        * as DuckDB does; a refusal by the gateway leaves it open), and a value no literal may stand
        * for aborts the transaction through this fence. The router also fences through it when the
        * transaction's pinned node has left the pool (Phase C review D-m8): the front door's link
        * is gone with it, and its next statement must not run elsewhere, outside the transaction.
        * None (FlightSQL, whose statements share no node connection): a failing evaluation leaves
        * the statement unchanged, as outside a transaction, and a lost pin only fails the
        * statement.
        */
      failInTransaction: Option[FlightSqlRouter.TransactionFence] = None,
      /** Why the statement's decisions are taken (decision 25): `DryRun` for the OPA dry run
        * ([[dryRun]]), whose plan verdicts are never an allow, so it runs nothing, and which never
        * wakes a suspended pool; `Live` everywhere else. Required: no caller gets either by
        * default. A dry run for anyone but a tenant user is refused before anything else
        * ([[FlightSqlRouter.DryRunPrincipalRequired]]): a node admits a superuser's or the system's
        * statements without asking the decision endpoint, so it would run.
        */
      purpose: DecidePurpose,
      /** [[execute]]'s `commitMessage`: the message a stamped write carries in place of the verb's.
        */
      commitMessage: Option[String] = None,
      /** [[execute]]'s `timeout`: the caller's own bound on the statement. */
      timeout: Option[FiniteDuration] = None,
      /** [[execute]]'s `arrivedAt`: when the statement's time limit starts. None is now. */
      arrivedAt: Option[java.time.Instant] = None
  ): IO[Either[RouterFailure, Routed[A]]] =
    if purpose == DecidePurpose.DryRun && !FlightSqlRouter.dryRunnable(effectiveSet) then
      IO.pure(Left(FlightSqlRouter.dryRunRefused))
    else
      executeFor(
        connectionId,
        user,
        poolKey,
        sql,
        effectiveSet,
        send,
        source,
        preferredNode,
        recordExecution,
        prepareDurationMs,
        patId,
        edge,
        clientDataScans,
        softPinOverCapacity,
        evaluate,
        failInTransaction,
        purpose,
        commitMessage,
        timeout,
        arrivedAt.getOrElse(java.time.Instant.now())
      ).map(_.left.map(shownTo(effectiveSet, sql)))

  /** `failure` as the principal of `effectiveSet` reads it: a node's error can name the managed
    * bucket (an httpfs error quotes the object's URL), which only a superuser and the manager
    * itself read; anyone else reads the display bucket ([[PoolSupervisor.managedBucketMask]]).
    * Every front door's answer passes here: FlightSQL, the native Quack front door, the REST data
    * edge and the routed executor behind MCP and the REST previews. The history row keeps the real
    * text. What `sql`, the caller's own statement, wrote stays as written (DuckDB quotes a literal
    * and echoes the statement), so the answer never tells a correct guess from a wrong one.
    */
  private def shownTo(effectiveSet: Option[EffectiveSet], sql: String)(
      failure: RouterFailure
  ): RouterFailure =
    val mask = supervisor.managedBucketMask
    if mask.isNoop || effectiveSet.exists(e => e.system || e.user.isSuperuser) then failure
    else FlightSqlRouter.withReason(failure, mask.maskError(failure.reason, sql))

  /** [[executeWith]] past its dry-run principal check. */
  private def executeFor[A](
      connectionId: String,
      user: String,
      poolKey: PoolKey,
      sql: String,
      effectiveSet: Option[EffectiveSet],
      send: FlightSqlRouter.NodeSend[A],
      source: String,
      preferredNode: Option[String],
      recordExecution: Boolean,
      prepareDurationMs: Option[Long],
      patId: Option[String],
      edge: String,
      clientDataScans: Boolean,
      softPinOverCapacity: Boolean,
      evaluate: Option[FlightSqlRouter.NodeSend[NodeRows]],
      failInTransaction: Option[FlightSqlRouter.TransactionFence],
      purpose: DecidePurpose,
      commitMessage: Option[String],
      timeout: Option[FiniteDuration],
      arrivedAt: java.time.Instant
  ): IO[Either[RouterFailure, Routed[A]]] =
    def run(
        statement: String,
        pin: Option[String],
        detail: Map[String, String] = Map.empty
    ): IO[Either[RouterFailure, Routed[A]]] =
      executeGuarded(
        connectionId,
        user,
        poolKey,
        statement,
        sql,
        effectiveSet,
        send,
        source,
        pin,
        recordExecution,
        prepareDurationMs,
        patId,
        edge,
        clientDataScans,
        softPinOverCapacity,
        purpose,
        detail = detail,
        pinLost = failInTransaction,
        commitMessage = commitMessage,
        timeout = timeout,
        arrivedAt = arrivedAt
      )
    // The client's statement answered with `failure` before anything ran it: its history row.
    def refused(failure: RouterFailure): IO[Either[RouterFailure, Routed[A]]] =
      IO {
        if recordExecution then
          record(
            user,
            poolKey,
            nodeId = "-",
            sql,
            durationMs = 0,
            FlightSqlRouter.failureStatus(failure),
            Some(failure.reason),
            classifier.classify(sql),
            systemPrincipal = effectiveSet.exists(_.system),
            shapeShown = EngineRun.shapeShown(effectiveSet),
            realm = "tenant",
            patId = patId,
            source = source
          )
        Left(failure)
      }
    // Task 19: a statement the node refuses whose answer an ordinary statement gets, for a tenant
    // principal only (a superuser's statement runs as written). The rewrite is what runs from here
    // on, through every gateway step, as if the client had written it; history records the client's.
    val form =
      if !FlightSqlRouter.rewritable(effectiveSet) then None
      else
        TooDeep.orElse(Option.empty[RefusedForms.Form])(
          RefusedForms.recognize(
            sql,
            supervisor.get(poolKey).flatMap(FlightSqlRouter.sessionPath),
            name => ai.starlake.quack.edge.authz.SettingClasses.of(name).isDefined,
            attachedCatalogs = attachedCatalogsOf(poolKey)
          )
        )
    form match
      case None =>
        // Task 19 part D: a file location the statement computes, evaluated by the node as the
        // principal and put in its place as a literal, which the node then judges.
        val locations =
          if !FlightSqlRouter.rewritable(effectiveSet) || evaluate.isEmpty then Nil
          else TooDeep.orElse(List.empty[ComputedLocations.Location])(ComputedLocations.find(sql))
        val fence = failInTransaction.filter(_ => sessions.get(connectionId).exists(_.txOpen))
        (evaluate, locations) match
          case (Some(ev), _ :: _) =>
            openSession(connectionId, user, poolKey, recordExecution, source)
            literals(
              connectionId,
              user,
              poolKey,
              locations,
              effectiveSet,
              ev,
              source,
              edge,
              patId,
              purpose,
              failInTransaction,
              timeout,
              arrivedAt
            )
              .flatMap {
                case Right(values) =>
                  run(
                    ComputedLocations.substitute(sql, locations.zip(values)),
                    preferredNode,
                    Map("locations" -> values.mkString(", ").take(500))
                  )
                case Left(failure) =>
                  (fence, failure) match
                    // A killed or timed-out evaluation stops the statement: nothing else runs for
                    // it. (Inside a native front door transaction, the front door has ended the
                    // transaction when the node interrupted the evaluation on its link.)
                    case (_, FlightSqlRouter.LocationFailure.Evaluation(f))
                        if FlightSqlRouter.stoppedFailure(f) =>
                      refused(f)
                    // Outside a native transaction: the node refuses the unchanged statement.
                    case (None, _) => run(sql, preferredNode)
                    case (Some(_), FlightSqlRouter.LocationFailure.Evaluation(f)) =>
                      refused(FlightSqlRouter.computingLocation(f))
                    case (Some(abort), FlightSqlRouter.LocationFailure.Rejected(why)) =>
                      val answer = s"transaction aborted: computing the file location: $why; " +
                        "ROLLBACK to continue"
                      abort(answer) *> refused(RouterFailure.BadRequest(answer))
              }
          case _ => run(sql, preferredNode)
      case Some(RefusedForms.Form.Rewritten(other))           => run(other, preferredNode)
      case Some(RefusedForms.Form.Summarize(columns, target)) =>
        evaluate match
          case None     => run(sql, preferredNode)
          case Some(ev) =>
            // The columns are read first, judged like any statement; the summary then runs on the
            // node that answered (a soft pin), so both see the same catalog.
            openSession(connectionId, user, poolKey, recordExecution, source)
            readBack(
              connectionId,
              user,
              poolKey,
              columns,
              effectiveSet,
              ev,
              source,
              edge,
              patId,
              purpose,
              failInTransaction,
              timeout,
              arrivedAt
            )
              .flatMap {
                case Left(failure)         => refused(failure)
                case Right((rows, nodeId)) =>
                  FlightSqlRouter.summarizeColumns(rows) match
                    case Some(cols) => run(RefusedForms.summarizeSql(target, cols), Some(nodeId))
                    case None       => run(sql, preferredNode)
              }

  /** The literal of each computed location ([[ComputedLocations]]), each evaluated in turn by the
    * node as the principal ([[readBack]]), or why the first one failed: its evaluation refused or
    * failing, or a value no literal may stand for ([[executeWith]] decides what that answers).
    */
  private def literals(
      connectionId: String,
      user: String,
      poolKey: PoolKey,
      locations: List[ComputedLocations.Location],
      effectiveSet: Option[EffectiveSet],
      evaluate: FlightSqlRouter.NodeSend[NodeRows],
      source: String,
      edge: String,
      patId: Option[String],
      purpose: DecidePurpose,
      pinLost: Option[FlightSqlRouter.TransactionFence],
      timeout: Option[FiniteDuration],
      arrivedAt: java.time.Instant
  ): IO[Either[FlightSqlRouter.LocationFailure, List[String]]] =
    val none: Either[FlightSqlRouter.LocationFailure, List[String]] = Right(Nil)
    locations.foldLeft(IO.pure(none)) { (done, location) =>
      done.flatMap {
        case Left(failure) => IO.pure(Left(failure))
        case Right(values) =>
          readBack(
            connectionId,
            user,
            poolKey,
            ComputedLocations.evaluation(location),
            effectiveSet,
            evaluate,
            source,
            edge,
            patId,
            purpose,
            pinLost,
            timeout,
            arrivedAt
          ).map {
            case Right((rows, _)) =>
              ComputedLocations
                .literal(location, rows)
                .map(values :+ _)
                .left
                .map(FlightSqlRouter.LocationFailure.Rejected(_))
            case Left(failure) => Left(FlightSqlRouter.LocationFailure.Evaluation(failure))
          }
      }
    }

  /** Run `statement` for `effectiveSet`'s principal through the whole pipeline and read its small
    * result back ([[NodeRows]]) instead of handing it to a client, with no history row, no load
    * booked and no rewrite of its own, but in the kill registry while it runs (`internal`):
    * SUMMARIZE's column listing, a computed file location's value. The node that answered comes
    * with the rows.
    */
  private def readBack(
      connectionId: String,
      user: String,
      poolKey: PoolKey,
      statement: String,
      effectiveSet: Option[EffectiveSet],
      evaluate: FlightSqlRouter.NodeSend[NodeRows],
      source: String,
      edge: String,
      patId: Option[String],
      purpose: DecidePurpose,
      pinLost: Option[FlightSqlRouter.TransactionFence],
      timeout: Option[FiniteDuration],
      arrivedAt: java.time.Instant
  ): IO[Either[RouterFailure, (NodeRows, String)]] =
    executeGuarded[NodeRows](
      connectionId,
      user,
      poolKey,
      statement,
      statement,
      effectiveSet,
      evaluate,
      source,
      preferredNode = None,
      recordExecution = false,
      prepareDurationMs = None,
      patId = patId,
      edge = edge,
      clientDataScans = false,
      softPinOverCapacity = false,
      purpose = purpose,
      internal = true,
      pinLost = pinLost,
      // An internal read-back is never stamped.
      commitMessage = None,
      timeout = timeout,
      arrivedAt = arrivedAt
    ).flatMap {
      case Left(failure) => IO.pure(Left(failure))
      case Right(routed) => IO(routed.close()).as(Right((routed.value, routed.nodeId)))
    }

  private def executeGuarded[A](
      connectionId: String,
      user: String,
      poolKey: PoolKey,
      sql: String,
      clientSql: String,
      effectiveSet: Option[EffectiveSet],
      send: FlightSqlRouter.NodeSend[A],
      source: String,
      preferredNode: Option[String],
      recordExecution: Boolean,
      prepareDurationMs: Option[Long],
      patId: Option[String],
      edge: String,
      clientDataScans: Boolean,
      softPinOverCapacity: Boolean,
      purpose: DecidePurpose,
      internal: Boolean = false,
      detail: Map[String, String] = Map.empty,
      pinLost: Option[FlightSqlRouter.TransactionFence],
      commitMessage: Option[String],
      timeout: Option[FiniteDuration],
      arrivedAt: java.time.Instant
  ): IO[Either[RouterFailure, Routed[A]]] =
    // Backstop behind the analysis steps' own TooDeep guards: the screens, gates and rewriters run
    // synchronously here, before any IO, so a walk none of them guards that overflows is denied
    // instead of escaping as a StackOverflowError, which would halt the manager.
    TooDeep.orElse(
      tooDeepDenied(user, poolKey, clientSql, effectiveSet, recordExecution, patId, source)
    )(
      executeUnguarded(
        connectionId,
        user,
        poolKey,
        sql,
        clientSql,
        effectiveSet,
        send,
        source,
        preferredNode,
        recordExecution,
        prepareDurationMs,
        patId,
        edge,
        clientDataScans,
        softPinOverCapacity,
        purpose,
        internal,
        detail,
        pinLost,
        commitMessage,
        timeout,
        arrivedAt
      )
    )

  /** The catalog and schema the policy rewriters, the protected-write guard and the metadata filter
    * qualify `poolKey`'s unqualified names with: [[FlightSqlRouter.nameDefaults]], the target of
    * the USE prelude the node resolves them under.
    */
  private[edge] def defaultsOf(poolKey: PoolKey): (Option[String], Option[String]) =
    FlightSqlRouter.nameDefaults(supervisor.get(poolKey))

  /** The router session of `connectionId`, opened (and announced, unless `recordExecution` is
    * false: probes emit nothing) on its first statement.
    */
  private def openSession(
      connectionId: String,
      user: String,
      poolKey: PoolKey,
      recordExecution: Boolean,
      source: String
  ): Session =
    sessions.get(connectionId).getOrElse {
      val opened = sessions.open(connectionId, user, poolKey)
      if recordExecution then events.emit(ManagerEvent.SessionOpened(poolKey.tenant, user, source))
      opened
    }

  private def tooDeepDenied[A](
      user: String,
      poolKey: PoolKey,
      sql: String,
      effectiveSet: Option[EffectiveSet],
      recordExecution: Boolean,
      patId: Option[String],
      source: String
  ): IO[Either[RouterFailure, Routed[A]]] =
    if recordExecution then
      record(
        user,
        poolKey,
        nodeId = "-",
        sql,
        durationMs = 0,
        status = "denied",
        error = Some(TooDeep.Reason),
        kind = TooDeep.orElse(StatementKind.Other)(classifier.classify(sql)),
        systemPrincipal = effectiveSet.exists(_.system),
        shapeShown = EngineRun.shapeShown(effectiveSet),
        realm = if effectiveSet.exists(_.user.tenant.isEmpty) then "system" else "tenant",
        patId = patId,
        source = source
      )
    IO.pure(Left(RouterFailure.AccessDenied(s"access denied: ${TooDeep.Reason}")))

  /** `sql` is the statement that runs, `clientSql` the one the client sent (they differ when a
    * refused form was rewritten): history, audit and the kill registry show the client's.
    * `internal`: a statement the manager runs for the client ([[readBack]]), which is in the kill
    * registry while it runs although it records nothing. `detail`: merged into the audit events.
    * `pinLost`: the front door's fence for its client transaction, invoked when the transaction's
    * pinned node has left the pool.
    */
  private def executeUnguarded[A](
      connectionId: String,
      user: String,
      poolKey: PoolKey,
      sql: String,
      clientSql: String,
      effectiveSet: Option[EffectiveSet],
      send: FlightSqlRouter.NodeSend[A],
      source: String,
      preferredNode: Option[String],
      recordExecution: Boolean,
      prepareDurationMs: Option[Long],
      patId: Option[String],
      edge: String,
      clientDataScans: Boolean,
      softPinOverCapacity: Boolean,
      purpose: DecidePurpose,
      internal: Boolean,
      detail: Map[String, String],
      pinLost: Option[FlightSqlRouter.TransactionFence],
      commitMessage: Option[String],
      timeout: Option[FiniteDuration],
      arrivedAt: java.time.Instant
  ): IO[Either[RouterFailure, Routed[A]]] =
    // Probes (recordExecution=false) must not emit, matching every other telemetry surface.
    val s    = openSession(connectionId, user, poolKey, recordExecution, source)
    val kind = classifier.classify(sql)
    // With the session's authorization context: the handle digests it and the decision endpoint
    // judges the statement's plan with it (MintedHandles).
    val principal = NodePrincipal.of(effectiveSet, poolKey, purpose)
    // How long the statement may take (GHSA-5px6-7m8w-p99q), from its arrival: one deadline for
    // all of it (a pool's wake hold, its sends, a retry). Its registry entry holds it, which the
    // sweep enforces whatever phase the statement is in, and nothing is sent once it passed.
    val limit = FlightSqlRouter.statementLimit(
      system = principal.system,
      poolSec = supervisor.statementTimeoutSec(poolKey),
      poolSetBySuperuser = supervisor.statementTimeoutBySuperuser(poolKey),
      global = statementTimeout,
      caller = timeout
    )
    val deadline: Option[java.time.Instant] = limit.map(l => arrivedAt.plusNanos(l.toNanos))
    // A policy holder's statement runs rewritten: its node errors are answered and recorded
    // without DuckDB's excerpt of it (StatementExcerpt).
    val excerptWithheld = ai.starlake.quack.edge.policy.StatementExcerpt.withheldFor(effectiveSet)
    // The text the active-statement registry shows (ActiveStatementHandlers.list, to the tenant's
    // admins): a system statement's values masked, as history and audit mask them (review M1).
    val activeSql =
      if effectiveSet.exists(_.system) then
        ai.starlake.quack.ondemand.telemetry.StatementValueMask.sql(clientSql)
      else clientSql
    // The policy steps qualify unqualified names exactly as the node's USE prelude resolves them.
    val maybeState               = supervisor.get(poolKey)
    val poolMeta                 = maybeState.map(_.metastore).getOrElse(Map.empty)
    val kindWire                 = maybeState.map(_.kindWire).getOrElse("ducklake")
    val (defaultDb, defaultSchm) = defaultsOf(poolKey)

    val attachedCatalogs = attachedCatalogsOf(poolKey)
    // The statement's shape (plan C), computed once: the decision rates by it, `record` writes it
    // to history (`knownShape`) and `learn` teaches it. Lazy: a probe, which records nothing,
    // never computes it.
    lazy val stmtShape: Option[String] = ShapeFingerprint.of(clientSql)
    // No-op for probes.
    def maybeRecord(
        nodeId: String,
        durationMs: Long,
        status: String,
        error: Option[String],
        prepMs: Option[Long] = prepareDurationMs,
        // Audit detail of this outcome only, beside the statement's own `detail`.
        outcomeDetail: Map[String, String] = Map.empty,
        // The split decision taken for the statement, recorded and taught with its outcome.
        split: Option[SplitDecision] = None,
        // The distributed run the statement went through, if any (plan E).
        ran: Option[FlightSqlRouter.SplitRan] = None
    ): Unit =
      if recordExecution then
        val realm = if effectiveSet.exists(_.user.tenant.isEmpty) then "system" else "tenant"
        record(
          user,
          poolKey,
          nodeId,
          clientSql,
          durationMs,
          status,
          error,
          kind,
          systemPrincipal = effectiveSet.exists(_.system),
          shapeShown = EngineRun.shapeShown(effectiveSet),
          realm = realm,
          prepareDurationMs = prepMs,
          patId = patId,
          source = source,
          detail = detail ++ outcomeDetail,
          split = split,
          knownShape = Some(stmtShape),
          ran = ran
        )
        // A completed run teaches through the runner's feedback, timed to the run's end (plan E);
        // a rerun and a run that never launched ran on one node, and teach as plan C does.
        if !ran.exists(_.runMode == EngineRun.RunMode) then
          split.foreach(d =>
            try splitDecisions.learn(poolKey, stmtShape, status, durationMs, d)
            catch case scala.util.control.NonFatal(_) => ()
          )

    // Whether the split decision is asked of this statement (plan C's rule): never for a probe, the
    // manager's own reads, a dry run or the system principal, nor on a pool whose split is off.
    // Such a statement, outside a client transaction, holds its slot on its node from the pick
    // (plan E). Read once per statement, so the slot, the registration and the decision agree; a
    // `wants` that throws is no decision, as plan C's guard reads it.
    lazy val splitAsked: Boolean =
      recordExecution && !internal && purpose == DecidePurpose.Live && !principal.system &&
        scala.util.Try(splitDecisions.wants(poolKey)).getOrElse(false)

    // The distributed-query decision (plan C) for a statement about to go to `node`. A failing
    // decision is no decision; either way the statement runs on `node`.
    def decideSplit(
        snap: PoolSnapshot,
        node: RunningNode,
        finalSql: String,
        reads: Set[String],
        txOpen: Boolean
    ): IO[Option[SplitDecision]] =
      if !splitAsked then IO.pure(None)
      else
        IO.defer(
          splitDecisions.decide(
            SplitRequest(
              poolKey = poolKey,
              kindWire = kindWire,
              alias = maybeState.flatMap(FlightSqlRouter.sessionPath).map(_.catalog),
              use = maybeState.flatMap(FlightSqlRouter.usePath).map(p => s"USE $p"),
              snapshot = snap,
              node = node,
              principal = principal,
              user = user,
              sql = finalSql,
              reads = reads,
              shape = stmtShape,
              kind = kind,
              txOpen = txOpen,
              multiStatement = FlightSqlRouter.isMultiStatement(finalSql)
            )
          )
        ).handleError(_ => None)

    // Table access, functions, settings, files and OPA are the node's to decide (spec decision 29).
    // What the gateway keeps: a client data scan only the native front door can feed, then the
    // policy steps (protected-write guard, column-policy rewrite and metadata filter).
    // Row predicates are signed into handles and applied to bound scans on the node.
    def clientScan(): Either[RouterFailure, Unit] =
      FlightSqlRouter.clientDataScanRefusal(sql, clientDataScans) match
        case None         => Right(())
        case Some(reason) =>
          maybeRecord(nodeId = "-", durationMs = 0, status = "denied", error = Some(reason))
          Left(RouterFailure.AccessDenied(s"access denied: $reason"))

    // Session coordinates for metadata filtering and policy guards.
    val schemaCtx = ai.starlake.quack.edge.cls.SchemaContext(
      defaultDatabase = defaultDb,
      defaultSchema = defaultSchm,
      attachedCatalogs = attachedCatalogs,
      pool = Some(poolKey)
    )

    // A node call of the statement on the slot it holds on that node (plan E): the slot is the
    // call's in-flight count, so the door books none of its own (`recordLoad` false) and the call's
    // outcome is booked on the slot, as the adapter books a call it admitted
    // (QuackHttpAdapter.book); a raise or a cancel gives the slot back. With no open slot on that
    // node (none taken, or given to an earlier call already) the door books the call itself, as
    // before plan E.
    def onSlot[B](slot: Option[NodeSlot], n: RunningNode)(
        call: Boolean => IO[NodeOutcome[B]]
    ): IO[NodeOutcome[B]] =
      slot.filter(sl => sl.open && sl.nodeId == n.nodeId) match
        case None     => call(recordExecution)
        case Some(sl) =>
          call(false).guaranteeCase {
            case cats.effect.Outcome.Succeeded(fa) =>
              fa.flatMap(out => IO(adapter.book(n, sl, out)))
            case _ => IO(sl.abort())
          }

    // The decision of a statement it is asked of, under the statement's one entry in the active
    // registry (`entry`, plan E): an admin kill or a token revocation (`killByPats`) during the
    // planning call ends the decision there (Left), before anything is sent or run. The entry stays
    // the statement's: the run or the send takes it over (decision 11).
    def deciding(
        entry: Option[String],
        decision: IO[Option[SplitDecision]]
    ): IO[Either[Unit, Option[SplitDecision]]] = entry match
      case None     => decision.map(Right(_))
      case Some(id) =>
        cats.effect.Deferred[IO, Unit].flatMap { killed =>
          registry.attachCancel(
            id,
            () =>
              killed
                .complete(())
                .void
                .unsafeRunAndForget()(using cats.effect.unsafe.implicits.global)
          )
          // A kill before the attach removed the entry: nothing is asked.
          if !registry.isRegistered(id) then IO.pure(Left(()))
          else
            IO.race(killed.get, decision).map {
              // A kill landing as the decision answered signalled a race already over: the
              // entry it removed says so.
              case Right(_) if !registry.isRegistered(id) => Left(())
              case other                                  => other
            }
        }

    // The close of the statement's answer once built (a run's or its node's), until it leaves this
    // call: a cancel taking effect on its way out (the slot's bracket, the event below) drops the
    // answer, so the cancel closes it, giving the registry entry, the link and a run's caller back.
    // A node's answer is disarmed first, as a kill does: a stamped write its caller never had
    // rolls back.
    val handedOut = new java.util.concurrent.atomic.AtomicReference[Option[() => Unit]](None)

    // The engine's run of a statement the decision splits, `node` (the router's pick) its
    // coordinator, on the statement's slot there. Under the statement's one registry entry
    // (`stmtId`), so an admin kill or a token revocation stops every task; nothing of a task, its
    // SQL or its error reaches the caller before the final stage's answer. A run that ends without
    // an answer hands the entry to the send on one node, which checks it first.
    def distributed(
        snap: PoolSnapshot,
        node: RunningNode,
        slot: NodeSlot,
        decision: SplitDecision,
        plan: EnginePlanned,
        sql: String,
        stmtId: String
    ): IO[FlightSqlRouter.SplitAnswer[A]] =
      cats.effect.Deferred[IO, Unit].flatMap { killed =>
        registry.attachCancel(
          stmtId,
          () =>
            killed.complete(()).void.unsafeRunAndForget()(using cats.effect.unsafe.implicits.global)
        )
        val t0                = System.nanoTime()
        def elapsedMs(): Long = (System.nanoTime() - t0) / 1000000L
        val request           = EngineRunRequest(
          poolKey = poolKey,
          snapshot = snap,
          preferred = node,
          slot = slot,
          principal = principal,
          user = user,
          use = maybeState.flatMap(FlightSqlRouter.usePath).map(p => s"USE $p"),
          shape = stmtShape,
          sql = sql,
          decision = decision,
          planned = plan,
          killed = killed.get,
          shapeShown = EngineRun.shapeShown(effectiveSet)
        )
        // The final stage: the writer's text, sent as the caller under its stage directive through
        // the door's own node call, so its bytes reach the client as the node wrote them (the
        // native front door relays them untouched). It answers the statement on the coordinator,
        // the picked node, so it runs on the statement's slot there.
        val finalStage: EngineRunning.FinalStage[A] =
          (n, text, staged, interrupt) =>
            onSlot(Some(slot), n)(recordLoad =>
              send(n, text, None, recordLoad, staged, Some(interrupt))
            )
        // Killed, or stopped past its time limit (the deadline kills the entry, and with it the
        // run): what the statement answers, its entry forgotten.
        def killedAnswer(f: RouterFailure): FlightSqlRouter.SplitAnswer[A] = Right(Left(f))
        // The statement answered as killed, nothing sent for it (its entry is gone): recorded with
        // its run when that run launched fragments, else as nothing run, split or not (decision
        // 11), as a kill while it was decided.
        def killedRun(run: SplitRecord): FlightSqlRouter.SplitAnswer[A] =
          val f = stopped(stmtId, limit)
          maybeRecord(
            node.nodeId,
            elapsedMs(),
            "permanent",
            Some(f.reason),
            split = Option.when(run.tasks.nonEmpty)(decision),
            ran = Option.when(run.tasks.nonEmpty)(
              FlightSqlRouter.SplitRan(EngineRun.RunMode, run, None, request.shapeShown)
            )
          )
          killedAnswer(f)
        // What the run's end answers. A run that ended without an answer goes to the send on one
        // node with the statement's entry, which answers it killed if a kill reached it too late
        // (during a rerun's drops or a failed combine) or after it (a refusal of the guard's, a
        // failed pin): it never reruns on one node.
        def ended(result: SplitRunResult[A]): FlightSqlRouter.SplitAnswer[A] = result match
          case SplitRunResult.Answered(value, close, coordinator, _, run) =>
            val ran =
              Some(FlightSqlRouter.SplitRan(EngineRun.RunMode, run, None, request.shapeShown))
            val ms = elapsedMs()
            // Idempotent close, as for a statement on one node: an admin kill and the door fire
            // the same close; the second is a no-op.
            val closedOnce            = new java.util.concurrent.atomic.AtomicBoolean(false)
            val closeOnce: () => Unit =
              () => if closedOnce.compareAndSet(false, true) then close()
            val closeAndDeregister: () => Unit = () => {
              registry.deregister(stmtId)
              closeOnce()
            }
            // The kill's handle first, then the check: a kill landing between the two closes the
            // answer itself. A later kill, or the statement's limit, stops the answer in place,
            // as on one node (answerStop).
            registry.attachCancel(
              stmtId,
              answerStop(stmtId, limit, value, closeOnce, closeAndDeregister)
            )
            if !registry.isRegistered(stmtId) then
              // Killed while the combine ran: its answer goes no further.
              closeOnce()
              val f = stopped(stmtId, limit)
              maybeRecord(
                coordinator.nodeId,
                ms,
                "permanent",
                Some(f.reason),
                split = Some(decision),
                ran = ran
              )
              killedAnswer(f)
            else
              sessions.onStatement(connectionId, kind, coordinator.nodeId)
              maybeRecord(coordinator.nodeId, ms, "ok", None, split = Some(decision), ran = ran)
              // Closed by `executeGuarded` should a cancel drop it before it reaches the door.
              handedOut.set(Some(closeAndDeregister))
              Right(
                Right(
                  Routed(
                    value,
                    closeAndDeregister,
                    coordinator.nodeId,
                    ms,
                    () => registry.deregister(stmtId)
                  )
                )
              )
          case SplitRunResult.Rerun(reason, run) =>
            Left(
              (
                reason,
                Some(
                  FlightSqlRouter
                    .SplitRan(EngineRun.RerunMode, run, Some(reason), request.shapeShown)
                )
              )
            )
          case SplitRunResult.NotStarted(reason) => Left((reason, None))
          case SplitRunResult.Killed(run)        => killedRun(run)
        // The run's own answer, whatever ends it: a run is never cancelled, as a cancel taking
        // effect where the run returns would drop an answer it had made. A cancel of the statement
        // reaches the run as its kill instead; the run then ends, and an answer it made anyway is
        // closed here, so the caller and the partials are given back.
        def closeAnswered(
            outcome: cats.effect.Outcome[IO, Throwable, SplitRunResult[A]]
        ): IO[Unit] = outcome match
          case cats.effect.Outcome.Succeeded(result) =>
            result.flatMap {
              case SplitRunResult.Answered(_, close, _, _, _) => IO(close())
              case _                                          => IO.unit
            }
          case _ => IO.unit
        // A kill before the run's own cancel was attached removed the entry: no run starts.
        if !registry.isRegistered(stmtId) then IO.pure(killedRun(SplitRecord(0, Nil)))
        else
          IO.uncancelable { poll =>
            splitRunner.run(request, finalStage).start.flatMap { run =>
              poll(run.joinWithNever)
                .onCancel(
                  (killed.complete(()).void *> run.join.flatMap(closeAnswered))
                    .guarantee(IO(registry.deregister(stmtId)))
                )
                .flatMap(result => IO(ended(result)))
            }
          }
      }

    // The node enforces signed column and row policies on bound source scans. The gateway
    // retains protected-write and historical-name checks before metadata filtering.
    def protectedWrite(): Either[RouterFailure, Unit] = effectiveSet match
      case None      => Right(())
      case Some(eff) =>
        val g0        = System.nanoTime()
        val outcome   = protectedWriteGuard.check(sql, kind, eff, schemaCtx, clientDataScans)
        val elapsedMs = (System.nanoTime() - g0) / 1_000_000L
        stmtInstruments.recordProtectedWriteDuration(poolKey.tenant, poolKey.pool, elapsedMs)
        outcome match
          case ai.starlake.quack.edge.policy.GuardOutcome.Allow =>
            stmtInstruments.recordProtectedWrite(poolKey.tenant, poolKey.pool, "allow")
            Right(())
          case ai.starlake.quack.edge.policy.GuardOutcome.Deny(reason) =>
            stmtInstruments.recordProtectedWrite(poolKey.tenant, poolKey.pool, "deny")
            maybeRecord(nodeId = "-", durationMs = 0, status = "denied", error = Some(reason))
            Left(RouterFailure.AccessDenied(reason))
    def metadataFiltered(rewrittenSql: String): Either[RouterFailure, String] =
      effectiveSet match
        // No RBAC principal bound: nothing to filter for.
        case None      => Right(rewrittenSql)
        case Some(eff) =>
          // The filter cannot read a COPY: one it narrows a listing for is refused unless the
          // lone COPY's stand-in would pass through it unchanged (copyListingRefusal).
          FlightSqlRouter.copyListingRefusal(
            sql,
            metadataFilterRewriter.narrows(eff, schemaCtx),
            standIn => metadataFilterRewriter.rewrite(standIn, eff, schemaCtx)
          ) match
            case Some(reason) =>
              stmtInstruments.recordMetadataFilter(poolKey.tenant, poolKey.pool, "denied")
              maybeRecord(nodeId = "-", durationMs = 0, status = "denied", error = Some(reason))
              Left(RouterFailure.AccessDenied(s"access denied: $reason"))
            case None => metadataFilteredStatement(rewrittenSql, eff)

    def metadataFilteredStatement(
        rewrittenSql: String,
        eff: EffectiveSet
    ): Either[RouterFailure, String] =
      val m0        = System.nanoTime()
      val outcome   = metadataFilterRewriter.rewrite(rewrittenSql, eff, schemaCtx)
      val elapsedMs = (System.nanoTime() - m0) / 1_000_000L
      stmtInstruments.recordMetadataFilterDuration(poolKey.tenant, poolKey.pool, elapsedMs)
      outcome match
        case ai.starlake.quack.edge.meta.MetadataFilterOutcome.Passthrough =>
          stmtInstruments.recordMetadataFilter(poolKey.tenant, poolKey.pool, "passthrough")
          Right(rewrittenSql)
        case ai.starlake.quack.edge.meta.MetadataFilterOutcome.Rewritten(s) =>
          stmtInstruments.recordMetadataFilter(poolKey.tenant, poolKey.pool, "rewritten")
          Right(s)
        case ai.starlake.quack.edge.meta.MetadataFilterOutcome.Denied(reason) =>
          stmtInstruments.recordMetadataFilter(poolKey.tenant, poolKey.pool, "denied")
          val f = RouterFailure.AccessDenied(s"access denied: $reason")
          maybeRecord(nodeId = "-", durationMs = 0, status = "denied", error = Some(reason))
          Left(f)

    // Metadata filtering still prints new SQL. It must not introduce source reads or file
    // locations beyond the caller's statement; the node judges the resulting statement's grants.
    def rewriteRevalidated(rewrittenSql: String): Either[RouterFailure, String] =
      if rewrittenSql == sql then Right(rewrittenSql)
      else
        val parserCfg =
          ai.starlake.acl.model.Config.forDuckDB(defaultDb, defaultSchm, attachedCatalogs)
        ai.starlake.quack.edge.policy.RewriteScope.reachesBeyond(
          sql,
          rewrittenSql,
          parserCfg,
          defaultDb.getOrElse(""),
          clientDataScans
        ) match
          case None         => Right(rewrittenSql)
          case Some(reason) =>
            // What the refusal quotes of the rewrite stays in the manager's log for a policy
            // holder, whose answer and history leave it out. It is logged at ERROR, which the
            // default log level keeps: the log is then the only place that names what the rewrite
            // reached, and a row policy whose predicate reads another table is refused this way on
            // every statement of its holders, so its author needs that list to see why. The
            // reason can quote the caller's text, so the line has no control character.
            val shown =
              if excerptWithheld then
                FlightSqlRouter.log.error(
                  FlightSqlRouter.oneLogLine(
                    s"policy rewrite refused for $user on $poolKey: $reason"
                  )
                )
                ai.starlake.quack.edge.policy.RewriteScope.withoutDetail(reason)
              else reason
            val denial = s"policy rewrite: $shown"
            maybeRecord(nodeId = "-", durationMs = 0, status = "denied", error = Some(denial))
            Left(RouterFailure.AccessDenied(s"access denied: $denial"))

    // Tx pin wins; then the soft preferredNode while it is still in the snapshot, routable,
    // role-compatible and under capacity; else Router.pick's load-aware choice. The first-check
    // wait reads it too: a statement Router.pick sends to its pin never waits for another node.
    def pinIn(snap: PoolSnapshot): Option[String] =
      s.pinnedNodeId
        .filter(_ => s.txOpen)
        .orElse(
          preferredNode.filter(id =>
            Router.softPinUsable(snap, kind, id, ignoreCapacity = softPinOverCapacity)
          )
        )

    // client scan -> protected write -> metadata filter -> rewrite scope; every
    // denial arm has already journaled itself. Bound to resultIO so one flatTap below emits
    // exactly one StatementExecuted event on every exit path, including the denial arms.
    val resultIO: IO[Either[RouterFailure, Routed[A]]] =
      clientScan()
        .flatMap(_ => protectedWrite())
        .flatMap(_ => metadataFiltered(sql))
        .flatMap(rewriteRevalidated) match
        case Left(f)         => IO.pure(Left(f))
        case Right(finalSql) =>
          resolveSnapshot(
            poolKey,
            kind,
            wake = purpose == DecidePurpose.Live,
            pinIn,
            deadline,
            limit
          ).flatMap {
            case Left(f: RouterFailure.NotFound) =>
              if s.txOpen then sessions.invalidatePin(connectionId)
              maybeRecord(nodeId = "-", durationMs = 0, status = "no-pool", error = None)
              IO.pure(Left(f))
            case Left(f: RouterFailure.BadRequest) =>
              maybeRecord(nodeId = "-", durationMs = 0, status = "no-node", error = Some(f.reason))
              IO.pure(Left(f))
            case Left(f: RouterFailure.TimedOut) =>
              // The statement's time ran out while its pool woke: nothing was sent.
              maybeRecord(
                nodeId = "-",
                durationMs = 0,
                status = "permanent",
                error = Some(f.reason)
              )
              IO.pure(Left(f))
            case Left(f) =>
              maybeRecord(
                nodeId = "-",
                durationMs = 0,
                status = "resume-timeout",
                error = Some("pool is resuming")
              )
              IO.pure(Left(f))
            case Right(snap) =>
              val pinned = pinIn(snap)
              // Each statement lands in a fresh remote DuckDB session, so unqualified
              // refs need the USE prefix (see wrapWithDefaultSchema).
              val wrappedSql = wrapWithDefaultSchema(supervisor.get(poolKey), finalSql)
              // Probes never stamp: they must not open transactions on the node.
              val prelude =
                if recordExecution then
                  stampPrelude(
                    kind,
                    kindWire,
                    poolMeta,
                    s.txOpen,
                    user,
                    poolKey.tenant,
                    finalSql,
                    commitMessage
                  )
                else None
              import ai.starlake.quack.route.{PlacementDirectory, PlacementRequest, RoutingRefs}
              val refs =
                if recordExecution then routingRefs.extract(sql, refsConfigFor(poolKey))
                else RoutingRefs.empty
              val routableIds =
                snap.nodes.filter(n => snap.loadOf(n.nodeId).routable).map(_.nodeId).toSet
              val dataPath =
                supervisor.get(poolKey).map(_.metastore.getOrElse("dataPath", "")).getOrElse("")
              val placementEligible =
                cacheAwareRouting && recordExecution && refs.all.nonEmpty &&
                  routableIds.size > 1 && PlacementDirectory.isObjectStorePath(dataPath)
              val placementReq =
                if placementEligible then
                  Some(
                    PlacementRequest(
                      refs.all,
                      placement.viewFor(poolKey, refs.all, routableIds),
                      loadCapFactor
                    )
                  )
                else None
              Router.pick(snap, kind, pinned, placementReq) match
                case RoutingDecision.Unavailable(reason) =>
                  maybeRecord(
                    nodeId = "-",
                    durationMs = 0,
                    status = "no-node",
                    error = Some(reason)
                  )
                  IO.pure(Left(RouterFailure.Unavailable(reason)))

                case RoutingDecision.PinnedNodeGone(_) =>
                  sessions.invalidatePin(connectionId)
                  maybeRecord(nodeId = "-", durationMs = 0, status = "pin-lost", error = None)
                  // A front door whose node connection carries the client's transaction (the
                  // native one) ends it there too, as abortTx does for a failed link: else its
                  // next statement would run on another node, outside the transaction the client
                  // still believes open (Phase C review D-m8).
                  pinLost.fold(IO.unit)(fence => fence(FlightSqlRouter.PinLostAnswer)) *>
                    IO.pure(
                      Left(RouterFailure.Unavailable("pinned node disappeared; transaction lost"))
                    )

                case RoutingDecision.Use(nodeId) =>
                  snap.nodes.find(_.nodeId == nodeId) match
                    case None =>
                      IO.pure(Left(RouterFailure.Internal(s"node $nodeId not in snapshot")))
                    case Some(node) =>
                      // The statement's slot on its node from the pick (plan E, decision 24): taken
                      // before the decision, so a statement picked while this one is decided sees
                      // the node busy, and given to the call that answers it (its send here, the
                      // run's combine on this node as coordinator, or the rerun); the bracket gives
                      // it back on every other end (a decision that fails, a cancel, an error, a
                      // kill). Only a statement the decision is asked of, outside a client
                      // transaction, takes one; one whose node began draining since the snapshot
                      // gets none and is not decided: it is sent as before, refused there and
                      // retried on another node. The decision reads `snap`, the pick's snapshot,
                      // taken before the slot: there the node counts idle when the statement itself
                      // is its only load.
                      // With it, a statement the decision is asked of takes its one entry in the
                      // active registry (decision 11), held from before its decision to the call
                      // that answers it: the decision, the run and the send take it over in turn,
                      // so a kill between two of them finds the statement and the next sends
                      // nothing. The decision and the run attach their own cancel; the send
                      // attaches its close only once the node answered, so a kill while it is in
                      // flight is seen when the answer comes, which is then closed and answered
                      // killed. An answer takes the entry with it (its close removes it); every
                      // other end removes it here. A statement killed before its send records the
                      // time from here (M14b.2).
                      val wantsSlot = splitAsked && !s.txOpen
                      IO {
                        val slot  = if wantsSlot then tracker.tryReserve(node.nodeId) else None
                        val entry = Option.when(splitAsked)(
                          registry.register(
                            user,
                            poolKey.tenant,
                            poolKey.pool,
                            nodeId,
                            activeSql,
                            patId,
                            deadline = deadline
                          )
                        )
                        (slot, entry, System.nanoTime())
                      }.bracketCase { case (slot, entry, startedAt) =>
                        def sinceStart(): Long = (System.nanoTime() - startedAt) / 1_000_000L
                        val decision: IO[Option[SplitDecision]] =
                          if wantsSlot && slot.isEmpty then IO.pure(None)
                          else decideSplit(snap, node, finalSql, refs.reads, s.txOpen)
                        // The distributed-query decision, taken before the statement is sent: a
                        // split runs on several nodes, anything else on this one. While it is
                        // decided the statement is listed as active (`deciding`), so a kill or a
                        // token revocation then ends it, answered as killed with nothing sent.
                        deciding(entry, decision).flatMap {
                          case Left(()) =>
                            IO {
                              val f = entry.fold[RouterFailure](
                                RouterFailure.AccessDenied(FlightSqlRouter.KilledReason)
                              )(stopped(_, limit))
                              maybeRecord(
                                node.nodeId,
                                sinceStart(),
                                "permanent",
                                Some(f.reason),
                                split = None
                              )
                              Left(f)
                            }
                          case Right(decided) =>
                            // The statement on `node`, as written (a rerun never reuses a
                            // fragment's text): `split` is the decision its history row records
                            // and its shape learns, `ran` the run it reruns after, if any.
                            def onNode(
                                split: Option[SplitDecision],
                                ran: Option[FlightSqlRouter.SplitRan]
                            ): IO[Either[RouterFailure, Routed[A]]] = {
                              // The statement's entry (`entry`), else registered before the
                              // send, so the statement is killable, and bound by its deadline,
                              // from the first wire byte: the send's interrupt, then its answer's
                              // close, are the entry's cancel in turn (GHSA-5px6-7m8w-p99q).
                              val stmtId =
                                entry.getOrElse(
                                  registry.register(
                                    user,
                                    poolKey.tenant,
                                    poolKey.pool,
                                    nodeId,
                                    activeSql,
                                    patId,
                                    deadline = deadline,
                                    // A probe (the FlightSQL Prepare-time probe, the dry run) is
                                    // not listed, but its deadline and a revocation bind it.
                                    listed = recordExecution || internal
                                  )
                                )
                              // Killed before its send (between the decision, the run and here):
                              // answered killed, nothing sent. A run it would rerun after is
                              // recorded as it ended, engine with its tasks and its reason;
                              // one that never launched reads one node with its reason
                              // (decision 11).
                              if !registry.isRegistered(stmtId) then
                                IO {
                                  val f = stopped(stmtId, limit)
                                  maybeRecord(
                                    nodeId,
                                    sinceStart(),
                                    "permanent",
                                    Some(f.reason),
                                    split = split,
                                    ran = ran.map(_.copy(runMode = EngineRun.RunMode))
                                  )
                                  Left(f)
                                }
                              else
                                // Locality + placement are computed from `refs` (pre-rewrite `sql`,
                                // NOT finalSql: per-principal RLS rewrites would defeat
                                // memoization). placement.record runs for pinned statements too:
                                // the statement really lands on nodeId, so the directory must learn
                                // it either way.
                                if recordExecution then
                                  val outcome =
                                    if !cacheAwareRouting then "flag-off"
                                    else if refs.all.isEmpty then "no-refs-fallback"
                                    else if !placementEligible then "not-eligible"
                                    else
                                      placement.record(
                                        poolKey,
                                        nodeId,
                                        refs,
                                        routableIds,
                                        System.currentTimeMillis(),
                                        pinned = pinned.isDefined
                                      )
                                  routingInstruments.recordDecision(
                                    poolKey.tenant,
                                    poolKey.pool,
                                    outcome
                                  )
                                  // Pinned statements bypass the scorer, so an over-cap pinned node
                                  // is not a cap violation worth reporting.
                                  if placementEligible && pinned.isEmpty then
                                    val avg = math.max(
                                      1.0,
                                      routableIds.iterator
                                        .map(id => snap.loadOf(id).inFlight)
                                        .sum
                                        .toDouble /
                                        routableIds.size
                                    )
                                    routingInstruments.recordLoadRatio(
                                      poolKey.tenant,
                                      poolKey.pool,
                                      snap.loadOf(nodeId).inFlight / avg
                                    )
                                  if refs.all.nonEmpty then
                                    val obs = locality.observe(poolKey, refs.all, nodeId)
                                    routingInstruments.recordLocality(
                                      poolKey.tenant,
                                      poolKey.pool,
                                      obs.newTables,
                                      obs.repeatTables,
                                      obs.stays,
                                      obs.switches
                                    )
                                stoppable(stmtId, limit, c => handedOut.set(Some(c)))(stop =>
                                  onSlot(slot, node)(recordLoad =>
                                    send(node, wrappedSql, prelude, recordLoad, principal, stop)
                                  )
                                )
                                  // A cancelled call leaves no entry behind (the node was asked
                                  // to interrupt the statement: QuackHttpClient).
                                  .onCancel(IO(registry.deregister(stmtId)))
                                  .flatMap {
                                    case Left(stoppedAs) =>
                                      // Killed or past its limit while the node ran it: the node
                                      // was asked to interrupt it, and what it answered goes no
                                      // further (an internal read's value does not feed the
                                      // statement that follows). Never retried.
                                      IO {
                                        maybeRecord(
                                          nodeId,
                                          sinceStart(),
                                          "permanent",
                                          Some(stoppedAs.reason),
                                          split = split,
                                          ran = ran
                                        )
                                        Left(stoppedAs)
                                      }

                                    case Right(NodeOutcome.Ok(reader, latency, close)) =>
                                      // Idempotent close: an admin kill and the Flight producer
                                      // fire the same close; the second invocation must be a no-op.
                                      val closedOnce =
                                        new java.util.concurrent.atomic.AtomicBoolean(false)
                                      val closeOnce: () => Unit =
                                        () => if closedOnce.compareAndSet(false, true) then close()
                                      val closeAndDeregister: () => Unit = () => {
                                        registry.deregister(stmtId)
                                        closeOnce()
                                      }
                                      // A kill stops the statement: the node interrupts it and a
                                      // stamped write's reader is disarmed, so it never COMMITs
                                      // what the admin killed; the reader then ends with the stop
                                      // (answerStop). The handle first, then the check: a kill or
                                      // a deadline landing between the two is seen here, the
                                      // answer then released unread.
                                      registry.attachCancel(
                                        stmtId,
                                        answerStop(
                                          stmtId,
                                          limit,
                                          reader,
                                          closeOnce,
                                          closeAndDeregister
                                        )
                                      )
                                      if !registry.isRegistered(stmtId) then
                                        IO.blocking {
                                          QueryResults.disarm(reader)
                                          closeOnce()
                                        }.attempt *> IO {
                                          val f = stopped(stmtId, limit)
                                          maybeRecord(
                                            nodeId,
                                            latency,
                                            "permanent",
                                            Some(f.reason),
                                            split = split,
                                            ran = ran
                                          )
                                          Left(f)
                                        }
                                      else
                                        sessions.onStatement(connectionId, kind, nodeId)
                                        maybeRecord(
                                          nodeId,
                                          latency,
                                          "ok",
                                          None,
                                          split = split,
                                          ran = ran
                                        )
                                        // Closed by `executeGuarded` should a cancel drop it before
                                        // it leaves the router, disarmed first, as a kill does.
                                        handedOut.set(Some { () =>
                                          QueryResults.disarm(reader)
                                          closeAndDeregister()
                                        })
                                        IO.pure(
                                          Right(
                                            Routed(
                                              reader,
                                              closeAndDeregister,
                                              nodeId,
                                              latency,
                                              () => registry.deregister(stmtId)
                                            )
                                          )
                                        )

                                    case Right(NodeOutcome.Transient(m, latency, notSent)) =>
                                      registry.deregister(stmtId)
                                      maybeRecord(
                                        nodeId,
                                        latency,
                                        "transient",
                                        Some(m),
                                        split = split,
                                        ran = ran
                                      )
                                      if s.txOpen then
                                        // Only the client's own statement drops the transaction's
                                        // pin. A statement that records nothing fails alone and
                                        // keeps it: the manager's own read (`internal`: a
                                        // SUMMARIZE's columns, a computed location) and the
                                        // FlightSQL Prepare-time schema probe (FlightProducerImpl
                                        // runs it with recordExecution = false), whose statement
                                        // the client then executes on the pinned node, where it is
                                        // answered (Phase C review D-m7).
                                        if recordExecution then sessions.invalidatePin(connectionId)
                                        IO.pure(
                                          Left(
                                            RouterFailure
                                              .Unavailable(
                                                s"transient failure inside transaction: $m"
                                              )
                                          )
                                        )
                                      else if !notSent && !FlightSqlRouter.repeatable(
                                          kind,
                                          finalSql
                                        )
                                      then
                                        // It may have run (committed, for a write or a whole BEGIN
                                        // ... COMMIT batch) before its answer was lost: sending it
                                        // again could run it twice, so the client is told the
                                        // outcome is unknown.
                                        IO.pure(Left(FlightSqlRouter.outcomeUnknown(m)))
                                      else
                                        // Retry MUST send finalSql (CLS + RLS + metadata filter
                                        // applied): retrying the caller's text would return rows
                                        // the row policy should filter and catalog rows the
                                        // metadata filter should hide.
                                        retryOnce(
                                          connectionId,
                                          user,
                                          poolKey,
                                          kind,
                                          finalSql,
                                          clientSql = activeSql,
                                          exclude = nodeId,
                                          cause = m,
                                          send = send,
                                          principal = principal,
                                          recordLoad = recordExecution,
                                          internal = internal,
                                          prelude = prelude,
                                          patId = patId,
                                          excerptWithheld = excerptWithheld,
                                          recordOutcome = (n, l, st, e) =>
                                            maybeRecord(n, l, st, e, split = split, ran = ran),
                                          handOut = close => handedOut.set(Some(close)),
                                          limit = limit,
                                          deadline = deadline
                                        )

                                    case Right(NodeOutcome.Permanent(raw, latency)) =>
                                      registry.deregister(stmtId)
                                      val (unavailable, m) =
                                        readNodeError(nodeId, principal, raw, excerptWithheld)
                                      // The node's own refusal is a denial, journaled like the
                                      // gateway's.
                                      maybeRecord(
                                        nodeId,
                                        latency,
                                        nodeErrorStatus(m, unavailable),
                                        Some(m),
                                        split = split,
                                        ran = ran
                                      )
                                      IO.pure(
                                        Left(
                                          classifyPermanent(
                                            m,
                                            FlightSqlRouter.isMultiStatement(finalSql),
                                            unavailable
                                          )
                                        )
                                      )
                                  }
                            }
                            (decided, slot, entry) match
                              // Past its deadline once decided: the run starts nothing, and
                              // the send on one node answers it timed out, nothing sent.
                              case (Some(d), Some(_), Some(id))
                                  if d.decision == SplitDecision.Split && d.plan.nonEmpty &&
                                    registry.expireIfOverdue(id) =>
                                onNode(Some(d), None)
                              case (Some(d), Some(sl), Some(id))
                                  if d.decision == SplitDecision.Split && d.plan.nonEmpty =>
                                distributed(snap, node, sl, d, d.plan.get, finalSql, id).flatMap {
                                  case Right(answer)       => IO.pure(answer)
                                  case Left((reason, ran)) =>
                                    onNode(Some(d.copy(reason = reason)), ran)
                                }
                              case (other, _, _) => onNode(other, None)
                        }
                      } { case ((slot, entry, _), outcome) =>
                        IO(slot.foreach(_.abort())) *> entry.fold(IO.unit)(id =>
                          outcome match
                            case cats.effect.Outcome.Succeeded(answer) =>
                              answer.flatMap(a => IO.whenA(a.isLeft)(IO(registry.deregister(id))))
                            case _ => IO(registry.deregister(id))
                        )
                      }
          }

    val startedAtNanos = System.nanoTime()
    // Probes must not emit the module StatementExecuted event either.
    val answered =
      if recordExecution then
        resultIO.flatTap { r =>
          IO(
            events.emit(
              ManagerEvent.StatementExecuted(
                tenant = poolKey.tenant,
                tenantDb = poolKey.tenantDb,
                pool = poolKey.pool,
                kind = kind.toString,
                user = user,
                durationMs = (System.nanoTime() - startedAtNanos) / 1000000L,
                ok = r.isRight
              )
            )
          )
        }
      else resultIO
    // An answer a cancel dropped on its way out is closed (`handedOut`). Past this frame the answer
    // is the caller's: every step to it is a plain continuation.
    answered.onCancel(IO(handedOut.getAndSet(None).foreach(close => close())))

  /** Prepend `USE <dbName>.<schema>;` so unqualified and 2-part names resolve in the remote
    * session, where `schema` is the tenant-db's `defaultSchema` when set and its metastore
    * `schemaName` otherwise. It MUST differ from the catalog name (same-named catalog+schema is
    * ambiguous in DuckDB). The schema itself is pre-created by HealthProbe's first successful probe
    * per node. Skipped for a LONE USE / SET / txn control / ATTACH / DETACH so the operator can
    * escape the default.
    *
    * Never skipped for a multi-statement submission, whatever its first statement: the policy
    * rewriters qualified every bare name in it against that schema, and a node connection the
    * session keeps (a client transaction on the native front door, the embedded client's cached
    * session) may still carry an earlier lone `USE` or `SET search_path`. `BEGIN; SELECT * FROM t`
    * used to run there with no prelude and read whichever `t` that left current. Prepending is
    * harmless for such a batch: whatever its own statements select still runs after the prelude.
    *
    * One exception to "prepend": a submission opening with statements that END a transaction
    * (ROLLBACK / ABORT / COMMIT / END) gets the prelude right after that leading run instead,
    * spliced into the original text. Inside an aborted transaction DuckDB refuses every statement
    * but ROLLBACK, the prelude's `USE` included, so `USE ...; ROLLBACK; ...` failed and left the
    * session aborted. Those statements read no table and cannot move name resolution (a search path
    * is not transactional on DuckDB: it survives the ROLLBACK), so every statement that can read
    * still runs after the prelude. With nothing after the run there is nothing to resolve and the
    * text goes as is.
    */
  private def wrapWithDefaultSchema(
      state: Option[ai.starlake.quack.ondemand.PoolState],
      sql: String
  ): String =
    val trimmed        = sql.trim.toUpperCase(Locale.ROOT)
    lazy val fragments = SqlCommentStripper.splitStatements(sql)
    val endsTxFirst    = FlightSqlRouter.endsTransaction(sql)
    val skip           = (trimmed.startsWith("USE ") || trimmed.startsWith("SET ") ||
      trimmed.startsWith("BEGIN") || trimmed.startsWith("COMMIT") ||
      trimmed.startsWith("ROLLBACK") || trimmed.startsWith("ATTACH") ||
      trimmed.startsWith("DETACH")) && fragments.lengthCompare(2) < 0
    // The alias is `catalogAlias` when set (branch catalogs attach under their parent's alias),
    // else `dbName`: see TenantDb.catalogAlias.
    state match
      case Some(st) if !skip =>
        FlightSqlRouter.usePath(st) match
          case Some(path) =>
            val use = s"USE $path;"
            if endsTxFirst then
              // Splice into the ORIGINAL text at the start of the first statement that does not
              // end a transaction (just past its separating `;`), so what reaches the node is
              // byte for byte what the gateway read, plus the USE.
              SqlCommentStripper
                .statementSpans(sql)
                .find((from, until) =>
                  !FlightSqlRouter.endsTransaction(sql.substring(from, until))
                ) match
                case None            => sql
                case Some((from, _)) => s"${sql.substring(0, from)} $use${sql.substring(from)}"
            else s"$use $sql"
          case None => sql
      case Some(st) if trimmed.startsWith("USE ") =>
        FlightSqlRouter
          .qualifyBareUse(Option(TenantDb.catalogAlias(st.metastore)).filter(_.nonEmpty), sql)
      case _ => sql

  /** Resolve the routing snapshot, waking a suspended (never a disabled) pool first: fire
    * resumePool then poll for a routable node eligible for `kind` that answers a statement
    * ([[ai.starlake.quack.edge.adapter.QuackHttpAdapter.answers]]: a respawned node is routable
    * once this replica's health probe checked it, and the hold asks it again so that the waking
    * statement goes to a node that answers now), until resumeHoldTimeout has passed on the
    * monotonic clock (the probes' own time counts against it); expiry yields the retryable "pool is
    * resuming" UNAVAILABLE. The eligible nodes are probed at once, and the snapshot handed to the
    * router holds only those that answered: a node still starting would otherwise be picked and
    * fail its connect. resumePool errors are swallowed (.attempt): reconcile retries the spawn and
    * the poll either sees a node or times out. All but one: a pool no node of its database could
    * serve (local files off, a local data path) stays suspended and nothing retries, so it is
    * answered [[FlightSqlRouter.CannotWakeLocalFilesOff]] at once. With `wake` false (the OPA dry
    * run) a suspended pool is answered [[FlightSqlRouter.PoolNotWoken]] instead.
    *
    * A pool that is not suspended waits too, while no node can take a statement of `kind` and one
    * that could is out of routing only until this replica's health probe checks it
    * ([[FlightSqlRouter.awaitsFirstCheck]]): a node just started, adopted or restarted elsewhere,
    * or every node while the manager starts. The probe checks such a node within a fraction of a
    * second, so the statement waits for that rather than fail; the wait polls every
    * resumePollInterval and ends at resumeHoldTimeout, and either way the snapshot then goes to the
    * router, which answers as it would have. A statement `pinIn` names a node for never waits:
    * [[Router.pick]] sends it there whatever the other nodes' state (a transaction's pin, whose
    * node takes it at capacity too, or a usable soft pin).
    */
  private def answers(n: ai.starlake.quack.model.RunningNode): IO[Boolean] =
    nodeAnswers.fold(adapter.answers(n, readinessTimeout))(_(n))

  /** Every node's readiness check at once, each waited for at most [[readinessTimeout]] and never
    * past `deadline`. The check is a blocking node call that cancellation cannot interrupt, so it
    * runs on a fiber of its own and the round stops waiting for it rather than cancelling it: one
    * hung node then costs a round its bound, not the whole hold. A late answer is dropped, which
    * holds nothing ([[QuackHttpAdapter.answers]] closes its own result). A check left behind ends
    * by itself: each request it sends is bounded by [[readinessTimeout]] too, so on a node that
    * never answers it closes what it opened rather than keep a thread and a node connection for as
    * long as the node hangs.
    */
  private def answering(
      nodes: List[ai.starlake.quack.model.RunningNode],
      deadline: FiniteDuration
  ): IO[List[(ai.starlake.quack.model.RunningNode, Boolean)]] =
    IO.monotonic.flatMap { now =>
      val wait = readinessTimeout.min((deadline - now).max(Duration.Zero))
      nodes.parTraverse { n =>
        answers(n).start
          .flatMap(_.joinWith(IO.pure(false)).timeoutTo(wait, IO.pure(false)))
          .map(n -> _)
      }
    }

  /** How long a hold of [[resolveSnapshot]] may last: [[resumeHoldTimeout]], or what is left of the
    * statement's time when that ends first (true then).
    */
  private def holdFor(deadline: Option[java.time.Instant]): (FiniteDuration, Boolean) =
    deadline.map(d =>
      math.max(0L, java.time.Duration.between(java.time.Instant.now(), d).toNanos).nanos
    ) match
      case Some(left) if left < resumeHoldTimeout => (left, true)
      case _                                      => (resumeHoldTimeout, false)

  /** The pool's snapshot for a statement, after the holds a statement may wait in (a suspended
    * pool's wake, a node's first check), none past the statement's `deadline`: a wake still under
    * way then answers [[RouterFailure.TimedOut]] with `limit`'s text, as nothing was sent.
    */
  private def resolveSnapshot(
      poolKey: PoolKey,
      kind: StatementKind,
      wake: Boolean,
      pinIn: PoolSnapshot => Option[String],
      deadline: Option[java.time.Instant],
      limit: Option[FiniteDuration]
  ): IO[Either[RouterFailure, PoolSnapshot]] =
    supervisor.get(poolKey) match
      case None => IO.pure(Left(RouterFailure.NotFound(s"pool not found: $poolKey")))
      case Some(st) if st.suspended && !st.disabled && !wake =>
        IO.pure(Left(RouterFailure.Unavailable(FlightSqlRouter.PoolNotWoken)))
      case Some(st) if st.suspended && !st.disabled =>
        val (hold, statementEnds) = holdFor(deadline)
        // IO.defer is load-bearing: without it the snapshot check (and the recursive
        // poll construction) would run eagerly, BEFORE resumePool executes, and the
        // whole chain would pre-resolve to the timeout against the still-empty pool.
        def poll(deadline: FiniteDuration): IO[Either[RouterFailure, PoolSnapshot]] =
          IO.defer {
            supervisor.snapshot(poolKey) match
              case Some(snap) =>
                val routable = snap.nodes.filter(n => snap.loadOf(n.nodeId).routable)
                val roles    = RoleMatcher.fallback(kind, routable.map(_.role).toSet)
                answering(routable.filter(n => roles.contains(n.role)), deadline)
                  .flatMap { probed =>
                    val answering = probed.collect { case (n, true) => n }
                    if answering.nonEmpty then IO.pure(Right(snap.copy(nodes = answering)))
                    else retry(deadline)
                  }
              case None => retry(deadline)
          }
        def retry(deadline: FiniteDuration): IO[Either[RouterFailure, PoolSnapshot]] =
          IO.monotonic.flatMap { now =>
            if now >= deadline then
              IO.pure(
                Left(
                  if statementEnds then
                    RouterFailure.TimedOut(FlightSqlRouter.timedOutReason(limit))
                  else RouterFailure.Unavailable("pool is resuming, retry shortly")
                )
              )
            else IO.sleep(resumePollInterval.min(deadline - now)) *> poll(deadline)
          }
        supervisor.resumePool(poolKey, "query").attempt.flatMap {
          case Right(Left(SupervisorError.LocalFilesOff(_))) =>
            IO.pure(Left(RouterFailure.BadRequest(FlightSqlRouter.CannotWakeLocalFilesOff)))
          case Right(Left(SupervisorError.AzureAccountRequired(_))) =>
            IO.pure(Left(RouterFailure.BadRequest(FlightSqlRouter.CannotWakeAzureAccount)))
          case _ => IO.monotonic.flatMap(now => poll(now + hold))
        }
      case Some(_) =>
        def checked(deadline: FiniteDuration): IO[Either[RouterFailure, PoolSnapshot]] =
          IO.defer {
            supervisor.snapshot(poolKey) match
              case None => IO.pure(Left(RouterFailure.NotFound(s"pool not found: $poolKey")))
              case Some(snap)
                  if pinIn(snap).isEmpty && FlightSqlRouter.awaitsFirstCheck(snap, kind) =>
                IO.monotonic.flatMap { now =>
                  if now >= deadline then IO.pure(Right(snap))
                  else IO.sleep(resumePollInterval.min(deadline - now)) *> checked(deadline)
                }
              case Some(snap) => IO.pure(Right(snap))
          }
        // Past the statement's deadline it routes as it would without the hold, and is then
        // refused unsent (stoppable).
        IO.monotonic.flatMap(now => checked(now + holdFor(deadline)._1))

  /** Whether `sql` is a lone read ([[FlightSqlRouter.repeatable]]): the statements that the edge
    * stops on their node when their client goes away ([[ClientGoneWatch]]).
    */
  def isLoneRead(sql: String): Boolean =
    FlightSqlRouter.repeatable(classifier.classify(sql), sql)

  /** One more try of a statement that failed in transport, on another node (never inside a client
    * transaction). Mirrors the primary path: `sql` (the fully rewritten statement) runs, the kill
    * registry shows `clientSql` (the caller's text, a system statement's values masked), the entry
    * is registered before the send so a kill reaches the retry from its first wire byte, and the
    * manager's own reads (`internal`) are registered too, a kill while one runs stopping the
    * statement that would use its value. `cause` is what failed the first try: with no other node
    * to take it, the answer says so beside the fact, never the fact alone.
    */
  private def retryOnce[A](
      connectionId: String,
      user: String,
      poolKey: PoolKey,
      kind: StatementKind,
      sql: String,
      clientSql: String,
      exclude: String,
      cause: String,
      send: FlightSqlRouter.NodeSend[A],
      principal: NodePrincipal,
      recordLoad: Boolean,
      internal: Boolean,
      prelude: Option[String],
      patId: Option[String],
      excerptWithheld: Boolean,
      recordOutcome: (String, Long, String, Option[String]) => Unit,
      // Takes the close of the answer the retry node built, as the first try's `handedOut.set`
      // does, so a cancel dropping that answer on its way out of the router closes it. Its caller
      // never had the answer, so a stamped write's is disarmed first: no COMMIT.
      handOut: (() => Unit) => Unit,
      // The statement's time limit, for its answer's text, and its deadline, which the retry's
      // entry holds: a retry gets no time of its own.
      limit: Option[FiniteDuration],
      deadline: Option[java.time.Instant]
  ): IO[Either[RouterFailure, Routed[A]]] =
    supervisor.snapshot(poolKey) match
      case None          => IO.pure(Left(RouterFailure.NotFound(s"pool not found: $poolKey")))
      case Some(snapAll) =>
        val snap = snapAll.copy(nodes = snapAll.nodes.filterNot(_.nodeId == exclude))
        Router.pick(snap, kind, pinned = None) match
          case RoutingDecision.Use(nodeId) =>
            snap.nodes.find(_.nodeId == nodeId) match
              case Some(n) =>
                val wrapped = wrapWithDefaultSchema(supervisor.get(poolKey), sql)
                // As on the first try: always registered, listed as the first try was, under the
                // statement's own deadline, which the first try's time counts against
                // (GHSA-5px6-7m8w-p99q).
                val stmtId = registry.register(
                  user,
                  poolKey.tenant,
                  poolKey.pool,
                  nodeId,
                  clientSql,
                  patId,
                  deadline = deadline,
                  listed = recordLoad || internal
                )
                val t0 = System.nanoTime()
                stoppable(stmtId, limit, handOut)(stop =>
                  send(n, wrapped, prelude, recordLoad, principal, stop)
                )
                  .onCancel(IO(registry.deregister(stmtId)))
                  .map {
                    case Left(stoppedAs) =>
                      // Killed or past its limit while the retry node ran it, as on the first try.
                      recordOutcome(
                        nodeId,
                        (System.nanoTime() - t0) / 1_000_000L,
                        "permanent",
                        Some(stoppedAs.reason)
                      )
                      Left(stoppedAs)
                    case Right(NodeOutcome.Ok(reader, latency, close)) =>
                      val closedOnce = new java.util.concurrent.atomic.AtomicBoolean(false)
                      val closeOnce: () => Unit =
                        () => if closedOnce.compareAndSet(false, true) then close()
                      val closeAndDeregister: () => Unit = () => {
                        registry.deregister(stmtId)
                        closeOnce()
                      }
                      // As on the primary path: a kill sends no COMMIT and ends the reader with
                      // the stop, and the handle goes first.
                      registry.attachCancel(
                        stmtId,
                        answerStop(stmtId, limit, reader, closeOnce, closeAndDeregister)
                      )
                      if !registry.isRegistered(stmtId) then
                        try
                          QueryResults.disarm(reader)
                          closeOnce()
                        catch case scala.util.control.NonFatal(_) => ()
                        val f = stopped(stmtId, limit)
                        recordOutcome(nodeId, latency, "permanent", Some(f.reason))
                        Left(f)
                      else
                        // Pin the session on the retry node: a BEGIN that retried onto node B
                        // must have its COMMIT land there too, not be re-routed by load.
                        sessions.onStatement(connectionId, kind, nodeId)
                        handOut { () => QueryResults.disarm(reader); closeAndDeregister() }
                        Right(
                          Routed(
                            reader,
                            closeAndDeregister,
                            nodeId,
                            latency,
                            () => registry.deregister(stmtId)
                          )
                        )
                    case Right(NodeOutcome.Transient(m, _, notSent)) =>
                      registry.deregister(stmtId)
                      if notSent || FlightSqlRouter.repeatable(kind, sql) then
                        Left(RouterFailure.Unavailable(s"retry failed (transient): $m"))
                      else Left(FlightSqlRouter.outcomeUnknown(s"retry failed (transient): $m"))
                    case Right(NodeOutcome.Permanent(raw, latency)) =>
                      registry.deregister(stmtId)
                      val (unavailable, m) = readNodeError(nodeId, principal, raw, excerptWithheld)
                      // Booked against the node that answered, as on the first try: a refusal on
                      // the retry node is a denial too.
                      recordOutcome(nodeId, latency, nodeErrorStatus(m, unavailable), Some(m))
                      Left(
                        classifyPermanent(
                          m,
                          FlightSqlRouter.isMultiStatement(sql),
                          unavailable,
                          context = "retry failed: "
                        )
                      )
                  }
              case None =>
                IO.pure(Left(RouterFailure.Unavailable(noFallback(cause))))
          case _ =>
            IO.pure(Left(RouterFailure.Unavailable(noFallback(cause))))

  /** Why a retry found nowhere to go: the transient failure of the first try is named. */
  private def noFallback(cause: String): String =
    s"no fallback node available after a transient failure: $cause"

  /** Whether `message`, node `nodeId`'s error for a statement of `principal`, is its refusal for a
    * decision it could not get: [[FlightSqlRouter.NodeAuthzUnavailable]] in a shape the node raises
    * it ([[FlightSqlRouter.claimsNodeAuthzUnavailable]]) AND the marker qod-node computed for this
    * statement's handle under this node's key ([[QuackHttpAdapter.marksUnavailable]]). The words
    * alone are not enough: a refusal that echoes a user's text (a file location) can spell them,
    * and would keep a denial out of the audit.
    */
  private def nodeAuthzUnavailable(
      nodeId: String,
      principal: NodePrincipal,
      message: String
  ): Boolean =
    FlightSqlRouter.claimsNodeAuthzUnavailable(message) &&
      adapter.marksUnavailable(nodeId, principal, message)

  /** Node `nodeId`'s permanent error `raw` for a statement of `principal`, read once for both the
    * first try and the retry: whether it is a verified "authorization unavailable"
    * ([[nodeAuthzUnavailable]]), and the text the history records and the client reads: without its
    * markers when it is, and without DuckDB's excerpt of the statement when `excerptWithheld` (a
    * principal with column or row policies, whose statement the gateway rewrote:
    * [[ai.starlake.quack.edge.policy.StatementExcerpt]]).
    */
  private def readNodeError(
      nodeId: String,
      principal: NodePrincipal,
      raw: String,
      excerptWithheld: Boolean
  ): (Boolean, String) =
    val unavailable = nodeAuthzUnavailable(nodeId, principal, raw)
    val text        = if unavailable then NodeHandles.withoutUnavailableMarkers(raw) else raw
    (unavailable, ai.starlake.quack.edge.policy.StatementExcerpt.shownTo(excerptWithheld, text))

  /** The history status of a node's permanent error: `denied` for its refusal, `permanent` else. */
  private def nodeErrorStatus(message: String, unavailable: Boolean): String =
    if FlightSqlRouter.isNodeRefusal(message, unavailable) then "denied" else "permanent"

  /** Map a permanent DuckDB error to a typed failure: the node's refusal for a decision it could
    * not get (`unavailable`, [[nodeAuthzUnavailable]]: the replica is down or slow) becomes
    * Unavailable, which the client may retry, for a single-statement submission only: in a batch
    * (`multiStatement`) the statements before the refused one may have run, each autocommitting,
    * and a retry would run them twice (Phase C review D-m5), so the batch gets a BadRequest saying
    * so ([[FlightSqlRouter.BatchNotRetried]]); any other refusal of the node's
    * ([[FlightSqlRouter.isNodeRefusal]]) becomes AccessDenied; missing-object errors become
    * NotFound; the rest BadRequest. The "permanent failure:" prefix is preserved for operators on
    * the last two. `context` (the retry's "retry failed: ") goes into the reason after the prefix,
    * never into the node's message the checks read: they match that message's start.
    */
  private def classifyPermanent(
      message: String,
      multiStatement: Boolean,
      unavailable: Boolean,
      context: String = ""
  ): RouterFailure =
    val lower    = message.toLowerCase(Locale.ROOT)
    val notFound = lower.contains("does not exist") || lower.contains("not found") ||
      (lower.contains("catalog error") && lower.contains("does not"))
    val full = s"permanent failure: $context$message"
    if unavailable then
      if multiStatement then RouterFailure.BadRequest(s"$full (${FlightSqlRouter.BatchNotRetried})")
      else RouterFailure.Unavailable(full)
    else if FlightSqlRouter.isNodeRefusal(message, unavailable) then
      RouterFailure.AccessDenied(s"access denied: $context$message")
    else if notFound then RouterFailure.NotFound(full)
    else RouterFailure.BadRequest(full)

object FlightSqlRouter:

  private val log = org.slf4j.LoggerFactory.getLogger(classOf[FlightSqlRouter])

  /** `text` as one log line: every control character, line breaks and tabs included, shown as `?`,
    * so text a caller wrote (a refusal can quote it) cannot start a line of its own in the log.
    */
  private[edge] def oneLogLine(text: String): String =
    text.map(c => if c.isControl then '?' else c)

  /** Whether no node of `snap` can take a statement of `kind` now, under [[Router.pick]]'s own
    * rules (role and capacity, [[Router.eligible]]), and one that could is out of routing only
    * until this replica's health probe checks it ([[ai.starlake.quack.route.NodeLoad.awaitsCheck]],
    * neither draining nor quarantined): the router's wait for a first check (`resolveSnapshot`). So
    * a statement waits when every checked node is at capacity and a node awaiting its check has
    * room, rather than be refused at once.
    */
  private[edge] def awaitsFirstCheck(snap: PoolSnapshot, kind: StatementKind): Boolean =
    val routable = snap.nodes.filter(n => snap.loadOf(n.nodeId).routable)
    def waiting  = snap.nodes.filter { n =>
      val l = snap.loadOf(n.nodeId)
      l.awaitsCheck && !l.draining && !l.quarantined
    }
    Router.eligible(snap, kind, routable).isEmpty && {
      val w = waiting
      w.nonEmpty && Router.eligible(snap, kind, routable ++ w).exists(w.contains)
    }

  /** `UNDROP TABLE` inside a client transaction (review M5): refused on both doors, since its
    * recovery commits on a connection of its own and the client's ROLLBACK would not undo it.
    */
  /** The transaction statements of one request on a front door whose requests share no node
    * connection: whether it holds any (`present`), and why it cannot run (`refusal`) when they do
    * not pair up within it.
    */
  final case class TransactionControl(present: Boolean, refusal: Option[RouterFailure])

  /** Reads `sql`'s statements, split as DuckDB's lexer splits them and each classified by
    * `classify`, for BEGIN / START and COMMIT / END / ROLLBACK / ABORT (the classifier's buckets).
    * A request that ends with a transaction open, or that commits or rolls back with none open, is
    * refused: the next request would run on another connection, outside it.
    */
  def transactionControl(sql: String, classify: String => StatementKind): TransactionControl =
    val kinds = SqlCommentStripper
      .splitStatements(sql)
      .map(classify)
      .filter(k =>
        k == StatementKind.Begin || k == StatementKind.Commit || k == StatementKind.Rollback
      )
    val (open, strayEnd) = kinds.foldLeft((false, false)) { case ((open, stray), k) =>
      if k == StatementKind.Begin then (true, stray) else (false, stray || !open)
    }
    val why =
      if strayEnd then Some("it ends a transaction it did not open")
      else if open then Some("it opens a transaction it does not end")
      else None
    TransactionControl(kinds.nonEmpty, why.map(w => RouterFailure.BadRequest(crossRequestTx(w))))

  private def crossRequestTx(why: String): String =
    s"transaction refused: $why. Each FlightSQL request runs on a node connection of its own, " +
      "so a transaction cannot span requests: send BEGIN, its statements and COMMIT (or " +
      "ROLLBACK) as one request, or use the native Quack front door (ATTACH 'quack:<host>:9494') " +
      "for an interactive transaction"

  val UndropInTransaction: RouterFailure = RouterFailure.BadRequest(
    "UNDROP TABLE cannot run inside a transaction: its recovery commits on its own; COMMIT or " +
      "ROLLBACK first"
  )

  /** How qod-node words a statement it refused because no verdict could be had (the decision
    * replica unreachable, slow or answering 503): retryable, unlike every other node refusal. The
    * node ends that refusal with a marker bound to the statement's handle nonce and the node's key
    * (`NodeHandles.unavailableMarker`), and the router honors the words only with a marker minted
    * for that statement (`NodeKeys.marksUnavailable`); anything else that reads so is a denial.
    */
  val NodeAuthzUnavailable: String = "QoD: authorization unavailable, retry"

  /** Whether a node's error `message` starts as that refusal, in the exact shapes the node raises
    * it: a statement's (DuckDB's PermissionException) or the parse screen's (quack's authorization
    * callback wrapping it). Never enough alone: a node refusal that echoes a user's text right
    * after `QoD: ` (a file location) starts the same way, so the router also requires the
    * statement's marker (the router's `nodeAuthzUnavailable`). A user's own text that quotes the
    * words elsewhere (error('...'), an identifier echoed in a catalog error) does not start so.
    */
  def claimsNodeAuthzUnavailable(message: String): Boolean =
    NodeAuthzUnavailablePrefixes.exists(message.startsWith)

  private val NodeAuthzUnavailablePrefixes: List[String] = List(
    s"Permission Error: $NodeAuthzUnavailable",
    s"Invalid Input Error: Authorization callback failed: Permission Error: $NodeAuthzUnavailable"
  )

  /** Why a batch's "authorization unavailable" refusal is not marked retryable. */
  val BatchNotRetried: String =
    "not retryable as a whole: the statements before the refused one may have run"

  /** Whether `sql` holds more than one statement, split as DuckDB's lexer splits it. */
  def isMultiStatement(sql: String): Boolean =
    SqlCommentStripper.splitStatements(sql).lengthCompare(1) > 0

  /** Whether `sql` may be sent again after a transport failure that may have come once it ran: a
    * lone read (`kind` Select, which an executing EXPLAIN of a write or a data-modifying CTE never
    * is). A write, DDL, transaction control, `Other` (CALL, SET, ...) or any batch may have
    * committed before its answer was lost; only a failure that is `notSent` retries those
    * ([[ai.starlake.quack.edge.adapter.QuackError.Transient]]). Residual: a read calling `nextval`
    * advances its sequence on both runs.
    */
  def repeatable(kind: StatementKind, sql: String): Boolean =
    kind == StatementKind.Select && !isMultiStatement(sql)

  /** The answer to a statement whose node connection failed after it was sent, when it is not safe
    * to repeat ([[repeatable]]): INTERNAL rather than UNAVAILABLE, which clients retry on their
    * own.
    */
  def outcomeUnknown(cause: String): RouterFailure =
    RouterFailure.Internal(
      s"the statement's outcome is unknown: its node connection failed after it was sent " +
        s"($cause); it may have run, check the data before retrying"
    )

  /** Whether a node's error `message` is its authorization refusal: `QoD: ` right after DuckDB's
    * Permission Error, in a statement's or the parse screen's shape, unless the router verified it
    * as [[NodeAuthzUnavailable]] for this statement (`verifiedUnavailable`: its words and the
    * statement's marker). The node decided the principal may not run the statement, so the router
    * books it as a denial, like the gateway's own refusals; so is the unavailable form without a
    * verified marker (a forged one, a replayed one, an older node's). A user's text quoting the
    * words (error('QoD: ...'), an identifier echoed in a catalog error) stays a permanent failure.
    */
  def isNodeRefusal(message: String, verifiedUnavailable: Boolean): Boolean =
    !verifiedUnavailable && NodeRefusalPrefixes.exists(message.startsWith)

  private val NodeRefusalPrefixes: List[String] = List(
    "Permission Error: QoD: ",
    "Invalid Input Error: Authorization callback failed: Permission Error: QoD: "
  )

  /** The target of the USE prelude [[wrapWithDefaultSchema]] sends before a pool's statements,
    * `<alias>.<schema>`, or None when it sends none (no catalog alias). Every session handle for
    * the pool carries it as its `path` (NodeKeys), and the node judges secure views against it
    * (CONTRACT Addendum 4 item 22), so both read it here.
    *
    * It is the one place a pool's unqualified names are resolved: the policy rewriters, the
    * protected-write guard, the metadata filter and [[RefusedForms]] read it through
    * [[nameDefaults]] / [[sessionPath]], so they cannot qualify a name with another catalog or
    * schema than the node resolves it in. The catalog is the database's catalog alias
    * (`TenantDb.catalogAlias`: `catalogAlias`, else `dbName`, which `effectiveMetastoreFor` fills
    * with the database's name, or `memory` for kind=memory), never the tenant-db's
    * `defaultDatabase`, which may only name that catalog: `TenantDb.defaultDatabaseError` refuses
    * any other value on every write, and a stored one is ignored (`DefaultDatabaseReport`).
    *
    * The tenant-db's own `defaultSchema` wins over the metastore's `schemaName`, for the same
    * reason (issue #112): reading a different field here made the gateway qualify unqualified refs
    * against `defaultSchema` while the engine ran `USE <db>.<schemaName>`. With the demo's settings
    * (defaultSchema=tpch1, schemaName=main) a native `quack:` client pushing down a schema-relative
    * name could not resolve it, and where two schemas hold a same-named table the policies matched
    * one table while the engine read the other.
    */
  def usePath(st: ai.starlake.quack.ondemand.PoolState): Option[String] =
    sessionPath(st).map(p => s"${useIdentifier(p.catalog)}.${useIdentifier(p.schema)}")

  /** A plain name as it is, so the prelude's text stays what nodes and handles have always read;
    * anything else, which only a row stored before `TenantDb.validateSafety` checked its defaults
    * can hold, quoted: it can then name a schema, and can never be read as more SQL.
    */
  private def useIdentifier(name: String): String =
    if ai.starlake.quack.model.Names.isValid(name) then name
    else ai.starlake.quack.model.SqlLiterals.duckdbIdent(name)

  /** [[sessionPath]] as the policy steps' default catalog and schema (`defaultsOf`): what an
    * unqualified table name is qualified with, both None for a pool with no session path (the
    * prelude sends no USE then, and a policy matches only a name the statement qualifies).
    */
  def nameDefaults(
      st: Option[ai.starlake.quack.ondemand.PoolState]
  ): (Option[String], Option[String]) =
    st.flatMap(sessionPath) match
      case Some(p) => (Some(p.catalog), Some(p.schema))
      case None    => (None, None)

  /** [[usePath]] as its catalog and schema: the session's current catalog and schema for every
    * statement of the pool, which a refused form is qualified with ([[RefusedForms]]).
    */
  def sessionPath(st: ai.starlake.quack.ondemand.PoolState): Option[RefusedForms.SessionPath] =
    Option(TenantDb.catalogAlias(st.metastore)).filter(_.nonEmpty).map { db =>
      RefusedForms.SessionPath(db, defaultSchemaOf(st))
    }

  private def defaultSchemaOf(st: ai.starlake.quack.ondemand.PoolState): String =
    st.defaultSchema
      .filter(_.nonEmpty)
      .orElse(st.metastore.get("schemaName").filter(_.nonEmpty))
      .getOrElse("main")

  /** Whether the statements of `effectiveSet`'s principal get Task 19's rewrites: a tenant
    * principal's, never a superuser's (its statement runs as written), the system principal's, or a
    * statement no principal is bound for (which the node refuses).
    */
  def rewritable(effectiveSet: Option[EffectiveSet]): Boolean =
    effectiveSet.exists(e => e.user.tenant.nonEmpty && !e.system)

  /** Ends the client's transaction on the front door's node connection, answering `answer` to the
    * statement and every later one until ROLLBACK (QuackFrontDoor's `abortTx`).
    */
  type TransactionFence = String => IO[Unit]

  /** The fence's answer when the transaction's pinned node has left the pool: the node, and the
    * transaction with it, are gone.
    */
  val PinLostAnswer: String =
    "transaction aborted: the transaction's node left the pool; ROLLBACK to continue"

  /** The answer to a COMMIT in that state: the fence lifts with it (DuckDB ends a transaction whose
    * COMMIT fails), so it gives no ROLLBACK advice, only that nothing was committed.
    */
  val PinLostCommitAnswer: String =
    "transaction aborted: the transaction's node left the pool; nothing was committed"

  /** Why a statement the manager ran for the client ([[readBack]]) failed when it was killed while
    * the node ran it: the client's statement then stops there.
    */
  val KilledReason: String = "access denied: the statement was killed"

  /** A distributed run on its statement's history row: `engine` when its final stage answered or
    * the statement was killed during it or before its rerun, `engine_rerun` when it ended before
    * the first byte and the statement reran on one node (decision 12), with its stage count and
    * tasks when `shapeShown` ([[EngineRun.shapeShown]]: not for a principal holding column or row
    * policies, whose row keeps the run mode and the compute time only). `reason`: why it ended
    * without an answer, if it did; an `engine` row records it as the statement's split reason
    * (decision 11), a rerun's records the decision's.
    */
  final case class SplitRan(
      runMode: String,
      record: SplitRecord,
      reason: Option[String],
      shapeShown: Boolean
  )

  /** What a statement's distributed run answers the router: the run's answer (Right), or why the
    * statement runs on one node and the run it reruns after, if any (Left).
    */
  type SplitAnswer[A] = Either[(String, Option[SplitRan]), Either[RouterFailure, Routed[A]]]

  /** Why a statement that may not wake its pool (the OPA dry run, decision 25) was not run: the
    * pool is suspended.
    */
  val PoolNotWoken: String = "pool is suspended; a dry run never wakes it"

  /** What a statement reads when it would wake a pool no node of its database could serve: it holds
    * for nothing, as only an operator ends this. Any user of the pool reads it, so it names no
    * path.
    */
  val CannotWakeLocalFilesOff: String =
    "this pool cannot wake: its database's data path is on the local file system, and " +
      s"${ai.starlake.quack.NodeFilesConfig.AllowLocalEnv}=false turns local files off on every " +
      "node. An administrator can move its data to object storage or unset the setting"

  /** [[CannotWakeLocalFilesOff]] for a database whose Azure data path no node could sign: the
    * credential chain is on with no storage account and the path names none.
    */
  val CannotWakeAzureAccount: String =
    "this pool cannot wake: its database's Azure data path names no storage account and " +
      s"${ai.starlake.quack.ondemand.runtime.AzureCredentialChain.ChainEnv} is set with no " +
      s"${ai.starlake.quack.ondemand.runtime.AzureCredentialChain.AccountEnv}. An administrator " +
      "can set the account or use a fully qualified data path"

  /** Why a dry run for a superuser, the system or no principal was refused: a node admits the first
    * two without asking the decision endpoint, so the statement would run.
    */
  val DryRunPrincipalRequired: String =
    "access denied: a dry run runs only for a tenant user"

  /** The refusal of a dry run whose principal is not a tenant user (an access denial: the statement
    * form of the dry run answers it `refused_before_opa`).
    */
  private[edge] def dryRunRefused: RouterFailure =
    RouterFailure.AccessDenied(DryRunPrincipalRequired)

  /** Whether a dry run may run for `effectiveSet`: a tenant user, never a superuser (no tenant),
    * the system caller or no principal, whose statements no decide context binds.
    */
  def dryRunnable(effectiveSet: Option[EffectiveSet]): Boolean =
    effectiveSet.exists(e => e.user.tenant.nonEmpty && !e.system)

  /** Why a computed file location got no literal: its evaluation failed (`Evaluation`, the
    * gateway's or the node's answer), or the value it yielded is no location (`Rejected`).
    */
  enum LocationFailure:
    case Evaluation(failure: RouterFailure)
    case Rejected(reason: String)

  /** `failure`, an evaluation's, as the answer to the client's statement (CONTRACT Addendum 4 item
    * 25): of the same kind, its reason prefixed, since the client did not write the evaluated SQL.
    */
  def computingLocation(failure: RouterFailure): RouterFailure =
    withReason(failure, s"computing the file location: ${failure.reason}")

  /** `failure` of the same kind, its reason `reason`. */
  def withReason(failure: RouterFailure, reason: String): RouterFailure =
    if reason == failure.reason then failure
    else
      failure match
        case RouterFailure.AccessDenied(_)  => RouterFailure.AccessDenied(reason)
        case RouterFailure.NotFound(_)      => RouterFailure.NotFound(reason)
        case RouterFailure.BadRequest(_)    => RouterFailure.BadRequest(reason)
        case RouterFailure.Unavailable(_)   => RouterFailure.Unavailable(reason)
        case RouterFailure.Internal(_)      => RouterFailure.Internal(reason)
        case RouterFailure.AlreadyExists(_) => RouterFailure.AlreadyExists(reason)
        case RouterFailure.TimedOut(_)      => RouterFailure.TimedOut(reason)

  /** The history status of a failure answered before any node ran the statement. */
  def failureStatus(failure: RouterFailure): String = failure match
    case RouterFailure.AccessDenied(_) => "denied"
    case RouterFailure.Unavailable(_)  => "transient"
    case _                             => "permanent"

  /** How long a statement may run on a node (GHSA-5px6-7m8w-p99q): the least of its pool's limit
    * and its caller's. The pool's is `Pool.statementTimeoutSec` (absent takes `global`,
    * `QOD_STATEMENT_TIMEOUT_SEC`; 0 is none), and does not bind the system principal, the manager's
    * own work, which bounds itself (a restore's `restoreTimeoutSec`, maintenance's run timeout). A
    * pool's limit a tenant admin set (`poolSetBySuperuser` false) never runs past `global` as it
    * stands now, and never means none: lowering the manager's limit lowers it. The caller's is what
    * its front door bounds it by (a token's `stmtTimeoutMs`, the REST data edge's statement bound),
    * and binds every principal. None is no limit.
    */
  def statementLimit(
      system: Boolean,
      poolSec: Option[Int],
      global: Option[FiniteDuration],
      caller: Option[FiniteDuration],
      poolSetBySuperuser: Boolean
  ): Option[FiniteDuration] =
    val pool =
      if system then None
      else
        poolSec match
          case Some(sec) if poolSetBySuperuser => Option.when(sec > 0)(sec.seconds)
          case Some(sec) if sec > 0            => (sec.seconds :: global.toList).minOption
          case _                               => global
    (pool.toList ++ caller.filter(_ > Duration.Zero).toList).minOption

  /** What a statement stopped past its time limit answers ([[RouterFailure.TimedOut]]). */
  def timedOutReason(limit: Option[FiniteDuration]): String =
    val of = limit.fold("")(l => s" of ${l.toSeconds} s")
    s"statement timed out: it ran past its time limit$of and was stopped"

  /** Whether `failure` says the statement was stopped (killed, or past its time limit): nothing
    * more runs for it.
    */
  def stoppedFailure(failure: RouterFailure): Boolean = failure match
    case RouterFailure.TimedOut(_)       => true
    case RouterFailure.AccessDenied(why) => why == KilledReason
    case _                               => false

  /** SUMMARIZE's columns from the rows of its DESCRIBE rewrite (`column_name`, `column_type`
    * first), or None when a row is not two VARCHARs or there is none.
    */
  def summarizeColumns(rows: NodeRows): Option[List[(String, String)]] =
    val cols = rows.rows.map {
      case NodeValue.Text(name) :: NodeValue.Text(tpe) :: _ => Some((name, tpe))
      case _                                                => None
    }
    Option.when(cols.nonEmpty && cols.forall(_.isDefined))(cols.flatten)

  /** Audit-detail keys QoD writes itself on the routed path; a statement's `detail` can never set
    * them.
    */
  val ReservedAuditKeys: Set[String] = Set("sql", "denied", "reason", "durationMs")

  /** Why `sql` may not run for a principal whose catalog reads the edge metadata filter narrows
    * (`narrowed`, [[ai.starlake.quack.edge.meta.MetadataFilterRewriter.narrows]]), or None. The
    * filter rewrites SELECTs and SHOW TABLES; it cannot read a COPY, and qod-node narrows nothing
    * (spec Section 12 item 6), so a COPY could carry a listing the filter would have narrowed to a
    * file the principal may write. Refused:
    *   - any COPY the gateway cannot read as the one statement of the submission
    *     ([[ai.starlake.quack.edge.sql.FileLocations.unreadCopy]]: in a batch, behind EXPLAIN or
    *     PREPARE, from a SHOW / DESCRIBE / SUMMARIZE source, or in a shape the reader stops short
    *     of; Phase C review D-m1);
    *   - a lone COPY whose stand-in (its table side,
    *     [[ai.starlake.quack.edge.sql.FileLocations.CopyUse]]) the filter would change (`filter`,
    *     the principal's): an information_schema or catalog-function source.
    * Nothing for a principal the filter leaves alone (a superuser, `*.*.* ALL` or an explicit
    * information_schema grant with no row policy, or the filter not mounted): it reads the same
    * listing unfiltered directly, so its COPY is the node's to judge. A row-policy holder is never
    * left alone: the filter withholds its `duckdb_tables()` estimates.
    */
  def copyListingRefusal(
      sql: String,
      narrowed: Boolean,
      filter: String => ai.starlake.quack.edge.meta.MetadataFilterOutcome
  ): Option[String] =
    if !narrowed then None
    else if ai.starlake.quack.edge.sql.FileLocations.unreadCopy(sql) then Some(UnreadCopyRefusal)
    else
      ai.starlake.quack.edge.sql.FileLocations
        .copy(sql)
        .flatMap { c =>
          val untouched =
            filter(c.tableSide) == ai.starlake.quack.edge.meta.MetadataFilterOutcome.Passthrough
          Option.unless(untouched)(ListingCopyRefusal)
        }

  val UnreadCopyRefusal: String =
    "a COPY in a batch, behind EXPLAIN or PREPARE, or from a SHOW / DESCRIBE / SUMMARIZE source " +
      "cannot be checked against the edge metadata filter: send one COPY of a query or table"

  val ListingCopyRefusal: String =
    "a COPY may not write catalog metadata the edge filters (information_schema, SHOW) to a " +
      "file: query the listing directly"

  /** Why `sql` may not run from an edge that cannot feed a client data scan, or None.
    * `scan_data_from_quack_client` reads rows a DuckDB 2.0 client sends on its own connection
    * (SEND_DATA), which only the native Quack front door relays (`clientDataScans`): from any other
    * edge the node would wait for rows nobody sends. Read lexically, literal bodies included, so a
    * name in a string over-refuses (the safe direction), and a statement nesting literals too
    * deeply to scan is refused too. Not an authorization rule: it holds for every caller.
    */
  def clientDataScanRefusal(sql: String, clientDataScans: Boolean): Option[String] =
    if clientDataScans then None
    else
      val scan = ai.starlake.quack.edge.sql.FunctionCalls.scan(sql)
      if scan.calls.exists(_.name == ClientDataScan) then
        Some(
          s"$ClientDataScan reads rows only the native Quack front door relays; it cannot run " +
            "from this edge"
        )
      else if scan.truncated then
        Some(
          s"statement nests string literals too deeply to check for $ClientDataScan; it cannot " +
            "run from this edge"
        )
      else None

  private val ClientDataScan = "scan_data_from_quack_client"

  /** One node call for [[FlightSqlRouter.executeWith]]: `(node, wrappedSql, stampPrelude,
    * recordLoad, principal, interrupt) => outcome`. `principal` is who the statement runs for: the
    * call sends a fresh session handle for it before every PREPARE
    * ([[ai.starlake.quack.edge.adapter.QuackHttpAdapter.authorizer]]). `interrupt` is None for
    * every call but an engine run's final stage, whose run completes it at a kill or at its
    * deadline: the call then keeps its statement unsent, or has the node interrupt it, and ends
    * with the node's answer ([[ai.starlake.quack.edge.adapter.NodeInterrupt]]). Implementations
    * must book load through [[ai.starlake.quack.edge.adapter.QuackHttpAdapter.tracked]] (or `send`)
    * so both transports feed the per-node stats identically.
    */
  type NodeSend[A] =
    (
        ai.starlake.quack.model.RunningNode,
        String,
        Option[String],
        Boolean,
        ai.starlake.quack.edge.authz.NodePrincipal,
        Option[cats.effect.kernel.DeferredSource[IO, Unit]]
    ) => IO[ai.starlake.quack.edge.adapter.NodeOutcome[A]]

  private val TransactionEnds = Set("ROLLBACK", "ABORT", "COMMIT", "END")

  /** True when the first statement of `sql` ends a transaction (its verb as the engine reads it,
    * past leading comments and trivia).
    */
  private[edge] def endsTransaction(sql: String): Boolean =
    TransactionEnds.contains(
      SqlTrivia.firstToken(sql).takeWhile(_.isLetter).toUpperCase(Locale.ROOT)
    )

  // A bare one-part USE target: an unquoted identifier or one quoted identifier
  // (quoted may contain anything but a quote, including dots). Two-part
  // `USE a.b` deliberately does not match and passes through untouched.
  private val BareUseRe =
    """(?is)^\s*use\s+("[^"]+"|[a-z_][a-z0-9_$]*)\s*;?\s*$""".r

  /** Qualify a bare one-part `USE x` into `USE <dbName>.x`. On the node the DuckLake catalog is
    * attached under the tenant-db name and the session's current catalog is the transient memory
    * db, so a client's `USE star1` fails with "No catalog + schema named star1 found" even though
    * saleh_default.star1 exists -- and the client has no way to know the physical db name.
    * `USE a.b`, `USE <dbName>` and `USE memory` pass through so catalog switching stays possible.
    */
  private[edge] def qualifyBareUse(dbName: Option[String], sql: String): String =
    dbName match
      case None     => sql
      case Some(db) =>
        sql match
          case BareUseRe(token) =>
            val name = token.stripPrefix("\"").stripSuffix("\"")
            if name.equalsIgnoreCase(db) || name.equalsIgnoreCase("memory") then sql
            else s"USE $db.$token"
          case _ => sql
