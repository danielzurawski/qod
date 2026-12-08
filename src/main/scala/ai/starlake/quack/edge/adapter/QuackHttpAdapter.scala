package ai.starlake.quack.edge.adapter

import ai.starlake.quack.edge.authz.{MintedHandle, NodeHandles, NodeKeys, NodePrincipal, NodeTask}
import ai.starlake.quack.model.RunningNode
import ai.starlake.quack.route.NodeUnhealthy
import cats.effect.{IO, Outcome}
import cats.effect.kernel.DeferredSource
import com.typesafe.scalalogging.LazyLogging

import scala.concurrent.duration.FiniteDuration

/** `keys` mints every session handle: the manager's (Main), required, since keys of another secret
  * would have every node refuse every handle (Phase B T6-M6).
  */
final class QuackHttpAdapter(
    client: QuackHttpClient,
    tracker: NodeLoadTracker,
    keys: NodeKeys
) extends LazyLogging:

  /** Send `sql` to `node` for `principal`: every PREPARE of the call follows a fresh session handle
    * ([[authorizer]]). Records load, EWMA, and health side-effects on the tracker. Returns the raw
    * response - the caller is responsible for closing any streaming reader inside
    * [[QuackResponse.Ok]].
    *
    * `recordLoad=false` suppresses ALL NodeLoadTracker side effects (inFlight, totalServed, ewmaMs,
    * latency-ring percentiles, healthy flag). Used by the FlightSQL Prepare-time LIMIT-0 probe so
    * the internal schema-probe round-trip is invisible to the per-node load/latency stats surfaced
    * on the UI dashboard (Total Served, QPS, p50/p95/p99). Mirrors [[probe]]'s policy: a controlled
    * internal call shouldn't bookkeep against capacity or trip the health flag.
    *
    * `stampPrelude` when supplied routes to [[QuackHttpClient.queryStamped]] to run the prelude and
    * sql as two PREPARE statements on one wire connection; when None, routes to
    * [[QuackHttpClient.query]], or to [[QuackHttpClient.queryInterruptible]] given an `interrupt`
    * (an engine run's final stage, which is never stamped: [[NodeInterrupt]]).
    */
  def send(
      node: RunningNode,
      sql: String,
      principal: NodePrincipal,
      session: Option[String],
      recordLoad: Boolean = true,
      stampPrelude: Option[String] = None,
      /** Told every handle minted for the call: the OPA dry run collects their nonces. */
      onMint: MintedHandle => Unit = _ => (),
      interrupt: Option[DeferredSource[IO, Unit]] = None
  ): IO[QuackResponse] =
    call(node, principal, recordLoad, onMint) { (endpoint, authorize) =>
      (stampPrelude, interrupt) match
        case (Some(p), _)    => client.queryStamped(endpoint, node.token, authorize, p, sql)
        case (None, Some(i)) => client.queryInterruptible(endpoint, node.token, sql, authorize, i)
        case (None, None)    => client.query(endpoint, node.token, sql, session, authorize)
    }

  /** [[send]] for a write that must carry its commit message (a restore's or an undrop's: its
    * commit fence and its lost answers are settled by it): the stamp is never best-effort
    * ([[QuackHttpClient.queryStampedRequired]]), and a write with no stamp to send is refused here,
    * nothing sent, instead of landing unstamped. `prelude` is what
    * [[ai.starlake.quack.edge.FlightSqlRouter]] builds for it, None where none applies.
    */
  def sendStampRequired(
      node: RunningNode,
      sql: String,
      principal: NodePrincipal,
      prelude: Option[String],
      recordLoad: Boolean
  ): IO[QuackResponse] =
    prelude match
      // Refused before the node is touched: nothing is booked against it.
      case None    => IO.pure(QuackResponse.Failed(QuackError.Permanent(QuackHttpAdapter.NoStamp)))
      case Some(p) =>
        call(node, principal, recordLoad, _ => ()) { (endpoint, authorize) =>
          client.queryStampedRequired(endpoint, node.token, authorize, p, sql)
        }

  /** One node call under the tracker's bookkeeping: `run` gets the node's endpoint (Quack's URI
    * scheme; QuackProtocol maps it to http://host:port/quack) and the principal's handle producer.
    * A draining node answers Transient, nothing sent.
    */
  private def call(
      node: RunningNode,
      principal: NodePrincipal,
      recordLoad: Boolean,
      onMint: MintedHandle => Unit
  )(run: (String, () => String) => IO[QuackResponse]): IO[QuackResponse] =
    val endpoint  = s"quack:${node.host}:${node.port}"
    val authorize = authorizer(node, principal, onMint)
    withLoad(node, recordLoad, admitDraining = false)(
      IO.defer(run(endpoint, authorize)),
      QuackResponse.Failed(
        QuackError.Transient(QuackHttpAdapter.draining(node.nodeId), notSent = true)
      )
    )(NodeOutcome.fromQuackResponse)

  /** `statements` in order on one connection of `node`, for `principal`, each PREPARE after a fresh
    * session handle, and nothing more once one fails, the caller cancels or `abandoned` answers
    * true: a failure names its entry ([[QuackHttpClient.queryAll]]). For the manager's own work on
    * a node of its own, whose statements can run past what one handle lives: it skips all the
    * tracker's bookkeeping, as `send(recordLoad = false)` does.
    */
  def sendAll(
      node: RunningNode,
      statements: List[String],
      principal: NodePrincipal,
      abandoned: () => Boolean
  ): IO[Either[ListFailure, Unit]] =
    client.queryAll(
      s"quack:${node.host}:${node.port}",
      node.token,
      authorizer(node, principal),
      statements,
      abandoned
    )

  /** The prelude producer for statements of `principal` on `node`: a fresh session handle each
    * call, so a PREPARE sent long after another (a COMMIT) still carries a valid one. `onMint` is
    * told each handle minted; `task` is the handle's task (a facts call's is [[NodeTask.Facts]]).
    */
  def authorizer(
      node: RunningNode,
      principal: NodePrincipal,
      onMint: MintedHandle => Unit = _ => (),
      task: NodeTask = NodeTask.Statement
  ): () => String =
    () =>
      val minted = keys.mint(node, principal, task)
      onMint(minted)
      NodeHandles.prelude(minted.text)

  /** Whether `message`, node `nodeId`'s error for a statement of `principal`, carries the
    * "authorization unavailable" marker qod-node computed for that statement
    * ([[NodeKeys.marksUnavailable]]): the router honors the refusal as retryable only then.
    */
  def marksUnavailable(nodeId: String, principal: NodePrincipal, message: String): Boolean =
    keys.marksUnavailable(nodeId, principal, message)

  /** Run any node call with the same load, latency and health bookkeeping as [[send]]. This is what
    * the native Quack relay wraps its per-statement node connection in, so both transports feed the
    * per-node dashboard stats identically. `recordLoad=false` skips every side effect, as for
    * [[send]].
    *
    * A draining node refuses the call (Transient, nothing sent), unless `admitDraining`: the native
    * front door sets it once it admitted the call itself, holding the node ([[NodeHold]]) or riding
    * a client transaction the drain waits for.
    */
  def tracked[A](node: RunningNode, recordLoad: Boolean, admitDraining: Boolean)(
      call: IO[NodeOutcome[A]]
  ): IO[NodeOutcome[A]] =
    withLoad(node, recordLoad, admitDraining)(
      call,
      NodeOutcome.Transient(QuackHttpAdapter.draining(node.nodeId), 0L, notSent = true)
    )(identity)

  /** The in-flight bracket around one node call. `tryStart` and the release are the acquire and
    * release of a `bracketCase`, so a cancelled or raised call still gives its slot back: it is
    * released without a latency sample, since there is no outcome to book. A call refused because
    * the node is draining answers `onDraining` and touches nothing.
    */
  private def withLoad[A](node: RunningNode, recordLoad: Boolean, admitDraining: Boolean)(
      call: IO[A],
      onDraining: A
  )(outcome: A => NodeOutcome[?]): IO[A] =
    if !recordLoad then call
    else
      IO.delay {
        if admitDraining then
          tracker.onStart(node.nodeId)
          true
        else tracker.tryStart(node.nodeId)
      }.bracketCase { admitted =>
        if admitted then call else IO.pure(onDraining)
      } {
        case (false, _)                    => IO.unit
        case (true, Outcome.Succeeded(fa)) =>
          fa.flatMap(a => IO.delay(bookkeep(node, outcome(a))))
        case (true, _) => IO.delay(tracker.onAbort(node.nodeId))
      }

  /** Whether a transient failure is the node's refusal of a prelude for want of the session's
    * policy snapshot ([[NodeHandles.PolicySnapshotUnavailable]]), a replica-side outage.
    */
  private def replicaOutage(message: String, notSent: Boolean): Boolean =
    QuackError.Transient(message, notSent) match
      case QuackHttpClient.HandleRefused(nodeText) =>
        NodeHandles.policySnapshotUnavailable(nodeText)
      case _ => false

  private def bookkeep(node: RunningNode, out: NodeOutcome[?]): Unit =
    tracker.onFinish(node.nodeId, out.latency)
    health(node, out)

  /** What a call's outcome says of its node's health: Ok clears it, a transient failure marks the
    * node unhealthy unless the replica could not serve the session's policy snapshot.
    */
  private def health(node: RunningNode, out: NodeOutcome[?]): Unit =
    out match
      case NodeOutcome.Ok(_, _, _) => tracker.served(node)
      // The replica could not serve the session's policy snapshot: nothing is wrong with the node,
      // and marking it would take every node a retry reaches out of routing until the next probe.
      case NodeOutcome.Transient(m, _, notSent) if replicaOutage(m, notSent) => ()
      case NodeOutcome.Transient(m, _, notSent)                              =>
        tracker.lost(node, ProbeVerdict.sendCause(node, m, notSent), System.currentTimeMillis())
      case NodeOutcome.Permanent(_, _) => ()

  /** Book a call's outcome on the statement's slot (plan E: [[NodeLoadTracker.tryReserve]], taken
    * at the pick), as [[withLoad]] books a call it admitted: the latency and the served count, then
    * health, once per slot. A call the native front door refused because the node drains (its
    * admission, nothing sent) gives the slot back with no outcome, as a refused admission books
    * nothing.
    */
  def book(node: RunningNode, slot: NodeSlot, out: NodeOutcome[?]): Unit =
    require(slot.nodeId == node.nodeId, "a slot is booked on the node it was taken on")
    out match
      case NodeOutcome.Transient(m, _, true) if m == QuackHttpAdapter.draining(node.nodeId) =>
        slot.abort()
      case _ => if slot.finish(out.latency) then health(node, out)

  /** Liveness and enforcement probe, as the system principal: [[ProbeVerdict.Ok]] iff `sql` runs
    * AND the node refuses a statement with no session handle (the canary). A node that refuses the
    * probe's own handle is [[ProbeVerdict.HandleRefused]], with its answer, so the health loop can
    * name the cause. A node that runs the canary does not enforce authorization: it is reported
    * once (ERROR) and is [[ProbeVerdict.Unenforced]], so it stays unhealthy and is never routed to.
    * A canary that fails for another reason leaves the verdict to `sql`. Skips all tracker
    * bookkeeping, like the send it mirrors.
    *
    * Each request is bounded by `within`, the configured node lease by default
    * ([[QuackHttpClient.nodeLease]]): a node that has not answered within its own lease is not
    * serving, so a node that accepts and never answers fails the probe by itself instead of holding
    * the health loop on it. A probe is not a statement, whose requests are never bounded.
    */
  def probe(
      node: RunningNode,
      sql: String = "SELECT 1",
      within: FiniteDuration = client.nodeLease
  ): IO[ProbeVerdict] =
    val endpoint = s"quack:${node.host}:${node.port}"
    client
      .queryWithin(endpoint, node.token, sql, authorizer(node, NodePrincipal.System), within)
      .flatMap {
        case QuackResponse.Ok(_, _, close) => IO(close()) *> canary(node, within)
        case QuackResponse.Failed(QuackHttpClient.HandleRefused(nodeText), _) =>
          IO.pure(ProbeVerdict.HandleRefused(nodeText))
        case QuackResponse.Failed(err, _) => IO.pure(ProbeVerdict.Failed(err))
      }

  /** The health loop's probe of `node`: [[probe]], then, where this manager runs its nodes with
    * local files off (`allowsLocalFiles` false, as `QuackBackend.allowsLocalFiles` says), a read of
    * the node's `enable_external_access`, as the system principal. With them on it sends nothing
    * more than [[probe]].
    *
    * Only an answer of exactly `false` shows the node off. Anything else, a failed read included,
    * is [[ProbeVerdict.LocalFilesNotOff]]: unhealthy like a node that runs the canary, reported
    * once (ERROR), and held out of routing on the tracker, where the pool listing reads why: the
    * health loop records the hold with the rest of the answer ([[NodeLoadTracker.probed]]), once it
    * knows the node still runs as the process asked, so this writes nothing there. The hold lasts
    * until a read shows the node off, with no threshold either way, as the probe has none: a read
    * that fails holds the node for one tick. Reconcile goes by whether the process lives, so it
    * never restarts such a node: it stays as it is until someone restarts it.
    */
  def healthProbe(
      node: RunningNode,
      sql: String,
      allowsLocalFiles: Boolean,
      within: FiniteDuration = client.nodeLease
  ): IO[ProbeVerdict] =
    probe(node, sql, within).flatMap {
      case verdict if verdict.healthy && !allowsLocalFiles => externalAccess(node, within, verdict)
      case verdict                                         => IO.pure(verdict)
    }

  /** Node ids reported as not showing local files off: once, until a read shows them off. */
  private val localFilesNotOff = scala.collection.concurrent.TrieMap.empty[String, Unit]

  /** `passed` (the probe's healthy verdict) when the node reads local files off, else
    * [[ProbeVerdict.LocalFilesNotOff]].
    */
  private def externalAccess(
      node: RunningNode,
      within: FiniteDuration,
      passed: ProbeVerdict
  ): IO[ProbeVerdict] =
    client
      .queryWithin(
        s"quack:${node.host}:${node.port}",
        node.token,
        QuackHttpAdapter.ExternalAccessSql,
        authorizer(node, NodePrincipal.System),
        within
      )
      .map {
        case QuackResponse.Ok(rows, _, close) =>
          try QuackHttpAdapter.firstCell(rows)
          finally close()
        case QuackResponse.Failed(err, _) =>
          logger.debug(s"enable_external_access on ${node.nodeId}: read failed: $err")
          None
      }
      .handleError { t =>
        logger.debug(s"enable_external_access on ${node.nodeId}: read raised ${t.getClass.getName}")
        None
      }
      .map {
        case Some("false") =>
          localFilesNotOff.remove(node.nodeId)
          passed
        case reading =>
          val reason = ProbeVerdict.localFilesNotOffReason(node.nodeId, reading)
          if localFilesNotOff.putIfAbsent(node.nodeId, ()).isEmpty then logger.error(reason)
          ProbeVerdict.LocalFilesNotOff(reason)
      }

  /** Whether the node answers a statement right now: the wake hold's readiness check
    * ([[ai.starlake.quack.edge.FlightSqlRouter]]). A node is routable once this replica's health
    * probe answered for its process ([[NodeLoadTracker.snapshot]]); the hold asks the node itself
    * as well, so the statement goes to a node that answered after the wake. Same bookkeeping-free
    * path as [[probe]], without the canary: the probe judges enforcement. Never fails: any error is
    * "not yet".
    *
    * Each request the check sends is bounded by `within` ([[QuackHttpClient.queryWithin]]), so a
    * check its caller stopped waiting for ends by itself on a node that never answers, closing the
    * connection it opened. That timeout is "not yet" like any other error, and, the path keeping no
    * books, never marks the node the way a statement lost on it does.
    */
  def answers(node: RunningNode, within: FiniteDuration): IO[Boolean] =
    client
      .queryWithin(
        s"quack:${node.host}:${node.port}",
        node.token,
        "SELECT 1",
        authorizer(node, NodePrincipal.System),
        within
      )
      .flatMap {
        case QuackResponse.Ok(_, _, close) => IO(close()).as(true)
        case QuackResponse.Failed(_, _)    => IO.pure(false)
      }
      .handleError(_ => false)

  /** The distributed engine's facts call on `node`: `use` (the pool's USE prelude) under a
    * statement handle, then `sql` as `principal` under a `facts` task handle, on one connection, so
    * the node answers the statement's plan facts (one row, one JSON cell) instead of its rows, once
    * it was decided like any other statement of `principal`. Every request and the call are bounded
    * by `within`, and so is the call: past it the answer is [[PlanningAnswer.TimedOut]] and the
    * call is cancelled in the background, and a cancel of the caller cancels the call too. Once the
    * node's response is in hand, reading its cell and closing its reader are uncancelable, so a
    * cancel landing then never leaks the node connection (whose heartbeat lease would keep it
    * open). No load, latency or health bookkeeping: the statement itself runs on a node next. The
    * answer's text is never logged, and an exception is handed to `onFailure`, never logged here.
    */
  def factsCall(
      node: RunningNode,
      use: Option[String],
      sql: String,
      principal: NodePrincipal,
      within: FiniteDuration,
      onFailure: Throwable => Unit
  ): IO[PlanningAnswer] = planned(node, use, sql, principal, within, onFailure, NodeTask.Facts)

  private def planned(
      node: RunningNode,
      use: Option[String],
      sql: String,
      principal: NodePrincipal,
      within: FiniteDuration,
      onFailure: Throwable => Unit,
      task: NodeTask
  ): IO[PlanningAnswer] =
    boundedPlanQuery(
      node,
      use.map(statement => statement -> authorizer(node, principal)).toList,
      sql,
      authorizer(node, principal, task = task),
      within
    )(
      read = rows =>
        QuackHttpAdapter.firstCell(rows) match
          case Some(text) => PlanningAnswer.Answered(text)
          case None       => PlanningAnswer.Failed,
      refused = _ => PlanningAnswer.Refused,
      failed = PlanningAnswer.Failed,
      timedOut = PlanningAnswer.TimedOut,
      raised = e =>
        QuackHttpAdapter.report(onFailure, e)
        PlanningAnswer.Failed
    )

  /** One statement of the manager's own on `node`, as the system principal, every row of its answer
    * read back ([[EngineRows]]): the distributed engine's writer (`qod_plan_write`), an exchange's
    * open and close. `use` (the pool's USE prelude) runs first on the same connection, under a
    * system handle of its own: the writer binds the caller's statement, whose unqualified names
    * resolve on the session's path. Bounded and cancelled as [[factsCall]]; the text is never
    * logged. More rows than [[EngineRows.MaxRows]] is [[SystemRows.Failed]], handed to `onFailure`
    * as a read that failed.
    */
  def systemRows(
      node: RunningNode,
      use: Option[String],
      sql: String,
      within: FiniteDuration,
      onFailure: Throwable => Unit
  ): IO[SystemRows] =
    boundedPlanQuery(
      node,
      use.map(statement => statement -> authorizer(node, NodePrincipal.System)).toList,
      sql,
      authorizer(node, NodePrincipal.System),
      within
    )(
      read = rows =>
        EngineRows.read(rows) match
          case Right(read) => SystemRows.Answered(read)
          case Left(why)   =>
            QuackHttpAdapter.report(onFailure, new IllegalStateException(why))
            SystemRows.Failed,
      refused = SystemRows.Refused(_),
      failed = SystemRows.Failed,
      timedOut = SystemRows.TimedOut,
      raised = e =>
        QuackHttpAdapter.report(onFailure, e)
        SystemRows.Failed
    )

  /** The bracket [[factsCall]] and [[systemRows]] share: `sql` through `queryPlan` (`setup` first,
    * every request bounded by `within`), the response read by `read` on a blocking thread with its
    * reader closed after, the whole call run on its own fiber that is cancelled in the background
    * when `within` passes or the caller is cancelled. Once the response is in hand, its reading and
    * closing are uncancelable, so a cancel landing then never leaks the connection.
    */
  private def boundedPlanQuery[A](
      node: RunningNode,
      setup: List[(String, () => String)],
      sql: String,
      authorize: () => String,
      within: FiniteDuration
  )(
      read: org.apache.arrow.vector.ipc.ArrowReader => A,
      refused: String => A,
      failed: A,
      timedOut: A,
      raised: Throwable => A
  ): IO[A] =
    val call = IO
      .uncancelable { poll =>
        poll(
          client.queryPlan(
            s"quack:${node.host}:${node.port}",
            node.token,
            setup,
            sql,
            authorize,
            within
          )
        ).flatMap {
          case QuackResponse.Ok(rows, _, close) =>
            IO.blocking {
              try read(rows)
              finally close()
            }
          case QuackResponse.Failed(QuackError.Permanent(m), _) => IO.pure(refused(m))
          case QuackResponse.Failed(_, _)                       => IO.pure(failed)
        }
      }
      .handleError(raised)
    IO.uncancelable { poll =>
      call.start.flatMap { fiber =>
        poll(fiber.joinWithNever.timeoutTo(within, fiber.cancel.start.as(timedOut)))
          .onCancel(fiber.cancel.start.void)
      }
    }

  /** Node ids whose canary ran: reported once until they enforce again. */
  private val unenforced = scala.collection.concurrent.TrieMap.empty[String, Unit]

  /** A statement with no session handle, on a connection of its own, that every node must refuse
    * for want of one: [[ProbeVerdict.Ok]] when it does, [[ProbeVerdict.Unenforced]] when it runs,
    * and [[ProbeVerdict.Unverified]] when it does neither (a timeout, a 5xx, another error). The
    * tracker admits a process only once it recorded a refusal on it ([[NodeLoadTracker.probed]]),
    * so an inconclusive canary admits no new process and takes no admitted one out of routing.
    */
  private def canary(node: RunningNode, within: FiniteDuration): IO[ProbeVerdict] =
    client
      .queryWithoutHandleWithin(s"quack:${node.host}:${node.port}", node.token, "SELECT 1", within)
      .map {
        case QuackResponse.Ok(_, _, close) =>
          close()
          if unenforced.putIfAbsent(node.nodeId, ()).isEmpty then
            logger.error(
              s"node ${node.nodeId} ran a statement that carried no session handle: it does not " +
                "enforce authorization, so it is marked unhealthy and never routed to"
            )
          ProbeVerdict.Unenforced
        case QuackResponse.Failed(QuackError.Permanent(m), _)
            if m.contains(NodeHandles.NoPrincipalMarker) =>
          unenforced.remove(node.nodeId)
          ProbeVerdict.Ok
        case QuackResponse.Failed(err, _) =>
          logger.debug(s"canary on ${node.nodeId} inconclusive: $err")
          ProbeVerdict.Unverified
      }

  /** `sql`, a read the health loop sends after a healthy probe, as the system principal, with no
    * tracker bookkeeping and each request bounded by `within` like the probe's: a node that
    * answered the probe and then stops answering cannot hold the loop on these reads either.
    */
  def systemRead(
      node: RunningNode,
      sql: String,
      within: FiniteDuration = client.nodeLease
  ): IO[QuackResponse] =
    client.queryWithin(
      s"quack:${node.host}:${node.port}",
      node.token,
      sql,
      authorizer(node, NodePrincipal.System),
      within
    )

  /** Scrape the node's DuckDB engine internals (buffer-manager memory, temp storage, spill files)
    * in one round-trip via [[EngineStats.sql]]. Same policy as [[probe]]: skips ALL tracker
    * bookkeeping so the background scrape is invisible to the load/latency stats, and bounded like
    * it ([[systemRead]]). None when the node fails or the result has an unexpected shape - never
    * throws.
    */
  def engineStats(node: RunningNode): IO[Option[EngineStats]] =
    systemRead(node, EngineStats.sql)
      .map {
        case QuackResponse.Ok(rows, _, close) =>
          val out =
            try EngineStats.fromReader(rows)
            finally close()
          if out.isEmpty then
            logger.debug(s"engineStats ${node.nodeId}: result decoded to no sample")
          out
        case QuackResponse.Failed(err, _) =>
          logger.debug(s"engineStats ${node.nodeId}: scrape failed: $err")
          None
      }

  /** Read the node's authorization counters ([[NodeAuthzStats.sql]]) as the system principal, the
    * only one the node lets call `qod_authz_stats()`, on a connection of its own. Same policy as
    * [[engineStats]]: no tracker bookkeeping, bounded ([[systemRead]]). Never raises: None, logged
    * at DEBUG, when the node fails the read, answers another shape, or the call raises.
    * Observability only: no caller lets it change a node's health.
    */
  def authzStats(node: RunningNode): IO[Option[NodeAuthzStats]] =
    systemRead(node, NodeAuthzStats.sql)
      .map {
        case QuackResponse.Ok(rows, _, close) =>
          val out =
            try NodeAuthzStats.fromReader(rows)
            finally close()
          if out.isEmpty then
            logger.debug(s"authzStats ${node.nodeId}: result decoded to no reading")
          out
        case QuackResponse.Failed(err, _) =>
          logger.debug(s"authzStats ${node.nodeId}: read failed: $err")
          None
      }
      .handleErrorWith { t =>
        IO(logger.debug(s"authzStats ${node.nodeId}: read raised ${t.getClass.getSimpleName}"))
          .as(None)
      }

object QuackHttpAdapter:

  /** The health probe's read of what `QOD_NODE_ALLOW_LOCAL_FILES=false` sets on a node. */
  val ExternalAccessSql: String = "SELECT current_setting('enable_external_access')::VARCHAR"

  /** The first cell of a one-column result, batches advanced until one carries a row (as
    * [[EngineStats.fromReader]]: the quack wire can send a schema-only first batch). None on an
    * empty result, another shape or a read that fails.
    */
  private[adapter] def firstCell(reader: org.apache.arrow.vector.ipc.ArrowReader): Option[String] =
    firstCellRead(reader).toOption.flatten

  /** [[firstCell]], telling no row (`Right(None)`) from a read that failed (`Left`). */
  private[adapter] def firstCellRead(
      reader: org.apache.arrow.vector.ipc.ArrowReader
  ): Either[Throwable, Option[String]] =
    def firstRow(): Option[String] =
      if !reader.loadNextBatch() then None
      else
        val root = reader.getVectorSchemaRoot
        if root.getRowCount >= 1 && root.getFieldVectors.size == 1 then
          Option(root.getFieldVectors.get(0).getObject(0)).map(_.toString)
        else if root.getRowCount == 0 then firstRow()
        else None
    try Right(firstRow())
    catch case scala.util.control.NonFatal(e) => Left(e)

  /** Hand `e` to a caller's `onFailure`, which never fails this call. */
  private[adapter] def report(onFailure: Throwable => Unit, e: Throwable): Unit =
    try onFailure(e)
    catch case scala.util.control.NonFatal(_) => ()

  /** Why a call to a draining node was refused before anything was sent: Transient, so the router
    * tries another node.
    */
  def draining(nodeId: String): String = s"node $nodeId is draining"

  /** Why a write that must carry its commit message was refused for want of a stamp to send. */
  val NoStamp: String =
    "this write names its commit message and cannot be sent without the stamp that carries it, " +
      "and no stamp applies to it here (it needs a DuckLake pool with a catalog alias, no open " +
      "transaction, and a recorded execution)"
