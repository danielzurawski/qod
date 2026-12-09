package ai.starlake.quack.split.engine

import ai.starlake.quack.{EngineConfig, SplitConfig}
import ai.starlake.quack.edge.adapter.{NodeHold, NodeOutcome, NodeSlot, SystemRows}
import ai.starlake.quack.edge.authz.{ExchangeCompression, NodePrincipal, StageClock, StageDirective}
import ai.starlake.quack.model.{PoolKey, RunningNode, SqlLiterals, StatementKind}
import ai.starlake.quack.observability.metrics.{EngineInstruments, SplitInstruments}
import ai.starlake.quack.ondemand.state.SplitPinStore
import ai.starlake.quack.ondemand.telemetry.StatementTask
import ai.starlake.quack.route.{PoolSnapshot, RoleMatcher}
import ai.starlake.quack.split.*
import cats.effect.std.Queue
import cats.effect.{Deferred, Fiber, IO, Outcome, Ref}
import cats.effect.kernel.DeferredSource
import cats.syntax.all.*

import java.util.concurrent.atomic.{AtomicBoolean, AtomicReference}
import scala.concurrent.duration.*

/** What the decider hands a run: the facts the coordinator answered, the plan, the DuckLake
  * snapshot the catalog was read at (the run's pin; None for a pool with none) and the nodes it
  * planned for.
  */
final case class EnginePlanned(
    facts: PlanFacts,
    plan: EnginePlan,
    snapshot: Option[Long],
    nodes: Int
)

/** What the router hands a run: the pool and its snapshot, the node it picked (the coordinator when
  * idle) and the statement's slot there, the caller as every task runs, the pool's USE prelude, the
  * statement's shape and text as the decision read them, the decision and its plan. `killed`
  * completes when the statement is killed.
  */
final case class EngineRunRequest(
    poolKey: PoolKey,
    snapshot: PoolSnapshot,
    preferred: RunningNode,
    slot: NodeSlot,
    principal: NodePrincipal,
    user: String,
    use: Option[String],
    shape: Option[String],
    sql: String,
    decision: SplitDecision,
    planned: EnginePlanned,
    killed: IO[Unit],
    shapeShown: Boolean
)

/** A distributed run of the engine ([[EngineRunner]] in production). `finalStage` sends the final
  * stage's statement to the coordinator as the given principal (the caller holding the final
  * stage's directive) through the door's own node call, which the run interrupts through the given
  * source ([[EngineRunning.FinalStage]]).
  */
trait EngineRunning:
  def run[A](
      request: EngineRunRequest,
      finalStage: EngineRunning.FinalStage[A]
  ): IO[SplitRunResult[A]]

object EngineRunning:

  /** The door's call of a run's final stage: `(coordinator, text, principal, interrupt)`. The run
    * completes `interrupt` at a kill or at its deadline, whichever comes first; the call then keeps
    * the statement unsent, or has the node interrupt it, and still ends with the node's answer
    * ([[ai.starlake.quack.edge.adapter.NodeInterrupt]]).
    */
  type FinalStage[A] =
    (RunningNode, String, NodePrincipal, DeferredSource[IO, Unit]) => IO[NodeOutcome[A]]

  /** Runs nothing: the statement runs on one node under its decision's reason. */
  val Off: EngineRunning = new EngineRunning:
    def run[A](
        request: EngineRunRequest,
        finalStage: EngineRunning.FinalStage[A]
    ): IO[SplitRunResult[A]] = IO.pure(SplitRunResult.NotStarted(request.decision.reason))

/** A distributed SELECT (design: "Scheduling", "Exchange", "Failures"). In order:
  *   1. the caller ([[SplitCallers]]) and the nodes: the router's pick as the coordinator, when
  *      nothing else runs there, then idle nodes that exchange, up to the nodes the plan was made
  *      for; fewer than 2 is `nodes_busy`, a coordinator that does not exchange `no_exchange`;
  *   2. the writer (`qod_plan_write`) on the coordinator as the system principal after the pool's
  *      USE: a refusal is `plan_drift` or `plan_refused`, counted by code, and its two codes that
  *      mean the manager wrote a bad spec are logged at ERROR by code only; past its bound,
  *      `timeout`;
  *   3. the pin, renewed while the run goes on, and held until the run ends without an answer or
  *      its answer is closed;
  *   4. every receiving node opened as the system principal, each with every exchange it receives
  *      (`exchange_open_failed` when one refuses or fails, else `timeout` when one outlasts its
  *      bound);
  *   5. the stages: each claimed node runs one task of the run at a time as the caller, a stage
  *      starting once every producer of each exchange it reads answered, its directive naming, for
  *      each partition it reads, the rows each node sent there; each task runs once, so no node
  *      sends a partition the same rows twice in a run, the first task that does not answer cancels
  *      the others, and the first answer that takes a gather closing a partial aggregate past its
  *      limit ([[GatherGuard]]) ends the run with `gather_overrun`, logged at WARN;
  *   6. the final stage on the coordinator through the door, as the caller under its directive.
  * `QOD_ENGINE_RUN_TIMEOUT_SEC` bounds the run from its start (before the writer): every text it
  * signs expires then, and past it the run ends with `run_timeout` (a rerun on one node, which
  * cools the shape) unless its final stage answered before: a final stage still running then is
  * interrupted on its node, and an answer still open is closed, so the statement fails with rows
  * already sent and never runs again. Every node is closed (`qod_exchange_close`, as the system
  * principal) on every end: the workers once the stages end, the coordinator when the answer is
  * closed or the run ends without one. A kill during the writer, the opens or the stages ends the
  * run there (`Killed`); a kill while the final stage runs has its node interrupt it, and the run
  * ends as killed once the node answers, an answer that arrived meanwhile closed. A task or final
  * stage its node answers with DuckDB's interrupt (its statement cancelled there, a blocked send
  * included) ends the run as a kill does, never as a failed task: it does not run again and cools
  * nothing. Nothing of the writer's answer, a task's SQL or a node's error is logged or returned.
  * `run` never fails.
  */
final class EngineRunner(
    split: SplitConfig,
    engine: EngineConfig,
    nodes: EngineNodes,
    signer: ExchangeSigner,
    exchangeAddress: RunningNode => Option[String],
    callers: SplitCallers,
    pins: SplitPinStore,
    feedback: SplitFeedback,
    rates: ExchangeRates,
    instruments: EngineInstruments,
    splitInstruments: SplitInstruments,
    clock: () => Long = () => System.currentTimeMillis(),
    newRunId: () => String = () => SplitRun.newRunId(),
    failureLog: SplitDecider.FailureLog = SplitDecider.FailureLog.run
) extends EngineRunning:

  /** The bound of the run's own statements: the writer, the opens and the closes. The writer binds
    * every task statement, so the plan timeout, tuned for the facts call, would rerun exactly the
    * large plans the engine serves: at least [[EngineRunner.SystemFloor]].
    */
  private val systemWithin: FiniteDuration =
    split.planTimeoutMs.millis.max(EngineRunner.SystemFloor)

  private val runTimeout: FiniteDuration = engine.runTimeoutSec.seconds

  /** How every stage task compresses its sends: EngineConfig refused any other value. */
  private val compression: ExchangeCompression =
    ExchangeCompression.of(engine.exchangeCompression).get

  private def quietly(step: String)(f: => Unit): Unit =
    try f
    catch case scala.util.control.NonFatal(e) => failureLog(step, e)

  def run[A](
      r: EngineRunRequest,
      finalStage: EngineRunning.FinalStage[A]
  ): IO[SplitRunResult[A]] =
    val tenant = r.poolKey.tenant
    IO.uncancelable { poll =>
      IO(acquire(r)).flatMap {
        case Left(reason)   => IO.pure(notStarted(r, reason))
        case Right(claimed) =>
          val held                      = new AtomicBoolean(true)
          val releaseCaller: () => Unit =
            () => if held.compareAndSet(true, false) then callers.release(tenant, r.user)
          val released     = new AtomicBoolean(false)
          val releaseNodes =
            IO(if released.compareAndSet(false, true) then claimed.foreach(_._3.release()))
          val answered = new AtomicReference[Option[() => Unit]](None)
          poll(
            IO.defer(
              new Launch(r, claimed.map(c => (c._1, c._2)), releaseNodes, releaseCaller, answered)
                .run(finalStage)
            )
          )
            .handleErrorWith { e =>
              IO {
                failureLog("run", e)
                answered.get.foreach(close => quietly("close")(close()))
                notStarted[A](r, SplitDecider.PlanFailed)
              }
            }
            .guaranteeCase {
              case Outcome.Succeeded(result) =>
                result.flatMap {
                  case _: SplitRunResult.Answered[?] => releaseNodes
                  case _                             => releaseNodes *> IO(releaseCaller())
                }
              case _ =>
                releaseNodes *> IO(answered.get.foreach(close => quietly("close")(close()))) *>
                  IO(releaseCaller())
            }
      }
    }

  /** The caller and the nodes, each with its exchange address, or why not. */
  private def acquire(
      r: EngineRunRequest
  ): Either[String, Vector[(RunningNode, String, NodeHold)]] =
    if !callers.acquire(r.poolKey.tenant, r.user) then Left(SplitDecider.CallerBusy)
    else
      var claimed          = Vector.empty[(RunningNode, String, NodeHold)]
      def giveBack(): Unit =
        claimed.foreach(c => quietly("release")(c._3.release()))
        quietly("release")(callers.release(r.poolKey.tenant, r.user))
      try
        val roles  = RoleMatcher.preferred(StatementKind.Select)
        val wanted = math.min(r.planned.nodes, engine.maxWorkers)
        val usable = r.slot.nodeId == r.preferred.nodeId && roles.contains(r.preferred.role) &&
          r.slot.idleBesides
        exchangeAddress(r.preferred) match
          case None =>
            giveBack()
            Left(EngineReasons.NoExchange)
          case Some(_) if !usable =>
            giveBack()
            Left(SplitDecider.NodesBusy)
          case Some(address) =>
            claimed = Vector((r.preferred, address, NodeHold.none))
            r.snapshot.nodes
              .filter(n =>
                n.nodeId != r.preferred.nodeId && roles.contains(n.role) &&
                  r.snapshot.loadOf(n.nodeId).routable
              )
              .foreach { n =>
                if claimed.size < wanted then
                  exchangeAddress(n).foreach(a =>
                    nodes.claim(n.nodeId).foreach(h => claimed = claimed :+ (n, a, h))
                  )
              }
            if claimed.size >= 2 then Right(claimed)
            else
              giveBack()
              Left(SplitDecider.NodesBusy)
      catch
        case scala.util.control.NonFatal(e) =>
          giveBack()
          failureLog("claim", e)
          Left(SplitDecider.PlanFailed)

  /** One run once its nodes are held. */
  private final class Launch(
      r: EngineRunRequest,
      claimed: Vector[(RunningNode, String)],
      releaseNodes: IO[Unit],
      releaseCaller: () => Unit,
      answered: AtomicReference[Option[() => Unit]]
  ):
    private val tenant      = r.poolKey.tenant
    private val pool        = r.poolKey.pool
    private val graph       = r.planned.plan.graph
    private val coordinator = claimed.head._1
    private val runId       = newRunId()
    private val startedAt   = clock()
    private val expires     = startedAt + engine.runTimeoutSec * 1000L
    private val deadline    = System.nanoTime() + runTimeout.toNanos
    private val schedule    = Schedule(graph, claimed.size)
    private val tasks       = new AtomicReference[Vector[StatementTask]](Vector.empty)
    private val runTasks    = new AtomicReference[Vector[RunTask]](Vector.empty)

    /** The run's record: its stage count, its tasks and, when its shape is shown, its profile for
      * the console ([[RunProfile]]). `extra` is the final task, which started its duration before
      * now.
      */
    private def record(extra: List[StatementTask] = Nil): SplitRecord =
      SplitRecord(graph.stages.size, tasks.get.toList ++ extra, profile(extra))

    /** The run's profile; None for a policy holder or a run that started no task, and None, logged
      * at ERROR by run id alone, when it cannot be built.
      */
    private def profile(extra: List[StatementTask]): Option[RunProfile] =
      if !r.shapeShown then None
      else
        try
          val now  = clock() - startedAt
          val last = extra.map(t =>
            RunTask(
              graph.finalStage,
              0,
              t.node,
              (now - t.durationMs).max(0L),
              t.durationMs,
              t.status,
              None
            )
          )
          val ran = runTasks.get.toList ++ last
          // A run that ended before any task started has nothing to draw.
          Option.when(ran.nonEmpty)(RunProfile.of(r.planned.facts, graph, ran, now))
        catch
          case scala.util.control.NonFatal(_) =>
            quietly("profile")(EngineRunner.log.error(s"engine run $runId: no run profile"))
            None

    /** What is left of the run's time, and whether it is spent. */
    private def remaining(): FiniteDuration = (deadline - System.nanoTime()).max(0L).nanos
    private def spent(): Boolean            = System.nanoTime() >= deadline

    /** A task's reason as the run reads it: `run_timeout` once the run's time is spent, and for a
      * failed send within [[EngineRunner.ExpiryMargin]] of it. A send's deadline on its node is its
      * credential's expiry, which is the run's (plan 4, `a6a067398`), so a send blocked on a peer
      * fails at the very instant the run's own limit does; read either way, the same run would
      * otherwise end with `run_timeout` or `exchange_send_failed` by a few milliseconds.
      */
    private def atDeadline(reason: String): String =
      if spent() then EngineReasons.RunTimeout
      else if reason == EngineReasons.ExchangeSendFailed &&
        remaining() <= EngineRunner.ExpiryMargin
      then EngineReasons.RunTimeout
      else reason

    /** The run's stage count, for the meters: none for a policy holder ([[EngineRun.shapeShown]]).
      */
    private val stagesShown: Option[Int] = Option.when(r.shapeShown)(graph.stages.size)

    private def taskMeter(status: String): Unit =
      if r.shapeShown then quietly("metrics")(instruments.task(tenant, pool, status))

    private def addTask(t: StatementTask, run: RunTask): Unit =
      tasks.updateAndGet(_ :+ t): Unit
      runTasks.updateAndGet(_ :+ run): Unit
      taskMeter(t.status)

    /** Node `n` closed, once: its exchanges and their rows dropped. Never fails. */
    private val closedNodes =
      new java.util.concurrent.ConcurrentHashMap[String, java.lang.Boolean]()
    private def close(node: RunningNode): IO[Unit] =
      IO.uncancelable(_ =>
        IO.defer(
          if closedNodes.putIfAbsent(node.nodeId, java.lang.Boolean.TRUE) != null then IO.unit
          else
            nodes
              .system(
                node,
                None,
                s"SELECT * FROM system.main.qod_exchange_close(${SqlLiterals.duckdbLiteral(runId)})",
                systemWithin
              )
              .attempt
              .flatMap {
                case Right(SystemRows.Answered(_)) => IO.unit
                case Right(_) => IO(failureLog("close", EngineRunner.CloseFailed))
                case Left(e)  => IO(failureLog("close", e))
              }
        )
      )
    private val closeWorkers: IO[Unit] = claimed.tail.toList.parTraverse_(c => close(c._1))
    private val closeAll: IO[Unit]     = claimed.toList.parTraverse_(c => close(c._1))

    def run[A](
        finalStage: EngineRunning.FinalStage[A]
    ): IO[SplitRunResult[A]] =
      PlanWrite.spec(r.sql, r.planned.snapshot, r.planned.facts, graph, runId) match
        case None       => IO.pure(notStarted(r, EngineReasons.TaskFailed))
        case Some(spec) =>
          IO.race(r.killed, nodes.system(coordinator, r.use, spec.call, systemWithin)).flatMap {
            case Left(_)                          => IO(killed(SplitRecord(0, Nil)))
            case Right(SystemRows.Answered(rows)) =>
              PlanWrite.tasks(rows, graph) match
                case Left(_) =>
                  IO {
                    quietly("writer")(EngineRunner.log.error(EngineRunner.WriterAnswerMismatch))
                    writerRefused(r, "other")
                  }
                case Right(written) => pinned(spec.clock, written, finalStage)
            case Right(SystemRows.Refused(message)) =>
              IO.pure(writerRefused(r, PlanWrite.refusal(message)))
            case Right(SystemRows.Failed)   => IO.pure(notStarted(r, SplitDecider.PlanFailed))
            case Right(SystemRows.TimedOut) => IO.pure(notStarted(r, SplitDecider.Timeout))
          }

    /** The pin, renewed while the run goes on; the opens, the stages and the final stage under it.
      * It is held until the run ends without an answer, or until its answer is closed: the final
      * stage reads the tables at the run's snapshot while its rows stream, and an expiry run in
      * between could delete the files it reads. Released once, whichever comes first.
      */
    private def pinned[A](
        clock0: Clock,
        written: Vector[Vector[String]],
        finalStage: EngineRunning.FinalStage[A]
    ): IO[SplitRunResult[A]] =
      val directives = new Directives(
        schedule,
        claimed.map((n, a) => RunNode(n.nodeId, a)),
        runId,
        StageClock(clock0.start, clock0.timeZone, clock0.calendar),
        expires,
        signer,
        compression
      )
      val pin = r.planned.snapshot.fold(IO.unit)(s =>
        IO.blocking {
          pins.sweep()
          pins.pin(runId, tenant, r.poolKey.tenantDb, s, SplitPinStore.LeaseSec)
        }
      )
      val unpin = IO.blocking(pins.unpin(runId)).handleError(e => failureLog("unpin", e))
      val renew =
        (IO.sleep(SplitPinStore.RenewSec.seconds) *>
          IO.blocking(pins.renew(runId, SplitPinStore.LeaseSec))
            .handleError(e => failureLog("renew", e))).foreverM
      IO.uncancelable { poll =>
        pin.attempt.flatMap {
          case Left(e)  => IO(failureLog("pin", e)).as(notStarted[A](r, SplitDecider.PlanFailed))
          case Right(_) =>
            renew.start.flatMap { renewing =>
              val unpinned          = new AtomicBoolean(false)
              val release: IO[Unit] = IO.defer(
                if unpinned.compareAndSet(false, true) then renewing.cancel *> unpin else IO.unit
              )
              val work = IO.defer(
                opened(directives)
                  .flatMap {
                    case Left(reason) => IO.pure(Left(reason))
                    case Right(())    => stages(directives, written)
                  }
                  .timeoutTo(remaining(), IO.pure(Left(EngineReasons.RunTimeout)))
              )
              poll(IO.race(r.killed, work))
                .guarantee(closeWorkers *> releaseNodes)
                .flatMap {
                  case Left(_)                               => closeAll *> IO(killed(record()))
                  case Right(Left(EngineRunner.Interrupted)) => closeAll *> IO(killed(record()))
                  case Right(Left(reason)) => closeAll.as(ended[A](reason, record()))
                  case Right(Right(state)) =>
                    poll(finished(directives, written, state, finalStage, release)).flatMap {
                      case Right(answer) =>
                        IO { quietly("feedback")(completed(answer.record, state)); answer }
                      case Left((EngineRunner.Interrupted, rec)) => IO(killed(rec))
                      case Left((reason, rec))                   => IO(ended[A](reason, rec))
                    }
                }
                .handleErrorWith { e =>
                  IO(failureLog("run", e)) *> closeAll.as(
                    ended[A](EngineReasons.TaskFailed, record())
                  )
                }
                .onCancel(closeAnswer *> closeAll)
                .guaranteeCase {
                  // An answer releases the pin when it is closed (`finished`).
                  case Outcome.Succeeded(result) =>
                    result.flatMap {
                      case _: SplitRunResult.Answered[?] => IO.unit
                      case _                             => release
                    }
                  case _ => release
                }
            }
        }
      }

    private def closeAnswer: IO[Unit] =
      IO(answered.get.foreach(close => quietly("close")(close())))

    /** Every receiving node opened, or the reason the run ends: `exchange_open_failed` when a node
      * refused or failed, else `timeout` when one outlasted its bound (load, which cools nothing).
      */
    private def opened(directives: Directives): IO[Either[String, Unit]] =
      directives.receiving
        .parTraverse { n =>
          val text = directives.open(n).getOrElse("")
          nodes
            .system(
              claimed(n)._1,
              None,
              s"SELECT * FROM system.main.qod_exchange_open(${SqlLiterals.duckdbLiteral(text)})",
              systemWithin
            )
            .attempt
            .map {
              case Right(SystemRows.Answered(_)) => None
              case Right(SystemRows.TimedOut)    => Some(EngineReasons.Timeout)
              case Right(_)                      => Some(EngineReasons.ExchangeOpen)
              case Left(e)                       =>
                failureLog("open", e)
                Some(EngineReasons.ExchangeOpen)
            }
        }
        .map { ends =>
          val reasons = ends.flatten
          if reasons.isEmpty then Right(())
          else if reasons.contains(EngineReasons.ExchangeOpen) then Left(EngineReasons.ExchangeOpen)
          else Left(EngineReasons.Timeout)
        }

    /** Every stage but the final one, run: the state once each task answered, or the first end's
      * reason. Each claimed node runs one task at a time, taking the next its place in the schedule
      * lets it run ([[RunState.next]]); a task's end comes back on a queue, so the loop hands out
      * the next tasks as each one answers. Any end but an answer, or a cancel, cancels every task
      * still running, which cancels its statement on its node.
      */
    private def stages(
        directives: Directives,
        written: Vector[Vector[String]]
    ): IO[Either[String, RunState]] =
      (
        Queue.unbounded[IO, EngineRunner.Done],
        Ref.of[IO, List[Fiber[IO, Throwable, Unit]]](Nil)
      ).tupled
        .flatMap { (ends, fibers) =>
          def launch(s: Int, t: Int, n: Int, state: RunState): IO[Unit] =
            val node      = claimed(n)._1
            val directive = directives.task(s, t, n, state)
            val body      = StageDirective.check(directive) match
              case Some(rule) =>
                IO(failureLog("directive", EngineRunner.BadDirective(rule))) *>
                  ends.offer(
                    EngineRunner.Done(
                      s,
                      t,
                      n,
                      TaskAnswer.Ended(EngineReasons.TaskFailed),
                      0L,
                      clock() - startedAt
                    )
                  )
              case None =>
                IO(clock()).flatMap { t0 =>
                  nodes
                    .task(node, r.principal.forStage(directive), written(s)(t))
                    .handleError { e =>
                      failureLog("task", e)
                      TaskAnswer.Ended(EngineReasons.TaskFailed)
                    }
                    .flatMap(answer =>
                      ends.offer(
                        EngineRunner.Done(s, t, n, answer, clock() - t0, t0 - startedAt)
                      )
                    )
                    .onCancel(
                      IO {
                        val ms = clock() - t0
                        addTask(
                          StatementTask(
                            node.nodeId,
                            EngineRun.StageTask,
                            ms,
                            StatementTask.Cancelled
                          ),
                          RunTask(
                            s,
                            t,
                            node.nodeId,
                            t0 - startedAt,
                            ms,
                            StatementTask.Cancelled,
                            None
                          )
                        )
                      }
                    )
                }
            // Started and kept for the cleanup below as one step a cancel cannot split: a task
            // started but not kept would run on after the run ended. The task itself stays
            // cancelable.
            IO.uncancelable(_ => body.start.flatMap(f => fibers.update(f :: _)))
          def dispatch(state: RunState): IO[RunState] =
            (0 until claimed.size).toList.foldLeftM(state) { (st, n) =>
              st.next(n) match
                case Some((s, t)) =>
                  val next = st.start(s, t, n)
                  launch(s, t, n, next).as(next)
                case None => IO.pure(st)
            }
          def loop(state: RunState): IO[Either[String, RunState]] =
            if state.remaining == 0 then IO.pure(Right(state))
            else
              dispatch(state).flatMap { st =>
                // Nothing running and nothing ready: a graph whose stages cannot all start.
                if st.running.isEmpty then IO.pure(Left(EngineReasons.TaskFailed))
                else
                  ends.take.flatMap { d =>
                    val node = claimed(d.node)._1.nodeId
                    def ran(status: String, sent: Option[List[SentRows]]): RunTask =
                      RunTask(d.stage, d.task, node, d.startMs, d.ms, status, sent)
                    d.answer match
                      case TaskAnswer.Sent(rows) =>
                        val bytes = rows.map(_.bytes).sum
                        IO {
                          addTask(
                            StatementTask(node, EngineRun.StageTask, d.ms, StatementTask.Ok),
                            ran(StatementTask.Ok, Some(rows))
                          )
                          quietly("rates")(rates.learn(r.poolKey, bytes, d.ms))
                          // A policy holder's streams follow its stage graph: kept out, as its tasks.
                          if r.shapeShown then
                            quietly("metrics")(
                              rows.foreach(s =>
                                instruments.stream(r.poolKey.tenant, r.poolKey.pool, s.bytes, d.ms)
                              )
                            )
                        } *> (st.finish(d.stage, d.task, d.node, rows) match
                          case Left(_)     => IO.pure(Left(EngineReasons.TaskFailed))
                          case Right(next) =>
                            GatherGuard.overrun(
                              graph,
                              r.planned.plan.plannedBytes,
                              Some(r.planned.plan.readBytes),
                              next.exchangeBytes
                            ) match
                              case Some(o) =>
                                IO(
                                  quietly("overrun")(
                                    EngineRunner.log.warn(
                                      s"engine run $runId: gather ${o.exchange} received ${o.sent}" +
                                        s" bytes, past its limit of ${o.limit.toLong} bytes;" +
                                        " the statement reruns on one node"
                                    )
                                  )
                                ).as(Left(EngineReasons.GatherOverrun))
                              case None => loop(next))
                      case TaskAnswer.Interrupted =>
                        IO(
                          addTask(
                            StatementTask(node, EngineRun.StageTask, d.ms, StatementTask.Cancelled),
                            ran(StatementTask.Cancelled, None)
                          )
                        ).as(Left(EngineRunner.Interrupted))
                      case TaskAnswer.Ended(reason) =>
                        val status =
                          if reason == EngineReasons.TaskRefused then StatementTask.Refused
                          else StatementTask.Failed
                        IO(
                          addTask(
                            StatementTask(node, EngineRun.StageTask, d.ms, status),
                            ran(status, None)
                          )
                        )
                          .as(Left(atDeadline(reason)))
                  }
              }
          loop(RunState.start(schedule))
            .guarantee(fibers.get.flatMap(_.parTraverse_(_.cancel)))
        }

    /** The final stage, sent and answered: its answer (Right), or the reason the run ends and its
      * record (Left). A kill or the run's deadline, whichever comes first, stops it: before the
      * send, nothing is sent; once sent, the door's call has the node interrupt the statement
      * ([[EngineRunning.FinalStage]]) and still ends with the node's answer, so the run ends
      * through that answer, never past it, and an answer that arrived meanwhile is closed. A stop
      * by a kill ends the run as killed, one by the deadline with `run_timeout`. An answer keeps
      * the pin until it is closed: closing it runs `release`.
      */
    private def finished[A](
        directives: Directives,
        written: Vector[Vector[String]],
        state: RunState,
        finalStage: EngineRunning.FinalStage[A],
        release: IO[Unit]
    ): IO[Either[(String, SplitRecord), SplitRunResult.Answered[A]]] =
      val last      = graph.finalStage
      val directive = directives.task(last, 0, 0, state)
      Deferred[IO, String].flatMap { stop =>
        // How the run stops its final stage: the end a kill or the deadline gives it.
        val watch = IO
          .race(r.killed, IO.sleep(remaining()))
          .flatMap(w =>
            stop.complete(if w.isLeft then EngineRunner.Interrupted else EngineReasons.RunTimeout)
          )
          .void
        val interrupt: DeferredSource[IO, Unit] = new DeferredSource[IO, Unit]:
          def get: IO[Unit]            = stop.get.void
          def tryGet: IO[Option[Unit]] = stop.tryGet.map(_.void)
        IO.uncancelable { poll =>
          watch.background.surround(
            IO(clock()).flatMap { c0 =>
              poll(IO.unit) *> stop.tryGet.flatMap {
                // Stopped before the send: nothing sent.
                case Some(why) => closeAll.as(Left(why -> record()))
                case None      =>
                  finalStage(
                    coordinator,
                    written(last)(0),
                    r.principal.forStage(directive),
                    interrupt
                  ).attempt.flatMap(answer =>
                    stop.tryGet.flatMap(stopped => settled(answer, stopped, c0, release))
                  )
              }
            }
          )
        }
      }

    /** The run's end once its final stage answered, `stopped` naming a kill's or the deadline's end
      * when either came first. An answer runs `release` when it is closed.
      */
    private def settled[A](
        answer: Either[Throwable, NodeOutcome[A]],
        stopped: Option[String],
        c0: Long,
        release: IO[Unit]
    ): IO[Either[(String, SplitRecord), SplitRunResult.Answered[A]]] =
      def ends(task: StatementTask, reason: String) =
        IO(taskMeter(task.status)) *> closeAll.as(Left(reason -> record(List(task))))
      def task(latency: Long, status: String) =
        StatementTask(coordinator.nodeId, EngineRun.FinalTask, latency, status)
      answer match
        case Right(NodeOutcome.Ok(_, latency, close)) if stopped.isDefined || spent() =>
          // Answered once stopped or past the run's time, before any byte went out: closed, and
          // the run ends.
          IO(quietly("close")(close())) *>
            ends(task(latency, StatementTask.Ok), stopped.getOrElse(EngineReasons.RunTimeout))
        case Right(NodeOutcome.Ok(value, latency, close)) =>
          val ran = task(latency, StatementTask.Ok)
          taskMeter(StatementTask.Ok)
          val done                = new AtomicBoolean(false)
          val cut                 = new AtomicReference[() => Unit](() => ())
          val closeIt: () => Unit = () =>
            if done.compareAndSet(false, true) then
              try
                cut.get()()
                close()
              finally
                releaseCaller()
                (closeAll *> release).unsafeRunAndForget()(using
                  cats.effect.unsafe.implicits.global
                )
          answered.set(Some(closeIt))
          // An answer still open when the run's time is spent is closed: the client then reads
          // an error after the rows it received, and the statement never runs again.
          val cutter = IO.sleep(remaining()) *> IO(quietly("close")(closeIt()))
          val cancel = cutter.unsafeRunCancelable()(using cats.effect.unsafe.implicits.global)
          cut.set(() => cancel(): Unit)
          IO.pure(
            Right(SplitRunResult.Answered(value, closeIt, coordinator, latency, record(List(ran))))
          )
        case Right(NodeOutcome.Permanent(message, latency)) if EngineReasons.interrupted(message) =>
          // The node interrupted it: the run's own stop, else a kill on the node.
          ends(
            task(latency, StatementTask.Cancelled),
            stopped.getOrElse(EngineRunner.Interrupted)
          )
        case other =>
          other.swap.foreach(e => failureLog("final", e))
          stopped match
            case Some(why) => ends(task(clock() - c0, StatementTask.Cancelled), why)
            case None      =>
              val reason = other match
                case _ if spent()                             => EngineReasons.RunTimeout
                case Right(NodeOutcome.Permanent(message, _)) =>
                  atDeadline(EngineReasons.ofTask(message))
                case _ => EngineReasons.TaskFailed
              val status =
                if reason == EngineReasons.TaskRefused then StatementTask.Refused
                else StatementTask.Failed
              ends(task(clock() - c0, status), reason)

    /** Feedback, the learned throughput and the meters of a run whose final stage answered. */
    private def completed(rec: SplitRecord, state: RunState): Unit =
      val runMs    = clock() - startedAt
      val baseline = feedback.baseline(r.poolKey, r.shape, r.decision.bytesRead.getOrElse(0L))
      val gain     = feedback.completed(
        r.poolKey,
        r.shape,
        runMs,
        baseline,
        rec.computeMs,
        r.decision.bytesRead.getOrElse(0L)
      )
      instruments.run(tenant, pool, EngineInstruments.Completed, stagesShown, state.bytes)
      gain.foreach(splitInstruments.gain(tenant, pool, _))

    /** A run a kill or a token revocation stopped: it does not run again. */
    private def killed(rec: SplitRecord): SplitRunResult[Nothing] =
      quietly("metrics")(
        instruments.run(tenant, pool, EngineInstruments.Failed, stagesShown, 0L)
      )
      SplitRunResult.Killed(rec)

    private def ended[A](reason: String, rec: SplitRecord): SplitRunResult[A] =
      quietly("feedback")(feedback.ended(r.poolKey, r.shape, reason))
      quietly("metrics") {
        splitInstruments.fallback(tenant, pool, reason)
        instruments.run(tenant, pool, EngineInstruments.Rerun, stagesShown, 0L)
      }
      SplitRunResult.Rerun(reason, rec)

  private def writerRefused[A](r: EngineRunRequest, code: String): SplitRunResult[A] =
    if PlanWrite.Bugs.contains(code) then
      quietly("writer")(
        EngineRunner.log.error(s"engine run: the writer refused the manager's spec: $code")
      )
    quietly("metrics")(instruments.writerRefusal(r.poolKey.tenant, r.poolKey.pool, code))
    notStarted(
      r,
      if code == PlanWrite.PlanDrift then EngineReasons.PlanDrift else SplitDecider.PlanRefused
    )

  private def notStarted[A](r: EngineRunRequest, reason: String): SplitRunResult[A] =
    quietly("feedback")(feedback.ended(r.poolKey, r.shape, reason))
    quietly("metrics")(splitInstruments.fallback(r.poolKey.tenant, r.poolKey.pool, reason))
    SplitRunResult.NotStarted(reason)

object EngineRunner:

  /** How close to the run's limit a failed send reads as the limit itself
    * ([[EngineReasons.RunTimeout]]): the node's deadline and the manager's are the same instant, on
    * two clocks.
    */
  val ExpiryMargin: FiniteDuration = 1.second

  /** The least bound of the run's own statements. */
  val SystemFloor: FiniteDuration = 10.seconds

  private val log = org.slf4j.LoggerFactory.getLogger(classOf[EngineRunner])

  /** What the ERROR log says when the writer's rows are not the plan's tasks: nothing of them. */
  val WriterAnswerMismatch = "engine run: the writer's answer does not list the plan's tasks"

  /** A close the node did not answer, for the failure log (no message of the node's). */
  private object CloseFailed extends Exception("close", null, false, false)

  /** A directive the node would refuse: a bug of the schedule, for the failure log. */
  private final case class BadDirective(rule: String) extends Exception(rule, null, false, false)

  /** The end of a run a node interrupted (a task's or the final stage's statement cancelled on its
    * node): read as a kill, never a reason, so the run does not run again and cools nothing.
    */
  private val Interrupted = "interrupted"

  /** A task's end, as the stage loop takes it: `startMs` after the run's start, lasting `ms`. */
  private final case class Done(
      stage: Int,
      task: Int,
      node: Int,
      answer: TaskAnswer,
      ms: Long,
      startMs: Long
  )
