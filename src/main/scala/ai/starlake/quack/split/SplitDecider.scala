package ai.starlake.quack.split

import ai.starlake.quack.{EngineConfig, SplitConfig}
import ai.starlake.quack.edge.adapter.{PlanningAnswer, SystemRows}
import ai.starlake.quack.edge.authz.NodePrincipal
import ai.starlake.quack.model.{PoolKey, RunningNode, SplitSettings, StatementKind}
import ai.starlake.quack.observability.metrics.SplitInstruments
import ai.starlake.quack.route.{PoolSnapshot, RoleMatcher}
import ai.starlake.quack.split.engine.{
  CostModel,
  EnginePlanned,
  EnginePlanner,
  EnginePlanning,
  EngineReasons,
  EngineSettings,
  EngineStep,
  ExchangeRates,
  ExchangeTypes,
  FactsAnswer,
  KeyRange,
  KeyRangeSql,
  OpBody,
  PlanFacts,
  Prepared
}
import ai.starlake.sql.{IdentifierFold, TooDeep}
import cats.effect.IO

import java.util.concurrent.{ConcurrentHashMap, Semaphore}
import scala.concurrent.duration.*
import scala.util.control.NonFatal

/** One statement's distributed-query decision (spec: "Deciding: one node or several"): `one_node`
  * with the reason it does not split, or `split` (reason `would_split`) with the engine's plan,
  * which the engine runs ([[engine.EngineRunner]]). `basis` is the rate it was judged by, for
  * `qod_split_decisions_total`; `bytesRead` the bytes the planner measured after pruning and before
  * any key range (the statement's own gets, what one node reads), which history keeps and the shape
  * learns from. `pipelineBreaker`: the node answers the statement only once it has read every row
  * it reads ([[SplitDecider.pipelineBreaker]]), so its latency to the first answer is the run's
  * duration; only such a decision teaches a rate (owner, 2026-12-02). False for every decision made
  * before the facts.
  */
final case class SplitDecision(
    decision: String,
    reason: String,
    basis: Option[String],
    bytesRead: Option[Long],
    plan: Option[EnginePlanned],
    pipelineBreaker: Boolean = false
)

object SplitDecision:
  val OneNode    = "one_node"
  val Split      = "split"
  val WouldSplit = "would_split"

  private val Reason = "[a-z_]{1,40}".r

  def oneNode(
      reason: String,
      basis: Option[String] = None,
      bytesRead: Option[Long] = None,
      pipelineBreaker: Boolean = false
  ): SplitDecision =
    SplitDecision(OneNode, label(reason), basis, bytesRead, None, pipelineBreaker)

  /** A reason as metrics and history take it: the spec's, the planner's and the node's reasons are
    * short snake_case words; anything else reads `other`, so no text a node wrote reaches a label
    * or a history cell.
    */
  def label(reason: String): String =
    if reason != null && Reason.matches(reason) then reason else "other"

/** What the router knows of a statement when it asks for the decision: the pool, its kind on the
  * wire, its session catalog (`alias`) and USE prelude, the routing snapshot and the node the
  * router picked (the coordinator), who runs it, the text it sends the node (`sql`, the policy
  * steps applied), the tables it reads (folded `catalog.schema.table`, from `RoutingRefs`), its
  * shape, kind and session state.
  */
final case class SplitRequest(
    poolKey: PoolKey,
    kindWire: String,
    alias: Option[String],
    use: Option[String],
    snapshot: PoolSnapshot,
    node: RunningNode,
    principal: NodePrincipal,
    user: String,
    sql: String,
    reads: Set[String],
    shape: Option[String],
    kind: StatementKind,
    txOpen: Boolean,
    multiStatement: Boolean
)

/** The decision as the router asks for it. */
trait SplitDecisions:

  /** Whether `poolKey`'s statements are decided at all: the pool's `split` and the kill switch. */
  def wants(poolKey: PoolKey): Boolean

  /** None when the pool does not want it; never fails. */
  def decide(request: SplitRequest): IO[Option[SplitDecision]]

  /** How a decided statement ended (`durationMs`: the node's latency to its first answer): what the
    * shape learns from.
    */
  def learn(
      poolKey: PoolKey,
      shape: Option[String],
      status: String,
      durationMs: Long,
      decision: SplitDecision
  ): Unit

object SplitDecisions:

  /** Asks nothing: the router's default, and every spec's that does not test the decision. */
  val Off: SplitDecisions = new SplitDecisions:
    def wants(poolKey: PoolKey): Boolean                         = false
    def decide(request: SplitRequest): IO[Option[SplitDecision]] = IO.pure(None)
    def learn(
        poolKey: PoolKey,
        shape: Option[String],
        status: String,
        durationMs: Long,
        decision: SplitDecision
    ): Unit = ()

/** The spec's steps 2 to 4 for one statement, in order:
  *
  *   1. The gate: a lone SELECT outside a transaction; every node of the pool that can read serving
  *      the exchange (`exchangeAddress`, else `no_exchange`); at least 2 idle nodes that can read;
  *      a caller running no other distributed query ([[SplitCallers]]); tables of the pool's
  *      DuckLake catalog, sized from `ducklake_table_stats` ([[SplitCatalogAccess.cachedSizes]],
  *      else [[SplitCatalogAccess.currentSizes]]); the largest over `QOD_SPLIT_MIN_BYTES`; and the
  *      shortcut: the rate times the tables' whole size reaching `QOD_SPLIT_MIN_SECONDS`.
  *   2. The facts call on the coordinator under a `facts` handle (`planning`), read by
  *      [[PlanFacts.read]]: text past [[PlanFacts.MaxTextBytes]] is `facts_too_large`, never
  *      parsed; an answer it cannot read is `facts_unreadable` (quiet: the check compares type
  *      names as text, so an alias can over-refuse); a refusal of the node's is its code.
  *   3. The engine's planner in two steps: [[EnginePlanner.prepare]] at the catalog's current
  *      snapshot, on the idle nodes, with the pool's cost model ([[ExchangeRates.model]]), under
  *      the catalog's permit; when it asks one, the key range read ([[engine.KeyRangeSql]]) on the
  *      coordinator as the system principal, within half of what is left of the planning bound and
  *      never more than half of `QOD_SPLIT_PLAN_TIMEOUT_MS` (a read that fails, is refused or times
  *      out leaves the plan without ranges); then [[EnginePlanner.finish]], under the permit again
  *      when it narrows a fact (busy: without ranges). Each step inside [[TooDeep.orElse]]
  *      (`plan_too_deep`); a catalog read that throws is `plan_failed`.
  *   4. The rule, in the spec's order: cooling down; then a refusal of the planner's
  *      (`invalid_graph`, a planner bug, logged at ERROR); then a column a producer stage would
  *      send that the exchange cannot carry (`exchange_type`, [[ExchangeTypes.uncarried]]); then
  *      the predicted single-node time against `QOD_SPLIT_MIN_SECONDS` and the predicted
  *      distributed time against it divided by `QOD_SPLIT_MIN_GAIN` (`not_worth_it`); then split.
  *
  * Two bounds, so the decision adds at most `QOD_SPLIT_GATE_TIMEOUT_MS` plus
  * `QOD_SPLIT_PLAN_TIMEOUT_MS` to a statement: the gate's catalog lookup and size read get
  * `QOD_SPLIT_GATE_TIMEOUT_MS` (50 ms by default, small because every lone SELECT whose sizes the
  * cache does not hold waits for it, those that never distribute included), and the facts call, the
  * key range read and the planner together, only for a statement past the gate, get one deadline of
  * `QOD_SPLIT_PLAN_TIMEOUT_MS`. Past either the statement runs on one node (`timeout`) and its
  * shape does not cool: a timeout says the host is loaded, not that the shape is slow, so the
  * shape's next statement is decided again, which costs it the bounds again. Every read that
  * reaches the catalog's Postgres (a size the cache misses, the snapshot, the planner's reads)
  * holds the catalog's permit, one per catalog, so a decision takes at most one of the reader's two
  * connections; a size answered from the cache takes no permit. A read past its bound runs on and
  * keeps the permit until it ends: each JDBC read waits up to the reader pool's 5 s connection
  * timeout, then runs up to [[SplitCatalog.QueryTimeoutSec]], and the catalog's decisions that need
  * a read meanwhile answer `planner_busy`. A failure answers one node with its step's reason (the
  * gate's `unknown_size`, the facts call's and planner's `plan_failed`), a failure counting a
  * decision keeps the decision, and each is logged without its message
  * ([[SplitDecider.FailureLog]]). Each decision is counted ([[SplitInstruments]]).
  */
final class SplitDecider(
    cfg: SplitConfig,
    engine: EngineConfig,
    settingsOf: PoolKey => Option[SplitSettings],
    catalogOf: PoolKey => Option[SplitCatalogAccess],
    planning: SplitDecider.Planning,
    exchangeAddress: RunningNode => Option[String],
    rates: ExchangeRates,
    stats: ShapeStats,
    callers: SplitCallers,
    instruments: SplitInstruments,
    keyRanges: SplitDecider.KeyRangeRead,
    planner: SplitDecider.Planner = EnginePlanner.prepare,
    finisher: SplitDecider.Finisher = EnginePlanner.finish,
    failureLog: SplitDecider.FailureLog = SplitDecider.FailureLog.default,
    rangeLog: SplitDecider.FailureLog = SplitDecider.FailureLog.keyRanges
) extends SplitDecisions:
  import SplitDecider.*
  import SplitDecision.oneNode

  private val gateWithin: FiniteDuration = cfg.gateTimeoutMs.millis
  private val within: FiniteDuration     = cfg.planTimeoutMs.millis
  private val settings: EngineSettings   = EngineSettings.of(engine, cfg)
  private val permits                    = new ConcurrentHashMap[(String, String), Semaphore]()

  def wants(poolKey: PoolKey): Boolean = cfg.enabled && settingsOf(poolKey).exists(_.enabled)

  /** None when the pool does not want it. Never fails: `wants`, the decision and its counting all
    * run inside the IO, and a failure answers one node with its step's reason (the gate's
    * `unknown_size`, the facts call's and planner's `plan_failed`), a failure counting a decision
    * keeps it, and each is logged without its message ([[SplitDecider.FailureLog]]).
    */
  def decide(request: SplitRequest): IO[Option[SplitDecision]] =
    IO.defer {
      if !wants(request.poolKey) then IO.pure(None)
      else
        IO.defer(run(request))
          .handleError { e =>
            failureLog("decide", e)
            oneNode(PlanFailed)
          }
          .flatTap(d => IO(count(request.poolKey, d)).handleError(e => failureLog("count", e)))
          .map(Some(_))
    }.handleError { e =>
      failureLog("decide", e)
      Some(oneNode(PlanFailed))
    }

  /** A statement that ran on one node teaches. A measured `ok` run teaches its duration over its
    * bytes after pruning only when the duration is the run's: the router's duration is the node's
    * latency to its first answer, which follows the whole run only behind a pipeline breaker
    * ([[SplitDecision.pipelineBreaker]]). A result that streams is answered after its first chunk,
    * so it would teach a rate far too low: such a shape teaches nothing and keeps the pool's median
    * or the default rate (owner, 2026-12-02). A distributed run teaches nothing here: its feedback
    * is [[SplitFeedback]]'s.
    */
  def learn(
      poolKey: PoolKey,
      shape: Option[String],
      status: String,
      durationMs: Long,
      decision: SplitDecision
  ): Unit =
    if status == "ok" && decision.pipelineBreaker then
      for
        s <- shape
        b <- decision.bytesRead
      do stats.learn(poolKey, s, durationMs, b)

  private def count(poolKey: PoolKey, d: SplitDecision): Unit =
    d.basis.foreach(b => instruments.decision(poolKey.tenant, poolKey.pool, d.decision, b))
    if d.decision == SplitDecision.OneNode then
      instruments.fallback(poolKey.tenant, poolKey.pool, d.reason)

  private def run(r: SplitRequest): IO[SplitDecision] =
    val key = r.poolKey
    if r.kind != StatementKind.Select || r.txOpen || r.multiStatement then
      IO.pure(oneNode(NotALoneSelect))
    else if !exchanges(r.snapshot, exchangeAddress) then IO.pure(oneNode(NoExchange))
    else if idleNodes(r.snapshot) < 2 then IO.pure(oneNode(NodesBusy))
    else if callers.busy(key.tenant, r.user) then IO.pure(oneNode(CallerBusy))
    // A shape the rule judged not worth splitting a moment ago skips its facts call.
    else if r.shape.exists(stats.quieted(key, _)) then
      IO.pure(oneNode(NotWorthIt, Some(Remembered)))
    else
      r.alias.filter(_ => r.kindWire == DuckLakeKind) match
        case None        => IO.pure(oneNode(UnknownSize))
        case Some(alias) =>
          val names = tablesIn(alias, r.reads)
          if names.isEmpty then IO.pure(oneNode(UnknownSize)) else gate(r, alias, names)

  /** The gate's sizes and shortcut; past them, the facts call. The catalog lookup (its first call
    * per tenant-db builds the reader's pool) and the size read run on a blocking thread within
    * `QOD_SPLIT_GATE_TIMEOUT_MS`; a size the cache holds is read without the catalog's permit. A
    * miss reads `ducklake_table_stats` in one statement; past the bound the statement runs on one
    * node (`timeout`) and the read, run on, fills the cache for the next.
    */
  private def gate(
      r: SplitRequest,
      alias: String,
      names: Set[(String, String)]
  ): IO[SplitDecision] =
    type Sized = Either[String, (SplitCatalogAccess, Map[(String, String), Long])]
    val read: IO[Sized] = IO.blocking {
      catalogOf(r.poolKey) match
        case None      => Left(UnknownSize)
        case Some(cat) =>
          cat
            .cachedSizes(names)
            .orElse(withPermit(r.poolKey)(cat.currentSizes(names)))
            .map(sizes => cat -> sizes)
            .toRight(PlannerBusy)
    }
    val onError: Throwable => Sized = e =>
      failureLog("gate", e)
      Left(UnknownSize)
    bounded[Sized](read, gateWithin, onError, Left(Timeout)).flatMap {
      case Left(reason)                       => IO.pure(oneNode(reason))
      case Right((_, sizes)) if sizes.isEmpty => IO.pure(oneNode(UnknownSize))
      case Right((cat, sizes))                =>
        val rate = stats.rate(r.poolKey, r.shape, cfg.defaultSecPerGib)
        if sizes.values.max <= cfg.minBytes then IO.pure(oneNode(NotWorthIt))
        else if seconds(sizes.values.sum, rate) < cfg.minSeconds then
          IO.pure(oneNode(NotWorthIt, Some(Gate)))
        else plan(r, alias, cat, rate)
    }

  /** The facts call on the coordinator, then the planner on its facts with the key range read
    * between its two steps, under one deadline: `QOD_SPLIT_PLAN_TIMEOUT_MS` for all of them
    * together, timed into `qod_split_decide_duration_ms`; a failure to record the time keeps the
    * decision.
    */
  private def plan(
      r: SplitRequest,
      alias: String,
      cat: SplitCatalogAccess,
      rate: Rate
  ): IO[SplitDecision] =
    // The deadline the facts call and both of the planner's steps share: the key range read is
    // bounded by what is left of it.
    val planned = IO.monotonic.flatMap { start =>
      IO
        .defer(
          planning(r.node, r.use, r.sql, r.principal, within, e => failureLog("facts_call", e))
        )
        .handleError { e =>
          failureLog("facts_call", e)
          PlanningAnswer.Failed
        }
        .flatMap {
          case PlanningAnswer.Refused        => IO.pure(oneNode(PlanRefused))
          case PlanningAnswer.Failed         => IO.pure(oneNode(PlanFailed))
          case PlanningAnswer.TimedOut       => IO.pure(oneNode(Timeout))
          case PlanningAnswer.Answered(text) =>
            PlanFacts.read(text) match
              case Left(_)                             => IO.pure(oneNode(FactsUnreadable))
              case Right(FactsAnswer.Refused(code))    => IO.pure(oneNode(code))
              case Right(FactsAnswer.Described(facts)) =>
                measure(r, alias, cat, rate, facts, start + within)
        }
    }
    val onError: Throwable => SplitDecision = e =>
      failureLog("planning", e)
      oneNode(PlanFailed)
    for
      start <- IO.monotonic
      d     <- bounded[SplitDecision](planned, within, onError, oneNode(Timeout))
      end   <- IO.monotonic
      _     <- IO(
        instruments.decideDuration(
          r.poolKey.tenant,
          r.poolKey.pool,
          if d.decision == SplitDecision.Split then SplitDecision.Split else SplitDecision.OneNode,
          (end - start).toNanos / 1e6
        )
      ).handleError(e => failureLog("count", e))
    yield d

  /** The planner in two steps around the key range read ([[engine.KeyRanges]]): at the catalog's
    * current snapshot, read after the facts call, on the idle nodes and the pool's cost model. Each
    * step recurses over the facts, so each runs inside [[TooDeep.orElse]] on the thread that
    * recurses; a throw (a catalog read of [[engine.Leaves]]) is `plan_failed`.
    */
  private def measure(
      r: SplitRequest,
      alias: String,
      cat: SplitCatalogAccess,
      rate: Rate,
      facts: PlanFacts,
      deadline: FiniteDuration
  ): IO[SplitDecision] =
    val idle   = idleNodes(r.snapshot)
    val cost   = rates.model(r.poolKey, rate.secPerGib)
    val answer = Right(FactsAnswer.Described(facts))
    IO.blocking {
      withPermit[Either[String, (Long, Either[EnginePlanning, (Prepared, String)])]](r.poolKey) {
        cat.currentSnapshot() match
          case None           => Left(UnknownSize)
          case Some(snapshot) =>
            Right(snapshot -> deep {
              planner(answer, cat, alias, snapshot, idle, settings, cost) match
                case EngineStep.Done(planning)    => Left(planning)
                case EngineStep.Measured(p, None) => Left(finisher(p, Map.empty))
                case EngineStep.Measured(p, Some(_)) if rangesMoot(r, p) =>
                  Left(finisher(p, Map.empty))
                case EngineStep.Measured(p, Some(sql)) => Right(p -> sql)
            }(Left(EnginePlanning(None, Left(PlanFacts.TooDeep)))))
      }.getOrElse(Left(PlannerBusy))
    }.handleError { e =>
      failureLog("planner", e)
      Left(PlanFailed)
    }.flatMap {
      case Left(reason)                       => IO.pure(Left(reason))
      case Right((snapshot, Left(planning)))  => IO.pure(Right(snapshot -> planning))
      case Right((snapshot, Right((p, sql)))) =>
        ranges(r, p, sql, deadline)
          .flatMap(found => finished(r, p, found))
          .map(_.map(snapshot -> _))
    }.map {
      case Left(reason)            => oneNode(reason)
      case Right((snapshot, plan)) =>
        rule(r, rate, facts, snapshot, idle, plan, pipelineBreaker(facts))
    }

  /** Whether [[rule]] answers one node whatever key ranges the read would find, so the read is not
    * worth its round trip: the shape is cooling down (the rule's first answer), or one node reads
    * the facts under `QOD_SPLIT_MIN_SECONDS` (a range narrows what the distributed run reads, never
    * the one-node seconds the rule weighs, so a plan the ranges would find is `not_worth_it`).
    */
  private def rangesMoot(r: SplitRequest, p: Prepared): Boolean =
    r.shape.exists(stats.coolingDown(r.poolKey, _)) ||
      EnginePlanner.oneNodeSec(p) < cfg.minSeconds

  /** `body` inside [[TooDeep.orElse]], `tooDeep` past the depth bound. */
  private def deep[A](body: => A)(tooDeep: => A): A = TooDeep.orElse(tooDeep)(body)

  /** The key range read on the coordinator as the system principal, within half of what is left of
    * the planning deadline and never more than half of `QOD_SPLIT_PLAN_TIMEOUT_MS`: the ranges it
    * answers by ask. A read that fails, is refused (noted at ERROR: the manager's own SQL refused,
    * or the node failed to run it), times out or answers rows it cannot read gives no range. Never
    * fails.
    */
  private def ranges(
      r: SplitRequest,
      p: Prepared,
      sql: String,
      deadline: FiniteDuration
  ): IO[Map[Int, KeyRange]] =
    IO.monotonic.flatMap { now =>
      val bound = (within / 2).min((deadline - now) / 2)
      if bound <= Duration.Zero then IO.pure(Map.empty[Int, KeyRange])
      else
        IO.defer(keyRanges(r.node, None, sql, bound, e => rangeLog("key_ranges", e)))
          .timeoutTo(bound, IO.pure(SystemRows.TimedOut))
          .map {
            case SystemRows.Answered(rows) => KeyRangeSql.read(rows, p.asks)
            case SystemRows.Refused(_)     =>
              rangeLog.note("key_ranges", "refused", RefusedReadMeaning)
              Map.empty[Int, KeyRange]
            case _ => Map.empty[Int, KeyRange]
          }
          .handleError { e =>
            rangeLog("key_ranges", e)
            Map.empty[Int, KeyRange]
          }
    }

  /** The planner's second step: with no range at once, as it reads no catalog; with ranges under
    * the catalog's permit (narrowing reads statistics), or with no range when another decision
    * holds it. A throw is `plan_failed`.
    */
  private def finished(
      r: SplitRequest,
      p: Prepared,
      found: Map[Int, KeyRange]
  ): IO[Either[String, EnginePlanning]] =
    def run(ranges: Map[Int, KeyRange]): EnginePlanning =
      deep(finisher(p, ranges))(EnginePlanning(None, Left(PlanFacts.TooDeep)))
    IO.blocking {
      if found.isEmpty then Right(run(Map.empty))
      else Right(withPermit(r.poolKey)(run(found)).getOrElse(run(Map.empty)))
    }.handleError { e =>
      failureLog("planner", e)
      Left(PlanFailed)
    }

  /** Step 4, in the spec's order (owner, 2026-12-02): the cool-down; then a refusal of the
    * planner's; then a type the exchange cannot carry; then the predicted single-node time against
    * `QOD_SPLIT_MIN_SECONDS` and the predicted distributed time against it over
    * `QOD_SPLIT_MIN_GAIN`; then split. Each answer carries the bytes the planner measured and
    * whether the statement's first answer follows its whole run.
    */
  private def rule(
      r: SplitRequest,
      rate: Rate,
      facts: PlanFacts,
      snapshot: Long,
      idle: Int,
      p: EnginePlanning,
      breaker: Boolean
  ): SplitDecision =
    val bytes = p.bytesRead.filter(_ > 0)
    val basis = Some(rate.basis.label)
    if r.shape.exists(stats.coolingDown(r.poolKey, _)) then
      oneNode(CoolingDown, Some(CoolingDown), bytes, breaker)
    else
      // The plan the key ranges narrowed was refused invalid_graph and the plan with none answers:
      // the bug is the same, though the statement does not pay for it.
      if p.rangedRefusal.contains(InvalidGraph) then
        failureLog.note(
          "planner with key ranges",
          InvalidGraph,
          InvalidGraphMeaning,
          "the plan with no key range answers"
        )
      // Likewise for the plan running the chosen shares, the plan with no share answering.
      if p.sharedRefusal.contains(InvalidGraph) then
        failureLog.note(
          "planner with shared scans",
          InvalidGraph,
          InvalidGraphMeaning,
          "the plan with no share answers"
        )
      p.outcome match
        case Left(reason) =>
          if reason == InvalidGraph then
            failureLog.note("planner", InvalidGraph, InvalidGraphMeaning)
          oneNode(reason, bytesRead = bytes, pipelineBreaker = breaker)
        case Right(plan) =>
          val oneNodeSec = p.oneNodeSec.getOrElse(0.0)
          if ExchangeTypes.uncarried(facts, plan.graph).isDefined then
            oneNode(ExchangeType, bytesRead = bytes, pipelineBreaker = breaker)
          else if oneNodeSec < cfg.minSeconds || oneNodeSec < plan.predictedSec * cfg.minGain then
            r.shape.foreach(stats.quiet(r.poolKey, _))
            oneNode(NotWorthIt, basis, bytes, breaker)
          else
            SplitDecision(
              SplitDecision.Split,
              SplitDecision.WouldSplit,
              basis,
              bytes,
              Some(EnginePlanned(facts, plan, Some(snapshot), idle)),
              breaker
            )

  /** `f` under the catalog's permit, or None when another decision holds it. */
  private def withPermit[A](key: PoolKey)(f: => A): Option[A] =
    val permit = permits.computeIfAbsent((key.tenant, key.tenantDb), _ => new Semaphore(1))
    if !permit.tryAcquire() then None
    else
      try Some(f)
      finally permit.release()

  /** `io` within `bound`: the answer is the run's (`onError` of a failure); past it `onTimeout`,
    * and the run is cancelled in the background. A cancel of the caller cancels the run too, so the
    * decision's own fibers do not outlive it. A blocking read or the planner cannot be interrupted,
    * so it runs to its end, keeping the catalog's permit until then, and its result is dropped,
    * though a size it read still fills the cache.
    */
  private def bounded[A](
      io: IO[A],
      bound: FiniteDuration,
      onError: Throwable => A,
      onTimeout: A
  ): IO[A] =
    IO.uncancelable { poll =>
      io.handleError(onError).start.flatMap { fiber =>
        poll(fiber.joinWithNever.timeoutTo(bound, fiber.cancel.start.as(onTimeout)))
          .onCancel(fiber.cancel.start.void)
      }
    }

  private def seconds(bytes: Long, rate: Rate): Double = bytes / ShapeStats.Gib * rate.secPerGib

object SplitDecider:

  /** Logs a decision's failure at ERROR, at most once per `everyMs` for each step and exception
    * class: the step, the class and the stack frames, never a message (a parse or JDBC message can
    * quote the statement's tables or filter values) and never the exception itself, which slf4j
    * would print whole. Never throws.
    */
  final class FailureLog(
      log: org.slf4j.Logger,
      clock: () => Long,
      everyMs: Long,
      // What failed, and what follows a failure: the decision's by default (plan C's line).
      subject: String = "split decision",
      consequence: String = "the statement runs on one node"
  ):
    private val last = new ConcurrentHashMap[(String, String), java.lang.Long]()

    def apply(step: String, e: Throwable): Unit =
      try
        val key = (step, e.getClass.getName)
        if due(key) then
          log.error(
            s"$subject: $step failed with ${key._2}; $consequence " +
              s"(cause not shown: it can quote the statement)\n${FailureLog.frames(e)}"
          )
      catch case NonFatal(_) => ()

    /** Logs that `step` answered `what` (a fixed code, never text of the statement's) and what such
      * an answer means (`meaning`, a fixed text), at ERROR, at most once per `everyMs` for each
      * step and code: an answer that should not occur, a bug of the manager's (the planner's
      * `invalid_graph`) or a key range read the node refused. Never throws.
      */
    def note(step: String, what: String, meaning: String): Unit =
      note(step, what, meaning, consequence)

    /** [[note]], with what follows this answer in place of the log's own consequence. */
    def note(step: String, what: String, meaning: String, otherwise: String): Unit =
      try
        if due((step, what)) then
          log.error(s"$subject: $step answered $what ($meaning); $otherwise")
      catch case NonFatal(_) => ()

    /** Whether `key` was not logged within `everyMs`, marking it logged now when so. */
    private def due(key: (String, String)): Boolean =
      val now = clock()
      if last.size() > FailureLog.MaxKeys then last.clear()
      var logged = false
      last.compute(
        key,
        (_, prev) =>
          if prev == null || now - prev.longValue >= everyMs then
            logged = true
            java.lang.Long.valueOf(now)
          else prev
      )
      logged

  object FailureLog:
    val MaxKeys     = 256
    val MaxFrames   = 30
    val EveryMs     = 60000L
    private val Max = 8

    lazy val default: FailureLog =
      new FailureLog(
        org.slf4j.LoggerFactory.getLogger(classOf[SplitDecider]),
        () => System.currentTimeMillis(),
        EveryMs
      )

    /** The key range read's: a read that fails or that the node refuses leaves the plan without key
      * ranges, which only plans the statement as it was planned before key ranges.
      */
    lazy val keyRanges: FailureLog =
      new FailureLog(
        org.slf4j.LoggerFactory.getLogger(classOf[SplitDecider]),
        () => System.currentTimeMillis(),
        EveryMs,
        "key range read",
        "the planner plans without key ranges"
      )

    /** The engine run's. A failure the run cannot go past (a claim, the writer, an open, a task,
      * the final stage) ends it: the nodes, the caller and the pin are given back, the exchanges
      * closed, and before the answer's first byte the statement runs on one node. One it goes past
      * (a close, the unpin, a renewal, a metric or the feedback) is only logged.
      */
    lazy val run: FailureLog =
      new FailureLog(
        org.slf4j.LoggerFactory.getLogger(classOf[engine.EngineRunner]),
        () => System.currentTimeMillis(),
        EveryMs,
        "engine run",
        "a run that cannot go on gives back what it holds and, before its first byte, the statement runs on one node"
      )

    /** The frames of `e` and of its causes (each `Caused by: <class>`), no message. */
    private[split] def frames(e: Throwable): String =
      val sb      = new StringBuilder
      var t       = e
      var depth   = 0
      var visited = List.empty[Throwable]
      while t != null && depth < Max && !visited.exists(_ eq t) do
        if depth > 0 then sb.append("Caused by: ").append(t.getClass.getName).append('\n')
        t.getStackTrace.take(MaxFrames).foreach(f => sb.append("\tat ").append(f).append('\n'))
        visited = t :: visited
        t = t.getCause
        depth += 1
      sb.toString.stripTrailing()

  /** The facts call: the coordinator, the pool's USE, the statement, its principal, the bound
    * ([[ai.starlake.quack.edge.adapter.QuackHttpAdapter.factsCall]]).
    */
  type Planning =
    (
        RunningNode,
        Option[String],
        String,
        NodePrincipal,
        FiniteDuration,
        Throwable => Unit
    ) => IO[PlanningAnswer]

  /** [[EnginePlanner.prepare]]'s signature. */
  type Planner =
    (
        Either[String, FactsAnswer],
        SplitCatalogReads,
        String,
        Long,
        Int,
        EngineSettings,
        CostModel
    ) => EngineStep

  /** [[EnginePlanner.finish]]'s signature. */
  type Finisher = (Prepared, Map[Int, KeyRange]) => EnginePlanning

  /** The key range read: the coordinator, a USE prelude (None: the read names every table in full),
    * the read, its bound, where a failure is reported
    * ([[ai.starlake.quack.edge.adapter.QuackHttpAdapter.systemRows]], as the system principal).
    */
  type KeyRangeRead =
    (RunningNode, Option[String], String, FiniteDuration, Throwable => Unit) => IO[SystemRows]

  val NotALoneSelect = "not_a_lone_select"
  val NodesBusy      = "nodes_busy"
  val CallerBusy     = "caller_busy"
  val UnknownSize    = "unknown_size"
  val NotWorthIt     = "not_worth_it"
  val CoolingDown    = "cooling_down"
  val PlanRefused    = "plan_refused"
  val PlanFailed     = "plan_failed"
  val PlannerBusy    = "planner_busy"
  val Timeout        = "timeout"
  val Gate           = "gate"

  /** A facts answer [[PlanFacts.read]] could not read: quiet, never logged. */
  val FactsUnreadable = "facts_unreadable"

  /** The planner's graph broke its own rules: a bug of the manager's, logged at ERROR. */
  val InvalidGraph        = "invalid_graph"
  val InvalidGraphMeaning = "a bug of the manager's"

  /** What a refused key range read means, logged at ERROR: the read is the manager's own SQL, but
    * the node also answers refused when it fails to run it (out of memory, its catalog
    * unreachable).
    */
  val RefusedReadMeaning = "the manager's own SQL refused, or the node failed to run it"
  val NoExchange         = EngineReasons.NoExchange
  val ExchangeType       = EngineReasons.ExchangeType

  /** The basis of a `not_worth_it` the decider remembered from the rule ([[ShapeStats.quiet]]). */
  val Remembered   = "remembered"
  val DuckLakeKind = "ducklake"

  /** Nodes of the snapshot that may run a SELECT, routable and running nothing. */
  def idleNodes(snapshot: PoolSnapshot): Int =
    val roles = RoleMatcher.preferred(StatementKind.Select)
    snapshot.nodes.count { n =>
      val load = snapshot.loadOf(n.nodeId)
      roles.contains(n.role) && load.routable && load.idle
    }

  /** Whether every node of the snapshot that may run a SELECT serves the exchange. */
  def exchanges(snapshot: PoolSnapshot, exchangeAddress: RunningNode => Option[String]): Boolean =
    val roles = RoleMatcher.preferred(StatementKind.Select)
    snapshot.nodes.filter(n => roles.contains(n.role)).forall(n => exchangeAddress(n).isDefined)

  /** Whether the node answers a statement of these facts only once it has read every row it reads,
    * as DuckDB 2.0.1 plans it: the walk follows the path the first answer comes up, from the root.
    * A filter, a projection and a limit pass it on; a join passes it to its probe side, since its
    * build side is read whole before the probe starts; a materialized CTE passes it to its
    * consumer, since the definition is read whole first. It ends true at an ORDER BY, a top-n, an
    * aggregate, a DISTINCT, a window holding a call with a PARTITION BY or an ORDER BY (one with
    * neither can stream), and a UNION, EXCEPT or INTERSECT other than a UNION ALL (DuckDB reads
    * every input of those whole first). Under a limit, a DISTINCT or a grouping with no aggregate
    * call ends false: DuckDB stops it once it holds enough groups. Anything else ends false, a
    * UNION ALL included, as it answers from one input while another still reads. False is the safe
    * answer: such a run teaches nothing.
    */
  def pipelineBreaker(facts: PlanFacts): Boolean =
    @scala.annotation.tailrec
    def waits(id: Int, limited: Boolean): Boolean =
      val o = facts.op(id)
      o.body match
        case _: OpBody.Filter | OpBody.Projection => waits(o.children.head, limited)
        case _: OpBody.Limit                      => waits(o.children.head, limited = true)
        case _: OpBody.Join | _: OpBody.DelimJoin | _: OpBody.AnyJoin | OpBody.CrossProduct =>
          waits(o.children.head, limited)
        case _: OpBody.MaterializedCte                  => waits(o.children(1), limited)
        case _: OpBody.Order | _: OpBody.TopN           => true
        case OpBody.Aggregate(groups, aggregates, _, _) =>
          !limited || groups.isEmpty || aggregates.nonEmpty
        case _: OpBody.Distinct   => !limited
        case OpBody.Window(calls) => calls.exists(c => c.partitions.nonEmpty || c.orders.nonEmpty)
        case OpBody.SetOperation(setOp, all) => !(setOp == "union" && all)
        case _                               => false
    waits(facts.root, limited = false)

  /** The `catalog.schema.table` reads in the session catalog `alias`, as (schema, table). */
  def tablesIn(alias: String, reads: Set[String]): Set[(String, String)] =
    reads.flatMap { name =>
      name.split('.') match
        case Array(db, schema, table) if IdentifierFold.same(db, alias) => Some((schema, table))
        case _                                                          => None
    }
