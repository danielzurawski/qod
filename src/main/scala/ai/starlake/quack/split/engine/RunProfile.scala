package ai.starlake.quack.split.engine

import io.circe.syntax.*
import io.circe.{Encoder, Json}

/** One task of a run as the runner saw it end: its stage and index, its node, when it started after
  * the run's start, how long it ran, how it ended, and the rows it sent to each exchange partition
  * (None for the final task, whose rows go to the client).
  */
final case class RunTask(
    stage: Int,
    task: Int,
    node: String,
    startMs: Long,
    durationMs: Long,
    status: String,
    sent: Option[List[SentRows]]
)

/** An operator of a stage, as the console shows it: a short label and DuckDB's row estimate. */
final case class ProfileOp(label: String, estimate: Long)

/** A table a stage reads: cut on `column` in `ranges` ranges, or (no column) read whole by every
  * task.
  */
final case class ProfileCut(table: String, column: Option[String], ranges: Int)

final case class ProfileStage(
    id: Int,
    tasks: Int,
    isFinal: Boolean,
    ops: List[ProfileOp],
    cuts: List[ProfileCut]
)

/** An exchange of the run: `bytes` its producers produced (as DuckDB held them), `wireBytes` the
  * bytes of those that went to another node as they crossed the wire, after compression (rows a
  * node delivered to itself count none); None in a profile recorded without them. `wireBytes` is
  * summed over every stream: a partition sent to several nodes counts once per node, so `wireBytes`
  * can exceed `bytes`.
  */
final case class ProfileExchange(
    id: Int,
    kind: String,
    from: Int,
    readers: List[Int],
    partitions: Int,
    keys: List[String],
    bytes: Long,
    wireBytes: Option[Long]
)

/** The range a task read of its stage's first cut table, the bounds as DuckLake wrote them. */
final case class ProfileRange(lo: Option[String], hi: Option[String], nulls: Boolean)

final case class ProfileTask(
    stage: Int,
    task: Int,
    node: String,
    startMs: Long,
    durationMs: Long,
    rows: Option[Long],
    bytes: Option[Long],
    status: String,
    range: Option[ProfileRange]
)

/** What statement history keeps of a distributed run for the console's diagram (column
  * `run_profile`, format version [[RunProfile.Version]]): the stage graph summarized for display
  * and every task's timing. Never the statement's SQL or a stage's, and no row value but the cut
  * bounds. Recorded only when the run's shape is shown ([[EngineRun.shapeShown]]).
  */
final case class RunProfile(
    wallMs: Long,
    stages: List[ProfileStage],
    exchanges: List[ProfileExchange],
    tasks: List[ProfileTask],
    tasksDropped: Option[Int] = None
)

object RunProfile:

  /** The format version the console reads. */
  val Version = 1

  /** The most bytes a serialized profile takes in history. */
  val MaxBytes: Int = 256 * 1024

  /** How deep a column's `from` lineage is followed for its name. */
  private val NameDepth = 64

  /** The profile of a run over `graph`, planned from `facts`, whose tasks ended as `tasks`. */
  def of(facts: PlanFacts, graph: StageGraph, tasks: List[RunTask], wallMs: Long): RunProfile =
    val stages = graph.stages.map { s =>
      ProfileStage(
        s.id,
        s.tasks,
        s.id == graph.finalStage,
        s.ops.sortBy(_.op).flatMap(o => opOf(facts, o)),
        s.reads.flatMap(r => cutOf(facts, r))
      )
    }
    val sentBytes: Map[Int, Long] =
      tasks.flatMap(_.sent.getOrElse(Nil)).groupMapReduce(_.exchange)(_.bytes)(_ + _)
    val wireBytes: Map[Int, Long] =
      tasks.flatMap(_.sent.getOrElse(Nil)).groupMapReduce(_.exchange)(_.wire)(_ + _)
    val exchanges = graph.exchanges.map { e =>
      ProfileExchange(
        e.id,
        e.kind.wire,
        e.from,
        e.readers,
        e.partitions,
        e.keys.map(k => columnName(facts, k.col)),
        sentBytes.getOrElse(e.id, 0L),
        Some(wireBytes.getOrElse(e.id, 0L))
      )
    }
    val profiled = tasks.map { t =>
      ProfileTask(
        t.stage,
        t.task,
        t.node,
        t.startMs,
        t.durationMs,
        t.sent.map(_.map(_.rows).sum),
        t.sent.map(_.map(_.bytes).sum),
        t.status,
        rangeOf(graph, t.stage, t.task)
      )
    }
    RunProfile(wallMs, stages, exchanges, profiled)

  /** The profile's JSON, within `maxBytes`: every task's range dropped first, then the tasks
    * themselves (their count kept as `tasksDropped`); the graph alone always fits.
    */
  def json(p: RunProfile, maxBytes: Int = MaxBytes): String =
    val full = p.asJson.noSpaces
    if full.length <= maxBytes then full
    else
      val noRanges = p.copy(tasks = p.tasks.map(_.copy(range = None))).asJson.noSpaces
      if noRanges.length <= maxBytes then noRanges
      else p.copy(tasks = Nil, tasksDropped = Some(p.tasks.size)).asJson.noSpaces

  private def opOf(facts: PlanFacts, o: StageOp): Option[ProfileOp] =
    facts.operators.lift(o.op).flatMap { op =>
      labelOf(facts, op.body).map { label =>
        val mode = o.mode match
          case OpMode.Partial => " (partial)"
          case OpMode.Final   => " (final)"
          case OpMode.Whole   => ""
        ProfileOp(label + mode, op.estimate)
      }
    }

  /** A short label for an operator; None for one that adds nothing to the picture (a projection).
    */
  private def labelOf(facts: PlanFacts, body: OpBody): Option[String] =
    def names(keys: List[FactKey]): String = keys.map(keyName(facts, _)).mkString(", ")
    body match
      case OpBody.Get(_, _, table, _, _, _, _, _) => Some(s"Scan $table")
      case _: OpBody.Filter                       => Some("Filter")
      case OpBody.Projection                      => None
      case OpBody.Aggregate(groups, _, _, _)      =>
        Some(
          if groups.isEmpty then "Aggregate"
          else s"Aggregate by ${names(groups.map(_.key))}"
        )
      case OpBody.Join(joinType, conditions, _, _) =>
        val keys = conditions.filter(_.equality).flatMap(_.left)
        Some(s"${word(joinType)} join" + (if keys.isEmpty then "" else s" on ${names(keys)}"))
      case OpBody.DelimJoin(joinType, _, _, _, _) => Some(s"${word(joinType)} delim join")
      case OpBody.DelimGet(_)                     => Some("Delim get")
      case OpBody.AnyJoin(joinType, _)   => Some(s"${word(joinType)} join on an expression")
      case OpBody.CrossProduct           => Some("Cross product")
      case OpBody.Window(_)              => Some("Window")
      case OpBody.Order(orders)          => Some(s"Order by ${names(orders.map(_.key))}")
      case OpBody.TopN(orders, limit, _) =>
        Some(s"Top $limit by ${names(orders.map(_.key))}")
      case OpBody.Limit(limit, _)          => Some(s"Limit ${limit.fold("all")(_.toString)}")
      case OpBody.Distinct(_, _, _)        => Some("Distinct")
      case OpBody.SetOperation(setOp, all) => Some(word(setOp) + (if all then " all" else ""))
      case OpBody.MaterializedCte(cteId)   => Some(s"CTE $cteId")
      case OpBody.CteRef(cteId)            => Some(s"Read CTE $cteId")
      case OpBody.EmptyResult              => Some("Empty result")
      case OpBody.DummyScan                => Some("Single row")

  /** `inner` reads `Inner`, `union_all` reads `Union all`. */
  private def word(s: String): String =
    val spaced = s.toLowerCase.replace('_', ' ')
    if spaced.isEmpty then spaced else spaced.head.toUpper.toString + spaced.tail

  private def keyName(facts: PlanFacts, k: FactKey): String = k match
    case FactKey.Col(col, _) => columnName(facts, col)
    case FactKey.Expr(_, _)  => "an expression"

  /** A column's name: its own, else the table column it comes from, else what it was projected
    * from; `#<id>` for a computed column with none.
    */
  private def columnName(facts: PlanFacts, col: Int): String =
    def go(id: Int, depth: Int): Option[String] =
      if depth > NameDepth then None
      else
        facts.columns.lift(id).flatMap { c =>
          c.name.orElse(c.source.map(_.column)).orElse(c.from.flatMap(go(_, depth + 1)))
        }
    go(col, 0).getOrElse(s"#$col")

  private def cutOf(facts: PlanFacts, r: StageRead): Option[ProfileCut] =
    facts.operators.lift(r.op).collect { case FactOp(_, _, _, _, g: OpBody.Get) =>
      ProfileCut(g.table, r.cut.map(_.column), r.cut.fold(1)(_.ranges.size))
    }

  private def rangeOf(graph: StageGraph, stage: Int, task: Int): Option[ProfileRange] =
    graph.stages
      .lift(stage)
      .flatMap(_.reads.flatMap(_.cut).headOption)
      .flatMap(_.ranges.lift(task))
      .map(r => ProfileRange(r.lo, r.hi, r.nulls))

  given Encoder[ProfileOp]  = Encoder.forProduct2("label", "estimate")(o => (o.label, o.estimate))
  given Encoder[ProfileCut] =
    Encoder.forProduct3("table", "column", "ranges")(c => (c.table, c.column, c.ranges))
  given Encoder[ProfileStage] = Encoder.forProduct5("id", "tasks", "final", "ops", "cuts")(s =>
    (s.id, s.tasks, s.isFinal, s.ops, s.cuts)
  )
  given Encoder[ProfileExchange] = Encoder.instance { e =>
    Json
      .obj(
        "id"         -> e.id.asJson,
        "kind"       -> e.kind.asJson,
        "from"       -> e.from.asJson,
        "readers"    -> e.readers.asJson,
        "partitions" -> e.partitions.asJson,
        "keys"       -> e.keys.asJson,
        "bytes"      -> e.bytes.asJson,
        "wireBytes"  -> e.wireBytes.asJson
      )
      .dropNullValues
  }
  given Encoder[ProfileRange] =
    Encoder.forProduct3("lo", "hi", "nulls")(r => (r.lo, r.hi, r.nulls))
  given Encoder[ProfileTask] = Encoder.instance { t =>
    Json
      .obj(
        "stage"      -> t.stage.asJson,
        "task"       -> t.task.asJson,
        "node"       -> t.node.asJson,
        "startMs"    -> t.startMs.asJson,
        "durationMs" -> t.durationMs.asJson,
        "rows"       -> t.rows.asJson,
        "bytes"      -> t.bytes.asJson,
        "status"     -> t.status.asJson,
        "range"      -> t.range.asJson
      )
      .dropNullValues
  }
  given Encoder[RunProfile] = Encoder.instance { p =>
    Json
      .obj(
        "v"            -> Version.asJson,
        "wallMs"       -> p.wallMs.asJson,
        "stages"       -> p.stages.asJson,
        "exchanges"    -> p.exchanges.asJson,
        "tasks"        -> p.tasks.asJson,
        "tasksDropped" -> p.tasksDropped.asJson
      )
      .dropNullValues
  }
