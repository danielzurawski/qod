package ai.starlake.quack.split.engine

import io.circe.syntax.*
import io.circe.{Decoder, Encoder, Json}

/** How a stage runs one operator: whole, or one half of an aggregate, top-n or limit split in two
  * around an exchange (the partial per task, the final over what the partials sent).
  */
enum OpMode(val wire: String):
  case Whole   extends OpMode("whole")
  case Partial extends OpMode("partial")
  case Final   extends OpMode("final")

object OpMode:
  def of(wire: String): Option[OpMode] = values.find(_.wire == wire)

/** How an exchange moves rows: a hash exchange sends each row to one partition by a hash of its
  * keys; a range exchange to the partition whose range of a cut holds its key (the task of the
  * readers' cut read holding that value); a broadcast sends every row to every task of each reader;
  * a gather sends every row to the one task of each reader.
  */
enum ExchangeKind(val wire: String):
  case Hash      extends ExchangeKind("hash")
  case Range     extends ExchangeKind("range")
  case Broadcast extends ExchangeKind("broadcast")
  case Gather    extends ExchangeKind("gather")

  /** Partitioned: partition p goes to task p of each reader, every reader running one task per
    * partition.
    */
  def partitioned: Boolean = this == Hash || this == Range

object ExchangeKind:
  def of(wire: String): Option[ExchangeKind] = values.find(_.wire == wire)

/** One operator of a stage and how the stage runs it. */
final case class StageOp(op: Int, mode: OpMode)

/** One range of a leaf's cut: `lo <= column < hi`, an absent bound open, and the NULLs when
  * `nulls`. The bounds are the text DuckLake wrote for them, which the writer casts to the column's
  * type.
  */
final case class RangeSpec(lo: Option[String], hi: Option[String], nulls: Boolean)

/** A leaf read by range: task i reads `ranges(i)` of `column`, whose DuckDB type is `typeName`. */
final case class CutSpec(column: String, typeName: String, ranges: Vector[RangeSpec])

/** The cut a range exchange sends by: task i of each reader receives the rows whose key lies in
  * `ranges(i)`, the key compared as `typeName`, as a cut read of the same family reads the column.
  */
final case class ExchangeCut(typeName: String, ranges: Vector[RangeSpec])

/** A key range every task of a read keeps: the rows whose `column` lies in `lo <= column <= hi`, or
  * no row at all when both bounds are absent (the key range read found no key). The bounds are the
  * text DuckDB wrote for the least and the greatest key, cast to the column's DuckDB type
  * `typeName`. A keep with one bound is malformed.
  */
final case class KeepSpec(column: String, typeName: String, lo: Option[String], hi: Option[String])

/** A get the stage reads itself: by range, or whole by every task when `cut` is None, every task
  * keeping only the rows of each `keep`.
  */
final case class StageRead(op: Int, cut: Option[CutSpec], keep: List[KeepSpec] = Nil)

/** An exchange the stage reads, feeding child `slot` of operator `op`; a `cte_ref` reads its CTE's
  * rows at slot 0.
  */
final case class StageInput(exchange: Int, op: Int, slot: Int)

/** One stage: its root operator, its task count, its operators, the gets it reads, the exchanges it
  * reads and the exchanges it feeds (several only for a CTE definition its readers need in several
  * distributions).
  */
final case class Stage(
    id: Int,
    root: Int,
    tasks: Int,
    ops: List[StageOp],
    reads: List[StageRead],
    inputs: List[StageInput],
    outputs: List[Int]
)

/** One hashed value of an exchange: `hash(CAST(c<col> AS <typeName>))`, `col` a column of the
  * producing stage's root.
  */
final case class ExchangeKey(col: Int, typeName: String)

/** An exchange from stage `from` to the stages `readers`. A hash or range exchange has `partitions`
  * partitions and every reader stage as many tasks, task p reading partition p; a broadcast and a
  * gather have one partition, read whole by every task of each reader. A range exchange alone
  * carries `cut`, one range per partition.
  */
final case class Exchange(
    id: Int,
    kind: ExchangeKind,
    from: Int,
    keys: List[ExchangeKey],
    partitions: Int,
    readers: List[Int],
    cut: Option[ExchangeCut] = None
)

/** The planner's answer (format version 3): stages in graph order, producers before their readers,
  * the final stage last, and `shared`, the ids of the facts' shares the plan runs (sorted, each
  * once): the writer puts each one's compensations in its consumers' places and renders its cover
  * as a CTE definition, which a stage of the graph runs.
  */
final case class StageGraph(
    stages: List[Stage],
    exchanges: List[Exchange],
    finalStage: Int,
    shared: List[Int]
):
  def stage(id: Int): Stage                           = stages(id)
  def exchange(id: Int): Exchange                     = exchanges(id)
  def taskCount: Int                                  = stages.map(_.tasks).sum
  def exchangesOf(kind: ExchangeKind): List[Exchange] = exchanges.filter(_.kind == kind)

object StageGraph:

  /** The format version this manager writes and qod-node's writer reads. */
  val Version = 3

  /** Most tasks in one stage: qod-node's kMaxStagePartitions. */
  val MaxTasks = 256

  /** Most keeps on one read: qod-node's kMaxStageReadKeeps, as many as a planning asks key ranges.
    */
  val MaxKeeps = 8

  /** Most shares one statement offers, so every share id a graph names is below it: qod-node's
    * kMaxShareGroups.
    */
  val MaxShares = 8

  given Encoder[StageOp] =
    Encoder.instance(o => Json.obj("op" -> o.op.asJson, "mode" -> o.mode.wire.asJson))
  given Decoder[StageOp] = Decoder.instance { c =>
    for
      op   <- c.get[Int]("op")
      wire <- c.get[String]("mode")
      mode <- OpMode.of(wire).toRight(io.circe.DecodingFailure(s"unknown mode $wire", c.history))
    yield StageOp(op, mode)
  }

  given Encoder[RangeSpec] =
    Encoder.forProduct3("lo", "hi", "nulls")(r => (r.lo, r.hi, r.nulls))
  given Decoder[RangeSpec] = Decoder.forProduct3("lo", "hi", "nulls")(RangeSpec.apply)

  given Encoder[CutSpec] =
    Encoder.forProduct3("column", "type", "ranges")(c => (c.column, c.typeName, c.ranges))
  given Decoder[CutSpec] = Decoder.forProduct3("column", "type", "ranges")(CutSpec.apply)

  given Encoder[ExchangeCut] =
    Encoder.forProduct2("type", "ranges")(c => (c.typeName, c.ranges))
  given Decoder[ExchangeCut] = Decoder.forProduct2("type", "ranges")(ExchangeCut.apply)

  given Encoder[KeepSpec] =
    Encoder.forProduct4("column", "type", "lo", "hi")(k => (k.column, k.typeName, k.lo, k.hi))
  given Decoder[KeepSpec] = Decoder.forProduct4("column", "type", "lo", "hi")(KeepSpec.apply)

  given Encoder[StageRead] = Encoder.forProduct3("op", "cut", "keep")(r => (r.op, r.cut, r.keep))
  given Decoder[StageRead] = Decoder.forProduct3("op", "cut", "keep")(StageRead.apply)

  given Encoder[StageInput] =
    Encoder.forProduct3("exchange", "op", "slot")(i => (i.exchange, i.op, i.slot))
  given Decoder[StageInput] = Decoder.forProduct3("exchange", "op", "slot")(StageInput.apply)

  given Encoder[Stage] = Encoder.forProduct7(
    "id",
    "root",
    "tasks",
    "ops",
    "reads",
    "inputs",
    "outputs"
  )(s => (s.id, s.root, s.tasks, s.ops, s.reads, s.inputs, s.outputs))
  given Decoder[Stage] = Decoder.forProduct7(
    "id",
    "root",
    "tasks",
    "ops",
    "reads",
    "inputs",
    "outputs"
  )(Stage.apply)

  given Encoder[ExchangeKey] =
    Encoder.forProduct2("col", "type")(k => (k.col, k.typeName))
  given Decoder[ExchangeKey] = Decoder.forProduct2("col", "type")(ExchangeKey.apply)

  given Encoder[Exchange] = Encoder.instance { e =>
    Json.obj(
      "id"         -> e.id.asJson,
      "kind"       -> e.kind.wire.asJson,
      "from"       -> e.from.asJson,
      "keys"       -> e.keys.asJson,
      "partitions" -> e.partitions.asJson,
      "readers"    -> e.readers.asJson,
      "cut"        -> e.cut.asJson
    )
  }
  given Decoder[Exchange] = Decoder.instance { c =>
    for
      id   <- c.get[Int]("id")
      wire <- c.get[String]("kind")
      kind <- ExchangeKind
        .of(wire)
        .toRight(io.circe.DecodingFailure(s"unknown kind $wire", c.history))
      from       <- c.get[Int]("from")
      keys       <- c.get[List[ExchangeKey]]("keys")
      partitions <- c.get[Int]("partitions")
      readers    <- c.get[List[Int]]("readers")
      cut        <- c.get[Option[ExchangeCut]]("cut")
    yield Exchange(id, kind, from, keys, partitions, readers, cut)
  }

  given Encoder[StageGraph] = Encoder.instance { g =>
    Json.obj(
      "v"         -> Version.asJson,
      "stages"    -> g.stages.asJson,
      "exchanges" -> g.exchanges.asJson,
      "final"     -> g.finalStage.asJson,
      "shared"    -> g.shared.asJson
    )
  }
  given Decoder[StageGraph] = Decoder.instance { c =>
    c.get[Int]("v").flatMap { v =>
      if v != Version then Left(io.circe.DecodingFailure(s"stage graph version $v", c.history))
      else
        for
          stages    <- c.get[List[Stage]]("stages")
          exchanges <- c.get[List[Exchange]]("exchanges")
          last      <- c.get[Int]("final")
          shared    <- c.get[List[Int]]("shared")
        yield StageGraph(stages, exchanges, last, shared)
    }
  }

  /** The graph's JSON, keys sorted, no spaces: the text the writer's spec carries. */
  def json(graph: StageGraph): String = graph.asJson.noSpacesSortKeys

  /** A graph read back from [[json]], or why it cannot be read. */
  def parse(text: String): Either[String, StageGraph] =
    io.circe.parser.decode[StageGraph](text).left.map(_.getMessage)

  /** Whether `g` holds fewer than two stages, which qod-node refuses before anything else
    * (stage_sql.cpp, ReadStageGraph): a graph of one stage is one node's own plan. [[check]]
    * refuses it, as it refuses a final stage that is not the last, which the node refuses with it.
    */
  def tooFewStages(g: StageGraph): Boolean = g.stages.size < 2

  /** The structural rules every graph keeps (the format's invariants), as the first one broken;
    * None when it keeps them all. Among them, a read's keep with both bounds or none, at most
    * [[MaxKeeps]] of them, and shares named as sorted, distinct ids below [[MaxShares]] (which
    * share each names is the facts' to say: [[EnginePlanner.runsWhole]]).
    */
  def check(g: StageGraph): Option[String] =
    val n                   = g.stages.size
    def stageOk(id: Int)    = id >= 0 && id < n
    def exchangeOk(id: Int) = id >= 0 && id < g.exchanges.size
    // The first reader stage of a range exchange that holds no cut read on its ranges.
    object NoCutReader:
      def unapply(e: Exchange): Option[Int] =
        if e.kind != ExchangeKind.Range then None
        else e.readers.find(r => !readsCut(g.stages(r), e))
    // Each check is a thunk, run in order, so a later one may assume what an earlier one checked.
    val checks: List[() => Option[String]] = List(
      () =>
        Option.when(g.stages.zipWithIndex.exists((s, i) => s.id != i))("stage ids are not 0..n-1"),
      () =>
        Option.when(g.exchanges.zipWithIndex.exists((e, i) => e.id != i))(
          "exchange ids are not 0..n-1"
        ),
      () =>
        Option.when(g.shared != g.shared.distinct.sorted || g.shared.exists(_ < 0))(
          "the shared shares are not sorted, distinct ids"
        ),
      () =>
        Option
          .when(g.shared.exists(_ >= MaxShares))(s"the shared ids are not all below $MaxShares"),
      () => Option.when(tooFewStages(g))("a graph of fewer than two stages"),
      () => Option.when(g.finalStage != n - 1)("the final stage is not the last"),
      () =>
        Option.when(n > 0 && g.stages.last.tasks != 1)("the final stage has more than one task"),
      () =>
        Option.when(n > 0 && g.stages.last.outputs.nonEmpty)("the final stage feeds an exchange"),
      () =>
        g.stages.collectFirst {
          case s if s.tasks < 1 || s.tasks > MaxTasks => s"stage ${s.id} has ${s.tasks} tasks"
        },
      () =>
        g.stages.collectFirst {
          case s if !s.ops.exists(_.op == s.root) => s"stage ${s.id} does not hold its root"
        },
      () =>
        g.stages.collectFirst {
          case s if s.ops.map(_.op) != s.ops.map(_.op).sorted.distinct =>
            s"stage ${s.id} lists its operators out of order"
        },
      () =>
        g.stages.flatMap(s => s.reads.map(s -> _)).collectFirst {
          case (s, r) if !s.ops.exists(_.op == r.op) =>
            s"stage ${s.id} reads get ${r.op} outside its operators"
        },
      () =>
        g.stages.flatMap(s => s.inputs.map(s -> _)).collectFirst {
          case (s, i) if !s.ops.exists(_.op == i.op) =>
            s"stage ${s.id} feeds an input to operator ${i.op} outside its operators"
        },
      () => {
        val byOp = g.stages.flatMap(s => s.ops.map(o => (o.op, o.mode, s.id))).groupBy(_._1)
        def valid(uses: List[(Int, OpMode, Int)]) = uses match
          case List((_, OpMode.Whole, _)) => true
          case ms @ List(_, _)            =>
            (for
              p <- ms.find(_._2 == OpMode.Partial)
              f <- ms.find(_._2 == OpMode.Final)
            yield f._3 > p._3).getOrElse(false)
          case _ => false
        byOp.keys.toList.sorted.collectFirst {
          case op if !valid(byOp(op)) =>
            s"operator $op runs neither once whole nor as a partial and a later final"
        }
      },
      () =>
        g.stages.collectFirst {
          case s if s.id != n - 1 && s.outputs.isEmpty => s"stage ${s.id} feeds no exchange"
        },
      () =>
        g.stages.flatMap(s => s.reads.map(s -> _)).collectFirst {
          case (s, StageRead(op, Some(cut), _)) if !rangesOk(cut.ranges, s.tasks) =>
            s"stage ${s.id} cuts get $op into ranges that are not ${s.tasks} contiguous ranges"
        },
      () =>
        g.stages.flatMap(s => s.reads.map(s -> _)).collectFirst {
          case (s, r) if r.keep.exists(k => k.lo.isDefined != k.hi.isDefined) =>
            s"stage ${s.id} keeps get ${r.op} to a range with one bound"
          case (s, r) if r.keep.size > MaxKeeps =>
            s"stage ${s.id} keeps get ${r.op} to more than $MaxKeeps ranges"
        },
      () =>
        g.stages.flatMap(s => s.inputs.map(s -> _)).collectFirst {
          case (s, i) if !exchangeOk(i.exchange) =>
            s"stage ${s.id} reads unknown exchange ${i.exchange}"
          case (s, i) if !g.exchanges(i.exchange).readers.contains(s.id) =>
            s"stage ${s.id} reads exchange ${i.exchange} without being its reader"
        },
      () =>
        g.stages.flatMap(s => s.outputs.map(s -> _)).collectFirst {
          case (s, e) if !exchangeOk(e) || g.exchanges(e).from != s.id =>
            s"stage ${s.id} feeds exchange $e that is not its own"
        },
      () =>
        g.exchanges.collectFirst {
          case e if !stageOk(e.from) || !g.stages(e.from).outputs.contains(e.id) =>
            s"exchange ${e.id} is not fed by stage ${e.from}"
          case e if e.readers.isEmpty || e.readers.exists(r => !stageOk(r) || r <= e.from) =>
            s"exchange ${e.id} has a reader that is not a later stage"
          case e if e.readers.exists(r => !g.stages(r).inputs.exists(_.exchange == e.id)) =>
            s"exchange ${e.id} lists a reader that does not read it"
          case e if e.kind.partitioned && (e.keys.isEmpty || e.partitions < 1) =>
            s"${e.kind.wire} exchange ${e.id} has no keys or no partitions"
          case e if !e.kind.partitioned && (e.keys.nonEmpty || e.partitions != 1) =>
            s"${e.kind.wire} exchange ${e.id} has keys or more than one partition"
          case e if e.kind == ExchangeKind.Range && (e.keys.size != 1 || e.cut.isEmpty) =>
            s"range exchange ${e.id} has not one key and a cut"
          case e if e.kind == ExchangeKind.Range && !rangesOk(e.cut.get.ranges, e.partitions) =>
            s"range exchange ${e.id} has ranges that are not its ${e.partitions} partitions' contiguous ranges"
          case e if e.kind == ExchangeKind.Range && e.keys.head.typeName != e.cut.get.typeName =>
            s"range exchange ${e.id} keys a type other than its cut's"
          // A range exchange's rows meet the cut side's only in a reader that reads a get by the
          // very ranges it sends by: the reader's task i reads range i, and receives partition i.
          case e @ NoCutReader(r) =>
            s"range exchange ${e.id} reader stage $r has no cut read on its ranges"
          case e if e.kind != ExchangeKind.Range && e.cut.nonEmpty =>
            s"${e.kind.wire} exchange ${e.id} has a cut"
          case e if e.kind.partitioned && e.readers.exists(g.stages(_).tasks != e.partitions) =>
            s"${e.kind.wire} exchange ${e.id} has a reader whose task count is not its partitions"
          case e if e.kind == ExchangeKind.Gather && e.readers.exists(g.stages(_).tasks != 1) =>
            s"gather exchange ${e.id} has a reader of more than one task"
          case e if e.kind == ExchangeKind.Broadcast && e.readers.forall(g.stages(_).tasks == 1) =>
            s"broadcast exchange ${e.id} has only one-task readers, which a gather serves"
        }
    )
    checks.iterator.map(_()).collectFirst { case Some(p) => p }

  /** Whether `stage` reads a get cut by range exchange `e`'s own cut: its type and its ranges. */
  private def readsCut(stage: Stage, e: Exchange): Boolean =
    e.cut.exists(c =>
      stage.reads.exists(_.cut.exists(r => r.typeName == c.typeName && r.ranges == c.ranges))
    )

  /** Exactly `tasks` ranges, the first open below and holding the NULLs, the last open above, each
    * starting where the one before ends.
    */
  private def rangesOk(ranges: Vector[RangeSpec], tasks: Int): Boolean =
    ranges.nonEmpty && ranges.size == tasks && ranges.head.lo.isEmpty && ranges.head.nulls &&
      ranges.last.hi.isEmpty && ranges.tail.forall(!_.nulls) &&
      ranges.zip(ranges.tail).forall((a, b) => a.hi.isDefined && a.hi == b.lo)
