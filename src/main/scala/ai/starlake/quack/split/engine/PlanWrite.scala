package ai.starlake.quack.split.engine

import ai.starlake.quack.edge.adapter.EngineCell
import ai.starlake.quack.edge.authz.CanonicalJson
import ai.starlake.quack.model.SqlLiterals
import io.circe.Json
import io.circe.syntax.*

import StageGraph.given

/** A column the caller reads masked, as the facts call saw it (a get's `masked`): the writer plans
  * the statement again under these masks, so its facts hash as the call's did.
  */
final case class MaskedColumn(catalog: String, schema: String, table: String, column: String)

/** The writer's spec (qod-node `qod_plan_write`, spec version 1): the caller's statement, the
  * pinned snapshot, the facts' clock and hash, the caller's masked columns, the stage graph and the
  * run.
  */
final case class WriteSpec(
    sql: String,
    snapshot: Option[Long],
    clock: Clock,
    hash: String,
    columnPolicies: List[MaskedColumn],
    graph: StageGraph,
    run: String
):

  /** The spec's text: canonical JSON, members sorted, no spaces. */
  def json: String =
    CanonicalJson.render(
      Json.obj(
        "v"        -> Json.fromInt(PlanWrite.Version),
        "sql"      -> Json.fromString(sql),
        "snapshot" -> snapshot.fold(Json.Null)(Json.fromLong),
        "clock"    -> Json.obj(
          "calendar" -> Json.fromString(clock.calendar),
          "start"    -> Json.fromLong(clock.start),
          "timeZone" -> Json.fromString(clock.timeZone)
        ),
        "hash"           -> Json.fromString(hash),
        "columnPolicies" -> Json.arr(columnPolicies.map { c =>
          Json.obj(
            "catalog" -> Json.fromString(c.catalog),
            "schema"  -> Json.fromString(c.schema),
            "table"   -> Json.fromString(c.table),
            "column"  -> Json.fromString(c.column)
          )
        }*),
        "graph" -> graph.asJson,
        "run"   -> Json.fromString(run)
      )
    )

  /** The writer's call, run as the system principal after the pool's USE. */
  def call: String =
    s"SELECT stage, task, sql FROM system.main.qod_plan_write(${SqlLiterals.duckdbLiteral(json)})"

/** The writer's spec and answer (plan 3, "qod_plan_write"). */
object PlanWrite:

  /** The spec version qod-node reads (`kPlanWriteSpecVersion`). */
  val Version = 1

  /** The writer's refusals as a label: its own codes, the spaces of `bad spec` and `bad stage
    * graph` read as `_`; a facts refusal (the statement planned again refused) as [[FactsRefusal]];
    * anything else `other`.
    */
  val BadSpec       = "bad_spec"
  val BadStageGraph = "bad_stage_graph"
  val PlanDrift     = "plan_drift"
  val Unrenderable  = "unrenderable"
  val StageSchema   = "stage_schema"
  val FactsRefusal  = "facts_refusal"

  val Codes: Set[String] =
    Set(BadSpec, BadStageGraph, PlanDrift, Unrenderable, StageSchema, FactsRefusal, "other")

  /** The codes that mean the manager wrote a spec or a graph the node cannot read: a bug, logged at
    * ERROR by the run.
    */
  val Bugs: Set[String] = Set(BadSpec, BadStageGraph)

  private val Snake = "[a-z_]{1,40}".r

  /** The spec for the statement `sql` the facts `facts` describe, planned as `graph`, for run `run`
    * at `snapshot`: None when the facts carry no clock, which a stage needs.
    */
  def spec(
      sql: String,
      snapshot: Option[Long],
      facts: PlanFacts,
      graph: StageGraph,
      run: String
  ): Option[WriteSpec] =
    facts.clock.map(clock => WriteSpec(sql, snapshot, clock, facts.hash, masked(facts), graph, run))

  /** Every column a get of `facts` reads masked, once, in order. */
  def masked(facts: PlanFacts): List[MaskedColumn] =
    facts.gets.toList
      .flatMap(o =>
        o.body match
          case g: OpBody.Get => g.masked.map(MaskedColumn(g.catalog, g.schema, g.table, _))
          case _             => Nil
      )
      .distinct

  /** The writer's answer as each stage's task statements, stage by stage in graph order, or Left
    * when the rows are not exactly one `(stage, task, sql)` per task of `graph`, in order.
    */
  def tasks(
      rows: List[List[EngineCell]],
      graph: StageGraph
  ): Either[String, Vector[Vector[String]]] =
    val expected = graph.stages.flatMap(s => (0 until s.tasks).map(t => (s.id.toLong, t.toLong)))
    val read     = rows.map {
      case List(EngineCell.Num(stage), EngineCell.Num(task), EngineCell.Text(sql)) =>
        Some((stage, task, sql))
      case _ => None
    }
    if read.contains(None) then Left("a row is not (stage, task, sql)")
    else
      val got = read.flatten
      if got.map(r => (r._1, r._2)) != expected then Left("the rows are not the graph's tasks")
      else
        Right(
          graph.stages.toVector.map(s => got.filter(_._1 == s.id.toLong).map(_._3).toVector)
        )

  /** The label of the writer's refusal `message` (`QoD: <code>[: <detail>]`). The text is read here
    * only, never shown or logged.
    */
  def refusal(message: String): String =
    val at = if message == null then -1 else message.indexOf("QoD: ")
    if at < 0 then "other"
    else
      val code = message.substring(at + 5).takeWhile(_ != ':').trim
      code match
        case "bad spec"             => BadSpec
        case "bad stage graph"      => BadStageGraph
        case c if Codes.contains(c) => c
        case c if Snake.matches(c)  => FactsRefusal
        case _                      => "other"
