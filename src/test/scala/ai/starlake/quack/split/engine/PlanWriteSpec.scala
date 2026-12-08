package ai.starlake.quack.split.engine

import ai.starlake.quack.edge.adapter.EngineCell
import io.circe.parser.parse
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

/** The writer's spec as qod-node's `qod_plan_write` reads it (plan 3, format 4), its answer as the
  * run takes it, and its refusals as labels.
  */
class PlanWriteSpec extends AnyFlatSpec with Matchers:

  private val Run = "00112233445566778899aabbccddeeff"

  private val (_, q06) = TpchStageGraphsSpec.planned("q06")
  private val facts    = TpchStageGraphsSpec.facts("q06")

  "PlanWrite.spec" should "carry the statement, the pin, the facts' clock and hash, the masks, the graph and the run" in {
    val spec = PlanWrite.spec("SELECT 1", Some(7L), facts, q06, Run).get
    val json = parse(spec.json).fold(e => throw e, identity).hcursor
    json.get[Int]("v") shouldBe Right(1)
    json.get[String]("sql") shouldBe Right("SELECT 1")
    json.get[Long]("snapshot") shouldBe Right(7L)
    json.downField("clock").get[Long]("start") shouldBe Right(facts.clock.get.start)
    json.downField("clock").get[String]("timeZone") shouldBe Right(facts.clock.get.timeZone)
    json.get[String]("hash") shouldBe Right(facts.hash)
    json.get[List[io.circe.Json]]("columnPolicies") shouldBe Right(Nil)
    json.downField("graph").focus.map(_.noSpacesSortKeys) shouldBe Some(StageGraph.json(q06))
    json.get[String]("run") shouldBe Right(Run)
    spec.json shouldBe io.circe.parser.parse(spec.json).toOption.get.noSpacesSortKeys
  }

  it should "write no snapshot as null, and need the facts' clock" in {
    val spec = PlanWrite.spec("SELECT 1", None, facts, q06, Run).get
    parse(spec.json).toOption.get.hcursor.downField("snapshot").focus shouldBe Some(
      io.circe.Json.Null
    )
    PlanWrite.spec("SELECT 1", None, facts.copy(clock = None), q06, Run) shouldBe None
  }

  it should "list each masked column of the gets once, and quote the spec as one literal" in {
    val masked = facts.copy(operators = facts.operators.map { o =>
      o.body match
        case g: OpBody.Get => o.copy(body = g.copy(masked = List("l_tax", "l_tax")))
        case _             => o
    })
    val get = facts.gets.head.body.asInstanceOf[OpBody.Get]
    PlanWrite.masked(masked) shouldBe List(
      MaskedColumn(get.catalog, get.schema, get.table, "l_tax")
    )
    val quoted = PlanWrite.spec("SELECT 'it''s'", None, facts, q06, Run).get.call
    quoted should startWith("SELECT stage, task, sql FROM system.main.qod_plan_write('")
    quoted should include("it''''s")
  }

  "PlanWrite.tasks" should "read one (stage, task, sql) per task, stage by stage in graph order" in {
    val rows = q06.stages.flatMap(s =>
      (0 until s.tasks).map(t =>
        List(EngineCell.Num(s.id.toLong), EngineCell.Num(t.toLong), EngineCell.Text(s"s${s.id}t$t"))
      )
    )
    val tasks = PlanWrite.tasks(rows, q06)
    tasks.map(_.map(_.size)) shouldBe Right(q06.stages.map(_.tasks).toVector)
    tasks.map(_.head.head) shouldBe Right("s0t0")
    PlanWrite.tasks(rows.reverse, q06).isLeft shouldBe true
    PlanWrite.tasks(rows.tail, q06).isLeft shouldBe true
    PlanWrite.tasks(rows :+ rows.last, q06).isLeft shouldBe true
    PlanWrite
      .tasks(List(List(EngineCell.Num(0L), EngineCell.Null, EngineCell.Text("x"))), q06)
      .isLeft shouldBe true
  }

  "PlanWrite.refusal" should "label the writer's codes and nothing else" in {
    PlanWrite.refusal("Invalid Input Error: QoD: plan_drift") shouldBe "plan_drift"
    PlanWrite.refusal("Invalid Input Error: QoD: bad spec: run") shouldBe "bad_spec"
    PlanWrite.refusal("QoD: bad stage graph: an exchange key's type") shouldBe "bad_stage_graph"
    PlanWrite.refusal("QoD: unrenderable: a cut of a read that names no table") shouldBe
      "unrenderable"
    PlanWrite.refusal("QoD: stage_schema") shouldBe "stage_schema"
    PlanWrite.refusal("QoD: collated_column") shouldBe "facts_refusal"
    PlanWrite.refusal("Permission Error: QoD: function qod_plan_write is internal") shouldBe "other"
    PlanWrite.refusal("Binder Error: no such table") shouldBe "other"
    PlanWrite.refusal(null) shouldBe "other"
  }
