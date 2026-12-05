package ai.starlake.quack.split.engine

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

/** The 22 TPC-H plans at SF100 on eight nodes ([[FakeCatalog.TpchSf100]], the goldens' estimates
  * times 10000), at the default settings and a rate of 2.5 s/GiB: every query plans into a graph
  * keeping the format's rules, faster than one node, and in the shape pinned here. A change of
  * shape is not wrong by itself: read the new plan, then update the pin.
  */
class TpchPlanSpec extends AnyFlatSpec with Matchers:

  private def planOf(
      name: String,
      settings: EngineSettings = EngineSettings.Default
  ): (PlanFacts, EnginePlanning) =
    val facts = TpchFacts.load(name, 10000L)
    val p     = EnginePlanner.plan(
      Right(FactsAnswer.Described(facts)),
      FakeCatalog.TpchSf100,
      "memory",
      1L,
      8,
      settings,
      CostModel(2.5)
    )
    (facts, p)

  private def graphOf(
      name: String,
      settings: EngineSettings = EngineSettings.Default
  ): (PlanFacts, StageGraph) =
    val (facts, p) = planOf(name, settings)
    (facts, p.outcome.fold(r => fail(s"$name: $r"), _.graph))

  /** Each query's stage task counts and exchange kinds, in graph order. */
  private val Shapes = Map(
    "q01" -> ("8,8,1", "hash,gather"),
    "q02" -> ("4,8,8,1", "broadcast,broadcast,gather"),
    "q03" -> ("5,8,1", "broadcast,gather"),
    "q04" -> ("8,1", "gather"),
    "q05" -> ("5,8,8,1", "broadcast,hash,gather"),
    "q06" -> ("8,1", "gather"),
    "q07" -> ("5,8,1", "broadcast,gather"),
    "q08" -> ("5,4,8,1", "broadcast,broadcast,gather"),
    "q09" -> ("4,8,8,1", "broadcast,broadcast,gather"),
    "q10" -> ("8,5,8,8,15,8,1", "hash,hash,hash,hash,hash,gather"),
    "q11" -> ("8,8,1", "gather,gather"),
    "q12" -> ("8,1", "gather"),
    "q13" -> ("8,5,8,1", "hash,hash,gather"),
    "q14" -> ("8,1", "gather"),
    "q15" -> ("8,8,1", "hash,gather"),
    "q16" -> ("4,8,1", "broadcast,gather"),
    "q17" -> ("4,8,8,8,8,1", "broadcast,hash,broadcast,hash,gather"),
    "q18" -> ("5,8,1", "broadcast,gather"),
    "q19" -> ("4,8,1", "broadcast,gather"),
    "q20" -> ("4,8,8,8,8,1,8,1", "broadcast,hash,hash,broadcast,hash,hash,hash,gather"),
    "q21" -> ("8,1", "gather"),
    "q22" -> ("5,1,5,8,8,8,1", "gather,broadcast,hash,broadcast,hash,gather")
  )

  "The planner" should "plan every TPC-H query faster than one node, in a graph that keeps the format" in:
    TpchFacts.Names.foreach { name =>
      val (_, p) = planOf(name)
      withClue(name) {
        val plan = p.outcome.fold(r => fail(s"$name: $r"), identity)
        StageGraph.check(plan.graph) shouldBe None
        StageGraph.parse(StageGraph.json(plan.graph)) shouldBe Right(plan.graph)
        plan.predictedSec should be < p.oneNodeSec.get
      }
    }

  it should "plan each query in its pinned shape" in:
    TpchFacts.Names.foreach { name =>
      val (_, g) = graphOf(name)
      withClue(name) {
        (
          g.stages.map(_.tasks).mkString(","),
          g.exchanges.map(_.kind.wire).mkString(",")
        ) shouldBe Shapes(name)
      }
    }

  it should "join orders and lineitem where both are cut on the order key (Q4, Q21)" in:
    List("q04", "q21").foreach { name =>
      val (facts, g) = graphOf(name)
      val scan       = g.stages.head
      val tables     = scan.reads.map(r =>
        facts.op(r.op).body.asInstanceOf[OpBody.Get].table -> r.cut.map(_.column)
      )
      // Co-location rests on one set of bounds: every cut read of orders and lineitem has the
      // same ranges.
      val coCut = scan.reads.filter { r =>
        Set("orders", "lineitem")(facts.op(r.op).body.asInstanceOf[OpBody.Get].table)
      }
      withClue(name) {
        tables.toSet should contain allOf (
          "orders"   -> Some("o_orderkey"),
          "lineitem" -> Some("l_orderkey")
        )
        scan.inputs shouldBe Nil
        coCut.flatMap(_.cut.map(_.ranges)).distinct.size shouldBe 1
      }
    }

  it should "run Q17's CTE once, read through one exchange by two stages" in:
    val (facts, g) = graphOf("q17")
    val refs       = facts.operators.filter(_.body.isInstanceOf[OpBody.CteRef]).map(_.id).toSet
    val reads = g.stages.flatMap(s => s.inputs.filter(i => refs(i.op)).map(i => i.exchange -> s.id))
    reads.map(_._1).distinct.size shouldBe 1
    reads.map(_._2).distinct.size shouldBe 2

  it should "read one exchange at both of Q20's CTE references in one stage when nothing broadcasts" in:
    // With broadcasts allowed, q20 broadcasts part and reads its CTE references in two stages.
    val (facts, g) = graphOf("q20", EngineSettings.Default.copy(broadcastMaxBytes = 0))
    val refs       = facts.operators.filter(_.body.isInstanceOf[OpBody.CteRef]).map(_.id).toSet
    val reads      =
      g.stages.flatMap(s => s.inputs.filter(i => refs(i.op)).map(i => (i.exchange, s.id, i.op)))
    reads.map(r => (r._1, r._2)).distinct.size shouldBe 1
    reads.size shouldBe 2

  it should "aggregate Q3 whole where its input is cut on the order key" in:
    val (facts, g) = graphOf("q03")
    val agg        = facts.operators.find(_.body.isInstanceOf[OpBody.Aggregate]).get.id
    g.stages.flatMap(_.ops.filter(_.op == agg)) shouldBe List(StageOp(agg, OpMode.Whole))
