package ai.starlake.quack.split.engine

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.nio.file.{Files, Paths}

/** The planner trace ([[PlanTrace]]) of the TPC-DS queries `QOD_PLAN_TRACE` names (comma separated,
  * for example `q51,q97`), recorded at scale factor 1000 on `by_key` and planned as
  * [[TpcdsKeyRangesSpec]] plans them: the defaults on the benchmark's eight nodes, each key range
  * read answered from `key-ranges.tsv` (none when the decider would skip the read: one node under
  * the split's minimum seconds). It traces the searches the planner answered with: those over the
  * unnarrowed leaves when the ranged plan was refused (`ranged_refusal`), and the plan running no
  * share when the chosen shares were refused (`shared_refusal`). Writes
  * `target/plan-trace/<query>.txt`, its last line what the planner answered. With no
  * `QOD_PLAN_TRACE` it cancels: the trace is a tool, never a gate.
  */
class TpcdsPlanTraceSpec extends AnyFlatSpec with Matchers:

  private val names: List[String] = sys.env
    .get("QOD_PLAN_TRACE")
    .map(_.split(',').map(_.trim).filter(_.nonEmpty).toList)
    .getOrElse(Nil)

  private def f(x: Double): String = "%.3f".formatLocal(java.util.Locale.ROOT, x)

  "the planner trace" should "write the trace of every query QOD_PLAN_TRACE names" in {
    assume(names.nonEmpty, "set QOD_PLAN_TRACE=q51,q97 to write traces")
    val (_, split, engine) = TpchLakePlans.Profiles.find(_._1 == "default").get
    val known   = TpcdsKeyRangesSpec.rowsByHash(Files.readString(TpcdsKeyRangesSpec.File))
    val catalog = TpcdsKeyRangesSpec.catalog
    val out     = Files.createDirectories(Paths.get("target", "plan-trace"))
    names.foreach { q =>
      val text  = TpcdsKeyRangesSpec.facts(q)
      val facts = PlanFacts.read(text) match
        case Right(FactsAnswer.Described(f)) => f
        case other                           => fail(s"$q: $other")
      val step = EnginePlanner.prepare(
        PlanFacts.read(text),
        catalog,
        "lake",
        catalog.currentSnapshot().get,
        TpchLakePlans.BenchmarkNodes,
        EngineSettings.of(engine, split),
        CostModel(split.defaultSecPerGib)
      )
      val (p, ranges) = step match
        case EngineStep.Measured(p, Some(_)) if EnginePlanner.oneNodeSec(p) < split.minSeconds =>
          (p, Map.empty[Int, KeyRange])
        case EngineStep.Measured(p, Some(sql)) =>
          val rows = known.getOrElse(
            TpcdsKeyRangesSpec.sha256(sql),
            fail(s"$q's key range read is not in key-ranges.tsv")
          )
          (p, KeyRangeSql.read(rows, p.asks))
        case EngineStep.Measured(p, None) => (p, Map.empty[Int, KeyRange])
        case other                        => fail(s"$q not measured: $other")
      val planning = EnginePlanner.finish(p, ranges)
      val answered = if planning.rangedRefusal.isDefined then Map.empty[Int, KeyRange] else ranges
      val choice   = EnginePlanner
        .searchOver(p, EnginePlanner.narrowedLeaves(p, answered))
        .fold(r => fail(s"$q: $r"), identity)
      val shared  = if planning.sharedRefusal.isDefined then choice.unshared else choice.chosen
      val decided = planning.outcome.fold(
        r => s"one_node $r",
        plan => s"split predicted_sec=${f(plan.predictedSec)} stages=${plan.graph.stages.size}"
      )
      val oneNode = planning.oneNodeSec.fold("")(s => s" one_node_sec=${f(s)}")
      val leaves  = s" ranges=${ranges.size} traced_ranges=${answered.size}"
      val ranged  = planning.rangedRefusal.fold("")(r => s" ranged_refusal=$r")
      val sharing = planning.sharedRefusal.fold("")(r => s" shared_refusal=$r")
      Files.writeString(
        out.resolve(s"$q.txt"),
        PlanTrace.render(facts, shared) + s"planner $decided$oneNode$leaves$ranged$sharing\n"
      )
      info(s"$q: ${out.resolve(s"$q.txt")}")
    }
  }
