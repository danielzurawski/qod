package ai.starlake.quack.split.engine

import ai.starlake.quack.split.SplitDecision
import io.circe.Json
import io.circe.parser.parse
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.nio.file.{Files, Path}

/** The split decision, planner included, over the 99 TPC-DS queries recorded at scale factor 1000
  * ([[TpcdsSf1000]], [[TpcdsSf1000RecordingSpec]]), with no node and no Postgres: under the default
  * settings and under the end to end tests' settings, on the benchmark's eight idle nodes and on
  * four beside them, as [[TpchLakePlanSpec]] plans TPC-H. Every answer, with the planner's
  * predicted times, is pinned in the recording's `outcomes.txt`, and for each query the stage graph
  * the defaults choose on eight nodes, or the reason they keep it on one, in `graphs/<query>.json`;
  * `QOD_UPDATE_RECORDINGS=1` writes them instead. The headline answers are also checked here, so a
  * file rewritten by mistake cannot hide them.
  */
class TpcdsLakePlanSpec extends AnyFlatSpec with Matchers:
  import TpchLakePlans.*
  import TpcdsLakePlanSpec.*

  private val updating = sys.env.get("QOD_UPDATE_RECORDINGS").contains("1")

  private lazy val sf1000: Map[String, List[String]] = TpcdsSf1000.Schemas
    .map(s =>
      s -> outcomes(
        TpcdsSf1000.Dir.resolve(s),
        s"sf1000 $s",
        s"USE lake.$s",
        Sf1000Nodes,
        TpcdsSf1000.Queries,
        TpcdsSf1000.Texts
      )
    )
    .toMap

  private def pin(file: Path, text: String): Unit =
    if updating then
      Files.createDirectories(file.getParent)
      Files.writeString(file, text)
    withClue(s"$file moved: rerun with QOD_UPDATE_RECORDINGS=1 and review the diff\n") {
      Files.readString(file) shouldBe text
    }

  "the split decision over TPC-DS on DuckLake" should "answer every query as pinned" in
    TpcdsSf1000.Schemas.foreach(s =>
      pin(TpcdsSf1000.Dir.resolve(s).resolve("outcomes.txt"), sf1000(s).mkString("", "\n", "\n"))
    )

  it should "choose the pinned stage graph for every query on eight nodes by default" in
    TpcdsSf1000.Schemas.foreach { s =>
      val dir     = TpcdsSf1000.Dir.resolve(s)
      val catalog = new RecordedCatalog(
        RecordedCatalog.read(Files.readString(dir.resolve("catalog.json")))
      )
      val (_, split, engine) = Profiles.find(_._1 == "default").get
      TpcdsSf1000.Queries.foreach { q =>
        val facts  = Files.readString(dir.resolve(s"$q.facts"))
        val use    = s"USE lake.$s"
        val text   = TpcdsSf1000.Texts.get(q)
        val (d, _) = decide(catalog, facts, q, use, split, engine, BenchmarkNodes, text)
        pin(dir.resolve("graphs").resolve(s"$q.json"), graph(d))
      }
    }

  it should "share store_sales among q09, q28 and q88, and pin q65 as offered no share" in
    TpcdsSf1000.Schemas.foreach { s =>
      val dir     = TpcdsSf1000.Dir.resolve(s)
      val catalog =
        new RecordedCatalog(RecordedCatalog.read(Files.readString(dir.resolve("catalog.json"))))
      val (_, split, engine) = Profiles.find(_._1 == "default").get
      List("q09", "q28", "q65", "q88").foreach { q =>
        val text   = Files.readString(dir.resolve(s"$q.facts"))
        val (d, _) = decide(
          catalog,
          text,
          q,
          s"USE lake.$s",
          split,
          engine,
          BenchmarkNodes,
          TpcdsSf1000.Texts.get(q)
        )
        val facts = PlanFacts.read(text) match
          case Right(FactsAnswer.Described(f)) => f
          case other                           => fail(s"$q: $other")
        val g = d.plan
          .filter(_ => d.decision == SplitDecision.Split)
          .map(_.plan.graph)
          .getOrElse(fail(s"$q one node: ${d.reason}"))
        def table(op: Int): Option[String] = facts.op(op).body match
          case OpBody.Get(_, _, t, _, _, _, _, _) => Some(t)
          case _                                  => None
        withClue(s"$s $q: ") {
          if q == "q65" then
            // A known limit: DuckDB's UNUSED_COLUMNS narrows one compensation of plan B below plan
            // A's width, and the finder's width check drops the share. A fix that makes q65 share
            // fails here, and this pin is then updated to the shared shape.
            facts.shares shouldBe empty
            g.shared shouldBe empty
          else
            g.shared should not be empty
            g.stages.count(_.reads.exists(r => table(r.op).contains("store_sales"))) shouldBe 1
        }
      }
    }

  it should "spread q51's and q97's full joins and q89's window over the pool, and still split q17" in
    TpcdsSf1000.Schemas.foreach { s =>
      val dir     = TpcdsSf1000.Dir.resolve(s)
      val catalog =
        new RecordedCatalog(RecordedCatalog.read(Files.readString(dir.resolve("catalog.json"))))
      val (_, split, engine)                          = Profiles.find(_._1 == "default").get
      def planned(q: String): (PlanFacts, StageGraph) =
        val text   = Files.readString(dir.resolve(s"$q.facts"))
        val (d, _) = decide(
          catalog,
          text,
          q,
          s"USE lake.$s",
          split,
          engine,
          BenchmarkNodes,
          TpcdsSf1000.Texts.get(q)
        )
        val facts = PlanFacts.read(text) match
          case Right(FactsAnswer.Described(f)) => f
          case other                           => fail(s"$s $q: $other")
        val g = d.plan
          .filter(_ => d.decision == SplitDecision.Split)
          .map(_.plan.graph)
          .getOrElse(fail(s"$s $q one node: ${d.reason}"))
        facts -> g
      def spread(g: StageGraph, op: Int): Boolean =
        g.stages.exists(st => st.tasks > 1 && st.ops.contains(StageOp(op, OpMode.Whole)))
      def ops(facts: PlanFacts)(p: OpBody => Boolean): List[Int] =
        facts.operators.toList.filter(o => p(o.body)).map(_.id)
      withClue(s"$s: ") {
        List("q51", "q97").foreach { q =>
          val (facts, g) = planned(q)
          val fullJoins  = ops(facts) {
            case OpBody.Join("full", _, _, _) => true
            case _                            => false
          }
          withClue(q)(fullJoins should not be empty)
          fullJoins.foreach(j => withClue(s"$q join $j: ")(spread(g, j) shouldBe true))
        }
        val (q89, g89) = planned("q89")
        val windows    = ops(q89)(_.isInstanceOf[OpBody.Window])
        withClue("q89")(windows should not be empty)
        windows.foreach(w => withClue(s"q89 window $w: ")(spread(g89, w) shouldBe true))
        planned("q17")
      }
    }

  it should "keep on one node at scale factor 1000 by default the queries the node does not describe" in
    TpcdsSf1000.Schemas.foreach { s =>
      val label   = s"sf1000 $s n$BenchmarkNodes"
      val oneNode = TpcdsSf1000.Queries
        .map(q =>
          sf1000(s).find(_.startsWith(s"$q $label default ")).getOrElse(fail(s"$q $label missing"))
        )
        .filter(_.contains(" one_node "))
        .map(_.split(' ').toList)
        .collect { case q :: _ :: _ :: _ :: _ :: _ :: reason :: _ => q -> reason }
      Refused.foreach((reason, queries) =>
        withClue(s"$label $reason: ") {
          oneNode.collect { case (q, `reason`) => q } shouldBe queries
        }
      )
    }

object TpcdsLakePlanSpec:

  /** The queries qod-node does not describe, so the defaults keep them on one node, by its reason:
    * none. No volatile function, as the `error()` DuckDB adds to a scalar subquery that may return
    * more than one row (q06, q14, q44, q54, q58) is described; and no join side that nothing reads
    * holding an expression that may raise (`eliminable_join`).
    */
  val Refused: List[(String, List[String])] = List(
    "volatile_function" -> Nil,
    "eliminable_join"   -> Nil
  )

  /** The stage graph of a decision to split, indented with its keys sorted, or the reason it keeps
    * the query on one node.
    */
  def graph(d: SplitDecision): String =
    val json = d.plan match
      case Some(p) if d.decision == SplitDecision.Split =>
        parse(StageGraph.json(p.plan.graph)).fold(e => throw e, identity)
      case _ => Json.obj("one_node" -> Json.fromString(d.reason))
    json.spaces2SortKeys + "\n"
