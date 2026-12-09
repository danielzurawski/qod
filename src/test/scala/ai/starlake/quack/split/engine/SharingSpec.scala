package ai.starlake.quack.split.engine

import ai.starlake.quack.split.ShapeStats
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

/** The greedy choice of shares, and Search over a chosen set. */
class SharingSpec extends AnyFlatSpec with Matchers:
  import EnginePlannerSpec.*
  import SharingSpec.*

  "Sharing.choose" should "share many reads of one table under other predicates" in:
    val (facts, _) = sums("big", 8)
    chosen(facts, ShareChoice.ByCost).shared shouldBe Set(0)

  it should "choose a set only when it lowers the predicted seconds" in:
    val (facts, _) = sums("big", 8)
    val by         = chosen(facts, ShareChoice.ByCost)
    by.seconds should be < secondsWith(facts, Set.empty)

  it should "never choose a set slower than none" in:
    val (facts, _) = sums("small_sums", 2)
    chosen(facts, ShareChoice.ByCost).seconds should be <= secondsWith(facts, Set.empty)

  it should "leave a share out when its cover costs more than it saves" in:
    val (facts, _) = sums("small_sums", 2)
    secondsWith(facts, Set(0)) should be > secondsWith(facts, Set.empty)
    chosen(facts, ShareChoice.ByCost).shared shouldBe empty

  it should "share every candidate under All, whatever the cost" in:
    val (facts, _) = sums("small_sums", 2)
    chosen(facts, ShareChoice.All).shared shouldBe Set(0)

  it should "take the lower id when two shares save the same" in:
    val facts = twoTables()
    secondsWith(facts, Set(0)) shouldBe secondsWith(facts, Set(1))
    val first = Sharing.choose(
      facts,
      ShareChoice.ByCost,
      s => searchWith(facts, s.intersect(Set(0, 1)).take(1))
    )
    first.map(_.chosen.shared) shouldBe Right(Set(0))

  it should "answer the plan with no share beside the chosen one" in:
    val (facts, _) = sums("big", 8)
    for choice <- List(ShareChoice.ByCost, ShareChoice.All) do
      val c = Sharing.choose(facts, choice, s => searchWith(facts, s)).fold(r => fail(r), identity)
      c.chosen.shared shouldBe Set(0)
      c.unshared.shared shouldBe empty
      c.unshared.seconds shouldBe secondsWith(facts, Set.empty)
    // A choice that runs no share answers that plan twice.
    val (small, _) = sums("small_sums", 2)
    val none       =
      Sharing
        .choose(small, ShareChoice.ByCost, s => searchWith(small, s))
        .fold(r => fail(r), identity)
    none.chosen shouldBe theSameInstanceAs(none.unshared)

  "Search" should "plan a shared consumer through its compensation and read the cover once" in:
    val (facts, blocks) = sums("big", 4)
    val (best, ctes)    = searchWith(facts, Set(0)).run().fold(r => fail(r), identity)
    val graph           = Assembly.graph(best.plan, ctes, Map.empty, Set(0))
    val cover           = facts.share(0).get.cover
    // The cover, an aggregate over big, is split over its get's tasks: its partial stage and its
    // final stage both have it as root. Once is one stage finishing it and one reading its get.
    graph.stages.count(s =>
      s.root == cover && !s.ops.contains(StageOp(cover, OpMode.Partial))
    ) shouldBe 1
    graph.stages.count(_.reads.exists(r => !facts.inStatement(r.op))) shouldBe 1
    blocks.foreach(b => graph.stages.exists(_.ops.exists(_.op == b.op)) shouldBe false)
    ctes.keySet shouldBe Set(0)

  it should "run no share operator when no share is chosen" in:
    val (facts, _)   = sums("big", 4)
    val (best, ctes) = searchWith(facts, Set.empty).run().fold(r => fail(r), identity)
    val graph        = Assembly.graph(best.plan, ctes, Map.empty, Set.empty)
    graph.stages.forall(_.ops.forall(o => facts.inStatement(o.op))) shouldBe true

  it should "carry the cover's hash partitioning through a compensation" in:
    val (facts, joined) = groupedPair()
    val (best, ctes)    = searchWith(facts, Set(0)).run().fold(r => fail(r), identity)
    val graph           = Assembly.graph(best.plan, ctes, Map.empty, Set(0))
    val stage           = holding(graph, joined.op)
    keyed(graph, stage).map(_._1).toSet shouldBe Set(ExchangeKind.Hash)
    // Carried: the join's stage reads the cover at the share's references, with no exchange of its
    // own between a compensation and the join.
    val refs = facts.operators.collect { case o if o.body == OpBody.CteRef(0) => o.id }.toSet
    stage.inputs.map(_.op).toSet shouldBe refs

  "EnginePlanner.runsWhole" should "follow a shared consumer to its compensation" in:
    val (facts, _)   = sums("big", 4)
    val (best, ctes) = searchWith(facts, Set(0)).run().fold(r => fail(r), identity)
    val graph        = Assembly.graph(best.plan, ctes, Map.empty, Set(0))
    EnginePlanner.runsWhole(facts, graph) shouldBe None
    EnginePlanner.runsWhole(facts, graph.copy(shared = Nil)).isDefined shouldBe true
    EnginePlanner.runsWhole(facts, graph.copy(shared = List(5))).get should include("share")

  it should "refuse a graph that names a share its plan does not run" in:
    val (facts, _)   = sums("big", 4)
    val (best, ctes) = searchWith(facts, Set.empty).run().fold(r => fail(r), identity)
    val graph        = Assembly.graph(best.plan, ctes, Map.empty, Set.empty)
    EnginePlanner.runsWhole(facts, graph) shouldBe None
    EnginePlanner.runsWhole(facts, graph.copy(shared = List(0))).isDefined shouldBe true

  "EnginePlanner.oneNodeSec" should "count the statement's own reads only" in:
    val (facts, _) = sums("big", 4)
    val p          = prepared(facts)
    facts.gets.count(g => facts.inStatement(g.id)) shouldBe 4
    facts.gets.size shouldBe 5
    EnginePlanner.oneNodeSec(p) shouldBe
      p.leaves.statementBytes(facts) / ShapeStats.Gib * p.cost.secPerGib

  "EnginePlanner.plan" should "share by cost and say so in the graph" in:
    val (facts, _) = sums("big", 8)
    graph(facts).shared shouldBe List(0)

  it should "plan a statement whose facts offer no share as before" in:
    val b    = new FactsBuilder
    val big  = b.get("big", BigCols, BigRows)
    val root = summed(b, b.filter(big, BigRows / 2), big.cols(2))
    graph(b.build(root)).shared shouldBe Nil

  it should "read a chosen share's cover once, and none of its consumers' gets" in:
    val (facts, _) = sums("big", 8)
    val p          = prepared(facts)
    val coverGets  = facts.gets.collect { case g if !facts.inStatement(g.id) => g.id }
    coverGets.size shouldBe 1
    val cover    = p.leaves.byOp(coverGets.head).bytes
    val planning = plan(facts)
    val chosen   = planning.outcome.fold(r => fail(r), identity)
    chosen.graph.shared shouldBe List(0)
    chosen.readBytes shouldBe cover
    // One node reads the statement's own gets, eight reads of the same table (D11).
    p.leaves.statementBytes(facts) shouldBe 8 * cover
    planning.bytesRead shouldBe Some(p.leaves.statementBytes(facts))

  it should "read a statement's own gets when its facts offer no share" in:
    val b     = new FactsBuilder
    val big   = b.get("big", BigCols, BigRows)
    val facts = b.build(summed(b, b.filter(big, BigRows / 2), big.cols(2)))
    plan(facts).outcome.fold(r => fail(r), _.readBytes) shouldBe
      prepared(facts).leaves.statementBytes(facts)

  it should "hold a shared plan's gathers to the bytes it reads, not the statement's" in:
    val (facts, _) = sums("big", 8)
    val planning   = plan(facts)
    val chosen     = planning.outcome.fold(r => fail(r), identity)
    // Half of what the plan reads: past the quarter the guard allows of it, within a quarter of
    // the statement's own gets, which one node reads.
    val sent = chosen.readBytes / 2
    sent.toDouble should be > GatherGuard.FloorBytes.toDouble
    val all = chosen.graph.exchanges.map(_.id -> sent).toMap
    GatherGuard.overrun(chosen.graph, chosen.plannedBytes, chosen.readBytes, all) should not be None
    GatherGuard.overrun(chosen.graph, chosen.plannedBytes, planning.bytesRead.get, all) shouldBe
      None

  it should "judge the plan with no share when the shared plan is refused" in:
    // The share is chosen by cost, and its cover's stage makes three stages where the plan with no
    // share runs in two: at most two stages, the shared plan is refused too_many_stages.
    val facts                     = joinedPair()
    def graphOf(shared: Set[Int]) =
      val (best, ctes) = searchWith(facts, shared).run().fold(r => fail(r), identity)
      Assembly.graph(best.plan, ctes, Map.empty, shared)
    chosen(facts, ShareChoice.ByCost).shared shouldBe Set(0)
    graphOf(Set(0)).stages.size shouldBe 3
    graphOf(Set.empty).stages.size shouldBe 2
    val planning = plan(facts, settings = EngineSettings.Default.copy(maxStages = 2))
    val answered = planning.outcome.fold(r => fail(r), identity)
    answered.graph shouldBe graphOf(Set.empty)
    answered.graph.shared shouldBe Nil
    answered.predictedSec shouldBe secondsWith(facts, Set.empty)
    planning.sharedRefusal shouldBe Some("too_many_stages")
    // Both refused: the statement stays on one node, with the shared plan's refusal.
    val none = plan(facts, settings = EngineSettings.Default.copy(maxStages = 1))
    none.outcome shouldBe Left("too_many_stages")
    none.sharedRefusal shouldBe None

  "Leaves" should "never put a share's get and a statement's get in one co-cut family" in:
    val facts    = joinedPair()
    val families = prepared(facts).leaves.cuts.toList
      .flatMap((op, cuts) => cuts.map(_.family -> op))
      .groupMap(_._1)(_._2)
      .values
      .map(_.toSet)
      .toList
    // Both kinds of family exist, so the check below is not vacuous.
    families.exists(f => f.size >= 2 && f.forall(facts.inStatement)) shouldBe true
    families.exists(f => f.size >= 2 && f.forall(op => !facts.inStatement(op))) shouldBe true
    families.filter(f => f.exists(facts.inStatement) && !f.forall(facts.inStatement)) shouldBe empty

object SharingSpec:
  import EnginePlannerSpec.*

  /** `n` ungrouped sums over `table` (a table of [[EnginePlannerSpec.Catalog]] with [[BigCols]]),
    * each under its own filter, put together by a union, and one share of all of them: a cover
    * summing under the OR of the filters, each compensation a projection of its own call.
    */
  def sums(table: String, n: Int): (PlanFacts, List[Node]) =
    val b      = new FactsBuilder
    val rows   = if table == "small_sums" then SmallRows else BigRows
    val blocks = (0 until n).toList.map { _ =>
      val g = b.get(table, BigCols, rows)
      b.aggregate(b.filter(g, rows / 10), Nil, List(("sum", Some(g.cols(2)), false)), 1)
    }
    val root  = b.setOperation("union", all = true, blocks, n)
    val get   = b.get(table, BigCols, rows)
    val cover = b.aggregate(
      b.filter(get, math.min(rows, rows / 10 * n)),
      Nil,
      blocks.map(_ => ("sum", Some(get.cols(2)), false)),
      1
    )
    val consumers = blocks.zipWithIndex.map { (block, i) =>
      val ref         = b.cteRef(0, cover)
      val (top, from) = b.compensation(ref, block, List(Some(ref.cols(i))))
      ShareConsumer(block.op, top.op, from)
    }
    (b.buildShared(root, List(Share(0, 0, cover.op, consumers))), blocks)

  /** Two sums of big's v grouped by g, each under its own filter, joined on g, and one share whose
    * cover groups by g with both sums and both presence counts.
    */
  def groupedPair(): (PlanFacts, Node) =
    val b      = new FactsBuilder
    val groups = BigRows / 10
    val blocks = (0 until 2).toList.map { _ =>
      val g = b.get("big", BigCols, BigRows)
      b.aggregate(
        b.filter(g, BigRows / 2),
        List(g.cols(1)),
        List(("sum", Some(g.cols(2)), false)),
        groups
      )
    }
    val joined =
      b.join("inner", blocks(0), blocks(1), List(blocks(0).cols(0) -> blocks(1).cols(0)), groups)
    val root  = summed(b, joined, blocks(0).cols(1))
    val get   = b.get("big", BigCols, BigRows)
    val cover = b.aggregate(
      b.filter(get, BigRows),
      List(get.cols(1)),
      List(
        ("sum", Some(get.cols(2)), false),
        ("sum", Some(get.cols(2)), false),
        ("count_star", None, false),
        ("count_star", None, false)
      ),
      groups
    )
    (b.buildShared(root, List(Share(0, 0, cover.op, presentIn(b, cover, blocks, groups)))), joined)

  /** Each of `blocks` (a group column, then a sum) as a consumer of the share whose cover is
    * `cover` (the group, each block's sum, then each block's presence count): its compensation
    * keeps the cover's present groups and projects the group and its own sum.
    */
  private def presentIn(
      b: FactsBuilder,
      cover: Node,
      blocks: List[Node],
      groups: Long
  ): List[ShareConsumer] =
    blocks.zipWithIndex.map { (block, i) =>
      val ref         = b.cteRef(0, cover)
      val present     = b.filter(ref, groups)
      val (top, from) =
        b.compensation(present, block, List(Some(ref.cols(0)), Some(ref.cols(1 + i))))
      ShareConsumer(block.op, top.op, from)
    }

  /** Two sums of big2's w grouped by big's k, each over big joined to big2 on k under its own
    * filter, joined on k by the statement, and one share whose cover joins big to big2 on k and
    * groups by k with both sums and both presence counts: equality joins both in the statement and
    * in the cover.
    */
  def joinedPair(): PlanFacts =
    val b                            = new FactsBuilder
    val groups                       = BigRows / 10
    def joined(): (Node, Node, Node) =
      val l = b.get("big", BigCols, BigRows)
      val r = b.get("big2", Big2Cols, BigRows)
      (l, r, b.join("inner", l, r, List(l.cols(0) -> r.cols(0)), BigRows))
    val blocks = (0 until 2).toList.map { _ =>
      val (l, r, j) = joined()
      b.aggregate(
        b.filter(j, BigRows / 2),
        List(l.cols(0)),
        List(("sum", Some(r.cols(1)), false)),
        groups
      )
    }
    val top =
      b.join("inner", blocks(0), blocks(1), List(blocks(0).cols(0) -> blocks(1).cols(0)), groups)
    val root      = summed(b, top, blocks(0).cols(1))
    val (l, r, j) = joined()
    val cover     = b.aggregate(
      b.filter(j, BigRows),
      List(l.cols(0)),
      List(
        ("sum", Some(r.cols(1)), false),
        ("sum", Some(r.cols(1)), false),
        ("count_star", None, false),
        ("count_star", None, false)
      ),
      groups
    )
    b.buildShared(root, List(Share(0, 0, cover.op, presentIn(b, cover, blocks, groups))))

  /** [[sums]] over big and over big2 in one statement, each with its own share. */
  def twoTables(): PlanFacts =
    val b                                                             = new FactsBuilder
    def blocks(table: String, cols: List[(String, String)], col: Int) =
      (0 until 4).toList.map { _ =>
        val g = b.get(table, cols, BigRows)
        b.aggregate(b.filter(g, BigRows / 10), Nil, List(("sum", Some(g.cols(col)), false)), 1)
      }
    val first                          = blocks("big", BigCols, 2)
    val second                         = blocks("big", BigCols, 2)
    val root                           = b.setOperation("union", all = true, first ++ second, 8)
    def share(id: Int, of: List[Node]) =
      val get   = b.get("big", BigCols, BigRows)
      val cover =
        b.aggregate(
          b.filter(get, BigRows / 10 * 4),
          Nil,
          of.map(_ => ("sum", Some(get.cols(2)), false)),
          1
        )
      val consumers = of.zipWithIndex.map { (block, i) =>
        val ref         = b.cteRef(id, cover)
        val (top, from) = b.compensation(ref, block, List(Some(ref.cols(i))))
        ShareConsumer(block.op, top.op, from)
      }
      Share(id, id, cover.op, consumers)
    b.buildShared(root, List(share(0, first), share(1, second)))

  def prepared(facts: PlanFacts): Prepared =
    EnginePlanner.prepare(
      Right(FactsAnswer.Described(facts)),
      Catalog,
      "memory",
      1L,
      8,
      EngineSettings.Default,
      Cost
    ) match
      case EngineStep.Measured(p, _) => p
      case other                     => throw new IllegalStateException(s"not measured: $other")

  def searchWith(facts: PlanFacts, shared: Set[Int]): Search =
    val p = prepared(facts)
    new Search(p.facts, p.leaves, p.settings, p.cost, p.nodes, shared)

  def secondsWith(facts: PlanFacts, shared: Set[Int]): Double =
    val search = searchWith(facts, shared)
    search.run().fold(r => throw new IllegalStateException(r), (best, _) => search.total(best))

  def chosen(facts: PlanFacts, choice: ShareChoice): Shared =
    Sharing
      .choose(facts, choice, s => searchWith(facts, s))
      .fold(r => throw new IllegalStateException(r), _.chosen)
