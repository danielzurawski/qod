package ai.starlake.quack.split.engine

import ai.starlake.quack.split.{Bound, ShapeStats}
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.nio.charset.StandardCharsets

/** The planner's rules (design: distributed SELECT engine, "Planner") on hand-built plans over
  * three 8 GiB tables and a small one: which inputs may sit whole in every task, when a join or an
  * aggregate keeps its input's placement, what runs once, and why a statement is not planned.
  */
class EnginePlannerSpec extends AnyFlatSpec with Matchers:
  import EnginePlannerSpec.*

  "EnginePlanner" should "join two tables cut on the joined column in one stage" in:
    val b      = new FactsBuilder
    val big    = b.get("big", BigCols, BigRows)
    val big2   = b.get("big2", Big2Cols, BigRows)
    val joined = b.join("inner", big, big2, List(big.cols(0) -> big2.cols(0)), BigRows)
    val g      = graph(b.build(summed(b, joined, big2.cols(1))))
    val stage  = holding(g, joined.op)
    stage.tasks shouldBe 8
    stage.reads.map(r => r.op -> r.cut.map(_.column)) shouldBe
      List(big.op -> Some("k"), big2.op -> Some("k"))
    stage.inputs shouldBe Nil

  it should "move the other side of a join into the ranges of a side cut on the key" in:
    // big is cut on k; big3 is cut on j, so its k is in no range big's tasks share: big3 moves by
    // range on k into big's ranges, and big stays where it is.
    val b      = new FactsBuilder
    val big    = b.get("big", BigCols, BigRows)
    val big3   = b.get("big3", Big3Cols, BigRows)
    val joined = b.join("inner", big, big3, List(big.cols(0) -> big3.cols(1)), BigRows)
    val g      = graph(b.build(summed(b, joined, big.cols(2))))
    val stage  = holding(g, joined.op)
    stage.reads.map(r => r.op -> r.cut.map(_.column)) shouldBe List(big.op -> Some("k"))
    val ranged = read(g, stage)
    ranged.map(e => e.kind -> e.keys) shouldBe
      List(ExchangeKind.Range -> List(ExchangeKey(big3.cols(1), "BIGINT")))
    ranged.head.partitions shouldBe stage.tasks
    ranged.head.cut.map(_.ranges.size) shouldBe Some(stage.tasks)
    // The moved rows meet big's only when the exchange sends by the very ranges big is read by.
    ranged.head.cut.map(_.ranges) shouldBe
      stage.reads.find(_.op == big.op).flatMap(_.cut).map(_.ranges)
    g.stage(ranged.head.from).ops.map(_.op) should contain(big3.op)

  it should "keep a later join on the same key in the ranges a range move joined" in:
    val b      = new FactsBuilder
    val big    = b.get("big", BigCols, BigRows)
    val big3   = b.get("big3", Big3Cols, BigRows)
    val first  = b.join("inner", big, big3, List(big.cols(0) -> big3.cols(1)), BigRows)
    val big2   = b.get("big2", Big2Cols, BigRows)
    val second = b.join("inner", first, big2, List(big3.cols(1) -> big2.cols(0)), BigRows)
    val g      = graph(b.build(summed(b, second, big2.cols(1))))
    holding(g, second.op) shouldBe holding(g, first.op)
    holding(g, second.op).reads.map(_.op).toSet shouldBe Set(big.op, big2.op)

  it should "read a small table whole in every task of a join" in:
    val b      = new FactsBuilder
    val big    = b.get("big", BigCols, BigRows)
    val small  = b.get("small", SmallCols, SmallRows)
    val joined = b.join("inner", big, small, List(big.cols(1) -> small.cols(0)), BigRows)
    val g      = graph(b.build(summed(b, joined, big.cols(2))))
    val stage  = holding(g, joined.op)
    stage.tasks shouldBe 8
    stage.reads.exists(r => r.op == small.op && r.cut.isEmpty) shouldBe true
    read(g, stage).exists(e =>
      e.kind == ExchangeKind.Broadcast && g.stage(e.from).ops.exists(_.op == small.op)
    ) shouldBe false

  it should "broadcast a small table's needed columns rather than read its files in every task" in:
    // big and big3 join on columns neither is cut on: both are hashed into more partitions than
    // nodes, so a table read whole in every task is read several times per node. wide's files
    // hold 800 MiB; the join needs 8 MB of them.
    val b      = new FactsBuilder
    val big    = b.get("big", BigCols, BigRows)
    val big3   = b.get("big3", Big3Cols, BigRows)
    val first  = b.join("inner", big, big3, List(big.cols(1) -> big3.cols(1)), BigRows)
    val wide   = b.get("wide", List("id" -> "BIGINT"), WideRows)
    val joined = b.join("inner", first, wide, List(big.cols(3) -> wide.cols(0)), BigRows)
    val g      = graph(b.build(summed(b, joined, big.cols(2))))
    val stage  = holding(g, joined.op)
    stage.tasks should be > 8
    stage.reads.find(_.op == wide.op) shouldBe None
    read(g, stage).exists(e =>
      e.kind == ExchangeKind.Broadcast && g.stage(e.from).ops.exists(_.op == wide.op)
    ) shouldBe true

  it should "never put the side an outer join keeps whole in every task" in:
    def joinStage(joinType: String): (StageGraph, Stage, Node) =
      val b      = new FactsBuilder
      val small  = b.get("small", SmallCols, SmallRows)
      val big    = b.get("big", BigCols, BigRows)
      val joined = b.join(joinType, small, big, List(small.cols(0) -> big.cols(1)), BigRows)
      val g      = graph(b.build(summed(b, joined, big.cols(2))))
      (g, holding(g, joined.op), small)
    // A left join keeps every row of `small`: both sides are hashed on the key.
    val (left, leftStage, _) = joinStage("left")
    leftStage.tasks should be > 1
    leftStage.reads shouldBe Nil
    leftStage.inputs.map(i => left.exchange(i.exchange).kind) shouldBe List(
      ExchangeKind.Hash,
      ExchangeKind.Hash
    )
    // A right join keeps every row of `big`: `small` may sit whole in every task.
    val (_, rightStage, small) = joinStage("right")
    rightStage.tasks shouldBe 8
    rightStage.reads.find(_.op == small.op).flatMap(_.cut) shouldBe None
    rightStage.inputs shouldBe Nil

  it should "join in one task a full join with no equality" in:
    val b      = new FactsBuilder
    val big    = b.get("big", BigCols, BigRows)
    val big3   = b.get("big3", Big3Cols, BigRows)
    val joined = b.join("full", big, big3, List(big.cols(1) -> big3.cols(1)), BigRows, op = "<")
    val facts  = b.build(summed(b, joined, big.cols(2)))
    plan(facts).outcome match
      case Right(p)     => holding(p.graph, joined.op).tasks shouldBe 1
      case Left(reason) => reason shouldBe "one_node_cheaper"

  it should "hash both sides of a full join on its keys" in:
    val b      = new FactsBuilder
    val big    = b.get("big", BigCols, BigRows)
    val big3   = b.get("big3", Big3Cols, BigRows)
    val joined = b.join("full", big, big3, List(big.cols(1) -> big3.cols(1)), BigRows)
    val g      = graph(b.build(summed(b, joined, big.cols(2))))
    val stage  = holding(g, joined.op)
    stage.tasks should be > 1
    stage.inputs.map(i => g.exchange(i.exchange).kind) shouldBe List(
      ExchangeKind.Hash,
      ExchangeKind.Hash
    )

  it should "only put the right side of a null-aware mark join whole in every task" in:
    val b      = new FactsBuilder
    val big    = b.get("big", BigCols, BigRows)
    val small  = b.get("small", SmallCols, SmallRows)
    val marked =
      b.join("mark", big, small, List(big.cols(1) -> small.cols(0)), BigRows, nullAware = true)
    val g     = graph(b.build(summed(b, marked, big.cols(2))))
    val stage = holding(g, marked.op)
    stage.tasks shouldBe 8
    stage.reads.find(_.op == small.op).flatMap(_.cut) shouldBe None
    stage.inputs.filter(_.op == marked.op) shouldBe Nil

  it should "join a null-aware mark join over two big inputs in one task" in:
    val b      = new FactsBuilder
    val big    = b.get("big", BigCols, BigRows)
    val big3   = b.get("big3", Big3Cols, BigRows)
    val marked =
      b.join("mark", big, big3, List(big.cols(1) -> big3.cols(1)), BigRows, nullAware = true)
    val facts = b.build(summed(b, marked, big.cols(2)))
    plan(facts).outcome match
      case Right(p)     => holding(p.graph, marked.op).tasks shouldBe 1
      case Left(reason) => reason shouldBe "one_node_cheaper"

  it should "run once a limit over rows every task holds" in:
    val b       = new FactsBuilder
    val big     = b.get("big", BigCols, BigRows)
    val small   = b.get("small", SmallCols, SmallRows)
    val limited = b.limit(small, 10)
    val joined  = b.join("inner", big, limited, List(big.cols(1) -> small.cols(0)), BigRows)
    val g       = graph(b.build(summed(b, joined, big.cols(2))))
    holding(g, limited.op).tasks shouldBe 1
    holding(g, joined.op).tasks shouldBe 8

  it should "split a count of distinct values with no group on a hash of the value" in:
    val b     = new FactsBuilder
    val big   = b.get("big", BigCols, BigRows)
    val count = b.aggregate(big, Nil, List(("count", Some(big.cols(3)), true)), 1)
    val g     = graph(b.build(b.projection(count, count.cols)))
    g.exchanges.map(e => e.kind -> e.keys.map(_.col)) shouldBe
      List(ExchangeKind.Hash -> List(big.cols(3)), ExchangeKind.Gather -> Nil)
    g.stages.flatMap(_.ops.filter(_.op == count.op).map(_.mode)) shouldBe List(
      OpMode.Partial,
      OpMode.Final
    )

  it should "hash on its group keys an aggregate that does not split" in:
    val b      = new FactsBuilder
    val big    = b.get("big", BigCols, BigRows)
    val median =
      b.aggregate(big, List(big.cols(1)), List(("median", Some(big.cols(2)), false)), BigRows / 10)
    val g     = graph(b.build(b.projection(median, median.cols)))
    val stage = holding(g, median.op)
    stage.tasks should be > 1
    stage.inputs.map(i => g.exchange(i.exchange).keys.map(_.col)) shouldBe List(List(big.cols(1)))

  it should "never split an aggregate with an ORDER BY into partial and final" in:
    // DuckDB's rewriter turns an ordered any_value into arg_min; avg and a DOUBLE sum keep theirs.
    def averaged(orderBy: Boolean): (StageGraph, Node) =
      val b   = new FactsBuilder
      val big = b.get("big", BigCols, BigRows)
      val avg = b.aggregate(
        big,
        List(big.cols(1)),
        List(("avg", Some(big.cols(3)), false)),
        1000,
        orderBy = orderBy
      )
      (graph(b.build(b.projection(avg, avg.cols))), avg)
    val (g, avg) = averaged(orderBy = true)
    runs(g, avg.op).map(_._2) shouldBe List(OpMode.Whole)
    keyed(g, holding(g, avg.op)).map(_._1) should (equal(List(ExchangeKind.Hash)) or equal(
      List(ExchangeKind.Gather)
    ))
    // Control: with no ORDER BY the same aggregate splits.
    val (plain, plainAvg) = averaged(orderBy = false)
    runs(plain, plainAvg.op).map(_._2) shouldBe List(OpMode.Partial, OpMode.Final)

  it should "never split max(x, n) or min(x, n) into partial and final" in:
    // Both answer the n largest or smallest as a list: a max or min of the partial lists keeps one
    // task's list. Their n is an argument as qod-node describes a constant, over no column.
    def extremes(withN: Boolean): (StageGraph, Node) =
      val b     = new FactsBuilder
      val big   = b.get("big", BigCols, BigRows)
      val v     = big.cols(2)
      val args  = FactKey.Col(v, None) :: (if withN then List(FactKey.Expr(Nil, "BIGINT")) else Nil)
      val t     = if withN then b.typeOf(v) + "[]" else b.typeOf(v)
      val calls = List("max", "min").map(f => (f, args, t, false))
      val agg   = b.aggregateOf(big, List(big.cols(1)), calls, 1000)
      (graph(b.build(b.projection(agg, agg.cols))), agg)
    val (g, agg) = extremes(withN = true)
    runs(g, agg.op).map(_._2) shouldBe List(OpMode.Whole)
    // Control: the one-argument overloads split.
    val (plain, plainAgg) = extremes(withN = false)
    runs(plain, plainAgg.op).map(_._2) shouldBe List(OpMode.Partial, OpMode.Final)

  it should "aggregate whole where its input is cut on its group key" in:
    val b   = new FactsBuilder
    val big = b.get("big", BigCols, BigRows)
    val sum =
      b.aggregate(big, List(big.cols(0)), List(("sum", Some(big.cols(2)), false)), BigRows / 4)
    val g     = graph(b.build(b.projection(sum, sum.cols)))
    val stage = holding(g, sum.op)
    stage.reads.map(_.cut.map(_.column)) shouldBe List(Some("k"))
    g.exchanges.map(_.kind) shouldBe List(ExchangeKind.Gather)

  it should "concatenate a UNION ALL of three inputs spread over as many tasks" in:
    val b      = new FactsBuilder
    val inputs = threeKeys(b)
    val union  = b.setOperation("union", all = true, inputs.map(_._2), 3 * BigRows)
    val g      = graph(b.build(summed(b, union, union.cols(0))))
    val stage  = holding(g, union.op)
    stage.tasks shouldBe 8
    stage.reads.map(_.op).toSet shouldBe inputs.map(_._1.op).toSet
    stage.inputs shouldBe Nil

  it should "hash every input of a UNION of three inputs on all its columns" in:
    val b      = new FactsBuilder
    val inputs = threeKeys(b)
    val union  = b.setOperation("union", all = false, inputs.map(_._2), BigRows)
    val g      = graph(b.build(summed(b, union, union.cols(0))))
    val stage  = holding(g, union.op)
    stage.inputs.map(_.slot) shouldBe List(0, 1, 2)
    stage.inputs.map(i => g.exchange(i.exchange).kind).distinct shouldBe List(ExchangeKind.Hash)
    stage.inputs.map(i => g.exchange(i.exchange).keys.map(_.col)) shouldBe
      inputs.map(_._2.cols)

  it should "refuse with fewer than two nodes" in:
    val b   = new FactsBuilder
    val big = b.get("big", BigCols, BigRows)
    plan(b.build(b.projection(big, big.cols)), nodes = 1).outcome shouldBe Left("nodes_busy")

  it should "refuse a get it cannot measure" in:
    val b = new FactsBuilder
    val t = b.get("big", BigCols, BigRows, kind = "duckdb")
    plan(b.build(b.projection(t, t.cols))).outcome shouldBe Left("unknown_size")
    val c = new FactsBuilder
    val u = c.get("missing", BigCols, BigRows)
    plan(c.build(c.projection(u, u.cols))).outcome shouldBe Left("unknown_size")
    val d = new FactsBuilder
    val v = d.get("big", BigCols, BigRows, catalog = "other")
    plan(d.build(d.projection(v, v.cols))).outcome shouldBe Left("unknown_size")

  it should "run a rollup whole in one task over a split aggregate, as TPC-DS q05 does" in:
    val b     = new FactsBuilder
    val big   = b.get("big", BigCols, BigRows)
    val inner = b.aggregate(
      big,
      List(big.cols(1), big.cols(3)),
      List(("sum", Some(big.cols(2)), false)),
      BigRows / 1000
    )
    val rolled = b.aggregate(
      inner,
      List(inner.cols(0), inner.cols(1)),
      List(("sum", Some(inner.cols(2)), false)),
      BigRows / 1000,
      sets = Some(List(List(0, 1), List(0), Nil)),
      grouping = true
    )
    val g = graph(b.build(b.projection(rolled, rolled.cols)))
    holding(g, rolled.op).tasks shouldBe 1
    g.stages.flatMap(_.ops.filter(_.op == rolled.op).map(_.mode)) shouldBe List(OpMode.Whole)
    holding(g, big.op).tasks should be > 1

  it should "never run a rollup whole in every task of an input hashed on its groups" in:
    // The inner aggregate is hashed on its groups, which are exactly the rollup's: each task holds
    // every row of its finest groups, but a coarser set needs every task's rows. Run whole there,
    // each task would answer the grand total of its own rows; the sum above keeps the rollup's own
    // rows off the gather, so whole in every hashed task would be the cheapest placement.
    val b     = new FactsBuilder
    val big   = b.get("big", BigCols, BigRows)
    val inner = b.aggregate(
      big,
      List(big.cols(1), big.cols(3)),
      List(("sum", Some(big.cols(2)), false)),
      BigRows / 4
    )
    val rolled = b.aggregate(
      inner,
      List(inner.cols(0), inner.cols(1)),
      List(("sum", Some(inner.cols(2)), false)),
      BigRows / 4,
      sets = Some(List(List(0, 1), List(0), Nil)),
      grouping = true
    )
    val g = graph(b.build(summed(b, rolled, rolled.cols(2))))
    // The rollup's input is spread on a hash of exactly its groups.
    val hashedInner = runs(g, inner.op).filter(_._2 != OpMode.Partial)
    hashedInner.map(_._3).forall(_ > 1) shouldBe true
    val innerKeys = read(g, g.stage(hashedInner.head._1)).collect {
      case e if e.kind == ExchangeKind.Hash => e.keys.map(_.col)
    }
    innerKeys.exists(k =>
      k == List(big.cols(1), big.cols(3)) || k == List(inner.cols(0), inner.cols(1))
    ) shouldBe true
    // One task holds the rolled op, fed by a gather: of its partial results, or of its input.
    val placed = runs(g, rolled.op).filter(_._2 != OpMode.Partial)
    placed.map(r => (r._2, r._3)) should (equal(List((OpMode.Final, 1))) or equal(
      List((OpMode.Whole, 1))
    ))
    read(g, g.stage(placed.head._1)).map(_.kind).distinct shouldBe List(ExchangeKind.Gather)
    runs(g, rolled.op).map(_._2) should (equal(List(OpMode.Partial, OpMode.Final)) or equal(
      List(OpMode.Whole)
    ))

  it should "split a rollup over a large input at its finest grouping, the sets made in one final task" in:
    val b      = new FactsBuilder
    val big    = b.get("big", BigCols, BigRows)
    val rolled = b.aggregate(
      big,
      List(big.cols(1)),
      List(("sum", Some(big.cols(2)), false)),
      BigRows / 1000,
      sets = Some(List(List(0), Nil)),
      grouping = true
    )
    val g = graph(b.build(b.projection(rolled, rolled.cols)))
    g.stages.flatMap(_.ops.filter(_.op == rolled.op).map(_.mode)) shouldBe List(
      OpMode.Partial,
      OpMode.Final
    )
    g.exchanges.map(_.kind) shouldBe List(ExchangeKind.Gather)

  it should "carry the bytes it priced each exchange at: a split rollup's gather at its expected rows" in:
    // q67's shape: DuckDB's estimate of the groups is the whole input (unknown), so each task's
    // partial is priced at its expected rows ([[CostModel.partialRows]]); the run holds the gather
    // to that figure.
    val b      = new FactsBuilder
    val big    = b.get("big", BigCols, BigRows)
    val rolled = b.aggregate(
      big,
      List(big.cols(1)),
      List(("sum", Some(big.cols(2)), false)),
      BigRows,
      sets = Some(List(List(0), Nil)),
      grouping = true
    )
    val facts  = b.build(b.projection(rolled, rolled.cols))
    val p      = plan(facts).outcome.fold(r => fail(s"not planned: $r"), identity)
    val gather = p.graph.exchangesOf(ExchangeKind.Gather).map(_.id)
    gather should have size 1
    val tasks = p.graph.stage(p.graph.exchange(gather.head).from).tasks
    val width =
      math.max(1, facts.op(rolled.op).output.map(c => Widths.of(facts.column(c).typeName)).sum)
    p.plannedBytes.keySet shouldBe p.graph.exchanges.map(_.id).toSet
    p.plannedBytes(gather.head) shouldBe
      CostModel.partialRows(BigRows.toDouble, BigRows.toDouble, tasks) * width

  it should "never split a rollup whose calls do not decompose" in:
    val b      = new FactsBuilder
    val big    = b.get("big", BigCols, BigRows)
    val median = b.aggregate(
      big,
      List(big.cols(1)),
      List(("median", Some(big.cols(2)), false)),
      BigRows / 1000,
      sets = Some(List(List(0), Nil))
    )
    plan(b.build(b.projection(median, median.cols))).outcome match
      case Left(reason) => reason shouldBe "one_node_cheaper"
      case Right(p)     =>
        p.graph.stages.flatMap(_.ops.filter(_.op == median.op).map(_.mode)) shouldBe List(
          OpMode.Whole
        )

  it should "refuse gets of several catalogs" in:
    val b      = new FactsBuilder
    val big    = b.get("big", BigCols, BigRows)
    val other  = b.get("big2", Big2Cols, BigRows, catalog = "elsewhere")
    val joined = b.join("inner", big, other, List(big.cols(0) -> other.cols(0)), BigRows)
    plan(b.build(b.projection(joined, List(big.cols(2))))).outcome shouldBe Left("multi_catalog")

  it should "refuse a delim join" in:
    val b      = new FactsBuilder
    val big    = b.get("big", BigCols, BigRows)
    val delim  = b.delimGet(List("BIGINT"), 10)
    val joined = b.join("inner", big, delim, List(big.cols(1) -> delim.cols(0)), BigRows)
    plan(b.build(b.projection(joined, List(big.cols(2))))).outcome shouldBe Left("delim_join")

  it should "refuse a plan needing more stages than allowed" in:
    val facts = TpchFacts.load("q10", 10000L)
    plan(
      facts,
      catalog = FakeCatalog.TpchSf100,
      settings = EngineSettings.Default.copy(maxStages = 3)
    ).outcome shouldBe Left("too_many_stages")

  it should "refuse a plan one node runs faster" in:
    val b      = new FactsBuilder
    val small  = b.get("small", SmallCols, SmallRows)
    val small2 = b.get("small", SmallCols, SmallRows)
    val joined = b.join("inner", small, small2, List(small.cols(0) -> small2.cols(0)), SmallRows)
    val p      = plan(b.build(b.projection(joined, List(small.cols(1)))))
    p.outcome shouldBe Left("one_node_cheaper")
    p.oneNodeSec.isDefined shouldBe true

  it should "pass on the facts' refusal and refuse facts it cannot read" in:
    val refused = EnginePlanner.plan(
      Right(FactsAnswer.Refused("volatile_function")),
      Catalog,
      "memory",
      1L,
      8,
      EngineSettings.Default,
      Cost
    )
    refused shouldBe EnginePlanning(None, Left("volatile_function"))
    EnginePlanner
      .plan(Left("bad json"), Catalog, "memory", 1L, 8, EngineSettings.Default, Cost)
      .outcome shouldBe Left("facts_unreadable")

  it should "refuse facts holding a join past PlanFacts.MaxJoinConditions conditions" in:
    def joined(conditions: Int): PlanFacts =
      val cols  = (0 until conditions).map(i => s"c$i" -> "INTEGER").toList
      val b     = new FactsBuilder
      val left  = b.get("big", cols, BigRows)
      val right = b.get("big2", cols, BigRows)
      val join  = b.join("inner", left, right, left.cols.zip(right.cols), BigRows)
      b.build(b.projection(join, List(left.cols(0))))
    PlanFacts.MaxJoinConditions shouldBe 256
    plan(joined(257)) shouldBe EnginePlanning(None, Left("facts_too_large"))
    plan(joined(256)).outcome should not be Left("facts_too_large")

  it should "refuse facts text past PlanFacts.MaxTextBytes UTF-8 bytes before parsing it" in:
    val text                      = TpchFacts.document("q06", 1).noSpaces
    val bytes                     = text.getBytes(StandardCharsets.UTF_8).length
    def padded(size: Int): String = text + " " * (size - bytes)
    PlanFacts.MaxTextBytes shouldBe 16 * 1024 * 1024
    PlanFacts.read(padded(PlanFacts.MaxTextBytes)) match
      case Right(FactsAnswer.Described(_)) => succeed
      case other                           => fail(s"facts at the bound: $other")
    val past = PlanFacts.read(padded(PlanFacts.MaxTextBytes + 1))
    past shouldBe Right(FactsAnswer.Refused("facts_too_large"))
    EnginePlanner.plan(past, Catalog, "memory", 1L, 8, EngineSettings.Default, Cost) shouldBe
      EnginePlanning(None, Left("facts_too_large"))
    // Never parsed: text past the bound that no parser reads is refused the same way.
    PlanFacts.read("x" * (PlanFacts.MaxTextBytes + 1)) shouldBe
      Right(FactsAnswer.Refused("facts_too_large"))
    // Bytes, not characters: each "é" takes 2 bytes, so this text is at the bound in about half
    // as many characters.
    val wide = "{\"v\":2,\"refusal\":\"" + "é" * ((PlanFacts.MaxTextBytes - 20) / 2) + "\"}"
    wide.getBytes(StandardCharsets.UTF_8).length shouldBe PlanFacts.MaxTextBytes
    PlanFacts.read(wide) should not be Right(FactsAnswer.Refused("facts_too_large"))
    PlanFacts.read(wide + " ") shouldBe Right(FactsAnswer.Refused("facts_too_large"))

  it should "count a character's bytes as UTF-8 encodes it, a surrogate pair as 4" in:
    for c <- List("a", "é", "\u20ac", "\uD800\uDF48") do
      val bytes = c.getBytes(StandardCharsets.UTF_8).length * 1000
      PlanFacts.utf8Exceeds(c * 1000, bytes) shouldBe false
      PlanFacts.utf8Exceeds(c * 1000, bytes - 1) shouldBe true

  // ---- groups DuckDB has no count of ----

  it should "read an aggregate's groups as unknown from half its input rows, rounded down" in:
    CostModel.AssumedGroups shouldBe 100000
    CostModel.groupsUnknown(15000, 30001) shouldBe true
    CostModel.groupsUnknown(14999, 30001) shouldBe false
    CostModel.groupsUnknown(8000, 8000) shouldBe true
    CostModel.groupsUnknown(5, 30001) shouldBe false

  it should "price unknown groups at their expected rows: the assumed bound, and 1% of what the input allows past it" in:
    CostModel.UnknownGroupsWeight shouldBe 0.01
    // Unknown (1,000,000 of 2,000,000) over four tasks: 400,000 assumed, at most 2,000,000, so
    // 400,000 + 0.01 * 1,600,000.
    CostModel.partialRows(1000000, 2000000, 4) shouldBe (416000.0 +- 1e-6)
    // Known: as estimated, at most the input.
    CostModel.partialRows(999999, 2000000, 4) shouldBe 2000000
    CostModel.partialRows(50, 2000000, 4) shouldBe 200
    // Fewer rows per task than the assumed groups: each task sends its own rows, the most too.
    CostModel.partialRows(40000, 80000, 4) shouldBe 80000

  it should "gather the final of an aggregate whose groups DuckDB does not know" in:
    // Unknown, the 8 partials are priced at their expected rows (100,000 each and 1% of the rest of
    // the input), which one task finishes; known at just under half the input, they are priced at
    // all of it, hashed over 8 tasks.
    def modes(estimate: Long): List[(OpMode, Int)] =
      val b   = new FactsBuilder
      val big = b.get("big", BigCols, BigRows)
      val sum =
        b.aggregate(big, List(big.cols(1)), List(("sum", Some(big.cols(2)), false)), estimate)
      plan(b.build(b.projection(sum, sum.cols))).outcome.fold(
        r => fail(s"not planned: $r"),
        p => runs(p.graph, sum.op).map((_, mode, tasks) => (mode, tasks))
      )
    modes(BigRows / 2) shouldBe List((OpMode.Partial, 8), (OpMode.Final, 1))
    modes(BigRows) shouldBe List((OpMode.Partial, 8), (OpMode.Final, 1))
    modes(BigRows / 2 - 1) shouldBe List((OpMode.Partial, 8), (OpMode.Final, 8))

  it should "hash into a full join on their groups the partials of two aggregates whose groups DuckDB does not know" in:
    // Each side's partials are expected at 2,792,000 rows of 16 bytes (800,000 assumed over 8
    // tasks, plus 1% of the 199,200,000 more the input allows): 89 MB together, past the 47 MB at
    // which one stage more (0.25 s) costs less than gathering 7/8 of the bytes into one task (4 s
    // per GiB to send, 2.5 s per GiB to read). Priced at the bound alone (25.6 MB) they gathered.
    val b      = new FactsBuilder
    val left   = b.get("big", BigCols, BigRows)
    val right  = b.get("big", BigCols, BigRows)
    val l      = b.aggregate(left, List(left.cols(1), left.cols(3)), Nil, BigRows)
    val r      = b.aggregate(right, List(right.cols(1), right.cols(3)), Nil, BigRows)
    val joined =
      b.join("full", l, r, List(l.cols(0) -> r.cols(0), l.cols(1) -> r.cols(1)), BigRows)
    val g = graph(b.build(summed(b, joined, l.cols(0))))
    holding(g, joined.op).tasks should be > 1
    runs(g, l.op).map(_._2) shouldBe List(OpMode.Partial, OpMode.Final)
    runs(g, r.op).map(_._2) shouldBe List(OpMode.Partial, OpMode.Final)

  it should "report the bytes its gets read after pruning beside the one-node time" in:
    val b   = new FactsBuilder
    val big = b.get("big", BigCols, BigRows)
    val p   = plan(b.build(summed(b, big, big.cols(1))))
    p.bytesRead.isDefined shouldBe true
    p.oneNodeSec shouldBe p.bytesRead.map(_ / ShapeStats.Gib * Cost.secPerGib)

  // ---- where an outer join leaves its rows ----

  /** big `joinType` JOIN big3, both hashed on the key, then grouped on `onLeft` (big's key) or
    * big3's: the graph, the join and the aggregate.
    */
  def outerGroup(joinType: String, onLeft: Boolean): (StageGraph, Node, Node) =
    val b      = new FactsBuilder
    val big    = b.get("big", BigCols, BigRows)
    val big3   = b.get("big3", Big3Cols, BigRows)
    val joined = b.join(joinType, big, big3, List(big.cols(1) -> big3.cols(1)), BigRows)
    val key    = if onLeft then big.cols(1) else big3.cols(1)
    val sum = b.aggregate(joined, List(key), List(("sum", Some(big.cols(2)), false)), BigRows / 10)
    (graph(b.build(b.projection(sum, sum.cols))), joined, sum)

  /** Whether the aggregate runs whole in the join's stage (the join's rows kept where they are). */
  def groupedInPlace(g: StageGraph, joined: Node, sum: Node): Boolean =
    holding(g, joined.op).ops.contains(StageOp(sum.op, OpMode.Whole))

  it should "group a left join's rows in place on its left key, never on its right key" in:
    val (left, leftJoin, leftSum) = outerGroup("left", onLeft = true)
    groupedInPlace(left, leftJoin, leftSum) shouldBe true
    // big3's key is NULL in each unmatched row of big, in every task.
    val (right, rightJoin, rightSum) = outerGroup("left", onLeft = false)
    groupedInPlace(right, rightJoin, rightSum) shouldBe false

  it should "group a single join's rows in place on its left key, never on its right key" in:
    val (left, leftJoin, leftSum) = outerGroup("single", onLeft = true)
    groupedInPlace(left, leftJoin, leftSum) shouldBe true
    val (right, rightJoin, rightSum) = outerGroup("single", onLeft = false)
    groupedInPlace(right, rightJoin, rightSum) shouldBe false

  it should "group a right join's rows in place on its right key, never on its left key" in:
    val (right, rightJoin, rightSum) = outerGroup("right", onLeft = false)
    groupedInPlace(right, rightJoin, rightSum) shouldBe true
    val (left, leftJoin, leftSum) = outerGroup("right", onLeft = true)
    groupedInPlace(left, leftJoin, leftSum) shouldBe false

  it should "group a full join's rows in place on neither key" in:
    List(true, false).foreach { onLeft =>
      val (g, joined, sum) = outerGroup("full", onLeft)
      withClue(s"on the left: $onLeft")(groupedInPlace(g, joined, sum) shouldBe false)
    }

  /** big FULL JOIN big3 on big.g = big3.k, then a projection of big.v and either the first non-NULL
    * of the two keys (facts v6 `merge`) or big.g alone, then a window partitioned on that last
    * column: the graph, the join and the window.
    */
  def mergedWindow(merging: Boolean): (StageGraph, Node, Node) =
    val b      = new FactsBuilder
    val big    = b.get("big", BigCols, BigRows)
    val big3   = b.get("big3", Big3Cols, BigRows)
    val joined = b.join("full", big, big3, List(big.cols(1) -> big3.cols(1)), BigRows)
    val keyed  =
      if merging then b.merged(joined, big.cols(1), big3.cols(1), List(big.cols(2)))
      else b.projection(joined, List(big.cols(2), big.cols(1)))
    val win = b.window(keyed, List(List(keyed.cols(1))))
    (graph(b.build(summed(b, win, keyed.cols(0)))), joined, win)

  it should "partition a window on a full join's merged keys where the join ran, never on one side's key" in:
    val (merged, mergedJoin, mergedWin) = mergedWindow(merging = true)
    holding(merged, mergedJoin.op).tasks should be > 1
    holding(merged, mergedWin.op) shouldBe holding(merged, mergedJoin.op)
    val (side, sideJoin, sideWin) = mergedWindow(merging = false)
    holding(side, sideWin.op) should not be holding(side, sideJoin.op)

  /** big `joinType` JOIN big3 on big.g and big.x each compared with `op` to big3.k, big on the left
    * (on the right when `bigLeft` is false), then big.v summed grouped on big's columns at
    * `groups`: the graph, the join and the aggregate. Only big's columns (and a mark) leave the
    * join.
    */
  def sharedOtherKey(
      joinType: String,
      op: String,
      bigLeft: Boolean,
      groups: List[Int]
  ): (StageGraph, Node, Node) =
    val (facts, _, _, joined, sum) = sharedOtherKeyFacts(joinType, op, bigLeft, groups)
    (graph(facts), joined, sum)

  /** [[sharedOtherKey]]'s facts, big, big3, the join and the aggregate. */
  def sharedOtherKeyFacts(
      joinType: String,
      op: String,
      bigLeft: Boolean,
      groups: List[Int]
  ): (PlanFacts, Node, Node, Node, Node) =
    val b      = new FactsBuilder
    val big    = b.get("big", BigCols, BigRows)
    val big3   = b.get("big3", Big3Cols, BigRows)
    val on     = List(big.cols(1) -> big3.cols(1), big.cols(3) -> big3.cols(1))
    val joined =
      if bigLeft then b.join(joinType, big, big3, on, BigRows, op)
      else b.join(joinType, big3, big, on.map(_.swap), BigRows, op)
    val sum = b.aggregate(
      joined,
      groups.map(big.cols),
      List(("sum", Some(big.cols(2)), false)),
      BigRows / 10
    )
    (b.build(b.projection(sum, sum.cols)), big, big3, joined, sum)

  it should "never group an anti, mark or right anti join on a key widened by the other side" in:
    List(("anti", "=", true), ("mark", "not_distinct", true), ("right_anti", "=", false)).foreach {
      (joinType, op, bigLeft) =>
        withClue(joinType) {
          // Hashed on x = k alone, the pair the aggregate groups on (interesting partitionings),
          // the join leaves each x in one task, and the sum runs where the join ran.
          val (facts, big, big3, joined, sum) =
            sharedOtherKeyFacts(joinType, op, bigLeft, List(3))
          val g = graph(facts)
          keyed(g, holding(g, joined.op)).toSet shouldBe Set(
            ExchangeKind.Hash -> List(big.cols(3)),
            ExchangeKind.Hash -> List(big3.cols(1))
          )
          groupedInPlace(g, joined, sum) shouldBe true
          // A row of big the join keeps unmatched need not hold g = x: hashed on (g, x), x alone
          // does not keep its group in one task, so no alternative runs the sum whole over it,
          // though the search kept the join hashed on both pairs.
          val search                               = searched(facts).search
          def onBoth(inputs: List[PNode]): Boolean =
            inputs.count {
              case m: PNode.Move => m.kind == ExchangeKind.Hash && m.keys.size == 2
              case _             => false
            } == 2
          search.alternativesOf(joined.op).map(_.plan).exists {
            case PNode.Op(j, OpMode.Whole, inputs) => j == joined.op && onBoth(inputs)
            case _                                 => false
          } shouldBe true
          val overBoth = search.alternativesOf(sum.op).map(_.plan).collect {
            case PNode.Op(_, OpMode.Whole, List(PNode.Op(j, _, inputs)))
                if j == joined.op && inputs.exists {
                  case m: PNode.Move => m.keys.size == 2
                  case _             => false
                } =>
              inputs
          }
          overBoth shouldBe Nil
          // Control: grouped on both of big's keys, the rows stay where the join left them.
          val (both, bothJoin, bothSum) = sharedOtherKey(joinType, op, bigLeft, List(1, 3))
          groupedInPlace(both, bothJoin, bothSum) shouldBe true
        }
    }

  // ---- which side may sit whole in every task ----

  /** `small` `joinType` JOIN big (or big JOIN small, `smallLeft` false) on small.id = big.g, summed
    * over small's key: the graph, the join and small.
    */
  def smallSide(joinType: String, smallLeft: Boolean, op: String = "="): (StageGraph, Node, Node) =
    val b               = new FactsBuilder
    val (small, joined) =
      if smallLeft then
        val small = b.get("small", SmallCols, SmallRows)
        val big   = b.get("big", BigCols, BigRows)
        small -> b.join(joinType, small, big, List(small.cols(0) -> big.cols(1)), SmallRows, op)
      else
        val big   = b.get("big", BigCols, BigRows)
        val some  = if op == "=" then big else b.filter(big, 1000000L)
        val small = b.get("small", SmallCols, SmallRows)
        small -> b.join(joinType, some, small, List(big.cols(1) -> small.cols(0)), SmallRows, op)
    (graph(b.build(summed(b, joined, small.cols(0)))), joined, small)

  it should "never put in every task the side a semi, anti, mark, single or full join returns" in:
    List("semi", "anti", "mark", "single", "full").foreach { joinType =>
      // A mark join on `=` is null-aware (no pairs): qod-node writes one on IS NOT DISTINCT FROM.
      val op                 = if joinType == "mark" then "not_distinct" else "="
      val (g, joined, small) = smallSide(joinType, smallLeft = true, op)
      val stage              = holding(g, joined.op)
      withClue(joinType) {
        stage.tasks should be > 1
        wholeInEveryTask(g, stage, small.op) shouldBe false
      }
    }

  it should "never put in every task the side a right semi or right anti join returns" in:
    List("right_semi", "right_anti").foreach { joinType =>
      val (g, joined, small) = smallSide(joinType, smallLeft = false)
      val stage              = holding(g, joined.op)
      withClue(joinType) {
        stage.tasks should be > 1
        wholeInEveryTask(g, stage, small.op) shouldBe false
      }
    }

  it should "never broadcast the small side of a full join with no equality" in:
    val (g, joined, small) = smallSide("full", smallLeft = false, op = "<")
    val stage              = holding(g, joined.op)
    stage.tasks shouldBe 1
    wholeInEveryTask(g, stage, small.op) shouldBe false

  // ---- what every task computes on its own ----

  /** big JOIN `over`(small), `over` run on the rows of small every task holds: the graph, the join
    * and `over`'s operator.
    */
  def onceOverSmall(over: (FactsBuilder, Node) => Node): (StageGraph, Node, Node) =
    val b      = new FactsBuilder
    val big    = b.get("big", BigCols, BigRows)
    val small  = b.get("small", SmallCols, SmallRows)
    val run    = over(b, small)
    val joined = b.join("inner", big, run, List(big.cols(1) -> small.cols(0)), BigRows)
    (graph(b.build(summed(b, joined, big.cols(2)))), joined, run)

  it should "run once a top-n over rows every task holds" in:
    val (g, joined, top) = onceOverSmall((b, small) => b.topN(small, List(small.cols(0)), 10))
    holding(g, top.op).tasks shouldBe 1
    holding(g, joined.op).tasks shouldBe 8

  it should "run once a window over rows every task holds" in:
    val (g, joined, win) = onceOverSmall((b, small) => b.window(small, List(Nil)))
    holding(g, win.op).tasks shouldBe 1
    holding(g, joined.op).tasks shouldBe 8

  it should "run once a DISTINCT ON over rows every task holds" in:
    val (g, joined, first) =
      onceOverSmall((b, small) => b.distinct(small, "distinct_on", List(small.cols(0)), SmallRows))
    holding(g, first.op).tasks shouldBe 1
    holding(g, joined.op).tasks shouldBe 8

  /** big JOIN (nums grouped on its key, `call` over column `col`): the graph, the join and the
    * aggregate.
    */
  def aggregatedNums(call: String, col: Int): (StageGraph, Node, Node) =
    val b    = new FactsBuilder
    val big  = b.get("big", BigCols, BigRows)
    val nums = b.get("nums", NumCols, SmallRows)
    val agg = b.aggregate(nums, List(nums.cols(0)), List((call, Some(nums.cols(col)), false)), 1000)
    val joined = b.join("inner", big, agg, List(big.cols(1) -> agg.cols(0)), BigRows)
    (graph(b.build(summed(b, joined, big.cols(2)))), joined, agg)

  it should "run once a sum of DOUBLE values over rows every task holds" in:
    val (g, joined, agg) = aggregatedNums("sum", 1)
    holding(g, agg.op).tasks shouldBe 1
    holding(g, joined.op).tasks shouldBe 8

  it should "run in every task a sum of DECIMAL values over rows every task holds" in:
    val (g, joined, agg) = aggregatedNums("sum", 2)
    holding(g, agg.op) shouldBe holding(g, joined.op)
    holding(g, joined.op).tasks shouldBe 8

  // ---- operators that need their rows in one task, or keyed ----

  /** A window over big filtered to 20,000,000 rows, its calls partitioned on `partitions` of big's
    * columns, summed: the graph, the window and big.
    */
  def windowed(partitions: List[Int] => List[List[Int]]): (StageGraph, Node, Node) =
    val b    = new FactsBuilder
    val big  = b.get("big", BigCols, BigRows)
    val some = b.filter(big, 20000000L)
    val win  = b.window(some, partitions(big.cols))
    (graph(b.build(summed(b, win, big.cols(2)))), win, big)

  it should "gather a window one of whose calls has no partition, where one partitioned call alone spreads" in:
    val (alone, aloneWin, _) = windowed(cols => List(List(cols(1))))
    holding(alone, aloneWin.op).tasks should be > 1
    val (whole, wholeWin, _) = windowed(cols => List(List(cols(1)), Nil))
    holding(whole, wholeWin.op).tasks shouldBe 1

  it should "gather a window whose calls partition on different keys, hash one that shares them" in:
    val (two, twoWin, _) = windowed(cols => List(List(cols(1)), List(cols(3))))
    holding(two, twoWin.op).tasks shouldBe 1
    val (one, oneWin, big) = windowed(cols => List(List(cols(1)), List(cols(1))))
    val stage              = holding(one, oneWin.op)
    stage.tasks should be > 1
    keyed(one, stage) shouldBe List(ExchangeKind.Hash -> List(big.cols(1)))

  /** big JOIN big on two pairs (g = g, x = x), both hashed on both: neither side is cut on a joined
    * column, so neither can be moved into the other's ranges.
    */
  def joinedOnTwo(b: FactsBuilder): (Node, Node) =
    val big   = b.get("big", BigCols, BigRows)
    val other = b.get("big", BigCols, BigRows)
    big -> b.join(
      "inner",
      big,
      other,
      List(big.cols(1) -> other.cols(1), big.cols(3) -> other.cols(3)),
      BigRows
    )

  it should "hash a join on the one pair an aggregate above groups on, and group in place" in:
    // Hashing both sides on g alone costs what hashing on (g, x) costs, and the median then needs
    // no exchange of the join's 12.8 GB (interesting partitionings).
    val b             = new FactsBuilder
    val (big, joined) = joinedOnTwo(b)
    val median        =
      b.aggregate(joined, List(big.cols(1)), List(("median", Some(big.cols(2)), false)), 1000)
    val g = graph(b.build(b.projection(median, median.cols)))
    keyed(g, holding(g, joined.op)).map(_._2.size) shouldBe List(1, 1)
    holding(g, median.op) shouldBe holding(g, joined.op)

  it should "hash a join on the one pair a window above partitions on, and partition in place" in:
    val b             = new FactsBuilder
    val (big, joined) = joinedOnTwo(b)
    val win           = b.window(joined, List(List(big.cols(1))))
    val g             = graph(b.build(summed(b, win, big.cols(2))))
    keyed(g, holding(g, joined.op)).map(_._2.size) shouldBe List(1, 1)
    holding(g, win.op) shouldBe holding(g, joined.op)

  it should "hash an aggregate's partials on the keys a window above partitions on" in:
    // 500,000 known groups over 8 tasks: 4,000,000 partial rows (128 MB), hashed on g alone into
    // the final, which the window then partitions in place: one stage fewer than hashing them on
    // (g, x) and the final's rows again on g.
    val b   = new FactsBuilder
    val big = b.get("big", BigCols, BigRows)
    val sum = b.aggregate(
      big,
      List(big.cols(1), big.cols(3)),
      List(("sum", Some(big.cols(2)), false)),
      BigRows / 400
    )
    val win   = b.window(sum, List(List(sum.cols(0))))
    val g     = graph(b.build(summed(b, win, sum.cols(2))))
    val stage = holding(g, win.op)
    stage.ops should contain(StageOp(sum.op, OpMode.Final))
    keyed(g, stage) shouldBe List(ExchangeKind.Hash -> List(sum.cols(0)))

  it should "hash an aggregate that does not split on the keys a window above partitions on" in:
    val b      = new FactsBuilder
    val big    = b.get("big", BigCols, BigRows)
    val median = b.aggregate(
      big,
      List(big.cols(1), big.cols(3)),
      List(("median", Some(big.cols(2)), false)),
      1000
    )
    val win   = b.window(median, List(List(median.cols(0))))
    val g     = graph(b.build(summed(b, win, median.cols(2))))
    val stage = holding(g, win.op)
    stage shouldBe holding(g, median.op)
    keyed(g, stage) shouldBe List(ExchangeKind.Hash -> List(big.cols(1)))

  it should "hash a window whose calls partition on different keys on the keys they share" in:
    val b     = new FactsBuilder
    val big   = b.get("big", BigCols, BigRows)
    val some  = b.filter(big, 20000000L)
    val win   = b.window(some, List(List(big.cols(1), big.cols(3)), List(big.cols(1))))
    val g     = graph(b.build(summed(b, win, big.cols(2))))
    val stage = holding(g, win.op)
    stage.tasks should be > 1
    keyed(g, stage) shouldBe List(ExchangeKind.Hash -> List(big.cols(1)))

  /** A sum over big grouped on (g, x), 500,000 known groups, then `over` it (or nothing), then an
    * inner join on g with small, which every task reads whole: the join makes g alone a subset of
    * the sum's groups that the join does not use. The sum, small and the join.
    */
  def joinedToSmall(b: FactsBuilder, over: (FactsBuilder, Node) => Node): (Node, Node, Node) =
    val big = b.get("big", BigCols, BigRows)
    val sum = b.aggregate(
      big,
      List(big.cols(1), big.cols(3)),
      List(("sum", Some(big.cols(2)), false)),
      BigRows / 400
    )
    val above = over(b, sum)
    val small = b.get("small", SmallCols, SmallRows)
    (sum, small, b.join("inner", above, small, List(above.cols(0) -> small.cols(0)), BigRows / 400))

  it should "hash an aggregate's partials on all its groups when a subset of them ties" in:
    // Partials hashed on g alone cost what partials hashed on (g, x) cost and buy nothing, the
    // join reading small whole: the plan with fewer subset exchanges wins the tie (skew is not
    // priced, so a coarser partitioning only where it costs less).
    val b                    = new FactsBuilder
    val (sum, small, joined) = joinedToSmall(b, (_, sum) => sum)
    val facts                = b.build(summed(b, joined, sum.cols(2)))
    val g                    = graph(facts)
    val stage                = holding(g, joined.op)
    stage.ops should contain(StageOp(sum.op, OpMode.Final))
    wholeInEveryTask(g, stage, small.op) shouldBe true
    keyed(g, stage).filter(_._1 == ExchangeKind.Hash) shouldBe List(
      ExchangeKind.Hash -> List(sum.cols(0), sum.cols(1))
    )
    // The tie: the finals over partials hashed on g alone and on (g, x) cost the same.
    val search = searched(facts).search
    hashedFinals(search, sum.op) should have size 2
    hashedFinals(search, sum.op).values.toSet should have size 1
    searched(facts).best.plan.subsetMoves shouldBe 0

  it should "hash partials on all their groups at equal cost when a projection drops one" in:
    // Dropping x leaves the full-key path's placement opaque and the subset path's hashed on g:
    // no comparison of placements can tell them apart, the count of subset exchanges does.
    val b                = new FactsBuilder
    val (sum, _, joined) =
      joinedToSmall(b, (b, sum) => b.projection(sum, List(sum.cols(0), sum.cols(2))))
    val g     = graph(b.build(summed(b, joined, joined.cols(1))))
    val stage = holding(g, joined.op)
    stage.ops should contain(StageOp(sum.op, OpMode.Final))
    keyed(g, stage).filter(_._1 == ExchangeKind.Hash) shouldBe List(
      ExchangeKind.Hash -> List(sum.cols(0), sum.cols(1))
    )

  it should "concatenate under a UNION ALL inputs whose partials hash on all their groups" in:
    // Each input as above: the union keeps each input where it is and has no keys, so neither the
    // union nor the join uses g alone.
    val b             = new FactsBuilder
    val (l, _, left)  = joinedToSmall(b, (_, sum) => sum)
    val (r, _, right) = joinedToSmall(b, (_, sum) => sum)
    val all           = b.setOperation("union", all = true, List(left, right), BigRows / 200)
    val g             = graph(b.build(summed(b, all, all.cols(2))))
    val stage         = holding(g, all.op)
    stage.tasks should be > 1
    stage.ops should contain allOf (StageOp(l.op, OpMode.Final), StageOp(r.op, OpMode.Final))
    keyed(g, stage).filter(_._1 == ExchangeKind.Hash) shouldBe List(
      ExchangeKind.Hash -> List(l.cols(0), l.cols(1)),
      ExchangeKind.Hash -> List(r.cols(0), r.cols(1))
    )

  it should "hash partials on a subset of their groups that costs less, though one" in:
    // The window partitions on g: partials hashed on g alone tie with those hashed on (g, x) at the
    // sum, and the window then runs in place over the former, one stage fewer. The subset
    // exchange counts only on equal cost.
    val b   = new FactsBuilder
    val big = b.get("big", BigCols, BigRows)
    val sum = b.aggregate(
      big,
      List(big.cols(1), big.cols(3)),
      List(("sum", Some(big.cols(2)), false)),
      BigRows / 400
    )
    val win   = b.window(sum, List(List(sum.cols(0))))
    val facts = b.build(summed(b, win, sum.cols(2)))
    val g     = graph(facts)
    val stage = holding(g, win.op)
    stage.ops should contain(StageOp(sum.op, OpMode.Final))
    keyed(g, stage) shouldBe List(ExchangeKind.Hash -> List(sum.cols(0)))
    val chosen = searched(facts)
    hashedFinals(chosen.search, sum.op).values.toSet should have size 1
    chosen.best.plan.subsetMoves shouldBe 1

  it should "read a CTE through the hash its reference offers on one column when that ties" in:
    // An aggregate on (g, x) over a CTE reference: the reference read hashed on g or on x (its own
    // offers, a column some operator partitions on) with the aggregate in place, or hashed on both
    // by the aggregate, cost the same (a CTE read costs the same whatever its keys). No subset is
    // involved, so the tie is broken as it always was: by placement, the one column first.
    val b          = new FactsBuilder
    val big        = b.get("big", BigCols, BigRows)
    val definition = b.projection(big, List(big.cols(0), big.cols(1), big.cols(3)))
    val ref        = b.cteRef(0, definition)
    val count      =
      b.aggregate(ref, List(ref.cols(1), ref.cols(2)), List(("count_star", None, false)), BigRows)
    val cte     = b.materializedCte(0, definition, count)
    val facts   = b.build(summed(b, cte, count.cols(2)))
    val g       = graph(facts)
    val defined = g.stages.filter(_.ops.exists(_.op == definition.op)).map(_.id)
    val fed     = g.exchanges.filter(e => defined.contains(e.from))
    fed.map(e => e.kind -> e.keys.map(_.col)) shouldBe
      List(ExchangeKind.Hash -> List(definition.cols(1)))
    searched(facts).best.plan.subsetMoves shouldBe 0

  it should "finish two aggregates, their windows, their full join and its merged-key window in one spread stage" in:
    // TPC-DS q51's shape. Each side's partials are expected at 2,792,000 rows (Task 2) and hashed
    // on g alone, the key its window and the merged window above partition on; the full join meets
    // them where they are and places its output on the merged g (Task 7).
    val b                    = new FactsBuilder
    def side(): (Node, Node) =
      val big = b.get("big", BigCols, BigRows)
      val sum = b.aggregate(
        big,
        List(big.cols(1), big.cols(3)),
        List(("sum", Some(big.cols(2)), false)),
        BigRows
      )
      sum -> b.window(sum, List(List(sum.cols(0))))
    val (l, lWin) = side()
    val (r, rWin) = side()
    val joined    =
      b.join("full", lWin, rWin, List(l.cols(0) -> r.cols(0), l.cols(1) -> r.cols(1)), BigRows)
    val keyed = b.merged(joined, l.cols(0), r.cols(0), List(l.cols(2), r.cols(2)))
    val top   = b.window(keyed, List(List(keyed.cols(2))))
    val g     = graph(b.build(summed(b, top, keyed.cols(0))))
    val stage = holding(g, top.op)
    stage.tasks should be > 1
    List(lWin, rWin, joined, keyed).foreach(n =>
      withClue(s"op ${n.op}: ")(holding(g, n.op) shouldBe stage)
    )
    stage.ops should contain allOf (StageOp(l.op, OpMode.Final), StageOp(r.op, OpMode.Final))

  /** A sum over big grouped on (g, x), 500,000 known groups, read by the operator `above` builds
    * over it: the facts (that operator projected) and the sum.
    */
  def underSum(above: (FactsBuilder, Node) => Node): (PlanFacts, Node) =
    val b   = new FactsBuilder
    val big = b.get("big", BigCols, BigRows)
    val sum = b.aggregate(
      big,
      List(big.cols(1), big.cols(3)),
      List(("sum", Some(big.cols(2)), false)),
      BigRows / 400
    )
    val top = above(b, sum)
    (b.build(b.projection(top, top.cols)), sum)

  it should "offer no subset for a rollup or a join that only broadcasts or gathers" in:
    // Neither partitions on g (D3): a rollup's partials always gather, and a null-aware join only
    // broadcasts or gathers. The same operators partitioning on g prompt the sum's subset (g).
    def grouped(sets: Option[List[List[Int]]])(b: FactsBuilder, sum: Node): Node =
      b.aggregate(
        sum,
        List(sum.cols(0)),
        List(("sum", Some(sum.cols(2)), false)),
        1000,
        sets = sets
      )
    def marked(nullAware: Boolean)(b: FactsBuilder, sum: Node): Node =
      val big3 = b.get("big3", Big3Cols, BigRows)
      b.join(
        "mark",
        sum,
        big3,
        List(sum.cols(0) -> big3.cols(1)),
        BigRows / 400,
        nullAware = nullAware
      )
    List[(String, (FactsBuilder, Node) => Node, Boolean)](
      ("an aggregate on g", grouped(None), true),
      ("a rollup on g", grouped(Some(List(List(0), Nil))), false),
      ("a mark join on g", marked(nullAware = false), true),
      ("a null-aware mark join on g", marked(nullAware = true), false)
    ).foreach { (what, above, offered) =>
      val (facts, sum) = underSum(above)
      withClue(s"$what: ")(hashedKeyCounts(facts, sum.op).contains(1) shouldBe offered)
    }

  it should "offer a window whose calls differ the keys they share, never their union" in:
    // The count groups on (g, x, v) (big is cut on k, which no group is); the window's calls
    // partition on (g, x) and (g, v), whose union is every group, or on (g) and (g, x), whose union
    // (g, x) is a strict subset. Either way the window hashes on g alone: the partials hashed on g
    // into the final, which the window partitions in place. The union is no key it partitions on.
    List(
      (cols: List[Int]) => List(List(cols(0), cols(1)), List(cols(0), cols(2))),
      (cols: List[Int]) => List(List(cols(0)), List(cols(0), cols(1)))
    ).zipWithIndex.foreach { (partitions, i) =>
      val b     = new FactsBuilder
      val big   = b.get("big", BigCols, BigRows)
      val keys  = List(big.cols(1), big.cols(3), big.cols(2))
      val count = b.aggregate(big, keys, List(("count_star", None, false)), BigRows / 400)
      val win   = b.window(count, partitions(count.cols))
      val facts = b.build(summed(b, win, count.cols(3)))
      val g     = graph(facts)
      val stage = holding(g, win.op)
      withClue(s"calls $i: ") {
        stage.ops should contain(StageOp(count.op, OpMode.Final))
        keyed(g, stage) shouldBe List(ExchangeKind.Hash -> List(count.cols(0)))
        if i == 1 then hashedKeyCounts(facts, count.op) should not contain 2
      }
    }

  it should "offer no subset of a join's pairs for an operator keyed on a cast pair's cast side" in:
    // big4.i = big.g, i cast to BIGINT, and big4.w = big.v. Rows hashed on the cast pair sit by
    // i's BIGINT cast, which keeps no group of the INTEGER i together (covers): an aggregate on i
    // prompts no subset of the pairs, one on g, the pair's uncast side, does.
    List(true, false).foreach { onCast =>
      val b     = new FactsBuilder
      val big4  = b.get("big4", Big4Cols, BigRows)
      val big   = b.get("big", BigCols, BigRows)
      val plain = Condition(
        "=",
        Some(FactKey.Col(big4.cols(1), None)),
        Some(FactKey.Col(big.cols(2), None)),
        Some("DECIMAL(15,2)"),
        Nil
      )
      val on     = List(castPair(big4.cols(0), big.cols(1), intLeft = true), plain)
      val joined = b.joinOn("inner", big4, big, on, BigRows)
      val key    = if onCast then big4.cols(0) else big.cols(1)
      val median =
        b.aggregate(joined, List(key), List(("median", Some(big.cols(2)), false)), 1000)
      val facts = b.build(b.projection(median, median.cols))
      withClue(s"keyed on the cast side: $onCast: ") {
        hashedKeyCounts(facts, joined.op) should contain(2)
        hashedKeyCounts(facts, joined.op).contains(1) shouldBe !onCast
      }
    }

  it should "hash a DISTINCT ON on its keys and a DISTINCT on all its columns" in:
    val b     = new FactsBuilder
    val big   = b.get("big", BigCols, BigRows)
    val first = b.distinct(big, "distinct_on", List(big.cols(1)), BigRows / 10)
    val g     = graph(b.build(summed(b, first, big.cols(2))))
    val stage = holding(g, first.op)
    stage.tasks should be > 1
    keyed(g, stage) shouldBe List(ExchangeKind.Hash -> List(big.cols(1)))
    val c      = new FactsBuilder
    val big1   = c.get("big", BigCols, BigRows)
    val pair   = c.projection(big1, List(big1.cols(1), big1.cols(3)))
    val unique = c.distinct(pair, "distinct", pair.cols, BigRows / 10)
    val h      = graph(c.build(summed(c, unique, pair.cols(0))))
    val pairs  = holding(h, unique.op)
    pairs.tasks should be > 1
    keyed(h, pairs) shouldBe List(ExchangeKind.Hash -> pair.cols)

  it should "order in the final stage, in one task" in:
    val b      = new FactsBuilder
    val big    = b.get("big", BigCols, BigRows)
    val some   = b.filter(big, 1000000L)
    val sorted = b.order(some, List(big.cols(1)))
    val g      = graph(b.build(b.projection(sorted, List(big.cols(1), big.cols(2)))))
    holding(g, sorted.op).id shouldBe g.finalStage
    // A limit over the order runs there too, never split over tasks that each ordered a part.
    val c       = new FactsBuilder
    val big1    = c.get("big", BigCols, BigRows)
    val some1   = c.filter(big1, 1000000L)
    val sorted1 = c.order(some1, List(big1.cols(1)))
    val first   = c.limit(sorted1, 10)
    val h       = graph(c.build(c.projection(first, List(big1.cols(1)))))
    holding(h, sorted1.op).id shouldBe h.finalStage
    runs(h, first.op) shouldBe List((h.finalStage, OpMode.Whole, 1))

  it should "split a limit and a top-n over a cut input around one gather" in:
    List[(FactsBuilder, Node) => Node](
      (b, big) => b.limit(big, 10),
      (b, big) => b.topN(big, List(big.cols(1)), 10, 5)
    ).foreach { over =>
      val b   = new FactsBuilder
      val big = b.get("big", BigCols, BigRows)
      val top = over(b, big)
      val g   = graph(b.build(b.projection(top, top.cols)))
      runs(g, top.op) shouldBe List((0, OpMode.Partial, 8), (1, OpMode.Final, 1))
      g.exchanges.map(e => (e.kind, e.from, e.readers)) shouldBe
        List((ExchangeKind.Gather, 0, List(1)))
    }

  it should "keep the rows a limit or a top-n would keep past the largest count" in:
    List[(FactsBuilder, Node) => Node](
      (b, big) => b.limit(big, Long.MaxValue, Some(10L)),
      (b, big) => b.topN(big, List(big.cols(1)), Long.MaxValue, 10L)
    ).foreach { over =>
      val b   = new FactsBuilder
      val big = b.get("big", BigCols, BigRows)
      val top = over(b, big)
      // Every row is kept: gathering them all is slower than one node.
      plan(b.build(b.projection(top, top.cols))).outcome shouldBe Left("one_node_cheaper")
    }

  it should "hash every input of an EXCEPT ALL or an INTERSECT ALL, never concatenate them" in:
    List("except", "intersect").foreach { setOp =>
      val b      = new FactsBuilder
      val inputs = twoKeys(b)
      val set    = b.setOperation(setOp, all = true, inputs, BigRows)
      val g      = graph(b.build(summed(b, set, set.cols(0))))
      withClue(setOp)(keyed(g, holding(g, set.op)) shouldBe inputs.map(ExchangeKind.Hash -> _.cols))
    }

  // ---- keys ----

  /** big4.i = big.g, the INTEGER side cast to BIGINT, `intLeft` putting big4 on the left. */
  def castPair(int: Int, bigint: Int, intLeft: Boolean): Condition =
    val cast  = Some(FactKey.Col(int, Some("BIGINT")))
    val plain = Some(FactKey.Col(bigint, None))
    if intLeft then Condition("=", cast, plain, Some("BIGINT"), Nil)
    else Condition("=", plain, cast, Some("BIGINT"), Nil)

  it should "hash both sides of a cast pair as the pair's type" in:
    List(true, false).foreach { intLeft =>
      val b      = new FactsBuilder
      val big4   = b.get("big4", Big4Cols, BigRows)
      val big    = b.get("big", BigCols, BigRows)
      val cond   = castPair(big4.cols(0), big.cols(1), intLeft)
      val joined =
        if intLeft then b.joinOn("inner", big4, big, List(cond), BigRows)
        else b.joinOn("inner", big, big4, List(cond), BigRows)
      val g     = graph(b.build(summed(b, joined, big.cols(2))))
      val keys  = read(g, holding(g, joined.op)).map(e => e.kind -> e.keys)
      val int   = ExchangeKind.Hash -> List(ExchangeKey(big4.cols(0), "BIGINT"))
      val other = ExchangeKind.Hash -> List(ExchangeKey(big.cols(1), "BIGINT"))
      withClue(s"INTEGER on the left: $intLeft") {
        keys shouldBe (if intLeft then List(int, other) else List(other, int))
      }
    }

  it should "hash the cast side of a pair as the pair's type to match a side hashed already" in:
    List(true, false).foreach { aggLeft =>
      val b   = new FactsBuilder
      val big = b.get("big", BigCols, BigRows)
      // As many groups as rows: too large to broadcast.
      val median =
        b.aggregate(big, List(big.cols(1)), List(("median", Some(big.cols(2)), false)), BigRows)
      val big4   = b.get("big4", Big4Cols, BigRows)
      val cond   = castPair(big4.cols(0), median.cols(0), intLeft = !aggLeft)
      val joined =
        if aggLeft then b.joinOn("inner", median, big4, List(cond), BigRows)
        else b.joinOn("inner", big4, median, List(cond), BigRows)
      val g     = graph(b.build(summed(b, joined, median.cols(1))))
      val stage = holding(g, joined.op)
      withClue(s"aggregate on the left: $aggLeft") {
        holding(g, median.op) shouldBe stage
        read(g, stage).map(e => e.kind -> e.keys) should contain(
          ExchangeKind.Hash -> List(ExchangeKey(big4.cols(0), "BIGINT"))
        )
      }
    }

  it should "never move by range on a cast pair" in:
    val b      = new FactsBuilder
    val big4   = b.get("big4", Big4Cols, BigRows)
    val big    = b.get("big", BigCols, BigRows)
    val joined =
      b.joinOn(
        "inner",
        big,
        big4,
        List(castPair(big4.cols(0), big.cols(0), intLeft = false)),
        BigRows
      )
    val g = graph(b.build(summed(b, joined, big.cols(2))))
    read(g, holding(g, joined.op)).map(_.kind) should not contain ExchangeKind.Range

  it should "never hash on a collated column" in:
    // Inputs of 640 MB (20M rows of 32 bytes): hashed were the key hashable, gathered as it is not.
    val Rows                                       = 20000000L
    def collated(g: StageGraph): List[ExchangeKey] =
      g.exchanges.filter(_.kind == ExchangeKind.Hash).flatMap(_.keys).filter { k =>
        k.typeName.toUpperCase(java.util.Locale.ROOT).contains("COLLATE")
      }
    // A full join: neither side may sit whole in every task.
    val b      = new FactsBuilder
    val words  = b.get("words", WordCols, BigRows)
    val some   = b.filter(words, Rows)
    val words2 = b.get("words2", WordCols, BigRows)
    val some2  = b.filter(words2, Rows)
    val joined = b.join("full", some, some2, List(words.cols(0) -> words2.cols(0)), Rows)
    val g      = graph(b.build(summed(b, joined, words.cols(1))))
    collated(g) shouldBe Nil
    holding(g, joined.op).tasks shouldBe 1
    // An aggregate grouped on it, whole (median) or split (sum), its groups summed again.
    List("median", "sum").foreach { call =>
      val c      = new FactsBuilder
      val words1 = c.get("words", WordCols, BigRows)
      val some1  = c.filter(words1, Rows)
      val agg    =
        c.aggregate(some1, List(words1.cols(0)), List((call, Some(words1.cols(1)), false)), Rows)
      withClue(call)(collated(graph(c.build(summed(c, agg, agg.cols(1))))) shouldBe Nil)
    }

  /** orders JOIN lineitem ON CAST(orders.d AS VARCHAR) = lineitem.s, both too large to broadcast:
    * the builder, orders, lineitem and the join, whose inputs are hashed on the VARCHAR key.
    */
  def castJoin(): (FactsBuilder, Node, Node, Node) =
    val b        = new FactsBuilder
    val orders   = b.get("orders", OrderCols, BigRows)
    val lineitem = b.get("lineitem", LineCols, BigRows)
    val on       = Condition(
      "=",
      Some(FactKey.Col(orders.cols(1), Some("VARCHAR"))),
      Some(FactKey.Col(lineitem.cols(0), None)),
      Some("VARCHAR"),
      Nil
    )
    (b, orders, lineitem, b.joinOn("inner", orders, lineitem, List(on), BigRows))

  /** The keys of each hash exchange a stage running `op` (whole or final) reads. */
  def hashedFor(g: StageGraph, op: Int): List[List[ExchangeKey]] =
    g.stages
      .filter(_.ops.exists(o => o.op == op && o.mode != OpMode.Partial))
      .flatMap(read(g, _))
      .filter(_.kind == ExchangeKind.Hash)
      .map(_.keys)

  // DuckDB groups -0.0 with 0.0 and NaN with -NaN, whose VARCHAR casts differ: rows hashed on
  // CAST(d AS VARCHAR) are not grouped on d.
  it should "never group on a DOUBLE in place where rows were hashed on its VARCHAR cast" in:
    val (b, orders, lineitem, joined) = castJoin()
    val d                             = orders.cols(1)
    val sum                           =
      b.aggregate(joined, List(d), List(("sum", Some(lineitem.cols(1)), false)), BigRows / 10)
    val g = graph(b.build(b.projection(sum, sum.cols)))
    keyed(g, holding(g, joined.op)).map(_._1) shouldBe List(ExchangeKind.Hash, ExchangeKind.Hash)
    read(g, holding(g, joined.op)).map(_.keys.map(_.typeName)) shouldBe
      List(List("VARCHAR"), List("VARCHAR"))
    runs(g, sum.op).map(_._2) shouldBe List(OpMode.Partial, OpMode.Final)
    runs(g, sum.op).head._1 shouldBe holding(g, joined.op).id
    hashedFor(g, sum.op) shouldBe List(List(ExchangeKey(sum.cols(0), "DOUBLE")))

  it should "never partition a window on a DOUBLE in place where rows were hashed on its VARCHAR cast" in:
    val (b, orders, lineitem, joined) = castJoin()
    val d                             = orders.cols(1)
    val some                          = b.filter(joined, 20000000L)
    val win                           = b.window(some, List(List(d)))
    val g                             = graph(b.build(summed(b, win, lineitem.cols(1))))
    holding(g, win.op) should not be holding(g, joined.op)
    hashedFor(g, win.op) shouldBe List(List(ExchangeKey(d, "DOUBLE")))

  it should "never keep a DISTINCT on a DOUBLE in place where rows were hashed on its VARCHAR cast" in:
    val (b, orders, _, joined) = castJoin()
    val only                   = b.projection(joined, List(orders.cols(1)))
    val unique                 = b.distinct(only, "distinct", only.cols, BigRows / 10)
    val g                      = graph(b.build(summed(b, unique, only.cols(0))))
    holding(g, unique.op) should not be holding(g, joined.op)
    hashedFor(g, unique.op) shouldBe List(List(ExchangeKey(only.cols(0), "DOUBLE")))

  it should "size a DECIMAL whose precision passes an Int as the widest, without throwing" in:
    Widths.of("DECIMAL(99999999999,2)") shouldBe 16
    Widths.of("DECIMAL(9, 2)") shouldBe 4
    val b    = new FactsBuilder
    val wide = b.get("big", BigCols.updated(2, "v" -> "DECIMAL(99999999999,2)"), BigRows)
    plan(b.build(summed(b, wide, wide.cols(2)))).outcome.isRight shouldBe true

  // ---- CTEs ----

  it should "read a CTE hashed on a non-first column from one stage, keyed on its own column" in:
    val b          = new FactsBuilder
    val big        = b.get("big", BigCols, BigRows)
    val definition = b.projection(big, List(big.cols(0), big.cols(1)))
    val ref1       = b.cteRef(0, definition)
    val ref2       = b.cteRef(0, definition)
    val joined     = b.join("inner", ref1, ref2, List(ref1.cols(1) -> ref2.cols(1)), BigRows)
    val cte        = b.materializedCte(0, definition, joined)
    val g          = graph(b.build(summed(b, cte, ref1.cols(0))))
    val defined    = g.stages.filter(_.ops.exists(_.op == definition.op))
    defined.map(_.root) shouldBe List(definition.op)
    defined.head.tasks shouldBe 8
    val fed = g.exchanges.filter(_.from == defined.head.id)
    fed.map(e => e.kind -> e.keys.map(_.col)) shouldBe
      List(ExchangeKind.Hash -> List(definition.cols(1)))
    val stage = holding(g, joined.op)
    stage.inputs.map(i => (i.exchange, i.op, i.slot)) shouldBe
      List((fed.head.id, ref1.op, 0), (fed.head.id, ref2.op, 0))

  it should "plan a CTE reference whose join key is not one of its columns without throwing" in:
    val b          = new FactsBuilder
    val big        = b.get("big", BigCols, BigRows)
    val definition = b.projection(big, List(big.cols(0), big.cols(1)))
    val ref        = b.cteRef(0, definition)
    val big3       = b.get("big3", Big3Cols, BigRows)
    // The key names the definition's column, not the reference's: a join condition reading a
    // column outside its child's output is no facts at all.
    val joined = b.join("inner", ref, big3, List(definition.cols(1) -> big3.cols(1)), BigRows)
    val cte    = b.materializedCte(0, definition, joined)
    plan(b.unchecked(summed(b, cte, big3.cols(0)))).outcome shouldBe Left("facts_unreadable")
    // The same key as an aggregate's group key, which the facts' checks do not judge: no hash of
    // the reference on it.
    val c           = new FactsBuilder
    val big1        = c.get("big", BigCols, BigRows)
    val definition1 = c.projection(big1, List(big1.cols(0), big1.cols(1)))
    val ref1        = c.cteRef(0, definition1)
    val median      = c.aggregate(
      ref1,
      List(definition1.cols(1)),
      List(("median", Some(ref1.cols(0)), false)),
      BigRows
    )
    val cte1    = c.materializedCte(0, definition1, median)
    val planned = plan(c.build(summed(c, cte1, median.cols(1))))
    planned.outcome match
      case Right(p) =>
        StageGraph.check(p.graph) shouldBe None
        val defined = p.graph.stages.filter(_.ops.exists(_.op == definition1.op)).map(_.id)
        p.graph.exchanges.filter(e => defined.contains(e.from)).map(_.kind) should not contain
          ExchangeKind.Hash
      case Left(reason) => reason shouldBe "one_node_cheaper"

  it should "refuse facts whose lineage loops, however they were built" in:
    val b          = new FactsBuilder
    val big        = b.get("big", BigCols, BigRows)
    val definition = b.projection(big, List(big.cols(0), big.cols(1)))
    val ref        = b.cteRef(0, definition)
    val median     =
      b.aggregate(ref, List(ref.cols(1)), List(("median", Some(ref.cols(0)), false)), BigRows)
    val cte   = b.materializedCte(0, definition, median)
    val facts = b.build(b.projection(cte, cte.cols))
    plan(facts).outcome should not be Left("facts_unreadable")
    // The group key coming from itself: following its lineage would never end.
    val key    = ref.cols(1)
    val looped = facts.copy(columns = facts.columns.map { c =>
      if c.id == key then c.copy(from = Some(key)) else c
    })
    plan(looped) shouldBe EnginePlanning(None, Left("facts_unreadable"))

  // ---- depth ----

  /** `f` on a thread of `bytes` of stack: its value, or what it threw. */
  def onStack[A](bytes: Long)(f: => A): Either[Throwable, A] =
    @volatile var out: Either[Throwable, A] = Left(new IllegalStateException("not run"))
    def attempt(): Unit                     =
      out =
        try Right(f)
        catch case e: Throwable => Left(e)
    val thread = new Thread(null, () => attempt(), "engine-depth", bytes)
    thread.start()
    thread.join()
    out

  /** A plan `depth` operators deep: big, then filters, summed (an aggregate and a projection). */
  def chainedFilters(depth: Int): PlanFacts =
    val b   = new FactsBuilder
    val big = b.get("big", BigCols, BigRows)
    val top = (1 to depth - 3).foldLeft(big)((node, _) => b.filter(node, BigRows))
    b.unchecked(summed(b, top, big.cols(2)))

  /** A plan `depth` operators deep whose columns come from one another as deep, but for three: big,
    * then projections each copying the last one's columns, summed.
    */
  def chainedProjections(depth: Int): PlanFacts =
    val b   = new FactsBuilder
    val big = b.get("big", BigCols, BigRows)
    val top = (1 to depth - 3).foldLeft(big)((node, _) => b.projection(node, node.cols))
    b.unchecked(summed(b, top, top.cols(2)))

  it should "plan a plan as deep as the bound on a 256 KiB stack, and refuse one deeper" in:
    val Max = PlanFacts.MaxDepth
    List("filters" -> chainedFilters, "projections" -> chainedProjections).foreach { (shape, mk) =>
      withClue(shape) {
        PlanFacts.check(mk(Max)) shouldBe None
        onStack(256 * 1024L)(plan(mk(Max)).outcome) match
          case Right(outcome) => outcome should not be Left(PlanFacts.TooDeep)
          case Left(thrown)   => fail(s"$shape at $Max threw $thrown")
        plan(mk(Max + 1)).outcome shouldBe Left(PlanFacts.TooDeep)
      }
    }

  /** `levels` times a join with the small table, then an aggregate on a new key, over big, summed:
    * an exchange at every level.
    */
  def joinAggregateChain(levels: Int): PlanFacts =
    val b   = new FactsBuilder
    val big = b.get("big", BigCols, BigRows)
    val top = (1 to levels).foldLeft(big) { (node, _) =>
      val small  = b.get("small", SmallCols, SmallRows)
      val joined = b.join("inner", node, small, List(node.cols(0) -> small.cols(0)), BigRows)
      b.aggregate(joined, List(joined.cols(1)), List(("count", None, false)), 1000000L)
    }
    b.unchecked(summed(b, top, top.cols(1)))

  it should "plan a chain with an exchange at every level, as deep as the bound allows, on a 512 KiB stack" in:
    // Filters and projections at the bound plan on 256 KiB; a join and an aggregate on a new key at
    // each level build two plan nodes per operator and need about 384 KiB.
    val deepest =
      (1 to PlanFacts.MaxDepth).takeWhile(l => PlanFacts.check(joinAggregateChain(l)).isEmpty).last
    withClue(PlanFacts.check(joinAggregateChain(2)))(deepest should be > 50)
    onStack(512 * 1024L)(plan(joinAggregateChain(deepest)).outcome) match
      case Right(outcome) => outcome should not be Left(PlanFacts.TooDeep)
      case Left(thrown)   => fail(s"a join and aggregate chain $deepest deep threw $thrown")

  it should "plan columns whose lineage is as deep as the bound on a 256 KiB stack, and refuse deeper, however shallow the plan" in:
    // One projection of depth - 3 columns, each but the first coming from the one before it (the
    // first from big's key), grouped on the last: the group's column and the projection above it
    // add two levels.
    def lineage(depth: Int): PlanFacts =
      val b    = new FactsBuilder
      val big  = b.get("big", BigCols, BigRows)
      val wide = b.projection(big, List.fill(depth - 3)(big.cols(0)))
      val sum  = b.aggregate(
        wide,
        List(wide.cols.last),
        List(("sum", Some(wide.cols(0)), false)),
        BigRows / 10
      )
      val facts = b.build(b.projection(sum, sum.cols))
      facts.copy(columns = facts.columns.map { c =>
        if wide.cols.tail.contains(c.id) then c.copy(from = Some(c.id - 1)) else c
      })
    PlanFacts.check(lineage(PlanFacts.MaxDepth)) shouldBe None
    onStack(256 * 1024L)(plan(lineage(PlanFacts.MaxDepth)).outcome) match
      case Right(outcome) => outcome should not be Left(PlanFacts.TooDeep)
      case Left(thrown)   => fail(s"lineage at ${PlanFacts.MaxDepth} threw $thrown")
    plan(lineage(PlanFacts.MaxDepth + 1)).outcome shouldBe Left(PlanFacts.TooDeep)

  it should "count a CTE reference's definition below it in the plan's depth" in:
    // A definition Max - 10 operators deep, read by a reference under `filters` filters: through
    // the reference, Max - 8 + filters deep, though the tree itself is Max - 9 deep.
    def withCte(filters: Int): PlanFacts =
      val b          = new FactsBuilder
      val big        = b.get("big", BigCols, BigRows)
      val definition =
        (1 to PlanFacts.MaxDepth - 11).foldLeft(big)((node, _) => b.filter(node, BigRows))
      val ref  = b.cteRef(0, definition)
      val body = (1 to filters).foldLeft(ref)((node, _) => b.filter(node, BigRows))
      b.unchecked(b.materializedCte(0, definition, body))
    PlanFacts.check(withCte(8)) shouldBe None
    plan(withCte(9)).outcome shouldBe Left(PlanFacts.TooDeep)

  it should "plan join pairs chained through a CTE definition's columns on a 256 KiB stack" in:
    // A self-join of a CTE on a.c(i) = b.c(i + 1): both references' columns name the definition's
    // get, so the pairs chain c0 - c1 - ... - c5000, one co-cut family as long as the facts, in a
    // plan six operators deep.
    val n      = 5000
    val b      = new FactsBuilder
    val wide   = b.get("big", (0 to n).toList.map(i => s"c$i" -> "BIGINT"), BigRows)
    val left   = b.cteRef(0, wide, sourced = true)
    val right  = b.cteRef(0, wide, sourced = true)
    val on     = (0 until n).toList.map(i => left.cols(i) -> right.cols(i + 1))
    val joined = b.join("inner", left, right, on, BigRows)
    val facts  = b.build(summed(b, b.materializedCte(0, wide, joined), left.cols(0)))
    onStack(256 * 1024L)(plan(facts).outcome) match
      case Right(_)     => succeed
      case Left(thrown) => fail(s"a chain of $n pairs threw $thrown")

  // ---- the graph runs the facts whole ----

  it should "judge a valid graph fit and a graph that drops an operator invalid_graph" in:
    val facts = TpchFacts.load("q17", 10000L)
    val g     = EnginePlanner
      .plan(
        Right(FactsAnswer.Described(facts)),
        FakeCatalog.TpchSf100,
        "memory",
        1L,
        8,
        EngineSettings.Default,
        CostModel(2.5)
      )
      .outcome
      .fold(r => fail(r), _.graph)
    EnginePlanner.judge(facts, g, 1.0, 100.0, EngineSettings.Default, Map(0 -> 1.0), 5L) shouldBe
      Right(EnginePlan(g, 1.0, Map(0 -> 1.0), 5L))
    EnginePlanner.judge(facts, g, 100.0, 1.0, EngineSettings.Default, Map.empty, 5L) shouldBe Left(
      "one_node_cheaper"
    )
    val (stage, dropped) = g.stages.flatMap { s =>
      s.ops
        .filter(o =>
          o.op != s.root && o.mode == OpMode.Whole && !s.reads.exists(_.op == o.op) &&
            !s.inputs.exists(_.op == o.op)
        )
        .map(s -> _)
    }.head
    val lost = g.copy(stages =
      g.stages.updated(stage.id, stage.copy(ops = stage.ops.filterNot(_ == dropped)))
    )
    StageGraph.check(lost) shouldBe None
    EnginePlanner.judge(
      facts,
      lost,
      1.0,
      100.0,
      EngineSettings.Default,
      Map.empty,
      5L
    ) shouldBe Left(
      "invalid_graph"
    )

  it should "judge a graph of fewer than two stages one_node_cheaper, whatever it costs, and a misplaced final stage invalid_graph" in:
    // No node reads a graph of fewer than two stages (stage_sql.cpp, ReadStageGraph), and one of a
    // single stage is one node's own plan. The answer comes before the graph's rules, so a plan
    // that was refused one_node_cheaper for its cost stays so. A final stage that is not the last,
    // which the node refuses too, is the assembly's bug: invalid_graph, as before key ranges.
    val facts = TpchFacts.load("q17", 10000L)
    val g     = EnginePlanner
      .plan(
        Right(FactsAnswer.Described(facts)),
        FakeCatalog.TpchSf100,
        "memory",
        1L,
        8,
        EngineSettings.Default,
        CostModel(2.5)
      )
      .outcome
      .fold(r => fail(r), _.graph)
    val one = StageGraph(
      List(
        Stage(
          0,
          facts.root,
          1,
          facts.operators.map(o => StageOp(o.id, OpMode.Whole)).toList.sortBy(_.op),
          facts.operators.collect {
            case o if o.body.isInstanceOf[OpBody.Get] => StageRead(o.id, None)
          }.toList,
          Nil,
          Nil
        )
      ),
      Nil,
      0,
      Nil
    )
    StageGraph.check(one) shouldBe Some("a graph of fewer than two stages")
    EnginePlanner.judge(facts, one, 1.0, 100.0, EngineSettings.Default, Map.empty, 5L) shouldBe
      Left("one_node_cheaper")
    val misplaced = g.copy(finalStage = 0)
    StageGraph.check(misplaced) shouldBe Some("the final stage is not the last")
    EnginePlanner.judge(
      facts,
      misplaced,
      1.0,
      100.0,
      EngineSettings.Default,
      Map.empty,
      5L
    ) shouldBe
      Left("invalid_graph")

  it should "refuse a graph that drops an operator, runs one the statement does not reach, or reads a CTE from another stage" in:
    val facts = TpchFacts.load("q17", 10000L)
    val g     = EnginePlanner
      .plan(
        Right(FactsAnswer.Described(facts)),
        FakeCatalog.TpchSf100,
        "memory",
        1L,
        8,
        EngineSettings.Default,
        CostModel(2.5)
      )
      .outcome
      .fold(r => fail(r), _.graph)
    EnginePlanner.runsWhole(facts, g) shouldBe None
    // An operator that is not a stage's root, dropped: the graph keeps its own rules.
    val (stage, dropped) = g.stages.flatMap { s =>
      s.ops
        .filter(o =>
          o.op != s.root && o.mode == OpMode.Whole && !s.reads.exists(_.op == o.op) &&
            !s.inputs.exists(_.op == o.op)
        )
        .map(s -> _)
    }.head
    val lost = g.copy(stages =
      g.stages.updated(stage.id, stage.copy(ops = stage.ops.filterNot(_ == dropped)))
    )
    StageGraph.check(lost) shouldBe None
    EnginePlanner.runsWhole(facts, lost) shouldBe Some(
      s"operator ${dropped.op} runs neither once whole nor as a partial and a later final"
    )
    // The materialized CTE, run in the final stage.
    val cte  = facts.operators.find(_.body.isInstanceOf[OpBody.MaterializedCte]).get.id
    val last = g.stages.last
    val more = g.copy(stages =
      g.stages.updated(
        last.id,
        last.copy(ops = (StageOp(cte, OpMode.Whole) :: last.ops).sortBy(_.op))
      )
    )
    StageGraph.check(more) shouldBe None
    EnginePlanner.runsWhole(facts, more) shouldBe Some(
      s"operator $cte runs although the statement does not reach it"
    )
    // The CTE's stage rooted elsewhere: its references read no stage running the definition.
    val definition = facts.op(cte).children.head
    val defined    = g.stages.find(_.root == definition).get
    val other      = defined.ops.map(_.op).find(_ != definition).get
    val moved      = g.copy(stages = g.stages.updated(defined.id, defined.copy(root = other)))
    StageGraph.check(moved) shouldBe None
    EnginePlanner.runsWhole(facts, moved).get should startWith("cte_ref ")

  /** The graph of the search's best plan over `prepared`'s leaves narrowed to `ranges`, its reads
    * keeping them, and its predicted seconds: what [[EnginePlanner.finish]] judges.
    */
  private def bestOf(prepared: Prepared, ranges: Map[Int, KeyRange]): (StageGraph, Double) =
    val p      = prepared
    val search =
      new Search(
        p.facts,
        EnginePlanner.narrowedLeaves(p, ranges),
        p.settings,
        p.cost,
        p.nodes,
        Set.empty
      )
    val keeps = KeyRanges.keepsOf(KeyRanges.byFact(p.asks, ranges))
    search.run() match
      case Right((best, ctes)) =>
        (Assembly.graph(best.plan, ctes, keeps, Set.empty), search.total(best))
      case Left(reason) => fail(s"no plan: $reason")

  // ---- partitions of a hash exchange ----

  /** The tasks of an aggregate hashed on its group key over big (6.4e9 bytes: 200M rows of 32). */
  def hashedTasks(nodes: Int, targetPartitionBytes: Long): Int =
    val b      = new FactsBuilder
    val big    = b.get("big", BigCols, BigRows)
    val median =
      b.aggregate(big, List(big.cols(1)), List(("median", Some(big.cols(2)), false)), BigRows / 10)
    val g = graph(
      b.build(b.projection(median, median.cols)),
      nodes = nodes,
      settings = EngineSettings.Default.copy(targetPartitionBytes = targetPartitionBytes)
    )
    val stage = holding(g, median.op)
    keyed(g, stage) shouldBe List(ExchangeKind.Hash -> List(big.cols(1)))
    stage.tasks

  it should "hash into ceil(bytes / target) partitions, at least N, at most 4N and 256" in:
    hashedTasks(8, 8L * 1024 * 1024 * 1024) shouldBe 8 // ceil(0.75) = 1, raised to N
    hashedTasks(8, 300000000L) shouldBe 22             // ceil(21.3)
    hashedTasks(8, 1024L * 1024) shouldBe 32           // 6104, lowered to 4N
    hashedTasks(100, 1024L * 1024) shouldBe 256        // 4N = 400, lowered to 256

  // ---- key ranges: prepare, then finish ----

  "EnginePlanner.prepare" should "measure, and ask the key range read pinned to the snapshot" in:
    val answer = Right(FactsAnswer.Described(KeyRangeFixture.joined()))
    EnginePlanner.prepare(
      answer,
      KeyRangeFixture.Catalog,
      "memory",
      7L,
      8,
      KeyRangeFixture.Settings,
      Cost
    ) match
      case EngineStep.Measured(p, Some(sql)) =>
        p.asks.map(_.fact) shouldBe List(0)
        p.nodes shouldBe 8
        p.snapshot shouldBe 7L
        sql should include("AT (VERSION => 7)")
        sql should startWith("SELECT 0 AS ask, ")
      case other => fail(s"not measured with a read: $other")

  it should "answer a refusal as plan does, and ask no read where nothing qualifies" in:
    val settings = KeyRangeFixture.Settings
    EnginePlanner.prepare(
      Left("x"),
      KeyRangeFixture.Catalog,
      "memory",
      7L,
      8,
      settings,
      Cost
    ) shouldBe
      EngineStep.Done(EnginePlanning(None, Left("facts_unreadable")))
    val answer = Right(FactsAnswer.Described(KeyRangeFixture.joined()))
    EnginePlanner.prepare(answer, KeyRangeFixture.Catalog, "memory", 7L, 1, settings, Cost) shouldBe
      EngineStep.Done(EnginePlanning(None, Left("nodes_busy")))
    EnginePlanner.prepare(
      answer,
      KeyRangeFixture.Catalog,
      "memory",
      7L,
      8,
      settings.copy(dimensionMaxBytes = 0L),
      Cost
    ) match
      case EngineStep.Measured(p, None) => p.asks shouldBe Nil
      case other                        => fail(s"not measured without a read: $other")

  "EnginePlanner.plan" should "answer what prepare then finish with no range answer" in:
    val answer   = Right(FactsAnswer.Described(KeyRangeFixture.joined()))
    val settings = KeyRangeFixture.Settings
    val prepared =
      EnginePlanner.prepare(answer, KeyRangeFixture.Catalog, "memory", 7L, 8, settings, Cost) match
        case EngineStep.Measured(p, _) => p
        case other                     => fail(s"not measured: $other")
    EnginePlanner.plan(answer, KeyRangeFixture.Catalog, "memory", 7L, 8, settings, Cost) shouldBe
      EnginePlanner.finish(prepared, Map.empty)

  "EnginePlanner.finish" should "narrow the fact to its range, keep every read of it, and judge against the whole fact" in:
    val answer   = Right(FactsAnswer.Described(KeyRangeFixture.joined()))
    val settings = KeyRangeFixture.Settings
    val prepared =
      EnginePlanner.prepare(answer, KeyRangeFixture.Catalog, "memory", 7L, 8, settings, Cost) match
        case EngineStep.Measured(p, _) => p
        case other                     => fail(s"not measured: $other")
    // 32 of the fact's 64 files: a range whose plan splits (one of 16 files or fewer runs in one
    // task, which one node runs).
    val range =
      KeyRange.Within(Bound(BigDecimal(1001), "1001"), Bound(BigDecimal(4200), "4200"))
    val planning = EnginePlanner.finish(prepared, Map(0 -> range))
    // One node is priced on the unnarrowed leaves: the fact's 16 GiB and the 1 MiB days.
    val whole = prepared.leaves.statementBytes(prepared.facts)
    whole shouldBe 64L * 256 * 1024 * 1024 + 1024 * 1024
    planning.bytesRead shouldBe Some(whole)
    planning.oneNodeSec shouldBe Some(whole.toDouble / ShapeStats.Gib * Cost.secPerGib)
    val graph = planning.outcome.fold(r => fail(s"refused: $r"), _.graph)
    graph.stages.size should be >= 2
    val reads = graph.stages.flatMap(_.reads).filter(_.op == 0)
    reads should not be empty
    reads.foreach(_.keep shouldBe List(KeepSpec("s_day", "BIGINT", Some("1001"), Some("4200"))))
    graph.stages.flatMap(_.reads).filter(_.op != 0).foreach(_.keep shouldBe Nil)
    // The narrowed fact's 32 files cut over the eight nodes: every inner bound of the cut inside
    // the kept range, so no task's range lies wholly outside it (and reads nothing).
    reads.flatMap(_.cut) should not be empty
    val inner = reads.flatMap(_.cut).flatMap(_.ranges.flatMap(r => r.lo.toList ++ r.hi.toList))
    inner should not be empty
    inner.map(BigDecimal(_)).foreach(b => (b >= 1001 && b <= 4200) shouldBe true)
    EnginePlanner.narrowedLeaves(prepared, Map(0 -> range)).byOp(0).kept.size shouldBe 32

  it should "answer the bytes its plan reads: the narrowed leaves' with a range, the measured ones' with none" in:
    val answer   = Right(FactsAnswer.Described(KeyRangeFixture.joined()))
    val settings = KeyRangeFixture.Settings
    val prepared =
      EnginePlanner.prepare(answer, KeyRangeFixture.Catalog, "memory", 7L, 8, settings, Cost) match
        case EngineStep.Measured(p, _) => p
        case other                     => fail(s"not measured: $other")
    // A range whose plan splits (32 of the fact's 64 files).
    val range =
      KeyRange.Within(Bound(BigDecimal(1001), "1001"), Bound(BigDecimal(4200), "4200"))
    val ranged   = EnginePlanner.finish(prepared, Map(0 -> range))
    val narrowed =
      EnginePlanner.narrowedLeaves(prepared, Map(0 -> range)).statementBytes(prepared.facts)
    val read = ranged.outcome.fold(r => fail(s"refused: $r"), _.readBytes)
    read shouldBe narrowed
    read should be < ranged.bytesRead.get
    ranged.bytesRead shouldBe Some(prepared.leaves.statementBytes(prepared.facts))
    val whole = EnginePlanner.finish(prepared, Map.empty)
    whole.outcome.fold(r => fail(s"refused: $r"), _.readBytes) shouldBe whole.bytesRead.get

  it should "keep the narrowed search's reads of a fact with no key to no row, and answer the plan with no range" in:
    val answer   = Right(FactsAnswer.Described(KeyRangeFixture.joined()))
    val prepared =
      EnginePlanner.prepare(
        answer,
        KeyRangeFixture.Catalog,
        "memory",
        7L,
        8,
        KeyRangeFixture.Settings,
        Cost
      ) match
        case EngineStep.Measured(p, _) => p
        case other                     => fail(s"not measured: $other")
    // No fact byte is left to read: the best plan reads the fact, kept to no row, and the days in
    // one task, a graph of one stage, which one node runs, so the range's plan is refused
    // one_node_cheaper. The plan with no range splits, so finish answers that one: no read keeps
    // anything, and the statement runs distributed over the whole fact, as with no range.
    val (best, _) = bestOf(prepared, Map(0 -> KeyRange.NoKeys))
    best.stages.map(_.tasks) shouldBe List(1)
    val reads = best.stages.flatMap(_.reads).filter(_.op == 0)
    reads should not be empty
    reads.foreach(_.keep shouldBe List(KeepSpec("s_day", "BIGINT", None, None)))
    val planning = EnginePlanner.finish(prepared, Map(0 -> KeyRange.NoKeys))
    val unranged = EnginePlanner.finish(prepared, Map.empty)
    unranged.rangedRefusal shouldBe None
    // The narrowed plan's refusal rides the answer, which is otherwise the plan with no range's.
    planning shouldBe unranged.copy(rangedRefusal = Some("one_node_cheaper"))
    val graph = planning.outcome.fold(r => fail(s"refused: $r"), _.graph)
    graph.stages.size should be >= 2
    graph.stages.flatMap(_.reads).foreach(_.keep shouldBe Nil)

  it should "answer the plan with no range, never a graph of one stage, when the narrowed plan runs in one task" in:
    val answer   = Right(FactsAnswer.Described(KeyRangeFixture.joined()))
    val settings = KeyRangeFixture.Settings
    val prepared =
      EnginePlanner.prepare(answer, KeyRangeFixture.Catalog, "memory", 7L, 8, settings, Cost) match
        case EngineStep.Measured(p, _) => p
        case other                     => fail(s"not measured: $other")
    // Four files of the fact: its best plan, one stage of one task, costs less than one node
    // reading the whole fact, but no node reads a graph of one stage: judged one_node_cheaper.
    val ranges = Map(
      0 -> KeyRange.Within(Bound(BigDecimal(1001), "1001"), Bound(BigDecimal(1365), "1365"))
    )
    val (best, predicted) = bestOf(prepared, ranges)
    best.stages.map(_.tasks) shouldBe List(1)
    val oneNode = prepared.leaves.statementBytes(prepared.facts) / ShapeStats.Gib * Cost.secPerGib
    predicted should be < oneNode
    val narrowed = EnginePlanner.narrowedLeaves(prepared, ranges).statementBytes(prepared.facts)
    EnginePlanner.judge(
      prepared.facts,
      best,
      predicted,
      oneNode,
      settings,
      Map.empty,
      narrowed
    ) shouldBe Left("one_node_cheaper")
    // A key range never makes a plan worse than none: the plan with no range splits, so finish
    // answers it whole, the bytes it reads unnarrowed and no read keeping anything.
    val unranged = EnginePlanner.finish(prepared, Map.empty)
    val planning = EnginePlanner.finish(prepared, ranges)
    planning shouldBe unranged.copy(rangedRefusal = Some("one_node_cheaper"))
    val plan = planning.outcome.fold(r => fail(s"refused: $r"), identity)
    plan.graph.stages.size should be >= 2
    plan.graph.stages.flatMap(_.reads).foreach(_.keep shouldBe Nil)
    plan.readBytes shouldBe prepared.leaves.statementBytes(prepared.facts)
    planning.oneNodeSec shouldBe Some(oneNode)

  it should "answer the narrowed plan, its reads keeping the range, when it splits" in:
    val answer   = Right(FactsAnswer.Described(KeyRangeFixture.joined()))
    val settings = KeyRangeFixture.Settings
    val prepared =
      EnginePlanner.prepare(answer, KeyRangeFixture.Catalog, "memory", 7L, 8, settings, Cost) match
        case EngineStep.Measured(p, _) => p
        case other                     => fail(s"not measured: $other")
    // 32 of the fact's 64 files: the narrowed plan splits, so the plan with no range is not asked.
    val ranges = Map(
      0 -> KeyRange.Within(Bound(BigDecimal(1001), "1001"), Bound(BigDecimal(4200), "4200"))
    )
    val plan = EnginePlanner
      .finish(prepared, ranges)
      .outcome
      .fold(r => fail(s"refused: $r"), identity)
    plan.graph shouldBe bestOf(prepared, ranges)._1
    plan.readBytes shouldBe EnginePlanner
      .narrowedLeaves(prepared, ranges)
      .statementBytes(prepared.facts)
    val reads = plan.graph.stages.flatMap(_.reads).filter(_.op == 0)
    reads should not be empty
    reads.foreach(_.keep shouldBe List(KeepSpec("s_day", "BIGINT", Some("1001"), Some("4200"))))
    EnginePlanner.finish(prepared, ranges) should not be EnginePlanner.finish(prepared, Map.empty)
    EnginePlanner.finish(prepared, ranges).rangedRefusal shouldBe None

  it should "answer the narrowed plan's refusal when the plan with no range is refused too" in:
    val answer   = Right(FactsAnswer.Described(KeyRangeFixture.joined()))
    val settings = KeyRangeFixture.Settings.copy(maxStages = 1)
    val prepared =
      EnginePlanner.prepare(answer, KeyRangeFixture.Catalog, "memory", 7L, 8, settings, Cost) match
        case EngineStep.Measured(p, _) => p
        case other                     => fail(s"not measured: $other")
    // One stage at most: the plan with no range needs more (too_many_stages); the fact kept to no
    // key runs in one stage of one task, which no node reads (one_node_cheaper). Both refuse, and
    // finish answers the narrowed plan's reason.
    EnginePlanner.finish(prepared, Map.empty).outcome shouldBe Left("too_many_stages")
    val planning = EnginePlanner.finish(prepared, Map(0 -> KeyRange.NoKeys))
    planning.outcome shouldBe Left("one_node_cheaper")
    planning.bytesRead shouldBe Some(prepared.leaves.statementBytes(prepared.facts))
    // The narrowed plan's refusal is the answer itself, not a refusal it fell back from.
    planning.rangedRefusal shouldBe None

  it should "keep only the get its range is keyed by, never another get of the same table" in:
    // sales (op 0) joins the days of 2000; a second get of sales joins it on s_order, which no
    // dimension restricts: only op 0's reads keep the range.
    val b     = new FactsBuilder
    val sales = b.get("sales", KeyRangeFixture.Sales, 640000000L)
    val days  = b.get("days", KeyRangeFixture.Days, 6400L)
    val kept  = b.filter(days, 365L, List(KeyRangeFixture.year(days, 2000)))
    val first = b.join("inner", sales, kept, List(sales.cols.head -> kept.cols.head), 36500000L)
    val other = b.get("sales", KeyRangeFixture.Sales, 640000000L)
    val both  = b.join("inner", first, other, List(sales.cols(3) -> other.cols(3)), 36500000L)
    val facts =
      b.build(b.aggregate(both, List(other.cols(1)), List(("count_star", None, false)), 1000L))
    val answer   = Right(FactsAnswer.Described(facts))
    val prepared =
      EnginePlanner.prepare(
        answer,
        KeyRangeFixture.Catalog,
        "memory",
        7L,
        8,
        KeyRangeFixture.Settings,
        Cost
      ) match
        case EngineStep.Measured(p, Some(_)) => p
        case step                            => fail(s"not measured with a read: $step")
    prepared.asks.map(_.fact) shouldBe List(sales.op)
    val range =
      KeyRange.Within(Bound(BigDecimal(1001), "1001"), Bound(BigDecimal(1365), "1365"))
    val plan = EnginePlanner
      .finish(prepared, Map(0 -> range))
      .outcome
      .fold(r => fail(s"refused: $r"), identity)
    val reads = plan.graph.stages.flatMap(_.reads)
    reads.filter(_.op == sales.op) should not be empty
    reads
      .filter(_.op == sales.op)
      .foreach(
        _.keep shouldBe List(KeepSpec("s_day", "BIGINT", Some("1001"), Some("1365")))
      )
    reads.filter(_.op == other.op) should not be empty
    reads.filter(_.op == other.op).foreach(_.keep shouldBe Nil)
    // The exchanges' planned bytes are keyed by the graph's own exchange ids.
    plan.plannedBytes.keySet shouldBe plan.graph.exchanges.map(_.id).toSet

  // ---- the planner trace (tests only) ----

  "PlanTrace" should "list every operator's alternatives and the chosen plan, naming no table" in:
    val b        = new FactsBuilder
    val big      = b.get("big", BigCols, BigRows)
    val big3     = b.get("big3", Big3Cols, BigRows)
    val joined   = b.join("full", big, big3, List(big.cols(1) -> big3.cols(1)), BigRows)
    val facts    = b.build(summed(b, joined, big.cols(2)))
    val prepared = EnginePlanner.prepare(
      Right(FactsAnswer.Described(facts)),
      Catalog,
      "memory",
      1L,
      8,
      EngineSettings.Default,
      Cost
    ) match
      case EngineStep.Measured(p, _) => p
      case other                     => fail(s"not measured: $other")
    val shared =
      EnginePlanner.searchOver(prepared, prepared.leaves).fold(r => fail(r), _.chosen)
    val text = PlanTrace.render(facts, shared)
    facts.operators.foreach(o => text should include(s"op ${o.id} "))
    text should include("chosen ")
    text should include("hash ")
    text should not include "big"
    shared.seconds shouldBe plan(facts).outcome.fold(r => fail(r), _.predictedSec)

object EnginePlannerSpec:
  import org.scalatest.Assertions.fail

  private val Mib = 1024L * 1024

  val BigRows   = 200000000L
  val SmallRows = 100000L
  val WideRows  = 1000000L

  val BigCols   = List("k" -> "BIGINT", "g" -> "BIGINT", "v" -> "DECIMAL(15,2)", "x" -> "BIGINT")
  val Big2Cols  = List("k" -> "BIGINT", "w" -> "DECIMAL(15,2)")
  val Big3Cols  = List("j" -> "BIGINT", "k" -> "BIGINT")
  val SmallCols = List("id" -> "BIGINT", "s" -> "VARCHAR")
  val NumCols   = List("id" -> "BIGINT", "d" -> "DOUBLE", "m" -> "DECIMAL(15,2)")
  val Big4Cols  = List("i" -> "INTEGER", "w" -> "DECIMAL(15,2)")
  val WordCols  = List("t" -> "VARCHAR COLLATE NOCASE", "n" -> "BIGINT")
  val OrderCols = List("o" -> "BIGINT", "d" -> "DOUBLE")
  val LineCols  = List("s" -> "VARCHAR", "q" -> "DECIMAL(15,2)")

  /** Three tables of 8 GiB in 32 files, each written in order of its first column, and a table of
    * 10 MiB in one file; then a small table of numbers (a DOUBLE and a DECIMAL), a table of 8 GiB
    * with an INTEGER key written in order of another column, two tables of 8 GiB with a collated
    * text column, written in order of their number, and two of 8 GiB with a DOUBLE and a VARCHAR
    * column (orders written in order of its key, lineitem in no order), a table of 800 MiB in one
    * file whose one BIGINT column a join needs (`wide`), and a table of 10 MiB in one file with
    * big's columns (`small_sums`, for shared scans of a small table).
    */
  val Catalog: FakeCatalog = new FakeCatalog(
    List(
      FakeCatalog.Table(
        "big",
        BigRows,
        32,
        256 * Mib,
        List("k" -> "int64", "g" -> "int64", "v" -> "decimal(15,2)", "x" -> "int64"),
        Some("k"),
        BigRows
      ),
      FakeCatalog.Table(
        "big2",
        BigRows,
        32,
        256 * Mib,
        List("k" -> "int64", "w" -> "decimal(15,2)"),
        Some("k"),
        BigRows
      ),
      FakeCatalog.Table(
        "big3",
        BigRows,
        32,
        256 * Mib,
        List("j" -> "int64", "k" -> "int64"),
        Some("j"),
        BigRows
      ),
      FakeCatalog.Table(
        "small",
        SmallRows,
        1,
        10 * Mib,
        List("id" -> "int64", "s" -> "varchar"),
        Some("id"),
        SmallRows
      ),
      FakeCatalog.Table(
        "nums",
        SmallRows,
        1,
        10 * Mib,
        List("id" -> "int64", "d" -> "float64", "m" -> "decimal(15,2)"),
        Some("id"),
        SmallRows
      ),
      FakeCatalog.Table(
        "big4",
        BigRows,
        32,
        256 * Mib,
        List("i" -> "int32", "w" -> "decimal(15,2)"),
        Some("w"),
        BigRows
      ),
      FakeCatalog.Table(
        "words",
        BigRows,
        32,
        256 * Mib,
        List("t" -> "varchar", "n" -> "int64"),
        Some("n"),
        BigRows
      ),
      FakeCatalog.Table(
        "words2",
        BigRows,
        32,
        256 * Mib,
        List("t" -> "varchar", "n" -> "int64"),
        Some("n"),
        BigRows
      ),
      FakeCatalog.Table(
        "orders",
        BigRows,
        32,
        256 * Mib,
        List("o" -> "int64", "d" -> "float64"),
        Some("o"),
        BigRows
      ),
      FakeCatalog.Table(
        "lineitem",
        BigRows,
        32,
        256 * Mib,
        List("s" -> "varchar", "q" -> "decimal(15,2)"),
        None,
        BigRows
      ),
      FakeCatalog.Table(
        "wide",
        WideRows,
        1,
        800 * Mib,
        List("id" -> "int64", "blob" -> "varchar"),
        Some("id"),
        WideRows
      ),
      FakeCatalog.Table(
        "small_sums",
        SmallRows,
        1,
        10 * Mib,
        List("k" -> "int64", "g" -> "int64", "v" -> "decimal(15,2)", "x" -> "int64"),
        Some("k"),
        SmallRows
      )
    )
  )

  val Cost: CostModel = CostModel(2.5)

  def plan(
      facts: PlanFacts,
      nodes: Int = 8,
      catalog: FakeCatalog = Catalog,
      settings: EngineSettings = EngineSettings.Default
  ): EnginePlanning =
    EnginePlanner.plan(
      Right(FactsAnswer.Described(facts)),
      catalog,
      "memory",
      1L,
      nodes,
      settings,
      Cost
    )

  /** `input`'s `col` summed and projected: an analytic query's small result. */
  def summed(b: FactsBuilder, input: Node, col: Int): Node =
    val sum = b.aggregate(input, Nil, List(("sum", Some(col), false)), 1)
    b.projection(sum, sum.cols)

  /** One BIGINT column of each big table, each projected alone: inputs of a set operation. */
  def threeKeys(b: FactsBuilder): List[(Node, Node)] =
    List("big" -> BigCols, "big2" -> Big2Cols, "big3" -> Big3Cols).map { (table, cols) =>
      val get = b.get(table, cols, BigRows)
      get -> b.projection(get, List(get.cols(0)))
    }

  /** The plan's stage graph, which must keep the format's rules. */
  def graph(
      facts: PlanFacts,
      nodes: Int = 8,
      settings: EngineSettings = EngineSettings.Default
  ): StageGraph =
    plan(facts, nodes = nodes, settings = settings).outcome match
      case Right(p) =>
        StageGraph.check(p.graph).foreach(problem => fail(problem))
        p.graph
      case Left(reason) => fail(s"not planned: $reason")

  /** The search the planner chooses for `facts` over its leaves (no key range), with its kept
    * alternatives.
    */
  def searched(facts: PlanFacts): Shared =
    val prepared = EnginePlanner.prepare(
      Right(FactsAnswer.Described(facts)),
      Catalog,
      "memory",
      1L,
      8,
      EngineSettings.Default,
      Cost
    ) match
      case EngineStep.Measured(p, _) => p
      case other                     => fail(s"not measured: $other")
    EnginePlanner.searchOver(prepared, prepared.leaves).fold(r => fail(r), _.chosen)

  /** The predicted seconds of each final of aggregate `op` over hashed partials the search kept, by
    * the number of keys they are hashed on.
    */
  def hashedFinals(search: Search, op: Int): Map[Int, Double] =
    search
      .alternativesOf(op)
      .collect {
        case a @ Alt(Dist.Spread(_, Placement.Hash(keys)), _, _, _, PNode.Op(_, OpMode.Final, _)) =>
          keys.size -> search.total(a)
      }
      .toMap

  /** The number of keys of each hash placement the search kept for operator `op`. */
  def hashedKeyCounts(facts: PlanFacts, op: Int): List[Int] =
    searched(facts).search.alternativesOf(op).map(_.dist).collect {
      case Dist.Spread(_, Placement.Hash(keys)) => keys.size
    }

  /** The stage running operator `op` whole. */
  def holding(g: StageGraph, op: Int): Stage =
    g.stages
      .find(_.ops.contains(StageOp(op, OpMode.Whole)))
      .getOrElse(fail(s"no stage runs $op whole"))

  /** The exchanges `stage` reads, in the order of its inputs. */
  def read(g: StageGraph, stage: Stage): List[Exchange] =
    stage.inputs.map(i => g.exchange(i.exchange))

  /** The kind and key columns of each exchange `stage` reads. */
  def keyed(g: StageGraph, stage: Stage): List[(ExchangeKind, List[Int])] =
    read(g, stage).map(e => e.kind -> e.keys.map(_.col))

  /** Whether every task of `stage`, run in more than one task, holds all of get `get`'s rows: it
    * reads the get whole, or reads a broadcast exchange fed by a stage running the get.
    */
  def wholeInEveryTask(g: StageGraph, stage: Stage, get: Int): Boolean =
    stage.tasks > 1 && (stage.reads.contains(StageRead(get, None)) || read(g, stage).exists { e =>
      e.kind == ExchangeKind.Broadcast && g.stage(e.from).ops.exists(_.op == get)
    })

  /** Each stage running `op`, as (stage, mode, tasks), in graph order. */
  def runs(g: StageGraph, op: Int): List[(Int, OpMode, Int)] =
    g.stages.flatMap(s => s.ops.filter(_.op == op).map(o => (s.id, o.mode, s.tasks)))

  /** The first column of big and of big2, each projected alone: inputs of a set operation. */
  def twoKeys(b: FactsBuilder): List[Node] =
    List("big" -> BigCols, "big2" -> Big2Cols).map { (table, cols) =>
      val get = b.get(table, cols, BigRows)
      b.projection(get, List(get.cols(0)))
    }
