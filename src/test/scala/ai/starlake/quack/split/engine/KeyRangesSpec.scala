package ai.starlake.quack.split.engine

import ai.starlake.quack.split.*
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

/** Which joins ask for a key range, and how the answers of several asks combine. */
class KeyRangesSpec extends AnyFlatSpec with Matchers:
  import KeyRangeFixture.*

  private val SDay     = CatalogColumn(100, "s_day", "int64")
  private val Int64    = SplitType.of("int64").get
  private val Year2000 = ReadTerm(GetColumn(1, "d_year"), "=", "INTEGER", List("2000"))

  "KeyRanges.asks" should "ask for the days an inner join keeps, from the filter above the dimension" in:
    asks(joined()) shouldBe List(
      KeyAsk(0, SDay, Int64, 3, GetColumn(1, "d_day"), List(1), Nil, List(Year2000))
    )

  it should "ask whichever side of an inner join the fact is on" in:
    // Operators: 0 sales, 1 days, 2 filter, 3 the join with the fact in slot 1.
    asks(joined(salesFirst = false)).map(a => (a.fact, a.join, a.key)) shouldBe
      List((0, 3, GetColumn(1, "d_day")))

  it should "ask for a semi join that keeps the fact, and a right semi join that keeps it" in:
    asks(joined("semi")).map(_.fact) shouldBe List(0)
    asks(joined("right_semi", salesFirst = false)).map(_.fact) shouldBe List(0)

  it should "not ask for a join that keeps fact rows the dimension does not match" in:
    for (joinType, salesFirst) <- List(
        ("left", true),
        ("right", false),
        ("anti", true),
        ("mark", true),
        ("semi", false),
        ("right_semi", true),
        ("full", true)
      )
    do
      withClue(s"$joinType, sales first $salesFirst: ")(
        asks(joined(joinType, salesFirst)) shouldBe Nil
      )

  it should "follow the fact up the preserved side of an outer join, not its other side" in:
    def through(joinType: String, salesFirst: Boolean): List[KeyAsk] =
      val b     = new FactsBuilder
      val sales = b.get("sales", Sales, 640000000L)
      val items = b.get("items", Items, 1000000L)
      val below =
        if salesFirst then
          b.join(joinType, sales, items, List(sales.cols(1) -> items.cols.head), 640000000L)
        else b.join(joinType, items, sales, List(items.cols.head -> sales.cols(1)), 640000000L)
      val days = b.get("days", Days, 6400L)
      val kept = b.filter(days, 365L, List(year(days, 2000)))
      asks(
        b.build(b.join("inner", below, kept, List(sales.cols.head -> kept.cols.head), 36500000L))
      )
    // sales is operator 0 whichever side of the join below it takes.
    through("left", salesFirst = true).map(_.fact) shouldBe List(0)
    through("inner", salesFirst = false).map(_.fact) shouldBe List(0)
    through("left", salesFirst = false) shouldBe Nil

  it should "follow the fact up an aggregate on its key, not past a limit" in:
    val b     = new FactsBuilder
    val sales = b.get("sales", Sales, 640000000L)
    val byDay =
      b.aggregate(sales, List(sales.cols.head), List(("sum", Some(sales.cols(2)), false)), 6400L)
    val days  = b.get("days", Days, 6400L)
    val kept  = b.filter(days, 365L, List(year(days, 2000)))
    val facts = b.build(b.join("inner", byDay, kept, List(byDay.cols.head -> kept.cols.head), 365L))
    asks(facts).map(a => (a.fact, a.key)) shouldBe List((0, GetColumn(2, "d_day")))
    val l      = new FactsBuilder
    val lsales = l.get("sales", Sales, 640000000L)
    val first  = l.limit(lsales, 1000L)
    val ldays  = l.get("days", Days, 6400L)
    val lkept  = l.filter(ldays, 365L, List(year(ldays, 2000)))
    asks(
      l.build(l.join("inner", first, lkept, List(first.cols.head -> lkept.cols.head), 365L))
    ) shouldBe Nil

  it should "not ask through a rolled-up aggregate, whose groups carry no lineage" in:
    val b      = new FactsBuilder
    val sales  = b.get("sales", Sales, 640000000L)
    val rolled = b.aggregate(
      sales,
      List(sales.cols.head),
      List(("sum", Some(sales.cols(2)), false)),
      6400L,
      sets = Some(List(List(0), Nil))
    )
    val days = b.get("days", Days, 6400L)
    val kept = b.filter(days, 365L, List(year(days, 2000)))
    asks(
      b.build(b.join("inner", rolled, kept, List(rolled.cols.head -> kept.cols.head), 365L))
    ) shouldBe Nil

  it should "not ask for a fact whose files the key does not order" in:
    val b         = new FactsBuilder
    val scattered = b.get("scattered", Scattered, 640000000L)
    val days      = b.get("days", Days, 6400L)
    val kept      = b.filter(days, 365L, List(year(days, 2000)))
    asks(
      b.build(b.join("inner", scattered, kept, List(scattered.cols.head -> kept.cols.head), 365L))
    ) shouldBe Nil

  it should "not ask on a masked key, nor repeat a term on a masked column" in:
    def built(salesMasked: List[String], daysMasked: List[String]): PlanFacts =
      val b     = new FactsBuilder
      val sales = b.get("sales", Sales, 640000000L, masked = salesMasked)
      val days  = b.get("days", Days, 6400L, masked = daysMasked)
      val kept  = b.filter(days, 365L, List(year(days, 2000)))
      b.build(b.join("inner", sales, kept, List(sales.cols.head -> kept.cols.head), 365L))
    asks(built(Nil, Nil)).size shouldBe 1
    asks(built(List("s_day"), Nil)) shouldBe Nil
    asks(built(Nil, List("d_day"))) shouldBe Nil
    // The only term is on a masked column: left out, no term is left, no ask.
    asks(built(Nil, List("d_year"))) shouldBe Nil

  it should "not read a dimension a row policy covers, and still narrow a fact one covers" in:
    def built(salesFiltered: Boolean, daysFiltered: Boolean): PlanFacts =
      val b     = new FactsBuilder
      val sales = b.get("sales", Sales, 640000000L, rowFiltered = salesFiltered)
      val days  = b.get("days", Days, 6400L, rowFiltered = daysFiltered)
      val kept  = b.filter(days, 365L, List(year(days, 2000)))
      b.build(b.join("inner", sales, kept, List(sales.cols.head -> kept.cols.head), 365L))
    asks(built(false, true)) shouldBe Nil
    asks(built(true, false)).size shouldBe 1

  it should "climb an inner equality join of two dimensions, with their equality and both gets' terms" in:
    // sales JOIN (days d2 JOIN days d1 ON d2.d_week = d1.d_week WHERE d1.d_year = 1999) ON s_day = d2.d_day
    val b     = new FactsBuilder
    val sales = b.get("sales", Sales, 640000000L)
    val d2    = b.get("days", Days, 6400L)
    val d1    =
      b.get("days", Days, 365L, filters = List(GetFilter("d_year", "=", "INTEGER", List("1999"))))
    val weeks = b.join("inner", d2, d1, List(d2.cols(2) -> d1.cols(2)), 2555L)
    val facts = b.build(b.join("inner", sales, weeks, List(sales.cols.head -> d2.cols.head), 365L))
    asks(facts) shouldBe List(
      KeyAsk(
        0,
        SDay,
        Int64,
        4,
        GetColumn(1, "d_day"),
        List(1, 2),
        List(GetColumn(1, "d_week") -> GetColumn(2, "d_week")),
        List(ReadTerm(GetColumn(2, "d_year"), "=", "INTEGER", List("1999")))
      )
    )

  it should "stop climbing at a dimension past the bound, and read the part below it" in:
    val b     = new FactsBuilder
    val sales = b.get("sales", Sales, 640000000L)
    val days  = b.get("days", Days, 6400L)
    val kept  = b.filter(days, 365L, List(year(days, 2000)))
    val big   = b.get("big_dim", Big, 100000000L)
    val both  = b.join("inner", kept, big, List(kept.cols.head -> big.cols.head), 365L)
    val facts = b.build(b.join("inner", sales, both, List(sales.cols.head -> kept.cols.head), 365L))
    asks(facts).map(a => (a.gets, a.equalities)) shouldBe List((List(1), Nil))

  it should "not read a dimension past the bound, nor read at all when the bound is 0" in:
    val b     = new FactsBuilder
    val sales = b.get("sales", Sales, 640000000L)
    val big   = b.get(
      "big_dim",
      Big,
      100000000L,
      filters = List(GetFilter("b_flag", "=", "INTEGER", List("1")))
    )
    asks(
      b.build(b.join("inner", sales, big, List(sales.cols.head -> big.cols.head), 365L))
    ) shouldBe Nil
    asks(joined(), Settings.copy(dimensionMaxBytes = 0L)) shouldBe Nil
    asks(joined(), Settings.copy(dimensionMaxBytes = 512L * 1024)) shouldBe Nil

  it should "not read a dimension with no term it can repeat" in:
    val b     = new FactsBuilder
    val sales = b.get("sales", Sales, 640000000L)
    val days  = b.get("days", Days, 6400L)
    asks(
      b.build(b.join("inner", sales, days, List(sales.cols.head -> days.cols.head), 6400L))
    ) shouldBe Nil
    val v  = new FactsBuilder
    val vs = v.get("sales", Sales, 640000000L)
    val vd = v.get("days", Days, 6400L)
    // Text compares only by = and IN in a read: a range on a VARCHAR is left out.
    val named = v.filter(vd, 100L, List(FilterTerm(vd.cols(3), "<", "VARCHAR", List("M"))))
    asks(
      v.build(v.join("inner", vs, named, List(vs.cols.head -> named.cols.head), 100L))
    ) shouldBe Nil
    val w  = new FactsBuilder
    val ws = w.get("sales", Sales, 640000000L)
    val wd = w.get("days", Days, 6400L)
    val in =
      w.filter(wd, 100L, List(FilterTerm(wd.cols(3), "in", "VARCHAR", List("Monday", "Friday"))))
    asks(w.build(w.join("inner", ws, in, List(ws.cols.head -> in.cols.head), 100L)))
      .map(_.terms) shouldBe
      List(List(ReadTerm(GetColumn(1, "d_name"), "in", "VARCHAR", List("Monday", "Friday"))))

  it should "not ask on a condition that matches NULLs or casts its keys" in:
    def on(condition: Condition): PlanFacts =
      val b     = new FactsBuilder
      val sales = b.get("sales", Sales, 640000000L)
      val days  = b.get("days", Days, 6400L)
      val kept  = b.filter(days, 365L, List(year(days, 2000)))
      b.build(b.joinOn("inner", sales, kept, List(condition), 365L))
    // PlanFacts.check holds both keys to the condition's hash type: a cast key casts both.
    def condition(op: String, cast: Option[String]) =
      Condition(
        op,
        Some(FactKey.Col(0, cast)),
        Some(FactKey.Col(4, cast)),
        cast.orElse(Some("BIGINT")),
        Nil
      )
    asks(on(condition("=", None))).size shouldBe 1
    asks(on(condition("not_distinct", None))) shouldBe Nil
    asks(on(condition("=", Some("HUGEINT")))) shouldBe Nil

  it should "ask the largest facts first, at most eight" in:
    // Nine days joined to one sales, each kept by another year: nine asks on one column, eight kept.
    // Operators: 0 sales, then for each year y a get of days (3y - 2), its filter and its join.
    val b     = new FactsBuilder
    val sales = b.get("sales", Sales, 640000000L)
    val top   = (1 to 9).foldLeft(sales) { (below, y) =>
      val days = b.get("days", Days, 6400L)
      val kept = b.filter(days, 365L, List(year(days, 1990 + y)))
      b.join("inner", below, kept, List(sales.cols.head -> kept.cols.head), 365L)
    }
    val found = asks(b.build(top))
    found.size shouldBe KeyRanges.MaxAsks
    // One fact and one column: the asks in the order of their dimension's get, the ninth left out.
    found.map(a => (a.fact, a.join, a.key, a.terms)) shouldBe (1 to 8).toList.map { y =>
      val days = 3 * y - 2
      (
        0,
        days + 2,
        GetColumn(days, "d_day"),
        List(ReadTerm(GetColumn(days, "d_year"), "=", "INTEGER", List((1990 + y).toString)))
      )
    }
    // A second, smaller fact (its own filter keeps 32 of its 64 files) is asked after the first.
    val t     = new FactsBuilder
    val whole = t.get("sales", Sales, 640000000L)
    val half  = t.get(
      "sales",
      Sales,
      320000000L,
      filters = List(GetFilter("s_day", "<=", "BIGINT", List("3200")))
    )
    val pair  = t.join("inner", whole, half, List(whole.cols(1) -> half.cols(1)), 640000000L)
    val days  = t.get("days", Days, 6400L)
    val kept  = t.filter(days, 365L, List(year(days, 2000)))
    val first = t.join("inner", pair, kept, List(half.cols.head -> kept.cols.head), 365L)
    val days2 = t.get("days", Days, 6400L)
    val kept2 = t.filter(days2, 365L, List(year(days2, 2001)))
    val facts =
      t.build(t.join("inner", first, kept2, List(whole.cols.head -> kept2.cols.head), 365L))
    asks(facts).map(_.fact) shouldBe List(whole.op, half.op)

  it should "ask the statement's own facts first, a share's cover after them" in:
    // `n` blocks, each the sales of its own half (32 of the 64 files) joined to the days of one
    // year, put together by a union: n asks of the statement. One share covers them: the whole
    // sales (64 files, the largest fact) joined to the days of every year, one more ask.
    def shared(n: Int): (PlanFacts, List[Int]) =
      val b      = new FactsBuilder
      val blocks = (1 to n).toList.map { y =>
        val sales = b.get(
          "sales",
          Sales,
          320000000L,
          filters = List(GetFilter("s_day", "<=", "BIGINT", List("3200")))
        )
        val days = b.get("days", Days, 6400L)
        val kept = b.filter(days, 365L, List(year(days, 1990 + y)))
        val join = b.join("inner", sales, kept, List(sales.cols.head -> kept.cols.head), 36500L)
        sales.op -> b.aggregate(join, Nil, List(("count_star", None, false)), 1)
      }
      val root  = b.setOperation("union", all = true, blocks.map(_._2), n.toLong)
      val sales = b.get("sales", Sales, 640000000L)
      val days  = b.get("days", Days, 6400L)
      val kept  =
        b.filter(days, 2920L, List(FilterTerm(days.cols(1), ">=", "INTEGER", List("1991"))))
      val join      = b.join("inner", sales, kept, List(sales.cols.head -> kept.cols.head), 292000L)
      val cover     = b.aggregate(join, Nil, blocks.map(_ => ("count_star", None, false)), 1)
      val consumers = blocks.map(_._2).zipWithIndex.map { (block, i) =>
        val ref         = b.cteRef(0, cover)
        val (top, from) = b.compensation(ref, block, List(Some(ref.cols(i))))
        ShareConsumer(block.op, top.op, from)
      }
      (b.buildShared(root, List(Share(0, 0, cover.op, consumers))), blocks.map(_._1))
    // With room for every ask, the cover's is kept, after the statement's.
    val (seven, sevenFacts) = shared(KeyRanges.MaxAsks - 1)
    val roomy               = asks(seven)
    roomy.map(_.fact).take(KeyRanges.MaxAsks - 1) shouldBe sevenFacts
    roomy.map(a => seven.inStatement(a.fact)) shouldBe
      List.fill(KeyRanges.MaxAsks - 1)(true) :+ false
    // With as many statement asks as a read holds, every one is kept and the cover's is left out,
    // although its fact is the largest.
    val (eight, eightFacts) = shared(KeyRanges.MaxAsks)
    asks(eight).map(_.fact) shouldBe eightFacts

  // ---- guards: each shape below would change an answer if a rule admitted it ----

  /** sales JOIN (d2 JOIN d1 ON d2.d_week = d1.d_week WHERE d1.d_year = 1999) ON s_day = d2.d_day,
    * d1 row-filtered or masked as given, d2 under a filter of the year 2000 when `d2Term`.
    * Operators: 0 sales, 1 d2, (2 its filter), then d1, the join of the weeks, the restricting
    * join.
    */
  private def weeks(d1Filtered: Boolean, d1Masked: List[String], d2Term: Boolean): PlanFacts =
    val b     = new FactsBuilder
    val sales = b.get("sales", Sales, 640000000L)
    val d2    = b.get("days", Days, 6400L)
    val left  = if d2Term then b.filter(d2, 365L, List(year(d2, 2000))) else d2
    val d1    = b.get(
      "days",
      Days,
      365L,
      masked = d1Masked,
      filters = List(GetFilter("d_year", "=", "INTEGER", List("1999"))),
      rowFiltered = d1Filtered
    )
    val both = b.join("inner", left, d1, List(left.cols(2) -> d1.cols(2)), 2555L)
    b.build(b.join("inner", sales, both, List(sales.cols.head -> left.cols.head), 365L))

  it should "not climb into a get a row policy covers on the other side of a join" in:
    asks(weeks(false, Nil, false)).map(_.gets) shouldBe List(List(1, 2))
    // The climb stops below the join, where no term is left: no ask.
    asks(weeks(true, Nil, false)) shouldBe Nil
    // With a term of its own, d2 is read alone, never with d1.
    asks(weeks(true, Nil, true)).map(a => (a.fact, a.gets, a.equalities)) shouldBe
      List((0, List(1), Nil))

  it should "not climb a join whose condition reads a masked column" in:
    asks(weeks(false, List("d_week"), false)) shouldBe Nil
    asks(weeks(false, List("d_week"), true)).map(a => (a.fact, a.gets, a.equalities)) shouldBe
      List((0, List(1), Nil))

  it should "follow the fact up only the side of a join that keeps one row per fact row" in:
    // sales (operator 0) in `slot` of a `joinType` join with items, the days of 2000 restricting
    // it above. A join that outputs none of sales' columns (anti, mark and semi with sales in slot
    // 1, right_anti and right_semi with it in slot 0) feeds no restricting join in facts qod-node
    // describes: unchecked facts, so that only the rule on the way refuses them.
    def through(joinType: String, slot: Int): PlanFacts =
      val b     = new FactsBuilder
      val sales = b.get("sales", Sales, 640000000L)
      val items = b.get("items", Items, 1000000L)
      val below =
        if slot == 0 then
          b.join(joinType, sales, items, List(sales.cols(1) -> items.cols.head), 640000000L)
        else b.join(joinType, items, sales, List(items.cols.head -> sales.cols(1)), 640000000L)
      val days = b.get("days", Days, 6400L)
      val kept = b.filter(days, 365L, List(year(days, 2000)))
      b.unchecked(b.join("inner", below, kept, List(sales.cols.head -> kept.cols.head), 36500000L))
    val keeps = List(
      "inner"      -> Set(0, 1),
      "left"       -> Set(0),
      "right"      -> Set(1),
      "semi"       -> Set(0),
      "anti"       -> Set(0),
      "mark"       -> Set(0),
      "right_semi" -> Set(1),
      "right_anti" -> Set(1),
      "full"       -> Set.empty[Int]
    )
    for (joinType, slots) <- keeps; slot <- List(0, 1) do
      withClue(s"$joinType, sales in slot $slot: ")(
        asks(through(joinType, slot)).map(_.fact) shouldBe (if slots(slot) then List(0) else Nil)
      )

  it should "not follow the fact up a window or a top-n, which read every fact row" in:
    def over(step: (FactsBuilder, Node) => Node): PlanFacts =
      val b     = new FactsBuilder
      val sales = b.get("sales", Sales, 640000000L)
      val above = step(b, sales)
      val days  = b.get("days", Days, 6400L)
      val kept  = b.filter(days, 365L, List(year(days, 2000)))
      b.build(b.join("inner", above, kept, List(above.cols.head -> kept.cols.head), 365L))
    asks(over((b, s) => b.projection(s, s.cols))).map(_.fact) shouldBe List(0)
    asks(over((b, s) => b.window(s, List(List(s.cols(1)))))) shouldBe Nil
    asks(over((b, s) => b.topN(s, List(s.cols(2)), 1000L))) shouldBe Nil

  it should "not ask through a CTE reference, on the fact's side or the dimension's" in:
    // The reference's columns name the definition's get (qod-node writes no such source; the
    // check admits one), but the definition runs under the materialized CTE, never under the
    // restricting join.
    val f     = new FactsBuilder
    val sales = f.get("sales", Sales, 640000000L)
    val ref   = f.cteRef(0, sales, sourced = true)
    val days  = f.get("days", Days, 6400L)
    val kept  = f.filter(days, 365L, List(year(days, 2000)))
    val join  = f.join("inner", ref, kept, List(ref.cols.head -> kept.cols.head), 36500000L)
    asks(f.build(f.materializedCte(0, sales, join))) shouldBe Nil
    val d      = new FactsBuilder
    val ddays  = d.get("days", Days, 6400L)
    val dkept  = d.filter(ddays, 365L, List(year(ddays, 2000)))
    val dsales = d.get("sales", Sales, 640000000L)
    val dref   = d.cteRef(0, dkept, sourced = true)
    val djoin  = d.join("inner", dsales, dref, List(dsales.cols.head -> dref.cols.head), 36500000L)
    asks(d.build(d.materializedCte(0, dkept, djoin))) shouldBe Nil

  /** `facts` with operator `op`'s output columns sourced as its first child's, position by
    * position: lineage qod-node never writes through a set operation, so that only the rule on the
    * way refuses it.
    */
  private def sourcedThrough(facts: PlanFacts, op: Int): PlanFacts =
    val o    = facts.op(op)
    val cols = o.output.zip(facts.op(o.children.head).output).foldLeft(facts.columns) {
      case (cols, (c, from)) => cols.updated(c, cols(c).copy(source = cols(from).source))
    }
    facts.copy(columns = cols)

  private def relabeled(facts: PlanFacts, op: Int, body: OpBody): PlanFacts =
    facts.copy(operators = facts.operators.updated(op, facts.op(op).copy(body = body)))

  it should "not follow the fact up a set operation" in:
    // Operators: 0 and 1 sales, 2 the set operation, 3 days, 4 its filter, 5 the join.
    def built(setOp: String, all: Boolean): PlanFacts =
      val b    = new FactsBuilder
      val s1   = b.get("sales", Sales, 640000000L)
      val s2   = b.get("sales", Sales, 640000000L)
      val both = b.setOperation(setOp, all, List(s1, s2), 1280000000L)
      val days = b.get("days", Days, 6400L)
      val kept = b.filter(days, 365L, List(year(days, 2000)))
      b.build(b.join("inner", both, kept, List(both.cols.head -> kept.cols.head), 365L))
    for (setOp, all) <- List(
        ("union", true),
        ("union", false),
        ("except", false),
        ("intersect", false)
      )
    do
      withClue(s"$setOp${if all then " all" else ""}: ") {
        // As qod-node describes it: the set operation's columns are new, the key's lineage ends.
        asks(built(setOp, all)) shouldBe Nil
        // Its columns sourced as its first input's: the rule on the fact's way refuses it.
        asks(sourcedThrough(built(setOp, all), 2)) shouldBe Nil
        asks(relabeled(sourcedThrough(built(setOp, all), 2), 2, OpBody.Projection))
          .map(_.fact) shouldBe List(0)
      }

  it should "not read a dimension through a set operation, below or above the subtree it reads" in:
    // Operators: 0 sales, 1 days, 2 its filter (2000), 3 days, 4 its filter (2001), 5 the set
    // operation, 6 the join.
    def built(setOp: String, all: Boolean): PlanFacts =
      val b     = new FactsBuilder
      val sales = b.get("sales", Sales, 640000000L)
      val d1    = b.get("days", Days, 6400L)
      val k1    = b.filter(d1, 365L, List(year(d1, 2000)))
      val d2    = b.get("days", Days, 6400L)
      val k2    = b.filter(d2, 365L, List(year(d2, 2001)))
      val both  = b.setOperation(setOp, all, List(k1, k2), 730L)
      b.build(b.join("inner", sales, both, List(sales.cols.head -> both.cols.head), 730L))
    for (setOp, all) <- List(
        ("union", true),
        ("union", false),
        ("except", false),
        ("intersect", false)
      )
    do
      withClue(s"$setOp${if all then " all" else ""}: ") {
        asks(built(setOp, all)) shouldBe Nil
        // Sourced as the days of 2000: the read climbs to their filter, then the rule on the way
        // up to the join refuses the set operation above it.
        asks(sourcedThrough(built(setOp, all), 5)) shouldBe Nil
        asks(relabeled(sourcedThrough(built(setOp, all), 5), 5, OpBody.Projection))
          .map(a => (a.fact, a.gets)) shouldBe List((0, List(1)))
      }

  "KeyRanges.byFact" should "intersect the ranges of one fact column and leave out asks with no answer" in:
    def within(lo: Int, hi: Int) =
      KeyRange.Within(Bound(BigDecimal(lo), lo.toString), Bound(BigDecimal(hi), hi.toString))
    val ask = asks(joined()).head
    val two = List(ask, ask.copy(key = GetColumn(9, "d_day")))
    KeyRanges.byFact(two, Map(0 -> within(10, 50), 1 -> within(30, 80))) shouldBe
      Map(0 -> List(ColumnRange(SDay, Int64, within(30, 50))))
    KeyRanges.byFact(two, Map(0 -> within(10, 20), 1 -> within(30, 80))) shouldBe
      Map(0 -> List(ColumnRange(SDay, Int64, KeyRange.NoKeys)))
    KeyRanges.byFact(two, Map(0 -> KeyRange.NoKeys, 1 -> within(30, 80))) shouldBe
      Map(0 -> List(ColumnRange(SDay, Int64, KeyRange.NoKeys)))
    KeyRanges.byFact(two, Map(1 -> within(30, 80))) shouldBe
      Map(0 -> List(ColumnRange(SDay, Int64, within(30, 80))))
    KeyRanges.byFact(two, Map.empty) shouldBe Map.empty
    KeyRanges.intersect(within(1, 5), within(5, 9)) shouldBe within(5, 5)

  "KeyRanges.keepsOf" should "keep a fact's reads to its range, or to no row" in:
    val sDay  = CatalogColumn(100, "s_day", "int64")
    val int64 = SplitType.of("int64").get
    val range = KeyRange.Within(Bound(BigDecimal(1001), "1001"), Bound(BigDecimal(1365), "1365"))
    KeyRanges.keepsOf(Map(0 -> List(ColumnRange(sDay, int64, range)))) shouldBe
      Map(0 -> List(KeepSpec("s_day", "BIGINT", Some("1001"), Some("1365"))))
    KeyRanges.keepsOf(Map(3 -> List(ColumnRange(sDay, int64, KeyRange.NoKeys)))) shouldBe
      Map(3 -> List(KeepSpec("s_day", "BIGINT", None, None)))
    KeyRanges.keepsOf(Map.empty) shouldBe Map.empty
