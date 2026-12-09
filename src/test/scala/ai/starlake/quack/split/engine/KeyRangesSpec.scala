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
    val b     = new FactsBuilder
    val sales = b.get("sales", Sales, 640000000L)
    val top   = (1 to 9).foldLeft(sales) { (below, y) =>
      val days = b.get("days", Days, 6400L)
      val kept = b.filter(days, 365L, List(year(days, 1990 + y)))
      b.join("inner", below, kept, List(sales.cols.head -> kept.cols.head), 365L)
    }
    val found = asks(b.build(top))
    found.size shouldBe KeyRanges.MaxAsks
    found.map(_.key.op) shouldBe found.map(_.key.op).sorted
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
