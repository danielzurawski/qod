package ai.starlake.quack.split.engine

import ai.starlake.quack.split.*

/** What the key range specs share: a catalog whose fact `sales` (64 files of 256 MiB, 16 GiB) is
  * written in `s_day` order, file i holding the days i * 100 + 1 to (i + 1) * 100; a small `days`
  * dimension (1 MiB), `items` (8 MiB), `big_dim` (256 MiB, past the 64 MiB dimension bound) and
  * `scattered` (16 GiB, every file holding every day, so no day range prunes a file).
  */
object KeyRangeFixture:

  private val Mib = 1024L * 1024

  val Catalog: FakeCatalog = new FakeCatalog(
    List(
      FakeCatalog.Table(
        "sales",
        640000000L,
        64,
        256 * Mib,
        List(
          "s_day"    -> "int64",
          "s_item"   -> "int64",
          "s_amount" -> "decimal(15,2)",
          "s_order"  -> "int64"
        ),
        Some("s_day"),
        6400L
      ),
      FakeCatalog.Table(
        "days",
        6400L,
        1,
        Mib,
        List("d_day" -> "int64", "d_year" -> "int32", "d_week" -> "int32", "d_name" -> "varchar"),
        None,
        0L
      ),
      FakeCatalog.Table(
        "items",
        1000000L,
        1,
        8 * Mib,
        List("i_item" -> "int64", "i_color" -> "varchar"),
        None,
        0L
      ),
      FakeCatalog.Table(
        "big_dim",
        100000000L,
        4,
        64 * Mib,
        List("b_day" -> "int64", "b_flag" -> "int32"),
        None,
        0L
      ),
      FakeCatalog.Table(
        "scattered",
        640000000L,
        64,
        256 * Mib,
        List("x_day" -> "int64", "x_item" -> "int64"),
        None,
        0L
      )
    )
  )

  /** The columns each get reads, as the facts type them. */
  val Sales: List[(String, String)] =
    List(
      "s_day"    -> "BIGINT",
      "s_item"   -> "BIGINT",
      "s_amount" -> "DECIMAL(15,2)",
      "s_order"  -> "BIGINT"
    )
  val Days: List[(String, String)] =
    List("d_day" -> "BIGINT", "d_year" -> "INTEGER", "d_week" -> "INTEGER", "d_name" -> "VARCHAR")
  val Items: List[(String, String)]     = List("i_item" -> "BIGINT", "i_color" -> "VARCHAR")
  val Big: List[(String, String)]       = List("b_day" -> "BIGINT", "b_flag" -> "INTEGER")
  val Scattered: List[(String, String)] = List("x_day" -> "BIGINT", "x_item" -> "BIGINT")

  val Settings: EngineSettings = EngineSettings.Default

  /** The term `d_year = <year>` of a filter over a get of `days`. */
  def year(days: Node, year: Int): FilterTerm =
    FilterTerm(days.cols(1), "=", "INTEGER", List(year.toString))

  def measure(facts: PlanFacts, settings: EngineSettings = Settings): Leaves =
    Leaves.measure(facts, Catalog, "memory", 1L, 8, settings).fold(e => sys.error(e), identity)

  def asks(facts: PlanFacts, settings: EngineSettings = Settings): List[KeyAsk] =
    KeyRanges.asks(facts, measure(facts, settings), Catalog, 8, settings)

  /** `sales JOIN days ON s_day = d_day WHERE d_year = 2000 GROUP BY s_item`, the year in a filter
    * operator above `days` (as DuckDB keeps a sparse IN), or with `joinType` and the sales side
    * where `salesFirst` puts it. Operators: 0 sales, 1 days, 2 filter, 3 the join, 4 the aggregate.
    */
  def joined(joinType: String = "inner", salesFirst: Boolean = true): PlanFacts =
    val b     = new FactsBuilder
    val sales = b.get("sales", Sales, 640000000L)
    val days  = b.get("days", Days, 6400L)
    val kept  = b.filter(days, 365L, List(year(days, 2000)))
    val join  =
      if salesFirst then
        b.join(joinType, sales, kept, List(sales.cols.head -> kept.cols.head), 36500000L)
      else b.join(joinType, kept, sales, List(kept.cols.head -> sales.cols.head), 36500000L)
    b.build(b.aggregate(join, List(join.cols.head), List(("count_star", None, false)), 1000L))
