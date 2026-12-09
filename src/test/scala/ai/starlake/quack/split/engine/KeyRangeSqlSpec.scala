package ai.starlake.quack.split.engine

import ai.starlake.quack.edge.adapter.EngineCell
import ai.starlake.quack.split.*
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.nio.file.Files
import java.sql.{Connection, DriverManager}

/** The key range read's text, run on an in-process DuckDB, and how its answer is read. */
class KeyRangeSqlSpec extends AnyFlatSpec with Matchers:
  import KeyRangeFixture.*
  import KeyRangeSql.Naming

  private val Int64 = SplitType.of("int64").get

  private def climbed(catalog: String = "memory"): PlanFacts =
    val b     = new FactsBuilder
    val sales = b.get("sales", Sales, 640000000L, catalog = catalog)
    val d2    = b.get("days", Days, 6400L, catalog = catalog)
    val d1    = b.get(
      "days",
      Days,
      365L,
      catalog = catalog,
      filters = List(GetFilter("d_year", "=", "INTEGER", List("1999")))
    )
    val weeks = b.join("inner", d2, d1, List(d2.cols(2) -> d1.cols(2)), 2555L)
    b.build(b.join("inner", sales, weeks, List(sales.cols.head -> d2.cols.head), 365L))

  private val ClimbedAsk = KeyAsk(
    0,
    CatalogColumn(100, "s_day", "int64"),
    Int64,
    4,
    GetColumn(1, "d_day"),
    List(1, 2),
    List(GetColumn(1, "d_week") -> GetColumn(2, "d_week")),
    List(ReadTerm(GetColumn(2, "d_year"), "=", "INTEGER", List("1999")))
  )

  "KeyRangeSql.render" should "pin every table of a read to the snapshot, the alias before AT" in:
    KeyRangeSql.render(climbed(), List(ClimbedAsk), Naming.Pinned(42L)) shouldBe Some(
      List(ClimbedAsk) ->
        ("SELECT 0 AS ask, CAST(system.main.min(t1.\"d_day\") AS VARCHAR) AS lo, " +
          "CAST(system.main.max(t1.\"d_day\") AS VARCHAR) AS hi, " +
          "system.main.count(t1.\"d_day\") AS n FROM \"memory\".\"main\".\"days\" AS t1 AT (VERSION => 42), " +
          "\"memory\".\"main\".\"days\" AS t2 AT (VERSION => 42) " +
          "WHERE t1.\"d_week\" = t2.\"d_week\" AND t2.\"d_year\" = CAST('1999' AS INTEGER)")
    )

  it should "quote a pinned table's catalog, schema and name, each quote doubled" in:
    val ask = ClimbedAsk.copy(
      gets = List(1),
      equalities = Nil,
      terms = List(ReadTerm(GetColumn(1, "d_year"), "=", "INTEGER", List("1999")))
    )
    val text = KeyRangeSql.select(climbed("la\"ke"), ask, 3, Naming.Pinned(7L)).get
    text should include("FROM \"la\"\"ke\".\"main\".\"days\" AS t1 AT (VERSION => 7) WHERE")
    text should startWith("SELECT 3 AS ask, ")

  it should "name tables by their bare names when plain, and join several asks by UNION ALL" in:
    val second = ClimbedAsk.copy(
      gets = List(1),
      equalities = Nil,
      terms = List(ReadTerm(GetColumn(1, "d_name"), "in", "VARCHAR", List("Monday", "O'Brien")))
    )
    val (kept, text) = KeyRangeSql.render(climbed(), List(ClimbedAsk, second), Naming.Plain).get
    kept shouldBe List(ClimbedAsk, second)
    text shouldBe
      "SELECT 0 AS ask, CAST(system.main.min(t1.\"d_day\") AS VARCHAR) AS lo, " +
      "CAST(system.main.max(t1.\"d_day\") AS VARCHAR) AS hi, " +
      "system.main.count(t1.\"d_day\") AS n FROM \"days\" AS t1, \"days\" AS t2 " +
      "WHERE t1.\"d_week\" = t2.\"d_week\" AND t2.\"d_year\" = CAST('1999' AS INTEGER)" +
      KeyRangeSql.Union +
      "SELECT 1 AS ask, CAST(system.main.min(t1.\"d_day\") AS VARCHAR) AS lo, " +
      "CAST(system.main.max(t1.\"d_day\") AS VARCHAR) AS hi, " +
      "system.main.count(t1.\"d_day\") AS n FROM \"days\" AS t1 " +
      "WHERE t1.\"d_name\" IN (CAST('Monday' AS VARCHAR), CAST('O''Brien' AS VARCHAR))"

  it should "write no term it cannot, nor name a get the ask does not read" in:
    val unreadable =
      ClimbedAsk.copy(terms = List(ReadTerm(GetColumn(2, "d_name"), "<", "VARCHAR", List("M"))))
    KeyRangeSql.select(climbed(), unreadable, 0, Naming.Plain) shouldBe None
    val nul = ClimbedAsk.copy(terms =
      List(ReadTerm(GetColumn(2, "d_name"), "=", "VARCHAR", List("a\u0000b")))
    )
    KeyRangeSql.select(climbed(), nul, 0, Naming.Plain) shouldBe None
    val badType = ClimbedAsk.copy(terms =
      List(ReadTerm(GetColumn(2, "d_year"), "=", "INTEGER); DROP", List("1")))
    )
    KeyRangeSql.select(climbed(), badType, 0, Naming.Plain) shouldBe None
    val outside =
      ClimbedAsk.copy(terms = List(ReadTerm(GetColumn(7, "d_year"), "=", "INTEGER", List("1"))))
    KeyRangeSql.select(climbed(), outside, 0, Naming.Plain) shouldBe None
    val notAGet = ClimbedAsk.copy(gets = List(1, 3))
    KeyRangeSql.select(climbed(), notAGet, 0, Naming.Plain) shouldBe None

  it should "keep the asks that fit in 64 KiB, and none when the first does not" in:
    val wide = ClimbedAsk.copy(
      gets = List(1),
      equalities = Nil,
      terms = List(
        ReadTerm(GetColumn(1, "d_name"), "in", "VARCHAR", List.tabulate(1000)(i => "x" * 60 + i))
      )
    )
    val (kept, text) = KeyRangeSql.render(climbed(), List(ClimbedAsk, wide), Naming.Plain).get
    kept shouldBe List(ClimbedAsk)
    text should not include "UNION ALL"
    KeyRangeSql.render(climbed(), List(wide), Naming.Plain) shouldBe None
    KeyRangeSql.render(climbed(), Nil, Naming.Plain) shouldBe None

  it should "quote identifiers and text so that DuckDB reads them back as written" in:
    val b     = new FactsBuilder
    val big   = b.get("sales", Sales, 640000000L)
    val odd   = b.get("we\"ird", List("k" -> "BIGINT", "it's" -> "VARCHAR"), 10L)
    val facts = b.build(b.join("inner", big, odd, List(big.cols.head -> odd.cols.head), 10L))
    val ask   = KeyAsk(
      0,
      CatalogColumn(100, "s_day", "int64"),
      Int64,
      2,
      GetColumn(1, "k"),
      List(1),
      Nil,
      List(ReadTerm(GetColumn(1, "it's"), "in", "VARCHAR", List("O'Brien", "x\"y", "a\\b")))
    )
    val (_, text) = KeyRangeSql.render(facts, List(ask), Naming.Plain).get
    inMemory { conn =>
      exec(conn, "CREATE TABLE \"we\"\"ird\" (k BIGINT, \"it's\" VARCHAR)")
      exec(
        conn,
        "INSERT INTO \"we\"\"ird\" VALUES (5, 'O''Brien'), (9, 'x\"y'), (7, 'a\\b'), (1, 'other'), (99, NULL)"
      )
      KeyRangeSql.read(rowsOf(conn, text), List(ask)) shouldBe
        Map(0 -> KeyRange.Within(Bound(BigDecimal(5), "5"), Bound(BigDecimal(9), "9")))
    }

  it should "answer each ask's range, or no keys, as DuckDB computes them" in:
    val second = ClimbedAsk.copy(
      gets = List(1),
      equalities = Nil,
      terms = List(ReadTerm(GetColumn(1, "d_year"), "=", "INTEGER", List("1800")))
    )
    val (kept, text) = KeyRangeSql.render(climbed(), List(ClimbedAsk, second), Naming.Plain).get
    inMemory { conn =>
      exec(conn, "CREATE TABLE days (d_day BIGINT, d_year INTEGER, d_week INTEGER, d_name VARCHAR)")
      // Weeks 10 and 11 hold days of 1999; week 11 also days of 2000 (ids 20 and 21).
      exec(
        conn,
        "INSERT INTO days VALUES (10, 1999, 10, 'a'), (11, 1999, 10, 'b'), (12, 1999, 11, 'c'), " +
          "(20, 2000, 11, 'd'), (21, 2000, 11, 'e'), (30, 2000, 12, 'f')"
      )
      KeyRangeSql.read(rowsOf(conn, text), kept) shouldBe Map(
        0 -> KeyRange.Within(Bound(BigDecimal(10), "10"), Bound(BigDecimal(21), "21")),
        1 -> KeyRange.NoKeys
      )
    }

  it should "call the built-in aggregates where macros of the default catalog shadow them" in:
    val (kept, text) = KeyRangeSql.render(climbed(), List(ClimbedAsk), Naming.Plain).get
    inMemory { conn =>
      exec(conn, "CREATE TABLE days (d_day BIGINT, d_year INTEGER, d_week INTEGER, d_name VARCHAR)")
      exec(
        conn,
        "INSERT INTO days VALUES (10, 1999, 10, 'a'), (11, 1999, 10, 'b'), (12, 1999, 11, 'c'), " +
          "(20, 2000, 11, 'd'), (21, 2000, 11, 'e'), (30, 2000, 12, 'f')"
      )
      // A superuser's macros in the session's default catalog: each still aggregates, but answers
      // a range narrower than the keys and a wrong count.
      exec(conn, "CREATE MACRO min(x) AS system.main.min(x) + 1")
      exec(conn, "CREATE MACRO max(x) AS system.main.max(x) - 1")
      exec(conn, "CREATE MACRO count(x) AS system.main.count(x) + 100")
      // The unqualified calls are shadowed in this connection.
      rowsOf(
        conn,
        "SELECT CAST(min(d_day) AS VARCHAR), CAST(max(d_day) AS VARCHAR), count(d_day) FROM days"
      ) shouldBe List(List(EngineCell.Text("11"), EngineCell.Text("29"), EngineCell.Num(106L)))
      KeyRangeSql.read(rowsOf(conn, text), kept) shouldBe
        Map(0 -> KeyRange.Within(Bound(BigDecimal(10), "10"), Bound(BigDecimal(21), "21")))
    }

  it should "read a DuckLake table as it was at the pinned snapshot" in:
    val dir = Files.createTempDirectory("qod-key-ranges")
    inMemory { conn =>
      assume(
        scala.util.Try(exec(conn, "LOAD ducklake")).isSuccess,
        "the ducklake extension is installed for the in-process DuckDB"
      )
      exec(
        conn,
        s"ATTACH 'ducklake:${dir.resolve("meta.ducklake")}' AS lake (DATA_PATH '${dir.resolve("data")}/')"
      )
      exec(
        conn,
        "CREATE TABLE lake.main.days (d_day BIGINT, d_year INTEGER, d_week INTEGER, d_name VARCHAR)"
      )
      exec(conn, "INSERT INTO lake.main.days VALUES (10, 1999, 10, 'a'), (12, 1999, 11, 'c')")
      val pinned = rowsOf(conn, "SELECT max(snapshot_id) FROM ducklake_snapshots('lake')") match
        case List(List(EngineCell.Num(id))) => id
        case other                          => fail(s"no snapshot: $other")
      exec(conn, "INSERT INTO lake.main.days VALUES (5, 1999, 10, 'z'), (40, 1999, 11, 'y')")
      val ask = ClimbedAsk.copy(
        gets = List(1),
        equalities = Nil,
        terms = List(ReadTerm(GetColumn(1, "d_year"), "=", "INTEGER", List("1999")))
      )
      val (_, at)  = KeyRangeSql.render(climbed("lake"), List(ask), Naming.Pinned(pinned)).get
      val (_, now) = KeyRangeSql.render(climbed("lake"), List(ask), Naming.Pinned(pinned + 1)).get
      KeyRangeSql.read(rowsOf(conn, at), List(ask)) shouldBe
        Map(0 -> KeyRange.Within(Bound(BigDecimal(10), "10"), Bound(BigDecimal(12), "12")))
      KeyRangeSql.read(rowsOf(conn, now), List(ask)) shouldBe
        Map(0 -> KeyRange.Within(Bound(BigDecimal(5), "5"), Bound(BigDecimal(40), "40")))
    }

  /** Facts of one fact `facts` (its key `key` of `keyType`) joined to one dimension `dim` (columns
    * `dimColumns`, the first its key), and one ask per term list of `terms`, each reading the
    * dimension alone.
    */
  private def oneDimension(
      keyType: String,
      dimColumns: List[(String, String)],
      terms: List[List[ReadTerm]]
  ): (PlanFacts, List[KeyAsk]) =
    val b     = new FactsBuilder
    val fact  = b.get("facts", List("key" -> keyType.toUpperCase), 640000000L)
    val dim   = b.get("dim", dimColumns, 1000L)
    val facts = b.build(b.join("inner", fact, dim, List(fact.cols.head -> dim.cols.head), 1000L))
    val asks  = terms.map(t =>
      KeyAsk(
        0,
        CatalogColumn(100, "key", keyType),
        SplitType.of(keyType).get,
        2,
        GetColumn(1, dimColumns.head._1),
        List(1),
        Nil,
        t
      )
    )
    (facts, asks)

  it should "read a DATE key as DuckDB writes it, and no range from a date before the common era" in:
    val (facts, asks) = oneDimension(
      "date",
      List("d_date" -> "DATE", "d_year" -> "INTEGER"),
      List(
        List(ReadTerm(GetColumn(1, "d_year"), "=", "INTEGER", List("2000"))),
        List(ReadTerm(GetColumn(1, "d_year"), "=", "INTEGER", List("-43")))
      )
    )
    val (kept, text) = KeyRangeSql.render(facts, asks, Naming.Plain).get
    kept shouldBe asks
    inMemory { conn =>
      exec(conn, "CREATE TABLE dim (d_date DATE, d_year INTEGER)")
      exec(
        conn,
        "INSERT INTO dim VALUES (DATE '2000-01-01', 2000), (DATE '2000-12-31', 2000), " +
          "(DATE '1999-06-01', 1999), (DATE '0044-03-15 (BC)', -43), (DATE '0010-01-01', -43)"
      )
      // DuckDB writes the date before the common era with its era: no key of the fact's type, so
      // that ask reads no range (and the run keeps every row), never one cut at a wrong day.
      rowsOf(conn, text).map(_.take(3)) shouldBe List(
        List(EngineCell.Num(0L), EngineCell.Text("2000-01-01"), EngineCell.Text("2000-12-31")),
        List(EngineCell.Num(1L), EngineCell.Text("0044-03-15 (BC)"), EngineCell.Text("0010-01-01"))
      )
      KeyRangeSql.read(rowsOf(conn, text), kept) shouldBe Map(
        0 -> KeyRange.Within(
          Bound(BigDecimal(java.time.LocalDate.parse("2000-01-01").toEpochDay), "2000-01-01"),
          Bound(BigDecimal(java.time.LocalDate.parse("2000-12-31").toEpochDay), "2000-12-31")
        )
      )
    }

  it should "read a DECIMAL(7,2) key as DuckDB writes it, negative bounds included" in:
    val (facts, asks) = oneDimension(
      "decimal(7,2)",
      List("p_price" -> "DECIMAL(7,2)", "p_band" -> "VARCHAR"),
      List(List(ReadTerm(GetColumn(1, "p_band"), "=", "VARCHAR", List("a"))))
    )
    val (kept, text) = KeyRangeSql.render(facts, asks, Naming.Plain).get
    inMemory { conn =>
      exec(conn, "CREATE TABLE dim (p_price DECIMAL(7,2), p_band VARCHAR)")
      exec(
        conn,
        "INSERT INTO dim VALUES (12.50, 'a'), (99999.99, 'a'), (-3.25, 'a'), (50000.00, 'b')"
      )
      KeyRangeSql.read(rowsOf(conn, text), kept) shouldBe Map(
        0 -> KeyRange.Within(
          Bound(BigDecimal("-3.25"), "-3.25"),
          Bound(BigDecimal("99999.99"), "99999.99")
        )
      )
    }

  "KeyRangeSql.read" should "read a range, no keys, and nothing of a row it cannot read" in:
    def row(i: Long, lo: EngineCell, hi: EngineCell, n: Long) =
      List(EngineCell.Num(i), lo, hi, EngineCell.Num(n))
    val asks = List(ClimbedAsk, ClimbedAsk, ClimbedAsk, ClimbedAsk)
    val t    = EngineCell.Text(_)
    KeyRangeSql.read(
      List(
        row(0, t("3"), t("9"), 4),
        row(1, EngineCell.Null, EngineCell.Null, 0),
        row(2, t("9"), t("3"), 4),
        row(3, t("x"), t("9"), 4),
        row(7, t("1"), t("2"), 1)
      ),
      asks
    ) shouldBe Map(
      0 -> KeyRange.Within(Bound(BigDecimal(3), "3"), Bound(BigDecimal(9), "9")),
      1 -> KeyRange.NoKeys
    )
    // An index answered twice is not read at all.
    KeyRangeSql.read(
      List(row(0, t("3"), t("9"), 4), row(0, t("1"), t("2"), 1)),
      asks
    ) shouldBe Map.empty
    KeyRangeSql.read(List(List(EngineCell.Other("Utf8"))), asks) shouldBe Map.empty
    KeyRangeSql.read(List(row(0, t("3"), EngineCell.Null, 4)), asks) shouldBe Map.empty

  private def inMemory(test: Connection => Any): Unit =
    val conn = DriverManager.getConnection("jdbc:duckdb:")
    try test(conn)
    finally conn.close()

  private def exec(conn: Connection, sql: String): Unit =
    val st = conn.createStatement()
    try st.execute(sql)
    finally st.close()

  /** The rows of `sql` as the engine reads them: integers as Num, text as Text, NULL as Null. */
  private def rowsOf(conn: Connection, sql: String): List[List[EngineCell]] =
    val st = conn.createStatement()
    try
      val rs    = st.executeQuery(sql)
      val width = rs.getMetaData.getColumnCount
      val rows  = List.newBuilder[List[EngineCell]]
      while rs.next() do
        rows += (1 to width).toList.map { c =>
          rs.getObject(c) match
            case null                => EngineCell.Null
            case n: java.lang.Number => EngineCell.Num(n.longValue)
            case s: String           => EngineCell.Text(s)
            case other               => EngineCell.Other(other.getClass.getSimpleName)
        }
      rows.result()
    finally st.close()
