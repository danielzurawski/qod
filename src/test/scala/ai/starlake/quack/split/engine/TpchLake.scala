package ai.starlake.quack.split.engine

import ai.starlake.quack.ondemand.CatalogPgSecret
import ai.starlake.quack.ondemand.state.testkit.TestPostgres

import java.nio.file.{Files, Path, Paths}
import java.sql.{Connection, DriverManager}

/** TPC-H on DuckLake, laid out so the engine can cut it: each large table written as several files
  * by ranges of its key, each file sorted by the key and the table `SORTED BY` it, so the catalog
  * holds disjoint key ranges per file. The planner cuts only on file statistics, and a table
  * written by one statement is one file, which it cannot cut. One layout for every test that needs
  * TPC-H on DuckLake: the recorded catalog ([[TpchLakeRecordingSpec]]), the end to end
  * (`EngineTpchE2ESpec`) and the benchmark (`EngineBenchmarkSpec`).
  */
object TpchLake:

  /** One table: its key, how many files it is written as and its key's largest value at scale
    * factor 1 (TPC-H keys run from 1; `o_orderkey` is sparse up to 6,000,000).
    */
  final case class Layout(table: String, key: String, files: Int, keysAtSf1: Long)

  val Tables: List[Layout] = List(
    Layout("lineitem", "l_orderkey", 16, 6000000L),
    Layout("orders", "o_orderkey", 16, 6000000L),
    Layout("partsupp", "ps_partkey", 8, 200000L),
    Layout("part", "p_partkey", 8, 200000L),
    Layout("customer", "c_custkey", 8, 150000L),
    Layout("supplier", "s_suppkey", 4, 10000L),
    Layout("nation", "n_nationkey", 1, 25L),
    Layout("region", "r_regionkey", 1, 5L)
  )

  /** The 22 query names, `q01` to `q22`. */
  val Queries: List[String] = (1 to 22).map(i => f"q$i%02d").toList

  /** The 22 TPC-H texts of DuckDB v2.0.1, as qod-node's golden test reads them. */
  val QueryDir: Path = Paths.get("native/qod-node/tests/golden/plan-facts")

  def query(name: String): String = Files.readString(QueryDir.resolve(s"$name.sql"))

  /** Statements over TPC-H's tables that the engine's earlier corpus covered (plan E's correctness
    * corpus, rewritten over TPC-H) and the GROUP BY shapes whose groups DuckDB cannot count on
    * DuckLake: an expression, a text column, a truncated date, and two nearly unique keys (a pair
    * of integer columns, and a text column, whose groups DuckDB cannot count).
    */
  val Shapes: List[(String, String)] = List(
    "count"      -> "SELECT count(*) FROM lineitem",
    "aggregates" -> ("SELECT sum(l_quantity), min(l_discount), max(l_shipdate), " +
      "avg(l_extendedprice), count(l_comment) FROM lineitem"),
    "having" -> ("SELECT l_suppkey, sum(l_quantity) AS s FROM lineitem " +
      "GROUP BY l_suppkey HAVING sum(l_quantity) > 3000 ORDER BY l_suppkey"),
    "top_n" -> ("SELECT o_custkey, sum(o_totalprice) AS t FROM orders " +
      "GROUP BY o_custkey ORDER BY t DESC, o_custkey LIMIT 3"),
    "rows_limit" -> ("SELECT l_orderkey, l_linenumber FROM lineitem WHERE l_orderkey % 1000 = 3 " +
      "ORDER BY l_orderkey, l_linenumber LIMIT 100"),
    "rows"       -> "SELECT l_orderkey, l_partkey FROM lineitem WHERE l_orderkey % 1000 = 3",
    "join_small" -> ("SELECT n_name, count(*) FROM customer JOIN nation " +
      "ON c_nationkey = n_nationkey GROUP BY n_name"),
    "join_large" -> ("SELECT o_orderpriority, count(*), sum(l_quantity) FROM orders " +
      "JOIN lineitem ON o_orderkey = l_orderkey GROUP BY o_orderpriority"),
    "left_join" -> ("SELECT c_mktsegment, count(o_orderkey) FROM customer " +
      "LEFT JOIN orders ON c_custkey = o_custkey GROUP BY c_mktsegment"),
    "semi_join" -> ("SELECT count(*) FROM lineitem " +
      "WHERE l_partkey IN (SELECT p_partkey FROM part WHERE p_size = 7)"),
    "modulo_groups" -> ("SELECT l_orderkey % 7 AS m, count(*), sum(l_quantity) FROM lineitem " +
      "GROUP BY l_orderkey % 7"),
    "text_groups"  -> "SELECT l_shipmode, count(*) FROM lineitem GROUP BY l_shipmode",
    "month_groups" -> ("SELECT date_trunc('month', l_shipdate) AS m, count(*), " +
      "sum(l_extendedprice) FROM lineitem GROUP BY date_trunc('month', l_shipdate)"),
    "unique_groups" -> ("SELECT l_orderkey, l_linenumber, sum(l_quantity) FROM lineitem " +
      "GROUP BY l_orderkey, l_linenumber"),
    "unique_text" -> "SELECT l_comment, count(*) FROM lineitem GROUP BY l_comment"
  )

  /** The statements that copy the tables of `CALL dbgen` (in `source`, the connection's own
    * `memory.main` by default) into `lake.schema`, each large table by [[Layout.files]] ranges of
    * its key, sorted by it. The last range has no upper bound.
    */
  def loadStatements(
      sf: Double,
      lake: String = "lake",
      schema: String = "main",
      source: String = "memory.main"
  ): List[String] =
    Tables.flatMap { t =>
      val target = s"$lake.$schema.${t.table}"
      val from   = s"$source.${t.table}"
      val width  = math.max(1L, math.ceil(t.keysAtSf1 * sf / t.files).toLong)
      val ranges = (0 until t.files).toList.map { i =>
        val lo = i * width
        val hi = (i + 1) * width
        if t.files == 1 then ""
        else if i == 0 then s" WHERE ${t.key} <= $hi"
        else if i == t.files - 1 then s" WHERE ${t.key} > $lo"
        else s" WHERE ${t.key} > $lo AND ${t.key} <= $hi"
      }
      List(
        s"CREATE TABLE $target AS SELECT * FROM $from LIMIT 0",
        s"ALTER TABLE $target SET SORTED BY (${t.key})"
      ) ++ ranges.map(where =>
        s"INSERT INTO $target SELECT * FROM $from$where ORDER BY ${t.key}"
      ) ++
        List(s"DROP TABLE $from")
    }

  /** TPC-H at scale factor `sf` into the DuckLake catalog held by Postgres database `db` on the
    * test server, its files under `dataPath`, through an in-process DuckDB that needs the `tpch`,
    * `ducklake` and `postgres` extensions installed. The password rides a temporary secret, as on a
    * node ([[CatalogPgSecret]]), never the ATTACH string, so no error can quote it.
    */
  def load(db: String, dataPath: String, sf: Double): Unit =
    val spill = Files.createTempDirectory("qod-tpch-load")
    val conn  = DriverManager.getConnection("jdbc:duckdb:")
    try
      // Bounded, as DuckDB's default is 80% of the machine: at scale factor 1, beside the test JVM,
      // the nodes and the fixtures, that starved the nightly's 7 GB runner. Past the limit the
      // in-memory tables spill to `spill`.
      exec(conn, s"SET memory_limit = '$LoadMemoryLimit'")
      exec(conn, s"SET temp_directory = ${literal(spill.toString)}")
      List("LOAD tpch", "LOAD ducklake", "LOAD postgres").foreach(exec(conn, _))
      exec(conn, CatalogPgSecret.createSql(Secret, TestPostgres.pgPass))
      val path = CatalogPgSecret.connstr(
        TestPostgres.pgHost,
        TestPostgres.pgPort.toString,
        db,
        TestPostgres.pgUser
      )
      exec(
        conn,
        s"ATTACH ${literal(path)} AS lake (DATA_PATH ${literal(dataPath.stripSuffix("/") + "/")}, " +
          s"${CatalogPgSecret.metadataParameters(Secret)})"
      )
      exec(conn, CatalogPgSecret.dropSql(Secret))
      exec(conn, s"CALL dbgen(sf = $sf)")
      loadStatements(sf).foreach(exec(conn, _))
      exec(conn, "DETACH lake")
    finally
      conn.close()
      scala.util.Using.resource(Files.walk(spill)) { paths =>
        paths.sorted(java.util.Comparator.reverseOrder()).forEach(p => Files.deleteIfExists(p))
      }

  /** The memory limit of [[load]]'s in-process DuckDB. */
  val LoadMemoryLimit = "1GB"

  /** Whether this machine's DuckDB can load TPC-H into DuckLake on Postgres. */
  def extensionsLoad: Boolean =
    scala.util.Try {
      val conn = DriverManager.getConnection("jdbc:duckdb:")
      try List("LOAD tpch", "LOAD ducklake", "LOAD postgres").foreach(exec(conn, _))
      finally conn.close()
    }.isSuccess

  private val Secret = "qod_tpch_pg"

  private def exec(conn: Connection, sql: String): Unit =
    val st = conn.createStatement()
    try st.execute(sql)
    finally st.close()

  private def literal(s: String): String = "'" + s.replace("'", "''") + "'"
