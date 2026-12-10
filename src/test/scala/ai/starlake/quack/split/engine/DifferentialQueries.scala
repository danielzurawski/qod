package ai.starlake.quack.split.engine

import scala.util.Random

/** A generated query of the differential test: its name (`d0001`...), its SQL on one line, whether
  * it orders every column it answers (its rows are then compared in order) and its family.
  */
final case class DiffQuery(name: String, sql: String, ordered: Boolean, family: String)

/** Queries over TPC-H's tables generated from a seed, for [[EngineDifferentialSpec]]: each family a
  * shape the planner may cut (grouped and global aggregates, DISTINCT, top-N, plain rows, semi and
  * anti joins, windows, UNION and UNION ALL, a materialized CTE read twice, a scalar subquery) over
  * one table or a join of two or three, with filters, keys and aggregates drawn from the source's
  * columns. Every query answers deterministically: an ORDER BY orders every column it answers
  * (`ORDER BY ALL`) and a window orders by a key unique in its source, so the composed answer and
  * the query's own can be compared exactly.
  */
object DifferentialQueries:

  val Families: List[String] =
    List("group", "global", "distinct", "topn", "rows", "semi", "window", "union", "cte", "scalar")

  /** A source: a FROM clause and its columns by use. `ints` are integer-valued expressions,
    * `unique` columns whose values together are unique in the source, `rare` a predicate that keeps
    * few rows.
    */
  final case class Source(
      from: String,
      ints: List[String],
      texts: List[String],
      decs: List[String],
      dates: List[String],
      preds: List[String],
      unique: List[String],
      rare: String
  ):
    def keys: List[String] =
      ints ++ texts ++ dates.flatMap(d => List(s"year($d)", s"date_trunc('month', $d)"))
    def any: List[String] = ints ++ texts ++ decs ++ dates

  private[engine] val Lineitem = Source(
    "lineitem",
    List("l_orderkey", "l_suppkey", "l_partkey", "l_linenumber", "l_orderkey % 7"),
    List("l_returnflag", "l_linestatus", "l_shipmode", "l_shipinstruct"),
    List("l_quantity", "l_extendedprice", "l_discount", "l_tax"),
    List("l_shipdate", "l_receiptdate"),
    List(
      "l_shipdate >= DATE '1995-01-01'",
      "l_quantity < 24",
      "l_returnflag = 'R'",
      "l_discount BETWEEN 0.05 AND 0.07",
      "l_shipmode IN ('MAIL', 'SHIP')",
      "l_orderkey % 3 = 0"
    ),
    List("l_orderkey", "l_linenumber"),
    "l_quantity = 50 AND l_discount = 0.10"
  )

  private[engine] val Orders = Source(
    "orders",
    List("o_orderkey", "o_custkey", "o_shippriority", "o_custkey % 10"),
    List("o_orderstatus", "o_orderpriority", "o_clerk"),
    List("o_totalprice"),
    List("o_orderdate"),
    List(
      "o_orderdate < DATE '1996-01-01'",
      "o_orderstatus = 'F'",
      "o_totalprice > 100000",
      "o_orderpriority LIKE '1%'"
    ),
    List("o_orderkey"),
    "o_totalprice > 400000"
  )

  private[engine] val Customer = Source(
    "customer",
    List("c_custkey", "c_nationkey"),
    List("c_mktsegment"),
    List("c_acctbal"),
    Nil,
    List("c_acctbal > 0", "c_mktsegment = 'BUILDING'", "c_nationkey < 10"),
    List("c_custkey"),
    "c_acctbal > 9900"
  )

  private[engine] val Partsupp = Source(
    "partsupp",
    List("ps_partkey", "ps_suppkey", "ps_availqty"),
    Nil,
    List("ps_supplycost"),
    Nil,
    List("ps_availqty < 5000", "ps_supplycost > 500"),
    List("ps_partkey", "ps_suppkey"),
    "ps_availqty < 20"
  )

  private val Part = Source(
    "part",
    List("p_partkey", "p_size"),
    List("p_brand", "p_container", "p_mfgr"),
    List("p_retailprice"),
    Nil,
    List("p_size < 20", "p_brand <> 'Brand#45'", "p_container LIKE 'SM%'"),
    List("p_partkey"),
    "p_size = 1 AND p_retailprice > 1500"
  )

  private val LineitemOrders = Source(
    "lineitem JOIN orders ON l_orderkey = o_orderkey",
    List("o_custkey", "l_suppkey", "l_orderkey % 5"),
    List("o_orderpriority", "l_shipmode", "o_orderstatus"),
    List("l_extendedprice", "o_totalprice", "l_quantity"),
    List("o_orderdate", "l_shipdate"),
    List("o_orderdate >= DATE '1995-01-01'", "l_commitdate < l_receiptdate", "l_quantity > 30"),
    List("l_orderkey", "l_linenumber"),
    "l_quantity = 50 AND o_orderstatus = 'O'"
  )

  private val OrdersCustomer = Source(
    "orders JOIN customer ON o_custkey = c_custkey",
    List("c_nationkey", "o_shippriority", "c_custkey"),
    List("c_mktsegment", "o_orderstatus"),
    List("o_totalprice", "c_acctbal"),
    List("o_orderdate"),
    List("c_mktsegment = 'AUTOMOBILE'", "o_orderdate < DATE '1995-03-15'", "c_acctbal > 5000"),
    List("o_orderkey"),
    "o_totalprice > 400000"
  )

  private val LineitemPart = Source(
    "lineitem JOIN part ON l_partkey = p_partkey",
    List("p_size", "l_suppkey"),
    List("p_brand", "p_container", "l_shipmode"),
    List("l_extendedprice", "p_retailprice", "l_discount"),
    List("l_shipdate"),
    List("p_container LIKE 'SM%'", "p_size BETWEEN 5 AND 25", "l_discount > 0.04"),
    List("l_orderkey", "l_linenumber"),
    "p_size = 1 AND l_quantity = 50"
  )

  private val PartsuppSupplier = Source(
    "partsupp JOIN supplier ON ps_suppkey = s_suppkey",
    List("s_nationkey", "ps_partkey", "s_suppkey"),
    List("s_name"),
    List("ps_supplycost", "s_acctbal"),
    Nil,
    List("s_acctbal > 1000", "ps_availqty > 1000"),
    List("ps_partkey", "ps_suppkey"),
    "ps_availqty < 20"
  )

  private val CustomerRegion = Source(
    "customer JOIN nation ON c_nationkey = n_nationkey JOIN region ON n_regionkey = r_regionkey",
    List("n_regionkey", "c_nationkey"),
    List("n_name", "r_name", "c_mktsegment"),
    List("c_acctbal"),
    Nil,
    List("r_name <> 'ASIA'", "c_acctbal < 5000"),
    List("c_custkey"),
    "c_acctbal > 9900"
  )

  private val ThreeWay = Source(
    "lineitem JOIN orders ON l_orderkey = o_orderkey JOIN customer ON o_custkey = c_custkey",
    List("c_nationkey", "l_suppkey"),
    List("c_mktsegment", "l_returnflag"),
    List("l_extendedprice", "l_discount"),
    List("o_orderdate"),
    List("o_orderdate < DATE '1994-01-01'", "c_mktsegment <> 'HOUSEHOLD'"),
    List("l_orderkey", "l_linenumber"),
    "l_quantity = 50 AND c_nationkey = 1"
  )

  private val OrdersLeftLineitem = Source(
    "orders LEFT JOIN lineitem ON o_orderkey = l_orderkey AND l_quantity > 48",
    List("o_custkey", "o_orderkey % 11"),
    List("o_orderstatus", "o_orderpriority"),
    List("o_totalprice", "l_quantity"),
    List("o_orderdate"),
    List("o_orderdate >= DATE '1997-01-01'", "o_orderstatus <> 'P'"),
    List("o_orderkey", "l_linenumber"),
    "o_totalprice > 400000"
  )

  /** q03's shape: orders meets customer on its customer key, then lineitem on the order key, which
    * makes a range move likely (orders moved into lineitem's order key ranges).
    */
  private val LineitemOrdersCustomer = Source(
    "lineitem JOIN orders ON l_orderkey = o_orderkey JOIN customer ON o_custkey = c_custkey",
    List("c_nationkey", "l_suppkey", "o_shippriority"),
    List("c_mktsegment", "l_shipmode", "o_orderstatus"),
    List("l_extendedprice", "l_discount", "o_totalprice"),
    List("o_orderdate", "l_shipdate"),
    List(
      "c_mktsegment = 'BUILDING'",
      "o_orderdate < DATE '1995-03-15'",
      "l_shipdate > DATE '1995-03-15'"
    ),
    List("l_orderkey", "l_linenumber"),
    "o_totalprice > 400000"
  )

  private val Sources: List[Source] = List(
    Lineitem,
    Orders,
    Customer,
    Partsupp,
    Part,
    LineitemOrders,
    OrdersCustomer,
    LineitemPart,
    PartsuppSupplier,
    CustomerRegion,
    ThreeWay,
    OrdersLeftLineitem,
    LineitemOrdersCustomer
  )

  /** What the families draw from that a data set defines: its sources; the table the `semi` family
    * filters and groups and the conditions it may filter by (each given `NOT ` or nothing), whose
    * first draw is made by the condition itself; the `union` family's `UNION ALL` and `UNION`
    * queries; the `scalar` family's lookup of one row by a key from 1 to 7; the `shared` family's
    * queries for a seed, drawn from a stream of their own (none where the data set draws none); and
    * the queries every run holds.
    */
  final case class Schema(
      sources: List[Source],
      semiTable: Source,
      semi: List[(String, Random) => String],
      unionAll: Random => String,
      union: Random => String,
      lookup: Int => String,
      shared: Long => List[DiffQuery],
      always: List[DiffQuery]
  )

  /** `count` queries from `seed` over `schema` (TPC-H's by default), the families in turn, every
    * draw from one generator, then the schema's `shared` family for `seed` (for TPC-H,
    * [[SharedCount]] queries from their own stream, [[shared]]), then the `fulljoin` family for
    * `seed` when one of the schema's sources has a decimal column ([[FullJoinCount]] queries from
    * their own stream, [[fullJoins]]), then the schema's queries every run holds ([[Always]] for
    * TPC-H).
    */
  def generate(seed: Long, count: Int, schema: Schema = Tpch): List[DiffQuery] =
    val rnd      = new Random(seed)
    val fulljoin =
      if schema.sources.exists(_.decs.nonEmpty) then fullJoins(seed, FullJoinCount, schema.sources)
      else Nil
    (1 to count).toList.map { i =>
      val family         = Families((i - 1) % Families.size)
      val (sql, ordered) = query(family, rnd, schema)
      DiffQuery(f"d$i%04d", sql, ordered, family)
    } ++ schema.shared(seed) ++ fulljoin ++ schema.always

  /** How many shared-family queries [[generate]] adds over TPC-H ([[Tpch]], `s0001`...):
    * [[JoinedCount]] of them, the last, of the joined shape.
    */
  val SharedCount = 20

  /** How many of the shared family's queries, the last ones, group joins ([[shared]]'s last shape).
    * After the others, so that those draw from the stream as they did before the shape.
    */
  val JoinedCount = 4

  /** How many full-join-family queries [[generate]] adds (`f0001`...). */
  val FullJoinCount = 16

  /** Queries that put together by a full outer join two grouped subqueries over one source under
    * their own predicates (so each side has groups the other lacks), on one or two keys compared
    * with `=` or `IS NOT DISTINCT FROM`, then use the join's keys: merged (COALESCE or a CASE form)
    * and partitioned or grouped on, counted by the sides that hold the row, or one side's key
    * partitioned on. Windows order by the merged keys with their default frame, which gives peers
    * one value, so every answer is deterministic. The two window shapes are read by one row
    * ([[fingerprinted]]: their row count, a fingerprint of every row and the sum of each window
    * column), so the rows gathered at the end are few and a window can run where the full join
    * placed its rows, every row still checked. From their own stream of the seed, so the other
    * families do not move. One of `sources` must have a decimal column.
    */
  private def fullJoins(seed: Long, n: Int, sources: List[Source]): List[DiffQuery] =
    val rnd = new Random(seed ^ 0x46554c4cL)
    (1 to n).toList.map { i =>
      val s                           = pick(rnd, sources.filter(_.decs.nonEmpty))
      val keys                        = some(rnd, s.keys, 1 + rnd.nextInt(2))
      val eq                          = if rnd.nextBoolean() then "=" else "IS NOT DISTINCT FROM"
      def side(alias: String): String =
        val groups = keys.indices.map(j => (j + 1).toString).mkString(", ")
        s"(SELECT ${keyed(keys).mkString(", ")}, sum(${pick(rnd, s.decs)}) AS v FROM ${s.from}" +
          s"${where(rnd, s)} GROUP BY $groups) $alias"
      val on   = keys.indices.map(j => s"x.k${j + 1} $eq y.k${j + 1}").mkString(" AND ")
      val from = s"${side("x")} FULL JOIN ${side("y")} ON $on"
      def merge(j: Int): String =
        rnd.nextInt(3) match
          case 0 => s"COALESCE(x.k$j, y.k$j)"
          case 1 => s"CASE WHEN x.k$j IS NOT NULL THEN x.k$j ELSE y.k$j END"
          case _ => s"CASE WHEN y.k$j IS NULL THEN x.k$j ELSE y.k$j END"
      val merged = keys.indices.map(j => s"${merge(j + 1)} AS m${j + 1}").mkString(", ")
      val inner  = s"(SELECT $merged, x.v AS xv, y.v AS yv FROM $from) j"
      val sql    = rnd.nextInt(4) match
        case 0 =>
          val order = if keys.size > 1 then " ORDER BY m2" else ""
          val cols  = keys.indices.toList.map(j => s"m${j + 1}") ++ List("xv", "yv", "mx", "sy")
          fingerprinted(
            s"SELECT *, max(xv) OVER (PARTITION BY m1$order) AS mx, " +
              s"sum(yv) OVER (PARTITION BY m1$order) AS sy FROM $inner",
            cols,
            List("mx", "sy")
          )
        case 1 =>
          "SELECT sum(CASE WHEN x.k1 IS NOT NULL AND y.k1 IS NULL THEN 1 ELSE 0 END) AS a1, " +
            "sum(CASE WHEN x.k1 IS NULL AND y.k1 IS NOT NULL THEN 1 ELSE 0 END) AS a2, " +
            "sum(CASE WHEN x.k1 IS NOT NULL AND y.k1 IS NOT NULL THEN 1 ELSE 0 END) AS a3, " +
            s"count(*) AS a4 FROM $from"
        case 2 =>
          val ms = keys.indices.map(j => s"m${j + 1}").mkString(", ")
          s"SELECT $ms, count(*) AS a1, sum(xv) AS a2, sum(yv) AS a3 FROM $inner GROUP BY $ms"
        case _ =>
          fingerprinted(
            "SELECT x.k1 AS k1, y.k1 AS k2, x.v AS xv, count(*) OVER (PARTITION BY x.k1) AS n, " +
              s"sum(y.v) OVER (PARTITION BY y.k1) AS sy FROM $from",
            List("k1", "k2", "xv", "n", "sy"),
            List("n", "sy")
          )
      DiffQuery(f"f$i%04d", sql, false, "fulljoin")
    }

  /** `sql` read by one row: its row count, the sum of each of `sums` (its columns), and a
    * fingerprint of its rows, `fp`, the sum of each row's hash over `cols` (every column `sql`
    * answers, in order). The sum is the same whatever the rows' order and counts each row as often
    * as it comes, so a row wrong in any column, lost or doubled changes the answer.
    */
  private def fingerprinted(sql: String, cols: List[String], sums: List[String]): String =
    val summed = sums.zipWithIndex.map((c, i) => s"sum($c) AS b${i + 2}")
    ("count(*) AS b1" :: summed ++ List(s"sum(hash(${cols.mkString(", ")})) AS fp"))
      .mkString("SELECT ", ", ", s" FROM ($sql) w")

  /** Queries whose parts read one of TPC-H's sources under other predicates and calls: three shapes
    * in turn, then [[JoinedCount]] of a fourth. Two to five scalar subqueries over it; two to four
    * grouped subqueries on one key put together by full joins (a group one side's predicates empty
    * stays absent on that side); two or three reads of the same columns, each under its own
    * predicate, put together by UNION ALL (parts of selections, projections and joins only, no
    * aggregate). Joined: two or three parts over one inner join of tables, each grouping its rows
    * by the same keys listed in another order, with the same aggregate or with none, put together
    * by UNION ALL; the keys hold every column of the join's conditions, which the join keeps
    * whatever reads it, so every column the join answers is read above it, and the aggregates do
    * not group while the joins under them do. A part's predicate is [[where]]'s, or sometimes the
    * source's rare one or one no row passes ([[partWhere]]). From their own stream of the seed, so
    * the other families do not move.
    */
  private def shared(seed: Long, n: Int): List[DiffQuery] =
    val rnd = new Random(seed ^ 0x5348415245L)
    (1 to n).toList.map { i =>
      val s     = pick(rnd, Sources)
      val shape = if i > n - JoinedCount then 3 else (i - 1) % 3
      val sql   = shape match
        case 0 =>
          val blocks = (1 to 2 + rnd.nextInt(4)).toList.map(j =>
            s"(SELECT ${aggregate(rnd, s)} FROM ${s.from}${partWhere(rnd, s)}) AS a$j"
          )
          "SELECT " + blocks.mkString(", ")
        case 1 =>
          val key   = pick(rnd, s.keys)
          val sides = 2 + (if rnd.nextInt(3) == 0 then 1 + rnd.nextInt(2) else 0)
          val parts = (1 to sides).toList.map(j =>
            s"(SELECT $key AS k1, ${aggregate(rnd, s)} AS a$j FROM ${s.from}" +
              s"${partWhere(rnd, s)} GROUP BY 1) t$j"
          )
          // Each side meets the key of the sides before it: the first of them present.
          val joined = (2 to sides).foldLeft(parts.head) { (acc, j) =>
            val before = (1 until j).map(k => s"t$k.k1")
            val left   =
              if before.size == 1 then before.head else before.mkString("COALESCE(", ", ", ")")
            s"$acc FULL JOIN ${parts(j - 1)} ON $left IS NOT DISTINCT FROM t$j.k1"
          }
          val cols = (1 to sides).map(j => s"t$j.k1 AS k$j") ++ (1 to sides).map(j => s"t$j.a$j")
          s"SELECT ${cols.mkString(", ")} FROM $joined"
        case 2 =>
          val cols = some(rnd, s.any, 1 + rnd.nextInt(2)).mkString(", ")
          (1 to 2 + rnd.nextInt(2)).toList
            .map(_ => s"SELECT $cols FROM ${s.from}${partWhere(rnd, s)}")
            .mkString(" UNION ALL ")
        case _ =>
          val joined = pick(rnd, InnerJoins)
          val on     =
            Condition.findAllMatchIn(joined.from).toList.flatMap(m => List(m.group(1), m.group(2)))
          val keys = on ++ some(rnd, joined.ints.filterNot(on.contains), 1 + rnd.nextInt(2))
          val call = if rnd.nextBoolean() then List(s"${aggregate(rnd, joined)} AS a1") else Nil
          // Part p lists the keys turned by p places, so no two parts list them alike.
          (0 until 2 + rnd.nextInt(2)).toList
            .map { p =>
              val order = keys.drop(p) ++ keys.take(p)
              s"SELECT ${(keyed(keys) ++ call).mkString(", ")} FROM ${joined.from}" +
                s"${partWhere(rnd, joined)} GROUP BY ${order.mkString(", ")}"
            }
            .mkString(" UNION ALL ")
      DiffQuery(f"s$i%04d", sql, false, "shared")
    }

  /** The sources that join tables with inner joins only. */
  private lazy val InnerJoins: List[Source] =
    Sources.filter(s => s.from.contains(" JOIN ") && !s.from.contains(" LEFT "))

  /** A join condition of a source's FROM clause: its two columns. */
  private val Condition = """ON (\w+) = (\w+)""".r

  /** Scalar subqueries that answer several rows, so that DuckDB's guard (`CASE WHEN count > 1 THEN
    * error(...) ELSE first END` over the subquery's rows) raises its error alone and composed
    * alike. `guard1`'s two rows are orders' least and greatest keys, which a cut of orders by key
    * puts in different tasks: only a count over every row of the subquery sees two. `guard2`'s ten
    * rows are one customer's orders. `guard3` and `guard4` put the guard beside a join no row
    * passes: in the guard's own task, over orders gathered there (`o_orderkey % 7 = 100`, which no
    * statistics prove false), and in the tasks of another stage, over orders and lineitem cut alike
    * by key (a square below zero, which bounds narrowed to a cut ending at 7501 could prove false
    * where the whole table's do not). The guard's aggregate does not decompose, so it and its CASE
    * run once, in one task, over every row, and raise whatever the join's tasks find.
    */
  val Raising: List[DiffQuery] = List(
    DiffQuery(
      "guard1",
      "SELECT o_custkey AS k1, sum(o_totalprice) AS a1 FROM orders GROUP BY o_custkey HAVING " +
        "sum(o_totalprice) > (SELECT o_totalprice FROM orders WHERE o_orderkey IN (1, 60000)) * 3",
      false,
      "scalar"
    ),
    DiffQuery(
      "guard2",
      "SELECT l_orderkey AS k1, l_linenumber AS k2, l_extendedprice AS a1 FROM lineitem " +
        "WHERE l_extendedprice > (SELECT o_totalprice FROM orders WHERE o_custkey = 2)",
      false,
      "scalar"
    ),
    DiffQuery(
      "guard3",
      "SELECT count(*) AS a1 FROM orders WHERE o_orderkey % 7 = 100 AND " +
        "o_totalprice > (SELECT o_totalprice FROM orders WHERE o_custkey = 2)",
      false,
      "scalar"
    ),
    DiffQuery(
      "guard4",
      "SELECT count(*) AS a1 FROM orders JOIN lineitem ON l_orderkey = o_orderkey WHERE " +
        "(o_orderkey - 7501) * (o_orderkey - 7501) < 0 AND " +
        "o_totalprice > (SELECT o_totalprice FROM orders WHERE o_custkey = 2)",
      false,
      "scalar"
    )
  )

  /** Grouping sets above distributed inputs, each run whole or split at its finest grouping into
    * one gathered final task: a rollup, a cube with GROUPING() and native averages of an integer
    * and of a DECIMAL (the stage writer's own SQL), sets over a left join whose NULL keys
    * GROUPING() tells from rolled-up rows, a rollup over a join of four tables, and a rollup over a
    * union of small aggregates (TPC-DS q05's shape).
    */
  val Rollups: List[DiffQuery] = List(
    DiffQuery(
      "rollup1",
      "SELECT o_orderstatus AS k1, o_orderpriority AS k2, count(*) AS a1, sum(o_totalprice) AS a2 " +
        "FROM orders GROUP BY ROLLUP (o_orderstatus, o_orderpriority)",
      false,
      "rollup"
    ),
    DiffQuery(
      "rollup2",
      "SELECT l_returnflag AS k1, l_linestatus AS k2, GROUPING(l_returnflag, l_linestatus) AS a1, " +
        "avg(l_quantity) AS a2, avg(l_linenumber) AS a3 FROM lineitem GROUP BY CUBE (l_returnflag, l_linestatus)",
      false,
      "rollup"
    ),
    DiffQuery(
      "rollup3",
      "SELECT c_mktsegment AS k1, o_orderstatus AS k2, GROUPING(o_orderstatus) AS a1, count(o_orderkey) AS a2 " +
        "FROM customer LEFT JOIN orders ON c_custkey = o_custkey AND o_totalprice > 400000 " +
        "GROUP BY GROUPING SETS ((c_mktsegment, o_orderstatus), (o_orderstatus), ())",
      false,
      "rollup"
    ),
    DiffQuery(
      "rollup4",
      "SELECT n_name AS k1, o_orderpriority AS k2, sum(l_extendedprice) AS a1, max(l_shipdate) AS a2 " +
        "FROM lineitem JOIN orders ON l_orderkey = o_orderkey JOIN customer ON o_custkey = c_custkey " +
        "JOIN nation ON c_nationkey = n_nationkey GROUP BY ROLLUP (n_name, o_orderpriority)",
      false,
      "rollup"
    ),
    DiffQuery(
      "rollup5",
      "SELECT ch AS k1, id AS k2, sum(s) AS a1, GROUPING(ch, id) AS a2 FROM (" +
        "SELECT 'o' AS ch, o_custkey % 50 AS id, sum(o_totalprice) AS s FROM orders GROUP BY 2 " +
        "UNION ALL SELECT 'l' AS ch, l_suppkey % 50 AS id, sum(l_extendedprice) AS s FROM lineitem GROUP BY 2" +
        ") x GROUP BY ROLLUP (ch, id)",
      false,
      "rollup"
    )
  )

  /** The inner side of a LEFT JOIN that DuckDB's join elimination removes on one node (its rows are
    * DISTINCT and nothing above reads its column), holding an expression that raises: one node
    * never runs it and answers, where the stages would run it and fail. The node refuses their
    * facts, each with the refusal paired with it here, and they run on one node. `j1` and `j2`'s
    * side is a scalar subquery answering several rows, whose guard raises (`volatile_function`);
    * `c2`'s a cast that every nation's name fails (`eliminable_join`). `c3` and `c4` hold the
    * failing cast in the join's own condition, which join elimination drops with the side (a
    * DISTINCT over the join covers the kept side, so the condition need not be a column equality):
    * a customer's name in `c3`, a nation's in `c4`. `c5` goes the other way: one node eliminates
    * nothing, as a column reads the side when join elimination runs, and raises, where the stages,
    * planned once the unused column is gone, would drop the side and answer. So do `kc11`, `kc5`
    * and `c5g`: in `kc11` (where the stages answered rows) and `kc5`, a column the join's condition
    * reads on the kept side is computed by a cast every customer's name fails, which nothing
    * computes once the join is gone; in `c5g` the side itself holds the cast.
    */
  val OneNode: List[(DiffQuery, String)] = List(
    DiffQuery(
      "j1",
      "SELECT count(*) AS a1 FROM customer LEFT JOIN (SELECT DISTINCT (SELECT o_totalprice " +
        "FROM orders WHERE o_custkey = 2) AS x FROM customer) s ON c_acctbal = s.x",
      false,
      "scalar"
    ) -> "volatile_function",
    DiffQuery(
      "j2",
      "SELECT c_custkey AS k1, c_acctbal AS a1 FROM customer LEFT JOIN (SELECT DISTINCT (SELECT " +
        "o_totalprice FROM orders WHERE o_custkey = 2) AS x FROM nation) s ON c_acctbal = s.x",
      false,
      "scalar"
    ) -> "volatile_function",
    DiffQuery(
      "c2",
      "SELECT count(*) AS a1 FROM customer LEFT JOIN (SELECT DISTINCT CAST(n_name AS BIGINT) AS x " +
        "FROM nation) s ON c_custkey = s.x",
      false,
      "global"
    ) -> "eliminable_join",
    DiffQuery(
      "c3",
      "SELECT DISTINCT c_custkey AS k1 FROM customer LEFT JOIN nation ON c_nationkey = n_nationkey " +
        "AND CAST(c_name AS BIGINT) > 0",
      false,
      "distinct"
    ) -> "eliminable_join",
    DiffQuery(
      "c4",
      "SELECT DISTINCT c_nationkey AS k1 FROM customer LEFT JOIN (SELECT DISTINCT n_name AS n " +
        "FROM nation) s ON c_custkey = CAST(s.n AS BIGINT)",
      false,
      "distinct"
    ) -> "eliminable_join",
    DiffQuery(
      "c5",
      "SELECT c_custkey AS k1 FROM (SELECT c_custkey, s.x + 1 AS y FROM customer LEFT JOIN " +
        "(SELECT DISTINCT CAST(n_name AS BIGINT) AS x FROM nation) s ON c_custkey = s.x)",
      false,
      "rows"
    ) -> "eliminable_join",
    DiffQuery(
      "kc11",
      "SELECT c_custkey AS k1 FROM (SELECT c.c_custkey, s.x + 1 AS y FROM (SELECT *, " +
        "CAST(c_name AS INTEGER) AS zz FROM customer) c LEFT JOIN (SELECT n_nationkey AS x FROM " +
        "nation GROUP BY n_nationkey) s ON c.zz = s.x)",
      false,
      "rows"
    ) -> "eliminable_join",
    DiffQuery(
      "kc5",
      "SELECT DISTINCT c_custkey AS k1 FROM (SELECT c.c_custkey, n_name AS y FROM (SELECT *, " +
        "CAST(c_name AS BIGINT) AS z FROM customer) c LEFT JOIN nation ON c_nationkey = n_nationkey " +
        "AND z > 0)",
      false,
      "distinct"
    ) -> "eliminable_join",
    DiffQuery(
      "c5g",
      "SELECT c_custkey AS k1 FROM (SELECT c_custkey, s.x + 1 AS y FROM customer LEFT JOIN (SELECT " +
        "CAST(n_name AS INTEGER) AS x FROM nation GROUP BY 1) s ON c_nationkey = s.x)",
      false,
      "rows"
    ) -> "eliminable_join"
  )

  /** How the error DuckDB's scalar-subquery guard raises reads. */
  val GuardError: String =
    "Invalid Input Error: More than one row returned by a subquery used as an expression - " +
      "scalar subqueries can only return a single row."

  /** Queries one node answers where the stages raise, each with the error its stages raise, as one
    * node's statistics remove what raises and the facts leave statistics propagation out. `rerun1`
    * and `rerun2`: a scalar subquery answering several rows under an INNER join whose condition the
    * statistics prove false (no key matches one shifted past every key), so one node drops the
    * join, the guard with it. `rerun3`: a cast every nation's name fails on a LEFT join's side that
    * only a filter reads; the statistics fold the filter to true (every key is positive), so
    * nothing reads the side and JoinElimination drops it, where the facts keep the filter and admit
    * the side as read. Accepted for these queries, with these errors, and no other: a run whose
    * stages fail ends `SplitRunResult.Rerun` and the router runs the statement again on one node,
    * so the client gets one node's answer, at the cost of the wasted run and the shape cooled down
    * (a failed task cools it).
    */
  val Reruns: List[(DiffQuery, String)] = List(
    DiffQuery(
      "rerun1",
      "SELECT count(*) AS a1 FROM customer JOIN orders ON o_custkey = c_custkey + 1000000 WHERE " +
        "o_totalprice > (SELECT o_totalprice FROM orders WHERE o_custkey = 2)",
      false,
      "scalar"
    ) -> GuardError,
    DiffQuery(
      "rerun2",
      "SELECT count(*) AS a1 FROM orders JOIN lineitem ON l_orderkey = o_orderkey + 10000000 " +
        "WHERE o_totalprice > (SELECT o_totalprice FROM orders WHERE o_custkey = 2)",
      false,
      "scalar"
    ) -> GuardError,
    DiffQuery(
      "rerun3",
      "SELECT count(*) AS a1 FROM customer LEFT JOIN (SELECT DISTINCT CAST(n_name AS BIGINT) AS x " +
        "FROM nation) s ON c_custkey = s.x WHERE s.x IS NULL OR c_custkey > 0",
      false,
      "global"
    ) -> ("Conversion Error: Could not convert string 'ALGERIA' to INT64 when casting from " +
      "source column c0")
  )

  /** Statements whose facts offer shares, one per case the cover and its compensations must get
    * right: other predicates and calls per part (sh1); NULLs, through a left join every part reads
    * whole, under predicates that keep it a left join (sh2); a part no row passes, in a scalar
    * subquery beside another over the same table and on one side of a grouped full join, whose
    * groups must stay absent (sh3: two shares, the grouped pair then the scalar pair); a column
    * only one part reads (sh4); grouped parts on one key with other predicates and calls (sh5); one
    * subtree read twice (sh6, a join and an aggregate); parts joining three tables under other
    * predicates on two of them (sh7); DECIMAL columns under BETWEEN with integer bounds, which
    * DuckDB's binder casts to a wider DECIMAL, a cast that cannot fail (sh8); two parts grouping
    * one join of lineitem and orders by the same keys listed in other orders, so that the
    * aggregates do not group and the joins under them do, every column the join keeps read and all
    * of them BIGINTs, with a count (sh9) and with none, one of them as GROUP BY ALL (sh10):
    * BUILD_SIDE_PROBE_SIDE, after the shares are built, swaps one part's join and so moves its
    * columns, which only their bindings tell apart; count(DISTINCT) calls under each part's FILTER
    * in the cover's aggregate (sh11: each part is a plain aggregate over one table, so the part
    * itself is the consumer and its call moves into the cover's aggregate, which runs whole, a
    * DISTINCT call never splitting there); a lone count of distinct values directly over a
    * compensation (sh12: the count's aggregate groups with no other part, the scan under it does).
    * Each with how many consumers each share its facts offer has, in share id order, so that no
    * case drops out unseen.
    */
  val Shared: List[(DiffQuery, List[Int])] = List(
    DiffQuery(
      "sh1",
      "SELECT (SELECT count(*) FROM lineitem WHERE l_quantity < 10) AS a1, " +
        "(SELECT sum(l_extendedprice) FROM lineitem WHERE l_quantity >= 10 AND l_quantity < 30) " +
        "AS a2, (SELECT avg(l_discount) FROM lineitem WHERE l_shipmode = 'AIR') AS a3, " +
        "(SELECT max(l_shipdate) FROM lineitem WHERE l_returnflag = 'R' AND l_linestatus = 'F') " +
        "AS a4",
      false,
      "sharing"
    ) -> List(4),
    DiffQuery(
      "sh2",
      "WITH ol AS NOT MATERIALIZED (SELECT o_orderkey, l_quantity, l_tax FROM orders LEFT JOIN " +
        "lineitem ON l_orderkey = o_orderkey AND l_linenumber = 7) SELECT (SELECT count(l_tax) " +
        "FROM ol WHERE l_quantity IS NULL OR l_quantity < 10) AS a1, (SELECT sum(l_quantity) " +
        "FROM ol WHERE l_quantity IS NULL OR l_quantity > 40) AS a2, (SELECT count(*) FROM ol " +
        "WHERE l_tax IS NULL) AS a3",
      false,
      "sharing"
    ) -> List(3),
    DiffQuery(
      "sh3",
      "SELECT x.k1 AS k1, y.k1 AS k2, x.a1, y.a2, (SELECT count(*) FROM lineitem WHERE " +
        "l_quantity < 0) AS a3, (SELECT sum(l_quantity) FROM lineitem WHERE l_quantity > 45) " +
        "AS a4 FROM (SELECT l_returnflag AS k1, count(*) AS a1 FROM lineitem " +
        "WHERE l_quantity < 0 GROUP BY l_returnflag) x FULL JOIN (SELECT l_returnflag AS k1, " +
        "sum(l_quantity) AS a2 FROM lineitem WHERE l_quantity > 45 GROUP BY l_returnflag) y " +
        "ON x.k1 = y.k1",
      false,
      "sharing"
    ) -> List(2, 2),
    DiffQuery(
      "sh4",
      "SELECT (SELECT sum(l_tax) FROM lineitem WHERE l_shipmode = 'MAIL') AS a1, (SELECT " +
        "count(*) FROM lineitem WHERE l_shipmode = 'SHIP') AS a2, (SELECT max(l_comment) FROM " +
        "lineitem WHERE l_shipmode = 'RAIL') AS a3",
      false,
      "sharing"
    ) -> List(3),
    DiffQuery(
      "sh5",
      "SELECT x.k1, x.a1, y.a2 FROM (SELECT l_suppkey AS k1, sum(l_extendedprice) AS a1 FROM " +
        "lineitem WHERE l_shipdate < DATE '1995-01-01' GROUP BY l_suppkey) x JOIN (SELECT " +
        "l_suppkey AS k1, count(*) AS a2 FROM lineitem WHERE l_shipdate >= DATE '1996-01-01' " +
        "GROUP BY l_suppkey) y ON x.k1 = y.k1",
      false,
      "sharing"
    ) -> List(2),
    DiffQuery(
      "sh6",
      "SELECT a.k1, a.a1, b.a2 FROM (SELECT l_partkey AS k1, sum(l_quantity) AS a1 FROM " +
        "lineitem JOIN orders ON l_orderkey = o_orderkey WHERE o_orderdate >= DATE '1995-01-01' " +
        "GROUP BY l_partkey) a JOIN (SELECT k1 % 10 AS k2, max(a1) AS a2 FROM (SELECT l_partkey " +
        "AS k1, sum(l_quantity) AS a1 FROM lineitem JOIN orders ON l_orderkey = o_orderkey " +
        "WHERE o_orderdate >= DATE '1995-01-01' GROUP BY l_partkey) GROUP BY 1) b ON " +
        "a.k1 % 10 = b.k2 WHERE a.a1 * 4 > b.a2",
      false,
      "sharing"
    ) -> List(2),
    DiffQuery(
      "sh7",
      "SELECT (SELECT count(*) FROM lineitem JOIN orders ON l_orderkey = o_orderkey JOIN " +
        "customer ON o_custkey = c_custkey WHERE c_mktsegment = 'BUILDING' AND o_orderpriority " +
        "= '1-URGENT') AS a1, (SELECT count(*) FROM lineitem JOIN orders ON l_orderkey = " +
        "o_orderkey JOIN customer ON o_custkey = c_custkey WHERE c_mktsegment = 'MACHINERY' AND " +
        "o_orderpriority = '2-HIGH') AS a2, (SELECT sum(l_quantity) FROM lineitem JOIN orders " +
        "ON l_orderkey = o_orderkey JOIN customer ON o_custkey = c_custkey WHERE c_mktsegment = " +
        "'AUTOMOBILE' AND o_orderpriority = '3-MEDIUM') AS a3",
      false,
      "sharing"
    ) -> List(3),
    DiffQuery(
      "sh8",
      "SELECT (SELECT count(*) FROM lineitem WHERE l_quantity BETWEEN l_linenumber AND 20) AS a1, " +
        "(SELECT sum(l_extendedprice) FROM lineitem WHERE l_extendedprice BETWEEN l_partkey AND " +
        "30000) AS a2, (SELECT avg(l_discount) FROM lineitem WHERE l_quantity BETWEEN 40 AND " +
        "l_orderkey) AS a3",
      false,
      "sharing"
    ) -> List(3),
    DiffQuery(
      "sh9",
      "SELECT l_orderkey AS k1, o_orderkey AS k2, l_suppkey AS k3, o_custkey AS k4, count(*) AS " +
        "a1 FROM lineitem JOIN orders ON l_orderkey = o_orderkey WHERE l_quantity < 24 GROUP BY " +
        "l_orderkey, o_orderkey, l_suppkey, o_custkey UNION ALL SELECT l_orderkey AS k1, " +
        "o_orderkey AS k2, l_suppkey AS k3, o_custkey AS k4, count(*) AS a1 FROM lineitem JOIN " +
        "orders ON l_orderkey = o_orderkey WHERE l_returnflag = 'R' GROUP BY o_custkey, " +
        "l_suppkey, o_orderkey, l_orderkey",
      false,
      "sharing"
    ) -> List(2),
    DiffQuery(
      "sh10",
      "SELECT l_orderkey AS k1, o_orderkey AS k2, l_suppkey AS k3, o_custkey AS k4 FROM lineitem " +
        "JOIN orders ON l_orderkey = o_orderkey WHERE l_quantity < 24 GROUP BY ALL UNION ALL " +
        "SELECT l_orderkey AS k1, o_orderkey AS k2, l_suppkey AS k3, o_custkey AS k4 FROM " +
        "lineitem JOIN orders ON l_orderkey = o_orderkey WHERE l_returnflag = 'R' GROUP BY " +
        "o_custkey, l_suppkey, o_orderkey, l_orderkey",
      false,
      "sharing"
    ) -> List(2),
    DiffQuery(
      "sh11",
      "SELECT (SELECT count(DISTINCT l_suppkey) FROM lineitem WHERE l_quantity < 10) AS a1, " +
        "(SELECT count(DISTINCT l_suppkey) FROM lineitem WHERE l_quantity > 40) AS a2",
      false,
      "sharing"
    ) -> List(2),
    // The count's own aggregate is a consumer of no share; the filtered scan under it is, beside the
    // grouped part's, so the count reads a compensation. Under share-all the share runs and the
    // count runs whole: its argument is no column any operator partitions on, so the
    // compensation's CTE reference is read whole (Search.cteRef: gathered, or broadcast when
    // small), and a fresh hash of rows one task holds costs more than counting them there.
    // Whether the default choice shares, and so whether the count splits, is the cost model's.
    DiffQuery(
      "sh12",
      "SELECT 0 AS k, count(DISTINCT l_suppkey) AS n FROM lineitem WHERE l_quantity < 10 " +
        "UNION ALL SELECT l_suppkey, count(*) FROM lineitem WHERE l_quantity > 40 GROUP BY " +
        "l_suppkey",
      false,
      "sharing"
    ) -> List(2)
  )

  /** Statements whose facts must offer no share, with why: a predicate that may raise where the
    * parts' predicates differ (D4: DuckDB fails closed on arithmetic), two tables, and a CASE whose
    * THEN may raise, which a cover would run on another part's rows where its WHEN holds (D4).
    */
  val SharedNot: List[(DiffQuery, String)] = List(
    DiffQuery(
      "shn1",
      "SELECT (SELECT count(*) FROM lineitem WHERE l_quantity < 10) AS a1, (SELECT count(*) " +
        "FROM lineitem WHERE l_linenumber * 2 > 7) AS a2",
      false,
      "sharing"
    ) -> "a predicate that may raise",
    DiffQuery(
      "shn2",
      "SELECT (SELECT count(*) FROM lineitem WHERE l_quantity < 10) AS a1, (SELECT count(*) " +
        "FROM orders WHERE o_totalprice < 1000) AS a2",
      false,
      "sharing"
    ) -> "two tables",
    DiffQuery(
      "shn3",
      "SELECT (SELECT sum(CASE WHEN p_size > 0 THEN CAST(p_container AS INTEGER) ELSE 0 END) " +
        "FROM part WHERE p_size < 0) AS a1, (SELECT count(*) FROM part WHERE p_size > 10) AS a2",
      false,
      "sharing"
    ) -> "a THEN that can raise on another part's rows (D4)"
  )

  /** Statements whose facts hold a merged column, one per form and key case, each side's key of one
    * type (one table, or one cast) so its pair is plain, each window partitioned on a column a
    * subquery merges (a window partition written as an expression is an opaque key): q51's shape,
    * the CASE IS NOT NULL form on two keys (fj1); COALESCE with the right side first (fj2); the
    * CASE IS NULL form under a GROUP BY (fj3); keys that are NULL in some groups of both sides,
    * compared with `=` (each side's NULL group unmatched, both merged to NULL, fj4) and with IS NOT
    * DISTINCT FROM (matched, fj5). Each statement is read by an aggregate of one row, as q51's
    * top-n reads its window: its row count, sums of its columns and a fingerprint of its rows
    * (`fp`, the sum of each row's hash over every column it answers, so a row wrong in any column,
    * lost or doubled changes the answer). The rows gathered at the end are then few, so the window
    * over the merged column (fj3: its GROUP BY) runs where the full join placed its rows. Were its
    * rows the answer, the plan would gather its input rather than its output (no more rows, one
    * column fewer), so it would run in one task and no answer would check the merged placement; the
    * statements as written are answer checks too ([[MergedAsWritten]]).
    */
  val Merged: List[DiffQuery] = List(
    DiffQuery(
      "fj1",
      "SELECT count(*) AS b1, count(m1) AS b2, count(m2) AS b3, sum(xc) AS b4, sum(yc) AS b5, " +
        "sum(hash(m1, m2, xc, yc)) AS fp FROM (SELECT * FROM (SELECT CASE WHEN x.k1 IS NOT NULL " +
        "THEN x.k1 ELSE y.k1 END AS m1, CASE WHEN x.k2 IS NOT NULL THEN x.k2 ELSE y.k2 END AS " +
        "m2, x.c AS xc, y.c AS yc FROM (SELECT l_partkey AS k1, l_shipdate AS k2, " +
        "sum(sum(l_quantity)) OVER (PARTITION BY l_partkey ORDER BY l_shipdate) AS c FROM " +
        "lineitem WHERE l_shipmode = 'MAIL' GROUP BY 1, 2) x FULL JOIN (SELECT l_partkey AS k1, " +
        "l_shipdate AS k2, sum(sum(l_quantity)) OVER (PARTITION BY l_partkey ORDER BY " +
        "l_shipdate) AS c FROM lineitem WHERE l_shipmode = 'SHIP' GROUP BY 1, 2) y ON x.k1 = " +
        "y.k1 AND x.k2 = y.k2) j QUALIFY max(xc) OVER (PARTITION BY m1 ORDER BY m2) > " +
        "coalesce(yc, 0)) w",
      false,
      "fulljoin"
    ),
    DiffQuery(
      "fj2",
      "SELECT count(*) AS b1, count(m) AS b2, sum(xs) AS b3, sum(yn) AS b4, sum(t) AS b5, " +
        "sum(hash(m, xs, yn, t)) AS fp FROM (SELECT m, xs, yn, sum(xs) OVER (PARTITION BY m) AS " +
        "t FROM (SELECT COALESCE(y.k1, x.k1) AS m, x.s AS xs, y.n AS yn FROM (SELECT o_custkey " +
        "AS k1, sum(o_totalprice) AS s FROM orders WHERE o_orderpriority = '1-URGENT' GROUP BY " +
        "1) x FULL JOIN (SELECT o_custkey AS k1, count(*) AS n FROM orders WHERE o_orderstatus = " +
        "'F' GROUP BY 1) y ON x.k1 = y.k1) j) w",
      false,
      "fulljoin"
    ),
    DiffQuery(
      "fj3",
      "SELECT count(*) AS b1, count(m) AS b2, sum(a1) AS b3, sum(a2) AS b4, sum(hash(m, a1, a2)) " +
        "AS fp FROM (SELECT m, count(*) AS a1, sum(xs) AS a2 FROM (SELECT CASE WHEN x.k1 IS NULL " +
        "THEN y.k1 ELSE x.k1 END AS m, x.s AS xs FROM (SELECT l_suppkey AS k1, " +
        "sum(l_extendedprice) AS s FROM lineitem WHERE l_returnflag = 'R' GROUP BY 1) x FULL " +
        "JOIN (SELECT l_suppkey AS k1, sum(l_tax) AS s FROM lineitem WHERE l_quantity < 10 GROUP " +
        "BY 1) y ON x.k1 = y.k1) j GROUP BY m) w",
      false,
      "fulljoin"
    ),
    DiffQuery(
      "fj4",
      "SELECT count(*) AS b1, count(m) AS b2, sum(xc) AS b3, sum(yc) AS b4, sum(t) AS b5, " +
        "sum(hash(m, xc, yc, t)) AS fp FROM (SELECT m, xc, yc, sum(xc) OVER (PARTITION BY m) AS " +
        "t FROM (SELECT COALESCE(x.k1, y.k1) AS m, x.c AS xc, y.c AS yc FROM (SELECT CAST(CASE " +
        "WHEN o_orderkey % 5 = 0 THEN NULL ELSE o_orderkey % 100 END AS BIGINT) AS k1, count(*) " +
        "AS c FROM orders GROUP BY 1) x FULL JOIN (SELECT CAST(CASE WHEN l_orderkey % 7 = 0 THEN " +
        "NULL ELSE l_orderkey % 100 END AS BIGINT) AS k1, count(*) AS c FROM lineitem GROUP BY " +
        "1) y ON x.k1 = y.k1) j) w",
      false,
      "fulljoin"
    ),
    DiffQuery(
      "fj5",
      "SELECT count(*) AS b1, count(m) AS b2, sum(xc) AS b3, sum(yc) AS b4, sum(t) AS b5, " +
        "sum(hash(m, xc, yc, t)) AS fp FROM (SELECT m, xc, yc, sum(xc) OVER (PARTITION BY m) AS " +
        "t FROM (SELECT COALESCE(x.k1, y.k1) AS m, x.c AS xc, y.c AS yc FROM (SELECT CAST(CASE " +
        "WHEN o_orderkey % 5 = 0 THEN NULL ELSE o_orderkey % 100 END AS BIGINT) AS k1, count(*) " +
        "AS c FROM orders GROUP BY 1) x FULL JOIN (SELECT CAST(CASE WHEN l_orderkey % 7 = 0 THEN " +
        "NULL ELSE l_orderkey % 100 END AS BIGINT) AS k1, count(*) AS c FROM lineitem GROUP BY " +
        "1) y ON x.k1 IS NOT DISTINCT FROM y.k1) j) w",
      false,
      "fulljoin"
    )
  )

  /** [[Merged]]'s statements as written, each answering its own rows: answer checks only, their
    * facts and plans not asserted. Their windows' (fj3w: GROUP BY's) output is the answer, so the
    * cost gathers it, or their input, into one task.
    */
  val MergedAsWritten: List[DiffQuery] = List(
    DiffQuery(
      "fj1w",
      "SELECT * FROM (SELECT CASE WHEN x.k1 IS NOT NULL THEN x.k1 ELSE y.k1 END AS m1, CASE WHEN " +
        "x.k2 IS NOT NULL THEN x.k2 ELSE y.k2 END AS m2, x.c AS xc, y.c AS yc FROM (SELECT " +
        "l_partkey AS k1, l_shipdate AS k2, sum(sum(l_quantity)) OVER (PARTITION BY l_partkey " +
        "ORDER BY l_shipdate) AS c FROM lineitem WHERE l_shipmode = 'MAIL' GROUP BY 1, 2) x FULL " +
        "JOIN (SELECT l_partkey AS k1, l_shipdate AS k2, sum(sum(l_quantity)) OVER (PARTITION BY " +
        "l_partkey ORDER BY l_shipdate) AS c FROM lineitem WHERE l_shipmode = 'SHIP' GROUP BY 1, " +
        "2) y ON x.k1 = y.k1 AND x.k2 = y.k2) j QUALIFY max(xc) OVER (PARTITION BY m1 ORDER BY " +
        "m2) > coalesce(yc, 0)",
      false,
      "fulljoin"
    ),
    DiffQuery(
      "fj2w",
      "SELECT m, xs, yn, sum(xs) OVER (PARTITION BY m) AS t FROM (SELECT COALESCE(y.k1, x.k1) AS " +
        "m, x.s AS xs, y.n AS yn FROM (SELECT o_custkey AS k1, sum(o_totalprice) AS s FROM " +
        "orders WHERE o_orderpriority = '1-URGENT' GROUP BY 1) x FULL JOIN (SELECT o_custkey AS " +
        "k1, count(*) AS n FROM orders WHERE o_orderstatus = 'F' GROUP BY 1) y ON x.k1 = y.k1) j",
      false,
      "fulljoin"
    ),
    DiffQuery(
      "fj3w",
      "SELECT m, count(*) AS a1, sum(xs) AS a2 FROM (SELECT CASE WHEN x.k1 IS NULL THEN y.k1 " +
        "ELSE x.k1 END AS m, x.s AS xs FROM (SELECT l_suppkey AS k1, sum(l_extendedprice) AS s " +
        "FROM lineitem WHERE l_returnflag = 'R' GROUP BY 1) x FULL JOIN (SELECT l_suppkey AS k1, " +
        "sum(l_tax) AS s FROM lineitem WHERE l_quantity < 10 GROUP BY 1) y ON x.k1 = y.k1) j " +
        "GROUP BY m",
      false,
      "fulljoin"
    ),
    DiffQuery(
      "fj4w",
      "SELECT m, xc, yc, sum(xc) OVER (PARTITION BY m) AS t FROM (SELECT COALESCE(x.k1, y.k1) AS " +
        "m, x.c AS xc, y.c AS yc FROM (SELECT CAST(CASE WHEN o_orderkey % 5 = 0 THEN NULL ELSE " +
        "o_orderkey % 100 END AS BIGINT) AS k1, count(*) AS c FROM orders GROUP BY 1) x FULL " +
        "JOIN (SELECT CAST(CASE WHEN l_orderkey % 7 = 0 THEN NULL ELSE l_orderkey % 100 END AS " +
        "BIGINT) AS k1, count(*) AS c FROM lineitem GROUP BY 1) y ON x.k1 = y.k1) j",
      false,
      "fulljoin"
    ),
    DiffQuery(
      "fj5w",
      "SELECT m, xc, yc, sum(xc) OVER (PARTITION BY m) AS t FROM (SELECT COALESCE(x.k1, y.k1) AS " +
        "m, x.c AS xc, y.c AS yc FROM (SELECT CAST(CASE WHEN o_orderkey % 5 = 0 THEN NULL ELSE " +
        "o_orderkey % 100 END AS BIGINT) AS k1, count(*) AS c FROM orders GROUP BY 1) x FULL " +
        "JOIN (SELECT CAST(CASE WHEN l_orderkey % 7 = 0 THEN NULL ELSE l_orderkey % 100 END AS " +
        "BIGINT) AS k1, count(*) AS c FROM lineitem GROUP BY 1) y ON x.k1 IS NOT DISTINCT FROM " +
        "y.k1) j",
      false,
      "fulljoin"
    )
  )

  /** Statements whose facts must hold no merged column, with why: a pair of other types (a cast on
    * one side, fjn1), a COALESCE of three (fjn2), a CASE that answers the other side (fjn3). Each
    * partitions a window on that column, which must not be placed as a merge.
    */
  val MergedNot: List[(DiffQuery, String)] = List(
    DiffQuery(
      "fjn1",
      "SELECT COALESCE(x.k1, y.k1) AS m, x.c, y.c, count(*) OVER (PARTITION BY COALESCE(x.k1, " +
        "y.k1)) AS n FROM (SELECT CAST(l_linenumber AS INTEGER) AS k1, count(*) AS c FROM " +
        "lineitem GROUP BY 1) x FULL JOIN (SELECT CAST(o_orderkey % 9 AS BIGINT) AS k1, count(*) " +
        "AS c FROM orders GROUP BY 1) y ON x.k1 = y.k1",
      false,
      "fulljoin"
    ) -> "a pair of other types",
    DiffQuery(
      "fjn2",
      "SELECT COALESCE(x.k1, y.k1, -1) AS m, count(*) OVER (PARTITION BY COALESCE(x.k1, y.k1, " +
        "-1)) AS n FROM (SELECT l_suppkey AS k1 FROM lineitem WHERE l_quantity < 5 GROUP BY 1) x " +
        "FULL JOIN (SELECT ps_suppkey AS k1 FROM partsupp WHERE ps_availqty < 50 GROUP BY 1) y " +
        "ON x.k1 = y.k1",
      false,
      "fulljoin"
    ) -> "a COALESCE of three",
    DiffQuery(
      "fjn3",
      "SELECT CASE WHEN x.k1 IS NOT NULL THEN y.k1 ELSE x.k1 END AS m, count(*) OVER (PARTITION " +
        "BY CASE WHEN x.k1 IS NOT NULL THEN y.k1 ELSE x.k1 END) AS n FROM (SELECT l_suppkey AS " +
        "k1 FROM lineitem WHERE l_quantity < 5 GROUP BY 1) x FULL JOIN (SELECT ps_suppkey AS k1 " +
        "FROM partsupp WHERE ps_availqty < 50 GROUP BY 1) y ON x.k1 = y.k1",
      false,
      "fulljoin"
    ) -> "a CASE that answers the other side"
  )

  /** Statements for the subsets and the windows' shared keys: q97's shape on two keys (fp1); full
    * joins nested on a merged key (fp2); a window on some of an aggregate's groups (fp3, q89's
    * shape); a distinct on some of them (fp4); an inner join on two pairs grouped on one (fp5); a
    * window whose two calls share one key (fp6); a full join's merged key met by an inner join on
    * it, under a window partitioned on it (fp7); a window whose calls partition on two keys, on one
    * of them and on none, so that it shares no key and gathers (fp8); a median (which does not
    * decompose) grouped on two keys under a window partitioned on one of them, so the aggregate
    * runs whole over its input hashed on that key (fp9); an inner join on a plain pair and a cast
    * pair (an INTEGER column against a BIGINT one, the cast kept in the join's condition), grouped
    * on the plain pair's column (fp10) and on the cast pair's INTEGER column (fp11); an anti join
    * (fp12, a NOT EXISTS) and a mark join (fp13, an EXISTS read as a value) on two pairs, grouped
    * on one pair's column; a DISTINCT over three columns under a GROUP BY two of them (fp14); fp6's
    * window (fp15) and fp4's distinct (fp16) read by an aggregate of one row. fp7, fp9, fp15 and
    * fp16 end in such an aggregate, with a fingerprint of the rows it reads, as [[Merged]]'s
    * statements do and for the same reason: their window or distinct then runs where its input is
    * placed, not in one task.
    */
  val Partitionings: List[DiffQuery] = List(
    DiffQuery(
      "fp1",
      "SELECT sum(CASE WHEN x.k1 IS NOT NULL AND y.k1 IS NULL THEN 1 ELSE 0 END) AS a1, sum(CASE " +
        "WHEN x.k1 IS NULL AND y.k1 IS NOT NULL THEN 1 ELSE 0 END) AS a2, sum(CASE WHEN x.k1 IS " +
        "NOT NULL AND y.k1 IS NOT NULL THEN 1 ELSE 0 END) AS a3 FROM (SELECT o_custkey AS k1, " +
        "o_orderdate AS k2 FROM orders WHERE o_orderstatus = 'F' GROUP BY 1, 2) x FULL JOIN " +
        "(SELECT o_custkey AS k1, o_orderdate AS k2 FROM orders WHERE o_orderpriority = " +
        "'1-URGENT' GROUP BY 1, 2) y ON x.k1 = y.k1 AND x.k2 = y.k2",
      false,
      "fulljoin"
    ),
    DiffQuery(
      "fp2",
      "SELECT COALESCE(COALESCE(x.k1, y.k1), z.k1) AS m, x.c AS xc, y.c AS yc, z.c AS zc, " +
        "sum(z.c) OVER (PARTITION BY COALESCE(COALESCE(x.k1, y.k1), z.k1)) AS t FROM (SELECT " +
        "l_suppkey AS k1, count(*) AS c FROM lineitem WHERE l_shipmode = 'AIR' GROUP BY 1) x " +
        "FULL JOIN (SELECT l_suppkey AS k1, count(*) AS c FROM lineitem WHERE l_shipmode = " +
        "'RAIL' GROUP BY 1) y ON x.k1 = y.k1 FULL JOIN (SELECT ps_suppkey AS k1, count(*) AS c " +
        "FROM partsupp WHERE ps_availqty < 200 GROUP BY 1) z ON COALESCE(x.k1, y.k1) = z.k1",
      false,
      "fulljoin"
    ),
    DiffQuery(
      "fp3",
      "SELECT * FROM (SELECT l_returnflag AS k1, l_linestatus AS k2, l_shipmode AS k3, " +
        "sum(l_quantity) AS s, sum(sum(l_quantity)) OVER (PARTITION BY l_returnflag, l_shipmode) " +
        "AS t FROM lineitem GROUP BY 1, 2, 3) q WHERE s * 3 > t",
      false,
      "fulljoin"
    ),
    DiffQuery(
      "fp4",
      "SELECT DISTINCT k1, k3 FROM (SELECT l_returnflag AS k1, l_linestatus AS k2, l_shipmode AS " +
        "k3, sum(l_quantity) AS s FROM lineitem GROUP BY 1, 2, 3) q WHERE s > 1000",
      false,
      "fulljoin"
    ),
    DiffQuery(
      "fp5",
      "SELECT l_partkey AS k1, count(*) AS a1, sum(ps_supplycost) AS a2 FROM lineitem JOIN " +
        "partsupp ON l_partkey = ps_partkey AND l_suppkey = ps_suppkey GROUP BY l_partkey",
      false,
      "fulljoin"
    ),
    DiffQuery(
      "fp6",
      "SELECT l_orderkey, l_linenumber, sum(l_quantity) OVER (PARTITION BY l_orderkey, " +
        "l_suppkey) AS a1, count(*) OVER (PARTITION BY l_orderkey) AS a2 FROM lineitem WHERE " +
        "l_shipmode = 'MAIL'",
      false,
      "fulljoin"
    ),
    DiffQuery(
      "fp7",
      "SELECT count(*) AS b1, count(m) AS b2, sum(xs) AS b3, sum(ys) AS b4, sum(zc) AS b5, " +
        "sum(t) AS b6, sum(hash(m, xs, ys, zc, t)) AS fp FROM (SELECT m, xs, ys, zc, sum(xs) " +
        "OVER (PARTITION BY m) AS t FROM (SELECT COALESCE(x.k1, y.k1) AS m, x.s AS xs, y.s AS ys " +
        "FROM (SELECT l_partkey AS k1, sum(l_quantity) AS s FROM lineitem WHERE l_shipmode = " +
        "'AIR' AND l_quantity < 10 GROUP BY 1) x FULL JOIN (SELECT l_partkey AS k1, sum(l_tax) " +
        "AS s FROM lineitem WHERE l_shipmode = 'RAIL' AND l_quantity > 40 GROUP BY 1) y ON x.k1 " +
        "= y.k1) j JOIN (SELECT ps_partkey AS k1, ps_suppkey % 2 AS k2, count(*) AS zc FROM " +
        "partsupp WHERE ps_availqty < 5000 GROUP BY 1, 2) z ON j.m = z.k1) w",
      false,
      "fulljoin"
    ),
    DiffQuery(
      "fp8",
      "SELECT l_orderkey, l_linenumber, sum(l_quantity) OVER (PARTITION BY l_orderkey, " +
        "l_suppkey) AS a1, count(*) OVER (PARTITION BY l_orderkey) AS a2, max(l_extendedprice) " +
        "OVER () AS a3 FROM lineitem WHERE l_shipmode = 'RAIL'",
      false,
      "fulljoin"
    ),
    DiffQuery(
      "fp9",
      "SELECT count(*) AS b1, sum(m) AS b2, sum(t) AS b3, sum(hash(k1, k2, m, t)) AS fp FROM " +
        "(SELECT k1, k2, m, sum(m) OVER (PARTITION BY k1) AS t FROM (SELECT l_suppkey AS k1, " +
        "l_shipmode AS k2, median(l_quantity) AS m FROM lineitem GROUP BY 1, 2) q) w",
      false,
      "fulljoin"
    ),
    DiffQuery(
      "fp10",
      "SELECT l_suppkey AS k1, count(*) AS a1, sum(l_quantity) AS a2 FROM lineitem JOIN (SELECT " +
        "CAST(ps_partkey AS INTEGER) AS pk, ps_suppkey FROM partsupp WHERE ps_availqty < 5000) p " +
        "ON l_partkey = pk AND l_suppkey = ps_suppkey GROUP BY l_suppkey",
      false,
      "fulljoin"
    ),
    DiffQuery(
      "fp11",
      "SELECT pk AS k1, count(*) AS a1, sum(l_quantity) AS a2 FROM lineitem JOIN (SELECT " +
        "CAST(ps_partkey AS INTEGER) AS pk, ps_suppkey FROM partsupp WHERE ps_availqty < 5000) p " +
        "ON l_partkey = pk AND l_suppkey = ps_suppkey GROUP BY pk",
      false,
      "fulljoin"
    ),
    DiffQuery(
      "fp12",
      "SELECT l_suppkey AS k1, count(*) AS a1, sum(l_quantity) AS a2 FROM lineitem WHERE NOT " +
        "EXISTS (SELECT 1 FROM partsupp WHERE ps_partkey = l_partkey AND ps_suppkey = l_suppkey " +
        "AND ps_availqty < 1000) GROUP BY l_suppkey",
      false,
      "fulljoin"
    ),
    DiffQuery(
      "fp13",
      "SELECT k1, count(*) AS a1, sum(CASE WHEN e THEN 1 ELSE 0 END) AS a2 FROM (SELECT " +
        "l_partkey AS k1, EXISTS (SELECT 1 FROM partsupp WHERE ps_partkey = l_partkey AND " +
        "ps_suppkey = l_suppkey AND ps_availqty < 1000) AS e FROM lineitem) t GROUP BY k1",
      false,
      "fulljoin"
    ),
    DiffQuery(
      "fp14",
      "SELECT k1, k2, count(*) AS a1 FROM (SELECT DISTINCT l_suppkey AS k1, l_shipmode AS k2, " +
        "l_returnflag AS k3 FROM lineitem WHERE l_quantity < 30) d GROUP BY k1, k2",
      false,
      "fulljoin"
    ),
    DiffQuery(
      "fp15",
      "SELECT count(*) AS b1, sum(a1) AS b2, sum(a2) AS b3, sum(hash(l_orderkey, l_linenumber, " +
        "a1, a2)) AS fp FROM (SELECT l_orderkey, l_linenumber, sum(l_quantity) OVER (PARTITION " +
        "BY l_orderkey, l_suppkey) AS a1, count(*) OVER (PARTITION BY l_orderkey) AS a2 FROM " +
        "lineitem WHERE l_shipmode = 'MAIL') w",
      false,
      "fulljoin"
    ),
    DiffQuery(
      "fp16",
      "SELECT count(*) AS b1, count(k1) AS b2, count(k3) AS b3, sum(hash(k1, k3)) AS fp FROM " +
        "(SELECT DISTINCT k1, k3 FROM (SELECT l_returnflag AS k1, l_linestatus AS k2, l_shipmode " +
        "AS k3, sum(l_quantity) AS s FROM lineitem GROUP BY 1, 2, 3) q WHERE s > 1000) w",
      false,
      "fulljoin"
    )
  )

  /** Queries every run holds, whatever its seed and count: [[Raising]], [[Rollups]], [[OneNode]],
    * [[Reruns]], [[Shared]], [[SharedNot]], [[Merged]], [[MergedAsWritten]], [[MergedNot]], then
    * [[Partitionings]].
    */
  val Always: List[DiffQuery] =
    Raising ++ Rollups ++ OneNode.map(_._1) ++ Reruns.map(_._1) ++ Shared.map(_._1) ++
      SharedNot.map(_._1) ++ Merged ++ MergedAsWritten ++ MergedNot.map(_._1) ++ Partitionings

  /** TPC-H's tables, as dbgen generates them. */
  lazy val Tpch: Schema = Schema(
    Sources,
    Orders,
    List(
      (not, rnd) =>
        s"${not}EXISTS (SELECT 1 FROM lineitem WHERE l_orderkey = o_orderkey AND ${pick(rnd, Lineitem.preds)})",
      (not, rnd) =>
        s"o_custkey ${not}IN (SELECT c_custkey FROM customer WHERE ${pick(rnd, Customer.preds)})",
      (not, rnd) =>
        s"${not}EXISTS (SELECT 1 FROM customer WHERE c_custkey = o_custkey AND ${pick(rnd, Customer.preds)})"
    ),
    rnd =>
      val inner =
        s"SELECT l_suppkey AS k, l_quantity AS v FROM lineitem WHERE ${pick(rnd, Lineitem.preds)} UNION ALL " +
          s"SELECT ps_suppkey, CAST(ps_availqty AS DECIMAL(15, 2)) FROM partsupp WHERE ${pick(rnd, Partsupp.preds)}"
      s"SELECT k, count(*) AS a1, sum(v) AS a2 FROM ($inner) u GROUP BY k"
    ,
    rnd =>
      val inner =
        s"SELECT o_custkey AS k FROM orders WHERE ${pick(rnd, Orders.preds)} UNION " +
          s"SELECT c_custkey FROM customer WHERE ${pick(rnd, Customer.preds)}"
      s"SELECT k FROM ($inner) u"
    ,
    key => s"SELECT o_totalprice FROM orders WHERE o_orderkey = $key",
    seed => shared(seed, SharedCount),
    Always
  )

  /** The queries file `stage_sql_diff_test` reads: `<name>\t<ordered>\t<sql>` per line. */
  def tsv(queries: List[DiffQuery]): String =
    queries.map(q => s"${q.name}\t${if q.ordered then 1 else 0}\t${q.sql}\n").mkString

  private[engine] def pick[A](rnd: Random, xs: List[A]): A = xs(rnd.nextInt(xs.size))

  /** `n` distinct elements of `xs`, at most all of them, in `xs`'s order. */
  private def some[A](rnd: Random, xs: List[A], n: Int): List[A] =
    val chosen = rnd.shuffle(xs.indices.toList).take(math.min(n, xs.size)).toSet
    xs.zipWithIndex.collect { case (x, i) if chosen(i) => x }

  private def where(rnd: Random, s: Source): String =
    if rnd.nextInt(3) == 0 then ""
    else " WHERE " + some(rnd, s.preds, 1 + rnd.nextInt(2)).mkString(" AND ")

  /** A part's WHERE clause in the shared family: [[where]]'s, or one that keeps few rows (the
    * source's rare predicate), or one no row passes (its first unique key below zero).
    */
  private def partWhere(rnd: Random, s: Source): String =
    rnd.nextInt(6) match
      case 0 => s" WHERE ${s.rare}"
      case 1 => s" WHERE ${s.unique.head} < 0"
      case _ => where(rnd, s)

  /** An aggregate over `s`'s columns, as DuckDB's binder accepts it. */
  private def aggregate(rnd: Random, s: Source): String =
    val forms: List[() => String] = List(
      () => "count(*)",
      () => s"count(${pick(rnd, s.any)})",
      () => s"sum(${pick(rnd, s.decs)})",
      () => s"min(${pick(rnd, s.any)})",
      () => s"max(${pick(rnd, s.any)})",
      () => s"avg(${pick(rnd, s.decs)})",
      () => s"bool_or(${pick(rnd, s.preds)})",
      () => s"bool_and(${pick(rnd, s.preds)})",
      () => s"count(DISTINCT ${pick(rnd, s.ints)})",
      () => s"sum(CASE WHEN ${pick(rnd, s.preds)} THEN ${pick(rnd, s.decs)} ELSE 0 END)",
      () => s"median(${pick(rnd, s.decs)})"
    )
    pick(rnd, forms)()

  private def aggregates(rnd: Random, s: Source): List[String] =
    (1 to 1 + rnd.nextInt(3)).toList.map(i => s"${aggregate(rnd, s)} AS a$i")

  private def keyed(keys: List[String]): List[String] =
    keys.zipWithIndex.map((k, i) => s"$k AS k${i + 1}")

  private def query(family: String, rnd: Random, schema: Schema): (String, Boolean) =
    val s = pick(rnd, schema.sources)
    family match
      case "group" =>
        val keys    = some(rnd, s.keys, 1 + rnd.nextInt(2))
        val having  = if rnd.nextInt(3) == 0 then " HAVING count(*) > 1" else ""
        val ordered = rnd.nextInt(4) == 0
        val tail    = if ordered then s" ORDER BY ALL LIMIT ${10 + rnd.nextInt(90)}" else ""
        val select  = (keyed(keys) ++ aggregates(rnd, s)).mkString(", ")
        (s"SELECT $select FROM ${s.from}${where(rnd, s)} GROUP BY ${keys.mkString(", ")}$having$tail", ordered)
      case "global" =>
        (s"SELECT ${aggregates(rnd, s).mkString(", ")} FROM ${s.from}${where(rnd, s)}", true)
      case "distinct" =>
        val keys = some(rnd, s.keys, 1 + rnd.nextInt(2))
        (s"SELECT DISTINCT ${keyed(keys).mkString(", ")} FROM ${s.from}${where(rnd, s)}", false)
      case "topn" =>
        val cols = s.unique ++ some(rnd, s.any.filterNot(s.unique.contains), 2)
        (
          s"SELECT ${cols.mkString(", ")} FROM ${s.from}${where(rnd, s)} ORDER BY ALL LIMIT ${1 + rnd.nextInt(200)}",
          true
        )
      case "rows" =>
        val cols = s.unique ++ some(rnd, s.any.filterNot(s.unique.contains), 2)
        (s"SELECT ${cols.mkString(", ")} FROM ${s.from} WHERE ${s.rare}", false)
      case "semi" =>
        val outer = schema.semiTable
        val key   = pick(rnd, outer.keys)
        val not   = if rnd.nextBoolean() then "NOT " else ""
        val cond  = schema.semi(rnd.nextInt(schema.semi.size))(not, rnd)
        val aggs  = aggregates(rnd, outer).mkString(", ")
        (s"SELECT $key AS k1, $aggs FROM ${outer.from} WHERE $cond GROUP BY $key", false)
      case "window" =>
        val key   = pick(rnd, s.keys)
        val value = pick(rnd, s.decs)
        val rank  = s.unique.mkString(", ")
        val inner =
          s"SELECT $key AS k1, ${s.unique.mkString(", ")}, row_number() OVER (PARTITION BY $key ORDER BY $rank) AS rn, " +
            s"sum($value) OVER (PARTITION BY $key) AS total FROM ${s.from}${where(rnd, s)}"
        (s"SELECT * FROM ($inner) w WHERE rn <= ${1 + rnd.nextInt(3)}", false)
      case "union" =>
        val all = rnd.nextBoolean()
        if all then (schema.unionAll(rnd), false) else (schema.union(rnd), false)
      case "cte" =>
        val key   = pick(rnd, s.keys)
        val value = pick(rnd, s.decs)
        val cte   =
          s"WITH t AS MATERIALIZED (SELECT $key AS g, sum($value) AS s, count(*) AS n FROM ${s.from} GROUP BY $key)"
        if rnd.nextBoolean() then
          (
            s"$cte SELECT count(*) AS a1, sum(s) AS a2, max(n) AS a3 FROM t WHERE s > (SELECT avg(s) FROM t)",
            true
          )
        else (s"$cte SELECT a.g, a.s, b.n FROM t a JOIN t b ON a.g = b.g WHERE a.n > 1", false)
      case _ =>
        val key      = pick(rnd, s.keys)
        val value    = pick(rnd, s.decs)
        val other    = pick(rnd, schema.sources.filter(_.decs.nonEmpty))
        val scale    = 2 + rnd.nextInt(50)
        val subquery =
          if rnd.nextBoolean() then
            s"(SELECT avg(${pick(rnd, other.decs)}) * $scale FROM ${other.from})"
          else s"(${schema.lookup(1 + rnd.nextInt(7))}) * $scale"
        (
          s"SELECT $key AS k1, sum($value) AS a1 FROM ${s.from} GROUP BY $key HAVING sum($value) > $subquery",
          false
        )
