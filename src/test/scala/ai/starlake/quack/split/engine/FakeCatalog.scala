package ai.starlake.quack.split.engine

import ai.starlake.quack.split.*

/** A DuckLake catalog holding TPC-H at about SF100, metadata only: each table's columns, its files
  * (of `fileBytes` bytes each) and their statistics. A table's `sorted` column holds disjoint
  * ranges in its files, as a table written in key order does (even ones, or each file's own when
  * the table gives `bounds`); every other column holds, in every file, the whole range of its
  * values, so no cut on it reads less than everything.
  */
final class FakeCatalog(val tables: List[FakeCatalog.Table]) extends SplitCatalogReads:
  import FakeCatalog.*

  private val byId = tables.zipWithIndex.map((t, i) => (i + 1).toLong -> t).toMap

  private def table(id: Long): Table = byId(id)

  def tableId(schema: String, table: String, snapshot: Long): Option[Long] =
    Option
      .when(schema == "main")(())
      .flatMap(_ => byId.collectFirst { case (id, t) if t.name == table => id })

  def tableStats(tableId: Long): Option[TableStats] =
    val t = table(tableId)
    Some(TableStats(t.rows, t.files.toLong * t.fileBytes))

  def columns(tableId: Long, snapshot: Long): List[CatalogColumn] =
    table(tableId).columns.zipWithIndex.map { case ((name, ducklakeType), i) =>
      CatalogColumn(tableId * 100 + i, name, ducklakeType)
    }

  def files(tableId: Long, snapshot: Long): List[DataFileInfo] =
    val t = table(tableId)
    (0 until t.files).toList.map { i =>
      DataFileInfo(tableId * 10000 + i, t.fileBytes, t.rows / t.files, tableId * 10000 + i)
    }

  def columnStats(
      tableId: Long,
      columnIds: List[Long],
      files: List[DataFileInfo]
  ): Map[Long, List[FileStat]] =
    val t    = table(tableId)
    val cols = columns(tableId, 0)
    columnIds.map { id =>
      val (name, ducklakeType) = cols.find(_.id == id).map(c => c.name -> c.ducklakeType).get
      id -> files.map { f =>
        val i        = (f.id - tableId * 10000).toInt
        val (lo, hi) =
          if t.sorted.contains(name) && t.bounds.nonEmpty then
            (t.bounds(i).lo.map(_.toString).orNull, t.bounds(i).hi.map(_.toString).orNull)
          else if t.sorted.contains(name) then
            val per = t.keys / t.files
            ((i * per + 1).toString, ((i + 1) * per).toString)
          else
            ducklakeType match
              case "date"                       => ("1992-01-01", "1998-12-31")
              case d if d.startsWith("decimal") => ("0.00", "1000000.00")
              case "int32" | "int64"            => ("0", "1000000000")
              case _                            => (null, null)
        val nulls =
          if t.sorted.contains(name) && t.bounds.nonEmpty then t.bounds(i).nulls else 0L
        FileStat(f.id, Option(lo), Option(hi), exact = lo != null, nullCount = Some(nulls))
      }
    }.toMap

  def partitionColumns(tableId: Long, snapshot: Long): List[Long] = Nil

  def sortExpressions(tableId: Long, snapshot: Long): List[String] = table(tableId).sorted.toList

object FakeCatalog:

  /** A file's least and greatest value of a column (None when it holds only NULLs there) and its
    * NULLs in it.
    */
  final case class FileBounds(lo: Option[Long], hi: Option[Long], nulls: Long)

  /** A table: its rows, its files and their bytes, its columns with their DuckLake types, the
    * column its files are written in order of and how many values that column takes; and, when not
    * empty, that column's statistics in each file, in file order (a skewed key spans several files,
    * the NULLs sort last), instead of even ranges and no NULL.
    */
  final case class Table(
      name: String,
      rows: Long,
      files: Int,
      fileBytes: Long,
      columns: List[(String, String)],
      sorted: Option[String],
      keys: Long,
      bounds: Vector[FileBounds] = Vector.empty
  ):
    require(bounds.isEmpty || bounds.size == files, s"$name: one pair of bounds per file")

  private val Mib = 1024L * 1024

  private def cols(spec: String): List[(String, String)] =
    spec.trim.split("\\s*,\\s*(?=[a-z_]+:)").toList.map { c =>
      val Array(name, t) = c.split(":")
      name -> t
    }

  /** TPC-H at SF100: lineitem 600M rows in 96 files (24 GiB), orders 150M in 24 (6 GiB), partsupp
    * 80M in 16 (4 GiB), customer 15M in 5 (1.25 GiB), part 20M in 4 (896 MiB, under the small table
    * limit), supplier 1M in one file (80 MiB), nation and region one small file each.
    */
  val TpchSf100: FakeCatalog = new FakeCatalog(
    List(
      Table(
        "lineitem",
        600000000L,
        96,
        256 * Mib,
        cols(
          "l_orderkey:int64, l_partkey:int64, l_suppkey:int64, l_linenumber:int64, l_quantity:decimal(15,2), " +
            "l_extendedprice:decimal(15,2), l_discount:decimal(15,2), l_tax:decimal(15,2), l_returnflag:varchar, " +
            "l_linestatus:varchar, l_shipdate:date, l_commitdate:date, l_receiptdate:date, l_shipinstruct:varchar, " +
            "l_shipmode:varchar, l_comment:varchar"
        ),
        Some("l_orderkey"),
        150000000L
      ),
      Table(
        "orders",
        150000000L,
        24,
        256 * Mib,
        cols(
          "o_orderkey:int64, o_custkey:int64, o_orderstatus:varchar, o_totalprice:decimal(15,2), o_orderdate:date, " +
            "o_orderpriority:varchar, o_clerk:varchar, o_shippriority:int32, o_comment:varchar"
        ),
        Some("o_orderkey"),
        150000000L
      ),
      Table(
        "partsupp",
        80000000L,
        16,
        256 * Mib,
        cols(
          "ps_partkey:int64, ps_suppkey:int64, ps_availqty:int64, ps_supplycost:decimal(15,2), ps_comment:varchar"
        ),
        Some("ps_partkey"),
        20000000L
      ),
      Table(
        "customer",
        15000000L,
        5,
        256 * Mib,
        cols(
          "c_custkey:int64, c_name:varchar, c_address:varchar, c_nationkey:int32, c_phone:varchar, " +
            "c_acctbal:decimal(15,2), c_mktsegment:varchar, c_comment:varchar"
        ),
        Some("c_custkey"),
        15000000L
      ),
      Table(
        "part",
        20000000L,
        4,
        224 * Mib,
        cols(
          "p_partkey:int64, p_name:varchar, p_mfgr:varchar, p_brand:varchar, p_type:varchar, p_size:int32, " +
            "p_container:varchar, p_retailprice:decimal(15,2), p_comment:varchar"
        ),
        Some("p_partkey"),
        20000000L
      ),
      Table(
        "supplier",
        1000000L,
        1,
        80 * Mib,
        cols(
          "s_suppkey:int64, s_name:varchar, s_address:varchar, s_nationkey:int32, s_phone:varchar, " +
            "s_acctbal:decimal(15,2), s_comment:varchar"
        ),
        Some("s_suppkey"),
        1000000L
      ),
      Table(
        "nation",
        25L,
        1,
        4096L,
        cols("n_nationkey:int32, n_name:varchar, n_regionkey:int32, n_comment:varchar"),
        None,
        25L
      ),
      Table(
        "region",
        5L,
        1,
        2048L,
        cols("r_regionkey:int32, r_name:varchar, r_comment:varchar"),
        None,
        5L
      )
    )
  )
