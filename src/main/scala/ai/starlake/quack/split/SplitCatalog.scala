package ai.starlake.quack.split

import ai.starlake.quack.ondemand.catalog.DuckLakeCatalogReader
import ai.starlake.sql.IdentifierFold
import com.github.benmanes.caffeine.cache.{Cache, Caffeine}

import java.sql.ResultSet
import java.util.concurrent.TimeUnit
import javax.sql.DataSource
import scala.jdk.CollectionConverters.*

/** A column of a table at a snapshot (top-level columns only). */
final case class CatalogColumn(id: Long, name: String, ducklakeType: String)

/** A data file of a table visible at a snapshot. Compaction replaces files with one backdated to
  * the earliest of their begin snapshots, so at a snapshot older than the compaction a merged file
  * may also hold rows committed later: its counts are upper bounds. `pathHash` is Postgres's 64-bit
  * `hashtextextended` of the file's path as the catalog stores it: DuckLake names each data file it
  * writes with a fresh UUID, so for those it tells apart files that share an id in two catalogs (a
  * file registered with `ducklake_add_data_files`, superuser only, keeps the caller's own path).
  */
final case class DataFileInfo(id: Long, sizeBytes: Long, recordCount: Long, pathHash: Long)

/** One file's statistics of one column, as DuckLake wrote them; `exact` when both bounds are, and
  * `nullCount` the NULLs it counted (None when it stored none). A merged file's statistics cover
  * every row it holds, so at a snapshot older than its compaction they may include later rows: they
  * bound the visible rows, loosely.
  */
final case class FileStat(
    fileId: Long,
    min: Option[String],
    max: Option[String],
    exact: Boolean,
    nullCount: Option[Long]
)

/** A table's row count (its files' rows and its inlined rows) and its files' bytes, as DuckLake
  * keeps them current (not per snapshot).
  */
final case class TableStats(recordCount: Long, fileSizeBytes: Long)

/** What the split planner reads of a DuckLake catalog at one snapshot: metadata only, never data.
  */
trait SplitCatalogReads:
  def tableId(schema: String, table: String, snapshot: Long): Option[Long]
  def tableStats(tableId: Long): Option[TableStats]

  def columns(tableId: Long, snapshot: Long): List[CatalogColumn]
  def files(tableId: Long, snapshot: Long): List[DataFileInfo]

  /** Each column's statistics of `files` (a list [[files]] answered), in the files' order: a file
    * without a statistics row for the column (or deleted since its listing, or whose id now names
    * another path) has none. Every column asked for is a key.
    */
  def columnStats(
      tableId: Long,
      columnIds: List[Long],
      files: List[DataFileInfo]
  ): Map[Long, List[FileStat]]
  def partitionColumns(tableId: Long, snapshot: Long): List[Long]
  def sortExpressions(tableId: Long, snapshot: Long): List[String]

/** What the split decision reads of a catalog besides the planner's reads: the current snapshot,
  * which a plan pins, and the gate's table sizes.
  */
trait SplitCatalogAccess extends SplitCatalogReads:
  def currentSnapshot(): Option[Long]

  /** What [[currentSizes]] would answer, from its cache alone, when every name is in the cache;
    * None as soon as one is not. Never touches Postgres, so the decision asks it without the
    * catalog's permit.
    */
  def cachedSizes(names: Set[(String, String)]): Option[Map[(String, String), Long]]

  /** The bytes of the data files of each named table live now in a top-level schema, as DuckLake
    * keeps them current in `ducklake_table_stats` (0 for a table with none), keyed by the names
    * folded as DuckDB folds identifiers. A name with no such table is absent.
    */
  def currentSizes(names: Set[(String, String)]): Map[(String, String), Long]

/** The catalog's metadata tables over JDBC (the tenant-db's Postgres database).
  *
  * File lists are read at every call, never cached: compaction (`merge_adjacent_files`,
  * `flush_inlined_data`, `rewrite_data_files`, which QoD's maintenance runs on a schedule)
  * hard-deletes data-file rows and adds a merged file backdated to the earliest begin snapshot, so
  * the files visible at a fixed snapshot change. Column statistics are cached by catalog, data file
  * (its id and its path's hash) and column id: DuckLake writes a file's statistics rows once, with
  * the file, and never reuses a file id within a catalog (a recreated or restored one aside,
  * below), so a file without a row for a column (one added after the file was written) never gains
  * one and its absence is cached too. [[columnStats]] takes the file list its caller read, answers
  * from the cache and reads every missing pair of one table in one statement, on the files whose id
  * and path hash both match, so its answer belongs to that list. The catalog's statistics table has
  * no index on the table or the column, so each such read scans it whole: the planner reads a
  * table's filter columns in one, and the big table's candidates in one more, on the files its
  * filters leave. An entry lives [[SplitCatalog.CacheMinutes]] from its read, a backstop for a
  * later in-place rewrite of statistics: nothing is cached from a catalog before its v1.1 migration
  * (the one in-place change DuckLake has made, clearing the bounds of retyped columns), since the
  * statistics read selects `min_is_exact`, which that migration adds, so a catalog awaiting it
  * fails every statistics read.
  *
  * The cache is one for the whole process, shared by every SplitCatalog and bounded by an estimate
  * of its heap bytes, [[SplitCatalog.MaxCacheBytes]] for the whole manager, however many catalogs
  * it plans on. File ids are unique only within one catalog database: a branch's catalog copies its
  * parent's `ducklake_*` tables, `next_file_id` included, so parent and branch allocate the same
  * new ids for different files; a catalog database recreated under the same name, which the same
  * tenant-db row keeps (QoD's init or the spawn script's `createDatabase` stamp recreating a
  * dropped one), starts its ids over; one restored from an older dump allocates again the ids given
  * since. So a key carries `catalogKey`, which the caller builds from the catalog's server and
  * database name, and the file's id and its path's hash ([[DataFileInfo.pathHash]]): DuckLake names
  * each data file it writes with a fresh UUID, so two such files sharing an id under one key, from
  * a branch or from a recreated or restored catalog, differ in their paths. A file added with
  * `ducklake_add_data_files` keeps its own path, so a catalog recreated under the same key that
  * re-adds the same external path at the same file id within the cache's expiry, after the file was
  * rewritten in place, can read the old entry; the cost is sizing and cut bounds only, never which
  * rows are read. The entries of a catalog no longer read leave by expiry or by the bound.
  *
  * An instance holds nothing but `ds` and `catalogKey`: drop it with the reader whose data source
  * it reads through. `CatalogReaders` closes a reader's Hikari pool on idle eviction and on a
  * tenant-db change or delete, and an instance kept longer reads a closed pool. [[tableId]] takes
  * catalog-entry names (the planning call's `schema` and `table`, as DuckDB resolved them), never
  * names from the statement's text: it compares them exactly.
  *
  * Every read goes through [[DuckLakeCatalogReader.boundedQuery]], as the catalog reader's
  * statement-path reads do: [[SplitCatalog.QueryTimeoutSec]] for the server to cancel the query,
  * and a network timeout 2 s longer for a server that stops answering. `ds` must restore a
  * connection's network timeout when it is handed back, as the reader's Hikari pool does (the
  * planner passes `DuckLakeCatalogReader.dataSource`); taking a connection is bounded by the pool
  * (5 s for the reader's). No read runs inside a cache computation.
  */
final class SplitCatalog(ds: DataSource, catalogKey: String) extends SplitCatalogAccess:
  import SplitCatalog.*

  def currentSnapshot(): Option[Long] =
    DuckLakeCatalogReader.maxSnapshotIdBounded(ds, QueryTimeoutSec)

  def tableId(schema: String, table: String, snapshot: Long): Option[Long] =
    read(
      s"""SELECT t.table_id FROM ducklake_table t
         |JOIN ducklake_schema s ON s.schema_id = t.schema_id
         |WHERE s.schema_name = ? AND t.table_name = ? AND s.parent_schema_id IS NULL
         |  AND ${visible("s")} AND ${visible("t")}""".stripMargin,
      schema,
      table,
      snapshot,
      snapshot,
      snapshot,
      snapshot
    )(_.getLong(1)).headOption

  def tableStats(tableId: Long): Option[TableStats] =
    read(
      "SELECT record_count, file_size_bytes FROM ducklake_table_stats WHERE table_id = ?",
      tableId
    )(rs => TableStats(rs.getLong(1), rs.getLong(2))).headOption

  /** The gate's sizes (spec, step 2): never summed from `ducklake_data_file`. A size is reused for
    * [[SplitCatalog.SizeSeconds]], an absence too; the names missing from the cache, at most
    * [[SplitCatalog.MaxSizeNames]] in all, are read in one statement.
    */
  def currentSizes(names: Set[(String, String)]): Map[(String, String), Long] =
    val asked   = sizeNames(names)
    val cached  = cachedOf(asked).toMap
    val missing = asked.filterNot(cached.contains)
    val fresh   =
      if missing.isEmpty then Map.empty[(String, String), Option[Long]] else readSizes(missing)
    fresh.foreach((n, size) => sizes.put(sizeKey(n), size))
    (cached ++ fresh).collect { case (n, Some(bytes)) => n -> bytes }

  def cachedSizes(names: Set[(String, String)]): Option[Map[(String, String), Long]] =
    val asked  = sizeNames(names)
    val cached = cachedOf(asked)
    if cached.length < asked.length then None
    else Some(cached.collect { case (n, Some(bytes)) => n -> bytes }.toMap)

  /** The names a size read asks for: folded as DuckDB folds identifiers, once each, at most
    * [[SplitCatalog.MaxSizeNames]].
    */
  private def sizeNames(names: Set[(String, String)]): List[(String, String)] =
    names.toList
      .map((schema, table) => (IdentifierFold.fold(schema), IdentifierFold.fold(table)))
      .distinct
      .take(MaxSizeNames)

  private def sizeKey(name: (String, String)): SizeKey = SizeKey(catalogKey, name._1, name._2)

  private def cachedOf(asked: List[(String, String)]): List[((String, String), Option[Long])] =
    asked.flatMap(n => Option(sizes.getIfPresent(sizeKey(n))).map(n -> _))

  /** One statement for every name: Postgres's `lower` narrows the rows, [[IdentifierFold]] keeps
    * those DuckDB would bind.
    */
  private def readSizes(names: List[(String, String)]): Map[(String, String), Option[Long]] =
    val pairs = names.map(_ => "(lower(?), lower(?))").mkString(", ")
    val rows  = read(
      s"""SELECT s.schema_name, t.table_name, COALESCE(st.file_size_bytes, 0) FROM ducklake_table t
         |JOIN ducklake_schema s ON s.schema_id = t.schema_id
         |LEFT JOIN ducklake_table_stats st ON st.table_id = t.table_id
         |WHERE t.end_snapshot IS NULL AND s.end_snapshot IS NULL AND s.parent_schema_id IS NULL
         |  AND (lower(s.schema_name), lower(t.table_name)) IN ($pairs)""".stripMargin,
      names.flatMap((schema, table) => List(schema, table))*
    )(rs => (rs.getString(1), rs.getString(2), rs.getLong(3)))
    names.map { n =>
      n -> rows.collect {
        case (schema, table, bytes)
            if IdentifierFold.same(schema, n._1) && IdentifierFold.same(table, n._2) =>
          bytes
      }.maxOption
    }.toMap

  def columns(tableId: Long, snapshot: Long): List[CatalogColumn] =
    read(
      s"""SELECT c.column_id, c.column_name, c.column_type FROM ducklake_column c
         |WHERE c.table_id = ? AND c.parent_column IS NULL AND ${visible("c")}
         |ORDER BY c.column_order""".stripMargin,
      tableId,
      snapshot,
      snapshot
    )(rs => CatalogColumn(rs.getLong(1), rs.getString(2), rs.getString(3)))

  def files(tableId: Long, snapshot: Long): List[DataFileInfo] =
    read(
      s"""SELECT f.data_file_id, f.file_size_bytes, f.record_count, hashtextextended(f.path, 0)
         |FROM ducklake_data_file f
         |WHERE f.table_id = ? AND ${visible("f")}""".stripMargin,
      tableId,
      snapshot,
      snapshot
    )(rs => DataFileInfo(rs.getLong(1), rs.getLong(2), rs.getLong(3), rs.getLong(4)))

  def columnStats(
      tableId: Long,
      columnIds: List[Long],
      files: List[DataFileInfo]
  ): Map[Long, List[FileStat]] =
    val columns = columnIds.distinct
    val keys    = for column <- columns; file <- files yield key(file, column)
    val cached  = stats.getAllPresent(keys.asJava).asScala.toMap
    val missing = keys.filterNot(cached.contains)
    val fresh   =
      if missing.isEmpty then Map.empty[StatKey, Option[FileStat]]
      else
        // All missing columns of all missing files: cached pairs among them are read again, unused.
        val missingFiles = missing.map(k => (k.fileId, k.pathHash)).distinct
        val found        = readStats(tableId, missing.map(_.columnId).distinct, missingFiles)
          .map((column, pathHash, stat) =>
            StatKey(catalogKey, stat.fileId, pathHash, column) -> stat
          )
          .toMap
        missing.map(k => k -> found.get(k)).toMap
    fresh.foreach((k, stat) => stats.put(k, stat))
    val known = cached ++ fresh
    columns.map(column => column -> files.flatMap(f => known.get(key(f, column)).flatten)).toMap

  private def key(file: DataFileInfo, column: Long): StatKey =
    StatKey(catalogKey, file.id, file.pathHash, column)

  def partitionColumns(tableId: Long, snapshot: Long): List[Long] =
    read(
      s"""SELECT pc.column_id FROM ducklake_partition_info p
         |JOIN ducklake_partition_column pc
         |  ON pc.partition_id = p.partition_id AND pc.table_id = p.table_id
         |WHERE p.table_id = ? AND ${visible("p")}
         |ORDER BY pc.partition_key_index""".stripMargin,
      tableId,
      snapshot,
      snapshot
    )(_.getLong(1))

  def sortExpressions(tableId: Long, snapshot: Long): List[String] =
    read(
      s"""SELECT se.expression FROM ducklake_sort_info si
         |JOIN ducklake_sort_expression se ON se.sort_id = si.sort_id AND se.table_id = si.table_id
         |WHERE si.table_id = ? AND ${visible("si")}
         |ORDER BY se.sort_key_index""".stripMargin,
      tableId,
      snapshot,
      snapshot
    )(_.getString(1))

  // Statistics of the files given as (id, path hash) whose catalog row holds both: a file id the
  // catalog gave another path since its listing reads as holding none. NULL flags: rows from before
  // the catalog's v1.1 migration (which cleared the candidate types' inexact bounds) or Parquet
  // added without them; Parquet truncates only string and binary bounds. One array parameter per
  // list, so the number of files does not meet the JDBC limit on bind parameters.
  private def readStats(
      tableId: Long,
      columnIds: List[Long],
      files: List[(Long, Long)]
  ): List[(Long, Long, FileStat)] =
    read(
      """SELECT st.column_id, g.path_hash, st.data_file_id, st.min_value, st.max_value,
         |       coalesce(st.min_is_exact, true) AND coalesce(st.max_is_exact, true), st.null_count
         |FROM unnest(?::bigint[], ?::bigint[]) AS g(data_file_id, path_hash)
         |JOIN ducklake_data_file f
         |  ON f.data_file_id = g.data_file_id AND hashtextextended(f.path, 0) = g.path_hash
         |JOIN ducklake_file_column_stats st ON st.data_file_id = f.data_file_id
         |WHERE st.table_id = ? AND st.column_id = ANY(?)""".stripMargin,
      files.map(_._1).toArray,
      files.map(_._2).toArray,
      tableId,
      columnIds.toArray
    )(rs =>
      (
        rs.getLong(1),
        rs.getLong(2),
        FileStat(
          rs.getLong(3),
          Option(rs.getString(4)),
          Option(rs.getString(5)),
          rs.getBoolean(6),
          Option(rs.getObject(7)).map(_ => rs.getLong(7))
        )
      )
    )

  /** Visible at the snapshot bound by the next two parameters. */
  private def visible(alias: String): String =
    s"$alias.begin_snapshot <= ? AND ($alias.end_snapshot IS NULL OR $alias.end_snapshot > ?)"

  private def read[A](sql: String, params: Any*)(row: ResultSet => A): List[A] =
    DuckLakeCatalogReader.boundedQuery(ds, QueryTimeoutSec, sql, params*)(row)

object SplitCatalog:

  /** Bound on each metadata read, in seconds: the planning runs on a statement's path. */
  val QueryTimeoutSec: Int = 3

  /** Heap bytes the cached statistics of every SplitCatalog of the process may take together, by
    * [[entryBytes]] (plan A may make it a setting).
    */
  val MaxCacheBytes: Long = 64L * 1024 * 1024

  /** Heap bytes of a cached statistic besides its bounds' text: the cache's entry and its map node,
    * the key (three longs and the catalog key's reference, the key's text being shared) and the
    * statistic with its options; also what a cached absence weighs.
    */
  val EntryBytes: Int = 256

  /** Heap bytes of a bound besides its characters: its option, the String and its array. */
  val TextBytes: Int = 56

  val CacheMinutes: Long = 10L

  /** Most table names one size read asks for: a statement naming more is sized on these. */
  val MaxSizeNames: Int = 1000

  /** Seconds a table's size is reused: the gate's sizes are at most this stale. */
  val SizeSeconds: Long = 10L

  /** Sizes the process keeps, about 250 bytes each. */
  val MaxSizeEntries: Long = 20000L

  private final case class SizeKey(catalog: String, schema: String, table: String)

  // The gate's table sizes, after currentSizes reads them. None: no live table of that name.
  private val sizes: Cache[SizeKey, Option[Long]] = Caffeine
    .newBuilder()
    .maximumSize(MaxSizeEntries)
    .expireAfterWrite(SizeSeconds, TimeUnit.SECONDS)
    .build[SizeKey, Option[Long]]()

  /** Estimated heap bytes of one cached statistic: two bytes a character, as a String stores two
    * when its text is not Latin-1.
    */
  def entryBytes(stat: FileStat): Int =
    EntryBytes + stat.min.fold(0)(textBytes) + stat.max.fold(0)(textBytes)

  private def textBytes(text: String): Int = TextBytes + 2 * text.length

  /** A cached statistic's key: the catalog database, the data file (its id and its path's hash) and
    * the column.
    */
  private final case class StatKey(catalog: String, fileId: Long, pathHash: Long, columnId: Long)

  // The process's one statistics cache, after the bounds it reads. None: the file holds no
  // statistics row for the column.
  private val stats: Cache[StatKey, Option[FileStat]] = Caffeine
    .newBuilder()
    .maximumWeight(MaxCacheBytes)
    .weigher((_: StatKey, v: Option[FileStat]) => v.fold(EntryBytes)(entryBytes))
    .expireAfterWrite(CacheMinutes, TimeUnit.MINUTES)
    .build[StatKey, Option[FileStat]]()
