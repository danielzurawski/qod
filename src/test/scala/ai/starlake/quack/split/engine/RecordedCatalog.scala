package ai.starlake.quack.split.engine

import ai.starlake.quack.split.{
  CatalogColumn,
  DataFileInfo,
  FileStat,
  SplitCatalogAccess,
  TableStats
}
import ai.starlake.sql.IdentifierFold
import io.circe.parser.parse
import io.circe.syntax.*
import io.circe.{Decoder, Encoder}

/** A DuckLake catalog's metadata as the planner reads it, recorded once from a live catalog
  * ([[RecordedCatalog.record]]) and served from that record, so a plan made over it needs no
  * Postgres and no node. The record holds one snapshot; every read answers it whatever snapshot it
  * names.
  */
final class RecordedCatalog(record: RecordedCatalog.Record) extends SplitCatalogAccess:
  import RecordedCatalog.*

  private val byId: Map[Long, RecordedTable] = record.tables.map(t => t.id -> t).toMap

  private def named(schema: String, table: String): Option[RecordedTable] =
    record.tables.find(t =>
      IdentifierFold.same(t.schema, schema) && IdentifierFold.same(t.name, table)
    )

  def currentSnapshot(): Option[Long] = Some(record.snapshot)

  def cachedSizes(names: Set[(String, String)]): Option[Map[(String, String), Long]] =
    Some(currentSizes(names))

  def currentSizes(names: Set[(String, String)]): Map[(String, String), Long] =
    names.flatMap { (schema, table) =>
      named(schema, table).map(t =>
        (IdentifierFold.fold(schema), IdentifierFold.fold(table)) -> t.stats.fileSizeBytes
      )
    }.toMap

  def tableId(schema: String, table: String, snapshot: Long): Option[Long] =
    named(schema, table).map(_.id)

  def tableStats(tableId: Long): Option[TableStats] = byId.get(tableId).map(_.stats)

  def columns(tableId: Long, snapshot: Long): List[CatalogColumn] =
    byId.get(tableId).map(_.columns).getOrElse(Nil)

  def files(tableId: Long, snapshot: Long): List[DataFileInfo] =
    byId.get(tableId).map(_.files).getOrElse(Nil)

  def columnStats(
      tableId: Long,
      columnIds: List[Long],
      files: List[DataFileInfo]
  ): Map[Long, List[FileStat]] =
    val table = byId.get(tableId)
    columnIds.map { c =>
      val recorded =
        table.flatMap(_.columnStats.get(c)).getOrElse(Nil).map(s => s.fileId -> s).toMap
      c -> files.flatMap(f => recorded.get(f.id))
    }.toMap

  def partitionColumns(tableId: Long, snapshot: Long): List[Long] =
    byId.get(tableId).map(_.partitionColumns).getOrElse(Nil)

  def sortExpressions(tableId: Long, snapshot: Long): List[String] =
    byId.get(tableId).map(_.sortExpressions).getOrElse(Nil)

object RecordedCatalog:

  final case class RecordedTable(
      schema: String,
      name: String,
      id: Long,
      stats: TableStats,
      columns: List[CatalogColumn],
      files: List[DataFileInfo],
      columnStats: Map[Long, List[FileStat]],
      partitionColumns: List[Long],
      sortExpressions: List[String]
  )

  final case class Record(snapshot: Long, tables: List[RecordedTable])

  given Encoder[TableStats] =
    Encoder.forProduct2("recordCount", "fileSizeBytes")(s => (s.recordCount, s.fileSizeBytes))
  given Decoder[TableStats] = Decoder.forProduct2("recordCount", "fileSizeBytes")(TableStats.apply)
  given Encoder[CatalogColumn] =
    Encoder.forProduct3("id", "name", "type")(c => (c.id, c.name, c.ducklakeType))
  given Decoder[CatalogColumn] = Decoder.forProduct3("id", "name", "type")(CatalogColumn.apply)
  given Encoder[DataFileInfo]  = Encoder.forProduct4("id", "sizeBytes", "recordCount", "pathHash")(
    f => (f.id, f.sizeBytes, f.recordCount, f.pathHash)
  )
  given Decoder[DataFileInfo] =
    Decoder.forProduct4("id", "sizeBytes", "recordCount", "pathHash")(DataFileInfo.apply)
  given Encoder[FileStat] =
    Encoder.forProduct5("fileId", "min", "max", "exact", "nullCount")(s =>
      (s.fileId, s.min, s.max, s.exact, s.nullCount)
    )
  given Decoder[FileStat] =
    Decoder.forProduct5("fileId", "min", "max", "exact", "nullCount")(FileStat.apply)
  given Encoder[RecordedTable] = Encoder.forProduct9(
    "schema",
    "name",
    "id",
    "stats",
    "columns",
    "files",
    "columnStats",
    "partitionColumns",
    "sortExpressions"
  )(t =>
    (
      t.schema,
      t.name,
      t.id,
      t.stats,
      t.columns,
      t.files,
      t.columnStats.toList.sortBy(_._1).map((c, s) => c.toString -> s).toMap,
      t.partitionColumns,
      t.sortExpressions
    )
  )
  given Decoder[RecordedTable] = Decoder.forProduct9(
    "schema",
    "name",
    "id",
    "stats",
    "columns",
    "files",
    "columnStats",
    "partitionColumns",
    "sortExpressions"
  )(
    (
        schema: String,
        name: String,
        id: Long,
        stats: TableStats,
        columns: List[CatalogColumn],
        files: List[DataFileInfo],
        columnStats: Map[String, List[FileStat]],
        partitionColumns: List[Long],
        sortExpressions: List[String]
    ) =>
      RecordedTable(
        schema,
        name,
        id,
        stats,
        columns,
        files,
        columnStats.map((c, s) => c.toLong -> s),
        partitionColumns,
        sortExpressions
      )
  )
  given Encoder[Record] = Encoder.forProduct2("snapshot", "tables")(r => (r.snapshot, r.tables))
  given Decoder[Record] = Decoder.forProduct2("snapshot", "tables")(Record.apply)

  /** What `catalog` answers now for each of `tables` (schema, table): every column's statistics
    * over every file. Fails when the catalog has no snapshot or a table is missing.
    */
  def record(catalog: SplitCatalogAccess, tables: List[(String, String)]): Record =
    val snapshot = catalog.currentSnapshot().getOrElse(sys.error("the catalog has no snapshot"))
    Record(
      snapshot,
      tables.map { (schema, name) =>
        val id = catalog.tableId(schema, name, snapshot).getOrElse(sys.error(s"no table $name"))
        val columns = catalog.columns(id, snapshot)
        val files   = catalog.files(id, snapshot)
        RecordedTable(
          schema,
          name,
          id,
          catalog.tableStats(id).getOrElse(sys.error(s"no stats for $name")),
          columns,
          files,
          catalog.columnStats(id, columns.map(_.id), files),
          catalog.partitionColumns(id, snapshot),
          catalog.sortExpressions(id, snapshot)
        )
      }
    )

  /** The record as indented JSON, keys sorted, one file per catalog. */
  def write(record: Record): String = record.asJson.spaces2SortKeys + "\n"

  def read(text: String): Record =
    parse(text)
      .flatMap(_.as[Record])
      .fold(e => throw new IllegalArgumentException(e.getMessage), identity)
