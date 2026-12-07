package ai.starlake.quack.split

/** A filter the plan facts found on one table's scan: `column op value` (`op` one of =, <, <=, >,
  * >=) or `column in values`, the constants as DuckDB renders them and `valueType` their DuckDB
  * type. A filter on a masked column is never reported.
  */
final case class TableFilter(column: String, op: String, valueType: String, values: List[String])

/** A filter of the plan facts on a candidate column, its constants as keys of the column's type. */
final case class KeyFilter(op: String, values: List[BigDecimal])

object Pruning:

  private val Ops = Set("=", "<", "<=", ">", ">=", "in")

  /** The filter as keys of `splitType`; None when its operator is not one the plan facts report or
    * a constant does not read as a key (a constant of another type), which then prunes nothing. The
    * constants share the column's type: qod-node reports a filter only against a bare column
    * reference, whose constant DuckDB has already cast to the column's type.
    */
  def keyed(filter: TableFilter, splitType: SplitType): Option[KeyFilter] =
    val keys = filter.values.map(splitType.key)
    Option.when(Ops(filter.op) && keys.nonEmpty && keys.forall(_.isDefined))(
      KeyFilter(filter.op, keys.flatten)
    )

  /** Whether a file whose values lie in [least, greatest] may hold a row the filter keeps. */
  def mayMatch(least: BigDecimal, greatest: BigDecimal, filter: KeyFilter): Boolean =
    filter.op match
      case "=" | "in" => filter.values.exists(v => least <= v && v <= greatest)
      case "<"        => filter.values.forall(v => least < v)
      case "<="       => filter.values.forall(v => least <= v)
      case ">"        => filter.values.forall(v => greatest > v)
      case ">="       => filter.values.forall(v => greatest >= v)
      case _          => true

  /** The files every filter may match; each filter comes with the files seen through its column. A
    * file without known values under a filter's column stays.
    */
  def prune(
      files: List[DataFileInfo],
      filters: List[(Map[Long, FileSpan], KeyFilter)]
  ): List[DataFileInfo] =
    files.filter { file =>
      filters.forall { (spans, filter) =>
        spans
          .get(file.id)
          .flatMap(s => s.lo.zip(s.hi))
          .forall((least, greatest) => mayMatch(least.key, greatest.key, filter))
      }
    }

  /** Bytes a value of an inlined row counts for when the table has no file rows to measure a row
    * by: a fixed 8 bytes per value, the width of a BIGINT or a TIMESTAMP.
    */
  val InlinedValueBytes: Long = 8L

  /** The bytes of a table's rows inlined in the catalog (the table's count less its files' rows),
    * which a query reads besides the files its filters leave: at the files' average bytes per row,
    * or at [[InlinedValueBytes]] per value of its `columnCount` columns when it has no file rows.
    * An estimate, never pruned. `stats` is current, not at the snapshot: at a snapshot before a
    * `rewrite_data_files` that dropped deleted rows, the table's count can fall below its files'
    * rows there, and the inlined rows then clamp to 0.
    */
  def inlinedBytes(all: List[DataFileInfo], stats: Option[TableStats], columnCount: Int): Long =
    val fileRows  = all.map(_.recordCount).sum
    val fileBytes = all.map(_.sizeBytes).sum
    val inlined   = stats.map(_.recordCount - fileRows).filter(_ > 0).getOrElse(0L)
    if fileRows > 0 then (BigDecimal(inlined) * fileBytes / fileRows).toLong
    else inlined * columnCount * InlinedValueBytes
