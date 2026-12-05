package ai.starlake.quack.edge.adapter

import org.apache.arrow.vector.FieldVector
import org.apache.arrow.vector.ipc.ArrowReader
import org.apache.arrow.vector.types.pojo.ArrowType

import scala.jdk.CollectionConverters.*

/** One cell of an answer the distributed engine reads back itself ([[EngineRows]]): the writer's
  * `(stage, task, sql)`, a producer task's `(exchange, partition, rows, bytes, wire)`, an exchange
  * open's or close's `(run, n)`.
  */
enum EngineCell:
  case Null

  /** A signed integer of any width. */
  case Num(value: Long)

  /** A VARCHAR. */
  case Text(value: String)

  /** Any other type, named as Arrow names it. */
  case Other(arrowType: String)

/** The rows of an answer the engine reads back, decoded from the Arrow the native client hands the
  * manager (the adapter's reader, or a raw link's response bytes through the native bridge): the
  * manager never decodes a DuckDB chunk itself.
  */
object EngineRows:

  /** The most rows read back; a longer answer is not read. The writer answers one row per task, at
    * most 32 stages of 256 tasks.
    */
  val MaxRows: Int = 65536

  /** Every row `reader` yields, or Left past [[MaxRows]]. Does not close it. */
  def read(reader: ArrowReader): Either[String, List[List[EngineCell]]] = readAll(List(reader))

  /** The rows of `readers`, in order, as one answer. Does not close them. */
  def readAll(readers: List[ArrowReader]): Either[String, List[List[EngineCell]]] =
    val rows = List.newBuilder[List[EngineCell]]
    var n    = 0
    readers.foreach { reader =>
      val root = reader.getVectorSchemaRoot
      while n <= MaxRows && reader.loadNextBatch() do
        val vectors = root.getFieldVectors.asScala.toList
        var i       = 0
        while n <= MaxRows && i < root.getRowCount do
          rows += vectors.map(cell(_, i))
          n += 1
          i += 1
    }
    if n > MaxRows then Left(s"the answer holds more than $MaxRows rows")
    else Right(rows.result())

  private def cell(v: FieldVector, i: Int): EngineCell =
    if v.isNull(i) then EngineCell.Null
    else
      v.getField.getType match
        case t: ArrowType.Int if t.getIsSigned =>
          EngineCell.Num(v.getObject(i).asInstanceOf[Number].longValue)
        case _: ArrowType.Utf8 | _: ArrowType.LargeUtf8 | _: ArrowType.Utf8View =>
          EngineCell.Text(v.getObject(i).toString)
        case other => EngineCell.Other(other.toString)
