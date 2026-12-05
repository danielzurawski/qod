package ai.starlake.quack.edge

import org.apache.arrow.flight.sql.FlightSqlColumnMetadata
import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.vector.{FieldVector, VectorSchemaRoot}
import org.apache.arrow.vector.dictionary.{DictionaryEncoder, DictionaryProvider}
import org.apache.arrow.vector.ipc.message.ArrowFieldNode
import org.apache.arrow.vector.types.pojo.{Field, FieldType, Schema}

import scala.jdk.CollectionConverters.*

/** FlightSQL results with every dictionary-encoded column replaced by its values (issue #420).
  *
  * DuckDB exports an ENUM as a dictionary-encoded Arrow field, at any depth (an ENUM column, a LIST
  * or STRUCT of ENUM). Clients do not all read dictionaries: the Arrow Flight SQL JDBC driver
  * (DBeaver and every JDBC tool) reads the indexes as the values, so an ENUM of 'ok' read as 1. The
  * edge therefore streams the values themselves, and advertises the schema it streams: a FlightInfo
  * or prepared statement announcing a dictionary would differ from the stream, which ADBC refuses.
  *
  * A result holding no dictionary is left as it is ([[plainSchema]] answers the same schema).
  */
object DictionaryDecoding:

  def holdsDictionary(field: Field): Boolean =
    field.getDictionary != null || field.getChildren.asScala.exists(holdsDictionary)

  /** `schema` with every dictionary-encoded field as its value type: the same instance when it
    * holds no dictionary. `provider` holds the dictionaries the schema names.
    */
  def plainSchema(schema: Schema, provider: DictionaryProvider): Schema =
    if !schema.getFields.asScala.exists(holdsDictionary) then schema
    else
      new Schema(
        schema.getFields.asScala.map(plainField(_, provider)).asJava,
        schema.getCustomMetadata
      )

  private def plainField(field: Field, provider: DictionaryProvider): Field =
    field.getDictionary match
      case null if !holdsDictionary(field) => field
      case null                            =>
        new Field(
          field.getName,
          field.getFieldType,
          field.getChildren.asScala.map(plainField(_, provider)).asJava
        )
      case encoding =>
        val values = dictionary(provider, encoding.getId).getVector.getField
        new Field(
          field.getName,
          new FieldType(field.isNullable, values.getType, null, enumTyped(field.getMetadata)),
          values.getChildren
        )

  /** The Flight SQL type name a decoded column carries: `ENUM`, DuckDB dictionary-encoding exactly
    * its ENUMs. The Arrow Flight SQL JDBC driver shows it as `TYPE_NAME` in
    * `DatabaseMetaData.getColumns` (a table's columns in DBeaver's tree); its result-set metadata
    * reads the Arrow type only, `VARCHAR`. Neither the type's own name (`mood`) nor its labels are
    * known here: the export carries no name, and a schema probe loads no dictionary.
    */
  val EnumTypeName = "ENUM"

  private val enumMetadata: java.util.Map[String, String] =
    new FlightSqlColumnMetadata.Builder().typeName(EnumTypeName).build().getMetadataMap

  private def enumTyped(metadata: java.util.Map[String, String]): java.util.Map[String, String] =
    val out = new java.util.LinkedHashMap[String, String]()
    if metadata != null then out.putAll(metadata)
    out.putAll(enumMetadata)
    out

  /** The current batch of `source` into `target`, whose schema is [[plainSchema]] of `source`'s:
    * dictionary-encoded values are decoded, everything else shares `source`'s buffers. `target`'s
    * vectors must have an allocator of the same root as `source`'s.
    */
  def decodeInto(
      source: VectorSchemaRoot,
      target: VectorSchemaRoot,
      provider: DictionaryProvider
  ): Unit =
    source.getFieldVectors.asScala.zip(target.getFieldVectors.asScala).foreach { (from, to) =>
      moveInto(decoded(from, to.getField, provider, to.getAllocator), to)
    }
    target.setRowCount(source.getRowCount)

  /** A new vector of `plain`'s type holding `from`'s values: decoded where `from` is
    * dictionary-encoded, `from`'s own buffers shared elsewhere. The caller closes it.
    */
  private def decoded(
      from: FieldVector,
      plain: Field,
      provider: DictionaryProvider,
      allocator: BufferAllocator
  ): FieldVector =
    from.getField.getDictionary match
      case null =>
        val to = plain.createVector(allocator)
        try
          // Retains `from`'s own buffers (validity, offsets, data), as VectorLoader does.
          to.loadFieldBuffers(
            new ArrowFieldNode(from.getValueCount.toLong, from.getNullCount.toLong),
            from.getFieldBuffers
          )
          from.getChildrenFromFields.asScala.zip(to.getChildrenFromFields.asScala).foreach {
            (child, target) =>
              moveInto(decoded(child, target.getField, provider, allocator), target)
          }
          to
        catch
          case t: Throwable =>
            to.close()
            throw t
      case encoding =>
        val values = DictionaryEncoder.decode(from, dictionary(provider, encoding.getId), allocator)
        try
          // Named and typed as the column, not as the dictionary vector.
          val to = plain.createVector(allocator)
          values.makeTransferPair(to).transfer()
          to
        finally values.close()

  private def moveInto(from: FieldVector, to: FieldVector): Unit =
    try from.makeTransferPair(to).transfer()
    finally from.close()

  private def dictionary(provider: DictionaryProvider, id: Long) =
    provider.lookup(id) match
      case null =>
        throw new IllegalStateException(s"no dictionary $id for a dictionary-encoded column")
      case d => d
