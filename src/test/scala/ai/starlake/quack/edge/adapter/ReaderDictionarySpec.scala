package ai.starlake.quack.edge.adapter

import ai.starlake.quack.edge.DictionaryDecoding
import org.apache.arrow.vector.{VarCharVector, VectorSchemaRoot}
import org.apache.arrow.vector.ipc.ArrowReader
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import scala.jdk.CollectionConverters.*

/** Issue #420: the readers that wrap a node's result answer dictionary lookups. Arrow's base class
  * answers `lookup` only once it initialized itself, which a delegating reader never does, so an
  * ENUM read through one failed wherever its dictionary was looked up (the FlightSQL stream, the
  * REST edge's encoder).
  */
class ReaderDictionarySpec extends AnyFlatSpec with Matchers:

  private val EnumRead =
    "SELECT CAST(s AS ENUM('sad', 'ok', 'happy')) AS m FROM (VALUES ('ok'), ('happy'), (NULL)) v(s)"

  private def wrappers: List[(String, ArrowReader => ArrowReader)] = List(
    "StampedCommitArrowReader" -> (r =>
      new StampedCommitArrowReader(TestArrow.sharedAllocator, r, () => ())
    ),
    "ChainedQuackArrowReader" -> (r =>
      new ChainedQuackArrowReader(
        TestArrow.sharedAllocator,
        r,
        fetchSync = () => fail("no FETCH expected"),
        closeSync = () => (),
        initialNeedsMoreFetch = false
      )
    )
  )

  for (name, wrap) <- wrappers do
    name should "answer the lookups of its result's dictionaries" in {
      val reader = wrap(TestArrow.readerFor(EnumRead))
      try
        reader.loadNextBatch() shouldBe true
        val id = reader.getVectorSchemaRoot.getSchema.getFields.get(0).getDictionary.getId
        reader.getDictionaryIds.asScala should contain(id)
        reader.lookup(id) should not be null
      finally reader.close()
    }

    it should "decode its ENUM values" in {
      val reader = wrap(TestArrow.readerFor(EnumRead))
      try
        reader.loadNextBatch() shouldBe true
        val schema = DictionaryDecoding.plainSchema(reader.getVectorSchemaRoot.getSchema, reader)
        schema.getFields.get(0).getDictionary shouldBe null
        val out = VectorSchemaRoot.create(schema, TestArrow.sharedAllocator)
        try
          DictionaryDecoding.decodeInto(reader.getVectorSchemaRoot, out, reader)
          val m = out.getVector("m").asInstanceOf[VarCharVector]
          (0 until out.getRowCount).map(i => Option(m.getObject(i)).map(_.toString)) shouldBe
            Seq(Some("ok"), Some("happy"), None)
        finally out.close()
      finally reader.close()
    }
