package ai.starlake.quack.edge.adapter

import ai.starlake.quack.edge.{QueryResult, QueryResults}
import org.apache.arrow.vector.ipc.ArrowReader
import org.apache.arrow.vector.types.pojo.Schema
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.util.concurrent.atomic.AtomicBoolean

/** The reader of a system principal's answer on a door (plan E) withholds DuckDB's excerpt of its
  * text, and keeps what the reader it wraps can do: a stamped write abandoned after a timeout is
  * still disarmed through it, so its close only releases and the write rolls back.
  */
class ExcerptWithheldReaderSpec extends AnyFlatSpec with Matchers {

  private def stampedWrite(disarmed: AtomicBoolean): ArrowReader =
    new ArrowReader(TestArrow.sharedAllocator) with CommitOnClose {
      def disarm(): Unit                             = disarmed.set(true)
      override def loadNextBatch(): Boolean          = false
      override def bytesRead(): Long                 = 0L
      override protected def closeReadSource(): Unit = ()
      override protected def readSchema(): Schema    = new Schema(java.util.List.of())
    }

  "ExcerptWithheldReader" should "pass a disarm through to the stamped write it wraps, so abandoning it rolls the write back" in {
    val disarmed = new AtomicBoolean(false)
    val closed   = new AtomicBoolean(false)
    val reader   = new ExcerptWithheldReader(stampedWrite(disarmed))
    QueryResults.abandon(QueryResult(reader, () => closed.set(true), "n1", 1L))
    disarmed.get shouldBe true
    closed.get shouldBe true
  }

  it should "disarm nothing when what it wraps commits nothing" in {
    val closed = new AtomicBoolean(false)
    val reader = new ExcerptWithheldReader(TestArrow.oneRowReader())
    QueryResults.abandon(QueryResult(reader, () => closed.set(true), "n1", 1L))
    closed.get shouldBe true
  }
}
