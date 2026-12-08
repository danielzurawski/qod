package ai.starlake.quack.split.engine

import ai.starlake.quack.split.{CatalogColumn, DataFileInfo, FileStat, TableStats}
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

class RecordedCatalogSpec extends AnyFlatSpec with Matchers:
  import RecordedCatalog.*

  private val Record = RecordedCatalog.Record(
    7L,
    List(
      RecordedTable(
        "main",
        "Lineitem",
        3L,
        TableStats(100L, 4000L),
        List(CatalogColumn(1L, "l_orderkey", "int64"), CatalogColumn(2L, "l_comment", "varchar")),
        List(DataFileInfo(10L, 2500L, 60L, -5L), DataFileInfo(11L, 1500L, 40L, 9L)),
        Map(
          1L -> List(
            FileStat(10L, Some("1"), Some("60"), exact = true, nullCount = Some(0L)),
            FileStat(11L, Some("61"), Some("100"), exact = true, nullCount = Some(2L))
          ),
          2L -> List(FileStat(11L, None, None, exact = false, nullCount = None))
        ),
        Nil,
        List("l_orderkey")
      )
    )
  )

  "a recorded catalog" should "read back what it wrote" in {
    RecordedCatalog.read(RecordedCatalog.write(Record)) shouldBe Record
  }

  it should "answer its one snapshot and fold names as DuckDB does" in {
    val c = new RecordedCatalog(Record)
    c.currentSnapshot() shouldBe Some(7L)
    c.tableId("MAIN", "lineitem", 99L) shouldBe Some(3L)
    c.tableId("main", "orders", 7L) shouldBe None
    c.currentSizes(Set(("main", "LINEITEM"), ("main", "orders"))) shouldBe
      Map(("main", "lineitem") -> 4000L)
    c.cachedSizes(Set(("main", "lineitem"))) shouldBe Some(Map(("main", "lineitem") -> 4000L))
    c.sortExpressions(3L, 7L) shouldBe List("l_orderkey")
  }
