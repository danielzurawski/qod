package ai.starlake.quack.split

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

class PruningSpec extends AnyFlatSpec with Matchers:

  private val Int64 = SplitType.of("int64").get

  private val Files =
    (0 until 3).toList.map(i => DataFileInfo(i, 1000, 100, pathHash = 100L + i))

  private val Spans = FileSpan
    .of(
      Files,
      List(
        FileStat(0, Some("0"), Some("199"), exact = true, nullCount = Some(0)),
        FileStat(1, Some("200"), Some("399"), exact = true, nullCount = Some(0)),
        FileStat(2, Some("400"), Some("599"), exact = true, nullCount = Some(0))
      ),
      Int64
    )
    .map(s => s.fileId -> s)
    .toMap

  private def kept(op: String, values: String*): List[Long] =
    val filter = Pruning.keyed(TableFilter("k", op, "BIGINT", values.toList), Int64).get
    Pruning.prune(Files, List((Spans, filter))).map(_.id)

  "Pruning.prune" should "keep the files a comparison may match" in {
    kept("<", "200") shouldBe List(0L)
    kept("<=", "200") shouldBe List(0L, 1L)
    kept(">", "399") shouldBe List(2L)
    kept(">=", "200") shouldBe List(1L, 2L)
    kept("=", "250") shouldBe List(1L)
    kept("in", "5", "450") shouldBe List(0L, 2L)
    kept("=", "1000") shouldBe Nil
  }

  it should "keep a file whose values are unknown" in {
    val unknown = DataFileInfo(3, 1000, 100, pathHash = 103)
    val filter  = Pruning.keyed(TableFilter("k", "=", "BIGINT", List("1000")), Int64).get
    Pruning.prune(unknown :: Files, List((Spans, filter))).map(_.id) shouldBe List(3L)
  }

  it should "apply every filter" in {
    val low  = Pruning.keyed(TableFilter("k", ">=", "BIGINT", List("100")), Int64).get
    val high = Pruning.keyed(TableFilter("k", "<", "BIGINT", List("300")), Int64).get
    Pruning.prune(Files, List((Spans, low), (Spans, high))).map(_.id) shouldBe List(0L, 1L)
  }

  "Pruning.keyed" should "prune nothing with a constant of another type" in {
    Pruning.keyed(TableFilter("k", "<", "DECIMAL(4,1)", List("2.5")), Int64) shouldBe None
    Pruning.keyed(TableFilter("k", "<>", "BIGINT", List("2")), Int64) shouldBe None
  }

  "Pruning.inlinedBytes" should "measure the inlined rows at the files' bytes per row" in {
    // 300 rows in files of 3000 bytes: 10 bytes a row; 10 inlined rows weigh 100 bytes.
    Pruning.inlinedBytes(Files, Some(TableStats(310, 3000)), columnCount = 3) shouldBe 100L
    Pruning.inlinedBytes(Files, None, columnCount = 3) shouldBe 0L
    // A count below the files' rows (current stats at an older snapshot) clamps to none.
    Pruning.inlinedBytes(Files, Some(TableStats(290, 3000)), columnCount = 3) shouldBe 0L
  }

  it should "measure the rows of a table with no data file at 8 bytes a value" in {
    // 5 inlined rows of 3 columns.
    Pruning.inlinedBytes(Nil, Some(TableStats(5, 0)), columnCount = 3) shouldBe 120L
    Pruning.inlinedBytes(Nil, None, columnCount = 3) shouldBe 0L
  }
