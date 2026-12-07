package ai.starlake.quack.split

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

class ColumnChoiceSpec extends AnyFlatSpec with Matchers:

  private val Int64 = SplitType.of("int64").get

  private def b(v: Int): Bound = Bound(BigDecimal(v), v.toString)

  /** Four files of 100 bytes holding [100 i, 100 i + 99] and no NULL: cuts well at N = 4 (score
    * 0.25).
    */
  private val Disjoint = (0 until 4).toList.map(i =>
    FileSpan(i, 100, Some(b(i * 100)), Some(b(i * 100 + 99)), mayHoldNulls = false)
  )

  /** Four files each spanning almost everything, each possibly holding a NULL: cuts well at no N
    * (scores 0.8125 at N = 4, 0.9167 at 3, 1 at 2). Without the NULLs it would cut well at N = 2
    * (score 0.75).
    */
  private val Wide = (0 until 4).toList.map(i =>
    FileSpan(i, 100, Some(b(i)), Some(b(1000 - i)), mayHoldNulls = true)
  )

  /** Four files all starting at 0, holding no NULL: no bound at any N, as a bound must exceed the
    * least value of all.
    */
  private val Flat = (0 until 4).toList.map(i =>
    FileSpan(i, 100, Some(b(0)), Some(b(i * 100 + 99)), mayHoldNulls = false)
  )

  /** Twelve files of 100 bytes holding [100 i, 100 i + 99], each possibly holding a NULL: the range
    * holding the NULLs opens every file, so this scores 0.4375 at N = 4 (bounds 300, 600, 900) and
    * 0.5556 at N = 3 (bounds 400, 800), above 1.5 / N, and 0.75 at N = 2 (bound 600), which cuts
    * well.
    */
  private val Nullable = (0 until 12).toList.map(i =>
    FileSpan(i, 100, Some(b(i * 100)), Some(b(i * 100 + 99)), mayHoldNulls = true)
  )

  private def candidate(
      name: String,
      files: List[FileSpan],
      partition: Boolean = false,
      sortKey: Boolean = false,
      groupKey: Boolean = false
  ) = Candidate(
    CatalogColumn(name.hashCode.toLong, name, "int64"),
    Int64,
    files,
    partition,
    sortKey,
    groupKey
  )

  "ColumnChoice.choose" should "take a group key before a partition, a sort key or a better score" in {
    val out = ColumnChoice.choose(
      List(
        candidate("p", Disjoint, partition = true),
        candidate("s", Disjoint, sortKey = true),
        candidate("g", Disjoint, groupKey = true)
      ),
      4,
      1.5
    )
    out.map(c => (c.column.name, c.reason, c.fragments)) shouldBe Some(("g", "group_key", 4))
  }

  it should "take a group key only when it scores at most twice the best" in {
    // g starts at 0 in two files and at 10 in two: one bound, 10, two fragments. Each range opens
    // two of the four files: score 0.5, twice Disjoint's 0.25 at four fragments.
    val twice = List((0, 0), (0, 0), (10, 10), (10, 10)).zipWithIndex.map { case ((lo, hi), i) =>
      FileSpan(i, 100, Some(b(lo)), Some(b(hi)), mayHoldNulls = false)
    }
    ColumnChoice
      .choose(List(candidate("x", Disjoint), candidate("g", twice, groupKey = true)), 4, 1.5)
      .map(c => (c.column.name, c.reason, c.fragments)) shouldBe Some(("g", "group_key", 2))
    // The same bound, but the range from 10 opens all four files: score 0.75, more than twice the
    // best, so the plain column cutting into four wins.
    val more = List((0, 10), (0, 10), (10, 10), (10, 10)).zipWithIndex.map { case ((lo, hi), i) =>
      FileSpan(i, 100, Some(b(lo)), Some(b(hi)), mayHoldNulls = false)
    }
    ColumnChoice
      .choose(List(candidate("x", Disjoint), candidate("g", more, groupKey = true)), 4, 1.5)
      .map(c => (c.column.name, c.reason, c.fragments)) shouldBe Some(("x", "best", 4))
  }

  it should "take a partition column, then a sort key, then the best score" in {
    ColumnChoice
      .choose(
        List(candidate("s", Disjoint, sortKey = true), candidate("p", Disjoint, partition = true)),
        4,
        1.5
      )
      .map(c => (c.column.name, c.reason)) shouldBe Some(("p", "partition"))
    ColumnChoice
      .choose(List(candidate("x", Disjoint), candidate("s", Disjoint, sortKey = true)), 4, 1.5)
      .map(c => (c.column.name, c.reason)) shouldBe Some(("s", "sort_key"))
    ColumnChoice
      .choose(List(candidate("x", Disjoint)), 4, 1.5)
      .map(c => (c.column.name, c.reason)) shouldBe
      Some(("x", "best"))
  }

  it should "skip a column that does not cut well, a group key included" in {
    ColumnChoice
      .choose(List(candidate("g", Wide, groupKey = true), candidate("x", Disjoint)), 4, 1.5)
      .map(_.column.name) shouldBe Some("x")
    ColumnChoice.choose(List(candidate("w", Wide)), 4, 1.5) shouldBe None
  }

  it should "score only the first ten candidates" in {
    val many = List.fill(10)(candidate("w", Wide)) :+ candidate("x", Disjoint)
    ColumnChoice.choose(many, 4, 1.5) shouldBe None
  }

  it should "cut into fewer fragments when no column cuts well into N" in {
    val out = ColumnChoice.choose(List(candidate("n", Nullable)), 4, 1.5)
    out.map(c => (c.column.name, c.reason, c.fragments, c.score)) shouldBe
      Some(("n", "best", 2, 0.75))
    out.map(_.bounds.map(_.text)) shouldBe Some(Vector("600"))
  }

  it should "keep N when a column cuts well into N" in {
    // The group key cuts well only into 2: the plain column cutting well into 4 wins.
    ColumnChoice
      .choose(List(candidate("g", Nullable, groupKey = true), candidate("x", Disjoint)), 4, 1.5)
      .map(c => (c.column.name, c.reason, c.fragments)) shouldBe Some(("x", "best", 4))
  }

  it should "choose none when no column cuts well into any N" in {
    (2 to 4).map(Cutting.cut(Flat, _)) shouldBe Vector.fill(3)(Vector.empty)
    ColumnChoice.choose(List(candidate("f", Flat)), 4, 1.5) shouldBe None
    ColumnChoice.choose(List(candidate("n", Nullable)), 1, 1.5) shouldBe None
  }

  it should "carry the bounds and the files of the chosen column" in {
    val out = ColumnChoice.choose(List(candidate("x", Disjoint)), 4, 1.5).get
    out.bounds.map(_.text) shouldBe Vector("100", "200", "300")
    out.files shouldBe Disjoint
    out.score shouldBe 0.25
  }
