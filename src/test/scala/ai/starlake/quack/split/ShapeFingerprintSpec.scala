package ai.starlake.quack.split

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

class ShapeFingerprintSpec extends AnyFlatSpec with Matchers:

  private def same(a: String, b: String): Unit =
    withClue(s"[$a] vs [$b]: ") {
      ShapeFingerprint.of(a) should not be empty
      ShapeFingerprint.of(a) shouldBe ShapeFingerprint.of(b)
    }

  private def differ(a: String, b: String): Unit =
    withClue(s"[$a] vs [$b]: ") {
      ShapeFingerprint.of(a) should not be empty
      ShapeFingerprint.of(b) should not be empty
      ShapeFingerprint.of(a) should not be ShapeFingerprint.of(b)
    }

  "ShapeFingerprint" should "give a dashboard that only changes its date filter one shape, whatever the case" in
    same(
      "SELECT region, sum(v) FROM sales WHERE d >= DATE '2024-01-01' GROUP BY region",
      "select REGION, SUM(v) from Sales where D >= date '2023-06-30' group by Region"
    )

  it should "collapse a list of literals into one" in {
    val big = (1 to 1000).mkString("SELECT * FROM t WHERE k IN (", ", ", ")")
    same("SELECT * FROM t WHERE k IN (1, 2, 3)", big)
    same("SELECT * FROM t WHERE k IN (7)", big)
    same("SELECT * FROM t WHERE s IN ('a', 'b')", "SELECT * FROM t WHERE s IN ('c')")
  }

  it should "collapse VALUES rows of literals into one" in
    same("INSERT INTO t VALUES (1, 'a'), (2, 'b'), (3, 'c')", "INSERT INTO t VALUES (9, 'z')")

  it should "read every kind of literal as one placeholder" in {
    same("SELECT * FROM t WHERE a = 1.5 AND b = 'x'", "SELECT * FROM t WHERE a = 2 AND b = $$y$$")
    same("SELECT * FROM t LIMIT 10", "SELECT * FROM t LIMIT 20")
    same("SELECT * FROM t WHERE b = E'\\n'", "SELECT * FROM t WHERE b = 'n'")
  }

  it should "keep quoted identifiers as written, and names apart" in {
    differ("SELECT \"A\" FROM t", "SELECT \"a\" FROM t")
    differ("SELECT a FROM t", "SELECT b FROM t")
    differ("SELECT a.b FROM a", "SELECT a FROM a")
  }

  it should "fold a sign into a number only where it is a sign" in {
    same("SELECT * FROM t WHERE x = -5", "SELECT * FROM t WHERE x = 7")
    same("SELECT * FROM t WHERE x=-5", "SELECT * FROM t WHERE x = 5")
    same("SELECT f(-1, +2)", "SELECT f(3)")
    differ("SELECT x - 5 FROM t", "SELECT x + 5 FROM t")
  }

  it should "ignore comments, spacing and trailing semicolons" in
    same("SELECT a FROM t -- note\n", "/* why */ SELECT   a\nFROM t;;")

  it should "be 32 lowercase hex digits" in {
    ShapeFingerprint.of("SELECT 1").get should fullyMatch regex "[0-9a-f]{32}"
  }

  it should "have none for no text, only comments, or a text past its bound" in {
    ShapeFingerprint.of(null) shouldBe None
    ShapeFingerprint.of("  -- nothing\n") shouldBe None
    ShapeFingerprint.of(";") shouldBe None
    ShapeFingerprint.of("SELECT 1 " + " " * ShapeFingerprint.MaxSqlLength) shouldBe None
  }
