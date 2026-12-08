package ai.starlake.quack.split

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.sql.DriverManager

class SplitTypeSpec extends AnyFlatSpec with Matchers:

  "SplitType.of" should "map DuckLake's names of the candidate types to DuckDB's" in {
    SplitType.of("int32").map(_.duckdb) shouldBe Some("INTEGER")
    SplitType.of("int64").map(_.duckdb) shouldBe Some("BIGINT")
    SplitType.of("uint64").map(_.duckdb) shouldBe Some("UBIGINT")
    SplitType.of("decimal(12,2)").map(_.duckdb) shouldBe Some("DECIMAL(12,2)")
    SplitType.of("date").map(_.duckdb) shouldBe Some("DATE")
    SplitType.of("timestamp").map(_.duckdb) shouldBe Some("TIMESTAMP")
    SplitType.of("timestamptz").map(_.duckdb) shouldBe Some("TIMESTAMP WITH TIME ZONE")
  }

  it should "write each type as DuckDB writes it, which is how the stage writer reads a cut's type" in {
    val names = List("int8", "int16", "int32", "int64", "uint8", "uint16", "uint32", "uint64") ++
      List("decimal(4,1)", "decimal(12,2)", "decimal(38,10)", "date", "timestamp", "timestamptz")
    val conn = DriverManager.getConnection("jdbc:duckdb:")
    try
      names.foreach { name =>
        val duckdb = SplitType.of(name).get.duckdb
        val rs     = conn.createStatement().executeQuery(s"SELECT typeof(CAST(NULL AS $duckdb))")
        rs.next()
        withClue(name)(rs.getString(1) shouldBe duckdb)
      }
    finally conn.close()
  }

  it should "refuse floats, text, 128-bit integers and nested types" in {
    List("float64", "float32", "varchar", "int128", "uint128", "blob", "struct<a: int32>")
      .map(SplitType.of) shouldBe List.fill(7)(None)
  }

  "SplitType.key" should "order DuckLake's statistics as their values" in {
    val d = SplitType.of("date").get
    d.key("2020-01-02").get should be > d.key("2020-01-01").get
    val m = SplitType.of("decimal(12,2)").get
    m.key("10.50") shouldBe Some(BigDecimal("10.5"))
    m.key("-3") shouldBe Some(BigDecimal(-3))
    val ts = SplitType.of("timestamp").get
    ts.key("2020-01-01 10:00:00.5").get - ts.key("2020-01-01 10:00:00").get shouldBe BigDecimal(
      "0.5"
    )
    val i = SplitType.of("int64").get
    i.key("999000000000000") shouldBe Some(BigDecimal("999000000000000"))
  }

  it should "read an offset, so equal instants have equal keys" in {
    val tz = SplitType.of("timestamptz").get
    tz.key("2020-01-01 10:00:00+02") shouldBe tz.key("2020-01-01 08:00:00+00")
    tz.key("2020-01-01 08:30:00+00:30") shouldBe tz.key("2020-01-01 08:00:00+00")
    tz.key("2020-01-01 03:00:00-05") shouldBe tz.key("2020-01-01 08:00:00+00")
  }

  it should "read nothing it cannot order" in {
    SplitType.of("date").get.key("infinity") shouldBe None
    SplitType.of("int32").get.key("1.5") shouldBe None
    SplitType.of("timestamp").get.key("2020-13-01 00:00:00") shouldBe None
    SplitType.of("timestamptz").get.key("2020-01-01 08:00:00") shouldBe None
  }
