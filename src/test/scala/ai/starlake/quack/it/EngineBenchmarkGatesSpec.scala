package ai.starlake.quack.it

import ai.starlake.quack.split.engine.{TpchLake, TpchLakePlans, TpchSf1000}
import io.circe.Json
import io.circe.parser.parse
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.nio.file.Paths

/** The benchmark's settings, its CSV, what it reads from `/metrics`, its acceptance and its
  * summary, without a stack.
  */
class EngineBenchmarkGatesSpec extends AnyFlatSpec with Matchers:

  import EngineBenchmark.*

  "the local settings" should "default to SF1, forced, five runs, no latency, four nodes" in {
    settings(Map.empty) shouldBe Right(
      Settings(
        sf = 1.0,
        profile = Profile.Forced,
        runs = 5,
        rttsMs = List(0),
        targetPartitionBytes = None,
        nodes = 4,
        statements = None,
        out = Paths.get("target/engine-benchmark.csv")
      )
    )
  }

  they should "read every variable" in {
    settings(
      Map(
        "QOD_BENCH_SF"                     -> "0.1",
        "QOD_BENCH_PROFILE"                -> "default",
        "QOD_BENCH_RUNS"                   -> "3",
        "QOD_BENCH_RTT_MS"                 -> "0, 2,20",
        "QOD_BENCH_TARGET_PARTITION_BYTES" -> "268435456",
        "QOD_BENCH_NODES"                  -> "8",
        "QOD_BENCH_STATEMENTS"             -> "q01,unique_text",
        "QOD_BENCH_OUT"                    -> "/tmp/b.csv"
      )
    ) shouldBe Right(
      Settings(
        0.1,
        Profile.Default,
        3,
        List(0, 2, 20),
        Some(268435456L),
        8,
        Some(List("q01", "unique_text")),
        Paths.get("/tmp/b.csv")
      )
    )
  }

  they should "refuse a value out of range, naming its variable" in
    List(
      "QOD_BENCH_SF"                     -> "0",
      "QOD_BENCH_PROFILE"                -> "eager",
      "QOD_BENCH_RUNS"                   -> "0",
      "QOD_BENCH_RTT_MS"                 -> "-1",
      "QOD_BENCH_TARGET_PARTITION_BYTES" -> "0",
      "QOD_BENCH_NODES"                  -> "1",
      "QOD_BENCH_STATEMENTS"             -> "q01,q99"
    ).foreach { (name, value) =>
      withClue(s"$name=$value: ") {
        settings(Map(name -> value)).left.toOption.getOrElse(fail("accepted")) should include(name)
      }
    }

  private val pool = Map(
    "QOD_BENCH_URL"      -> "http://10.0.0.5:20900/",
    "QOD_BENCH_TENANT"   -> "bench",
    "QOD_BENCH_DATABASE" -> "bench_tpch1000",
    "QOD_BENCH_POOL"     -> "bench"
  )

  "the remote settings" should "be off without QOD_BENCH_URL" in {
    remote(Map("QOD_BENCH_TENANT" -> "bench")) shouldBe None
  }

  they should "default to Flight SQL over TLS on the URL's host, the pinned decisions of by_key, three runs after one warm-up, bound to an hour" in {
    remote(pool) shouldBe Some(
      Right(
        Remote(
          url = "http://10.0.0.5:20900",
          flightHost = "10.0.0.5",
          flightPort = 31338,
          tls = true,
          verify = true,
          tenant = "bench",
          database = "bench_tpch1000",
          pool = "bench",
          schema = "by_key",
          expect = Expect.Pinned,
          pass = "learn-off",
          scale = "1000",
          runs = 3,
          warmups = 1,
          boundSec = 3600,
          statements = None,
          out = Paths.get("target/engine-benchmark-remote.csv"),
          suite = Suite.Tpch,
          splitBoundSec = None,
          oneNode = true,
          baseline = None
        )
      )
    )
  }

  they should "read every variable" in {
    remote(
      pool ++ Map(
        "QOD_BENCH_FLIGHT"             -> "10.0.0.6:31400",
        "QOD_BENCH_FLIGHT_TLS"         -> "false",
        "QOD_BENCH_FLIGHT_VERIFY"      -> "false",
        "QOD_BENCH_SCHEMA"             -> "by_date",
        "QOD_BENCH_SUITE"              -> "tpcds",
        "QOD_BENCH_EXPECT"             -> "distribute",
        "QOD_BENCH_PASS"               -> "learn-on",
        "QOD_BENCH_SF"                 -> "0.1",
        "QOD_BENCH_RUNS"               -> "1",
        "QOD_BENCH_WARMUPS"            -> "0",
        "QOD_BENCH_ONE_NODE_BOUND_SEC" -> "60",
        "QOD_BENCH_SPLIT_BOUND_SEC"    -> "600",
        "QOD_BENCH_STATEMENTS"         -> "q01,q14",
        "QOD_BENCH_OUT"                -> "/tmp/r.csv",
        "QOD_BENCH_ONE_NODE"           -> "false",
        "QOD_BENCH_ONE_NODE_BASELINE"  -> "/tmp/one.csv"
      )
    ) shouldBe Some(
      Right(
        Remote(
          "http://10.0.0.5:20900",
          "10.0.0.6",
          31400,
          false,
          false,
          "bench",
          "bench_tpch1000",
          "bench",
          "by_date",
          Expect.Distribute,
          "learn-on",
          "0.1",
          1,
          0,
          60,
          Some(List("q01", "q14")),
          Paths.get("/tmp/r.csv"),
          Suite.Tpcds,
          Some(600),
          false,
          Some(Paths.get("/tmp/one.csv"))
        )
      )
    )
  }

  they should "refuse a value out of range, naming its variable" in
    List(
      "QOD_BENCH_URL"                -> "ftp://10.0.0.5",
      "QOD_BENCH_FLIGHT"             -> "10.0.0.6",
      "QOD_BENCH_FLIGHT_TLS"         -> "maybe",
      "QOD_BENCH_SUITE"              -> "tpcc",
      "QOD_BENCH_EXPECT"             -> "all",
      "QOD_BENCH_SCHEMA"             -> "main",
      "QOD_BENCH_PASS"               -> "a,b",
      "QOD_BENCH_RUNS"               -> "0",
      "QOD_BENCH_WARMUPS"            -> "-1",
      "QOD_BENCH_ONE_NODE_BOUND_SEC" -> "0",
      "QOD_BENCH_SPLIT_BOUND_SEC"    -> "0",
      "QOD_BENCH_STATEMENTS"         -> "q23",
      "QOD_BENCH_ONE_NODE"           -> "maybe"
    ).foreach { (name, value) =>
      withClue(s"$name=$value: ") {
        remote(pool + (name -> value)).flatMap(_.left.toOption).getOrElse(fail("accepted")) should
          include(name)
      }
    }

  they should "take a one-node baseline only when the one-node pass is skipped" in {
    remote(pool + ("QOD_BENCH_ONE_NODE_BASELINE" -> "/tmp/one.csv"))
      .flatMap(_.left.toOption)
      .getOrElse(fail("accepted")) should include("QOD_BENCH_ONE_NODE=false")
    remote(pool + ("QOD_BENCH_ONE_NODE" -> "false"))
      .flatMap(_.toOption)
      .map(r => (r.oneNode, r.baseline)) shouldBe Some((false, None))
  }

  they should "require the pool" in
    List("QOD_BENCH_TENANT", "QOD_BENCH_DATABASE", "QOD_BENCH_POOL").foreach { name =>
      remote(pool - name).flatMap(_.left.toOption).getOrElse(fail("accepted")) should include(name)
    }

  they should "take the TPC-DS names under tpcds, and refuse the pinned decisions it has none of" in {
    val tpcds = pool + ("QOD_BENCH_SUITE" -> "tpcds")
    val read  = remote(tpcds + ("QOD_BENCH_EXPECT" -> "report") + ("QOD_BENCH_STATEMENTS" -> "q23"))
      .getOrElse(fail("off"))
      .fold(e => fail(e), identity)
    (read.suite, read.expect, read.statements) shouldBe
      ((Suite.Tpcds, Expect.Report, Some(List("q23"))))
    List(tpcds, tpcds + ("QOD_BENCH_EXPECT" -> "pinned")).foreach { env =>
      remote(env).flatMap(_.left.toOption).getOrElse(fail("accepted")) should
        include("QOD_BENCH_SUITE=tpcds has no pinned decisions")
    }
    remote(tpcds + ("QOD_BENCH_EXPECT" -> "distribute") + ("QOD_BENCH_SCHEMA" -> "main"))
      .flatMap(_.toOption)
      .map(_.schema) shouldBe Some("main")
  }

  "a one-node baseline" should "be each statement's median one-node time at the run's scale and schema" in {
    val lines = Header :: List(
      row("q01", 1, 100, Some(200), "engine", None),
      row("q01", 2, 100, Some(220), "engine", None),
      row("q01", 3, 100, Some(210), "engine", None),
      row("q02", 1, 100, None, "engine", None),
      row("q03", 1, 100, Some(999), "engine", None).copy(schema = "by_date"),
      row("q04", 1, 100, Some(999), "engine", None).copy(scale = "100")
    ).map(csv)
    baseline(lines, "1000", "by_key") shouldBe Right(Map("q01" -> 210L))
  }

  it should "find its columns by name, in a CSV of any earlier layout" in {
    val lines = List(
      "statement,one_ms,schema,scale",
      "q05,300,by_key,1000",
      "q05,320,by_key,1000",
      "q06,,by_key,1000"
    )
    baseline(lines, "1000", "by_key") shouldBe Right(Map("q05" -> 300L))
  }

  it should "refuse a CSV with no one-node time to give" in {
    baseline(List("statement,scale,schema", "q01,1000,by_key"), "1000", "by_key").left.toOption
      .getOrElse(fail("accepted")) should include("one_ms")
    baseline(Nil, "1000", "by_key").isLeft shouldBe true
    baseline(
      Header :: List(csv(row("q01", 1, 100, Some(200), "engine", None))),
      "1000",
      "by_date"
    ).left.toOption
      .getOrElse(fail("accepted")) should include("schema by_date")
  }

  "the TPC-DS suite" should "be the 99 queries, each opened by the comment naming it" in {
    TpcdsStatements.map(_._1) shouldBe TpcdsQueries
    TpcdsQueries.size shouldBe 99
    TpcdsQueries.take(2) shouldBe List("q01", "q02")
    TpcdsQueries.last shouldBe "q99"
    TpcdsStatements.foreach { (name, sql) =>
      sql.linesIterator.next() shouldBe s"-- tpcds $name"
    }
    statementsOf(Suite.Tpcds) shouldBe TpcdsStatements
    queriesOf(Suite.Tpcds) shouldBe TpcdsQueries.toSet
    queriesOf(Suite.Tpch) shouldBe TpchLake.Queries.toSet
  }

  "the latency gate" should "keep a median within 10 % or 25 ms of one node's" in {
    latencyKept(split = List(110L, 109L, 500L), one = List(100L, 100L, 100L)) shouldBe true
    latencyKept(split = List(1100L), one = List(1000L)) shouldBe true
    latencyKept(split = List(124L), one = List(100L)) shouldBe true
    latencyKept(split = List(126L), one = List(100L)) shouldBe false
    latencyKept(split = List(1101L), one = List(1000L)) shouldBe false
  }

  it should "apply to statements one node answers under 5 s" in {
    underMinSeconds(List(4999L, 4999L, 6000L)) shouldBe true
    underMinSeconds(List(5000L, 5000L, 1L)) shouldBe false
  }

  "a warm-up" should "run a statement once per node of the split pool and once on one node" in {
    warmups(Settings(1.0, Profile.Default, 3, List(0), None, 6, None, Paths.get("x.csv"))) shouldBe
      ((6, 1))
  }

  "the files" should "be read from the catalog's table listing and listed in TPC-H's table order" in {
    val listing = parse(
      """[{"name":"lineitem","dataFileCount":900},{"name":"orders","dataFileCount":320},
        |{"name":"region","dataFileCount":0},{"name":"broken"}]""".stripMargin
    ).toOption.get
    fileCounts(listing) shouldBe Map("lineitem" -> 900, "orders" -> 320, "region" -> 0)
    fileLine(Map("lineitem" -> 5, "orders" -> 2, "partsupp" -> 1)) shouldBe
      "files: lineitem 5, orders 2, partsupp 1, part 0, customer 0, supplier 0, nation 0, region 0"
  }

  they should "be listed in the order given, TPC-DS's facts first" in {
    fileLineOf(Map("store_sales" -> 9, "date_dim" -> 1, "lineitem" -> 5), TpcdsTables) shouldBe
      "files: store_sales 9, catalog_sales 0, web_sales 0, inventory 0, store_returns 0, " +
      "catalog_returns 0, web_returns 0, customer 0, customer_address 0, " +
      "customer_demographics 0, item 0, date_dim 1"
  }

  "a median" should "be the middle run, or the lower middle of an even count" in {
    median(List(3L, 1L, 2L)) shouldBe 2L
    median(List(4L, 1L, 3L, 2L)) shouldBe 2L
  }

  private val scrape =
    """# HELP qod_split_decide_duration_ms
      |qod_split_decide_duration_ms_sum{outcome="split",pool="p",tenant="t"} 120.0
      |qod_split_decide_duration_ms_count{outcome="split",pool="p",tenant="t"} 3.0
      |qod_split_decide_duration_ms_sum{outcome="one_node",pool="p",tenant="t"} 30.0
      |qod_split_decide_duration_ms_count{outcome="one_node",pool="p",tenant="t"} 1.0
      |qod_split_decide_duration_ms_max{outcome="split",pool="p",tenant="t"} 60.0
      |qod_split_decide_duration_ms_sum{outcome="split",pool="other",tenant="t"} 999.0
      |qod_engine_stream_bytes_per_sec_sum{pool="p",tenant="t"} 4.194304E8
      |qod_engine_stream_bytes_per_sec_count{pool="p",tenant="t"} 4.0
      |qod_split_decisions_total{basis="default_rate",decision="split",pool="p",tenant="t"} 3.0
      |qod_split_decisions_total{basis="gate",decision="one_node",pool="p",tenant="t"} 1.0
      |qod_split_decisions_total{basis="shape_rate",decision="split",pool="other",tenant="t"} 7.0
      |""".stripMargin

  "the meters" should "sum a pool's samples of the decision time, the streams and the bases" in {
    sampled(scrape, "qod_split_decide_duration_ms_sum", "pool" -> "p") shouldBe 150.0
    sampled(scrape, "qod_split_decide_duration_ms_sum", "tenant" -> "t") shouldBe 1149.0
    sampled(scrape, "qod_split_gain_sum", "pool" -> "p") shouldBe 0.0
    meters(scrape, "t", "p") shouldBe Meters(
      decideMsSum = 150.0,
      decisions = 4.0,
      streamRateSum = 4.194304e8,
      streams = 4.0,
      bases = Map("default_rate" -> 3.0, "gate" -> 1.0)
    )
  }

  they should "give a statement's decision time, decisions and streams over its runs" in {
    val before = Meters(100.0, 2.0, 1.048576e8, 1.0, Map("default_rate" -> 2.0))
    val after  = meters(scrape, "t", "p")
    val delta  = after.minus(before)
    delta shouldBe Meters(50.0, 2.0, 3.145728e8, 3.0, Map("default_rate" -> 1.0, "gate" -> 1.0))
    delta.of(runs = 2) shouldBe StatementMeters(Some(25.0), 2L, Some(1.5), Some(100.0))
    Meters(0, 0, 0, 0, Map.empty).of(3) shouldBe StatementMeters(None, 0L, Some(0.0), None)
  }

  they should "name the bases only a learned rate gives" in {
    learned(Map("default_rate" -> 3.0, "gate" -> 1.0)) shouldBe Nil
    learned(Map("shape_rate" -> 1.0, "pool_rate" -> 2.0)) shouldBe List("shape_rate", "pool_rate")
  }

  "a stream" should "be bound by one window per round trip" in {
    windowBoundMibPerSec(0) shouldBe None
    windowBoundMibPerSec(2.0) shouldBe Some(2000.0)
    windowBoundMibPerSec(0.5) shouldBe Some(8000.0)
  }

  "the pins" should "be each TPC-H query's decision at scale factor 1000 under the product's settings" in
    TpchSf1000.Schemas.foreach { schema =>
      val p = pins(schema)
      p.keySet shouldBe TpchLake.Queries.toSet
      p.collect { case (q, Some(why)) => q -> why } shouldBe TpchLakePlans.OneNodeAtSf1000(schema)
    }

  private def row(
      statement: String,
      run: Int,
      split: Long,
      one: Option[Long],
      mode: String,
      reason: Option[String],
      meters: StatementMeters = StatementMeters.Empty,
      rtt: Double = 0
  ) =
    Row(
      "remote",
      "1000",
      "by_key",
      "",
      "learn-off",
      4,
      None,
      rtt,
      statement,
      run,
      split,
      one,
      "n1",
      mode,
      reason,
      Some(2),
      5,
      None,
      None,
      meters,
      1
    )

  "a measurement" should "write one CSV line under the header" in {
    val r = Row(
      mode = "local",
      scale = "1.0",
      schema = "main",
      profile = "forced",
      pass = "",
      nodes = 4,
      targetPartitionBytes = Some(65536L),
      rttMs = 2,
      statement = "q01",
      run = 1,
      splitMs = 812,
      oneMs = Some(1500),
      node = "quack--t--lake--split--2",
      runMode = "engine",
      reason = None,
      stages = Some(2),
      tasks = 5,
      bytesRead = Some(123L),
      wireBytes = Some(456L),
      meters = StatementMeters(Some(31.25), 5L, Some(6.0), Some(512.5)),
      rows = 4
    )
    csv(r) shouldBe
      "local,1.0,main,forced,,4,65536,2.000,q01,1,812,1500,true,quack--t--lake--split--2,engine,," +
      "2,5,123,456,31.250,5,6.000,512.500,4,"
    csv(r).split(",", -1).length shouldBe Header.split(",").length
    Header should endWith(",rows,baseline_one_ms")
    csv(
      row("q14", 1, 900, None, "one_node", Some("one_node_cheaper")).copy(baselineMs = Some(870))
    ) shouldBe
      "remote,1000,by_key,,learn-off,4,,0.000,q14,1,900,,false,n1,one_node,one_node_cheaper,2,5,,," +
      ",0,,,1,870"
  }

  "the decisions" should "be judged run by run against the expectation" in {
    val rows = List(
      row("q01", 1, 100, Some(200), "engine", None),
      row("q01", 2, 100, Some(200), "one_node", Some("plan_drift")),
      row("q05", 1, 100, Some(200), "one_node", Some("not_worth_it")),
      row("q14", 1, 100, Some(200), "engine", None),
      row("count", 1, 100, Some(200), "one_node", Some("not_worth_it"))
    )
    val tpch = queriesOf(Suite.Tpch)
    decisionMisses(Expect.Report, Map.empty, rows, tpch) shouldBe Map.empty
    decisionMisses(Expect.Distribute, Map.empty, rows, tpch) shouldBe Map(
      "q01" -> List("run 2: one_node plan_drift, expected distributed"),
      "q05" -> List("run 1: one_node not_worth_it, expected distributed")
    )
    val pinned =
      Map("q01" -> None, "q05" -> Some("not_worth_it"), "q14" -> Some("one_node_cheaper"))
    decisionMisses(Expect.Pinned, pinned, rows, tpch) shouldBe Map(
      "q01" -> List("run 2: one_node plan_drift, pinned distributed"),
      "q14" -> List("run 1: engine, pinned one node one_node_cheaper")
    )
    decisionMisses(Expect.Pinned, Map.empty, rows.take(1), tpch) shouldBe
      Map("q01" -> List("run 1: engine, no pin"))
  }

  they should "judge every query of a TPC-DS run, past TPC-H's 22" in {
    val rows = List(
      row("q01", 1, 100, Some(200), "engine", None),
      row("q23", 1, 100, Some(200), "one_node", Some("not_worth_it")),
      row("q99", 1, 100, Some(200), "one_node", Some("plan_drift"))
    )
    decisionMisses(Expect.Distribute, Map.empty, rows, queriesOf(Suite.Tpcds)) shouldBe Map(
      "q23" -> List("run 1: one_node not_worth_it, expected distributed"),
      "q99" -> List("run 1: one_node plan_drift, expected distributed")
    )
    decisionMisses(Expect.Distribute, Map.empty, rows, queriesOf(Suite.Tpch)) shouldBe Map.empty
  }

  "an answer" should "differ from one node's in its rows, and under TPC-H in their order too" in {
    val one = List("a,1", "b,2", "c,3")
    compared(Suite.Tpch, one, one) shouldBe Comparison.Same
    compared(Suite.Tpcds, one, one) shouldBe Comparison.Same
    compared(Suite.Tpch, one.reverse, one) shouldBe Comparison.Differs("c,3 vs a,1")
    compared(Suite.Tpcds, one.reverse, one) shouldBe Comparison.OrderOnly
    compared(Suite.Tpcds, List("a,1", "a,1", "b,2"), List("a,1", "b,2", "b,2")) shouldBe
      Comparison.Differs("a,1 vs b,2")
    compared(Suite.Tpcds, List("a,1", "d,1"), List("a,1", "b,1")) shouldBe
      Comparison.Differs("d,1 vs b,1")
    compared(Suite.Tpcds, List("c,3"), one) shouldBe Comparison.Differs("1 rows against 3")
  }

  it should "be noted by query and run when only the order differs" in {
    orderOnlyLine(Nil) shouldBe "order only: none"
    orderOnlyLine(List("q34" -> List(1, 2), "q98" -> List(3))) shouldBe
      "order only (one node's rows in another order; check the ORDER BY): q34 runs 1, 2; q98 run 3"
  }

  "the verdicts" should "fail a miss or a different answer, and never pass a statement no one-node run compared" in {
    val rows = List(
      row("q01", 1, 100, Some(200), "engine", None),
      row("q02", 1, 100, Some(200), "engine", None),
      row("q03", 1, 100, None, "engine", None),
      row("q04", 1, 100, Some(200), "engine", None),
      row("q04", 2, 100, None, "engine", None)
    )
    val vs = verdicts(
      List("q01", "q02", "q03", "q04", "q05"),
      Map("q02" -> List("run 1: one_node plan_drift, pinned distributed")),
      Map("q01" -> List("run 1: 4 rows against 5")),
      rows
    )
    vs shouldBe List(
      "q01" -> Verdict.Fail(List("run 1: 4 rows against 5")),
      "q02" -> Verdict.Fail(List("run 1: one_node plan_drift, pinned distributed")),
      "q03" -> Verdict.NotCompared,
      "q04" -> Verdict.Pass,
      "q05" -> Verdict.NotCompared
    )
    acceptanceLine(vs) shouldBe
      "acceptance: 1 pass, 2 fail, 2 not compared (not compared: q03, q05) (failed: q01, q02)"
    acceptanceLine(List("q01" -> Verdict.Pass)) shouldBe
      "acceptance: 1 pass, 0 fail, 0 not compared"
  }

  "a run's history row" should "be the one row past the ids known before it, never a guess by count" in {
    def row(id: String) = parse(s"""{"id":"$id","runMode":"engine"}""").toOption.get
    val rows            = List(row("312"), row("311"), row("310"))
    arrived(rows, Set("310", "311")) shouldBe List(row("312"))
    runRow(arrived(rows, Set("310", "311"))) shouldBe Right(row("312"))
    // q67 at SF1000: a row of an earlier statement landed late, so the newest-row-by-count read
    // labelled each run with the row before its own. Two new rows are a failure, never a guess.
    runRow(arrived(rows, Set("310"))) shouldBe Left("2 new history rows, expected 1")
    runRow(arrived(rows, Set("310", "311", "312"))) shouldBe Left("0 new history rows, expected 1")
    historyId(parse("""{"id":309}""").toOption.get) shouldBe Some("309")
  }

  "a statement owing a history row" should "fail every later measured run's label, never take a row that may be the late one" in {
    def row(id: String) = parse(s"""{"id":"$id","runMode":"engine"}""").toOption.get

    /** The labels of measured runs reading `fresh`, after warm-ups that expected `warmups` rows and
      * saw `warmedUp`, threading what the statement owes as the benchmark does.
      */
    def labels(warmups: Int, warmedUp: Int, fresh: List[List[Json]]): List[Either[String, Json]] =
      fresh
        .foldLeft((owes(false, warmups, warmedUp), List.empty[Either[String, Json]])) {
          case ((owed, out), f) => (owes(owed, 1, f.size), out :+ measuredRow(owed, f))
        }
        ._2
    // The clean case: every warm-up's row arrived, each run reads its own.
    labels(2, 2, List(List(row("3")), List(row("4")))) shouldBe List(
      Right(row("3")),
      Right(row("4"))
    )
    // A short warm-up wait: the warm-up row still owed could be the first run's one new row.
    labels(2, 1, List(List(row("3")), List(row("4")))) shouldBe
      List(Left(EngineBenchmark.RowOwed), Left(EngineBenchmark.RowOwed))
    // A run that read no row: its row may land in the next run's wait, so every later run fails.
    labels(1, 1, List(List(row("3")), Nil, List(row("4")), List(row("5")))) shouldBe List(
      Right(row("3")),
      Left("0 new history rows, expected 1"),
      Left(EngineBenchmark.RowOwed),
      Left(EngineBenchmark.RowOwed)
    )
  }

  "the summary" should "give each statement's medians, decision time and streams, then the drifts and the bases" in {
    val q01   = StatementMeters(Some(40.0), 3L, Some(4.0), Some(50.0))
    val lines = summary(
      List(
        row("q01", 1, 100, Some(200), "engine", None, q01, rtt = 2),
        row("q01", 2, 120, Some(220), "engine", None, q01, rtt = 2),
        row("q01", 3, 110, Some(210), "engine", None, q01, rtt = 2),
        row("q02", 1, 300, None, "one_node", Some("plan_drift"), rtt = 2),
        row("q03", 1, 50, Some(50), "one_node", None),
        row("q04", 1, 100, None, "engine", None).copy(baselineMs = Some(300))
      ),
      Map("gate" -> 1.0, "default_rate" -> 3.0)
    )
    lines shouldBe List(
      "rtt 0.00 ms q03: split 50 ms, one node 50 ms, x1.00, engine 0/1, one_node 1",
      "rtt 0.00 ms q04: split 100 ms, one node 300 ms (baseline), x3.00, engine 1/1",
      "rtt 2.00 ms q01: split 110 ms, one node 210 ms, x1.91, engine 3/3, decide 40.0 ms (3), " +
        "streams 4.0 a run at 50.0 MiB/s (window 2000 MiB/s)",
      "rtt 2.00 ms q02: split 300 ms, one node not compared, engine 0/1, one_node plan_drift 1",
      "plan_drift: 1 of 6 runs",
      "decision bases: default_rate 3, gate 1"
    )
    summary(Nil, Map.empty) shouldBe List("plan_drift: 0 of 0 runs", "decision bases: none")
  }
