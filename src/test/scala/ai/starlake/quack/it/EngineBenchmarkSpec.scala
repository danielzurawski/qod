package ai.starlake.quack.it

import org.scalatest.BeforeAndAfterAll
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.nio.file.{Files, StandardOpenOption}
import scala.collection.mutable.ListBuffer

/** The distributed engine's benchmark in its local mode, over TPC-H on DuckLake loaded into a fresh
  * [[EngineTpchWorld]], opt-in (`QOD_BENCH_ENGINE=1`; cancelled otherwise and without what
  * [[EngineTpchWorld.missing]] names). One manager per run, at the scale factor and with the
  * settings [[EngineBenchmark.Settings]] reads from the environment;
  * `scripts/dev/engine-benchmark.sh` loops over them. For each round trip between nodes (the relay
  * in front of each node's exchange holds each chunk half of it, each way) and each statement of
  * [[EngineBenchmark.Statements]], the warm-up runs ([[EngineBenchmark.warmups]], unmeasured), then
  * `runs` runs on the split pool and on the one-node pool, one CSV line each: the times, the node
  * the split pool's router picked, its run mode and reason, its stages and tasks, the bytes the
  * statement read from files and the bytes its streams carried between nodes, the decision time and
  * the streams `/metrics` counted over the statement's runs, and the rows.
  *
  * Gates: every run answers as many rows on both pools, and each TPC-H query the same rows; under
  * the forced profile every TPC-H query is distributed; under the default profile each statement
  * one node answers under `QOD_SPLIT_MIN_SECONDS` keeps its latency on the split pool
  * ([[EngineBenchmark.latencyKept]]).
  */
class EngineBenchmarkSpec extends AnyFlatSpec with Matchers with BeforeAndAfterAll:

  import EngineBenchmark.*
  import EngineTpchWorld.*

  private lazy val config = EngineBenchmark.settings(sys.env)

  private lazy val missing: Option[String] =
    if !sys.env.get("QOD_BENCH_ENGINE").contains("1") then Some("QOD_BENCH_ENGINE=1 (opt-in)")
    else config.left.toOption.orElse(EngineTpchWorld.missing)

  private var world: EngineTpchWorld          = null
  private var setupFailure: Option[Throwable] = None
  private var files: Map[String, Int]         = Map.empty

  /** A run's time bound under the forced profile: the product's. */
  private val RunTimeoutSec = 3600

  override def beforeAll(): Unit =
    if missing.isEmpty then
      try
        val s     = config.toOption.get
        val hocon = s.profile match
          case Profile.Forced  => forced(RunTimeoutSec, small = false, s.targetPartitionBytes)
          case Profile.Default =>
            "healthCheckIntervalSec = 30\n" +
              s.targetPartitionBytes.fold("")(t => s"engine.targetPartitionBytes = $t\n")
        world = new EngineTpchWorld(
          "tpch_bench",
          "benchtpchx",
          Ports(21130, 31430, 29530, 21132, 23460, 23460 + 4 * (s.nodes + 2)),
          hocon,
          splitNodes = s.nodes
        )
        world.boot()
        world.load(s.sf)
        files = fileCounts(
          world.stack.get(
            s"/api/catalog/tenant/${world.tenant}/database/${world.lake}/schemas/main/tables"
          )
        )
      catch case t: Throwable => setupFailure = Some(t)

  override def afterAll(): Unit = if world != null then world.stop()

  override def withFixture(test: NoArgTest): org.scalatest.Outcome =
    missing match
      case Some(m) => org.scalatest.Canceled(s"the engine benchmark needs $m")
      case None    =>
        setupFailure match
          case Some(t) => org.scalatest.Failed(s"benchmark setup failed: $t", t)
          case None    => super.withFixture(test)

  private def timed(pool: String, sql: String, keep: Boolean): Timed =
    world.timed(Reader, ReaderPw)(pool, sql, keep).fold(e => fail(s"$pool: $sql -> $e"), identity)

  private var scrapedAt = 0L

  /** The split pool's meters in a `/metrics` scrape that is never the shared one. */
  private def meters(): Meters =
    val wait = scrapedAt + ScrapeSharedMs - System.currentTimeMillis()
    if wait > 0 then Thread.sleep(wait)
    val (code, body) = world.stack.getStatus("/metrics", "none")
    code shouldBe 200
    scrapedAt = System.currentTimeMillis()
    EngineBenchmark.meters(body, world.tenant, "split")

  "the engine benchmark" should "time each statement on the split pool against one node" in {
    val s        = config.toOption.get
    val chosen   = Statements.filter((name, _) => s.statements.forall(_.contains(name)))
    val tpch     = ai.starlake.quack.split.engine.TpchLake.Queries.toSet
    val rows     = ListBuffer.empty[Row]
    val failures = ListBuffer.empty[String]
    var bases    = Map.empty[String, Double]
    val out      = s.out.toAbsolutePath
    Files.createDirectories(out.getParent)
    val fresh  = !Files.exists(out)
    val writer = Files.newBufferedWriter(out, StandardOpenOption.CREATE, StandardOpenOption.APPEND)
    try
      if fresh then writer.write(Header + "\n")
      // Each pool's session first: its handshake checks the password once, as a driver's does.
      List("split", "one").foreach(pool => timed(pool, "SELECT 1", keep = false))
      s.rttsMs.foreach { rtt =>
        world.relays.delay(rtt / 2L)
        chosen.foreach { (name, sql) =>
          val keep           = tpch.contains(name)
          val (onSplit, one) = warmups(s)
          (1 to onSplit).foreach(_ => timed("split", sql, keep = false))
          (1 to one).foreach(_ => timed("one", sql, keep = false))
          val before = meters()
          val runs   = (1 to s.runs).toList.map { run =>
            val wire  = world.relays.forwarded
            val seen  = world.history("split", sql).size
            val split = timed("split", sql, keep)
            val sent  = world.relays.forwarded - wire
            val hist  = world.awaitNewRow("split", sql, seen)
            val one   = timed("one", sql, keep)
            if split.rows != one.rows then
              failures += s"$name run $run: ${split.rows} rows against ${one.rows}"
            for a <- split.answer; b <- one.answer; d <- difference(a, b) do
              failures += s"$name run $run: $d"
            (run, split, one, sent, hist)
          }
          val delta = meters().minus(before)
          bases = (bases.keySet ++ delta.bases.keySet)
            .map(b => b -> (bases.getOrElse(b, 0.0) + delta.bases.getOrElse(b, 0.0)))
            .toMap
          runs.foreach { (run, split, one, sent, hist) =>
            val row = Row(
              "local",
              s.sf.toString,
              "main",
              s.profile.wire,
              "",
              s.nodes,
              s.targetPartitionBytes,
              rtt.toDouble,
              name,
              run,
              split.ms,
              Some(one.ms),
              coordinatorOf(hist),
              runMode(hist),
              reason(hist),
              stages(hist),
              tasks(hist).size,
              bytesRead(hist),
              Some(sent),
              delta.of(s.runs),
              split.rows
            )
            rows += row
            writer.write(csv(row) + "\n")
          }
          writer.flush()
        }
      }
    finally writer.close()
    info(fileLine(files))
    summary(rows.toList, bases).foreach(info(_))
    info(s"CSV: $out")
    withClue(failures.mkString("\n", "\n", "\n"))(failures shouldBe empty)
    val misses = s.profile match
      case Profile.Forced =>
        decisionMisses(
          Expect.Distribute,
          Map.empty,
          rows.toList,
          queriesOf(Suite.Tpch)
        ).toList.sorted.flatMap((n, ms) => ms.map(m => s"$n $m"))
      case Profile.Default =>
        rows.toList
          .groupBy(r => (r.rttMs, r.statement))
          .toList
          .sortBy(_._1)
          .collect {
            case ((rtt, name), rs)
                if underMinSeconds(rs.flatMap(_.oneMs)) &&
                  !latencyKept(rs.map(_.splitMs), rs.flatMap(_.oneMs)) =>
              s"$name (rtt $rtt ms): split ${median(rs.map(_.splitMs))} ms against one node " +
                s"${median(rs.flatMap(_.oneMs))} ms"
          }
    withClue(misses.mkString("\n", "\n", "\n"))(misses shouldBe empty)
  }
