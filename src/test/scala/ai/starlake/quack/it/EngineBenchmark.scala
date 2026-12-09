package ai.starlake.quack.it

import ai.starlake.quack.it.EngineTpchWorld.difference
import ai.starlake.quack.split.engine.{TpchLake, TpchLakePlans, TpchSf1000}
import io.circe.Json

import java.nio.file.{Files, Path, Paths}
import scala.util.Try

/** The distributed engine's benchmark: its settings, one CSV line per measurement, what it reads
  * from `/metrics`, its acceptance and the summary it prints. Two modes share it: local
  * ([[EngineBenchmarkSpec]], a manager in-process over TPC-H it loads, one pool split and one not)
  * and remote ([[RemoteBenchmark]], a running manager and one of its pools, measured with
  * distribution on and then off).
  */
object EngineBenchmark:

  enum Profile(val wire: String):
    /** The product's own split settings. */
    case Default extends Profile("default")

    /** [[EngineTpchWorld.forced]]: every statement the planner can cut is distributed. */
    case Forced extends Profile("forced")

  /** What the remote mode accepts of each query's decision ([[queriesOf]]), measured run by
    * measured run.
    */
  enum Expect(val wire: String):
    /** Distributed, every run. */
    case Distribute extends Expect("distribute")

    /** As the scale factor 1000 recording of the run's schema pins it under the product's settings
      * ([[pins]]): distributed, or on one node for the pinned reason.
      */
    case Pinned extends Expect("pinned")

    /** Reported, never judged. */
    case Report extends Expect("report")

  /** What a local run measures (environment variables, defaults in brackets): the scale factor
    * `QOD_BENCH_SF` [1]; the split settings `QOD_BENCH_PROFILE`, `default` or `forced` [forced];
    * the runs of each statement on each pool `QOD_BENCH_RUNS` [5, so a median outlasts two
    * outliers]; the round trips between nodes `QOD_BENCH_RTT_MS`, a comma-separated list, each
    * measured in turn [0]; the engine's `targetPartitionBytes` `QOD_BENCH_TARGET_PARTITION_BYTES`
    * [the profile's]; the nodes of the split pool `QOD_BENCH_NODES` [4]; the statements
    * `QOD_BENCH_STATEMENTS`, names of [[Statements]] [all]; the CSV it appends to `QOD_BENCH_OUT`
    * [target/engine-benchmark.csv].
    */
  final case class Settings(
      sf: Double,
      profile: Profile,
      runs: Int,
      rttsMs: List[Int],
      targetPartitionBytes: Option[Long],
      nodes: Int,
      statements: Option[List[String]],
      out: Path
  )

  /** What a remote run measures. `QOD_BENCH_URL` (one manager's REST address, never a load
    * balancer: `/metrics` is per manager) turns the remote mode on; `QOD_BENCH_TOKEN`, a personal
    * access token of a tenant admin, authenticates both REST and Flight SQL and is read by
    * [[RemoteBenchmark]] alone, never kept here. Then (defaults in brackets): the Flight SQL
    * address `QOD_BENCH_FLIGHT`, `host:port` [the URL's host, port 31338]; `QOD_BENCH_FLIGHT_TLS`
    * [true]; `QOD_BENCH_FLIGHT_VERIFY`, false to accept a self-signed certificate [true]; the pool
    * `QOD_BENCH_TENANT`, `QOD_BENCH_DATABASE`, `QOD_BENCH_POOL` (required); the database's default
    * schema the run expects `QOD_BENCH_SCHEMA` [by_key]; the query set `QOD_BENCH_SUITE`, `tpch` or
    * `tpcds` [tpch]; the acceptance `QOD_BENCH_EXPECT`, `distribute`, `pinned` or `report` [pinned;
    * `tpcds` has no pinned decisions, so it takes `distribute` or `report`]; a label of the pass
    * `QOD_BENCH_PASS`, written in every line [learn-off]; a label of the data's scale
    * `QOD_BENCH_SF` [1000]; the measured runs of each statement `QOD_BENCH_RUNS` [3] after
    * `QOD_BENCH_WARMUPS` [1]; the bound of a one-node run `QOD_BENCH_ONE_NODE_BOUND_SEC` [3600];
    * the bound of a distributed run `QOD_BENCH_SPLIT_BOUND_SEC` [none], which holds the warm-ups
    * too (one past it is killed and ignored) and fails a measured run past it (killed, never
    * compared); `QOD_BENCH_STATEMENTS`, names of the suite's statements [all]; `QOD_BENCH_OUT`
    * [target/engine-benchmark-remote.csv]; `QOD_BENCH_ONE_NODE`, false to skip the one-node pass
    * [true], which leaves every statement not compared, its answers unchecked; with it,
    * `QOD_BENCH_ONE_NODE_BASELINE`, the CSV of an earlier run whose one-node times ([[baseline]])
    * the summary and the CSV's `baseline_one_ms` give instead [none].
    */
  final case class Remote(
      url: String,
      flightHost: String,
      flightPort: Int,
      tls: Boolean,
      verify: Boolean,
      tenant: String,
      database: String,
      pool: String,
      schema: String,
      expect: Expect,
      pass: String,
      scale: String,
      runs: Int,
      warmups: Int,
      boundSec: Int,
      statements: Option[List[String]],
      out: Path,
      suite: Suite = Suite.Tpch,
      splitBoundSec: Option[Int] = None,
      oneNode: Boolean = true,
      baseline: Option[Path] = None
  )

  /** The query set a remote run measures: `QOD_BENCH_SUITE`, `tpch` [the default] or `tpcds`. */
  enum Suite(val wire: String):
    case Tpch  extends Suite("tpch")
    case Tpcds extends Suite("tpcds")

  /** DuckDB v2.0.1's 99 TPC-DS texts (`tpcds_queries()`), one file `qNN.sql` each, q09's thresholds
    * scaled to scale factor 1000 as qgen draws them. The files hold the texts alone:
    * [[TpcdsStatements]] opens each with a comment naming it.
    */
  val TpcdsQueryDir: Path = Paths.get("src/test/resources/engine/tpcds-sf1000/queries")

  /** The TPC-DS queries' names, `q01` to `q99`. */
  val TpcdsQueries: List[String] = (1 to 99).toList.map(i => f"q$i%02d")

  /** Each TPC-DS query by name, its text read from [[TpcdsQueryDir]] and opened by `-- tpcds qNN`,
    * the first line the run finds it by in the history and among the active statements.
    */
  lazy val TpcdsStatements: List[(String, String)] =
    TpcdsQueries.map { name =>
      name -> (s"-- tpcds $name\n" + Files.readString(TpcdsQueryDir.resolve(s"$name.sql")))
    }

  def statementsOf(suite: Suite): List[(String, String)] = suite match
    case Suite.Tpch  => Statements
    case Suite.Tpcds => TpcdsStatements

  /** The statements of `suite` whose decisions [[decisionMisses]] judges: TPC-H's 22 queries (not
    * [[TpchLake.Shapes]]), or every TPC-DS query.
    */
  def queriesOf(suite: Suite): Set[String] = suite match
    case Suite.Tpch  => TpchLake.Queries.toSet
    case Suite.Tpcds => TpcdsQueries.toSet

  /** The TPC-DS tables whose files the run line lists, the facts first. */
  val TpcdsTables: List[String] = List(
    "store_sales",
    "catalog_sales",
    "web_sales",
    "inventory",
    "store_returns",
    "catalog_returns",
    "web_returns",
    "customer",
    "customer_address",
    "customer_demographics",
    "item",
    "date_dim"
  )

  /** The statements measured, by name: the 22 TPC-H queries, then [[TpchLake.Shapes]] (among them
    * the GROUP BYs on nearly unique keys, `unique_groups` and `unique_text`).
    */
  val Statements: List[(String, String)] =
    TpchLake.Queries.map(q => q -> EngineTpchWorld.marked(q)) ++
      TpchLake.Shapes.map((name, sql) => name -> EngineTpchWorld.markedAs(name, sql))

  private def reader(env: Map[String, String]) = new EnvReader(env)

  private final class EnvReader(env: Map[String, String]):
    def apply[A](name: String, default: A)(parse: String => Option[A]): Either[String, A] =
      env.get(name).map(_.trim).filter(_.nonEmpty) match
        case None    => Right(default)
        case Some(v) => parse(v).toRight(s"$name: cannot use $v")
    def required(name: String): Either[String, String] =
      env.get(name).map(_.trim).filter(_.nonEmpty).toRight(s"$name is required")
    def statements: Either[String, Option[List[String]]] = statementsIn(Statements)
    def statementsIn(known: List[(String, String)]): Either[String, Option[List[String]]] =
      apply("QOD_BENCH_STATEMENTS", Option.empty[List[String]])(v =>
        val names = v.split(",").toList.map(_.trim)
        Option.when(names.forall(n => known.exists(_._1 == n)))(Some(names))
      )
    def path(default: String): Either[String, Path] =
      apply("QOD_BENCH_OUT", Paths.get(default))(v => Try(Paths.get(v)).toOption)
    def bool(name: String, default: Boolean): Either[String, Boolean] =
      apply(name, default)(v => v.toBooleanOption)

  def settings(env: Map[String, String]): Either[String, Settings] =
    val read = reader(env)
    for
      sf      <- read("QOD_BENCH_SF", 1.0)(_.toDoubleOption.filter(_ > 0))
      profile <- read("QOD_BENCH_PROFILE", Profile.Forced)(v => Profile.values.find(_.wire == v))
      runs    <- read("QOD_BENCH_RUNS", 5)(_.toIntOption.filter(_ >= 1))
      rtts    <- read("QOD_BENCH_RTT_MS", List(0))(v =>
        val parts = v.split(",").toList.map(_.trim.toIntOption)
        Option.when(parts.forall(_.exists(_ >= 0)))(parts.flatten)
      )
      target <- read("QOD_BENCH_TARGET_PARTITION_BYTES", Option.empty[Long])(v =>
        v.toLongOption.filter(_ > 0).map(Some(_))
      )
      nodes      <- read("QOD_BENCH_NODES", 4)(_.toIntOption.filter(_ >= 2))
      statements <- read.statements
      out        <- read.path("target/engine-benchmark.csv")
    yield Settings(sf, profile, runs, rtts, target, nodes, statements, out)

  /** The remote mode's settings, or None when `QOD_BENCH_URL` is not set. */
  def remote(env: Map[String, String]): Option[Either[String, Remote]] =
    env.get("QOD_BENCH_URL").map(_.trim).filter(_.nonEmpty).map { url =>
      val read = reader(env)
      for
        base <- Try(java.net.URI.create(url.stripSuffix("/")))
          .filter(u => Option(u.getHost).nonEmpty && Set("http", "https")(u.getScheme))
          .toOption
          .toRight(s"QOD_BENCH_URL: cannot use $url")
        flight <- read("QOD_BENCH_FLIGHT", (base.getHost, 31338))(v =>
          v.split(":").toList match
            case List(h, p) if h.nonEmpty => p.toIntOption.filter(_ > 0).map(h -> _)
            case _                        => None
        )
        tls      <- read.bool("QOD_BENCH_FLIGHT_TLS", true)
        verify   <- read.bool("QOD_BENCH_FLIGHT_VERIFY", true)
        tenant   <- read.required("QOD_BENCH_TENANT")
        database <- read.required("QOD_BENCH_DATABASE")
        pool     <- read.required("QOD_BENCH_POOL")
        schema   <- read("QOD_BENCH_SCHEMA", "by_key")(v => Option.when(v.nonEmpty)(v))
        suite    <- read("QOD_BENCH_SUITE", Suite.Tpch)(v => Suite.values.find(_.wire == v))
        expect   <- read("QOD_BENCH_EXPECT", Expect.Pinned)(v => Expect.values.find(_.wire == v))
        _        <- Either.cond(
          suite == Suite.Tpch || expect != Expect.Pinned,
          (),
          "QOD_BENCH_SUITE=tpcds has no pinned decisions: QOD_BENCH_EXPECT=report or distribute"
        )
        _ <- Either.cond(
          suite != Suite.Tpch || expect != Expect.Pinned || TpchSf1000.Schemas.contains(schema),
          (),
          s"QOD_BENCH_EXPECT=pinned: QOD_BENCH_SCHEMA must be one of " +
            TpchSf1000.Schemas.mkString(", ")
        )
        pass       <- read("QOD_BENCH_PASS", "learn-off")(v => Option.when(!v.contains(","))(v))
        scale      <- read("QOD_BENCH_SF", "1000")(v => Option.when(!v.contains(","))(v))
        runs       <- read("QOD_BENCH_RUNS", 3)(_.toIntOption.filter(_ >= 1))
        warmups    <- read("QOD_BENCH_WARMUPS", 1)(_.toIntOption.filter(_ >= 0))
        bound      <- read("QOD_BENCH_ONE_NODE_BOUND_SEC", 3600)(_.toIntOption.filter(_ >= 1))
        splitBound <- read("QOD_BENCH_SPLIT_BOUND_SEC", Option.empty[Int])(v =>
          v.toIntOption.filter(_ >= 1).map(Some(_))
        )
        statements <- read.statementsIn(statementsOf(suite))
        out        <- read.path("target/engine-benchmark-remote.csv")
        oneNode    <- read.bool("QOD_BENCH_ONE_NODE", true)
        baseline   <- read("QOD_BENCH_ONE_NODE_BASELINE", Option.empty[Path])(v =>
          Try(Paths.get(v)).toOption.map(Some(_))
        )
        _ <- Either.cond(
          baseline.isEmpty || !oneNode,
          (),
          "QOD_BENCH_ONE_NODE_BASELINE gives one-node times to a run that skips its own: " +
            "set QOD_BENCH_ONE_NODE=false"
        )
      yield Remote(
        base.toString,
        flight._1,
        flight._2,
        tls,
        verify,
        tenant,
        database,
        pool,
        schema,
        expect,
        pass,
        scale,
        runs,
        warmups,
        bound,
        statements,
        out,
        suite,
        splitBound,
        oneNode,
        baseline
      )
    }

  // ---------- one line per measured run ----------

  /** A statement's meters over its measured runs on the split pool ([[Meters.minus]] of the scrapes
    * around them): the decision time's mean, the decisions timed, and the streams between nodes per
    * run with their mean rate.
    */
  final case class StatementMeters(
      decideMs: Option[Double],
      decisions: Long,
      streamsPerRun: Option[Double],
      streamMibPerSec: Option[Double]
  )

  object StatementMeters:
    val Empty: StatementMeters = StatementMeters(None, 0L, None, None)

  /** One measured run of one statement, distributed and on one node. `oneMs` is None when the
    * one-node run did not finish within the bound or did not run (remote mode): the run is not
    * compared. `baselineMs` is the statement's one-node time from an earlier run's CSV, when the
    * remote run skipped its own one-node pass ([[baseline]]).
    */
  final case class Row(
      mode: String,
      scale: String,
      schema: String,
      profile: String,
      pass: String,
      nodes: Int,
      targetPartitionBytes: Option[Long],
      rttMs: Double,
      statement: String,
      run: Int,
      splitMs: Long,
      oneMs: Option[Long],
      node: String,
      runMode: String,
      reason: Option[String],
      stages: Option[Int],
      tasks: Int,
      bytesRead: Option[Long],
      wireBytes: Option[Long],
      meters: StatementMeters,
      rows: Long,
      baselineMs: Option[Long] = None
  )

  val Header: String =
    "mode,scale,schema,profile,pass,nodes,target_partition_bytes,rtt_ms,statement,run,split_ms," +
      "one_ms,compared,node,run_mode,reason,stages,tasks,bytes_read,wire_bytes,decide_ms," +
      "decisions,streams_per_run,stream_mib_per_sec,rows,baseline_one_ms"

  private def num(d: Double): String = f"$d%.3f"

  def csv(r: Row): String =
    List(
      r.mode,
      r.scale,
      r.schema,
      r.profile,
      r.pass,
      r.nodes.toString,
      r.targetPartitionBytes.fold("")(_.toString),
      num(r.rttMs),
      r.statement,
      r.run.toString,
      r.splitMs.toString,
      r.oneMs.fold("")(_.toString),
      r.oneMs.isDefined.toString,
      r.node,
      r.runMode,
      r.reason.getOrElse(""),
      r.stages.fold("")(_.toString),
      r.tasks.toString,
      r.bytesRead.fold("")(_.toString),
      r.wireBytes.fold("")(_.toString),
      r.meters.decideMs.fold("")(num),
      r.meters.decisions.toString,
      r.meters.streamsPerRun.fold("")(num),
      r.meters.streamMibPerSec.fold("")(num),
      r.rows.toString,
      r.baselineMs.fold("")(_.toString)
    ).mkString(",")

  /** Each statement's one-node time from the CSV of an earlier run (`QOD_BENCH_ONE_NODE_BASELINE`),
    * for a remote run that skips its own one-node pass: the median of the statement's runs with a
    * one-node time at `scale` and `schema`. Its columns are found by name, so a CSV of an earlier
    * layout reads too. A baseline compares no answer: its statements stay not compared.
    */
  def baseline(
      lines: List[String],
      scale: String,
      schema: String
  ): Either[String, Map[String, Long]] =
    lines match
      case Nil            => Left("the baseline CSV is empty")
      case header :: body =>
        val cols    = header.split(",", -1).map(_.trim).zipWithIndex.toMap
        val missing = List("statement", "one_ms", "scale", "schema").filterNot(cols.contains)
        if missing.nonEmpty then Left(s"the baseline CSV has no ${missing.mkString(", ")} column")
        else
          val times = body.flatMap { line =>
            val cells              = line.split(",", -1)
            def cell(name: String) = cells.lift(cols(name)).getOrElse("")
            if cell("scale") == scale && cell("schema") == schema then
              cell("one_ms").toLongOption.map(cell("statement") -> _)
            else None
          }
          if times.isEmpty then
            Left(s"the baseline CSV has no one-node time at scale $scale, schema $schema")
          else Right(times.groupMap(_._1)(_._2).view.mapValues(median).toMap)

  /** The unmeasured runs of each statement before its measured ones in the local mode, on the split
    * pool and on the one-node pool: one per node, so each node has seen the statement (its verdicts
    * cached, its catalog read) as it has in steady use.
    */
  def warmups(s: Settings): (Int, Int) = (s.nodes, 1)

  // ---------- what /metrics says ----------

  /** How long `/metrics` shares one scrape (`MetricsEndpoint.Ttl`, 4 s), with a margin: a scrape
    * this long after the last is taken afresh.
    */
  val ScrapeSharedMs = 5000L

  /** The sum of the samples of `name` whose labels hold every pair of `labels`; 0 with none. */
  def sampled(scrape: String, name: String, labels: (String, String)*): Double =
    scrape.linesIterator
      .filter(l => l.startsWith(s"$name{") && labels.forall((k, v) => l.contains(s"$k=\"$v\"")))
      .flatMap(l => l.substring(l.lastIndexOf(' ') + 1).toDoubleOption)
      .sum

  /** The split meters of one pool in a scrape: `qod_split_decide_duration_ms` (sum, count),
    * `qod_engine_stream_bytes_per_sec` (sum, count) and `qod_split_decisions_total` by basis.
    */
  final case class Meters(
      decideMsSum: Double,
      decisions: Double,
      streamRateSum: Double,
      streams: Double,
      bases: Map[String, Double]
  ):
    def minus(o: Meters): Meters =
      Meters(
        decideMsSum - o.decideMsSum,
        decisions - o.decisions,
        streamRateSum - o.streamRateSum,
        streams - o.streams,
        (bases.keySet ++ o.bases.keySet)
          .map(b => b -> (bases.getOrElse(b, 0.0) - o.bases.getOrElse(b, 0.0)))
          .filter(_._2 > 0)
          .toMap
      )

    /** These meters of `runs` measured runs. */
    def of(runs: Int): StatementMeters =
      StatementMeters(
        Option.when(decisions > 0)(decideMsSum / decisions),
        decisions.round,
        Option.when(runs > 0)(streams / runs),
        Option.when(streams > 0)(streamRateSum / streams / Mib)
      )

  val Bases: List[String] =
    List("shape_rate", "pool_rate", "default_rate", "gate", "cooling_down", "remembered")

  /** The bases only a learned rate gives: a pinned pass must see none of them, as the pins were
    * planned at the default rate (`QOD_SPLIT_LEARN=false`).
    */
  def learned(bases: Map[String, Double]): List[String] =
    List("shape_rate", "pool_rate").filter(bases.contains)

  def meters(scrape: String, tenant: String, pool: String): Meters =
    val of = List("tenant" -> tenant, "pool" -> pool)
    Meters(
      sampled(scrape, "qod_split_decide_duration_ms_sum", of*),
      sampled(scrape, "qod_split_decide_duration_ms_count", of*),
      sampled(scrape, "qod_engine_stream_bytes_per_sec_sum", of*),
      sampled(scrape, "qod_engine_stream_bytes_per_sec_count", of*),
      Bases
        .map(b => b -> sampled(scrape, "qod_split_decisions_total", (of :+ ("basis" -> b))*))
        .filter(_._2 > 0)
        .toMap
    )

  private val Mib = 1024.0 * 1024.0

  /** A stream's flow-control window (plan 4, 4 MiB): no stream outruns a window per round trip. */
  val WindowBytes: Long = 4L << 20

  /** The rate the window allows one stream at a round trip of `rttMs`, in MiB/s; None at 0. */
  def windowBoundMibPerSec(rttMs: Double): Option[Double] =
    Option.when(rttMs > 0)(WindowBytes / Mib / (rttMs / 1000.0))

  // ---------- the tables' files ----------

  /** The data files of each table, from the catalog's table listing (`GET
    * /api/catalog/tenant/<t>/database/<d>/schemas/<s>/tables`).
    */
  def fileCounts(listing: Json): Map[String, Int] =
    listing.asArray
      .getOrElse(Vector.empty)
      .flatMap(t =>
        t.hcursor.get[String]("name").toOption.zip(t.hcursor.get[Int]("dataFileCount").toOption)
      )
      .toMap

  /** The data files of each TPC-H table, in [[TpchLake.Tables]]' order. */
  def fileLine(counts: Map[String, Int]): String =
    fileLineOf(counts, TpchLake.Tables.map(_.table))

  def fileLineOf(counts: Map[String, Int], tables: List[String]): String =
    tables
      .map(t => s"$t ${counts.getOrElse(t, 0)}")
      .mkString("files: ", ", ", "")

  // ---------- acceptance ----------

  /** Each TPC-H query's decision under the product's settings on the benchmark's eight nodes as the
    * scale factor 1000 recording of `schema` pins it: None for distributed, else the reason it
    * stays on one node.
    */
  def pins(schema: String): Map[String, Option[String]] =
    val nodes = s"n${TpchLakePlans.BenchmarkNodes}"
    Files
      .readString(TpchSf1000.Dir.resolve(schema).resolve("outcomes.txt"))
      .linesIterator
      .map(_.split(' ').toList)
      .collect {
        case name :: _ :: _ :: `nodes` :: "default" :: "split" :: _              => name -> None
        case name :: _ :: _ :: `nodes` :: "default" :: "one_node" :: reason :: _ =>
          name -> Some(reason)
      }
      .filter((name, _) => TpchLake.Queries.contains(name))
      .toMap

  /** A statement history row's id: the history API answers it as a string. */
  def historyId(row: Json): Option[String] =
    row.hcursor
      .get[String]("id")
      .toOption
      .orElse(row.hcursor.get[Long]("id").toOption.map(_.toString))

  /** The rows of `rows` (one statement's history, newest first) whose ids are not in `known`. */
  def arrived(rows: List[Json], known: Set[String]): List[Json] =
    rows.filter(row => historyId(row).exists(id => !known(id)))

  /** A measured run's history row: the one row that arrived with it. None (its row not written
    * within the wait) or several (a row of an earlier statement written late) fails the run's
    * labels instead of guessing.
    */
  def runRow(fresh: List[Json]): Either[String, Json] =
    fresh match
      case row :: Nil => Right(row)
      case rows       => Left(s"${rows.size} new history rows, expected 1")

  /** Why a measured run's label fails while its statement owes a history row. */
  val RowOwed =
    "an earlier run's history row has not arrived, so this run's row cannot be told from it"

  /** Whether a statement owes a history row after a step that expected `expected` new rows and read
    * `seen`: a warm-up wait that came back short, or a measured run that read none. Once owed, a
    * row stays owed, since it may land in any later run's wait.
    */
  def owes(owed: Boolean, expected: Int, seen: Int): Boolean = owed || seen < expected

  /** A measured run's history row, `fresh` the rows that arrived with it, while its statement
    * `owed` one: never taken then, as its one new row may be the late one ([[RowOwed]]), so the
    * run's label fails and its time is not compared; else [[runRow]].
    */
  def measuredRow(owed: Boolean, fresh: List[Json]): Either[String, Json] =
    if owed then Left(RowOwed) else runRow(fresh)

  /** How the measured runs of each of `queries` (the suite's, [[queriesOf]]) miss `expect`, by
    * query: a run that was not distributed when it should have been, or one distributed, or on one
    * node for another reason, when it is pinned to one node. Other statements are not judged.
    */
  def decisionMisses(
      expect: Expect,
      pinned: Map[String, Option[String]],
      rows: List[Row],
      queries: Set[String]
  ): Map[String, List[String]] =
    def distributed(r: Row): Boolean = r.runMode == "engine" && r.reason.isEmpty
    def shown(r: Row): String        =
      s"run ${r.run}: ${(r.runMode :: r.reason.toList).mkString(" ")}"
    rows
      .filter(r => queries.contains(r.statement))
      .flatMap { r =>
        val miss = expect match
          case Expect.Report     => None
          case Expect.Distribute =>
            Option.when(!distributed(r))(s"${shown(r)}, expected distributed")
          case Expect.Pinned =>
            pinned.get(r.statement) match
              case None       => Some(s"${shown(r)}, no pin")
              case Some(None) =>
                Option.when(!distributed(r))(s"${shown(r)}, pinned distributed")
              case Some(Some(why)) =>
                Option.when(r.runMode == "engine" || !r.reason.contains(why))(
                  s"${shown(r)}, pinned one node $why"
                )
        miss.map(r.statement -> _)
      }
      .groupMap(_._1)(_._2)

  /** How a distributed run's answer compares with one node's, as rows read in order. */
  enum Comparison:
    case Same

    /** The same rows (as a multiset) in another order: a note under TPC-DS ([[compared]]). */
    case OrderOnly

    case Differs(why: String)

  /** How the `split` answer compares with the `one`-node answer ([[EngineTpchWorld.difference]]).
    * Under TPC-H any difference differs, in the rows or in their order. Under TPC-DS the same rows
    * (as a multiset) in another order are [[Comparison.OrderOnly]]: some of its ORDER BYs leave
    * ties, which the two plans may order differently, so that never counts as a wrong answer, but
    * it is noted by query for a person to check against the query's ORDER BY (under a total one it
    * is a real miss). Any difference in the rows differs, other rows kept by a LIMIT that cuts ties
    * included.
    */
  def compared(suite: Suite, split: List[String], one: List[String]): Comparison =
    difference(split, one) match
      case None => Comparison.Same
      case Some(_) if suite == Suite.Tpcds && difference(split.sorted, one.sorted).isEmpty =>
        Comparison.OrderOnly
      case Some(d) => Comparison.Differs(d)

  /** The line naming each query whose answer came as one node's rows in another order, with the
    * runs that did ([[Comparison.OrderOnly]]), in the order given.
    */
  def orderOnlyLine(runs: List[(String, List[Int])]): String =
    if runs.isEmpty then "order only: none"
    else
      runs
        .map((n, rs) => s"$n run${if rs.size > 1 then "s" else ""} ${rs.mkString(", ")}")
        .mkString("order only (one node's rows in another order; check the ORDER BY): ", "; ", "")

  enum Verdict:
    case Pass
    case Fail(why: List[String])

    /** Decided as expected, but no one-node run finished within the bound: never a pass. */
    case NotCompared

  /** Each statement's verdict, in `names`' order: a decision miss or a different answer fails it;
    * otherwise a statement with no compared run is not compared; otherwise it passes.
    */
  def verdicts(
      names: List[String],
      decisions: Map[String, List[String]],
      answers: Map[String, List[String]],
      rows: List[Row]
  ): List[(String, Verdict)] =
    names.map { n =>
      val why = decisions.getOrElse(n, Nil) ++ answers.getOrElse(n, Nil)
      val ran = rows.filter(_.statement == n)
      n -> (
        if why.nonEmpty then Verdict.Fail(why)
        else if ran.isEmpty || ran.forall(_.oneMs.isEmpty) then Verdict.NotCompared
        else Verdict.Pass
      )
    }

  /** One line over every verdict: the counts, and the statements not compared and failed. */
  def acceptanceLine(vs: List[(String, Verdict)]): String =
    val failed = vs.collect { case (n, Verdict.Fail(_)) => n }
    val notCmp = vs.collect { case (n, Verdict.NotCompared) => n }
    val passed = vs.count(_._2 == Verdict.Pass)
    s"acceptance: $passed pass, ${failed.size} fail, ${notCmp.size} not compared" +
      (if notCmp.isEmpty then "" else notCmp.mkString(" (not compared: ", ", ", ")")) +
      (if failed.isEmpty then "" else failed.mkString(" (failed: ", ", ", ")"))

  // ---------- the local mode's latency gate ----------

  /** The middle run, or the lower middle of an even count. */
  def median(xs: Seq[Long]): Long =
    val sorted = xs.sorted
    sorted((sorted.size - 1) / 2)

  /** `QOD_SPLIT_MIN_SECONDS`' default, in ms: the statements the latency gate covers are those one
    * node answers under it.
    */
  val MinSecondsMs = 5000L

  def underMinSeconds(one: Seq[Long]): Boolean = median(one) < MinSecondsMs

  /** A statement keeps today's latency on a split-on pool: its median there is within 10 % or 25 ms
    * of its median on a pool with split off, whichever is larger.
    */
  def latencyKept(split: Seq[Long], one: Seq[Long]): Boolean =
    val o = median(one)
    median(split) <= math.max(o + o / 10, o + 25)

  // ---------- the summary ----------

  /** One line per round trip and statement: the medians (one node's over the compared runs), the
    * ratio of one node's time to the distributed one's, the run modes, the decision time, the
    * streams between nodes and their rate against what the window allows at the round trip; then
    * the count of plan drifts and the bases of the decisions.
    */
  def summary(rows: List[Row], bases: Map[String, Double]): List[String] =
    val per = rows.groupBy(r => (r.rttMs, r.statement)).toList.sortBy((k, _) => k).map { (k, rs) =>
      val split                                  = median(rs.map(_.splitMs))
      val ones                                   = rs.flatMap(_.oneMs)
      val base                                   = rs.flatMap(_.baselineMs)
      def against(o: Long, from: String): String =
        f"one node $o ms$from, x${o.toDouble / math.max(split, 1L).toDouble}%.2f"
      val one =
        if ones.nonEmpty then against(median(ones), "")
        else if base.nonEmpty then against(median(base), " (baseline)")
        else "one node not compared"
      val engine = rs.count(_.runMode == "engine")
      val others = rs
        .filter(_.runMode != "engine")
        .groupBy(r => (r.runMode, r.reason.getOrElse("")))
        .toList
        .map { case ((mode, reason), n) => s"$mode $reason ${n.size}".replace("  ", " ") }
        .sorted
      val m      = rs.head.meters
      val decide = m.decideMs.map(d => f"decide $d%.1f ms (${m.decisions})").toList
      val bound  = windowBoundMibPerSec(k._1).fold("")(b => f" (window $b%.0f MiB/s)")
      val stream = m.streamMibPerSec
        .map(r => f"streams ${m.streamsPerRun.getOrElse(0.0)}%.1f a run at $r%.1f MiB/s$bound")
        .toList
      (f"rtt ${k._1}%.2f ms ${k._2}: split $split ms, $one, engine $engine/${rs.size}" ::
        others ++ decide ++ stream).mkString(", ")
    }
    val drifts = rows.count(_.reason.contains("plan_drift"))
    val basis  = bases.toList.sortBy(_._1).map((b, n) => s"$b ${n.round}").mkString(", ")
    (per :+ s"plan_drift: $drifts of ${rows.size} runs") :+
      s"decision bases: ${if basis.isEmpty then "none" else basis}"
