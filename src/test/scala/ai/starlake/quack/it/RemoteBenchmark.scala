package ai.starlake.quack.it

import ai.starlake.quack.it.EngineBenchmark.*
import ai.starlake.quack.it.EngineTpchWorld.{coordinatorOf, Timed}
import ai.starlake.quack.split.engine.{TpchLake, TpchLakePlans}
import io.circe.Json
import io.circe.parser.parse
import org.apache.arrow.flight.sql.FlightSqlClient
import org.apache.arrow.flight.{
  CallOption,
  CallOptions,
  FlightCallHeaders,
  FlightClient,
  FlightRuntimeException,
  FlightStatusCode,
  HeaderCallOption,
  Location
}
import org.apache.arrow.memory.RootAllocator
import org.apache.arrow.vector.FieldVector

import java.net.http.{HttpClient, HttpRequest, HttpResponse}
import java.net.{InetAddress, InetSocketAddress, NetworkInterface, Socket, URI, URLEncoder}
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, StandardOpenOption}
import java.time.Duration
import java.util.concurrent.TimeUnit
import scala.collection.mutable.ListBuffer
import scala.jdk.CollectionConverters.*
import scala.util.Try

/** The benchmark's remote mode: a running manager and one pool of its own, over REST and Flight SQL
  * as a tenant admin's personal access token `token` (read from `QOD_BENCH_TOKEN` by the caller,
  * never logged). Every statement of the run first distributed (the pool as it is, split on), each
  * after `warmups` unmeasured runs, its decision time and streams read from the manager's
  * `/metrics` around its measured runs; each measured run labelled with the one history row of its
  * statement whose id appeared after it (the warm-ups' rows set aside first); then, with the pool's
  * split turned off (`POST /api/pool/setSplit`) and back on whatever happens, the same runs on one
  * node, each held to `boundSec`: past it the statement is killed (`POST /api/statement/kill`) and
  * its runs are not compared. With `oneNode` false that pass is skipped, the split never turned
  * off, nothing compared, and `baseline`, an earlier run's CSV read before any query runs, gives
  * the one-node times instead. Answers are compared run by run ([[EngineBenchmark.compared]]), a
  * TPC-DS answer in another order only noted; the decisions are judged by `expect`
  * ([[EngineBenchmark.decisionMisses]]). Before the runs it checks the database's default schema is
  * `schema`, that the pool's split is on and, for the pinned decisions, that the pool runs the
  * nodes they were planned on ([[TpchLakePlans.BenchmarkNodes]]), lists the schema's data files and
  * times a TCP connect to each node's exchange port (the node's port + 1) that is not on this host,
  * the round trip the streams are held to. It changes nothing on the manager but the pool's split
  * flag.
  */
final class RemoteBenchmark(r: Remote, token: String, log: String => Unit) extends AutoCloseable:

  private val http =
    HttpClient
      .newBuilder()
      .version(HttpClient.Version.HTTP_1_1)
      .connectTimeout(Duration.ofSeconds(10))
      .build()

  private def request(method: String, path: String, body: Option[String]): (Int, String) =
    val b = HttpRequest
      .newBuilder(URI.create(r.url + path))
      .timeout(Duration.ofSeconds(60))
      .header("Content-Type", "application/json")
      .header("X-API-Key", token)
    val req = body match
      case Some(json) => b.method(method, HttpRequest.BodyPublishers.ofString(json)).build()
      case None       => b.method(method, HttpRequest.BodyPublishers.noBody()).build()
    val res = http.send(req, HttpResponse.BodyHandlers.ofString())
    (res.statusCode(), res.body())

  private def json(method: String, path: String, body: Option[String] = None): Json =
    val (code, text) = request(method, path, body)
    if code / 100 != 2 then throw new IllegalStateException(s"$method $path answered $code: $text")
    parse(text).fold(
      e => throw new IllegalStateException(s"$method $path: ${e.getMessage}"),
      identity
    )

  private def enc(v: String): String = URLEncoder.encode(v, StandardCharsets.UTF_8)

  private def body(fields: (String, Json)*): Option[String] = Some(Json.obj(fields*).noSpaces)

  // ---------- the pool and its database ----------

  private def poolJson(): Json =
    json("GET", "/api/pool/list").hcursor
      .downField("pools")
      .values
      .getOrElse(Nil)
      .find(p =>
        p.hcursor.get[String]("tenant").contains(r.tenant) &&
          p.hcursor.get[String]("tenantDb").contains(r.database) &&
          p.hcursor.get[String]("pool").contains(r.pool)
      )
      .getOrElse(throw new IllegalStateException(s"no pool ${r.pool} of ${r.database}"))

  /** The pool's nodes, `(host, port)`, as the manager lists them. */
  def nodes(): List[(String, Int)] =
    poolJson().hcursor
      .downField("nodes")
      .values
      .getOrElse(Nil)
      .toList
      .flatMap(n => n.hcursor.get[String]("host").toOption.zip(n.hcursor.get[Int]("port").toOption))

  def splitOn(): Boolean = poolJson().hcursor.get[Boolean]("split").getOrElse(false)

  def setSplit(on: Boolean): Unit =
    json(
      "POST",
      "/api/pool/setSplit",
      body(
        "tenant"   -> Json.fromString(r.tenant),
        "tenantDb" -> Json.fromString(r.database),
        "pool"     -> Json.fromString(r.pool),
        "split"    -> Json.fromBoolean(on)
      )
    )

  /** The database's default schema, the session path of every statement on its pools. */
  def defaultSchema(): Option[String] =
    json("GET", s"/api/database/list?tenant=${enc(r.tenant)}").hcursor
      .downField("tenantDbs")
      .values
      .getOrElse(Nil)
      .find(_.hcursor.get[String]("name").contains(r.database))
      .flatMap(_.hcursor.get[Option[String]]("defaultSchema").toOption.flatten)

  def fileCounts(): Map[String, Int] =
    EngineBenchmark.fileCounts(
      json(
        "GET",
        s"/api/catalog/tenant/${enc(r.tenant)}/database/${enc(r.database)}/schemas/" +
          s"${enc(r.schema)}/tables"
      )
    )

  /** The median of five TCP connects to each node's exchange port, the median over the nodes that
    * are not on this host, in ms; None when every node is.
    */
  def rttMs(nodes: List[(String, Int)]): Option[Double] =
    val here = NetworkInterface.getNetworkInterfaces.asScala
      .flatMap(_.getInetAddresses.asScala)
      .toSet
    def local(host: String): Boolean =
      Try(InetAddress.getAllByName(host).exists(a => a.isLoopbackAddress || here(a)))
        .getOrElse(false)
    def connect(host: String, port: Int): Option[Double] =
      Try {
        val socket = new Socket()
        try
          val start = System.nanoTime()
          socket.connect(new InetSocketAddress(host, port), 2000)
          (System.nanoTime() - start) / 1e6
        finally socket.close()
      }.toOption
    def middle(xs: List[Double]): Option[Double] =
      Option.when(xs.nonEmpty)(xs.sorted.apply((xs.size - 1) / 2))
    middle(nodes.filterNot((h, _) => local(h)).flatMap { (h, p) =>
      middle((1 to 5).toList.flatMap(_ => connect(h, p + 1)))
    })

  // ---------- history, metrics, kills ----------

  private def mark(sql: String): String = sql.linesIterator.next()

  /** The pool's history rows of `sql`, newest first ([[EngineTpchWorld.history]]'s search). */
  def history(sql: String): List[Json] =
    json(
      "GET",
      s"/api/history/statements?tenant=${enc(r.tenant)}&pool=${enc(r.pool)}&q=${enc(mark(sql))}" +
        "&limit=500"
    ).hcursor
      .downField("statements")
      .as[List[Json]]
      .getOrElse(Nil)
      .filter(_.hcursor.get[String]("sql").exists(_.linesIterator.nextOption().contains(mark(sql))))

  /** The rows of `sql` whose ids are not in `known`, once `count` of them arrived or 60 s passed,
    * newest first. History is written after the answer, through a queue, so a statement's row can
    * land after the next statement started: rows are told apart by id, never by count.
    */
  private def awaitArrived(sql: String, known: Set[String], count: Int): List[Json] =
    val deadline = System.nanoTime() + 60L * 1000000000L
    var fresh    = arrived(history(sql), known)
    while fresh.size < count && System.nanoTime() < deadline do
      Thread.sleep(500)
      fresh = arrived(history(sql), known)
    fresh

  private var scrapedAt = 0L

  /** The pool's meters as of the last scrape, until a statement runs. */
  private var current = Option.empty[Meters]

  /** The pool's meters in a `/metrics` scrape taken past [[EngineBenchmark.ScrapeSharedMs]] since
    * the last one, so never shared; the last scrape's while no statement ran since.
    */
  def meters(): Meters =
    current.getOrElse {
      val wait = scrapedAt + ScrapeSharedMs - System.currentTimeMillis()
      if wait > 0 then Thread.sleep(wait)
      val res = http.send(
        HttpRequest
          .newBuilder(URI.create(r.url + "/metrics"))
          .timeout(Duration.ofSeconds(60))
          .build(),
        HttpResponse.BodyHandlers.ofString()
      )
      scrapedAt = System.currentTimeMillis()
      if res.statusCode() != 200 then
        throw new IllegalStateException(s"GET /metrics answered ${res.statusCode()}")
      val m = EngineBenchmark.meters(res.body(), r.tenant, r.pool)
      current = Some(m)
      m
    }

  /** Kills every active statement of the pool that opens with `sql`'s first line. */
  def kill(sql: String): Unit =
    json("GET", "/api/node/active-statements").hcursor
      .downField("statements")
      .values
      .getOrElse(Nil)
      .filter(s =>
        s.hcursor.get[String]("pool").contains(r.pool) &&
          s.hcursor.get[String]("sql").exists(_.linesIterator.nextOption().contains(mark(sql)))
      )
      .flatMap(_.hcursor.get[String]("id").toOption)
      .foreach(id => request("POST", "/api/statement/kill", body("id" -> Json.fromString(id))))

  // ---------- Flight SQL ----------

  private val allocator = new RootAllocator()

  private val client: FlightClient =
    val location =
      if r.tls then Location.forGrpcTls(r.flightHost, r.flightPort)
      else Location.forGrpcInsecure(r.flightHost, r.flightPort)
    val builder = FlightClient.builder(allocator, location)
    if r.tls && !r.verify then builder.verifyServer(false)
    builder.build()

  private val flight = new FlightSqlClient(client)

  private def headers: HeaderCallOption =
    val h = new FlightCallHeaders()
    h.insert("authorization", s"Bearer $token")
    h.insert("tenant", r.tenant)
    h.insert("pool", r.pool)
    new HeaderCallOption(h)

  /** A run's end: its time and rows, past its bound, or failed with the error. */
  enum Outcome:
    case Done(t: Timed)
    case PastBound
    case Failed(message: String)

  /** `sql` read to its last batch, its rows kept when `keep`; held to `bound` seconds when given.
    */
  def query(sql: String, keep: Boolean, bound: Option[Int] = None): Outcome =
    val options: Array[CallOption] =
      Array(headers) ++ bound.map(s => CallOptions.timeout(s.toLong, TimeUnit.SECONDS))
    current = None
    val start = System.nanoTime()
    try
      val info   = flight.execute(sql, options*)
      val stream = flight.getStream(info.getEndpoints.get(0).getTicket, options*)
      try
        var rows = 0L
        val kept = List.newBuilder[String]
        while stream.next() do
          val root = stream.getRoot
          rows += root.getRowCount
          if keep then
            for i <- 0 until root.getRowCount do
              kept += root.getFieldVectors.asScala
                .map((v: FieldVector) => String.valueOf(v.getObject(i)))
                .mkString(",")
        Outcome.Done(
          Timed((System.nanoTime() - start) / 1000000L, rows, Option.when(keep)(kept.result()))
        )
      finally stream.close()
    catch
      case e: FlightRuntimeException
          if bound.nonEmpty && e.status().code() == FlightStatusCode.TIMED_OUT =>
        Try(kill(sql))
        Outcome.PastBound
      case e: Exception => Outcome.Failed(String.valueOf(e.getMessage))

  // ---------- the run ----------

  /** What a run found: the schema's data files by table, its lines, its verdicts and why it fails,
    * if it does.
    */
  final case class Report(
      files: Map[String, Int],
      rows: List[Row],
      verdicts: List[(String, Verdict)],
      failures: List[String],
      lines: List[String]
  )

  def run(): Report =
    val chosen =
      statementsOf(r.suite).filter((name, _) => r.statements.forall(_.contains(name)))
    val tpch = TpchLake.Queries.toSet
    // Every TPC-DS query's answer is kept in memory to be compared: most end in LIMIT 100, but
    // those that do not can be thousands of rows at scale factor 1 (q02 2513, q71 1018, q98 2516),
    // and some grow with the data (q34, q98). With no one-node pass nothing is compared.
    def keeps(name: String): Boolean =
      r.oneNode && (r.suite == Suite.Tpcds || tpch.contains(name))
    // Read before any query runs, so that a baseline that cannot be used costs no run.
    val oneNodeFrom: Map[String, Long] = r.baseline.fold(Map.empty[String, Long]) { path =>
      Try(Files.readString(path).linesIterator.toList).toEither.left
        .map(e => s"cannot read $path: ${e.getMessage}")
        .flatMap(baseline(_, r.scale, r.schema))
        .fold(e => throw new IllegalStateException(s"QOD_BENCH_ONE_NODE_BASELINE: $e"), identity)
    }
    val pool    = nodes()
    val failure = ListBuffer.empty[String]
    defaultSchema() match
      case Some(s) if s == r.schema => ()
      case other                    =>
        throw new IllegalStateException(
          s"the database's default schema is ${other.getOrElse("unset")}, QOD_BENCH_SCHEMA is " +
            s"${r.schema}: qod database update --tenant ${r.tenant} --name ${r.database} " +
            s"--default-schema ${r.schema}"
        )
    if !splitOn() then
      throw new IllegalStateException(
        s"the pool's split is off: qod pool set-split --tenant ${r.tenant} " +
          s"--db ${r.database} --pool ${r.pool} --split"
      )
    val planned = TpchLakePlans.BenchmarkNodes
    if r.expect == Expect.Pinned && pool.size != planned then
      throw new IllegalStateException(
        s"the pool runs ${pool.size} nodes and the pinned decisions were planned on $planned: " +
          s"qod pool scale --tenant ${r.tenant} --db ${r.database} --pool ${r.pool} " +
          s"--target-size $planned --dual $planned, or QOD_BENCH_EXPECT=report"
      )
    val rtt   = rttMs(pool)
    val files = fileCounts()
    val lines = ListBuffer(
      s"pool ${r.pool}: ${pool.size} nodes; ${rtt.fold("every node on this host")(ms =>
          f"round trip $ms%.3f ms to the nodes"
        )}",
      s"schema ${r.schema}, ${r.suite match
          case Suite.Tpch  => fileLine(files)
          case Suite.Tpcds => fileLineOf(files, TpcdsTables)
        }"
    )
    if !r.oneNode then
      lines += "one node: not run (QOD_BENCH_ONE_NODE=false), no answer compared" +
        r.baseline.fold("")(p => s"; one-node times of ${oneNodeFrom.size} statements from $p")
    lines.foreach(log)

    // Distributed, with the pool as it is.
    final case class Split(row: Json, t: Timed)
    val split   = scala.collection.mutable.LinkedHashMap.empty[String, List[Split]]
    val meterOf = scala.collection.mutable.Map.empty[String, StatementMeters]
    var bases   = Map.empty[String, Double]
    chosen.foreach { (name, sql) =>
      val keep  = keeps(name)
      var known = history(sql).flatMap(historyId).toSet
      (1 to r.warmups).foreach(_ => query(sql, keep = false, r.splitBoundSec))
      // The warm-ups' rows, set aside so that none is read as a measured run's. A row still owed
      // (a short wait, or a measured run that read none) may land in any later run's wait, so every
      // later run of the statement fails its label instead of taking it.
      val warmedUp = awaitArrived(sql, known, r.warmups)
      known ++= warmedUp.flatMap(historyId)
      var owed   = owes(false, r.warmups, warmedUp.size)
      val before = meters()
      val runs   = (1 to r.runs).toList.flatMap { run =>
        val outcome = query(sql, keep, r.splitBoundSec)
        val fresh   = awaitArrived(sql, known, 1)
        known ++= fresh.flatMap(historyId)
        val label = measuredRow(owed, fresh)
        owed = owes(owed, 1, fresh.size)
        outcome match
          case Outcome.Done(t) =>
            label match
              case Right(row) => Some(Split(row, t))
              case Left(why)  =>
                failure += s"$name run $run distributed: $why"
                None
          case other =>
            failure += s"$name run $run distributed: $other"
            None
      }
      val delta = meters().minus(before)
      bases = (bases.keySet ++ delta.bases.keySet)
        .map(b => b -> (bases.getOrElse(b, 0.0) + delta.bases.getOrElse(b, 0.0)))
        .toMap
      split(name) = runs
      meterOf(name) = delta.of(runs.size)
      log(s"$name distributed: ${runs.map(_.t.ms).mkString(", ")} ms")
    }

    // On one node: the same pool with its split off, back on whatever happens.
    val one = scala.collection.mutable.Map.empty[String, List[Option[Timed]]]
    if r.oneNode then
      setSplit(false)
      try
        chosen.foreach { (name, sql) =>
          val keep = keeps(name)
          var past = false
          one(name) = (1 to r.runs).toList.map { run =>
            if past then None
            else
              query(sql, keep, Some(r.boundSec)) match
                case Outcome.Done(t)   => Some(t)
                case Outcome.PastBound =>
                  past = true
                  log(s"$name on one node: past ${r.boundSec} s, not compared")
                  None
                case Outcome.Failed(m) =>
                  failure += s"$name run $run on one node: $m"
                  None
          }
        }
      finally setSplit(true)

    val answers   = scala.collection.mutable.Map.empty[String, List[String]]
    val orderOnly = scala.collection.mutable.LinkedHashMap.empty[String, List[Int]]
    val rows      = chosen.flatMap { (name, _) =>
      split.getOrElse(name, Nil).zipWithIndex.map { (s, i) =>
        val o = one.getOrElse(name, Nil).lift(i).flatten
        o.foreach { t =>
          if s.t.rows != t.rows then
            answers(name) = answers.getOrElse(name, Nil) :+
              s"run ${i + 1}: ${s.t.rows} rows against ${t.rows}"
          // A difference in the rows fails the run; under TPC-DS, the same rows in another order
          // (ties an ORDER BY leaves) are noted by query and run, never failed (see compared).
          for a <- s.t.answer; b <- t.answer do
            compared(r.suite, a, b) match
              case Comparison.Same      => ()
              case Comparison.OrderOnly =>
                orderOnly(name) = orderOnly.getOrElse(name, Nil) :+ (i + 1)
                log(s"$name run ${i + 1}: one node's rows in another order")
              case Comparison.Differs(d) =>
                answers(name) = answers.getOrElse(name, Nil) :+ s"run ${i + 1}: $d"
        }
        Row(
          "remote",
          r.scale,
          r.schema,
          "",
          r.pass,
          pool.size,
          None,
          rtt.getOrElse(0.0),
          name,
          i + 1,
          s.t.ms,
          o.map(_.ms),
          coordinatorOf(s.row),
          EngineTpchWorld.runMode(s.row),
          EngineTpchWorld.reason(s.row),
          EngineTpchWorld.stages(s.row),
          EngineTpchWorld.tasks(s.row).size,
          EngineTpchWorld.bytesRead(s.row),
          None,
          meterOf.getOrElse(name, StatementMeters.Empty),
          s.t.rows,
          oneNodeFrom.get(name)
        )
      }
    }
    write(rows)
    val pinned   = if r.expect == Expect.Pinned then pins(r.schema) else Map.empty
    val verdicts = EngineBenchmark.verdicts(
      chosen.map(_._1),
      decisionMisses(r.expect, pinned, rows, queriesOf(r.suite)),
      answers.toMap,
      rows
    )
    if r.expect == Expect.Pinned && learned(bases).nonEmpty then
      failure += s"decisions used learned rates (${learned(bases).mkString(", ")}): run a pinned " +
        "pass on a manager started with QOD_SPLIT_LEARN=false"
    verdicts.collect { case (n, Verdict.Fail(why)) => failure += s"$n: ${why.mkString("; ")}" }
    val noted = r.suite match
      case Suite.Tpch  => Nil
      case Suite.Tpcds => List(orderOnlyLine(orderOnly.toList))
    val out = lines.toList ++ summary(rows, bases) ++ noted :+ acceptanceLine(verdicts) :+
      s"CSV: ${r.out}"
    Report(files, rows, verdicts, failure.toList, out)

  private def write(rows: List[Row]): Unit =
    val out = r.out.toAbsolutePath
    Option(out.getParent).foreach(Files.createDirectories(_))
    val fresh  = !Files.exists(out)
    val writer = Files.newBufferedWriter(out, StandardOpenOption.CREATE, StandardOpenOption.APPEND)
    try
      if fresh then writer.write(Header + "\n")
      rows.foreach(row => writer.write(csv(row) + "\n"))
    finally writer.close()

  def close(): Unit =
    Try(client.close())
    allocator.close()
