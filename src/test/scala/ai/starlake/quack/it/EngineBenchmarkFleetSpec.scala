package ai.starlake.quack.it

import ai.starlake.quack.{FlightConfig, Main, ManagerConfig, QuackNativeConfig}
import ai.starlake.quack.edge.config.{AuthenticationConfig, OpaConfig}
import ai.starlake.quack.observability.metrics.MetricsConfig
import ai.starlake.quack.observability.metrics.MetricsConfigCodec.given
import ai.starlake.quack.ondemand.CatalogPgSecret
import ai.starlake.quack.ondemand.runtime.{QodNodeBinary, QodNodeTestBinary}
import ai.starlake.quack.ondemand.state.testkit.TestPostgres
import ai.starlake.quack.split.engine.{TpchLake, TpchSf1000}
import cats.effect.unsafe.implicits.global
import cats.effect.{ExitCode, FiberIO, IO}
import io.circe.Json
import io.circe.parser.parse
import org.scalatest.BeforeAndAfterAll
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import pureconfig.ConfigSource

import java.net.http.{HttpClient, HttpRequest, HttpResponse}
import java.net.{InetAddress, ServerSocket, URI}
import java.nio.file.{Files, Path, Paths}
import java.sql.{Connection, DriverManager}
import java.time.Duration
import scala.concurrent.duration.*
import scala.jdk.CollectionConverters.*
import scala.jdk.OptionConverters.*
import scala.sys.process.{Process, ProcessLogger}
import scala.util.Try

/** The benchmark's remote mode end to end, on this machine, as the runbook runs it on cloud
  * machines (`scripts/dev/engine-benchmark.md`): opt-in (`QOD_BENCH_FLEET=1`). TPC-H at scale
  * factor 0.1 written by this process into a DuckLake catalog in two schemas laid out as the scale
  * factor 1000 catalog is (`lineitem` and `orders` sorted by their key in `by_key`, by their date
  * in `by_date`, the other tables as one copy writes them, every file one row group), its data in a
  * local S3-compatible store (`weed`); the catalog dumped with `pg_dump`, its database dropped, and
  * the dump restored into a fresh database named as the tenant's database will be; a manager booted
  * in-process in fleet mode with the split settings of the end to end and learning off; a superuser
  * registering the restored catalog with `dataPath` equal to its `data_path` and the store's keys
  * in `objectStore`, as the runbook does; a pool of two nodes, each run by its own
  * `qod fleet join`; a tenant admin's personal access token. Then [[RemoteBenchmark]] over that
  * manager, once per schema (the database's default schema switched between them): every TPC-H
  * query answers as on one node, and is distributed but those [[OneNode]] names. Everything it made
  * is removed at the end.
  *
  * Cancelled without `QOD_BENCH_FLEET=1`, a qod-node that serves the exchange, `uv` and `cli/`, the
  * test Postgres, `pg_dump` and `pg_restore`, `weed` (`QOD_DEMO_WEED_BIN` or PATH), or DuckDB's
  * `tpch`, `ducklake`, `postgres` and `httpfs` extensions.
  */
class EngineBenchmarkFleetSpec extends AnyFlatSpec with Matchers with BeforeAndAfterAll:
  import Main.given

  private val RestPort   = 20970
  private val FlightPort = 31370
  private val Servers    = List("f1" -> 24480, "f2" -> 24482)
  private val JoinToken  = "benchfleet"
  private val Bucket     = "qodbench"
  private val Pool       = "bench"
  private val AdminUser  = "benchadmin"
  private val AdminPw    = "Bench-admin-0123456789"
  private val Ceiling    = 120.seconds

  /** Scale factor 0.1, each file one Parquet row group of [[RowGroupRows]] rows (DuckLake starts a
    * new file once one passes its `target_file_size`, at a row group's end): `lineitem` takes 74
    * files in each schema, `orders` 19, `partsupp` 10, `part` 3, `customer` 2.
    */
  private val Sf           = 0.1
  private val RowGroupRows = 8192

  /** The TPC-H queries each schema keeps on one node under the end to end's settings, and why: in
    * `by_date`, the shipping dates q14 (a month) and q20 (a year) read lie in too few of the
    * date-sorted `lineitem` files to cut, as q14's month does at scale factor 1000.
    */
  private val OneNode: Map[String, Map[String, String]] = Map(
    "by_key"  -> Map.empty,
    "by_date" -> Map("q14" -> "one_node_cheaper", "q20" -> "one_node_cheaper")
  )

  /** The tables each schema writes sorted, and the column. */
  private val Sorted: Map[String, Map[String, String]] = Map(
    "by_key"  -> Map("lineitem" -> "l_orderkey", "orders" -> "o_orderkey"),
    "by_date" -> Map("lineitem" -> "l_shipdate", "orders" -> "o_orderdate")
  )

  private val run          = java.lang.Long.toHexString(System.nanoTime() & 0xffffffL)
  private val DbPrefix     = "qod_benchfleet"
  private val controlPlane = s"${DbPrefix}_test_$run"
  private val source       = s"${DbPrefix}_test_src$run"
  private val tenant       = s"benchfleet$run"
  private val database     = s"${tenant}_bench"
  private val dataPath     = s"s3://$Bucket/$run/"

  // The store's keys, made for this run and never printed.
  private val storeKey = s"bench${java.util.UUID.randomUUID().toString.replace("-", "").take(16)}"
  private val storeSecret = java.util.UUID.randomUUID().toString.replace("-", "")

  private def onPath(exe: String): Option[String] =
    sys.env
      .getOrElse("PATH", "")
      .split(java.io.File.pathSeparator)
      .map(Paths.get(_, exe))
      .find(Files.isExecutable(_))
      .map(_.toString)

  private lazy val weedBin: Option[String] =
    sys.env.get("QOD_DEMO_WEED_BIN").filter(_.trim.nonEmpty).orElse(onPath("weed"))

  private val cliDir = new java.io.File("cli")

  private def extensionsLoad: Boolean =
    Try {
      val c = DriverManager.getConnection("jdbc:duckdb:")
      try List("LOAD tpch", "LOAD ducklake", "LOAD postgres", "LOAD httpfs").foreach(exec(c, _))
      finally c.close()
    }.isSuccess

  private lazy val missing: Option[String] =
    if !sys.env.get("QOD_BENCH_FLEET").contains("1") then Some("QOD_BENCH_FLEET=1 (opt-in)")
    else if QodNodeTestBinary.path.isEmpty then Some("a qod-node build (QOD_NODE_BIN)")
    else if !QodNodeBinary.servesExchange(QodNodeTestBinary.path.get) then
      Some("a qod-node that serves the exchange")
    else if onPath("uv").isEmpty || !cliDir.isDirectory then Some("uv and cli/")
    else if !TestPostgres.reachable then Some("the test Postgres")
    else if onPath("pg_dump").isEmpty || onPath("pg_restore").isEmpty then
      Some("pg_dump and pg_restore on PATH")
    else if weedBin.isEmpty then Some("weed (QOD_DEMO_WEED_BIN or PATH)")
    else if !extensionsLoad then Some("DuckDB's tpch, ducklake, postgres and httpfs extensions")
    else None

  private val http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(2)).build()

  private var work: Path                                                 = null
  private var weed: Option[java.lang.Process]                            = None
  private var s3Port                                                     = 0
  private var manager: FiberIO[Either[Throwable, ExitCode]]              = null
  @volatile private var bootOutcome: Option[Either[Throwable, ExitCode]] = None
  private var session                                                    = ""
  private var token                                                      = ""
  private val joins = scala.collection.mutable.ListBuffer.empty[(Process, Path)]

  // ---------- helpers ----------

  private def exec(c: Connection, sql: String): Unit =
    val st = c.createStatement()
    try st.execute(sql)
    finally st.close()

  private def lit(s: String): String = "'" + s.replace("'", "''") + "'"

  private def await[A](what: String, ceiling: FiniteDuration = Ceiling)(probe: => Option[A]): A =
    val deadline = System.nanoTime() + ceiling.toNanos
    var last     = Option.empty[A]
    var lastErr  = ""
    while last.isEmpty && System.nanoTime() < deadline do
      bootOutcome.foreach(o => fail(s"the manager exited while waiting for $what: $o"))
      last =
        try probe
        catch
          case t: Throwable =>
            lastErr = s" (last error: ${t.getMessage})"
            None
      if last.isEmpty then Thread.sleep(500)
    last.getOrElse(fail(s"timed out after $ceiling waiting for $what$lastErr"))

  private def request(method: String, path: String, body: Option[String]): (Int, String) =
    val b = HttpRequest
      .newBuilder(URI.create(s"http://127.0.0.1:$RestPort$path"))
      .timeout(Duration.ofSeconds(60))
      .header("X-API-Key", session)
      .header("Content-Type", "application/json")
    val req = body match
      case Some(json) => b.method(method, HttpRequest.BodyPublishers.ofString(json)).build()
      case None       => b.method(method, HttpRequest.BodyPublishers.noBody()).build()
    val r = http.send(req, HttpResponse.BodyHandlers.ofString())
    (r.statusCode(), r.body())

  private def post(path: String, fields: (String, Json)*): Json =
    val (code, body) = request("POST", path, Some(Json.obj(fields*).noSpaces))
    withClue(s"POST $path -> $code $body: ")(code should (be >= 200 and be < 300))
    if body.isBlank then Json.Null else parse(body).fold(e => fail(e.getMessage), identity)

  private def str(v: String): Json = Json.fromString(v)

  private def login(user: String, password: String, tenant: Option[String]): String =
    val body = Json.obj(
      ("username" -> str(user)) :: ("password" -> str(password)) ::
        tenant.map("tenant" -> str(_)).toList*
    )
    val r = http.send(
      HttpRequest
        .newBuilder(URI.create(s"http://127.0.0.1:$RestPort/api/auth/login"))
        .timeout(Duration.ofSeconds(20))
        .header("Content-Type", "application/json")
        .POST(HttpRequest.BodyPublishers.ofString(body.noSpaces))
        .build(),
      HttpResponse.BodyHandlers.ofString()
    )
    withClue(s"login of $user: ")(r.statusCode() shouldBe 200)
    parse(r.body()).toOption
      .flatMap(_.hcursor.get[String]("token").toOption)
      .getOrElse(fail("no token in the login response"))

  // ---------- the store ----------

  private def freePorts(n: Int): List[Int] =
    val socks = List.fill(n)(new ServerSocket(0, 50, InetAddress.getLoopbackAddress))
    try socks.map(_.getLocalPort)
    finally socks.foreach(_.close())

  private def startStore(): Unit =
    val dir = Files.createDirectories(work.resolve("store"))
    Files.createDirectories(dir.resolve("data"))
    Files.createDirectories(dir.resolve("logs"))
    Files.writeString(
      dir.resolve("s3.json"),
      s"""{"identities":[{"name":"bench","credentials":[{"accessKey":"$storeKey",
         |"secretKey":"$storeSecret"}],"actions":["Admin","Read","Write","List","Tagging"]}]}""".stripMargin
    )
    val List(s3, s3g, m, mg, v, vg, f, fg) = freePorts(8): @unchecked
    s3Port = s3
    weed = Some(
      new ProcessBuilder(
        weedBin.get,
        s"-logdir=${dir.resolve("logs")}",
        "server",
        s"-dir=${dir.resolve("data")}",
        "-ip=127.0.0.1",
        "-ip.bind=127.0.0.1",
        s"-master.port=$m",
        s"-master.port.grpc=$mg",
        s"-volume.port=$v",
        s"-volume.port.grpc=$vg",
        s"-filer.port=$f",
        s"-filer.port.grpc=$fg",
        "-s3",
        s"-s3.port=$s3",
        s"-s3.port.grpc=$s3g",
        s"-s3.config=${dir.resolve("s3.json")}",
        "-s3.port.iceberg=0",
        "-s3.port.lance=0",
        "-s3.autoCreateBucket=true",
        "-master.volumeSizeLimitMB=1024"
      ).redirectErrorStream(true).redirectOutput(dir.resolve("logs/weed.out").toFile).start()
    )
    val probe = HttpRequest.newBuilder(URI.create(s"http://127.0.0.1:$s3/")).build()
    await("weed's S3 port", 60.seconds) {
      Option.when(
        Try(http.send(probe, HttpResponse.BodyHandlers.discarding()).statusCode()).toOption
          .contains(403)
      )(())
    }

  // ---------- the catalog ----------

  /** TPC-H into the catalog of `db`, its files in the store under [[dataPath]], in both schemas. */
  private def load(db: String): Unit =
    val c = DriverManager.getConnection("jdbc:duckdb:")
    try
      List("LOAD tpch", "LOAD ducklake", "LOAD postgres", "LOAD httpfs").foreach(exec(c, _))
      exec(
        c,
        s"CREATE SECRET bench_store (TYPE s3, KEY_ID ${lit(storeKey)}, SECRET ${lit(storeSecret)}, " +
          s"REGION 'us-east-1', ENDPOINT '127.0.0.1:$s3Port', URL_STYLE 'path', USE_SSL false)"
      )
      exec(c, CatalogPgSecret.createSql("bench_pg", TestPostgres.pgPass))
      val path = CatalogPgSecret.connstr(
        TestPostgres.pgHost,
        TestPostgres.pgPort.toString,
        db,
        TestPostgres.pgUser
      )
      exec(
        c,
        s"ATTACH ${lit(path)} AS lake (DATA_PATH ${lit(dataPath)}, " +
          s"${CatalogPgSecret.metadataParameters("bench_pg")})"
      )
      exec(c, CatalogPgSecret.dropSql("bench_pg"))
      exec(c, "CALL lake.set_option('target_file_size', '1KB')")
      exec(c, s"CALL lake.set_option('parquet_row_group_size', $RowGroupRows)")
      exec(c, s"CALL dbgen(sf = $Sf)")
      TpchSf1000.Schemas.foreach { schema =>
        exec(c, s"CREATE SCHEMA lake.$schema")
        TpchLake.Tables.map(_.table).foreach { t =>
          val target = s"lake.$schema.$t"
          Sorted(schema).get(t) match
            case Some(col) =>
              exec(c, s"CREATE TABLE $target AS SELECT * FROM memory.main.$t LIMIT 0")
              exec(c, s"ALTER TABLE $target SET SORTED BY ($col)")
              exec(c, s"INSERT INTO $target SELECT * FROM memory.main.$t ORDER BY $col")
            case None => exec(c, s"CREATE TABLE $target AS SELECT * FROM memory.main.$t")
        }
      }
      exec(c, "DETACH lake")
    finally c.close()

  /** The catalog built in its own database, dumped, that database dropped, and the dump restored
    * into a fresh one named as the tenant's database: the runbook's attach path.
    */
  private def catalog(): Unit =
    TestPostgres.psql("postgres", s"""CREATE DATABASE "$source"""")
    load(source)
    val dump = work.resolve("bench.dump")
    val rc   = Process(
      Seq(
        "pg_dump",
        "--format=custom",
        "-h",
        TestPostgres.pgHost,
        "-p",
        TestPostgres.pgPort.toString,
        "-U",
        TestPostgres.pgUser,
        "-f",
        dump.toString,
        source
      ),
      None,
      "PGPASSWORD" -> TestPostgres.pgPass
    ).!
    rc shouldBe 0
    TestPostgres.dropDatabase(source)
    TpchSf1000.restore(dump, database)

  // ---------- the manager ----------

  private def bootManager(): Unit =
    val overlay = ConfigSource.string(
      s"""
         |quack-on-demand {
         |  host = "127.0.0.1"
         |  port = $RestPort
         |  runtimeType = "fleet"
         |  nodeAuthz.internalUrl = "http://127.0.0.1:${RestPort + 1}"
         |  reconcileIntervalSec = 2
         |  ha.enabled = false
         |  embeddedPostgres.enabled = false
         |  admin { username = "admin", password = "admin", kind = "admin" }
         |  auth.management.sessionJwtSecret = "bench-fleet-session-secret-0123456789abcdef"
         |  defaultMetastore {
         |    pgHost = "${TestPostgres.pgHost}"
         |    pgPort = "${TestPostgres.pgPort}"
         |    pgUser = "${TestPostgres.pgUser}"
         |    pgPassword = "${TestPostgres.pgPass}"
         |    dbName = "$controlPlane"
         |    dataPath = "${work.resolve("default")}/"
         |  }
         |  fleet {
         |    joinToken = "$JoinToken"
         |    heartbeatSec = 1
         |    heartbeatTimeoutSec = 10
         |    reassignAfterSec = 60
         |    startupTimeoutSec = 120
         |    stopTimeoutSec = 60
         |    ephemeral = "fleet"
         |    autoApprove = "127.0.0.1/32"
         |  }
         |  ${EngineTpchWorld.forced(3600)}
         |}
         |quack-flightsql {
         |  host = "127.0.0.1"
         |  port = $FlightPort
         |  tlsEnabled = false
         |}
         |quack-native { enabled = false, port = 29470 }
         |""".stripMargin
    )
    val source = overlay
      .withFallback(ConfigSource.defaultApplication)
      .withFallback(ConfigSource.defaultReference)
    val opa = OpaConfig
      .validate(source.at("quack-flightsql.opa").loadOrThrow[OpaConfig])
      .fold(err => throw new IllegalArgumentException(err), identity)
    manager = Main
      .bootManager(
        source.at("quack-on-demand").loadOrThrow[ManagerConfig],
        source.at("quack-flightsql").loadOrThrow[FlightConfig],
        source.at("quack-flightsql.auth").loadOrThrow[AuthenticationConfig],
        source.at("quack-on-demand.metrics").loadOrThrow[MetricsConfig],
        opa,
        demoControlPlane = false,
        quackCfg = Some(source.at("quack-native").loadOrThrow[QuackNativeConfig])
      )
      .attempt
      .flatTap(o => IO { bootOutcome = Some(o) })
      .start
      .unsafeRunSync()
    await("the manager's /health") {
      val r = http.send(
        HttpRequest
          .newBuilder(URI.create(s"http://127.0.0.1:$RestPort/health"))
          .timeout(Duration.ofSeconds(2))
          .build(),
        HttpResponse.BodyHandlers.ofString()
      )
      Option.when(r.statusCode() == 200)(())
    }
    session = login("admin", "admin", None)

  private def startJoin(name: String, port: Int): Unit =
    val state = Files.createDirectories(work.resolve(s"join-$name"))
    val cmd   = Seq(
      "uv",
      "run",
      "qod",
      "fleet",
      "join",
      "--manager",
      s"http://127.0.0.1:$RestPort",
      "--name",
      name,
      "--advertise-host",
      "127.0.0.1",
      "--node-port",
      port.toString,
      "--qod-node-bin",
      QodNodeTestBinary.path.get.toString,
      "--state-dir",
      state.toString,
      "--insecure"
    )
    val p = Process(cmd, cliDir, "VIRTUAL_ENV" -> "", "QOD_FLEET_JOIN_TOKEN" -> JoinToken)
      .run(ProcessLogger(l => println(s"[$name] $l"), l => println(s"[$name] $l")))
    joins += p -> state

  private def poolNodes(): Int =
    val (code, body) = request("GET", "/api/pool/list", None)
    if code != 200 then 0
    else
      parse(body).toOption
        .flatMap(
          _.hcursor
            .downField("pools")
            .values
            .flatMap(_.find(_.hcursor.get[String]("pool").contains(Pool)))
        )
        .flatMap(_.hcursor.downField("nodes").values.map(_.size))
        .getOrElse(0)

  // ---------- lifecycle ----------

  override def beforeAll(): Unit =
    if missing.isEmpty then
      TestPostgres.dropStrayTestDatabases(DbPrefix)
      work = Files.createTempDirectory("qod-bench-fleet").toRealPath()

  override def afterAll(): Unit =
    joins.foreach((p, _) => Try(p.destroy()))
    Try {
      val deadline = System.nanoTime() + 15.seconds.toNanos
      while joins.exists(_._1.isAlive()) && System.nanoTime() < deadline do Thread.sleep(200)
    }
    joins.foreach { (p, state) =>
      Try(Files.readString(state.resolve("node.pid")).trim.toLong).foreach { pid =>
        Try(Process(Seq("kill", "-KILL", s"-$pid")).!(ProcessLogger(_ => ())))
        Try(Process(Seq("kill", "-KILL", pid.toString)).!(ProcessLogger(_ => ())))
      }
      Try(p.destroy())
    }
    Try(Option(manager).foreach(_.cancel.timeout(60.seconds).unsafeRunSync()))
    if missing.isEmpty then
      List(controlPlane, source, database).foreach(db => Try(TestPostgres.dropDatabase(db)))
    weed.foreach { w =>
      Try(w.destroyForcibly())
      Try(w.waitFor(10, java.util.concurrent.TimeUnit.SECONDS))
    }
    Try(Option(work).foreach { d =>
      Files.walk(d).iterator().asScala.toList.reverse.foreach(p => Files.deleteIfExists(p))
    })

  // ---------- the run ----------

  "the benchmark's remote mode" should "distribute TPC-H on a fleet pool reading a restored catalog on S3, in both layouts" in {
    missing.foreach(m => cancel(s"the fleet benchmark needs $m"))
    startStore()
    catalog()
    bootManager()
    post(
      "/api/tenant/create",
      "id"          -> str(tenant),
      "displayName" -> str(tenant),
      "metastore"   -> Json.obj()
    )
    // A superuser registers the restored catalog: dataPath is its data_path, the keys the store's.
    val created = post(
      "/api/database/create",
      "tenant"        -> str(tenant),
      "name"          -> str("bench"),
      "kind"          -> str("ducklake"),
      "dataPath"      -> str(dataPath),
      "defaultSchema" -> str("by_key"),
      "objectStore"   -> Json.obj(
        "s3_access_key_id"     -> str(storeKey),
        "s3_secret_access_key" -> str(storeSecret),
        "s3_region"            -> str("us-east-1"),
        "s3_endpoint"          -> str(s"http://127.0.0.1:$s3Port"),
        "s3_url_style"         -> str("path")
      )
    )
    created.hcursor.get[String]("name") shouldBe Right(database)
    post(
      "/api/pool/create",
      "tenant"           -> str(tenant),
      "tenantDb"         -> str(database),
      "pool"             -> str(Pool),
      "size"             -> Json.fromInt(2),
      "roleDistribution" -> Json.obj(
        "writeonly" -> Json.fromInt(0),
        "readonly"  -> Json.fromInt(0),
        "dual"      -> Json.fromInt(2)
      ),
      "split" -> Json.True
    )
    post(
      "/api/user/create",
      "tenant"   -> str(tenant),
      "username" -> str(AdminUser),
      "password" -> str(AdminPw),
      "kind"     -> str("admin")
    )
    val superuser = session
    session = login(AdminUser, AdminPw, Some(tenant))
    token = post("/api/auth/pat/create", "name" -> str("bench")).hcursor
      .get[String]("token")
      .fold(e => fail(e.getMessage), identity)
    session = superuser
    Servers.foreach(startJoin)
    await("two fleet nodes serving the pool", 180.seconds)(Option.when(poolNodes() == 2)(()))

    val reports = TpchSf1000.Schemas.map { schema =>
      post(
        "/api/database/update",
        "tenant"        -> str(tenant),
        "name"          -> str(database),
        "defaultSchema" -> str(schema)
      )
      val settings = EngineBenchmark.Remote(
        url = s"http://127.0.0.1:$RestPort",
        flightHost = "127.0.0.1",
        flightPort = FlightPort,
        tls = false,
        verify = true,
        tenant = tenant,
        database = database,
        pool = Pool,
        schema = schema,
        expect = EngineBenchmark.Expect.Report,
        pass = "learn-off",
        scale = Sf.toString,
        runs = 1,
        warmups = 0,
        boundSec = 600,
        statements = Some(TpchLake.Queries),
        out = work.resolve("bench.csv")
      )
      val bench = new RemoteBenchmark(settings, token, l => println(s"[bench $schema] $l"))
      try
        // The first statement of a fresh pool waits for both nodes' first health probe.
        await(s"the pool answering as the token's owner on $schema", 60.seconds) {
          bench.query("SELECT 1", keep = false) match
            case bench.Outcome.Done(_) => Some(())
            case _                     => None
        }
        val report = bench.run()
        report.lines.foreach(l => info(s"$schema: $l"))
        schema -> report
      finally bench.close()
    }
    reports.foreach { (schema, report) =>
      withClue(s"$schema:" + report.failures.mkString("\n", "\n", "\n")) {
        report.failures shouldBe empty
      }
      report.files.getOrElse("lineitem", 0) should be > 2
      report.files.getOrElse("orders", 0) should be > 1
      report.verdicts.map(_._2).distinct shouldBe List(EngineBenchmark.Verdict.Pass)
      report.rows.map(_.statement).distinct shouldBe TpchLake.Queries
      withClue(s"$schema: ") {
        report.rows
          .filter(_.runMode != "engine")
          .map(r => r.statement -> r.reason.getOrElse(r.runMode))
          .toMap shouldBe OneNode(schema)
      }
      report.rows.foreach { r =>
        withClue(s"$schema ${r.statement}: ")(r.meters.decisions should be >= 1L)
      }
    }
    val csv = Files.readAllLines(work.resolve("bench.csv")).asScala.toList
    csv.head shouldBe EngineBenchmark.Header
    csv.size shouldBe 1 + 2 * TpchLake.Queries.size
  }
