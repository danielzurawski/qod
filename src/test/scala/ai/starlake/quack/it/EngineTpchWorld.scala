package ai.starlake.quack.it

import ai.starlake.quack.edge.adapter.{NodeLoadTracker, QuackHttpAdapter, QuackHttpClient}
import ai.starlake.quack.edge.authz.{NodeKeys, PolicyVersions, ReadOnlyCatalogs}
import ai.starlake.quack.it.authz.AuthzStack
import ai.starlake.quack.model.{PoolKey, Role, RunningNode}
import ai.starlake.quack.ondemand.runtime.{QodNodeBinary, QodNodeTestBinary}
import ai.starlake.quack.ondemand.state.testkit.TestPostgres
import ai.starlake.quack.split.engine.TpchLake
import cats.effect.unsafe.implicits.global
import io.circe.Json
import org.apache.arrow.flight.sql.FlightSqlClient
import org.apache.arrow.flight.{
  CallHeaders,
  CallInfo,
  CallStatus,
  FlightCallHeaders,
  FlightClient,
  FlightClientMiddleware,
  HeaderCallOption,
  Location
}
import org.apache.arrow.memory.RootAllocator
import org.apache.arrow.vector.FieldVector

import java.net.URLEncoder
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path}
import java.sql.{Connection, DriverManager}
import java.time.Instant
import java.util.Base64
import java.util.concurrent.ConcurrentHashMap
import scala.concurrent.duration.*
import scala.jdk.CollectionConverters.*
import scala.util.{Try, Using}

/** A manager booted in-process ([[AuthzStack]]) over one DuckLake database of TPC-H in
  * [[TpchLake]]'s layout, for the distributed engine's end to end and its benchmark: a pool `split`
  * of `splitNodes` dual qod-node processes that serve the exchange with `split` on, a pool `one` of
  * one node with it off, and [[EngineTpchWorld.Reader]], who reads every table. Every node starts
  * through [[ExchangeRelays.wrapper]], so a relay sits in front of each node's exchange
  * ([[relays]]): it forwards, and the specs make it cut or delay streams.
  */
final class EngineTpchWorld(
    name: String,
    prefix: String,
    ports: EngineTpchWorld.Ports,
    managerHocon: String,
    splitNodes: Int = 4
):
  import EngineTpchWorld.*

  private val run = java.lang.Long.toHexString(System.nanoTime() & 0xffffffL)

  /** The tenant, scoped to the run (tenant ids are letters and digits only). */
  val tenant: String = s"$prefix$run"

  /** The real path: the node resolves symlinks before judging (macOS /var is /private/var). */
  val work: Path = Files.createTempDirectory("qod-engine-tpch").toRealPath()

  private val relayDir = Files.createDirectories(work.resolve("relay"))
  private val moved    = relayDir.resolve("relays.txt")

  /** The relays in front of every node's exchange. */
  val relays = new ExchangeRelays(moved)

  val stack = new AuthzStack(
    name,
    restPort = ports.rest,
    flightPort = ports.flight,
    quackPort = ports.quack,
    relayPort = ports.relay,
    minNodePort = ports.minNode,
    maxNodePort = ports.maxNode,
    filesRoot = work,
    relayed = false,
    stackPrefixes = List(prefix),
    extraManagerConfig = managerHocon,
    spawnScript = Some(ExchangeRelays.wrapper(relayDir, moved))
  )

  /** The DuckLake tenant-db, also its catalog. */
  var lake: String = ""

  private lazy val allocator = new RootAllocator()

  // ---------- setup ----------

  private def obj(fields: (String, Json)*): String = Json.obj(fields*).noSpaces
  private def s(v: String): Json                   = Json.fromString(v)
  private def idOf(j: Json): String = j.hcursor.get[String]("id").fold(e => throw e, identity)

  /** The manager, the tenant, the database, the two pools and the reader. */
  def boot(): Unit =
    stack.boot()
    stack.post(
      "/api/tenant/create",
      obj("id" -> s(tenant), "displayName" -> s(tenant), "metastore" -> Json.obj())
    )
    lake = stack
      .post(
        "/api/database/create",
        obj(
          "tenant"   -> s(tenant),
          "name"     -> s("lake"),
          "kind"     -> s("ducklake"),
          "dataPath" -> s(s"${work.resolve("lake")}/")
        )
      )
      .hcursor
      .get[String]("name")
      .fold(e => throw e, identity)
    stack.catalogDatabases += lake
    createPool("split", splitNodes, split = true)
    createPool("one", 1, split = false)
    role("tpch_reader")
    user(Reader, ReaderPw, "tpch_reader")

  private def createPool(pool: String, nodes: Int, split: Boolean): Unit =
    stack.post(
      "/api/pool/create",
      s"""{"tenant":"$tenant","tenantDb":"$lake","pool":"$pool","size":$nodes,
         |"roleDistribution":{"writeonly":0,"readonly":0,"dual":$nodes},
         |"split":$split}""".stripMargin
    )

  /** A role of `roleName` reading every TPC-H table: its id. Users name it by `roleName`. */
  def role(roleName: String): String =
    val id = idOf(stack.post("/api/role/create", obj("tenant" -> s(tenant), "name" -> s(roleName))))
    TpchLake.Tables.foreach { t =>
      stack.post(
        "/api/role/permission/grant",
        obj(
          "roleId"  -> s(id),
          "catalog" -> s(lake),
          "schema"  -> s("main"),
          "table"   -> s(t.table),
          "verb"    -> s("RO")
        )
      )
    }
    id

  /** A user of the tenant holding the role named `roleName` (made by [[role]]), on every pool. */
  def user(userName: String, password: String, roleName: String): Unit =
    stack.post(
      "/api/user/create",
      obj(
        "tenant"   -> s(tenant),
        "username" -> s(userName),
        "password" -> s(password),
        "roles"    -> Json.arr(s(roleName)),
        "groups"   -> Json.arr(s("qod_all_pools"))
      )
    )

  /** TPC-H at `sf` into the database's catalog, from this process, once both pools serve. */
  def load(sf: Double): Unit =
    List("split", "one").foreach(awaitPool)
    TpchLake.load(lake, work.resolve("lake").toString, sf)

  /** Until the pool's nodes serve (they are still starting right after the create). */
  private def awaitPool(pool: String): Unit =
    stack.await(s"pool $pool serving", 120.seconds) {
      stack.flight("SELECT 1", "admin", "admin", tenant, pool, superuser = true).toOption
    }

  def stop(): Unit =
    try
      sessions.values.forEach(s => Try(s.client.close()))
      stack.stop()
    finally
      relays.stop()
      allocator.close()
      Try {
        val tree = Files.walk(work)
        try tree.sorted(java.util.Comparator.reverseOrder()).forEach(p => Files.deleteIfExists(p))
        finally tree.close()
      }

  // ---------- statements ----------

  /** `sql` on `pool` as `user`: its rows, each its cells joined by commas, or the error. */
  def as(user: String, password: String)(pool: String, sql: String): Either[String, List[String]] =
    stack.flight(sql, user, password, tenant, pool)

  /** A Flight SQL client's session, as a driver keeps one: one connection, the Basic credentials on
    * its first call and the session bearer the edge answered with on every later one.
    */
  private final class Session(user: String, password: String, pool: String):
    @volatile private var bearer: Option[String] = None
    private val capture                          = new FlightClientMiddleware.Factory:
      def onCallStarted(info: CallInfo): FlightClientMiddleware = new FlightClientMiddleware:
        def onBeforeSendingHeaders(outgoing: CallHeaders): Unit = ()
        def onHeadersReceived(incoming: CallHeaders): Unit      =
          Option(incoming.get("authorization")).filter(_.startsWith("Bearer ")).foreach { b =>
            bearer = Some(b)
          }
        def onCallCompleted(status: CallStatus): Unit = ()
    val client: FlightClient = FlightClient
      .builder(allocator, Location.forGrpcInsecure("127.0.0.1", ports.flight))
      .intercept(capture)
      .build()
    val sql                      = new FlightSqlClient(client)
    def option: HeaderCallOption =
      val hdrs = new FlightCallHeaders()
      hdrs.insert("tenant", tenant)
      hdrs.insert("pool", pool)
      hdrs.insert(
        "authorization",
        bearer.getOrElse(
          "Basic " + Base64.getEncoder.encodeToString(s"$user:$password".getBytes("UTF-8"))
        )
      )
      new HeaderCallOption(hdrs)

  private val sessions = new ConcurrentHashMap[(String, String), Session]()

  /** `sql` on `pool` as `user` over Flight SQL, in the session that user keeps on that pool, its
    * stream read to the end: the time from the call to the last batch, the rows, and the rows
    * themselves when `keep` (as [[as]] gives them), or the error. Nothing but `keep`'s rows is
    * held, so an answer of millions of rows costs no heap.
    */
  def timed(user: String, password: String)(
      pool: String,
      sql: String,
      keep: Boolean
  ): Either[String, Timed] =
    val session = sessions.computeIfAbsent((user, pool), _ => new Session(user, password, pool))
    val opt     = session.option
    val start   = System.nanoTime()
    Try {
      val info   = session.sql.execute(sql, opt)
      val stream = session.sql.getStream(info.getEndpoints.get(0).getTicket, opt)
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
        Timed((System.nanoTime() - start) / 1000000L, rows, Option.when(keep)(kept.result()))
      finally stream.close()
    }.toEither.left.map(_.getMessage)

  // ---------- history ----------

  /** The pool's statement history rows of `sql`, newest first, found by the comment that opens it
    * ([[EngineTpchWorld.marked]]): a statement's text is searched as a substring, then its first
    * line compared.
    */
  def history(pool: String, sql: String): List[Json] =
    val mark = sql.linesIterator.next()
    val q    = URLEncoder.encode(mark, StandardCharsets.UTF_8)
    stack
      .get(s"/api/history/statements?tenant=$tenant&pool=$pool&q=$q&limit=500")
      .hcursor
      .downField("statements")
      .as[List[Json]]
      .getOrElse(Nil)
      .filter(_.hcursor.get[String]("sql").exists(_.linesIterator.nextOption().contains(mark)))

  /** The row `sql` added on `pool` past the `before` rows it had: history is written after the
    * answer, and the journal flushes every 500 ms.
    */
  def awaitNewRow(pool: String, sql: String, before: Int): Json =
    stack.await(s"the history row of $sql on $pool", 30.seconds) {
      val rows = history(pool, sql)
      Option.when(rows.size > before)(rows.head)
    }

  /** `act`, and the history row it added for `sql` on `pool`. */
  def recorded[A](pool: String, sql: String)(act: => A): (A, Json) =
    val before = history(pool, sql).size
    val out    = act
    (out, awaitNewRow(pool, sql, before))

  // ---------- nodes ----------

  private def controlPlane[A](f: Connection => A): A =
    Using.resource(
      DriverManager.getConnection(
        TestPostgres.dbUrl(stack.dbName),
        TestPostgres.pgUser,
        TestPostgres.pgPass
      )
    )(f)

  /** The nodes of `pool` the control plane lists. */
  def nodesOf(pool: String): List[RunningNode] =
    controlPlane { c =>
      val st = c.prepareStatement(
        "SELECT n.node_id, n.host, n.port, n.token FROM qodstate_node n " +
          "JOIN qodstate_pool p ON p.id = n.pool_id WHERE p.name = ?"
      )
      st.setString(1, pool)
      val rs  = st.executeQuery()
      val out = List.newBuilder[RunningNode]
      while rs.next() do
        out += RunningNode(
          rs.getString(1),
          PoolKey(tenant, lake, pool),
          Role.Dual,
          rs.getString(2),
          rs.getInt(3),
          rs.getString(4),
          None,
          None,
          Instant.now()
        )
      out.result()
    }

  /** A node client of the test's own, signing as the system principal with the manager's key. */
  private lazy val adapter: QuackHttpAdapter =
    val secret = controlPlane { c =>
      val rs = c.createStatement().executeQuery("SELECT key_secret FROM qodstate_node_authz")
      if !rs.next() then throw new IllegalStateException("no node key in the control plane")
      rs.getString(1)
    }
    new QuackHttpAdapter(
      new QuackHttpClient(allocator),
      new NodeLoadTracker,
      new NodeKeys(
        secret,
        "http://127.0.0.1:1",
        versions = PolicyVersions.zero,
        readOnlyCatalogs = ReadOnlyCatalogs.none
      )
    )

  /** What each node of `split` holds of the exchange, (runs, partitions), as `qod_authz_stats()`
    * counts them; None for a node that did not answer.
    */
  def held(): Map[String, Option[(Long, Long)]] =
    nodesOf("split").map { n =>
      n.nodeId -> Try(adapter.authzStats(n).unsafeRunSync()).toOption.flatten
        .map(s => (s.exchangeRuns, s.exchangePartitions))
    }.toMap

  /** Until every node of `split` answers, holding nothing of any run (each run was closed, or
    * dropped by its node once its directive expired), within `within`.
    */
  def nothingHeld(within: FiniteDuration): Unit =
    var last = Map.empty[String, Option[(Long, Long)]]
    Try(stack.await("nothing held on the nodes of split", within) {
      last = held()
      Option.when(last.size == splitNodes && last.values.forall(_.contains((0L, 0L))))(())
    }).fold(
      e => throw new IllegalStateException(s"$e; held (runs, partitions) per node: $last"),
      identity
    )

object EngineTpchWorld:

  /** The manager's listeners and its node port range: each node takes a port and the one above it,
    * and its exchange moves [[ExchangeRelays.Shift]] ports up behind its relay.
    */
  final case class Ports(
      rest: Int,
      flight: Int,
      quack: Int,
      relay: Int,
      minNode: Int,
      maxNode: Int
  )

  /** A statement's time, its rows and, when kept, the rows themselves. */
  final case class Timed(ms: Long, rows: Long, answer: Option[List[String]])

  /** The user who reads every table, and the password. */
  val Reader   = "alice"
  val ReaderPw = "alice-tpch-e2e-pw-1"

  /** What a world needs, or None: Unix (the bash spawn script, kill), the test Postgres, a qod-node
    * build that serves the exchange (`QOD_NODE_BIN`) and DuckDB's `tpch`, `ducklake` and `postgres`
    * extensions.
    */
  def missing: Option[String] =
    if scala.util.Properties.isWin then Some("the bash spawn script and kill")
    else if !TestPostgres.reachable then
      Some(s"test Postgres not reachable at ${TestPostgres.pgHost}:${TestPostgres.pgPort}")
    else
      QodNodeTestBinary.path match
        case None => Some("no qod-node build (QOD_NODE_BIN)")
        case Some(bin) if !QodNodeBinary.servesExchange(bin) =>
          Some("a qod-node build that serves the exchange (QOD_NODE_BIN, exchange=true)")
        case Some(_) if !TpchLake.extensionsLoad =>
          Some("DuckDB's tpch, ducklake and postgres extensions")
        case Some(_) => None

  /** `quack-on-demand` keys forcing the split: no size or time threshold; a default rate of a
    * million seconds per GiB, so every distributed plan wins whatever its stage overhead, and
    * nothing learned (`learn = false`), so no run's measured rate replaces it; a gain of 1; no
    * cool-down; the health probe every 30 s, so a frozen node stays routable. `planTimeoutMs` and
    * `gateTimeoutMs` are 60 s (their maximum), which machine load does not reach; the first also
    * bounds the writer, the opens and the closes. A run may take `runTimeoutSec`, past which it
    * reruns on one node (`run_timeout`). The lease on each node connection is 120 s, longer than a
    * frozen worker is held, so the run's time is what ends a frozen run. With `small` (the end to
    * end's data), tables under 4 KiB are small and nothing past 4 KiB is broadcast, so joins
    * exchange both sides by key, into 64 KiB hash partitions; without it the engine's own sizes
    * stay, `targetPartitionBytes` apart when given.
    */
  def forced(
      runTimeoutSec: Int,
      small: Boolean = true,
      targetPartitionBytes: Option[Long] = None
  ): String =
    val sizes =
      if small then s"""  broadcastMaxBytes = 4096
           |  targetPartitionBytes = ${targetPartitionBytes.getOrElse(65536L)}
           |""".stripMargin
      else targetPartitionBytes.fold("")(t => s"  targetPartitionBytes = $t\n")
    s"""split {
       |  minBytes = 0
       |  minSeconds = 0
       |  defaultSecPerGib = 1000000
       |  minGain = 1
       |  cooldownMin = 0
       |  learn = false
       |  planTimeoutMs = 60000
       |  gateTimeoutMs = 60000
       |  ${if small then "smallTableBytes = 4096" else ""}
       |}
       |engine {
       |$sizes  runTimeoutSec = $runTimeoutSec
       |}
       |nodeLeaseSec = 120
       |healthCheckIntervalSec = 30""".stripMargin

  /** TPC-H query `name` opened by a comment naming it (and `tag`), which finds it in the statement
    * history.
    */
  def marked(name: String, tag: String = ""): String =
    s"-- tpch $name${if tag.isEmpty then "" else s" $tag"}\n" + TpchLake.query(name)

  /** A statement opened by a comment naming it, as [[marked]] opens a TPC-H query. */
  def markedAs(name: String, sql: String): String = s"-- shape $name\n$sql"

  def runMode(row: Json): String        = row.hcursor.get[String]("runMode").getOrElse("")
  def reason(row: Json): Option[String] =
    row.hcursor.get[Option[String]]("splitReason").toOption.flatten

  /** A run's stage count: history keeps it under `fragments`. */
  def stages(row: Json): Option[Int] = row.hcursor.get[Option[Int]]("fragments").toOption.flatten

  /** The bytes the statement read from files, as history records them. */
  def bytesRead(row: Json): Option[Long] =
    row.hcursor.get[Option[Long]]("bytesRead").toOption.flatten

  /** The run's tasks as history records them: (node, mode). */
  def tasks(row: Json): List[(String, String)] =
    row.hcursor
      .downField("tasks")
      .as[List[Json]]
      .getOrElse(Nil)
      .flatMap(t =>
        t.hcursor.get[String]("node").toOption.zip(t.hcursor.get[String]("mode").toOption)
      )

  /** The nodes the run's producer tasks ran on. */
  def stageNodes(row: Json): List[String] = tasks(row).collect { case (node, "stage") => node }

  def coordinatorOf(row: Json): String = row.hcursor.get[String]("nodeId").getOrElse("")

  /** The scale of every DECIMAL a TPC-H answer holds: a cell with more fractional digits is a
    * DOUBLE's.
    */
  val DecimalScale = 6

  /** Whether `cell` reads as only a DOUBLE does: an exponent, or more fractional digits than
    * [[DecimalScale]].
    */
  def onlyDouble(cell: String): Boolean =
    val point = cell.indexOf('.')
    cell.toDoubleOption.isDefined &&
    (cell.exists(c => c == 'E' || c == 'e') || point >= 0 && cell.length - point - 1 > DecimalScale)

  /** Where two answers differ, or None: row by row in order (every TPC-H query orders its rows;
    * ties under its sort keys are compared positionally, as qod-node's composition test does), a
    * cell pair that only a DOUBLE reads ([[onlyDouble]]) within a relative 1e-9, every other one
    * exactly.
    */
  def difference(split: List[String], one: List[String]): Option[String] =
    if split.size != one.size then Some(s"${split.size} rows against ${one.size}")
    else
      split
        .zip(one)
        .iterator
        .flatMap { (x, y) =>
          val xs = x.split(",", -1)
          val ys = y.split(",", -1)
          if xs.length != ys.length then Some(s"$x vs $y")
          else
            xs.zip(ys)
              .find { (p, q) =>
                p != q && ((p.toDoubleOption, q.toDoubleOption) match
                  case (Some(u), Some(w)) if onlyDouble(p) || onlyDouble(q) =>
                    math.abs(u - w) > 1e-9 * math.max(1.0, math.max(math.abs(u), math.abs(w)))
                  case _ => true)
              }
              .map(_ => s"$x vs $y")
        }
        .nextOption()
