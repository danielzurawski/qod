package ai.starlake.quack.split

import ai.starlake.quack.ondemand.catalog.DuckLakeCatalogReader
import ai.starlake.quack.ondemand.state.testkit.{PostgresFixture, TestPostgres}
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.io.{InputStream, OutputStream, PrintWriter}
import java.lang.reflect.{InvocationTargetException, Method, Proxy}
import java.net.{InetAddress, ServerSocket, Socket}
import java.sql.{Connection, DriverManager}
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.logging.Logger
import javax.sql.DataSource
import scala.concurrent.duration.DurationInt
import scala.concurrent.{Await, ExecutionContext, Future}
import scala.jdk.CollectionConverters.*
import scala.util.Try

/** The catalog reads on a real Postgres-backed DuckLake catalog (PostgresFixture seeds it with the
  * `duckdb` CLI on PATH; cancelled when Postgres is unreachable).
  */
class SplitCatalogSpec extends AnyFlatSpec with Matchers with PostgresFixture:

  // Three inserts of 200 rows write three data files with disjoint k and d; the one-row insert is
  // inlined in the catalog. `holes` is one file whose k holds 20 NULLs.
  private val Seed =
    """CREATE TABLE lake.tpch1.facts (k BIGINT, d DATE, r INTEGER, v DOUBLE);
      |INSERT INTO lake.tpch1.facts SELECT i, DATE '2020-01-01' + (i // 10)::INTEGER, (hash(i) % 1000)::INTEGER, i * 0.5 FROM range(0, 200) r(i);
      |INSERT INTO lake.tpch1.facts SELECT i, DATE '2020-01-01' + (i // 10)::INTEGER, (hash(i) % 1000)::INTEGER, i * 0.5 FROM range(200, 400) r(i);
      |INSERT INTO lake.tpch1.facts SELECT i, DATE '2020-01-01' + (i // 10)::INTEGER, (hash(i) % 1000)::INTEGER, i * 0.5 FROM range(400, 600) r(i);
      |INSERT INTO lake.tpch1.facts VALUES (NULL, NULL, NULL, NULL);
      |CREATE TABLE lake.tpch1.parts (region INTEGER, v INTEGER);
      |ALTER TABLE lake.tpch1.parts SET PARTITIONED BY (region);
      |INSERT INTO lake.tpch1.parts SELECT i % 4, i FROM range(400) r(i);
      |CREATE TABLE lake.tpch1.sorted (d DATE, v INTEGER);
      |ALTER TABLE lake.tpch1.sorted SET SORTED BY (d);
      |CREATE TABLE lake.tpch1.holes (k BIGINT);
      |INSERT INTO lake.tpch1.holes SELECT CASE WHEN i % 10 = 0 THEN NULL ELSE i END FROM range(0, 200) r(i);
      |""".stripMargin

  private val KBounds = List(
    (Some("0"), Some("199"), true),
    (Some("200"), Some("399"), true),
    (Some("400"), Some("599"), true)
  )

  private def kBounds(stats: List[FileStat]) =
    stats.map(s => (s.min, s.max, s.exact)).sortBy(_._1.map(_.toLong))

  /** One column's statistics of the files visible at the snapshot. */
  private def statsAt(catalog: SplitCatalog, table: Long, column: Long, snapshot: Long) =
    catalog.columnStats(table, List(column), catalog.files(table, snapshot))(column)

  "SplitCatalog" should "find a table and read its columns, files and statistics" in
    withCatalog("split", Seed) { (reader, _) =>
      val catalog  = new SplitCatalog(reader.dataSource, currentDbName.get)
      val snapshot = catalog.currentSnapshot().get
      val facts    = catalog.tableId("tpch1", "facts", snapshot).get
      catalog.tableId("tpch1", "nope", snapshot) shouldBe None
      catalog.columns(facts, snapshot).map(c => (c.name, c.ducklakeType)) shouldBe
        List(("k", "int64"), ("d", "date"), ("r", "int32"), ("v", "float64"))
      val files = catalog.files(facts, snapshot)
      files should have size 3
      files.map(_.recordCount).sum shouldBe 600L
      catalog.tableStats(facts).map(_.recordCount) shouldBe Some(601L)
      val k = catalog.columns(facts, snapshot).find(_.name == "k").get
      kBounds(statsAt(catalog, facts, k.id, snapshot)) shouldBe KBounds
    }

  it should "read each file's NULL count as DuckLake stores it" in
    withCatalog("split", Seed) { (reader, _) =>
      val catalog  = new SplitCatalog(reader.dataSource, currentDbName.get)
      val snapshot = catalog.currentSnapshot().get
      val facts    = catalog.tableId("tpch1", "facts", snapshot).get
      val k        = catalog.columns(facts, snapshot).find(_.name == "k").get
      // The seed's NULL row is inlined, so no file of `facts` holds one.
      statsAt(catalog, facts, k.id, snapshot).map(_.nullCount) shouldBe List.fill(3)(Some(0L))
      val holes = catalog.tableId("tpch1", "holes", snapshot).get
      val hk    = catalog.columns(holes, snapshot).find(_.name == "k").get
      statsAt(catalog, holes, hk.id, snapshot).map(_.nullCount) shouldBe List(Some(20L))
      val spans = FileSpan.of(
        catalog.files(holes, snapshot),
        statsAt(catalog, holes, hk.id, snapshot),
        SplitType.of("int64").get
      )
      spans.map(_.mayHoldNulls) shouldBe List(true)
    }

  it should "read a table's partition columns and sort keys" in
    withCatalog("split", Seed) { (reader, _) =>
      val catalog  = new SplitCatalog(reader.dataSource, currentDbName.get)
      val snapshot = catalog.currentSnapshot().get
      val parts    = catalog.tableId("tpch1", "parts", snapshot).get
      val region   = catalog.columns(parts, snapshot).find(_.name == "region").get
      catalog.partitionColumns(parts, snapshot) shouldBe List(region.id)
      val sorted = catalog.tableId("tpch1", "sorted", snapshot).get
      catalog.sortExpressions(sorted, snapshot) shouldBe List("d")
      catalog.partitionColumns(sorted, snapshot) shouldBe Nil
      catalog.sortExpressions(parts, snapshot) shouldBe Nil
    }

  it should "see a table as it was at an earlier snapshot" in
    withCatalog("split", Seed) { (reader, _) =>
      val catalog = new SplitCatalog(reader.dataSource, currentDbName.get)
      val before  = catalog.currentSnapshot().get
      val facts   = catalog.tableId("tpch1", "facts", before).get
      catalog.files(facts, before) should have size 3
      runSqlOnCatalog(
        "INSERT INTO lake.tpch1.facts SELECT i, DATE '2020-03-01', 0, 0 FROM range(600, 800) r(i);"
      )
      val after = catalog.currentSnapshot().get
      after should be > before
      catalog.files(facts, after) should have size 4
      catalog.files(facts, before) should have size 3
    }

  it should "read an earlier snapshot the same through a fresh instance after more writes" in
    withCatalog("split", Seed) { (reader, _) =>
      val before = new SplitCatalog(reader.dataSource, currentDbName.get).currentSnapshot().get
      runSqlOnCatalog(
        """INSERT INTO lake.tpch1.facts SELECT i, DATE '2020-03-01', 0, 0 FROM range(600, 800) r(i);
          |ALTER TABLE lake.tpch1.facts ADD COLUMN extra INTEGER;
          |CREATE TABLE lake.tpch1.later (k BIGINT);
          |""".stripMargin
      )
      val catalog = new SplitCatalog(reader.dataSource, currentDbName.get)
      val after   = catalog.currentSnapshot().get
      after should be > before
      val facts = catalog.tableId("tpch1", "facts", before).get
      val k     = catalog.columns(facts, before).find(_.name == "k").get
      catalog.columns(facts, before).map(_.name) shouldBe List("k", "d", "r", "v")
      catalog.columns(facts, after).map(_.name) shouldBe List("k", "d", "r", "v", "extra")
      catalog.files(facts, before).map(_.recordCount) shouldBe List(200L, 200L, 200L)
      kBounds(statsAt(catalog, facts, k.id, before)) shouldBe KBounds
      catalog.files(facts, after) should have size 4
      statsAt(catalog, facts, k.id, after) should have size 4
      catalog.tableId("tpch1", "later", before) shouldBe None
      catalog.tableId("tpch1", "later", after) shouldBe defined
    }

  it should "follow a compaction at a snapshot it already read" in
    withCatalog("split", Seed) { (reader, _) =>
      val catalog = new SplitCatalog(reader.dataSource, currentDbName.get)
      val s       = catalog.currentSnapshot().get
      val facts   = catalog.tableId("tpch1", "facts", s).get
      val k       = catalog.columns(facts, s).find(_.name == "k").get
      catalog.files(facts, s) should have size 3
      statsAt(catalog, facts, k.id, s) should have size 3
      // Merges the three files into one backdated to the first one's snapshot, hard-deleting their
      // rows (DuckLake 1.1's defaults merge files this small).
      runSqlOnCatalog("CALL ducklake_merge_adjacent_files('lake');")
      val files = catalog.files(facts, s)
      val stats = statsAt(catalog, facts, k.id, s)
      files.map(_.recordCount) shouldBe List(600L)
      stats.map(_.fileId) shouldBe files.map(_.id)
      kBounds(stats) shouldBe List((Some("0"), Some("599"), true))
    }

  it should "read every missing statistic of a table in one statement, and each only once" in
    withCatalog("split", Seed) { (reader, _) =>
      runSqlOnCatalog("ALTER TABLE lake.tpch1.facts ADD COLUMN e BIGINT;")
      val recording        = Recording(reader.dataSource)
      val catalog          = new SplitCatalog(recording, currentDbName.get)
      val s                = catalog.currentSnapshot().get
      val facts            = catalog.tableId("tpch1", "facts", s).get
      val columns          = catalog.columns(facts, s)
      def id(name: String) = columns.find(_.name == name).get.id
      val files            = catalog.files(facts, s)
      val start            = recording.statements
      val stats            = catalog.columnStats(facts, List(id("k"), id("d"), id("e")), files)
      recording.statements - start shouldBe 1
      kBounds(stats(id("k"))) shouldBe KBounds
      stats(id("d")).map(_.fileId) shouldBe files.map(_.id)
      // e was added after the files were written: none holds a statistics row for it.
      stats(id("e")) shouldBe Nil
      catalog.columnStats(facts, List(id("k"), id("d"), id("e")), files) shouldBe stats
      recording.statements - start shouldBe 1 // nothing read, e's absence included
      runSqlOnCatalog(
        "INSERT INTO lake.tpch1.facts SELECT i, DATE '2020-03-01', 0, 0, i FROM range(600, 800) r(i);"
      )
      val after = catalog.currentSnapshot().get
      val more  = catalog.files(facts, after)
      val mark  = recording.statements
      val now   = catalog.columnStats(facts, List(id("k"), id("e")), more)
      recording.statements - mark shouldBe 1 // the new file's statistics only
      now(id("k")) should have size 4
      now(id("e")) should have size 1
    }

  /** `facts` with two data files holding k from `from`: catalogs seeded with different `from`
    * allocate the same table, column and file ids to files of different statistics.
    */
  private def twoFiles(from: Int) =
    s"""CREATE TABLE lake.tpch1.facts (k BIGINT);
       |INSERT INTO lake.tpch1.facts SELECT i FROM range($from, ${from + 200}) r(i);
       |INSERT INTO lake.tpch1.facts SELECT i FROM range(${from + 200}, ${from + 400}) r(i);
       |""".stripMargin

  it should "read a recreated catalog's own statistics under the catalog key it shares" in
    withCatalog("split", twoFiles(0)) { (first, _) =>
      // The key of a catalog database recreated under the same name on the same server.
      val key                                 = currentDbName.get
      def read(reader: DuckLakeCatalogReader) =
        val catalog = new SplitCatalog(reader.dataSource, key)
        val s       = catalog.currentSnapshot().get
        val facts   = catalog.tableId("tpch1", "facts", s).get
        val k       = catalog.columns(facts, s).find(_.name == "k").get
        val files   = catalog.files(facts, s)
        (facts, k.id, files, kBounds(catalog.columnStats(facts, List(k.id), files)(k.id)))
      val (table, k, files, bounds) = read(first)
      bounds shouldBe List((Some("0"), Some("199"), true), (Some("200"), Some("399"), true))
      withCatalog("split", twoFiles(1000)) { (second, _) =>
        val (table2, k2, files2, bounds2) = read(second)
        (table2, k2, files2.map(_.id).sorted) shouldBe ((table, k, files.map(_.id).sorted))
        // Their paths tell them apart.
        files2.map(_.pathHash).toSet.intersect(files.map(_.pathHash).toSet) shouldBe empty
        bounds2 shouldBe
          List((Some("1000"), Some("1199"), true), (Some("1200"), Some("1399"), true))
        // The first catalog's listing read on the second, as when the catalog is recreated between
        // the two reads: none of its files is there, whatever their ids.
        new SplitCatalog(second.dataSource, s"$key/listed-before")
          .columnStats(table, List(k), files)(k) shouldBe Nil
      }
      read(first)._4 shouldBe bounds
    }

  it should "share a catalog's statistics across its instances, and only that catalog's" in
    withCatalog("split", Seed) { (reader, _) =>
      val recording = Recording(reader.dataSource)
      val key       = currentDbName.get
      val first     = new SplitCatalog(recording, key)
      val s         = first.currentSnapshot().get
      val facts     = first.tableId("tpch1", "facts", s).get
      val k         = first.columns(facts, s).find(_.name == "k").get
      val files     = first.files(facts, s)
      val start     = recording.statements
      first.columnStats(facts, List(k.id), files)(k.id) should have size 3
      recording.statements - start shouldBe 1
      // Another instance on the same catalog database reads nothing.
      new SplitCatalog(recording, key).columnStats(facts, List(k.id), files)(k.id) should
        have size 3
      recording.statements - start shouldBe 1
      // Another catalog database (a branch allocates its parent's next file ids) reads its own.
      new SplitCatalog(recording, s"$key-branch").columnStats(facts, List(k.id), files)(k.id) should
        have size 3
      recording.statements - start shouldBe 2
    }

  it should "bound every read as the catalog reader does" in
    withCatalog("split", Seed) { (reader, _) =>
      val recording = Recording(reader.dataSource)
      val catalog   = new SplitCatalog(recording, currentDbName.get)
      val s         = catalog.currentSnapshot().get
      val facts     = catalog.tableId("tpch1", "facts", s).get
      val parts     = catalog.tableId("tpch1", "parts", s).get
      val k         = catalog.columns(facts, s).find(_.name == "k").get
      catalog.tableStats(facts) shouldBe defined
      catalog.files(facts, s) should have size 3
      statsAt(catalog, facts, k.id, s) should have size 3
      catalog.partitionColumns(parts, s) should have size 1
      catalog.sortExpressions(parts, s) shouldBe Nil
      val logs = recording.connections
      logs.size shouldBe recording.statements
      val bound = s"network ${(SplitCatalog.QueryTimeoutSec + 2) * 1000}"
      all(logs) shouldBe List(bound, "prepare")
    }

  it should "give a read up when the catalog's Postgres stops answering" in
    withCatalog("split", Seed) { (_, _) =>
      val relay = SilentRelay(TestPostgres.pgHost, TestPostgres.pgPort)
      val conn  = DriverManager.getConnection(
        s"jdbc:postgresql://127.0.0.1:${relay.port}/${currentDbName.get}",
        TestPostgres.pgUser,
        TestPostgres.pgPass
      )
      try
        val catalog  = new SplitCatalog(OneConnection(conn), currentDbName.get)
        val snapshot = catalog.currentSnapshot().get
        relay.mute()
        val started = System.nanoTime()
        val read    =
          Future(Try(catalog.tableId("tpch1", "facts", snapshot)))(using ExecutionContext.global)
        val outcome = Await.result(read, 30.seconds)
        outcome.isFailure shouldBe true
        (System.nanoTime() - started) / 1000000L should be < 15000L
      finally
        relay.close()
        Try(conn.close())
    }

  it should "size a statement's tables in one statement, from the stats DuckLake keeps current" in
    withCatalog("split", Seed) { (reader, _) =>
      val recording = Recording(reader.dataSource)
      val catalog   = new SplitCatalog(recording, s"sizes-${java.util.UUID.randomUUID()}")
      val start     = recording.statements
      // Nothing cached yet: the cache alone answers nothing, and uses no connection.
      catalog.cachedSizes(Set(("tpch1", "facts"))) shouldBe None
      recording.statements - start shouldBe 0
      val sizes = catalog.currentSizes(
        Set(("tpch1", "facts"), ("tpch1", "parts"), ("tpch1", "sorted"), ("tpch1", "nope"))
      )
      recording.statements - start shouldBe 1
      sizes.keySet shouldBe Set(("tpch1", "facts"), ("tpch1", "parts"), ("tpch1", "sorted"))
      sizes(("tpch1", "facts")) should be > 0L
      sizes(("tpch1", "sorted")) shouldBe 0L
      // Within its 10 s a size is answered from the cache, an absence included, and a name folds
      // as DuckDB folds identifiers.
      catalog.currentSizes(Set(("tpch1", "facts"), ("tpch1", "nope"))) shouldBe
        Map(("tpch1", "facts") -> sizes(("tpch1", "facts")))
      catalog.currentSizes(Set(("TPCH1", "FACTS"))) shouldBe
        Map(("tpch1", "facts") -> sizes(("tpch1", "facts")))
      // The cache alone answers once every name is in it, and only then.
      catalog.cachedSizes(Set(("tpch1", "facts"), ("tpch1", "nope"))) shouldBe
        Some(Map(("tpch1", "facts") -> sizes(("tpch1", "facts"))))
      catalog.cachedSizes(Set(("tpch1", "facts"), ("tpch1", "other"))) shouldBe None
      recording.statements - start shouldBe 1
    }

  "SplitCatalog.entryBytes" should "weigh a cached statistic by its bounds' text, under 64 MiB for the whole manager" in {
    SplitCatalog.MaxCacheBytes shouldBe 64L * 1024 * 1024
    val none  = FileStat(1, None, None, exact = false, nullCount = None)
    val short = FileStat(1, Some("0"), Some("9"), exact = true, nullCount = Some(0))
    val long  =
      FileStat(
        1,
        Some("2020-01-01 00:00:00+00"),
        Some("2020-12-31 23:59:59+00"),
        exact = true,
        nullCount = Some(0)
      )
    SplitCatalog.entryBytes(none) shouldBe SplitCatalog.EntryBytes
    SplitCatalog.entryBytes(
      short
    ) shouldBe SplitCatalog.EntryBytes + 2 * (SplitCatalog.TextBytes + 2)
    SplitCatalog.entryBytes(long) - SplitCatalog.entryBytes(short) shouldBe 2 * 2 * 21
  }

  /** A data source over `underlying` whose connections log, per connection, the network timeouts
    * set and the statements prepared on them, and the text of every statement.
    */
  private final class Recording(underlying: DataSource) extends Forwarding:
    private val logs  = new ConcurrentLinkedQueue[ConcurrentLinkedQueue[String]]()
    private val texts = new ConcurrentLinkedQueue[String]()

    def connections: List[List[String]] = logs.asScala.toList.map(_.asScala.toList)

    def statements: Int = connections.map(_.count(_ == "prepare")).sum

    /** The statements that read file column statistics. */
    def statsReads: Int = texts.asScala.count(_.contains("ducklake_file_column_stats"))

    def getConnection(): Connection =
      val log = new ConcurrentLinkedQueue[String]()
      logs.add(log)
      proxied(underlying.getConnection()) { (m, args) =>
        m.getName match
          case "setNetworkTimeout" => log.add(s"network ${args(1)}")
          case "prepareStatement"  =>
            log.add("prepare")
            texts.add(String.valueOf(args(0)))
          case _ => ()
        true
      }

  /** A data source handing out one open connection, which the catalog's close leaves open. */
  private final class OneConnection(conn: Connection) extends Forwarding:
    def getConnection(): Connection = proxied(conn)((m, _) => m.getName != "close")

  /** `conn` behind a proxy: `before` sees each call and says whether it reaches `conn`. */
  private def proxied(conn: Connection)(before: (Method, Array[AnyRef]) => Boolean): Connection =
    Proxy
      .newProxyInstance(
        getClass.getClassLoader,
        Array(classOf[Connection]),
        (_: AnyRef, m: Method, args: Array[AnyRef]) =>
          val actual = if args == null then Array.empty[AnyRef] else args
          if before(m, actual) then
            try m.invoke(conn, actual*)
            catch case e: InvocationTargetException => throw e.getCause
          else null
      )
      .asInstanceOf[Connection]

  private abstract class Forwarding extends DataSource:
    def getConnection(user: String, password: String): Connection = getConnection()
    def getLogWriter: PrintWriter                                 = null
    def setLogWriter(out: PrintWriter): Unit                      = ()
    def setLoginTimeout(seconds: Int): Unit                       = ()
    def getLoginTimeout: Int                                      = 0
    def getParentLogger: Logger                                   = Logger.getGlobal
    def unwrap[T](iface: Class[T]): T          = throw new java.sql.SQLException("no")
    def isWrapperFor(iface: Class[?]): Boolean = false

  /** A TCP relay to Postgres that can go silent: once muted it reads and drops every byte both
    * ways, as a server that stopped answering.
    */
  private final class SilentRelay(host: String, targetPort: Int) extends AutoCloseable:
    private val server          = new ServerSocket(0, 50, InetAddress.getLoopbackAddress)
    private val sockets         = new ConcurrentLinkedQueue[Socket]()
    @volatile private var mute_ = false
    val port: Int               = server.getLocalPort

    daemon { () =>
      Try {
        while true do
          val client = server.accept()
          val target = new Socket(host, targetPort)
          sockets.add(client)
          sockets.add(target)
          daemon(() => pump(client.getInputStream, target.getOutputStream))
          daemon(() => pump(target.getInputStream, client.getOutputStream))
      }
      ()
    }

    def mute(): Unit = mute_ = true

    def close(): Unit =
      Try(server.close())
      sockets.forEach(s => Try(s.close()))

    private def pump(in: InputStream, out: OutputStream): Unit =
      Try {
        val buf = new Array[Byte](8192)
        var n   = in.read(buf)
        while n >= 0 do
          if !mute_ then
            out.write(buf, 0, n)
            out.flush()
          n = in.read(buf)
      }
      ()

    private def daemon(body: () => Unit): Thread =
      val t = new Thread(() => body())
      t.setDaemon(true)
      t.start()
      t
