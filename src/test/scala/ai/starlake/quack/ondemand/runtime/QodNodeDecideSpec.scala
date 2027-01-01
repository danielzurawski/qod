package ai.starlake.quack.ondemand.runtime

import ai.starlake.quack.edge.adapter.*
import ai.starlake.quack.edge.authz.{
  AccessLog,
  AuthzDecider,
  DecidePurpose,
  DecideRoute,
  DryRunResults,
  MintedHandles,
  NodeKeys,
  NodePrincipal,
  PolicyRoute,
  ReadOnlyCatalogs,
  TenantPolicies
}
import ai.starlake.quack.edge.authz.location.{LocationRules, LocationRulesSource}
import ai.starlake.quack.edge.config.OpaConfig
import ai.starlake.quack.edge.opa.{OpaAuthorizer, OpaClient, OpaDecisionCache}
import ai.starlake.quack.edge.FlightSqlRouter
import ai.starlake.quack.edge.SessionRegistry
import ai.starlake.quack.model.{PoolKey, RoleDistribution, Tenant, TenantDbKind}
import ai.starlake.quack.ondemand.PoolState
import ai.starlake.quack.observability.metrics.{AuthzInstruments, MetricsBindings, OpaInstruments}
import ai.starlake.quack.ondemand.rbac.EffectiveSet
import ai.starlake.quack.ondemand.state.{
  RbacRole,
  RbacUser,
  RoleColumnPolicy,
  RolePermission,
  RoleRowPolicy
}
import cats.effect.IO
import cats.syntax.all.*
import cats.effect.unsafe.implicits.global
import com.sun.net.httpserver.HttpServer
import io.micrometer.core.instrument.simple.SimpleMeterRegistry
import org.apache.arrow.memory.RootAllocator
import org.http4s.{Header, Headers, Method, Request, Uri}
import org.scalatest.BeforeAndAfterAll
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import org.typelevel.ci.CIString

import java.net.InetSocketAddress
import java.nio.file.{Files, Path}
import scala.jdk.CollectionConverters.*

/** A real qod-node decided by the manager's own decision route and pipeline ([[DecideRoute]] over
  * an [[AuthzDecider]] wired like BootFactories.authzDecider: the pool's attached catalog from
  * [[AuthzDecider.attachedCatalog]]). Tenant users holding the built-in `qod_all_tables` (`*.*.*
  * ALL`) read a table of a kind=memory database (catalog `memory`) and of a duckdb-file database
  * attached under a custom catalogAlias, each on its own pool (the Task 6 review's I1). Cancelled
  * without a qod-node build. It also pins the node's authorization counters as the health probe
  * reads and exports them (decision 26).
  */
class QodNodeDecideSpec extends AnyFlatSpec with Matchers with BeforeAndAfterAll:

  private val allocator          = new RootAllocator()
  private val client             = new QuackHttpClient(allocator)
  private var dir: Path          = null
  private var live: LiveQodNode  = null
  private var server: HttpServer = null

  private val MemoryPool = PoolKey("acme", "acme_mem", "bi")
  private val FilePool   = PoolKey("acme", "acme_file", "bi")
  private val Alias      = "custom_alias"

  /** Each pool as the supervisor holds it: its kind and effective metastore. A kind=memory database
    * has an empty metastore, which the supervisor's effective metastore names `memory`
    * (PoolSupervisor.effectiveMetastoreFor); the duckdb-file one is attached under a custom alias.
    */
  private val pools = Map(
    MemoryPool -> PoolState(
      MemoryPool,
      Nil,
      RoleDistribution(0, 0, 1),
      Map("dbName" -> "memory"),
      Map.empty,
      kindWire = TenantDbKind.InMemory.wireValue
    ),
    FilePool -> PoolState(
      FilePool,
      Nil,
      RoleDistribution(0, 0, 1),
      Map("dbName" -> "acme_file", "schemaName" -> "main", "catalogAlias" -> Alias),
      Map.empty,
      kindWire = TenantDbKind.DuckDbFile.wireValue
    )
  )

  /** The router's USE prelude for `pool` (FlightSqlRouter.wrapWithDefaultSchema), then `sql`. */
  private def routed(pool: PoolKey, sql: String): String =
    FlightSqlRouter.usePath(pools(pool)).fold(sql)(path => s"USE $path; $sql")

  private val secret         = NodeKeys.randomSecret()
  private val minted         = new MintedHandles(maxEntries = 200_000L)
  private var keys: NodeKeys = null

  private val decider = new AuthzDecider(
    tenantOf = t => Option.when(t == "acme")(Tenant("acme")),
    tenantCatalogs = t => if t == "acme" then Set("acme_mem", "acme_file") else Set.empty,
    poolCatalog = key =>
      pools.get(key).flatMap(st => AuthzDecider.attachedCatalog(st.kindWire, st.metastore)),
    parentPoolsOf = _ => Nil,
    tenantPolicies = _ => TenantPolicies(Nil, Nil),
    locations = new LocationRulesSource {
      def rulesFor(tenantId: String, userId: String): Either[String, LocationRules] =
        Right(LocationRules.Empty)
    },
    opa = new OpaAuthorizer(
      OpaConfig.default,
      new OpaClient(500, (_, _, _) => Left("no OPA in this spec")),
      new OpaDecisionCache(0),
      OpaInstruments.noop
    ),
    opaCfg = OpaConfig.default
  )

  /** A tenant user of acme holding `role`'s one permission. */
  private def user(id: String, role: String, permission: RolePermission): EffectiveSet =
    EffectiveSet(
      RbacUser(id, Some("acme"), id, "user"),
      List(RbacRole(permission.roleId, "acme", role)),
      Nil,
      List(permission),
      Nil
    )

  private val AllTables =
    user("u-mia", "qod_all_tables", RolePermission("p-all", "r-all", "*", "*", "*", "ALL"))
  private val Superuser =
    EffectiveSet(RbacUser("u-root", None, "root", "admin"), Nil, Nil, Nil, Nil)
  private val OtherDb =
    user("u-ned", "elsewhere", RolePermission("p-else", "r-else", "acme_other", "*", "*", "ALL"))

  override def beforeAll(): Unit =
    if QodNodeTestBinary.path.nonEmpty then
      server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0)
      keys = new NodeKeys(
        secret,
        s"http://127.0.0.1:${server.getAddress.getPort}",
        minted = Some(minted),
        paths = key => pools.get(key).flatMap(FlightSqlRouter.usePath).getOrElse(""),
        readOnlyCatalogs = ReadOnlyCatalogs.none,
        versions = ai.starlake.quack.edge.authz.PolicyVersions.zero,
        rowPoliciesEnabled = true,
        columnPoliciesEnabled = true
      )
      val decideRoute = new DecideRoute(
        keys,
        minted,
        decider,
        new DryRunResults(),
        key => pools.get(key).flatMap(FlightSqlRouter.usePath).getOrElse(""),
        AuthzInstruments.noop
      )
      val app = (decideRoute.routes <+> new PolicyRoute(keys).routes).orNotFound
      server.createContext(
        "/",
        exchange =>
          try
            val headers = exchange.getRequestHeaders.asScala.toList.flatMap((name, values) =>
              values.asScala.map(v => Header.Raw(CIString(name), v))
            )
            val request = Request[IO](
              Method.fromString(exchange.getRequestMethod).toOption.get,
              Uri.unsafeFromString(exchange.getRequestURI.toString),
              headers = Headers(headers)
            ).withBodyStream(fs2.Stream.emits(exchange.getRequestBody.readAllBytes().toSeq))
            val response = app.run(request).unsafeRunSync()
            val bytes    = response.body.compile.to(Array).unsafeRunSync()
            exchange.getResponseHeaders.set("Content-Type", "text/plain; charset=UTF-8")
            exchange.sendResponseHeaders(response.status.code, bytes.length.toLong)
            exchange.getResponseBody.write(bytes)
          finally exchange.close()
      )
      server.start()
      dir = Files.createTempDirectory("qod-node-decide")
      val file = dir.toRealPath().resolve("acme_file.duckdb").toString
      live = LiveQodNode.start(
        dir,
        s"""CREATE TABLE memory.main.docs(id INTEGER, owner VARCHAR);
           |INSERT INTO memory.main.docs VALUES (1,'alice'),(2,'bob');
           |INSTALL ducklake; LOAD ducklake;
           |ATTACH 'ducklake:${dir.toRealPath()}/history.duckdb' AS lake (DATA_PATH '${dir
            .toRealPath()}/data/');
           |CREATE TABLE lake.main.docs AS SELECT * FROM memory.main.docs;
           |ALTER TABLE lake.main.docs RENAME TO renamed_docs;
           |CREATE TABLE lake.main.filed AS SELECT * FROM memory.main.docs;
           |CALL ducklake_flush_inlined_data('lake', table_name => 'filed');
           |CREATE TABLE memory.main.t AS SELECT 1 AS v;
           |CREATE TABLE memory.main.loaded(v INTEGER);
           |ATTACH '$file' AS $Alias;
           |CREATE TABLE $Alias.main.t AS SELECT 2 AS v;
           |""".stripMargin,
        keys = keys
      )

  override def afterAll(): Unit =
    try
      if live != null then live.stop()
      if server != null then server.stop(0)
      allocator.close()
    finally
      if dir != null then
        val tree = Files.walk(dir)
        try tree.sorted(java.util.Comparator.reverseOrder()).forEach(p => Files.delete(p))
        catch
          case e: Exception =>
            System.err.println(s"[QodNodeDecideSpec] afterAll: could not fully delete $dir: $e")
        finally tree.close()

  private def node: LiveQodNode =
    assume(live != null, "no qod-node binary (QOD_NODE_BIN or a local build)")
    live

  /** `sql` as `who` on `pool`'s node (this one node serves both pools' handles), as the router
    * sends it: its USE prelude, then the statement.
    */
  private def as(who: EffectiveSet, pool: PoolKey, sql: String): Either[String, List[String]] =
    val principal = NodePrincipal.of(Some(who), pool, DecidePurpose.Live)
    val onPool    = node.node.copy(poolKey = pool)
    LiveQodNode.lines(
      client
        .query(
          node.endpoint,
          node.token,
          routed(pool, sql),
          None,
          () => keys.prelude(onPool, principal)
        )
        .unsafeRunSync()
    )

  "the router" should "send the USE prelude a real pool of each kind gets" in {
    routed(MemoryPool, "SELECT 1") shouldBe "USE memory.main; SELECT 1"
    routed(FilePool, "SELECT 1") shouldBe s"USE $Alias.main; SELECT 1"
  }

  "a tenant user with qod_all_tables" should "read a table of a kind=memory database" in {
    as(AllTables, MemoryPool, "SELECT v FROM t") shouldBe Right(List("1"))
  }

  it should "read a table of a duckdb-file database attached under a custom catalogAlias" in {
    as(AllTables, FilePool, "SELECT v FROM t") shouldBe Right(List("2"))
  }

  it should "not read another pool's catalog: a wildcard catalog grant covers its own pool's" in {
    as(AllTables, MemoryPool, s"SELECT v FROM $Alias.main.t") shouldBe
      Left(s"Permission Error: QoD: user:u-mia lacks grants on $Alias.main.t:read")
  }

  "a tenant user without a grant on the database" should "be refused by the decision pipeline" in {
    as(OtherDb, MemoryPool, "SELECT v FROM t") shouldBe
      Left("Permission Error: QoD: user:u-ned lacks grants on memory.main.t:read")
  }

  /** The error `who`'s `sql` gets on the memory pool's node, worded as the router reads it, and
    * whether the router books it as a denial (FlightSqlRouter.readNodeError).
    */
  private def refusal(who: EffectiveSet, sql: String): (Boolean, String) =
    val principal = NodePrincipal.of(Some(who), MemoryPool, DecidePurpose.Live)
    val answer    = LiveQodNode.lines(
      client
        .query(
          node.endpoint,
          node.token,
          routed(MemoryPool, sql),
          None,
          () => keys.prelude(node.node.copy(poolKey = MemoryPool), principal)
        )
        .unsafeRunSync()
    )
    val plain = FlightSqlRouter.plainRefusal(
      answer.left.getOrElse(fail(s"expected an error, got $answer"))
    )
    val screened = keys.marksRefused(node.nodeId, principal, plain)
    (
      FlightSqlRouter.isNodeRefusal(plain, screened),
      ai.starlake.quack.edge.authz.NodeHandles.withoutMarkers(plain)
    )

  private val Screened = "Invalid Input Error: Authorization callback failed: "

  "a refusal" should "be told from a user's error() with the same words" in {
    val secrets = "SELECT * FROM duckdb_secrets()"
    val lacks   = "Permission Error: QoD: user:u-ned lacks grants on memory.main.t:read"
    refusal(OtherDb, "SELECT v FROM t") shouldBe (true, lacks)
    val (denied, text) = refusal(AllTables, secrets)
    denied shouldBe true
    text should startWith(s"${Screened}Permission Error: QoD: ")
    // Word for word the screen's own, in the statement and in a view another user reads.
    val forged = text.stripPrefix("Invalid Input Error: ").replace("'", "''")
    refusal(AllTables, s"SELECT error('$forged')") shouldBe (false, text)
    refusal(AllTables, s"SELECT error('$lacks')") shouldBe
      (false, s"Invalid Input Error: $lacks")
    as(AllTables, MemoryPool, s"CREATE VIEW trap AS SELECT error('$forged') AS v") shouldBe
      a[Right[?, ?]]
    val reader =
      user("u-rae", "reader", RolePermission("p-rae", "r-rae", "*", "main", "trap", "RO"))
    try refusal(reader, "SELECT * FROM trap") shouldBe (false, text)
    finally as(AllTables, MemoryPool, "DROP VIEW trap")
  }

  it should "be read as one when errors_as_json is on" in {
    val lacks   = "Permission Error: QoD: user:u-ned lacks grants on memory.main.t:read"
    val secrets = "SELECT * FROM duckdb_secrets()"
    val plain   = refusal(AllTables, secrets)
    // A user's own, for the session.
    refusal(OtherDb, "SET errors_as_json = true; SELECT v FROM t") shouldBe (true, lacks)
    // The node's, which a tenant admin's initSql may set: the screen's refusals are JSON then too.
    val root = NodePrincipal.of(Some(Superuser), MemoryPool, DecidePurpose.Live)
    raw(root, "SET GLOBAL errors_as_json = true") shouldBe a[Right[?, ?]]
    try
      refusal(OtherDb, "SELECT v FROM t") shouldBe (true, lacks)
      refusal(AllTables, secrets) shouldBe plain
      val forged = "SELECT error('Authorization callback failed: Permission Error: QoD: x')"
      refusal(AllTables, forged)._1 shouldBe false
    finally raw(root, "RESET GLOBAL errors_as_json") shouldBe a[Right[?, ?]]
  }

  it should "be one for a superuser too, whom the screen refuses a reserved catalog" in {
    val (denied, text) = refusal(Superuser, "SELECT * FROM __qod_x.main.t")
    text should include("QoD: catalog __qod_x is reserved")
    denied shouldBe true
  }

  /** `sql` as `principal` on the memory pool's node, without the router's USE prelude. */
  private def raw(principal: NodePrincipal, sql: String): Either[String, List[String]] =
    val onPool = node.node.copy(poolKey = MemoryPool)
    LiveQodNode.lines(
      client
        .query(node.endpoint, node.token, sql, None, () => keys.prelude(onPool, principal))
        .unsafeRunSync()
    )

  private val Root = NodePrincipal("u-root", "root", None, superuser = true, system = false)

  "qod_authz_stats" should "be read by the system principal only" in {
    raw(NodePrincipal.System, NodeAuthzStats.sql) match
      case Right(List(row)) => row.split(',').length shouldBe NodeAuthzStats.Columns.size
      case other            => fail(s"the system principal's read: $other")
    // A tenant user: the node's parse screen refuses a superuser-class table function first, with
    // its own text.
    raw(NodePrincipal.of(Some(AllTables), MemoryPool, DecidePurpose.Live), NodeAuthzStats.sql) match
      case Left(m) =>
        m should include("QoD: table function qod_authz_stats is not available to non-superusers")
      case Right(r) => fail(s"a tenant user read the counters: $r")
    // A superuser passes the screen and every class: the function itself refuses.
    raw(Root, NodeAuthzStats.sql) match
      case Left(m)  => m should include("QoD: function qod_authz_stats is superuser-only")
      case Right(r) => fail(s"a superuser read the counters: $r")
  }

  "the health probe" should "export plan cache hits after two identical user statements" in {
    as(AllTables, MemoryPool, "SELECT v FROM t") shouldBe Right(List("1"))
    as(AllTables, MemoryPool, "SELECT v FROM t") shouldBe Right(List("1"))
    // As Main's health loop: the probe (statement, then canary), then on a healthy verdict the
    // counters' read, then the export on scrape.
    val adapter = new QuackHttpAdapter(
      client,
      new NodeLoadTracker(unchecked = NodeLoadTracker.Unchecked.Routed),
      keys
    )
    adapter.probe(node.node).unsafeRunSync() shouldBe ProbeVerdict.Ok
    val reading = adapter.authzStats(node.node).unsafeRunSync()
    reading.map(_.planCacheHits).getOrElse(0L) should be > 0L
    reading.map(_.decideCalls).getOrElse(0L) should be > 0L
    // The second statement was answered from the verdict cache, which holds its verdict.
    reading.map(_.verdictCacheSize).getOrElse(0L) should be > 0L
    // A node that took part in no distributed run holds none.
    reading.map(r => (r.exchangeRuns, r.exchangePartitions)) shouldBe Some((0L, 0L))
    val stats = new NodeAuthzStatsTracker
    reading.foreach(stats.update(node.node.nodeId, _))
    val registry = new SimpleMeterRegistry
    val onPool   = node.node.copy(poolKey = MemoryPool)
    new MetricsBindings(
      registry,
      new NodeLoadTracker(unchecked = NodeLoadTracker.Unchecked.Routed),
      new SessionRegistry,
      () =>
        List(PoolState(MemoryPool, List(onPool), RoleDistribution(0, 0, 1), Map.empty, Map.empty)),
      stats,
      leadsNodes = () => true
    ).refresh()
    registry
      .find("qod_node_authz_plan_cache_hits_total")
      .tags("tenant", "acme", "pool", "bi", "node", onPool.nodeId)
      .functionCounter()
      .count() should be > 0.0
    registry
      .find("qod_node_authz_verdict_cache_size")
      .tags("tenant", "acme", "pool", "bi", "node", onPool.nodeId)
      .gauge()
      .value() should be > 0.0
    registry
      .find("qod_node_exchange_runs")
      .tags("tenant", "acme", "pool", "bi", "node", onPool.nodeId)
      .gauge()
      .value() shouldBe 0.0
  }

  "a recorded statement" should "be decided, and its record kept, each time it repeats" in {
    def run() =
      val principal =
        NodePrincipal.of(Some(AllTables), MemoryPool, DecidePurpose.Live, recordAccess = true)
      val onPool = node.node.copy(poolKey = MemoryPool)
      LiveQodNode.lines(
        client
          .query(
            node.endpoint,
            node.token,
            routed(MemoryPool, "SELECT v FROM t"),
            None,
            () => keys.prelude(onPool, principal)
          )
          .unsafeRunSync()
      ) shouldBe Right(List("1"))
      principal.context.flatMap(_.access).flatMap(_.record())
    List(run(), run()).foreach(r => r.get should include(""""table":"t""""))
  }

  "a recorded statement the real node refuses" should "keep the grant that was missing" in {
    val principal = NodePrincipal.of(
      Some(AllTables.copy(permissions = Nil)),
      MemoryPool,
      DecidePurpose.Live,
      recordAccess = true
    )
    val answer = LiveQodNode.lines(
      client
        .query(
          node.endpoint,
          node.token,
          routed(MemoryPool, "SELECT v FROM t"),
          None,
          () => keys.prelude(node.node.copy(poolKey = MemoryPool), principal)
        )
        .unsafeRunSync()
    )
    answer.isLeft shouldBe true
    val record = principal.context.flatMap(_.access).map(_.refusedRecord(AccessLog.Rule.Node)).get
    record should include(""""rule":"missingGrant"""")
    record should include(""""name":"t"""")
  }

  it should "name the column policy the node refused a read by" in {
    val denied = AllTables.copy(columnPolicies =
      List(RoleColumnPolicy("cp-deny", "r-all", "*", "main", "docs", "owner", "deny", None))
    )
    val principal =
      NodePrincipal.of(Some(denied), MemoryPool, DecidePurpose.Live, recordAccess = true)
    val refusal = LiveQodNode
      .lines(
        client
          .query(
            node.endpoint,
            node.token,
            routed(MemoryPool, "SELECT owner FROM docs"),
            None,
            () => keys.prelude(node.node.copy(poolKey = MemoryPool), principal)
          )
          .unsafeRunSync()
      )
      .left
      .toOption
      .get
    val rule = ai.starlake.quack.edge.FlightSqlRouter.nodeRule(refusal)
    withClue(refusal)(rule shouldBe AccessLog.Rule.ColumnPolicy)
    val record = principal.context.flatMap(_.access).map(_.refusedRecord(rule)).get
    record should startWith(
      """{"refusal":{"rule":"columnPolicy","policies":[{"id":"cp-deny",""" +
        """"catalog":"*","schema":"main","table":"docs","column":"owner"}]}"""
    )
  }

  /** Runs `sql` recorded as `who`: the node's answer, and the statement's log. */
  private def recorded(
      who: EffectiveSet,
      sql: String
  ): (Either[String, List[String]], AccessLog) =
    val principal =
      NodePrincipal.of(Some(who), MemoryPool, DecidePurpose.Live, recordAccess = true)
    val answer = LiveQodNode.lines(
      client
        .query(
          node.endpoint,
          node.token,
          routed(MemoryPool, sql),
          None,
          () => keys.prelude(node.node.copy(poolKey = MemoryPool), principal)
        )
        .unsafeRunSync()
    )
    (answer, principal.context.flatMap(_.access).get)

  /** The record of the refusal `answer` holds, read without the screen's marker, as the router
    * reads it.
    */
  private def refusedRecord(answer: Either[String, List[String]], log: AccessLog): io.circe.Json =
    val text = ai.starlake.quack.edge.authz.NodeHandles.withoutMarkers(answer.left.toOption.get)
    io.circe.parser.parse(log.refusedRecord(FlightSqlRouter.nodeRule(text))).toOption.get

  private def tables(record: io.circe.Json): List[(String, String)] =
    record.hcursor
      .downField("tables")
      .values
      .toList
      .flatten
      .map(t =>
        t.hcursor.get[String]("table").toOption.get -> t.hcursor.get[String]("access").toOption.get
      )

  it should "keep what an earlier statement of the batch was allowed" in {
    val loader = user("u-lea", "loader", RolePermission("p-l", "r-l", "*", "main", "loaded", "ALL"))
    val (answer, log) = recorded(loader, "INSERT INTO loaded VALUES (99); SELECT v FROM t")
    val record        = refusedRecord(answer, log)
    record.hcursor.downField("refusal").get[String]("rule") shouldBe Right("missingGrant")
    tables(record) shouldBe List("loaded" -> "insert")
    recorded(loader, "SELECT v FROM loaded")._1 shouldBe Right(List("99"))
  }

  it should "name the rule of a statement the node refuses before it asks" in
    List(
      "SELECT * FROM read_csv('relative.csv')"                 -> "fileLocation",
      "SELECT * FROM read_csv('https://example.com/x.csv')"    -> "fileLocation",
      "ATTACH ':memory:' AS other"                             -> "superuserOnly",
      "CREATE SECRET s (TYPE s3, KEY_ID 'k', SECRET 'secret')" -> "superuserOnly",
      "SELECT * FROM duckdb_secrets()"                         -> "superuserOnly",
      "SELECT * FROM read_csvv('/data/x.csv')"                 -> "unclassified"
    ).foreach { (sql, rule) =>
      val (answer, log) = recorded(AllTables, sql)
      withClue(s"$sql: $answer") {
        refusedRecord(answer, log).hcursor
          .downField("refusal")
          .get[String]("rule") shouldBe Right(rule)
      }
    }

  it should "keep the table an error text shaped like a refusal was read from" in {
    val (answer, log) = recorded(
      AllTables,
      "SELECT error('Authorization callback failed: Permission Error: QoD: catalog ' || " +
        "string_agg(id || '=' || owner, ',') || ' is read-only') FROM docs"
    )
    answer.left.toOption.get should include("1=alice")
    tables(refusedRecord(answer, log)) shouldBe List("docs" -> "read")
  }

  "a recorded statement under policies" should "list the column policies the node applied" in {
    def policy(id: String, table: String, column: String, mask: Option[String]) =
      RoleColumnPolicy(
        id,
        "r-all",
        "*",
        "main",
        table,
        column,
        mask.fold("deny")(_ => "mask"),
        mask
      )
    def listed(
        sql: String,
        policies: List[RoleColumnPolicy],
        rows: List[RoleRowPolicy] = Nil
    ): (List[String], List[String]) =
      val who           = AllTables.copy(columnPolicies = policies, rowPolicies = rows)
      val (answer, log) = recorded(who, sql)
      val record        = io.circe.parser.parse(log.record().get).toOption.get
      val ids           = record.hcursor
        .downField("tables")
        .downArray
        .downField("columnPolicies")
        .values
        .get
        .toList
        .flatMap(_.hcursor.get[String]("id").toOption)
      (withClue(answer)(answer.toOption.get), ids)
    val named    = policy("cp-named", "docs", "owner", Some("'named'"))
    val wildcard = policy("cp-wild", "*", "owner", Some("'wild'"))
    val denied   = policy("cp-deny", "docs", "owner", None)
    val one      = " WHERE id = 1"
    listed(s"SELECT id FROM docs$one", List(denied)) shouldBe (List("1"), Nil)
    listed(s"SELECT id FROM docs$one", List(named)) shouldBe (List("1"), Nil)
    listed(s"SELECT owner FROM docs$one", List(named, wildcard)) shouldBe
      (List("named"), List("cp-named"))
    listed(
      s"SELECT a.id || b.owner FROM (SELECT id FROM docs$one) a, (SELECT owner FROM docs$one) b",
      List(named)
    ) shouldBe (List("1named"), List("cp-named"))
    // The node describes the plan with its row policies in it: a column only a predicate reads
    // counts as read.
    listed(
      "SELECT id FROM docs",
      List(named),
      List(RoleRowPolicy("rp-1", "r-all", "*", "main", "docs", "owner = 'alice'"))
    ) shouldBe (List("1"), List("cp-named"))
  }

  "native row policies through the real manager" should "filter a signed snapshot and leave no-policy reads unfiltered" in {
    val rows = AllTables.copy(rowPolicies =
      List(RoleRowPolicy("rp-docs", "r-all", "*", "main", "docs", "owner = 'alice'"))
    )
    as(rows, MemoryPool, "SELECT id FROM docs") shouldBe Right(List("1"))
    as(AllTables, MemoryPool, "SELECT count(*) FROM docs") shouldBe Right(List("2"))
  }

  it should "keep an invalid policy scoped to its table and report its id in the node log" in {
    val broken = AllTables.copy(rowPolicies =
      List(RoleRowPolicy("rp-broken", "r-all", "*", "main", "docs", "owner = ${typo}"))
    )
    as(broken, MemoryPool, "SELECT 1") shouldBe Right(List("1"))
    as(broken, MemoryPool, "SELECT id FROM docs").left.toOption.get should include(
      "could not be bound"
    )
    node.log should include("rp-broken")
    new QuackHttpAdapter(
      client,
      new NodeLoadTracker(unchecked = NodeLoadTracker.Unchecked.Routed),
      keys
    )
      .authzStats(node.node)
      .unsafeRunSync()
      .get
      .rowPolicyRefusals should be > 0L
    as(AllTables, MemoryPool, "SELECT count(*) FROM docs") shouldBe Right(List("2"))
  }

  it should "filter raw rows and mask columns from one signed manager snapshot" in {
    val combined = AllTables.copy(
      rowPolicies =
        List(RoleRowPolicy("rp-combined", "r-all", "*", "main", "docs", "owner = 'alice'")),
      columnPolicies = List(
        RoleColumnPolicy(
          "cp-combined",
          "r-all",
          "*",
          "main",
          "docs",
          "owner",
          "mask",
          Some("'***'")
        )
      )
    )
    as(combined, MemoryPool, "SELECT id, owner FROM docs") shouldBe Right(List("1,***"))
    as(AllTables, MemoryPool, "SELECT count(*) FROM docs") shouldBe Right(List("2"))
  }

  it should "refuse a renamed historical table through the actual decision route" in {
    val rows = AllTables.copy(rowPolicies =
      List(RoleRowPolicy("rp-history", "r-all", "*", "main", "renamed_docs", "owner = 'alice'"))
    )
    val principal = NodePrincipal.of(Some(rows), MemoryPool, DecidePurpose.Live)
    raw(
      principal,
      "SELECT id FROM lake.main.docs AT (VERSION => 1)"
    ).left.toOption.get should include("snapshot")
  }

  "a data file's location" should "be refused to a tenant user and read by a superuser" in {
    val mia = NodePrincipal.of(Some(AllTables), MemoryPool, DecidePurpose.Live)
    // `*.*.*` covers no attached catalog: mia holds no grant on the lake, this user reads it.
    val reader = NodePrincipal.of(
      Some(
        user("u-lia", "lake_reader", RolePermission("p-lake", "r-lake", "lake", "*", "*", "RO"))
      ),
      MemoryPool,
      DecidePurpose.Live
    )
    def refused(principal: NodePrincipal, sql: String, why: String): Unit =
      withClue(sql) {
        val out = raw(principal, sql)
        out.isLeft shouldBe true
        out.left.toOption.get should include(why)
      }
    // DuckLake's filename virtual column: each row's data file, a full URL.
    for sql <- List(
        "SELECT filename FROM lake.main.filed",
        "SELECT count(*) FROM lake.main.filed WHERE filename LIKE '%parquet'",
        // A reference the describer meets after the scan: correlated, LATERAL, unnest.
        "SELECT (SELECT f.filename) FROM lake.main.filed f",
        "SELECT * FROM lake.main.filed f, LATERAL (SELECT f.filename AS x) s",
        "SELECT x FROM lake.main.filed f, unnest([f.filename]) AS u(x)"
      )
    do
      refused(reader, sql, "filename column")
      // Without a grant on the table, the grants answer first.
      refused(mia, sql, "lacks grants on lake.main.filed:read")
    // The other routes to it: the catalog metadata, the file listing, the secrets, the settings.
    for (sql, why) <- List(
        "SELECT value FROM __ducklake_metadata_lake.main.ducklake_metadata WHERE key = 'data_path'" ->
          "DuckLake catalog metadata",
        "SELECT data_file FROM ducklake_list_files('lake', 'renamed_docs')" -> "superuser",
        "SELECT name FROM duckdb_secrets()"                                 -> "superuser",
        "SELECT current_setting('s3_endpoint')"                             -> "superuser"
      )
    do refused(mia, sql, why)
    // EXPLAIN ANALYZE runs for a tenant user who may read the table, without the files it read.
    raw(reader, "SELECT count(*) FROM lake.main.filed") shouldBe Right(List("2"))
    val analyzed = raw(reader, "EXPLAIN ANALYZE SELECT id FROM lake.main.filed")
    withClue(analyzed) {
      analyzed.isRight shouldBe true
      val text = analyzed.toOption.get.mkString("\n")
      text should include("Total Files Read")
      text should not include "Filename"
      text should not include dir.toRealPath().toString
    }
    // The table's rows are in a data file: a superuser reads its full path, and EXPLAIN ANALYZE
    // lists it.
    val files = raw(Root, "SELECT filename FROM lake.main.filed LIMIT 1")
    withClue(files) {
      files.toOption.get should have size 1
      files.toOption.get.head should startWith(dir.toRealPath().resolve("data").toString)
      files.toOption.get.head should endWith(".parquet")
    }
    val rootAnalyzed = raw(Root, "EXPLAIN ANALYZE SELECT id FROM lake.main.filed")
    withClue(rootAnalyzed)(rootAnalyzed.toOption.get.mkString("\n") should include("Filename(s)"))
  }
