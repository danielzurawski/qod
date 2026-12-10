package ai.starlake.quack.it

import ai.starlake.quack.it.authz.AuthzStack
import ai.starlake.quack.ondemand.runtime.{QodNodeBinary, QodNodeTestBinary}
import ai.starlake.quack.ondemand.state.testkit.TestPostgres
import io.circe.Json
import io.circe.parser.parse
import org.scalatest.BeforeAndAfterAll
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.net.URLEncoder
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path}
import scala.concurrent.duration.*
import scala.sys.process.{Process, ProcessLogger}
import scala.util.Try

/** End-to-end spec of the distributed engine's run: a real manager booted in-process
  * ([[AuthzStack]]) with the split forced by configuration (`quack-on-demand.split` and `.engine`,
  * see [[EngineExecutionE2ESpec.EngineHocon]]), a pool `split` of three dual qod-node processes
  * that serve the exchange with `split` on and a pool `one` of one node with it off, both on one
  * DuckLake database. Every answer of `split` equals the answer of `one` at the same snapshot:
  * exact for integer, DECIMAL, date and text cells, DOUBLE within 1e-9 times the sum of the
  * absolute values the statement adds (a cell pair is compared as DOUBLE only when one of them
  * reads as no integer or DECIMAL can: an exponent or more fractional digits than
  * [[EngineExecutionE2ESpec.DecimalScale]]), multisets unless the statement orders its rows.
  *
  * Environment gate: every test CANCELS (never fails, never aborts the suite) on Windows (the stack
  * spawns nodes through the bash script and freezes them with kill), without the test Postgres
  * (`SL_TEST_PG_*`), or without a qod-node build that serves the exchange (`QOD_NODE_BIN`, its
  * marker saying `exchange=true`); the native front door case also without a DuckDB 2.0 CLI. A
  * setup step that fails for any other reason FAILS every test.
  */
class EngineExecutionE2ESpec extends AnyFlatSpec with Matchers with BeforeAndAfterAll:

  import EngineExecutionE2ESpec.*

  private val run = java.lang.Long.toHexString(System.nanoTime() & 0xffffffL)
  // Tenant ids are letters and digits only.
  private val Acme    = s"acmesplitx$run"
  private val AlicePw = "alice-split-e2e-pw-1"
  private val CarolPw = "carol-split-e2e-pw-1"

  private lazy val missing: Option[String] =
    if scala.util.Properties.isWin then Some("the bash spawn script and kill")
    else if !TestPostgres.reachable then
      Some(s"test Postgres not reachable at ${TestPostgres.pgHost}:${TestPostgres.pgPort}")
    else
      QodNodeTestBinary.path match
        case None => Some("no qod-node build (QOD_NODE_BIN)")
        case Some(bin) if !QodNodeBinary.servesExchange(bin) =>
          Some("a qod-node build that serves the exchange (QOD_NODE_BIN, exchange=true)")
        case Some(_) => None

  // The real path: the node resolves symlinks before judging (macOS /var is /private/var).
  private lazy val work: Path = Files.createTempDirectory("qod-engine-e2e").toRealPath()

  private var stack: AuthzStack               = null
  private var lake: String                    = "" // the DuckLake tenant-db, also its catalog
  private var readerRole: String              = "" // alice's role
  private var tolerance: Double               = 0.0
  private var setupFailure: Option[Throwable] = None

  // ---------- setup ----------

  override def beforeAll(): Unit =
    if missing.isEmpty then
      try
        stack = new AuthzStack(
          "split_e2e",
          restPort = 20957,
          flightPort = 31381,
          quackPort = 29481,
          relayPort = 20959,
          minNodePort = 23330,
          maxNodePort = 23339,
          filesRoot = work,
          relayed = false,
          stackPrefixes = List("acmesplitx"),
          extraManagerConfig = EngineHocon,
          extraConfig = """quack-data-edge {
                          |  enabled = true
                          |  stmtTimeoutSec = 120
                          |}""".stripMargin
        )
        stack.boot()
        provisionWorld()
        provisionData()
      catch case t: Throwable => setupFailure = Some(t)

  override def afterAll(): Unit =
    try if stack != null then stack.stop()
    finally
      Try {
        val tree = Files.walk(work)
        try tree.sorted(java.util.Comparator.reverseOrder()).forEach(p => Files.deleteIfExists(p))
        finally tree.close()
      }

  /** Cancels without the environment, fails every test after a broken setup. */
  override def withFixture(test: NoArgTest): org.scalatest.Outcome =
    missing match
      case Some(m) => org.scalatest.Canceled(s"engine execution end-to-end needs $m")
      case None    =>
        setupFailure match
          case Some(t) => org.scalatest.Failed(s"end-to-end setup failed: $t", t)
          case None    => super.withFixture(test)

  private def obj(fields: (String, Json)*): String = Json.obj(fields*).noSpaces
  private def s(v: String): Json                   = Json.fromString(v)
  private def idOf(j: Json): String = j.hcursor.get[String]("id").fold(e => throw e, identity)

  private def createPool(pool: String, nodes: Int, split: Boolean): Unit =
    stack.post(
      "/api/pool/create",
      s"""{"tenant":"$Acme","tenantDb":"$lake","pool":"$pool","size":$nodes,
         |"roleDistribution":{"writeonly":0,"readonly":0,"dual":$nodes},
         |"split":$split}""".stripMargin
    )

  private def grant(role: String, table: String): Unit =
    stack.post(
      "/api/role/permission/grant",
      obj(
        "roleId"  -> s(role),
        "catalog" -> s(lake),
        "schema"  -> s("main"),
        "table"   -> s(table),
        "verb"    -> s("RO")
      )
    )

  private def user(name: String, pw: String, role: String): Unit =
    stack.post(
      "/api/user/create",
      obj(
        "tenant"   -> s(Acme),
        "username" -> s(name),
        "password" -> s(pw),
        "roles"    -> Json.arr(s(role)),
        "groups"   -> Json.arr(s("qod_all_pools"))
      )
    )

  /** The tenant, the database, the pools `split` (3 nodes, split on) and `one` (1 node, split off);
    * alice reads every table; carol reads `facts` under a row policy (no `g = 3`), `dim` under a
    * mask on `name`, and `moved`.
    */
  private def provisionWorld(): Unit =
    stack.post(
      "/api/tenant/create",
      obj("id" -> s(Acme), "displayName" -> s(Acme), "metastore" -> Json.obj())
    )
    lake = stack
      .post(
        "/api/database/create",
        obj(
          "tenant"   -> s(Acme),
          "name"     -> s("lake"),
          "kind"     -> s("ducklake"),
          "dataPath" -> s(s"${work.resolve("lake")}/")
        )
      )
      .hcursor
      .get[String]("name")
      .fold(e => throw e, identity)
    stack.catalogDatabases += lake
    createPool("split", nodes = 3, split = true)
    createPool("one", nodes = 1, split = false)
    readerRole = idOf(
      stack.post("/api/role/create", obj("tenant" -> s(Acme), "name" -> s("split_reader")))
    )
    List("facts", "dim", "tiny", "inl", "events", "nulls", "bulk").foreach(grant(readerRole, _))
    val carolRole = idOf(
      stack.post("/api/role/create", obj("tenant" -> s(Acme), "name" -> s("split_carol")))
    )
    List("facts", "dim", "moved").foreach(grant(carolRole, _))
    stack.post(
      "/api/role/row-policy/create",
      obj(
        "roleId"       -> s(carolRole),
        "name"         -> s("facts_no_g3"),
        "catalogName"  -> s(lake),
        "schemaName"   -> s("main"),
        "tableName"    -> s("facts"),
        "predicateSql" -> s("g <> 3")
      )
    )
    stack.post(
      "/api/role/column-policy/create",
      obj(
        "roleId"       -> s(carolRole),
        "catalogName"  -> s(lake),
        "schemaName"   -> s("main"),
        "tableName"    -> s("dim"),
        "columnName"   -> s("name"),
        "action"       -> s("mask"),
        "transformSql" -> s("'***'")
      )
    )
    user("alice", AlicePw, "split_reader")
    user("carol", CarolPw, "split_carol")

  /** `sql` as the seeded superuser on `pool` (FlightSQL). */
  private def admin(pool: String, sql: String): List[String] =
    stack
      .flight(sql, "admin", "admin", Acme, pool, superuser = true)
      .fold(err => throw new IllegalStateException(s"admin on $pool: $sql -> $err"), identity)

  private def as(user: String, password: String)(pool: String, sql: String): List[String] =
    stack
      .flight(sql, user, password, Acme, pool)
      .fold(err => fail(s"$user on $pool: $sql -> $err"), identity)

  private def alice(pool: String, sql: String): List[String] = as("alice", AlicePw)(pool, sql)
  private def carol(pool: String, sql: String): List[String] = as("carol", CarolPw)(pool, sql)

  /** Until the pool's nodes serve (they are still starting right after the create). */
  private def awaitPool(pool: String): Unit =
    stack.await(s"pool $pool serving", 120.seconds) {
      stack.flight("SELECT 1", "admin", "admin", Acme, pool, superuser = true).toOption
    }

  /** The tables, each big one sorted on its cut column and loaded as several files with disjoint
    * ranges of it: `facts` (six files of 5,000 rows, one inlined row, delete files), `events` (a
    * TIMESTAMPTZ cut, four files), `nulls` (a nullable cut, two files), `moved` (renamed after its
    * load), `bulk` (six files of 100,000 rows, see [[LargeGroups]]); the small `dim` (16 rows, no
    * id 7) and `tiny` (20 rows); `inl` (three inlined rows).
    */
  private def provisionData(): Unit =
    List("split", "one").foreach(awaitPool)
    val c = s""""$lake"."main""""
    admin("one", s"""CALL "$lake".set_option('data_inlining_row_limit', 10)""")
    admin(
      "one",
      s"CREATE TABLE $c.facts (k BIGINT, g INTEGER, dim_id INTEGER, v DOUBLE, " +
        "d DECIMAL(12,2), day DATE, label VARCHAR, n INTEGER, ts TIMESTAMPTZ)"
    )
    admin("one", s"ALTER TABLE $c.facts SET SORTED BY (k)")
    (0 until 6).foreach(i =>
      admin("one", s"INSERT INTO $c.facts ${factsRows(i * 5000L, (i + 1) * 5000L)}")
    )
    // One row under the inlining limit: inlined in the catalog, read by the task that reads it.
    admin("one", s"INSERT INTO $c.facts ${factsRows(30000L, 30001L)}")
    admin("one", s"DELETE FROM $c.facts WHERE k % 97 = 0")
    admin("one", s"CREATE TABLE $c.events (ts TIMESTAMPTZ, amount DECIMAL(12,2), cat VARCHAR)")
    admin("one", s"ALTER TABLE $c.events SET SORTED BY (ts)")
    (0 until 4).foreach { i =>
      admin(
        "one",
        s"INSERT INTO $c.events SELECT TIMESTAMPTZ '2026-02-01 00:00:00+00' + " +
          s"to_hours(${i * 2000} + j), (j % 100)::DECIMAL(12,2), 'c' || (j % 4) FROM range(0, 2000) t(j)"
      )
    }
    admin("one", s"CREATE TABLE $c.nulls (c BIGINT, v BIGINT)")
    admin("one", s"ALTER TABLE $c.nulls SET SORTED BY (c)")
    List(0L, 3000L).foreach { from =>
      admin(
        "one",
        s"INSERT INTO $c.nulls SELECT CASE WHEN i % 10 = 0 THEN NULL ELSE i END, (i * 7) % 100 " +
          s"FROM range($from, ${from + 3000}) t(i)"
      )
    }
    admin("one", s"CREATE TABLE $c.moved_first (k BIGINT, g INTEGER)")
    admin("one", s"ALTER TABLE $c.moved_first SET SORTED BY (k)")
    List(0L, 4000L).foreach { from =>
      admin(
        "one",
        s"INSERT INTO $c.moved_first SELECT i, (i % 5)::INTEGER FROM range($from, ${from + 4000}) t(i)"
      )
    }
    admin("one", s"ALTER TABLE $c.moved_first RENAME TO moved")
    admin(
      "one",
      s"CREATE TABLE $c.bulk (k BIGINT, d DECIMAL(12,2), day DATE, label VARCHAR, cat VARCHAR, " +
        "pad VARCHAR)"
    )
    admin("one", s"ALTER TABLE $c.bulk SET SORTED BY (k)")
    (0 until 6).foreach(i =>
      admin("one", s"INSERT INTO $c.bulk ${bulkRows(i * 100000L, (i + 1) * 100000L)}")
    )
    admin(
      "one",
      s"CREATE TABLE $c.dim AS SELECT i::INTEGER AS id, 'n' || i AS name, " +
        "CASE WHEN i % 2 = 0 THEN 'eu' ELSE 'us' END AS region FROM range(0, 17) t(i) WHERE i <> 7"
    )
    admin("one", s"CREATE TABLE $c.tiny AS SELECT i::INTEGER AS x FROM range(0, 20) t(i)")
    admin("one", s"CREATE TABLE $c.inl (x INTEGER)")
    admin("one", s"INSERT INTO $c.inl VALUES (1), (2), (3)")
    val sumAbs = admin("one", s"SELECT sum(abs(v)) FROM $c.facts").head.toDouble
    tolerance = 1e-9 * math.max(1.0, sumAbs)

  // ---------- history and comparison ----------

  /** The pool's statement history rows of exactly `sql`, newest first: every page of the search
    * (rows holding `sql`, [[HistoryPage]] a page, following `nextBefore`), so a count never stops
    * at a page however many rows of the pool hold the text.
    */
  private def history(pool: String, sql: String): List[Json] =
    val q = URLEncoder.encode(sql, StandardCharsets.UTF_8)
    @scala.annotation.tailrec
    def pages(before: Option[String], read: List[Json]): List[Json] =
      val page = stack
        .get(
          s"/api/history/statements?tenant=$Acme&pool=$pool&q=$q&limit=$HistoryPage" +
            before.fold("")(b => s"&before=$b")
        )
        .hcursor
      val rows = page.downField("statements").as[List[Json]].getOrElse(Nil)
      val all  = read ++ rows
      val next = page.get[Option[String]]("nextBefore").toOption.flatten
      if rows.size < HistoryPage || next.isEmpty then all else pages(next, all)
    pages(None, Nil).filter(_.hcursor.get[String]("sql").contains(sql))

  /** The row `sql` added on `pool` past the `before` rows it had: history is written after the
    * answer, and the journal flushes every 500 ms.
    */
  private def awaitNewRow(pool: String, sql: String, before: Int): Json =
    stack.await(s"the history row of $sql on $pool", 30.seconds) {
      val rows = history(pool, sql)
      Option.when(rows.size > before)(rows.head)
    }

  /** Until `sql` is listed active on `pool`: its statement's grants are read by then (the session's
    * effective set, which every handle of the statement carries), however loaded the machine.
    */
  /** Once `sql` runs on `pool`, the node the router picked for it: a statement is listed active
    * from its pick, under the picked node.
    */
  private def awaitActive(pool: String, sql: String): String =
    stack.await(s"$sql active on $pool", 60.seconds) {
      val active = stack
        .get("/api/node/active-statements")
        .hcursor
        .downField("statements")
        .as[List[Json]]
        .getOrElse(Nil)
      active.collectFirst {
        case a
            if a.hcursor.get[String]("pool").contains(pool) &&
              a.hcursor.get[String]("sql").contains(sql) =>
          a.hcursor.get[String]("nodeId").getOrElse("")
      }
    }

  /** `act`, and the history row it added for `sql` on `pool`. */
  private def recorded[A](pool: String, sql: String)(act: => A): (A, Json) =
    val before = history(pool, sql).size
    val out    = act
    (out, awaitNewRow(pool, sql, before))

  private def runMode(row: Json): String        = row.hcursor.get[String]("runMode").getOrElse("")
  private def reason(row: Json): Option[String] =
    row.hcursor.get[Option[String]]("splitReason").toOption.flatten

  /** A run's stage count: history keeps it under `fragments`. */
  private def stages(row: Json): Option[Int] =
    row.hcursor.get[Option[Int]]("fragments").toOption.flatten
  private def tasksOf(row: Json): List[(String, String)] =
    row.hcursor
      .downField("tasks")
      .as[List[Json]]
      .getOrElse(Nil)
      .flatMap(t =>
        t.hcursor.get[String]("node").toOption.zip(t.hcursor.get[String]("mode").toOption)
      )
  private def taskNodes(row: Json): List[String] = tasksOf(row).map(_._1)

  /** The nodes the run's producer tasks ran on. */
  private def stageNodes(row: Json): List[String] =
    tasksOf(row).collect { case (node, "stage") => node }

  /** `split` equals `one`: cell by cell, a DOUBLE within [[tolerance]] and every other cell
    * exactly, rows in order or as multisets (sorted as text: every unordered case's first cell is
    * an exact group key). A pair is a DOUBLE's when one of its cells reads as only a DOUBLE does
    * (an exponent, or more fractional digits than [[DecimalScale]]): an integer prints no point and
    * a DECIMAL of the data exactly its scale's digits, so neither ever takes the tolerance.
    */
  private def same(split: List[String], one: List[String], ordered: Boolean): Unit =
    val (a, b) = if ordered then (split, one) else (split.sorted, one.sorted)
    a.size shouldBe b.size
    a.zip(b).foreach { (x, y) =>
      val xs = x.split(",", -1)
      val ys = y.split(",", -1)
      withClue(s"$x vs $y: ") {
        xs.length shouldBe ys.length
        xs.zip(ys).foreach { (p, q) =>
          if p != q then
            (p.toDoubleOption, q.toDoubleOption) match
              case (Some(u), Some(w)) if onlyDouble(p) || onlyDouble(q) =>
                math.abs(u - w) should be <= tolerance
              case _ => p shouldBe q
        }
      }
    }

  /** The nodes the producer tasks of a run of the corpus's first case ran on: the pool's three. */
  private def splitNodes(): List[String] =
    val sql      = Corpus.head.sql
    val (_, row) = recorded("split", sql)(alice("split", sql))
    stageNodes(row).distinct

  // ---------- the corpus ----------

  "a split-on pool" should "answer every case of the corpus as one node does, its stages across its nodes" in {
    // Every case's run mode first, so a failure names every case the engine did not serve.
    val runs = Corpus.map(c => c -> recorded("split", c.sql)(alice("split", c.sql)))
    runs.collect {
      case (c, (_, row)) if runMode(row) != "engine" => s"${c.name}: ${runMode(row)} ${reason(row)}"
    } shouldBe empty
    runs.foreach { case (c, (answer, row)) =>
      withClue(s"${c.name} (${runMode(row)}, ${reason(row)}): ") {
        same(answer, alice("one", c.sql), c.ordered)
        runMode(row) shouldBe "engine"
        reason(row) shouldBe None
        stages(row).getOrElse(fail("no stage count")) should be >= 2
        // Every producer task, then the final stage, on the router's pick.
        tasksOf(row).map(_._2).last shouldBe "final"
        tasksOf(row).init.map(_._2).distinct shouldBe List("stage")
        stageNodes(row).distinct.size should be >= 2
      }
    }
  }

  it should "run on one node what one node answers sooner, with the planner's reason" in {
    val sql           = "SELECT count(*), sum(x) FROM tiny"
    val (answer, row) = recorded("split", sql)(alice("split", sql))
    answer shouldBe alice("one", sql)
    runMode(row) shouldBe "one_node"
    reason(row) shouldBe Some("one_node_cheaper")
  }

  it should "run on one node what reads only inlined rows" in {
    val sql           = "SELECT count(*), sum(x) FROM inl"
    val (answer, row) = recorded("split", sql)(alice("split", sql))
    answer.map(_.split(",")(0)) shouldBe List("3")
    answer shouldBe alice("one", sql)
    runMode(row) shouldBe "one_node"
    reason(row) should not be empty
  }

  // ---------- policies ----------

  // A policy holder's stage tasks bind its policies as one node does (the stage clock is the node's
  // own, so the pin sets nothing: plan 4 Task 9). Its history row keeps the run mode and the compute
  // time, never the stage count or the tasks (EngineRun.shapeShown).

  /** A policy holder's run: served by the engine, its shape left out of history. */
  private def policyHolderRun(row: Json): Unit =
    runMode(row) shouldBe "engine"
    reason(row) shouldBe None
    stages(row) shouldBe None
    tasksOf(row) shouldBe empty
    row.hcursor.get[Option[Long]]("computeMs").toOption.flatten.getOrElse(0L) should be > 0L

  it should "answer a row-policy holder's statement under the policy, across the nodes" in {
    val sql           = "SELECT g, count(*), sum(d) FROM facts GROUP BY g ORDER BY g"
    val (answer, row) = recorded("split", sql)(carol("split", sql))
    answer shouldBe carol("one", sql)
    answer.map(_.split(",")(0)) shouldBe List("0", "1", "2", "4")
    policyHolderRun(row)
  }

  it should "answer a join with a masked small table under the mask, across the nodes" in {
    val sql =
      "SELECT d.name, count(*), sum(f.d) FROM facts f JOIN dim d ON f.dim_id = d.id GROUP BY d.name"
    val (answer, row) = recorded("split", sql)(carol("split", sql))
    answer shouldBe carol("one", sql)
    answer.map(_.split(",")(0)) shouldBe List("***")
    policyHolderRun(row)
  }

  it should "split a full outer join, both sides exchanged by its key" in {
    val sql =
      "SELECT d.region, count(*) FROM facts f FULL OUTER JOIN dim d ON f.dim_id = d.id GROUP BY d.region"
    val (answer, row) = recorded("split", sql)(alice("split", sql))
    same(answer, alice("one", sql), ordered = false)
    runMode(row) shouldBe "engine"
  }

  it should "split rows ordered with no LIMIT, the final stage sorting every row" in {
    val sql           = "SELECT k, v FROM facts WHERE k % 1000 = 3 ORDER BY k"
    val (answer, row) = recorded("split", sql)(alice("split", sql))
    same(answer, alice("one", sql), ordered = true)
    answer should not be empty
    runMode(row) shouldBe "engine"
  }

  it should "run on one node a statement whose exchange would carry an ENUM" in {
    // The stage that reads `facts` sends the ENUM it computes, which the final stage orders by and
    // the exchange cannot carry (it reads back as VARCHAR, which orders otherwise): the decision
    // refuses the plan before any node is claimed. The answer casts it to VARCHAR, as the FlightSQL
    // edge cannot stream a dictionary-encoded column.
    val sql           = EnumRows
    val (answer, row) = recorded("split", sql)(alice("split", sql))
    answer should not be empty
    same(answer, alice("one", sql), ordered = true)
    runMode(row) shouldBe "one_node"
    reason(row) shouldBe Some("exchange_type")
  }

  it should "answer duplicate output names under the names the client wrote" in {
    val sql           = "SELECT k, k FROM facts WHERE k % 1000 = 3"
    val (answer, row) = recorded("split", sql)(alice("split", sql))
    same(answer, alice("one", sql), ordered = false)
    runMode(row) shouldBe "engine"
    // The stream carries the names the client wrote. FlightInfo announces what the edge's schema
    // probe binds (`SELECT * FROM (...) AS _qod_probe LIMIT 0`, which DuckDB names k, k_1), on
    // one node as on a split-on pool, so the two pools announce alike.
    val names = stack.flightNames(sql, "alice", AlicePw, Acme, "split")
    names shouldBe stack.flightNames(sql, "alice", AlicePw, Acme, "one")
    names.map(_._2) shouldBe Right(List("k", "k"))
  }

  it should "never regroup a collated key without its collation" in {
    // A third of the rows upper-cased: under nocase 500 groups, without it more.
    val sql =
      "SELECT count(*) AS c, min(lower(label)) AS key FROM facts " +
        "GROUP BY (CASE WHEN k % 3 = 0 THEN upper(label) ELSE label END) COLLATE nocase"
    val (answer, row) = recorded("split", sql)(alice("split", sql))
    same(answer, alice("one", sql), ordered = false)
    answer should have size 500
    // The planner refuses a collated column: no stage ever sends a key without its collation.
    runMode(row) shouldBe "one_node"
    reason(row) shouldBe Some("collated_column")
  }

  it should "never sort a collated key without its collation" in {
    // Rows in order of a key whose type is VARCHAR COLLATE nocase, which prints VARCHAR: a stage
    // sending it without its collation would have the final stage sort it case-sensitively (every
    // upper-cased key first).
    val sql           = CollatedKeyRows
    val (answer, row) = recorded("split", sql)(alice("split", sql))
    same(answer, alice("one", sql), ordered = true)
    answer should have size 50
    runMode(row) shouldBe "one_node"
    reason(row) shouldBe Some("collated_column")
  }

  it should "split a statement of a policy holder over a table no policy names" in {
    // carol's policies name `facts` and `dim`; `moved`, renamed before the run's snapshot, is read
    // by each stage task under the name it has there, its current one, so the node's time-travel
    // rule for policy holders (an old name read) refuses nothing.
    val sql           = "SELECT g, count(*) FROM moved GROUP BY g ORDER BY g"
    val (answer, row) = recorded("split", sql)(carol("split", sql))
    answer shouldBe carol("one", sql)
    answer should have size 5
    runMode(row) shouldBe "engine"
  }

  // ---------- what a user is shown ----------

  it should "show a user how their own statements ran, never the admin history" in {
    // A user's own statements carry the admin list's row shape, run fields included, and their
    // own run opens in the drawer (owner ruling 2026-12-04, the statement run diagram).
    val sql          = Corpus.head.sql
    val (_, row)     = recorded("split", sql)(alice("split", sql))
    val session      = stack.login(Some(Acme), "alice", AlicePw)
    val (code, body) = stack.getStatus("/api/profile/statements", session)
    code shouldBe 200
    val mine = parse(body).toOption
      .flatMap(_.hcursor.downField("statements").as[List[Json]].toOption)
      .getOrElse(Nil)
      .find(_.hcursor.get[String]("id") == row.hcursor.get[String]("id"))
      .getOrElse(fail(s"alice's statement is not in her own list: $body"))
    runMode(mine) shouldBe "engine"
    stages(mine).exists(_ >= 2) shouldBe true
    tasksOf(mine) should not be empty
    val id                 = row.hcursor.get[String]("id").getOrElse(fail(s"no id: $row"))
    val (runCode, runBody) = stack.getStatus(s"/api/profile/statements/$id/run", session)
    runCode shouldBe 200
    val run = parse(runBody).getOrElse(fail(s"not JSON: $runBody"))
    run.hcursor.get[String]("runMode") shouldBe Right("engine")
    run.hcursor.get[Boolean]("shapeShown") shouldBe Right(true)
    stack.getStatus("/api/history/statements", session)._1 shouldBe 403
    // A user's own usage is wall time: the run's compute time is the admin usage's (decision 25).
    val (usageCode, usage) = stack.getStatus("/api/profile/usage?days=7", session)
    usageCode shouldBe 200
    usage should not include "\"computeMs\""
  }

  // ---------- every door ----------

  it should "split a prepared statement" in {
    val sql           = Corpus(1).sql
    val held          = stack.heldFlight("alice", AlicePw, Acme, "split")
    val (answer, row) =
      try recorded("split", sql)(held.runPrepared(sql).fold(e => fail(e), identity))
      finally held.close()
    same(answer, alice("one", sql), ordered = false)
    runMode(row) shouldBe "engine"
  }

  it should "split a statement of the native front door, its final stage's bytes relayed" in {
    assume(AuthzStack.cliPresent, "no DuckDB 2.0 CLI on PATH")
    val sql           = Corpus(3).sql
    val (answer, row) =
      recorded("split", sql)(
        stack.door(sql, "alice", AlicePw, Acme, "split").fold(e => fail(e), identity)
      )
    answer shouldBe stack.door(sql, "alice", AlicePw, Acme, "one").fold(e => fail(e), identity)
    runMode(row) shouldBe "engine"
  }

  /** A personal access token of alice's, from her own session. */
  private def alicePat(name: String): String =
    val session = stack.login(Some(Acme), "alice", AlicePw)
    stack
      .post("/api/auth/pat/create", obj("name" -> s(s"$name-$run")), token = session)
      .hcursor
      .get[String]("token")
      .fold(e => throw e, identity)

  it should "cap MCP's answer at max_rows, never a stage task's" in {
    val pat = alicePat("split-mcp")
    // Each producer task sends its few rows of the 29 to the final stage: only the final answer
    // is cut to MCP's max_rows.
    val sql                      = "SELECT k FROM facts WHERE k % 1000 = 3 ORDER BY k LIMIT 100"
    def call(pool: String): Json =
      stack
        .mcpTool(
          pat,
          "run_sql",
          Json.obj(
            "sql"      -> s(sql),
            "database" -> s(lake),
            "pool"     -> s(pool),
            "max_rows" -> Json.fromInt(3)
          )
        )
        .flatMap(text => parse(text).left.map(_.getMessage))
        .fold(e => fail(e), identity)
    val (answer, row) = recorded("split", sql)(call("split"))
    answer.hcursor.get[Boolean]("truncated") shouldBe Right(true)
    answer.hcursor.downField("rows").as[List[Json]].map(_.size) shouldBe Right(3)
    answer.hcursor.downField("rows").focus shouldBe call("one").hcursor.downField("rows").focus
    runMode(row) shouldBe "engine"
  }

  it should "split a page of the REST data edge" in {
    val pat                        = alicePat("split-rest")
    def page(pool: String): String =
      val client = java.net.http.HttpClient.newHttpClient()
      try
        val r = client.send(
          java.net.http.HttpRequest
            .newBuilder(
              java.net.URI.create(
                s"http://127.0.0.1:${stack.restPort}/data/v1/tenant/$Acme/database/$lake/schemas/main" +
                  s"/tables/facts/rows?select=k&order=k&limit=5&pool=$pool&format=csv"
              )
            )
            .timeout(java.time.Duration.ofSeconds(180))
            .header("Authorization", s"Bearer $pat")
            .GET()
            .build(),
          java.net.http.HttpResponse.BodyHandlers.ofString()
        )
        r.statusCode() shouldBe 200
        r.body()
      finally client.close()
    // The edge builds its own SELECT: the first row of the pool, newest first, that was not
    // there before the page and names `facts` (`id`s, as the window holds at most 50 rows).
    def rows(): List[Json] =
      stack
        .get(s"/api/history/statements?tenant=$Acme&pool=split&q=facts&limit=50")
        .hcursor
        .downField("statements")
        .as[List[Json]]
        .getOrElse(Nil)
    def id(row: Json): String = row.hcursor.get[String]("id").getOrElse("")
    val seen                  = rows().map(id).toSet
    val body                  = page("split")
    body shouldBe page("one")
    body shouldBe "k\r\n1\r\n2\r\n3\r\n4\r\n5\r\n"
    val row = stack.await("the REST edge's history row", 30.seconds) {
      rows().find(r => !seen(id(r)) && r.hcursor.get[String]("username").contains("alice"))
    }
    // The edge's own statement: a page of 5 reads one row more, to know whether another follows.
    row.hcursor.get[String]("sql").getOrElse("") should include("LIMIT 6")
    runMode(row) shouldBe "engine"
  }

  // ---------- groups DuckDB cannot count ----------

  it should "split the groups DuckDB cannot count once each task reads more rows than the assumed groups" in
    LargeGroups.foreach { c =>
      withClue(c.name) {
        val (answer, row) = recorded("split", c.sql)(alice("split", c.sql))
        same(answer, alice("one", c.sql), c.ordered)
        runMode(row) shouldBe "engine"
        reason(row) shouldBe None
        stages(row).getOrElse(fail("no stage count")) should be >= 2
        stageNodes(row).distinct.size should be >= 2
      }
    }

  it should "run on one node the groups DuckDB cannot count over fewer rows per task than the assumed groups" in
    SmallGroups.foreach { c =>
      withClue(c.name) {
        val (answer, row) = recorded("split", c.sql)(alice("split", c.sql))
        same(answer, alice("one", c.sql), c.ordered)
        runMode(row) shouldBe "one_node"
        reason(row) shouldBe Some("one_node_cheaper")
      }
    }

  it should "run on one node, as one_node_cheaper, the shapes of plan E the cost model prices there" in
    CostGaps.foreach { c =>
      withClue(c.name) {
        val (answer, row) = recorded("split", c.sql)(alice("split", c.sql))
        same(answer, alice("one", c.sql), c.ordered)
        runMode(row) shouldBe "one_node"
        reason(row) shouldBe Some("one_node_cheaper")
      }
    }

  // ---------- a concurrent writer ----------

  it should "answer as of one snapshot while another client writes" in {
    val sql            = "SELECT count(*), sum(k) FROM facts"
    def latest(): Long =
      admin("one", s"SELECT max(snapshot_id) FROM ducklake_snapshots('$lake')").head.toLong
    val first   = latest()
    val stop    = new java.util.concurrent.atomic.AtomicBoolean(false)
    val written = new java.util.concurrent.atomic.AtomicInteger()
    val failure = new java.util.concurrent.atomic.AtomicReference[Throwable]()
    // Each commit deletes one row of the first file (k from 1 up, every one there, as none is a
    // multiple of 97) and inserts 50 rows in a file of its own. A run whose task reading the first
    // file saw a commits and whose task reading the new files saw b would answer base - a + 50b
    // rows, a snapshot's count (base + 49c) only when a = b while fewer than 49 commits land, so a
    // mixed read matches no snapshot. One transaction, one commit.
    val writer = new Thread(() =>
      try
        var i = 0
        while !stop.get() && i < WriterCommits do
          val from = 100000L + i * 50L
          admin(
            "one",
            s"BEGIN; DELETE FROM facts WHERE k = ${i + 1}; " +
              s"INSERT INTO facts ${factsRows(from, from + 50)}; COMMIT"
          )
          written.incrementAndGet()
          i += 1
      catch case t: Throwable => failure.set(t)
    )
    writer.start()
    // Each with its history row: every one split, so no answer here is a one-node read.
    val runs =
      try (1 to 5).toList.map(_ => recorded("split", sql)(alice("split", sql)))
      finally
        stop.set(true)
        writer.join(60000)
    writer.isAlive shouldBe false
    Option(failure.get()) shouldBe None
    written.get() should be > 0
    // The writer's commits landed among the reads: the answers span at least two snapshots.
    runs.map(_._1).distinct.size should be >= 2
    val last     = latest()
    val possible =
      (first to last)
        .map(v => admin("one", s"SELECT count(*), sum(k) FROM facts AT (VERSION => $v)"))
        .toSet
    runs.foreach { (answer, row) =>
      possible should contain(answer)
      runMode(row) shouldBe "engine"
    }
  }

  // ---------- metrics ----------

  @volatile private var scrapedAt = 0L

  /** A `/metrics` scrape taken after this call: past [[ScrapeShared]] since the last one this spec
    * read, so never the one the endpoint shares.
    */
  private def freshScrape(): String =
    val wait = scrapedAt + ScrapeShared.toMillis - System.currentTimeMillis()
    if wait > 0 then Thread.sleep(wait)
    val (code, body) = stack.getStatus("/metrics", "none")
    code shouldBe 200
    scrapedAt = System.currentTimeMillis()
    body

  /** The sum of the samples of `name` whose labels hold every pair of `labels`; 0 with none. */
  private def sampled(scrape: String, name: String, labels: (String, String)*): Double =
    scrape.linesIterator
      .filter(l => l.startsWith(s"$name{") && labels.forall((k, v) => l.contains(s"$k=\"$v\"")))
      .map(l => l.substring(l.lastIndexOf(' ') + 1).toDouble)
      .sum

  it should "count runs, their stages and tasks, and the decision's fallbacks in the metrics" in {
    // Deltas between two fresh scrapes around this case's own statements, so it holds run alone:
    // one run that completes and one statement the decision keeps on one node (exchange_type).
    val before        = freshScrape()
    val split         = Corpus.head.sql
    val (_, splitRow) = recorded("split", split)(alice("split", split))
    runMode(splitRow) shouldBe "engine"
    val (_, enumRow) = recorded("split", EnumRows)(alice("split", EnumRows))
    reason(enumRow) shouldBe Some("exchange_type")
    val after                                                  = freshScrape()
    def delta(name: String, labels: (String, String)*): Double =
      val of = ("tenant" -> Acme) :: ("pool" -> "split") :: labels.toList
      sampled(after, name, of*) - sampled(before, name, of*)
    delta("qod_engine_runs_total", "outcome" -> "completed") shouldBe 1
    delta("qod_engine_runs_total", "outcome" -> "rerun") shouldBe 0
    delta("qod_engine_stages_count") shouldBe 1
    delta("qod_engine_stages_sum") shouldBe stages(splitRow).get.toDouble
    // Every producer task and the final stage, each ok.
    delta("qod_engine_tasks_total", "outcome" -> "ok") shouldBe tasksOf(splitRow).size.toDouble
    delta("qod_split_fallback_total", "reason" -> "exchange_type") shouldBe 1
    delta("qod_split_gain_count") shouldBe 1
  }

  // ---------- failures (last: the kill takes a node away) ----------

  /** The qod-node process of `nodeId` (its argv names it; the wrapper's does not). */
  private def pidOf(nodeId: String): Long =
    Process(Seq("pgrep", "-f", "--", s"--node-id $nodeId --parent-pid")).!!.trim.linesIterator
      .next()
      .toLong

  private def signal(pid: Long, sig: String): Int =
    Process(Seq("kill", s"-$sig", pid.toString)).!(ProcessLogger(_ => ()))

  /** The routable nodes of `split` with the load the router picks by, as the pool's status lists it
    * live: (`inFlight`, `avgDurationMs`, the EWMA latency).
    */
  private def splitLoads(): List[(String, (Int, Double))] =
    stack
      .get(s"/api/pool/$Acme/$lake/split/status")
      .hcursor
      .downField("nodes")
      .as[List[Json]]
      .fold(e => throw e, identity)
      .map(_.hcursor)
      .filter(n =>
        n.get[Boolean]("healthy").contains(true) && n.get[Boolean]("draining").contains(false) &&
          n.get[Boolean]("quarantined").contains(false)
      )
      .map { n =>
        def field[T: io.circe.Decoder](name: String): T =
          n.get[T](name).fold(e => throw e, identity)
        field[String]("nodeId") -> (field[Int]("inFlight"), field[Double]("avgDurationMs"))
      }

  /** A node of `split` that runs a producer task of the next statement and is not its coordinator,
    * whatever the cases before ran. The coordinator is the router's pick (`Router.pick`: the
    * routable node of least `inFlight`, then least EWMA latency, a tie to the first in the pool's
    * order; the lake lies on a local path, so no placement request applies), the same for the
    * GetFlightInfo schema probe and the statement, as the probe books no load. A run of
    * [[splitNodes]] first shows the pool's three nodes each taking a producer task; then nothing
    * runs on `split` until the case's statement, so the loads read here are the ones it is picked
    * by, and a node whose load is strictly above the least is never the pick, tie or not: the one
    * of greatest load. When every load is equal (no latency booked apart), the next run of
    * [[splitNodes]] books its latency on its coordinator, one of them, and the loads are read
    * again.
    */
  private def notPicked(): String =
    val order = Ordering.Tuple2(using Ordering.Int, Ordering.Double.TotalOrdering)
    @scala.annotation.tailrec
    def choose(left: Int): String =
      val ran   = splitNodes()
      val loads = splitLoads()
      withClue(s"the routable nodes $loads, the nodes of the run $ran: ") {
        ran.toSet shouldBe loads.map(_._1).toSet
      }
      val least = loads.map(_._2).min(using order)
      loads.filter(l => order.gt(l._2, least)).maxByOption(_._2)(using order) match
        case Some((node, _))  => node
        case None if left > 1 => choose(left - 1)
        case None             => fail(s"every node of split under one load after five runs: $loads")
    choose(5)

  private def coordinatorOf(row: Json): String = row.hcursor.get[String]("nodeId").getOrElse("")

  "a policy changed while a run is held" should "answer under the statement's own policy, never a mix" in {
    val sql = "SELECT g, count(*), sum(d) FROM facts GROUP BY g ORDER BY g"
    // Every handle of a statement, its stage tasks' and its rerun's included, carries the policies
    // the statement started with; a statement that starts after the change reads the new ones.
    val reference = alice("one", sql)
    reference.map(_.split(",")(0)) shouldBe List("0", "1", "2", "3", "4")
    val frozenNode = notPicked()
    val frozen     = pidOf(frozenNode)
    val before     = history("split", sql).size
    var policy     = ""
    signal(frozen, "STOP") shouldBe 0
    try
      given scala.concurrent.ExecutionContext = scala.concurrent.ExecutionContext.global
      val answer                              = scala.concurrent.Future(alice("split", sql))
      // The policy changes once the statement started, never before: a fixed sleep let a loaded
      // machine start it after the change, under the new policy. The frozen worker holds the run
      // until CONT, so the change lands before it ends.
      awaitActive("split", sql)
      policy = idOf(
        stack.post(
          "/api/role/row-policy/create",
          obj(
            "roleId"       -> s(readerRole),
            "name"         -> s("facts_under_g3"),
            "catalogName"  -> s(lake),
            "schemaName"   -> s("main"),
            "tableName"    -> s("facts"),
            "predicateSql" -> s("g < 3")
          )
        )
      )
      Thread.sleep(500)
      signal(frozen, "CONT") shouldBe 0
      val got = scala.concurrent.Await.result(answer, 120.seconds)
      // The premise first (M17.3), so a wrong guess of the pick reads as one, not as a wrong
      // answer. The frozen node is a worker, never the router's pick (notPicked): the hold falls on
      // a stage task of the run, after the statement started, not on its schema probe.
      val row = awaitNewRow("split", sql, before)
      coordinatorOf(row) should not be frozenNode
      runMode(row) shouldBe "engine"
      reason(row) shouldBe None
      // The frozen node took a task of the run: the run held is this one.
      stageNodes(row) should contain(frozenNode)
      // Every handle signs the statement's start set (decision 20), so the move ends no run: the
      // frozen worker holds the run a few seconds at most, well inside its lease, and it completes;
      // the answer is the start set's, and a statement past its first byte is never rerun.
      got shouldBe reference
      alice("one", sql).map(_.split(",")(0)) shouldBe List("0", "1", "2")
    finally
      signal(frozen, "CONT")
      if policy.nonEmpty then stack.post("/api/role/row-policy/delete", obj("id" -> s(policy)))
  }

  "a node killed while it runs a stage task" should "never cost the caller a wrong answer or an error" in {
    val sql        = "SELECT g, count(*), sum(d) FROM facts GROUP BY g ORDER BY g"
    val reference  = alice("one", sql)
    val victimNode = notPicked()
    val victim     = pidOf(victimNode)
    val before     = history("split", sql).size
    signal(victim, "STOP") shouldBe 0
    given scala.concurrent.ExecutionContext = scala.concurrent.ExecutionContext.global
    val answer                              = scala.concurrent.Future(alice("split", sql))
    // The kill lands once the statement is picked, never before: a fixed second alone does not
    // order them on a loaded machine (at a load average of 36 a run's coordinator was the victim).
    // The second after the pick lets the run hand the victim its task.
    val picked =
      try awaitActive("split", sql)
      finally
        Thread.sleep(1000)
        signal(victim, "KILL") shouldBe 0
    // The premise first, so a wrong guess of the pick reads as one: the victim is a worker, never
    // the router's pick (notPicked).
    picked should not be victimNode
    scala.concurrent.Await.result(answer, 120.seconds) shouldBe reference
    val row = awaitNewRow("split", sql, before)
    // Its task fails, or a producer's send to it does, and the run reruns on one node, the
    // coordinator.
    coordinatorOf(row) shouldBe picked
    runMode(row) shouldBe "engine_rerun"
    List(Some("task_failed"), Some("exchange_send_failed")) should contain(reason(row))
    stageNodes(row) should contain(victimNode)
  }

object EngineExecutionE2ESpec:

  /** `quack-on-demand` keys forcing the split: no size or time threshold; a default rate of a
    * million seconds per GiB, so the data's few MiB predict minutes on one node and every
    * distributed plan wins whatever its stage overhead (the data is under the 64 MiB a run must
    * read to teach a rate, so no shape learns a faster one); a gain of 1; small tables under 4 KiB
    * and nothing broadcast past 4 KiB, so joins exchange both sides by key; 64 KiB per hash
    * partition; no cool-down; the health probe every 30 s, so a frozen node stays routable.
    * `planTimeoutMs` and `gateTimeoutMs` are 30 s, which machine load does not reach (the product's
    * defaults are 500 ms and 50 ms; at a load average between 5 and 46 the gate's 50 ms read of the
    * catalog's sizes ran out up to eleven times a run): no test here is about a timeout
    * (`SplitDeciderSpec` and `EngineRunnerSpec` test those), and the writer, the opens and the
    * closes `planTimeoutMs` also bounds (`max(planTimeoutMs, 10 s)`) outlast the few seconds a
    * frozen-node case holds a worker.
    */
  val EngineHocon: String =
    """split {
      |  minBytes = 0
      |  minSeconds = 0
      |  defaultSecPerGib = 1000000
      |  minGain = 1
      |  smallTableBytes = 4096
      |  cooldownMin = 0
      |  planTimeoutMs = 30000
      |  gateTimeoutMs = 30000
      |}
      |engine {
      |  broadcastMaxBytes = 4096
      |  targetPartitionBytes = 65536
      |}
      |healthCheckIntervalSec = 30""".stripMargin

  /** The scale of every DECIMAL the data holds (`facts.d`, `events.amount`) and of their sums and
    * extremes, which keep it. A data change adding a larger scale raises it.
    */
  val DecimalScale = 2

  /** A history search page: the endpoint's largest. */
  val HistoryPage = 500

  /** The most commits the concurrent writer lands: under 49, so a run mixing its snapshots answers
    * a count no snapshot has, and far more than land while the case reads.
    */
  val WriterCommits = 40

  /** Rows in order of a collated key under a LIMIT. */
  val CollatedKeyRows: String =
    "SELECT (CASE WHEN k % 3 = 0 THEN upper(label) ELSE label END) COLLATE nocase AS key, k " +
      "FROM facts WHERE k % 100 = 1 ORDER BY key, k LIMIT 50"

  /** How long `/metrics` shares one scrape (`MetricsEndpoint.Ttl`, 4 s), with a margin: a scrape
    * this long after the last one is taken afresh.
    */
  val ScrapeShared: FiniteDuration = 5.seconds

  /** A cell only a DOUBLE prints: a number with an exponent or more fractional digits than
    * [[DecimalScale]]. An integer prints no point and a DECIMAL exactly its scale's digits.
    */
  def onlyDouble(cell: String): Boolean =
    val point = cell.indexOf('.')
    cell.toDoubleOption.isDefined &&
    (cell.exists(c => c == 'E' || c == 'e') || point >= 0 && cell.length - point - 1 > DecimalScale)

  /** The rows of `bulk` for `k` in [from, to): 90 days, 500 labels, 4 categories, and a pad of 64
    * hexadecimal characters that compresses poorly, so the files hold far more bytes per row than
    * the partial aggregates send.
    */
  def bulkRows(from: Long, to: Long): String =
    "SELECT k, ((k % 997) * 1.25)::DECIMAL(12,2), DATE '2026-01-01' + (k % 90)::INTEGER, " +
      "'l' || (k % 500), 'c' || (k % 4), md5(k::VARCHAR) || md5((k + 1)::VARCHAR) " +
      s"FROM range($from, $to) t(k)"

  /** The rows of `facts` for `k` in [from, to). */
  def factsRows(from: Long, to: Long): String =
    "SELECT k, (k % 5)::INTEGER, (k % 8)::INTEGER, (k % 1000) * 0.5 - 100.25, " +
      "((k % 997) * 1.25)::DECIMAL(12,2), DATE '2026-01-01' + (k % 30)::INTEGER, 'l' || (k % 500), " +
      "CASE WHEN k % 11 = 0 THEN NULL ELSE (k % 13)::INTEGER END, " +
      s"TIMESTAMPTZ '2026-01-01 00:00:00+00' + to_seconds(k) FROM range($from, $to) t(k)"

  /** Rows of `facts` ordered by an ENUM computed from four of its columns: the stage reading them
    * would send the ENUM to the final stage's sort, which the exchange cannot carry, so the
    * decision keeps the statement on one node (`exchange_type`). `ENUM('b', 'a')` orders `b` first,
    * unlike its text.
    */
  val EnumRows: String =
    "SELECT CAST(e AS VARCHAR) AS label, k FROM (SELECT (CASE WHEN label < 'l3' AND v > 0 " +
      "AND d > 10 AND ts > TIMESTAMPTZ '2026-01-01 00:00:00+00' THEN 'a' ELSE 'b' END)::" +
      "ENUM('b', 'a') AS e, k FROM facts WHERE k % 1000 = 3) ORDER BY e, k"

  final case class Case(name: String, sql: String, ordered: Boolean)

  /** Plan E's group-by shapes over `bulk`, 200,000 rows per task on three nodes: DuckDB has no
    * count of their groups (an expression, a text column), so the planner prices each task's
    * partial at its expected rows (`CostModel.partialRows`): `CostModel.AssumedGroups` (100,000)
    * and `CostModel.UnknownGroupsWeight` (1%) of the 100,000 more it reads, and the engine splits
    * them.
    */
  val LargeGroups: List[Case] = List(
    Case(
      "a group by an expression",
      "SELECT k % 7 AS m, count(*), sum(d) FROM bulk GROUP BY k % 7",
      ordered = false
    ),
    Case("text groups", "SELECT label, count(*) FROM bulk GROUP BY label", ordered = false),
    Case(
      "DECIMAL groups",
      "SELECT cat, sum(d), count(*) FROM bulk GROUP BY cat",
      ordered = false
    ),
    Case(
      "groups by month",
      "SELECT date_trunc('month', day) AS m, count(*), sum(d) FROM bulk " +
        "GROUP BY date_trunc('month', day)",
      ordered = false
    )
  )

  /** Plan E's group-by shapes over `facts` and `events`, at most 10,000 rows per task on three
    * nodes: fewer than `CostModel.AssumedGroups`, so each task's partial is priced at the rows it
    * reads, and the planner keeps them on one node (one_node_cheaper).
    */
  val SmallGroups: List[Case] = List(
    Case(
      "a group by an expression",
      "SELECT k % 7 AS m, count(*), sum(d) FROM facts GROUP BY k % 7",
      ordered = false
    ),
    Case("text groups", "SELECT label, count(*) FROM facts GROUP BY label", ordered = false),
    Case(
      "DECIMAL groups",
      "SELECT cat, sum(amount), count(*) FROM events GROUP BY cat",
      ordered = false
    )
  )

  /** Plan E's shapes the engine's planner keeps on one node, on three nodes, as one_node_cheaper,
    * from a gap of plan 2's cost model: a cut whose every file holds NULLs reads every file in the
    * task of the NULL range, so cutting saves nothing.
    */
  val CostGaps: List[Case] = List(
    Case(
      "a nullable cut",
      "SELECT c IS NULL AS missing, count(*), sum(v) FROM nulls GROUP BY c IS NULL",
      ordered = false
    ),
    Case(
      "a nullable cut filtered",
      "SELECT count(*), sum(v) FROM nulls WHERE c IS NULL OR c > 10",
      ordered = true
    )
  )

  /** The correctness corpus plan E split, every case of which the engine splits too (plan E's other
    * shapes are its group-by shapes, which the engine splits over a large table, [[LargeGroups]],
    * and keeps on one node over a small one, [[SmallGroups]], and [[CostGaps]]): every decomposable
    * aggregate (count, count(*), sum, min, max, avg, bool_and, bool_or), with and without GROUP BY,
    * HAVING, ORDER BY, LIMIT and expressions over aggregates, groups on the sort column, rows in
    * order under a LIMIT and rows as they come, each join shape with the small `dim` (inner, left,
    * right with the small table on the left, a semi-join), NULLs in a column, a TIMESTAMPTZ sort
    * column, DATE groups. `facts` holds an inlined row and delete files.
    */
  val Corpus: List[Case] = List(
    Case("a count", "SELECT count(*) FROM facts", ordered = true),
    Case(
      "every aggregate",
      "SELECT sum(v), min(d), max(day), avg(v), count(n), bool_and(v > -200), bool_or(n IS NULL) " +
        "FROM facts",
      ordered = true
    ),
    Case(
      "HAVING and ORDER BY",
      "SELECT g, sum(d) AS s FROM facts GROUP BY g HAVING sum(d) > 1000 ORDER BY g",
      ordered = true
    ),
    Case(
      "expressions over aggregates with a LIMIT",
      "SELECT g, sum(v) / count(*) AS r, max(label) FROM facts GROUP BY g ORDER BY r DESC, g LIMIT 3",
      ordered = true
    ),
    Case(
      "NULLs in a column",
      "SELECT count(n), count(*), sum(n), min(n) FROM facts",
      ordered = true
    ),
    // A LIMIT past the 29 rows: the whole answer, in order, combined under the ORDER BY.
    Case(
      "rows in order",
      "SELECT k, v FROM facts WHERE k % 1000 = 3 ORDER BY k LIMIT 100",
      ordered = true
    ),
    Case("rows with a LIMIT", "SELECT k FROM facts ORDER BY k DESC LIMIT 5", ordered = true),
    Case(
      "a join with a small table",
      "SELECT d.name, count(*), sum(f.d) FROM facts f JOIN dim d ON f.dim_id = d.id GROUP BY d.name",
      ordered = false
    ),
    Case(
      "a left join with a small table",
      "SELECT d.region, count(*), sum(f.d) FROM facts f LEFT JOIN dim d ON f.dim_id = d.id " +
        "GROUP BY d.region",
      ordered = false
    ),
    Case(
      "a right join with the small table on the left",
      "SELECT d.region, count(*), sum(f.d) FROM dim d RIGHT JOIN facts f ON f.dim_id = d.id " +
        "GROUP BY d.region",
      ordered = false
    ),
    Case(
      "a semi-join on a small table",
      "SELECT count(*) FROM facts f WHERE f.dim_id IN (SELECT id FROM dim WHERE region = 'eu')",
      ordered = true
    ),
    Case("a TIMESTAMPTZ cut", "SELECT min(ts), max(ts), count(*) FROM events", ordered = true),
    Case(
      "DATE groups in order",
      "SELECT day, count(*) FROM facts GROUP BY day ORDER BY day",
      ordered = true
    ),
    Case(
      "groups on the cut column",
      "SELECT k, count(*), sum(v) FROM facts WHERE k % 500 = 7 GROUP BY k ORDER BY k",
      ordered = true
    ),
    Case(
      "averages by group in order",
      "SELECT g, avg(d), count(n) FROM facts GROUP BY g ORDER BY g",
      ordered = true
    ),
    Case("rows concatenated", "SELECT k, v FROM facts WHERE k % 1000 = 3", ordered = false)
  )
