package ai.starlake.quack.it

import ai.starlake.quack.split.engine.TpchLake
import io.circe.Json
import org.scalatest.BeforeAndAfterAll
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import scala.concurrent.duration.*
import scala.concurrent.{Await, ExecutionContext, Future}
import scala.sys.process.{Process, ProcessLogger}

/** The distributed engine end to end on TPC-H ([[EngineTpchWorld]]: a real manager, a pool `split`
  * of four dual qod-node processes that serve the exchange with `split` on and a pool `one` of one
  * node with it off, both on one DuckLake database), the split forced by configuration
  * ([[EngineTpchWorld.forced]]). Each of the 22 queries answers on `split`, distributed, what it
  * answers on `one`; so does each query a policy reaches, for a user under a row policy on
  * `lineitem` and a mask on `customer`, except q01, whose grouped averages over `lineitem` that
  * user runs on one node (`policy_average`). Then the faults, each ending in a rerun on one node
  * with the right answer and nothing of the run left on any node: every stream between nodes cut,
  * a worker frozen past the run's time (its directive expires), a worker killed while it runs a
  * stage task.
  *
  * Scale factor 1, or `QOD_ENGINE_TPCH_SF`. Linux only (the CI job's platform: four nodes over 1 GB
  * of data are a laptop suite's worth of time); `QOD_ENGINE_TPCH_E2E=1` runs it elsewhere. Every
  * test CANCELS off Linux without that variable and without what [[EngineTpchWorld.missing]] names;
  * a setup step that fails for any other reason FAILS every test.
  */
class EngineTpchE2ESpec extends AnyFlatSpec with Matchers with BeforeAndAfterAll:

  import EngineTpchE2ESpec.*
  import EngineTpchWorld.*

  private val CarolPw = "carol-tpch-e2e-pw-1"

  private lazy val missing: Option[String] =
    if !scala.util.Properties.isLinux && !scala.util.Properties.isWin &&
      !sys.env.get(AnyOs).contains("1")
    then Some(s"Linux, its CI job's platform ($AnyOs=1 runs it elsewhere)")
    else EngineTpchWorld.missing

  private var world: EngineTpchWorld          = null
  private var setupFailure: Option[Throwable] = None

  override def beforeAll(): Unit =
    if missing.isEmpty then
      try
        world = new EngineTpchWorld(
          "tpch_e2e",
          "acmetpchx",
          Ports(21120, 31420, 29520, 21122, 23420, 23439),
          forced(RunTimeoutSec)
        )
        world.boot()
        provisionCarol()
        world.load(Scale)
      catch case t: Throwable => setupFailure = Some(t)

  override def afterAll(): Unit = if world != null then world.stop()

  /** Cancels without the environment, fails every test after a broken setup. */
  override def withFixture(test: NoArgTest): org.scalatest.Outcome =
    missing match
      case Some(m) => org.scalatest.Canceled(s"the TPC-H end to end needs $m")
      case None    =>
        setupFailure match
          case Some(t) => org.scalatest.Failed(s"end-to-end setup failed: $t", t)
          case None    => super.withFixture(test)

  private def obj(fields: (String, Json)*): String = Json.obj(fields*).noSpaces
  private def s(v: String): Json                   = Json.fromString(v)

  /** Carol reads every table under a row policy on `lineitem` (no MAIL shipments) and a mask on
    * `customer.c_name`.
    */
  private def provisionCarol(): Unit =
    val role = world.role("tpch_carol")
    world.stack.post(
      "/api/role/row-policy/create",
      obj(
        "roleId"       -> s(role),
        "name"         -> s("lineitem_no_mail"),
        "catalogName"  -> s(world.lake),
        "schemaName"   -> s("main"),
        "tableName"    -> s("lineitem"),
        "predicateSql" -> s(s"l_shipmode <> '$HiddenMode'")
      )
    )
    world.stack.post(
      "/api/role/column-policy/create",
      obj(
        "roleId"       -> s(role),
        "catalogName"  -> s(world.lake),
        "schemaName"   -> s("main"),
        "tableName"    -> s("customer"),
        "columnName"   -> s("c_name"),
        "action"       -> s("mask"),
        "transformSql" -> s(s"'$Mask'")
      )
    )
    world.user("carol", CarolPw, "tpch_carol")

  private def as(user: String, password: String)(pool: String, sql: String): List[String] =
    world.as(user, password)(pool, sql).fold(err => fail(s"$user on $pool: $sql -> $err"), identity)

  private def alice(pool: String, sql: String): List[String] = as(Reader, ReaderPw)(pool, sql)
  private def carol(pool: String, sql: String): List[String] = as("carol", CarolPw)(pool, sql)

  private def same(split: List[String], one: List[String]): Unit =
    difference(split, one).foreach(d => fail(s"the answers differ: $d"))

  /** Until nothing is held on the nodes of `split`, within 30 s: less than a run's time
    * ([[RunTimeoutSec]]), so a run left open is not yet dropped by its expiry.
    */
  private def nothingHeld(): Unit = world.nothingHeld(30.seconds)

  // ---------- the 22 ----------

  "a split-on pool" should "answer each TPC-H query as one node does, its stages across its nodes" in {
    TpchLake.Queries.foreach { q =>
      withClue(s"$q: ") {
        val sql           = marked(q)
        val (answer, row) = world.recorded("split", sql)(alice("split", sql))
        answer should not be empty
        same(answer, alice("one", sql))
        (runMode(row), reason(row)) shouldBe ("engine", None)
        stages(row).getOrElse(fail("no stage count")) should be >= 2
        stageNodes(row).distinct.size should be >= 2
      }
    }
    // Every run closed what it opened.
    nothingHeld()
  }

  // ---------- policies ----------

  it should "answer a row policy's and a mask's holder as one node does, distributed" in
    PolicyQueries.foreach { (q, masked) =>
      withClue(s"$q: ") {
        val sql           = marked(q)
        val (answer, row) = world.recorded("split", sql)(carol("split", sql))
        same(answer, carol("one", sql))
        (runMode(row), reason(row)) shouldBe ("engine", None)
        // The policies took effect: carol's answer is not alice's.
        answer should not be alice("one", sql)
        masked.foreach(column => all(answer.map(_.split(",", -1)(column))) shouldBe Mask)
      }
    }

  it should "answer a row policy's holder's grouped average on one node, as one node does" in {
    // q01 averages DECIMAL columns of `lineitem` by group, and carol's row policy covers
    // `lineitem`: behind the policy boundary DuckDB cannot prove those columns hold no NULL, so
    // the node may keep an average native that a split rewrites to SUM / COUNT, a different
    // double. The facts call refuses it and the statement runs on one node.
    val sql           = marked("q01")
    val (answer, row) = world.recorded("split", sql)(carol("split", sql))
    same(answer, carol("one", sql))
    (runMode(row), reason(row)) shouldBe ("one_node", Some("policy_average"))
    answer should not be alice("one", sql)
  }

  // ---------- faults (the kill last: it takes a node away) ----------

  /** The qod-node process of `nodeId` (its argv names it; the wrapper's does not). */
  private def pidOf(nodeId: String): Long =
    Process(Seq("pgrep", "-f", "--", s"--node-id $nodeId --parent-pid")).!!.trim.linesIterator
      .next()
      .toLong

  private def signal(pid: Long, sig: String): Int =
    Process(Seq("kill", s"-$sig", pid.toString)).!(ProcessLogger(_ => ()))

  /** The routable nodes of `split` with the load the router picks by, as the pool's status lists
    * them: (`inFlight`, `avgDurationMs`).
    */
  private def splitLoads(): List[(String, (Int, Double))] =
    world.stack
      .get(s"/api/pool/${world.tenant}/${world.lake}/split/status")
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

  /** The node the router picked for `sql` on `pool`, once the statement is active there: the active
    * statements name it from the pick on.
    */
  private def awaitActive(pool: String, sql: String): String =
    val mark = sql.linesIterator.next()
    world.stack.await(s"$mark active on $pool", 60.seconds) {
      world.stack
        .get("/api/node/active-statements")
        .hcursor
        .downField("statements")
        .as[List[Json]]
        .getOrElse(Nil)
        .map(_.hcursor)
        .collectFirst {
          case a
              if a.get[String]("tenant").contains(world.tenant) &&
                a.get[String]("pool").contains(pool) &&
                a.get[String]("sql").exists(_.linesIterator.nextOption().contains(mark)) =>
            a.get[String]("nodeId").getOrElse("")
        }
    }

  /** A node of `split` that runs a stage task of the next statement and is not its coordinator. The
    * coordinator is the router's pick (the routable node of least `inFlight`, then least latency),
    * so a node whose load is strictly above the least is never it. A run of [[Warm]] first books a
    * latency on the four nodes (its four leaf tasks, one each); while every load is equal, it runs
    * again.
    */
  private def notPicked(): String =
    val order = Ordering.Tuple2(using Ordering.Int, Ordering.Double.TotalOrdering)
    @scala.annotation.tailrec
    def choose(left: Int): String =
      val (_, row) = world.recorded("split", Warm)(alice("split", Warm))
      val ran      = stageNodes(row).distinct
      val loads    = splitLoads()
      withClue(s"the routable nodes $loads, the nodes of the run $ran: ") {
        ran.toSet shouldBe loads.map(_._1).toSet
      }
      val least = loads.map(_._2).min(using order)
      loads.filter(l => order.gt(l._2, least)).maxByOption(_._2)(using order) match
        case Some((node, _))  => node
        case None if left > 1 => choose(left - 1)
        case None             => fail(s"every node of split under one load after five runs: $loads")
    choose(5)

  "a run whose streams are all cut" should "rerun on one node and leave nothing on any node" in {
    val sql       = marked("q03", "cut")
    val reference = alice("one", sql)
    val before    = world.history("split", sql).size
    val relays    = world.relays
    val cutBefore = relays.all.map(_.cuts.get()).sum
    // Every node of split serves its exchange behind a relay.
    world.nodesOf("split").foreach(n => withClue(n.nodeId)(relays.of(n.nodeId) should not be empty))
    relays.all.foreach(_.cutAfter(0))
    val answer =
      try alice("split", sql)
      finally relays.all.foreach(_.disarm())
    same(answer, reference)
    val row = world.awaitNewRow("split", sql, before)
    runMode(row) shouldBe "engine_rerun"
    List(Some("exchange_send_failed"), Some("task_failed")) should contain(reason(row))
    relays.all.map(_.cuts.get()).sum should be > cutBefore
    nothingHeld()
    // The pool is whole again: the next run is distributed.
    val (again, next) = world.recorded("split", sql)(alice("split", sql))
    same(again, reference)
    (runMode(next), reason(next)) shouldBe ("engine", None)
  }

  "a run whose directive expires" should "rerun on one node and leave nothing on any node" in {
    val sql        = marked("q01", "expired")
    val reference  = alice("one", sql)
    val frozenNode = notPicked()
    val frozen     = pidOf(frozenNode)
    val before     = world.history("split", sql).size
    signal(frozen, "STOP") shouldBe 0
    try
      given ExecutionContext = ExecutionContext.global
      val answer             = Future(alice("split", sql))
      // The frozen worker holds its leaf task past the run's time, so every text the run signed
      // (its directives, its credentials) has expired when it resumes.
      Thread.sleep((RunTimeoutSec + 5) * 1000L)
      signal(frozen, "CONT") shouldBe 0
      same(Await.result(answer, 180.seconds), reference)
      val row = world.awaitNewRow("split", sql, before)
      coordinatorOf(row) should not be frozenNode
      (runMode(row), reason(row)) shouldBe ("engine_rerun", Some("run_timeout"))
      stageNodes(row) should contain(frozenNode)
      nothingHeld()
    finally signal(frozen, "CONT")
  }

  "a node killed while it runs a stage task" should "cost a rerun on one node and leave nothing on any node" in {
    val sql        = marked("q01", "killed")
    val reference  = alice("one", sql)
    val victimNode = notPicked()
    val victim     = pidOf(victimNode)
    val before     = world.history("split", sql).size
    signal(victim, "STOP") shouldBe 0
    given ExecutionContext = ExecutionContext.global
    val answer             = Future(alice("split", sql))
    // The kill lands once the router picked the statement's node, never before: on a loaded machine
    // a fixed second from the start does not order them (at a load average near 24 the statement's
    // node was the victim). The second after the pick lets the run hand the victim its task.
    val picked =
      try awaitActive("split", sql)
      finally
        Thread.sleep(1000)
        signal(victim, "KILL") shouldBe 0
    // The premise first, so a wrong guess of the pick reads as one.
    picked should not be victimNode
    same(Await.result(answer, 120.seconds), reference)
    val row = world.awaitNewRow("split", sql, before)
    // The run reruns on the statement's own node.
    coordinatorOf(row) shouldBe picked
    runMode(row) shouldBe "engine_rerun"
    List(Some("task_failed"), Some("exchange_send_failed")) should contain(reason(row))
    stageNodes(row) should contain(victimNode)
    // The pool starts a node in the victim's slot (under its id); the four answer, holding nothing.
    nothingHeld()
    pidOf(victimNode) should not be victim
  }

object EngineTpchE2ESpec:

  /** Runs the spec off Linux. */
  val AnyOs = "QOD_ENGINE_TPCH_E2E"

  /** The scale factor: 1, or `QOD_ENGINE_TPCH_SF`. */
  val Scale: Double = sys.env.get("QOD_ENGINE_TPCH_SF").map(_.toDouble).getOrElse(1.0)

  /** How long a distributed run may take before it reruns on one node. */
  val RunTimeoutSec = 60

  /** The query that books a latency on each node of `split`: q01, whose four leaf tasks take one
    * node each.
    */
  val Warm: String = EngineTpchWorld.marked("q01", "warm")

  /** The ship mode carol's row policy hides. */
  val HiddenMode = "MAIL"

  /** What carol reads of `customer.c_name`. */
  val Mask = "***"

  /** The queries the policies reach that run distributed, each with the column of its answer that
    * carries `customer.c_name` (masked), if any: q12 meets the row policy only (it counts MAIL and
    * SHIP lines), q10 and q18 also show customers' names. q01, which the row policy reaches too,
    * runs on one node (its grouped averages).
    */
  val PolicyQueries: List[(String, Option[Int])] =
    List("q12" -> None, "q10" -> Some(1), "q18" -> Some(0))
