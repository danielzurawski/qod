package ai.starlake.quack.split.engine

import ai.starlake.quack.edge.adapter.*
import ai.starlake.quack.edge.authz.{
  ExchangeCompression,
  NodeKeys,
  NodePrincipal,
  PolicyVersions,
  ReadOnlyCatalogs,
  StageClock
}
import ai.starlake.quack.edge.quack.QuackEngineNodes
import ai.starlake.quack.model.SqlLiterals
import ai.starlake.quack.ondemand.runtime.{LiveQodNode, QodNodeTestBinary, StubDecideServer}
import ai.starlake.quack.split.{SplitDecider, SplitRun}
import cats.effect.unsafe.implicits.global
import io.circe.Json
import io.circe.parser.parse
import org.apache.arrow.memory.RootAllocator
import org.scalatest.BeforeAndAfterAll
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.nio.file.{Files, Path}
import scala.concurrent.duration.*

/** A run's node side end to end on two real qod-nodes that exchange (plan 4's Flight exchange): a
  * tenant user's facts call, the planner over a stand-in catalog, the writer, each receiving node
  * opened with its signed directive, every producer task run as the user under its stage directive
  * through [[QuackEngineNodes]], the final stage under its own, and the exchanges closed. The
  * answer equals the statement's on one node. Cancelled without a qod-node build that serves the
  * exchange.
  */
class EngineExchangeLiveSpec extends AnyFlatSpec with Matchers with BeforeAndAfterAll:

  private val allocator = new RootAllocator()
  private var dir: Path = null
  private var nodes     = Vector.empty[LiveQodNode]
  private var exchange  = Vector.empty[Int]
  private val Alice     =
    NodePrincipal("u-1", "alice", Some("acme"), superuser = false, system = false)

  private val secret = NodeKeys.randomSecret()
  private val decide = StubDecideServer.start(secret)
  private val keys   = new NodeKeys(
    secret,
    decide.url,
    readOnlyCatalogs = ReadOnlyCatalogs.none,
    versions = PolicyVersions.zero
  )

  private val Init =
    """CREATE TABLE t AS SELECT range::BIGINT AS k, (range % 50)::BIGINT AS g, range * 0.5 AS v
      |FROM range(30000);
      |""".stripMargin

  private val Statement = "SELECT g, sum(v) AS s, count(*) AS c FROM t GROUP BY g ORDER BY g"

  override def beforeAll(): Unit =
    if QodNodeTestBinary.path.nonEmpty && LiveQodNode.servesExchange then
      dir = Files.createTempDirectory("qod-engine-exchange")
      exchange = Vector.fill(2)(LiveQodNode.freePort())
      nodes = exchange.zipWithIndex.map((port, i) =>
        LiveQodNode.start(
          dir,
          Init,
          nodeId = s"quack--test--test-db--test--$i",
          keys = keys,
          exchangePort = Some(port)
        )
      )

  override def afterAll(): Unit =
    try
      try nodes.foreach(_.stop())
      finally decide.stop()
      allocator.close()
    finally
      if dir != null then
        val tree = Files.walk(dir)
        try tree.sorted(java.util.Comparator.reverseOrder()).forEach(p => Files.delete(p))
        catch case e: Exception => System.err.println(s"[EngineExchangeLiveSpec] $dir: $e")
        finally tree.close()

  private def live: Vector[LiveQodNode] =
    assume(nodes.nonEmpty, "no qod-node build that serves the exchange")
    nodes

  private lazy val client  = new QuackHttpClient(allocator)
  private lazy val adapter = new QuackHttpAdapter(client, new NodeLoadTracker, keys)
  private lazy val engine  = new QuackEngineNodes(
    new NodeLoadTracker,
    (n, p) => adapter.authorizer(n, p),
    adapter.systemRows,
    QuackTransport.deferred(
      new QuackProtocol.JdkHttpTransport(
        java.net.http.HttpClient
          .newBuilder()
          .version(java.net.http.HttpClient.Version.HTTP_1_1)
          .build()
      )
    ),
    _ => true,
    30,
    allocator,
    SplitDecider.FailureLog.default
  )

  /** The facts as the planner reads a DuckLake table's: the get a DuckLake one, its estimate as if
    * at a hundred times the rows, so the stand-in catalog's sizes and the facts agree.
    */
  private def asDuckLake(text: String): Either[String, FactsAnswer] =
    val doc    = parse(text).fold(e => throw e, identity)
    val scaled = doc.hcursor
      .downField("operators")
      .withFocus(_.mapArray(_.map { op =>
        val c = op.hcursor
        val e = c.get[Long]("estimate").fold(e => throw e, identity)
        val o = op.deepMerge(Json.obj("estimate" -> Json.fromLong(e * 100L)))
        if c.get[String]("type").toOption.contains("get") then
          o.deepMerge(Json.obj("kind" -> Json.fromString("ducklake")))
        else o
      }))
      .top
      .get
    PlanFacts.read(scaled)

  private val Catalog = new FakeCatalog(
    List(
      FakeCatalog.Table(
        "t",
        3000000L,
        8,
        256L * 1024 * 1024,
        List("k" -> "int64", "g" -> "int64", "v" -> "decimal(18,1)"),
        Some("k"),
        30000L
      )
    )
  )

  /** A statement written for a run on the two nodes, its receivers open: what each case runs. */
  private final case class Prepared(
      facts: PlanFacts,
      graph: StageGraph,
      run: String,
      tasks: Vector[Vector[String]],
      schedule: Schedule,
      directives: Directives
  ):
    /** The bytes the producer tasks [[produce]] ran said they put on the wire. */
    var wire: Long = 0L

    /** Every producer task run, in the order [[RunState]] hands them out, the two nodes asked in
      * turn (so both run tasks any node may run), or the first end.
      */
    def produce(): Either[String, RunState] =
      var state               = RunState.start(schedule)
      var end: Option[String] = None
      var turn                = 0
      while end.isEmpty && state.remaining > 0 do
        val (s, t, n) = (0 until 2).iterator
          .map(i => (turn + i) % 2)
          .flatMap(n => state.next(n).map((s, t) => (s, t, n)))
          .nextOption()
          .getOrElse(fail("nothing ready"))
        turn += 1
        val directive = directives.task(s, t, n, state.start(s, t, n))
        engine.task(live(n).node, Alice.forStage(directive), tasks(s)(t)).unsafeRunSync() match
          case TaskAnswer.Sent(rows) =>
            wire += rows.map(_.wire).sum
            state = state.start(s, t, n).finish(s, t, n, rows).fold(e => fail(e), identity)
          case TaskAnswer.Ended(reason) => end = Some(reason)
          case TaskAnswer.Interrupted   => end = Some("interrupted")
      end.toLeft(state)

    def close(): Unit =
      live.foreach { n =>
        engine
          .system(
            n.node,
            None,
            s"SELECT * FROM system.main.qod_exchange_close(${SqlLiterals.duckdbLiteral(run)})",
            30.seconds
          )
          .unsafeRunSync() shouldBe a[SystemRows.Answered]
      }

  /** `ports` are the exchange ports the run names, the nodes' own unless a case says otherwise. */
  private def prepared(statement: String, ports: Vector[Int] = exchange): Prepared =
    val coordinator = live.head
    val text        = adapter
      .factsCall(coordinator.node, Some("USE memory.main"), statement, Alice, 30.seconds, _ => ())
      .unsafeRunSync() match
      case PlanningAnswer.Answered(t) => t
      case other                      => fail(s"no facts: $other")
    val facts = PlanFacts.read(text) match
      case Right(FactsAnswer.Described(f)) => f
      case other                           => fail(s"facts: $other")
    val graph = EnginePlanner
      .plan(asDuckLake(text), Catalog, "memory", 1L, 2, EngineSettings.Default, CostModel(2.5))
      .outcome
      .fold(r => fail(s"no plan: $r"), _.graph)
    val run   = SplitRun.newRunId()
    val spec  = PlanWrite.spec(statement, None, facts, graph, run).get
    val tasks = engine
      .system(coordinator.node, Some("USE memory.main"), spec.call, 30.seconds)
      .unsafeRunSync() match
      case SystemRows.Answered(rows) => PlanWrite.tasks(rows, graph).fold(e => fail(e), identity)
      case other                     => fail(s"writer: $other")
    val schedule = Schedule(graph, 2)
    val runNodes =
      live.zip(ports).map((n, p) => RunNode(n.nodeId, RunNode.address("127.0.0.1", p)))
    val clock      = facts.clock.get
    val directives = new Directives(
      schedule,
      runNodes,
      run,
      StageClock(clock.start, clock.timeZone, clock.calendar),
      System.currentTimeMillis() + 300000L,
      ExchangeSigner.of(keys),
      ExchangeCompression.Lz4
    )
    directives.receiving.foreach { n =>
      val sql = "SELECT * FROM system.main.qod_exchange_open(" +
        SqlLiterals.duckdbLiteral(directives.open(n).get) + ")"
      engine.system(live(n).node, None, sql, 30.seconds).unsafeRunSync() shouldBe a[
        SystemRows.Answered
      ]
    }
    Prepared(facts, graph, run, tasks, schedule, directives)

  "an engine run on two nodes" should "answer what the statement answers on one node" in {
    val p = prepared(Statement)
    p.graph.stages.size should be > 1
    val state  = p.produce().fold(r => fail(s"a producer ended: $r"), identity)
    val last   = p.graph.finalStage
    val answer = live.head.query(
      client,
      p.tasks(last)(0),
      Alice.forStage(p.directives.task(last, 0, 0, state))
    )
    answer shouldBe live.head.query(client, Statement, Alice)
    answer.map(_.size) shouldBe Right(50)
    state.bytes should be > 0L
    // Each node sends the other its partitions, compressed.
    p.wire should be > 0L
    p.close()
  }

  it should "end with task_refused when the node refuses the caller's task" in {
    val p = prepared("SELECT g, max(v) AS m FROM t GROUP BY g")
    decide.decide =
      (_, d) => if d.noSpaces.contains("\"name\":\"t\"") then Left("no grant on t") else Right(())
    try p.produce() shouldBe Left(EngineReasons.TaskRefused)
    finally
      decide.decide = (_, _) => Right(())
      p.close()
  }

  it should "end with exchange_send_failed when a receiver's exchange port does not answer" in {
    // The manager derives a node's exchange port (its node port plus one) and never proves it: a
    // node whose port serves nothing (an older fleet server, a neighbour's port on the local
    // runtime) fails the sends to it, which ends the run, never a hang. Node 0 owns the gathered
    // partition (`Schedule.owner`), so node 1's sends go to the port named for node 0.
    val p = prepared(
      "SELECT g, avg(v) AS a FROM t GROUP BY g",
      Vector(LiveQodNode.freePort(), exchange(1))
    )
    try p.produce() shouldBe Left(EngineReasons.ExchangeSendFailed)
    finally p.close()
  }

  it should "end with exchange_incomplete when a reader is told of more rows than arrived" in {
    val p                  = prepared("SELECT g, min(v) AS m FROM t GROUP BY g")
    val state              = p.produce().fold(r => fail(s"a producer ended: $r"), identity)
    val last               = p.graph.finalStage
    val (e, part, senders) = state.reads(last, 0).head
    val (m, rows)          = senders.head
    val told               = state.copy(sent = state.sent.updated((e, part, m), rows + 1))
    live.head.query(
      client,
      p.tasks(last)(0),
      Alice.forStage(p.directives.task(last, 0, 0, told))
    ) match
      case Left(message) => EngineReasons.ofTask(message) shouldBe EngineReasons.ExchangeIncomplete
      case Right(rows)   => fail(s"answered $rows")
    p.close()
  }

  it should "end with exchange_incomplete when one node's rows are counted under another" in {
    val p                  = prepared("SELECT g, min(v) AS m FROM t GROUP BY g")
    val state              = p.produce().fold(r => fail(s"a producer ended: $r"), identity)
    val last               = p.graph.finalStage
    val (e, part, senders) = state.reads(last, 0).head
    // Both nodes sent the final stage rows: one row moved from the count of the node that sent more
    // to the other's leaves the total right, which plan 3's single count could not tell.
    senders.map(_._1) shouldBe List(0, 1)
    val (from, to) = if senders(0)._2 >= senders(1)._2 then (0, 1) else (1, 0)
    val moved      = state.sent
      .updated((e, part, from), senders(from)._2 - 1)
      .updated((e, part, to), senders(to)._2 + 1)
    live.head.query(
      client,
      p.tasks(last)(0),
      Alice.forStage(p.directives.task(last, 0, 0, state.copy(sent = moved)))
    ) match
      case Left(message) => EngineReasons.ofTask(message) shouldBe EngineReasons.ExchangeIncomplete
      case Right(rows)   => fail(s"answered $rows")
    p.close()
  }

  it should "have a node interrupt a statement at once when the final stage's interrupt completes" in {
    // What a run's deadline or a kill relies on: the manager's CANCEL_REQUEST on the statement's
    // own connection stops it on the node while its PREPARE waits, which then answers DuckDB's
    // interrupt (the statement below would otherwise run for hours).
    val node = live.head
    // A first connection pays for the node's start: the interrupt must come once the statement is
    // out, or the call rightly sends nothing.
    node.query(client, "SELECT 1") shouldBe Right(List("1"))
    val stop    = cats.effect.Deferred.unsafe[cats.effect.IO, Unit]
    val stopped = new java.util.concurrent.atomic.AtomicLong(0L)
    // No statistic proves the filter empty, so the node reads every row before it answers.
    val long = "SELECT count(*) FROM range(10000000000000) r(i) WHERE hash(i) = 42"
    val out  =
      (cats.effect.IO.sleep(1500.millis) *> cats.effect.IO(stopped.set(System.nanoTime())) *>
        stop.complete(())).background
        .surround(
          client.queryInterruptible(node.endpoint, node.token, long, node.authorize(), stop)
        )
        .timeout(60.seconds)
        .unsafeRunSync()
    val answeredAfter = (System.nanoTime() - stopped.get).nanos
    out match
      case QuackResponse.Failed(QuackError.Permanent(message), _) =>
        EngineReasons.interrupted(message) shouldBe true
      case ok: QuackResponse.Ok =>
        ok.close()
        fail(s"answered in ${ok.latencyMs} ms, not interrupted")
      case other => fail(s"not interrupted: $other")
    stopped.get should be > 0L
    answeredAfter should be < 5.seconds
    // The node still serves: the connection was the statement's alone.
    node.query(client, "SELECT 42") shouldBe Right(List("42"))
  }
