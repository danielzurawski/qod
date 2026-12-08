package ai.starlake.quack.split

import ai.starlake.quack.edge.adapter.*
import ai.starlake.quack.edge.authz.{
  NodeKeys,
  NodePrincipal,
  NodeTask,
  PolicyVersions,
  ReadOnlyCatalogs
}
import ai.starlake.quack.ondemand.runtime.{LiveQodNode, QodNodeTestBinary, StubDecideServer}
import ai.starlake.quack.split.engine.PlanFacts
import cats.effect.unsafe.IORuntime
import io.circe.Json
import io.circe.parser.parse
import org.apache.arrow.memory.RootAllocator
import org.scalatest.BeforeAndAfterAll
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.nio.file.{Files, Path}

/** The facts call of the distributed engine (plan 1) end to end on a real qod-node, through the
  * manager's own handle mint and native client: a tenant user's statement under a `facts` handle
  * answers its plan facts, in the format the manager reads (`PlanFacts.Version`), instead of its
  * rows, and the next statement under an ordinary handle runs. Cancelled without a qod-node build.
  */
class PlanFactsLiveSpec extends AnyFlatSpec with Matchers with BeforeAndAfterAll:

  private val allocator         = new RootAllocator()
  private var dir: Path         = null
  private var live: LiveQodNode = null
  private val Alice             =
    NodePrincipal("u-1", "alice", Some("acme"), superuser = false, system = false)

  private val secret = NodeKeys.randomSecret()
  private val decide = StubDecideServer.start(secret)
  private val keys   = new NodeKeys(
    secret,
    decide.url,
    readOnlyCatalogs = ReadOnlyCatalogs.none,
    versions = PolicyVersions.zero
  )

  private val Statement = "SELECT g, sum(v) AS s FROM t WHERE k < 2800 GROUP BY g"

  override def beforeAll(): Unit =
    if QodNodeTestBinary.path.nonEmpty then
      dir = Files.createTempDirectory("qod-plan-facts")
      live = LiveQodNode.start(
        dir,
        """CREATE TABLE t AS SELECT range::INTEGER AS k, (range % 50)::INTEGER AS g, range * 0.5 AS v
          |FROM range(3000);
          |""".stripMargin,
        keys = keys
      )

  override def afterAll(): Unit =
    try
      try if live != null then live.stop()
      finally decide.stop()
      allocator.close()
    finally
      if dir != null then
        val tree = Files.walk(dir)
        try tree.sorted(java.util.Comparator.reverseOrder()).forEach(p => Files.delete(p))
        catch
          case e: Exception =>
            System.err.println(s"[PlanFactsLiveSpec] afterAll: could not fully delete $dir: $e")
        finally tree.close()

  private def node: LiveQodNode =
    assume(live != null, "no qod-node binary (QOD_NODE_BIN or a local build)")
    live

  private def withConnection[A](f: Connection => A): A =
    given IORuntime = IORuntime.global
    val protocol    = new QuackProtocol(
      new QuackProtocol.JdkHttpTransport(java.net.http.HttpClient.newHttpClient()),
      allocator
    )
    val conn = protocol.open(node.endpoint, node.token).unsafeRunSync()
    try f(conn)
    finally conn.close().unsafeRunSync()

  private def rows(conn: Connection, sql: String): Either[String, List[List[String]]] =
    given IORuntime = IORuntime.global
    try
      val reader = conn.execute(sql).unsafeRunSync()
      try
        val root = reader.getVectorSchemaRoot
        val out  = List.newBuilder[List[String]]
        while reader.loadNextBatch() do
          for r <- 0 until root.getRowCount do
            out += (0 until root.getFieldVectors.size).toList.map { c =>
              Option(root.getVector(c).getObject(r)).map(_.toString).getOrElse("")
            }
        Right(out.result())
      finally reader.close(false)
    catch case e: QuackWireError => Left(e.getMessage)

  private def as(
      conn: Connection,
      sql: String,
      task: NodeTask
  ): Either[String, List[List[String]]] =
    rows(conn, keys.prelude(node.node, Alice, task)) shouldBe Right(List(List("true")))
    rows(conn, sql)

  private def facts(conn: Connection, sql: String): Json =
    as(conn, sql, NodeTask.Facts) match
      case Right(List(List(text))) => parse(text).fold(e => fail(s"not JSON: $text ($e)"), identity)
      case other                   => fail(s"a facts call answered $other")

  "a facts call" should "answer plan facts in the manager's format instead of the rows" in {
    val answer = withConnection(conn => facts(conn, Statement))
    answer.hcursor.get[Int]("v") shouldBe Right(PlanFacts.Version)
    answer.hcursor.get[String]("refusal") shouldBe Right("")
    answer.hcursor.get[String]("hash").map(_.matches("[0-9a-f]{64}")) shouldBe Right(true)
    val operators =
      answer.hcursor.downField("operators").as[List[Json]].fold(e => fail(e.toString), identity)
    val gets = operators.filter(_.hcursor.get[String]("type").contains("get"))
    gets.map(_.hcursor.get[String]("table")) shouldBe List(Right("t"))
    gets.head.hcursor.downField("filters").as[List[Json]].map(_.map(_.noSpaces)) shouldBe Right(
      List("""{"column":"k","op":"<","type":"INTEGER","value":"2800"}""")
    )
  }

  it should "answer one VARCHAR column named plan_facts" in {
    given IORuntime = IORuntime.global
    withConnection { conn =>
      rows(conn, keys.prelude(node.node, Alice, NodeTask.Facts)) shouldBe Right(List(List("true")))
      val reader = conn.execute(Statement).unsafeRunSync()
      try
        val fields = reader.getVectorSchemaRoot.getSchema.getFields
        fields.size shouldBe 1
        fields.get(0).getName shouldBe "plan_facts"
        fields.get(0).getType shouldBe org.apache.arrow.vector.types.pojo.ArrowType.Utf8.INSTANCE
      finally reader.close(false)
    }
  }

  it should "answer the same hash for the same statement, and another for another" in {
    val (first, second, other) = withConnection(conn =>
      (
        facts(conn, Statement),
        facts(conn, Statement),
        facts(conn, "SELECT g, min(v) AS mn FROM t WHERE k < 100 GROUP BY g")
      )
    )
    val h1 = first.hcursor.get[String]("hash")
    h1.isRight shouldBe true
    h1 shouldBe second.hcursor.get[String]("hash")
    // A refused answer has no hash, which would differ from any: the other statement is described.
    other.hcursor.get[String]("refusal") shouldBe Right("")
    other.hcursor.get[String]("hash").isRight shouldBe true
    h1 should not be other.hcursor.get[String]("hash")
  }

  it should "be refused when the statement is" in {
    decide.decide =
      (_, d) => if d.noSpaces.contains("\"name\":\"t\"") then Left("no grant on t") else Right(())
    try
      withConnection(conn => as(conn, "SELECT max(v) AS mx FROM t", NodeTask.Facts)) match
        case Left(error)   => error should include("QoD: no grant on t")
        case Right(answer) => fail(s"a refused statement's facts call answered $answer")
    finally decide.decide = (_, _) => Right(())
  }

  it should "answer a refusal for a write, which does not run" in
    withConnection { conn =>
      val answer = facts(conn, "INSERT INTO t VALUES (9999, 1, 1.0)")
      answer.hcursor.get[Int]("v") shouldBe Right(PlanFacts.Version)
      answer.hcursor.get[String]("refusal") shouldBe Right("not_a_lone_select")
      answer.asObject.map(_.size) shouldBe Some(2)
      as(conn, "SELECT count(*) AS c FROM t", NodeTask.Statement) shouldBe Right(List(List("3000")))
    }

  "an ordinary statement after a facts call" should "run" in
    withConnection { conn =>
      facts(conn, Statement)
      as(conn, "SELECT count(*) AS c FROM t", NodeTask.Statement) shouldBe Right(List(List("3000")))
    }
