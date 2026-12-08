package ai.starlake.quack.edge.adapter

import ai.starlake.quack.edge.authz.{NodeHandles, NodeKeys, NodePrincipal, NodeTask}
import ai.starlake.quack.model.{PoolKey, Role, RunningNode}
import cats.effect.IO
import cats.effect.unsafe.implicits.global
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.time.Instant
import scala.concurrent.duration.*

/** The engine's reads of its own answers: the cells of the writer's, a producer's and an exchange
  * call's rows, and the adapter's two calls that carry them (`systemRows`, `factsCall`).
  */
class EngineRowsSpec extends AnyFlatSpec with Matchers:

  "EngineRows.read" should "read integers of any signed width, text and NULL, row by row" in {
    val reader = TestArrow.readerFor(
      "SELECT * FROM (VALUES (CAST(1 AS BIGINT), CAST(2 AS INTEGER), 'a', NULL::VARCHAR), " +
        "(CAST(-3 AS BIGINT), CAST(4 AS INTEGER), 'b', 'c')) t(a, b, c, d)"
    )
    try
      EngineRows.read(reader) shouldBe Right(
        List(
          List(EngineCell.Num(1L), EngineCell.Num(2L), EngineCell.Text("a"), EngineCell.Null),
          List(EngineCell.Num(-3L), EngineCell.Num(4L), EngineCell.Text("b"), EngineCell.Text("c"))
        )
      )
    finally reader.close()
  }

  it should "name any other type, and refuse an answer past MaxRows" in {
    val other = TestArrow.readerFor("SELECT 1.5::DOUBLE AS x")
    try EngineRows.read(other) shouldBe Right(List(List(EngineCell.Other("FloatingPoint(DOUBLE)"))))
    finally other.close()
    val many = TestArrow.readerFor(s"SELECT * FROM range(${EngineRows.MaxRows + 1})")
    try EngineRows.read(many).isLeft shouldBe true
    finally many.close()
  }

  private val keys = NodeKeys.ephemeral()
  private val node = RunningNode(
    "quack--acme--lake--bi--0",
    PoolKey("acme", "acme_lake", "bi"),
    Role.Dual,
    "127.0.0.1",
    21900,
    "tok",
    None,
    None,
    Instant.EPOCH
  )
  private val Prefix = "CALL system.main.qod_session('"

  private def taskOf(prelude: String): Option[(NodeTask, Boolean)] =
    NodeHandles
      .verify(
        prelude.stripPrefix(Prefix).stripSuffix("')"),
        keys.key(node.nodeId),
        node.nodeId,
        System.currentTimeMillis()
      )
      .toOption
      .map(h => (h.task, h.principal.system))

  private final class Stub(answer: IO[QuackResponse])
      extends QuackHttpClient(TestArrow.sharedAllocator):
    @volatile var sent: List[(String, Option[(NodeTask, Boolean)])] = Nil
    override def queryPlan(
        endpoint: String,
        token: String,
        setup: List[(String, () => String)],
        sql: String,
        authorize: () => String,
        within: FiniteDuration
    ): IO[QuackResponse] =
      IO {
        sent = setup.map((s, mint) => s -> taskOf(mint())) :+ (sql -> taskOf(authorize()))
      } *> answer

  private def rows(sql: String): IO[QuackResponse] = IO {
    val reader = TestArrow.readerFor(sql)
    QuackResponse.Ok(reader, 3L, () => reader.close())
  }

  private def adapter(stub: Stub) = new QuackHttpAdapter(stub, new NodeLoadTracker, keys)

  "systemRows" should "answer every row, the USE and the statement under system handles" in {
    val stub = new Stub(rows("SELECT 0::BIGINT AS stage, 0::BIGINT AS task, 'SELECT 1' AS sql"))
    adapter(stub)
      .systemRows(node, Some("USE lake.main"), "SELECT 1", 5.seconds, _ => ())
      .unsafeRunSync() shouldBe SystemRows.Answered(
      List(List(EngineCell.Num(0L), EngineCell.Num(0L), EngineCell.Text("SELECT 1")))
    )
    stub.sent shouldBe List(
      "USE lake.main" -> Some((NodeTask.Statement, true)),
      "SELECT 1"      -> Some((NodeTask.Statement, true))
    )
  }

  it should "answer the node's refusal with its text, and any other failure as Failed" in {
    def answered(r: IO[QuackResponse]) =
      adapter(new Stub(r)).systemRows(node, None, "SELECT 1", 5.seconds, _ => ()).unsafeRunSync()
    answered(IO.pure(QuackResponse.Failed(QuackError.Permanent("QoD: plan_drift"), 1L))) shouldBe
      SystemRows.Refused("QoD: plan_drift")
    answered(IO.pure(QuackResponse.Failed(QuackError.Transient("down"), 1L))) shouldBe
      SystemRows.Failed
    answered(IO.raiseError(new RuntimeException("boom"))) shouldBe SystemRows.Failed
    answered(rows(s"SELECT * FROM range(${EngineRows.MaxRows + 1})")) shouldBe SystemRows.Failed
  }

  "factsCall" should "send the statement under a facts handle of the caller, the USE under a statement handle" in {
    val alice = NodePrincipal("u-1", "alice", Some("acme"), superuser = false, system = false)
    val stub  = new Stub(rows("""SELECT '{"v":2}' AS facts"""))
    adapter(stub)
      .factsCall(node, Some("USE lake.main"), "SELECT 2", alice, 5.seconds, _ => ())
      .unsafeRunSync() shouldBe PlanningAnswer.Answered("""{"v":2}""")
    stub.sent shouldBe List(
      "USE lake.main" -> Some((NodeTask.Statement, false)),
      "SELECT 2"      -> Some((NodeTask.Facts, false))
    )
  }
