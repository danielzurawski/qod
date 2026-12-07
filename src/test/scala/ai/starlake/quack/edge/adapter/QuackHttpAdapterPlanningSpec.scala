package ai.starlake.quack.edge.adapter

import ai.starlake.quack.edge.authz.{NodeHandles, NodeKeys, NodePrincipal, NodeTask}
import ai.starlake.quack.model.{PoolKey, Role, RunningNode}
import cats.effect.{Deferred, IO}
import cats.effect.unsafe.implicits.global
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.time.Instant
import scala.concurrent.duration.*

/** [[QuackHttpAdapter.factsCall]] over a stubbed client: which handles it mints, how it reads each
  * answer, and its bound.
  */
class QuackHttpAdapterPlanningSpec extends AnyFlatSpec with Matchers:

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

  /** The task of the handle a prelude carries, as the node reads it. */
  private def taskOf(prelude: String): Option[NodeTask] =
    Option
      .when(prelude.startsWith(Prefix) && prelude.endsWith("')"))(
        prelude.stripPrefix(Prefix).stripSuffix("')")
      )
      .flatMap(h =>
        NodeHandles
          .verify(h, keys.key(node.nodeId), node.nodeId, System.currentTimeMillis())
          .toOption
      )
      .map(_.task)

  private final class Stub(answer: IO[QuackResponse])
      extends QuackHttpClient(TestArrow.sharedAllocator):
    @volatile var sentSetup: List[(String, Option[NodeTask])]  = Nil
    @volatile var sentPlan: Option[(String, Option[NodeTask])] = None
    override def queryPlan(
        endpoint: String,
        token: String,
        setup: List[(String, () => String)],
        sql: String,
        authorize: () => String,
        within: FiniteDuration
    ): IO[QuackResponse] =
      IO {
        sentSetup = setup.map((statement, mint) => statement -> taskOf(mint()))
        sentPlan = Some(sql -> taskOf(authorize()))
      } *> answer

  private def rows(sql: String): IO[QuackResponse] = IO {
    val reader = TestArrow.readerFor(sql)
    QuackResponse.Ok(reader, 3L, () => reader.close())
  }

  private def call(
      stub: Stub,
      use: Option[String] = Some("USE lake.main"),
      within: FiniteDuration = 5.seconds,
      onFailure: Throwable => Unit = _ => ()
  ): PlanningAnswer =
    new QuackHttpAdapter(stub, new NodeLoadTracker, keys)
      .factsCall(node, use, "SELECT 1", NodePrincipal.System, within, onFailure)
      .unsafeRunSync()

  "factsCall" should "answer the facts, the USE under a statement handle and the statement under a facts handle" in {
    val stub = new Stub(rows("""SELECT '{"v":1}' AS plan"""))
    call(stub) shouldBe PlanningAnswer.Answered("""{"v":1}""")
    stub.sentSetup shouldBe List("USE lake.main" -> Some(NodeTask.Statement))
    stub.sentPlan shouldBe Some("SELECT 1" -> Some(NodeTask.Facts))
  }

  it should "send no setup for a pool with no session path" in {
    val stub = new Stub(rows("""SELECT '{"v":1}' AS plan"""))
    call(stub, use = None) shouldBe PlanningAnswer.Answered("""{"v":1}""")
    stub.sentSetup shouldBe Nil
  }

  it should "read the node's refusal as Refused and any other failure as Failed" in {
    call(
      new Stub(IO.pure(QuackResponse.Failed(QuackError.Permanent("Permission Error: QoD: no"), 1L)))
    ) shouldBe
      PlanningAnswer.Refused
    call(new Stub(IO.pure(QuackResponse.Failed(QuackError.Transient("down"), 1L)))) shouldBe
      PlanningAnswer.Failed
    call(new Stub(IO.raiseError(new RuntimeException("boom")))) shouldBe PlanningAnswer.Failed
  }

  it should "read an answer that is not one cell as Failed" in {
    call(new Stub(rows("SELECT 1 AS a, 2 AS b"))) shouldBe PlanningAnswer.Failed
    call(new Stub(rows("SELECT 'x' AS plan WHERE false"))) shouldBe PlanningAnswer.Failed
  }

  it should "hand an exception of the call to onFailure and answer Failed, even when onFailure throws" in {
    val boom                  = new RuntimeException("boom")
    var seen: List[Throwable] = Nil
    call(new Stub(IO.raiseError(boom)), onFailure = e => seen = e :: seen) shouldBe
      PlanningAnswer.Failed
    seen shouldBe List(boom)
    call(
      new Stub(IO.raiseError(boom)),
      onFailure = _ => throw new IllegalStateException("callback")
    ) shouldBe PlanningAnswer.Failed
  }

  /** A stub whose call is up: `started` completes once it has gone through the setup, and
    * `cancelled` once the call is cancelled.
    */
  private def hanging(started: Deferred[IO, Unit], cancelled: Deferred[IO, Unit]): Stub =
    new Stub(
      (started.complete(()) >> IO.never[QuackResponse]).onCancel(cancelled.complete(()).void)
    )

  it should "give up past its bound, cancelling the call" in {
    val start   = System.nanoTime()
    val program = for
      started   <- Deferred[IO, Unit]
      cancelled <- Deferred[IO, Unit]
      answer    <- new QuackHttpAdapter(hanging(started, cancelled), new NodeLoadTracker, keys)
        .factsCall(
          node,
          Some("USE lake.main"),
          "SELECT 1",
          NodePrincipal.System,
          500.millis,
          _ => ()
        )
      up   <- started.tryGet
      seen <- if up.isEmpty then IO.pure(Right(())) else cancelled.get.timeout(2.seconds).attempt
    yield (answer, seen)
    val (answer, seen) = program.unsafeRunSync()
    answer shouldBe PlanningAnswer.TimedOut
    seen shouldBe Right(())
    (System.nanoTime() - start).nanos should be < 5.seconds
  }

  it should "cancel the call when its caller is cancelled" in {
    val program = for
      started   <- Deferred[IO, Unit]
      cancelled <- Deferred[IO, Unit]
      fiber     <- new QuackHttpAdapter(hanging(started, cancelled), new NodeLoadTracker, keys)
        .factsCall(
          node,
          Some("USE lake.main"),
          "SELECT 1",
          NodePrincipal.System,
          5.seconds,
          _ => ()
        )
        .start
      _       <- started.get.timeout(5.seconds)
      _       <- fiber.cancel
      seen    <- cancelled.get.timeout(2.seconds).attempt
      outcome <- fiber.join
    yield (outcome, seen)
    val (outcome, seen) = program.unsafeRunSync()
    outcome.isCanceled shouldBe true
    seen shouldBe Right(())
  }

  "book" should "refuse a slot taken on another node" in {
    val tracker = new NodeLoadTracker
    val adapter = new QuackHttpAdapter(new Stub(IO.never), tracker, keys)
    val other   = tracker.tryReserve("another").getOrElse(fail("refused"))
    an[IllegalArgumentException] should be thrownBy
      adapter.book(node, other, NodeOutcome.Ok((), 1L, () => ()))
  }

  "book" should "release a statement's slot with its outcome once, with the health rules of a call it admitted" in {
    val tracker = new NodeLoadTracker
    val adapter = new QuackHttpAdapter(new Stub(IO.never), tracker, keys)
    val id      = node.nodeId
    val ok      = tracker.tryReserve(id).getOrElse(fail("refused"))
    adapter.book(node, ok, NodeOutcome.Ok((), 40L, () => ()))
    adapter.book(node, ok, NodeOutcome.Ok((), 40L, () => ()))
    tracker.snapshot(id).inFlight shouldBe 0
    tracker.snapshot(id).totalServed shouldBe 1L
    tracker.snapshot(id).healthy shouldBe true
    val lost = tracker.tryReserve(id).getOrElse(fail("refused"))
    adapter.book(node, lost, NodeOutcome.Transient("connection refused", 3L, notSent = true))
    tracker.snapshot(id).healthy shouldBe false
    tracker.snapshot(id).totalServed shouldBe 2L
    tracker.setHealthy(id, true)
    val drained = tracker.tryReserve(id).getOrElse(fail("refused"))
    adapter.book(
      node,
      drained,
      NodeOutcome.Transient(QuackHttpAdapter.draining(id), 0L, notSent = true)
    )
    tracker.snapshot(id).inFlight shouldBe 0
    tracker.snapshot(id).totalServed shouldBe 2L
    tracker.snapshot(id).healthy shouldBe true
  }

  "firstCellRead" should "answer a read that fails with its exception, and let a fatal error through" in {
    def failing(e: Throwable) =
      new org.apache.arrow.vector.ipc.ArrowReader(TestArrow.sharedAllocator):
        override def loadNextBatch(): Boolean                                          = throw e
        override def bytesRead(): Long                                                 = 0L
        override protected def closeReadSource(): Unit                                 = ()
        override protected def readSchema(): org.apache.arrow.vector.types.pojo.Schema =
          new org.apache.arrow.vector.types.pojo.Schema(java.util.List.of())
    val cut = new java.io.IOException("cut")
    QuackHttpAdapter.firstCellRead(failing(cut)) shouldBe Left(cut)
    // A fatal error is no failed read: it is never handed to onFailure as one (M5.6).
    a[StackOverflowError] should be thrownBy
      QuackHttpAdapter.firstCellRead(failing(new StackOverflowError("deep")))
  }
