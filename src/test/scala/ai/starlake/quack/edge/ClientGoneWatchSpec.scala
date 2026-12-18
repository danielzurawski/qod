package ai.starlake.quack.edge

import ai.starlake.quack.edge.adapter.*
import cats.effect.IO
import cats.effect.unsafe.implicits.global
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.util.concurrent.{CountDownLatch, TimeUnit}
import java.util.concurrent.atomic.AtomicInteger

/** The watch's race between the client going away and the router's answer: an answer that is
  * complete when the cancel comes is returned and then stopped, never dropped.
  */
class ClientGoneWatchSpec extends AnyFlatSpec with Matchers:

  private final class NodeAnswer(inFlight: AtomicInteger)
      extends org.apache.arrow.vector.ipc.ArrowReader(TestArrow.sharedAllocator)
      with CommitOnClose
      with InterruptsNode:
    inFlight.incrementAndGet()
    def disarm(): Unit                             = ()
    override def committedAtEnd: Boolean           = false
    def interruptNode(): Unit                      = { inFlight.decrementAndGet(); () }
    override def loadNextBatch(): Boolean          = false
    override def bytesRead(): Long                 = 0L
    override protected def closeReadSource(): Unit = ()
    override protected def readSchema(): org.apache.arrow.vector.types.pojo.Schema =
      TestArrow.oneRowReader().getVectorSchemaRoot.getSchema

  private val Gone = "gone"

  private def watchedCall(): (io.grpc.Context.CancellableContext, ClientGoneWatch) =
    val call  = io.grpc.Context.current().withCancellation()
    val watch = call.call(() => ClientGoneWatch.ofCurrentCall(watching = true))
    (call, watch)

  "ClientGoneWatch.cancelling" should "return an answer that completes right after the client went away, and let stopping stop it" in:
    val inFlight        = new AtomicInteger(0)
    val started         = new CountDownLatch(1)
    val release         = new CountDownLatch(1)
    val (call, watch)   = watchedCall()
    val completedInStep =
      IO.uncancelable(_ =>
        IO(started.countDown()) *> IO.blocking(release.await()) *>
          IO(new StoppableReader(new NodeAnswer(inFlight)))
      )
    val answer = watch.cancelling(completedInStep.map(Some(_)), None).unsafeToFuture()
    started.await(10, TimeUnit.SECONDS) shouldBe true
    call.cancel(new RuntimeException("the client went away"))
    Thread.sleep(200)
    release.countDown()
    val reader = scala.concurrent.Await.result(answer, scala.concurrent.duration.Duration(10, "s"))
    reader should not be None
    inFlight.get shouldBe 1
    watch.stopping(reader.get)
    val deadline = System.nanoTime() + 5000000000L
    while inFlight.get != 0 && System.nanoTime() < deadline do Thread.sleep(20)
    inFlight.get shouldBe 0
    reader.get.stoppedWith should not be None

  it should "answer `gone` and cancel the execution when the client goes away before the answer" in:
    val interrupted   = new CountDownLatch(1)
    val started       = new CountDownLatch(1)
    val (call, watch) = watchedCall()
    val execution     =
      (IO(started.countDown()) *> IO.never[String]).onCancel(IO(interrupted.countDown()))
    val answer = watch.cancelling(execution, Gone).unsafeToFuture()
    started.await(10, TimeUnit.SECONDS) shouldBe true
    call.cancel(new RuntimeException("the client went away"))
    scala.concurrent.Await.result(answer, scala.concurrent.duration.Duration(10, "s")) shouldBe Gone
    interrupted.await(5, TimeUnit.SECONDS) shouldBe true

  it should "return the answer of a watch that is not watching" in:
    ClientGoneWatch
      .ofCurrentCall(watching = false)
      .cancelling(IO.pure("answer"), Gone)
      .unsafeRunSync() shouldBe "answer"
