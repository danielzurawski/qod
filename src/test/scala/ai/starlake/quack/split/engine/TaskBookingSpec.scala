package ai.starlake.quack.split.engine

import cats.effect.IO
import cats.effect.unsafe.implicits.global
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.util.concurrent.ConcurrentLinkedQueue
import scala.concurrent.duration.*
import scala.jdk.CollectionConverters.*

class TaskBookingSpec extends AnyFlatSpec with Matchers:

  private def booked(task: IO[TaskAnswer]): (Either[Throwable, TaskAnswer], List[Long]) =
    val samples = new ConcurrentLinkedQueue[Long]()
    val out     = TaskBooking.timed(ms => samples.add(ms): Unit)(task).attempt.unsafeRunSync()
    (out, samples.asScala.toList)

  "TaskBooking" should "book a task that sent its rows once, with the time it took" in:
    val (out, samples) = booked(IO.sleep(60.millis).as(TaskAnswer.Sent(Nil)))
    out shouldBe Right(TaskAnswer.Sent(Nil))
    samples should have size 1
    samples.head should be >= 60L

  it should "book a task that ended with a reason" in:
    val (out, samples) = booked(IO.pure(TaskAnswer.Ended(EngineReasons.TaskFailed)))
    out shouldBe Right(TaskAnswer.Ended(EngineReasons.TaskFailed))
    samples should have size 1

  it should "book nothing for an interrupted task, a raise or a cancel" in:
    booked(IO.pure(TaskAnswer.Interrupted))._2 shouldBe Nil
    booked(IO.raiseError(new RuntimeException("x")))._2 shouldBe Nil
    val samples = new ConcurrentLinkedQueue[Long]()
    TaskBooking
      .timed(ms => samples.add(ms): Unit)(IO.never[TaskAnswer])
      .timeoutTo(50.millis, IO.pure(TaskAnswer.Interrupted))
      .unsafeRunSync()
    samples.asScala.toList shouldBe Nil
