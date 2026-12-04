package ai.starlake.quack.ondemand

import ai.starlake.quack.model.{PoolKey, RunningNode}
import ai.starlake.quack.ondemand.ha.PoolLocker
import cats.effect.{FiberIO, IO}
import cats.effect.unsafe.implicits.global

import java.util.concurrent.atomic.AtomicInteger
import scala.concurrent.duration.*

/** The in-process pool locker a single manager is wired with, counting the callers that reached it
  * (holding the lock or waiting for it).
  */
final class CountingPoolLocker extends PoolLocker:
  private val inner = PoolLocker.inProcess()
  val reached       = new AtomicInteger(0)

  def withLock[A](key: PoolKey)(io: IO[A]): IO[A] =
    IO(reached.incrementAndGet()) *> inner.withLock(key)(io)

  override def tryWithLock[A](key: PoolKey)(io: IO[A]): IO[Option[A]] =
    IO(reached.incrementAndGet()) *> inner.tryWithLock(key)(io)

/** `setMaxConcurrent` calls issued from inside another holder's locked section. */
object QueuedSets:
  type Answer = FiberIO[Either[SupervisorError, RunningNode]]

  /** Issues each set on a fiber of its own, then waits (at most 5 s) until each one either reached
    * the pool's lock or already answered: whichever the code under test does. Fails otherwise.
    */
  def during(
      sup: PoolSupervisor,
      locker: CountingPoolLocker,
      key: PoolKey,
      nodeId: String,
      maxes: Int*
  ): List[Answer] =
    val before = locker.reached.get()
    val done   = new AtomicInteger(0)
    val fibers = maxes.toList.map(m =>
      sup
        .setMaxConcurrent(key, nodeId, m)
        .guarantee(IO(done.incrementAndGet()).void)
        .start
        .unsafeRunSync()
    )
    val deadline = System.nanoTime() + 5.seconds.toNanos
    def settled  = locker.reached.get() - before + done.get() >= maxes.size
    while !settled && System.nanoTime() < deadline do Thread.sleep(5)
    if !settled then
      throw new AssertionError("a set neither reached the pool's lock nor answered within 5 s")
    fibers

  /** Each set's answer (its max concurrency on success), waiting at most 10 s for each. */
  def answers(fibers: List[Answer]): List[Either[SupervisorError, Int]] =
    fibers.map(_.joinWithNever.timeout(10.seconds).unsafeRunSync().map(_.maxConcurrent))
