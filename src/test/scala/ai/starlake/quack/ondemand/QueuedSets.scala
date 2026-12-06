package ai.starlake.quack.ondemand

import ai.starlake.quack.model.{PoolKey, RunningNode}
import ai.starlake.quack.ondemand.ha.PoolLocker
import cats.effect.{FiberIO, IO, IOLocal}
import cats.effect.unsafe.implicits.global

import java.util.concurrent.atomic.AtomicBoolean
import scala.concurrent.duration.*

/** The in-process pool locker a single manager is wired with, marking each call issued through
  * [[QueuedSets.issue]] once it reached the lock (holding it or waiting for it).
  */
final class CountingPoolLocker extends PoolLocker:
  private val inner = PoolLocker.inProcess()

  /** The call running on the current fiber: set by [[QueuedSets.issue]], read here. */
  private[ondemand] val issued: IOLocal[Option[QueuedSets.Issued]] =
    IOLocal(Option.empty[QueuedSets.Issued]).unsafeRunSync()

  private def reach: IO[Unit] = issued.get.flatMap(c => IO(c.foreach(_.reached.set(true))))

  def withLock[A](key: PoolKey)(io: IO[A]): IO[A] =
    reach *> inner.withLock(key)(io)

  override def tryWithLock[A](key: PoolKey)(io: IO[A]): IO[Option[A]] =
    reach *> inner.tryWithLock(key)(io)

/** `setMaxConcurrent` calls (or any pool mutation) issued from inside another holder's locked
  * section.
  */
object QueuedSets:
  type Answer = FiberIO[Either[SupervisorError, RunningNode]]

  /** One issued call: whether it reached the pool's lock, and whether it answered. */
  final class Issued:
    val reached          = new AtomicBoolean(false)
    val finished         = new AtomicBoolean(false)
    def settled: Boolean = reached.get() || finished.get()

  /** Issues `io` on a fiber of its own, tracked by `locker` as one call. */
  def issue[A](locker: CountingPoolLocker, io: IO[A]): (FiberIO[A], Issued) =
    val call  = new Issued
    val fiber = (locker.issued.set(Some(call)) *> io)
      .guarantee(IO(call.finished.set(true)))
      .start
      .unsafeRunSync()
    (fiber, call)

  /** Waits (at most 5 s) until every call either reached the pool's lock or already answered:
    * whichever the code under test does. Fails naming `what` otherwise.
    */
  def awaitSettled(calls: List[Issued], what: String): Unit =
    val deadline = System.nanoTime() + 5.seconds.toNanos
    while !calls.forall(_.settled) && System.nanoTime() < deadline do Thread.sleep(5)
    if !calls.forall(_.settled) then
      throw new AssertionError(s"$what neither reached the pool's lock nor answered within 5 s")

  /** Issues each set on a fiber of its own, then waits until each one settled ([[awaitSettled]]).
    */
  def during(
      sup: PoolSupervisor,
      locker: CountingPoolLocker,
      key: PoolKey,
      nodeId: String,
      maxes: Int*
  ): List[Answer] =
    val issued = maxes.toList.map(m => issue(locker, sup.setMaxConcurrent(key, nodeId, m)))
    awaitSettled(issued.map(_._2), "a set")
    issued.map(_._1)

  /** Each set's answer (its max concurrency on success), waiting at most 10 s for each. */
  def answers(fibers: List[Answer]): List[Either[SupervisorError, Int]] =
    fibers.map(_.joinWithNever.timeout(10.seconds).unsafeRunSync().map(_.maxConcurrent))
