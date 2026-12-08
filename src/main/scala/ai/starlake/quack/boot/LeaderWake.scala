package ai.starlake.quack.boot

import cats.effect.IO

import java.util.concurrent.atomic.{AtomicBoolean, AtomicReference}
import scala.concurrent.duration.FiniteDuration

/** Wakes the HA refresh loop ([[LeaderDutiesRunner.refreshLoop]]) when this replica wins the leader
  * lock, so the new term's duties run at once instead of at the loop's next tick
  * (`QOD_TOPOLOGY_REFRESH_SEC`). `signal()` may be called from any thread: the coordinator calls it
  * from its blocking tick. The loop stays the only runner of the duties: a wake only ends its wait
  * early. Wakes that arrive while the loop runs are kept and coalesce into one: the wait after that
  * run returns at once, so a promotion during a run of a lost term is not lost, and many wakes
  * cause one more run, not many.
  */
final class LeaderWake:

  private type Callback = Either[Throwable, Unit] => Unit

  private val pending = new AtomicBoolean(false)
  private val waiter  = new AtomicReference[Option[Callback]](None)

  /** Ends the loop's current wait, or the next one when it is not waiting. */
  def signal(): Unit =
    pending.set(true)
    waiter.getAndSet(None).foreach(_(Right(())))

  /** Takes the pending wake before a run: that run reads the current term, so it serves every wake
    * that came before it.
    */
  private[boot] def take(): Unit = pending.set(false)

  /** Waits `period`, or less when a wake is pending or arrives meanwhile. */
  private[boot] def await(period: FiniteDuration): IO[Unit] =
    IO.async[Unit] { cb =>
      IO.delay {
        val slot = Some(cb)
        waiter.set(slot)
        // A wake that came before the waiter was set: the one of signal() and this check that
        // removes the slot completes the wait, so it completes once.
        if pending.get() && waiter.compareAndSet(slot, None) then cb(Right(()))
        Some(IO.delay(waiter.compareAndSet(slot, None)).void)
      }
    }.timeoutTo(period, IO.unit)
