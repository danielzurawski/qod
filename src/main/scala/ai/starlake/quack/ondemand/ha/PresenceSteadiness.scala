package ai.starlake.quack.ondemand.ha

import scala.concurrent.duration.{DurationInt, FiniteDuration}

/** Whether this manager's own presence writes have been steady. After a database outage every
  * timestamp another release wrote is old, so its silence says nothing until this manager has
  * written its own without a break for a while.
  */
final class PresenceSteadiness(nanoTime: () => Long = () => System.nanoTime()):

  // A longer pause between two successful writes is a break. Writes come every 10 s, so this is two
  // missed writes.
  private val MaxGap = 20.seconds

  private var since: Option[Long] = None
  private var last                = 0L
  private var broken              = false

  def succeeded(): Unit = synchronized {
    dropIfLapsed()
    last = nanoTime()
    if since.isEmpty then since = Some(last)
  }

  def failed(): Unit = synchronized {
    since = None
    broken = true
  }

  def steadyFor(duration: FiniteDuration): Boolean = synchronized {
    dropIfLapsed()
    since.exists(nanoTime() - _ >= duration.toNanos)
  }

  /** True also while there has been no break at all, so a manager that just booted need not wait.
    */
  def unbrokenOrSteadyFor(duration: FiniteDuration): Boolean = synchronized {
    dropIfLapsed()
    !broken || steadyFor(duration)
  }

  private def dropIfLapsed(): Unit =
    if since.isDefined && nanoTime() - last > MaxGap.toNanos then failed()
