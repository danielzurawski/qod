package ai.starlake.quack.ondemand.ha

import com.typesafe.scalalogging.LazyLogging

import java.util.concurrent.{Executors, TimeUnit}
import scala.concurrent.duration.{DurationInt, FiniteDuration}

/** Keeps a release's presence row fresh, so another release knows a manager of this one runs. */
object PresenceHeartbeat extends LazyLogging:

  val Period: FiniteDuration = 10.seconds

  /** Touches once on the caller's thread, failing as `touch` fails, then every `period` on a daemon
    * thread of its own: the process stays present until it ends, a drain and the shutdown hooks
    * included. A later failure is logged and the next period tries again. Closing stops it (tests).
    */
  def start(touch: () => Unit, period: FiniteDuration = Period): AutoCloseable =
    touch()
    val executor = Executors.newSingleThreadScheduledExecutor { task =>
      val thread = new Thread(task, "qod-release-presence")
      thread.setDaemon(true)
      thread
    }
    val beat: Runnable = () =>
      // Throwable: whatever escapes a scheduled task cancels every later run without a word.
      try touch()
      catch case e: Throwable => logger.warn(s"release presence: $e", e)
    executor.scheduleWithFixedDelay(beat, period.toNanos, period.toNanos, TimeUnit.NANOSECONDS)
    () => { executor.shutdownNow(); () }
