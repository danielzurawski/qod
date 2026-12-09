package ai.starlake.quack.split.engine

import cats.effect.IO

/** How a task of a distributed run counts on the node that ran it: timed from its send to its
  * answer (rows sent, or a reason) and booked in that node's task counters when it answered
  * (`NodeLoadTracker.recordTask`). An interrupt, a raise or a cancel books nothing, as an aborted
  * statement books nothing. Task counters are their own: a task is not a served statement and moves
  * neither the node's latency average nor its percentiles, which routing and the console read.
  */
object TaskBooking:

  def timed(record: Long => Unit)(task: IO[TaskAnswer]): IO[TaskAnswer] =
    IO.monotonic.flatMap { t0 =>
      task.flatTap {
        case TaskAnswer.Interrupted => IO.unit
        case _                      => IO.monotonic.flatMap(t1 => IO(record((t1 - t0).toMillis)))
      }
    }
