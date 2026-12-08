package ai.starlake.quack.boot

import ai.starlake.quack.ondemand.ha.HaCoordinator
import cats.effect.IO
import com.typesafe.scalalogging.LazyLogging

/** What a manager does when its data plane (the FlightSQL edge, the Quack front door) fails to
  * start (#406). It cannot serve, so it does not stay up: parked with REST up, it answered
  * `/health` and `/ready` with 200 and, under HA, kept the leader lock its boot tick had won on an
  * idle connection, so no replica ran reconcile, maintenance, autoscale, hibernation or the sweeps
  * until the process was killed.
  */
object DataPlaneStart extends LazyLogging:

  /** Releases the HA leader lock first, so another replica takes the leader duties at its next
    * tick, then stops the child nodes this manager started (the local runtime's; Kubernetes and
    * fleet nodes stay, as for any manager that stops), then fails with `cause`, which ends the boot
    * and exits the process non-zero. A failure stopping the nodes is logged and the boot still
    * fails with `cause`.
    */
  def failed(
      cause: Throwable,
      coordinator: Option[HaCoordinator],
      stopNodes: IO[Unit]
  ): IO[Nothing] =
    IO.delay(
      logger.error(s"data plane failed to start, so this manager exits: ${cause.getMessage}")
    ) *>
      IO.blocking(coordinator.foreach(_.close())) *>
      stopNodes.handleErrorWith(t =>
        IO.delay(
          logger.error(s"data plane failed to start: stopping child nodes failed: ${t.getMessage}")
        )
      ) *>
      IO.raiseError(cause)
