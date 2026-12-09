package ai.starlake.quack.route

final case class NodeLoad(
    inFlight: Int,
    ewmaMs: Double,
    healthy: Boolean = true,
    draining: Boolean = false,
    // Total successful + failed statements completed since manager start.
    // Monotonic; resets only on manager restart.
    totalServed: Long = 0L,
    // Operator-initiated quarantine. Persisted in qodstate_node and only cleared by
    // an explicit un-quarantine; the health probe and the send path never write it.
    quarantined: Boolean = false,
    // Node connections the native front door holds open on this node: a statement whose result
    // the client still reads, an open client transaction. Not load: routing ignores it. A drain
    // waits for it as for `inFlight` (see `idle`).
    held: Int = 0,
    // Why the health probe holds this node out of routing: the manager runs its nodes with local
    // files off and this one did not show it (`QuackHttpAdapter.healthProbe`). Only the probe writes
    // it, so a statement that succeeds, which sets `healthy`, does not let the node back.
    localFilesNotOff: Option[String] = None,
    // Why the node is unhealthy, while it is: the last failure seen, stamped with the start of the
    // run of failures. Cleared with `healthy` (see `NodeLoadTracker.setHealthy`).
    unhealthy: Option[NodeUnhealthy] = None,
    // Epoch milliseconds of the health probe's last answer for this node, None before its first.
    lastProbeAtMs: Option[Long] = None,
    // Claims of distributed runs on this node, each running one of the run's tasks
    // (`NodeLoadTracker.tryClaimIdle`). Counted in `held` too, so routing and drains read them as
    // before; this count is what the console shows as busy. Front-door holds never count here.
    runClaims: Int = 0,
    // Tasks of distributed runs this node answered, and their summed time from send to answer
    // (`NodeLoadTracker.recordTask`). Counted apart from statements: a task moves neither
    // `totalServed` nor `ewmaMs` (which routing reads) nor the latency percentiles.
    tasksRun: Long = 0L,
    taskTimeMs: Long = 0L
):
  def routable: Boolean = healthy && !draining && !quarantined && localFilesNotOff.isEmpty

  /** Nothing in flight and no front-door connection held: what a non-force drain waits for. */
  def idle: Boolean = inFlight == 0 && held == 0

  /** Out of routing only until this replica's health probe answers for the node's process
    * ([[NodeUnhealthy.NotChecked]]): a node just started, adopted or restarted elsewhere.
    */
  def awaitsCheck: Boolean = !healthy && unhealthy.exists(_.code == NodeUnhealthy.NotChecked)

object NodeLoad:
  val empty: NodeLoad = NodeLoad(0, 0.0)
