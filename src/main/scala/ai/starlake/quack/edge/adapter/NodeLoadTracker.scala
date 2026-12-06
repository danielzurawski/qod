package ai.starlake.quack.edge.adapter

import ai.starlake.quack.model.RunningNode
import ai.starlake.quack.route.{NodeLoad, NodeUnhealthy}

import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.{AtomicBoolean, AtomicLong}
import scala.jdk.CollectionConverters.*

/** Per-node load (in-flight, EWMA latency, served count, health, draining and quarantine flags) and
  * latency ring, per replica.
  *
  * Every write stamps the node's entry with the next value of a per-tracker write sequence, so
  * [[retain]] can tell a node written since a [[mark]] from one that was not. Writes and the trim
  * of one node are atomic with each other (`ConcurrentHashMap.compute` / `computeIfPresent` on the
  * same key), so a trim never drops a write that raced it. Reads create no entry.
  *
  * Health is kept per node id, as routing reads it, but measured on one process of the node: the
  * entry records the process ([[RunningNode.Process]]) its health was measured on. A peer can
  * restart a node under the same id elsewhere, and an answer from the old process can still arrive
  * after that, so the health probe's write ([[probed]]) replaces the health of another process
  * before it applies, a statement's ([[served]], [[lost]]) never touches another process's, and
  * [[snapshot(node)]] shows a node listed as another process than the one measured as not checked
  * yet: out of routing until this replica checks the process it lists.
  */
final class NodeLoadTracker(alpha: Double = 0.3, latencyWindow: Int = 256):

  import NodeLoadTracker.Entry

  private val writes      = new AtomicLong(0L)
  private val state       = new ConcurrentHashMap[String, Entry]()
  private val percentiles = new ConcurrentHashMap[String, LatencyRing]()

  private def update(nodeId: String)(f: NodeLoad => NodeLoad): Unit =
    state.compute(
      nodeId,
      (_, cur) =>
        if cur == null then Entry(f(NodeLoad.empty), writes.incrementAndGet(), None)
        else Entry(f(cur.load), writes.incrementAndGet(), cur.process)
    )
    ()

  /** Apply `f` as measured on `node`'s process: an entry that describes another process loses that
    * process's health first ([[NodeLoadTracker.unmeasured]]), and the entry then describes
    * `node`'s. The health probe's write: what it measured is the truth about the process it asked.
    */
  private def measured(node: RunningNode)(f: NodeLoad => NodeLoad): Unit =
    val process = node.process
    state.compute(
      node.nodeId,
      (_, cur) =>
        val base =
          if cur == null then NodeLoad.empty
          else if cur.process.forall(_ == process) then cur.load
          else NodeLoadTracker.unmeasured(cur.load)
        Entry(f(base), writes.incrementAndGet(), Some(process))
    )
    ()

  /** Apply `f` only when the entry describes `node`'s process, or none yet: a statement's outcome
    * tells nothing about another process, so it never replaces what was measured there.
    */
  private def observed(node: RunningNode)(f: NodeLoad => NodeLoad): Unit =
    val process = node.process
    state.compute(
      node.nodeId,
      (_, cur) =>
        if cur == null then Entry(f(NodeLoad.empty), writes.incrementAndGet(), Some(process))
        else if cur.process.forall(_ == process) then
          Entry(f(cur.load), writes.incrementAndGet(), Some(process))
        else cur
    )
    ()

  def onStart(nodeId: String): Unit =
    update(nodeId)(l => l.copy(inFlight = l.inFlight + 1))

  /** Check admission and reserve the slot atomically with respect to setDraining. A route can have
    * been selected before the supervisor marked the node as draining. A refusal writes nothing.
    */
  def tryStart(nodeId: String): Boolean =
    admit(nodeId)(l => l.copy(inFlight = l.inFlight + 1))

  /** Admit a node connection the native front door opens for a client statement, as [[tryStart]]
    * admits a call: None when the node is draining, else a [[NodeHold]] that counts in the node's
    * `held` until it is released. Admission and the count are one atomic update.
    */
  def tryHold(nodeId: String): Option[NodeHold] =
    Option.when(admit(nodeId)(l => l.copy(held = l.held + 1)))(
      new NodeHold(() => releaseHold(nodeId))
    )

  /** Apply `f` to the node's load unless it is draining, in one update; whether it was applied. */
  private def admit(nodeId: String)(f: NodeLoad => NodeLoad): Boolean =
    var admitted = false
    state.compute(
      nodeId,
      (_, cur) =>
        val load = if cur == null then NodeLoad.empty else cur.load
        if load.draining then cur
        else
          admitted = true
          Entry(f(load), writes.incrementAndGet(), if cur == null then None else cur.process)
    )
    admitted

  /** Give back one [[tryHold]] slot. A node already forgotten ([[remove]]: a drain that timed out,
    * a forced stop) gets no entry back.
    */
  private def releaseHold(nodeId: String): Unit =
    state.computeIfPresent(
      nodeId,
      (_, e) =>
        e.copy(
          load = e.load.copy(held = math.max(0, e.load.held - 1)),
          touched = writes.incrementAndGet()
        )
    )
    ()

  /** A request that ended without an outcome (cancelled or raised): release its in-flight slot
    * without a latency sample and without counting it as served.
    */
  def onAbort(nodeId: String): Unit =
    update(nodeId)(l => l.copy(inFlight = math.max(0, l.inFlight - 1)))

  def onFinish(nodeId: String, latencyMs: Long): Unit =
    // The load first: a trim that runs between the two writes then finds the node written since
    // its mark and keeps the ring this call records next.
    update(nodeId) { l =>
      val nextEwma =
        if l.ewmaMs == 0.0 then latencyMs.toDouble
        else (1 - alpha) * l.ewmaMs + alpha * latencyMs
      l.copy(
        inFlight = math.max(0, l.inFlight - 1),
        ewmaMs = nextEwma,
        totalServed = l.totalServed + 1
      )
    }
    percentiles.computeIfAbsent(nodeId, _ => new LatencyRing(latencyWindow)).record(latencyMs)

  /** Snapshot of (p50, p95, p99) for the node. (0,0,0) when no samples have been recorded yet.
    */
  def latencyPercentiles(nodeId: String): (Double, Double, Double) =
    Option(percentiles.get(nodeId)).map(_.percentiles()).getOrElse((0.0, 0.0, 0.0))

  /** Healthy clears why it was not; unhealthy with no cause keeps the one already recorded. A
    * failure with a known cause goes through [[setUnhealthy]] instead. By id alone: the entry keeps
    * the process it describes. The manager's own writes name the node ([[probed]], [[served]]).
    */
  def setHealthy(nodeId: String, healthy: Boolean): Unit =
    update(nodeId)(l =>
      l.copy(healthy = healthy, unhealthy = if healthy then None else l.unhealthy)
    )

  /** Unhealthy for `cause`, at `nowMs`. A node already unhealthy keeps the start of its run of
    * failures and takes the latest cause. By id alone, as [[setHealthy]].
    */
  def setUnhealthy(nodeId: String, cause: NodeUnhealthy.Cause, nowMs: Long): Unit =
    update(nodeId)(NodeLoadTracker.failed(_, cause, nowMs))

  /** The health probe answered for this node at `nowMs`. By id alone, as [[setHealthy]]. */
  def setProbedAt(nodeId: String, nowMs: Long): Unit =
    update(nodeId)(_.copy(lastProbeAtMs = Some(nowMs)))

  /** The health probe's answer for `node`'s process at `nowMs`, in one write: healthy when
    * `failure` is None, else unhealthy for it, and the local-files hold set or lifted by `hold`
    * ([[ProbeVerdict.localFilesHold]]: None leaves it). Replaces what was measured on another
    * process.
    */
  def probed(
      node: RunningNode,
      nowMs: Long,
      failure: Option[NodeUnhealthy.Cause],
      hold: Option[Option[String]] = None
  ): Unit =
    measured(node) { l =>
      val answered = l.copy(
        lastProbeAtMs = Some(nowMs),
        localFilesNotOff = hold.getOrElse(l.localFilesNotOff)
      )
      failure.fold(answered.copy(healthy = true, unhealthy = None))(
        NodeLoadTracker.failed(answered, _, nowMs)
      )
    }

  /** A statement `node`'s process served: it is healthy. Ignored when the entry describes another
    * process.
    */
  def served(node: RunningNode): Unit =
    observed(node)(_.copy(healthy = true, unhealthy = None))

  /** A statement sent to `node`'s process failed in transport, for `cause`, at `nowMs`. Ignored
    * when the entry describes another process.
    */
  def lost(node: RunningNode, cause: NodeUnhealthy.Cause, nowMs: Long): Unit =
    observed(node)(NodeLoadTracker.failed(_, cause, nowMs))

  /** The health probe's hold on a node that did not show local files off, or None to lift it. By id
    * alone, as [[setHealthy]]; the probe sets it through [[probed]].
    */
  def setLocalFilesNotOff(nodeId: String, reason: Option[String]): Unit =
    update(nodeId)(_.copy(localFilesNotOff = reason))

  def setDraining(nodeId: String, draining: Boolean): Unit =
    update(nodeId)(_.copy(draining = draining))

  def setQuarantined(nodeId: String, quarantined: Boolean): Unit =
    update(nodeId)(_.copy(quarantined = quarantined))

  /** Forget the node: its load and its latency ring. */
  def remove(nodeId: String): Unit =
    state.remove(nodeId)
    percentiles.remove(nodeId)
    ()

  /** The write sequence now: every later write stamps its node above it. Taken by `restore()`
    * BEFORE it reads the snapshot it trims to.
    */
  def mark(): Long = writes.get()

  /** Forget every node that is not in `live`, has nothing in flight or held and was not written
    * after `since` (a [[mark]]), with its latency ring. `restore()` calls it on every replica with
    * the node rows of the snapshot it rebuilt from, so the nodes another replica removed go here
    * too. A node written after the mark (a respawn that re-applied an operator quarantine after the
    * snapshot was read, a node whose first probe or statement came meanwhile) is kept: the snapshot
    * could not list it. The next trim, whose mark is later, judges it again.
    */
  def retain(live: Set[String], since: Long): Unit =
    state.keySet().asScala.toList.filterNot(live.contains).foreach { id =>
      state.computeIfPresent(
        id,
        (_, e) => if e.touched > since || !e.load.idle then e else null
      )
    }
    // A ring whose node holds no entry any more (dropped above, or by a racing remove); its
    // node's next onFinish writes the load before the ring, so it never lands here mid-write.
    percentiles.keySet().asScala.toList.filterNot(live.contains).foreach { id =>
      if !state.containsKey(id) then percentiles.remove(id)
    }

  /** Visible for tests: every node id either map still holds. */
  private[adapter] def trackedNodes: Set[String] =
    state.keySet().asScala.toSet ++ percentiles.keySet().asScala

  def snapshot(nodeId: String): NodeLoad =
    Option(state.get(nodeId)).fold(NodeLoad.empty)(_.load)

  /** `node`'s load as routing reads it: [[snapshot]], unless the entry's health was measured on
    * another process than `node`'s, which is then not checked yet ([[NodeLoadTracker.notChecked]]):
    * a peer restarted the node elsewhere and this replica has not asked the new process.
    */
  def snapshot(node: RunningNode): NodeLoad =
    Option(state.get(node.nodeId)).fold(NodeLoad.empty) { e =>
      if e.process.forall(_ == node.process) then e.load
      else NodeLoadTracker.notChecked(e.load, node)
    }

  def snapshotAll: Map[String, NodeLoad] =
    state.asScala.iterator.map { case (k, v) => k -> v.load }.toMap

object NodeLoadTracker:

  /** A node's load, the write sequence value of its latest write, and the process its health was
    * measured on (None before the first measure).
    */
  private final case class Entry(
      load: NodeLoad,
      touched: Long,
      process: Option[RunningNode.Process]
  )

  /** `l` unhealthy for `cause` at `nowMs`, keeping the start of a run of failures already going. */
  private def failed(l: NodeLoad, cause: NodeUnhealthy.Cause, nowMs: Long): NodeLoad =
    val since = l.unhealthy.filter(_ => !l.healthy).fold(nowMs)(_.sinceMs)
    l.copy(healthy = false, unhealthy = Some(NodeUnhealthy(cause.code, cause.detail, since)))

  /** `l` with nothing measured: what was measured on a process the node no longer runs as. */
  private def unmeasured(l: NodeLoad): NodeLoad =
    l.copy(healthy = true, unhealthy = None, lastProbeAtMs = None, localFilesNotOff = None)

  /** `l` read for `node`, whose process nothing measured yet: out of routing, since the start of
    * that process, until this replica's probe asks it.
    */
  private def notChecked(l: NodeLoad, node: RunningNode): NodeLoad =
    val cause = NodeUnhealthy.notChecked(node.host, node.port)
    unmeasured(l).copy(
      healthy = false,
      unhealthy = Some(NodeUnhealthy(cause.code, cause.detail, node.startedAt.toEpochMilli))
    )

/** A node connection the native front door holds open on a node, from its admission
  * ([[NodeLoadTracker.tryHold]]) until the connection closes: a client statement whose result is
  * still read, or an open client transaction. A non-force drain waits for every hold on its node,
  * up to its timeout. Released once, whoever calls first.
  */
final class NodeHold private[adapter] (onRelease: () => Unit):
  private val released = new AtomicBoolean(false)

  def release(): Unit = if released.compareAndSet(false, true) then onRelease()

object NodeHold:

  /** A hold on nothing, for a node connection that runs no client statement: the handshake's
    * version probe.
    */
  def none: NodeHold = new NodeHold(() => ())
