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
  * before it applies, unless that process's answer was recorded after the probe saw its own process
  * listed (then it is the late one, and is dropped), a statement's ([[served]], [[lost]]) never
  * touches another process's, and [[snapshot(node)]] shows a node listed as another process than
  * the one measured as not checked yet: out of routing until this replica checks the process it
  * lists.
  *
  * A node this replica's probe has not answered for at all reads not checked too, under
  * [[NodeLoadTracker.Unchecked.OutOfRouting]], the default and the manager's: a node is routed only
  * once the probe has seen it run, enforce its session handles and, where the manager runs its
  * nodes with local files off, show them off. A statement's outcome ([[served]], [[lost]]) does not
  * count as a check. [[NodeLoadTracker.Unchecked.Routed]] routes such a node, for a tracker no
  * health probe writes.
  *
  * Enforcement is kept apart from health, on the same entry: whether the probe saw the process the
  * entry describes refuse a statement that carries no session handle (its canary). Only the probe's
  * write sets or clears it ([[probed]]'s `enforcing`), a new process starts without it, and under
  * `OutOfRouting` a process without it reads not checked whatever its health says, so nothing a
  * statement's outcome does to health ([[served]] clears every cause) can route a process the probe
  * has not seen enforce, or one it saw run the canary.
  */
final class NodeLoadTracker(
    alpha: Double = 0.3,
    latencyWindow: Int = 256,
    unchecked: NodeLoadTracker.Unchecked = NodeLoadTracker.Unchecked.OutOfRouting
):

  import NodeLoadTracker.Entry

  private val writes           = new AtomicLong(0L)
  private val state            = new ConcurrentHashMap[String, Entry]()
  private val percentiles      = new ConcurrentHashMap[String, LatencyRing]()
  private val refusesUnchecked = unchecked == NodeLoadTracker.Unchecked.OutOfRouting

  private def update(nodeId: String)(f: NodeLoad => NodeLoad): Unit =
    state.compute(
      nodeId,
      (_, cur) =>
        if cur == null then Entry(f(NodeLoad.empty), writes.incrementAndGet(), None, 0L, false)
        else cur.copy(load = f(cur.load), touched = writes.incrementAndGet())
    )
    ()

  /** Apply `f` as measured on `node`'s process: an entry that describes another process loses that
    * process's health first ([[NodeLoadTracker.unmeasured]]), and the entry then describes
    * `node`'s. The health probe's write: what it measured is the truth about the process it asked.
    * Unless the other process was measured after `listedAt`: its answer is then newer than this
    * one, which is dropped. `enforcing` sets what was seen of the process's enforcement, or keeps
    * it (None); a process the entry did not describe starts without it. Whether `f` applied.
    */
  private def measured(node: RunningNode, listedAt: Long, enforcing: Option[Boolean])(
      f: NodeLoad => NodeLoad
  ): Boolean =
    val process = node.process
    var applied = false
    state.compute(
      node.nodeId,
      (_, cur) =>
        if cur != null && cur.process.exists(_ != process) && cur.measuredAt > listedAt then cur
        else
          val same = cur != null && cur.process.forall(_ == process)
          val base =
            if cur == null then NodeLoad.empty
            else if same then cur.load
            else NodeLoadTracker.unmeasured(cur.load)
          val seen = enforcing.getOrElse(same && cur.enforcing)
          val seq  = writes.incrementAndGet()
          applied = true
          Entry(f(base), seq, Some(process), measuredAt = seq, enforcing = seen)
    )
    applied

  /** Apply `f` only when the entry describes `node`'s process, or none yet: a statement's outcome
    * tells nothing about another process, so it never replaces what was measured there.
    */
  private def observed(node: RunningNode)(f: NodeLoad => NodeLoad): Unit =
    val process = node.process
    state.compute(
      node.nodeId,
      (_, cur) =>
        if cur == null then
          Entry(f(NodeLoad.empty), writes.incrementAndGet(), Some(process), 0L, false)
        else if cur.process.forall(_ == process) then
          cur.copy(load = f(cur.load), touched = writes.incrementAndGet(), process = Some(process))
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

  /** Claim `nodeId` for one fragment of a distributed query (plan E): only a node that is routable
    * and idle (nothing in flight, nothing held) is claimed, and the claim counts in its `held` and
    * its `runClaims` until released, so the next split decision counts it busy, a non-force drain
    * waits for it and the console shows it busy. The check and the count are one update. Routing
    * ignores `held`, so a one-node statement may still land on a claimed node (decision 21).
    */
  def tryClaimIdle(nodeId: String): Option[NodeHold] =
    var claimed = false
    state.compute(
      nodeId,
      (_, cur) =>
        val load = if cur == null then NodeLoad.empty else cur.load
        if load.routable && load.idle then
          claimed = true
          val held = load.copy(held = load.held + 1, runClaims = load.runClaims + 1)
          if cur == null then Entry(held, writes.incrementAndGet(), None, 0L, false)
          else cur.copy(load = held, touched = writes.incrementAndGet())
        else cur
    )
    Option.when(claimed)(new NodeHold(() => releaseClaim(nodeId)))

  /** Reserve a statement's slot on `nodeId` at its pick, before anything is sent (plan E): one
    * in-flight count, admitted as [[tryStart]] admits a call (None when the node is draining), so
    * the next pick and the next split decision see the node busy while the statement is decided.
    * The [[NodeSlot]] gives it back.
    */
  def tryReserve(nodeId: String): Option[NodeSlot] =
    Option.when(tryStart(nodeId))(new NodeSlot(nodeId, this))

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
          if cur == null then Entry(f(load), writes.incrementAndGet(), None, 0L, false)
          else cur.copy(load = f(load), touched = writes.incrementAndGet())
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

  /** Give back one [[tryClaimIdle]] claim: its `held` and its `runClaims`. A node already forgotten
    * gets no entry back, as for [[releaseHold]].
    */
  private def releaseClaim(nodeId: String): Unit =
    state.computeIfPresent(
      nodeId,
      (_, e) =>
        e.copy(
          load = e.load.copy(
            held = math.max(0, e.load.held - 1),
            runClaims = math.max(0, e.load.runClaims - 1)
          ),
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

  /** A task of a distributed run that `nodeId` answered after `latencyMs` (`TaskBooking`): one task
    * and its time, in counters of their own. Not a served statement: in-flight, `totalServed`,
    * `ewmaMs` and the latency percentiles stay as they are, so routing and the statement figures
    * read statements only. A task runs under a run claim, never a slot, so nothing is given back. A
    * node no longer tracked (trimmed while its task ran) books nothing, as [[releaseClaim]].
    */
  def recordTask(nodeId: String, latencyMs: Long): Unit =
    state.computeIfPresent(
      nodeId,
      (_, e) =>
        e.copy(
          load = e.load.copy(
            tasksRun = e.load.tasksRun + 1,
            taskTimeMs = e.load.taskTimeMs + math.max(0L, latencyMs)
          ),
          touched = writes.incrementAndGet()
        )
    )
    ()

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

  /** The health probe's answer for `node`'s process at `nowMs`, in one write: healthy when
    * `failure` is None, else unhealthy for it, and the local-files hold set or lifted by `hold`
    * ([[ProbeVerdict.localFilesHold]]: None leaves it). Replaces what was measured on another
    * process.
    *
    * `listedAt` is a [[mark]] the caller took before it confirmed that the node still runs as
    * `node`'s process. Another process measured after that mark is newer than the one this answer
    * is about (a peer restarted the node while this answer was out, and the new process was checked
    * meanwhile), so the answer is dropped rather than undo that check. It compares this replica's
    * order of writes, never clocks. Whether the answer was recorded: a dropped one must not drive
    * anything else either, as its process is no longer the node's.
    *
    * `enforcing` is what the canary showed of the process ([[ProbeVerdict.enforcing]]):
    * `Some(true)` it refused a statement for want of a session handle, `Some(false)` it ran one,
    * None the probe could not tell (it keeps what was seen of this process, and a new process
    * starts without it). It has no default: only a canary that was refused admits a process.
    */
  def probed(
      node: RunningNode,
      nowMs: Long,
      failure: Option[NodeUnhealthy.Cause],
      hold: Option[Option[String]] = None,
      listedAt: Long,
      enforcing: Option[Boolean]
  ): Boolean =
    measured(node, listedAt, enforcing) { l =>
      val answered = l.copy(
        lastProbeAtMs = Some(nowMs),
        localFilesNotOff = hold.getOrElse(l.localFilesNotOff)
      )
      failure.fold(answered.copy(healthy = true, unhealthy = None))(
        NodeLoadTracker.failed(answered, _, nowMs)
      )
    }

  /** A statement `node`'s process served: it is healthy. Ignored when the entry describes another
    * process. It says nothing of enforcement, which only the probe writes, so a process the probe
    * has not seen enforce stays out of routing (see [[snapshot(node)]]).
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

  /** `node`'s load as routing reads it: [[snapshot]], unless this replica's probe has not answered
    * for the process `node` runs as, which is then not checked yet ([[NodeLoad.awaitsCheck]]): a
    * peer restarted the node elsewhere and this replica has not asked the new process, or, under
    * [[NodeLoadTracker.Unchecked.OutOfRouting]], the probe has not answered for the node at all, or
    * has not seen the process refuse a statement with no session handle
    * ([[NodeUnhealthy.unverified]]: a process otherwise healthy, whose canary was inconclusive, or
    * one a statement's success made healthy after the probe saw it run the canary, until the probe
    * asks it again).
    */
  def snapshot(node: RunningNode): NodeLoad =
    val e = state.get(node.nodeId)
    if e == null then
      if refusesUnchecked then
        NodeLoadTracker.notChecked(NodeLoad.empty, node, NodeUnhealthy.firstCheck)
      else NodeLoad.empty
    else if e.process.exists(_ != node.process) then
      NodeLoadTracker.notChecked(e.load, node, NodeUnhealthy.notChecked)
    else if refusesUnchecked && e.load.lastProbeAtMs.isEmpty then
      NodeLoadTracker.notChecked(e.load, node, NodeUnhealthy.firstCheck)
    else if refusesUnchecked && unproven(e) then
      val cause = NodeUnhealthy.unverified(node.host, node.port)
      e.load.copy(
        healthy = false,
        unhealthy = Some(NodeUnhealthy(cause.code, cause.detail, node.startedAt.toEpochMilli))
      )
    else e.load

  /** Healthy as measured, but not seen to enforce session handles. */
  private def unproven(e: Entry): Boolean = e.load.healthy && !e.enforcing

  /** Whether this replica's probe has yet to admit the process `node` runs as: no answer recorded,
    * one measured on another process, or one healthy as measured that the probe has not seen refuse
    * a statement with no session handle. What the health probe checks at once
    * ([[HealthProbe.start]]), under either [[NodeLoadTracker.Unchecked]] mode. A process the probe
    * saw run the canary is unhealthy for it and waits for the tick, not this.
    */
  def awaitsCheck(node: RunningNode): Boolean =
    val e = state.get(node.nodeId)
    e == null || e.process.exists(_ != node.process) || e.load.lastProbeAtMs.isEmpty ||
    e.load.awaitsCheck || unproven(e)

  /** Run `f` while the entry describes `node`'s process as the one its probe measured last, and
    * whether it ran: atomically with the probe's write of another process ([[probed]]), so a sample
    * read from a process the node has moved off of is not published once the probe measured the new
    * one. `f` must be short and must not touch this tracker.
    */
  def whileMeasured(node: RunningNode)(f: => Unit): Boolean =
    var ran = false
    state.computeIfPresent(
      node.nodeId,
      (_, e) =>
        if e.process.contains(node.process) && e.measuredAt > 0 then
          f
          ran = true
        e
    )
    ran

  def snapshotAll: Map[String, NodeLoad] =
    state.asScala.iterator.map { case (k, v) => k -> v.load }.toMap

object NodeLoadTracker:

  /** What routing reads of a node the health probe has not answered for yet
    * ([[NodeLoadTracker.awaitsCheck]]).
    */
  enum Unchecked:

    /** Not checked, out of routing: the manager's, where a health probe checks every node. */
    case OutOfRouting

    /** Its load as recorded, routable unless something marked it otherwise: only for a tracker no
      * health probe writes (tests that route statements without one). A node restarted as another
      * process still reads not checked.
      */
    case Routed

  /** A node's load, the write sequence value of its latest write, the process its health was
    * measured on (None before the first measure), the write sequence value of the probe answer that
    * measured it (0 before the first), and whether the probe saw that process refuse a statement
    * with no session handle.
    */
  private final case class Entry(
      load: NodeLoad,
      touched: Long,
      process: Option[RunningNode.Process],
      measuredAt: Long,
      enforcing: Boolean
  )

  /** `l` unhealthy for `cause` at `nowMs`, keeping the start of a run of failures already going. */
  private def failed(l: NodeLoad, cause: NodeUnhealthy.Cause, nowMs: Long): NodeLoad =
    val since = l.unhealthy.filter(_ => !l.healthy).fold(nowMs)(_.sinceMs)
    l.copy(healthy = false, unhealthy = Some(NodeUnhealthy(cause.code, cause.detail, since)))

  /** `l` with nothing measured: what was measured on a process the node no longer runs as. */
  private def unmeasured(l: NodeLoad): NodeLoad =
    l.copy(healthy = true, unhealthy = None, lastProbeAtMs = None, localFilesNotOff = None)

  /** `l` read for `node`, whose process nothing measured yet: out of routing, since the start of
    * that process, until this replica's probe asks it, for the cause `why` gives.
    */
  private def notChecked(
      l: NodeLoad,
      node: RunningNode,
      why: (String, Int) => NodeUnhealthy.Cause
  ): NodeLoad =
    val cause = why(node.host, node.port)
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

/** A statement's in-flight slot on a node (plan E), from its pick ([[NodeLoadTracker.tryReserve]])
  * to the outcome of the call that answers it: one count in the node's `inFlight`. Released once,
  * by the outcome booked on it ([[finish]], as a finished call) or by [[abort]] (nothing sent, a
  * cancel, an error), whichever comes first.
  */
final class NodeSlot private[adapter] (val nodeId: String, tracker: NodeLoadTracker):
  private val released = new AtomicBoolean(false)

  /** Whether the slot is still held. */
  def open: Boolean = !released.get()

  /** Release the slot as a finished call, with its latency ([[NodeLoadTracker.onFinish]]); whether
    * this call released it.
    */
  def finish(latencyMs: Long): Boolean =
    val first = released.compareAndSet(false, true)
    if first then tracker.onFinish(nodeId, latencyMs)
    first

  /** Release the slot with no outcome ([[NodeLoadTracker.onAbort]]); a no-op once released. */
  def abort(): Unit = if released.compareAndSet(false, true) then tracker.onAbort(nodeId)

  /** Whether the slot is held and its node, as it stands now, is routable and runs nothing besides
    * it: what a split run asks of the node it would coordinate, the statement's own slot not
    * counting. An open slot always counts 1, so any other count means the tracker lost the node: it
    * fails closed.
    */
  def idleBesides: Boolean =
    val load = tracker.snapshot(nodeId)
    open && load.routable && load.inFlight == 1 && load.held == 0
