package ai.starlake.quack.route

import java.util.Locale
import ai.starlake.quack.model.{Role, RunningNode, StatementKind}

object Router:

  val AtCapacityReason = "all compatible nodes at capacity"

  /** Whether a statement of `kind` that [[pick]] refused for `reason` would have found a place if
    * the pool had one more readonly node: the refusal is for capacity, and a readonly node accepts
    * `kind`. A write refused because its writers are full is not relieved by a reader.
    */
  def refusalRelievedByReader(reason: String, kind: StatementKind): Boolean =
    reason == AtCapacityReason && RoleMatcher.fallback(kind, Set(Role.ReadOnly)).nonEmpty

  /** Whether a caller's SOFT pin (a preferred node, not a transaction pin) may be honored for a
    * statement of `kind`: the node is still in the pool, routable, carries a role `kind` accepts
    * and has capacity. When it is not, the caller passes no pin and [[pick]] makes its load-aware
    * choice. A transaction pin is never filtered this way: its statements must reach the node that
    * holds the transaction, or fail.
    *
    * `ignoreCapacity` drops the capacity condition, as a transaction pin does, for a pin whose
    * statements are only coherent on one node (the native front door's catalog reads, which are
    * tiny): briefly exceeding `maxConcurrent` beats splitting them.
    */
  def softPinUsable(
      snapshot: PoolSnapshot,
      kind: StatementKind,
      nodeId: String,
      ignoreCapacity: Boolean = false
  ): Boolean =
    snapshot.nodes.find(_.nodeId == nodeId).exists { n =>
      val l = snapshot.loadOf(nodeId)
      l.routable && RoleMatcher.preferred(kind).contains(n.role) &&
      (ignoreCapacity || n.maxConcurrent == 0 || l.inFlight < n.maxConcurrent)
    }

  def pick(
      snapshot: PoolSnapshot,
      kind: StatementKind,
      pinned: Option[String]
  ): RoutingDecision = pick(snapshot, kind, pinned, placement = None)

  /** Whether `n` may take one more statement: it has no cap, or fewer statements in flight. */
  def hasCapacity(snapshot: PoolSnapshot, n: RunningNode): Boolean =
    n.maxConcurrent == 0 || snapshot.loadOf(n.nodeId).inFlight < n.maxConcurrent

  /** The nodes of `candidates` that [[pick]] could choose for a statement of `kind` if they were
    * the routable ones: of the roles it accepts given theirs ([[RoleMatcher.fallback]]), those with
    * capacity. Empty when an unpinned pick over them fails.
    */
  def eligible(
      snapshot: PoolSnapshot,
      kind: StatementKind,
      candidates: List[RunningNode]
  ): List[RunningNode] =
    val acceptable = RoleMatcher.fallback(kind, candidates.map(_.role).toSet)
    candidates.filter(n => acceptable.contains(n.role) && hasCapacity(snapshot, n))

  /** Placement-aware pick. With `placement = None` this is exactly the historical least-loaded
    * choice (the config kill-switch and every non-eligible statement take that path). With a
    * PlacementRequest, role/health/capacity filtering is unchanged; only the final choice among
    * eligible nodes swaps minBy(load) for the overlap score, with least-loaded as tie-break and a
    * per-candidate load cap c x max(1, avg inFlight of the other routable nodes) bounding skew
    * (spec 2026-07-27, section 3).
    */
  def pick(
      snapshot: PoolSnapshot,
      kind: StatementKind,
      pinned: Option[String],
      placement: Option[PlacementRequest]
  ): RoutingDecision =
    pinned match
      case Some(id) =>
        if snapshot.nodes.exists(_.nodeId == id) then RoutingDecision.Use(id)
        else RoutingDecision.PinnedNodeGone(id)

      case None =>
        if snapshot.nodes.isEmpty then RoutingDecision.Unavailable("pool is empty")
        else
          val routable       = snapshot.nodes.filter(n => snapshot.loadOf(n.nodeId).routable)
          val availableRoles = routable.map(_.role).toSet
          val acceptable     = RoleMatcher.fallback(kind, availableRoles)
          if acceptable.isEmpty then
            val want =
              RoleMatcher.preferred(kind).map(_.toString.toUpperCase(Locale.ROOT)).mkString(" or ")
            RoutingDecision.Unavailable(s"no node with role $want")
          else
            val withCapacity = eligible(snapshot, kind, routable)
            if withCapacity.isEmpty then RoutingDecision.Unavailable(AtCapacityReason)
            else
              val best = placement match
                case Some(p) if p.tables.nonEmpty && p.assignments.nonEmpty =>
                  // Per-candidate cap: c x max(1, avg inFlight of the OTHER routable nodes).
                  // Excluding the candidate from its own average keeps the cap meaningful when
                  // the candidate carries most of the pool's load (a pool-wide average lets a
                  // 2-node pool's busy home inflate its own cap and never overflow).
                  val inFlightOf =
                    routable.map(n => n.nodeId -> snapshot.loadOf(n.nodeId).inFlight).toMap
                  val total                          = inFlightOf.values.sum
                  def capFor(nodeId: String): Double =
                    val others =
                      if routable.size <= 1 then 0.0
                      else (total - inFlightOf.getOrElse(nodeId, 0)).toDouble / (routable.size - 1)
                    p.loadCapFactor * math.max(1.0, others)
                  val underCap =
                    withCapacity.filter(n => inFlightOf.getOrElse(n.nodeId, 0) <= capFor(n.nodeId))
                  val candidates = if underCap.nonEmpty then underCap else withCapacity
                  def score(nodeId: String): Int =
                    p.tables.iterator.map { t =>
                      p.assignments.get(t) match
                        case Some(a) =>
                          a.homes.find(_.nodeId == nodeId) match
                            case Some(h) => if h.warmEpoch == a.currentEpoch then 2 else 1
                            case None    => 0
                        case None => 0
                    }.sum
                  candidates.minBy { n =>
                    val l = snapshot.loadOf(n.nodeId)
                    (-score(n.nodeId), l.inFlight, l.ewmaMs)
                  }
                case _ =>
                  withCapacity.minBy { n =>
                    val l = snapshot.loadOf(n.nodeId)
                    (l.inFlight, l.ewmaMs)
                  }
              RoutingDecision.Use(best.nodeId)
