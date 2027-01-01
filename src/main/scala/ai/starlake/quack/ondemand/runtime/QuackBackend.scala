package ai.starlake.quack.ondemand.runtime

import ai.starlake.quack.model.{NodeSpec, PoolKey, RunningNode}
import cats.effect.{IO, Outcome, Poll}

trait QuackBackend:

  /** The silence past which a server is dead, for what another release's rows say: None when
    * silence never makes it so. Only the fleet has servers.
    */
  def serverDeadAfterSec: Option[Long] = None

  /** The pools that seem to hold per-pool credentials no node reads, from one look at all of them
    * and no lock: [[collectUnreadCredentials]] looks again under the pool's.
    */
  def unreadCredentialPools(): IO[Set[PoolKey]] = IO.pure(Set.empty)

  /** Removes `key`'s per-pool credentials that no node reads. Call it under the pool's lock: a
    * start writes them before its node exists.
    */
  def collectUnreadCredentials(key: PoolKey): IO[Unit] = IO.unit

  def start(spec: NodeSpec): IO[RunningNode]

  /** The part of `spec`'s start that must run in slot order, and what is left of it. The supervisor
    * starts several nodes of a pool at once: it calls this for each slot in turn, then runs the
    * rest of the starts side by side. The fleet backend claims its server here, as which server a
    * slot gets depends on the claims of the slots before it, and raises [[NoFreeServer]] here. The
    * default does nothing first and leaves the whole start.
    *
    * Called inside an uncancelable region. The caller then either runs the answer with
    * [[QuackBackend.ClaimedStart.run]] or, when it never does, its `release`.
    */
  def claimStart(spec: NodeSpec): IO[QuackBackend.ClaimedStart] =
    IO.pure(QuackBackend.ClaimedStart(start(spec), IO.unit))

  /** [[stop]], failing when the node may still be named somewhere and not told to stop, where
    * [[stop]] only logs it: for a caller that keeps the node's row to try again.
    */
  def stopOrFail(key: PoolKey, nodeId: String): IO[Unit] = stop(key, nodeId)

  /** Stop the node's runtime resources. `key` is passed by the caller (the supervisor always knows
    * it) so backends never have to read it back off a possibly-already-deleted resource.
    */
  def stop(key: PoolKey, nodeId: String): IO[Unit]

  /** Clears what the runtime still holds of a node it does not run, and never stops one: for the
    * rows of a gone release. True when the node was absent; false also where the runtime cannot
    * tell.
    */
  def removeAbsent(key: PoolKey, nodeId: String): IO[Boolean] = IO.pure(false)

  /** Releases what a manager of an earlier release claimed and never tracked, which no start of
    * this release asks for again. Run at each reconcile: it can appear after [[discoverExisting]],
    * once the machine holding it is upgraded.
    */
  def releaseAbandonedClaims(): IO[Unit] = IO.unit

  def isAlive(nodeId: String): Boolean
  def discoverExisting(): IO[List[RunningNode]]
  def cleanup(): IO[Unit]

  /** True when this backend can honor
    * [[ai.starlake.quack.model.NodeSpec.placement NodeSpec.placement]]: Kubernetes schedules pods
    * by it, the fleet claims a server whose labels carry the nodeSelector. The local backend has
    * nowhere to put a node label and ignores placement entirely. Either way the supervisor persists
    * cohorts as authored (so a pool exported from here replays with its placement intact); when
    * this is false it only logs, on create, that they will be ignored at runtime.
    */
  def supportsPlacement: Boolean = false

  /** Whether the nodes this backend starts may open local files
    * (`quack-on-demand.nodeFiles.allowLocal`). The supervisor reads it to block a database whose
    * data path is local and to refuse a create that would make one, and the health probe to check
    * that a node has them off. No default: a backend that forgot it would read as "on".
    */
  def allowsLocalFiles: Boolean

  /** True when every node this backend starts carries its process id (the local backend). A node
    * row with none was then written by another runtime against the same control plane (a fleet or
    * Kubernetes manager that ran before this one), so nothing this backend runs serves it:
    * reconcile reads such a row as dead and replaces it, where a backend that records no pid reads
    * it by [[liveNodeIds]].
    */
  def recordsPids: Boolean = false

  /** True for the fleet backend (bare servers joined via `qod fleet join`). Surfaced to the UI so
    * it shows the Fleet servers page only where servers can exist.
    */
  def isFleet: Boolean = false

  /** Register a node that the backend didn't start (e.g. survived a manager restart) so subsequent
    * stop / port-allocation operations see it. Backends that don't need internal bookkeeping for
    * adopted nodes (K8s - pods live on the apiserver) can no-op.
    */
  def adopt(node: RunningNode): IO[Unit] = IO.unit

  /** Stop `node`'s process when it is still running but this backend does not hold it (it outlived
    * an earlier manager and was never adopted). Reconcile calls it before replacing a node it
    * judged dead, so the replacement cannot leave the old process running untracked. The default
    * has nothing to stop: a pod name or a fleet assignment is unique per node id.
    */
  def stopStray(node: RunningNode): IO[Unit] = IO.unit

  /** Keep the ports of `nodes` whose process is still running but not held by this backend (left by
    * an earlier manager) from being handed to a new node. Reconcile calls it with every node row at
    * the start of each pass, before any spawn. The default has nothing to reserve: pods and fleet
    * servers do not share a port space with the manager.
    */
  def reservePorts(nodes: List[RunningNode]): IO[Unit] = IO.unit

  /** `node` as its runtime currently places it. A backend that can move a live node without the
    * supervisor writing the row (fleet: a claim committed, then the manager died before the node
    * row write) answers the real address and token, and reconcile rewrites the row. The same
    * instance when nothing moved; the default never moves anything.
    */
  def located(node: RunningNode): IO[RunningNode] = IO.pure(node)

  /** Node ids with a live runtime for `key`, or None when the backend cannot enumerate (local mode,
    * or a transient apiserver error). Reconcile treats None as "fall back to the pid/socket probe"
    * and never prunes or respawns on it.
    */
  def liveNodeIds(key: PoolKey): IO[Option[Set[String]]] = IO.pure(None)

  /** [[liveNodeIds]], with those other releases started: for a pool that goes away for all. */
  def liveNodeIdsOfAllReleases(key: PoolKey): IO[Option[Set[String]]] = liveNodeIds(key)

  /** One listing of the live nodes of every pool, which reconcile reads before it takes any pool's
    * lock ([[QuackBackend.LiveListing]]). A pool whose node rows match its target and this listing
    * is left alone for the pass, so that pass neither adopts ([[adopt]]) nor locates ([[located]])
    * its nodes: a backend whose `adopt` does anything answers None. None too when the listing
    * failed; every pool then takes the full repair, which never removes a node on a failed listing.
    * The default has no such listing.
    */
  def liveListing(): IO[Option[QuackBackend.LiveListing]] = IO.pure(None)

  /** The port `node` serves the distributed engine's exchange on, at `node.host`
    * ([[ExchangePort]]), None when its qod-node serves none (a Windows build, or a local
    * `QOD_NODE_BIN` built without it): a pool holding such a node runs every statement on one node.
    */
  def exchangePort(node: RunningNode): Option[Int] = None

object QuackBackend:

  /** What one listing says of the nodes it saw ([[QuackBackend.liveListing]]). */
  trait LiveListing:

    /** The live node ids of `key`'s pool, as [[QuackBackend.liveNodeIds]] answers them. */
    def live(key: PoolKey): Set[String]

    /** Whether `node` runs where its row says, so that [[QuackBackend.located]] answers it as it
      * is. False when the listing cannot tell.
      */
    def atRecorded(node: RunningNode): Boolean

  /** A start whose ordered part ran ([[QuackBackend.claimStart]]). `finish` is the rest of it and
    * answers the node. `release` undoes the ordered part (the fleet releases its claim). It never
    * fails, and it runs once whenever `finish` does not succeed, or never runs.
    */
  final case class ClaimedStart(finish: IO[RunningNode], release: IO[Unit]):

    /** Runs `finish` under `poll` (the caller's uncancelable region) and `release` when it does not
      * succeed, a cancellation included. The release is armed outside `poll`, so a cancellation
      * that arrives as `finish` begins or ends still runs it, and a node `finish` answered reaches
      * the caller.
      */
    def run(poll: Poll[IO]): IO[RunningNode] =
      poll(finish).guaranteeCase {
        case Outcome.Succeeded(_) => IO.unit
        case _                    => release
      }
