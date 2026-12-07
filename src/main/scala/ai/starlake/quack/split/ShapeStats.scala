package ai.starlake.quack.split

import ai.starlake.quack.model.PoolKey
import ai.starlake.quack.ondemand.telemetry.MeasuredRun

import java.util.concurrent.ConcurrentHashMap
import scala.jdk.CollectionConverters.*

/** Which rate a decision was judged by: the shape's own, its pool's, or the configured default. */
enum RateBasis(val label: String):
  case Shape   extends RateBasis("shape_rate")
  case Pool    extends RateBasis("pool_rate")
  case Default extends RateBasis("default_rate")

/** A predicted cost, in seconds per GiB read, and where it came from. */
final case class Rate(secPerGib: Double, basis: RateBasis)

/** This replica's shape statistics (spec: "Bytes predict, history calibrates" and "Where it
  * lives"): per pool (its full key: tenant, tenant-db and pool, so two databases' pools of one name
  * stay apart) and shape, the rates of its last [[ShapeStats.RunsPerShape]] measured runs, each its
  * duration over the bytes it read after pruning. A shape's rate is their median; a pool's, the
  * median across its shapes' recent runs, recomputed at most every [[ShapeStats.PoolRateCacheMs]];
  * otherwise the default. A pool keeps at most `maxShapesPerPool` shapes, the least recently used
  * dropped. Loaded from statement history at boot and taught by every measured statement this
  * replica runs; replicas may disagree for a while. With `learning` off (`QOD_SPLIT_LEARN=false`)
  * it learns nothing, so every rate is the default.
  *
  * The cool-down and the shuffle mark (spec: "Feedback") live here too: plan C only reads the
  * cool-down; plan E writes both after a distributed run.
  */
final class ShapeStats(
    clock: () => Long = () => System.currentTimeMillis(),
    maxShapesPerPool: Int = ShapeStats.MaxShapesPerPool,
    learning: Boolean = true
):
  import ShapeStats.*

  private val pools = new ConcurrentHashMap[PoolKey, PoolStats]()

  private def statsOf(pool: PoolKey): PoolStats =
    pools.computeIfAbsent(pool, _ => new PoolStats(maxShapesPerPool))

  /** A run of `shape` that read `bytesRead` bytes after pruning in `durationMs`. A run that read
    * less than [[ShapeStats.LearnFloorBytes]] teaches nothing (plan E, decision 26): its time is
    * mostly fixed costs, and a rate made of them would lift the pool's median for every shape with
    * none of its own.
    */
  def learn(pool: PoolKey, shape: String, durationMs: Long, bytesRead: Long): Unit =
    if learning && bytesRead >= LearnFloorBytes && durationMs >= 0 then
      statsOf(pool).learn(shape, (durationMs / 1000.0) / (bytesRead / Gib))

  def rate(pool: PoolKey, shape: Option[String], defaultSecPerGib: Double): Rate =
    val known = Option(pools.get(pool))
    known
      .flatMap(p => shape.flatMap(p.shapeRate))
      .map(Rate(_, RateBasis.Shape))
      .orElse(known.flatMap(_.poolRate(clock())).map(Rate(_, RateBasis.Pool)))
      .getOrElse(Rate(defaultSecPerGib, RateBasis.Default))

  def coolDown(pool: PoolKey, shape: String, untilMs: Long): Unit =
    statsOf(pool).coolDown(shape, untilMs)

  def coolingDown(pool: PoolKey, shape: String): Boolean =
    Option(pools.get(pool)).exists(_.coolingDown(shape, clock()))

  def markShuffle(pool: PoolKey, shape: String, untilMs: Long): Unit =
    statsOf(pool).markShuffle(shape, untilMs)

  def markedForShuffle(pool: PoolKey, shape: String): Boolean =
    Option(pools.get(pool)).exists(_.markedForShuffle(shape, clock()))

  /** Keep `shape` on one node without its planning call for `forMs` (plan E, decision 26): the rule
    * judged it `not_worth_it` once it was measured.
    */
  def quiet(pool: PoolKey, shape: String, forMs: Long = QuietMs): Unit =
    statsOf(pool).quiet(shape, clock() + forMs)

  def quieted(pool: PoolKey, shape: String): Boolean =
    Option(pools.get(pool)).exists(_.quieted(shape, clock()))

  /** Statement history's measured runs, oldest first ([[TelemetryStore.recentMeasuredRuns]]). */
  def load(runs: List[MeasuredRun]): Unit =
    runs.foreach(r => learn(r.poolKey, r.shape, r.durationMs, r.bytesRead))

object ShapeStats:

  /** Runs a shape's rate is the median of (spec: its last 20 runs). */
  val RunsPerShape: Int = 20

  /** Shapes a pool keeps, about 350 bytes each. */
  val MaxShapesPerPool: Int = 1000

  /** Rows the boot load reads from statement history at most. */
  val BootRows: Int = 200000

  /** How long a pool's rate is reused before it is computed again. */
  val PoolRateCacheMs: Long = 10000L

  val Gib: Double = 1073741824.0

  /** The least a run must read after pruning for its time to teach a rate (plan E). */
  val LearnFloorBytes: Long = 64L << 20

  /** How long a shape the rule judged `not_worth_it` skips its planning call (plan E). */
  val QuietMs: Long = 5L * 60 * 1000

  private[split] def median(values: Seq[Double]): Option[Double] =
    if values.isEmpty then None
    else
      val sorted = values.sorted
      val mid    = sorted.length / 2
      Some(if sorted.length % 2 == 1 then sorted(mid) else (sorted(mid - 1) + sorted(mid)) / 2)

  /** A shape's last runs, in a ring, and its cool-down and shuffle mark. Guarded by its pool. */
  private final class ShapeEntry:
    private val rates      = new Array[Double](RunsPerShape)
    private var count      = 0
    private var next       = 0
    var coolUntil: Long    = 0L
    var shuffleUntil: Long = 0L
    var quietUntil: Long   = 0L

    def add(rate: Double): Unit =
      rates(next) = rate
      next = (next + 1) % RunsPerShape
      if count < RunsPerShape then count += 1

    def recent: Seq[Double] = rates.take(count).toSeq

  /** One pool's shapes, least recently used first. */
  private final class PoolStats(maxShapes: Int):
    private val shapes = new java.util.LinkedHashMap[String, ShapeEntry](16, 0.75f, true):
      override def removeEldestEntry(e: java.util.Map.Entry[String, ShapeEntry]): Boolean =
        size() > maxShapes
    private var poolRateAt: Option[Long]       = None
    private var cachedPoolRate: Option[Double] = None

    private def entry(shape: String): ShapeEntry =
      Option(shapes.get(shape)).getOrElse {
        val e = new ShapeEntry
        shapes.put(shape, e)
        e
      }

    def learn(shape: String, rate: Double): Unit = synchronized(entry(shape).add(rate))

    def shapeRate(shape: String): Option[Double] = synchronized {
      Option(shapes.get(shape)).flatMap(e => median(e.recent))
    }

    def poolRate(now: Long): Option[Double] = synchronized {
      if !poolRateAt.exists(at => now - at < PoolRateCacheMs) then
        cachedPoolRate = median(shapes.values.asScala.toSeq.flatMap(_.recent))
        poolRateAt = Some(now)
      cachedPoolRate
    }

    def coolDown(shape: String, untilMs: Long): Unit = synchronized {
      entry(shape).coolUntil = untilMs
    }

    def coolingDown(shape: String, now: Long): Boolean = synchronized {
      Option(shapes.get(shape)).exists(_.coolUntil > now)
    }

    def markShuffle(shape: String, untilMs: Long): Unit = synchronized {
      entry(shape).shuffleUntil = untilMs
    }

    def markedForShuffle(shape: String, now: Long): Boolean = synchronized {
      Option(shapes.get(shape)).exists(_.shuffleUntil > now)
    }

    def quiet(shape: String, untilMs: Long): Unit = synchronized {
      entry(shape).quietUntil = untilMs
    }

    def quieted(shape: String, now: Long): Boolean = synchronized {
      Option(shapes.get(shape)).exists(_.quietUntil > now)
    }
