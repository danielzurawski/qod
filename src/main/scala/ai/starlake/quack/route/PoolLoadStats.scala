package ai.starlake.quack.route

import ai.starlake.quack.model.PoolKey

import scala.jdk.CollectionConverters.*

/** Per-pool 1-minute load buckets feeding the autoscale utilization estimate (Little's law:
  * totalDurationMs over the window / window length). Fed by the router through
  * [[StatementLoadObserver]], so probe traffic is excluded by the edge's existing recordExecution
  * gating. Thread-safe; the sweep drains closed buckets and flushes them upsert-add to
  * qodstate_pool_load.
  *
  * A statement adds the time it ran to every minute it overlapped, not only to the minute it ended
  * in: a statement that is still running is attributed to its closed minutes at each drain, and its
  * remainder when it ends. The statement count goes to the minute it ended in.
  *
  * A statement refused for capacity that one more reader would add is booked as a fixed
  * [[PoolLoadStats.RefusalChargeMs]] of busy time in the minute it was refused, so demand that the
  * pool turned away shows in the estimate. Its statement count comes from its own begin and end.
  *
  * Exactly ONE drainer must run against an instance (the autoscale sweep). Two concurrent drainers
  * would each get a disjoint half of the closed buckets, so neither pass sees the pool's real load.
  * Nothing else bounds the bucket map: if no drainer runs, it grows one entry per (pool, minute)
  * forever. The map of running statements is bounded by the number of concurrent statements.
  *
  * `clock` places time into minutes. `nanoClock` bounds the time a statement is credited with: a
  * forward step of the wall clock adds no busy time.
  */
final class PoolLoadStats(
    clock: () => Long = () => System.currentTimeMillis(),
    nanoClock: () => Long = () => System.nanoTime()
) extends StatementLoadObserver:
  import PoolLoadStats.*

  private val buckets =
    new java.util.concurrent.ConcurrentHashMap[(PoolKey, Long), Sample]()

  private val running =
    new java.util.concurrent.ConcurrentHashMap[Long, Running]()

  private val tokens = new java.util.concurrent.atomic.AtomicLong()

  def begin(key: PoolKey): Long =
    val token = tokens.incrementAndGet()
    running.put(token, Running(key, clock(), nanoClock()))
    token

  def end(token: Long): Unit =
    val r = running.remove(token)
    if r != null then
      val to = Math.max(r.fromMs, reachedMs(r, clock(), nanoClock()))
      addOverlap(r.key, r.fromMs, to)
      addSample(r.key, bucketStart(to), Sample(1L, 0L))

  def refused(key: PoolKey): Unit =
    addSample(key, bucketStart(clock()), Sample(0L, RefusalChargeMs))

  /** Attributes the closed minutes of every running statement, then removes and returns every
    * bucket strictly older than the current minute.
    *
    * `computeIfPresent` and the `remove` in [[end]] are atomic with each other on one statement, so
    * each millisecond is attributed once: by this drain, or by the `end` that follows it.
    *
    * The closed keys are collected into a set before any removal: the map's iterator can return a
    * key again when an `end()` re-creates its bucket after the removal, and a second result for the
    * same key would replace the first one, losing its statements. Each key is then removed once; a
    * contribution merged after that removal creates a new entry, left for the next sweep. Only
    * buckets actually removed are returned, so the flush never double-counts; the flush being
    * upsert-add makes carrying a bucket over to a later sweep safe.
    */
  def drainClosed(): Map[(PoolKey, Long), Sample] =
    val open  = bucketStart(clock())
    val nowNs = nanoClock()
    val ids   = running.keySet().iterator()
    while ids.hasNext do
      running.computeIfPresent(ids.next(), (_, r) => attributeUntil(r, open, nowNs))
    val closed = buckets.keySet().asScala.filter(_._2 < open).toSet
    closed.flatMap(k => Option(buckets.remove(k)).map(k -> _)).toMap

  private def attributeUntil(r: Running, open: Long, nowNs: Long): Running =
    val to = Math.min(open, reachedMs(r, Long.MaxValue, nowNs))
    if to <= r.fromMs then r
    else
      addOverlap(r.key, r.fromMs, to)
      r.copy(fromMs = to, fromNanos = r.fromNanos + (to - r.fromMs) * NanosPerMs)

  private def addOverlap(key: PoolKey, fromMs: Long, toMs: Long): Unit =
    var cursor = fromMs
    while cursor < toMs do
      val bucket = bucketStart(cursor)
      val next   = Math.min(bucket + BucketMs, toMs)
      addSample(key, bucket, Sample(0L, next - cursor))
      cursor = next

  private def addSample(key: PoolKey, bucket: Long, s: Sample): Unit =
    buckets.merge(
      (key, bucket),
      s,
      (a, x) => Sample(a.statements + x.statements, a.totalDurationMs + x.totalDurationMs)
    )
    ()

object PoolLoadStats:
  final case class Sample(statements: Long, totalDurationMs: Long)
  def bucketStart(ms: Long): Long = ms - (ms % BucketMs)

  /** Busy time booked for a refused statement, which ran for no time: a refusal rate of R per
    * minute adds R seconds of busy time per minute.
    */
  val RefusalChargeMs = 1_000L

  private val BucketMs   = 60_000L
  private val NanosPerMs = 1_000_000L

  /** `fromMs` is the wall-clock instant up to which the statement is already attributed;
    * `fromNanos` is the monotonic reading that goes with it.
    */
  private final case class Running(key: PoolKey, fromMs: Long, fromNanos: Long)

  /** The wall-clock instant the statement has reached: `nowMs`, unless the monotonic clock says
    * less time has passed.
    */
  private def reachedMs(r: Running, nowMs: Long, nowNs: Long): Long =
    Math.min(nowMs, r.fromMs + (nowNs - r.fromNanos) / NanosPerMs)
