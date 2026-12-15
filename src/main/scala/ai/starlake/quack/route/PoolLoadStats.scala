package ai.starlake.quack.route

import ai.starlake.quack.model.PoolKey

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

  /** Attributes the closed minutes of every running statement, then removes and returns every
    * bucket strictly older than the current minute.
    *
    * `computeIfPresent` and the `remove` in [[end]] are atomic with each other on one statement, so
    * each millisecond is attributed once: by this drain, or by the `end` that follows it.
    *
    * The two-arg remove is load-bearing: an `end()` that merges into the same bucket between the
    * read and the removal changes the value, the remove then fails, and the entry is left in place
    * (with the late statement's contribution) for the next sweep instead of being dropped. Only
    * buckets actually removed are returned, so the flush never double-counts; the flush being
    * upsert-add makes carrying a bucket over to a later sweep safe.
    */
  def drainClosed(): Map[(PoolKey, Long), Sample] =
    val open  = bucketStart(clock())
    val nowNs = nanoClock()
    val ids   = running.keySet().iterator()
    while ids.hasNext do
      running.computeIfPresent(ids.next(), (_, r) => attributeUntil(r, open, nowNs))
    val it      = buckets.entrySet().iterator()
    val drained = Map.newBuilder[(PoolKey, Long), Sample]
    while it.hasNext do
      val e = it.next()
      if e.getKey._2 < open && buckets.remove(e.getKey, e.getValue) then
        drained += e.getKey -> e.getValue
    drained.result()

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
