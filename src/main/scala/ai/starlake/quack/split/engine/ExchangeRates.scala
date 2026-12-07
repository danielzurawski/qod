package ai.starlake.quack.split.engine

import ai.starlake.quack.model.PoolKey

import java.util.concurrent.ConcurrentHashMap

/** Each pool's learned exchange throughput, what the cost model moves an exchange's bytes at
  * (design: "Cost model"): the median of the last [[ExchangeRates.Kept]] rates its producer tasks
  * sent at, each task's bytes over its duration, counting only a task that sent at least
  * [[ExchangeRates.MinBytes]] (a smaller one measures its statement's start, not the network);
  * [[CostModel.DefaultExchangeBytesPerSec]] until a pool has one. Per replica and in memory: a
  * restart, or another replica, starts from the default. The stage overhead stays fixed. With
  * `learning` off (`QOD_SPLIT_LEARN=false`) every pool stays at the default.
  */
final class ExchangeRates(
    default: Double = CostModel.DefaultExchangeBytesPerSec,
    learning: Boolean = true
):
  private val seen = new ConcurrentHashMap[PoolKey, Vector[Double]]()

  /** A producer task of `pool` sent `bytes` in `ms` milliseconds. */
  def learn(pool: PoolKey, bytes: Long, ms: Long): Unit =
    if learning && bytes >= ExchangeRates.MinBytes && ms > 0 then
      val rate = bytes * 1000.0 / ms
      seen.merge(pool, Vector(rate), (old, add) => (old ++ add).takeRight(ExchangeRates.Kept)): Unit

  /** The bytes per second `pool`'s exchanges move at. */
  def of(pool: PoolKey): Double =
    Option(seen.get(pool)).filter(_.nonEmpty).fold(default) { rates =>
      val sorted = rates.sorted
      val mid    = sorted.size / 2
      if sorted.size % 2 == 1 then sorted(mid) else (sorted(mid - 1) + sorted(mid)) / 2
    }

  /** The cost model for `pool` at `secPerGib`: its learned throughput, the fixed stage overhead. */
  def model(pool: PoolKey, secPerGib: Double): CostModel =
    CostModel(secPerGib, exchangeBytesPerSec = of(pool))

object ExchangeRates:
  val Kept: Int      = 32
  val MinBytes: Long = 64L * 1024 * 1024
