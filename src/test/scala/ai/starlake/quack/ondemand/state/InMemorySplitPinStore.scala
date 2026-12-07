package ai.starlake.quack.ondemand.state

import scala.collection.concurrent.TrieMap

/** A [[SplitPinStore]] in memory, on `now`'s clock, for specs that hold no control plane. */
final class InMemorySplitPinStore(now: () => Long = () => System.currentTimeMillis())
    extends SplitPinStore:
  private final case class Pin(tenant: String, tenantDb: String, snapshot: Long, expiresAt: Long)
  private val pins = TrieMap.empty[String, Pin]

  def pin(runId: String, tenant: String, tenantDb: String, snapshot: Long, leaseSec: Int): Unit =
    pins.put(runId, Pin(tenant, tenantDb, snapshot, now() + leaseSec * 1000L)): Unit

  def renew(runId: String, leaseSec: Int): Unit =
    pins.updateWith(runId)(_.map(_.copy(expiresAt = now() + leaseSec * 1000L))): Unit

  def unpin(runId: String): Unit = pins.remove(runId): Unit

  def floor(tenant: String, tenantDb: String): Option[Long] =
    val t = now()
    pins.values
      .filter(p => p.tenant == tenant && p.tenantDb == tenantDb && p.expiresAt > t)
      .map(_.snapshot)
      .minOption

  def sweep(): Int =
    val t    = now()
    val gone = pins.collect { case (id, p) if p.expiresAt <= t => id }.toList
    gone.foreach(pins.remove)
    gone.size

  def runIds: Set[String] = pins.keySet.toSet
