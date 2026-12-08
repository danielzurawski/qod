package ai.starlake.quack.ondemand.runtime

import scala.collection.concurrent.TrieMap

/** Leases node ports from [min, max]. Each node takes `width` consecutive ports from the one it is
  * leased: 1, or 2 when nodes also serve the distributed engine's exchange on the next one
  * ([[ExchangePort]]). Every method takes and gives back the whole run of a node's first port.
  */
final class PortAllocator(min: Int, max: Int, width: Int = 1):
  require(width >= 1, "a node takes at least one port")
  private val leased = TrieMap.empty[Int, Unit]

  private def run(first: Int): Range = first until first + width

  def lease(): Option[Int] = synchronized {
    (min to max - width + 1)
      .find(p => run(p).forall(q => !leased.contains(q) && free(q)))
      .map { p =>
        run(p).foreach(leased.put(_, ()))
        p
      }
  }

  /** Whether nothing listens on `port`. A node left by a manager that died keeps its port, and a
    * merge node has no row for the next manager to learn it from: a node started on that port
    * cannot bind, while the next manager's calls reach the leftover and fail "Authentication
    * failed". A connect, not a bind: on macOS a JVM's bind succeeds beside an IPv4 listener on the
    * same port. A leftover bound to one other address (`QOD_NODE_BIND`) goes unseen. The probe runs
    * under the allocator's monitor, at most 200 ms per unanswered port. A node killed a moment
    * earlier may still be seen as listening, and its replacement gets the next port, which is
    * benign.
    */
  private def free(port: Int): Boolean =
    val s = new java.net.Socket()
    try
      s.connect(new java.net.InetSocketAddress("127.0.0.1", port), 200)
      false
    catch case _: java.io.IOException => true
    finally s.close()

  /** Hint to allocator that this port is in use (used on restart recovery). */
  def markLeased(port: Int): Unit =
    run(port).filter(p => p >= min && p <= max).foreach(leased.put(_, ()))

  /** Lease `port` itself when its whole run is in range and free; false otherwise. */
  def tryLease(port: Int): Boolean = synchronized {
    if port < min || port + width - 1 > max || run(port).exists(leased.contains) then false
    else
      run(port).foreach(leased.put(_, ()))
      true
  }

  def release(port: Int): Unit = { run(port).foreach(leased.remove); () }
