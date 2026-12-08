package ai.starlake.quack.ondemand.state.testkit

import java.io.IOException
import java.net.{InetAddress, ServerSocket, Socket}
import java.util.concurrent.ConcurrentHashMap

/** A TCP proxy in front of the local Postgres that can stop forwarding while it keeps its sockets
  * open: a frozen database, or a network that drops packets, as the client sees it. Its own kernel
  * still answers TCP keepalives, so it shows what a client waits for, never how the server notices
  * a lost client.
  */
final class StallProxy(targetHost: String, targetPort: Int) extends AutoCloseable:
  private val server            = new ServerSocket(0, 16, InetAddress.getByName("127.0.0.1"))
  private val open              = ConcurrentHashMap.newKeySet[Socket]()
  @volatile private var stalled = false
  val port: Int                 = server.getLocalPort

  /** A JDBC URL reaching `db` through this proxy. */
  def url(db: String): String = s"jdbc:postgresql://127.0.0.1:$port/$db"

  def stall(): Unit = stalled = true

  private def daemon(name: String)(body: => Unit): Unit =
    val t = new Thread(() => body, name)
    t.setDaemon(true)
    t.start()

  private def closeQuietly(s: Socket): Unit =
    try s.close()
    catch case _: IOException => ()

  // Copies `from` to `to`; once stalled it holds what it has read, and reads no more.
  private def pump(from: Socket, to: Socket): Unit =
    daemon("stall-proxy-pump") {
      val buf = new Array[Byte](8192)
      try
        var n = from.getInputStream.read(buf)
        while n >= 0 do
          while stalled && !server.isClosed do Thread.sleep(5)
          to.getOutputStream.write(buf, 0, n)
          n = from.getInputStream.read(buf)
      catch case _: IOException => ()
      finally
        closeQuietly(from)
        closeQuietly(to)
    }

  daemon("stall-proxy-accept") {
    try
      while true do
        val client   = server.accept()
        val upstream = new Socket(targetHost, targetPort)
        open.add(client)
        open.add(upstream)
        pump(client, upstream)
        pump(upstream, client)
    catch case _: IOException => ()
  }

  override def close(): Unit =
    server.close()
    open.forEach(s => closeQuietly(s))
