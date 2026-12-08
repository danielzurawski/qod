package ai.starlake.quack.edge.adapter

/** A loopback listener whose accept queue is full, so that a connect to it neither completes nor is
  * refused: the kernel drops the SYNs, as for the address of a server that died. Some stacks answer
  * a full queue with a reset instead (Windows, Linux with `tcp_abort_on_overflow=1`) or keep
  * accepting past the backlog: there [[FullBacklog.open]] answers None, and the spec cancels.
  */
final class FullBacklog private (server: java.net.ServerSocket, fillers: List[java.net.Socket])
    extends AutoCloseable:

  def port: Int = server.getLocalPort

  def close(): Unit =
    fillers.foreach(s =>
      try s.close()
      catch case _: java.io.IOException => ()
    )
    server.close()

object FullBacklog:

  /** Connects made before giving up on a stack that keeps accepting. */
  private val MaxFillers = 64

  def open(): Option[FullBacklog] =
    val server  = new java.net.ServerSocket(0, 1, java.net.InetAddress.getLoopbackAddress)
    val address = new java.net.InetSocketAddress(server.getInetAddress, server.getLocalPort)
    val fillers = scala.collection.mutable.ListBuffer.empty[java.net.Socket]
    def giveUp(): Option[FullBacklog] =
      fillers.foreach(_.close())
      server.close()
      None
    // Some(true): the connect timed out, so the queue is full; Some(false): refused or reset.
    @annotation.tailrec
    def fill(): Option[FullBacklog] =
      if fillers.size >= MaxFillers then giveUp()
      else
        val filler  = new java.net.Socket()
        val dropped =
          try
            filler.connect(address, 300)
            fillers += filler
            None
          catch
            case _: java.net.SocketTimeoutException =>
              filler.close()
              Some(true)
            case _: java.io.IOException =>
              filler.close()
              Some(false)
        dropped match
          case None        => fill()
          case Some(true)  => Some(new FullBacklog(server, fillers.toList))
          case Some(false) => giveUp()
    fill()
