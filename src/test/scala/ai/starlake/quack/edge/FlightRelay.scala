package ai.starlake.quack.edge

/** A TCP relay in front of a Flight server, whose client side a test can drop: a reset or an
  * orderly close, as a client that crashes or is cut off.
  */
final class FlightRelay(target: Int):
  private val server = new java.net.ServerSocket(0, 50, java.net.InetAddress.getLoopbackAddress)
  private val open   = new java.util.concurrent.CopyOnWriteArrayList[java.net.Socket]()
  val port: Int      = server.getLocalPort
  private def pump(from: java.net.Socket, to: java.net.Socket): Unit =
    val t = new Thread(
      new Runnable:
        def run(): Unit =
          try
            val in  = from.getInputStream
            val out = to.getOutputStream
            val buf = new Array[Byte](16384)
            var n   = in.read(buf)
            while n >= 0 do
              out.write(buf, 0, n)
              out.flush()
              n = in.read(buf)
          catch case _: Throwable => ()
    )
    t.setDaemon(true)
    t.start()
  private val acceptor = new Thread(
    new Runnable:
      def run(): Unit =
        try
          while true do
            val client = server.accept()
            val up     = new java.net.Socket(java.net.InetAddress.getLoopbackAddress, target)
            open.add(client)
            open.add(up)
            pump(client, up)
            pump(up, client)
        catch case _: Throwable => ()
  )
  acceptor.setDaemon(true)
  acceptor.start()

  /** Drops the client side of every connection: a reset when `reset`, else an orderly FIN. */
  def drop(reset: Boolean): Unit =
    open.forEach(sock =>
      try
        if reset then sock.setSoLinger(true, 0)
        sock.close()
      catch case _: Throwable => ()
    )
    server.close()

object FlightRelay:

  /** The server builder setting of the edge's executor, which carries the client address of a call
    * ([[FlightEdgeServer]]), for a test outside this package.
    */
  def edgeCallExecutor(
      pool: java.util.concurrent.Executor
  ): java.util.function.Consumer[io.grpc.netty.NettyServerBuilder] =
    nb => nb.callExecutor(FlightEdgeServer.clientAddressExecutor(pool))
