package ai.starlake.quack.it

import java.io.{InputStream, OutputStream}
import java.net.{InetSocketAddress, ServerSocket, Socket}
import java.nio.file.{Files, Path}
import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger, AtomicLong}
import java.util.concurrent.{ConcurrentHashMap, LinkedBlockingQueue, TimeUnit}
import scala.jdk.CollectionConverters.*
import scala.util.Try

/** A TCP relay in front of a node's exchange listener: it listens on `front` (the port the manager
  * names to producers, the node's port + 1) and forwards each connection to `back`, where the node
  * listens instead ([[ExchangeRelays.wrapper]] moves it there). Armed with [[cutAfter]], it
  * forwards that many more producer bytes, over all its connections, then resets each connection
  * that carries one more until [[disarm]], as a network that drops streams would (`SO_LINGER` 0: an
  * RST, not a FIN). Each chunk reaches the other side [[delayMs]] milliseconds after it was read,
  * in order, as a link of that one-way latency would carry it; it is 0 unless set, and a change
  * applies to the chunks read after it.
  */
final class ExchangeRelay(
    val front: Int,
    @volatile var back: Int,
    @volatile var delayMs: Long = 0L
):
  private val server  = new ServerSocket()
  private val open    = ConcurrentHashMap.newKeySet[Socket]()
  private val armed   = new AtomicBoolean(false)
  private val budget  = new AtomicLong(0L)
  private val running = new AtomicBoolean(true)

  /** Connections cut since the relay started. */
  val cuts = new AtomicInteger(0)

  /** Bytes forwarded from producers to the node since the relay started. */
  val forwarded = new AtomicLong(0L)

  server.setReuseAddress(true)
  server.bind(new InetSocketAddress("0.0.0.0", front))
  private val acceptor = daemon(s"relay-$front")(accept())

  /** Forwards `bytes` more producer bytes, then resets every connection that carries more. */
  def cutAfter(bytes: Long): Unit =
    budget.set(bytes)
    armed.set(true)

  def disarm(): Unit = armed.set(false)

  def stop(): Unit =
    running.set(false)
    Try(server.close())
    open.asScala.foreach(s => Try(s.close()))

  private def accept(): Unit =
    while running.get() do
      Try(server.accept()).toOption.foreach { client =>
        Try(new Socket("127.0.0.1", back)).toOption match
          case None       => Try(client.close())
          case Some(node) =>
            open.add(client)
            open.add(node)
            def cut(): Unit =
              cuts.incrementAndGet()
              List(client, node).foreach { s =>
                Try(s.setSoLinger(true, 0))
                Try(s.close())
              }
            daemon(s"relay-$front-up")(pipe(client.getInputStream, node.getOutputStream, cut, true))
            daemon(s"relay-$front-down")(
              pipe(node.getInputStream, client.getOutputStream, cut, false)
            )
      }

  /** Copies `in` to `out` until either side closes, each chunk through a queue its writer thread
    * empties once the chunk is due; while armed, producer bytes spend the budget and a connection
    * whose bytes overspend it is cut.
    */
  private def pipe(in: InputStream, out: OutputStream, cut: () => Unit, producer: Boolean): Unit =
    val queue = new LinkedBlockingQueue[(Long, Array[Byte])]()
    daemon(s"relay-$front-write") {
      var going = true
      while going do
        val (due, chunk) = queue.take()
        if chunk.isEmpty then going = false
        else
          val wait = due - System.nanoTime()
          if wait > 0 then TimeUnit.NANOSECONDS.sleep(wait)
          going = Try { out.write(chunk); out.flush() }.isSuccess
      Try(out.close())
    }
    val buf = new Array[Byte](64 * 1024)
    var n   = Try(in.read(buf)).getOrElse(-1)
    while n > 0 do
      if producer then forwarded.addAndGet(n)
      if producer && armed.get() && budget.addAndGet(-n) < 0 then
        cut()
        n = -1
      else
        queue.put((System.nanoTime() + delayMs * 1000000L, buf.take(n)))
        n = Try(in.read(buf)).getOrElse(-1)
    queue.put((0L, Array.emptyByteArray))

  private def daemon(name: String)(body: => Unit): Thread =
    val t = new Thread(() => body, name)
    t.setDaemon(true)
    t.start()
    t

/** The relays of a stack whose nodes start through [[ExchangeRelays.wrapper]]: each node's start
  * writes a line `<node id> <front> <back>` to `file`, and a watcher starts a relay per front port
  * (a node started again on the same port moves its relay's `back`). [[delay]] sets every relay's
  * one-way latency, those started later included.
  */
final class ExchangeRelays(file: Path):
  @volatile private var delayMs = 0L
  private val byFront           = new ConcurrentHashMap[Int, ExchangeRelay]()
  private val nodes             = new ConcurrentHashMap[String, Int]()
  private val running           = new AtomicBoolean(true)

  private val watcher =
    val t = new Thread(
      () =>
        while running.get() do
          read()
          Thread.sleep(50)
      ,
      "exchange-relays"
    )
    t.setDaemon(true)
    t.start()
    t

  private def read(): Unit =
    if Files.exists(file) then
      Files.readAllLines(file).asScala.map(_.trim.split(" ")).foreach {
        case Array(node, front, back) =>
          val f = front.toInt
          nodes.put(node, f)
          val relay = byFront.computeIfAbsent(f, _ => new ExchangeRelay(f, back.toInt, delayMs))
          relay.back = back.toInt
        case _ => ()
      }

  /** The relay in front of `nodeId`'s exchange, once its start was seen. */
  def of(nodeId: String): Option[ExchangeRelay] =
    read()
    Option(nodes.get(nodeId)).flatMap(f => Option(byFront.get(f)))

  def all: List[ExchangeRelay] =
    read()
    byFront.values.asScala.toList

  /** Every relay's one-way latency, now and for relays started later. */
  def delay(ms: Long): Unit =
    delayMs = ms
    all.foreach(_.delayMs = ms)

  /** The producer bytes every relay forwarded since it started. */
  def forwarded: Long = all.map(_.forwarded.get()).sum

  def stop(): Unit =
    running.set(false)
    byFront.values.asScala.foreach(_.stop())

object ExchangeRelays:

  /** How far each node's exchange moves: it listens on its port + 1 + `Shift`, the relay on its
    * port + 1.
    */
  val Shift = 1000

  /** A spawn script that moves each node's exchange listener [[Shift]] ports up and writes the move
    * to `file`, then runs the real script with the same arguments.
    */
  def wrapper(dir: Path, file: Path): Path =
    val real    = Path.of("scripts/spawn-quack-node.sh").toAbsolutePath
    val wrapper = dir.resolve("spawn-relayed.sh")
    Files.writeString(
      wrapper,
      s"""#!/usr/bin/env bash
         |if [[ -n "$${QOD_EXCHANGE_PORT:-}" ]]; then
         |  back=$$((QOD_EXCHANGE_PORT + $Shift))
         |  echo "$${QOD_NODE_ID:-} $$QOD_EXCHANGE_PORT $$back" >> "$file"
         |  export QOD_EXCHANGE_PORT=$$back
         |fi
         |exec bash "$real" "$$@"
         |""".stripMargin
    )
    Files.setPosixFilePermissions(
      wrapper,
      java.nio.file.attribute.PosixFilePermissions.fromString("rwx------")
    )
    wrapper
