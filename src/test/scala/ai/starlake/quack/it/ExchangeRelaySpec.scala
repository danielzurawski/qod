package ai.starlake.quack.it

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.net.{ServerSocket, Socket, SocketException}
import java.nio.file.Files
import scala.util.Try

/** The relay the engine's end to end puts in front of a node's exchange: it forwards, cuts with a
  * reset once armed and spent, and delays each direction by its one-way latency. Over a local echo
  * server; no node.
  */
class ExchangeRelaySpec extends AnyFlatSpec with Matchers:

  private def daemon(body: => Unit): Unit =
    val t = new Thread(() => body)
    t.setDaemon(true)
    t.start()

  /** An echo server on a free port: each connection's bytes are written back. */
  private def echo(): ServerSocket =
    val server = new ServerSocket(0)
    daemon {
      while !server.isClosed do
        Try(server.accept()).foreach { s =>
          daemon {
            Try {
              val in  = s.getInputStream
              val out = s.getOutputStream
              val buf = new Array[Byte](65536)
              var n   = in.read(buf)
              while n > 0 do
                out.write(buf, 0, n)
                out.flush()
                n = in.read(buf)
            }
            Try(s.close()): Unit
          }
        }
    }
    server

  private def freePort(): Int =
    val s = new ServerSocket(0)
    try s.getLocalPort
    finally s.close()

  /** Writes `bytes` through `s` and reads them back. */
  private def roundTrip(s: Socket, bytes: Int): Array[Byte] =
    val data = Array.tabulate[Byte](bytes)(i => (i % 251).toByte)
    s.getOutputStream.write(data)
    s.getOutputStream.flush()
    s.getInputStream.readNBytes(bytes)

  "an exchange relay" should "forward both ways and count the producer's bytes" in {
    val server = echo()
    val relay  = new ExchangeRelay(freePort(), server.getLocalPort)
    try
      val s = new Socket("127.0.0.1", relay.front)
      roundTrip(s, 100000) shouldBe Array.tabulate[Byte](100000)(i => (i % 251).toByte)
      relay.forwarded.get() shouldBe 100000L
      relay.cuts.get() shouldBe 0
      s.close()
    finally
      relay.stop()
      server.close()
  }

  it should "reset a connection that carries more than its budget once armed" in {
    val server = echo()
    val relay  = new ExchangeRelay(freePort(), server.getLocalPort)
    try
      val s = new Socket("127.0.0.1", relay.front)
      roundTrip(s, 1000).length shouldBe 1000
      relay.cutAfter(10000)
      val failed = Try {
        (1 to 20).foreach(_ => roundTrip(s, 4096))
      }
      failed.isFailure shouldBe true
      failed.failed.get shouldBe a[SocketException]
      relay.cuts.get() shouldBe 1
      // Disarmed, a new connection goes through again.
      relay.disarm()
      val again = new Socket("127.0.0.1", relay.front)
      roundTrip(again, 50000).length shouldBe 50000
      again.close()
    finally
      relay.stop()
      server.close()
  }

  it should "delay each direction by its one-way latency" in {
    val server = echo()
    val relay  = new ExchangeRelay(freePort(), server.getLocalPort, delayMs = 100)
    try
      val s     = new Socket("127.0.0.1", relay.front)
      val start = System.nanoTime()
      roundTrip(s, 10).length shouldBe 10
      (System.nanoTime() - start) / 1000000L should be >= 200L
      s.close()
    finally
      relay.stop()
      server.close()
  }

  "the relays of a stack" should "start one per node the wrapper moved" in {
    val dir    = Files.createTempDirectory("qod-relays")
    val file   = dir.resolve("relays.txt")
    val back   = echo()
    val front  = freePort()
    val relays = new ExchangeRelays(file)
    try
      Files.writeString(file, s"quack--t--d--p--0 $front ${back.getLocalPort}\n")
      val relay = Iterator
        .continually { Thread.sleep(50); relays.of("quack--t--d--p--0") }
        .take(100)
        .collectFirst { case Some(r) => r }
        .getOrElse(fail("no relay started"))
      relay.front shouldBe front
      val s = new Socket("127.0.0.1", front)
      roundTrip(s, 10).length shouldBe 10
      // A latency set on the relays applies to the chunks read after it.
      relays.delay(100)
      val start = System.nanoTime()
      roundTrip(s, 10).length shouldBe 10
      (System.nanoTime() - start) / 1000000L should be >= 200L
      relays.forwarded shouldBe 20L
      s.close()
      // The wrapper moves QOD_EXCHANGE_PORT up by Shift and records it before running the script.
      val wrapper = Files.readString(ExchangeRelays.wrapper(dir, file))
      wrapper should include(s"back=$$((QOD_EXCHANGE_PORT + ${ExchangeRelays.Shift}))")
      wrapper should include("export QOD_EXCHANGE_PORT=$back")
    finally
      relays.stop()
      back.close()
  }
