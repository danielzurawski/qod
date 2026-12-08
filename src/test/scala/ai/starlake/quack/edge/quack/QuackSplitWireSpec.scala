package ai.starlake.quack.edge.quack

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

/** The messages a distributed query's links send besides a client's (plan E): the HEARTBEAT_REQUEST
  * and the CANCEL_REQUEST. Field layouts are upstream quack's (`serialize_quack_message.cpp`).
  */
class QuackSplitWireSpec extends AnyFlatSpec with Matchers:

  import QuackWire.*

  private def toHex(b: Array[Byte]): String = b.map(x => f"${x & 0xff}%02x").mkString

  "encodeHeartbeat" should "be a bare HEARTBEAT_REQUEST on the connection" in:
    toHex(encodeHeartbeat("C")) shouldBe
      "010010" + "02000143" + "0300ffffffffffffffffff01" + "ffff" + "ffff"

  "encodeCancel" should "cancel every query of the connection: field 1, the wildcard uuid" in:
    toHex(encodeCancel("C")) shouldBe
      "01000c" + "02000143" + "0300ffffffffffffffffff01" + "ffff" + "01000000" + "ffff"
