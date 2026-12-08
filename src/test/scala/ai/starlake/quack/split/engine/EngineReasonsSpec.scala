package ai.starlake.quack.split.engine

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

/** A stage task's node error as a reason, on plan 4's texts as the node answers them: plain
  * messages after DuckDB's `<type> Error: `, a send's failure whatever its cause, and a cancel that
  * stays DuckDB's interrupt.
  */
class EngineReasonsSpec extends AnyFlatSpec with Matchers:

  private val Node = "quack--acme--db--bi--2"

  "EngineReasons.ofTask" should "read every failed send as exchange_send_failed, on its prefix" in {
    val sends = List(
      // A remote send: the peer's refusal, an expired credential, a port nothing serves.
      s"IO Error: QoD: exchange_send_failed: $Node: QoD: exchange stream refused: a malformed batch: " +
        "its arrays do not match their declared layout",
      s"IO Error: QoD: exchange_send_failed: $Node: the stream did not finish before its credential " +
        "expired",
      s"IO Error: QoD: exchange_send_failed: $Node: failed to connect to all addresses",
      // A node's delivery to itself.
      s"Invalid Input Error: QoD: exchange_send_failed: $Node: QoD: exchange stream refused: a run " +
        "this node did not open"
    )
    sends.map(EngineReasons.ofTask).distinct shouldBe List(EngineReasons.ExchangeSendFailed)
  }

  it should "read the exchange's other texts on their prefix, and a text quoting one as a failure" in {
    EngineReasons.ofTask("Invalid Input Error: QoD: exchange_incomplete: e1") shouldBe
      EngineReasons.ExchangeIncomplete
    EngineReasons.ofTask(
      "Invalid Input Error: QoD: qod_exchange_send cannot carry a column of type ENUM to another node"
    ) shouldBe EngineReasons.ExchangeType
    EngineReasons.ofTask(
      "Invalid Input Error: QoD: no_exchange: this node does not exchange with other nodes"
    ) shouldBe EngineReasons.NoExchange
    EngineReasons.ofTask(
      "Conversion Error: could not convert 'QoD: exchange_send_failed: x' to INT32"
    ) shouldBe EngineReasons.TaskFailed
  }

  "EngineReasons.interrupted" should "read DuckDB's interrupt, and nothing else" in {
    EngineReasons.interrupted("INTERRUPT Error: Interrupted!") shouldBe true
    EngineReasons.interrupted(s"IO Error: QoD: exchange_send_failed: $Node: Interrupted!") shouldBe
      false
    EngineReasons.interrupted("Invalid Input Error: INTERRUPT Error: x") shouldBe false
    EngineReasons.interrupted(null) shouldBe false
  }
